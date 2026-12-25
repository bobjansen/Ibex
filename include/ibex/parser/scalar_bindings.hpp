// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

// Scalar `let` bindings (`let k = (base * 2) + 5;`) are not lowered into IR as
// columns: each is lowered to a value expression and evaluated at run time, in
// order, by the runtime's scalar evaluator (the one every other scalar goes
// through), and supplied to execution as a ScalarRegistry. Both the transpiler
// (ibex_compile) and the parity runner need to reconstruct those bindings from
// a parsed Program, so the logic lives here in one place.

#include <ibex/ir/builder.hpp>
#include <ibex/ir/model_accessors.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/parser/ast.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/parser/resource_functions.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::parser {

// A program's scalar `let` bindings. Every one in `deferred` is evaluated at run
// time (by the interpreter reference and by the emitted C++) via
// runtime::materialize_deferred_scalar_bindings: a `scalar(<table>)` subquery
// runs its subplans first, a plain expression (`let k = 7 / 2;`) has none.
// Nothing is folded here, so a scalar has the same value on every path.
struct ScalarBindingSet {
    std::vector<ir::DeferredScalarBinding> deferred;
    /// Statement index of each `deferred` binding, parallel to it. A consumer
    /// that runs the script in order runs the binding there; one that evaluates
    /// all of them up front (the single-plan path) ignores it.
    std::vector<std::size_t> deferred_positions;
    /// `let n = f(...)` where `f` is an `extern fn` returning a scalar: the call
    /// runs at its statement and its result is the scalar `n`. Not evaluated here
    /// -- `lower_script` lowers the call -- so only the names are recorded, for a
    /// consumer to know they are runtime scalars.
    std::vector<std::string> extern_calls;
    /// Expression statements whose value is a scalar (`n;`, `scalar(t, x) + 1;`),
    /// each a binding named `__ibex_statement_<position>`, and their statement
    /// indexes, parallel. A compiled program gives its last statement's value,
    /// so it runs only one that is last; `lower_script` skips them all.
    std::vector<ir::DeferredScalarBinding> statements;
    std::vector<std::size_t> statement_positions;
};

[[nodiscard]] inline auto is_scalar_cast_name(std::string_view callee) -> bool {
    return callee == "Int64" || callee == "Int32" || callee == "Int" || callee == "Float64" ||
           callee == "Float32" || callee == "Date" || callee == "Timestamp" || callee == "Decimal";
}

[[nodiscard]] inline auto ir_literal_from_ast(const Expr& expr) -> std::optional<ir::Literal> {
    const auto* lit = std::get_if<LiteralExpr>(&expr.node);
    if (lit == nullptr) {
        return std::nullopt;
    }
    return std::visit(
        [](const auto& v) -> std::optional<ir::Literal> {
            if constexpr (std::is_same_v<std::decay_t<decltype(v)>, DurationLiteral>) {
                return std::nullopt;
            } else {
                return ir::Literal{.value = v};
            }
        },
        lit->value);
}

/// The literal under a unary minus (`-3`), unsigned: `default = -3`'s magnitude.
[[nodiscard]] inline auto negated_literal_from_ast(const Expr& expr) -> std::optional<ir::Literal> {
    const auto* negated = std::get_if<UnaryExpr>(&expr.node);
    if (negated == nullptr || negated->op != UnaryOp::Negate || !negated->expr) {
        return std::nullopt;
    }
    return ir_literal_from_ast(*negated->expr);
}

/// The message of `panic("..")` as a literal, when `expr` has that shape.
[[nodiscard]] inline auto panic_message_from_ast(const Expr& expr) -> std::optional<ir::Literal> {
    const auto* call = std::get_if<CallExpr>(&expr.node);
    if (call == nullptr || !call->named_args.empty() || call->callee != "panic" ||
        call->args.size() != 1) {
        return std::nullopt;
    }
    return ir_literal_from_ast(*call->args.front());
}

[[nodiscard]] inline auto ast_column_name(const Expr& expr) -> std::optional<std::string> {
    if (const auto* id = std::get_if<IdentifierExpr>(&expr.node)) {
        return id->name;
    }
    if (const auto* lit = std::get_if<LiteralExpr>(&expr.node)) {
        if (const auto* s = std::get_if<std::string>(&lit->value)) {
            return *s;
        }
    }
    return std::nullopt;
}

/// Whether a `scalar(.., default = d)` literal can stand for a value of a
/// column of `type`, as `runtime::fit_scalar_default` takes it: a whole number
/// for a floating column too, a string for a categorical one, null for any.
[[nodiscard]] inline auto default_fits_column(const ir::Literal& literal, ir::ColumnType type)
    -> bool {
    using CT = ir::ColumnType;
    return std::visit(
        [&]<typename T>(const T&) {
            if constexpr (std::is_same_v<T, NullScalar>) {
                return true;
            } else if constexpr (std::is_same_v<T, std::int64_t>) {
                return type == CT::Int32 || type == CT::Int64 || type == CT::Float32 ||
                       type == CT::Float64;
            } else if constexpr (std::is_same_v<T, double>) {
                return type == CT::Float32 || type == CT::Float64;
            } else if constexpr (std::is_same_v<T, bool>) {
                return type == CT::Bool;
            } else if constexpr (std::is_same_v<T, std::string>) {
                return type == CT::String || type == CT::Categorical;
            } else if constexpr (std::is_same_v<T, Date>) {
                return type == CT::Date;
            } else if constexpr (std::is_same_v<T, Timestamp>) {
                return type == CT::Timestamp;
            } else {
                return type == CT::Decimal;
            }
        },
        literal.value);
}

/// The null of a column of `field`'s type, when its type is known (a
/// Decimal's with its precision and scale).
[[nodiscard]] inline auto null_of_field(const ir::SchemaField& field) -> std::optional<NullScalar> {
    if (!field.type.has_value()) {
        return std::nullopt;
    }
    using CT = ir::ColumnType;
    switch (*field.type) {
        case CT::Int32:
        case CT::Int64:
            return NullScalar{ScalarKind::Int};
        case CT::Float32:
        case CT::Float64:
            return NullScalar{ScalarKind::Double};
        case CT::Bool:
            return NullScalar{ScalarKind::Bool};
        case CT::String:
        case CT::Categorical:
            return NullScalar{ScalarKind::String};
        case CT::Date:
            return NullScalar{ScalarKind::Date};
        case CT::Timestamp:
            return NullScalar{ScalarKind::Timestamp};
        case CT::Decimal:
            if (!field.decimal.has_value()) {
                return std::nullopt;
            }
            return NullScalar{ScalarKind::Decimal, *field.decimal};
    }
    return std::nullopt;
}

/// The source a `scalar(...)` read evaluates, its value landing under `tmp`: the table's plan (kept
/// to the column read), the column, and the `default =` fallback, whose syntax and type are checked
/// here.
[[nodiscard]] inline auto build_scalar_source(const CallExpr& read, LowerContext& ctx,
                                              std::string tmp)
    -> std::expected<ir::DeferredScalarSource, std::string> {
    const CallExpr* scalar_call = &read;
    if (scalar_call->args.empty() || scalar_call->args.size() > 2) {
        return std::unexpected("scalar() expects (table) or (table, column)");
    }
    auto plan = lower_expr(*scalar_call->args[0], ctx);
    if (!plan.has_value()) {
        return std::unexpected("scalar() argument is not a table: " + plan.error().message);
    }
    // The scalar layer runs this plan; the REPL (no `table_args_as_bindings`)
    // evaluates the expression itself and only reads what the plan says.
    if (ctx.table_args_as_bindings && ctx.drawn_twice.has_value()) {
        return std::unexpected("scalar(): " + *ctx.drawn_twice);
    }
    std::optional<std::string> column;
    if (scalar_call->args.size() == 2) {
        column = ast_column_name(*scalar_call->args[1]);
        if (!column.has_value()) {
            return std::unexpected("scalar() column must be an identifier or string");
        }
    }

    // `default = d`: a literal (a negated number too), `null` or
    // `panic("..")`, for a table with no row.
    std::optional<ir::Expr> fallback;
    for (const auto& named : scalar_call->named_args) {
        if (named.name != "default" || named.value == nullptr) {
            return std::unexpected("scalar() takes no '" + named.name + " =' argument");
        }
        const Expr& given = *named.value;
        if (auto lit = ir_literal_from_ast(given); lit.has_value()) {
            fallback = ir::Expr{.node = std::move(*lit)};
        } else if (auto magnitude_opt = negated_literal_from_ast(given);
                   magnitude_opt.has_value()) {
            auto magnitude = std::move(*magnitude_opt);
            if (auto* i = std::get_if<std::int64_t>(&magnitude.value)) {
                *i = -*i;
            } else if (auto* d = std::get_if<double>(&magnitude.value)) {
                *d = -*d;
            } else {
                return std::unexpected("only a number can be negated in 'default ='");
            }
            fallback = ir::Expr{.node = std::move(magnitude)};
        } else if (const auto* call = std::get_if<CallExpr>(&given.node);
                   call != nullptr && call->named_args.empty() && call->callee == "__null" &&
                   call->args.empty()) {
            fallback = ir::Expr{
                .node = ir::CallExpr{.callee = call->callee, .args = {}, .named_args = {}}};
        } else if (auto message = panic_message_from_ast(given); message.has_value()) {
            ir::CallExpr lowered{.callee = "panic", .args = {}, .named_args = {}};
            lowered.args.emplace_back(ir::Expr{.node = std::move(*message)});
            fallback = ir::Expr{.node = std::move(lowered)};
        } else {
            return std::unexpected(
                "scalar()'s 'default =' must be a literal, null or panic(\"..\")");
        }
    }

    // The column read, as lowering knows it.
    const ir::SchemaInfo schema = ir::infer_schema(*plan.value(), ctx.source_schemas);
    const ir::SchemaField* field = nullptr;
    if (column.has_value()) {
        field = schema.find(*column);
    } else if (schema.is_known() && schema.fields().size() == 1) {
        field = &schema.fields().front();
    }
    // The default's type is checked against the column's, statically: whether
    // the table has a row must not decide whether the program is accepted.
    if (const auto* literal =
            fallback.has_value() ? std::get_if<ir::Literal>(&fallback->node) : nullptr;
        literal != nullptr && field != nullptr && field->type.has_value() &&
        !default_fits_column(*literal, *field->type)) {
        return std::unexpected("scalar(): the default must have the column's type");
    }
    const std::optional<NullScalar> null = field != nullptr ? null_of_field(*field) : std::nullopt;

    // `scalar(t, c)` reads only `c`: the plan keeps only it, so the other
    // columns' poison is not collected (SPEC.md 7.1, "Bindings").
    ir::NodePtr source_plan = std::move(plan.value());
    if (column.has_value()) {
        std::uint64_t max_id = 0;
        const auto walk = [&](const auto& self, const ir::Node& node) -> void {
            max_id = std::max(max_id, node.id().value);
            for (const auto& child : node.children()) {
                if (child != nullptr) {
                    self(self, *child);
                }
            }
        };
        walk(walk, *source_plan);
        auto project = std::make_unique<ir::ProjectNode>(
            ir::NodeId{max_id + 1}, std::vector<ir::ColumnRef>{ir::ColumnRef{.name = *column}});
        project->add_child(std::move(source_plan));
        source_plan = std::move(project);
    }
    // Marked as a statement's plan is: its fields keep the poison the
    // extraction does not read.
    ir::mark_poison_carrying(*source_plan);
    return ir::DeferredScalarSource{.tmp_name = std::move(tmp),
                                    .plan = std::move(source_plan),
                                    .column = std::move(column),
                                    .fallback = std::move(fallback),
                                    .null = null};
}

/// A scalar expression that reads tables with `scalar(...)` (`scalar_reads`),
/// anywhere in it: each read becomes a source, and the rest of the expression
/// the binding's residual over their values (`name` left empty). Nullopt when
/// `value` reads none; an error when a read is malformed. The REPL evaluates a
/// scalar statement through this too, so it reads tables as a `let` does.
[[nodiscard]] inline auto lower_scalar_reads(const Expr& value, LowerContext& ctx, int& counter)
    -> std::optional<std::expected<ir::DeferredScalarBinding, std::string>> {
    using Ret = std::expected<ir::DeferredScalarBinding, std::string>;
    const auto reads = scalar_reads(value);
    if (reads.empty()) {
        return std::nullopt;
    }
    ir::DeferredScalarBinding binding;
    std::vector<std::string> names;
    names.reserve(reads.size());
    binding.sources.reserve(reads.size());
    for (const auto& read : reads) {
        names.push_back("__ibex_scalar_src_" + std::to_string(counter++));
        auto source = build_scalar_source(*read.call, ctx, names.back());
        if (!source) {
            return Ret{std::unexpected(std::move(source.error()))};
        }
        binding.sources.push_back(std::move(*source));
    }
    auto residual = lower_value_expr(*replace_scalar_reads(value, names), ctx);
    if (!residual) {
        return Ret{std::unexpected(std::move(residual.error().message))};
    }
    binding.value = std::move(*residual);
    return Ret{std::move(binding)};
}

/// `let name = <value>` over `scalar(...)` reads (`lower_scalar_reads`).
[[nodiscard]] inline auto try_build_deferred_scalar_binding(const std::string& name,
                                                            const Expr& value, LowerContext& ctx,
                                                            int& counter)
    -> std::optional<std::expected<ir::DeferredScalarBinding, std::string>> {
    auto binding = lower_scalar_reads(value, ctx, counter);
    if (binding.has_value()) {
        if (*binding) {
            (*binding)->name = name;
        } else {
            binding->error() = "scalar let '" + name + "': " + binding->error();
        }
    }
    return binding;
}

// Walk a program's top-level statements and classify every scalar `let`.
// Table-valued lets are lowered (so later scalar lets and subqueries can
// reference them via the shared LowerContext) but not returned.
//
// `shared_lets` is `ScriptPlan::shared_lets` of the same program, for a consumer
// that runs its steps in order: a read of one of those tables scans it instead
// of evaluating the `let` again.
[[nodiscard]] inline auto collect_scalar_binding_set(
    const Program& program, std::span<const Program* const> prelude = {},
    const std::map<std::size_t, std::string>& shared_lets = {})
    -> std::expected<ScalarBindingSet, std::string> {
    ScalarBindingSet out;
    int deferred_counter = 0;

    LowerContext lower_ctx;
    lower_ctx.table_args_as_bindings = true;
    // Externs that return a scalar, by name.
    robin_hood::unordered_set<std::string> scalar_externs;
    // Every extern, for the resource-function test below.
    robin_hood::unordered_map<std::string, const ExternDecl*> all_externs;
    const ResourceFunctions resource_functions(
        [&](std::string_view name) -> const ExternDecl* {
            const auto it = all_externs.find(std::string(name));
            return it == all_externs.end() ? nullptr : it->second;
        },
        [&](std::string_view name) -> const FunctionDecl* {
            const auto it = lower_ctx.functions.find(std::string(name));
            return it == lower_ctx.functions.end() ? nullptr : it->second;
        });

    const auto collect_declaration = [&](const Stmt& stmt) {
        if (const auto* ext = std::get_if<ExternDecl>(&stmt)) {
            all_externs.insert_or_assign(ext->name, ext);
            if (ext->return_type.kind == Type::Kind::DataFrame ||
                ext->return_type.kind == Type::Kind::TimeFrame) {
                lower_ctx.table_externs.insert(ext->name);
                lower_ctx.table_extern_decls.insert_or_assign(ext->name, ext);
            } else {
                scalar_externs.insert(ext->name);
            }
            if (!ext->params.empty() && ext->params[0].type.kind == Type::Kind::DataFrame) {
                lower_ctx.sink_externs.insert(ext->name);
            }
        } else if (const auto* fn = std::get_if<FunctionDecl>(&stmt)) {
            lower_ctx.functions.insert_or_assign(fn->name, fn);
        }
    };
    for (const auto* unit : prelude) {
        for (const auto& stmt : unit->statements) {
            collect_declaration(stmt);
        }
    }

    // The names bound to a scalar so far: a statement naming one is a scalar.
    robin_hood::unordered_set<std::string> scalar_names;
    // An expression statement whose value is a scalar. Not one that is an
    // effect (a sink, an extern or resource `fn` call, a model accessor) or a
    // table: `lower_script` runs or lowers those.
    const auto scalar_statement = [&](const Expr& value, std::size_t position)
        -> std::expected<std::optional<ir::DeferredScalarBinding>, std::string> {
        const std::string name = "__ibex_statement_" + std::to_string(position);
        if (const auto* ident = std::get_if<IdentifierExpr>(&value.node)) {
            if (!scalar_names.contains(ident->name)) {
                return std::nullopt;
            }
            auto lowered = lower_value_expr(value, lower_ctx);
            if (!lowered) {
                return std::unexpected(lowered.error().message);
            }
            ir::DeferredScalarBinding binding;
            binding.name = name;
            binding.value = std::move(*lowered);
            return binding;
        }
        if (const auto* call = std::get_if<CallExpr>(&value.node);
            call != nullptr &&
            (is_builtin_table_call(call->callee) || scalar_externs.contains(call->callee) ||
             lower_ctx.functions.contains(call->callee) ||
             lower_ctx.table_externs.contains(call->callee) ||
             lower_ctx.sink_externs.contains(call->callee) ||
             ir::is_model_table_accessor(call->callee) ||
             ir::is_model_scalar_accessor(call->callee))) {
            return std::nullopt;
        }
        if (std::holds_alternative<ArrayLiteralExpr>(value.node) ||
            std::holds_alternative<StreamExpr>(value.node) ||
            resource_functions.first_call(value).has_value() ||
            lower_expr(value, lower_ctx).has_value()) {
            return std::nullopt;
        }
        if (auto deferred =
                try_build_deferred_scalar_binding(name, value, lower_ctx, deferred_counter);
            deferred.has_value()) {
            if (!deferred->has_value()) {
                return std::unexpected(std::move(deferred->error()));
            }
            return std::move(deferred->value());
        }
        auto lowered = lower_value_expr(value, lower_ctx);
        if (!lowered) {
            // Not a scalar either: `lower_script` says what it is not.
            return std::nullopt;
        }
        ir::DeferredScalarBinding binding;
        binding.name = name;
        binding.value = std::move(*lowered);
        return binding;
    };

    for (std::size_t position = 0; position < program.statements.size(); ++position) {
        const auto& stmt = program.statements[position];
        if (std::holds_alternative<ExternDecl>(stmt)) {
            collect_declaration(stmt);
            continue;
        }
        if (std::holds_alternative<FunctionDecl>(stmt)) {
            collect_declaration(stmt);
            continue;
        }
        if (const auto* expr_stmt = std::get_if<ExprStmt>(&stmt)) {
            auto binding = scalar_statement(*expr_stmt->expr, position);
            if (!binding) {
                return std::unexpected(std::move(binding.error()));
            }
            if (binding->has_value()) {
                out.statements.push_back(std::move(**binding));
                out.statement_positions.push_back(position);
            }
            continue;
        }

        const auto* let_stmt = std::get_if<LetStmt>(&stmt);
        if (let_stmt == nullptr) {
            continue;
        }
        // Rebound: a scalar again only if classified one below.
        scalar_names.erase(let_stmt->name);
        lower_ctx.series_lets.erase(let_stmt->name);

        // Stream lets are never scalar; let the full lowering phase validate them.
        if (std::holds_alternative<StreamExpr>(let_stmt->value->node)) {
            continue;
        }

        // `let x = f(...)` with `f` a resource `fn`: a call of the program, run
        // where it is. Its result is a table, a scalar or a resource by its
        // declared type; the call is not lowered here (a plan would inline it).
        if (const auto* fn_call = std::get_if<CallExpr>(&let_stmt->value->node);
            fn_call != nullptr && lower_ctx.functions.contains(fn_call->callee) &&
            resource_functions.contains(fn_call->callee)) {
            const auto kind = lower_ctx.functions.at(fn_call->callee)->return_type.kind;
            if (kind != Type::Kind::DataFrame && kind != Type::Kind::TimeFrame) {
                out.extern_calls.push_back(let_stmt->name);
                scalar_names.insert(let_stmt->name);
            }
            lower_ctx.lexical_names.insert(let_stmt->name);
            continue;
        }

        // `let c = coef(m)` / `let r = r_squared(m)`: read off a fitted model, in
        // order with the statements that fit it; lowered by the script, not here.
        if (const auto* accessor = std::get_if<CallExpr>(&let_stmt->value->node);
            accessor != nullptr && (ir::is_model_table_accessor(accessor->callee) ||
                                    ir::is_model_scalar_accessor(accessor->callee))) {
            if (ir::is_model_scalar_accessor(accessor->callee)) {
                out.extern_calls.push_back(let_stmt->name);
                scalar_names.insert(let_stmt->name);
            }
            lower_ctx.lexical_names.insert(let_stmt->name);
            continue;
        }

        // `let xs = [...]`: a list, not a scalar. The lowerer resolves it where it
        // is used (a `Series<T>` extern argument, a `map` binding, `is_in`).
        if (const auto* list = std::get_if<ArrayLiteralExpr>(&let_stmt->value->node)) {
            lower_ctx.series_lets.insert_or_assign(let_stmt->name, list);
            continue;
        }

        auto table_result = lower_expr(*let_stmt->value, lower_ctx);
        if (table_result) {
            const auto shared = shared_lets.find(position);
            // Record the binding's schema so a later scalar(<table>) subquery
            // or table let that references it can resolve its columns.
            if (auto schema = ir::infer_schema(*table_result.value(), lower_ctx.source_schemas);
                schema.is_known()) {
                if (shared != shared_lets.end()) {
                    lower_ctx.source_schemas.insert_or_assign(shared->second, schema);
                }
                lower_ctx.source_schemas.insert_or_assign(let_stmt->name, std::move(schema));
            }
            if (shared != shared_lets.end()) {
                table_result = ir::Builder{}.scan(shared->second);
            }
            lower_ctx.bindings[let_stmt->name] = std::move(table_result.value());
            lower_ctx.lexical_names.insert(let_stmt->name);
            continue;
        }

        if (auto deferred = try_build_deferred_scalar_binding(let_stmt->name, *let_stmt->value,
                                                              lower_ctx, deferred_counter);
            deferred.has_value()) {
            if (!deferred->has_value()) {
                return std::unexpected(deferred->error());
            }
            out.deferred.push_back(std::move(deferred->value()));
            out.deferred_positions.push_back(position);
            scalar_names.insert(let_stmt->name);
            lower_ctx.lexical_names.insert(let_stmt->name);
            continue;
        }

        // `let n = f(...)` with an extern `f` (a `fn` of the same name shadows
        // it): a runtime scalar, produced by the call.
        if (const auto* call = std::get_if<CallExpr>(&let_stmt->value->node);
            call != nullptr && scalar_externs.contains(call->callee) &&
            !lower_ctx.functions.contains(call->callee)) {
            out.extern_calls.push_back(let_stmt->name);
            scalar_names.insert(let_stmt->name);
            lower_ctx.lexical_names.insert(let_stmt->name);
            continue;
        }

        // A call to a table function is a table let whose lowering failed, not
        // a scalar: report why it could not be lowered.
        if (const auto* call = std::get_if<CallExpr>(&let_stmt->value->node); call != nullptr) {
            const auto fn = lower_ctx.functions.find(call->callee);
            const auto kind =
                fn != lower_ctx.functions.end() ? fn->second->return_type.kind : Type::Kind::Scalar;
            if (kind == Type::Kind::DataFrame || kind == Type::Kind::TimeFrame ||
                is_builtin_table_call(call->callee)) {
                return std::unexpected("let '" + let_stmt->name +
                                       "': " + table_result.error().message);
            }
        }

        // A plain scalar expression: a binding with no subplan, evaluated in
        // order with the others. Later table lets may filter/compute against
        // it; a bare name there must resolve as a binding, not a missing column.
        // `let x: Int64 = NULL;`: the declaration types the NULL, as a literal.
        auto value = [&] -> std::expected<ir::Expr, LowerError> {
            const auto* null_call = std::get_if<CallExpr>(&let_stmt->value->node);
            const auto* declared =
                let_stmt->type.has_value() && let_stmt->type->kind == Type::Kind::Scalar
                    ? std::get_if<ScalarType>(&let_stmt->type->arg)
                    : nullptr;
            if (declared != nullptr && null_call != nullptr && null_call->callee == "__null" &&
                null_call->args.empty()) {
                return ir::Expr{
                    .node = ir::Literal{
                        .value = NullScalar{scalar_kind_of(*declared),
                                            let_stmt->type->decimal.value_or(DecimalType{})}}};
            }
            return lower_value_expr(*let_stmt->value, lower_ctx);
        }();
        if (!value) {
            return std::unexpected("unsupported scalar let '" + let_stmt->name +
                                   "': " + value.error().message);
        }
        ir::DeferredScalarBinding binding;
        binding.name = let_stmt->name;
        binding.value = std::move(*value);
        out.deferred.push_back(std::move(binding));
        out.deferred_positions.push_back(position);
        scalar_names.insert(let_stmt->name);
        lower_ctx.lexical_names.insert(let_stmt->name);
    }

    return out;
}

}  // namespace ibex::parser
