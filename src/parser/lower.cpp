// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Lowering: Program AST (ast.hpp, see parser.cpp) -> IR node tree (ir/node.hpp).
//
// Entry points
// ------------
//   lower()        whole program -> one plan for the last expression statement
//                  (wrapped in a ProgramNode when there are preamble calls).
//   lower_script() whole script -> ScriptPlan { preamble, shared_bindings,
//                  sinks, result } for the batch executor. Table-consuming
//                  extern calls (sinks) are only allowed here.
//   lower_expr()   one expression against a REPL-supplied LowerContext
//                  (bindings, externs, functions, schemas already in scope).
//
// Each entry point runs the same four steps:
//   1. analyze_effects() over the Program (lower_expr's caller has done it).
//   2. Lowerer, a single-pass AST walker. Declarations (extern / fn) are
//      collected first. Then:
//        - identifier   -> the bound plan, cloned, if a `let` bound it,
//                          else ScanNode(name). A let-bound table that is
//                          referenced repeatedly and expensive to re-run
//                          becomes a SharedBinding: materialized once, later
//                          uses lower to Scan(name).
//        - call         -> ExternCallNode for table-returning externs; table
//                          UDFs are inlined (inline_table_udf).
//        - join         -> JoinNode.
//        - t[clauses]   -> lower_block, described below.
//      Scalar/column expressions inside clauses go through lower_expr_to_ir
//      into ir::Expr. Scalar and aggregate UDF calls are inlined there. A
//      correlated scalar(...) subquery compared in a filter is decorrelated
//      into a join (lower_filter / decorrelate / lower_scalar_subquery).
//   3. Static checks over the finished tree: check_column_refs, check_joins.
//   4. Schema-aware rewrites that must run before canonicalize fuses
//      Filter(Join(..)): push_filters_into_joins, push_semi_joins_down,
//      reduce_inner_joins_to_semi. lower() and lower_script() then run
//      ir::optimize_plan. lower_expr() does not, because the REPL runs its own
//      passes on the tree it returns.
//
// How a block lowers
// ------------------
// lower_block first records every clause in a ClauseState (at most one of
// each kind) and rejects invalid combinations (select+update, resample
// without select, dcast without by, ...). It then builds nodes bottom-up over
// the base plan in a FIXED order, not in source order:
//
//   filter -> rename -> select (Aggregate if a field calls an aggregate,
//   else Project) | distinct | update -> order -> window -> resample -> melt ->
//   dcast -> cov | corr | transpose -> model -> head | tail
//
// `map { }` must be the only clause in its block and lowers to a MapNode.
// window+select is a rolling projection handled inside the window step, not an
// aggregation.
//
// The AST is not modified. Rewrites that need an edited AST (UDF parameter
// substitution, map-field expansion) work on clones (clone_expr /
// clone_clause).

#include <ibex/core/decimal.hpp>
#include <ibex/core/enums.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_grid.hpp>
#include <ibex/ir/builder.hpp>
#include <ibex/ir/column_name_map.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/join_predicate_keys.hpp>
#include <ibex/ir/join_pushdown.hpp>
#include <ibex/ir/join_semi_reduction.hpp>
#include <ibex/ir/model_accessors.hpp>
#include <ibex/ir/no_answer.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/optimizer.hpp>
#include <ibex/ir/pending_order.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/replayable.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/ast.hpp>
#include <ibex/parser/effects.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/resource_functions.hpp>

#include <algorithm>
#include <bit>
#include <cctype>
#include <charconv>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <robin_hood.h>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::parser {

namespace {

// A `let` whose value reads a table with `scalar(...)` anywhere in a scalar
// expression (`scalar_reads`). These are runtime scalar bindings:
// `collect_scalar_binding_set` turns them into ir::DeferredScalarBinding, and
// the whole-program lowerer must skip them the same way it skips a plain scalar
// `let` (they have no place in the relational result tree).
[[nodiscard]] auto reads_table_scalars(const Expr& value) -> bool {
    return !scalar_reads(value).empty();
}

struct LoweredAggList {
    std::vector<ir::AggSpec> aggs;
    std::vector<ir::FieldSpec> preagg_updates;
    std::vector<ir::FieldSpec> postagg_updates;
    std::vector<std::string> final_columns;
};

struct CompileTimeValue {
    std::variant<std::int64_t, bool, std::string> value;
};

auto clone_expr(const Expr& expr) -> ExprPtr;

// `count()` counts rows; `count(col)` counts the NON-NULL values of col (SQL
// semantics — the distinction is the whole point of the form, e.g. counting the
// matched rows of a left join). AggFunc::Count is column-less by construction —
// every grouping implementation special-cases it as "no column to resolve" — so
// rather than teaching all of them to carry one, count(col) is lowered to what
// it means: sum() over a pre-aggregate 0/1 column. This rides the existing
// pre-aggregate machinery (the same one behind `sum(price * qty)`), so the
// chunked, grouped, windowed, and generated paths all get it for free.
//
// Produces the field `alias = Int64(col is not null)`.
auto make_count_flag_field(std::string column, std::string alias) -> ir::FieldSpec {
    ir::Expr operand;
    operand.node = ir::ColumnRef{.name = std::move(column)};
    ir::Expr not_null;
    not_null.node =
        ir::IsNullExpr{.operand = ir::make_expr_ptr(std::move(operand)), .negated = true};
    ir::CallExpr cast;
    cast.callee = "Int64";
    cast.args.push_back(ir::make_expr_ptr(std::move(not_null)));
    ir::Expr cast_expr;
    cast_expr.node = std::move(cast);
    return ir::FieldSpec{.alias = std::move(alias), .expr = std::move(cast_expr)};
}

auto column_type_name(ir::ColumnType type) -> std::string_view {
    switch (type) {
        case ir::ColumnType::Int32:
            return "Int32";
        case ir::ColumnType::Int64:
            return "Int64";
        case ir::ColumnType::Float32:
            return "Float32";
        case ir::ColumnType::Float64:
            return "Float64";
        case ir::ColumnType::Bool:
            return "Bool";
        case ir::ColumnType::String:
            return "String";
        case ir::ColumnType::Date:
            return "Date";
        case ir::ColumnType::Timestamp:
            return "Timestamp";
        case ir::ColumnType::Categorical:
            return "Categorical";
        case ir::ColumnType::Decimal:
            return "Decimal";
    }
    return "?";
}

auto to_ir_schema_fields(const SchemaType& schema) -> std::vector<ir::SchemaField>;

/// Build an `ir::SourceSchemas` env from extern declarations: each extern whose
/// return type is a DataFrame/TimeFrame carrying a schema contributes its
/// declared output schema, keyed by the extern name. Used so a typed reader call
/// (`read_typed(...)`) lowers to an ExternCall with a statically Known schema.
auto build_source_schemas(const robin_hood::unordered_map<std::string, const ExternDecl*>& decls)
    -> ir::SourceSchemas {
    ir::SourceSchemas sources;
    for (const auto& [name, decl] : decls) {
        const auto& ret = decl->return_type;
        if (ret.kind != Type::Kind::DataFrame && ret.kind != Type::Kind::TimeFrame) {
            continue;
        }
        const auto* schema = std::get_if<SchemaType>(&ret.arg);
        if (schema == nullptr || (schema->fields.empty() && !schema->open)) {
            continue;  // bare DataFrame carries no schema -> leave Unknown
        }
        // A reader's declared schema is trusted for names and types, but a
        // `Never` here would be a promise nothing has checked: the ascription
        // the call is wrapped in asserts it and checks the data.
        auto fields = to_ir_schema_fields(*schema);
        for (auto& field : fields) {
            field.nulls = ir::Nullability::Maybe;
        }
        sources.emplace(name, ir::SchemaInfo::known(std::move(fields), schema->open));
    }
    return sources;
}

/// Map a parser scalar type to the IR column-type used by schemas.
auto to_ir_column_type(ScalarType type) -> ir::ColumnType {
    switch (type) {
        case ScalarType::Int32:
            return ir::ColumnType::Int32;
        case ScalarType::Int64:
            return ir::ColumnType::Int64;
        case ScalarType::Float32:
            return ir::ColumnType::Float32;
        case ScalarType::Float64:
            return ir::ColumnType::Float64;
        case ScalarType::Bool:
            return ir::ColumnType::Bool;
        case ScalarType::String:
            return ir::ColumnType::String;
        case ScalarType::Date:
            return ir::ColumnType::Date;
        case ScalarType::Timestamp:
            return ir::ColumnType::Timestamp;
        case ScalarType::Decimal:
            return ir::ColumnType::Decimal;
    }
    return ir::ColumnType::Int64;
}

auto to_ir_schema_fields(const SchemaType& schema) -> std::vector<ir::SchemaField> {
    std::vector<ir::SchemaField> fields;
    fields.reserve(schema.fields.size());
    for (const auto& field : schema.fields) {
        // Unmarked asserts the column holds no null; `T?` makes no assertion.
        fields.push_back(ir::SchemaField{
            .name = field.name,
            .type = to_ir_column_type(field.type),
            .nulls = field.nullable ? ir::Nullability::Maybe : ir::Nullability::Never,
            .decimal = field.decimal});
    }
    return fields;
}

auto clone_field(const Field& field) -> Field {
    return Field{
        .name = field.name,
        .expr = field.expr ? clone_expr(*field.expr) : nullptr,
    };
}

auto clone_tuple_field(const TupleField& field) -> TupleField {
    return TupleField{
        .names = field.names,
        .expr = field.expr ? clone_expr(*field.expr) : nullptr,
    };
}

auto clone_map_field(const MapField& field) -> MapField {
    return MapField{
        .bindings = field.bindings,
        .where_expr = field.where_expr ? clone_expr(*field.where_expr) : nullptr,
        .alias_template = field.alias_template,
        .expr = field.expr ? clone_expr(*field.expr) : nullptr,
    };
}

auto clone_clause(const Clause& clause) -> Clause {
    return std::visit(
        [](const auto& c) -> Clause {
            using T = std::decay_t<decltype(c)>;
            if constexpr (std::is_same_v<T, FilterClause>) {
                return FilterClause{.predicate = clone_expr(*c.predicate)};
            } else if constexpr (std::is_same_v<T, SelectClause>) {
                SelectClause out;
                out.fields.reserve(c.fields.size());
                for (const auto& f : c.fields) {
                    out.fields.push_back(clone_field(f));
                }
                out.tuple_fields.reserve(c.tuple_fields.size());
                for (const auto& tf : c.tuple_fields) {
                    out.tuple_fields.push_back(clone_tuple_field(tf));
                }
                out.map_fields.reserve(c.map_fields.size());
                for (const auto& mf : c.map_fields) {
                    out.map_fields.push_back(clone_map_field(mf));
                }
                return out;
            } else if constexpr (std::is_same_v<T, DistinctClause>) {
                DistinctClause out;
                out.fields.reserve(c.fields.size());
                for (const auto& f : c.fields) {
                    out.fields.push_back(clone_field(f));
                }
                return out;
            } else if constexpr (std::is_same_v<T, UpdateClause>) {
                UpdateClause out;
                out.fields.reserve(c.fields.size());
                for (const auto& f : c.fields) {
                    out.fields.push_back(clone_field(f));
                }
                out.tuple_fields.reserve(c.tuple_fields.size());
                for (const auto& tf : c.tuple_fields) {
                    out.tuple_fields.push_back(clone_tuple_field(tf));
                }
                out.map_fields.reserve(c.map_fields.size());
                for (const auto& mf : c.map_fields) {
                    out.map_fields.push_back(clone_map_field(mf));
                }
                out.merge_expr = c.merge_expr ? clone_expr(*c.merge_expr) : nullptr;
                return out;
            } else if constexpr (std::is_same_v<T, RenameClause>) {
                RenameClause out;
                out.fields.reserve(c.fields.size());
                for (const auto& f : c.fields) {
                    out.fields.push_back(clone_field(f));
                }
                return out;
            } else if constexpr (std::is_same_v<T, HeadClause>) {
                return HeadClause{.count = clone_expr(*c.count)};
            } else if constexpr (std::is_same_v<T, TailClause>) {
                return TailClause{.count = clone_expr(*c.count)};
            } else if constexpr (std::is_same_v<T, ByClause>) {
                ByClause out{.keys = {}, .is_braced = c.is_braced};
                out.keys.reserve(c.keys.size());
                for (const auto& f : c.keys) {
                    out.keys.push_back(clone_field(f));
                }
                return out;
            } else if constexpr (std::is_same_v<T, MeltClause>) {
                MeltClause out;
                out.id_fields.reserve(c.id_fields.size());
                for (const auto& f : c.id_fields) {
                    out.id_fields.push_back(clone_field(f));
                }
                return out;
            } else if constexpr (std::is_same_v<T, ModelClause>) {
                ModelClause out{.formula = c.formula, .params = {}};
                out.params.reserve(c.params.size());
                for (const auto& p : c.params) {
                    out.params.push_back(ModelParam{.name = p.name, .value = clone_expr(*p.value)});
                }
                return out;
            } else if constexpr (std::is_same_v<T, MapClause>) {
                MapClause out;
                out.fields.reserve(c.fields.size());
                for (const auto& f : c.fields) {
                    out.fields.push_back(clone_field(f));
                }
                return out;
            } else {
                return Clause{c};
            }
        },
        clause);
}

auto clone_expr(const Expr& expr) -> ExprPtr {
    return std::visit(
        [](const auto& node) -> ExprPtr {
            using T = std::decay_t<decltype(node)>;
            auto out = std::make_unique<Expr>();
            if constexpr (std::is_same_v<T, IdentifierExpr> || std::is_same_v<T, LiteralExpr>) {
                out->node = node;
            } else if constexpr (std::is_same_v<T, CaseExpr>) {
                CaseExpr case_expr{
                    .selector = nullptr, .arms = {}, .else_value = clone_expr(*node.else_value)};
                if (node.selector != nullptr) {
                    case_expr.selector = clone_expr(*node.selector);
                }
                case_expr.arms.reserve(node.arms.size());
                for (const auto& arm : node.arms) {
                    case_expr.arms.push_back(CaseArm{.condition = clone_expr(*arm.condition),
                                                     .value = clone_expr(*arm.value)});
                }
                out->node = std::move(case_expr);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                CallExpr call{.callee = node.callee, .args = {}, .named_args = {}};
                call.args.reserve(node.args.size());
                for (const auto& arg : node.args) {
                    call.args.push_back(clone_expr(*arg));
                }
                call.named_args.reserve(node.named_args.size());
                for (const auto& named : node.named_args) {
                    call.named_args.push_back(
                        NamedArg{.name = named.name, .value = clone_expr(*named.value)});
                }
                out->node = std::move(call);
            } else if constexpr (std::is_same_v<T, RankExpr>) {
                RankExpr rank{
                    .order_keys = node.order_keys,
                    .explicit_order = node.explicit_order,
                    .named_args = {},
                };
                rank.named_args.reserve(node.named_args.size());
                for (const auto& named : node.named_args) {
                    rank.named_args.push_back(
                        NamedArg{.name = named.name, .value = clone_expr(*named.value)});
                }
                out->node = std::move(rank);
            } else if constexpr (std::is_same_v<T, UnaryExpr>) {
                out->node = UnaryExpr{.op = node.op, .expr = clone_expr(*node.expr)};
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                out->node = BinaryExpr{
                    .op = node.op,
                    .left = clone_expr(*node.left),
                    .right = clone_expr(*node.right),
                };
            } else if constexpr (std::is_same_v<T, GroupExpr>) {
                out->node = GroupExpr{.expr = clone_expr(*node.expr)};
            } else if constexpr (std::is_same_v<T, BlockExpr>) {
                BlockExpr block{.base = clone_expr(*node.base), .clauses = {}};
                block.clauses.reserve(node.clauses.size());
                for (const auto& clause : node.clauses) {
                    block.clauses.push_back(clone_clause(clause));
                }
                out->node = std::move(block);
            } else if constexpr (std::is_same_v<T, JoinExpr>) {
                // Every field, named. A field left out here is not a compile
                // error, just a default -- so a clone would quietly turn
                // `nulls equal` into `nulls never` and drop `expect`, and the
                // same source text would mean different things depending only
                // on whether it was cloned. I could not reach this with a
                // JoinExpr: UDF inlining takes another route for joins, and
                // the two callers substitute into scalar bodies. It is written
                // out anyway because the next field added is the one that gets
                // forgotten, and -Wmissing-designated-field-initializers only
                // warns once someone reads the build log.
                JoinExpr join{.kind = node.kind,
                              .left = clone_expr(*node.left),
                              .right = clone_expr(*node.right),
                              .keys = node.keys,
                              .predicate = {},
                              .suffix = node.suffix,
                              .null_match = node.null_match,
                              .expect = node.expect,
                              .take = node.take,
                              .asof = node.asof};
                if (node.predicate.has_value()) {
                    join.predicate = clone_expr(**node.predicate);
                }
                out->node = std::move(join);
            } else if constexpr (std::is_same_v<T, StreamExpr>) {
                StreamExpr stream{.source = clone_expr(*node.source),
                                  .transform = {},
                                  .sink_callee = node.sink_callee,
                                  .sink_args = {}};
                stream.transform.reserve(node.transform.size());
                for (const auto& clause : node.transform) {
                    stream.transform.push_back(clone_clause(clause));
                }
                stream.sink_args.reserve(node.sink_args.size());
                for (const auto& arg : node.sink_args) {
                    stream.sink_args.push_back(clone_expr(*arg));
                }
                out->node = std::move(stream);
            } else if constexpr (std::is_same_v<T, ArrayLiteralExpr>) {
                ArrayLiteralExpr arr;
                arr.elements.reserve(node.elements.size());
                for (const auto& elem : node.elements) {
                    arr.elements.push_back(clone_expr(*elem));
                }
                out->node = std::move(arr);
            } else if constexpr (std::is_same_v<T, AscribeExpr>) {
                out->node = AscribeExpr{.base = clone_expr(*node.base), .type = node.type};
            } else {
                TableExpr table;
                table.columns.reserve(node.columns.size());
                for (const auto& col : node.columns) {
                    table.columns.push_back(
                        TableColumnDef{.name = col.name, .expr = clone_expr(*col.expr)});
                }
                out->node = std::move(table);
            }
            return out;
        },
        expr.node);
}

using TableRefCounts = robin_hood::unordered_map<std::string, std::size_t>;

void count_table_refs(const Expr& expr, bool table_position, TableRefCounts& counts);

void count_table_refs(const ExprPtr& expr, bool table_position, TableRefCounts& counts) {
    if (expr != nullptr) {
        count_table_refs(*expr, table_position, counts);
    }
}

void count_table_refs_fields(const std::vector<Field>& fields, TableRefCounts& counts) {
    for (const auto& field : fields) {
        count_table_refs(field.expr, false, counts);
    }
}

/// Walk one block clause. Clause expressions are expression positions — a bare
/// identifier there is a column or scalar, never a table — but they can hold
/// table subqueries (`scalar(t[...])`), so they are still walked.
void count_table_refs_clause(const Clause& clause, TableRefCounts& counts) {
    std::visit(
        [&](const auto& c) {
            using T = std::decay_t<decltype(c)>;
            if constexpr (std::is_same_v<T, FilterClause>) {
                count_table_refs(c.predicate, false, counts);
            } else if constexpr (std::is_same_v<T, SelectClause> ||
                                 std::is_same_v<T, UpdateClause>) {
                count_table_refs_fields(c.fields, counts);
                for (const auto& tuple : c.tuple_fields) {
                    count_table_refs(tuple.expr, false, counts);
                }
                for (const auto& map_field : c.map_fields) {
                    count_table_refs(map_field.where_expr, false, counts);
                    count_table_refs(map_field.expr, false, counts);
                }
                if constexpr (std::is_same_v<T, UpdateClause>) {
                    count_table_refs(c.merge_expr, false, counts);
                    count_table_refs(c.guard, false, counts);
                }
            } else if constexpr (std::is_same_v<T, DistinctClause> ||
                                 std::is_same_v<T, RenameClause>) {
                count_table_refs_fields(c.fields, counts);
            } else if constexpr (std::is_same_v<T, MeltClause>) {
                count_table_refs_fields(c.id_fields, counts);
            } else if constexpr (std::is_same_v<T, ByClause>) {
                count_table_refs_fields(c.keys, counts);
            } else if constexpr (std::is_same_v<T, HeadClause> || std::is_same_v<T, TailClause>) {
                count_table_refs(c.count, false, counts);
            } else if constexpr (std::is_same_v<T, ModelClause>) {
                for (const auto& param : c.params) {
                    count_table_refs(param.value, false, counts);
                }
            }
        },
        clause);
}

/// Count how many times each name occurs in TABLE position: the base of a
/// block, either side of a join, or a group/ascription wrapping one. Used by
/// whole-script lowering to find bindings worth materializing once instead of
/// cloning per reference. Undercounting is safe — the binding is inlined
/// exactly as before — so ambiguous positions (call arguments, clause
/// expressions) do not count bare identifiers.
void count_table_refs(const Expr& expr, bool table_position, TableRefCounts& counts) {
    std::visit(
        [&](const auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, IdentifierExpr>) {
                if (table_position) {
                    ++counts[node.name];
                }
            } else if constexpr (std::is_same_v<T, LiteralExpr>) {
                // Reads nothing.
            } else if constexpr (std::is_same_v<T, CaseExpr>) {
                count_table_refs(node.selector, false, counts);
                for (const auto& arm : node.arms) {
                    count_table_refs(arm.condition, false, counts);
                    count_table_refs(arm.value, false, counts);
                }
                count_table_refs(node.else_value, false, counts);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                for (const auto& arg : node.args) {
                    count_table_refs(arg, false, counts);
                }
                for (const auto& named : node.named_args) {
                    count_table_refs(named.value, false, counts);
                }
            } else if constexpr (std::is_same_v<T, RankExpr>) {
                for (const auto& named : node.named_args) {
                    count_table_refs(named.value, false, counts);
                }
            } else if constexpr (std::is_same_v<T, UnaryExpr>) {
                count_table_refs(node.expr, false, counts);
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                count_table_refs(node.left, false, counts);
                count_table_refs(node.right, false, counts);
            } else if constexpr (std::is_same_v<T, GroupExpr>) {
                count_table_refs(node.expr, table_position, counts);
            } else if constexpr (std::is_same_v<T, BlockExpr>) {
                count_table_refs(node.base, true, counts);
                for (const auto& clause : node.clauses) {
                    count_table_refs_clause(clause, counts);
                }
            } else if constexpr (std::is_same_v<T, JoinExpr>) {
                count_table_refs(node.left, true, counts);
                count_table_refs(node.right, true, counts);
                if (node.predicate.has_value()) {
                    count_table_refs(*node.predicate, false, counts);
                }
            } else if constexpr (std::is_same_v<T, StreamExpr>) {
                count_table_refs(node.source, false, counts);
                for (const auto& clause : node.transform) {
                    count_table_refs_clause(clause, counts);
                }
                for (const auto& arg : node.sink_args) {
                    count_table_refs(arg, false, counts);
                }
            } else if constexpr (std::is_same_v<T, ArrayLiteralExpr>) {
                for (const auto& element : node.elements) {
                    count_table_refs(element, false, counts);
                }
            } else if constexpr (std::is_same_v<T, TableExpr>) {
                for (const auto& column : node.columns) {
                    count_table_refs(column.expr, false, counts);
                }
                count_table_refs(node.row_count, false, counts);
            } else if constexpr (std::is_same_v<T, AscribeExpr>) {
                count_table_refs(node.base, table_position, counts);
            }
        },
        expr.node);
}

/// True when re-running `plan` per consumer would repeat real computation:
/// a join, aggregation, de-duplication, sort, reshape, or computed columns
/// (an update re-runs its per-row kernels). A scan/filter/project chain stays
/// inlined — each consumer then keeps its own selection and column pushdown,
/// which is worth more than sharing the cheap pass.
auto contains_expensive_node(const ir::Node& node) -> bool {
    switch (node.kind()) {
        case ir::NodeKind::Join:
        case ir::NodeKind::Aggregate:
        case ir::NodeKind::Distinct:
        case ir::NodeKind::Order:
        case ir::NodeKind::Index:
        case ir::NodeKind::TopK:
        case ir::NodeKind::Update:
        case ir::NodeKind::Window:
        case ir::NodeKind::Resample:
        case ir::NodeKind::Melt:
        case ir::NodeKind::Dcast:
        case ir::NodeKind::Cov:
        case ir::NodeKind::Corr:
        case ir::NodeKind::Transpose:
        case ir::NodeKind::Matmul:
        case ir::NodeKind::Model:
            return true;
        default:
            break;
    }
    return std::ranges::any_of(node.children(), [](const auto& child) {
        return child != nullptr && contains_expensive_node(*child);
    });
}

/// Whether `expr` is a `collect(...)` call: the user asked for the binding to
/// be materialized once, however cheap or rarely read.
auto is_collect_call(const Expr& expr) -> bool {
    const auto* call = std::get_if<CallExpr>(&expr.node);
    return call != nullptr && call->callee == "collect" && call->args.size() == 1;
}

/// Look through redundant parentheses.
auto unwrap_group(const Expr& expr) -> const Expr& {
    const Expr* current = &expr;
    while (const auto* group = std::get_if<GroupExpr>(&current->node)) {
        current = group->expr.get();
    }
    return *current;
}

/// Conservative structural identity for scalar-subquery reuse. Parentheses do
/// not matter; names, literal types and every supported clause field do. An
/// unhandled AST form simply misses this optimization. Purity is checked on
/// the lowered plan separately, so matching syntax never implies safe reuse.
auto same_subquery_expr(const Expr* lhs, const Expr* rhs) -> bool;

auto same_subquery_fields(const std::vector<Field>& lhs, const std::vector<Field>& rhs) -> bool {
    return std::ranges::equal(lhs, rhs, [](const Field& a, const Field& b) {
        return a.name == b.name && same_subquery_expr(a.expr.get(), b.expr.get());
    });
}

auto same_subquery_clause(const Clause& lhs, const Clause& rhs) -> bool {
    return std::visit(
        [&](const auto& a) -> bool {
            using T = std::decay_t<decltype(a)>;
            const auto* b = std::get_if<T>(&rhs);
            if (b == nullptr)
                return false;
            if constexpr (std::is_same_v<T, FilterClause>) {
                return same_subquery_expr(a.predicate.get(), b->predicate.get());
            } else if constexpr (std::is_same_v<T, SelectClause> ||
                                 std::is_same_v<T, UpdateClause>) {
                if (!a.tuple_fields.empty() || !b->tuple_fields.empty() || !a.map_fields.empty() ||
                    !b->map_fields.empty())
                    return false;
                if constexpr (std::is_same_v<T, UpdateClause>) {
                    if (!same_subquery_expr(a.merge_expr.get(), b->merge_expr.get()) ||
                        !same_subquery_expr(a.guard.get(), b->guard.get()))
                        return false;
                }
                return same_subquery_fields(a.fields, b->fields);
            } else if constexpr (std::is_same_v<T, DistinctClause> ||
                                 std::is_same_v<T, RenameClause>) {
                return same_subquery_fields(a.fields, b->fields);
            } else if constexpr (std::is_same_v<T, ByClause>) {
                return same_subquery_fields(a.keys, b->keys);
            } else if constexpr (std::is_same_v<T, OrderClause>) {
                return a.is_index == b->is_index && a.time_key == b->time_key &&
                       std::ranges::equal(
                           a.keys, b->keys, [](const OrderKey& x, const OrderKey& y) {
                               return x.name == y.name && x.ascending == y.ascending &&
                                      x.nulls_first == y.nulls_first;
                           });
            } else if constexpr (std::is_same_v<T, HeadClause> || std::is_same_v<T, TailClause>) {
                return same_subquery_expr(a.count.get(), b->count.get());
            } else {
                return false;
            }
        },
        lhs);
}

auto same_subquery_expr(const Expr* lhs, const Expr* rhs) -> bool {
    if (lhs == nullptr || rhs == nullptr)
        return lhs == rhs;
    const Expr& left = unwrap_group(*lhs);
    const Expr& right = unwrap_group(*rhs);
    return std::visit(
        [&](const auto& a) -> bool {
            using T = std::decay_t<decltype(a)>;
            const auto* b = std::get_if<T>(&right.node);
            if (b == nullptr)
                return false;
            if constexpr (std::is_same_v<T, IdentifierExpr>) {
                return a.name == b->name && a.lexical == b->lexical;
            } else if constexpr (std::is_same_v<T, LiteralExpr>) {
                return std::visit(
                    [&](const auto& value) -> bool {
                        using V = std::decay_t<decltype(value)>;
                        const auto* other = std::get_if<V>(&b->value);
                        if (other == nullptr)
                            return false;
                        if constexpr (std::is_same_v<V, DurationLiteral>) {
                            return value.text == other->text;
                        } else if constexpr (std::is_same_v<V, double>) {
                            return std::bit_cast<std::uint64_t>(value) ==
                                   std::bit_cast<std::uint64_t>(*other);
                        } else {
                            return value == *other;
                        }
                    },
                    a.value);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                return a.callee == b->callee &&
                       std::ranges::equal(a.args, b->args,
                                          [](const ExprPtr& x, const ExprPtr& y) {
                                              return same_subquery_expr(x.get(), y.get());
                                          }) &&
                       std::ranges::equal(
                           a.named_args, b->named_args, [](const NamedArg& x, const NamedArg& y) {
                               return x.name == y.name &&
                                      same_subquery_expr(x.value.get(), y.value.get());
                           });
            } else if constexpr (std::is_same_v<T, UnaryExpr>) {
                return a.op == b->op && same_subquery_expr(a.expr.get(), b->expr.get());
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                return a.op == b->op && same_subquery_expr(a.left.get(), b->left.get()) &&
                       same_subquery_expr(a.right.get(), b->right.get());
            } else if constexpr (std::is_same_v<T, BlockExpr>) {
                return same_subquery_expr(a.base.get(), b->base.get()) &&
                       std::ranges::equal(a.clauses, b->clauses, same_subquery_clause);
            } else if constexpr (std::is_same_v<T, JoinExpr>) {
                return a.kind == b->kind && a.keys == b->keys && a.suffix == b->suffix &&
                       a.null_match == b->null_match && a.expect == b->expect &&
                       a.take == b->take && same_subquery_expr(a.left.get(), b->left.get()) &&
                       same_subquery_expr(a.right.get(), b->right.get()) &&
                       a.predicate.has_value() == b->predicate.has_value() &&
                       (!a.predicate.has_value() ||
                        same_subquery_expr(a.predicate->get(), b->predicate->get()));
            } else if constexpr (std::is_same_v<T, ArrayLiteralExpr>) {
                return std::ranges::equal(a.elements, b->elements,
                                          [](const ExprPtr& x, const ExprPtr& y) {
                                              return same_subquery_expr(x.get(), y.get());
                                          });
            } else if constexpr (std::is_same_v<T, TableExpr>) {
                return same_subquery_expr(a.row_count.get(), b->row_count.get()) &&
                       std::ranges::equal(a.columns, b->columns,
                                          [](const TableColumnDef& x, const TableColumnDef& y) {
                                              return x.name == y.name &&
                                                     same_subquery_expr(x.expr.get(), y.expr.get());
                                          });
            } else {
                return false;
            }
        },
        left.node);
}

/// The call `expr` is, if it calls `callee`; null otherwise.
/// The built-in enum a built-in function's positional parameter takes
/// (SPEC.md Section 3.7), or null for an ordinary value parameter.
auto builtin_enum_parameter(std::string_view callee, std::size_t index) -> const BuiltinEnum* {
    if (callee == "round" && index == 1) {
        return &round_mode_enum();
    }
    return nullptr;
}

/// Lower an argument passed to a parameter of enum `type`: `Member` or
/// `Type::Member`, written into the IR as its canonical `Type::Member` string.
/// Enum values have no other source -- no column or binding holds one -- so a
/// bare name here is a member or an error, never a column or `let`.
auto lower_enum_argument(const BuiltinEnum& type, std::string_view callee, const Expr& arg)
    -> std::expected<ir::Expr, LowerError> {
    const auto* ident = std::get_if<IdentifierExpr>(&unwrap_group(arg).node);
    if (ident == nullptr || ident->lexical) {
        return std::unexpected(LowerError{
            .message = std::string(callee) + "(): expected a " + std::string(type.name) +
                       " such as " + std::string(type.members.front()) + " or " +
                       std::string(type.name) + "::" + std::string(type.members.front())});
    }
    auto member = resolve_enum_member(type, ident->name);
    if (!member.has_value()) {
        return std::unexpected(
            LowerError{.message = std::string(callee) + "(): " + member.error()});
    }
    return ir::Expr{.node = ir::Literal{.value = qualified_enum_member(type, *member)}};
}

auto as_call(const Expr& expr, std::string_view callee) -> const CallExpr* {
    const auto* call = std::get_if<CallExpr>(&unwrap_group(expr).node);
    return call != nullptr && call->callee == callee ? call : nullptr;
}

/// A `scalar(table_expr)` correlated-subquery call, if `expr` is one.
///
/// The one-argument form is the subquery; the REPL's older `scalar(table,
/// column)` value extractor keeps the two-argument form, so arity is what
/// tells them apart.
auto as_scalar_subquery(const Expr& expr) -> const CallExpr* {
    const auto* call = as_call(expr, "scalar");
    if (call == nullptr || call->args.size() != 1) {
        return nullptr;
    }
    return call;
}

/// Calls `fn` on each direct subexpression of a row expression: a call's
/// positional and named arguments, an operator's operands, a parenthesised
/// expression, and a `case`'s selector, conditions, values and fallback.
/// Other nodes (tables, blocks, joins, ...) hold no row subexpression.
template <typename E, typename Fn>
    requires std::same_as<std::remove_const_t<E>, Expr>
void for_each_row_child(E& expr, const Fn& fn) {
    const auto visit = [&](auto& ptr) {
        if (ptr != nullptr) {
            fn(*ptr);
        }
    };
    std::visit(
        [&](auto& node) {
            using T = std::remove_cvref_t<decltype(node)>;
            if constexpr (std::is_same_v<T, CallExpr>) {
                for (auto& arg : node.args) {
                    visit(arg);
                }
                for (auto& named : node.named_args) {
                    visit(named.value);
                }
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                visit(node.left);
                visit(node.right);
            } else if constexpr (std::is_same_v<T, UnaryExpr> || std::is_same_v<T, GroupExpr>) {
                visit(node.expr);
            } else if constexpr (std::is_same_v<T, CaseExpr>) {
                visit(node.selector);
                for (auto& arm : node.arms) {
                    visit(arm.condition);
                    visit(arm.value);
                }
                visit(node.else_value);
            }
        },
        expr.node);
}

}  // namespace

namespace {

template <typename Match>
auto any_in_clause(const Clause& clause, const Match& matches) -> bool;

/// True when `matches` holds for `expr`, for an expression anywhere in it, or
/// for a clause of a block anywhere in it. Visits every one until then.
// NOLINTNEXTLINE(misc-no-recursion)
template <typename Match>
auto any_in_expr(const Expr& expr, const Match& matches) -> bool {
    if (matches(expr)) {
        return true;
    }
    return std::visit(
        [&](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            const auto in = [&](const ExprPtr& child) {
                return child != nullptr && any_in_expr(*child, matches);
            };
            if constexpr (std::is_same_v<T, CallExpr>) {
                return std::ranges::any_of(node.args, in) ||
                       std::ranges::any_of(node.named_args,
                                           [&](const NamedArg& a) { return in(a.value); });
            } else if constexpr (std::is_same_v<T, CaseExpr>) {
                return in(node.selector) || in(node.else_value) ||
                       std::ranges::any_of(node.arms, [&](const CaseArm& arm) {
                           return in(arm.condition) || in(arm.value);
                       });
            } else if constexpr (std::is_same_v<T, RankExpr>) {
                return std::ranges::any_of(node.named_args,
                                           [&](const NamedArg& a) { return in(a.value); });
            } else if constexpr (std::is_same_v<T, UnaryExpr> || std::is_same_v<T, GroupExpr>) {
                return in(node.expr);
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                return in(node.left) || in(node.right);
            } else if constexpr (std::is_same_v<T, AscribeExpr>) {
                return in(node.base);
            } else if constexpr (std::is_same_v<T, ArrayLiteralExpr>) {
                return std::ranges::any_of(node.elements, in);
            } else if constexpr (std::is_same_v<T, TableExpr>) {
                return in(node.row_count) ||
                       std::ranges::any_of(node.columns,
                                           [&](const TableColumnDef& c) { return in(c.expr); });
            } else if constexpr (std::is_same_v<T, BlockExpr>) {
                return in(node.base) || std::ranges::any_of(node.clauses, [&](const Clause& c) {
                           return any_in_clause(c, matches);
                       });
            } else if constexpr (std::is_same_v<T, JoinExpr>) {
                return in(node.left) || in(node.right) ||
                       (node.predicate.has_value() && in(*node.predicate));
            } else if constexpr (std::is_same_v<T, StreamExpr>) {
                return in(node.source) || std::ranges::any_of(node.sink_args, in) ||
                       std::ranges::any_of(node.transform, [&](const Clause& c) {
                           return any_in_clause(c, matches);
                       });
            } else {
                return false;  // IdentifierExpr, LiteralExpr
            }
        },
        expr.node);
}

// NOLINTNEXTLINE(misc-no-recursion)
template <typename Match>
auto any_in_clause(const Clause& clause, const Match& matches) -> bool {
    if (matches(clause)) {
        return true;
    }
    return std::visit(
        [&](const auto& c) -> bool {
            using T = std::decay_t<decltype(c)>;
            const auto in = [&](const ExprPtr& expr) {
                return expr != nullptr && any_in_expr(*expr, matches);
            };
            const auto in_fields = [&](const std::vector<Field>& fields) {
                return std::ranges::any_of(fields, [&](const Field& f) { return in(f.expr); });
            };
            const auto in_tuple_fields = [&](const std::vector<TupleField>& fields) {
                return std::ranges::any_of(fields, [&](const TupleField& f) { return in(f.expr); });
            };
            const auto in_map_fields = [&](const std::vector<MapField>& fields) {
                return std::ranges::any_of(
                    fields, [&](const MapField& f) { return in(f.expr) || in(f.where_expr); });
            };
            if constexpr (std::is_same_v<T, FilterClause>) {
                return in(c.predicate);
            } else if constexpr (std::is_same_v<T, SelectClause> ||
                                 std::is_same_v<T, UpdateClause>) {
                if constexpr (std::is_same_v<T, UpdateClause>) {
                    if (in(c.merge_expr) || in(c.guard)) {
                        return true;
                    }
                }
                return in_fields(c.fields) || in_tuple_fields(c.tuple_fields) ||
                       in_map_fields(c.map_fields);
            } else if constexpr (std::is_same_v<T, DistinctClause> ||
                                 std::is_same_v<T, RenameClause> || std::is_same_v<T, MapClause>) {
                return in_fields(c.fields);
            } else if constexpr (std::is_same_v<T, ByClause>) {
                return in_fields(c.keys);
            } else if constexpr (std::is_same_v<T, MeltClause>) {
                return in_fields(c.id_fields);
            } else if constexpr (std::is_same_v<T, HeadClause> || std::is_same_v<T, TailClause>) {
                return in(c.count);
            } else if constexpr (std::is_same_v<T, ModelClause>) {
                return std::ranges::any_of(c.params,
                                           [&](const ModelParam& p) { return in(p.value); });
            } else {
                return false;  // clauses with no expressions
            }
        },
        clause);
}

struct MatchCall {
    const CallPredicate* matches;

    auto operator()(const Expr& expr) const -> bool {
        const auto* call = std::get_if<CallExpr>(&expr.node);
        return call != nullptr && (*matches)(call->callee);
    }
    auto operator()(const Clause& /*clause*/) const -> bool { return false; }
};

/// Matches nothing, so that the walk visits everything.
struct CollectNames {
    robin_hood::unordered_set<std::string>* names;

    auto operator()(const Expr& expr) const -> bool {
        if (const auto* ident = std::get_if<IdentifierExpr>(&expr.node)) {
            names->insert(ident->name);
        } else if (const auto* call = std::get_if<CallExpr>(&expr.node)) {
            names->insert(call->callee);
        } else if (const auto* stream = std::get_if<StreamExpr>(&expr.node)) {
            names->insert(stream->sink_callee);
        }
        return false;
    }
    auto operator()(const Clause& clause) const -> bool {
        const auto add_sources = [&](const std::vector<MapField>& fields) {
            for (const auto& field : fields) {
                for (const auto& binding : field.bindings) {
                    names->insert(binding.source_name);
                }
            }
        };
        if (const auto* select = std::get_if<SelectClause>(&clause)) {
            add_sources(select->map_fields);
        } else if (const auto* update = std::get_if<UpdateClause>(&clause)) {
            add_sources(update->map_fields);
        }
        return false;
    }
};

}  // namespace

auto contains_call_if(const Expr& expr, const CallPredicate& matches) -> bool {
    return any_in_expr(expr, MatchCall{&matches});
}

auto clause_contains_call_if(const Clause& clause, const CallPredicate& matches) -> bool {
    return any_in_clause(clause, MatchCall{&matches});
}

auto mentioned_names(const Expr& expr) -> robin_hood::unordered_set<std::string> {
    robin_hood::unordered_set<std::string> names;
    static_cast<void>(any_in_expr(expr, CollectNames{&names}));
    return names;
}

namespace {

auto table_function_needs_statements(const FunctionDecl& fn, const FunctionLookup& lookup,
                                     robin_hood::unordered_set<std::string>& visiting) -> bool {
    if (!visiting.insert(fn.name).second) {
        return false;  // a recursive call finds nothing its first visit does not
    }
    const auto calls_one = [&](const Expr& expr) {
        return contains_call_if(expr, [&](std::string_view callee) {
            const FunctionDecl* inner = lookup(callee);
            return inner != nullptr && table_function_needs_statements(*inner, lookup, visiting);
        });
    };
    for (const auto& stmt : fn.body) {
        if (const auto* let = std::get_if<LetStmt>(&stmt); let != nullptr && let->value) {
            if (reads_table_scalars(*let->value) || calls_one(*let->value)) {
                return true;
            }
        } else if (const auto* expr = std::get_if<ExprStmt>(&stmt);
                   expr != nullptr && expr->expr && calls_one(*expr->expr)) {
            return true;
        }
    }
    return false;
}

}  // namespace

auto evaluated_once(const Expr& expr, const FunctionLookup& lookup,
                    const CallPredicate& once_extern) -> bool {
    robin_hood::unordered_set<std::string> visiting;
    const auto once = [&](const auto& self, const Expr& value) -> bool {
        return contains_call_if(value, [&](std::string_view callee) {
            if (const FunctionDecl* fn = lookup(callee); fn != nullptr) {
                // A recursive call adds nothing its first visit does not.
                return visiting.insert(fn->name).second &&
                       std::ranges::any_of(fn->body, [&](const FnStmt& stmt) {
                           const auto* let = std::get_if<LetStmt>(&stmt);
                           const auto* last = std::get_if<ExprStmt>(&stmt);
                           return (let != nullptr && self(self, *let->value)) ||
                                  (last != nullptr && self(self, *last->expr));
                       });
            }
            if (once_extern(callee)) {
                return true;
            }
            const auto* builtin = ir::builtin_function_info(callee);
            return builtin != nullptr && builtin->kind == ir::FnKind::Generator &&
                   !builtin->repeatable;
        });
    };
    return once(once, expr);
}

auto table_function_needs_statements(const FunctionDecl& fn, const FunctionLookup& lookup) -> bool {
    if (fn.return_type.kind != Type::Kind::DataFrame &&
        fn.return_type.kind != Type::Kind::TimeFrame) {
        return false;
    }
    robin_hood::unordered_set<std::string> visiting;
    return table_function_needs_statements(fn, lookup, visiting);
}

namespace {

/// True when any node anywhere in `expr` calls `callee`.
auto contains_call(const Expr& expr, std::string_view callee) -> bool {
    return contains_call_if(expr, [callee](std::string_view name) { return name == callee; });
}

/// Flatten a top-level `&&` chain into its conjuncts. Parentheses are looked
/// through, so the returned pointers are never GroupExprs.
void split_conjuncts(const Expr& expr, std::vector<const Expr*>& out) {
    const Expr& term = unwrap_group(expr);
    if (const auto* binary = std::get_if<BinaryExpr>(&term.node);
        binary != nullptr && binary->op == BinaryOp::And) {
        split_conjuncts(*binary->left, out);
        split_conjuncts(*binary->right, out);
        return;
    }
    out.push_back(&term);
}

/// Rebuild `terms` as one `&&` chain of clones.
auto clone_conjunction(const std::vector<const Expr*>& terms) -> ExprPtr {
    ExprPtr out = clone_expr(*terms.front());
    for (std::size_t i = 1; i < terms.size(); ++i) {
        auto conjunction = std::make_unique<Expr>();
        conjunction->node =
            BinaryExpr{.op = BinaryOp::And, .left = std::move(out), .right = clone_expr(*terms[i])};
        out = std::move(conjunction);
    }
    return out;
}

/// Fold lowered predicates into one `&&` chain.
auto fold_conjunction(std::vector<ir::Expr> terms) -> ir::Expr {
    ir::Expr out = std::move(terms.front());
    for (std::size_t i = 1; i < terms.size(); ++i) {
        out = ir::Expr{.node = ir::LogicalExpr{
                           .op = ir::LogicalOp::And,
                           .left = ir::make_expr_ptr(std::move(out)),
                           .right = ir::make_expr_ptr(std::move(terms[i])),
                       }};
    }
    return out;
}

/// Clone `expr` while substituting any IdentifierExpr whose name appears in
/// `subs` with a clone of the bound replacement. Used to inline an aggregate
/// UDF body's parameter references with the call's argument expressions.
auto substitute_params(const Expr& expr,
                       const robin_hood::unordered_map<std::string, const Expr*>& subs) -> ExprPtr {
    return std::visit(
        [&](const auto& node) -> ExprPtr {
            using T = std::decay_t<decltype(node)>;
            auto out = std::make_unique<Expr>();
            if constexpr (std::is_same_v<T, IdentifierExpr>) {
                if (const auto it = subs.find(node.name); it != subs.end()) {
                    return clone_expr(*it->second);
                }
                out->node = node;
            } else if constexpr (std::is_same_v<T, LiteralExpr>) {
                out->node = node;
            } else if constexpr (std::is_same_v<T, CaseExpr>) {
                CaseExpr case_expr{.selector = nullptr, .arms = {}, .else_value = nullptr};
                if (node.selector != nullptr) {
                    case_expr.selector = substitute_params(*node.selector, subs);
                }
                case_expr.arms.reserve(node.arms.size());
                for (const auto& arm : node.arms) {
                    case_expr.arms.push_back(CaseArm{
                        .condition = substitute_params(*arm.condition, subs),
                        .value = substitute_params(*arm.value, subs),
                    });
                }
                case_expr.else_value = substitute_params(*node.else_value, subs);
                out->node = std::move(case_expr);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                CallExpr call{.callee = node.callee, .args = {}, .named_args = {}};
                call.args.reserve(node.args.size());
                for (const auto& arg : node.args) {
                    call.args.push_back(substitute_params(*arg, subs));
                }
                call.named_args.reserve(node.named_args.size());
                for (const auto& named : node.named_args) {
                    call.named_args.push_back(NamedArg{
                        .name = named.name, .value = substitute_params(*named.value, subs)});
                }
                out->node = std::move(call);
            } else if constexpr (std::is_same_v<T, UnaryExpr>) {
                out->node = UnaryExpr{.op = node.op, .expr = substitute_params(*node.expr, subs)};
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                out->node = BinaryExpr{
                    .op = node.op,
                    .left = substitute_params(*node.left, subs),
                    .right = substitute_params(*node.right, subs),
                };
            } else if constexpr (std::is_same_v<T, GroupExpr>) {
                out->node = GroupExpr{.expr = substitute_params(*node.expr, subs)};
            } else {
                // Other expression shapes don't appear inside scalar/aggregate
                // UDF bodies in the supported single-expression form; fall back
                // to a plain deep clone to keep the substitution total.
                return clone_expr(expr);
            }
            return out;
        },
        expr.node);
}

/// True if `expr` is the `null` keyword, which the parser lowers to `__null()`.
auto is_null_literal(const Expr& expr) -> bool {
    const auto* call = std::get_if<CallExpr>(&expr.node);
    return call != nullptr && call->callee == "__null" && call->args.empty() &&
           call->named_args.empty();
}

/// A zero of a typed NULL's type: the stand-in a column stores under it.
auto zero_literal_of(const NullScalar& null) -> ir::Literal {
    switch (null.kind) {
        case ScalarKind::Int:
            return ir::Literal{.value = std::int64_t{0}};
        case ScalarKind::Double:
            return ir::Literal{.value = 0.0};
        case ScalarKind::Bool:
            return ir::Literal{.value = false};
        case ScalarKind::String:
            return ir::Literal{.value = std::string{}};
        case ScalarKind::Date:
            return ir::Literal{.value = Date{}};
        case ScalarKind::Timestamp:
            return ir::Literal{.value = Timestamp{}};
        case ScalarKind::Decimal:
            return ir::Literal{.value = DecimalValue{.units = 0, .type = null.decimal}};
    }
    return ir::Literal{.value = std::int64_t{0}};
}

/// A zero-valued literal of the same type as `like` — the stand-in stored for a
/// `null` series element, which the validity bitmap masks out. A Decimal keeps
/// `like`'s precision and scale so the column's unified type is unaffected.
auto placeholder_for(const ir::Literal& like) -> ir::Literal {
    return std::visit(
        [](const auto& v) -> ir::Literal {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, DecimalValue>) {
                return ir::Literal{.value = DecimalValue{.units = 0, .type = v.type}};
            } else if constexpr (std::is_same_v<T, NullScalar>) {
                return zero_literal_of(v);
            } else {
                return ir::Literal{.value = T{}};
            }
        },
        like.value);
}

auto extract_string_list(const Expr& expr) -> std::optional<std::vector<std::string>> {
    const auto* array = std::get_if<ArrayLiteralExpr>(&expr.node);
    if (array == nullptr) {
        return std::nullopt;
    }
    std::vector<std::string> values;
    values.reserve(array->elements.size());
    for (const auto& elem : array->elements) {
        const auto* lit = std::get_if<LiteralExpr>(&elem->node);
        if (lit == nullptr) {
            return std::nullopt;
        }
        const auto* text = std::get_if<std::string>(&lit->value);
        if (text == nullptr) {
            return std::nullopt;
        }
        values.push_back(*text);
    }
    return values;
}

auto infer_output_column_names(const ir::Node& node) -> std::optional<std::vector<std::string>> {
    using ir::NodeKind;

    switch (node.kind()) {
        case NodeKind::Project: {
            const auto& project = ir::node_cast<ir::ProjectNode>(node);
            std::vector<std::string> names;
            names.reserve(project.columns().size());
            for (const auto& col : project.columns()) {
                if (col.name.empty()) {
                    return std::nullopt;  // the time index, whose name only the runtime has
                }
                names.push_back(col.name);
            }
            return names;
        }
        case NodeKind::Aggregate: {
            const auto& agg = ir::node_cast<ir::AggregateNode>(node);
            std::vector<std::string> names;
            names.reserve(agg.group_by().size() + agg.aggregations().size());
            for (const auto& col : agg.group_by()) {
                names.push_back(col.name);
            }
            for (const auto& spec : agg.aggregations()) {
                names.push_back(spec.alias);
            }
            return names;
        }
        case NodeKind::Update: {
            const auto& update = ir::node_cast<ir::UpdateNode>(node);
            if (update.children().empty()) {
                return std::nullopt;
            }
            auto names = infer_output_column_names(*update.children().front());
            if (!names.has_value()) {
                return std::nullopt;
            }
            if (!update.tuple_fields().empty()) {
                return std::nullopt;
            }
            for (const auto& field : update.fields()) {
                const auto it = std::find(names->begin(), names->end(), field.alias);
                if (it == names->end()) {
                    names->push_back(field.alias);
                } else {
                    *it = field.alias;
                }
            }
            return names;
        }
        case NodeKind::Map: {
            const auto& map_node = ir::node_cast<ir::MapNode>(node);
            std::vector<std::string> names;
            names.reserve(map_node.fields().size());
            for (const auto& field : map_node.fields()) {
                names.push_back(field.alias);
            }
            return names;
        }
        case NodeKind::Rename: {
            const auto& rename = ir::node_cast<ir::RenameNode>(node);
            if (rename.children().empty()) {
                return std::nullopt;
            }
            auto names = infer_output_column_names(*rename.children().front());
            if (!names.has_value()) {
                return std::nullopt;
            }
            std::vector<std::string_view> input_names(names->begin(), names->end());
            const ir::ColumnNameMap mapping(rename.renames());
            if (!mapping.validate_input(input_names).has_value()) {
                return std::nullopt;
            }
            for (auto& name : *names) {
                name = mapping.output_name(name);
            }
            return names;
        }
        case NodeKind::Resample: {
            const auto& rs = ir::node_cast<ir::ResampleNode>(node);
            std::vector<std::string> names;
            names.reserve(rs.group_by().size() + rs.aggregations().size() + 1);
            names.emplace_back("_bucket");
            for (const auto& col : rs.group_by()) {
                names.push_back(col.name);
            }
            for (const auto& spec : rs.aggregations()) {
                names.push_back(spec.alias);
            }
            return names;
        }
        case NodeKind::AsTimeframe:
        case NodeKind::Index:
        case NodeKind::Ascribe:
        case NodeKind::CollectPoison:
        case NodeKind::Filter:
        case NodeKind::Distinct:
        case NodeKind::Order:
        case NodeKind::Head:
        case NodeKind::Tail:
        case NodeKind::FilterHead:
        case NodeKind::FilterTail:
        case NodeKind::TopK:
        case NodeKind::Rbind:
        case NodeKind::Window: {
            if (node.children().empty()) {
                return std::nullopt;
            }
            return infer_output_column_names(*node.children().front());
        }
        case NodeKind::Columns:
            return std::vector<std::string>{"name"};
        case NodeKind::Construct: {
            const auto& cn = ir::node_cast<ir::ConstructNode>(node);
            std::vector<std::string> names;
            names.reserve(cn.columns().size());
            for (const auto& col : cn.columns()) {
                names.push_back(col.name);
            }
            return names;
        }
        case NodeKind::Program: {
            const auto& program = ir::node_cast<ir::ProgramNode>(node);
            return infer_output_column_names(program.main_node());
        }
        case NodeKind::Scan:
        case NodeKind::ExternCall:
        case NodeKind::Join:
        case NodeKind::Melt:
        case NodeKind::Dcast:
        case NodeKind::Stream:
        case NodeKind::Cov:
        case NodeKind::Corr:
        case NodeKind::Transpose:
        case NodeKind::Matmul:
        case NodeKind::Model:
            return std::nullopt;
    }
    return std::nullopt;
}

auto compile_value_as_bool(const CompileTimeValue& value) -> std::optional<bool> {
    if (const auto* b = std::get_if<bool>(&value.value)) {
        return *b;
    }
    return std::nullopt;
}

auto compile_value_as_int(const CompileTimeValue& value) -> std::optional<std::int64_t> {
    if (const auto* i = std::get_if<std::int64_t>(&value.value)) {
        return *i;
    }
    return std::nullopt;
}

auto compile_values_equal(const CompileTimeValue& lhs, const CompileTimeValue& rhs) -> bool {
    return lhs.value == rhs.value;
}

auto eval_compile_expr(const Expr& expr,
                       const robin_hood::unordered_map<std::string, CompileTimeValue>& env)
    -> std::expected<CompileTimeValue, LowerError> {
    return std::visit(
        [&](const auto& node) -> std::expected<CompileTimeValue, LowerError> {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, IdentifierExpr>) {
                const auto it = env.find(node.name);
                if (it == env.end()) {
                    return std::unexpected(
                        LowerError{.message = "unknown compile-time map variable: " + node.name});
                }
                return it->second;
            } else if constexpr (std::is_same_v<T, LiteralExpr>) {
                if (const auto* i = std::get_if<std::int64_t>(&node.value)) {
                    return CompileTimeValue{.value = *i};
                }
                if (const auto* b = std::get_if<bool>(&node.value)) {
                    return CompileTimeValue{.value = *b};
                }
                if (const auto* s = std::get_if<std::string>(&node.value)) {
                    return CompileTimeValue{.value = *s};
                }
                return std::unexpected(
                    LowerError{.message = "unsupported literal in compile-time map expression"});
            } else if constexpr (std::is_same_v<T, GroupExpr>) {
                return eval_compile_expr(*node.expr, env);
            } else if constexpr (std::is_same_v<T, UnaryExpr>) {
                auto inner = eval_compile_expr(*node.expr, env);
                if (!inner.has_value()) {
                    return inner;
                }
                if (node.op == UnaryOp::Not) {
                    auto b = compile_value_as_bool(*inner);
                    if (!b.has_value()) {
                        return std::unexpected(LowerError{
                            .message = "compile-time map 'where' expects boolean expression"});
                    }
                    return CompileTimeValue{.value = !*b};
                }
                if (node.op == UnaryOp::Negate) {
                    auto i = compile_value_as_int(*inner);
                    if (!i.has_value()) {
                        return std::unexpected(LowerError{
                            .message = "compile-time map arithmetic expects integer operands"});
                    }
                    return CompileTimeValue{.value = -*i};
                }
                return std::unexpected(
                    LowerError{.message = "unsupported unary operator in compile-time map where"});
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                auto left = eval_compile_expr(*node.left, env);
                if (!left.has_value()) {
                    return left;
                }
                auto right = eval_compile_expr(*node.right, env);
                if (!right.has_value()) {
                    return right;
                }
                switch (node.op) {
                    case BinaryOp::And: {
                        auto lb = compile_value_as_bool(*left);
                        auto rb = compile_value_as_bool(*right);
                        if (!lb.has_value() || !rb.has_value()) {
                            return std::unexpected(LowerError{
                                .message = "compile-time map 'where' expects boolean operands"});
                        }
                        return CompileTimeValue{.value = *lb && *rb};
                    }
                    case BinaryOp::Or: {
                        auto lb = compile_value_as_bool(*left);
                        auto rb = compile_value_as_bool(*right);
                        if (!lb.has_value() || !rb.has_value()) {
                            return std::unexpected(LowerError{
                                .message = "compile-time map 'where' expects boolean operands"});
                        }
                        return CompileTimeValue{.value = *lb || *rb};
                    }
                    case BinaryOp::Eq:
                        return CompileTimeValue{
                            .value = compile_values_equal(*left, *right),
                        };
                    case BinaryOp::Ne:
                        return CompileTimeValue{
                            .value = !compile_values_equal(*left, *right),
                        };
                    case BinaryOp::Lt:
                    case BinaryOp::Le:
                    case BinaryOp::Gt:
                    case BinaryOp::Ge:
                    case BinaryOp::Add:
                    case BinaryOp::Sub: {
                        auto li = compile_value_as_int(*left);
                        auto ri = compile_value_as_int(*right);
                        if (!li.has_value() || !ri.has_value()) {
                            return std::unexpected(LowerError{
                                .message = "compile-time map arithmetic expects integer operands"});
                        }
                        switch (node.op) {
                            case BinaryOp::Lt:
                                return CompileTimeValue{.value = *li < *ri};
                            case BinaryOp::Le:
                                return CompileTimeValue{.value = *li <= *ri};
                            case BinaryOp::Gt:
                                return CompileTimeValue{.value = *li > *ri};
                            case BinaryOp::Ge:
                                return CompileTimeValue{.value = *li >= *ri};
                            case BinaryOp::Add:
                                return CompileTimeValue{.value = *li + *ri};
                            case BinaryOp::Sub:
                                return CompileTimeValue{.value = *li - *ri};
                            default:
                                break;
                        }
                        break;
                    }
                    default:
                        break;
                }
                return std::unexpected(
                    LowerError{.message = "unsupported operator in compile-time map where"});
            } else {
                return std::unexpected(
                    LowerError{.message = "unsupported expression in compile-time map where"});
            }
        },
        expr.node);
}

auto render_alias_template(const std::string& alias_template,
                           const robin_hood::unordered_map<std::string, CompileTimeValue>& env)
    -> std::expected<std::string, LowerError> {
    std::string rendered;
    rendered.reserve(alias_template.size());
    for (std::size_t i = 0; i < alias_template.size(); ++i) {
        if (alias_template[i] == '$' && i + 1 < alias_template.size() &&
            alias_template[i + 1] == '{') {
            const std::size_t end = alias_template.find('}', i + 2);
            if (end == std::string::npos) {
                return std::unexpected(
                    LowerError{.message = "unterminated ${...} in map field alias"});
            }
            const std::string key = alias_template.substr(i + 2, end - (i + 2));
            const auto it = env.find(key);
            if (it == env.end()) {
                return std::unexpected(
                    LowerError{.message = "unknown compile-time map variable in alias: " + key});
            }
            if (const auto* s = std::get_if<std::string>(&it->second.value)) {
                rendered += *s;
            } else if (const auto* n = std::get_if<std::int64_t>(&it->second.value)) {
                rendered += std::to_string(*n);
            } else if (const auto* b = std::get_if<bool>(&it->second.value)) {
                rendered += *b ? "true" : "false";
            }
            i = end;
            continue;
        }
        rendered.push_back(alias_template[i]);
    }
    return rendered;
}

auto substitute_map_expr(const Expr& expr,
                         const robin_hood::unordered_map<std::string, CompileTimeValue>& env)
    -> std::expected<ExprPtr, LowerError> {
    return std::visit(
        [&](const auto& node) -> std::expected<ExprPtr, LowerError> {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, IdentifierExpr> || std::is_same_v<T, LiteralExpr>) {
                auto out = std::make_unique<Expr>();
                out->node = node;
                return out;
            } else if constexpr (std::is_same_v<T, CaseExpr>) {
                CaseExpr case_expr{.selector = nullptr, .arms = {}, .else_value = nullptr};
                if (node.selector != nullptr) {
                    auto selector = substitute_map_expr(*node.selector, env);
                    if (!selector.has_value()) {
                        return selector;
                    }
                    case_expr.selector = std::move(*selector);
                }
                case_expr.arms.reserve(node.arms.size());
                for (const auto& arm : node.arms) {
                    auto condition = substitute_map_expr(*arm.condition, env);
                    if (!condition.has_value()) {
                        return condition;
                    }
                    auto value = substitute_map_expr(*arm.value, env);
                    if (!value.has_value()) {
                        return value;
                    }
                    case_expr.arms.push_back(
                        CaseArm{.condition = std::move(*condition), .value = std::move(*value)});
                }
                auto fallback = substitute_map_expr(*node.else_value, env);
                if (!fallback.has_value()) {
                    return fallback;
                }
                case_expr.else_value = std::move(*fallback);
                auto out = std::make_unique<Expr>();
                out->node = std::move(case_expr);
                return out;
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                if (node.callee == "get" && node.args.size() == 1 && node.named_args.empty()) {
                    if (const auto* ident = std::get_if<IdentifierExpr>(&node.args[0]->node)) {
                        const auto it = env.find(ident->name);
                        if (it == env.end()) {
                            return std::unexpected(LowerError{
                                .message =
                                    "unknown compile-time map variable in get(): " + ident->name});
                        }
                        const auto* name = std::get_if<std::string>(&it->second.value);
                        if (name == nullptr) {
                            return std::unexpected(LowerError{
                                .message = "get() expects a compile-time string variable"});
                        }
                        auto out = std::make_unique<Expr>();
                        out->node = IdentifierExpr{.name = *name};
                        return out;
                    }
                    if (const auto* lit = std::get_if<LiteralExpr>(&node.args[0]->node)) {
                        if (const auto* name = std::get_if<std::string>(&lit->value)) {
                            auto out = std::make_unique<Expr>();
                            out->node = IdentifierExpr{.name = *name};
                            return out;
                        }
                    }
                    return std::unexpected(LowerError{
                        .message =
                            "get() inside compile-time map expects an identifier or string"});
                }
                CallExpr call{.callee = node.callee, .args = {}, .named_args = {}};
                call.args.reserve(node.args.size());
                for (const auto& arg : node.args) {
                    auto lowered = substitute_map_expr(*arg, env);
                    if (!lowered.has_value()) {
                        return lowered;
                    }
                    call.args.push_back(std::move(*lowered));
                }
                call.named_args.reserve(node.named_args.size());
                for (const auto& named : node.named_args) {
                    auto lowered = substitute_map_expr(*named.value, env);
                    if (!lowered.has_value()) {
                        return lowered;
                    }
                    call.named_args.push_back(
                        NamedArg{.name = named.name, .value = std::move(*lowered)});
                }
                auto out = std::make_unique<Expr>();
                out->node = std::move(call);
                return out;
            } else if constexpr (std::is_same_v<T, RankExpr>) {
                RankExpr rank{
                    .order_keys = node.order_keys,
                    .explicit_order = node.explicit_order,
                    .named_args = {},
                };
                rank.named_args.reserve(node.named_args.size());
                for (const auto& named : node.named_args) {
                    auto lowered = substitute_map_expr(*named.value, env);
                    if (!lowered.has_value()) {
                        return lowered;
                    }
                    rank.named_args.push_back(
                        NamedArg{.name = named.name, .value = std::move(*lowered)});
                }
                auto out = std::make_unique<Expr>();
                out->node = std::move(rank);
                return out;
            } else if constexpr (std::is_same_v<T, UnaryExpr>) {
                auto inner = substitute_map_expr(*node.expr, env);
                if (!inner.has_value()) {
                    return inner;
                }
                auto out = std::make_unique<Expr>();
                out->node = UnaryExpr{.op = node.op, .expr = std::move(*inner)};
                return out;
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                auto left = substitute_map_expr(*node.left, env);
                if (!left.has_value()) {
                    return left;
                }
                auto right = substitute_map_expr(*node.right, env);
                if (!right.has_value()) {
                    return right;
                }
                auto out = std::make_unique<Expr>();
                out->node = BinaryExpr{
                    .op = node.op,
                    .left = std::move(*left),
                    .right = std::move(*right),
                };
                return out;
            } else if constexpr (std::is_same_v<T, GroupExpr>) {
                auto inner = substitute_map_expr(*node.expr, env);
                if (!inner.has_value()) {
                    return inner;
                }
                auto out = std::make_unique<Expr>();
                out->node = GroupExpr{.expr = std::move(*inner)};
                return out;
            } else {
                auto cloned = clone_expr(expr);
                return cloned;
            }
        },
        expr.node);
}

auto to_ir_effect_summary(const EffectSummary& src) -> ir::EffectSummary {
    return ir::EffectSummary{
        .mask = src.mask,
        .io_read_unscoped = src.io_read_unscoped,
        .io_write_unscoped = src.io_write_unscoped,
        .io_read_resources = src.io_read_resources,
        .io_write_resources = src.io_write_resources,
    };
}

auto to_ir_arg_mode(Param::Effect effect) -> ir::ArgMode {
    switch (effect) {
        case Param::Effect::Const:
            return ir::ArgMode::Const;
        case Param::Effect::Mutable:
            return ir::ArgMode::Mutable;
        case Param::Effect::Consume:
            return ir::ArgMode::Consume;
    }
    return ir::ArgMode::Const;
}

auto build_optimization_context(const EffectAnalysis& analysis) -> ir::OptimizationContext {
    ir::OptimizationContext context;
    context.callee_summaries.reserve(analysis.user_functions.size() + analysis.externs.size() +
                                     analysis.builtins.size());

    const auto append = [&](const robin_hood::unordered_map<std::string, CallableSummary>& src) {
        for (const auto& [name, callable] : src) {
            ir::CallableSummary dst;
            dst.effects = to_ir_effect_summary(callable.effects);
            dst.arg_modes.reserve(callable.param_modes.size());
            for (const auto& mode : callable.param_modes) {
                dst.arg_modes.push_back(to_ir_arg_mode(mode));
            }
            context.callee_summaries.insert_or_assign(name, std::move(dst));
        }
    };

    append(analysis.user_functions);
    append(analysis.externs);
    append(analysis.builtins);
    return context;
}

/// How many times `name` is scanned anywhere in `node`'s subtree.
auto count_scans_of(const ir::Node& node, const std::string& name) -> std::size_t {
    std::size_t count = 0;
    if (node.kind() == ir::NodeKind::Scan &&
        ir::node_cast<ir::ScanNode>(node).source_name() == name) {
        ++count;
    }
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            count += count_scans_of(*child, name);
        }
    }
    // Two node kinds own a nested plan that hangs off a field rather than off
    // children(): a Construct column (`Table { c = binding[...] }`) and an
    // Update tuple field. `splice_shared_plan` walks exactly the same set, so
    // the count and the replacement cannot disagree.
    if (node.kind() == ir::NodeKind::Construct) {
        for (const auto& column : ir::node_cast<ir::ConstructNode>(node).columns()) {
            if (column.expr_node != nullptr) {
                count += count_scans_of(*column.expr_node, name);
            }
        }
    }
    if (node.kind() == ir::NodeKind::Update) {
        for (const auto& field : ir::node_cast<ir::UpdateNode>(node).tuple_fields()) {
            if (field.source != nullptr) {
                count += count_scans_of(*field.source, name);
            }
        }
    }
    return count;
}

/// Replace every `Scan(name)` in `node` with `plan`.
///
/// `remaining` counts the scans still to be replaced across the whole script.
/// The last one takes `plan` itself; each earlier one gets a clone, and a clone
/// is a second evaluation, so it goes through `clone_replayable_subplan`. A
/// refused clone sets `failed` and stops the walk. With `copier`, for a plan that
/// is only looked at, any clone will do.
auto splice_shared_plan(ir::NodePtr node, const std::string& name, ir::NodePtr& plan,
                        std::size_t& remaining, std::uint64_t& next, bool& failed,
                        ir::Builder* copier = nullptr) -> ir::NodePtr {
    if (node == nullptr || failed) {
        return node;
    }
    if (node->kind() == ir::NodeKind::Scan &&
        ir::node_cast<ir::ScanNode>(*node).source_name() == name) {
        --remaining;
        if (remaining == 0) {
            return std::move(plan);
        }
        auto clone = copier != nullptr ? copier->clone_node(*plan)
                                       : ir::clone_replayable_subplan(*plan, next);
        if (clone == nullptr) {
            failed = true;
            return node;
        }
        return clone;
    }
    for (auto& child : node->mutable_children()) {
        child = splice_shared_plan(std::move(child), name, plan, remaining, next, failed, copier);
    }
    if (node->kind() == ir::NodeKind::Construct) {
        for (auto& column : ir::node_cast<ir::ConstructNode>(*node).mutable_columns()) {
            if (column.expr_node != nullptr) {
                column.expr_node = splice_shared_plan(std::move(column.expr_node), name, plan,
                                                      remaining, next, failed, copier);
            }
        }
    }
    if (node->kind() == ir::NodeKind::Update) {
        for (auto& field : ir::node_cast<ir::UpdateNode>(*node).mutable_tuple_fields()) {
            if (field.source != nullptr) {
                field.source = splice_shared_plan(std::move(field.source), name, plan, remaining,
                                                  next, failed, copier);
            }
        }
    }
    return node;
}

/// Splice each shared binding's plan back in where its references scan it.
///
/// `lower_script` shares a `let` that the batch executor materializes once,
/// leaving every reference to it as a `Scan(name)` the executor resolves
/// through its registry. `lower()` has to hand back ONE self-contained tree and
/// its callers -- the emitter, the parity runner -- have no such registry: the
/// emitter aborts with "ScanNode cannot be emitted". The plans used to be
/// dropped on the floor here, so `let t = Table(3)[update { k = 7 }];
/// (t join t on k)` aborted the compiler.
///
/// A shared binding has two or more references by construction, so all but one
/// are clones, and a clone is a second evaluation. A binding drawing from
/// `rand_uniform()` would then answer differently per reference, while the
/// batch executor -- materializing once -- answers the same everywhere. That is
/// an error here rather than a quiet divergence between the two engines.
///
/// Bindings are spliced in declaration order, into the preamble, the result and
/// each other's plans, since a later binding may reference an earlier one.
auto inline_shared_bindings(ScriptPlan& plan) -> std::optional<LowerError> {
    std::uint64_t next = 0;
    const auto note_ids = [&next](const ir::NodePtr& node) {
        if (node != nullptr) {
            next = std::max(next, ir::max_node_id(*node));
        }
    };
    for (const auto& node : plan.preamble) {
        note_ids(node);
    }
    for (const auto& shared : plan.shared_bindings) {
        note_ids(shared.plan);
    }
    note_ids(plan.result);
    ++next;

    for (std::size_t i = 0; i < plan.shared_bindings.size(); ++i) {
        auto& shared = plan.shared_bindings[i];
        const auto count_in = [&shared](const ir::NodePtr& node) -> std::size_t {
            return node == nullptr ? 0 : count_scans_of(*node, shared.name);
        };
        std::size_t remaining = count_in(plan.result);
        for (const auto& node : plan.preamble) {
            remaining += count_in(node);
        }
        for (std::size_t j = i + 1; j < plan.shared_bindings.size(); ++j) {
            remaining += count_in(plan.shared_bindings[j].plan);
        }
        if (remaining == 0) {
            // Every reference was rewritten away; the binding is dead.
            continue;
        }
        bool failed = false;
        for (auto& node : plan.preamble) {
            node = splice_shared_plan(std::move(node), shared.name, shared.plan, remaining, next,
                                      failed);
        }
        for (std::size_t j = i + 1; j < plan.shared_bindings.size(); ++j) {
            plan.shared_bindings[j].plan =
                splice_shared_plan(std::move(plan.shared_bindings[j].plan), shared.name,
                                   shared.plan, remaining, next, failed);
        }
        plan.result = splice_shared_plan(std::move(plan.result), shared.name, shared.plan,
                                         remaining, next, failed);
        if (failed) {
            return LowerError{.message = "let '" + shared.name +
                                         "' is referenced more than once but cannot be "
                                         "evaluated twice: it draws from a generator or an "
                                         "unclassified extern"};
        }
    }
    plan.shared_bindings.clear();
    return std::nullopt;
}

class Lowerer {
   public:
    explicit Lowerer(
        robin_hood::unordered_map<std::string, ir::NodePtr>* bindings,
        robin_hood::unordered_map<std::string, std::vector<std::string>>
            initial_compile_time_lists = {},
        robin_hood::unordered_set<std::string> initial_table_externs = {},
        robin_hood::unordered_set<std::string> initial_sink_externs = {},
        robin_hood::unordered_map<std::string, const ExternDecl*> initial_table_extern_decls = {},
        ir::SourceSchemas initial_source_schemas = {},
        robin_hood::unordered_map<std::string, const FunctionDecl*> initial_functions = {})
        : bindings_(bindings),
          compile_time_lists_(std::move(initial_compile_time_lists)),
          table_externs_(std::move(initial_table_externs)),
          sink_externs_(std::move(initial_sink_externs)),
          table_extern_decls_(std::move(initial_table_extern_decls)),
          binding_schemas_(std::move(initial_source_schemas)),
          functions_(std::move(initial_functions)) {}

    [[nodiscard]] auto table_extern_decls() const
        -> const robin_hood::unordered_map<std::string, const ExternDecl*>& {
        return table_extern_decls_;
    }

    /// The Series bound before the expression being lowered.
    void declare_series(robin_hood::unordered_map<std::string, const ArrayLiteralExpr*> lets,
                        std::function<ir::ValueListPtr(const std::string&)> values) {
        series_lets_ = std::move(lets);
        series_values_ = std::move(values);
    }

    /// Declarations known before the expression being lowered (the REPL's
    /// earlier statements), as if declared in it.
    void declare_externs(const robin_hood::unordered_map<std::string, const ExternDecl*>& decls) {
        for (const auto& [name, decl] : decls) {
            extern_decls_.insert_or_assign(name, decl);
        }
    }

    /// The source-schema env for static checks: declared reader return schemas
    /// overlaid with in-scope table-binding schemas (bindings shadow readers).
    [[nodiscard]] auto source_schemas() const -> ir::SourceSchemas {
        ir::SourceSchemas sources = build_source_schemas(table_extern_decls_);
        for (const auto& [name, schema] : binding_schemas_) {
            sources.insert_or_assign(name, schema);
        }
        return sources;
    }

    /// Register a declaration statement, returning true when `stmt` was one.
    ///
    /// Shared by the script's own statements and by any prelude in front of it
    /// (an `import`'s stub), so a declaration means the same thing whichever
    /// file it came from.
    auto collect_declaration(const Stmt& stmt) -> bool {
        if (const auto* ext = std::get_if<ExternDecl>(&stmt)) {
            extern_decls_.insert_or_assign(ext->name, ext);
            // Track externs that return a table so lower_table_call can
            // produce ExternCallNodes for them.
            if (ext->return_type.kind == Type::Kind::DataFrame ||
                ext->return_type.kind == Type::Kind::TimeFrame) {
                table_externs_.insert(ext->name);
                table_extern_decls_.insert_or_assign(ext->name, ext);
            }
            // Track externs whose first argument is a DataFrame — these are sink candidates
            // (e.g. csv::write, udp::send).  lower_stream uses this to validate sink calls.
            if (!ext->params.empty() && ext->params[0].type.kind == Type::Kind::DataFrame) {
                sink_externs_.insert(ext->name);
            }
            return true;
        }
        if (const auto* fn = std::get_if<FunctionDecl>(&stmt)) {
            functions_.insert_or_assign(fn->name, fn);
            return true;
        }
        // `extern type` only makes a name usable in `extern fn` signatures,
        // and a `using` was applied when names were resolved (names.hpp);
        // nothing to lower.
        return std::holds_alternative<ExternTypeDecl>(stmt) ||
               std::holds_alternative<UsingDecl>(stmt);
    }

    /// What calling `callee` does, from its `effects` declaration. An extern
    /// that declares none, or one this lowerer never saw, is assumed to do
    /// everything: a missing annotation must not let a statement move.
    [[nodiscard]] auto extern_effects(const std::string& callee) const -> ir::EffectSummary {
        const auto it = extern_decls_.find(callee);
        if (it == extern_decls_.end() || !it->second->effects.has_value()) {
            ir::EffectSummary everything;
            everything.mask = kEffAllCore;
            everything.io_read_unscoped = true;
            everything.io_write_unscoped = true;
            return everything;
        }
        return to_ir_effect_summary(effect_summary_from_specs(it->second->effects));
    }

    /// The union of the effects of every extern `plan` calls when it runs. A
    /// Scan reads a table that is already materialized, so it adds nothing.
    void collect_plan_effects(const ir::Node& plan, ir::EffectSummary& into) const {
        if (plan.kind() == ir::NodeKind::ExternCall) {
            const auto effects = extern_effects(ir::node_cast<ir::ExternCallNode>(plan).callee());
            into.mask |= effects.mask;
            into.io_read_unscoped = into.io_read_unscoped || effects.io_read_unscoped;
            into.io_write_unscoped = into.io_write_unscoped || effects.io_write_unscoped;
            into.io_read_resources.insert(effects.io_read_resources.begin(),
                                          effects.io_read_resources.end());
            into.io_write_resources.insert(effects.io_write_resources.begin(),
                                           effects.io_write_resources.end());
        }
        for (const auto& child : plan.children()) {
            if (child != nullptr) {
                collect_plan_effects(*child, into);
            }
        }
        // The two node kinds that own a plan outside children(); see
        // count_scans_of.
        if (plan.kind() == ir::NodeKind::Construct) {
            for (const auto& column : ir::node_cast<ir::ConstructNode>(plan).columns()) {
                if (column.expr_node != nullptr) {
                    collect_plan_effects(*column.expr_node, into);
                }
            }
        }
        if (plan.kind() == ir::NodeKind::Update) {
            for (const auto& field : ir::node_cast<ir::UpdateNode>(plan).tuple_fields()) {
                if (field.source != nullptr) {
                    collect_plan_effects(*field.source, into);
                }
            }
        }
    }

    /// A table sink call as a ScriptSink, shared by `sink(df, ...);` and
    /// `let n = sink(df, ...);` (which binds the sink's scalar result).
    auto lower_sink_call(const CallExpr& call, std::size_t position,
                         std::optional<std::string> bind) -> std::expected<ScriptSink, LowerError> {
        if (call.args.empty()) {
            return std::unexpected(LowerError{
                .message = call.callee + ": table sink requires a positional table argument"});
        }
        auto bound = bind_extern_call_args(call);
        if (!bound) {
            return std::unexpected(std::move(bound.error()));
        }
        auto input = lower_expr(*bound->front());
        if (!input.has_value()) {
            return std::unexpected(input.error());
        }
        std::vector<ir::Expr> args;
        args.reserve(bound->size() - 1);
        for (std::size_t i = 1; i < bound->size(); ++i) {
            auto arg = lower_extern_arg(call.callee, extern_param(call.callee, i), *(*bound)[i]);
            if (!arg.has_value()) {
                return std::unexpected(arg.error());
            }
            args.push_back(std::move(arg.value()));
        }
        return ScriptSink{
            .callee = call.callee,
            .input = std::move(input.value()),
            .args = std::move(args),
            .input_binding =
                std::get_if<IdentifierExpr>(&call.args.front()->node)
                    ? std::optional<std::string>{std::get<IdentifierExpr>(call.args.front()->node)
                                                     .name}
                    : std::nullopt,
            .bind = std::move(bind),
            .position = position};
    }

    /// The call `expr` is, when it is a call of something that runs for its
    /// effect and returns a scalar or a resource: an `extern fn`, or a resource
    /// `fn` (which runs statements, so is a call of the program, not inlined).
    /// A table reader is not one, and neither is a `fn` that is plan-shaped.
    [[nodiscard]] auto is_scalar_extern_call(const Expr& expr) const -> const CallExpr* {
        const auto* call = std::get_if<CallExpr>(&expr.node);
        if (call == nullptr) {
            return nullptr;
        }
        // `r_squared(m)`: a scalar read off a fitted model, in order with the
        // statements that fit it.
        if (script_mode_ && ir::is_model_scalar_accessor(call->callee) && call->args.size() == 1) {
            const auto* name = std::get_if<IdentifierExpr>(&call->args[0]->node);
            if (name != nullptr && model_names_.contains(name->name)) {
                return call;
            }
        }
        const auto* sig = find_callable(call->callee);
        if (sig == nullptr || sig->return_type->kind == Type::Kind::DataFrame ||
            sig->return_type->kind == Type::Kind::TimeFrame ||
            sig->return_type->kind == Type::Kind::Series) {
            return nullptr;
        }
        return call;
    }

    /// The value of a function whose last statement is not a table: the connection
    /// or scalar it returns. A name, a literal, or a call that returns one.
    auto lower_function_return(const Expr& expr) -> std::expected<void, LowerError> {
        const bool returns_resource = function_->return_type.kind == Type::Kind::Resource;
        const auto fail = [&](std::string_view why) {
            return std::unexpected(
                LowerError{.message = std::string("the value of a function "
                                                  "returning ") +
                                      (returns_resource ? "a resource" : "a scalar") + " must be " +
                                      std::string(why)});
        };
        if (const auto* ident = std::get_if<IdentifierExpr>(&expr.node)) {
            if (returns_resource != resource_names_.contains(ident->name)) {
                return fail(returns_resource ? "a connection bound in the function or passed to it"
                                             : "a scalar, not a connection");
            }
            return_expr_ = ir::Expr{.node = ir::ColumnRef{.name = ident->name}};
            return {};
        }
        if (const auto* call = is_scalar_extern_call(expr)) {
            const auto* sig = find_callable(call->callee);
            if ((sig->return_type->kind == Type::Kind::Resource) != returns_resource) {
                return fail(returns_resource ? "a call that returns a resource"
                                             : "a call that returns a scalar");
            }
            auto args = lower_extern_args(*call);
            if (!args.has_value()) {
                return std::unexpected(args.error());
            }
            return_call_ = builder_.extern_call(call->callee, std::move(*args));
            return {};
        }
        if (!returns_resource && std::holds_alternative<LiteralExpr>(expr.node)) {
            auto literal = lower_expr_to_ir(expr);
            if (!literal.has_value()) {
                return std::unexpected(literal.error());
            }
            return_expr_ = std::move(*literal);
            return {};
        }
        return fail("a name, a literal, or a call");
    }

    /// Lower a statement list -- a program's, or a function body's -- as a script.
    template <typename StmtT>
    auto lower_statement_list(const std::vector<StmtT>& statements) -> ScriptPlanResult {
        constexpr bool kProgram = std::is_same_v<StmtT, Stmt>;
        ir::NodePtr last_expr;
        std::vector<ScriptSink> sinks;
        share_repeated_bindings_ = true;
        for (const auto& stmt : statements) {
            if (const auto* let_stmt = std::get_if<LetStmt>(&stmt)) {
                ++let_counts_[let_stmt->name];
                count_table_refs(*let_stmt->value, /*table_position=*/true, table_ref_counts_);
            } else if (const auto* expr_stmt = std::get_if<ExprStmt>(&stmt)) {
                // A bare trailing identifier and a sink's direct binding
                // argument are deduplicated by the executor's binding cache
                // already, so neither adds to the sharing count here.
                if (!std::holds_alternative<IdentifierExpr>(expr_stmt->expr->node)) {
                    count_table_refs(*expr_stmt->expr, /*table_position=*/true, table_ref_counts_);
                }
            } else if (const auto* tuple_let = std::get_if<TupleLetStmt>(&stmt)) {
                count_table_refs(*tuple_let->value, /*table_position=*/true, table_ref_counts_);
            }
        }
        // Where each effectful sink sits, and where each name is first read, so
        // a `let` that reads an external source is not left to run after a
        // statement that conflicts with it (see `must_run_before_sinks`).
        std::vector<std::pair<std::size_t, ir::EffectSummary>> sink_effects;
        robin_hood::unordered_map<std::string, std::size_t> first_consumer;
        script_mode_ = true;
        resource_functions_.emplace(
            [this](std::string_view name) -> const ExternDecl* {
                const auto it = extern_decls_.find(std::string(name));
                return it == extern_decls_.end() ? nullptr : it->second;
            },
            [this](std::string_view name) -> const FunctionDecl* {
                const auto it = functions_.find(std::string(name));
                return it == functions_.end() ? nullptr : it->second;
            });
        // The script's own externs are registered as the main loop reaches
        // them, which is after this pass needs their effect declarations and
        // to know which of them are sinks.
        if constexpr (kProgram) {
            for (const auto& stmt : statements) {
                if (const auto* ext = std::get_if<ExternDecl>(&stmt)) {
                    extern_decls_.insert_or_assign(ext->name, ext);
                    if (!ext->params.empty() && ext->params[0].type.kind == Type::Kind::DataFrame) {
                        sink_externs_.insert(ext->name);
                    }
                }
            }
        }
        const auto note_consumer = [&](const std::string& name, std::size_t position) {
            const auto [it, inserted] = first_consumer.try_emplace(name, position);
            if (!inserted) {
                it->second = std::min(it->second, position);
            }
        };
        for (std::size_t i = 0; i < statements.size(); ++i) {
            const Expr* value = nullptr;
            const auto& stmt = statements[i];
            if (const auto* let_stmt = std::get_if<LetStmt>(&stmt)) {
                value = let_stmt->value.get();
                // `let n = sink(df, ...)` is a sink too: it writes where it sits.
                if (const auto* call = std::get_if<CallExpr>(&value->node);
                    call != nullptr && sink_externs_.contains(call->callee) &&
                    !functions_.contains(call->callee)) {
                    sink_effects.emplace_back(i, extern_effects(call->callee));
                    if (!call->args.empty()) {
                        if (const auto* ident = std::get_if<IdentifierExpr>(&call->args[0]->node)) {
                            note_consumer(ident->name, i);
                        }
                    }
                }
            } else if (const auto* tuple_let = std::get_if<TupleLetStmt>(&stmt)) {
                value = tuple_let->value.get();
            } else if (const auto* expr_stmt = std::get_if<ExprStmt>(&stmt)) {
                value = expr_stmt->expr.get();
                if (const auto* ident = std::get_if<IdentifierExpr>(&value->node)) {
                    note_consumer(ident->name, i);
                }
                if (const auto* call = std::get_if<CallExpr>(&value->node);
                    call != nullptr && sink_externs_.contains(call->callee)) {
                    sink_effects.emplace_back(i, extern_effects(call->callee));
                    if (!call->args.empty()) {
                        if (const auto* ident = std::get_if<IdentifierExpr>(&call->args[0]->node)) {
                            note_consumer(ident->name, i);
                        }
                    }
                }
            }
            if (value != nullptr) {
                TableRefCounts refs;
                count_table_refs(*value, /*table_position=*/true, refs);
                for (const auto& [name, count] : refs) {
                    note_consumer(name, i);
                }
            }
        }
        // True when `plan`, declared at `position`, would run after a sink it
        // does not commute with if it were left to its first reader. A binding
        // is read lazily when it is inlined, so `let r = read(f); write(x, f);
        // r;` would see the new file; source order says it reads the old one.
        const auto must_run_before_sinks = [&](const ir::Node& plan, std::size_t position,
                                               const std::string& name) {
            ir::EffectSummary effects;
            collect_plan_effects(plan, effects);
            if (effects.is_pure()) {
                return false;
            }
            const auto consumer = first_consumer.find(name);
            if (consumer == first_consumer.end()) {
                return false;
            }
            return std::ranges::any_of(sink_effects, [&](const auto& sink) {
                return sink.first > position && sink.first < consumer->second &&
                       !ir::is_reorderable(effects, sink.second);
            });
        };
        const auto infer_compile_time_list =
            [this](const Expr& expr) -> std::optional<std::vector<std::string>> {
            if (auto string_list = extract_string_list(expr); string_list.has_value()) {
                return string_list;
            }
            const auto* call = std::get_if<CallExpr>(&expr.node);
            if (call == nullptr || call->callee != "columns" || call->args.size() != 1 ||
                !call->named_args.empty()) {
                return std::nullopt;
            }
            auto lowered = lower_expr(*call->args.front());
            if (!lowered.has_value()) {
                return std::nullopt;
            }
            if (auto names = infer_output_column_names(*lowered.value()); names.has_value()) {
                return names;
            }
            // A scan of a table this script evaluates once: its schema says.
            const auto schema = ir::infer_schema(*lowered.value(), source_schemas());
            if (!schema.is_known() || schema.is_open()) {
                return std::nullopt;
            }
            std::vector<std::string> names;
            names.reserve(schema.fields().size());
            for (const auto& field : schema.fields()) {
                names.push_back(field.name);
            }
            return names;
        };
        std::optional<ResourceStep> pending_unbind;
        for (std::size_t position = 0; position < statements.size(); ++position) {
            const auto& stmt = statements[position];
            current_position_ = position;
            // A name rebound to something that is not a resource releases it
            // AFTER the statement that rebinds it (whose value may read it).
            if (pending_unbind.has_value()) {
                resource_steps_.push_back(std::move(*pending_unbind));
                pending_unbind.reset();
            }
            if constexpr (kProgram) {
                if (collect_declaration(stmt)) {
                    continue;
                }
                if (std::holds_alternative<ImportDecl>(stmt)) {
                    // Import declarations are resolved by the REPL before
                    // lowering; they have no IR representation.
                    continue;
                }
            }
            if (std::holds_alternative<LetStmt>(stmt)) {
                const auto& let_stmt = std::get<LetStmt>(stmt);
                // `let b = a;` with `a` a resource: the same connection under a
                // second name.
                if (const auto* ident = std::get_if<IdentifierExpr>(&let_stmt.value->node);
                    ident != nullptr && resource_names_.contains(ident->name)) {
                    resource_steps_.push_back(ResourceStep{.kind = ResourceStep::Kind::Alias,
                                                           .name = let_stmt.name,
                                                           .source = ident->name,
                                                           .position = position});
                    resource_names_.insert(let_stmt.name);
                    if (bindings_ != nullptr) {
                        bindings_->erase(let_stmt.name);
                    }
                    continue;
                }
                model_names_.erase(let_stmt.name);
                // Does this `let` bind a resource? Then a name that was one stays
                // one; otherwise it stops being one when the statement is done.
                const auto* resource_call = is_scalar_extern_call(*let_stmt.value);
                const bool binds_resource =
                    resource_call != nullptr && find_callable(resource_call->callee) != nullptr &&
                    find_callable(resource_call->callee)->return_type->kind == Type::Kind::Resource;
                if (resource_names_.contains(let_stmt.name) && !binds_resource) {
                    pending_unbind = ResourceStep{.kind = ResourceStep::Kind::Unbind,
                                                  .name = let_stmt.name,
                                                  .source = {},
                                                  .position = position};
                    resource_names_.erase(let_stmt.name);
                }
                if (auto compile_time_list = infer_compile_time_list(*let_stmt.value);
                    compile_time_list.has_value()) {
                    compile_time_lists_[let_stmt.name] = std::move(*compile_time_list);
                } else {
                    compile_time_lists_.erase(let_stmt.name);
                }
                if (const auto* list = std::get_if<ArrayLiteralExpr>(&let_stmt.value->node)) {
                    series_lets_[let_stmt.name] = list;
                } else {
                    series_lets_.erase(let_stmt.name);
                }
                auto value = lower_expr(*let_stmt.value);
                if (!value.has_value()) {
                    // Scalar let bindings are handled by the REPL/tooling layer;
                    // the IR lowerer only needs to accept them so later table
                    // expressions can still be lowered.
                    // A scalar `let` of a function body would be dropped, not
                    // evaluated: scalar bindings are collected for the program,
                    // not for a function.
                    const auto scalar_let_in_function = [&] {
                        return std::unexpected(LowerError{
                            .message = "`let " + let_stmt.name +
                                       "` is a scalar binding inside a function, which compiled "
                                       "programs do not support yet; compute it in the program, "
                                       "or call a function for it"});
                    };
                    if (reads_table_scalars(*let_stmt.value)) {
                        if (function_ != nullptr) {
                            return scalar_let_in_function();
                        }
                        // A runtime scalar(<table>) binding: collected separately
                        // into ir::DeferredScalarBinding; nothing to run here.
                        // Its tables are lowered for the no-answer check only (a
                        // call in one is as much the program's as any other's);
                        // one that does not lower is the runtime layer's error.
                        for (const auto& read : scalar_reads(*let_stmt.value)) {
                            if (read.call->args.empty()) {
                                continue;
                            }
                            if (auto plan = lower_expr(*read.call->args.front());
                                plan.has_value()) {
                                scalar_read_plans_.push_back(std::move(plan.value()));
                            }
                        }
                        continue;
                    }
                    // `let n = f(...)` with `f` an extern: the call is an effect
                    // that must run where the statement is, and its result is a
                    // scalar later statements read. Dropping it as an "accepted
                    // scalar" would never call `f`.
                    if (const auto* call = is_scalar_extern_call(*let_stmt.value)) {
                        if (sink_externs_.contains(call->callee)) {
                            auto sink = lower_sink_call(*call, position, let_stmt.name);
                            if (!sink.has_value()) {
                                return std::unexpected(sink.error());
                            }
                            sinks.push_back(std::move(*sink));
                            continue;
                        }
                        auto args = lower_extern_args(*call);
                        if (!args.has_value()) {
                            return std::unexpected(args.error());
                        }
                        preamble_calls_.push_back(
                            builder_.extern_call(call->callee, std::move(*args)));
                        preamble_positions_.push_back(position);
                        preamble_binds_.emplace_back(
                            CallBind{.name = let_stmt.name, .resource = binds_resource});
                        if (binds_resource) {
                            resource_names_.insert(let_stmt.name);
                        }
                        continue;
                    }
                    const auto scalar = lower_expr_to_ir(*let_stmt.value);
                    if (!scalar.has_value()) {
                        // A list is resolved where it is used (`series_lets_`,
                        // `compile_time_lists_`), not lowered here.
                        if (infer_compile_time_list(*let_stmt.value).has_value() ||
                            std::holds_alternative<ArrayLiteralExpr>(let_stmt.value->node)) {
                            continue;
                        }
                        return std::unexpected(value.error());
                    }
                    if (function_ != nullptr) {
                        return scalar_let_in_function();
                    }
                    continue;
                }
                if (let_stmt.type.has_value()) {
                    value = declared_table_type(std::move(value.value()), *let_stmt.type);
                    if (!value.has_value()) {
                        return std::unexpected(value.error());
                    }
                }
                if (bindings_ != nullptr) {
                    const std::size_t shared_before = shared_bindings_.size();
                    if (value.value()->kind() == ir::NodeKind::Model) {
                        // A fitted model is a value of the program: fitted once,
                        // where the `let` is, and read by name afterwards.
                        bindings_->erase(let_stmt.name);
                        binding_schemas_.erase(let_stmt.name);
                        model_names_.insert(let_stmt.name);
                        shared_bindings_.push_back(SharedBinding{.name = let_stmt.name,
                                                                 .plan = std::move(value.value()),
                                                                 .position = position});
                    } else if (plan_calls_resource_function(*value.value())) {
                        // A plan that calls a resource function runs at its
                        // statement, once, whatever the number of readers: the
                        // call may write, and a second run would write twice.
                        // Later references scan the name; the executor binds the
                        // latest table of that name, which is the one in force.
                        bindings_->erase(let_stmt.name);
                        binding_schemas_.erase(let_stmt.name);
                        shared_bindings_.push_back(SharedBinding{.name = let_stmt.name,
                                                                 .plan = std::move(value.value()),
                                                                 .position = position});
                    } else if (share_repeated_bindings_ && runs_once(*let_stmt.value)) {
                        // What it gives is not what a second evaluation would
                        // give, so its readers read one table. A name bound
                        // again needs a name of its own: a reader of the first
                        // table may run after the second is bound.
                        const bool unique = !let_stmt.is_mut && let_counts_[let_stmt.name] == 1;
                        const bool movable =
                            !is_collect_call(*let_stmt.value) &&
                            !must_run_before_sinks(*value.value(), position, let_stmt.name);
                        auto scan = bind_once(unique ? let_stmt.name : std::string{},
                                              std::move(value.value()), movable);
                        (*bindings_)[let_stmt.name] = std::move(scan);
                    } else if (share_repeated_bindings_ && !let_stmt.is_mut &&
                               let_counts_[let_stmt.name] == 1 &&
                               (is_collect_call(*let_stmt.value) ||
                                (table_ref_counts_[let_stmt.name] >= 2 &&
                                 contains_expensive_node(*value.value())) ||
                                must_run_before_sinks(*value.value(), position, let_stmt.name))) {
                        // Referenced from several places and expensive to
                        // re-run: materialized once by the executor. Later
                        // references miss bindings_ and lower to Scan(name).
                        //
                        // Record the schema first. A Scan resolves its schema
                        // through source_schemas(), which knows nothing about a
                        // binding the executor has not materialized yet -- but
                        // it is inferable right here, and inlining the plan
                        // would have exposed it. Dropping it breaks the checks
                        // that need a closed schema (scalar() decorrelation) on
                        // exactly the queries sharing exists to help: the second
                        // reference that makes a binding worth sharing is often
                        // the one inside `scalar(...)`.
                        if (auto schema = ir::infer_schema(*value.value(), source_schemas());
                            schema.is_known()) {
                            binding_schemas_.insert_or_assign(let_stmt.name, schema);
                        }
                        shared_bindings_.push_back(SharedBinding{.name = let_stmt.name,
                                                                 .plan = std::move(value.value()),
                                                                 .position = position});
                    } else {
                        (*bindings_)[let_stmt.name] = std::move(value.value());
                    }
                    // Where a `scalar(...)` read of this name, which is lowered
                    // apart from the script, finds the table.
                    if (shared_bindings_.size() > shared_before) {
                        shared_lets_.insert_or_assign(position, shared_bindings_.back().name);
                    }
                }
                continue;
            }
            if (std::holds_alternative<TupleLetStmt>(stmt)) {
                // Tuple destructuring is resolved at the REPL level; the lowerer
                // cannot bind individual columns into the IR name registry.
                continue;
            }
            if (std::holds_alternative<ExprStmt>(stmt)) {
                const auto& expr_stmt = std::get<ExprStmt>(stmt);
                // A statement whose value is a scalar is the caller's to run
                // (`ScalarBindingSet::statements`). Its reads' tables are
                // lowered for the no-answer check, as a scalar `let`'s are.
                if (kProgram && scalar_statements_.contains(position)) {
                    for (const auto& read : scalar_reads(*expr_stmt.expr)) {
                        if (read.call->args.empty()) {
                            continue;
                        }
                        if (auto plan = lower_expr(*read.call->args.front()); plan.has_value()) {
                            scalar_read_plans_.push_back(std::move(plan.value()));
                        }
                    }
                    scalar_value_ = position + 1 == statements.size();
                    continue;
                }
                // The last statement of a function that does not return a table
                // is its value: a connection, or a scalar.
                if (function_ != nullptr && position + 1 == statements.size() &&
                    function_->return_type.kind != Type::Kind::DataFrame &&
                    function_->return_type.kind != Type::Kind::TimeFrame) {
                    if (auto returned = lower_function_return(*expr_stmt.expr);
                        !returned.has_value()) {
                        return std::unexpected(returned.error());
                    }
                    continue;
                }
                if (const auto* call = std::get_if<CallExpr>(&expr_stmt.expr->node);
                    call != nullptr && sink_externs_.contains(call->callee)) {
                    auto sink = lower_sink_call(*call, position, std::nullopt);
                    if (!sink.has_value()) {
                        return std::unexpected(sink.error());
                    }
                    sinks.push_back(std::move(*sink));
                    continue;
                }
                auto value = lower_expr(*expr_stmt.expr);
                if (!value.has_value()) {
                    // An accessor of something that is not a fitted model: say so,
                    // rather than taking it for a call of an unknown function.
                    if (const auto* accessor = std::get_if<CallExpr>(&expr_stmt.expr->node);
                        accessor != nullptr && (ir::is_model_table_accessor(accessor->callee) ||
                                                ir::is_model_scalar_accessor(accessor->callee))) {
                        return std::unexpected(LowerError{
                            .message = accessor->callee +
                                       ": expected the name of a model bound with `let`"});
                    }
                    // Not a table expression — check whether it's a scalar call
                    // (e.g. ws::listen(8765)) used purely for its side effect.
                    // A rejected built-in table call is not one: its error stands.
                    if (const auto* call = std::get_if<CallExpr>(&expr_stmt.expr->node);
                        call != nullptr && !is_builtin_table_call(call->callee) &&
                        !table_externs_.contains(call->callee) &&
                        (!functions_.contains(call->callee) ||
                         (functions_.at(call->callee)->return_type.kind != Type::Kind::DataFrame &&
                          functions_.at(call->callee)->return_type.kind !=
                              Type::Kind::TimeFrame))) {
                        std::vector<ir::Expr> args;
                        args.reserve(call->args.size());
                        bool args_ok = true;
                        if (find_callable(call->callee) != nullptr) {
                            // Defaults and names bound, table arguments made
                            // into bindings of their own.
                            auto bound = lower_extern_args(*call);
                            if (!bound.has_value()) {
                                return std::unexpected(bound.error());
                            }
                            args = std::move(*bound);
                        } else {
                            for (const auto& arg : call->args) {
                                auto a = lower_expr_to_ir(*arg);
                                if (!a.has_value()) {
                                    args_ok = false;
                                    break;
                                }
                                args.push_back(std::move(*a));
                            }
                        }
                        if (args_ok) {
                            preamble_calls_.push_back(
                                builder_.extern_call(call->callee, std::move(args)));
                            preamble_positions_.push_back(position);
                            preamble_binds_.emplace_back(std::nullopt);
                            continue;
                        }
                    }
                    return std::unexpected(value.error());
                }
                // A statement whose value is dropped still runs when it calls a
                // resource function: `adbc::query(db, "...");` executes once.
                if (position + 1 != statements.size() &&
                    plan_calls_resource_function(*value.value())) {
                    shared_bindings_.push_back(
                        SharedBinding{.name = "__ibex_stmt_" + std::to_string(synthetic_counter_++),
                                      .plan = std::move(value.value()),
                                      .position = position});
                    continue;
                }
                if (last_expr) {
                    discarded_exprs_.push_back(std::move(last_expr));
                }
                last_expr = std::move(value.value());
            }
        }
        if (function_ != nullptr && last_expr) {
            auto declared = declared_table_type(std::move(last_expr), function_->return_type);
            if (!declared.has_value()) {
                return std::unexpected(declared.error());
            }
            last_expr = std::move(declared.value());
        }
        if (pending_unbind.has_value()) {
            resource_steps_.push_back(std::move(*pending_unbind));
        }
        // A program that ends in an effect (`adbc::close(db);`) has no table to
        // give: that is fine when it did something, and an error when it did not.
        // A program whose last statement is a scalar gives that, not the
        // table of a statement before it.
        if (scalar_value_ && last_expr) {
            discarded_exprs_.push_back(std::move(last_expr));
        }
        const bool did_something = !sinks.empty() || !preamble_calls_.empty() ||
                                   !shared_bindings_.empty() || !resource_steps_.empty() ||
                                   scalar_value_;
        if (!last_expr && return_call_ == nullptr && !return_expr_.has_value() &&
            (function_ != nullptr || !did_something)) {
            return std::unexpected(LowerError{.message = "no expression to lower"});
        }
        // The executors keep a binding's table by its name, so a name bound more
        // than once names none.
        const auto kept_name = [&](std::optional<std::string> name) {
            return name.has_value() && let_counts_[*name] > 1 ? std::nullopt : std::move(name);
        };
        for (auto& sink : sinks) {
            sink.input_binding = kept_name(std::move(sink.input_binding));
        }
        std::optional<std::string> result_binding;
        if (const auto* last = std::get_if<ExprStmt>(&statements.back()); last != nullptr) {
            if (const auto* ident = std::get_if<IdentifierExpr>(&last->expr->node)) {
                result_binding = kept_name(ident->name);
            }
        }
        settle_once_bindings(sinks, last_expr, result_binding);
        std::ranges::move(scalar_read_plans_, std::back_inserter(discarded_exprs_));
        scalar_read_plans_.clear();
        return ScriptPlan{.preamble = std::move(preamble_calls_),
                          .preamble_positions = std::move(preamble_positions_),
                          .preamble_binds = std::move(preamble_binds_),
                          .resource_steps = std::move(resource_steps_),
                          .shared_bindings = std::move(shared_bindings_),
                          .shared_lets = std::move(shared_lets_),
                          .sinks = std::move(sinks),
                          .result = std::move(last_expr),
                          .result_binding = std::move(result_binding),
                          .return_call = std::move(return_call_),
                          .return_expr = std::move(return_expr_),
                          .functions = {},
                          .discarded = std::move(discarded_exprs_)};
    }

    void set_repeatable_externs(const std::set<std::string>* externs) {
        repeatable_externs_ = externs;
    }

    void set_scalar_statements(std::span<const std::size_t> positions) {
        scalar_statements_ = {positions.begin(), positions.end()};
    }

    auto lower_script(const Program& program) -> ScriptPlanResult {
        // A resource `fn` runs statements, so it is a function of the program,
        // not something a plan can inline. Register every one before the
        // statements are lowered, so a call to it is recognised.
        for (const auto& stmt : program.statements) {
            if (const auto* fn = std::get_if<FunctionDecl>(&stmt)) {
                functions_.insert_or_assign(fn->name, fn);
            }
        }
        auto plan = lower_statement_list(program.statements);
        if (!plan.has_value()) {
            return plan;
        }
        for (const auto& stmt : program.statements) {
            const auto* fn = std::get_if<FunctionDecl>(&stmt);
            if (fn == nullptr || !resource_functions_.has_value() ||
                !resource_functions_->contains(fn->name)) {
                continue;
            }
            auto lowered = lower_resource_function(*fn);
            if (!lowered.has_value()) {
                return std::unexpected(lowered.error());
            }
            plan->functions.push_back(std::move(*lowered));
        }
        return plan;
    }

    /// A resource `fn` as a script of its own: lowered by a lowerer that sees the
    /// same declarations, with the function's resource parameters bound as
    /// resources. What the body evaluates to is its return value.
    auto lower_resource_function(const FunctionDecl& fn)
        -> std::expected<std::unique_ptr<FunctionPlan>, LowerError> {
        robin_hood::unordered_map<std::string, ir::NodePtr> bindings;
        Lowerer body(&bindings, {}, table_externs_, sink_externs_, table_extern_decls_, {},
                     functions_);
        body.extern_decls_ = extern_decls_;
        body.repeatable_externs_ = repeatable_externs_;
        body.function_ = &fn;
        for (const auto& param : fn.params) {
            if (param.type.kind == Type::Kind::Resource) {
                body.resource_names_.insert(param.name);
            }
        }
        auto plan = body.lower_statement_list(fn.body);
        if (!plan.has_value()) {
            return std::unexpected(
                LowerError{.message = "function '" + fn.name + "': " + plan.error().message});
        }
        auto out = std::make_unique<FunctionPlan>();
        out->decl = &fn;
        out->body = std::move(*plan);
        return out;
    }

    auto lower_program(const Program& program) -> LowerResult {
        auto plan = lower_script(program);
        if (!plan.has_value()) {
            return std::unexpected(plan.error());
        }
        if (!plan->sinks.empty()) {
            return std::unexpected(
                LowerError{.message = "table-consuming extern calls require lower_script()"});
        }
        if (plan->result == nullptr) {
            // `lower_script` lets a program end in an effect; a single plan needs
            // a table to be.
            return std::unexpected(LowerError{.message = "no expression to lower"});
        }
        if (std::ranges::any_of(plan->shared_bindings, [](const SharedBinding& binding) {
                return binding.plan != nullptr && binding.plan->kind() == ir::NodeKind::Model;
            })) {
            return std::unexpected(
                LowerError{.message = "a fitted model `let` requires lower_script()"});
        }
        if (!plan->resource_steps.empty() ||
            std::ranges::any_of(plan->preamble_binds,
                                [](const auto& bind) { return bind.has_value(); })) {
            return std::unexpected(
                LowerError{.message = "`let` of an extern call's result requires lower_script()"});
        }
        if (auto err = inline_shared_bindings(*plan); err.has_value()) {
            return std::unexpected(*err);
        }
        if (!plan->preamble.empty()) {
            return builder_.program(std::move(plan->preamble), std::move(plan->result));
        }
        return std::move(plan->result);
    }

    auto lower_expression(const Expr& expr) -> LowerResult { return lower_expr(expr); }
    auto lower_value_expression(const Expr& expr) -> std::expected<ir::Expr, LowerError> {
        return lower_expr_to_ir(expr);
    }

    void set_script_mode(bool on) { script_mode_ = on; }
    [[nodiscard]] auto drawn_twice() const -> const std::optional<std::string>& {
        return drawn_twice_;
    }

   private:
    /// Whether evaluating `expr` twice may give two different tables, or act
    /// twice: it draws (`rand_*`), or calls an extern that is not known to be
    /// repeatable, itself or through a function.
    [[nodiscard]] auto runs_once(const Expr& expr) const -> bool {
        return evaluated_once(
            expr,
            [this](std::string_view name) -> const FunctionDecl* {
                const auto it = functions_.find(std::string(name));
                return it == functions_.end() ? nullptr : it->second;
            },
            [this](std::string_view callee) {
                const std::string name{callee};
                if (!extern_decls_.contains(name) && !table_extern_decls_.contains(name)) {
                    return false;
                }
                if (repeatable_externs_ != nullptr) {
                    return !repeatable_externs_->contains(name);
                }
                // A caller that does not say which externs are: the ones that
                // do not declare otherwise.
                const auto it = extern_decls_.find(name);
                return it != extern_decls_.end() && it->second->effects.has_value() &&
                       (extern_effects(name).mask &
                        (ir::kEffIoWrite | ir::kEffNondet | ir::kEffState)) != 0;
            });
    }

    /// Make `plan` a binding of the current statement, evaluated once, and give
    /// the scan every reader of it takes. `name` empty: a name of its own.
    /// `settle_once_bindings` puts a plan with one reader back into it.
    auto bind_once(std::string name, ir::NodePtr plan, bool movable) -> ir::NodePtr {
        if (name.empty()) {
            name = "__ibex_once_" + std::to_string(synthetic_counter_++);
        }
        if (auto schema = ir::infer_schema(*plan, source_schemas()); schema.is_known()) {
            binding_schemas_.insert_or_assign(name, std::move(schema));
        } else {
            binding_schemas_.erase(name);
        }
        shared_bindings_.push_back(SharedBinding{
            .name = name, .plan = std::move(plan), .position = current_position_, .once = true});
        if (movable) {
            movable_once_.insert(name);
        }
        return builder_.scan(name);
    }

    /// Decide each `bind_once` binding now that every reader is known: with none
    /// it is dropped, and with one it goes back where that reader scans it, so
    /// the reader's filters and columns reach it. Last first: a binding that
    /// moves takes its own scans of earlier ones along.
    void settle_once_bindings(std::vector<ScriptSink>& sinks, ir::NodePtr& result,
                              const std::optional<std::string>& result_binding) {
        for (std::size_t i = shared_bindings_.size(); i-- > 0;) {
            if (!shared_bindings_[i].once) {
                continue;
            }
            const std::string name = shared_bindings_[i].name;
            const auto count = [&](const ir::NodePtr& plan) -> std::size_t {
                return plan == nullptr ? 0 : count_scans_of(*plan, name);
            };
            const auto is_scan = [&](const ir::NodePtr& plan) {
                return plan != nullptr && plan->kind() == ir::NodeKind::Scan && count(plan) == 1;
            };
            std::size_t scalar_readers = 0;
            for (const auto& plan : scalar_read_plans_) {
                scalar_readers += count(plan);
            }
            // The statements that name the same `let` and nothing else
            // (`write(t, path); t;`) are one reader: the executors keep the
            // table the first of them computed for the others.
            std::vector<ir::NodePtr*> same;
            std::set<std::string> same_names;
            std::vector<ir::NodePtr*> readers;
            std::size_t scans = 0;
            const auto visit = [&](ir::NodePtr& plan, const std::optional<std::string>& cached) {
                if (cached.has_value() && is_scan(plan)) {
                    same.push_back(&plan);
                    same_names.insert(*cached);
                } else if (const auto found = count(plan); found != 0) {
                    readers.push_back(&plan);
                    scans += found;
                }
            };
            for (auto& sink : sinks) {
                visit(sink.input, sink.input_binding);
            }
            visit(result, result_binding);
            for (std::size_t j = i + 1; j < shared_bindings_.size(); ++j) {
                visit(shared_bindings_[j].plan, std::nullopt);
            }
            for (auto& plan : discarded_exprs_) {
                visit(plan, std::nullopt);
            }
            const std::size_t total = scans + scalar_readers + same_names.size();
            shared_bindings_[i].readers = total;
            shared_bindings_[i].scalar_readers = scalar_readers;
            if (total > 1 || scalar_readers != 0 || (total == 1 && !movable_once_.contains(name))) {
                continue;
            }
            if (total == 1) {
                ir::NodePtr plan = std::move(shared_bindings_[i].plan);
                if (!same.empty()) {
                    for (std::size_t k = 1; k < same.size(); ++k) {
                        *same[k] = builder_.clone_node(*plan);
                    }
                    *same.front() = std::move(plan);
                } else {
                    std::size_t remaining = 1;
                    std::uint64_t next = 0;
                    bool failed = false;
                    *readers.front() = splice_shared_plan(std::move(*readers.front()), name, plan,
                                                          remaining, next, failed);
                }
            }
            std::erase_if(shared_lets_, [&](const auto& entry) { return entry.second == name; });
            shared_bindings_.erase(shared_bindings_.begin() + static_cast<std::ptrdiff_t>(i));
        }
    }

    auto lower_expr(const Expr& expr) -> LowerResult {
        if (const auto* block = std::get_if<BlockExpr>(&expr.node)) {
            return lower_block(*block);
        }
        if (const auto* ident = std::get_if<IdentifierExpr>(&expr.node)) {
            return lower_identifier(*ident);
        }
        if (const auto* join = std::get_if<JoinExpr>(&expr.node)) {
            return lower_join(*join);
        }
        if (const auto* call = std::get_if<CallExpr>(&expr.node)) {
            return lower_table_call(*call);
        }
        if (const auto* stream = std::get_if<StreamExpr>(&expr.node)) {
            return lower_stream(*stream);
        }
        if (const auto* tbl = std::get_if<TableExpr>(&expr.node)) {
            return lower_table_expr(*tbl);
        }
        if (const auto* group = std::get_if<GroupExpr>(&expr.node)) {
            return lower_expr(*group->expr);
        }
        if (const auto* ascribe = std::get_if<AscribeExpr>(&expr.node)) {
            return lower_ascribe(*ascribe);
        }
        return std::unexpected(LowerError{.message = "expected DataFrame expression"});
    }

    /// Lower `base as DataFrame<{...}>` into an AscribeNode over the lowered base,
    /// converting the declared schema fields to the IR column-type representation.
    auto lower_ascribe(const AscribeExpr& ascribe) -> LowerResult {
        auto base = lower_expr(*ascribe.base);
        if (!base.has_value()) {
            return base;
        }
        return ascribe_lowered(std::move(base.value()), ascribe.type, /*narrows=*/true);
    }

    /// A declared table type over an already lowered plan: `let t: DataFrame<{...}>`
    /// and a function's `-> DataFrame<{...}>` mean what `as DataFrame<{...}>`
    /// means -- the listed columns checked, and the result narrowed to them
    /// (SPEC.md 3.6). Without this the whole-script planner checked neither: a
    /// typed `let` naming a column the source lacks ran, and printed every
    /// column. A type with no fields (`DataFrame`) asserts nothing and is left
    /// off.
    auto declared_table_type(ir::NodePtr base, const Type& type) -> LowerResult {
        const auto* schema = std::get_if<SchemaType>(&type.arg);
        if ((type.kind != Type::Kind::DataFrame && type.kind != Type::Kind::TimeFrame) ||
            schema == nullptr || schema->fields.empty()) {
            return base;
        }
        return ascribe_lowered(std::move(base), type, /*narrows=*/true);
    }

    /// A function parameter's declared table type over the lowered argument:
    /// the same check as an ascription, but the caller's extra columns are kept
    /// (SPEC.md 10.3). The whole-script planner used to skip it, so a call
    /// missing a declared column ran; the statement path rejects it.
    auto checked_parameter(ir::NodePtr argument, const Type& type) -> LowerResult {
        const auto* schema = std::get_if<SchemaType>(&type.arg);
        if (schema == nullptr || schema->fields.empty()) {
            return argument;
        }
        return ascribe_lowered(std::move(argument), type, /*narrows=*/false);
    }

    auto ascribe_lowered(ir::NodePtr lowered_base, const Type& type, bool narrows) -> LowerResult {
        LowerResult base = std::move(lowered_base);
        const auto* schema_type = std::get_if<SchemaType>(&type.arg);
        std::vector<ir::SchemaField> fields;
        bool open = false;
        if (schema_type != nullptr) {
            fields = to_ir_schema_fields(*schema_type);
            open = schema_type->open;
        }
        // When the input schema is statically known and closed, an ascription
        // the input provably cannot satisfy is a lower-time error. When the
        // input is Unknown (e.g. an I/O source) or open, the check is deferred to
        // the runtime validation in the interpreter.
        const ir::SchemaInfo input = ir::infer_schema(*base.value(), source_schemas());
        if (input.is_known() && !input.is_open()) {
            for (const auto& field : fields) {
                const auto* have = input.find(field.name);
                if (have == nullptr) {
                    return std::unexpected(LowerError{.message = "schema ascription: column '" +
                                                                 field.name +
                                                                 "' is not present in the input"});
                }
                if (field.type.has_value() && have->type.has_value() &&
                    !ir::ascription_type_satisfies(*have->type, *field.type)) {
                    return std::unexpected(
                        LowerError{.message = "schema ascription: column '" + field.name + "' is " +
                                              std::string(column_type_name(*have->type)) +
                                              " but the ascription requires " +
                                              std::string(column_type_name(*field.type))});
                }
            }
        }
        auto node = builder_.ascribe(std::move(fields), open, narrows);
        node->add_child(std::move(base.value()));
        return node;
    }

    /// Lower a `Table { col = expr, ... }` expression into a ConstructNode.
    ///
    /// Each column value may be:
    ///   - An array literal `[v, ...]` — lowered inline to a vector of ir::Literal.
    ///   - Any other expression — lowered recursively to a child IR node that is
    ///     expected to produce a single-column Table (or a Table containing a column
    ///     named after the column being defined) at interpret/codegen time.
    auto lower_table_expr(const TableExpr& tbl) -> LowerResult {
        // `Table(n)` form: an empty frame with `n` rows and no columns.
        if (tbl.row_count) {
            auto count = lower_expr_to_ir(*tbl.row_count);
            if (!count.has_value()) {
                return std::unexpected(count.error());
            }
            return builder_.construct_rows(std::move(*count));
        }

        std::vector<ir::ConstructColumn> construct_cols;
        construct_cols.reserve(tbl.columns.size());

        for (const auto& col_def : tbl.columns) {
            const auto* arr = std::get_if<ArrayLiteralExpr>(&col_def.expr->node);
            if (arr == nullptr) {
                // Non-literal expression: lower it as a child IR sub-tree.
                auto sub = lower_expr(*col_def.expr);
                if (!sub.has_value()) {
                    return std::unexpected(sub.error());
                }
                ir::ConstructColumn cc;
                cc.name = col_def.name;
                cc.expr_node = std::move(*sub);
                construct_cols.push_back(std::move(cc));
                continue;
            }

            // `null` elements have no type of their own, so they are recorded
            // as holes here and filled with a well-typed placeholder once the
            // column's type is known (from the first non-null element).
            std::vector<ir::Literal> elements;
            std::vector<bool> valid;
            elements.reserve(arr->elements.size());
            bool any_null = false;
            // A typed NULL element (`Int64(NULL)`) is a hole like `null`, and
            // gives an all-null column its type.
            std::optional<NullScalar> null_type;

            // Determine the type from the first element and validate uniformity.
            int type_tag = -1;  // 0=int, 1=double, 2=bool, 3=string, 4=Date, 5=Timestamp
            for (const auto& elem_ptr : arr->elements) {
                const auto* typed_null = [&] -> const NullScalar* {
                    const auto* lit = std::get_if<LiteralExpr>(&elem_ptr->node);
                    return lit != nullptr ? std::get_if<NullScalar>(&lit->value) : nullptr;
                }();
                if (typed_null != nullptr && !null_type.has_value()) {
                    null_type = *typed_null;
                }
                if (typed_null != nullptr || is_null_literal(*elem_ptr)) {
                    any_null = true;
                    valid.resize(elements.size(), true);
                    valid.push_back(false);
                    elements.emplace_back();
                    continue;
                }
                const auto* lit = std::get_if<LiteralExpr>(&elem_ptr->node);
                if (lit == nullptr) {
                    return std::unexpected(LowerError{.message = "Table constructor: column '" +
                                                                 col_def.name +
                                                                 "' elements must be literals"});
                }
                const int elem_tag = static_cast<int>(lit->value.index());
                // Map LiteralExpr variant index to our type tag:
                // LiteralExpr::value = variant<int64, double, bool, string, DurationLiteral, Date,
                // Timestamp> DurationLiteral (index 4) is not a valid column element type.
                if (elem_tag == 4) {
                    return std::unexpected(
                        LowerError{.message = "Table constructor: column '" + col_def.name +
                                              "' duration literals are not valid column elements"});
                }
                // Remap: DurationLiteral is index 4, so Date=5→4, Timestamp=6→5
                const int mapped_tag = elem_tag < 4 ? elem_tag : elem_tag - 1;
                if (type_tag == -1) {
                    type_tag = mapped_tag;
                } else if (type_tag != mapped_tag) {
                    return std::unexpected(LowerError{.message = "Table constructor: column '" +
                                                                 col_def.name +
                                                                 "' has mixed element types"});
                }

                // Convert LiteralExpr value to ir::Literal. Every alternative
                // but DurationLiteral (excluded above) is copied: an allow-list
                // here once let a new literal type fall through and silently
                // become a default-constructed Int64 zero.
                ir::Literal ir_lit;
                std::visit(
                    [&](const auto& v) {
                        using T = std::decay_t<decltype(v)>;
                        if constexpr (!std::is_same_v<T, DurationLiteral>) {
                            ir_lit.value = v;
                        }
                    },
                    lit->value);
                elements.push_back(std::move(ir_lit));
                if (any_null) {
                    valid.push_back(true);
                }
            }

            if (any_null) {
                // Give every hole a value of the column's type, so downstream
                // consumers can read `elements` without a per-element null
                // check. An all-null column takes a typed NULL's type, else it
                // defaults to Int64, matching the `col = []` rule.
                const auto placeholder = [&] {
                    for (std::size_t i = 0; i < elements.size(); ++i) {
                        if (valid[i]) {
                            return placeholder_for(elements[i]);
                        }
                    }
                    return null_type.has_value() ? zero_literal_of(*null_type)
                                                 : ir::Literal{.value = std::int64_t{0}};
                }();
                for (std::size_t i = 0; i < elements.size(); ++i) {
                    if (!valid[i]) {
                        elements[i] = placeholder;
                    }
                }
            }

            construct_cols.push_back(ir::ConstructColumn{
                .name = col_def.name,
                .elements = std::move(elements),
                .valid = std::move(valid),
                .expr_node = nullptr,
            });
        }

        return builder_.construct(std::move(construct_cols));
    }

    /// The names answered here are `is_builtin_table_call`'s.
    auto lower_table_call(const CallExpr& call) -> LowerResult {
        if (call.callee == "collect") {
            // Materialize at will. As a value it is its argument; what it
            // changes is a `let`: `let t = collect(e)` is materialized once,
            // where it is, however many statements read `t` (see the `let`
            // lowering), where a plain `let` is inlined into each reader.
            if (call.args.size() != 1 || !call.named_args.empty()) {
                return std::unexpected(LowerError{.message = "collect expects exactly 1 argument"});
            }
            return lower_expr(*call.args[0]);
        }
        if (call.callee == "matmul") {
            if (call.args.size() != 2) {
                return std::unexpected(LowerError{.message = "matmul expects exactly 2 arguments"});
            }
            auto left = lower_expr(*call.args[0]);
            if (!left.has_value()) {
                return left;
            }
            auto right = lower_expr(*call.args[1]);
            if (!right.has_value()) {
                return right;
            }
            auto node = builder_.matmul();
            node->add_child(std::move(left.value()));
            node->add_child(std::move(right.value()));
            return node;
        }
        if (call.callee == "as_timeframe") {
            if (call.args.size() != 2) {
                return std::unexpected(LowerError{.message = "as_timeframe expects 2 arguments"});
            }
            auto base = lower_expr(*call.args[0]);
            if (!base.has_value()) {
                return base;
            }
            // The column is named, not read, so a bare name is the column even
            // where a binding shares it. `^name` asks for the binding.
            const Expr& column = *call.args[1];
            const std::string* col_name = nullptr;
            if (const auto* ident = std::get_if<IdentifierExpr>(&column.node)) {
                col_name = ident->lexical ? nullptr : &ident->name;
            } else if (const auto* lit = std::get_if<LiteralExpr>(&column.node)) {
                col_name = std::get_if<std::string>(&lit->value);
            }
            if (col_name == nullptr) {
                return std::unexpected(LowerError{
                    .message = "as_timeframe: second argument must be a column name, such as ts "
                               "or \"ts\""});
            }
            auto node = builder_.as_timeframe(*col_name);
            node->add_child(std::move(base.value()));
            return node;
        }
        if (call.callee == "rbind") {
            if (!call.named_args.empty()) {
                return std::unexpected(
                    LowerError{.message = "rbind does not accept named arguments"});
            }
            if (call.args.size() < 2) {
                return std::unexpected(
                    LowerError{.message = "rbind expects at least 2 table arguments"});
            }
            auto node = builder_.rbind();
            for (const auto& arg : call.args) {
                auto operand = lower_expr(*arg);
                if (!operand.has_value()) {
                    return operand;
                }
                node->add_child(std::move(operand.value()));
            }
            return node;
        }
        if (script_mode_ && ir::is_model_table_accessor(call.callee)) {
            const auto* name = call.args.size() == 1 && call.named_args.empty()
                                   ? std::get_if<IdentifierExpr>(&call.args[0]->node)
                                   : nullptr;
            if (name == nullptr || !model_names_.contains(name->name)) {
                return std::unexpected(LowerError{
                    .message = call.callee + ": expected the name of a model bound with `let`"});
            }
            std::vector<ir::Expr> args;
            args.push_back(ir::Expr{.node = ir::ColumnRef{.name = name->name}});
            return builder_.extern_call(call.callee, std::move(args));
        }
        if (call.callee == "columns") {
            if (call.args.size() != 1 || !call.named_args.empty()) {
                return std::unexpected(LowerError{.message = "columns expects exactly 1 argument"});
            }
            auto base = lower_expr(*call.args[0]);
            if (!base.has_value()) {
                return base;
            }
            auto node = builder_.columns();
            node->add_child(std::move(base.value()));
            return node;
        }
        if (const auto* sig = find_callable(call.callee);
            script_mode_ && sig != nullptr && functions_.contains(call.callee) &&
            (sig->return_type->kind == Type::Kind::DataFrame ||
             sig->return_type->kind == Type::Kind::TimeFrame)) {
            // A resource `fn` runs statements: it is a call of the program, run
            // where it is and never inlined into the plan around it.
            auto args = lower_extern_args(call);
            if (!args.has_value()) {
                return std::unexpected(std::move(args.error()));
            }
            return builder_.extern_call(call.callee, std::move(*args));
        }
        if (!table_externs_.contains(call.callee)) {
            if (const auto fn = functions_.find(call.callee); fn != functions_.end()) {
                return inline_table_udf(*fn->second, call);
            }
            return std::unexpected(LowerError{.message = "unknown table function: " + call.callee});
        }
        auto args = lower_extern_args(call);
        if (!args.has_value()) {
            return std::unexpected(std::move(args.error()));
        }
        auto node = builder_.extern_call(call.callee, std::move(*args));
        // A declared return schema narrows the call's result to its listed
        // columns, as any declared table schema does (SPEC.md 3.6). Proven
        // against the declaration itself, so it narrows without a data check.
        if (const auto decl = table_extern_decls_.find(call.callee);
            decl != table_extern_decls_.end() && decl->second != nullptr) {
            return declared_table_type(std::move(node), decl->second->return_type);
        }
        return node;
    }

    /// The arguments of an extern call, with names and defaults bound and each
    /// lowered for the call's declaration. A table argument -- a `DataFrame`
    /// parameter that is not the callee's first, like `adbc::write`'s -- cannot be
    /// an expression of the call, so in a script it becomes a binding of its own
    /// at this statement and the argument names it. Elsewhere the argument is
    /// lowered as it always was.
    auto lower_extern_args(const CallExpr& call)
        -> std::expected<std::vector<ir::Expr>, LowerError> {
        auto bound = bind_extern_call_args(call);
        if (!bound.has_value()) {
            return std::unexpected(std::move(bound.error()));
        }
        const CallableSig* const decl = find_callable(call.callee);
        std::vector<ir::Expr> args;
        args.reserve(bound->size());
        for (std::size_t i = 0; i < bound->size(); ++i) {
            const Expr& arg = *(*bound)[i];
            // The REPL runs a resource call in an argument first and passes its
            // result; a compiled program has no slot for that yet, and lowering
            // the call as an expression would not call it at all.
            if (script_mode_ && resource_functions_.has_value()) {
                if (const auto* nested_call = std::get_if<CallExpr>(&arg.node);
                    nested_call != nullptr && resource_functions_->contains(nested_call->callee) &&
                    find_callable(nested_call->callee) != nullptr &&
                    find_callable(nested_call->callee)->return_type->kind == Type::Kind::Resource) {
                    // `run(open("file:x"), ...)`: the inner call runs first and its
                    // connection is the argument. It is a temporary of this
                    // statement: released when the statement is done.
                    auto inner_args = lower_extern_args(*nested_call);
                    if (!inner_args.has_value()) {
                        return std::unexpected(inner_args.error());
                    }
                    std::string name = "__ibex_res_" + std::to_string(synthetic_counter_++);
                    preamble_calls_.push_back(
                        builder_.extern_call(nested_call->callee, std::move(*inner_args)));
                    preamble_positions_.push_back(current_position_);
                    preamble_binds_.emplace_back(
                        CallBind{.name = name, .resource = true, .hoisted = true});
                    resource_steps_.push_back(ResourceStep{.kind = ResourceStep::Kind::Unbind,
                                                           .name = name,
                                                           .source = {},
                                                           .position = current_position_});
                    args.push_back(ir::Expr{.node = ir::ColumnRef{.name = std::move(name)}});
                    continue;
                }
            }
            const bool is_table_param = script_mode_ && decl != nullptr &&
                                        i < decl->params->size() &&
                                        ((*decl->params)[i].type.kind == Type::Kind::DataFrame ||
                                         (*decl->params)[i].type.kind == Type::Kind::TimeFrame);
            // A table argument is a binding of this statement (below), which runs
            // a resource call in it first, as a `let` would. A scalar argument has
            // no such slot.
            if (script_mode_ && resource_functions_.has_value() && !is_table_param) {
                if (auto nested = resource_functions_->first_call(arg)) {
                    return std::unexpected(LowerError{
                        .message = call.callee + ": the argument calls " + *nested +
                                   ", which compiled programs cannot yet run inside another "
                                   "call unless it returns a resource or a table; bind its "
                                   "result with `let` first"});
                }
            }
            if (is_table_param) {
                auto plan = lower_expr(arg);
                if (!plan.has_value()) {
                    return std::unexpected(plan.error());
                }
                std::string name = "__ibex_arg_" + std::to_string(synthetic_counter_++);
                shared_bindings_.push_back(SharedBinding{
                    .name = name, .plan = std::move(plan.value()), .position = current_position_});
                args.push_back(ir::Expr{.node = ir::ColumnRef{.name = std::move(name)}});
                continue;
            }
            auto lowered = lower_extern_arg(call.callee, extern_param(call.callee, i), arg);
            if (!lowered.has_value()) {
                return std::unexpected(lowered.error());
            }
            args.push_back(std::move(lowered.value()));
        }
        return args;
    }

    /// True when `plan` calls a resource function. Such a plan runs where its
    /// statement is, once: it cannot be inlined into a later consumer (which
    /// would run it there, and once per consumer) or dropped as unused.
    [[nodiscard]] auto plan_calls_resource_function(const ir::Node& plan) const -> bool {
        if (!resource_functions_.has_value()) {
            return false;
        }
        if (plan.kind() == ir::NodeKind::ExternCall) {
            const auto& callee = ir::node_cast<ir::ExternCallNode>(plan).callee();
            // A model accessor names a model by its binding, so it must read the
            // model that is bound where it is written, not one bound later.
            if (resource_functions_->contains(callee) || ir::is_model_table_accessor(callee)) {
                return true;
            }
        }
        return std::ranges::any_of(plan.children(), [this](const auto& child) {
            return child != nullptr && plan_calls_resource_function(*child);
        });
    }

    /// What a call of `callee` takes and returns: a resource `fn` (which shadows
    /// an extern of the same name, as it does at run time), else an `extern fn`.
    struct CallableSig {
        const std::vector<Param>* params = nullptr;
        const Type* return_type = nullptr;
    };

    [[nodiscard]] auto find_callable(const std::string& callee) const -> const CallableSig* {
        if (const auto it = callable_cache_.find(callee); it != callable_cache_.end()) {
            return &it->second;
        }
        if (const auto fn = functions_.find(callee); fn != functions_.end() &&
                                                     resource_functions_.has_value() &&
                                                     resource_functions_->contains(callee)) {
            return &callable_cache_
                        .emplace(callee, CallableSig{.params = &fn->second->params,
                                                     .return_type = &fn->second->return_type})
                        .first->second;
        }
        const ExternDecl* extern_decl = nullptr;
        if (const auto it = extern_decls_.find(callee); it != extern_decls_.end()) {
            extern_decl = it->second;
        } else if (const auto table_it = table_extern_decls_.find(callee);
                   table_it != table_extern_decls_.end()) {
            extern_decl = table_it->second;
        }
        if (extern_decl == nullptr || functions_.contains(callee)) {
            return nullptr;
        }
        return &callable_cache_
                    .emplace(callee, CallableSig{.params = &extern_decl->params,
                                                 .return_type = &extern_decl->return_type})
                    .first->second;
    }

    /// The declared parameter `index` of `callee`, or null without a declaration.
    [[nodiscard]] auto extern_param(const std::string& callee, std::size_t index) const
        -> const Param* {
        const CallableSig* const decl = find_callable(callee);
        if (decl == nullptr || index >= decl->params->size()) {
            return nullptr;
        }
        return &(*decl->params)[index];
    }

    /// An extern argument lowered for its parameter: a `Series<T>` parameter takes
    /// the whole list (`lower_series_arg`), any other an ordinary expression.
    auto lower_extern_arg(const std::string& callee, const Param* param, const Expr& arg)
        -> std::expected<ir::Expr, LowerError> {
        if (param == nullptr || param->type.kind != Type::Kind::Series) {
            if (param != nullptr && param->type.kind == Type::Kind::Scalar &&
                std::holds_alternative<ArrayLiteralExpr>(arg.node)) {
                return std::unexpected(LowerError{.message = callee + ": argument '" + param->name +
                                                             "' expects a scalar, not a list"});
            }
            return lower_expr_to_ir(arg);
        }
        return lower_series_arg(callee, *param, arg);
    }

    /// The list of an `is_in(x, list)`: a list literal, or the name of a Series.
    /// `fn` is the call and `place` that of the list, for messages.
    auto lower_value_list(const Expr& expr, const std::string& fn = "is_in",
                          const std::string& place = "second")
        -> std::expected<ir::ValueListPtr, LowerError> {
        const auto fail = [&](const std::string& why) {
            return std::unexpected(LowerError{.message = fn + ": " + why});
        };
        const auto* array = std::get_if<ArrayLiteralExpr>(&expr.node);
        if (const auto* ident = std::get_if<IdentifierExpr>(&expr.node)) {
            if (const auto bound = series_lets_.find(ident->name); bound != series_lets_.end()) {
                array = bound->second;
            } else if (series_values_) {
                if (auto values = series_values_(ident->name)) {
                    return values;
                }
            }
            if (array == nullptr) {
                if (const auto list = compile_time_lists_.find(ident->name);
                    list != compile_time_lists_.end()) {
                    return std::make_shared<const ir::ValueList>(
                        ir::ValueList{.values = list->second});
                }
            }
        }
        if (array == nullptr) {
            return fail("the " + place +
                        " argument must be a list literal such as [1, 2], or the name of a "
                        "Series");
        }
        ir::ValueList list;
        for (std::size_t i = 0; i < array->elements.size(); ++i) {
            const auto null = [&] {
                return fail("a list of values cannot hold a null; test for one with is_null");
            };
            if (is_null_literal(*array->elements[i])) {
                return null();
            }
            auto lowered = lower_expr_to_ir(*array->elements[i]);
            if (!lowered.has_value()) {
                return std::unexpected(lowered.error());
            }
            auto* literal = std::get_if<ir::Literal>(&lowered->node);
            if (literal == nullptr) {
                return fail("element " + std::to_string(i) + " must be a literal");
            }
            if (std::holds_alternative<NullScalar>(literal->value)) {
                return null();
            }
            const bool added =
                !literal->duration &&
                std::visit(
                    [&]<typename V>(V& value) {
                        if constexpr (std::is_same_v<V, NullScalar> ||
                                      std::is_same_v<V, ir::ValueListPtr>) {
                            return false;
                        } else {
                            if (i == 0) {
                                list.values.template emplace<std::vector<V>>().reserve(
                                    array->elements.size());
                            }
                            auto* held = std::get_if<std::vector<V>>(&list.values);
                            if (held != nullptr) {
                                held->push_back(std::move(value));
                            }
                            return held != nullptr;
                        }
                    },
                    literal->value);
            if (!added) {
                return fail(literal->duration ? "a duration is not a value of a list"
                                              : "the values of a list must all be of one type");
            }
        }
        return std::make_shared<const ir::ValueList>(std::move(list));
    }

    /// A `Series<T>` extern argument (SPEC.md Section 11.2): a list literal of
    /// T, or a `let`-bound string list, as one `__series` value. Its elements
    /// are checked here, so the call never sees a wrong type or a null.
    auto lower_series_arg(const std::string& callee, const Param& param, const Expr& arg)
        -> std::expected<ir::Expr, LowerError> {
        const auto* element_type = std::get_if<ScalarType>(&param.type.arg);
        const auto fail = [&](const std::string& why) {
            return std::unexpected(
                LowerError{.message = callee + ": argument '" + param.name + "': " + why});
        };
        if (element_type == nullptr || *element_type == ScalarType::Decimal) {
            return fail("this Series element type is not supported for an extern parameter");
        }
        const ScalarKind kind = scalar_kind_of(*element_type);
        std::vector<ir::Literal> elements;
        const Expr* source = &arg;
        const ArrayLiteralExpr* let_list = nullptr;
        if (const auto* ident = std::get_if<IdentifierExpr>(&arg.node)) {
            if (const auto bound = series_lets_.find(ident->name); bound != series_lets_.end()) {
                let_list = bound->second;
            }
        }
        if (const auto* ident = std::get_if<IdentifierExpr>(&source->node);
            ident != nullptr && let_list == nullptr) {
            const auto list = compile_time_lists_.find(ident->name);
            if (list == compile_time_lists_.end() || kind != ScalarKind::String) {
                return fail(
                    "expects a Series argument: a list literal such as [\"a\", \"b\"], "
                    "or a let-bound list");
            }
            elements.reserve(list->second.size());
            for (const auto& text : list->second) {
                elements.push_back(ir::Literal{.value = text});
            }
            return ir::make_series_arg(kind, std::move(elements));
        }
        const auto* array =
            let_list != nullptr ? let_list : std::get_if<ArrayLiteralExpr>(&source->node);
        if (array == nullptr) {
            return fail(
                "expects a Series argument: a list literal such as [\"a\", \"b\"], "
                "or a let-bound list");
        }
        elements.reserve(array->elements.size());
        // Worded as the REPL's evaluation of the same argument words them.
        const auto type_name = [&] -> std::string {
            switch (*element_type) {
                case ScalarType::Int32:
                    return "Int32";
                case ScalarType::Int64:
                    return "Int64";
                case ScalarType::Float32:
                    return "Float32";
                case ScalarType::Float64:
                    return "Float64";
                case ScalarType::Bool:
                    return "Bool";
                case ScalarType::String:
                    return "String";
                case ScalarType::Date:
                    return "Date";
                case ScalarType::Timestamp:
                    return "Timestamp";
                case ScalarType::Decimal:
                    break;
            }
            return "Decimal";
        };
        for (std::size_t i = 0; i < array->elements.size(); ++i) {
            if (is_null_literal(*array->elements[i])) {
                return fail("a Series argument cannot hold a null");
            }
            auto lowered = lower_expr_to_ir(*array->elements[i]);
            if (!lowered.has_value()) {
                return std::unexpected(lowered.error());
            }
            auto* literal = std::get_if<ir::Literal>(&lowered->node);
            if (literal == nullptr) {
                return fail("element " + std::to_string(i) + " must be a literal");
            }
            if (std::holds_alternative<NullScalar>(literal->value)) {
                // An extern never receives a null (Section 11.2), in a list or not.
                return fail("a Series argument cannot hold a null");
            }
            if (kind == ScalarKind::Double) {
                if (const auto* whole = std::get_if<std::int64_t>(&literal->value)) {
                    literal->value = static_cast<double>(*whole);
                }
            }
            const bool matches = std::visit(
                [&](const auto& v) {
                    using V = std::decay_t<decltype(v)>;
                    switch (kind) {
                        case ScalarKind::Int:
                            return std::is_same_v<V, std::int64_t>;
                        case ScalarKind::Double:
                            return std::is_same_v<V, double>;
                        case ScalarKind::Bool:
                            return std::is_same_v<V, bool>;
                        case ScalarKind::String:
                            return std::is_same_v<V, std::string>;
                        case ScalarKind::Date:
                            return std::is_same_v<V, Date>;
                        case ScalarKind::Timestamp:
                            return std::is_same_v<V, Timestamp>;
                        case ScalarKind::Decimal:
                            return false;
                    }
                    return false;
                },
                literal->value);
            if (!matches) {
                return fail("series literal has wrong type (expected " + type_name() + ")");
            }
            elements.push_back(std::move(*literal));
        }
        return ir::make_series_arg(kind, std::move(elements));
    }

    /// A call of a column function, an extern returning `Series<T>` (SPEC.md
    /// Section 11.3), inside a clause. Its arguments are bound by declaration
    /// (names, defaults). A `Series<T>` argument is a row expression of the
    /// clause, wrapped by `ir::make_column_arg`; a scalar argument must be the
    /// same for every row, which the runtime checks when it evaluates it once.
    auto lower_column_function_call(const CallExpr& call, const CallableSig& sig)
        -> std::expected<ir::Expr, LowerError> {
        const auto fail = [&](const std::string& why) {
            return std::unexpected(LowerError{.message = call.callee + ": " + why});
        };
        const auto* result = std::get_if<ScalarType>(&sig.return_type->arg);
        if (result == nullptr || *result == ScalarType::Decimal) {
            return fail("this Series result type is not supported for a column function");
        }
        auto bound = bind_extern_call_args(call);
        if (!bound.has_value()) {
            return std::unexpected(std::move(bound.error()));
        }
        ir::CallExpr lowered;
        lowered.callee = call.callee;
        lowered.args.reserve(bound->size());
        for (std::size_t i = 0; i < bound->size(); ++i) {
            const Param& param = (*sig.params)[i];
            const Expr& arg = *(*bound)[i];
            const bool is_list = std::holds_alternative<ArrayLiteralExpr>(arg.node);
            if (param.type.kind == Type::Kind::Series) {
                const auto* element = std::get_if<ScalarType>(&param.type.arg);
                if (element == nullptr || *element == ScalarType::Decimal) {
                    return fail("argument '" + param.name +
                                "': this Series element type is not supported");
                }
                if (is_list) {
                    return fail("argument '" + param.name +
                                "' is a column of the clause's rows, not a list");
                }
                auto column = lower_expr_to_ir(arg);
                if (!column.has_value()) {
                    return std::unexpected(column.error());
                }
                lowered.args.push_back(ir::make_expr_ptr(
                    ir::make_column_arg(std::move(*column), scalar_kind_of(*element))));
                continue;
            }
            if (param.type.kind != Type::Kind::Scalar) {
                return fail("parameter '" + param.name +
                            "' of a column function must be a scalar or a Series");
            }
            if (is_list) {
                return fail("argument '" + param.name + "' expects a scalar, not a list");
            }
            auto scalar = lower_expr_to_ir(arg);
            if (!scalar.has_value()) {
                return std::unexpected(scalar.error());
            }
            lowered.args.push_back(ir::make_expr_ptr(std::move(*scalar)));
        }
        return ir::Expr{.node = std::move(lowered)};
    }

    auto bind_extern_call_args(const CallExpr& call)
        -> std::expected<std::vector<const Expr*>, LowerError> {
        const CallableSig* const decl = find_callable(call.callee);
        if (decl == nullptr) {
            if (!call.named_args.empty()) {
                return std::unexpected(LowerError{
                    .message = call.callee + ": named arguments require an extern declaration"});
            }
            std::vector<const Expr*> positional;
            positional.reserve(call.args.size());
            for (const auto& arg : call.args) {
                positional.push_back(arg.get());
            }
            return positional;
        }

        const auto& params = *decl->params;
        std::vector<const Expr*> bound(params.size(), nullptr);
        robin_hood::unordered_map<std::string, std::size_t> param_index;
        param_index.reserve(params.size());
        for (std::size_t i = 0; i < params.size(); ++i) {
            param_index.emplace(params[i].name, i);
        }

        if (call.args.size() > params.size()) {
            return std::unexpected(
                LowerError{.message = call.callee + ": too many positional arguments"});
        }
        for (std::size_t i = 0; i < call.args.size(); ++i) {
            bound[i] = call.args[i].get();
        }
        for (const auto& named_arg : call.named_args) {
            const auto it = param_index.find(named_arg.name);
            if (it == param_index.end()) {
                return std::unexpected(LowerError{
                    .message = call.callee + ": unknown named argument '" + named_arg.name + "'"});
            }
            auto& slot = bound[it->second];
            if (slot != nullptr) {
                return std::unexpected(
                    LowerError{.message = call.callee + ": duplicate argument for parameter '" +
                                          params[it->second].name + "'"});
            }
            slot = named_arg.value.get();
        }
        for (std::size_t i = 0; i < params.size(); ++i) {
            if (bound[i] != nullptr) {
                continue;
            }
            if (params[i].default_value != nullptr) {
                bound[i] = params[i].default_value.get();
                continue;
            }
            return std::unexpected(LowerError{
                .message = call.callee + ": missing required argument '" + params[i].name + "'"});
        }
        return bound;
    }

    auto lower_identifier(const IdentifierExpr& ident) -> LowerResult {
        if (bindings_ != nullptr) {
            if (const auto it = bindings_->find(ident.name); it != bindings_->end()) {
                return builder_.clone_node(*it->second);
            }
        }
        return builder_.scan(ident.name);
    }

    auto lower_join(const JoinExpr& join) -> LowerResult {
        auto left = lower_expr(*join.left);
        if (!left) {
            return left;
        }
        auto right = lower_expr(*join.right);
        if (!right) {
            return right;
        }

        ir::JoinKind kind = ir::JoinKind::Inner;
        switch (join.kind) {
            case JoinKind::Inner:
                kind = ir::JoinKind::Inner;
                break;
            case JoinKind::Left:
                kind = ir::JoinKind::Left;
                break;
            case JoinKind::Right:
                kind = ir::JoinKind::Right;
                break;
            case JoinKind::Outer:
                kind = ir::JoinKind::Outer;
                break;
            case JoinKind::Semi:
                kind = ir::JoinKind::Semi;
                break;
            case JoinKind::Anti:
                kind = ir::JoinKind::Anti;
                break;
            case JoinKind::Cross:
                kind = ir::JoinKind::Cross;
                break;
            case JoinKind::Asof:
                kind = ir::JoinKind::Asof;
                break;
        }

        // Resolve the `on` clause: equikeys from the braced list path are
        // already in join.keys; an expression stored in join.predicate is
        // either a bare identifier (equikey) or a general predicate.
        std::vector<ir::JoinKey> keys;
        keys.reserve(join.keys.size() + (join.predicate.has_value() ? 1U : 0U));
        for (const auto& key : join.keys) {
            keys.emplace_back(key.left, key.right);
        }
        std::optional<ir::Expr> predicate;

        if (join.predicate.has_value()) {
            const Expr& on_expr = **join.predicate;
            if (const auto* ident = std::get_if<IdentifierExpr>(&on_expr.node)) {
                // Bare identifier → equikey (backward compat: `A join B on key`)
                keys.emplace_back(ident->name);
            } else {
                // General expression → non-equijoin predicate
                const bool outer_context = std::exchange(in_join_predicate_, true);
                auto pred = lower_expr_to_ir(on_expr);
                in_join_predicate_ = outer_context;
                if (!pred) {
                    return std::unexpected(pred.error());
                }
                predicate = std::move(*pred);
            }
        }

        ir::JoinSuffixPolicy suffix{};
        if (join.suffix.has_value()) {
            suffix = ir::JoinSuffixPolicy{
                .present = true, .left = join.suffix->left, .right = join.suffix->right};
        }

        const ir::NullMatch null_match =
            join.null_match.has_value() && *join.null_match == JoinNullMatch::Equal
                ? ir::NullMatch::Equal
                : ir::NullMatch::Never;
        // Value-initialized, not default-initialized: `JoinExpect` has no
        // member defaults, so `ir::JoinExpect expect;` would leave it
        // indeterminate. `{}` is the neutral n:n.
        ir::JoinExpect expect{};
        if (join.expect.has_value()) {
            const auto multiplicity = [](JoinMultiplicity m) {
                return m == JoinMultiplicity::One ? ir::JoinMultiplicity::One
                                                  : ir::JoinMultiplicity::Many;
            };
            expect = ir::JoinExpect{.left = multiplicity(join.expect->left),
                                    .right = multiplicity(join.expect->right)};
        }
        ir::MatchSelection take = ir::MatchSelection::All;
        if (join.take.has_value()) {
            switch (*join.take) {
                case MatchSelection::All:
                    take = ir::MatchSelection::All;
                    break;
                case MatchSelection::First:
                    take = ir::MatchSelection::First;
                    break;
                case MatchSelection::Last:
                    take = ir::MatchSelection::Last;
                    break;
                case MatchSelection::Any:
                    take = ir::MatchSelection::Any;
                    break;
            }
        }
        auto node = builder_.join(kind, std::move(keys), std::move(predicate), std::move(suffix),
                                  null_match, expect, take, join.asof);
        node->add_child(std::move(left.value()));
        node->add_child(std::move(right.value()));
        return node;
    }

    auto expand_map_fields(const std::vector<Field>& base_fields,
                           const std::vector<MapField>& map_fields)
        -> std::expected<std::vector<Field>, LowerError> {
        std::vector<Field> expanded;
        expanded.reserve(base_fields.size() + map_fields.size());
        for (const auto& field : base_fields) {
            expanded.push_back(clone_field(field));
        }
        for (const auto& map_field : map_fields) {
            auto generated = expand_one_map_field(map_field);
            if (!generated.has_value()) {
                return std::unexpected(generated.error());
            }
            for (auto& field : *generated) {
                expanded.push_back(std::move(field));
            }
        }
        return expanded;
    }

    auto expand_one_map_field(const MapField& map_field)
        -> std::expected<std::vector<Field>, LowerError> {
        std::vector<Field> expanded;
        robin_hood::unordered_map<std::string, CompileTimeValue> env;
        const auto step = [&](auto&& self,
                              std::size_t binding_idx) -> std::expected<void, LowerError> {
            if (binding_idx == map_field.bindings.size()) {
                if (map_field.where_expr) {
                    auto where_value = eval_compile_expr(*map_field.where_expr, env);
                    if (!where_value.has_value()) {
                        return std::unexpected(where_value.error());
                    }
                    auto keep = compile_value_as_bool(*where_value);
                    if (!keep.has_value()) {
                        return std::unexpected(LowerError{
                            .message = "compile-time map where-clause must evaluate to Bool"});
                    }
                    if (!*keep) {
                        return {};
                    }
                }
                auto alias = render_alias_template(map_field.alias_template, env);
                if (!alias.has_value()) {
                    return std::unexpected(alias.error());
                }
                auto expr = substitute_map_expr(*map_field.expr, env);
                if (!expr.has_value()) {
                    return std::unexpected(expr.error());
                }
                expanded.push_back(Field{.name = std::move(*alias), .expr = std::move(*expr)});
                return {};
            }

            const auto& binding = map_field.bindings[binding_idx];
            const auto it = compile_time_lists_.find(binding.source_name);
            if (it == compile_time_lists_.end()) {
                return std::unexpected(LowerError{
                    .message = "unknown compile-time string list in map: " + binding.source_name});
            }
            for (std::size_t idx = 0; idx < it->second.size(); ++idx) {
                env[binding.value_name] = CompileTimeValue{.value = it->second[idx]};
                if (binding.index_name.has_value()) {
                    env[*binding.index_name] =
                        CompileTimeValue{.value = static_cast<std::int64_t>(idx)};
                }
                auto next = self(self, binding_idx + 1);
                if (!next.has_value()) {
                    return next;
                }
            }
            return {};
        };

        auto status = step(step, 0);
        if (!status.has_value()) {
            return std::unexpected(status.error());
        }
        return expanded;
    }

    auto lower_block(const BlockExpr& block) -> LowerResult {
        return lower_block(*block.base, block.clauses);
    }

    auto lower_block(const Expr& base_expr, const std::vector<Clause>& clauses) -> LowerResult {
        auto base = lower_expr(base_expr);
        if (!base.has_value()) {
            return base;
        }

        ClauseState state;
        for (const auto& clause : clauses) {
            if (!state.record(clause)) {
                return std::unexpected(LowerError{.message = state.error});
            }
        }
        if (state.select && state.update) {
            return std::unexpected(
                LowerError{.message = "select and update are mutually exclusive"});
        }
        if (state.distinct && (state.select || state.update)) {
            return std::unexpected(
                LowerError{.message = "distinct is mutually exclusive with select/update"});
        }
        if (state.head && state.tail) {
            return std::unexpected(LowerError{.message = "head and tail are mutually exclusive"});
        }
        if (state.distinct && state.by) {
            return std::unexpected(LowerError{.message = "distinct cannot be used with by"});
        }
        if (state.by && !state.model && !state.select && !state.update && !state.head &&
            !state.tail && !state.resample && !state.dcast) {
            return std::unexpected(
                LowerError{.message = "by requires select, update, model, head, or tail"});
        }
        if (state.resample && state.window) {
            return std::unexpected(
                LowerError{.message = "resample and window are mutually exclusive"});
        }
        if (state.window && state.window->rows.has_value() && !state.update && !state.select) {
            return std::unexpected(
                LowerError{.message = "a window of rows requires an update or select clause"});
        }
        if (state.resample && !state.select) {
            return std::unexpected(LowerError{.message = "resample requires a select clause"});
        }
        if (state.resample && state.update) {
            return std::unexpected(LowerError{.message = "resample cannot be used with update"});
        }
        if (state.melt && (state.update || state.distinct || state.dcast || state.by ||
                           state.window || state.resample || state.rename)) {
            return std::unexpected(LowerError{
                .message = "melt is mutually exclusive with update, distinct, dcast, by, window, "
                           "resample, and rename"});
        }
        if (state.dcast && (state.update || state.distinct || state.melt || state.window ||
                            state.resample || state.rename)) {
            return std::unexpected(LowerError{
                .message = "dcast is mutually exclusive with update, distinct, melt, window, "
                           "resample, and rename"});
        }
        if (state.dcast && !state.select) {
            return std::unexpected(
                LowerError{.message = "dcast requires a select clause for the value column"});
        }
        if (state.dcast && !state.by) {
            return std::unexpected(
                LowerError{.message = "dcast requires a by clause for the row keys"});
        }
        // cov / corr / transpose are standalone — mutually exclusive with most other clauses.
        const bool has_matrix_op = state.cov || state.corr || state.transpose;
        if (has_matrix_op &&
            (state.select || state.update || state.by || state.distinct || state.melt ||
             state.dcast || state.window || state.resample || state.rename)) {
            return std::unexpected(LowerError{
                .message = "cov/corr/transpose are mutually exclusive with select, update, by, "
                           "distinct, melt, dcast, window, resample, and rename"});
        }
        if ((state.cov ? 1 : 0) + (state.corr ? 1 : 0) + (state.transpose ? 1 : 0) > 1) {
            return std::unexpected(
                LowerError{.message = "cov, corr, and transpose are mutually exclusive"});
        }

        // model is standalone — mutually exclusive with most other clauses.
        if (state.model && (state.select || state.update || state.distinct || state.melt ||
                            state.dcast || state.window || state.resample || state.rename ||
                            state.cov || state.corr || state.transpose)) {
            return std::unexpected(LowerError{
                .message = "model is mutually exclusive with select, update, distinct, "
                           "melt, dcast, window, resample, rename, cov, corr, and transpose"});
        }

        // `map { }` is the terminal, standalone clause of a block: it replaces
        // the column set outright and evaluates its fields row-wise.
        if (state.map != nullptr) {
            const bool has_other_clause = state.filter || state.select || state.distinct ||
                                          state.update || state.rename || state.order ||
                                          state.head || state.tail || state.by || state.window ||
                                          state.resample || state.melt || state.dcast ||
                                          state.cov || state.corr || state.transpose || state.model;
            if (has_other_clause) {
                return std::unexpected(
                    LowerError{.message = "map { } must be the only clause in its block"});
            }
            if (state.map->fields.empty()) {
                return std::unexpected(LowerError{.message = "map { } needs at least one field"});
            }
            std::vector<ir::FieldSpec> fields;
            fields.reserve(state.map->fields.size());
            for (const auto& field : state.map->fields) {
                if (field.expr == nullptr) {
                    return std::unexpected(LowerError{.message = "map { } field '" + field.name +
                                                                 "' needs an expression"});
                }
                auto expr = lower_expr_to_ir(*field.expr);
                if (!expr.has_value()) {
                    return std::unexpected(expr.error());
                }
                fields.push_back(
                    ir::FieldSpec{.alias = field.name, .expr = std::move(expr.value())});
            }
            auto map_node = builder_.map(std::move(fields));
            map_node->add_child(std::move(base.value()));
            return ir::NodePtr{std::move(map_node)};
        }

        auto node = std::move(base.value());

        if (state.filter) {
            auto filtered = lower_filter(*state.filter->predicate, std::move(node));
            if (!filtered.has_value()) {
                return std::unexpected(filtered.error());
            }
            node = std::move(filtered.value());
        }

        if (state.rename) {
            auto renames = lower_rename(*state.rename);
            if (!renames.has_value()) {
                return std::unexpected(renames.error());
            }
            auto rename_node = builder_.rename(std::move(renames.value()));
            rename_node->add_child(std::move(node));
            node = std::move(rename_node);
        }

        std::vector<Field> expanded_select_fields;
        if (state.select) {
            auto expanded = expand_map_fields(state.select->fields, state.select->map_fields);
            if (!expanded.has_value()) {
                return std::unexpected(expanded.error());
            }
            expanded_select_fields = std::move(*expanded);
        }

        // `window` + `select` is a row-preserving rolling projection, not an
        // aggregation: each listed field is computed over the trailing window
        // (aggregate calls like max/first become their rolling_* form), then the
        // result is projected down to the time index, group keys, and fields.
        // It is handled entirely in the `window` block below, so it must skip the
        // aggregate/projection lowering here.
        const bool window_select = state.window && state.select;
        std::vector<ir::ColumnRef> window_columns;
        if (window_select) {
            window_columns = window_select_columns(state.by, expanded_select_fields);
            // A bare column is only kept, not computed.
            std::erase_if(expanded_select_fields,
                          [](const Field& field) { return field.expr == nullptr; });
            for (auto& field : expanded_select_fields) {
                if (field.expr != nullptr) {
                    rewrite_aggregates_to_rolling(*field.expr);
                }
            }
        }

        if (!window_select && !state.resample && !state.melt && !state.dcast && state.select &&
            select_has_aggregate(expanded_select_fields)) {
            auto aggregate = lower_aggregate(state.by, expanded_select_fields, std::move(node));
            if (!aggregate.has_value()) {
                return std::unexpected(aggregate.error());
            }
            node = std::move(aggregate.value());
        } else if (!window_select && !state.resample && !state.melt && !state.dcast &&
                   state.select) {
            // `select` + `by` emits one row per group (SPEC 5.3), so a field
            // must be an aggregate or a group key. Without an aggregate this
            // branch only projects, which would drop the `by` and return every
            // row -- `lag` reading across groups, `rank` over the whole table.
            // A `by` here belongs to the select unless a head/tail limit
            // claims it.
            if (state.by != nullptr && !state.head && !state.tail) {
                if (auto err = check_grouped_select_fields(*state.by, expanded_select_fields)) {
                    return std::unexpected(std::move(*err));
                }
            }
            auto project = lower_select_projection(expanded_select_fields,
                                                   state.select->tuple_fields, std::move(node));
            if (!project.has_value()) {
                return std::unexpected(project.error());
            }
            node = std::move(project.value());
        } else if (state.distinct) {
            auto project = lower_select_projection(state.distinct->fields, {}, std::move(node));
            if (!project.has_value()) {
                return std::unexpected(project.error());
            }
            auto distinct = builder_.distinct();
            distinct->add_child(std::move(project.value()));
            node = std::move(distinct);
        }

        // A `window` computes the update itself, so the sort goes below both.
        const bool window_update = state.window && state.update && !state.resample;
        if (state.order && window_update) {
            node = lower_order(*state.order, std::move(node));
        }

        if (state.update) {
            auto expanded = expand_map_fields(state.update->fields, state.update->map_fields);
            if (!expanded.has_value()) {
                return std::unexpected(expanded.error());
            }
            // Inside a `window` block an aggregate call is windowed — rewrite it
            // to its rolling_* form (mirrors the `window` + `select` handling).
            if (state.window) {
                for (auto& field : *expanded) {
                    if (field.expr != nullptr) {
                        rewrite_aggregates_to_rolling(*field.expr);
                    }
                }
            }
            auto update = lower_update(state.by, *expanded, state.update->tuple_fields,
                                       state.update->merge_expr);
            if (!update.has_value()) {
                return std::unexpected(update.error());
            }
            if (state.update->guard) {
                if (state.window) {
                    rewrite_aggregates_to_rolling(*state.update->guard);
                }
                auto guard = lower_expr_to_ir(*state.update->guard);
                if (!guard.has_value()) {
                    return std::unexpected(guard.error());
                }
                update.value()->set_guard(std::move(guard.value()));
            }
            if (state.window && state.window->rows.has_value()) {
                if (auto error = window_over_rows(**update, *state.window->rows)) {
                    return std::unexpected(std::move(*error));
                }
            }
            update.value()->add_child(std::move(node));
            node = std::move(update.value());
        }

        // `order` normally precedes `window` (canonical clause order). With
        // `resample`, though, the sort targets the emitted bars, not the input
        // ticks — so it is deferred until after the resample node below.
        if (state.order && !state.resample && !window_update) {
            node = lower_order(*state.order, std::move(node));
        }

        if (window_select) {
            // The rolling computation is an Update (reusing `by` for the
            // per-group window).
            const ExprPtr no_merge;
            auto update = lower_update(state.by, expanded_select_fields, {}, no_merge);
            if (!update.has_value()) {
                return std::unexpected(update.error());
            }
            if (state.window->rows.has_value()) {
                if (auto error = window_over_rows(**update, *state.window->rows)) {
                    return std::unexpected(std::move(*error));
                }
            }
            update.value()->add_child(std::move(node));
            node = std::move(update.value());
        }

        // A window of rows is in the update's calls already.
        if (state.window && !state.window->rows.has_value()) {
            auto duration = parse_duration(state.window->duration.text);
            if (!duration.has_value()) {
                return std::unexpected(duration.error());
            }
            auto window_node = builder_.window(duration.value(), state.window->aligned);
            window_node->add_child(std::move(node));
            node = std::move(window_node);
        }

        if (window_select) {
            auto project = builder_.project(std::move(window_columns));
            project->add_child(std::move(node));
            node = std::move(project);
        }

        if (state.resample) {
            auto duration = parse_duration(state.resample->duration.text);
            if (!duration.has_value())
                return std::unexpected(duration.error());
            std::vector<ir::ColumnRef> extra_group_by;
            if (state.by) {
                auto keys = lower_group_by_bare_only(*state.by, "resample");
                if (!keys.has_value())
                    return std::unexpected(keys.error());
                extra_group_by = std::move(keys.value());
            }
            auto lowered_resample = lower_resample_aggs(*state.select, extra_group_by);
            if (!lowered_resample.has_value())
                return std::unexpected(lowered_resample.error());
            auto lowered = std::move(lowered_resample.value());
            if (!lowered.preagg_updates.empty()) {
                auto preagg = builder_.update(std::move(lowered.preagg_updates));
                preagg->add_child(std::move(node));
                node = std::move(preagg);
            }
            auto resample_node = builder_.resample(duration.value(), std::move(extra_group_by),
                                                   std::move(lowered.aggs));
            resample_node->add_child(std::move(node));
            node = std::move(resample_node);
            if (!lowered.postagg_updates.empty()) {
                auto postagg = builder_.update(std::move(lowered.postagg_updates));
                postagg->add_child(std::move(node));
                node = std::move(postagg);

                // An empty reference is the internal Project marker for the
                // runtime time-index column.  Resample's bucket column name is
                // known only at execution time, so it cannot be named here.
                std::vector<ir::ColumnRef> columns;
                columns.reserve(1 + (state.by ? state.by->keys.size() : 0) +
                                lowered.final_columns.size());
                columns.push_back(ir::ColumnRef{.name = ""});
                if (state.by) {
                    for (const auto& key : state.by->keys) {
                        columns.push_back(ir::ColumnRef{.name = key.name});
                    }
                }
                for (const auto& name : lowered.final_columns) {
                    columns.push_back(ir::ColumnRef{.name = name});
                }
                auto project = builder_.project(std::move(columns));
                project->add_child(std::move(node));
                node = std::move(project);
            }

            // Deferred from the pre-window slot above: `order` on a resample
            // sorts the emitted bars (e.g. group them by symbol), not the input.
            if (state.order) {
                node = lower_order(*state.order, std::move(node));
            }
        }

        if (state.melt) {
            std::vector<std::string> id_cols;
            id_cols.reserve(state.melt->id_fields.size());
            for (const auto& field : state.melt->id_fields) {
                id_cols.push_back(field.name);
            }
            std::vector<std::string> measure_cols;
            if (state.select) {
                measure_cols.reserve(state.select->fields.size());
                for (const auto& field : state.select->fields) {
                    measure_cols.push_back(field.name);
                }
            }
            auto melt_node = builder_.melt(std::move(id_cols), std::move(measure_cols));
            melt_node->add_child(std::move(node));
            node = std::move(melt_node);
        }

        if (state.dcast) {
            // Extract the value column name from the select clause.
            // dcast expects exactly one field in select (the value column).
            if (state.select->fields.size() != 1) {
                return std::unexpected(
                    LowerError{.message = "dcast select must specify exactly one value column"});
            }
            std::string value_col = state.select->fields[0].name;
            std::vector<std::string> row_keys;
            row_keys.reserve(state.by->keys.size());
            for (const auto& key : state.by->keys) {
                row_keys.push_back(key.name);
            }
            auto dcast_node = builder_.dcast(state.dcast->pivot_column, std::move(value_col),
                                             std::move(row_keys));
            dcast_node->add_child(std::move(node));
            node = std::move(dcast_node);
        }

        if (state.cov) {
            auto cov_node = builder_.cov();
            cov_node->add_child(std::move(node));
            node = std::move(cov_node);
        }

        if (state.corr) {
            auto corr_node = builder_.corr();
            corr_node->add_child(std::move(node));
            node = std::move(corr_node);
        }

        if (state.transpose) {
            auto transpose_node = builder_.transpose();
            transpose_node->add_child(std::move(node));
            node = std::move(transpose_node);
        }

        if (state.model) {
            auto model_result = lower_model(*state.model);
            if (!model_result.has_value()) {
                return std::unexpected(model_result.error());
            }
            auto& [formula, method, params] = model_result.value();
            std::vector<ir::ColumnRef> keys;
            if (state.by != nullptr) {
                auto group_by = lower_group_by(*state.by);
                if (!group_by.has_value()) {
                    return std::unexpected(group_by.error());
                }
                keys = std::move(group_by->keys);
                if (auto error = check_model_keys(formula, keys)) {
                    return std::unexpected(std::move(*error));
                }
                if (!group_by->preagg_updates.empty()) {
                    auto computed = builder_.update(std::move(group_by->preagg_updates));
                    computed->add_child(std::move(node));
                    node = std::move(computed);
                }
            }
            auto model_node = builder_.model(std::move(formula), std::move(method),
                                             std::move(params), std::move(keys));
            model_node->add_child(std::move(node));
            node = std::move(model_node);
        }

        if (state.head) {
            std::vector<ir::ColumnRef> head_group_by;
            if (state.by != nullptr) {
                auto group_by_result = lower_group_by_bare_only(*state.by, "head");
                if (!group_by_result.has_value()) {
                    return std::unexpected(group_by_result.error());
                }
                head_group_by = std::move(group_by_result.value());
            }
            auto count_expr = lower_expr_to_ir(*state.head->count);
            if (!count_expr.has_value()) {
                return std::unexpected(count_expr.error());
            }
            auto head_node = builder_.head(std::move(count_expr.value()), std::move(head_group_by));
            head_node->add_child(std::move(node));
            node = std::move(head_node);
        }

        if (state.tail) {
            std::vector<ir::ColumnRef> tail_group_by;
            if (state.by != nullptr) {
                auto group_by_result = lower_group_by_bare_only(*state.by, "tail");
                if (!group_by_result.has_value()) {
                    return std::unexpected(group_by_result.error());
                }
                tail_group_by = std::move(group_by_result.value());
            }
            auto count_expr = lower_expr_to_ir(*state.tail->count);
            if (!count_expr.has_value()) {
                return std::unexpected(count_expr.error());
            }
            auto tail_node = builder_.tail(std::move(count_expr.value()), std::move(tail_group_by));
            tail_node->add_child(std::move(node));
            node = std::move(tail_node);
        }

        return node;
    }

    struct ClauseState {
        const FilterClause* filter = nullptr;
        const SelectClause* select = nullptr;
        const DistinctClause* distinct = nullptr;
        const UpdateClause* update = nullptr;
        const RenameClause* rename = nullptr;
        const OrderClause* order = nullptr;
        const HeadClause* head = nullptr;
        const TailClause* tail = nullptr;
        const ByClause* by = nullptr;
        const WindowClause* window = nullptr;
        const ResampleClause* resample = nullptr;
        const MeltClause* melt = nullptr;
        const DcastClause* dcast = nullptr;
        const CovClause* cov = nullptr;
        const CorrClause* corr = nullptr;
        const TransposeClause* transpose = nullptr;
        const ModelClause* model = nullptr;
        const MapClause* map = nullptr;
        std::string error;

        auto record(const Clause& clause) -> bool {
            if (std::holds_alternative<FilterClause>(clause)) {
                if (filter != nullptr) {
                    error = "duplicate filter clause";
                    return false;
                }
                filter = &std::get<FilterClause>(clause);
                return true;
            }
            if (std::holds_alternative<SelectClause>(clause)) {
                if (select != nullptr) {
                    error = "duplicate select clause";
                    return false;
                }
                select = &std::get<SelectClause>(clause);
                return true;
            }
            if (std::holds_alternative<DistinctClause>(clause)) {
                if (distinct != nullptr) {
                    error = "duplicate distinct clause";
                    return false;
                }
                distinct = &std::get<DistinctClause>(clause);
                return true;
            }
            if (std::holds_alternative<UpdateClause>(clause)) {
                if (update != nullptr) {
                    error = "duplicate update clause";
                    return false;
                }
                update = &std::get<UpdateClause>(clause);
                return true;
            }
            if (std::holds_alternative<RenameClause>(clause)) {
                if (rename != nullptr) {
                    error = "duplicate rename clause";
                    return false;
                }
                rename = &std::get<RenameClause>(clause);
                return true;
            }
            if (std::holds_alternative<OrderClause>(clause)) {
                if (order != nullptr) {
                    const auto& other = std::get<OrderClause>(clause);
                    error = order->is_index != other.is_index
                                ? "order and index in one block: `index` sorts the rows itself"
                            : other.is_index ? "duplicate index clause"
                                             : "duplicate order clause";
                    return false;
                }
                order = &std::get<OrderClause>(clause);
                return true;
            }
            if (std::holds_alternative<HeadClause>(clause)) {
                if (head != nullptr) {
                    error = "duplicate head clause";
                    return false;
                }
                head = &std::get<HeadClause>(clause);
                return true;
            }
            if (std::holds_alternative<TailClause>(clause)) {
                if (tail != nullptr) {
                    error = "duplicate tail clause";
                    return false;
                }
                tail = &std::get<TailClause>(clause);
                return true;
            }
            if (std::holds_alternative<ByClause>(clause)) {
                if (by != nullptr) {
                    error = "duplicate by clause";
                    return false;
                }
                by = &std::get<ByClause>(clause);
                return true;
            }
            if (std::holds_alternative<WindowClause>(clause)) {
                if (window != nullptr) {
                    error = "duplicate window clause";
                    return false;
                }
                window = &std::get<WindowClause>(clause);
                return true;
            }
            if (std::holds_alternative<ResampleClause>(clause)) {
                if (resample != nullptr) {
                    error = "duplicate resample clause";
                    return false;
                }
                resample = &std::get<ResampleClause>(clause);
                return true;
            }
            if (std::holds_alternative<MeltClause>(clause)) {
                if (melt != nullptr) {
                    error = "duplicate melt clause";
                    return false;
                }
                melt = &std::get<MeltClause>(clause);
                return true;
            }
            if (std::holds_alternative<DcastClause>(clause)) {
                if (dcast != nullptr) {
                    error = "duplicate dcast clause";
                    return false;
                }
                dcast = &std::get<DcastClause>(clause);
                return true;
            }
            if (std::holds_alternative<CovClause>(clause)) {
                if (cov != nullptr) {
                    error = "duplicate cov clause";
                    return false;
                }
                cov = &std::get<CovClause>(clause);
                return true;
            }
            if (std::holds_alternative<CorrClause>(clause)) {
                if (corr != nullptr) {
                    error = "duplicate corr clause";
                    return false;
                }
                corr = &std::get<CorrClause>(clause);
                return true;
            }
            if (std::holds_alternative<TransposeClause>(clause)) {
                if (transpose != nullptr) {
                    error = "duplicate transpose clause";
                    return false;
                }
                transpose = &std::get<TransposeClause>(clause);
                return true;
            }
            if (std::holds_alternative<ModelClause>(clause)) {
                if (model != nullptr) {
                    error = "duplicate model clause";
                    return false;
                }
                model = &std::get<ModelClause>(clause);
                return true;
            }
            if (std::holds_alternative<MapClause>(clause)) {
                if (map != nullptr) {
                    error = "duplicate map clause";
                    return false;
                }
                map = &std::get<MapClause>(clause);
                return true;
            }
            return true;
        }
    };

    auto lower_select_projection(const std::vector<Field>& clause_fields,
                                 const std::vector<TupleField>& tuple_fields, ir::NodePtr base)
        -> std::expected<ir::NodePtr, LowerError> {
        std::vector<ir::FieldSpec> fields;
        std::vector<ir::ColumnRef> columns;
        fields.reserve(clause_fields.size());
        columns.reserve(clause_fields.size());

        for (const auto& field : clause_fields) {
            if (field.expr == nullptr) {
                columns.push_back(ir::ColumnRef{.name = field.name});
                continue;
            }
            auto expr = lower_expr_to_ir(*field.expr);
            if (!expr.has_value()) {
                return std::unexpected(expr.error());
            }
            fields.push_back(ir::FieldSpec{
                .alias = field.name,
                .expr = std::move(expr.value()),
            });
            columns.push_back(ir::ColumnRef{.name = field.name});
        }

        std::vector<ir::TupleFieldSpec> tuple_specs;
        for (const auto& tf : tuple_fields) {
            auto src = lower_expr(*tf.expr);
            if (!src.has_value()) {
                return std::unexpected(src.error());
            }
            for (const auto& name : tf.names) {
                columns.push_back(ir::ColumnRef{.name = name});
            }
            tuple_specs.push_back(
                ir::TupleFieldSpec{.aliases = tf.names, .source = std::move(src.value())});
        }

        if (fields.empty() && tuple_specs.empty()) {
            auto project = builder_.project(std::move(columns));
            project->add_child(std::move(base));
            return project;
        }

        mark_copied_columns(fields, columns);
        auto update = builder_.update(std::move(fields), std::move(tuple_specs));
        update->add_child(std::move(base));

        auto project = builder_.project(std::move(columns));
        project->add_child(std::move(update));
        return project;
    }

    /// Record on the projection which outputs are a plain copy, `u = t`, so
    /// the time index `t` can become `u` (SPEC 5.3). Not when the select also
    /// writes `t`, which leaves two different columns of that name, and not
    /// when it copies `t` twice, which leaves no single successor.
    static void mark_copied_columns(const std::vector<ir::FieldSpec>& fields,
                                    std::vector<ir::ColumnRef>& columns) {
        const auto source_of = [](const ir::FieldSpec& field) -> const ir::ColumnRef* {
            const auto* ref = ir::as_column_ref(field.expr);
            return ref != nullptr && !ref->lexical ? ref : nullptr;
        };
        for (const auto& field : fields) {
            const auto* source = source_of(field);
            if (source == nullptr ||
                std::ranges::find(columns, source->name, &ir::ColumnRef::name) != columns.end() ||
                std::ranges::count_if(fields, [&](const ir::FieldSpec& other) {
                    const auto* ref = source_of(other);
                    return ref != nullptr && ref->name == source->name;
                }) != 1) {
                continue;
            }
            std::ranges::find(columns, field.alias, &ir::ColumnRef::name)->copy_of = source->name;
        }
    }

    /// `window <rows> rows` over `update`: every rolling call without a window
    /// of its own gets one of `rows` rows, and the update is then as any other.
    /// It needs no time index.
    static auto window_over_rows(ir::UpdateNode& update, std::int64_t rows)
        -> std::optional<LowerError> {
        if (!update.tuple_fields().empty()) {
            return LowerError{.message = "window: a window update does not support tuple fields"};
        }
        for (auto& field : update.mutable_fields()) {
            if (auto error = window_calls_over_rows(field.expr, rows)) {
                return error;
            }
        }
        if (update.guard() != nullptr) {
            ir::Expr guard = *update.guard();
            if (auto error = window_calls_over_rows(guard, rows)) {
                return error;
            }
            update.set_guard(std::move(guard));
        }
        return std::nullopt;
    }

    static auto window_calls_over_rows(ir::Expr& expr, std::int64_t rows)
        -> std::optional<LowerError> {
        const auto over = [rows](ir::ExprPtr& operand) -> std::optional<LowerError> {
            return operand != nullptr ? window_calls_over_rows(*operand, rows) : std::nullopt;
        };
        return std::visit(
            [&]<typename T>(T& node) -> std::optional<LowerError> {
                if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                              std::is_same_v<T, ir::CompareExpr> ||
                              std::is_same_v<T, ir::LogicalExpr>) {
                    if (auto error = over(node.left)) {
                        return error;
                    }
                    return over(node.right);
                } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                    return over(node.operand);
                } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                    if (node.callee == "window_start" || node.callee == "window_end") {
                        return LowerError{.message = node.callee +
                                                     "() needs a window of time, as in "
                                                     "`window 5m`; one of rows has no bounds"};
                    }
                    for (auto& arg : node.args) {
                        if (auto error = over(arg)) {
                            return error;
                        }
                    }
                    for (auto& arg : node.named_args) {
                        if (auto error = over(arg.value)) {
                            return error;
                        }
                    }
                    if (ir::is_rolling_func(node.callee) &&
                        std::ranges::none_of(node.named_args, [](const ir::NamedArg& arg) {
                            return arg.name == "__window_n" || arg.name == "__window_ns";
                        })) {
                        node.named_args.push_back(ir::NamedArg{
                            .name = "__window_n",
                            .value =
                                ir::make_expr_ptr(ir::Expr{.node = ir::Literal{.value = rows}})});
                    }
                }
                return std::nullopt;
            },
            expr.node);
    }

    /// What `window` + `select` keeps of the windowed update: the time index,
    /// the group keys and the listed fields.
    static auto window_select_columns(const ByClause* by, const std::vector<Field>& fields)
        -> std::vector<ir::ColumnRef> {
        // The empty name is the projection's marker for the time index, which
        // only the runtime can name.
        std::vector<ir::ColumnRef> columns{ir::ColumnRef{.name = ""}};
        const auto keep = [&](const std::vector<Field>& named) {
            for (const auto& field : named) {
                if (std::ranges::find(columns, field.name, &ir::ColumnRef::name) == columns.end()) {
                    columns.push_back(ir::ColumnRef{.name = field.name});
                }
            }
        };
        if (by != nullptr) {
            keep(by->keys);
        }
        keep(fields);
        return columns;
    }

    auto lower_update(const ByClause* by, const std::vector<Field>& clause_fields,
                      const std::vector<TupleField>& tuple_fields, const ExprPtr& merge_expr)
        -> std::expected<std::unique_ptr<ir::UpdateNode>, LowerError> {
        std::vector<ir::ColumnRef> group_by;
        if (by != nullptr) {
            auto keys = lower_group_by_bare_only(*by, "update");
            if (!keys.has_value()) {
                return std::unexpected(keys.error());
            }
            group_by = std::move(keys.value());
        }
        // `update = expr`: merge all columns of the result table, with the
        // clauses the update has (its keys, as the tuple form keeps them).
        if (merge_expr) {
            auto src = lower_expr(*merge_expr);
            if (!src.has_value()) {
                return std::unexpected(src.error());
            }
            std::vector<ir::TupleFieldSpec> tuple_specs;
            tuple_specs.push_back(
                ir::TupleFieldSpec{.aliases = {}, .source = std::move(src.value())});
            return builder_.update({}, std::move(tuple_specs), std::move(group_by));
        }
        std::vector<ir::FieldSpec> fields;
        for (const auto& field : clause_fields) {
            if (field.expr == nullptr) {
                return std::unexpected(LowerError{.message = "update field requires expression"});
            }
            auto expr = lower_expr_to_ir(*field.expr);
            if (!expr.has_value()) {
                return std::unexpected(expr.error());
            }
            fields.push_back(ir::FieldSpec{
                .alias = field.name,
                .expr = std::move(expr.value()),
            });
        }
        std::vector<ir::TupleFieldSpec> tuple_specs;
        for (const auto& tf : tuple_fields) {
            auto src = lower_expr(*tf.expr);
            if (!src.has_value()) {
                return std::unexpected(src.error());
            }
            tuple_specs.push_back(
                ir::TupleFieldSpec{.aliases = tf.names, .source = std::move(src.value())});
        }
        return builder_.update(std::move(fields), std::move(tuple_specs), std::move(group_by));
    }

    auto lower_model(const ModelClause& clause)
        -> std::expected<std::tuple<ir::ModelFormula, std::string, std::vector<ir::ModelParamSpec>>,
                         LowerError> {
        // Convert AST formula → IR formula.
        ir::ModelFormula formula;
        formula.response = clause.formula.response;
        formula.has_intercept = clause.formula.has_intercept;
        for (const auto& term : clause.formula.terms) {
            formula.terms.push_back(ir::ModelTerm{.columns = term.columns, .is_dot = term.is_dot});
        }

        // Extract method name; default to OLS when omitted.
        std::string method = "ols";
        std::vector<ir::ModelParamSpec> params;
        for (const auto& p : clause.params) {
            if (p.name == "method") {
                const auto* ident = std::get_if<IdentifierExpr>(&p.value->node);
                if (ident == nullptr) {
                    return std::unexpected(
                        LowerError{.message = "model: method must be an identifier (e.g. ols)"});
                }
                method = ident->name;
            } else {
                auto expr = lower_expr_to_ir(*p.value);
                if (!expr.has_value()) {
                    return std::unexpected(expr.error());
                }
                params.push_back(
                    ir::ModelParamSpec{.name = p.name, .value = std::move(expr.value())});
            }
        }
        return std::make_tuple(std::move(formula), std::move(method), std::move(params));
    }

    /// `by` in front of a model: a key is one value in its group, which leaves
    /// nothing to fit on, and stands beside the columns the model gives.
    static auto check_model_keys(const ir::ModelFormula& formula,
                                 const std::vector<ir::ColumnRef>& keys)
        -> std::optional<LowerError> {
        for (const auto& key : keys) {
            if (key.name == formula.response ||
                std::ranges::any_of(formula.terms, [&](const ir::ModelTerm& term) {
                    return std::ranges::contains(term.columns, key.name);
                })) {
                return LowerError{.message = "model: '" + key.name +
                                             "' is a key of `by`, the same in every row of its "
                                             "group, so it cannot be in the formula"};
            }
            if (ir::is_model_output_column(key.name)) {
                return LowerError{.message = "model: the result has a column '" + key.name +
                                             "' of its own; rename the key of `by` first"};
            }
        }
        return std::nullopt;
    }

    static auto lower_rename(const RenameClause& clause)
        -> std::expected<std::vector<ir::RenameSpec>, LowerError> {
        std::vector<ir::RenameSpec> renames;
        renames.reserve(clause.fields.size());
        for (const auto& field : clause.fields) {
            if (field.expr == nullptr) {
                return std::unexpected(
                    LowerError{.message = "rename field requires a right-hand side column name"});
            }
            const auto* ident = std::get_if<IdentifierExpr>(&field.expr->node);
            if (ident == nullptr) {
                return std::unexpected(
                    LowerError{.message = "rename: right-hand side must be a plain column name"});
            }
            renames.push_back(ir::RenameSpec{.new_name = field.name, .old_name = ident->name});
        }
        if (auto valid = ir::ColumnNameMap(renames).validate(); !valid.has_value()) {
            return std::unexpected(LowerError{.message = valid.error()});
        }
        return renames;
    }

    auto lower_order(const OrderClause& clause, ir::NodePtr input) -> ir::NodePtr {
        std::vector<ir::OrderKey> keys;
        keys.reserve(clause.keys.size());
        for (const auto& key : clause.keys) {
            keys.push_back(ir::OrderKey{
                .name = key.name, .ascending = key.ascending, .nulls_first = key.nulls_first});
        }
        auto node = clause.is_index ? builder_.index(std::move(keys), clause.time_key)
                                    : builder_.order(std::move(keys));
        node->add_child(std::move(input));
        return node;
    }

    /// Shape recognised by the UDF inliner: zero or more `let` bindings
    /// followed by a single trailing expression. Returned when the body
    /// matches; nullopt for anything else (multi-statement, tuple destructure,
    /// expression-then-let, etc.). Lets are inlined by folding into the
    /// substitution scope so the trailing expression sees `let`-bound names.
    struct InlinableBodyShape {
        std::vector<const LetStmt*> lets;
        const Expr* final_expr{};
    };
    static auto inlinable_body_shape(const FunctionDecl& fn) -> std::optional<InlinableBodyShape> {
        if (fn.body.empty()) {
            return std::nullopt;
        }
        const auto* tail = std::get_if<ExprStmt>(&fn.body.back());
        if (tail == nullptr || tail->expr == nullptr) {
            return std::nullopt;
        }
        InlinableBodyShape out;
        out.lets.reserve(fn.body.size() - 1);
        for (std::size_t i = 0; i + 1 < fn.body.size(); ++i) {
            const auto* lp = std::get_if<LetStmt>(&fn.body[i]);
            if (lp == nullptr || lp->value == nullptr) {
                return std::nullopt;
            }
            out.lets.push_back(lp);
        }
        out.final_expr = tail->expr.get();
        return out;
    }

    /// Inline an aggregate UDF call at the AST level: returns a clone of the
    /// function body with each parameter IdentifierExpr substituted by the
    /// matching argument expression. The caller re-lowers the result inside
    /// `lower_agg_expr`, so the body's built-in aggregate calls reduce to
    /// regular `AggSpec`s through the same machinery as inline aggregates.
    /// Parameter binding mirrors `inline_scalar_udf` (positional, then named,
    /// then defaults). The recursion guard is managed by the caller so this
    /// helper has no side effects on `inlining_active_`.
    auto inline_agg_udf_body(const CallExpr& call) -> std::expected<ExprPtr, LowerError> {
        const auto it = functions_.find(call.callee);
        const FunctionDecl& fn = *it->second;
        auto body_shape = inlinable_body_shape(fn);
        if (!body_shape.has_value()) {
            return std::unexpected(
                LowerError{.message = "aggregate function '" + fn.name +
                                      "' cannot be inlined: only single-expression or "
                                      "let-prefixed bodies are inlined"});
        }
        if (call.args.size() > fn.params.size()) {
            return std::unexpected(LowerError{.message = fn.name + ": too many arguments"});
        }
        std::vector<const Expr*> bound(fn.params.size(), nullptr);
        for (std::size_t i = 0; i < call.args.size(); ++i) {
            bound[i] = call.args[i].get();
        }
        for (const auto& narg : call.named_args) {
            const auto param = std::ranges::find_if(
                fn.params, [&](const Param& p) { return p.name == narg.name; });
            if (param == fn.params.end()) {
                return std::unexpected(LowerError{
                    .message = fn.name + ": unknown named argument '" + narg.name + "'"});
            }
            const auto pos = static_cast<std::size_t>(std::distance(fn.params.begin(), param));
            if (bound[pos] != nullptr) {
                return std::unexpected(LowerError{
                    .message = fn.name + ": duplicate argument for '" + narg.name + "'"});
            }
            bound[pos] = narg.value.get();
        }
        robin_hood::unordered_map<std::string, const Expr*> subs;
        for (std::size_t i = 0; i < fn.params.size(); ++i) {
            const Expr* arg = bound[i] != nullptr ? bound[i] : fn.params[i].default_value.get();
            if (arg == nullptr) {
                return std::unexpected(LowerError{.message = fn.name + ": missing argument '" +
                                                             fn.params[i].name + "'"});
            }
            subs.emplace(fn.params[i].name, arg);
        }
        // Fold let bindings into the substitution map. Each let's rhs is
        // substituted through the current subs (params + earlier lets), and
        // the resulting cloned expression is owned in `let_storage` so the
        // raw pointer in `subs` stays valid through the final substitution.
        std::vector<ExprPtr> let_storage;
        let_storage.reserve(body_shape->lets.size());
        for (const auto* let : body_shape->lets) {
            auto rhs_sub = substitute_params(*let->value, subs);
            let_storage.push_back(std::move(rhs_sub));
            subs.insert_or_assign(let->name, let_storage.back().get());
        }
        return substitute_params(*body_shape->final_expr, subs);
    }

    /// Inline a call to a scalar user function into a clause expression: bind
    /// its parameters to the (lowered) argument expressions and lower its body
    /// with those substitutions in scope. Only single-expression bodies inline;
    /// recursion is rejected.
    auto inline_scalar_udf(const FunctionDecl& fn, const CallExpr& call)
        -> std::expected<ir::Expr, LowerError> {
        if (fn.return_type.kind != Type::Kind::Scalar) {
            return std::unexpected(LowerError{
                .message = "function '" + fn.name +
                           "' does not return a scalar and cannot be used in this expression"});
        }
        // Accept bodies of the shape: zero or more `let` bindings followed by a
        // single trailing expression. Other shapes (multiple expressions, tuple
        // destructuring, control flow) are not yet inlinable.
        auto body_shape = inlinable_body_shape(fn);
        if (!body_shape.has_value()) {
            return std::unexpected(LowerError{
                .message = "scalar function '" + fn.name +
                           "' cannot be used in a clause expression: only single-expression "
                           "or let-prefixed bodies are inlined"});
        }
        if (call.args.size() > fn.params.size()) {
            return std::unexpected(LowerError{.message = fn.name + ": too many arguments"});
        }
        // Bind arguments: positional, then named, then defaults.
        std::vector<const Expr*> bound(fn.params.size(), nullptr);
        for (std::size_t i = 0; i < call.args.size(); ++i) {
            bound[i] = call.args[i].get();
        }
        for (const auto& narg : call.named_args) {
            const auto param = std::ranges::find_if(
                fn.params, [&](const Param& p) { return p.name == narg.name; });
            if (param == fn.params.end()) {
                return std::unexpected(LowerError{
                    .message = fn.name + ": unknown named argument '" + narg.name + "'"});
            }
            const auto pos = static_cast<std::size_t>(std::distance(fn.params.begin(), param));
            if (bound[pos] != nullptr) {
                return std::unexpected(LowerError{
                    .message = fn.name + ": duplicate argument for '" + narg.name + "'"});
            }
            bound[pos] = narg.value.get();
        }
        robin_hood::unordered_map<std::string, ir::Expr> scope;
        for (std::size_t i = 0; i < fn.params.size(); ++i) {
            const Expr* arg = bound[i] != nullptr ? bound[i] : fn.params[i].default_value.get();
            if (arg == nullptr) {
                return std::unexpected(LowerError{.message = fn.name + ": missing argument '" +
                                                             fn.params[i].name + "'"});
            }
            auto lowered = lower_expr_to_ir(*arg);  // lowered in the current scope
            if (!lowered.has_value()) {
                return std::unexpected(lowered.error());
            }
            scope.insert_or_assign(fn.params[i].name, std::move(lowered.value()));
        }
        if (!inlining_active_.insert(fn.name).second) {
            return std::unexpected(LowerError{.message = "recursive scalar function '" + fn.name +
                                                         "' cannot be inlined in a clause "
                                                         "expression"});
        }
        inline_scopes_.push_back(std::move(scope));
        // Fold any `let x = rhs;` bindings into the inline scope before
        // lowering the trailing expression. Each `rhs` is lowered against the
        // scope built up so far, so later lets and the body see the bindings.
        for (const auto* let : body_shape->lets) {
            auto lowered_rhs = lower_expr_to_ir(*let->value);
            if (!lowered_rhs.has_value()) {
                inline_scopes_.pop_back();
                inlining_active_.erase(fn.name);
                return std::unexpected(lowered_rhs.error());
            }
            inline_scopes_.back().insert_or_assign(let->name, std::move(lowered_rhs.value()));
        }
        auto result = lower_expr_to_ir(*body_shape->final_expr);
        inline_scopes_.pop_back();
        inlining_active_.erase(fn.name);
        return result;
    }

    /// Whether `expr` is a bare name (or `^name`) for a scalar of an enclosing
    /// inlined call: one of its scalar parameters or `let`s.
    [[nodiscard]] auto names_inline_scalar(const Expr& expr) const -> bool {
        const Expr* cur = &expr;
        while (const auto* group = std::get_if<GroupExpr>(&cur->node)) {
            cur = group->expr.get();
        }
        const auto* ident = std::get_if<IdentifierExpr>(&cur->node);
        if (ident == nullptr) {
            return false;
        }
        return std::ranges::any_of(inline_scopes_,
                                   [&](const auto& scope) { return scope.contains(ident->name); });
    }

    /// Inline a call to a table-returning user function in table position: lower
    /// each argument in the caller's scope, then install table-typed params as
    /// IR bindings (as if `let`-bound) and scalar params into a fresh inline
    /// scope, and lower the body's trailing expression. Body `let` bindings are
    /// folded in the same way. Only `let`-prefixed single-expression bodies
    /// inline; direct recursion is rejected.
    auto inline_table_udf(const FunctionDecl& fn, const CallExpr& call) -> LowerResult {
        if (fn.return_type.kind != Type::Kind::DataFrame &&
            fn.return_type.kind != Type::Kind::TimeFrame) {
            return std::unexpected(
                LowerError{.message = "function '" + fn.name + "' does not return a DataFrame"});
        }
        if (bindings_ == nullptr) {
            return std::unexpected(
                LowerError{.message = "table function '" + fn.name + "' cannot be inlined here"});
        }
        auto body_shape = inlinable_body_shape(fn);
        if (!body_shape.has_value()) {
            return std::unexpected(LowerError{
                .message = "table function '" + fn.name +
                           "' cannot be inlined: only single-expression or let-prefixed bodies "
                           "are inlined"});
        }
        if (call.args.size() > fn.params.size()) {
            return std::unexpected(LowerError{.message = fn.name + ": too many arguments"});
        }
        std::vector<const Expr*> bound(fn.params.size(), nullptr);
        for (std::size_t i = 0; i < call.args.size(); ++i) {
            bound[i] = call.args[i].get();
        }
        for (const auto& narg : call.named_args) {
            const auto param = std::ranges::find_if(
                fn.params, [&](const Param& p) { return p.name == narg.name; });
            if (param == fn.params.end()) {
                return std::unexpected(LowerError{
                    .message = fn.name + ": unknown named argument '" + narg.name + "'"});
            }
            const auto pos = static_cast<std::size_t>(std::distance(fn.params.begin(), param));
            if (bound[pos] != nullptr) {
                return std::unexpected(LowerError{
                    .message = fn.name + ": duplicate argument for '" + narg.name + "'"});
            }
            bound[pos] = narg.value.get();
        }
        if (!inlining_active_.insert(fn.name).second) {
            return std::unexpected(LowerError{.message = "recursive table function '" + fn.name +
                                                         "' cannot be inlined"});
        }

        // The tables of this call that must be evaluated once, when there is no
        // script to bind them in.
        std::vector<DrawnTable> drawn;
        std::vector<std::string> installed_bindings;
        robin_hood::unordered_map<std::string, ir::NodePtr> shadowed;
        const auto shadow = [&](const std::string& name, ir::NodePtr node) {
            if (const auto it = bindings_->find(name);
                it != bindings_->end() && !shadowed.contains(name)) {
                shadowed.emplace(name, std::move(it->second));
            }
            (*bindings_)[name] = std::move(node);
            installed_bindings.push_back(name);
        };
        const auto cleanup = [&] {
            for (const auto& name : installed_bindings) {
                bindings_->erase(name);
            }
            for (auto& [name, node] : shadowed) {
                (*bindings_)[name] = std::move(node);
            }
            inline_scopes_.pop_back();
            inlining_active_.erase(fn.name);
        };

        inline_scopes_.emplace_back();
        for (std::size_t i = 0; i < fn.params.size(); ++i) {
            const auto& param = fn.params[i];
            const Expr* arg = bound[i] != nullptr ? bound[i] : param.default_value.get();
            if (arg == nullptr) {
                cleanup();
                return std::unexpected(
                    LowerError{.message = fn.name + ": missing argument '" + param.name + "'"});
            }
            if (param.type.kind == Type::Kind::DataFrame ||
                param.type.kind == Type::Kind::TimeFrame) {
                auto lowered = lower_expr(*arg);
                if (lowered.has_value()) {
                    lowered = checked_parameter(std::move(lowered.value()), param.type);
                }
                if (!lowered.has_value()) {
                    cleanup();
                    if (lowered.error().message.starts_with("schema ascription: ")) {
                        return std::unexpected(LowerError{
                            .message = fn.name + ": parameter '" + param.name + "': " +
                                       lowered.error().message.substr(
                                           std::string_view("schema ascription: ").size())});
                    }
                    return lowered;
                }
                if (runs_once(*arg)) {
                    lowered = bind_once_in_call(std::move(lowered.value()), drawn);
                }
                shadow(param.name, std::move(lowered.value()));
            } else {
                auto lowered = lower_expr_to_ir(*arg);
                if (!lowered.has_value()) {
                    cleanup();
                    return std::unexpected(lowered.error());
                }
                inline_scopes_.back().insert_or_assign(param.name, std::move(lowered.value()));
            }
        }
        for (const auto* let : body_shape->lets) {
            // `let n = scalar(<table>, col)` is evaluated by running the table
            // when the binding is made; a plan has no step for that, so the
            // call cannot be inlined. The REPL runs such a call statement by
            // statement instead (`table_function_needs_statements`).
            if (reads_table_scalars(*let->value)) {
                cleanup();
                return std::unexpected(LowerError{
                    .message = "table function '" + fn.name + "' cannot be inlined: `let " +
                               let->name + "` reads a value out of a table with scalar(...)"});
            }
            // A bare name is a scalar when it names one of this call's scalar
            // parameters or lets; `lower_expr` would take any name for a table.
            if (names_inline_scalar(*let->value)) {
                auto scalar = lower_expr_to_ir(*let->value);
                if (!scalar.has_value()) {
                    cleanup();
                    return std::unexpected(scalar.error());
                }
                inline_scopes_.back().insert_or_assign(let->name, std::move(scalar.value()));
                continue;
            }
            if (auto tbl = lower_expr(*let->value); tbl.has_value()) {
                if (let->type.has_value()) {
                    tbl = declared_table_type(std::move(tbl.value()), *let->type);
                    if (!tbl.has_value()) {
                        cleanup();
                        return tbl;
                    }
                }
                if (runs_once(*let->value)) {
                    tbl = bind_once_in_call(std::move(tbl.value()), drawn);
                }
                shadow(let->name, std::move(tbl.value()));
            } else {
                auto scalar = lower_expr_to_ir(*let->value);
                if (!scalar.has_value()) {
                    cleanup();
                    return std::unexpected(scalar.error());
                }
                inline_scopes_.back().insert_or_assign(let->name, std::move(scalar.value()));
            }
        }
        auto result = lower_expr(*body_shape->final_expr);
        cleanup();
        if (!result.has_value()) {
            return result;
        }
        for (auto& table : drawn | std::views::reverse) {
            std::size_t readers = count_scans_of(*result.value(), table.name);
            for (const auto& other : drawn) {
                readers += other.plan == nullptr ? 0 : count_scans_of(*other.plan, table.name);
            }
            if (readers > 1) {
                drawn_twice_ = fn.name +
                               ": reads a table more than once that cannot be evaluated twice "
                               "(it draws random values or calls an extern); bind the call's "
                               "result, or its argument, with `let` first";
            }
            std::uint64_t next = 0;
            bool failed = false;
            const auto splice_into = [&](ir::NodePtr& plan) {
                if (plan != nullptr && readers != 0) {
                    plan = splice_shared_plan(std::move(plan), table.name, table.plan, readers,
                                              next, failed, &builder_);
                }
            };
            for (auto& other : drawn) {
                if (&other != &table) {
                    splice_into(other.plan);
                }
            }
            splice_into(result.value());
            table.plan = nullptr;
        }
        return declared_table_type(std::move(result.value()), fn.return_type);
    }

    /// A table inside a call being inlined, scanned as `name` by its readers.
    struct DrawnTable {
        std::string name;
        ir::NodePtr plan;
    };

    /// `bind_once` for a table a call takes or binds. An expression lowered on
    /// its own has no statement to bind it at: the table waits in `drawn`.
    auto bind_once_in_call(ir::NodePtr plan, std::vector<DrawnTable>& drawn) -> ir::NodePtr {
        if (share_repeated_bindings_) {
            return bind_once({}, std::move(plan), /*movable=*/true);
        }
        const std::string name = "__ibex_drawn_" + std::to_string(synthetic_counter_++);
        if (auto schema = ir::infer_schema(*plan, source_schemas()); schema.is_known()) {
            binding_schemas_.insert_or_assign(name, std::move(schema));
        }
        drawn.push_back(DrawnTable{.name = name, .plan = std::move(plan)});
        return builder_.scan(name);
    }

    /// One `inner_column == outer(outer_column)` capture.
    struct CapturedKey {
        std::string inner;
        std::string outer;
    };

    /// A lowered correlated subquery: an aggregate keyed by the captured
    /// columns, renamed so its keys carry the *outer* names, plus those names
    /// (which are the left-join keys).
    struct ScalarSubqueryPlan {
        ir::NodePtr plan;
        /// Outer-to-inner key pairs for the caller's left join. Carrying both
        /// names -- rather than renaming the inner key to the outer one -- is
        /// what lets two captures share one outer column (`a == outer(x) && b
        /// == outer(x)`): one name cannot be two columns, but one join key's
        /// `left` can be repeated across two keys.
        std::vector<ir::JoinKey> keys;
        /// The selected column's value over no rows, when it is not null: 0
        /// for a count, `d` for an aggregate with `default = d`. A key with
        /// no inner rows is a missing group of the caller's left join, which
        /// takes this value.
        std::optional<ir::Expr> empty_value;
        /// A column of the subquery that is non-null exactly for the keys
        /// that have inner rows, when `empty_value` cannot be told apart by
        /// the selected column itself: that column may be null for a key that
        /// does have rows (`Date(sum(w), default = null)`), and a coalesce
        /// would then replace that null with the empty-group value. Empty
        /// when the selected column is never null.
        std::string match;
    };

    struct ReusableScalarSubquery {
        const Expr* argument;
        std::string alias;
        std::optional<ir::Expr> empty_value;  // for a missing group
        std::string match;
    };

    /// Lower a `filter` predicate over `input`.
    ///
    /// A predicate with no `scalar(...)` subquery becomes a plain FilterNode.
    /// One with subqueries is decorrelated: each subquery is evaluated once, as
    /// an aggregate over its captured key, and left-joined to the outer rows.
    /// Identical repeatable subqueries in this filter share that result column.
    /// The subquery must never be run per outer row. An `exists(...)` conjunct
    /// is a semi (or, negated, anti) join instead; see `lower_exists`.
    ///
    ///     filter local && ps_supplycost == scalar(inner[filter ps_partkey == outer(p_partkey),
    ///     ...])
    ///
    ///     Filter(ps_supplycost == __ibex_scalar_0)
    ///       Join(Left, on p_partkey = ps_partkey)
    ///         Filter(local)(outer)
    ///         Aggregate(by ps_partkey: min(ps_supplycost) as __ibex_scalar_0)(inner)
    ///
    /// The aggregate groups the WHOLE inner relation here, though the join
    /// reads only the groups the outer keys into.
    /// `ir::restrict_aggregates_to_probed_keys` trims it, as a pass over the
    /// planned tree rather than a step here: it needs the scans
    /// `hoist_extern_sources` leaves behind to tell a file read from a plugin
    /// call, and the source statistics to cost the second evaluation of the
    /// outer that collecting the keys costs. Neither exists at lowering.
    ///
    /// The join reads each side's key under its own name and folds the pair
    /// into one output column. An earlier shape renamed the inner key to the
    /// outer name and joined on the one name, which could not express two
    /// captures sharing an outer column (`a == outer(x) && b == outer(x)`).
    ///
    /// The left join is what gives the subquery SQL's scalar semantics: an
    /// outer row whose key matches no inner group gets a null, and the
    /// comparison above then drops it.
    auto lower_filter(const Expr& predicate, ir::NodePtr input) -> LowerResult {
        std::vector<const Expr*> conjuncts;
        split_conjuncts(predicate, conjuncts);

        std::vector<const Expr*> local;
        std::vector<const Expr*> correlated;
        std::vector<const Expr*> semi;    // a whole `exists(...)` / `!exists(...)` conjunct
        std::vector<const Expr*> marked;  // `exists(...)` inside a larger expression
        local.reserve(conjuncts.size());
        for (const auto* conjunct : conjuncts) {
            if (contains_call(*conjunct, "exists")) {
                if (as_whole_exists(*conjunct).call != nullptr) {
                    semi.push_back(conjunct);
                    continue;
                }
                if (contains_call(*conjunct, "scalar")) {
                    return std::unexpected(LowerError{
                        .message = "exists(): an exists(...) inside a larger expression cannot "
                                   "share a filter term with a scalar(...) subquery; split them "
                                   "with `&&`"});
                }
                marked.push_back(conjunct);
            } else if (contains_call(*conjunct, "scalar")) {
                correlated.push_back(conjunct);
            } else {
                local.push_back(conjunct);
            }
        }

        if (semi.empty() && marked.empty() && correlated.empty()) {
            auto lowered = lower_expr_to_ir(predicate);
            if (!lowered.has_value()) {
                return std::unexpected(lowered.error());
            }
            auto filter = builder_.filter(std::move(lowered.value()));
            filter->add_child(std::move(input));
            return filter;
        }

        // A filter yields the rows it kept, not a wider table, so the generated
        // columns that scalar subqueries and exists marks join on have to be
        // projected back off — which means naming every column that stays.
        // Without a closed schema there is no such list, and rather than let a
        // filter silently widen its input in exactly the cases where the schema
        // is unclear, refuse. A whole `exists` conjunct is a semi join, which
        // adds no column, so it alone needs no schema.
        const bool widens = !marked.empty() || !correlated.empty();
        const ir::SchemaInfo outer_schema = ir::infer_schema(*input, source_schemas());
        if (widens && (!outer_schema.is_known() || outer_schema.is_open())) {
            if (!correlated.empty()) {
                return std::unexpected(LowerError{
                    .message = "scalar(): the enclosing query's columns are not statically known, "
                               "so a correlated subquery cannot be used here; ascribe a schema to "
                               "the source (`src as DataFrame<{...}>`)"});
            }
            return std::unexpected(LowerError{
                .message = "exists(): the enclosing query's columns are not statically known, so "
                           "exists(...) can only be a whole filter conjunct here; ascribe a schema "
                           "to the source (`src as DataFrame<{...}>`)"});
        }

        // The uncorrelated conjuncts go below the joins, directly on the outer
        // input: they shrink it before it is probed, and sitting on the outer
        // subtree is what lets `push_filters_into_joins` push them further down
        // into the outer query's own joins and scans.
        if (!local.empty()) {
            auto lowered = lower_conjunction(local);
            if (!lowered.has_value()) {
                return std::unexpected(lowered.error());
            }
            auto filter = builder_.filter(std::move(lowered.value()));
            filter->add_child(std::move(input));
            input = std::move(filter);
        }

        // Semi and anti joins only remove rows, so they go next.
        for (const auto* conjunct : semi) {
            auto joined = lower_exists(*conjunct, std::move(input));
            if (!joined.has_value()) {
                return joined;
            }
            input = std::move(joined.value());
        }
        if (!widens) {
            return input;
        }

        std::vector<ir::Expr> residual;
        std::vector<ReusableScalarSubquery> reusable;
        residual.reserve(marked.size() + correlated.size());
        for (const auto* conjunct : marked) {
            // Each `exists` in the term joins its mark onto `input` as the term
            // is lowered (see `mark_exists`).
            ir::NodePtr* const enclosing = std::exchange(exists_marks_, &input);
            auto rewritten = lower_expr_to_ir(*conjunct);
            exists_marks_ = enclosing;
            if (!rewritten.has_value()) {
                return std::unexpected(rewritten.error());
            }
            residual.push_back(std::move(rewritten.value()));
        }
        for (const auto* conjunct : correlated) {
            auto rewritten = decorrelate(*conjunct, input, reusable);
            if (!rewritten.has_value()) {
                return std::unexpected(rewritten.error());
            }
            residual.push_back(std::move(rewritten.value()));
        }

        auto filter = builder_.filter(fold_conjunction(std::move(residual)));
        filter->add_child(std::move(input));
        input = std::move(filter);

        std::vector<ir::ColumnRef> columns;
        columns.reserve(outer_schema.fields().size());
        for (const auto& field : outer_schema.fields()) {
            columns.push_back(ir::ColumnRef{.name = field.name});
        }
        auto project = builder_.project(std::move(columns));
        project->add_child(std::move(input));
        return project;
    }

    /// A conjunct that is exactly `exists(...)` or `!exists(...)`.
    struct WholeExists {
        const CallExpr* call = nullptr;
        bool negated = false;
    };

    static auto as_whole_exists(const Expr& conjunct) -> WholeExists {
        const Expr* term = &unwrap_group(conjunct);
        bool negated = false;
        if (const auto* unary = std::get_if<UnaryExpr>(&term->node);
            unary != nullptr && unary->op == UnaryOp::Not) {
            negated = true;
            term = &unwrap_group(*unary->expr);
        }
        return WholeExists{.call = as_call(*term, "exists"), .negated = negated};
    }

    /// An `exists(...)` subquery, validated and split: the inner table, the
    /// `inner == outer(...)` captures, and the terms over inner columns only.
    struct ExistsSubquery {
        const Expr* base = nullptr;
        std::vector<CapturedKey> captures;
        std::vector<const Expr*> inner_local;
    };

    auto parse_exists(const CallExpr& call, const ir::Node& outer_input) const
        -> std::expected<ExistsSubquery, LowerError> {
        if (call.args.size() != 1 || !call.named_args.empty()) {
            return std::unexpected(
                LowerError{.message = "exists(): expected exactly one table expression"});
        }
        const Expr& argument = unwrap_group(*call.args.front());
        if (contains_call(argument, "exists") || contains_call(argument, "scalar")) {
            return std::unexpected(
                LowerError{.message = "exists(): nested subqueries are not supported"});
        }
        const auto* block = std::get_if<BlockExpr>(&argument.node);
        const FilterClause* filter = nullptr;
        if (block != nullptr) {
            for (const auto& clause : block->clauses) {
                if (std::holds_alternative<SelectClause>(clause)) {
                    return std::unexpected(LowerError{
                        .message = "exists(): a subquery takes no select clause; it asks only "
                                   "whether a matching row exists"});
                }
                const auto* f = std::get_if<FilterClause>(&clause);
                if (f == nullptr) {
                    return std::unexpected(LowerError{
                        .message = "exists(): a subquery supports only a filter clause"});
                }
                if (filter != nullptr) {
                    return std::unexpected(
                        LowerError{.message = "exists(): duplicate filter clause"});
                }
                filter = f;
            }
        }
        if (filter == nullptr) {
            return std::unexpected(LowerError{
                .message = "exists(): expected a filtered table with an outer(...) capture, e.g. "
                           "exists(t[filter k == outer(j)])"});
        }
        if (contains_call(*block->base, "outer")) {
            return std::unexpected(LowerError{
                .message = "outer(): a capture may appear only in the subquery's filter clause"});
        }

        ExistsSubquery subquery{.base = block->base.get(), .captures = {}, .inner_local = {}};
        std::vector<const Expr*> conjuncts;
        split_conjuncts(*filter->predicate, conjuncts);
        subquery.inner_local.reserve(conjuncts.size());
        for (const auto* inner : conjuncts) {
            if (!contains_call(*inner, "outer")) {
                subquery.inner_local.push_back(inner);
                continue;
            }
            // Only an equality can become a hash-join key. Anything else
            // (`k != outer(j)`, `k > outer(j)`) has to be evaluated against
            // each pair of rows, which neither lowering can do.
            const auto* binary = std::get_if<BinaryExpr>(&unwrap_group(*inner).node);
            if (binary == nullptr || binary->op != BinaryOp::Eq) {
                return std::unexpected(LowerError{
                    .message = "exists(): every outer(...) capture must be an equality, e.g. "
                               "`k == outer(j)`; other correlated comparisons are not supported "
                               "yet"});
            }
            auto capture = parse_capture(unwrap_group(*inner));
            if (!capture.has_value()) {
                return std::unexpected(capture.error());
            }
            const bool repeat =
                std::ranges::any_of(subquery.captures, [&](const CapturedKey& seen) {
                    return seen.inner == capture->inner && seen.outer == capture->outer;
                });
            if (!repeat) {
                subquery.captures.push_back(std::move(capture.value()));
            }
        }
        if (subquery.captures.empty()) {
            return std::unexpected(
                LowerError{.message = "exists(): the subquery captures nothing with outer(...); an "
                                      "uncorrelated exists is not supported"});
        }
        const ir::SchemaInfo outer_schema = ir::infer_schema(outer_input, source_schemas());
        if (outer_schema.is_known() && !outer_schema.is_open()) {
            for (const auto& capture : subquery.captures) {
                if (outer_schema.find(capture.outer) == nullptr) {
                    return std::unexpected(
                        LowerError{.message = "outer(" + capture.outer +
                                              "): no such column in the enclosing query"});
                }
            }
        }
        return subquery;
    }

    /// Lower one whole `exists(...)` / `!exists(...)` filter conjunct over
    /// `input`.
    ///
    ///     filter exists(inner[filter inner_local && k == outer(j)])
    ///
    ///     Join(Semi, on j = k)
    ///       outer
    ///       Filter(inner_local)(inner)
    ///
    /// `!exists` is the same with an Anti join. Unlike `scalar(...)` there is
    /// no generated column and no aggregate: a semi join keeps each outer row
    /// at most once however many inner rows match, and adds nothing to its
    /// schema, so the outer schema need not be known either.
    ///
    /// `exists` is never null. An outer row whose key is null matches nothing
    /// (`k == null` is never true), so `exists` is false for it and `!exists`
    /// true — SQL's `exists`, and exactly what the joins do with null keys.
    auto lower_exists(const Expr& conjunct, ir::NodePtr input) -> LowerResult {
        const WholeExists whole = as_whole_exists(conjunct);
        auto subquery = parse_exists(*whole.call, *input);
        if (!subquery.has_value()) {
            return std::unexpected(subquery.error());
        }

        // The inner side is the subquery with its captures stripped: its own
        // terms filter it before the join ever probes it.
        LowerResult inner_plan;
        if (subquery->inner_local.empty()) {
            inner_plan = lower_expr(*subquery->base);
        } else {
            BlockExpr stripped;
            stripped.base = clone_expr(*subquery->base);
            stripped.clauses.emplace_back(
                FilterClause{.predicate = clone_conjunction(subquery->inner_local)});
            Expr stripped_expr;
            stripped_expr.node = std::move(stripped);
            inner_plan = lower_expr(stripped_expr);
        }
        if (!inner_plan.has_value()) {
            return inner_plan;
        }

        std::vector<ir::JoinKey> keys;
        keys.reserve(subquery->captures.size());
        for (const auto& capture : subquery->captures) {
            keys.emplace_back(capture.outer, capture.inner);
        }
        auto join =
            builder_.join(whole.negated ? ir::JoinKind::Anti : ir::JoinKind::Semi, std::move(keys));
        join->add_child(std::move(input));
        join->add_child(std::move(inner_plan.value()));
        return join;
    }

    /// Join a mark for `exists(...)` onto `input` and return the Bool that
    /// stands for it: an `exists` inside a larger expression (`a || exists(...)`)
    /// needs a value per outer row, which a semi join, being a row filter,
    /// cannot give.
    ///
    ///     filter a || exists(inner[filter inner_local && k == outer(j)])
    ///
    ///     Filter(a || __ibex_exists_0 is not null)
    ///       Join(Left, on j = k)
    ///         outer
    ///         Aggregate(by k: count() as __ibex_exists_0)(Filter(inner_local)(inner))
    ///
    /// The aggregate has one row per inner key, so the left join never
    /// multiplies the outer rows, and an outer row with no match gets a null
    /// mark. `is not null` turns that into false, so `exists` is never null
    /// here either. `lower_filter` projects the mark back off.
    auto mark_exists(const CallExpr& call, ir::NodePtr& input)
        -> std::expected<ir::Expr, LowerError> {
        // Nothing inside the subquery may mark onto the enclosing query.
        ir::NodePtr* const enclosing = std::exchange(exists_marks_, nullptr);
        auto marked = [&] -> std::expected<ir::Expr, LowerError> {
            auto subquery = parse_exists(call, *input);
            if (!subquery.has_value()) {
                return std::unexpected(subquery.error());
            }
            const std::string alias = next_scalar_alias(*input, "__ibex_exists_");

            BlockExpr grouped;
            grouped.base = clone_expr(*subquery->base);
            if (!subquery->inner_local.empty()) {
                grouped.clauses.emplace_back(
                    FilterClause{.predicate = clone_conjunction(subquery->inner_local)});
            }
            ByClause by;
            by.is_braced = true;
            by.keys.reserve(subquery->captures.size());
            for (const auto& capture : subquery->captures) {
                // `a == outer(x) && a == outer(y)` is one group key compared
                // against two outer ones, as for `scalar(...)`.
                const bool grouped_already = std::ranges::any_of(
                    by.keys, [&](const Field& key) { return key.name == capture.inner; });
                if (!grouped_already) {
                    by.keys.push_back(Field{.name = capture.inner, .expr = nullptr});
                }
            }
            grouped.clauses.emplace_back(std::move(by));
            CallExpr count{.callee = "count", .args = {}, .named_args = {}};
            Expr count_expr;
            count_expr.node = std::move(count);
            SelectClause projection;
            projection.fields.push_back(
                Field{.name = alias, .expr = std::make_unique<Expr>(std::move(count_expr))});
            grouped.clauses.emplace_back(std::move(projection));

            Expr grouped_expr;
            grouped_expr.node = std::move(grouped);
            auto plan = lower_expr(grouped_expr);
            if (!plan.has_value()) {
                return std::unexpected(plan.error());
            }

            // Folded keys, as for `scalar(...)`: sound for a Left join (see
            // `lower_scalar_subquery`), and the only kind built here.
            std::vector<ir::JoinKey> keys;
            keys.reserve(subquery->captures.size());
            for (const auto& capture : subquery->captures) {
                keys.emplace_back(capture.outer, capture.inner, /*fold=*/true);
            }
            auto join = builder_.join(ir::JoinKind::Left, std::move(keys));
            join->add_child(std::move(input));
            join->add_child(std::move(plan.value()));
            input = std::move(join);

            return ir::Expr{.node = ir::IsNullExpr{.operand = ir::make_expr_ptr(ir::Expr{
                                                       .node = ir::ColumnRef{.name = alias}}),
                                                   .negated = true}};
        }();
        exists_marks_ = enclosing;
        return marked;
    }

    /// Join the subquery in `conjunct` onto `input` and return the comparison
    /// rewritten against the generated scalar column.
    auto decorrelate(const Expr& conjunct, ir::NodePtr& input,
                     std::vector<ReusableScalarSubquery>& reusable)
        -> std::expected<ir::Expr, LowerError> {
        const auto* comparison = std::get_if<BinaryExpr>(&conjunct.node);
        if (comparison == nullptr || !is_compare_op(comparison->op)) {
            return std::unexpected(LowerError{
                .message = "scalar(): a correlated subquery is only supported as one side of a "
                           "comparison in a filter"});
        }
        const Expr& left = unwrap_group(*comparison->left);
        const Expr& right = unwrap_group(*comparison->right);
        const CallExpr* subquery = as_scalar_subquery(left);
        const bool on_left = subquery != nullptr;
        if (subquery == nullptr) {
            subquery = as_scalar_subquery(right);
        }
        if (subquery == nullptr) {
            return std::unexpected(LowerError{
                .message = "scalar(): a correlated subquery must be one whole side of the "
                           "comparison, not part of a larger expression"});
        }
        if (!subquery->named_args.empty()) {
            // Per outer row the subquery is an ungrouped aggregate: one row,
            // always, so there is no "no row" for a `default` to cover.
            return std::unexpected(LowerError{
                .message = "scalar(): a filter subquery always has one row (its aggregate's), so "
                           "it takes no named argument; give the aggregate the default, e.g. "
                           "`select { m = max(w, default = 0) }`"});
        }
        const Expr& value = on_left ? right : left;
        if (contains_call(value, "scalar")) {
            return std::unexpected(LowerError{
                .message = "scalar(): only one correlated subquery per comparison is supported"});
        }
        if (contains_call(value, "outer")) {
            return std::unexpected(LowerError{
                .message = "outer(): a capture is only valid inside a scalar(...) or exists(...) "
                           "subquery"});
        }

        std::string alias;
        std::string match;
        std::optional<ir::Expr> empty_value;
        const auto found = std::ranges::find_if(reusable, [&](const ReusableScalarSubquery& prior) {
            return same_subquery_expr(prior.argument, subquery->args.front().get());
        });
        if (found != reusable.end()) {
            alias = found->alias;
            empty_value = found->empty_value;
            match = found->match;
        } else {
            alias = next_scalar_alias(*input);
            auto subplan = lower_scalar_subquery(*subquery, *input, alias);
            if (!subplan.has_value()) {
                return std::unexpected(subplan.error());
            }
            const bool correlated = !subplan->keys.empty();
            if (correlated) {
                empty_value = std::move(subplan->empty_value);
                match = std::move(subplan->match);
            }
            // Reuse only repeatable plans. In particular, identical calls to a
            // generator or an extern must keep their independent evaluations.
            std::uint64_t unused_id = 0;
            if (ir::clone_replayable_subplan(*subplan->plan, unused_id) != nullptr) {
                reusable.push_back({.argument = subquery->args.front().get(),
                                    .alias = alias,
                                    .empty_value = empty_value,
                                    .match = match});
            }

            // Missing correlated groups are null (coalesced to 0 for counts).
            // An uncorrelated aggregate always has one row, even over an empty
            // input, so a cross join broadcasts it without dropping outer rows.
            auto join = builder_.join(correlated ? ir::JoinKind::Left : ir::JoinKind::Cross,
                                      std::move(subplan->keys));
            join->add_child(std::move(input));
            join->add_child(std::move(subplan->plan));
            input = std::move(join);
        }

        auto lowered_value = lower_expr_to_ir(value);
        if (!lowered_value.has_value()) {
            return std::unexpected(lowered_value.error());
        }
        auto scalar_ref = ir::make_expr_ptr(ir::Expr{.node = ir::ColumnRef{.name = alias}});
        if (empty_value.has_value() && !match.empty()) {
            // The selected column can be null for a key that has rows, so the
            // missing keys are told apart by the match column, not by null.
            ir::CallExpr choose{.callee = "__case", .args = {}, .named_args = {}};
            choose.args.push_back(ir::make_expr_ptr(ir::Expr{
                .node = ir::IsNullExpr{
                    .operand = ir::make_expr_ptr(ir::Expr{.node = ir::ColumnRef{.name = match}}),
                    .negated = false}}));
            choose.args.push_back(ir::make_expr_ptr(std::move(*empty_value)));
            choose.args.push_back(std::move(scalar_ref));
            scalar_ref = ir::make_expr_ptr(ir::Expr{.node = std::move(choose)});
        } else if (empty_value.has_value()) {
            ir::CallExpr coalesce{.callee = "coalesce", .args = {}, .named_args = {}};
            coalesce.args.push_back(std::move(scalar_ref));
            coalesce.args.push_back(ir::make_expr_ptr(std::move(*empty_value)));
            scalar_ref = ir::make_expr_ptr(ir::Expr{.node = std::move(coalesce)});
        }
        auto value_ref = ir::make_expr_ptr(std::move(lowered_value.value()));
        if (on_left) {
            return ir::Expr{.node = ir::CompareExpr{
                                .op = to_compare_op(comparison->op),
                                .left = std::move(scalar_ref),
                                .right = std::move(value_ref),
                            }};
        }
        return ir::Expr{.node = ir::CompareExpr{
                            .op = to_compare_op(comparison->op),
                            .left = std::move(value_ref),
                            .right = std::move(scalar_ref),
                        }};
    }

    /// Lower `scalar(inner[filter ..., select { a = agg(col) }])` into an
    /// aggregate exposed as `alias`.
    ///
    /// With an `outer(...)` capture the aggregate is grouped by the captured
    /// columns and the returned keys name them, for the caller's left join.
    /// Without one the subquery is a single value: the aggregate is ungrouped
    /// and the returned keys are empty, for the caller's cross join.
    /// The value of an aggregate expression over no rows: each aggregate
    /// replaced by its own (0 for a count or a sum, null for the others),
    /// `nullptr` where the whole is null. An error names what cannot be
    /// evaluated that way (an `&&`/`||` or a function over a null, which
    /// need not stay null; a column read outside an aggregate).
    // NOLINTNEXTLINE(misc-no-recursion)
    [[nodiscard]] auto value_over_no_rows(const Expr& expr) const
        -> std::expected<ExprPtr, std::string> {
        const auto literal = [](decltype(LiteralExpr::value) value) {
            auto out = std::make_unique<Expr>();
            out->node = LiteralExpr{.value = std::move(value)};
            return out;
        };
        if (const auto* group = std::get_if<GroupExpr>(&expr.node)) {
            return value_over_no_rows(*group->expr);
        }
        if (std::holds_alternative<LiteralExpr>(expr.node)) {
            return clone_expr(expr);
        }
        if (const auto* ident = std::get_if<IdentifierExpr>(&expr.node)) {
            if (ident->lexical) {
                return clone_expr(expr);
            }
            return std::unexpected("it reads `" + ident->name + "` outside an aggregate");
        }
        if (const auto* call = std::get_if<CallExpr>(&expr.node)) {
            if (call->callee == "count" || call->callee == "count_distinct" ||
                call->callee == "sum") {
                return literal(std::int64_t{0});
            }
            if (ir::aggregate_func(call->callee).has_value()) {
                return ExprPtr{};  // null over no rows
            }
            if (aggregate_udf_body(call->callee) != nullptr) {
                return std::unexpected("it calls the aggregate function `" + call->callee + "`");
            }
            if (!expr_contains_builtin_aggregate(expr)) {
                return clone_expr(expr);  // a constant (a default, `panic(..)`)
            }
            auto out = std::make_unique<Expr>();
            CallExpr evaluated{.callee = call->callee, .args = {}, .named_args = {}};
            for (const auto& arg : call->args) {
                auto value = value_over_no_rows(*arg);
                if (!value.has_value()) {
                    return value;
                }
                if (call->callee == "coalesce") {
                    // The first argument that is not null over no rows.
                    if (*value != nullptr) {
                        return value;
                    }
                    continue;
                }
                if (*value == nullptr) {
                    if (ir::scalar_null_behavior(call->callee) == ir::NullBehavior::Propagates) {
                        return ExprPtr{};  // a null argument makes the call null
                    }
                    return std::unexpected("`" + call->callee +
                                           "` would be applied to an aggregate that is null over "
                                           "no rows");
                }
                evaluated.args.push_back(std::move(*value));
            }
            if (call->callee == "coalesce") {
                return ExprPtr{};
            }
            for (const auto& named : call->named_args) {
                evaluated.named_args.push_back(
                    NamedArg{.name = named.name, .value = clone_expr(*named.value)});
            }
            out->node = std::move(evaluated);
            return out;
        }
        if (const auto* unary = std::get_if<UnaryExpr>(&expr.node)) {
            auto value = value_over_no_rows(*unary->expr);
            if (!value.has_value()) {
                return value;
            }
            if (*value == nullptr) {
                if (unary->op == UnaryOp::IsNull || unary->op == UnaryOp::IsNotNull) {
                    return literal(unary->op == UnaryOp::IsNull);
                }
                return ExprPtr{};
            }
            auto out = std::make_unique<Expr>();
            out->node = UnaryExpr{.op = unary->op, .expr = std::move(*value)};
            return out;
        }
        if (const auto* binary = std::get_if<BinaryExpr>(&expr.node)) {
            auto left = value_over_no_rows(*binary->left);
            if (!left.has_value()) {
                return left;
            }
            auto right = value_over_no_rows(*binary->right);
            if (!right.has_value()) {
                return right;
            }
            if (*left == nullptr || *right == nullptr) {
                if (binary->op == BinaryOp::And || binary->op == BinaryOp::Or) {
                    return std::unexpected(
                        "an `&&`/`||` reads an aggregate that is null over no rows");
                }
                return ExprPtr{};  // arithmetic and comparison keep a null
            }
            auto out = std::make_unique<Expr>();
            out->node =
                BinaryExpr{.op = binary->op, .left = std::move(*left), .right = std::move(*right)};
            return out;
        }
        return std::unexpected("it is not an arithmetic, call or comparison expression");
    }

    auto lower_scalar_subquery(const CallExpr& call, const ir::Node& outer_input,
                               const std::string& alias)
        -> std::expected<ScalarSubqueryPlan, LowerError> {
        const Expr& argument = unwrap_group(*call.args.front());
        if (contains_call(argument, "scalar")) {
            return std::unexpected(
                LowerError{.message = "scalar(): nested subqueries are not supported"});
        }
        const auto* block = std::get_if<BlockExpr>(&argument.node);
        if (block == nullptr) {
            return std::unexpected(LowerError{
                .message = "scalar(): expected a table expression with a select clause, e.g. "
                           "scalar(t[select { m = min(v) }])"});
        }

        const FilterClause* filter = nullptr;
        const SelectClause* select = nullptr;
        for (const auto& clause : block->clauses) {
            if (const auto* f = std::get_if<FilterClause>(&clause)) {
                if (filter != nullptr) {
                    return std::unexpected(
                        LowerError{.message = "scalar(): duplicate filter clause"});
                }
                filter = f;
            } else if (const auto* s = std::get_if<SelectClause>(&clause)) {
                if (select != nullptr) {
                    return std::unexpected(
                        LowerError{.message = "scalar(): duplicate select clause"});
                }
                select = s;
            } else {
                return std::unexpected(LowerError{
                    .message = "scalar(): a subquery supports only filter and select clauses"});
            }
        }
        if (select == nullptr || select->fields.size() != 1 || !select->tuple_fields.empty() ||
            !select->map_fields.empty()) {
            return std::unexpected(
                LowerError{.message = "scalar(): the subquery must select exactly one column"});
        }
        const Field& aggregate = select->fields.front();
        if (aggregate.expr == nullptr || !expr_contains_builtin_aggregate(*aggregate.expr)) {
            return std::unexpected(LowerError{
                .message = "scalar(): the selected column must be an aggregate, e.g. min(col)"});
        }
        if (contains_call(*block->base, "outer") || contains_call(*aggregate.expr, "outer")) {
            return std::unexpected(LowerError{
                .message = "outer(): a capture may appear only in the subquery's filter clause"});
        }
        // A key with no inner rows reaches the caller's left join as a
        // missing group, i.e. null, so the selected column's value over no
        // rows is patched in there: `select { n = count() + 1 }` is 1,
        // `select { m = max(w, default = 0) }` is 0. It is the selected
        // expression with each aggregate replaced by its own value over no
        // rows (0 for a count or a sum, null for the rest); null needs no
        // patch.
        auto over_no_rows = value_over_no_rows(*aggregate.expr);
        if (!over_no_rows.has_value()) {
            return std::unexpected(LowerError{
                .message = "scalar(): " + over_no_rows.error() +
                           ", so the subquery's value where no inner row matches is not known; "
                           "give each aggregate a `default =` instead"});
        }
        std::optional<ir::Expr> empty_value;
        if (*over_no_rows != nullptr) {
            auto fallback = lower_expr_to_ir(**over_no_rows);
            if (!fallback.has_value()) {
                return std::unexpected(fallback.error());
            }
            std::vector<ir::ColumnRef> read;
            ir::collect_expr_columns(*fallback, read);
            if (std::ranges::any_of(read, [](const ir::ColumnRef& ref) { return !ref.lexical; })) {
                return std::unexpected(LowerError{
                    .message = "scalar(): the subquery's value over no rows must be a constant "
                               "(a default reads no column); it is the value where no inner row "
                               "matches"});
            }
            empty_value = std::move(*fallback);
        }

        // The filter is optional: an uncorrelated subquery has nothing to capture,
        // and may have nothing to filter either.
        std::vector<const Expr*> conjuncts;
        if (filter != nullptr) {
            split_conjuncts(*filter->predicate, conjuncts);
        }
        std::vector<CapturedKey> captures;
        std::vector<const Expr*> local;
        local.reserve(conjuncts.size());
        for (const auto* conjunct : conjuncts) {
            if (!contains_call(*conjunct, "outer")) {
                local.push_back(conjunct);
                continue;
            }
            auto capture = parse_capture(*conjunct);
            if (!capture.has_value()) {
                return std::unexpected(capture.error());
            }
            // Only an exact repeat is dropped, as the redundancy it is. Two
            // captures that share just one side are meaningful and supported:
            // `a == outer(x) && b == outer(x)` asks for inner rows where both
            // columns equal that outer row's `x`, and the join carries one
            // `left` per key rather than one shared name.
            const bool repeat = std::ranges::any_of(captures, [&](const CapturedKey& seen) {
                return seen.inner == capture->inner && seen.outer == capture->outer;
            });
            if (repeat) {
                continue;
            }
            captures.push_back(std::move(capture.value()));
        }
        // A captured name that the enclosing query does not produce is a
        // lower-time error, not a runtime "unknown column" from the join.
        const ir::SchemaInfo outer_schema = ir::infer_schema(outer_input, source_schemas());
        if (outer_schema.is_known() && !outer_schema.is_open()) {
            for (const auto& capture : captures) {
                if (outer_schema.find(capture.outer) == nullptr) {
                    return std::unexpected(
                        LowerError{.message = "outer(" + capture.outer +
                                              "): no such column in the enclosing query"});
                }
            }
        }

        // Rebuild the subquery with the captures stripped. What is left is an
        // ordinary aggregate: grouped by the columns the captures compared, or
        // ungrouped when there were none — and an ungrouped aggregate is what
        // makes the uncorrelated form safe to cross-join, because it collapses
        // to exactly one row (none, if its input was empty) and so can never
        // silently multiply the outer rows.
        // `with_match` adds a count column, non-null for every key that has
        // inner rows.
        // Named from the result's alias, and moved off any outer column of the
        // same name.
        std::string match_name = alias + "__match";
        const auto outer = ir::infer_schema(outer_input, source_schemas());
        const auto taken = [&](const std::string& name) {
            return (outer.is_known() && outer.find(name) != nullptr) ||
                   std::ranges::any_of(captures, [&](const CapturedKey& capture) {
                       return capture.inner == name || capture.outer == name;
                   });
        };
        while (taken(match_name)) {
            match_name += '_';
        }
        const auto build = [&](bool with_match) -> std::expected<ir::NodePtr, LowerError> {
            BlockExpr grouped;
            grouped.base = clone_expr(*block->base);
            if (!local.empty()) {
                grouped.clauses.emplace_back(FilterClause{.predicate = clone_conjunction(local)});
            }
            if (!captures.empty()) {
                ByClause by;
                by.is_braced = true;
                by.keys.reserve(captures.size());
                for (const auto& capture : captures) {
                    // `a == outer(x) && a == outer(y)` captures one inner column
                    // twice; it is one group key, compared against two outer ones.
                    const bool grouped_already = std::ranges::any_of(
                        by.keys, [&](const Field& key) { return key.name == capture.inner; });
                    if (!grouped_already) {
                        by.keys.push_back(Field{.name = capture.inner, .expr = nullptr});
                    }
                }
                grouped.clauses.emplace_back(std::move(by));
            }
            SelectClause projection;
            projection.fields.push_back(Field{.name = alias, .expr = clone_expr(*aggregate.expr)});
            if (with_match) {
                Expr count_expr;
                count_expr.node = CallExpr{.callee = "count", .args = {}, .named_args = {}};
                projection.fields.push_back(Field{
                    .name = match_name, .expr = std::make_unique<Expr>(std::move(count_expr))});
            }
            grouped.clauses.emplace_back(std::move(projection));

            Expr grouped_expr;
            grouped_expr.node = std::move(grouped);
            return lower_expr(grouped_expr);
        };
        auto lowered = build(false);
        if (!lowered.has_value()) {
            return std::unexpected(lowered.error());
        }
        auto plan = std::move(lowered.value());
        std::string match;
        if (empty_value.has_value() && !captures.empty()) {
            // A coalesce over the left join is exact only when the selected
            // column is never null for a key that has rows.
            const ir::SchemaInfo produced = ir::infer_schema(*plan, source_schemas());
            const auto* field = produced.find(alias);
            if (field == nullptr || field->nulls != ir::Nullability::Never) {
                auto matched = build(true);
                if (!matched.has_value()) {
                    return std::unexpected(matched.error());
                }
                plan = std::move(matched.value());
                match = match_name;
            }
        }

        // The aggregate keys carry the inner names and the outer query its
        // own; the join reads each side natively and folds the pair into one
        // output column, which is what the rename here used to achieve.
        //
        // Two captures sharing an outer column fold two right columns into one
        // left output column. `plan_join_output` records a folded peer on the
        // single left column and so keeps only the first, which is sound for
        // the Left join built below and for an Inner one: the peer is read
        // only for a row missing its own side, and neither kind has one on the
        // left. It would NOT be sound for a Right or Outer join, where an
        // unmatched right row takes its key value from the right and the two
        // inner columns need not agree. `mapped_join_keys` declines to create
        // this shape for the same family of reasons; decorrelation is its only
        // producer, and it must keep emitting Left.
        std::vector<ir::JoinKey> keys;
        keys.reserve(captures.size());
        for (const auto& capture : captures) {
            keys.emplace_back(capture.outer, capture.inner, /*fold=*/true);
        }
        return ScalarSubqueryPlan{.plan = std::move(plan),
                                  .keys = std::move(keys),
                                  .empty_value = std::move(empty_value),
                                  .match = std::move(match)};
    }

    /// Read `inner_column == outer(outer_column)` (either way round).
    static auto parse_capture(const Expr& conjunct) -> std::expected<CapturedKey, LowerError> {
        const auto* equality = std::get_if<BinaryExpr>(&conjunct.node);
        if (equality == nullptr || equality->op != BinaryOp::Eq) {
            return std::unexpected(LowerError{
                .message = "outer(): a capture must be an equality between a local column and "
                           "outer(column), e.g. `ps_partkey == outer(p_partkey)`"});
        }
        const Expr& left = unwrap_group(*equality->left);
        const Expr& right = unwrap_group(*equality->right);
        const CallExpr* capture = as_call(left, "outer");
        const bool on_left = capture != nullptr;
        if (capture == nullptr) {
            capture = as_call(right, "outer");
        }
        if (capture == nullptr) {
            return std::unexpected(
                LowerError{.message = "outer(): a capture must be one whole side of the equality"});
        }
        const Expr& inner = on_left ? right : left;
        const auto* inner_column = std::get_if<IdentifierExpr>(&inner.node);
        if (inner_column == nullptr) {
            return std::unexpected(
                LowerError{.message = "outer(): the local side of a capture must be a bare column "
                                      "name"});
        }
        // The parser only ever builds `outer` from `outer(<column>)`.
        const auto& outer_column = std::get<IdentifierExpr>(capture->args.front()->node);
        return CapturedKey{.inner = inner_column->name, .outer = outer_column.name};
    }

    /// A generated column name for a subquery result that no input column can
    /// collide with.
    auto next_scalar_alias(const ir::Node& input, std::string_view prefix = "__ibex_scalar_")
        -> std::string {
        const ir::SchemaInfo schema = ir::infer_schema(input, source_schemas());
        while (true) {
            std::string alias = std::string(prefix) + std::to_string(scalar_subquery_count_++);
            if (!schema.is_known() || schema.find(alias) == nullptr) {
                return alias;
            }
        }
    }

    auto lower_conjunction(const std::vector<const Expr*>& terms)
        -> std::expected<ir::Expr, LowerError> {
        std::vector<ir::Expr> lowered;
        lowered.reserve(terms.size());
        for (const auto* term : terms) {
            auto one = lower_expr_to_ir(*term);
            if (!one.has_value()) {
                return std::unexpected(one.error());
            }
            lowered.push_back(std::move(one.value()));
        }
        return fold_conjunction(std::move(lowered));
    }

    /// Lowers the structural nodes of a row expression -- literals,
    /// operators, `case`, parentheses -- with `child` lowering each operand:
    /// the row lowering passes itself, and an aggregate context passes its
    /// own, so an expression around an aggregate may take every shape a row
    /// expression may. None for any other node.
    static auto lower_structural(
        const Expr& expr,
        const std::function<std::expected<ir::Expr, LowerError>(const Expr&)>& child)
        -> std::optional<std::expected<ir::Expr, LowerError>> {
        if (const auto* literal = std::get_if<LiteralExpr>(&expr.node)) {
            if (const auto* int_value = std::get_if<std::int64_t>(&literal->value)) {
                return ir::Expr{.node = ir::Literal{.value = *int_value}};
            }
            if (const auto* double_value = std::get_if<double>(&literal->value)) {
                return ir::Expr{.node = ir::Literal{.value = *double_value}};
            }
            if (const auto* bool_value = std::get_if<bool>(&literal->value)) {
                return ir::Expr{.node = ir::Literal{.value = *bool_value}};
            }
            if (const auto* str_value = std::get_if<std::string>(&literal->value)) {
                return ir::Expr{.node = ir::Literal{.value = *str_value}};
            }
            if (const auto* date_value = std::get_if<Date>(&literal->value)) {
                return ir::Expr{.node = ir::Literal{.value = *date_value}};
            }
            if (const auto* ts_value = std::get_if<Timestamp>(&literal->value)) {
                return ir::Expr{.node = ir::Literal{.value = *ts_value}};
            }
            if (const auto* dec_value = std::get_if<DecimalValue>(&literal->value)) {
                return ir::Expr{.node = ir::Literal{.value = *dec_value}};
            }
            if (const auto* null_value = std::get_if<NullScalar>(&literal->value)) {
                return ir::Expr{.node = ir::Literal{.value = *null_value}};
            }
            if (const auto* duration = std::get_if<DurationLiteral>(&literal->value)) {
                if (duration->text.ends_with("mo") || duration->text.ends_with('y')) {
                    return std::unexpected(LowerError{
                        .message =
                            "'" + duration->text +
                            "' has no fixed length; arithmetic takes durations from ns to w"});
                }
                auto nanos = parse_duration(duration->text);
                if (!nanos.has_value()) {
                    return std::unexpected(nanos.error());
                }
                return ir::Expr{
                    .node = ir::Literal{.value = std::int64_t{nanos->count()}, .duration = true}};
            }
            return std::unexpected(LowerError{.message = "unsupported literal in expression"});
        }
        if (const auto* case_expr = std::get_if<CaseExpr>(&expr.node)) {
            ir::CallExpr lowered;
            lowered.callee = "__case";
            lowered.args.reserve((case_expr->arms.size() * 2) + 1);
            for (const auto& arm : case_expr->arms) {
                auto condition = child(*arm.condition);
                if (!condition.has_value()) {
                    return std::unexpected(condition.error());
                }
                if (case_expr->selector != nullptr) {
                    auto selector = child(*case_expr->selector);
                    if (!selector.has_value()) {
                        return std::unexpected(selector.error());
                    }
                    condition =
                        ir::Expr{.node = ir::CompareExpr{
                                     .op = ir::CompareOp::Eq,
                                     .left = ir::make_expr_ptr(std::move(selector.value())),
                                     .right = ir::make_expr_ptr(std::move(condition.value()))}};
                }
                auto value = child(*arm.value);
                if (!value.has_value()) {
                    return std::unexpected(value.error());
                }
                lowered.args.push_back(ir::make_expr_ptr(std::move(condition.value())));
                lowered.args.push_back(ir::make_expr_ptr(std::move(value.value())));
            }
            auto fallback = child(*case_expr->else_value);
            if (!fallback.has_value()) {
                return std::unexpected(fallback.error());
            }
            lowered.args.push_back(ir::make_expr_ptr(std::move(fallback.value())));
            return ir::Expr{.node = std::move(lowered)};
        }
        if (const auto* binary = std::get_if<BinaryExpr>(&expr.node)) {
            auto left = child(*binary->left);
            if (!left.has_value()) {
                return std::unexpected(left.error());
            }
            auto right = child(*binary->right);
            if (!right.has_value()) {
                return std::unexpected(right.error());
            }
            const auto lhs = ir::make_expr_ptr(std::move(left.value()));
            const auto rhs = ir::make_expr_ptr(std::move(right.value()));
            if (is_compare_op(binary->op)) {
                return ir::Expr{.node = ir::CompareExpr{
                                    .op = to_compare_op(binary->op), .left = lhs, .right = rhs}};
            }
            if (binary->op == BinaryOp::And || binary->op == BinaryOp::Or) {
                return ir::Expr{.node = ir::LogicalExpr{.op = binary->op == BinaryOp::And
                                                                  ? ir::LogicalOp::And
                                                                  : ir::LogicalOp::Or,
                                                        .left = lhs,
                                                        .right = rhs}};
            }
            auto op = to_arithmetic_op(binary->op);
            if (!op.has_value()) {
                return std::unexpected(
                    LowerError{.message = "unsupported binary operator in expression"});
            }
            return ir::Expr{.node = ir::BinaryExpr{.op = op.value(), .left = lhs, .right = rhs}};
        }
        if (const auto* unary = std::get_if<UnaryExpr>(&expr.node)) {
            auto operand = child(*unary->expr);
            if (!operand.has_value()) {
                return std::unexpected(operand.error());
            }
            const auto operand_ptr = ir::make_expr_ptr(std::move(operand.value()));
            if (unary->op == UnaryOp::Not) {
                return ir::Expr{.node = ir::LogicalExpr{.op = ir::LogicalOp::Not,
                                                        .left = operand_ptr,
                                                        .right = nullptr}};
            }
            if (unary->op == UnaryOp::IsNull || unary->op == UnaryOp::IsNotNull) {
                return ir::Expr{.node = ir::IsNullExpr{.operand = operand_ptr,
                                                       .negated = unary->op == UnaryOp::IsNotNull}};
            }
            if (unary->op == UnaryOp::Negate) {
                // No dedicated IR negate node: lower `-x` as `0 - x`. Negation
                // of a numeric literal is already folded away in the parser, so
                // this path handles columns and compound expressions, where the
                // integer zero promotes to the operand's type as needed.
                auto zero =
                    ir::make_expr_ptr(ir::Expr{.node = ir::Literal{.value = std::int64_t{0}}});
                return ir::Expr{.node = ir::BinaryExpr{.op = ir::ArithmeticOp::Sub,
                                                       .left = std::move(zero),
                                                       .right = operand_ptr}};
            }
            return std::unexpected(
                LowerError{.message = "unsupported unary operator in expression"});
        }
        if (const auto* group = std::get_if<GroupExpr>(&expr.node)) {
            return child(*group->expr);
        }
        return std::nullopt;
    }

    /// Lowers `is_null(x)` and `is_not_null(x)`, with `child` lowering `x`: they
    /// are `x is null` and `x is not null`, and the same IR node. None for any
    /// other node, and where the program has a function of that name.
    auto lower_null_test(
        const Expr& expr,
        const std::function<std::expected<ir::Expr, LowerError>(const Expr&)>& child)
        -> std::optional<std::expected<ir::Expr, LowerError>> {
        const auto* call = std::get_if<CallExpr>(&expr.node);
        if (call == nullptr || functions_.contains(call->callee) ||
            (call->callee != "is_null" && call->callee != "is_not_null")) {
            return std::nullopt;
        }
        if (call->args.size() != 1 || !call->named_args.empty()) {
            return std::unexpected(
                LowerError{.message = call->callee + " expects exactly one positional argument"});
        }
        auto operand = child(*call->args.front());
        if (!operand.has_value()) {
            return std::unexpected(operand.error());
        }
        return ir::Expr{.node =
                            ir::IsNullExpr{.operand = ir::make_expr_ptr(std::move(operand.value())),
                                           .negated = call->callee == "is_not_null"}};
    }

    /// Lowers `index_in(x, list)` and `__ibex_list_get(list, i)`, with `child` lowering
    /// the argument that is not the list.
    auto lower_list_call(
        const CallExpr& call,
        const std::function<std::expected<ir::Expr, LowerError>(const Expr&)>& child)
        -> std::expected<ir::Expr, LowerError> {
        const bool finds = call.callee == "index_in";
        if (call.args.size() != 2 || !call.named_args.empty()) {
            return std::unexpected(LowerError{
                .message = finds ? "index_in expects a value and a list, as in index_in(x, [1, 2])"
                                 : "__ibex_list_get expects a list and an index, as in "
                                   "__ibex_list_get([1, 2], i)"});
        }
        auto list =
            lower_value_list(*call.args[finds ? 1 : 0], call.callee, finds ? "second" : "first");
        if (!list.has_value()) {
            return std::unexpected(list.error());
        }
        auto other = child(*call.args[finds ? 0 : 1]);
        if (!other.has_value()) {
            return std::unexpected(other.error());
        }
        ir::CallExpr lowered{.callee = call.callee, .args = {}, .named_args = {}};
        lowered.args.push_back(ir::make_expr_ptr(std::move(other.value())));
        lowered.args.insert(
            finds ? lowered.args.end() : lowered.args.begin(),
            ir::make_expr_ptr(ir::Expr{.node = ir::Literal{.value = std::move(list.value())}}));
        return ir::Expr{.node = std::move(lowered)};
    }

    /// Lowers `is_in(x, list)`, with `child` lowering `x`, and the other calls
    /// that take a list. None for any other
    /// node, and where the program has a function of that name. A frontend whose
    /// NaNs are equal writes `__ibex_nan_high_in`.
    auto lower_is_in(const Expr& expr,
                     const std::function<std::expected<ir::Expr, LowerError>(const Expr&)>& child)
        -> std::optional<std::expected<ir::Expr, LowerError>> {
        const auto* call = std::get_if<CallExpr>(&expr.node);
        if (call == nullptr || functions_.contains(call->callee)) {
            return std::nullopt;
        }
        if (ir::takes_list(call->callee)) {
            return lower_list_call(*call, child);
        }
        const bool nans_equal = call->callee == "__ibex_nan_high_in";
        if (!nans_equal && call->callee != "is_in") {
            return std::nullopt;
        }
        if (call->args.size() != 2 || !call->named_args.empty()) {
            return std::unexpected(
                LowerError{.message = "is_in expects a value and a list, as in is_in(x, [1, 2])"});
        }
        auto value = child(*call->args[0]);
        if (!value.has_value()) {
            return std::unexpected(value.error());
        }
        auto list = lower_value_list(*call->args[1]);
        if (!list.has_value()) {
            return std::unexpected(list.error());
        }
        return ir::Expr{.node = ir::CompareExpr{
                            .op = ir::CompareOp::In,
                            .left = ir::make_expr_ptr(std::move(value.value())),
                            .right = ir::make_expr_ptr(
                                ir::Expr{.node = ir::Literal{.value = std::move(list.value())}}),
                            .float_comparison = nans_equal
                                                    ? ir::FloatComparison::NaNsEqualAndGreatest
                                                    : ir::FloatComparison::IEEE}};
    }

    auto lower_expr_to_ir(const Expr& expr) -> std::expected<ir::Expr, LowerError> {
        if (auto lowered = lower_structural(
                expr, [this](const Expr& operand) { return lower_expr_to_ir(operand); })) {
            return std::move(*lowered);
        }
        if (const auto* ident = std::get_if<IdentifierExpr>(&expr.node)) {
            // Inside an inlined scalar UDF body, a parameter name resolves to the
            // (already-lowered) argument expression rather than a column.
            if (!inline_scopes_.empty()) {
                const auto& scope = inline_scopes_.back();
                if (const auto it = scope.find(ident->name); it != scope.end()) {
                    return it->second;
                }
            }
            // The parser admits a qualified identifier only for an enum member,
            // and an enum-typed parameter consumes it before this point.
            if (const auto cut = ident->name.rfind("::"); cut != std::string::npos) {
                return std::unexpected(LowerError{
                    .message = "'" + ident->name + "' is a " + ident->name.substr(0, cut) +
                               " value; it can only be passed to a " + ident->name.substr(0, cut) +
                               " parameter"});
            }
            return ir::Expr{.node = ir::ColumnRef{.name = ident->name, .lexical = ident->lexical}};
        }
        if (const auto* call = std::get_if<CallExpr>(&expr.node)) {
            if (auto lowered = lower_is_in(
                    expr, [this](const Expr& operand) { return lower_expr_to_ir(operand); })) {
                return std::move(*lowered);
            }
            if (call->callee.starts_with("__ibex_nan_high_")) {
                std::optional<ir::CompareOp> op;
                if (call->callee == "__ibex_nan_high_eq")
                    op = ir::CompareOp::Eq;
                if (call->callee == "__ibex_nan_high_ne")
                    op = ir::CompareOp::Ne;
                if (call->callee == "__ibex_nan_high_lt")
                    op = ir::CompareOp::Lt;
                if (call->callee == "__ibex_nan_high_le")
                    op = ir::CompareOp::Le;
                if (call->callee == "__ibex_nan_high_gt")
                    op = ir::CompareOp::Gt;
                if (call->callee == "__ibex_nan_high_ge")
                    op = ir::CompareOp::Ge;
                if (!op || call->args.size() != 2 || !call->named_args.empty()) {
                    return std::unexpected(LowerError{
                        .message = "internal NaN comparison requires two positional operands"});
                }
                auto left = lower_expr_to_ir(*call->args[0]);
                if (!left)
                    return std::unexpected(left.error());
                auto right = lower_expr_to_ir(*call->args[1]);
                if (!right)
                    return std::unexpected(right.error());
                return ir::Expr{.node = ir::CompareExpr{
                                    .op = *op,
                                    .left = ir::make_expr_ptr(std::move(*left)),
                                    .right = ir::make_expr_ptr(std::move(*right)),
                                    .float_comparison = ir::FloatComparison::NaNsEqualAndGreatest}};
            }
            // Every correlation form is consumed by `lower_filter` before any
            // expression is lowered, so reaching here means one was written
            // somewhere the decorrelation cannot see.
            if (call->callee == "outer") {
                return std::unexpected(LowerError{
                    .message = "outer(): a capture is only valid inside a scalar(...) or "
                               "exists(...) correlated subquery"});
            }
            if (call->callee == "exists") {
                if (exists_marks_ == nullptr) {
                    return std::unexpected(LowerError{
                        .message = "exists(): a subquery test is only supported in a filter "
                                   "clause"});
                }
                return mark_exists(*call, *exists_marks_);
            }
            // `left(col)` / `right(col)`: which input of the enclosing join the
            // column comes from. Only a join predicate has two inputs to choose
            // between, so anywhere else this is a mistake worth naming.
            if (call->callee == "left" || call->callee == "right") {
                if (!in_join_predicate_) {
                    return std::unexpected(LowerError{
                        .message = call->callee + "(): a side-qualified column reference is only "
                                                  "valid in a join predicate"});
                }
                if (call->args.size() != 1 || !call->named_args.empty()) {
                    return std::unexpected(
                        LowerError{.message = call->callee + "() expects exactly one column name"});
                }
                const auto* ident = std::get_if<IdentifierExpr>(&call->args.front()->node);
                if (ident == nullptr || ident->lexical) {
                    return std::unexpected(LowerError{
                        .message = call->callee + "() expects a column name, not an expression"});
                }
                return ir::Expr{.node = ir::ColumnRef{.name = ident->name,
                                                      .side = call->callee == "left"
                                                                  ? ir::JoinSide::Left
                                                                  : ir::JoinSide::Right}};
            }
            if (as_scalar_subquery(expr) != nullptr) {
                return std::unexpected(LowerError{
                    .message = "scalar(): a correlated subquery is only supported as one side of a "
                               "comparison in a filter clause"});
            }
            // A call to a scalar user function is inlined: its body replaces the
            // call, with parameters substituted by the argument expressions.
            if (const auto it = functions_.find(call->callee); it != functions_.end()) {
                return inline_scalar_udf(*it->second, *call);
            }
            if (auto null_test = lower_null_test(
                    expr, [this](const Expr& operand) { return lower_expr_to_ir(operand); })) {
                return std::move(*null_test);
            }
            // rep([e0, e1, ...], ...) — array-literal first arg. Expand the
            // elements as positional literal args and mark with __array_len so
            // the runtime knows they form the pattern to cycle over.
            if (call->callee == "rep" && !call->args.empty()) {
                if (const auto* arr = std::get_if<ArrayLiteralExpr>(&call->args.front()->node)) {
                    if (arr->elements.empty()) {
                        return std::unexpected(
                            LowerError{.message = "rep: array literal must not be empty"});
                    }
                    ir::CallExpr lowered_rep;
                    lowered_rep.callee = "rep";
                    lowered_rep.args.reserve(arr->elements.size());
                    for (const auto& elem : arr->elements) {
                        auto lowered_elem = lower_expr_to_ir(*elem);
                        if (!lowered_elem.has_value()) {
                            return std::unexpected(lowered_elem.error());
                        }
                        if (!std::holds_alternative<ir::Literal>(lowered_elem->node)) {
                            return std::unexpected(LowerError{
                                .message = "rep: array literal elements must be literals"});
                        }
                        lowered_rep.args.push_back(
                            ir::make_expr_ptr(std::move(lowered_elem.value())));
                    }
                    // sentinel: the positional args are array elements, not one scalar
                    const auto array_len = static_cast<std::int64_t>(arr->elements.size());
                    lowered_rep.named_args.push_back(ir::NamedArg{
                        .name = "__array_len",
                        .value =
                            ir::make_expr_ptr(ir::Expr{.node = ir::Literal{.value = array_len}})});
                    // pass through length_out / times / each named args unchanged
                    for (const auto& narg : call->named_args) {
                        auto lowered_val = lower_expr_to_ir(*narg.value);
                        if (!lowered_val.has_value()) {
                            return std::unexpected(lowered_val.error());
                        }
                        lowered_rep.named_args.push_back(ir::NamedArg{
                            .name = narg.name,
                            .value = ir::make_expr_ptr(std::move(lowered_val.value()))});
                    }
                    return ir::Expr{.node = std::move(lowered_rep)};
                }
            }
            // Rolling aggregates accept an optional trailing per-call window arg:
            //   rolling_mean(px, 20)  -> last-20-rows count window
            //   rolling_mean(px, 60s) -> 60-second duration window
            // It is a window, not a value, so we peel the window
            // arg off the positionals and re-attach it as a sentinel named arg
            // (__window_n / __window_ns), mirroring rep's __array_len. This keeps
            // the positional args (col, plus alpha/p) exactly as before.
            if ((call->callee == "lag" || call->callee == "lead") && call->args.size() > 1) {
                if (const auto* offset = std::get_if<LiteralExpr>(&call->args[1]->node);
                    offset != nullptr && std::holds_alternative<DurationLiteral>(offset->value)) {
                    return std::unexpected(LowerError{
                        .message = call->callee + "() shifts by a number of rows, not a duration"});
                }
            }
            if (ir::is_rolling_func(call->callee)) {
                const std::size_t columns = ir::rolling_column_count(call->callee);
                std::size_t base = columns;
                if (call->callee == "rolling_ewma" || call->callee == "rolling_quantile") {
                    ++base;  // col + alpha/p precede the window
                }
                std::optional<ir::NamedArg> window_named;
                std::size_t n_positional = call->args.size();
                if (call->args.size() > base) {
                    if (const auto* lit = std::get_if<LiteralExpr>(&call->args.back()->node)) {
                        if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                            window_named = ir::NamedArg{
                                .name = "__window_n",
                                .value =
                                    ir::make_expr_ptr(ir::Expr{.node = ir::Literal{.value = *iv}})};
                            n_positional = call->args.size() - 1;
                        } else if (const auto* dl = std::get_if<DurationLiteral>(&lit->value)) {
                            auto dur = parse_duration(dl->text);
                            if (!dur.has_value()) {
                                return std::unexpected(dur.error());
                            }
                            window_named = ir::NamedArg{
                                .name = "__window_ns",
                                .value = ir::make_expr_ptr(
                                    ir::Expr{.node = ir::Literal{.value = dur->count()}})};
                            n_positional = call->args.size() - 1;
                        }
                    }
                }
                // `rolling_corr(x, 20)`: a literal is the window, not a column.
                if (columns == 2 && (n_positional != 2 ||
                                     std::holds_alternative<LiteralExpr>(call->args[1]->node))) {
                    return std::unexpected(LowerError{
                        .message = call->callee + " takes two columns, and a window after them: " +
                                   call->callee + "(x, y, 20)"});
                }
                ir::CallExpr rolling;
                rolling.callee = call->callee;
                rolling.args.reserve(n_positional);
                for (std::size_t i = 0; i < n_positional; ++i) {
                    auto la = lower_expr_to_ir(*call->args[i]);
                    if (!la.has_value()) {
                        return std::unexpected(la.error());
                    }
                    rolling.args.push_back(ir::make_expr_ptr(std::move(la.value())));
                }
                if (window_named.has_value()) {
                    rolling.named_args.push_back(std::move(*window_named));
                }
                for (const auto& narg : call->named_args) {
                    auto lv = lower_expr_to_ir(*narg.value);
                    if (!lv.has_value()) {
                        return std::unexpected(lv.error());
                    }
                    rolling.named_args.push_back(ir::NamedArg{
                        .name = narg.name, .value = ir::make_expr_ptr(std::move(lv.value()))});
                }
                return ir::Expr{.node = std::move(rolling)};
            }
            if (const auto* sig = find_callable(call->callee); sig != nullptr) {
                if (sig->return_type->kind == Type::Kind::Series) {
                    return lower_column_function_call(*call, *sig);
                }
                for (const auto& param : *sig->params) {
                    if (param.type.kind == Type::Kind::Series) {
                        return std::unexpected(LowerError{
                            .message = call->callee + ": parameter '" + param.name +
                                       "' takes a whole Series, so the call cannot be part of a "
                                       "row expression; call it where a whole value is expected"});
                    }
                }
            }
            ir::CallExpr lowered_call;
            lowered_call.callee = call->callee;
            lowered_call.args.reserve(call->args.size());
            for (std::size_t index = 0; index < call->args.size(); ++index) {
                const auto& arg = call->args[index];
                if (const auto* type = builtin_enum_parameter(call->callee, index)) {
                    auto member = lower_enum_argument(*type, call->callee, *arg);
                    if (!member.has_value()) {
                        return std::unexpected(member.error());
                    }
                    lowered_call.args.push_back(ir::make_expr_ptr(std::move(*member)));
                    continue;
                }
                auto lowered_arg = lower_expr_to_ir(*arg);
                if (!lowered_arg.has_value()) {
                    return std::unexpected(lowered_arg.error());
                }
                lowered_call.args.push_back(ir::make_expr_ptr(std::move(lowered_arg.value())));
            }
            lowered_call.named_args.reserve(call->named_args.size());
            for (const auto& narg : call->named_args) {
                auto lowered_val = lower_expr_to_ir(*narg.value);
                if (!lowered_val.has_value()) {
                    return std::unexpected(lowered_val.error());
                }
                lowered_call.named_args.push_back(ir::NamedArg{
                    .name = narg.name, .value = ir::make_expr_ptr(std::move(lowered_val.value()))});
            }
            return ir::Expr{.node = std::move(lowered_call)};
        }
        if (const auto* rank = std::get_if<RankExpr>(&expr.node)) {
            ir::RankExpr lowered_rank;
            lowered_rank.order_keys.reserve(rank->order_keys.size());
            for (const auto& key : rank->order_keys) {
                if (key.nulls_first) {
                    // A rank places its nulls with `na_option`, once for all keys.
                    return std::unexpected(LowerError{
                        .message = "rank(order {...}): place nulls with na_option = top, not "
                                   "asc_nulls_first / desc_nulls_first"});
                }
                lowered_rank.order_keys.push_back(
                    ir::OrderKey{.name = key.name, .ascending = key.ascending});
            }
            robin_hood::unordered_set<std::string> seen_named;
            for (const auto& narg : rank->named_args) {
                if (!seen_named.insert(narg.name).second) {
                    return std::unexpected(LowerError{
                        .message = "rank(): duplicate named argument '" + narg.name + "'"});
                }
                if (narg.name == "method") {
                    std::optional<std::string> value_name;
                    if (const auto* ident = std::get_if<IdentifierExpr>(&narg.value->node)) {
                        value_name = ident->name;
                    } else if (const auto* lit = std::get_if<LiteralExpr>(&narg.value->node)) {
                        if (const auto* text = std::get_if<std::string>(&lit->value)) {
                            value_name = *text;
                        }
                    }
                    if (!value_name.has_value()) {
                        return std::unexpected(LowerError{
                            .message = "rank(): method must be a bare identifier or string"});
                    }
                    if (*value_name == "average") {
                        lowered_rank.method = ir::RankMethod::Average;
                    } else if (*value_name == "min") {
                        lowered_rank.method = ir::RankMethod::Min;
                    } else if (*value_name == "max") {
                        lowered_rank.method = ir::RankMethod::Max;
                    } else if (*value_name == "first") {
                        lowered_rank.method = ir::RankMethod::First;
                    } else if (*value_name == "dense") {
                        lowered_rank.method = ir::RankMethod::Dense;
                    } else {
                        return std::unexpected(
                            LowerError{.message = "rank(): unknown method '" + *value_name + "'"});
                    }
                } else if (narg.name == "ascending") {
                    if (rank->explicit_order) {
                        return std::unexpected(LowerError{
                            .message =
                                "rank(order {...}): ascending must be expressed per order key"});
                    }
                    bool ascending = true;
                    if (const auto* lit = std::get_if<LiteralExpr>(&narg.value->node)) {
                        if (const auto* flag = std::get_if<bool>(&lit->value)) {
                            ascending = *flag;
                        } else {
                            return std::unexpected(
                                LowerError{.message = "rank(): ascending must be Bool"});
                        }
                    } else if (const auto* ident = std::get_if<IdentifierExpr>(&narg.value->node)) {
                        if (ident->name == "true") {
                            ascending = true;
                        } else if (ident->name == "false") {
                            ascending = false;
                        } else {
                            return std::unexpected(
                                LowerError{.message = "rank(): ascending must be Bool"});
                        }
                    } else {
                        return std::unexpected(
                            LowerError{.message = "rank(): ascending must be Bool"});
                    }
                    for (auto& key : lowered_rank.order_keys) {
                        key.ascending = ascending;
                    }
                } else if (narg.name == "na_option") {
                    std::optional<std::string> value_name;
                    if (const auto* ident = std::get_if<IdentifierExpr>(&narg.value->node)) {
                        value_name = ident->name;
                    } else if (const auto* lit = std::get_if<LiteralExpr>(&narg.value->node)) {
                        if (const auto* text = std::get_if<std::string>(&lit->value)) {
                            value_name = *text;
                        }
                    }
                    if (!value_name.has_value()) {
                        return std::unexpected(LowerError{
                            .message = "rank(): na_option must be a bare identifier or string"});
                    }
                    if (*value_name == "keep") {
                        lowered_rank.na_option = ir::RankNaOption::Keep;
                    } else if (*value_name == "top") {
                        lowered_rank.na_option = ir::RankNaOption::Top;
                    } else if (*value_name == "bottom") {
                        lowered_rank.na_option = ir::RankNaOption::Bottom;
                    } else {
                        return std::unexpected(LowerError{.message = "rank(): unknown na_option '" +
                                                                     *value_name + "'"});
                    }
                } else if (narg.name == "pct") {
                    if (const auto* lit = std::get_if<LiteralExpr>(&narg.value->node)) {
                        if (const auto* flag = std::get_if<bool>(&lit->value)) {
                            lowered_rank.pct = *flag;
                        } else {
                            return std::unexpected(
                                LowerError{.message = "rank(): pct must be Bool"});
                        }
                    } else if (const auto* ident = std::get_if<IdentifierExpr>(&narg.value->node)) {
                        if (ident->name == "true") {
                            lowered_rank.pct = true;
                        } else if (ident->name == "false") {
                            lowered_rank.pct = false;
                        } else {
                            return std::unexpected(
                                LowerError{.message = "rank(): pct must be Bool"});
                        }
                    } else {
                        return std::unexpected(LowerError{.message = "rank(): pct must be Bool"});
                    }
                } else {
                    return std::unexpected(LowerError{
                        .message = "rank(): unknown named argument '" + narg.name + "'"});
                }
            }
            return ir::Expr{.node = std::move(lowered_rank)};
        }
        if (std::holds_alternative<ArrayLiteralExpr>(expr.node)) {
            return std::unexpected(LowerError{
                .message = "a list literal is only valid as a Table column, a let-bound list, or "
                           "the argument of an extern's Series<T> parameter where a whole value "
                           "is expected"});
        }
        return std::unexpected(LowerError{.message = "unsupported expression"});
    }

    auto lower_aggregate(const ByClause* by, const std::vector<Field>& select_fields,
                         ir::NodePtr child) -> std::expected<ir::NodePtr, LowerError> {
        std::vector<ir::ColumnRef> group_by;
        std::vector<ir::FieldSpec> preagg_updates;
        if (by != nullptr) {
            auto group_by_result = lower_group_by(*by);
            if (!group_by_result.has_value()) {
                return std::unexpected(group_by_result.error());
            }
            group_by = std::move(group_by_result->keys);
            preagg_updates = std::move(group_by_result->preagg_updates);
        }

        robin_hood::unordered_map<std::string, bool> group_keys;
        for (const auto& key : group_by) {
            group_keys.emplace(key.name, true);
        }

        std::vector<ir::AggSpec> aggs;
        std::vector<ir::FieldSpec> updates;
        std::vector<std::string> final_columns;
        robin_hood::unordered_map<std::string, bool> temp_columns;
        std::size_t temp_counter = 0;

        robin_hood::unordered_set<std::string> temp_names;
        auto make_temp = [&] -> std::string {
            auto name = "_agg" + std::to_string(temp_counter++);
            temp_names.insert(name);
            return name;
        };

        std::function<const IdentifierExpr*(const Expr&)> extract_column_ident;
        extract_column_ident = [&](const Expr& expr) -> const IdentifierExpr* {
            if (const auto* ident = std::get_if<IdentifierExpr>(&expr.node)) {
                // `^name` never names a column, so it takes the general path
                // below: the scalar is broadcast into a temporary the
                // aggregate then reads.
                return ident->lexical ? nullptr : ident;
            }
            if (const auto* group = std::get_if<GroupExpr>(&expr.node)) {
                return extract_column_ident(*group->expr);
            }
            return nullptr;
        };

        auto expr_contains_aggregate = [this](const Expr& expr) -> bool {
            return expr_contains_builtin_aggregate(expr);
        };

        auto lower_agg_arg = [&](const Expr& expr) -> std::expected<std::string, LowerError> {
            if (const auto* ident = extract_column_ident(expr)) {
                return ident->name;
            }
            if (expr_contains_aggregate(expr)) {
                return std::unexpected(
                    LowerError{.message = "nested aggregate function calls are not allowed"});
            }
            auto lowered = lower_expr_to_ir(expr);
            if (!lowered.has_value()) {
                return std::unexpected(lowered.error());
            }
            std::string alias = make_temp();
            preagg_updates.push_back(ir::FieldSpec{
                .alias = alias,
                .expr = std::move(lowered.value()),
            });
            temp_columns[alias] = true;
            return alias;
        };

        std::function<std::expected<ir::Expr, LowerError>(const Expr&)> lower_agg_expr;
        lower_agg_expr = [&](const Expr& expr) -> std::expected<ir::Expr, LowerError> {
            if (const auto* ident = std::get_if<IdentifierExpr>(&expr.node)) {
                // `^name` is a lexical scalar, not a column, so it is constant
                // within a group and needs no aggregate.
                if (ident->lexical) {
                    return ir::Expr{.node = ir::ColumnRef{.name = ident->name, .lexical = true}};
                }
                if (group_keys.contains(ident->name)) {
                    return ir::Expr{.node = ir::ColumnRef{.name = ident->name}};
                }
                return std::unexpected(LowerError{
                    .message = "non-aggregate column in aggregate expression: " + ident->name,
                });
            }
            if (auto member = lower_is_in(expr, lower_agg_expr)) {
                return std::move(*member);
            }
            if (auto null_test = lower_null_test(expr, lower_agg_expr)) {
                return std::move(*null_test);
            }
            if (const auto* call = std::get_if<CallExpr>(&expr.node)) {
                auto func = ir::aggregate_func(call->callee);
                if (!func.has_value()) {
                    // Aggregate UDF: inline the body with parameters substituted
                    // by the argument expressions, then re-lower in this same
                    // aggregate-expression context. The inlined body's built-in
                    // aggregate calls (sum, mean, ...) are handled by the
                    // recursive descent below.
                    if (const Expr* body = aggregate_udf_body(call->callee)) {
                        if (!inlining_active_.insert(call->callee).second) {
                            return std::unexpected(
                                LowerError{.message = "recursive aggregate function '" +
                                                      call->callee + "' cannot be inlined"});
                        }
                        auto inlined = inline_agg_udf_body(*call);
                        (void)body;
                        if (!inlined.has_value()) {
                            inlining_active_.erase(call->callee);
                            return std::unexpected(inlined.error());
                        }
                        auto result = lower_agg_expr(*inlined.value());
                        inlining_active_.erase(call->callee);
                        return result;
                    }
                    // Generic scalar call wrapping aggregate result(s): lower
                    // each argument in agg-expression context (so any nested
                    // aggregate calls reduce to AggSpec column refs) and emit
                    // the call as a post-aggregate scalar expression in the
                    // trailing update.
                    ir::CallExpr lowered_call;
                    lowered_call.callee = call->callee;
                    lowered_call.args.reserve(call->args.size());
                    for (const auto& arg : call->args) {
                        auto lowered_arg = lower_agg_expr(*arg);
                        if (!lowered_arg.has_value()) {
                            return std::unexpected(lowered_arg.error());
                        }
                        lowered_call.args.push_back(
                            ir::make_expr_ptr(std::move(lowered_arg.value())));
                    }
                    lowered_call.named_args.reserve(call->named_args.size());
                    for (const auto& narg : call->named_args) {
                        auto lowered_val = lower_agg_expr(*narg.value);
                        if (!lowered_val.has_value()) {
                            return std::unexpected(lowered_val.error());
                        }
                        lowered_call.named_args.push_back(ir::NamedArg{
                            .name = narg.name,
                            .value = ir::make_expr_ptr(std::move(lowered_val.value()))});
                    }
                    return ir::Expr{.node = std::move(lowered_call)};
                }
                const std::string alias = make_temp();
                if (call->callee == "count") {
                    if (call->args.size() > 1) {
                        return std::unexpected(LowerError{
                            .message = "count() takes at most one argument: count() counts rows, "
                                       "count(col) counts non-null values"});
                    }
                    if (call->args.empty()) {
                        aggs.push_back(ir::AggSpec{
                            .func = func.value(),
                            .column = ir::ColumnRef{.name = ""},
                            .alias = alias,
                        });
                        temp_columns[alias] = true;
                        return ir::Expr{.node = ir::ColumnRef{.name = alias}};
                    }
                    const auto* ident = extract_column_ident(*call->args[0]);
                    if (ident == nullptr) {
                        return std::unexpected(LowerError{
                            .message = "count(): argument must be a column name (count(col) counts "
                                       "its non-null values)"});
                    }
                    const std::string flag = make_temp();
                    preagg_updates.push_back(make_count_flag_field(ident->name, flag));
                    temp_columns[flag] = true;
                    aggs.push_back(ir::AggSpec{
                        .func = ir::AggFunc::Sum,
                        .column = ir::ColumnRef{.name = flag},
                        .alias = alias,
                    });
                    temp_columns[alias] = true;
                    return ir::Expr{.node = ir::ColumnRef{.name = alias}};
                }
                if (call->callee == "ewma") {
                    if (call->args.size() != 2) {
                        return std::unexpected(LowerError{
                            .message = "ewma() takes two arguments: ewma(column, alpha)"});
                    }
                    auto column_name = lower_agg_arg(*call->args[0]);
                    if (!column_name.has_value()) {
                        return std::unexpected(column_name.error());
                    }
                    double alpha = 0.0;
                    if (const auto* lit = std::get_if<LiteralExpr>(&call->args[1]->node)) {
                        if (const auto* dv = std::get_if<double>(&lit->value)) {
                            alpha = *dv;
                        } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                            alpha = static_cast<double>(*iv);
                        } else {
                            return std::unexpected(LowerError{
                                .message =
                                    "second argument of ewma() must be a numeric literal (alpha)"});
                        }
                    } else {
                        return std::unexpected(LowerError{
                            .message =
                                "second argument of ewma() must be a numeric literal (alpha)"});
                    }
                    aggs.push_back(ir::AggSpec{
                        .func = func.value(),
                        .column = ir::ColumnRef{.name = std::move(column_name.value())},
                        .alias = alias,
                        .param = alpha,
                    });
                    temp_columns[alias] = true;
                    return ir::Expr{.node = ir::ColumnRef{.name = alias}};
                }
                if (call->callee == "quantile") {
                    if (call->args.size() != 2) {
                        return std::unexpected(LowerError{
                            .message = "quantile() takes two arguments: quantile(column, p)"});
                    }
                    auto column_name = lower_agg_arg(*call->args[0]);
                    if (!column_name.has_value()) {
                        return std::unexpected(column_name.error());
                    }
                    double p = 0.0;
                    if (const auto* lit = std::get_if<LiteralExpr>(&call->args[1]->node)) {
                        if (const auto* dv = std::get_if<double>(&lit->value)) {
                            p = *dv;
                        } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                            p = static_cast<double>(*iv);
                        } else {
                            return std::unexpected(LowerError{
                                .message =
                                    "second argument of quantile() must be a numeric literal (p)"});
                        }
                    } else {
                        return std::unexpected(LowerError{
                            .message =
                                "second argument of quantile() must be a numeric literal (p)"});
                    }
                    aggs.push_back(ir::AggSpec{
                        .func = func.value(),
                        .column = ir::ColumnRef{.name = std::move(column_name.value())},
                        .alias = alias,
                        .param = p,
                    });
                    temp_columns[alias] = true;
                    return ir::Expr{.node = ir::ColumnRef{.name = alias}};
                }
                if (ir::agg_is_paired(func.value()) || func.value() == ir::AggFunc::JoinText) {
                    auto spec = func.value() == ir::AggFunc::JoinText
                                    ? lower_join_text(*call, alias, lower_agg_arg)
                                    : lower_paired_agg(*call, func.value(), alias, lower_agg_arg);
                    if (!spec.has_value()) {
                        return std::unexpected(spec.error());
                    }
                    aggs.push_back(std::move(*spec));
                    temp_columns[alias] = true;
                    return ir::Expr{.node = ir::ColumnRef{.name = alias}};
                }
                if (call->args.size() != 1) {
                    return std::unexpected(
                        LowerError{.message = "aggregate functions take one argument"});
                }
                auto column_name = lower_agg_arg(*call->args[0]);
                if (!column_name.has_value()) {
                    return std::unexpected(column_name.error());
                }
                // The same aggregate of the same column, already computed into
                // a temporary by an earlier expression, is read from there:
                // `volume = sum(qty)` and `vwap = sum(p * qty) / sum(qty)`
                // need one pass over `qty`, not two.
                if (!temp_columns.contains(*column_name)) {
                    const auto same = std::ranges::find_if(aggs, [&](const ir::AggSpec& spec) {
                        return spec.func == func.value() && spec.column.name == *column_name &&
                               !spec.column.lexical && spec.paired.name.empty() &&
                               spec.param == 0.0 && temp_columns.contains(spec.alias);
                    });
                    if (same != aggs.end()) {
                        return ir::Expr{.node = ir::ColumnRef{.name = same->alias}};
                    }
                }
                aggs.push_back(ir::AggSpec{
                    .func = func.value(),
                    .column = ir::ColumnRef{.name = std::move(column_name.value())},
                    .alias = alias,
                });
                temp_columns[alias] = true;
                return ir::Expr{.node = ir::ColumnRef{.name = alias}};
            }
            if (auto structural = lower_structural(expr, lower_agg_expr)) {
                return std::move(*structural);
            }
            return std::unexpected(LowerError{.message = "unsupported aggregate expression"});
        };

        for (const auto& field : select_fields) {
            if (field.expr == nullptr) {
                if (!group_keys.contains(field.name)) {
                    return std::unexpected(LowerError{
                        .message = "non-aggregate column in aggregate select: " + field.name,
                    });
                }
                final_columns.push_back(field.name);
                continue;
            }

            if (const auto* call = std::get_if<CallExpr>(&field.expr->node)) {
                auto func = ir::aggregate_func(call->callee);
                if (func.has_value()) {
                    if (call->callee == "count") {
                        if (call->args.size() > 1) {
                            return std::unexpected(LowerError{
                                .message =
                                    "count() takes at most one argument: count() counts rows, "
                                    "count(col) counts non-null values"});
                        }
                        if (call->args.empty()) {
                            aggs.push_back(ir::AggSpec{
                                .func = func.value(),
                                .column = ir::ColumnRef{.name = ""},
                                .alias = field.name,
                            });
                            final_columns.push_back(field.name);
                            continue;
                        }
                        const auto* ident = extract_column_ident(*call->args[0]);
                        if (ident == nullptr) {
                            return std::unexpected(LowerError{
                                .message =
                                    "count(): argument must be a column name (count(col) counts "
                                    "its non-null values)"});
                        }
                        const std::string flag = make_temp();
                        preagg_updates.push_back(make_count_flag_field(ident->name, flag));
                        temp_columns[flag] = true;
                        aggs.push_back(ir::AggSpec{
                            .func = ir::AggFunc::Sum,
                            .column = ir::ColumnRef{.name = flag},
                            .alias = field.name,
                        });
                        final_columns.push_back(field.name);
                        continue;
                    }
                    if (call->callee == "ewma") {
                        if (call->args.size() != 2) {
                            return std::unexpected(LowerError{
                                .message = "ewma() takes two arguments: ewma(column, alpha)"});
                        }
                        auto column_name = lower_agg_arg(*call->args[0]);
                        if (!column_name.has_value()) {
                            return std::unexpected(column_name.error());
                        }
                        double alpha = 0.0;
                        if (const auto* lit = std::get_if<LiteralExpr>(&call->args[1]->node)) {
                            if (const auto* dv = std::get_if<double>(&lit->value)) {
                                alpha = *dv;
                            } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                                alpha = static_cast<double>(*iv);
                            } else {
                                return std::unexpected(LowerError{
                                    .message = "second argument of ewma() must be a numeric "
                                               "literal (alpha)"});
                            }
                        } else {
                            return std::unexpected(
                                LowerError{.message = "second argument of ewma() must be a "
                                                      "numeric literal (alpha)"});
                        }
                        aggs.push_back(ir::AggSpec{
                            .func = func.value(),
                            .column = ir::ColumnRef{.name = std::move(column_name.value())},
                            .alias = field.name,
                            .param = alpha,
                        });
                        final_columns.push_back(field.name);
                        continue;
                    }
                    if (call->callee == "quantile") {
                        if (call->args.size() != 2) {
                            return std::unexpected(LowerError{
                                .message = "quantile() takes two arguments: quantile(column, p)"});
                        }
                        auto column_name = lower_agg_arg(*call->args[0]);
                        if (!column_name.has_value()) {
                            return std::unexpected(column_name.error());
                        }
                        double p = 0.0;
                        if (const auto* lit = std::get_if<LiteralExpr>(&call->args[1]->node)) {
                            if (const auto* dv = std::get_if<double>(&lit->value)) {
                                p = *dv;
                            } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                                p = static_cast<double>(*iv);
                            } else {
                                return std::unexpected(LowerError{
                                    .message = "second argument of quantile() must be a numeric "
                                               "literal (p)"});
                            }
                        } else {
                            return std::unexpected(
                                LowerError{.message = "second argument of quantile() must be a "
                                                      "numeric literal (p)"});
                        }
                        aggs.push_back(ir::AggSpec{
                            .func = func.value(),
                            .column = ir::ColumnRef{.name = std::move(column_name.value())},
                            .alias = field.name,
                            .param = p,
                        });
                        final_columns.push_back(field.name);
                        continue;
                    }
                    if (ir::agg_is_paired(func.value()) || func.value() == ir::AggFunc::JoinText) {
                        auto spec =
                            func.value() == ir::AggFunc::JoinText
                                ? lower_join_text(*call, field.name, lower_agg_arg)
                                : lower_paired_agg(*call, func.value(), field.name, lower_agg_arg);
                        if (!spec.has_value()) {
                            return std::unexpected(spec.error());
                        }
                        aggs.push_back(std::move(*spec));
                        final_columns.push_back(field.name);
                        continue;
                    }
                    if (call->args.size() != 1) {
                        return std::unexpected(
                            LowerError{.message = "aggregate functions take one argument"});
                    }
                    auto column_name = lower_agg_arg(*call->args[0]);
                    if (!column_name.has_value()) {
                        return std::unexpected(column_name.error());
                    }
                    aggs.push_back(ir::AggSpec{
                        .func = func.value(),
                        .column = ir::ColumnRef{.name = std::move(column_name.value())},
                        .alias = field.name,
                    });
                    final_columns.push_back(field.name);
                    continue;
                }
            }

            auto expr_ir = lower_agg_expr(*field.expr);
            if (!expr_ir.has_value()) {
                return std::unexpected(expr_ir.error());
            }
            updates.push_back(ir::FieldSpec{
                .alias = field.name,
                .expr = std::move(expr_ir.value()),
            });
            final_columns.push_back(field.name);
        }

        // An aggregate whose select field wraps its aggregates in an expression
        // (`sum(x) / 7.0`) computes them into `_aggN` temps and combines those in
        // a trailing update. Those temps are internal, so the result has to be
        // projected back to what the select actually named. Decide that here:
        // both `updates` and `group_by` are moved from below, and reading
        // `updates` after its move is what used to leak `_aggN` to the caller.
        const bool needs_project = !updates.empty();
        std::vector<std::string> group_by_names;
        group_by_names.reserve(group_by.size());
        for (const auto& key : group_by) {
            group_by_names.push_back(key.name);
        }

        ir::NodePtr node = std::move(child);
        if (!preagg_updates.empty()) {
            auto preagg = builder_.update(std::move(preagg_updates));
            preagg->add_child(std::move(node));
            node = std::move(preagg);
        }

        // Provenance is recorded, not read off a spelling: a user's column
        // may be named like a temporary.
        for (auto& spec : aggs) {
            spec.temporary = temp_names.contains(spec.alias);
        }
        auto aggregate = builder_.aggregate(std::move(group_by), std::move(aggs));
        aggregate->add_child(std::move(node));
        node = std::move(aggregate);
        if (needs_project) {
            auto update = builder_.update(std::move(updates));
            update->add_child(std::move(node));
            node = std::move(update);
        }

        if (needs_project) {
            // The group keys survive the projection whether or not the select
            // named them, and they come first — the same shape an aggregate with
            // no trailing update produces.
            std::vector<ir::ColumnRef> columns;
            columns.reserve(group_by_names.size() + final_columns.size());
            for (const auto& key : group_by_names) {
                if (std::ranges::find(final_columns, key) == final_columns.end()) {
                    columns.push_back(ir::ColumnRef{.name = key});
                }
            }
            for (const auto& name : final_columns) {
                columns.push_back(ir::ColumnRef{.name = name});
            }
            auto project = builder_.project(std::move(columns));
            project->add_child(std::move(node));
            node = std::move(project);
        }

        return node;
    }

    /// If `name` is a user function with at least one `Series<T>` parameter
    /// (any other parameters must be scalar), whose return type is a scalar,
    /// whose body is inlinable (zero or more `let` bindings followed by a
    /// single expression), and whose trailing expression (or any `let` rhs)
    /// contains at least one built-in aggregate call, returns the trailing
    /// expression. This is the inference rule that distinguishes an aggregate
    /// UDF from an ordinary scalar UDF (SPEC.md; retired plan at
    /// `git show dd03e687:plans/done/aggregate-udf-plan.md`).
    [[nodiscard]] auto aggregate_udf_body(const std::string& name) const -> const Expr* {
        const auto it = functions_.find(name);
        if (it == functions_.end()) {
            return nullptr;
        }
        const FunctionDecl& fn = *it->second;
        if (fn.return_type.kind != Type::Kind::Scalar) {
            return nullptr;
        }
        if (fn.params.empty()) {
            return nullptr;
        }
        bool has_series = false;
        for (const auto& p : fn.params) {
            if (p.type.kind == Type::Kind::Series) {
                has_series = true;
            } else if (p.type.kind != Type::Kind::Scalar) {
                return nullptr;
            }
        }
        if (!has_series) {
            return nullptr;
        }
        auto shape = inlinable_body_shape(fn);
        if (!shape.has_value()) {
            return nullptr;
        }
        // The aggregate may live in a `let` rhs (e.g. `let total = sum(p)`)
        // rather than the trailing expression, so check both.
        const bool let_has_agg = std::ranges::any_of(shape->lets, [&](const LetStmt* l) {
            return expr_contains_builtin_aggregate(*l->value);
        });
        if (!let_has_agg && !expr_contains_builtin_aggregate(*shape->final_expr)) {
            return nullptr;
        }
        return shape->final_expr;
    }

    [[nodiscard]] auto expr_contains_builtin_aggregate(const Expr& expr) const -> bool {
        if (const auto* call = std::get_if<CallExpr>(&expr.node)) {
            if (ir::aggregate_func(call->callee).has_value()) {
                return true;
            }
            // A call to a UDF recognised as an aggregate UDF should propagate
            // "contains aggregate" to its callers (otherwise a body shaped
            // like `let total = sum(p); total;` would not be detected because
            // the trailing expression itself has no aggregate call).
            if (aggregate_udf_body(call->callee) != nullptr) {
                return true;
            }
        }
        bool found = false;
        for_each_row_child(expr, [&](const Expr& child) {
            found = found || expr_contains_builtin_aggregate(child);
        });
        return found;
    }

    /// Why a `select` + `by` with no aggregate field is an error: each field
    /// is a group key (one row per group is then `distinct`) or a per-row
    /// expression (which is what `update ..., by` computes). Only called once
    /// `select_has_aggregate` has said no field aggregates.
    [[nodiscard]] static auto check_grouped_select_fields(const ByClause& by,
                                                          const std::vector<Field>& fields)
        -> std::optional<LowerError> {
        const auto is_group_key = [&](const Field& field) {
            std::string_view column = field.name;
            if (field.expr != nullptr) {
                const auto* ident = std::get_if<IdentifierExpr>(&field.expr->node);
                if (ident == nullptr || ident->lexical) {
                    return false;
                }
                column = ident->name;
            }
            return std::ranges::any_of(by.keys,
                                       [&](const Field& key) { return key.name == column; });
        };
        for (const auto& field : fields) {
            if (!is_group_key(field)) {
                return LowerError{
                    .message =
                        "select with by returns one row per group, so each field must be "
                        "an aggregate or a group key, and '" +
                        field.name +
                        "' is neither. To compute it for every row within its group, "
                        "use update instead: `update { " +
                        field.name + " = ... }, by ...`"};
            }
        }
        return LowerError{.message =
                              "select with by but no aggregate: for one row per group "
                              "of the keys, use distinct { ... } without by"};
    }

    [[nodiscard]] auto select_has_aggregate(const std::vector<Field>& fields) const -> bool {
        return std::ranges::any_of(fields, [&](const auto& field) {
            return field.expr != nullptr && expr_contains_builtin_aggregate(*field.expr);
        });
    }

    // Inside a `window` block, aggregate calls are windowed: rewrite each
    // recognised aggregate (`max`, `first`, …) to its `rolling_*` counterpart in
    // place. Idempotent — a `rolling_*` callee is not itself an aggregate name —
    // so it is safe even if the same AST is lowered more than once.
    void rewrite_aggregates_to_rolling(Expr& expr) const {
        if (auto* call = std::get_if<CallExpr>(&expr.node);
            call != nullptr && ir::aggregate_func(call->callee).has_value()) {
            call->callee = "rolling_" + call->callee;
        }
        for_each_row_child(expr, [&](Expr& child) { rewrite_aggregates_to_rolling(child); });
    }

    /// `group_keys`: the `by` keys. Resample emits them (after the time index)
    /// whatever `select` lists, so a bare field naming one is already there.
    auto lower_resample_aggs(const SelectClause& select,
                             const std::vector<ir::ColumnRef>& group_keys)
        -> std::expected<LoweredAggList, LowerError> {
        LoweredAggList lowered;
        std::size_t temp_counter = 0;

        robin_hood::unordered_set<std::string> temp_names;
        auto make_temp = [&] -> std::string {
            auto name = "_agg" + std::to_string(temp_counter++);
            temp_names.insert(name);
            return name;
        };

        std::function<const IdentifierExpr*(const Expr&)> extract_column_ident;
        extract_column_ident = [&](const Expr& expr) -> const IdentifierExpr* {
            if (const auto* ident = std::get_if<IdentifierExpr>(&expr.node)) {
                // `^name` never names a column, so it takes the general path
                // below: the scalar is broadcast into a temporary the
                // aggregate then reads.
                return ident->lexical ? nullptr : ident;
            }
            if (const auto* group = std::get_if<GroupExpr>(&expr.node)) {
                return extract_column_ident(*group->expr);
            }
            return nullptr;
        };

        auto expr_contains_aggregate = [this](const Expr& expr) -> bool {
            return expr_contains_builtin_aggregate(expr);
        };

        auto lower_agg_arg = [&](const Expr& expr) -> std::expected<std::string, LowerError> {
            if (const auto* ident = extract_column_ident(expr)) {
                return ident->name;
            }
            if (expr_contains_aggregate(expr)) {
                return std::unexpected(
                    LowerError{.message = "nested aggregate function calls are not allowed"});
            }
            auto lowered_expr = lower_expr_to_ir(expr);
            if (!lowered_expr.has_value()) {
                return std::unexpected(lowered_expr.error());
            }
            std::string alias = make_temp();
            lowered.preagg_updates.push_back(ir::FieldSpec{
                .alias = alias,
                .expr = std::move(lowered_expr.value()),
            });
            return alias;
        };

        std::function<std::expected<ir::Expr, LowerError>(const Expr&)> lower_agg_expr;
        lower_agg_expr = [&](const Expr& expr) -> std::expected<ir::Expr, LowerError> {
            if (auto member = lower_is_in(expr, lower_agg_expr)) {
                return std::move(*member);
            }
            if (auto null_test = lower_null_test(expr, lower_agg_expr)) {
                return std::move(*null_test);
            }
            if (auto structural = lower_structural(expr, lower_agg_expr)) {
                return std::move(*structural);
            }
            const auto* call = std::get_if<CallExpr>(&expr.node);
            if (call != nullptr && !ir::aggregate_func(call->callee).has_value() &&
                call->named_args.empty()) {
                // A scalar call over aggregate results (`coalesce(min(x), 0)`,
                // which `default =` is): its arguments lowered here too.
                ir::CallExpr lowered_call{.callee = call->callee, .args = {}, .named_args = {}};
                for (const auto& arg : call->args) {
                    auto lowered_arg = lower_agg_expr(*arg);
                    if (!lowered_arg) {
                        return std::unexpected(lowered_arg.error());
                    }
                    lowered_call.args.push_back(ir::make_expr_ptr(std::move(*lowered_arg)));
                }
                return ir::Expr{.node = std::move(lowered_call)};
            }
            if (call == nullptr || !ir::aggregate_func(call->callee).has_value()) {
                return std::unexpected(
                    LowerError{.message = "resample select: each field must be an expression over "
                                          "aggregate calls, scalar calls and literals"});
            }
            const auto func = *ir::aggregate_func(call->callee);
            const std::string alias = make_temp();
            if (call->callee == "count" && call->args.empty()) {
                lowered.aggs.push_back(
                    ir::AggSpec{.func = func, .column = {.name = ""}, .alias = alias});
            } else if (ir::agg_is_paired(func) || func == ir::AggFunc::JoinText) {
                auto spec = func == ir::AggFunc::JoinText
                                ? lower_join_text(*call, alias, lower_agg_arg)
                                : lower_paired_agg(*call, func, alias, lower_agg_arg);
                if (!spec)
                    return std::unexpected(spec.error());
                lowered.aggs.push_back(std::move(*spec));
            } else {
                if (call->args.size() != 1) {
                    return std::unexpected(
                        LowerError{.message = "aggregate functions take one argument"});
                }
                auto column = lower_agg_arg(*call->args[0]);
                if (!column)
                    return std::unexpected(column.error());
                lowered.aggs.push_back(ir::AggSpec{
                    .func = func, .column = {.name = std::move(*column)}, .alias = alias});
            }
            return ir::Expr{.node = ir::ColumnRef{.name = alias}};
        };

        for (const auto& field : select.fields) {
            if (field.expr == nullptr) {
                if (std::ranges::any_of(group_keys, [&](const ir::ColumnRef& key) {
                        return key.name == field.name;
                    })) {
                    continue;
                }
                return std::unexpected(
                    LowerError{.message = "resample select: bare column reference not supported — "
                                          "use an aggregate function or a `by` key"});
            }
            lowered.final_columns.push_back(field.name);
            const auto* call = std::get_if<CallExpr>(&field.expr->node);
            if (call == nullptr || !ir::aggregate_func(call->callee).has_value()) {
                auto expr = lower_agg_expr(*field.expr);
                if (!expr)
                    return std::unexpected(expr.error());
                lowered.postagg_updates.push_back(
                    ir::FieldSpec{.alias = field.name, .expr = std::move(*expr)});
                continue;
            }
            auto func = ir::aggregate_func(call->callee);
            if (!func.has_value()) {
                return std::unexpected(LowerError{
                    .message = "resample select: unknown aggregate function: " + call->callee});
            }
            if (call->callee == "count") {
                if (call->args.size() > 1) {
                    return std::unexpected(LowerError{
                        .message = "count() takes at most one argument: count() counts rows, "
                                   "count(col) counts non-null values"});
                }
                if (call->args.empty()) {
                    lowered.aggs.push_back(ir::AggSpec{
                        .func = func.value(), .column = {.name = ""}, .alias = field.name});
                    continue;
                }
                const auto* ident = extract_column_ident(*call->args[0]);
                if (ident == nullptr) {
                    return std::unexpected(LowerError{
                        .message = "count(): argument must be a column name (count(col) counts "
                                   "its non-null values)"});
                }
                const std::string flag = make_temp();
                lowered.preagg_updates.push_back(make_count_flag_field(ident->name, flag));
                lowered.aggs.push_back(ir::AggSpec{
                    .func = ir::AggFunc::Sum, .column = {.name = flag}, .alias = field.name});
                continue;
            }
            if (call->callee == "ewma") {
                if (call->args.size() != 2)
                    return std::unexpected(
                        LowerError{.message = "ewma() takes two arguments: ewma(column, alpha)"});
                auto column_name = lower_agg_arg(*call->args[0]);
                if (!column_name.has_value())
                    return std::unexpected(column_name.error());
                double alpha = 0.0;
                if (const auto* lit = std::get_if<LiteralExpr>(&call->args[1]->node)) {
                    if (const auto* dv = std::get_if<double>(&lit->value)) {
                        alpha = *dv;
                    } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                        alpha = static_cast<double>(*iv);
                    } else {
                        return std::unexpected(LowerError{
                            .message =
                                "second argument of ewma() must be a numeric literal (alpha)"});
                    }
                } else {
                    return std::unexpected(LowerError{
                        .message = "second argument of ewma() must be a numeric literal (alpha)"});
                }
                lowered.aggs.push_back(
                    ir::AggSpec{.func = func.value(),
                                .column = {.name = std::move(column_name.value())},
                                .alias = field.name,
                                .param = alpha});
                continue;
            }
            if (call->callee == "quantile") {
                if (call->args.size() != 2)
                    return std::unexpected(LowerError{
                        .message = "quantile() takes two arguments: quantile(column, p)"});
                auto column_name = lower_agg_arg(*call->args[0]);
                if (!column_name.has_value())
                    return std::unexpected(column_name.error());
                double p = 0.0;
                if (const auto* lit = std::get_if<LiteralExpr>(&call->args[1]->node)) {
                    if (const auto* dv = std::get_if<double>(&lit->value)) {
                        p = *dv;
                    } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                        p = static_cast<double>(*iv);
                    } else {
                        return std::unexpected(LowerError{
                            .message =
                                "second argument of quantile() must be a numeric literal (p)"});
                    }
                } else {
                    return std::unexpected(LowerError{
                        .message = "second argument of quantile() must be a numeric literal (p)"});
                }
                lowered.aggs.push_back(
                    ir::AggSpec{.func = func.value(),
                                .column = {.name = std::move(column_name.value())},
                                .alias = field.name,
                                .param = p});
                continue;
            }
            if (ir::agg_is_paired(func.value()) || func.value() == ir::AggFunc::JoinText) {
                auto spec = func.value() == ir::AggFunc::JoinText
                                ? lower_join_text(*call, field.name, lower_agg_arg)
                                : lower_paired_agg(*call, func.value(), field.name, lower_agg_arg);
                if (!spec.has_value())
                    return std::unexpected(spec.error());
                lowered.aggs.push_back(std::move(*spec));
                continue;
            }
            if (call->args.size() != 1)
                return std::unexpected(
                    LowerError{.message = "aggregate functions take one argument"});
            auto column_name = lower_agg_arg(*call->args[0]);
            if (!column_name.has_value())
                return std::unexpected(column_name.error());
            lowered.aggs.push_back(ir::AggSpec{.func = func.value(),
                                               .column = {.name = std::move(column_name.value())},
                                               .alias = field.name});
        }
        for (auto& spec : lowered.aggs) {
            spec.temporary = temp_names.contains(spec.alias);
        }
        return lowered;
    }

    struct LoweredGroupBy {
        std::vector<ir::ColumnRef> keys;
        std::vector<ir::FieldSpec> preagg_updates;
    };

    /// Lower a `by { ... }` clause. Bare keys (`by x`) become `ColumnRef`s.
    /// Computed keys (`by { hour = hour(ts) }`) lower the expression and
    /// emit a `FieldSpec` in `preagg_updates`; the caller is responsible for
    /// materializing those as an `update` node upstream of the aggregate /
    /// grouping operator. Callers that don't yet support pre-update injection
    /// should call `lower_group_by_bare_only` instead.
    auto lower_group_by(const ByClause& by) -> std::expected<LoweredGroupBy, LowerError> {
        LoweredGroupBy out;
        out.keys.reserve(by.keys.size());
        for (const auto& field : by.keys) {
            if (field.expr != nullptr) {
                auto lowered = lower_expr_to_ir(*field.expr);
                if (!lowered.has_value()) {
                    return std::unexpected(lowered.error());
                }
                out.preagg_updates.push_back(
                    ir::FieldSpec{.alias = field.name, .expr = std::move(lowered.value())});
            }
            out.keys.push_back(ir::ColumnRef{.name = field.name});
        }
        return out;
    }

    /// Wrapper for call sites that don't yet support pre-update injection:
    /// rejects computed keys with a workaround hint and returns bare names.
    auto lower_group_by_bare_only(const ByClause& by, std::string_view context)
        -> std::expected<std::vector<ir::ColumnRef>, LowerError> {
        auto lowered = lower_group_by(by);
        if (!lowered.has_value()) {
            return std::unexpected(lowered.error());
        }
        if (!lowered->preagg_updates.empty()) {
            return std::unexpected(
                LowerError{.message = std::string{"computed group keys are not yet supported in "} +
                                      std::string{context} +
                                      "; materialize the key with [update { name = expr }] first"});
        }
        return std::move(lowered->keys);
    }

    static auto lower_literal(const LiteralExpr& literal)
        -> std::expected<std::variant<std::int64_t, double, bool, std::string, Date, Timestamp>,
                         LowerError> {
        if (const auto* int_value = std::get_if<std::int64_t>(&literal.value)) {
            return *int_value;
        }
        if (const auto* double_value = std::get_if<double>(&literal.value)) {
            return *double_value;
        }
        if (const auto* bool_value = std::get_if<bool>(&literal.value)) {
            return *bool_value;
        }
        if (const auto* str_value = std::get_if<std::string>(&literal.value)) {
            return *str_value;
        }
        if (const auto* date_value = std::get_if<Date>(&literal.value)) {
            return *date_value;
        }
        if (const auto* ts_value = std::get_if<Timestamp>(&literal.value)) {
            return *ts_value;
        }
        return std::unexpected(LowerError{.message = "literal type not supported in filter"});
    }

    static auto parse_duration(std::string_view text) -> std::expected<ir::Duration, LowerError> {
        if (text.size() < 2) {
            return std::unexpected(LowerError{.message = "invalid duration literal"});
        }
        std::size_t unit_pos = 0;
        while (unit_pos < text.size() &&
               std::isdigit(static_cast<unsigned char>(text[unit_pos])) != 0) {
            unit_pos += 1;
        }
        if (unit_pos == 0 || unit_pos == text.size()) {
            return std::unexpected(LowerError{.message = "invalid duration literal"});
        }
        const auto number_part = text.substr(0, unit_pos);
        const auto unit_part = text.substr(unit_pos);
        std::uint64_t value = 0;
        const auto result =
            std::from_chars(number_part.data(), number_part.data() + number_part.size(), value);
        if (result.ec != std::errc()) {
            return std::unexpected(LowerError{.message = "invalid duration literal"});
        }
        const auto out_of_range = [&] {
            return std::unexpected(LowerError{.message = "duration literal out of range: '" +
                                                         std::string(text) + "'"});
        };
        if (unit_part == "mo" || unit_part == "y") {
            // Months and years keep to the calendar (core/time_grid.hpp).
            const std::uint64_t months_per_unit = unit_part == "y" ? 12 : 1;
            constexpr std::uint64_t kMaxMonths =
                std::uint64_t{12} * 285;  // the years a Timestamp spans one way
            if (value > kMaxMonths / months_per_unit) {
                return out_of_range();
            }
            return calendar_months(static_cast<std::int64_t>(value * months_per_unit));
        }
        std::uint64_t multiplier = 0;
        if (unit_part == "ns") {
            multiplier = 1;
        } else if (unit_part == "us") {
            multiplier = 1'000;
        } else if (unit_part == "ms") {
            multiplier = 1'000'000;
        } else if (unit_part == "s") {
            multiplier = 1'000'000'000;
        } else if (unit_part == "m") {
            multiplier = 60ULL * 1'000'000'000;
        } else if (unit_part == "h") {
            multiplier = 60ULL * 60ULL * 1'000'000'000;
        } else if (unit_part == "d") {
            multiplier = 24ULL * 60ULL * 60ULL * 1'000'000'000;
        } else if (unit_part == "w") {
            multiplier = 7ULL * 24ULL * 60ULL * 60ULL * 1'000'000'000;
        } else {
            return std::unexpected(LowerError{.message = "invalid duration literal"});
        }
        if (value >
            static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) / multiplier) {
            return out_of_range();
        }
        return ir::Duration(static_cast<std::int64_t>(value * multiplier));
    }

    static auto is_compare_op(BinaryOp op) -> bool {
        switch (op) {
            case BinaryOp::Eq:
            case BinaryOp::Ne:
            case BinaryOp::Lt:
            case BinaryOp::Le:
            case BinaryOp::Gt:
            case BinaryOp::Ge:
                return true;
            default:
                return false;
        }
    }

    static auto to_compare_op(BinaryOp op) -> ir::CompareOp {
        switch (op) {
            case BinaryOp::Eq:
                return ir::CompareOp::Eq;
            case BinaryOp::Ne:
                return ir::CompareOp::Ne;
            case BinaryOp::Lt:
                return ir::CompareOp::Lt;
            case BinaryOp::Le:
                return ir::CompareOp::Le;
            case BinaryOp::Gt:
                return ir::CompareOp::Gt;
            case BinaryOp::Ge:
                return ir::CompareOp::Ge;
            default:
                return ir::CompareOp::Eq;
        }
    }

    static auto to_arithmetic_op(BinaryOp op) -> std::optional<ir::ArithmeticOp> {
        switch (op) {
            case BinaryOp::Add:
                return ir::ArithmeticOp::Add;
            case BinaryOp::Sub:
                return ir::ArithmeticOp::Sub;
            case BinaryOp::Mul:
                return ir::ArithmeticOp::Mul;
            case BinaryOp::Div:
                return ir::ArithmeticOp::Div;
            case BinaryOp::Mod:
                return ir::ArithmeticOp::Mod;
            default:
                return std::nullopt;
        }
    }

    /// `cov(x, y)` / `corr(x, y)`: two aggregate inputs, each lowered by the
    /// caller's `lower_agg_arg` (a column, or an expression materialized into
    /// a temp column, as for any aggregate).
    template <typename LowerArg>
    static auto lower_paired_agg(const CallExpr& call, ir::AggFunc func, std::string alias,
                                 const LowerArg& lower_agg_arg)
        -> std::expected<ir::AggSpec, LowerError> {
        if (call.args.size() != 2 || !call.named_args.empty()) {
            return std::unexpected(LowerError{
                .message = call.callee + "() takes two arguments: " + call.callee + "(x, y)"});
        }
        auto x = lower_agg_arg(*call.args[0]);
        if (!x.has_value()) {
            return std::unexpected(x.error());
        }
        auto y = lower_agg_arg(*call.args[1]);
        if (!y.has_value()) {
            return std::unexpected(y.error());
        }
        return ir::AggSpec{.func = func,
                           .column = ir::ColumnRef{.name = std::move(*x)},
                           .alias = std::move(alias),
                           .paired = ir::ColumnRef{.name = std::move(*y)}};
    }

    /// `join_text(col, separator)`, its text lowered as for any aggregate.
    template <typename LowerArg>
    static auto lower_join_text(const CallExpr& call, std::string alias,
                                const LowerArg& lower_agg_arg)
        -> std::expected<ir::AggSpec, LowerError> {
        if (call.args.size() != 2 || !call.named_args.empty()) {
            return std::unexpected(LowerError{
                .message = "join_text() takes two arguments: join_text(column, separator)"});
        }
        const auto* literal = std::get_if<LiteralExpr>(&call.args[1]->node);
        const auto* separator =
            literal != nullptr ? std::get_if<std::string>(&literal->value) : nullptr;
        if (separator == nullptr) {
            return std::unexpected(LowerError{
                .message = "second argument of join_text() must be a text literal (separator)"});
        }
        auto column = lower_agg_arg(*call.args[0]);
        if (!column.has_value()) {
            return std::unexpected(column.error());
        }
        return ir::AggSpec{.func = ir::AggFunc::JoinText,
                           .column = ir::ColumnRef{.name = std::move(*column)},
                           .alias = std::move(alias),
                           .separator = *separator};
    }

    /// Recursively walk an IR tree and return true if any node has the given kind.
    static auto contains_node_kind(const ir::Node& node, ir::NodeKind target) -> bool {
        if (node.kind() == target) {
            return true;
        }
        return std::ranges::any_of(node.children(), [target](const auto& child) {
            return contains_node_kind(*child, target);
        });
    }

    /// Walk an IR tree and return the Duration of the first ResampleNode found.
    static auto find_resample_duration(const ir::Node& node) -> std::optional<ir::Duration> {
        if (node.kind() == ir::NodeKind::Resample) {
            return ir::node_cast<ir::ResampleNode>(node).duration();
        }
        for (const auto& child : node.children()) {
            if (auto dur = find_resample_duration(*child)) {
                return dur;
            }
        }
        return std::nullopt;
    }

    /// Lower a `StreamExpr` into a `StreamNode`.
    ///
    /// The transform is lowered as an anonymous block with `ScanNode("__stream_input__")` as
    /// its implicit base.  The stream kind is inferred from the transform IR:
    ///   - ResampleNode present → TimeBucket (emit when bucket boundary crossed)
    ///   - otherwise            → PerRow     (emit on every incoming row)
    auto lower_stream(const StreamExpr& stream) -> LowerResult {
        // --- source ---
        const auto* src_call = std::get_if<CallExpr>(&stream.source->node);
        if (src_call == nullptr) {
            return std::unexpected(
                LowerError{.message = "Stream 'source' must be a function call expression"});
        }
        if (!table_externs_.contains(src_call->callee)) {
            return std::unexpected(
                LowerError{.message = "Stream source '" + src_call->callee +
                                      "' is not a known table-returning extern"});
        }
        std::vector<ir::Expr> source_args;
        if (src_call->named_args.empty()) {
            source_args.reserve(src_call->args.size());
            for (const auto& arg : src_call->args) {
                auto lowered = lower_expr_to_ir(*arg);
                if (!lowered.has_value()) {
                    return std::unexpected(lowered.error());
                }
                source_args.push_back(std::move(lowered.value()));
            }
        } else {
            auto bound = bind_extern_call_args(*src_call);
            if (!bound.has_value()) {
                return std::unexpected(bound.error());
            }
            source_args.reserve(bound.value().size());
            for (std::size_t i = 0; i < bound.value().size(); ++i) {
                auto lowered = lower_extern_arg(src_call->callee, extern_param(src_call->callee, i),
                                                *bound.value()[i]);
                if (!lowered.has_value()) {
                    return std::unexpected(lowered.error());
                }
                source_args.push_back(std::move(lowered.value()));
            }
        }

        // --- sink ---
        if (!sink_externs_.contains(stream.sink_callee)) {
            return std::unexpected(LowerError{.message = "Stream sink '" + stream.sink_callee +
                                                         "' is not a known table-consumer extern"});
        }
        std::vector<ir::Expr> sink_args;
        sink_args.reserve(stream.sink_args.size());
        for (const auto& arg : stream.sink_args) {
            auto lowered = lower_expr_to_ir(*arg);
            if (!lowered.has_value()) {
                return std::unexpected(lowered.error());
            }
            sink_args.push_back(std::move(lowered.value()));
        }

        // --- transform ---
        // Use the two-arg lower_block directly with a synthetic base identifier,
        // avoiding the need to move clauses out of the const StreamExpr.
        Expr base_ident;
        base_ident.node = IdentifierExpr{.name = "__stream_input__"};
        auto transform_ir = lower_block(base_ident, stream.transform);
        if (!transform_ir.has_value()) {
            return transform_ir;
        }

        // --- infer stream kind ---
        ir::StreamKind kind = ir::StreamKind::PerRow;
        ir::Duration bucket_duration{};
        if (contains_node_kind(*transform_ir.value(), ir::NodeKind::Resample)) {
            kind = ir::StreamKind::TimeBucket;
            auto dur = find_resample_duration(*transform_ir.value());
            if (dur.has_value()) {
                bucket_duration = *dur;
            }
        }

        // Build the StreamNode; transform IR is stored as child[0].
        auto node = builder_.stream(src_call->callee, std::move(source_args), stream.sink_callee,
                                    std::move(sink_args), kind, bucket_duration);
        node->add_child(std::move(transform_ir.value()));
        return node;
    }

    ir::Builder builder_;
    robin_hood::unordered_map<std::string, ir::NodePtr>* bindings_ = nullptr;
    // Whole-script binding sharing (lower_script only). A binding referenced
    // from several table positions whose plan contains real computation is
    // moved here instead of into bindings_: later references then lower to a
    // Scan of its name (the bindings_ miss falls through to a scan), and the
    // batch executor materializes each plan exactly once, in order.
    TableRefCounts table_ref_counts_;
    TableRefCounts let_counts_;
    std::vector<SharedBinding> shared_bindings_;
    bool share_repeated_bindings_ = false;
    /// The `bind_once` bindings that may move to a single reader: not those a
    /// sink between the two conflicts with.
    robin_hood::unordered_set<std::string> movable_once_;
    /// See ScriptPlan::shared_lets.
    std::map<std::size_t, std::string> shared_lets_;
    /// Set when a call inlined outside a script read a drawn table twice.
    std::optional<std::string> drawn_twice_;
    /// The externs a plan may call again for a second reader; null when the
    /// caller does not say.
    const std::set<std::string>* repeatable_externs_ = nullptr;
    /// True inside lower_script: a table argument of an extern call becomes a
    /// shared binding at its statement, which only a script has a place to put.
    bool script_mode_ = false;
    /// The statement being lowered, so a synthetic binding made deep inside its
    /// expression lands at the statement's place in the order.
    std::size_t current_position_ = 0;
    /// Names bound to a resource (`let db = adbc::connect(...)`), as of the
    /// statement being lowered.
    robin_hood::unordered_set<std::string> resource_names_;
    std::vector<ResourceStep> resource_steps_;
    /// The script's calls for their effect, in the order they were lowered. A
    /// call nested in another's argument is added here first, so it runs first.
    std::vector<ir::NodePtr> preamble_calls_;
    std::vector<std::size_t> preamble_positions_;
    std::vector<std::optional<CallBind>> preamble_binds_;
    /// Table expressions a later statement replaced as the script's value.
    std::vector<ir::NodePtr> discarded_exprs_;
    /// The tables the program's `scalar(...)` lets and statements read. They are
    /// lowered here to be checked and counted; the scalar layer runs its own.
    std::vector<ir::NodePtr> scalar_read_plans_;
    /// The program's statements whose value is a scalar (`lower_script`'s
    /// `scalar_statements`), and whether the last one is.
    robin_hood::unordered_set<std::size_t> scalar_statements_;
    bool scalar_value_ = false;
    std::size_t synthetic_counter_ = 0;
    std::optional<ResourceFunctions> resource_functions_;
    /// Names bound to a fitted model (`let m = df[model { ... }]`), as of the
    /// statement being lowered.
    robin_hood::unordered_set<std::string> model_names_;
    mutable std::map<std::string, CallableSig> callable_cache_;
    /// The function whose body this lowerer is lowering, or null for the program.
    const FunctionDecl* function_ = nullptr;
    ir::NodePtr return_call_;
    std::optional<ir::Expr> return_expr_;
    robin_hood::unordered_map<std::string, std::vector<std::string>> compile_time_lists_;
    /// `let name = [...]` list literals of the program being lowered, by name: a
    /// `Series<T>` extern argument naming one takes its elements. Borrowed from
    /// the program, which outlives the lowering.
    robin_hood::unordered_map<std::string, const ArrayLiteralExpr*> series_lets_;
    std::function<ir::ValueListPtr(const std::string&)> series_values_;
    robin_hood::unordered_set<std::string> table_externs_;
    robin_hood::unordered_set<std::string> sink_externs_;
    robin_hood::unordered_map<std::string, const ExternDecl*> table_extern_decls_;
    /// Every extern seen by collect_declaration, for its effect declaration.
    robin_hood::unordered_map<std::string, const ExternDecl*> extern_decls_;
    ir::SourceSchemas binding_schemas_;
    robin_hood::unordered_map<std::string, const FunctionDecl*> functions_;
    // Scratch for inlining scalar UDF calls in clause expressions: a stack of
    // parameter substitutions (top = innermost inlined body) and a guard set to
    // reject recursive inlining.
    std::vector<robin_hood::unordered_map<std::string, ir::Expr>> inline_scopes_;
    /// True while lowering a join's `on` predicate, where `left(col)` and
    /// `right(col)` are meaningful. Everywhere else they are an error.
    bool in_join_predicate_ = false;
    robin_hood::unordered_set<std::string> inlining_active_;
    // Serial number for the generated column a `scalar(...)` subquery lands in.
    std::size_t scalar_subquery_count_ = 0;
    /// The outer input that an `exists(...)` inside a filter term joins its
    /// mark onto, while `lower_filter` lowers that term; null elsewhere.
    ir::NodePtr* exists_marks_ = nullptr;
};

}  // namespace

auto lower(const Program& program) -> LowerResult {
    auto effects = analyze_effects(program);
    if (!effects.has_value()) {
        return std::unexpected(LowerError{.message = effects.error().format()});
    }

    robin_hood::unordered_map<std::string, ir::NodePtr> bindings;
    Lowerer lowerer(&bindings);
    auto lowered = lowerer.lower_program(program);
    if (!lowered.has_value()) {
        return lowered;
    }
    // Validate column references against statically known schemas before the
    // optimizer fuses nodes (the pass understands the un-fused operators).
    const auto source_schemas = build_source_schemas(lowerer.table_extern_decls());
    if (auto err = ir::check_column_refs(*lowered.value(), source_schemas)) {
        return std::unexpected(LowerError{.message = *err});
    }
    // Joins are checked here rather than in check_column_refs because the check
    // needs both inputs' schemas, and because a key is more than a reference:
    // the two sides have to agree on type, and the output names have to resolve.
    if (auto err = ir::check_joins(*lowered.value(), source_schemas)) {
        return std::unexpected(LowerError{.message = *err});
    }
    // Schema-aware join pushdown runs before canonicalize: canonicalize is a
    // pure structural rewrite that cannot tell which side of a join produces a
    // column, and its rules expect the un-fused Filter(Join(...)) shape.
    // `on a == b` as a hash join where that means the same thing. Its warnings
    // (equality joins left as nested loops) are reported where queries run.
    *lowered = ir::equality_predicates_to_join_keys(std::move(*lowered), source_schemas).plan;
    *lowered = ir::push_filters_into_joins(std::move(*lowered), source_schemas);
    *lowered = ir::push_semi_joins_down(std::move(*lowered), source_schemas);
    *lowered = ir::reduce_inner_joins_to_semi(std::move(*lowered), source_schemas);

    const auto optimization_context = build_optimization_context(*effects);
    ir::OptimizationStats optimization_stats;
    auto optimized =
        ir::optimize_plan(std::move(*lowered), optimization_context, &optimization_stats);
    // The program's plan is its result, collected whole by the interpreter.
    ir::mark_poison_carrying(*optimized);
    return optimized;
}

auto lower_script(const Program& program, const ir::SourceSchemas& reader_schemas,
                  std::span<const Program* const> prelude, bool assume_unknown_present,
                  std::span<const std::size_t> scalar_statements,
                  const std::set<std::string>* repeatable_externs) -> ScriptPlanResult {
    auto effects = analyze_effects(program);
    if (!effects.has_value()) {
        return std::unexpected(LowerError{.message = effects.error().format()});
    }

    robin_hood::unordered_map<std::string, ir::NodePtr> bindings;
    // reader_schemas lands in binding_schemas_, which source_schemas() overlays,
    // so a reader call site resolves for check_column_refs and -- the point --
    // for the join filter pushdown a few lines below.
    Lowerer lowerer(&bindings, {}, {}, {}, {}, reader_schemas);
    // An imported stub's declarations come first, so the script's own can
    // shadow them the way a later declaration shadows an earlier one.
    for (const Program* unit : prelude) {
        if (unit == nullptr) {
            continue;
        }
        for (const auto& stmt : unit->statements) {
            lowerer.collect_declaration(stmt);
        }
    }
    lowerer.set_scalar_statements(scalar_statements);
    lowerer.set_repeatable_externs(repeatable_externs);
    auto lowered = lowerer.lower_script(program);
    if (!lowered.has_value()) {
        return lowered;
    }
    // source_schemas(), not build_source_schemas(): the accessor overlays the
    // lowerer's binding schemas, which is where the caller's reader call-site
    // schemas live. Rebuilding from the extern declarations alone drops them,
    // and the pushdown below is exactly what needs them.
    auto source_schemas = lowerer.source_schemas();
    // Shared bindings run first at execution time, so their plans get the same
    // checks and rewrites as the result, and each contributes its inferred
    // schema for the plans that scan it (an Unknown schema is sound — checks
    // just fall back to runtime there).
    //
    // That includes the optimizer. It used to run on the result alone, so a
    // binding used twice -- every PDS-H script's `csv::write(result, ...);
    // result;` makes the whole query one -- kept its un-canonicalized plan:
    // `[order ...][head n]` stayed a full sort feeding a Head instead of R16's
    // TopK heap-select, and no other canonicalize rewrite reached it either.
    const auto optimization_context = build_optimization_context(*effects);
    ir::OptimizationStats optimization_stats;
    // Partial calls without a fallback, on the plans as lowered (the
    // optimizer's fusions hide the `coalesce` a default became). Any is an
    // error, reported together after every plan has been checked.
    std::vector<std::string> unanswered;
    // One script's plans in the order it runs them: each shared binding sees
    // the schemas of those before it, then the sinks, the statements a
    // compiled program does not give (checked, not run), and the value.
    const auto lint_script = [&](const ScriptPlan& script, ir::SourceSchemas schemas) {
        const auto warn_with = [&](const ir::Node& plan) {
            for (auto& warning : ir::calls_without_answer(plan, schemas, assume_unknown_present)) {
                unanswered.push_back(std::move(warning));
            }
        };
        for (const auto& shared : script.shared_bindings) {
            if (shared.plan != nullptr) {
                warn_with(*shared.plan);
                schemas.insert_or_assign(shared.name, ir::infer_schema(*shared.plan, schemas));
            }
        }
        for (const auto& sink : script.sinks) {
            if (sink.input != nullptr) {
                warn_with(*sink.input);
            }
        }
        for (const auto& plan : script.discarded) {
            if (plan != nullptr) {
                warn_with(*plan);
            }
        }
        for (const auto* plan : {script.result.get(), script.return_call.get()}) {
            if (plan != nullptr) {
                warn_with(*plan);
            }
        }
    };
    // Observed facts (a footer's null counts) are erased before any binding's
    // schema is derived from them: acceptance rests on declarations alone.
    const auto declared_schemas = ir::declared_facts(source_schemas);
    lint_script(*lowered, declared_schemas);
    lowered->discarded.clear();
    // A resource `fn` body is a script of its own: it sees the program's
    // sources, and its parameters are unknown (so maybe null).
    for (const auto& function : lowered->functions) {
        if (function != nullptr) {
            // A parameter shadows a source of the same name: the caller's
            // table is not the program's, so no schema or row count of the
            // source may prove anything about it.
            auto visible = declared_schemas;
            for (const auto& param : function->decl->params) {
                visible.erase(param.name);
            }
            lint_script(function->body, std::move(visible));
        }
    }
    if (!unanswered.empty()) {
        std::string message;
        for (const auto& line : unanswered) {
            message += (message.empty() ? "" : "\n") + line;
        }
        return std::unexpected(LowerError{.message = std::move(message), .no_answer = true});
    }
    for (auto& shared : lowered->shared_bindings) {
        if (auto err = ir::check_column_refs(*shared.plan, source_schemas)) {
            return std::unexpected(LowerError{.message = *err});
        }
        if (auto err = ir::check_joins(*shared.plan, source_schemas)) {
            return std::unexpected(LowerError{.message = *err});
        }
        shared.plan = ir::push_filters_into_joins(std::move(shared.plan), source_schemas);
        shared.plan = ir::push_semi_joins_down(std::move(shared.plan), source_schemas);
        shared.plan = ir::reduce_inner_joins_to_semi(std::move(shared.plan), source_schemas);
        shared.plan =
            ir::optimize_plan(std::move(shared.plan), optimization_context, &optimization_stats);
        source_schemas.insert_or_assign(shared.name,
                                        ir::infer_schema(*shared.plan, source_schemas));
    }
    // A sink's input is a plan the executor runs, too -- and for a script
    // ending `csv::write(result, ...); result;`, the one that runs the query:
    // the batch driver serves the final `result` from the table the sink's
    // input produced. It gets the result's rewrites and optimizer. It got
    // neither, so every such script (all of PDS-H) ran un-canonicalized.
    for (auto& sink : lowered->sinks) {
        if (sink.input == nullptr) {
            continue;
        }
        sink.input = ir::push_filters_into_joins(std::move(sink.input), source_schemas);
        sink.input = ir::push_semi_joins_down(std::move(sink.input), source_schemas);
        sink.input = ir::reduce_inner_joins_to_semi(std::move(sink.input), source_schemas);
        sink.input =
            ir::optimize_plan(std::move(sink.input), optimization_context, &optimization_stats);
    }
    if (lowered->result == nullptr) {
        // A program that ends in an effect has no result plan to check.
        return lowered;
    }
    if (auto err = ir::check_column_refs(*lowered->result, source_schemas)) {
        return std::unexpected(LowerError{.message = *err});
    }
    if (auto err = ir::check_joins(*lowered->result, source_schemas)) {
        return std::unexpected(LowerError{.message = *err});
    }
    lowered->result = ir::push_filters_into_joins(std::move(lowered->result), source_schemas);
    lowered->result = ir::push_semi_joins_down(std::move(lowered->result), source_schemas);
    lowered->result = ir::reduce_inner_joins_to_semi(std::move(lowered->result), source_schemas);

    lowered->result =
        ir::optimize_plan(std::move(lowered->result), optimization_context, &optimization_stats);
    // Last, on the plan as it will run: the result is collected whole, so its
    // fields may keep their poison up to there when nothing between reads it.
    ir::mark_poison_carrying(*lowered->result);
    return lowered;
}

namespace {

/// Calls `on_read(at, conditional)` for each `scalar(...)` read of `expr`, in
/// evaluation order (`scalar_reads`). `E` is `Expr` or `const Expr`.
template <typename E, typename OnRead>
void walk_scalar_reads(E& expr, bool conditional, const OnRead& on_read) {
    const auto walk = [&](auto& ptr, bool cond) {
        if (ptr != nullptr) {
            walk_scalar_reads(*ptr, cond, on_read);
        }
    };
    // Before the visit: a read may replace the node it is.
    if (const auto* call = std::get_if<CallExpr>(&expr.node);
        call != nullptr && call->callee == "scalar") {
        on_read(expr, conditional);
        return;
    }
    std::visit(
        [&](auto& node) {
            using N = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<N, CallExpr>) {
                // `fill_null(x, v)` reads `v` only where `x` is null, as
                // `coalesce` reads its later arguments.
                const bool lazy_tail = node.callee == "coalesce" ||
                                       (node.callee == "fill_null" && node.args.size() == 2);
                for (std::size_t i = 0; i < node.args.size(); ++i) {
                    walk(node.args[i], conditional || (lazy_tail && i > 0));
                }
                for (auto& named : node.named_args) {
                    walk(named.value, conditional);
                }
            } else if constexpr (std::is_same_v<N, BinaryExpr>) {
                walk(node.left, conditional);
                walk(node.right,
                     conditional || node.op == BinaryOp::And || node.op == BinaryOp::Or);
            } else if constexpr (std::is_same_v<N, UnaryExpr> || std::is_same_v<N, GroupExpr>) {
                walk(node.expr, conditional);
            } else if constexpr (std::is_same_v<N, CaseExpr>) {
                walk(node.selector, conditional);
                bool reached = conditional;
                for (auto& arm : node.arms) {
                    walk(arm.condition, reached);
                    // Every arm after the first condition may not be reached.
                    reached = true;
                    walk(arm.value, true);
                }
                walk(node.else_value, true);
            }
        },
        expr.node);
}

}  // namespace

auto scalar_reads(const Expr& value) -> std::vector<ScalarRead> {
    std::vector<ScalarRead> reads;
    walk_scalar_reads(value, false, [&](const Expr& at, bool conditional) {
        reads.push_back(
            ScalarRead{.call = &std::get<CallExpr>(at.node), .conditional = conditional});
    });
    return reads;
}

auto scalar_read_tables(Expr& value) -> std::vector<Expr*> {
    std::vector<Expr*> tables;
    walk_scalar_reads(value, false, [&](Expr& at, bool) {
        auto& call = std::get<CallExpr>(at.node);
        tables.push_back(call.args.empty() ? nullptr : call.args.front().get());
    });
    return tables;
}

auto replace_scalar_reads(const Expr& value, std::span<const std::string> names) -> ExprPtr {
    auto copy = clone_expr(value);
    std::size_t next = 0;
    walk_scalar_reads(*copy, false, [&](Expr& at, bool) {
        at.node = IdentifierExpr{.name = names[next++], .lexical = true};
    });
    return copy;
}

auto is_builtin_enum_parameter(std::string_view callee, std::size_t index) -> bool {
    return builtin_enum_parameter(callee, index) != nullptr;
}

auto lower_value_expr(const Expr& expr, LowerContext& context)
    -> std::expected<ir::Expr, LowerError> {
    Lowerer lowerer(&context.bindings, context.compile_time_lists, context.table_externs,
                    context.sink_externs, context.table_extern_decls, context.source_schemas,
                    context.functions);
    lowerer.declare_externs(context.series_extern_decls);
    lowerer.declare_series(context.series_lets, context.series_values);
    return lowerer.lower_value_expression(expr);
}

auto lower_expr(const Expr& expr, LowerContext& context) -> LowerResult {
    Lowerer lowerer(&context.bindings, context.compile_time_lists, context.table_externs,
                    context.sink_externs, context.table_extern_decls, context.source_schemas,
                    context.functions);
    lowerer.declare_externs(context.series_extern_decls);
    lowerer.declare_series(context.series_lets, context.series_values);
    lowerer.set_script_mode(context.table_args_as_bindings);
    auto lowered = lowerer.lower_expression(expr);
    context.drawn_twice = lowerer.drawn_twice();
    if (lowered.has_value()) {
        // The REPL supplies the complete set of in-scope lexical names and the
        // schemas of in-scope table bindings, so filter/computed-expression
        // references and references to let-bound tables can be checked too.
        if (auto err = ir::check_column_refs(*lowered.value(), lowerer.source_schemas(),
                                             context.lexical_names,
                                             /*check_expressions=*/true)) {
            return std::unexpected(LowerError{.message = *err});
        }
        if (auto err = ir::check_joins(*lowered.value(), lowerer.source_schemas())) {
            return std::unexpected(LowerError{.message = *err});
        }
        // Join pushdown must precede the caller's `required_columns` pass so
        // projection pushdown demands the pushed filters' columns from the
        // right scans (the REPL runs that pass on the tree returned here).
        const ir::SourceSchemas schemas = lowerer.source_schemas();
        *lowered = ir::push_filters_into_joins(std::move(*lowered), schemas);
        *lowered = ir::push_semi_joins_down(std::move(*lowered), schemas);
        *lowered = ir::reduce_inner_joins_to_semi(std::move(*lowered), schemas);
        // Directly, not through the optimizer: this path does not run one, so
        // a join here would never learn what the `order` above it wants. There
        // is no canonicalize to wait for either, which is the only reason the
        // pass manager runs it late elsewhere.
        ir::annotate_pending_orders(*lowered.value());
    }
    return lowered;
}

auto table_reference_count(std::span<const Stmt> statements, std::string_view name) -> std::size_t {
    TableRefCounts counts;
    for (const auto& stmt : statements) {
        if (const auto* let_stmt = std::get_if<LetStmt>(&stmt)) {
            count_table_refs(*let_stmt->value, /*table_position=*/true, counts);
        } else if (const auto* expr_stmt = std::get_if<ExprStmt>(&stmt)) {
            count_table_refs(*expr_stmt->expr, /*table_position=*/true, counts);
        } else if (const auto* tuple_let = std::get_if<TupleLetStmt>(&stmt)) {
            count_table_refs(*tuple_let->value, /*table_position=*/true, counts);
        }
    }
    const auto found = counts.find(std::string(name));
    return found == counts.end() ? 0 : found->second;
}

auto plan_is_expensive(const ir::Node& plan) -> bool {
    return contains_expensive_node(plan);
}

}  // namespace ibex::parser
