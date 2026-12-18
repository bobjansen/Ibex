// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/expression_staging.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::ir {

auto is_staged_ordered_call(const CallExpr& call) -> bool {
    const auto* info = builtin_function_info(call.callee);
    return info != nullptr && info->ordered_poison != OrderedPoison::Collect;
}

auto classify_call(const CallExpr& call, const ExpressionContext& context) -> CallEvaluation {
    using Kind = CallEvaluation::Kind;
    if (call.callee == "__null" && call.args.empty()) {
        return {};  // `null`: a constant
    }
    const auto* info = builtin_function_info(call.callee);
    if (info == nullptr) {
        // An extern or plugin: unclassifiable.
        return {.kind = Kind::WholeInput, .in_order = true};
    }
    switch (info->kind) {
        case FnKind::Scalar:
            return {};
        case FnKind::Aggregate:
            if (context.windowed) {
                return {.kind = Kind::Staged, .scope = EvaluationScope::Window, .in_order = true};
            }
            return {.kind = Kind::Staged,
                    .scope = EvaluationScope::Group,
                    .in_order = info->reads_in_order};
        case FnKind::Transform:
            if (is_rolling_func(call.callee)) {
                return {
                    .kind = Kind::Staged,
                    .scope = context.windowed ? EvaluationScope::Window : EvaluationScope::Ordered,
                    .in_order = true};
            }
            if (is_staged_ordered_call(call)) {
                return {.kind = Kind::Staged, .scope = EvaluationScope::Ordered, .in_order = true};
            }
            return {.kind = Kind::WholeInput, .in_order = true};
        case FnKind::Generator:
            return {.kind = Kind::WholeInput, .in_order = true};
    }
    return {.kind = Kind::WholeInput, .in_order = true};
}

namespace {

// NOLINTNEXTLINE(misc-no-recursion)
void add_needs(const Expr& expr, const ExpressionContext& context, EvaluationNeeds& needs) {
    const auto child = [&](const ExprPtr& at) {
        if (at != nullptr) {
            add_needs(*at, context, needs);
        }
    };
    std::visit(
        [&](const auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, CallExpr>) {
                const auto evaluation = classify_call(node, context);
                needs.in_order = needs.in_order || evaluation.in_order;
                if (evaluation.kind == CallEvaluation::Kind::WholeInput) {
                    needs.whole_input = true;
                } else if (evaluation.kind == CallEvaluation::Kind::Staged) {
                    switch (evaluation.scope) {
                        case EvaluationScope::Ordered:
                            needs.ordered = true;
                            break;
                        case EvaluationScope::Group:
                            needs.group = true;
                            break;
                        case EvaluationScope::Window:
                            needs.window = true;
                            break;
                        case EvaluationScope::RowLocal:
                            break;
                    }
                }
                std::ranges::for_each(node.args, child);
                for (const auto& named : node.named_args) {
                    child(named.value);
                }
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr> ||
                                 std::is_same_v<T, LogicalExpr>) {
                child(node.left);
                child(node.right);
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                child(node.operand);
            } else if constexpr (std::is_same_v<T, RankExpr>) {
                needs.whole_input = needs.whole_input || !context.stage_rank;
                needs.group = needs.group || context.stage_rank;
                needs.in_order = true;
            }
        },
        expr.node);
}

}  // namespace

auto evaluation_needs(const Expr& expr, const ExpressionContext& context) -> EvaluationNeeds {
    EvaluationNeeds needs;
    add_needs(expr, context, needs);
    return needs;
}

namespace {

class Decomposer {
   public:
    Decomposer(const ExpressionContext& context,
               const std::function<std::string(std::size_t)>& name)
        : context_(&context), name_(&name) {}

    /// Walks `expr`, replacing each staged call by its stage's column.
    // NOLINTNEXTLINE(misc-no-recursion)
    void walk(Expr& expr) {
        if (unstageable_) {
            return;
        }
        std::visit(
            [&](auto& node) {
                using T = std::decay_t<decltype(node)>;
                if constexpr (std::is_same_v<T, CallExpr>) {
                    walk_call(expr, node);
                } else if constexpr (std::is_same_v<T, BinaryExpr> ||
                                     std::is_same_v<T, CompareExpr> ||
                                     std::is_same_v<T, LogicalExpr>) {
                    walk_child(node.left);
                    walk_child(node.right);
                } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                    walk_child(node.operand);
                } else if constexpr (std::is_same_v<T, RankExpr>) {
                    if (context_->stage_rank) {
                        stage(expr, EvaluationScope::Group);
                    }
                }
                // A column, a literal or an unplaced `rank` (left in the
                // residue).
            },
            expr.node);
    }

    [[nodiscard]] auto finish(Expr residue) && -> Decomposition {
        Decomposition out;
        if (unstageable_) {
            out.kind = DecompositionKind::WholeInput;
            return out;  // the caller's expression, unstaged
        }
        out.stages = std::move(stages_);
        out.residue = std::move(residue);
        if (invalid_) {
            out.kind = DecompositionKind::Invalid;
        } else if (!evaluation_needs(out.residue).row_local()) {
            out.kind = DecompositionKind::WholeInput;
        } else {
            out.kind = out.stages.empty() ? DecompositionKind::RowLocal : DecompositionKind::Staged;
        }
        return out;
    }

    [[nodiscard]] auto unstageable() const -> bool { return unstageable_; }

   private:
    // NOLINTNEXTLINE(misc-no-recursion)
    void walk_child(ExprPtr& child) {
        if (child != nullptr) {
            walk(*child);
        }
    }

    /// `expr` computed as a stage of `scope`; `expr` becomes its column.
    void stage(Expr& expr, EvaluationScope scope) {
        // The same call twice (`sum(x) - sum(x) / 2.0`) is one stage: both
        // read the one column it computes.
        for (const auto& earlier : stages_) {
            if (earlier.scope == scope && expr_equal(earlier.expression, expr)) {
                expr = Expr{.node = ColumnRef{.name = earlier.output}};
                return;
            }
        }
        std::string output = (*name_)(stages_.size());
        stages_.push_back(
            ExpressionStage{.scope = scope, .expression = std::move(expr), .output = output});
        expr = Expr{.node = ColumnRef{.name = std::move(output)}};
    }

    // NOLINTNEXTLINE(misc-no-recursion)
    void walk_call(Expr& expr, CallExpr& call) {
        const auto evaluation = classify_call(call, *context_);
        if (evaluation.kind == CallEvaluation::Kind::Staged && !is_staged_ordered_call(call)) {
            // The kernel evaluates row-local arguments. Stage dependencies
            // such as rank(x) in sum(rank(x)) before the reduction, including
            // a guarded window whose rank reads the full group.
            if (evaluation.scope == EvaluationScope::Group ||
                (evaluation.scope == EvaluationScope::Window && context_->stage_rank)) {
                for (auto& arg : call.args) {
                    walk_child(arg);
                }
                for (auto& named : call.named_args) {
                    walk_child(named.value);
                }
                if (unstageable_) {
                    return;
                }
            }
            stage(expr, evaluation.scope);
            return;
        }
        if (evaluation.kind != CallEvaluation::Kind::Staged) {
            for (auto& arg : call.args) {
                walk_child(arg);
            }
            for (auto& named : call.named_args) {
                walk_child(named.value);
            }
            return;
        }
        if (call.args.empty() || call.args.front() == nullptr) {
            invalid_ = true;
            return;
        }
        // Evaluate the argument, its own calls first; the offset and
        // `default` are scalars.
        Expr& argument = *call.args.front();
        walk(argument);
        if (unstageable_) {
            return;
        }
        if (!std::holds_alternative<ColumnRef>(argument.node)) {
            if (!evaluation_needs(argument).row_local()) {
                unstageable_ = true;
                return;
            }
            stage(argument, EvaluationScope::RowLocal);
        }
        // Apply the call; the enclosing expression reads its column.
        stage(expr, EvaluationScope::Ordered);
    }

    const ExpressionContext* context_;
    const std::function<std::string(std::size_t)>* name_;
    std::vector<ExpressionStage> stages_;
    bool unstageable_ = false;
    bool invalid_ = false;
};

}  // namespace

auto decompose(const Expr& expr, const ExpressionContext& context,
               const std::function<std::string(std::size_t)>& name) -> Decomposition {
    Expr residue = expr;
    Decomposer decomposer(context, name);
    decomposer.walk(residue);
    const bool unstageable = decomposer.unstageable();
    auto out = std::move(decomposer).finish(std::move(residue));
    if (unstageable) {
        out.residue = expr;
    }
    return out;
}

auto direct_stage(const Decomposition& decomposition) -> const ExpressionStage* {
    if (decomposition.stages.empty()) {
        return nullptr;
    }
    const auto* ref = std::get_if<ColumnRef>(&decomposition.residue.node);
    const auto& last = decomposition.stages.back();
    return ref != nullptr && !ref->lexical && ref->name == last.output ? &last : nullptr;
}

// NOLINTNEXTLINE(misc-no-recursion)
void substitute_columns(Expr& expr, const std::function<const Expr*(const std::string&)>& columns) {
    const auto child = [&](ExprPtr& at) {
        if (at != nullptr) {
            substitute_columns(*at, columns);
        }
    };
    if (const auto* ref = std::get_if<ColumnRef>(&expr.node); ref != nullptr && !ref->lexical) {
        if (const Expr* replacement = columns(ref->name)) {
            expr = *replacement;
        }
        return;
    }
    std::visit(
        [&](auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, CallExpr>) {
                std::ranges::for_each(node.args, child);
                for (auto& named : node.named_args) {
                    child(named.value);
                }
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr> ||
                                 std::is_same_v<T, LogicalExpr>) {
                child(node.left);
                child(node.right);
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                child(node.operand);
            }
        },
        expr.node);
}

auto earlier_writer(const UpdateNode& update, std::size_t index, const std::string& name)
    -> std::optional<std::size_t> {
    if (update.guard() != nullptr) {
        return std::nullopt;
    }
    for (std::size_t at = index; at-- > 0;) {
        if (update.fields()[at].alias == name) {
            return at;
        }
    }
    return std::nullopt;
}

namespace {

/// `field` placed (`decompose`), as each operator runs its stages today: an
/// aggregate's stage only with `aggregates` (a grouped update's), a rolling
/// call's only with `rolling` (outside a `window` clause), the others
/// inlined back into what reads them; with `keep_top`, a staged call that is
/// the whole field stays in it (its column is the field's). No stages when
/// there is nothing to stage, or when an order-dependent call's argument
/// reads what no stage left computes.
auto place_field(const FieldSpec& field, const std::function<std::string(std::size_t)>& name,
                 bool keep_top, bool aggregates, bool rolling, const ExpressionContext& context)
    -> StagedField {
    StagedField unstaged{.stages = {}, .residue = field};
    auto staged = decompose(field.expr, context, [](std::size_t index) {
        return "\x1f\x1f"
               "stage_" +
               std::to_string(index);
    });
    if (staged.stages.empty()) {
        return unstaged;
    }
    std::map<std::string, Expr> inlined;
    const auto inline_back = [&](const std::string& column) -> const Expr* {
        const auto it = inlined.find(column);
        return it == inlined.end() ? nullptr : &it->second;
    };
    std::vector<ExpressionStage> kept;
    kept.reserve(staged.stages.size());
    for (auto& stage : staged.stages) {
        substitute_columns(stage.expression, inline_back);
        const auto* call = std::get_if<CallExpr>(&stage.expression.node);
        const bool runs = call == nullptr || (is_aggregate_func(call->callee) ? aggregates
                                              : is_rolling_func(call->callee) ? rolling
                                                                              : true);
        if (!runs) {
            inlined.emplace(stage.output, std::move(stage.expression));
            continue;
        }
        if (stage.scope == EvaluationScope::RowLocal &&
            !evaluation_needs(stage.expression).row_local()) {
            return unstaged;
        }
        if (call != nullptr && is_staged_ordered_call(*call) &&
            (call->args.empty() || call->args.front() == nullptr ||
             !std::holds_alternative<ColumnRef>(call->args.front()->node))) {
            return unstaged;
        }
        kept.push_back(std::move(stage));
    }
    substitute_columns(staged.residue, inline_back);
    if (keep_top && !kept.empty()) {
        const auto* ref = std::get_if<ColumnRef>(&staged.residue.node);
        if (ref != nullptr && !ref->lexical && ref->name == kept.back().output) {
            staged.residue = std::move(kept.back().expression);
            kept.pop_back();
        }
    }
    if (kept.empty()) {
        return unstaged;
    }
    // The stages' columns, named as the caller asks.
    std::map<std::string, Expr> renamed;
    for (std::size_t index = 0; index < kept.size(); ++index) {
        renamed.emplace(kept[index].output, Expr{.node = ColumnRef{.name = name(index)}});
    }
    const auto rename = [&](const std::string& column) -> const Expr* {
        const auto it = renamed.find(column);
        return it == renamed.end() ? nullptr : &it->second;
    };
    StagedField out{.stages = {}, .residue = field};
    out.stages.reserve(kept.size());
    for (std::size_t index = 0; index < kept.size(); ++index) {
        substitute_columns(kept[index].expression, rename);
        out.stages.push_back(
            FieldStage{.scope = kept[index].scope,
                       .field = FieldSpec{.alias = name(index),
                                          .expr = std::move(kept[index].expression),
                                          .carry_poison = field.carry_poison}});
    }
    substitute_columns(staged.residue, rename);
    out.residue.expr = std::move(staged.residue);
    return out;
}

/// A guarded update's field (or its guard), with every call that reads
/// other rows ahead (`ExpressionContext::stage_rank`); under a `window`
/// clause (`windowed`) a rolling call or an aggregate reads its frame.
auto place_guarded(const FieldSpec& field, const std::function<std::string(std::size_t)>& name,
                   bool windowed) -> StagedField {
    return place_field(field, name, false, true, true,
                       ExpressionContext{.windowed = windowed, .stage_rank = true});
}

/// A guarded or windowed update's field with its order-dependent calls
/// ahead; none when it has none, or when one reads a column an earlier
/// field writes.
auto place_ahead(const UpdateNode& update, std::size_t index, bool windowed,
                 const std::function<std::string(std::size_t)>& name)
    -> std::optional<StagedField> {
    if ((update.guard() == nullptr && !windowed) || !update.tuple_fields().empty() ||
        index >= update.fields().size()) {
        return std::nullopt;
    }
    auto staged = update.guard() != nullptr
                      ? place_guarded(update.fields()[index], name, windowed)
                      : place_field(update.fields()[index], name, false, false, false,
                                    ExpressionContext{.windowed = windowed});
    if (staged.stages.empty()) {
        return std::nullopt;
    }
    for (const auto& stage : staged.stages) {
        std::vector<ColumnRef> refs;
        collect_expr_columns(stage.field.expr, refs);
        for (const auto& ref : refs) {
            if (!ref.lexical && earlier_writer(update, index, ref.name).has_value()) {
                return std::nullopt;
            }
        }
    }
    return staged;
}

/// A windowed field with the rolling calls below its top as `Window`
/// stages; none when a stage is not a rolling call, when what is left reads
/// other rows, or when it reads a column another field of the update writes.
auto place_in_window(const UpdateNode& update, const FieldSpec& field,
                     const std::function<std::string(std::size_t)>& name) -> StagedField {
    StagedField unstaged{.stages = {}, .residue = field};
    if (update.guard() != nullptr || !update.tuple_fields().empty()) {
        return unstaged;
    }
    auto staged = place_field(field, name, true, false, true, ExpressionContext{.windowed = true});
    if (staged.stages.empty()) {
        return unstaged;
    }
    const auto is_rolling_stage = [](const FieldStage& stage) {
        const auto* call = std::get_if<CallExpr>(&stage.field.expr.node);
        return call != nullptr && is_rolling_func(call->callee);
    };
    if (!std::ranges::all_of(staged.stages, is_rolling_stage)) {
        return unstaged;
    }
    const Expr& last = staged.residue.expr;
    if (!evaluation_needs(last).row_local()) {
        return unstaged;
    }
    std::vector<ColumnRef> refs;
    collect_expr_columns(last, refs);
    for (const auto& ref : refs) {
        if (!ref.lexical && ref.name != field.alias &&
            std::ranges::any_of(update.fields(),
                                [&](const FieldSpec& other) { return other.alias == ref.name; })) {
            return unstaged;
        }
    }
    return staged;
}

}  // namespace

auto stage_update_field(const UpdateNode& update, std::size_t index, bool windowed,
                        const std::function<std::string(std::size_t)>& name) -> StagedField {
    const FieldSpec& field = update.fields()[index];
    if (!windowed && update.guard() == nullptr) {
        return place_field(field, name, true, true, true,
                           ExpressionContext{.windowed = false, .stage_rank = true});
    }
    StagedField out{.stages = {}, .residue = field};
    if (auto ahead = place_ahead(update, index, windowed, name)) {
        out = std::move(*ahead);
    }
    if (windowed) {
        const std::size_t offset = out.stages.size();
        auto in_window = place_in_window(update, out.residue,
                                         [&](std::size_t stage) { return name(offset + stage); });
        if (!in_window.stages.empty()) {
            for (auto& stage : in_window.stages) {
                out.stages.push_back(std::move(stage));
            }
            out.residue = std::move(in_window.residue);
        }
    }
    return out;
}

auto stage_update_guard(const UpdateNode& update,
                        const std::function<std::string(std::size_t)>& name, bool windowed)
    -> StagedField {
    if (update.guard() == nullptr) {
        return {};
    }
    return place_guarded(FieldSpec{.alias = {}, .expr = *update.guard(), .carry_poison = true},
                         name, windowed);
}

auto stage_filter_predicate(const Expr& predicate,
                            const std::function<std::string(std::size_t)>& name) -> StagedField {
    return place_field(FieldSpec{.alias = {}, .expr = predicate, .carry_poison = true}, name, false,
                       false, true, ExpressionContext{.windowed = false, .stage_rank = true});
}

}  // namespace ibex::ir
