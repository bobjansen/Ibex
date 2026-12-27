// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/expression_staging.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <set>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::ir {

auto is_poison_transparent(const Expr& expr) -> bool {
    return std::visit(
        [](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ColumnRef> || std::is_same_v<T, Literal>) {
                return true;
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr>) {
                return node.left != nullptr && node.right != nullptr &&
                       is_poison_transparent(*node.left) && is_poison_transparent(*node.right);
            } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                return node.left != nullptr && is_poison_transparent(*node.left) &&
                       (node.right == nullptr || is_poison_transparent(*node.right));
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                // A scalar built-in that is null when an argument is null
                // (Propagates), or also at other rows (Introduces): rule P1.
                const auto behavior = scalar_null_behavior(node.callee);
                if (cast_default(node) != nullptr || node.callee == "panic" ||
                    !behavior.has_value() || *behavior == NullBehavior::Absorbs) {
                    return false;
                }
                const auto transparent = [](const ExprPtr& arg) {
                    return arg != nullptr && is_poison_transparent(*arg);
                };
                return std::ranges::all_of(node.args, transparent) &&
                       std::ranges::all_of(node.named_args, [&](const NamedArg& named) {
                           return transparent(named.value);
                       });
            } else {
                return false;
            }
        },
        expr.node);
}

namespace {

auto is_null_literal_call(const Expr& expr) -> bool {
    const auto* call = std::get_if<CallExpr>(&expr.node);
    return call != nullptr && call->callee == "__null" && call->args.empty();
}

}  // namespace

namespace {

/// A call that reads its arguments' nulls (rules P3 and P4): `case`,
/// `coalesce`, and `fill_null`, whose fallback it reads only where its value
/// is null, as `coalesce`'s second argument.
auto is_inspecting_callee(const CallExpr& call) -> bool {
    return call.callee == "coalesce" || call.callee == "__case" ||
           (call.callee == "fill_null" && call.args.size() == 2);
}

}  // namespace

// NOLINTNEXTLINE(misc-no-recursion)
auto is_nested_transparent(const Expr& expr) -> bool {
    return std::visit(
        [&](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ColumnRef> || std::is_same_v<T, Literal>) {
                return true;
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr>) {
                return node.left != nullptr && node.right != nullptr &&
                       is_nested_transparent(*node.left) && is_nested_transparent(*node.right);
            } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                return node.left != nullptr && is_nested_transparent(*node.left) &&
                       (node.right == nullptr || is_nested_transparent(*node.right));
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                return node.operand != nullptr && is_nested_transparent(*node.operand);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                if (const auto* fallback = cast_default(node)) {
                    return (is_panic_call(*fallback) || is_nested_transparent(*fallback)) &&
                           std::ranges::all_of(node.args, [](const ExprPtr& arg) {
                               return arg != nullptr && is_nested_transparent(*arg);
                           });
                }
                if (is_inspecting_callee(node) && node.named_args.empty()) {
                    // A `panic` or NULL alternative stands where a value would:
                    // a case arm, or coalesce's last argument.
                    for (std::size_t i = 0; i < node.args.size(); ++i) {
                        const auto& arg = node.args[i];
                        if (arg == nullptr) {
                            return false;
                        }
                        const bool value_position =
                            node.callee == "__case"
                                ? (i % 2 == 1 || i + 1 == node.args.size())
                                : (node.callee == "coalesce" && i + 1 == node.args.size() && i > 0);
                        if (value_position && (is_panic_call(*arg) || is_null_literal_call(*arg))) {
                            continue;
                        }
                        if (!is_nested_transparent(*arg)) {
                            return false;
                        }
                    }
                    return true;
                }
                // Any other pure row-local built-in depends on all its
                // arguments, named ones included (rule P1).
                const auto behavior = scalar_null_behavior(node.callee);
                if (node.callee == "panic" || !behavior.has_value() ||
                    *behavior == NullBehavior::Absorbs) {
                    return false;
                }
                const auto nested = [](const ExprPtr& arg) {
                    return arg != nullptr && is_nested_transparent(*arg);
                };
                return std::ranges::all_of(node.args, nested) &&
                       std::ranges::all_of(node.named_args, [&](const NamedArg& named) {
                           return nested(named.value);
                       });
            } else {
                return false;
            }
        },
        expr.node);
}

// NOLINTNEXTLINE(misc-no-recursion)
auto without_panics(const Expr& expr) -> Expr {
    Expr out = expr;
    std::visit(
        [&](auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr>) {
                if (node.left != nullptr) {
                    *node.left = without_panics(*node.left);
                }
                if (node.right != nullptr) {
                    *node.right = without_panics(*node.right);
                }
            } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                if (node.left != nullptr) {
                    *node.left = without_panics(*node.left);
                }
                if (node.right != nullptr) {
                    *node.right = without_panics(*node.right);
                }
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                if (node.operand != nullptr) {
                    *node.operand = without_panics(*node.operand);
                }
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                if (const auto* fallback = cast_default(node);
                    fallback && is_panic_call(*fallback)) {
                    node.named_args.clear();
                } else if (fallback) {
                    *node.named_args.front().value = without_panics(*fallback);
                }
                if (node.callee == "coalesce" && node.args.size() >= 2 &&
                    node.args.back() != nullptr && is_panic_call(*node.args.back())) {
                    node.args.pop_back();
                }
                for (auto& arg : node.args) {
                    if (arg == nullptr) {
                        continue;
                    }
                    if (is_panic_call(*arg)) {
                        *arg = Expr{.node =
                                        CallExpr{.callee = "__null", .args = {}, .named_args = {}}};
                    } else {
                        *arg = without_panics(*arg);
                    }
                }
            }
        },
        out.node);
    if (const auto* call = std::get_if<CallExpr>(&out.node);
        call != nullptr && call->callee == "coalesce" && call->args.size() == 1 &&
        call->args.front() != nullptr) {
        return {*call->args.front()};  // coalesce(x) is x
    }
    return out;
}

auto peel_poison_wrappers(const Expr& expr) -> const Expr& {
    const Expr* at = &expr;
    while (const auto* call = std::get_if<CallExpr>(&at->node)) {
        if (call->callee == "panic" || call->args.size() != 1 || !call->named_args.empty() ||
            call->args.front() == nullptr ||
            scalar_null_behavior(call->callee) != NullBehavior::Propagates) {
            break;
        }
        at = call->args.front().get();
    }
    return *at;
}

namespace {

auto is_aggregate_callee(const std::string& callee) -> bool {
    const auto* info = builtin_function_info(callee);
    return info != nullptr && info->kind == FnKind::Aggregate;
}

/// `is_poison_transparent`, with aggregate and rolling calls over
/// transparent arguments allowed as leaves; `saw` is set when one is found.
// NOLINTNEXTLINE(misc-no-recursion)
auto is_spread_transparent(const Expr& expr, bool& saw) -> bool {
    if (const auto* call = std::get_if<CallExpr>(&expr.node);
        call != nullptr && (is_aggregate_callee(call->callee) || is_rolling_func(call->callee))) {
        saw = true;
        // An argument is evaluated as any row-local field, with its poison
        // (`spread_rows`), so it may be anything such a field carries.
        const auto transparent = [](const ExprPtr& arg) {
            return arg != nullptr && is_nested_transparent(*arg);
        };
        return std::ranges::all_of(call->args, transparent) &&
               std::ranges::all_of(call->named_args,
                                   [&](const NamedArg& named) { return transparent(named.value); });
    }
    return std::visit(
        [&](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ColumnRef> || std::is_same_v<T, Literal>) {
                return true;
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr>) {
                return node.left != nullptr && node.right != nullptr &&
                       is_spread_transparent(*node.left, saw) &&
                       is_spread_transparent(*node.right, saw);
            } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                return node.left != nullptr && is_spread_transparent(*node.left, saw) &&
                       (node.right == nullptr || is_spread_transparent(*node.right, saw));
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                if (node.callee == "coalesce" && node.named_args.empty()) {
                    // A poisoned group is an unknown result, so whether the
                    // fallback applies is unknown too: the group's rows are
                    // poisoned, as for any other call over an aggregate.
                    // Only constants and aggregates: a bare column's poison
                    // is a row's own, which coalesce would read as a null.
                    // The first argument may read the group; a later one is a
                    // constant, so it adds no poison of its own (an aggregate
                    // there supplies the result only where the first is null,
                    // which this rule cannot tell).
                    return node.args.size() >= 2 && node.args.front() != nullptr &&
                           contains_aggregate_call(*node.args.front()) &&
                           is_spread_transparent(*node.args.front(), saw) &&
                           std::ranges::all_of(
                               node.args.begin() + 1, node.args.end(), [](const ExprPtr& arg) {
                                   return arg != nullptr &&
                                          (std::holds_alternative<Literal>(arg->node) ||
                                           is_null_literal_call(*arg));
                               });
                }
                const auto behavior = scalar_null_behavior(node.callee);
                if (node.callee == "panic" || !behavior.has_value() ||
                    *behavior == NullBehavior::Absorbs || !node.named_args.empty()) {
                    return false;
                }
                return std::ranges::all_of(node.args, [&](const ExprPtr& arg) {
                    return arg != nullptr && is_spread_transparent(*arg, saw);
                });
            } else {
                return false;
            }
        },
        expr.node);
}

}  // namespace

auto predicate_evaluates_poison(const Expr& predicate) -> bool {
    if (!contains_panic(predicate)) {
        return false;
    }
    const auto rule = field_poison_rule(predicate);
    return rule == FieldPoisonRule::Nested || rule == FieldPoisonRule::Inspecting;
}

auto filter_evaluates_poison(const FilterNode& filter) -> bool {
    return filter.carry_row_poison() || predicate_evaluates_poison(filter.predicate());
}

auto is_chunkwise_step(const Node& node) -> bool {
    switch (node.kind()) {
        case NodeKind::Filter:
            return is_subset_evaluable_expr(node_cast<FilterNode>(node).predicate());
        case NodeKind::Project:
        case NodeKind::Rename:
            return true;
        case NodeKind::Update: {
            const auto& update = node_cast<UpdateNode>(node);
            return update.guard() == nullptr && update.group_by().empty() &&
                   update.tuple_fields().empty() && !update.carry_poison() &&
                   std::ranges::all_of(update.fields(), [](const FieldSpec& field) {
                       return is_subset_evaluable_expr(field.expr);
                   });
        }
        default:
            return false;
    }
}

auto poison_join_below_chunkwise_chain(const Node& top) -> const JoinNode* {
    if (!is_chunkwise_step(top)) {
        return nullptr;
    }
    const Node* at = &top;
    while (is_chunkwise_step(*at)) {
        if (at->children().size() != 1 || at->children().front() == nullptr) {
            return nullptr;
        }
        at = at->children().front().get();
    }
    if (at->kind() != NodeKind::Join || at->children().size() != 2) {
        return nullptr;
    }
    const auto& join = node_cast<JoinNode>(*at);
    if (!join.carry_poison() ||
        !join_expands_poisoned_keys(join.kind(), join.predicate().has_value(), join.keys().size(),
                                    join.null_match(), join.expect(), join.take(), join.suffix())) {
        return nullptr;
    }
    return &join;
}

auto field_poison_rule(const Expr& top) -> FieldPoisonRule {
    if (is_poison_transparent(top)) {
        return FieldPoisonRule::Transparent;
    }
    // A top-level coalesce over aggregates: each aggregate argument is its
    // own spread field and the coalesce runs over their results (see
    // `grouped_update_carrying_poison`), so its other arguments may be
    // anything a coalesce passes on, a `panic` fallback included.
    if (const auto* call = std::get_if<CallExpr>(&top.node);
        call != nullptr && call->callee == "coalesce" && call->named_args.empty() &&
        call->args.size() >= 2 && contains_aggregate_call(top) &&
        std::ranges::all_of(call->args, [](const ExprPtr& arg) {
            if (arg == nullptr) {
                return false;
            }
            bool saw = false;
            return is_panic_call(*arg) || is_null_literal_call(*arg) ||
                   is_poison_transparent(*arg) ||
                   (contains_aggregate_call(*arg) && is_spread_transparent(*arg, saw));
        })) {
        return FieldPoisonRule::Spread;
    }
    if (bool saw = false; is_spread_transparent(top, saw) && saw) {
        return FieldPoisonRule::Spread;
    }
    const Expr& expr = peel_poison_wrappers(top);
    // An argument of an inspecting call: transparent, or a NULL or `panic`
    // alternative (no input of its own).
    const auto argument_ok = [](const ExprPtr& arg) {
        return arg != nullptr &&
               (is_poison_transparent(*arg) || is_panic_call(*arg) || is_null_literal_call(*arg));
    };
    if (const auto* is_null = std::get_if<IsNullExpr>(&expr.node)) {
        if (is_null->operand != nullptr && is_poison_transparent(*is_null->operand)) {
            return FieldPoisonRule::Inspecting;
        }
        return is_nested_transparent(top) ? FieldPoisonRule::Nested : FieldPoisonRule::Collects;
    }
    if (const auto* call = std::get_if<CallExpr>(&top.node)) {
        const auto* info = builtin_function_info(call->callee);
        const bool ordered = info != nullptr && info->ordered_poison != OrderedPoison::Collect;
        // `lag`/`lead`'s offset and `default =` are scalars (SPEC.md 9.4),
        // resolved once before the call runs (`runtime::resolve_ordered_scalars`),
        // so they read no row; a `default = panic(..)` adds only its own edge
        // rows' poison, which the kernel returns.
        const bool plain_default = std::ranges::all_of(call->named_args, [](const NamedArg& named) {
            return named.name == "default" && named.value != nullptr &&
                   (is_panic_call(*named.value) || !contains_panic(*named.value));
        });
        if (ordered && plain_default && !call->args.empty() && call->args.front() != nullptr &&
            is_poison_transparent(*call->args.front()) &&
            std::ranges::all_of(call->args.begin() + 1, call->args.end(), [](const ExprPtr& arg) {
                return arg != nullptr && !contains_panic(*arg);
            })) {
            return FieldPoisonRule::Ordered;
        }
    }
    if (const auto* call = std::get_if<CallExpr>(&expr.node)) {
        // `fill_null`'s value must be a literal on the general evaluator's
        // route, which a field that carries poison takes.
        const bool fill_literal = call->callee == "fill_null" && call->args.size() == 2 &&
                                  call->args[1] != nullptr &&
                                  std::holds_alternative<Literal>(call->args[1]->node);
        const bool inspecting =
            call->callee == "coalesce" || call->callee == "__case" || fill_literal;
        if (inspecting && call->named_args.empty() && !call->args.empty() &&
            std::ranges::all_of(call->args, argument_ok)) {
            return FieldPoisonRule::Inspecting;
        }
    }
    if (is_nested_transparent(top)) {
        return FieldPoisonRule::Nested;
    }
    return FieldPoisonRule::Collects;
}

auto is_hoistable_aggregate_argument(const Expr& arg) -> bool {
    return contains_panic(arg) && evaluation_needs(arg).row_local() &&
           field_poison_rule(arg) != FieldPoisonRule::Collects;
}

namespace {

// NOLINTNEXTLINE(misc-no-recursion)
void hoist_in_place(Expr& expr, const std::function<std::string(std::size_t)>& name,
                    std::vector<Expr>& hoisted) {
    const auto visit = [&](ExprPtr& child) {
        if (child != nullptr) {
            hoist_in_place(*child, name, hoisted);
        }
    };
    std::visit(
        [&](auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, CallExpr>) {
                if (is_aggregate_callee(node.callee)) {
                    for (auto& arg : node.args) {
                        if (arg != nullptr && is_hoistable_aggregate_argument(*arg)) {
                            std::string column = name(hoisted.size());
                            hoisted.push_back(std::move(*arg));
                            arg = make_expr_ptr(Expr{.node = ColumnRef{.name = std::move(column)}});
                        }
                    }
                    return;  // an aggregate's arguments hold no aggregate
                }
                for (auto& arg : node.args) {
                    visit(arg);
                }
                for (auto& named : node.named_args) {
                    visit(named.value);
                }
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr> ||
                                 std::is_same_v<T, LogicalExpr>) {
                visit(node.left);
                visit(node.right);
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                visit(node.operand);
            }
        },
        expr.node);
}

}  // namespace

auto hoist_aggregate_arguments(Expr expr, const std::function<std::string(std::size_t)>& name,
                               std::vector<Expr>& hoisted) -> Expr {
    hoist_in_place(expr, name, hoisted);
    return expr;
}

namespace {

auto carries_row_poison(const Node& node) -> bool;

}  // namespace

auto join_predicate_reads(const Expr& predicate, std::size_t side) -> std::vector<std::string> {
    std::vector<ColumnRef> refs;
    collect_expr_columns(predicate, refs);
    const JoinSide own = side == 0 ? JoinSide::Left : JoinSide::Right;
    std::vector<std::string> names;
    for (const auto& ref : refs) {
        if (!ref.lexical && (ref.side == JoinSide::Any || ref.side == own) &&
            std::ranges::find(names, ref.name) == names.end()) {
            names.push_back(ref.name);
        }
    }
    return names;
}

namespace {

/// `case { guard => field, else => alias }` (NULL for `alias` where
/// `old_column` is false).
auto guarded_case(const Expr& guard, const FieldSpec& field, bool old_column) -> Expr {
    std::vector<ExprPtr> args;
    args.push_back(make_expr_ptr(guard));
    args.push_back(make_expr_ptr(field.expr));
    args.push_back(make_expr_ptr(
        old_column ? Expr{ColumnRef{.name = field.alias}}
                   : Expr{CallExpr{.callee = "__null", .args = {}, .named_args = {}}}));
    return Expr{CallExpr{.callee = "__case", .args = std::move(args), .named_args = {}}};
}

}  // namespace

auto guarded_field_expr(const UpdateNode& update, const FieldSpec& field, bool old_column) -> Expr {
    if (update.guard() == nullptr) {
        return field.expr;
    }
    return guarded_case(*update.guard(), field, old_column);
}

namespace {

/// How an update's field treats poison: whether it passes on the poison of
/// the columns it reads (P1-P5), whether it makes poison of its own (a
/// `panic` it carries rather than collects where it is computed), and
/// whether a grouped field's hoisted aggregate argument holds a `panic`:
/// computed first as a row-local field, its poison reaches the field as an
/// input's would, whatever the columns it reads hold.
struct UpdateFieldPoison {
    bool passes_on = false;
    bool makes_poison = false;
    bool hoisted_panic = false;
    /// A `panic` in the field is collected where it is computed, or right
    /// above the update (`collected_above`), rather than carried.
    bool collects_panic = false;
};

/// `windowed`: the field runs over each row's window (a `window` clause).
/// One field (or stage) of an update; with `guard` (the guard as the update
/// evaluates it, over its stages' columns), as its `case` form.
auto classify_field(const FieldSpec& field, bool windowed, const Expr* guard) -> UpdateFieldPoison {
    // A field's hoistable aggregate arguments are computed first (without
    // `by`, its group is every row),
    // as row-local fields that carry their poison
    // (`grouped_update_carrying_poison`), so the field is classified as if
    // they were columns, and a `panic` left in it is one not hoisted.
    // A guarded field is `case { guard => expr, else => alias }`.
    const Expr expr = guard != nullptr ? guarded_case(*guard, field, true) : field.expr;
    std::vector<Expr> hoisted;
    const Expr classified =
        !windowed ? hoist_aggregate_arguments(
                        expr, [](std::size_t index) { return std::to_string(index); }, hoisted)
                  : expr;
    const auto rule = field_poison_rule(classified);
    const bool row_local = evaluation_needs(expr).row_local();
    bool passes_on = rule != FieldPoisonRule::Collects;
    bool makes_poison = contains_panic(classified);
    if (windowed) {
        passes_on =
            !makes_poison && (rule == FieldPoisonRule::Transparent ||
                              rule == FieldPoisonRule::Spread || rule == FieldPoisonRule::Ordered);
        makes_poison = false;
    } else if (!row_local) {
        // A field that reads its row's group or neighbours: rule P5. An
        // aggregate needs a group (`grouped_update_carrying_poison`); a
        // rolling call with its own window and an order-dependent call
        // need none. A `panic` inside it is collected where it is
        // computed, except as `lag`/`lead`'s `default`, whose kernel
        // poisons the edge rows itself, or in a hoisted argument.
        const auto* call = std::get_if<CallExpr>(&classified.node);
        const bool panic_default = rule == FieldPoisonRule::Ordered && call != nullptr &&
                                   std::ranges::none_of(call->args, [](const ExprPtr& arg) {
                                       return arg != nullptr && contains_panic(*arg);
                                   });
        // A coalesce's own `panic` fallback is made where the coalesce runs
        // (row-locally, after its aggregates), which carries it.
        const bool coalesce_panic =
            rule == FieldPoisonRule::Spread && call != nullptr && call->callee == "coalesce" &&
            std::ranges::all_of(call->args, [](const ExprPtr& arg) {
                return arg != nullptr && (is_panic_call(*arg) || !contains_panic(*arg));
            });
        passes_on = (!makes_poison || panic_default || coalesce_panic) &&
                    (rule == FieldPoisonRule::Ordered || rule == FieldPoisonRule::Spread);
        makes_poison = makes_poison && (panic_default || coalesce_panic);
    }
    // Row-locally a `Collects` field's `panic` poison is collected right
    // above the update; elsewhere one it does not make is collected where
    // it is computed (a hoisted argument's `panic` is no longer in it).
    const bool collects_panic =
        contains_panic(classified) && (rule == FieldPoisonRule::Collects || !makes_poison);
    return {.passes_on = passes_on,
            .makes_poison = makes_poison,
            .hoisted_panic = std::ranges::any_of(
                hoisted, [](const Expr& argument) { return contains_panic(argument); }),
            .collects_panic = collects_panic};
}

auto merge_stages(UpdateFieldPoison out, const UpdateFieldPoison& part) -> UpdateFieldPoison {
    out.passes_on = out.passes_on && part.passes_on;
    out.makes_poison = out.makes_poison || part.makes_poison;
    out.hoisted_panic = out.hoisted_panic || part.hoisted_panic;
    out.collects_panic = out.collects_panic || part.collects_panic;
    return out;
}

auto guard_stage_name(std::size_t index) -> std::string {
    return "\x1f"
           "guard_" +
           std::to_string(index);
}

auto stage_name(std::size_t index) -> std::string {
    return "\x1f"
           "ordered_" +
           std::to_string(index);
}

/// The classification of a placed field's stages, merged: each by its own
/// rule, a `Window` stage as a field of the window, any other as an
/// unguarded, unwindowed field.
auto classify_stages(const StagedField& staged) -> UpdateFieldPoison {
    UpdateFieldPoison out{.passes_on = true};
    for (const auto& stage : staged.stages) {
        out = merge_stages(
            out, classify_field(stage.field, stage.scope == EvaluationScope::Window, nullptr));
    }
    return out;
}

/// `update.fields()[index]`'s classification over its placement
/// (`stage_update_field`, as the runtime runs it): its stages', the guard's
/// (`stage_update_guard`), whose column every field's `case` form reads,
/// and its residue's as the update evaluates it (under the placed guard; in
/// the window unless its rolling calls were `Window` stages, after which it
/// runs row-locally).
auto classify_update_field(const UpdateNode& update, std::size_t index, bool windowed)
    -> UpdateFieldPoison {
    const auto staged = stage_update_field(update, index, windowed, stage_name);
    const auto guard = stage_update_guard(update, guard_stage_name, windowed);
    auto out = classify_stages(staged);
    if (update.guard() != nullptr) {
        out = merge_stages(out, classify_stages(guard));
    }
    // The residue is row-local, in a window too: it runs after the window,
    // over its stages' columns.
    return merge_stages(out,
                        classify_field(staged.residue, false,
                                       update.guard() != nullptr ? &guard.residue.expr : nullptr));
}

/// One part of a placed field (`stage_update_field`, `stage_update_guard`):
/// a stage, which computes the column `output`, or the residue (`output`
/// empty), as the update evaluates it; its classification by its own rule.
struct PlacedPart {
    UpdateFieldPoison poison;
    Expr expr;
    std::string output;
};

/// `update.fields()[index]`'s parts, in the order they run: its stages, the
/// guard's (whose column every field's `case` form reads), and its residue.
/// Each carries or collects the poison of what it reads by its own rule:
/// a stage that cannot carry (`rank`) does not make an independent
/// sibling's poison (`sum` of a `panic`) collected too.
auto placed_parts_of(const UpdateNode& update, const StagedField& staged, bool windowed)
    -> std::vector<PlacedPart> {
    std::vector<PlacedPart> parts;
    const auto add_stages = [&](const StagedField& placed) {
        for (const auto& stage : placed.stages) {
            parts.push_back(PlacedPart{
                .poison =
                    classify_field(stage.field, stage.scope == EvaluationScope::Window, nullptr),
                .expr = stage.field.expr,
                .output = stage.field.alias});
        }
    };
    add_stages(staged);
    const Expr* guard = nullptr;
    std::optional<StagedField> guard_staged;
    if (update.guard() != nullptr) {
        guard_staged = stage_update_guard(update, guard_stage_name, windowed);
        add_stages(*guard_staged);
        guard = &guard_staged->residue.expr;
    }
    parts.push_back(PlacedPart{
        .poison = classify_field(staged.residue, false, guard),
        .expr = guard != nullptr ? guarded_case(*guard, staged.residue, true) : staged.residue.expr,
        .output = {}});
    return parts;
}

auto placed_parts(const UpdateNode& update, std::size_t index, bool windowed)
    -> std::vector<PlacedPart> {
    return placed_parts_of(update, stage_update_field(update, index, windowed, stage_name),
                           windowed);
}

/// The column a guarded update's tuple field is read through, as a field
/// (`guarded_tuple_update`): never one of the input's, so what its parts
/// carry is the guard's alone.
constexpr const char* kTupleSourceColumn = "\x1ftuple_source";
constexpr const char* kTupleTargetColumn = "\x1ftuple_target";

/// The parts of a guarded update's tuple field read as a field: the
/// guard's stages and `case { guard => <source column>, else => old }`.
auto tuple_parts(const UpdateNode& update, bool windowed) -> std::vector<PlacedPart> {
    const StagedField staged{
        .stages = {},
        .residue = FieldSpec{.alias = kTupleTargetColumn,
                             .expr = Expr{ColumnRef{.name = kTupleSourceColumn}}}};
    return placed_parts_of(update, staged, windowed);
}

/// The columns `part` reads of the update's input and its earlier fields:
/// a stage column it reads stands for what that stage read
/// (`sources`, by output).
auto part_sources(const PlacedPart& part,
                  const std::map<std::string, std::vector<ColumnRef>>& sources)
    -> std::vector<ColumnRef> {
    std::vector<ColumnRef> refs;
    collect_expr_columns(part.expr, refs);
    std::vector<ColumnRef> out;
    for (const auto& ref : refs) {
        if (ref.lexical) {
            continue;
        }
        if (const auto it = sources.find(ref.name); it != sources.end()) {
            out.insert(out.end(), it->second.begin(), it->second.end());
        } else {
            out.push_back(ref);
        }
    }
    return out;
}

/// Whether the forward pass decides `update`'s poison policy: any unguarded
/// update (row-local, grouped, with order-dependent calls or tuple fields,
/// or under a `window` clause), and a guarded one, with `by` or without,
/// whose guard and fields, once what reads other rows is staged ahead
/// (`stage_update_guard`, `stage_update_field`), run on any subset of rows:
/// each field is its `case` form over the snapshot the guard reads, and the
/// runtime runs it on the matched rows alone (`guarded_update_in_stages`).
auto forward_update(const UpdateNode& update, bool windowed) -> bool {
    if (update.guard() == nullptr) {
        return true;
    }
    // A tuple field is a field per column reading its source's column
    // (`guarded_tuple_update`): row-local, it runs on any subset of rows.
    return is_subset_evaluable_expr(
               stage_update_guard(update, guard_stage_name, windowed).residue.expr) &&
           std::ranges::all_of(
               std::views::iota(std::size_t{0}, update.fields().size()), [&](std::size_t index) {
                   return is_subset_evaluable_expr(
                       stage_update_field(update, index, windowed, stage_name).residue.expr);
               });
}

/// The columns earlier fields of `update` wrote that field `index` reads
/// without carrying their poison on: a part that does not pass poison on
/// needs what it reads, through the stages it reads, present. Each is
/// collected right before the field runs (`FieldSpec::collect_first`), as
/// a collector between the field that wrote it and this one; the writer
/// carries its poison until then (SPEC.md 2.7, "Propagation").
auto read_without_carrying(const UpdateNode& update, std::size_t index, bool windowed)
    -> std::vector<std::string> {
    std::vector<std::string> out;
    std::map<std::string, std::vector<ColumnRef>> sources;
    for (const auto& part : placed_parts(update, index, windowed)) {
        auto refs = part_sources(part, sources);
        if (!part.poison.passes_on) {
            for (const auto& ref : refs) {
                if (!ref.lexical && earlier_writer(update, index, ref.name).has_value() &&
                    std::ranges::find(out, ref.name) == out.end()) {
                    out.push_back(ref.name);
                }
            }
        }
        if (!part.output.empty()) {
            sources.emplace(part.output, std::move(refs));
        }
    }
    return out;
}

}  // namespace

auto filter_predicate_poison(const Expr& predicate, const PoisonState& input)
    -> FilterPredicatePoison {
    const auto staged = stage_filter_predicate(predicate, stage_name);
    FilterPredicatePoison out;
    // Part by part, as `forward_reads_before` decides an update's field: a
    // stage that cannot pass poison on needs what it reads (through the
    // stages it reads) present, and does not make an independent stage's
    // poison collected too.
    std::map<std::string, std::vector<ColumnRef>> sources;
    std::set<std::string> poisoned_stages;
    const auto reads_poison = [&](const Expr& expr) {
        std::vector<ColumnRef> refs;
        collect_expr_columns(expr, refs);
        return std::ranges::any_of(refs, [&](const ColumnRef& ref) {
            return !ref.lexical && (input.contains(ref.name) || poisoned_stages.contains(ref.name));
        });
    };
    for (const auto& stage : staged.stages) {
        const auto poison =
            classify_field(stage.field, stage.scope == EvaluationScope::Window, nullptr);
        const PlacedPart part{
            .poison = poison, .expr = stage.field.expr, .output = stage.field.alias};
        auto read = part_sources(part, sources);
        const bool passes = poison.passes_on && !poison.collects_panic;
        if (!passes) {
            out.collected.insert(out.collected.end(), read.begin(), read.end());
        }
        if (poison.makes_poison ||
            (passes && (poison.hoisted_panic || reads_poison(stage.field.expr)))) {
            poisoned_stages.insert(stage.field.alias);
        }
        sources.emplace(stage.field.alias, std::move(read));
    }
    // The mask carries the residue's poison by a row-local rule of its own.
    const auto rule = field_poison_rule(staged.residue.expr);
    const bool masks = (rule == FieldPoisonRule::Transparent ||
                        rule == FieldPoisonRule::Inspecting || rule == FieldPoisonRule::Nested) &&
                       (staged.stages.empty() || evaluation_needs(staged.residue.expr).row_local());
    const PlacedPart residue{.poison = {}, .expr = staged.residue.expr, .output = {}};
    if (masks) {
        out.mask_poisoned = reads_poison(staged.residue.expr);
    } else {
        const auto read = part_sources(residue, sources);
        out.collected.insert(out.collected.end(), read.begin(), read.end());
    }
    return out;
}

auto update_collects_panic(const UpdateNode& update) -> bool {
    const bool holds = (update.guard() != nullptr && contains_panic(*update.guard())) ||
                       std::ranges::any_of(update.fields(), [](const FieldSpec& field) {
                           return contains_panic(field.expr);
                       });
    if (!holds) {
        return false;
    }
    // A guarded update over a field or guard that reads other rows has no
    // forward rule of its own: kept a barrier. A tuple source's `panic` sees no row of the update's
    // input, so no rewrite below the update changes which rows reach it.
    if (!forward_update(update, false)) {
        return true;
    }
    // A field a later field reads without carrying it on has its column
    // collected inside the update, right before that reader runs.
    const auto& fields = update.fields();
    std::vector<bool> collected(fields.size(), false);
    for (std::size_t index = 0; index < fields.size(); ++index) {
        for (const auto& name : read_without_carrying(update, index, false)) {
            if (const auto writer = earlier_writer(update, index, name)) {
                collected[*writer] = true;
            }
        }
    }
    for (std::size_t index = 0; index < fields.size(); ++index) {
        if (classify_update_field(update, index, false).collects_panic ||
            (contains_panic(fields[index].expr) && collected[index])) {
            return true;
        }
    }
    return false;
}

namespace {

/// The fields of `update` that carry the poison of a `panic` no carrying rule
/// covers (`FieldPoisonRule::Collects`, row-local): collected right above the
/// update, so that it fails for every row that reaches it (SPEC.md 7.1,
/// "Plan rewrites"), as when the update collected it itself.
auto collected_above(const Node& node) -> std::vector<std::string> {
    std::vector<std::string> out;
    if (node.kind() != NodeKind::Update) {
        return out;
    }
    const auto& update = node_cast<UpdateNode>(node);
    for (const auto& field : update.fields()) {
        const Expr expr = guarded_field_expr(update, field);
        if (field.carry_poison && contains_panic(expr) && evaluation_needs(expr).row_local() &&
            field_poison_rule(expr) == FieldPoisonRule::Collects) {
            out.push_back(field.alias);
        }
    }
    return out;
}

/// Whether a field reads other rows through calls whose rules carry what
/// they read (an aggregate or rolling call, `Spread`; an ordered one,
/// `Ordered`), so that a row that may not exist among them poisons the rows
/// whose group, frame, offset or prefix reads it (SPEC.md 2.7) instead of
/// being collected.
auto carries_rows_it_reads(const Expr& expr) -> bool {
    if (evaluation_needs(expr).row_local()) {
        return false;
    }
    const auto rule = field_poison_rule(expr);
    return rule == FieldPoisonRule::Spread || rule == FieldPoisonRule::Ordered;
}

/// What an update's placement (`stage_update_field`, and under a guard
/// `stage_update_guard`, as the runtime runs them) reads of rows other than
/// its own, over every stage and residue: one description, which each kind
/// of uncertainty asks its own question of. A row that may not exist matters
/// to a piece that reads other rows, and is carried when every such piece
/// carries what it reads (`carries_rows_it_reads`); a row whose place is
/// unknown matters only to a piece whose result depends on the rows' order
/// (`EvaluationNeeds::in_order`, which counts every call it cannot classify).
struct PlacementReads {
    /// A piece reads other rows (its group, neighbours, frame, prefix).
    bool reads_rows = false;
    /// Every piece that reads other rows carries a row that may not exist
    /// among them into the rows that read it.
    bool carried = true;
    /// A piece's result depends on the order of the rows it reads.
    bool reads_order = false;

    /// It reads other rows, and carries a row that may not exist among them
    /// into the rows that read it.
    [[nodiscard]] auto carries_rows() const -> bool { return reads_rows && carried; }

    void add(const Expr& piece) {
        reads_order = reads_order || evaluation_needs(piece).in_order;
        if (evaluation_needs(piece).row_local()) {
            return;
        }
        reads_rows = true;
        carried = carried && carries_rows_it_reads(piece);
    }
    void add(const StagedField& staged) {
        for (const auto& stage : staged.stages) {
            add(stage.field.expr);
        }
        add(staged.residue.expr);
    }
};

/// `update.fields()[index]`'s placement reads: its own stages and residue,
/// and under a guard the guard's, whose column every field's `case` form
/// reads.
auto field_reads(const UpdateNode& update, std::size_t index) -> PlacementReads {
    PlacementReads out;
    out.add(stage_update_field(update, index, false, stage_name));
    if (update.guard() != nullptr) {
        out.add(stage_update_guard(update, guard_stage_name));
    }
    return out;
}

/// Every field's placement reads merged; none when `update` does not run
/// by its placement (a tuple field binds its source by position, and a
/// guarded update the forward pass does not decide reads its input whole).
auto update_reads(const UpdateNode& update) -> std::optional<PlacementReads> {
    if (!update.tuple_fields().empty() ||
        (update.guard() != nullptr && !forward_update(update, false))) {
        return std::nullopt;
    }
    PlacementReads out;
    for (std::size_t index = 0; index < update.fields().size(); ++index) {
        const auto field = field_reads(update, index);
        out.reads_rows = out.reads_rows || field.reads_rows;
        out.carried = out.carried && field.carried;
        out.reads_order = out.reads_order || field.reads_order;
    }
    return out;
}

/// Whether `node` keeps each row's row poison with the row and reads no
/// other row, so that a row-poisoned row below it stays row-poisoned above.
// NOLINTNEXTLINE(misc-no-recursion)
auto carries_row_poison(const Node& node) -> bool {
    switch (node.kind()) {
        case NodeKind::Filter:
        case NodeKind::Project:
        case NodeKind::Rename:
        case NodeKind::Rbind:
            return true;
        case NodeKind::Order:
            return !node_cast<OrderNode>(node).keys().empty();
        case NodeKind::Update: {
            const auto& update = node_cast<UpdateNode>(node);
            // Over its placement, as the runtime runs it (`update_reads`):
            // a row-local piece keeps a row's poison with it, and one that
            // reads other rows through a call whose rule carries poison (an
            // aggregate or rolling call, `Spread`; an ordered one,
            // `Ordered`) carries a row that may not exist into the rows
            // whose group, frame, offset or prefix reads it (SPEC.md 2.7):
            // `apply_group_poison`, `spread_rows`, `apply_ordered_poison`.
            // A guarded update runs its guard and fields as `case` forms
            // over its stages' columns, with or without `by`, when the
            // forward pass decides it.
            const auto reads = update_reads(update);
            return reads.has_value() && reads->carried;
        }
        case NodeKind::Window:
            // As the update it runs, which settles its fields.
            return node.children().size() == 1 && node.children().front() != nullptr &&
                   carries_row_poison(*node.children().front());
        default:
            return false;
    }
}

auto join_expands(const JoinNode& join) -> bool {
    return join_expands_poisoned_keys(join.kind(), join.predicate().has_value(), join.keys().size(),
                                      join.null_match(), join.expect(), join.take(), join.suffix());
}

/// The keys of child `index` that `join` does not carry, collected under it
/// (SPEC.md 2.7, *Joins*).
auto join_uncarried_keys(const JoinNode& join, std::size_t index) -> std::vector<std::string> {
    return join_uncarried_keys(join.kind(), join.predicate().has_value(), join.keys(),
                               join.null_match(), join.expect(), join.take(), join.suffix(), index);
}

/// Whether `join` keeps row poison from its child `index` with the rows
/// built from it: an output row exists only if its input rows do, on a side
/// whose rows decide nothing else -- not a side whose rows only pad or test
/// the other's (a left join's right side, a semi join's), nor one under a
/// match selection, an assertion or a suffix clause (which would rename the
/// hidden column). Elsewhere it is collected under the join.
auto join_takes_row_poison(const JoinNode& join, std::size_t index) -> bool {
    const bool plain = join.take() == MatchSelection::All && !join.expect().asserts_anything() &&
                       !join.suffix().present;
    if (!plain) {
        return false;
    }
    const JoinKind kind = join.kind();
    if (index == 0) {
        return kind == JoinKind::Inner || kind == JoinKind::Left || kind == JoinKind::Semi ||
               kind == JoinKind::Anti || kind == JoinKind::Cross || kind == JoinKind::Asof;
    }
    return kind == JoinKind::Inner || kind == JoinKind::Right || kind == JoinKind::Cross;
}

/// The columns of child `index` of `node` that `node` reads as keys, whose
/// poison is collected under it (`CollectPoisonNode`): grouped-update
/// (under a `window` clause too), `head`/`tail` group, top-k, distinct and
/// `resample` keys. `all` for a distinct (every column is a key). A sort
/// collects none: it unplaces the rows (`kUnplacedColumn`).
struct KeyColumns {
    std::vector<std::string> names;
    bool all = false;
};

auto key_columns(const Node& node) -> KeyColumns {
    KeyColumns keys;
    const auto add = [&](const std::vector<ColumnRef>& refs) {
        for (const auto& ref : refs) {
            keys.names.push_back(ref.name);
        }
    };
    switch (node.kind()) {
        case NodeKind::TopK: {
            const auto& topk = node_cast<TopKNode>(node);
            if (topk.keys().empty()) {
                break;
            }
            for (const auto& key : topk.keys()) {
                keys.names.push_back(key.name);
            }
            add(topk.group_by());
            break;
        }
        case NodeKind::Head:
            add(node_cast<HeadNode>(node).group_by());
            break;
        case NodeKind::Tail:
            add(node_cast<TailNode>(node).group_by());
            break;
        case NodeKind::Update: {
            const auto& update = node_cast<UpdateNode>(node);
            if (update.tuple_fields().empty() && update.guard() == nullptr) {
                add(update.group_by());
            }
            break;
        }
        case NodeKind::Distinct:
            keys.all = true;
            break;
        case NodeKind::Resample:
            add(node_cast<ResampleNode>(node).group_by());
            break;
        default:
            break;
    }
    return keys;
}

/// Whether `node` takes unplaced rows (`kUnplacedColumn`) from its input:
/// it keeps each row's column with the row and depends on no row's
/// position, or (an aggregate whose results do not depend on the rows'
/// order) it drops the column. Everything else collects it.
auto takes_unplaced(const Node& node) -> bool {
    switch (node.kind()) {
        case NodeKind::Filter:
            // A predicate that reads its rows in order reads where an
            // unplaced row is: collected below it.
            return evaluation_needs(node_cast<FilterNode>(node).predicate()).order_independent();
        case NodeKind::Project:
        case NodeKind::Rename:
        case NodeKind::Rbind:
            // An unplaced row stays unplaced among the rows of its operand.
            return true;
        case NodeKind::Order:
            // Sorted again, an unplaced row stays unplaced: its place among
            // the rows its new keys tie with is not known.
            return !node_cast<OrderNode>(node).keys().empty();
        case NodeKind::Update: {
            // Over its placement (`update_reads`), grouped or guarded or
            // not: an unplaced row stays unplaced through every piece whose
            // result does not depend on the rows' order (a row-local
            // expression, an order-independent aggregate). One that does
            // (`first`, `last`, an ordered or rolling call, `rank`, a call it
            // cannot classify) collects it below the update.
            const auto reads = update_reads(node_cast<UpdateNode>(node));
            return reads.has_value() && !reads->reads_order;
        }
        case NodeKind::Aggregate:
            return std::ranges::none_of(
                node_cast<AggregateNode>(node).aggregations(), [](const AggSpec& spec) {
                    return spec.func == AggFunc::First || spec.func == AggFunc::Last ||
                           spec.func == AggFunc::FirstNull || spec.func == AggFunc::LastNull ||
                           spec.func == AggFunc::Ewma || spec.func == AggFunc::JoinText;
                });
        default:
            return false;
    }
}

/// Whether `node` takes row poison from its input `child`: it carries it
/// (`carries_row_poison`), collects it for the rows it keeps (`head`,
/// `tail`, top-k), or is a join that keeps it on that side
/// (`join_takes_row_poison`).
auto takes_row_poison(const Node& node, const Node& child) -> bool {
    switch (node.kind()) {
        case NodeKind::Head:
        case NodeKind::Tail:
        case NodeKind::TopK:
            return true;
        case NodeKind::Join:
            return join_takes_row_poison(node_cast<JoinNode>(node),
                                         &child == node.children().front().get() ? 0 : 1);
        default:
            return carries_row_poison(node);
    }
}

/// A `head`, `tail`, top-k or a filter fused with a `head`/`tail`: which
/// rows it keeps depends on every row before them, so a kept row that may not
/// exist is collected right above it.
auto keeps_rows_by_position(const Node& node) -> bool {
    return node.kind() == NodeKind::Head || node.kind() == NodeKind::Tail ||
           node.kind() == NodeKind::TopK || node.kind() == NodeKind::FilterHead ||
           node.kind() == NodeKind::FilterTail;
}

// NOLINTNEXTLINE(misc-no-recursion)
void remove_collectors(Node& node) {
    for (auto& child : node.mutable_children()) {
        while (child != nullptr && child->kind() == NodeKind::CollectPoison) {
            NodePtr inner = std::move(child->mutable_children().front());
            child = std::move(inner);
        }
        if (child != nullptr) {
            remove_collectors(*child);
        }
    }
}

// NOLINTNEXTLINE(misc-no-recursion)
void max_node_id(const Node& node, std::uint64_t& max) {
    max = std::max(max, node.id().value);
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            max_node_id(*child, max);
        }
    }
}

/// True when an expression of `node` itself, not of its children, calls
/// `panic`.
// NOLINTNEXTLINE(misc-no-recursion)
auto node_holds_panic(const Node& plan) -> bool {
    switch (plan.kind()) {
        case NodeKind::Filter:
            return contains_panic(node_cast<FilterNode>(plan).predicate());
        case NodeKind::FilterHead:
            return contains_panic(node_cast<FilterHeadNode>(plan).predicate());
        case NodeKind::FilterTail:
            return contains_panic(node_cast<FilterTailNode>(plan).predicate());
        case NodeKind::Update: {
            const auto& update = node_cast<UpdateNode>(plan);
            return std::ranges::any_of(update.fields(),
                                       [](const FieldSpec& f) { return contains_panic(f.expr); }) ||
                   (update.guard() != nullptr && contains_panic(*update.guard())) ||
                   std::ranges::any_of(update.tuple_fields(), [](const TupleFieldSpec& t) {
                       return t.source != nullptr && plan_contains_panic(*t.source);
                   });
        }
        case NodeKind::Join: {
            const auto& predicate = node_cast<JoinNode>(plan).predicate();
            return predicate.has_value() && contains_panic(*predicate);
        }
        case NodeKind::ExternCall:
            return std::ranges::any_of(node_cast<ExternCallNode>(plan).args(),
                                       [](const Expr& expr) { return contains_panic(expr); });
        case NodeKind::Map:
            return std::ranges::any_of(node_cast<MapNode>(plan).fields(),
                                       [](const FieldSpec& f) { return contains_panic(f.expr); });
        default:
            return false;
    }
}

/// Whether the forward pass decides `node`'s poison policy from its inputs
/// by a rule of its own: the row-local operators, the limits, `distinct`
/// (which collects every column it compares), `rbind`, aggregates, windows
/// and resampling. A join has its rule in `settle`; any other operator needs
/// every column its input may hold poisoned present.
auto forward_migrated(const Node& node, bool windowed) -> bool {
    switch (node.kind()) {
        case NodeKind::Filter:
        case NodeKind::Project:
        case NodeKind::Rename:
        case NodeKind::Head:
        case NodeKind::Tail:
        case NodeKind::FilterHead:
        case NodeKind::FilterTail:
        case NodeKind::Distinct:
        case NodeKind::Rbind:
        case NodeKind::Aggregate:
        case NodeKind::Resample:
        case NodeKind::Window:
            return true;
        case NodeKind::Order:
            return !node_cast<OrderNode>(node).keys().empty();
        case NodeKind::TopK:
            return !node_cast<TopKNode>(node).keys().empty();
        case NodeKind::Update:
            return forward_update(node_cast<UpdateNode>(node), windowed);
        default:
            return false;
    }
}

/// The columns of `refs` that `input` may hold poisoned, each once.
auto poisoned_reads(const std::vector<ColumnRef>& refs, const PoisonState& input,
                    std::vector<std::string>& out) {
    for (const auto& ref : refs) {
        if (!ref.lexical && input.contains(ref.name) &&
            std::ranges::find(out, ref.name) == out.end()) {
            out.push_back(ref.name);
        }
    }
}

/// The forward transfer of a migrated operator's own reads: what it needs
/// present, collected just before it, given only what its input may hold.
/// A row-local update's fields are marked here, without asking consumers.
auto forward_reads_before(Node& node, const PoisonState& input, bool windowed)
    -> std::vector<std::string> {
    std::vector<std::string> before;
    switch (node.kind()) {
        case NodeKind::Update: {
            auto& update = node_cast<UpdateNode>(node);
            // What each field sees may hold poison: the input, with the
            // fields before it written over it.
            PoisonState seen = input;
            // Part by part, in the order they run: a part's output may hold
            // poison when it makes some, or passes on what it reads (a
            // column that may hold poison, or a stage's output that may). A
            // part that does not pass poison on needs what it reads present:
            // that is collected below the update, through the stages it
            // reads; it does not stop an independent part carrying its own.
            // Whether the residue's output may hold poison: what the field
            // carries. `index` is the field's; a tuple field's is past the
            // fields (it reads no earlier field: a guarded update's fields
            // read its input).
            const auto run_parts = [&](const std::vector<PlacedPart>& parts, std::size_t index,
                                       bool reads_rows) {
                bool residue = false;
                std::map<std::string, std::vector<ColumnRef>> sources;
                std::set<std::string> poisoned_stages;
                for (const auto& part : parts) {
                    const auto& poison = part.poison;
                    std::vector<ColumnRef> refs;
                    collect_expr_columns(part.expr, refs);
                    const bool reads_poison = std::ranges::any_of(refs, [&](const ColumnRef& ref) {
                        return !ref.lexical &&
                               (seen.contains(ref.name) || poisoned_stages.contains(ref.name));
                    });
                    const bool carries =
                        poison.makes_poison ||
                        (poison.passes_on && (reads_poison || poison.hoisted_panic || reads_rows));
                    auto read = part_sources(part, sources);
                    if (!(carries && poison.passes_on)) {
                        // Only the input's columns are collected below the
                        // update; an earlier field's value is collected
                        // right before this field (`collect_first`).
                        std::vector<ColumnRef> collected = read;
                        std::erase_if(collected, [&](const ColumnRef& ref) {
                            return earlier_writer(update, index, ref.name).has_value();
                        });
                        poisoned_reads(collected, input, before);
                    }
                    if (part.output.empty()) {
                        residue = carries;
                    } else {
                        if (carries) {
                            poisoned_stages.insert(part.output);
                        }
                        sources.emplace(part.output, std::move(read));
                    }
                }
                return residue;
            };
            for (std::size_t index = 0; index < update.fields().size(); ++index) {
                auto& field = update.mutable_fields()[index];
                // What it reads of earlier fields without carrying it on is
                // collected right before it runs: clean from there on.
                field.collect_first.clear();
                for (auto& name : read_without_carrying(update, index, windowed)) {
                    if (seen.contains(name)) {
                        seen.erase(name);
                        field.collect_first.push_back(std::move(name));
                    }
                }
                // A field that reads other rows reads the rows that may not
                // exist among them, too.
                const bool reads_rows =
                    input.contains(kRowPoisonColumn) && field_reads(update, index).carries_rows();
                field.carry_poison =
                    run_parts(placed_parts(update, index, windowed), index, reads_rows);
                if (update.guard() == nullptr) {
                    if (field.carry_poison) {
                        seen.insert(field.alias);
                    } else {
                        seen.erase(field.alias);
                    }
                }
            }
            // A guarded update's tuple field is a field per column it
            // assigns, reading the source's column (`guarded_tuple_update`):
            // the guard's parts are decided as for any field, whatever the
            // update's other fields, and what the guard carries marks it.
            // Its source's poison and the old cells' are added where the
            // source is settled (`settle_tuple_sources`).
            if (update.guard() != nullptr && !update.tuple_fields().empty()) {
                const bool guard_carries =
                    run_parts(tuple_parts(update, windowed), update.fields().size(),
                              input.contains(kRowPoisonColumn) &&
                                  !evaluation_needs(*update.guard()).row_local());
                for (auto& tuple : update.mutable_tuple_fields()) {
                    tuple.carry_poison = guard_carries;
                }
            }
            break;
        }
        case NodeKind::Filter: {
            const auto& predicate = node_cast<FilterNode>(node).predicate();
            poisoned_reads(filter_predicate_poison(predicate, input).collected, input, before);
            break;
        }
        case NodeKind::FilterHead:
        case NodeKind::FilterTail: {
            // As a filter: a predicate that does not pass poison on collects
            // what it reads first.
            const Expr& predicate = node.kind() == NodeKind::FilterHead
                                        ? node_cast<FilterHeadNode>(node).predicate()
                                        : node_cast<FilterTailNode>(node).predicate();
            poisoned_reads(filter_predicate_poison(predicate, input).collected, input, before);
            break;
        }
        case NodeKind::Head:
        case NodeKind::Tail: {
            const auto& count = node.kind() == NodeKind::Head
                                    ? node_cast<HeadNode>(node).count_expr()
                                    : node_cast<TailNode>(node).count_expr();
            std::vector<ColumnRef> refs;
            collect_expr_columns(count, refs);
            poisoned_reads(refs, input, before);
            break;
        }
        default:
            break;
    }
    return before;
}

auto settle(Node& node, const SourcePoison* sources, std::uint64_t& next_id, bool windowed)
    -> PoisonState;

/// The tuple sources of `update`, settled as plans of their own, and what
/// their columns bring into `out`. A tuple binds the source's columns by
/// position, so a source row that may not exist or whose place is unknown
/// is collected at the source's root; a column that may hold poison makes
/// each alias of its tuple one that may (the IR does not know which column
/// is which), and the merge form (`update = expr`) passes the source's own
/// column names on.
void settle_tuple_sources(UpdateNode& update, const SourcePoison* sources, std::uint64_t& next_id,
                          const PoisonState& input, PoisonState& out) {
    const bool guarded = update.guard() != nullptr;
    for (auto& tuple : update.mutable_tuple_fields()) {
        if (tuple.source == nullptr) {
            continue;
        }
        auto from = settle(*tuple.source, sources, next_id, /*windowed=*/false);
        std::vector<std::string> positional;
        for (const char* name : {kRowPoisonColumn, kUnplacedColumn}) {
            if (from.erase(name) != 0) {
                positional.emplace_back(name);
            }
        }
        if (!positional.empty()) {
            auto collector = std::make_unique<CollectPoisonNode>(NodeId{next_id++},
                                                                 std::move(positional), false);
            collector->add_child(std::move(tuple.source));
            tuple.source = std::move(collector);
        }
        for (const char* name : {kRowPoisonColumn, kUnplacedColumn}) {
            from.erase(name);
        }
        // What the forward pass decided of the guard, read as the field's
        // (`forward_reads_before`); false without a guard.
        const bool guard_poisoned = guarded && tuple.carry_poison;
        // The columns it assigns: its aliases, or the source's own names
        // when the plan says which they are. What the plan's schema says
        // makes this precise, never decides what is collected: unknown,
        // every column may be one.
        std::optional<std::vector<std::string>> targets;
        if (!tuple.aliases.empty()) {
            targets = tuple.aliases;
        } else if (const auto schema = infer_schema(*tuple.source);
                   schema.is_known() && !schema.is_open()) {
            targets.emplace();
            for (const auto& field : schema.fields()) {
                targets->push_back(field.name);
            }
        }
        if (guarded) {
            // Each column it assigns is a guarded field reading the source's
            // column: it carries when the guard may be undecided, the
            // source's column may hold poison, or a rejected row's old cell
            // may (`apply_guarded_update` keeps it only on a carrying route).
            const bool old_poisoned =
                targets.has_value()
                    ? std::ranges::any_of(
                          *targets, [&](const std::string& name) { return input.contains(name); })
                    : input.any_column() ||
                          std::ranges::any_of(input.named(), [](const std::string& name) {
                              return !is_optional_hidden_column(name);
                          });
            tuple.carry_poison = guard_poisoned || !from.empty() || old_poisoned;
        }
        if (tuple.aliases.empty()) {
            out.merge(from);
            if (guard_poisoned) {
                // A guard undecided on a row poisons each column it assigns.
                if (targets.has_value()) {
                    for (const auto& name : *targets) {
                        out.insert(name);
                    }
                } else {
                    out.set_any_column();
                }
            }
            continue;
        }
        for (const auto& alias : tuple.aliases) {
            if (!from.empty() || guard_poisoned) {
                out.insert(alias);
            } else if (!guarded) {
                // A guarded one keeps the old cell on the rows it rejects.
                out.erase(alias);
            }
        }
    }
}

/// Bottom-up: the output columns of `node` that may hold poison, given the
/// marks. A transparent field keeps its mark only when it reads such a
/// column; otherwise carrying would only cost it the parallel route.
auto settle(Node& node, const SourcePoison* sources, std::uint64_t& next_id, bool windowed)
    -> PoisonState {
    std::vector<PoisonState> inputs;
    const bool window = node.kind() == NodeKind::Window;
    for (auto& child : node.mutable_children()) {
        inputs.push_back(child != nullptr ? settle(*child, sources, next_id, window)
                                          : PoisonState{});
    }
    // The forward pass: what each input must have collected just before
    // `node`: a migrated operator's own reads, a join's predicate reads, and
    // for any other operator every column its input may hold poisoned.
    std::vector<std::vector<std::string>> before(inputs.size());
    std::vector<bool> every_column(inputs.size(), false);
    {
        const bool migrated = forward_migrated(node, windowed);
        if (migrated && inputs.size() == 1) {
            before.front() = forward_reads_before(node, inputs.front(), windowed);
        } else if (node.kind() == NodeKind::Join) {
            // A join reads its predicate's columns, each on its own side
            // (its keys: `join_uncarried_keys` below). Every other column's
            // poison goes through with the rows built from it.
            const auto& join = node_cast<JoinNode>(node);
            if (join.predicate().has_value()) {
                for (std::size_t index = 0; index < inputs.size(); ++index) {
                    for (auto& name : join_predicate_reads(*join.predicate(), index)) {
                        if (inputs[index].contains(name)) {
                            before[index].push_back(std::move(name));
                        }
                    }
                }
            }
        } else if (!migrated) {
            // No rule of its own: it reads every column its input may hold
            // poisoned, so all are collected just before it.
            for (std::size_t index = 0; index < inputs.size(); ++index) {
                for (const auto& name : inputs[index].named()) {
                    if (!is_optional_hidden_column(name)) {
                        before[index].push_back(name);
                    }
                }
                // Columns it cannot name: every column is collected.
                every_column[index] = inputs[index].any_column();
            }
        }
        for (std::size_t index = 0; index < inputs.size(); ++index) {
            for (const auto& name : before[index]) {
                inputs[index].erase(name);
            }
            if (every_column[index]) {
                inputs[index].clear_columns();
            }
        }
    }
    // A key that may be poisoned is collected under its operator, after the
    // rows dropped below it are gone.
    for (std::size_t index = 0; index < inputs.size(); ++index) {
        auto& slot = node.mutable_children()[index];
        const KeyColumns keys = key_columns(node);
        std::vector<std::string> poisoned = std::move(before[index]);
        if (keys.all) {
            // Collects the whole table, the row state with it.
            poisoned.insert(poisoned.end(), inputs[index].named().begin(),
                            inputs[index].named().end());
            if (inputs[index].contains(kUnplacedColumn) &&
                std::ranges::find(poisoned, kUnplacedColumn) == poisoned.end()) {
                poisoned.emplace_back(kUnplacedColumn);
            }
        } else {
            for (const auto& name : keys.names) {
                if (inputs[index].contains(name) &&
                    std::ranges::find(poisoned, name) == poisoned.end()) {
                    poisoned.push_back(name);
                }
            }
        }
        if (node.kind() == NodeKind::Join) {
            for (auto& name : join_uncarried_keys(node_cast<JoinNode>(node), index)) {
                if (inputs[index].contains(name) &&
                    std::ranges::find(poisoned, name) == poisoned.end()) {
                    poisoned.push_back(std::move(name));
                }
            }
        }
        // Unplaced rows reaching an operator that depends on where rows are.
        if (inputs[index].contains(kUnplacedColumn) && !keys.all && !takes_unplaced(node)) {
            poisoned.emplace_back(kUnplacedColumn);
        }
        // A row that may not exist (an aggregate's group of a poisoned key)
        // reaching an operator that does not take row poison: collected under
        // it, not under the carriers between (a filter may drop the row). A
        // join takes it on the sides its kind keeps. A row that may not exist
        // which a `head`, `tail` or top-k kept is collected right above the
        // limit, whatever takes it.
        if (slot != nullptr && inputs[index].contains(kRowPoisonColumn) &&
            (!takes_row_poison(node, *slot) || keeps_rows_by_position(*slot)) &&
            std::ranges::find(poisoned, kRowPoisonColumn) == poisoned.end()) {
            poisoned.emplace_back(kRowPoisonColumn);
        }
        if (slot != nullptr) {
            for (auto& alias : collected_above(*slot)) {
                if (inputs[index].contains(alias) &&
                    std::ranges::find(poisoned, alias) == poisoned.end()) {
                    poisoned.push_back(std::move(alias));
                }
            }
        }
        if (slot == nullptr) {
            continue;
        }
        if (!poisoned.empty() || every_column[index] || (keys.all && !inputs[index].empty())) {
            for (const auto& name : poisoned) {
                inputs[index].erase(name);
            }
            if (keys.all) {
                inputs[index] = PoisonState{};
            }
            auto collector = std::make_unique<CollectPoisonNode>(
                NodeId{next_id++}, std::move(poisoned), keys.all, every_column[index]);
            collector->add_child(std::move(slot));
            slot = std::move(collector);
        }
    }
    PoisonState input = inputs.size() == 1 ? inputs.front() : PoisonState{};
    switch (node.kind()) {
        case NodeKind::Scan: {
            // The source's poisoned columns, all passed on: the first
            // operator that needs one present collects it.
            const auto& scan = node_cast<ScanNode>(node);
            PoisonState out;
            if (sources != nullptr) {
                if (const auto it = sources->find(scan.source_name()); it != sources->end()) {
                    for (const auto& name : it->second) {
                        if (name == kAnyColumn) {
                            out.set_any_column();
                            continue;
                        }
                        out.insert(name);
                    }
                }
            }
            return out;
        }
        case NodeKind::Rbind: {
            PoisonState out;
            for (const auto& from : inputs) {
                out.merge(from);
            }
            return out;
        }
        case NodeKind::Construct: {
            node_cast<ConstructNode>(node).set_passes_poison(true);
            PoisonState out;
            const auto& construct = node_cast<ConstructNode>(node);
            if (sources != nullptr && sources->contains(kLiteralSources)) {
                for (const auto& column : construct.columns()) {
                    if (column.expr_node == nullptr) {
                        out.insert(column.name);
                    }
                }
            }
            return out;
        }
        case NodeKind::Filter: {
            // A row whose predicate is poisoned, by its own `panic` or by a
            // column it reads that passes poison on, is kept as a row that
            // may not exist, collected under the first operator above that
            // does not take it: `x != 2 && y > 0` is false for a row with
            // x == 2 whether or not its y is poisoned.
            auto& filter = node_cast<FilterNode>(node);
            const bool mask_poisoned =
                filter_predicate_poison(filter.predicate(), input).mask_poisoned;
            // A predicate that reads its rows in order reads the rows below
            // that may not exist, too: its ordered and rolling calls carry
            // them into the rows whose offset, prefix or frame spans them
            // (`apply_ordered_poison`, `spread_rows`). Unplaced rows are
            // collected below it (`takes_unplaced`).
            const bool reads_row_state = input.contains(kRowPoisonColumn) &&
                                         !evaluation_needs(filter.predicate()).order_independent();
            filter.set_carry_row_poison(contains_panic(filter.predicate()) || reads_row_state ||
                                        mask_poisoned);
            PoisonState out = input;
            if (filter.carry_row_poison()) {
                out.insert(kRowPoisonColumn);
            }
            return out;
        }
        case NodeKind::Head:
        case NodeKind::Tail:
            // Row poison it keeps is collected right above it (`settle`'s
            // parent, `keeps_rows_by_position`).
            return input;
        case NodeKind::Order: {
            // A row whose key may be poisoned is unplaced (`kUnplacedColumn`).
            auto& order = node_cast<OrderNode>(node);
            const bool unplaces = std::ranges::any_of(
                order.keys(), [&](const OrderKey& key) { return input.contains(key.name); });
            order.set_unplaces_poisoned_keys(unplaces);
            PoisonState out = input;
            if (unplaces) {
                out.insert(kUnplacedColumn);
            }
            return out;
        }
        case NodeKind::FilterHead:
        case NodeKind::FilterTail: {
            const bool head = node.kind() == NodeKind::FilterHead;
            const Expr& predicate = head ? node_cast<FilterHeadNode>(node).predicate()
                                         : node_cast<FilterTailNode>(node).predicate();
            std::vector<ColumnRef> refs;
            collect_expr_columns(predicate, refs);
            const bool reads = std::ranges::any_of(refs, [&](const ColumnRef& ref) {
                return !ref.lexical && input.contains(ref.name);
            });
            if (head) {
                node_cast<FilterHeadNode>(node).set_reads_poison(reads);
            } else {
                node_cast<FilterTailNode>(node).set_reads_poison(reads);
            }
            // A kept row whose predicate is poisoned may not exist: collected
            // right above it (`keeps_rows_by_position`).
            PoisonState out = input;
            if (reads || contains_panic(predicate)) {
                out.insert(kRowPoisonColumn);
            }
            return out;
        }
        case NodeKind::TopK: {
            node_cast<TopKNode>(node).set_carry_poison(!input.empty());
            return input;  // row poison it keeps: as for `head`
        }
        case NodeKind::Window: {
            // The update below settled its fields; what may be poisoned
            // above is what it passes on.
            node_cast<WindowNode>(node).set_carry_poison(!input.empty());
            return input;
        }
        case NodeKind::Project: {
            PoisonState out;
            auto& project = node_cast<ProjectNode>(node);
            for (const char* hidden : {kRowPoisonColumn, kUnplacedColumn}) {
                if (input.contains(hidden) &&
                    std::ranges::none_of(project.columns(), [&](const ColumnRef& column) {
                        return column.name == hidden;
                    })) {
                    // Kept with its rows, to be collected with the result.
                    project.mutable_columns().push_back(ColumnRef{.name = hidden});
                }
            }
            for (const auto& column : project.columns()) {
                if (input.contains(column.name)) {
                    out.insert(column.name);
                }
            }
            return out;
        }
        case NodeKind::Rename: {
            const auto& rename = node_cast<RenameNode>(node);
            PoisonState out = input;
            for (const auto& spec : rename.renames()) {
                out.erase(spec.old_name);
                out.erase(spec.new_name);
            }
            for (const auto& spec : rename.renames()) {
                if (input.contains(spec.old_name)) {
                    out.insert(spec.new_name);
                }
            }
            return out;
        }
        case NodeKind::Update: {
            auto& update = node_cast<UpdateNode>(node);
            PoisonState out = input;
            // As `forward_reads_before`: a field sees the input with the
            // fields before it written over it.
            PoisonState seen = input;
            for (std::size_t index = 0; index < update.fields().size(); ++index) {
                auto& field = update.mutable_fields()[index];
                // A column collected before it runs is clean from there on;
                // one whose writer settled on carrying nothing needs no
                // collecting.
                std::erase_if(field.collect_first,
                              [&](const std::string& name) { return !seen.erase(name); });
                const Expr expr = guarded_field_expr(update, field);
                if (field.carry_poison && !contains_panic(expr)) {
                    std::vector<ColumnRef> refs;
                    collect_expr_columns(expr, refs);
                    // A field that reads other rows reads the rows that may
                    // not exist among them, too.
                    const bool reads_rows = input.contains(kRowPoisonColumn) &&
                                            field_reads(update, index).carries_rows();
                    field.carry_poison =
                        reads_rows || std::ranges::any_of(refs, [&](const ColumnRef& ref) {
                            return !ref.lexical && seen.contains(ref.name);
                        });
                }
                if (update.guard() == nullptr) {
                    if (field.carry_poison) {
                        seen.insert(field.alias);
                    } else {
                        seen.erase(field.alias);
                    }
                }
            }
            const bool carried =
                !input.empty() || std::ranges::any_of(update.fields(), [](const FieldSpec& f) {
                    return f.carry_poison;
                });
            for (const auto& field : update.fields()) {
                if (field.carry_poison) {
                    out.insert(field.alias);
                } else {
                    out.erase(field.alias);
                }
            }
            settle_tuple_sources(update, sources, next_id, input, out);
            // An update reads groups with `by`, and without it when it
            // aggregates (every row one group); in a window its aggregates
            // are windowed.
            const bool groups =
                !update.group_by().empty() ||
                (!windowed &&
                 ((update.guard() != nullptr && contains_aggregate_call(*update.guard())) ||
                  std::ranges::any_of(update.fields(), [](const FieldSpec& f) {
                      return contains_aggregate_call(f.expr);
                  })));
            update.set_carry_poison(groups && carried);
            return out;
        }
        case NodeKind::Aggregate:
        case NodeKind::Resample: {
            const bool resample = node.kind() == NodeKind::Resample;
            const auto& aggregations = resample ? node_cast<ResampleNode>(node).aggregations()
                                                : node_cast<AggregateNode>(node).aggregations();
            PoisonState out;
            for (const auto& spec : aggregations) {
                if (input.contains(spec.column.name) || input.contains(spec.paired.name)) {
                    out.insert(spec.alias);
                }
            }
            if (!resample) {
                // A poisoned key (not collected under it): every result, the
                // keys and the group that may not exist (SPEC.md 7.1, "Keys").
                auto& aggregate = node_cast<AggregateNode>(node);
                const bool keyed_poison = std::ranges::any_of(
                    aggregate.group_by(),
                    [&](const ColumnRef& key) { return input.contains(key.name); });
                aggregate.set_keys_may_hold_poison(keyed_poison);
                if (keyed_poison) {
                    for (const auto& key : aggregate.group_by()) {
                        out.insert(key.name);
                    }
                    for (const auto& spec : aggregations) {
                        out.insert(spec.alias);
                    }
                    out.insert(kRowPoisonColumn);
                    out.insert(kUnplacedColumn);
                }
                node_cast<AggregateNode>(node).set_carry_poison(!out.empty());
            }
            return out;
        }
        case NodeKind::Join: {
            auto& join = node_cast<JoinNode>(node);
            const bool right_out = join.kind() != JoinKind::Semi && join.kind() != JoinKind::Anti;
            const auto& suffix = join.suffix();
            PoisonState out;
            const auto add = [&](const PoisonState& from, const std::string& tail) {
                for (const auto& name : from.named()) {
                    out.insert(name);
                    if (suffix.present && right_out) {
                        out.insert(name + tail);
                    }
                }
                // A side's columns it cannot name are the output's, under
                // whatever names the join gives them.
                if (from.any_column()) {
                    out.set_any_column();
                }
            };
            if (inputs.size() == 2) {
                add(inputs[0], suffix.left);
                if (right_out) {
                    add(inputs[1], suffix.right);
                }
                // A row whose key is poisoned becomes rows that may not exist.
                if (join_expands(join) && std::ranges::any_of(join.keys(), [&](const JoinKey& key) {
                        return inputs[0].contains(key.left) ||
                               (join.kind() == JoinKind::Inner && inputs[1].contains(key.right));
                    })) {
                    out.insert(kRowPoisonColumn);
                }
                // An inner join's pair of rows whose keys are both poisoned
                // is one unplaced row (`poisoned_pairs`).
                if (join_expands(join) && join.kind() == JoinKind::Inner &&
                    std::ranges::any_of(
                        join.keys(),
                        [&](const JoinKey& key) { return inputs[0].contains(key.left); }) &&
                    std::ranges::any_of(join.keys(), [&](const JoinKey& key) {
                        return inputs[1].contains(key.right);
                    })) {
                    out.insert(kUnplacedColumn);
                }
            }
            // Also when only a semi or anti join's right side holds poison,
            // so that the wrapper sets it aside for the kernel.
            join.set_carry_poison(!out.empty() || (inputs.size() == 2 && !inputs[1].empty()));
            return out;
        }
        default:
            // Nothing below another operator holds poison (collected before
            // it), and the operators that create it are updates.
            return {};
    }
}

}  // namespace

// NOLINTNEXTLINE(misc-no-recursion)
auto may_hold_poison(const Node& plan, const std::set<std::string>& poisoned, bool literals)
    -> bool {
    if (plan.kind() == NodeKind::Scan &&
        poisoned.contains(node_cast<ScanNode>(plan).source_name())) {
        return true;
    }
    if (literals && plan.kind() == NodeKind::Construct) {
        return true;
    }
    if (plan_contains_panic(plan)) {
        return true;
    }
    return std::ranges::any_of(plan.children(), [&](const NodePtr& child) {
        return child != nullptr && may_hold_poison(*child, poisoned, literals);
    });
}

// NOLINTNEXTLINE(misc-no-recursion)
auto plan_contains_panic(const Node& plan) -> bool {
    return node_holds_panic(plan) || std::ranges::any_of(plan.children(), [](const NodePtr& child) {
               return child != nullptr && plan_contains_panic(*child);
           });
}

auto mark_poison_carrying(Node& root, const SourcePoison* sources) -> PoisonState {
    // Marking again (the interpreter re-marks a plan once its sources are
    // known) starts from the plan without the collectors the last marks put.
    remove_collectors(root);
    std::uint64_t next_id = 0;
    max_node_id(root, next_id);
    ++next_id;
    return settle(root, sources, next_id, /*windowed=*/false);
}

auto poison_optimizations() -> bool {
    static const bool enabled = [] {
        const char* value =
            std::getenv("IBEX_POISON_OPTIMIZATIONS");  // NOLINT(concurrency-mt-unsafe)
        return value == nullptr || std::string_view(value) != "0";
    }();
    return enabled;
}

}  // namespace ibex::ir
