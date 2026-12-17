// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/expr_predicates.hpp>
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

// NOLINTNEXTLINE(misc-no-recursion)
auto contains_aggregate_call(const Expr& expr) -> bool {
    return std::visit(
        [](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, CallExpr>) {
                return is_aggregate_callee(node.callee) ||
                       std::ranges::any_of(node.args,
                                           [](const ExprPtr& arg) {
                                               return arg != nullptr &&
                                                      contains_aggregate_call(*arg);
                                           }) ||
                       std::ranges::any_of(node.named_args, [](const NamedArg& named) {
                           return named.value != nullptr && contains_aggregate_call(*named.value);
                       });
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr> ||
                                 std::is_same_v<T, LogicalExpr>) {
                return (node.left != nullptr && contains_aggregate_call(*node.left)) ||
                       (node.right != nullptr && contains_aggregate_call(*node.right));
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                return node.operand != nullptr && contains_aggregate_call(*node.operand);
            } else {
                return false;
            }
        },
        expr.node);
}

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
    return contains_panic(arg) && is_row_local_update_expr(arg) && !contains_aggregate_call(arg) &&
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

auto is_ordered_call(const CallExpr& call) -> bool {
    const auto* info = builtin_function_info(call.callee);
    return info != nullptr && info->ordered_poison != OrderedPoison::Collect;
}

// NOLINTNEXTLINE(misc-no-recursion)
auto stage_in_place(Expr& expr, bool top, const std::function<std::string(std::size_t)>& name,
                    std::vector<FieldSpec>& stages, bool carry, bool aggregates, bool rolling)
    -> bool {
    const auto stage = [&](Expr value) {
        std::string column = name(stages.size());
        stages.push_back(
            FieldSpec{.alias = column, .expr = std::move(value), .carry_poison = carry});
        return make_expr_ptr(Expr{.node = ColumnRef{.name = std::move(column)}});
    };
    const auto visit = [&](ExprPtr& child) {
        return child == nullptr ||
               stage_in_place(*child, false, name, stages, carry, aggregates, rolling);
    };
    return std::visit(
        [&](auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, CallExpr>) {
                if (is_aggregate_callee(node.callee) || is_rolling_func(node.callee)) {
                    // Its arguments are its own (`spread_rows`). A group's
                    // aggregate, or a rolling call outside a `window` clause,
                    // runs as a field of its own, and the expression around
                    // it reads its column.
                    if (!top && ((aggregates && is_aggregate_callee(node.callee)) ||
                                 (rolling && is_rolling_func(node.callee)))) {
                        expr = std::move(*stage(std::move(expr)));
                    }
                    return true;
                }
                if (!is_ordered_call(node)) {
                    return std::ranges::all_of(node.args, visit) &&
                           std::ranges::all_of(node.named_args,
                                               [&](NamedArg& named) { return visit(named.value); });
                }
                if (node.args.empty() || node.args.front() == nullptr) {
                    return true;
                }
                // Evaluate the argument; its own ordered calls first.
                if (!visit(node.args.front())) {
                    return false;
                }
                const Expr& argument = *node.args.front();
                if (!std::holds_alternative<ColumnRef>(argument.node)) {
                    if (!is_row_local_update_expr(argument) || contains_aggregate_call(argument)) {
                        return false;
                    }
                    node.args.front() = stage(argument);
                }
                // Apply the call; the enclosing expression reads its column.
                if (!top) {
                    expr = std::move(*stage(std::move(expr)));
                }
                return true;
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr> ||
                                 std::is_same_v<T, LogicalExpr>) {
                return visit(node.left) && visit(node.right);
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                return visit(node.operand);
            } else {
                return true;
            }
        },
        expr.node);
}

}  // namespace

namespace {

/// `field` in stages; `keep_top`: an order-dependent call at the top stays
/// in the last stage rather than in a stage of its own.
auto stage_field(const FieldSpec& field, const std::function<std::string(std::size_t)>& name,
                 bool keep_top, bool aggregates, bool rolling) -> std::vector<FieldSpec> {
    std::vector<FieldSpec> stages;
    FieldSpec last = field;
    if (!stage_in_place(last.expr, keep_top, name, stages, field.carry_poison, aggregates,
                        rolling) ||
        stages.empty()) {
        return {field};
    }
    stages.push_back(std::move(last));
    return stages;
}

}  // namespace

auto stage_ordered_calls(const FieldSpec& field,
                         const std::function<std::string(std::size_t)>& name, bool aggregates)
    -> std::vector<FieldSpec> {
    return stage_field(field, name, true, aggregates, true);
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

auto guarded_field_expr(const UpdateNode& update, const FieldSpec& field, bool old_column) -> Expr {
    if (update.guard() == nullptr) {
        return field.expr;
    }
    std::vector<ExprPtr> args;
    args.push_back(make_expr_ptr(*update.guard()));
    args.push_back(make_expr_ptr(field.expr));
    args.push_back(make_expr_ptr(
        old_column ? Expr{ColumnRef{.name = field.alias}}
                   : Expr{CallExpr{.callee = "__null", .args = {}, .named_args = {}}}));
    return Expr{CallExpr{.callee = "__case", .args = std::move(args), .named_args = {}}};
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
/// One field (or stage) of `update`, `guarded` as its `case` form.
auto classify_field(const UpdateNode& update, const FieldSpec& field, bool windowed, bool guarded)
    -> UpdateFieldPoison {
    const bool grouped = !update.group_by().empty();
    // A grouped field's hoistable aggregate arguments are computed first,
    // as row-local fields that carry their poison
    // (`grouped_update_carrying_poison`), so the field is classified as if
    // they were columns, and a `panic` left in it is one not hoisted.
    // A guarded field is `case { guard => expr, else => alias }`.
    const Expr expr = guarded ? guarded_field_expr(update, field) : field.expr;
    std::vector<Expr> hoisted;
    const Expr classified =
        grouped && !windowed
            ? hoist_aggregate_arguments(
                  expr, [](std::size_t index) { return std::to_string(index); }, hoisted)
            : expr;
    const auto rule = field_poison_rule(classified);
    const bool row_local = is_row_local_update_expr(expr) && !contains_aggregate_call(expr);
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
                    (rule == FieldPoisonRule::Ordered ||
                     (rule == FieldPoisonRule::Spread &&
                      (grouped || !contains_aggregate_call(field.expr))));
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

auto stage_name(std::size_t index) -> std::string {
    return "\x1f"
           "ordered_" +
           std::to_string(index);
}

/// `field`'s classification: an order-dependent call runs in stages, each an
/// ordinary field (`stage_ordered_calls`, as the runtime runs them), and the
/// field passes poison on when every stage does. Under a guard or `window`
/// clause the stages ahead are unguarded and unwindowed.
auto classify_update_field(const UpdateNode& update, const FieldSpec& field, bool windowed)
    -> UpdateFieldPoison {
    const bool guarded = update.guard() != nullptr;
    if (!windowed && !guarded) {
        const auto stages = stage_ordered_calls(field, stage_name, !update.group_by().empty());
        if (stages.size() > 1) {
            UpdateFieldPoison out{.passes_on = true};
            for (const auto& stage : stages) {
                out = merge_stages(out, classify_field(update, stage, false, false));
            }
            return out;
        }
        return classify_field(update, field, false, false);
    }
    UpdateFieldPoison out{.passes_on = true};
    const FieldSpec* current = &field;
    std::optional<StagedAhead> ahead;
    const auto& fields = update.fields();
    if (!fields.empty() && &field >= fields.data() && &field < fields.data() + fields.size()) {
        const auto index = static_cast<std::size_t>(&field - fields.data());
        ahead = stage_ordered_calls_ahead(update, index, windowed, stage_name);
        if (ahead) {
            for (const auto& stage : ahead->ahead) {
                out = merge_stages(out, classify_field(update, stage, false, false));
            }
            current = &ahead->last;
        }
    }
    // In a window, rolling calls below the top run in the window, and the
    // expression around them after it, row-locally.
    if (windowed) {
        const auto stages = stage_window_calls(update, *current, stage_name);
        if (stages.size() > 1) {
            for (std::size_t index = 0; index + 1 < stages.size(); ++index) {
                out = merge_stages(out, classify_field(update, stages[index], true, false));
            }
            return merge_stages(out, classify_field(update, stages.back(), false, false));
        }
    }
    return merge_stages(out, classify_field(update, *current, windowed, guarded));
}

/// Whether the forward pass decides `update`'s poison policy: any unguarded
/// update (row-local, grouped, with order-dependent calls or tuple fields,
/// or under a `window` clause), and a guarded one whose guard and fields
/// run on any subset of rows: each field is its `case` form
/// (`guarded_field_expr`) over the snapshot the guard reads, and the runtime
/// runs it on the matched rows alone (`guarded_update_carrying_poison`).
auto forward_update(const UpdateNode& update, bool windowed) -> bool {
    if (update.guard() == nullptr) {
        return true;
    }
    return update.group_by().empty() && update.tuple_fields().empty() &&
           is_subset_evaluable_expr(*update.guard()) &&
           std::ranges::all_of(
               std::views::iota(std::size_t{0}, update.fields().size()), [&](std::size_t index) {
                   const auto staged =
                       stage_ordered_calls_ahead(update, index, windowed, stage_name);
                   return is_subset_evaluable_expr(staged ? staged->last.expr
                                                          : update.fields()[index].expr);
               });
}

/// The field of `update` before field `index` whose value a read of `name`
/// in that field sees: in an unguarded update fields run in order, so a read
/// of a column an earlier field wrote sees that field's value. None when it
/// reads the input (a guarded update's fields all read the input as it
/// stood, its snapshot).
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

/// The fields of `update` that may not carry: those a later field reads
/// without carrying their poison on (its expression collects what it reads,
/// or it cannot carry itself). Such a reader needs the value present inside
/// the update, where no collector can go, so its `panic` is collected where
/// it is computed. A later field that carries the poison on takes it along
/// (SPEC.md 2.7, "Propagation").
auto blocked_by_readers(const UpdateNode& update, bool windowed) -> std::vector<bool> {
    const auto& fields = update.fields();
    std::vector<bool> blocked(fields.size(), false);
    for (std::size_t index = fields.size(); index-- > 0;) {
        const bool passes_on =
            !blocked[index] && classify_update_field(update, fields[index], windowed).passes_on;
        if (passes_on) {
            continue;
        }
        std::vector<ColumnRef> refs;
        collect_expr_columns(fields[index].expr, refs);
        for (const auto& ref : refs) {
            if (ref.lexical) {
                continue;
            }
            if (const auto writer = earlier_writer(update, index, ref.name)) {
                blocked[*writer] = true;
            }
        }
    }
    return blocked;
}

}  // namespace

auto stage_filter_predicate(const Expr& predicate,
                            const std::function<std::string(std::size_t)>& name)
    -> std::vector<FieldSpec> {
    auto stages = stage_field(FieldSpec{.alias = {}, .expr = predicate, .carry_poison = true}, name,
                              false, false, true);
    if (stages.size() < 2) {
        return {};
    }
    return stages;
}

auto filter_predicate_passes_on(const Expr& predicate) -> bool {
    const auto passing = [](const Expr& expr) {
        const auto rule = field_poison_rule(expr);
        return rule == FieldPoisonRule::Transparent || rule == FieldPoisonRule::Inspecting ||
               rule == FieldPoisonRule::Nested;
    };
    if (passing(predicate)) {
        return true;
    }
    const auto stages = stage_filter_predicate(
        predicate, [](std::size_t index) { return "\x1fordered_" + std::to_string(index); });
    if (stages.empty() || !passing(stages.back().expr) ||
        !is_row_local_update_expr(stages.back().expr)) {
        return false;
    }
    const UpdateNode update(NodeId{0}, {});
    return std::all_of(stages.begin(), stages.end() - 1, [&](const FieldSpec& stage) {
        const auto part = classify_field(update, stage, false, false);
        return part.passes_on && !part.collects_panic;
    });
}

auto stage_window_calls(const UpdateNode& update, const FieldSpec& field,
                        const std::function<std::string(std::size_t)>& name)
    -> std::vector<FieldSpec> {
    if (update.guard() != nullptr || !update.tuple_fields().empty()) {
        return {field};
    }
    auto stages = stage_field(field, name, true, false, true);
    if (stages.size() < 2) {
        return {field};
    }
    const auto is_rolling_stage = [](const FieldSpec& stage) {
        const auto* call = std::get_if<CallExpr>(&stage.expr.node);
        return call != nullptr && is_rolling_func(call->callee);
    };
    if (!std::ranges::all_of(stages.begin(), stages.end() - 1, is_rolling_stage)) {
        return {field};
    }
    const Expr& last = stages.back().expr;
    if (!is_row_local_update_expr(last) || contains_aggregate_call(last)) {
        return {field};
    }
    std::vector<ColumnRef> refs;
    collect_expr_columns(last, refs);
    for (const auto& ref : refs) {
        if (!ref.lexical && ref.name != field.alias &&
            std::ranges::any_of(update.fields(),
                                [&](const FieldSpec& other) { return other.alias == ref.name; })) {
            return {field};
        }
    }
    return stages;
}

auto stage_ordered_calls_ahead(const UpdateNode& update, std::size_t index, bool windowed,
                               const std::function<std::string(std::size_t)>& name)
    -> std::optional<StagedAhead> {
    if (update.guard() == nullptr && !windowed) {
        return std::nullopt;
    }
    if (!update.tuple_fields().empty() || index >= update.fields().size()) {
        return std::nullopt;
    }
    // Every order-dependent call runs ahead, the one at the top too: the
    // update itself reads the calls' columns.
    auto stages = stage_field(update.fields()[index], name, false, false, false);
    if (stages.size() < 2) {
        return std::nullopt;
    }
    StagedAhead out{.ahead = {}, .last = std::move(stages.back())};
    stages.pop_back();
    for (const auto& stage : stages) {
        std::vector<ColumnRef> refs;
        collect_expr_columns(stage.expr, refs);
        for (const auto& ref : refs) {
            if (!ref.lexical && earlier_writer(update, index, ref.name).has_value()) {
                return std::nullopt;
            }
        }
    }
    out.ahead = std::move(stages);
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
    // A field a later field reads without carrying it on cannot carry, so
    // its `panic` is collected where it is computed.
    const auto blocked = blocked_by_readers(update, false);
    for (std::size_t index = 0; index < update.fields().size(); ++index) {
        const auto& field = update.fields()[index];
        if (classify_update_field(update, field, false).collects_panic ||
            (contains_panic(field.expr) && blocked[index])) {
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
        if (field.carry_poison && contains_panic(expr) && is_row_local_update_expr(expr) &&
            !contains_aggregate_call(expr) &&
            field_poison_rule(expr) == FieldPoisonRule::Collects) {
            out.push_back(field.alias);
        }
    }
    return out;
}

/// Whether `node` keeps each row's row poison with the row and reads no
/// other row, so that a row-poisoned row below it stays row-poisoned above.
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
            // A guarded one too, as its fields' `case` forms (the runtime
            // runs those when its input carries row state).
            return update.group_by().empty() &&
                   (update.guard() == nullptr || forward_update(update, false)) &&
                   update.tuple_fields().empty() &&
                   std::ranges::all_of(update.fields(), [&](const FieldSpec& field) {
                       const Expr expr = guarded_field_expr(update, field);
                       return is_row_local_update_expr(expr) && !contains_aggregate_call(expr);
                   });
        }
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
            const auto& update = node_cast<UpdateNode>(node);
            // A guarded one too, as its fields' `case` forms (the runtime
            // runs those when its input carries row state).
            return update.group_by().empty() &&
                   (update.guard() == nullptr || forward_update(update, false)) &&
                   update.tuple_fields().empty() &&
                   std::ranges::all_of(update.fields(), [&](const FieldSpec& field) {
                       const Expr expr = guarded_field_expr(update, field);
                       return is_row_local_update_expr(expr) && !contains_aggregate_call(expr);
                   });
        }
        case NodeKind::Aggregate:
            return std::ranges::none_of(
                node_cast<AggregateNode>(node).aggregations(), [](const AggSpec& spec) {
                    return spec.func == AggFunc::First || spec.func == AggFunc::Last ||
                           spec.func == AggFunc::FirstNull || spec.func == AggFunc::LastNull ||
                           spec.func == AggFunc::Ewma;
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
auto poisoned_reads(const std::vector<ColumnRef>& refs, const std::set<std::string>& input,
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
auto forward_reads_before(Node& node, const std::set<std::string>& input, bool windowed)
    -> std::vector<std::string> {
    std::vector<std::string> before;
    switch (node.kind()) {
        case NodeKind::Update: {
            auto& update = node_cast<UpdateNode>(node);
            const auto blocked = blocked_by_readers(update, windowed);
            // What each field sees may hold poison: the input, with the
            // fields before it written over it.
            std::set<std::string> seen = input;
            for (std::size_t index = 0; index < update.fields().size(); ++index) {
                auto& field = update.mutable_fields()[index];
                const auto [passes_on, makes_poison, hoisted_panic, collects_panic] =
                    classify_update_field(update, field, windowed);
                std::vector<ColumnRef> refs;
                collect_expr_columns(guarded_field_expr(update, field), refs);
                const bool reads_poison = std::ranges::any_of(refs, [&](const ColumnRef& ref) {
                    return !ref.lexical && seen.contains(ref.name);
                });
                field.carry_poison =
                    !blocked[index] &&
                    (makes_poison || (passes_on && (reads_poison || hoisted_panic)));
                if (!(field.carry_poison && passes_on)) {
                    // Only the input's columns can be collected below the
                    // update; an earlier field's value that may hold poison
                    // carries (that field is not blocked by this reader).
                    std::erase_if(refs, [&](const ColumnRef& ref) {
                        return earlier_writer(update, index, ref.name).has_value();
                    });
                    poisoned_reads(refs, input, before);
                }
                if (update.guard() == nullptr) {
                    if (field.carry_poison) {
                        seen.insert(field.alias);
                    } else {
                        seen.erase(field.alias);
                    }
                }
            }
            break;
        }
        case NodeKind::Filter: {
            const auto& predicate = node_cast<FilterNode>(node).predicate();
            if (!filter_predicate_passes_on(predicate)) {
                std::vector<ColumnRef> refs;
                collect_expr_columns(predicate, refs);
                poisoned_reads(refs, input, before);
            }
            break;
        }
        case NodeKind::FilterHead:
        case NodeKind::FilterTail: {
            // As a filter: a predicate that does not pass poison on collects
            // what it reads first.
            const Expr& predicate = node.kind() == NodeKind::FilterHead
                                        ? node_cast<FilterHeadNode>(node).predicate()
                                        : node_cast<FilterTailNode>(node).predicate();
            if (!filter_predicate_passes_on(predicate)) {
                std::vector<ColumnRef> refs;
                collect_expr_columns(predicate, refs);
                poisoned_reads(refs, input, before);
            }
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
    -> std::set<std::string>;

/// The tuple sources of `update`, settled as plans of their own, and what
/// their columns bring into `out`. A tuple binds the source's columns by
/// position, so a source row that may not exist or whose place is unknown
/// is collected at the source's root; a column that may hold poison makes
/// each alias of its tuple one that may (the IR does not know which column
/// is which), and the merge form (`update = expr`) passes the source's own
/// column names on.
void settle_tuple_sources(UpdateNode& update, const SourcePoison* sources, std::uint64_t& next_id,
                          std::set<std::string>& out) {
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
        std::erase_if(from,
                      [](const std::string& name) { return is_optional_hidden_column(name); });
        if (tuple.aliases.empty()) {
            out.insert(from.begin(), from.end());
            continue;
        }
        for (const auto& alias : tuple.aliases) {
            if (from.empty()) {
                out.erase(alias);
            } else {
                out.insert(alias);
            }
        }
    }
}

/// Bottom-up: the output columns of `node` that may hold poison, given the
/// marks. A transparent field keeps its mark only when it reads such a
/// column; otherwise carrying would only cost it the parallel route.
auto settle(Node& node, const SourcePoison* sources, std::uint64_t& next_id, bool windowed)
    -> std::set<std::string> {
    std::vector<std::set<std::string>> inputs;
    const bool window = node.kind() == NodeKind::Window;
    for (auto& child : node.mutable_children()) {
        inputs.push_back(child != nullptr ? settle(*child, sources, next_id, window)
                                          : std::set<std::string>{});
    }
    // The forward pass: what each input must have collected just before
    // `node`: a migrated operator's own reads, a join's predicate reads, and
    // for any other operator every column its input may hold poisoned.
    std::vector<std::vector<std::string>> before(inputs.size());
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
                for (const auto& name : inputs[index]) {
                    if (!is_optional_hidden_column(name)) {
                        before[index].push_back(name);
                    }
                }
            }
        }
        for (std::size_t index = 0; index < inputs.size(); ++index) {
            for (const auto& name : before[index]) {
                inputs[index].erase(name);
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
            poisoned.insert(poisoned.end(), inputs[index].begin(), inputs[index].end());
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
        if (!poisoned.empty()) {
            for (const auto& name : poisoned) {
                inputs[index].erase(name);
            }
            auto collector = std::make_unique<CollectPoisonNode>(NodeId{next_id++},
                                                                 std::move(poisoned), keys.all);
            collector->add_child(std::move(slot));
            slot = std::move(collector);
        }
    }
    std::set<std::string> input = inputs.size() == 1 ? inputs.front() : std::set<std::string>{};
    switch (node.kind()) {
        case NodeKind::Scan: {
            // The source's poisoned columns, all passed on: the first
            // operator that needs one present collects it.
            const auto& scan = node_cast<ScanNode>(node);
            std::set<std::string> out;
            if (sources != nullptr) {
                if (const auto it = sources->find(scan.source_name()); it != sources->end()) {
                    out.insert(it->second.begin(), it->second.end());
                }
            }
            return out;
        }
        case NodeKind::Rbind: {
            std::set<std::string> out;
            for (const auto& from : inputs) {
                out.insert(from.begin(), from.end());
            }
            return out;
        }
        case NodeKind::Construct: {
            node_cast<ConstructNode>(node).set_passes_poison(true);
            std::set<std::string> out;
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
            const bool passes_on = filter_predicate_passes_on(filter.predicate());
            std::vector<ColumnRef> refs;
            collect_expr_columns(filter.predicate(), refs);
            filter.set_carry_row_poison(
                contains_panic(filter.predicate()) ||
                (passes_on && std::ranges::any_of(refs, [&](const ColumnRef& ref) {
                     return !ref.lexical && input.contains(ref.name);
                 })));
            std::set<std::string> out = input;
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
            std::set<std::string> out = input;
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
            std::set<std::string> out = input;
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
            std::set<std::string> out;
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
            std::set<std::string> out = input;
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
            std::set<std::string> out = input;
            // As `forward_reads_before`: a field sees the input with the
            // fields before it written over it.
            std::set<std::string> seen = input;
            for (auto& field : update.mutable_fields()) {
                const Expr expr = guarded_field_expr(update, field);
                if (field.carry_poison && !contains_panic(expr)) {
                    std::vector<ColumnRef> refs;
                    collect_expr_columns(expr, refs);
                    field.carry_poison = std::ranges::any_of(refs, [&](const ColumnRef& ref) {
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
            settle_tuple_sources(update, sources, next_id, out);
            update.set_carry_poison(!update.group_by().empty() && carried);
            return out;
        }
        case NodeKind::Aggregate:
        case NodeKind::Resample: {
            const bool resample = node.kind() == NodeKind::Resample;
            const auto& aggregations = resample ? node_cast<ResampleNode>(node).aggregations()
                                                : node_cast<AggregateNode>(node).aggregations();
            std::set<std::string> out;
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
            std::set<std::string> out;
            const auto add = [&](const std::set<std::string>& from, const std::string& tail) {
                for (const auto& name : from) {
                    out.insert(name);
                    if (suffix.present && right_out) {
                        out.insert(name + tail);
                    }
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

void mark_poison_carrying(Node& root, const SourcePoison* sources) {
    // Marking again (the interpreter re-marks a plan once its sources are
    // known) starts from the plan without the collectors the last marks put.
    remove_collectors(root);
    std::uint64_t next_id = 0;
    max_node_id(root, next_id);
    ++next_id;
    (void)settle(root, sources, next_id, /*windowed=*/false);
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
