// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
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
        const auto transparent = [](const ExprPtr& arg) {
            return arg != nullptr && is_poison_transparent(*arg);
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
        // `lag`/`lead`'s `default =` (a constant, null or a panic) adds only
        // its own edge rows' poison, which the kernel returns.
        const bool plain_default = std::ranges::all_of(call->named_args, [](const NamedArg& named) {
            return named.name == "default" && named.value != nullptr &&
                   (std::holds_alternative<Literal>(named.value->node) ||
                    is_panic_call(*named.value) || is_null_literal_call(*named.value));
        });
        if (ordered && plain_default && !call->args.empty() && call->args.front() != nullptr &&
            is_poison_transparent(*call->args.front()) &&
            std::ranges::all_of(call->args.begin() + 1, call->args.end(), [](const ExprPtr& arg) {
                return arg != nullptr && std::holds_alternative<Literal>(arg->node);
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

/// The columns of a node's output that may hold poison: those its consumers
/// carry it through without reading. Either every column except `names`, or
/// only `names`, since a node does not know its own column list here.
struct Allowed {
    bool all_except = false;
    std::set<std::string> names;

    [[nodiscard]] static auto everything() -> Allowed { return {.all_except = true, .names = {}}; }
    [[nodiscard]] static auto nothing() -> Allowed { return {.all_except = false, .names = {}}; }

    [[nodiscard]] auto allows(const std::string& name) const -> bool {
        // Unplaced rows are collected under whatever cannot take them
        // (`settle`), never refused above.
        return name == kUnplacedColumn || all_except != names.contains(name);
    }
    /// Remove `name`: a consumer reads it.
    void forbid(const std::string& name) {
        if (all_except) {
            names.insert(name);
        } else {
            names.erase(name);
        }
    }
    /// Add `name`: no consumer reads it (dropped or overwritten).
    void permit(const std::string& name) {
        if (all_except) {
            names.erase(name);
        } else {
            names.insert(name);
        }
    }
};

void forbid_reads(const Expr& expr, Allowed& allowed) {
    std::vector<ColumnRef> refs;
    collect_expr_columns(expr, refs);
    for (const auto& ref : refs) {
        if (!ref.lexical) {
            allowed.forbid(ref.name);
        }
    }
}

void mark(Node& node, const Allowed& allowed);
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
auto classify_update_field(const UpdateNode& update, const FieldSpec& field, bool windowed)
    -> UpdateFieldPoison {
    const bool grouped = !update.group_by().empty();
    // A grouped field's hoistable aggregate arguments are computed first,
    // as row-local fields that carry their poison
    // (`grouped_update_carrying_poison`), so the field is classified as if
    // they were columns, and a `panic` left in it is one not hoisted.
    // A guarded field is `case { guard => expr, else => alias }`.
    const Expr expr = guarded_field_expr(update, field);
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

/// Whether the forward pass decides `update`'s poison policy: any unguarded
/// update (row-local, grouped, with order-dependent calls or tuple fields,
/// or under a `window` clause), and a guarded one whose guard and fields
/// run on any subset of rows: each field is its `case` form
/// (`guarded_field_expr`) over the snapshot the guard reads, and the runtime
/// runs it on the matched rows alone (`guarded_update_carrying_poison`).
auto forward_update(const UpdateNode& update, bool /*windowed*/) -> bool {
    if (update.guard() == nullptr) {
        return true;
    }
    return update.group_by().empty() && update.tuple_fields().empty() &&
           is_subset_evaluable_expr(*update.guard()) &&
           std::ranges::all_of(update.fields(), [](const FieldSpec& field) {
               return is_subset_evaluable_expr(field.expr);
           });
}

/// The fields of `update` that may carry: in an unguarded update, a field
/// read by a field beside it cannot, as that reader sees it (fields run in
/// order) before the clause's rules apply; a field reading its own name
/// reads the input column. A guarded update's fields all read the input as
/// it stood (its snapshot), so any may.
auto sibling_reads(const UpdateNode& update) -> Allowed {
    Allowed reads = Allowed::everything();
    if (update.guard() != nullptr) {
        return reads;
    }
    for (const auto& field : update.fields()) {
        Allowed by_field = Allowed::everything();
        forbid_reads(field.expr, by_field);
        for (const auto& name : by_field.names) {
            if (name != field.alias) {
                reads.forbid(name);
            }
        }
    }
    return reads;
}

}  // namespace

auto update_collects_panic(const UpdateNode& update) -> bool {
    const bool holds = (update.guard() != nullptr && contains_panic(*update.guard())) ||
                       std::ranges::any_of(update.fields(), [](const FieldSpec& field) {
                           return contains_panic(field.expr);
                       });
    if (!holds) {
        return false;
    }
    // The legacy pass decides a guarded update over a field or guard that
    // reads other rows: kept a barrier. A tuple source's `panic` sees no row of the update's
    // input, so no rewrite below the update changes which rows reach it.
    if (!forward_update(update, false)) {
        return true;
    }
    // A field a sibling reads cannot carry, so its `panic` is collected
    // where it is computed.
    const Allowed reads = sibling_reads(update);
    return std::ranges::any_of(update.fields(), [&](const FieldSpec& field) {
        return classify_update_field(update, field, false).collects_panic ||
               (contains_panic(field.expr) && !reads.allows(field.alias));
    });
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

/// The marks of an update's fields, given what its consumers allow; returns
/// what it allows its input. `windowed`: the fields run over each row's
/// window (a `window` clause), where only a field passing poison on by rule
/// P1, P2 or P5 carries it, and a `panic` is collected where it is computed.
auto mark_update_fields(UpdateNode& update, const Allowed& allowed, bool windowed) -> Allowed {
    // A field read by a field beside it cannot carry: that reader would see
    // it before the clause's rules apply. A field reading its own name reads
    // the input column, not itself.
    const Allowed reads = sibling_reads(update);
    Allowed below = allowed;
    for (const auto& field : update.fields()) {
        below.permit(field.alias);  // overwritten, so never read
    }
    const bool forward = forward_update(update, windowed);
    for (auto& field : update.mutable_fields()) {
        // A field that carries poison may read poisoned columns when its
        // expression passes their poison on (P1-P5). Whether it actually
        // reads one is decided bottom-up (`settle`).
        const auto [passes_on, makes_poison, hoisted_panic, collects_panic] =
            classify_update_field(update, field, windowed);
        // A field of an update the forward pass decides carries whatever its
        // consumers do (`forward_reads_before` settles it).
        const bool carries = (forward || allowed.allows(field.alias)) &&
                             reads.allows(field.alias) && (makes_poison || passes_on);
        field.carry_poison = carries;
        if (!(carries && passes_on)) {
            forbid_reads(guarded_field_expr(update, field), below);
        }
    }
    for (const auto& key : update.group_by()) {
        // A key decides the groups: its poison is collected under the update
        // (`settle`), where it is read.
        below.permit(key.name);
    }
    return below;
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

/// What `mark` decided that `settle` reads, for one marking pass.
struct MarkState {
    /// What each join's consumers carry, read by `settle` to decide whether
    /// it carries what it makes of a poisoned key.
    std::map<const Node*, Allowed> consumer_allowed;
    /// The nodes whose consumers take row poison: a row-poisoned row reaching
    /// any other node is collected above it.
    std::set<const Node*> row_poison_allowed;
    /// What `mark` allowed each node's output to hold. The forward pass
    /// collects anything else a legacy operator's input may hold before it.
    std::map<const Node*, Allowed> allowed_of;
    PoisonPassStats stats;
};

auto mark_state() -> MarkState& {
    thread_local MarkState state;
    return state;
}

// NOLINTNEXTLINE(misc-no-recursion)
void mark(Node& node, const Allowed& allowed) {
    mark_state().allowed_of.insert_or_assign(&node, allowed);
    if (allowed.allows(kRowPoisonColumn)) {
        mark_state().row_poison_allowed.insert(&node);
    }
    Allowed below = Allowed::nothing();
    switch (node.kind()) {
        case NodeKind::Project: {
            // A dropped column is never read; a kept one is allowed if the
            // consumers above allow it.
            const auto& project = node_cast<ProjectNode>(node);
            below = Allowed::everything();
            for (const auto& column : project.columns()) {
                if (!allowed.allows(column.name)) {
                    below.forbid(column.name);
                }
            }
            break;
        }
        case NodeKind::Rename: {
            const auto& rename = node_cast<RenameNode>(node);
            below = allowed;
            for (const auto& spec : rename.renames()) {
                below.permit(spec.new_name);  // overwritten by the rename
            }
            for (const auto& spec : rename.renames()) {
                if (allowed.allows(spec.new_name)) {
                    below.permit(spec.old_name);
                } else {
                    below.forbid(spec.old_name);
                }
            }
            break;
        }
        case NodeKind::Filter: {
            // A row whose predicate is poisoned is kept as a poisoned row,
            // collected under the first operator above that does not take it
            // (`settle`), so the predicate reads poison whatever its
            // consumers carry: `x != 2 && y > 0` is false for a row with
            // x == 2 whether or not its y is poisoned.
            auto& filter = node_cast<FilterNode>(node);
            below = allowed;
            const auto rule = field_poison_rule(filter.predicate());
            const bool passes_on = rule == FieldPoisonRule::Transparent ||
                                   rule == FieldPoisonRule::Inspecting ||
                                   rule == FieldPoisonRule::Nested;
            const bool may_carry = passes_on || contains_panic(filter.predicate());
            filter.set_carry_row_poison(may_carry);  // settle narrows it
            if (!may_carry || !passes_on) {
                forbid_reads(filter.predicate(), below);
            }
            break;
        }
        case NodeKind::Order: {
            // A sort moves each row's poison with it; the keys decide the
            // order, so their poison is collected under the sort (`settle`).
            // A bare `order` sorts by every column.
            const auto& keys = node_cast<OrderNode>(node).keys();
            if (keys.empty()) {
                break;
            }
            below = allowed;
            for (const auto& key : keys) {
                below.permit(key.name);
            }
            break;
        }
        case NodeKind::Distinct:
            // Every column decides which rows are duplicates: all their poison
            // is collected under it (`settle`).
            below = Allowed::everything();
            break;
        case NodeKind::Rbind:
            // Each output row keeps its source row's poison and row state. A
            // TimeFrame merge orders rows by the time index, which cannot be
            // updated and so holds no poison.
            for (auto& child : node.mutable_children()) {
                if (child != nullptr) {
                    mark(*child, allowed);
                }
            }
            return;
        case NodeKind::Head:
        case NodeKind::Tail: {
            // Rows kept by position keep their poison. Group keys decide
            // which rows are kept, so their poison is collected under it
            // (`settle`).
            const bool head = node.kind() == NodeKind::Head;
            const auto& count = head ? node_cast<HeadNode>(node).count_expr()
                                     : node_cast<TailNode>(node).count_expr();
            const auto& group_by =
                head ? node_cast<HeadNode>(node).group_by() : node_cast<TailNode>(node).group_by();
            below = allowed;
            forbid_reads(count, below);
            for (const auto& key : group_by) {
                below.permit(key.name);
            }
            // Row poison: a row the limit drops takes its poison with it. A
            // row it keeps that may not exist is collected right above it
            // (`settle`): were it missing, the next row would take its place,
            // so which rows are kept depends on it. Only the kept rows are, as
            // a `head`/`tail` fused with the filter below (canonicalize R7/R8)
            // decides only the rows it keeps.
            below.permit(kRowPoisonColumn);
            for (auto& child : node.mutable_children()) {
                if (child != nullptr) {
                    mark(*child, below);
                }
            }
            return;
        }
        case NodeKind::FilterHead:
        case NodeKind::FilterTail: {
            // A row whose predicate is poisoned, by a column it reads or its
            // own `panic`, is kept as a row that may not exist and collected
            // right above, as the unfused filter and limit do.
            below = allowed;
            break;
        }
        case NodeKind::TopK: {
            // A sort and a head: the order keys and the group keys decide
            // which rows are kept, so their poison is collected under it
            // (`settle`).
            const auto& topk = node_cast<TopKNode>(node);
            if (topk.keys().empty()) {
                break;  // sorts by every column
            }
            below = allowed;
            for (const auto& key : topk.keys()) {
                below.permit(key.name);
            }
            for (const auto& key : topk.group_by()) {
                below.permit(key.name);
            }
            // Row poison passes through, as for `head` (an `order` then a
            // `head`, fused by canonicalize R16), and a kept row that may not
            // exist is collected right above it, as for `head`.
            below.permit(kRowPoisonColumn);
            for (auto& child : node.mutable_children()) {
                if (child != nullptr) {
                    mark(*child, below);
                }
            }
            return;
        }
        case NodeKind::Update: {
            auto& update = node_cast<UpdateNode>(node);
            if (!forward_update(update, /*windowed=*/false)) {
                break;  // the legacy pass collects what it reads
            }
            below = mark_update_fields(update, allowed, /*windowed=*/false);
            for (auto& tuple : update.mutable_tuple_fields()) {
                // A tuple source is a plan of its own whose columns the
                // update binds by position: each carries what it can, and
                // the update's consumers decide (`settle`).
                if (tuple.source != nullptr) {
                    mark(*tuple.source, Allowed::everything());
                }
                for (const auto& alias : tuple.aliases) {
                    below.permit(alias);  // overwritten, so never read
                }
            }
            break;
        }
        case NodeKind::Window: {
            // A `window` clause over its update: the update's fields are
            // evaluated over each row's window (`window_update_carrying_poison`).
            const auto& window = node_cast<WindowNode>(node);
            auto& children = node.mutable_children();
            if (children.size() != 1 || children.front() == nullptr ||
                children.front()->kind() != NodeKind::Update) {
                break;
            }
            auto& update = node_cast<UpdateNode>(*children.front());
            if (!update.tuple_fields().empty() || update.guard() != nullptr) {
                break;
            }
            // `window` + `select` keeps the time index, the keys and the
            // fields: every other column is dropped.
            Allowed fields_allowed = allowed;
            if (window.select_only()) {
                fields_allowed = Allowed::everything();
                for (const auto& field : update.fields()) {
                    if (!allowed.allows(field.alias)) {
                        fields_allowed.forbid(field.alias);
                    }
                }
            }
            Allowed update_below = mark_update_fields(update, fields_allowed, true);
            update_below.forbid(kRowPoisonColumn);  // a window reads other rows
            for (auto& child : update.mutable_children()) {
                if (child != nullptr) {
                    mark(*child, update_below);
                }
            }
            return;
        }
        case NodeKind::Aggregate:
            // A poisoned argument poisons its group's results, and a poisoned
            // key is carried (`settle`), whatever the consumers read.
            below = Allowed::everything();
            break;
        case NodeKind::Resample:
            // An aggregate with the bucket start as one more key: a poisoned
            // argument poisons its bucket's results, whatever the consumers
            // read. The time index cannot be updated, so it holds no poison.
            below = Allowed::everything();
            break;
        case NodeKind::Join: {
            // An output row takes the poison of the input rows it is built
            // from. A column the predicate reads decides the matches, so it
            // is collected where it is computed. Under a suffix clause an input
            // column's output name is its own or the suffixed one, depending
            // on a collision this pass cannot see: both must be allowed.
            auto& join = node_cast<JoinNode>(node);
            const bool right_out = join.kind() != JoinKind::Semi && join.kind() != JoinKind::Anti;
            const auto& suffix = join.suffix();
            const auto side = [&](const std::string& tail) {
                if (!suffix.present || !right_out) {
                    return allowed;
                }
                Allowed out = allowed;
                if (allowed.all_except) {
                    for (const auto& name : allowed.names) {
                        if (name.size() > tail.size() && name.ends_with(tail)) {
                            out.forbid(name.substr(0, name.size() - tail.size()));
                        }
                    }
                } else {
                    for (const auto& name : allowed.names) {
                        if (!allowed.allows(name + tail)) {
                            out.forbid(name);
                        }
                    }
                }
                return out;
            };
            Allowed left = side(suffix.left);
            // A semi or anti join emits no right column: only the right
            // columns it reads (keys, predicate) are collected.
            Allowed right = right_out ? side(suffix.right) : Allowed::everything();
            // Keys reach the join, which collects them where it reads them,
            // or carries them (`settle`, `ir::join_expands_poisoned_keys`).
            mark_state().consumer_allowed.insert_or_assign(&node, allowed);
            if (join.predicate().has_value()) {
                for (const auto& name : join_predicate_reads(*join.predicate(), 0)) {
                    left.forbid(name);
                }
                for (const auto& name : join_predicate_reads(*join.predicate(), 1)) {
                    right.forbid(name);
                }
            }
            auto& children = node.mutable_children();
            if (children.size() == 2 && children[0] != nullptr && children[1] != nullptr) {
                // Row poison: an output row exists only if its input rows
                // do, so it takes their row poison, on a side whose rows
                // decide nothing else -- not a side whose rows only pad or
                // test the other's (a left join's right side, a semi join's),
                // nor one under a match selection, an assertion or a suffix
                // clause (which would rename the hidden column).
                // When the consumers do not carry it, it is collected at the
                // join's output: only the rows the join keeps can fail.
                const JoinKind kind = join.kind();
                const bool plain = join.take() == MatchSelection::All &&
                                   !join.expect().asserts_anything() && !suffix.present;
                join.set_collect_row_poison(plain && !allowed.allows(kRowPoisonColumn));
                left.permit(kRowPoisonColumn);
                right.permit(kRowPoisonColumn);
                const bool left_rows = kind == JoinKind::Inner || kind == JoinKind::Left ||
                                       kind == JoinKind::Semi || kind == JoinKind::Anti ||
                                       kind == JoinKind::Cross || kind == JoinKind::Asof;
                const bool right_rows =
                    kind == JoinKind::Inner || kind == JoinKind::Right || kind == JoinKind::Cross;
                if (!plain || !left_rows) {
                    left.forbid(kRowPoisonColumn);
                }
                if (!plain || !right_rows) {
                    right.forbid(kRowPoisonColumn);
                }
                mark(*children[0], left);
                mark(*children[1], right);
            }
            return;
        }
        case NodeKind::Scan: {
            // A poisoned source column that no consumer carries is
            // collected where it is scanned.
            Allowed passed = allowed;
            passed.permit(kUnplacedColumn);
            ScanNode::PoisonAllowance allowance{.all_except = passed.all_except, .names = {}};
            allowance.names.assign(passed.names.begin(), passed.names.end());
            node_cast<ScanNode>(node).set_poison_allowance(std::move(allowance));
            return;
        }
        case NodeKind::Construct: {
            // A literal is a source too, under the testing hook.
            Allowed passed = allowed;
            passed.permit(kUnplacedColumn);
            ScanNode::PoisonAllowance allowance{.all_except = passed.all_except, .names = {}};
            allowance.names.assign(passed.names.begin(), passed.names.end());
            node_cast<ConstructNode>(node).set_poison_allowance(std::move(allowance));
            return;
        }
        default:
            // Every other operator reads, moves or regroups rows in ways that
            // do not carry poison yet: nothing below it may hold poison.
            break;
    }
    // Row poison (a filter's poisoned decision) passes only through the
    // operators that keep the row-poison column with its row and read no
    // other row; the first other one collects it (`settle`).
    if (!carries_row_poison(node)) {
        below.forbid(kRowPoisonColumn);
    }
    for (auto& child : node.mutable_children()) {
        if (child != nullptr) {
            mark(*child, below);
        }
    }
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
/// `tail`, top-k), or is a join whose `mark` let it in on that side.
auto takes_row_poison(const Node& node, const Node& child) -> bool {
    switch (node.kind()) {
        case NodeKind::Head:
        case NodeKind::Tail:
        case NodeKind::TopK:
            return true;
        case NodeKind::Join:
            return mark_state().row_poison_allowed.contains(&child);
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
/// alone: the row-local operators, the limits, `distinct` (which collects
/// every column it compares) and `rbind`. Every other operator keeps the
/// marks `mark` gave it, behind an adapter.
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
            // As `mark_update_fields`: a field read by a field beside it
            // cannot carry.
            const Allowed reads = sibling_reads(update);
            for (auto& field : update.mutable_fields()) {
                const auto [passes_on, makes_poison, hoisted_panic, collects_panic] =
                    classify_update_field(update, field, windowed);
                std::vector<ColumnRef> refs;
                collect_expr_columns(guarded_field_expr(update, field), refs);
                const bool reads_poison = std::ranges::any_of(refs, [&](const ColumnRef& ref) {
                    return !ref.lexical && input.contains(ref.name);
                });
                field.carry_poison =
                    reads.allows(field.alias) &&
                    (makes_poison || (passes_on && (reads_poison || hoisted_panic)));
                if (!(field.carry_poison && passes_on)) {
                    poisoned_reads(refs, input, before);
                }
            }
            break;
        }
        case NodeKind::Filter: {
            const auto& predicate = node_cast<FilterNode>(node).predicate();
            const auto rule = field_poison_rule(predicate);
            if (rule != FieldPoisonRule::Transparent && rule != FieldPoisonRule::Inspecting &&
                rule != FieldPoisonRule::Nested) {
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
    // `node`. A migrated operator's own reads; for a legacy operator,
    // whatever `mark` did not allow its input to hold, which the legacy
    // marks collected further down.
    std::vector<std::vector<std::string>> before(inputs.size());
    {
        const bool migrated = forward_migrated(node, windowed);
        const bool touches =
            node_holds_panic(node) ||
            std::ranges::any_of(inputs, [](const auto& in) { return !in.empty(); });
        if (touches) {
            ++(migrated ? mark_state().stats.forward : mark_state().stats.legacy);
        }
        if (migrated && inputs.size() == 1) {
            before.front() = forward_reads_before(node, inputs.front(), windowed);
        } else if (!migrated) {
            for (std::size_t index = 0; index < inputs.size(); ++index) {
                const auto& child = node.children()[index];
                const auto allowed = child != nullptr ? mark_state().allowed_of.find(child.get())
                                                      : mark_state().allowed_of.end();
                if (allowed == mark_state().allowed_of.end()) {
                    continue;
                }
                for (const auto& name : inputs[index]) {
                    if (!is_optional_hidden_column(name) && !allowed->second.allows(name)) {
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
    // A join that carries a poisoned key on its left side leaves the key
    // cell of a left, semi or anti join's row unknown: collected under the
    // join when its consumers cannot carry that.
    std::vector<std::string> join_left_keys;
    if (node.kind() == NodeKind::Join && inputs.size() == 2) {
        const auto& join = node_cast<JoinNode>(node);
        const auto allowed = mark_state().consumer_allowed.find(&node);
        if (join_expands(join) && join.kind() != JoinKind::Inner &&
            allowed != mark_state().consumer_allowed.end()) {
            for (const auto& key : join.keys()) {
                if (inputs[0].contains(key.left) && !allowed->second.allows(key.left)) {
                    join_left_keys.push_back(key.left);
                }
            }
        }
    }
    // A key that may be poisoned is collected under its operator, after the
    // rows dropped below it are gone (`mark` lets it be poisoned there).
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
        if (index == 0) {
            for (const auto& name : join_left_keys) {
                poisoned.push_back(name);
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
        // join takes it on the sides `mark` let it. A row that may not exist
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
            // The source's poisoned columns this scan passes on. The forward
            // pass passes them all; the first operator that needs one present
            // collects it.
            node_cast<ScanNode>(node).set_poison_allowance(
                ScanNode::PoisonAllowance{.all_except = true, .names = {}});
            const auto& scan = node_cast<ScanNode>(node);
            std::set<std::string> out;
            if (sources != nullptr) {
                if (const auto it = sources->find(scan.source_name()); it != sources->end()) {
                    for (const auto& name : it->second) {
                        if (scan.poison_allowance().allows(name)) {
                            out.insert(name);
                        }
                    }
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
            node_cast<ConstructNode>(node).set_poison_allowance(
                ScanNode::PoisonAllowance{.all_except = true, .names = {}});
            std::set<std::string> out;
            const auto& construct = node_cast<ConstructNode>(node);
            if (sources != nullptr && sources->contains(kLiteralSources)) {
                for (const auto& column : construct.columns()) {
                    if (column.expr_node == nullptr &&
                        construct.poison_allowance().allows(column.name)) {
                        out.insert(column.name);
                    }
                }
            }
            return out;
        }
        case NodeKind::Filter: {
            auto& filter = node_cast<FilterNode>(node);
            if (filter.carry_row_poison()) {
                std::vector<ColumnRef> refs;
                collect_expr_columns(filter.predicate(), refs);
                filter.set_carry_row_poison(contains_panic(filter.predicate()) ||
                                            std::ranges::any_of(refs, [&](const ColumnRef& ref) {
                                                return !ref.lexical && input.contains(ref.name);
                                            }));
            }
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
            for (auto& field : update.mutable_fields()) {
                const Expr expr = guarded_field_expr(update, field);
                if (field.carry_poison && !contains_panic(expr)) {
                    std::vector<ColumnRef> refs;
                    collect_expr_columns(expr, refs);
                    field.carry_poison = std::ranges::any_of(refs, [&](const ColumnRef& ref) {
                        return !ref.lexical && input.contains(ref.name);
                    });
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
            // Row poison passes on, to be collected under the first operator
            // that does not take it (a filter between may drop the row).
            join.set_collect_row_poison(false);
            return out;
        }
        default:
            // Nothing below another operator holds poison (`mark`), and the
            // operators that create it are updates.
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

auto last_poison_pass_stats() -> PoisonPassStats {
    return mark_state().stats;
}

void mark_poison_carrying(Node& root, const SourcePoison* sources) {
    // Marking again (the interpreter re-marks a plan once its sources are
    // known) starts from the plan without the collectors the last marks put.
    remove_collectors(root);
    mark_state() = MarkState{};
    std::uint64_t next_id = 0;
    max_node_id(root, next_id);
    ++next_id;
    mark(root, Allowed::everything());
    (void)settle(root, sources, next_id, /*windowed=*/false);
}

}  // namespace ibex::ir
