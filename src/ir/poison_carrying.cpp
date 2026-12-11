// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>

#include <algorithm>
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
                if (node.callee == "panic" || !behavior.has_value() ||
                    *behavior == NullBehavior::Absorbs) {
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

auto field_poison_rule(const Expr& top) -> FieldPoisonRule {
    if (is_poison_transparent(top)) {
        return FieldPoisonRule::Transparent;
    }
    const Expr& expr = peel_poison_wrappers(top);
    // An argument of an inspecting call: transparent, or a NULL or `panic`
    // alternative (no input of its own).
    const auto argument_ok = [](const ExprPtr& arg) {
        return arg != nullptr &&
               (is_poison_transparent(*arg) || is_panic_call(*arg) || is_null_literal_call(*arg));
    };
    if (const auto* is_null = std::get_if<IsNullExpr>(&expr.node)) {
        return is_null->operand != nullptr && is_poison_transparent(*is_null->operand)
                   ? FieldPoisonRule::Inspecting
                   : FieldPoisonRule::Collects;
    }
    if (const auto* call = std::get_if<CallExpr>(&top.node)) {
        const bool ordered = call->callee == "lag" || call->callee == "lead" ||
                             call->callee == "cumsum" || call->callee == "cumprod" ||
                             call->callee == "fill_forward" || call->callee == "fill_backward";
        if (ordered && call->named_args.empty() && !call->args.empty() &&
            call->args.front() != nullptr && is_poison_transparent(*call->args.front()) &&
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
    return FieldPoisonRule::Collects;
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
        return all_except != names.contains(name);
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

void mark(Node& node, const Allowed& allowed) {
    Allowed below = Allowed::nothing();
    switch (node.kind()) {
        case NodeKind::Project: {
            // A dropped column is never read; a kept one is allowed if the
            // consumers above allow it.
            const auto& project = static_cast<const ProjectNode&>(node);
            below = Allowed::everything();
            for (const auto& column : project.columns()) {
                if (!allowed.allows(column.name)) {
                    below.forbid(column.name);
                }
            }
            break;
        }
        case NodeKind::Rename: {
            const auto& rename = static_cast<const RenameNode&>(node);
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
            below = allowed;
            forbid_reads(static_cast<const FilterNode&>(node).predicate(), below);
            break;
        }
        case NodeKind::Order: {
            // A sort moves each row's poison with it; the keys decide the
            // order, so they are collected. A bare `order` sorts by every
            // column.
            const auto& keys = static_cast<const OrderNode&>(node).keys();
            if (keys.empty()) {
                break;
            }
            below = allowed;
            for (const auto& key : keys) {
                below.forbid(key.name);
            }
            break;
        }
        case NodeKind::Update: {
            auto& update = static_cast<UpdateNode&>(node);
            if (!update.group_by().empty() || !update.tuple_fields().empty() ||
                update.guard() != nullptr) {
                break;  // grouped, tuple and guarded updates do not carry poison yet
            }
            // A field read by a field beside it cannot carry: that reader
            // would see it before the clause's rules apply.
            Allowed reads = Allowed::everything();
            for (const auto& field : update.fields()) {
                forbid_reads(field.expr, reads);
            }
            below = allowed;
            for (const auto& field : update.fields()) {
                below.permit(field.alias);  // overwritten, so never read
            }
            for (auto& field : update.mutable_fields()) {
                // A field that carries poison may read poisoned columns when
                // its expression passes their poison on (P1-P4). Whether it
                // actually reads one is decided bottom-up (`settle`).
                const bool passes_on = field_poison_rule(field.expr) != FieldPoisonRule::Collects;
                const bool carries = allowed.allows(field.alias) && reads.allows(field.alias) &&
                                     (contains_panic(field.expr) || passes_on);
                field.carry_poison = carries;
                if (!(carries && passes_on)) {
                    forbid_reads(field.expr, below);
                }
            }
            break;
        }
        case NodeKind::Aggregate: {
            // Rule P5: a poisoned row poisons its group's result of each
            // aggregation that reads it. An input may be poisoned when every
            // aggregation reading it has a result its consumers carry; a key
            // is collected (it decides the groups).
            const auto& aggregate = static_cast<const AggregateNode&>(node);
            std::set<std::string> carried;
            std::set<std::string> refused;
            for (const auto& spec : aggregate.aggregations()) {
                auto& into = allowed.allows(spec.alias) ? carried : refused;
                for (const auto* column : {&spec.column, &spec.paired}) {
                    if (!column->name.empty() && !column->lexical) {
                        into.insert(column->name);
                    }
                }
            }
            for (const auto& name : carried) {
                if (!refused.contains(name)) {
                    below.permit(name);
                }
            }
            for (const auto& key : aggregate.group_by()) {
                below.forbid(key.name);
            }
            break;
        }
        default:
            // Every other operator reads, moves or regroups rows in ways that
            // do not carry poison yet: nothing below it may hold poison.
            return;
    }
    for (auto& child : node.mutable_children()) {
        if (child != nullptr) {
            mark(*child, below);
        }
    }
}

/// Bottom-up: the output columns of `node` that may hold poison, given the
/// marks. A transparent field keeps its mark only when it reads such a
/// column; otherwise carrying would only cost it the parallel route.
auto settle(Node& node) -> std::set<std::string> {
    std::vector<std::set<std::string>> inputs;
    for (auto& child : node.mutable_children()) {
        inputs.push_back(child != nullptr ? settle(*child) : std::set<std::string>{});
    }
    std::set<std::string> input = inputs.size() == 1 ? inputs.front() : std::set<std::string>{};
    switch (node.kind()) {
        case NodeKind::Filter:
        case NodeKind::Order:
            return input;
        case NodeKind::Project: {
            std::set<std::string> out;
            for (const auto& column : static_cast<const ProjectNode&>(node).columns()) {
                if (input.contains(column.name)) {
                    out.insert(column.name);
                }
            }
            return out;
        }
        case NodeKind::Rename: {
            const auto& rename = static_cast<const RenameNode&>(node);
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
            auto& update = static_cast<UpdateNode&>(node);
            std::set<std::string> out = input;
            for (auto& field : update.mutable_fields()) {
                if (field.carry_poison && !contains_panic(field.expr)) {
                    std::vector<ColumnRef> refs;
                    collect_expr_columns(field.expr, refs);
                    field.carry_poison = std::ranges::any_of(refs, [&](const ColumnRef& ref) {
                        return !ref.lexical && input.contains(ref.name);
                    });
                }
            }
            for (const auto& field : update.fields()) {
                if (field.carry_poison) {
                    out.insert(field.alias);
                } else {
                    out.erase(field.alias);
                }
            }
            return out;
        }
        case NodeKind::Aggregate: {
            auto& aggregate = static_cast<AggregateNode&>(node);
            std::set<std::string> out;
            for (const auto& spec : aggregate.aggregations()) {
                if (input.contains(spec.column.name) || input.contains(spec.paired.name)) {
                    out.insert(spec.alias);
                }
            }
            aggregate.set_carry_poison(!out.empty());
            return out;
        }
        default:
            // Nothing below another operator holds poison (`mark`), and the
            // operators that create it are updates.
            return {};
    }
}

}  // namespace

void mark_poison_carrying(Node& root) {
    mark(root, Allowed::everything());
    (void)settle(root);
}

}  // namespace ibex::ir
