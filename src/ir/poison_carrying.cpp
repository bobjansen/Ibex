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

auto field_poison_rule(const Expr& top) -> FieldPoisonRule {
    if (is_poison_transparent(top)) {
        return FieldPoisonRule::Transparent;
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

void mark(Node& node, const Allowed& allowed);

/// The marks of an update's fields, given what its consumers allow; returns
/// what it allows its input. `windowed`: the fields run over each row's
/// window (a `window` clause), where only a field passing poison on by rule
/// P1, P2 or P5 carries it, and a `panic` is collected where it is computed.
auto mark_update_fields(UpdateNode& update, const Allowed& allowed, bool windowed) -> Allowed {
    const bool grouped = !update.group_by().empty();
    // A field read by a field beside it cannot carry: that reader would see
    // it before the clause's rules apply. A field reading its own name reads
    // the input column, not itself.
    Allowed reads = Allowed::everything();
    for (const auto& field : update.fields()) {
        Allowed by_field = Allowed::everything();
        forbid_reads(field.expr, by_field);
        for (const auto& name : by_field.names) {
            if (name != field.alias) {
                reads.forbid(name);
            }
        }
    }
    Allowed below = allowed;
    for (const auto& field : update.fields()) {
        below.permit(field.alias);  // overwritten, so never read
    }
    for (auto& field : update.mutable_fields()) {
        // A field that carries poison may read poisoned columns when its
        // expression passes their poison on (P1-P5). Whether it actually
        // reads one is decided bottom-up (`settle`).
        const auto rule = field_poison_rule(field.expr);
        const bool row_local =
            is_row_local_update_expr(field.expr) && !contains_aggregate_call(field.expr);
        bool passes_on = rule != FieldPoisonRule::Collects;
        bool makes_poison = contains_panic(field.expr);
        if (windowed) {
            passes_on = !makes_poison &&
                        (rule == FieldPoisonRule::Transparent || rule == FieldPoisonRule::Spread ||
                         rule == FieldPoisonRule::Ordered);
            makes_poison = false;
        } else if (!row_local) {
            // A field that reads its row's group or neighbours: rule P5. An
            // aggregate needs a group (`grouped_update_carrying_poison`); a
            // rolling call with its own window and an order-dependent call
            // need none. A `panic` inside it is collected where it is
            // computed.
            passes_on = !makes_poison && (rule == FieldPoisonRule::Ordered ||
                                          (rule == FieldPoisonRule::Spread &&
                                           (grouped || !contains_aggregate_call(field.expr))));
            makes_poison = false;
        }
        const bool carries =
            allowed.allows(field.alias) && reads.allows(field.alias) && (makes_poison || passes_on);
        field.carry_poison = carries;
        if (!(carries && passes_on)) {
            forbid_reads(field.expr, below);
        }
    }
    for (const auto& key : update.group_by()) {
        below.forbid(key.name);  // decides the groups
    }
    return below;
}

/// Rule P5: a poisoned row poisons its group's result of each aggregation
/// that reads it. An input may be poisoned when every aggregation reading it
/// has a result its consumers carry, or when none reads it (it is dropped); a
/// key is collected (it decides the groups).
auto mark_aggregations(const std::vector<AggSpec>& aggregations,
                       const std::vector<ColumnRef>& group_by, const Allowed& allowed) -> Allowed {
    Allowed below = Allowed::everything();
    for (const auto& spec : aggregations) {
        if (allowed.allows(spec.alias)) {
            continue;
        }
        for (const auto* column : {&spec.column, &spec.paired}) {
            if (!column->name.empty() && !column->lexical) {
                below.forbid(column->name);
            }
        }
    }
    for (const auto& key : group_by) {
        below.forbid(key.name);
    }
    return below;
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
        case NodeKind::Rbind: {
            // Each output row keeps its source row's poison. A TimeFrame
            // merge orders rows by the time index, which cannot be updated
            // and so holds no poison.
            for (auto& child : node.mutable_children()) {
                if (child != nullptr) {
                    mark(*child, allowed);
                }
            }
            return;
        }
        case NodeKind::Head:
        case NodeKind::Tail: {
            // Rows kept by position keep their poison. Group keys decide
            // which rows are kept, so they are collected.
            const bool head = node.kind() == NodeKind::Head;
            const auto& count = head ? static_cast<const HeadNode&>(node).count_expr()
                                     : static_cast<const TailNode&>(node).count_expr();
            const auto& group_by = head ? static_cast<const HeadNode&>(node).group_by()
                                        : static_cast<const TailNode&>(node).group_by();
            below = allowed;
            forbid_reads(count, below);
            for (const auto& key : group_by) {
                below.forbid(key.name);
            }
            break;
        }
        case NodeKind::FilterHead:
        case NodeKind::FilterTail: {
            below = allowed;
            forbid_reads(node.kind() == NodeKind::FilterHead
                             ? static_cast<const FilterHeadNode&>(node).predicate()
                             : static_cast<const FilterTailNode&>(node).predicate(),
                         below);
            break;
        }
        case NodeKind::TopK: {
            // A sort and a head: the order keys and the group keys decide
            // which rows are kept, so they are collected.
            const auto& topk = static_cast<const TopKNode&>(node);
            if (topk.keys().empty()) {
                break;  // sorts by every column
            }
            below = allowed;
            for (const auto& key : topk.keys()) {
                below.forbid(key.name);
            }
            for (const auto& key : topk.group_by()) {
                below.forbid(key.name);
            }
            break;
        }
        case NodeKind::Update: {
            auto& update = static_cast<UpdateNode&>(node);
            if (!update.tuple_fields().empty() || update.guard() != nullptr) {
                break;  // tuple and guarded updates do not carry poison yet
            }
            below = mark_update_fields(update, allowed, /*windowed=*/false);
            break;
        }
        case NodeKind::Window: {
            // A `window` clause over its update: the update's fields are
            // evaluated over each row's window (`window_update_carrying_poison`).
            const auto& window = static_cast<const WindowNode&>(node);
            auto& children = node.mutable_children();
            if (children.size() != 1 || children.front() == nullptr ||
                children.front()->kind() != NodeKind::Update) {
                break;
            }
            auto& update = static_cast<UpdateNode&>(*children.front());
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
            const Allowed update_below = mark_update_fields(update, fields_allowed, true);
            for (auto& child : update.mutable_children()) {
                if (child != nullptr) {
                    mark(*child, update_below);
                }
            }
            return;
        }
        case NodeKind::Aggregate: {
            const auto& aggregate = static_cast<const AggregateNode&>(node);
            below = mark_aggregations(aggregate.aggregations(), aggregate.group_by(), allowed);
            break;
        }
        case NodeKind::Resample: {
            // An aggregate with the bucket start as one more key. The time
            // index cannot be updated, so it holds no poison to forbid.
            const auto& resample = static_cast<const ResampleNode&>(node);
            below = mark_aggregations(resample.aggregations(), resample.group_by(), allowed);
            break;
        }
        case NodeKind::Join: {
            // An output row takes the poison of the input rows it is built
            // from. A key or a column the predicate reads decides the
            // matches, so it is collected. Under a suffix clause an input
            // column's output name is its own or the suffixed one, depending
            // on a collision this pass cannot see: both must be allowed.
            auto& join = static_cast<JoinNode&>(node);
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
            for (const auto& key : join.keys()) {
                left.forbid(key.left);
                right.forbid(key.right);
            }
            if (join.predicate().has_value()) {
                forbid_reads(*join.predicate(), left);
                forbid_reads(*join.predicate(), right);
            }
            auto& children = node.mutable_children();
            if (children.size() == 2 && children[0] != nullptr && children[1] != nullptr) {
                mark(*children[0], left);
                mark(*children[1], right);
            }
            return;
        }
        case NodeKind::Scan: {
            // A poisoned source column that no consumer carries is
            // collected where it is scanned.
            ScanNode::PoisonAllowance allowance{.all_except = allowed.all_except, .names = {}};
            allowance.names.assign(allowed.names.begin(), allowed.names.end());
            static_cast<ScanNode&>(node).set_poison_allowance(std::move(allowance));
            return;
        }
        case NodeKind::Construct: {
            // A literal is a source too, under the testing hook.
            ScanNode::PoisonAllowance allowance{.all_except = allowed.all_except, .names = {}};
            allowance.names.assign(allowed.names.begin(), allowed.names.end());
            static_cast<ConstructNode&>(node).set_poison_allowance(std::move(allowance));
            return;
        }
        default:
            // Every other operator reads, moves or regroups rows in ways that
            // do not carry poison yet: nothing below it may hold poison.
            break;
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
auto settle(Node& node, const SourcePoison* sources) -> std::set<std::string> {
    std::vector<std::set<std::string>> inputs;
    for (auto& child : node.mutable_children()) {
        inputs.push_back(child != nullptr ? settle(*child, sources) : std::set<std::string>{});
    }
    std::set<std::string> input = inputs.size() == 1 ? inputs.front() : std::set<std::string>{};
    switch (node.kind()) {
        case NodeKind::Scan: {
            // The source's poisoned columns this scan passes on.
            const auto& scan = static_cast<const ScanNode&>(node);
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
            std::set<std::string> out;
            const auto& construct = static_cast<const ConstructNode&>(node);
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
        case NodeKind::Filter:
        case NodeKind::Order:
        case NodeKind::Head:
        case NodeKind::Tail:
        case NodeKind::FilterHead:
        case NodeKind::FilterTail:
            return input;
        case NodeKind::TopK:
            static_cast<TopKNode&>(node).set_carry_poison(!input.empty());
            return input;
        case NodeKind::Window: {
            // The update below settled its fields; what may be poisoned
            // above is what it passes on.
            static_cast<WindowNode&>(node).set_carry_poison(!input.empty());
            return input;
        }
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
            update.set_carry_poison(!update.group_by().empty() && carried);
            return out;
        }
        case NodeKind::Aggregate:
        case NodeKind::Resample: {
            const bool resample = node.kind() == NodeKind::Resample;
            const auto& aggregations = resample
                                           ? static_cast<const ResampleNode&>(node).aggregations()
                                           : static_cast<const AggregateNode&>(node).aggregations();
            std::set<std::string> out;
            for (const auto& spec : aggregations) {
                if (input.contains(spec.column.name) || input.contains(spec.paired.name)) {
                    out.insert(spec.alias);
                }
            }
            if (!resample) {
                static_cast<AggregateNode&>(node).set_carry_poison(!out.empty());
            }
            return out;
        }
        case NodeKind::Join: {
            auto& join = static_cast<JoinNode&>(node);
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
            }
            // Also when only a semi or anti join's right side holds poison,
            // so that the wrapper sets it aside for the kernel.
            join.set_carry_poison(!out.empty() || (inputs.size() == 2 && !inputs[1].empty()));
            return out;
        }
        default:
            // Nothing below another operator holds poison (`mark`), and the
            // operators that create it are updates.
            return {};
    }
}

}  // namespace

auto plan_contains_panic(const Node& plan) -> bool {
    const auto any = [](const auto& exprs) {
        return std::ranges::any_of(exprs, [](const Expr& expr) { return contains_panic(expr); });
    };
    bool found = false;
    switch (plan.kind()) {
        case NodeKind::Filter:
            found = contains_panic(static_cast<const FilterNode&>(plan).predicate());
            break;
        case NodeKind::FilterHead:
            found = contains_panic(static_cast<const FilterHeadNode&>(plan).predicate());
            break;
        case NodeKind::FilterTail:
            found = contains_panic(static_cast<const FilterTailNode&>(plan).predicate());
            break;
        case NodeKind::Update: {
            const auto& update = static_cast<const UpdateNode&>(plan);
            found =
                std::ranges::any_of(update.fields(),
                                    [](const FieldSpec& f) { return contains_panic(f.expr); }) ||
                (update.guard() != nullptr && contains_panic(*update.guard())) ||
                std::ranges::any_of(update.tuple_fields(), [](const TupleFieldSpec& t) {
                    return t.source != nullptr && plan_contains_panic(*t.source);
                });
            break;
        }
        case NodeKind::Join: {
            const auto& predicate = static_cast<const JoinNode&>(plan).predicate();
            found = predicate.has_value() && contains_panic(*predicate);
            break;
        }
        case NodeKind::ExternCall:
            found = any(static_cast<const ExternCallNode&>(plan).args());
            break;
        case NodeKind::Map:
            found = std::ranges::any_of(static_cast<const MapNode&>(plan).fields(),
                                        [](const FieldSpec& f) { return contains_panic(f.expr); });
            break;
        default:
            break;
    }
    return found || std::ranges::any_of(plan.children(), [](const NodePtr& child) {
               return child != nullptr && plan_contains_panic(*child);
           });
}

void mark_poison_carrying(Node& root, const SourcePoison* sources) {
    mark(root, Allowed::everything());
    (void)settle(root, sources);
}

}  // namespace ibex::ir
