// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/canonicalize.hpp>
#include <ibex/ir/column_name_map.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/expression_staging.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/optimizer.hpp>
#include <ibex/ir/poison_carrying.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::ir {

namespace {

// Counter for synthesizing fresh NodeIds during a canonicalize pass. Seeded at
// canonicalize() entry to (max id in tree + 1) so it never collides with
// existing IDs in the input. Behind a function-local-static accessor rather
// than a bare namespace global: one entry point owns the mutation and there is
// no static-init ordering to worry about. Mirrors scalars_ptr() in
// src/runtime/ops.cpp.
auto next_id_counter() -> std::uint64_t& {
    thread_local std::uint64_t next_id = 0;
    return next_id;
}

auto fresh_id() -> NodeId {
    return NodeId{next_id_counter()++};
}

// Node kind is checked immediately before every downcast below; see the
// same convention in interpreter.cpp / runtime_entry.cpp / emitter.cpp.

// Takes Node& (not const Node&): every call site already has mutable access
// (root is an owned NodePtr), and ProgramNode only exposes a nullable
// main-node accessor on the mutable side.
auto collect_max_id(Node& n, std::uint64_t& m) -> void {
    m = std::max(m, n.id().value);
    for (const auto& c : n.mutable_children()) {
        collect_max_id(*c, m);
    }
    if (n.kind() == NodeKind::Program) {
        auto& prog = node_cast<ProgramNode>(n);
        for (const auto& p : prog.mutable_preamble()) {
            if (p) {
                collect_max_id(*p, m);
            }
        }
        auto& main_ptr = prog.mutable_main_node();
        if (main_ptr) {
            collect_max_id(*main_ptr, m);
        }
    }
}

// Move-steal a unique child out of `parent`, returning it and leaving `parent`
// with an empty children vector. Precondition: parent has exactly one child.
auto take_unique_child(Node& parent) -> NodePtr {
    auto& kids = parent.mutable_children();
    NodePtr child = std::move(kids.front());
    kids.clear();
    return child;
}

// Returns true when every Order key names a column that appears in the
// projection's output (no Project may have computed columns after lowering,
// so a key passes iff its name is one of the projected column names).
auto keys_preserved_by_project(const std::vector<OrderKey>& keys, const ProjectNode& proj) -> bool {
    robin_hood::unordered_set<std::string> out;
    out.reserve(proj.columns().size());
    for (const auto& col : proj.columns()) {
        out.insert(col.name);
    }
    return std::ranges::all_of(keys, [&](const OrderKey& k) { return out.contains(k.name); });
}

// Returns true when every group_by column appears in the projection output.
auto group_by_preserved_by_project(const std::vector<ColumnRef>& group_by, const ProjectNode& proj)
    -> bool {
    robin_hood::unordered_set<std::string> out;
    out.reserve(proj.columns().size());
    for (const auto& col : proj.columns()) {
        out.insert(col.name);
    }
    return std::ranges::all_of(group_by, [&](const ColumnRef& c) { return out.contains(c.name); });
}

// Remap an Order key list through a Rename: any key whose name matches a
// RenameSpec's new_name is rewritten to the corresponding old_name, so the
// sort comparator references the pre-rename schema beneath.
auto remap_keys_through_rename(std::vector<OrderKey> keys, const std::vector<RenameSpec>& renames)
    -> std::vector<OrderKey> {
    const ColumnNameMap names(renames);
    for (auto& k : keys) {
        k.name = names.input_name(k.name);
    }
    return keys;
}

auto remap_group_by_through_rename(std::vector<ColumnRef> group_by,
                                   const std::vector<RenameSpec>& renames)
    -> std::vector<ColumnRef> {
    const ColumnNameMap names(renames);
    for (auto& c : group_by) {
        c.name = names.input_name(c.name);
    }
    return group_by;
}

// Collect the set of column names referenced by a predicate expression.
void collect_filter_column_refs(const Expr& expr, robin_hood::unordered_set<std::string>& out) {
    std::visit(
        [&](const auto& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, ColumnRef>) {
                // `^name` names a scalar binding, so it is not a dependency on
                // any column of the input.
                if (!n.lexical) {
                    out.insert(n.name);
                }
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr>) {
                collect_filter_column_refs(*n.left, out);
                collect_filter_column_refs(*n.right, out);
            } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                collect_filter_column_refs(*n.left, out);
                if (n.right) {
                    collect_filter_column_refs(*n.right, out);
                }
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                for (const auto& arg : n.args) {
                    collect_filter_column_refs(*arg, out);
                }
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                collect_filter_column_refs(*n.operand, out);
            }
        },
        expr.node);
}

// Collect columns pinned to a literal constant by a conjunctive predicate.
// Walks through FilterAnd nodes; any `col == literal` (or `literal == col`)
// contributes `col`. Other shapes (OR, NOT, arithmetic, non-Eq comparisons)
// are skipped — the column is not provably constant under those.
void collect_equality_pinned_cols(const Expr& expr, robin_hood::unordered_set<std::string>& out) {
    std::visit(
        [&](const auto& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, LogicalExpr>) {
                if (n.op == LogicalOp::And) {
                    collect_equality_pinned_cols(*n.left, out);
                    collect_equality_pinned_cols(*n.right, out);
                }
            } else if constexpr (std::is_same_v<T, CompareExpr>) {
                if (n.op == CompareOp::Eq) {
                    const auto* lcol = std::get_if<ColumnRef>(&n.left->node);
                    const auto* llit = std::get_if<Literal>(&n.left->node);
                    const auto* rcol = std::get_if<ColumnRef>(&n.right->node);
                    const auto* rlit = std::get_if<Literal>(&n.right->node);
                    if ((lcol != nullptr) && !lcol->lexical && (rlit != nullptr)) {
                        out.insert(lcol->name);
                    } else if ((rcol != nullptr) && !rcol->lexical && (llit != nullptr)) {
                        out.insert(rcol->name);
                    }
                }
            }
        },
        expr.node);
}

auto canon(NodePtr node) -> NodePtr;
auto rewrite_root(NodePtr node) -> NodePtr;

// Helpers for predicate simplification (R17).

auto make_bool_lit(bool b) -> Expr {
    return Expr{.node = Literal{.value = b}};
}

auto try_get_bool(const Expr& expr) -> std::optional<bool> {
    if (const auto* lit = std::get_if<Literal>(&expr.node)) {
        if (const auto* b = std::get_if<bool>(&lit->value)) {
            return *b;
        }
    }
    return std::nullopt;
}

// Evaluate a binary comparison between two FilterLiteral values, when their
// underlying types match. Returns std::nullopt if the comparison isn't
// well-defined (mismatched types, or the variant alternative isn't ordered).
auto fold_cmp(CompareOp op, const Literal& l, const Literal& r) -> std::optional<bool> {
    if (l.value.index() != r.value.index()) {
        return std::nullopt;
    }
    return std::visit(
        [&](const auto& lv) -> std::optional<bool> {
            using T = std::decay_t<decltype(lv)>;
            const auto& rv = std::get<T>(r.value);
            if constexpr (std::is_same_v<T, NullScalar> || std::is_same_v<T, ValueListPtr>) {
                // A comparison with NULL is null, not a constant true/false.
                return std::nullopt;
            } else if constexpr (std::is_same_v<T, DecimalValue>) {
                // Numeric, across scales: decimal"1.0" == decimal"1.00".
                const auto ord = decimal::compare(lv, rv);
                switch (op) {
                    case CompareOp::Eq:
                        return ord == 0;
                    case CompareOp::Ne:
                        return ord != 0;
                    case CompareOp::Lt:
                        return ord < 0;
                    case CompareOp::Le:
                        return ord <= 0;
                    case CompareOp::Gt:
                        return ord > 0;
                    case CompareOp::Ge:
                        return ord >= 0;
                    case CompareOp::In:
                        break;
                }
                return std::nullopt;
            } else {
                switch (op) {
                    case CompareOp::Eq:
                        return lv == rv;
                    case CompareOp::Ne:
                        return lv != rv;
                    case CompareOp::Lt:
                        return lv < rv;
                    case CompareOp::Le:
                        return lv <= rv;
                    case CompareOp::Gt:
                        return lv > rv;
                    case CompareOp::Ge:
                        return lv >= rv;
                    case CompareOp::In:
                        break;
                }
                return std::nullopt;
            }
        },
        l.value);
}

// Fold an arithmetic op on two literals when both are numeric (int64 or
// double, matching types). Mod is integer-only. Returns nullopt otherwise.
auto fold_arith(ArithmeticOp op, const Literal& l, const Literal& r) -> std::optional<Literal> {
    // `date"2024-01-01" + 30` is a literal too, so a comparison with it stays
    // one with a constant. Outside Date's range it is left to run.
    if (const auto* date = std::get_if<Date>(&l.value)) {
        const auto* days = r.duration ? nullptr : std::get_if<std::int64_t>(&r.value);
        constexpr std::int64_t kLimit = std::numeric_limits<std::int32_t>::max();
        if (days == nullptr || *days > kLimit || *days < -kLimit ||
            (op != ArithmeticOp::Add && op != ArithmeticOp::Sub)) {
            return std::nullopt;
        }
        const std::int64_t shifted = date->days + (op == ArithmeticOp::Add ? *days : -*days);
        if (shifted > kLimit || shifted < std::numeric_limits<std::int32_t>::min()) {
            return std::nullopt;
        }
        return Literal{.value = Date{static_cast<std::int32_t>(shifted)}};
    }
    // `ts"2024-01-01" + 5m` likewise, unless it leaves Timestamp's range.
    if (const auto* ts = std::get_if<Timestamp>(&l.value)) {
        const auto* nanos = std::get_if<std::int64_t>(&r.value);
        if (nanos == nullptr || (op != ArithmeticOp::Add && op != ArithmeticOp::Sub)) {
            return std::nullopt;
        }
        constexpr auto kMin = std::numeric_limits<std::int64_t>::min();
        constexpr auto kMax = std::numeric_limits<std::int64_t>::max();
        const bool leaves =
            op == ArithmeticOp::Add
                ? (*nanos > 0 ? ts->nanos > kMax - *nanos : ts->nanos < kMin - *nanos)
                : (*nanos > 0 ? ts->nanos < kMin + *nanos : ts->nanos > kMax + *nanos);
        if (leaves) {
            return std::nullopt;
        }
        return Literal{
            .value = Timestamp{op == ArithmeticOp::Add ? ts->nanos + *nanos : ts->nanos - *nanos}};
    }
    if (const auto* li = std::get_if<std::int64_t>(&l.value)) {
        const auto* ri = std::get_if<std::int64_t>(&r.value);
        if (ri == nullptr) {
            return std::nullopt;
        }
        const bool duration = l.duration || r.duration;
        switch (op) {
            case ArithmeticOp::Add:
                return Literal{.value = *li + *ri, .duration = duration};
            case ArithmeticOp::Sub:
                return Literal{.value = *li - *ri, .duration = duration};
            case ArithmeticOp::Mul:
                return Literal{.value = *li * *ri, .duration = duration};
            case ArithmeticOp::Div:
                // `/` is Float64 whatever its operands (SPEC 3.1).
                return Literal{.value = static_cast<double>(*li) / static_cast<double>(*ri)};
            case ArithmeticOp::Mod:
                if (*ri == 0) {
                    return std::nullopt;
                }
                return Literal{.value = *li % *ri, .duration = duration};
        }
        return std::nullopt;
    }
    if (const auto* ld = std::get_if<double>(&l.value)) {
        const auto* rd = std::get_if<double>(&r.value);
        if (rd == nullptr) {
            return std::nullopt;
        }
        switch (op) {
            case ArithmeticOp::Add:
                return Literal{.value = *ld + *rd};
            case ArithmeticOp::Sub:
                return Literal{.value = *ld - *rd};
            case ArithmeticOp::Mul:
                return Literal{.value = *ld * *rd};
            case ArithmeticOp::Div:
                return Literal{.value = *ld / *rd};
            case ArithmeticOp::Mod:
                return std::nullopt;
        }
    }
    return std::nullopt;
}

// Bottom-up predicate simplification. Sets `*changed` to true if the result
// differs structurally from the input. Rewrites:
//   - boolean identity/absorbing: x AND true → x, x OR false → x, etc.
//   - double-negation: NOT NOT x → x; NOT literal → folded literal.
//   - literal-only Cmp / Arith → folded literal (Eq, Ne, Lt, …, +, -, …).
//   - IsNull/IsNotNull on a literal → folded bool; a bound null scalar is a
//     literal too, and is null.
auto simplify_expr(Expr expr, bool* changed) -> Expr {
    return std::visit(
        [&](auto& n) -> Expr {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, LogicalExpr>) {
                if (n.op == LogicalOp::Not) {
                    *n.left = simplify_expr(std::move(*n.left), changed);
                    if (auto b = try_get_bool(*n.left); b.has_value()) {
                        *changed = true;
                        return make_bool_lit(!*b);
                    }
                    if (auto* inner = std::get_if<LogicalExpr>(&n.left->node);
                        (inner != nullptr) && inner->op == LogicalOp::Not) {
                        *changed = true;
                        return std::move(*inner->left);
                    }
                    return std::move(expr);
                }
                *n.left = simplify_expr(std::move(*n.left), changed);
                *n.right = simplify_expr(std::move(*n.right), changed);
                const bool is_and = n.op == LogicalOp::And;
                if (auto lb = try_get_bool(*n.left); lb.has_value()) {
                    *changed = true;
                    if (is_and) {
                        return *lb ? std::move(*n.right) : make_bool_lit(false);
                    }
                    return *lb ? make_bool_lit(true) : std::move(*n.right);
                }
                if (auto rb = try_get_bool(*n.right); rb.has_value()) {
                    *changed = true;
                    if (is_and) {
                        return *rb ? std::move(*n.left) : make_bool_lit(false);
                    }
                    return *rb ? make_bool_lit(true) : std::move(*n.left);
                }
                return std::move(expr);
            } else if constexpr (std::is_same_v<T, CompareExpr>) {
                *n.left = simplify_expr(std::move(*n.left), changed);
                *n.right = simplify_expr(std::move(*n.right), changed);
                const auto* ll = std::get_if<Literal>(&n.left->node);
                const auto* rl = std::get_if<Literal>(&n.right->node);
                if ((ll != nullptr) && (rl != nullptr)) {
                    if (auto folded = n.float_comparison == FloatComparison::IEEE
                                          ? fold_cmp(n.op, *ll, *rl)
                                          : std::nullopt;
                        folded.has_value()) {
                        *changed = true;
                        return make_bool_lit(*folded);
                    }
                }
                return std::move(expr);
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                *n.left = simplify_expr(std::move(*n.left), changed);
                *n.right = simplify_expr(std::move(*n.right), changed);
                const auto* ll = std::get_if<Literal>(&n.left->node);
                const auto* rl = std::get_if<Literal>(&n.right->node);
                if ((ll != nullptr) && (rl != nullptr)) {
                    if (auto folded = fold_arith(n.op, *ll, *rl); folded.has_value()) {
                        *changed = true;
                        return Expr{.node = std::move(*folded)};
                    }
                }
                return std::move(expr);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                for (auto& arg : n.args) {
                    *arg = simplify_expr(std::move(*arg), changed);
                }
                return std::move(expr);
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                *n.operand = simplify_expr(std::move(*n.operand), changed);
                if (const auto* literal = std::get_if<Literal>(&n.operand->node)) {
                    *changed = true;
                    const bool null = std::holds_alternative<NullScalar>(literal->value);
                    return make_bool_lit(null != n.negated);
                }
                return std::move(expr);
            } else {
                return std::move(expr);
            }
        },
        expr.node);
}

// Result of a single rule attempt: if the rule fired, `changed` is true and
// `node` holds the rewritten tree; otherwise `node` is returned unchanged.
struct TryResult {
    bool changed;
    NodePtr node;
};

// R17: Simplify a Filter's predicate (boolean identity/absorption, double
// negation, literal-only comparison/arithmetic folding). If the predicate
// reduces to literal `true`, the Filter is dropped; if it reduces to literal
// `false`, the Filter is replaced by Head(0, x) so downstream stages see an
// empty input without a custom node.
auto try_simplify_predicate(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Filter || node->children().empty()) {
        return {.changed = false, .node = std::move(node)};
    }
    auto& filter = node_cast<FilterNode>(*node);
    Expr pred = filter.take_predicate();
    bool changed = false;
    pred = simplify_expr(std::move(pred), &changed);
    if (auto b = try_get_bool(pred); b.has_value()) {
        const auto filter_id = node->id();
        NodePtr filter_owned = std::move(node);
        NodePtr x = take_unique_child(*filter_owned);
        if (*b) {
            return {.changed = true, .node = std::move(x)};
        }
        auto h = std::make_unique<HeadNode>(filter_id, 0, std::vector<ColumnRef>{});
        h->add_child(std::move(x));
        return {.changed = true, .node = std::move(h)};
    }
    if (!changed) {
        // Put the predicate back unchanged.
        const auto filter_id = node->id();
        NodePtr filter_owned = std::move(node);
        NodePtr x = take_unique_child(*filter_owned);
        auto restored = std::make_unique<FilterNode>(filter_id, std::move(pred));
        restored->add_child(std::move(x));
        return {.changed = false, .node = std::move(restored)};
    }
    const auto filter_id = node->id();
    NodePtr filter_owned = std::move(node);
    NodePtr x = take_unique_child(*filter_owned);
    auto rebuilt = std::make_unique<FilterNode>(filter_id, std::move(pred));
    rebuilt->add_child(std::move(x));
    return {.changed = true, .node = std::move(rebuilt)};
}

// R1: Filter(Order(x)) → Order(Filter(x)), when the predicate keeps the same
// rows whatever their order: not for `cumsum(x) > 2`, `lag(x) < x` or
// `x == first(x)`, which read the rows in the order `Order` gives them.
auto try_filter_past_order(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Filter || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Order ||
        !evaluation_needs(node_cast<FilterNode>(*node).predicate()).order_independent()) {
        return {.changed = false, .node = std::move(node)};
    }
    NodePtr filter = std::move(node);
    NodePtr order = take_unique_child(*filter);
    NodePtr x = take_unique_child(*order);
    filter->add_child(std::move(x));
    filter = rewrite_root(std::move(filter));
    order->add_child(std::move(filter));
    return {.changed = true, .node = std::move(order)};
}

// R2: Project(Order(x)) → Order(Project(x)) when all keys are preserved.
auto try_project_past_order(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Project || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Order) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& proj = node_cast<ProjectNode>(*node);
    const auto& order = node_cast<OrderNode>(*node->children().front());
    if (!keys_preserved_by_project(order.keys(), proj)) {
        return {.changed = false, .node = std::move(node)};
    }
    NodePtr project = std::move(node);
    NodePtr order_n = take_unique_child(*project);
    NodePtr x = take_unique_child(*order_n);
    project->add_child(std::move(x));
    project = rewrite_root(std::move(project));
    order_n->add_child(std::move(project));
    return {.changed = true, .node = std::move(order_n)};
}

// R3: Order(Rename(x)) → Rename(Order(x)) with keys remapped new→old.
auto try_order_past_rename(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Order || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Rename) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& order_n = node_cast<OrderNode>(*node);
    const auto& rename = node_cast<RenameNode>(*node->children().front());
    auto remapped = remap_keys_through_rename(order_n.keys(), rename.renames());
    NodePtr order_owned = std::move(node);
    NodePtr rename_owned = take_unique_child(*order_owned);
    NodePtr x = take_unique_child(*rename_owned);
    NodePtr new_order = std::make_unique<OrderNode>(order_owned->id(), std::move(remapped));
    new_order->add_child(std::move(x));
    new_order = rewrite_root(std::move(new_order));
    rename_owned->add_child(std::move(new_order));
    return {.changed = true, .node = std::move(rename_owned)};
}

// R9: Rename(Rename(x)) → single Rename with composed mappings.
auto try_rename_compose(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Rename || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Rename) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& outer = node_cast<RenameNode>(*node);
    const auto& inner = node_cast<RenameNode>(*node->children().front());
    auto composed = ColumnNameMap::compose(outer.renames(), inner.renames());
    const auto merged_id = node->id();
    NodePtr outer_owned = std::move(node);
    NodePtr inner_owned = take_unique_child(*outer_owned);
    NodePtr x = take_unique_child(*inner_owned);
    if (composed.empty()) {
        return {.changed = true, .node = std::move(x)};
    }
    auto merged = std::make_unique<RenameNode>(merged_id, std::move(composed));
    merged->add_child(std::move(x));
    return {.changed = true, .node = std::move(merged)};
}

// R10: Drop a Rename whose entries are empty or all identity.
auto try_rename_drop_identity(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Rename || node->children().empty()) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& rn = node_cast<RenameNode>(*node);
    const bool all_identity =
        std::all_of(rn.renames().begin(), rn.renames().end(),
                    [](const RenameSpec& rs) { return rs.new_name == rs.old_name; });
    if (!rn.renames().empty() && !all_identity) {
        return {.changed = false, .node = std::move(node)};
    }
    NodePtr rename_owned = std::move(node);
    return {.changed = true, .node = take_unique_child(*rename_owned)};
}

// R11: Filter(Rename(x)) → Rename(Filter'(x)) with predicate column refs remapped.
auto try_filter_past_rename(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Filter || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Rename) {
        return {.changed = false, .node = std::move(node)};
    }
    auto& filter = node_cast<FilterNode>(*node);
    const auto& rename = node_cast<RenameNode>(*node->children().front());
    Expr pred = filter.take_predicate();
    ColumnNameMap(rename.renames()).remap_expr_to_input(pred);
    const auto filter_id = node->id();
    NodePtr filter_owned = std::move(node);
    NodePtr rename_owned = take_unique_child(*filter_owned);
    NodePtr x = take_unique_child(*rename_owned);
    auto new_filter = std::make_unique<FilterNode>(filter_id, std::move(pred));
    new_filter->add_child(std::move(x));
    NodePtr bubbled = rewrite_root(std::move(new_filter));
    rename_owned->add_child(std::move(bubbled));
    return {.changed = true, .node = rewrite_root(std::move(rename_owned))};
}

// R13/R14: Head(Head(x)) / Tail(Tail(x)) → single node with tighter bound.
auto try_limit_collapse(NodePtr node) -> TryResult {
    const auto kind = node->kind();
    if ((kind != NodeKind::Head && kind != NodeKind::Tail) || node->children().empty() ||
        node->children().front()->kind() != kind) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto outer_count = (kind == NodeKind::Head) ? node_cast<HeadNode>(*node).count_literal()
                                                      : node_cast<TailNode>(*node).count_literal();
    const auto& outer_gb = (kind == NodeKind::Head) ? node_cast<HeadNode>(*node).group_by()
                                                    : node_cast<TailNode>(*node).group_by();
    const auto& inner = *node->children().front();
    const auto inner_count = (kind == NodeKind::Head) ? node_cast<HeadNode>(inner).count_literal()
                                                      : node_cast<TailNode>(inner).count_literal();
    const auto& inner_gb = (kind == NodeKind::Head) ? node_cast<HeadNode>(inner).group_by()
                                                    : node_cast<TailNode>(inner).group_by();
    if (!outer_gb.empty() || !inner_gb.empty() || !outer_count.has_value() ||
        !inner_count.has_value()) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto merged_count = std::min(*outer_count, *inner_count);
    const auto merged_id = node->id();
    NodePtr outer_owned = std::move(node);
    NodePtr inner_owned = take_unique_child(*outer_owned);
    NodePtr x = take_unique_child(*inner_owned);
    NodePtr merged;
    if (kind == NodeKind::Head) {
        merged = std::make_unique<HeadNode>(merged_id, merged_count, std::vector<ColumnRef>{});
    } else {
        merged = std::make_unique<TailNode>(merged_id, merged_count, std::vector<ColumnRef>{});
    }
    merged->add_child(std::move(x));
    return {.changed = true, .node = std::move(merged)};
}

// R15: Drop Order keys pinned to constants by an immediate Filter child.
auto try_order_drop_pinned_keys(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Order || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Filter) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& order_n = node_cast<OrderNode>(*node);
    const auto& filter = node_cast<FilterNode>(*node->children().front());
    robin_hood::unordered_set<std::string> pinned;
    collect_equality_pinned_cols(filter.predicate(), pinned);
    if (pinned.empty()) {
        return {.changed = false, .node = std::move(node)};
    }
    std::vector<OrderKey> surviving;
    surviving.reserve(order_n.keys().size());
    for (const auto& k : order_n.keys()) {
        if (!pinned.contains(k.name)) {
            surviving.push_back(k);
        }
    }
    if (surviving.size() == order_n.keys().size()) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto order_id = node->id();
    NodePtr order_owned = std::move(node);
    NodePtr filter_owned = take_unique_child(*order_owned);
    if (surviving.empty()) {
        return {.changed = true, .node = std::move(filter_owned)};
    }
    auto new_order = std::make_unique<OrderNode>(order_id, std::move(surviving));
    new_order->add_child(std::move(filter_owned));
    return {.changed = true, .node = std::move(new_order)};
}

// R22: Project preserves the values and order of its visible columns. Keep
// unqualified names outside that scope above it: they may be scalar bindings
// which a hidden input column would otherwise shadow after the commute.
auto try_filter_past_project(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Filter || node->children().size() != 1 ||
        node->children().front()->kind() != NodeKind::Project) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& filter = node_cast<FilterNode>(*node);
    const auto& project = node_cast<ProjectNode>(*node->children().front());
    if (project.children().size() != 1 || project.children().front() == nullptr ||
        !is_subset_evaluable_expr(filter.predicate())) {
        return {.changed = false, .node = std::move(node)};
    }
    robin_hood::unordered_set<std::string> refs;
    collect_expr_column_refs(filter.predicate(), refs);
    if (!std::ranges::all_of(refs, [&](const std::string& name) {
            return std::ranges::any_of(project.columns(), [&](const ColumnRef& column) {
                return !column.lexical && column.name == name;
            });
        })) {
        return {.changed = false, .node = std::move(node)};
    }
    NodePtr project_owned = take_unique_child(*node);
    node->add_child(take_unique_child(*project_owned));
    project_owned->add_child(rewrite_root(std::move(node)));
    return {.changed = true, .node = std::move(project_owned)};
}

// R12: an independent predicate can pass a row-local Update. A predicate
// reading its outputs may also pass an unguarded column-copy update after
// inverse mapping, provided no copied source is itself overwritten.
auto try_filter_past_update(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Filter || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Update) {
        return {.changed = false, .node = std::move(node)};
    }
    auto& filter = node_cast<FilterNode>(*node);
    const auto& upd = node_cast<UpdateNode>(*node->children().front());
    // An update that collects a `panic` where it computes it is a barrier
    // (`update_collects_panic`): that `panic` must see the same rows in every
    // plan.
    const bool update_eligible =
        !upd.children().empty() && upd.group_by().empty() && upd.tuple_fields().empty() &&
        !update_collects_panic(upd) &&
        // A guard reads rows too: `where lag(x, 1) == 1` sees other rows
        // once the filter has dropped some. Without `by` an aggregate's
        // group is every row, so it is not row-local here either.
        (upd.guard() == nullptr || is_subset_evaluable_expr(*upd.guard())) &&
        std::all_of(upd.fields().begin(), upd.fields().end(),
                    [](const FieldSpec& f) { return is_subset_evaluable_expr(f.expr); });
    if (!update_eligible) {
        return {.changed = false, .node = std::move(node)};
    }
    robin_hood::unordered_set<std::string> pred_cols;
    collect_expr_column_refs(filter.predicate(), pred_cols);
    const bool predicate_independent =
        std::none_of(upd.fields().begin(), upd.fields().end(),
                     [&](const FieldSpec& f) { return pred_cols.contains(f.alias); });
    std::vector<RenameSpec> aliases;
    if (!predicate_independent) {
        if (upd.guard() != nullptr || !is_subset_evaluable_expr(filter.predicate())) {
            return {.changed = false, .node = std::move(node)};
        }
        for (const auto& field : upd.fields()) {
            if (!pred_cols.contains(field.alias)) {
                continue;
            }
            const auto* ref = std::get_if<ColumnRef>(&field.expr.node);
            if (std::ranges::count(upd.fields(), field.alias, &FieldSpec::alias) != 1 ||
                ref == nullptr || ref->lexical ||
                (ref->name != field.alias &&
                 std::ranges::any_of(upd.fields(), [&](const FieldSpec& other) {
                     return other.alias == ref->name;
                 }))) {
                return {.changed = false, .node = std::move(node)};
            }
            aliases.push_back({.new_name = field.alias, .old_name = ref->name});
        }
    }
    Expr pred = filter.take_predicate();
    if (!aliases.empty()) {
        ColumnNameMap(aliases).remap_expr_to_input(pred);
    }
    const auto filter_id = node->id();
    NodePtr filter_owned = std::move(node);
    NodePtr update_owned = take_unique_child(*filter_owned);
    NodePtr x = take_unique_child(*update_owned);
    auto new_filter = std::make_unique<FilterNode>(filter_id, std::move(pred));
    new_filter->add_child(std::move(x));
    NodePtr bubbled = rewrite_root(std::move(new_filter));
    update_owned->add_child(std::move(bubbled));
    return {.changed = true, .node = std::move(update_owned)};
}

/// Whether the grouped update `next` can run as further fields of the update
/// `first` below it. Fields run in order, each reading the ones before it, so
/// this needs only that both see the same groups.
auto joins_grouped_update(const UpdateNode& first, const UpdateNode& next) -> bool {
    const auto same_key = [](const ColumnRef& a, const ColumnRef& b) {
        return a.name == b.name && a.lexical == b.lexical;
    };
    if (next.group_by().empty() ||
        !std::ranges::equal(first.group_by(), next.group_by(), same_key)) {
        return false;
    }
    robin_hood::unordered_set<std::string> written;
    for (const auto* update : {&first, &next}) {
        if (update->guard() != nullptr || !update->tuple_fields().empty() ||
            update->carry_poison() || update->children().size() != 1) {
            return false;
        }
        for (const auto& field : update->fields()) {
            // A `panic` stays with the operator that collects it.
            if (field.carry_poison || contains_panic(field.expr) ||
                !written.insert(field.alias).second ||
                std::ranges::any_of(update->group_by(), [&](const ColumnRef& key) {
                    return key.name == field.alias;
                })) {
                return false;
            }
        }
    }
    return true;
}

/// Move the fields of `from` behind those of `into`.
void append_fields(UpdateNode& into, UpdateNode& from) {
    auto& fields = into.mutable_fields();
    fields.reserve(fields.size() + from.fields().size());
    std::ranges::move(from.mutable_fields(), std::back_inserter(fields));
}

// R23: two updates over the same groups become one, which finds the groups --
// and with `window` lays the rows out by them -- once. Generated queries write
// one update per column.
//   Update(Update(x)) → Update(x)
//   Window(Update(Window(Update(x)))) → Window(Update(x)), same window
auto try_join_grouped_updates(NodePtr node) -> TryResult {
    if (node->kind() == NodeKind::Update) {
        auto& next = node_cast<UpdateNode>(*node);
        if (next.children().size() != 1 || next.children().front()->kind() != NodeKind::Update) {
            return {.changed = false, .node = std::move(node)};
        }
        auto& first = node_cast<UpdateNode>(*next.children().front());
        if (!joins_grouped_update(first, next)) {
            return {.changed = false, .node = std::move(node)};
        }
        append_fields(first, next);
        return {.changed = true, .node = take_unique_child(*node)};
    }
    if (node->kind() != NodeKind::Window || node->children().size() != 1 ||
        node->children().front()->kind() != NodeKind::Update) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& outer = node_cast<WindowNode>(*node);
    auto& next = node_cast<UpdateNode>(*node->mutable_children().front());
    if (next.children().size() != 1 || next.children().front()->kind() != NodeKind::Window) {
        return {.changed = false, .node = std::move(node)};
    }
    auto& inner = node_cast<WindowNode>(*next.mutable_children().front());
    const auto plain = [](const WindowNode& window) {
        return !window.select_only() && !window.carry_poison();
    };
    if (!plain(outer) || !plain(inner) || outer.duration() != inner.duration() ||
        outer.aligned() != inner.aligned() || inner.children().size() != 1 ||
        inner.children().front()->kind() != NodeKind::Update) {
        return {.changed = false, .node = std::move(node)};
    }
    auto& first = node_cast<UpdateNode>(*inner.mutable_children().front());
    if (!joins_grouped_update(first, next)) {
        return {.changed = false, .node = std::move(node)};
    }
    append_fields(first, next);
    NodePtr update = take_unique_child(*node);
    return {.changed = true, .node = take_unique_child(*update)};
}

// R18: Filter(Aggregate(x)) → Aggregate(Filter(x)) when the predicate only
// references group_by columns. Group_by columns pass through the aggregate
// unchanged, so filtering them above is observably the same as below — but
// below the aggregate the input is typically much larger (every row), so the
// filter eliminates work for the aggregate itself. Predicates referencing
// aggregation aliases (HAVING-style) cannot push down and are left in place.
// R21: collapse a redundant Project below a Project. The outer
// node already restricts columns to its own list; the inner Project's column
// list must be a superset (otherwise the outer would reference missing cols),
// so dropping it is always sound and removes a needless schema-shuffle pass.
auto try_project_collapse(NodePtr node) -> TryResult {
    const auto kind = node->kind();
    if (kind != NodeKind::Project || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Project) {
        return {.changed = false, .node = std::move(node)};
    }
    auto& outer_kids = node->mutable_children();
    NodePtr inner = std::move(outer_kids.front());
    outer_kids.clear();
    // What the outer list keeps, or copies, may itself be a copy the inner one
    // made of a column from below it.
    for (auto& column : node_cast<ProjectNode>(*node).mutable_columns()) {
        const auto& below = node_cast<ProjectNode>(*inner).columns();
        const auto& read = column.copy_of.empty() ? column.name : column.copy_of;
        const auto source = std::ranges::find(below, read, &ColumnRef::name);
        if (source != below.end() && !source->copy_of.empty()) {
            column.copy_of = source->copy_of;
        }
    }
    NodePtr grandchild = take_unique_child(*inner);
    node->add_child(std::move(grandchild));
    return {.changed = true, .node = std::move(node)};
}

// R20: Aggregate(gb, aggs, x) → Aggregate(gb, aggs, Project(needed, x)) where
// `needed` = unique columns referenced by `gb` ∪ each agg's input column. Drops
// unused columns before the breaker so the aggregate scans less data. Skipped
// when `x` is already a projecting node, which both avoids redundant work and
// prevents an infinite loop (the inserted Project would re-trigger the rule).
auto try_project_prune_above_aggregate(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Aggregate || node->children().empty()) {
        return {.changed = false, .node = std::move(node)};
    }
    // Peek past any leading Order nodes: once this rule inserts a Project, R2
    // (project-past-order) pushes it *below* the Order, leaving the Aggregate's
    // direct child as Order again. Without looking through it, R20 would not see
    // the Project it just created and would re-fire forever (R20 ↔ R2 loop).
    const Node* descendant = node->children().front().get();
    while (descendant->kind() == NodeKind::Order && !descendant->children().empty()) {
        descendant = descendant->children().front().get();
    }
    const auto child_kind = descendant->kind();
    if (child_kind == NodeKind::Project) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& agg = node_cast<AggregateNode>(*node);
    std::vector<ColumnRef> needed;
    robin_hood::unordered_set<std::string> seen;
    needed.reserve(agg.group_by().size() + agg.aggregations().size());
    for (const auto& g : agg.group_by()) {
        if (seen.insert(g.name).second) {
            needed.push_back(g);
        }
    }
    for (const auto& a : agg.aggregations()) {
        if (a.column.name.empty()) {
            // count(*) / unbound input — can't safely prune since the agg
            // doesn't name a specific column.
            return {.changed = false, .node = std::move(node)};
        }
        if (seen.insert(a.column.name).second) {
            needed.push_back(a.column);
        }
        if (!a.paired.name.empty() && seen.insert(a.paired.name).second) {
            needed.push_back(a.paired);
        }
    }
    if (needed.empty()) {
        return {.changed = false, .node = std::move(node)};
    }
    NodePtr agg_owned = std::move(node);
    NodePtr child = take_unique_child(*agg_owned);
    auto proj = std::make_unique<ProjectNode>(fresh_id(), std::move(needed));
    proj->add_child(std::move(child));
    // Rewrite the freshly inserted Project at root so any pending rules fire
    // before the Aggregate sees it.
    NodePtr proj_canon = rewrite_root(std::move(proj));
    agg_owned->add_child(std::move(proj_canon));
    return {.changed = true, .node = std::move(agg_owned)};
}

// R19: Filter(p1, Filter(p2, x)) → Filter(p1 AND p2, x). Merges adjacent
// filters so downstream rules see one combined predicate (richer column-ref
// set, more chances to fuse/push).
auto try_filter_merge(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Filter || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Filter) {
        return {.changed = false, .node = std::move(node)};
    }
    auto& outer = node_cast<FilterNode>(*node);
    auto& inner = node_cast<FilterNode>(*node->children().front());
    // The outer predicate sees only the rows the inner one kept; merged, it
    // reads every row, which changes it unless it reads its own row alone:
    // `cumsum(x) > 5` after `x > 1` sums only the rows `x > 1` kept.
    if (!evaluation_needs(outer.predicate()).row_local()) {
        return {.changed = false, .node = std::move(node)};
    }
    // The outer predicate sees only the rows the inner one kept; merged, it
    // is evaluated on every row. A `panic` in it is then reached by rows the
    // inner filter drops, which is harmless only where the merged filter
    // decides them by Kleene logic (`ir::predicate_evaluates_poison`): the
    // inner conjunct is false or null there, so the row is dropped whatever
    // the panic. A `panic` the filter would collect eagerly keeps them apart.
    Expr combined{.node = LogicalExpr{.op = LogicalOp::And,
                                      .left = make_expr_ptr(outer.predicate()),
                                      .right = make_expr_ptr(inner.predicate())}};
    if (contains_panic(combined) && !predicate_evaluates_poison(combined)) {
        return {.changed = false, .node = std::move(node)};
    }
    (void)outer.take_predicate();
    (void)inner.take_predicate();
    const auto outer_id = node->id();
    NodePtr outer_owned = std::move(node);
    NodePtr inner_owned = take_unique_child(*outer_owned);
    NodePtr x = take_unique_child(*inner_owned);
    auto merged = std::make_unique<FilterNode>(outer_id, std::move(combined));
    merged->add_child(std::move(x));
    return {.changed = true, .node = std::move(merged)};
}

auto try_filter_past_aggregate(NodePtr node) -> TryResult {
    if (node->kind() != NodeKind::Filter || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Aggregate) {
        return {.changed = false, .node = std::move(node)};
    }
    auto& filter = node_cast<FilterNode>(*node);
    const auto& agg = node_cast<AggregateNode>(*node->children().front());
    // Above the aggregate the predicate reads one row per group; below it,
    // every input row. Only a predicate that reads its own row alone keeps
    // its answer: `cumsum(g) > 2` or `lag(g) > 0` would read the raw rows.
    if (!evaluation_needs(filter.predicate()).row_local()) {
        return {.changed = false, .node = std::move(node)};
    }
    if (agg.children().empty() || agg.group_by().empty()) {
        // No group_by ⇒ exactly one output row; predicate either keeps it or
        // drops it, but that's a HAVING-style filter — not pushable.
        return {.changed = false, .node = std::move(node)};
    }
    robin_hood::unordered_set<std::string> gb_names;
    gb_names.reserve(agg.group_by().size());
    for (const auto& c : agg.group_by()) {
        gb_names.insert(c.name);
    }
    robin_hood::unordered_set<std::string> pred_cols;
    collect_filter_column_refs(filter.predicate(), pred_cols);
    const bool only_group_by =
        std::ranges::all_of(pred_cols, [&](const std::string& c) { return gb_names.contains(c); });
    if (!only_group_by) {
        return {.changed = false, .node = std::move(node)};
    }
    Expr pred = filter.take_predicate();
    const auto filter_id = node->id();
    NodePtr filter_owned = std::move(node);
    NodePtr agg_owned = take_unique_child(*filter_owned);
    NodePtr x = take_unique_child(*agg_owned);
    auto new_filter = std::make_unique<FilterNode>(filter_id, std::move(pred));
    new_filter->add_child(std::move(x));
    NodePtr bubbled = rewrite_root(std::move(new_filter));
    agg_owned->add_child(std::move(bubbled));
    return {.changed = true, .node = std::move(agg_owned)};
}

// Logical filter/project fusion used to live here. It is gone: fusion is an
// execution choice, and the physical planner now makes it — `plan_physical`
// emits one MapStep naming the Filter and the Project (and Update) above it,
// resolving the same fused kernel. Keeping them here would have meant two
// places deciding the same thing, with the IR carrying the answer.
//
// The fused node kinds (`FilterProject`, `FilterUpdateProject`) were deleted
// afterwards, with their compatibility lowering.

// R7/R8: Head(Filter(x)) → FilterHead(x), Tail(Filter(x)) → FilterTail(x)
// when the limit has no group_by.
auto try_fuse_filter_limit(NodePtr node) -> TryResult {
    const auto kind = node->kind();
    if ((kind != NodeKind::Head && kind != NodeKind::Tail) || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Filter) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& group_by = (kind == NodeKind::Head) ? node_cast<HeadNode>(*node).group_by()
                                                    : node_cast<TailNode>(*node).group_by();
    if (!group_by.empty()) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto count = (kind == NodeKind::Head) ? node_cast<HeadNode>(*node).count_literal()
                                                : node_cast<TailNode>(*node).count_literal();
    if (!count.has_value()) {
        return {.changed = false, .node = std::move(node)};
    }
    // A fused filter stops once it has `count` rows, so a `panic` in its
    // predicate does not reach the rows after them: right, since those rows'
    // fate does not change the result, where the fused operator decides the
    // rows before them with the predicate's poison
    // (`ir::predicate_evaluates_poison`). A `panic` collected eagerly keeps
    // them apart.
    if (const auto& predicate = node_cast<FilterNode>(*node->children().front()).predicate();
        contains_panic(predicate) && !predicate_evaluates_poison(predicate)) {
        return {.changed = false, .node = std::move(node)};
    }
    // Nor can it stop early on a predicate that reads other rows
    // (`cumsum(x) > 2`): those run over every row, then the limit.
    if (!evaluation_needs(node_cast<FilterNode>(*node->children().front()).predicate())
             .row_local()) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto fused_id = node->id();
    NodePtr limit_owned = std::move(node);
    NodePtr filter_owned = take_unique_child(*limit_owned);
    auto& filter = node_cast<FilterNode>(*filter_owned);
    if (filter.children().empty()) {
        limit_owned->add_child(std::move(filter_owned));
        return {.changed = false, .node = std::move(limit_owned)};
    }
    NodePtr x = take_unique_child(filter);
    Expr pred = filter.take_predicate();
    NodePtr fused;
    if (kind == NodeKind::Head) {
        fused = std::make_unique<FilterHeadNode>(fused_id, std::move(pred), *count);
    } else {
        fused = std::make_unique<FilterTailNode>(fused_id, std::move(pred), *count);
    }
    fused->add_child(std::move(x));
    return {.changed = true, .node = std::move(fused)};
}

// R16: Head(Order(x)) → TopK(..., First), Tail(Order(x)) → TopK(..., Last).
// Fusing into a single IR node lets the runtime use a partial heap-select
// (O(n log k)) instead of the default full-sort-then-truncate, and lets
// codegen emit the fast path as a single op call.
auto try_fuse_topk(NodePtr node) -> TryResult {
    const auto kind = node->kind();
    if ((kind != NodeKind::Head && kind != NodeKind::Tail) || node->children().empty() ||
        node->children().front()->kind() != NodeKind::Order) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto count = (kind == NodeKind::Head) ? node_cast<HeadNode>(*node).count_literal()
                                                : node_cast<TailNode>(*node).count_literal();
    if (!count.has_value()) {
        return {.changed = false, .node = std::move(node)};
    }
    std::vector<ColumnRef> group_by = (kind == NodeKind::Head)
                                          ? node_cast<HeadNode>(*node).group_by()
                                          : node_cast<TailNode>(*node).group_by();
    const auto keep_mode =
        (kind == NodeKind::Head) ? TopKNode::KeepMode::First : TopKNode::KeepMode::Last;
    const auto fused_id = node->id();
    NodePtr limit_owned = std::move(node);
    NodePtr order_owned = take_unique_child(*limit_owned);
    auto& order_n = node_cast<OrderNode>(*order_owned);
    if (order_n.children().empty()) {
        limit_owned->add_child(std::move(order_owned));
        return {.changed = false, .node = std::move(limit_owned)};
    }
    std::vector<OrderKey> keys = order_n.keys();
    NodePtr x = take_unique_child(order_n);
    auto fused = std::make_unique<TopKNode>(fused_id, std::move(keys), *count, std::move(group_by),
                                            keep_mode);
    fused->add_child(std::move(x));
    return {.changed = true, .node = std::move(fused)};
}

// R4: Head/Tail past Project or Rename.
auto try_limit_past_metadata(NodePtr node) -> TryResult {
    const auto kind = node->kind();
    if ((kind != NodeKind::Head && kind != NodeKind::Tail) || node->children().empty()) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto child_kind = node->children().front()->kind();
    if (child_kind != NodeKind::Project && child_kind != NodeKind::Rename) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto& group_by = (kind == NodeKind::Head) ? node_cast<HeadNode>(*node).group_by()
                                                    : node_cast<TailNode>(*node).group_by();
    bool safe = false;
    std::vector<ColumnRef> remapped_group_by = group_by;
    if (child_kind == NodeKind::Project) {
        const auto& proj = node_cast<ProjectNode>(*node->children().front());
        safe = group_by.empty() || group_by_preserved_by_project(group_by, proj);
    } else {
        const auto& ren = node_cast<RenameNode>(*node->children().front());
        remapped_group_by = remap_group_by_through_rename(group_by, ren.renames());
        safe = true;
    }
    if (!safe) {
        return {.changed = false, .node = std::move(node)};
    }
    const auto count = (kind == NodeKind::Head) ? node_cast<HeadNode>(*node).count_expr()
                                                : node_cast<TailNode>(*node).count_expr();
    const auto limit_id = node->id();
    NodePtr limit = std::move(node);
    NodePtr wrapper = take_unique_child(*limit);
    NodePtr x = take_unique_child(*wrapper);
    NodePtr new_limit;
    if (kind == NodeKind::Head) {
        new_limit = std::make_unique<HeadNode>(limit_id, count, std::move(remapped_group_by));
    } else {
        new_limit = std::make_unique<TailNode>(limit_id, count, std::move(remapped_group_by));
    }
    new_limit->add_child(std::move(x));
    new_limit = rewrite_root(std::move(new_limit));
    wrapper->add_child(std::move(new_limit));
    return {.changed = true, .node = std::move(wrapper)};
}

using RuleFn = TryResult (*)(NodePtr);

// Ordered list of rules. The driver tries each in turn; on any fire, it
// restarts from the top, so earlier rules are re-tried against shapes exposed
// by later ones. Rule names mirror the Rx labels in canonicalize.hpp.
// Shrink the size when removing a rule: a missing initializer is a null RuleFn,
// and the driver calls it (942 tests segfaulted the one time that happened).
constexpr std::array<std::pair<std::string_view, RuleFn>, 19> kRules{{
    {"R19:filter-merge", try_filter_merge},
    {"R17:simplify-predicate", try_simplify_predicate},
    {"R1:filter-past-order", try_filter_past_order},
    {"R2:project-past-order", try_project_past_order},
    {"R3:order-past-rename", try_order_past_rename},
    {"R9:rename-compose", try_rename_compose},
    {"R10:rename-drop-identity", try_rename_drop_identity},
    {"R11:filter-past-rename", try_filter_past_rename},
    {"R22:filter-past-project", try_filter_past_project},
    {"R13-14:limit-collapse", try_limit_collapse},
    {"R15:order-drop-pinned-keys", try_order_drop_pinned_keys},
    {"R12:filter-past-update", try_filter_past_update},
    {"R23:join-grouped-updates", try_join_grouped_updates},
    {"R18:filter-past-aggregate", try_filter_past_aggregate},
    {"R20:project-prune-above-aggregate", try_project_prune_above_aggregate},
    {"R21:project-collapse", try_project_collapse},
    {"R7-8:fuse-filter-limit", try_fuse_filter_limit},
    {"R16:fuse-topk", try_fuse_topk},
    {"R4:limit-past-metadata", try_limit_past_metadata},
}};

// Apply the rewrite rules at this node's root, looping until a fixpoint is
// reached. Children are assumed already canonicalized. Returns the new root
// (may differ from `node` if a rewrite fired).
auto rewrite_root(NodePtr node) -> NodePtr {
    bool changed = true;
    // Safety valve: rules should reach a fixpoint at a single node in a handful
    // of fires (the longest legitimate chain is well under a dozen). If two
    // rules ever oscillate, bail rather than hang — canonicalization is an
    // optimization, so returning a less-canonical (but correct) tree is safe.
    int iters = 0;
    constexpr int kMaxRewrites = 256;
    while (changed) {
        changed = false;
        if (!node) {
            return node;
        }
        for (const auto& [name, fn] : kRules) {
            (void)name;
            auto result = fn(std::move(node));
            node = std::move(result.node);
            if (result.changed) {
                changed = true;
                if (++iters >= kMaxRewrites) {
                    return node;
                }
                break;
            }
        }
    }
    return node;
}

auto canon(NodePtr node) -> NodePtr {
    if (!node) {
        return node;
    }
    // Post-order: canonicalize children first, then rewrite at root.
    for (auto& child : node->mutable_children()) {
        child = canon(std::move(child));
    }
    // ProgramNode's main is stored separately; descend into it too.
    if (node->kind() == NodeKind::Program) {
        auto& prog = node_cast<ProgramNode>(*node);
        if (prog.mutable_main_node()) {
            prog.mutable_main_node() = canon(std::move(prog.mutable_main_node()));
        }
        for (auto& pre : prog.mutable_preamble()) {
            pre = canon(std::move(pre));
        }
    }
    return rewrite_root(std::move(node));
}

}  // namespace

auto canonicalize(NodePtr root) -> NodePtr {
    if (!plan_rewrites_enabled()) {
        return root;
    }
    if (root) {
        std::uint64_t max_id = 0;
        collect_max_id(*root, max_id);
        next_id_counter() = max_id + 1;
    }
    return canon(std::move(root));
}

auto CanonicalizePass::run(NodePtr root, const OptimizationContext& /*context*/,
                           OptimizationStats& /*stats*/) const -> NodePtr {
    return canonicalize(std::move(root));
}

}  // namespace ibex::ir
