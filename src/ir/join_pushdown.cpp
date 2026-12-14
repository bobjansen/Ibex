// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/column_name_map.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/join_pushdown.hpp>
#include <ibex/ir/mapped_join_keys.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/optimizer.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::ir {

namespace {

// Fresh NodeIds for the Filter nodes this pass synthesizes. Seeded at
// push_filters_into_joins() entry to (max id in tree + 1) so new ids never
// collide with existing ones; same convention as canonicalize.cpp.
auto next_id_counter() -> std::uint64_t& {
    thread_local std::uint64_t next_id = 0;
    return next_id;
}

auto fresh_id() -> NodeId {
    return NodeId{next_id_counter()++};
}

// Node kind is checked immediately before every downcast below.

void collect_max_id(Node& n, std::uint64_t& m) {
    m = std::max(m, n.id().value);
    for (const auto& c : n.mutable_children()) {
        if (c) {
            collect_max_id(*c, m);
        }
    }
    if (n.kind() == NodeKind::Program) {
        auto& prog = node_cast<ProgramNode>(n);
        for (const auto& p : prog.mutable_preamble()) {
            if (p) {
                collect_max_id(*p, m);
            }
        }
        if (prog.mutable_main_node()) {
            collect_max_id(*prog.mutable_main_node(), m);
        }
    }
}

/// Flatten the top-level AND spine of `expr` into individual conjuncts.
void collect_conjuncts(const Expr& expr, std::vector<const Expr*>& out) {
    if (const auto* logical = std::get_if<LogicalExpr>(&expr.node);
        logical != nullptr && logical->op == LogicalOp::And && logical->left != nullptr &&
        logical->right != nullptr) {
        collect_conjuncts(*logical->left, out);
        collect_conjuncts(*logical->right, out);
        return;
    }
    out.push_back(&expr);
}

/// Fold conjuncts back into one left-associated AND chain.
auto and_combine(std::vector<Expr> parts) -> Expr {
    Expr acc = std::move(parts.front());
    for (std::size_t i = 1; i < parts.size(); ++i) {
        acc = Expr{.node = LogicalExpr{.op = LogicalOp::And,
                                       .left = make_expr_ptr(std::move(acc)),
                                       .right = make_expr_ptr(std::move(parts[i]))}};
    }
    return acc;
}

/// Flatten the top-level OR spine of `expr` into its disjuncts.
void collect_disjuncts(const Expr& expr, std::vector<const Expr*>& out) {
    if (const auto* logical = std::get_if<LogicalExpr>(&expr.node);
        logical != nullptr && logical->op == LogicalOp::Or && logical->left != nullptr &&
        logical->right != nullptr) {
        collect_disjuncts(*logical->left, out);
        collect_disjuncts(*logical->right, out);
        return;
    }
    out.push_back(&expr);
}

/// Fold disjuncts back into one left-associated OR chain.
auto or_combine(std::vector<Expr> parts) -> Expr {
    Expr acc = std::move(parts.front());
    for (std::size_t i = 1; i < parts.size(); ++i) {
        acc = Expr{.node = LogicalExpr{.op = LogicalOp::Or,
                                       .left = make_expr_ptr(std::move(acc)),
                                       .right = make_expr_ptr(std::move(parts[i]))}};
    }
    return acc;
}

auto expr_equal(const Expr& a, const Expr& b) -> bool;

auto expr_ptr_equal(const ExprPtr& a, const ExprPtr& b) -> bool {
    if (a == nullptr || b == nullptr) {
        return a == nullptr && b == nullptr;
    }
    return expr_equal(*a, *b);
}

/// Structural equality, for the idempotence check in `already_filtered_on`.
/// A rank is never row-local, so it never reaches a pushed filter; it compares
/// unequal, which only ever costs a redundant filter, never a missing one.
auto expr_equal(const Expr& a, const Expr& b) -> bool {
    if (a.node.index() != b.node.index()) {
        return false;
    }
    return std::visit(
        [&b](const auto& lhs) -> bool {
            using T = std::decay_t<decltype(lhs)>;
            const auto& rhs = std::get<T>(b.node);
            if constexpr (std::is_same_v<T, ColumnRef>) {
                return lhs.name == rhs.name && lhs.source == rhs.source &&
                       lhs.lexical == rhs.lexical && lhs.side == rhs.side;
            } else if constexpr (std::is_same_v<T, Literal>) {
                return lhs.value == rhs.value;
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr> ||
                                 std::is_same_v<T, LogicalExpr>) {
                return lhs.op == rhs.op && expr_ptr_equal(lhs.left, rhs.left) &&
                       expr_ptr_equal(lhs.right, rhs.right);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                if (lhs.callee != rhs.callee || lhs.args.size() != rhs.args.size() ||
                    lhs.named_args.size() != rhs.named_args.size()) {
                    return false;
                }
                for (std::size_t i = 0; i < lhs.args.size(); ++i) {
                    if (!expr_ptr_equal(lhs.args[i], rhs.args[i])) {
                        return false;
                    }
                }
                for (std::size_t i = 0; i < lhs.named_args.size(); ++i) {
                    if (lhs.named_args[i].name != rhs.named_args[i].name ||
                        !expr_ptr_equal(lhs.named_args[i].value, rhs.named_args[i].value)) {
                        return false;
                    }
                }
                return true;
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                return lhs.negated == rhs.negated && expr_ptr_equal(lhs.operand, rhs.operand);
            } else {
                return false;  // RankExpr
            }
        },
        a.node);
}

/// Whether some Filter in `node`'s subtree already has `predicate` as one of
/// its conjuncts. The pass runs more than once over one plan (lowering, then
/// each REPL driver), and an implied predicate derived again on the next run
/// must not be pushed a second time. Skipping a push is always sound.
auto already_filtered_on(const Node& node, const Expr& predicate) -> bool {
    if (node.kind() == NodeKind::Filter) {
        std::vector<const Expr*> conjuncts;
        collect_conjuncts(node_cast<FilterNode>(node).predicate(), conjuncts);
        if (std::ranges::any_of(conjuncts, [&](const Expr* conjunct) {
                return expr_equal(*conjunct, predicate);
            })) {
            return true;
        }
    }
    return std::ranges::any_of(node.children(), [&](const NodePtr& child) {
        return child != nullptr && already_filtered_on(*child, predicate);
    });
}

/// Where one conjunct may be evaluated. `Above` is always sound.
enum class Destination : std::uint8_t { Above, Left, Right, BothSides };

auto classify(const Expr& conjunct, const SchemaInfo& left, const SchemaInfo& right,
              const std::vector<JoinKey>& keys) -> Destination {
    // A conjunct whose value depends on rows other than its own (rolling, lag,
    // rank, aggregates, ...) means something different below the join.
    if (!is_subset_evaluable_expr(conjunct)) {
        return Destination::Above;
    }
    // Below the join, a `panic` is evaluated on rows the join drops: right
    // only where the filter keeps such a row as a poisoned row, which the
    // join then drops (`ir::predicate_evaluates_poison`, and a side whose
    // rows the join carries; see `rewrite_filter_over_join`). A key-only
    // conjunct would go to both sides; it stays above.
    if (contains_panic(conjunct) && !predicate_evaluates_poison(conjunct)) {
        return Destination::Above;
    }
    robin_hood::unordered_set<std::string> refs;
    collect_expr_column_refs(conjunct, refs);
    // No refs: literal-only, or one this pass gains nothing by moving.
    if (refs.empty()) {
        return Destination::Above;
    }

    const auto folded_key = [&](const std::string& name) -> const JoinKey* {
        const auto found = std::ranges::find_if(keys, [&](const JoinKey& key) {
            return key.folds_output() && key.output_name() == name;
        });
        return found == keys.end() ? nullptr : &*found;
    };

    // Above the join a name shared by both sides resolves to the LEFT column,
    // so refs found in the left schema always license a left push.
    if (left.is_known() && std::ranges::all_of(refs, [&](const std::string& name) {
            return left.find(name) != nullptr;
        })) {
        // All refs are join keys present on both sides: keys are equal on
        // every surviving row, so the conjunct may pre-filter BOTH inputs.
        if (right.is_known() && std::ranges::all_of(refs, [&](const std::string& name) {
                const auto* key = folded_key(name);
                return key != nullptr && right.find(key->right) != nullptr;
            })) {
            return Destination::BothSides;
        }
        return Destination::Left;
    }

    // A right push must prove no ref silently reads a left column instead:
    // every ref the left side also produces must be a join key (equal on both
    // sides), and "left does not produce it" is only provable on a closed
    // Known left schema.
    if (right.is_known() && left.is_known() && !left.is_open() &&
        std::ranges::all_of(refs, [&](const std::string& name) {
            return right.find(name) != nullptr &&
                   (left.find(name) == nullptr || folded_key(name) != nullptr);
        })) {
        return Destination::Right;
    }

    return Destination::Above;
}

auto remap_folded_key_refs_to_right(Expr expr, const std::vector<JoinKey>& keys) -> Expr {
    std::vector<RenameSpec> aliases;
    for (const auto& key : keys) {
        if (key.folds_output() && key.output_name() != key.right) {
            aliases.push_back(
                RenameSpec{.new_name = std::string(key.output_name()), .old_name = key.right});
        }
    }
    ColumnNameMap(aliases).remap_expr_to_input(expr);
    return expr;
}

/// What a disjunction that must stay above the join implies about one input.
///
/// If every disjunct has conjuncts that `classify` confines to `side`, the
/// disjunction implies the OR of those confined parts: on any row where the
/// original is true some disjunct is true, so all of its conjuncts are -- under
/// three-valued logic too, since a true AND needs every operand true. That
/// implied predicate filters `side` before the join without losing a row, and
/// the original stays above to do the rest. PDS-H q19's qualification OR names
/// both tables in every branch; its part-only parts keep 4,754 of 2M parts and
/// its quantity ranges union to 1-30, where nothing used to move at all.
///
/// nullopt when some disjunct has nothing confined to `side` (then nothing is
/// implied about it) or `expr` is not a disjunction.
auto implied_side_predicate(const Expr& expr, Destination side, const SchemaInfo& left,
                            const SchemaInfo& right, const std::vector<JoinKey>& keys)
    -> std::optional<Expr> {
    std::vector<const Expr*> disjuncts;
    collect_disjuncts(expr, disjuncts);
    if (disjuncts.size() < 2) {
        return std::nullopt;
    }
    std::vector<Expr> branches;
    branches.reserve(disjuncts.size());
    for (const Expr* disjunct : disjuncts) {
        std::vector<const Expr*> conjuncts;
        collect_conjuncts(*disjunct, conjuncts);
        std::vector<Expr> confined;
        for (const Expr* conjunct : conjuncts) {
            const Destination dest = classify(*conjunct, left, right, keys);
            if (dest == side) {
                confined.push_back(*conjunct);
            } else if (dest == Destination::BothSides) {
                confined.push_back(side == Destination::Right
                                       ? remap_folded_key_refs_to_right(*conjunct, keys)
                                       : *conjunct);
            }
        }
        if (confined.empty()) {
            return std::nullopt;
        }
        branches.push_back(and_combine(std::move(confined)));
    }
    return or_combine(std::move(branches));
}

/// Rewrite one `Filter(pred, Join(a, b))` root. Children are assumed already
/// processed. Returns the (possibly unchanged) root.
auto rewrite_filter_over_join(NodePtr node, const SourceSchemas& sources) -> NodePtr {
    const auto& filter = node_cast<FilterNode>(*node);
    const auto& join = node_cast<JoinNode>(*node->mutable_children().front());
    const JoinKind kind = join.kind();
    // Filtering candidates before match selection can select a different
    // right row instead of discarding the already-selected result. Filtering
    // before a cardinality assertion can hide duplicate matches as well.
    if (join.take() != MatchSelection::All || join.expect().asserts_anything()) {
        return node;
    }
    if (kind != JoinKind::Inner && kind != JoinKind::Left && kind != JoinKind::Right &&
        kind != JoinKind::Semi && kind != JoinKind::Anti) {
        return node;  // Outer/Cross/Asof: see the header's safety table.
    }
    if (join.children().size() != 2 || join.children()[0] == nullptr ||
        join.children()[1] == nullptr) {
        return node;
    }

    const SchemaInfo left_schema = infer_schema(*join.children()[0], sources);
    const SchemaInfo right_schema = infer_schema(*join.children()[1], sources);
    if (!left_schema.is_known() && !right_schema.is_known()) {
        return node;  // nothing is provable about either side
    }

    std::vector<const Expr*> conjuncts;
    collect_conjuncts(filter.predicate(), conjuncts);

    std::vector<Expr> left_parts;
    std::vector<Expr> right_parts;
    std::vector<Expr> kept_parts;
    for (const Expr* conjunct : conjuncts) {
        Destination dest = classify(*conjunct, left_schema, right_schema, join.keys());
        // Join-kind gating: only the non-null-supplying side may pre-filter.
        // Semi/Anti join the same way here: the left side is exactly the
        // "preserved" side (its rows survive or don't; the right side never
        // appears in the output, only in the existence test), so a
        // left-only conjunct commutes with the join for the same reason it
        // does for Left -- dropping a row before or after the existence
        // test changes nothing about which surviving rows are kept, because
        // the test doesn't read the filtered columns. A right-destined or
        // BothSides conjunct is left above rather than risked: pushing it
        // into the right side would change the candidate set the existence
        // test runs against, which is sound too (equivalent to adding it as
        // a join condition) but is a different argument this pass does not
        // make yet.
        // A pushed `panic` keeps its undecided rows as row poison, which the
        // join carries only without a suffix clause (`mark_poison_carrying`).
        if (contains_panic(*conjunct) &&
            (dest == Destination::BothSides || join.suffix().present)) {
            dest = Destination::Above;
        }
        if ((kind == JoinKind::Left || kind == JoinKind::Semi || kind == JoinKind::Anti) &&
            dest != Destination::Left) {
            dest = dest == Destination::BothSides ? Destination::Left : Destination::Above;
        } else if (kind == JoinKind::Right && dest != Destination::Right) {
            // A key conjunct must stay above too: an unmatched right row's
            // output key column is left-owned and null-extended.
            dest = Destination::Above;
        }
        switch (dest) {
            case Destination::Left:
                left_parts.push_back(*conjunct);
                break;
            case Destination::Right:
                right_parts.push_back(*conjunct);
                break;
            case Destination::BothSides:
                left_parts.push_back(*conjunct);
                right_parts.push_back(remap_folded_key_refs_to_right(*conjunct, join.keys()));
                break;
            case Destination::Above:
                kept_parts.push_back(*conjunct);
                // A disjunction that must stay above may still imply a filter
                // on an input -- on the preserved side(s) only, by the same
                // join-kind rule as above.
                for (const Destination side : {Destination::Left, Destination::Right}) {
                    const bool allowed = side == Destination::Left
                                             ? (kind == JoinKind::Inner || kind == JoinKind::Left)
                                             : (kind == JoinKind::Inner || kind == JoinKind::Right);
                    if (!allowed) {
                        continue;
                    }
                    auto implied = implied_side_predicate(*conjunct, side, left_schema,
                                                          right_schema, join.keys());
                    const auto& receiver = *join.children()[side == Destination::Left ? 0 : 1];
                    if (!implied.has_value() || already_filtered_on(receiver, *implied)) {
                        continue;
                    }
                    (side == Destination::Left ? left_parts : right_parts)
                        .push_back(std::move(*implied));
                }
                break;
        }
    }
    if (left_parts.empty() && right_parts.empty()) {
        return node;
    }

    NodePtr join_owned = std::move(node->mutable_children().front());
    node->mutable_children().clear();
    NodePtr left_child = std::move(join_owned->mutable_children()[0]);
    NodePtr right_child = std::move(join_owned->mutable_children()[1]);
    join_owned->mutable_children().clear();

    const auto wrap = [&sources](NodePtr child, std::vector<Expr> parts) -> NodePtr {
        if (parts.empty()) {
            return child;
        }
        // A projection chain over a join: the filter goes below it, onto the
        // join. Filter and Project commute -- the parts read only columns the
        // projection keeps (that is how `classify` placed them), so those
        // columns exist below it too. A frontend that prunes after every join
        // (the Polars adapter's `[select ...]`) otherwise stopped each pushed
        // conjunct one join early: PDS-H q07's shipdate range never reached
        // lineitem, so its join emitted 4.8M rows instead of 1.5M.
        NodePtr* slot = &child;
        while ((*slot)->kind() == NodeKind::Project && (*slot)->children().size() == 1 &&
               (*slot)->children().front() != nullptr) {
            NodePtr* below = &(*slot)->mutable_children().front();
            if ((*below)->kind() != NodeKind::Project && (*below)->kind() != NodeKind::Join) {
                break;
            }
            slot = below;
        }
        if ((*slot)->kind() == NodeKind::Project) {
            slot = &child;  // the chain does not end at a join: stay on top
        }
        const bool target_is_join = (*slot)->kind() == NodeKind::Join;
        auto pushed = std::make_unique<FilterNode>(fresh_id(), and_combine(std::move(parts)));
        pushed->add_child(std::move(*slot));
        if (target_is_join) {
            // The receiving side is itself a join: push through it too. Each
            // conjunct only ever moves downward, so this terminates.
            *slot = rewrite_filter_over_join(std::move(pushed), sources);
        } else {
            *slot = std::move(pushed);
        }
        return child;
    };
    join_owned->add_child(wrap(std::move(left_child), std::move(left_parts)));
    join_owned->add_child(wrap(std::move(right_child), std::move(right_parts)));

    if (kept_parts.empty()) {
        return join_owned;
    }
    auto kept = std::make_unique<FilterNode>(fresh_id(), and_combine(std::move(kept_parts)));
    kept->add_child(std::move(join_owned));
    return kept;
}

auto walk(NodePtr node, const SourceSchemas& sources) -> NodePtr {
    if (!node) {
        return node;
    }
    for (auto& child : node->mutable_children()) {
        child = walk(std::move(child), sources);
    }
    if (node->kind() == NodeKind::Program) {
        auto& prog = node_cast<ProgramNode>(*node);
        if (prog.mutable_main_node()) {
            prog.mutable_main_node() = walk(std::move(prog.mutable_main_node()), sources);
        }
        for (auto& pre : prog.mutable_preamble()) {
            pre = walk(std::move(pre), sources);
        }
    }
    if (node->kind() == NodeKind::Filter && node->children().size() == 1 &&
        node->children().front() != nullptr && node->children().front()->kind() == NodeKind::Join) {
        return rewrite_filter_over_join(std::move(node), sources);
    }
    return node;
}

/// Push a `Semi`/`Anti` join below the `Inner` join it sits on, when the join's
/// keys all live in one side of that inner join:
///
///   (X ⋈ Y) ⋉ Z on k   with k ⊆ X   →   (X ⋉ Z on k) ⋈ Y
///
/// A semi join only tests whether the key exists in Z and adds no columns,
/// and it depends only on X's key values, which an inner join leaves untouched —
/// so filtering X first yields the identical pair set. The win is that the inner
/// join then materialises far fewer rows: PDS-H q18 joins all 6M line items and
/// keeps 57 orders, versus filtering to 57 orders and joining a few hundred.
///
/// Semi only. An anti join would be pushed just as soundly, but the win rests
/// on the pushed filter being selective, and an anti join -- which removes
/// matches -- usually removes almost nothing. PDS-H q16's anti join drops four
/// complaint suppliers; pushed below `part join partsupp` it ran on all 6.4M
/// partsupp rows instead of the 948k that join keeps, and cost partsupp its
/// key-filtered scan: +56% once the plan was canonicalized (which is what
/// exposed the shape). With no cardinality here, the kind is the signal.
auto rewrite_semi_over_join(NodePtr node, const SourceSchemas& sources) -> NodePtr {
    auto& outer = node_cast<JoinNode>(*node);
    // Same-named keys: the push moves the semi join onto X or Y, and the key
    // names it carries have to mean the same column there. Mapped keys that
    // could be folded already were, by `normalize_mapped_join_keys`; one still
    // here could not be (see `rewrite_filter_over_join` for the list of why).
    if (outer.kind() != JoinKind::Semi || outer.predicate().has_value() || outer.keys().empty() ||
        !join_keys_are_folded(outer.keys())) {
        return node;
    }
    // A Project between the semi join and the inner join only drops columns,
    // and the semi reads nothing but its keys, which that Project must keep for
    // the semi to name them: (Project(X ⋈ Y)) ⋉ Z is Project((X ⋈ Y) ⋉ Z).
    // Peel it, push, and put it back on top -- only when the semi actually
    // moved, so one that stays put keeps its plan. The Polars adapter selects
    // the visible columns after every join, which hid Q21's orders semi join.
    if (outer.children().size() == 2 && outer.children()[0] != nullptr &&
        outer.children()[0]->kind() == NodeKind::Project &&
        outer.children()[0]->children().size() == 1 &&
        outer.children()[0]->children().front() != nullptr) {
        const Node* const semi = node.get();
        NodePtr project = std::move(outer.mutable_children()[0]);
        outer.mutable_children()[0] = std::move(project->mutable_children().front());
        project->mutable_children().clear();
        NodePtr result = rewrite_semi_over_join(std::move(node), sources);
        if (result.get() == semi) {
            auto& unchanged = node_cast<JoinNode>(*result);
            project->add_child(std::move(unchanged.mutable_children()[0]));
            unchanged.mutable_children()[0] = std::move(project);
            return result;
        }
        project->add_child(std::move(result));
        return project;
    }
    if (outer.children().size() != 2 || outer.children()[0] == nullptr ||
        outer.children()[1] == nullptr || outer.children()[0]->kind() != NodeKind::Join) {
        return node;
    }
    auto& inner = node_cast<JoinNode>(*outer.mutable_children()[0]);
    // Only an equi Inner join is safe to push through: Left/Right/Outer decide
    // which left rows survive, which the semi/anti filter would then race.
    // Membership must be tested after choosing the match, too: pushing it
    // into the right input can replace a rejected first/last match or hide
    // duplicate matches that a cardinality assertion must reject.
    if (inner.kind() != JoinKind::Inner || inner.predicate().has_value() ||
        inner.take() != MatchSelection::All || inner.expect().asserts_anything() ||
        inner.children().size() != 2 || inner.children()[0] == nullptr ||
        inner.children()[1] == nullptr) {
        return node;
    }

    const SchemaInfo left = infer_schema(*inner.children()[0], sources);
    const SchemaInfo right = infer_schema(*inner.children()[1], sources);
    const auto keys = join_key_output_names(outer.keys());
    const auto in_schema = [](const SchemaInfo& s, const std::string& name) {
        return s.is_known() && s.find(name) != nullptr;
    };
    const auto is_inner_key = [&](const std::string& name) {
        return std::ranges::any_of(inner.keys(), [&](const JoinKey& key) {
            return key.folds_output() && key.output_name() == name;
        });
    };
    // A left push is licensed when every key is in the (Known) left schema — a
    // shared name resolves to the left above the join. A right push additionally
    // needs a closed Known left proving each key is absent from the left or is an
    // inner-join key (equal on both sides). Mirrors `classify` for filters.
    const bool push_left = left.is_known() && std::ranges::all_of(keys, [&](const std::string& n) {
                               return in_schema(left, n);
                           });
    const bool push_right =
        !push_left && right.is_known() && left.is_known() && !left.is_open() &&
        std::ranges::all_of(keys, [&](const std::string& n) {
            return in_schema(right, n) && (left.find(n) == nullptr || is_inner_key(n));
        });
    if (!push_left && !push_right) {
        return node;
    }

    NodePtr inner_owned = std::move(outer.mutable_children()[0]);
    NodePtr z = std::move(outer.mutable_children()[1]);
    outer.mutable_children().clear();
    auto& inner_ref = node_cast<JoinNode>(*inner_owned);
    NodePtr x = std::move(inner_ref.mutable_children()[0]);
    NodePtr y = std::move(inner_ref.mutable_children()[1]);
    inner_ref.mutable_children().clear();

    // `node` (the semi/anti join) is reattached over the chosen side and Z, then
    // pushed again in case that side is itself a join it can descend into.
    NodePtr& target = push_left ? x : y;
    if (push_right) {
        std::vector<JoinKey> remapped = outer.keys();
        for (auto& outer_key : remapped) {
            const auto found = std::ranges::find_if(inner.keys(), [&](const JoinKey& inner_key) {
                return inner_key.folds_output() && inner_key.output_name() == outer_key.left;
            });
            if (found != inner.keys().end()) {
                outer_key.left = found->right;
            }
        }
        outer.set_keys(std::move(remapped));
    }
    node->add_child(std::move(target));
    node->add_child(std::move(z));
    NodePtr pushed = rewrite_semi_over_join(std::move(node), sources);

    inner_owned->add_child(push_left ? std::move(pushed) : std::move(x));
    inner_owned->add_child(push_left ? std::move(y) : std::move(pushed));
    return inner_owned;
}

auto semi_walk(NodePtr node, const SourceSchemas& sources) -> NodePtr {
    if (!node) {
        return node;
    }
    for (auto& child : node->mutable_children()) {
        child = semi_walk(std::move(child), sources);
    }
    if (node->kind() == NodeKind::Program) {
        auto& prog = node_cast<ProgramNode>(*node);
        if (prog.mutable_main_node()) {
            prog.mutable_main_node() = semi_walk(std::move(prog.mutable_main_node()), sources);
        }
        for (auto& pre : prog.mutable_preamble()) {
            pre = semi_walk(std::move(pre), sources);
        }
    }
    if (node->kind() == NodeKind::Join) {
        return rewrite_semi_over_join(std::move(node), sources);
    }
    return node;
}

}  // namespace

auto push_filters_into_joins(NodePtr root, const SourceSchemas& sources) -> NodePtr {
    // Normalize mapped join keys here rather than at each caller. This pass
    // runs before every other join pass at all six call sites, so landing the
    // normalizer on its way in means no caller can forget it — and a caller
    // forgetting it would be a silent, benchmark-only deoptimization, which is
    // the exact failure this normalizer exists to remove.
    root = normalize_mapped_join_keys(std::move(root), sources);
    if (root) {
        std::uint64_t max_id = 0;
        collect_max_id(*root, max_id);
        next_id_counter() = max_id + 1;
    }
    // The key normalization above stays: it moves no filter.
    if (!plan_rewrites_enabled()) {
        return root;
    }
    return walk(std::move(root), sources);
}

auto push_semi_joins_down(NodePtr root, const SourceSchemas& sources) -> NodePtr {
    if (!plan_rewrites_enabled()) {
        return root;
    }
    return semi_walk(std::move(root), sources);
}

}  // namespace ibex::ir
