// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/ir/canonicalize.hpp>
#include <ibex/ir/join_pushdown.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_compare.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

using namespace ibex;

namespace {

auto col(std::string name) -> ir::Expr {
    return ir::Expr{.node = ir::ColumnRef{.name = std::move(name)}};
}

auto lit(std::int64_t v) -> ir::Expr {
    return ir::Expr{.node = ir::Literal{.value = v}};
}

auto eq(ir::Expr left, ir::Expr right) -> ir::Expr {
    return ir::Expr{.node = ir::CompareExpr{.op = ir::CompareOp::Eq,
                                            .left = ir::make_expr_ptr(std::move(left)),
                                            .right = ir::make_expr_ptr(std::move(right))}};
}

auto and_expr(ir::Expr left, ir::Expr right) -> ir::Expr {
    return ir::Expr{.node = ir::LogicalExpr{.op = ir::LogicalOp::And,
                                            .left = ir::make_expr_ptr(std::move(left)),
                                            .right = ir::make_expr_ptr(std::move(right))}};
}

auto or_expr(ir::Expr left, ir::Expr right) -> ir::Expr {
    return ir::Expr{.node = ir::LogicalExpr{.op = ir::LogicalOp::Or,
                                            .left = ir::make_expr_ptr(std::move(left)),
                                            .right = ir::make_expr_ptr(std::move(right))}};
}

auto make_scan(ir::NodeId id, std::string name) -> ir::NodePtr {
    return std::make_unique<ir::ScanNode>(id, std::move(name));
}

// `a` and `b` both carry `shared`, which is a collision the planner will not
// resolve on its own. These tests are about where a filter lands, not about
// output names, so every join here carries the clause that reproduces the old
// automatic naming -- without it inference returns Unknown and nothing pushes.
auto make_join(ir::NodeId id, ir::JoinKind kind, std::vector<ir::JoinKey> keys, ir::NodePtr left,
               ir::NodePtr right) -> ir::NodePtr {
    auto join = std::make_unique<ir::JoinNode>(
        id, kind, std::move(keys), std::nullopt,
        ir::JoinSuffixPolicy{.present = true, .left = "", .right = "_right"});
    join->add_child(std::move(left));
    join->add_child(std::move(right));
    return join;
}

auto make_filter(ir::NodeId id, ir::Expr pred, ir::NodePtr child) -> ir::NodePtr {
    auto filter = std::make_unique<ir::FilterNode>(id, std::move(pred));
    filter->add_child(std::move(child));
    return filter;
}

/// Schemas: `a` has {k, ax, shared}; `b` has {k, bx, shared}. `k` is the join
/// key; `shared` is a NON-key column both sides produce.
auto test_sources() -> ir::SourceSchemas {
    ir::SourceSchemas sources;
    sources.insert_or_assign(
        "a", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64},
                                    {.name = "ax", .type = ir::ColumnType::Int64},
                                    {.name = "shared", .type = ir::ColumnType::Int64}}));
    sources.insert_or_assign(
        "b", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64},
                                    {.name = "bx", .type = ir::ColumnType::Int64},
                                    {.name = "shared", .type = ir::ColumnType::Int64}}));
    // `c` is the semi/anti-join filter source: it carries whichever key is tested.
    sources.insert_or_assign(
        "c", ir::SchemaInfo::known({{.name = "ax", .type = ir::ColumnType::Int64},
                                    {.name = "bx", .type = ir::ColumnType::Int64}}));
    return sources;
}

/// Join(semi_kind, [semi_key], Join(inner_kind, [k], a, b), c).
auto semi_over_join_tree(ir::JoinKind semi_kind, std::string semi_key,
                         ir::JoinKind inner_kind = ir::JoinKind::Inner) -> ir::NodePtr {
    auto inner = make_join({2}, inner_kind, {"k"}, make_scan({3}, "a"), make_scan({4}, "b"));
    auto semi = std::make_unique<ir::JoinNode>(ir::NodeId{1}, semi_kind,
                                               std::vector<ir::JoinKey>{std::move(semi_key)});
    semi->add_child(std::move(inner));
    semi->add_child(make_scan({5}, "c"));
    return semi;
}

auto filter_join_tree(ir::JoinKind kind, ir::Expr pred) -> ir::NodePtr {
    return make_filter({1}, std::move(pred),
                       make_join({2}, kind, {"k"}, make_scan({3}, "a"), make_scan({4}, "b")));
}

/// How many top-level conjuncts the Filter directly at `node` has (0 when
/// `node` is not a Filter).
auto conjunct_count(const ir::Node& node) -> std::size_t {
    if (node.kind() != ir::NodeKind::Filter) {
        return 0;
    }
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    const auto& pred = static_cast<const ir::FilterNode&>(node).predicate();
    std::size_t count = 0;
    std::vector<const ir::Expr*> stack{&pred};
    while (!stack.empty()) {
        const ir::Expr* expr = stack.back();
        stack.pop_back();
        if (const auto* logical = std::get_if<ir::LogicalExpr>(&expr->node);
            logical != nullptr && logical->op == ir::LogicalOp::And) {
            stack.push_back(logical->left.get());
            stack.push_back(logical->right.get());
        } else {
            ++count;
        }
    }
    return count;
}

/// The top-level operator of the predicate of the Filter at `node`.
auto filter_op(const ir::Node& node) -> std::optional<ir::LogicalOp> {
    REQUIRE(node.kind() == ir::NodeKind::Filter);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    const auto& pred = static_cast<const ir::FilterNode&>(node).predicate();
    const auto* logical = std::get_if<ir::LogicalExpr>(&pred.node);
    return logical == nullptr ? std::nullopt : std::optional{logical->op};
}

/// The scan under `side`, unwrapping at most one Filter.
auto scan_name(const ir::Node& side) -> std::string {
    const ir::Node* node = &side;
    if (node->kind() == ir::NodeKind::Filter) {
        node = node->children().front().get();
    }
    REQUIRE(node->kind() == ir::NodeKind::Scan);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    return static_cast<const ir::ScanNode&>(*node).source_name();
}

}  // namespace

TEST_CASE("join pushdown: pure-left conjunct moves below an inner join", "[ir][join_pushdown]") {
    auto out = ir::push_filters_into_joins(
        filter_join_tree(ir::JoinKind::Inner, eq(col("ax"), lit(1))), test_sources());
    // The Filter above the join is gone; the left child is now a Filter(Scan a).
    REQUIRE(out->kind() == ir::NodeKind::Join);
    REQUIRE(out->children()[0]->kind() == ir::NodeKind::Filter);
    REQUIRE(scan_name(*out->children()[0]) == "a");
    REQUIRE(out->children()[1]->kind() == ir::NodeKind::Scan);
}

TEST_CASE("join pushdown: pure-right conjunct moves below an inner join", "[ir][join_pushdown]") {
    auto out = ir::push_filters_into_joins(
        filter_join_tree(ir::JoinKind::Inner, eq(col("bx"), lit(1))), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Join);
    REQUIRE(out->children()[0]->kind() == ir::NodeKind::Scan);
    REQUIRE(out->children()[1]->kind() == ir::NodeKind::Filter);
    REQUIRE(scan_name(*out->children()[1]) == "b");
}

TEST_CASE("join pushdown: conjuncts split, mixed conjunct stays above", "[ir][join_pushdown]") {
    // ax==1 AND bx==2 AND ax==bx: left, right, and mixed.
    auto pred =
        and_expr(and_expr(eq(col("ax"), lit(1)), eq(col("bx"), lit(2))), eq(col("ax"), col("bx")));
    auto out = ir::push_filters_into_joins(filter_join_tree(ir::JoinKind::Inner, std::move(pred)),
                                           test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Filter);  // the mixed conjunct
    const auto& join = *out->children().front();
    REQUIRE(join.kind() == ir::NodeKind::Join);
    REQUIRE(join.children()[0]->kind() == ir::NodeKind::Filter);
    REQUIRE(join.children()[1]->kind() == ir::NodeKind::Filter);
}

TEST_CASE("join pushdown: join-key conjunct pre-filters both sides of an inner join",
          "[ir][join_pushdown]") {
    auto out = ir::push_filters_into_joins(
        filter_join_tree(ir::JoinKind::Inner, eq(col("k"), lit(5))), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Join);
    REQUIRE(out->children()[0]->kind() == ir::NodeKind::Filter);
    REQUIRE(out->children()[1]->kind() == ir::NodeKind::Filter);
}

TEST_CASE("join pushdown: unknown column stays above and does not crash", "[ir][join_pushdown]") {
    auto out = ir::push_filters_into_joins(
        filter_join_tree(ir::JoinKind::Inner, eq(col("mystery"), lit(1))), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Filter);
    REQUIRE(out->children().front()->kind() == ir::NodeKind::Join);
    REQUIRE(out->children().front()->children()[0]->kind() == ir::NodeKind::Scan);
    REQUIRE(out->children().front()->children()[1]->kind() == ir::NodeKind::Scan);
}

TEST_CASE("join pushdown: shared non-key column pushes LEFT only", "[ir][join_pushdown]") {
    // `shared` exists on both sides; above the join the name resolves to the
    // LEFT column, so the conjunct must go left and never right.
    auto out = ir::push_filters_into_joins(
        filter_join_tree(ir::JoinKind::Inner, eq(col("shared"), lit(1))), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Join);
    REQUIRE(out->children()[0]->kind() == ir::NodeKind::Filter);
    REQUIRE(out->children()[1]->kind() == ir::NodeKind::Scan);
}

TEST_CASE("join pushdown: non-row-local conjunct stays above", "[ir][join_pushdown]") {
    // lag(ax) reads a neighbouring row; below the join it means something else.
    std::vector<ir::ExprPtr> args;
    args.push_back(ir::make_expr_ptr(col("ax")));
    auto lag =
        ir::Expr{.node = ir::CallExpr{.callee = "lag", .args = std::move(args), .named_args = {}}};
    auto out = ir::push_filters_into_joins(
        filter_join_tree(ir::JoinKind::Inner, eq(std::move(lag), lit(1))), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Filter);
    REQUIRE(out->children().front()->children()[0]->kind() == ir::NodeKind::Scan);
    REQUIRE(out->children().front()->children()[1]->kind() == ir::NodeKind::Scan);
}

TEST_CASE("join pushdown: unknown side schema keeps its conjuncts above", "[ir][join_pushdown]") {
    ir::SourceSchemas sources = test_sources();
    sources.erase("b");  // right side Unknown
    // bx is not provably right-side (right Unknown), so it must stay above.
    auto out = ir::push_filters_into_joins(
        filter_join_tree(ir::JoinKind::Inner, eq(col("bx"), lit(1))), sources);
    REQUIRE(out->kind() == ir::NodeKind::Filter);
    // ...but a conjunct proven LEFT still moves.
    auto out2 = ir::push_filters_into_joins(
        filter_join_tree(ir::JoinKind::Inner, eq(col("ax"), lit(1))), sources);
    REQUIRE(out2->kind() == ir::NodeKind::Join);
    REQUIRE(out2->children()[0]->kind() == ir::NodeKind::Filter);
}

TEST_CASE("join pushdown: left join pushes left conjuncts, never right ones",
          "[ir][join_pushdown]") {
    auto pred = and_expr(eq(col("ax"), lit(1)), eq(col("bx"), lit(2)));
    auto out = ir::push_filters_into_joins(filter_join_tree(ir::JoinKind::Left, std::move(pred)),
                                           test_sources());
    // bx==2 must stay above (pushing it would null-extend instead of filter).
    REQUIRE(out->kind() == ir::NodeKind::Filter);
    const auto& join = *out->children().front();
    REQUIRE(join.children()[0]->kind() == ir::NodeKind::Filter);
    REQUIRE(join.children()[1]->kind() == ir::NodeKind::Scan);
}

TEST_CASE("join pushdown: left join degrades a key conjunct to a left-only push",
          "[ir][join_pushdown]") {
    auto out = ir::push_filters_into_joins(
        filter_join_tree(ir::JoinKind::Left, eq(col("k"), lit(5))), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Join);
    REQUIRE(out->children()[0]->kind() == ir::NodeKind::Filter);
    REQUIRE(out->children()[1]->kind() == ir::NodeKind::Scan);
}

TEST_CASE("join pushdown: right join pushes right-only conjuncts, keys stay above",
          "[ir][join_pushdown]") {
    auto pred =
        and_expr(and_expr(eq(col("ax"), lit(1)), eq(col("bx"), lit(2))), eq(col("k"), lit(5)));
    auto out = ir::push_filters_into_joins(filter_join_tree(ir::JoinKind::Right, std::move(pred)),
                                           test_sources());
    // ax==1 (left side is null-supplying) and k==5 (output key column is
    // left-owned, null-extended for unmatched right rows) both stay above.
    REQUIRE(out->kind() == ir::NodeKind::Filter);
    const auto& join = *out->children().front();
    REQUIRE(join.children()[0]->kind() == ir::NodeKind::Scan);
    REQUIRE(join.children()[1]->kind() == ir::NodeKind::Filter);
}

TEST_CASE("join pushdown: outer, asof, and cross joins are never rewritten",
          "[ir][join_pushdown]") {
    for (const auto kind : {ir::JoinKind::Outer, ir::JoinKind::Asof, ir::JoinKind::Cross}) {
        auto out = ir::push_filters_into_joins(filter_join_tree(kind, eq(col("ax"), lit(1))),
                                               test_sources());
        REQUIRE(out->kind() == ir::NodeKind::Filter);
        REQUIRE(out->children().front()->children()[0]->kind() == ir::NodeKind::Scan);
        REQUIRE(out->children().front()->children()[1]->kind() == ir::NodeKind::Scan);
    }
}

TEST_CASE("join pushdown: semi/anti push a left-only conjunct below, same as left",
          "[ir][join_pushdown]") {
    // The left side of a Semi/Anti join is exactly its "preserved" side (a row
    // survives or doesn't; the right side never appears in the output, only in
    // the existence test), so a conjunct that only reads left columns commutes
    // with the join the same way it does for a Left join: q04's `o_orderdate`
    // range, applied above `orders semi join lineitem`, must land on `orders`
    // rather than filtering the semi join's ~full output afterward.
    for (const auto kind : {ir::JoinKind::Semi, ir::JoinKind::Anti}) {
        auto out = ir::push_filters_into_joins(filter_join_tree(kind, eq(col("ax"), lit(1))),
                                               test_sources());
        REQUIRE(out->kind() == ir::NodeKind::Join);
        REQUIRE(out->children()[0]->kind() == ir::NodeKind::Filter);
        REQUIRE(scan_name(*out->children()[0]) == "a");
        REQUIRE(out->children()[1]->kind() == ir::NodeKind::Scan);
    }
}

TEST_CASE("join pushdown: semi/anti keep a right-only conjunct above", "[ir][join_pushdown]") {
    for (const auto kind : {ir::JoinKind::Semi, ir::JoinKind::Anti}) {
        auto out = ir::push_filters_into_joins(filter_join_tree(kind, eq(col("bx"), lit(1))),
                                               test_sources());
        REQUIRE(out->kind() == ir::NodeKind::Filter);
        REQUIRE(out->children().front()->children()[0]->kind() == ir::NodeKind::Scan);
        REQUIRE(out->children().front()->children()[1]->kind() == ir::NodeKind::Scan);
    }
}

TEST_CASE("join pushdown: filter over nested joins pushes through both levels",
          "[ir][join_pushdown]") {
    ir::SourceSchemas sources = test_sources();
    sources.insert_or_assign(
        "c", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64},
                                    {.name = "cx", .type = ir::ColumnType::Int64}}));
    // Filter(ax==1, Join(Join(a, b), c)): ax belongs to the inner join's left.
    auto inner =
        make_join({2}, ir::JoinKind::Inner, {"k"}, make_scan({3}, "a"), make_scan({4}, "b"));
    auto outer = make_join({5}, ir::JoinKind::Inner, {"k"}, std::move(inner), make_scan({6}, "c"));
    auto tree = make_filter({1}, eq(col("ax"), lit(1)), std::move(outer));
    auto out = ir::push_filters_into_joins(std::move(tree), sources);
    REQUIRE(out->kind() == ir::NodeKind::Join);
    const auto& inner_join = *out->children()[0];
    REQUIRE(inner_join.kind() == ir::NodeKind::Join);
    REQUIRE(inner_join.children()[0]->kind() == ir::NodeKind::Filter);
    REQUIRE(scan_name(*inner_join.children()[0]) == "a");
}

TEST_CASE("join pushdown: a filter crosses projections to reach a nested join",
          "[ir][join_pushdown]") {
    // Filter(ax==1, Join(Project(Project(Join(a, b))), c)) -- the shape a
    // frontend that prunes after every join builds (the Polars adapter's
    // `[select ...]`). The conjunct must reach `a`, not stop above the
    // projections one join early.
    ir::SourceSchemas sources = test_sources();
    sources.insert_or_assign(
        "c", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64},
                                    {.name = "cx", .type = ir::ColumnType::Int64}}));
    const auto project = [](ir::NodeId id, ir::NodePtr child) {
        auto node = std::make_unique<ir::ProjectNode>(
            id, std::vector<ir::ColumnRef>{ir::ColumnRef{.name = "k"}, ir::ColumnRef{.name = "ax"},
                                           ir::ColumnRef{.name = "bx"}});
        node->add_child(std::move(child));
        return node;
    };
    auto inner =
        make_join({2}, ir::JoinKind::Inner, {"k"}, make_scan({3}, "a"), make_scan({4}, "b"));
    auto pruned = project({8}, project({7}, std::move(inner)));
    auto outer = make_join({5}, ir::JoinKind::Inner, {"k"}, std::move(pruned), make_scan({6}, "c"));
    auto out = ir::push_filters_into_joins(
        make_filter({1}, eq(col("ax"), lit(1)), std::move(outer)), sources);
    REQUIRE(out->kind() == ir::NodeKind::Join);
    const ir::Node* side = out->children()[0].get();
    REQUIRE(side->kind() == ir::NodeKind::Project);
    side = side->children()[0].get();
    REQUIRE(side->kind() == ir::NodeKind::Project);
    const auto& inner_join = *side->children()[0];
    REQUIRE(inner_join.kind() == ir::NodeKind::Join);
    REQUIRE(inner_join.children()[0]->kind() == ir::NodeKind::Filter);
    CHECK(scan_name(*inner_join.children()[0]) == "a");
    CHECK(inner_join.children()[1]->kind() == ir::NodeKind::Scan);
}

TEST_CASE("join pushdown: schema flows through a Project side", "[ir][join_pushdown]") {
    // Left side is Project{k, ax}(Scan a) — its schema is Known even without a
    // source schema; refs to the projected-away `shared` cannot push left.
    std::vector<ir::ColumnRef> cols;
    cols.push_back(ir::ColumnRef{.name = "k"});
    cols.push_back(ir::ColumnRef{.name = "ax"});
    auto project = std::make_unique<ir::ProjectNode>(ir::NodeId{7}, std::move(cols));
    project->add_child(make_scan({3}, "a"));
    auto tree = make_filter(
        {1}, eq(col("shared"), lit(1)),
        make_join({2}, ir::JoinKind::Inner, {"k"}, std::move(project), make_scan({4}, "b")));
    auto out = ir::push_filters_into_joins(std::move(tree), test_sources());
    // `shared` is absent from the (closed) projected left schema and present on
    // the right, and it is not a key — so it pushes RIGHT.
    REQUIRE(out->kind() == ir::NodeKind::Join);
    REQUIRE(out->children()[0]->kind() == ir::NodeKind::Project);
    REQUIRE(out->children()[1]->kind() == ir::NodeKind::Filter);
}

TEST_CASE("join pushdown: left predicate crosses a mapped-key join", "[ir][join_pushdown]") {
    // Q2 joins p_partkey = ps_partkey, then filters p_size.  The key mapping
    // must not prevent a predicate that only reads the unchanged left side
    // from moving below that join.
    ir::SourceSchemas sources;
    sources.insert_or_assign(
        "part", ir::SchemaInfo::known({{.name = "p_partkey", .type = ir::ColumnType::Int64},
                                       {.name = "p_size", .type = ir::ColumnType::Int64}}));
    sources.insert_or_assign(
        "partsupp",
        ir::SchemaInfo::known({{.name = "ps_partkey", .type = ir::ColumnType::Int64},
                               {.name = "ps_supplycost", .type = ir::ColumnType::Int64}}));

    auto out = ir::push_filters_into_joins(
        make_filter({1}, eq(col("p_size"), lit(15)),
                    make_join({2}, ir::JoinKind::Inner, {{"p_partkey", "ps_partkey"}},
                              make_scan({3}, "part"), make_scan({4}, "partsupp"))),
        sources);

    REQUIRE(out->kind() == ir::NodeKind::Join);
    REQUIRE(out->children()[0]->kind() == ir::NodeKind::Filter);
    REQUIRE(scan_name(*out->children()[0]) == "part");
    REQUIRE(out->children()[1]->kind() == ir::NodeKind::Scan);
}

TEST_CASE("semi pushdown: key in the left side descends there", "[ir][join_pushdown][semi]") {
    // (a JOIN b on k) SEMI c on ax  ->  (a SEMI c on ax) JOIN b on k.
    auto out =
        ir::push_semi_joins_down(semi_over_join_tree(ir::JoinKind::Semi, "ax"), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Join);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    REQUIRE(static_cast<const ir::JoinNode&>(*out).kind() == ir::JoinKind::Inner);
    const auto& left = *out->children()[0];
    REQUIRE(left.kind() == ir::NodeKind::Join);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    REQUIRE(static_cast<const ir::JoinNode&>(left).kind() == ir::JoinKind::Semi);
    REQUIRE(scan_name(*left.children()[0]) == "a");
    REQUIRE(scan_name(*left.children()[1]) == "c");
    REQUIRE(scan_name(*out->children()[1]) == "b");  // b untouched on the right
}

TEST_CASE("semi pushdown: key in the right side descends there", "[ir][join_pushdown][semi]") {
    // (a JOIN b on k) SEMI c on bx  ->  a JOIN (b SEMI c on bx) on k.
    auto out =
        ir::push_semi_joins_down(semi_over_join_tree(ir::JoinKind::Semi, "bx"), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Join);
    REQUIRE(scan_name(*out->children()[0]) == "a");  // a untouched on the left
    const auto& right = *out->children()[1];
    REQUIRE(right.kind() == ir::NodeKind::Join);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    REQUIRE(static_cast<const ir::JoinNode&>(right).kind() == ir::JoinKind::Semi);
    REQUIRE(scan_name(*right.children()[0]) == "b");
    REQUIRE(scan_name(*right.children()[1]) == "c");
}

TEST_CASE("semi pushdown: a projection between the semi and the join is looked through",
          "[ir][join_pushdown][semi]") {
    // (Project(a JOIN b on k)) SEMI c on ax  ->  Project((a SEMI c on ax) JOIN b on k).
    // The Polars adapter selects the visible columns after every join.
    auto inner =
        make_join({2}, ir::JoinKind::Inner, {"k"}, make_scan({3}, "a"), make_scan({4}, "b"));
    std::vector<ir::ColumnRef> cols{{.name = "ax"}, {.name = "k"}};
    auto project = std::make_unique<ir::ProjectNode>(ir::NodeId{7}, std::move(cols));
    project->add_child(std::move(inner));
    auto semi = std::make_unique<ir::JoinNode>(ir::NodeId{1}, ir::JoinKind::Semi,
                                               std::vector<ir::JoinKey>{std::string{"ax"}});
    semi->add_child(std::move(project));
    semi->add_child(make_scan({5}, "c"));

    auto out = ir::push_semi_joins_down(std::move(semi), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Project);
    const auto& join = *out->children().front();
    REQUIRE(join.kind() == ir::NodeKind::Join);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    REQUIRE(static_cast<const ir::JoinNode&>(join).kind() == ir::JoinKind::Inner);
    const auto& left = *join.children()[0];
    REQUIRE(left.kind() == ir::NodeKind::Join);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    REQUIRE(static_cast<const ir::JoinNode&>(left).kind() == ir::JoinKind::Semi);
    REQUIRE(scan_name(*left.children()[0]) == "a");
    REQUIRE(scan_name(*left.children()[1]) == "c");

    // A semi that cannot move keeps its plan, projection and all.
    auto plain = make_scan({3}, "a");
    std::vector<ir::ColumnRef> kept{{.name = "ax"}};
    auto over_scan = std::make_unique<ir::ProjectNode>(ir::NodeId{7}, std::move(kept));
    over_scan->add_child(std::move(plain));
    auto stays = std::make_unique<ir::JoinNode>(ir::NodeId{1}, ir::JoinKind::Semi,
                                                std::vector<ir::JoinKey>{std::string{"ax"}});
    stays->add_child(std::move(over_scan));
    stays->add_child(make_scan({5}, "c"));
    auto same = ir::push_semi_joins_down(std::move(stays), test_sources());
    REQUIRE(same->kind() == ir::NodeKind::Join);
    REQUIRE(same->children()[0]->kind() == ir::NodeKind::Project);
}

TEST_CASE("an anti join stays above the inner join", "[ir][join_pushdown][semi]") {
    // A semi join keeps only matches, and is pushed below an inner join
    // because it tends to be selective (q18 keeps 57 orders of millions). An
    // anti join removes matches, and usually removes almost nothing: pushing
    // q16's four-supplier exclusion below `part join partsupp` ran it on all
    // 6.4M partsupp rows instead of the 948k the join keeps, and lost
    // partsupp's key-filtered scan (+56%). So it is left where it was written.
    auto out =
        ir::push_semi_joins_down(semi_over_join_tree(ir::JoinKind::Anti, "ax"), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Join);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    REQUIRE(static_cast<const ir::JoinNode&>(*out).kind() == ir::JoinKind::Anti);
    const auto& left = *out->children()[0];
    REQUIRE(left.kind() == ir::NodeKind::Join);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    CHECK(static_cast<const ir::JoinNode&>(left).kind() == ir::JoinKind::Inner);
}

TEST_CASE("semi pushdown: key on both sides pushes left", "[ir][join_pushdown][semi]") {
    // The inner-join key k is in both a and b; a left push is the choice.
    auto out =
        ir::push_semi_joins_down(semi_over_join_tree(ir::JoinKind::Semi, "k"), test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Join);
    const auto& left = *out->children()[0];
    REQUIRE(left.kind() == ir::NodeKind::Join);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    REQUIRE(static_cast<const ir::JoinNode&>(left).kind() == ir::JoinKind::Semi);
    REQUIRE(scan_name(*left.children()[0]) == "a");
}

TEST_CASE("semi pushdown: does not descend a left join", "[ir][join_pushdown][semi]") {
    // A Left inner join changes which left rows survive; the semi filter must
    // stay above it.
    auto out = ir::push_semi_joins_down(
        semi_over_join_tree(ir::JoinKind::Semi, "ax", ir::JoinKind::Left), test_sources());
    // Unchanged: still Semi at the root.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    REQUIRE(static_cast<const ir::JoinNode&>(*out).kind() == ir::JoinKind::Semi);
    REQUIRE(out->children()[0]->kind() == ir::NodeKind::Join);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    REQUIRE(static_cast<const ir::JoinNode&>(*out->children()[0]).kind() == ir::JoinKind::Left);
}

// (ax==1 AND bx==2) OR (ax==3 AND bx==4) names both sides in every branch, so
// it stays above -- but it implies (ax==1 OR ax==3) on `a` and (bx==2 OR bx==4)
// on `b`, which may filter each input first (PDS-H q19's qualification OR).
TEST_CASE("join pushdown: a disjunction across sides implies a filter on each side",
          "[ir][join_pushdown][implied]") {
    auto pred = or_expr(and_expr(eq(col("ax"), lit(1)), eq(col("bx"), lit(2))),
                        and_expr(eq(col("ax"), lit(3)), eq(col("bx"), lit(4))));
    auto out = ir::push_filters_into_joins(filter_join_tree(ir::JoinKind::Inner, std::move(pred)),
                                           test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Filter);  // the original stays above
    CHECK(filter_op(*out) == ir::LogicalOp::Or);
    const auto& join = *out->children().front();
    REQUIRE(join.kind() == ir::NodeKind::Join);
    REQUIRE(join.children()[0]->kind() == ir::NodeKind::Filter);
    REQUIRE(join.children()[1]->kind() == ir::NodeKind::Filter);
    CHECK(scan_name(*join.children()[0]) == "a");
    CHECK(scan_name(*join.children()[1]) == "b");
    CHECK(filter_op(*join.children()[0]) == ir::LogicalOp::Or);
    CHECK(filter_op(*join.children()[1]) == ir::LogicalOp::Or);
}

// A branch with nothing about `a` means the disjunction says nothing about `a`.
TEST_CASE("join pushdown: no filter is implied for a side some branch does not constrain",
          "[ir][join_pushdown][implied]") {
    auto pred =
        or_expr(and_expr(eq(col("ax"), lit(1)), eq(col("bx"), lit(2))), eq(col("bx"), lit(5)));
    auto out = ir::push_filters_into_joins(filter_join_tree(ir::JoinKind::Inner, std::move(pred)),
                                           test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Filter);
    const auto& join = *out->children().front();
    CHECK(join.children()[0]->kind() == ir::NodeKind::Scan);
    REQUIRE(join.children()[1]->kind() == ir::NodeKind::Filter);
    CHECK(filter_op(*join.children()[1]) == ir::LogicalOp::Or);
}

// The null-supplying side of an outer join is never pre-filtered, implied or
// not: for a left join only `a` receives the implied filter.
TEST_CASE("join pushdown: a left join takes an implied filter on its left side only",
          "[ir][join_pushdown][implied]") {
    auto pred = or_expr(and_expr(eq(col("ax"), lit(1)), eq(col("bx"), lit(2))),
                        and_expr(eq(col("ax"), lit(3)), eq(col("bx"), lit(4))));
    auto out = ir::push_filters_into_joins(filter_join_tree(ir::JoinKind::Left, std::move(pred)),
                                           test_sources());
    REQUIRE(out->kind() == ir::NodeKind::Filter);
    const auto& join = *out->children().front();
    CHECK(join.children()[0]->kind() == ir::NodeKind::Filter);
    CHECK(join.children()[1]->kind() == ir::NodeKind::Scan);
}

// The pass runs more than once over one plan; a second run derives the same
// implied filters and must not push them again.
TEST_CASE("join pushdown: implied filters are pushed once across repeated runs",
          "[ir][join_pushdown][implied]") {
    auto pred = or_expr(and_expr(eq(col("ax"), lit(1)), eq(col("bx"), lit(2))),
                        and_expr(eq(col("ax"), lit(3)), eq(col("bx"), lit(4))));
    auto once = ir::push_filters_into_joins(filter_join_tree(ir::JoinKind::Inner, std::move(pred)),
                                            test_sources());
    auto twice = ir::push_filters_into_joins(std::move(once), test_sources());
    REQUIRE(twice->kind() == ir::NodeKind::Filter);
    CHECK(conjunct_count(*twice) == 1);
    const auto& join = *twice->children().front();
    REQUIRE(join.kind() == ir::NodeKind::Join);
    CHECK(conjunct_count(*join.children()[0]) == 1);
    CHECK(conjunct_count(*join.children()[1]) == 1);
    CHECK(scan_name(*join.children()[0]) == "a");
    CHECK(scan_name(*join.children()[1]) == "b");
}

TEST_CASE("join pushdown: projected aliases expose disjunctions without changing join semantics",
          "[ir][join_pushdown][projection_filter]") {
    const auto wrapped = [](ir::JoinKind kind) -> ir::NodePtr {
        auto join = make_join({1}, kind, {{"k", "k"}}, make_scan({2}, "a"), make_scan({3}, "b"));
        std::vector<ir::FieldSpec> fields;
        fields.push_back({.alias = "view_ax", .expr = col("ax")});
        fields.push_back({.alias = "view_bx", .expr = col("bx")});
        fields.push_back({.alias = "view_payload", .expr = col("shared")});
        auto update = std::make_unique<ir::UpdateNode>(ir::NodeId{4}, std::move(fields));
        update->add_child(std::move(join));
        auto project = std::make_unique<ir::ProjectNode>(
            ir::NodeId{5}, std::vector<ir::ColumnRef>{
                               {.name = "view_ax"}, {.name = "view_bx"}, {.name = "view_payload"}});
        project->add_child(std::move(update));
        auto pred = or_expr(and_expr(eq(col("view_ax"), lit(1)), eq(col("view_bx"), lit(2))),
                            and_expr(eq(col("view_ax"), lit(3)), eq(col("view_bx"), lit(4))));
        return make_filter({6}, std::move(pred), std::move(project));
    };
    runtime::Table left;
    left.add_column("k", Column<std::int64_t>{1, 2, 3, 4});
    left.add_column("ax", Column<std::int64_t>{1, 3, 5, 1});
    left.columns.back().validity =
        ibex::runtime::Nullness::fresh(runtime::ValidityBitmap{true, true, true, false});
    left.add_column("shared", Column<std::int64_t>{11, 22, 33, 44});
    left.columns.back().validity =
        ibex::runtime::Nullness::fresh(runtime::ValidityBitmap{true, false, true, true});
    runtime::Table right;
    right.add_column("k", Column<std::int64_t>{1, 2, 3, 5});
    right.add_column("bx", Column<std::int64_t>{2, 4, 6, 2});
    right.add_column("shared", Column<std::int64_t>{0, 0, 0, 0});
    runtime::TableRegistry tables;
    tables.insert_or_assign("a", left);
    tables.insert_or_assign("b", right);
    for (const auto kind :
         {ir::JoinKind::Inner, ir::JoinKind::Left, ir::JoinKind::Right, ir::JoinKind::Outer}) {
        auto original = wrapped(kind);
        auto expected = runtime::interpret(*original, tables);
        REQUIRE(expected.has_value());
        auto optimized =
            ir::push_filters_into_joins(ir::canonicalize(wrapped(kind)), test_sources());
        const auto* current = optimized.get();
        while (current->kind() != ir::NodeKind::Join) {
            REQUIRE(current->children().size() == 1);
            current = current->children().front().get();
        }
        const auto left_kind = current->children()[0]->kind();
        const auto right_kind = current->children()[1]->kind();
        if (kind == ir::JoinKind::Inner) {
            CHECK(left_kind == ir::NodeKind::Filter);
            CHECK(right_kind == ir::NodeKind::Filter);
        } else if (kind == ir::JoinKind::Left) {
            CHECK(left_kind == ir::NodeKind::Filter);
            CHECK(right_kind == ir::NodeKind::Scan);
        } else if (kind == ir::JoinKind::Right) {
            CHECK(left_kind == ir::NodeKind::Scan);
            CHECK(right_kind == ir::NodeKind::Filter);
        } else {
            CHECK(left_kind == ir::NodeKind::Scan);
            CHECK(right_kind == ir::NodeKind::Scan);
        }
        auto actual = runtime::interpret(*optimized, tables);
        REQUIRE(actual.has_value());
        // Pushdown can remove rows which required an outer-join null mask.
        // An absent mask and an all-valid mask have identical logical values.
        // Keep partial masks, including the retained null payload, intact.
        for (auto* table : {&*expected, &*actual}) {
            for (auto& column : table->columns) {
                if (column.validity.has_value()) {
                    bool all_valid = true;
                    for (std::size_t row = 0; row < table->rows(); ++row) {
                        all_valid = all_valid && (*column.validity)[row];
                    }
                    if (all_valid) {
                        column.validity.reset();
                    }
                }
            }
        }
        const auto mismatch = runtime::compare_tables(*expected, *actual);
        CAPTURE(static_cast<int>(kind));
        INFO((mismatch.has_value() ? mismatch->message() : "tables match"));
        CHECK_FALSE(mismatch.has_value());
        CHECK(actual->rows() == 2);
    }
}
