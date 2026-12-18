// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Expression decomposition (`ir::decompose`): which calls are stages, with
// what scope, in what order, and what is left.

#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/expression_staging.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

using namespace ibex;

namespace {

auto find_update(const ir::Node& node) -> const ir::UpdateNode* {
    if (node.kind() == ir::NodeKind::Update) {
        return &ir::node_cast<ir::UpdateNode>(node);
    }
    for (const auto& child : node.children()) {
        if (const auto* found = find_update(*child)) {
            return found;
        }
    }
    return nullptr;
}

/// The lowered expression of `f` in `t[update { f = <source> }<clauses>]`.
auto lowered(const std::string& source, const std::string& clauses = "") -> ir::Expr {
    auto parsed = parser::parse("t[update { f = " + source + " }" + clauses + "];");
    REQUIRE(parsed.has_value());
    auto plan = parser::lower(*parsed);
    REQUIRE(plan.has_value());
    const auto* update = find_update(**plan);
    REQUIRE(update != nullptr);
    REQUIRE(update->fields().size() == 1);
    return update->fields().front().expr;
}

// NOLINTNEXTLINE(misc-no-recursion)
auto show(const ir::Expr& expr) -> std::string {
    return std::visit(
        [](const auto& node) -> std::string {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                return node.name;
            } else if constexpr (std::is_same_v<T, ir::Literal>) {
                return "lit";
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                std::string out = node.callee + "(";
                for (std::size_t i = 0; i < node.args.size(); ++i) {
                    out += (i == 0 ? "" : ", ") + show(*node.args[i]);
                }
                return out + ")";
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                return "(" + show(*node.left) + " op " + show(*node.right) + ")";
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return "(" + show(*node.left) + " logic " +
                       (node.right != nullptr ? show(*node.right) : "") + ")";
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return "is_null(" + show(*node.operand) + ")";
            } else {
                return "rank";
            }
        },
        expr.node);
}

auto name(std::size_t index) -> std::string {
    return "s" + std::to_string(index);
}

auto decompose(const ir::Expr& expr, bool windowed = false) -> ir::Decomposition {
    return ir::decompose(expr, ir::ExpressionContext{.windowed = windowed}, name);
}

/// Each stage as "scope:output=expression".
auto stages(const ir::Decomposition& decomposition) -> std::vector<std::string> {
    std::vector<std::string> out;
    for (const auto& stage : decomposition.stages) {
        const char* scope = stage.scope == ir::EvaluationScope::RowLocal  ? "row"
                            : stage.scope == ir::EvaluationScope::Ordered ? "ordered"
                            : stage.scope == ir::EvaluationScope::Group   ? "group"
                                                                          : "window";
        out.push_back(std::string(scope) + ":" + stage.output + "=" + show(stage.expression));
    }
    return out;
}

auto column(std::string name) -> ir::ExprPtr {
    return ir::make_expr_ptr(ir::Expr{.node = ir::ColumnRef{.name = std::move(name)}});
}

/// `callee(args...)`, built directly (no lowering).
auto call(std::string callee, std::vector<ir::ExprPtr> args) -> ir::Expr {
    return ir::Expr{.node = ir::CallExpr{
                        .callee = std::move(callee), .args = std::move(args), .named_args = {}}};
}

}  // namespace

TEST_CASE("a row-local expression has no stages", "[ir][staging]") {
    const auto staged = decompose(lowered("x * 2 + 1"));
    CHECK(staged.kind == ir::DecompositionKind::RowLocal);
    CHECK(staged.stages.empty());
    CHECK(show(staged.residue) == "((x op lit) op lit)");
    CHECK(ir::direct_stage(staged) == nullptr);
}

TEST_CASE("an ordered call's computed argument is a row-local stage before it", "[ir][staging]") {
    const auto staged = decompose(lowered("cumsum(case { x == 2 => 0, else => y }) > 0"));
    CHECK(staged.kind == ir::DecompositionKind::Staged);
    CHECK(stages(staged) ==
          std::vector<std::string>{"row:s0=__case((x op lit), lit, y)", "ordered:s1=cumsum(s0)"});
    CHECK(show(staged.residue) == "(s1 op lit)");
    CHECK(ir::direct_stage(staged) == nullptr);
}

TEST_CASE("a call that is the whole expression is its direct stage", "[ir][staging]") {
    const auto staged = decompose(lowered("cumsum(x)"));
    CHECK(staged.kind == ir::DecompositionKind::Staged);
    CHECK(stages(staged) == std::vector<std::string>{"ordered:s0=cumsum(x)"});
    REQUIRE(ir::direct_stage(staged) != nullptr);
    CHECK(ir::direct_stage(staged)->output == "s0");
}

TEST_CASE("nested ordered calls are stages in dependency order", "[ir][staging]") {
    const auto staged = decompose(lowered("lag(cumsum(x), 1) + 1"));
    CHECK(stages(staged) ==
          std::vector<std::string>{"ordered:s0=cumsum(x)", "ordered:s1=lag(s0, lit)"});
    CHECK(show(staged.residue) == "(s1 op lit)");
}

TEST_CASE("lag's offset and default stay scalar arguments", "[ir][staging]") {
    const auto staged = decompose(lowered("lag(y, 2 - 1, default = 0)"));
    CHECK(stages(staged) == std::vector<std::string>{"ordered:s0=lag(y, (lit op lit))"});
}

TEST_CASE("an aggregate reads its group, or its window under a window clause", "[ir][staging]") {
    const auto expr = lowered("(sum(y) > 0) && x > 2", ", by g");
    const auto grouped = decompose(expr);
    CHECK(grouped.kind == ir::DecompositionKind::Staged);
    CHECK(stages(grouped) == std::vector<std::string>{"group:s0=sum(y)"});
    CHECK(show(grouped.residue) == "((s0 op lit) logic (x op lit))");
    CHECK(stages(decompose(expr, true)) == std::vector<std::string>{"window:s0=sum(y)"});
}

TEST_CASE("a rolling call's arguments are its own", "[ir][staging]") {
    const auto expr = lowered("rolling_sum(x * 2, 2) + 1");
    const auto staged = decompose(expr);
    REQUIRE(staged.stages.size() == 1);
    CHECK(staged.stages.front().scope == ir::EvaluationScope::Ordered);
    CHECK(show(staged.stages.front().expression).starts_with("rolling_sum((x op lit)"));
    CHECK(show(staged.residue) == "(s0 op lit)");
    CHECK(decompose(expr, true).stages.front().scope == ir::EvaluationScope::Window);
}

TEST_CASE("an aggregate in an ordered call's argument is staged before it", "[ir][staging]") {
    const auto staged = decompose(lowered("lag(x - mean(x), 1)", ", by g"));
    CHECK(stages(staged) == std::vector<std::string>{"group:s0=mean(x)", "row:s1=(x op s0)",
                                                     "ordered:s2=lag(s1, lit)"});
    CHECK(ir::direct_stage(staged) != nullptr);
}

TEST_CASE("a call that reads other rows unstaged leaves the residue whole-input", "[ir][staging]") {
    std::vector<ir::ExprPtr> lag_args;
    lag_args.push_back(column("x"));
    std::vector<ir::ExprPtr> plugin_args;
    plugin_args.push_back(column("x"));
    const ir::Expr expr{
        .node = ir::BinaryExpr{
            .op = ir::ArithmeticOp::Add,
            .left = ir::make_expr_ptr(call("lag", std::move(lag_args))),
            .right = ir::make_expr_ptr(call("plugin_smooth", std::move(plugin_args)))}};
    const auto staged = decompose(expr);
    CHECK(staged.kind == ir::DecompositionKind::WholeInput);
    CHECK(stages(staged) == std::vector<std::string>{"ordered:s0=lag(x)"});
    CHECK(show(staged.residue) == "(s0 op plugin_smooth(x))");
}

TEST_CASE("an ordered call over an argument that reads other rows is not staged", "[ir][staging]") {
    std::vector<ir::ExprPtr> plugin_args;
    plugin_args.push_back(column("x"));
    std::vector<ir::ExprPtr> lag_args;
    lag_args.push_back(ir::make_expr_ptr(call("plugin_smooth", std::move(plugin_args))));
    const ir::Expr expr = call("lag", std::move(lag_args));
    const auto staged = decompose(expr);
    CHECK(staged.kind == ir::DecompositionKind::WholeInput);
    CHECK(staged.stages.empty());
    CHECK(show(staged.residue) == "lag(plugin_smooth(x))");
}

TEST_CASE("an ordered call without an argument is left for its kernel", "[ir][staging]") {
    const auto staged = decompose(call("cumsum", {}));
    CHECK(staged.kind == ir::DecompositionKind::Invalid);
    CHECK(staged.stages.empty());
    CHECK(show(staged.residue) == "cumsum()");
}

TEST_CASE("substitute_columns replaces the named columns only", "[ir][staging]") {
    auto expr = lowered("lag(a, 1) + b * a");
    const ir::Expr replacement{.node = ir::ColumnRef{.name = "z"}};
    ir::substitute_columns(expr, [&](const std::string& column) -> const ir::Expr* {
        return column == "a" ? &replacement : nullptr;
    });
    CHECK(show(expr) == "(lag(z, lit) op (b op z))");
}

namespace {

/// The update in `query` (it keeps the lowered plan alive).
struct Lowered {
    ir::NodePtr plan;
    const ir::UpdateNode* update = nullptr;
};
auto lower_query(const std::string& query) -> Lowered {
    auto parsed = parser::parse(query);
    REQUIRE(parsed.has_value());
    auto plan = parser::lower(*parsed);
    REQUIRE(plan.has_value());
    Lowered out{.plan = std::move(*plan), .update = nullptr};
    out.update = find_update(*out.plan);
    REQUIRE(out.update != nullptr);
    return out;
}

/// Each placed stage as "scope:output=expression", then "residue".
auto placed(const ir::StagedField& staged) -> std::vector<std::string> {
    ir::Decomposition as_decomposition;
    for (const auto& stage : staged.stages) {
        as_decomposition.stages.push_back(ir::ExpressionStage{
            .scope = stage.scope, .expression = stage.field.expr, .output = stage.field.alias});
    }
    auto out = stages(as_decomposition);
    out.push_back(show(staged.residue.expr));
    return out;
}

}  // namespace

TEST_CASE("an unguarded update keeps a call that is the whole field in it", "[ir][staging]") {
    const auto lowered_query = lower_query("t[update { f = cumsum(x), g = lag(x, 1) + 1 }];");
    CHECK(placed(ir::stage_update_field(*lowered_query.update, 0, false, name)) ==
          std::vector<std::string>{"cumsum(x)"});
    CHECK(placed(ir::stage_update_field(*lowered_query.update, 1, false, name)) ==
          std::vector<std::string>{"ordered:s0=lag(x, lit)", "(s0 op lit)"});
}

TEST_CASE("a grouped update stages the aggregates below its fields' top", "[ir][staging]") {
    const auto lowered_query = lower_query("t[update { f = (sum(y) > 0) && x > 2 }, by g];");
    CHECK(placed(ir::stage_update_field(*lowered_query.update, 0, false, name)) ==
          std::vector<std::string>{"group:s0=sum(y)", "((s0 op lit) logic (x op lit))"});
}

TEST_CASE("a guarded update runs its order-dependent calls ahead, the top one too",
          "[ir][staging]") {
    const auto lowered_query = lower_query("t[where x > 1 update { f = cumsum(x) }];");
    CHECK(placed(ir::stage_update_field(*lowered_query.update, 0, false, name)) ==
          std::vector<std::string>{"ordered:s0=cumsum(x)", "s0"});
}

TEST_CASE("a guarded update runs what reads other rows ahead, its guard's too", "[ir][staging]") {
    const auto lowered_query =
        lower_query("t[where rank(x) > 1 update { f = rank(x) + sum(y), h = x * 2 }, by g];");
    const auto& update = *lowered_query.update;
    CHECK(placed(ir::stage_update_guard(update, name)) ==
          std::vector<std::string>{"group:s0=rank", "(s0 op lit)"});
    CHECK(placed(ir::stage_update_field(update, 0, false, name)) ==
          std::vector<std::string>{"group:s0=rank", "group:s1=sum(y)", "(s0 op s1)"});
    CHECK(placed(ir::stage_update_field(update, 1, false, name)) ==
          std::vector<std::string>{"(x op lit)"});
    // In a window, a rolling call, in the guard or a field, top included,
    // reads its row's frame as a stage; an ordered call is a stage too.
    const auto windowed = lower_query(
        "t[window 2ns, where rolling_sum(x) > 3 update { f = rolling_sum(x) + lag(x, 1) }];");
    CHECK(placed(ir::stage_update_guard(*windowed.update, name, true)) ==
          std::vector<std::string>{"window:s0=rolling_sum(x)", "(s0 op lit)"});
    const auto field = placed(ir::stage_update_field(*windowed.update, 0, true, name));
    REQUIRE(field.size() == 3);
    CHECK(field[2] == "(s0 op s1)");
    // Without a guard, a `rank` below the top is a stage too; one that is the
    // whole field stays in it, as any whole-field call does.
    const auto unguarded = lower_query("t[update { f = rank(x) + 1, h = rank(x) }];");
    CHECK(placed(ir::stage_update_field(*unguarded.update, 0, false, name)) ==
          std::vector<std::string>{"group:s0=rank", "(s0 op lit)"});
    CHECK(placed(ir::stage_update_field(*unguarded.update, 1, false, name)) ==
          std::vector<std::string>{"rank"});
    CHECK(ir::stage_update_guard(*unguarded.update, name).stages.empty());
    // The same call twice is one stage, which both read.
    const auto twice = lower_query("t[update { f = sum(x) - sum(x) / 2.0 }, by g];");
    CHECK(placed(ir::stage_update_field(*twice.update, 0, false, name)) ==
          std::vector<std::string>{"group:s0=sum(x)", "(s0 op (s0 op lit))"});
    // What an aggregate's argument reads of other rows is a stage first,
    // which the aggregate reads as a column.
    const auto inside = lower_query("t[update { f = sum(rank(x)) + 1 }, by g];");
    CHECK(placed(ir::stage_update_field(*inside.update, 0, false, name)) ==
          std::vector<std::string>{"group:s0=rank", "group:s1=sum(s0)", "(s1 op lit)"});
    // A filter's `rank` is a stage, the top one too.
    CHECK(placed(ir::stage_filter_predicate(lowered("rank(x) > 1"), name)) ==
          std::vector<std::string>{"group:s0=rank", "(s0 op lit)"});
}

TEST_CASE("a filter stages its order-dependent and rolling calls, the top one too",
          "[ir][staging]") {
    CHECK(placed(ir::stage_filter_predicate(lowered("cumsum(x) > 0"), name)) ==
          std::vector<std::string>{"ordered:s0=cumsum(x)", "(s0 op lit)"});
    CHECK(placed(ir::stage_filter_predicate(lowered("x * 2 > 0"), name)) ==
          std::vector<std::string>{"((x op lit) op lit)"});
}

TEST_CASE("a windowed update places every call that reads other rows, as a guarded one does",
          "[ir][staging]") {
    const auto lowered_query = lower_query("t[window 2ns, update { f = sum(x) + lag(x, 1) }];");
    const auto staged = placed(ir::stage_update_field(*lowered_query.update, 0, true, name));
    REQUIRE(staged.size() == 3);
    CHECK(staged[0].starts_with("window:s0="));
    CHECK(staged[1] == "ordered:s1=lag(x, lit)");
    CHECK(staged[2] == "(s0 op s1)");
    // The top too: what is left is row-local.
    const auto top = lower_query("t[window 2ns, update { f = rolling_sum(x) }];");
    CHECK(placed(ir::stage_update_field(*top.update, 0, true, name)) ==
          std::vector<std::string>{"window:s0=rolling_sum(x)", "s0"});
}

namespace {

struct Eligibility {
    std::string source;
    std::string clauses;
    bool subset_evaluable;
    bool row_local_update;
};

}  // namespace

TEST_CASE("row-locality predicates classify calls by how they are evaluated", "[ir][staging]") {
    const std::vector<Eligibility> cases = {
        {.source = "x * 2 + 1", .clauses = "", .subset_evaluable = true, .row_local_update = true},
        {.source = "abs(x) > 0 && x is not null",
         .clauses = "",
         .subset_evaluable = true,
         .row_local_update = true},
        {.source = R"(case { x == 2 => panic("p"), else => coalesce(y, null) })",
         .clauses = "",
         .subset_evaluable = true,
         .row_local_update = true},
        {.source = "sum(y)",
         .clauses = ", by g",
         .subset_evaluable = false,
         .row_local_update = true},
        {.source = "(sum(y) > 0) && x > 2",
         .clauses = ", by g",
         .subset_evaluable = false,
         .row_local_update = true},
        {.source = "sum(cumsum(y))",
         .clauses = ", by g",
         .subset_evaluable = false,
         .row_local_update = false},
        {.source = "cumsum(x)",
         .clauses = "",
         .subset_evaluable = false,
         .row_local_update = false},
        {.source = "lag(x, 1) + 1",
         .clauses = "",
         .subset_evaluable = false,
         .row_local_update = false},
        {.source = "rolling_sum(x, 2)",
         .clauses = "",
         .subset_evaluable = false,
         .row_local_update = false},
        {.source = "rank(x)", .clauses = "", .subset_evaluable = false, .row_local_update = false},
    };
    for (const auto& c : cases) {
        INFO(c.source);
        const auto expr = lowered(c.source, c.clauses);
        CHECK(ir::is_subset_evaluable_expr(expr) == c.subset_evaluable);
        CHECK(ir::evaluation_needs(expr).row_or_group_local() == c.row_local_update);
    }
    std::vector<ir::ExprPtr> args;
    args.push_back(column("x"));
    const auto plugin = call("plugin_smooth", std::move(args));
    CHECK_FALSE(ir::is_subset_evaluable_expr(plugin));
    CHECK_FALSE(ir::evaluation_needs(plugin).row_or_group_local());
    const auto generator = call("rand_normal", {});
    CHECK_FALSE(ir::is_subset_evaluable_expr(generator));
    CHECK_FALSE(ir::evaluation_needs(generator).row_or_group_local());
}

TEST_CASE("order independence follows the calls that read rows in order", "[ir][staging]") {
    const std::vector<std::pair<std::string, bool>> cases = {
        {"x * 2 > 1 && abs(x) < 9", true}, {"sum(y) > x", true},     {"x == first(y)", false},
        {"last_null(y)", false},           {"cumsum(x) > 2", false}, {"x > lag(x, 1)", false},
        {"rolling_sum(x, 2) > 0", false},  {"rank(x)", false},
    };
    for (const auto& [source, independent] : cases) {
        INFO(source);
        CHECK(ir::evaluation_needs(lowered(source, "")).order_independent() == independent);
    }
}
