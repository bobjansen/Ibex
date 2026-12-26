// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/ast.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/parser/script_passes.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/pipeline.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "physical_plan.hpp"

namespace {

using namespace ibex;

auto require_parse(const char* source) -> parser::Program {
    auto result = parser::parse(source);
    REQUIRE(result.has_value());
    return std::move(result.value());
}

template <typename T>
const T* as_node(const ir::Node* node) {
    return dynamic_cast<const T*>(node);
}

}  // namespace

TEST_CASE("Order keys spell nulls-first as asc_nulls_first / desc_nulls_first", "[parser][lower]") {
    auto program = require_parse(
        "t[order { a desc_nulls_first, b asc_nulls_first, c desc, asc_nulls_first asc }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());
    const auto* order = as_node<ir::OrderNode>(result->get());
    REQUIRE(order != nullptr);
    const auto& keys = order->keys();
    REQUIRE(keys.size() == 4);
    CHECK((!keys[0].ascending && keys[0].nulls_first));
    CHECK((keys[1].ascending && keys[1].nulls_first));
    CHECK((!keys[2].ascending && !keys[2].nulls_first));
    // Contextual words, not keywords: a column may carry either name.
    CHECK(keys[3].name == "asc_nulls_first");
    CHECK((keys[3].ascending && !keys[3].nulls_first));

    // A rank places nulls with na_option, once for all its keys.
    auto ranked = require_parse("t[update { r = rank(order { a desc_nulls_first }) }];");
    auto lowered = parser::lower(ranked);
    REQUIRE_FALSE(lowered.has_value());
    CHECK(lowered.error().message.find("na_option") != std::string::npos);
}

TEST_CASE("Identical aggregates inside select expressions share one aggregate", "[parser][lower]") {
    // `volume`-and-`vwap` shapes repeat `sum(qty)`: one pass computes it. A
    // different function of the same column, or a count, stays its own.
    auto program = require_parse(
        "t[select { a = sum(x) + 1, b = sum(p) / Float64(sum(x)), c = mean(x) * 2.0, "
        "d = count() + 0 }, by g];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());
    const ir::AggregateNode* agg = nullptr;
    for (const ir::Node* node = result->get(); node != nullptr && agg == nullptr;
         node = node->children().empty() ? nullptr : node->children()[0].get()) {
        agg = as_node<ir::AggregateNode>(node);
    }
    REQUIRE(agg != nullptr);
    const auto& aggs = agg->aggregations();
    REQUIRE(aggs.size() == 4);
    CHECK(std::ranges::count_if(aggs, [](const ir::AggSpec& spec) {
              return spec.func == ir::AggFunc::Sum && spec.column.name == "x";
          }) == 1);
}

TEST_CASE("Lower corr(x, y) and cov(x, y) to paired aggregates", "[parser][lower]") {
    // `corr` and `cov` are reserved for the matrix clauses; in an expression
    // the call form is the paired aggregate, and its arguments lower like any
    // aggregate's (a computed one through a temp column).
    auto program = require_parse("t[select { r = corr(x, y), c = cov(x * 2.0, y) }, by g];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());
    const ir::AggregateNode* agg = nullptr;
    for (const ir::Node* node = result->get(); node != nullptr && agg == nullptr;
         node = node->children().empty() ? nullptr : node->children()[0].get()) {
        agg = as_node<ir::AggregateNode>(node);
    }
    REQUIRE(agg != nullptr);
    REQUIRE(agg->aggregations().size() == 2);
    const auto& r = agg->aggregations()[0];
    CHECK(r.func == ir::AggFunc::Corr);
    CHECK(r.column.name == "x");
    CHECK(r.paired.name == "y");
    const auto& c = agg->aggregations()[1];
    CHECK(c.func == ir::AggFunc::Cov);
    CHECK(c.column.name != "x");  // the computed x * 2.0
    CHECK(c.paired.name == "y");

    for (const char* bad :
         {"t[select { r = corr(x) }, by g];", "t[select { r = cov(x, y, z) }];"}) {
        INFO(bad);
        auto lowered = parser::lower(require_parse(bad));
        REQUIRE_FALSE(lowered.has_value());
        CHECK(lowered.error().message.find("takes two arguments") != std::string::npos);
    }

    // The bare clause is still the correlation matrix.
    auto matrix = parser::lower(require_parse("t[select { x, y }][corr];"));
    REQUIRE(matrix.has_value());
    CHECK(as_node<ir::CorrNode>(matrix->get()) != nullptr);
}

TEST_CASE("Lower filter and select to IR") {
    auto program = require_parse("df[filter price > 10, select { price }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    // Canonicalize leaves Project(Filter(x)) alone — fusing it is the physical
    // planner's decision now, not a property of the tree.
    const auto* project = as_node<ir::ProjectNode>(result->get());
    REQUIRE(project != nullptr);
    REQUIRE(project->columns().size() == 1);
    REQUIRE(project->columns()[0].name == "price");

    REQUIRE(project->children().size() == 1);
    const auto* filter = as_node<ir::FilterNode>(project->children()[0].get());
    REQUIRE(filter != nullptr);

    // Predicate is a FilterCmp with a FilterColumn on the left referencing "price".
    const auto* cmp = std::get_if<ibex::ir::CompareExpr>(&filter->predicate().node);
    REQUIRE(cmp != nullptr);
    const auto* col = std::get_if<ibex::ir::ColumnRef>(&cmp->left->node);
    REQUIRE(col != nullptr);
    REQUIRE(col->name == "price");

    REQUIRE(filter->children().size() == 1);
    const auto* scan = as_node<ir::ScanNode>(filter->children()[0].get());
    REQUIRE(scan != nullptr);
    REQUIRE(scan->source_name() == "df");
}

TEST_CASE("Lower map { } to a MapNode on the transpile path") {
    auto program = require_parse("df[map { d = n * 2, tag = label }];");

    // Surface 1 (ibex_compile) builds a MapNode over the scan.
    auto result = parser::lower(program);
    REQUIRE(result.has_value());
    const auto* map_node = as_node<ir::MapNode>(result->get());
    REQUIRE(map_node != nullptr);
    REQUIRE(map_node->fields().size() == 2);
    CHECK(map_node->fields()[0].alias == "d");
    CHECK(map_node->fields()[1].alias == "tag");
    REQUIRE(map_node->children().size() == 1);
    CHECK(map_node->children()[0]->kind() == ir::NodeKind::Scan);

    // Surface 2 uses the same MapNode and runtime evaluator.
    auto script = parser::lower_script(program);
    REQUIRE(script.has_value());
    CHECK(as_node<ir::MapNode>(script->result.get()) != nullptr);
}

TEST_CASE("Lower rejects map { } combined with another clause") {
    auto program = require_parse("df[filter n > 0, map { d = n }];");
    auto result = parser::lower(program);
    REQUIRE_FALSE(result.has_value());
}

TEST_CASE("Lower rejects a grouped select field that is not an aggregate", "[parser][lower]") {
    // `select` + `by` emits one row per group. A field that is neither a group
    // key nor an aggregate has no single value per group; it used to project
    // every row and drop the `by`, so `lag` read across group boundaries.
    for (const char* src :
         {"t[select { d, l = lag(s, 1) }, by d];", "t[select { d, r = rank(s) }, by d];",
          "t[select { d, s }, by d];", "t[select { s2 = s * 2 }, by { d }];"}) {
        CAPTURE(src);
        auto result = parser::lower(require_parse(src));
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().message.find("update") != std::string::npos);
    }
    // Only group keys: one row per group is `distinct`.
    auto keys_only = parser::lower(require_parse("t[select { d }, by d];"));
    REQUIRE_FALSE(keys_only.has_value());
    CHECK(keys_only.error().message.find("distinct") != std::string::npos);

    // Still fine: aggregates, and a `by` that groups a head/tail limit.
    CHECK(parser::lower(require_parse("t[select { d, n = count() }, by d];")).has_value());
    CHECK(parser::lower(require_parse("t[select { d, s }, head 1, by d];")).has_value());
    CHECK(parser::lower(require_parse("t[update { l = lag(s, 1) }, by d];")).has_value());
}

TEST_CASE("Lower keeps a table function's scalar lets scalar when it inlines the call",
          "[parser][lower]") {
    // `let n = x` names a scalar parameter; inlined, it used to become a table
    // named `x` and the update a column reference that failed at run time.
    auto plan = parser::lower(require_parse(R"(
fn renamed(x: Int) -> DataFrame {
    let n = x;
    Table { a = [1] }[update { b = n }];
}
rbind(Table { a = [0], b = [0] }, renamed(7));
)"));
    REQUIRE(plan.has_value());
    const ibex::runtime::TableRegistry none;
    auto out = ibex::runtime::interpret(*plan.value(), none, nullptr, nullptr);
    REQUIRE(out.has_value());
    const auto* b = std::get_if<ibex::Column<std::int64_t>>(out->find("b"));
    REQUIRE(b != nullptr);
    CHECK(std::vector<std::int64_t>(b->begin(), b->end()) == std::vector<std::int64_t>{0, 7});

    // `scalar(...)` reads a table when the binding is made, which a plan has
    // no step for: the inliner refuses with the reason rather than lowering a
    // column reference.
    auto refused = parser::lower(require_parse(R"(
fn looked_up(k: Int) -> DataFrame {
    let m = scalar(Table { v = [1] }, v);
    Table { a = [1] }[update { b = m }];
}
rbind(Table { a = [0], b = [0] }, looked_up(2));
)"));
    REQUIRE_FALSE(refused.has_value());
    CHECK(refused.error().message.find("cannot be inlined") != std::string::npos);
}

TEST_CASE("Lower inlines a table-returning user function at its call site") {
    auto program = require_parse(
        "fn wide(src: DataFrame, lo: Int) -> DataFrame effects {} {\n"
        "    let hits = src[filter v >= lo];\n"
        "    hits[select { k, v }];\n"
        "}\n"
        "wide(df, 3);");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());
    // Body inlined: Project(Filter(Scan df)) — no call node survives.
    const auto* project = as_node<ir::ProjectNode>(result->get());
    REQUIRE(project != nullptr);
    REQUIRE(project->children().size() == 1);
    const auto* filter = as_node<ir::FilterNode>(project->children()[0].get());
    REQUIRE(filter != nullptr);
    const auto* scan = as_node<ir::ScanNode>(filter->children()[0].get());
    REQUIRE(scan != nullptr);
    CHECK(scan->source_name() == "df");
}

TEST_CASE("Lower rejects a recursive table-returning user function") {
    auto program = require_parse(
        "fn loop(src: DataFrame) -> DataFrame effects {} { loop(src); }\n"
        "loop(df);");
    auto result = parser::lower(program);
    REQUIRE_FALSE(result.has_value());
}

TEST_CASE("Lower carries the scope escape into the IR") {
    // SPEC.md Section 6.2: `price` is the column, `^price` the lexical binding
    // it shadows. Both lower to a ColumnRef, told apart by `lexical`.
    auto program = require_parse("df[filter price > ^price];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* filter = as_node<ir::FilterNode>(result->get());
    REQUIRE(filter != nullptr);
    const auto* cmp = std::get_if<ibex::ir::CompareExpr>(&filter->predicate().node);
    REQUIRE(cmp != nullptr);

    const auto* column = std::get_if<ibex::ir::ColumnRef>(&cmp->left->node);
    REQUIRE(column != nullptr);
    REQUIRE(column->name == "price");
    REQUIRE_FALSE(column->lexical);

    const auto* lexical = std::get_if<ibex::ir::ColumnRef>(&cmp->right->node);
    REQUIRE(lexical != nullptr);
    REQUIRE(lexical->name == "price");
    REQUIRE(lexical->lexical);

    // A lexical reference reads no column, so projection pushdown must not
    // demand "price" on its account.
    REQUIRE(ir::as_column_ref(*cmp->right) == nullptr);
}

namespace {

/// The pipeline the runtime seam would plan for this root. An empty registry is
/// enough: these cases are about chain shape and expressions, not about which
/// scan kind the source resolves to.
/// Plan over an empty registry: every scan is a LAZY source.
auto pipeline_of(const ir::Node& root) -> runtime::physical::Plan {
    return runtime::physical::plan_physical(root, runtime::TableRegistry{}, nullptr);
}

/// Plan with `df` registered as a table, so its scan is a materialized
/// `TableScan` rather than a lazy source.
auto pipeline_over_table(const ir::Node& root) -> runtime::physical::Plan {
    runtime::Table df;
    df.add_column("price", Column<std::int64_t>{1, 2, 3});
    runtime::TableRegistry registry;
    registry.emplace("df", std::move(df));
    return runtime::physical::plan_physical(root, registry, nullptr);
}

auto runs_over_morsels(const runtime::physical::Plan& plan) -> bool {
    return plan.migrated && plan.mode == runtime::physical::PipelineMode::MorselParallel;
}

}  // namespace

TEST_CASE("Map pipeline mode follows lowered canonical IR", "[runtime][pipeline]") {
    auto program = require_parse("df[filter price > 10, select { price }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto plan = pipeline_of(**result);
    REQUIRE(runs_over_morsels(plan));
    const ir::Node* input = runtime::physical::parallel_input_node(plan);
    REQUIRE(input != nullptr);
    CHECK(input->kind() == ir::NodeKind::Scan);
    REQUIRE(plan.parallel_step_count() == 1);
    // One fused step: the filter is the step's node, the projection rides on
    // it. The plan expresses the fusion the tree no longer carries.
    CHECK(plan.steps[0].node->kind() == ir::NodeKind::Filter);
    CHECK(plan.steps[0].fused_project != nullptr);
}

TEST_CASE("A bare update bounds the parallel run", "[runtime][pipeline]") {
    // An `update` is row-local, and an earlier slice did admit it here. It is
    // excluded again on measurement: an update is 1:1 and `update_table` builds
    // its output by moving the input, so a morsel pipeline buys parallelism over
    // the computed column at the price of two whole-table copies, while
    // `update_table` now splits that computation across threads with none. See
    // execution_capability(const ir::Node&) for the numbers.
    {
        auto program = require_parse("df[update { n = price * 2 }];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_over_table(**result);
        CHECK_FALSE(runs_over_morsels(plan));
        CHECK(plan.serial_reason == runtime::physical::SerialOnlyReason::NotParallelMap);
        CHECK(plan.stream_only_updates == 0);
    }
    {
        // Over a LAZY source the same update forms a run of its own, admitted
        // only for a streamed scan: a streaming worker computes it in place
        // over the unit it decoded, with none of the copies above.
        auto program = require_parse("df[update { n = price * 2 }];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_of(**result);
        REQUIRE(runs_over_morsels(plan));
        CHECK(plan.parallel_begin == 0);
        CHECK(plan.parallel_end == 1);
        CHECK(plan.stream_only_updates == 1);
    }
    {
        // An update above a filter does not drag the filter out of a parallel
        // pipeline. One plan describes both halves: the run is the filter and
        // the source feeds it. The update joins the run only for a consumer
        // that takes the filter's morsels as they come
        // (`ChunkStreamConsumerOffer`), which `stream_only_updates` records;
        // otherwise the executor composes it serially above the run.
        auto program = require_parse("df[filter price > 5][update { n = price * 2 }];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_over_table(**result);
        REQUIRE(runs_over_morsels(plan));
        REQUIRE(plan.steps.size() == 2);
        CHECK(plan.steps[0].node->kind() == ir::NodeKind::Update);
        CHECK(plan.steps[1].node->kind() == ir::NodeKind::Filter);
        CHECK(plan.parallel_begin == 0);
        CHECK(plan.parallel_end == 2);
        CHECK(plan.stream_only_updates == 1);
        const ir::Node* input = runtime::physical::parallel_input_node(plan);
        REQUIRE(input != nullptr);
        CHECK(input->kind() == ir::NodeKind::Scan);
    }
    {
        // Over a lazy source the run reaches the scan, so it takes the update
        // too -- for a streamed run only, which `stream_only_updates` records.
        auto program = require_parse("df[filter price > 5][update { n = price * 2 }];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_of(**result);
        REQUIRE(runs_over_morsels(plan));
        CHECK(plan.parallel_begin == 0);
        CHECK(plan.parallel_end == 2);
        CHECK(plan.stream_only_updates == 1);
    }
    {
        // A run bounded from below by another step does not reach the scan
        // and so never streams: the update above it stays out.
        auto program =
            require_parse("df[filter price > 5][update { n = price * 2 }][filter n > 12];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_of(**result);
        REQUIRE(runs_over_morsels(plan));
        CHECK(plan.stream_only_updates == 0);
    }
}

TEST_CASE("Projections between stream-only updates stream with them", "[runtime][pipeline]") {
    // A renaming select lowers to an update and a projection, so two of them
    // put a projection between updates. Stopping the climb at it left the
    // updates above serial, and a join's scan-worker sink withdrawn (q22's
    // anti-join key over the orders scan).
    auto program = require_parse(
        "df[update { n = price * 2 }][select { n }][update { m = n + 1 }][select { m }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());
    {
        const auto plan = pipeline_of(**result);
        REQUIRE(runs_over_morsels(plan));
        REQUIRE(plan.steps.size() >= 3);
        CHECK(std::ranges::any_of(plan.steps, [](const auto& step) {
            return step.node->kind() == ir::NodeKind::Project;
        }));
        CHECK(plan.parallel_begin == 0);
        CHECK(plan.parallel_end == plan.steps.size());
        CHECK(plan.stream_only_updates == plan.steps.size());
    }
    {
        // Over a table nothing streams, so nothing is admitted.
        const auto plan = pipeline_over_table(**result);
        CHECK(plan.stream_only_updates == 0);
    }
    {
        // Projections alone are no row work and still form no run.
        auto projections = require_parse("df[select { price }];");
        auto lowered = parser::lower(projections);
        REQUIRE(lowered.has_value());
        const auto plan = pipeline_of(**lowered);
        CHECK(plan.stream_only_updates == 0);
    }
}

TEST_CASE("An update below a run joins it only over a lazy source", "[runtime][pipeline]") {
    // TPC-H q22's shape: a computed column, then a filter on it. Over a table
    // the update bounds the run from below and is its input, as before.
    {
        auto program = require_parse("df[update { n = price * 2 }][filter n > 5];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_over_table(**result);
        REQUIRE(runs_over_morsels(plan));
        REQUIRE(plan.steps.size() == 2);
        CHECK(plan.parallel_begin == 0);
        CHECK(plan.parallel_end == 1);
        CHECK(plan.stream_only_bottom_updates == 0);
        const ir::Node* input = runtime::physical::parallel_input_node(plan);
        REQUIRE(input != nullptr);
        CHECK(input->kind() == ir::NodeKind::Update);
    }
    {
        // Over a lazy source the run reaches down through the update to the
        // scan, for a streamed run only.
        auto program =
            require_parse("df[update { n = price * 2 }][filter n > 5][select { price, n }];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_of(**result);
        REQUIRE(runs_over_morsels(plan));
        REQUIRE(plan.steps.size() == 2);
        CHECK(plan.steps[1].node->kind() == ir::NodeKind::Update);
        CHECK(plan.parallel_begin == 0);
        CHECK(plan.parallel_end == 2);
        CHECK(plan.stream_only_bottom_updates == 1);
        CHECK(plan.stream_only_updates == 0);
        const ir::Node* input = runtime::physical::parallel_input_node(plan);
        REQUIRE(input != nullptr);
        CHECK(input->kind() == ir::NodeKind::Scan);
    }
    {
        // Updates both below and above: the run takes both, each counted.
        auto program =
            require_parse("df[update { n = price * 2 }][filter n > 5][update { m = n + 1 }];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_of(**result);
        REQUIRE(runs_over_morsels(plan));
        REQUIRE(plan.steps.size() == 3);
        CHECK(plan.parallel_begin == 0);
        CHECK(plan.parallel_end == 3);
        CHECK(plan.stream_only_bottom_updates == 1);
        CHECK(plan.stream_only_updates == 1);
    }
    {
        // A filter between the update and the scan is not an update: the run
        // above stays bounded and does not stream.
        auto program =
            require_parse("df[filter price > 1][update { n = price * 2 }][filter n > 5];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_of(**result);
        REQUIRE(runs_over_morsels(plan));
        CHECK(plan.parallel_end == 1);
        CHECK(plan.stream_only_bottom_updates == 0);
    }
}

TEST_CASE("A parallel pipeline requires per-row work", "[runtime][pipeline]") {
    // `project_table` and `rename_table` build their output with
    // `add_column_shared` — no rows are copied, and the cost is O(columns). An
    // pipeline of nothing but those would gather every morsel and concatenate the
    // results in order to parallelize a pointer assignment: measured on 20M
    // rows over six columns, a bare `select` went 0.65-0.83s serial to
    // 1.20-1.36s as a pipeline, a bare `rename` 0.68-0.72s to 1.31-1.45s.
    {
        for (const auto* src : {"df[select { price, qty }];", "df[rename px = price];",
                                "df[select { price, qty }][rename p = price];"}) {
            INFO("query: " << src);
            auto program = require_parse(src);
            auto result = parser::lower(program);
            REQUIRE(result.has_value());

            const auto plan = pipeline_of(**result);
            CHECK_FALSE(runs_over_morsels(plan));
            CHECK(plan.serial_reason == runtime::physical::SerialOnlyReason::NoRowWork);
        }
    }
    {
        // But they are not demoted from ParallelMap, because above a filter
        // they belong in that filter's pipeline — free there, and excluding them
        // would split the chain and materialize in between. This is the case
        // the rule must not break.
        auto program = require_parse("df[filter price > 5][rename px = price];");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());

        const auto plan = pipeline_of(**result);
        REQUIRE(runs_over_morsels(plan));
        REQUIRE(plan.parallel_step_count() == 2);
        // Steps are sink-first: the rename is the root, the filter below it.
        CHECK(plan.steps[0].node->kind() == ir::NodeKind::Rename);
        CHECK(plan.steps[1].node->kind() == ir::NodeKind::Filter);
    }
}

TEST_CASE("A parallel pipeline rejects updates that are not row-local", "[runtime][pipeline]") {
    // Every update is excluded from the parallel prefix now, so these pass for the same
    // reason a plain one does. They are kept because each would be *silently
    // wrong* rather than merely slow if some later change re-admitted updates
    // without re-checking row-locality — the aggregate case especially, which
    // is group-local, not row-local.
    const char* cases[] = {
        // Aggregate over the whole table: per morsel this becomes a per-morsel
        // mean; only a row-local update (`evaluation_needs(...).row_local()`)
        // may run a chunk at a time.
        "df[update { d = price - mean(price) }];",
        "df[update { c = cumsum(price) }];",           // transform reads neighbours
        "df[update { r = rand_normal(0.0, 1.0) }];",   // generator
        "df[update { avg = price }, by symbol];",      // grouped
        "df[where price > 10 update { price = 0 }];",  // row guard
    };
    for (const auto* src : cases) {
        INFO("query: " << src);
        auto program = require_parse(src);
        auto result = parser::lower(program);
        REQUIRE(result.has_value());
        CHECK_FALSE(runs_over_morsels(pipeline_of(**result)));
    }
}

TEST_CASE("A parallel pipeline rejects lowered non-row-local expressions", "[runtime][pipeline]") {
    auto program = require_parse("df[filter lag(price) > 10];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    // Not a map step at all: a chunk at a time, even serially, the lag would
    // start afresh in each chunk. The filter runs over its input whole.
    const auto plan = pipeline_of(**result);
    CHECK_FALSE(runs_over_morsels(plan));
    CHECK(std::ranges::none_of(
        plan.steps, [](const auto& step) { return step.node->kind() == ir::NodeKind::Filter; }));
}

TEST_CASE("Lowering optimizer elides dead pure preamble calls") {
    auto program = require_parse(R"(
extern fn warmup(x: Int) -> Int effects {} from "x.hpp";
warmup(1);
df;
)");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    // Preamble is dropped and ProgramNode is unwrapped to its main expression.
    const auto* scan = as_node<ir::ScanNode>(result->get());
    REQUIRE(scan != nullptr);
    REQUIRE(scan->source_name() == "df");
}

TEST_CASE("Lowering optimizer keeps effectful preamble calls") {
    auto program = require_parse(R"(
extern fn init(x: Int) -> Int effects { io_write } from "x.hpp";
init(1);
df;
)");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* prog = as_node<ir::ProgramNode>(result->get());
    REQUIRE(prog != nullptr);
    REQUIRE(prog->preamble().size() == 1);
    const auto* pre = as_node<ir::ExternCallNode>(prog->preamble()[0].get());
    REQUIRE(pre != nullptr);
    REQUIRE(pre->callee() == "init");

    const auto* scan = as_node<ir::ScanNode>(&prog->main_node());
    REQUIRE(scan != nullptr);
    REQUIRE(scan->source_name() == "df");
}

TEST_CASE("lower_script separates table sinks from the relational result", "[parser][lower]") {
    auto program = require_parse(R"(
extern fn read(path: String) -> DataFrame from "reader.hpp";
extern fn write(df: DataFrame, path: String, level: Int = 3, statistics: Bool = true)
    -> Int from "writer.hpp";
let source = read("input");
let result = source[select { id }];
write(result, statistics = false, path = "output");
result;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->preamble.empty());
    REQUIRE(lowered->sinks.size() == 1);
    CHECK(lowered->sinks[0].callee == "write");
    CHECK(lowered->sinks[0].input_binding == std::optional<std::string>{"result"});
    CHECK(lowered->result_binding == std::optional<std::string>{"result"});
    const auto& args = lowered->sinks[0].args;
    REQUIRE(args.size() == 3);
    CHECK(std::get<std::string>(std::get<ir::Literal>(args[0].node).value) == "output");
    CHECK(std::get<std::int64_t>(std::get<ir::Literal>(args[1].node).value) == 3);
    CHECK_FALSE(std::get<bool>(std::get<ir::Literal>(args[2].node).value));

    const auto* result = as_node<ir::ProjectNode>(lowered->result.get());
    REQUIRE(result != nullptr);
    REQUIRE(result->children().size() == 1);
    CHECK(result->children()[0]->kind() == ir::NodeKind::ExternCall);
}

namespace {

void count_scans_of(const ir::Node& node, const std::string& name, std::size_t& count) {
    if (const auto* scan = as_node<ir::ScanNode>(&node); scan != nullptr) {
        if (scan->source_name() == name) {
            ++count;
        }
    }
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            count_scans_of(*child, name, count);
        }
    }
}

}  // namespace

TEST_CASE("lower_script shares an expensive binding referenced twice", "[parser][lower]") {
    auto program = require_parse(R"(
let agg = t[select { b, s = sum(a) }, by { b }];
let lo = agg[filter b == 1];
let hi = agg[filter b == 2];
let result = lo join hi on b suffix { "_lo", "_hi" };
result;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->shared_bindings.size() == 1);
    CHECK(lowered->shared_bindings[0].name == "agg");
    // The shared plan is the aggregate itself...
    std::size_t agg_nodes = 0;
    CHECK(as_node<ir::AggregateNode>(lowered->shared_bindings[0].plan.get()) != nullptr);
    count_scans_of(*lowered->shared_bindings[0].plan, "t", agg_nodes);
    CHECK(agg_nodes == 1);
    // ...and both references in the result plan are scans of its name, not
    // clones of the aggregate subtree.
    std::size_t scans = 0;
    count_scans_of(*lowered->result, "agg", scans);
    CHECK(scans == 2);
}

TEST_CASE("lower_script materializes a collected binding once, however cheap", "[parser][lower]") {
    // A filter over a scan, read once: a plain `let` of it is inlined into its
    // reader, so the reader keeps its own selection and column pushdown.
    // `collect(...)` asks for it to be materialized where it is instead.
    const auto program = require_parse(R"(
let cheap = t[filter a > 1];
let kept = collect(t[filter a > 2]);
cheap[select { a }];
kept[select { a }];
)");
    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->shared_bindings.size() == 1);
    CHECK(lowered->shared_bindings[0].name == "kept");
    // The collected plan is its argument; `collect` itself leaves no node.
    REQUIRE(lowered->shared_bindings[0].plan != nullptr);
    CHECK(lowered->shared_bindings[0].plan->kind() == ir::NodeKind::Filter);
    std::size_t scans = 0;
    count_scans_of(*lowered->result, "kept", scans);
    CHECK(scans == 1);
}

TEST_CASE("lower_script evaluates a table that draws once", "[parser][lower]") {
    const auto lower = [](const std::string& source,
                          const std::set<std::string>* repeatable = nullptr) {
        auto program = require_parse(source.c_str());
        auto lowered = parser::lower_script(program, {}, {}, false, {}, repeatable);
        REQUIRE(lowered.has_value());
        return std::move(*lowered);
    };
    const auto scans = [](const ir::NodePtr& plan, const std::string& name) {
        std::size_t count = 0;
        count_scans_of(*plan, name, count);
        return count;
    };
    const std::string draw = "Table(3)[update { v = rand_int(1, 1000000) }]";

    SECTION("however cheap it is, and wherever it is read") {
        for (const std::string reads : {"t join t on v;", "rbind(t, t);"}) {
            const auto script = lower("let t = " + draw + "; " + reads);
            REQUIRE(script.shared_bindings.size() == 1);
            CHECK(script.shared_bindings[0].once);
            CHECK(scans(script.result, "t") == 2);
        }
    }
    SECTION("under a name of its own when the let is bound again") {
        const auto script =
            lower("let t = " + draw + "; let a = t; let t = t[select { v }]; a join t on v;");
        REQUIRE(script.shared_bindings.size() == 1);
        CHECK(script.shared_bindings[0].name != "t");
        CHECK(scans(script.result, script.shared_bindings[0].name) == 2);
    }
    SECTION("as a function's argument, and as a let of its body") {
        const auto argument =
            lower("fn f(t: DataFrame) -> DataFrame { t join t on v; } f(" + draw + ");");
        CHECK(argument.shared_bindings.size() == 1);
        const auto body =
            lower("fn f() -> DataFrame { let t = " + draw + "; t join t on v; } f();");
        CHECK(body.shared_bindings.size() == 1);
    }
    SECTION("inline when it has one reader") {
        const auto script = lower("let t = " + draw + "; t[filter v > 5];");
        CHECK(script.shared_bindings.empty());
        CHECK(scans(script.result, "t") == 0);
    }
    SECTION("counting the scalar reads, which are lowered apart") {
        const auto script = lower("let t = " + draw +
                                  "; let m = scalar(t[select { m = max(v, default = 0) }], m); "
                                  "t[filter v == ^m];");
        REQUIRE(script.shared_bindings.size() == 1);
        CHECK(script.shared_bindings[0].readers == 2);
        CHECK(script.shared_bindings[0].scalar_readers == 1);
        CHECK(script.shared_lets.at(0) == "t");
    }
    SECTION("and an extern's table, unless it may be read again") {
        const std::string source =
            "extern fn read(path: String) -> DataFrame from \"reader.hpp\"; "
            "let t = read(\"f\"); t join t on v;";
        const std::set<std::string> none;
        const std::set<std::string> readers{"read"};
        CHECK(lower(source, &none).shared_bindings.size() == 1);
        CHECK(lower(source, &readers).shared_bindings.empty());
    }
}

TEST_CASE("narrow_shared_bindings keeps the columns the readers use", "[parser][lower]") {
    auto program = require_parse(R"(
let t = Table { a = [1, 2], b = [3, 4], c = [5, 6], d = [7, 8] }[update { v = rand_int(1, 9) }];
let u = t[filter b > 0][update { w = rand_int(1, 9) }];
let lo = u[select { a, w }];
let hi = u[select { a, x = v }];
lo join hi on a;
)");
    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->shared_bindings.size() == 1);
    const auto before = ir::infer_schema(*lowered->shared_bindings[0].plan);
    CHECK(before.find("c") != nullptr);
    parser::narrow_shared_bindings(*lowered, {});
    const auto after = ir::infer_schema(*lowered->shared_bindings[0].plan);
    REQUIRE(after.is_known());
    CHECK(after.fields().size() == 3);
    for (const auto* name : {"a", "v", "w"}) {
        CHECK(after.find(name) != nullptr);
    }
}

TEST_CASE("lower_script optimizes a shared binding's plan like the result's", "[parser][lower]") {
    // A binding used twice is planned once, as a shared binding -- which is
    // what every PDS-H script's `csv::write(result, ...); result;` makes of the
    // whole query. Its plan must get the optimizer the result gets: skipping it
    // left `[order ...][head n]` an Order feeding a Head (a full sort) where
    // canonicalize R16 fuses a TopK (a heap-select), along with every other
    // canonicalize rewrite.
    auto program = require_parse(R"(
let top = t[select { b, s = sum(a) }, by { b }][order { s desc }, head 3];
let lo = top[filter b == 1];
let hi = top[filter b == 2];
let result = lo join hi on b suffix { "_lo", "_hi" };
result;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->shared_bindings.size() == 1);
    CHECK(lowered->shared_bindings[0].name == "top");
    const ir::Node* plan = lowered->shared_bindings[0].plan.get();
    REQUIRE(plan != nullptr);
    CHECK(plan->kind() == ir::NodeKind::TopK);
}

TEST_CASE("lower_script optimizes a sink's input like the result", "[parser][lower]") {
    // Every PDS-H script ends `csv::write(result, ...); result;`. The batch
    // driver runs the sink's input plan and serves the final `result` from
    // that table, so the plan that actually executes is the sink's -- and it
    // must be optimized as the result's is. It was not: `[order ...][head n]`
    // ran as a full sort feeding a Head, never R16's TopK.
    auto program = require_parse(R"(
extern fn read(path: String) -> DataFrame from "reader.hpp";
extern fn write(df: DataFrame, path: String) -> Int from "writer.hpp";
let source = read("input");
let result = source[select { s = sum(a) }, by { b }][order { s desc }, head 3];
write(result, "output");
result;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->sinks.size() == 1);
    REQUIRE(lowered->sinks[0].input != nullptr);
    CHECK(lowered->sinks[0].input->kind() == ir::NodeKind::TopK);
    REQUIRE(lowered->result != nullptr);
    CHECK(lowered->result->kind() == ir::NodeKind::TopK);
}

TEST_CASE("lower_script records statement positions of sinks and shared bindings",
          "[parser][lower]") {
    auto program = require_parse(R"(
extern fn read(path: String) -> DataFrame from "reader.hpp";
extern fn write(df: DataFrame, path: String) -> Int from "writer.hpp";
let agg = t[select { b, s = sum(a) }, by { b }];
let lo = agg[filter b == 1];
write(lo, "out");
let hi = agg[filter b == 2];
let result = lo join hi on b suffix { "_lo", "_hi" };
result;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->shared_bindings.size() == 1);
    REQUIRE(lowered->sinks.size() == 1);
    // `extern`, `extern`, `let agg` is statement 2; the sink is statement 4.
    CHECK(lowered->shared_bindings[0].position == 2);
    CHECK(lowered->sinks[0].position == 4);
}

TEST_CASE("lower_script keeps a read from moving past a write it conflicts with",
          "[parser][lower]") {
    // `r` is used once, so it would be inlined into the result plan and read
    // `f` after the sink had rewritten it. Source order reads the old file.
    auto program = require_parse(R"(
extern fn read(path: String) -> DataFrame from "reader.hpp";
extern fn write(df: DataFrame, path: String) -> Int from "writer.hpp";
let r = read("f")[select { total = sum(x) }];
let fresh = read("g");
write(fresh, "f");
r;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->shared_bindings.size() == 1);
    CHECK(lowered->shared_bindings[0].name == "r");
    CHECK(lowered->shared_bindings[0].position == 2);
    REQUIRE(lowered->sinks.size() == 1);
    CHECK(lowered->sinks[0].position == 4);
}

TEST_CASE("lower_script inlines a read no write separates from its reader", "[parser][lower]") {
    // The sink writes the very table its input names; nothing sits between
    // the `let` and the sink, so there is nothing to move past.
    auto program = require_parse(R"(
extern fn read(path: String) -> DataFrame from "reader.hpp";
extern fn write(df: DataFrame, path: String) -> Int from "writer.hpp";
let r = read("f")[select { total = sum(x) }];
write(r, "out");
r;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    CHECK(lowered->shared_bindings.empty());
}

TEST_CASE("lower_script lets a pure binding move past a sink", "[parser][lower]") {
    // `fresh` reads nothing external, so the write cannot change it.
    auto program = require_parse(R"(
extern fn write(df: DataFrame, path: String) -> Int from "writer.hpp";
let r = t[select { total = sum(x) }];
write(t, "out");
r;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    CHECK(lowered->shared_bindings.empty());
}

TEST_CASE("lower_script records the statement position of each preamble call", "[parser][lower]") {
    auto program = require_parse(R"(
extern fn ping(n: Int) -> Int effects { io_write } from "x.hpp";
extern fn read(path: String) -> DataFrame from "reader.hpp";
let a = read("f");
ping(1);
let b = a[filter x > 0];
ping(2);
b;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->preamble.size() == 2);
    REQUIRE(lowered->preamble_positions.size() == 2);
    CHECK(lowered->preamble_positions[0] == 3);
    CHECK(lowered->preamble_positions[1] == 5);
}

TEST_CASE("lower_script binds the result of a sink and of a scalar extern call",
          "[parser][lower]") {
    auto program = require_parse(R"(
extern fn write(df: DataFrame, path: String) -> Int from "writer.hpp";
extern fn ping(n: Int) -> Int effects { io_write } from "x.hpp";
let rows = write(t, "out");
let pong = ping(rows);
ping(2);
t[filter a > rows];
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->sinks.size() == 1);
    CHECK(lowered->sinks[0].callee == "write");
    CHECK(lowered->sinks[0].bind == std::optional<std::string>{"rows"});
    CHECK(lowered->sinks[0].position == 2);
    REQUIRE(lowered->preamble.size() == 2);
    REQUIRE(lowered->preamble_binds.size() == 2);
    REQUIRE(lowered->preamble_binds[0].has_value());
    CHECK(lowered->preamble_binds[0]->name == "pong");
    CHECK_FALSE(lowered->preamble_binds[0]->resource);
    CHECK(lowered->preamble_positions[0] == 3);
    // An unbound call statement binds nothing.
    CHECK_FALSE(lowered->preamble_binds[1].has_value());
}

TEST_CASE("lower() refuses a let that binds an extern call's result", "[parser][lower]") {
    // The single-plan path would drop the call, so the name would be unbound.
    auto program = require_parse(R"(
extern fn ping(n: Int) -> Int effects { io_write } from "x.hpp";
let pong = ping(1);
t[filter a > pong];
)");
    auto lowered = parser::lower(program);
    REQUIRE_FALSE(lowered.has_value());
    CHECK(lowered.error().message.find("lower_script") != std::string::npos);
}

TEST_CASE("lower_script treats a bound sink as a sink when ordering reads", "[parser][lower]") {
    // `let n = write(...)` rewrites the file `r` reads, so `r` must be read
    // before it just as it would be for a bare `write(...);`.
    auto program = require_parse(R"(
extern fn read(path: String) -> DataFrame from "reader.hpp";
extern fn write(df: DataFrame, path: String) -> Int from "writer.hpp";
let r = read("f")[select { total = sum(x) }];
let fresh = read("g");
let n = write(fresh, "f");
r;
)");
    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->shared_bindings.size() == 1);
    CHECK(lowered->shared_bindings[0].name == "r");
}

namespace {

constexpr std::string_view kResourceDecls = R"IBEX(
extern type Conn from "x.hpp";
extern fn open(uri: String) -> Conn from "x.hpp";
extern fn run(mutable db: Conn, sql: String, params: DataFrame = Table {}) -> Int from "x.hpp";
extern fn load(mutable db: Conn, sql: String) -> DataFrame from "x.hpp";
extern fn put(mutable db: Conn, df: DataFrame, name: String) -> Int from "x.hpp";
)IBEX";

auto lower_resource_script(std::string_view body) -> parser::ScriptPlanResult {
    static std::vector<parser::Program> keep_alive;
    keep_alive.push_back(require_parse((std::string(kResourceDecls) + std::string(body)).c_str()));
    return parser::lower_script(keep_alive.back());
}

}  // namespace

TEST_CASE("lower_script binds a resource, and a call on it sees defaults and table arguments",
          "[parser][lower][resource]") {
    auto lowered = lower_resource_script(R"IBEX(
let db = open("file:x");
run(db, "create table t (x integer)");
let n = run(db, "insert into t values (1)");
put(db, Table { x = [1, 2] }, "t");
t;
)IBEX");
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->preamble.size() == 4);
    REQUIRE(lowered->preamble_binds[0].has_value());
    CHECK(lowered->preamble_binds[0]->name == "db");
    CHECK(lowered->preamble_binds[0]->resource);
    // A scalar result of a call on the connection is still a scalar.
    REQUIRE(lowered->preamble_binds[2].has_value());
    CHECK(lowered->preamble_binds[2]->name == "n");
    CHECK_FALSE(lowered->preamble_binds[2]->resource);

    // `run`'s defaulted `params` is a table, and so is `put`'s `df`: each is a
    // binding of its own at the statement, named by the argument.
    const auto* run_call = as_node<ir::ExternCallNode>(lowered->preamble[1].get());
    REQUIRE(run_call != nullptr);
    CHECK(run_call->args().size() == 3);
    const auto* params = std::get_if<ir::ColumnRef>(&run_call->args()[2].node);
    REQUIRE(params != nullptr);
    std::size_t synthetic = 0;
    for (const auto& shared : lowered->shared_bindings) {
        synthetic += shared.name.starts_with("__ibex_arg_") ? 1U : 0U;
    }
    CHECK(synthetic == 3);  // run's params (twice) and put's df, plus the insert's params
}

TEST_CASE("lower_script runs a resource table call once, where it is, however it is used",
          "[parser][lower][resource]") {
    auto lowered = lower_resource_script(R"IBEX(
let db = open("file:x");
let once = load(db, "select 1");
let unused = load(db, "select 2");
load(db, "select 3");
once join once on x;
)IBEX");
    REQUIRE(lowered.has_value());
    // `once` is read twice and `unused` never, yet each is a shared binding at
    // its own statement, and the dropped statement runs too.
    std::vector<std::string> shared;
    for (const auto& binding : lowered->shared_bindings) {
        shared.push_back(binding.name);
    }
    REQUIRE(shared.size() >= 3);
    CHECK(std::ranges::find(shared, "once") != shared.end());
    CHECK(std::ranges::find(shared, "unused") != shared.end());
    CHECK(std::ranges::any_of(shared,
                              [](const auto& name) { return name.starts_with("__ibex_stmt_"); }));
}

TEST_CASE("lower_script records resource aliases and releases", "[parser][lower][resource]") {
    auto lowered = lower_resource_script(R"IBEX(
let a = open("file:x");
let b = a;
let a = 0;
let t = Table { x = [1] };
t;
)IBEX");
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->resource_steps.size() == 2);
    CHECK(lowered->resource_steps[0].kind == parser::ResourceStep::Kind::Alias);
    CHECK(lowered->resource_steps[0].name == "b");
    CHECK(lowered->resource_steps[0].source == "a");
    CHECK(lowered->resource_steps[0].position == 6);
    // `let a = 0;` is not a resource, so it releases `a`: after its statement.
    CHECK(lowered->resource_steps[1].kind == parser::ResourceStep::Kind::Unbind);
    CHECK(lowered->resource_steps[1].name == "a");
    CHECK(lowered->resource_steps[1].position == 7);
}

TEST_CASE("lower_script runs a resource call nested in an argument first, as a temporary",
          "[parser][lower][resource]") {
    // The REPL runs the inner call and passes its result; so does a compiled
    // program: the connection is bound to a name of the statement's own, before
    // it, and released after it.
    auto lowered = lower_resource_script(R"IBEX(
run(open("file:x"), "select 1");
t;
)IBEX");
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->preamble.size() == 2);
    const auto* opened = as_node<ir::ExternCallNode>(lowered->preamble[0].get());
    REQUIRE(opened != nullptr);
    CHECK(opened->callee() == "open");
    REQUIRE(lowered->preamble_binds[0].has_value());
    CHECK(lowered->preamble_binds[0]->resource);
    CHECK(lowered->preamble_binds[0]->hoisted);
    CHECK_FALSE(lowered->preamble_binds[1].has_value());
    const auto* used = as_node<ir::ExternCallNode>(lowered->preamble[1].get());
    REQUIRE(used != nullptr);
    const auto* connection = std::get_if<ir::ColumnRef>(&used->args()[0].node);
    REQUIRE(connection != nullptr);
    CHECK(connection->name == lowered->preamble_binds[0]->name);
    REQUIRE(lowered->resource_steps.size() == 1);
    CHECK(lowered->resource_steps[0].kind == parser::ResourceStep::Kind::Unbind);
    CHECK(lowered->resource_steps[0].name == connection->name);
}

TEST_CASE("lower_script runs a resource call in a table argument first, as a binding",
          "[parser][lower][resource]") {
    // `df` is a binding of the statement's own, so the query under the filter
    // runs before `put`, at the same statement, as a `let` would.
    auto lowered = lower_resource_script(R"IBEX(
let db = open("file:x");
put(db, load(db, "select 1")[filter x > 0], "t");
t;
)IBEX");
    REQUIRE(lowered.has_value());
    const parser::SharedBinding* df = nullptr;
    for (const auto& shared : lowered->shared_bindings) {
        if (shared.name.starts_with("__ibex_arg_")) {
            df = &shared;
        }
    }
    REQUIRE(df != nullptr);
    CHECK(df->position == 6);  // after the five declarations and `let db`
    const auto calls_load = [](const auto& self, const ir::Node& node) -> bool {
        if (const auto* call = as_node<ir::ExternCallNode>(&node);
            call != nullptr && call->callee() == "load") {
            return true;
        }
        return std::ranges::any_of(node.children(), [&](const auto& child) {
            return child != nullptr && self(self, *child);
        });
    };
    REQUIRE(df->plan != nullptr);
    CHECK(calls_load(calls_load, *df->plan));
    const auto* put_call = as_node<ir::ExternCallNode>(lowered->preamble.back().get());
    REQUIRE(put_call != nullptr);
    CHECK(put_call->callee() == "put");
    const auto* df_arg = std::get_if<ir::ColumnRef>(&put_call->args()[1].node);
    REQUIRE(df_arg != nullptr);
    CHECK(df_arg->name == df->name);
}

TEST_CASE("lower_script refuses a nested resource call that does not return a resource",
          "[parser][lower][resource]") {
    // A scalar from a call on a connection, passed as an argument, has nowhere to
    // go in a compiled program yet.
    auto lowered = lower_resource_script(R"IBEX(
let db = open("file:x");
put(db, Table { x = [1] }, run(db, "select 1"));
t;
)IBEX");
    REQUIRE_FALSE(lowered.has_value());
    CHECK(lowered.error().message.find("bind its result with `let`") != std::string::npos);
}

TEST_CASE("lower_script lets a program end in an effect, and lower() does not",
          "[parser][lower][resource]") {
    const char* source = R"IBEX(
extern fn write(df: DataFrame, path: String) -> Int from "writer.hpp";
write(Table { x = [1] }, "out");
)IBEX";
    auto program = require_parse(source);
    auto scripted = parser::lower_script(program);
    REQUIRE(scripted.has_value());
    CHECK(scripted->result == nullptr);
    CHECK(scripted->sinks.size() == 1);
    // A single plan needs a table to be.
    auto program_again = require_parse(source);
    REQUIRE_FALSE(parser::lower(program_again).has_value());

    // Nothing to do and nothing to give is still an error.
    auto empty = require_parse("let k = 1;\n");
    REQUIRE_FALSE(parser::lower_script(empty).has_value());
}

TEST_CASE("lower_script checks a resource fn body for calls without an answer",
          "[parser][lower][resource]") {
    // Both the earlier statement and the value of the body.
    auto lowered = lower_resource_script(R"IBEX(
fn digest(mutable db: Conn) -> DataFrame {
    let d = load(db, "select 1");
    d[select { lo = min(x) }, by g];
    d[select { hi = max(x) }, by g];
}
let db = open("file:x");
let s = digest(db);
s;
)IBEX");
    // An error, naming every call, not just the first.
    REQUIRE_FALSE(lowered.has_value());
    CHECK(lowered.error().no_answer);
    CHECK(lowered.error().message.starts_with("min(x) may have no answer"));
    CHECK(lowered.error().message.contains("or `default = panic`"));
    CHECK(lowered.error().message.find("\nmax(x) may have no answer") != std::string::npos);

    auto stated = lower_resource_script(R"IBEX(
fn digest(mutable db: Conn) -> DataFrame {
    let d = load(db, "select 1");
    d[select { lo = min(x, default = null) }, by g];
    d[select { hi = max(x, default = null) }, by g];
}
let db = open("file:x");
let s = digest(db);
s;
)IBEX");
    REQUIRE(stated.has_value());
}

TEST_CASE("lower_script lowers a resource fn as a function of the program",
          "[parser][lower][resource]") {
    auto lowered = lower_resource_script(R"IBEX(
fn load_all(mutable db: Conn, n: Int) -> DataFrame {
    load(db, "select 1");
}
fn open_named(uri: String) -> Conn {
    open(uri);
}
fn same(c: Conn) -> Conn {
    c;
}
fn count_rows(mutable db: Conn) -> Int {
    run(db, "select 1");
}
let db = open_named("file:x");
let kept = same(db);
let rows = load_all(kept, 3);
let n = count_rows(db);
rows;
)IBEX");
    REQUIRE(lowered.has_value());
    REQUIRE(lowered->functions.size() == 4);

    const auto function_named = [&](std::string_view name) -> const parser::FunctionPlan* {
        for (const auto& fn : lowered->functions) {
            if (fn->decl->name == name) {
                return fn.get();
            }
        }
        return nullptr;
    };
    // A table: the value is the plan of the last statement.
    const auto* table_fn = function_named("load_all");
    REQUIRE(table_fn != nullptr);
    CHECK(table_fn->body.result != nullptr);
    // A connection opened by a call, and one that is a name.
    const auto* opened = function_named("open_named");
    REQUIRE(opened != nullptr);
    REQUIRE(opened->body.return_call != nullptr);
    CHECK(as_node<ir::ExternCallNode>(opened->body.return_call.get())->callee() == "open");
    const auto* aliased = function_named("same");
    REQUIRE(aliased != nullptr);
    REQUIRE(aliased->body.return_expr.has_value());
    const auto* name = std::get_if<ir::ColumnRef>(&aliased->body.return_expr->node);
    REQUIRE(name != nullptr);
    CHECK(name->name == "c");
    // A scalar from a call on the connection.
    const auto* counted = function_named("count_rows");
    REQUIRE(counted != nullptr);
    CHECK(counted->body.return_call != nullptr);

    // In the program, a call of a function is a call of the program: a table
    // result is a binding at its statement, a connection or scalar a bound call.
    REQUIRE(lowered->preamble_binds.size() >= 3);
    std::vector<std::string> bound;
    for (const auto& bind : lowered->preamble_binds) {
        if (bind.has_value()) {
            bound.push_back(bind->name + (bind->resource ? "*" : ""));
        }
    }
    CHECK(std::ranges::find(bound, "db*") != bound.end());
    CHECK(std::ranges::find(bound, "n") != bound.end());
    const auto shared = std::ranges::find_if(
        lowered->shared_bindings, [](const auto& binding) { return binding.name == "rows"; });
    REQUIRE(shared != lowered->shared_bindings.end());
    const auto* call = as_node<ir::ExternCallNode>(shared->plan.get());
    REQUIRE(call != nullptr);
    CHECK(call->callee() == "load_all");
}

TEST_CASE("lower_script refuses what a function body cannot do yet", "[parser][lower][resource]") {
    SECTION("a scalar binding in the body") {
        auto lowered = lower_resource_script(R"IBEX(
fn f(mutable db: Conn) -> Int {
    let k = 5;
    run(db, "select 1");
}
let db = open("file:x");
let n = f(db);
t;
)IBEX");
        REQUIRE_FALSE(lowered.has_value());
        CHECK(lowered.error().message.find("scalar binding inside a function") !=
              std::string::npos);
    }
    SECTION("a value of the wrong kind") {
        auto lowered = lower_resource_script(R"IBEX(
fn f(mutable db: Conn) -> Conn {
    run(db, "select 1");
}
let db = open("file:x");
let c = f(db);
t;
)IBEX");
        REQUIRE_FALSE(lowered.has_value());
        CHECK(lowered.error().message.find("a call that returns a resource") != std::string::npos);
    }
}

TEST_CASE("lower_script binds a fitted model and reads it by name", "[parser][lower]") {
    auto program = require_parse(R"IBEX(
let m = t[model { y ~ x, method = ols }];
let c = coef(m);
let r2 = r_squared(m);
summary(m);
)IBEX");
    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    // The fit is a binding at its statement, whatever reads it, and `m` is the model.
    REQUIRE_FALSE(lowered->shared_bindings.empty());
    const auto fit = std::ranges::find_if(lowered->shared_bindings,
                                          [](const auto& binding) { return binding.name == "m"; });
    REQUIRE(fit != lowered->shared_bindings.end());
    CHECK(fit->plan->kind() == ir::NodeKind::Model);
    // An accessor of a table is a call on the name; of a scalar, a bound call.
    const auto coef_binding = std::ranges::find_if(
        lowered->shared_bindings, [](const auto& binding) { return binding.name == "c"; });
    REQUIRE(coef_binding != lowered->shared_bindings.end());
    const auto* coef_call = as_node<ir::ExternCallNode>(coef_binding->plan.get());
    REQUIRE(coef_call != nullptr);
    CHECK(coef_call->callee() == "coef");
    REQUIRE(lowered->preamble.size() == 1);
    REQUIRE(lowered->preamble_binds[0].has_value());
    CHECK(lowered->preamble_binds[0]->name == "r2");
    // The result reads the model too.
    const auto* result = as_node<ir::ExternCallNode>(lowered->result.get());
    REQUIRE(result != nullptr);
    CHECK(result->callee() == "summary");
}

TEST_CASE("lower_script refuses an accessor of something that is not a fitted model",
          "[parser][lower]") {
    auto program = require_parse("coef(t);\n");
    auto lowered = parser::lower_script(program);
    REQUIRE_FALSE(lowered.has_value());
    CHECK(lowered.error().message.find("name of a model") != std::string::npos);

    auto single = require_parse("let m = t[model { y ~ x, method = ols }];\nm;\n");
    REQUIRE_FALSE(parser::lower(single).has_value());
}

TEST_CASE("lower_script keeps a cheap repeated binding inlined", "[parser][lower]") {
    // A scan/filter chain is cheap to re-run and inlining preserves each
    // consumer's own selection pushdown, so it is not shared.
    auto program = require_parse(R"(
let flt = t[filter a > 0];
let lo = flt[filter b == 1];
let hi = flt[filter b == 2];
let result = lo join hi on b;
result;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    CHECK(lowered->shared_bindings.empty());
    std::size_t scans = 0;
    count_scans_of(*lowered->result, "t", scans);
    CHECK(scans == 2);
}

TEST_CASE("lower_script does not share a binding referenced once", "[parser][lower]") {
    auto program = require_parse(R"(
let agg = t[select { b, s = sum(a) }, by { b }];
let result = agg[filter b == 1];
result;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    CHECK(lowered->shared_bindings.empty());
}

TEST_CASE("lower_script does not share a rebound name", "[parser][lower]") {
    // `agg` is bound twice; name-keyed sharing cannot represent both versions,
    // so both stay inlined.
    auto program = require_parse(R"(
let agg = t[select { b, s = sum(a) }, by { b }];
let lo = agg[filter b == 1];
let agg = t[select { b, s = max(a, default = null) }, by { b }];
let hi = agg[filter b == 2];
let result = lo join hi on b suffix { "_lo", "_hi" };
result;
)");

    auto lowered = parser::lower_script(program);
    REQUIRE(lowered.has_value());
    CHECK(lowered->shared_bindings.empty());
    std::size_t scans = 0;
    count_scans_of(*lowered->result, "t", scans);
    CHECK(scans == 2);
}

TEST_CASE("Lower grouped aggregation to IR") {
    auto program = require_parse("df[select { symbol, total = sum(price) }, by symbol];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* agg = as_node<ir::AggregateNode>(result->get());
    REQUIRE(agg != nullptr);
    REQUIRE(agg->group_by().size() == 1);
    REQUIRE(agg->group_by()[0].name == "symbol");
    REQUIRE(agg->aggregations().size() == 1);
    REQUIRE(agg->aggregations()[0].alias == "total");
    REQUIRE(agg->aggregations()[0].column.name == "price");
    REQUIRE(agg->aggregations()[0].func == ir::AggFunc::Sum);
}

TEST_CASE("Lower grouped aggregation with null cleanup wrapper to IR") {
    auto program =
        require_parse("df[select { symbol, avg_price = mean(null_if_nan(price)) }, by symbol];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* agg = as_node<ir::AggregateNode>(result->get());
    REQUIRE(agg != nullptr);
    REQUIRE(agg->group_by().size() == 1);
    REQUIRE(agg->group_by()[0].name == "symbol");
    REQUIRE(agg->aggregations().size() == 1);
    REQUIRE(agg->aggregations()[0].alias == "avg_price");
    REQUIRE(agg->aggregations()[0].column.name == "_agg0");
    REQUIRE(agg->aggregations()[0].func == ir::AggFunc::Mean);

    REQUIRE(agg->children().size() == 1);
    // Canonicalize R20 inserts a column-pruning Project between the Aggregate
    // and the Update so the breaker scans only the columns it needs.
    const auto* proj = as_node<ir::ProjectNode>(agg->children()[0].get());
    REQUIRE(proj != nullptr);
    REQUIRE(proj->children().size() == 1);
    const auto* update = as_node<ir::UpdateNode>(proj->children()[0].get());
    REQUIRE(update != nullptr);
    REQUIRE(update->fields().size() == 1);
    REQUIRE(update->fields()[0].alias == "_agg0");
    const auto* call = std::get_if<ir::CallExpr>(&update->fields()[0].expr.node);
    REQUIRE(call != nullptr);
    REQUIRE(call->callee == "null_if_nan");
    REQUIRE(call->args.size() == 1);
    const auto* arg = std::get_if<ir::ColumnRef>(&call->args[0]->node);
    REQUIRE(arg != nullptr);
    REQUIRE(arg->name == "price");
}

TEST_CASE("Lower grouped aggregation with computed input to IR") {
    auto program =
        require_parse("df[select { symbol, avg_price = mean(price + fee) }, by symbol];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* agg = as_node<ir::AggregateNode>(result->get());
    REQUIRE(agg != nullptr);
    REQUIRE(agg->aggregations().size() == 1);
    REQUIRE(agg->aggregations()[0].alias == "avg_price");
    REQUIRE(agg->aggregations()[0].column.name == "_agg0");

    REQUIRE(agg->children().size() == 1);
    const auto* proj = as_node<ir::ProjectNode>(agg->children()[0].get());
    REQUIRE(proj != nullptr);
    REQUIRE(proj->children().size() == 1);
    const auto* update = as_node<ir::UpdateNode>(proj->children()[0].get());
    REQUIRE(update != nullptr);
    REQUIRE(update->fields().size() == 1);
    REQUIRE(update->fields()[0].alias == "_agg0");
    const auto* bin = std::get_if<ir::BinaryExpr>(&update->fields()[0].expr.node);
    REQUIRE(bin != nullptr);
    const auto* left = std::get_if<ir::ColumnRef>(&bin->left->node);
    const auto* right = std::get_if<ir::ColumnRef>(&bin->right->node);
    REQUIRE(left != nullptr);
    REQUIRE(right != nullptr);
    REQUIRE(left->name == "price");
    REQUIRE(right->name == "fee");
}

TEST_CASE("Lower grouped aggregation with compile-time map expansion to IR") {
    auto program = require_parse(R"(
let measures = ["price", "fee"];
df[select { symbol, map m in measures => `avg_${m}` = mean(get(m)) }, by symbol];
)");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* agg = as_node<ir::AggregateNode>(result->get());
    REQUIRE(agg != nullptr);
    REQUIRE(agg->group_by().size() == 1);
    REQUIRE(agg->group_by()[0].name == "symbol");
    REQUIRE(agg->aggregations().size() == 2);
    REQUIRE(agg->aggregations()[0].alias == "avg_price");
    REQUIRE(agg->aggregations()[0].column.name == "price");
    REQUIRE(agg->aggregations()[1].alias == "avg_fee");
    REQUIRE(agg->aggregations()[1].column.name == "fee");
}

TEST_CASE("Lower update with compile-time map expansion to IR") {
    auto program = require_parse(R"(
let cols = ["ask_price", "bid_price", "wap"];
df[update {
    map (i, a) in cols, (j, b) in cols where i > j => `${a}_${b}_imb` = (get(a) - get(b)) / (get(a) + get(b))
}];
)");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* update = as_node<ir::UpdateNode>(result->get());
    REQUIRE(update != nullptr);
    REQUIRE(update->fields().size() == 3);
    REQUIRE(update->fields()[0].alias == "bid_price_ask_price_imb");
    REQUIRE(update->fields()[1].alias == "wap_ask_price_imb");
    REQUIRE(update->fields()[2].alias == "wap_bid_price_imb");
}

TEST_CASE("Lower columns table call to IR") {
    auto program = require_parse("columns(df);");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* columns = as_node<ir::ColumnsNode>(result->get());
    REQUIRE(columns != nullptr);
    REQUIRE(columns->children().size() == 1);

    const auto* scan = as_node<ir::ScanNode>(columns->children()[0].get());
    REQUIRE(scan != nullptr);
    REQUIRE(scan->source_name() == "df");
}

TEST_CASE("Lower compile-time map from columns metadata table") {
    auto program = require_parse(R"(
let cols = columns(Table { ask_price = [101.0], bid_price = [99.0], wap = [100.0] });
df[update {
    map c in cols => `copy_${c}` = get(c)
}];
)");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* update = as_node<ir::UpdateNode>(result->get());
    REQUIRE(update != nullptr);
    REQUIRE(update->fields().size() == 3);
    REQUIRE(update->fields()[0].alias == "copy_ask_price");
    REQUIRE(update->fields()[1].alias == "copy_bid_price");
    REQUIRE(update->fields()[2].alias == "copy_wap");
}

TEST_CASE("Lower head to IR") {
    auto program = require_parse("df[order price desc, head 10];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    // Canonicalize R16 fuses Head(Order(x)) into TopK(..., First).
    const auto* topk = as_node<ir::TopKNode>(result->get());
    REQUIRE(topk != nullptr);
    REQUIRE(topk->count() == 10);
    REQUIRE(topk->group_by().empty());
    REQUIRE(topk->keep_mode() == ir::TopKNode::KeepMode::First);
    REQUIRE(topk->keys().size() == 1);
    REQUIRE(topk->keys()[0].name == "price");
    REQUIRE(topk->keys()[0].ascending == false);
}

TEST_CASE("Lower grouped head to IR") {
    auto program = require_parse("df[order score desc, head 3, by symbol];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* topk = as_node<ir::TopKNode>(result->get());
    REQUIRE(topk != nullptr);
    REQUIRE(topk->count() == 3);
    REQUIRE(topk->group_by().size() == 1);
    REQUIRE(topk->group_by()[0].name == "symbol");
    REQUIRE(topk->keep_mode() == ir::TopKNode::KeepMode::First);
}

TEST_CASE("Lower tail to IR") {
    auto program = require_parse("df[order price desc, tail 10];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* topk = as_node<ir::TopKNode>(result->get());
    REQUIRE(topk != nullptr);
    REQUIRE(topk->count() == 10);
    REQUIRE(topk->group_by().empty());
    REQUIRE(topk->keep_mode() == ir::TopKNode::KeepMode::Last);
    REQUIRE(topk->keys().size() == 1);
    REQUIRE(topk->keys()[0].name == "price");
    REQUIRE(topk->keys()[0].ascending == false);
}

TEST_CASE("Lower grouped tail to IR") {
    auto program = require_parse("df[order score desc, tail 3, by symbol];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* topk = as_node<ir::TopKNode>(result->get());
    REQUIRE(topk != nullptr);
    REQUIRE(topk->count() == 3);
    REQUIRE(topk->group_by().size() == 1);
    REQUIRE(topk->group_by()[0].name == "symbol");
    REQUIRE(topk->keep_mode() == ir::TopKNode::KeepMode::Last);
}

TEST_CASE("is_null() of an aggregate takes one argument") {
    for (const char* source : {"df[select { m = is_null(max(x), 1) }, by g];",
                               "df[resample 1m, select { m = is_null(max(x), 1) }];"}) {
        INFO(source);
        auto result = parser::lower(require_parse(source));
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message == "is_null expects exactly one positional argument");
    }
}

TEST_CASE("Lowering rejects nested aggregate input") {
    auto program = require_parse("df[select { symbol, bad = sum(mean(price)) }, by symbol];");
    auto result = parser::lower(program);
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message == "nested aggregate function calls are not allowed");
}

TEST_CASE("Lower update with by to IR") {
    auto program = require_parse("df[update { avg = price }, by symbol];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* update = as_node<ir::UpdateNode>(result->get());
    REQUIRE(update != nullptr);
    REQUIRE(update->fields().size() == 1);
    REQUIRE(update->fields()[0].alias == "avg");
    const auto* expr = std::get_if<ir::ColumnRef>(&update->fields()[0].expr.node);
    REQUIRE(expr != nullptr);
    REQUIRE(expr->name == "price");
    REQUIRE(update->group_by().size() == 1);
    REQUIRE(update->group_by()[0].name == "symbol");
}

TEST_CASE("Lower computed select without aggregation") {
    auto program = require_parse("df[select { x = price * price }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* project = as_node<ir::ProjectNode>(result->get());
    REQUIRE(project != nullptr);
    REQUIRE(project->columns().size() == 1);
    REQUIRE(project->columns()[0].name == "x");

    REQUIRE(project->children().size() == 1);
    const auto* update = as_node<ir::UpdateNode>(project->children()[0].get());
    REQUIRE(update != nullptr);
    REQUIRE(update->fields().size() == 1);
    REQUIRE(update->fields()[0].alias == "x");
}

TEST_CASE("Lower distinct to IR") {
    auto program = require_parse("df[distinct symbol];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* distinct = as_node<ir::DistinctNode>(result->get());
    REQUIRE(distinct != nullptr);
    REQUIRE(distinct->children().size() == 1);
    const auto* project = as_node<ir::ProjectNode>(distinct->children()[0].get());
    REQUIRE(project != nullptr);
    REQUIRE(project->columns().size() == 1);
    REQUIRE(project->columns()[0].name == "symbol");
}

TEST_CASE("Lower order to IR") {
    auto program = require_parse("df[order symbol];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* order = as_node<ir::OrderNode>(result->get());
    REQUIRE(order != nullptr);
    REQUIRE(order->keys().size() == 1);
    REQUIRE(order->keys()[0].name == "symbol");
    REQUIRE(order->keys()[0].ascending);
    REQUIRE(order->children().size() == 1);
    const auto* scan = as_node<ir::ScanNode>(order->children()[0].get());
    REQUIRE(scan != nullptr);
}

TEST_CASE("Lowering accepts computed group keys in select+by aggregate") {
    auto program = require_parse("df[select { n = count() }, by { yr = year(ts) }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());
}

TEST_CASE("Lowering rejects computed group keys in contexts without pre-update support") {
    // head/tail/update/resample don't yet inject the pre-update needed to
    // materialize a computed key. The error message hints at the workaround.
    auto program = require_parse("df[head 5, by { yr = year(ts) }];");
    auto result = parser::lower(program);
    REQUIRE_FALSE(result.has_value());
}

TEST_CASE("Lower rename to IR") {
    auto program = require_parse("df[rename { cost = price }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* rename = as_node<ir::RenameNode>(result->get());
    REQUIRE(rename != nullptr);
    REQUIRE(rename->renames().size() == 1);
    REQUIRE(rename->renames()[0].new_name == "cost");
    REQUIRE(rename->renames()[0].old_name == "price");
    REQUIRE(rename->children().size() == 1);
    const auto* scan = as_node<ir::ScanNode>(rename->children()[0].get());
    REQUIRE(scan != nullptr);
    REQUIRE(scan->source_name() == "df");
}

TEST_CASE("Lower schema ascription to AscribeNode") {
    auto program = require_parse("df as DataFrame<{ a: Int64, b: Float64 }>;");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* ascribe = as_node<ir::AscribeNode>(result->get());
    REQUIRE(ascribe != nullptr);
    REQUIRE(ascribe->schema().size() == 2);
    REQUIRE(ascribe->schema()[0].name == "a");
    REQUIRE(ascribe->schema()[0].type == ir::ColumnType::Int64);
    REQUIRE(ascribe->schema()[1].name == "b");
    REQUIRE(ascribe->schema()[1].type == ir::ColumnType::Float64);
    REQUIRE(ascribe->children().size() == 1);
    const auto* scan = as_node<ir::ScanNode>(ascribe->children()[0].get());
    REQUIRE(scan != nullptr);
    REQUIRE(scan->source_name() == "df");
}

TEST_CASE("Lower rejects an impossible ascription over a known input") {
    // A Table literal has a statically known schema, so an ascription it cannot
    // satisfy is a lower-time error rather than a deferred runtime check.
    SECTION("missing required column") {
        auto program = require_parse("Table { a = [1] } as DataFrame<{ salary: Int64 }>;");
        auto result = parser::lower(program);
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("salary") != std::string::npos);
    }
    SECTION("wrong column type") {
        auto program = require_parse("Table { a = [1] } as DataFrame<{ a: Float64 }>;");
        auto result = parser::lower(program);
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("Float64") != std::string::npos);
    }
    SECTION("an ascription allows but hides unlisted extra columns") {
        auto program = require_parse("Table { a = [1], b = [2.5] } as DataFrame<{ a: Int64 }>;");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());
        const auto schema = ir::infer_schema(**result);
        REQUIRE(schema.is_known());
        REQUIRE_FALSE(schema.is_open());
        REQUIRE(schema.find("a") != nullptr);
        REQUIRE(schema.find("b") == nullptr);
    }
    SECTION("a wildcard ascription allows extra columns") {
        auto program = require_parse("Table { a = [1], b = [2.5] } as DataFrame<{ a: Int64, * }>;");
        auto result = parser::lower(program);
        REQUIRE(result.has_value());
        const auto* ascribe = as_node<ir::AscribeNode>(result->get());
        REQUIRE(ascribe != nullptr);
        REQUIRE(ascribe->open());
    }
}

TEST_CASE("Lower `as { ... }` sugar desugars to a DataFrame ascription") {
    // `df` is an unknown source, so the static forbid-extras check is skipped;
    // this isolates the sugar's parse/lower behavior.
    SECTION("bare schema") {
        auto result = parser::lower(require_parse("df as { a: Int64, b: Float64 };"));
        REQUIRE(result.has_value());
        const auto* asc = as_node<ir::AscribeNode>(result->get());
        REQUIRE(asc != nullptr);
        REQUIRE(asc->schema().size() == 2);
        REQUIRE(asc->schema()[0].name == "a");
        REQUIRE(asc->schema()[0].type == ir::ColumnType::Int64);
        REQUIRE(asc->schema()[1].name == "b");
        REQUIRE_FALSE(asc->open());
    }
    SECTION("with wildcard") {
        auto result = parser::lower(require_parse("df as { a: Int64, * };"));
        REQUIRE(result.has_value());
        const auto* asc = as_node<ir::AscribeNode>(result->get());
        REQUIRE(asc != nullptr);
        REQUIRE(asc->open());
    }
}

TEST_CASE("Lower validates references against a declared reader return schema") {
    SECTION("missing column is rejected at lower time") {
        auto program = require_parse(
            "extern fn read_typed(p: String) -> DataFrame<{ a: Int64 }> from \"x.hpp\";\n"
            "read_typed(\"f\")[select { b }];");
        auto result = parser::lower(program);
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("b") != std::string::npos);
    }
    SECTION("a declared column lowers cleanly") {
        auto program = require_parse(
            "extern fn read_typed(p: String) -> DataFrame<{ a: Int64 }> from \"x.hpp\";\n"
            "read_typed(\"f\")[select { a }];");
        REQUIRE(parser::lower(program).has_value());
    }
    SECTION("a wildcard reader hides unlisted columns") {
        auto program = require_parse(
            "extern fn read_open(p: String) -> DataFrame<{ a: Int64, * }> from \"x.hpp\";\n"
            "read_open(\"f\")[select { b }];");
        auto result = parser::lower(program);
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("b") != std::string::npos);
    }
}

TEST_CASE("Lower rejects missing column references over a known schema") {
    // Column-only clause positions are validated at lower time when the input
    // schema is statically known (here, a Table literal).
    auto rejects = [](const char* src, const char* needle) {
        auto program = require_parse(src);
        auto result = parser::lower(program);
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find(needle) != std::string::npos);
    };
    rejects("Table { a = [1] }[select { b }];", "b");
    rejects("Table { a = [1] }[order { b }];", "b");
    rejects("Table { a = [1] }[rename { x = b }];", "b");
    rejects("Table { a = [1] }[select { a }, order { b }];", "b");
    rejects("(Table { a = [1], b = [2] } as { a: Int64 })[select { b }];", "b");
    rejects("(Table { a = [1], b = [2] } as { a: Int64, * })[select { b }];", "b");

    SECTION("valid references lower cleanly") {
        auto program = require_parse("Table { a = [1], b = [2] }[select { a }, order { a }];");
        REQUIRE(parser::lower(program).has_value());
    }
}

TEST_CASE("Lower rename with multiple renames") {
    auto program = require_parse("df[rename { cost = price, amount = qty }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* rename = as_node<ir::RenameNode>(result->get());
    REQUIRE(rename != nullptr);
    REQUIRE(rename->renames().size() == 2);
    REQUIRE(rename->renames()[0].new_name == "cost");
    REQUIRE(rename->renames()[0].old_name == "price");
    REQUIRE(rename->renames()[1].new_name == "amount");
    REQUIRE(rename->renames()[1].old_name == "qty");
}

TEST_CASE("Lower rejects rename target collisions and duplicate mappings") {
    for (const auto* source : {
             "Table { a = [1], b = [2] }[rename { b = a }];",
             "df[rename { x = a, x = b }];",
             "df[rename { x = a, y = a }];",
         }) {
        CAPTURE(source);
        auto program = require_parse(source);
        auto result = parser::lower(program);
        REQUIRE_FALSE(result.has_value());
    }
}

TEST_CASE("Lower treats a rename list simultaneously") {
    auto program = require_parse("Table { a = [1], b = [2] }[rename { b = a, a = b }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());
    const auto schema = ir::infer_schema(**result, {});
    REQUIRE(schema.is_known());
    REQUIRE(schema.fields().size() == 2);
    CHECK(schema.fields()[0].name == "b");
    CHECK(schema.fields()[1].name == "a");
}

TEST_CASE("Lower filter + order pipeline") {
    auto program = require_parse("df[filter price > 10, order { price asc }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    // Order is on top of filter
    const auto* order = as_node<ir::OrderNode>(result->get());
    REQUIRE(order != nullptr);
    REQUIRE(order->keys().size() == 1);
    REQUIRE(order->keys()[0].name == "price");
    REQUIRE(order->keys()[0].ascending);

    REQUIRE(order->children().size() == 1);
    const auto* filter = as_node<ir::FilterNode>(order->children()[0].get());
    REQUIRE(filter != nullptr);
}

TEST_CASE("Lower update without group-by") {
    auto program = require_parse("df[update { total = price * qty }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* update = as_node<ir::UpdateNode>(result->get());
    REQUIRE(update != nullptr);
    REQUIRE(update->fields().size() == 1);
    REQUIRE(update->fields()[0].alias == "total");
    REQUIRE(update->group_by().empty());
}

TEST_CASE("Lower join to IR") {
    auto program = require_parse("a join b on key;");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* join = as_node<ir::JoinNode>(result->get());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Inner);
    REQUIRE(join->keys().size() == 1);
    REQUIRE(join->keys()[0] == ir::JoinKey{"key", "key"});
    REQUIRE(join->children().size() == 2);
}

TEST_CASE("Lower mapped join keys to IR") {
    auto program = require_parse("a left join b on {left_id = right_id, tenant};");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* join = as_node<ir::JoinNode>(result->get());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Left);
    REQUIRE(join->keys() ==
            std::vector<ir::JoinKey>{{"left_id", "right_id"}, {"tenant", "tenant"}});
}

TEST_CASE("Lower left join to IR") {
    auto program = require_parse("a left join b on id;");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* join = as_node<ir::JoinNode>(result->get());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Left);
}

TEST_CASE("Lower right join to IR") {
    auto program = require_parse("a right join b on id;");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* join = as_node<ir::JoinNode>(result->get());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Right);
}

TEST_CASE("Lower outer join to IR") {
    auto program = require_parse("a outer join b on id;");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* join = as_node<ir::JoinNode>(result->get());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Outer);
}
TEST_CASE("Lower semi join to IR") {
    auto program = require_parse("a semi join b on id;");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* join = as_node<ir::JoinNode>(result->get());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Semi);
}

TEST_CASE("Lower anti join to IR") {
    auto program = require_parse("a anti join b on id;");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* join = as_node<ir::JoinNode>(result->get());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Anti);
}

TEST_CASE("Lower cross join to IR") {
    auto program = require_parse("a cross join b;");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* join = as_node<ir::JoinNode>(result->get());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Cross);
    REQUIRE(join->keys().empty());
}

TEST_CASE("Lower asof join to IR") {
    auto program = require_parse("a asof join b on {ts, symbol};");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* join = as_node<ir::JoinNode>(result->get());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Asof);
    REQUIRE(join->keys().size() == 2);
}

TEST_CASE("Lower select with multiple plain columns") {
    auto program = require_parse("df[select { price, symbol, qty }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* project = as_node<ir::ProjectNode>(result->get());
    REQUIRE(project != nullptr);
    REQUIRE(project->columns().size() == 3);
    REQUIRE(project->columns()[0].name == "price");
    REQUIRE(project->columns()[1].name == "symbol");
    REQUIRE(project->columns()[2].name == "qty");
}

TEST_CASE("Lower implicit select with plain columns") {
    auto program = require_parse("df[{ price, symbol, qty }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* project = as_node<ir::ProjectNode>(result->get());
    REQUIRE(project != nullptr);
    REQUIRE(project->columns().size() == 3);
    REQUIRE(project->columns()[0].name == "price");
    REQUIRE(project->columns()[1].name == "symbol");
    REQUIRE(project->columns()[2].name == "qty");
}

TEST_CASE("Lower order with multiple keys") {
    auto program = require_parse("df[order { symbol asc, price desc }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* order = as_node<ir::OrderNode>(result->get());
    REQUIRE(order != nullptr);
    REQUIRE(order->keys().size() == 2);
    REQUIRE(order->keys()[0].name == "symbol");
    REQUIRE(order->keys()[0].ascending);
    REQUIRE(order->keys()[1].name == "price");
    REQUIRE_FALSE(order->keys()[1].ascending);
}

TEST_CASE("Lower distinct with braces") {
    auto program = require_parse("df[distinct { a, b, c }];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* distinct = as_node<ir::DistinctNode>(result->get());
    REQUIRE(distinct != nullptr);
    REQUIRE(distinct->children().size() == 1);
    const auto* project = as_node<ir::ProjectNode>(distinct->children()[0].get());
    REQUIRE(project != nullptr);
    REQUIRE(project->columns().size() == 3);
}

TEST_CASE("Lower let-bound table reuse preserves full child pipeline") {
    auto program = require_parse(R"(
let enriched = trades[update { x = price * 2 }];
enriched[filter x > 10, select { x }];
)");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    // Canonicalize leaves the projection and filter unfused, so the shape is
    // Project(Filter(Update(Scan))).
    const auto* project = as_node<ir::ProjectNode>(result->get());
    REQUIRE(project != nullptr);
    REQUIRE(project->children().size() == 1);
    const auto* filter = as_node<ir::FilterNode>(project->children()[0].get());
    REQUIRE(filter != nullptr);
    REQUIRE(filter->children().size() == 1);

    const auto* update = as_node<ir::UpdateNode>(filter->children()[0].get());
    REQUIRE(update != nullptr);
    REQUIRE(update->children().size() == 1);
    REQUIRE(update->children()[0] != nullptr);

    const auto* scan = as_node<ir::ScanNode>(update->children()[0].get());
    REQUIRE(scan != nullptr);
    REQUIRE(scan->source_name() == "trades");
}

TEST_CASE("Lower stream expression with context-provided source and sink externs") {
    auto program = require_parse(R"(
Stream {
    source = udp::recv(9001),
    transform = [resample 1m, select { open = first(price) }],
    sink = ws::send(8080)
};
)");
    REQUIRE(program.statements.size() == 1);
    const auto* expr_stmt = std::get_if<parser::ExprStmt>(&program.statements[0]);
    REQUIRE(expr_stmt != nullptr);

    parser::LowerContext ctx;
    ctx.table_externs.insert("udp::recv");
    ctx.sink_externs.insert("ws::send");

    auto result = parser::lower_expr(*expr_stmt->expr, ctx);
    REQUIRE(result.has_value());
    const auto* stream = as_node<ir::StreamNode>(result->get());
    REQUIRE(stream != nullptr);
    REQUIRE(stream->source_callee() == "udp::recv");
    REQUIRE(stream->sink_callee() == "ws::send");
}

TEST_CASE("Lower stream source binds named arguments to declared positions") {
    // Named args are supplied out of order; they must bind to the declared
    // parameter order (brokers, topic, group, schema) in source_args.
    auto program = require_parse(R"(
extern fn feed(brokers: String, topic: String, group: String, schema: String)
    -> DataFrame from "x";
extern fn ws::send(df: DataFrame, port: Int) -> Int from "x";
Stream {
    source = feed(group = "g", brokers = "b", topic = "t", schema = "s"),
    transform = [select { x = price }],
    sink = ws::send(8080)
};
)");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());

    const auto* stream = as_node<ir::StreamNode>(result->get());
    REQUIRE(stream != nullptr);
    REQUIRE(stream->source_callee() == "feed");

    const auto& args = stream->source_args();
    REQUIRE(args.size() == 4);
    const std::array<std::string, 4> expected{"b", "t", "g", "s"};
    for (std::size_t i = 0; i < expected.size(); ++i) {
        const auto* lit = std::get_if<ir::Literal>(&args[i].node);
        REQUIRE(lit != nullptr);
        const auto* str = std::get_if<std::string>(&lit->value);
        REQUIRE(str != nullptr);
        REQUIRE(*str == expected[i]);
    }
}

namespace {

// Sources with a statically known schema: a correlated subquery has to name the
// columns it keeps, so it needs one (SPEC 5.7).
constexpr const char* kCorrelatedSources = R"(
let parts = Table { p_partkey = [1, 2], p_name = ["nut", "bolt"] };
let supply = Table { ps_partkey = [1, 1], ps_cost = [5.0, 3.0] };
)";

auto lower_source(const std::string& source) -> parser::LowerResult {
    auto program = require_parse(source.c_str());
    return parser::lower(program);
}

/// Every node of `root`, so a test can assert on what the plan does and does
/// not contain without depending on how canonicalize fused it.
void collect_kinds(const ir::Node& node, std::vector<ir::NodeKind>& out) {
    out.push_back(node.kind());
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            collect_kinds(*child, out);
        }
    }
}

auto find_join(const ir::Node& node) -> const ir::JoinNode* {
    if (const auto* join = dynamic_cast<const ir::JoinNode*>(&node)) {
        return join;
    }
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            if (const auto* found = find_join(*child)) {
                return found;
            }
        }
    }
    return nullptr;
}

}  // namespace

TEST_CASE("Lower keeps a row-count frame's size when a let is inlined") {
    // `Table(n)` holds its size in `row_count` and has no columns at all, so a
    // clone rebuilt from its COLUMNS is an empty frame. Whole-program lowering
    // inlines a `let` by cloning, which silently cost `let t = Table(3)` its
    // three rows -- the transpiled program printed none.
    //
    // Parity cannot catch this: its reference side lowers the same way, so both
    // engines lose the rows together and agree. It has to be checked here.
    auto result = lower_source(R"(
let scaffold = Table(3)[update { k = 7 }];
scaffold;
)");
    REQUIRE(result.has_value());

    const ir::ConstructNode* construct = nullptr;
    const auto find_construct = [&](auto&& self, const ir::Node& node) -> void {
        if (const auto* c = dynamic_cast<const ir::ConstructNode*>(&node)) {
            construct = c;
            return;
        }
        for (const auto& child : node.children()) {
            if (child != nullptr && construct == nullptr) {
                self(self, *child);
            }
        }
    };
    find_construct(find_construct, *result.value());
    REQUIRE(construct != nullptr);
    REQUIRE(construct->columns().empty());  // a row-count frame carries none
    REQUIRE(construct->row_count().has_value());
    const auto* count = std::get_if<ir::Literal>(&construct->row_count()->node);
    REQUIRE(count != nullptr);
    CHECK(std::get<std::int64_t>(count->value) == 3);
}

TEST_CASE("Lower inlines a shared binding referenced from several places") {
    // A `let` referenced twice and expensive enough to be worth materializing
    // is SHARED: `lower_script` hands the plan back separately and leaves every
    // reference as a `Scan(name)` for the batch executor to resolve through its
    // registry. Whole-program `lower()` has no registry and must return one
    // self-contained tree, so it splices the plan back in. It used to drop the
    // plan instead, and the emitter aborted on the dangling scan with
    // "ScanNode cannot be emitted".
    auto result = lower_source(R"(
let scaffold = Table(3)[update { k = 7 }];
(scaffold join scaffold on k)[select { n = count() }];
)");
    REQUIRE(result.has_value());

    std::size_t scans = 0;
    std::size_t constructs = 0;
    const auto count_kinds = [&](auto&& self, const ir::Node& node) -> void {
        if (node.kind() == ir::NodeKind::Scan) {
            ++scans;
        }
        if (node.kind() == ir::NodeKind::Construct) {
            ++constructs;
        }
        for (const auto& child : node.children()) {
            if (child != nullptr) {
                self(self, *child);
            }
        }
    };
    count_kinds(count_kinds, *result.value());
    // Nothing left for a registry to resolve, and both sides of the join have
    // their own copy of the frame.
    CHECK(scans == 0);
    CHECK(constructs == 2);
}

TEST_CASE("Lower refuses to inline a shared binding it cannot evaluate twice") {
    // Splicing gives every reference but one a clone, and a clone is a second
    // evaluation. The batch executor materializes a shared binding ONCE, so a
    // binding that draws fresh values per evaluation would answer differently
    // under the two engines. That is an error, not a silent divergence.
    auto result = lower_source(R"(
let noisy = Table(3)[update { k = rand_uniform() }];
(noisy join noisy on k)[select { n = count() }];
)");
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().message.find("noisy") != std::string::npos);
}

TEST_CASE("Lower decorrelates a scalar subquery into an aggregate plus a left join") {
    auto result = lower_source(std::string(kCorrelatedSources) +
                               R"(
parts[filter p_partkey == scalar(
    supply[filter ps_partkey == outer(p_partkey), select { m = min(ps_cost) }]
)];
)");
    REQUIRE(result.has_value());

    // The correlation is gone: what is left is ordinary relational algebra.
    std::vector<ir::NodeKind> kinds;
    collect_kinds(*result.value(), kinds);
    const auto has = [&](ir::NodeKind kind) {
        return std::ranges::find(kinds, kind) != kinds.end();
    };
    REQUIRE(has(ir::NodeKind::Join));
    REQUIRE(has(ir::NodeKind::Aggregate));

    // The subquery runs ONCE, as a grouped aggregate — never per outer row.
    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Left);
    // Each side keeps its own spelling of the key; the pair folds into one
    // output column. Renaming the inner key to the outer name instead would
    // make two captures sharing an outer column inexpressible.
    REQUIRE(join->keys() == std::vector<ir::JoinKey>{{"p_partkey", "ps_partkey", true}});
    REQUIRE(join->predicate() == std::nullopt);  // a theta join would be a nested loop

    // Right side: the aggregate itself, with no rename in between.
    REQUIRE(as_node<ir::RenameNode>(join->children()[1].get()) == nullptr);

    const auto* aggregate = as_node<ir::AggregateNode>(join->children()[1].get());
    REQUIRE(aggregate != nullptr);
    REQUIRE(aggregate->group_by().size() == 1);
    REQUIRE(aggregate->group_by()[0].name == "ps_partkey");
    REQUIRE(aggregate->aggregations().size() == 1);
    REQUIRE(aggregate->aggregations()[0].func == ir::AggFunc::Min);
    REQUIRE(aggregate->aggregations()[0].column.name == "ps_cost");
    REQUIRE(aggregate->aggregations()[0].alias == "__ibex_scalar_0");
}

TEST_CASE("Lower projects the subquery's generated column back off") {
    auto result = lower_source(std::string(kCorrelatedSources) +
                               R"(
parts[filter p_partkey == scalar(
    supply[filter ps_partkey == outer(p_partkey), select { m = min(ps_cost) }]
)];
)");
    REQUIRE(result.has_value());

    // A filter returns the rows it kept, not a wider table: the plan ends in a
    // projection back to the outer query's columns, with no trace of the
    // generated one. (The Project stays its own node; the physical planner is
    // what fuses it with the Filter below.)
    const auto* fused = as_node<ir::ProjectNode>(result->get());
    REQUIRE(fused != nullptr);
    std::vector<std::string> kept;
    for (const auto& column : fused->columns()) {
        kept.push_back(column.name);
    }
    REQUIRE(kept == std::vector<std::string>{"p_partkey", "p_name"});
}

TEST_CASE("Lower gives each scalar subquery in a filter its own generated column") {
    auto result = lower_source(std::string(kCorrelatedSources) +
                               R"(
parts[filter
    p_partkey == scalar(supply[filter ps_partkey == outer(p_partkey), select { a = min(ps_cost) }])
    && p_partkey != scalar(supply[filter ps_partkey == outer(p_partkey), select { b = max(ps_cost) }])
];
)");
    REQUIRE(result.has_value());

    std::vector<std::string> aliases;
    const auto walk = [&](auto&& self, const ir::Node& node) -> void {
        if (const auto* aggregate = dynamic_cast<const ir::AggregateNode*>(&node)) {
            for (const auto& spec : aggregate->aggregations()) {
                aliases.push_back(spec.alias);
            }
        }
        for (const auto& child : node.children()) {
            if (child != nullptr) {
                self(self, *child);
            }
        }
    };
    walk(walk, *result.value());
    std::ranges::sort(aliases);
    REQUIRE(aliases == std::vector<std::string>{"__ibex_scalar_0", "__ibex_scalar_1"});
}

TEST_CASE("Lower decorrelates two captures that share one outer column") {
    // `a == outer(x) && b == outer(x)` was rejected as a "duplicate capture":
    // decorrelation renamed each inner key to its outer name, and two columns
    // cannot both be named `p_partkey`. Carrying the pair on the join key
    // instead expresses it -- one `left` per key, repeated across keys.
    auto result = lower_source(R"(
let parts = Table { p_partkey = [1, 2] };
let supply = Table { ps_partkey = [1, 1], ps_suppkey = [1, 2], ps_cost = [5.0, 3.0] };
parts[filter p_partkey == scalar(
    supply[filter ps_partkey == outer(p_partkey) && ps_suppkey == outer(p_partkey),
           select { m = min(ps_cost) }]
)];
)");
    REQUIRE(result.has_value());

    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Left);
    // One outer column compared against two distinct inner ones.
    REQUIRE(join->keys() == std::vector<ir::JoinKey>{{"p_partkey", "ps_partkey", true},
                                                     {"p_partkey", "ps_suppkey", true}});
    REQUIRE(join->predicate() == std::nullopt);

    // Both captured columns are group keys: the subquery still runs once.
    const auto* aggregate = as_node<ir::AggregateNode>(join->children()[1].get());
    REQUIRE(aggregate != nullptr);
    std::vector<std::string> group_keys;
    for (const auto& key : aggregate->group_by()) {
        group_keys.push_back(key.name);
    }
    REQUIRE(group_keys == std::vector<std::string>{"ps_partkey", "ps_suppkey"});
}

TEST_CASE("Lower groups one inner column captured against two outer columns once") {
    // The mirror case: `a == outer(x) && a == outer(y)` is one group key
    // compared against two outer columns, and matches only where the two outer
    // values agree. Grouping by `a` twice would be a degenerate aggregate.
    auto result = lower_source(R"(
let parts = Table { p_partkey = [1, 2], p_altkey = [1, 3] };
let supply = Table { ps_partkey = [1, 1], ps_cost = [5.0, 3.0] };
parts[filter p_partkey == scalar(
    supply[filter ps_partkey == outer(p_partkey) && ps_partkey == outer(p_altkey),
           select { m = min(ps_cost) }]
)];
)");
    REQUIRE(result.has_value());

    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    REQUIRE(join->keys() == std::vector<ir::JoinKey>{{"p_partkey", "ps_partkey", true},
                                                     {"p_altkey", "ps_partkey", true}});

    const auto* aggregate = as_node<ir::AggregateNode>(join->children()[1].get());
    REQUIRE(aggregate != nullptr);
    REQUIRE(aggregate->group_by().size() == 1);
    REQUIRE(aggregate->group_by()[0].name == "ps_partkey");
}

TEST_CASE("Lower treats an exactly repeated capture as redundant, not an error") {
    auto result = lower_source(std::string(kCorrelatedSources) +
                               R"(
parts[filter p_partkey == scalar(
    supply[filter ps_partkey == outer(p_partkey) && ps_partkey == outer(p_partkey),
           select { m = min(ps_cost) }]
)];
)");
    REQUIRE(result.has_value());
    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    REQUIRE(join->keys() == std::vector<ir::JoinKey>{{"p_partkey", "ps_partkey", true}});
}

TEST_CASE("Lower avoids a generated name the enclosing query already uses") {
    auto result = lower_source(R"(
let parts = Table { p_partkey = [1, 2], __ibex_scalar_0 = [7, 8] };
let supply = Table { ps_partkey = [1, 1], ps_cost = [5.0, 3.0] };
parts[filter p_partkey == scalar(
    supply[filter ps_partkey == outer(p_partkey), select { m = min(ps_cost) }]
)];
)");
    REQUIRE(result.has_value());

    // The user's own __ibex_scalar_0 is kept, so the subquery had to land in
    // __ibex_scalar_1 instead of silently colliding with it.
    const auto* fused = as_node<ir::ProjectNode>(result->get());
    REQUIRE(fused != nullptr);
    std::vector<std::string> kept;
    for (const auto& column : fused->columns()) {
        kept.push_back(column.name);
    }
    REQUIRE(kept == std::vector<std::string>{"p_partkey", "__ibex_scalar_0"});

    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    const auto* aggregate = as_node<ir::AggregateNode>(join->children()[1].get());
    REQUIRE(aggregate != nullptr);
    REQUIRE(aggregate->aggregations()[0].alias == "__ibex_scalar_1");
}

TEST_CASE("Lower rejects unsupported correlated-subquery shapes") {
    const auto lower_filter = [](const std::string& predicate) {
        return lower_source(std::string(kCorrelatedSources) + "parts[filter " + predicate + "];");
    };
    const auto subquery = [](const char* capture, const char* projection) {
        return std::string("scalar(supply[filter ") + capture + ", select { " + projection + " }])";
    };

    SECTION("outer() outside a subquery") {
        auto result = lower_filter("p_partkey == outer(p_partkey)");
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("only valid inside a scalar") != std::string::npos);
    }
    SECTION("a capture must be an equality") {
        auto result = lower_filter("p_partkey == " +
                                   subquery("ps_partkey > outer(p_partkey)", "m = min(ps_cost)"));
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("must be an equality") != std::string::npos);
    }
    SECTION("the subquery must select exactly one column") {
        auto result =
            lower_filter("p_partkey == " + subquery("ps_partkey == outer(p_partkey)",
                                                    "m = min(ps_cost), n = max(ps_cost)"));
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("exactly one column") != std::string::npos);
    }
    SECTION("the selected column must be an aggregate") {
        auto result = lower_filter("p_partkey == " +
                                   subquery("ps_partkey == outer(p_partkey)", "m = ps_cost"));
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("must be an aggregate") != std::string::npos);
    }
    SECTION("the captured column must exist in the enclosing query") {
        auto result = lower_filter("p_partkey == " +
                                   subquery("ps_partkey == outer(nope)", "m = min(ps_cost)"));
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("outer(nope)") != std::string::npos);
    }
    SECTION("the subquery must be one whole side of the comparison") {
        auto result = lower_filter("p_partkey == 1 + " +
                                   subquery("ps_partkey == outer(p_partkey)", "m = min(ps_cost)"));
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("one whole side") != std::string::npos);
    }
    SECTION("a value over no rows that cannot be evaluated is refused") {
        // A key with no inner rows takes the selected expression's value over
        // no rows; `&&` over a null need not be null, so it is not guessed.
        auto result =
            lower_filter("true == " + subquery("ps_partkey == outer(p_partkey)",
                                               "b = min(ps_cost) > 0.0 && max(ps_cost) < 9.0"));
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("is not known") != std::string::npos);
    }
    SECTION("a subquery is not allowed outside a filter") {
        auto result =
            lower_source(std::string(kCorrelatedSources) + "parts[update { x = " +
                         subquery("ps_partkey == outer(p_partkey)", "m = min(ps_cost)") + " }];");
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("comparison in a filter") != std::string::npos);
    }
    SECTION("the enclosing query's schema must be known") {
        // `unknown` is a bare scan: no schema, so the columns to keep cannot be named.
        auto result =
            lower_source(std::string(kCorrelatedSources) + "unknown[filter p_partkey == " +
                         subquery("ps_partkey == outer(p_partkey)", "m = min(ps_cost)") + "];");
        REQUIRE_FALSE(result.has_value());
        REQUIRE(result.error().message.find("not statically known") != std::string::npos);
    }
}

TEST_CASE("Lower turns an exists conjunct into a semi join with no aggregate") {
    auto result = lower_source(std::string(kCorrelatedSources) + R"(
parts[filter p_name != "x" && exists(supply[filter ps_partkey == outer(p_partkey) && ps_cost > 4.0])];
)");
    REQUIRE(result.has_value());

    // A semi join keeps each outer row at most once: no aggregate, no
    // generated column, and so no projection back off.
    std::vector<ir::NodeKind> kinds;
    collect_kinds(*result.value(), kinds);
    REQUIRE(std::ranges::find(kinds, ir::NodeKind::Aggregate) == kinds.end());
    REQUIRE(as_node<ir::ProjectNode>(result->get()) == nullptr);

    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Semi);
    REQUIRE(join->keys() == std::vector<ir::JoinKey>{{"p_partkey", "ps_partkey"}});
    REQUIRE(join->predicate() == std::nullopt);
    // The outer-only term filters the outer side, the inner-only term the inner.
    REQUIRE(as_node<ir::FilterNode>(join->children()[0].get()) != nullptr);
    REQUIRE(as_node<ir::FilterNode>(join->children()[1].get()) != nullptr);
}

TEST_CASE("Lower turns a negated exists into an anti join") {
    auto result = lower_source(std::string(kCorrelatedSources) + R"(
parts[filter !exists(supply[filter ps_partkey == outer(p_partkey)])];
)");
    REQUIRE(result.has_value());
    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Anti);
    // No inner terms, so the inner side is the bare source.
    REQUIRE(as_node<ir::FilterNode>(join->children()[1].get()) == nullptr);
}

TEST_CASE("Lower accepts exists over an enclosing query of unknown schema") {
    // Unlike scalar(...), exists adds no column to project back off, so the
    // outer columns need not be nameable.
    auto result = lower_source(std::string(kCorrelatedSources) +
                               "unknown[filter exists(supply[filter ps_partkey == outer(k)])];");
    REQUIRE(result.has_value());
    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Semi);
}

TEST_CASE("Lower turns an exists inside a larger expression into a mark join") {
    auto result = lower_source(std::string(kCorrelatedSources) + R"(
parts[filter p_name == "nut" || exists(supply[filter ps_partkey == outer(p_partkey) && ps_cost > 4.0])];
)");
    REQUIRE(result.has_value());

    // A semi join would drop the "nut" rows with no supply; the term needs a
    // value per row. The mark is a count per inner key, left-joined on.
    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Left);
    REQUIRE(join->keys() == std::vector<ir::JoinKey>{{"p_partkey", "ps_partkey", true}});
    REQUIRE(join->predicate() == std::nullopt);
    const auto* aggregate = as_node<ir::AggregateNode>(join->children()[1].get());
    REQUIRE(aggregate != nullptr);
    REQUIRE(aggregate->group_by().size() == 1);
    REQUIRE(aggregate->group_by()[0].name == "ps_partkey");
    REQUIRE(aggregate->aggregations().size() == 1);
    REQUIRE(aggregate->aggregations()[0].func == ir::AggFunc::Count);
    REQUIRE(aggregate->aggregations()[0].alias == "__ibex_exists_0");

    // The mark is projected back off: a filter returns the rows it kept.
    const auto* project = as_node<ir::ProjectNode>(result->get());
    REQUIRE(project != nullptr);
    std::vector<std::string> kept;
    for (const auto& column : project->columns()) {
        kept.push_back(column.name);
    }
    REQUIRE(kept == std::vector<std::string>{"p_partkey", "p_name"});
}

TEST_CASE("Lower keeps a whole exists conjunct a semi join beside a mark join") {
    auto result = lower_source(std::string(kCorrelatedSources) + R"(
parts[filter exists(supply[filter ps_partkey == outer(p_partkey)])
    && (p_name == "nut" || !exists(supply[filter ps_partkey == outer(p_partkey) && ps_cost > 4.0]))];
)");
    REQUIRE(result.has_value());
    std::vector<ir::JoinKind> joins;
    const auto collect = [&](const auto& self, const ir::Node& node) -> void {
        if (const auto* join = dynamic_cast<const ir::JoinNode*>(&node)) {
            joins.push_back(join->kind());
        }
        for (const auto& child : node.children()) {
            if (child != nullptr) {
                self(self, *child);
            }
        }
    };
    collect(collect, *result.value());
    REQUIRE(std::ranges::count(joins, ir::JoinKind::Semi) == 1);
    REQUIRE(std::ranges::count(joins, ir::JoinKind::Left) == 1);
}

TEST_CASE("Lower rejects exists forms it cannot express as a semi join") {
    const auto lower_filter = [](const std::string& predicate) {
        return lower_source(std::string(kCorrelatedSources) + "parts[filter " + predicate + "];");
    };
    const auto rejects = [&](const std::string& predicate, const char* message) {
        auto result = lower_filter(predicate);
        REQUIRE_FALSE(result.has_value());
        INFO(result.error().message);
        CHECK(result.error().message.find(message) != std::string::npos);
    };

    SECTION("a select clause") {
        rejects("exists(supply[filter ps_partkey == outer(p_partkey), select { ps_cost }])",
                "no select clause");
    }
    SECTION("no capture") {
        rejects("exists(supply[filter ps_cost > 1.0])", "captures nothing");
    }
    SECTION("no filter at all") {
        rejects("exists(supply)", "expected a filtered table");
    }
    SECTION("a capture that is not an equality") {
        rejects("exists(supply[filter ps_partkey > outer(p_partkey)])", "must be an equality");
        rejects(
            "exists(supply[filter ps_partkey == outer(p_partkey) && ps_cost != outer(p_partkey)])",
            "must be an equality");
    }
    SECTION("a captured column the enclosing query lacks") {
        rejects("exists(supply[filter ps_partkey == outer(nope)])", "outer(nope)");
    }
    SECTION("inside a larger expression, sharing a term with scalar(...)") {
        rejects(
            "p_partkey > scalar(supply[filter ps_partkey == outer(p_partkey), select { m = "
            "min(ps_cost) }]) || exists(supply[filter ps_partkey == outer(p_partkey)])",
            "cannot share a filter term");
    }
    SECTION("inside a larger expression over an unknown schema") {
        auto result = lower_source(std::string(kCorrelatedSources) +
                                   "unknown[filter k > 1 || exists(supply[filter ps_partkey == "
                                   "outer(k)])];");
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().message.find("not statically known") != std::string::npos);
    }
    SECTION("outside a filter") {
        auto result = lower_source(std::string(kCorrelatedSources) +
                                   "parts[update { f = exists(supply[filter ps_partkey == "
                                   "outer(p_partkey)]) }];");
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().message.find("only supported in a filter") != std::string::npos);
    }
    SECTION("nested subqueries") {
        rejects(
            "exists(supply[filter ps_partkey == outer(p_partkey) && exists(parts[filter "
            "p_partkey == outer(ps_partkey)])])",
            "nested subqueries");
    }
}

TEST_CASE("Lower broadcasts an uncorrelated subquery with a cross join") {
    auto result = lower_source(std::string(kCorrelatedSources) +
                               R"(
parts[filter p_partkey == scalar(supply[select { m = min(ps_cost) }])];
)");
    REQUIRE(result.has_value());

    // No capture, so the subquery is one value for every row: an UNGROUPED
    // aggregate, cross-joined. A left join would need keys it does not have,
    // and a grouped aggregate could return more than one row and silently
    // multiply the outer rows.
    const auto* join = find_join(*result.value());
    REQUIRE(join != nullptr);
    REQUIRE(join->kind() == ir::JoinKind::Cross);
    REQUIRE(join->keys().empty());

    const auto* aggregate = as_node<ir::AggregateNode>(join->children()[1].get());
    REQUIRE(aggregate != nullptr);
    REQUIRE(aggregate->group_by().empty());
    REQUIRE(aggregate->aggregations().size() == 1);
    REQUIRE(aggregate->aggregations()[0].alias == "__ibex_scalar_0");

    // Still a filter, so still not a wider table.
    const auto* fused = as_node<ir::ProjectNode>(result->get());
    REQUIRE(fused != nullptr);
    std::vector<std::string> kept;
    for (const auto& column : fused->columns()) {
        kept.push_back(column.name);
    }
    REQUIRE(kept == std::vector<std::string>{"p_partkey", "p_name"});
}

TEST_CASE("Lower turns left(col) / right(col) into side-qualified column refs") {
    auto lowered = lower_source("a join b on left(ts) < right(ts);");
    REQUIRE(lowered.has_value());

    // The lowered plan is the join itself.
    const ir::Node* node = lowered.value().get();
    REQUIRE(node->kind() == ir::NodeKind::Join);
    const auto& join = static_cast<const ir::JoinNode&>(*node);
    REQUIRE(join.keys().empty());
    REQUIRE(join.predicate().has_value());

    const auto* compare = std::get_if<ir::CompareExpr>(&join.predicate()->node);
    REQUIRE(compare != nullptr);
    const auto* lhs = std::get_if<ir::ColumnRef>(&compare->left->node);
    REQUIRE(lhs != nullptr);
    CHECK(lhs->name == "ts");
    CHECK(lhs->side == ir::JoinSide::Left);
    const auto* rhs = std::get_if<ir::ColumnRef>(&compare->right->node);
    REQUIRE(rhs != nullptr);
    CHECK(rhs->name == "ts");
    CHECK(rhs->side == ir::JoinSide::Right);
}

TEST_CASE("Lower leaves an unqualified join-predicate reference unsided") {
    auto lowered = lower_source("a join b on lo < hi;");
    REQUIRE(lowered.has_value());
    const auto& join = static_cast<const ir::JoinNode&>(*lowered.value());
    const auto* compare = std::get_if<ir::CompareExpr>(&join.predicate()->node);
    REQUIRE(compare != nullptr);
    const auto* lhs = std::get_if<ir::ColumnRef>(&compare->left->node);
    REQUIRE(lhs != nullptr);
    CHECK(lhs->side == ir::JoinSide::Any);  // resolved against the inputs later
}

TEST_CASE("Lower rejects left(...) / right(...) outside a join predicate") {
    for (const char* source : {"t[filter left(a) > 1];", "t[select { x = right(a) }];",
                               "t[update { x = left(a) + 1 }];"}) {
        INFO(source);
        auto result = lower_source(source);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().message.find("only valid in a join predicate") != std::string::npos);
    }
}

TEST_CASE("Lower reuses identical scalar subqueries within a filter", "[lower][scalar_reuse]") {
    std::string subquery;
    SECTION("correlated") {
        subquery =
            "scalar(supply[filter ps_partkey == outer(p_partkey), select { m = min(ps_cost) }])";
    }
    SECTION("uncorrelated") {
        subquery = "scalar(supply[select { m = min(ps_cost) }])";
    }
    SECTION("joined inner table") {
        subquery =
            "scalar((supply join Table { key = [1, 2] } on { ps_partkey = key })"
            "[filter ps_partkey == outer(p_partkey), select { m = min(ps_cost) }])";
    }
    auto result = lower_source(std::string(kCorrelatedSources) + "parts[filter p_partkey < " +
                               subquery + " && (" + subquery + ") > p_partkey];");
    REQUIRE(result.has_value());
    std::vector<ir::NodeKind> kinds;
    collect_kinds(**result, kinds);
    REQUIRE(std::ranges::count(kinds, ir::NodeKind::Aggregate) == 1);
    REQUIRE(std::ranges::count(kinds, ir::NodeKind::Join) ==
            (subquery.find(" join ") == std::string::npos ? 1 : 2));
}

TEST_CASE("Lower does not reuse volatile scalar subqueries", "[lower][scalar_reuse]") {
    const std::string subquery =
        "scalar(supply[filter rand_uniform(0.0, 1.0) > 0.5, select { m = min(ps_cost) }])";
    auto result = lower_source(std::string(kCorrelatedSources) + "parts[filter p_partkey < " +
                               subquery + " && p_partkey < " + subquery + "];");
    REQUIRE(result.has_value());
    std::vector<ir::NodeKind> kinds;
    collect_kinds(**result, kinds);
    REQUIRE(std::ranges::count(kinds, ir::NodeKind::Aggregate) == 2);
}

TEST_CASE("Lower keeps different scalar subqueries independent", "[lower][scalar_reuse]") {
    const std::string first =
        "scalar(supply[filter ps_partkey == outer(p_partkey), select { m = min(ps_cost) }])";
    std::string second;
    SECTION("aggregate differs") {
        second =
            "scalar(supply[filter ps_partkey == outer(p_partkey), select { m = max(ps_cost) }])";
    }
    SECTION("local filter differs") {
        second =
            "scalar(supply[filter ps_partkey == outer(p_partkey) && ps_cost > 4.0, select { m = "
            "min(ps_cost) }])";
    }
    SECTION("capture differs") {
        second = "scalar(supply[filter ps_partkey == outer(other), select { m = min(ps_cost) }])";
    }
    auto result = lower_source(std::string(kCorrelatedSources) +
                               "parts[update { other = p_partkey + 1 }][filter p_partkey < " +
                               first + " && p_partkey < " + second + "];");
    REQUIRE(result.has_value());
    std::vector<ir::NodeKind> kinds;
    collect_kinds(**result, kinds);
    REQUIRE(std::ranges::count(kinds, ir::NodeKind::Aggregate) == 2);
}

TEST_CASE("Lower does not reuse scalar subqueries calling externs", "[lower][scalar_reuse]") {
    const std::string subquery =
        "scalar(supply[filter sample(ps_cost) > 0.5, select { m = min(ps_cost) }])";
    auto result = lower_source("extern fn sample(v: Float64) -> Float64 from \"sample.hpp\";\n" +
                               std::string(kCorrelatedSources) + "parts[filter p_partkey < " +
                               subquery + " && p_partkey < " + subquery + "];");
    REQUIRE(result.has_value());
    std::vector<ir::NodeKind> kinds;
    collect_kinds(**result, kinds);
    REQUIRE(std::ranges::count(kinds, ir::NodeKind::Aggregate) == 2);
}

TEST_CASE("Scalar subquery reuse is scoped to one filter", "[lower][scalar_reuse]") {
    const std::string q = "scalar(supply[select { m = min(ps_cost) }])";
    auto result = lower_source(std::string(kCorrelatedSources) + "parts[filter p_partkey < " + q +
                               "][filter p_partkey < " + q + "];");
    REQUIRE(result.has_value());
    std::vector<ir::NodeKind> kinds;
    collect_kinds(**result, kinds);
    REQUIRE(std::ranges::count(kinds, ir::NodeKind::Aggregate) == 2);
}

TEST_CASE("Lower a qualified call in a filter clause keeps the qualified callee") {
    // A column named like the namespace is in the frame; the callee must still
    // be the namespaced function, not the column. Parity cannot see this: both
    // sides lower through the same code, so assert on the IR.
    auto program = require_parse(
        "namespace geo { extern fn near(x: Int) -> Int from \"geo.hpp\"; }\n"
        "df[filter geo::near(geo) > 1];");
    auto result = parser::lower(program);
    REQUIRE(result.has_value());
    const auto* filter = as_node<ir::FilterNode>(result->get());
    REQUIRE(filter != nullptr);
    const auto* cmp = std::get_if<ibex::ir::CompareExpr>(&filter->predicate().node);
    REQUIRE(cmp != nullptr);
    const auto* call = std::get_if<ibex::ir::CallExpr>(&cmp->left->node);
    REQUIRE(call != nullptr);
    CHECK(call->callee == "geo::near");
    REQUIRE(call->args.size() == 1);
    const auto* arg = std::get_if<ibex::ir::ColumnRef>(&call->args[0]->node);
    REQUIRE(arg != nullptr);
    CHECK(arg->name == "geo");
}

TEST_CASE("duration literals lower to marked nanoseconds", "[lower][timestamp]") {
    auto program = require_parse("t[update { later = p + 5m }];");
    auto lowered = parser::lower(program);
    REQUIRE(lowered.has_value());
    const auto& update = static_cast<const ir::UpdateNode&>(**lowered);
    const auto& sum = std::get<ir::BinaryExpr>(update.fields().front().expr.node);
    const auto& literal = std::get<ir::Literal>(sum.right->node);
    CHECK(literal.duration);
    CHECK(std::get<std::int64_t>(literal.value) == 300'000'000'000);

    for (const char* source :
         {"t[update { k = p + 1mo }];", "t[update { k = p + 2y }];",
          "t[update { k = p + 99999999999w }];", "t[update { k = lag(x, 5m, default = null) }];",
          "t[update { k = lead(x, 1s, default = null) }];"}) {
        CAPTURE(source);
        CHECK_FALSE(parser::lower(require_parse(source)).has_value());
    }
}
