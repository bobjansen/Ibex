// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Poison through the operators that carry it (SPEC.md 7.1,
// step 1b.3): a poisoned value that is filtered or projected away does not
// fail the query; one that reaches the result does, with its own panic. Each
// case runs small (serial) and large (morsel-parallel and chunked), since
// those are different gathers and each must carry the poison.

#include <ibex/core/column.hpp>
#include <ibex/ir/builder.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/runtime/env.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/ops.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/poison_inject.hpp>
#include <ibex/runtime/table_compare.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <expected>
#include <optional>
#include <string>
#include <utility>
#include <vector>

using namespace ibex;

namespace {

auto run(const std::string& source, const runtime::TableRegistry& registry)
    -> std::expected<runtime::Table, std::string> {
    auto parsed = parser::parse(source);
    if (!parsed) {
        return std::unexpected(parsed.error().message);
    }
    auto lowered = parser::lower(*parsed);
    if (!lowered) {
        return std::unexpected(lowered.error().message);
    }
    return runtime::interpret(**lowered, registry);
}

// `t` with `x = 0..n-1` and `p = x`, where `p` is poisoned at `rows` by the
// panic "p at <row>" (a null plus the poison entry, as a carried field leaves
// it).
auto poisoned_table(std::size_t n, const std::vector<std::uint32_t>& rows) -> runtime::Table {
    Column<std::int64_t> x;
    Column<std::int64_t> p;
    for (std::size_t i = 0; i < n; ++i) {
        x.push_back(static_cast<std::int64_t>(i));
        p.push_back(static_cast<std::int64_t>(i));
    }
    runtime::ValidityBitmap valid(n, true);
    runtime::PoisonSet set;
    for (const auto row : rows) {
        valid.set(row, false);
        set.rows.push_back(row);
        set.sites.push_back(runtime::intern_panic_site("p at " + std::to_string(row)));
    }
    runtime::Table t;
    t.add_column("x", std::move(x));
    t.add_column("p", std::move(p));
    t.columns[1].validity =
        runtime::Nullness(std::move(valid), runtime::poison::make(std::move(set)));
    return t;
}

/// Sets `IBEX_CHUNK_ROWS` for a scope and restores whatever was there.
class ChunkGrainGuard {
   public:
    explicit ChunkGrainGuard(const std::string& grain) {
        if (const char* value = std::getenv("IBEX_CHUNK_ROWS"); value != nullptr) {
            saved_ = value;
        }
        runtime::set_env("IBEX_CHUNK_ROWS", grain);
    }
    ~ChunkGrainGuard() {
        if (saved_.has_value()) {
            runtime::set_env("IBEX_CHUNK_ROWS", *saved_);
        } else {
            runtime::unset_env("IBEX_CHUNK_ROWS");
        }
    }
    ChunkGrainGuard(const ChunkGrainGuard&) = delete;
    auto operator=(const ChunkGrainGuard&) -> ChunkGrainGuard& = delete;
    ChunkGrainGuard(ChunkGrainGuard&&) = delete;
    auto operator=(ChunkGrainGuard&&) -> ChunkGrainGuard& = delete;

   private:
    std::optional<std::string> saved_;
};

}  // namespace

TEST_CASE("a source's poison marks are local to one execution", "[poison][flow]") {
    auto parsed = parser::parse("t[filter p > 0][select { x }];");
    REQUIRE(parsed.has_value());
    auto plan = parser::lower(*parsed);
    REQUIRE(plan.has_value());
    const runtime::TableRegistry poisoned{{"t", poisoned_table(4, {2})}};
    const runtime::TableRegistry clean{{"t", poisoned_table(4, {})}};
    for (int pass = 0; pass < 2; ++pass) {
        auto failed = runtime::interpret(**plan, poisoned);
        REQUIRE_FALSE(failed.has_value());
        CHECK(failed.error() == "panic: p at 2");
        auto result = runtime::interpret(**plan, clean);
        REQUIRE(result.has_value());
        CHECK(result->rows() == 3);
        CHECK(result->columns.size() == 1);
    }
}

TEST_CASE("a bound table's poison is collected where a plan reads it even when unmarked",
          "[poison][flow]") {
    // A plan no pass marked (built here directly) is marked for the poison of
    // the tables it scans when it runs: `p` is read by the `distinct`, after
    // the filter has dropped its poisoned row, so nothing fails. Before, an
    // unmarked plan collected every poisoned column of a scan up front.
    ir::Builder builder;
    auto filter = builder.filter(ir::Expr{
        .node = ir::CompareExpr{
            .op = ir::CompareOp::Gt,
            .left = ir::ExprPtr(ir::Expr{.node = ir::ColumnRef{.name = "x"}}),
            .right = ir::ExprPtr(ir::Expr{.node = ir::Literal{.value = std::int64_t{2}}})}});
    filter->add_child(builder.scan("t"));
    auto distinct = builder.distinct();
    distinct->add_child(std::move(filter));
    const runtime::TableRegistry poisoned{{"t", poisoned_table(4, {2})}};
    auto result = runtime::interpret(*distinct, poisoned);
    REQUIRE(result.has_value());
    CHECK(result->rows() == 1);
    // A row the filter keeps fails at the `distinct`, which reads it.
    const runtime::TableRegistry kept{{"t", poisoned_table(4, {3})}};
    auto failed = runtime::interpret(*distinct, kept);
    REQUIRE_FALSE(failed.has_value());
    CHECK(failed.error() == "panic: p at 3");
}

TEST_CASE("poison is carried through filter, select, rename and update", "[poison][flow]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{3'000'000});
    const std::uint32_t a = 3;
    const std::uint32_t b = n == 10 ? 7 : 2'500'001;
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {a, b}));
    const auto x_is = [](std::uint32_t row) { return "x == " + std::to_string(row); };
    INFO("rows: " << n);

    SECTION("a filter that drops every poisoned row succeeds") {
        auto out = run("t[filter !(" + x_is(a) + ") && !(" + x_is(b) + ")];", registry);
        REQUIRE(out.has_value());
        CHECK(out->rows() == n - 2);
    }
    SECTION("a filter that keeps one reports it") {
        auto out = run("t[filter x > " + std::to_string(a) + "];", registry);
        REQUIRE_FALSE(out.has_value());
        CHECK(out.error() == "panic: p at " + std::to_string(b));
    }
    SECTION("the first poisoned row in result order is reported") {
        auto out = run("t[filter x >= 0];", registry);
        REQUIRE_FALSE(out.has_value());
        CHECK(out.error() == "panic: p at " + std::to_string(a));
    }
    SECTION("projecting the column away succeeds") {
        auto out = run("t[select { x }];", registry);
        REQUIRE(out.has_value());
        CHECK(out->rows() == n);
    }
    SECTION("a rename keeps it") {
        auto out = run("t[rename { q = p }];", registry);
        REQUIRE_FALSE(out.has_value());
        CHECK(out.error() == "panic: p at " + std::to_string(a));
    }
    SECTION("arithmetic and comparisons pass it on to the field that reads it") {
        auto kept = run("t[update { y = p * 2 + x, z = p > 1 }][select { x, y, z }];", registry);
        REQUIRE_FALSE(kept.has_value());
        CHECK(kept.error() == "panic: p at " + std::to_string(a));
        auto dropped = run("t[update { y = p * 2 + x }][filter !(" + x_is(a) + ") && !(" + x_is(b) +
                               ")][select { y }];",
                           registry);
        REQUIRE(dropped.has_value());
        CHECK(dropped->rows() == n - 2);
        // A null-propagating call passes it on (P1). The runtime marks the
        // plan again from the poison of the tables it scans, so a source's
        // poison carries like a `panic` field's.
        auto called = run("t[update { y = abs(p) }][select { x }];", registry);
        REQUIRE(called.has_value());
        auto called_kept = run("t[update { y = abs(p) }][select { y }];", registry);
        REQUIRE_FALSE(called_kept.has_value());
        CHECK(called_kept.error() == "panic: p at " + std::to_string(a));
    }
    SECTION("null-inspecting calls decide from the poison of what they read") {
        // coalesce: a poisoned first argument poisons the row; one after a
        // value is never reached.
        auto first = run("t[update { y = coalesce(p, x) }][select { y }];", registry);
        REQUIRE_FALSE(first.has_value());
        CHECK(first.error() == "panic: p at " + std::to_string(a));
        auto after = run("t[update { y = coalesce(x, p) }][select { y }];", registry);
        REQUIRE(after.has_value());
        auto filled = run("t[update { y = fill_null(p, 0) }][select { y }];", registry);
        REQUIRE_FALSE(filled.has_value());
        CHECK(filled.error() == "panic: p at " + std::to_string(a));
        // Whether a poisoned value is null is unknown.
        auto tested = run("t[update { y = is_null(p) }][select { y }];", registry);
        REQUIRE_FALSE(tested.has_value());
        auto dropped = run("t[update { y = is_null(p) }][filter !(" + x_is(a) + ") && !(" +
                               x_is(b) + ")][select { y }];",
                           registry);
        REQUIRE(dropped.has_value());
        // case: a poisoned condition poisons the row; a poisoned value only
        // where its arm is taken.
        auto condition =
            run("t[update { y = case { p > 100 => 1, else => 0 } }][select { y }];", registry);
        REQUIRE_FALSE(condition.has_value());
        CHECK(condition.error() == "panic: p at " + std::to_string(a));
        auto untaken =
            run("t[update { y = case { x >= 0 => x, else => p } }][select { y }];", registry);
        REQUIRE(untaken.has_value());
        auto taken = run("t[update { y = case { x == " + std::to_string(b) +
                             " => p, else => x } }][select { y }];",
                         registry);
        REQUIRE_FALSE(taken.has_value());
        CHECK(taken.error() == "panic: p at " + std::to_string(b));
        // Nested under arithmetic, the same rules apply inside out: the
        // coalesce never reaches p, so the sum is never poisoned...
        auto nested = run("t[update { y = coalesce(x, p) + 1 }][select { y }];", registry);
        REQUIRE(nested.has_value());
        // ...while a poisoned first argument poisons the sum.
        auto nested_first = run("t[update { y = coalesce(p, x) + 1 }][select { y }];", registry);
        REQUIRE_FALSE(nested_first.has_value());
        CHECK(nested_first.error() == "panic: p at " + std::to_string(a));
    }
    SECTION("an update that does not read it keeps it, and a later filter drops it") {
        auto kept = run("t[update { y = x + 1 }];", registry);
        REQUIRE_FALSE(kept.has_value());
        auto dropped = run("t[update { y = x + 1 }][filter !(" + x_is(a) + ") && !(" + x_is(b) +
                               ")][select { y }];",
                           registry);
        REQUIRE(dropped.has_value());
        CHECK(dropped->rows() == n - 2);
    }
}

TEST_CASE("a panic in an update is carried to a later filter", "[poison][flow][panic]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{3'000'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    INFO("rows: " << n);
    const std::string update = "t[update { r = case { x == 4 => panic(\"x is 4\"), else => x } }]";

    auto dropped = run(update + "[filter x != 4];", registry);
    REQUIRE(dropped.has_value());
    CHECK(dropped->rows() == n - 1);

    auto kept = run(update + "[filter x != 5];", registry);
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: x is 4");

    auto projected = run(update + "[select { x }];", registry);
    REQUIRE(projected.has_value());

    // A field that overwrites the column it reads carries too: it reads the
    // input column, not itself.
    auto overwrite =
        run("t[update { p = case { x == 4 => panic(\"x is 4\"), else => p } }][filter x != 4];",
            registry);
    REQUIRE(overwrite.has_value());
    CHECK(overwrite->rows() == n - 1);

    // Arithmetic and comparisons pass `r`'s poison on (rule P1), so the
    // reading field is poisoned at the same row, and the filter drops it.
    auto read = run(update + "[update { s = r + 1 }][filter x != 4][select { s }];", registry);
    REQUIRE(read.has_value());
    CHECK(read->rows() == n - 1);
    auto read_kept = run(update + "[update { s = r * 2 > 3 }][select { s }];", registry);
    REQUIRE_FALSE(read_kept.has_value());
    CHECK(read_kept.error() == "panic: x is 4");

    // `false && p` is false and `true || p` is true: not poisoned (rule P2).
    auto decided = run(update +
                           "[update { s = r > 0 && x > 100, u = r > 0 || x >= 0 }]"
                           "[select { s, u }];",
                       registry);
    REQUIRE(decided.has_value());
    auto undecided = run(update + "[update { s = r > 0 || x > 100 }][select { s }];", registry);
    REQUIRE_FALSE(undecided.has_value());
    CHECK(undecided.error() == "panic: x is 4");

    // A null-propagating call passes it on too (rule P1).
    auto called = run(update + "[update { s = abs(r) }][filter x != 4][select { s }];", registry);
    REQUIRE(called.has_value());
    // A window function does not yet, so `r` is collected where it is
    // computed, filtered row or not.
    auto windowed =
        run(update + "[update { s = cumsum(r) }][filter x != 4][select { s }];", registry);
    REQUIRE_FALSE(windowed.has_value());
    CHECK(windowed.error() == "panic: x is 4");
}

TEST_CASE("a filter keeps a row whose predicate is poisoned, as a poisoned row",
          "[poison][flow][filter]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{300'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    INFO("rows: " << n);
    // The predicate panics at x == 4 and x == 7 and keeps x > 2 elsewhere.
    const std::string filtered =
        "t[filter case { x == 4 => panic(\"x is 4\"), x == 7 => panic(\"x is 7\"), "
        "else => x > 2 }]";

    auto kept = run(filtered + ";", registry);
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: x is 4");

    // A later filter that drops the poisoned rows drops their poison.
    auto dropped = run(filtered + "[filter x != 4 && x != 7];", registry);
    REQUIRE(dropped.has_value());
    CHECK(dropped->rows() == n - 5);
    CHECK(dropped->columns.size() == 2);

    // One that keeps one of them fails with that row's panic.
    auto one = run(filtered + "[filter x != 4];", registry);
    REQUIRE_FALSE(one.has_value());
    CHECK(one.error() == "panic: x is 7");

    // Projections, renames, sorts and row-local updates carry the row's
    // poison to the filter that drops it.
    auto through = run(filtered +
                           "[select { x }][rename { z = x }][order { z desc }]"
                           "[update { w = z * 2 }][filter w != 8 && w != 14][select { w }];",
                       registry);
    REQUIRE(through.has_value());
    CHECK(through->rows() == n - 5);
    CHECK(through->columns.size() == 1);

    // Anything else collects it: an aggregate reads every row.
    auto counted = run(filtered + "[select { c = count() }];", registry);
    REQUIRE_FALSE(counted.has_value());
    CHECK(counted.error() == "panic: x is 4");
}

TEST_CASE("a kept row's poison moves with it across morsels and chunks", "[poison][flow][filter]") {
    // Rows far from the first morsel, so a slice, gather or concatenation
    // that loses or misplaces the row state changes the answer.
    const std::size_t n = 300'000;
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    const std::string a = std::to_string((n / 2) + 1);
    const std::string b = std::to_string(n - 3);
    const std::string filtered = "t[filter case { x == " + a + " => panic(\"at " + a +
                                 "\"), x == " + b + " => panic(\"at " + b + "\"), else => x > 2 }]";

    auto dropped = run(filtered + "[update { w = x + 1 }][filter x != " + a + " && x != " + b +
                           "][select { s = sum(w) }];",
                       registry);
    REQUIRE(dropped.has_value());

    // The first kept poisoned row, in row order, is the one collected.
    auto both = run(filtered + "[update { w = x + 1 }];", registry);
    REQUIRE_FALSE(both.has_value());
    CHECK(both.error() == "panic: at " + a);
    auto later = run(filtered + "[filter x != " + a + "][select { x }];", registry);
    REQUIRE_FALSE(later.has_value());
    CHECK(later.error() == "panic: at " + b);

    // A tail keeps only the last rows: the earlier poisoned row is gone.
    auto tail = run(filtered + "[tail 5];", registry);
    REQUIRE_FALSE(tail.has_value());
    CHECK(tail.error() == "panic: at " + b);
    auto past = run(filtered + "[tail 2];", registry);
    REQUIRE(past.has_value());
    CHECK(past->rows() == 2);

    // A sort moves them with their rows: descending, the later one comes first.
    auto sorted = run(filtered + "[order { x desc }][select { x, y = x }];", registry);
    REQUIRE_FALSE(sorted.has_value());
    CHECK(sorted.error() == "panic: at " + b);
}

TEST_CASE("a poison filter streams every morsel of clean chunks", "[poison][flow][filter]") {
    // Filtering out row zero makes the first output chunk shorter. Filtering
    // the whole table then rechunking it would give a full first chunk.
    const ChunkGrainGuard grain("8192");
    const runtime::TableRegistry registry{{"t", poisoned_table(16387, {16385})}};
    auto parsed = parser::parse("t[filter p > 0 && x != 16385];");
    REQUIRE(parsed.has_value());
    auto plan = parser::lower(*parsed);
    REQUIRE(plan.has_value());
    runtime::ParallelPipelineStats stats;
    runtime::ExecutionContext exec;
    exec.parallel_threads = 3;
    exec.parallel_min_rows = 1;
    exec.parallel_grain = 64;  // 128 morsels per clean chunk
    exec.parallel_stats = &stats;
    std::vector<std::size_t> sizes;
    std::int64_t next = 1;
    auto result = runtime::interpret_chunks(
        **plan, registry, nullptr, nullptr, exec,
        [&](runtime::Table table) -> std::expected<void, std::string> {
            sizes.push_back(table.rows());
            for (const auto value : std::get<Column<std::int64_t>>(*table.columns.front().column)) {
                if (next == 16385) {
                    ++next;
                }
                if (value != next++) {
                    return std::unexpected("missing or reordered row");
                }
            }
            return {};
        });
    if (!result) {
        FAIL(result.error());
    }
    CHECK(next == 16387);
    CHECK(sizes == std::vector<std::size_t>{8191, 8192, 2});
    if (runtime::process_worker_pool().size() >= 3) {
        CHECK(stats.two_phase_filters.load() == 2);
    }
}

TEST_CASE("a poison path calls a whole-column extern once", "[poison][flow][extern]") {
    const runtime::TableRegistry registry{{"t", poisoned_table(12, {})}};
    std::atomic<std::size_t> calls{0};
    runtime::ExternRegistry externs;
    externs.register_column(
        "position", runtime::ScalarKind::Int,
        [&](const runtime::ExternArgs&,
            std::size_t rows) -> std::expected<runtime::ExternColumn, std::string> {
            ++calls;
            Column<std::int64_t> out;
            for (std::size_t i = 0; i < rows; ++i) {
                out.push_back(static_cast<std::int64_t>(i));
            }
            return runtime::ExternColumn{.column = std::move(out), .validity = {}};
        });
    const auto lower = [&](const std::string& query) {
        auto parsed = parser::parse(
            R"(extern fn position(x: Series<Int>) -> Series<Int> from "test.hpp";)" + query);
        REQUIRE(parsed.has_value());
        auto plan = parser::lower(*parsed);
        REQUIRE(plan.has_value());
        return std::move(*plan);
    };
    SECTION("a filter must not restart positions at chunk boundaries") {
        const ChunkGrainGuard grain("3");
        const auto plan =
            lower(R"(t[filter position(x) == 0 && coalesce(p, panic("missing")) >= 0];)");
        auto result = runtime::interpret(*plan, registry, nullptr, &externs, nullptr);
        if (!result) {
            FAIL(result.error());
        }
        CHECK(result->rows() == 1);
    }
    SECTION("a reached field panic must not replay the guard") {
        auto plan = lower(
            R"(t[where position(x) == 0 update { y = case { x == 0 => panic("first"), else => x } }];)");
        // The planner currently collects for an unknown guard. Exercise the
        // runtime contract directly with a carrying field so a retry is possible.
        REQUIRE(plan->kind() == ir::NodeKind::Update);
        ir::node_cast<ir::UpdateNode>(*plan).mutable_fields().front().carry_poison = true;
        auto result = runtime::interpret(*plan, registry, nullptr, &externs, nullptr);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error() == "panic: first");
    }
    CHECK(calls.load() == 1);
}

TEST_CASE("a streamed poison filter finds poison in a late chunk", "[poison][flow][filter]") {
    // Small source chunks: the poison filter streams them, filtering each with
    // the ordinary kernel until one carries poison or row state.
    const ChunkGrainGuard grain("1000");

    const std::size_t n = 50'000;
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {40'000}));

    // A poisoned column: the row is kept, poisoned, and reaches the result.
    auto kept = run("t[filter p > 10][select { x }];", registry);
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: p at 40000");
    auto dropped = run("t[filter p > 10][filter x != 40000][select { x }];", registry);
    REQUIRE(dropped.has_value());
    CHECK(dropped->rows() == n - 12);

    // Row state from a filter below reaches a filter that reads no poison.
    const std::string late = "t[filter case { x == 40000 => panic(\"late\"), else => x > 2 }]";
    auto carried = run(late + "[filter x > 5][select { x }];", registry);
    REQUIRE_FALSE(carried.has_value());
    CHECK(carried.error() == "panic: late");
    auto gone = run(late + "[filter x > 5][filter x != 40000][select { x }];", registry);
    REQUIRE(gone.has_value());
    CHECK(gone->rows() == n - 7);
}

TEST_CASE("a panic nested in a field poisons only where it is reached", "[poison][flow][panic]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{300'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    INFO("rows: " << n);
    const std::string arm = "case { x == 4 => panic(\"x is 4\"), else => x }";

    // `false && panic` is false (rule P2), so a guard decides the row.
    auto guarded = run("t[filter x != 4 && " + arm + " > 0];", registry);
    REQUIRE(guarded.has_value());
    CHECK(guarded->rows() == n - 2);
    auto guarded_update =
        run("t[update { y = x != 4 && " + arm + " > 0 }][select { y }];", registry);
    REQUIRE(guarded_update.has_value());

    // Under arithmetic the panic poisons its row (rule P1), which a filter drops.
    auto summed = run("t[update { y = " + arm + " + 1 }][filter x != 4][select { y }];", registry);
    REQUIRE(summed.has_value());
    CHECK(summed->rows() == n - 1);
    auto summed_kept = run("t[update { y = " + arm + " + 1 }][select { y }];", registry);
    REQUIRE_FALSE(summed_kept.has_value());
    CHECK(summed_kept.error() == "panic: x is 4");

    // A coalesce stops at its first value.
    auto coalesced =
        run("t[update { y = coalesce(x, panic(\"never\")) + 1 }][select { y }];", registry);
    REQUIRE(coalesced.has_value());
}

TEST_CASE("a poisoned row poisons its group's aggregate", "[poison][flow][aggregate]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{3'000'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    INFO("rows: " << n);
    // Group g = x % 2; the panic poisons x == 4, in group 0.
    const std::string grouped =
        "t[update { g = x % 2, r = case { x == 4 => panic(\"x is 4\"), else => x } }]"
        "[select { s = sum(r), m = max(x), c = count(r), k = count() }, by g]";
    const std::string odd_max = std::to_string(n % 2 == 0 ? n - 1 : n - 2);
    const std::string even_max = std::to_string(n % 2 == 0 ? n - 2 : n - 1);

    // The odd group holds no poisoned row: kept alone, it succeeds.
    auto odd = run(grouped + "[filter m == " + odd_max + "];", registry);
    REQUIRE(odd.has_value());
    CHECK(odd->rows() == 1);
    // The even group's sum and count(r) are poisoned.
    auto even = run(grouped + "[filter m == " + even_max + "];", registry);
    REQUIRE_FALSE(even.has_value());
    CHECK(even.error() == "panic: x is 4");
    // count() and max(x) do not read r: projecting the rest away succeeds.
    auto unread = run(grouped + "[select { g, m, k }];", registry);
    REQUIRE(unread.has_value());
    CHECK(unread->rows() == 2);

    // With no `by`, the one group is poisoned.
    auto global =
        run("t[update { r = case { x == 4 => panic(\"x is 4\"), else => x } }]"
            "[select { s = sum(r) }];",
            registry);
    REQUIRE_FALSE(global.has_value());
    CHECK(global.error() == "panic: x is 4");

    // A poisoned key decides the groups: collected.
    auto keyed =
        run("t[update { r = case { x == 4 => panic(\"x is 4\"), else => x % 3 } }]"
            "[select { k = count() }, by r];",
            registry);
    REQUIRE_FALSE(keyed.has_value());
    CHECK(keyed.error() == "panic: x is 4");
}

TEST_CASE("a poisoned group key is carried, whatever reads the results",
          "[poison][flow][aggregate]") {
    // The poisoned key is near the end, far from the first chunk, so a
    // streamed aggregate must set its row aside and expand it afterwards.
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{3'000'000});
    const auto row = static_cast<std::uint32_t>(n - 5);  // odd: g == 1
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {row}));
    INFO("rows: " << n);
    const std::string message = "panic: p at " + std::to_string(row);
    // k = p % 4 is unknown for the poisoned row; g = x % 2 is known.
    const std::string grouped =
        "t[update { k = p % 4, g = x % 2 }][select { c = count(), s = sum(x) }, by { k, g }]";

    // The groups that disagree with the row on g, and its own group, are
    // dropped by a filter on g: no key is read before then.
    auto even = run(grouped + "[filter g == 0][update { d = lag(c, 1, default = 0) }];", registry);
    REQUIRE(even.has_value());
    CHECK(even->rows() == 2);
    // The groups that agree on g may count the row: their results are
    // poisoned.
    auto odd = run(grouped + "[filter g == 1][select { c }];", registry);
    REQUIRE_FALSE(odd.has_value());
    CHECK(odd.error() == message);
    // Its own group may not exist: kept, it is collected with the result,
    // even when only known columns are kept.
    auto own = run(grouped + "[filter g == 1][select { g }];", registry);
    REQUIRE_FALSE(own.has_value());
    CHECK(own.error() == message);
    // An operator that reads the key collects it where it reads it.
    auto regrouped = run(grouped + "[select { m = sum(c) }, by k];", registry);
    REQUIRE_FALSE(regrouped.has_value());
    CHECK(regrouped.error() == message);
}

TEST_CASE("first and last are poisoned only by rows up to the one they return",
          "[poison][flow][aggregate]") {
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(10, {}));
    // Group g = x % 2; group 0 holds x = 0, 2, 4, 6, 8 in that order.
    const auto query = [&](const std::string& panic_at, const std::string& select) {
        return run("t[update { g = x % 2, r = case { x == " + panic_at + " => panic(\"x is " +
                       panic_at +
                       "\"), else => x } }]"
                       "[select { f = first(r), l = last(r), fnull = first_null(r), "
                       "lnull = last_null(r) }, by g]" +
                       select + ";",
                   registry);
    };
    // The poisoned row is x = 4: after group 0's first row and before its last.
    CHECK(query("4", "[select { g, f, l, fnull, lnull }]").has_value());
    // x = 0 is group 0's first row: first and first_null are poisoned, last is not.
    CHECK_FALSE(query("0", "[select { g, f }]").has_value());
    CHECK_FALSE(query("0", "[select { g, fnull }]").has_value());
    CHECK(query("0", "[select { g, l, lnull }]").has_value());
    // x = 8 is group 0's last row: the mirror image.
    CHECK_FALSE(query("8", "[select { g, l }]").has_value());
    CHECK_FALSE(query("8", "[select { g, lnull }]").has_value());
    CHECK(query("8", "[select { g, f, fnull }]").has_value());
}

TEST_CASE("a grouped update's first and last read only up to the row they return",
          "[poison][flow][aggregate]") {
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(10, {}));
    // Group 0 holds x = 0, 2, 4, 6, 8 in that order.
    const auto query = [&](const std::string& panic_at, const std::string& call) {
        return run("t[update { g = x % 2, r = case { x == " + panic_at + " => panic(\"x is " +
                       panic_at +
                       "\"), else => x } }]"
                       "[update { f = " +
                       call + " }, by g][select { g, f }];",
                   registry);
    };
    CHECK(query("4", "first(r)").has_value());
    CHECK(query("4", "last(r)").has_value());
    CHECK_FALSE(query("0", "first(r)").has_value());
    CHECK(query("0", "last(r)").has_value());
    CHECK_FALSE(query("8", "last(r)").has_value());
    CHECK(query("8", "first(r)").has_value());
    CHECK_FALSE(query("0", "first_null(r)").has_value());
    CHECK(query("4", "first_null(r)").has_value());
    CHECK_FALSE(query("8", "last_null(r)").has_value());
    CHECK(query("4", "last_null(r)").has_value());
}

TEST_CASE("a sort moves each row's poison with it", "[poison][flow][order]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{3'000'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    INFO("rows: " << n);
    // One panic early and, on the large table, one in a later chunk, so the
    // sort's concatenation and gather both have poison to move.
    const std::string late = std::to_string(n == 10 ? 8 : 2'500'001);
    const std::string update = "t[update { r = case { x == 4 => panic(\"x is 4\"), x == " + late +
                               " => panic(\"x is late\"), else => x } }]";

    auto dropped =
        run(update + "[order { x desc }][filter x != 4 && x != " + late + "];", registry);
    REQUIRE(dropped.has_value());
    CHECK(dropped->rows() == n - 2);

    // Descending, the late row comes first: its panic is the one raised.
    auto kept = run(update + "[order { x desc }];", registry);
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: x is late");
    auto early = run(update + "[order { x desc }][filter x != " + late + "];", registry);
    REQUIRE_FALSE(early.has_value());
    CHECK(early.error() == "panic: x is 4");

    // The poison stays on its row, so a later read finds it there.
    auto read = run(update +
                        "[order { x desc }][update { s = r + 1 }]"
                        "[filter x != 4 && x != " +
                        late + "][select { s }];",
                    registry);
    REQUIRE(read.has_value());
    CHECK(read->rows() == n - 2);

    // A poisoned key leaves its row unplaced: collected where the row is
    // kept, by the result.
    auto keyed = run(update + "[order { r }][filter x != 4];", registry);
    REQUIRE_FALSE(keyed.has_value());
    CHECK(keyed.error() == "panic: x is late");
    // A filter that drops every unplaced row leaves a sorted table.
    auto keyed_dropped =
        run(update + "[order { r }][filter x != 4 && x != " + late + "];", registry);
    REQUIRE(keyed_dropped.has_value());
    CHECK(keyed_dropped->rows() == n - 2);
    // A `head` depends on where every row is: an unplaced row in its input
    // is collected even when the rows it keeps are placed.
    auto keyed_head = run(update + "[order { r }][head 1];", registry);
    REQUIRE_FALSE(keyed_head.has_value());
    CHECK(keyed_head.error() == "panic: x is 4");
    // A sum does not depend on the rows' order: an unplaced row is summed.
    auto keyed_sum = run(update + "[order { r }][select { s = sum(x) }];", registry);
    REQUIRE(keyed_sum.has_value());
}

TEST_CASE("a join gives each output row its input rows' poison", "[poison][flow][join]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{300'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    INFO("rows: " << n);
    const std::string left = "t[update { r = case { x == 4 => panic(\"x is 4\"), else => x } }]";
    const std::string right =
        "t[update { q = case { x == 2 => panic(\"x is 2\"), else => x } }][select { x, q }]";

    // Left side poison: carried to the matching output row.
    auto inner_ok =
        run("(" + left + " join " + right + " on x)[filter x != 4 && x != 2];", registry);
    REQUIRE(inner_ok.has_value());
    CHECK(inner_ok->rows() == n - 2);
    auto inner_left = run("(" + left + " join " + right + " on x)[filter x != 2];", registry);
    REQUIRE_FALSE(inner_left.has_value());
    CHECK(inner_left.error() == "panic: x is 4");
    auto inner_right = run("(" + left + " join " + right + " on x)[filter x != 4];", registry);
    REQUIRE_FALSE(inner_right.has_value());
    CHECK(inner_right.error() == "panic: x is 2");

    // Unmatched right rows of a left join hold no right poison; projecting
    // the poisoned columns away succeeds.
    auto left_join = run("(" + left + " left join " + right +
                             "[filter x > 3] on x)[filter x != 4][select { x, q }];",
                         registry);
    REQUIRE(left_join.has_value());
    CHECK(left_join->rows() == n - 1);
    auto projected = run("(" + left + " join " + right + " on x)[select { x }];", registry);
    REQUIRE(projected.has_value());
    CHECK(projected->rows() == n);

    // A semi join keeps the left rows, with their poison.
    auto semi = run("(" + left + " semi join " + right + " on x)[filter x != 4];", registry);
    REQUIRE(semi.has_value());
    CHECK(semi->rows() == n - 1);

    // Under a suffix clause the colliding columns are renamed, and the
    // poison goes with them.
    const std::string suffixed =
        "(" + left +
        " join t[update { r = case { x == 2 => panic(\"x is 2\"), else => p } }]"
        " on x suffix { \"_l\", \"_r\" })";
    auto suffix_ok = run(suffixed + "[filter x != 2 && x != 4];", registry);
    REQUIRE(suffix_ok.has_value());
    CHECK(suffix_ok->rows() == n - 2);
    auto suffix_left = run(suffixed + "[filter x != 2][select { r_r }];", registry);
    REQUIRE(suffix_left.has_value());
    auto suffix_right = run(suffixed + "[filter x != 4][select { r_r }];", registry);
    REQUIRE_FALSE(suffix_right.has_value());
    CHECK(suffix_right.error() == "panic: x is 2");

    // A poisoned key decides the matches: collected.
    auto keyed =
        run("(" + left + " join " + right + "[rename { r = x }] on r)[select { x }];", registry);
    REQUIRE_FALSE(keyed.has_value());
}

TEST_CASE("a grouped update poisons by group", "[poison][flow][grouped]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{300'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    INFO("rows: " << n);
    // Group g = x % 2; the panic poisons x == 4, in group 0.
    const std::string update =
        "t[update { g = x % 2, r = case { x == 4 => panic(\"x is 4\"), else => x } }]";

    // An aggregate poisons every row of the group that holds x == 4.
    auto odd =
        run(update + "[update { s = sum(r), d = r - mean(r) }, by g][filter g == 1];", registry);
    REQUIRE(odd.has_value());
    CHECK(odd->rows() == n / 2);
    auto even =
        run(update + "[update { s = sum(r) }, by g][filter x != 4][select { s }];", registry);
    REQUIRE_FALSE(even.has_value());
    CHECK(even.error() == "panic: x is 4");
    auto dropped = run(update + "[update { s = sum(r) }, by g][select { x, g }];", registry);
    REQUIRE(dropped.has_value());

    // A row-local field and an aggregate of an unpoisoned column carry as
    // in an ungrouped update.
    auto local = run(update + "[update { s = r * 2, m = max(x) }, by g][filter x != 4];", registry);
    REQUIRE(local.has_value());
    CHECK(local->rows() == n - 1);

    // An order-dependent call: within the group, the rows after x == 4.
    auto lagged = run(update +
                          "[update { l = lag(r, 1) }, by g][filter x != 4 && x != 6]"
                          "[select { l }];",
                      registry);
    REQUIRE(lagged.has_value());
    auto lag_kept =
        run(update + "[update { l = lag(r, 1) }, by g][filter x != 4][select { l }];", registry);
    REQUIRE_FALSE(lag_kept.has_value());
    CHECK(lag_kept.error() == "panic: x is 4");

    // The field carries whatever reads it later: an ordered call nested in
    // an expression reads only the rows the filter keeps.
    auto nested = run(update +
                          "[update { s = sum(r) }, by g][filter g == 1]"
                          "[update { k = lag(s, 1, default = 0) + 1 }];",
                      registry);
    REQUIRE(nested.has_value());
    CHECK(nested->rows() == n / 2);
    auto nested_kept = run(update +
                               "[update { s = sum(r) }, by g][filter g == 0]"
                               "[update { k = lag(s, 1, default = 0) + 1 }][select { k }];",
                           registry);
    REQUIRE_FALSE(nested_kept.has_value());
    CHECK(nested_kept.error() == "panic: x is 4");

    // A poisoned key decides the groups: collected.
    auto keyed = run(update + "[update { s = sum(x) }, by r][select { x }];", registry);
    REQUIRE_FALSE(keyed.has_value());
    CHECK(keyed.error() == "panic: x is 4");
}

TEST_CASE("order-dependent functions poison the rows that read a poisoned one",
          "[poison][flow][window]") {
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(8, {}));
    // x = 0..7; r is poisoned at x == 3.
    const std::string update = "t[update { r = case { x == 3 => panic(\"x is 3\"), else => x } }]";
    const auto run_x = [&](const std::string& field, const std::string& keep) {
        return run(update + "[update { s = " + field + " }][filter " + keep + "][select { x, s }];",
                   registry);
    };
    // lag(r, 2) reads row 3 at row 5; lead(r, 1) at row 2.
    CHECK(run_x("lag(r, 2)", "x != 5").has_value());
    CHECK_FALSE(run_x("lag(r, 2)", "x != 3").has_value());
    CHECK(run_x("lead(r, 1)", "x != 2").has_value());
    CHECK_FALSE(run_x("lead(r, 1)", "x != 3").has_value());
    // cumsum: every row from 3 on.
    CHECK(run_x("cumsum(r)", "x < 3").has_value());
    auto later = run_x("cumsum(r)", "x == 7");
    REQUIRE_FALSE(later.has_value());
    CHECK(later.error() == "panic: x is 3");
    // fill_forward fills nothing here (no nulls after row 3), so only row 3.
    CHECK(run_x("fill_forward(r)", "x != 3").has_value());
    CHECK_FALSE(run_x("fill_forward(r)", "x == 3").has_value());
    // The field carries whatever reads it later: an ordered call nested in an
    // expression reads only the rows the filter keeps.
    const std::string nested = "[update { k = lag(s, 1, default = 0) + 1 }][select { k }];";
    auto before = run(update + "[update { s = cumsum(r) }][filter x < 3]" + nested, registry);
    REQUIRE(before.has_value());
    CHECK(before->rows() == 3);
    auto after = run(update + "[update { s = cumsum(r) }][filter x > 4]" + nested, registry);
    REQUIRE_FALSE(after.has_value());
    CHECK(after.error() == "panic: x is 3");
}

TEST_CASE("rolling and time windows poison the rows whose window holds a poisoned row",
          "[poison][flow][window]") {
    // ts = 1s..6s, x = 1..6, g = x % 2; r is poisoned at x == 2 (t = 2s).
    runtime::Table t;
    Column<Timestamp> ts;
    Column<std::int64_t> x;
    for (std::int64_t i = 1; i <= 6; ++i) {
        ts.push_back(Timestamp{i * 1'000'000'000});
        x.push_back(i);
    }
    t.add_column("ts", std::move(ts));
    t.add_column("x", std::move(x));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));
    const std::string base =
        "as_timeframe(t, \"ts\")[update { g = x % 2, "
        "r = case { x == 2 => panic(\"x is 2\"), else => x * 10 } }]";
    const auto ok = [&](const std::string& step, const std::string& keep) {
        auto result = run(base + step + "[filter " + keep + "];", registry);
        INFO(step << " keeping " << keep << ": "
                  << (result.has_value() ? std::string("ok") : result.error()));
        return result.has_value();
    };

    // Explicit durations inherit alignment. The 3s boundary excludes 2s.
    CHECK(ok("[window 6s aligned, update { s = rolling_sum(r, 3s) }]", "x == 3"));
    CHECK_FALSE(ok("[window 6s aligned, update { s = rolling_sum(r, 4s) }]", "x == 3"));
    // A later peer at the same timestamp cannot affect an earlier running sum.
    const std::string tied =
        "as_timeframe(Table { ts = [1, 1, 2], x = [1, 2, 3] }, \"ts\")"
        "[update { r = case { x == 2 => panic(\"late peer\"), else => x } }]"
        "[window 2ns, update { s = rolling_sum(r) }]";
    CHECK(run(tied + "[filter x == 1][select { s }];", registry).has_value());
    CHECK_FALSE(run(tied + "[filter x == 3][select { s }];", registry).has_value());
    // A count window: rolling_sum(r, 2) reads rows x and x - 1.
    CHECK(ok("[update { s = rolling_sum(r, 2) }]", "x != 2 && x != 3"));
    CHECK_FALSE(ok("[update { s = rolling_sum(r, 2) }]", "x == 3"));
    // Grouped: x == 2 is in group 0, which holds 2, 4, 6.
    CHECK(ok("[update { s = rolling_sum(r, 2) }, by g]", "x != 2 && x != 4"));
    CHECK_FALSE(ok("[update { s = rolling_sum(r, 2) }, by g]", "x == 4"));
    // A duration in the call: (t - 2s, t] holds 2s at t = 2s and 3s.
    CHECK(ok("[update { s = rolling_mean(r, 2s) }]", "x >= 4"));
    CHECK_FALSE(ok("[update { s = rolling_mean(r, 2s) }]", "x == 3"));
    // A window clause: a rolling call and an aggregate both use the clause.
    CHECK(ok("[window 2s, update { s = rolling_sum(r), m = sum(r) }]", "x >= 4"));
    CHECK_FALSE(ok("[window 2s, update { m = sum(r) }]", "x == 3"));
    CHECK(ok("[window 2s, update { m = max(r) }, by g]", "x != 2 && x != 4 || x == 1"));
    CHECK_FALSE(ok("[window 3s, update { m = max(r) }, by g]", "x == 4"));
    // An aligned window covers its bucket: [0s, 10s) holds every row.
    CHECK_FALSE(ok("[window 10s aligned, update { m = sum(r) }]", "x == 5"));
    // A field that does not read r carries nothing.
    CHECK(ok("[window 2s, update { m = sum(x) }]", "x != 2"));
    // The field carries whatever reads it later: an ordered call nested in
    // an expression reads only the rows the filter keeps, and the expression
    // reads only the call's result. Alone, x == 3 shifts in the default.
    const std::string nested = "[update { k = lag(m, 1, default = 0) + 1 }][select { k }]";
    CHECK(ok("[window 2s, update { m = sum(r) }][filter x >= 4]" + nested, "k > 0"));
    CHECK(ok("[window 2s, update { m = sum(r) }][filter x == 3]" + nested, "k > 0"));
    CHECK_FALSE(ok("[window 2s, update { m = sum(r) }][filter x >= 3]" + nested, "k > 0"));
}

TEST_CASE("resample poisons the buckets that hold a poisoned row", "[poison][flow][window]") {
    // ts = 1s..6s, x = 1..6, g = x % 2; r is poisoned at x == 2 (t = 2s).
    runtime::Table t;
    Column<Timestamp> ts;
    Column<std::int64_t> x;
    for (std::int64_t i = 1; i <= 6; ++i) {
        ts.push_back(Timestamp{i * 1'000'000'000});
        x.push_back(i);
    }
    t.add_column("ts", std::move(ts));
    t.add_column("x", std::move(x));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));
    const std::string base =
        "as_timeframe(t, \"ts\")[update { g = x % 2, "
        "r = case { x == 2 => panic(\"x is 2\"), else => x * 10 } }]";
    const auto run_base = [&](const std::string& rest) { return run(base + rest, registry); };

    // 2s buckets: [0s, 2s) {1}, [2s, 4s) {2, 3}, [4s, 6s) {4, 5}, [6s, 8s) {6}.
    auto kept = run_base(
        "[resample 2s, select { s = sum(r), m = min(x) }][filter m != 2]"
        "[select { s }];");
    REQUIRE(kept.has_value());
    CHECK(kept->rows() == 3);
    auto poisoned = run_base("[resample 2s, select { s = sum(r) }];");
    REQUIRE_FALSE(poisoned.has_value());
    CHECK(poisoned.error() == "panic: x is 2");
    // A result that does not read r carries nothing.
    CHECK(run_base("[resample 2s, select { s = sum(r), m = max(x) }][select { m }];").has_value());
    // Grouped: x == 2 is in group 0 of bucket [2s, 4s) only.
    auto grouped =
        run_base("[resample 2s, select { s = sum(r), m = max(x) }, by g][filter m == 2];");
    REQUIRE_FALSE(grouped.has_value());
    CHECK(grouped.error() == "panic: x is 2");
    auto other = run_base(
        "[resample 2s, select { s = sum(r), m = max(x) }, by g][filter m != 2]"
        "[select { s }];");
    REQUIRE(other.has_value());
    CHECK(other->rows() == 5);
    // A result carries whatever reads it later: an ordered call nested in an
    // expression reads only the buckets the filter keeps.
    const std::string nested = "[update { k = lag(s, 1, default = 0) + 1 }][select { k }];";
    auto dropped =
        run_base("[resample 2s, select { s = sum(r), m = min(x) }][filter m != 2]" + nested);
    REQUIRE(dropped.has_value());
    CHECK(dropped->rows() == 3);
    // Alone, the poisoned bucket shifts in the default and is not read.
    auto edge =
        run_base("[resample 2s, select { s = sum(r), m = min(x) }][filter m == 2]" + nested);
    REQUIRE(edge.has_value());
    CHECK(edge->rows() == 1);
    auto read =
        run_base("[resample 2s, select { s = sum(r), m = min(x) }][filter m >= 2]" + nested);
    REQUIRE_FALSE(read.has_value());
    CHECK(read.error() == "panic: x is 2");
    // A poisoned group key decides the groups: collected.
    auto keyed = run_base("[resample 2s, select { m = max(x) }, by r][select { m }];");
    REQUIRE_FALSE(keyed.has_value());
    CHECK(keyed.error() == "panic: x is 2");
}

TEST_CASE("head, tail and top-k keep each kept row's poison", "[poison][flow]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{300'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {5}));
    INFO("rows: " << n);
    const auto fails = [&](const std::string& query) {
        auto result = run(query, registry);
        INFO(query);
        return !result.has_value() && result.error() == "panic: p at 5";
    };
    const auto ok = [&](const std::string& query) {
        auto result = run(query, registry);
        INFO(query << ": " << (result.has_value() ? std::string("ok") : result.error()));
        return result.has_value();
    };
    CHECK(ok("t[head 5];"));
    CHECK(fails("t[head 6];"));
    CHECK(ok("t[head 6][select { x }];"));
    CHECK(ok("t[tail 3];"));
    CHECK(fails("t[tail " + std::to_string(n - 5) + "];"));
    CHECK(ok("t[tail " + std::to_string(n - 6) + "];"));
    // Per group: x == 5 is the third row of group 1.
    CHECK(ok("t[update { g = x % 2 }][head 2, by g];"));
    CHECK(fails("t[update { g = x % 2 }][head 3, by g];"));
    // A filter fused with a head; a sort fused with a head (top-k).
    CHECK(ok("t[filter x > 2, head 2];"));
    CHECK(fails("t[filter x > 2, head 3];"));
    CHECK(ok("t[order { x desc }, head 3];"));
    CHECK(ok("t[order { x }, head 5];"));
    CHECK(fails("t[order { x }, head 6];"));
    CHECK(ok("t[order { x }, tail 3];"));
    CHECK(ok("t[update { g = x % 2 }][order { x }, head 2, by g];"));
    CHECK(fails("t[update { g = x % 2 }][order { x }, head 3, by g];"));
    // A sort key reads the poisoned column: collected.
    CHECK(fails("t[order { p }, head 1][select { x }];"));
    // distinct compares every column it keeps: collected.
    CHECK(fails("t[distinct { x, p }][select { x }];"));
    CHECK(ok("t[distinct { x }];"));
    // rbind: each output row keeps its source row's poison.
    CHECK(ok("rbind(t[head 2], t[tail 2]);"));
    CHECK(fails("rbind(t[head 2], t[head 6]);"));
    CHECK(ok("rbind(t[head 2], t[head 6])[select { x }];"));
}

TEST_CASE("rbind keeps each row's row poison and unplaced mark", "[poison][flow][rbind]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{300'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    registry.emplace("u", poisoned_table(n, {5}));
    INFO("rows: " << n);
    // A row whose filter decision is poisoned, in the second operand.
    const std::string guarded = "t[filter case { x == 4 => panic(\"x is 4\"), else => true }]";
    auto dropped = run("rbind(t[head 2], " + guarded + ")[filter x != 4];", registry);
    REQUIRE(dropped.has_value());
    CHECK(dropped->rows() == n + 1);
    auto kept = run("rbind(t[head 2], " + guarded + ")[filter x != 3];", registry);
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: x is 4");
    // The rows of operand 1 come first, so a limit short of the poisoned
    // row does not read it.
    auto limited = run("rbind(t[head 2], " + guarded + ")[head 3];", registry);
    REQUIRE(limited.has_value());
    CHECK(limited->rows() == 3);

    // A row unplaced by a sort on a poisoned column, in the first operand.
    const std::string sorted = "u[order { p }][select { x }]";
    auto unplaced_dropped = run("rbind(" + sorted + ", t[select { x }])[filter x != 5];", registry);
    REQUIRE(unplaced_dropped.has_value());
    CHECK(unplaced_dropped->rows() == (2 * n) - 2);
    auto unplaced_read = run("rbind(" + sorted + ", t[select { x }])[head 1];", registry);
    REQUIRE_FALSE(unplaced_read.has_value());
    CHECK(unplaced_read.error() == "panic: p at 5");
}

TEST_CASE("the injection hook poisons table literals", "[poison][inject]") {
    CHECK_FALSE(runtime::parse_poison_injection("").has_value());
    CHECK_FALSE(runtime::parse_poison_injection("x").has_value());
    CHECK_FALSE(runtime::parse_poison_injection("3,sideways").has_value());
    const auto parsed = runtime::parse_poison_injection("3,columns,value");
    REQUIRE(parsed.has_value());
    CHECK(parsed->seed == 3);
    CHECK(parsed->scope == runtime::PoisonInjection::Scope::Columns);
    CHECK(parsed->mode == runtime::PoisonInjection::Mode::Value);

    struct Reset {
        Reset(const Reset&) = delete;
        auto operator=(const Reset&) -> Reset& = delete;
        Reset() = default;
        ~Reset() { runtime::set_poison_injection(std::nullopt); }
    } reset;
    std::string xs;
    for (int i = 0; i < 64; ++i) {
        xs += (i == 0 ? "" : ", ") + std::to_string(i);
    }
    const std::string t = "Table { x = [" + xs + "], k = [" + xs + "] }";
    const runtime::TableRegistry none;
    runtime::set_poison_injection(runtime::PoisonInjection{.seed = 7});

    // Some of the 64 cells are poisoned: a sum reads them all.
    auto summed = run(t + "[select { s = sum(x) }];", none);
    REQUIRE_FALSE(summed.has_value());
    CHECK(summed.error().starts_with("panic: injected x["));
    // Nothing reads them: carried and dropped.
    auto counted = run(t + "[update { y = x * 2 }][select { n = count() }];", none);
    INFO((counted.has_value() ? std::string("ok") : counted.error()));
    REQUIRE(counted.has_value());
    // The same cells under substitution give the same answer.
    runtime::set_poison_injection(
        runtime::PoisonInjection{.seed = 7, .mode = runtime::PoisonInjection::Mode::Value});
    auto valued = run(t + "[update { y = x * 2 }][select { n = count() }];", none);
    REQUIRE(valued.has_value());
    CHECK_FALSE(runtime::compare_tables(*counted, *valued).has_value());
    auto changed = run(t + "[select { s = sum(x) }];", none);
    REQUIRE(changed.has_value());
    runtime::set_poison_injection(std::nullopt);
    auto plain = run(t + "[select { s = sum(x) }];", none);
    REQUIRE(plain.has_value());
    CHECK(runtime::compare_tables(*plain, *changed).has_value());
}

TEST_CASE("a fallback on a grouped first does not hide the endpoint rule",
          "[poison][flow][aggregate]") {
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(10, {}));
    const auto query = [&](const std::string& panic_at, const std::string& call) {
        return run("t[update { g = x % 2, r = case { x == " + panic_at + " => panic(\"x is " +
                       panic_at +
                       "\"), else => x } }]"
                       "[update { f = " +
                       call + " }, by g][select { g, f }];",
                   registry);
    };
    CHECK(query("4", "first(r, default = 0)").has_value());
    CHECK(query("4", "last(r, default = 0)").has_value());
    CHECK_FALSE(query("0", "first(r, default = 0)").has_value());
    CHECK_FALSE(query("8", "last(r, default = null)").has_value());
    // The argument may be arithmetic over columns, not only a column.
    CHECK(query("4", "first(r + 1, default = 0)").has_value());
    CHECK_FALSE(query("0", "first(r + 1, default = 0)").has_value());
    CHECK(query("0", "last(r * 2, default = 0)").has_value());
}

TEST_CASE("a grouped coalesce is poisoned only by the argument that supplies it",
          "[poison][flow][aggregate]") {
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(10, {}));
    const auto query = [&](const std::string& panic_at, const std::string& call) {
        return run("t[update { g = x % 2, r = case { x == " + panic_at + " => panic(\"x is " +
                       panic_at +
                       "\"), else => x + 1 } }]"
                       "[update { f = " +
                       call + " }, by g][select { g, f }];",
                   registry);
    };
    // Group 0 holds x = 0, 2, 4, 6, 8; r is x + 1 except where it panics. The
    // first argument is never null, so a poisoned fallback is never read.
    CHECK(query("8", "coalesce(first(x), last(r))").has_value());
    // A poisoned argument that is read still poisons the group.
    CHECK_FALSE(query("0", "coalesce(first(r), last(x))").has_value());
    // A panic fallback fires only where every argument before it is null.
    CHECK(query("8", "first(r, default = panic(\"no value\"))").has_value());
    CHECK_FALSE(query("0", "first(r, default = panic(\"no value\"))").has_value());
}

namespace {

/// `{x, y}` and `{y, v}`, `right`'s `y` poisoned at its row 1 ("right key")
/// or, with `poison_v`, its `v` instead ("right v").
auto join_sides(bool poison_v) -> std::pair<runtime::Table, runtime::Table> {
    runtime::Table left;
    left.add_column("x", Column<std::int64_t>{1, 2, 3});
    left.add_column("y", Column<std::int64_t>{1, 2, 3});
    runtime::Table right;
    right.add_column("y", Column<std::int64_t>{1, 2, 3});
    right.add_column("v", Column<std::int64_t>{10, 20, 30});
    runtime::ValidityBitmap valid(3, true);
    valid.set(1, false);
    runtime::PoisonSet set;
    set.rows.push_back(1);
    set.sites.push_back(runtime::intern_panic_site(poison_v ? "right v" : "right key"));
    right.columns[poison_v ? 1 : 0].validity =
        runtime::Nullness(std::move(valid), runtime::poison::make(std::move(set)));
    return {std::move(left), std::move(right)};
}

}  // namespace

TEST_CASE("a direct join collects what it does not carry", "[poison][join][entry]") {
    // `join_tables` has no pass below it: the keys the join does not carry
    // and a predicate's inputs are collected at the entry, by a collector,
    // so strict mode (ibex_poison_strict_unit) passes and the user's panic is
    // the error.
    const std::vector<ir::JoinKey> on_y{ir::JoinKey{"y"}};
    const auto [left, right] = join_sides(false);
    for (const auto kind : {ir::JoinKind::Left, ir::JoinKind::Semi, ir::JoinKind::Anti}) {
        INFO("kind " << static_cast<int>(kind));
        auto result = runtime::join_tables(left, right, kind, on_y);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error() == "panic: right key");
    }
    SECTION("a match selection carries neither side's key") {
        auto result = runtime::join_tables(left, right, ir::JoinKind::Inner, on_y, nullptr, nullptr,
                                           {}, ir::NullMatch::Never, {}, ir::MatchSelection::First);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error() == "panic: right key");
    }
    SECTION("a predicate's input") {
        const auto [l, r] = join_sides(true);
        ir::Expr predicate{
            .node = ir::CompareExpr{
                .op = ir::CompareOp::Lt,
                .left = ir::make_expr_ptr(ir::Expr{.node = ir::ColumnRef{.name = "x"}}),
                .right = ir::make_expr_ptr(ir::Expr{.node = ir::ColumnRef{.name = "v"}}),
            }};
        auto result = runtime::join_tables(l, r, ir::JoinKind::Inner, on_y, &predicate);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error() == "panic: right v");
    }
    SECTION("a predicate reads only the side it names") {
        // Both sides hold `v`; the predicate reads `left(v)`, so the right
        // side's poisoned `v` is carried, not collected.
        auto [l, r] = join_sides(true);
        l.add_column("v", Column<std::int64_t>{0, 0, 0});
        const auto side_ref = [](const char* name, ir::JoinSide side) {
            return ir::make_expr_ptr(ir::Expr{.node = ir::ColumnRef{.name = name, .side = side}});
        };
        ir::Expr predicate{.node = ir::CompareExpr{
                               .op = ir::CompareOp::Lt,
                               .left = side_ref("v", ir::JoinSide::Left),
                               .right = side_ref("y", ir::JoinSide::Right),
                           }};
        const ir::JoinSuffixPolicy suffix{.present = true, .left = "", .right = "_r"};
        auto result =
            runtime::join_tables(l, r, ir::JoinKind::Inner, {}, &predicate, nullptr, suffix);
        REQUIRE(result.has_value());
        CHECK(result->rows() == 9);
        const auto* v_r = result->find_entry("v_r");
        REQUIRE(v_r != nullptr);
        CHECK(v_r->validity.poisoned());
    }
    SECTION("through ops") {
        CHECK_THROWS_WITH(ibex::ops::left_join(left, right, on_y), "panic: right key");
    }
}

TEST_CASE("a filter that reads other rows reads them all, whatever the chunk size",
          "[poison][flow][filter]") {
    // One-row chunks: a predicate run a chunk at a time would start its
    // running total, its lag and its frame afresh in each, and a fused
    // filter-limit would stop before reading the rows the predicate needs.
    const ChunkGrainGuard grain("1");
    Column<std::int64_t> x{1, 2, 4};
    runtime::Table t;
    t.add_column("x", std::move(x));
    const runtime::TableRegistry registry{{"t", std::move(t)}};
    const std::vector<std::pair<std::string, std::vector<std::int64_t>>> cases = {
        {"t[filter cumsum(x) == 7];", {4}},
        {"t[filter lag(x, 1, default = 0) > 0];", {2, 4}},
        {"t[filter rolling_sum(x, 2) == 6];", {4}},
        {"t[filter cumsum(x) > 2][head 1];", {2}},
        {"t[filter cumsum(x) < 7][tail 1];", {2}},
    };
    for (const auto& [source, expected] : cases) {
        INFO(source);
        auto result = run(source, registry);
        REQUIRE(result.has_value());
        const auto& got = std::get<Column<std::int64_t>>(*result->columns.front().column);
        CHECK(std::vector<std::int64_t>(got.begin(), got.end()) == expected);
    }
}
