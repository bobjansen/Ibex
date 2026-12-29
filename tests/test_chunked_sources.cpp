// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Multi-chunk execution: Phase 0 of the retired
// `git show ec861712:plans/pipelined-execution-plan.md`.
//
// Production has never emitted more than one chunk from any source, so every
// cross-chunk path in every operator is code that has never run. `IBEX_CHUNK_ROWS`
// makes a materialized source emit successive row ranges so those paths execute,
// and these tests pin the two defects that switch immediately exposed:
//
//   * a second Categorical key column read freed memory, because interning the
//     first one handed out a pointer that interning the second invalidated;
//   * concatenating buffered chunks appended column values but not validity
//     bitmaps, so every row past the first chunk read as null.
//
// Both were invisible at one chunk and wrong at two.

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/runtime/env.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/ops.hpp>
#include <ibex/runtime/table_compare.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <expected>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "aggregate_chunked_internal.hpp"
#include "execution_profile_internal.hpp"
#include "join_chunked_internal.hpp"

using namespace ibex;

namespace {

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

/// Yields prebuilt chunks in order, so a test can vary what each one carries --
/// here, whether it has a validity bitmap at all.
class VectorSource final : public runtime::Operator {
   public:
    explicit VectorSource(std::vector<runtime::Chunk> chunks) : chunks_(std::move(chunks)) {}

    auto next() -> std::expected<std::optional<runtime::Chunk>, std::string> override {
        if (pos_ >= chunks_.size()) {
            return std::optional<runtime::Chunk>{};
        }
        return std::optional<runtime::Chunk>{std::move(chunks_[pos_++])};
    }

   private:
    std::vector<runtime::Chunk> chunks_;
    std::size_t pos_ = 0;
};

/// Aggregates that see every input chunk on its own: no streamed batch joins
/// them (`stream_batch_rows`), so a test's chunk transitions reach the
/// aggregate as written.
auto unbatched_aggregates() -> runtime::AggregatePhasePolicy {
    runtime::AggregatePhasePolicy policy;
    policy.stream_batch_rows = 0;
    return policy;
}

auto run_extern_unbatched(const std::string& source, const runtime::ExternRegistry& externs)
    -> runtime::Table {
    auto program = parser::parse(source);
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());
    const runtime::TableRegistry registry;
    runtime::ExecutionContext exec;
    exec.aggregate_phase_policy = unbatched_aggregates();
    auto result = runtime::interpret(*ir.value(), registry, nullptr, &externs, nullptr, exec);
    REQUIRE(result.has_value());
    return std::move(*result);
}

auto run_extern(const std::string& source, const runtime::ExternRegistry& externs)
    -> runtime::Table {
    auto program = parser::parse(source);
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());
    const runtime::TableRegistry registry;
    const runtime::ExecutionContext exec;
    auto result = runtime::interpret(*ir.value(), registry, nullptr, &externs, nullptr, exec);
    REQUIRE(result.has_value());
    return std::move(*result);
}

auto run(const std::string& source, const runtime::TableRegistry& registry) -> runtime::Table {
    auto program = parser::parse(source);
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());
    const runtime::ExecutionContext exec;
    auto result = runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
    REQUIRE(result.has_value());
    return std::move(*result);
}

}  // namespace

TEST_CASE("multi-key categorical aggregate: the fused parallel path matches a reference",
          "[runtime][chunked][aggregate][categorical]") {
    // A multi-key Categorical group-by no longer runs a serial discovery pass
    // that writes a gid per row for a second pass to read back: the Cartesian
    // cell of the key codes IS a dense index, so each morsel accumulates into
    // its own `cells x aggs` slot array and the merge assigns gids on first
    // occurrence. Only a run past the morsel gate (>= 131072 rows in a chunk)
    // takes it, and every other multi-key Categorical test is a few thousand
    // rows -- so without this size the path never executes.
    constexpr std::size_t kRows = 450'000;
    Column<Categorical> a;
    Column<Categorical> b;
    Column<Categorical> c;
    Column<double> value;
    value.reserve(kRows);
    for (std::size_t i = 0; i < kRows; ++i) {
        // Three keys whose combinations do NOT fill their Cartesian product
        // (i % 2 is implied by i % 4), so the cell space is 24 but only 12
        // groups exist -- an empty cell that got a group would show up.
        a.push_back(std::string("a") + static_cast<char>('0' + (i % 4)));
        b.push_back(std::string("b") + static_cast<char>('0' + (i % 3)));
        c.push_back(std::string("c") + static_cast<char>('0' + (i % 2)));
        value.push_back(static_cast<double>(i % 1000) * 0.5);
    }
    runtime::Table table;
    table.add_column("a", std::move(a));
    table.add_column("b", std::move(b));
    table.add_column("c", std::move(c));
    table.add_column("v", std::move(value));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(table));

    const std::string query =
        "t[select { n = count(), s = sum(v), lo = min(v), hi = max(v) }, by { a, b, c }];";

    // An independent reference: a plain map keyed by the key TEXT, walked in
    // row order. It shares no machinery with the engine's cells, morsels or
    // slot arrays, which is the point -- the engine agreeing with itself at one
    // core and at eight would not catch a cell computed wrongly in both.
    struct Ref {
        std::size_t first_row = 0;
        std::int64_t n = 0;
        double s = 0.0;
        double lo = 0.0;
        double hi = 0.0;
    };
    std::map<std::string, Ref> reference;
    std::vector<std::string> order;
    for (std::size_t i = 0; i < kRows; ++i) {
        std::string key = std::string("a") + static_cast<char>('0' + (i % 4)) + "|b" +
                          static_cast<char>('0' + (i % 3)) + "|c" +
                          static_cast<char>('0' + (i % 2));
        const double v = static_cast<double>(i % 1000) * 0.5;
        auto [it, inserted] = reference.try_emplace(key);
        if (inserted) {
            it->second.first_row = i;
            it->second.lo = v;
            it->second.hi = v;
            order.push_back(key);
        }
        it->second.n += 1;
        it->second.s += v;
        it->second.lo = std::min(it->second.lo, v);
        it->second.hi = std::max(it->second.hi, v);
    }
    REQUIRE(reference.size() == 12);  // not 24: the cell space is not filled

    const auto check = [&](const runtime::Table& out) {
        REQUIRE(out.rows() == reference.size());
        const auto* ca = std::get_if<Column<Categorical>>(out.find("a"));
        const auto* cb = std::get_if<Column<Categorical>>(out.find("b"));
        const auto* cc = std::get_if<Column<Categorical>>(out.find("c"));
        const auto* cn = std::get_if<Column<std::int64_t>>(out.find("n"));
        const auto* cs = std::get_if<Column<double>>(out.find("s"));
        const auto* clo = std::get_if<Column<double>>(out.find("lo"));
        const auto* chi = std::get_if<Column<double>>(out.find("hi"));
        REQUIRE(ca != nullptr);
        REQUIRE(cb != nullptr);
        REQUIRE(cc != nullptr);
        REQUIRE(cn != nullptr);
        REQUIRE(cs != nullptr);
        REQUIRE(clo != nullptr);
        REQUIRE(chi != nullptr);
        for (std::size_t row = 0; row < out.rows(); ++row) {
            const std::string key = std::string((*ca)[row]) + "|" + std::string((*cb)[row]) + "|" +
                                    std::string((*cc)[row]);
            INFO("row " << row << " key " << key);
            // Group order is first-occurrence order, whichever morsel found it.
            REQUIRE(key == order[row]);
            const Ref& want = reference.at(key);
            REQUIRE((*cn)[row] == want.n);
            REQUIRE((*cs)[row] == want.s);
            REQUIRE((*clo)[row] == want.lo);
            REQUIRE((*chi)[row] == want.hi);
        }
    };

    runtime::Table parallel;
    runtime::Table serial;
    {
        auto program = parser::parse(query);
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        for (const bool fan_out : {true, false}) {
            runtime::ExecutionContext exec;
            exec.parallel_threads = fan_out ? 0 : 1;
            auto result =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
            REQUIRE(result.has_value());
            (fan_out ? parallel : serial) = std::move(*result);
        }
    }
    check(parallel);
    check(serial);
    // The morsel cut is derived from the row count, not the thread count, so
    // the float reduction order -- and therefore every bit of the output -- is
    // the same however many workers ran it.
    auto mismatch = runtime::compare_tables(serial, parallel);
    if (mismatch.has_value()) {
        FAIL(mismatch->message());
    }

    // Across chunks the cell -> gid array has to carry groups forward, and each
    // chunk is still large enough to take the fused path on its own.
    {
        const ChunkGrainGuard guard("150001");
        const auto chunked = run(query, registry);
        check(chunked);
    }
}

TEST_CASE("inner join: a large dense Int build side fills a direct-address table",
          "[runtime][chunked][join]") {
    // h2o's big join: ~1e7 near-unique Int keys over a span near the row
    // count build straight into a direct-address head table, its partitions
    // contiguous key ranges. Repeated keys must chain exactly as the hash
    // build chains them -- output row order follows the chains -- so every
    // result is compared, order included, against the same join with the
    // direct build turned off. Nulls hold in-range payloads; probe keys fall
    // below, above and far outside the range. Both join orders, so both the
    // probe and the swapped probe read the table, serially and fanned out.
    constexpr std::size_t kBuildRows = 200'000;
    constexpr std::size_t kProbeRows = 300'000;
    constexpr std::int64_t kLo = -1'000;
    Column<std::int64_t> bk;
    Column<std::int64_t> bv;
    runtime::ValidityBitmap b_valid;
    for (std::size_t r = 0; r < kBuildRows; ++r) {
        // ~1.5x as many slots as rows; every 9th row repeats an earlier key.
        auto key = kLo + static_cast<std::int64_t>((r * 3) / 2);
        if (r % 9 == 4) {
            key = kLo + static_cast<std::int64_t>(((r / 3) * 3) / 2);
        }
        const bool ok = r % 41 != 6;
        bk.push_back(ok ? key : kLo + 5);
        bv.push_back(static_cast<std::int64_t>(r));
        b_valid.push_back(ok);
    }
    Column<std::int64_t> pk;
    Column<std::int64_t> pv;
    runtime::ValidityBitmap p_valid;
    for (std::size_t i = 0; i < kProbeRows; ++i) {
        auto key = kLo - 50 + static_cast<std::int64_t>((i * 7919) % (kBuildRows * 2));
        if (i % 1'001 == 3) {
            key = i % 2 == 0 ? std::numeric_limits<std::int64_t>::min()
                             : std::numeric_limits<std::int64_t>::max();
        }
        const bool ok = i % 37 != 3;
        pk.push_back(ok ? key : kLo + 5);
        pv.push_back(static_cast<std::int64_t>(i) * 10);
        p_valid.push_back(ok);
    }
    runtime::Table build;
    build.add_column("k", std::move(bk));
    build.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(b_valid));
    build.add_column("bv", std::move(bv));
    runtime::Table probe;
    probe.add_column("k", std::move(pk));
    probe.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(p_valid));
    probe.add_column("pv", std::move(pv));
    runtime::TableRegistry registry;
    registry.emplace("b", std::move(build));
    registry.emplace("p", std::move(probe));

    for (const char* query : {"p join b on k;", "b join p on k;"}) {
        INFO(query);
        auto program = parser::parse(query);
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        for (const std::size_t threads : {std::size_t{1}, std::size_t{8}}) {
            INFO("threads " << threads);
            runtime::ExecutionContext exec;
            exec.parallel_threads = threads;
            exec.parallel_min_rows = 0;
            const auto before = runtime::dense_int_join_builds().load();
            const auto direct =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
            REQUIRE(direct.has_value());
            CHECK(runtime::dense_int_join_builds().load() > before);
            runtime::dense_int_join_build_enabled().store(false);
            const auto before_hashed = runtime::dense_int_join_builds().load();
            const auto hashed =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
            runtime::dense_int_join_build_enabled().store(true);
            CHECK(runtime::dense_int_join_builds().load() == before_hashed);
            REQUIRE(hashed.has_value());
            REQUIRE(direct->rows() > 100'000);
            if (auto mismatch = runtime::compare_tables(*hashed, *direct); mismatch.has_value()) {
                FAIL(mismatch->message());
            }
        }
    }
}

TEST_CASE("inner join: a small dense Int build side probes by direct address",
          "[runtime][chunked][join]") {
    // A build side whose keys cover a small range (h2o's id1/id2 joins) is
    // probed through a direct-address head table instead of its hash map.
    // Probe keys below, above and far outside that range must miss -- the
    // offset from the range's bottom wraps for a key below it -- and nulls
    // on either side must match nothing, whatever value they hold. Checked
    // against the pairs computed here, serially and fanned out, for a unique
    // build side, one with repeated keys, and one too sparse for the table.
    constexpr std::size_t kLeftRows = 300'000;
    constexpr auto kMin = std::numeric_limits<std::int64_t>::min();
    constexpr auto kMax = std::numeric_limits<std::int64_t>::max();
    const auto run_case = [&](const std::vector<std::int64_t>& right_keys,
                              const std::vector<bool>& right_valid, bool expect_dense) {
        Column<std::int64_t> rk;
        Column<std::int64_t> rv;
        runtime::ValidityBitmap rk_valid;
        for (std::size_t r = 0; r < right_keys.size(); ++r) {
            rk.push_back(right_keys[r]);
            rv.push_back(static_cast<std::int64_t>(r) * 100);
            rk_valid.push_back(right_valid[r]);
        }
        Column<std::int64_t> lk;
        Column<std::int64_t> lv;
        runtime::ValidityBitmap lk_valid;
        std::vector<std::pair<std::int64_t, std::int64_t>> want;
        for (std::size_t i = 0; i < kLeftRows; ++i) {
            std::int64_t key = static_cast<std::int64_t>((i * 7919) % 23) - 8;
            if (i % 101 == 7) {
                key = i % 2 == 0 ? kMin : kMax;
            }
            const bool valid = i % 37 != 3;
            lk.push_back(valid ? key : right_keys.front());
            lv.push_back(static_cast<std::int64_t>(i));
            lk_valid.push_back(valid);
            if (!valid) {
                continue;
            }
            for (std::size_t r = 0; r < right_keys.size(); ++r) {
                if (right_valid[r] && right_keys[r] == key) {
                    want.emplace_back(static_cast<std::int64_t>(i),
                                      static_cast<std::int64_t>(r) * 100);
                }
            }
        }
        std::ranges::sort(want);
        runtime::Table left;
        left.add_column("k", std::move(lk));
        left.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(lk_valid));
        left.add_column("lv", std::move(lv));
        runtime::Table right;
        right.add_column("k", std::move(rk));
        right.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(rk_valid));
        right.add_column("rv", std::move(rv));
        runtime::TableRegistry registry;
        registry.emplace("lhs", std::move(left));
        registry.emplace("rhs", std::move(right));
        auto program = parser::parse("lhs join rhs on k;");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        for (const std::size_t threads : {std::size_t{1}, std::size_t{8}}) {
            INFO("threads " << threads);
            runtime::ExecutionContext exec;
            exec.parallel_threads = threads;
            exec.parallel_min_rows = 0;
            const auto before = runtime::dense_int_join_probes().load();
            const auto out =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
            INFO((out.has_value() ? std::string{} : out.error()));
            REQUIRE(out.has_value());
            CHECK((runtime::dense_int_join_probes().load() > before) == expect_dense);
            const auto& olv = std::get<Column<std::int64_t>>(*out->find("lv"));
            const auto& orv = std::get<Column<std::int64_t>>(*out->find("rv"));
            std::vector<std::pair<std::int64_t, std::int64_t>> got;
            got.reserve(out->rows());
            for (std::size_t row = 0; row < out->rows(); ++row) {
                got.emplace_back(olv[row], orv[row]);
            }
            std::ranges::sort(got);
            REQUIRE(got == want);
        }
    };
    SECTION("unique keys, one null with an in-range payload") {
        run_case({-3, -2, -1, 0, 1, 2, 3, 4, 5, 0},
                 {true, true, true, true, true, true, true, true, true, false}, true);
    }
    SECTION("repeated keys chain") {
        run_case({2, -3, 2, 7, -3, 2, 0}, {true, true, true, true, true, true, true}, true);
    }
    SECTION("keys too sparse for the table") {
        run_case({0, 1, std::int64_t{1} << 40}, {true, true, true}, false);
    }
}

TEST_CASE("inner join: the left is drained only until the orientation is decided",
          "[runtime][chunked][join]") {
    // The join needs one fact about its left side -- whether it has more rows
    // than the right -- and it used to learn that by CONCATENATING the whole
    // side into a Table. It now stops pulling as soon as the comparison is
    // settled and streams the rest, so a left that is bigger than the right is
    // never copied. Both halves of that need covering:
    //
    //   * the left outruns the right, so the drain stops part-way and the
    //     probe continues from the partially-consumed operator -- the buffered
    //     chunks first, then the rest;
    //   * the left runs out first, so everything it had is buffered and the
    //     swap indexes it, which is the path that still concatenates.
    //
    // The right must exceed `kStreamRightThreshold` (65536) or the join takes
    // the small-right fast path and never measures the left at all.
    constexpr std::int64_t kRightRows = 70'000;

    Column<std::int64_t> right_id;
    Column<std::int64_t> right_val;
    right_id.reserve(kRightRows);
    for (std::int64_t i = 0; i < kRightRows; ++i) {
        right_id.push_back(i);
        right_val.push_back(i * 3);
    }
    runtime::Table right;
    right.add_column("id", std::move(right_id));
    right.add_column("rv", std::move(right_val));

    for (const std::int64_t left_rows : {200'000, 50'000}) {
        INFO("left_rows " << left_rows);
        Column<std::int64_t> left_id;
        Column<std::int64_t> left_val;
        left_id.reserve(static_cast<std::size_t>(left_rows));
        for (std::int64_t i = 0; i < left_rows; ++i) {
            left_id.push_back(i % kRightRows);
            left_val.push_back(i);
        }
        runtime::Table left;
        left.add_column("id", std::move(left_id));
        left.add_column("lv", std::move(left_val));

        runtime::TableRegistry registry;
        registry.emplace("lhs", std::move(left));
        registry.emplace("rhs", right);

        const std::string query = "lhs join rhs on id;";
        const auto one_chunk = run(query, registry);
        runtime::Table many_chunks;
        {
            // A grain that divides neither side, so the drain stops mid-chunk
            // relative to the right's row count rather than on a boundary.
            const ChunkGrainGuard guard("30001");
            many_chunks = run(query, registry);
        }
        auto mismatch = runtime::compare_tables(one_chunk, many_chunks);
        if (mismatch.has_value()) {
            FAIL(mismatch->message());
        }

        // Every right key is unique and every left key exists in it, so the
        // join is one output row per left row -- and `rv` is a function of the
        // key, which is what catches a probe that carried the wrong right row
        // across the buffered/streamed boundary.
        REQUIRE(many_chunks.rows() == static_cast<std::size_t>(left_rows));
        const auto* out_lv = std::get_if<Column<std::int64_t>>(many_chunks.find("lv"));
        const auto* out_rv = std::get_if<Column<std::int64_t>>(many_chunks.find("rv"));
        REQUIRE(out_lv != nullptr);
        REQUIRE(out_rv != nullptr);
        for (std::size_t row = 0; row < many_chunks.rows(); ++row) {
            INFO("row " << row);
            REQUIRE((*out_rv)[row] == ((*out_lv)[row] % kRightRows) * 3);
        }
    }
}

TEST_CASE("chunked semi/anti join: a multi-chunk right side matches one chunk",
          "[runtime][chunked][join]") {
    // The semi/anti join no longer materializes its right side into one Table;
    // it drains the producer and keeps the key column of each chunk. So every
    // right-side scan it runs -- the swapped build's key-space bitmap, the
    // intersection scan, the plain set build -- reads a CONCATENATION now, and
    // a global row range it splits for the pool can begin in one chunk and end
    // in another. At one chunk none of that is exercised.
    //
    // Getting this test to bite took two tries, and the reason is worth
    // recording: a left side that does not densely cover the right's key space
    // is blind to chunk boundaries. Dropping the last row of every right chunk
    // (the mutation this is written against) changes nothing if no left row
    // ever asks for those particular keys. Here the left covers every right
    // row below 20000 and the grain is small, so ~10 boundaries fall inside
    // the covered range.
    constexpr std::int64_t kRightRows = 70'000;  // > kSemiSwapThreshold (65536)
    constexpr std::int64_t kLeftRows = 40'000;
    constexpr const char* kGrain = "2003";  // 35 right chunks, and divides neither side

    Column<std::int64_t> right_id;
    runtime::ValidityBitmap right_valid;
    right_id.reserve(kRightRows);
    for (std::int64_t r = 0; r < kRightRows; ++r) {
        // Right row r holds key 2r, and every 1000th is null. A null build key
        // matches nothing -- including a left row holding that very value,
        // which is what `nulls never` means on the build side.
        right_id.push_back(r * 2);
        right_valid.push_back(r % 1000 != 0);
    }
    runtime::Table right;
    right.add_column("id", std::move(right_id));
    right.columns[0].validity = ibex::runtime::Nullness::fresh(std::move(right_valid));

    // One definition of the answer, hand-computed from the construction above.
    const auto left_matches = [](std::int64_t id) {
        return id % 2 == 0 && id / 2 < kRightRows && (id / 2) % 1000 != 0;
    };

    // Two lefts, to reach both swapped builds. Both are dense over 0..39998 so
    // both see the chunk boundaries; the second adds one far-away key, which
    // widens the left key SPAN past the bitmap's density gate and sends the
    // build down the hash-map intersection instead of the dense one. That is
    // q04's path and q22's path respectively, and they scan the right
    // differently.
    for (const bool sparse_outlier : {false, true}) {
        Column<std::int64_t> left_id;
        Column<std::int64_t> payload;
        left_id.reserve(kLeftRows);
        for (std::int64_t i = 0; i < kLeftRows; ++i) {
            // Even ids can match; odd ids never can, since every right key is
            // even.
            left_id.push_back(sparse_outlier && i == kLeftRows - 1 ? 100'000'000 : i);
            payload.push_back(i * 10);
        }
        runtime::Table left;
        left.add_column("id", std::move(left_id));
        left.add_column("payload", std::move(payload));

        runtime::TableRegistry registry;
        registry.emplace("lhs", std::move(left));
        registry.emplace("rhs", right);

        for (const char* query : {"lhs semi join rhs on id;", "lhs anti join rhs on id;"}) {
            INFO(query << (sparse_outlier ? " (hash intersection)" : " (dense intersection)"));
            const auto one_chunk = run(query, registry);
            runtime::Table many_chunks;
            {
                const ChunkGrainGuard guard(kGrain);
                many_chunks = run(query, registry);
            }
            auto mismatch = runtime::compare_tables(one_chunk, many_chunks);
            if (mismatch.has_value()) {
                FAIL(mismatch->message());
            }

            // And against the hand-computed answer, so a scan that is wrong the
            // same way at one chunk and at thirty-five cannot agree with itself.
            const auto* ids = std::get_if<Column<std::int64_t>>(many_chunks.find("id"));
            REQUIRE(ids != nullptr);
            const bool semi = std::string_view{query}.find("semi") != std::string_view::npos;
            std::size_t expected = 0;
            for (std::int64_t i = 0; i < kLeftRows; ++i) {
                const std::int64_t id = sparse_outlier && i == kLeftRows - 1 ? 100'000'000 : i;
                if (left_matches(id) == semi) {
                    ++expected;
                }
            }
            REQUIRE(ids->size() == expected);
            for (std::size_t row = 0; row < ids->size(); ++row) {
                INFO("row " << row << " id " << (*ids)[row]);
                REQUIRE(left_matches((*ids)[row]) == semi);
            }
        }
    }
}

// The swapped hash build probes its buffered left by slot: each left row's
// slot in the left-key map is recorded as the map is built, and a row matches
// iff its slot was hit by the right scan. Duplicate left keys share a slot --
// here every key appears twice, half the table apart, so the two copies land
// in different buffered chunks -- and a null left key must match nothing even
// though its zero-valued cell has a slot like any other.
TEST_CASE("chunked semi/anti join: the swapped hash build probes duplicate and null left keys",
          "[runtime][chunked][join]") {
    constexpr std::int64_t kRightRows = 70'000;  // > kSemiSwapThreshold (65536)
    constexpr std::int64_t kLeftRows = 40'000;
    constexpr std::int64_t kDistinct = kLeftRows / 2;

    Column<std::int64_t> right_id;
    right_id.reserve(kRightRows);
    for (std::int64_t r = 0; r < kRightRows; ++r) {
        right_id.push_back(r * 2);  // even keys 0 .. 139998, zero included
    }
    runtime::Table right;
    right.add_column("id", std::move(right_id));

    // Left row i holds key i % kDistinct, except a far outlier that widens the
    // key span past the dense bitmap's gate (the hash path, q04's), and every
    // 777th row is null.
    const auto left_key = [](std::int64_t i) -> std::int64_t {
        return i == kLeftRows - 1 ? 100'000'000 : i % kDistinct;
    };
    const auto left_null = [](std::int64_t i) { return i % 777 == 0; };
    Column<std::int64_t> left_id;
    Column<std::int64_t> row_no;
    runtime::ValidityBitmap left_valid;
    for (std::int64_t i = 0; i < kLeftRows; ++i) {
        left_id.push_back(left_null(i) ? 0 : left_key(i));
        left_valid.push_back(!left_null(i));
        row_no.push_back(i);
    }
    runtime::Table left;
    left.add_column("id", std::move(left_id));
    left.columns[0].validity = ibex::runtime::Nullness::fresh(std::move(left_valid));
    left.add_column("row_no", std::move(row_no));

    runtime::TableRegistry registry;
    registry.emplace("lhs", std::move(left));
    registry.emplace("rhs", std::move(right));

    const auto matches = [&](std::int64_t i) {
        const std::int64_t id = left_key(i);
        return !left_null(i) && id % 2 == 0 && id / 2 < kRightRows;
    };
    for (const char* query : {"lhs semi join rhs on id;", "lhs anti join rhs on id;"}) {
        INFO(query);
        const bool semi = std::string_view{query}.find("semi") != std::string_view::npos;
        runtime::Table out;
        {
            const ChunkGrainGuard guard("2003");
            out = run(query, registry);
        }
        const auto* rows = std::get_if<Column<std::int64_t>>(out.find("row_no"));
        REQUIRE(rows != nullptr);
        std::vector<std::int64_t> expected;
        for (std::int64_t i = 0; i < kLeftRows; ++i) {
            if (matches(i) == semi) {
                expected.push_back(i);
            }
        }
        REQUIRE(std::vector<std::int64_t>(rows->begin(), rows->end()) == expected);
    }
}

TEST_CASE("chunked source groups two categorical keys identically to one chunk",
          "[runtime][chunked][categorical]") {
    // Two Categorical key columns is the shape that broke: interning column 0
    // returned a pointer into the interning state, and interning column 1 grew
    // that state and invalidated it. One chunk never noticed, because nothing
    // read the stale pointer before it was rebuilt.
    // Three categorical key columns with sizeable dictionaries, which is the
    // shape that broke: interning column 0 returned a pointer into the encoder's
    // interning state, and interning column 1 grew that state and invalidated it.
    //
    // The defect was a use-after-free, so where it is caught depends on the
    // build. A local Release run proves nothing — whether the freed buffer still
    // holds its old contents is up to the allocator, and this test passes
    // against the unfixed code there. CI is where it bites: the Debug half of
    // the matrix configures `IBEX_ENABLE_SANITIZERS=ON` on both Linux and macOS,
    // and ASan reports the read deterministically. What found it originally was
    // the PDS-H answer check under IBEX_CHUNK_ROWS, where q7 emitted 8 groups
    // instead of 4.
    constexpr std::size_t kRows = 8000;
    constexpr std::int32_t kDict = 64;
    std::vector<std::string> names;
    names.reserve(static_cast<std::size_t>(kDict));
    for (std::int32_t i = 0; i < kDict; ++i) {
        names.push_back("value-" + std::to_string(i));
    }
    Column<Categorical> a{names, Column<Categorical>::codes_storage{}};
    Column<Categorical> b{names, Column<Categorical>::codes_storage{}};
    Column<Categorical> c{names, Column<Categorical>::codes_storage{}};
    Column<std::int64_t> amount;
    for (std::size_t i = 0; i < kRows; ++i) {
        a.push_code(static_cast<std::int32_t>(i % 5));
        b.push_code(static_cast<std::int32_t>((i / 5) % 7));
        c.push_code(static_cast<std::int32_t>((i / 35) % 11));
        amount.push_back(1);
    }
    runtime::Table table;
    table.add_column("a", std::move(a));
    table.add_column("b", std::move(b));
    table.add_column("c", std::move(c));
    table.add_column("amount", std::move(amount));

    runtime::TableRegistry registry;
    registry.emplace("t", table);
    const std::string query = "t[select { n = sum(amount) }, by { a, b, c }];";

    const auto whole = run(query, registry);
    for (const char* grain : {"1000", "137", "17", "1"}) {
        const ChunkGrainGuard guard{grain};
        const auto chunked = run(query, registry);
        INFO("grain " << grain);
        // Same groups, in the same order, with the same sums: a lost group
        // shows up as extra rows, a mis-hashed key as a different count.
        REQUIRE(chunked.rows() == whole.rows());  // NOLINT
        auto mismatch = runtime::compare_tables(whole, chunked);
        if (mismatch.has_value()) {
            FAIL(mismatch->message());
        }
    }
}

TEST_CASE("chunked source preserves validity across a concatenating operator",
          "[runtime][chunked][validity]") {
    // `order` buffers every chunk and concatenates. The concat appended column
    // values but not validity, so the result kept only the FIRST chunk's bitmap
    // and every row past it read as null.
    constexpr std::size_t kRows = 3000;
    Column<std::int64_t> key;
    Column<double> value;
    runtime::ValidityBitmap valid;
    for (std::size_t i = 0; i < kRows; ++i) {
        key.push_back(static_cast<std::int64_t>(kRows - i));  // descending: every row moves
        value.push_back(static_cast<double>(i));
        valid.push_back(i % 7 != 2);
    }
    runtime::Table table;
    table.add_column("key", std::move(key));
    table.add_column("value", std::move(value));
    table.columns[1].validity = ibex::runtime::Nullness::fresh(std::move(valid));

    runtime::TableRegistry registry;
    registry.emplace("t", table);
    const std::string query = "t[order { key asc }];";

    const auto whole = run(query, registry);
    for (const char* grain : {"1000", "137", "64", "63"}) {
        const ChunkGrainGuard guard{grain};
        const auto chunked = run(query, registry);
        INFO("grain " << grain);
        auto mismatch = runtime::compare_tables(whole, chunked);
        if (mismatch.has_value()) {
            FAIL(mismatch->message());
        }
    }
}

TEST_CASE("chunked source preserves validity that appears only in a later chunk",
          "[runtime][chunked][validity]") {
    // The backfill direction: the first chunk has no bitmap at all, so one must
    // be built for the rows already appended before the later chunk's bits can
    // be added. Getting the row count wrong here silently nulls the head of the
    // column, which the test above cannot see.
    constexpr std::size_t kRows = 600;
    Column<std::int64_t> key;
    Column<double> value;
    runtime::ValidityBitmap valid;
    for (std::size_t i = 0; i < kRows; ++i) {
        key.push_back(static_cast<std::int64_t>(kRows - i));
        value.push_back(static_cast<double>(i));
        valid.push_back(i < 500);  // nulls only in the tail
    }
    runtime::Table table;
    table.add_column("key", std::move(key));
    table.add_column("value", std::move(value));
    table.columns[1].validity = ibex::runtime::Nullness::fresh(std::move(valid));

    runtime::TableRegistry registry;
    registry.emplace("t", table);
    const std::string query = "t[order { key asc }];";

    const auto whole = run(query, registry);
    for (const char* grain : {"250", "100", "64"}) {
        const ChunkGrainGuard guard{grain};
        const auto chunked = run(query, registry);
        INFO("grain " << grain);
        auto mismatch = runtime::compare_tables(whole, chunked);
        if (mismatch.has_value()) {
            FAIL(mismatch->message());
        }
    }
}

TEST_CASE("chunked distinct dedups across a serial-then-parallel transition",
          "[runtime][chunked][distinct]") {
    // Distinct's packed path keeps two dedup stores that cannot see each other:
    // `seen` for the serial branch, one set per partition for the parallel one.
    // Its row gate is evaluated per chunk until the parallel path first runs,
    // so a chunk UNDER the gate dedups into `seen` and leaves the operator
    // still unactivated -- and the next chunk over the gate is then the first
    // parallel use, against empty partitions. Every value the serial chunk
    // already emitted is inserted afresh and emitted a second time.
    //
    // The shape is a small chunk ahead of a large one, which any filter with
    // uneven selectivity produces: here 5000 rows survive chunk 0 (under the
    // 32768 gate) and 40000 survive chunk 1 (over it). Deliberately NOT a
    // uniform grain -- equal chunks are all on one side of the gate and the
    // transition never happens.
    constexpr std::size_t kRows = 120000;
    constexpr std::size_t kFirstChunk = 40000;
    Column<std::int64_t> a;
    Column<std::int64_t> b;
    Column<std::int64_t> keep;
    for (std::size_t i = 0; i < kRows; ++i) {
        a.push_back(static_cast<std::int64_t>(i % 100));
        b.push_back(7);  // a second column, so the key packs rather than taking
                         // the single-column path -- which has a parallel branch
                         // of its own, covered by the next two cases
        keep.push_back(i < kFirstChunk ? (i % 8 == 0 ? 1 : 0) : 1);
    }
    runtime::Table table;
    table.add_column("a", std::move(a));
    table.add_column("b", std::move(b));
    table.add_column("keep", std::move(keep));

    runtime::TableRegistry registry;
    registry.emplace("t", std::move(table));
    const std::string query = "t[filter keep == 1][distinct { a, b }];";

    const auto whole = run(query, registry);
    REQUIRE(whole.rows() == 100);  // a is i % 100, b constant

    const ChunkGrainGuard guard{"40000"};
    const auto chunked = run(query, registry);
    // Against the unfixed operator this is 125: the 25 values chunk 0 emitted
    // serially come back a second time from the first parallel chunk.
    REQUIRE(chunked.rows() == whole.rows());
    auto mismatch = runtime::compare_tables(whole, chunked);
    if (mismatch.has_value()) {
        FAIL(mismatch->message());
    }
}

TEST_CASE("chunked single-column distinct dedups across a serial-then-parallel transition",
          "[runtime][chunked][distinct]") {
    // The twin of the packed case above, for the one-column typed store. It has
    // the same two invisible-to-each-other halves -- `seen` for the serial
    // branch, one set per partition for the parallel one -- so it has the same
    // hazard: a chunk under the row gate dedups into `seen` while leaving the
    // operator unactivated, and the first chunk over the gate then partitions
    // against empty sets and re-emits everything the serial chunk accepted.
    //
    // Same shape as the packed test: 5000 rows survive chunk 0 (under the 32768
    // gate) and 40000 survive chunk 1 (over it).
    constexpr std::size_t kRows = 120000;
    constexpr std::size_t kFirstChunk = 40000;
    Column<std::int64_t> a;
    Column<std::int64_t> keep;
    for (std::size_t i = 0; i < kRows; ++i) {
        a.push_back(static_cast<std::int64_t>(i % 100));
        keep.push_back(i < kFirstChunk ? (i % 8 == 0 ? 1 : 0) : 1);
    }
    runtime::Table table;
    table.add_column("a", std::move(a));
    table.add_column("keep", std::move(keep));

    runtime::TableRegistry registry;
    registry.emplace("t", std::move(table));
    const std::string query = "t[filter keep == 1][select { a }][distinct { a }];";

    const auto whole = run(query, registry);
    REQUIRE(whole.rows() == 100);

    const ChunkGrainGuard guard{"40000"};
    const auto chunked = run(query, registry);
    REQUIRE(chunked.rows() == whole.rows());
    auto mismatch = runtime::compare_tables(whole, chunked);
    if (mismatch.has_value()) {
        FAIL(mismatch->message());
    }
}

TEST_CASE("chunked single-column distinct migrates partitioned values on a null chunk",
          "[runtime][chunked][distinct][validity]") {
    // The typed stores hold raw values and cannot express null, so the first
    // null-bearing chunk migrates whatever they hold into the validity-aware
    // generic index. Once the parallel path has run those values live in
    // `parts`, NOT in `seen` -- a migration that reads only `seen` seeds
    // nothing, and every value the threaded chunks emitted comes back a second
    // time.
    //
    // This needs chunks that DIFFER in whether they carry a bitmap at all,
    // which slicing one column cannot produce: an all-valid slice of a
    // null-bearing column still carries its bitmap, so every chunk would take
    // the generic path and the typed store would never run. A chunked extern
    // source can, and it is also the real shape -- a Parquet row group with
    // null-free stats yields a column with no validity, and a later row group
    // is then the first to carry one.
    constexpr std::size_t kFirstChunk = 40000;  // over the parallel path's row gate
    constexpr std::int64_t kValues = 100;

    runtime::ExternRegistry externs;
    externs.register_chunked_table("null_tail_keys", [&](const runtime::ExternArgs&) {
        std::vector<runtime::Chunk> chunks;

        runtime::Chunk dense;
        runtime::ColumnEntry dense_entry;
        dense_entry.name = "a";
        dense_entry.column = std::make_shared<runtime::ColumnValue>(Column<std::int64_t>{});
        auto& dense_col = std::get<Column<std::int64_t>>(*dense_entry.column);
        dense_col.reserve(kFirstChunk);
        for (std::size_t i = 0; i < kFirstChunk; ++i) {
            dense_col.push_back(static_cast<std::int64_t>(i) % kValues);
        }
        dense.columns.push_back(std::move(dense_entry));
        chunks.push_back(std::move(dense));

        // The first chunk to carry a bitmap: one repeat, one null, one repeat.
        runtime::Chunk nullable;
        runtime::ColumnEntry nullable_entry;
        nullable_entry.name = "a";
        nullable_entry.column =
            std::make_shared<runtime::ColumnValue>(Column<std::int64_t>{5, 7, 0});
        runtime::ValidityBitmap valid;
        valid.push_back(true);
        valid.push_back(false);
        valid.push_back(true);
        nullable_entry.validity = ibex::runtime::Nullness::fresh(std::move(valid));
        nullable.columns.push_back(std::move(nullable_entry));
        chunks.push_back(std::move(nullable));

        return std::expected<runtime::OperatorPtr, std::string>{
            std::make_unique<VectorSource>(std::move(chunks))};
    });

    const auto result = run_extern(
        "extern fn null_tail_keys() -> DataFrame from \"x.hpp\"; "
        "null_tail_keys()[distinct { a }];",
        externs);

    // The 100 values of the dense chunk, plus the null. The nullable chunk's 5
    // and 0 are repeats, and a migration that seeded only `seen` emits both
    // again for 103 rows -- which is what this asserted against before the
    // partitions were seeded too.
    REQUIRE(result.rows() == static_cast<std::size_t>(kValues) + 1);
}

TEST_CASE("chunked single-column distinct keeps one NaN across a null-chunk migration",
          "[runtime][chunked][distinct][validity][nan]") {
    // The typed double store holds one NaN; the first null-bearing chunk
    // migrates it into the generic index, which must hash it as the same key
    // a later NaN of a DIFFERENT payload probes with -- every NaN is one key.
    runtime::ExternRegistry externs;
    externs.register_chunked_table("nan_tail_keys", [&](const runtime::ExternArgs&) {
        std::vector<runtime::Chunk> chunks;
        runtime::Chunk dense;
        runtime::ColumnEntry dense_entry;
        dense_entry.name = "a";
        dense_entry.column = std::make_shared<runtime::ColumnValue>(
            // Not the canonical quiet NaN: a store that hashes raw bits must
            // not happen to agree with the canonical hash.
            Column<double>{1.5, std::bit_cast<double>(std::uint64_t{0x7ff8000000000077ULL}), 2.5});
        dense.columns.push_back(std::move(dense_entry));
        chunks.push_back(std::move(dense));

        runtime::Chunk nullable;
        runtime::ColumnEntry nullable_entry;
        nullable_entry.name = "a";
        nullable_entry.column = std::make_shared<runtime::ColumnValue>(
            Column<double>{std::bit_cast<double>(std::uint64_t{0xfff8000000000042ULL}), 0.0, 2.5});
        runtime::ValidityBitmap valid;
        valid.push_back(true);
        valid.push_back(false);
        valid.push_back(true);
        nullable_entry.validity = ibex::runtime::Nullness::fresh(std::move(valid));
        nullable.columns.push_back(std::move(nullable_entry));
        chunks.push_back(std::move(nullable));
        return std::expected<runtime::OperatorPtr, std::string>{
            std::make_unique<VectorSource>(std::move(chunks))};
    });
    const auto result = run_extern(
        "extern fn nan_tail_keys() -> DataFrame from \"x.hpp\"; nan_tail_keys()[distinct { a }];",
        externs);
    // 1.5, NaN, 2.5 and the null.
    REQUIRE(result.rows() == 4);
}

TEST_CASE("chunked aggregate: moment aggregates agree serially and in parallel",
          "[runtime][chunked][aggregate]") {
    // The Welford/Pébay accumulators live in a per-group SCRATCH region, not in
    // AggSlotCore, so the parallel accumulate -- which works by giving each
    // morsel a private slot array and merging -- needs a private scratch to
    // match. Without one, two morsels accumulate the same group's variance into
    // the same doubles and the answer is silently wrong.
    //
    // Every other test of these aggregates is a handful of rows, which cannot
    // reach that path: it needs >= 65536 rows per morsel and >= 2 morsels. This
    // one is sized to cross it, with few enough groups that the merge-to-scan
    // gate lets it through.
    constexpr std::size_t kRows = 400000;
    constexpr std::int64_t kGroups = 4;
    Column<std::int64_t> key;
    Column<double> value;
    for (std::size_t i = 0; i < kRows; ++i) {
        key.push_back(static_cast<std::int64_t>(i) % kGroups);
        // Spread and asymmetric, so skew and kurtosis are not trivially zero.
        const auto x = static_cast<double>(i % 1000);
        value.push_back((x * x) / 100.0);
    }
    runtime::Table table;
    table.add_column("k", std::move(key));
    table.add_column("v", std::move(value));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(table));

    // TWO queries on purpose. `agg_is_combinable` excludes skew and kurtosis, so
    // a query containing either declines the parallel accumulate for ALL of its
    // aggregates -- putting them together would test the serial path twice and
    // pass against a broken parallel one. Only the first query below reaches the
    // private-scratch merge; the second covers the wider scratch stride.
    const std::string parallel_query = "t[select { s = std(v), n = count(v) }, by { k }];";
    const std::string serial_query = "t[select { sk = skew(v), ku = kurtosis(v) }, by { k }];";

    const auto run_with = [&](const std::string& query, bool parallel) {
        auto program = parser::parse(query);
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        runtime::ExecutionContext exec;
        exec.parallel_threads = (parallel) ? 0 : 1;
        auto result = runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
        REQUIRE(result.has_value());
        return std::move(*result);
    };

    const auto serial = run_with(parallel_query, false);
    const auto parallel = run_with(parallel_query, true);
    REQUIRE(serial.rows() == static_cast<std::size_t>(kGroups));
    REQUIRE(parallel.rows() == serial.rows());

    // Not bit-equality: a parallel reduction sums in a different order, and the
    // operator's own contract only promises the same answer to within the last
    // ulps (run-to-run stable, which is the property that matters).
    for (const char* name : {"s"}) {
        const auto* a = std::get_if<Column<double>>(serial.find(name));
        const auto* b = std::get_if<Column<double>>(parallel.find(name));
        REQUIRE(a != nullptr);
        REQUIRE(b != nullptr);
        for (std::size_t i = 0; i < a->size(); ++i) {
            INFO("column " << name << " row " << i);
            REQUIRE((*a)[i] != 0.0);  // a zero here would pass vacuously
            REQUIRE(std::abs((*a)[i] - (*b)[i]) <= 1e-9 * std::abs((*a)[i]));
        }
    }

    // Skew and kurtosis stay serial, but they use the same scratch region at a
    // wider stride, so a mis-sized or mis-offset layout shows up here.
    const auto moments = run_with(serial_query, true);
    REQUIRE(moments.rows() == static_cast<std::size_t>(kGroups));
    for (const char* name : {"sk", "ku"}) {
        const auto* col = std::get_if<Column<double>>(moments.find(name));
        REQUIRE(col != nullptr);
        for (std::size_t i = 0; i < col->size(); ++i) {
            INFO("column " << name << " row " << i);
            REQUIRE(std::isfinite((*col)[i]));
            REQUIRE((*col)[i] != 0.0);
        }
    }
}

TEST_CASE("chunked Decimal sum and mean stream without materializing input",
          "[runtime][chunked][aggregate][decimal]") {
    constexpr std::size_t kRows = 200'000;
    const DecimalType type{.precision = 8, .scale = 2};
    auto value = runtime::make_decimal_column(type);
    value.resize(kRows, Decimal{1});  // 0.01 per row
    runtime::Table table;
    table.add_column("x", std::move(value));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(table));

    const ChunkGrainGuard guard{"1024"};
    const auto sum = run("t[select { total = sum(x) }];", registry);
    const auto* total = std::get_if<Column<Decimal>>(sum.find("total"));
    REQUIRE(total != nullptr);
    CHECK(runtime::decimal_type_of(*total) == (DecimalType{.precision = 38, .scale = 2}));
    CHECK((*total)[0].units == 200'000);

    const auto mean = run("t[select { average = mean(x) }];", registry);
    const auto* average = std::get_if<Column<double>>(mean.find("average"));
    REQUIRE(average != nullptr);
    CHECK((*average)[0] == 0.01);
}

TEST_CASE("chunked aggregate: output emission agrees serially and in parallel",
          "[runtime][chunked][aggregate]") {
    // `build_output_chunk` emits as `(output column x group range)` tasks.
    // Each task owns a disjoint slice of one column's buffer, so tasks cannot
    // race -- but a task that reads the wrong index (its own `ci` against
    // another column's source array, or its `g` against another range)
    // produces a plausible-looking chunk with the values of a neighbour. Only
    // a run with enough groups to cross the gate can see it: the emit stays
    // serial below `parallel_min_rows` groups, and every other aggregate test
    // has a handful of groups. `kGroups` is deliberately not a multiple of 64,
    // so the final partial validity word is covered too.
    constexpr std::size_t kRows = 300000;
    constexpr std::int64_t kGroups = 100000;
    Column<std::int64_t> k1;
    Column<std::int64_t> k2;
    Column<std::int64_t> v;
    for (std::size_t i = 0; i < kRows; ++i) {
        const auto g = static_cast<std::int64_t>(i) % kGroups;
        // Two DIFFERENT key columns: a column that emitted the other key's
        // values would still look well-formed.
        k1.push_back(g);
        k2.push_back(-g - 1);
        v.push_back(g * 3);
    }
    runtime::Table table;
    table.add_column("k1", std::move(k1));
    table.add_column("k2", std::move(k2));
    table.add_column("v", std::move(v));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(table));

    const std::string query =
        "t[select { n = count(v), s = sum(v), lo = min(v), hi = max(v) }, by { k1, k2 }];";

    const auto run_with = [&](bool parallel) {
        auto program = parser::parse(query);
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        runtime::ExecutionContext exec;
        exec.parallel_threads = (parallel) ? 0 : 1;
        auto result = runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
        REQUIRE(result.has_value());
        return std::move(*result);
    };

    const auto serial = run_with(false);
    const auto parallel = run_with(true);
    REQUIRE(serial.rows() == static_cast<std::size_t>(kGroups));
    REQUIRE(parallel.rows() == serial.rows());

    // Integer aggregates, so this is exact equality -- and row-for-row, because
    // the emit order is the group order whichever worker gets the column.
    for (const char* name : {"k1", "k2", "n", "s", "lo", "hi"}) {
        const auto* a = std::get_if<Column<std::int64_t>>(serial.find(name));
        const auto* b = std::get_if<Column<std::int64_t>>(parallel.find(name));
        REQUIRE(a != nullptr);
        REQUIRE(b != nullptr);
        REQUIRE(a->size() == static_cast<std::size_t>(kGroups));
        for (std::size_t i = 0; i < a->size(); ++i) {
            INFO("column " << name << " row " << i);
            REQUIRE((*a)[i] == (*b)[i]);
        }
    }
}

TEST_CASE("chunked aggregate: a narrow output still emits over the whole pool",
          "[runtime][chunked][aggregate]") {
    // The shape the range split exists for. One key plus one aggregate is two
    // output columns, so a column-per-task emit could use at most two workers
    // however many groups there are -- and this is the common wide-output
    // shape in PDS-H (q18's `sum(l_quantity) by l_orderkey`, q21's
    // `count() by l_orderkey`), at millions of groups.
    //
    // Correctness here is the same claim as the sibling test above, but the
    // arrangement is the interesting one: with two columns and ~70k groups
    // there are far MORE tasks than columns, so a task's `lo`/`hi` is what
    // separates it from its neighbours rather than its column index.
    constexpr std::size_t kGroups = 70'003;  // > parallel_min_rows, and prime
    constexpr std::size_t kRows = 3 * kGroups;
    Column<std::int64_t> key;
    Column<double> value;
    runtime::ValidityBitmap valid;
    key.reserve(kRows);
    value.reserve(kRows);
    for (std::size_t i = 0; i < kRows; ++i) {
        key.push_back(static_cast<std::int64_t>(i % kGroups));
        value.push_back(static_cast<double>(i) * 0.5);
        // Every value of one whole group in every 97 is null, so `min` reports
        // an invalid group -- the branch the emit's word-wise "did any range
        // clear a bit" scan exists for, and one that a all-valid input leaves
        // untested.
        valid.push_back((i % kGroups) % 97 != 5);
    }
    runtime::Table table;
    table.add_column("k", std::move(key));
    table.add_column("v", std::move(value));
    table.columns[1].validity = ibex::runtime::Nullness::fresh(std::move(valid));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(table));

    const std::string query = "t[select { lo = min(v) }, by { k }];";

    const auto run_with = [&](bool parallel) {
        auto program = parser::parse(query);
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        runtime::ExecutionContext exec;
        exec.parallel_threads = (parallel) ? 0 : 1;
        auto result = runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
        REQUIRE(result.has_value());
        return std::move(*result);
    };

    const auto serial = run_with(false);
    const auto parallel = run_with(true);
    REQUIRE(serial.rows() == kGroups);
    REQUIRE(parallel.rows() == kGroups);

    const auto* keys_s = std::get_if<Column<std::int64_t>>(serial.find("k"));
    const auto* keys_p = std::get_if<Column<std::int64_t>>(parallel.find("k"));
    const auto* lo_s = std::get_if<Column<double>>(serial.find("lo"));
    const auto* lo_p = std::get_if<Column<double>>(parallel.find("lo"));
    REQUIRE(keys_s != nullptr);
    REQUIRE(keys_p != nullptr);
    REQUIRE(lo_s != nullptr);
    REQUIRE(lo_p != nullptr);

    // The null groups must survive as nulls, in both runs, at the same rows --
    // a validity word written by the wrong range would move them.
    // A null group means the emit attached a validity bitmap; both runs must
    // agree that it did.
    REQUIRE(serial.columns[1].validity.has_value());
    REQUIRE(parallel.columns[1].validity.has_value());
    const auto& valid_s = *serial.columns[1].validity;
    const auto& valid_p = *parallel.columns[1].validity;
    REQUIRE(valid_s.size() == kGroups);
    REQUIRE(valid_p.size() == kGroups);
    // Asserted against a HAND-COMPUTED answer, not just against each other:
    // serial and parallel now share one task grid, so an index that is wrong
    // in the same way in both would agree with itself. Group g is first seen
    // at row g, so the group order is ascending; its rows are g, g + kGroups,
    // g + 2*kGroups, whose values are (row * 0.5) -- so the minimum is g/2.
    std::size_t nulls = 0;
    for (std::size_t i = 0; i < kGroups; ++i) {
        INFO("row " << i);
        REQUIRE((*keys_s)[i] == static_cast<std::int64_t>(i));
        REQUIRE((*keys_p)[i] == static_cast<std::int64_t>(i));
        REQUIRE(valid_s[i] == valid_p[i]);
        REQUIRE(valid_s[i] == (i % 97 != 5));
        if (!valid_s[i]) {
            ++nulls;
            continue;
        }
        REQUIRE((*lo_s)[i] == static_cast<double>(i) * 0.5);
        REQUIRE((*lo_p)[i] == static_cast<double>(i) * 0.5);
    }
    // The null groups are the point of the validity assertions above, so fail
    // loudly rather than silently if the input stopped producing any.
    REQUIRE(nulls > 0);
    REQUIRE(nulls == (kGroups + 91) / 97);
}

TEST_CASE("chunked aggregate: clustered integer counts merge runs across chunks",
          "[runtime][chunked][aggregate]") {
    constexpr std::size_t kRows = 300'000;
    Column<std::int64_t> keys;
    keys.reserve(kRows);
    for (std::size_t row = 0; row < kRows; ++row) {
        keys.push_back(static_cast<std::int64_t>(row / 4));
    }
    runtime::Table table;
    table.add_column("k", std::move(keys));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(table));
    const std::string query = "t[select { n = count() }, by { k }];";

    const auto whole = run(query, registry);
    // Deliberately not divisible by the four-row run length: every boundary
    // bisects a group, so the per-chunk summaries must coalesce it exactly.
    const ChunkGrainGuard guard{"70001"};
    const auto chunked = run(query, registry);
    REQUIRE(chunked.rows() == 75'000);
    auto mismatch = runtime::compare_tables(whole, chunked);
    if (mismatch.has_value()) {
        FAIL(mismatch->message());
    }
}

TEST_CASE("chunked aggregate: a clustered sum's map-free merge equals serial, in order or not",
          "[runtime][chunked][aggregate]") {
    // q18's shape: sum(Double) by one Int64 key, streamed in chunks, which
    // takes the async hot path. Its cold merge skips the hash map while a
    // partition's keys never decrease, and indexes what it has the moment one
    // does. Chunks of 70001 rows cut three-row key runs, so a group's rows
    // arrive in two jobs. The second shape goes backwards part way through,
    // into groups that already exist, then on to new ones: without the switch
    // to the map those rows would become duplicate groups. The sums are
    // order-sensitive, so bit equality also pins the order records are added.
    constexpr std::int64_t kRows = 400'000;
    const auto clustered = [](std::int64_t row) { return row / 3; };
    const auto backwards = [](std::int64_t row) {
        if (row >= 240'000 && row < 300'000) {
            return (row / 3) % 5'000;
        }
        return row / 3;
    };
    for (const bool goes_backwards : {false, true}) {
        INFO("goes backwards: " << goes_backwards);
        runtime::TableRegistry registry;
        {
            Column<std::int64_t> g;
            Column<double> v;
            for (std::int64_t row = 0; row < kRows; ++row) {
                g.push_back(goes_backwards ? backwards(row) : clustered(row));
                v.push_back(1e9 + (static_cast<double>(row % 991) * 0.125));
            }
            runtime::Table t;
            t.add_column("g", std::move(g));
            t.add_column("v", std::move(v));
            registry.emplace("t", std::move(t));
        }
        auto program = parser::parse("t[select { s = sum(v) }, by { g }];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());

        const ChunkGrainGuard guard{"70001"};
        runtime::ExecutionContext serial;
        serial.parallel_threads = 1;
        runtime::ParallelPipelineStats stats;
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.aggregate_phase_policy = unbatched_aggregates();
        parallel.parallel_min_rows = 0;
        parallel.parallel_stats = &stats;
        const auto s = runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, serial);
        const auto p =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
        REQUIRE(s.has_value());
        REQUIRE(p.has_value());
        REQUIRE(stats.parallel_aggregate_partitions.load() > 0);
        // The backwards stretch revisits keys 0..4999, so keys 80000..99999
        // never occur.
        REQUIRE(s->rows() == (goes_backwards ? std::size_t{113'334} : std::size_t{133'334}));
        REQUIRE(p->rows() == s->rows());
        const auto& sg = std::get<Column<std::int64_t>>(*s->find("g"));
        const auto& pg = std::get<Column<std::int64_t>>(*p->find("g"));
        const auto& sv = std::get<Column<double>>(*s->find("s"));
        const auto& pv = std::get<Column<double>>(*p->find("s"));
        for (std::size_t i = 0; i < s->rows(); ++i) {
            INFO("group " << i);
            REQUIRE(sg[i] == pg[i]);
            REQUIRE(sv[i] == pv[i]);
        }
    }
}

TEST_CASE("chunked aggregate: an Int64 sum by one Int64 key streams through the hot table",
          "[runtime][chunked][aggregate]") {
    // q18 since l_quantity became Int64: sum(Int64) by one Int64 key. The
    // async hot table used to admit only Double sums, so this shape fell back
    // to three pool barriers per chunk -- 1,556 of them at SF-8 on Polars'
    // 122,880-row row groups, and 4.8x the Double query's time. The values
    // sit above 2^53, so a sum that went through `double_value` anywhere
    // (they share storage in AggSlotCore) cannot come out exact. Expected
    // sums are computed here, in first-seen order, not by another engine run.
    constexpr std::int64_t kRows = 400'000;
    constexpr std::int64_t kBase = std::int64_t{3'000'000'000'000'000};
    const auto clustered = [](std::int64_t row) { return row / 3; };
    const auto backwards = [](std::int64_t row) {
        if (row >= 240'000 && row < 300'000) {
            return (row / 3) % 5'000;
        }
        return row / 3;
    };
    for (const bool goes_backwards : {false, true}) {
        INFO("goes backwards: " << goes_backwards);
        runtime::TableRegistry registry;
        std::vector<std::int64_t> want_keys;
        std::map<std::int64_t, std::int64_t> want_sums;
        {
            Column<std::int64_t> g;
            Column<std::int64_t> v;
            for (std::int64_t row = 0; row < kRows; ++row) {
                const std::int64_t key = goes_backwards ? backwards(row) : clustered(row);
                const std::int64_t value = kBase + (row % 991);
                g.push_back(key);
                v.push_back(value);
                if (!want_sums.contains(key)) {
                    want_keys.push_back(key);
                }
                want_sums[key] += value;
            }
            runtime::Table t;
            t.add_column("g", std::move(g));
            t.add_column("v", std::move(v));
            registry.emplace("t", std::move(t));
        }
        auto program = parser::parse("t[select { s = sum(v) }, by { g }];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());

        const ChunkGrainGuard guard{"70001"};
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.parallel_min_rows = 0;
        auto profile = std::make_shared<runtime::ExecutionProfileState>(/*worker_budget=*/8,
                                                                        /*report=*/false);
        parallel.execution_profile = profile;
        const auto p =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
        REQUIRE(p.has_value());

        // The hot table submits one task per chunk and joins once at end of
        // stream (the Double path counts the same single barrier). The
        // per-chunk fallback parks at two barriers per chunk: 12 here.
        const auto rows = profile->snapshot();
        const auto discovery = std::ranges::find_if(
            rows, [](const auto& r) { return r.label == "Aggregate.Discovery"; });
        const std::uint64_t discovery_barriers = discovery == rows.end() ? 0 : discovery->barriers;
        CHECK(discovery_barriers <= 1);

        REQUIRE(p->rows() == want_keys.size());
        const auto& pg = std::get<Column<std::int64_t>>(*p->find("g"));
        const auto& pv = std::get<Column<std::int64_t>>(*p->find("s"));
        for (std::size_t i = 0; i < want_keys.size(); ++i) {
            INFO("group " << i);
            REQUIRE(pg[i] == want_keys[i]);
            REQUIRE(pv[i] == want_sums.at(want_keys[i]));
        }
    }
}

TEST_CASE("chunked aggregate: two Int64 keys number groups through a dense pair array",
          "[runtime][chunked][aggregate]") {
    // `by { id4, id5 }` over two small Int64 domains (h2o) numbers its groups
    // through a flat cell array, as two Categorical/Date keys do. Chunks of
    // 70001 rows: the first starts the array, the second widens both bounds
    // (the array is rebuilt from the groups so far), the fourth jumps past the
    // cell budget (the path retires; the hash index is rebuilt from the same
    // groups, and old keys there must not become second groups). A table
    // whose first chunk is sparser than its cells never starts the array.
    // Groups come out in first-seen order with exact sums, at 1 and 8 threads.
    struct Case {
        const char* name;
        std::function<std::pair<std::int64_t, std::int64_t>(std::int64_t)> key;
    };
    const std::vector<Case> cases{
        {"widen then retire",
         [](std::int64_t row) -> std::pair<std::int64_t, std::int64_t> {
             const std::int64_t chunk = row / 70'001;
             if (chunk == 0) {
                 return {(row * 7) % 100, row % 10};
             }
             if (chunk == 1) {
                 return {((row * 7) % 200) - 50, (row % 30) - 10};
             }
             if (chunk == 3 && row % 3 == 0) {
                 return {std::int64_t{1'000'000'000'000} + (row % 5), row % 4};
             }
             return {((row * 11) % 200) - 50, (row % 30) - 10};
         }},
        {"too sparse to start",
         [](std::int64_t row) -> std::pair<std::int64_t, std::int64_t> {
             return {(row * 7919) % 50'000, row % 3};
         }},
    };
    constexpr std::int64_t kRows = 330'000;
    for (const auto& c : cases) {
        INFO(c.name);
        runtime::TableRegistry registry;
        std::vector<std::pair<std::int64_t, std::int64_t>> want_keys;
        std::map<std::pair<std::int64_t, std::int64_t>, std::int64_t> want_sums;
        {
            Column<std::int64_t> a;
            Column<std::int64_t> b;
            Column<std::int64_t> v;
            for (std::int64_t row = 0; row < kRows; ++row) {
                const auto key = c.key(row);
                const std::int64_t value = (row % 997) - 400;
                a.push_back(key.first);
                b.push_back(key.second);
                v.push_back(value);
                if (!want_sums.contains(key)) {
                    want_keys.push_back(key);
                }
                want_sums[key] += value;
            }
            runtime::Table t;
            t.add_column("a", std::move(a));
            t.add_column("b", std::move(b));
            t.add_column("v", std::move(v));
            registry.emplace("t", std::move(t));
        }
        // Two aggregates, so neither the async pair sum nor the owned path
        // claims the query ahead of the dense array.
        auto program = parser::parse("t[select { s = sum(v), n = count() }, by { a, b }];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        const ChunkGrainGuard guard{"70001"};
        for (const std::size_t threads : {std::size_t{1}, std::size_t{8}}) {
            INFO("threads " << threads);
            runtime::ExecutionContext exec;
            exec.parallel_threads = threads;
            exec.parallel_min_rows = 0;
            const auto out =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
            REQUIRE(out.has_value());
            REQUIRE(out->rows() == want_keys.size());
            const auto& pa = std::get<Column<std::int64_t>>(*out->find("a"));
            const auto& pb = std::get<Column<std::int64_t>>(*out->find("b"));
            const auto& ps = std::get<Column<std::int64_t>>(*out->find("s"));
            for (std::size_t i = 0; i < want_keys.size(); ++i) {
                INFO("group " << i);
                REQUIRE(pa[i] == want_keys[i].first);
                REQUIRE(pb[i] == want_keys[i].second);
                REQUIRE(ps[i] == want_sums.at(want_keys[i]));
            }
        }
    }
}

TEST_CASE("chunked aggregate: an Int64 sum by two Int64 keys streams through the pair path",
          "[runtime][chunked][aggregate]") {
    // q20's shape since l_quantity became Int64: sum(Int64) by (l_partkey,
    // l_suppkey). The async pair path (one task per chunk routing records to
    // their owner, one join at end of stream) admitted only Double sums, like
    // the hot table above did. Keys repeat far apart, so every group's rows
    // span several chunk jobs and the owners' merge adds them. Values sit
    // above 2^53, so a sum that went through `double_value` cannot come out
    // exact. Expected sums are computed here, in first-seen order.
    constexpr std::int64_t kRows = 400'000;
    constexpr std::int64_t kBase = std::int64_t{3'000'000'000'000'000};
    runtime::TableRegistry registry;
    std::vector<std::pair<std::int64_t, std::int64_t>> want_keys;
    std::map<std::pair<std::int64_t, std::int64_t>, std::int64_t> want_sums;
    {
        Column<std::int64_t> a;
        Column<std::int64_t> b;
        Column<std::int64_t> v;
        for (std::int64_t row = 0; row < kRows; ++row) {
            const std::pair<std::int64_t, std::int64_t> key{(row * 7) % 20'011, row % 4};
            const std::int64_t value = kBase + (row % 991);
            a.push_back(key.first);
            b.push_back(key.second);
            v.push_back(value);
            if (!want_sums.contains(key)) {
                want_keys.push_back(key);
            }
            want_sums[key] += value;
        }
        runtime::Table t;
        t.add_column("a", std::move(a));
        t.add_column("b", std::move(b));
        t.add_column("v", std::move(v));
        registry.emplace("t", std::move(t));
    }
    auto program = parser::parse("t[select { s = sum(v) }, by { a, b }];");
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());

    const ChunkGrainGuard guard{"70001"};
    runtime::ExecutionContext parallel;
    parallel.parallel_threads = 8;
    parallel.aggregate_phase_policy = unbatched_aggregates();
    parallel.parallel_min_rows = 0;
    auto profile = std::make_shared<runtime::ExecutionProfileState>(/*worker_budget=*/8,
                                                                    /*report=*/false);
    parallel.execution_profile = profile;
    const auto p = runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
    REQUIRE(p.has_value());

    // One end-of-stream join, however many chunks; the per-chunk fallback
    // parks at pool barriers for every chunk.
    const auto rows = profile->snapshot();
    const auto discovery =
        std::ranges::find_if(rows, [](const auto& r) { return r.label == "Aggregate.Discovery"; });
    const std::uint64_t discovery_barriers = discovery == rows.end() ? 0 : discovery->barriers;
    CHECK(discovery_barriers <= 1);

    REQUIRE(p->rows() == want_keys.size());
    const auto& pa = std::get<Column<std::int64_t>>(*p->find("a"));
    const auto& pb = std::get<Column<std::int64_t>>(*p->find("b"));
    const auto& pv = std::get<Column<std::int64_t>>(*p->find("s"));
    for (std::size_t i = 0; i < want_keys.size(); ++i) {
        INFO("group " << i);
        REQUIRE(pa[i] == want_keys[i].first);
        REQUIRE(pb[i] == want_keys[i].second);
        REQUIRE(pv[i] == want_sums.at(want_keys[i]));
    }
}

TEST_CASE("zero fused tail retains typed columns", "[schema][tail]") {
    for (const char* grain : {"1", "16"}) {
        ChunkGrainGuard guard(grain);
        for (const char* predicate : {"v > 0", "v > 100"}) {
            INFO(grain << ": " << predicate);
            runtime::Table table;
            table.add_column("v", Column<std::int64_t>{10, 20});
            auto out = run(std::string("t[filter ") + predicate + ", tail 0];", {{"t", table}});
            CHECK(out.rows() == 0);
            REQUIRE(out.columns.size() == 1);
            CHECK(out.columns[0].name == "v");
            CHECK(std::holds_alternative<Column<std::int64_t>>(*out.find("v")));
            auto total = run("t[select { n = count(), s = sum(v) }];", {{"t", out}});
            REQUIRE(total.rows() == 1);
            CHECK(std::get<Column<std::int64_t>>(*total.find("n"))[0] == 0);
            CHECK(std::get<Column<std::int64_t>>(*total.find("s"))[0] == 0);  // sum of none
        }
    }
}

TEST_CASE("empty order retains typed columns", "[schema][order]") {
    runtime::Table table;
    table.add_column("v", Column<std::int64_t>{});
    table.add_column("s", Column<std::string>{});
    for (const char* query : {"t[order v];", "t[order s desc];", "t[order];"}) {
        INFO(query);
        auto out = run(query, {{"t", table}});
        CHECK(out.rows() == 0);
        REQUIRE(out.columns.size() == 2);
        CHECK(out.columns[0].name == "v");
        CHECK(out.columns[1].name == "s");
        CHECK(std::holds_alternative<Column<std::int64_t>>(*out.find("v")));
        CHECK(std::holds_alternative<Column<std::string>>(*out.find("s")));
        auto total = run("t[select { n = count(), s = sum(v) }];", {{"t", out}});
        REQUIRE(total.rows() == 1);
        CHECK(std::get<Column<std::int64_t>>(*total.find("n"))[0] == 0);
        CHECK(std::get<Column<std::int64_t>>(*total.find("s"))[0] == 0);  // sum of none
    }
}

TEST_CASE("empty distinct retains typed columns", "[schema][distinct]") {
    runtime::Table table;
    table.add_column("k", Column<std::int64_t>{});
    table.add_column("v", Column<std::int64_t>{});
    table.add_column("s", Column<std::string>{});
    for (const char* query : {"t[distinct k];", "t[distinct { k, v }];", "t[distinct { k, s }];"}) {
        INFO(query);
        auto out = run(query, {{"t", table}});
        CHECK(out.rows() == 0);
        REQUIRE(out.find("k") != nullptr);
        CHECK(std::holds_alternative<Column<std::int64_t>>(*out.find("k")));
        auto total = run("t[select { n = count(), s = sum(k) }];", {{"t", out}});
        REQUIRE(total.rows() == 1);
        CHECK(std::get<Column<std::int64_t>>(*total.find("n"))[0] == 0);
        CHECK(std::get<Column<std::int64_t>>(*total.find("s"))[0] == 0);  // sum of none
    }
}

TEST_CASE("empty swapped inner join retains typed columns", "[schema][join]") {
    runtime::Table left;
    left.add_column("k", Column<std::int64_t>{1, 2});
    left.add_column("v", Column<double>{10.0, 20.0});
    runtime::Table right;
    right.add_column("k", Column<std::int64_t>{std::vector<std::int64_t>(70'000, 7)});
    right.add_column("s", Column<std::string>{std::vector<std::string>(70'000, "x")});
    for (const char* grain : {"0", "1024"}) {
        ChunkGrainGuard guard(grain);
        auto out = run("a join b on k;", {{"a", left}, {"b", right}});
        CHECK(out.rows() == 0);
        REQUIRE(out.columns.size() == 3);
        REQUIRE(out.find("k") != nullptr);
        REQUIRE(out.find("v") != nullptr);
        REQUIRE(out.find("s") != nullptr);
        CHECK(std::holds_alternative<Column<double>>(*out.find("v")));
        CHECK(std::holds_alternative<Column<std::string>>(*out.find("s")));
        auto total = run("t[select { n = count(), s = sum(v) }];", {{"t", out}});
        REQUIRE(total.rows() == 1);
        CHECK(std::get<Column<std::int64_t>>(*total.find("n"))[0] == 0);
        CHECK(std::get<Column<double>>(*total.find("s"))[0] == 0.0);  // sum of none
    }
}

TEST_CASE("empty join probe retains the first chunk identity", "[schema][join][identity]") {
    runtime::Table right;
    right.add_column("k", Column<std::int64_t>{7});
    std::vector<runtime::Chunk> inputs;
    for (std::size_t i = 0; i < 2; ++i) {
        runtime::Chunk chunk;
        chunk.add_column("k", Column<std::int64_t>{1});
        chunk.add_column("v", Column<double>{10.0});
        chunk.sequence = 42 + i;
        chunk.row_offset = 100 + i;
        inputs.push_back(std::move(chunk));
    }
    const std::vector<ir::JoinKey> keys{"k"};
    runtime::ExecutionContext exec;
    exec.parallel_threads = 1;
    auto op = runtime::make_chunked_inner_join_operator(
        std::make_unique<VectorSource>(std::move(inputs)), std::move(right), &keys, exec);
    auto first = op->next();
    REQUIRE(first.has_value());
    REQUIRE(first->has_value());
    CHECK((**first).rows() == 0);
    CHECK((**first).columns.size() == 2);
    CHECK((**first).sequence == 42);
    CHECK((**first).row_offset == 100);
    for (int i = 0; i < 2; ++i) {
        auto end = op->next();
        REQUIRE(end.has_value());
        CHECK_FALSE(end->has_value());
    }
}

TEST_CASE("generic group-by keys: partitioned discovery equals a hand-computed grouping",
          "[runtime][chunked][aggregate][parallel]") {
    // A key no fast path takes -- a long string, a double and a nullable int --
    // lands on the generic path, which keeps its group keys column by column
    // (`GroupKeyStore`) and, on enough rows, discovers groups by hash partition
    // across workers. Both are checked against a grouping computed here by
    // hand, in first-occurrence order: the serial path was rewritten too, so
    // agreeing with it proves nothing on its own.
    //
    // The shapes that break a key store: a string past the small-string
    // buffer (its bytes live in the store's buffer, not in a std::string),
    // -0.0 and 0.0 (one group, holding the first row's sign), and a null key
    // (one group, whatever payload the column holds under it). Streamed in
    // 20000-row chunks, the first chunk is under the partitioned path's row
    // floor and runs serially; the second starts partitioning with groups
    // already found, which must be handed over rather than issued again.
    constexpr std::size_t kRows = 300'000;
    Column<std::string> s;
    Column<double> d;
    Column<std::int64_t> n;
    Column<std::int64_t> q;
    runtime::ValidityBitmap n_valid;
    struct Group {
        std::string s;
        double d = 0.0;
        std::optional<std::int64_t> n;
        std::int64_t count = 0;
        std::int64_t total = 0;
    };
    std::vector<Group> groups;
    std::map<std::tuple<std::string, double, std::int64_t, bool>, std::size_t> index;
    for (std::size_t i = 0; i < kRows; ++i) {
        const std::string sv =
            "customer-" + std::to_string((i * 7919) % 2'003) + "-padding-past-the-sso";
        const double dv = std::array<double, 3>{0.0, -0.0, 1.5}[i % 3];
        const bool is_null = i % 13 == 0;
        const auto nv = static_cast<std::int64_t>(i % 11);
        const auto qv = static_cast<std::int64_t>(i % 97);
        s.push_back(sv);
        d.push_back(dv);
        n.push_back(nv);
        n_valid.push_back(!is_null);
        q.push_back(qv);
        // -0.0 == 0.0 as a map key too, so they share a group, as they must.
        const auto key = std::make_tuple(sv, dv, is_null ? 0 : nv, is_null);
        auto [it, inserted] = index.emplace(key, groups.size());
        if (inserted) {
            groups.push_back(Group{.s = sv,
                                   .d = dv,
                                   .n = is_null ? std::nullopt : std::optional{nv},
                                   .count = 0,
                                   .total = 0});
        }
        ++groups[it->second].count;
        groups[it->second].total += qv;
    }
    runtime::Table t;
    t.add_column("s", std::move(s));
    t.add_column("d", std::move(d));
    t.add_column("n", std::move(n));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(n_valid));
    t.add_column("q", std::move(q));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    auto program = parser::parse("t[select { total = sum(q), c = count() }, by { s, d, n }];");
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());

    const auto check = [&](const runtime::Table& out) {
        REQUIRE(out.rows() == groups.size());
        const auto& os = std::get<Column<std::string>>(*out.find("s"));
        const auto& od = std::get<Column<double>>(*out.find("d"));
        const auto& on = std::get<Column<std::int64_t>>(*out.find("n"));
        const auto* on_valid = out.find_entry("n");
        REQUIRE(on_valid != nullptr);
        const auto& ot = std::get<Column<std::int64_t>>(*out.find("total"));
        const auto& oc = std::get<Column<std::int64_t>>(*out.find("c"));
        for (std::size_t g = 0; g < groups.size(); ++g) {
            INFO("group " << g);
            const Group& want = groups[g];
            REQUIRE(std::string(os[g]) == want.s);
            REQUIRE(od[g] == want.d);
            REQUIRE(std::signbit(od[g]) == std::signbit(want.d));
            REQUIRE(runtime::is_null(*on_valid, g) == !want.n.has_value());
            if (want.n.has_value()) {
                REQUIRE(on[g] == *want.n);
            }
            REQUIRE(oc[g] == want.count);
            REQUIRE(ot[g] == want.total);
        }
    };

    for (const bool chunked : {false, true}) {
        INFO("chunked: " << chunked);
        std::optional<ChunkGrainGuard> guard;
        if (chunked) {
            guard.emplace("20000");
        }
        runtime::ExecutionContext serial;
        serial.parallel_threads = 1;
        runtime::ParallelPipelineStats stats;
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.parallel_min_rows = 0;
        parallel.parallel_stats = &stats;
        const auto sr =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, serial);
        const auto pr =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
        INFO((sr.has_value() ? std::string{} : sr.error()));
        REQUIRE(sr.has_value());
        INFO((pr.has_value() ? std::string{} : pr.error()));
        REQUIRE(pr.has_value());
        // Guards the test: the parallel run really partitioned its discovery.
        REQUIRE(stats.parallel_aggregate_partitions.load() > 0);
        check(*sr);
        check(*pr);
    }
}

TEST_CASE("packed group-by keys: a String key column interns into the packed key",
          "[runtime][chunked][aggregate][parallel]") {
    // A String among three or more keys used to send the whole key to the
    // generic path (h2o q10 at K=2e0: id3 a 5M-level String). It now interns
    // into ids per row and packs like a Categorical. Checked against a
    // grouping computed here, in first-occurrence order, serially and with
    // the interning partitioned across workers, whole and in 20000-row
    // chunks -- the first chunk then interns serially and the rest must find
    // its strings again. Values past the small-string buffer and the empty
    // string are the shapes an interning arena gets wrong.
    constexpr std::size_t kRows = 300'000;
    Column<std::string> s;
    Column<std::int64_t> a;
    Column<std::int64_t> b;
    Column<std::int64_t> q;
    struct Group {
        std::string s;
        std::int64_t a = 0;
        std::int64_t b = 0;
        std::int64_t count = 0;
        std::int64_t total = 0;
    };
    std::vector<Group> groups;
    std::map<std::tuple<std::string, std::int64_t, std::int64_t>, std::size_t> index;
    for (std::size_t i = 0; i < kRows; ++i) {
        const std::size_t k = (i * 7919) % 2'003;
        const std::string sv = k == 0  ? std::string{}
                               : k % 2 ? "c" + std::to_string(k)
                                       : "customer-" + std::to_string(k) + "-padding-past-the-sso";
        const auto av = static_cast<std::int64_t>(i % 3) - 1;
        const auto bv = static_cast<std::int64_t>((i * 31) % 5) * 1'000'000;
        const auto qv = static_cast<std::int64_t>(i % 97);
        s.push_back(sv);
        a.push_back(av);
        b.push_back(bv);
        q.push_back(qv);
        auto [it, inserted] = index.emplace(std::make_tuple(sv, av, bv), groups.size());
        if (inserted) {
            groups.push_back(Group{.s = sv, .a = av, .b = bv, .count = 0, .total = 0});
        }
        ++groups[it->second].count;
        groups[it->second].total += qv;
    }
    runtime::Table t;
    t.add_column("s", std::move(s));
    t.add_column("a", std::move(a));
    t.add_column("b", std::move(b));
    t.add_column("q", std::move(q));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    auto program = parser::parse("t[select { total = sum(q), c = count() }, by { a, s, b }];");
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());

    const auto check = [&](const runtime::Table& out) {
        REQUIRE(out.rows() == groups.size());
        const auto& os = std::get<Column<std::string>>(*out.find("s"));
        const auto& oa = std::get<Column<std::int64_t>>(*out.find("a"));
        const auto& ob = std::get<Column<std::int64_t>>(*out.find("b"));
        const auto& ot = std::get<Column<std::int64_t>>(*out.find("total"));
        const auto& oc = std::get<Column<std::int64_t>>(*out.find("c"));
        for (std::size_t g = 0; g < groups.size(); ++g) {
            INFO("group " << g);
            const Group& want = groups[g];
            REQUIRE(std::string(os[g]) == want.s);
            REQUIRE(oa[g] == want.a);
            REQUIRE(ob[g] == want.b);
            REQUIRE(oc[g] == want.count);
            REQUIRE(ot[g] == want.total);
        }
    };

    for (const bool chunked : {false, true}) {
        INFO("chunked: " << chunked);
        std::optional<ChunkGrainGuard> guard;
        if (chunked) {
            guard.emplace("20000");
        }
        runtime::ExecutionContext serial;
        serial.parallel_threads = 1;
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.parallel_min_rows = 0;
        const auto sr =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, serial);
        const auto pr =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
        INFO((sr.has_value() ? std::string{} : sr.error()));
        REQUIRE(sr.has_value());
        INFO((pr.has_value() ? std::string{} : pr.error()));
        REQUIRE(pr.has_value());
        check(*sr);
        check(*pr);
    }
}

TEST_CASE("one-core aggregate: partitions discovery only for a mostly distinct key",
          "[runtime][chunked][aggregate]") {
    // On one core, partitioning is a cache-locality trade, not parallelism:
    // it wins when one table of the groups would miss cache (h2o q10) and
    // loses when the groups are few. A strided sample decides. Both shapes
    // are checked against a grouping computed here, in first-occurrence
    // order, and a counter shows which way each went.
    constexpr std::size_t kRows = 300'000;
    const auto run = [&](const auto& key_of, bool expect_partitioned) {
        Column<std::int64_t> a;
        Column<std::int64_t> b;
        Column<std::int64_t> c;
        Column<std::int64_t> q;
        std::vector<std::tuple<std::int64_t, std::int64_t, std::int64_t>> order;
        std::map<std::tuple<std::int64_t, std::int64_t, std::int64_t>,
                 std::pair<std::int64_t, std::int64_t>>
            sums;  // count, total
        for (std::size_t i = 0; i < kRows; ++i) {
            const auto key = key_of(i);
            const auto qv = static_cast<std::int64_t>(i % 97);
            a.push_back(std::get<0>(key));
            b.push_back(std::get<1>(key));
            c.push_back(std::get<2>(key));
            q.push_back(qv);
            auto [it, inserted] = sums.emplace(key, std::pair<std::int64_t, std::int64_t>{0, 0});
            if (inserted) {
                order.push_back(key);
            }
            ++it->second.first;
            it->second.second += qv;
        }
        runtime::Table t;
        t.add_column("a", std::move(a));
        t.add_column("b", std::move(b));
        t.add_column("c", std::move(c));
        t.add_column("q", std::move(q));
        runtime::TableRegistry registry;
        registry.emplace("t", std::move(t));
        auto program = parser::parse("t[select { total = sum(q), n = count() }, by { a, b, c }];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        runtime::ParallelPipelineStats stats;
        runtime::ExecutionContext serial;
        serial.parallel_threads = 1;
        serial.parallel_stats = &stats;
        const auto before = runtime::single_core_partitioned_discoveries().load();
        const auto out =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, serial);
        INFO((out.has_value() ? std::string{} : out.error()));
        REQUIRE(out.has_value());
        // Partitioned or not, one core never fans out.
        CHECK(stats.parallel_aggregate_partitions.load() == 0);
        CHECK((runtime::single_core_partitioned_discoveries().load() > before) ==
              expect_partitioned);
        REQUIRE(out->rows() == order.size());
        const auto& oa = std::get<Column<std::int64_t>>(*out->find("a"));
        const auto& ob = std::get<Column<std::int64_t>>(*out->find("b"));
        const auto& oc = std::get<Column<std::int64_t>>(*out->find("c"));
        const auto& ot = std::get<Column<std::int64_t>>(*out->find("total"));
        const auto& on = std::get<Column<std::int64_t>>(*out->find("n"));
        for (std::size_t g = 0; g < order.size(); ++g) {
            INFO("group " << g);
            const auto& key = order[g];
            REQUIRE(oa[g] == std::get<0>(key));
            REQUIRE(ob[g] == std::get<1>(key));
            REQUIRE(oc[g] == std::get<2>(key));
            REQUIRE(on[g] == sums[key].first);
            REQUIRE(ot[g] == sums[key].second);
        }
    };
    SECTION("nearly every row a new group: partitioned") {
        run(
            [](std::size_t i) {
                const auto k = static_cast<std::int64_t>((i * 7919) % 250'000);
                return std::tuple{k % 1000, k / 1000, -k};
            },
            true);
    }
    SECTION("distinct but clustered, four rows a key: the serial loop's run shortcut") {
        run(
            [](std::size_t i) {
                const auto k = static_cast<std::int64_t>(i / 4);
                return std::tuple{k % 1000, k / 1000, -k};
            },
            false);
    }
    SECTION("210 groups: the one serial table") {
        run(
            [](std::size_t i) {
                return std::tuple{static_cast<std::int64_t>(i % 10),
                                  static_cast<std::int64_t>(i % 7),
                                  static_cast<std::int64_t>(i % 3)};
            },
            false);
    }
}

TEST_CASE("a streamed aggregate joins small chunks into batches with the same answer",
          "[runtime][chunked][aggregate][nulls]") {
    // Small streamed chunks are joined into batches of `stream_batch_rows`
    // before Discovery, once there are groups enough for the many-group
    // strategies the batch admits. Every chunk here carries its own dictionary (labels in
    // another order) and the value column gains nulls part way through, so
    // the join unifies dictionaries and widens validity. Checked against a
    // grouping computed here, in first-occurrence order, batched, unbatched
    // and serially. Values are multiples of 0.5, so every sum is exact.
    constexpr std::size_t kChunkRows = 5'000;
    constexpr std::size_t kChunks = 41;
    const std::vector<std::string> labels{"p", "q", "r", "s", "t", "u", "v"};
    const auto label_at = [&](std::size_t row) { return labels[(row * 7919) % labels.size()]; };
    // Nearly a group per row: batching starts only once the groups found
    // fill an owned range per worker (8 MB of slots at 8 workers).
    const auto day_at = [](std::size_t row) {
        return static_cast<std::int64_t>((row * 104'729) % 200'003);
    };
    const auto v_null = [](std::size_t row) { return row >= 100'000 && row % 13 == 0; };
    const auto v_at = [](std::size_t row) { return static_cast<double>(row % 41) * 0.5; };

    runtime::ExternRegistry externs;
    externs.register_chunked_table("trades", [&](const runtime::ExternArgs&) {
        std::vector<runtime::Chunk> chunks;
        for (std::size_t part = 0; part < kChunks; ++part) {
            // This chunk's dictionary: the labels rotated by its index.
            std::vector<std::string> dictionary;
            for (std::size_t i = 0; i < labels.size(); ++i) {
                dictionary.push_back(labels[(i + part) % labels.size()]);
            }
            Column<Categorical>::codes_storage codes;
            Column<std::int64_t> day;
            Column<double> v;
            runtime::ValidityBitmap v_valid;
            v_valid.assign(kChunkRows, true);
            bool any_null = false;
            for (std::size_t r = 0; r < kChunkRows; ++r) {
                const std::size_t row = (part * kChunkRows) + r;
                const auto it = std::ranges::find(dictionary, label_at(row));
                codes.push_back(
                    static_cast<Column<Categorical>::code_type>(it - dictionary.begin()));
                day.push_back(day_at(row));
                v.push_back(v_null(row) ? 0.0 : v_at(row));
                v_valid.set(r, !v_null(row));
                any_null = any_null || v_null(row);
            }
            runtime::Chunk chunk;
            const auto add = [&](std::string name, runtime::ColumnValue value,
                                 std::optional<runtime::ValidityBitmap> validity) {
                runtime::ColumnEntry entry;
                entry.name = std::move(name);
                entry.column = std::make_shared<runtime::ColumnValue>(std::move(value));
                entry.validity = ibex::runtime::Nullness::fresh(std::move(validity));
                chunk.columns.push_back(std::move(entry));
            };
            add("c", Column<Categorical>(dictionary, std::move(codes)), std::nullopt);
            add("day", std::move(day), std::nullopt);
            add("v", std::move(v),
                any_null ? std::optional<runtime::ValidityBitmap>{std::move(v_valid)}
                         : std::nullopt);
            chunks.push_back(std::move(chunk));
        }
        return std::expected<runtime::OperatorPtr, std::string>{
            std::make_unique<VectorSource>(std::move(chunks))};
    });

    struct Sums {
        double total = 0;
        std::int64_t values = 0;
        std::int64_t rows = 0;
    };
    using Key = std::pair<std::string, std::int64_t>;
    std::vector<Key> order;
    std::map<Key, Sums> sums;
    for (std::size_t row = 0; row < kChunks * kChunkRows; ++row) {
        const Key key{label_at(row), day_at(row)};
        auto [it, inserted] = sums.try_emplace(key);
        if (inserted) {
            order.push_back(key);
        }
        ++it->second.rows;
        if (!v_null(row)) {
            it->second.total += v_at(row);
            ++it->second.values;
        }
    }

    auto program = parser::parse(
        "extern fn trades() -> DataFrame from \"x.hpp\"; "
        "trades()[select { total = sum(v), values = count(v), n = count() }, "
        "by { c, day }];");
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());
    for (const std::size_t batch_rows : {std::size_t{10'000}, std::size_t{0}}) {
        for (const std::size_t threads : {std::size_t{8}, std::size_t{1}}) {
            INFO("batch rows " << batch_rows << " threads " << threads);
            runtime::ExecutionContext exec;
            exec.parallel_threads = threads;
            exec.parallel_min_rows = 0;
            runtime::AggregatePhasePolicy policy;
            policy.stream_batch_rows = batch_rows;
            exec.aggregate_phase_policy = policy;
            const runtime::TableRegistry registry;
            const auto batches_before = runtime::aggregate_stream_batches().load();
            const auto out =
                runtime::interpret(*ir.value(), registry, nullptr, &externs, nullptr, exec);
            INFO((out.has_value() ? std::string{} : out.error()));
            REQUIRE(out.has_value());
            // Batches form only with workers to fan out to and a floor to fill.
            const auto batches = runtime::aggregate_stream_batches().load() - batches_before;
            CHECK((batches > 0) == (batch_rows != 0 && threads > 1));
            REQUIRE(out->rows() == order.size());
            const auto* c = out->find_entry("c");
            REQUIRE(c != nullptr);
            const auto& cats = std::get<Column<Categorical>>(*c->column);
            const auto& days = std::get<Column<std::int64_t>>(*out->find("day"));
            const auto& totals = std::get<Column<double>>(*out->find("total"));
            const auto& values = std::get<Column<std::int64_t>>(*out->find("values"));
            const auto& counts = std::get<Column<std::int64_t>>(*out->find("n"));
            for (std::size_t g = 0; g < order.size(); ++g) {
                INFO("group " << g);
                REQUIRE(std::string(cats[g]) == order[g].first);
                REQUIRE(days[g] == order[g].second);
                const Sums& want = sums.at(order[g]);
                REQUIRE(totals[g] == want.total);
                REQUIRE(values[g] == want.values);
                REQUIRE(counts[g] == want.rows);
            }
        }
    }
}

TEST_CASE("a streamed aggregate's batch of shared-dictionary chunks joins column by column",
          "[runtime][chunked][aggregate][nulls]") {
    // The batch join copies each fixed-width part to its offset in a column
    // sized once, a task per part. That needs chunks over one dictionary (the
    // Parquet dictionary cache gives a scan that), and covers a compact Int32
    // key and a compact value column (both kept compact), a double gaining
    // nulls part way, and a String column appended whole. 6 parts by 5
    // columns are more tasks than workers. Checked against a grouping
    // computed here, batched, unbatched and serially.
    constexpr std::size_t kChunkRows = 5'000;
    constexpr std::size_t kChunks = 41;
    const std::vector<std::string> labels{"p", "q", "r", "s", "t", "u", "v"};
    const auto label_at = [&](std::size_t row) { return (row * 7919) % labels.size(); };
    const auto day_at = [](std::size_t row) {
        return static_cast<std::int64_t>((row * 104'729) % 200'003);
    };
    const auto w_at = [](std::size_t row) { return static_cast<std::int32_t>((row % 997) - 400); };
    const auto v_null = [](std::size_t row) { return row >= 100'000 && row % 13 == 0; };
    const auto v_at = [](std::size_t row) { return static_cast<double>(row % 41) * 0.5; };
    const auto s_at = [](std::size_t row) { return std::string(1 + (row % 3), 'x'); };
    const Column<Categorical> shared(labels, {});

    runtime::ExternRegistry externs;
    externs.register_chunked_table("trades", [&](const runtime::ExternArgs&) {
        std::vector<runtime::Chunk> chunks;
        for (std::size_t part = 0; part < kChunks; ++part) {
            Column<Categorical>::codes_storage codes;
            ibex::detail::NoInitVector<std::int32_t> day;
            ibex::detail::NoInitVector<std::int32_t> w;
            Column<double> v;
            Column<std::string> text;
            runtime::ValidityBitmap v_valid;
            v_valid.assign(kChunkRows, true);
            bool any_null = false;
            for (std::size_t r = 0; r < kChunkRows; ++r) {
                const std::size_t row = (part * kChunkRows) + r;
                codes.push_back(static_cast<Column<Categorical>::code_type>(label_at(row)));
                day.push_back(static_cast<std::int32_t>(day_at(row)));
                w.push_back(w_at(row));
                v.push_back(v_null(row) ? 0.0 : v_at(row));
                v_valid.set(r, !v_null(row));
                any_null = any_null || v_null(row);
                text.push_back(s_at(row));
            }
            runtime::Chunk chunk;
            const auto add = [&](std::string name, runtime::ColumnValue value,
                                 std::optional<runtime::ValidityBitmap> validity) {
                runtime::ColumnEntry entry;
                entry.name = std::move(name);
                entry.column = std::make_shared<runtime::ColumnValue>(std::move(value));
                entry.validity = ibex::runtime::Nullness::fresh(std::move(validity));
                chunk.columns.push_back(std::move(entry));
            };
            add("c", shared.with_codes(std::move(codes)), std::nullopt);
            add("day", Column<std::int64_t>::from_compact_int32(std::move(day)), std::nullopt);
            add("w", Column<std::int64_t>::from_compact_int32(std::move(w)), std::nullopt);
            add("v", std::move(v),
                any_null ? std::optional<runtime::ValidityBitmap>{std::move(v_valid)}
                         : std::nullopt);
            add("s", std::move(text), std::nullopt);
            chunks.push_back(std::move(chunk));
        }
        return std::expected<runtime::OperatorPtr, std::string>{
            std::make_unique<VectorSource>(std::move(chunks))};
    });

    struct Sums {
        double total = 0;
        std::int64_t values = 0;
        std::int64_t w = 0;
        std::int64_t chars = 0;
    };
    using Key = std::pair<std::string, std::int64_t>;
    std::vector<Key> order;
    std::map<Key, Sums> sums;
    for (std::size_t row = 0; row < kChunks * kChunkRows; ++row) {
        const Key key{labels[label_at(row)], day_at(row)};
        auto [it, inserted] = sums.try_emplace(key);
        if (inserted) {
            order.push_back(key);
        }
        it->second.w += w_at(row);
        it->second.chars += static_cast<std::int64_t>(s_at(row).size());
        if (!v_null(row)) {
            it->second.total += v_at(row);
            ++it->second.values;
        }
    }

    auto program = parser::parse(
        "extern fn trades() -> DataFrame from \"x.hpp\"; "
        "trades()[select { total = sum(v), values = count(v), w = sum(w), "
        "chars = sum(length(s)) }, by { c, day }];");
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());
    for (const std::size_t batch_rows : {std::size_t{30'000}, std::size_t{0}}) {
        for (const std::size_t threads : {std::size_t{8}, std::size_t{1}}) {
            INFO("batch rows " << batch_rows << " threads " << threads);
            runtime::ExecutionContext exec;
            exec.parallel_threads = threads;
            exec.parallel_min_rows = 0;
            runtime::AggregatePhasePolicy policy;
            policy.stream_batch_rows = batch_rows;
            exec.aggregate_phase_policy = policy;
            const runtime::TableRegistry registry;
            const auto batches_before = runtime::aggregate_stream_batches().load();
            const auto out =
                runtime::interpret(*ir.value(), registry, nullptr, &externs, nullptr, exec);
            INFO((out.has_value() ? std::string{} : out.error()));
            REQUIRE(out.has_value());
            const auto batches = runtime::aggregate_stream_batches().load() - batches_before;
            CHECK((batches > 0) == (batch_rows != 0 && threads > 1));
            REQUIRE(out->rows() == order.size());
            const auto& cats = std::get<Column<Categorical>>(*out->find("c"));
            const auto& days = std::get<Column<std::int64_t>>(*out->find("day"));
            const auto& totals = std::get<Column<double>>(*out->find("total"));
            const auto& values = std::get<Column<std::int64_t>>(*out->find("values"));
            const auto& ws = std::get<Column<std::int64_t>>(*out->find("w"));
            const auto& chars = std::get<Column<std::int64_t>>(*out->find("chars"));
            for (std::size_t g = 0; g < order.size(); ++g) {
                INFO("group " << g);
                REQUIRE(std::string(cats[g]) == order[g].first);
                REQUIRE(days[g] == order[g].second);
                const Sums& want = sums.at(order[g]);
                REQUIRE(totals[g] == want.total);
                REQUIRE(values[g] == want.values);
                REQUIRE(ws[g] == want.w);
                REQUIRE(chars[g] == want.chars);
            }
        }
    }
}

TEST_CASE("Bool group-by keys take the integer key paths", "[runtime][chunked][aggregate][nulls]") {
    // A Bool key is read as 0/1 by the single-int and int-pair paths and
    // emitted back as Bool. `b` gains nulls only past row 150k, so in chunks a
    // pair starts on the pair path and moves to the generic one mid-stream;
    // `bn` never has nulls. Checked against a grouping computed here, in
    // first-occurrence order, serially and fanned out, whole and in chunks.
    constexpr std::size_t kRows = 300'000;
    const std::vector<std::string> labels{"p", "q", "r", "s", "t"};
    Column<Categorical>::codes_storage codes;
    Column<std::int64_t> g;
    Column<bool> b;
    Column<bool> bn;
    Column<std::int64_t> q;
    runtime::ValidityBitmap b_valid;
    const auto b_null = [](std::size_t i) { return i >= 150'000 && i % 17 == 0; };
    for (std::size_t i = 0; i < kRows; ++i) {
        const std::size_t k = (i * 7919) % 60'001;
        codes.push_back(static_cast<Column<Categorical>::code_type>(k % 5));
        g.push_back(static_cast<std::int64_t>(k % 7) - 3);
        b.push_back(b_null(i) ? false : (k / 3) % 2 == 1);
        b_valid.push_back(!b_null(i));
        bn.push_back(k % 3 == 0);
        q.push_back(static_cast<std::int64_t>(i % 101));
    }
    runtime::Table t;
    t.add_column("c", Column<Categorical>(labels, std::move(codes)));
    t.add_column("g", std::move(g));
    t.add_column("b", std::move(b));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(b_valid));
    t.add_column("bn", std::move(bn));
    t.add_column("q", std::move(q));
    runtime::TableRegistry registry;
    registry.emplace("t", t);

    // A key cell as an optional integer: a Categorical's code, a Bool's 0/1.
    using Cell = std::optional<std::int64_t>;
    const auto cell_at = [&](const std::string& name, std::size_t row) -> Cell {
        const auto* entry = t.find_entry(name);
        if (runtime::is_null(*entry, row)) {
            return std::nullopt;
        }
        if (const auto* cat = std::get_if<Column<Categorical>>(entry->column.get())) {
            return cat->code_at(row);
        }
        if (const auto* bools = std::get_if<Column<bool>>(entry->column.get())) {
            return (*bools)[row] ? 1 : 0;
        }
        return std::get<Column<std::int64_t>>(*entry->column)[row];
    };
    const auto out_cell = [&](const runtime::Table& out, const std::string& name,
                              std::size_t row) -> Cell {
        const auto* entry = out.find_entry(name);
        REQUIRE(entry != nullptr);
        if (runtime::is_null(*entry, row)) {
            return std::nullopt;
        }
        if (const auto* cat = std::get_if<Column<Categorical>>(entry->column.get())) {
            const auto it = std::ranges::find(labels, std::string((*cat)[row]));
            return static_cast<std::int64_t>(it - labels.begin());
        }
        if (const auto* bools = std::get_if<Column<bool>>(entry->column.get())) {
            return (*bools)[row] ? 1 : 0;
        }
        return std::get<Column<std::int64_t>>(*entry->column)[row];
    };

    for (const auto& keys :
         {std::vector<std::string>{"b"}, std::vector<std::string>{"bn"},
          std::vector<std::string>{"c", "bn"}, std::vector<std::string>{"bn", "c"},
          std::vector<std::string>{"g", "b"}, std::vector<std::string>{"b", "g"}}) {
        std::string by;
        for (const auto& key : keys) {
            by += (by.empty() ? "" : ", ") + key;
        }
        const std::string source = "t[select { total = sum(q), n = count() }, by { " + by + " }];";
        INFO(source);
        std::vector<std::vector<Cell>> order;
        std::map<std::vector<Cell>, std::pair<std::int64_t, std::int64_t>> sums;
        const auto& qs = std::get<Column<std::int64_t>>(*t.find("q"));
        for (std::size_t i = 0; i < kRows; ++i) {
            std::vector<Cell> key;
            key.reserve(keys.size());
            for (const auto& name : keys) {
                key.push_back(cell_at(name, i));
            }
            auto [it, inserted] = sums.emplace(key, std::pair<std::int64_t, std::int64_t>{0, 0});
            if (inserted) {
                order.push_back(key);
            }
            ++it->second.first;
            it->second.second += qs[i];
        }
        auto program = parser::parse(source);
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        const auto check = [&](const runtime::Table& out) {
            REQUIRE(out.rows() == order.size());
            for (const auto& name : keys) {
                if (name != "c") {
                    REQUIRE(std::holds_alternative<Column<bool>>(*out.find_entry(name)->column) ==
                            (name != "g"));
                }
            }
            const auto& totals = std::get<Column<std::int64_t>>(*out.find("total"));
            const auto& counts = std::get<Column<std::int64_t>>(*out.find("n"));
            for (std::size_t row = 0; row < order.size(); ++row) {
                INFO("group " << row);
                std::vector<Cell> key;
                key.reserve(keys.size());
                for (const auto& name : keys) {
                    key.push_back(out_cell(out, name, row));
                }
                REQUIRE(key == order[row]);
                REQUIRE(counts[row] == sums.at(key).first);
                REQUIRE(totals[row] == sums.at(key).second);
            }
        };
        for (const bool chunked : {false, true}) {
            INFO("chunked: " << chunked);
            std::optional<ChunkGrainGuard> guard;
            if (chunked) {
                guard.emplace("20000");
            }
            runtime::ExecutionContext serial;
            serial.parallel_threads = 1;
            runtime::ExecutionContext parallel;
            parallel.parallel_threads = 8;
            parallel.parallel_min_rows = 0;
            const auto sr =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, serial);
            const auto pr =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
            INFO((sr.has_value() ? std::string{} : sr.error()));
            REQUIRE(sr.has_value());
            INFO((pr.has_value() ? std::string{} : pr.error()));
            REQUIRE(pr.has_value());
            check(*sr);
            check(*pr);
        }
    }
}

TEST_CASE("packed group-by keys: nullable key columns keep the packed path",
          "[runtime][chunked][aggregate][parallel]") {
    // h2o q10 on its 5%-NA data: every key column has a validity bitmap, which
    // used to send the whole key to the generic path. Each nullable column
    // now keeps a null cell in the packed key. A Categorical, a String and
    // two Int64 keys, each null on its own rows with a payload that is a real
    // value elsewhere -- so a packer that read the payload would merge a null
    // group into a value's. Checked against a grouping computed here, in
    // first-occurrence order, serially and fanned out, whole and in chunks.
    constexpr std::size_t kRows = 300'000;
    const std::vector<std::string> labels{"p", "q", "r", "s", "t"};
    Column<Categorical>::codes_storage codes;
    Column<std::string> s;
    Column<std::int64_t> a;
    Column<std::int64_t> b;
    Column<std::int64_t> q;
    runtime::ValidityBitmap c_valid;
    runtime::ValidityBitmap s_valid;
    runtime::ValidityBitmap a_valid;
    runtime::ValidityBitmap b_valid;
    using Cell = std::optional<std::int64_t>;
    using Key = std::tuple<Cell, std::optional<std::string>, Cell, Cell>;
    std::vector<Key> order;
    std::map<Key, std::pair<std::int64_t, std::int64_t>> sums;  // count, total
    for (std::size_t i = 0; i < kRows; ++i) {
        const std::size_t k = (i * 7919) % 60'001;
        const auto cv = static_cast<std::int64_t>(k % 5);
        const std::string sv = "s" + std::to_string(k % 101);
        const auto av = static_cast<std::int64_t>(k % 7) - 3;
        const auto bv = static_cast<std::int64_t>(k / 5) * 1'000;
        const bool c_ok = i % 19 != 3;
        const bool s_ok = i % 23 != 5;
        const bool a_ok = i % 29 != 7;
        const bool b_ok = i % 31 != 11;
        const auto qv = static_cast<std::int64_t>(i % 97);
        codes.push_back(static_cast<Column<Categorical>::code_type>(cv));
        s.push_back(sv);
        a.push_back(av);
        b.push_back(bv);
        q.push_back(qv);
        c_valid.push_back(c_ok);
        s_valid.push_back(s_ok);
        a_valid.push_back(a_ok);
        b_valid.push_back(b_ok);
        const Key key{c_ok ? Cell{cv} : std::nullopt,
                      s_ok ? std::optional<std::string>{sv} : std::nullopt,
                      a_ok ? Cell{av} : std::nullopt, b_ok ? Cell{bv} : std::nullopt};
        auto [it, inserted] = sums.emplace(key, std::pair<std::int64_t, std::int64_t>{0, 0});
        if (inserted) {
            order.push_back(key);
        }
        ++it->second.first;
        it->second.second += qv;
    }
    runtime::Table t;
    t.add_column("c", Column<Categorical>(labels, std::move(codes)));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(c_valid));
    t.add_column("s", std::move(s));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(s_valid));
    t.add_column("a", std::move(a));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(a_valid));
    t.add_column("b", std::move(b));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(b_valid));
    t.add_column("q", std::move(q));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    auto program = parser::parse("t[select { total = sum(q), n = count() }, by { c, s, a, b }];");
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());

    const auto check = [&](const runtime::Table& out) {
        REQUIRE(out.rows() == order.size());
        const auto* oc = out.find_entry("c");
        const auto* os = out.find_entry("s");
        const auto* oa = out.find_entry("a");
        const auto* ob = out.find_entry("b");
        REQUIRE(oc != nullptr);
        REQUIRE(os != nullptr);
        REQUIRE(oa != nullptr);
        REQUIRE(ob != nullptr);
        const auto& cc = std::get<Column<Categorical>>(*oc->column);
        const auto& sc = std::get<Column<std::string>>(*os->column);
        const auto& ac = std::get<Column<std::int64_t>>(*oa->column);
        const auto& bc = std::get<Column<std::int64_t>>(*ob->column);
        const auto& ot = std::get<Column<std::int64_t>>(*out.find("total"));
        const auto& on = std::get<Column<std::int64_t>>(*out.find("n"));
        for (std::size_t g = 0; g < order.size(); ++g) {
            INFO("group " << g);
            const auto& [kc, ks, ka, kb] = order[g];
            REQUIRE(runtime::is_null(*oc, g) == !kc.has_value());
            if (kc) {
                REQUIRE(std::string(cc[g]) == labels[static_cast<std::size_t>(*kc)]);
            }
            REQUIRE(runtime::is_null(*os, g) == !ks.has_value());
            if (ks) {
                REQUIRE(std::string(sc[g]) == *ks);
            }
            REQUIRE(runtime::is_null(*oa, g) == !ka.has_value());
            if (ka) {
                REQUIRE(ac[g] == *ka);
            }
            REQUIRE(runtime::is_null(*ob, g) == !kb.has_value());
            if (kb) {
                REQUIRE(bc[g] == *kb);
            }
            REQUIRE(on[g] == sums.at(order[g]).first);
            REQUIRE(ot[g] == sums.at(order[g]).second);
        }
    };

    for (const bool chunked : {false, true}) {
        INFO("chunked: " << chunked);
        std::optional<ChunkGrainGuard> guard;
        if (chunked) {
            guard.emplace("20000");
        }
        runtime::ExecutionContext serial;
        serial.parallel_threads = 1;
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.parallel_min_rows = 0;
        const auto packed_before = runtime::packed_nullable_key_chunks().load();
        const auto sr =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, serial);
        const auto pr =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
        INFO((sr.has_value() ? std::string{} : sr.error()));
        REQUIRE(sr.has_value());
        INFO((pr.has_value() ? std::string{} : pr.error()));
        REQUIRE(pr.has_value());
        // Guards the test: the nullable key really stayed on the packed path.
        CHECK(runtime::packed_nullable_key_chunks().load() > packed_before);
        check(*sr);
        check(*pr);
    }
}

TEST_CASE("chunked aggregate: a nullable Categorical key keeps the dense code path",
          "[runtime][chunked][aggregate][parallel]") {
    // h2o q1/q3/q7 on the 5%-NA data: `by id1` where id1 is a Categorical
    // with a validity bitmap. The null rows become one extra dense cell
    // instead of sending every row through the generic hash path. Each null
    // row's code is a real label's code, so a path that read the code under
    // a null would merge the null group into that label's. The first and last
    // stretches are all valid, so in chunks the null group appears in a later
    // chunk and a chunk after it carries no nulls at all. `sum`/`count` take
    // the fused morsels; adding `first(s)` (a String) takes the gid path.
    constexpr std::size_t kRows = (std::size_t{1} << 20) + 4'096;
    constexpr std::size_t kValidHead = 50'000;
    constexpr std::size_t kValidTail = 60'000;
    std::vector<std::string> labels;
    for (int l = 0; l < 50; ++l) {
        labels.push_back("id" + std::to_string(l));
    }
    Column<Categorical>::codes_storage codes;
    Column<std::string> s;
    Column<std::int64_t> q;
    runtime::ValidityBitmap c_valid;
    using Cell = std::optional<std::int64_t>;
    struct Expect {
        std::int64_t count = 0;
        std::int64_t total = 0;
        std::string first;
    };
    std::vector<Cell> order;
    std::map<Cell, Expect> groups;
    for (std::size_t i = 0; i < kRows; ++i) {
        const auto cv = static_cast<std::int64_t>((i * 7919) % 47);
        const bool ok = i < kValidHead || i >= kRows - kValidTail || i % 20 != 13;
        const auto qv = static_cast<std::int64_t>(i % 97);
        const std::string sv = "s" + std::to_string(i % 1'009);
        codes.push_back(static_cast<Column<Categorical>::code_type>(cv));
        s.push_back(sv);
        q.push_back(qv);
        c_valid.push_back(ok);
        const Cell key = ok ? Cell{cv} : std::nullopt;
        auto [it, inserted] = groups.emplace(key, Expect{});
        if (inserted) {
            order.push_back(key);
            it->second.first = sv;
        }
        ++it->second.count;
        it->second.total += qv;
    }
    runtime::Table t;
    t.add_column("c", Column<Categorical>(labels, std::move(codes)));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(c_valid));
    t.add_column("s", std::move(s));
    t.add_column("q", std::move(q));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    for (const bool with_first : {false, true}) {
        INFO("with first(s): " << with_first);
        auto program = parser::parse(
            with_first ? "t[select { total = sum(q), n = count(), f = first(s) }, by c];"
                       : "t[select { total = sum(q), n = count() }, by c];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        const auto check = [&](const runtime::Table& out) {
            REQUIRE(out.rows() == order.size());
            const auto* oc = out.find_entry("c");
            REQUIRE(oc != nullptr);
            const auto& cc = std::get<Column<Categorical>>(*oc->column);
            const auto& ot = std::get<Column<std::int64_t>>(*out.find("total"));
            const auto& on = std::get<Column<std::int64_t>>(*out.find("n"));
            std::set<Cell> seen;
            for (std::size_t g = 0; g < out.rows(); ++g) {
                INFO("group " << g);
                const Cell key =
                    runtime::is_null(*oc, g)
                        ? std::nullopt
                        : Cell{static_cast<std::int64_t>(
                              std::ranges::find(labels, std::string(cc[g])) - labels.begin())};
                REQUIRE(groups.contains(key));
                REQUIRE(seen.insert(key).second);
                CHECK(key == order[g]);  // first-occurrence order
                const Expect& want = groups.at(key);
                REQUIRE(on[g] == want.count);
                REQUIRE(ot[g] == want.total);
                if (with_first) {
                    const auto& of = std::get<Column<std::string>>(*out.find("f"));
                    REQUIRE(std::string(of[g]) == want.first);
                }
            }
            REQUIRE(seen.contains(std::nullopt));
        };
        for (const bool chunked : {false, true}) {
            INFO("chunked: " << chunked);
            std::optional<ChunkGrainGuard> guard;
            if (chunked) {
                guard.emplace("20000");
            }
            runtime::ExecutionContext serial;
            serial.parallel_threads = 1;
            runtime::ExecutionContext parallel;
            parallel.parallel_threads = 8;
            parallel.parallel_min_rows = 0;
            const auto before = runtime::nullable_cat_key_chunks().load();
            const auto sr =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, serial);
            const auto pr =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
            INFO((sr.has_value() ? std::string{} : sr.error()));
            REQUIRE(sr.has_value());
            INFO((pr.has_value() ? std::string{} : pr.error()));
            REQUIRE(pr.has_value());
            // Guards the test: the nullable key really stayed on the code path.
            CHECK(runtime::nullable_cat_key_chunks().load() > before);
            check(*sr);
            check(*pr);
        }
    }

    // A filter over the aggregate compacts the groups before emission; the
    // null group (~5% of rows; each label has ~2%) is the only survivor and
    // must still come out null.
    const std::int64_t null_rows = groups.at(std::nullopt).count;
    auto program = parser::parse("t[select { n = count() }, by c][filter n > 30000];");
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());
    runtime::ExecutionContext parallel;
    parallel.parallel_threads = 8;
    parallel.parallel_min_rows = 0;
    const auto kept =
        runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
    REQUIRE(kept.has_value());
    REQUIRE(kept->rows() == 1);
    const auto* kc = kept->find_entry("c");
    REQUIRE(kc != nullptr);
    CHECK(runtime::is_null(*kc, 0));
    CHECK(std::get<Column<std::int64_t>>(*kept->find("n"))[0] == null_rows);
}

TEST_CASE("chunked aggregate: a Categorical key's null group survives bitmap-free chunks",
          "[runtime][chunked][aggregate][validity]") {
    // Parquet omits an all-valid row group's bitmap, and a streamed
    // dictionary grows as row groups bring new values. So one Categorical
    // key alternates: no bitmap over {a, b}; nulls (the null cell, one past
    // the two codes); the dictionary grows to {a, b, c, d} and a bitmap-free
    // chunk uses c and d -- c's code is the cell the nulls used; nulls again.
    // The null group made in chunk two must be the one chunk four adds to,
    // and c must not land on it.
    using Cat = Column<Categorical>;
    struct GrowingSource final : runtime::Operator {
        std::shared_ptr<std::vector<std::string>> dict =
            std::make_shared<std::vector<std::string>>(std::vector<std::string>{"a", "b"});
        std::shared_ptr<Cat::index_map> index = std::make_shared<Cat::index_map>();
        std::size_t pos = 0;

        auto make(std::vector<std::int32_t> codes, std::vector<std::int64_t> q,
                  std::optional<std::vector<bool>> valid) -> runtime::Chunk {
            runtime::Chunk out;
            runtime::ColumnEntry key;
            key.name = "c";
            key.column = std::make_shared<runtime::ColumnValue>(
                Cat(dict, index, Cat::codes_storage(codes.begin(), codes.end())));
            if (valid.has_value()) {
                runtime::ValidityBitmap bits;
                for (const bool v : *valid) {
                    bits.push_back(v);
                }
                key.validity = ibex::runtime::Nullness::fresh(std::move(bits));
            }
            runtime::ColumnEntry value;
            value.name = "q";
            value.column = std::make_shared<runtime::ColumnValue>(Column<std::int64_t>(q));
            out.columns.push_back(std::move(key));
            out.columns.push_back(std::move(value));
            return out;
        }

        auto next() -> std::expected<std::optional<runtime::Chunk>, std::string> override {
            switch (pos++) {
                case 0:
                    for (std::size_t c = 0; c < dict->size(); ++c) {
                        (*index)[(*dict)[c]] = static_cast<std::int32_t>(c);
                    }
                    return make({0, 1, 0}, {1, 2, 4}, std::nullopt);
                case 1:
                    // Null rows hold the codes of a and b underneath.
                    return make({0, 1, 1, 0}, {8, 16, 32, 64},
                                std::vector<bool>{false, false, true, false});
                case 2:
                    for (const char* label : {"c", "d"}) {
                        (*index)[label] = static_cast<std::int32_t>(dict->size());
                        dict->emplace_back(label);
                    }
                    return make({2, 3, 3}, {128, 256, 512}, std::nullopt);
                case 3:
                    return make({3, 2}, {1024, 2048}, std::vector<bool>{false, true});
                default:
                    return std::optional<runtime::Chunk>{};
            }
        }
    };
    runtime::ExternRegistry externs;
    externs.register_chunked_table("cat_null_keys", [&](const runtime::ExternArgs&) {
        return std::expected<runtime::OperatorPtr, std::string>{std::make_unique<GrowingSource>()};
    });
    const auto before = runtime::nullable_cat_key_chunks().load();
    const auto result = run_extern_unbatched(
        "extern fn cat_null_keys() -> DataFrame from \"x.hpp\"; "
        "cat_null_keys()[select { total = sum(q), n = count() }, by c];",
        externs);
    CHECK(runtime::nullable_cat_key_chunks().load() - before == 2);
    REQUIRE(result.rows() == 5);
    const auto* key = result.find_entry("c");
    REQUIRE(key != nullptr);
    const auto& codes = std::get<Cat>(*key->column);
    const auto& total = std::get<Column<std::int64_t>>(*result.find("total"));
    const auto& n = std::get<Column<std::int64_t>>(*result.find("n"));
    // First-occurrence order: a, b, null, c, d.
    const std::vector<std::optional<std::string>> want_key{"a", "b", std::nullopt, "c", "d"};
    const std::vector<std::int64_t> want_total{1 + 4, 2 + 32, 8 + 16 + 64 + 1024, 128 + 2048,
                                               256 + 512};
    const std::vector<std::int64_t> want_n{2, 2, 4, 2, 2};
    for (std::size_t g = 0; g < 5; ++g) {
        INFO("group " << g);
        REQUIRE(runtime::is_null(*key, g) == !want_key[g].has_value());
        if (want_key[g].has_value()) {
            CHECK(std::string(codes[g]) == *want_key[g]);
        }
        CHECK(total[g] == want_total[g]);
        CHECK(n[g] == want_n[g]);
    }
}

TEST_CASE("chunked aggregate: nullable multi-key Categoricals keep the dense cell path",
          "[runtime][chunked][aggregate][parallel]") {
    // h2o q2 on the 5%-NA data: `by { id1, id2 }`, both nullable. Each
    // nullable column gets one more cell for its nulls. Null rows hold real
    // codes underneath. Run with both keys nullable and with only the second;
    // `sum`/`count` take the fused morsels, `first(s)` the serial cell loop.
    constexpr std::size_t kRows = (std::size_t{1} << 20) + 4'096;
    constexpr std::size_t kValidHead = 50'000;
    constexpr std::size_t kValidTail = 60'000;
    std::vector<std::string> c_labels;
    for (int l = 0; l < 50; ++l) {
        c_labels.push_back("c" + std::to_string(l));
    }
    const std::vector<std::string> d_labels{"d0", "d1", "d2", "d3", "d4", "d5", "d6"};
    using Cell = std::optional<std::int64_t>;
    using Key = std::pair<Cell, Cell>;
    struct Expect {
        std::int64_t count = 0;
        std::int64_t total = 0;
        std::string first;
    };
    for (const bool c_nullable : {true, false}) {
        INFO("c nullable: " << c_nullable);
        Column<Categorical>::codes_storage c_codes;
        Column<Categorical>::codes_storage d_codes;
        Column<std::string> s;
        Column<std::int64_t> q;
        runtime::ValidityBitmap c_valid;
        runtime::ValidityBitmap d_valid;
        std::vector<Key> order;
        std::map<Key, Expect> groups;
        for (std::size_t i = 0; i < kRows; ++i) {
            const auto cv = static_cast<std::int64_t>((i * 7919) % 47);
            const auto dv = static_cast<std::int64_t>((i * 104'729) % 7);
            const bool edge = i < kValidHead || i >= kRows - kValidTail;
            const bool c_ok = !c_nullable || edge || i % 20 != 13;
            const bool d_ok = edge || i % 31 != 5;
            const auto qv = static_cast<std::int64_t>(i % 97);
            const std::string sv = "s" + std::to_string(i % 1'009);
            c_codes.push_back(static_cast<Column<Categorical>::code_type>(cv));
            d_codes.push_back(static_cast<Column<Categorical>::code_type>(dv));
            s.push_back(sv);
            q.push_back(qv);
            c_valid.push_back(c_ok);
            d_valid.push_back(d_ok);
            const Key key{c_ok ? Cell{cv} : std::nullopt, d_ok ? Cell{dv} : std::nullopt};
            auto [it, inserted] = groups.emplace(key, Expect{});
            if (inserted) {
                order.push_back(key);
                it->second.first = sv;
            }
            ++it->second.count;
            it->second.total += qv;
        }
        runtime::Table t;
        t.add_column("c", Column<Categorical>(c_labels, std::move(c_codes)));
        if (c_nullable) {
            t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(c_valid));
        }
        t.add_column("d", Column<Categorical>(d_labels, std::move(d_codes)));
        t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(d_valid));
        t.add_column("s", std::move(s));
        t.add_column("q", std::move(q));
        runtime::TableRegistry registry;
        registry.emplace("t", std::move(t));

        const auto key_of = [](const runtime::ColumnEntry& entry,
                               const std::vector<std::string>& labels, std::size_t g) -> Cell {
            if (runtime::is_null(entry, g)) {
                return std::nullopt;
            }
            const auto& col = std::get<Column<Categorical>>(*entry.column);
            return static_cast<std::int64_t>(std::ranges::find(labels, std::string(col[g])) -
                                             labels.begin());
        };
        for (const bool with_first : {false, true}) {
            INFO("with first(s): " << with_first);
            auto program = parser::parse(
                with_first ? "t[select { total = sum(q), n = count(), f = first(s) }, by { c, d }];"
                           : "t[select { total = sum(q), n = count() }, by { c, d }];");
            REQUIRE(program.has_value());
            auto ir = parser::lower(program.value());
            REQUIRE(ir.has_value());
            const auto check = [&](const runtime::Table& out) {
                REQUIRE(out.rows() == order.size());
                const auto* oc = out.find_entry("c");
                const auto* od = out.find_entry("d");
                REQUIRE(oc != nullptr);
                REQUIRE(od != nullptr);
                const auto& ot = std::get<Column<std::int64_t>>(*out.find("total"));
                const auto& on = std::get<Column<std::int64_t>>(*out.find("n"));
                for (std::size_t g = 0; g < out.rows(); ++g) {
                    INFO("group " << g);
                    const Key key{key_of(*oc, c_labels, g), key_of(*od, d_labels, g)};
                    REQUIRE(groups.contains(key));
                    CHECK(key == order[g]);  // first-occurrence order
                    const Expect& want = groups.at(key);
                    REQUIRE(on[g] == want.count);
                    REQUIRE(ot[g] == want.total);
                    if (with_first) {
                        const auto& of = std::get<Column<std::string>>(*out.find("f"));
                        REQUIRE(std::string(of[g]) == want.first);
                    }
                }
            };
            for (const bool chunked : {false, true}) {
                INFO("chunked: " << chunked);
                std::optional<ChunkGrainGuard> guard;
                if (chunked) {
                    guard.emplace("20000");
                }
                runtime::ExecutionContext serial;
                serial.parallel_threads = 1;
                runtime::ExecutionContext parallel;
                parallel.parallel_threads = 8;
                parallel.parallel_min_rows = 0;
                const auto before = runtime::nullable_cat_key_chunks().load();
                const auto sr =
                    runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, serial);
                const auto pr =
                    runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
                INFO((sr.has_value() ? std::string{} : sr.error()));
                REQUIRE(sr.has_value());
                INFO((pr.has_value() ? std::string{} : pr.error()));
                REQUIRE(pr.has_value());
                // Guards the test: the nullable keys really stayed on the cells.
                CHECK(runtime::nullable_cat_key_chunks().load() > before);
                check(*sr);
                check(*pr);
            }
        }
    }
}

TEST_CASE("chunked aggregate: multi-key Categorical null cells survive dictionary growth",
          "[runtime][chunked][aggregate][validity]") {
    // Two Categorical keys over growing shared dictionaries, bitmaps coming
    // and going: the first key's growth adds cells without moving a stride,
    // the second's moves them, and both move the null cells. The last chunk
    // grows the first dictionary past the dense cell limit, so the groups --
    // null keys included -- migrate to the generic path mid-stream.
    using Cat = Column<Categorical>;
    struct Dict {
        std::shared_ptr<std::vector<std::string>> labels;
        std::shared_ptr<Cat::index_map> index = std::make_shared<Cat::index_map>();
        explicit Dict(std::vector<std::string> start)
            : labels(std::make_shared<std::vector<std::string>>(std::move(start))) {
            for (std::size_t c = 0; c < labels->size(); ++c) {
                (*index)[(*labels)[c]] = static_cast<std::int32_t>(c);
            }
        }
        void add(const std::string& label) {
            (*index)[label] = static_cast<std::int32_t>(labels->size());
            labels->push_back(label);
        }
    };
    struct GrowingSource final : runtime::Operator {
        Dict c{{"a", "b"}};
        Dict d{{"x", "y"}};
        std::size_t pos = 0;
        std::int64_t next_q = 1;

        auto column(const Dict& dict, const std::vector<std::int32_t>& codes,
                    const std::vector<bool>& valid, const char* name) -> runtime::ColumnEntry {
            runtime::ColumnEntry entry;
            entry.name = name;
            entry.column = std::make_shared<runtime::ColumnValue>(
                Cat(dict.labels, dict.index, Cat::codes_storage(codes.begin(), codes.end())));
            if (!valid.empty()) {
                runtime::ValidityBitmap bits;
                for (const bool v : valid) {
                    bits.push_back(v);
                }
                entry.validity = ibex::runtime::Nullness::fresh(std::move(bits));
            }
            return entry;
        }
        // An empty validity vector means no bitmap. q is 1, 2, 4, ... in row
        // order across the stream, so every row's contribution is distinct.
        auto make(const std::vector<std::int32_t>& c_codes, const std::vector<bool>& c_valid,
                  const std::vector<std::int32_t>& d_codes, const std::vector<bool>& d_valid)
            -> runtime::Chunk {
            runtime::Chunk out;
            out.columns.push_back(column(c, c_codes, c_valid, "c"));
            out.columns.push_back(column(d, d_codes, d_valid, "d"));
            Column<std::int64_t> q;
            for (std::size_t r = 0; r < c_codes.size(); ++r) {
                q.push_back(next_q);
                next_q *= 2;
            }
            runtime::ColumnEntry value;
            value.name = "q";
            value.column = std::make_shared<runtime::ColumnValue>(std::move(q));
            out.columns.push_back(std::move(value));
            return out;
        }

        auto next() -> std::expected<std::optional<runtime::Chunk>, std::string> override {
            switch (pos++) {
                case 0:  // (a,x) (b,y) (a,x)
                    return make({0, 1, 0}, {}, {0, 1, 0}, {});
                case 1:  // (a,-) (b,y) (b,-); d's nulls hold x underneath
                    return make({0, 1, 1}, {}, {0, 1, 0}, {false, true, false});
                case 2:  // c grows to {a,b,c}, no bitmaps: (c,x) (c,y)
                    c.add("c");
                    return make({2, 2}, {}, {0, 1}, {});
                case 3:  // d grows to {x,y,z}; c's nulls hold a, d's hold y:
                         // (-,z) (c,z) (-,x) (a,-) (a,x) -- the last two find the
                         // groups chunk one made, through two rebuilt arrays
                    d.add("z");
                    return make({0, 2, 0, 0, 0}, {false, true, false, true, true}, {2, 2, 0, 1, 0},
                                {true, true, true, false, true});
                case 4:  // c grows past the dense limit: (a,-) (b,y) (new,x)
                    for (int l = 0; l < 1'100'000; ++l) {
                        c.add("g" + std::to_string(l));
                    }
                    return make({0, 1, static_cast<std::int32_t>(c.labels->size() - 1)}, {},
                                {1, 1, 0}, {false, true, true});
                default:
                    return std::optional<runtime::Chunk>{};
            }
        }
    };
    runtime::ExternRegistry externs;
    externs.register_chunked_table("cat_pair_keys", [&](const runtime::ExternArgs&) {
        return std::expected<runtime::OperatorPtr, std::string>{std::make_unique<GrowingSource>()};
    });
    const auto before = runtime::nullable_cat_key_chunks().load();
    const auto result = run_extern_unbatched(
        "extern fn cat_pair_keys() -> DataFrame from \"x.hpp\"; "
        "cat_pair_keys()[select { total = sum(q), n = count() }, by { c, d }];",
        externs);
    // Chunks one to four; the fourth migrates.
    CHECK(runtime::nullable_cat_key_chunks().load() - before == 4);
    using Name = std::optional<std::string>;
    struct Want {
        Name c;
        Name d;
        std::int64_t total;
        std::int64_t n;
    };
    // Row q values: chunk 0 = 1, 2, 4; 1 = 8, 16, 32; 2 = 64, 128;
    // 3 = 256, 512, 1024, 2048, 4096; 4 = 8192, 16384, 32768.
    const std::vector<Want> want{
        {"a", "x", 1 + 4 + 4096, 3},
        {"b", "y", 2 + 16 + 16384, 3},
        {"a", std::nullopt, 8 + 2048 + 8192, 3},
        {"b", std::nullopt, 32, 1},
        {"c", "x", 64, 1},
        {"c", "y", 128, 1},
        {std::nullopt, "z", 256, 1},
        {"c", "z", 512, 1},
        {std::nullopt, "x", 1024, 1},
        {"g1099999", "x", 32768, 1},
    };
    REQUIRE(result.rows() == want.size());
    const auto* oc = result.find_entry("c");
    const auto* od = result.find_entry("d");
    REQUIRE(oc != nullptr);
    REQUIRE(od != nullptr);
    const auto name = [](const runtime::ColumnEntry& entry, std::size_t g) -> Name {
        if (runtime::is_null(entry, g)) {
            return std::nullopt;
        }
        return std::string(std::get<Cat>(*entry.column)[g]);
    };
    const auto& total = std::get<Column<std::int64_t>>(*result.find("total"));
    const auto& n = std::get<Column<std::int64_t>>(*result.find("n"));
    for (std::size_t g = 0; g < want.size(); ++g) {
        INFO("group " << g);
        CHECK(name(*oc, g) == want[g].c);
        CHECK(name(*od, g) == want[g].d);
        CHECK(total[g] == want[g].total);
        CHECK(n[g] == want[g].n);
    }
}

TEST_CASE("packed group-by keys: null masks of many new groups are filled per row range",
          "[runtime][chunked][aggregate][parallel]") {
    // h2o q10 on its 5%-NA data creates ~1e7 groups in one discovery, and
    // their null masks are written in row ranges across workers. ~400k new
    // groups here, so the fill splits into several ranges: every group's
    // nulls must land on that group, in every range. Three nullable keys
    // (a Categorical and two Int64), each null under a real payload.
    constexpr std::size_t kRows = 500'000;
    const std::vector<std::string> labels{"p", "q", "r", "s", "t", "u", "v"};
    Column<Categorical>::codes_storage codes;
    Column<std::int64_t> a;
    Column<std::int64_t> b;
    Column<std::int64_t> q;
    runtime::ValidityBitmap c_valid;
    runtime::ValidityBitmap a_valid;
    runtime::ValidityBitmap b_valid;
    using Cell = std::optional<std::int64_t>;
    using Key = std::tuple<Cell, Cell, Cell>;
    std::map<Key, std::pair<std::int64_t, std::int64_t>> sums;  // count, total
    for (std::size_t i = 0; i < kRows; ++i) {
        const std::size_t k = (i * 7919) % 400'009;
        const auto cv = static_cast<std::int64_t>(k % 7);
        const auto av = static_cast<std::int64_t>(k / 7);
        const auto bv = static_cast<std::int64_t>(k % 3) - 1;
        const bool c_ok = i % 17 != 3;
        const bool a_ok = i % 19 != 5;
        const bool b_ok = i % 23 != 7;
        const auto qv = static_cast<std::int64_t>(i % 97);
        codes.push_back(static_cast<Column<Categorical>::code_type>(cv));
        a.push_back(av);
        b.push_back(bv);
        q.push_back(qv);
        c_valid.push_back(c_ok);
        a_valid.push_back(a_ok);
        b_valid.push_back(b_ok);
        const Key key{c_ok ? Cell{cv} : std::nullopt, a_ok ? Cell{av} : std::nullopt,
                      b_ok ? Cell{bv} : std::nullopt};
        auto& sum = sums[key];
        ++sum.first;
        sum.second += qv;
    }
    runtime::Table t;
    t.add_column("c", Column<Categorical>(labels, std::move(codes)));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(c_valid));
    t.add_column("a", std::move(a));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(a_valid));
    t.add_column("b", std::move(b));
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(b_valid));
    t.add_column("q", std::move(q));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));
    auto program = parser::parse("t[select { total = sum(q), n = count() }, by { c, a, b }];");
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());
    runtime::ExecutionContext parallel;
    parallel.parallel_threads = 8;
    parallel.parallel_min_rows = 0;
    const auto before = runtime::packed_nullable_key_chunks().load();
    const auto out = runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
    INFO((out.has_value() ? std::string{} : out.error()));
    REQUIRE(out.has_value());
    CHECK(runtime::packed_nullable_key_chunks().load() > before);
    REQUIRE(out->rows() == sums.size());
    const auto* oc = out->find_entry("c");
    const auto* oa = out->find_entry("a");
    const auto* ob = out->find_entry("b");
    REQUIRE(oc != nullptr);
    REQUIRE(oa != nullptr);
    REQUIRE(ob != nullptr);
    const auto& cc = std::get<Column<Categorical>>(*oc->column);
    const auto& ac = std::get<Column<std::int64_t>>(*oa->column);
    const auto& bc = std::get<Column<std::int64_t>>(*ob->column);
    const auto& ot = std::get<Column<std::int64_t>>(*out->find("total"));
    const auto& on = std::get<Column<std::int64_t>>(*out->find("n"));
    std::set<Key> seen;
    for (std::size_t g = 0; g < out->rows(); ++g) {
        const Cell kc = runtime::is_null(*oc, g)
                            ? std::nullopt
                            : Cell{static_cast<std::int64_t>(
                                  std::ranges::find(labels, std::string(cc[g])) - labels.begin())};
        const Cell ka = runtime::is_null(*oa, g) ? std::nullopt : Cell{ac[g]};
        const Cell kb = runtime::is_null(*ob, g) ? std::nullopt : Cell{bc[g]};
        const Key key{kc, ka, kb};
        INFO("group " << g);
        REQUIRE(sums.contains(key));
        REQUIRE(seen.insert(key).second);
        REQUIRE(on[g] == sums.at(key).first);
        REQUIRE(ot[g] == sums.at(key).second);
    }
}

TEST_CASE("chunked aggregate: a narrow-span Int64 key groups through a dense array",
          "[runtime][chunked][aggregate]") {
    // h2o q4's shape: one Int64 key over ~100 distinct values. Its span is a
    // small fraction of the rows, so `key - min` indexes a gid array and the
    // morsels fan out even over one chunk. The chunked runs move the bounds:
    // a later chunk reaches below the first chunk's minimum (rebuild, gids
    // unchanged), and in the `wide` run one chunk spans past the dense limit,
    // so the path retires and the hash paths must carry on with the groups it
    // made. Expected values are computed here, in first-seen order.
    constexpr std::int64_t kRows = 600'000;
    const auto key_of = [](std::int64_t row, bool wide) -> std::int64_t {
        if (wide && row >= 450'000 && row < 460'000) {
            return (row % 7) * 1'000'000'000;  // retires the dense path
        }
        const std::int64_t base = (row * 7919) % 97;
        return row < 300'000 ? base : base - 40;  // later rows reach below
    };
    for (const auto& [grain, wide] :
         {std::pair<const char*, bool>{"", false}, std::pair<const char*, bool>{"70001", false},
          std::pair<const char*, bool>{"70001", true}}) {
        INFO("grain '" << grain << "' wide " << wide);
        runtime::TableRegistry registry;
        std::vector<std::int64_t> want_keys;
        struct Want {
            std::int64_t n = 0;
            std::int64_t sum = 0;
            std::int64_t lo = 0;
            std::int64_t hi = 0;
            std::int64_t first = 0;
        };
        std::map<std::int64_t, Want> want;
        {
            Column<std::int64_t> g;
            Column<std::int64_t> v;
            for (std::int64_t row = 0; row < kRows; ++row) {
                const std::int64_t key = key_of(row, wide);
                const std::int64_t value = ((row * 104729) % 1'000'003) - 500'000;
                g.push_back(key);
                v.push_back(value);
                auto [it, fresh] = want.try_emplace(key);
                Want& w = it->second;
                if (fresh) {
                    want_keys.push_back(key);
                    w.lo = value;
                    w.hi = value;
                    w.first = value;
                }
                ++w.n;
                w.sum += value;
                w.lo = std::min(w.lo, value);
                w.hi = std::max(w.hi, value);
            }
            runtime::Table t;
            t.add_column("g", std::move(g));
            t.add_column("v", std::move(v));
            registry.emplace("t", std::move(t));
        }
        std::optional<ChunkGrainGuard> guard;
        if (*grain != '\0') {
            guard.emplace(grain);
        }
        auto program = parser::parse(
            "t[select { n = count(), s = sum(v), lo = min(v), hi = max(v), f = first(v) }, "
            "by { g }];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.parallel_min_rows = 0;
        const auto p =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
        REQUIRE(p.has_value());

        REQUIRE(p->rows() == want_keys.size());
        const auto& pg = std::get<Column<std::int64_t>>(*p->find("g"));
        const auto& pn = std::get<Column<std::int64_t>>(*p->find("n"));
        const auto& ps = std::get<Column<std::int64_t>>(*p->find("s"));
        const auto& plo = std::get<Column<std::int64_t>>(*p->find("lo"));
        const auto& phi = std::get<Column<std::int64_t>>(*p->find("hi"));
        const auto& pf = std::get<Column<std::int64_t>>(*p->find("f"));
        for (std::size_t i = 0; i < want_keys.size(); ++i) {
            INFO("group " << i);
            const Want& w = want.at(want_keys[i]);
            REQUIRE(pg[i] == want_keys[i]);
            REQUIRE(pn[i] == w.n);
            REQUIRE(ps[i] == w.sum);
            REQUIRE(plo[i] == w.lo);
            REQUIRE(phi[i] == w.hi);
            REQUIRE(pf[i] == w.first);
        }
    }
}

TEST_CASE("median by integer and Categorical keys: parallel cell grouping matches a reference",
          "[runtime][aggregate][median]") {
    // h2o q6: `median(v), std(v) by { id4, id5 }`. Median materializes and
    // groups in `aggregate_table`, which numbers groups in parallel when every
    // key is an integer or a code and their Cartesian span is small. Keys here
    // straddle zero, mix Int64, Date and Categorical, and one shape spans too
    // wide for the cells so the per-row index must give the same answer.
    // Expected values are computed here, in first-seen order.
    constexpr std::size_t kRows = 200'000;
    const std::vector<std::string> labels{"x", "y", "z"};
    Column<std::int64_t> a;
    Column<Date> d;
    Column<std::int64_t> wide;
    std::vector<std::string> c_values;
    Column<double> v;
    for (std::size_t row = 0; row < kRows; ++row) {
        a.push_back(static_cast<std::int64_t>((row * 7919) % 23) - 11);
        d.push_back(Date{static_cast<std::int32_t>(19'000 + ((row * 104'729) % 17))});
        wide.push_back(static_cast<std::int64_t>((row * 31) % 5) * 1'000'000'007);
        c_values.push_back(labels[(row * 13) % labels.size()]);
        v.push_back(static_cast<double>((row * 2'654'435'761ULL) % 100'003) / 7.0);
    }
    runtime::Table t;
    t.add_column("a", a);
    t.add_column("d", d);
    t.add_column("w", wide);
    {
        Column<Categorical>::codes_storage codes;
        for (const auto& value : c_values) {
            codes.push_back(static_cast<Column<Categorical>::code_type>(
                std::ranges::find(labels, value) - labels.begin()));
        }
        t.add_column("c", Column<Categorical>(labels, std::move(codes)));
    }
    t.add_column("v", v);
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    // Group keys, as one string per row for the reference.
    const auto key_text = [&](std::string_view by, std::size_t row) {
        std::string out;
        for (const char k : by) {
            switch (k) {
                case 'a':
                    out += std::to_string(a[row]) + "|";
                    break;
                case 'd':
                    out += std::to_string(d[row].days) + "|";
                    break;
                case 'w':
                    out += std::to_string(wide[row]) + "|";
                    break;
                default:
                    out += c_values[row] + "|";
                    break;
            }
        }
        return out;
    };
    struct Case {
        std::string by;     // key letters, in `by` order
        std::string query;  // aggregates
        bool with_std;
    };
    for (const Case& test :
         {Case{"ad", "m = median(v), s = std(v)", true}, Case{"a", "m = median(v)", false},
          Case{"ca", "m = median(v), s = std(v)", true},
          Case{"w", "m = median(v), s = std(v)", true}}) {
        INFO("by " << test.by << ": " << test.query);
        std::vector<std::string> order;
        std::map<std::string, std::vector<double>> groups;
        for (std::size_t row = 0; row < kRows; ++row) {
            auto key = key_text(test.by, row);
            auto [it, fresh] = groups.try_emplace(key);
            if (fresh) {
                order.push_back(key);
            }
            it->second.push_back(v[row]);
        }
        std::string by_list;
        for (const char k : test.by) {
            by_list += std::string(by_list.empty() ? "" : ", ") + k;
        }
        auto program = parser::parse("t[select { " + test.query + " }, by { " + by_list + " }];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.parallel_min_rows = 0;
        const auto p =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
        REQUIRE(p.has_value());
        REQUIRE(p->rows() == order.size());
        const auto& pm = std::get<Column<double>>(*p->find("m"));
        for (std::size_t g = 0; g < order.size(); ++g) {
            INFO("group " << g << " key " << order[g]);
            // First-seen order, checked through the keys' text.
            std::string got;
            for (const char k : test.by) {
                const auto& col = *p->find(std::string(1, k));
                if (const auto* ints = std::get_if<Column<std::int64_t>>(&col)) {
                    got += std::to_string((*ints)[g]) + "|";
                } else if (const auto* dates = std::get_if<Column<Date>>(&col)) {
                    got += std::to_string((*dates)[g].days) + "|";
                } else {
                    const auto& cat = std::get<Column<Categorical>>(col);
                    got += std::string(cat[g]) + "|";
                }
            }
            REQUIRE(got == order[g]);
            auto values = groups.at(order[g]);
            std::ranges::sort(values);
            const std::size_t n = values.size();
            const double median =
                n % 2 == 1 ? values[n / 2] : (values[(n / 2) - 1] + values[n / 2]) / 2.0;
            REQUIRE(pm[g] == median);
            if (test.with_std) {
                double mean = 0.0;
                for (const double x : values) {
                    mean += x;
                }
                mean /= static_cast<double>(n);
                double m2 = 0.0;
                for (const double x : values) {
                    m2 += (x - mean) * (x - mean);
                }
                const double sd = std::sqrt(m2 / static_cast<double>(n - 1));
                const auto& ps = std::get<Column<double>>(*p->find("s"));
                REQUIRE(std::abs(ps[g] - sd) <= 1e-9 * sd);
            }
        }
    }
}

TEST_CASE("plain aggregates beside median or count_distinct fold after grouping",
          "[runtime][aggregate][median]") {
    // count/sum/mean/min/max next to an aggregate that needs every row's group
    // are folded per row range and merged. Null rows hold payloads a fold must
    // not read; group 6 has one NaN; group 8 is all null. `last` has no such
    // pass, so with it the row loop runs too and must not fold the rest twice.
    // Whole numbers throughout, so every sum is exact in any order.
    constexpr std::size_t kRows = 100'000;
    struct Want {
        std::int64_t rows = 0;
        std::int64_t valid = 0;
        std::int64_t sum = 0;
        std::int64_t lo = std::numeric_limits<std::int64_t>::max();
        std::int64_t hi = std::numeric_limits<std::int64_t>::min();
        std::int64_t last_row = 0;
    };
    constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
    Column<std::int64_t> g;
    Column<std::int64_t> wide;
    Column<std::int64_t> i;
    Column<double> d;
    Column<std::int64_t> pos;
    runtime::ValidityBitmap valid;
    std::map<std::int64_t, Want> want;
    std::vector<std::int64_t> order;
    bool seen_nan = false;
    for (std::size_t row = 0; row < kRows; ++row) {
        const auto key = static_cast<std::int64_t>(row % 9);
        const auto value = static_cast<std::int64_t>((row * 2'654'435'761ULL) % 100'003) - 50'000;
        const bool ok = key != 8 && row % 11 != 4;
        const bool nan = ok && key == 6 && !seen_nan && row > kRows / 2;
        seen_nan = seen_nan || nan;
        g.push_back(key);
        wide.push_back(key * 1'000'000'007);
        i.push_back(ok ? value : 1'000'000'000'000);
        d.push_back(nan ? kNaN : ok ? static_cast<double>(value) : -1e15);
        pos.push_back(static_cast<std::int64_t>(row));
        valid.push_back(ok);
        if (!want.contains(key)) {
            order.push_back(key);
        }
        Want& w = want[key];
        w.rows += 1;
        w.last_row = static_cast<std::int64_t>(row);
        if (ok) {
            w.valid += 1;
            w.sum += value;
            w.lo = std::min(w.lo, value);
            w.hi = std::max(w.hi, value);
        }
    }
    runtime::Table t;
    t.add_column("g", g);
    t.add_column("w", wide);
    t.add_column("i", i);
    t.columns.back().validity = ibex::runtime::Nullness::fresh(runtime::ValidityBitmap(valid));
    t.add_column("d", d);
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(valid));
    t.add_column("pos", pos);
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    for (const std::string collected : {"median(i)", "count_distinct(i)"}) {
        for (const std::string key : {"g", "w"}) {
            for (const std::string extra : {"", ", last = last(pos)"}) {
                INFO(collected << " by " << key << extra);
                auto program = parser::parse(
                    "t[select { c = " + collected +
                    ", n = count(), si = sum(i), mi = mean(i), li = min(i), hi = max(i), "
                    "sd = sum(d), md = mean(d), ld = min(d), hd = max(d)" +
                    extra + " }, by " + key + "];");
                REQUIRE(program.has_value());
                auto ir = parser::lower(program.value());
                REQUIRE(ir.has_value());
                for (const std::size_t threads : {std::size_t{1}, std::size_t{8}}) {
                    INFO("threads " << threads);
                    runtime::ExecutionContext exec;
                    exec.parallel_threads = threads;
                    exec.parallel_min_rows = 0;
                    const auto out =
                        runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
                    REQUIRE(out.has_value());
                    REQUIRE(out->rows() == order.size());
                    const auto ints = [&](const char* name) -> const Column<std::int64_t>& {
                        return std::get<Column<std::int64_t>>(*out->find(name));
                    };
                    const auto dbls = [&](const char* name) -> const Column<double>& {
                        return std::get<Column<double>>(*out->find(name));
                    };
                    for (std::size_t r = 0; r < order.size(); ++r) {
                        INFO("group " << order[r]);
                        const Want& w = want.at(order[r]);
                        REQUIRE(ints("n")[r] == w.rows);
                        if (!extra.empty()) {
                            REQUIRE(ints("last")[r] == w.last_row);
                        }
                        for (const char* name : {"mi", "li", "hi", "md", "ld", "hd"}) {
                            REQUIRE(runtime::is_null(*out->find_entry(name), r) == (w.valid == 0));
                        }
                        if (w.valid == 0) {
                            continue;
                        }
                        REQUIRE(ints("si")[r] == w.sum);
                        REQUIRE(ints("li")[r] == w.lo);
                        REQUIRE(ints("hi")[r] == w.hi);
                        const double mean =
                            static_cast<double>(w.sum) / static_cast<double>(w.valid);
                        REQUIRE(dbls("mi")[r] == mean);
                        if (order[r] == 6) {
                            REQUIRE(std::isnan(dbls("sd")[r]));
                            REQUIRE(std::isnan(dbls("md")[r]));
                            continue;
                        }
                        REQUIRE(dbls("sd")[r] == static_cast<double>(w.sum));
                        REQUIRE(dbls("md")[r] == mean);
                        REQUIRE(dbls("ld")[r] == static_cast<double>(w.lo));
                        REQUIRE(dbls("hd")[r] == static_cast<double>(w.hi));
                    }
                }
            }
        }
    }
}

TEST_CASE("std, alone or beside median: the per-range moment pass skips nulls and merges ranges",
          "[runtime][aggregate][median]") {
    // std() alone (the chunked aggregate) or next to a collected aggregate
    // (folded per row range after grouping, ranges' moments merged per group). An Int64 value
    // column with nulls: null rows hold a large payload a fold must not read; group 7 has one valid
    // value (std null), group 8 none (median and std null). Checked serially and on eight workers,
    // through the cell and the index paths.
    constexpr std::size_t kRows = 300'000;
    Column<std::int64_t> g;
    Column<std::int64_t> wide;
    Column<std::int64_t> v;
    runtime::ValidityBitmap valid;
    std::map<std::int64_t, std::vector<double>> want;
    std::vector<std::int64_t> order;
    bool seen_one = false;
    for (std::size_t row = 0; row < kRows; ++row) {
        auto key = static_cast<std::int64_t>((row * 7919) % 7);
        if (row == 1'000) {
            key = 7;
        } else if (row % 50'000 == 17) {
            key = 8;
        }
        const auto value = static_cast<std::int64_t>((row * 2'654'435'761ULL) % 100'003) - 50'000;
        bool ok = row % 11 != 4;
        if (key == 7) {
            ok = !seen_one;
            seen_one = true;
        } else if (key == 8) {
            ok = false;
        }
        g.push_back(key);
        wide.push_back(key * 1'000'000'007);
        v.push_back(ok ? value : 1'000'000'000'000);
        valid.push_back(ok);
        if (!want.contains(key)) {
            order.push_back(key);
        }
        auto& values = want[key];
        if (ok) {
            values.push_back(static_cast<double>(value));
        }
    }
    runtime::Table t;
    t.add_column("g", g);
    t.add_column("w", wide);
    t.add_column("v", v);
    t.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(valid));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    for (const auto& [key, with_median] : {std::pair{"g", false}, std::pair{"w", false},
                                           std::pair{"g", true}, std::pair{"w", true}}) {
        INFO("by " << key << (with_median ? ", with median" : ", std alone"));
        auto program =
            parser::parse(std::string("t[select { ") + (with_median ? "m = median(v), " : "") +
                          "s = std(v) }, by " + key + "];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        for (const std::size_t threads : {std::size_t{1}, std::size_t{8}}) {
            INFO("threads " << threads);
            runtime::ExecutionContext exec;
            exec.parallel_threads = threads;
            exec.parallel_min_rows = 0;
            const auto out =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
            REQUIRE(out.has_value());
            REQUIRE(out->rows() == order.size());
            const auto* se = out->find_entry("s");
            const auto* me = out->find_entry("m");
            REQUIRE(se != nullptr);
            REQUIRE((me != nullptr) == with_median);
            const auto& sd_col = std::get<Column<double>>(*se->column);
            for (std::size_t r = 0; r < order.size(); ++r) {
                const std::int64_t k = order[r];
                INFO("group " << k);
                const auto& values = want.at(k);
                const std::size_t n = values.size();
                if (me != nullptr) {
                    REQUIRE(runtime::is_null(*me, r) == (n == 0));
                }
                REQUIRE(runtime::is_null(*se, r) == (n < 2));
                if (n < 2) {
                    continue;
                }
                double mean = 0.0;
                for (const double x : values) {
                    mean += x;
                }
                mean /= static_cast<double>(n);
                double m2 = 0.0;
                for (const double x : values) {
                    m2 += (x - mean) * (x - mean);
                }
                const double sd = std::sqrt(m2 / static_cast<double>(n - 1));
                REQUIRE(std::abs(sd_col[r] - sd) <= 1e-9 * sd);
            }
        }
    }
}

TEST_CASE("grouped top-k: partitioned flat heaps take each group's stable-sort rows",
          "[runtime][chunked][topk]") {
    // h2o q8: `order { v desc }, head 2, by g` over many groups. The groups
    // are hash partitioned across workers and keep flat (key, sequence) heaps;
    // only rows still in a heap are copied out, into pieces that are compacted
    // once mostly displaced. Expected rows come from a stable sort per group,
    // computed here: ties go to the earlier row for head and to the later row
    // for tail, and the output is every winner in (key, arrival) order.
    struct Case {
        std::string query;
        bool desc;
        bool tail;
        std::size_t k;
        bool rising;  // every row beats the last: the store must compact
        std::string grain;
        std::int64_t groups = 50'021;  // past rows / 2, a chunk is kept whole
        // 0: `row * 7919 % groups`. 1: `row / 3`, a range every chunk widens.
        // 2: per 70001-row chunk, `r * 3` (more cells than rows, fewer than
        // four a row), the same shifted down (the range widens below its
        // start), `r * 3` again, huge keys (too wide: the groups move into
        // the map), then `r * 3` again, so every move is read back.
        int keys = 0;
    };
    for (const Case& test :
         {Case{"t[order { v desc }, head 2, by g]", true, false, 2, false, ""},
          Case{"t[order { v desc }, head 2, by g]", true, false, 2, false, "70001"},
          Case{"t[order { v }, head 3, by g]", false, false, 3, false, "70001"},
          Case{"t[order { v }, tail 2, by g]", false, true, 2, false, "70001"},
          Case{"t[order { v desc }, head 1, by g]", true, false, 1, true, "300000"},
          Case{"t[order { v desc }, head 2, by g]", true, false, 2, false, "70001", 300'007},
          Case{"t[order { v desc }, head 2, by g]", true, false, 2, false, "70001", 0, 1},
          Case{"t[order { v }, head 2, by g]", false, false, 2, false, "70001", 0, 2},
          Case{"t[order { v desc }, head 2, by g]", true, false, 2, false, "", 0, 2}}) {
        INFO(test.query << " grain '" << test.grain << "' rising " << test.rising << " keys "
                        << test.keys);
        const std::size_t rows = test.rising ? 1'500'000 : 400'000;
        Column<std::int64_t> g;
        Column<double> v;
        Column<std::int64_t> id;
        runtime::ValidityBitmap g_valid;
        g_valid.assign(rows, true);
        for (std::size_t row = 0; row < rows; ++row) {
            std::int64_t key = 0;
            if (test.keys == 1) {
                key = static_cast<std::int64_t>(row / 3);
            } else if (test.keys == 2) {
                const auto r = static_cast<std::int64_t>(row % 70'001);
                switch (row / 70'001) {
                    case 1:
                        key = (r * 3) - 300'000;
                        break;
                    case 3:
                        key = 1'000'000'000'000 + r;
                        break;
                    default:
                        key = r * 3;
                        break;
                }
            } else {
                key = static_cast<std::int64_t>(row * 7919) % test.groups;
            }
            g.push_back(key);
            if (!test.rising && row % 997 == 0) {
                g_valid.set(row, false);  // one null group
            }
            // Few distinct values, so ties decide most winners.
            // Rising, until a last chunk that displaces nothing: the winners
            // are then read through the refs compaction rewrote.
            const double rising = row < 1'200'000 ? static_cast<double>(row) : -1.0;
            v.push_back(test.rising ? rising : static_cast<double>((row * 104'729) % 13) - 6.0);
            id.push_back(static_cast<std::int64_t>(row));
        }
        // Reference: rows per group, stably sorted, then the head or tail.
        std::map<std::int64_t, std::vector<std::size_t>> groups;  // null -> min
        constexpr std::int64_t kNullGroup = std::numeric_limits<std::int64_t>::min();
        for (std::size_t row = 0; row < rows; ++row) {
            groups[g_valid[row] ? g[row] : kNullGroup].push_back(row);
        }
        const auto before = [&](std::size_t a, std::size_t b) {
            return test.desc ? v[a] > v[b] : v[a] < v[b];
        };
        std::vector<std::size_t> want;
        for (auto& [key, members] : groups) {
            std::ranges::stable_sort(members, before);
            const std::size_t take = std::min(test.k, members.size());
            if (test.tail) {
                want.insert(want.end(), members.end() - static_cast<std::ptrdiff_t>(take),
                            members.end());
            } else {
                want.insert(want.end(), members.begin(),
                            members.begin() + static_cast<std::ptrdiff_t>(take));
            }
        }
        std::ranges::sort(want, [&](std::size_t a, std::size_t b) {
            if (v[a] != v[b]) {
                return before(a, b);
            }
            return a < b;
        });

        runtime::Table t;
        t.add_column("g", std::move(g), std::move(g_valid));
        t.add_column("v", std::move(v));
        t.add_column("id", std::move(id));
        runtime::TableRegistry registry;
        registry.emplace("t", std::move(t));
        std::optional<ChunkGrainGuard> guard;
        if (!test.grain.empty()) {
            guard.emplace(test.grain);
        }
        auto program = parser::parse(test.query + ";");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        // One thread takes the single-partition path, whose groups are
        // found by `key - lo` while the keys allow it.
        for (const std::size_t threads : {std::size_t{8}, std::size_t{1}}) {
            INFO("threads " << threads);
            runtime::ExecutionContext exec;
            exec.parallel_threads = threads;
            exec.parallel_min_rows = 0;
            const auto p =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
            REQUIRE(p.has_value());
            REQUIRE(p->rows() == want.size());
            const auto& pid = std::get<Column<std::int64_t>>(*p->find("id"));
            for (std::size_t i = 0; i < want.size(); ++i) {
                INFO("output row " << i);
                REQUIRE(static_cast<std::size_t>(pid[i]) == want[i]);
            }
        }
    }
}

TEST_CASE("top-k of many rows: the stable sort's rows, held as tables",
          "[runtime][chunked][topk]") {
    // From 4096 rows on, an ungrouped top-k sorts row numbers by the keys
    // rather than keeping heaps. Held rows are cut back every 262144 rows, and
    // the worst one kept bounds the rows after it; a single chunk of four times
    // that is bounded by its own first rows. Expected rows come from a stable
    // sort computed here: most keys tie, so arrival decides the winners.
    struct Case {
        std::string order;
        std::string limit;
        std::size_t rows;
        std::string grain;
        int key;  // 0 x (NaNs), 1 n (nulls), 2 s then x, 3 -id (each row wins)
        bool desc = false;
        bool nulls_first = false;
    };
    const double nan = std::numeric_limits<double>::quiet_NaN();
    for (const Case& test :
         {Case{"x", "head 5000", 1'100'000, "", 0},
          Case{"x desc", "tail 5000", 1'100'000, "", 0, true},
          Case{"r", "head 5000", 1'100'000, "", 3}, Case{"x", "head 5000", 600'000, "70001", 0},
          Case{"x desc", "head 30000", 600'000, "70001", 0, true},
          Case{"x", "tail 5000", 600'000, "70001", 0}, Case{"n", "head 5000", 600'000, "70001", 1},
          Case{"n desc", "tail 100000", 600'000, "70001", 1, true},
          Case{"n asc_nulls_first", "head 90000", 600'000, "70001", 1, false, true},
          Case{"s, x", "head 5000", 600'000, "70001", 2},
          Case{"r", "head 5000", 600'000, "70001", 3},
          Case{"x", "head 50000", 20'000, "7001", 0}}) {
        INFO("order { " << test.order << " }, " << test.limit << " of " << test.rows << " grain '"
                        << test.grain << "'");
        Column<double> x;
        Column<std::int64_t> n;
        Column<std::string> s;
        Column<std::int64_t> r;
        Column<std::int64_t> id;
        runtime::ValidityBitmap n_valid;
        n_valid.assign(test.rows, true);
        for (std::size_t row = 0; row < test.rows; ++row) {
            const std::size_t mixed = (row * 104'729) % 1'009;
            x.push_back(mixed == 0 ? nan : static_cast<double>(mixed) - 500.0);
            n.push_back(static_cast<std::int64_t>((row * 7'919) % 211) - 100);
            if (row % 7 == 0) {
                n_valid.set(row, false);
            }
            s.push_back(std::string(1, static_cast<char>('a' + (row % 5))));
            r.push_back(-static_cast<std::int64_t>(row));
            id.push_back(static_cast<std::int64_t>(row));
        }
        const auto x_before = [&](std::size_t a, std::size_t b) {
            // NaN is above every number.
            return !std::isnan(x[a]) && (std::isnan(x[b]) || x[a] < x[b]);
        };
        const auto before = [&](std::size_t a, std::size_t b) {
            switch (test.key) {
                case 0:
                    return test.desc ? x_before(b, a) : x_before(a, b);
                case 1:
                    if (n_valid[a] != n_valid[b]) {
                        return test.nulls_first ? !n_valid[a] : n_valid[a];
                    }
                    return n_valid[a] && (test.desc ? n[b] < n[a] : n[a] < n[b]);
                case 2:
                    return s[a] != s[b] ? s[a] < s[b] : x_before(a, b);
                default:
                    return a > b;
            }
        };
        std::vector<std::size_t> want(test.rows);
        // NOLINTNEXTLINE(modernize-use-ranges): Apple libc++ does not provide ranges::iota.
        std::iota(want.begin(), want.end(), std::size_t{0});
        std::ranges::stable_sort(want, before);
        const std::size_t take = std::min<std::size_t>(std::stoul(test.limit.substr(5)), test.rows);
        if (test.limit.starts_with("tail")) {
            want.erase(want.begin(), want.end() - static_cast<std::ptrdiff_t>(take));
        }
        want.resize(take);

        runtime::Table t;
        t.add_column("x", x);
        t.add_column("n", n, n_valid);
        t.add_column("s", s);
        t.add_column("r", std::move(r));
        t.add_column("id", std::move(id));
        runtime::TableRegistry registry;
        registry.emplace("t", std::move(t));
        std::optional<ChunkGrainGuard> guard;
        if (!test.grain.empty()) {
            guard.emplace(test.grain);
        }
        auto program = parser::parse("t[order { " + test.order + " }, " + test.limit + "];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        for (const std::size_t threads : {std::size_t{4}, std::size_t{1}}) {
            INFO("threads " << threads);
            runtime::ExecutionContext exec;
            exec.parallel_threads = threads;
            exec.parallel_min_rows = 0;
            const auto out =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
            REQUIRE(out.has_value());
            REQUIRE(out->rows() == want.size());
            REQUIRE(out->properties().ordering().has_value());
            const auto& ids = std::get<Column<std::int64_t>>(*out->find("id"));
            const auto& texts = std::get<Column<std::string>>(*out->find("s"));
            const auto& counts = *out->find_entry("n");
            std::size_t wrong = 0;
            for (std::size_t i = 0; i < want.size(); ++i) {
                const bool valid = !counts.validity.has_value() || (*counts.validity)[i];
                wrong += static_cast<std::size_t>(ids[i]) != want[i] || texts[i] != s[want[i]] ||
                                 valid != n_valid[want[i]]
                             ? 1
                             : 0;
            }
            CHECK(wrong == 0);
        }
    }
}

TEST_CASE("chunked grouped head: the first rows of every key, across chunks",
          "[runtime][chunked][head]") {
    // `head n, by k` with no order: each key's first n rows in input order,
    // and the kept rows in input order. Keys are probed in place, one Key per
    // group, so a group found in one chunk must be the same group in the next.
    // Composite keys mix a nullable string with a double whose NaNs form one
    // group and whose -0.0 groups with 0.0, as grouping does everywhere.
    constexpr std::size_t kRows = 50'000;
    Column<std::int64_t> k;
    runtime::ValidityBitmap k_valid;
    k_valid.assign(kRows, true);
    Column<std::string> s;
    runtime::ValidityBitmap s_valid;
    s_valid.assign(kRows, true);
    Column<double> d;
    Column<std::int64_t> id;
    const std::array<double, 4> doubles{0.0, -0.0, std::numeric_limits<double>::quiet_NaN(), 1.5};
    for (std::size_t row = 0; row < kRows; ++row) {
        k.push_back(static_cast<std::int64_t>((row * 7919) % 1'009));
        if (row % 101 == 0) {
            k_valid.set(row, false);
        }
        s.push_back("s" + std::to_string((row * 31) % 17));
        if (row % 89 == 0) {
            s_valid.set(row, false);
        }
        d.push_back(doubles[(row / 5) % doubles.size()]);
        id.push_back(static_cast<std::int64_t>(row));
    }
    // Reference group labels: nulls as their own group, NaN as one, -0.0 as 0.
    const auto int_group = [&](std::size_t row) {
        return k_valid[row] ? std::to_string(k[row]) : std::string{"null"};
    };
    const auto pair_group = [&](std::size_t row) {
        const double value = d[row];
        const std::string number =
            std::isnan(value) ? "nan" : std::to_string(value == 0.0 ? 0.0 : value);
        return (s_valid[row] ? std::string{s[row]} : std::string{"null"}) + "|" + number;
    };
    // Labels first: the columns move into the table below.
    std::vector<std::string> int_groups;
    std::vector<std::string> pair_groups;
    int_groups.reserve(kRows);
    pair_groups.reserve(kRows);
    for (std::size_t row = 0; row < kRows; ++row) {
        int_groups.push_back(int_group(row));
        pair_groups.push_back(pair_group(row));
    }
    runtime::Table t;
    t.add_column("k", std::move(k), std::move(k_valid));
    t.add_column("s", std::move(s), std::move(s_valid));
    t.add_column("d", std::move(d));
    t.add_column("id", std::move(id));
    struct Case {
        std::string query;
        std::size_t n;
        bool pair;
    };
    for (const Case& test :
         {Case{"t[head 3, by { k }];", 3, false}, Case{"t[head 1, by { k }];", 1, false},
          Case{"t[head 2, by { s, d }];", 2, true}}) {
        std::map<std::string, std::size_t> taken;
        std::vector<std::int64_t> want;
        for (std::size_t row = 0; row < kRows; ++row) {
            if (taken[test.pair ? pair_groups[row] : int_groups[row]]++ < test.n) {
                want.push_back(static_cast<std::int64_t>(row));
            }
        }
        runtime::TableRegistry registry;
        registry.emplace("t", t);
        for (const std::string grain : {"", "997", "50000"}) {
            INFO(test.query << " grain '" << grain << "'");
            std::optional<ChunkGrainGuard> guard;
            if (!grain.empty()) {
                guard.emplace(grain);
            }
            auto program = parser::parse(test.query);
            REQUIRE(program.has_value());
            auto ir = parser::lower(program.value());
            REQUIRE(ir.has_value());
            const auto p = runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, {});
            REQUIRE(p.has_value());
            const auto& got = std::get<Column<std::int64_t>>(*p->find("id"));
            std::vector<std::int64_t> rows;
            rows.reserve(got.size());
            for (std::size_t i = 0; i < got.size(); ++i) {
                rows.push_back(got[i]);
            }
            CHECK(rows == want);
        }
    }
}

TEST_CASE("chunked aggregate: a nullable narrow-span Int64 key keeps the dense array",
          "[runtime][chunked][aggregate][validity]") {
    // h2o q4 with NAs: `by id4` where id4 has nulls. The null key is one more
    // dense cell, so the path no longer migrates to the generic one. Row 0 is
    // null (the null group is gid 0); the payload under a null is far outside
    // the span, so a null read as a value would index past the array. The
    // chunked runs widen the bounds below the first chunk (rebuild, the null
    // cell moves; a later chunk reaches above, so the old null cell becomes a
    // value cell), and in the `wide` run the path retires with a null group
    // already made, so the generic path must adopt it. Expected values are
    // computed here, in first-seen order; the null group is key nullopt.
    constexpr std::int64_t kRows = 600'000;
    const auto is_null_row = [](std::int64_t row) { return row % 13 == 0; };
    const auto key_of = [](std::int64_t row, bool wide) -> std::int64_t {
        if (wide && row >= 450'000 && row < 460'000) {
            return (row % 7) * 1'000'000'000;
        }
        const std::int64_t base = (row * 7919) % 97;
        if (row < 300'000) {
            return base;
        }
        return row < 400'000 ? base - 40 : base + 50;
    };
    for (const auto& [grain, wide] :
         {std::pair<const char*, bool>{"", false}, std::pair<const char*, bool>{"70001", false},
          std::pair<const char*, bool>{"70001", true}}) {
        INFO("grain '" << grain << "' wide " << wide);
        runtime::TableRegistry registry;
        struct Want {
            std::int64_t n = 0;
            std::int64_t sum = 0;
        };
        std::vector<std::optional<std::int64_t>> want_keys;
        std::map<std::optional<std::int64_t>, Want> want;
        {
            Column<std::int64_t> g;
            Column<std::int64_t> v;
            runtime::ValidityBitmap valid;
            for (std::int64_t row = 0; row < kRows; ++row) {
                const bool null = is_null_row(row);
                const std::int64_t value = ((row * 104729) % 1'000'003) - 500'000;
                g.push_back(null ? 5'000'000'000'000 + row : key_of(row, wide));
                valid.push_back(!null);
                v.push_back(value);
                const std::optional<std::int64_t> key =
                    null ? std::nullopt : std::optional{key_of(row, wide)};
                auto [it, fresh] = want.try_emplace(key);
                if (fresh) {
                    want_keys.push_back(key);
                }
                ++it->second.n;
                it->second.sum += value;
            }
            runtime::Table t;
            t.add_column("g", std::move(g), std::move(valid));
            t.add_column("v", std::move(v));
            registry.emplace("t", std::move(t));
        }
        std::optional<ChunkGrainGuard> guard;
        if (*grain != '\0') {
            guard.emplace(grain);
        }
        auto program = parser::parse("t[select { n = count(), s = sum(v) }, by g];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.parallel_min_rows = 0;
        const auto p =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
        REQUIRE(p.has_value());

        REQUIRE(p->rows() == want_keys.size());
        const auto* g_entry = p->find_entry("g");
        REQUIRE(g_entry != nullptr);
        const auto& pg = std::get<Column<std::int64_t>>(*g_entry->column);
        const auto& pn = std::get<Column<std::int64_t>>(*p->find("n"));
        const auto& ps = std::get<Column<std::int64_t>>(*p->find("s"));
        for (std::size_t i = 0; i < want_keys.size(); ++i) {
            INFO("group " << i);
            const bool null = runtime::is_null(*g_entry, i);
            REQUIRE(null == !want_keys[i].has_value());
            if (!null) {
                REQUIRE(pg[i] == *want_keys[i]);
            }
            const Want& w = want.at(want_keys[i]);
            REQUIRE(pn[i] == w.n);
            REQUIRE(ps[i] == w.sum);
        }
    }
}

TEST_CASE("median by nullable integer and Categorical keys: parallel cell grouping keeps nulls",
          "[runtime][aggregate][median][validity]") {
    // h2o q6 with NAs: the keys of `median(v) by { id4, id5 }` have nulls. A
    // nullable key's null takes one offset past its span, so the parallel cell
    // grouping still runs. The payload under an Int64 null is far outside the
    // span, so a null read as a value would index past the cells; `z` is null
    // on every row. Expected values are computed here, in first-seen order.
    constexpr std::size_t kRows = 200'000;
    const std::vector<std::string> labels{"x", "y", "z"};
    Column<std::int64_t> a;
    runtime::ValidityBitmap a_valid;
    Column<Date> d;
    Column<std::int64_t> z;
    runtime::ValidityBitmap z_valid;
    Column<Categorical>::codes_storage c_codes;
    runtime::ValidityBitmap c_valid;
    Column<double> v;
    const auto a_null = [](std::size_t row) { return row % 11 == 0; };
    const auto c_null = [](std::size_t row) { return row % 7 == 3; };
    for (std::size_t row = 0; row < kRows; ++row) {
        a.push_back(a_null(row) ? 9'000'000'000'000 + static_cast<std::int64_t>(row)
                                : static_cast<std::int64_t>((row * 7919) % 23) - 11);
        a_valid.push_back(!a_null(row));
        d.push_back(Date{static_cast<std::int32_t>(19'000 + ((row * 104'729) % 17))});
        z.push_back(static_cast<std::int64_t>(row));
        z_valid.push_back(false);
        c_codes.push_back(static_cast<Column<Categorical>::code_type>((row * 13) % labels.size()));
        c_valid.push_back(!c_null(row));
        v.push_back(static_cast<double>((row * 2'654'435'761ULL) % 100'003) / 7.0);
    }
    runtime::Table t;
    t.add_column("a", a, a_valid);
    t.add_column("d", d);
    t.add_column("z", z, z_valid);
    t.add_column("c", Column<Categorical>(labels, std::move(c_codes)), c_valid);
    t.add_column("v", v);
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    const auto key_text = [&](std::string_view by, std::size_t row) {
        std::string out;
        for (const char k : by) {
            switch (k) {
                case 'a':
                    out += a_null(row) ? "null|" : std::to_string(a[row]) + "|";
                    break;
                case 'd':
                    out += std::to_string(d[row].days) + "|";
                    break;
                case 'z':
                    out += "null|";
                    break;
                default:
                    out += c_null(row) ? "null|" : labels[(row * 13) % labels.size()] + "|";
                    break;
            }
        }
        return out;
    };
    for (const std::string by : {"a", "ad", "ca", "za"}) {
        INFO("by " << by);
        std::vector<std::string> order;
        std::map<std::string, std::vector<double>> groups;
        for (std::size_t row = 0; row < kRows; ++row) {
            auto key = key_text(by, row);
            auto [it, fresh] = groups.try_emplace(key);
            if (fresh) {
                order.push_back(key);
            }
            it->second.push_back(v[row]);
        }
        std::string by_list;
        for (const char k : by) {
            by_list += std::string(by_list.empty() ? "" : ", ") + k;
        }
        auto program =
            parser::parse("t[select { m = median(v), n = count() }, by { " + by_list + " }];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.parallel_min_rows = 0;
        const auto p =
            runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
        REQUIRE(p.has_value());
        REQUIRE(p->rows() == order.size());
        const auto& pm = std::get<Column<double>>(*p->find("m"));
        const auto& pn = std::get<Column<std::int64_t>>(*p->find("n"));
        for (std::size_t g = 0; g < order.size(); ++g) {
            INFO("group " << g << " key " << order[g]);
            std::string got;
            for (const char k : by) {
                const auto* entry = p->find_entry(std::string(1, k));
                REQUIRE(entry != nullptr);
                if (runtime::is_null(*entry, g)) {
                    got += "null|";
                } else if (const auto* ints = std::get_if<Column<std::int64_t>>(&*entry->column)) {
                    got += std::to_string((*ints)[g]) + "|";
                } else if (const auto* dates = std::get_if<Column<Date>>(&*entry->column)) {
                    got += std::to_string((*dates)[g].days) + "|";
                } else {
                    got += std::string(std::get<Column<Categorical>>(*entry->column)[g]) + "|";
                }
            }
            REQUIRE(got == order[g]);
            auto values = groups.at(order[g]);
            std::ranges::sort(values);
            const std::size_t n = values.size();
            REQUIRE(static_cast<std::size_t>(pn[g]) == n);
            const double median =
                n % 2 == 1 ? values[n / 2] : (values[(n / 2) - 1] + values[n / 2]) / 2.0;
            REQUIRE(pm[g] == median);
        }
    }
}

TEST_CASE("chunked aggregate: owned gid ranges accumulate many groups exactly as serially",
          "[runtime][chunked][aggregate]") {
    // h2o q5 at K=1e1: ~1e6 groups, so no per-morsel partial fits and the
    // rows were accumulated serially. Owned gid ranges run them across
    // workers, each group's rows still in row order on one thread, so the
    // answer must equal the serial one bit for bit -- the Double sums, First
    // and Last included. A null-bearing value column rides along. The serial
    // answer is the same query on one thread, where the path cannot fan out;
    // a hand-computed reference pins the Int64 sums and counts too.
    constexpr std::int64_t kRows = (std::int64_t{1} << 20) + 12'345;
    constexpr std::int64_t kGroups = 200'003;
    runtime::TableRegistry registry;
    std::map<std::int64_t, std::pair<std::int64_t, std::int64_t>> want;  // key -> (n, sum)
    {
        Column<std::int64_t> g;
        Column<std::int64_t> iv;
        Column<double> dv;
        runtime::ValidityBitmap dv_valid;
        for (std::int64_t row = 0; row < kRows; ++row) {
            const std::int64_t key = (row * 7919) % kGroups;
            const std::int64_t value = ((row * 104'729) % 1'000'003) - 500'000;
            g.push_back(key);
            iv.push_back(value);
            dv.push_back(static_cast<double>(value) / 7.0);
            dv_valid.push_back(row % 5 != 0);
            auto& [n, sum] = want[key];
            ++n;
            sum += value;
        }
        runtime::Table t;
        t.add_column("g", std::move(g));
        t.add_column("iv", std::move(iv));
        t.add_column("dv", std::move(dv), std::move(dv_valid));
        registry.emplace("t", std::move(t));
    }
    auto program = parser::parse(
        "t[select { n = count(), s = sum(iv), ds = sum(dv), m = mean(dv), lo = min(dv), "
        "hi = max(iv), f = first(dv), l = last(iv), sd = std(dv) }, by g];");
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());
    const auto run = [&](bool owned) {
        runtime::ExecutionContext exec;
        exec.parallel_threads = owned ? 8 : 1;
        exec.parallel_min_rows = 0;
        return runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
    };
    const auto serial = run(false);
    const auto owned = run(true);
    REQUIRE(serial.has_value());
    REQUIRE(owned.has_value());
    const auto mismatch = runtime::compare_tables(*serial, *owned);
    INFO((mismatch.has_value() ? mismatch->message() : std::string{}));
    REQUIRE_FALSE(mismatch.has_value());

    REQUIRE(owned->rows() == want.size());
    const auto& pg = std::get<Column<std::int64_t>>(*owned->find("g"));
    const auto& pn = std::get<Column<std::int64_t>>(*owned->find("n"));
    const auto& ps = std::get<Column<std::int64_t>>(*owned->find("s"));
    for (std::size_t i = 0; i < owned->rows(); ++i) {
        const auto& [n, sum] = want.at(pg[i]);
        INFO("group " << i << " key " << pg[i]);
        REQUIRE(pn[i] == n);
        REQUIRE(ps[i] == sum);
    }
}

TEST_CASE("chunked aggregate: parallel dense gid numbering keeps first-seen order",
          "[runtime][chunked][aggregate]") {
    // h2o q5/q3 at K=1e1: ~1e6 int ids or Categorical codes, too many cells
    // for the fused partials, so groups were numbered by a serial probe. They
    // are now numbered across workers; the groups must still come out in
    // first-seen order, which is checked against a reference here, and equal
    // the serial numbering, for an Int64 key with and without nulls (the null
    // cell) and a Categorical key. The second half of the rows draws from
    // twice the keys, so in 1.05M-row chunks the second chunk numbers new
    // groups across workers on top of existing ones, past the first chunk's
    // key range.
    constexpr std::size_t kRows = (std::size_t{1} << 21) + 4'321;
    constexpr std::int64_t kGroups = 150'001;
    constexpr std::int64_t kAllGroups = (2 * kGroups) + 1;
    std::vector<std::string> labels;
    labels.reserve(static_cast<std::size_t>(kAllGroups));
    for (std::int64_t i = 0; i < kAllGroups; ++i) {
        labels.push_back("k" + std::to_string(i));
    }
    Column<std::int64_t> g;
    runtime::ValidityBitmap g_valid;
    Column<Categorical>::codes_storage codes;
    Column<std::int64_t> v;
    std::vector<std::int64_t> key_of_row(kRows);
    for (std::size_t row = 0; row < kRows; ++row) {
        const auto key = static_cast<std::int64_t>(
            (row * 2'654'435'761ULL) %
            static_cast<std::uint64_t>(row < kRows / 2 ? kGroups : kAllGroups));
        key_of_row[row] = key;
        g.push_back(key);
        g_valid.push_back(row % 17 != 5);
        codes.push_back(static_cast<Column<Categorical>::code_type>(key));
        v.push_back(static_cast<std::int64_t>(row % 1'000));
    }
    runtime::Table t;
    t.add_column("g", g);
    t.add_column("gn", g, g_valid);
    t.add_column("c", Column<Categorical>(labels, std::move(codes)));
    t.add_column("v", std::move(v));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    for (const std::string key : {"g", "gn", "c"}) {
        INFO("by " << key);
        // First-seen order of the keys; -1 stands for the null group.
        std::vector<std::int64_t> order;
        {
            std::vector<std::uint8_t> seen(static_cast<std::size_t>(kAllGroups) + 1, 0);
            for (std::size_t row = 0; row < kRows; ++row) {
                const bool null = key == "gn" && row % 17 == 5;
                const std::size_t slot = null ? static_cast<std::size_t>(kAllGroups)
                                              : static_cast<std::size_t>(key_of_row[row]);
                if (seen[slot] == 0U) {
                    seen[slot] = 1U;
                    order.push_back(null ? -1 : key_of_row[row]);
                }
            }
        }
        auto program = parser::parse("t[select { n = count(), s = sum(v) }, by " + key + "];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        for (const bool chunked : {false, true}) {
            INFO("chunked: " << chunked);
            std::optional<ChunkGrainGuard> guard;
            if (chunked) {
                guard.emplace("1050000");
            }
            const auto run = [&](bool parallel_gids) {
                runtime::ExecutionContext exec;
                exec.parallel_threads = parallel_gids ? 8 : 1;
                exec.parallel_min_rows = 0;
                return runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, exec);
            };
            const auto serial = run(false);
            const auto fanned = run(true);
            REQUIRE(serial.has_value());
            REQUIRE(fanned.has_value());
            const auto mismatch = runtime::compare_tables(*serial, *fanned);
            INFO((mismatch.has_value() ? mismatch->message() : std::string{}));
            REQUIRE_FALSE(mismatch.has_value());

            REQUIRE(fanned->rows() == order.size());
            const auto* entry = fanned->find_entry(key);
            REQUIRE(entry != nullptr);
            for (std::size_t i = 0; i < order.size(); ++i) {
                INFO("group " << i);
                if (order[i] < 0) {
                    REQUIRE(runtime::is_null(*entry, i));
                } else if (key == "c") {
                    REQUIRE(std::string(std::get<Column<Categorical>>(*entry->column)[i]) ==
                            labels[static_cast<std::size_t>(order[i])]);
                } else {
                    REQUIRE_FALSE(runtime::is_null(*entry, i));
                    REQUIRE(std::get<Column<std::int64_t>>(*entry->column)[i] == order[i]);
                }
            }
        }
    }
}

TEST_CASE("chunked aggregate: many string groups come out in first-seen order, bytes intact",
          "[runtime][chunked][aggregate]") {
    // h2o q3 at K=2e0: ~5M string groups. Partitioned discovery now numbers
    // groups by scanning rows rather than merging partitions, writes keys
    // back in parallel, and Emission lays the key column out from per-block
    // lengths so spans copy bytes in parallel. Keys vary in length (one is
    // empty) so a wrong offset shows up as a wrong key. Expected values are
    // computed here, in first-seen order, over one chunk and several.
    constexpr std::size_t kRows = 700'001;
    constexpr std::size_t kGroups = 300'007;
    const auto key_of = [](std::size_t row) -> std::string {
        const std::size_t id = (row * 2'654'435'761ULL) % kGroups;
        if (id == 17) {
            return "";
        }
        return "k" + std::to_string(id) + std::string(id % 23, 'x');
    };
    runtime::TableRegistry registry;
    std::vector<std::string> order;
    std::map<std::string, std::pair<std::int64_t, std::int64_t>> want;  // key -> (n, sum)
    {
        std::vector<std::string> keys(kRows);
        Column<std::int64_t> v;
        for (std::size_t row = 0; row < kRows; ++row) {
            keys[row] = key_of(row);
            const auto value = static_cast<std::int64_t>(row % 1'009);
            v.push_back(value);
            auto [it, fresh] = want.try_emplace(keys[row]);
            if (fresh) {
                order.push_back(keys[row]);
            }
            ++it->second.first;
            it->second.second += value;
        }
        runtime::Table t;
        t.add_column("k", Column<std::string>{keys});
        t.add_column("v", std::move(v));
        registry.emplace("t", std::move(t));
    }
    // `k2` is built per chunk, so each chunk's key bytes are freed once the
    // aggregate has read them: a group key that kept a view of its row
    // instead of its own copy reads another chunk's bytes.
    const std::vector<std::pair<std::string, std::string>> queries{
        {"t[select { n = count(), s = sum(v) }, by k];", "k"},
        {"t[update { k2 = `${k}` }][select { n = count(), s = sum(v) }, by k2];", "k2"}};
    for (const auto& [query, key_name] : queries) {
        for (const char* grain : {"", "100003"}) {
            INFO("grain '" << grain << "' query " << query);
            std::optional<ChunkGrainGuard> guard;
            if (*grain != '\0') {
                guard.emplace(grain);
            }
            auto program = parser::parse(query);
            REQUIRE(program.has_value());
            auto ir = parser::lower(program.value());
            REQUIRE(ir.has_value());
            runtime::ExecutionContext parallel;
            parallel.parallel_threads = 8;
            parallel.parallel_min_rows = 0;
            const auto p =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
            REQUIRE(p.has_value());
            REQUIRE(p->rows() == order.size());
            const auto& pk = std::get<Column<std::string>>(*p->find(key_name));
            const auto& pn = std::get<Column<std::int64_t>>(*p->find("n"));
            const auto& ps = std::get<Column<std::int64_t>>(*p->find("s"));
            for (std::size_t i = 0; i < order.size(); ++i) {
                INFO("group " << i);
                REQUIRE(pk[i] == order[i]);
                const auto& [n, sum] = want.at(order[i]);
                REQUIRE(pn[i] == n);
                REQUIRE(ps[i] == sum);
            }
        }
    }
}

TEST_CASE("chunked aggregate: six-column keys at ~1 group per row match a reference",
          "[runtime][chunked][aggregate]") {
    // h2o q10: `by { id1, ..., id6 }` with nearly every row its own group.
    // The packed key (Categoricals and Int64s) now travels with its row
    // through the scatter; the generic key (a String among them, and a
    // nullable Int64) prefetches its columns; both fill their new groups'
    // keys by row range, Categorical text and codes included. Expected values
    // are computed here, in first-seen order, over one chunk and several.
    constexpr std::size_t kRows = 300'007;
    const std::vector<std::string> labels{"a", "bb", "ccc", "dddd", "eeeee"};
    Column<Categorical>::codes_storage c1;
    Column<Categorical>::codes_storage c2;
    std::vector<std::string> s3(kRows);
    runtime::ValidityBitmap s3_valid;
    Column<std::int64_t> i4;
    Column<std::int64_t> i5;
    runtime::ValidityBitmap i5_valid;
    Column<std::int64_t> i6;
    Column<std::int64_t> v;
    std::vector<std::array<std::int64_t, 6>> raw(kRows);
    const auto s3_null = [&](std::size_t row) { return raw[row][2] % 13 == 0; };
    for (std::size_t row = 0; row < kRows; ++row) {
        const std::uint64_t h = (row * 2'654'435'761ULL) % 250'013;
        raw[row] = {static_cast<std::int64_t>(h % 5),
                    static_cast<std::int64_t>((h / 5) % 5),
                    static_cast<std::int64_t>((h / 25) % 97),
                    static_cast<std::int64_t>((h / 2425) % 11) - 5,
                    static_cast<std::int64_t>(h % 7),
                    static_cast<std::int64_t>(h % 3)};
        c1.push_back(static_cast<Column<Categorical>::code_type>(raw[row][0]));
        c2.push_back(static_cast<Column<Categorical>::code_type>(raw[row][1]));
        s3[row] = "s" + std::to_string(raw[row][2]) +
                  std::string(static_cast<std::size_t>(raw[row][2] % 9), 'z');
        s3_valid.push_back(!s3_null(row));
        i4.push_back(raw[row][3]);
        i5.push_back(raw[row][4]);
        i5_valid.push_back(raw[row][4] != 6);  // ~1/7 null
        i6.push_back(raw[row][5]);
        v.push_back(static_cast<std::int64_t>(row % 1'013));
    }
    runtime::Table t;
    t.add_column("c1", Column<Categorical>(labels, std::move(c1)));
    t.add_column("c2", Column<Categorical>(labels, std::move(c2)));
    t.add_column("s3", Column<std::string>{s3}, std::move(s3_valid));
    t.add_column("i4", std::move(i4));
    t.add_column("i5", std::move(i5), std::move(i5_valid));
    t.add_column("i6", std::move(i6));
    t.add_column("v", std::move(v));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));

    // packed: c1, c2, i4, i6 (+ i5 when null-free is not required: the
    // generic case covers the nullable one); generic: all six.
    struct Shape {
        std::string by;
        std::vector<int> cols;  // indices into raw
    };
    for (const Shape& shape : {Shape{"c1, c2, i4, i6", {0, 1, 3, 5}},
                               Shape{"c1, c2, s3, i4, i5, i6", {0, 1, 2, 3, 4, 5}}}) {
        std::vector<std::string> order;
        std::map<std::string, std::pair<std::int64_t, std::int64_t>> want;
        for (std::size_t row = 0; row < kRows; ++row) {
            std::string key;
            for (const int c : shape.cols) {
                if (c == 4 && raw[row][4] == 6) {
                    key += "null|";
                } else if (c == 0 || c == 1) {
                    key += labels[static_cast<std::size_t>(raw[row][static_cast<std::size_t>(c)])] +
                           "|";
                } else if (c == 2) {
                    key += s3_null(row) ? std::string("null|") : s3[row] + "|";
                } else {
                    key += std::to_string(raw[row][static_cast<std::size_t>(c)]) + "|";
                }
            }
            auto [it, fresh] = want.try_emplace(key);
            if (fresh) {
                order.push_back(key);
            }
            ++it->second.first;
            it->second.second += static_cast<std::int64_t>(row % 1'013);
        }
        for (const char* grain : {"", "70001"}) {
            INFO("by " << shape.by << " grain '" << grain << "'");
            std::optional<ChunkGrainGuard> guard;
            if (*grain != '\0') {
                guard.emplace(grain);
            }
            auto program =
                parser::parse("t[select { n = count(), s = sum(v) }, by { " + shape.by + " }];");
            REQUIRE(program.has_value());
            auto ir = parser::lower(program.value());
            REQUIRE(ir.has_value());
            runtime::ExecutionContext parallel;
            parallel.parallel_threads = 8;
            parallel.parallel_min_rows = 0;
            const auto p =
                runtime::interpret(*ir.value(), registry, nullptr, nullptr, nullptr, parallel);
            REQUIRE(p.has_value());
            REQUIRE(p->rows() == order.size());
            const auto& pn = std::get<Column<std::int64_t>>(*p->find("n"));
            const auto& ps = std::get<Column<std::int64_t>>(*p->find("s"));
            const std::vector<std::string> names{"c1", "c2", "s3", "i4", "i5", "i6"};
            for (std::size_t g = 0; g < order.size(); ++g) {
                INFO("group " << g);
                std::string got;
                for (const int c : shape.cols) {
                    const auto* entry = p->find_entry(names[static_cast<std::size_t>(c)]);
                    REQUIRE(entry != nullptr);
                    if (runtime::is_null(*entry, g)) {
                        got += "null|";
                    } else if (const auto* cat =
                                   std::get_if<Column<Categorical>>(&*entry->column)) {
                        got += std::string((*cat)[g]) + "|";
                    } else if (const auto* str =
                                   std::get_if<Column<std::string>>(&*entry->column)) {
                        got += std::string((*str)[g]) + "|";
                    } else {
                        got +=
                            std::to_string(std::get<Column<std::int64_t>>(*entry->column)[g]) + "|";
                    }
                }
                REQUIRE(got == order[g]);
                const auto& [n, sum] = want.at(order[g]);
                REQUIRE(pn[g] == n);
                REQUIRE(ps[g] == sum);
            }
        }
    }
}

TEST_CASE("chunked aggregate: packed keys keep Categorical columns as codes across chunks",
          "[runtime][chunked][aggregate]") {
    // The packed path's key store holds a Categorical key as codes alone,
    // reading its text through the dictionary. A later chunk over the same
    // dictionary extends the codes; one over another dictionary (reordered,
    // with a new label) has the text stored first; one whose key turns
    // nullable migrates the aggregate to the generic path. The combined
    // transition keeps comparing labels across different dictionaries.
    // The reference counts and sums groups in first-seen order.
    constexpr std::size_t kRows = 40'000;  // over the partitioned path's row gate
    enum class Later : std::uint8_t { SameDictionary, OtherDictionary, Nulls, OtherWithNulls };

    for (const Later later :
         {Later::SameDictionary, Later::OtherDictionary, Later::Nulls, Later::OtherWithNulls}) {
        INFO("later chunk " << static_cast<int>(later));
        // Fresh per run, each with an index that matches it: a dictionary is
        // shared append-only, so the output may grow it (here with `t`).
        const auto dictionary = [](std::vector<std::string> labels) {
            auto index = std::make_shared<Column<Categorical>::index_map>();
            for (std::size_t i = 0; i < labels.size(); ++i) {
                index->emplace(labels[i], static_cast<Column<Categorical>::code_type>(i));
            }
            return std::pair{std::make_shared<std::vector<std::string>>(std::move(labels)),
                             std::move(index)};
        };
        const auto [dict_a, index_a] = dictionary({"p", "q", "r", "s"});
        // The reordered chunk opens with the first stored key, "p", whose
        // code moved from 0 to 1. A new label arrives later in the chunk.
        const auto [dict_a2, index_a2] = dictionary({"s", "p", "q", "t", "r"});
        const auto [dict_b, index_b] = dictionary({"x", "y", "z"});
        std::vector<std::string> order;
        std::map<std::string, std::pair<std::int64_t, std::int64_t>> want;
        std::vector<runtime::Chunk> chunks;
        const std::size_t n_chunks = later == Later::OtherWithNulls ? 3 : 2;
        for (std::size_t k = 0; k < n_chunks; ++k) {
            const bool other =
                k == 1 && (later == Later::OtherDictionary || later == Later::OtherWithNulls);
            const auto& a_dict = other ? dict_a2 : dict_a;
            const bool nulls = k == 1 && (later == Later::Nulls || later == Later::OtherWithNulls);
            Column<Categorical> a{a_dict, other ? index_a2 : index_a};
            Column<Categorical> b{dict_b, index_b};
            Column<std::int64_t> c;
            Column<std::int64_t> v;
            runtime::ValidityBitmap a_valid;
            const std::size_t rows = k == 2 ? 31 : kRows;
            for (std::size_t i = 0; i < rows; ++i) {
                const auto a_code =
                    static_cast<Column<Categorical>::code_type>(((i * 7) + k) % a_dict->size());
                const auto b_code = static_cast<Column<Categorical>::code_type>((i / 3) % 3);
                const auto c_value = static_cast<std::int64_t>((i * 13) % 997) - 400;
                const auto value = static_cast<std::int64_t>(i % 101);
                const bool a_ok = !nulls || i % 11 != 4;
                a.push_code(a_ok ? a_code : 123456789);
                b.push_code(b_code);
                c.push_back(c_value);
                v.push_back(value);
                a_valid.push_back(a_ok);
                const std::string key =
                    (a_ok ? (*a_dict)[static_cast<std::size_t>(a_code)] : std::string("null")) +
                    "|" + (*dict_b)[static_cast<std::size_t>(b_code)] + "|" +
                    std::to_string(c_value);
                auto [it, fresh] = want.try_emplace(key);
                if (fresh) {
                    order.push_back(key);
                }
                ++it->second.first;
                it->second.second += value;
            }
            runtime::Chunk chunk;
            const auto add = [&](const std::string& name, runtime::ColumnValue column) {
                runtime::ColumnEntry entry;
                entry.name = name;
                entry.column = std::make_shared<runtime::ColumnValue>(std::move(column));
                chunk.columns.push_back(std::move(entry));
            };
            add("a", std::move(a));
            if (nulls) {
                chunk.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(a_valid));
            }
            add("b", std::move(b));
            add("c", std::move(c));
            add("v", std::move(v));
            chunks.push_back(std::move(chunk));
        }
        runtime::ExternRegistry externs;
        externs.register_chunked_table("cat_code_keys", [&](const runtime::ExternArgs&) {
            return std::expected<runtime::OperatorPtr, std::string>{
                std::make_unique<VectorSource>(chunks)};
        });
        auto program = parser::parse(
            "extern fn cat_code_keys() -> DataFrame from \"x.hpp\"; "
            "cat_code_keys()[select { n = count(), s = sum(v) }, by { a, b, c }];");
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        runtime::ExecutionContext parallel;
        parallel.parallel_threads = 8;
        parallel.parallel_min_rows = 0;
        const runtime::TableRegistry registry;
        const auto code_only_before = runtime::code_only_key_columns().load();
        const auto p =
            runtime::interpret(*ir.value(), registry, nullptr, &externs, nullptr, parallel);
        INFO((p.has_value() ? std::string{} : p.error()));
        REQUIRE(p.has_value());
        // Guards the test: the key store really held codes alone (a and b).
        CHECK(runtime::code_only_key_columns().load() >= code_only_before + 2);
        const auto* pa = p->find_entry("a");
        REQUIRE(pa != nullptr);
        const auto& a_out = std::get<Column<Categorical>>(*pa->column);
        const auto& b_out = std::get<Column<Categorical>>(*p->find("b"));
        const auto& c_out = std::get<Column<std::int64_t>>(*p->find("c"));
        const auto& pn = std::get<Column<std::int64_t>>(*p->find("n"));
        REQUIRE(p->rows() == order.size());
        const auto& ps = std::get<Column<std::int64_t>>(*p->find("s"));
        for (std::size_t g = 0; g < order.size(); ++g) {
            INFO("group " << g);
            const std::string got =
                (runtime::is_null(*pa, g) ? std::string("null") : std::string(a_out[g])) + "|" +
                std::string(b_out[g]) + "|" + std::to_string(c_out[g]);
            REQUIRE(got == order[g]);
            const auto& [n, sum] = want.at(order[g]);
            REQUIRE(pn[g] == n);
            REQUIRE(ps[g] == sum);
        }
    }
}

TEST_CASE("chunked top-k puts every NaN above every number", "[runtime][chunked][topk][nan]") {
    // The streaming top-k heaps compare keys themselves; with IEEE `<` a NaN
    // neither beats nor loses to anything, so where it landed depended on
    // arrival order. Under the Float64 order every NaN sorts above +inf.
    runtime::ExternRegistry externs;
    externs.register_chunked_table("nan_scores", [&](const runtime::ExternArgs&) {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const double inf = std::numeric_limits<double>::infinity();
        std::vector<runtime::Chunk> chunks;
        for (auto values :
             {std::vector<double>{3.0, nan, -0.0}, std::vector<double>{inf, -nan, 1.0}}) {
            runtime::Chunk chunk;
            runtime::ColumnEntry entry;
            entry.name = "k";
            entry.column =
                std::make_shared<runtime::ColumnValue>(Column<double>{std::move(values)});
            chunk.columns.push_back(std::move(entry));
            chunks.push_back(std::move(chunk));
        }
        return std::expected<runtime::OperatorPtr, std::string>{
            std::make_unique<VectorSource>(std::move(chunks))};
    });
    const auto decl = std::string{"extern fn nan_scores() -> DataFrame from \"x.hpp\"; "};
    const auto keys = [](const runtime::Table& t) {
        const auto* col = std::get_if<Column<double>>(t.find("k"));
        REQUIRE(col != nullptr);
        return std::vector<double>(col->begin(), col->end());
    };
    const auto desc = keys(run_extern(decl + "nan_scores()[order { k desc }, head 3];", externs));
    REQUIRE(desc.size() == 3);
    CHECK(std::isnan(desc[0]));
    CHECK(std::isnan(desc[1]));
    CHECK(desc[2] == std::numeric_limits<double>::infinity());
    const auto asc = keys(run_extern(decl + "nan_scores()[order { k asc }, head 5];", externs));
    REQUIRE(asc.size() == 5);
    CHECK(asc[0] == 0.0);
    CHECK(asc[1] == 1.0);
    CHECK(asc[2] == 3.0);
    CHECK(asc[3] == std::numeric_limits<double>::infinity());
    CHECK(std::isnan(asc[4]));
}

namespace {

/// Two chunks of (g, k, v); `k` is null where `null_rows` says. The first
/// chunk can be null-free so a typed top-k heap is chosen before a null
/// arrives -- the case where nulls must not take a different heap.
auto register_null_scores(runtime::ExternRegistry& externs, bool first_chunk_has_nulls) {
    externs.register_chunked_table(
        "null_scores", [first_chunk_has_nulls](const runtime::ExternArgs&) {
            std::vector<runtime::Chunk> chunks;
            struct Part {
                std::vector<std::int64_t> g;
                std::vector<double> k;
                std::vector<std::int64_t> v;
                std::vector<bool> valid;
            };
            // Null slots hold 0.0, below every real key, so a heap that reads the
            // raw value ranks them first ascending.
            std::vector<Part> parts{
                {{1, 1, 2},
                 {first_chunk_has_nulls ? 0.0 : 5.0, 3.0, 4.0},
                 {1, 2, 3},
                 {!first_chunk_has_nulls, true, true}},
                {{1, 2, 2}, {0.0, 0.0, 1.0}, {4, 5, 6}, {false, false, true}},
            };
            for (auto& part : parts) {
                runtime::Chunk chunk;
                runtime::ColumnEntry g;
                g.name = "g";
                g.column = std::make_shared<runtime::ColumnValue>(Column<std::int64_t>{part.g});
                runtime::ColumnEntry k;
                k.name = "k";
                k.column = std::make_shared<runtime::ColumnValue>(Column<double>{part.k});
                if (std::ranges::any_of(part.valid, [](bool b) { return !b; })) {
                    runtime::ValidityBitmap valid(part.valid.size(), true);
                    for (std::size_t i = 0; i < part.valid.size(); ++i) {
                        if (!part.valid[i]) {
                            valid.set(i, false);
                        }
                    }
                    k.validity = ibex::runtime::Nullness::fresh(std::move(valid));
                }
                runtime::ColumnEntry v;
                v.name = "v";
                v.column = std::make_shared<runtime::ColumnValue>(Column<std::int64_t>{part.v});
                chunk.columns.push_back(std::move(g));
                chunk.columns.push_back(std::move(k));
                chunk.columns.push_back(std::move(v));
                chunks.push_back(std::move(chunk));
            }
            return std::expected<runtime::OperatorPtr, std::string>{
                std::make_unique<VectorSource>(std::move(chunks))};
        });
}

auto int_column(const runtime::Table& t, const std::string& name) -> std::vector<std::int64_t> {
    const auto* col = std::get_if<Column<std::int64_t>>(t.find(name));
    REQUIRE(col != nullptr);
    return {col->begin(), col->end()};
}

}  // namespace

TEST_CASE("chunked top-k sorts a null key last", "[runtime][chunked][topk][nulls]") {
    const auto decl = std::string{"extern fn null_scores() -> DataFrame from \"x.hpp\"; "};
    for (const bool first_has_nulls : {false, true}) {
        DYNAMIC_SECTION("first chunk has nulls: " << first_has_nulls) {
            runtime::ExternRegistry externs;
            register_null_scores(externs, first_has_nulls);
            // Keys by v: 1 -> 5.0 (null when first_has_nulls), 2 -> 3.0,
            // 3 -> 4.0, 4 -> null, 5 -> null, 6 -> 1.0.
            const auto asc = int_column(
                run_extern(decl + "null_scores()[order { k asc }, head 4];", externs), "v");
            // Either the three values then v1's null (first to arrive), or
            // all four values; never a null ranked as its slot's 0.0.
            CHECK(asc == std::vector<std::int64_t>{6, 2, 3, 1});
            const auto desc = int_column(
                run_extern(decl + "null_scores()[order { k desc }, head 3];", externs), "v");
            CHECK(desc == (first_has_nulls ? std::vector<std::int64_t>{3, 2, 6}
                                           : std::vector<std::int64_t>{1, 3, 2}));
            // Grouped, k <= 16: the POD heaps. g = 1: v 1, 2, 4; g = 2: v 3, 5, 6.
            const auto grouped = int_column(
                run_extern(decl + "null_scores()[order { k asc }, head 2, by g];", externs), "v");
            std::vector<std::int64_t> sorted_grouped = grouped;
            std::ranges::sort(sorted_grouped);
            // g = 1 keeps 3.0 and then 5.0 or v1's first-arriving null; g = 2
            // keeps 1.0 and 4.0 ahead of v5's null.
            CHECK(sorted_grouped == std::vector<std::int64_t>{1, 2, 3, 6});
        }
    }
}

namespace {

/// A chunked (k, v) source: one chunk per entry of `keys`, v = 1 per row.
void register_int_key_chunks(runtime::ExternRegistry& externs,
                             std::vector<std::vector<std::int64_t>> keys) {
    externs.register_chunked_table("int_key_chunks", [keys](const runtime::ExternArgs&) {
        std::vector<runtime::Chunk> chunks;
        for (const auto& part : keys) {
            runtime::Chunk chunk;
            runtime::ColumnEntry k;
            k.name = "k";
            k.column = std::make_shared<runtime::ColumnValue>(Column<std::int64_t>{part});
            runtime::ColumnEntry v;
            v.name = "v";
            v.column = std::make_shared<runtime::ColumnValue>(
                Column<std::int64_t>(std::vector<std::int64_t>(part.size(), 1)));
            chunk.columns.push_back(std::move(k));
            chunk.columns.push_back(std::move(v));
            chunks.push_back(std::move(chunk));
        }
        return std::expected<runtime::OperatorPtr, std::string>{
            std::make_unique<VectorSource>(std::move(chunks))};
    });
}

auto run_extern_serial(const std::string& source, const runtime::ExternRegistry& externs)
    -> runtime::Table {
    auto program = parser::parse(source);
    REQUIRE(program.has_value());
    auto ir = parser::lower(program.value());
    REQUIRE(ir.has_value());
    const runtime::TableRegistry registry;
    runtime::ExecutionContext exec;
    exec.parallel_threads = 1;
    auto result = runtime::interpret(*ir.value(), registry, nullptr, &externs, nullptr, exec);
    REQUIRE(result.has_value());
    return std::move(*result);
}

/// A chunked (a, b, id) source with id numbering the rows across chunks; a
/// nullopt `b` is a null cell.
using TwoKeyRow = std::pair<std::int64_t, std::optional<std::int64_t>>;

void register_two_key_chunks(runtime::ExternRegistry& externs,
                             std::vector<std::vector<TwoKeyRow>> parts) {
    externs.register_chunked_table("two_key_chunks", [parts](const runtime::ExternArgs&) {
        std::vector<runtime::Chunk> chunks;
        std::int64_t next_id = 0;
        for (const auto& part : parts) {
            std::vector<std::int64_t> a;
            std::vector<std::int64_t> b;
            std::vector<std::int64_t> id;
            std::vector<bool> valid;
            bool any_null = false;
            for (const auto& [x, y] : part) {
                a.push_back(x);
                b.push_back(y.value_or(0));
                valid.push_back(y.has_value());
                any_null = any_null || !y.has_value();
                id.push_back(next_id++);
            }
            runtime::Chunk chunk;
            for (auto [name, values] :
                 {std::pair{"a", a}, std::pair{"b", b}, std::pair{"id", id}}) {
                runtime::ColumnEntry entry;
                entry.name = name;
                entry.column =
                    std::make_shared<runtime::ColumnValue>(Column<std::int64_t>{std::move(values)});
                if (any_null && std::string_view{name} == "b") {
                    entry.validity = runtime::Nullness::fresh(valid);
                }
                chunk.columns.push_back(std::move(entry));
            }
            chunks.push_back(std::move(chunk));
        }
        return std::expected<runtime::OperatorPtr, std::string>{
            std::make_unique<VectorSource>(std::move(chunks))};
    });
}

/// A chunked (x, id, g) source: x is Float64 with NaN and null cells, id numbers
/// the rows across chunks. `nulls[i]` marks row i of the whole source null.
void register_float_chunks(runtime::ExternRegistry& externs, std::vector<double> values,
                           std::vector<bool> nulls, std::size_t chunk_rows) {
    externs.register_chunked_table("float_chunks", [values, nulls,
                                                    chunk_rows](const runtime::ExternArgs&) {
        std::vector<runtime::Chunk> chunks;
        for (std::size_t begin = 0; begin < values.size(); begin += chunk_rows) {
            const std::size_t end = std::min(values.size(), begin + chunk_rows);
            std::vector<double> x(values.begin() + static_cast<std::ptrdiff_t>(begin),
                                  values.begin() + static_cast<std::ptrdiff_t>(end));
            std::vector<bool> valid;
            std::vector<std::int64_t> id;
            std::vector<std::int64_t> group;
            bool any_null = false;
            for (std::size_t i = begin; i < end; ++i) {
                valid.push_back(!nulls[i]);
                any_null = any_null || nulls[i];
                id.push_back(static_cast<std::int64_t>(i));
                group.push_back(static_cast<std::int64_t>(i % 3));
            }
            runtime::Chunk chunk;
            runtime::ColumnEntry x_entry;
            x_entry.name = "x";
            x_entry.column = std::make_shared<runtime::ColumnValue>(Column<double>{std::move(x)});
            if (any_null) {
                x_entry.validity = runtime::Nullness::fresh(valid);
            }
            runtime::ColumnEntry id_entry;
            id_entry.name = "id";
            id_entry.column =
                std::make_shared<runtime::ColumnValue>(Column<std::int64_t>{std::move(id)});
            chunk.columns.push_back(std::move(x_entry));
            chunk.columns.push_back(std::move(id_entry));
            runtime::ColumnEntry group_entry;
            group_entry.name = "g";
            group_entry.column =
                std::make_shared<runtime::ColumnValue>(Column<std::int64_t>{std::move(group)});
            chunk.columns.push_back(std::move(group_entry));
            chunks.push_back(std::move(chunk));
        }
        return std::expected<runtime::OperatorPtr, std::string>{
            std::make_unique<VectorSource>(std::move(chunks))};
    });
}

}  // namespace

TEST_CASE("top-k ranked in place takes the stable sort's head and tail rows",
          "[runtime][chunked][topk][nulls][nan]") {
    // Rows are ranked in place against the heap's worst entry: two or more
    // order keys, or one nullable key. One 300k-row chunk is split across
    // workers; three 100k-row chunks are held and ranked as one batch, a
    // chunk per worker. Few distinct values, so ties and the row sequence
    // decide most winners, and nulls and NaNs sit in every key that can hold
    // them.
    constexpr std::size_t kRows = 300'000;
    std::size_t chunk_rows = kRows;
    const auto flag_null = [](std::size_t row) { return row % 3 == 0; };
    const auto flag_at = [](std::size_t row) { return (row * 7 / 2) % 2 == 1; };
    const auto x_null = [](std::size_t row) { return row % 13 == 0; };
    const auto x_at = [](std::size_t row) {
        return row % 11 == 0 ? std::numeric_limits<double>::quiet_NaN()
                             : static_cast<double>((row * 104'729) % 7) - 3.0;
    };
    const auto s_at = [](std::size_t row) { return "s" + std::to_string((row * 31) % 5); };

    runtime::ExternRegistry externs;
    externs.register_chunked_table("mixed_keys", [&](const runtime::ExternArgs&) {
        std::vector<runtime::Chunk> chunks;
        for (std::size_t part = 0; part < kRows / chunk_rows; ++part) {
            Column<bool> flag;
            Column<double> x;
            Column<std::string> s;
            Column<std::int64_t> id;
            runtime::ValidityBitmap flag_valid;
            runtime::ValidityBitmap x_valid;
            flag_valid.assign(chunk_rows, true);
            x_valid.assign(chunk_rows, true);
            for (std::size_t r = 0; r < chunk_rows; ++r) {
                const std::size_t row = (part * chunk_rows) + r;
                flag.push_back(flag_null(row) ? false : flag_at(row));
                flag_valid.set(r, !flag_null(row));
                x.push_back(x_null(row) ? 0.0 : x_at(row));
                x_valid.set(r, !x_null(row));
                s.push_back(s_at(row));
                id.push_back(static_cast<std::int64_t>(row));
            }
            runtime::Chunk chunk;
            const auto add = [&](std::string name, runtime::ColumnValue value,
                                 std::optional<runtime::ValidityBitmap> validity) {
                runtime::ColumnEntry entry;
                entry.name = std::move(name);
                entry.column = std::make_shared<runtime::ColumnValue>(std::move(value));
                entry.validity = ibex::runtime::Nullness::fresh(std::move(validity));
                chunk.columns.push_back(std::move(entry));
            };
            add("flag", std::move(flag), std::move(flag_valid));
            add("x", std::move(x), std::move(x_valid));
            add("s", std::move(s), std::nullopt);
            add("id", std::move(id), std::nullopt);
            chunks.push_back(std::move(chunk));
        }
        return std::expected<runtime::OperatorPtr, std::string>{
            std::make_unique<VectorSource>(std::move(chunks))};
    });

    enum class Key : std::uint8_t { Flag, X, S };
    struct OrderKey {
        Key key;
        bool desc;
    };
    struct Case {
        std::string clause;
        std::vector<OrderKey> keys;
        std::size_t k;
        bool tail;
    };
    // Three-way compare of one key, nulls last under asc and desc alike, NaN
    // above every number (SPEC 3.5, Null Keys).
    const auto compare = [&](const OrderKey& key, std::size_t a, std::size_t b) -> int {
        const auto nulls = [&](bool a_null, bool b_null) -> std::optional<int> {
            if (a_null != b_null) {
                return a_null ? 1 : -1;
            }
            if (a_null) {
                return 0;
            }
            return std::nullopt;
        };
        int cmp = 0;
        switch (key.key) {
            case Key::Flag:
                if (auto n = nulls(flag_null(a), flag_null(b))) {
                    return *n;
                }
                cmp = static_cast<int>(flag_at(a)) - static_cast<int>(flag_at(b));
                break;
            case Key::X: {
                if (auto n = nulls(x_null(a), x_null(b))) {
                    return *n;
                }
                const double xa = x_at(a);
                const double xb = x_at(b);
                cmp = std::isnan(xa) || std::isnan(xb)
                          ? static_cast<int>(std::isnan(xa)) - static_cast<int>(std::isnan(xb))
                          : (xa < xb ? -1 : (xb < xa ? 1 : 0));
                break;
            }
            case Key::S:
                cmp = s_at(a).compare(s_at(b));
                cmp = cmp < 0 ? -1 : (cmp > 0 ? 1 : 0);
                break;
        }
        return key.desc ? -cmp : cmp;
    };

    const auto by_flag = [](bool desc) { return OrderKey{.key = Key::Flag, .desc = desc}; };
    const auto by_x = [](bool desc) { return OrderKey{.key = Key::X, .desc = desc}; };
    const auto by_s = [](bool desc) { return OrderKey{.key = Key::S, .desc = desc}; };
    for (const std::size_t rows_per_chunk : {kRows, kRows / 3}) {
        chunk_rows = rows_per_chunk;
        for (const Case& test : {
                 // The Polars adapter's null-first key ahead of the real one.
                 Case{.clause = "order { flag desc, x desc }, head 50",
                      .keys = {by_flag(true), by_x(true)},
                      .k = 50,
                      .tail = false},
                 Case{.clause = "order { flag, x, s desc }, head 50",
                      .keys = {by_flag(false), by_x(false), by_s(true)},
                      .k = 50,
                      .tail = false},
                 Case{.clause = "order { s desc, x }, tail 40",
                      .keys = {by_s(true), by_x(false)},
                      .k = 40,
                      .tail = true},
                 Case{.clause = "order { x desc, flag }, head 1000",
                      .keys = {by_x(true), by_flag(false)},
                      .k = 1000,
                      .tail = false},
                 // One key: nullable, so not the typed single-key heaps.
                 Case{.clause = "order { x desc }, head 50",
                      .keys = {by_x(true)},
                      .k = 50,
                      .tail = false},
                 Case{.clause = "order { flag }, tail 30",
                      .keys = {by_flag(false)},
                      .k = 30,
                      .tail = true},
             }) {
            std::vector<std::size_t> order(kRows);
            for (std::size_t row = 0; row < kRows; ++row) {
                order[row] = row;
            }
            std::ranges::stable_sort(order, [&](std::size_t a, std::size_t b) {
                for (const auto& key : test.keys) {
                    if (const int cmp = compare(key, a, b); cmp != 0) {
                        return cmp < 0;
                    }
                }
                return false;
            });
            const auto take = static_cast<std::ptrdiff_t>(test.k);
            std::vector<std::int64_t> want;
            want.reserve(test.k);
            for (auto it = test.tail ? order.end() - take : order.begin(),
                      end = test.tail ? order.end() : order.begin() + take;
                 it != end; ++it) {
                want.push_back(static_cast<std::int64_t>(*it));
            }
            const std::string query = "mixed_keys()[" + test.clause + "];";
            const auto decl = std::string{"extern fn mixed_keys() -> DataFrame from \"x.hpp\"; "};
            INFO(query << " in chunks of " << chunk_rows);
            CHECK(int_column(run_extern(decl + query, externs), "id") == want);
            CHECK(int_column(run_extern_serial(decl + query, externs), "id") == want);
        }
    }
}

TEST_CASE("chunked int aggregate keeps sorted keys unindexed across chunk boundaries",
          "[runtime][chunked][aggregate]") {
    // A sorted key (TPC-H l_orderkey) whose groups straddle chunk boundaries:
    // the next chunk starts with the previous chunk's last key. That is still
    // ascending, so the serial loop must not build its hash index for it --
    // it did, and hashed every later row (q18 at one core: 1.85 s vs 0.44 s).
    const auto query = std::string{
        "extern fn int_key_chunks() -> DataFrame from \"x.hpp\"; "
        "int_key_chunks()[select { n = sum(v) }, by k];"};
    {
        runtime::ExternRegistry externs;
        register_int_key_chunks(externs, {{1, 2, 2}, {2, 3, 3}, {3, 4}});
        const auto before = runtime::deferred_int_index_builds().load();
        const auto out = run_extern_serial(query, externs);
        CHECK(runtime::deferred_int_index_builds().load() == before);
        CHECK(int_column(out, "k") == std::vector<std::int64_t>{1, 2, 3, 4});
        CHECK(int_column(out, "n") == std::vector<std::int64_t>{1, 3, 3, 1});
    }
    {
        // A key that goes back really is out of order: the index is built,
        // and the old group is found, not duplicated.
        runtime::ExternRegistry externs;
        register_int_key_chunks(externs, {{1, 2, 2}, {2, 3}, {1, 4}});
        const auto before = runtime::deferred_int_index_builds().load();
        const auto out = run_extern_serial(query, externs);
        CHECK(runtime::deferred_int_index_builds().load() > before);
        CHECK(int_column(out, "k") == std::vector<std::int64_t>{1, 2, 3, 4});
        CHECK(int_column(out, "n") == std::vector<std::int64_t>{2, 3, 1, 1});
    }
}

TEST_CASE("a small last chunk of sorted keys does not start the radix discovery late",
          "[runtime][chunked][aggregate]") {
    // Streamed lineitem: 61 sorted l_orderkey chunks numbered by comparison,
    // then a 20k-row last chunk, too small for the sorted numbering. It fell
    // to the radix path, which first seeded all 15M groups so far into its
    // partitions on one thread (1.4 s); the serial loop continues it by
    // comparison. Two sorted 300k-row chunks (the second starting on the
    // first's last key) and a 1000-row tail, Int64 and Int64 pair keys, two
    // aggregates so the hot sum path stays out. Same groups, counts and sums
    // as a hand reference, at 1 and 8 threads, and no late seeding.
    constexpr std::int64_t kChunkRows = 300'000;
    std::vector<std::vector<std::int64_t>> parts;
    std::int64_t row = 0;
    for (const std::int64_t rows : {kChunkRows, kChunkRows, std::int64_t{1000}}) {
        auto& part = parts.emplace_back();
        for (std::int64_t i = 0; i < rows; ++i, ++row) {
            part.push_back((row / 3) * 4);  // runs of 3, spaced 4 apart
        }
    }
    const std::int64_t total_rows = row;
    const auto groups = static_cast<std::size_t>((total_rows + 2) / 3);
    const auto run = [](const std::string& source, const runtime::ExternRegistry& externs,
                        std::size_t threads) {
        auto program = parser::parse(source);
        REQUIRE(program.has_value());
        auto ir = parser::lower(program.value());
        REQUIRE(ir.has_value());
        const runtime::TableRegistry registry;
        runtime::ExecutionContext exec;
        exec.parallel_threads = threads;
        auto result = runtime::interpret(*ir.value(), registry, nullptr, &externs, nullptr, exec);
        REQUIRE(result.has_value());
        return std::move(*result);
    };
    const auto check = [&](const runtime::Table& out, bool pair) {
        REQUIRE(out.rows() == groups);
        const auto k = int_column(out, "k");
        const auto n = int_column(out, "n");
        const auto c = int_column(out, "c");
        const auto k2 = pair ? int_column(out, "k2") : std::vector<std::int64_t>{};
        for (std::size_t g = 0; g < groups; ++g) {
            const std::int64_t rows_in =
                std::min<std::int64_t>(3, total_rows - (static_cast<std::int64_t>(g) * 3));
            REQUIRE(k[g] == static_cast<std::int64_t>(g) * 4);
            REQUIRE(n[g] == rows_in);
            REQUIRE(c[g] == rows_in);
            if (pair) {
                REQUIRE(k2[g] == 7);
            }
        }
    };
    SECTION("Int64 key") {
        runtime::ExternRegistry externs;
        register_int_key_chunks(externs, parts);
        const auto query = std::string{
            "extern fn int_key_chunks() -> DataFrame from \"x.hpp\"; "
            "int_key_chunks()[select { n = sum(v), c = count() }, by k];"};
        for (const std::size_t threads : {std::size_t{1}, std::size_t{8}}) {
            const auto before = runtime::late_partitioned_seeds().load();
            check(run(query, externs, threads), false);
            CHECK(runtime::late_partitioned_seeds().load() == before);
        }
    }
    SECTION("Int64 pair key") {
        runtime::ExternRegistry externs;
        register_int_key_chunks(externs, parts);
        const auto query = std::string{
            "extern fn int_key_chunks() -> DataFrame from \"x.hpp\"; "
            "int_key_chunks()[update { k2 = v * 7 }][select { n = sum(v), c = count() }, "
            "by { k, k2 }];"};
        for (const std::size_t threads : {std::size_t{1}, std::size_t{8}}) {
            const auto before = runtime::late_partitioned_seeds().load();
            check(run(query, externs, threads), true);
            CHECK(runtime::late_partitioned_seeds().load() == before);
        }
    }
}

TEST_CASE("categorical dictionary growth adopts dense groups into partitions",
          "[runtime][chunked][aggregate][categorical-growth]") {
    using Cat = Column<Categorical>;
    for (const std::size_t keys :
         (std::getenv("IBEX_GROWTH_BENCH") != nullptr ? std::vector<std::size_t>{2, 3}
                                                      : std::vector<std::size_t>{2, 3, 5, 8})) {
        INFO("keys=" << keys);
        std::vector<runtime::Chunk> chunks;
        std::map<std::pair<std::int32_t, std::int32_t>, std::size_t> ids;
        std::vector<std::pair<std::int32_t, std::int32_t>> order;
        std::vector<std::int64_t> counts;
        for (const std::size_t phase : {0U, 1U, 2U}) {
            const std::size_t rows = phase == 1 ? 300000 : 7;
            runtime::Chunk chunk;
            for (std::size_t k = 0; k < keys; ++k) {
                Cat dictionary;
                const std::size_t labels = phase == 0 || k == 2 ? 2 : 2048;
                for (std::size_t i = 0; i < labels; ++i) {
                    dictionary.push_back("label" + std::to_string(i));
                }
                Cat::codes_storage codes;
                for (std::size_t row = 0; row < rows; ++row) {
                    const auto a = static_cast<std::int32_t>(phase == 1 ? row % 2048 : row % 2);
                    const auto b = static_cast<std::int32_t>(phase == 1 ? row / 2048 : row % 2);
                    codes.push_back(k == 0 ? a : k == 1 ? b : a % 2);
                    if (k == 0) {
                        const auto key = std::make_pair(a, b);
                        const auto [it, inserted] = ids.emplace(key, order.size());
                        if (inserted) {
                            order.push_back(key);
                            counts.push_back(0);
                        }
                        ++counts[it->second];
                    }
                }
                runtime::Table t;
                t.add_column(
                    "k" + std::to_string(k),
                    Cat(dictionary.dictionary_ptr(), dictionary.index_ptr(), std::move(codes)));
                chunk.columns.push_back(std::move(t.columns.front()));
            }
            chunks.push_back(std::move(chunk));
        }
        struct GrowingCodes final : runtime::Operator {
            std::vector<runtime::Chunk> chunks;
            std::vector<Cat> dictionaries;
            std::size_t pos = 0;
            GrowingCodes(std::vector<runtime::Chunk> input, std::size_t arity)
                : chunks(std::move(input)), dictionaries(arity) {
                for (auto& dictionary : dictionaries) {
                    dictionary.push_back("label0");
                    dictionary.push_back("label1");
                }
            }
            auto next() -> std::expected<std::optional<runtime::Chunk>, std::string> override {
                if (pos == chunks.size())
                    return std::optional<runtime::Chunk>{};
                if (pos == 1) {
                    for (std::size_t k = 0; k < 2; ++k) {
                        for (std::size_t i = 2; i < 2048; ++i)
                            dictionaries[k].push_back("label" + std::to_string(i));
                    }
                }
                auto chunk = std::move(chunks[pos++]);
                for (std::size_t k = 0; k < dictionaries.size(); ++k) {
                    const auto& original = std::get<Cat>(*chunk.columns[k].column);
                    Cat::codes_storage codes(original.codes_data(),
                                             original.codes_data() + original.size());
                    auto& dictionary = dictionaries[k];
                    chunk.columns[k].column = std::make_shared<runtime::ColumnValue>(
                        Cat(dictionary.dictionary_ptr(), dictionary.index_ptr(), std::move(codes)));
                }
                return std::optional<runtime::Chunk>{std::move(chunk)};
            }
        };
        runtime::ExternRegistry externs;
        externs.register_chunked_table("growing_codes", [&](const runtime::ExternArgs&) {
            return std::expected<runtime::OperatorPtr, std::string>{
                std::make_unique<GrowingCodes>(chunks, keys)};
        });
        std::string query =
            "extern fn growing_codes() -> DataFrame from \"x.hpp\"; "
            "growing_codes()[select { n = count() }, by { k0";
        for (std::size_t k = 1; k < keys; ++k)
            query += ", k" + std::to_string(k);
        query += " }];";
        auto parsed = parser::parse(query);
        REQUIRE(parsed.has_value());
        auto ir = parser::lower(*parsed);
        REQUIRE(ir.has_value());
        for (const std::size_t cores : {1U, 8U}) {
            runtime::ExecutionContext exec;
            exec.parallel_threads = cores;
            runtime::ParallelPipelineStats stats;
            exec.parallel_stats = &stats;
            const runtime::TableRegistry registry;
            const auto start = std::chrono::steady_clock::now();
            auto out = runtime::interpret(**ir, registry, nullptr, &externs, nullptr, exec);
            const auto elapsed =
                std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start)
                    .count();
            const bool measuring = std::getenv("IBEX_GROWTH_BENCH") != nullptr;
            if (measuring)
                std::fprintf(stderr, "growth keys=%zu cores=%zu ms=%.6f\n", keys, cores, elapsed);
            REQUIRE(out.has_value());
            CHECK(out->rows() == order.size());
            const auto& a = std::get<Cat>(*out->find("k0"));
            const auto& b = std::get<Cat>(*out->find("k1"));
            const auto& n = std::get<Column<std::int64_t>>(*out->find("n"));
            for (std::size_t g = 0; g < order.size(); ++g) {
                CHECK(a[g] == "label" + std::to_string(order[g].first));
                CHECK(b[g] == "label" + std::to_string(order[g].second));
                CHECK(n[g] == counts[g]);
                for (std::size_t k = 2; k < keys; ++k) {
                    const auto& extra = std::get<Cat>(*out->find("k" + std::to_string(k)));
                    CHECK(extra[g] == "label" + std::to_string(order[g].first % 2));
                }
            }
            if (cores == 8 && !measuring)
                CHECK(stats.parallel_aggregate_partitions.load() > 0);
        }
    }
}

TEST_CASE("sparse nullable categorical pairs retain compact code keys across chunks",
          "[runtime][chunked][aggregate][nullable-codes]") {
    using Cat = Column<Categorical>;
    for (const std::size_t scenario : {0U, 1U, 2U}) {
        INFO("scenario=" << scenario);
        std::vector<runtime::Chunk> chunks;
        using Pair = std::pair<std::int32_t, std::int32_t>;
        std::map<Pair, std::size_t> ids;
        std::vector<Pair> order;
        std::vector<std::int64_t> counts, sums;
        for (const std::size_t phase : {0U, 1U, 2U}) {
            const std::size_t rows = phase == 1 || (phase == 0 && scenario != 1) ? 300000 : 7;
            const bool nullable = phase == 1 || (phase == 0 && scenario == 0);
            Cat dictionary;
            const std::size_t labels = phase == 0 && scenario == 1 ? 2 : 2048;
            for (std::size_t i = 0; i < labels; ++i)
                dictionary.push_back("label" + std::to_string(i));
            Cat::codes_storage ca, cb;
            runtime::ValidityBitmap va, vb;
            Column<std::int64_t> values;
            for (std::size_t row = 0; row < rows; ++row) {
                const auto a = static_cast<std::int32_t>(rows > 7 ? row % 2048 : row % 2);
                const auto b = static_cast<std::int32_t>(rows > 7 ? row / 2048 : row % 2);
                const bool a_valid = !nullable || row % 17 != 0;
                const bool b_valid = !nullable || row % 19 != 0;
                // Null payloads are deliberately not valid dictionary codes.
                const bool measuring = std::getenv("IBEX_NULLABLE_BENCH") != nullptr;
                ca.push_back(a_valid ? a : measuring ? 0 : 123456789);
                cb.push_back(b_valid ? b : measuring ? 0 : 987654321);
                va.push_back(a_valid);
                vb.push_back(b_valid);
                const std::int64_t value = static_cast<std::int64_t>(row % 23) - 11;
                values.push_back(value);
                const Pair key{a_valid ? a : -1, b_valid ? b : -1};
                const auto [it, inserted] = ids.emplace(key, order.size());
                if (inserted) {
                    order.push_back(key);
                    counts.push_back(0);
                    sums.push_back(0);
                }
                ++counts[it->second];
                sums[it->second] += value;
            }
            runtime::Table table;
            table.add_column(
                "a", Cat(dictionary.dictionary_ptr(), dictionary.index_ptr(), std::move(ca)));
            table.add_column(
                "b", Cat(dictionary.dictionary_ptr(), dictionary.index_ptr(), std::move(cb)));
            table.add_column("v", std::move(values));
            if (nullable) {
                table.columns[0].validity = ibex::runtime::Nullness::fresh(std::move(va));
                table.columns[1].validity = ibex::runtime::Nullness::fresh(std::move(vb));
            }
            runtime::Chunk chunk;
            chunk.columns = std::move(table.columns);
            chunks.push_back(std::move(chunk));
        }
        struct Source final : runtime::Operator {
            std::vector<runtime::Chunk> chunks;
            std::array<Cat, 2> dictionaries;
            std::size_t pos = 0;
            bool grows;
            Source(std::vector<runtime::Chunk> input, bool grow)
                : chunks(std::move(input)), grows(grow) {
                for (auto& dictionary : dictionaries)
                    for (std::size_t i = 0; i < (grows ? 2U : 2048U); ++i)
                        dictionary.push_back("label" + std::to_string(i));
            }
            auto next() -> std::expected<std::optional<runtime::Chunk>, std::string> override {
                if (pos == chunks.size())
                    return std::optional<runtime::Chunk>{};
                if (pos == 1 && grows)
                    for (auto& dictionary : dictionaries)
                        for (std::size_t i = 2; i < 2048; ++i)
                            dictionary.push_back("label" + std::to_string(i));
                auto chunk = std::move(chunks[pos++]);
                for (std::size_t k = 0; k < 2; ++k) {
                    const auto& original = std::get<Cat>(*chunk.columns[k].column);
                    Cat::codes_storage codes(original.codes_data(),
                                             original.codes_data() + original.size());
                    chunk.columns[k].column = std::make_shared<runtime::ColumnValue>(
                        Cat(dictionaries[k].dictionary_ptr(), dictionaries[k].index_ptr(),
                            std::move(codes)));
                }
                return std::optional<runtime::Chunk>{std::move(chunk)};
            }
        };
        runtime::ExternRegistry externs;
        externs.register_chunked_table("nullable_codes", [&](const runtime::ExternArgs&) {
            return std::expected<runtime::OperatorPtr, std::string>{
                std::make_unique<Source>(chunks, scenario == 1)};
        });
        auto parsed = parser::parse(
            "extern fn nullable_codes() -> DataFrame from \"x.hpp\"; "
            "nullable_codes()[select { n = count(), s = sum(v) }, by { a, b }];");
        REQUIRE(parsed.has_value());
        auto ir = parser::lower(*parsed);
        REQUIRE(ir.has_value());
        for (const std::size_t cores : {1U, 8U}) {
            runtime::ExecutionContext exec;
            exec.parallel_threads = cores;
            exec.aggregate_phase_policy = unbatched_aggregates();
            const runtime::TableRegistry registry;
            const auto before = runtime::nullable_cat_key_chunks().load();
            const auto start = std::chrono::steady_clock::now();
            auto out = runtime::interpret(**ir, registry, nullptr, &externs, nullptr, exec);
            const double elapsed =
                std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start)
                    .count();
            const bool measuring = std::getenv("IBEX_NULLABLE_BENCH") != nullptr;
            if (measuring)
                std::fprintf(stderr, "nullable scenario=%zu cores=%zu ms=%.6f\n", scenario, cores,
                             elapsed);
            REQUIRE(out.has_value());
            REQUIRE(out->rows() == order.size());
            for (std::size_t k = 0; k < 2; ++k) {
                const auto* entry = out->find_entry(k == 0 ? "a" : "b");
                REQUIRE(entry != nullptr);
                const auto& col = std::get<Cat>(*entry->column);
                for (std::size_t g = 0; g < order.size(); ++g) {
                    const auto code = k == 0 ? order[g].first : order[g].second;
                    REQUIRE(runtime::is_null(*entry, g) == (code < 0));
                    if (code >= 0)
                        CHECK(col[g] == "label" + std::to_string(code));
                }
            }
            const auto& n = std::get<Column<std::int64_t>>(*out->find("n"));
            const auto& sum = std::get<Column<std::int64_t>>(*out->find("s"));
            for (std::size_t g = 0; g < order.size(); ++g) {
                CHECK(n[g] == counts[g]);
                CHECK(sum[g] == sums[g]);
            }
            if (!measuring)
                CHECK(runtime::nullable_cat_key_chunks().load() - before ==
                      (scenario == 0 ? 3 : 2));
        }
    }
}

TEST_CASE("wide and nullable categorical discovery keeps codes when its layout changes",
          "[runtime][chunked][aggregate][categorical-transitions]") {
    using Cat = Column<Categorical>;
    using Code = Cat::code_type;
    const bool measuring = std::getenv("IBEX_CAT_TRANSITION_BENCH") != nullptr;
    struct Scenario {
        std::size_t arity;
        bool starts_packed;
        bool later_nulls;
        bool mixed = false;
    };
    for (const auto scenario :
         {Scenario{3, false, true}, Scenario{9, false, false}, Scenario{9, false, true},
          Scenario{3, true, true}, Scenario{9, true, true}, Scenario{3, true, true, true}}) {
        const auto [arity, starts_packed, later_nulls, mixed] = scenario;
        INFO("keys=" << arity << " packed=" << starts_packed << " nulls=" << later_nulls
                     << " mixed=" << mixed);
        const std::size_t long_chunk = measuring ? 250000 : 40000;
        // Both packed cases exceed the dense limit and fit the same initial
        // word size. The later validity bitmap forces a different layout.
        const std::size_t first_labels = !starts_packed ? 2 : arity == 9 ? 64 : 512;
        constexpr std::size_t later_labels = 1024;

        using Key = std::vector<Code>;
        std::map<Key, std::size_t> ids;
        std::vector<Key> order;
        std::vector<std::int64_t> counts;
        struct Source final : runtime::Operator {
            std::vector<runtime::Chunk> chunks;
            std::vector<Cat> dictionaries;
            std::size_t pos = 0;
            std::size_t first_labels;
            std::size_t later_labels;

            Source(const std::vector<runtime::Chunk>& input, std::size_t keys, std::size_t first,
                   std::size_t later)
                : chunks(input), dictionaries(keys), first_labels(first), later_labels(later) {}

            auto next() -> std::expected<std::optional<runtime::Chunk>, std::string> override {
                if (pos == chunks.size()) {
                    return std::optional<runtime::Chunk>{};
                }
                auto chunk = std::move(chunks[pos]);
                for (std::size_t c = 0; c < dictionaries.size(); ++c) {
                    const auto* col = std::get_if<Cat>(chunk.columns[c].column.get());
                    if (col == nullptr) {
                        continue;
                    }
                    auto& dict = dictionaries[c];
                    const std::size_t labels = pos == 0 ? first_labels : later_labels;
                    for (std::size_t i = dict.dictionary_size(); i < labels; ++i) {
                        dict.push_back("v" + std::to_string(i));
                    }
                    Cat::codes_storage codes(col->codes_data(), col->codes_data() + col->size());
                    chunk.columns[c].column = std::make_shared<runtime::ColumnValue>(
                        Cat(dict.dictionary_ptr(), dict.index_ptr(), std::move(codes)));
                }
                ++pos;
                return std::optional<runtime::Chunk>{std::move(chunk)};
            }
        };

        std::vector<runtime::Chunk> chunks;
        for (const std::size_t phase : {0U, 1U, 2U}) {
            const std::size_t rows = phase == 1 || (phase == 0 && starts_packed) ? long_chunk : 11;
            const std::size_t width = phase == 1 ? later_labels : first_labels;
            std::vector<Cat::codes_storage> codes(arity);
            std::vector<runtime::ValidityBitmap> validity(arity);
            for (std::size_t row = 0; row < rows; ++row) {
                const Code a = static_cast<Code>(row % width);
                const Code b = static_cast<Code>((row / width) % width);
                Key key(arity);
                for (std::size_t c = 0; c < arity; ++c) {
                    const bool has_bitmap = (phase == 0 && starts_packed && c == arity - 2) ||
                                            (phase == 1 && later_nulls && c == arity - 1);
                    const bool valid = !has_bitmap || row % 17 != 0;
                    // Keep null and code zero distinct, including in the last
                    // field of a key wider than the fixed-width representation.
                    const auto code = c == 0 ? a : c == arity - 1 ? b : a % 2;
                    key[c] = valid ? code : -1;
                    codes[c].push_back(valid ? code : measuring ? 0 : 123456789);
                    if (has_bitmap) {
                        validity[c].push_back(valid);
                    }
                }
                const auto [it, fresh] = ids.emplace(key, order.size());
                if (fresh) {
                    order.push_back(std::move(key));
                    counts.push_back(0);
                }
                ++counts[it->second];
            }
            runtime::Table table;
            Cat placeholder;
            for (std::size_t c = 0; c < arity; ++c) {
                const std::string name = "k" + std::to_string(c);
                if (mixed && c == arity - 1) {
                    Column<std::int64_t> ints;
                    for (const auto code : codes[c]) {
                        ints.push_back(code);
                    }
                    table.add_column(name, std::move(ints));
                } else {
                    table.add_column(name, Cat(placeholder.dictionary_ptr(),
                                               placeholder.index_ptr(), std::move(codes[c])));
                }
                if (!validity[c].empty()) {
                    table.columns[c].validity =
                        ibex::runtime::Nullness::fresh(std::move(validity[c]));
                }
            }
            runtime::Chunk chunk;
            chunk.columns = std::move(table.columns);
            chunks.push_back(std::move(chunk));
        }

        runtime::ExternRegistry externs;
        externs.register_chunked_table("cat_transitions", [&](const runtime::ExternArgs&) {
            return std::expected<runtime::OperatorPtr, std::string>{
                std::make_unique<Source>(chunks, arity, first_labels, later_labels)};
        });
        std::string query =
            "extern fn cat_transitions() -> DataFrame from \"x.hpp\"; "
            "cat_transitions()[select { n = count() }, by { k0";
        for (std::size_t c = 1; c < arity; ++c) {
            query += ", k" + std::to_string(c);
        }
        auto parsed = parser::parse(query + " }];");
        REQUIRE(parsed.has_value());
        auto ir = parser::lower(*parsed);
        REQUIRE(ir.has_value());
        for (const std::size_t cores : {1U, 8U}) {
            runtime::ExecutionContext exec;
            exec.parallel_threads = cores;
            exec.aggregate_phase_policy = unbatched_aggregates();
            const runtime::TableRegistry registry;
            const auto seeds_before = runtime::late_partitioned_seeds().load();
            const auto nullable_before = runtime::nullable_cat_key_chunks().load();
            const auto start = std::chrono::steady_clock::now();
            auto out = runtime::interpret(**ir, registry, nullptr, &externs, nullptr, exec);
            const double ms =
                std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start)
                    .count();
            if (measuring) {
                std::fprintf(stderr,
                             "transition keys=%zu packed=%d nulls=%d mixed=%d cores=%zu ms=%.6f\n",
                             arity, starts_packed, later_nulls, mixed, cores, ms);
            }
            REQUIRE(out.has_value());
            REQUIRE(out->rows() == order.size());
            const auto& n = std::get<Column<std::int64_t>>(*out->find("n"));
            bool same = true;
            for (std::size_t c = 0; c < arity; ++c) {
                const auto* entry = out->find_entry("k" + std::to_string(c));
                REQUIRE(entry != nullptr);
                const auto* cat = std::get_if<Cat>(entry->column.get());
                for (std::size_t g = 0; g < order.size(); ++g) {
                    const Code code = order[g][c];
                    same = same && runtime::is_null(*entry, g) == (code < 0);
                    if (code >= 0) {
                        same = same &&
                               (cat != nullptr
                                    ? (*cat)[g] == "v" + std::to_string(code)
                                    : std::get<Column<std::int64_t>>(*entry->column)[g] == code);
                    }
                }
            }
            CHECK(same);
            CHECK(std::equal(counts.begin(), counts.end(), n.begin(), n.end()));
            if (!measuring && cores == 8 && !mixed) {
                if (starts_packed && arity == 3) {
                    CHECK(runtime::late_partitioned_seeds().load() == seeds_before);
                } else {
                    CHECK(runtime::late_partitioned_seeds().load() > seeds_before);
                }
            }
            if (!measuring && later_nulls && !mixed) {
                CHECK(runtime::nullable_cat_key_chunks().load() - nullable_before == 2);
            }
        }
    }
}

TEST_CASE("generic grouping never reads a categorical null payload",
          "[runtime][chunked][aggregate][nullable-codes-generic]") {
    using Cat = Column<Categorical>;
    Cat dictionary;
    dictionary.push_back("value");
    Cat::codes_storage codes;
    runtime::ValidityBitmap valid;
    Column<double> f;
    Column<std::int64_t> b;
    for (std::size_t row = 0; row < 8; ++row) {
        codes.push_back(row % 2 == 0 ? 123456789 : 0);
        valid.push_back(row % 2 != 0);
        f.push_back(row < 4 ? 0.25 : 0.5);
        b.push_back(1);
    }
    runtime::Table table;
    table.add_column("a",
                     Cat(dictionary.dictionary_ptr(), dictionary.index_ptr(), std::move(codes)));
    table.columns.back().validity = ibex::runtime::Nullness::fresh(std::move(valid));
    table.add_column("b", std::move(b));
    table.add_column("f", std::move(f));
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(table));
    const auto out = run("t[select { n = count() }, by { a, b, f }];", registry);
    REQUIRE(out.rows() == 4);
    const auto* a = out.find_entry("a");
    REQUIRE(a != nullptr);
    const auto& n = std::get<Column<std::int64_t>>(*out.find("n"));
    for (std::size_t row = 0; row < 4; ++row) {
        CHECK(runtime::is_null(*a, row) == (row % 2 == 0));
        CHECK(n[row] == 2);
    }
}

TEST_CASE("chunked multi-key order of integer keys matches a stable sort",
          "[runtime][chunked][order]") {
    using Rows = std::vector<std::vector<TwoKeyRow>>;
    const auto check = [&](const char* order, Rows parts) {
        const auto query =
            std::string{
                "extern fn two_key_chunks() -> DataFrame from \"x.hpp\"; "
                "two_key_chunks()[order { "} +
            order + " }];";
        INFO(query);
        const bool b_desc = std::string_view{order}.find("b desc") != std::string_view::npos;
        std::vector<std::tuple<std::int64_t, std::optional<std::int64_t>, std::int64_t>> rows;
        std::int64_t id = 0;
        for (const auto& part : parts) {
            for (const auto& [a, b] : part) {
                rows.emplace_back(a, b, id++);
            }
        }
        // Nulls rank after every value, whichever the direction.
        std::ranges::stable_sort(rows, [&](const auto& l, const auto& r) {
            if (std::get<0>(l) != std::get<0>(r)) {
                return std::get<0>(l) < std::get<0>(r);
            }
            const auto& lb = std::get<1>(l);
            const auto& rb = std::get<1>(r);
            if (lb.has_value() != rb.has_value()) {
                return rb.has_value() ? false : true;
            }
            if (!lb.has_value()) {
                return false;
            }
            return b_desc ? *lb > *rb : *lb < *rb;
        });
        std::vector<std::int64_t> want;
        for (const auto& row : rows) {
            want.push_back(std::get<2>(row));
        }
        runtime::ExternRegistry externs;
        register_two_key_chunks(externs, std::move(parts));
        CHECK(int_column(run_extern_serial(query, externs), "id") == want);
    };
    // Sorted within and across chunks, with ties on the first key.
    check("a, b", {{{1, 1}, {1, 2}, {2, 1}}, {{2, 1}, {2, 5}, {3, 0}}});
    // The second key goes back inside a chunk, under a tied first key.
    check("a, b", {{{1, 2}, {1, 1}, {2, 1}}, {{2, 5}, {3, 0}}});
    // The first chunk ends after the next chunk begins.
    check("a, b", {{{1, 1}, {2, 9}}, {{2, 3}, {3, 0}}});
    // Nulls last within a tie: already in order, so nothing may move.
    check("a, b", {{{1, 1}, {1, std::nullopt}, {2, 4}}, {{2, 5}, {2, std::nullopt}}});
    // A null before a value is out of order, though its stored zero is smaller.
    check("a, b", {{{1, std::nullopt}, {1, 1}, {2, 4}}, {{2, 5}}});
    // A null ends one chunk and a value follows it under the same first key.
    check("a, b", {{{1, 1}, {2, std::nullopt}}, {{2, 3}, {3, 0}}});
    // A null ends one chunk and the next begins with another null.
    check("a, b", {{{1, 1}, {2, std::nullopt}}, {{2, std::nullopt}, {3, 0}}});
    // Descending keeps nulls last, so the sorted rows still need no moves.
    check("a, b desc", {{{1, 9}, {1, 2}, {1, std::nullopt}}, {{2, 5}, {2, std::nullopt}}});
    check("a, b desc", {{{1, std::nullopt}, {1, 2}}, {{2, 5}}});
}

TEST_CASE("chunked is_nan filters read the Float64 column directly",
          "[runtime][chunked][filter][nulls][nan]") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    // Rows: value, null?   A null cell holds 0 and a NaN row is not null.
    const std::vector<double> values{1.0, nan, 0.0, nan, 2.0, 0.0, 3.0, nan, 0.0, 4.0};
    const std::vector<bool> nulls{false, false, true,  false, false,
                                  true,  false, false, false, false};
    const auto ids = [&](const char* predicate, std::size_t chunk_rows) {
        runtime::ExternRegistry externs;
        register_float_chunks(externs, values, nulls, chunk_rows);
        const auto query =
            std::string{
                "extern fn float_chunks() -> DataFrame from \"x.hpp\"; "
                "float_chunks()[filter "} +
            predicate + "];";
        return int_column(run_extern_serial(query, externs), "id");
    };
    for (const std::size_t chunk_rows : {std::size_t{10}, std::size_t{3}, std::size_t{1}}) {
        INFO("chunk rows " << chunk_rows);
        // is_nan of a null is null, which a filter drops.
        CHECK(ids("is_nan(x)", chunk_rows) == std::vector<std::int64_t>{1, 3, 7});
        // Its negation is null there too, so the null rows (2 and 5) stay out.
        CHECK(ids("!is_nan(x)", chunk_rows) == std::vector<std::int64_t>{0, 4, 6, 8, 9});
        // R's !is.na(): neither null nor NaN.
        CHECK(ids("!is_null(x) && !is_nan(x)", chunk_rows) ==
              std::vector<std::int64_t>{0, 4, 6, 8, 9});
        // false AND null is false and true OR null is true.
        CHECK(ids("is_null(x) || is_nan(x)", chunk_rows) ==
              std::vector<std::int64_t>{1, 2, 3, 5, 7});
    }
}

TEST_CASE("chunked top-k skips missing sort keys while keeping stable ties",
          "[runtime][chunked][topk][nulls][nan]") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double inf = std::numeric_limits<double>::infinity();
    const std::vector<double> values{3.0, nan, 0.0, 3.0, 2.0, 0.0, 4.0, -inf, nan, inf};
    const std::vector<bool> nulls{false, false, true,  false, false,
                                  true,  false, false, false, false};
    for (const std::size_t chunk_rows : {std::size_t{10}, std::size_t{3}, std::size_t{1}}) {
        INFO("chunk rows " << chunk_rows);
        runtime::ExternRegistry externs;
        register_float_chunks(externs, values, nulls, chunk_rows);
        const std::string input =
            "extern fn float_chunks() -> DataFrame from \"x.hpp\"; "
            "float_chunks()[filter !is_null(x) && !is_nan(x)]";
        const auto ids = [&](const char* rank) {
            return int_column(run_extern_serial(input + rank, externs), "id");
        };
        CHECK(ids("[order x desc][head 4];") == std::vector<std::int64_t>{9, 6, 0, 3});
        CHECK(ids("[order x desc][tail 3];") == std::vector<std::int64_t>{3, 4, 7});
        CHECK(ids("[order x][head 2, by g];") == std::vector<std::int64_t>{7, 4, 0, 3});
        CHECK(ids("[order x][tail 1, by g];") == std::vector<std::int64_t>{4, 9});
        CHECK(ids("[order x][head 0];").empty());
        const auto null_only = run_extern_serial(
            "extern fn float_chunks() -> DataFrame from \"x.hpp\"; "
            "float_chunks()[filter !is_null(x)][order x desc][head 2];",
            externs);
        CHECK(int_column(null_only, "id") == std::vector<std::int64_t>{1, 8});
    }
}

TEST_CASE("chunked joins distinguish short string keys by contents and length",
          "[runtime][chunked][join]") {
    const std::string with_zero("a\0", 2);
    runtime::Table left;
    runtime::ValidityBitmap validity(7, true);
    validity.set(5, false);
    left.add_column("key",
                    Column<std::string>{std::vector<std::string>{"a", with_zero, "", "1234567",
                                                                 "12345678", "a", "missing"}},
                    std::move(validity));
    left.add_column("l", Column<std::int64_t>{0, 1, 2, 3, 4, 5, 6});

    runtime::Table right;
    right.add_column(
        "key", Column<std::string>{std::vector<std::string>{with_zero, "a", "", "1234567", "a"}});
    right.add_column("r", Column<std::int64_t>{11, 12, 13, 14, 15});

    const runtime::TableRegistry registry{{"lhs", std::move(left)}, {"rhs", std::move(right)}};
    const auto joined = run("(lhs join rhs on key)[order { l, r }];", registry);
    CHECK(int_column(joined, "l") == std::vector<std::int64_t>{0, 0, 1, 2, 3});
    CHECK(int_column(joined, "r") == std::vector<std::int64_t>{12, 15, 11, 13, 14});
}
