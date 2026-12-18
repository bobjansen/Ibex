// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <cstdint>
#include <map>
#include <set>
#include <utility>
#include <vector>

#include "execution_scope.hpp"
#include "interpreter_internal.hpp"
#include "row_reads.hpp"

// Each rule that carries uncertainty from the rows a call reads to the rows
// reading it (SPEC.md 2.7), pinned by hand on small partitions: a poisoned
// cell (site 1..) and a row that may not exist (site 10..).

namespace {

using ibex::runtime::PanicSiteId;
using ibex::runtime::PoisonRow;
using ibex::runtime::PoisonSet;
using ibex::runtime::propagate_reads;
using ibex::runtime::ReadUncertainty;
using ibex::runtime::RollingBounds;
using ibex::runtime::RowReads;
using Kind = RowReads::Kind;
using Marked = std::map<PoisonRow, PanicSiteId>;

auto set_of(const std::vector<std::pair<PoisonRow, PanicSiteId>>& rows) -> PoisonSet {
    PoisonSet set;
    for (const auto& [row, site] : rows) {
        set.rows.push_back(row);
        set.sites.push_back(site);
    }
    return set;
}

auto run(const RowReads& reads, std::vector<std::size_t> partition, const PoisonSet& cells,
         const PoisonSet& maybe, std::set<std::size_t> nulls = {}) -> Marked {
    Marked out;
    propagate_reads(reads, partition,
                    ReadUncertainty{.cells = &cells,
                                    .maybe = &maybe,
                                    .null = [&](std::size_t row) { return nulls.contains(row); }},
                    out);
    return out;
}

auto of(Kind kind) -> RowReads {
    RowReads reads;
    reads.kind = kind;
    return reads;
}

const PoisonSet kNone;

}  // namespace

TEST_CASE("Rows read: nothing uncertain marks nothing", "[row_reads]") {
    for (const auto kind : {Kind::Group, Kind::Endpoint, Kind::Offset, Kind::Prefix, Kind::Fill}) {
        CHECK(run(of(kind), {0, 1, 2}, kNone, kNone).empty());
    }
}

TEST_CASE("Rows read: a group is decided by its first cell and its first maybe row",
          "[row_reads]") {
    // A partition of table rows 1, 3, 5: rows elsewhere are not this group's.
    CHECK(run(of(Kind::Group), {1, 3, 5}, set_of({{3, 1}, {4, 2}}), kNone) ==
          Marked{{1, 1}, {3, 1}, {5, 1}});
    // The maybe row's own result is the second maybe row's, or none.
    CHECK(run(of(Kind::Group), {1, 3, 5}, kNone, set_of({{3, 10}})) == Marked{{1, 10}, {5, 10}});
    CHECK(run(of(Kind::Group), {1, 3, 5}, kNone, set_of({{3, 10}, {5, 11}})) ==
          Marked{{1, 10}, {3, 11}, {5, 10}});
    // Both: the maybe row's site wins where it decides a row.
    CHECK(run(of(Kind::Group), {1, 3, 5}, set_of({{1, 1}}), set_of({{3, 10}})) ==
          Marked{{1, 10}, {3, 1}, {5, 10}});
}

TEST_CASE("Rows read: a count frame of two", "[row_reads]") {
    RollingBounds bounds;
    bounds.count = 2;
    RowReads reads = of(Kind::Frame);
    reads.frame = &bounds;
    // A cell is read by its own row and the next.
    CHECK(run(reads, {0, 1, 2, 3}, set_of({{1, 1}}), kNone) == Marked{{1, 1}, {2, 1}});
    // Without row 1, row 2's frame reaches row 0: rows 2 only (row 1's own
    // frame ends at itself).
    CHECK(run(reads, {0, 1, 2, 3}, kNone, set_of({{1, 10}})) == Marked{{2, 10}});
}

TEST_CASE("Rows read: an endpoint walks to the row it returns", "[row_reads]") {
    RowReads first = of(Kind::Endpoint);
    first.from_front = true;
    first.skips_nulls = true;
    RowReads last = first;
    last.from_front = false;
    // A maybe row past the one returned decides nothing.
    CHECK(run(first, {0, 1, 2}, kNone, set_of({{1, 10}})).empty());
    // One where it would be returned decides the others, not itself.
    CHECK(run(last, {0, 1, 2}, kNone, set_of({{2, 10}})) == Marked{{0, 10}, {1, 10}});
    // A null maybe row is passed over by first/last ...
    CHECK(run(first, {0, 1, 2}, kNone, set_of({{0, 10}}), {0}).empty());
    // ... not by first_null.
    RowReads first_null = first;
    first_null.skips_nulls = false;
    CHECK(run(first_null, {0, 1, 2}, kNone, set_of({{0, 10}}), {0}) == Marked{{1, 10}, {2, 10}});
    // A poisoned cell reached first decides the whole partition, before a
    // maybe row further in.
    CHECK(run(last, {0, 1, 2}, set_of({{2, 1}}), set_of({{1, 10}})) ==
          Marked{{0, 1}, {1, 1}, {2, 1}});
    // A maybe row reached first decides, though a cell lies further in.
    CHECK(run(last, {0, 1, 2}, set_of({{1, 1}}), set_of({{2, 10}})) == Marked{{0, 10}, {1, 10}});
}

TEST_CASE("Rows read: an offset reads one row, and shifts past a maybe row", "[row_reads]") {
    RowReads lag = of(Kind::Offset);
    lag.offset = 1;
    lag.backward = true;
    RowReads lead = lag;
    lead.backward = false;
    CHECK(run(lag, {0, 1, 2, 3}, set_of({{1, 1}}), kNone) == Marked{{2, 1}});
    CHECK(run(lead, {0, 1, 2, 3}, set_of({{1, 1}}), kNone) == Marked{{0, 1}});
    CHECK(run(lag, {0, 1, 2, 3}, kNone, set_of({{1, 10}})) == Marked{{2, 10}});
    CHECK(run(lead, {0, 1, 2, 3}, kNone, set_of({{1, 10}})) == Marked{{0, 10}});
    // An offset beyond the partition reads nothing, so nothing changes.
    lag.offset = 5;
    CHECK(run(lag, {0, 1, 2, 3}, set_of({{1, 1}}), set_of({{2, 10}})).empty());
}

TEST_CASE("Rows read: a prefix from the earlier of a cell and a maybe row", "[row_reads]") {
    CHECK(run(of(Kind::Prefix), {0, 1, 2, 3}, set_of({{2, 1}}), kNone) == Marked{{2, 1}, {3, 1}});
    CHECK(run(of(Kind::Prefix), {0, 1, 2, 3}, kNone, set_of({{1, 10}})) ==
          Marked{{2, 10}, {3, 10}});
    CHECK(run(of(Kind::Prefix), {0, 1, 2, 3}, set_of({{3, 1}}), set_of({{0, 10}})) ==
          Marked{{1, 10}, {2, 10}, {3, 10}});
}

TEST_CASE("Rows read: a fill carries uncertainty into the nulls it fills", "[row_reads]") {
    RowReads forward = of(Kind::Fill);
    forward.from_front = true;
    RowReads backward = forward;
    backward.from_front = false;
    // Row 1 poisoned; rows 2 and 3 null are filled from it; row 4 has a value.
    CHECK(run(forward, {0, 1, 2, 3, 4}, set_of({{1, 1}}), kNone, {1, 2, 3}) ==
          Marked{{1, 1}, {2, 1}, {3, 1}});
    CHECK(run(backward, {0, 1, 2, 3, 4}, set_of({{3, 1}}), kNone, {1, 2, 3}) ==
          Marked{{1, 1}, {2, 1}, {3, 1}});
    // A maybe row with a value decides the nulls it fills, not itself ...
    CHECK(run(forward, {0, 1, 2, 3}, kNone, set_of({{1, 10}}), {2}) == Marked{{2, 10}});
    // ... and a null maybe row fills nothing.
    CHECK(run(forward, {0, 1, 2, 3}, kNone, set_of({{1, 10}}), {1, 2}).empty());
}

TEST_CASE("Execution scope: groups decided once, laid out partition by partition", "[row_reads]") {
    using ibex::runtime::ExecutionScope;
    ibex::runtime::Table table;
    table.add_column("g", ibex::Column<std::int64_t>{1, 2, 1, 2, 3});
    const ibex::runtime::ExecutionContext exec;
    auto scope = ExecutionScope::grouped(table, {ibex::ir::ColumnRef{.name = "g"}}, exec);
    REQUIRE(scope.has_value());
    const auto rows_of = [](const ExecutionScope& s) {
        std::vector<std::vector<std::size_t>> out;
        out.reserve(s.partition_count());
        for (std::size_t p = 0; p < s.partition_count(); ++p) {
            out.emplace_back(s.partition(p).begin(), s.partition(p).end());
        }
        return out;
    };
    // In order of first appearance, each partition's rows ascending.
    CHECK(rows_of(*scope) == std::vector<std::vector<std::size_t>>{{0, 2}, {1, 3}, {4}});
    CHECK_FALSE(scope->is_laid_out());
    // As a grouped window emits them: partition p is the p-th run of rows.
    const auto laid = scope->laid_out();
    CHECK(rows_of(laid) == std::vector<std::vector<std::size_t>>{{0, 1}, {2, 3}, {4}});
    CHECK(laid.is_laid_out());
    const auto whole = ExecutionScope::whole(3);
    CHECK(rows_of(whole) == std::vector<std::vector<std::size_t>>{{0, 1, 2}});
    CHECK(whole.is_laid_out());
}

TEST_CASE("Reads over a scope visit the partitions holding an uncertain row", "[row_reads]") {
    using ibex::runtime::ExecutionScope;
    ibex::runtime::Table table;
    table.add_column("g", ibex::Column<std::int64_t>{1, 2, 1, 2, 3, 3});
    const ibex::runtime::ExecutionContext exec;
    auto scope = ExecutionScope::grouped(table, {ibex::ir::ColumnRef{.name = "g"}}, exec);
    REQUIRE(scope.has_value());
    const RowReads group{.kind = RowReads::Kind::Group};
    // A poisoned cell in group 2 (rows 1, 3) and a row that may not exist in
    // group 3 (rows 4, 5): group 1 (rows 0, 2) is untouched.
    const auto cells = set_of({{3, 1}});
    const auto maybe = set_of({{4, 10}});
    Marked marked;
    ibex::runtime::propagate_reads(
        group, *scope, ReadUncertainty{.cells = &cells, .maybe = &maybe, .null = {}}, marked);
    CHECK(marked == Marked{{1, 1}, {3, 1}, {5, 10}});
    // As visiting every partition gives.
    Marked every;
    for (std::size_t p = 0; p < scope->partition_count(); ++p) {
        ibex::runtime::propagate_reads(
            group, scope->partition(p),
            ReadUncertainty{.cells = &cells, .maybe = &maybe, .null = {}}, every);
    }
    CHECK(every == marked);
}
