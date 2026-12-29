// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// End-to-end query correctness through the whole-script planner with LAZY
// sources. `test_e2e.cpp` runs `parser::lower` + `runtime::interpret` directly
// and so never sees the batch planner's join reordering, functional-dependency
// group-key reduction, deferred probes or streaming scans -- the passes that
// only fire in `try_execute_whole_script`. These shapes (multi-join, self-join,
// deferred-probe, reused filtered scan) are where those passes have shipped
// silent wrong-answer regressions that compiled and passed the fast unit
// suite. Each case asserts the exact output.

#include <ibex/core/column.hpp>
#include <ibex/repl/repl.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/lazy_table.hpp>

#include <catch2/catch_approx.hpp>
#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace {

using ibex::Column;
using ibex::runtime::ExternRegistry;
using ibex::runtime::Selection;
using ibex::runtime::Table;

/// One row-slice of a `ColumnValue`, preserving element type and value metadata.
auto slice_column(const ibex::runtime::ColumnValue& src, const Selection& rows)
    -> ibex::runtime::ColumnValue {
    return std::visit(
        [&](const auto& col) -> ibex::runtime::ColumnValue {
            using C = std::decay_t<decltype(col)>;
            C out;
            out.reserve(rows.size());
            for (const auto row : rows) {
                out.push_back(col[row]);
            }
            return ibex::runtime::with_meta_of(ibex::runtime::ColumnValue{std::move(out)}, src);
        },
        src);
}

/// Zero-row copy of `src` -- a schema column of the right type.
auto empty_like(const ibex::runtime::ColumnValue& src) -> ibex::runtime::ColumnValue {
    return std::visit(
        [&](const auto& col) -> ibex::runtime::ColumnValue {
            using C = std::decay_t<decltype(col)>;
            return ibex::runtime::with_meta_of(ibex::runtime::ColumnValue{C{}}, src);
        },
        src);
}

/// Register `data` as a lazy source named `name`. The decode honours the
/// selection (so `project_where` and deferred-probe filters exercise the real
/// gather path) and returns exactly the requested columns.
///
/// `live` is read when a scan decodes, not when the source is opened, so a sink
/// that replaces `*live` is seen by every scan that runs after it -- the way a
/// file rewritten between two reads behaves.
///
/// `decodes`, when given, records how many rows each decode served
/// (`kWholeSource` for a decode with no selection). `read`, when given, collects
/// the columns the decodes served.
constexpr std::size_t kWholeSource = std::numeric_limits<std::size_t>::max();

void register_live_source(ExternRegistry& registry, std::string name, std::shared_ptr<Table> live,
                          const std::shared_ptr<std::vector<std::size_t>>& decodes = nullptr,
                          const std::shared_ptr<std::set<std::string>>& read = nullptr) {
    registry.register_lazy_table(
        std::move(name),
        [live = std::move(live), decodes, read](const ibex::runtime::ExternArgs&)
            -> std::expected<ibex::runtime::LazyTablePtr, std::string> {
            Table schema;
            for (const auto& col : live->columns) {
                schema.add_column(col.name, empty_like(*col.column));
            }
            const std::size_t rows = live->rows();
            return std::make_shared<ibex::runtime::LazyTable>(
                std::move(schema), rows,
                [live, decodes, read](
                    const std::vector<std::string>& names,
                    const Selection* selection) -> std::expected<Table, std::string> {
                    if (read != nullptr) {
                        read->insert(names.begin(), names.end());
                    }
                    if (decodes != nullptr) {
                        decodes->push_back(selection == nullptr ? kWholeSource : selection->size());
                    }
                    const Table& data = *live;
                    Selection all;
                    all.reserve(data.rows());
                    for (std::size_t i = 0; i < data.rows(); ++i) {
                        all.push_back(i);
                    }
                    const Selection& want = selection == nullptr ? all : *selection;
                    Table out;
                    for (const auto& col_name : names) {
                        const auto* entry = data.find_entry(col_name);
                        if (entry == nullptr) {
                            return std::unexpected("lazy source: unknown column " + col_name);
                        }
                        if (entry->validity.has_value()) {
                            ibex::runtime::ValidityBitmap validity(want.size(), true);
                            for (std::size_t i = 0; i < want.size(); ++i) {
                                validity.set(i, (*entry->validity)[want[i]]);
                            }
                            out.add_column(col_name, slice_column(*entry->column, want),
                                           std::move(validity));
                        } else {
                            out.add_column(col_name, slice_column(*entry->column, want));
                        }
                    }
                    out.logical_rows = want.size();
                    return out;
                });
        });
}

void register_lazy_source(ExternRegistry& registry, std::string name, Table data) {
    register_live_source(registry, std::move(name), std::make_shared<Table>(std::move(data)));
}

/// The table an execution returned. Throws (failing the test) when there is
/// none -- unlike `REQUIRE`, a guard clang-tidy can see.
auto table_of(const ibex::repl::ExecutionResult& result) -> const Table& {
    if (!result.table.has_value()) {
        throw std::runtime_error("execution returned no table: " + result.error);
    }
    return *result.table;
}

/// Run `script` through the whole-script planner and return the table handed to
/// its `capture(df)` sink. Fails the test if the script does not execute.
auto run_lazy_script(const char* script, std::vector<std::pair<std::string, Table>> sources)
    -> Table {
    ExternRegistry registry;
    for (auto& [name, data] : sources) {
        register_lazy_source(registry, std::move(name), std::move(data));
    }
    Table captured;
    bool did_capture = false;
    registry.register_scalar_table_consumer(
        "capture", ibex::runtime::ScalarKind::Int,
        [&](const Table& t, const ibex::runtime::ExternArgs&)
            -> std::expected<ibex::runtime::ExternValue, std::string> {
            captured = t;
            did_capture = true;
            return ibex::runtime::ExternValue{std::int64_t{0}};
        });
    REQUIRE(ibex::repl::execute_script(script, registry));
    REQUIRE(did_capture);
    return captured;
}

auto i64(const Table& t, const char* name) -> std::vector<std::int64_t> {
    const auto* col = std::get_if<Column<std::int64_t>>(t.find(name));
    REQUIRE(col != nullptr);
    return {col->begin(), col->end()};
}

auto rows_of(const Table& t, const std::vector<const char*>& cols)
    -> std::set<std::vector<std::int64_t>> {
    std::vector<std::vector<std::int64_t>> columns;
    columns.reserve(cols.size());
    for (const auto* name : cols) {
        columns.push_back(i64(t, name));
    }
    std::set<std::vector<std::int64_t>> out;
    for (std::size_t r = 0; r < columns.front().size(); ++r) {
        std::vector<std::int64_t> row;
        row.reserve(columns.size());
        for (const auto& c : columns) {
            row.push_back(c[r]);
        }
        out.insert(std::move(row));
    }
    return out;
}

Table make_table(std::vector<std::pair<std::string, Column<std::int64_t>>> cols) {
    Table t;
    for (auto& [name, col] : cols) {
        t.add_column(name, std::move(col));
    }
    return t;
}

}  // namespace

TEST_CASE("e2e lazy: filtered reused scan feeds an inner join", "[e2e][lazy]") {
    // `lineitem` is scanned twice with different filters, then joined. The
    // scan-instance work must not let one occurrence's selection leak into the
    // shared decode, and the join must pair the right rows.
    Table orders = make_table({{"o_orderkey", {1, 2, 3, 4}}, {"o_flag", {1, 0, 1, 1}}});
    Table lineitem =
        make_table({{"l_orderkey", {1, 1, 2, 3, 4, 4}}, {"l_qty", {5, 20, 30, 7, 40, 50}}});

    const char* src = R"(
extern fn read_orders() -> DataFrame from "x.hpp";
extern fn read_lineitem() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let orders = read_orders();
let lineitem = read_lineitem();
let big = lineitem[filter l_qty > 10, select { l_orderkey, l_qty }];
let flagged = orders[filter o_flag > 0, select { o_orderkey }];
let joined = big join flagged on l_orderkey == o_orderkey;
capture(joined);
joined;
)";
    Table out = run_lazy_script(
        src, {{"read_orders", std::move(orders)}, {"read_lineitem", std::move(lineitem)}});

    // big: (1,20),(2,30),(4,40),(4,50).  flagged orderkeys: 1,3,4.
    // join -> (1,20),(4,40),(4,50)
    REQUIRE(rows_of(out, {"l_orderkey", "l_qty"}) ==
            std::set<std::vector<std::int64_t>>{{1, 20}, {4, 40}, {4, 50}});
}

TEST_CASE("e2e lazy: a deferred scalar acts as a literal in the whole-script plan", "[e2e][lazy]") {
    // Every scalar binding is materialized before the script is lowered, so
    // `^fill` is bound into the plan. `fill_null` takes only a literal fill
    // value: unbound, the reference reached the kernel and was an error.
    ibex::runtime::ValidityBitmap valid(4, true);
    valid.set(1, false);
    Table t;
    t.add_column("x", Column<std::int64_t>{3, 0, 1, 5}, std::move(valid));

    const char* src = R"(
extern fn read_t() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let fill = scalar(Table { v = [4] }, v);
let result = read_t()[update { y = fill_null(x, ^fill) }][filter y > 3, select { y }];
capture(result);
result;
)";
    Table out = run_lazy_script(src, {{"read_t", std::move(t)}});
    CHECK(i64(out, "y") == std::vector<std::int64_t>{4, 5});
}

TEST_CASE("e2e lazy: self-join keeps both occurrences distinct", "[e2e][lazy]") {
    // q21 / group-key-reduction shape: a source self-joined on a non-unique
    // column. A unique-key proof on one occurrence must not collapse rows of
    // the other.
    Table t = make_table({{"pk", {1, 2, 3, 4}}, {"grp", {10, 10, 20, 20}}});

    const char* src = R"(
extern fn read_t() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let a = read_t();
let b = read_t();
let bside = b[select { grp }];
let paired = a join bside on grp;
let result = paired[select { n = count() }, by { pk }];
capture(result);
result;
)";
    Table out = run_lazy_script(src, {{"read_t", std::move(t)}});

    // each pk joins to 2 rows sharing its grp -> count 2 for every pk
    REQUIRE(rows_of(out, {"pk", "n"}) ==
            std::set<std::vector<std::int64_t>>{{1, 2}, {2, 2}, {3, 2}, {4, 2}});
}

TEST_CASE("e2e lazy: three-way join chain", "[e2e][lazy]") {
    // q03/q10 shape -- customer -> orders -> lineitem, filtered on the ends,
    // aggregated. Exercises join reordering across three inputs.
    Table customer = make_table({{"c_custkey", {1, 2, 3}}, {"c_seg", {1, 2, 1}}});
    Table orders = make_table({{"o_orderkey", {10, 11, 12, 13}}, {"o_custkey", {1, 1, 2, 3}}});
    Table lineitem =
        make_table({{"l_orderkey", {10, 10, 11, 12, 13}}, {"l_rev", {100, 50, 200, 300, 400}}});

    const char* src = R"(
extern fn read_customer() -> DataFrame from "x.hpp";
extern fn read_orders() -> DataFrame from "x.hpp";
extern fn read_lineitem() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let customer = read_customer();
let orders = read_orders();
let lineitem = read_lineitem();
let seg = customer[filter c_seg == 1, select { c_custkey }];
let co = seg join orders on c_custkey == o_custkey;
let col = co join lineitem on o_orderkey == l_orderkey;
let result = col[select { rev = sum(l_rev) }, by { c_custkey }];
capture(result);
result;
)";
    Table out = run_lazy_script(src, {{"read_customer", std::move(customer)},
                                      {"read_orders", std::move(orders)},
                                      {"read_lineitem", std::move(lineitem)}});

    // seg custkeys: 1,3.  cust 1 -> orders 10,11 -> lines 100,50,200 = 350.
    // cust 3 -> order 13 -> line 400.
    REQUIRE(rows_of(out, {"c_custkey", "rev"}) ==
            std::set<std::vector<std::int64_t>>{{1, 350}, {3, 400}});
}

TEST_CASE("e2e lazy: `nulls equal` join over a deferrable probe keeps null-keyed rows",
          "[e2e][lazy][join][regression]") {
    // A selective build side over a much larger probe source is the shape the
    // deferred-probe pass targets. Its key filter skips null keys, which is
    // right for `nulls never` and would lose every null-to-null pair here, so
    // a `nulls equal` join must not be narrowed by it.
    constexpr std::size_t probe_rows = 4000;
    constexpr std::size_t build_rows = 400;
    Table probe;
    Table build;
    {
        Column<std::int64_t> id;
        Column<std::int64_t> v;
        ibex::runtime::ValidityBitmap valid(probe_rows, true);
        for (std::size_t i = 0; i < probe_rows; ++i) {
            id.push_back(static_cast<std::int64_t>(i % 100));
            v.push_back(static_cast<std::int64_t>(i));
            valid.set(i, i % 10 != 0);
        }
        probe.add_column("id", std::move(id), valid);
        probe.add_column("v", std::move(v));
    }
    {
        Column<std::int64_t> id;
        Column<std::int64_t> flag;
        ibex::runtime::ValidityBitmap valid(build_rows, true);
        for (std::size_t i = 0; i < build_rows; ++i) {
            id.push_back(static_cast<std::int64_t>(i % 5));
            flag.push_back(i < 8 ? 1 : 0);
            valid.set(i, i % 4 != 0);
        }
        build.add_column("id", std::move(id), valid);
        build.add_column("flag", std::move(flag));
    }

    // The 8 flagged build rows carry keys null,1,2,3,null,0,1,2. Probe keys
    // are null on every tenth row and i % 100 otherwise.
    std::int64_t expected_equal = 0;
    std::int64_t expected_never = 0;
    for (std::size_t i = 0; i < probe_rows; ++i) {
        const bool probe_null = i % 10 == 0;
        const auto key = static_cast<std::int64_t>(i % 100);
        for (std::size_t b = 0; b < 8; ++b) {
            const bool build_null = b % 4 == 0;
            const auto build_key = static_cast<std::int64_t>(b % 5);
            if (probe_null && build_null) {
                ++expected_equal;
            } else if (!probe_null && !build_null && key == build_key) {
                ++expected_equal;
                ++expected_never;
            }
        }
    }
    REQUIRE(expected_equal > expected_never);

    for (const bool nulls_equal : {true, false}) {
        CAPTURE(nulls_equal);
        const std::string src = std::string(R"(
extern fn read_build() -> DataFrame from "x.hpp";
extern fn read_probe() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let build = read_build();
let probe = read_probe();
let small = build[filter flag == 1, select { id }];
let joined = small join probe on id)") +
                                (nulls_equal ? " nulls equal" : "") +
                                R"(;
let result = joined[select { n = count() }];
capture(result);
result;
)";
        Table out = run_lazy_script(src.c_str(), {{"read_build", build}, {"read_probe", probe}});
        REQUIRE(i64(out, "n") ==
                std::vector<std::int64_t>{nulls_equal ? expected_equal : expected_never});
    }
}

TEST_CASE("e2e lazy: deferred probe against a self-referenced source", "[e2e][lazy]") {
    // q18 shape: lineitem drives an aggregate AND is the probe side of the main
    // join. `isolate_deferrable_probe_scans` renames only the probe occurrence;
    // the answer must be unaffected.
    Table orders = make_table({{"o_orderkey", {1, 2, 3}}});
    Table lineitem =
        make_table({{"l_orderkey", {1, 1, 1, 2, 3, 3}}, {"l_qty", {10, 20, 30, 5, 40, 50}}});

    const char* src = R"(
extern fn read_orders() -> DataFrame from "x.hpp";
extern fn read_lineitem() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let orders = read_orders();
let lineitem = read_lineitem();
let bykey = lineitem[select { total = sum(l_qty) }, by { l_orderkey }];
let big = bykey[filter total > 50, select { k = l_orderkey }];
let chosen = orders join big on o_orderkey == k;
let detail = chosen join lineitem on o_orderkey == l_orderkey;
let result = detail[select { s = sum(l_qty) }, by { o_orderkey }];
capture(result);
result;
)";
    Table out = run_lazy_script(
        src, {{"read_orders", std::move(orders)}, {"read_lineitem", std::move(lineitem)}});

    // totals: key1=60, key2=5, key3=90.  big (>50): key1, key3.
    // detail sums re-aggregate lineitem for those: key1=60, key3=90.
    REQUIRE(rows_of(out, {"o_orderkey", "s"}) ==
            std::set<std::vector<std::int64_t>>{{1, 60}, {3, 90}});
}

TEST_CASE("e2e lazy: grouped then joined", "[e2e][lazy]") {
    Table sales = make_table({{"region", {1, 1, 2, 2, 3}}, {"amount", {10, 15, 20, 5, 30}}});
    Table region_names = make_table({{"region", {1, 2, 3}}, {"quota", {20, 20, 20}}});

    const char* src = R"(
extern fn read_sales() -> DataFrame from "x.hpp";
extern fn read_regions() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let sales = read_sales();
let regions = read_regions();
let totals = sales[select { total = sum(amount) }, by { region }];
let joined = totals join regions on region;
let result = joined[filter total >= quota, select { region, total }];
capture(result);
result;
)";
    Table out = run_lazy_script(
        src, {{"read_sales", std::move(sales)}, {"read_regions", std::move(region_names)}});

    // totals: r1=25, r2=25, r3=30.  all >= 20.
    REQUIRE(rows_of(out, {"region", "total"}) ==
            std::set<std::vector<std::int64_t>>{{1, 25}, {2, 25}, {3, 30}});
}

TEST_CASE("e2e lazy: streaming count_distinct, grouped and global", "[e2e][lazy]") {
    // Exercises the streaming hash-aggregate's count_distinct path (the batch
    // planner routes an aggregate through it; `test_e2e.cpp` only reaches
    // `aggregate_table`). g: 1 1 1 2 2 3 3 ; v per g -> 1{7,7,8}=2  2{9,9}=1
    //  3{4,5}=2 ; global distinct v -> {7,8,9,4,5} = 5.
    Table hits = make_table({{"g", {1, 1, 1, 2, 2, 3, 3}}, {"v", {7, 7, 8, 9, 9, 4, 5}}});

    const char* src = R"(
extern fn read_hits() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let hits = read_hits();
let per_g = hits[select { nd = count_distinct(v) }, by { g }];
capture(per_g);
per_g;
)";
    Table grouped = run_lazy_script(src, {{"read_hits", hits}});
    REQUIRE(rows_of(grouped, {"g", "nd"}) ==
            std::set<std::vector<std::int64_t>>{{1, 2}, {2, 1}, {3, 2}});

    const char* global_src = R"(
extern fn read_hits() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let hits = read_hits();
let total = hits[select { nd = count_distinct(v) }];
capture(total);
total;
)";
    Table global = run_lazy_script(global_src, {{"read_hits", std::move(hits)}});
    REQUIRE(i64(global, "nd") == std::vector<std::int64_t>{5});
}

namespace {

/// A script over a "disk": `read_disk()` reads the current table, `store(df)`
/// replaces it, `capture(df)` records what it is handed.
struct DiskScript {
    ExternRegistry registry;
    std::shared_ptr<Table> disk;
    Table captured;

    explicit DiskScript(const Table& initial, Table fresh)
        : disk(std::make_shared<Table>(initial)) {
        register_live_source(registry, "read_disk", disk);
        register_lazy_source(registry, "read_fresh", std::move(fresh));
        registry.register_scalar_table_consumer(
            "store", ibex::runtime::ScalarKind::Int,
            [this](const Table& t, const ibex::runtime::ExternArgs&)
                -> std::expected<ibex::runtime::ExternValue, std::string> {
                *disk = t;
                return ibex::runtime::ExternValue{std::int64_t{0}};
            });
        registry.register_scalar_table_consumer(
            "capture", ibex::runtime::ScalarKind::Int,
            [this](const Table& t, const ibex::runtime::ExternArgs&)
                -> std::expected<ibex::runtime::ExternValue, std::string> {
                captured = t;
                return ibex::runtime::ExternValue{std::int64_t{0}};
            });
    }
};

}  // namespace

TEST_CASE("e2e lazy: a shared binding is read after the sink that rewrites its source",
          "[e2e][lazy][effects]") {
    // `total` is read twice, so the lowerer shares it: materialized once by the
    // executor. That used to happen before every sink, so it read the OLD disk
    // (sum 3) although `store` rewrote it first in the source.
    DiskScript script(make_table({{"x", {1, 2}}}), make_table({{"x", {10, 20}}}));
    const char* src = R"(
extern fn read_disk() -> DataFrame from "x.hpp";
extern fn read_fresh() -> DataFrame from "x.hpp";
extern fn store(df: DataFrame) -> Int from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let fresh = read_fresh();
store(fresh);
let total = read_disk()[select { s = sum(x) }];
let lo = total[filter s > 0];
let hi = total[filter s > 1];
let both = lo join hi on s;
capture(both);
both;
)";
    REQUIRE(ibex::repl::execute_script(src, script.registry));
    REQUIRE(i64(script.captured, "s") == std::vector<std::int64_t>{30});
}

TEST_CASE("e2e lazy: a binding is read before the sink declared after it rewrites its source",
          "[e2e][lazy][effects]") {
    // `r` is used once, so it used to be inlined into the plan of `capture(r)`
    // and read AFTER `store` had rewritten the disk (sum 30). In source order
    // `r` reads the old disk (sum 3).
    DiskScript script(make_table({{"x", {1, 2}}}), make_table({{"x", {10, 20}}}));
    const char* src = R"(
extern fn read_disk() -> DataFrame from "x.hpp";
extern fn read_fresh() -> DataFrame from "x.hpp";
extern fn store(df: DataFrame) -> Int from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let r = read_disk()[select { s = sum(x) }];
let fresh = read_fresh();
store(fresh);
capture(r);
r;
)";
    REQUIRE(ibex::repl::execute_script(src, script.registry));
    REQUIRE(i64(script.captured, "s") == std::vector<std::int64_t>{3});
}

namespace {

/// Six rows with a repeated leading key: `a` = 1, 1, 2, 1, 3, 4.
auto head_source() -> Table {
    return make_table({{"a", {1, 1, 2, 1, 3, 4}}, {"b", {10, 20, 30, 40, 50, 60}}});
}

auto run_recorded(const char* script, std::vector<std::size_t>& decodes_out) -> Table {
    ExternRegistry registry;
    auto decodes = std::make_shared<std::vector<std::size_t>>();
    register_live_source(registry, "read_t", std::make_shared<Table>(head_source()), decodes);
    Table captured;
    registry.register_scalar_table_consumer(
        "capture", ibex::runtime::ScalarKind::Int,
        [&](const Table& t, const ibex::runtime::ExternArgs&)
            -> std::expected<ibex::runtime::ExternValue, std::string> {
            captured = t;
            return ibex::runtime::ExternValue{std::int64_t{0}};
        });
    REQUIRE(ibex::repl::execute_script(script, registry));
    decodes_out = *decodes;
    return captured;
}

}  // namespace

// `t[head n]` over a lazy source reads only the source's first n rows. It
// decoded the whole source first: `head 1` over PDS-H lineitem took 400 ms.
TEST_CASE("e2e lazy: head decodes only the leading rows", "[e2e][lazy][head]") {
    for (const char* query : {"t[head 2]", "t[select { a, b }, head 2]"}) {
        INFO(query);
        const std::string src = std::string(R"(
extern fn read_t() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";
let t = read_t();
let h = )") + query + R"(;
capture(h);
h;
)";
        std::vector<std::size_t> decodes;
        Table out = run_recorded(src.c_str(), decodes);
        CHECK(i64(out, "a") == std::vector<std::int64_t>{1, 1});
        CHECK(i64(out, "b") == std::vector<std::int64_t>{10, 20});
        REQUIRE_FALSE(decodes.empty());
        for (const auto rows : decodes) {
            CHECK(rows <= 2);
        }
    }
}

TEST_CASE("e2e lazy: head 0 keeps the columns and reads no rows", "[e2e][lazy][head]") {
    std::vector<std::size_t> decodes;
    Table out = run_recorded(R"(
extern fn read_t() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";
let t = read_t();
let h = t[head 0];
capture(h);
h;
)",
                             decodes);
    CHECK(out.rows() == 0);
    CHECK(out.find("a") != nullptr);
    CHECK(out.find("b") != nullptr);
    for (const auto rows : decodes) {
        CHECK(rows == 0);
    }
}

// A filter absorbed into the decode leaves `Head(Scan)` behind; the first rows
// of the source are not the first rows that pass.
TEST_CASE("e2e lazy: a filtered head still reads past the leading rows", "[e2e][lazy][head]") {
    std::vector<std::size_t> decodes;
    Table out = run_recorded(R"(
extern fn read_t() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";
let t = read_t();
let h = t[filter a > 1, head 2];
capture(h);
h;
)",
                             decodes);
    CHECK(i64(out, "a") == std::vector<std::int64_t>{2, 3});
    CHECK(i64(out, "b") == std::vector<std::int64_t>{30, 50});
}

// A source read through `head` in one place and in full in another is not cut
// short: the limit holds only when every occurrence is under a head.
TEST_CASE("e2e lazy: a source also read in full is not limited", "[e2e][lazy][head]") {
    std::vector<std::size_t> decodes;
    Table out = run_recorded(R"(
extern fn read_t() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";
let t = read_t();
let first = t[head 2, select { a }];
let all = t[select { a2 = a, b }];
let j = first join all on a == a2;
capture(j);
j;
)",
                             decodes);
    // The two leading rows have a = 1, which matches three rows of the full
    // source each.
    CHECK(out.rows() == 6);
}

// The statement path (one interactive statement at a time) decodes up front
// too, through the same helper.
TEST_CASE("e2e lazy: head on the statement path decodes only the leading rows",
          "[e2e][lazy][head]") {
    ExternRegistry registry;
    auto decodes = std::make_shared<std::vector<std::size_t>>();
    register_live_source(registry, "read_t", std::make_shared<Table>(head_source()), decodes);
    ibex::repl::ReplSession session(ibex::repl::ReplConfig{}, registry);
    REQUIRE(session
                .execute("extern fn read_t() -> DataFrame from \"x.hpp\";\n"
                         "let t = read_t();")
                .ok);
    decodes->clear();
    const auto result = session.execute("t[head 2];");
    REQUIRE(result.ok);
    CHECK(table_of(result).rows() == 2);
    REQUIRE_FALSE(decodes->empty());
    for (const auto rows : *decodes) {
        CHECK(rows <= 2);
    }
}

// q19's shape: a qualification OR that names both tables in every branch. The
// planner derives a filter for each table from it (the OR of each branch's
// one-sided conjuncts) and keeps the OR above the join, so the answer must be
// exactly the unfiltered one -- including where a null makes one branch
// unknown but the other branch is true.
namespace {

/// q19's shape in miniature: parts {pk, brand, size}, lines {lk, qty, price},
/// with a null brand on part 3 and a null quantity on part 4's second line.
auto implied_part() -> Table {
    Table part;
    part.add_column("pk", Column<std::int64_t>{1, 2, 3, 4});
    ibex::runtime::ValidityBitmap brand_valid(4, true);
    brand_valid.set(2, false);  // part 3 has no brand
    part.add_column("brand", Column<std::int64_t>{1, 2, 0, 1}, std::move(brand_valid));
    part.add_column("size", Column<std::int64_t>{3, 12, 12, 20});
    return part;
}

auto implied_line() -> Table {
    Table line;
    line.add_column("lk", Column<std::int64_t>{1, 1, 2, 3, 4, 4});
    ibex::runtime::ValidityBitmap qty_valid(6, true);
    qty_valid.set(5, false);  // the second line of part 4 has no quantity
    line.add_column("qty", Column<std::int64_t>{3, 25, 25, 25, 4, 0}, std::move(qty_valid));
    line.add_column("price", Column<std::int64_t>{10, 20, 30, 40, 50, 60});
    return line;
}

constexpr const char* kImpliedQuery =
    "(part join line on { pk = lk })[\n"
    "    filter (brand == 1 && size <= 5 && qty <= 5) || (size >= 10 && qty >= 20),\n"
    "    select { pk, price }\n"
    "]";

// Part 1 line 1: first branch. Parts 2 and 3: second branch (part 3's null
// brand leaves the first branch unknown, the second is true). Part 4 fails
// both; its null-quantity line is unknown in the second branch.
auto implied_rows() -> std::set<std::vector<std::int64_t>> {
    return {{1, 10}, {2, 30}, {3, 40}};
}

}  // namespace

// q19's shape: a qualification OR that names both tables in every branch. The
// planner derives a filter for each table from it (the OR of each branch's
// one-sided conjuncts) and keeps the OR above the join, so the answer must be
// exactly the unfiltered one -- including where a null makes one branch
// unknown but the other branch is true.
TEST_CASE("e2e lazy: a disjunction across join sides keeps exactly the qualifying rows",
          "[e2e][lazy][implied]") {
    const std::string src = std::string(R"(
extern fn read_part() -> DataFrame from "x.hpp";
extern fn read_line() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";

let part = read_part();
let line = read_line();
let result = )") + kImpliedQuery +
                            R"(;
capture(result);
result;
)";
    Table out = run_lazy_script(src.c_str(),
                                {{"read_part", implied_part()}, {"read_line", implied_line()}});
    REQUIRE(rows_of(out, {"pk", "price"}) == implied_rows());
}

// The same through the statement path: one interactive statement at a time.
TEST_CASE("e2e lazy: a disjunction across join sides, statement at a time",
          "[e2e][lazy][implied]") {
    ExternRegistry registry;
    register_lazy_source(registry, "read_part", implied_part());
    register_lazy_source(registry, "read_line", implied_line());
    ibex::repl::ReplSession session(ibex::repl::ReplConfig{}, registry);
    REQUIRE(session
                .execute("extern fn read_part() -> DataFrame from \"x.hpp\";\n"
                         "extern fn read_line() -> DataFrame from \"x.hpp\";\n"
                         "let part = read_part();\nlet line = read_line();")
                .ok);
    auto result = session.execute(std::string(kImpliedQuery) + ";");
    REQUIRE(result.ok);
    REQUIRE(rows_of(table_of(result), {"pk", "price"}) == implied_rows());
}

namespace {

/// Registers `read_a` and `read_b`: lazy 4-row sources {k, v, payload} that
/// refuse to decode `payload` without a row selection, so a query only
/// succeeds if the join filter reaches the source before the payload decode.
void register_payload_guarded_sources(ExternRegistry& registry) {
    for (const auto& name : {std::string("read_a"), std::string("read_b")}) {
        registry.register_lazy_table(
            name,
            [name](const ibex::runtime::ExternArgs&)
                -> std::expected<ibex::runtime::LazyTablePtr, std::string> {
                Table data;
                data.add_column("k", Column<std::int64_t>{1, 2, 3, 4});
                data.add_column("v", name == "read_a" ? Column<std::int64_t>{1, 3, 8, 9}
                                                      : Column<std::int64_t>{2, 4, 6, 8});
                data.add_column("payload", Column<std::int64_t>{10, 20, 30, 40});
                Table schema;
                for (const auto& column : data.columns) {
                    schema.add_column(column.name, empty_like(*column.column));
                }
                return std::make_shared<ibex::runtime::LazyTable>(
                    std::move(schema), 4,
                    [data = std::move(data)](
                        const std::vector<std::string>& names,
                        const Selection* rows) -> std::expected<Table, std::string> {
                        if (rows == nullptr && std::ranges::find(names, "payload") != names.end()) {
                            return std::unexpected(
                                "payload must be decoded after source filtering");
                        }
                        const Selection all{0, 1, 2, 3};
                        const auto& selected = rows == nullptr ? all : *rows;
                        Table result;
                        for (const auto& column_name : names) {
                            result.add_column(column_name,
                                              slice_column(*data.find(column_name), selected));
                        }
                        result.logical_rows = selected.size();
                        return result;
                    });
            });
    }
}

}  // namespace

TEST_CASE("e2e lazy: a let binding a table query is planned like an expression",
          "[e2e][lazy][projection_filter]") {
    // The Polars adapter shares a computed subtree through `let`. A let passes
    // a model slot to the evaluator in case its value fits a model; that alone
    // used to send every let down the eager path, where the join filter never
    // reaches the payload decode and this source refuses the request.
    ExternRegistry registry;
    register_payload_guarded_sources(registry);
    ibex::repl::ReplSession session(ibex::repl::ReplConfig{}, registry);
    ibex::repl::ReplSession::ExecuteOptions options;
    options.plan_table_expressions = true;
    options.render = false;
    const auto result = session.execute(R"(
extern fn read_a() -> DataFrame from "x.hpp";
extern fn read_b() -> DataFrame from "x.hpp";
let picked = ((read_a()[select {ak = k, av = v, ap = payload}]) join
 (read_b()[select {bk = k, bv = v, bp = payload}]) on {ak = bk})
[select {category = av, quantity = bv, left_value = ap, right_value = bp}]
[select {category, quantity, left_value, right_value}]
[filter (category == 1 && quantity == 2) || (category == 3 && quantity == 4)];
picked[select {total = sum(left_value + right_value)}];
)",
                                        std::move(options));
    CAPTURE(result.error);
    REQUIRE(result.ok);
    const auto* total = std::get_if<Column<std::int64_t>>(table_of(result).find("total"));
    REQUIRE(total != nullptr);
    CHECK((*total)[0] == 60);
}

TEST_CASE("e2e lazy: alias-wrapped join filters reach source payload decoding",
          "[e2e][lazy][projection_filter]") {
    ExternRegistry registry;
    register_payload_guarded_sources(registry);
    ibex::repl::ReplSession session(ibex::repl::ReplConfig{}, registry);
    ibex::repl::ReplSession::ExecuteOptions options;
    options.plan_table_expressions = true;
    options.render = false;
    const auto result = session.execute(R"(
extern fn read_a() -> DataFrame from "x.hpp";
extern fn read_b() -> DataFrame from "x.hpp";
((read_a()[select {ak = k, av = v, ap = payload}]) join
 (read_b()[select {bk = k, bv = v, bp = payload}]) on {ak = bk})
[select {category = av, quantity = bv, left_value = ap, right_value = bp}]
[select {category, quantity, left_value, right_value}]
[filter (category == 1 && quantity == 2) || (category == 3 && quantity == 4)]
[select {total = sum(left_value + right_value)}];
)",
                                        std::move(options));
    CAPTURE(result.error);
    REQUIRE(result.ok);
    const auto* total = std::get_if<Column<std::int64_t>>(table_of(result).find("total"));
    REQUIRE(total != nullptr);
    CHECK((*total)[0] == 60);
}

TEST_CASE("e2e lazy: a footer that counts no nulls folds an n_unique null term",
          "[e2e][lazy][nulls]") {
    // The Polars adapter lowers `n_unique(v)` with a null term,
    // `coalesce(max(Int64(is_null(v))), 0)`, which is 0 per group once `v` is
    // proved null-free. A lazy source proves that from its metadata: a column
    // whose footer counts no nulls holds none. Here `y` is read by nothing
    // but that term, so whether it is ever decoded shows whether the proof
    // reached the planner.
    const auto run = [](bool footer_counts_nulls) {
        auto decoded = std::make_shared<std::set<std::string>>();
        auto data = std::make_shared<Table>(
            make_table({{"g", {1, 1, 2}}, {"x", {10, 20, 10}}, {"y", {5, 6, 7}}}));
        ibex::runtime::SourceColumnStats stats;
        if (footer_counts_nulls) {
            for (const char* name : {"g", "x", "y"}) {
                stats[name].null_count = 0;
            }
        }
        ExternRegistry registry;
        registry.register_lazy_table(
            "read_t",
            [data, decoded, stats](const ibex::runtime::ExternArgs&)
                -> std::expected<ibex::runtime::LazyTablePtr, std::string> {
                Table schema;
                for (const auto& col : data->columns) {
                    schema.add_column(col.name, empty_like(*col.column));
                }
                return std::make_shared<ibex::runtime::LazyTable>(
                    std::move(schema), data->rows(),
                    [data, decoded](
                        const std::vector<std::string>& names,
                        const Selection* selection) -> std::expected<Table, std::string> {
                        Selection all;
                        for (std::size_t i = 0; i < data->rows(); ++i) {
                            all.push_back(i);
                        }
                        const Selection& want = selection == nullptr ? all : *selection;
                        Table out;
                        for (const auto& name : names) {
                            decoded->insert(name);
                            out.add_column(name, slice_column(*data->find(name), want));
                        }
                        out.logical_rows = want.size();
                        return out;
                    },
                    stats);
            });
        Table captured;
        registry.register_scalar_table_consumer(
            "capture", ibex::runtime::ScalarKind::Int,
            [&](const Table& t, const ibex::runtime::ExternArgs&)
                -> std::expected<ibex::runtime::ExternValue, std::string> {
                captured = t;
                return ibex::runtime::ExternValue{std::int64_t{0}};
            });
        const char* src = R"(
extern fn read_t() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";
let r = read_t()[select { n = count_distinct(x) + coalesce(max(Int64(is_null(y))), 0) }, by { g }];
capture(r);
r;
)";
        REQUIRE(ibex::repl::execute_script(src, registry));
        CHECK(rows_of(captured, {"g", "n"}) == std::set<std::vector<std::int64_t>>{{1, 2}, {2, 1}});
        return decoded->contains("y");
    };
    CHECK_FALSE(run(true));  // proved null-free: the term folds, `y` is never read
    CHECK(run(false));       // no proof: the term is computed from `y`
}

TEST_CASE("e2e lazy: a compact Int32 dimension key is proved unique and joined",
          "[e2e][lazy][compact-int32]") {
    // A Parquet Int32 key decodes as compact storage. The whole-script
    // planner's uniqueness proof decodes the dimension's key and read it
    // through data(), which throws for compact columns: the script failed.
    const auto compact = [](std::vector<std::int32_t> values) {
        return Column<std::int64_t>::from_compact_int32(
            ibex::detail::NoInitVector<std::int32_t>(values.begin(), values.end()));
    };
    const auto register_compact = [&](ExternRegistry& registry, const char* name, Table data,
                                      ibex::runtime::SourceColumnStats stats) {
        auto shared = std::make_shared<Table>(std::move(data));
        registry.register_lazy_table(
            name,
            [shared, stats](const ibex::runtime::ExternArgs&)
                -> std::expected<ibex::runtime::LazyTablePtr, std::string> {
                Table schema;
                for (const auto& col : shared->columns) {
                    schema.add_column(col.name, Column<std::int64_t>{});
                }
                return std::make_shared<ibex::runtime::LazyTable>(
                    std::move(schema), shared->rows(),
                    [shared](const std::vector<std::string>& names,
                             const Selection* selection) -> std::expected<Table, std::string> {
                        Table out;
                        for (const auto& col_name : names) {
                            const auto& col =
                                std::get<Column<std::int64_t>>(*shared->find(col_name));
                            ibex::detail::NoInitVector<std::int32_t> values;
                            const std::size_t n =
                                selection == nullptr ? col.size() : selection->size();
                            values.reserve(n);
                            for (std::size_t i = 0; i < n; ++i) {
                                const std::size_t row = selection == nullptr ? i : (*selection)[i];
                                values.push_back(col.compact_int32_data()[row]);
                            }
                            out.add_column(col_name, Column<std::int64_t>::from_compact_int32(
                                                         std::move(values)));
                        }
                        out.logical_rows =
                            selection == nullptr ? shared->rows() : selection->size();
                        return out;
                    },
                    stats);
            });
    };
    ExternRegistry registry;
    Table fact;
    fact.add_column("k", compact({10, 11, 12, 10, 14, 13, 11, 10}));
    fact.add_column("v", compact({1, 2, 1, 2, 1, 2, 1, 2}));
    Table dim;
    dim.add_column("k", compact({10, 11, 12, 13, 14}));
    dim.add_column("w", compact({100, 200, 300, 400, 500}));
    ibex::runtime::SourceColumnStats dim_stats;
    dim_stats["k"] = {.min = 10, .max = 14, .null_count = 0};
    dim_stats["w"] = {.min = 100, .max = 500, .null_count = 0};
    register_compact(registry, "read_f", std::move(fact), {});
    register_compact(registry, "read_d", std::move(dim), dim_stats);
    Table captured;
    registry.register_scalar_table_consumer(
        "capture", ibex::runtime::ScalarKind::Int,
        [&](const Table& t, const ibex::runtime::ExternArgs&)
            -> std::expected<ibex::runtime::ExternValue, std::string> {
            captured = t;
            return ibex::runtime::ExternValue{std::int64_t{0}};
        });
    const char* src = R"(
extern fn read_f() -> DataFrame from "x.hpp";
extern fn read_d() -> DataFrame from "x.hpp";
extern fn capture(df: DataFrame) -> Int from "x.hpp";
let f = read_f();
let d = read_d();
let r = (f join d on k)[select { s = sum(w), c = count() }, by v];
capture(r);
r;
)";
    REQUIRE(ibex::repl::execute_script(src, registry));
    // v = 1: k 10, 12, 14, 11 -> 100 + 300 + 500 + 200; v = 2: k 11, 10, 13, 10.
    CHECK(rows_of(captured, {"v", "s", "c"}) ==
          std::set<std::vector<std::int64_t>>{{1, 1100, 4}, {2, 800, 4}});
}

TEST_CASE("e2e lazy: a TimeFrame query reads only the columns it uses", "[e2e][lazy][timeframe]") {
    const auto minutes = [](std::vector<std::int64_t> values) {
        Column<ibex::Timestamp> out;
        for (const auto value : values) {
            out.push_back(ibex::Timestamp{value * 60'000'000'000});
        }
        return out;
    };
    const auto ticks = [&](const char* value, const char* other) {
        Table t = make_table({{"k", {1, 2, 1, 2}}});
        t.add_column("ts", minutes({3, 0, 1, 2}));
        t.add_column(value, Column<std::int64_t>{1, 2, 3, 4});
        t.add_column(other, Column<std::int64_t>{9, 9, 9, 9});
        t.add_column(std::string("unread_") + value, Column<std::int64_t>{0, 0, 0, 0});
        return t;
    };
    struct Case {
        std::string query;  // of `t` (k, ts, v, w) and `q` (k, ts, x, y)
        std::vector<std::int64_t> s;
        std::set<std::string> read;
        std::set<std::string> read_right = {};
    };
    // In time order the rows are v = 2, 3, 4, 1 of k = 2, 1, 2, 1.
    const std::vector<Case> cases{
        {"as_timeframe(t, ts)[select { s = v }]", {2, 3, 4, 1}, {"ts", "v"}},
        {"t[index { k, ts }][select { s = v }]", {3, 1, 2, 4}, {"k", "ts", "v"}},
        {"as_timeframe(t, ts)[window 2m, select { s = rolling_sum(v) }]",
         {2, 5, 7, 5},
         {"ts", "v"}},
        {"as_timeframe(t, ts)[window 2m, update { s = rolling_sum(v) }][select { s }]",
         {2, 5, 7, 5},
         {"ts", "v"}},
        // The field takes the name of a column it does not read.
        {"as_timeframe(t, ts)[window 2m, update { w = rolling_sum(v) }][select { s = w }]",
         {2, 5, 7, 5},
         {"ts", "v"}},
        {"as_timeframe(t, ts)[update { s = rolling_sum(v, 2m) }][select { s }]",
         {2, 5, 7, 5},
         {"ts", "v"}},
        {"as_timeframe(t, ts)[rename { at = ts }][window 2m, update { s = rolling_sum(v) }]"
         "[select { s }]",
         {2, 5, 7, 5},
         {"ts", "v"}},
        {"t[index { k, ts }, window 2m, select { s = rolling_sum(v) }, by k]",
         {3, 1, 2, 4},
         {"k", "ts", "v"}},
        {"as_timeframe(t, ts)[resample 2m, select { s = sum(v) }]", {5, 5}, {"ts", "v"}},
        {"as_timeframe(t, ts)[resample 2m, select { s = sum(v) + 1 }]", {6, 6}, {"ts", "v"}},
        {"as_timeframe(t, ts)[resample 2m, select { s = count() }]", {2, 2}, {"ts"}},
        {"(as_timeframe(t, ts) asof join as_timeframe(q, ts) on { k, ts })[select { s = v + x }]",
         {4, 6, 8, 2},
         {"k", "ts", "v"},
         {"k", "ts", "x"}},
        {"(as_timeframe(t, ts) asof join as_timeframe(q[select { ts, x }], ts) on ts)"
         "[window 2m, select { s = rolling_sum(x) }]",
         {2, 5, 7, 5},
         {"ts"},
         {"ts", "x"}},
        {"as_timeframe(t join q[select { v = x }] on v, ts)"
         "[window 2m, select { s = rolling_sum(v) }]",
         {2, 5, 7, 5},
         {"ts", "v"},
         {"x"}},
    };
    for (const auto& test : cases) {
        INFO(test.query);
        ExternRegistry registry;
        const auto left = std::make_shared<std::set<std::string>>();
        const auto right = std::make_shared<std::set<std::string>>();
        register_live_source(registry, "read_t", std::make_shared<Table>(ticks("v", "w")), nullptr,
                             left);
        register_live_source(registry, "read_q", std::make_shared<Table>(ticks("x", "y")), nullptr,
                             right);
        ibex::repl::ReplSession session(ibex::repl::ReplConfig{}, registry);
        REQUIRE(session
                    .execute("extern fn read_t() -> DataFrame from \"x.hpp\";\n"
                             "extern fn read_q() -> DataFrame from \"x.hpp\";\n"
                             "let t = read_t();\nlet q = read_q();")
                    .ok);
        const auto result = session.execute(test.query + ";");
        INFO(result.error);
        CHECK(i64(table_of(result), "s") == test.s);
        CHECK(*left == test.read);
        CHECK(*right == test.read_right);
    }
}

TEST_CASE("e2e lazy: a shared TimeFrame keeps the time index no reader names",
          "[e2e][lazy][timeframe]") {
    // `bars` is read twice, so it is materialized once, cut down to what the
    // readers name: neither names `ts`, which their windows measure on.
    Table ticks = make_table({{"v", {1, 2, 3}}, {"unread", {0, 0, 0}}});
    ticks.add_column("ts",
                     Column<ibex::Timestamp>{ibex::Timestamp{0}, ibex::Timestamp{60'000'000'000},
                                             ibex::Timestamp{120'000'000'000}});
    for (const std::string bars :
         {"as_timeframe(t, ts)[resample 1m, select { v = sum(v), w = count() }]",
          "(as_timeframe(t, ts) asof join as_timeframe(t[select { ts, w = v }], ts) on ts)"}) {
        for (const std::string window :
             {"update { s = rolling_sum(v, 5m) }", "window 5m, update { s = rolling_sum(v) }"}) {
            INFO(bars << " " << window);
            const std::string script =
                "extern fn read_t() -> DataFrame from \"x.hpp\";\n"
                "extern fn capture(df: DataFrame) -> Int from \"x.hpp\";\n"
                "let t = read_t();\nlet bars = " +
                bars + ";\nlet a = bars[" + window +
                "][select { s, v }];\n"
                "let b = bars[update { r = rolling_sum(v, 1m) }][select { r, v }];\n"
                "let c = a join b on v;\ncapture(c);\nc;\n";
            const Table out = run_lazy_script(script.c_str(), {{"read_t", ticks}});
            CHECK(rows_of(out, {"v", "s", "r"}) ==
                  std::set<std::vector<std::int64_t>>{{1, 1, 1}, {2, 3, 2}, {3, 6, 3}});
        }
    }
}

// A lazy source anywhere sends the script to the whole-script planner, which has
// no node for a fitted model: every accessor was an unknown function there.
TEST_CASE("e2e lazy: a script with a lazy source reads its fitted model", "[e2e][lazy][model]") {
    const auto source = [] {
        Table t;
        t.add_column("x", Column<double>{1.0, 2.0, 3.0, 4.0});
        t.add_column("y", Column<double>{3.0, 5.0, 7.0, 9.0});
        return t;
    };
    const auto run = [&](const std::string& tail) {
        const std::string script =
            "extern fn read_t() -> DataFrame<{ x: Float64, y: Float64 }> from \"t.hpp\";\n"
            "extern fn capture(df: DataFrame) -> Int from \"t.hpp\";\n"
            "let t = read_t();\n"
            "let m = t[model { y ~ x }];\n" +
            tail;
        return run_lazy_script(script.c_str(), {{"read_t", source()}});
    };
    const auto column = [](const Table& t, const char* name) -> const Column<double>& {
        return std::get<Column<double>>(*t.find(name));
    };

    for (const char* accessor : {"model_coef", "coef", "model_summary", "summary"}) {
        CAPTURE(accessor);
        const Table out = run("let c = " + std::string(accessor) + "(m);\ncapture(c);\nt;");
        REQUIRE(out.rows() == 2);
        CHECK(column(out, "estimate")[0] == Catch::Approx(1.0));
        CHECK(column(out, "estimate")[1] == Catch::Approx(2.0));
    }
    const Table scored = run("let p = model_predict(m, t);\ncapture(p);\nt;");
    REQUIRE(scored.rows() == 4);
    CHECK(column(scored, "prediction")[3] == Catch::Approx(9.0));
    const Table fit = run("let q = model_r_squared(m);\ncapture(t[update { q = q }]);\nt;");
    CHECK(column(fit, "q")[0] == Catch::Approx(1.0));
}
