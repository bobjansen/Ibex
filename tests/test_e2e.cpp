// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

/// Comprehensive end-to-end tests: source text -> parse -> lower -> interpret.
///
/// These tests exercise the full pipeline in a single step, ensuring that the
/// parser, lowerer, and interpreter all agree on the semantics of each query.
#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/format.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/parser/scalar_bindings.hpp>
#include <ibex/repl/repl.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/interrupt.hpp>
#include <ibex/runtime/ops.hpp>
#include <ibex/runtime/pipeline.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <catch2/catch_approx.hpp>
#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "physical_plan.hpp"
#include "pipeline_executor_internal.hpp"

namespace {

using namespace ibex;

// --- Helpers -----------------------------------------------------------------

auto col_i64(const runtime::Table& t, const std::string& name) -> std::vector<std::int64_t> {
    const auto* col = t.find(name);
    REQUIRE(col != nullptr);
    const auto* values = std::get_if<Column<std::int64_t>>(col);
    REQUIRE(values != nullptr);
    return {values->begin(), values->end()};
}

auto col_dbl(const runtime::Table& t, const std::string& name) -> std::vector<double> {
    const auto* col = t.find(name);
    REQUIRE(col != nullptr);
    const auto* values = std::get_if<Column<double>>(col);
    REQUIRE(values != nullptr);
    return {values->begin(), values->end()};
}

auto col_str(const runtime::Table& t, const std::string& name) -> std::vector<std::string> {
    const auto* col = t.find(name);
    REQUIRE(col != nullptr);
    std::vector<std::string> out;
    if (const auto* values = std::get_if<Column<std::string>>(col)) {
        for (const auto& v : *values) {
            out.emplace_back(v);
        }
    } else if (const auto* cat = std::get_if<Column<Categorical>>(col)) {
        for (std::size_t i = 0; i < cat->size(); ++i) {
            out.emplace_back((*cat)[i]);
        }
    } else {
        FAIL("Column '" << name << "' is neither string nor categorical");
    }
    return out;
}

auto run(std::string_view src, const runtime::TableRegistry& tables,
         const runtime::ScalarRegistry* scalars = nullptr,
         const runtime::ExternRegistry* externs = nullptr) -> runtime::Table {
    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    auto result = runtime::interpret(*lowered.value(), tables, scalars, externs);
    INFO((result.has_value() ? std::string{} : result.error()));
    REQUIRE(result.has_value());
    return std::move(*result);
}

auto run_error(std::string_view src, const runtime::TableRegistry& tables) -> std::string {
    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    auto result = runtime::interpret(*lowered.value(), tables, nullptr, nullptr);
    REQUIRE_FALSE(result.has_value());
    return result.error();
}

auto make_trades() -> runtime::TableRegistry {
    runtime::Table t;
    t.add_column("price", Column<std::int64_t>{10, 20, 30, 40, 50});
    t.add_column("qty", Column<std::int64_t>{5, 3, 8, 2, 1});
    t.add_column("symbol", Column<std::string>{"AAPL", "GOOG", "AAPL", "GOOG", "AAPL"});
    runtime::TableRegistry reg;
    reg.emplace("trades", std::move(t));
    return reg;
}

// Run a program with the Phase 1 pipeline path enabled at a small morsel grain,
// so an eligible chain is partitioned into several ranges.
//
// `threads == 1` keeps the pipeline on its serial morsel chain; anything larger
// drops the grain-size threshold to 0 so even a tiny test table fans out across
// worker threads and comes back through the ordered merger.
auto run_parallel(std::string_view src, const runtime::TableRegistry& tables, std::size_t grain,
                  std::size_t threads = 1, runtime::ParallelPipelineStats* stats = nullptr)
    -> runtime::Table {
    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    runtime::ExecutionContext exec;
    exec.parallel_grain = grain;
    exec.parallel_threads = threads;
    exec.parallel_min_rows = threads > 1 ? 0 : exec.parallel_min_rows;
    exec.parallel_stats = stats;
    auto result = runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
    INFO((result.has_value() ? std::string{} : result.error()));
    REQUIRE(result.has_value());
    return std::move(*result);
}

// Run on worker threads and fail if the pipeline quietly fell back to serial.
// Without this the whole worker-path suite could pass while testing nothing.
auto run_on_workers(std::string_view src, const runtime::TableRegistry& tables, std::size_t grain,
                    std::size_t threads) -> runtime::Table {
    runtime::ParallelPipelineStats stats;
    auto table = run_parallel(src, tables, grain, threads, &stats);
    REQUIRE(stats.parallel_pipelines.load() == 1);
    REQUIRE(stats.serial_pipelines.load() == 0);
    return table;
}

// Byte-for-byte table equality: schema, row count, values, validity, and
// order-sensitive metadata. This is the serial-morsel parity contract: the
// partitioned path must not let per-morsel handling change table properties.
void require_tables_equal(const runtime::Table& a, const runtime::Table& b) {
    REQUIRE(a.columns.size() == b.columns.size());
    REQUIRE(a.rows() == b.rows());
    REQUIRE(a.logical_rows == b.logical_rows);
    REQUIRE(a.time_index() == b.time_index());
    REQUIRE(a.ordering().has_value() == b.ordering().has_value());
    if (a.ordering().has_value()) {
        REQUIRE(a.ordering()->size() == b.ordering()->size());
        for (std::size_t key = 0; key < a.ordering()->size(); ++key) {
            REQUIRE((*a.ordering())[key].name == (*b.ordering())[key].name);
            REQUIRE((*a.ordering())[key].ascending == (*b.ordering())[key].ascending);
        }
    }
    for (std::size_t c = 0; c < a.columns.size(); ++c) {
        REQUIRE(a.columns[c].name == b.columns[c].name);
        const auto& av = *a.columns[c].column;
        const auto& bv = *b.columns[c].column;
        REQUIRE(av.index() == bv.index());
        std::visit(
            [&](const auto& lhs) {
                using Col = std::decay_t<decltype(lhs)>;
                const auto& rhs = std::get<Col>(bv);
                REQUIRE(lhs.size() == rhs.size());
                for (std::size_t i = 0; i < lhs.size(); ++i) {
                    REQUIRE(lhs[i] == rhs[i]);
                }
            },
            av);
        REQUIRE(a.columns[c].validity.has_value() == b.columns[c].validity.has_value());
        if (a.columns[c].validity.has_value()) {
            const auto& av2 = *a.columns[c].validity;
            const auto& bv2 = *b.columns[c].validity;
            REQUIRE(av2.size() == bv2.size());
            for (std::size_t i = 0; i < av2.size(); ++i) {
                REQUIRE(av2[i] == bv2[i]);
            }
        }
    }
}

}  // namespace

// --- Grouping ----------------------------------------------------------------

TEST_CASE("E2E: group-by on two integer keys packs into one composite key", "[e2e][aggregate]") {
    // Two int keys route to the packed-u128 fast path (process_rows_int_pair)
    // instead of the generic boxed-Key path. The grouping and the two-column key
    // reconstruction on output must match exactly. Keys (a, b) with (1,10),
    // (2,20) and (1,20) present -- note (1,10) and (1,20) share `a` and (2,20)
    // and (1,20) share `b`, so a per-key collision would merge groups wrongly.
    runtime::Table t;
    t.add_column("a", Column<std::int64_t>{1, 1, 2, 2, 1});
    t.add_column("b", Column<std::int64_t>{10, 10, 20, 20, 20});
    t.add_column("v", Column<double>{1.0, 2.0, 3.0, 4.0, 5.0});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));

    auto out = run("t[select { s = sum(v) }, by { a, b }];", tables);
    REQUIRE(out.rows() == 3);
    // First-seen group order: (1,10), (2,20), (1,20).
    CHECK(col_i64(out, "a") == std::vector<std::int64_t>{1, 2, 1});
    CHECK(col_i64(out, "b") == std::vector<std::int64_t>{10, 20, 20});
    CHECK(col_dbl(out, "s") == std::vector<double>{3.0, 7.0, 5.0});
}

// --- Basic filter ------------------------------------------------------------

TEST_CASE("E2E: filter with greater-than", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter price > 25];", tables);

    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{30, 40, 50});
}

TEST_CASE("E2E: schema ascription passes a conforming table through", "[e2e][ascribe]") {
    auto out =
        run("Table { a = [1, 2], b = [1.5, 2.5] } as DataFrame<{ a: Int64, b: Float64 }>;", {});
    CHECK(col_i64(out, "a") == std::vector<std::int64_t>{1, 2});
    CHECK(col_dbl(out, "b") == std::vector<double>{1.5, 2.5});
}

TEST_CASE("E2E: schema ascription narrows to the listed columns", "[e2e][ascribe]") {
    // SPEC.md 3.6: extras are allowed in the input but not kept -- a column the
    // type system cannot let you name is not printed or carried either.
    auto tables = make_trades();
    auto out = run("trades as DataFrame<{ price: Int64 }>;", tables);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{10, 20, 30, 40, 50});
    CHECK(out.find("symbol") == nullptr);
    CHECK(out.columns.size() == 1);
    // No fields asserts nothing and narrows nothing.
    auto all = run("trades as DataFrame;", tables);
    CHECK(all.find("symbol") != nullptr);
}

TEST_CASE("E2E: a typed let checks and narrows like an ascription", "[e2e][ascribe]") {
    // The whole-script lowering used to drop the annotation: a missing column
    // ran, and every column came through.
    auto tables = make_trades();
    auto out = run("let t: DataFrame<{ price: Int64 }> = trades;\nt;", tables);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{10, 20, 30, 40, 50});
    CHECK(out.columns.size() == 1);
    auto err = run_error("let t: DataFrame<{ salary: Int64 }> = trades;\nt;", tables);
    CHECK(err.find("missing column 'salary'") != std::string::npos);
}

TEST_CASE("E2E: an inlined function checks its parameter schemas", "[e2e][ascribe][udf]") {
    // The statement path checked these at call time; the whole-script lowering
    // inlined the call without any check. Extras still pass through.
    auto tables = make_trades();
    // A registry table's schema is unknown statically: the check runs on the data.
    auto err = run_error(
        "fn pay(t: DataFrame<{ salary: Int64 }>) -> DataFrame { t; }\npay(trades);", tables);
    CHECK(err.find("missing column 'salary'") != std::string::npos);
    auto ok = run("fn px(t: DataFrame<{ price: Int64 }>) -> DataFrame { t; }\npx(trades);", tables);
    CHECK(ok.find("symbol") != nullptr);
    // A statically known argument is rejected while lowering, naming the parameter.
    auto parsed = parser::parse(
        "fn pay(t: DataFrame<{ salary: Int64 }>) -> DataFrame { t; }\npay(Table { a = [1] });");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE_FALSE(lowered.has_value());
    CHECK(lowered.error().message.find("pay: parameter 't'") != std::string::npos);
}

TEST_CASE("E2E: a declared extern return schema narrows the call's result", "[e2e][ascribe]") {
    auto tables = make_trades();
    runtime::ExternRegistry registry;
    registry.register_table(
        "get_trades",
        [&tables](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            return runtime::ExternValue{tables.at("trades")};
        });
    // The reader yields price and symbol; the declaration names price only.
    auto out =
        run("extern fn get_trades() -> DataFrame<{ price: Int64 }> from \"fake.hpp\";\n"
            "get_trades();",
            {}, nullptr, &registry);
    CHECK(out.columns.size() == 1);
    CHECK(out.find("price") != nullptr);
    // `*` does not keep the rest either; a bare `DataFrame` keeps everything.
    auto open =
        run("extern fn get_trades() -> DataFrame<{ price: Int64, * }> from \"fake.hpp\";\n"
            "get_trades();",
            {}, nullptr, &registry);
    CHECK(open.columns.size() == 1);
    auto bare = run("extern fn get_trades() -> DataFrame from \"fake.hpp\";\nget_trades();", {},
                    nullptr, &registry);
    CHECK(bare.find("symbol") != nullptr);
}

TEST_CASE("E2E: a declared return schema narrows a function's result", "[e2e][ascribe][udf]") {
    auto tables = make_trades();
    auto out = run("fn prices(t: DataFrame) -> DataFrame<{ price: Int64 }> { t; }\nprices(trades);",
                   tables);
    CHECK(out.columns.size() == 1);
    CHECK(out.find("price") != nullptr);
    // A bare `-> DataFrame` returns every column; a parameter schema keeps the
    // caller's extras.
    auto all =
        run("fn keep(t: DataFrame<{ price: Int64 }>) -> DataFrame { t; }\nkeep(trades);", tables);
    CHECK(all.find("symbol") != nullptr);
}

// Over a source with an unknown static schema (a registry table), the
// ascription check is deferred to the runtime validation.
TEST_CASE("E2E: schema ascription rejects a missing column at run time", "[e2e][ascribe]") {
    auto tables = make_trades();
    auto err = run_error("trades as DataFrame<{ salary: Int64 }>;", tables);
    CHECK(err.find("missing column 'salary'") != std::string::npos);
}

TEST_CASE("E2E: schema ascription rejects a wrong-type column at run time", "[e2e][ascribe]") {
    auto tables = make_trades();
    auto err = run_error("trades as DataFrame<{ price: Float64 }>;", tables);
    CHECK(err.find("wrong type") != std::string::npos);
}

TEST_CASE("E2E: scalar UDF is inlined in a select expression", "[e2e][udf]") {
    auto out =
        run("fn adjust(p: Float64) -> Float64 { p * 1.01; }\n"
            "Table { price = [100.0, 200.0] }[select { adj = adjust(price) }];",
            {});
    CHECK(col_dbl(out, "adj") == std::vector<double>{101.0, 202.0});
}

TEST_CASE("E2E: scalar UDF inside an aggregate argument", "[e2e][udf]") {
    auto out =
        run("fn adjust(p: Float64) -> Float64 { p * 1.01; }\n"
            "Table { sym = [\"A\", \"A\", \"B\"], price = [100.0, 200.0, 50.0] }"
            "[select { sym, avg_adj = mean(adjust(price)) }, by sym, order { sym asc }];",
            {});
    // group A: mean(101, 202) = 151.5; group B: 50.5
    CHECK(col_dbl(out, "avg_adj") == std::vector<double>{151.5, 50.5});
}

TEST_CASE("E2E: aggregate UDF inferred from Series<T> params", "[e2e][udf]") {
    auto out =
        run("fn weighted_mean(p: Series<Float64>, w: Series<Float64>) -> Float64 {\n"
            "  sum(p * w) / sum(w);\n"
            "}\n"
            "Table { price = [1.0, 2.0, 3.0], qty = [0.1, 0.2, 0.7] }"
            "[select { wavg = weighted_mean(price, qty) }];",
            {});
    const auto wavg = col_dbl(out, "wavg");
    REQUIRE(wavg.size() == 1);
    CHECK(wavg[0] == Catch::Approx(2.6));
}

TEST_CASE("E2E: aggregate UDF with by groups", "[e2e][udf]") {
    auto out =
        run("fn weighted_mean(p: Series<Float64>, w: Series<Float64>) -> Float64 {\n"
            "  sum(p * w) / sum(w);\n"
            "}\n"
            "Table { sym = [\"A\", \"A\", \"B\", \"B\"],\n"
            "        price = [1.0, 2.0, 3.0, 4.0],\n"
            "        qty = [1.0, 3.0, 2.0, 8.0] }"
            "[select { wavg = weighted_mean(price, qty) }, by sym, order { sym asc }];",
            {});
    const auto wavg = col_dbl(out, "wavg");
    REQUIRE(wavg.size() == 2);
    CHECK(wavg[0] == Catch::Approx(1.75));
    CHECK(wavg[1] == Catch::Approx(3.8));
}

TEST_CASE("E2E: scalar UDF with let bindings inlines", "[e2e][udf]") {
    auto out =
        run("fn norm_price(p: Float64, base: Float64) -> Float64 {\n"
            "  let diff = p - base;\n"
            "  let scale = 100.0;\n"
            "  diff * scale;\n"
            "}\n"
            "Table { price = [101.0, 102.0, 99.0] }"
            "[select { delta = norm_price(price, 100.0) }];",
            {});
    const auto delta = col_dbl(out, "delta");
    REQUIRE(delta.size() == 3);
    CHECK(delta[0] == Catch::Approx(100.0));
    CHECK(delta[1] == Catch::Approx(200.0));
    CHECK(delta[2] == Catch::Approx(-100.0));
}

TEST_CASE("E2E: aggregate UDF with let-folded body computes per group", "[e2e][udf]") {
    auto out =
        run("fn wm_pct(p: Series<Float64>, w: Series<Float64>) -> Float64 {\n"
            "  let num = sum(p * w);\n"
            "  let den = sum(w);\n"
            "  100.0 * num / den;\n"
            "}\n"
            "Table { sym = [\"A\", \"A\", \"B\", \"B\"],\n"
            "        price = [1.0, 2.0, 3.0, 4.0],\n"
            "        qty = [1.0, 3.0, 2.0, 8.0] }"
            "[select { wp = wm_pct(price, qty) }, by sym, order { sym asc }];",
            {});
    const auto wp = col_dbl(out, "wp");
    REQUIRE(wp.size() == 2);
    CHECK(wp[0] == Catch::Approx(175.0));  // A: 100 * 7 / 4
    CHECK(wp[1] == Catch::Approx(380.0));  // B: 100 * 38 / 10
}

TEST_CASE("E2E: timestamp accessors year/month/day/hour/minute/second", "[e2e][time]") {
    auto out =
        run("Table { ts = [ts\"2024-01-15T03:04:05\", ts\"2024-07-04T12:30:45\"] }"
            "[select { y = year(ts), mo = month(ts), d = day(ts),"
            "          h = hour(ts), mi = minute(ts), s = second(ts) }];",
            {});
    const auto y = col_i64(out, "y");
    const auto mo = col_i64(out, "mo");
    const auto d = col_i64(out, "d");
    const auto h = col_i64(out, "h");
    const auto mi = col_i64(out, "mi");
    const auto s = col_i64(out, "s");
    REQUIRE(y.size() == 2);
    CHECK(y == std::vector<std::int64_t>{2024, 2024});
    CHECK(mo == std::vector<std::int64_t>{1, 7});
    CHECK(d == std::vector<std::int64_t>{15, 4});
    CHECK(h == std::vector<std::int64_t>{3, 12});
    CHECK(mi == std::vector<std::int64_t>{4, 30});
    CHECK(s == std::vector<std::int64_t>{5, 45});
}

TEST_CASE("E2E: date/timestamp literal broadcast into a field", "[e2e][time]") {
    // A literal field is typed by `infer_expr_type`, which allocates the output
    // column before the per-row loop fills it. Its Literal arm used to fall
    // through to String for anything that was not Int/Double/Bool, so a
    // `date"..."`/`ts"..."` broadcast allocated a String column and then tripped
    // eval_expr_column's invariant on the Date/Timestamp value it was handed.
    runtime::Table t;
    t.add_column("v", Column<std::int64_t>{1, 2});
    runtime::TableRegistry tables;
    tables.emplace("data", std::move(t));

    auto out =
        run("data[update { d = date\"2024-01-15\", ts = ts\"2024-01-15T03:04:05\" }]"
            "[select { v, y = year(d), mo = month(d), h = hour(ts) }];",
            tables);
    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "y") == std::vector<std::int64_t>{2024, 2024});
    CHECK(col_i64(out, "mo") == std::vector<std::int64_t>{1, 1});
    CHECK(col_i64(out, "h") == std::vector<std::int64_t>{3, 3});

    // The broadcast column keeps its type, rather than becoming text.
    auto typed = run("data[update { d = date\"2024-01-15\" }];", tables);
    const auto* day = typed.find("d");
    REQUIRE(day != nullptr);
    CHECK(std::get_if<Column<Date>>(day) != nullptr);
}

TEST_CASE("E2E: Date() truncates a Timestamp to its UTC day", "[e2e][time][cast]") {
    auto out =
        run("Table { ts = [ts\"2024-01-15T00:00:00\", ts\"2024-01-15T23:59:59\","
            "              ts\"2024-01-16T00:00:00\", ts\"1969-12-31T23:00:00\"] }"
            "[select { d = Date(ts), y = year(Date(ts)), mo = month(Date(ts)),"
            "          dy = day(Date(ts)) }];",
            {});
    REQUIRE(out.rows() == 4);
    const auto* col = out.find("d");
    REQUIRE(col != nullptr);
    const auto* days = std::get_if<Column<Date>>(col);
    REQUIRE(days != nullptr);
    // The first two instants are the same day; the third is the next day. The
    // last is before the epoch, where a truncating division would round *up*
    // to 1970-01-01 -- the cast floors, so it stays on 1969-12-31.
    CHECK((*days)[0] == (*days)[1]);
    CHECK((*days)[2].days == (*days)[0].days + 1);
    CHECK((*days)[3].days == -1);
    CHECK(col_i64(out, "y") == std::vector<std::int64_t>{2024, 2024, 2024, 1969});
    CHECK(col_i64(out, "mo") == std::vector<std::int64_t>{1, 1, 1, 12});
    CHECK(col_i64(out, "dy") == std::vector<std::int64_t>{15, 15, 16, 31});
}

TEST_CASE("E2E: Date() groups an instant column by day", "[e2e][time][cast][groupby]") {
    auto out =
        run("Table { ts = [ts\"2024-01-15T01:00:00\", ts\"2024-01-15T22:00:00\","
            "              ts\"2024-01-16T05:00:00\"],"
            "        v = [1.0, 3.0, 5.0] }"
            "[select { n = count(), total = sum(v) }, by { d = Date(ts) }, order { d asc }];",
            {});
    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "n") == std::vector<std::int64_t>{2, 1});
    CHECK(col_dbl(out, "total")[0] == Catch::Approx(4.0));
    CHECK(col_dbl(out, "total")[1] == Catch::Approx(5.0));
}

TEST_CASE("E2E: Date() is identity on a Date and rejects other types", "[e2e][time][cast]") {
    auto out = run("Table { d = [date\"2024-03-01\"] }[select { same = Date(d) }];", {});
    REQUIRE(out.rows() == 1);
    const auto* col = out.find("same");
    REQUIRE(col != nullptr);
    const auto* days = std::get_if<Column<Date>>(col);
    REQUIRE(days != nullptr);
    CHECK((*days)[0] == Date{static_cast<std::int32_t>(std::chrono::sys_days{
                            std::chrono::year{2024} / std::chrono::month{3} / std::chrono::day{1}}
                                                           .time_since_epoch()
                                                           .count())});

    // An Int64 is days since the epoch; a Float64 or String has no meaning here.
    auto from_days = run("Table { n = [19783] }[select { d = Date(n) }];", {});
    REQUIRE(from_days.rows() == 1);
    CHECK(std::get_if<Column<Date>>(from_days.find("d")) != nullptr);

    CHECK(run_error("Table { s = [\"2024-01-15\"] }[select { d = Date(s) }];", {})
              .find("cannot cast to Date") != std::string::npos);
    CHECK(
        run_error("Table { f = [1.5] }[select { d = Date(f) }];", {}).find("cannot cast to Date") !=
        std::string::npos);
}

TEST_CASE("E2E: String() formats any value as it prints", "[e2e][cast][string]") {
    auto out =
        run("Table { n = [8, 16], x = [1.5, 2.0], d = [date\"2024-01-15\", date\"2024-02-01\"] }"
            "[select { cores = String(n), label = `${n}c`, xs = String(x), ds = String(d),"
            "          same = String(String(n)) }];",
            {});
    REQUIRE(out.rows() == 2);
    CHECK(col_str(out, "cores") == std::vector<std::string>{"8", "16"});
    CHECK(col_str(out, "label") == std::vector<std::string>{"8c", "16c"});
    CHECK(col_str(out, "xs") == std::vector<std::string>{"1.5", "2"});
    CHECK(col_str(out, "ds") == std::vector<std::string>{"2024-01-15", "2024-02-01"});
    CHECK(col_str(out, "same") == std::vector<std::string>{"8", "16"});

    // As a group key: the pivot label the AWS analysis needed.
    auto keyed =
        run("Table { n = [1, 8, 8] }[select { k = count() }, by { at = String(n) },"
            " order { at asc }];",
            {});
    CHECK(col_str(keyed, "at") == std::vector<std::string>{"1", "8"});
    CHECK(col_i64(keyed, "k") == std::vector<std::int64_t>{1, 2});
}

TEST_CASE("E2E: String() of null is null", "[e2e][cast][string][nulls]") {
    auto out =
        run("Table { s = [\"a\", \"b\"] }"
            "[update { v = case { s == \"a\" => 1, else => NULL } }]"
            "[select { t = String(v) }][select { missing = t is null }];",
            {});
    REQUIRE(out.rows() == 2);
    const auto* missing = std::get_if<Column<bool>>(out.find("missing"));
    REQUIRE(missing != nullptr);
    CHECK_FALSE((*missing)[0]);
    CHECK((*missing)[1]);
}

TEST_CASE("E2E: is null takes any expression and sees a null scalar", "[e2e][nulls]") {
    runtime::ScalarRegistry scalars;
    scalars.insert_or_assign("n", runtime::ScalarValue{ibex::NullScalar{ibex::ScalarKind::Int}});
    scalars.insert_or_assign("k", runtime::ScalarValue{std::int64_t{5}});
    const char* frame = "Table { a = [1, 2] }[update { v = case { a > 1 => 10, else => NULL } }]";

    auto out = run(std::string(frame) +
                       "[select { e = (v + 1) is null, s = String(v) is null, nn = n is null,"
                       "          kn = k is null }];",
                   {}, &scalars);
    auto bools = [&](const char* name) {
        const auto* col = std::get_if<Column<bool>>(out.find(name));
        REQUIRE(col != nullptr);
        return std::vector<bool>{(*col)[0], (*col)[1]};
    };
    CHECK(bools("e") == std::vector<bool>{true, false});
    CHECK(bools("s") == std::vector<bool>{true, false});
    // A null scalar binding is null on every row; it used to read as valid.
    CHECK(bools("nn") == std::vector<bool>{true, true});
    CHECK(bools("kn") == std::vector<bool>{false, false});

    CHECK(run(std::string(frame) + "[filter n is null];", {}, &scalars).rows() == 2);
    CHECK(run(std::string(frame) + "[filter (v * 2) is not null];", {}, &scalars).rows() == 1);
}

TEST_CASE("E2E: a cast of NULL is a typed null", "[e2e][nulls][cast]") {
    auto out =
        run("Table { a = [1, 2] }[update { i = Int64(NULL), f = Float64(NULL),"
            " d = Date(NULL), s = String(NULL), m = Decimal(NULL, 10, 2),"
            " pick = case { a > 1 => a, else => Int64(NULL) } }];",
            {});
    REQUIRE(out.rows() == 2);
    CHECK(std::get_if<Column<std::int64_t>>(out.find("i")) != nullptr);
    CHECK(std::get_if<Column<double>>(out.find("f")) != nullptr);
    CHECK(std::get_if<Column<Date>>(out.find("d")) != nullptr);
    CHECK(std::get_if<Column<std::string>>(out.find("s")) != nullptr);
    CHECK(std::get_if<Column<Decimal>>(out.find("m")) != nullptr);
    for (const char* name : {"i", "f", "d", "s", "m"}) {
        const auto* entry = out.find_entry(name);
        REQUIRE(entry != nullptr);
        REQUIRE(entry->validity.has_value());
        CHECK_FALSE((*entry->validity)[0]);
        CHECK_FALSE((*entry->validity)[1]);
    }
    const auto* pick = out.find_entry("pick");
    REQUIRE(pick != nullptr);
    REQUIRE(pick->validity.has_value());
    CHECK_FALSE((*pick->validity)[0]);
    CHECK((*pick->validity)[1]);
}

TEST_CASE("E2E: a null scalar broadcast into a column is an all-null column", "[e2e][nulls]") {
    runtime::ScalarRegistry scalars;
    scalars.insert_or_assign("n", runtime::ScalarValue{ibex::NullScalar{ibex::ScalarKind::Int}});
    // Used to trip an internal invariant and abort.
    auto out = run("Table { a = [1, 2] }[update { y = n }];", {}, &scalars);
    const auto* entry = out.find_entry("y");
    REQUIRE(entry != nullptr);
    REQUIRE(entry->validity.has_value());
    CHECK_FALSE((*entry->validity)[0]);
    CHECK_FALSE((*entry->validity)[1]);
}

TEST_CASE("E2E: hour() inside computed group key", "[e2e][time][groupby]") {
    auto out =
        run("Table { ts = [ts\"2024-01-01T09:15:00\", ts\"2024-01-01T09:45:00\","
            "              ts\"2024-01-01T10:05:00\"],"
            "        v = [1.0, 3.0, 5.0] }"
            "[select { n = count(), avg_v = mean(v) },"
            " by { h = hour(ts) }, order { h asc }];",
            {});
    REQUIRE(col_i64(out, "h").size() == 2);
    CHECK(col_i64(out, "h") == std::vector<std::int64_t>{9, 10});
    CHECK(col_dbl(out, "avg_v")[0] == Catch::Approx(2.0));
    CHECK(col_dbl(out, "avg_v")[1] == Catch::Approx(5.0));
}

TEST_CASE("E2E: computed group key from arithmetic expression", "[e2e][groupby]") {
    auto out =
        run("Table { x = [1, 1, 2, 2, 3, 3], y = [10.0, 20.0, 30.0, 40.0, 50.0, 60.0] }"
            "[select { avg_y = mean(y) }, by { bucket = x * 10 }, order { bucket asc }];",
            {});
    const auto avg = col_dbl(out, "avg_y");
    REQUIRE(avg.size() == 3);
    CHECK(avg[0] == Catch::Approx(15.0));
    CHECK(avg[1] == Catch::Approx(35.0));
    CHECK(avg[2] == Catch::Approx(55.0));
}

TEST_CASE("E2E: scalar fn wrapping aggregate result in select", "[e2e][udf]") {
    // Inline use: pmax(sum(p*w)/sum(w), 0.0) — the trailing scalar call wraps
    // the aggregate expression and must lower as a post-aggregate update.
    auto out =
        run("Table { sym = [\"A\", \"A\", \"B\", \"B\"],\n"
            "        price = [1.0, 2.0, 3.0, 4.0],\n"
            "        qty = [1.0, 3.0, 2.0, 8.0] }"
            "[select { wavg = pmax(sum(price * qty) / sum(qty), 2.0) },"
            " by sym, order { sym asc }];",
            {});
    const auto wavg = col_dbl(out, "wavg");
    REQUIRE(wavg.size() == 2);
    CHECK(wavg[0] == Catch::Approx(2.0));  // A: max(1.75, 2.0) = 2.0
    CHECK(wavg[1] == Catch::Approx(3.8));  // B: max(3.8, 2.0)  = 3.8
}

TEST_CASE("E2E: aggregate UDF with mixed Series and scalar params", "[e2e][udf]") {
    auto out =
        run("fn wm_floored(p: Series<Float64>, w: Series<Float64>, floor: Float64)"
            " -> Float64 {\n"
            "  pmax(sum(p * w) / sum(w), floor);\n"
            "}\n"
            "Table { sym = [\"A\", \"A\", \"B\", \"B\"],\n"
            "        price = [1.0, 2.0, 3.0, 4.0],\n"
            "        qty = [1.0, 3.0, 2.0, 8.0] }"
            "[select { wf = wm_floored(price, qty, 2.0) },"
            " by sym, order { sym asc }];",
            {});
    const auto wf = col_dbl(out, "wf");
    REQUIRE(wf.size() == 2);
    CHECK(wf[0] == Catch::Approx(2.0));
    CHECK(wf[1] == Catch::Approx(3.8));
}

TEST_CASE("E2E: update + by broadcasts a compound aggregate expression", "[e2e][update_by]") {
    auto out =
        run("Table { sym = [\"A\", \"A\", \"B\", \"B\"],\n"
            "        price = [1.0, 2.0, 3.0, 4.0],\n"
            "        qty = [1.0, 3.0, 2.0, 8.0] }"
            "[update { wavg = sum(price * qty) / sum(qty) }, by sym, order { sym asc }];",
            {});
    const auto wavg = col_dbl(out, "wavg");
    REQUIRE(wavg.size() == 4);
    // A: (1*1 + 2*3) / (1+3) = 7/4 = 1.75 (broadcast to both A rows)
    CHECK(wavg[0] == Catch::Approx(1.75));
    CHECK(wavg[1] == Catch::Approx(1.75));
    // B: (3*2 + 4*8) / (2+8) = 38/10 = 3.8 (broadcast to both B rows)
    CHECK(wavg[2] == Catch::Approx(3.8));
    CHECK(wavg[3] == Catch::Approx(3.8));
}

TEST_CASE("E2E: aggregate UDF in update + by broadcasts per group", "[e2e][udf][update_by]") {
    auto out =
        run("fn weighted_mean(p: Series<Float64>, w: Series<Float64>) -> Float64 {\n"
            "  sum(p * w) / sum(w);\n"
            "}\n"
            "Table { sym = [\"A\", \"A\", \"B\", \"B\"],\n"
            "        price = [1.0, 2.0, 3.0, 4.0],\n"
            "        qty = [1.0, 3.0, 2.0, 8.0] }"
            "[update { wavg = weighted_mean(price, qty) }, by sym, order { sym asc }];",
            {});
    const auto wavg = col_dbl(out, "wavg");
    REQUIRE(wavg.size() == 4);
    CHECK(wavg[0] == Catch::Approx(1.75));
    CHECK(wavg[1] == Catch::Approx(1.75));
    CHECK(wavg[2] == Catch::Approx(3.8));
    CHECK(wavg[3] == Catch::Approx(3.8));
}

TEST_CASE("E2E: nested scalar UDF calls inline", "[e2e][udf]") {
    auto out =
        run("fn inc(x: Int) -> Int { x + 1; }\n"
            "fn dbl(x: Int) -> Int { x * 2; }\n"
            "Table { a = [1, 2] }[select { y = dbl(inc(a)) }];",
            {});
    CHECK(col_i64(out, "y") == std::vector<std::int64_t>{4, 6});
}

TEST_CASE("E2E: filter with equality", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter price == 20];", tables);

    REQUIRE(out.rows() == 1);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{20});
    CHECK(col_str(out, "symbol") == std::vector<std::string>{"GOOG"});
}

TEST_CASE("E2E: filter with less-than-or-equal", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter price <= 20];", tables);

    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{10, 20});
}

TEST_CASE("E2E: filter with string equality", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter symbol == \"AAPL\"];", tables);

    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{10, 30, 50});
}

TEST_CASE("E2E: filter with AND predicate", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter price > 15 && symbol == \"GOOG\"];", tables);

    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{20, 40});
}

TEST_CASE("E2E: filter with OR predicate", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter price == 10 || price == 50];", tables);

    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{10, 50});
}

// --- Select ------------------------------------------------------------------

TEST_CASE("E2E: select single column", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[select price];", tables);

    REQUIRE(out.columns.size() == 1);
    REQUIRE(out.rows() == 5);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{10, 20, 30, 40, 50});
}

TEST_CASE("E2E: implicit select single column", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[price];", tables);

    REQUIRE(out.columns.size() == 1);
    REQUIRE(out.rows() == 5);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{10, 20, 30, 40, 50});
}

TEST_CASE("E2E: select multiple columns", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[select { price, symbol }];", tables);

    REQUIRE(out.columns.size() == 2);
    CHECK(out.find("price") != nullptr);
    CHECK(out.find("symbol") != nullptr);
    CHECK(out.find("qty") == nullptr);
}

TEST_CASE("E2E: implicit select multiple columns", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[{ price, symbol }];", tables);

    REQUIRE(out.columns.size() == 2);
    CHECK(out.find("price") != nullptr);
    CHECK(out.find("symbol") != nullptr);
    CHECK(out.find("qty") == nullptr);
}

TEST_CASE("E2E: select with computed field", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[select { total = price * qty }];", tables);

    REQUIRE(out.columns.size() == 1);
    CHECK(col_i64(out, "total") == std::vector<std::int64_t>{50, 60, 240, 80, 50});
}

// --- Filter + Select combined ------------------------------------------------

TEST_CASE("E2E: filter then select", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter price > 15, select { symbol, price }];", tables);

    REQUIRE(out.rows() == 4);
    REQUIRE(out.columns.size() == 2);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{20, 30, 40, 50});
}

// --- Update ------------------------------------------------------------------

TEST_CASE("E2E: update adds new column", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[update { total = price * qty }];", tables);

    REQUIRE(out.find("total") != nullptr);
    REQUIRE(out.find("price") != nullptr);
    CHECK(col_i64(out, "total") == std::vector<std::int64_t>{50, 60, 240, 80, 50});
}

TEST_CASE("E2E: update replaces existing column", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[update { price = price + 1 }];", tables);

    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{11, 21, 31, 41, 51});
}

TEST_CASE("E2E: update with subtraction", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[update { price = price - 5 }];", tables);

    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{5, 15, 25, 35, 45});
}

TEST_CASE("E2E: update with multiplication by 2", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[update { doubled = price * 2 }];", tables);

    CHECK(col_i64(out, "doubled") == std::vector<std::int64_t>{20, 40, 60, 80, 100});
}

TEST_CASE("E2E: update with modulo", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[update { rem = price % 15 }];", tables);

    CHECK(col_i64(out, "rem") == std::vector<std::int64_t>{10, 5, 0, 10, 5});
}

// --- Distinct ----------------------------------------------------------------

TEST_CASE("E2E: distinct on single column", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[distinct symbol];", tables);

    CHECK(out.rows() == 2);
    auto symbols = col_str(out, "symbol");
    // Order depends on first-seen - AAPL first, then GOOG.
    CHECK(symbols[0] == "AAPL");
    CHECK(symbols[1] == "GOOG");
}

TEST_CASE("E2E: distinct on multiple columns", "[e2e]") {
    runtime::Table t;
    t.add_column("a", Column<std::int64_t>{1, 1, 2, 2, 1});
    t.add_column("b", Column<std::string>{"X", "X", "Y", "Y", "Y"});
    runtime::TableRegistry tables;
    tables.emplace("data", std::move(t));

    auto out = run("data[distinct { a, b }];", tables);
    CHECK(out.rows() == 3);  // (1,X), (2,Y), (1,Y)
}

// --- Order -------------------------------------------------------------------

TEST_CASE("E2E: order ascending", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[order { price asc }];", tables);

    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{10, 20, 30, 40, 50});
}

TEST_CASE("E2E: order descending", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[order { price desc }];", tables);

    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{50, 40, 30, 20, 10});
}

TEST_CASE("E2E: order by string column", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[order { symbol asc }];", tables);

    auto symbols = col_str(out, "symbol");
    CHECK(symbols[0] == "AAPL");
    CHECK(symbols[1] == "AAPL");
    CHECK(symbols[2] == "AAPL");
    CHECK(symbols[3] == "GOOG");
    CHECK(symbols[4] == "GOOG");
}

// --- Aggregation -------------------------------------------------------------

TEST_CASE("E2E: sum aggregation with group-by", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[select { symbol, total = sum(price) }, by symbol];", tables);

    REQUIRE(out.rows() == 2);
    auto symbols = col_str(out, "symbol");
    auto totals = col_i64(out, "total");
    // AAPL: 10+30+50=90, GOOG: 20+40=60
    if (symbols[0] == "AAPL") {
        CHECK(totals[0] == 90);
        CHECK(totals[1] == 60);
    } else {
        CHECK(totals[0] == 60);
        CHECK(totals[1] == 90);
    }
}

TEST_CASE("E2E: count aggregation", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[select { symbol, n = count() }, by symbol];", tables);

    REQUIRE(out.rows() == 2);
    auto symbols = col_str(out, "symbol");
    auto counts = col_i64(out, "n");
    if (symbols[0] == "AAPL") {
        CHECK(counts[0] == 3);
        CHECK(counts[1] == 2);
    } else {
        CHECK(counts[0] == 2);
        CHECK(counts[1] == 3);
    }
}

TEST_CASE("E2E: mean aggregation", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[select { symbol, avg = mean(price) }, by symbol];", tables);

    REQUIRE(out.rows() == 2);
    auto symbols = col_str(out, "symbol");
    auto avgs = col_dbl(out, "avg");
    if (symbols[0] == "AAPL") {
        CHECK(avgs[0] == Catch::Approx(30.0));  // (10+30+50)/3
        CHECK(avgs[1] == Catch::Approx(30.0));  // (20+40)/2
    } else {
        CHECK(avgs[0] == Catch::Approx(30.0));
        CHECK(avgs[1] == Catch::Approx(30.0));
    }
}

TEST_CASE("E2E: min and max aggregation", "[e2e]") {
    auto tables = make_trades();
    auto out =
        run("trades[select { symbol, lo = min(price), hi = max(price) }, by symbol];", tables);

    REQUIRE(out.rows() == 2);
    auto symbols = col_str(out, "symbol");
    auto lo = col_i64(out, "lo");
    auto hi = col_i64(out, "hi");
    if (symbols[0] == "AAPL") {
        CHECK(lo[0] == 10);
        CHECK(hi[0] == 50);
        CHECK(lo[1] == 20);
        CHECK(hi[1] == 40);
    } else {
        CHECK(lo[0] == 20);
        CHECK(hi[0] == 40);
        CHECK(lo[1] == 10);
        CHECK(hi[1] == 50);
    }
}

TEST_CASE("E2E: first and last aggregation", "[e2e]") {
    auto tables = make_trades();
    auto out =
        run("trades[select { symbol, f = first(price), l = last(price) }, by symbol];", tables);

    REQUIRE(out.rows() == 2);
    auto symbols = col_str(out, "symbol");
    auto firsts = col_i64(out, "f");
    auto lasts = col_i64(out, "l");
    if (symbols[0] == "AAPL") {
        CHECK(firsts[0] == 10);
        CHECK(lasts[0] == 50);
        CHECK(firsts[1] == 20);
        CHECK(lasts[1] == 40);
    } else {
        CHECK(firsts[0] == 20);
        CHECK(lasts[0] == 40);
        CHECK(firsts[1] == 10);
        CHECK(lasts[1] == 50);
    }
}

TEST_CASE("E2E: global aggregation without group-by", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[select { total = sum(price) }];", tables);

    REQUIRE(out.rows() == 1);
    CHECK(col_i64(out, "total") == std::vector<std::int64_t>{150});
}

TEST_CASE("E2E: sum_or_null preserves SQL empty-sum nulls", "[e2e][aggregate]") {
    runtime::Table t;
    t.add_column("g", Column<std::int64_t>{1, 1, 2});
    t.add_column("v", Column<std::int64_t>{10, 20, 30},
                 runtime::ValidityBitmap{false, false, true});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));

    auto grouped = run("t[select { s = sum_or_null(v) }, by g];", tables);
    REQUIRE(grouped.rows() == 2);
    const auto* sums = grouped.find_entry("s");
    REQUIRE(sums != nullptr);
    CHECK(runtime::is_null(*sums, 0));
    CHECK_FALSE(runtime::is_null(*sums, 1));
    CHECK(col_i64(grouped, "s")[1] == 30);

    auto updated = run("t[update { s = sum_or_null(v) }, by g];", tables);
    REQUIRE(updated.rows() == 3);
    CHECK(runtime::is_null(*updated.find_entry("s"), 0));
    CHECK(runtime::is_null(*updated.find_entry("s"), 1));
    CHECK(col_i64(updated, "s")[2] == 30);

    auto all_null = run("t[filter g == 1, select { s = sum_or_null(v) }];", tables);
    REQUIRE(all_null.rows() == 1);
    REQUIRE(all_null.find_entry("s") != nullptr);
    CHECK(runtime::is_null(*all_null.find_entry("s"), 0));

    auto empty = run("t[filter false, select { s = sum_or_null(v) }];", tables);
    REQUIRE(empty.rows() == 1);
    REQUIRE(empty.find_entry("s") != nullptr);
    CHECK(runtime::is_null(*empty.find_entry("s"), 0));
}

TEST_CASE("E2E: count without group-by", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[select { n = count() }];", tables);

    REQUIRE(out.rows() == 1);
    CHECK(col_i64(out, "n") == std::vector<std::int64_t>{5});
}

namespace {
// g:  a a a b b c c   distinct v per g -> a{1,2}=2  b{5}=1  c{9}=1 (7 is null, excluded)
auto make_distinct_fixture() -> runtime::TableRegistry {
    runtime::Table t;
    t.add_column("g", Column<std::string>{"a", "a", "a", "b", "b", "c", "c"});
    t.add_column("v", Column<std::int64_t>{1, 1, 2, 5, 5, 9, 7},
                 runtime::ValidityBitmap{true, true, true, true, true, true, false});
    t.add_column("w", Column<double>{10, 20, 10, 1, 1, 7, 7});
    t.add_column("s", Column<std::string>{"x", "x", "y", "z", "z", "z", "z"});
    runtime::TableRegistry reg;
    reg.emplace("t", std::move(t));
    return reg;
}
}  // namespace

TEST_CASE("E2E: count_distinct grouped, mixed with other aggregates, ignores nulls", "[e2e]") {
    auto tables = make_distinct_fixture();
    auto out =
        run("t[select { nd = count_distinct(v), ns = count_distinct(s), "
            "total = sum(w), n = count() }, by { g }];",
            tables);
    REQUIRE(out.rows() == 3);
    const auto g = col_str(out, "g");
    const auto nd = col_i64(out, "nd");
    const auto ns = col_i64(out, "ns");
    const auto total = col_dbl(out, "total");
    const auto n = col_i64(out, "n");
    for (std::size_t i = 0; i < g.size(); ++i) {
        if (g[i] == "a") {
            CHECK(nd[i] == 2);  // {1, 2}
            CHECK(ns[i] == 2);  // {"x", "y"}
            CHECK(total[i] == 40.0);
            CHECK(n[i] == 3);
        } else if (g[i] == "b") {
            CHECK(nd[i] == 1);  // {5}
            CHECK(ns[i] == 1);
        } else {  // c: value 9 plus one null -> null does not count
            CHECK(nd[i] == 1);
            CHECK(n[i] == 2);
        }
    }
}

TEST_CASE("E2E: count_distinct without group-by", "[e2e]") {
    auto tables = make_distinct_fixture();
    auto out = run("t[select { nd = count_distinct(v) }];", tables);
    REQUIRE(out.rows() == 1);
    CHECK(col_i64(out, "nd") == std::vector<std::int64_t>{4});  // {1, 2, 5, 9}, null skipped
}

// --- Rename ------------------------------------------------------------------

TEST_CASE("E2E: rename column", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[rename { cost = price }];", tables);

    CHECK(out.find("cost") != nullptr);
    CHECK(out.find("price") == nullptr);
    CHECK(col_i64(out, "cost") == std::vector<std::int64_t>{10, 20, 30, 40, 50});
}

TEST_CASE("E2E: rename multiple columns", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[rename { cost = price, amount = qty }];", tables);

    CHECK(out.find("cost") != nullptr);
    CHECK(out.find("amount") != nullptr);
    CHECK(out.find("price") == nullptr);
    CHECK(out.find("qty") == nullptr);
    CHECK(col_i64(out, "cost") == std::vector<std::int64_t>{10, 20, 30, 40, 50});
    CHECK(col_i64(out, "amount") == std::vector<std::int64_t>{5, 3, 8, 2, 1});
}

TEST_CASE("E2E: rename rejects a target that exists in a runtime-only schema", "[e2e]") {
    auto tables = make_trades();
    CHECK(
        run_error("trades[rename { qty = price }];", tables).find("target column already exists") !=
        std::string::npos);
}

TEST_CASE("E2E: rename swaps names without touching column data", "[e2e]") {
    auto tables = make_trades();
    const auto price_buffer = tables.at("trades").columns[0].column;
    const auto qty_buffer = tables.at("trades").columns[1].column;
    auto out = run("trades[rename { qty = price, price = qty }];", tables);
    REQUIRE(out.columns.size() >= 2);
    CHECK(out.columns[0].name == "qty");
    CHECK(out.columns[1].name == "price");
    CHECK(out.columns[0].column == price_buffer);
    CHECK(out.columns[1].column == qty_buffer);
    CHECK(col_i64(out, "qty") == std::vector<std::int64_t>{10, 20, 30, 40, 50});
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{5, 3, 8, 2, 1});
}

// --- Multi-step pipelines ----------------------------------------------------

TEST_CASE("E2E: filter + aggregate + order pipeline", "[e2e]") {
    auto tables = make_trades();
    auto out =
        run("trades[filter price > 15, select { symbol, total = sum(price) }, by symbol, "
            "order { total desc }];",
            tables);

    REQUIRE(out.rows() == 2);
    auto symbols = col_str(out, "symbol");
    auto totals = col_i64(out, "total");
    // AAPL: 30+50=80, GOOG: 20+40=60 -> desc: AAPL, GOOG
    CHECK(symbols[0] == "AAPL");
    CHECK(totals[0] == 80);
    CHECK(symbols[1] == "GOOG");
    CHECK(totals[1] == 60);
}

TEST_CASE("E2E: update then filter via chained let", "[e2e]") {
    runtime::Table t;
    t.add_column("price", Column<std::int64_t>{10, 20, 30, 40, 50});
    t.add_column("symbol", Column<std::string>{"AAPL", "GOOG", "AAPL", "GOOG", "AAPL"});
    runtime::TableRegistry tables;
    tables.emplace("trades", std::move(t));

    runtime::ExternRegistry registry;
    registry.register_table(
        "get_trades",
        [&tables](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            return runtime::ExternValue{tables.at("trades")};
        });

    const char* src = R"(
extern fn get_trades() -> DataFrame from "fake.hpp";
let t = get_trades();
let updated = t[update { doubled = price * 2 }];
updated[filter doubled > 50];
)";
    REQUIRE(ibex::repl::execute_script(src, registry));
}

TEST_CASE("E2E: filter then distinct", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter price > 15, distinct symbol];", tables);

    CHECK(out.rows() == 2);
}

// --- Chained let bindings (via REPL) -----------------------------------------

TEST_CASE("E2E: chained let bindings via execute_script", "[e2e]") {
    runtime::Table t;
    t.add_column("val", Column<std::int64_t>{1, 2, 3, 4, 5});
    runtime::TableRegistry tables;
    tables.emplace("data", std::move(t));

    runtime::ExternRegistry registry;
    registry.register_table(
        "get_data",
        [&tables](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            return runtime::ExternValue{tables.at("data")};
        });

    const char* src = R"(
extern fn get_data() -> DataFrame from "fake.hpp";
let d = get_data();
let big = d[filter val > 3];
big[select { val }];
)";
    REQUIRE(ibex::repl::execute_script(src, registry));
}

// --- Joins -------------------------------------------------------------------

TEST_CASE("E2E: inner join and select", "[e2e]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("name", Column<std::string>{"Alice", "Bob", "Charlie"});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 3, 4});
    rhs.add_column("score", Column<std::int64_t>{85, 92, 78});

    runtime::TableRegistry tables;
    tables.emplace("people", std::move(lhs));
    tables.emplace("scores", std::move(rhs));

    auto out = run("people join scores on id;", tables);
    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 3});
    CHECK(col_i64(out, "score") == std::vector<std::int64_t>{85, 92});
}

TEST_CASE("E2E: left join preserves all left rows", "[e2e]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("name", Column<std::string>{"Alice", "Bob", "Charlie"});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 4});
    rhs.add_column("score", Column<std::int64_t>{85, 78});

    runtime::TableRegistry tables;
    tables.emplace("people", std::move(lhs));
    tables.emplace("scores", std::move(rhs));

    auto out = run("people left join scores on id;", tables);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 3});
    // Unmatched rows get default value 0 for int
    CHECK(col_i64(out, "score") == std::vector<std::int64_t>{0, 85, 0});
}

TEST_CASE("E2E: right join preserves all right rows", "[e2e]") {
    runtime::Table lhs;
    runtime::Table rhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2});
    lhs.add_column("name", Column<std::string>{"alice", "bob"});

    rhs.add_column("id", Column<std::int64_t>{2, 3});
    rhs.add_column("score", Column<std::int64_t>{85, 78});

    runtime::TableRegistry tables;
    tables.emplace("people", std::move(lhs));
    tables.emplace("scores", std::move(rhs));

    auto out = run("people right join scores on id;", tables);
    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 3});
    CHECK(col_str(out, "name") == std::vector<std::string>{"bob", ""});
    CHECK(col_i64(out, "score") == std::vector<std::int64_t>{85, 78});
}

TEST_CASE("E2E: outer join preserves rows from both sides", "[e2e]") {
    runtime::Table lhs;
    runtime::Table rhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2});
    lhs.add_column("name", Column<std::string>{"alice", "bob"});

    rhs.add_column("id", Column<std::int64_t>{2, 3});
    rhs.add_column("score", Column<std::int64_t>{85, 78});

    runtime::TableRegistry tables;
    tables.emplace("people", std::move(lhs));
    tables.emplace("scores", std::move(rhs));

    auto out = run("people outer join scores on id;", tables);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 3});
    CHECK(col_str(out, "name") == std::vector<std::string>{"alice", "bob", ""});
    CHECK(col_i64(out, "score") == std::vector<std::int64_t>{0, 85, 78});
}
// --- Scalar predicate in filter ----------------------------------------------

TEST_CASE("E2E: filter with scalar variable", "[e2e]") {
    auto tables = make_trades();
    runtime::ScalarRegistry scalars;
    scalars.emplace("threshold", static_cast<std::int64_t>(30));

    auto out = run("trades[filter price >= threshold];", tables, &scalars);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{30, 40, 50});
}

// --- Scope escape (SPEC.md Section 6.2) --------------------------------------

TEST_CASE("E2E: scope escape reads the shadowed lexical binding", "[e2e]") {
    auto tables = make_trades();
    runtime::ScalarRegistry scalars;
    scalars.emplace("price", static_cast<std::int64_t>(30));

    // `price` is the column; `^price` is the scalar it shadows.
    auto out = run("trades[filter price >= ^price];", tables, &scalars);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{30, 40, 50});

    // A predicate over the lexical binding alone is constant: 30 >= 30.
    auto all = run("trades[filter ^price >= 30];", tables, &scalars);
    CHECK(all.rows() == 5);
    auto none = run("trades[filter ^price > 30];", tables, &scalars);
    CHECK(none.rows() == 0);
}

TEST_CASE("E2E: scope escape in computed fields and aggregates", "[e2e]") {
    auto tables = make_trades();
    runtime::ScalarRegistry scalars;
    scalars.emplace("price", static_cast<std::int64_t>(2));

    auto out =
        run("trades[select { price, scaled = price * ^price, lex = ^price }];", tables, &scalars);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{10, 20, 30, 40, 50});
    CHECK(col_i64(out, "scaled") == std::vector<std::int64_t>{20, 40, 60, 80, 100});
    CHECK(col_i64(out, "lex") == std::vector<std::int64_t>{2, 2, 2, 2, 2});

    // Inside an aggregate the escaped name is a per-row constant, so summing it
    // counts the group's rows.
    auto agg = run("trades[by symbol, select { symbol, s = sum(^price) }];", tables, &scalars);
    CHECK(col_i64(agg, "s") == std::vector<std::int64_t>{6, 4});
}

TEST_CASE("E2E: scope escape without a lexical binding is an error", "[e2e]") {
    auto tables = make_trades();
    // `price` is a column of the input, but `^price` never consults column
    // scope, so with no scalar bound it fails to resolve.
    const auto error = run_error("trades[filter ^price > 10];", tables);
    CHECK(error.find("^price") != std::string::npos);
}

// --- Arithmetic in filter predicates -----------------------------------------

TEST_CASE("E2E: filter with arithmetic expression", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter price * qty > 100];", tables);

    // price*qty: 50, 60, 240, 80, 50 -> only 240 > 100
    REQUIRE(out.rows() == 1);
    CHECK(col_i64(out, "price") == std::vector<std::int64_t>{30});
}

// --- Double columns ----------------------------------------------------------

TEST_CASE("E2E: filter and select with double column", "[e2e]") {
    runtime::Table t;
    t.add_column("price", Column<double>{1.5, 2.5, 3.5, 4.5});
    t.add_column("symbol", Column<std::string>{"A", "B", "A", "B"});
    runtime::TableRegistry tables;
    tables.emplace("data", std::move(t));

    auto out = run("data[filter price > 2.0, select { price }];", tables);
    REQUIRE(out.rows() == 3);
    auto prices = col_dbl(out, "price");
    CHECK(prices[0] == Catch::Approx(2.5));
    CHECK(prices[1] == Catch::Approx(3.5));
    CHECK(prices[2] == Catch::Approx(4.5));
}

// --- Empty results -----------------------------------------------------------

TEST_CASE("E2E: filter produces empty result", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[filter price > 999];", tables);

    CHECK(out.rows() == 0);
}

// --- Error handling ----------------------------------------------------------

TEST_CASE("E2E: unknown table produces error", "[e2e]") {
    const runtime::TableRegistry empty;
    auto error = run_error("no_such_table[select { x }];", empty);
    CHECK(!error.empty());
}

TEST_CASE("E2E: unknown column in filter produces error", "[e2e]") {
    auto tables = make_trades();
    auto error = run_error("trades[filter nonexistent > 10];", tables);
    CHECK(!error.empty());
}

TEST_CASE("E2E: unknown column in select produces error", "[e2e]") {
    auto tables = make_trades();
    auto error = run_error("trades[select nonexistent];", tables);
    CHECK(!error.empty());
}

// --- Parse errors ------------------------------------------------------------

TEST_CASE("E2E: parse error for incomplete expression", "[e2e]") {
    auto result = parser::parse("trades[filter];");
    REQUIRE_FALSE(result.has_value());
}

TEST_CASE("E2E: parse error for missing closing bracket", "[e2e]") {
    auto result = parser::parse("trades[filter price > 10");
    REQUIRE_FALSE(result.has_value());
}

// --- Multiple aggs in one query ----------------------------------------------

TEST_CASE("E2E: multiple aggregations in a single select", "[e2e]") {
    auto tables = make_trades();
    auto out = run(
        "trades[select { symbol, s = sum(price), n = count(), hi = max(price), lo = min(price) }, "
        "by symbol];",
        tables);

    REQUIRE(out.rows() == 2);
    auto symbols = col_str(out, "symbol");
    auto sums = col_i64(out, "s");
    auto counts = col_i64(out, "n");
    auto highs = col_i64(out, "hi");
    auto lows = col_i64(out, "lo");

    // Find AAPL index
    const std::size_t aapl = (symbols[0] == "AAPL") ? 0U : 1U;
    const std::size_t goog = 1U - aapl;
    CHECK(sums[aapl] == 90);
    CHECK(counts[aapl] == 3);
    CHECK(highs[aapl] == 50);
    CHECK(lows[aapl] == 10);
    CHECK(sums[goog] == 60);
    CHECK(counts[goog] == 2);
    CHECK(highs[goog] == 40);
    CHECK(lows[goog] == 20);
}

// --- Update with group-by ----------------------------------------------------

TEST_CASE("E2E: aggregate mean per group", "[e2e]") {
    auto tables = make_trades();
    auto out = run("trades[select { symbol, avg = mean(price) }, by symbol];", tables);

    REQUIRE(out.rows() == 2);
    auto symbols = col_str(out, "symbol");
    auto avgs = col_dbl(out, "avg");
    // AAPL mean: (10+30+50)/3 = 30, GOOG mean: (20+40)/2 = 30
    const std::size_t aapl = (symbols[0] == "AAPL") ? 0U : 1U;
    const std::size_t goog = 1U - aapl;
    CHECK(avgs[aapl] == Catch::Approx(30.0));
    CHECK(avgs[goog] == Catch::Approx(30.0));
}

// --- Date literals in filter -------------------------------------------------

TEST_CASE("E2E: filter with date literal", "[e2e]") {
    using namespace std::chrono;
    auto d1 = Date{static_cast<std::int32_t>(
        sys_days{year{2024} / month{1} / std::chrono::day{1}}.time_since_epoch().count())};
    auto d2 = Date{static_cast<std::int32_t>(
        sys_days{year{2024} / month{1} / std::chrono::day{15}}.time_since_epoch().count())};
    auto d3 = Date{static_cast<std::int32_t>(
        sys_days{year{2024} / month{2} / std::chrono::day{1}}.time_since_epoch().count())};

    runtime::Table t;
    t.add_column("day", Column<Date>{d1, d2, d3});
    t.add_column("val", Column<std::int64_t>{1, 2, 3});
    runtime::TableRegistry tables;
    tables.emplace("cal", std::move(t));

    auto out = run("cal[filter day > date\"2024-01-10\"];", tables);
    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "val") == std::vector<std::int64_t>{2, 3});
}

// --- Extern function calls --------------------------------------------------

TEST_CASE("E2E: extern scalar function in select", "[e2e]") {
    runtime::Table t;
    t.add_column("x", Column<std::int64_t>{2, 3, 4});
    runtime::TableRegistry tables;
    tables.emplace("data", std::move(t));

    runtime::ExternRegistry externs;
    externs.register_scalar(
        "double_it", runtime::ScalarKind::Int,
        [](const runtime::ExternArgs& args) -> std::expected<runtime::ExternValue, std::string> {
            const auto* v = std::get_if<std::int64_t>(&args.front());
            if (v == nullptr) {
                return std::unexpected("expected int");
            }
            return runtime::ExternValue{(*v) * 2};
        });

    auto out = run("data[select { result = double_it(x) }];", tables, nullptr, &externs);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "result") == std::vector<std::int64_t>{4, 6, 8});
}

// --- Large dataset basic smoke -----------------------------------------------

TEST_CASE("E2E: handles 1000-row table", "[e2e]") {
    runtime::Table t;
    std::vector<std::int64_t> prices;
    std::vector<std::string> symbols;
    prices.reserve(1000);
    symbols.reserve(1000);
    for (int i = 0; i < 1000; ++i) {
        prices.push_back(i);
        symbols.push_back(i % 2 == 0 ? "A" : "B");
    }
    t.add_column("price", Column<std::int64_t>(std::move(prices)));
    t.add_column("symbol", Column<std::string>(symbols));
    runtime::TableRegistry tables;
    tables.emplace("big", std::move(t));

    auto out =
        run("big[filter price >= 500, select { symbol, total = sum(price) }, by symbol];", tables);
    REQUIRE(out.rows() == 2);
    // A: even numbers 500..998 -> sum = 250*749 = 187250
    // B: odd numbers 501..999 -> sum = 250*750 = 187500
    auto symbols_out = col_str(out, "symbol");
    auto totals = col_i64(out, "total");
    const std::size_t a_idx = (symbols_out[0] == "A") ? 0U : 1U;
    const std::size_t b_idx = 1U - a_idx;
    CHECK(totals[a_idx] == 187250);
    CHECK(totals[b_idx] == 187500);
}

// --- Stream wall-clock bucket flush ------------------------------------------

// Verify that a TimeBucket stream emits a completed bucket at wall-clock bucket
// end, not only when a message with a later data timestamp arrives.
//
// Scenario: both ticks have data timestamps in bucket 0 (by data time), but the
// second tick arrives after the bucket duration has elapsed on the wall clock.
// The expected behaviour is two separate sink calls - one for each tick - rather
// than a single call with both ticks merged into bucket 0.
TEST_CASE("Stream TimeBucket flushes at wall-clock bucket end", "[e2e][stream]") {
    std::vector<runtime::Table> emitted;
    int call_count = 0;

    runtime::ExternRegistry registry;

    // Source: returns tick 1 immediately, then sleeps past the 20 ms bucket
    // boundary before returning tick 2 (which still carries a data timestamp
    // inside bucket 0).  After that it signals EOF.
    registry.register_table(
        "tick_src",
        [&](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            ++call_count;
            if (call_count == 1) {
                runtime::Table t;
                t.add_column("ts", Column<Timestamp>{Timestamp{0}});
                t.add_column("price", Column<double>{100.0});
                t.set_properties(ibex::runtime::TableProperties::time_frame("ts"));
                return runtime::ExternValue{t};
            }
            if (call_count == 2) {
                // Sleep longer than the 20 ms bucket so the wall-clock check fires.
                std::this_thread::sleep_for(std::chrono::milliseconds(30));
                runtime::Table t;
                // Data timestamp 5 ms - still inside bucket 0 by data time.
                t.add_column("ts", Column<Timestamp>{Timestamp{5'000'000LL}});
                t.add_column("price", Column<double>{110.0});
                t.set_properties(ibex::runtime::TableProperties::time_frame("ts"));
                return runtime::ExternValue{t};
            }
            return runtime::ExternValue{runtime::Table{}};  // EOF
        });

    // Sink: capture each emitted (post-resample) table.
    registry.register_scalar_table_consumer(
        "tick_sink", runtime::ScalarKind::Int,
        [&](const runtime::Table& t,
            const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            emitted.push_back(t);
            return runtime::ExternValue{std::int64_t{0}};
        });

    // Use lower() (not lower_expr) so the extern declarations are registered in
    // the lowerer's table_externs_ / sink_externs_ sets before the Stream node
    // is lowered.
    const char* src = R"(
extern fn tick_src() -> TimeFrame from "fake.hpp";
extern fn tick_sink(df: DataFrame) -> Int from "fake.hpp";
Stream {
    source    = tick_src(),
    transform = [resample 20ms, select { close = last(price) }],
    sink      = tick_sink()
};
)";

    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    auto result = runtime::interpret(*lowered.value(), {}, nullptr, &registry);
    REQUIRE(result.has_value());

    // Wall-clock flush fires between the two source calls: bucket containing
    // tick 1 is emitted before tick 2 is processed, giving two sink calls.
    REQUIRE(emitted.size() == 2);

    auto* close0 = std::get_if<Column<double>>(emitted[0].find("close"));
    REQUIRE(close0 != nullptr);
    CHECK((*close0)[0] == Catch::Approx(100.0));

    auto* close1 = std::get_if<Column<double>>(emitted[1].find("close"));
    REQUIRE(close1 != nullptr);
    CHECK((*close1)[0] == Catch::Approx(110.0));
}

// Verify that a source returning StreamTimeout (receive timeout, no data) keeps
// the stream alive and still triggers the wall-clock flush.
//
// Scenario: one tick arrives in bucket 0, then the source returns StreamTimeout
// repeatedly while 30 ms elapses (> 20 ms bucket), then signals EOF.
// Expected: the bucket is flushed via the wall-clock check during the timeout
// loop - not delayed until EOF.
TEST_CASE("Stream TimeBucket flushes via StreamTimeout during idle period", "[e2e][stream]") {
    std::vector<runtime::Table> emitted;
    int call_count = 0;
    auto stream_start = std::chrono::steady_clock::now();

    runtime::ExternRegistry registry;

    registry.register_table(
        "tick_src",
        [&](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            ++call_count;
            if (call_count == 1) {
                // First call: one tick in bucket 0.
                runtime::Table t;
                t.add_column("ts", Column<Timestamp>{Timestamp{0}});
                t.add_column("price", Column<double>{99.0});
                t.set_properties(ibex::runtime::TableProperties::time_frame("ts"));
                return runtime::ExternValue{t};
            }
            // Subsequent calls: return StreamTimeout until 30 ms have elapsed,
            // then signal EOF.  No second tick is ever sent.
            auto elapsed = std::chrono::steady_clock::now() - stream_start;
            if (elapsed < std::chrono::milliseconds(30)) {
                return runtime::ExternValue{runtime::StreamTimeout{}};
            }
            return runtime::ExternValue{runtime::Table{}};  // EOF
        });

    registry.register_scalar_table_consumer(
        "tick_sink", runtime::ScalarKind::Int,
        [&](const runtime::Table& t,
            const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            emitted.push_back(t);
            return runtime::ExternValue{std::int64_t{0}};
        });

    const char* src = R"(
extern fn tick_src() -> TimeFrame from "fake.hpp";
extern fn tick_sink(df: DataFrame) -> Int from "fake.hpp";
Stream {
    source    = tick_src(),
    transform = [resample 20ms, select { close = last(price) }],
    sink      = tick_sink()
};
)";

    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    auto result = runtime::interpret(*lowered.value(), {}, nullptr, &registry);
    REQUIRE(result.has_value());

    // The bucket must have been flushed during the StreamTimeout loop, before EOF.
    // Without StreamTimeout support the bucket would only flush at EOF - which
    // would still yield one emission, but from the wrong trigger.
    // Here we verify the flush happened AND carried the correct value.
    REQUIRE(emitted.size() == 1);

    auto* close0 = std::get_if<Column<double>>(emitted[0].find("close"));
    REQUIRE(close0 != nullptr);
    CHECK((*close0)[0] == Catch::Approx(99.0));
}

// --- Melt --------------------------------------------------------------------

TEST_CASE("E2E: melt basic - all non-id columns melted", "[e2e][melt]") {
    runtime::Table t;
    t.add_column("name", Column<std::string>{"Alice", "Bob"});
    t.add_column("math", Column<std::int64_t>{90, 80});
    t.add_column("science", Column<std::int64_t>{85, 95});
    runtime::TableRegistry tables;
    tables.emplace("scores", std::move(t));

    auto out = run("scores[melt { name }];", tables);

    REQUIRE(out.rows() == 4);
    auto names = col_str(out, "name");
    auto vars = col_str(out, "variable");
    auto vals = col_i64(out, "value");

    // Row order: Alicexmath, Alicexscience, Bobxmath, Bobxscience
    CHECK(names == std::vector<std::string>{"Alice", "Alice", "Bob", "Bob"});
    CHECK(vars == std::vector<std::string>{"math", "science", "math", "science"});
    CHECK(vals == std::vector<std::int64_t>{90, 85, 80, 95});
}

TEST_CASE("E2E: melt with explicit measure columns via select", "[e2e][melt]") {
    runtime::Table t;
    t.add_column("name", Column<std::string>{"Alice", "Bob"});
    t.add_column("math", Column<std::int64_t>{90, 80});
    t.add_column("science", Column<std::int64_t>{85, 95});
    t.add_column("english", Column<std::int64_t>{88, 92});
    runtime::TableRegistry tables;
    tables.emplace("scores", std::move(t));

    auto out = run("scores[melt { name }, select { math, science }];", tables);

    REQUIRE(out.rows() == 4);
    auto names = col_str(out, "name");
    auto vars = col_str(out, "variable");
    auto vals = col_i64(out, "value");

    CHECK(names == std::vector<std::string>{"Alice", "Alice", "Bob", "Bob"});
    CHECK(vars == std::vector<std::string>{"math", "science", "math", "science"});
    CHECK(vals == std::vector<std::int64_t>{90, 85, 80, 95});
    // english column should not appear
    CHECK(out.find("english") == nullptr);
}

TEST_CASE("E2E: melt with multiple id columns", "[e2e][melt]") {
    runtime::Table t;
    t.add_column("first", Column<std::string>{"A", "B"});
    t.add_column("last", Column<std::string>{"X", "Y"});
    t.add_column("score", Column<std::int64_t>{100, 200});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));

    auto out = run("t[melt { first, last }];", tables);

    REQUIRE(out.rows() == 2);
    CHECK(col_str(out, "first") == std::vector<std::string>{"A", "B"});
    CHECK(col_str(out, "last") == std::vector<std::string>{"X", "Y"});
    CHECK(col_str(out, "variable") == std::vector<std::string>{"score", "score"});
    CHECK(col_i64(out, "value") == std::vector<std::int64_t>{100, 200});
}

TEST_CASE("E2E: melt with double measure columns", "[e2e][melt]") {
    runtime::Table t;
    t.add_column("id", Column<std::string>{"a", "b"});
    t.add_column("x", Column<double>{1.5, 2.5});
    t.add_column("y", Column<double>{3.5, 4.5});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));

    auto out = run("t[melt { id }];", tables);

    REQUIRE(out.rows() == 4);
    CHECK(col_dbl(out, "value") == std::vector<double>{1.5, 3.5, 2.5, 4.5});
}

// --- Dcast -------------------------------------------------------------------

TEST_CASE("E2E: dcast basic - long to wide", "[e2e][dcast]") {
    runtime::Table t;
    t.add_column("name", Column<std::string>{"Alice", "Alice", "Bob", "Bob"});
    t.add_column("subject", Column<std::string>{"math", "science", "math", "science"});
    t.add_column("score", Column<std::int64_t>{90, 85, 80, 95});
    runtime::TableRegistry tables;
    tables.emplace("scores", std::move(t));

    auto out = run("scores[dcast subject, select score, by name];", tables);

    REQUIRE(out.rows() == 2);
    auto names = col_str(out, "name");
    CHECK(names == std::vector<std::string>{"Alice", "Bob"});

    auto math = col_i64(out, "math");
    auto science = col_i64(out, "science");
    CHECK(math == std::vector<std::int64_t>{90, 80});
    CHECK(science == std::vector<std::int64_t>{85, 95});
}

TEST_CASE("E2E: dcast with missing cells produces nulls", "[e2e][dcast]") {
    runtime::Table t;
    t.add_column("name", Column<std::string>{"Alice", "Bob"});
    t.add_column("subject", Column<std::string>{"math", "science"});
    t.add_column("score", Column<std::int64_t>{90, 95});
    runtime::TableRegistry tables;
    tables.emplace("scores", std::move(t));

    auto out = run("scores[dcast subject, select score, by name];", tables);

    REQUIRE(out.rows() == 2);

    // Alice has math=90, science=null; Bob has math=null, science=95
    const auto* math_entry = out.find_entry("math");
    REQUIRE(math_entry != nullptr);
    REQUIRE(math_entry->validity.has_value());
    CHECK((*math_entry->validity)[0] == true);   // Alice has math
    CHECK((*math_entry->validity)[1] == false);  // Bob missing math

    const auto* sci_entry = out.find_entry("science");
    REQUIRE(sci_entry != nullptr);
    REQUIRE(sci_entry->validity.has_value());
    CHECK((*sci_entry->validity)[0] == false);  // Alice missing science
    CHECK((*sci_entry->validity)[1] == true);   // Bob has science
}

TEST_CASE("E2E: dcast with multiple row keys", "[e2e][dcast]") {
    runtime::Table t;
    t.add_column("first", Column<std::string>{"A", "A", "B", "B"});
    t.add_column("last", Column<std::string>{"X", "X", "Y", "Y"});
    t.add_column("metric", Column<std::string>{"height", "weight", "height", "weight"});
    t.add_column("value", Column<std::int64_t>{170, 65, 180, 75});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));

    auto out = run("t[dcast metric, select value, by { first, last }];", tables);

    REQUIRE(out.rows() == 2);
    CHECK(col_str(out, "first") == std::vector<std::string>{"A", "B"});
    CHECK(col_str(out, "last") == std::vector<std::string>{"X", "Y"});
    CHECK(col_i64(out, "height") == std::vector<std::int64_t>{170, 180});
    CHECK(col_i64(out, "weight") == std::vector<std::int64_t>{65, 75});
}

TEST_CASE("E2E: melt then dcast roundtrip", "[e2e][melt][dcast]") {
    runtime::Table t;
    t.add_column("name", Column<std::string>{"Alice", "Bob"});
    t.add_column("math", Column<std::int64_t>{90, 80});
    t.add_column("science", Column<std::int64_t>{85, 95});
    runtime::TableRegistry tables;
    tables.emplace("wide", std::move(t));

    // Melt then dcast should recover the original shape.
    auto melted = run("wide[melt { name }];", tables);
    runtime::TableRegistry tables2;
    tables2.emplace("long", std::move(melted));

    auto out = run("long[dcast variable, select value, by name];", tables2);

    REQUIRE(out.rows() == 2);
    auto names = col_str(out, "name");
    CHECK(names == std::vector<std::string>{"Alice", "Bob"});
    CHECK(col_i64(out, "math") == std::vector<std::int64_t>{90, 80});
    CHECK(col_i64(out, "science") == std::vector<std::int64_t>{85, 95});
}

// --- Tuple-LHS column assignment ---------------------------------------------

TEST_CASE("E2E: tuple-LHS update unpacks two columns from extern fn", "[e2e]") {
    // The extern function returns a two-column DataFrame (delta, gamma).
    runtime::Table greeks;
    greeks.add_column("delta", Column<double>{0.1, 0.2, 0.3});
    greeks.add_column("gamma", Column<double>{0.01, 0.02, 0.03});

    runtime::Table base_tbl;
    base_tbl.add_column("price", Column<std::int64_t>{100, 200, 300});

    runtime::ExternRegistry registry;
    registry.register_table("get_base",
                            [&base_tbl](const runtime::ExternArgs&)
                                -> std::expected<runtime::ExternValue, std::string> {
                                return runtime::ExternValue{base_tbl};
                            });
    registry.register_table(
        "compute_greeks",
        [&greeks](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            return runtime::ExternValue{greeks};
        });

    const char* src = R"(
extern fn get_base() -> DataFrame from "fake.hpp";
extern fn compute_greeks() -> DataFrame from "fake.hpp";
let df = get_base();
df[update { (delta, gamma) = compute_greeks() }];
)";
    REQUIRE(ibex::repl::execute_script(src, registry));
}

TEST_CASE("E2E: tuple-LHS update via execute_script verifies column count error", "[e2e]") {
    // The extern function returns ONE column but we expect TWO - should fail.
    runtime::Table one_col;
    one_col.add_column("delta", Column<double>{0.1, 0.2});

    runtime::Table base;
    base.add_column("price", Column<std::int64_t>{100, 200});

    runtime::TableRegistry tables;
    tables.emplace("base", std::move(base));

    runtime::ExternRegistry registry;
    registry.register_table(
        "get_base",
        [&tables](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            return runtime::ExternValue{tables.at("base")};
        });
    registry.register_table(
        "one_col_fn",
        [&one_col](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            return runtime::ExternValue{one_col};
        });

    const char* src = R"(
extern fn get_base() -> DataFrame from "fake.hpp";
extern fn one_col_fn() -> DataFrame from "fake.hpp";
let df = get_base();
df[update { (a, b) = one_col_fn() }];
)";
    // Should return false (error printed, not crashing)
    REQUIRE_FALSE(ibex::repl::execute_script(src, registry));
}

TEST_CASE("E2E: update = expr merges all columns from extern fn", "[e2e]") {
    runtime::Table extra;
    extra.add_column("delta", Column<double>{0.1, 0.2, 0.3});
    extra.add_column("gamma", Column<double>{0.01, 0.02, 0.03});

    runtime::Table base_tbl;
    base_tbl.add_column("price", Column<std::int64_t>{100, 200, 300});

    runtime::ExternRegistry registry;
    registry.register_table("get_base",
                            [&base_tbl](const runtime::ExternArgs&)
                                -> std::expected<runtime::ExternValue, std::string> {
                                return runtime::ExternValue{base_tbl};
                            });
    registry.register_table(
        "compute_extras",
        [&extra](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
            return runtime::ExternValue{extra};
        });

    const char* src = R"(
extern fn get_base() -> DataFrame from "fake.hpp";
extern fn compute_extras() -> DataFrame from "fake.hpp";
let df = get_base();
df[update = compute_extras()];
)";
    REQUIRE(ibex::repl::execute_script(src, registry));
}

// --- Proof: read symbols from a file, generate 250-day correlated returns ----
//
// Mirrors the real-world pattern:
//   let data    = csv::read("symbols.csv");
//   let symbols = scalar(data, "symbol");   // e.g. "AAPL,MSFT,GOOG"
//   days[update = gen_correlated_returns(symbols)]
//
// The test pre-loads `symbols` into the scalar registry (simulating what
// scalar(data,"symbol") would produce in the REPL) and registers an extern
// function that:
//   1. Parses the comma-separated symbol list from the scalar argument.
//   2. Applies a Cholesky factor to draw 250-day correlated normal returns.
//   3. Returns a DataFrame with one column per symbol (250 rows each).
// `update = expr` then merges all those columns into the 250-day base frame.

TEST_CASE("Proof: 250-day correlated returns via update = expr", "[e2e]") {
    // -- 1. "symbols.csv" content ---------------------------------------------
    // In production: let data = csv::read("symbols.csv");
    //                let symbols = scalar(data, "symbol");
    // Here we put the scalar directly into the registry.
    runtime::ScalarRegistry scalars;
    scalars.emplace("symbols", std::string("AAPL,MSFT,GOOG"));

    // -- 2. Base frame: 250 trading-day skeleton -------------------------------
    constexpr int n_days = 250;
    runtime::Table days_tbl;
    {
        Column<std::int64_t> idx;
        for (int i = 1; i <= n_days; ++i)
            idx.push_back(i);
        days_tbl.add_column("day", std::move(idx));
    }
    runtime::TableRegistry tables;
    tables.emplace("days", std::move(days_tbl));

    // -- 3. Extern: gen_correlated_returns(syms: String) -> DataFrame ----------
    // Cholesky factor L for 3-asset correlation matrix:
    //   rho(AAPL,MSFT) = 0.70,  rho(AAPL,GOOG) = 0.50,  rho(MSFT,GOOG) = 0.60
    //
    //   C = [[1.00, 0.70, 0.50],    L = [[1.0000,  0,      0     ],
    //        [0.70, 1.00, 0.60],         [0.7000,  0.7141, 0     ],
    //        [0.50, 0.60, 1.00]]         [0.5000,  0.3499, 0.7929]]
    //
    // Correlated draw: r = L * z  (z ~ N(0,I)),  scaled by daily_vol.
    runtime::ExternRegistry externs;
    externs.register_table(
        "gen_correlated_returns",
        [](const runtime::ExternArgs& args) -> std::expected<runtime::ExternValue, std::string> {
            if (args.empty())
                return std::unexpected("gen_correlated_returns: missing symbol-list argument");
            const auto* sym_str = std::get_if<std::string>(&args[0]);
            if (!sym_str)
                return std::unexpected("gen_correlated_returns: argument must be a String");

            std::vector<std::string> syms;
            {
                std::stringstream ss(*sym_str);
                std::string tok;
                while (std::getline(ss, tok, ','))
                    syms.push_back(tok);
            }
            if (syms.empty())
                return std::unexpected("gen_correlated_returns: empty symbol list");

            const std::size_t n = syms.size();
            // Cholesky (hardcoded for 3-asset; clamp at 3 for safety)
            const double L[3][3] = {
                {1.0000, 0.0000, 0.0000}, {0.7000, 0.7141, 0.0000}, {0.5000, 0.3499, 0.7929}};
            constexpr double daily_vol = 0.01;

            // NOLINTNEXTLINE(cert-msc51-cpp, cert-msc32-c)
            std::mt19937 rng{42};
            std::normal_distribution<double> std_norm;

            // n_days x n independent standard normals
            std::vector<std::vector<double>> z(n_days, std::vector<double>(n));
            for (auto& row : z)
                for (auto& v : row)
                    v = std_norm(rng);

            // Apply Cholesky and scale
            runtime::Table result;
            for (std::size_t s = 0; s < n && s < 3; ++s) {
                Column<double> col;
                col.reserve(n_days);
                for (std::size_t d = 0; d < n_days; ++d) {
                    double r = 0.0;
                    for (std::size_t k = 0; k <= s; ++k)
                        r += L[s][k] * z[d][k];
                    col.push_back(r * daily_vol);
                }
                result.add_column(syms[s], std::move(col));
            }
            return runtime::ExternValue{std::move(result)};
        });

    // -- 4. Ibex script --------------------------------------------------------
    // `symbols` is resolved from the scalar registry at runtime.
    const char* src = R"(
extern fn gen_correlated_returns(syms: String) -> DataFrame from "quant.so";
days[update = gen_correlated_returns(symbols)];
)";

    auto out = run(src, tables, &scalars, &externs);

    // -- 5. Shape checks -------------------------------------------------------
    REQUIRE(out.rows() == n_days);
    REQUIRE(out.columns.size() == 4);  // day + AAPL + MSFT + GOOG
    REQUIRE(out.find("day") != nullptr);
    REQUIRE(out.find("AAPL") != nullptr);
    REQUIRE(out.find("MSFT") != nullptr);
    REQUIRE(out.find("GOOG") != nullptr);

    // -- 6. Correlation checks -------------------------------------------------
    // Verify that the Cholesky structure produced the intended correlations.
    auto pearson = [&](const std::string& a, const std::string& b) {
        const auto& ca = std::get<Column<double>>(*out.find(a));
        const auto& cb = std::get<Column<double>>(*out.find(b));
        double ma = 0;
        double mb = 0;
        for (std::size_t i = 0; i < n_days; ++i) {
            ma += ca[i];
            mb += cb[i];
        }
        ma /= n_days;
        mb /= n_days;
        double cov = 0;
        double va = 0;
        double vb = 0;
        for (std::size_t i = 0; i < n_days; ++i) {
            const double da = ca[i] - ma;
            const double db = cb[i] - mb;
            cov += da * db;
            va += da * da;
            vb += db * db;
        }
        return cov / std::sqrt(va * vb);
    };

    CHECK(pearson("AAPL", "MSFT") == Catch::Approx(0.70).epsilon(0.12));
    CHECK(pearson("AAPL", "GOOG") == Catch::Approx(0.50).epsilon(0.12));
    CHECK(pearson("MSFT", "GOOG") == Catch::Approx(0.60).epsilon(0.12));
}

// --- Phase 1 serial-morsel equivalence ---------------------------------------
//
// With a compute budget of two or more, an eligible row-local chain is executed
// over a PartitionedTableSource in morsel grains. This slice runs the morsels
// serially, so the result must be byte-identical to the plain serial path. A
// small grain (relative to the row count) forces several morsels and a range
// boundary that a null straddles.

namespace {

// 11-row table so grain=3 yields 4 morsels, with a partial last morsel and a
// filter that keeps rows straddling every range boundary.
auto make_pipeline_table() -> runtime::TableRegistry {
    runtime::Table t;
    t.add_column("price", Column<std::int64_t>{10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110});
    t.add_column("qty", Column<std::int64_t>{5, 3, 8, 2, 1, 7, 4, 6, 9, 2, 3});
    t.add_column("symbol", Column<std::string>{"AAPL", "GOOG", "AAPL", "GOOG", "AAPL", "MSFT",
                                               "AAPL", "GOOG", "MSFT", "AAPL", "GOOG"});
    runtime::TableRegistry reg;
    reg.emplace("t", std::move(t));
    return reg;
}

}  // namespace

TEST_CASE("E2E: parallel serial-morsel matches serial output", "[e2e][parallel]") {
    auto tables = make_pipeline_table();
    const std::size_t grain = 3;  // 11 rows -> 4 morsels

    // Each case is an eligible parallel-map shape: bare filter, fused
    // filter+project, fused filter+update+project, project, and rename.
    const char* cases[] = {
        "t[filter price > 35];",
        "t[filter price > 35, select { price, qty }];",
        "t[filter qty > 2, select { price, notional = price * qty }];",
        "t[select { price, qty }];",
        "t[filter price > 15][rename px = price];",
    };
    for (const auto* src : cases) {
        INFO("query: " << src);
        auto serial = run(src, tables);
        auto parallel = run_parallel(src, tables, grain);
        require_tables_equal(serial, parallel);
    }
}

TEST_CASE("E2E: parallel serial-morsel falls back to serial for ineligible shapes",
          "[e2e][parallel]") {
    auto tables = make_pipeline_table();
    // lag() is not row-local: the pipeline is serial-only, so the seam
    // must leave the query on the untouched serial chain and still succeed.
    auto serial = run("t[select { price, prev = lag(price, 1) }];", tables);
    auto parallel = run_parallel("t[select { price, prev = lag(price, 1) }];", tables, 3);
    require_tables_equal(serial, parallel);
}

TEST_CASE("E2E: parallel serial-morsel preserves metadata and an all-filtered schema",
          "[e2e][parallel]") {
    runtime::Table t;
    t.add_column("ts", Column<std::int64_t>{400, 100, 300, 200, 500});
    t.add_column("value", Column<std::int64_t>{4, 1, 3, 2, 5});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));

    // The Ascribe node is a serial boundary; filter + rename after it is the
    // partitioned pipeline. Renaming the time-index column exercises metadata
    // propagation through every morsel and the final materialization.
    constexpr auto metadata_query = R"(as_timeframe(t, "ts")[filter value > 1][rename time = ts];)";
    auto serial_metadata = run(metadata_query, tables);
    auto pipeline_metadata = run_parallel(metadata_query, tables, 2);
    require_tables_equal(serial_metadata, pipeline_metadata);
    REQUIRE(pipeline_metadata.time_index() == "time");
    REQUIRE(pipeline_metadata.ordering().has_value());
    REQUIRE((*pipeline_metadata.ordering())[0].name == "time");

    // Grain 2 produces three input morsels. Every one is rejected. The
    // serial-morsel validator requires one identified output morsel per input,
    // while final materialization must retain the serial schema and zero rows.
    const char* all_filtered_cases[] = {
        "t[filter value > 99];",
        "t[filter value > 99, select { ts, value }];",
        "t[filter value > 99, select { ts, doubled = value * 2 }];",
    };
    for (const auto* query : all_filtered_cases) {
        INFO("all-filtered query: " << query);
        auto serial_empty = run(query, tables);
        auto pipeline_empty = run_parallel(query, tables, 2);
        require_tables_equal(serial_empty, pipeline_empty);
        REQUIRE(pipeline_empty.columns.size() == 2);
        REQUIRE(pipeline_empty.rows() == 0);
    }
}

TEST_CASE("E2E: parallel serial-morsel handles a zero-row input", "[e2e][parallel]") {
    // A zero-row input still yields exactly one empty schema-carrier morsel
    // (partitioned_morsel_count -> 1), which the SerialMorselOrderValidator must
    // accept, and the result must keep the schema with zero rows.
    runtime::Table t;
    t.add_column("x", Column<std::int64_t>{});
    t.add_column("y", Column<double>{});
    runtime::TableRegistry tables;
    tables.emplace("e", std::move(t));

    const char* cases[] = {
        "e[filter x > 0];",
        "e[filter x > 0, select { x, y }];",
        "e[filter x > 0, select { x, z = y * 2 }];",
        "e[select { x, y }];",
    };
    for (const auto* query : cases) {
        INFO("zero-row query: " << query);
        auto serial = run(query, tables);
        auto pipeline = run_parallel(query, tables, 4);
        require_tables_equal(serial, pipeline);
        REQUIRE(pipeline.rows() == 0);
    }
}

// A left join whose aggregate is a count or sum on the join key takes a fused
// path that aggregates the join output directly, walking past the map nodes
// between the two. It used to walk past FilterProject as well, which dropped
// that node's predicate: the answer came back with a group per join key
// instead of a group per surviving row, silently. The expected values here are
// computed by hand rather than from a second query, because a second query
// canonicalizes to the same shape and would take the same path.
TEST_CASE("E2E: a filter between a left join and its aggregate is not dropped",
          "[e2e][join][aggregate]") {
    runtime::Table left;
    left.add_column("k", Column<std::int64_t>{1, 2, 3});
    runtime::Table right;
    right.add_column("k", Column<std::int64_t>{1, 1, 2});
    right.add_column("v", Column<std::int64_t>{100, 1, 100});
    runtime::TableRegistry tables;
    tables.emplace("l", std::move(left));
    tables.emplace("r", std::move(right));

    // Join rows: (1,100) (1,1) (2,100) (3,null). `v > k` keeps (1,100) and
    // (2,100) — it reads both sides, so no pushdown can move it below the
    // join. Grouping the survivors by k: k=1 sums to 1, k=2 sums to 2, and k=3
    // is gone entirely.
    const auto* src =
        "(l left join r on k)[filter v > k][select { k, v }][select { n = sum(k) }, by k];";
    auto out = run(src, tables);
    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "k") == std::vector<std::int64_t>{1, 2});
    CHECK(col_i64(out, "n") == std::vector<std::int64_t>{1, 2});

    // The same, in parallel: the rewrite lives on both the chunked and the
    // interpreter side and both walked the same way.
    auto parallel = run_parallel(src, tables, 2);
    require_tables_equal(out, parallel);
}

// The same rewrite, and the other half of what it used to assume: an update
// between the join and the aggregate computes a column the join output does not
// have. It used to walk past that update and remap the aggregate onto whatever
// single column the field referenced, which is right for exactly one shape --
// the `Int64(col is not null)` flag `count(col)` lowers to -- and wrong for any
// field that computes a value. `w = v * 2` failed outright ("aggregate column
// not found: w"); summing `v` in its place would have been worse, since it
// would have answered.
TEST_CASE("E2E: an update between a left join and its aggregate is not bypassed",
          "[e2e][join][aggregate]") {
    runtime::Table left;
    left.add_column("k", Column<std::int64_t>{1, 2, 3});
    runtime::Table right;
    right.add_column("k", Column<std::int64_t>{1, 1, 2});
    right.add_column("v", Column<std::int64_t>{100, 1, 100});
    runtime::TableRegistry tables;
    tables.emplace("l", std::move(left));
    tables.emplace("r", std::move(right));

    // Join rows: (1,100) (1,1) (2,100) (3,null). Doubling v and summing by k:
    // k=1 -> 200+2, k=2 -> 200, k=3 -> null doubled is null, so the sum of an
    // all-null group.
    const auto* src = "(l left join r on k)[update { w = v * 2 }][select { n = sum(w) }, by k];";
    auto out = run(src, tables);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "k") == std::vector<std::int64_t>{1, 2, 3});
    const auto* sums = std::get_if<Column<std::int64_t>>(out.find("n"));
    REQUIRE(sums != nullptr);
    CHECK((*sums)[0] == 202);
    CHECK((*sums)[1] == 200);

    require_tables_equal(out, run_parallel(src, tables, 2));
}

// And the shape the fast path exists for still takes it: `count(col)` over a
// left join, which lowers to that flag update plus a sum. This is the case the
// vetting must keep admitting -- a rule that declined everything would pass the
// test above and quietly cost the queries this rewrite was written for.
TEST_CASE("E2E: count over a left join still uses the fused rewrite", "[e2e][join][aggregate]") {
    runtime::Table left;
    left.add_column("k", Column<std::int64_t>{1, 2, 3});
    runtime::Table right;
    right.add_column("k", Column<std::int64_t>{1, 1, 2});
    right.add_column("v", Column<std::int64_t>{100, 1, 100});
    runtime::TableRegistry tables;
    tables.emplace("l", std::move(left));
    tables.emplace("r", std::move(right));

    // k=1 matches twice, k=2 once, k=3 not at all — and an unmatched left row
    // counts zero, which is the whole point of counting the right column.
    const auto* src = "(l left join r on k)[select { n = count(v) }, by k];";
    auto out = run(src, tables);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "k") == std::vector<std::int64_t>{1, 2, 3});
    CHECK(col_i64(out, "n") == std::vector<std::int64_t>{2, 1, 0});
    require_tables_equal(out, run_parallel(src, tables, 2));
}

// The fused count addresses a dense left key range directly and keeps a map
// for sparse keys. Both are checked against hand-computed counts, over the
// same shape scaled apart: unsorted and negative left keys, right keys in a
// gap of the range, below it and above it, and null counted values.
TEST_CASE("E2E: fused left-join count over dense and sparse keys", "[e2e][join][aggregate]") {
    const auto* src = "(l left join r on k)[select { n = count(v) }, by k];";
    for (const std::int64_t scale : {std::int64_t{1}, std::int64_t{1'000'000'000}}) {
        INFO("scale=" << scale);
        const auto s = [scale](std::int64_t key) { return key * scale; };
        runtime::Table left;
        left.add_column("k", Column<std::int64_t>{s(5), s(-2), s(3), s(9), s(0)});
        runtime::Table right;
        right.add_column("k", Column<std::int64_t>{s(3), s(3), s(-2), s(9), s(4), s(-7), s(20),
                                                   s(5), s(3), s(0)});
        right.add_column(
            "v", Column<std::int64_t>{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
            runtime::ValidityBitmap{true, true, true, true, true, true, true, false, false, true});
        runtime::TableRegistry tables;
        tables.emplace("l", std::move(left));
        tables.emplace("r", std::move(right));

        // 5: its one match is null. -2: one. 3: three matches, one null. 9: one.
        // 0: one. 4, -7 and 20 match no left key.
        auto out = run(src, tables);
        CHECK(col_i64(out, "k") == std::vector<std::int64_t>{s(5), s(-2), s(3), s(9), s(0)});
        CHECK(col_i64(out, "n") == std::vector<std::int64_t>{0, 1, 2, 1, 1});
        require_tables_equal(out, run_parallel(src, tables, 2, 4));
    }
}

// A repeated left key cannot be fused (one output row per key), dense or not:
// the ordinary join runs, so each copy of key 1 meets both right rows.
TEST_CASE("E2E: fused left-join count declines repeated left keys", "[e2e][join][aggregate]") {
    const auto* src = "(l left join r on k)[select { n = count(v) }, by k];";
    for (const std::int64_t scale : {std::int64_t{1}, std::int64_t{1'000'000'000'000}}) {
        INFO("scale=" << scale);
        runtime::Table left;
        left.add_column("k", Column<std::int64_t>{scale, 2 * scale, scale});
        runtime::Table right;
        right.add_column("k", Column<std::int64_t>{scale, scale, 2 * scale});
        right.add_column("v", Column<std::int64_t>{1, 2, 3});
        runtime::TableRegistry tables;
        tables.emplace("l", std::move(left));
        tables.emplace("r", std::move(right));

        auto out = run(src, tables);
        CHECK(col_i64(out, "k") == std::vector<std::int64_t>{scale, 2 * scale});
        CHECK(col_i64(out, "n") == std::vector<std::int64_t>{4, 1});
        require_tables_equal(out, run_parallel(src, tables, 2, 4));
    }
}

// A key that is not Int64 is planned as the fusion but declined at run time,
// so it takes the same ordinary path.
TEST_CASE("E2E: fused left-join count declines a String key", "[e2e][join][aggregate]") {
    runtime::Table left;
    left.add_column("k", Column<std::string>{"a", "b", "c"});
    runtime::Table right;
    right.add_column("k", Column<std::string>{"a", "a", "b", "z"});
    right.add_column("v", Column<std::int64_t>{1, 2, 3, 4});
    runtime::TableRegistry tables;
    tables.emplace("l", std::move(left));
    tables.emplace("r", std::move(right));

    const auto* src = "(l left join r on k)[select { n = count(v) }, by k];";
    auto out = run(src, tables);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "n") == std::vector<std::int64_t>{2, 1, 0});
    require_tables_equal(out, run_parallel(src, tables, 2, 4));
}

TEST_CASE("E2E: a column-less row scaffold survives the parallel path", "[e2e][parallel]") {
    // A `Table(n)` scaffold carries its row count in `logical_rows` with no
    // columns, which is the shape most likely to be dropped by a path that
    // reasons about columns.
    //
    // It no longer runs over morsels. The plan is Project(Update(Scan)): the
    // update bounds the parallel prefix now, leaving a prefix of just the
    // project, and a metadata-only chain has no per-row work to spread
    // (NoRowWork). Both of those are deliberate, so this asserts the reason
    // — a different reason would mean something else changed. The morsel
    // source's own column-less handling is covered in test_operator.cpp.
    {
        auto parsed = parser::parse("Table(3)[select { c = 1 }];");
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        const auto plan =
            runtime::physical::plan_physical(**lowered, runtime::TableRegistry{}, nullptr);
        CHECK(plan.mode == runtime::physical::PipelineMode::Serial);
        CHECK(plan.serial_reason == runtime::physical::SerialOnlyReason::NoRowWork);
    }
    auto serial = run("Table(3)[select { c = 1 }];", {});
    auto parallel = run_parallel("Table(3)[select { c = 1 }];", {}, 2);
    require_tables_equal(serial, parallel);
    REQUIRE(parallel.rows() == 3);
    CHECK(col_i64(parallel, "c") == std::vector<std::int64_t>{1, 1, 1});
}

// --- Phase 1 worker-pool pipeline equivalence ----------------------------------
//
// Same pipeline, now fanned out across worker threads and reassembled by the
// ordered merger. The contract is unchanged and absolute: byte-identical to the
// serial result, for every worker count and every morsel grain. Anything else
// would mean the merger, not the map, decides the answer.

namespace {

// Wide enough that a small grain produces far more morsels than the in-flight
// ring holds, so the merger's backpressure and slot reuse are actually
// exercised rather than skipped by a one-pass fit. Nulls land at irregular
// positions so they straddle range boundaries at every grain.
auto make_wide_pipeline_table(std::size_t rows) -> runtime::TableRegistry {
    Column<std::int64_t> price;
    Column<std::int64_t> qty;
    Column<std::string> symbol;
    price.reserve(rows);
    qty.reserve(rows);
    symbol.reserve(rows);
    runtime::ValidityBitmap qty_valid;
    qty_valid.reserve(rows);
    const char* symbols[] = {"AAPL", "GOOG", "MSFT"};
    for (std::size_t i = 0; i < rows; ++i) {
        price.push_back(static_cast<std::int64_t>((i * 37) % 1000));
        qty.push_back(static_cast<std::int64_t>(i % 13));
        symbol.push_back(symbols[i % 3]);
        qty_valid.push_back(i % 7 != 3);
    }
    runtime::Table t;
    t.add_column("price", std::move(price));
    t.add_column("qty", std::move(qty));
    t.add_column("symbol", std::move(symbol));
    t.columns[1].validity = ibex::runtime::Nullness::fresh(std::move(qty_valid));

    runtime::TableRegistry reg;
    reg.emplace("t", std::move(t));
    return reg;
}

}  // namespace

TEST_CASE("E2E: morsel pipeline on worker threads matches serial output", "[e2e][parallel]") {
    auto tables = make_wide_pipeline_table(1000);

    // A select/rename above a filter rides in the filter's pipeline, which is why
    // Project and Rename stay ParallelMap even though a chain of only those is
    // refused.
    const char* cases[] = {
        "t[filter price > 350];",
        "t[filter price > 350, select { price, qty }];",
        "t[filter qty > 2, select { price, notional = price * qty }];",
        "t[filter price > 150][rename px = price];",
        "t[filter price > 150][select { price, qty }];",
        "t[filter price > 995];",  // very selective: most morsels are empty
    };
    for (const auto* src : cases) {
        INFO("query: " << src);
        auto serial = run(src, tables);
        // Grains chosen so morsel counts (143, 34, 8) bracket the ring window,
        // and worker counts that both divide and do not divide them.
        for (const std::size_t grain : {7U, 30U, 128U}) {
            for (const std::size_t threads : {2U, 3U, 8U}) {
                INFO("grain " << grain << ", threads " << threads);
                require_tables_equal(serial, run_on_workers(src, tables, grain, threads));
            }
        }
    }
}

TEST_CASE("E2E: a bounded morsel producer leaves room for downstream work",
          "[e2e][parallel][morsel_reservation]") {
    auto& pool = runtime::process_worker_pool();
    if (pool.size() < 3) {
        SKIP("requires at least three pool workers");
    }
    auto tables = make_wide_pipeline_table(7 * (pool.size() * 4 + 1));
    // A computed selection requires the fused map chain rather than the
    // two-phase filter, so the bounded ring is actually exercised.
    auto parsed = parser::parse("t[filter price > 0, select { value = price + 1, qty }];");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    runtime::ExecutionContext exec;
    exec.parallel_threads = pool.size();
    exec.parallel_grain = 7;
    exec.parallel_min_rows = 0;
    runtime::ParallelPipelineStats stats;
    exec.parallel_stats = &stats;
    auto plan = runtime::physical::plan_physical(**lowered, tables, nullptr);
    auto built = runtime::pipeline_executor_detail::build_map_pipeline_parallel(
        plan, tables, nullptr, nullptr, exec, nullptr);
    REQUIRE(built.has_value());
    auto op = std::move(*built);
    auto first = op->next();
    REQUIRE(first.has_value());
    REQUIRE(first->has_value());
    REQUIRE(stats.two_phase_filters.load() == 0);
    REQUIRE(stats.parallel_pipelines.load() == 1);

    // Stop consuming: producers eventually fill the ring. A downstream join
    // still needs to complete a pool batch before it can consume again.
    std::atomic<bool> completed{false};
    auto downstream = pool.submit(1, [&](std::size_t) { completed.store(true); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!completed.load() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    const bool completed_before_drain = completed.load();
    // Cancellation frees parked producers even on regression, so this test
    // reports a failure instead of hanging the whole test process.
    op.reset();
    downstream.wait();
    CHECK(completed_before_drain);
}

TEST_CASE("E2E: a row-local update is parallelized inside the operator", "[e2e][parallel]") {
    auto tables = make_wide_pipeline_table(1000);

    // An update is no longer a pipeline (see execution_capability(const Node&)):
    // `update_table` splits the field computation across threads itself, which
    // costs no copies where a morsel pipeline costs two whole-table ones. What
    // has to hold either way is that the answer does not change — including for
    // the shapes that stress it: a field consumed by a later operator, an
    // overwrite of an existing nullable column, and a rename of a computed one.
    // Shapes whose update reaches `update_table`, so the field split is what
    // provides the parallelism.
    const char* split_cases[] = {
        "t[update { n = price * 2 }];",
        "t[update { n = price * qty + 1 }][filter n > 100];",
        "t[update { n = price * 2 }][rename m = n];",
        "t[update { qty = qty + 1 }];",                   // overwrites an existing nullable column
        "t[update { a = price * 2, b = a + 1 }];",        // a later field reads an earlier one
        "t[update { n = pmin(price * qty + 1, 200) }];",  // compiled min + nested arithmetic
        "t[update { flag = price > 100 }];",     // packed Bool windows meet at word boundaries
        "t[update { tag = `sym=${symbol}` }];",  // String windows own byte-prefix slabs
    };
    for (const auto* src : split_cases) {
        INFO("query: " << src);
        auto serial = run(src, tables);
        for (const std::size_t threads : {2U, 8U}) {
            INFO("threads " << threads);
            // grain 7 over 1000 rows is ~143 morsels, so the field evaluation
            // really does fan out — asserted, because a silent fall back to one
            // whole-table evaluation would leave the equality check green.
            runtime::ParallelPipelineStats stats;
            require_tables_equal(serial, run_parallel(src, tables, 7, threads, &stats));
            CHECK(stats.parallel_fields.load() > 0);
            if (std::string_view(src) != "t[update { flag = price > 100 }];" &&
                std::string_view(src) != "t[update { tag = `sym=${symbol}` }];") {
                CHECK(stats.parallel_direct_numeric_fields.load() > 0);
            }
        }
    }

    // `filter … update … select` canonicalizes to the fused FilterUpdateProject,
    // which is filter-shaped — its cardinality is data-dependent, so it stays an
    // pipeline and its update never reaches `update_table`. Equality is all that
    // is claimed here.
    {
        const auto* src = "t[filter price > 100][update { n = price - qty }][select { price, n }];";
        INFO("query: " << src);
        auto serial = run(src, tables);
        for (const std::size_t threads : {2U, 8U}) {
            INFO("threads " << threads);
            require_tables_equal(serial, run_on_workers(src, tables, 7, threads));
        }
    }
}

// Baseline for the extern Series<T> work (plans/extern-series-arguments-plan.md,
// Phase 0): a row-local scalar extern inside `update`, over enough rows that a
// native expression would fan out across morsels.
TEST_CASE("E2E: a row-local scalar extern in a parallel update", "[e2e][parallel][extern]") {
    const auto tables = make_wide_pipeline_table(1000);

    std::atomic<std::size_t> calls{0};
    std::mutex threads_mutex;
    std::set<std::thread::id> threads_seen;
    runtime::ExternRegistry externs;
    externs.register_scalar(
        "plus_one", runtime::ScalarKind::Int,
        [&](const runtime::ExternArgs& args) -> std::expected<runtime::ExternValue, std::string> {
            calls.fetch_add(1, std::memory_order_relaxed);
            {
                const std::scoped_lock lock(threads_mutex);
                threads_seen.insert(std::this_thread::get_id());
            }
            return runtime::ExternValue{std::get<std::int64_t>(args.front()) + 1};
        });

    const auto* src = "t[update { n = plus_one(price) }];";
    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());

    auto serial = runtime::interpret(*lowered.value(), tables, nullptr, &externs);
    REQUIRE(serial.has_value());
    CHECK(calls.load() == 1000);
    const auto* price = serial->find("price");
    const auto* n = serial->find("n");
    REQUIRE(price != nullptr);
    REQUIRE(n != nullptr);
    const auto& prices = std::get<Column<std::int64_t>>(*price);
    const auto& ns = std::get<Column<std::int64_t>>(*n);
    for (std::size_t row = 0; row < 1000; ++row) {
        REQUIRE(ns[row] == prices[row] + 1);
    }

    calls = 0;
    threads_seen.clear();
    runtime::ExecutionContext exec;
    exec.parallel_grain = 7;
    exec.parallel_threads = 8;
    exec.parallel_min_rows = 0;
    runtime::ParallelPipelineStats stats;
    exec.parallel_stats = &stats;
    auto parallel = runtime::interpret(*lowered.value(), tables, nullptr, &externs, nullptr, exec);
    REQUIRE(parallel.has_value());
    require_tables_equal(*serial, *parallel);
    CHECK(calls.load() == 1000);
    // Every expression gate refuses an unknown callee, so the extern runs
    // serially over the whole input on one thread. The registry carries no
    // effects, so this is what keeps an effectful extern from running
    // concurrently. Column functions must change it deliberately.
    CHECK(stats.parallel_fields.load() == 0);
    CHECK(threads_seen.size() == 1);
}

// An extern called in a filter predicate, in every shape a filter is built as:
// alone, fused with a select, with head/tail, under a `where` guard, and in a
// `case`. The filter evaluator used to drop the extern registry, so each of
// these failed with "unknown function in expression".
TEST_CASE("E2E: an extern in a filter predicate", "[e2e][extern]") {
    runtime::Table t;
    t.add_column("n", Column<std::int64_t>{1, 2, 3, 4, 6});
    t.add_column("x", Column<double>{1.5, 2.0, 3.0, 4.0, 5.0});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));

    runtime::ExternRegistry externs;
    externs.register_scalar(
        "is_even", runtime::ScalarKind::Bool,
        [](const runtime::ExternArgs& args) -> std::expected<runtime::ExternValue, std::string> {
            return runtime::ExternValue{
                runtime::ScalarValue{std::get<std::int64_t>(args.front()) % 2 == 0}};
        });

    CHECK(col_i64(run("t[filter is_even(n)];", tables, nullptr, &externs), "n") ==
          std::vector<std::int64_t>{2, 4, 6});
    CHECK(col_i64(run("t[filter is_even(n) && x > 2.5, select { n }];", tables, nullptr, &externs),
                  "n") == std::vector<std::int64_t>{4, 6});
    CHECK(col_i64(run("t[filter is_even(n), head 2];", tables, nullptr, &externs), "n") ==
          std::vector<std::int64_t>{2, 4});
    CHECK(col_i64(run("t[filter is_even(n), tail 1];", tables, nullptr, &externs), "n") ==
          std::vector<std::int64_t>{6});
    CHECK(col_i64(run("t[filter is_even(n)][update { m = n * 10 }][select { m }];", tables, nullptr,
                      &externs),
                  "m") == std::vector<std::int64_t>{20, 40, 60});
    CHECK(col_i64(run("t[where is_even(n) update { n = 0 }];", tables, nullptr, &externs), "n") ==
          std::vector<std::int64_t>{1, 0, 3, 0, 0});
    CHECK(col_i64(run("t[update { e = case { is_even(n) => 1, else => 0 } }];", tables, nullptr,
                      &externs),
                  "e") == std::vector<std::int64_t>{0, 1, 0, 1, 1});
}

// A `Series<T>` extern argument through lowering and the interpreter: one whole
// column, from a list literal, a let-bound list, or a typed `[]` default.
TEST_CASE("E2E: a Series extern argument reaches the extern as one column", "[e2e][extern]") {
    std::vector<std::vector<std::int64_t>> received;
    runtime::ExternRegistry externs;
    externs.register_table(
        "scaled",
        [&](const runtime::ExternArgs& args) -> std::expected<runtime::ExternValue, std::string> {
            auto values = args.column_as<std::int64_t>(0);
            if (!values.has_value()) {
                return std::unexpected(values.error());
            }
            const auto scale = std::get<std::int64_t>(args.at(1));
            std::vector<std::int64_t> copy;
            Column<std::int64_t> out;
            for (const auto value : **values) {
                copy.push_back(value);
                out.push_back(value * scale);
            }
            received.push_back(std::move(copy));
            runtime::Table t;
            t.add_column("v", std::move(out));
            return runtime::ExternValue{std::move(t)};
        });
    const std::string decl =
        "extern fn scaled(values: Series<Int> = [], scale: Int = 1) -> DataFrame from "
        "\"fake.hpp\";\n";
    const runtime::TableRegistry tables;

    CHECK(col_i64(run(decl + "scaled([1, 2, 3], scale = 10);", tables, nullptr, &externs), "v") ==
          std::vector<std::int64_t>{10, 20, 30});
    CHECK(run(decl + "scaled();", tables, nullptr, &externs).rows() == 0);
    CHECK(col_i64(run(decl + "let xs = [4, 5];\nscaled(xs);", tables, nullptr, &externs), "v") ==
          std::vector<std::int64_t>{4, 5});
    REQUIRE(received.size() == 3);
    CHECK(received[1].empty());

    // Rejected while lowering, before any call.
    const auto lowering_error = [&](const std::string& src) {
        auto parsed = parser::parse(decl + src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE_FALSE(lowered.has_value());
        return lowered.error().message;
    };
    CHECK(lowering_error("scaled([1.5]);").contains("wrong type"));
    CHECK(lowering_error("scaled([1, null]);").contains("cannot hold a null"));
    CHECK(lowering_error("scaled(7);").contains("expects a Series argument"));
    CHECK(lowering_error("scaled([1], scale = [2]);").contains("expects a scalar, not a list"));
    CHECK(received.size() == 3);
}

// A column function (`-> Series<T>`, SPEC.md Section 11.3) is called once over
// the rows of a materialized input, on one thread, however many workers the
// query has: every expression gate refuses an extern call, so the field is
// evaluated whole (plans/extern-series-arguments-plan.md, decision 6).
TEST_CASE("E2E: a column function is called once over the rows", "[e2e][extern][parallel]") {
    const auto tables = make_wide_pipeline_table(1000);
    std::atomic<std::size_t> calls{0};
    std::atomic<std::size_t> rows_seen{0};
    std::mutex threads_mutex;
    std::set<std::thread::id> threads_seen;
    runtime::ExternRegistry externs;
    externs.register_column(
        "twice", runtime::ScalarKind::Int,
        [&](const runtime::ExternArgs& args,
            std::size_t rows) -> std::expected<runtime::ExternColumn, std::string> {
            calls.fetch_add(1, std::memory_order_relaxed);
            rows_seen.fetch_add(rows, std::memory_order_relaxed);
            {
                const std::scoped_lock lock(threads_mutex);
                threads_seen.insert(std::this_thread::get_id());
            }
            auto values = args.column_as<std::int64_t>(0);
            if (!values.has_value()) {
                return std::unexpected(values.error());
            }
            Column<std::int64_t> out;
            out.reserve(rows);
            for (const auto value : **values) {
                out.push_back(value * 2);
            }
            // `qty` has null rows: the function owns them, here null in, null out.
            return runtime::ExternColumn{.column = std::move(out),
                                         .validity = args.columns_validity(rows)};
        });
    const std::string decl = "extern fn twice(x: Series<Int>) -> Series<Int> from \"twice.hpp\";\n";
    auto parsed = parser::parse(decl + "t[update { n = twice(qty) }];");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());

    runtime::ExecutionContext exec;
    exec.parallel_grain = 7;
    exec.parallel_threads = 8;
    exec.parallel_min_rows = 0;
    auto out = runtime::interpret(*lowered.value(), tables, nullptr, &externs, nullptr, exec);
    REQUIRE(out.has_value());
    CHECK(calls.load() == 1);
    CHECK(rows_seen.load() == 1000);
    CHECK(threads_seen.size() == 1);
    const auto* qty = out->find_entry("qty");
    const auto* n = out->find_entry("n");
    REQUIRE(qty != nullptr);
    REQUIRE(n != nullptr);
    const auto& n_validity = n->validity;
    REQUIRE(n_validity.has_value());
    const auto& qtys = std::get<Column<std::int64_t>>(*qty->column);
    const auto& ns = std::get<Column<std::int64_t>>(*n->column);
    if (n_validity.has_value()) {
        for (std::size_t row = 0; row < 1000; ++row) {
            const bool valid = row % 7 != 3;
            REQUIRE((*n_validity)[row] == valid);
            if (valid) {
                REQUIRE(ns[row] == qtys[row] * 2);
            }
        }
    }
}

// What a column function returns is checked, and its arguments are checked
// before it is called.
TEST_CASE("E2E: column function results and arguments are checked", "[e2e][extern]") {
    runtime::Table t;
    t.add_column("x", Column<std::int64_t>{1, 2, 3});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));
    runtime::ExternRegistry externs;
    externs.register_column("short", runtime::ScalarKind::Int,
                            [](const runtime::ExternArgs&,
                               std::size_t) -> std::expected<runtime::ExternColumn, std::string> {
                                return runtime::ExternColumn{.column = Column<std::int64_t>{1},
                                                             .validity = {}};
                            });
    externs.register_column(
        "strings", runtime::ScalarKind::Int,
        [](const runtime::ExternArgs&,
           std::size_t rows) -> std::expected<runtime::ExternColumn, std::string> {
            Column<std::string> out;
            for (std::size_t i = 0; i < rows; ++i) {
                out.push_back("x");
            }
            return runtime::ExternColumn{.column = std::move(out), .validity = {}};
        });
    const std::string decl =
        "extern fn short(x: Series<Int>) -> Series<Int> from \"f.hpp\";\n"
        "extern fn strings(x: Series<Int>, k: Int = 1) -> Series<Int> from \"f.hpp\";\n";
    const auto error = [&](const std::string& src) {
        auto parsed = parser::parse(decl + src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        if (!lowered.has_value()) {
            return lowered.error().message;
        }
        auto result = runtime::interpret(*lowered.value(), tables, nullptr, &externs);
        REQUIRE_FALSE(result.has_value());
        return result.error();
    };
    CHECK(error("t[update { y = short(x) }];").contains("returned 1 rows for 3"));
    CHECK(error("t[update { y = strings(x) }];").contains("not of Int64"));
    CHECK(error("t[update { y = strings(x, k = x) }];").contains("same for every row"));
    CHECK(error("t[update { y = strings([1, 2, 3]) }];").contains("not a list"));
}

TEST_CASE("E2E: categorical interpolation writes parallel string windows", "[e2e][parallel]") {
    constexpr std::size_t kRows = 1000;
    Column<Categorical>::codes_storage codes;
    codes.reserve(kRows);
    runtime::ValidityBitmap validity;
    validity.reserve(kRows);
    for (std::size_t row = 0; row < kRows; ++row) {
        codes.push_back(static_cast<Column<Categorical>::code_type>(row % 3));
        validity.push_back(row % 11 != 5);
    }
    runtime::Table table;
    table.add_column(
        "symbol",
        Column<Categorical>{std::vector<std::string>{"AAPL", "GOOG", "MSFT"}, std::move(codes)},
        std::move(validity));
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(table));

    const auto* source = "t[update { label = `sym=${symbol}` }];";
    const auto serial = run(source, tables);
    for (const std::size_t threads : {2U, 8U}) {
        runtime::ParallelPipelineStats stats;
        require_tables_equal(serial, run_parallel(source, tables, 7, threads, &stats));
        CHECK(stats.parallel_fields.load() > 0);
    }
}

TEST_CASE("E2E: temporal interpolation writes parallel string windows", "[e2e][parallel]") {
    constexpr std::size_t kRows = 1000;
    Column<Date> days;
    Column<Timestamp> times;
    runtime::ValidityBitmap day_validity;
    days.reserve(kRows);
    times.reserve(kRows);
    day_validity.reserve(kRows);
    for (std::size_t row = 0; row < kRows; ++row) {
        days.push_back(Date{static_cast<std::int32_t>(row) - 500});
        times.push_back(Timestamp{static_cast<std::int64_t>(row) * 1'000'000'000});
        day_validity.push_back(row % 13 != 4);
    }
    runtime::Table table;
    table.add_column("day", std::move(days), std::move(day_validity));
    table.add_column("time", std::move(times));
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(table));

    const auto* source = "t[update { label = `d=${day} t=${time}` }];";
    const auto serial = run(source, tables);
    for (const std::size_t threads : {2U, 8U}) {
        runtime::ParallelPipelineStats stats;
        require_tables_equal(serial, run_parallel(source, tables, 7, threads, &stats));
        CHECK(stats.parallel_fields.load() > 0);
    }
}

TEST_CASE("E2E: morsel pipeline leaves a non-row-local update serial", "[e2e][parallel]") {
    auto tables = make_wide_pipeline_table(1000);
    // Each of these would be silently wrong per morsel: the transform reads
    // neighbouring rows, and the grouped/guarded forms are not row-local at
    // all. The result must match the serial answer, which means the pipeline
    // declined them. (An ungrouped aggregate in an update is rejected by
    // evaluation itself, so it is covered in the lowerer test instead.)
    const char* cases[] = {
        "t[update { c = cumsum(price) }];",
        "t[update { m = price }, by symbol];",
        "t[where price > 500 update { price = 0 }];",
    };
    for (const auto* src : cases) {
        INFO("query: " << src);
        auto serial = run(src, tables);
        runtime::ParallelPipelineStats stats;
        auto parallel = run_parallel(src, tables, 7, 8, &stats);
        require_tables_equal(serial, parallel);
    }
}

TEST_CASE("E2E: morsel pipeline on worker threads preserves metadata and an empty result",
          "[e2e][parallel]") {
    runtime::Table t;
    Column<std::int64_t> ts;
    Column<std::int64_t> value;
    ts.reserve(200);
    value.reserve(200);
    for (std::size_t i = 0; i < 200; ++i) {
        ts.push_back(static_cast<std::int64_t>(i) * 10);
        value.push_back(static_cast<std::int64_t>(i));
    }
    t.add_column("ts", std::move(ts));
    t.add_column("value", std::move(value));
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));

    // The pipeline runs after the Ascribe barrier; time_index and ordering must
    // survive every morsel and the merge.
    constexpr auto metadata_query = R"(as_timeframe(t, "ts")[filter value > 1][rename time = ts];)";
    auto serial_metadata = run(metadata_query, tables);
    auto pipeline_metadata = run_on_workers(metadata_query, tables, 8, 4);
    require_tables_equal(serial_metadata, pipeline_metadata);
    REQUIRE(pipeline_metadata.time_index() == "time");
    REQUIRE(pipeline_metadata.ordering().has_value());

    // Every morsel is empty: the merger must still see one output morsel per
    // input morsel and the result must keep the serial schema.
    auto serial_empty = run("t[filter value > 9999, select { ts, value }];", tables);
    auto pipeline_empty =
        run_on_workers("t[filter value > 9999, select { ts, value }];", tables, 8, 4);
    require_tables_equal(serial_empty, pipeline_empty);
    REQUIRE(pipeline_empty.columns.size() == 2);
    REQUIRE(pipeline_empty.rows() == 0);
}

namespace {

// Run a pipeline query that fails inside every morsel, optionally with an
// interrupt pending or arriving mid-flight. Returns the reported error.
auto run_failing_pipeline(bool interrupt_before, bool interrupt_during) -> std::string {
    auto tables = make_wide_pipeline_table(200000);
    // A string/number comparison is rejected by the filter at evaluation time,
    // so it is a genuine per-morsel worker failure rather than a build error.
    auto parsed = parser::parse(R"(t[filter price > "a"];)");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());

    runtime::ExecutionContext exec;
    exec.parallel_grain = 64;
    exec.parallel_threads = 4;
    exec.parallel_min_rows = 0;

    if (interrupt_before) {
        runtime::request_interrupt();
    }
    std::thread interrupter;
    if (interrupt_during) {
        interrupter = std::thread([] { runtime::request_interrupt(); });
    }
    auto result = runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
    if (interrupter.joinable()) {
        interrupter.join();
    }
    runtime::clear_interrupt();

    REQUIRE_FALSE(result.has_value());
    return result.error();
}

}  // namespace

TEST_CASE("E2E: morsel pipeline reports a worker failure", "[e2e][parallel]") {
    // Every morsel fails. The pipeline must surface the failure (not hang waiting
    // for a morsel that will never arrive) and must report the same message the
    // serial path does, rather than a thread-timing-dependent one.
    CHECK(run_failing_pipeline(false, false) == "filter: cannot compare string and numeric");
}

TEST_CASE("E2E: morsel pipeline reports interruption over a concurrent worker failure",
          "[e2e][parallel]") {
    // Both conditions hold at once: a pending interrupt and a worker error
    // recorded by every morsel. Cancellation outranks the data error, or Ctrl+C
    // would surface as an arbitrary query error depending on which thread won.
    CHECK(run_failing_pipeline(true, false) == runtime::interrupt_message());

    // The same collision, now genuinely racing: whichever side wins, the query
    // must report one of the two defined answers and must terminate cleanly.
    const std::string raced = run_failing_pipeline(false, true);
    CHECK((raced == runtime::interrupt_message() ||
           raced == "filter: cannot compare string and numeric"));
}

TEST_CASE("E2E: morsel pipeline cancels cleanly when interrupted", "[e2e][parallel]") {
    // A pending interrupt must unwind the pipeline through the usual error
    // channel — cancelling in-flight workers and joining them before the
    // operator (which owns the table they read) is destroyed. The value of the
    // test is that it terminates and does not use freed memory.
    auto tables = make_wide_pipeline_table(1000);
    auto parsed = parser::parse("t[filter price > 350, select { price, qty }];");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());

    runtime::ExecutionContext exec;
    exec.parallel_grain = 7;
    exec.parallel_threads = 4;
    exec.parallel_min_rows = 0;

    runtime::request_interrupt();
    auto result = runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
    runtime::clear_interrupt();

    REQUIRE_FALSE(result.has_value());
    CHECK(result.error() == runtime::interrupt_message());
}

TEST_CASE("E2E: a filter pipeline absorbs its head into a range-evaluating source",
          "[e2e][parallel]") {
    // The zero-copy path is a silent optimization: if `range_filter_head` ever
    // stopped matching, every pipeline would go back to gathering each morsel and
    // the whole suite would still pass. These assertions are the only thing
    // that would notice.
    auto tables = make_wide_pipeline_table(1000);

    SECTION("a filter head is absorbed") {
        runtime::ParallelPipelineStats stats;
        auto pipeline = run_parallel("t[filter price > 350];", tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.range_heads.load() == 1);
        // Absorbing the head must not change the answer.
        require_tables_equal(run("t[filter price > 350];", tables), pipeline);
    }

    SECTION("a filter head still absorbed when operators follow it") {
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 350, select { price, qty }];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.range_heads.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a scalar-call predicate is absorbed once evaluate_field is range-native") {
        // `abs` routes through evaluate_field, whose fused numeric tree and
        // per-row loop are both range-aware. This was deliberately excluded
        // while only the per-row loop was threaded, because declining the fused
        // tree per morsel cost more than gathering.
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter abs(price) > 350];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.range_heads.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a scalar call in one arm of a conjunction is still absorbed") {
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 350 && abs(qty) < 5];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.range_heads.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a whole-column builtin keeps the gathering source") {
        // rolling/cum/lag read neighbouring rows, so a range would change the
        // answer rather than just the cost. Permanently non-range-native — and
        // evaluate_field aborts rather than compute one, so if this ever
        // regressed the abort would fire instead of a wrong answer.
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter lag(price, 1) > 350];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        CHECK(stats.range_heads.load() == 0);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a project head keeps the gathering source") {
        // Project is still a ParallelMap, so it forms a pipeline — but it is not
        // a shape `range_filter_head` absorbs, so it gathers.
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 100][select { price, qty }];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() >= 1);
        require_tables_equal(run(src, tables), pipeline);
    }
}

namespace {

// A table whose every column can be gathered into concurrently: no validity
// bitmap and no `Column<bool>`, both of which pack 64 rows to a word. The
// string column is deliberately variable-width, because that is what forces the
// two-phase pass to prefix-sum *bytes* as well as rows.
auto make_two_phase_table(std::size_t rows) -> runtime::TableRegistry {
    Column<std::int64_t> price;
    Column<double> weight;
    Column<std::string> symbol;
    price.reserve(rows);
    weight.reserve(rows);
    symbol.reserve(rows);
    const char* symbols[] = {"A", "BB", "CCCC", "DDDDDDDD", ""};
    for (std::size_t i = 0; i < rows; ++i) {
        price.push_back(static_cast<std::int64_t>((i * 37) % 1000));
        weight.push_back(static_cast<double>(i) * 0.5);
        symbol.push_back(symbols[i % 5]);
    }
    runtime::Table t;
    t.add_column("price", std::move(price));
    t.add_column("weight", std::move(weight));
    t.add_column("symbol", std::move(symbol));

    runtime::TableRegistry reg;
    reg.emplace("t", std::move(t));
    return reg;
}

}  // namespace

TEST_CASE("E2E: a lone filter pipeline presizes its output instead of merging", "[e2e][parallel]") {
    // The two-phase filter is a silent optimization in the strongest sense: it
    // produces byte-identical output to the ordered merger, so nothing but a
    // counter can tell which one ran. Every section therefore asserts BOTH the
    // path taken and the answer — a `two_phase_filters` assertion alone would
    // pass against a broken gather, and an equality assertion alone would pass
    // against a silent fall back to the merger.
    auto tables = make_two_phase_table(1000);

    SECTION("a bare filter takes the two-phase path") {
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 350];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.two_phase_filters.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a fused projection takes it too") {
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 350, select { symbol, weight }];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.two_phase_filters.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("an empty result presizes to zero rows") {
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 100000];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        CHECK(stats.two_phase_filters.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("keeping every row still lands each morsel at its own offset") {
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price >= 0];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        CHECK(stats.two_phase_filters.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a grain that does not divide the input") {
        // The last morsel is short, so its prefix-sum offset is the one that
        // exposes an off-by-one in the row or byte accounting.
        for (const std::size_t grain : {std::size_t{1}, std::size_t{3}, std::size_t{64},
                                        std::size_t{65}, std::size_t{333}, std::size_t{999}}) {
            runtime::ParallelPipelineStats stats;
            const auto* src = "t[filter price > 200];";
            auto pipeline = run_parallel(src, tables, grain, 4, &stats);
            CAPTURE(grain);
            require_tables_equal(run(src, tables), pipeline);
        }
    }

    SECTION("a metadata-only operator above the filter keeps the fast path") {
        // Rename copies no rows, so it runs once over the finished output
        // rather than forcing the chain back onto the merger.
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 350][rename px = price];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.two_phase_filters.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a chain of metadata-only operators above the filter") {
        runtime::ParallelPipelineStats stats;
        const auto* src =
            "t[filter price > 350][rename px = price][select { px, symbol }][rename s = symbol];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.two_phase_filters.load() == 1);
        // Ordering and time-index metadata has to survive the tail identically
        // to the serial path — which it does by construction, since these are
        // the same two functions the serial path calls.
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a row-touching operator above the filter keeps the ordered merger") {
        // An update computes per row, so it needs the per-morsel chunks the
        // two-phase form does not produce.
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 350][select { doubled = price * 2 }];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        CHECK(stats.two_phase_filters.load() == 0);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a non-range-native predicate keeps the ordered merger") {
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter lag(price, 1) > 350];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        CHECK(stats.two_phase_filters.load() == 0);
        require_tables_equal(run(src, tables), pipeline);
    }
}

namespace {

// A table whose bit-packed columns are the point: `flag` is a `Column<bool>`
// and `qty` carries a validity bitmap. Both store 64 rows per word, so two
// morsels meeting mid-word write the same word.
auto make_bit_packed_table(std::size_t rows) -> runtime::TableRegistry {
    Column<std::int64_t> price;
    Column<std::int64_t> qty;
    Column<bool> flag;
    price.reserve(rows);
    qty.reserve(rows);
    flag.reserve(rows);
    runtime::ValidityBitmap qty_valid;
    qty_valid.reserve(rows);
    for (std::size_t i = 0; i < rows; ++i) {
        price.push_back(static_cast<std::int64_t>((i * 37) % 1000));
        qty.push_back(static_cast<std::int64_t>(i % 13));
        // Deliberately irregular against 64 and against any grain below, so a
        // lost or misplaced bit changes the answer rather than cancelling out.
        flag.push_back(i % 3 == 0);
        qty_valid.push_back(i % 7 != 3);
    }
    runtime::Table t;
    t.add_column("price", std::move(price));
    t.add_column("qty", std::move(qty));
    t.add_column("flag", std::move(flag));
    t.columns[1].validity = ibex::runtime::Nullness::fresh(std::move(qty_valid));

    runtime::TableRegistry reg;
    reg.emplace("t", std::move(t));
    return reg;
}

}  // namespace

namespace {

// A TimeFrame with `groups` symbols interleaved in time order, which is the
// precondition the per-group rolling buffer relies on.
auto make_grouped_window_table(std::size_t rows, std::size_t groups) -> runtime::TableRegistry {
    Column<Timestamp> ts;
    Column<std::string> symbol;
    Column<double> price;
    ts.reserve(rows);
    symbol.reserve(rows);
    price.reserve(rows);
    for (std::size_t i = 0; i < rows; ++i) {
        ts.push_back(Timestamp{static_cast<std::int64_t>(i) * 1'000'000LL});
        symbol.push_back("S" + std::to_string(i % groups));
        price.push_back(static_cast<double>((i * 37) % 100) + 0.5);
    }
    runtime::Table t;
    t.add_column("ts", std::move(ts));
    t.add_column("symbol", std::move(symbol));
    t.add_column("price", std::move(price));
    t.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry reg;
    reg.emplace("t", std::move(t));
    return reg;
}

}  // namespace

TEST_CASE("E2E: a grouped windowed update spreads its groups across threads", "[e2e][parallel]") {
    // Parallelism here is across GROUPS, because a group's rolling buffer must
    // not cross a group boundary. Both directions are asserted via the counter:
    // the output is identical either way, so a gate that silently stopped
    // matching would cost the parallelism with every value test still green.
    const auto* src =
        "t[ select { price = price, open = first(price), close = last(price) },"
        "   by symbol, window 10s ];";

    auto run_grouped = [&](const runtime::TableRegistry& tables, std::size_t threads,
                           runtime::ParallelPipelineStats& stats) {
        auto parsed = parser::parse(src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        runtime::ExecutionContext exec;
        exec.parallel_threads = threads;
        exec.parallel_min_rows = 0;
        exec.parallel_stats = &stats;
        auto result = runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
        REQUIRE(result.has_value());
        return std::move(*result);
    };

    SECTION("several groups fan out and match the serial answer") {
        auto tables = make_grouped_window_table(4000, 8);
        runtime::ParallelPipelineStats stats;
        auto parallel = run_grouped(tables, 4, stats);
        CHECK(stats.parallel_group_windows.load() == 1);
        require_tables_equal(run(src, tables), parallel);
    }

    SECTION("a single group has nothing to spread") {
        // The cap is the group count, not the thread count -- worth asserting,
        // because it is the reason this optimization does nothing for a
        // low-cardinality key however many cores are free.
        auto tables = make_grouped_window_table(4000, 1);
        runtime::ParallelPipelineStats stats;
        auto parallel = run_grouped(tables, 4, stats);
        CHECK(stats.parallel_group_windows.load() == 0);
        require_tables_equal(run(src, tables), parallel);
    }

    SECTION("one thread stays serial") {
        auto tables = make_grouped_window_table(4000, 8);
        runtime::ParallelPipelineStats stats;
        auto parallel = run_grouped(tables, 1, stats);
        CHECK(stats.parallel_group_windows.load() == 0);
        require_tables_equal(run(src, tables), parallel);
    }

    SECTION("a null group key forms its own group") {
        // Asserted on VALUES, not by comparing the parallel path against the
        // serial one: both now share the in-place key path, so a
        // parallel-vs-serial check could not see the grouping itself changing.
        // Six rows inside one window, alternating "A" and a null symbol:
        //   group A    -> rows 0,2,4, prices 1,3,5 -> first = 1
        //   group null -> rows 1,3,5, prices 2,4,6 -> first = 2
        // A null key merging into the empty-string group would give 1 for every
        // row; a null key merging into no group at all would give each row its
        // own price.
        Column<Timestamp> ts;
        Column<std::string> symbol;
        Column<double> price;
        runtime::ValidityBitmap symbol_valid;
        for (std::size_t i = 0; i < 6; ++i) {
            ts.push_back(Timestamp{static_cast<std::int64_t>(i) * 1'000'000'000LL});
            symbol.push_back(i % 2 == 0 ? "A" : "");
            price.push_back(static_cast<double>(i + 1));
            symbol_valid.push_back(i % 2 == 0);
        }
        runtime::Table t;
        t.add_column("ts", std::move(ts));
        t.add_column("symbol", std::move(symbol));
        t.add_column("price", std::move(price));
        t.columns[1].validity = ibex::runtime::Nullness::fresh(std::move(symbol_valid));
        t.set_properties(ibex::runtime::TableProperties::time_frame("ts"));
        runtime::TableRegistry tables;
        tables.emplace("t", std::move(t));

        auto result = run("t[ select { open = first(price) }, by symbol, window 10s ];", tables);
        const auto* open = result.find("open");
        REQUIRE(open != nullptr);
        const auto* col = std::get_if<Column<double>>(open);
        REQUIRE(col != nullptr);
        REQUIRE(col->size() == 6);
        // Group-major output: the three "A" rows (input 0, 2, 4), then the
        // three null-symbol rows (input 1, 3, 5). Every row's `open` is its own
        // group's first price, so 1.0 for A and 2.0 for the null group.
        CHECK((*col)[0] == 1.0);
        CHECK((*col)[1] == 1.0);
        CHECK((*col)[2] == 1.0);
        CHECK((*col)[3] == 2.0);
        CHECK((*col)[4] == 2.0);
        CHECK((*col)[5] == 2.0);
    }

    SECTION("a generator field refuses to run groups concurrently") {
        // `rand_*` draws from one shared stream, so running groups out of order
        // would change the ANSWER, not just the timing. This is the section
        // that would catch someone widening the gate to "any builtin".
        auto tables = make_grouped_window_table(4000, 8);
        const auto* gen_src =
            "t[ select { price = price, noise = rand_normal(0, 1), open = first(price) },"
            "   by symbol, window 10s ];";
        auto parsed = parser::parse(gen_src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        runtime::ExecutionContext exec;
        exec.parallel_threads = 4;
        exec.parallel_min_rows = 0;
        runtime::ParallelPipelineStats stats;
        exec.parallel_stats = &stats;
        auto result = runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
        REQUIRE(result.has_value());
        CHECK(stats.parallel_group_windows.load() == 0);
    }
}

TEST_CASE("E2E: the pipeline size gate is a row floor", "[e2e][parallel]") {
    // Asserted in both directions on the SAME table, varying only the
    // threshold: a gate that never fired and a gate that always fired would
    // each pass a one-sided test.
    auto tables = make_wide_pipeline_table(1000);  // 1000 rows x 3 columns
    const auto* src = "t[filter price > 350];";

    auto run_with_row_gate = [&](std::size_t min_rows, runtime::ParallelPipelineStats& stats) {
        auto parsed = parser::parse(src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        runtime::ExecutionContext exec;
        exec.parallel_grain = 7;
        exec.parallel_threads = 4;
        exec.parallel_min_rows = min_rows;
        exec.parallel_stats = &stats;
        auto result = runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
        REQUIRE(result.has_value());
        return std::move(*result);
    };

    SECTION("enough rows fans out") {
        runtime::ParallelPipelineStats stats;
        auto pipeline = run_with_row_gate(1000, stats);  // 1000 rows >= 1000
        CHECK(stats.parallel_pipelines.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("too few rows stays serial, and still answers identically") {
        runtime::ParallelPipelineStats stats;
        auto pipeline = run_with_row_gate(1001, stats);  // 1000 rows < 1001
        CHECK(stats.parallel_pipelines.load() == 0);
        CHECK(stats.serial_pipelines.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }
}

TEST_CASE("E2E: a bit-packed output column is gathered into concurrently", "[e2e][parallel]") {
    // Disjoint output ROWS are disjoint MEMORY only for columns storing at
    // least one addressable unit per row. A validity bitmap and a
    // `Column<bool>` pack 64 rows into a word, so two morsels meeting mid-word
    // read-modify-write the same word. Rather than excluding those shapes, the
    // gather zero-fills the destination, only ever sets bits, and OR-s the (at
    // most two) words it can share with a neighbour in atomically.
    SECTION("a nullable column takes the two-phase path") {
        auto tables = make_wide_pipeline_table(1000);
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 350];";  // keeps nullable `qty`
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.two_phase_filters.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("a bool column takes the two-phase path") {
        auto tables = make_bit_packed_table(1000);
        runtime::ParallelPipelineStats stats;
        const auto* src = "t[filter price > 350];";
        auto pipeline = run_parallel(src, tables, 7, 4, &stats);
        REQUIRE(stats.parallel_pipelines.load() == 1);
        CHECK(stats.two_phase_filters.load() == 1);
        require_tables_equal(run(src, tables), pipeline);
    }

    SECTION("thousands of mid-word morsel boundaries under contention") {
        // The sizing is the test. A 1000-row table has too few boundaries and
        // too short a window for two threads to collide, so it passes whether
        // or not the shared words are written atomically — verified, by
        // mutation, when the gate refused these columns outright. This uses a
        // grain that is coprime with 64 so essentially every boundary lands
        // mid-word, and enough morsels that adjacent ones are in flight
        // together on 8 threads.
        auto tables = make_bit_packed_table(50000);
        const auto* src = "t[filter qty > 2];";
        auto serial = run(src, tables);
        for (int attempt = 0; attempt < 3; ++attempt) {
            CAPTURE(attempt);
            runtime::ParallelPipelineStats stats;
            auto pipeline = run_parallel(src, tables, 37, 8, &stats);
            REQUIRE(stats.two_phase_filters.load() == 1);
            require_tables_equal(serial, pipeline);
        }
    }
}

// A grouped update used to collect only the columns its fields APPENDED, so a
// field overwriting an existing column was evaluated -- and visible to later
// fields in the same block -- but never written back to the result. The
// ungrouped paths applied it, so the three disagreed on the same source text.
TEST_CASE("E2E: a grouped update writes back overwritten columns", "[e2e][update][by]") {
    runtime::Table t;
    t.add_column("sym", Column<std::string>{"a", "a", "b", "b"});
    t.add_column("p", Column<double>{1.0, 2.0, 3.0, 4.0});
    const runtime::TableRegistry tables{{"t", t}};

    SECTION("overwrite alongside a new column") {
        auto out = run("t[update { p = 99.0, r = cumsum(p) }, by sym];", tables);
        CHECK(col_dbl(out, "p") == std::vector<double>{99.0, 99.0, 99.0, 99.0});
        // The new column saw the overwritten value, which is what made the
        // dropped write so easy to miss: `r` looked right while `p` did not.
        CHECK(col_dbl(out, "r") == std::vector<double>{99.0, 198.0, 99.0, 198.0});
    }

    SECTION("an update of only existing columns is legal") {
        // This used to fail outright with "produced no new columns".
        auto out = run("t[update { p = p * 10.0 }, by sym];", tables);
        CHECK(col_dbl(out, "p") == std::vector<double>{10.0, 20.0, 30.0, 40.0});
    }

    SECTION("the ungrouped path agrees") {
        auto grouped = run("t[update { p = p * 10.0 }, by sym];", tables);
        auto ungrouped = run("t[update { p = p * 10.0 }];", tables);
        CHECK(col_dbl(grouped, "p") == col_dbl(ungrouped, "p"));
    }
}

TEST_CASE("E2E: a grouped windowed update writes back overwritten columns",
          "[e2e][update][by][window]") {
    runtime::Table t;
    t.add_column("sym", Column<std::string>{"a", "a", "b", "b"});
    t.add_column("ts", Column<Timestamp>{Timestamp{0}, Timestamp{60'000'000'000}, Timestamp{0},
                                         Timestamp{60'000'000'000}});
    t.add_column("p", Column<double>{1.0, 2.0, 3.0, 4.0});
    const runtime::TableRegistry tables{{"t", t}};

    SECTION("overwrite alongside a new column") {
        auto out =
            run("let tf = as_timeframe(t, \"ts\");\n"
                "tf[window 5m, by sym, update { p = 99.0, r = rolling_mean(p) }];",
                tables);
        CHECK(col_dbl(out, "p") == std::vector<double>{99.0, 99.0, 99.0, 99.0});
        CHECK(col_dbl(out, "r") == std::vector<double>{99.0, 99.0, 99.0, 99.0});
    }

    SECTION("a rolling result may overwrite its own source column") {
        auto out =
            run("let tf = as_timeframe(t, \"ts\");\n"
                "tf[window 5m, by sym, update { p = rolling_mean(p) }];",
                tables);
        // Per group: first row is its own mean, second is the mean of both.
        CHECK(col_dbl(out, "p") == std::vector<double>{1.0, 1.5, 3.0, 3.5});
    }
}

TEST_CASE("E2E: a TimeFrame on a Date index can be ascribed", "[e2e][timeframe]") {
    // Built in the script, so that the ascription is checked against the
    // inferred schema as well as the value.
    auto out =
        run("let t = Table(3)[update { day = Date(3 - seq(0)), v = 30 - 10 * seq(0) }];\n"
            "as_timeframe(t, day) as TimeFrame<{ day: Date, v: Int64 }>;",
            {});
    CHECK(std::holds_alternative<Column<Date>>(*out.find("day")));
    CHECK(out.time_index() == "day");
    CHECK(col_i64(out, "v") == std::vector<std::int64_t>{10, 20, 30});
}

TEST_CASE("E2E: a rejected built-in table call is an error, not a side-effect call",
          "[e2e][lower]") {
    const auto error_of = [](const std::string& call) {
        auto parsed = parser::parse("let d = Table(2)[update { x = seq(0) }];\n" + call + ";");
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        INFO(call);
        REQUIRE_FALSE(lowered.has_value());
        return lowered.error().message;
    };
    CHECK(error_of("as_timeframe(d)") == "as_timeframe expects 2 arguments");
    CHECK(error_of("rbind(d)") == "rbind expects at least 2 table arguments");
    CHECK(error_of("columns(d, d)") == "columns expects exactly 1 argument");
    CHECK(error_of("matmul(d)") == "matmul expects exactly 2 arguments");
    CHECK(error_of("collect(d, d)") == "collect expects exactly 1 argument");

    // Nor is it a scalar to a script or to the compiler.
    auto statement = parser::parse("let d = Table(2);\nrbind(d);");
    REQUIRE(statement.has_value());
    auto bindings = parser::collect_scalar_binding_set(*statement);
    REQUIRE(bindings.has_value());
    CHECK(bindings->statements.empty());
    auto let = parser::parse("let d = Table(2);\nlet x = rbind(d);\nx;");
    REQUIRE(let.has_value());
    auto rejected = parser::collect_scalar_binding_set(*let);
    REQUIRE_FALSE(rejected.has_value());
    CHECK(rejected.error() == "let 'x': rbind expects at least 2 table arguments");
}

TEST_CASE("E2E: as_timeframe takes its column quoted or bare", "[e2e][timeframe]") {
    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{Timestamp{3}, Timestamp{1}, Timestamp{2}});
    t.add_column("v", Column<std::int64_t>{30, 10, 20});
    // A table and a scalar named like the column: the argument is a column.
    runtime::Table other;
    other.add_column("x", Column<std::int64_t>{1});
    const runtime::TableRegistry tables{{"t", t}, {"ts", other}};

    for (const char* source :
         {"as_timeframe(t, ts);", "as_timeframe(t, \"ts\");", "as_timeframe(t, `ts`);",
          "let v = 7;\nlet tf = as_timeframe(t[filter v > 0], ts);\ntf[select { ts, v }];",
          "fn index(d: DataFrame) -> TimeFrame { as_timeframe(d, ts); }\nindex(t);"}) {
        INFO(source);
        auto out = run(source, tables);
        CHECK(out.time_index() == "ts");
        CHECK(col_i64(out, "v") == std::vector<std::int64_t>{10, 20, 30});
    }
    for (const char* source :
         {"as_timeframe(d, ^ts);", "as_timeframe(d, 3);", "as_timeframe(d, ts + 1);"}) {
        INFO(source);
        auto parsed =
            parser::parse("let d = Table(2)[update { ts = seq(0) }];\n" + std::string(source));
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE_FALSE(lowered.has_value());
        CHECK(lowered.error().message.find("must be a column name") != std::string::npos);
    }
    CHECK(run_error("as_timeframe(t, nope);", tables).find("'nope' not found") !=
          std::string::npos);
}

// `grouped_by` is a hazard flag: it records that adjacent rows may belong to
// different groups, so an unpartitioned order-dependent call would read across a
// boundary. Overwriting a grouping key's VALUES does not move any row, so the
// boundaries are still there and the flag must stay armed. Treating an overwrite
// like a dropped column (which cannot be named, so genuinely voids the claim)
// silently re-admits the unsafe query.
TEST_CASE("E2E: an overwritten grouping key keeps the row-order guard armed",
          "[e2e][update][by][guard]") {
    runtime::Table t;
    t.add_column("k", Column<std::int64_t>{1, 1, 2, 2});
    t.add_column("ts", Column<Timestamp>{Timestamp{0}, Timestamp{60'000'000'000}, Timestamp{0},
                                         Timestamp{60'000'000'000}});
    t.add_column("p", Column<double>{1.0, 2.0, 3.0, 4.0});
    const runtime::TableRegistry tables{{"t", t}};

    const std::string grouped =
        "let tf = as_timeframe(t, \"ts\");\n"
        "let g = tf[window 5m, by k, update { r = rolling_mean(p) }];\n";

    SECTION("baseline: the guard refuses an unpartitioned lag") {
        auto err = run_error(grouped + "g[window 5m, update { lagged = lag(p, 1) }];", tables);
        CHECK(err.find("depends on the row order") != std::string::npos);
    }

    SECTION("after the grouping key is overwritten it still refuses") {
        auto err = run_error(grouped +
                                 "let o = g[window 5m, by k, update { k = 9, q = p * 2.0 }];\n"
                                 "o[window 5m, update { lagged = lag(p, 1) }];",
                             tables);
        CHECK(err.find("depends on the row order") != std::string::npos);
    }
}

// `distinct` keeps the first occurrence of each row in input order, so it
// removes rows without moving the survivors. Every claim the input made
// therefore still holds: a subset of a sorted sequence is sorted, the time index
// still indexes what is left, and dropping rows cannot merge two group-major
// runs. Three code paths used to disagree about this -- the serial main branch
// dropped all three, its empty-columns branch kept the grouping, and the chunked
// operator kept the grouping while dropping the rest.
TEST_CASE("E2E: distinct preserves every claim its input made", "[e2e][distinct]") {
    runtime::Table t;
    t.add_column("k", Column<std::int64_t>{2, 1, 1, 3});
    t.add_column("p", Column<double>{1.0, 2.0, 2.0, 4.0});
    const runtime::TableRegistry tables{{"t", t}};

    SECTION("an ordering survives") {
        auto out = run("t[order k][distinct { k }];", tables);
        CHECK(col_i64(out, "k") == std::vector<std::int64_t>{1, 2, 3});
        REQUIRE(out.ordering().has_value());
        REQUIRE(out.ordering()->size() == 1);
        CHECK(out.ordering()->front().name == "k");
    }

    SECTION("a time index survives") {
        runtime::Table ts_table;
        ts_table.add_column(
            "ts", Column<Timestamp>{Timestamp{0}, Timestamp{0}, Timestamp{60'000'000'000}});
        ts_table.add_column("p", Column<double>{1.0, 1.0, 2.0});
        const runtime::TableRegistry ts_tables{{"t", ts_table}};

        auto out = run("let tf = as_timeframe(t, \"ts\");\ntf[distinct { ts, p }];", ts_tables);
        CHECK(out.rows() == 2);
        CHECK(out.time_index() == std::optional<std::string>{"ts"});
    }
}

TEST_CASE("E2E: distinct keeps the row-order guard armed", "[e2e][distinct][guard]") {
    // The grouping claim is a hazard flag about the row layout. Removing
    // duplicate rows leaves the group-major runs exactly where they were, so an
    // unpartitioned lag downstream is no safer than it was before.
    runtime::Table t;
    t.add_column("k", Column<std::int64_t>{1, 1, 2, 2});
    t.add_column("ts", Column<Timestamp>{Timestamp{0}, Timestamp{60'000'000'000}, Timestamp{0},
                                         Timestamp{60'000'000'000}});
    t.add_column("p", Column<double>{1.0, 2.0, 3.0, 4.0});
    const runtime::TableRegistry tables{{"t", t}};

    auto err = run_error(
        "let tf = as_timeframe(t, \"ts\");\n"
        "let g = tf[window 5m, by k, update { r = rolling_mean(p) }];\n"
        "g[distinct { k, ts, p }][window 5m, update { lagged = lag(p, 1) }];",
        tables);
    CHECK(err.find("depends on the row order") != std::string::npos);
}

// `with_timezone(ts, "Zone")` reinterprets a Timestamp column's values as wall
// clocks in `Zone` and converts them to the instants they denote. It is the cast
// for "these timestamps were never UTC" -- the numbers are right, the reading
// was wrong -- and it shifts by the offset AT THAT LOCAL TIME, which is what a
// fixed offset cannot do across a DST boundary.
TEST_CASE("E2E: with_timezone converts wall clocks to instants", "[e2e][timezone]") {
    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{
                           Timestamp{1'357'083'000'000'000'000},  // 2013-01-01 23:30 (EST)
                           Timestamp{1'372'929'300'000'000'000},  // 2013-07-04 09:15 (EDT)
                       });
    const runtime::TableRegistry tables{{"t", t}};

    auto out = run("t[update { utc = with_timezone(ts, \"America/New_York\") }];", tables);
    const auto* utc = std::get_if<Column<Timestamp>>(out.find("utc"));
    REQUIRE(utc != nullptr);
    // Winter is UTC-5, summer UTC-4: a fixed offset would get one of them wrong.
    CHECK((*utc)[0].nanos == 1'357'083'000'000'000'000 + 5LL * 3600 * 1'000'000'000);
    CHECK((*utc)[1].nanos == 1'372'929'300'000'000'000 + 4LL * 3600 * 1'000'000'000);
}

TEST_CASE("E2E: with_timezone handles the two irregular local times", "[e2e][timezone]") {
    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{
                           Timestamp{1'362'882'600'000'000'000},  // 2013-03-10 02:30, skipped
                           Timestamp{1'383'442'200'000'000'000},  // 2013-11-03 01:30, repeated
                       });
    const runtime::TableRegistry tables{{"t", t}};

    auto out = run("t[update { utc = with_timezone(ts, \"America/New_York\") }];", tables);
    const auto* entry = out.find_entry("utc");
    REQUIRE(entry != nullptr);
    REQUIRE(entry->validity.has_value());

    // 02:30 never happened that day, so there is no instant it names.
    CHECK_FALSE((*entry->validity)[0]);
    // 01:30 happened twice; a bare wall clock conventionally means the first.
    CHECK((*entry->validity)[1]);
    const auto* utc = std::get_if<Column<Timestamp>>(entry->column.get());
    CHECK((*utc)[1].nanos == 1'383'442'200'000'000'000 + 4LL * 3600 * 1'000'000'000);
}

// A Date names a day rather than a wall clock, so it becomes the day's first
// instant even where the clocks skipped midnight.
// The hour the clocks repeat is the earlier one wherever its row stands: after a
// later time too, as where a table starts over with its next symbol.
TEST_CASE("E2E: with_timezone does not depend on the order of the rows", "[e2e][timezone]") {
    constexpr std::int64_t kHour = 3'600'000'000'000;
    constexpr std::int64_t kNovember = 1'793'491'200'000'000'000;  // 2026-11-01T00:00:00Z
    const auto wall = [&](double hours) {
        return Timestamp{kNovember + static_cast<std::int64_t>(hours * kHour)};
    };
    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{wall(12), wall(1.5), wall(2), wall(-12), wall(1.5)});
    const runtime::TableRegistry tables{{"t", t}};

    const auto out = run("t[update { utc = with_timezone(ts, \"America/New_York\") }];", tables);
    const auto& utc = std::get<Column<Timestamp>>(*out.find("utc"));
    CHECK(utc[0].nanos == wall(17).nanos);
    CHECK(utc[1].nanos == wall(5.5).nanos);
    CHECK(utc[2].nanos == wall(7).nanos);
    CHECK(utc[3].nanos == wall(-8).nanos);
    CHECK(utc[4].nanos == wall(5.5).nanos);
}

TEST_CASE("E2E: local_time reads the clock on both sides of a change", "[e2e][timezone]") {
    // Out of order, so that offsets found before are used again. The clocks in New
    // York went forward at 07:00 UTC on 8 March and back at 06:00 on 1 November.
    runtime::Table table;
    const auto at = [](std::int64_t minutes) { return Timestamp{minutes * 60'000'000'000}; };
    constexpr std::int64_t kMarch = 29'549'220;     // 2026-03-08T07:00Z
    constexpr std::int64_t kNovember = 29'891'880;  // 2026-11-01T06:00Z
    table.add_column("ts", Column<Timestamp>{at(kMarch - 1), at(kNovember), at(kMarch),
                                             at(kNovember - 1), at(kMarch - 1)});
    runtime::TableRegistry tables;
    tables.emplace("t", table);
    const auto out =
        run("t[update { l = local_time(ts, \"America/New_York\") }][update { b = "
            "with_timezone(l, \"America/New_York\") }];",
            tables);
    const auto& local = std::get<Column<Timestamp>>(*out.find("l"));
    CHECK(local[0] == at(kMarch - 1 - 300));
    CHECK(local[1] == at(kNovember - 300));
    CHECK(local[2] == at(kMarch - 240));
    CHECK(local[3] == at(kNovember - 1 - 240));
    CHECK(local[4] == at(kMarch - 1 - 300));
    // The repeated hour comes back as the first of the two.
    const auto& back = std::get<Column<Timestamp>>(*out.find("b"));
    CHECK(back[0] == at(kMarch - 1));
    CHECK(back[1] == at(kNovember - 60));
    CHECK(back[2] == at(kMarch));
    CHECK(back[3] == at(kNovember - 1));
}

TEST_CASE("E2E: with_timezone starts a date at its first instant", "[e2e][timezone]") {
    runtime::Table t;
    t.add_column("d", Column<Date>{Date{17839}, Date{19792}, Date{0}, Date{19905}},
                 std::vector<bool>{true, true, false, true});
    const runtime::TableRegistry tables{{"t", t}};

    auto out =
        run("t[update { s = with_timezone(d, \"America/Sao_Paulo\"), "
            "n = with_timezone(d + 1, \"America/New_York\"), "
            "h = with_timezone(d, \"America/Havana\") }];",
            tables);
    constexpr std::int64_t kHour = 3600LL * 1'000'000'000;
    const auto* s = out.find_entry("s");
    REQUIRE(s != nullptr);
    const auto& starts = std::get<Column<Timestamp>>(*s->column);
    // 2018-11-04 began at 01:00, UTC-2. 2024-03-10 and 2024-07-01 are UTC-3.
    CHECK(starts[0].nanos == (17839 * 24 + 3) * kHour);
    CHECK(starts[1].nanos == (19792 * 24 + 3) * kHour);
    CHECK(runtime::is_null(*s, 2));
    CHECK_FALSE(runtime::is_null(*s, 0));
    CHECK(starts[3].nanos == (19905 * 24 + 3) * kHour);
    REQUIRE(starts.meta().zone.has_value());
    CHECK(zone_name(*starts.meta().zone) == "America/Sao_Paulo");

    // Midnight came twice in Havana on 2018-11-04, first in summer time (UTC-4).
    CHECK(std::get<Column<Timestamp>>(*out.find("h"))[0].nanos == (17839 * 24 + 4) * kHour);

    // An expression: the days after, 2018-11-05 (EST) and 2024-03-11 (EDT).
    const auto* n = out.find_entry("n");
    REQUIRE(n != nullptr);
    const auto& next = std::get<Column<Timestamp>>(*n->column);
    CHECK(next[0].nanos == (17840 * 24 + 5) * kHour);
    CHECK(next[1].nanos == (19793 * 24 + 4) * kHour);
    CHECK(runtime::is_null(*n, 2));
}

TEST_CASE("E2E: with_timezone of a date without an instant", "[e2e][timezone]") {
    runtime::Table t;
    // Kwajalein went from 1993-08-20 to 1993-08-22.
    t.add_column("d", Column<Date>{Date{8632}, Date{8633}, Date{8634}});
    t.add_column("far", Column<Date>{Date{0}, Date{2932896}, Date{0}});  // 9999-12-31
    t.add_column("n", Column<std::int64_t>{1, 2, 3});
    const runtime::TableRegistry tables{{"t", t}};

    auto out = run("t[update { x = with_timezone(d, \"Pacific/Kwajalein\") }];", tables);
    const auto* x = out.find_entry("x");
    REQUIRE(x != nullptr);
    // Some libstdc++ builds date that change, "Aug 20 24:00", a day early.
    bool library_knows = true;
#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
    const std::chrono::sys_seconds late_on_20th{std::chrono::hours{8633 * 24}};
    library_knows = std::chrono::locate_zone("Pacific/Kwajalein")->get_info(late_on_20th).offset ==
                    std::chrono::hours{-12};
#endif
    if (library_knows) {
        CHECK_FALSE(runtime::is_null(*x, 0));
        CHECK(runtime::is_null(*x, 1));
    }
    CHECK(std::get<Column<Timestamp>>(*x->column)[2].nanos ==
          (8634LL * 24 - 12) * 3600 * 1'000'000'000);

    CHECK(run_error("t[update { x = with_timezone(far, \"UTC\") }];", tables)
              .find("outside the range of a Timestamp") != std::string::npos);
    // A null is not a date, whatever its slot holds.
    CHECK(run("t[update { x = with_timezone(case { n != 2 => far, else => null }, \"UTC\") }];",
              tables)
              .rows() == 3);
    CHECK(run_error("t[update { x = with_timezone(n, \"UTC\") }];", tables)
              .find("not a Timestamp or Date column") != std::string::npos);
    CHECK(run_error("t[update { x = in_timezone(d, \"UTC\") }];", tables)
              .find("not a Timestamp column") != std::string::npos);
}

TEST_CASE("E2E: with_timezone rejects an unknown zone", "[e2e][timezone]") {
    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{Timestamp{0}});
    const runtime::TableRegistry tables{{"t", t}};

    auto err = run_error("t[update { x = with_timezone(ts, \"Mars/Olympus\") }];", tables);
    CHECK(err.find("unknown time zone") != std::string::npos);
}

// `in_timezone(ts, "Zone")` is the other half of the pair: it tags a column with
// a zone and leaves every instant alone. The two are opposites, and the round
// trip is the clearest statement of that -- `with_timezone` moves the values,
// `in_timezone` moves nothing.
TEST_CASE("E2E: in_timezone relabels without shifting", "[e2e][timezone]") {
    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{
                           Timestamp{1'357'083'000'000'000'000},  // January, zone is UTC-5
                           Timestamp{1'372'929'300'000'000'000},  // July, zone is UTC-4
                       });
    const runtime::TableRegistry tables{{"t", t}};

    auto out =
        run("t[update { tagged = in_timezone(ts, \"America/New_York\"),\n"
            "           shifted = with_timezone(ts, \"America/New_York\") }];",
            tables);

    const auto* tagged = std::get_if<Column<Timestamp>>(out.find("tagged"));
    REQUIRE(tagged != nullptr);
    CHECK((*tagged)[0].nanos == 1'357'083'000'000'000'000);
    CHECK((*tagged)[1].nanos == 1'372'929'300'000'000'000);
    REQUIRE(tagged->meta().zone.has_value());
    CHECK(zone_name(*tagged->meta().zone) == "America/New_York");

    // Same zone, same input, different answer: that is the whole distinction.
    const auto* shifted = std::get_if<Column<Timestamp>>(out.find("shifted"));
    REQUIRE(shifted != nullptr);
    CHECK((*shifted)[0].nanos != (*tagged)[0].nanos);
}

// Nothing about a DST transition is irregular for a relabel: the values are
// already instants, and every instant exists in every zone. The wall clocks that
// `with_timezone` has to reject or disambiguate are simply not consulted here.
TEST_CASE("E2E: in_timezone is total across DST transitions", "[e2e][timezone]") {
    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{
                           Timestamp{1'362'882'600'000'000'000},  // 02:30 local, skipped that day
                           Timestamp{1'383'442'200'000'000'000},  // 01:30 local, repeated that day
                       });
    const runtime::TableRegistry tables{{"t", t}};

    auto out = run("t[update { x = in_timezone(ts, \"America/New_York\") }];", tables);
    const auto* entry = out.find_entry("x");
    REQUIRE(entry != nullptr);
    CHECK_FALSE(entry->validity.has_value());
    const auto* x = std::get_if<Column<Timestamp>>(entry->column.get());
    REQUIRE(x != nullptr);
    CHECK((*x)[0].nanos == 1'362'882'600'000'000'000);
    CHECK((*x)[1].nanos == 1'383'442'200'000'000'000);
}

TEST_CASE("E2E: in_timezone preserves nulls and rejects bad arguments", "[e2e][timezone]") {
    runtime::ValidityBitmap ts_valid;
    ts_valid.push_back(true);
    ts_valid.push_back(false);

    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{Timestamp{0}, Timestamp{0}}, ts_valid);
    t.add_column("n", Column<std::int64_t>{1, 2});
    const runtime::TableRegistry tables{{"t", t}};

    auto out = run("t[update { x = in_timezone(ts, \"Europe/Amsterdam\") }];", tables);
    const auto* entry = out.find_entry("x");
    REQUIRE(entry != nullptr);
    REQUIRE(entry->validity.has_value());
    CHECK((*entry->validity)[0]);
    CHECK_FALSE((*entry->validity)[1]);

    CHECK(run_error("t[update { x = in_timezone(ts, \"Mars/Olympus\") }];", tables)
              .find("unknown time zone") != std::string::npos);
    CHECK(run_error("t[update { x = in_timezone(n, \"UTC\") }];", tables)
              .find("not a Timestamp column") != std::string::npos);
}

// A day is not 86400 seconds everywhere. Bucketing zoned data on the UTC grid
// answers a different question than the one asked -- over nycflights13 it moves
// 11% of departures into a different calendar day.
TEST_CASE("E2E: resample cuts on local boundaries for a zoned index", "[e2e][timezone][resample]") {
    // Four instants either side of New York midnight on 2013-01-02 (05:00 UTC).
    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{
                           Timestamp{1'357'041'600'000'000'000},  // 01-01 12:00 UTC / 07:00 local
                           Timestamp{1'357'088'400'000'000'000},  // 01-02 01:00 UTC / 01-01 20:00
                           Timestamp{1'357'106'400'000'000'000},  // 01-02 06:00 UTC / 01:00 local
                           Timestamp{1'357'128'000'000'000'000},  // 01-02 12:00 UTC / 07:00 local
                       });
    const runtime::TableRegistry tables{{"t", t}};

    SECTION("an unzoned index keeps the UTC grid") {
        auto out = run(
            "let tf = as_timeframe(t, \"ts\");\ntf[resample 1d, select { n = count() }];", tables);
        // Split at 00:00 UTC: one row on the 1st, three on the 2nd.
        REQUIRE(out.rows() == 2);
        CHECK(col_i64(out, "n") == std::vector<std::int64_t>{1, 3});
    }

    SECTION("a zoned index cuts at local midnight") {
        // These instants are already correct, so the fixture only needs to say
        // which calendar to cut them on -- that is `in_timezone`, not
        // `with_timezone`, which would shift them.
        auto out =
            run("let tagged = t[update { ts = in_timezone(ts, \"America/New_York\") }];\n"
                "let tf = as_timeframe(tagged, \"ts\");\n"
                "tf[resample 1d, select { n = count() }];",
                tables);
        // Locally the four readings are 01-01 07:00, 01-01 20:00, 01-02 01:00
        // and 01-02 07:00, so local midnight splits them 2/2 where UTC split
        // them 1/3.
        REQUIRE(out.rows() == 2);
        CHECK(col_i64(out, "n") == std::vector<std::int64_t>{2, 2});
        // Every bucket boundary is a local midnight, i.e. 05:00 UTC in January.
        const auto* ts = std::get_if<Column<Timestamp>>(out.find("ts"));
        REQUIRE(ts != nullptr);
        for (std::size_t i = 0; i < ts->size(); ++i) {
            CHECK(((*ts)[i].nanos / 1'000'000'000) % 86400 == 5 * 3600);
        }
    }
}

TEST_CASE("E2E: a threaded gather returns exactly the serial rows", "[e2e][parallel][gather]") {
    // `gather_column` fills disjoint row ranges of an already-sized output, so
    // unlike a float reduction its result must be EXACTLY the serial one at any
    // thread count. A range that mislaid its offset, or an output sized without
    // being fully written (the resize_for_overwrite obligation), shows up here
    // as wrong or uninitialized values rather than as a rounding difference.
    //
    // A join and a filter are both exercised: they gather through the same
    // helper but supply very different index arrays — the join's repeats and
    // reorders rows, the filter's is strictly ascending.
    constexpr std::size_t kRows = 4000;
    std::vector<std::int64_t> keys;
    std::vector<std::int64_t> vals;
    std::vector<double> weights;
    keys.reserve(kRows);
    vals.reserve(kRows);
    weights.reserve(kRows);
    for (std::size_t row = 0; row < kRows; ++row) {
        keys.push_back(static_cast<std::int64_t>(row % 97));
        vals.push_back(static_cast<std::int64_t>(row));
        weights.push_back(static_cast<double>(row) * 0.25);
    }
    runtime::Table probe;  // not `left`: that is a join keyword
    probe.add_column("k", Column<std::int64_t>{keys});
    probe.add_column("v", Column<std::int64_t>{std::move(vals)});
    probe.add_column("w", Column<double>{std::move(weights)});

    std::vector<std::int64_t> rkeys;
    std::vector<std::int64_t> tags;
    for (std::int64_t k = 0; k < 97; ++k) {
        rkeys.push_back(k);
        tags.push_back(k * 1000);
    }
    runtime::Table build;
    build.add_column("k", Column<std::int64_t>{std::move(rkeys)});
    build.add_column("tag", Column<std::int64_t>{std::move(tags)});

    runtime::TableRegistry tables;
    tables.emplace("probe", std::move(probe));
    tables.emplace("build", std::move(build));

    const std::string_view src =
        "let j = probe join build on k;\n"
        "j[filter v > 500, select { v, w, tag }, order { v }];";

    // grain/min_rows are lifted so a 4000-row table actually fans out; without
    // that the parallel runs would silently be the serial one and prove nothing.
    const auto want = run_parallel(src, tables, 0, 1);
    REQUIRE(want.rows() > 0);
    for (const std::size_t threads : {std::size_t{2}, std::size_t{3}, std::size_t{8}}) {
        const auto got = run_parallel(src, tables, 0, threads);
        REQUIRE(got.rows() == want.rows());
        CHECK(col_i64(got, "v") == col_i64(want, "v"));
        CHECK(col_i64(got, "tag") == col_i64(want, "tag"));
        CHECK(col_dbl(got, "w") == col_dbl(want, "w"));
    }
}

TEST_CASE("partitioned group discovery matches the serial groups exactly",
          "[runtime][parallel][aggregate]") {
    // High-cardinality two-integer-key grouping: the shape that used to run
    // wholly serially because the parallel-accumulate gate declines once groups
    // are numerous. Discovery now hash-partitions the rows across workers, which
    // hands out group ids from an atomic — so gid order is a race, and the
    // first-occurrence order the language promises has to be rebuilt from the
    // row each group was first seen at.
    //
    // Comparing against the serial run byte for byte is what tests that: the
    // group ORDER, the group membership, and each group's accumulated values.
    constexpr std::size_t kRows = 300'000;  // over the 2^18 row floor for the path
    std::vector<std::int64_t> parts(kRows);
    std::vector<std::int64_t> supps(kRows);
    std::vector<std::int64_t> qty(kRows);
    for (std::size_t i = 0; i < kRows; ++i) {
        // Coprime strides: every row is its own group, and the keys arrive in
        // an order unrelated to their sort order — so a merge that reordered
        // the groups, or fell back to gid order, shows up immediately.
        parts[i] = static_cast<std::int64_t>((i * 7919) % 40'009);
        supps[i] = static_cast<std::int64_t>((i * 104'729) % 13);
        qty[i] = static_cast<std::int64_t>(i % 97);
    }
    runtime::Table table;
    table.add_column("p", Column<std::int64_t>{std::move(parts)});
    table.add_column("s", Column<std::int64_t>{std::move(supps)});
    table.add_column("q", Column<std::int64_t>{std::move(qty)});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(table));

    constexpr std::string_view src = "t[select { total = sum(q), n = count() }, by { p, s }];";
    const auto serial = run_parallel(src, tables, 0, 1);
    const auto parallel = run_parallel(src, tables, 0, 4);
    // Guards the test itself: with these strides every row is a distinct group,
    // so a run that quietly grouped differently is not silently compared.
    REQUIRE(serial.rows() == kRows);
    require_tables_equal(serial, parallel);
}

TEST_CASE("owned integer counts collapse clustered runs without changing group order",
          "[runtime][parallel][aggregate]") {
    constexpr std::size_t kRows = 300'000;
    const auto check = [](std::vector<std::int64_t> keys) {
        runtime::Table table;
        table.add_column("k", Column<std::int64_t>{std::move(keys)});
        runtime::TableRegistry tables;
        tables.emplace("t", std::move(table));
        constexpr std::string_view src = "t[select { n = count() }, by { k }];";
        const auto serial = run_parallel(src, tables, 0, 1);
        const auto parallel = run_parallel(src, tables, 0, 4);
        require_tables_equal(serial, parallel);
    };

    SECTION("nondecreasing runs cross worker ranges") {
        std::vector<std::int64_t> keys(kRows);
        for (std::size_t row = 0; row < kRows; ++row) {
            keys[row] = static_cast<std::int64_t>(row / 4);
        }
        check(std::move(keys));
    }

    SECTION("clustered but unordered runs take the exact hash fallback") {
        std::vector<std::int64_t> keys(kRows);
        for (std::size_t row = 0; row < kRows; ++row) {
            const std::size_t run = row / 4;
            keys[row] = static_cast<std::int64_t>((run * 7919) % 50'003);
        }
        check(std::move(keys));
    }
}

TEST_CASE("partitioned group discovery matches the serial groups on string keys",
          "[runtime][parallel][aggregate]") {
    // The string counterpart of the case above, and the one that matters most:
    // a high-cardinality STRING key is where discovery has nothing else to hide
    // behind, and it ran wholly serially until the partitioned path learned to
    // probe with a `std::string_view` while storing an owning key per group.
    //
    // That split is exactly what this guards. Probing with a view means the
    // key handed to the hash map does not own its bytes, so a partition that
    // kept the view instead of copying would compare against freed or reused
    // storage and merge unrelated groups — which shows up here as a differing
    // group count or a differing total, not as a crash.
    constexpr std::size_t kRows = 300'000;  // over the 2^18 row floor for the path
    std::vector<std::string> keys(kRows);
    std::vector<std::int64_t> qty(kRows);
    for (std::size_t i = 0; i < kRows; ++i) {
        // Coprime stride again, and a key long enough to defeat libstdc++'s
        // 15-char SSO: a heap-allocating key is the one whose ownership bugs
        // are visible, since an inline one survives being copied wrongly.
        keys[i] = "symbol-" + std::to_string((i * 7919) % 40'009) + "-padding-to-defeat-sso";
        qty[i] = static_cast<std::int64_t>(i % 97);
    }
    runtime::Table table;
    table.add_column("k", Column<std::string>{std::move(keys)});
    table.add_column("q", Column<std::int64_t>{std::move(qty)});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(table));

    constexpr std::string_view src = "t[select { total = sum(q), n = count() }, by { k }];";
    const auto serial = run_parallel(src, tables, 0, 1);
    const auto parallel = run_parallel(src, tables, 0, 4);
    // 40'009 is prime and the stride is coprime to it, so the keys cycle through
    // every residue: exactly 40'009 groups, and each seen many times.
    REQUIRE(serial.rows() == 40'009);
    require_tables_equal(serial, parallel);
}

TEST_CASE("E2E: a window update rejects tuple fields and applies a where guard", "[e2e][window]") {
    // Both used to be ignored by the windowed evaluators: the query "succeeded"
    // with the tuple's columns missing, or with the guard not applied.
    auto tables = make_grouped_window_table(8, 2);
    const auto run = [&](const char* src) {
        auto parsed = parser::parse(src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        return runtime::interpret(*lowered.value(), tables, nullptr, nullptr);
    };

    auto tuple =
        run("t[window 2s, update { m = rolling_sum(price), (u, v) = Table { u = [1, 2, 3, 4, 5, 6, "
            "7, 8], v = [1, 2, 3, 4, 5, 6, 7, 8] } }];");
    REQUIRE_FALSE(tuple.has_value());
    CHECK(tuple.error().find("tuple fields") != std::string::npos);

    // The guard selects the rows assigned; the rolling sum still reads every
    // row of its range (SPEC.md 9.3), the rejected ones included.
    auto guarded = run("t[window 2s, where price > 10.0 update { m = rolling_sum(price) }];");
    REQUIRE(guarded.has_value());
    auto plain = run("t[window 2s, update { m = rolling_sum(price) }];");
    REQUIRE(plain.has_value());
    REQUIRE(guarded->rows() == plain->rows());
    const auto& price = std::get<Column<double>>(*guarded->find("price"));
    const auto* m = guarded->find_entry("m");
    const auto* expected = plain->find_entry("m");
    REQUIRE(m != nullptr);
    REQUIRE(expected != nullptr);
    std::size_t selected = 0;
    std::size_t rejected = 0;
    for (std::size_t r = 0; r < guarded->rows(); ++r) {
        CAPTURE(r);
        if (price[r] > 10.0) {
            ++selected;
            REQUIRE_FALSE(runtime::is_null(*m, r));
            CHECK(std::get<Column<double>>(*m->column)[r] ==
                  Catch::Approx(std::get<Column<double>>(*expected->column)[r]));
        } else {
            ++rejected;
            CHECK(runtime::is_null(*m, r));
        }
    }
    CHECK(selected > 0);
    CHECK(rejected > 0);
}

// Every resample path buckets a zoned time index on its local days: the
// generic one (a median, or nullable input) used to fall back to UTC days.
TEST_CASE("E2E: resample buckets a zoned index on local days on every path",
          "[e2e][timezone][resample]") {
    runtime::Table t;
    t.add_column("ts0", Column<Timestamp>{
                            Timestamp{1'700'000'000'000'000'000},  // 2023-11-14 22:13 UTC
                            Timestamp{1'700'003'600'000'000'000},
                            Timestamp{1'700'050'000'000'000'000},
                            Timestamp{1'700'090'000'000'000'000},
                        });
    t.add_column("x", Column<std::int64_t>{1, 2, 3, 4});
    const runtime::TableRegistry tables{{"t", t}};
    const std::string zoned =
        "as_timeframe(as_timeframe(t, \"ts0\")"
        "[select { ts = in_timezone(ts0, \"America/New_York\"), x }], \"ts\")";
    auto fast = run(zoned + "[resample 1d, select { s = sum(x) }];", tables);
    auto generic = run(zoned + "[resample 1d, select { s = median(x) }];", tables);
    const auto* fast_ts = std::get_if<Column<Timestamp>>(fast.find("ts"));
    const auto* generic_ts = std::get_if<Column<Timestamp>>(generic.find("ts"));
    REQUIRE(fast_ts != nullptr);
    REQUIRE(generic_ts != nullptr);
    REQUIRE(fast_ts->size() == 2);
    REQUIRE(generic_ts->size() == 2);
    for (std::size_t i = 0; i < 2; ++i) {
        CHECK((*generic_ts)[i].nanos == (*fast_ts)[i].nanos);
    }
    // New York midnight is 05:00 UTC in November.
    CHECK((*fast_ts)[0].nanos % (24LL * 3600 * 1'000'000'000) == 5LL * 3600 * 1'000'000'000);
}

// The last offset of a zone without summer time holds until the year 32767, far
// past what a Timestamp can hold.
TEST_CASE("E2E: resample in a zone whose offset no longer changes", "[e2e][timezone][resample]") {
    constexpr std::int64_t kHour = 3600LL * 1'000'000'000;
    runtime::Table t;
    t.add_column("ts0", Column<Timestamp>{
                            Timestamp{19675 * 24 * kHour},  // 2023-11-14 09:00 in Tokyo
                            Timestamp{((19675 * 24) + 14) * kHour},
                            Timestamp{((19675 * 24) + 15) * kHour},  // the next midnight
                        });
    t.add_column("x", Column<std::int64_t>{1, 2, 3});
    const runtime::TableRegistry tables{{"t", t}};
    auto out =
        run("as_timeframe(as_timeframe(t, \"ts0\")"
            "[select { ts = in_timezone(ts0, \"Asia/Tokyo\"), x }], \"ts\")"
            "[resample 1d, select { s = sum(x) }];",
            tables);
    const auto* ts = std::get_if<Column<Timestamp>>(out.find("ts"));
    REQUIRE(ts != nullptr);
    REQUIRE(ts->size() == 2);
    CHECK((*ts)[0].nanos == ((19675 * 24) - 9) * kHour);
    CHECK((*ts)[1].nanos == ((19675 * 24) + 15) * kHour);
}

// `x == a || x == b || ...` over a long list, as `%in%` and `is_in` write it, is
// a balanced tree and one lookup per row. Left-deep, it overflowed the stack.
TEST_CASE("E2E: a long list of equalities matches like a short one", "[e2e][filter]") {
    constexpr std::int64_t kRows = 1000;
    Column<std::int64_t> i;
    Column<std::int64_t> wide;
    Column<double> x;
    Column<Date> d;
    Column<Timestamp> t;
    Column<std::string> s;
    std::vector<bool> valid;
    for (std::int64_t row = 0; row < kRows; ++row) {
        i.push_back(row - 500);
        wide.push_back((row - 500) * 1'000'000'007);
        x.push_back(row == 7     ? std::numeric_limits<double>::quiet_NaN()
                    : row == 500 ? -0.0
                                 : static_cast<double>(row - 500));
        d.push_back(Date{static_cast<std::int32_t>(row - 500)});
        t.push_back(Timestamp{(row - 500) * 86'400'000'000'000});
        s.push_back("k" + std::to_string(row - 500));
        valid.push_back(row % 10 != 3);
    }
    runtime::Table table;
    table.add_column("i", std::move(i), valid);
    table.add_column("wide", std::move(wide));
    table.add_column("x", std::move(x), valid);
    table.add_column("d", std::move(d), valid);
    table.add_column("t", std::move(t));
    table.add_column("s", std::move(s));
    const runtime::TableRegistry tables{{"t", table}};

    const auto date = [](std::int64_t day) {
        const std::chrono::year_month_day ymd{
            std::chrono::sys_days{std::chrono::days{static_cast<int>(day)}}};
        return ibex::formatting::format("{:04}-{:02}-{:02}", static_cast<int>(ymd.year()),
                                        static_cast<unsigned>(ymd.month()),
                                        static_cast<unsigned>(ymd.day()));
    };
    struct Case {
        std::string column;
        std::function<std::string(std::int64_t)> value;
        bool nulls;
    };
    const std::vector<Case> cases{
        {"i", [](std::int64_t v) { return std::to_string(v); }, true},
        {"i", [](std::int64_t v) { return ibex::formatting::format("{}.0", v); }, true},
        {"wide", [](std::int64_t v) { return std::to_string(v * 1'000'000'007); }, false},
        {"x", [](std::int64_t v) { return ibex::formatting::format("{}.0", v); }, true},
        {"x", [](std::int64_t v) { return std::to_string(v); }, true},
        {"d", [&](std::int64_t v) { return "date\"" + date(v) + "\""; }, true},
        {"t", [&](std::int64_t v) { return "ts\"" + date(v) + "T00:00:00\""; }, false},
        {"s", [](std::int64_t v) { return "\"k" + std::to_string(v) + "\""; }, false},
    };
    // Every other value, from below the rows to beyond them.
    for (const std::int64_t count : {5, 20, 4'000}) {
        const std::int64_t first = count == 4'000 ? -1000 : -8;
        for (const auto& test : cases) {
            std::string list;
            std::string values;
            for (std::int64_t k = 0; k < count; ++k) {
                list += (k == 0 ? "" : " || ") + test.column + " == " + test.value(first + 2 * k);
                values += (k == 0 ? "" : ", ") + test.value(first + 2 * k);
            }
            const std::string member = "is_in(" + test.column + ", [" + values + "])";
            std::size_t expected = 0;
            std::size_t missing = 0;
            for (std::int64_t row = 0; row < kRows; ++row) {
                const std::int64_t v = row - 500;
                const bool present =
                    (!test.nulls || row % 10 != 3) && !(test.column == "x" && row == 7);
                missing += static_cast<std::size_t>(test.nulls && row % 10 == 3);
                expected += static_cast<std::size_t>(present && v >= first &&
                                                     v < first + 2 * count && v % 2 == 0);
            }
            INFO(test.column << " in a list of " << count);
            CHECK(run("t[filter " + list + "];", tables).rows() == expected);
            CHECK(run("t[filter !(" + list + ")];", tables).rows() ==
                  static_cast<std::size_t>(kRows) - expected - missing);
            CHECK(run("t[filter " + member + "];", tables).rows() == expected);
            CHECK(run("t[filter !" + member + "];", tables).rows() ==
                  static_cast<std::size_t>(kRows) - expected - missing);
            // Computed, the value has no column to be looked up from.
            CHECK(run("t[update { m = " + member + " }][filter m];", tables).rows() == expected);
        }
    }
}

TEST_CASE("E2E: is_in says what is wrong with its list", "[e2e][filter]") {
    runtime::Table table;
    table.add_column("i", Column<std::int64_t>{1, 2});
    Column<Categorical> c;
    c.push_back("a");
    c.push_back("b");
    table.add_column("c", std::move(c));
    const runtime::TableRegistry tables{{"t", table}};
    CHECK(run("t[filter is_in(c, [\"b\", \"z\"])];", tables).rows() == 1);
    CHECK(run("t[filter is_in(i, [])];", tables).rows() == 0);
    CHECK(run("t[filter !is_in(i, [])];", tables).rows() == 2);

    const auto refused = [](const std::string& list) -> std::string {
        auto parsed = parser::parse("t[filter is_in(i, " + list + ")];");
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE_FALSE(lowered.has_value());
        return lowered.error().message;
    };
    CHECK(refused("[1, null]").contains("cannot hold a null"));
    CHECK(refused("[1, 2.5]").contains("must all be of one type"));
    CHECK(refused("[1m]").contains("a duration"));
    CHECK(refused("[i]").contains("must be a literal"));
    CHECK(refused("i").contains("the name of a Series"));

    auto wrong = parser::lower(*parser::parse("t[filter is_in(i, [\"a\"])];"));
    REQUIRE(wrong.has_value());
    const auto result = runtime::interpret(*wrong.value(), tables);
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().contains("another type"));
}

TEST_CASE("E2E: index_in and __ibex_list_get say what is wrong with their arguments",
          "[e2e][update]") {
    runtime::Table table;
    table.add_column("i", Column<std::int64_t>{0, 1});
    table.add_column("s", Column<std::string>{"a", "b"});
    const runtime::TableRegistry tables{{"t", table}};
    const auto error_of = [&](const std::string& call) -> std::string {
        auto parsed = parser::parse("t[update { r = " + call + " }];");
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        if (!lowered.has_value()) {
            return lowered.error().message;
        }
        const auto result = runtime::interpret(*lowered.value(), tables);
        return result.has_value() ? "" : result.error();
    };
    CHECK(error_of("index_in(i, [])").empty());
    CHECK(error_of("__ibex_list_get([], i)").empty());
    CHECK(error_of("index_in(i, [\"a\"])").contains("another type"));
    CHECK(error_of("index_in(s, [1])").contains("another type"));
    CHECK(error_of("index_in(i, [decimal\"1.5\"])").contains("Decimal"));
    CHECK(error_of("__ibex_list_get([decimal\"1.5\"], i)").contains("Decimal"));
    CHECK(error_of("__ibex_list_get([1, 2], s)").contains("the index must be Int"));
    CHECK(error_of("__ibex_list_get(i, [1, 2])")
              .contains("__ibex_list_get: the first argument must be a list"));
    CHECK(error_of("index_in(i, i)").contains("index_in: the second argument must be a list"));
    CHECK(error_of("index_in(i)").contains("expects a value and a list"));
}

TEST_CASE("E2E: __ibex_list_get over many rows keeps the list as its dictionary", "[e2e][update]") {
    // Enough rows to be computed in parts, some of which hold few of the values.
    constexpr std::int64_t kRows = 300000;
    Column<std::int64_t> i;
    i.reserve(kRows);
    for (std::int64_t row = 0; row < kRows; ++row) {
        i.push_back(row * 4 / kRows);
    }
    runtime::Table table;
    table.add_column("i", std::move(i));
    const runtime::TableRegistry tables{{"t", table}};
    const std::string list = "[\"d\", \"c\", \"b\", \"a\"]";
    const auto labels = run("t[select { r = __ibex_list_get(" + list + ", i) }];", tables);
    const auto* column = std::get_if<Column<Categorical>>(labels.find("r"));
    REQUIRE(column != nullptr);
    CHECK(column->dictionary() == std::vector<std::string>{"d", "c", "b", "a"});
    CHECK((*column)[0] == "d");
    CHECK((*column)[kRows - 1] == "a");
    CHECK(run("t[filter index_in(__ibex_list_get(" + list + ", i), " + list + ") != i];", tables)
              .rows() == 0);
}

TEST_CASE("E2E: update reduces a computed value of no rows", "[e2e][update]") {
    runtime::Table t;
    t.add_column("g", Column<std::string>{"a", "b"});
    t.add_column("i", Column<std::int64_t>{3, 1});
    const runtime::TableRegistry tables{{"t", t}};
    for (const std::string by : {"", ", by g"}) {
        const auto out =
            run("t[filter i > 9][update { m = median(i * 2, default = null), s = "
                "sum(i * 2), c = count(i) }" +
                    by + "];",
                tables);
        CHECK(out.rows() == 0);
        CHECK(out.columns.size() == 5);
        CHECK(std::holds_alternative<Column<double>>(*out.find("m")));
    }
}

TEST_CASE("E2E: join_text joins the texts of a group in the order of the rows",
          "[e2e][aggregate]") {
    runtime::Table t;
    t.add_column("g", Column<std::string>{"a", "b", "a", "c", "b", "a"});
    runtime::ValidityBitmap present(6, true);
    present.set(2, false);
    present.set(3, false);
    t.add_column("s", Column<std::string>{"x", "", "-", "-", "y", "z"}, present);
    t.add_column("i", Column<std::int64_t>{3, 1, 2, 6, 5, 4});
    const runtime::TableRegistry tables{{"t", t}};
    const auto text = [](const runtime::Table& table, const std::string& name, std::size_t row) {
        const auto* entry = table.find_entry(name);
        return runtime::is_null(*entry, row)
                   ? std::string{"null"}
                   : std::string{std::get<Column<std::string>>(*entry->column)[row]};
    };

    SECTION("in select, beside other aggregates") {
        const auto out =
            run("t[select { j = join_text(s, \", \"), k = join_text(String(i * 2), \"\"), m = "
                "median(i),"
                " u = to_upper(join_text(s, \"|\")) }, by g];",
                tables);
        REQUIRE(out.rows() == 3);
        CHECK(text(out, "j", 0) == "x, z");
        CHECK(text(out, "j", 1) == ", y");
        CHECK(text(out, "j", 2) == "null");
        CHECK(text(out, "k", 0) == "648");
        CHECK(text(out, "u", 0) == "X|Z");
        CHECK(std::get<Column<double>>(*out.find("m"))[0] == 3.0);
    }
    SECTION("after a sort") {
        const auto out =
            run("t[order i][select { k = join_text(String(i), \"\") }, by g];", tables);
        CHECK(text(out, "k", 0) == "15");
        CHECK(text(out, "k", 1) == "234");
    }
    SECTION("in update") {
        const auto out =
            run("t[update { j = join_text(s, \"+\"), k = join_text(String(i + 1), \"\") }, by g];",
                tables);
        CHECK(text(out, "j", 5) == "x+z");
        CHECK(text(out, "j", 3) == "null");
        CHECK(text(out, "k", 4) == "26");
    }
    SECTION("over no rows") {
        const auto out =
            run("t[filter i > 9][select { j = join_text(s, \"\", default = null),"
                " d = join_text(s, \"\", default = \"none\") }];",
                tables);
        REQUIRE(out.rows() == 1);
        CHECK(text(out, "j", 0) == "null");
        CHECK(text(out, "d", 0) == "none");
    }
    SECTION("what it does not take") {
        CHECK(run_error("t[select { j = join_text(i, \"\") }, by g];", tables)
                  .contains("the column must be text"));
        for (const auto& [query, problem] : std::vector<std::pair<std::string, std::string>>{
                 {"t[select { j = join_text(s, g) }, by g];", "must be a text literal"},
                 {"t[select { j = join_text(s) }, by g];", "takes two arguments"}}) {
            const auto lowered = parser::lower(parser::parse(query).value());
            REQUIRE_FALSE(lowered.has_value());
            CHECK(lowered.error().message.contains(problem));
        }
    }
}

TEST_CASE("E2E: a right or outer join keeps the text of keys encoded apart", "[e2e][join]") {
    const auto encoded = [](const std::vector<std::string>& dictionary,
                            const std::vector<std::int32_t>& codes) {
        Column<Categorical> out{dictionary};
        for (const auto code : codes) {
            out.push_code(code);
        }
        return runtime::ColumnValue{std::move(out)};
    };
    const auto plain = [](const runtime::ColumnValue& column) {
        Column<std::string> out;
        const auto& codes = std::get<Column<Categorical>>(column);
        for (std::size_t row = 0; row < codes.size(); ++row) {
            out.push_back(codes[row]);
        }
        return runtime::ColumnValue{std::move(out)};
    };
    const auto left = encoded({"low", "mid", "high"}, {0, 2});
    const auto right = encoded({"zz", "high", "yy", "low"}, {1, 0, 2, 0, 0});
    // The last right key is null, over the code of "zz".
    runtime::ValidityBitmap present(5, true);
    present.set(4, false);
    for (const bool left_plain : {false, true}) {
        for (const bool right_plain : {false, true}) {
            runtime::Table l;
            l.add_column("k", left_plain ? plain(left) : left);
            l.add_column("a", Column<std::int64_t>{1, 2});
            runtime::Table r;
            r.add_column("k", right_plain ? plain(right) : right, present);
            r.add_column("b", Column<std::int64_t>{1, 2, 3, 4, 5});
            const runtime::TableRegistry tables{{"l", l}, {"r", r}};
            for (const std::string kind : {"right", "outer"}) {
                CAPTURE(left_plain, right_plain, kind);
                const auto joined =
                    run("(l " + kind + " join r on k)[order { b }][filter !is_null(b)];", tables);
                REQUIRE(joined.rows() == 5);
                const auto* keys = joined.find_entry("k");
                const std::vector<std::string> expected{"high", "zz", "yy", "zz"};
                for (std::size_t row = 0; row < expected.size(); ++row) {
                    CHECK(std::visit(
                              [&](const auto& column) -> std::string {
                                  if constexpr (requires { std::string{column[row]}; }) {
                                      return std::string{column[row]};
                                  } else {
                                      return "not text";
                                  }
                              },
                              *keys->column) == expected[row]);
                }
                CHECK(runtime::is_null(*keys, 4));
            }
            // The inputs keep their own dictionaries.
            if (!left_plain) {
                CHECK(
                    std::get<Column<Categorical>>(*tables.at("l").find("k")).dictionary().size() ==
                    3);
            }
        }
    }
}

TEST_CASE("E2E: a long condition over a join is pushed down whole", "[e2e][filter][join]") {
    runtime::Table a;
    a.add_column("k", Column<std::int64_t>{1, 2, 3});
    a.add_column("x", Column<std::int64_t>{10, 20, 30});
    runtime::Table b;
    b.add_column("k", Column<std::int64_t>{1, 2, 3});
    b.add_column("y", Column<std::int64_t>{5, 6, 7});
    const runtime::TableRegistry tables{{"a", a}, {"b", b}};
    // The last arm reads both sides, so what the rest implies for `a` is rebuilt.
    std::string any = "(x == 30 && y == 7)";
    std::string all = "x != 0";
    for (int k = 0; k < 4'000; ++k) {
        any += " || x == " + std::to_string((2 * k) + 11);
        all += " && x != " + std::to_string((2 * k) + 11);
    }
    CHECK(run("(a join b on k)[filter " + any + "];", tables).rows() == 1);
    CHECK(run("(a join b on k)[filter " + all + " && y != 6];", tables).rows() == 2);
}

// ─── time order of a TimeFrame sorted by other keys ──────────────────────────

namespace {

/// Two groups, each in time order, the second starting before the first ends.
const std::string kClusteredTicks =
    "let t = Table { k = [1, 2, 1, 2], ts = [ts\"2026-01-05T09:33:00\", "
    "ts\"2026-01-05T09:30:00\", ts\"2026-01-05T09:31:00\", ts\"2026-01-05T09:31:30\"], "
    "v = [1, 2, 3, 4], other = [1, 1, 1, 1] };\n"
    "let o = collect(as_timeframe(t, ts)[order { k, ts }]);\n";

}  // namespace

TEST_CASE("E2E: a duration window refuses rows out of time order", "[e2e][window][timeframe]") {
    for (const std::string query : {
             "o[window 5m, update { s = rolling_sum(v) }];",
             "o[window 5m aligned, update { s = rolling_sum(v) }];",
             "o[window 5m, select { s = sum(v) }];",
             "o[update { s = rolling_sum(v, 5m) }];",
             "o[update { s = rolling_sum(v, 5m) }, by other];",
         }) {
        INFO(query);
        CHECK(run_error(kClusteredTicks + query, {}).contains("time"));
    }
    CHECK(col_i64(run(kClusteredTicks + "o[update { s = rolling_sum(v, 5m) }, by k];", {}), "s") ==
          std::vector<std::int64_t>{3, 4, 2, 6});
    CHECK(col_i64(run(kClusteredTicks + "o[window 5m, update { s = rolling_sum(v) }, by k];", {}),
                  "s") == std::vector<std::int64_t>{3, 4, 2, 6});
    // A row count reads the rows as they stand.
    CHECK(col_i64(run(kClusteredTicks + "o[update { s = rolling_sum(v, 2) }];", {}), "s") ==
          std::vector<std::int64_t>{3, 4, 3, 6});
    CHECK(
        col_i64(run(kClusteredTicks + "o[order ts][window 5m, update { s = rolling_sum(v) }];", {}),
                "s") == std::vector<std::int64_t>{2, 5, 9, 10});
}

TEST_CASE("E2E: the time order error names the keys to group by", "[e2e][window][timeframe]") {
    // `order` is judged by the rows it leaves.
    const auto error_of = [](const std::string& keys, const std::string& rest) {
        return run_error(kClusteredTicks + "as_timeframe(t, ts)[order " + keys + "]" + rest, {});
    };
    CHECK(error_of("{ k, ts }", "[window 5m, update { n = rolling_count() }];")
              .contains("add `by k`, or `order ts` first"));
    CHECK(error_of("{ k, other, ts }", "[update { s = rolling_sum(v, 5m) }];")
              .contains("add `by { k, other }`, or `order ts` first"));
    // `other` is no longer there to group by, and `k` alone is not the whole order.
    CHECK(error_of("{ k, other, ts }", "[select { k, ts, v }][update { s = rolling_sum(v, 5m) }];")
              .contains("add `by` with the keys the rows are sorted on before 'ts'"));
}

namespace {

/// The error `query` over `kClusteredTicks` is refused with before it runs, or
/// "" when it is not.
auto refused_before_running(const std::string& query) -> std::string {
    const auto parsed = parser::parse(kClusteredTicks + query);
    REQUIRE(parsed.has_value());
    const auto lowered = parser::lower(*parsed);
    return lowered.has_value() ? "" : lowered.error().message;
}

}  // namespace

TEST_CASE("E2E: a duration window over all rows of an index on other keys is refused",
          "[e2e][index][window]") {
    const std::string roll = "[window 5m, update { s = rolling_sum(v) }];";
    CHECK(
        refused_before_running("t[index { k, ts }]" + roll)
            .contains("'ts' in order only within each k\n  hint: add `by k`, or `order ts` first"));
    for (const std::string query : {
             "t[index { k, ts }, window 5m, update { s = rolling_sum(v) }];",
             "t[index { k, ts }, window 5m aligned, select { s = sum(v) }];",
             "t[index { k, ts }][update { s = rolling_sum(v, 5m) }];",
             "t[index { k, ts }][update { s = 1 + rolling_sum(v, 5m) }];",
             "t[index { k, ts }][filter v > 1][update { w = v }][window 5m, update { s = "
             "rolling_sum(v) }];",
             "t[index { k, ts }][filter k != 1][update { s = rolling_sum(v, 5m) }];",
             "let c = t[index { k, ts }];\nc[update { s = rolling_sum(v, 5m) }];",
             // The filter was on another value than the one `k` has now.
             "t[filter k == 1][update { k = v }][index { k, ts }][update { s = rolling_sum(v, 5m) "
             "}];",
         }) {
        INFO(query);
        CHECK(refused_before_running(query).contains("add `by k`"));
    }
    CHECK(refused_before_running("t[index { k, other, ts }][rename { g = k }]" + roll)
              .contains("add `by { g, other }`"));
    CHECK(refused_before_running("t[index { k, other, ts }][filter k == 1]" + roll)
              .contains("add `by other`"));
}

TEST_CASE("E2E: a duration window over an index in time order runs", "[e2e][index][window]") {
    const std::string roll = "[update { s = rolling_sum(v, 5m) }];";
    for (const auto& query : std::initializer_list<std::string>{
             "t[index { ts, k }]" + roll,
             "t[index { k, ts }][order ts]" + roll,
             "t[index { k, ts }][update { s = rolling_sum(v, 5m) }, by k];",
             // A count window reads the rows as they stand.
             "t[index { k, ts }][window 5m, update { s = rolling_sum(v, 2) }];",
             // One value of `k`, however the program says so.
             "t[index { k, ts }][filter k == 1]" + roll,
             "t[index { k, ts }][filter v > 0 && 1 == k]" + roll,
             "t[filter k == 1][index { k, ts }]" + roll,
             "t[filter k == 1][select { g = k, ts, v }][index { g, ts }]" + roll,
             "t[update { k = 7 }][index { k, ts }]" + roll,
             "let a = t[filter k == 1];\nlet b = a[index { k, ts }];\nb" + roll,
             "(t join Table { k = [1, 2], w = [5, 6] } on k)[filter k == 1][index { k, ts }]" +
                 roll,
             "let j = (t join Table { k = [1, 2], w = [5, 6] } on k)[filter k == 1];\n"
             "j[index { k, ts }][update { s = rolling_sum(v, 5m) }] semi join j on ts;",
             "t[filter k == 1][select { v = sum(v) }, by { k, ts }][index { k, ts }]" + roll,
             "(t[filter k == 1] as DataFrame<{ k: Int64, ts: Timestamp, v: Int64 }>)"
             "[index { k, ts }]" +
                 roll,
         }) {
        INFO(query);
        CHECK(refused_before_running(query).empty());
        CHECK(run(kClusteredTicks + query, {}).rows() > 0);
    }
    // A scalar is one value too.
    CHECK(
        refused_before_running("let one = 1;\nt[filter k == one][index { k, ts }]" + roll).empty());
    // A few rows may lie in one group: the data decides.
    CHECK(run(kClusteredTicks + "t[index { k, ts }][head 2]" + roll, {}).rows() == 2);
}

TEST_CASE("E2E: resample does not depend on how a TimeFrame is clustered",
          "[e2e][resample][timeframe]") {
    // The middle bar has a row of each group.
    for (const std::string source : {"o", "as_timeframe(t, ts)"}) {
        INFO(source);
        const auto bars =
            run(kClusteredTicks + source +
                    "[resample 1m, select { s = sum(v), hi = quantile(v, 1.0), n = count() }];",
                {});
        CHECK(col_i64(bars, "s") == std::vector<std::int64_t>{2, 7, 1});
        CHECK(col_i64(bars, "n") == std::vector<std::int64_t>{1, 2, 1});
        const auto grouped =
            run(kClusteredTicks + source + "[resample 1m, select { s = sum(v) }, by k];", {});
        // In time order, as the result says it is.
        CHECK(col_i64(grouped, "s") == std::vector<std::int64_t>{2, 3, 4, 1});
        CHECK(std::ranges::is_sorted(std::get<Column<Timestamp>>(*grouped.find("ts"))));
    }
}

// ─── index ───────────────────────────────────────────────────────────────────

namespace {

/// Rows out of order, with a time column `ts`, a second one `due` and a key `k`.
const std::string kIndexTable =
    "let t = Table(6)[update { k = rep([2, 1]), ts = Date(rep([3, 3, 1])), "
    "due = Date(9 - seq(0)), v = seq(0) }];\n";

}  // namespace

TEST_CASE("E2E: index makes a TimeFrame on its time key wherever it stands", "[e2e][index]") {
    // k, ts by row: (2,3) (1,3) (2,1) (1,3) (2,3) (1,1)
    const auto by_key = run(kIndexTable + "t[index { k, ts }];", {});
    CHECK(by_key.time_index() == "ts");
    CHECK(col_i64(by_key, "v") == std::vector<std::int64_t>{5, 1, 3, 2, 0, 4});
    CHECK(by_key.properties().satisfies(
        {{.name = "k", .ascending = true}, {.name = "ts", .ascending = true}}));

    const auto by_time = run(kIndexTable + "t[index { ts, k desc }];", {});
    CHECK(by_time.time_index() == "ts");
    CHECK(col_i64(by_time, "v") == std::vector<std::int64_t>{2, 5, 0, 4, 1, 3});

    // The same rows as the two steps it replaces.
    const auto steps = run(kIndexTable + "as_timeframe(t, ts)[order { k, ts }];", {});
    CHECK(steps.time_index() == by_key.time_index());
    CHECK(col_i64(steps, "v") == col_i64(by_key, "v"));

    // Backwards in time is an order, not a time index; the other key is one.
    CHECK_FALSE(run(kIndexTable + "t[index { ts desc }];", {}).time_index().has_value());
    CHECK(run(kIndexTable + "t[index { ts desc, due }];", {}).time_index() == "due");
}

TEST_CASE("E2E: index without a time key is a DataFrame", "[e2e][index]") {
    // Also from a TimeFrame, whose time index does not become a last key.
    const auto out = run(kIndexTable + "as_timeframe(t, ts)[index k];", {});
    CHECK_FALSE(out.time_index().has_value());
    REQUIRE(out.ordering().has_value());
    CHECK(out.ordering()->size() == 1);
    CHECK(col_i64(out, "v") == std::vector<std::int64_t>{5, 1, 3, 2, 0, 4});
    // Another time index replaces the first.
    CHECK(run(kIndexTable + "as_timeframe(t, ts)[index due];", {}).time_index() == "due");
}

TEST_CASE("E2E: index runs before window and after resample", "[e2e][index]") {
    const auto out = run(
        kIndexTable + "t[index { k, ts }, window 2d, update { s = rolling_sum(v) }, by k];", {});
    CHECK(col_i64(out, "s") == std::vector<std::int64_t>{5, 1, 4, 2, 0, 4});
    // `order` stands in the same place.
    const auto ordered = run(kIndexTable +
                                 "as_timeframe(t, ts)[order { k, ts }, window 2d, "
                                 "update { s = rolling_sum(v) }, by k];",
                             {});
    CHECK(col_i64(ordered, "s") == col_i64(out, "s"));

    // The rows it reads may be clustered by the group as well as by time.
    for (const std::string keys : {"ts", "{ k, ts }", "{ ts, k }"}) {
        INFO(keys);
        const auto bars = run(kClusteredTicks + "t[index " + keys +
                                  "][resample 1m, select { s = sum(v) }, by k, "
                                  "index { k desc, ts }];",
                              {});
        CHECK(bars.time_index() == "ts");
        CHECK(col_i64(bars, "k") == std::vector<std::int64_t>{2, 2, 1, 1});
        CHECK(col_i64(bars, "s") == std::vector<std::int64_t>{2, 4, 3, 1});
    }
}

TEST_CASE("E2E: index names its time index when several keys could be it", "[e2e][index]") {
    const auto out = run(kIndexTable + "t[index { k, due, ts }, time due];", {});
    CHECK(out.time_index() == "due");
    // by row (k, due): (2,9) (1,8) (2,7) (1,6) (2,5) (1,4)
    CHECK(col_i64(out, "v") == std::vector<std::int64_t>{5, 3, 1, 4, 2, 0});
    CHECK(run(kIndexTable + "t[index { k, due, ts }, time ts];", {}).time_index() == "ts");
    CHECK(run(kIndexTable + "t[index ts, time `ts`];", {}).time_index() == "ts");
    CHECK(run(kIndexTable + "t[index { due, ts }, time due, head 1];", {}).rows() == 1);

    // A Date before the time index may be the day it falls on.
    const std::string days =
        "let d = Table(3)[update { ts = ts\"2026-01-05T09:00:00\", day = Date(ts), v = 1 }];\n";
    CHECK(run(days + "d[index { day, ts }, time ts][update { s = rolling_sum(v, 1h) }];", {})
              .time_index() == "ts");

    // `time` stays a column name.
    const std::string named = "let n = Table(2)[update { time = Date(seq(0)), v = 1 - seq(0) }];\n";
    CHECK(run(named + "n[index { v, time }, time time];", {}).time_index() == "time");
    CHECK(run(named + "n[index time, time];", {}).columns.size() == 1);
}

TEST_CASE("E2E: index states an order and its type", "[e2e][index]") {
    const auto out = run(kIndexTable +
                             "let r = t[select { k, ts, v }][index { k, ts }]"
                             " as TimeFrame<{ k: Int64, ts: Date, v: Int64 }>;\n"
                             "Table { k = [1, 2] } join r on k take first;",
                         {});
    CHECK(col_i64(out, "v") == std::vector<std::int64_t>{5, 2});
}

TEST_CASE("E2E: index refuses what it cannot index", "[e2e][index]") {
    // The runtime check, for a table whose types are not known before.
    runtime::Table u;
    u.add_column("ts", Column<Date>{Date{1}});
    u.add_column("due", Column<Date>{Date{2}});
    const auto error_of = [&](const std::string& query) {
        return run_error(kIndexTable + query, {{"u", u}});
    };
    CHECK(error_of("u[index { ts, due }];").contains("both 'ts' and 'due'"));
    CHECK(error_of("u[index { ts, due }];").contains("}, time ts`"));
    CHECK(error_of("u[index nope];").contains("column 'nope' not found"));
    CHECK(error_of("t[index { k, ts }, time k];").contains("must be a Date or Timestamp column"));
    CHECK(refused_before_running("t[index { k, ts }, time k];")
              .contains("must be a Date or Timestamp column"));
    CHECK(error_of("t[update { ts = case { v > 2 => ts, else => null } }][index { k, ts }];")
              .contains("time index 'ts' is null"));
    // Only the time index: another key may be null.
    CHECK(run(kIndexTable + "t[update { k = case { v > 2 => k, else => null } }][index { k, ts }];",
              {})
              .time_index() == "ts");

    const auto rejected = [](const std::string& query) {
        const auto parsed = parser::parse(kIndexTable + query);
        if (!parsed.has_value()) {
            return parsed.error().message;
        }
        const auto lowered = parser::lower(*parsed);
        REQUIRE_FALSE(lowered.has_value());
        return lowered.error().message;
    };
    CHECK(rejected("t[index { k, ts, due }];").contains("both 'ts' and 'due'"));
    CHECK(rejected("t[index nope];").contains("nope"));
    CHECK(rejected("t[index { k, ts }, time due];").contains("must be an ascending key"));
    CHECK(rejected("t[index { k, ts desc }, time ts];").contains("must be an ascending key"));
    CHECK(rejected("t[order { k, ts }, time ts];").contains("expected"));
    CHECK(rejected("t[index {}];").contains("at least one key"));
    CHECK(rejected("t[order v, index k];").contains("order and index"));
    CHECK(rejected("t[index v, index k];").contains("duplicate index"));
}

TEST_CASE("E2E: index stays a column name", "[e2e][index]") {
    const std::string table = "let t = Table(3)[update { index = 2 - seq(0), v = seq(0) }];\n";
    CHECK(run(table + "t[index];", {}).columns.size() == 1);
    CHECK(col_i64(run(table + "t[index = v * 2];", {}), "index") ==
          std::vector<std::int64_t>{0, 2, 4});
    CHECK(run(table + "t[{ index, v }];", {}).columns.size() == 2);
    CHECK(col_i64(run(table + "t[filter index > 0, index index];", {}), "v") ==
          std::vector<std::int64_t>{1, 0});
}
