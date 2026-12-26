// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// `default =` (SPEC.md 7.1, phase 2): the value a function
// gives where it has no answer: an aggregate's empty or all-null group (too
// few values for a statistic), a rolling window likewise, `lag`/`lead` past
// the edge, a cast that fails, `scalar()` over no rows. Not a null filler: a
// null input that has an answer (a null source row of `lag`, a null cast
// input, a null cell) stays null.

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/parser/scalar_bindings.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <expected>
#include <string>
#include <vector>

using namespace ibex;

namespace {

auto run(const std::string& source) -> std::expected<runtime::Table, std::string> {
    auto parsed = parser::parse(source);
    if (!parsed) {
        return std::unexpected(parsed.error().message);
    }
    auto lowered = parser::lower(*parsed);
    if (!lowered) {
        return std::unexpected(lowered.error().message);
    }
    return runtime::interpret(**lowered, {});
}

// `run` with the script's scalar `let`s (`scalar(..)` bindings) evaluated.
auto run_with_scalars(const std::string& source) -> std::expected<runtime::Table, std::string> {
    auto parsed = parser::parse(source);
    if (!parsed) {
        return std::unexpected(parsed.error().message);
    }
    auto bindings = parser::collect_scalar_binding_set(*parsed);
    if (!bindings) {
        return std::unexpected(bindings.error());
    }
    runtime::ScalarRegistry scalars;
    if (auto ok =
            runtime::materialize_deferred_scalar_bindings(bindings->deferred, {}, scalars, nullptr);
        !ok) {
        return std::unexpected(ok.error());
    }
    auto lowered = parser::lower(*parsed);
    if (!lowered) {
        return std::unexpected(lowered.error().message);
    }
    return runtime::interpret(**lowered, {}, &scalars);
}

template <typename T>
auto values(const runtime::Table& table, const std::string& name) -> std::vector<T> {
    const auto& column = std::get<Column<T>>(*table.find(name));
    return {column.begin(), column.end()};
}

auto nulls(const runtime::Table& table, const std::string& name) -> std::size_t {
    const auto* entry = table.find_entry(name);
    REQUIRE(entry != nullptr);
    if (!entry->validity.has_value()) {
        return 0;
    }
    std::size_t count = 0;
    for (std::size_t i = 0; i < table.rows(); ++i) {
        count += (*entry->validity)[i] ? 0 : 1;
    }
    return count;
}

// g == 1: two values; g == 2: all null; g == 3: one value.
constexpr const char* kTable =
    "let t = Table { g = [1, 1, 2, 3], x = [1, 2, null, 7], "
    "f = [1.5, 2.5, null, 4.0] };\n";

}  // namespace

TEST_CASE("default = gives an aggregate's value where it has no answer", "[default]") {
    auto grouped = run(std::string(kTable) +
                       "t[select { m = min(x, default = 0), s = std(f, default = -1.0), "
                       "q = quantile(f, 0.5, default = 0), a = mean(x, default = null) }, by g]"
                       "[order { g }];");
    REQUIRE(grouped.has_value());
    CHECK(values<std::int64_t>(*grouped, "m") == std::vector<std::int64_t>{1, 0, 7});
    CHECK(nulls(*grouped, "m") == 0);
    // std has no answer for fewer than two values: the all-null group and
    // the one-value group.
    CHECK(values<double>(*grouped, "s")[1] == -1.0);
    CHECK(values<double>(*grouped, "s")[2] == -1.0);
    CHECK(nulls(*grouped, "s") == 0);
    // An integer literal widens to a Float64 result.
    CHECK(values<double>(*grouped, "q")[1] == 0.0);
    // `default = null` keeps the aggregate's own null.
    CHECK(nulls(*grouped, "a") == 1);

    // Ungrouped over no rows, and in a grouped update.
    auto empty = run(std::string(kTable) +
                     "t[filter g == 9][select { s = max(x, default = 0), "
                     "c = corr(f, f, default = 0.0) }];");
    REQUIRE(empty.has_value());
    CHECK(values<std::int64_t>(*empty, "s") == std::vector<std::int64_t>{0});
    CHECK(values<double>(*empty, "c") == std::vector<double>{0.0});
    auto updated =
        run(std::string(kTable) + "t[update { m = max(x, default = -1) }, by g][order { g }];");
    REQUIRE(updated.has_value());
    CHECK(values<std::int64_t>(*updated, "m") == std::vector<std::int64_t>{2, 2, -1, 7});
}

TEST_CASE("default = panic fails only where a group with no answer is collected",
          "[default][panic]") {
    auto kept =
        run(std::string(kTable) + "t[select { m = min(x, default = panic(\"no min\")) }, by g];");
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: no min");
    auto dropped = run(std::string(kTable) +
                       "t[select { m = min(x, default = panic(\"no min\")) }, by g]"
                       "[filter g != 2];");
    REQUIRE(dropped.has_value());
    CHECK(dropped->rows() == 2);
}

TEST_CASE("default = panic without a message names the call", "[default][panic]") {
    const std::string table = "let t = Table { g = [1, 2], x = [1, 2], s = [\"1\", \"a\"] };\n";
    const auto error_of = [&](const std::string& query) {
        const auto result = run_with_scalars(table + query);
        return result.has_value() ? std::string() : result.error();
    };
    CHECK(error_of("t[filter x > 5][select { m = mean(x, default = panic) }];") ==
          "panic: mean(x) has no answer");
    // As written, on one line and without what the default itself adds.
    CHECK(error_of("t[filter x > 5][select { q = quantile(x *2,  // the median\n"
                   "  0.5, default = panic) }];") == "panic: quantile(x *2, 0.5) has no answer");
    CHECK(error_of("t[update { p = lag(x, 1, default = panic) }];") ==
          "panic: lag(x, 1) has no answer");
    CHECK(error_of("t[update { sd = rolling_std(x, 2, default = panic) }];") ==
          "panic: rolling_std(x, 2) has no answer");
    CHECK(error_of("t[update { n = Int64(s, default = panic) }];") ==
          "panic: Int64(s) has no answer");
    CHECK(error_of("t[update { n = Decimal(s, 10, 2, default = panic) }];") ==
          "panic: Decimal(s, 10, 2) has no answer");
    CHECK(error_of("let a = scalar(t[filter x > 5], x, default = panic);\nt[update { a = ^a }];")
              .contains("scalar(t[filter x > 5], x) has no answer"));
    // It waits until the value is needed, as with a message.
    CHECK(error_of("t[update { n = Int64(s, default = panic) }][filter x == 1];").empty());

    // Only there: elsewhere a panic says why.
    CHECK(error_of("t[update { n = case { x > 1 => panic, else => x } }];")
              .contains("expected '(' after 'panic'"));
    CHECK(error_of("t[update { n = coalesce(x, panic) }];").contains("expected '(' after 'panic'"));
    CHECK(error_of("t[select { n = sum(x, default = panic) }];").contains("always has an answer"));
}

TEST_CASE("default = is checked", "[default]") {
    // The default must have the aggregate's type.
    auto mistyped = run(std::string(kTable) + "t[select { m = min(x, default = 0.5) }, by g];");
    REQUIRE_FALSE(mistyped.has_value());
    CHECK(mistyped.error().find("default =") != std::string::npos);
    // Built-ins that do not take one refuse it rather than ignore it.
    for (const char* call : {"count(x, default = 0)", "first_null(x, default = 0)",
                             "rolling_count(default = 0)", "abs(x, default = 0)"}) {
        INFO(call);
        auto refused = run(std::string(kTable) + "t[update { y = " + call + " }];");
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().find("default") != std::string::npos);
    }
}

TEST_CASE("a value default makes an aggregate never null", "[default][ir]") {
    auto parsed = parser::parse(std::string(kTable) +
                                "t[select { m = min(x, default = 0), n = min(x) }, by g];");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    const auto schema = ir::infer_schema(**lowered);
    REQUIRE(schema.find("m") != nullptr);
    CHECK(schema.find("m")->non_null());
    REQUIRE(schema.find("n") != nullptr);
    CHECK(schema.find("n")->may_be_null());
}

TEST_CASE("default = on lag and lead covers the rows past the edge", "[default][lag]") {
    constexpr const char* kShift =
        "let t = Table { g = [1, 1, 2, 2, 2], x = [1, null, 3, 4, 5], "
        "s = [\"a\", \"b\", \"c\", \"d\", \"e\"] };\n";
    auto plain = run(std::string(kShift) +
                     "t[update { l = lag(x, 1, default = 0), d = lead(x, 2, default = -1), "
                     "s1 = lag(s, 1, default = \"none\"), n = lag(x, 1, default = null) }];");
    REQUIRE(plain.has_value());
    // Row 2's previous row holds a null: an answer, so it stays null.
    CHECK(values<std::int64_t>(*plain, "l")[0] == 0);
    CHECK(values<std::int64_t>(*plain, "l")[1] == 1);
    CHECK(nulls(*plain, "l") == 1);
    CHECK(values<std::int64_t>(*plain, "d")[3] == -1);
    CHECK(values<std::int64_t>(*plain, "d")[4] == -1);
    CHECK(nulls(*plain, "d") == 0);
    CHECK(nulls(*plain, "n") == 2);  // the edge and the null source row

    // Per group: each group's own edge.
    auto grouped = run(std::string(kShift) +
                       "t[update { l = lag(x, 1, default = 0), d = lead(x, 1, default = 9), "
                       "p = lead(x, 1) }, by g];");
    REQUIRE(grouped.has_value());
    CHECK(values<std::int64_t>(*grouped, "l")[0] == 0);
    CHECK(values<std::int64_t>(*grouped, "l")[2] == 0);
    CHECK(values<std::int64_t>(*grouped, "d")[1] == 9);
    CHECK(values<std::int64_t>(*grouped, "d")[4] == 9);
    // lead of row 0 reads the null in row 1: null, with or without a default.
    CHECK(nulls(*grouped, "d") == 1);
    CHECK(nulls(*grouped, "p") == 3);

    auto mistyped = run(std::string(kShift) + "t[update { l = lag(x, 1, default = \"a\") }];");
    REQUIRE_FALSE(mistyped.has_value());
    CHECK(mistyped.error().find("default") != std::string::npos);
}

TEST_CASE("default = panic on lag poisons only the edge rows", "[default][lag][panic]") {
    constexpr const char* kShift = "let t = Table { g = [1, 1, 2, 2, 2], x = [1, 2, 3, 4, 5] };\n";
    for (const char* by : {"", ", by g"}) {
        INFO(by);
        auto kept = run(std::string(kShift) + "t[update { l = lag(x, 1, default = panic(\"p\")) }" +
                        by + "][filter x != 1];");
        if (std::string(by).empty()) {
            REQUIRE(kept.has_value());  // only row 0 is past the edge
            CHECK(kept->rows() == 4);
        } else {
            REQUIRE_FALSE(kept.has_value());  // group 2's first row is kept
            CHECK(kept.error() == "panic: p");
        }
        auto dropped =
            run(std::string(kShift) + "t[update { l = lag(x, 1, default = panic(\"p\")) }" + by +
                "][filter x != 1 && x != 3];");
        REQUIRE(dropped.has_value());
        CHECK(dropped->rows() == 3);
    }
}

TEST_CASE("default = on the rolling functions", "[default][rolling]") {
    auto rolled =
        run("let t = as_timeframe(Table { ts = [1, 2, 3, 4], f = [1.0, 2.0, 4.0, 8.0] }, \"ts\");\n"
            "t[window 2ns, update { r = rolling_std(f), r0 = rolling_std(f, default = 0) }];");
    REQUIRE(rolled.has_value());
    // One value in the first window: no standard deviation.
    CHECK(nulls(*rolled, "r") == 1);
    CHECK(nulls(*rolled, "r0") == 0);
    CHECK(values<double>(*rolled, "r0")[0] == 0.0);
    CHECK(values<double>(*rolled, "r0")[1] == values<double>(*rolled, "r")[1]);
}

TEST_CASE("default = on a cast covers the values it cannot cast", "[default][cast]") {
    constexpr const char* kStrings =
        "let t = Table { s = [\"1\", \"x\", null, \"4.5\"], f = [1.0, 2.5, null, 4.0] };\n";
    auto nested = run(std::string(kStrings) +
                      "t[update { a = Float64(Int64(s, default = -1), default = 0) }];");
    REQUIRE(nested.has_value());
    CHECK(values<double>(*nested, "a")[1] == -1.0);
    CHECK(nulls(*nested, "a") == 1);
    auto guarded = run(std::string(kStrings) +
                       "t[update { a = Int64(s, default = panic(\"bad\")) + 1 }]"
                       "[filter is_null(s)];");
    REQUIRE(guarded.has_value());
    CHECK(nulls(*guarded, "a") == 1);
    auto cast = run(std::string(kStrings) +
                    "t[update { a = Int64(s, default = -1), b = Int64(s, default = null), "
                    "c = Float64(s, default = 0.0), d = Int(f, default = 0) }];");
    REQUIRE(cast.has_value());
    CHECK(values<std::int64_t>(*cast, "a")[0] == 1);
    CHECK(values<std::int64_t>(*cast, "a")[1] == -1);
    CHECK(values<std::int64_t>(*cast, "a")[3] == -1);
    CHECK(nulls(*cast, "a") == 1);  // the null input stays null
    CHECK(nulls(*cast, "b") == 3);
    CHECK(values<double>(*cast, "c")[3] == 4.5);
    CHECK(values<double>(*cast, "c")[1] == 0.0);
    CHECK(values<std::int64_t>(*cast, "d")[1] == 0);
    CHECK(values<std::int64_t>(*cast, "d")[3] == 4);

    auto kept =
        run(std::string(kStrings) + "t[update { a = Int64(s, default = panic(\"bad\")) }];");
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: bad");
    auto dropped = run(std::string(kStrings) +
                       "t[update { a = Int64(s, default = panic(\"bad\")) }][filter s == \"1\"];");
    REQUIRE(dropped.has_value());
    CHECK(dropped->rows() == 1);
    // A default of another type is refused, naming the cast.
    auto mistyped = run(std::string(kStrings) + "t[update { a = Int64(s, default = f) }];");
    REQUIRE_FALSE(mistyped.has_value());
    CHECK(mistyped.error() == "Int64(): `default =` must have type Int64, got Float64");
    auto decimal = run(std::string(kStrings) + "t[update { a = Decimal(s, 10, 2, default = f) }];");
    REQUIRE_FALSE(decimal.has_value());
    CHECK(decimal.error() ==
          "Decimal(): `default =` must have type Decimal (or Int, which widens), got Float64");
}

TEST_CASE("a cast evaluates a row-local default only on failed conversions", "[default][cast]") {
    const std::string table = R"(let t = Table { s = ["1", "x", null, "y"],
        alt = ["bad", "2", "bad", "4"], x = [10, 20, 30, 40] };)";
    auto out = run(table + "t[update { v = Int64(s, default = Int64(alt)) }];");
    REQUIRE(out.has_value());
    CHECK(values<std::int64_t>(*out, "v")[0] == 1);
    CHECK(values<std::int64_t>(*out, "v")[1] == 2);
    CHECK(values<std::int64_t>(*out, "v")[3] == 4);
    CHECK(nulls(*out, "v") == 1);
    auto lagged = run(table + "t[update { v = Int64(s, default = lag(x, 1, default = 0)) }];");
    REQUIRE(lagged.has_value());
    CHECK(values<std::int64_t>(*lagged, "v")[1] == 10);
    CHECK(values<std::int64_t>(*lagged, "v")[3] == 30);
}

TEST_CASE("cast defaults carry poison only from selected rows", "[default][cast]") {
    const std::string table = R"(let t = Table { s = ["1", null, "x"], x = [1, 2, 3] };
        t[update { alt = case { x == 2 => panic("unused"), else => x } }])";
    auto out = run(table + "[select { v = Int64(s, default = alt) }];");
    REQUIRE(out.has_value());
    CHECK(nulls(*out, "v") == 1);
    CHECK(values<std::int64_t>(*out, "v")[2] == 3);

    auto nested = run(R"(let t = Table { s = ["1", "x"], x = [1, 2] };
        t[update { alt = case { x == 2 => panic("selected"), else => x } }]
         [select { v = coalesce(Int64(s, default = alt), 0) + 1 }];)");
    REQUIRE_FALSE(nested.has_value());
    CHECK(nested.error() == "panic: selected");
}

TEST_CASE("default = on scalar() covers a table with no row", "[default][scalar]") {
    constexpr const char* kSmall = "let t = Table { x = [1, 2, 3], f = [1.0, 2.0, 3.0] };\n";
    auto given = run_with_scalars(std::string(kSmall) +
                                  "let a = scalar(t[filter x > 5], x, default = -1);\n"
                                  "let b = scalar(t[filter x > 2], x, default = -1);\n"
                                  "let c = scalar(t[filter x > 5], f, default = 0);\n"
                                  "let e = scalar(t[filter x > 5], x, default = null);\n"
                                  "t[filter x == 1, update { a = ^a, b = ^b, c = ^c, e = ^e }];");
    REQUIRE(given.has_value());
    CHECK(values<std::int64_t>(*given, "a") == std::vector<std::int64_t>{-1});
    CHECK(values<std::int64_t>(*given, "b") == std::vector<std::int64_t>{3});
    CHECK(values<double>(*given, "c") == std::vector<double>{0.0});
    CHECK(nulls(*given, "e") == 1);

    auto many = run_with_scalars(std::string(kSmall) +
                                 "let a = scalar(t, x, default = -1);\nt[update { a = ^a }];");
    REQUIRE_FALSE(many.has_value());  // more than one row stays an error
    auto panicked = run_with_scalars(
        std::string(kSmall) +
        "let a = scalar(t[filter x > 5], x, default = panic(\"no row\"));\nt[update { a = ^a }];");
    REQUIRE_FALSE(panicked.has_value());
    CHECK(panicked.error().find("panic: no row") != std::string::npos);
    auto mistyped = run_with_scalars(
        std::string(kSmall) +
        "let a = scalar(t[filter x > 5], x, default = \"s\");\nt[update { a = ^a }];");
    REQUIRE_FALSE(mistyped.has_value());
    CHECK(mistyped.error().find("default") != std::string::npos);
    // Also when the table has a row: the data does not decide the type check.
    auto mistyped_with_row = run_with_scalars(
        std::string(kSmall) +
        "let a = scalar(t[filter x > 2], x, default = \"s\");\nt[update { a = ^a }];");
    REQUIRE_FALSE(mistyped_with_row.has_value());
    CHECK(mistyped_with_row.error().find("default") != std::string::npos);
}

TEST_CASE("default = on the Decimal and Date casts", "[default][cast]") {
    auto cast =
        run("let t = Table { s = [\"1.25\", \"x\", null], n = [1, 3000000000, null] };\n"
            "t[update { d = Decimal(s, 6, 2, default = 0), e = Decimal(s, 6, 2, default = null), "
            "dt = Date(n, default = date\"1970-01-01\") }];");
    REQUIRE(cast.has_value());
    CHECK(nulls(*cast, "d") == 1);  // only the null input
    CHECK(nulls(*cast, "e") == 2);
    CHECK(nulls(*cast, "dt") == 1);
    auto kept =
        run("let t = Table { n = [1, 3000000000] };\n"
            "t[update { d = Date(n, default = panic(\"bad day\")) }];");
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: bad day");
}

TEST_CASE("an aggregate's default reaches a correlated subquery's missing keys",
          "[default][subquery]") {
    constexpr const char* kTables =
        "let t = Table { k = [1, 2, 3], v = [5, 0, 7] };\n"
        "let u = Table { k = [1, 1, 3], w = [4, 6, 9] };\n";
    // Key 2 has no inner rows: max over none, so its default 0.
    auto matched = run(std::string(kTables) +
                       "t[filter v >= scalar(u[filter k == outer(k), "
                       "select { m = max(w, default = 0) }])];");
    REQUIRE(matched.has_value());
    CHECK(values<std::int64_t>(*matched, "k") == std::vector<std::int64_t>{2});
    auto panicked = run(std::string(kTables) +
                        "t[filter v <= scalar(u[filter k == outer(k), "
                        "select { m = max(w, default = panic(\"no w\")) }])];");
    REQUIRE_FALSE(panicked.has_value());
    CHECK(panicked.error() == "panic: no w");
    // The subquery always has one row, so scalar() itself takes no default.
    auto refused = run(std::string(kTables) +
                       "t[filter v >= scalar(u[filter k == outer(k), select { m = max(w) }], "
                       "default = 0)];");
    REQUIRE_FALSE(refused.has_value());
    CHECK(refused.error().find("give the aggregate the default") != std::string::npos);
}

TEST_CASE("sum is total: 0 over no values, and it takes no default", "[default][sum]") {
    const std::string table =
        std::string(kTable) +
        "let d = Table { g = [1, 2], v = [decimal\"1.25\", null] };\n"
        "let ts = Table { ts = [1000000000, 2000000000, 3000000000], v = [1, null, 3] };\n";
    // Grouped, over an all-null group.
    auto grouped = run(table + "t[select { s = sum(x), sf = sum(f) }, by g][order { g }];");
    REQUIRE(grouped.has_value());
    CHECK(values<std::int64_t>(*grouped, "s") == std::vector<std::int64_t>{3, 0, 7});
    CHECK(values<double>(*grouped, "sf") == std::vector<double>{4.0, 0.0, 4.0});
    CHECK(nulls(*grouped, "s") == 0);
    CHECK(nulls(*grouped, "sf") == 0);
    // Ungrouped over no rows.
    auto empty = run(table + "t[filter g == 9][select { s = sum(x), sf = sum(f) }];");
    REQUIRE(empty.has_value());
    CHECK(values<std::int64_t>(*empty, "s") == std::vector<std::int64_t>{0});
    CHECK(values<double>(*empty, "sf") == std::vector<double>{0.0});
    // A grouped update broadcasts the 0.
    auto updated = run(table + "t[update { s = sum(x) }, by g][order { g }];");
    REQUIRE(updated.has_value());
    CHECK(values<std::int64_t>(*updated, "s") == std::vector<std::int64_t>{3, 3, 0, 7});
    CHECK(nulls(*updated, "s") == 0);
    // A Decimal sum is 0 of its type.
    auto decimal = run(table + "d[select { s = sum(v) }, by g][order { g }];");
    REQUIRE(decimal.has_value());
    CHECK(nulls(*decimal, "s") == 0);
    // A rolling window of only nulls sums to 0.
    auto rolling =
        run(table + "as_timeframe(ts, \"ts\")[window 1s, update { r = rolling_sum(v) }];");
    REQUIRE(rolling.has_value());
    CHECK(values<std::int64_t>(*rolling, "r") == std::vector<std::int64_t>{1, 0, 3});
    CHECK(nulls(*rolling, "r") == 0);
    // A poisoned input still poisons its group: 0 is for no values, not for
    // a value that failed.
    auto poisoned = run(table +
                        "t[update { y = case { g == 2 => panic(\"bad\"), else => x } }]"
                        "[select { s = sum(y) }, by g];");
    REQUIRE_FALSE(poisoned.has_value());
    CHECK(poisoned.error() == "panic: bad");
    // A correlated subquery's key with no inner rows sums to 0, as the
    // ungrouped sum over no rows does, inside a larger expression too.
    const std::string outer =
        "let o = Table { k = [1, 2, 3], lim = [0.0, 0.0, -1.0] };\n"
        "let i = Table { k = [1, 1, 2], f = [1.5, 2.5, null] };\n";
    auto correlated =
        run(outer + "o[filter lim < scalar(i[filter k == outer(k), select { s = sum(f) }])];");
    REQUIRE(correlated.has_value());
    CHECK(values<std::int64_t>(*correlated, "k") == std::vector<std::int64_t>{1, 3});
    auto compound = run(outer +
                        "o[filter lim < scalar(i[filter k == outer(k), "
                        "select { s = coalesce(sum(f), 5.0) }])];");
    REQUIRE(compound.has_value());
    CHECK(values<std::int64_t>(*compound, "k") == std::vector<std::int64_t>{1, 3});
    // The selected expression's value over no rows, for a missing key.
    const std::string sub =
        "let t = Table { k = [1, 2, 3], v = [5, 0, 7] };\n"
        "let u = Table { k = [1, 1, 3], w = [4, 6, null] };\n";
    const auto kept = [&](const std::string& select, const char* op) {
        auto out = run(sub + "t[filter v " + op + " scalar(u[filter k == outer(k), select { " +
                       select + " }])];");
        REQUIRE(out.has_value());
        return values<std::int64_t>(*out, "k");
    };
    CHECK(kept("m = max(w, default = 0) + 1", ">=") == std::vector<std::int64_t>{3});
    CHECK(kept("n = count() + 1", ">=") == std::vector<std::int64_t>{1, 3});
    CHECK(kept("m = max(w) + 1", "<") == std::vector<std::int64_t>{1});
    CHECK(kept("m = Float64(max(w, default = -1)) * 2.0", "<") == std::vector<std::int64_t>{1});
    // `default =` has nothing to do, so it is refused like count's.
    for (const char* call : {"sum(x, default = 0)", "rolling_sum(x, default = 0)"}) {
        INFO(call);
        auto refused = run(table + "t[select { s = " + call + " }, by g];");
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().find("always has an answer (0 over no values)") != std::string::npos);
    }
}
