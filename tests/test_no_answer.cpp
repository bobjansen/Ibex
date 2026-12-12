// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// The no-answer check (SPEC.md §7.1 "When a default is needed"): a partial
// call that states no fallback and is not proved to have an answer warns.

#include <ibex/ir/no_answer.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

using namespace ibex;

namespace {

auto warnings(const std::string& source) -> std::vector<std::string> {
    auto parsed = parser::parse(source);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower_script(*parsed);
    REQUIRE(lowered.has_value());
    return lowered->warnings;
}

// `x` may be null; `y` is never null (a literal column without one).
constexpr const char* kTable =
    "let t = Table { g = [1, 1, 2], x = [1, null, 3], y = [1, 2, 3] };\n";

auto one_warning_about(const std::string& source, const std::string& call) -> bool {
    const auto found = warnings(std::string(kTable) + source);
    return found.size() == 1 && found.front().starts_with(call + " may have no answer");
}

}  // namespace

TEST_CASE("an aggregate needs a default unless its column and group are proved", "[no_answer]") {
    CHECK(one_warning_about("t[select { m = min(x) }, by g];", "min(x)"));
    CHECK(warnings(std::string(kTable) + "t[select { m = min(y) }, by g];").empty());
    // A filter proves the column present.
    CHECK(warnings(std::string(kTable) + "t[filter !is_null(x)][select { m = min(x) }, by g];")
              .empty());
    // Stated fallbacks.
    for (const char* stated : {"min(x, default = 0)", "min(x, default = null)",
                               "min(x, default = panic(\"none\"))", "coalesce(min(x), 0)"}) {
        INFO(stated);
        CHECK(warnings(std::string(kTable) + "t[select { m = " + stated + " }, by g];").empty());
    }
    // Statistics that need several values are never proved.
    CHECK(one_warning_about("t[select { s = std(y) }, by g];", "std(y)"));
    // Totals need nothing: a count, and a sum (0 over no values).
    CHECK(warnings(std::string(kTable) + "t[select { n = count(), c = count(x) }, by g];").empty());
    CHECK(warnings(std::string(kTable) + "t[select { s = sum(x) }, by g];").empty());
    CHECK(warnings(std::string(kTable) + "t[filter g == 9][select { s = sum(x) }];").empty());
    CHECK(warnings(std::string(kTable) + "t[update { s = sum(x) }, by g];").empty());
}

TEST_CASE("an ungrouped aggregate needs an input with a row", "[no_answer]") {
    // The literal has rows; a filter proves none.
    CHECK(warnings(std::string(kTable) + "t[select { m = min(y) }];").empty());
    const auto filtered =
        warnings(std::string(kTable) + "t[filter g == 9][select { m = min(y) }];");
    REQUIRE(filtered.size() == 1);
    CHECK(filtered.front().find("its input may have no rows") != std::string::npos);
    // In an update the row's own group holds it.
    CHECK(warnings(std::string(kTable) + "t[filter g == 9][update { m = min(y) }];").empty());
    CHECK(one_warning_about("t[update { m = mean(x) }, by g];", "mean(x)"));
}

TEST_CASE("lag and lead need a default outside a top-level filter comparison", "[no_answer]") {
    CHECK(one_warning_about("t[update { v = Int64(x, default = lag(y, 1)) }];", "lag(y, ..)"));
    CHECK(one_warning_about("t[update { l = lag(y, 1) }];", "lag(y, ..)"));
    CHECK(warnings(std::string(kTable) + "t[update { l = lag(y, 1, default = 0) }];").empty());
    CHECK(warnings(std::string(kTable) + "t[filter y > lag(y, 1) && g == 1];").empty());
    CHECK(warnings(std::string(kTable) + "t[filter y > coalesce(lag(y, 1), 0)];").empty());
    CHECK(one_warning_about("t[filter y > abs(lag(y, 1))];", "lag(y, ..)"));
    CHECK(one_warning_about("t[filter !(y > lead(y, 1))];", "lead(y, ..)"));
    CHECK(one_warning_about("t[filter y > lag(y, 1) || g == 1];", "lag(y, ..)"));
}

TEST_CASE("a rolling function needs a present column, or two values", "[no_answer]") {
    constexpr const char* kFrame =
        "let f = as_timeframe(Table { ts = [1, 2, 3], x = [1, null, 3], y = [1.0, 2.0, 3.0] }, "
        "\"ts\");\n";
    const auto found = warnings(std::string(kFrame) +
                                "f[window 2ns, update { a = rolling_mean(x), b = rolling_min(y), "
                                "c = rolling_std(y), d = rolling_std(y, default = 0.0) }];");
    REQUIRE(found.size() == 2);
    CHECK(found[0].starts_with("rolling_mean(x)"));
    CHECK(found[1].starts_with("rolling_std(y)"));
}

TEST_CASE("min_row_count is a sound lower bound", "[no_answer]") {
    const auto plan_of = [](const std::string& source) {
        auto parsed = parser::parse(source);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        return std::move(*lowered);
    };
    CHECK(ir::min_row_count(*plan_of("Table { x = [1, 2, 3] }[order { x }];")) == 3);
    CHECK(ir::min_row_count(*plan_of("Table { x = [1, 2, 3] }[filter x > 1];")) == 0);
    CHECK(ir::min_row_count(
              *plan_of("Table { x = [1, 2, 3] }[filter x > 9, select { n = count() }];")) == 1);
    CHECK(ir::min_row_count(*plan_of("Table { x = [1, 2, 3] }[head 2];")) == 2);
}
