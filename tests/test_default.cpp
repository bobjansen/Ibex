// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// `default =` on the aggregates (plans/total-functions-plan.md, phase 2): the
// value an aggregate gives where it has no answer (an empty or all-null
// group, too few values for a statistic). Not a null filler: an aggregate of
// the null-skipping kind is null exactly when it has no answer.

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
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
                     "t[filter g == 9][select { s = sum(x, default = 0), "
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

TEST_CASE("default = is checked", "[default]") {
    // The default must have the aggregate's type.
    auto mistyped = run(std::string(kTable) + "t[select { m = min(x, default = 0.5) }, by g];");
    REQUIRE_FALSE(mistyped.has_value());
    CHECK(mistyped.error().find("default =") != std::string::npos);
    // Built-ins that do not take one refuse it rather than ignore it.
    for (const char* call : {"count(x, default = 0)", "first_null(x, default = 0)",
                             "lag(x, 1, default = 0)", "abs(x, default = 0)"}) {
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
