// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Integer `%`, `floordiv` and `floormod` by zero have no value: the row is
// null (SPEC.md Section 3, Arithmetic Type Rules), on every evaluation path.

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/nullability.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/repl/repl.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <utility>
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

/// A column's values, nullopt where the row is null.
auto values(const runtime::Table& table, const std::string& name)
    -> std::vector<std::optional<std::int64_t>> {
    const auto* entry = table.find_entry(name);
    REQUIRE(entry != nullptr);
    const auto& column = std::get<Column<std::int64_t>>(*entry->column);
    std::vector<std::optional<std::int64_t>> out;
    out.reserve(column.size());
    for (std::size_t i = 0; i < column.size(); ++i) {
        if (entry->validity.has_value() && !(*entry->validity)[i]) {
            out.emplace_back(std::nullopt);
        } else {
            out.emplace_back(column[i]);
        }
    }
    return out;
}

auto single(const runtime::Table& table, const std::string& name) -> std::int64_t {
    const auto got = values(table, name);
    REQUIRE(got.size() == 1);
    REQUIRE(got.front().has_value());
    return *got.front();  // NOLINT(bugprone-unchecked-optional-access)
}

constexpr const char* kTable = "let t = Table { x = [5, -7, 6], d = [0, 2, 4] };\n";
constexpr std::optional<std::int64_t> kNull = std::nullopt;

}  // namespace

TEST_CASE("integer modulo by a zero column value is null", "[zero_divisor]") {
    auto result = run(std::string(kTable) + "t[update { m = x % d, k = x % d + 1 }];");
    REQUIRE(result.has_value());
    CHECK(values(*result, "m") == std::vector{kNull, std::optional<std::int64_t>{-1}, {2}});
    CHECK(values(*result, "k") == std::vector{kNull, std::optional<std::int64_t>{0}, {3}});
}

TEST_CASE("integer modulo by a zero literal is null in every row", "[zero_divisor]") {
    auto result = run(std::string(kTable) + "t[update { m = x % 0 }];");
    REQUIRE(result.has_value());
    CHECK(values(*result, "m") == std::vector{kNull, kNull, kNull});
}

TEST_CASE("floordiv and floormod by zero are null", "[zero_divisor]") {
    auto result =
        run(std::string(kTable) + "t[update { q = floordiv(x, d), r = floormod(x, d) }];");
    REQUIRE(result.has_value());
    CHECK(values(*result, "q") == std::vector{kNull, std::optional<std::int64_t>{-4}, {1}});
    CHECK(values(*result, "r") == std::vector{kNull, std::optional<std::int64_t>{1}, {2}});
    // Inside arithmetic, where the numeric tree splices the kernel's column.
    auto nested =
        run(std::string(kTable) + "t[update { q = floordiv(x, d) + 1, r = floormod(x, d) * 2 }];");
    REQUIRE(nested.has_value());
    CHECK(values(*nested, "q") == std::vector{kNull, std::optional<std::int64_t>{-3}, {2}});
    CHECK(values(*nested, "r") == std::vector{kNull, std::optional<std::int64_t>{2}, {4}});
    // A floor call inside a cast, and inside a floor call: neither is spliced.
    for (const char* field :
         {"Int64(Float64(floordiv(x, d))) + 1", "floordiv(floordiv(x, d), 1) + 1"}) {
        INFO(field);
        auto inner = run(std::string(kTable) + "t[update { q = " + field + " }];");
        REQUIRE(inner.has_value());
        CHECK(values(*inner, "q") == std::vector{kNull, std::optional<std::int64_t>{-3}, {2}});
    }
}

TEST_CASE("a zero-divisor row never matches a filter on the remainder", "[zero_divisor]") {
    // 5 % 0 was 0, so `== 0` matched it.
    auto zero = run(std::string(kTable) + "t[filter x % d == 0][select { n = count() }];");
    REQUIRE(zero.has_value());
    CHECK(single(*zero, "n") == 0);
    auto nonzero = run(std::string(kTable) + "t[filter x % d != 0][select { n = count() }];");
    REQUIRE(nonzero.has_value());
    CHECK(single(*nonzero, "n") == 2);
}

TEST_CASE("the fused remainder filter reads a zero divisor as null and not false",
          "[zero_divisor]") {
    // `x % d == 0` over two plain Int64 columns runs the fused arithmetic
    // compare kernel. Its zero-divisor row is null, so a `!` or `||` above it
    // stays null and drops the row, where a false would keep it.
    // Computed columns are plain Int64 (a literal's may be stored compact,
    // which the kernel does not take): x = [5, 12, 19], d = [0, 2, 4].
    const std::string table =
        "let t = Table(3)[update { i = seq(0, 1) }][update { x = i * 7 + 5, d = i * 2 }];\n";
    const auto count = [&](const std::string& predicate) {
        auto result = run(table + "t[filter " + predicate + "][select { n = count() }];");
        REQUIRE(result.has_value());
        return single(*result, "n");
    };
    CHECK(count("x % d == 0") == 1);
    CHECK(count("x % d != 0") == 1);
    CHECK(count("!(x % d == 0)") == 1);
    CHECK(count("x % d == 0 || x > 99") == 1);
    CHECK(count("x % 0 == 0") == 0);
    CHECK(count("!(x % 0 == 0)") == 0);
}

TEST_CASE("an aggregate skips a zero-divisor row", "[zero_divisor]") {
    auto result =
        run("Table { x = [5, 6, 7], d = [0, 4, 0], g = [1, 1, 2] }"
            "[select { s = min(x % d) }, by g];");
    REQUIRE(result.has_value());
    CHECK(values(*result, "s") == std::vector<std::optional<std::int64_t>>{2, std::nullopt});
}

TEST_CASE("zero divisors are null on the parallel and grouped paths", "[zero_divisor]") {
    // Big enough to split across workers; a third of the divisors are 0.
    const std::string big =
        "let t = Table(300000)[update { i = seq(0, 1) }]"
        "[update { x = i % 3 + 5, d = (i % 3) * 2, g = i % 2 }];\n";
    const std::string count_nulls = "[select { n = sum(Int64(is_null(m))), s = sum(m) }];";
    for (const char* update : {"t[update { m = x % d }]", "t[update { m = floormod(x, d) }]",
                               "t[update { m = x % d + i - i }]", "t[update { m = x % d }, by g]",
                               // A computed divisor, and a call as the dividend: both evaluated.
                               "t[update { m = (x * 1) % (d + 0) }]",
                               "t[update { m = abs(x) % d }]", "t[update { m = x % abs(d) }]",
                               // Spliced into a numeric tree as a precomputed column.
                               "t[update { m = floormod(x, d) + i - i }]"}) {
        INFO(update);
        std::string source = big;
        source += update;
        source += count_nulls;
        auto result = run(source);
        REQUIRE(result.has_value());
        CHECK(single(*result, "n") == 100000);
        CHECK(single(*result, "s") == 300000);  // 100000 * (6 % 2 + 7 % 4)
    }
}

TEST_CASE("a float modulo by zero stays NaN, not null", "[zero_divisor]") {
    auto result = run("Table { x = [5.0], d = [0.0] }[update { m = x % d }];");
    REQUIRE(result.has_value());
    const auto* entry = result->find_entry("m");
    REQUIRE(entry != nullptr);
    CHECK_FALSE(entry->validity.has_value());
}

TEST_CASE("a float dividend over an integer zero divisor is fmod, not null", "[zero_divisor]") {
    auto result =
        run("Table(3)[update { i = seq(0, 1) }][update { f = Float64(i) + 0.5, d = i * 0 }]"
            "[update { m = f % d, k = (f * 2.0) % d }];");
    REQUIRE(result.has_value());
    for (const char* name : {"m", "k"}) {
        INFO(name);
        const auto* entry = result->find_entry(name);
        REQUIRE(entry != nullptr);
        CHECK_FALSE(entry->validity.has_value());
    }
}

TEST_CASE("scalar modulo by zero is null", "[zero_divisor][repl]") {
    runtime::ExternRegistry registry;
    repl::ReplConfig config;
    config.persistent_history = false;
    repl::ReplSession session(config, registry);
    for (const char* source : {"5 % 0;", "let b = 7; let z = 0; b % z;", "floormod(7, 0);"}) {
        INFO(source);
        const auto result = session.execute(source);
        REQUIRE(result.ok);
        REQUIRE(result.scalar.has_value());
        const auto& scalar = *result.scalar;  // NOLINT(bugprone-unchecked-optional-access)
        CHECK(runtime::is_null_scalar(scalar));
    }
    const auto column = session.execute("let z = 0; Table { x = [5, 6] }[update { m = x % ^z }];");
    REQUIRE(column.ok);
    REQUIRE(column.table.has_value());
    const auto& table = *column.table;  // NOLINT(bugprone-unchecked-optional-access)
    CHECK(values(table, "m") == std::vector{kNull, kNull});
}

TEST_CASE("an integer modulo may be null unless its divisor is a non-zero literal",
          "[zero_divisor][ir]") {
    const auto field = [](std::string name, ir::ColumnType type) {
        return ir::SchemaField{
            .name = std::move(name), .type = type, .nulls = ir::Nullability::Never};
    };
    const auto schema =
        ir::SchemaInfo::known({field("x", ir::ColumnType::Int64), field("d", ir::ColumnType::Int64),
                               field("f", ir::ColumnType::Float64)});
    const auto modulo = [](ir::Expr divisor, std::string dividend = "x") {
        return ir::Expr{.node = ir::BinaryExpr{
                            .op = ir::ArithmeticOp::Mod,
                            .left = ir::make_expr_ptr(
                                ir::Expr{.node = ir::ColumnRef{.name = std::move(dividend)}}),
                            .right = ir::make_expr_ptr(std::move(divisor))}};
    };
    const auto literal = [](std::int64_t v) { return ir::Expr{.node = ir::Literal{.value = v}}; };
    const auto ref = [](std::string name) {
        return ir::Expr{.node = ir::ColumnRef{.name = std::move(name)}};
    };
    CHECK(ir::expr_nullability(modulo(literal(3)), schema) == ir::Nullability::Never);
    CHECK(ir::expr_nullability(modulo(literal(0)), schema) == ir::Nullability::Maybe);
    CHECK(ir::expr_nullability(modulo(ref("d")), schema) == ir::Nullability::Maybe);
    // A float modulo is `fmod`: NaN, never null.
    CHECK(ir::expr_nullability(modulo(ref("d"), "f"), schema) == ir::Nullability::Never);
}
