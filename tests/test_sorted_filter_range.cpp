// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A filter on sorted rows searches for its range instead of scanning. The
// oracle is the same rows with the ordering claim taken away, which are
// scanned: the two must agree for every key type, direction, null placement
// and comparison. `sorted_filter_range` is also checked directly, since a
// filter that silently went on scanning would pass every comparison.

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"
#include "sorted_filter_range.hpp"

using namespace ibex;
using runtime::RowRange;
using runtime::Table;

namespace {

using LiteralValue = decltype(ir::Literal::value);

constexpr std::size_t kRows = 5000;
constexpr std::array kOps{ir::CompareOp::Eq, ir::CompareOp::Ne, ir::CompareOp::Lt,
                          ir::CompareOp::Le, ir::CompareOp::Gt, ir::CompareOp::Ge};

auto col(const std::string& name) -> ir::Expr {
    return ir::Expr{.node = ir::ColumnRef{.name = name}};
}

auto lit(LiteralValue value) -> ir::Expr {
    return ir::Expr{.node = ir::Literal{.value = std::move(value)}};
}

auto compare(ir::CompareOp op, ir::Expr left, ir::Expr right,
             ir::FloatComparison floats = ir::FloatComparison{}) -> ir::Expr {
    return ir::Expr{.node = ir::CompareExpr{.op = op,
                                            .left = ir::make_expr_ptr(std::move(left)),
                                            .right = ir::make_expr_ptr(std::move(right)),
                                            .float_comparison = floats}};
}

auto logical(ir::LogicalOp op, ir::Expr left, ir::Expr right) -> ir::Expr {
    return ir::Expr{.node = ir::LogicalExpr{.op = op,
                                            .left = ir::make_expr_ptr(std::move(left)),
                                            .right = ir::make_expr_ptr(std::move(right))}};
}

auto both(ir::Expr left, ir::Expr right) -> ir::Expr {
    return logical(ir::LogicalOp::And, std::move(left), std::move(right));
}

/// One key column per type, each with 40 distinct values in scrambled order,
/// nullable twins, a second key `t`, and the input row.
auto make_table() -> Table {
    Column<std::int64_t> wide;
    Column<double> real;
    Column<Date> day;
    Column<Timestamp> stamp;
    Column<std::string> text;
    Column<Categorical>::codes_storage codes;
    Column<std::int64_t> second;
    Column<std::int64_t> row;
    // Codes run against the order of the text.
    std::vector<std::string> dictionary;
    dictionary.reserve(40);
    for (int i = 0; i < 40; ++i) {
        dictionary.push_back("s" + std::to_string(99 - i));
    }
    runtime::ValidityBitmap valid(kRows, true);
    for (std::size_t i = 0; i < kRows; ++i) {
        const auto k = static_cast<std::int64_t>((i * 7919) % 40);
        wide.push_back(k - 20);
        real.push_back(k == 39  ? std::numeric_limits<double>::quiet_NaN()
                       : k == 0 ? -0.0
                                : static_cast<double>(k) / 2.0);
        day.push_back(Date{static_cast<std::int32_t>(k - 20)});
        stamp.push_back(Timestamp{(k - 20) * 1000});
        text.push_back("s" + std::to_string(60 + k));
        codes.push_back(static_cast<std::int32_t>(k));
        second.push_back(static_cast<std::int64_t>((i * 31) % 1009));
        row.push_back(static_cast<std::int64_t>(i));
        valid.set(i, i % 7 != 0);
    }
    Table table;
    table.add_column("i", wide);
    table.add_column("i_null", std::move(wide), valid);
    table.add_column("x", real);
    table.add_column("x_null", std::move(real), valid);
    table.add_column("d", std::move(day));
    table.add_column("ts", std::move(stamp));
    table.add_column("s", text);
    table.add_column("s_null", std::move(text), valid);
    table.add_column("c", Column<Categorical>{std::move(dictionary), std::move(codes)});
    table.add_column("t", std::move(second));
    table.add_column("row", std::move(row));
    return table;
}

auto sorted(const Table& table, const std::vector<ir::OrderKey>& keys) -> Table {
    auto out = runtime::order_table(table, keys, runtime::ExecutionContext{});
    REQUIRE(out.has_value());
    REQUIRE(out->ordering().has_value());
    return std::move(*out);
}

auto without_claim(Table table) -> Table {
    table.set_properties(runtime::TableProperties::none());
    return table;
}

auto int_column(const Table& table, const char* name) -> std::vector<std::int64_t> {
    const auto& column = std::get<Column<std::int64_t>>(*table.find(name));
    std::vector<std::int64_t> out;
    out.reserve(column.size());
    for (const std::int64_t value : column) {
        out.push_back(value);
    }
    return out;
}

/// `row` identifies every input row, so equal `row` columns are equal results.
void check_same(const Table& table, const ir::Expr& predicate) {
    const auto searched = runtime::filter_table(table, predicate, nullptr, nullptr);
    const auto scanned = runtime::filter_table(without_claim(table), predicate, nullptr, nullptr);
    REQUIRE(searched.has_value());
    REQUIRE(scanned.has_value());
    REQUIRE(int_column(*searched, "row") == int_column(*scanned, "row"));
    // A range of the rows, off any word boundary, as a morsel takes it.
    const RowRange part{.begin = 1237, .count = 2500};
    const auto searched_part = runtime::filter_table_range(table, predicate, part, nullptr);
    const auto scanned_part =
        runtime::filter_table_range(without_claim(table), predicate, part, nullptr);
    REQUIRE(searched_part.has_value());
    REQUIRE(scanned_part.has_value());
    REQUIRE(int_column(*searched_part, "row") == int_column(*scanned_part, "row"));
}

auto range_of(const Table& table, const ir::Expr& predicate) -> RowRange {
    return runtime::sorted_filter_range(runtime::PredicateInput{table}, predicate,
                                        RowRange::whole(table.rows()));
}

struct KeyCase {
    std::string name;
    std::vector<LiteralValue> literals;  // below, inside (hit and miss), above
};

auto key_cases() -> std::vector<KeyCase> {
    const std::vector<LiteralValue> ints{std::int64_t{-100},
                                         std::int64_t{-20},
                                         std::int64_t{3},
                                         std::int64_t{19},
                                         std::int64_t{100},
                                         2.5,
                                         3.0};
    const std::vector<LiteralValue> reals{-1.0,
                                          0.0,
                                          7.5,
                                          7.6,
                                          19.0,
                                          100.0,
                                          std::int64_t{4},
                                          std::numeric_limits<double>::infinity(),
                                          std::numeric_limits<double>::quiet_NaN()};
    const std::vector<LiteralValue> texts{std::string{""}, std::string{"s60"}, std::string{"s75"},
                                          std::string{"s750"}, std::string{"z"}};
    return {{.name = "i", .literals = ints},
            {.name = "i_null", .literals = ints},
            {.name = "x", .literals = reals},
            {.name = "x_null", .literals = reals},
            {.name = "d", .literals = {Date{-100}, Date{-20}, Date{3}, Date{100}}},
            {.name = "ts",
             .literals = {Timestamp{-100000}, Timestamp{3000}, Timestamp{3001}, Timestamp{100000}}},
            {.name = "s", .literals = texts},
            {.name = "s_null", .literals = texts},
            {.name = "c", .literals = texts}};
}

}  // namespace

TEST_CASE("sorted filter: searching gives the rows scanning gives", "[runtime][sorted_filter]") {
    const Table table = make_table();
    for (const auto& key : key_cases()) {
        for (const bool ascending : {true, false}) {
            for (const bool nulls_first : {true, false}) {
                const Table rows = sorted(
                    table,
                    {{.name = key.name, .ascending = ascending, .nulls_first = nulls_first}});
                for (const auto& literal : key.literals) {
                    for (const auto op : kOps) {
                        for (const auto floats : {ir::FloatComparison::IEEE,
                                                  ir::FloatComparison::NaNsEqualAndGreatest}) {
                            INFO(key.name << " op " << static_cast<int>(op) << " asc " << ascending
                                          << " nulls_first " << nulls_first << " literal kind "
                                          << literal.index());
                            const auto bound = compare(op, col(key.name), lit(literal), floats);
                            check_same(rows, bound);
                            check_same(rows, compare(op, lit(literal), col(key.name), floats));
                            check_same(rows, both(bound, compare(ir::CompareOp::Lt, col("t"),
                                                                 lit(std::int64_t{500}))));
                        }
                    }
                }
            }
        }
    }
}

TEST_CASE("sorted filter: each key type narrows the rows", "[runtime][sorted_filter]") {
    const Table table = make_table();
    const std::vector<std::pair<std::string, LiteralValue>> hits{{"i", std::int64_t{3}},
                                                                 {"i_null", std::int64_t{3}},
                                                                 {"i", 3.0},
                                                                 {"x", 7.5},
                                                                 {"x_null", 7.5},
                                                                 {"x", std::int64_t{4}},
                                                                 {"d", Date{3}},
                                                                 {"ts", Timestamp{3000}},
                                                                 {"s", std::string{"s75"}},
                                                                 {"s_null", std::string{"s75"}},
                                                                 {"c", std::string{"s75"}}};
    for (const auto& [name, literal] : hits) {
        for (const bool ascending : {true, false}) {
            INFO(name << " asc " << ascending);
            const Table rows = sorted(table, {{.name = name, .ascending = ascending}});
            const auto predicate = compare(ir::CompareOp::Eq, col(name), lit(literal));
            const auto kept =
                runtime::filter_table(without_claim(rows), predicate, nullptr, nullptr);
            REQUIRE(kept.has_value());
            REQUIRE(kept->rows() > 0);
            CHECK(range_of(rows, predicate).count == kept->rows());
            CHECK(range_of(without_claim(rows), predicate).count == kRows);
        }
    }
}

TEST_CASE("sorted filter: an equality on one key searches the next", "[runtime][sorted_filter]") {
    const Table rows =
        sorted(make_table(), {{.name = "c", .ascending = true}, {.name = "t", .ascending = false}});
    const auto symbol = compare(ir::CompareOp::Eq, col("c"), lit(std::string{"s75"}));
    const auto from = compare(ir::CompareOp::Ge, col("t"), lit(std::int64_t{300}));
    const auto to = compare(ir::CompareOp::Lt, col("t"), lit(std::int64_t{600}));
    const auto predicate = both(both(symbol, from), to);
    check_same(rows, predicate);
    const auto kept = runtime::filter_table(without_claim(rows), predicate, nullptr, nullptr);
    REQUIRE(kept.has_value());
    REQUIRE(kept->rows() > 0);
    CHECK(range_of(rows, predicate).count == kept->rows());

    // A range on the first key leaves several of its values, so `t` is not
    // sorted across the rows that remain.
    const auto symbols = compare(ir::CompareOp::Ge, col("c"), lit(std::string{"s75"}));
    check_same(rows, both(symbols, from));
    CHECK(range_of(rows, both(symbols, from)).count == range_of(rows, symbols).count);
    // Nothing on the first key: `t` alone says nothing about position.
    check_same(rows, from);
    CHECK(range_of(rows, from).count == kRows);

    // Two integers that round to one double are not one key.
    Column<std::int64_t> big;
    Column<std::int64_t> next;
    Column<std::int64_t> id;
    constexpr std::int64_t kBig = std::int64_t{1} << 53;
    for (std::int64_t i = 0; i < 4000; ++i) {
        big.push_back(i < 2000 ? kBig : kBig + 1);
        next.push_back(i % 2000);
        id.push_back(i);
    }
    Table two;
    two.add_column("b", std::move(big));
    two.add_column("t", std::move(next));
    two.add_column("row", std::move(id));
    two = sorted(two, {{.name = "b", .ascending = true}, {.name = "t", .ascending = true}});
    check_same(two, both(compare(ir::CompareOp::Eq, col("b"), lit(static_cast<double>(kBig))),
                         compare(ir::CompareOp::Ge, col("t"), lit(std::int64_t{1990}))));
}

TEST_CASE("sorted filter: contradictory, repeated and disjoined bounds",
          "[runtime][sorted_filter]") {
    const Table rows = sorted(make_table(), {{.name = "i_null", .ascending = true}});
    const auto bound = [](ir::CompareOp op, std::int64_t value) {
        return compare(op, col("i_null"), lit(value));
    };
    const auto none = both(bound(ir::CompareOp::Gt, 5), bound(ir::CompareOp::Lt, 5));
    check_same(rows, none);
    CHECK(range_of(rows, none).count == 0);
    check_same(rows, both(bound(ir::CompareOp::Eq, 5), bound(ir::CompareOp::Eq, 6)));
    check_same(rows, both(bound(ir::CompareOp::Ge, 1),
                          both(bound(ir::CompareOp::Ge, 4), bound(ir::CompareOp::Le, 9))));
    // An OR is not a bound, on its own or inside a conjunction.
    const auto either =
        logical(ir::LogicalOp::Or, bound(ir::CompareOp::Lt, -15), bound(ir::CompareOp::Gt, 15));
    check_same(rows, either);
    CHECK(range_of(rows, either).count == kRows);
    check_same(rows, both(either, bound(ir::CompareOp::Gt, 0)));
    // Neither is a list of values, but a bound beside it still narrows.
    const auto listed = compare(
        ir::CompareOp::In, col("i_null"),
        ir::Expr{.node = ir::Literal{.value = std::make_shared<const ir::ValueList>(ir::ValueList{
                                         .values = std::vector<std::int64_t>{-7, 4, 9, 400}})}});
    check_same(rows, listed);
    CHECK(range_of(rows, listed).count == kRows);
    const auto listed_above = both(listed, bound(ir::CompareOp::Gt, 0));
    check_same(rows, listed_above);
    CHECK(range_of(rows, listed_above).count == range_of(rows, bound(ir::CompareOp::Gt, 0)).count);
}

TEST_CASE("sorted filter: rows that could fail the query are still evaluated",
          "[runtime][sorted_filter]") {
    const Table rows = sorted(make_table(), {{.name = "i", .ascending = true}});
    const auto key = compare(ir::CompareOp::Eq, col("i"), lit(std::int64_t{3}));
    // A call may fail on a row's value, or read the rows around it.
    for (const char* callee : {"abs", "lag"}) {
        std::vector<ir::ExprPtr> args;
        args.push_back(ir::make_expr_ptr(col("t")));
        if (std::string{callee} == "lag") {
            args.push_back(ir::make_expr_ptr(lit(std::int64_t{1})));
        }
        const ir::Expr call{
            .node = ir::CallExpr{.callee = callee, .args = std::move(args), .named_args = {}}};
        CHECK(range_of(rows, both(key, compare(ir::CompareOp::Gt, call, lit(std::int64_t{5}))))
                  .count == kRows);
    }
    // So may a poisoned value.
    Table poisoned = rows;
    for (auto& entry : poisoned.columns) {
        if (entry.name == "t") {
            entry.validity = runtime::Nullness{runtime::ValidityBitmap(kRows, true),
                                               runtime::poison::all_rows(kRows, 1)};
        }
    }
    const auto reads_t = both(key, compare(ir::CompareOp::Gt, col("t"), lit(std::int64_t{5})));
    CHECK(range_of(rows, reads_t).count < kRows);
    CHECK(range_of(poisoned, reads_t).count == kRows);
    // A type error is reported even when no row is left to evaluate.
    const auto nowhere = compare(ir::CompareOp::Eq, col("i"), lit(std::int64_t{1000}));
    const auto wrong = compare(ir::CompareOp::Gt, col("s"), lit(std::int64_t{5}));
    CHECK(range_of(rows, both(nowhere, wrong)).count == 0);
    const auto searched = runtime::filter_table(rows, both(nowhere, wrong), nullptr, nullptr);
    const auto scanned =
        runtime::filter_table(without_claim(rows), both(nowhere, wrong), nullptr, nullptr);
    REQUIRE_FALSE(scanned.has_value());
    REQUIRE_FALSE(searched.has_value());
    CHECK(searched.error() == scanned.error());
}

TEST_CASE("sorted filter: a row limit counts from the first match", "[runtime][sorted_filter]") {
    const Table rows = sorted(make_table(), {{.name = "i", .ascending = true}});
    const auto predicate = compare(ir::CompareOp::Ge, col("i"), lit(std::int64_t{3}));
    const auto searched = runtime::filter_table_limit(rows, predicate, 100, nullptr, nullptr);
    const auto scanned =
        runtime::filter_table_limit(without_claim(rows), predicate, 100, nullptr, nullptr);
    REQUIRE(searched.has_value());
    REQUIRE(scanned.has_value());
    CHECK(searched->rows() == 100);
    CHECK(int_column(*searched, "row") == int_column(*scanned, "row"));
}
