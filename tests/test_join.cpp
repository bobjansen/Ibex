// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/cardinality.hpp>
#include <ibex/ir/join_pushdown.hpp>
#include <ibex/ir/join_reorder.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/runtime/env.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_compare.hpp>
#include <ibex/runtime/table_format.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"
#include "physical_plan.hpp"

using namespace ibex;

namespace {

auto col_i64(const runtime::Table& t, const std::string& name) -> std::vector<std::int64_t> {
    const auto* col = t.find(name);
    REQUIRE(col != nullptr);
    const auto* values = std::get_if<Column<std::int64_t>>(col);
    REQUIRE(values != nullptr);
    return {values->begin(), values->end()};
}

auto col_str(const runtime::Table& t, const std::string& name) -> std::vector<std::string> {
    const auto* col = t.find(name);
    REQUIRE(col != nullptr);
    const auto* values = std::get_if<Column<std::string>>(col);
    REQUIRE(values != nullptr);
    std::vector<std::string> out;
    out.reserve(values->size());
    for (const auto& v : *values) {
        out.emplace_back(v);
    }
    return out;
}

auto col_ts_nanos(const runtime::Table& t, const std::string& name) -> std::vector<std::int64_t> {
    const auto* col = t.find(name);
    REQUIRE(col != nullptr);
    const auto* values = std::get_if<Column<Timestamp>>(col);
    REQUIRE(values != nullptr);
    std::vector<std::int64_t> out;
    out.reserve(values->size());
    for (const auto& v : *values) {
        out.push_back(v.nanos);
    }
    return out;
}

auto interpret_expr(std::string_view src, const runtime::TableRegistry& tables) -> runtime::Table {
    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    auto result = runtime::interpret(*lowered.value(), tables, nullptr, nullptr);
    REQUIRE(result.has_value());
    return std::move(*result);
}

auto interpret_error(std::string_view src, const runtime::TableRegistry& tables) -> std::string {
    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    auto result = runtime::interpret(*lowered.value(), tables, nullptr, nullptr);
    REQUIRE_FALSE(result.has_value());
    return result.error();
}

/// A program that must fail to parse or lower; returns the message.
auto interpret_error_at_parse(std::string_view src) -> std::string {
    auto parsed = parser::parse(src);
    if (!parsed.has_value()) {
        return parsed.error().format();
    }
    auto lowered = parser::lower(*parsed);
    REQUIRE_FALSE(lowered.has_value());
    return lowered.error().message;
}

}  // namespace

TEST_CASE("join: nullable predicates preserve unmatched rows for every kind",
          "[join][non-equijoin][regression]") {
    for (const std::string kind : {"", "left ", "right ", "outer ", "semi ", "anti "}) {
        for (const bool null_left : {false, true}) {
            for (const bool null_right : {false, true}) {
                CAPTURE(kind, null_left, null_right);
                runtime::Table lhs;
                lhs.add_column("lid", Column<std::int64_t>{1});
                lhs.add_column("x", Column<std::int64_t>{0},
                               runtime::ValidityBitmap(1, !null_left));
                runtime::Table rhs;
                rhs.add_column("rid", Column<std::int64_t>{2});
                rhs.add_column("y", Column<std::int64_t>{1},
                               runtime::ValidityBitmap(1, !null_right));
                runtime::TableRegistry tables;
                tables.emplace("lhs", std::move(lhs));
                tables.emplace("rhs", std::move(rhs));
                const auto out = interpret_expr("lhs " + kind + "join rhs on x < y;", tables);
                const bool matched = !null_left && !null_right;
                const bool membership = kind == "semi " || kind == "anti ";
                const std::size_t expected =
                    matched
                        ? (kind == "anti " ? 0 : 1)
                        : (kind == "outer "
                               ? 2
                               : (kind == "left " || kind == "right " || kind == "anti " ? 1 : 0));
                REQUIRE(out.rows() == expected);
                REQUIRE(out.columns.size() == (membership ? 2 : 4));
                if (!matched && expected != 0 && !membership) {
                    for (std::size_t row = 0; row < out.rows(); ++row) {
                        CHECK(runtime::is_null(*out.find_entry("lid"), row) !=
                              runtime::is_null(*out.find_entry("rid"), row));
                    }
                }
            }
        }
    }
}

TEST_CASE("join: pushdown preserves match selection before membership and filters",
          "[join][ir][join_pushdown][regression]") {
    runtime::Table a;
    a.add_column("k", Column<std::int64_t>{1});
    runtime::Table b;
    b.add_column("k", Column<std::int64_t>{1, 1});
    b.add_column("v", Column<std::int64_t>{10, 20});
    runtime::Table z;
    z.add_column("v", Column<std::int64_t>{10});
    runtime::TableRegistry tables;
    tables.emplace("a", std::move(a));
    tables.emplace("b", std::move(b));
    tables.emplace("z", std::move(z));
    ir::SourceSchemas schemas;
    schemas.emplace("a", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64}}));
    schemas.emplace("b", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64},
                                                {.name = "v", .type = ir::ColumnType::Int64}}));
    schemas.emplace("z", ir::SchemaInfo::known({{.name = "v", .type = ir::ColumnType::Int64}}));
    for (const std::string take : {"first", "last"}) {
        for (const std::string tail :
             {" anti join z on v", " semi join z on v", "[filter v == 10]", "[filter v == 20]"}) {
            const std::string src =
                "(a join b[order { v asc }] on k take " + take + ")" + tail + ";";
            CAPTURE(src);
            const auto expected = interpret_expr(src, tables);
            auto parsed = parser::parse(src);
            REQUIRE(parsed.has_value());
            auto lowered = parser::lower(*parsed);
            REQUIRE(lowered.has_value());
            auto optimized = ir::push_filters_into_joins(std::move(*lowered), schemas);
            optimized = ir::push_semi_joins_down(std::move(optimized), schemas);
            const auto actual = runtime::interpret(*optimized, tables, nullptr, nullptr);
            REQUIRE(actual.has_value());
            CHECK(col_i64(*actual, "v") == col_i64(expected, "v"));
        }
    }
}

TEST_CASE("join: reordering preserves match selection null policy and assertions",
          "[join][join_reorder][regression]") {
    ir::SourceStats stats;
    stats.schemas = {
        {"a", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64}})},
        {"b", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64},
                                     {.name = "bid", .type = ir::ColumnType::Int64}})},
        {"c", ir::SchemaInfo::known({{.name = "bid", .type = ir::ColumnType::Int64}})}};
    stats.rows = {{"a", 6}, {"b", 7}, {"c", 1}};
    stats.distinct = {{"a", {{"k", 6}}}, {"b", {{"k", 6}, {"bid", 7}}}, {"c", {{"bid", 1}}}};
    for (const std::string clause : {"take first", "take last", "nulls equal", "expect n:1"}) {
        CAPTURE(clause);
        runtime::Table a, b, c;
        runtime::ValidityBitmap av(6, true), bv(7, true);
        if (clause == "nulls equal") {
            av.set(0, false);
            bv.set(0, false);
            bv.set(1, false);
        }
        a.add_column("k", Column<std::int64_t>{1, 2, 3, 4, 5, 6}, av);
        b.add_column("k", Column<std::int64_t>{1, 1, 2, 3, 4, 5, 6}, bv);
        b.add_column("bid", Column<std::int64_t>{11, 12, 20, 30, 40, 50, 60});
        c.add_column("bid", Column<std::int64_t>{clause == "take last" ? 11 : 12});
        const runtime::TableRegistry tables{
            {"a", std::move(a)}, {"b", std::move(b)}, {"c", std::move(c)}};
        const std::string src = "((a join b[order { bid asc }] on k " + clause +
                                ") join c on bid)[select { n = count() }];";
        auto parsed = parser::parse(src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        auto optimized = ir::reorder_inner_joins_for_aggregates(std::move(*lowered), stats);
        auto out = runtime::interpret(*optimized, tables);
        if (clause == "expect n:1") {
            REQUIRE_FALSE(out.has_value());
            CHECK(out.error().find("matches more than one") != std::string::npos);
        } else {
            REQUIRE(out.has_value());
            CHECK(col_i64(*out, "n") == std::vector<std::int64_t>{clause == "nulls equal" ? 1 : 0});
        }
    }
}

TEST_CASE("join: take keeps right rows that lose every match on right and outer joins",
          "[join][take][regression]") {
    // Both k=2 left rows pick the same right row, so the other k=2 right row
    // has no selected pair. A right or outer join preserves every right row,
    // so it must come back padded rather than vanish.
    const auto make_tables = [] {
        runtime::Table a;
        a.add_column("k", Column<std::int64_t>{1, 2, 2, 3});
        a.add_column("x", Column<std::int64_t>{1, 2, 3, 4});
        runtime::Table b;
        b.add_column("k", Column<std::int64_t>{2, 2, 3, 4});
        b.add_column("y", Column<std::int64_t>{10, 20, 30, 40});
        runtime::TableRegistry tables;
        tables.emplace("a", std::move(a));
        tables.emplace("b", std::move(b));
        return tables;
    };
    struct Case {
        std::string kind;
        std::string take;
        std::int64_t picked;
        std::int64_t dropped;
    };
    for (const auto& c : {Case{.kind = "right", .take = "first", .picked = 10, .dropped = 20},
                          Case{.kind = "right", .take = "last", .picked = 20, .dropped = 10},
                          Case{.kind = "outer", .take = "first", .picked = 10, .dropped = 20},
                          Case{.kind = "outer", .take = "last", .picked = 20, .dropped = 10}}) {
        CAPTURE(c.kind, c.take);
        auto tables = make_tables();
        const auto out = interpret_expr("(a " + c.kind + " join b[order { y asc }] on k take " +
                                            c.take + ")[order { y asc, x asc }];",
                                        tables);
        // Every right row is present exactly once as a pair or as padding.
        auto ys = col_i64(out, "y");
        std::vector<std::int64_t> present;
        for (std::size_t row = 0; row < out.rows(); ++row) {
            if (!runtime::is_null(*out.find_entry("y"), row)) {
                present.push_back(ys[row]);
            }
        }
        std::ranges::sort(present);
        // `picked` serves both k=2 left rows; `dropped` appears once, padded.
        std::vector<std::int64_t> expected{10, 20, 20, 30, 40};
        if (c.picked == 10) {
            expected = {10, 10, 20, 30, 40};
        }
        CHECK(present == expected);
        std::size_t dropped_rows = 0;
        for (std::size_t row = 0; row < out.rows(); ++row) {
            if (!runtime::is_null(*out.find_entry("y"), row) && ys[row] == c.dropped) {
                ++dropped_rows;
                CHECK(runtime::is_null(*out.find_entry("x"), row));
                CHECK(col_i64(out, "k")[row] == 2);  // the folded key comes from the right row
            }
        }
        CHECK(dropped_rows == 1);
        CHECK(out.rows() == (c.kind == "outer" ? 6U : 5U));
    }
}

TEST_CASE("join: pushdown cannot hide cardinality violations",
          "[join][join_pushdown][regression]") {
    runtime::Table a, b, z;
    a.add_column("k", Column<std::int64_t>{1});
    b.add_column("k", Column<std::int64_t>{1, 1});
    b.add_column("v", Column<std::int64_t>{10, 20});
    z.add_column("v", Column<std::int64_t>{10});
    const runtime::TableRegistry tables{
        {"a", std::move(a)}, {"b", std::move(b)}, {"z", std::move(z)}};
    const ir::SourceSchemas schemas{
        {"a", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64}})},
        {"b", ir::SchemaInfo::known({{.name = "k", .type = ir::ColumnType::Int64},
                                     {.name = "v", .type = ir::ColumnType::Int64}})},
        {"z", ir::SchemaInfo::known({{.name = "v", .type = ir::ColumnType::Int64}})}};
    for (const std::string tail :
         {"[filter v == 10]", "[filter k == 2]", " semi join z on v", " anti join z on v"}) {
        CAPTURE(tail);
        auto parsed = parser::parse("(a join b on k expect n:1)" + tail + ";");
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        auto optimized = ir::push_filters_into_joins(std::move(*lowered), schemas);
        optimized = ir::push_semi_joins_down(std::move(optimized), schemas);
        auto out = runtime::interpret(*optimized, tables);
        REQUIRE_FALSE(out.has_value());
        CHECK(out.error().find("matches more than one") != std::string::npos);
    }
}

TEST_CASE("join: inner join on single key", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("lval", Column<std::int64_t>{10, 20, 30});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 3, 4});
    rhs.add_column("rval", Column<std::int64_t>{200, 300, 400});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs join rhs on id;", tables);

    CHECK(out.rows() == 2);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 3});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{20, 30});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{200, 300});
}

TEST_CASE("join: mapped key pair retains both key columns", "[join]") {
    runtime::Table lhs;
    lhs.add_column("left_id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("lval", Column<std::int64_t>{10, 20, 30});

    runtime::Table rhs;
    rhs.add_column("right_id", Column<std::int64_t>{2, 3, 4});
    rhs.add_column("rval", Column<std::int64_t>{200, 300, 400});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs join rhs on {left_id = right_id};", tables);

    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "left_id") == std::vector<std::int64_t>{2, 3});
    CHECK(col_i64(out, "right_id") == std::vector<std::int64_t>{2, 3});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{20, 30});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{200, 300});
}

TEST_CASE("join: inner join on Int64 key preserves duplicate matches", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2});
    lhs.add_column("lval", Column<std::int64_t>{10, 20});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 2, 3});
    rhs.add_column("rval", Column<std::int64_t>{200, 201, 300});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs join rhs on id;", tables);

    CHECK(out.rows() == 2);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 2});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{20, 20});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{200, 201});
}

TEST_CASE("join: inner join preserves left row order when left side is smaller", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{2, 1});
    lhs.add_column("lval", Column<std::int64_t>{20, 10});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 1, 2, 3});
    rhs.add_column("rval", Column<std::int64_t>{100, 200, 101, 201, 300});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs join rhs on id;", tables);

    CHECK(out.rows() == 4);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 2, 1, 1});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{20, 20, 10, 10});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{200, 201, 100, 101});
}

TEST_CASE("join: left join preserves left rows", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("lval", Column<std::int64_t>{10, 20, 30});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 3, 4});
    rhs.add_column("rval", Column<std::int64_t>{200, 300, 400});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs left join rhs on id;", tables);

    CHECK(out.rows() == 3);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 3});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{10, 20, 30});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{0, 200, 300});
}

// Row order is outside the join contract on purpose (SPEC.md §5.6): the engine
// picks a build side by size, and that choice is observable. This
// small-left/large-right path emits matched rows in the probe (right) side's
// scan order (cheaper: no reassembly pass, and it preserves locality for any
// downstream join that probes this output), with unmatched left rows appended.
//
// So this test and its siblings below pin *this path's* behaviour, not a
// promise to callers. A strategy change may legitimately rewrite them —
// what it may not do is make the order depend on something a caller cannot
// see while some other test still asserts the old one. Callers that need an
// order write `order`.
TEST_CASE("join: left join emits matches in right-scan order when left side is smaller", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{2, 1, 4});
    lhs.add_column("lval", Column<std::int64_t>{20, 10, 40});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 1, 3, 5});
    rhs.add_column("rval", Column<std::int64_t>{100, 200, 101, 300, 500});

    // The materialized join directly: a query would now stream this left join
    // (a five-row right side is always the one indexed) and emit left order.
    auto joined = runtime::join_tables(lhs, rhs, ir::JoinKind::Left, {"id"});
    REQUIRE(joined.has_value());
    const auto& out = *joined;

    CHECK(out.rows() == 4);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 1, 4});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{10, 20, 10, 40});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{100, 200, 101, 0});

    const auto& rval_entry = out.columns[out.index.at("rval")];
    CHECK_FALSE(runtime::is_null(rval_entry, 0));
    CHECK_FALSE(runtime::is_null(rval_entry, 1));
    CHECK_FALSE(runtime::is_null(rval_entry, 2));
    CHECK(runtime::is_null(rval_entry, 3));
}

TEST_CASE("join: multi-key join and duplicate column names", "[join]") {
    runtime::Table lhs;
    lhs.add_column("k1", Column<std::int64_t>{1, 1});
    lhs.add_column("k2", Column<std::string>{"A", "B"});
    lhs.add_column("val", Column<std::int64_t>{10, 20});

    runtime::Table rhs;
    rhs.add_column("k1", Column<std::int64_t>{1, 1});
    rhs.add_column("k2", Column<std::string>{"A", "B"});
    rhs.add_column("val", Column<std::int64_t>{100, 200});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // Both same-name keys fold, so neither needs the clause; only the non-key
    // `val` collides and is renamed on both sides.
    auto out = interpret_expr(R"(lhs join rhs on {k1, k2} suffix { "_l", "_r" };)", tables);

    CHECK(out.rows() == 2);
    CHECK(out.find("k1") != nullptr);
    CHECK(out.find("k2") != nullptr);
    CHECK(out.find("val_l") != nullptr);
    CHECK(out.find("val_r") != nullptr);
    CHECK(out.find("val") == nullptr);
    CHECK(out.find("k1_l") == nullptr);
    CHECK(out.find("k1_r") == nullptr);
    CHECK(out.find("k2_l") == nullptr);
    CHECK(out.find("k2_r") == nullptr);
    CHECK(col_i64(out, "val_l") == std::vector<std::int64_t>{10, 20});
    CHECK(col_i64(out, "val_r") == std::vector<std::int64_t>{100, 200});
    CHECK(col_str(out, "k2") == std::vector<std::string>{"A", "B"});
}

TEST_CASE("join: a non-key collision without a suffix clause is rejected", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2});
    lhs.add_column("val", Column<std::int64_t>{10, 20});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2});
    rhs.add_column("val", Column<std::int64_t>{100, 200});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    const auto err = interpret_error("lhs join rhs on id;", tables);
    CHECK(err.find("\"val\"") != std::string::npos);
    CHECK(err.find("both inputs") != std::string::npos);
    CHECK(err.find("suffix") != std::string::npos);
}

TEST_CASE("join: asof join matches latest right row at-or-before left time", "[join]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{10}, Timestamp{20}, Timestamp{30}});
    lhs.add_column("symbol", Column<std::string>{"A", "A", "A"});
    lhs.add_column("lval", Column<std::int64_t>{1, 2, 3});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    rhs.add_column("ts", Column<Timestamp>{Timestamp{5}, Timestamp{20}, Timestamp{25}});
    rhs.add_column("symbol", Column<std::string>{"A", "A", "A"});
    rhs.add_column("rval", Column<std::int64_t>{50, 200, 250});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs asof join rhs on {ts, symbol};", tables);

    CHECK(out.rows() == 3);
    REQUIRE(out.time_index().has_value());
    CHECK(*out.time_index() == "ts");
    CHECK(col_ts_nanos(out, "ts") == std::vector<std::int64_t>{10, 20, 30});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{50, 200, 250});
}

TEST_CASE("join: directional time matches handle duplicate quotes and ties", "[join][asof]") {
    runtime::Table trades;
    trades.add_column("t", Column<std::int64_t>{1, 2, 3, 5, 6, 8});
    trades.set_properties(runtime::TableProperties::time_frame("t"));
    runtime::Table quotes;
    quotes.add_column("t", Column<std::int64_t>{2, 2, 4, 4, 7});
    quotes.add_column("quote", Column<std::int64_t>{10, 11, 12, 13, 14});
    quotes.set_properties(runtime::TableProperties::time_frame("t"));
    runtime::TableRegistry tables;
    tables.emplace("trades", std::move(trades));
    tables.emplace("quotes", std::move(quotes));
    const auto matches = [&](const char* query) {
        return col_i64(interpret_expr(query, tables), "quote");
    };
    CHECK(matches("trades forward asof join quotes on t;") ==
          std::vector<std::int64_t>{10, 10, 12, 14, 14, 0});
    CHECK(matches("trades nearest join quotes on t;") ==
          std::vector<std::int64_t>{11, 11, 13, 13, 14, 14});
    CHECK(matches("trades nearest join quotes on t strict;") ==
          std::vector<std::int64_t>{11, 13, 13, 13, 14, 14});
    CHECK(matches("trades asof join quotes on t ties all;") ==
          std::vector<std::int64_t>{0, 10, 11, 10, 11, 12, 13, 12, 13, 14});
    CHECK(matches("trades forward asof join quotes on t ties all;") ==
          std::vector<std::int64_t>{10, 11, 10, 11, 12, 13, 14, 14, 0});
    CHECK(matches("trades nearest join quotes on t ties all;") ==
          std::vector<std::int64_t>{10, 11, 10, 11, 12, 13, 12, 13, 14, 14});
    CHECK(matches("trades nearest join quotes on t strict ties all;") ==
          std::vector<std::int64_t>{10, 11, 12, 13, 12, 13, 12, 13, 14, 14});
    CHECK(interpret_error("trades asof join quotes on t ties all expect n:1;", tables)
              .find("matches more than one row on the right") != std::string::npos);
}

TEST_CASE("join: asof join time-only key (no equality keys)", "[join][asof]") {
    // Exercises the no-equality-key fast path: only the time index is joined on.
    runtime::Table lhs;
    lhs.add_column("ts",
                   Column<Timestamp>{Timestamp{10}, Timestamp{20}, Timestamp{30}, Timestamp{40}});
    lhs.add_column("lval", Column<std::int64_t>{1, 2, 3, 4});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    // Right times: 5, 20, 25 — note row at 40 has no right strictly... at-or-before.
    rhs.add_column("ts", Column<Timestamp>{Timestamp{5}, Timestamp{20}, Timestamp{25}});
    rhs.add_column("rval", Column<std::int64_t>{50, 200, 250});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs asof join rhs on ts;", tables);

    CHECK(out.rows() == 4);
    REQUIRE(out.time_index().has_value());
    CHECK(*out.time_index() == "ts");
    CHECK(col_ts_nanos(out, "ts") == std::vector<std::int64_t>{10, 20, 30, 40});
    // ts=10 -> latest right <=10 is 5 (50); ts=20 -> 20 (200);
    // ts=30 -> 25 (250); ts=40 -> 25 (250).
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{50, 200, 250, 250});
}

TEST_CASE("join: asof join time-only key with an Int time index", "[join][asof]") {
    // An Int (non-Timestamp) time index exercises the buffer-materialisation
    // fallback in as_int64_view — Timestamp reads the column storage directly,
    // but Int/Date must convert into a temporary int64 array first.
    runtime::Table lhs;
    lhs.add_column("ts", Column<std::int64_t>{10, 20, 30, 40});
    lhs.add_column("lval", Column<std::int64_t>{1, 2, 3, 4});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    rhs.add_column("ts", Column<std::int64_t>{5, 20, 25});
    rhs.add_column("rval", Column<std::int64_t>{50, 200, 250});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs asof join rhs on ts;", tables);

    CHECK(out.rows() == 4);
    REQUIRE(out.time_index().has_value());
    CHECK(*out.time_index() == "ts");
    CHECK(col_i64(out, "ts") == std::vector<std::int64_t>{10, 20, 30, 40});
    // Same at-or-before semantics as the Timestamp case.
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{50, 200, 250, 250});
}

TEST_CASE("join: asof join time-only key, left before all right rows fills default",
          "[join][asof]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{1}, Timestamp{100}});
    lhs.add_column("lval", Column<std::int64_t>{7, 8});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    rhs.add_column("ts", Column<Timestamp>{Timestamp{50}});
    rhs.add_column("rval", Column<std::int64_t>{99});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs asof join rhs on ts;", tables);

    CHECK(out.rows() == 2);
    // ts=1 has no right at-or-before -> default 0; ts=100 -> 50 (99).
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{0, 99});
}

TEST_CASE("join: asof join two equality keys (generic grouped path)", "[join][asof]") {
    // Two equality keys (symbol + venue) exercise the generic multi-key path,
    // not the single-key fast path. venue must discriminate the match.
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{10}, Timestamp{20}, Timestamp{30}});
    lhs.add_column("symbol", Column<std::string>{"A", "A", "A"});
    lhs.add_column("venue", Column<std::string>{"X", "Y", "X"});
    lhs.add_column("lval", Column<std::int64_t>{1, 2, 3});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    rhs.add_column("ts", Column<Timestamp>{Timestamp{5}, Timestamp{8}, Timestamp{20}});
    rhs.add_column("symbol", Column<std::string>{"A", "A", "A"});
    rhs.add_column("venue", Column<std::string>{"X", "Y", "X"});
    rhs.add_column("rval", Column<std::int64_t>{50, 80, 200});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs asof join rhs on {ts, symbol, venue};", tables);

    CHECK(out.rows() == 3);
    // (10,A,X)->X@5=50; (20,A,Y)->Y@8=80; (30,A,X)->X@20=200 (not Y).
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{50, 80, 200});
}

TEST_CASE("join: asof join preserves left rows and fills right defaults", "[join]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{1}, Timestamp{2}});
    lhs.add_column("symbol", Column<std::string>{"A", "B"});
    lhs.add_column("lval", Column<std::int64_t>{10, 20});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    rhs.add_column("ts", Column<Timestamp>{Timestamp{2}});
    rhs.add_column("symbol", Column<std::string>{"A"});
    rhs.add_column("rval", Column<std::int64_t>{99});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs asof join rhs on {ts, symbol};", tables);

    CHECK(out.rows() == 2);
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{10, 20});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{0, 0});
}

TEST_CASE("join: asof join requires time index key in on-list", "[join]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{1}});
    lhs.add_column("symbol", Column<std::string>{"A"});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    rhs.add_column("ts", Column<Timestamp>{Timestamp{1}});
    rhs.add_column("symbol", Column<std::string>{"A"});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto error = interpret_error("lhs asof join rhs on symbol;", tables);
    CHECK(error.find("include the time index") != std::string::npos);
    // Diagnostic content: name what was provided and suggest the fix.
    CHECK(error.find("got:  on symbol") != std::string::npos);
    CHECK(error.find("on {ts, symbol}") != std::string::npos);
}

TEST_CASE("join: asof error names which side is a DataFrame and suggests as_timeframe",
          "[join][asof][diagnostic]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{1}, Timestamp{2}});
    lhs.add_column("symbol", Column<std::string>{"A", "A"});
    // No time_index — lhs is a DataFrame.

    runtime::Table rhs;
    rhs.add_column("ts", Column<Timestamp>{Timestamp{1}});
    rhs.add_column("symbol", Column<std::string>{"A"});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto error = interpret_error("lhs asof join rhs on {ts, symbol};", tables);
    CHECK(error.find("requires both sides to be TimeFrame") != std::string::npos);
    CHECK(error.find("left side is a DataFrame") != std::string::npos);
    CHECK(error.find("right is TimeFrame on 'ts'") != std::string::npos);
    // Suggests a concrete fix using the discoverable Timestamp column.
    CHECK(error.find("as_timeframe(left, \"ts\")") != std::string::npos);
}

TEST_CASE("join: asof error reports both sides when neither is a TimeFrame",
          "[join][asof][diagnostic]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{1}});
    lhs.add_column("symbol", Column<std::string>{"A"});

    runtime::Table rhs;
    rhs.add_column("ts", Column<Timestamp>{Timestamp{1}});
    rhs.add_column("symbol", Column<std::string>{"A"});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto error = interpret_error("lhs asof join rhs on {ts, symbol};", tables);
    CHECK(error.find("neither side has been promoted") != std::string::npos);
    CHECK(error.find("as_timeframe(left, \"ts\")") != std::string::npos);
    CHECK(error.find("as_timeframe(right, \"ts\")") != std::string::npos);
}

TEST_CASE("join: asof error requests a mapped time-index pair", "[join][asof][diagnostic]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{1}});
    lhs.add_column("symbol", Column<std::string>{"A"});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    rhs.add_column("event_time", Column<Timestamp>{Timestamp{1}});
    rhs.add_column("symbol", Column<std::string>{"A"});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("event_time"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto error = interpret_error("lhs asof join rhs on symbol;", tables);
    CHECK(error.find("time index 'ts' (left)") != std::string::npos);
    CHECK(error.find("'event_time' (right)") != std::string::npos);
    CHECK(error.find("ts = event_time") != std::string::npos);
}

TEST_CASE("join: asof supports differently named time indexes", "[join][asof]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{1}, Timestamp{3}});
    lhs.add_column("lval", Column<std::int64_t>{10, 30});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    rhs.add_column("event_time", Column<Timestamp>{Timestamp{1}, Timestamp{2}});
    rhs.add_column("rval", Column<std::int64_t>{100, 200});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("event_time"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs asof join rhs on {ts = event_time};", tables);
    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{10, 30});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{100, 200});
    REQUIRE(out.find("event_time") != nullptr);
}

TEST_CASE("join: asof error names which side is unsorted", "[join][asof][diagnostic]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<Timestamp>{Timestamp{3}, Timestamp{1}, Timestamp{2}});
    lhs.add_column("symbol", Column<std::string>{"A", "A", "A"});
    lhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::Table rhs;
    rhs.add_column("ts", Column<Timestamp>{Timestamp{1}, Timestamp{2}, Timestamp{3}});
    rhs.add_column("symbol", Column<std::string>{"A", "A", "A"});
    rhs.set_properties(ibex::runtime::TableProperties::time_frame("ts"));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto error = interpret_error("lhs asof join rhs on {ts, symbol};", tables);
    CHECK(error.find("left is not sorted ascending") != std::string::npos);
    CHECK(error.find("look-ahead bias") != std::string::npos);
    CHECK(error.find("[order ts]") != std::string::npos);
}

TEST_CASE("join: semi join keeps matching left rows only", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3, 4});
    lhs.add_column("lval", Column<std::int64_t>{10, 20, 30, 40});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 2, 4});
    rhs.add_column("rval", Column<std::int64_t>{200, 201, 400});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs semi join rhs on id;", tables);

    CHECK(out.rows() == 2);
    CHECK(out.find("rval") == nullptr);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 4});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{20, 40});
}

TEST_CASE("join: semi and anti joins whose two keys share one column", "[join]") {
    // `exists(lines[filter l_k == outer(a) && l_k == outer(b)])` lowers to
    // exactly this: two key pairs over one right column. The streaming join
    // used to move that column out for the second key and then read the first
    // key through the moved-from entry.
    // Literal tables, so both key pairs are provably Int64 -- the condition
    // for the streaming operator, which a registry table cannot prove.
    const runtime::TableRegistry tables;
    const std::string lhs = "Table { a = [1, 2, 3, 4], b = [1, 7, 3, 4] }";
    const std::string rhs = "Table { k = [1, 2, 4, 4] }";

    // Row 2 (a=2, b=7) fails b == k; row 3 has no k == 3.
    auto semi = interpret_expr(lhs + " semi join " + rhs + " on { a = k, b = k };", tables);
    CHECK(col_i64(semi, "a") == std::vector<std::int64_t>{1, 4});
    auto anti = interpret_expr(lhs + " anti join " + rhs + " on { a = k, b = k };", tables);
    CHECK(col_i64(anti, "a") == std::vector<std::int64_t>{2, 3});

    // The mirror shape: one LEFT column in both keys. Only rhs rows with
    // k1 == k2 can match: (1, 1) and (4, 4).
    const std::string pairs = "Table { k1 = [1, 2, 4], k2 = [1, 3, 4] }";
    auto mirror = interpret_expr(lhs + " semi join " + pairs + " on { a = k1, a = k2 };", tables);
    CHECK(col_i64(mirror, "a") == std::vector<std::int64_t>{1, 4});
}

TEST_CASE("join: semi join preserves left row order when left side is smaller", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{2, 1, 2, 3});
    lhs.add_column("lval", Column<std::int64_t>{20, 10, 21, 30});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 1, 2, 4});
    rhs.add_column("rval", Column<std::int64_t>{100, 200, 101, 201, 400});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs semi join rhs on id;", tables);

    CHECK(out.rows() == 3);
    CHECK(out.find("rval") == nullptr);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 1, 2});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{20, 10, 21});
}

// The streaming semi/anti operator evaluates its predicate across the worker
// pool once a chunk is large enough, and stitches the per-range index lists back
// together. Every smaller case above stays under that gate, so this is the only
// one that reaches the threaded path -- and what it is really checking is that
// the stitched result is still the left's own row ORDER, not just its row count.
TEST_CASE("join: semi and anti keep left order across a threaded predicate", "[join]") {
    constexpr std::int64_t kRows = 300000;  // over the operator's fan-out gate
    Column<std::int64_t> ids;
    Column<std::int64_t> lvals;
    ids.reserve(kRows);
    lvals.reserve(kRows);
    for (std::int64_t i = 0; i < kRows; ++i) {
        // Descending, so a result in ascending key order would be visibly wrong
        // rather than accidentally right.
        ids.push_back(kRows - 1 - i);
        lvals.push_back((kRows - 1 - i) * 10);
    }
    Column<std::int64_t> rids;
    for (std::int64_t i = 0; i < kRows; i += 3) {
        rids.push_back(i);
    }

    runtime::Table lhs;
    lhs.add_column("id", std::move(ids));
    lhs.add_column("lval", std::move(lvals));
    runtime::Table rhs;
    rhs.add_column("id", std::move(rids));

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    std::vector<std::int64_t> want_semi;
    std::vector<std::int64_t> want_anti;
    for (std::int64_t i = 0; i < kRows; ++i) {
        const std::int64_t id = kRows - 1 - i;
        (id % 3 == 0 ? want_semi : want_anti).push_back(id);
    }

    auto semi = interpret_expr("lhs semi join rhs on id;", tables);
    CHECK(col_i64(semi, "id") == want_semi);
    CHECK(semi.rows() == want_semi.size());

    auto anti = interpret_expr("lhs anti join rhs on id;", tables);
    CHECK(col_i64(anti, "id") == want_anti);
    CHECK(anti.rows() == want_anti.size());

    // The payload column must be carried through the same stitching as the key.
    const auto lval = col_i64(semi, "lval");
    REQUIRE(lval.size() == want_semi.size());
    for (std::size_t i = 0; i < lval.size(); ++i) {
        REQUIRE(lval[i] == want_semi[i] * 10);
    }
}

TEST_CASE("join: dense integer intersection preserves semi and anti membership", "[join]") {
    constexpr std::int64_t kLeftRows = 20'000;
    constexpr std::int64_t kRightRows = 80'000;  // over the swapped-build gate
    Column<std::int64_t> left_ids;
    left_ids.reserve(kLeftRows);
    for (std::int64_t row = 0; row < kLeftRows; ++row) {
        left_ids.push_back(row - (kLeftRows / 2));
    }
    Column<std::int64_t> right_ids;
    right_ids.reserve(kRightRows);
    for (std::int64_t row = 0; row < kRightRows; ++row) {
        // Every even key in the left's moderately dense range, repeated.
        right_ids.push_back(-(kLeftRows / 2) + 2 * (row % (kLeftRows / 2)));
    }
    runtime::Table lhs;
    lhs.add_column("id", std::move(left_ids));
    runtime::Table rhs;
    rhs.add_column("id", std::move(right_ids));
    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto semi = interpret_expr("lhs semi join rhs on id;", tables);
    auto anti = interpret_expr("lhs anti join rhs on id;", tables);
    REQUIRE(semi.rows() == static_cast<std::size_t>(kLeftRows / 2));
    REQUIRE(anti.rows() == static_cast<std::size_t>(kLeftRows / 2));
    const auto semi_ids = col_i64(semi, "id");
    const auto anti_ids = col_i64(anti, "id");
    for (std::size_t row = 0; row < semi_ids.size(); ++row) {
        CHECK(semi_ids[row] % 2 == 0);
        CHECK(anti_ids[row] % 2 != 0);
    }
}

TEST_CASE("join: dense right bitmap preserves membership when the buffered left is the bigger side",
          "[join]") {
    // Swapped build (right over 65,536), and the buffered left is NOT smaller
    // than the right -- so the dense left map (`build_swapped_left_map`) is skipped and the right
    // key column itself is turned into a bit-packed membership bitmap
    // (`try_build_dense_right`). Three spans: step 3 stays under the old 2M
    // byte-table cap; step 12 (~2.4M span) is only reachable now that the map
    // is one bit per slot; step 40 is 40 slots per key, past the old 16-per-key
    // gate, and has enough right rows (over `kMinParallelPredicateRows`) for
    // the bounds and fill passes to split across the pool.
    struct Shape {
        std::int64_t span_step;
        std::int64_t right_rows;
    };
    for (const Shape shape : {Shape{3, 200'000}, Shape{12, 200'000}, Shape{40, 300'000}}) {
        const std::int64_t span_step = shape.span_step;
        CAPTURE(span_step);
        const std::int64_t right_rows = shape.right_rows;
        const std::int64_t left_rows = right_rows * 13 / 10;

        Column<std::int64_t> right_ids;
        right_ids.reserve(static_cast<std::size_t>(right_rows));
        for (std::int64_t row = 0; row < right_rows; ++row) {
            right_ids.push_back(row * span_step);  // distinct, evenly spaced
        }
        Column<std::int64_t> left_ids;
        left_ids.reserve(static_cast<std::size_t>(left_rows));
        for (std::int64_t row = 0; row < left_rows; ++row) {
            // Half land on a real right key, half fall between two of them.
            left_ids.push_back((row % 2 == 0) ? (row % right_rows) * span_step
                                              : (row % right_rows) * span_step + 1);
        }

        runtime::Table lhs;
        lhs.add_column("id", std::move(left_ids));
        runtime::Table rhs;
        rhs.add_column("id", std::move(right_ids));
        runtime::TableRegistry tables;
        tables.emplace("lhs", std::move(lhs));
        tables.emplace("rhs", std::move(rhs));

        auto semi = interpret_expr("lhs semi join rhs on id;", tables);
        auto anti = interpret_expr("lhs anti join rhs on id;", tables);
        CHECK(semi.rows() == static_cast<std::size_t>(left_rows / 2));
        CHECK(anti.rows() == static_cast<std::size_t>(left_rows / 2));
        for (const std::int64_t id : col_i64(semi, "id")) {
            CHECK(id % span_step == 0);
        }
        for (const std::int64_t id : col_i64(anti, "id")) {
            CHECK(id % span_step == 1);
        }
    }
}

TEST_CASE("join: dense right bitmap never matches a null probe key (adopted bitmap, bit offset)",
          "[join]") {
    // The dense probe resolves the left key column and its validity bitmap once.
    // A null cell holds its type's zero, and 0 is a real right key here, so a
    // dropped or doubled bit offset would match null rows (semi) or drop them
    // (anti) -- silently.
    constexpr std::int64_t kRightRows = 200'000;
    constexpr std::int64_t kLeftRows = 260'000;
    constexpr std::size_t kOffset = 5;
    const auto is_null = [](std::int64_t row) { return row % 7 == 0; };

    Column<std::int64_t> right_ids;
    right_ids.reserve(kRightRows);
    for (std::int64_t row = 0; row < kRightRows; ++row) {
        right_ids.push_back(row * 3);
    }
    Column<std::int64_t> left_ids;
    left_ids.reserve(kLeftRows);
    auto bytes = std::make_shared<std::vector<std::uint8_t>>((kOffset + kLeftRows + 7) / 8, 0);
    for (std::int64_t row = 0; row < kLeftRows; ++row) {
        // Even rows land on a real right key, odd rows between two. A null
        // cell stores zero, which IS a right key.
        left_ids.push_back(
            is_null(row) ? 0
                         : (row % 2 == 0 ? (row % kRightRows) * 3 : (row % kRightRows) * 3 + 1));
        if (!is_null(row)) {
            const auto bit = kOffset + static_cast<std::size_t>(row);
            (*bytes)[bit / 8] |= static_cast<std::uint8_t>(1U << (bit % 8));
        }
    }
    runtime::Table lhs;
    lhs.add_column("id", std::move(left_ids));
    lhs.columns[0].validity = ibex::runtime::Nullness::fresh(runtime::ValidityBitmap::from_external(
        bytes, bytes->data(), kOffset, static_cast<std::size_t>(kLeftRows)));
    runtime::Table rhs;
    rhs.add_column("id", std::move(right_ids));
    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    std::size_t want_semi = 0;
    for (std::int64_t row = 0; row < kLeftRows; ++row) {
        if (!is_null(row) && row % 2 == 0) {
            ++want_semi;
        }
    }
    auto semi = interpret_expr("lhs semi join rhs on id;", tables);
    auto anti = interpret_expr("lhs anti join rhs on id;", tables);
    CHECK(semi.rows() == want_semi);
    // Every row that is not a semi match, null rows included, survives the anti join.
    CHECK(anti.rows() == static_cast<std::size_t>(kLeftRows) - want_semi);
    for (const std::int64_t id : col_i64(semi, "id")) {
        CHECK(id % 3 == 0);
    }
}

TEST_CASE("join: anti join keeps non-matching left rows only", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3, 4});
    lhs.add_column("lval", Column<std::int64_t>{10, 20, 30, 40});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 4});
    rhs.add_column("rval", Column<std::int64_t>{200, 400});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs anti join rhs on id;", tables);

    CHECK(out.rows() == 2);
    CHECK(out.find("rval") == nullptr);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 3});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{10, 30});
}

TEST_CASE("join: anti join preserves left row order when left side is smaller", "[join]") {
    runtime::Table lhs;
    lhs.add_column("key", Column<std::string>{"B", "A", "C", "A"});
    lhs.add_column("lval", Column<std::int64_t>{20, 10, 30, 11});

    runtime::Table rhs;
    rhs.add_column("key", Column<std::string>{"A", "A", "D", "E", "F"});
    rhs.add_column("rval", Column<std::int64_t>{100, 101, 400, 500, 600});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs anti join rhs on key;", tables);

    CHECK(out.rows() == 2);
    CHECK(out.find("rval") == nullptr);
    CHECK(col_str(out, "key") == std::vector<std::string>{"B", "C"});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{20, 30});
}

TEST_CASE("join: anti join keeps all left rows when smaller left side has no string-key matches",
          "[join]") {
    runtime::Table lhs;
    lhs.add_column("key", Column<std::string>{"K000000", "K000001", "K000002", "K000003"});
    lhs.add_column("lval", Column<std::int64_t>{10, 11, 12, 13});

    runtime::Table rhs;
    rhs.add_column("key", Column<std::string>{"Z000000", "Z000001", "Z000002", "Z000003", "Z000004",
                                              "Z000005"});
    rhs.add_column("rval", Column<std::int64_t>{100, 101, 102, 103, 104, 105});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs anti join rhs on key;", tables);

    CHECK(out.rows() == 4);
    CHECK(out.find("rval") == nullptr);
    CHECK(col_str(out, "key") ==
          std::vector<std::string>{"K000000", "K000001", "K000002", "K000003"});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{10, 11, 12, 13});
}

TEST_CASE("join: multi-key semi join preserves left row order when left side is smaller",
          "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 1, 2});
    lhs.add_column("bucket", Column<std::int64_t>{10, 20, 10});
    lhs.add_column("lval", Column<std::int64_t>{100, 200, 300});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 1, 2, 3});
    rhs.add_column("bucket", Column<std::int64_t>{20, 20, 10, 30});
    rhs.add_column("rval", Column<std::int64_t>{500, 501, 600, 700});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs semi join rhs on {id, bucket};", tables);

    CHECK(out.rows() == 2);
    CHECK(out.find("rval") == nullptr);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2});
    CHECK(col_i64(out, "bucket") == std::vector<std::int64_t>{20, 10});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{200, 300});
}

// Two provably-Int64 keys stream through the semi/anti operator's pair set
// (q20's `probed_key_restriction` shape) instead of `join_table_impl`. The
// ascriptions are what make the key types provable; without them the join
// declines and the test above is the one that runs.
TEST_CASE("join: two-Int64-key semi and anti stream with null and duplicate keys", "[join]") {
    constexpr const char* kSemi =
        "(lhs as DataFrame<{ id: Int64?, bucket: Int64?, lval: Int64 }>) semi join "
        "(rhs as DataFrame<{ id: Int64?, bucket: Int64? }>) on { id, bucket };";
    constexpr const char* kAnti =
        "(lhs as DataFrame<{ id: Int64?, bucket: Int64?, lval: Int64 }>) anti join "
        "(rhs as DataFrame<{ id: Int64?, bucket: Int64? }>) on { id, bucket };";
    {
        // The fast path must fire, or both expectations below would be met by
        // the old materializing join and guard nothing.
        auto parsed = parser::parse(kSemi);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        const ir::Node* node = lowered->get();
        while (node->kind() != ir::NodeKind::Join) {
            REQUIRE(node->children().size() == 1);
            node = node->children().front().get();
        }
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
        CHECK(runtime::is_streamable_semi_anti_join(static_cast<const ir::JoinNode&>(*node)));
    }

    SECTION("small: nulls match nothing, one-key matches do not count") {
        // Row  id  bucket  lval   vs rhs pairs {(1,10) x2, (2,20), (0,0), null-id (3,30)}
        //  0    1    10    100    match (duplicated on the right)
        //  1    1    20    101    id matches, bucket does not
        //  2    2    20    102    match
        //  3    5   null   103    null bucket; its stored value 0 must not match
        //  4    0     0    104    match
        //  5    3    30    105    right's (3,30) row has a null id
        //  6    0   null   106    null bucket vs right (0,0)
        runtime::ValidityBitmap lbucket(7, true);
        lbucket.set(3, false);
        lbucket.set(6, false);
        runtime::Table lhs;
        lhs.add_column("id", Column<std::int64_t>{1, 1, 2, 5, 0, 3, 0});
        lhs.add_column("bucket", Column<std::int64_t>{10, 20, 20, 0, 0, 30, 0}, lbucket);
        lhs.add_column("lval", Column<std::int64_t>{100, 101, 102, 103, 104, 105, 106});
        runtime::ValidityBitmap rid(5, true);
        rid.set(4, false);
        runtime::Table rhs;
        rhs.add_column("id", Column<std::int64_t>{1, 1, 2, 0, 3}, rid);
        rhs.add_column("bucket", Column<std::int64_t>{10, 10, 20, 0, 30});
        runtime::TableRegistry tables;
        tables.emplace("lhs", std::move(lhs));
        tables.emplace("rhs", std::move(rhs));

        auto semi = interpret_expr(kSemi, tables);
        CHECK(col_i64(semi, "lval") == std::vector<std::int64_t>{100, 102, 104});
        auto anti = interpret_expr(kAnti, tables);
        CHECK(col_i64(anti, "lval") == std::vector<std::int64_t>{101, 103, 105, 106});
    }

    SECTION("empty right: semi keeps nothing, anti keeps everything") {
        runtime::Table lhs;
        lhs.add_column("id", Column<std::int64_t>{1, 2});
        lhs.add_column("bucket", Column<std::int64_t>{1, 2});
        lhs.add_column("lval", Column<std::int64_t>{7, 8});
        runtime::Table rhs;
        rhs.add_column("id", Column<std::int64_t>{});
        rhs.add_column("bucket", Column<std::int64_t>{});
        runtime::TableRegistry tables;
        tables.emplace("lhs", std::move(lhs));
        tables.emplace("rhs", std::move(rhs));

        CHECK(interpret_expr(kSemi, tables).rows() == 0);
        CHECK(col_i64(interpret_expr(kAnti, tables), "lval") == std::vector<std::int64_t>{7, 8});
    }

    SECTION("large: the threaded predicate keeps left order and agrees with join_tables") {
        constexpr std::int64_t kRows = 300000;  // over the operator's fan-out gate
        Column<std::int64_t> ids;
        Column<std::int64_t> buckets;
        Column<std::int64_t> lvals;
        for (std::int64_t i = 0; i < kRows; ++i) {
            const std::int64_t id = kRows - 1 - i;  // descending, so order errors show
            ids.push_back(id);
            buckets.push_back(id % 7);
            lvals.push_back(id * 10);
        }
        // Every third id, with the right bucket only when id is even: an odd
        // multiple of three matches on id alone and must be dropped.
        Column<std::int64_t> rids;
        Column<std::int64_t> rbuckets;
        for (std::int64_t id = 0; id < kRows; id += 3) {
            rids.push_back(id);
            rbuckets.push_back(id % 2 == 0 ? id % 7 : (id % 7) + 1);
        }
        runtime::Table lhs;
        lhs.add_column("id", std::move(ids));
        lhs.add_column("bucket", std::move(buckets));
        lhs.add_column("lval", std::move(lvals));
        runtime::Table rhs;
        rhs.add_column("id", std::move(rids));
        rhs.add_column("bucket", std::move(rbuckets));

        std::vector<std::int64_t> want_semi;
        std::vector<std::int64_t> want_anti;
        for (std::int64_t i = 0; i < kRows; ++i) {
            const std::int64_t id = kRows - 1 - i;
            (id % 6 == 0 ? want_semi : want_anti).push_back(id * 10);
        }
        auto ref_semi = runtime::join_tables(lhs, rhs, ir::JoinKind::Semi, {"id", "bucket"});
        auto ref_anti = runtime::join_tables(lhs, rhs, ir::JoinKind::Anti, {"id", "bucket"});
        REQUIRE(ref_semi.has_value());
        REQUIRE(ref_anti.has_value());

        runtime::TableRegistry tables;
        tables.emplace("lhs", std::move(lhs));
        tables.emplace("rhs", std::move(rhs));
        auto semi = interpret_expr(kSemi, tables);
        auto anti = interpret_expr(kAnti, tables);
        CHECK(col_i64(semi, "lval") == want_semi);
        CHECK(col_i64(anti, "lval") == want_anti);
        CHECK(col_i64(*ref_semi, "lval") == want_semi);
        CHECK(col_i64(*ref_anti, "lval") == want_anti);
    }
}

TEST_CASE("join: outer join row count and key values", "[join]") {
    // lhs: id {1, 2, 3},  lval {10, 20, 30}
    // rhs: id {2, 3, 4},  rval {200, 300, 400}
    // outer join on id -> 4 rows:
    //   id=1 (left-only), id=2 (matched), id=3 (matched), id=4 (right-only)
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("lval", Column<std::int64_t>{10, 20, 30});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 3, 4});
    rhs.add_column("rval", Column<std::int64_t>{200, 300, 400});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs outer join rhs on id;", tables);

    REQUIRE(out.rows() == 4);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 3, 4});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{10, 20, 30, 0});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{0, 200, 300, 400});
}

// See the comment on "left join emits matches in right-scan order..." above:
// row order is outside the join contract. Matched rows come out in the probe
// (right) side's scan order; unmatched left rows are appended, then unmatched
// right rows.
TEST_CASE("join: outer join emits matches in right-scan order when left side is smaller",
          "[join]") {
    runtime::Table lhs;
    lhs.add_column("key", Column<std::string>{"B", "A", "D"});
    lhs.add_column("lval", Column<std::int64_t>{20, 10, 40});

    runtime::Table rhs;
    rhs.add_column("key", Column<std::string>{"A", "C", "B", "E"});
    rhs.add_column("rval", Column<std::int64_t>{100, 300, 200, 500});

    auto result = runtime::join_tables(lhs, rhs, ir::JoinKind::Outer, {"key"});
    REQUIRE(result.has_value());
    auto& t = *result;

    REQUIRE(t.rows() == 5);
    CHECK(col_str(t, "key") == std::vector<std::string>{"A", "B", "D", "C", "E"});
    CHECK(col_i64(t, "lval") == std::vector<std::int64_t>{10, 20, 40, 0, 0});
    CHECK(col_i64(t, "rval") == std::vector<std::int64_t>{100, 200, 0, 300, 500});

    const auto& lval_entry = t.columns[t.index.at("lval")];
    const auto& rval_entry = t.columns[t.index.at("rval")];
    CHECK_FALSE(runtime::is_null(lval_entry, 0));
    CHECK_FALSE(runtime::is_null(lval_entry, 1));
    CHECK_FALSE(runtime::is_null(lval_entry, 2));
    CHECK(runtime::is_null(lval_entry, 3));
    CHECK(runtime::is_null(lval_entry, 4));
    CHECK_FALSE(runtime::is_null(rval_entry, 0));
    CHECK_FALSE(runtime::is_null(rval_entry, 1));
    CHECK(runtime::is_null(rval_entry, 2));
    CHECK_FALSE(runtime::is_null(rval_entry, 3));
    CHECK_FALSE(runtime::is_null(rval_entry, 4));
}

TEST_CASE("join: outer join null semantics - left-only rows null right columns", "[join]") {
    // lhs: id {1, 2},  name {"alice", "bob"}
    // rhs: id {2, 3},  score {20.0, 30.0}
    // Row order: left rows first (left-table order), then unmatched right rows.
    //   row 0 -> id=1, left-only  -> score NULL
    //   row 1 -> id=2, matched    -> score 20.0
    //   row 2 -> id=3, right-only -> name NULL
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2});
    lhs.add_column("name", Column<std::string>{"alice", "bob"});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 3});
    rhs.add_column("score", Column<double>{20.0, 30.0});

    auto result = runtime::join_tables(lhs, rhs, ir::JoinKind::Outer, {"id"});
    REQUIRE(result.has_value());
    auto& t = *result;

    REQUIRE(t.rows() == 3);
    CHECK(col_i64(t, "id") == std::vector<std::int64_t>{1, 2, 3});

    const auto& name_entry = t.columns[t.index.at("name")];
    const auto& score_entry = t.columns[t.index.at("score")];

    // row 0: id=1, left-only -> name valid, score null
    CHECK_FALSE(runtime::is_null(name_entry, 0));
    CHECK(runtime::is_null(score_entry, 0));

    // row 1: id=2, matched -> both valid
    CHECK_FALSE(runtime::is_null(name_entry, 1));
    CHECK_FALSE(runtime::is_null(score_entry, 1));

    // row 2: id=3, right-only -> name null, score valid
    CHECK(runtime::is_null(name_entry, 2));
    CHECK_FALSE(runtime::is_null(score_entry, 2));
}

TEST_CASE("join: outer join disjoint tables - all rows unmatched", "[join]") {
    // lhs: id {1}, rhs: id {2} - no matches at all
    // 2 rows total; left row gets null rval, right row gets null lval
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1});
    lhs.add_column("lval", Column<std::int64_t>{10});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2});
    rhs.add_column("rval", Column<std::int64_t>{20});

    auto result = runtime::join_tables(lhs, rhs, ir::JoinKind::Outer, {"id"});
    REQUIRE(result.has_value());
    auto& t = *result;

    REQUIRE(t.rows() == 2);
    CHECK(col_i64(t, "id") == std::vector<std::int64_t>{1, 2});

    const auto& lval_entry = t.columns[t.index.at("lval")];
    const auto& rval_entry = t.columns[t.index.at("rval")];

    // row 0: id=1, left-only -> lval valid, rval null
    CHECK_FALSE(runtime::is_null(lval_entry, 0));
    CHECK(runtime::is_null(rval_entry, 0));

    // row 1: id=2, right-only -> lval null, rval valid
    CHECK(runtime::is_null(lval_entry, 1));
    CHECK_FALSE(runtime::is_null(rval_entry, 1));
}

TEST_CASE("join: outer join on a mapped key nulls each side's own key column", "[join]") {
    // A mapped key keeps both native columns, so nothing folds and an unmatched
    // row has no peer to fill its own key from -- unlike the same-name case
    // above, where one column carries whichever side turned up.
    runtime::Table lhs;
    lhs.add_column("lid", Column<std::int64_t>{1});
    lhs.add_column("lval", Column<std::int64_t>{10});

    runtime::Table rhs;
    rhs.add_column("rid", Column<std::int64_t>{2});
    rhs.add_column("rval", Column<std::int64_t>{20});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs outer join rhs on {lid = rid};", tables);

    REQUIRE(out.rows() == 2);
    const auto& lid = out.columns[out.index.at("lid")];
    const auto& rid = out.columns[out.index.at("rid")];

    // row 0: the left row, unmatched -> its own key present, the right's null.
    CHECK_FALSE(runtime::is_null(lid, 0));
    CHECK(runtime::is_null(rid, 0));

    // row 1: the right row, unmatched -> the mirror image.
    CHECK(runtime::is_null(lid, 1));
    CHECK_FALSE(runtime::is_null(rid, 1));
}

TEST_CASE("join: outer join identical tables - all rows matched, no nulls", "[join]") {
    // When both tables have the same keys, every row matches -> no nulls
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("lval", Column<std::int64_t>{10, 20, 30});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    rhs.add_column("rval", Column<std::int64_t>{100, 200, 300});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs outer join rhs on id;", tables);

    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 3});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{10, 20, 30});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{100, 200, 300});

    // No validity bitmaps should be set when there are no nulls
    const auto& lval_entry = out.columns[out.index.at("lval")];
    const auto& rval_entry = out.columns[out.index.at("rval")];
    CHECK_FALSE(runtime::is_null(lval_entry, 0));
    CHECK_FALSE(runtime::is_null(rval_entry, 0));
}

TEST_CASE("join: right join preserves right rows", "[join]") {
    // lhs: id {1, 2, 3},  lval {10, 20, 30}
    // rhs: id {2, 3, 4},  rval {200, 300, 400}
    // right join on id -> 3 rows: id=2, id=3, id=4
    //   id=4 has no left match -> lval null
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("lval", Column<std::int64_t>{10, 20, 30});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 3, 4});
    rhs.add_column("rval", Column<std::int64_t>{200, 300, 400});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs right join rhs on id;", tables);

    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 3, 4});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{200, 300, 400});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{20, 30, 0});

    const auto& lval_entry = out.columns[out.index.at("lval")];
    // row 0 (id=2) and row 1 (id=3) matched -> lval not null
    CHECK_FALSE(runtime::is_null(lval_entry, 0));
    CHECK_FALSE(runtime::is_null(lval_entry, 1));
    // row 2 (id=4) is right-only -> lval null
    CHECK(runtime::is_null(lval_entry, 2));
}

// See the comment on "left join emits matches in right-scan order..." above:
// row order is outside the join contract. Matches come out in right-scan
// order, then unmatched right rows are appended.
TEST_CASE(
    "join: right join emits matches in right-scan order, then unmatched right rows, when left "
    "side is smaller",
    "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{2, 1});
    lhs.add_column("lval", Column<std::int64_t>{20, 10});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 3, 2, 4, 1});
    rhs.add_column("rval", Column<std::int64_t>{100, 300, 200, 400, 101});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs right join rhs on id;", tables);

    REQUIRE(out.rows() == 5);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 1, 3, 4});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{10, 20, 10, 0, 0});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{100, 200, 101, 300, 400});

    const auto& lval_entry = out.columns[out.index.at("lval")];
    CHECK_FALSE(runtime::is_null(lval_entry, 0));
    CHECK_FALSE(runtime::is_null(lval_entry, 1));
    CHECK_FALSE(runtime::is_null(lval_entry, 2));
    CHECK(runtime::is_null(lval_entry, 3));
    CHECK(runtime::is_null(lval_entry, 4));
}

// See the comment on "left join emits matches in right-scan order..." above:
// row order is outside the join contract. Matches come out in right-scan
// order, unmatched left rows next, then unmatched right rows.
TEST_CASE("join: multi-key outer join emits matches in right-scan order when left side is smaller",
          "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{2, 1});
    lhs.add_column("bucket", Column<std::int64_t>{10, 20});
    lhs.add_column("lval", Column<std::int64_t>{200, 100});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 3, 2, 4});
    rhs.add_column("bucket", Column<std::int64_t>{20, 30, 10, 40});
    rhs.add_column("rval", Column<std::int64_t>{500, 700, 600, 800});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs outer join rhs on {id, bucket};", tables);

    REQUIRE(out.rows() == 4);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 3, 4});
    CHECK(col_i64(out, "bucket") == std::vector<std::int64_t>{20, 10, 30, 40});
    CHECK(col_i64(out, "lval") == std::vector<std::int64_t>{100, 200, 0, 0});
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{500, 600, 700, 800});

    const auto& lval_entry = out.columns[out.index.at("lval")];
    CHECK_FALSE(runtime::is_null(lval_entry, 0));
    CHECK_FALSE(runtime::is_null(lval_entry, 1));
    CHECK(runtime::is_null(lval_entry, 2));
    CHECK(runtime::is_null(lval_entry, 3));
}

TEST_CASE("join: cross join returns cartesian product", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2});

    runtime::Table rhs;
    rhs.add_column("group", Column<std::string>{"A", "B", "C"});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs cross join rhs;", tables);

    CHECK(out.rows() == 6);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 1, 1, 2, 2, 2});
    CHECK(col_str(out, "group") == std::vector<std::string>{"A", "B", "C", "A", "B", "C"});
}

// --- Non-equijoin / theta join tests -----------------------------------------

TEST_CASE("non-equijoin: inner join on inequality predicate", "[join][non-equijoin]") {
    // left.a < right.b  ->  only pairs where a < b
    runtime::Table lhs;
    lhs.add_column("a", Column<std::int64_t>{1, 3, 5});

    runtime::Table rhs;
    rhs.add_column("b", Column<std::int64_t>{2, 4});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // Pairs: (1,2)OK (1,4)OK (3,4)OK (3,2)X (5,2)X (5,4)X  -> 3 rows
    auto out = interpret_expr("lhs join rhs on a < b;", tables);

    CHECK(out.rows() == 3);
    CHECK(col_i64(out, "a") == std::vector<std::int64_t>{1, 1, 3});
    CHECK(col_i64(out, "b") == std::vector<std::int64_t>{2, 4, 4});
}

TEST_CASE("non-equijoin: inner join compound predicate (range)", "[join][non-equijoin]") {
    // Pairs where lo <= val && val < hi
    runtime::Table ticks;
    ticks.add_column("val", Column<std::int64_t>{1, 5, 10, 15});

    runtime::Table windows;
    windows.add_column("lo", Column<std::int64_t>{0, 8});
    windows.add_column("hi", Column<std::int64_t>{6, 12});

    runtime::TableRegistry tables;
    tables.emplace("ticks", std::move(ticks));
    tables.emplace("windows", std::move(windows));

    // val=1:  [0,6)OK [8,12)X  -> 1 row
    // val=5:  [0,6)OK [8,12)X  -> 1 row
    // val=10: [0,6)X [8,12)OK  -> 1 row
    // val=15: [0,6)X [8,12)X  -> 0 rows
    auto out = interpret_expr("ticks join windows on lo <= val && val < hi;", tables);

    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "val") == std::vector<std::int64_t>{1, 5, 10});
    CHECK(col_i64(out, "lo") == std::vector<std::int64_t>{0, 0, 8});
    CHECK(col_i64(out, "hi") == std::vector<std::int64_t>{6, 6, 12});
}

TEST_CASE("non-equijoin: inner join no matches yields empty table", "[join][non-equijoin]") {
    runtime::Table lhs;
    lhs.add_column("a", Column<std::int64_t>{5, 6});

    runtime::Table rhs;
    rhs.add_column("b", Column<std::int64_t>{1, 2});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs join rhs on a < b;", tables);
    CHECK(out.rows() == 0);
}

TEST_CASE("non-equijoin: left join preserves unmatched left rows", "[join][non-equijoin]") {
    // left rows with no match get null-padded right columns
    runtime::Table lhs;
    lhs.add_column("a", Column<std::int64_t>{1, 10});  // 10 won't match anything

    runtime::Table rhs;
    rhs.add_column("b", Column<std::int64_t>{2, 3});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // a=1: b=2OK b=3OK -> 2 rows; a=10: no match -> 1 null-padded row
    auto out = interpret_expr("lhs left join rhs on a < b;", tables);

    REQUIRE(out.rows() == 3);
    auto a_vals = col_i64(out, "a");
    CHECK(a_vals == std::vector<std::int64_t>{1, 1, 10});

    // Row 3 (a=10) should have null in b
    const auto* b_entry = out.find_entry("b");
    REQUIRE(b_entry != nullptr);
    CHECK(b_entry->validity.has_value());
    CHECK((*b_entry->validity)[0] == true);
    CHECK((*b_entry->validity)[1] == true);
    CHECK((*b_entry->validity)[2] == false);  // null - no match for a=10
}

TEST_CASE("non-equijoin: semi join keeps left rows with at least one match",
          "[join][non-equijoin]") {
    runtime::Table lhs;
    lhs.add_column("a", Column<std::int64_t>{1, 5, 10});

    runtime::Table rhs;
    rhs.add_column("b", Column<std::int64_t>{3, 6});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // a=1: 1<3OK -> keep (once); a=5: 5<6OK -> keep; a=10: 10<3X 10<6X -> drop
    auto out = interpret_expr("lhs semi join rhs on a < b;", tables);

    REQUIRE(out.rows() == 2);
    CHECK(col_i64(out, "a") == std::vector<std::int64_t>{1, 5});
    // Semi join output contains only left columns
    CHECK(out.find("b") == nullptr);
}

TEST_CASE("non-equijoin: anti join keeps left rows with no match", "[join][non-equijoin]") {
    runtime::Table lhs;
    lhs.add_column("a", Column<std::int64_t>{1, 5, 10});

    runtime::Table rhs;
    rhs.add_column("b", Column<std::int64_t>{3, 6});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // a=1: 1<3OK -> drop; a=5: 5<6OK -> drop; a=10: no match -> keep
    auto out = interpret_expr("lhs anti join rhs on a < b;", tables);

    REQUIRE(out.rows() == 1);
    CHECK(col_i64(out, "a") == std::vector<std::int64_t>{10});
}

TEST_CASE("non-equijoin: right join preserves unmatched right rows", "[join][non-equijoin]") {
    runtime::Table lhs;
    lhs.add_column("a", Column<std::int64_t>{1, 2});

    runtime::Table rhs;
    rhs.add_column("b", Column<std::int64_t>{5, 0});  // b=0: no left row has a > 0? No: a>0 always

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // Predicate: a < b
    // a=1,b=5: 1<5OK; a=2,b=5: 2<5OK; a=1,b=0: 1<0X; a=2,b=0: 2<0X
    // Matched right rows: b=5 (matched); b=0 (unmatched -> null-padded left)
    auto out = interpret_expr("lhs right join rhs on a < b;", tables);

    REQUIRE(out.rows() == 3);  // 2 matches for b=5, 1 null-padded row for b=0
    auto b_vals = col_i64(out, "b");
    // Row order: matched rows first (left-table order), then unmatched right rows
    CHECK(b_vals[0] == 5);
    CHECK(b_vals[1] == 5);
    CHECK(b_vals[2] == 0);

    // b=0 row has null left column
    const auto* a_entry = out.find_entry("a");
    REQUIRE(a_entry != nullptr);
    CHECK(a_entry->validity.has_value());
    CHECK((*a_entry->validity)[2] == false);
}

TEST_CASE("non-equijoin: not-equal predicate", "[join][non-equijoin]") {
    runtime::Table lhs;
    lhs.add_column("x", Column<std::int64_t>{1, 2});

    runtime::Table rhs;
    rhs.add_column("y", Column<std::int64_t>{1, 2, 3});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // x=1: y=2OK y=3OK; x=2: y=1OK y=3OK -> 4 rows
    auto out = interpret_expr("lhs join rhs on x != y;", tables);
    CHECK(out.rows() == 4);
}

// A right side above the chunked join's stream threshold (65,536 rows) makes
// the operator materialize the left side, build its hash index there, and
// probe with the right — the "swapped" path, which every other join test in
// this file is too small to reach. Row order is outside the join contract,
// and this path emits matches in right-scan (probe) order rather than
// reassembling by left row (see the class comment on
// ChunkedInnerJoinOperator), so the assertions below pin the exact emission
// order (right row ascending, then left row ascending within a key's chain)
// against an independent reference, not just the row count.
TEST_CASE("join: swapped-mode inner join emits in right-scan order", "[join]") {
    constexpr std::size_t kLeftRows = 200;
    constexpr std::size_t kRightRows = 70000;  // > kStreamRightThreshold
    constexpr std::int64_t kLeftNullRow = 7;
    constexpr std::int64_t kRightNullRow = 50;

    // Left keys repeat (two rows per key), so each probe walks a chain rather
    // than a single entry. Right keys span twice the left key range, so half of
    // the probes miss.
    std::vector<std::int64_t> left_keys;
    std::vector<std::int64_t> left_vals;
    left_keys.reserve(kLeftRows);
    left_vals.reserve(kLeftRows);
    runtime::ValidityBitmap left_validity(kLeftRows, true);
    for (std::size_t i = 0; i < kLeftRows; ++i) {
        left_keys.push_back(static_cast<std::int64_t>(i % 100));
        left_vals.push_back(static_cast<std::int64_t>(1000 + i));
    }
    left_validity.set(static_cast<std::size_t>(kLeftNullRow), false);

    std::vector<std::int64_t> right_keys;
    std::vector<std::int64_t> right_vals;
    right_keys.reserve(kRightRows);
    right_vals.reserve(kRightRows);
    runtime::ValidityBitmap right_validity(kRightRows, true);
    for (std::size_t i = 0; i < kRightRows; ++i) {
        right_keys.push_back(static_cast<std::int64_t>(i % 200));
        right_vals.push_back(static_cast<std::int64_t>(i));
    }
    right_validity.set(static_cast<std::size_t>(kRightNullRow), false);

    // Reference: for each right row in ascending (scan) order, every
    // matching left row in ascending order (the build-side hash chain
    // enumerates ascending left-row order). A null key matches nothing on
    // either side.
    std::vector<std::vector<std::size_t>> lefts_by_key(200);
    for (std::size_t l = 0; l < kLeftRows; ++l) {
        if (l == static_cast<std::size_t>(kLeftNullRow)) {
            continue;
        }
        lefts_by_key[static_cast<std::size_t>(left_keys[l])].push_back(l);
    }
    std::vector<std::int64_t> want_lval;
    std::vector<std::int64_t> want_rval;
    for (std::size_t r = 0; r < kRightRows; ++r) {
        if (r == static_cast<std::size_t>(kRightNullRow)) {
            continue;
        }
        for (const std::size_t l : lefts_by_key[static_cast<std::size_t>(right_keys[r])]) {
            want_lval.push_back(left_vals[l]);
            want_rval.push_back(right_vals[r]);
        }
    }
    // Each matched left row pulls ~350 right rows: the chains are real.
    REQUIRE(want_lval.size() > kLeftRows * 300);

    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{std::move(left_keys)}, std::move(left_validity));
    lhs.add_column("lval", Column<std::int64_t>{std::move(left_vals)});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{std::move(right_keys)}, std::move(right_validity));
    rhs.add_column("rval", Column<std::int64_t>{std::move(right_vals)});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs join rhs on id;", tables);

    CHECK(out.rows() == want_lval.size());
    CHECK(col_i64(out, "lval") == want_lval);
    CHECK(col_i64(out, "rval") == want_rval);
}

// --- Output schema agreement -------------------------------------------------
//
// IR schema inference and the executors derive their output column list from
// the same planner (`ir::plan_join_output`). These tests pin that agreement on
// real data: whatever the interpreter materializes must be exactly what a
// caller planning against the inferred schema was told to expect.

namespace {

// Column names of `t`, in output order.
auto column_names(const runtime::Table& t) -> std::vector<std::string> {
    std::vector<std::string> out;
    out.reserve(t.columns.size());
    for (const auto& entry : t.columns) {
        out.push_back(entry.name);
    }
    return out;
}

// Names of the inferred output schema of `src`, in declaration order.
auto inferred_names(std::string_view src, const ir::SourceSchemas& sources)
    -> std::vector<std::string> {
    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    const ir::SchemaInfo schema = ir::infer_schema(*lowered.value(), sources);
    REQUIRE(schema.is_known());
    std::vector<std::string> out;
    out.reserve(schema.fields().size());
    for (const auto& field : schema.fields()) {
        out.push_back(field.name);
    }
    return out;
}

}  // namespace

TEST_CASE("join: inferred output names match the materialized ones for every kind",
          "[join][schema]") {
    // "val" collides. The clause renames both sides of it; "val_right" is a
    // left-only column and so is left alone, which is the distinction between
    // "suffix the collisions" and "suffix the right side".
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("val", Column<std::int64_t>{10, 20, 30});
    lhs.add_column("val_right", Column<std::int64_t>{11, 21, 31});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 3, 4});
    rhs.add_column("val", Column<std::int64_t>{200, 300, 400});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    const ir::SourceSchemas sources{
        {"lhs", ir::SchemaInfo::known({{.name = "id", .type = ir::ColumnType::Int64},
                                       {.name = "val", .type = ir::ColumnType::Int64},
                                       {.name = "val_right", .type = ir::ColumnType::Int64}})},
        {"rhs", ir::SchemaInfo::known({{.name = "id", .type = ir::ColumnType::Int64},
                                       {.name = "val", .type = ir::ColumnType::Int64}})},
    };

    const std::vector<std::string> both{"id", "val_l", "val_right", "val_r"};
    // Semi and anti emit no right columns, so nothing collides and the clause
    // has nothing to apply -- the left side keeps its own spelling.
    const std::vector<std::string> left_only{"id", "val", "val_right"};

    struct Case {
        std::string_view src;
        const std::vector<std::string>* want;
    };
    const std::vector<Case> cases{
        {.src = R"(lhs join rhs on id suffix { "_l", "_r" };)", .want = &both},
        {.src = R"(lhs left join rhs on id suffix { "_l", "_r" };)", .want = &both},
        {.src = R"(lhs right join rhs on id suffix { "_l", "_r" };)", .want = &both},
        {.src = R"(lhs outer join rhs on id suffix { "_l", "_r" };)", .want = &both},
        {.src = R"(lhs semi join rhs on id suffix { "_l", "_r" };)", .want = &left_only},
        {.src = R"(lhs anti join rhs on id suffix { "_l", "_r" };)", .want = &left_only},
    };

    for (const auto& test : cases) {
        INFO(test.src);
        CHECK(column_names(interpret_expr(test.src, tables)) == *test.want);
        CHECK(inferred_names(test.src, sources) == *test.want);
    }
}

TEST_CASE("join: inferred output names match the materialized ones for mapped keys",
          "[join][schema]") {
    // Differently named keys are both retained; the colliding non-key is
    // suffixed.
    runtime::Table lhs;
    lhs.add_column("left_id", Column<std::int64_t>{1, 2});
    lhs.add_column("val", Column<std::int64_t>{10, 20});

    runtime::Table rhs;
    rhs.add_column("right_id", Column<std::int64_t>{2, 3});
    rhs.add_column("val", Column<std::int64_t>{200, 300});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    const ir::SourceSchemas sources{
        {"lhs", ir::SchemaInfo::known({{.name = "left_id", .type = ir::ColumnType::Int64},
                                       {.name = "val", .type = ir::ColumnType::Int64}})},
        {"rhs", ir::SchemaInfo::known({{.name = "right_id", .type = ir::ColumnType::Int64},
                                       {.name = "val", .type = ir::ColumnType::Int64}})},
    };

    const std::string_view src =
        R"(lhs join rhs on { left_id = right_id } suffix { "", "_right" };)";
    const std::vector<std::string> want{"left_id", "val", "right_id", "val_right"};
    CHECK(column_names(interpret_expr(src, tables)) == want);
    CHECK(inferred_names(src, sources) == want);
}

TEST_CASE("join: a mapped key does not fold, so an equal name on both sides collides",
          "[join][schema]") {
    // `on { a = b }` keeps both key columns, unlike a same-name key. Nothing
    // here is a collision, so no clause is needed -- the inverse of the case
    // above, where the non-key `val` did collide.
    runtime::Table lhs;
    lhs.add_column("a", Column<std::int64_t>{1, 2});
    runtime::Table rhs;
    rhs.add_column("b", Column<std::int64_t>{2, 3});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    const ir::SourceSchemas sources{
        {"lhs", ir::SchemaInfo::known({{.name = "a", .type = ir::ColumnType::Int64}})},
        {"rhs", ir::SchemaInfo::known({{.name = "b", .type = ir::ColumnType::Int64}})},
    };

    const std::string_view src = "lhs join rhs on { a = b };";
    const std::vector<std::string> want{"a", "b"};
    CHECK(column_names(interpret_expr(src, tables)) == want);
    CHECK(inferred_names(src, sources) == want);
}

TEST_CASE("join: inferred output names match the materialized ones for a cross join",
          "[join][schema]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2});
    lhs.add_column("val", Column<std::int64_t>{10, 20});

    runtime::Table rhs;
    rhs.add_column("val", Column<std::int64_t>{200, 300});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    const ir::SourceSchemas sources{
        {"lhs", ir::SchemaInfo::known({{.name = "id", .type = ir::ColumnType::Int64},
                                       {.name = "val", .type = ir::ColumnType::Int64}})},
        {"rhs", ir::SchemaInfo::known({{.name = "val", .type = ir::ColumnType::Int64}})},
    };

    // A cross join has no keys, so nothing folds and `val` simply collides.
    const std::string_view src = R"(lhs cross join rhs suffix { "", "_right" };)";
    const std::vector<std::string> want{"id", "val", "val_right"};
    CHECK(column_names(interpret_expr(src, tables)) == want);
    CHECK(inferred_names(src, sources) == want);
}

// The chunked join's swapped mode (right side above the 65,536-row stream
// threshold) assembles its output from the materialized left side rather than
// a probe chunk, so it names right columns through its own call into the
// planner. This pins that route on the same repeated-collision case as the
// stream-mode test above.
TEST_CASE("join: swapped-mode inner join names colliding right columns like the planner",
          "[join][schema]") {
    constexpr std::size_t kLeftRows = 8;
    constexpr std::size_t kRightRows = 70000;  // > kStreamRightThreshold

    std::vector<std::int64_t> left_keys;
    std::vector<std::int64_t> left_val;
    std::vector<std::int64_t> left_val_right;
    for (std::size_t i = 0; i < kLeftRows; ++i) {
        left_keys.push_back(static_cast<std::int64_t>(i));
        left_val.push_back(static_cast<std::int64_t>(10 + i));
        left_val_right.push_back(static_cast<std::int64_t>(100 + i));
    }

    std::vector<std::int64_t> right_keys;
    std::vector<std::int64_t> right_val;
    for (std::size_t i = 0; i < kRightRows; ++i) {
        right_keys.push_back(static_cast<std::int64_t>(i));
        right_val.push_back(static_cast<std::int64_t>(i));
    }

    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{std::move(left_keys)});
    lhs.add_column("val", Column<std::int64_t>{std::move(left_val)});
    lhs.add_column("val_right", Column<std::int64_t>{std::move(left_val_right)});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{std::move(right_keys)});
    rhs.add_column("val", Column<std::int64_t>{std::move(right_val)});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // Both suffixes are non-empty, so this also pins the *left* rename on this
    // route. The swapped path emits left columns from the materialized left
    // side rather than the plan, and took only right names from the planner
    // until a suffix clause made left renaming possible at all.
    auto out = interpret_expr(R"(lhs join rhs on id suffix { "_l", "_r" };)", tables);

    CHECK(out.rows() == kLeftRows);
    CHECK(column_names(out) == std::vector<std::string>{"id", "val_l", "val_right", "val_r"});
    CHECK(col_i64(out, "val_l") == std::vector<std::int64_t>{10, 11, 12, 13, 14, 15, 16, 17});
    CHECK(col_i64(out, "val_r") == std::vector<std::int64_t>{0, 1, 2, 3, 4, 5, 6, 7});
}

// --- Side-qualified predicate references -------------------------------------

TEST_CASE("non-equijoin: left(col) and right(col) name the same column on both sides",
          "[join][non-equijoin]") {
    // Every column name exists on both sides, so an unqualified predicate has
    // nothing to resolve against — the qualifiers are the only way to say it.
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("v", Column<std::int64_t>{10, 20, 30});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    rhs.add_column("v", Column<std::int64_t>{15, 5, 35});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // A theta join has no keys, so nothing folds: both `id` and `v` collide
    // and the clause is what makes the output nameable. Predicate resolution
    // is independent of it — the qualifiers read the inputs, not the output.
    // left.v < right.v -> (10,15) (10,35) (20,35) (30,35)
    auto out =
        interpret_expr(R"(lhs join rhs on left(v) < right(v) suffix { "", "_right" };)", tables);
    CHECK(out.rows() == 4);
    CHECK(col_i64(out, "v") == std::vector<std::int64_t>{10, 10, 20, 30});
    CHECK(col_i64(out, "v_right") == std::vector<std::int64_t>{15, 35, 35, 35});

    // The mirror image, to prove the sides are not simply swapped somewhere.
    // 10 > {5}; 20 > {15, 5}; 30 > {15, 5} — right rows in their own order.
    auto flipped =
        interpret_expr(R"(lhs join rhs on left(v) > right(v) suffix { "", "_right" };)", tables);
    CHECK(flipped.rows() == 5);
    CHECK(col_i64(flipped, "v") == std::vector<std::int64_t>{10, 20, 20, 30, 30});
    CHECK(col_i64(flipped, "v_right") == std::vector<std::int64_t>{5, 15, 5, 15, 5});
}

TEST_CASE("non-equijoin: an unqualified name resolves against whichever side has it",
          "[join][non-equijoin]") {
    runtime::Table lhs;
    lhs.add_column("ts", Column<std::int64_t>{5, 15, 25});

    runtime::Table rhs;
    rhs.add_column("lo", Column<std::int64_t>{0, 20});
    rhs.add_column("hi", Column<std::int64_t>{10, 30});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs join rhs on ts >= lo && ts < hi;", tables);
    CHECK(out.rows() == 2);
    CHECK(col_i64(out, "ts") == std::vector<std::int64_t>{5, 25});
    CHECK(col_i64(out, "lo") == std::vector<std::int64_t>{0, 20});

    // Mixing the two forms is fine.
    auto mixed = interpret_expr("lhs join rhs on left(ts) >= lo && ts < right(hi);", tables);
    CHECK(mixed.rows() == 2);
    CHECK(col_i64(mixed, "ts") == std::vector<std::int64_t>{5, 25});
}

TEST_CASE("non-equijoin: an ambiguous unqualified name is rejected", "[join][non-equijoin]") {
    runtime::Table lhs;
    lhs.add_column("v", Column<std::int64_t>{1, 2});

    runtime::Table rhs;
    rhs.add_column("v", Column<std::int64_t>{1, 2});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    const std::string err = interpret_error("lhs join rhs on v < v;", tables);
    CHECK(err.find("exists in both inputs") != std::string::npos);
    CHECK(err.find("left(v)") != std::string::npos);
    CHECK(err.find("right(v)") != std::string::npos);
}

TEST_CASE("non-equijoin: a qualifier naming a column the side lacks is rejected",
          "[join][non-equijoin]") {
    runtime::Table lhs;
    lhs.add_column("a", Column<std::int64_t>{1, 2});

    runtime::Table rhs;
    rhs.add_column("b", Column<std::int64_t>{1, 2});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    CHECK(interpret_error("lhs join rhs on left(b) < right(b);", tables)
              .find("the left input has no column") != std::string::npos);
    CHECK(interpret_error("lhs join rhs on left(a) < right(a);", tables)
              .find("the right input has no column") != std::string::npos);
}

// ── Row order carried over from the left input ────────────────────────────
//
// A join still promises no row order. What these pin is that when a path
// happens to emit the left rows in their own order, the result SAYS so, which
// is what lets a following `order` skip the sort.

namespace {

// An ordering claim as (name, ascending) pairs, for comparison in tests.
auto ordering_of(const runtime::Table& t) -> std::vector<std::pair<std::string, bool>> {
    std::vector<std::pair<std::string, bool>> out;
    if (t.ordering().has_value()) {
        for (const auto& key : *t.ordering()) {
            out.emplace_back(key.name, key.ascending);
        }
    }
    return out;
}

// A left side deliberately larger than the right, so the executor indexes the
// right and scans the left — the path that emits in left-row order.
auto big_left_registry() -> runtime::TableRegistry {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{5, 4, 3, 2, 1});
    lhs.add_column("lval", Column<std::int64_t>{50, 40, 30, 20, 10});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 3});
    rhs.add_column("rval", Column<std::int64_t>{200, 300});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));
    return tables;
}

}  // namespace

TEST_CASE("join: a left-scan path carries the left's ordering into the output", "[join][order]") {
    auto tables = big_left_registry();
    auto out = interpret_expr("lhs[order { id asc }] join rhs on id;", tables);

    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 3});
    CHECK(ordering_of(out) == std::vector<std::pair<std::string, bool>>{{"id", true}});
}

TEST_CASE("join: an unordered left carries nothing", "[join][order]") {
    auto tables = big_left_registry();
    auto out = interpret_expr("lhs join rhs on id;", tables);
    CHECK(ordering_of(out).empty());
}

TEST_CASE("join: duplicate matches stay adjacent, so the claim still holds", "[join][order]") {
    // Two right rows per left key: the left row is emitted twice, together.
    // A non-strict ordering tolerates that -- (1, 1, 3) is still ascending.
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{3, 1, 2, 4, 5});
    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 1, 3, 3});
    rhs.add_column("rval", Column<std::int64_t>{10, 11, 30, 31});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs[order { id asc }] join rhs on id;", tables);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 1, 3, 3});
    CHECK(ordering_of(out) == std::vector<std::pair<std::string, bool>>{{"id", true}});
}

TEST_CASE("join: a right join's unmatched rows void the claim", "[join][order]") {
    // Unmatched right rows are appended with null left columns, so the left's
    // ordering says nothing about where they belong. `id = 9` is the one that
    // matters: without it every right row matches and the order does survive.
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{5, 4, 3, 2, 1});
    lhs.add_column("lval", Column<std::int64_t>{50, 40, 30, 20, 10});
    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{2, 9});
    rhs.add_column("rval", Column<std::int64_t>{200, 900});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs[order { id asc }] right join rhs on id;", tables);
    REQUIRE(out.rows() == 2);
    CHECK(ordering_of(out).empty());
}

TEST_CASE("join: a right join whose right rows all match keeps the claim", "[join][order]") {
    // The companion to the case above: nothing is appended, so every emitted
    // row is a left row in left order and the claim stands. Which of the two
    // happens is a property of the data, which is why the claim is proved from
    // the emitted rows rather than from the join kind.
    auto tables = big_left_registry();
    auto out = interpret_expr("lhs[order { id asc }] right join rhs on id;", tables);
    CHECK(ordering_of(out) == std::vector<std::pair<std::string, bool>>{{"id", true}});
}

TEST_CASE("join: a semi join keeps the left ordering", "[join][order]") {
    // Left columns only, emitted in left-row order: the claim survives whole.
    auto tables = big_left_registry();
    auto out = interpret_expr("lhs[order { id asc }] semi join rhs on id;", tables);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{2, 3});
    CHECK(ordering_of(out) == std::vector<std::pair<std::string, bool>>{{"id", true}});
}

TEST_CASE("join: a suffixed key column is claimed under its output name", "[join][order]") {
    // `lval` collides and takes the left suffix, so the claim has to be
    // restated in the output's names or it names a column that is not there.
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{3, 1, 2, 4, 5});
    lhs.add_column("lval", Column<std::int64_t>{30, 10, 20, 40, 50});
    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2});
    rhs.add_column("lval", Column<std::int64_t>{100, 200});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out =
        interpret_expr(R"(lhs[order { lval asc }] join rhs on id suffix { "_l", "_r" };)", tables);
    CHECK(ordering_of(out) == std::vector<std::pair<std::string, bool>>{{"lval_l", true}});
}

TEST_CASE("join: an ordering key the output drops takes the claim with it", "[join][order]") {
    // An anti join emits left columns only, but the left was ordered by a
    // column projected away before the join, so nothing can be claimed.
    auto tables = big_left_registry();
    auto out =
        interpret_expr("lhs[order { lval asc }][select { id }] anti join rhs on id;", tables);
    CHECK(ordering_of(out).empty());
}

TEST_CASE("join: a following order over a carried claim returns the same rows", "[join][order]") {
    // The elision is invisible by construction -- what it must not do is change
    // the answer. Compare it against the same query over an unordered left,
    // which sorts for real.
    auto tables = big_left_registry();
    auto elided =
        interpret_expr("(lhs[order { id asc }] join rhs on id)[order { id asc }];", tables);
    auto sorted = interpret_expr("(lhs join rhs on id)[order { id asc }];", tables);

    CHECK(col_i64(elided, "id") == col_i64(sorted, "id"));
    CHECK(col_i64(elided, "lval") == col_i64(sorted, "lval"));
    CHECK(col_i64(elided, "rval") == col_i64(sorted, "rval"));
}

// ── Build-side selection with a pending `order` ───────────────────────────
//
// A join indexes the smaller side. When an `order` above it wants the order
// the left already carries, indexing the right instead delivers that order and
// the sort disappears. These pin the choice through its one observable
// consequence: whether the result claims the ordering.

TEST_CASE("join: a pending order flips the build side when the ratio allows", "[join][order]") {
    // Left is the smaller side, so the default is to index it and scan the
    // right -- which loses left-row order. The pending `order` asks for exactly
    // what the ordered left carries, and 3 rows against 9 is inside the ratio,
    // so the join indexes the right instead and the order survives.
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{3, 1, 2});
    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 3, 4, 5, 6, 7, 8, 9});
    rhs.add_column("rval", Column<std::int64_t>{10, 20, 30, 40, 50, 60, 70, 80, 90});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("(lhs[order { id asc }] join rhs on id)[order { id asc }];", tables);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 3});
    CHECK(ordering_of(out) == std::vector<std::pair<std::string, bool>>{{"id", true}});
}

TEST_CASE("join: a pending order for something else does not flip the build side",
          "[join][order]") {
    // The left is ordered by `id` but the query wants `rval`, which the left
    // does not have at all. Nothing to preserve, so the default choice stands
    // and the `order` sorts for real -- which it must still get right.
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{3, 1, 2});
    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 3, 4, 5, 6, 7, 8, 9});
    rhs.add_column("rval", Column<std::int64_t>{90, 80, 70, 60, 50, 40, 30, 20, 10});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out =
        interpret_expr("(lhs[order { id asc }] join rhs on id)[order { rval asc }];", tables);
    REQUIRE(out.rows() == 3);
    CHECK(col_i64(out, "rval") == std::vector<std::int64_t>{70, 80, 90});
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{3, 2, 1});
}

TEST_CASE("join: the answer is the same whichever side is indexed", "[join][order]") {
    // The whole point is that this is a cost decision. Run the same query with
    // and without the pending order in the plan and compare the rows, since
    // the two take different paths through the executor.
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{3, 1, 2});
    lhs.add_column("lval", Column<std::int64_t>{30, 10, 20});
    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 3, 4, 5, 6, 7, 8, 9});
    rhs.add_column("rval", Column<std::int64_t>{10, 20, 30, 40, 50, 60, 70, 80, 90});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto hinted =
        interpret_expr("(lhs[order { id asc }] join rhs on id)[order { id asc }];", tables);
    auto plain = interpret_expr("(lhs join rhs on id)[order { id asc }];", tables);

    CHECK(col_i64(hinted, "id") == col_i64(plain, "id"));
    CHECK(col_i64(hinted, "lval") == col_i64(plain, "lval"));
    CHECK(col_i64(hinted, "rval") == col_i64(plain, "rval"));
}

// ── Source nulls survive the join ─────────────────────────────────────────

TEST_CASE("join: a null in a left column stays null through the join", "[join]") {
    // The materialized join gathered its columns without their validity, so a
    // null came out as the type's zero. A zero was chosen for `v` deliberately
    // elsewhere in these tests; here the point is that `null` and `0` must not
    // become the same value just because the rows were rearranged.
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("g", Column<std::int64_t>{1, 1, 1});
    runtime::ValidityBitmap lv(3, true);
    lv.set(1, false);
    lhs.add_column("v", Column<std::int64_t>{7, 0, 9}, lv);

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    rhs.add_column("g", Column<std::int64_t>{1, 1, 1});
    rhs.add_column("w", Column<std::int64_t>{10, 20, 30});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // Two keys, so this is not one of the streamable single-key shapes and
    // takes the materialized join.
    auto out = interpret_expr("lhs join rhs on { id, g };", tables);
    REQUIRE(out.rows() == 3);
    const auto* entry = out.find_entry("v");
    REQUIRE(entry != nullptr);
    REQUIRE(entry->validity.has_value());
    CHECK((*entry->validity)[0]);
    CHECK_FALSE((*entry->validity)[1]);
    CHECK((*entry->validity)[2]);
}

TEST_CASE("join: a null in a right column stays null through the join", "[join]") {
    runtime::Table lhs;
    lhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    lhs.add_column("g", Column<std::int64_t>{1, 1, 1});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{1, 2, 3});
    rhs.add_column("g", Column<std::int64_t>{1, 1, 1});
    runtime::ValidityBitmap rv(3, true);
    rv.set(2, false);
    rhs.add_column("w", Column<std::int64_t>{10, 20, 0}, rv);

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("lhs join rhs on { id, g };", tables);
    REQUIRE(out.rows() == 3);
    const auto* entry = out.find_entry("w");
    REQUIRE(entry != nullptr);
    REQUIRE(entry->validity.has_value());
    CHECK((*entry->validity)[0]);
    CHECK((*entry->validity)[1]);
    CHECK_FALSE((*entry->validity)[2]);
}

TEST_CASE("join: a null in a folded key stays null through the join", "[join]") {
    // The same defect as the two above, in the one column they cannot reach:
    // a folded key is built per-row from whichever side is present, and that
    // loop copied the value without the validity that went with it. A key can
    // be null in an emitted row -- an outer join keeps an unmatched row and
    // its own null key -- so the null came back as a genuine 0.
    runtime::Table lhs;
    runtime::ValidityBitmap lv(2, true);
    lv.set(1, false);
    lhs.add_column("id", Column<std::int64_t>{1, 0}, lv);
    lhs.add_column("lval", Column<std::int64_t>{10, 20});

    runtime::Table rhs;
    rhs.add_column("id", Column<std::int64_t>{9});
    rhs.add_column("rval", Column<std::int64_t>{90});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    // Nothing matches, so all three rows are unmatched and each key comes from
    // its own side -- including the left row whose key is null.
    auto out = interpret_expr("lhs outer join rhs on { id };", tables);
    REQUIRE(out.rows() == 3);
    const auto* entry = out.find_entry("id");
    REQUIRE(entry != nullptr);
    REQUIRE(entry->validity.has_value());

    // Find the row the null key belongs to by its payload: the join promises
    // no order, and a null read as 0 would sort among the values.
    const auto lvals = col_i64(out, "lval");
    std::size_t null_row = out.rows();
    for (std::size_t i = 0; i < lvals.size(); ++i) {
        if (lvals[i] == 20) {
            null_row = i;
        }
    }
    REQUIRE(null_row < out.rows());
    CHECK_FALSE((*entry->validity)[null_row]);

    // And the two rows with real keys keep them.
    for (std::size_t i = 0; i < out.rows(); ++i) {
        if (i != null_row) {
            CHECK((*entry->validity)[i]);
        }
    }
}

// ── `nulls equal` ─────────────────────────────────────────────────────────
//
// Every case pits a null against a GENUINE 0 in the same key column. That is
// the point: a null cell holds its type's zero, so a test whose keys avoid 0
// passes even when the two are conflated.

namespace {

// Keys 0, null, 5, null on the left; 0, null, 7 on the right.
auto null_key_registry() -> runtime::TableRegistry {
    runtime::Table lhs;
    runtime::ValidityBitmap lv(4, true);
    lv.set(1, false);
    lv.set(3, false);
    lhs.add_column("k", Column<std::int64_t>{0, 0, 5, 0}, lv);
    lhs.add_column("lv", Column<std::int64_t>{100, 101, 102, 103});

    runtime::Table rhs;
    runtime::ValidityBitmap rv(3, true);
    rv.set(1, false);
    rhs.add_column("k", Column<std::int64_t>{0, 0, 7}, rv);
    rhs.add_column("rv", Column<std::int64_t>{200, 201, 202});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));
    return tables;
}

}  // namespace

TEST_CASE("join: by default a null key matches nothing", "[join][nulls]") {
    auto tables = null_key_registry();
    auto out = interpret_expr("lhs join rhs on k;", tables);
    // Only the genuine zeros pair up.
    CHECK(col_i64(out, "lv") == std::vector<std::int64_t>{100});
    CHECK(col_i64(out, "rv") == std::vector<std::int64_t>{200});
}

TEST_CASE("join: `nulls equal` pairs nulls with nulls only", "[join][nulls]") {
    auto tables = null_key_registry();
    auto out = interpret_expr("(lhs join rhs on k nulls equal)[order { lv asc }];", tables);
    // 100 is the genuine 0 and pairs only with 200, the other genuine 0.
    // 101 and 103 are the null keys and pair only with 201, the null on the
    // right. 102 (k = 5) and 202 (k = 7) match nothing either way.
    CHECK(col_i64(out, "lv") == std::vector<std::int64_t>{100, 101, 103});
    CHECK(col_i64(out, "rv") == std::vector<std::int64_t>{200, 201, 201});
}

TEST_CASE("join: `nulls equal` keeps the key column null in the output", "[join][nulls]") {
    auto tables = null_key_registry();
    auto out = interpret_expr("(lhs join rhs on k nulls equal)[order { lv asc }];", tables);
    const auto* entry = out.find_entry("k");
    REQUIRE(entry != nullptr);
    REQUIRE(entry->validity.has_value());
    CHECK((*entry->validity)[0]);        // the genuine 0
    CHECK_FALSE((*entry->validity)[1]);  // matched because both were null
    CHECK_FALSE((*entry->validity)[2]);
}

TEST_CASE("join: a left join under `nulls equal` matches instead of filling", "[join][nulls]") {
    // Without the policy a null-keyed left row survives with null right
    // columns; with it, the row finds its partner and carries real values.
    auto tables = null_key_registry();
    auto plain = interpret_expr("(lhs left join rhs on k)[order { lv asc }];", tables);
    CHECK(plain.rows() == 4);
    const auto* plain_rv = plain.find_entry("rv");
    REQUIRE(plain_rv != nullptr);
    REQUIRE(plain_rv->validity.has_value());
    CHECK_FALSE((*plain_rv->validity)[1]);  // null key, unmatched

    auto equal = interpret_expr("(lhs left join rhs on k nulls equal)[order { lv asc }];", tables);
    CHECK(equal.rows() == 4);
    const auto* equal_rv = equal.find_entry("rv");
    REQUIRE(equal_rv != nullptr);
    CHECK(col_i64(equal, "rv")[1] == 201);
    if (equal_rv->validity.has_value()) {
        CHECK((*equal_rv->validity)[1]);
    }
}

TEST_CASE("join: semi and anti follow the policy", "[join][nulls]") {
    auto tables = null_key_registry();
    // Semi: without the policy only the genuine 0 survives; with it the two
    // null-keyed rows do too.
    CHECK(col_i64(interpret_expr("lhs semi join rhs on k;", tables), "lv") ==
          std::vector<std::int64_t>{100});
    CHECK(col_i64(interpret_expr("(lhs semi join rhs on k nulls equal)[order { lv asc }];", tables),
                  "lv") == std::vector<std::int64_t>{100, 101, 103});
    // Anti is the complement of the same question.
    CHECK(col_i64(interpret_expr("(lhs anti join rhs on k)[order { lv asc }];", tables), "lv") ==
          std::vector<std::int64_t>{101, 102, 103});
    CHECK(col_i64(interpret_expr("(lhs anti join rhs on k nulls equal)[order { lv asc }];", tables),
                  "lv") == std::vector<std::int64_t>{102});
}

TEST_CASE("join: a composite key needs every component to match", "[join][nulls]") {
    // (1, null) matches (1, null) but not (1, 0): the null component pairs only
    // with a null in that same component.
    runtime::Table lhs;
    runtime::ValidityBitmap lv(3, true);
    lv.set(0, false);
    lhs.add_column("a", Column<std::int64_t>{1, 1, 2});
    lhs.add_column("b", Column<std::int64_t>{0, 0, 0}, lv);
    lhs.add_column("lv", Column<std::int64_t>{10, 11, 12});

    runtime::Table rhs;
    runtime::ValidityBitmap rv(2, true);
    rv.set(0, false);
    rhs.add_column("a", Column<std::int64_t>{1, 1});
    rhs.add_column("b", Column<std::int64_t>{0, 0}, rv);
    rhs.add_column("rv", Column<std::int64_t>{20, 21});

    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("(lhs join rhs on { a, b } nulls equal)[order { lv asc }];", tables);
    // lv 10 is (1, null) -> rv 20, the (1, null) on the right.
    // lv 11 is (1, 0)    -> rv 21, the (1, 0). The two must not cross.
    CHECK(col_i64(out, "lv") == std::vector<std::int64_t>{10, 11});
    CHECK(col_i64(out, "rv") == std::vector<std::int64_t>{20, 21});
}

TEST_CASE("join: `nulls` is rejected where there are no keys to apply it to", "[join][nulls]") {
    auto tables = null_key_registry();
    auto cross = interpret_error_at_parse("lhs cross join rhs nulls equal;");
    CHECK(cross.find("cross join") != std::string::npos);
    // A pure predicate join has no equijoin keys either, and the clause does
    // not redefine how the predicate compares nulls.
    auto theta = interpret_error_at_parse("lhs join rhs on left(k) < right(k) nulls equal;");
    CHECK(theta.find("equijoin keys") != std::string::npos);
}

TEST_CASE("join: `nulls` takes only equal or never", "[join][nulls]") {
    auto err = interpret_error_at_parse("lhs join rhs on k nulls sometimes;");
    CHECK(err.find("'equal' or 'never'") != std::string::npos);
}

TEST_CASE("join: `nulls` is not a reserved word", "[join][nulls]") {
    // `csv::read(path, nulls: Series<String> = [], ...)` names a parameter `nulls`, so
    // reserving it would have broken the shipped csv reader. It is matched in
    // the join trailer position only.
    runtime::Table t;
    t.add_column("nulls", Column<std::int64_t>{1, 2});
    runtime::TableRegistry tables;
    tables.emplace("t", std::move(t));
    auto out = interpret_expr("t[filter nulls > 1];", tables);
    CHECK(col_i64(out, "nulls") == std::vector<std::int64_t>{2});
}

// ── `expect L:R` ──────────────────────────────────────────────────────────
//
// L is how many LEFT rows may match one right row, R how many RIGHT rows may
// match one left row. It is checked against the pairs actually emitted, so one
// rule covers every join kind and every path through the executor.

namespace {

// Two orders share customer 10; customer 20 has one. So n:1 holds and 1:1 does
// not, and the violation is on the right side of the join.
auto orders_registry() -> runtime::TableRegistry {
    runtime::Table orders;
    orders.add_column("id", Column<std::int64_t>{1, 2, 3});
    orders.add_column("cust", Column<std::int64_t>{10, 10, 20});

    runtime::Table customers;
    customers.add_column("cust", Column<std::int64_t>{10, 20});
    customers.add_column("tier", Column<std::int64_t>{7, 8});

    runtime::TableRegistry tables;
    tables.emplace("orders", std::move(orders));
    tables.emplace("customers", std::move(customers));
    return tables;
}

}  // namespace

TEST_CASE("join: expect n:1 holds when each left row matches once", "[join][expect]") {
    auto tables = orders_registry();
    auto out =
        interpret_expr("(orders join customers on cust expect n:1)[order { id asc }];", tables);
    CHECK(col_i64(out, "id") == std::vector<std::int64_t>{1, 2, 3});
    CHECK(col_i64(out, "tier") == std::vector<std::int64_t>{7, 7, 8});
}

TEST_CASE("join: expect 1:1 fails when a right row matches twice", "[join][expect]") {
    auto tables = orders_registry();
    auto err = interpret_error("orders join customers on cust expect 1:1;", tables);
    CHECK(err.find("expect 1:1") != std::string::npos);
    CHECK(err.find("right row 0") != std::string::npos);
}

TEST_CASE("join: expect 1:n fails on the same data, naming the other side", "[join][expect]") {
    // 1:n says each right row matches at most one left row — the half of 1:1
    // that this data breaks.
    auto tables = orders_registry();
    auto err = interpret_error("orders join customers on cust expect 1:n;", tables);
    CHECK(err.find("right row 0") != std::string::npos);
    CHECK(err.find("more than one row on the left") != std::string::npos);
}

TEST_CASE("join: expect n:1 fails when a left row matches twice", "[join][expect]") {
    // Reverse the shape: now the LEFT row is the one with two partners.
    runtime::Table lhs;
    lhs.add_column("k", Column<std::int64_t>{1});
    runtime::Table rhs;
    rhs.add_column("k", Column<std::int64_t>{1, 1});
    rhs.add_column("v", Column<std::int64_t>{5, 6});
    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto err = interpret_error("lhs join rhs on k expect n:1;", tables);
    CHECK(err.find("left row 0") != std::string::npos);
    CHECK(err.find("more than one row on the right") != std::string::npos);
}

TEST_CASE("join: expect n:n asserts nothing", "[join][expect]") {
    auto tables = orders_registry();
    auto out = interpret_expr("orders join customers on cust expect n:n;", tables);
    CHECK(out.rows() == 3);
}

TEST_CASE("join: an unmatched row is not a repeat", "[join][expect]") {
    // A left join pads unmatched left rows. Those match nothing, so they cannot
    // break a declaration about matching more than once.
    runtime::Table lhs;
    lhs.add_column("k", Column<std::int64_t>{1, 2, 3});
    runtime::Table rhs;
    rhs.add_column("k", Column<std::int64_t>{2});
    rhs.add_column("v", Column<std::int64_t>{20});
    runtime::TableRegistry tables;
    tables.emplace("lhs", std::move(lhs));
    tables.emplace("rhs", std::move(rhs));

    auto out = interpret_expr("(lhs left join rhs on k expect n:1)[order { k asc }];", tables);
    CHECK(out.rows() == 3);
}

TEST_CASE("join: expect is rejected where there are no keys", "[join][expect]") {
    auto err = interpret_error_at_parse("lhs cross join rhs expect n:1;");
    CHECK(err.find("has none") != std::string::npos);
}

TEST_CASE("join: expect takes only 1 or n", "[join][expect]") {
    auto err = interpret_error_at_parse("lhs join rhs on k expect 2:1;");
    CHECK(err.find("`1` or `n`") != std::string::npos);
}

// ── `take first` / `last` / `any` ─────────────────────────────────────────

namespace {

// Two quotes for "a", one for "b". The quotes are deliberately NOT in ts order
// as written, so a rule that silently used input order would be visible.
auto quotes_registry() -> runtime::TableRegistry {
    runtime::Table trades;
    trades.add_column("sym", Column<std::string>{"a", "b"});

    runtime::Table quotes;
    quotes.add_column("sym", Column<std::string>{"a", "a", "b"});
    quotes.add_column("px", Column<std::int64_t>{10, 11, 20});
    quotes.add_column("ts", Column<std::int64_t>{3, 1, 5});

    runtime::TableRegistry tables;
    tables.emplace("trades", std::move(trades));
    tables.emplace("quotes", std::move(quotes));
    return tables;
}

}  // namespace

TEST_CASE("join: take first reads the right value's stated order", "[join][take]") {
    auto tables = quotes_registry();
    // Ordered by ts, the earliest quote for "a" is px 11 (ts 1) — not the one
    // that comes first in the quotes table as written.
    auto out = interpret_expr(
        "(trades join quotes[order { ts asc }] on sym take first)[order { sym asc }];", tables);
    CHECK(col_i64(out, "px") == std::vector<std::int64_t>{11, 20});
}

TEST_CASE("join: take last reads the same order from the far end", "[join][take]") {
    auto tables = quotes_registry();
    auto out = interpret_expr(
        "(trades join quotes[order { ts asc }] on sym take last)[order { sym asc }];", tables);
    CHECK(col_i64(out, "px") == std::vector<std::int64_t>{10, 20});
}

TEST_CASE("join: reversing the order swaps first and last", "[join][take]") {
    // `last` is a convenience, not a separate concept: the order decides.
    auto tables = quotes_registry();
    auto desc = interpret_expr(
        "(trades join quotes[order { ts desc }] on sym take first)[order { sym asc }];", tables);
    CHECK(col_i64(desc, "px") == std::vector<std::int64_t>{10, 20});
}

TEST_CASE("join: the order can be stated once on a binding", "[join][take]") {
    // The claim travels with the value, so a filter in between keeps it and
    // nothing has to be repeated at the join.
    auto tables = quotes_registry();
    auto out = interpret_expr(R"(
let ordered = quotes[order { ts asc }];
let live = ordered[filter px > 0];
(trades join live on sym take first)[order { sym asc }];
)",
                              tables);
    CHECK(col_i64(out, "px") == std::vector<std::int64_t>{11, 20});
}

TEST_CASE("join: take first refuses a right input with no stated order", "[join][take]") {
    auto tables = quotes_registry();
    auto err = interpret_error("trades join quotes on sym take first;", tables);
    CHECK(err.find("state an order") != std::string::npos);
    CHECK(err.find("take any") != std::string::npos);
}

TEST_CASE("join: take first refuses an order that lost a later key", "[join][take]") {
    auto tables = quotes_registry();
    // Dropped, overwritten, and passed on by another join.
    for (const std::string right :
         {"quotes[order { sym, ts }][select { sym, px }]",
          "quotes[order { sym, ts }][update { ts = 0 }]",
          "(quotes[order { sym, ts }][select { sym, px }] semi join trades on sym)"}) {
        for (const std::string side : {"first", "last"}) {
            INFO(right << " take " << side);
            const std::string query = "trades join " + right + " on sym take " + side + ";";
            const auto err = interpret_error(query.c_str(), tables);
            CHECK(err.find("state an order") != std::string::npos);
            CHECK(err.find("dropped or overwritten") != std::string::npos);
        }
    }
    // Stating it again, even by the keys that are left, is enough.
    auto out = interpret_expr(
        "(trades join quotes[order { sym, ts }][select { sym, px }][order { sym }] on sym take "
        "first)[order { sym }];",
        tables);
    CHECK(col_i64(out, "px") == std::vector<std::int64_t>{11, 20});
}

TEST_CASE("join: take any needs no order and keeps one match", "[join][take]") {
    // Which one is unspecified, so this asserts only the row count and that the
    // surviving row is one of the two candidates.
    auto tables = quotes_registry();
    auto out = interpret_expr("(trades join quotes on sym take any)[order { sym asc }];", tables);
    REQUIRE(out.rows() == 2);
    const auto px = col_i64(out, "px");
    CHECK((px[0] == 10 || px[0] == 11));
    CHECK(px[1] == 20);
}

TEST_CASE("join: take any gives the same answer twice", "[join][take]") {
    // Unspecified but stable: the contract does not say which row, but the same
    // input rows must give the same output row, or no test over such a query
    // could exist.
    auto tables = quotes_registry();
    auto first = interpret_expr("(trades join quotes on sym take any)[order { sym asc }];", tables);
    auto again = interpret_expr("(trades join quotes on sym take any)[order { sym asc }];", tables);
    CHECK(col_i64(first, "px") == col_i64(again, "px"));
}

TEST_CASE("join: take leaves an unmatched row alone", "[join][take]") {
    // A left join's padding has no match to choose between, so it survives.
    auto tables = quotes_registry();
    auto out = interpret_expr(R"(
let extra = Table { sym = ["a", "b", "c"] };
(extra left join quotes[order { ts asc }] on sym take first)[order { sym asc }];
)",
                              tables);
    CHECK(out.rows() == 3);
}

TEST_CASE("join: expect still describes the matching, not what take kept", "[join][take]") {
    // `take first` would satisfy every `expect n:1` by construction if the
    // declaration were checked after the drop, so it is checked before.
    auto tables = quotes_registry();
    auto err = interpret_error("trades join quotes[order { ts asc }] on sym expect n:1 take first;",
                               tables);
    CHECK(err.find("expect n:1") != std::string::npos);
}

TEST_CASE("join: take is rejected where there is nothing to choose", "[join][take]") {
    CHECK(interpret_error_at_parse("lhs cross join rhs take first;").find("no keys") !=
          std::string::npos);
    CHECK(interpret_error_at_parse("lhs semi join rhs on k take first;").find("at most once") !=
          std::string::npos);
}

TEST_CASE("join: take takes only first, last or any", "[join][take]") {
    auto err = interpret_error_at_parse("lhs join rhs on k take some;");
    CHECK(err.find("'first', 'last' or 'any'") != std::string::npos);
}

TEST_CASE("join: a semi join that keeps no row still reports its columns", "[join][semi][schema]") {
    // A consumer builds its result from the chunks an operator hands it, so an
    // operator that filters every row away and then yields no chunk at all
    // reports a table with no COLUMNS rather than no ROWS. Downstream that is a
    // missing schema, not an empty answer: `sum(v)` failed with "column 'v' not
    // found in input" for a column the input plainly has. A plain filter that
    // keeps nothing has always reported its columns; so must these.
    const runtime::TableRegistry tables;

    SECTION("no key matches") {
        auto out = interpret_expr(R"(
let a = Table { k = [1, 2], v = [10, 20] };
let b = Table { k = [7, 8] };
(a semi join b on k)[select { n = count(), s = sum(v) }];
)",
                                  tables);
        REQUIRE(out.rows() == 1);
        CHECK(col_i64(out, "n") == std::vector<std::int64_t>{0});
        CHECK(col_i64(out, "s") == std::vector<std::int64_t>{0});  // sum of none
    }

    SECTION("the left side is already empty") {
        auto out = interpret_expr(R"(
let a = Table { k = [1, 2], v = [10, 20] };
let b = Table { k = [1, 2] };
(a[filter v > 999] semi join b on k)[select { n = count(), s = sum(v) }];
)",
                                  tables);
        REQUIRE(out.rows() == 1);
        CHECK(col_i64(out, "n") == std::vector<std::int64_t>{0});
    }

    SECTION("an anti join that removes everything") {
        auto out = interpret_expr(R"(
let a = Table { k = [1, 2], v = [10, 20] };
let b = Table { k = [1, 2] };
(a anti join b on k)[select { n = count(), s = sum(v) }];
)",
                                  tables);
        REQUIRE(out.rows() == 1);
        CHECK(col_i64(out, "n") == std::vector<std::int64_t>{0});
    }

    SECTION("the swapped path, whose right side is over the buffering threshold") {
        // Above 65536 right rows the operator buffers the left and filters it
        // from the other side -- a second place the last chunk can vanish.
        auto out = interpret_expr(R"(
let big = Table(70000)[update { k = 1 }];
let small = Table { k = [7, 8], v = [10, 20] };
(small semi join big on k)[select { n = count(), s = sum(v) }];
)",
                                  tables);
        REQUIRE(out.rows() == 1);
        CHECK(col_i64(out, "n") == std::vector<std::int64_t>{0});
    }

    SECTION("a surviving row is still passed through") {
        auto out = interpret_expr(R"(
let a = Table { k = [1, 2], v = [10, 20] };
let b = Table { k = [2] };
(a semi join b on k)[select { n = count(), s = sum(v) }];
)",
                                  tables);
        REQUIRE(out.rows() == 1);
        CHECK(col_i64(out, "n") == std::vector<std::int64_t>{1});
        CHECK(col_i64(out, "s") == std::vector<std::int64_t>{20});
    }
}

// The as-of join runs its sortedness checks, its time-only merge and its
// single-key factorise/bucket/merge across workers. Whatever the split, each
// left row must get the LAST right row (in row order) with the same key and a
// time at or before its own, or null -- the serial answer.
TEST_CASE("join: a parallel asof join gives the serial, row-order answer",
          "[join][asof][parallel]") {
    constexpr std::size_t kLeft = 12'000;
    constexpr std::size_t kRight = 40'000;
    Column<Timestamp> rts;
    Column<std::string> rsym;
    Column<std::int64_t> rkey;
    Column<std::int64_t> rrow;
    for (std::size_t i = 0; i < kRight; ++i) {
        rts.push_back(Timestamp{static_cast<std::int64_t>(i / 9) * 10});  // interleaved ties
        rsym.push_back("S" + std::to_string(i % 7));
        rkey.push_back(static_cast<std::int64_t>(i % 7));
        rrow.push_back(static_cast<std::int64_t>(i));
    }
    Column<Timestamp> lts;
    Column<std::string> lsym;
    Column<std::int64_t> lkey;
    for (std::size_t l = 0; l < kLeft; ++l) {
        // Starts before every right time; keys 7 and 8 never occur on the right.
        lts.push_back(Timestamp{(static_cast<std::int64_t>(l) * 50) - 300});
        lsym.push_back("S" + std::to_string(l % 9));
        lkey.push_back(static_cast<std::int64_t>(l % 9));
    }
    runtime::TableRegistry tables;
    {
        runtime::Table lhs;
        lhs.add_column("ts", lts);
        lhs.add_column("symbol", lsym);
        lhs.add_column("key", lkey);
        lhs.set_properties(runtime::TableProperties::time_frame("ts"));
        tables.emplace("lhs", std::move(lhs));
        // One right table per key shape, so no non-key column name is shared.
        const auto right = [&](const char* key_name, const auto* key_col) {
            runtime::Table rhs;
            rhs.add_column("ts", rts);
            if (key_col != nullptr) {
                rhs.add_column(key_name, *key_col);
            }
            rhs.add_column("rrow", rrow);
            rhs.set_properties(runtime::TableProperties::time_frame("ts"));
            return rhs;
        };
        tables.emplace("rhs_t", right("", static_cast<const Column<std::int64_t>*>(nullptr)));
        tables.emplace("rhs_s", right("symbol", &rsym));
        tables.emplace("rhs_k", right("key", &rkey));
    }
    // Reference: the last right row at or before each left time, per key
    // (key -1: time only).
    const auto expected = [&](std::size_t l, bool by_key) -> std::optional<std::int64_t> {
        std::optional<std::int64_t> best;
        for (std::size_t r = 0; r < kRight && rts[r].nanos <= lts[l].nanos; ++r) {
            if (!by_key || rkey[r] == lkey[l]) {
                best = static_cast<std::int64_t>(r);
            }
        }
        return best;
    };
    std::vector<std::optional<std::int64_t>> want_time(kLeft);
    std::vector<std::optional<std::int64_t>> want_key(kLeft);
    for (std::size_t l = 0; l < kLeft; ++l) {
        want_time[l] = expected(l, false);
        want_key[l] = expected(l, true);
    }

    runtime::ExecutionContext serial;
    serial.parallel_threads = 1;
    runtime::ExecutionContext parallel;
    parallel.parallel_threads = 4;
    parallel.parallel_min_rows = 0;
    const auto run = [&](const char* src, const runtime::ExecutionContext& exec) {
        auto parsed = parser::parse(src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        return runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
    };
    for (const auto& [src, by_key] : {std::pair{"lhs asof join rhs_t on ts;", false},
                                      std::pair{"lhs asof join rhs_s on {ts, symbol};", true},
                                      std::pair{"lhs asof join rhs_k on {ts, key};", true}}) {
        INFO(src);
        for (const auto* exec : {&serial, &parallel}) {
            auto out = run(src, *exec);
            REQUIRE(out.has_value());
            REQUIRE(out->rows() == kLeft);
            const auto* matched = out->find_entry("rrow");
            REQUIRE(matched != nullptr);
            const auto& values = std::get<Column<std::int64_t>>(*matched->column);
            const auto& want = by_key ? want_key : want_time;
            std::size_t wrong = 0;
            for (std::size_t l = 0; l < kLeft; ++l) {
                if (!want[l].has_value()) {
                    wrong += runtime::is_null(*matched, l) ? 0U : 1U;
                } else {
                    wrong += !runtime::is_null(*matched, l) && values[l] == *want[l] ? 0U : 1U;
                }
            }
            CHECK(wrong == 0);
        }
    }

    for (const auto& [src, by_key] :
         {std::pair{"lhs asof join rhs_t on ts ties all;", false},
          std::pair{"lhs asof join rhs_s on {ts, symbol} ties all;", true},
          std::pair{"lhs asof join rhs_k on {ts, key} ties all;", true}}) {
        INFO(src);
        for (const auto* exec : {&serial, &parallel}) {
            auto out = run(src, *exec);
            REQUIRE(out.has_value());
            CHECK(out->time_index() == std::optional<std::string>{"ts"});
            const auto* matched = out->find_entry("rrow");
            REQUIRE(matched != nullptr);
            const auto& values = std::get<Column<std::int64_t>>(*matched->column);
            const auto& want = by_key ? want_key : want_time;
            std::size_t row = 0;
            std::size_t wrong = 0;
            for (std::size_t l = 0; l < kLeft; ++l) {
                if (!want[l].has_value()) {
                    REQUIRE(row < out->rows());
                    wrong += runtime::is_null(*matched, row++) ? 0U : 1U;
                    continue;
                }
                const auto last = static_cast<std::size_t>(*want[l]);
                auto first = last;
                while (first > 0 && rts[first - 1] == rts[last]) {
                    --first;
                }
                for (auto r = first; r <= last; ++r) {
                    if (!by_key || rkey[r] == lkey[l]) {
                        REQUIRE(row < out->rows());
                        wrong +=
                            !runtime::is_null(*matched, row) && values[row] == rrow[r] ? 0U : 1U;
                        ++row;
                    }
                }
            }
            CHECK(wrong == 0);
            CHECK(row == out->rows());
        }
    }

    // One inversion, at a range boundary or not, is still unsorted: the join
    // refuses it, and as_timeframe sorts it. The join splits into equal ranges
    // (boundaries at multiples of kRight / 4 on four workers); as_timeframe's
    // check uses 64-aligned ones (multiples of 10048).
    for (const std::size_t at : {kRight / 4, kRight / 2, (3 * kRight) / 4, kRight - 1,
                                 std::size_t{10'048}, std::size_t{20'096}, std::size_t{30'144}}) {
        INFO(at);
        Column<Timestamp> bad = rts;
        bad[at] = Timestamp{bad[at - 1].nanos - 1};
        runtime::Table rhs;
        rhs.add_column("ts", bad);
        rhs.add_column("rrow", rrow);
        auto unsorted = rhs;
        unsorted.set_properties(runtime::TableProperties::time_frame("ts"));
        tables.insert_or_assign("bad", std::move(unsorted));
        tables.insert_or_assign("raw", std::move(rhs));
        auto refused = run("lhs asof join bad on ts;", parallel);
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().find("not sorted") != std::string::npos);
        auto promoted = run("as_timeframe(raw, \"ts\");", parallel);
        REQUIRE(promoted.has_value());
        const auto& ts = std::get<Column<Timestamp>>(*promoted->find("ts"));
        CHECK(std::ranges::is_sorted(ts, {}, &Timestamp::nanos));
    }
}

// `as_timeframe` directly under the right side of an as-of join does not sort
// when each key's rows ascend in time already. The rows and their order must be
// those of a right side sorted beforehand, whatever order it is stored in.
TEST_CASE("join: an asof join reads an unsorted right side as if sorted",
          "[join][asof][parallel]") {
    constexpr std::int64_t kKeys = 7;
    constexpr std::int64_t kPerKey = 1'200;
    constexpr auto kRows = static_cast<std::size_t>(kKeys * kPerKey);
    struct Row {
        std::int64_t key;
        std::int64_t time;
    };
    std::vector<Row> by_key;
    by_key.reserve(kRows);
    for (std::int64_t k = 0; k < kKeys; ++k) {
        for (std::int64_t i = 0; i < kPerKey; ++i) {
            by_key.push_back({.key = k, .time = (i / 3) * 10});  // ties within a key
        }
    }
    const auto table = [](const std::vector<Row>& rows, const std::string& side, bool null_key) {
        Column<Timestamp> ts;
        Column<std::int64_t> key;
        Column<std::string> symbol;
        Column<double> level;
        Column<std::int64_t> row;
        runtime::ValidityBitmap valid;
        for (std::size_t i = 0; i < rows.size(); ++i) {
            ts.push_back(Timestamp{rows[i].time});
            key.push_back(rows[i].key);
            symbol.push_back("S" + std::to_string(rows[i].key));
            level.push_back(rows[i].key == 3 ? std::numeric_limits<double>::quiet_NaN()
                                             : static_cast<double>(rows[i].key));
            row.push_back(static_cast<std::int64_t>(i));
            valid.push_back(i % 5 != 0);
        }
        runtime::Table out;
        out.add_column("ts", std::move(ts));
        if (null_key) {
            out.add_column(side + "key", std::move(key), std::move(valid));
        } else {
            out.add_column(side + "key", std::move(key));
        }
        out.add_column(side + "symbol", std::move(symbol));
        out.add_column(side + "level", std::move(level));
        out.add_column(side + "row", std::move(row));
        return out;
    };
    std::vector<Row> left;
    for (std::int64_t i = 0; i < 2'500; ++i) {
        left.push_back({.key = i % (kKeys + 1), .time = (i * 2) - 100});
    }

    // Each key ascending; one row out of place, at the end of a key, across the
    // boundary of four equal ranges, or in the last row; and shuffled.
    std::vector<std::pair<std::string, std::vector<Row>>> orders{{"by key", by_key}};
    for (const std::size_t at : {std::size_t{1'199}, kRows / 4, kRows / 2, kRows - 1}) {
        auto rows = by_key;
        rows[at].time = -50;
        orders.emplace_back("one row early at " + std::to_string(at), std::move(rows));
    }
    auto shuffled = by_key;
    for (std::size_t i = shuffled.size() - 1; i > 0; --i) {
        std::swap(shuffled[i], shuffled[(i * 7'919) % (i + 1)]);
    }
    orders.emplace_back("shuffled", std::move(shuffled));

    runtime::ExecutionContext serial;
    serial.parallel_threads = 1;
    runtime::ExecutionContext parallel;
    parallel.parallel_threads = 4;
    parallel.parallel_min_rows = 0;
    runtime::TableRegistry tables;
    const auto run = [&](const std::string& src, const runtime::ExecutionContext& exec) {
        auto parsed = parser::parse(src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        auto out = runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
        INFO((out.has_value() ? "" : out.error()));
        REQUIRE(out.has_value());
        return std::move(*out);
    };
    const auto column = [](const runtime::Table& t, const char* name) {
        const auto* entry = t.find_entry(name);
        REQUIRE(entry != nullptr);
        std::vector<std::optional<std::int64_t>> out;
        const auto& values = std::get<Column<std::int64_t>>(*entry->column);
        for (std::size_t r = 0; r < t.rows(); ++r) {
            out.push_back(runtime::is_null(*entry, r) ? std::nullopt : std::optional{values[r]});
        }
        return out;
    };
    for (const bool null_key : {false, true}) {
        tables.insert_or_assign("lraw", table(left, "l", null_key));
        tables.insert_or_assign("lhs", run("as_timeframe(lraw, \"ts\");", serial));
        for (const auto& [order, rows] : orders) {
            tables.insert_or_assign("raw", table(rows, "r", null_key));
            tables.insert_or_assign("sorted", run("as_timeframe(raw, \"ts\");", serial));
            for (const char* on :
                 {"ts", "{ts, lkey = rkey}", "{ts, lsymbol = rsymbol}", "{ts, llevel = rlevel}",
                  "{ts, lkey = rkey, lsymbol = rsymbol}", "{ts, lkey = rkey} nulls equal"}) {
                for (const char* direction : {"asof join", "forward asof join"}) {
                    for (const char* ties : {"", " ties all"}) {
                        const std::string on_text = on;
                        // `ties` goes before `nulls equal`.
                        const auto nulls = on_text.find(" nulls");
                        const auto clause =
                            on_text.substr(0, nulls) + ties +
                            (nulls == std::string::npos ? "" : on_text.substr(nulls));
                        const auto query = [&](const std::string& right) {
                            return "lhs " + std::string(direction) + " " + right + " on " + clause +
                                   ";";
                        };
                        INFO(order << ", " << null_key << ": " << query("raw"));
                        const auto want = run(query("sorted"), serial);
                        for (const auto* exec : {&serial, &parallel}) {
                            const auto got = run(query("as_timeframe(raw, \"ts\")"), *exec);
                            CHECK(column(got, "lrow") == column(want, "lrow"));
                            CHECK(column(got, "rrow") == column(want, "rrow"));
                            CHECK(got.time_index() == want.time_index());
                        }
                    }
                }
            }
        }
    }
}

// Under an `order` that restores the left rows, an as-of join reads an unsorted
// left side as it is stored, and matches Categorical keys through their
// dictionaries. Every answer must be the one over sides sorted beforehand,
// also where the `order` cannot restore the rows: a repeated or descending
// first key, a `head` in between, or a right column of the same name.
TEST_CASE("join: an asof join under an order reads an unsorted left side as if sorted",
          "[join][asof][parallel]") {
    struct Row {
        std::int64_t key;
        std::int64_t time;
    };
    const auto table = [](const std::vector<Row>& rows, const std::string& side,
                          std::int64_t first_entry) {
        Column<Timestamp> ts;
        Column<std::int64_t> key;
        Column<std::string> symbol;
        Column<Categorical>::codes_storage codes;
        std::vector<std::string> dict;
        for (std::int64_t k = 0; k < 9; ++k) {
            dict.push_back("S" + std::to_string((k + first_entry) % 9));
        }
        Column<std::int64_t> row;
        Column<std::int64_t> id;
        Column<std::int64_t> block;
        for (std::size_t i = 0; i < rows.size(); ++i) {
            ts.push_back(Timestamp{rows[i].time});
            key.push_back(rows[i].key);
            symbol.push_back("S" + std::to_string(rows[i].key));
            codes.push_back(
                static_cast<Column<Categorical>::code_type>((rows[i].key + 9 - first_entry) % 9));
            row.push_back(static_cast<std::int64_t>(i));
            // Both span keys, so that rows stored key by key are in this order
            // but not, among equals, in time order.
            id.push_back(static_cast<std::int64_t>(side == "l" ? i : i / 900));
            block.push_back(static_cast<std::int64_t>(i / 700));
        }
        runtime::Table out;
        out.add_column("ts", std::move(ts));
        out.add_column(side + "key", std::move(key));
        out.add_column(side + "symbol", std::move(symbol));
        out.add_column(side + "cat", Column<Categorical>(std::move(dict), std::move(codes)));
        out.add_column(side + "row", std::move(row));
        out.add_column("id", std::move(id));
        out.add_column(side + "block", std::move(block));
        return out;
    };
    // Keys 0-6 on the right and 1-8 on the left, so each side has some alone.
    const auto rows_by_key = [](std::int64_t from, std::int64_t to, std::int64_t per_key,
                                std::int64_t step) {
        std::vector<Row> rows;
        for (std::int64_t k = from; k < to; ++k) {
            for (std::int64_t i = 0; i < per_key; ++i) {
                rows.push_back({.key = k, .time = (i * step) - 40});
            }
        }
        return rows;
    };
    const auto shuffle = [](std::vector<Row> rows) {
        for (std::size_t i = rows.size() - 1; i > 0; --i) {
            std::swap(rows[i], rows[(i * 7'919) % (i + 1)]);
        }
        return rows;
    };
    const auto left_by_key = rows_by_key(1, 9, 300, 7);
    auto one_early = left_by_key;
    one_early[899].time = -50;
    auto by_time = left_by_key;
    std::ranges::stable_sort(by_time, {}, &Row::time);
    const std::vector<std::pair<std::string, std::vector<Row>>> lefts{
        {"by key", left_by_key},
        {"one row early", one_early},
        {"by time", by_time},
        {"shuffled", shuffle(left_by_key)}};
    auto tied = rows_by_key(0, 7, 400, 10);
    for (auto& row : tied) {
        row.time -= row.time % 30;
    }
    const std::vector<std::pair<std::string, std::vector<Row>>> rights{
        {"by key", rows_by_key(0, 7, 400, 5)},
        {"with ties", tied},
        {"shuffled", shuffle(rows_by_key(0, 7, 400, 5))}};

    runtime::ExecutionContext serial;
    serial.parallel_threads = 1;
    runtime::ExecutionContext parallel;
    parallel.parallel_threads = 4;
    parallel.parallel_min_rows = 0;
    runtime::TableRegistry tables;
    const auto run = [&](const std::string& src, const runtime::ExecutionContext& exec) {
        auto parsed = parser::parse(src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        auto out = runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
        INFO((out.has_value() ? "" : out.error()));
        REQUIRE(out.has_value());
        return std::move(*out);
    };
    const auto column = [](const runtime::Table& t, const char* name) {
        const auto* entry = t.find_entry(name);
        REQUIRE(entry != nullptr);
        std::vector<std::optional<std::int64_t>> out;
        const auto& values = std::get<Column<std::int64_t>>(*entry->column);
        for (std::size_t r = 0; r < t.rows(); ++r) {
            out.push_back(runtime::is_null(*entry, r) ? std::nullopt : std::optional{values[r]});
        }
        return out;
    };
    const auto ordering = [](const runtime::Table& t) {
        std::string out;
        if (const auto& keys = t.properties().ordering(); keys.has_value()) {
            for (const auto& key : *keys) {
                out += key.name + (key.ascending ? " asc " : " desc ");
            }
        }
        return out;
    };
    for (const auto& [left_name, left] : lefts) {
        tables.insert_or_assign("l", table(left, "l", 0));
        tables.insert_or_assign("lsorted", run("as_timeframe(l, \"ts\");", serial));
        for (const auto& [right_name, right] : rights) {
            tables.insert_or_assign("r", table(right, "r", 4));
            tables.insert_or_assign("rsorted", run("as_timeframe(r, \"ts\");", serial));
            for (const char* on : {"ts", "{ts, lkey = rkey}", "{ts, lsymbol = rsymbol}",
                                   "{ts, lcat = rcat}", "{ts, lkey = rkey, lsymbol = rsymbol}"}) {
                for (const char* ties : {"", " ties all"}) {
                    for (const char* rest :
                         {"[order { lrow asc, rrow asc }]", "[order lrow][select { lrow, rrow }]",
                          "[order { lblock asc, lrow asc }]", "[order lblock]", "[order id]",
                          "[order { lrow desc }]", "[head 50][order lrow]",
                          "[order { id asc, lrow asc, rrow asc }]", ""}) {
                        const auto query = [&](const std::string& l, const std::string& r) {
                            return "(" + l + " asof join " + r + " on " + on + ties +
                                   " suffix { \"_l\", \"\" })" + rest + ";";
                        };
                        INFO(left_name << ", " << right_name << ": " << query("l", "r"));
                        const auto want = run(query("lsorted", "rsorted"), serial);
                        for (const auto* exec : {&serial, &parallel}) {
                            const auto got = run(
                                query("as_timeframe(l, \"ts\")", "as_timeframe(r, \"ts\")"), *exec);
                            CHECK(column(got, "lrow") == column(want, "lrow"));
                            CHECK(column(got, "rrow") == column(want, "rrow"));
                            CHECK(got.time_index() == want.time_index());
                            // Rows found in order already claim the keys asked for;
                            // sorted ones also the time index, as the last key.
                            CHECK(ordering(want).starts_with(ordering(got)));
                            CHECK(ordering(got).empty() == ordering(want).empty());
                        }
                    }
                }
            }
        }
    }
}

// A unique build side probes in parallel by counting each range's matches and
// writing the pairs straight into place. The output -- rows and their order --
// must be the serial probe's, for hashed (Int64, String) and dictionary-resolved
// (Categorical against String) keys, with null and unmatched probe keys.
TEST_CASE("join: a parallel unique-key inner join gives the serial rows in order",
          "[join][parallel]") {
    constexpr std::size_t kLeft = 30'000;
    constexpr std::size_t kRight = 400;
    Column<std::int64_t> lk;
    Column<std::string> ls;
    Column<Categorical>::codes_storage lc;
    Column<std::int64_t> lrow;
    runtime::ValidityBitmap lk_valid(kLeft, true);
    std::vector<std::string> dict;
    for (std::size_t d = 0; d < 600; ++d) {
        dict.push_back("s" + std::to_string(d));  // s400..s599 never match
    }
    for (std::size_t i = 0; i < kLeft; ++i) {
        const auto key = static_cast<std::int64_t>((i * 37) % 600);
        lk.push_back(key);
        ls.push_back("s" + std::to_string(key));
        lc.push_back(static_cast<Column<Categorical>::code_type>(key));
        lrow.push_back(static_cast<std::int64_t>(i));
        if (i % 29 == 0) {
            lk_valid.set(i, false);
        }
    }
    Column<std::int64_t> rk;
    Column<std::string> rs;
    Column<double> rv;
    for (std::size_t r = 0; r < kRight; ++r) {
        rk.push_back(static_cast<std::int64_t>(r));
        rs.push_back("s" + std::to_string(r));
        rv.push_back(static_cast<double>(r) * 1.5);
    }
    runtime::TableRegistry tables;
    {
        runtime::Table l_int;
        l_int.add_column("k", lk, lk_valid);
        l_int.add_column("lrow", lrow);
        tables.emplace("l_int", std::move(l_int));
        runtime::Table l_cat;
        l_cat.add_column("s", Column<Categorical>(dict, std::move(lc)));
        l_cat.add_column("lrow", lrow);
        tables.emplace("l_cat", std::move(l_cat));
        runtime::Table l_str;
        l_str.add_column("s", ls);
        l_str.add_column("lrow", lrow);
        tables.emplace("l_str", std::move(l_str));
        runtime::Table r_int;
        r_int.add_column("k", rk);
        r_int.add_column("rv", rv);
        tables.emplace("r_int", std::move(r_int));
        runtime::Table r_str;
        r_str.add_column("s", rs);
        r_str.add_column("rv", rv);
        tables.emplace("r_str", std::move(r_str));
        Column<std::int64_t> rk2 = rk;
        Column<double> rv2 = rv;
        for (std::size_t r = 0; r < kRight; ++r) {
            rk2.push_back(rk[r]);
            rv2.push_back(rv[r] + 1000.0);
        }
        runtime::Table r_dup;
        r_dup.add_column("k", std::move(rk2));
        r_dup.add_column("rv", std::move(rv2));
        tables.emplace("r_dup", std::move(r_dup));
    }
    runtime::ExecutionContext serial;
    serial.parallel_threads = 1;
    runtime::ExecutionContext parallel;
    parallel.parallel_threads = 4;
    parallel.parallel_min_rows = 0;
    const auto run = [&](const char* src, const runtime::ExecutionContext& exec) {
        auto parsed = parser::parse(src);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        return runtime::interpret(*lowered.value(), tables, nullptr, nullptr, nullptr, exec);
    };
    for (const char* src : {"l_int join r_int on k;", "l_cat join r_str on s;",
                            "l_str join r_str on s;", "l_int join r_dup on k;"}) {
        INFO(src);
        auto one = run(src, serial);
        auto four = run(src, parallel);
        REQUIRE(one.has_value());
        REQUIRE(four.has_value());
        if (auto mismatch = runtime::compare_tables(*one, *four); mismatch.has_value()) {
            FAIL(mismatch->message());
        }
    }
    // By hand for the unique Int64 join: left rows in order, keys < 400 and
    // non-null, each with its key's right value.
    auto out = run("l_int join r_int on k;", parallel);
    REQUIRE(out.has_value());
    std::vector<std::int64_t> want_rows;
    for (std::size_t i = 0; i < kLeft; ++i) {
        if (lk_valid[i] && lk[i] < static_cast<std::int64_t>(kRight)) {
            want_rows.push_back(static_cast<std::int64_t>(i));
        }
    }
    CHECK(col_i64(*out, "lrow") == want_rows);
    const auto& got_v = std::get<Column<double>>(*out->find("rv"));
    std::size_t wrong = 0;
    for (std::size_t j = 0; j < want_rows.size(); ++j) {
        wrong += got_v[j] == static_cast<double>(lk[static_cast<std::size_t>(want_rows[j])]) * 1.5
                     ? 0U
                     : 1U;
    }
    CHECK(wrong == 0);
}

TEST_CASE("outer join unique-right slots match the general nullable-key path",
          "[join][outer][parallel]") {
    constexpr std::size_t left_rows = 30'000;
    constexpr std::size_t right_rows = 300;
    Column<std::int64_t> lk, lv, rk, rv;
    runtime::ValidityBitmap lv_valid(left_rows, true), rv_valid(right_rows, true);
    for (std::size_t i = 0; i < left_rows; ++i) {
        lk.push_back(static_cast<std::int64_t>((i * 37) % 500) - 250);
        lv.push_back(static_cast<std::int64_t>(i));
        lv_valid.set(i, i % 31 != 0);
    }
    for (std::size_t i = 0; i < right_rows; ++i) {
        rk.push_back(static_cast<std::int64_t>(i * 2 + 1));
        rv.push_back(static_cast<std::int64_t>(i * 5));
        rv_valid.set(i, i % 13 != 0);
    }
    runtime::Table left, right, general_right;
    left.add_column("k", lk);
    left.add_column("lv", lv, lv_valid);
    right.add_column("k", rk);
    right.add_column("rv", rv, rv_valid);
    // Identical key values with an all-valid bitmap force the general
    // null-aware hash path, independently of the unique Int64 specialization.
    general_right.add_column("k", rk, runtime::ValidityBitmap(right_rows, true));
    general_right.add_column("rv", rv, rv_valid);
    runtime::TableRegistry tables{{"l", left}, {"r", right}, {"g", general_right}};
    auto parsed = parser::parse("l outer join g on k;");
    REQUIRE(parsed.has_value());
    auto general = parser::lower(*parsed);
    REQUIRE(general.has_value());
    runtime::ExecutionContext serial;
    serial.parallel_threads = 1;
    auto expected = runtime::interpret(**general, tables, nullptr, nullptr, nullptr, serial);
    REQUIRE(expected.has_value());
    CHECK(expected->rows() == left_rows + 175);
    parsed = parser::parse("l outer join r on k;");
    REQUIRE(parsed.has_value());
    auto specialized = parser::lower(*parsed);
    REQUIRE(specialized.has_value());
    runtime::ParallelPipelineStats stats;
    runtime::ExecutionContext parallel;
    parallel.parallel_threads = 4;
    parallel.parallel_stats = &stats;
    for (const auto* exec : {&serial, &parallel}) {
        auto actual = runtime::interpret(**specialized, tables, nullptr, nullptr, nullptr, *exec);
        REQUIRE(actual.has_value());
        if (auto mismatch = runtime::compare_tables(*expected, *actual)) {
            FAIL(mismatch->message());
        }
    }
    CHECK(stats.parallel_probes.load() > 0);
}

TEST_CASE("semi and anti join match categorical keys whose dictionaries differ",
          "[join][semi][anti]") {
    // Built apart, the two key columns get their own dictionaries; the right
    // one also lists its values in another order.
    Column<Categorical> left_key;
    for (const char* v : {"a", "b", "c", "a", "d", "b"}) {
        left_key.push_back(v);
    }
    Column<Categorical> right_key;
    for (const char* v : {"b", "a", "b"}) {
        right_key.push_back(v);
    }
    runtime::TableRegistry registry;
    {
        runtime::Table left;
        left.add_column("k", left_key);
        left.add_column("i", Column<std::int64_t>{0, 1, 2, 3, 4, 5});
        registry.emplace("l", std::move(left));
        runtime::Table right;
        right.add_column("k", right_key);
        registry.emplace("r", std::move(right));
    }
    const auto rows_of = [&](const char* query) {
        const auto out = interpret_expr(query, registry);
        const auto& ids = std::get<Column<std::int64_t>>(*out.find("i"));
        return std::vector<std::int64_t>(ids.begin(), ids.end());
    };
    CHECK(rows_of("l semi join r on k;") == std::vector<std::int64_t>{0, 1, 3, 5});
    CHECK(rows_of("l anti join r on k;") == std::vector<std::int64_t>{2, 4});
}

TEST_CASE("categorical semi and anti joins never match nulls across dictionaries",
          "[join][semi][anti][null][categorical]") {
    for (const std::size_t rows : {65U, 300001U}) {
        Column<Categorical> keys;
        Column<std::int64_t> ids;
        runtime::ValidityBitmap valid(rows, true);
        for (std::size_t row = 0; row < rows; ++row) {
            keys.push_back(row % 3 == 0 ? "a" : row % 3 == 1 ? "b" : "c");
            ids.push_back(static_cast<std::int64_t>(row));
            valid.set(row, row % 29 != 0);
        }
        Column<Categorical> right_keys;
        for (const char* key : {"b", "a", "b"})
            right_keys.push_back(key);
        runtime::Table left, right;
        left.add_column("k", std::move(keys), valid);
        left.add_column("id", std::move(ids));
        right.add_column("k", std::move(right_keys), std::vector<bool>{false, true, false});
        runtime::TableRegistry registry{{"l", std::move(left)}, {"r", std::move(right)}};
        for (const std::size_t cores : {1U, 4U}) {
            runtime::ExecutionContext exec;
            exec.parallel_threads = cores;
            for (const char* kind : {"semi", "anti"}) {
                CAPTURE(rows, cores, kind);
                auto parsed = parser::parse(std::string("l ") + kind + " join r on k;");
                REQUIRE(parsed.has_value());
                auto plan = parser::lower(*parsed);
                REQUIRE(plan.has_value());
                auto actual = runtime::interpret(**plan, registry, nullptr, nullptr, nullptr, exec);
                REQUIRE(actual.has_value());
                const auto& output = std::get<Column<std::int64_t>>(*actual->find("id"));
                std::size_t kept = 0;
                for (std::size_t row = 0; row < rows; ++row) {
                    const bool match = valid[row] && row % 3 == 0;
                    if (match != (std::string_view(kind) == "semi"))
                        continue;
                    REQUIRE(kept < actual->rows());
                    REQUIRE(output[kept] == static_cast<std::int64_t>(row));
                    CHECK(runtime::is_null(*actual->find_entry("k"), kept) == !valid[row]);
                    ++kept;
                }
                CHECK(actual->rows() == kept);
            }
        }
    }
}

TEST_CASE("semi and anti join: a parallel probe keeps exactly the matching rows",
          "[join][semi][anti][parallel]") {
    // Past the operator's parallel floor (1 << 18 rows), so the morsel path
    // runs, and not a multiple of 64, so the last keep word is ragged.
    constexpr std::size_t kRows = 300'001;
    constexpr std::size_t kKeys = 50;
    Column<std::int64_t> ikey;
    Column<std::string> skey;
    Column<std::string> name;
    Column<bool> flag;
    Column<double> value;
    runtime::ValidityBitmap value_valid(kRows, true);
    for (std::size_t i = 0; i < kRows; ++i) {
        const std::size_t k = (i * 7919) % kKeys;
        ikey.push_back(static_cast<std::int64_t>(k));
        skey.push_back("k" + std::to_string(k));
        name.push_back(std::string(1 + (i % 5), static_cast<char>('a' + (i % 26))));
        flag.push_back(i % 3 == 0);
        value.push_back(static_cast<double>(i) * 0.5);
        if (i % 13 == 0) {
            value_valid.set(i, false);
        }
    }
    // Every third key is on the right; its strings come in a different order,
    // so a categorical key gets its own dictionary there.
    Column<std::int64_t> right_ikey;
    Column<std::string> right_skey;
    for (std::size_t k = kKeys; k-- > 0;) {
        if (k % 3 == 0) {
            right_ikey.push_back(static_cast<std::int64_t>(k));
            right_skey.push_back("k" + std::to_string(k));
        }
    }
    const auto categorical = [](const Column<std::string>& strings) {
        Column<Categorical> out;
        for (std::size_t i = 0; i < strings.size(); ++i) {
            out.push_back(strings[i]);
        }
        return out;
    };
    runtime::TableRegistry registry;
    {
        runtime::Table left;
        left.add_column("ik", ikey);
        left.add_column("sk", skey);
        left.add_column("ck", categorical(skey));
        left.add_column("name", name);
        left.add_column("flag", flag);
        left.add_column("value", value, value_valid);
        registry.emplace("l", std::move(left));
        runtime::Table right;
        right.add_column("ik", right_ikey);
        right.add_column("sk", right_skey);
        right.add_column("ck", categorical(right_skey));
        registry.emplace("r", std::move(right));
    }

    runtime::ExecutionContext serial;
    serial.parallel_threads = 1;
    runtime::ExecutionContext parallel;
    parallel.parallel_threads = 4;
    for (const char* key : {"ik", "sk", "ck"}) {
        for (const char* kind : {"semi", "anti"}) {
            const bool keep_matches = std::string_view(kind) == "semi";
            std::vector<std::size_t> expected;
            for (std::size_t i = 0; i < kRows; ++i) {
                if ((((i * 7919) % kKeys) % 3 == 0) == keep_matches) {
                    expected.push_back(i);
                }
            }
            const std::string query = std::string("l ") + kind + " join r on " + key + ";";
            for (const auto* exec : {&serial, &parallel}) {
                INFO(query << (exec == &serial ? " serial" : " parallel"));
                auto parsed = parser::parse(query);
                REQUIRE(parsed.has_value());
                auto lowered = parser::lower(*parsed);
                REQUIRE(lowered.has_value());
                auto out = runtime::interpret(*lowered.value(), registry, nullptr, nullptr, nullptr,
                                              *exec);
                REQUIRE(out.has_value());
                REQUIRE(out->rows() == expected.size());
                const auto& got_ik = std::get<Column<std::int64_t>>(*out->find("ik"));
                const auto& got_name = std::get<Column<std::string>>(*out->find("name"));
                const auto& got_flag = std::get<Column<bool>>(*out->find("flag"));
                const auto* got_value = out->find_entry("value");
                REQUIRE(got_value != nullptr);
                const auto& values = std::get<Column<double>>(*got_value->column);
                std::size_t wrong = 0;
                for (std::size_t j = 0; j < expected.size(); ++j) {
                    const std::size_t i = expected[j];
                    const bool null = runtime::is_null(*got_value, j);
                    wrong += got_ik[j] != ikey[i] || got_name[j] != name[i] ||
                                     got_flag[j] != flag[i] || null != !value_valid[i] ||
                                     (!null && values[j] != value[i])
                                 ? 1U
                                 : 0U;
                }
                CHECK(wrong == 0);
            }
        }
    }
}

TEST_CASE("integer key joins agree with the general path on dense, sparse and compact keys",
          "[join][int][compact]") {
    // The single-Int key path probes a direct-address gid table when the build
    // keys fill their range, a hash map otherwise, and reads a compact Int32
    // probe key at its own width. Keys with an all-valid bitmap take the
    // general null-aware path instead, an independent oracle for every shape:
    // keys below and above the dense range, negatives, sparse keys, duplicate
    // build keys, a build on the left, and compact storage on either side.
    struct Shape {
        const char* name;
        std::size_t left_rows;
        std::size_t right_rows;
        std::int64_t right_scale;  // right key i -> (i % distinct) * scale - offset
        std::size_t right_distinct;
    };
    const std::vector<Shape> shapes{
        {.name = "dense unique",
         .left_rows = 20'000,
         .right_rows = 1'000,
         .right_scale = 1,
         .right_distinct = 1'000},
        {.name = "sparse unique",
         .left_rows = 20'000,
         .right_rows = 1'000,
         .right_scale = 1'000'003,
         .right_distinct = 1'000},
        {.name = "dense duplicates",
         .left_rows = 20'000,
         .right_rows = 3'000,
         .right_scale = 1,
         .right_distinct = 1'000},
        {.name = "build left",
         .left_rows = 500,
         .right_rows = 20'000,
         .right_scale = 1,
         .right_distinct = 1'200},
    };
    const auto keys_of = [](std::size_t rows, auto key_at, bool compact) {
        if (compact) {
            ::ibex::detail::NoInitVector<std::int32_t> narrow(rows);
            for (std::size_t i = 0; i < rows; ++i) {
                narrow[i] = static_cast<std::int32_t>(key_at(i));
            }
            return Column<std::int64_t>::from_compact_int32(std::move(narrow));
        }
        Column<std::int64_t> wide;
        for (std::size_t i = 0; i < rows; ++i) {
            wide.push_back(key_at(i));
        }
        return wide;
    };
    for (const auto& shape : shapes) {
        const std::int64_t offset = 50;
        const auto right_key = [&](std::size_t i) {
            return (static_cast<std::int64_t>(i % shape.right_distinct) * shape.right_scale) -
                   offset;
        };
        // Left keys reach below and above the right's range, and every right
        // key, so matched and unmatched rows both occur.
        const auto left_key = [&](std::size_t i) {
            const auto span = static_cast<std::int64_t>(shape.right_distinct) + 120;
            return ((static_cast<std::int64_t>((i * 7919) % static_cast<std::size_t>(span)) - 60) *
                    shape.right_scale) -
                   offset;
        };
        Column<std::int64_t> lv;
        Column<std::int64_t> rv;
        for (std::size_t i = 0; i < shape.left_rows; ++i) {
            lv.push_back(static_cast<std::int64_t>(i));
        }
        for (std::size_t i = 0; i < shape.right_rows; ++i) {
            rv.push_back(static_cast<std::int64_t>(i * 3));
        }
        for (const bool compact_left : {false, true}) {
            for (const bool compact_right : {false, true}) {
                runtime::Table left;
                runtime::Table right;
                runtime::Table general_left;
                left.add_column("k", keys_of(shape.left_rows, left_key, compact_left));
                left.add_column("lv", lv);
                right.add_column("k", keys_of(shape.right_rows, right_key, compact_right));
                right.add_column("rv", rv);
                general_left.add_column("k", keys_of(shape.left_rows, left_key, false),
                                        runtime::ValidityBitmap(shape.left_rows, true));
                general_left.add_column("lv", lv);
                runtime::TableRegistry tables{{"l", left}, {"r", right}, {"g", general_left}};
                for (const std::string kind : {"left join", "outer join", "right join"}) {
                    INFO(shape.name << " " << kind << " compact_left=" << compact_left
                                    << " compact_right=" << compact_right);
                    const auto run = [&](const std::string& lhs) {
                        std::string source = lhs;
                        source += " ";
                        source += kind;
                        source += " r on k;";
                        auto parsed = parser::parse(source);
                        REQUIRE(parsed.has_value());
                        auto lowered = parser::lower(*parsed);
                        REQUIRE(lowered.has_value());
                        runtime::ExecutionContext exec;
                        exec.parallel_threads = 4;
                        auto out =
                            runtime::interpret(**lowered, tables, nullptr, nullptr, nullptr, exec);
                        REQUIRE(out.has_value());
                        return std::move(*out);
                    };
                    const auto expected = run("g");
                    const auto actual = run("l");
                    // Cell values and null flags; how validity is stored
                    // (the oracle's key always carries a bitmap) is not
                    // part of the answer.
                    const auto cells = [](const runtime::Table& t) {
                        std::vector<std::optional<std::int64_t>> out;
                        for (const std::string name : {"k", "lv", "rv"}) {
                            const auto* entry = t.find_entry(name);
                            REQUIRE(entry != nullptr);
                            const auto& values = std::get<Column<std::int64_t>>(*entry->column);
                            for (std::size_t row = 0; row < t.rows(); ++row) {
                                out.push_back(runtime::is_null(*entry, row)
                                                  ? std::nullopt
                                                  : std::optional<std::int64_t>{values[row]});
                            }
                        }
                        return out;
                    };
                    CHECK(actual.rows() == expected.rows());
                    CHECK(cells(actual) == cells(expected));
                }
            }
        }
    }
}

namespace {

/// Sets `IBEX_CHUNK_ROWS` for a scope ("" = whole-table sources).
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

/// Every output row rendered (a null cell as `<null>`), sorted: the rows a join
/// produced as a multiset, since row order is outside the join contract.
auto sorted_rows(const runtime::Table& t) -> std::vector<std::string> {
    std::vector<std::string> rows(t.rows());
    for (const auto& entry : t.columns) {
        for (std::size_t r = 0; r < t.rows(); ++r) {
            rows[r] += runtime::is_null(entry, r) ? "<null>" : runtime::format_cell(entry, r);
            rows[r] += '|';
        }
    }
    std::ranges::sort(rows);
    return rows;
}

/// One left join case: the inputs and a name.
struct LeftJoinCase {
    std::string name;
    runtime::Table left;
    runtime::Table right;
};

/// Int keys: `left_key(i)` / `right_key(i)`, every `left_null`-th left key and
/// every 17th right key null (0 = none), a payload on each side, every 13th
/// right one null.
template <typename LeftKey, typename RightKey>
auto int_case(std::string name, std::size_t left_rows, std::size_t right_rows, LeftKey left_key,
              RightKey right_key, std::size_t left_null, bool compact) -> LeftJoinCase {
    const auto keys = [&](std::size_t rows, const auto& key_at) {
        if (compact) {
            ::ibex::detail::NoInitVector<std::int32_t> narrow(rows);
            for (std::size_t i = 0; i < rows; ++i) {
                narrow[i] = static_cast<std::int32_t>(key_at(i));
            }
            return Column<std::int64_t>::from_compact_int32(std::move(narrow));
        }
        Column<std::int64_t> wide;
        for (std::size_t i = 0; i < rows; ++i) {
            wide.push_back(key_at(i));
        }
        return wide;
    };
    LeftJoinCase c{.name = std::move(name), .left = {}, .right = {}};
    runtime::ValidityBitmap lvalid(left_rows, true);
    Column<std::int64_t> lv;
    for (std::size_t i = 0; i < left_rows; ++i) {
        lv.push_back(static_cast<std::int64_t>(i));
        if (left_null != 0 && i % left_null == 3) {
            lvalid.set(i, false);
        }
    }
    runtime::ValidityBitmap rkvalid(right_rows, true);
    runtime::ValidityBitmap rvvalid(right_rows, true);
    Column<std::int64_t> rv;
    for (std::size_t i = 0; i < right_rows; ++i) {
        rv.push_back(static_cast<std::int64_t>(i * 10));
        if (i % 17 == 5) {
            rkvalid.set(i, false);
        }
        if (i % 13 == 2) {
            rvvalid.set(i, false);
        }
    }
    if (left_null != 0) {
        c.left.add_column("k", keys(left_rows, left_key), lvalid);
    } else {
        c.left.add_column("k", keys(left_rows, left_key));
    }
    c.left.add_column("v", lv);
    c.right.add_column("k", keys(right_rows, right_key), rkvalid);
    c.right.add_column("rv", rv, rvvalid);
    return c;
}

}  // namespace

TEST_CASE("streaming left join agrees with the materialized left join", "[join][left][stream]") {
    // The streamed left join (`JoinBranch::SingleKeyLeft`) against
    // `join_tables`, the materialized join, on the same inputs: the same rows
    // and names, for every probe path -- unique and duplicate build keys, dense
    // and hashed Int, compact keys, String, Categorical with a different
    // dictionary per side, Double, Date; null keys on either side, a null right
    // payload, empty and all-unmatched inputs, a right
    // side past the small-right threshold (drained left) and a left smaller
    // than such a right (the materialized fallback); whole and chunked left
    // input, serial and parallel.
    std::vector<LeftJoinCase> cases;
    const auto mod = [](std::size_t m, std::int64_t shift) {
        return
            [m, shift](std::size_t i) { return static_cast<std::int64_t>((i * 7919) % m) + shift; };
    };
    const auto iota = [](std::int64_t scale) {
        return [scale](std::size_t i) { return static_cast<std::int64_t>(i) * scale; };
    };
    cases.push_back(int_case("dense unique", 40'000, 1'000, mod(1'200, -50), iota(1), 97, false));
    cases.push_back(int_case(
        "sparse unique", 40'000, 1'000,
        [](std::size_t i) { return static_cast<std::int64_t>((i * 7919) % 1'200) * 1'000'003; },
        iota(1'000'003), 97, false));
    cases.push_back(int_case(
        "duplicates", 40'000, 1'000, mod(500, 0),
        [](std::size_t i) { return static_cast<std::int64_t>(i % 400); }, 0, false));
    cases.push_back(int_case("compact", 40'000, 1'000, mod(1'200, -50), iota(1), 97, true));
    cases.push_back(
        int_case("big right drained", 150'000, 70'000, mod(90'000, 0), iota(1), 0, false));
    cases.push_back(
        int_case("small left fallback", 1'000, 70'000, mod(90'000, 0), iota(1), 31, false));
    cases.push_back(int_case("all unmatched", 20'000, 500, mod(1'000, 5'000), iota(1), 0, false));
    cases.push_back(int_case("empty left", 0, 500, mod(10, 0), iota(1), 0, false));
    cases.push_back(int_case("empty right", 20'000, 0, mod(10, 0), iota(1), 0, false));
    {
        // String left, String right; Categorical left over its own dictionary.
        LeftJoinCase strings{.name = "string", .left = {}, .right = {}};
        LeftJoinCase cats{.name = "categorical", .left = {}, .right = {}};
        Column<std::string> ls;
        Column<std::int64_t> lv;
        Column<Categorical>::codes_storage codes;
        std::vector<std::string> left_dict;
        left_dict.reserve(700);
        for (std::size_t d = 0; d < 700; ++d) {
            left_dict.push_back("s" + std::to_string(699 - d));
        }
        for (std::size_t i = 0; i < 30'000; ++i) {
            const std::size_t code = (i * 31) % 700;
            ls.push_back(left_dict[code]);
            codes.push_back(static_cast<Column<Categorical>::code_type>(code));
            lv.push_back(static_cast<std::int64_t>(i));
        }
        Column<std::string> rs;
        Column<std::int64_t> rv;
        std::vector<std::string> right_dict;
        Column<Categorical>::codes_storage rcodes;
        for (std::size_t r = 0; r < 600; ++r) {
            rs.push_back("s" + std::to_string(r % 500));  // s0..s499, duplicated
            right_dict.push_back("s" + std::to_string(r));
            rcodes.push_back(static_cast<Column<Categorical>::code_type>(r % 500));
            rv.push_back(static_cast<std::int64_t>(r));
        }
        strings.left.add_column("k", ls);
        strings.left.add_column("lv", lv);
        strings.right.add_column("k", rs);
        strings.right.add_column("rv", rv);
        cats.left.add_column("k", Column<Categorical>(left_dict, std::move(codes)));
        cats.left.add_column("lv", lv);
        cats.right.add_column("k", Column<Categorical>(right_dict, std::move(rcodes)));
        cats.right.add_column("rv", rv);
        cases.push_back(std::move(strings));
        cases.push_back(std::move(cats));
    }
    {
        LeftJoinCase doubles{.name = "double", .left = {}, .right = {}};
        LeftJoinCase dates{.name = "date", .left = {}, .right = {}};
        Column<double> ld;
        Column<Date> lt;
        Column<std::int64_t> lv;
        for (std::size_t i = 0; i < 25'000; ++i) {
            const auto key = static_cast<std::int32_t>((i * 13) % 900);
            ld.push_back(static_cast<double>(key) * 0.5);
            lt.push_back(Date{.days = key});
            lv.push_back(static_cast<std::int64_t>(i));
        }
        Column<double> rd;
        Column<Date> rt;
        Column<std::int64_t> rv;
        for (std::size_t r = 0; r < 700; ++r) {
            rd.push_back(static_cast<double>(r) * 0.5);
            rt.push_back(Date{.days = static_cast<std::int32_t>(r)});
            rv.push_back(static_cast<std::int64_t>(r));
        }
        doubles.left.add_column("k", ld);
        doubles.left.add_column("lv", lv);
        doubles.right.add_column("k", rd);
        doubles.right.add_column("rv", rv);
        dates.left.add_column("k", lt);
        dates.left.add_column("lv", lv);
        dates.right.add_column("k", rt);
        dates.right.add_column("rv", rv);
        cases.push_back(std::move(doubles));
        cases.push_back(std::move(dates));
    }

    auto parsed = parser::parse("l left join r on k;");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    for (const auto& c : cases) {
        INFO(c.name);
        auto expected = runtime::join_tables(c.left, c.right, ir::JoinKind::Left, {"k"});
        if (!expected.has_value()) {
            FAIL(expected.error());
        }
        const auto want = sorted_rows(*expected);
        const runtime::TableRegistry tables{{"l", c.left}, {"r", c.right}};
        REQUIRE(runtime::physical::plan_physical(**lowered, tables, nullptr).join.branch ==
                runtime::physical::JoinBranch::SingleKeyLeft);
        for (const char* grain : {"", "777"}) {
            const ChunkGrainGuard chunks(grain);
            for (const std::size_t threads : {std::size_t{1}, std::size_t{4}}) {
                INFO(c.name << " grain=" << grain << " threads=" << threads);
                runtime::ExecutionContext exec;
                exec.parallel_threads = threads;
                const auto fallbacks =
                    runtime::physical::physical_fallbacks_for(ir::NodeKind::Join);
                auto actual =
                    runtime::interpret(**lowered, tables, nullptr, nullptr, nullptr, exec);
                REQUIRE(actual.has_value());
                // Streamed: the join never reached the materialized fallback node.
                CHECK(runtime::physical::physical_fallbacks_for(ir::NodeKind::Join) == fallbacks);
                CHECK(column_names(*actual) == column_names(*expected));
                CHECK(actual->rows() == expected->rows());
                CHECK(sorted_rows(*actual) == want);
            }
        }
    }
}

TEST_CASE("JoinKeyBitmap::count_range counts the keys present in an interval",
          "[join][stream_filter]") {
    // Against a brute-force count, over intervals inside one word, across
    // words, at the bitmap's ends, clamped from outside it, and empty.
    runtime::JoinKeyBitmap bitmap(-70, 200);
    std::vector<bool> present(271, false);
    for (std::int64_t k = -70; k <= 200; ++k) {
        if ((k * 7 + 3) % 5 < 2 || k == -70 || k == 200) {
            bitmap.insert(k);
            present[static_cast<std::size_t>(k + 70)] = true;
        }
    }
    const auto brute = [&](std::int64_t lo, std::int64_t hi) {
        std::size_t n = 0;
        for (std::int64_t k = std::max<std::int64_t>(lo, -70); k <= std::min<std::int64_t>(hi, 200);
             ++k) {
            n += present[static_cast<std::size_t>(k + 70)] ? 1U : 0U;
        }
        return n;
    };
    for (std::int64_t lo = -100; lo <= 230; lo += 7) {
        for (std::int64_t hi = lo - 3; hi <= 230; hi += 11) {
            INFO("lo=" << lo << " hi=" << hi);
            CHECK(bitmap.count_range(lo, hi) == brute(lo, hi));
        }
    }
    CHECK(bitmap.count_range(-70, 200) == bitmap.count());
    CHECK(bitmap.count_range(-70, -70) == 1);
    CHECK(bitmap.count_range(200, 200) == 1);
    CHECK(bitmap.count_range(201, 1000) == 0);
    CHECK(bitmap.count_range(-1000, -71) == 0);
}
