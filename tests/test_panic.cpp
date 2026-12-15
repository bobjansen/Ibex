// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// `panic("message")` (SPEC.md Section 2.7): fails the query when a row reaches
// it, and only then.

#include <ibex/core/column.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/nullability.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/lexer.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <expected>
#include <string>
#include <utility>
#include <vector>

#include "interpreter_internal.hpp"

using namespace ibex;

namespace {

// Parse, lower (with the optimizer's rewrites) and interpret a script whose
// last statement is the result.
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

auto int_column(const runtime::Table& table, const std::string& name) -> std::vector<std::int64_t> {
    const auto& column = std::get<Column<std::int64_t>>(*table.find(name));
    return {column.begin(), column.end()};
}

auto panic_expr(std::string message) -> ir::Expr {
    ir::CallExpr call{.callee = "panic", .args = {}, .named_args = {}};
    call.args.push_back(
        ir::make_expr_ptr(ir::Expr{.node = ir::Literal{.value = std::move(message)}}));
    return ir::Expr{.node = std::move(call)};
}

auto column(std::string name) -> ir::ExprPtr {
    return ir::make_expr_ptr(ir::Expr{.node = ir::ColumnRef{.name = std::move(name)}});
}

constexpr const char* kTable = "let t = Table { x = [1, 2, 3], y = [10, 0, 5] };\n";

}  // namespace

TEST_CASE("panic is a reserved word", "[panic][lexer]") {
    const auto tokens = parser::tokenize("panic");
    REQUIRE(tokens.size() == 2);
    CHECK(tokens[0].kind == parser::TokenKind::KeywordPanic);

    auto binding = parser::parse("let panic = 1;");
    CHECK_FALSE(binding.has_value());
}

TEST_CASE("panic takes one string literal", "[panic][parser]") {
    CHECK(parser::parse("let t = Table { x = [1] }; t[update { y = case { x > 0 => 1, "
                        "else => panic(\"m\") } }];")
              .has_value());
    for (const char* source : {"let t = Table { x = [1] }; t[update { y = case { x > 0 => 1, "
                               "else => panic(x) } }];",
                               "let t = Table { x = [1] }; t[update { y = case { x > 0 => 1, "
                               "else => panic() } }];",
                               "let t = Table { x = [1] }; t[update { y = case { x > 0 => 1, "
                               "else => panic } }];"}) {
        INFO(source);
        CHECK_FALSE(parser::parse(source).has_value());
    }
}

TEST_CASE("a panic arm fails the query only when a row takes it", "[panic][runtime]") {
    auto untaken = run(std::string(kTable) +
                       "t[update { r = case { y == 0 => 0, x > 100 => panic(\"never\"), "
                       "else => x } }];");
    REQUIRE(untaken.has_value());
    CHECK(int_column(*untaken, "r") == std::vector<std::int64_t>{1, 0, 3});

    auto taken = run(std::string(kTable) +
                     "t[update { r = case { y == 0 => panic(\"zero divisor\"), else => x } }];");
    REQUIRE_FALSE(taken.has_value());
    CHECK(taken.error() == "panic: zero divisor");

    // The else arm too.
    auto in_else = run(std::string(kTable) +
                       "t[update { r = case { x < 3 => x, else => panic(\"x is 3\") } }];");
    REQUIRE_FALSE(in_else.has_value());
    CHECK(in_else.error() == "panic: x is 3");
}

TEST_CASE("an empty input never panics", "[panic][runtime]") {
    auto empty = run(std::string(kTable) +
                     "let e = t[filter x > 100];\n"
                     "e[update { r = case { x > 0 => panic(\"no rows\"), else => x } }];");
    REQUIRE(empty.has_value());
    CHECK(empty->rows() == 0);
}

TEST_CASE("coalesce reaches a trailing panic only for rows null in every argument",
          "[panic][runtime]") {
    const std::string table = "let u = Table { a = [1, NULL, 3], b = [NULL, 20, NULL] };\n";
    auto covered = run(table + "u[update { c = coalesce(a, b, panic(\"both null\")) }];");
    REQUIRE(covered.has_value());
    CHECK(int_column(*covered, "c") == std::vector<std::int64_t>{1, 20, 3});
    CHECK_FALSE(covered->find_entry("c")->validity.has_value());

    auto reached = run(table + "u[update { c = coalesce(a, panic(\"a missing\")) }];");
    REQUIRE_FALSE(reached.has_value());
    CHECK(reached.error() == "panic: a missing");
}

TEST_CASE("the panic reported is the first poisoned row's", "[panic][poison]") {
    // Row 1 (y == 0) takes the second arm and row 2 (x == 3) the first. The
    // collected error names the earliest row in result order, not the earlier
    // arm: serial and parallel evaluation agree on it.
    auto first_row = run(std::string(kTable) +
                         "t[update { r = case { x == 3 => panic(\"x is 3\"), "
                         "y == 0 => panic(\"y is 0\"), else => x } }];");
    REQUIRE_FALSE(first_row.has_value());
    CHECK(first_row.error() == "panic: y is 0");

    // A row the inner coalesce already poisoned keeps its own panic.
    const std::string table = "let u = Table { a = [1, NULL], b = [NULL, NULL] };\n";
    auto nested = run(table +
                      "u[update { c = coalesce(coalesce(a, panic(\"inner\")), panic(\"outer\")) "
                      "}];");
    REQUIRE_FALSE(nested.has_value());
    CHECK(nested.error() == "panic: inner");
}

TEST_CASE("a panic evaluates to poison until it is collected", "[panic][poison][collects]") {
    runtime::Table t;
    t.add_column("x", Column<std::int64_t>{1, 2, 3});
    t.add_column("y", Column<std::int64_t>{10, 0, 5});

    ir::CallExpr call{.callee = "__case", .args = {}, .named_args = {}};
    ir::CompareExpr is_zero{
        .op = ir::CompareOp::Eq,
        .left = column("y"),
        .right = ir::make_expr_ptr(ir::Expr{.node = ir::Literal{.value = std::int64_t{0}}})};
    call.args.push_back(ir::make_expr_ptr(ir::Expr{.node = std::move(is_zero)}));
    call.args.push_back(ir::make_expr_ptr(panic_expr("zero divisor")));
    call.args.push_back(column("x"));
    const ir::Expr expr{.node = std::move(call)};

    const runtime::ColumnEvalCtx ctx{};
    auto carried = runtime::evaluate_field_carrying(expr, t, runtime::RowRange::whole(3), ctx);
    REQUIRE(carried.has_value());
    REQUIRE(carried->validity.poisoned());
    CHECK(carried->validity.poison->rows == std::vector<std::uint64_t>{1});
    REQUIRE(carried->validity.has_value());
    CHECK_FALSE((*carried->validity)[1]);
    CHECK(runtime::panic_site(carried->validity.poison->sites.front()).message == "zero divisor");

    auto collected = runtime::evaluate_field(expr, t, runtime::RowRange::whole(3), ctx);
    REQUIRE_FALSE(collected.has_value());
    CHECK(collected.error() == "panic: zero divisor");
}

TEST_CASE("panic takes its type from its context", "[panic][types]") {
    for (const char* body : {
             "t[update { r = panic(\"no type\") }];",
             "t[update { r = abs(panic(\"no type\")) }];",
             "t[update { r = coalesce(panic(\"not last\"), x) }];",
         }) {
        INFO(body);
        auto result = run(std::string(kTable) + body);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error() == std::string(runtime::kUntypedPanicError));
    }
    auto only_panics = run(std::string(kTable) +
                           "t[update { r = case { x > 1 => panic(\"a\"), else => panic(\"b\") } "
                           "}];");
    REQUIRE_FALSE(only_panics.has_value());
    CHECK(only_panics.error().contains("at least one arm must provide a value"));

    // Checked before any row runs, so an empty input is rejected too.
    auto empty = run(std::string(kTable) +
                     "let e = t[filter x > 100];\ne[update { r = panic(\"no type\") }];");
    REQUIRE_FALSE(empty.has_value());
    CHECK(empty.error() == std::string(runtime::kUntypedPanicError));
}

TEST_CASE("a panic yields no value, so it never makes a result nullable", "[panic][ir]") {
    const auto schema = ir::SchemaInfo::unknown();
    CHECK(ir::expr_nullability(panic_expr("m"), schema) == ir::Nullability::Never);

    // coalesce(x, panic(...)) is never null, whatever x is.
    ir::CallExpr coalesce{.callee = "coalesce", .args = {}, .named_args = {}};
    coalesce.args.push_back(column("x"));
    coalesce.args.push_back(ir::make_expr_ptr(panic_expr("x missing")));
    const ir::Expr guarded{.node = std::move(coalesce)};
    CHECK(ir::expr_nullability(guarded, schema) == ir::Nullability::Never);
    CHECK(ir::contains_panic(guarded));
    CHECK_FALSE(ir::is_panic_call(guarded));
    CHECK(ir::panic_message(panic_expr("x missing")) == "x missing");
    CHECK_FALSE(ir::contains_panic(ir::Expr{.node = ir::ColumnRef{.name = "x"}}));
}

TEST_CASE("the optimizer does not change whether a panic fires", "[panic][optimizer]") {
    // A filter after an update: x == 2 is poisoned, and the filter drops it
    // before the result collects it (step 1b.3), so the query succeeds.
    auto update_then_filter =
        run(std::string(kTable) +
            "t[update { r = case { x == 2 => panic(\"x is 2\"), else => x } }][filter x != 2];");
    REQUIRE(update_then_filter.has_value());
    CHECK(int_column(*update_then_filter, "r") == std::vector<std::int64_t>{1, 3});

    // Two filters must not merge: the second sees only the first one's rows.
    auto two_filters =
        run(std::string(kTable) +
            "t[filter y != 0][filter case { y == 0 => panic(\"dropped above\"), else => true }];");
    REQUIRE(two_filters.has_value());
    CHECK(int_column(*two_filters, "x") == std::vector<std::int64_t>{1, 3});

    // A filter above a join must not be pushed below it: x == 3 has no match.
    auto above_join = run(std::string(kTable) +
                          "let k = Table { x = [1, 2] };\n"
                          "let j = t join k on x;\n"
                          "j[filter case { x == 3 => panic(\"joined away\"), else => true }];");
    REQUIRE(above_join.has_value());
    CHECK(above_join->rows() == 2);

    // head after a filter: a row after the ones taken cannot change the
    // result, so its panic does not fire (the fused filter never reaches
    // it); one before the last row taken does.
    auto head = run(std::string(kTable) +
                    "t[filter case { x == 3 => panic(\"third row\"), else => true }][head 1];");
    REQUIRE(head.has_value());
    CHECK(int_column(*head, "x") == std::vector<std::int64_t>{1});
    auto head_reached =
        run(std::string(kTable) +
            "t[filter case { x == 1 => panic(\"first row\"), else => true }][head 2];");
    REQUIRE_FALSE(head_reached.has_value());
    CHECK(head_reached.error() == "panic: first row");
    auto tail = run(std::string(kTable) +
                    "t[filter case { x == 1 => panic(\"first row\"), else => true }][tail 1];");
    REQUIRE(tail.has_value());
    CHECK(int_column(*tail, "x") == std::vector<std::int64_t>{3});

    // Merged filters drop a row the first one drops for a null, too.
    auto null_guard =
        run("let t = Table { x = [1, 2, 3, 4], y = [1, 0, null, 2] };\n"
            "t[filter y != 0][filter case { y == 0 || is_null(y) => panic(\"dropped\"), "
            "else => true }];");
    REQUIRE(null_guard.has_value());
    CHECK(int_column(*null_guard, "x") == std::vector<std::int64_t>{1, 4});

    // A filter pushed below a join keeps its undecided rows as poisoned
    // rows, which the join drops when they do not match; with an aggregate
    // above, the join collects the ones it keeps.
    const std::string joined = std::string(kTable) +
                               "let k = Table { x = [1, 2], w = [10, 20] };\n"
                               "let j = t join k on x;\n";
    auto counted = run(
        joined +
        "j[filter case { y == 0 => panic(\"y is 0\"), else => true }][select { n = count() }];");
    REQUIRE_FALSE(counted.has_value());
    CHECK(counted.error() == "panic: y is 0");
    auto counted_away = run(
        joined +
        "j[filter case { x == 3 => panic(\"x is 3\"), else => true }][select { n = count() }];");
    REQUIRE(counted_away.has_value());
}
