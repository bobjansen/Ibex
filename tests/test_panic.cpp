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

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <expected>
#include <string>
#include <utility>
#include <vector>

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
    call.args.push_back(ir::make_expr_ptr(ir::Expr{.node = ir::Literal{.value = std::move(message)}}));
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

TEST_CASE("the optimizer does not change which rows reach a panic", "[panic][optimizer]") {
    // A filter after an update must not move below it: x == 2 reaches the panic.
    auto update_then_filter =
        run(std::string(kTable) +
            "t[update { r = case { x == 2 => panic(\"x is 2\"), else => x } }][filter x != 2];");
    REQUIRE_FALSE(update_then_filter.has_value());
    CHECK(update_then_filter.error() == "panic: x is 2");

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

    // head after a filter reads every row the filter sees.
    auto head = run(std::string(kTable) +
                    "t[filter case { x == 3 => panic(\"third row\"), else => true }][head 1];");
    REQUIRE_FALSE(head.has_value());
    CHECK(head.error() == "panic: third row");
}
