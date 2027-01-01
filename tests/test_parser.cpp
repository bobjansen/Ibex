// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/time.hpp>
#include <ibex/parser/ast.hpp>
#include <ibex/parser/parser.hpp>

#include <catch2/catch_approx.hpp>
#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <optional>
#include <sstream>
#include <variant>
#include <vector>

namespace {

using namespace ibex::parser;

const Expr& require_expr(const ExprPtr& expr) {
    REQUIRE(expr != nullptr);
    return *expr;
}

const BinaryExpr& require_binary(const Expr& expr, BinaryOp op) {
    const auto* node = std::get_if<BinaryExpr>(&expr.node);
    REQUIRE(node != nullptr);
    REQUIRE(node->op == op);
    return *node;
}

const LiteralExpr& require_literal(const Expr& expr) {
    const auto* node = std::get_if<LiteralExpr>(&expr.node);
    REQUIRE(node != nullptr);
    return *node;
}

const IdentifierExpr& require_identifier(const Expr& expr) {
    const auto* node = std::get_if<IdentifierExpr>(&expr.node);
    REQUIRE(node != nullptr);
    return *node;
}

const CallExpr& require_call(const Expr& expr) {
    const auto* node = std::get_if<CallExpr>(&expr.node);
    REQUIRE(node != nullptr);
    return *node;
}

const CaseExpr& require_case(const Expr& expr) {
    const auto* node = std::get_if<CaseExpr>(&expr.node);
    REQUIRE(node != nullptr);
    return *node;
}

const RankExpr& require_rank(const Expr& expr) {
    const auto* node = std::get_if<RankExpr>(&expr.node);
    REQUIRE(node != nullptr);
    return *node;
}

const BlockExpr& require_block(const Expr& expr) {
    const auto* node = std::get_if<BlockExpr>(&expr.node);
    REQUIRE(node != nullptr);
    return *node;
}

const JoinExpr& require_join(const Expr& expr) {
    const auto* node = std::get_if<JoinExpr>(&expr.node);
    REQUIRE(node != nullptr);
    return *node;
}

}  // namespace

TEST_CASE("Parse trailing commas in delimited lists") {
    const char* source = R"(
extern fn scan(path: String,) -> DataFrame<{ symbol: String, price: Float64, }>
    effects { io_read, } from "scan.hpp";
fn identity(value: Int,) -> Int { value; }
let (symbol, price,) = columns(symbol, price,);
let values = [1, 2,];
let table = Table { symbol = ["A",], price = [1.0,], };
table[select { symbol, price, }, order { symbol asc, },];
let column_names = ["a", "b",];
let mapped = Table { a = [1], b = [2] }[select {
    map (i, name,) in column_names => `copy_${name}` = get(name),
}];
)";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 8);
}

TEST_CASE("Parse a trailing comma in join suffixes") {
    const auto result = parse(R"(
let lhs = Table { id = [1], value = [10], };
let rhs = Table { id = [1], value = [20], };
lhs join rhs on id suffix { "_left", "_right", };
)");

    REQUIRE(result.has_value());
}

TEST_CASE("Parse searched and selector case expressions") {
    const auto result = parse(R"(
let direction = case side { "BUY" => 1, "SELL" => -1, else => NULL };
let label = case { price < 0 => "loss", price == 0 => "flat", else => "gain", };
)");

    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 2);

    const auto& direction = std::get<LetStmt>(result->statements[0]);
    const auto& selector_case = require_case(require_expr(direction.value));
    REQUIRE(selector_case.selector != nullptr);
    REQUIRE(selector_case.arms.size() == 2);
    REQUIRE(selector_case.else_value != nullptr);

    const auto& label = std::get<LetStmt>(result->statements[1]);
    const auto& searched_case = require_case(require_expr(label.value));
    REQUIRE(searched_case.selector == nullptr);
    REQUIRE(searched_case.arms.size() == 2);
    REQUIRE(searched_case.else_value != nullptr);
}

TEST_CASE("A schema field type may end in ? to allow nulls") {
    auto result =
        parse("let t = Table { a = [1] } as DataFrame<{ a: Int64, b: Float64?, c: Int64 }>;");
    REQUIRE(result.has_value());
    const auto& let = std::get<LetStmt>(result->statements.front());
    const auto& ascribe = std::get<AscribeExpr>(let.value->node);
    const auto& schema = std::get<SchemaType>(ascribe.type.arg);
    REQUIRE(schema.fields.size() == 3);
    CHECK_FALSE(schema.fields[0].nullable);
    CHECK(schema.fields[1].nullable);
    CHECK_FALSE(schema.fields[2].nullable);

    // `?` marks a schema field type and nothing else.
    CHECK_FALSE(parse("let t = a? ;").has_value());
    CHECK_FALSE(parse("let t = Table { a = [1] } as DataFrame<{ a: Int64?? }>;").has_value());
}

TEST_CASE("Parse extern declaration with schema types") {
    const char* source =
        "extern fn csv::read(path: String, schema: DataFrame<{ id: Int64, name: String }>)"
        " -> DataFrame<{ id: Int64, name: String }> from \"csv.hpp\";";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<ExternDecl>(stmt));
    const auto& decl = std::get<ExternDecl>(stmt);
    REQUIRE(decl.name == "csv::read");
    REQUIRE(decl.params.size() == 2);
    REQUIRE(decl.params[0].name == "path");
    REQUIRE(decl.params[0].type.kind == Type::Kind::Scalar);
    REQUIRE(std::get<ScalarType>(decl.params[0].type.arg) == ScalarType::String);
    REQUIRE(decl.params[0].effect == Param::Effect::Const);
    REQUIRE(decl.params[1].name == "schema");
    REQUIRE(decl.params[1].type.kind == Type::Kind::DataFrame);
    REQUIRE(decl.params[1].effect == Param::Effect::Const);
    const auto& schema = std::get<SchemaType>(decl.params[1].type.arg);
    REQUIRE(schema.fields.size() == 2);
    REQUIRE(schema.fields[0].name == "id");
    REQUIRE(schema.fields[0].type == ScalarType::Int64);
    REQUIRE(schema.fields[1].name == "name");
    REQUIRE(schema.fields[1].type == ScalarType::String);
    REQUIRE(decl.return_type.kind == Type::Kind::DataFrame);
    REQUIRE(std::get<SchemaType>(decl.return_type.arg).fields.size() == 2);
    REQUIRE(decl.source_path == "csv.hpp");
}

TEST_CASE("Parse extern type declaration and resource-typed extern fn") {
    const char* source =
        "extern type adbc::Connection from \"adbc.hpp\";\n"
        "extern fn adbc::connect(driver: String) -> adbc::Connection from \"adbc.hpp\";\n"
        "extern fn adbc::query(mutable db: adbc::Connection, sql: String) -> DataFrame"
        " from \"adbc.hpp\";";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 3);

    const auto* type_decl = std::get_if<ExternTypeDecl>(&result->statements[0]);
    REQUIRE(type_decl != nullptr);
    REQUIRE(type_decl->name == "adbc::Connection");
    REQUIRE(type_decl->source_path == "adbc.hpp");

    const auto& connect = std::get<ExternDecl>(result->statements[1]);
    REQUIRE(connect.return_type.kind == Type::Kind::Resource);
    REQUIRE(connect.return_type.resource == "adbc::Connection");

    const auto& query = std::get<ExternDecl>(result->statements[2]);
    REQUIRE(query.params.size() == 2);
    REQUIRE(query.params[0].type.kind == Type::Kind::Resource);
    REQUIRE(query.params[0].type.resource == "adbc::Connection");
    REQUIRE(query.params[0].effect == Param::Effect::Mutable);
    REQUIRE(query.return_type.kind == Type::Kind::DataFrame);
}

TEST_CASE("Resource types are accepted in fn signatures") {
    auto result = parse(
        "fn f(mutable db: adbc::Connection) -> adbc::Connection { db; }\n"
        "fn g(db: adbc::Connection, n: Int = 1) -> Int { n; }");
    REQUIRE(result.has_value());
    const auto& f = std::get<FunctionDecl>(result->statements.at(0));
    REQUIRE(f.params.at(0).type.kind == Type::Kind::Resource);
    REQUIRE(f.params.at(0).type.resource == "adbc::Connection");
    REQUIRE(f.params.at(0).effect == Param::Effect::Mutable);
    REQUIRE(f.return_type.kind == Type::Kind::Resource);
    REQUIRE(f.return_type.resource == "adbc::Connection");
}

TEST_CASE("Resource types are rejected outside function signatures") {
    auto annotated = parse("let db: adbc::Connection = open();");
    REQUIRE_FALSE(annotated.has_value());
    REQUIRE(annotated.error().message.find("unknown type 'adbc::Connection'") != std::string::npos);

    auto defaulted = parse("fn f(db: adbc::Connection = open()) -> Int { 1; }");
    REQUIRE_FALSE(defaulted.has_value());
    REQUIRE(defaulted.error().message.find("cannot have a default value") != std::string::npos);
}

TEST_CASE("'type' stays an ordinary identifier") {
    auto result = parse("let type = 1;\nt[select type];");
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 2);
}

TEST_CASE("Parse extern declaration with inferred schema") {
    const char* source = "extern fn csv::read(path: String) -> DataFrame from \"csv.hpp\";";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<ExternDecl>(stmt));
    const auto& decl = std::get<ExternDecl>(stmt);
    REQUIRE(decl.name == "csv::read");
    REQUIRE(decl.return_type.kind == Type::Kind::DataFrame);
    const auto& schema = std::get<SchemaType>(decl.return_type.arg);
    REQUIRE(schema.fields.empty());
    REQUIRE(decl.source_path == "csv.hpp");
}

TEST_CASE("Parse function declaration with typed params") {
    const char* source = "fn foo(col: Series<Int>, x: Int) -> Int { x; }";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<FunctionDecl>(stmt));
    const auto& fn = std::get<FunctionDecl>(stmt);
    REQUIRE(fn.name == "foo");
    REQUIRE(fn.params.size() == 2);
    REQUIRE(fn.params[0].name == "col");
    REQUIRE(fn.params[0].type.kind == Type::Kind::Series);
    REQUIRE(std::get<ScalarType>(fn.params[0].type.arg) == ScalarType::Int64);
    REQUIRE(fn.params[0].effect == Param::Effect::Const);
    REQUIRE(fn.params[1].name == "x");
    REQUIRE(fn.params[1].type.kind == Type::Kind::Scalar);
    REQUIRE(std::get<ScalarType>(fn.params[1].type.arg) == ScalarType::Int64);
    REQUIRE(fn.params[1].effect == Param::Effect::Const);
    REQUIRE(fn.return_type.kind == Type::Kind::Scalar);
    REQUIRE(std::get<ScalarType>(fn.return_type.arg) == ScalarType::Int64);
    REQUIRE(fn.body.size() == 1);
    REQUIRE(std::holds_alternative<ExprStmt>(fn.body.front()));
}

TEST_CASE("Column is not a DSL type alias") {
    const char* source = "fn foo(col: Column<Int>) -> Int { 1; }";

    auto result = parse(source);
    REQUIRE_FALSE(result.has_value());
}

TEST_CASE("Parse extern and function declarations with effects") {
    const char* source = R"(
extern fn csv::read(path: String) -> DataFrame effects { io_read("file"), may_fail } from "csv.hpp";
fn identity(df: DataFrame) -> DataFrame effects {} {
  df;
}
)";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 2);

    const auto& ext = std::get<ExternDecl>(result->statements[0]);
    REQUIRE(ext.effects.has_value());
    REQUIRE(ext.effects->size() == 2);
    REQUIRE(ext.effects->at(0).kind == EffectKind::IoRead);
    REQUIRE(ext.effects->at(0).resource.has_value());
    REQUIRE(*ext.effects->at(0).resource == "file");
    REQUIRE(ext.effects->at(1).kind == EffectKind::MayFail);

    const auto& fn = std::get<FunctionDecl>(result->statements[1]);
    REQUIRE(fn.effects.has_value());
    REQUIRE(fn.effects->empty());
}

TEST_CASE("Parse rejects unknown effect kind") {
    auto result = parse("fn f(x: Int) -> Int effects { unknown_effect } { x; }");
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("unknown effect kind") != std::string::npos);
}

TEST_CASE("Parse parameter effect modifiers") {
    const char* source = R"(
extern fn ext(const path: String, mutable out: DataFrame, consume payload: String)
    -> Int
    effects { io_write, may_fail }
    from "x.hpp";
fn f(const x: Int, mutable y: Int, consume z: Int) -> Int {
  x;
}
)";
    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 2);

    const auto& ext = std::get<ExternDecl>(result->statements[0]);
    REQUIRE(ext.params.size() == 3);
    REQUIRE(ext.params[0].effect == Param::Effect::Const);
    REQUIRE(ext.params[1].effect == Param::Effect::Mutable);
    REQUIRE(ext.params[2].effect == Param::Effect::Consume);

    const auto& fn = std::get<FunctionDecl>(result->statements[1]);
    REQUIRE(fn.params.size() == 3);
    REQUIRE(fn.params[0].effect == Param::Effect::Const);
    REQUIRE(fn.params[1].effect == Param::Effect::Mutable);
    REQUIRE(fn.params[2].effect == Param::Effect::Consume);
}

TEST_CASE("Parse allows parameter names that match modifier words") {
    auto result = parse("fn f(mutable: Int, consume: Int, const: Int) -> Int { const; }");
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);
    const auto& fn = std::get<FunctionDecl>(result->statements[0]);
    REQUIRE(fn.params.size() == 3);
    REQUIRE(fn.params[0].name == "mutable");
    REQUIRE(fn.params[0].effect == Param::Effect::Const);
    REQUIRE(fn.params[1].name == "consume");
    REQUIRE(fn.params[1].effect == Param::Effect::Const);
    REQUIRE(fn.params[2].name == "const");
    REQUIRE(fn.params[2].effect == Param::Effect::Const);
}

TEST_CASE("Parse function and extern defaults") {
    const char* source = R"(
extern fn csv::read(path: String, nulls: Series<String> = [], delimiter: String = ",", has_header: Bool = true)
    -> DataFrame
    from "csv.hpp";
fn top_n(df: DataFrame<{ salary: Int64 }>, n: Int = 3) -> DataFrame<{ salary: Int64 }> {
  df[distinct { salary }, order { salary desc }, head n];
}
)";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 2);

    const auto& ext = std::get<ExternDecl>(result->statements[0]);
    REQUIRE(ext.params.size() == 4);
    REQUIRE(ext.params[0].default_value == nullptr);
    REQUIRE(ext.params[1].default_value != nullptr);
    REQUIRE(ext.params[2].default_value != nullptr);
    REQUIRE(ext.params[3].default_value != nullptr);

    const auto& fn = std::get<FunctionDecl>(result->statements[1]);
    REQUIRE(fn.params.size() == 2);
    REQUIRE(fn.params[0].default_value == nullptr);
    REQUIRE(fn.params[1].default_value != nullptr);
}

TEST_CASE("Parse rejects required parameter after defaulted parameter") {
    auto result = parse(R"(fn f(x: Int = 1, y: Int) -> Int { y; })");
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("required parameter cannot follow a defaulted parameter") !=
            std::string::npos);
}

TEST_CASE("Parse takes `by` as the name of an argument of an extern function") {
    auto result = parse(R"(
extern fn save(df: DataFrame, by: Series<String> = [], path: String = "") -> Int from "x.hpp";
save(t[select { n = count() }, by year], by = ["year"]);
)");
    REQUIRE(result.has_value());
    const auto& decl = std::get<ExternDecl>(result->statements.at(0));
    CHECK(decl.params.at(1).name == "by");
    const auto& call = std::get<CallExpr>(std::get<ExprStmt>(result->statements.at(1)).expr->node);
    REQUIRE(call.named_args.size() == 1);
    CHECK(call.named_args.front().name == "by");
    // A function of Ibex could not use the name, and it is still a clause elsewhere.
    CHECK_FALSE(parse("fn f(by: Int) -> Int { 1 }").has_value());
    CHECK_FALSE(parse("f(by);").has_value());
    CHECK_FALSE(parse("let by = 1;").has_value());
    // A built-in function would ignore it, and the result would not be grouped.
    for (const std::string begin : {"sum(x", "count(", "lag(x, 1", "rolling_mean(x, 3", "abs(x",
                                    "cumsum(x", "quantile(x, 0.5", "rand_normal(0.0, 1.0"}) {
        const std::string comma = begin.ends_with('(') ? "" : ", ";
        const auto grouped = parse("t[select { y = " + begin + comma + "by = g) }];");
        REQUIRE_FALSE(grouped.has_value());
        CHECK(grouped.error().message.find("has no argument 'by'") != std::string::npos);
    }
}

TEST_CASE("Parse rejects positional arguments after named arguments") {
    auto result = parse(R"(f(x = 1, 2);)");
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("positional arguments must precede named arguments") !=
            std::string::npos);
}

TEST_CASE("Parse optimization showcase example script") {
    const auto script_path =
        std::filesystem::path(IBEX_SOURCE_DIR) / "examples" / "optimization_showcase.ibex";
    std::ifstream input(script_path);
    REQUIRE(input.is_open());

    std::stringstream source;
    source << input.rdbuf();

    auto result = parse(source.str());
    REQUIRE(result.has_value());
}

TEST_CASE("Effect checking: user fn annotation must include inferred extern effects") {
    const char* source = R"(
extern fn csv::write(df: DataFrame, path: String) -> Int effects { io_write } from "csv.hpp";
fn save(df: DataFrame) -> DataFrame effects {} {
  csv::write(df, "out.csv");
  df;
}
)";
    auto result = parse(source);
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("missing: io_write") != std::string::npos);
}

TEST_CASE("Effect checking: annotation passes when inferred effects are declared") {
    const char* source = R"(
extern fn csv::write(df: DataFrame, path: String) -> Int effects { io_write } from "csv.hpp";
fn save(df: DataFrame) -> DataFrame effects { io_write } {
  csv::write(df, "out.csv");
  df;
}
)";
    auto result = parse(source);
    REQUIRE(result.has_value());
}

TEST_CASE("Effect checking: unannotated extern defaults to conservative effects") {
    const char* source = R"(
extern fn ext(x: Int) -> Int from "x.hpp";
fn f(x: Int) -> Int effects {} {
  ext(x);
  x;
}
)";
    auto result = parse(source);
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("io_read") != std::string::npos);
}

TEST_CASE("Effect checking: transitive effects through user function calls") {
    const char* source = R"(
fn inner() -> Int effects { nondet } {
  rand_int(1, 6);
  1;
}
fn wrapper() -> Int effects {} {
  inner();
  2;
}
)";
    auto result = parse(source);
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("nondet") != std::string::npos);
}

TEST_CASE("Effect checking: io resource mismatch is reported precisely") {
    const char* source = R"(
extern fn csv::read(path: String) -> DataFrame effects { io_read("file"), may_fail } from "csv.hpp";
fn load(path: String) -> DataFrame effects { io_read("s3"), may_fail } {
  csv::read(path);
}
)";
    auto result = parse(source);
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("io_read(\"file\")") != std::string::npos);
}

TEST_CASE("Effect checking: unscoped io annotation covers scoped inferred resources") {
    const char* source = R"(
extern fn csv::read(path: String) -> DataFrame effects { io_read("file"), may_fail } from "csv.hpp";
fn load(path: String) -> DataFrame effects { io_read, may_fail } {
  csv::read(path);
}
)";
    auto result = parse(source);
    REQUIRE(result.has_value());
}

TEST_CASE("Parse let binding with precedence") {
    const char* source = "let mut x: Int64 = 1 + 2 * 3;";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<LetStmt>(stmt));
    const auto& let_stmt = std::get<LetStmt>(stmt);
    REQUIRE(let_stmt.is_mut);
    REQUIRE(let_stmt.name == "x");
    REQUIRE(let_stmt.type.has_value());
    REQUIRE(let_stmt.type->kind == Type::Kind::Scalar);
    REQUIRE(std::get<ScalarType>(let_stmt.type->arg) == ScalarType::Int64);

    const auto& expr = require_expr(let_stmt.value);
    const auto& add = require_binary(expr, BinaryOp::Add);
    const auto& left_lit = require_literal(require_expr(add.left));
    REQUIRE(std::get<std::int64_t>(left_lit.value) == 1);
    const auto& mul = require_binary(require_expr(add.right), BinaryOp::Mul);
    REQUIRE(std::get<std::int64_t>(require_literal(require_expr(mul.left)).value) == 2);
    REQUIRE(std::get<std::int64_t>(require_literal(require_expr(mul.right)).value) == 3);
}

TEST_CASE("Parse statements track source line ranges") {
    const char* source = R"(// header comment
let x = 1;

foo();
fn twice(v: Int) -> Int {
  let y = v + v;
  y;
}
extern fn csv::read(path: String) -> DataFrame from "csv.hpp";
)";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 4);

    const auto& let_stmt = std::get<LetStmt>(result->statements[0]);
    REQUIRE(let_stmt.start_line == 2);
    REQUIRE(let_stmt.end_line == 2);

    const auto& expr_stmt = std::get<ExprStmt>(result->statements[1]);
    REQUIRE(expr_stmt.start_line == 4);
    REQUIRE(expr_stmt.end_line == 4);

    const auto& fn = std::get<FunctionDecl>(result->statements[2]);
    REQUIRE(fn.start_line == 5);
    REQUIRE(fn.end_line == 8);

    const auto& ext = std::get<ExternDecl>(result->statements[3]);
    REQUIRE(ext.start_line == 9);
    REQUIRE(ext.end_line == 9);
}

TEST_CASE("Parse date and timestamp literals") {
    using namespace std::chrono;

    {
        auto result = parse("date\"2024-01-02\";");
        REQUIRE(result.has_value());
        const auto& stmt = result->statements.front();
        REQUIRE(std::holds_alternative<ExprStmt>(stmt));
        const auto& expr_stmt = std::get<ExprStmt>(stmt);
        const auto& lit = require_literal(require_expr(expr_stmt.expr));
        const auto& date = std::get<ibex::Date>(lit.value);
        auto expected =
            sys_days{year{2024} / month{1} / std::chrono::day{2}}.time_since_epoch().count();
        REQUIRE(date.days == expected);
    }

    {
        auto result = parse("timestamp\"2024-01-02T03:04:05.123456789Z\";");
        REQUIRE(result.has_value());
        const auto& stmt = result->statements.front();
        REQUIRE(std::holds_alternative<ExprStmt>(stmt));
        const auto& expr_stmt = std::get<ExprStmt>(stmt);
        const auto& lit = require_literal(require_expr(expr_stmt.expr));
        const auto& ts = std::get<ibex::Timestamp>(lit.value);
        auto day_point = sys_days{year{2024} / month{1} / std::chrono::day{2}};
        auto tp = day_point + hours{3} + minutes{4} + seconds{5} + nanoseconds{123'456'789};
        REQUIRE(ts.nanos == tp.time_since_epoch().count());
    }
}

TEST_CASE("Parse timestamp literal rejects out-of-range epoch nanos") {
    // 2262-04-12 exceeds int64 nanoseconds since Unix epoch.
    auto result = parse("timestamp\"2262-04-12T00:00:00Z\";");
    REQUIRE_FALSE(result.has_value());
}

TEST_CASE("Parse expression statement with call") {
    const char* source = "foo(1, 2 + 3);";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<ExprStmt>(stmt));
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& call = require_call(require_expr(expr_stmt.expr));
    REQUIRE(call.callee == "foo");
    REQUIRE(call.args.size() == 2);
    REQUIRE(std::get<std::int64_t>(require_literal(require_expr(call.args[0])).value) == 1);
    const auto& add = require_binary(require_expr(call.args[1]), BinaryOp::Add);
    REQUIRE(std::get<std::int64_t>(require_literal(require_expr(add.left)).value) == 2);
    REQUIRE(std::get<std::int64_t>(require_literal(require_expr(add.right)).value) == 3);
}

TEST_CASE("Parse asof join expression with multiple keys") {
    const char* source = "lhs asof join rhs on {ts, symbol};";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<ExprStmt>(stmt));
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& join = require_join(require_expr(expr_stmt.expr));
    REQUIRE(join.kind == JoinKind::Asof);
    REQUIRE(join.keys == std::vector<JoinKey>{{"ts", "ts"}, {"symbol", "symbol"}});
    REQUIRE(require_identifier(require_expr(join.left)).name == "lhs");
    REQUIRE(require_identifier(require_expr(join.right)).name == "rhs");
}

TEST_CASE("Parse block expression with filter and select") {
    const char* source = "df[filter price > 10, select { price, total = price * 2 }];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<ExprStmt>(stmt));
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 2);

    REQUIRE(std::holds_alternative<FilterClause>(block.clauses[0]));
    const auto& filter = std::get<FilterClause>(block.clauses[0]);
    const auto& gt = require_binary(require_expr(filter.predicate), BinaryOp::Gt);
    REQUIRE(require_identifier(require_expr(gt.left)).name == "price");
    REQUIRE(std::get<std::int64_t>(require_literal(require_expr(gt.right)).value) == 10);

    REQUIRE(std::holds_alternative<SelectClause>(block.clauses[1]));
    const auto& select = std::get<SelectClause>(block.clauses[1]);
    REQUIRE(select.fields.size() == 2);
    REQUIRE(select.fields[0].name == "price");
    REQUIRE(select.fields[0].expr == nullptr);
    REQUIRE(select.fields[1].name == "total");
    REQUIRE(select.fields[1].expr != nullptr);
}

TEST_CASE("Parse scope escape in a filter predicate") {
    const char* source = "trades[filter price > ^price];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& expr_stmt = std::get<ExprStmt>(result->statements.front());
    const auto& block = require_block(require_expr(expr_stmt.expr));
    const auto& filter = std::get<FilterClause>(block.clauses[0]);
    const auto& gt = require_binary(require_expr(filter.predicate), BinaryOp::Gt);

    const auto& column = require_identifier(require_expr(gt.left));
    REQUIRE(column.name == "price");
    REQUIRE_FALSE(column.lexical);

    const auto& lexical = require_identifier(require_expr(gt.right));
    REQUIRE(lexical.name == "price");
    REQUIRE(lexical.lexical);
}

TEST_CASE("Parse scope escape is restricted to bare identifiers") {
    // SPEC.md Section 6.2: `^` is a prefix on an identifier, not a unary
    // operator, so none of these are expressions.
    REQUIRE_FALSE(parse("t[filter a > ^42];").has_value());
    REQUIRE_FALSE(parse("t[filter a > ^(1 + 2)];").has_value());
    REQUIRE_FALSE(parse("t[filter a > ^abs(x)];").has_value());
    REQUIRE_FALSE(parse("t[filter a > ^\"x\"];").has_value());
}

TEST_CASE("Parse filter with lag call") {
    const char* source = "logs[filter num == lag(num, 1) && num == lag(num, 2)];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& filter = std::get<FilterClause>(block.clauses[0]);
    const auto& and_expr = require_binary(require_expr(filter.predicate), BinaryOp::And);
    const auto& left_cmp = require_binary(require_expr(and_expr.left), BinaryOp::Eq);
    const auto& lag_call = require_call(require_expr(left_cmp.right));
    REQUIRE(lag_call.callee == "lag");
    REQUIRE(lag_call.args.size() == 2);
    REQUIRE(require_identifier(require_expr(lag_call.args[0])).name == "num");
    REQUIRE(std::get<std::int64_t>(require_literal(require_expr(lag_call.args[1])).value) == 1);
}

TEST_CASE("Parse select without braces") {
    const char* source = "df[select price];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& select = std::get<SelectClause>(block.clauses[0]);
    REQUIRE(select.fields.size() == 1);
    REQUIRE(select.fields[0].name == "price");
    REQUIRE(select.fields[0].expr == nullptr);
}

TEST_CASE("Parse implicit select single field") {
    const char* source = "df[price];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& select = std::get<SelectClause>(block.clauses[0]);
    REQUIRE(select.fields.size() == 1);
    REQUIRE(select.fields[0].name == "price");
    REQUIRE(select.fields[0].expr == nullptr);
}

TEST_CASE("Parse implicit select braced fields") {
    const char* source = "df[{ symbol, price }];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& select = std::get<SelectClause>(block.clauses[0]);
    REQUIRE(select.fields.size() == 2);
    REQUIRE(select.fields[0].name == "symbol");
    REQUIRE(select.fields[0].expr == nullptr);
    REQUIRE(select.fields[1].name == "price");
    REQUIRE(select.fields[1].expr == nullptr);
}

TEST_CASE("Parse distinct without braces") {
    const char* source = "df[distinct symbol];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& distinct = std::get<DistinctClause>(block.clauses[0]);
    REQUIRE(distinct.fields.size() == 1);
    REQUIRE(distinct.fields[0].name == "symbol");
    REQUIRE(distinct.fields[0].expr == nullptr);
}

TEST_CASE("Parse order clause with keys") {
    const char* source = "df[order { symbol desc, price asc }];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& order = std::get<OrderClause>(block.clauses[0]);
    REQUIRE(order.keys.size() == 2);
    REQUIRE(order.keys[0].name == "symbol");
    REQUIRE(order.keys[0].ascending == false);
    REQUIRE(order.keys[1].name == "price");
    REQUIRE(order.keys[1].ascending == true);
}

TEST_CASE("Parse order clause with no keys") {
    const char* source = "df[order];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& order = std::get<OrderClause>(block.clauses[0]);
    REQUIRE(order.keys.empty());
}

TEST_CASE("Parse head clause") {
    const char* source = "df[head 10];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& head = std::get<HeadClause>(block.clauses[0]);
    REQUIRE(head.count != nullptr);
    const auto* lit = std::get_if<LiteralExpr>(&head.count->node);
    REQUIRE(lit != nullptr);
    REQUIRE(std::get<std::int64_t>(lit->value) == 10);
}

TEST_CASE("Parse head clause with identifier count") {
    const char* source = "df[head n];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& head = std::get<HeadClause>(block.clauses[0]);
    REQUIRE(head.count != nullptr);
    const auto* ident = std::get_if<IdentifierExpr>(&head.count->node);
    REQUIRE(ident != nullptr);
    REQUIRE(ident->name == "n");
}

TEST_CASE("Parse rank shorthand expression") {
    const char* source =
        R"(scores[update { r = rank(score, method = dense, ascending = false) }];)";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& update = std::get<UpdateClause>(block.clauses[0]);
    REQUIRE(update.fields.size() == 1);
    const auto& rank = require_rank(require_expr(update.fields[0].expr));
    REQUIRE_FALSE(rank.explicit_order);
    REQUIRE(rank.order_keys.size() == 1);
    REQUIRE(rank.order_keys[0].name == "score");
    REQUIRE(rank.order_keys[0].ascending == true);
    REQUIRE(rank.named_args.size() == 2);
    REQUIRE(rank.named_args[0].name == "method");
    REQUIRE(rank.named_args[1].name == "ascending");
}

TEST_CASE("Parse rank expression with explicit order clause") {
    const char* source =
        R"(scores[update { r = rank(order { score desc, ts asc }, method = "dense") }];)";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& update = std::get<UpdateClause>(block.clauses[0]);
    REQUIRE(update.fields.size() == 1);
    const auto& rank = require_rank(require_expr(update.fields[0].expr));
    REQUIRE(rank.explicit_order);
    REQUIRE(rank.order_keys.size() == 2);
    REQUIRE(rank.order_keys[0].name == "score");
    REQUIRE(rank.order_keys[0].ascending == false);
    REQUIRE(rank.order_keys[1].name == "ts");
    REQUIRE(rank.order_keys[1].ascending == true);
    REQUIRE(rank.named_args.size() == 1);
    REQUIRE(rank.named_args[0].name == "method");
}

TEST_CASE("Parse tail clause") {
    const char* source = "df[tail 10];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& tail = std::get<TailClause>(block.clauses[0]);
    REQUIRE(tail.count != nullptr);
    const auto* lit = std::get_if<LiteralExpr>(&tail.count->node);
    REQUIRE(lit != nullptr);
    REQUIRE(std::get<std::int64_t>(lit->value) == 10);
}

TEST_CASE("Parse select assignment without braces") {
    const char* source = "df[select total = price * 2];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& select = std::get<SelectClause>(block.clauses[0]);
    REQUIRE(select.fields.size() == 1);
    REQUIRE(select.fields[0].name == "total");
    REQUIRE(select.fields[0].expr != nullptr);
}

TEST_CASE("Parse update without braces") {
    const char* source = "df[update price = price + 1];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& update = std::get<UpdateClause>(block.clauses[0]);
    REQUIRE(update.fields.size() == 1);
    REQUIRE(update.fields[0].name == "price");
    REQUIRE(update.fields[0].expr != nullptr);
}

TEST_CASE("Parse select map field") {
    const char* source = R"(
let cols = ["price", "fee"];
df[select { map c in cols => `avg_${c}` = mean(get(c)) }, by symbol];
)";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 2);

    const auto& stmt = result->statements[1];
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 2);

    const auto& select = std::get<SelectClause>(block.clauses[0]);
    REQUIRE(select.fields.empty());
    REQUIRE(select.map_fields.size() == 1);
    REQUIRE(select.map_fields[0].bindings.size() == 1);
    REQUIRE(select.map_fields[0].bindings[0].value_name == "c");
    REQUIRE_FALSE(select.map_fields[0].bindings[0].index_name.has_value());
    REQUIRE(select.map_fields[0].bindings[0].source_name == "cols");
    REQUIRE(select.map_fields[0].alias_template == "avg_${c}");
    REQUIRE(select.map_fields[0].expr != nullptr);
}

TEST_CASE("Parse update map field with indexed bindings and where clause") {
    const char* source = R"(
let cols = ["ask_price", "bid_price", "wap"];
df[update {
    map (i, a) in cols, (j, b) in cols where i > j => `${a}_${b}_imb` = (get(a) - get(b)) / (get(a) + get(b))
}];
)";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 2);

    const auto& stmt = result->statements[1];
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);

    const auto& update = std::get<UpdateClause>(block.clauses[0]);
    REQUIRE(update.fields.empty());
    REQUIRE(update.map_fields.size() == 1);
    REQUIRE(update.map_fields[0].bindings.size() == 2);
    REQUIRE(update.map_fields[0].bindings[0].index_name == "i");
    REQUIRE(update.map_fields[0].bindings[0].value_name == "a");
    REQUIRE(update.map_fields[0].bindings[1].index_name == "j");
    REQUIRE(update.map_fields[0].bindings[1].value_name == "b");
    REQUIRE(update.map_fields[0].where_expr != nullptr);
    REQUIRE(update.map_fields[0].alias_template == "${a}_${b}_imb");
}

TEST_CASE("Parse quoted identifiers in column references") {
    const char* source = "df[filter `Sepal.Length` > 10, select { `Sepal.Length` }];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<ExprStmt>(stmt));
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 2);

    const auto& filter = std::get<FilterClause>(block.clauses[0]);
    const auto& gt = require_binary(require_expr(filter.predicate), BinaryOp::Gt);
    REQUIRE(require_identifier(require_expr(gt.left)).name == "Sepal.Length");

    const auto& select = std::get<SelectClause>(block.clauses[1]);
    REQUIRE(select.fields.size() == 1);
    REQUIRE(select.fields[0].name == "Sepal.Length");
}

TEST_CASE("Parse by clause with braced keys") {
    const char* source = "df[by { symbol, yr = year(ts) }];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);
    REQUIRE(std::holds_alternative<ByClause>(block.clauses[0]));
    const auto& by = std::get<ByClause>(block.clauses[0]);
    REQUIRE(by.is_braced);
    REQUIRE(by.keys.size() == 2);
    REQUIRE(by.keys[0].name == "symbol");
    REQUIRE(by.keys[0].expr == nullptr);
    REQUIRE(by.keys[1].name == "yr");
    REQUIRE(by.keys[1].expr != nullptr);
}

TEST_CASE("Parse window clause") {
    const char* source = "tf[window 5m];";

    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);
    REQUIRE(std::holds_alternative<WindowClause>(block.clauses[0]));
    const auto& window = std::get<WindowClause>(block.clauses[0]);
    REQUIRE(window.duration.text == "5m");
}

TEST_CASE("Parse a window of rows") {
    const auto window_of = [](const char* source) {
        auto result = parse(source);
        REQUIRE(result.has_value());
        const auto& block =
            require_block(require_expr(std::get<ExprStmt>(result->statements.front()).expr));
        return std::get<WindowClause>(block.clauses.front()).rows;
    };
    CHECK(window_of("t[window 20 rows, update { m = mean(rows) }];") == 20);
    CHECK(window_of("t[window 1 row, update { m = mean(x) }];") == 1);
    CHECK_FALSE(window_of("t[window 5m, update { m = mean(x) }];").has_value());

    const auto error_of = [](const char* source) {
        auto result = parse(source);
        REQUIRE_FALSE(result.has_value());
        return result.error().message;
    };
    CHECK(error_of("t[window 20, update { m = mean(x) }];").contains("expected 'rows'"));
    CHECK(error_of("t[window 0 rows, update { m = mean(x) }];").contains("at least 1 row"));
    CHECK(error_of("t[window 20 rows aligned, update { m = mean(x) }];")
              .contains("'aligned' needs a window of time"));
}

TEST_CASE("Parse error for missing semicolon") {
    const char* source = "let x = 1";
    auto result = parse(source);
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("';'") != std::string::npos);
}

TEST_CASE("Parse error includes unexpected token lexeme") {
    const char* source = "1 1;";
    auto result = parse(source);
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("'1'") != std::string::npos);
}

TEST_CASE("Lexer error includes invalid numeric literal lexeme") {
    const char* source = "1dfsd1;";
    auto result = parse(source);
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("1dfsd1") != std::string::npos);
}

// --- Unary expressions ------------------------------------------------------

TEST_CASE("Parse unary negation of a literal folds to a negative literal") {
    // Negating a numeric literal is folded at parse time into a negative
    // literal, so it is first-class wherever a literal (not an expression) is
    // required — Table constructor elements, RNG arguments, and so on.
    const char* source = "let x = -42;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<LetStmt>(stmt));
    const auto& let_stmt = std::get<LetStmt>(stmt);
    const auto& expr = require_expr(let_stmt.value);
    const auto* lit = std::get_if<LiteralExpr>(&expr.node);
    REQUIRE(lit != nullptr);
    const auto* iv = std::get_if<std::int64_t>(&lit->value);
    REQUIRE(iv != nullptr);
    REQUIRE(*iv == -42);

    // A negative float literal folds the same way.
    auto fresult = parse("let y = -3.5;");
    REQUIRE(fresult.has_value());
    const auto& fexpr = require_expr(std::get<LetStmt>(fresult->statements.front()).value);
    const auto* flit = std::get_if<LiteralExpr>(&fexpr.node);
    REQUIRE(flit != nullptr);
    const auto* dv = std::get_if<double>(&flit->value);
    REQUIRE(dv != nullptr);
    REQUIRE(*dv == -3.5);
}

TEST_CASE("Parse unary negation of a non-literal stays a UnaryExpr") {
    // Negating a column / identifier cannot be folded; it remains a UnaryExpr
    // (lowered later as `0 - x`).
    auto result = parse("let n = -x;");
    REQUIRE(result.has_value());
    const auto& expr = require_expr(std::get<LetStmt>(result->statements.front()).value);
    const auto* unary = std::get_if<UnaryExpr>(&expr.node);
    REQUIRE(unary != nullptr);
    REQUIRE(unary->op == UnaryOp::Negate);
}

TEST_CASE("Parse logical NOT") {
    const char* source = "df[filter !active];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);
    const auto& filter = std::get<FilterClause>(block.clauses[0]);
    const auto* unary = std::get_if<UnaryExpr>(&require_expr(filter.predicate).node);
    REQUIRE(unary != nullptr);
    REQUIRE(unary->op == UnaryOp::Not);
}

// --- Boolean literals --------------------------------------------------------

TEST_CASE("Parse boolean true literal") {
    const char* source = "let x = true;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& let_stmt = std::get<LetStmt>(stmt);
    const auto& expr = require_expr(let_stmt.value);
    const auto& lit = require_literal(expr);
    REQUIRE(std::get<bool>(lit.value) == true);
}

TEST_CASE("Parse boolean false literal") {
    const char* source = "let x = false;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& let_stmt = std::get<LetStmt>(stmt);
    const auto& expr = require_expr(let_stmt.value);
    const auto& lit = require_literal(expr);
    REQUIRE(std::get<bool>(lit.value) == false);
}

// --- Float literals ----------------------------------------------------------

TEST_CASE("Parse float literal in expression") {
    const char* source = "let x = 3.14;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& let_stmt = std::get<LetStmt>(stmt);
    const auto& expr = require_expr(let_stmt.value);
    const auto& lit = require_literal(expr);
    REQUIRE(std::get<double>(lit.value) == Catch::Approx(3.14));
}

// --- String literal ----------------------------------------------------------

TEST_CASE("Parse string literal") {
    const char* source = R"(let x = "hello world";)";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& let_stmt = std::get<LetStmt>(stmt);
    const auto& expr = require_expr(let_stmt.value);
    const auto& lit = require_literal(expr);
    REQUIRE(std::get<std::string>(lit.value) == "hello world");
}

// --- Rename clause -----------------------------------------------------------

TEST_CASE("Parse rename clause with braces") {
    const char* source = "df[rename { cost = price, amount = qty }];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);
    REQUIRE(std::holds_alternative<RenameClause>(block.clauses[0]));
    const auto& rename = std::get<RenameClause>(block.clauses[0]);
    REQUIRE(rename.fields.size() == 2);
    REQUIRE(rename.fields[0].name == "cost");
    REQUIRE(rename.fields[1].name == "amount");
}

TEST_CASE("Parse rename clause without braces") {
    const char* source = "df[rename cost = price];";
    auto result = parse(source);
    REQUIRE(result.has_value());

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);
    const auto& rename = std::get<RenameClause>(block.clauses[0]);
    REQUIRE(rename.fields.size() == 1);
    REQUIRE(rename.fields[0].name == "cost");
}

// --- Resample clause ---------------------------------------------------------

TEST_CASE("Parse resample clause") {
    const char* source = "tf[resample 1m, select { symbol, open = first(price) }, by symbol];";
    auto result = parse(source);
    REQUIRE(result.has_value());

    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 3);
    REQUIRE(std::holds_alternative<ResampleClause>(block.clauses[0]));
    const auto& resample = std::get<ResampleClause>(block.clauses[0]);
    REQUIRE(resample.duration.text == "1m");
}

// --- Import declaration -----------------------------------------------------

TEST_CASE("Parse import declaration with identifier") {
    const char* source = "import csv;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);
    REQUIRE(std::holds_alternative<ImportDecl>(result->statements.front()));
    const auto& import = std::get<ImportDecl>(result->statements.front());
    REQUIRE(import.name == "csv");
}

TEST_CASE("Parse import declaration with string") {
    const char* source = R"(import "parquet";)";
    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);
    REQUIRE(std::holds_alternative<ImportDecl>(result->statements.front()));
    const auto& import = std::get<ImportDecl>(result->statements.front());
    REQUIRE(import.name == "parquet");
}

// --- Multiple statements ----------------------------------------------------

TEST_CASE("Parse multiple statements in sequence") {
    const char* source = R"(
let x = 1;
let y = 2;
foo(x, y);
)";
    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 3);
    REQUIRE(std::holds_alternative<LetStmt>(result->statements[0]));
    REQUIRE(std::holds_alternative<LetStmt>(result->statements[1]));
    REQUIRE(std::holds_alternative<ExprStmt>(result->statements[2]));
}

// --- Nested call expressions -------------------------------------------------

TEST_CASE("Parse nested function calls") {
    const char* source = "foo(bar(1), baz(2, 3));";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& call = require_call(require_expr(expr_stmt.expr));
    REQUIRE(call.callee == "foo");
    REQUIRE(call.args.size() == 2);
    const auto& inner1 = require_call(require_expr(call.args[0]));
    REQUIRE(inner1.callee == "bar");
    const auto& inner2 = require_call(require_expr(call.args[1]));
    REQUIRE(inner2.callee == "baz");
    REQUIRE(inner2.args.size() == 2);
}

// --- Operator precedence ----------------------------------------------------

TEST_CASE("Parse comparison has lower precedence than arithmetic") {
    const char* source = "let x = a + b > c * d;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& let_stmt = std::get<LetStmt>(stmt);
    const auto& expr = require_expr(let_stmt.value);
    // Top level should be Gt (comparison)
    const auto& gt = require_binary(expr, BinaryOp::Gt);
    // Left should be Add
    require_binary(require_expr(gt.left), BinaryOp::Add);
    // Right should be Mul
    require_binary(require_expr(gt.right), BinaryOp::Mul);
}

TEST_CASE("Parse AND has lower precedence than comparison") {
    const char* source = "df[filter a > 1 && b < 2];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    const auto& filter = std::get<FilterClause>(block.clauses[0]);
    // Top level should be And
    const auto& and_expr = require_binary(require_expr(filter.predicate), BinaryOp::And);
    // Children should be comparisons
    require_binary(require_expr(and_expr.left), BinaryOp::Gt);
    require_binary(require_expr(and_expr.right), BinaryOp::Lt);
}

TEST_CASE("Parse OR has lower precedence than AND") {
    const char* source = "df[filter a > 1 || b > 2 && c > 3];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    const auto& filter = std::get<FilterClause>(block.clauses[0]);
    // Top level should be Or
    const auto& or_expr = require_binary(require_expr(filter.predicate), BinaryOp::Or);
    // Left is just a > 1
    require_binary(require_expr(or_expr.left), BinaryOp::Gt);
    // Right is AND of b > 2 && c > 3
    require_binary(require_expr(or_expr.right), BinaryOp::And);
}

// --- Parenthesized expressions -----------------------------------------------

TEST_CASE("Parse parenthesized expression overrides precedence") {
    const char* source = "let x = (1 + 2) * 3;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& let_stmt = std::get<LetStmt>(stmt);
    const auto& expr = require_expr(let_stmt.value);
    // Top level should be Mul
    const auto& mul = require_binary(expr, BinaryOp::Mul);
    REQUIRE(std::get<std::int64_t>(require_literal(require_expr(mul.right)).value) == 3);
}

// --- Let binding without type annotation -------------------------------------

TEST_CASE("Parse let binding without type annotation") {
    const char* source = "let x = 42;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& let_stmt = std::get<LetStmt>(stmt);
    REQUIRE_FALSE(let_stmt.is_mut);
    REQUIRE(let_stmt.name == "x");
    REQUIRE_FALSE(let_stmt.type.has_value());
}

// --- More error cases --------------------------------------------------------

TEST_CASE("Parse error for unmatched bracket") {
    auto result = parse("df[filter price > 10;");
    REQUIRE_FALSE(result.has_value());
}

TEST_CASE("Parse empty block is valid (identity)") {
    auto result = parse("df[];");
    REQUIRE(result.has_value());
}

TEST_CASE("Parse error for missing expression in let") {
    auto result = parse("let x = ;");
    REQUIRE_FALSE(result.has_value());
}

// --- Join expressions --------------------------------------------------------

TEST_CASE("Parse inner join") {
    const char* source = "a join b on id;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& join = require_join(require_expr(expr_stmt.expr));
    REQUIRE(join.kind == JoinKind::Inner);
    REQUIRE(join.keys.size() == 1);
    REQUIRE(join.keys[0] == JoinKey{"id", "id"});
}

TEST_CASE("Parse join with mapped key pairs") {
    auto result = parse("a join b on {left_id = right_id, tenant};");
    REQUIRE(result.has_value());
    const auto& stmt = std::get<ExprStmt>(result->statements.front());
    const auto& join = require_join(require_expr(stmt.expr));
    REQUIRE(join.kind == JoinKind::Inner);
    REQUIRE(join.keys == std::vector<JoinKey>{{"left_id", "right_id"}, {"tenant", "tenant"}});
}

TEST_CASE("Parse left join") {
    const char* source = "a left join b on key;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& join = require_join(require_expr(expr_stmt.expr));
    REQUIRE(join.kind == JoinKind::Left);
    REQUIRE(join.keys.size() == 1);
    REQUIRE(join.keys[0] == JoinKey{"key", "key"});
}

TEST_CASE("Parse right join") {
    const char* source = "a right join b on key;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& join = require_join(require_expr(expr_stmt.expr));
    REQUIRE(join.kind == JoinKind::Right);
    REQUIRE(join.keys.size() == 1);
    REQUIRE(join.keys[0] == JoinKey{"key", "key"});
}

TEST_CASE("Parse outer join") {
    const char* source = "a outer join b on key;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& join = require_join(require_expr(expr_stmt.expr));
    REQUIRE(join.kind == JoinKind::Outer);
    REQUIRE(join.keys.size() == 1);
    REQUIRE(join.keys[0] == JoinKey{"key", "key"});
}
TEST_CASE("Parse semi join") {
    const char* source = "a semi join b on key;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& join = require_join(require_expr(expr_stmt.expr));
    REQUIRE(join.kind == JoinKind::Semi);
    REQUIRE(join.keys == std::vector<JoinKey>{{"key", "key"}});
}

TEST_CASE("Parse anti join") {
    const char* source = "a anti join b on key;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& join = require_join(require_expr(expr_stmt.expr));
    REQUIRE(join.kind == JoinKind::Anti);
    REQUIRE(join.keys == std::vector<JoinKey>{{"key", "key"}});
}

TEST_CASE("Parse cross join") {
    const char* source = "a cross join b;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& join = require_join(require_expr(expr_stmt.expr));
    REQUIRE(join.kind == JoinKind::Cross);
    REQUIRE(join.keys.empty());
}

TEST_CASE("Parse the join suffix clause") {
    const auto suffix_of = [](const char* source) -> std::optional<JoinSuffix> {
        auto result = parse(source);
        REQUIRE(result.has_value());
        const auto& expr_stmt = std::get<ExprStmt>(result->statements.front());
        return require_join(require_expr(expr_stmt.expr)).suffix;
    };

    SECTION("after a bare key") {
        const auto suffix = suffix_of(R"(a join b on k suffix { "_l", "_r" };)");
        REQUIRE(suffix.has_value());
        CHECK(suffix->left == "_l");
        CHECK(suffix->right == "_r");
    }

    SECTION("after a braced key list") {
        const auto suffix = suffix_of(R"(a join b on { k1, k2 } suffix { "_l", "_r" };)");
        REQUIRE(suffix.has_value());
        CHECK(suffix->left == "_l");
    }

    SECTION("after a predicate") {
        const auto suffix = suffix_of(R"(a join b on x < y suffix { "_l", "_r" };)");
        REQUIRE(suffix.has_value());
        CHECK(suffix->right == "_r");
    }

    SECTION("on a cross join, which has no on-clause to trail") {
        const auto suffix = suffix_of(R"(a cross join b suffix { "_l", "_r" };)");
        REQUIRE(suffix.has_value());
        CHECK(suffix->left == "_l");
    }

    SECTION("an empty side is preserved, not dropped") {
        const auto suffix = suffix_of(R"(a join b on k suffix { "", "_r" };)");
        REQUIRE(suffix.has_value());
        CHECK(suffix->left.empty());
        CHECK(suffix->right == "_r");
    }

    SECTION("absent when the clause is omitted") {
        CHECK_FALSE(suffix_of("a join b on k;").has_value());
    }

    SECTION("two empty suffixes are rejected: they separate nothing") {
        CHECK_FALSE(parse(R"(a join b on k suffix { "", "" };)").has_value());
    }

    SECTION("both suffixes are required") {
        CHECK_FALSE(parse(R"(a join b on k suffix { "_l" };)").has_value());
        CHECK_FALSE(parse("a join b on k suffix { };").has_value());
    }

    SECTION("suffixes must be strings, not identifiers") {
        CHECK_FALSE(parse("a join b on k suffix { _l, _r };").has_value());
    }
}

// --- All comparison operators parse correctly --------------------------------

TEST_CASE("Parse all comparison operators") {
    auto check = [](const char* source, BinaryOp expected) {
        auto result = parse(source);
        REQUIRE(result.has_value());
        const auto& stmt = result->statements.front();
        const auto& let_stmt = std::get<LetStmt>(stmt);
        const auto& expr = require_expr(let_stmt.value);
        require_binary(expr, expected);
    };
    check("let x = a == b;", BinaryOp::Eq);
    check("let x = a != b;", BinaryOp::Ne);
    check("let x = a < b;", BinaryOp::Lt);
    check("let x = a <= b;", BinaryOp::Le);
    check("let x = a > b;", BinaryOp::Gt);
    check("let x = a >= b;", BinaryOp::Ge);
}

// --- All arithmetic operators parse correctly --------------------------------

TEST_CASE("Parse all arithmetic operators") {
    auto check = [](const char* source, BinaryOp expected) {
        auto result = parse(source);
        REQUIRE(result.has_value());
        const auto& stmt = result->statements.front();
        const auto& let_stmt = std::get<LetStmt>(stmt);
        const auto& expr = require_expr(let_stmt.value);
        require_binary(expr, expected);
    };
    check("let x = a + b;", BinaryOp::Add);
    check("let x = a - b;", BinaryOp::Sub);
    check("let x = a * b;", BinaryOp::Mul);
    check("let x = a / b;", BinaryOp::Div);
    check("let x = a % b;", BinaryOp::Mod);
}

// --- Tuple let (multi-column) assignment -------------------------------------

TEST_CASE("Parse tuple let binding with two names") {
    const char* source = "let (a, b) = some_fn();";
    auto result = parse(source);
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);
    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<TupleLetStmt>(stmt));
    const auto& tlet = std::get<TupleLetStmt>(stmt);
    REQUIRE_FALSE(tlet.is_mut);
    REQUIRE(tlet.names.size() == 2);
    REQUIRE(tlet.names[0] == "a");
    REQUIRE(tlet.names[1] == "b");
    REQUIRE(tlet.value != nullptr);
}

TEST_CASE("Parse mut tuple let binding with three names") {
    const char* source = "let mut (x, y, z) = gen();";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<TupleLetStmt>(stmt));
    const auto& tlet = std::get<TupleLetStmt>(stmt);
    REQUIRE(tlet.is_mut);
    REQUIRE(tlet.names.size() == 3);
    REQUIRE(tlet.names[0] == "x");
    REQUIRE(tlet.names[1] == "y");
    REQUIRE(tlet.names[2] == "z");
}

TEST_CASE("Parse tuple let binding with one name") {
    const char* source = "let (col) = tbl;";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    REQUIRE(std::holds_alternative<TupleLetStmt>(stmt));
    const auto& tlet = std::get<TupleLetStmt>(stmt);
    REQUIRE(tlet.names.size() == 1);
    REQUIRE(tlet.names[0] == "col");
}

TEST_CASE("Parse tuple let binding tracks source lines") {
    const char* source = "let (a, b) = fn_call();\n";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& tlet = std::get<TupleLetStmt>(stmt);
    REQUIRE(tlet.start_line == 1);
    REQUIRE(tlet.end_line == 1);
}

// --- Tuple-LHS in update/select clauses --------------------------------------

TEST_CASE("Parse tuple-LHS update with two names") {
    const char* source = "df[update { (colA, colB) = make_xy() }];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);
    const auto& update = std::get<UpdateClause>(block.clauses[0]);
    REQUIRE(update.fields.empty());
    REQUIRE(update.tuple_fields.size() == 1);
    REQUIRE(update.tuple_fields[0].names.size() == 2);
    REQUIRE(update.tuple_fields[0].names[0] == "colA");
    REQUIRE(update.tuple_fields[0].names[1] == "colB");
    REQUIRE(update.tuple_fields[0].expr != nullptr);
}

TEST_CASE("Parse tuple-LHS update mixed with regular field") {
    const char* source = "df[update { x = price + 1, (a, b) = make_ab() }];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    const auto& update = std::get<UpdateClause>(block.clauses[0]);
    REQUIRE(update.fields.size() == 1);
    REQUIRE(update.fields[0].name == "x");
    REQUIRE(update.tuple_fields.size() == 1);
    REQUIRE(update.tuple_fields[0].names[0] == "a");
    REQUIRE(update.tuple_fields[0].names[1] == "b");
}

TEST_CASE("Parse tuple-LHS select with three names") {
    const char* source = "df[select { (p, q, r) = gen() }];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    const auto& select = std::get<SelectClause>(block.clauses[0]);
    REQUIRE(select.fields.empty());
    REQUIRE(select.tuple_fields.size() == 1);
    REQUIRE(select.tuple_fields[0].names.size() == 3);
    REQUIRE(select.tuple_fields[0].names[0] == "p");
    REQUIRE(select.tuple_fields[0].names[1] == "q");
    REQUIRE(select.tuple_fields[0].names[2] == "r");
}

// --- update = expr (merge-all) -----------------------------------------------

TEST_CASE("Parse update = expr merge-all form") {
    const char* source = "df[update = gen_cols()];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    REQUIRE(block.clauses.size() == 1);
    const auto& update = std::get<UpdateClause>(block.clauses[0]);
    REQUIRE(update.fields.empty());
    REQUIRE(update.tuple_fields.empty());
    REQUIRE(update.merge_expr != nullptr);
}

TEST_CASE("Parse update = expr with argument") {
    const char* source = "prices[update = gen_prices(symbols)];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& stmt = result->statements.front();
    const auto& expr_stmt = std::get<ExprStmt>(stmt);
    const auto& block = require_block(require_expr(expr_stmt.expr));
    const auto& update = std::get<UpdateClause>(block.clauses[0]);
    REQUIRE(update.merge_expr != nullptr);
    // RHS must be a call expression
    const auto* call = std::get_if<CallExpr>(&update.merge_expr->node);
    REQUIRE(call != nullptr);
    REQUIRE(call->callee == "gen_prices");
}

TEST_CASE("Parse correlated subquery: scalar(...) holding an outer(...) capture") {
    const char* source =
        "supply[filter cost == scalar(t[filter k == outer(j), select { m = min(v) }])];";
    auto result = parse(source);
    REQUIRE(result.has_value());
    const auto& expr_stmt = std::get<ExprStmt>(result->statements.front());
    const auto& block = require_block(require_expr(expr_stmt.expr));
    const auto& filter = std::get<FilterClause>(block.clauses[0]);

    // cost == scalar(...)
    const auto& comparison = require_binary(require_expr(filter.predicate), BinaryOp::Eq);
    const auto* subquery = std::get_if<CallExpr>(&comparison.right->node);
    REQUIRE(subquery != nullptr);
    REQUIRE(subquery->callee == "scalar");
    REQUIRE(subquery->args.size() == 1);

    // The argument is the inner table expression, not a scalar expression.
    const auto& inner = require_block(require_expr(subquery->args[0]));
    const auto& capture = std::get<FilterClause>(inner.clauses[0]);

    // k == outer(j)
    const auto& equality = require_binary(require_expr(capture.predicate), BinaryOp::Eq);
    const auto* outer_call = std::get_if<CallExpr>(&equality.right->node);
    REQUIRE(outer_call != nullptr);
    REQUIRE(outer_call->callee == "outer");
    REQUIRE(outer_call->args.size() == 1);
    const auto* captured = std::get_if<IdentifierExpr>(&outer_call->args[0]->node);
    REQUIRE(captured != nullptr);
    REQUIRE(captured->name == "j");
}

TEST_CASE("Parse outer(...) capture does not shadow the outer join operator") {
    // `outer` stays a join keyword; only `outer(` in operand position is a capture.
    auto joined = parse("a outer join b on k;");
    REQUIRE(joined.has_value());
    const auto& expr_stmt = std::get<ExprStmt>(joined->statements.front());
    const auto* join = std::get_if<JoinExpr>(&require_expr(expr_stmt.expr).node);
    REQUIRE(join != nullptr);
    REQUIRE(join->kind == JoinKind::Outer);
}

TEST_CASE("Parse outer(...) capture requires a bare column name") {
    REQUIRE_FALSE(parse("t[filter k == outer(1 + 2)];").has_value());
    REQUIRE_FALSE(parse("t[filter k == outer()];").has_value());
}

TEST_CASE("Parse left(...) / right(...) side-qualified references in a join predicate") {
    auto result = parse("a join b on left(ts) >= right(start) && left(ts) < right(end);");
    REQUIRE(result.has_value());
    const auto& expr_stmt = std::get<ExprStmt>(result->statements.front());
    const auto* join = std::get_if<JoinExpr>(&require_expr(expr_stmt.expr).node);
    REQUIRE(join != nullptr);
    REQUIRE(join->keys.empty());  // a predicate, not an equikey
    REQUIRE(join->predicate.has_value());

    // left(ts) >= right(start)
    const auto& conjunction = require_binary(require_expr(*join->predicate), BinaryOp::And);
    const auto& first = require_binary(require_expr(conjunction.left), BinaryOp::Ge);
    const auto* lhs = std::get_if<CallExpr>(&first.left->node);
    REQUIRE(lhs != nullptr);
    REQUIRE(lhs->callee == "left");
    REQUIRE(lhs->args.size() == 1);
    const auto* lhs_col = std::get_if<IdentifierExpr>(&lhs->args[0]->node);
    REQUIRE(lhs_col != nullptr);
    REQUIRE(lhs_col->name == "ts");

    const auto* rhs = std::get_if<CallExpr>(&first.right->node);
    REQUIRE(rhs != nullptr);
    REQUIRE(rhs->callee == "right");
    const auto* rhs_col = std::get_if<IdentifierExpr>(&rhs->args[0]->node);
    REQUIRE(rhs_col != nullptr);
    REQUIRE(rhs_col->name == "start");
}

TEST_CASE("Parse left(...) / right(...) do not shadow the join operators") {
    // `left` and `right` stay join keywords; only the call form is an operand.
    for (const char* source : {"a left join b on k;", "a right join b on k;"}) {
        INFO(source);
        auto joined = parse(source);
        REQUIRE(joined.has_value());
        const auto& expr_stmt = std::get<ExprStmt>(joined->statements.front());
        const auto* join = std::get_if<JoinExpr>(&require_expr(expr_stmt.expr).node);
        REQUIRE(join != nullptr);
    }
    // A predicate followed by another join operator still parses as two joins.
    auto chained = parse("a join b on left(x) < right(y) left join c on k;");
    REQUIRE(chained.has_value());
}

TEST_CASE("Parse reports a failed left operand instead of building a null node") {
    // A primary that consumes tokens before failing used to leave its error
    // behind: the binary levels checked only their right operand, so the
    // operator that followed happily built a node with a null left child and
    // the real diagnostic was lost (surfacing much later as a lowering error,
    // or a crash on a walk that dereferenced it).
    for (const char* source : {"t[filter ^ < 5];", "t[filter ^ + 1 > 2];", "t[filter ^ * 2 == 4];",
                               "t[filter ^ && b];", "t[filter ^ || b];", "t[filter ^ != 1];"}) {
        INFO(source);
        auto result = parse(source);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().message.find("'^' must be followed by an identifier") !=
              std::string::npos);
    }
}

TEST_CASE("Parse left(...) / right(...) require a bare column name") {
    REQUIRE_FALSE(parse("a join b on left(1 + 2) < right(y);").has_value());
    REQUIRE_FALSE(parse("a join b on left() < right(y);").has_value());
    // `^name` is a scalar binding, never a column of either input.
    REQUIRE_FALSE(parse("a join b on left(^x) < right(y);").has_value());
    // An unclosed qualifier reports its own error rather than being swallowed
    // by the comparison that follows it.
    auto unclosed = parse("a join b on left(x < right(y);");
    REQUIRE_FALSE(unclosed.has_value());
    CHECK(unclosed.error().message.find("expected ')' after left(column)") != std::string::npos);
}

TEST_CASE("Parse map { } clause") {
    auto result = parse(R"(
files[map { source = path, out = `${dir}/${stem}.parquet` }];
)");
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 1);
    const auto& expr_stmt = std::get<ExprStmt>(result->statements[0]);
    const auto& block = require_block(*expr_stmt.expr);
    REQUIRE(block.clauses.size() == 1);
    const auto* map_clause = std::get_if<MapClause>(&block.clauses.front());
    REQUIRE(map_clause != nullptr);
    REQUIRE(map_clause->fields.size() == 2);
    CHECK(map_clause->fields[0].name == "source");
    CHECK(map_clause->fields[1].name == "out");
}

TEST_CASE("Parse leaves map { } placement to lowering") {
    // `map { }` must be the only clause of its block, which is a rule about
    // clause combinations like select/update exclusivity, so lowering checks it.
    auto result = parse("t[map { y = x }, filter y > 0];");
    REQUIRE(result.has_value());
}

TEST_CASE("Parse rejects a bare field in map { }") {
    REQUIRE_FALSE(parse("t[map { x }];").has_value());
}

// --- Namespaces --------------------------------------------------------------

TEST_CASE("Namespace block qualifies its declarations and is flattened") {
    auto result = parse(
        "namespace adbc {\n"
        "    extern type Connection from \"adbc.hpp\";\n"
        "    extern fn connect(driver: String) -> Connection from \"adbc.hpp\";\n"
        "    extern fn query(mutable db: Connection, sql: String) -> DataFrame from \"adbc.hpp\";\n"
        "    fn one(db: Connection) -> DataFrame { query(db, \"select 1\"); }\n"
        "}\n"
        "extern fn global_fn(x: Int) -> Int from \"g.hpp\";\n");
    REQUIRE(result.has_value());
    REQUIRE(result->statements.size() == 5);

    const auto& type_decl = std::get<ExternTypeDecl>(result->statements[0]);
    REQUIRE(type_decl.name == "adbc::Connection");
    REQUIRE(type_decl.scope == "adbc");

    const auto& connect = std::get<ExternDecl>(result->statements[1]);
    REQUIRE(connect.name == "adbc::connect");
    REQUIRE(connect.scope == "adbc");
    // `Connection` inside the block is the namespace's own type.
    REQUIRE(connect.return_type.resource == "adbc::Connection");

    const auto& query = std::get<ExternDecl>(result->statements[2]);
    REQUIRE(query.params[0].type.resource == "adbc::Connection");

    // A bare call to a sibling in the same source is qualified by parse().
    const auto& one = std::get<FunctionDecl>(result->statements[3]);
    REQUIRE(one.name == "adbc::one");
    REQUIRE(one.scope == "adbc");
    const auto& body = std::get<ExprStmt>(one.body.at(0));
    REQUIRE(std::get<CallExpr>(body.expr->node).callee == "adbc::query");

    const auto& global = std::get<ExternDecl>(result->statements[4]);
    REQUIRE(global.name == "global_fn");
    REQUIRE(global.scope.empty());
}

TEST_CASE("Namespace blocks nest, and 'a::b' is shorthand for nesting") {
    auto nested = parse(
        "namespace a { namespace b { extern fn f() -> Int from \"x.hpp\"; } "
        "extern fn g() -> Int from \"x.hpp\"; }");
    REQUIRE(nested.has_value());
    REQUIRE(std::get<ExternDecl>(nested->statements[0]).name == "a::b::f");
    REQUIRE(std::get<ExternDecl>(nested->statements[0]).scope == "a::b");
    REQUIRE(std::get<ExternDecl>(nested->statements[1]).name == "a::g");

    auto shorthand = parse("namespace a::b { extern fn f() -> Int from \"x.hpp\"; }");
    REQUIRE(shorthand.has_value());
    REQUIRE(std::get<ExternDecl>(shorthand->statements[0]).name == "a::b::f");
}

TEST_CASE("A namespace reopened merges; a qualified name declared twice is an error") {
    auto merged = parse(
        "namespace a { extern fn f() -> Int from \"x.hpp\"; }\n"
        "namespace a { extern fn g() -> Int from \"x.hpp\"; }\n");
    REQUIRE(merged.has_value());
    REQUIRE(merged->statements.size() == 2);

    auto duplicate = parse(
        "namespace a { extern fn f() -> Int from \"x.hpp\"; }\n"
        "namespace a { fn f() -> Int { 1; } }\n");
    REQUIRE_FALSE(duplicate.has_value());
    REQUIRE(duplicate.error().message == "'a::f' is already declared");
    REQUIRE(duplicate.error().line == 2);

    // Global declarations keep their old behaviour: the later one replaces.
    REQUIRE(parse("fn f() -> Int { 1; } fn f() -> Int { 2; }").has_value());
}

TEST_CASE("A namespace block holds declarations only") {
    auto let = parse("namespace a { let x = 1; }");
    REQUIRE_FALSE(let.has_value());
    REQUIRE(let.error().message.find("may appear in a namespace block") != std::string::npos);

    auto using_inside = parse("namespace a { using b; }");
    REQUIRE_FALSE(using_inside.has_value());
    REQUIRE(using_inside.error().message.find("'using' is not supported") != std::string::npos);

    auto unclosed = parse("namespace a { extern fn f() -> Int from \"x.hpp\";");
    REQUIRE_FALSE(unclosed.has_value());
    REQUIRE(unclosed.error().message == "expected '}' to close namespace 'a'");
}

TEST_CASE("Qualified calls parse as one callee string") {
    auto result = parse("let t = adbc::query(db, \"select 1\", params = p);");
    REQUIRE(result.has_value());
    const auto& let = std::get<LetStmt>(result->statements[0]);
    const auto& call = std::get<CallExpr>(let.value->node);
    REQUIRE(call.callee == "adbc::query");
    REQUIRE(call.args.size() == 2);
    REQUIRE(call.named_args.size() == 1);

    auto deep = parse("a::b::c(1);");
    REQUIRE(deep.has_value());
    const auto& deep_call = std::get<CallExpr>(std::get<ExprStmt>(deep->statements[0]).expr->node);
    REQUIRE(deep_call.callee == "a::b::c");

    // A leading `::` names the global function and stays on the callee until
    // names are resolved.
    auto global = parse("::f(1);");
    REQUIRE(global.has_value());
    REQUIRE(std::get<CallExpr>(std::get<ExprStmt>(global->statements[0]).expr->node).callee ==
            "::f");
}

TEST_CASE("Qualified call inside a filter clause") {
    auto result = parse("t[filter x > geo::distance(lat, lon)];");
    REQUIRE(result.has_value());
    const auto& block = std::get<BlockExpr>(std::get<ExprStmt>(result->statements[0]).expr->node);
    const auto& filter = std::get<FilterClause>(block.clauses.at(0));
    const auto& cmp = std::get<BinaryExpr>(filter.predicate->node);
    REQUIRE(std::get<CallExpr>(cmp.right->node).callee == "geo::distance");
}

TEST_CASE("A qualified name must be called") {
    auto bare = parse("let x = adbc::query;");
    REQUIRE_FALSE(bare.has_value());
    REQUIRE(bare.error().message.find("'adbc::query' is a qualified name and must be called") !=
            std::string::npos);

    auto caret = parse("t[select { y = ^a::b }];");
    REQUIRE_FALSE(caret.has_value());
    REQUIRE(caret.error().message == "'^' cannot be applied to a qualified name");
}

TEST_CASE("Qualified resource types in signatures") {
    auto result = parse(
        "fn f(mutable db: adbc::Connection) -> adbc::Connection { db; }\n"
        "namespace adbc { extern type Connection from \"adbc.hpp\";\n"
        "  extern fn g(db: ::Connection) -> Int from \"adbc.hpp\"; }\n");
    REQUIRE(result.has_value());
    const auto& f = std::get<FunctionDecl>(result->statements[0]);
    REQUIRE(f.params[0].type.resource == "adbc::Connection");
    REQUIRE(f.return_type.resource == "adbc::Connection");
    // `::Connection` is the global type even inside a namespace declaring one.
    const auto& g = std::get<ExternDecl>(result->statements[2]);
    REQUIRE(g.params[0].type.resource == "Connection");
}

TEST_CASE("Parse using declarations") {
    auto result = parse("using adbc;\nusing adbc::query;\n");
    REQUIRE(result.has_value());
    REQUIRE(std::get<UsingDecl>(result->statements[0]).target == "adbc");
    REQUIRE(std::get<UsingDecl>(result->statements[1]).target == "adbc::query");
    REQUIRE(std::get<UsingDecl>(result->statements[1]).start_line == 2);
}

TEST_CASE("'namespace' and 'using' are contextual: they still work as names") {
    auto column = parse("t[select { namespace, using }];");
    REQUIRE(column.has_value());
    auto binding = parse("let namespace = 1;\nnamespace + 1;\nusing;");
    REQUIRE(binding.has_value());
    REQUIRE(binding->statements.size() == 3);
    auto call = parse("t[filter namespace == using];");
    REQUIRE(call.has_value());
}

TEST_CASE("'::' in a model formula is a clear error") {
    auto result = parse("t[model { y ~ a::b }];");
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().message.find("'::' is not a formula operator") != std::string::npos);
    // The single-colon interaction still parses.
    REQUIRE(parse("t[model { y ~ a:b }];").has_value());
}

TEST_CASE("Stream sink may be qualified") {
    auto result = parse(
        "Stream { source = udp::recv(9001), transform = [select { x }], "
        "sink = udp::send(\"127.0.0.1\", 9002) };");
    REQUIRE(result.has_value());
    const auto& stream = std::get<StreamExpr>(std::get<ExprStmt>(result->statements[0]).expr->node);
    REQUIRE(stream.sink_callee == "udp::send");
    REQUIRE(std::get<CallExpr>(stream.source->node).callee == "udp::recv");
}

TEST_CASE("A qualified declaration name is shorthand for a namespace block") {
    auto result = parse(
        "extern type adbc::Connection from \"adbc.hpp\";\n"
        "extern fn adbc::connect(driver: String) -> Connection from \"adbc.hpp\";\n"
        "fn util::inc(x: Int) -> Int { twice(x); }\n"
        "fn util::twice(x: Int) -> Int { x * 2; }\n"
        "extern fn plain(x: Int) -> Int from \"p.hpp\";\n");
    REQUIRE(result.has_value());
    const auto& type_decl = std::get<ExternTypeDecl>(result->statements[0]);
    REQUIRE(type_decl.name == "adbc::Connection");
    REQUIRE(type_decl.scope == "adbc");
    const auto& connect = std::get<ExternDecl>(result->statements[1]);
    REQUIRE(connect.name == "adbc::connect");
    REQUIRE(connect.scope == "adbc");
    REQUIRE(connect.return_type.resource == "adbc::Connection");
    const auto& inc = std::get<FunctionDecl>(result->statements[2]);
    REQUIRE(inc.scope == "util");
    REQUIRE(std::get<CallExpr>(std::get<ExprStmt>(inc.body[0]).expr->node).callee == "util::twice");
    // The enclosing scope is restored after a qualified declaration.
    REQUIRE(std::get<ExternDecl>(result->statements[4]).scope.empty());

    auto duplicate = parse(
        "namespace csv { extern fn read(p: String) -> DataFrame from \"csv.hpp\"; }\n"
        "extern fn csv::read(p: String) -> DataFrame from \"csv.hpp\";\n");
    REQUIRE_FALSE(duplicate.has_value());
    REQUIRE(duplicate.error().message == "'csv::read' is already declared");
}

TEST_CASE("A type name that is not a cast says which casts exist") {
    for (const char* src : {"t[update { b = Bool(x) }];", "t[update { b = Timestamp(x) }];"}) {
        auto result = ibex::parser::parse(src);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().message.find("is a type, not a cast") != std::string::npos);
        CHECK(result.error().message.find("String(x)") != std::string::npos);
    }
    CHECK(ibex::parser::parse("t[update { s = String(x) }];").has_value());
    CHECK_FALSE(ibex::parser::parse("t[update { s = String x }];").has_value());
}

TEST_CASE("A cast of NULL is a typed NULL literal") {
    // `T(NULL)` is a literal of T's type, not a cast of an untyped NULL.
    const auto literal_of = [](const char* src) {
        auto result = parse(src);
        REQUIRE(result.has_value());
        const auto& let = std::get<LetStmt>(result->statements.front());
        const auto* lit = std::get_if<LiteralExpr>(&let.value->node);
        REQUIRE(lit != nullptr);
        const auto* null = std::get_if<ibex::NullScalar>(&lit->value);
        REQUIRE(null != nullptr);
        return *null;
    };
    CHECK(literal_of("let a = Int64(NULL);").kind == ibex::ScalarKind::Int);
    CHECK(literal_of("let a = Int(NULL);").kind == ibex::ScalarKind::Int);
    CHECK(literal_of("let a = Float32(NULL);").kind == ibex::ScalarKind::Double);
    CHECK(literal_of("let a = Date(NULL);").kind == ibex::ScalarKind::Date);
    CHECK(literal_of("let a = String(NULL);").kind == ibex::ScalarKind::String);
    const auto dec = literal_of("let a = Decimal(NULL, 10, 2);");
    CHECK(dec.kind == ibex::ScalarKind::Decimal);
    CHECK(dec.decimal == ibex::DecimalType{.precision = 10, .scale = 2});
}
