// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Parser: Ibex source text -> Program AST (ast.hpp).
//
// How parsing happens
// -------------------
// parse() runs three passes:
//   1. tokenize() (lexer.cpp) turns the whole source into a token vector up
//      front. Lexing never fails outright: bad input becomes a
//      TokenKind::Error token, which the parser reports when it reaches it.
//   2. Parser, a hand-written recursive-descent parser over that vector, with
//      one token of lookahead (peek / peek_next) and no backtracking. It stops
//      at the first error: the failing routine stores it in `error_` and
//      returns nullptr / nullopt, every caller propagates that unchanged, and
//      parse_program() turns it into the std::unexpected result. There is no
//      error recovery.
//   3. analyze_effects() (effects.cpp) checks effect annotations over the
//      finished Program. It can still reject a program that parsed correctly.
//
// Expression precedence, loosest to tightest (one routine per level; binary
// levels loop, so they are left-associative):
//   parse_join        a join b on ...   (inner/left/right/outer/semi/anti)
//   parse_or          ||
//   parse_and         &&
//   parse_equality    == !=
//   parse_comparison  < <= > >=, and postfix `is [not] null`
//   parse_term        + -
//   parse_factor      * / %
//   parse_unary       prefix - !   (-<numeric literal> is folded into the literal)
//   parse_postfix     expr[clause, ...]  and  expr as Type / expr as { schema }
//   parse_primary     literals, identifiers, calls, (..)/{..} groups, case,
//                     [..] arrays, Table(..), stream, ^name, left()/right()/outer()
//
// Shape of a parse
// ----------------
//   Program { vector<Stmt> }
//   Stmt = ExternDecl | FunctionDecl | LetStmt | TupleLetStmt | ExprStmt | ImportDecl
//          | ExternTypeDecl | UsingDecl
//     `namespace a { ... }` is not a statement: its declarations are appended
//     with qualified names (`a::f`, scope "a") and the block is dropped.
//     Qualified names (`a::f(...)`) are plain strings in CallExpr::callee.
//     Every statement ends in ';' (except FunctionDecl, which ends at its
//     closing '}') and records its start_line/end_line.
//     FunctionDecl bodies are vector<FnStmt> (let / tuple-let / expression
//     only; no nested fn, extern or control flow).
//   Expr { variant node }: a tree owned through ExprPtr (unique_ptr<Expr>).
//     Operators become UnaryExpr / BinaryExpr. Parentheses are kept as
//     GroupExpr rather than dropped.
//   A query is a BlockExpr: a base expression plus a vector<Clause>
//   (filter, select, update, by, order, window, ...) in source order. So
//   `t[filter x > 0, select {x}]` parses as BlockExpr{ base = t,
//   clauses = [FilterClause, SelectClause] }. Chained brackets nest:
//   `t[..][..]` is a BlockExpr whose base is another BlockExpr. Which clauses
//   may share a block (e.g. `map { }` must be alone) is checked in lowering.
//
// The AST is purely syntactic. Names are not resolved and nothing is type- or
// schema-checked here. Some decisions are made later in lower.cpp, e.g.
// whether left()/right() is actually inside a join predicate. The parser does
// a few syntactic desugarings: interpolated backtick strings
// `a${e}b` become CallExpr "__interp"(a, e, b) (the embedded expressions are
// re-lexed and parsed by a sub-Parser), `as { .. }` becomes
// `as DataFrame<{ .. }>`, and negated numeric literals are folded.

#include <ibex/core/asof.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/enums.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/format.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/parser/ast.hpp>
#include <ibex/parser/effects.hpp>
#include <ibex/parser/lexer.hpp>
#include <ibex/parser/names.hpp>
#include <ibex/parser/parser.hpp>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <expected>
#include <limits>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <span>
#include <string>
#include <system_error>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::parser {

namespace {

class Parser {
   public:
    explicit Parser(std::vector<Token> tokens) : tokens_(std::move(tokens)) {}

    auto parse_program() -> std::expected<Program, ParseError> {
        Program program;
        while (!is_at_end()) {
            if (peek().kind == TokenKind::Error) {
                return std::unexpected(make_error(
                    peek(), ibex::formatting::format("invalid token {}", format_token(peek()))));
            }
            if (check_contextual("namespace", TokenKind::Identifier)) {
                advance();
                if (!parse_namespace_block(program.statements)) {
                    return std::unexpected(error_);
                }
                continue;
            }
            auto stmt = parse_statement();
            if (!stmt.has_value()) {
                return std::unexpected(error_);
            }
            program.statements.push_back(std::move(*stmt));
        }
        return program;
    }

   private:
    /// `word` is a contextual keyword here: an identifier spelled `word` and
    /// followed by a token of kind `next`. Everywhere else it stays a name.
    [[nodiscard]] auto check_contextual(std::string_view word, TokenKind next) const -> bool {
        return check(TokenKind::Identifier) && peek().lexeme == word && peek_next().kind == next;
    }

    /// `name` inside the namespace being parsed (`a::b::name`), or `name`
    /// itself at global scope.
    [[nodiscard]] auto qualify(std::string_view name) const -> std::string {
        if (current_namespace_.empty()) {
            return std::string(name);
        }
        return current_namespace_ + "::" + std::string(name);
    }

    /// The `::name` parts after an identifier that was just consumed, appended
    /// to `name`. `a::b::c` reads as one name.
    auto parse_qualified_rest(std::string name) -> std::optional<std::string> {
        while (match(TokenKind::ColonColon)) {
            auto part = consume_identifier("expected a name after '::'");
            if (!part.has_value()) {
                return std::nullopt;
            }
            name += "::";
            name += *part;
        }
        return name;
    }

    /// Sets the namespace being parsed for one declaration, restoring the
    /// enclosing one when it goes out of scope.
    class NamespaceGuard {
       public:
        NamespaceGuard(std::string& current, std::string scope)
            : current_(&current), saved_(std::exchange(current, std::move(scope))) {}
        NamespaceGuard(const NamespaceGuard&) = delete;
        NamespaceGuard(NamespaceGuard&&) = delete;
        auto operator=(const NamespaceGuard&) -> NamespaceGuard& = delete;
        auto operator=(NamespaceGuard&&) -> NamespaceGuard& = delete;
        ~NamespaceGuard() { *current_ = std::move(saved_); }

       private:
        std::string* current_;
        std::string saved_;
    };

    /// The namespace part of a qualified declaration name (`a::b` for
    /// `a::b::f`); empty for an unqualified one.
    static auto scope_of(const std::string& name) -> std::string {
        const auto cut = name.rfind("::");
        return cut == std::string::npos ? std::string{} : name.substr(0, cut);
    }

    /// The full name a declaration named `first` (just consumed) declares. It
    /// may be qualified, `extern fn csv::read(...)` being shorthand for the
    /// same declaration in `namespace csv { ... }`.
    auto parse_declared_name(std::string first) -> std::optional<std::string> {
        auto name = parse_qualified_rest(std::move(first));
        if (!name.has_value()) {
            return std::nullopt;
        }
        return qualify(*name);
    }

    /// `namespace a::b { decl... }`, with `namespace` already consumed. The
    /// block is flattened: each declaration is appended to `out` with its name
    /// qualified, and nothing of the block itself remains.
    auto parse_namespace_block(std::vector<Stmt>& out) -> bool {
        auto first = consume_identifier("expected a namespace name after 'namespace'");
        if (!first.has_value()) {
            return false;
        }
        auto name = parse_qualified_rest(std::move(*first));
        if (!name.has_value()) {
            return false;
        }
        if (!consume(TokenKind::LBrace, "expected '{' after namespace name")) {
            return false;
        }
        const std::string saved = current_namespace_;
        current_namespace_ = qualify(*name);
        while (!check(TokenKind::RBrace) && !is_at_end()) {
            if (check_contextual("namespace", TokenKind::Identifier)) {
                advance();
                if (!parse_namespace_block(out)) {
                    return false;
                }
                continue;
            }
            std::optional<Stmt> decl;
            if (match(TokenKind::KeywordExtern)) {
                decl = parse_extern_decl();
            } else if (match(TokenKind::KeywordFn)) {
                decl = parse_fn_decl();
            } else if (check_contextual("using", TokenKind::Identifier)) {
                error_ = make_error(peek(), "'using' is not supported inside a namespace block");
                return false;
            } else {
                error_ = make_error(peek(),
                                    "only 'fn', 'extern fn', 'extern type' and 'namespace' "
                                    "declarations may appear in a namespace block");
                return false;
            }
            if (!decl.has_value()) {
                return false;
            }
            out.push_back(std::move(*decl));
        }
        if (!consume(TokenKind::RBrace, "expected '}' to close namespace '" + *name + "'")) {
            return false;
        }
        current_namespace_ = saved;
        return true;
    }

    /// `using a::b;` with `using` already consumed.
    auto parse_using_decl() -> std::optional<Stmt> {
        const std::size_t start_line = previous().line;
        auto first = consume_identifier("expected a name after 'using'");
        if (!first.has_value()) {
            return std::nullopt;
        }
        auto target = parse_qualified_rest(std::move(*first));
        if (!target.has_value()) {
            return std::nullopt;
        }
        if (!consume(TokenKind::Semicolon, "expected ';' after using declaration")) {
            return std::nullopt;
        }
        return UsingDecl{
            .target = std::move(*target),
            .start_line = start_line,
            .end_line = previous().line,
        };
    }

    /// Record a declaration named `name` (already qualified). A name declared in
    /// a namespace has exactly one declaration: no overloads, and no silent
    /// replacement when two blocks of the same namespace both declare it.
    auto declare(std::string_view name, const Token& at,
                 robin_hood::unordered_set<std::string>& names) -> bool {
        const bool fresh = names.insert(std::string(name)).second;
        if (!fresh && !current_namespace_.empty()) {
            error_ = make_error(at, "'" + std::string(name) + "' is already declared");
            return false;
        }
        return true;
    }

    auto parse_statement() -> std::optional<Stmt> {
        if (check_contextual("using", TokenKind::Identifier)) {
            advance();
            return parse_using_decl();
        }
        if (match(TokenKind::KeywordExtern)) {
            return parse_extern_decl();
        }
        if (match(TokenKind::KeywordImport)) {
            return parse_import_decl();
        }
        if (match(TokenKind::KeywordFn)) {
            return parse_fn_decl();
        }
        if (match(TokenKind::KeywordLet)) {
            return parse_let_stmt();
        }
        return parse_expr_stmt();
    }

    /// Parse `import "name";` or `import name;`.
    ///
    /// The name identifies a library file (<name>.ibex) that the REPL will
    /// locate on the import search path and process automatically.
    auto parse_import_decl() -> std::optional<Stmt> {
        const std::size_t start_line = previous().line;
        std::string name;
        if (match(TokenKind::StringLiteral)) {
            name = unescape_string(previous().lexeme);
            // Strip any ".ibex" suffix so both `import "csv"` and
            // `import "csv.ibex"` are equivalent.
            constexpr std::string_view suffix = ".ibex";
            if (name.size() > suffix.size() && name.substr(name.size() - suffix.size()) == suffix) {
                name.resize(name.size() - suffix.size());
            }
        } else {
            auto ident = consume_identifier("expected module name after 'import'");
            if (!ident.has_value()) {
                return std::nullopt;
            }
            name = std::move(*ident);
        }
        if (!consume(TokenKind::Semicolon, "expected ';' after import declaration")) {
            return std::nullopt;
        }
        return ImportDecl{
            .name = std::move(name),
            .start_line = start_line,
            .end_line = previous().line,
        };
    }

    auto parse_extern_decl() -> std::optional<Stmt> {
        const std::size_t start_line = previous().line;
        // `type` is contextual here, not a keyword: scripts keep using it as
        // a column or binding name everywhere else.
        if (check(TokenKind::Identifier) && peek().lexeme == "type") {
            advance();
            return parse_extern_type_decl(start_line);
        }
        if (!consume(TokenKind::KeywordFn, "expected 'fn' or 'type' after 'extern'")) {
            return std::nullopt;
        }
        auto name = consume_identifier("expected extern function name");
        if (!name.has_value()) {
            return std::nullopt;
        }
        auto full_name = parse_declared_name(std::move(*name));
        if (!full_name.has_value()) {
            return std::nullopt;
        }
        *name = std::move(*full_name);
        // The rest of the declaration is parsed in the namespace it declares
        // into, so `extern fn adbc::connect(...) -> Connection` names
        // `adbc::Connection`.
        const NamespaceGuard in_scope(current_namespace_, scope_of(*name));
        if (!declare(*name, previous(), declared_functions_)) {
            return std::nullopt;
        }
        if (!consume(TokenKind::LParen, "expected '(' after extern function name")) {
            return std::nullopt;
        }
        std::vector<Param> params;
        if (!check(TokenKind::RParen)) {
            do {
                auto param = parse_param(/*allow_resource=*/true, /*is_extern=*/true);
                if (!param.has_value()) {
                    return std::nullopt;
                }
                params.push_back(std::move(*param));
            } while (match(TokenKind::Comma) && !check(TokenKind::RParen));
        }
        if (!validate_param_defaults(params)) {
            return std::nullopt;
        }
        if (!consume(TokenKind::RParen, "expected ')' after parameter list")) {
            return std::nullopt;
        }
        if (!consume(TokenKind::Arrow, "expected '->' after extern parameter list")) {
            return std::nullopt;
        }
        auto return_type = parse_type(/*allow_resource=*/true);
        if (!return_type.has_value()) {
            return std::nullopt;
        }
        std::optional<std::vector<EffectSpec>> effects;
        if (!parse_optional_effects(effects)) {
            return std::nullopt;
        }
        if (!consume(TokenKind::KeywordFrom, "expected 'from' before extern source")) {
            return std::nullopt;
        }
        if (!consume(TokenKind::StringLiteral, "expected string literal after 'from'")) {
            return std::nullopt;
        }
        std::string source_path = unescape_string(previous().lexeme);
        if (!consume(TokenKind::Semicolon, "expected ';' after extern declaration")) {
            return std::nullopt;
        }
        return ExternDecl{
            .name = std::move(*name),
            .params = std::move(params),
            .return_type = std::move(*return_type),
            .effects = std::move(effects),
            .source_path = std::move(source_path),
            .start_line = start_line,
            .end_line = previous().line,
            .scope = current_namespace_,
        };
    }

    auto parse_extern_type_decl(std::size_t start_line) -> std::optional<Stmt> {
        auto name = consume_identifier("expected type name after 'extern type'");
        if (!name.has_value()) {
            return std::nullopt;
        }
        auto full_name = parse_declared_name(std::move(*name));
        if (!full_name.has_value()) {
            return std::nullopt;
        }
        *name = std::move(*full_name);
        // The rest of the declaration is parsed in the namespace it declares
        // into, so `extern fn adbc::connect(...) -> Connection` names
        // `adbc::Connection`.
        const NamespaceGuard in_scope(current_namespace_, scope_of(*name));
        if (!declare(*name, previous(), declared_types_)) {
            return std::nullopt;
        }
        if (!consume(TokenKind::KeywordFrom, "expected 'from' after extern type name")) {
            return std::nullopt;
        }
        if (!consume(TokenKind::StringLiteral, "expected string literal after 'from'")) {
            return std::nullopt;
        }
        std::string source_path = unescape_string(previous().lexeme);
        if (!consume(TokenKind::Semicolon, "expected ';' after extern type declaration")) {
            return std::nullopt;
        }
        return ExternTypeDecl{
            .name = std::move(*name),
            .source_path = std::move(source_path),
            .start_line = start_line,
            .end_line = previous().line,
            .scope = current_namespace_,
        };
    }

    auto parse_fn_decl() -> std::optional<Stmt> {
        const std::size_t start_line = previous().line;
        auto name = consume_identifier("expected function name");
        if (!name.has_value()) {
            return std::nullopt;
        }
        auto full_name = parse_declared_name(std::move(*name));
        if (!full_name.has_value()) {
            return std::nullopt;
        }
        *name = std::move(*full_name);
        // The rest of the declaration is parsed in the namespace it declares
        // into, so `extern fn adbc::connect(...) -> Connection` names
        // `adbc::Connection`.
        const NamespaceGuard in_scope(current_namespace_, scope_of(*name));
        if (!declare(*name, previous(), declared_functions_)) {
            return std::nullopt;
        }
        if (!consume(TokenKind::LParen, "expected '(' after function name")) {
            return std::nullopt;
        }
        std::vector<Param> params;
        if (!check(TokenKind::RParen)) {
            do {
                auto param = parse_param(/*allow_resource=*/true);
                if (!param.has_value()) {
                    return std::nullopt;
                }
                if (param->type.kind == Type::Kind::Resource && param->default_value != nullptr) {
                    error_ = make_error(previous(), "resource parameter '" + param->name +
                                                        "' cannot have a default value");
                    return std::nullopt;
                }
                params.push_back(std::move(*param));
            } while (match(TokenKind::Comma) && !check(TokenKind::RParen));
        }
        if (!validate_param_defaults(params)) {
            return std::nullopt;
        }
        if (!consume(TokenKind::RParen, "expected ')' after parameter list")) {
            return std::nullopt;
        }
        if (!consume(TokenKind::Arrow, "expected '->' after parameter list")) {
            return std::nullopt;
        }
        auto return_type = parse_type(/*allow_resource=*/true);
        if (!return_type.has_value()) {
            return std::nullopt;
        }
        std::optional<std::vector<EffectSpec>> effects;
        if (!parse_optional_effects(effects)) {
            return std::nullopt;
        }
        if (!consume(TokenKind::LBrace, "expected '{' to start function body")) {
            return std::nullopt;
        }
        std::vector<FnStmt> body;
        while (!check(TokenKind::RBrace) && !is_at_end()) {
            if (match(TokenKind::KeywordExtern)) {
                error_ = make_error(previous(), "extern not allowed inside function body");
                return std::nullopt;
            }
            if (match(TokenKind::KeywordFn)) {
                error_ = make_error(previous(), "nested function not supported");
                return std::nullopt;
            }
            if (match(TokenKind::KeywordLet)) {
                auto stmt = parse_let_stmt();
                if (!stmt.has_value()) {
                    return std::nullopt;
                }
                if (std::holds_alternative<TupleLetStmt>(*stmt)) {
                    body.emplace_back(std::get<TupleLetStmt>(std::move(*stmt)));
                } else {
                    body.emplace_back(std::get<LetStmt>(std::move(*stmt)));
                }
            } else {
                auto stmt = parse_expr_stmt();
                if (!stmt.has_value()) {
                    return std::nullopt;
                }
                body.emplace_back(std::get<ExprStmt>(std::move(*stmt)));
            }
        }
        if (!consume(TokenKind::RBrace, "expected '}' after function body")) {
            return std::nullopt;
        }
        return FunctionDecl{
            .name = std::move(*name),
            .params = std::move(params),
            .return_type = std::move(*return_type),
            .effects = std::move(effects),
            .body = std::move(body),
            .start_line = start_line,
            .end_line = previous().line,
            .scope = current_namespace_,
        };
    }

    auto parse_optional_effects(std::optional<std::vector<EffectSpec>>& out) -> bool {
        out.reset();
        if (!check(TokenKind::Identifier) || peek().lexeme != "effects") {
            return true;
        }
        advance();  // consume "effects"
        if (!consume(TokenKind::LBrace, "expected '{' after effects")) {
            return false;
        }
        std::vector<EffectSpec> effects;
        robin_hood::unordered_set<std::string> seen;
        if (!check(TokenKind::RBrace)) {
            do {
                auto spec = parse_effect_spec();
                if (!spec.has_value()) {
                    return false;
                }
                const auto key = effect_dedup_key(*spec);
                if (!seen.insert(key).second) {
                    error_ = make_error(previous(), "duplicate effect annotation: " + key);
                    return false;
                }
                effects.push_back(std::move(*spec));
            } while (match(TokenKind::Comma) && !check(TokenKind::RBrace));
        }
        if (!consume(TokenKind::RBrace, "expected '}' after effects")) {
            return false;
        }
        out = std::move(effects);
        return true;
    }

    auto parse_effect_spec() -> std::optional<EffectSpec> {
        if (!consume(TokenKind::Identifier, "expected effect name")) {
            return std::nullopt;
        }
        const std::string effect_name{previous().lexeme};
        auto kind = effect_kind_from_name(effect_name);
        if (!kind.has_value()) {
            error_ = make_error(previous(), "unknown effect kind '" + effect_name + "'");
            return std::nullopt;
        }
        EffectSpec spec{.kind = *kind, .resource = std::nullopt};

        const bool takes_resource =
            spec.kind == EffectKind::IoRead || spec.kind == EffectKind::IoWrite;

        if (match(TokenKind::LParen)) {
            if (takes_resource) {
                if (!consume(TokenKind::StringLiteral,
                             "expected string resource in io_read/io_write effect")) {
                    return std::nullopt;
                }
                spec.resource = unescape_string(previous().lexeme);
            } else {
                error_ =
                    make_error(previous(), "effect '" + effect_name + "' does not take arguments");
                return std::nullopt;
            }
            if (!consume(TokenKind::RParen, "expected ')' after effect argument")) {
                return std::nullopt;
            }
        }

        return spec;
    }

    auto parse_param(bool allow_resource = false, bool is_extern = false) -> std::optional<Param> {
        Param::Effect effect = Param::Effect::Const;
        if (check(TokenKind::Identifier) && peek_next().kind == TokenKind::Identifier) {
            if (auto parsed = param_effect_from_name(peek().lexeme); parsed.has_value()) {
                effect = *parsed;
                advance();
            }
        }

        // An extern function has no body in which `by` could be read as a clause.
        auto param_name = is_extern && match(TokenKind::KeywordBy)
                              ? std::optional{std::string(previous().lexeme)}
                              : consume_identifier("expected parameter name");
        if (!param_name.has_value()) {
            return std::nullopt;
        }
        if (!consume(TokenKind::Colon, "expected ':' after parameter name")) {
            return std::nullopt;
        }
        auto param_type = parse_type(allow_resource);
        if (!param_type.has_value()) {
            return std::nullopt;
        }
        ExprPtr default_value;
        if (match(TokenKind::Eq)) {
            default_value = parse_expression();
            if (!default_value) {
                return std::nullopt;
            }
        }
        return Param{
            .name = std::move(*param_name),
            .type = std::move(*param_type),
            .default_value = std::move(default_value),
            .effect = effect,
        };
    }

    static auto effect_kind_from_name(std::string_view name) -> std::optional<EffectKind> {
        if (name == "io_read")
            return EffectKind::IoRead;
        if (name == "io_write")
            return EffectKind::IoWrite;
        if (name == "nondet")
            return EffectKind::Nondet;
        if (name == "state")
            return EffectKind::State;
        if (name == "blocking")
            return EffectKind::Blocking;
        if (name == "may_fail")
            return EffectKind::MayFail;
        return std::nullopt;
    }

    static auto effect_dedup_key(const EffectSpec& spec) -> std::string {
        const auto kind_name = [](EffectKind kind) -> std::string_view {
            switch (kind) {
                case EffectKind::IoRead:
                    return "io_read";
                case EffectKind::IoWrite:
                    return "io_write";
                case EffectKind::Nondet:
                    return "nondet";
                case EffectKind::State:
                    return "state";
                case EffectKind::Blocking:
                    return "blocking";
                case EffectKind::MayFail:
                    return "may_fail";
            }
            return "unknown";
        };

        std::string key(kind_name(spec.kind));
        if (spec.resource.has_value()) {
            key.append("(").append(*spec.resource).append(")");
        }
        return key;
    }

    static auto param_effect_from_name(std::string_view name) -> std::optional<Param::Effect> {
        if (name == "const") {
            return Param::Effect::Const;
        }
        if (name == "mutable") {
            return Param::Effect::Mutable;
        }
        if (name == "consume") {
            return Param::Effect::Consume;
        }
        return std::nullopt;
    }

    auto parse_let_stmt() -> std::optional<Stmt> {
        const std::size_t start_line = previous().line;
        const bool is_mut = match(TokenKind::KeywordMut);

        // Tuple destructuring: let (a, b, ...) = expr;
        if (match(TokenKind::LParen)) {
            std::vector<std::string> names;
            do {
                auto n = consume_identifier("expected identifier in tuple binding");
                if (!n.has_value()) {
                    return std::nullopt;
                }
                names.push_back(std::move(*n));
            } while (match(TokenKind::Comma) && !check(TokenKind::RParen));
            if (!consume(TokenKind::RParen, "expected ')' after tuple binding names")) {
                return std::nullopt;
            }
            if (!consume(TokenKind::Eq, "expected '=' after tuple binding")) {
                return std::nullopt;
            }
            auto value = parse_expression();
            if (!value) {
                return std::nullopt;
            }
            if (!consume(TokenKind::Semicolon, "expected ';' after tuple let binding")) {
                return std::nullopt;
            }
            return TupleLetStmt{
                .is_mut = is_mut,
                .names = std::move(names),
                .value = std::move(value),
                .start_line = start_line,
                .end_line = previous().line,
            };
        }

        auto name = consume_identifier("expected identifier after 'let'");
        if (!name.has_value()) {
            return std::nullopt;
        }
        std::optional<Type> annotated_type;
        if (match(TokenKind::Colon)) {
            auto parsed_type = parse_type();
            if (!parsed_type.has_value()) {
                return std::nullopt;
            }
            annotated_type = std::move(*parsed_type);
        }
        if (!consume(TokenKind::Eq, "expected '=' after let binding")) {
            return std::nullopt;
        }
        auto value = parse_expression();
        if (!value) {
            return std::nullopt;
        }
        if (!consume(TokenKind::Semicolon, "expected ';' after let binding")) {
            return std::nullopt;
        }
        return LetStmt{
            .is_mut = is_mut,
            .name = std::move(*name),
            .type = std::move(annotated_type),
            .value = std::move(value),
            .start_line = start_line,
            .end_line = previous().line,
        };
    }

    auto parse_expr_stmt() -> std::optional<Stmt> {
        const std::size_t start_line = peek().line;
        auto expr = parse_expression();
        if (!expr) {
            return std::nullopt;
        }
        if (!check(TokenKind::Semicolon)) {
            error_ =
                make_error(peek(), ibex::formatting::format("unexpected token {} after expression",
                                                            format_token(peek())));
            return std::nullopt;
        }
        if (!consume(TokenKind::Semicolon, "expected ';' after expression")) {
            return std::nullopt;
        }
        return ExprStmt{
            .expr = std::move(expr),
            .start_line = start_line,
            .end_line = previous().line,
        };
    }

    auto parse_expression() -> ExprPtr { return parse_join(); }

    auto parse_join() -> ExprPtr {
        auto expr = parse_or();
        if (!expr) {
            return nullptr;
        }
        while (true) {
            JoinKind kind{};
            AsofOptions asof;
            if (match(TokenKind::KeywordJoin)) {
                kind = JoinKind::Inner;
            } else if (match(TokenKind::KeywordLeft)) {
                if (!consume(TokenKind::KeywordJoin, "expected 'join' after 'left'")) {
                    return nullptr;
                }
                kind = JoinKind::Left;
            } else if (match(TokenKind::KeywordRight)) {
                if (!consume(TokenKind::KeywordJoin, "expected 'join' after 'right'")) {
                    return nullptr;
                }
                kind = JoinKind::Right;
            } else if (match(TokenKind::KeywordOuter)) {
                if (!consume(TokenKind::KeywordJoin, "expected 'join' after 'outer'")) {
                    return nullptr;
                }
                kind = JoinKind::Outer;
            } else if (match(TokenKind::KeywordSemi)) {
                if (!consume(TokenKind::KeywordJoin, "expected 'join' after 'semi'")) {
                    return nullptr;
                }
                kind = JoinKind::Semi;
            } else if (match(TokenKind::KeywordAnti)) {
                if (!consume(TokenKind::KeywordJoin, "expected 'join' after 'anti'")) {
                    return nullptr;
                }
                kind = JoinKind::Anti;
            } else if (match(TokenKind::KeywordCross)) {
                if (!consume(TokenKind::KeywordJoin, "expected 'join' after 'cross'")) {
                    return nullptr;
                }
                kind = JoinKind::Cross;
            } else if (check_contextual("nearest", TokenKind::KeywordJoin)) {
                advance();
                advance();
                kind = JoinKind::Asof;
                asof.direction = AsofDirection::Nearest;
            } else if (check_contextual("forward", TokenKind::KeywordAsof)) {
                advance();
                advance();
                if (!consume(TokenKind::KeywordJoin, "expected 'join' after 'forward asof'")) {
                    return nullptr;
                }
                kind = JoinKind::Asof;
                asof.direction = AsofDirection::Forward;
            } else if (match(TokenKind::KeywordAsof)) {
                if (!consume(TokenKind::KeywordJoin, "expected 'join' after 'asof'")) {
                    return nullptr;
                }
                kind = JoinKind::Asof;
            } else {
                break;
            }

            auto right = parse_or();
            if (!right) {
                return nullptr;
            }

            std::vector<JoinKey> keys;
            std::optional<ExprPtr> predicate;
            if (kind != JoinKind::Cross) {
                if (!consume(TokenKind::KeywordOn, "expected 'on' after join expression")) {
                    return nullptr;
                }
                if (check(TokenKind::LBrace)) {
                    // Brace-list: always equikeys  {k1, k2, ...}
                    auto parsed_keys = parse_join_keys();
                    if (!parsed_keys.has_value()) {
                        return nullptr;
                    }
                    keys = std::move(*parsed_keys);
                } else {
                    // Parse the on-expression as a full expression.  A bare
                    // identifier is an equikey (backward compat); any other
                    // expression is a non-equijoin predicate.
                    auto on_expr = parse_or();
                    if (!on_expr) {
                        return nullptr;
                    }
                    if (const auto* ident = std::get_if<IdentifierExpr>(&on_expr->node)) {
                        keys.push_back(JoinKey{.left = ident->name, .right = ident->name});
                    } else {
                        predicate = std::move(on_expr);
                    }
                }
            }
            if (kind == JoinKind::Asof && check(TokenKind::Identifier) &&
                peek().lexeme == "strict") {
                advance();
                asof.allow_exact = false;
            }
            if (kind == JoinKind::Asof && check(TokenKind::Identifier) && peek().lexeme == "ties") {
                advance();
                if (!check(TokenKind::Identifier) || peek().lexeme != "all") {
                    return fail_expr(peek(), "expected 'all' after 'ties' in asof join");
                }
                advance();
                asof.all_ties = true;
            }
            // `suffix { "_l", "_r" }` trails the key/predicate clause, and is
            // available on a cross join too, which has no `on` to trail.
            std::optional<JoinSuffix> suffix;
            if (match(TokenKind::KeywordSuffix)) {
                auto parsed_suffix = parse_join_suffix();
                if (!parsed_suffix.has_value()) {
                    return nullptr;
                }
                suffix = std::move(*parsed_suffix);
            }
            // `nulls equal` trails the suffix clause. It governs equijoin keys,
            // so a join that has none is told rather than silently handed a
            // clause that does nothing.
            std::optional<JoinNullMatch> null_match;
            // `nulls` is matched contextually, not reserved: the shipped
            // `csv::read(path, nulls: Series<String> = [], ...)` names a parameter that,
            // and a join trailer is the one place the word can appear with this
            // meaning. Nothing else may follow a key list, so there is no
            // ambiguity to resolve.
            if (check(TokenKind::Identifier) && peek().lexeme == "nulls") {
                advance();
                const auto parsed = parse_join_null_match();
                if (!parsed.has_value()) {
                    return nullptr;
                }
                if (keys.empty()) {
                    error_ = make_error(
                        previous(),
                        kind == JoinKind::Cross
                            ? "a cross join has no keys, so `nulls` has nothing to apply to"
                            : "`nulls` applies to equijoin keys, and this join has none; it does "
                              "not change how a join predicate compares nulls");
                    return nullptr;
                }
                null_match = parsed;
            }
            // `expect n:1` trails the lot. Contextual like `nulls`, for the
            // same reason: a trailing position after a key list is the only
            // place the word can appear with this meaning, and reserving it
            // would take an ordinary name away from every program.
            std::optional<JoinExpect> expect;
            if (check(TokenKind::Identifier) && peek().lexeme == "expect") {
                advance();
                auto parsed = parse_join_expect();
                if (!parsed.has_value()) {
                    return nullptr;
                }
                if (keys.empty()) {
                    error_ = make_error(previous(),
                                        "`expect` describes how the join's keys line up, and this "
                                        "join has none");
                    return nullptr;
                }
                expect = *parsed;
            }
            // `take first` / `last` / `any`, last of the trailing clauses.
            std::optional<MatchSelection> take;
            if (check(TokenKind::Identifier) && peek().lexeme == "take") {
                advance();
                const auto parsed = parse_join_take();
                if (!parsed.has_value()) {
                    return nullptr;
                }
                if (keys.empty()) {
                    error_ = make_error(previous(),
                                        "`take` chooses among a row's matches, and this join has "
                                        "no keys to match on");
                    return nullptr;
                }
                if (kind == JoinKind::Semi || kind == JoinKind::Anti) {
                    error_ = make_error(previous(),
                                        "`take` chooses among a row's matches, but a semi or anti "
                                        "join emits each left row at most once already");
                    return nullptr;
                }
                if (asof.all_ties && *parsed != MatchSelection::All) {
                    return fail_expr(previous(),
                                     "'ties all' cannot be combined with match selection");
                }
                take = parsed;
            }

            auto join = std::make_unique<Expr>();
            join->node = JoinExpr{
                .kind = kind,
                .left = std::move(expr),
                .right = std::move(right),
                .keys = std::move(keys),
                .predicate = std::move(predicate),
                .suffix = std::move(suffix),
                .null_match = null_match,
                .expect = expect,
                .take = take,
                .asof = asof,
            };
            expr = std::move(join);
        }
        return expr;
    }

    auto parse_or() -> ExprPtr {
        auto expr = parse_and();
        if (!expr) {
            return nullptr;
        }
        std::vector<ExprPtr> operands;
        operands.push_back(std::move(expr));
        while (match(TokenKind::PipePipe)) {
            auto right = parse_and();
            if (!right) {
                return nullptr;
            }
            operands.push_back(std::move(right));
        }
        return make_logical_chain(BinaryOp::Or, operands);
    }

    auto parse_and() -> ExprPtr {
        auto expr = parse_equality();
        if (!expr) {
            return nullptr;
        }
        std::vector<ExprPtr> operands;
        operands.push_back(std::move(expr));
        while (match(TokenKind::AmpAmp)) {
            auto right = parse_equality();
            if (!right) {
                return nullptr;
            }
            operands.push_back(std::move(right));
        }
        return make_logical_chain(BinaryOp::And, operands);
    }

    auto parse_equality() -> ExprPtr {
        auto expr = parse_comparison();
        if (!expr) {
            return nullptr;
        }
        while (true) {
            if (match(TokenKind::EqEq)) {
                auto right = parse_comparison();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Eq, std::move(expr), std::move(right));
                continue;
            }
            if (match(TokenKind::BangEq)) {
                auto right = parse_comparison();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Ne, std::move(expr), std::move(right));
                continue;
            }
            break;
        }
        return expr;
    }

    auto parse_comparison() -> ExprPtr {
        auto expr = parse_term();
        if (!expr) {
            return nullptr;
        }
        while (true) {
            if (match(TokenKind::Lt)) {
                auto right = parse_term();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Lt, std::move(expr), std::move(right));
                continue;
            }
            if (match(TokenKind::Le)) {
                auto right = parse_term();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Le, std::move(expr), std::move(right));
                continue;
            }
            if (match(TokenKind::Gt)) {
                auto right = parse_term();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Gt, std::move(expr), std::move(right));
                continue;
            }
            if (match(TokenKind::Ge)) {
                auto right = parse_term();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Ge, std::move(expr), std::move(right));
                continue;
            }
            break;
        }
        // Postfix: expr is null / expr is not null
        if (match(TokenKind::KeywordIs)) {
            if (match(TokenKind::KeywordNot)) {
                if (!consume(TokenKind::KeywordNull, "expected 'null' after 'is not'"))
                    return nullptr;
                return make_unary(UnaryOp::IsNotNull, std::move(expr));
            }
            if (!consume(TokenKind::KeywordNull, "expected 'null' after 'is'"))
                return nullptr;
            return make_unary(UnaryOp::IsNull, std::move(expr));
        }
        return expr;
    }

    auto parse_term() -> ExprPtr {
        auto expr = parse_factor();
        if (!expr) {
            return nullptr;
        }
        while (true) {
            if (match(TokenKind::Plus)) {
                auto right = parse_factor();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Add, std::move(expr), std::move(right));
                continue;
            }
            if (match(TokenKind::Minus)) {
                auto right = parse_factor();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Sub, std::move(expr), std::move(right));
                continue;
            }
            break;
        }
        return expr;
    }

    auto parse_factor() -> ExprPtr {
        auto expr = parse_unary();
        if (!expr) {
            return nullptr;
        }
        while (true) {
            if (match(TokenKind::Star)) {
                auto right = parse_unary();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Mul, std::move(expr), std::move(right));
                continue;
            }
            if (match(TokenKind::Slash)) {
                auto right = parse_unary();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Div, std::move(expr), std::move(right));
                continue;
            }
            if (match(TokenKind::Percent)) {
                auto right = parse_unary();
                if (!right) {
                    return nullptr;
                }
                expr = make_binary(BinaryOp::Mod, std::move(expr), std::move(right));
                continue;
            }
            break;
        }
        return expr;
    }

    auto parse_unary() -> ExprPtr {
        if (match(TokenKind::Minus)) {
            auto expr = parse_unary();
            if (!expr) {
                return nullptr;
            }
            // Fold negation of a numeric literal directly into a negative
            // literal. This makes negative literals first-class wherever a
            // literal (not a general expression) is required — Table
            // constructor elements, RNG arguments, and so on — instead of
            // leaving a UnaryExpr those contexts reject.
            if (auto* lit = std::get_if<LiteralExpr>(&expr->node)) {
                if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                    lit->value = -*iv;
                    return expr;
                }
                if (const auto* dv = std::get_if<double>(&lit->value)) {
                    lit->value = -*dv;
                    return expr;
                }
            }
            return make_unary(UnaryOp::Negate, std::move(expr));
        }
        if (match(TokenKind::Bang)) {
            auto expr = parse_unary();
            if (!expr) {
                return nullptr;
            }
            return make_unary(UnaryOp::Not, std::move(expr));
        }
        return parse_postfix();
    }

    auto parse_postfix() -> ExprPtr {
        auto expr = parse_primary();
        if (!expr) {
            return nullptr;
        }
        while (true) {
            if (match(TokenKind::LBracket)) {
                auto clauses = parse_clause_list();
                if (!clauses.has_value()) {
                    return nullptr;
                }
                if (!consume(TokenKind::RBracket, "expected ']' after clause list")) {
                    return nullptr;
                }
                auto block = std::make_unique<Expr>();
                block->node = BlockExpr{
                    .base = std::move(expr),
                    .clauses = std::move(*clauses),
                };
                expr = std::move(block);
                continue;
            }
            if (match(TokenKind::KeywordAs)) {
                Type type;
                if (check(TokenKind::LBrace)) {
                    // Sugar: `expr as { fields }` desugars to
                    // `expr as DataFrame<{ fields }>`.
                    auto schema = parse_schema_type();
                    if (!schema.has_value()) {
                        return nullptr;
                    }
                    type = Type{.kind = Type::Kind::DataFrame, .arg = std::move(*schema)};
                } else {
                    auto parsed = parse_type();
                    if (!parsed.has_value()) {
                        return nullptr;
                    }
                    if (parsed->kind != Type::Kind::DataFrame &&
                        parsed->kind != Type::Kind::TimeFrame) {
                        return fail_expr(previous(),
                                         "'as' ascription requires a DataFrame or TimeFrame type");
                    }
                    type = std::move(*parsed);
                }
                auto ascribe = std::make_unique<Expr>();
                ascribe->node = AscribeExpr{.base = std::move(expr), .type = std::move(type)};
                expr = std::move(ascribe);
                continue;
            }
            break;
        }
        return expr;
    }

    /// `suffix { "_left", "_right" }` — both sides are always named, so which
    /// suffix belongs to which input never depends on position alone. An empty
    /// string leaves that side's colliding column under its original name.
    auto parse_join_suffix() -> std::optional<JoinSuffix> {
        if (!consume(TokenKind::LBrace, "expected '{' after 'suffix'")) {
            return std::nullopt;
        }
        if (!consume(TokenKind::StringLiteral, "expected left suffix string")) {
            return std::nullopt;
        }
        std::string left = unescape_string(previous().lexeme);
        if (!consume(TokenKind::Comma, "expected ',' between the two suffixes")) {
            return std::nullopt;
        }
        if (!consume(TokenKind::StringLiteral, "expected right suffix string")) {
            return std::nullopt;
        }
        std::string right = unescape_string(previous().lexeme);
        match(TokenKind::Comma);
        if (!consume(TokenKind::RBrace, "expected '}' after the suffix pair")) {
            return std::nullopt;
        }
        if (left.empty() && right.empty()) {
            error_ = make_error(previous(),
                                "suffix { \"\", \"\" } cannot separate a collision; give at least "
                                "one side a suffix");
            return std::nullopt;
        }
        return JoinSuffix{.left = std::move(left), .right = std::move(right)};
    }

    /// `nulls equal` / `nulls never`. The setting word is matched as an
    /// ordinary identifier in this one position rather than reserved, so
    /// `equal` and `never` stay usable as column and function names.
    auto parse_join_null_match() -> std::optional<JoinNullMatch> {
        if (!consume(TokenKind::Identifier, "expected 'equal' or 'never' after 'nulls'")) {
            return std::nullopt;
        }
        const std::string_view setting = previous().lexeme;
        if (setting == "equal") {
            return JoinNullMatch::Equal;
        }
        if (setting == "never") {
            return JoinNullMatch::Never;
        }
        error_ = make_error(previous(), "expected 'equal' or 'never' after 'nulls', got '" +
                                            std::string(setting) + "'");
        return std::nullopt;
    }

    /// `expect n:1` — one multiplicity per side, `1` or `n`, separated by a
    /// colon. `1` arrives as an integer literal and `n` as an identifier, so
    /// each side is read on its own rather than lexed as one token.
    auto parse_join_expect() -> std::optional<JoinExpect> {
        const auto side = [this] -> std::optional<JoinMultiplicity> {
            if (match(TokenKind::IntLiteral)) {
                if (previous().lexeme == "1") {
                    return JoinMultiplicity::One;
                }
                error_ = make_error(previous(), "expect: a side is `1` or `n`, got '" +
                                                    std::string(previous().lexeme) + "'");
                return std::nullopt;
            }
            if (match(TokenKind::Identifier)) {
                if (previous().lexeme == "n") {
                    return JoinMultiplicity::Many;
                }
                error_ = make_error(previous(), "expect: a side is `1` or `n`, got '" +
                                                    std::string(previous().lexeme) + "'");
                return std::nullopt;
            }
            error_ = make_error(peek(), "expect: a side is `1` or `n`");
            return std::nullopt;
        };
        auto left = side();
        if (!left.has_value()) {
            return std::nullopt;
        }
        if (!consume(TokenKind::Colon, "expected ':' between the two sides of `expect`")) {
            return std::nullopt;
        }
        auto right = side();
        if (!right.has_value()) {
            return std::nullopt;
        }
        return JoinExpect{.left = *left, .right = *right};
    }

    /// `take first` / `take last` / `take any`. Matched contextually, as the
    /// other trailing clauses are.
    auto parse_join_take() -> std::optional<MatchSelection> {
        if (!consume(TokenKind::Identifier, "expected 'first', 'last' or 'any' after 'take'")) {
            return std::nullopt;
        }
        const std::string_view which = previous().lexeme;
        if (which == "first") {
            return MatchSelection::First;
        }
        if (which == "last") {
            return MatchSelection::Last;
        }
        if (which == "any") {
            return MatchSelection::Any;
        }
        error_ = make_error(previous(), "expected 'first', 'last' or 'any' after 'take', got '" +
                                            std::string(which) + "'");
        return std::nullopt;
    }

    auto parse_join_keys() -> std::optional<std::vector<JoinKey>> {
        std::vector<JoinKey> keys;
        if (match(TokenKind::LBrace)) {
            if (!check(TokenKind::RBrace)) {
                do {
                    auto name = consume_column_identifier("expected join key");
                    if (!name.has_value()) {
                        return std::nullopt;
                    }
                    std::string left = std::move(*name);
                    std::string right = left;
                    if (match(TokenKind::Eq)) {
                        auto mapped =
                            consume_column_identifier("expected right join key after '='");
                        if (!mapped.has_value()) {
                            return std::nullopt;
                        }
                        right = std::move(*mapped);
                    }
                    keys.push_back(JoinKey{.left = std::move(left), .right = std::move(right)});
                } while (match(TokenKind::Comma) && !check(TokenKind::RBrace));
            }
            if (!consume(TokenKind::RBrace, "expected '}' after join key list")) {
                return std::nullopt;
            }
        } else {
            auto name = consume_column_identifier("expected join key");
            if (!name.has_value()) {
                return std::nullopt;
            }
            keys.push_back(JoinKey{.left = *name, .right = std::move(*name)});
        }
        if (keys.empty()) {
            error_ = make_error(peek(), "expected at least one join key");
            return std::nullopt;
        }
        return keys;
    }
    auto parse_primary() -> ExprPtr {
        if (match(TokenKind::KeywordCase)) {
            ExprPtr selector;
            if (!check(TokenKind::LBrace)) {
                selector = parse_expression();
                if (!selector) {
                    return nullptr;
                }
            }
            if (!consume(TokenKind::LBrace, "expected '{' after case expression")) {
                return nullptr;
            }
            std::vector<CaseArm> arms;
            ExprPtr else_value;
            while (!check(TokenKind::RBrace)) {
                if (match(TokenKind::KeywordElse)) {
                    if (!consume(TokenKind::FatArrow, "expected '=>' after else in case")) {
                        return nullptr;
                    }
                    else_value = parse_expression();
                    if (!else_value) {
                        return nullptr;
                    }
                    match(TokenKind::Comma);
                    break;
                }
                auto condition = parse_expression();
                if (!condition) {
                    return nullptr;
                }
                if (!consume(TokenKind::FatArrow, "expected '=>' after case condition")) {
                    return nullptr;
                }
                auto value = parse_expression();
                if (!value) {
                    return nullptr;
                }
                arms.push_back(
                    CaseArm{.condition = std::move(condition), .value = std::move(value)});
                if (!consume(TokenKind::Comma, "expected ',' between case arms")) {
                    return nullptr;
                }
            }
            if (!else_value) {
                return fail_expr(peek(), "case requires a final else arm");
            }
            if (!consume(TokenKind::RBrace, "expected '}' after case arms")) {
                return nullptr;
            }
            auto expr = std::make_unique<Expr>();
            expr->node = CaseExpr{.selector = std::move(selector),
                                  .arms = std::move(arms),
                                  .else_value = std::move(else_value)};
            return expr;
        }
        if (match(TokenKind::KeywordNull)) {
            auto expr = std::make_unique<Expr>();
            expr->node = CallExpr{.callee = "__null", .args = {}, .named_args = {}};
            return expr;
        }
        // `panic("message")`: fails the query when a row reaches it. Like
        // `NULL` it has no type of its own, so it is only accepted where the
        // context gives one (a `case` value arm, `coalesce`'s last argument);
        // the type checker enforces that.
        if (match(TokenKind::KeywordPanic)) {
            if (!consume(TokenKind::LParen, "expected '(' after 'panic'")) {
                return nullptr;
            }
            if (!consume(TokenKind::StringLiteral, "panic: the message must be a string literal")) {
                return nullptr;
            }
            std::vector<ExprPtr> args;
            args.push_back(make_literal(unescape_string(previous().lexeme)));
            if (!consume(TokenKind::RParen, "expected ')' after the panic message")) {
                return nullptr;
            }
            auto expr = std::make_unique<Expr>();
            expr->node = CallExpr{.callee = "panic", .args = std::move(args), .named_args = {}};
            return expr;
        }
        // `^name` — the scope-escape primary (SPEC.md Section 6.2). It is a
        // prefix on a bare identifier, not a unary operator: `^42`, `^(expr)`
        // and `^f(x)` are parse errors.
        if (match(TokenKind::Caret)) {
            if (!check(TokenKind::Identifier)) {
                return fail_expr(peek(), "'^' must be followed by an identifier");
            }
            advance();
            std::string name(previous().lexeme);
            if (check(TokenKind::LParen)) {
                return fail_expr(peek(), "'^' cannot be applied to a call");
            }
            if (check(TokenKind::ColonColon)) {
                return fail_expr(peek(), "'^' cannot be applied to a qualified name");
            }
            auto expr = std::make_unique<Expr>();
            expr->node = IdentifierExpr{.name = std::move(name), .lexical = true};
            return expr;
        }
        // `left(column)` / `right(column)` — a side-qualified column reference
        // in a join predicate, where the same name can exist on both inputs.
        // Same shape as `outer(column)` below, and for the same reason: both
        // words are reserved (the `left join` / `right join` operators), so
        // the call form is unambiguous and no user function can claim it.
        // Whether the reference is in a join predicate at all is checked during
        // lowering. See SPEC.md Section 5.6.
        if ((check(TokenKind::KeywordLeft) || check(TokenKind::KeywordRight)) &&
            peek_next().kind == TokenKind::LParen) {
            const bool is_left = check(TokenKind::KeywordLeft);
            const std::string_view word = is_left ? "left" : "right";
            advance();  // 'left' / 'right'
            advance();  // '('
            auto column = consume_column_identifier(
                ibex::formatting::format("expected a column name in {}(...)", word));
            if (!column.has_value()) {
                return nullptr;
            }
            if (!consume(TokenKind::RParen,
                         ibex::formatting::format("expected ')' after {}(column)", word))) {
                return nullptr;
            }
            auto arg = std::make_unique<Expr>();
            arg->node = IdentifierExpr{.name = std::move(*column)};
            auto expr = std::make_unique<Expr>();
            std::vector<ExprPtr> args;
            args.push_back(std::move(arg));
            expr->node =
                CallExpr{.callee = std::string(word), .args = std::move(args), .named_args = {}};
            return expr;
        }
        // `corr(x, y)` / `cov(x, y)` — the paired aggregates (SPEC.md Section
        // 7). The words are reserved for the matrix clauses (`df[corr]`),
        // which never stand in expression position, so here only the call form
        // is an expression and no user function can take the name.
        if ((check(TokenKind::KeywordCorr) || check(TokenKind::KeywordCov)) &&
            peek_next().kind == TokenKind::LParen) {
            std::string name = check(TokenKind::KeywordCorr) ? "corr" : "cov";
            advance();  // 'corr' / 'cov'
            advance();  // '('
            return parse_call_args(std::move(name));
        }
        // `outer(column)` — a correlated-subquery capture. `outer` is a reserved
        // word (the `outer join` operator), so it never reaches the Identifier
        // branch below; only the call form is an expression, and because the
        // word is reserved no user function can produce a CallExpr with this
        // callee. See SPEC.md Section 5.10.
        if (check(TokenKind::KeywordOuter) && peek_next().kind == TokenKind::LParen) {
            advance();  // 'outer'
            advance();  // '('
            auto column = consume_column_identifier("expected a column name in outer(...)");
            if (!column.has_value()) {
                return nullptr;
            }
            if (!consume(TokenKind::RParen, "expected ')' after outer(column)")) {
                return nullptr;
            }
            auto arg = std::make_unique<Expr>();
            arg->node = IdentifierExpr{.name = std::move(*column)};
            auto expr = std::make_unique<Expr>();
            std::vector<ExprPtr> args;
            args.push_back(std::move(arg));
            expr->node = CallExpr{.callee = "outer", .args = std::move(args), .named_args = {}};
            return expr;
        }
        if (match(TokenKind::Identifier)) {
            std::string name(previous().lexeme);
            if ((name == "date" || name == "timestamp" || name == "ts" || name == "decimal") &&
                check(TokenKind::StringLiteral)) {
                advance();
                const std::string literal = unescape_string(previous().lexeme);
                if (name == "decimal") {
                    auto value = decimal::parse_literal(literal);
                    if (!value.has_value()) {
                        return fail_expr(previous(), "invalid decimal literal: " + value.error());
                    }
                    return make_literal(*value);
                }
                if (name == "date") {
                    auto value = parse_date_literal(literal);
                    if (!value.has_value()) {
                        return fail_expr(previous(), "invalid date literal");
                    }
                    return make_literal(*value);
                }
                auto value = parse_timestamp_literal(literal);
                if (!value.has_value()) {
                    return fail_expr(previous(), "invalid timestamp literal");
                }
                return make_literal(*value);
            }
            // Table constructor: `Table { col = [...], ... }`
            if (name == "Table" && check(TokenKind::LBrace)) {
                return parse_table_expr();
            }
            // Empty n-row frame: `Table(n)` — a generation scaffold.
            if (name == "Table" && check(TokenKind::LParen)) {
                return parse_table_rows_expr();
            }
            if (check(TokenKind::ColonColon)) {
                auto qualified = parse_qualified_rest(std::move(name));
                if (!qualified.has_value()) {
                    return nullptr;
                }
                return parse_qualified_call(std::move(*qualified));
            }
            if (match(TokenKind::LParen)) {
                if (name == "rank") {
                    return parse_rank_call();
                }
                return parse_call_args(std::move(name));
            }
            auto expr = std::make_unique<Expr>();
            expr->node = IdentifierExpr{.name = std::move(name)};
            return expr;
        }
        // `::name(...)`: the global `name`, never one a `using` brought in.
        // The leading `::` stays on the callee until names are resolved
        // (names.hpp), which is what tells the two apart.
        if (match(TokenKind::ColonColon)) {
            auto first = consume_identifier("expected a name after '::'");
            if (!first.has_value()) {
                return nullptr;
            }
            auto qualified = parse_qualified_rest(std::move(*first));
            if (!qualified.has_value()) {
                return nullptr;
            }
            return parse_qualified_call("::" + *qualified);
        }
        if (match(TokenKind::QuotedIdentifier)) {
            std::string name = unescape_quoted_identifier(previous().lexeme);
            // A backtick string with `${...}` is an interpolated template string;
            // without it, it's a plain quoted column identifier (e.g. `Sepal.Length`).
            if (is_interpolated(name)) {
                return build_interpolation(name);
            }
            auto expr = std::make_unique<Expr>();
            expr->node = IdentifierExpr{.name = std::move(name)};
            return expr;
        }
        // Decimal cast: Decimal(expr, precision, scale). The type parameters are
        // integer literals, so they are validated here and ride on the call as
        // literal arguments.
        if (match(TokenKind::KeywordDecimal)) {
            if (!consume(TokenKind::LParen, "expected '(' after Decimal in cast expression")) {
                return nullptr;
            }
            const std::size_t arguments = current_;
            auto arg = parse_expression();
            if (!arg) {
                return nullptr;
            }
            if (!consume(
                    TokenKind::Comma,
                    "Decimal cast needs a precision and scale: Decimal(x, precision, scale)")) {
                return nullptr;
            }
            // Reuses the type-parameter parser, which expects the '(' it opens
            // with; here the value came first, so feed it the rest by hand.
            const auto read_int = [&](std::string_view what) -> std::optional<std::int64_t> {
                if (!check(TokenKind::IntLiteral)) {
                    error_ = make_error(peek(), "expected integer " + std::string(what) +
                                                    " in Decimal(x, precision, scale)");
                    return std::nullopt;
                }
                advance();
                return parse_int(previous().lexeme);
            };
            auto precision = read_int("precision");
            if (!precision.has_value() ||
                !consume(TokenKind::Comma, "expected ',' in Decimal(x, precision, scale)")) {
                return nullptr;
            }
            auto scale = read_int("scale");
            if (!scale.has_value()) {
                return nullptr;
            }
            auto parsed = parse_cast_default("Decimal", arguments);
            if (!parsed.has_value()) {
                return nullptr;
            }
            ExprPtr default_value = std::move(*parsed);
            if (!consume(TokenKind::RParen, "expected ')' after Decimal cast")) {
                return nullptr;
            }
            if (*precision < 1 || *precision > decimal::kMaxPrecision || *scale < 0 ||
                *scale > *precision) {
                return fail_expr(previous(), "unsupported Decimal(" + std::to_string(*precision) +
                                                 ", " + std::to_string(*scale) +
                                                 "): precision must be 1..38 and scale "
                                                 "0..precision");
            }
            if (default_value != nullptr) {
                std::vector<ExprPtr> type_args;
                type_args.push_back(make_literal(*precision));
                type_args.push_back(make_literal(*scale));
                return cast_with_default("Decimal", std::move(arg), std::move(type_args),
                                         std::move(default_value));
            }
            if (is_null_literal(*arg)) {
                return make_typed_null(
                    ScalarKind::Decimal,
                    DecimalType{.precision = static_cast<std::uint8_t>(*precision),
                                .scale = static_cast<std::uint8_t>(*scale)});
            }
            std::vector<ExprPtr> cast_args;
            cast_args.push_back(std::move(arg));
            cast_args.push_back(make_literal(*precision));
            cast_args.push_back(make_literal(*scale));
            auto cast_expr = std::make_unique<Expr>();
            cast_expr->node =
                CallExpr{.callee = "Decimal", .args = std::move(cast_args), .named_args = {}};
            return cast_expr;
        }
        // Type-name cast: Int64(expr), Float64(expr), Int32(expr), Float32(expr),
        // Int(expr), Date(expr)
        if (check(TokenKind::KeywordInt) || check(TokenKind::KeywordInt32) ||
            check(TokenKind::KeywordInt64) || check(TokenKind::KeywordFloat32) ||
            check(TokenKind::KeywordFloat64) || check(TokenKind::KeywordDate)) {
            advance();
            std::string type_name(previous().lexeme);
            if (match(TokenKind::LParen)) {
                const std::size_t arguments = current_;
                auto arg = parse_expression();
                if (!arg) {
                    return nullptr;
                }
                auto default_value = parse_cast_default(type_name, arguments);
                if (!default_value.has_value()) {
                    return nullptr;
                }
                if (*default_value != nullptr) {
                    if (!consume(TokenKind::RParen, "expected ')' after the cast's default")) {
                        return nullptr;
                    }
                    return cast_with_default(type_name, std::move(arg), {},
                                             std::move(*default_value));
                }
                if (!consume(TokenKind::RParen, "expected ')' after cast argument")) {
                    return nullptr;
                }
                if (is_null_literal(*arg)) {
                    return make_typed_null(type_name == "Date"              ? ScalarKind::Date
                                           : type_name.starts_with("Float") ? ScalarKind::Double
                                                                            : ScalarKind::Int);
                }
                std::vector<ExprPtr> cast_args;
                cast_args.push_back(std::move(arg));
                auto cast_expr = std::make_unique<Expr>();
                cast_expr->node = CallExpr{
                    .callee = std::move(type_name), .args = std::move(cast_args), .named_args = {}};
                return cast_expr;
            }
            return fail_expr(previous(), "expected '(' after type name in cast expression");
        }
        // String(expr): the value's text, formatted as it prints. That is exactly
        // a one-field template, so it desugars to `__interp("", expr, "")` and
        // takes interpolation's null propagation and every evaluation path.
        if (match(TokenKind::KeywordString)) {
            if (!match(TokenKind::LParen)) {
                return fail_expr(previous(), "expected '(' after type name in cast expression");
            }
            auto arg = parse_expression();
            if (!arg) {
                return nullptr;
            }
            if (!consume(TokenKind::RParen, "expected ')' after cast argument")) {
                return nullptr;
            }
            if (is_null_literal(*arg)) {
                return make_typed_null(ScalarKind::String);
            }
            const auto empty_segment = [] {
                auto lit = std::make_unique<Expr>();
                lit->node = LiteralExpr{.value = std::string{}};
                return lit;
            };
            std::vector<ExprPtr> interp_args;
            interp_args.push_back(empty_segment());
            interp_args.push_back(std::move(arg));
            interp_args.push_back(empty_segment());
            auto cast_expr = std::make_unique<Expr>();
            cast_expr->node =
                CallExpr{.callee = "__interp", .args = std::move(interp_args), .named_args = {}};
            return cast_expr;
        }
        // Any other type name where a value belongs: say which casts exist rather
        // than the bare "expected expression".
        if (check(TokenKind::KeywordBool) || check(TokenKind::KeywordTimestamp) ||
            check(TokenKind::KeywordDataFrame) || check(TokenKind::KeywordTimeFrame)) {
            return fail_expr(peek(), "'" + std::string(peek().lexeme) +
                                         "' is a type, not a cast; the casts are Int64(x), "
                                         "Int32(x), Int(x), Float64(x), Float32(x), Date(x), "
                                         "Decimal(x, p, s) and String(x)");
        }
        if (match(TokenKind::IntLiteral)) {
            auto value = parse_int(previous().lexeme);
            if (!value.has_value()) {
                return fail_expr(previous(), "invalid integer literal");
            }
            return make_literal(*value);
        }
        if (match(TokenKind::FloatLiteral)) {
            auto value = parse_double(previous().lexeme);
            if (!value.has_value()) {
                return fail_expr(previous(), "invalid float literal");
            }
            return make_literal(*value);
        }
        if (match(TokenKind::BoolLiteral)) {
            const bool value = previous().lexeme == "true";
            return make_literal(value);
        }
        if (match(TokenKind::StringLiteral)) {
            return make_literal(unescape_string(previous().lexeme));
        }
        if (match(TokenKind::DurationLiteral)) {
            return make_literal(DurationLiteral{.text = std::string(previous().lexeme)});
        }
        if (match(TokenKind::LParen)) {
            auto expr = parse_expression();
            if (!expr) {
                return nullptr;
            }
            if (!consume(TokenKind::RParen, "expected ')' after expression")) {
                return nullptr;
            }
            auto group = std::make_unique<Expr>();
            group->node = GroupExpr{.expr = std::move(expr)};
            return group;
        }
        if (match(TokenKind::LBrace)) {
            auto expr = parse_expression();
            if (!expr) {
                return nullptr;
            }
            if (!consume(TokenKind::RBrace, "expected '}' after expression")) {
                return nullptr;
            }
            auto group = std::make_unique<Expr>();
            group->node = GroupExpr{.expr = std::move(expr)};
            return group;
        }
        if (match(TokenKind::KeywordStream)) {
            return parse_stream_expr();
        }
        if (match(TokenKind::LBracket)) {
            return parse_array_literal();
        }
        return fail_expr(peek(), "expected expression");
    }

    /// A qualified name names a function in a namespace, so it must be called:
    /// namespaces hold declarations, never values.
    auto parse_qualified_call(std::string name) -> ExprPtr {
        if (!match(TokenKind::LParen)) {
            // `RoundMode::Nearest`: a member of a built-in enum (SPEC.md Section
            // 3.7) is the one qualified name that is not a call. It stays an
            // identifier; lowering checks it against the parameter it is passed to.
            if (const auto cut = name.rfind("::"); cut != std::string::npos) {
                if (const auto* type = find_builtin_enum(std::string_view(name).substr(0, cut))) {
                    if (auto member = resolve_enum_member(*type, name); !member.has_value()) {
                        return fail_expr(previous(), member.error());
                    }
                    auto expr = std::make_unique<Expr>();
                    expr->node = IdentifierExpr{.name = std::move(name)};
                    return expr;
                }
            }
            return fail_expr(peek(), "'" + name +
                                         "' is a qualified name and must be called; only "
                                         "functions and enum members live in namespaces");
        }
        return parse_call_args(std::move(name));
    }

    /// The arguments of a call to `callee`, after its '('.
    auto parse_call_args(std::string callee) -> ExprPtr {
        std::vector<ExprPtr> args;
        std::vector<NamedArg> named_args;
        bool seen_named = false;
        // The arguments as written, for the message of a bare `default = panic`.
        std::string written;
        std::optional<std::size_t> bare_panic;  // its place in `named_args`
        if (!check(TokenKind::RParen)) {
            do {
                const std::size_t begin = current_;
                const auto add_written = [&] {
                    written.append(written.empty() ? "" : ", ").append(source_text(begin));
                };
                // Named arg: identifier = expr (only when not followed by == or !=). Of the
                // keywords only `by` is the name of an argument (`parquet::write`).
                if ((check(TokenKind::Identifier) || check(TokenKind::KeywordBy)) &&
                    peek_next().kind == TokenKind::Eq) {
                    if (check(TokenKind::KeywordBy) &&
                        ir::builtin_function_info(callee) != nullptr) {
                        return fail_expr(peek(), callee +
                                                     "() has no argument 'by'. To group, use the "
                                                     "clause: t[select { ... }, by column]");
                    }
                    seen_named = true;
                    std::string arg_name{peek().lexeme};
                    advance();  // consume identifier
                    advance();  // consume '='
                    if (arg_name == "default" && starts_bare_panic() &&
                        (default_is_native(callee) || default_is_refused(callee))) {
                        advance();
                        bare_panic = named_args.size();
                        named_args.push_back(
                            NamedArg{.name = std::move(arg_name), .value = nullptr});
                        continue;
                    }
                    auto val = parse_expression();
                    if (!val) {
                        return nullptr;
                    }
                    add_written();
                    named_args.push_back(
                        NamedArg{.name = std::move(arg_name), .value = std::move(val)});
                } else {
                    if (seen_named) {
                        return fail_expr(peek(),
                                         "positional arguments must precede named arguments");
                    }
                    auto arg = parse_expression();
                    if (!arg) {
                        return nullptr;
                    }
                    add_written();
                    args.push_back(std::move(arg));
                }
            } while (match(TokenKind::Comma) && !check(TokenKind::RParen));
        }
        if (!consume(TokenKind::RParen, "expected ')' after argument list")) {
            return nullptr;
        }
        if (bare_panic.has_value()) {
            named_args[*bare_panic].value = no_answer_panic(callee, written);
        }
        if (callee == "coalesce" && args.size() == 1 && named_args.empty()) {
            // There is no one-argument coalesce: `default = null` expands to
            // `coalesce(f(..), null)` below, which states the null.
            return fail_expr(previous(),
                             "coalesce(x) has no fallback: give a second value, coalesce(x, v)");
        }
        // `default =` on an aggregate (SPEC.md 7.1, phase
        // 2): its value where the aggregate has no answer. A null-skipping
        // aggregate is null exactly then, so `f(.., default = d)` is
        // `coalesce(f(..), d)`, wherever the call stands (grouped or not, in
        // `select`, `update` or `resample`); `default = null` is `coalesce(f(..), null)`.
        auto defaulted = std::ranges::find_if(
            named_args, [](const NamedArg& named) { return named.name == "default"; });
        ExprPtr default_value;
        if (defaulted != named_args.end() && default_is_native(callee)) {
            // Their "no answer" is not their null (a null element is an
            // answer): the call keeps it, and the kernel applies it.
            defaulted = named_args.end();
        }
        if (defaulted != named_args.end()) {
            if (!default_takes_effect(callee)) {
                if (!default_is_refused(callee)) {
                    // A user function may name a parameter `default`.
                    auto expr = std::make_unique<Expr>();
                    expr->node = CallExpr{.callee = std::move(callee),
                                          .args = std::move(args),
                                          .named_args = std::move(named_args)};
                    return expr;
                }
                return fail_expr(previous(), default_unsupported_message(callee));
            }
            default_value = std::move(defaulted->value);
            named_args.erase(defaulted);
        }
        auto expr = std::make_unique<Expr>();
        expr->node = CallExpr{.callee = std::move(callee),
                              .args = std::move(args),
                              .named_args = std::move(named_args)};
        if (default_value == nullptr) {
            return expr;
        }
        // `default = null` is `coalesce(f(..), null)`: the aggregate's own
        // null, stated (the no-answer warning looks for the coalesce).
        std::vector<ExprPtr> alternatives;
        alternatives.push_back(std::move(expr));
        alternatives.push_back(std::move(default_value));
        auto wrapped = std::make_unique<Expr>();
        wrapped->node =
            CallExpr{.callee = "coalesce", .args = std::move(alternatives), .named_args = {}};
        return wrapped;
    }

    /// `panic` without a message, as the whole value of an argument.
    [[nodiscard]] auto starts_bare_panic() const -> bool {
        return check(TokenKind::KeywordPanic) &&
               (peek_next().kind == TokenKind::Comma || peek_next().kind == TokenKind::RParen);
    }

    /// `default = panic` on a call `callee(arguments)`: a panic that names it.
    static auto no_answer_panic(const std::string& callee, const std::string& arguments)
        -> ExprPtr {
        std::vector<ExprPtr> args;
        args.push_back(make_literal(callee + "(" + arguments + ") has no answer"));
        auto expr = std::make_unique<Expr>();
        expr->node = CallExpr{.callee = "panic", .args = std::move(args), .named_args = {}};
        return expr;
    }

    /// The tokens from `begin` to the current one as written, with one space
    /// where the source has any space, line break or comment.
    [[nodiscard]] auto source_text(std::size_t begin) const -> std::string {
        std::string out;
        for (std::size_t i = begin; i < current_; ++i) {
            const std::string_view lexeme = tokens_[i].lexeme;
            if (i > begin) {
                const std::string_view before = tokens_[i - 1].lexeme;
                if (before.data() + before.size() != lexeme.data()) {
                    out += ' ';
                }
            }
            out += lexeme;
        }
        return out;
    }

    /// A cast's `, default = d` before its ')': `d`, nullptr when there is
    /// none, nullopt on a parse error. The cast is `callee`, its arguments
    /// start at token `arguments`.
    auto parse_cast_default(const std::string& callee, std::size_t arguments)
        -> std::optional<ExprPtr> {
        if (!check(TokenKind::Comma) || peek_next().kind != TokenKind::Identifier ||
            peek_next().lexeme != "default") {
            return ExprPtr{};
        }
        const std::string written = source_text(arguments);
        advance();  // ','
        advance();  // 'default'
        if (!consume(TokenKind::Eq, "expected '=' after 'default'")) {
            return std::nullopt;
        }
        if (starts_bare_panic()) {
            advance();
            return no_answer_panic(callee, written);
        }
        auto value = parse_expression();
        if (!value) {
            return std::nullopt;
        }
        return value;
    }

    /// Keep a single input subtree. The cast evaluator sees both the input
    /// and conversion result and can distinguish nulls from failed casts.
    static auto cast_with_default(const std::string& callee, ExprPtr value,
                                  std::vector<ExprPtr> type_args, ExprPtr default_value)
        -> ExprPtr {
        CallExpr call{.callee = "__ibex_try_" + callee, .args = {}, .named_args = {}};
        call.args.push_back(std::move(value));
        for (auto& arg : type_args) {
            call.args.push_back(std::move(arg));
        }
        if (const auto* literal = std::get_if<CallExpr>(&default_value->node);
            literal == nullptr || literal->callee != "__null") {
            call.named_args.push_back(
                NamedArg{.name = "default", .value = std::move(default_value)});
        }
        auto expr = std::make_unique<Expr>();
        expr->node = std::move(call);
        return expr;
    }

    /// The aggregates, and the rolling ones, whose "no answer" is their null
    /// result.
    static auto default_takes_effect(std::string_view callee) -> bool {
        const auto* info = ir::builtin_function_info(callee);
        return info != nullptr && (info->answer == ir::AnswerRequirement::OneValue ||
                                   info->answer == ir::AnswerRequirement::SeveralValues);
    }

    /// The functions that take `default =` themselves: their no-answer rows
    /// (an offset past the frame's edge) are not the rows where they are null.
    static auto default_is_native(std::string_view callee) -> bool {
        const auto* info = ir::builtin_function_info(callee);
        return callee == "scalar" ||
               (info != nullptr && info->answer == ir::AnswerRequirement::RowAtOffset);
    }

    static auto default_unsupported_message(std::string_view callee) -> std::string {
        const std::string name(callee);
        if (callee == "count" || callee == "count_distinct") {
            return name + " always has an answer (0 for no rows), so it takes no 'default ='";
        }
        if (callee == "sum" || callee == "rolling_sum") {
            return name + " always has an answer (0 over no values), so it takes no 'default ='";
        }
        if (callee == "rolling_count" || callee == "rolling_first" || callee == "rolling_last") {
            return name +
                   " always has an answer (its window holds the current row), so it "
                   "takes no 'default ='";
        }
        if (callee == "first_null" || callee == "last_null") {
            return "'default =' on " + name +
                   " is not supported yet: a null first element is its answer, so the default "
                   "would apply only to an empty input";
        }
        return "'default =' is not supported by " + name + " yet";
    }

    /// A built-in that does not take `default =` (yet): refused rather than
    /// ignored.
    static auto default_is_refused(std::string_view callee) -> bool {
        return ir::builtin_function_info(callee) != nullptr;
    }

    /// Parse `[expr, expr, ...]` — an array literal (column vector).
    auto parse_array_literal() -> ExprPtr {
        // LBracket has already been consumed by the caller.
        std::vector<ExprPtr> elements;
        if (!check(TokenKind::RBracket)) {
            do {
                auto elem = parse_expression();
                if (!elem) {
                    return nullptr;
                }
                elements.push_back(std::move(elem));
            } while (match(TokenKind::Comma) && !check(TokenKind::RBracket));
        }
        if (!consume(TokenKind::RBracket, "expected ']' after array literal")) {
            return nullptr;
        }
        auto expr = std::make_unique<Expr>();
        expr->node = ArrayLiteralExpr{.elements = std::move(elements)};
        return expr;
    }

    /// Parse `Table { col = [...], ... }` — a table constructor expression.
    /// The "Table" identifier has already been consumed by the caller.
    auto parse_table_expr() -> ExprPtr {
        if (!consume(TokenKind::LBrace, "expected '{' after 'Table'")) {
            return nullptr;
        }
        std::vector<TableColumnDef> columns;
        if (!check(TokenKind::RBrace)) {
            do {
                auto col_name =
                    consume_column_identifier("expected column name in Table constructor");
                if (!col_name.has_value()) {
                    return nullptr;
                }
                if (!consume(TokenKind::Eq,
                             "expected '=' after column name in Table constructor")) {
                    return nullptr;
                }
                auto col_expr = parse_expression();
                if (!col_expr) {
                    return nullptr;
                }
                columns.push_back(
                    TableColumnDef{.name = std::move(*col_name), .expr = std::move(col_expr)});
            } while (match(TokenKind::Comma) && !check(TokenKind::RBrace));
        }
        if (!consume(TokenKind::RBrace, "expected '}' after Table constructor")) {
            return nullptr;
        }
        auto expr = std::make_unique<Expr>();
        expr->node = TableExpr{.columns = std::move(columns), .row_count = nullptr};
        return expr;
    }

    /// Parse `Table(n)` — an empty frame with `n` rows and no columns, used as a
    /// data-generation scaffold. The "Table" identifier has already been consumed.
    auto parse_table_rows_expr() -> ExprPtr {
        if (!consume(TokenKind::LParen, "expected '(' after 'Table'")) {
            return nullptr;
        }
        auto count = parse_expression();
        if (!count) {
            return nullptr;
        }
        if (!consume(TokenKind::RParen, "expected ')' after Table(n) row count")) {
            return nullptr;
        }
        auto expr = std::make_unique<Expr>();
        expr->node = TableExpr{.columns = {}, .row_count = std::move(count)};
        return expr;
    }

    /// Parse `Stream { source = expr, transform = [clauses...], sink = ident(args...) }`.
    auto parse_stream_expr() -> ExprPtr {
        if (!consume(TokenKind::LBrace, "expected '{' after 'Stream'")) {
            return nullptr;
        }
        ExprPtr source;
        std::vector<Clause> transform;
        std::string sink_callee;
        std::vector<ExprPtr> sink_args;
        bool has_source = false;
        bool has_transform = false;
        bool has_sink = false;

        while (!check(TokenKind::RBrace) && !is_at_end()) {
            auto field = consume_identifier("expected field name (source, transform, or sink)");
            if (!field.has_value()) {
                return nullptr;
            }
            if (!consume(TokenKind::Eq, "expected '=' after field name")) {
                return nullptr;
            }

            if (*field == "source") {
                if (has_source) {
                    return fail_expr(previous(), "duplicate 'source' field in Stream");
                }
                source = parse_expression();
                if (!source) {
                    return nullptr;
                }
                has_source = true;
            } else if (*field == "transform") {
                if (has_transform) {
                    return fail_expr(previous(), "duplicate 'transform' field in Stream");
                }
                if (!consume(TokenKind::LBracket, "expected '[' for transform clause list")) {
                    return nullptr;
                }
                auto clauses = parse_clause_list();
                if (!clauses.has_value()) {
                    return nullptr;
                }
                if (!consume(TokenKind::RBracket, "expected ']' after transform clause list")) {
                    return nullptr;
                }
                transform = std::move(*clauses);
                has_transform = true;
            } else if (*field == "sink") {
                if (has_sink) {
                    return fail_expr(previous(), "duplicate 'sink' field in Stream");
                }
                // Parse `ident(scalar_args...)` — the table will be prepended by the runtime.
                auto name = consume_identifier("expected sink function name");
                if (!name.has_value()) {
                    return nullptr;
                }
                auto qualified = parse_qualified_rest(std::move(*name));
                if (!qualified.has_value()) {
                    return nullptr;
                }
                sink_callee = std::move(*qualified);
                if (!consume(TokenKind::LParen, "expected '(' after sink function name")) {
                    return nullptr;
                }
                if (!check(TokenKind::RParen)) {
                    do {
                        auto arg = parse_expression();
                        if (!arg) {
                            return nullptr;
                        }
                        sink_args.push_back(std::move(arg));
                    } while (match(TokenKind::Comma) && !check(TokenKind::RParen));
                }
                if (!consume(TokenKind::RParen, "expected ')' after sink argument list")) {
                    return nullptr;
                }
                has_sink = true;
            } else {
                return fail_expr(previous(), "unknown Stream field '" + *field +
                                                 "'; expected 'source', 'transform', or 'sink'");
            }

            // Allow an optional trailing comma between fields.
            match(TokenKind::Comma);
        }

        if (!has_source) {
            return fail_expr(peek(), "Stream requires a 'source' field");
        }
        if (!has_transform) {
            return fail_expr(peek(), "Stream requires a 'transform' field");
        }
        if (!has_sink) {
            return fail_expr(peek(), "Stream requires a 'sink' field");
        }
        if (!consume(TokenKind::RBrace, "expected '}' to close Stream block")) {
            return nullptr;
        }

        auto expr = std::make_unique<Expr>();
        expr->node = StreamExpr{
            .source = std::move(source),
            .transform = std::move(transform),
            .sink_callee = std::move(sink_callee),
            .sink_args = std::move(sink_args),
        };
        return expr;
    }

    auto parse_clause_list() -> std::optional<std::vector<Clause>> {
        std::vector<Clause> clauses;
        if (!check(TokenKind::RBracket)) {
            do {
                auto clause = parse_clause();
                if (!clause.has_value()) {
                    return std::nullopt;
                }
                clauses.push_back(std::move(*clause));
            } while (match(TokenKind::Comma) && !check(TokenKind::RBracket));
        }
        return clauses;
    }

    auto parse_clause() -> std::optional<Clause> {
        if (match(TokenKind::KeywordFilter)) {
            auto predicate = parse_expression();
            if (!predicate) {
                return std::nullopt;
            }
            return FilterClause{.predicate = std::move(predicate)};
        }
        if (match(TokenKind::KeywordSelect)) {
            auto result = parse_clause_field_list_or_single();
            if (!result.has_value()) {
                return std::nullopt;
            }
            return SelectClause{.fields = std::move(result->fields),
                                .tuple_fields = std::move(result->tuple_fields),
                                .map_fields = std::move(result->map_fields)};
        }
        if (match(TokenKind::KeywordDistinct)) {
            auto fields = parse_field_list_or_single();
            if (!fields.has_value()) {
                return std::nullopt;
            }
            return DistinctClause{.fields = std::move(*fields)};
        }
        if (match(TokenKind::KeywordOrder)) {
            auto keys = parse_order_keys();
            if (!keys.has_value()) {
                return std::nullopt;
            }
            return OrderClause{.keys = std::move(keys->first), .is_braced = keys->second};
        }
        if (starts_index_clause()) {
            const Token word = advance();
            auto keys = parse_order_keys();
            if (!keys.has_value()) {
                return std::nullopt;
            }
            if (keys->first.empty()) {
                error_ = make_error(word, "index needs at least one key");
                return std::nullopt;
            }
            OrderClause clause{
                .keys = std::move(keys->first), .is_braced = keys->second, .is_index = true};
            if (starts_index_time()) {
                advance();  // ','
                advance();  // `time`
                const Token name = peek();
                auto time_key = consume_column_identifier("expected the time index");
                if (!time_key.has_value()) {
                    return std::nullopt;
                }
                const auto key = std::ranges::find(clause.keys, *time_key, &OrderKey::name);
                if (key == clause.keys.end() || !key->ascending) {
                    error_ = make_error(name, "the time index '" + *time_key +
                                                  "' must be an ascending key of `index`");
                    return std::nullopt;
                }
                clause.time_key = std::move(time_key);
            }
            return clause;
        }
        if (match(TokenKind::KeywordHead)) {
            auto count = parse_expression();
            if (!count) {
                return std::nullopt;
            }
            return HeadClause{.count = std::move(count)};
        }
        if (match(TokenKind::KeywordTail)) {
            auto count = parse_expression();
            if (!count) {
                return std::nullopt;
            }
            return TailClause{.count = std::move(count)};
        }
        // Guarded update: `where <predicate> update { ... }`. The predicate
        // scopes the update to matching rows; other rows keep their values.
        ExprPtr update_guard;
        if (match(TokenKind::KeywordWhere)) {
            update_guard = parse_expression();
            if (!update_guard) {
                return std::nullopt;
            }
            if (!check(TokenKind::KeywordUpdate)) {
                error_ = make_error(peek(), "expected 'update' after 'where <predicate>' guard");
                return std::nullopt;
            }
        }
        if (match(TokenKind::KeywordUpdate)) {
            // `update = expr`: merge all columns from a table-returning expression.
            if (match(TokenKind::Eq)) {
                auto expr = parse_expression();
                if (!expr) {
                    return std::nullopt;
                }
                return UpdateClause{.fields = {},
                                    .tuple_fields = {},
                                    .map_fields = {},
                                    .merge_expr = std::move(expr),
                                    .guard = std::move(update_guard)};
            }
            auto result = parse_clause_field_list_or_single();
            if (!result.has_value()) {
                return std::nullopt;
            }
            return UpdateClause{.fields = std::move(result->fields),
                                .tuple_fields = std::move(result->tuple_fields),
                                .map_fields = std::move(result->map_fields),
                                .merge_expr = {},
                                .guard = std::move(update_guard)};
        }
        if (match(TokenKind::KeywordRename)) {
            auto fields = parse_field_list_or_single();
            if (!fields.has_value()) {
                return std::nullopt;
            }
            return RenameClause{.fields = std::move(*fields)};
        }
        if (match(TokenKind::KeywordMap)) {
            // Row-wise `map { name = expr, ... }`. Only plain assignments — no
            // tuple LHS and no `map ... =>` compile-time expansion (that form
            // stays inside select/update braces).
            if (!consume(TokenKind::LBrace, "expected '{' after 'map'")) {
                return std::nullopt;
            }
            auto result = parse_clause_field_list_after_open_brace();
            if (!result.has_value()) {
                return std::nullopt;
            }
            if (!result->tuple_fields.empty() || !result->map_fields.empty()) {
                error_ = make_error(previous(), "map { } takes only 'name = expr' fields");
                return std::nullopt;
            }
            for (const auto& field : result->fields) {
                if (field.expr == nullptr) {
                    error_ =
                        make_error(previous(), "map { } field '" + field.name + "' needs '= expr'");
                    return std::nullopt;
                }
            }
            return MapClause{.fields = std::move(result->fields)};
        }
        if (match(TokenKind::KeywordBy)) {
            if (match(TokenKind::LBrace)) {
                auto fields = parse_field_list_after_open_brace();
                if (!fields.has_value()) {
                    return std::nullopt;
                }
                return ByClause{.keys = std::move(*fields), .is_braced = true};
            }
            auto ident = consume_column_identifier("expected identifier after 'by'");
            if (!ident.has_value()) {
                return std::nullopt;
            }
            Field key{.name = std::move(*ident), .expr = nullptr};
            std::vector<Field> keys;
            keys.push_back(std::move(key));
            return ByClause{.keys = std::move(keys), .is_braced = false};
        }
        if (match(TokenKind::KeywordWindow)) {
            if (match(TokenKind::IntLiteral)) {
                return parse_row_window();
            }
            if (!consume(TokenKind::DurationLiteral, "expected duration literal after 'window'")) {
                return std::nullopt;
            }
            DurationLiteral duration{.text = std::string(previous().lexeme)};
            return WindowClause{
                .duration = std::move(duration), .rows = std::nullopt, .aligned = match_aligned()};
        }
        if (match(TokenKind::KeywordResample)) {
            if (!consume(TokenKind::DurationLiteral,
                         "expected duration literal after 'resample'")) {
                return std::nullopt;
            }
            DurationLiteral duration{.text = std::string(previous().lexeme)};
            return ResampleClause{.duration = std::move(duration), .aligned = match_aligned()};
        }
        if (match(TokenKind::KeywordMelt)) {
            auto fields = parse_field_list_or_single();
            if (!fields.has_value()) {
                return std::nullopt;
            }
            return MeltClause{.id_fields = std::move(*fields)};
        }
        if (match(TokenKind::KeywordDcast)) {
            auto name = consume_column_identifier("expected column name after 'dcast'");
            if (!name.has_value()) {
                return std::nullopt;
            }
            return DcastClause{.pivot_column = std::move(*name)};
        }
        if (match(TokenKind::KeywordCov)) {
            return CovClause{};
        }
        if (match(TokenKind::KeywordCorr)) {
            return CorrClause{};
        }
        if (match(TokenKind::KeywordTranspose)) {
            return TransposeClause{};
        }
        if (match(TokenKind::KeywordModel)) {
            return parse_model_clause();
        }
        if (starts_implicit_select_clause()) {
            auto result = parse_clause_field_list_or_single();
            if (!result.has_value()) {
                return std::nullopt;
            }
            return SelectClause{.fields = std::move(result->fields),
                                .tuple_fields = std::move(result->tuple_fields),
                                .map_fields = std::move(result->map_fields)};
        }
        error_ = make_error(peek(), "expected clause");
        return std::nullopt;
    }

    /// `index` is contextual: a clause only before its keys. `t[index]` and
    /// `t[index = x]` select a column of that name.
    [[nodiscard]] auto starts_index_clause() const -> bool {
        return check_contextual("index", TokenKind::LBrace) ||
               check_contextual("index", TokenKind::Identifier) ||
               check_contextual("index", TokenKind::QuotedIdentifier);
    }

    /// `, time <column>` after the keys of `index`. `time` stays a column name:
    /// no clause has a name directly after one.
    [[nodiscard]] auto starts_index_time() const -> bool {
        if (!check(TokenKind::Comma) || current_ + 2 >= tokens_.size()) {
            return false;
        }
        const Token& word = tokens_[current_ + 1];
        const TokenKind next = tokens_[current_ + 2].kind;
        return word.kind == TokenKind::Identifier && word.lexeme == "time" &&
               (next == TokenKind::Identifier || next == TokenKind::QuotedIdentifier);
    }

    [[nodiscard]] auto starts_implicit_select_clause() const -> bool {
        return check(TokenKind::Identifier) || check(TokenKind::QuotedIdentifier) ||
               check(TokenKind::LBrace);
    }

    auto validate_param_defaults(const std::vector<Param>& params) -> bool {
        bool saw_default = false;
        for (const auto& param : params) {
            if (param.default_value != nullptr) {
                saw_default = true;
                continue;
            }
            if (saw_default) {
                error_ =
                    make_error(peek(), "required parameter cannot follow a defaulted parameter");
                return false;
            }
        }
        return true;
    }

    /// Parse a formula term: a column name, `.` wildcard, or an interaction `a:b`.
    auto parse_formula_term() -> std::optional<FormulaTerm> {
        if (match(TokenKind::Dot)) {
            return FormulaTerm{.columns = {}, .is_dot = true};
        }
        auto name = consume_column_identifier("expected column name in formula");
        if (!name.has_value()) {
            return std::nullopt;
        }
        FormulaTerm term;
        term.columns.push_back(std::move(*name));
        if (check(TokenKind::ColonColon)) {
            error_ = make_error(peek(),
                                "'::' is not a formula operator; write an interaction as "
                                "'a:b'");
            return std::nullopt;
        }
        // Parse interaction terms: a:b:c...
        while (match(TokenKind::Colon)) {
            auto next = consume_column_identifier("expected column name after ':'");
            if (!next.has_value()) {
                return std::nullopt;
            }
            term.columns.push_back(std::move(*next));
        }
        return term;
    }

    /// Parse the RHS of a formula: `term + term - 1`, `term * term`, etc.
    /// The `*` (crossing) operator expands `a * b` to `a + b + a:b`.
    auto parse_formula_rhs(Formula& formula) -> bool {
        auto first = parse_formula_term();
        if (!first.has_value()) {
            return false;
        }
        // Check for crossing: term * term → main effects + interaction
        if (check(TokenKind::Star)) {
            // Collect the first term, then handle star
            std::vector<FormulaTerm> crossing_terms;
            crossing_terms.push_back(std::move(*first));
            while (match(TokenKind::Star)) {
                auto next = parse_formula_term();
                if (!next.has_value()) {
                    return false;
                }
                crossing_terms.push_back(std::move(*next));
            }
            // Expand crossing: add all main effects and all pairwise interactions
            for (const auto& t : crossing_terms) {
                formula.terms.push_back(t);
            }
            for (std::size_t i = 0; i < crossing_terms.size(); ++i) {
                for (std::size_t j = i + 1; j < crossing_terms.size(); ++j) {
                    FormulaTerm interaction;
                    for (const auto& c : crossing_terms[i].columns) {
                        interaction.columns.push_back(c);
                    }
                    for (const auto& c : crossing_terms[j].columns) {
                        interaction.columns.push_back(c);
                    }
                    formula.terms.push_back(std::move(interaction));
                }
            }
        } else {
            formula.terms.push_back(std::move(*first));
        }

        // Parse remaining `+ term` or `- 1` suffixes
        while (check(TokenKind::Plus) || check(TokenKind::Minus)) {
            if (match(TokenKind::Minus)) {
                // Expect `- 1` to remove intercept
                if (!match(TokenKind::IntLiteral)) {
                    error_ = make_error(peek(), "expected '1' after '-' in formula");
                    return false;
                }
                if (previous().lexeme != "1") {
                    error_ = make_error(previous(), "only '- 1' (remove intercept) is supported");
                    return false;
                }
                formula.has_intercept = false;
                continue;
            }
            // Plus
            advance();  // consume '+'
            auto term = parse_formula_term();
            if (!term.has_value()) {
                return false;
            }
            // Check for crossing after '+'
            if (check(TokenKind::Star)) {
                std::vector<FormulaTerm> crossing_terms;
                crossing_terms.push_back(std::move(*term));
                while (match(TokenKind::Star)) {
                    auto next = parse_formula_term();
                    if (!next.has_value()) {
                        return false;
                    }
                    crossing_terms.push_back(std::move(*next));
                }
                for (const auto& t : crossing_terms) {
                    formula.terms.push_back(t);
                }
                for (std::size_t i = 0; i < crossing_terms.size(); ++i) {
                    for (std::size_t j = i + 1; j < crossing_terms.size(); ++j) {
                        FormulaTerm interaction;
                        for (const auto& c : crossing_terms[i].columns) {
                            interaction.columns.push_back(c);
                        }
                        for (const auto& c : crossing_terms[j].columns) {
                            interaction.columns.push_back(c);
                        }
                        formula.terms.push_back(std::move(interaction));
                    }
                }
            } else {
                formula.terms.push_back(std::move(*term));
            }
        }
        return true;
    }

    /// Parse `model { response ~ terms, method = ols, ... }`.
    auto parse_model_clause() -> std::optional<Clause> {
        if (!consume(TokenKind::LBrace, "expected '{' after 'model'")) {
            return std::nullopt;
        }

        // Parse the formula: `response ~ rhs`, or `~ rhs` for unsupervised
        // methods (e.g. kmeans) that have no response.
        Formula formula;
        if (!check(TokenKind::Tilde)) {
            auto response = consume_column_identifier("expected response column name");
            if (!response.has_value()) {
                return std::nullopt;
            }
            formula.response = std::move(*response);
        }
        if (!consume(TokenKind::Tilde, "expected '~' after response variable")) {
            return std::nullopt;
        }
        if (!parse_formula_rhs(formula)) {
            return std::nullopt;
        }

        // Parse named parameters: , method = ols, lambda = 0.1, ...
        std::vector<ModelParam> params;
        while (match(TokenKind::Comma)) {
            // Allow trailing comma before '}'
            if (check(TokenKind::RBrace)) {
                break;
            }
            auto param_name = consume_identifier("expected parameter name");
            if (!param_name.has_value()) {
                return std::nullopt;
            }
            if (!consume(TokenKind::Eq, "expected '=' after parameter name")) {
                return std::nullopt;
            }
            auto value = parse_expression();
            if (!value) {
                return std::nullopt;
            }
            params.push_back(ModelParam{.name = std::move(*param_name), .value = std::move(value)});
        }

        if (!consume(TokenKind::RBrace, "expected '}' to close model clause")) {
            return std::nullopt;
        }

        return ModelClause{.formula = std::move(formula), .params = std::move(params)};
    }

    auto parse_order_keys() -> std::optional<std::pair<std::vector<OrderKey>, bool>> {
        std::vector<OrderKey> keys;
        bool is_braced = false;

        if (check(TokenKind::Comma) || check(TokenKind::RBracket)) {
            return std::make_pair(std::move(keys), is_braced);
        }

        if (match(TokenKind::LBrace)) {
            is_braced = true;
            if (!check(TokenKind::RBrace)) {
                do {
                    auto key = parse_order_key();
                    if (!key.has_value()) {
                        return std::nullopt;
                    }
                    keys.push_back(std::move(*key));
                } while (match(TokenKind::Comma) && !check(TokenKind::RBrace));
            }
            if (!consume(TokenKind::RBrace, "expected '}' after order list")) {
                return std::nullopt;
            }
            return std::make_pair(std::move(keys), is_braced);
        }

        auto key = parse_order_key();
        if (!key.has_value()) {
            return std::nullopt;
        }
        keys.push_back(std::move(*key));
        return std::make_pair(std::move(keys), is_braced);
    }

    auto parse_order_key() -> std::optional<OrderKey> {
        auto name = consume_column_identifier("expected order key");
        if (!name.has_value()) {
            return std::nullopt;
        }
        bool ascending = true;
        bool nulls_first = false;
        if (match(TokenKind::KeywordAsc)) {
            ascending = true;
        } else if (match(TokenKind::KeywordDesc)) {
            ascending = false;
        } else if (check(TokenKind::Identifier) &&
                   (peek().lexeme == "asc_nulls_first" || peek().lexeme == "desc_nulls_first")) {
            // Contextual, as `nulls` in a join is: a column may still be
            // named either word.
            ascending = advance().lexeme == "asc_nulls_first";
            nulls_first = true;
        }
        return OrderKey{
            .name = std::move(*name), .ascending = ascending, .nulls_first = nulls_first};
    }

    auto parse_rank_call() -> ExprPtr {
        std::vector<OrderKey> order_keys;
        bool explicit_order = false;
        std::vector<NamedArg> named_args;
        bool seen_named = false;

        if (match(TokenKind::KeywordOrder)) {
            explicit_order = true;
            auto parsed = parse_order_keys();
            if (!parsed.has_value()) {
                return nullptr;
            }
            order_keys = std::move(parsed->first);
            if (order_keys.empty()) {
                return fail_expr(previous(), "rank(order ...): expected at least one order key");
            }
        } else {
            auto key = parse_order_key();
            if (!key.has_value()) {
                return nullptr;
            }
            order_keys.push_back(std::move(*key));
        }

        while (match(TokenKind::Comma) && !check(TokenKind::RParen)) {
            seen_named = true;
            if (peek().kind != TokenKind::Identifier || peek_next().kind != TokenKind::Eq) {
                return fail_expr(peek(), "rank(): expected named argument after ','");
            }
            std::string arg_name{peek().lexeme};
            advance();
            advance();
            auto val = parse_expression();
            if (!val) {
                return nullptr;
            }
            named_args.push_back(NamedArg{.name = std::move(arg_name), .value = std::move(val)});
        }

        (void)seen_named;
        if (!consume(TokenKind::RParen, "expected ')' after rank arguments")) {
            return nullptr;
        }
        auto expr = std::make_unique<Expr>();
        expr->node = RankExpr{
            .order_keys = std::move(order_keys),
            .explicit_order = explicit_order,
            .named_args = std::move(named_args),
        };
        return expr;
    }

    auto parse_field_list_or_single() -> std::optional<std::vector<Field>> {
        if (check(TokenKind::LBrace)) {
            if (!consume(TokenKind::LBrace, "expected '{' to start field list")) {
                return std::nullopt;
            }
            return parse_field_list_after_open_brace();
        }
        auto field = parse_single_field();
        if (!field.has_value()) {
            return std::nullopt;
        }
        std::vector<Field> fields;
        fields.push_back(std::move(*field));
        return fields;
    }

    auto parse_field_list_after_open_brace() -> std::optional<std::vector<Field>> {
        std::vector<Field> fields;
        if (!check(TokenKind::RBrace)) {
            do {
                auto name = consume_column_identifier("expected field name");
                if (!name.has_value()) {
                    return std::nullopt;
                }
                ExprPtr expr = nullptr;
                if (match(TokenKind::Eq)) {
                    auto value = parse_expression();
                    if (!value) {
                        return std::nullopt;
                    }
                    expr = std::move(value);
                }
                fields.push_back(Field{.name = std::move(*name), .expr = std::move(expr)});
            } while (match(TokenKind::Comma) && !check(TokenKind::RBrace));
        }
        if (!consume(TokenKind::RBrace, "expected '}' after field list")) {
            return std::nullopt;
        }
        return fields;
    }

    auto parse_single_field() -> std::optional<Field> {
        auto name = consume_column_identifier("expected field name");
        if (!name.has_value()) {
            return std::nullopt;
        }
        ExprPtr expr = nullptr;
        if (match(TokenKind::Eq)) {
            auto value = parse_expression();
            if (!value) {
                return std::nullopt;
            }
            expr = std::move(value);
        }
        return Field{.name = std::move(*name), .expr = std::move(expr)};
    }

    // ── Clause field lists with tuple-LHS support ─────────────────────────────
    // Used by select and update clauses; other clauses (by, rename, etc.) keep
    // using parse_field_list_or_single / parse_field_list_after_open_brace.

    struct ClauseFields {
        std::vector<Field> fields;
        std::vector<TupleField> tuple_fields;
        std::vector<MapField> map_fields;
    };

    auto parse_map_binding() -> std::optional<MapBinding> {
        std::optional<std::string> index_name;
        std::string value_name;
        if (match(TokenKind::LParen)) {
            auto idx = consume_identifier("expected loop index name in map binding");
            if (!idx.has_value()) {
                return std::nullopt;
            }
            if (!consume(TokenKind::Comma, "expected ',' after loop index name")) {
                return std::nullopt;
            }
            auto val = consume_identifier("expected loop value name in map binding");
            if (!val.has_value()) {
                return std::nullopt;
            }
            match(TokenKind::Comma);
            if (!consume(TokenKind::RParen, "expected ')' after map binding")) {
                return std::nullopt;
            }
            index_name = std::move(*idx);
            value_name = std::move(*val);
        } else {
            auto val = consume_identifier("expected loop value name in map binding");
            if (!val.has_value()) {
                return std::nullopt;
            }
            value_name = std::move(*val);
        }
        if (!consume(TokenKind::KeywordIn, "expected 'in' in map binding")) {
            return std::nullopt;
        }
        auto src = consume_identifier("expected compile-time list name after 'in'");
        if (!src.has_value()) {
            return std::nullopt;
        }
        return MapBinding{
            .index_name = std::move(index_name),
            .value_name = std::move(value_name),
            .source_name = std::move(*src),
        };
    }

    auto parse_map_field() -> std::optional<MapField> {
        std::vector<MapBinding> bindings;
        do {
            auto binding = parse_map_binding();
            if (!binding.has_value()) {
                return std::nullopt;
            }
            bindings.push_back(std::move(*binding));
        } while (match(TokenKind::Comma));

        ExprPtr where_expr = nullptr;
        if (match(TokenKind::KeywordWhere)) {
            where_expr = parse_expression();
            if (!where_expr) {
                return std::nullopt;
            }
        }

        if (!consume(TokenKind::FatArrow, "expected '=>' in map field")) {
            return std::nullopt;
        }
        auto alias = consume_column_identifier("expected map field alias after '=>'");
        if (!alias.has_value()) {
            return std::nullopt;
        }
        if (!consume(TokenKind::Eq, "expected '=' after map field alias")) {
            return std::nullopt;
        }
        auto value = parse_expression();
        if (!value) {
            return std::nullopt;
        }
        return MapField{
            .bindings = std::move(bindings),
            .where_expr = std::move(where_expr),
            .alias_template = std::move(*alias),
            .expr = std::move(value),
        };
    }

    auto parse_clause_field_list_after_open_brace() -> std::optional<ClauseFields> {
        std::vector<Field> fields;
        std::vector<TupleField> tuple_fields;
        std::vector<MapField> map_fields;
        if (!check(TokenKind::RBrace)) {
            do {
                if (match(TokenKind::KeywordMap)) {
                    auto map_field = parse_map_field();
                    if (!map_field.has_value()) {
                        return std::nullopt;
                    }
                    map_fields.push_back(std::move(*map_field));
                } else if (match(TokenKind::LParen)) {
                    // Tuple LHS: (colA, colB, ...) = expr
                    std::vector<std::string> names;
                    do {
                        auto n = consume_column_identifier("expected column name in tuple LHS");
                        if (!n.has_value()) {
                            return std::nullopt;
                        }
                        names.push_back(std::move(*n));
                    } while (match(TokenKind::Comma) && !check(TokenKind::RParen));
                    if (!consume(TokenKind::RParen, "expected ')' after tuple column names")) {
                        return std::nullopt;
                    }
                    if (!consume(TokenKind::Eq, "expected '=' after tuple column names")) {
                        return std::nullopt;
                    }
                    auto value = parse_expression();
                    if (!value) {
                        return std::nullopt;
                    }
                    tuple_fields.push_back(
                        TupleField{.names = std::move(names), .expr = std::move(value)});
                } else {
                    auto name = consume_column_identifier("expected field name or '('");
                    if (!name.has_value()) {
                        return std::nullopt;
                    }
                    ExprPtr expr = nullptr;
                    if (match(TokenKind::Eq)) {
                        auto value = parse_expression();
                        if (!value) {
                            return std::nullopt;
                        }
                        expr = std::move(value);
                    }
                    fields.push_back(Field{.name = std::move(*name), .expr = std::move(expr)});
                }
            } while (match(TokenKind::Comma) && !check(TokenKind::RBrace));
        }
        if (!consume(TokenKind::RBrace, "expected '}' after field list")) {
            return std::nullopt;
        }
        return ClauseFields{.fields = std::move(fields),
                            .tuple_fields = std::move(tuple_fields),
                            .map_fields = std::move(map_fields)};
    }

    auto parse_clause_field_list_or_single() -> std::optional<ClauseFields> {
        if (check(TokenKind::LBrace)) {
            if (!consume(TokenKind::LBrace, "expected '{' to start field list")) {
                return std::nullopt;
            }
            return parse_clause_field_list_after_open_brace();
        }
        // Unbraced single field — no tuple support in single-field form
        auto field = parse_single_field();
        if (!field.has_value()) {
            return std::nullopt;
        }
        std::vector<Field> fields;
        fields.push_back(std::move(*field));
        return ClauseFields{.fields = std::move(fields), .tuple_fields = {}, .map_fields = {}};
    }

    /// `allow_resource`: a bare identifier names an `extern type` resource.
    /// Only `extern fn` and `fn` signatures take one; a resource binding
    /// takes its type from the call that produced it, never an annotation.
    auto parse_type(bool allow_resource = false) -> std::optional<Type> {
        if (auto scalar = parse_scalar_type()) {
            return Type{
                .kind = Type::Kind::Scalar, .arg = scalar->type, .decimal = scalar->decimal};
        }
        if (decimal_type_error_) {
            return std::nullopt;
        }
        if (match(TokenKind::KeywordSeries)) {
            if (!consume(TokenKind::Lt, "expected '<' after 'Series'")) {
                return std::nullopt;
            }
            auto arg = parse_scalar_type();
            if (!arg.has_value()) {
                if (!decimal_type_error_) {
                    error_ = make_error(peek(), "expected scalar type in Series<T>");
                }
                return std::nullopt;
            }
            if (!consume(TokenKind::Gt, "expected '>' after Series type argument")) {
                return std::nullopt;
            }
            return Type{.kind = Type::Kind::Series, .arg = arg->type, .decimal = arg->decimal};
        }
        if (match(TokenKind::KeywordDataFrame)) {
            if (match(TokenKind::Lt)) {
                auto schema = parse_schema_type();
                if (!schema.has_value()) {
                    return std::nullopt;
                }
                if (!consume(TokenKind::Gt, "expected '>' after DataFrame type argument")) {
                    return std::nullopt;
                }
                return Type{.kind = Type::Kind::DataFrame, .arg = std::move(*schema)};
            }
            return Type{.kind = Type::Kind::DataFrame, .arg = SchemaType{}};
        }
        if (match(TokenKind::KeywordTimeFrame)) {
            if (match(TokenKind::Lt)) {
                auto schema = parse_schema_type();
                if (!schema.has_value()) {
                    return std::nullopt;
                }
                if (!consume(TokenKind::Gt, "expected '>' after TimeFrame type argument")) {
                    return std::nullopt;
                }
                return Type{.kind = Type::Kind::TimeFrame, .arg = std::move(*schema)};
            }
            return Type{.kind = Type::Kind::TimeFrame, .arg = SchemaType{}};
        }
        if (allow_resource && match(TokenKind::ColonColon)) {
            // `::Name`: the global type, even inside a namespace that declares
            // one of the same name.
            auto first = consume_identifier("expected a type name after '::'");
            if (!first.has_value()) {
                return std::nullopt;
            }
            auto name = parse_qualified_rest(std::move(*first));
            if (!name.has_value()) {
                return std::nullopt;
            }
            return Type{.kind = Type::Kind::Resource, .resource = std::move(*name)};
        }
        if (check(TokenKind::Identifier)) {
            if (allow_resource) {
                advance();
                auto name = parse_qualified_rest(std::string(previous().lexeme));
                if (!name.has_value()) {
                    return std::nullopt;
                }
                return Type{.kind = Type::Kind::Resource, .resource = resolve_type_name(*name)};
            }
            const Token& at = peek();
            advance();
            const auto name = parse_qualified_rest(std::string(previous().lexeme));
            error_ = make_error(at, "unknown type '" + name.value_or(std::string(at.lexeme)) +
                                        "' (a resource type declared with 'extern type' "
                                        "can appear only in function signatures)");
            return std::nullopt;
        }
        error_ = make_error(peek(), "expected type");
        return std::nullopt;
    }

    /// A resource type named inside a namespace block means the innermost
    /// `extern type` of that name declared in this source, looking outward
    /// from the current namespace (`Connection` in `namespace adbc` is
    /// `adbc::Connection`). Anything else is taken as written.
    [[nodiscard]] auto resolve_type_name(const std::string& name) const -> std::string {
        if (name.contains("::")) {
            return name;
        }
        std::string scope = current_namespace_;
        while (!scope.empty()) {
            std::string candidate = scope;
            candidate.append("::").append(name);
            if (declared_types_.contains(candidate)) {
                return candidate;
            }
            const auto cut = scope.rfind("::");
            scope = cut == std::string::npos ? std::string{} : scope.substr(0, cut);
        }
        return name;
    }

    auto parse_schema_type() -> std::optional<SchemaType> {
        if (!consume(TokenKind::LBrace, "expected '{' to start schema type")) {
            return std::nullopt;
        }
        std::vector<SchemaField> fields;
        bool open = false;
        if (!check(TokenKind::RBrace)) {
            do {
                // A `*` entry marks the schema open (extra columns allowed). It
                // must be the last entry.
                if (match(TokenKind::Star)) {
                    open = true;
                    break;
                }
                auto name = consume_column_identifier("expected schema field name");
                if (!name.has_value()) {
                    return std::nullopt;
                }
                if (!consume(TokenKind::Colon, "expected ':' after schema field name")) {
                    return std::nullopt;
                }
                auto scalar = parse_scalar_type();
                if (!scalar.has_value()) {
                    if (!decimal_type_error_) {
                        error_ = make_error(peek(), "expected scalar type in schema field");
                    }
                    return std::nullopt;
                }
                const bool nullable = match(TokenKind::Question);
                fields.push_back(SchemaField{.name = std::move(*name),
                                             .type = scalar->type,
                                             .decimal = scalar->decimal,
                                             .nullable = nullable});
            } while (match(TokenKind::Comma) && !check(TokenKind::RBrace));
        }
        if (!consume(TokenKind::RBrace, "expected '}' after schema type")) {
            return std::nullopt;
        }
        return SchemaType{.fields = std::move(fields), .open = open};
    }

    struct ParsedScalarType {
        ScalarType type;
        std::optional<DecimalType> decimal = std::nullopt;
    };

    /// `Decimal(p, s)`: both parameters are integer literals, validated here so
    /// no later stage sees an impossible type. Sets `error_` on a malformed
    /// spelling (callers distinguish "no type here" from "bad type" by it).
    auto parse_decimal_type_params() -> std::optional<DecimalType> {
        if (!consume(TokenKind::LParen,
                     "expected '(' after 'Decimal' (Decimal(precision, scale))")) {
            return std::nullopt;
        }
        const auto read_int = [&](std::string_view what) -> std::optional<std::int64_t> {
            if (!check(TokenKind::IntLiteral)) {
                error_ = make_error(peek(), "expected integer " + std::string(what) +
                                                " in Decimal(precision, scale)");
                return std::nullopt;
            }
            advance();
            auto value = parse_int(previous().lexeme);
            if (!value.has_value()) {
                error_ = make_error(previous(), "invalid integer in Decimal type");
            }
            return value;
        };
        auto precision = read_int("precision");
        if (!precision.has_value() ||
            !consume(TokenKind::Comma, "expected ',' in Decimal(precision, scale)")) {
            return std::nullopt;
        }
        auto scale = read_int("scale");
        if (!scale.has_value() ||
            !consume(TokenKind::RParen, "expected ')' after Decimal(precision, scale)")) {
            return std::nullopt;
        }
        if (*precision < 1 || *precision > decimal::kMaxPrecision || *scale < 0 ||
            *scale > *precision) {
            error_ =
                make_error(previous(), "unsupported Decimal(" + std::to_string(*precision) + ", " +
                                           std::to_string(*scale) +
                                           "): precision must be 1..38 and scale 0..precision");
            return std::nullopt;
        }
        return DecimalType{.precision = static_cast<std::uint8_t>(*precision),
                           .scale = static_cast<std::uint8_t>(*scale)};
    }

    auto parse_scalar_type() -> std::optional<ParsedScalarType> {
        decimal_type_error_ = false;
        if (match(TokenKind::KeywordDecimal)) {
            const auto params = parse_decimal_type_params();
            if (!params.has_value()) {
                decimal_type_error_ = true;
                return std::nullopt;
            }
            return ParsedScalarType{.type = ScalarType::Decimal, .decimal = params};
        }
        auto simple = parse_simple_scalar_type();
        if (!simple.has_value()) {
            return std::nullopt;
        }
        return ParsedScalarType{.type = *simple};
    }

    auto parse_simple_scalar_type() -> std::optional<ScalarType> {
        if (match(TokenKind::KeywordInt)) {
            return ScalarType::Int64;
        }
        if (match(TokenKind::KeywordInt32)) {
            return ScalarType::Int32;
        }
        if (match(TokenKind::KeywordInt64)) {
            return ScalarType::Int64;
        }
        if (match(TokenKind::KeywordFloat32)) {
            return ScalarType::Float32;
        }
        if (match(TokenKind::KeywordFloat64)) {
            return ScalarType::Float64;
        }
        if (match(TokenKind::KeywordBool)) {
            return ScalarType::Bool;
        }
        if (match(TokenKind::KeywordString)) {
            return ScalarType::String;
        }
        if (match(TokenKind::KeywordDate)) {
            return ScalarType::Date;
        }
        if (match(TokenKind::KeywordTimestamp)) {
            return ScalarType::Timestamp;
        }
        return std::nullopt;
    }

    auto consume(TokenKind kind, std::string_view message) -> bool {
        if (check(kind)) {
            advance();
            return true;
        }
        error_ = make_error(peek(), message);
        return false;
    }

    auto consume_identifier(std::string_view message) -> std::optional<std::string> {
        if (match(TokenKind::Identifier)) {
            return std::string(previous().lexeme);
        }
        error_ = make_error(peek(), message);
        return std::nullopt;
    }

    auto consume_column_identifier(std::string_view message) -> std::optional<std::string> {
        if (match(TokenKind::Identifier)) {
            return std::string(previous().lexeme);
        }
        if (match(TokenKind::QuotedIdentifier)) {
            return unescape_quoted_identifier(previous().lexeme);
        }
        error_ = make_error(peek(), message);
        return std::nullopt;
    }

    [[nodiscard]] auto check(TokenKind kind) const -> bool {
        if (is_at_end()) {
            return kind == TokenKind::Eof;
        }
        return peek().kind == kind;
    }

    auto match(TokenKind kind) -> bool {
        if (!check(kind)) {
            return false;
        }
        advance();
        return true;
    }

    // `20 rows`, after `window` and its number. `rows` is matched as `aligned`
    // is, so it stays usable as a column name.
    auto parse_row_window() -> std::optional<Clause> {
        const Token number = previous();
        const auto rows = parse_int(number.lexeme);
        if (!check(TokenKind::Identifier) || (peek().lexeme != "rows" && peek().lexeme != "row")) {
            error_ =
                make_error(peek(), "expected 'rows' after 'window " + std::string(number.lexeme) +
                                       "' (a window of time has a unit, as in 'window 5m')");
            return std::nullopt;
        }
        advance();
        if (!rows.has_value() || *rows <= 0) {
            error_ = make_error(number, "a window needs at least 1 row");
            return std::nullopt;
        }
        if (check(TokenKind::Identifier) && peek().lexeme == "aligned") {
            error_ = make_error(peek(), "'aligned' needs a window of time, as in 'window 5m'");
            return std::nullopt;
        }
        return WindowClause{.duration = {}, .rows = rows};
    }

    // Optional `aligned` modifier after a `window`/`resample` duration. Matched
    // as a contextual identifier so `aligned` stays usable as a column name.
    auto match_aligned() -> bool {
        if (check(TokenKind::Identifier) && peek().lexeme == "aligned") {
            advance();
            return true;
        }
        return false;
    }

    auto advance() -> const Token& {
        if (!is_at_end()) {
            current_ += 1;
        }
        return previous();
    }

    [[nodiscard]] auto is_at_end() const -> bool { return peek().kind == TokenKind::Eof; }

    [[nodiscard]] auto peek() const -> const Token& { return tokens_[current_]; }

    [[nodiscard]] auto peek_next() const -> const Token& {
        if (current_ + 1 < tokens_.size()) {
            return tokens_[current_ + 1];
        }
        return tokens_.back();  // EOF token
    }

    [[nodiscard]] auto previous() const -> const Token& { return tokens_[current_ - 1]; }

    static auto make_error(const Token& token, std::string_view message) -> ParseError {
        return ParseError{
            .message = std::string(message),
            .line = token.line,
            .column = token.column,
        };
    }

    static auto format_token(const Token& token) -> std::string {
        if (token.kind == TokenKind::Eof || token.lexeme.empty()) {
            return "'<eof>'";
        }
        return ibex::formatting::format("'{}'", std::string(token.lexeme));
    }

    auto fail_expr(const Token& token, std::string_view message) -> ExprPtr {
        error_ = make_error(token, message);
        return nullptr;
    }

    static auto parse_int(std::string_view text) -> std::optional<std::int64_t> {
        std::int64_t value = 0;
        const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
        if (result.ec != std::errc()) {
            return std::nullopt;
        }
        return value;
    }

    static auto parse_double(std::string_view text) -> std::optional<double> {
        const std::string tmp(text);
        char* end = nullptr;
        double value = std::strtod(tmp.c_str(), &end);
        if (end == tmp.c_str()) {
            return std::nullopt;
        }
        return value;
    }

    static auto unescape_string(std::string_view text) -> std::string {
        if (text.size() < 2) {
            return std::string(text);
        }
        std::string result;
        result.reserve(text.size() - 2);
        for (std::size_t idx = 1; idx + 1 < text.size(); ++idx) {
            const char ch = text[idx];
            if (ch == '\\' && idx + 1 < text.size() - 1) {
                const char next = text[idx + 1];
                switch (next) {
                    case 'n':
                        result.push_back('\n');
                        break;
                    case 'r':
                        result.push_back('\r');
                        break;
                    case 't':
                        result.push_back('\t');
                        break;
                    case '0':
                        result.push_back('\0');
                        break;
                    case '"':
                        result.push_back('"');
                        break;
                    case '\\':
                        result.push_back('\\');
                        break;
                    default:
                        result.push_back(next);
                        break;
                }
                idx += 1;
                continue;
            }
            result.push_back(ch);
        }
        return result;
    }

    static auto unescape_quoted_identifier(std::string_view text) -> std::string {
        if (text.size() < 2) {
            return std::string(text);
        }
        std::string result;
        result.reserve(text.size() - 2);
        for (std::size_t idx = 1; idx + 1 < text.size(); ++idx) {
            const char ch = text[idx];
            if (ch == '\\' && idx + 1 < text.size() - 1) {
                const char next = text[idx + 1];
                switch (next) {
                    case '`':
                        result.push_back('`');
                        break;
                    case '\\':
                        result.push_back('\\');
                        break;
                    default:
                        result.push_back(next);
                        break;
                }
                idx += 1;
                continue;
            }
            result.push_back(ch);
        }
        return result;
    }

    // True if a backtick-string body uses `${...}` interpolation (vs. being a
    // plain quoted column identifier like `Sepal.Length`).
    static auto is_interpolated(std::string_view content) -> bool { return content.contains("${"); }

    // Parse one embedded `${...}` expression (the text between the braces) by
    // re-lexing and parsing it as a standalone expression.
    auto parse_embedded_expression(std::string_view src) -> ExprPtr {
        auto tokens = tokenize(src);
        Parser sub(std::move(tokens));
        auto expr = sub.parse_expression();
        if (!expr) {
            error_ = sub.error_;
            return nullptr;
        }
        if (!sub.is_at_end()) {
            error_ = make_error(peek(),
                                "invalid expression in string interpolation: " + std::string(src));
            return nullptr;
        }
        return expr;
    }

    // Desugar an interpolated backtick string `lit${e0}lit${e1}lit` into
    // `__interp(lit0, e0, lit1, e1, ..., litN)` — a CallExpr whose args alternate
    // string-literal segments and embedded value expressions. The runtime and the
    // REPL stringify every argument and concatenate, so the literals carry through
    // verbatim and the embedded expressions are formatted in place.
    auto build_interpolation(const std::string& content) -> ExprPtr {
        std::vector<ExprPtr> args;
        std::string literal;
        const auto flush_literal = [&] {
            auto lit = std::make_unique<Expr>();
            lit->node = LiteralExpr{.value = literal};
            args.push_back(std::move(lit));
            literal.clear();
        };
        for (std::size_t i = 0; i < content.size();) {
            if (content[i] == '$' && i + 1 < content.size() && content[i + 1] == '{') {
                flush_literal();
                std::size_t depth = 1;
                std::size_t j = i + 2;
                std::string inner;
                while (j < content.size() && depth > 0) {
                    const char c = content[j];
                    if (c == '{') {
                        depth += 1;
                        inner.push_back(c);
                    } else if (c == '}') {
                        depth -= 1;
                        if (depth == 0) {
                            break;
                        }
                        inner.push_back(c);
                    } else {
                        inner.push_back(c);
                    }
                    j += 1;
                }
                if (depth != 0) {
                    error_ = make_error(peek(), "unterminated '${' in string interpolation");
                    return nullptr;
                }
                if (inner.empty()) {
                    error_ = make_error(peek(), "empty '${}' in string interpolation");
                    return nullptr;
                }
                auto embedded = parse_embedded_expression(inner);
                if (!embedded) {
                    return nullptr;
                }
                args.push_back(std::move(embedded));
                i = j + 1;  // skip past the closing '}'
            } else {
                literal.push_back(content[i]);
                i += 1;
            }
        }
        flush_literal();  // trailing literal segment (possibly empty)
        auto call = std::make_unique<Expr>();
        call->node = CallExpr{.callee = "__interp", .args = std::move(args), .named_args = {}};
        return call;
    }

    static auto parse_date_literal(std::string_view text) -> std::optional<Date> {
        if (text.size() != 10 || text[4] != '-' || text[7] != '-') {
            return std::nullopt;
        }
        const auto parse_int = [](std::string_view part) -> std::optional<int> {
            int value = 0;
            const auto result = std::from_chars(part.data(), part.data() + part.size(), value);
            if (result.ec != std::errc()) {
                return std::nullopt;
            }
            return value;
        };
        auto year = parse_int(text.substr(0, 4));
        auto month = parse_int(text.substr(5, 2));
        auto day = parse_int(text.substr(8, 2));
        if (!year || !month || !day) {
            return std::nullopt;
        }
        using namespace std::chrono;
        const year_month_day ymd{std::chrono::year{*year},
                                 std::chrono::month{static_cast<unsigned>(*month)},
                                 std::chrono::day{static_cast<unsigned>(*day)}};
        if (!ymd.ok()) {
            return std::nullopt;
        }
        const sys_days days_since = sys_days{ymd};
        const auto days = days_since.time_since_epoch().count();
        if (days < std::numeric_limits<std::int32_t>::min() ||
            days > std::numeric_limits<std::int32_t>::max()) {
            return std::nullopt;
        }
        return Date{static_cast<std::int32_t>(days)};
    }

    static auto parse_timestamp_literal(std::string_view text) -> std::optional<Timestamp> {
        if (text.size() < 19 || text[4] != '-' || text[7] != '-' ||
            (text[10] != 'T' && text[10] != ' ') || text[13] != ':' || text[16] != ':') {
            return std::nullopt;
        }
        const auto parse_int = [](std::string_view part) -> std::optional<int> {
            int value = 0;
            const auto result = std::from_chars(part.data(), part.data() + part.size(), value);
            if (result.ec != std::errc()) {
                return std::nullopt;
            }
            return value;
        };
        auto year = parse_int(text.substr(0, 4));
        auto month = parse_int(text.substr(5, 2));
        auto day = parse_int(text.substr(8, 2));
        auto hour = parse_int(text.substr(11, 2));
        auto minute = parse_int(text.substr(14, 2));
        auto second = parse_int(text.substr(17, 2));
        if (!year || !month || !day || !hour || !minute || !second) {
            return std::nullopt;
        }
        if (*hour > 23 || *minute > 59 || *second > 59 || *hour < 0 || *minute < 0 || *second < 0) {
            return std::nullopt;
        }
        std::size_t pos = 19;
        std::int64_t nanos = 0;
        if (pos < text.size() && text[pos] == '.') {
            pos += 1;
            const std::size_t start = pos;
            while (pos < text.size() && std::isdigit(static_cast<unsigned char>(text[pos])) != 0) {
                pos += 1;
            }
            const std::size_t digits = pos - start;
            if (digits == 0 || digits > 9) {
                return std::nullopt;
            }
            std::int64_t frac = 0;
            const auto result = std::from_chars(text.data() + start, text.data() + pos, frac);
            if (result.ec != std::errc()) {
                return std::nullopt;
            }
            for (std::size_t i = digits; i < 9; ++i) {
                frac *= 10;
            }
            nanos = frac;
        }
        if (pos < text.size() && text[pos] == 'Z') {
            pos += 1;
        }
        if (pos != text.size()) {
            return std::nullopt;
        }
        using namespace std::chrono;
        const year_month_day ymd{std::chrono::year{*year},
                                 std::chrono::month{static_cast<unsigned>(*month)},
                                 std::chrono::day{static_cast<unsigned>(*day)}};
        if (!ymd.ok()) {
            return std::nullopt;
        }
        const sys_days day_point{ymd};

        constexpr std::int64_t kNanosPerSecond = 1'000'000'000;
        constexpr std::int64_t kNanosPerDay = 86'400 * kNanosPerSecond;
        const auto day_count = static_cast<std::int64_t>(day_point.time_since_epoch().count());
        const auto time_of_day_nanos =
            (((static_cast<std::int64_t>(*hour) * 3600) +
              (static_cast<std::int64_t>(*minute) * 60) + static_cast<std::int64_t>(*second)) *
             kNanosPerSecond) +
            nanos;

        const auto checked_mul = [](std::int64_t lhs,
                                    std::int64_t rhs) -> std::optional<std::int64_t> {
            if (lhs == 0 || rhs == 0) {
                return std::int64_t{0};
            }
            if (lhs > 0) {
                if (rhs > 0) {
                    if (lhs > std::numeric_limits<std::int64_t>::max() / rhs) {
                        return std::nullopt;
                    }
                } else if (rhs < std::numeric_limits<std::int64_t>::min() / lhs) {
                    return std::nullopt;
                }
            } else if (rhs > 0) {
                if (lhs < std::numeric_limits<std::int64_t>::min() / rhs) {
                    return std::nullopt;
                }
            } else if (lhs != 0 && rhs < std::numeric_limits<std::int64_t>::max() / lhs) {
                return std::nullopt;
            }
            return lhs * rhs;
        };
        const auto checked_add = [](std::int64_t lhs,
                                    std::int64_t rhs) -> std::optional<std::int64_t> {
            if (rhs > 0 && lhs > std::numeric_limits<std::int64_t>::max() - rhs) {
                return std::nullopt;
            }
            if (rhs < 0 && lhs < std::numeric_limits<std::int64_t>::min() - rhs) {
                return std::nullopt;
            }
            return lhs + rhs;
        };

        auto day_nanos = checked_mul(day_count, kNanosPerDay);
        if (!day_nanos.has_value()) {
            return std::nullopt;
        }
        auto total = checked_add(*day_nanos, time_of_day_nanos);
        if (!total.has_value()) {
            return std::nullopt;
        }
        return Timestamp{*total};
    }

    static auto is_null_literal(const Expr& expr) -> bool {
        const auto* call = std::get_if<CallExpr>(&expr.node);
        return call != nullptr && call->callee == "__null" && call->args.empty();
    }

    /// `T(NULL)`: a null of type T. NULL alone has no type, so the cast is
    /// spelled as the typed-null form the language already has -- a `case`
    /// whose never-taken arm fixes the type: `case { false => T(0), else =>
    /// NULL }`. Every evaluation path already runs it.
    /// `T(NULL)`: a NULL of the cast's type, as a literal.
    static auto make_typed_null(ScalarKind kind, DecimalType decimal = {}) -> ExprPtr {
        auto expr = std::make_unique<Expr>();
        expr->node = LiteralExpr{.value = NullScalar{kind, decimal}};
        return expr;
    }

    static auto make_literal(std::int64_t value) -> ExprPtr {
        auto expr = std::make_unique<Expr>();
        expr->node = LiteralExpr{.value = value};
        return expr;
    }

    static auto make_literal(double value) -> ExprPtr {
        auto expr = std::make_unique<Expr>();
        expr->node = LiteralExpr{.value = value};
        return expr;
    }

    static auto make_literal(bool value) -> ExprPtr {
        auto expr = std::make_unique<Expr>();
        expr->node = LiteralExpr{.value = value};
        return expr;
    }

    static auto make_literal(std::string value) -> ExprPtr {
        auto expr = std::make_unique<Expr>();
        expr->node = LiteralExpr{.value = std::move(value)};
        return expr;
    }

    static auto make_literal(DurationLiteral value) -> ExprPtr {
        auto expr = std::make_unique<Expr>();
        expr->node = LiteralExpr{.value = std::move(value)};
        return expr;
    }

    static auto make_literal(Date value) -> ExprPtr {
        auto expr = std::make_unique<Expr>();
        expr->node = LiteralExpr{.value = value};
        return expr;
    }

    static auto make_literal(Timestamp value) -> ExprPtr {
        auto expr = std::make_unique<Expr>();
        expr->node = LiteralExpr{.value = value};
        return expr;
    }

    static auto make_literal(DecimalValue value) -> ExprPtr {
        auto expr = std::make_unique<Expr>();
        expr->node = LiteralExpr{.value = value};
        return expr;
    }

    static auto make_unary(UnaryOp op, ExprPtr expr) -> ExprPtr {
        auto node = std::make_unique<Expr>();
        node->node = UnaryExpr{.op = op, .expr = std::move(expr)};
        return node;
    }

    static auto make_binary(BinaryOp op, ExprPtr left, ExprPtr right) -> ExprPtr {
        auto node = std::make_unique<Expr>();
        node->node = BinaryExpr{
            .op = op,
            .left = std::move(left),
            .right = std::move(right),
        };
        return node;
    }

    /// `a || b || c` or `a && b && c`: associated to the left, or as a balanced
    /// tree where the chain is long. The operators are associative and keep
    /// their operands' order, so only the depth differs, and with it the stack
    /// and the time that everything walking the tree needs.
    static auto make_logical_chain(BinaryOp op, std::span<ExprPtr> operands) -> ExprPtr {
        if (operands.size() > ir::kMaxLinearLogicalChain) {
            const std::size_t half = operands.size() / 2;
            auto left = make_logical_chain(op, operands.first(half));
            return make_binary(op, std::move(left), make_logical_chain(op, operands.subspan(half)));
        }
        auto expr = std::move(operands.front());
        for (auto& operand : operands.subspan(1)) {
            expr = make_binary(op, std::move(expr), std::move(operand));
        }
        return expr;
    }

    std::vector<Token> tokens_;
    std::size_t current_ = 0;
    /// The namespace whose block is being parsed (`a::b`); empty at global scope.
    std::string current_namespace_;
    /// Qualified names of the `fn` / `extern fn` and `extern type`
    /// declarations seen so far in this source.
    robin_hood::unordered_set<std::string> declared_functions_;
    robin_hood::unordered_set<std::string> declared_types_;
    ParseError error_{};
    /// Set when `parse_scalar_type` consumed `Decimal` but its `(p, s)` was
    /// malformed, so callers keep that precise error instead of overwriting it
    /// with a generic "expected type".
    bool decimal_type_error_ = false;
};

}  // namespace

auto ParseError::format() const -> std::string {
    return ibex::formatting::format("{}:{}: {}", line, column, message);
}

auto parse(std::string_view source) -> ParseResult {
    Parser parser(tokenize(source));
    auto program = parser.parse_program();
    if (!program.has_value()) {
        return std::unexpected(program.error());
    }
    if (auto qualified = qualify_sibling_calls(*program); !qualified) {
        return std::unexpected(qualified.error());
    }
    auto analysis = analyze_effects(*program);
    if (!analysis.has_value()) {
        return std::unexpected(analysis.error());
    }
    return program;
}

}  // namespace ibex::parser
