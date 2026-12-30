// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/core/asof.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace ibex::parser {

enum class ScalarType : std::uint8_t {
    Int32,
    Int64,
    Float32,
    Float64,
    Bool,
    String,
    Date,
    Timestamp,
    /// `Decimal(p, s)`; the parameters are carried beside the type
    /// (`SchemaField::decimal`, `Type::decimal`).
    Decimal,
};

/// The kind of value a declared scalar type holds: a scalar is always 64-bit,
/// so Int32/Float32 declare an Int/Double value.
[[nodiscard]] constexpr auto scalar_kind_of(ScalarType type) -> ScalarKind {
    switch (type) {
        case ScalarType::Int32:
        case ScalarType::Int64:
            return ScalarKind::Int;
        case ScalarType::Float32:
        case ScalarType::Float64:
            return ScalarKind::Double;
        case ScalarType::Bool:
            return ScalarKind::Bool;
        case ScalarType::String:
            return ScalarKind::String;
        case ScalarType::Date:
            return ScalarKind::Date;
        case ScalarType::Timestamp:
            return ScalarKind::Timestamp;
        case ScalarType::Decimal:
            return ScalarKind::Decimal;
    }
    return ScalarKind::Int;
}

struct SchemaField {
    std::string name;
    ScalarType type = ScalarType::Int64;
    /// Set exactly when `type` is `Decimal`.
    std::optional<DecimalType> decimal = std::nullopt;
    /// Written `T?`: the column may hold nulls. Unmarked, the declaration
    /// asserts it holds none, and a null in the data is an error where the
    /// declaration is checked (SPEC.md 3.6).
    bool nullable = false;
};

struct SchemaType {
    std::vector<SchemaField> fields;
    /// True when the schema ends with a `*` wildcard, meaning "at least these
    /// columns; extra columns are allowed" (an open schema). When false the
    /// schema is exact/closed: exactly the listed columns.
    bool open = false;
};

using TypeArg = std::variant<ScalarType, SchemaType>;

struct Expr;
using ExprPtr = std::unique_ptr<Expr>;

struct Type {
    enum class Kind : std::uint8_t {
        Scalar,
        Series,
        DataFrame,
        TimeFrame,
        /// An opaque resource a plugin declares with `extern type` (an ADBC
        /// connection, say): it can be bound, passed and returned, never
        /// inspected, computed on, or put in a column. `resource` names it.
        Resource,
    };

    Kind kind = Kind::Scalar;
    TypeArg arg = ScalarType::Int64;
    /// Set exactly when `arg` is `ScalarType::Decimal`.
    std::optional<DecimalType> decimal = std::nullopt;
    /// The declared name when `kind` is `Resource`; empty otherwise. The
    /// explicit {} keeps designated initializers that omit it silent under
    /// -Wmissing-designated-field-initializers.
    // NOLINTNEXTLINE(readability-redundant-member-init)
    std::string resource{};
};

struct Param {
    std::string name;
    Type type;
    ExprPtr default_value;
    enum class Effect : std::uint8_t {
        Const,
        Mutable,
        Consume,
    };
    Effect effect = Effect::Const;
};

enum class EffectKind : std::uint8_t {
    IoRead,
    IoWrite,
    Nondet,
    State,
    Blocking,
    MayFail,
};

struct EffectSpec {
    EffectKind kind = EffectKind::MayFail;
    std::optional<std::string> resource;
};

struct DurationLiteral {
    std::string text;
};

struct IdentifierExpr {
    std::string name;
    /// Set by the scope-escape prefix `^name` (SPEC.md Section 6.2): the name
    /// resolves in lexical scope only, never against the enclosing block's
    /// column scope, even when a column of the same name shadows it.
    bool lexical = false;
};

struct LiteralExpr {
    /// `NullScalar` is a NULL whose type is written where it stands:
    /// `Int64(NULL)`, `Decimal(NULL, 10, 2)`, `let x: Int64 = NULL;`.
    std::variant<std::int64_t, double, bool, std::string, DurationLiteral, Date, Timestamp,
                 DecimalValue, NullScalar>
        value;
};

struct CaseArm {
    ExprPtr condition;
    ExprPtr value;
};

/// First-match value selection. When `selector` is present, each arm condition
/// is compared to it for equality (`case side { "BUY" => 1, ... }`).
struct CaseExpr {
    ExprPtr selector;
    std::vector<CaseArm> arms;
    ExprPtr else_value;
};

enum class UnaryOp : std::uint8_t {
    Negate,
    Not,
    IsNull,     // expr is null
    IsNotNull,  // expr is not null
};

enum class BinaryOp : std::uint8_t {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
};

enum class JoinKind : std::uint8_t {
    Inner,
    Left,
    Right,
    Outer,
    Semi,
    Anti,
    Cross,
    Asof,
};

struct Field {
    std::string name;
    ExprPtr expr;
};

/// Tuple-LHS field assignment: `(colA, colB) = expr` inside select/update.
/// The RHS must evaluate to a DataFrame; each name is bound to the
/// corresponding column of the result.
struct TupleField {
    std::vector<std::string> names;
    ExprPtr expr;
};

struct MapBinding {
    std::optional<std::string> index_name;
    std::string value_name;
    std::string source_name;
};

struct MapField {
    std::vector<MapBinding> bindings;
    ExprPtr where_expr;
    std::string alias_template;
    ExprPtr expr;
};

struct OrderKey {
    std::string name;
    bool ascending = true;
    /// `asc_nulls_first` / `desc_nulls_first`: nulls before every value.
    bool nulls_first = false;
};

struct FilterClause {
    ExprPtr predicate;
};

struct SelectClause {
    std::vector<Field> fields;
    std::vector<TupleField> tuple_fields;
    std::vector<MapField> map_fields;
};

struct DistinctClause {
    std::vector<Field> fields;
};

struct UpdateClause {
    std::vector<Field> fields;
    std::vector<TupleField> tuple_fields;
    std::vector<MapField> map_fields;
    /// Set for the `update = expr` form: all columns of the result are merged in.
    ExprPtr merge_expr;
    /// Set for the guarded form `where <predicate> update { ... }`: the update
    /// applies only to rows where the predicate is true; other rows keep their
    /// existing values. Null for an unguarded update.
    ExprPtr guard;
};

struct RenameClause {
    std::vector<Field> fields;
};

struct OrderClause {
    std::vector<OrderKey> keys;
    bool is_braced = false;
    /// Written `index`: the result is a TimeFrame if a key is its time index.
    bool is_index = false;
    /// The key written after `time`: the time index of an `index` clause.
    std::optional<std::string> time_key = std::nullopt;
};

struct HeadClause {
    ExprPtr count;
};

struct TailClause {
    ExprPtr count;
};

struct ByClause {
    std::vector<Field> keys;
    bool is_braced = false;
};

struct WindowClause {
    DurationLiteral duration;                         ///< `window 5m`; not set where `rows` is
    std::optional<std::int64_t> rows = std::nullopt;  ///< `window 20 rows`
    bool aligned = false;  ///< `aligned` modifier: reset rolling windows on the epoch grid
};

struct ResampleClause {
    DurationLiteral duration;
    bool aligned = false;  ///< `aligned` modifier: accepted for symmetry — resample is always
                           ///< epoch-aligned, so this has no additional effect today
};

struct MeltClause {
    std::vector<Field> id_fields;
};

/// Row-wise `map { name = expr, ... }`: evaluate the field expressions once per
/// input row, with that row's columns in scope as scalars. Cell expressions may
/// call effectful externs (`csv::read`, `parquet::write`). Output is one row per
/// input row with exactly the named columns. Must be the last clause of a block.
struct MapClause {
    std::vector<Field> fields;
};

struct DcastClause {
    std::string pivot_column;
};

/// Covariance matrix: all numeric columns → N×N Float64 table + leading "column" label column.
struct CovClause {};

/// Pearson correlation matrix: same shape as CovClause, values in [-1, 1].
struct CorrClause {};

/// Transpose: rotate rows↔columns. All data columns must share the same type.
/// One optional String/Categorical label column names the output columns.
struct TransposeClause {};

/// A single term in a model formula: column name, interaction (a:b), or the
/// "all other columns" wildcard (`.`).
struct FormulaTerm {
    /// Column names in this term.  A main-effect has one entry; an interaction
    /// (e.g. `a:b`) has two or more.
    std::vector<std::string> columns;

    /// True when this term is the `.` (all-other-columns) wildcard.
    bool is_dot = false;
};

/// Model formula: `response ~ term + term + ...`.
/// `- 1` removes the implicit intercept.
struct Formula {
    std::string response;
    std::vector<FormulaTerm> terms;
    bool has_intercept = true;  ///< false when `- 1` appears on the RHS
};

/// Named parameter inside a model clause: `method = ols`, `lambda = 0.1`.
struct ModelParam {
    std::string name;
    ExprPtr value;
};

/// Model clause: `model { y ~ x1 + x2, method = ols }`.
/// Contains the formula and zero or more named parameters.
struct ModelClause {
    Formula formula;
    std::vector<ModelParam> params;
};

using Clause = std::variant<FilterClause, SelectClause, DistinctClause, UpdateClause, RenameClause,
                            OrderClause, HeadClause, TailClause, ByClause, WindowClause,
                            ResampleClause, MeltClause, DcastClause, CovClause, CorrClause,
                            TransposeClause, ModelClause, MapClause>;

struct BlockExpr {
    ExprPtr base;
    std::vector<Clause> clauses;
};

struct NamedArg {
    std::string name;
    ExprPtr value;
};

struct CallExpr {
    std::string callee;
    std::vector<ExprPtr> args;
    std::vector<NamedArg> named_args;
};

struct RankExpr {
    std::vector<OrderKey> order_keys;
    bool explicit_order = false;
    std::vector<NamedArg> named_args;
};

struct UnaryExpr {
    UnaryOp op = UnaryOp::Negate;
    ExprPtr expr;
};

struct BinaryExpr {
    BinaryOp op = BinaryOp::Add;
    ExprPtr left;
    ExprPtr right;
};

struct GroupExpr {
    ExprPtr expr;
};

/// Array literal: `[expr, expr, ...]` — represents a typed column vector.
/// All elements must have the same literal type; validated during lowering.
struct ArrayLiteralExpr {
    std::vector<ExprPtr> elements;
};

/// A named column in a Table constructor: `name = [...]`.
struct TableColumnDef {
    std::string name;
    ExprPtr expr;  ///< Expected to be an ArrayLiteralExpr after parsing.
};

/// Table constructor expression. Two forms:
///   - Literal:  `Table { col1 = [...], col2 = [...] }` — `columns` populated,
///     `row_count` null. All columns must have the same length (checked in
///     lowering).
///   - Empty n-row frame:  `Table(n)` — `row_count` set, `columns` empty. Yields
///     a frame with `n` rows and no columns, for use as a generation scaffold
///     (e.g. `Table(4000)[update { x = rand_normal(0.0, 1.0) }]`).
struct TableExpr {
    std::vector<TableColumnDef> columns;
    ExprPtr row_count;  ///< non-null iff the `Table(n)` paren form was used
};

/// One equijoin key pair. Same-name syntax stores the same name on both sides;
/// mapped syntax (`left_name = right_name`) keeps the two input names distinct.
struct JoinKey {
    std::string left;
    std::string right;

    auto operator==(const JoinKey&) const -> bool = default;
};

/// `nulls equal` / `nulls never`: whether a null equijoin key matches another
/// null. Mirrors `ir::NullMatch`; the AST keeps its own so the parser does not
/// depend on the IR headers.
/// `expect n:1` — see `ir::JoinExpect`. The AST keeps its own so the parser
/// does not depend on the IR headers.
enum class JoinMultiplicity : std::uint8_t {
    Many,
    One,
};

/// `take first` / `last` / `any` — see `ir::MatchSelection`.
enum class MatchSelection : std::uint8_t {
    All,
    First,
    Last,
    Any,
};

/// No defaults, so the compiler names any site that forgets a field — see
/// `ir::JoinExpect`.
struct JoinExpect {
    JoinMultiplicity left;
    JoinMultiplicity right;

    auto operator==(const JoinExpect&) const -> bool = default;
};

enum class JoinNullMatch : std::uint8_t {
    Never,
    Equal,
};

/// `suffix { "_left", "_right" }`: how the join renames columns held by both
/// inputs. Absent, such a collision is an error rather than a silent rename.
struct JoinSuffix {
    std::string left;
    std::string right;

    auto operator==(const JoinSuffix&) const -> bool = default;
};

struct JoinExpr {
    JoinKind kind = JoinKind::Inner;
    ExprPtr left;
    ExprPtr right;
    std::vector<JoinKey> keys;
    std::optional<ExprPtr> predicate;  ///< non-equijoin predicate (mutually exclusive with keys)
    std::optional<JoinSuffix> suffix;  ///< absent: a collision is an error
    /// `nulls equal` / `nulls never`; absent means the default, `Never`.
    std::optional<JoinNullMatch> null_match;
    /// `expect n:1`; absent means `n:n`, which asserts nothing.
    std::optional<JoinExpect> expect;
    /// `take first` / `last` / `any`; absent means every match is kept.
    std::optional<MatchSelection> take;
    AsofOptions asof{};
};

/// `Stream { source = call_expr, transform = [clauses...], sink = call_expr }`
///
/// source   — an extern call returning DataFrame; called in a loop (empty = EOF).
/// transform — anonymous block clauses applied to the accumulated buffer.
///             The lowerer synthesises ScanNode("__stream_input__") as the implicit base.
/// sink_callee / sink_args — the table-consumer extern that receives each output batch;
///             the stream runtime prepends the output Table as the first argument.
struct StreamExpr {
    ExprPtr source;                 ///< source call expression (e.g. udp::recv(9001))
    std::vector<Clause> transform;  ///< anonymous block clauses
    std::string sink_callee;        ///< name of the sink extern fn
    std::vector<ExprPtr>
        sink_args;  ///< extra scalar args for the sink (table prepended at runtime)
};

/// `expr as DataFrame<{ ... }>` — a runtime-checked schema ascription.
/// `type` is a DataFrame/TimeFrame type carrying the asserted schema.
struct AscribeExpr {
    ExprPtr base;
    Type type;
};

struct Expr {
    std::variant<IdentifierExpr, LiteralExpr, CaseExpr, CallExpr, RankExpr, UnaryExpr, BinaryExpr,
                 GroupExpr, BlockExpr, JoinExpr, StreamExpr, ArrayLiteralExpr, TableExpr,
                 AscribeExpr>
        node;
};

struct LetStmt {
    bool is_mut = false;
    std::string name;
    std::optional<Type> type;
    ExprPtr value;
    std::size_t start_line = 0;
    std::size_t end_line = 0;
};

/// Tuple destructuring assignment: `let (a, b, c) = expr;`
/// The RHS must evaluate to a DataFrame; each name is bound to the
/// corresponding column as a Series.
struct TupleLetStmt {
    bool is_mut = false;
    std::vector<std::string> names;
    ExprPtr value;
    std::size_t start_line = 0;
    std::size_t end_line = 0;
};

struct ExprStmt {
    ExprPtr expr;
    std::size_t start_line = 0;
    std::size_t end_line = 0;
};

using FnStmt = std::variant<LetStmt, TupleLetStmt, ExprStmt>;

/// Declarations made inside `namespace a::b { ... }` carry the qualified name
/// (`a::b::f`) in `name` and the enclosing namespace (`a::b`) in `scope`; the
/// block itself does not survive parsing. `scope` is empty at global scope.
struct FunctionDecl {
    std::string name;
    std::vector<Param> params;
    Type return_type;
    std::optional<std::vector<EffectSpec>> effects;
    std::vector<FnStmt> body;
    std::size_t start_line = 0;
    std::size_t end_line = 0;
    // NOLINTNEXTLINE(readability-redundant-member-init)
    std::string scope{};
};

struct ExternDecl {
    std::string name;
    std::vector<Param> params;
    Type return_type;
    std::optional<std::vector<EffectSpec>> effects;
    std::string source_path;
    std::size_t start_line = 0;
    std::size_t end_line = 0;
    // NOLINTNEXTLINE(readability-redundant-member-init)
    std::string scope{};
};

/// `extern type Name from "plugin.hpp";` — declares an opaque resource type a
/// plugin provides, so `extern fn` signatures can name it. The name is nominal:
/// two resource types are never interchangeable.
struct ExternTypeDecl {
    std::string name;
    std::string source_path;
    std::size_t start_line = 0;
    std::size_t end_line = 0;
    // NOLINTNEXTLINE(readability-redundant-member-init)
    std::string scope{};
};

/// `using adbc::query;` (one name) or `using adbc;` (every name declared
/// directly in `adbc`). Which of the two it is depends on what is declared,
/// so it is settled when names are resolved (names.hpp), not here.
struct UsingDecl {
    std::string target;
    std::size_t start_line = 0;
    std::size_t end_line = 0;
};

/// `import "name";` — import all extern fn declarations from a library file
/// (<name>.ibex) found on the import search path.
struct ImportDecl {
    std::string name;  // e.g. "csv" or "parquet"
    std::size_t start_line = 0;
    std::size_t end_line = 0;
};

using Stmt = std::variant<ExternDecl, FunctionDecl, LetStmt, TupleLetStmt, ExprStmt, ImportDecl,
                          ExternTypeDecl, UsingDecl>;

struct Program {
    std::vector<Stmt> statements;
};

}  // namespace ibex::parser
