// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/core/asof.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_grid.hpp>

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::ir {

/// Unique identifier for IR nodes.
struct NodeId {
    std::uint64_t value;

    auto operator==(const NodeId&) const noexcept -> bool = default;
    auto operator<=>(const NodeId&) const noexcept = default;
};

/// Duration type for window specifications: nanoseconds, or calendar months
/// (`calendar_months`, core/time_grid.hpp).
using Duration = std::chrono::nanoseconds;

/// Forward declarations
class Node;
using NodePtr = std::unique_ptr<Node>;

/// Column reference in the IR.
/// Which input of a join a column reference names. Only meaningful inside a
/// join predicate, where the same column name can exist on both sides.
/// `Any` — the ordinary case everywhere else — resolves against whichever
/// input has the column, and is an error when both do.
enum class JoinSide : std::uint8_t {
    Any,
    Left,
    Right,
};

struct ColumnRef {
    std::string name;
    NodeId source = {0};
    /// Lowered from the scope-escape prefix `^name` (SPEC.md Section 6.2). A
    /// lexical reference names a scalar binding and is never resolved against
    /// the input's columns, even when a column of the same name exists.
    bool lexical = false;
    /// Lowered from `left(name)` / `right(name)` in a join predicate
    /// (SPEC.md Section 5.6). Ignored outside one.
    JoinSide side = JoinSide::Any;
    /// In a `ProjectNode`'s list only: the column of the projection's input
    /// this one was assigned from unchanged (`select { name = copy_of }`), or
    /// empty. A bare name may also be a scalar binding, which only the input's
    /// columns settle, so this claims nothing unless the input has `copy_of`.
    /// It lets a time index or an ordering follow the values to the new name.
    std::string copy_of = {};  // NOLINT(readability-redundant-member-init)
};

/// Expression node for computed fields.
struct Expr;

/// Owning pointer for recursive IR expressions.
///
/// Copies deep-copy the pointed-to expression, so copying an `Expr` preserves
/// value semantics instead of creating shared mutable subtrees.
class ExprPtr {
   public:
    ExprPtr();
    ExprPtr(std::nullptr_t) noexcept;  // NOLINT(*-explicit-constructor):
                                       // pointer-like, `return nullptr;`
    ~ExprPtr();
    explicit ExprPtr(std::unique_ptr<Expr> ptr) noexcept;
    explicit ExprPtr(Expr expr);

    ExprPtr(const ExprPtr& other);
    auto operator=(const ExprPtr& other) -> ExprPtr&;
    ExprPtr(ExprPtr&&) noexcept;
    auto operator=(ExprPtr&&) noexcept -> ExprPtr&;

    [[nodiscard]] auto get() noexcept -> Expr* { return ptr_.get(); }
    [[nodiscard]] auto get() const noexcept -> const Expr* { return ptr_.get(); }
    [[nodiscard]] explicit operator bool() const noexcept { return ptr_ != nullptr; }

    [[nodiscard]] auto operator*() noexcept -> Expr& { return *ptr_; }
    [[nodiscard]] auto operator*() const noexcept -> const Expr& { return *ptr_; }
    [[nodiscard]] auto operator->() noexcept -> Expr* { return ptr_.get(); }
    [[nodiscard]] auto operator->() const noexcept -> const Expr* { return ptr_.get(); }

    [[nodiscard]] friend auto operator==(const ExprPtr& ptr, std::nullptr_t) noexcept -> bool {
        return ptr.ptr_ == nullptr;
    }
    [[nodiscard]] friend auto operator==(std::nullptr_t, const ExprPtr& ptr) noexcept -> bool {
        return ptr.ptr_ == nullptr;
    }
    [[nodiscard]] friend auto operator!=(const ExprPtr& ptr, std::nullptr_t) noexcept -> bool {
        return ptr.ptr_ != nullptr;
    }
    [[nodiscard]] friend auto operator!=(std::nullptr_t, const ExprPtr& ptr) noexcept -> bool {
        return ptr.ptr_ != nullptr;
    }

   private:
    std::unique_ptr<Expr> ptr_;
};

/// The values of a list to match, all of one type and none of them null.
struct ValueList {
    std::variant<std::vector<std::int64_t>, std::vector<double>, std::vector<bool>,
                 std::vector<std::string>, std::vector<Date>, std::vector<Timestamp>,
                 std::vector<DecimalValue>>
        values;

    [[nodiscard]] auto size() const -> std::size_t {
        return std::visit([](const auto& held) { return held.size(); }, values);
    }
    [[nodiscard]] auto operator==(const ValueList&) const -> bool = default;
};

/// Shared by the copies of an expression, as a list may be long. Never null.
using ValueListPtr = std::shared_ptr<const ValueList>;

struct Literal {
    /// `NullScalar`: a NULL of the type written where it stands (`Int64(NULL)`).
    /// `ValueListPtr`: the right side of a `CompareOp::In`, or the list of an
    /// `index_in` or `__ibex_list_get` (`list_argument`), and only those.
    std::variant<std::int64_t, double, bool, std::string, Date, Timestamp, DecimalValue, NullScalar,
                 ValueListPtr>
        value;
    /// The Int64 nanoseconds of a duration literal (`5m`). It computes as any
    /// other Int64; the mark lets `date + 1d`, which would move the date by
    /// that many days, be rejected (SPEC 9.2).
    bool duration = false;
};

enum class ArithmeticOp : std::uint8_t {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
};

struct BinaryExpr {
    ArithmeticOp op = ArithmeticOp::Add;
    ExprPtr left;
    ExprPtr right;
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

struct OrderKey {
    std::string name;
    bool ascending = true;
    /// Nulls sort before every value (`asc_nulls_first` / `desc_nulls_first`);
    /// by default they sort after every value, under `asc` and `desc` alike.
    /// Two keys order the same rows the same way only when both fields agree.
    bool nulls_first = false;
};

enum class RankMethod : std::uint8_t {
    Average,
    Min,
    Max,
    First,
    Dense,
};

enum class RankNaOption : std::uint8_t {
    Keep,
    Top,
    Bottom,
};

struct RankExpr {
    std::vector<OrderKey> order_keys;
    RankMethod method = RankMethod::Average;
    RankNaOption na_option = RankNaOption::Keep;
    bool pct = false;
};

/// Supported comparison operators.
/// See SPEC.md Section 2.5 (Operators).
enum class CompareOp : std::uint8_t {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    /// `is_in(x, list)`: whether `x == v` for a value `v` of the list literal on
    /// the right. Null where `x` is, as `==` is, even if the list is empty.
    In,
};

/// Float ordering is selected by frontends; ordinary Ibex operators use IEEE.
/// NaNsEqualAndGreatest ignores NaN payloads and preserves ordinary signed-zero equality.
enum class FloatComparison : std::uint8_t { IEEE, NaNsEqualAndGreatest };

/// Logical connectives for boolean expressions. `Not` is unary (uses `left`).
enum class LogicalOp : std::uint8_t {
    And,
    Or,
    Not,
};

/// Comparison between two value expressions — produces a Bool.
struct CompareExpr {
    CompareOp op = CompareOp::Eq;
    ExprPtr left;
    ExprPtr right;
    FloatComparison float_comparison = FloatComparison::IEEE;
};

/// Logical combination of boolean expressions. For `Not`, `right` is null.
struct LogicalExpr {
    LogicalOp op = LogicalOp::And;
    ExprPtr left;
    ExprPtr right;
};

/// Null test — always produces a valid Bool (never null itself).
/// `negated` selects IS NOT NULL.
struct IsNullExpr {
    ExprPtr operand;
    bool negated = false;
};

struct Expr {
    std::variant<ColumnRef, Literal, BinaryExpr, CallExpr, RankExpr, CompareExpr, LogicalExpr,
                 IsNullExpr>
        node;
};

/// The column `expr` names, or nullptr when it does not name one. A scope
/// escape (`^name`, SPEC.md Section 6.2) never names a column, so it is
/// reported as "not a column reference" to every caller that needs an actual
/// input column (aggregate sources, window inputs, …).
[[nodiscard]] inline auto as_column_ref(const Expr& expr) -> const ColumnRef* {
    const auto* ref = std::get_if<ColumnRef>(&expr.node);
    return (ref != nullptr && ref->lexical) ? nullptr : ref;
}

/// A scalar `let` whose value is not a compile-time constant -- it contains a
/// `scalar(<table>)` subquery (possibly wrapped in scalar ops such as a cast).
/// The compiled path and the interpreter reference both evaluate it at run time
/// (runtime::materialize_deferred_scalar_bindings), in declaration order, after
/// the compile-time bindings and before the main pipeline.
struct DeferredScalarSource {
    std::string tmp_name;               ///< ScalarRegistry key the extracted value lands under
    NodePtr plan;                       ///< a one-column table plan
    std::optional<std::string> column;  ///< nullopt: sole column (one-arg scalar())
    /// `scalar(.., default = d)`: the value when the plan has no row (a
    /// constant, or a `panic`); nullopt keeps the form's own rule.
    std::optional<Expr> fallback;
    /// The column's null, when lowering knows its type: what types the read
    /// while it is not evaluated (a `case` arm not taken). Nullopt: the
    /// source is evaluated whether or not the binding reaches it.
    std::optional<NullScalar> null;
};

struct DeferredScalarBinding {
    std::string name;
    std::vector<DeferredScalarSource> sources;
    Expr value;  ///< residual scalar expr; each scalar(...) is a lexical ref to its source's
                 ///< tmp_name
};

// NOLINTNEXTLINE(readability-redundant-inline-specifier) -- out-of-class, not implicitly inline.
inline ExprPtr::ExprPtr() = default;

inline ExprPtr::ExprPtr(std::nullptr_t) noexcept {}

// NOLINTNEXTLINE(readability-redundant-inline-specifier) -- see ExprPtr() above
inline ExprPtr::~ExprPtr() = default;

inline ExprPtr::ExprPtr(std::unique_ptr<Expr> ptr) noexcept : ptr_(std::move(ptr)) {}

inline ExprPtr::ExprPtr(Expr expr) : ptr_(std::make_unique<Expr>(std::move(expr))) {}

inline ExprPtr::ExprPtr(const ExprPtr& other)
    : ptr_(other.ptr_ ? std::make_unique<Expr>(*other.ptr_) : nullptr) {}

// NOLINTNEXTLINE(readability-redundant-inline-specifier) -- see ExprPtr() above
inline ExprPtr::ExprPtr(ExprPtr&&) noexcept = default;

inline auto ExprPtr::operator=(const ExprPtr& other) -> ExprPtr& {
    if (this != &other) {
        ptr_ = other.ptr_ ? std::make_unique<Expr>(*other.ptr_) : nullptr;
    }
    return *this;
}

// NOLINTNEXTLINE(readability-redundant-inline-specifier) -- see ExprPtr() above
inline auto ExprPtr::operator=(ExprPtr&&) noexcept -> ExprPtr& = default;

[[nodiscard]] inline auto make_expr_ptr(Expr expr) -> ExprPtr {
    return ExprPtr{std::move(expr)};
}

/// A whole-column `Series<T>` argument of an extern call (SPEC.md Section
/// 11.2): `__series(e0, e1, ...)`, its elements literals of one kind, with the
/// named argument `__kind` holding a null of that kind so an empty list keeps
/// its element type. Lowering produces it only in an extern argument position,
/// where the runtime and the emitter pass it as one column.
inline constexpr std::string_view kSeriesArgCallee = "__series";
inline constexpr std::string_view kSeriesKindArg = "__kind";

[[nodiscard]] inline auto make_series_arg(ScalarKind kind, std::vector<Literal> elements) -> Expr {
    CallExpr call;
    call.callee = std::string(kSeriesArgCallee);
    call.args.reserve(elements.size());
    for (auto& element : elements) {
        call.args.push_back(make_expr_ptr(Expr{.node = std::move(element)}));
    }
    call.named_args.push_back(
        NamedArg{.name = std::string(kSeriesKindArg),
                 .value = make_expr_ptr(Expr{.node = Literal{.value = NullScalar{kind}}})});
    return Expr{.node = std::move(call)};
}

/// `expr` as a `Series<T>` argument, or null when it is not one.
[[nodiscard]] inline auto as_series_arg(const Expr& expr) -> const CallExpr* {
    const auto* call = std::get_if<CallExpr>(&expr.node);
    return call != nullptr && call->callee == kSeriesArgCallee ? call : nullptr;
}

/// A `Series<T>` argument of a column function (an extern returning
/// `Series<T>`, SPEC.md Section 11.3): `__column(expr, <null of T>)`, where
/// `expr` is a row expression evaluated over the rows the call covers and the
/// typed null names the declared element type. Lowering wraps every such
/// argument, so the runtime tells column arguments from scalar ones without the
/// declaration, and can convert a column to the declared element type.
inline constexpr std::string_view kColumnArgCallee = "__column";

[[nodiscard]] inline auto make_column_arg(Expr expr, ScalarKind kind) -> Expr {
    CallExpr call;
    call.callee = std::string(kColumnArgCallee);
    call.args.push_back(make_expr_ptr(std::move(expr)));
    call.args.push_back(make_expr_ptr(Expr{.node = Literal{.value = NullScalar{kind}}}));
    return Expr{.node = std::move(call)};
}

/// `expr` as a column function's `Series<T>` argument, or null when it is not one.
[[nodiscard]] inline auto as_column_arg(const Expr& expr) -> const CallExpr* {
    const auto* call = std::get_if<CallExpr>(&expr.node);
    return call != nullptr && call->callee == kColumnArgCallee && call->args.size() == 2 &&
                   call->args[0] != nullptr && call->args[1] != nullptr
               ? call
               : nullptr;
}

/// The declared element kind of a column argument (`as_column_arg`).
[[nodiscard]] inline auto column_arg_kind(const CallExpr& call) -> std::optional<ScalarKind> {
    if (const auto* literal = std::get_if<Literal>(&call.args[1]->node)) {
        if (const auto* null = std::get_if<NullScalar>(&literal->value)) {
            return null->kind;
        }
    }
    return std::nullopt;
}

/// The element kind of a `Series<T>` argument (`as_series_arg`).
[[nodiscard]] inline auto series_arg_kind(const CallExpr& call) -> std::optional<ScalarKind> {
    for (const auto& named : call.named_args) {
        if (named.name != kSeriesKindArg || named.value == nullptr) {
            continue;
        }
        if (const auto* literal = std::get_if<Literal>(&named.value->node)) {
            if (const auto* null = std::get_if<NullScalar>(&literal->value)) {
                return null->kind;
            }
        }
    }
    return std::nullopt;
}

/// A computed field: an alias mapped to an expression (represented as
/// a small expression tree).
/// See SPEC.md Section 5.3 (select/update field semantics).
struct FieldSpec {
    std::string alias;
    Expr expr;
    /// Set by `mark_poison_carrying` (poison_carrying.hpp) when every consumer
    /// of this field's column carries poison: a `panic` it reaches then stays
    /// a poisoned value in the table instead of failing the field.
    bool carry_poison = false;
    /// Set by `mark_poison_carrying`: columns earlier fields of the same
    /// update wrote, which this field reads without carrying their poison
    /// on. Their poison is collected, as a collector does (SPEC.md 2.7),
    /// right before this field runs; the fields that wrote them carry it
    /// until then.
    std::vector<std::string> collect_first = {};  // NOLINT(readability-redundant-member-init)
};

/// A tuple-assignment field: multiple aliases bound to columns of a
/// table-producing sub-plan.  `(colA, colB) = create_x_y()` in an
/// update/select clause lowers to one TupleFieldSpec whose `source`
/// is the IR sub-tree for `create_x_y()`.
struct TupleFieldSpec {
    std::vector<std::string> aliases;
    NodePtr source;
    /// Set by `mark_poison_carrying` on a guarded update's tuple field: each
    /// column it assigns is a guarded field reading the source's column, and
    /// carries poison, as such a field would, when the guard may be
    /// undecided on a row or the source's columns may hold poison.
    bool carry_poison = false;
};

/// Supported aggregation functions.
/// See SPEC.md Section 7.1 (Aggregate Functions).
enum class AggFunc : std::uint8_t {
    Sum,
    SumOrNull,
    Mean,
    Min,
    Max,
    Count,
    CountDistinct,  ///< Number of distinct non-null values in the group (`count_distinct(col)`);
                    ///< always returns Int64.
    First,
    Last,
    Median,  ///< Middle value (ignores nulls; always returns double).
    Stddev,  ///< Sample standard deviation, n-1 denominator (ignores nulls; always returns double).
    Ewma,    ///< Exponentially weighted moving average: ewma(col, alpha) (always returns double).
    Quantile,   ///< quantile(col, p): p-th quantile via linear interpolation (always returns
                ///< double).
    Skew,       ///< Sample skewness (Fisher–Pearson, n≥3; ignores nulls; always returns double).
    Kurtosis,   ///< Sample excess kurtosis (n≥4; ignores nulls; always returns double).
    Cov,        ///< cov(x, y): sample covariance, n-1 denominator, over the rows where both are
                ///< non-null (n≥2; always returns double).
    Corr,       ///< corr(x, y): Pearson correlation over the rows where both are non-null (n≥2,
                ///< neither constant; always returns double).
    FirstNull,  ///< First row value, including null; null for empty input.
    LastNull,   ///< Last row value, including null; null for empty input.
    SqlMax,     ///< sql_max(col): as Max, but NaN ranks above every number, so any NaN wins.
    CorrOrNan,  ///< corr_or_nan(x, y): as Corr, but NaN where Corr is undefined over at least
                ///< one complete pair; null only without any (Polars, NumPy).
    JoinText,   ///< join_text(col, separator): the non-null texts in row order, with the
                ///< separator between them; null without any (always returns String).
};

/// The DSL name of each aggregate function. `sql_min` follows `min`, which
/// it is (NaN already ranks highest), so `aggregate_name(Min)` gives "min".
inline constexpr std::array<std::pair<std::string_view, AggFunc>, 23> kAggregateNames{{
    {"sum", AggFunc::Sum},
    {"sum_or_null", AggFunc::SumOrNull},
    {"mean", AggFunc::Mean},
    {"min", AggFunc::Min},
    {"max", AggFunc::Max},
    {"sql_min", AggFunc::Min},
    {"sql_max", AggFunc::SqlMax},
    {"count", AggFunc::Count},
    {"count_distinct", AggFunc::CountDistinct},
    {"first", AggFunc::First},
    {"last", AggFunc::Last},
    {"first_null", AggFunc::FirstNull},
    {"last_null", AggFunc::LastNull},
    {"median", AggFunc::Median},
    {"std", AggFunc::Stddev},
    {"ewma", AggFunc::Ewma},
    {"quantile", AggFunc::Quantile},
    {"skew", AggFunc::Skew},
    {"kurtosis", AggFunc::Kurtosis},
    {"cov", AggFunc::Cov},
    {"corr", AggFunc::Corr},
    {"corr_or_nan", AggFunc::CorrOrNan},
    {"join_text", AggFunc::JoinText},
}};

/// The aggregate function a DSL name calls, if it names one.
[[nodiscard]] constexpr auto aggregate_func(std::string_view name) noexcept
    -> std::optional<AggFunc> {
    for (const auto& [n, func] : kAggregateNames) {
        if (n == name) {
            return func;
        }
    }
    return std::nullopt;
}

/// The DSL name of `func`.
[[nodiscard]] constexpr auto aggregate_name(AggFunc func) noexcept -> std::string_view {
    for (const auto& [name, f] : kAggregateNames) {
        if (f == func) {
            return name;
        }
    }
    return "aggregate";
}

/// Whether `func` reads two columns (`AggSpec::column` and `AggSpec::paired`).
[[nodiscard]] constexpr auto agg_is_paired(AggFunc func) noexcept -> bool {
    return func == AggFunc::Cov || func == AggFunc::Corr || func == AggFunc::CorrOrNan;
}

/// Join type.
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

/// Whether a null equijoin key can match another null (`nulls equal`).
///
/// `Never` is the default because it is what the rest of the language does:
/// `filter x == y` does not match a null to a null, and a join that quietly
/// did would be inconsistent in a way nothing in the query says out loud.
///
/// The policy governs equijoin keys only. A theta comparison in a join
/// predicate keeps ordinary three-valued semantics under either setting --
/// `nulls equal` is a statement about key identity, not a redefinition of
/// `==`.
enum class NullMatch : std::uint8_t {
    /// A null key matches nothing, not even another null.
    Never,
    /// A null key matches exactly the nulls on the other side. For a composite
    /// key every component must match under this same rule, so one null
    /// component pairs only with a null in that component.
    Equal,
};

/// How many rows of one side may match a single row of the other, as written
/// in `expect n:1`. `One` is an assertion the executor checks against the rows
/// it actually emits; `Many` states nothing.
enum class JoinMultiplicity : std::uint8_t {
    Many,
    One,
};

/// `expect L:R` — L is how many LEFT rows may match one right row, R how many
/// RIGHT rows may match one left row. So `orders join customers expect n:1`
/// says each order matches at most one customer, and any number of orders may
/// share a customer.
///
/// It is checked, not assumed, so the optimizer may rely on it: a run whose
/// data disagrees fails rather than producing a result the proof describes
/// wrongly. `n:n` asserts nothing and is the default.
/// No member has a default. A default member initializer silences
/// `-Wmissing-designated-field-initializers`, so a field that has one can be
/// left out of an aggregate initializer in complete silence — which is how a
/// clone of a join came to drop its null-match policy. Without defaults the
/// compiler names every site that forgets a field, which is the only reason
/// the next field added will not repeat it. Value-initialize (`JoinExpect{}`)
/// for the neutral `n:n`; never default-initialize.
///
/// There is deliberately no `present` flag: `n:n` asserts nothing, so writing
/// it and omitting the clause are the same thing, and a separate flag would be
/// a second way to say so that could disagree with the first.
struct JoinExpect {
    JoinMultiplicity left;
    JoinMultiplicity right;

    /// Each right row matches at most one left row.
    [[nodiscard]] auto left_at_most_one() const noexcept -> bool {
        return left == JoinMultiplicity::One;
    }
    /// Each left row matches at most one right row.
    [[nodiscard]] auto right_at_most_one() const noexcept -> bool {
        return right == JoinMultiplicity::One;
    }
    /// Whether anything is claimed at all.
    [[nodiscard]] auto asserts_anything() const noexcept -> bool {
        return left_at_most_one() || right_at_most_one();
    }

    auto operator==(const JoinExpect&) const -> bool = default;
};

/// Which of a left row's matches to keep, from `take first` / `last` / `any`.
///
/// `First` and `Last` are meaningful only against a stated order, so they read
/// the right value's own ordering claim and are an error when it carries none.
/// The claim travels with the value, so ordering a binding once is enough.
///
/// `Any` states that the caller does not care which match survives, only that
/// one does. Which one is **unspecified** and must not be relied on. The
/// implementation picks the lowest-indexed match, so the same input rows give
/// the same output row and a golden test or parity case still works -- that is
/// a property of this implementation, not a promise of the language.
enum class MatchSelection : std::uint8_t {
    All,
    First,
    Last,
    Any,
};

/// A pair of input column names used by an equijoin. A single-name surface key
/// is represented by equal `left` and `right` names.
struct JoinKey {
    std::string left;
    std::string right;
    /// Fold the right input key into the left key's output column even when
    /// the two inputs spell it differently. Matching still reads `left` and
    /// `right` natively; this flag changes output metadata only.
    bool fold_output = false;
    /// Optional logical label for the folded output. Empty means `left`.
    /// This lets join reordering keep both inputs native while preserving the
    /// label of the original left-deep plan.
    std::string output_name_override;

    JoinKey() = default;
    // A key list is written as names (`{"id", "date"}`), so a name converts
    // to a same-named key implicitly.
    JoinKey(const char* name)  // NOLINT(*-explicit-constructor)
        : left(name), right(name) {}
    JoinKey(std::string name)  // NOLINT(*-explicit-constructor)
        : left(name), right(std::move(name)) {}
    JoinKey(std::string left_name, std::string right_name)
        : left(std::move(left_name)), right(std::move(right_name)) {}
    JoinKey(std::string left_name, std::string right_name, bool fold)
        : left(std::move(left_name)), right(std::move(right_name)), fold_output(fold) {}
    JoinKey(std::string left_name, std::string right_name, bool fold, std::string output_name)
        : left(std::move(left_name)),
          right(std::move(right_name)),
          fold_output(fold),
          output_name_override(std::move(output_name)) {}

    [[nodiscard]] auto folds_output() const noexcept -> bool {
        return fold_output || left == right;
    }

    [[nodiscard]] auto output_name() const noexcept -> std::string_view {
        return output_name_override.empty() ? std::string_view(left)
                                            : std::string_view(output_name_override);
    }

    auto operator==(const JoinKey&) const -> bool = default;
};

/// A join's `suffix { "_left", "_right" }` clause (SPEC.md Section 5.6).
///
/// Absent, a non-key collision between the two inputs is an error. Present, it
/// renames both sides of each collision; an empty string on a side leaves that
/// side's name alone. Suffixes apply to collisions only, never to every
/// column.
/// No member has a default, for the reason given on `JoinExpect`.
// NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
struct JoinSuffixPolicy {
    bool present;
    std::string left;
    std::string right;

    auto operator==(const JoinSuffixPolicy&) const -> bool = default;
};

[[nodiscard]] inline auto left_join_key_names(const std::vector<JoinKey>& keys)
    -> std::vector<std::string> {
    std::vector<std::string> names;
    names.reserve(keys.size());
    for (const auto& key : keys) {
        names.push_back(key.left);
    }
    return names;
}

[[nodiscard]] inline auto right_join_key_names(const std::vector<JoinKey>& keys)
    -> std::vector<std::string> {
    std::vector<std::string> names;
    names.reserve(keys.size());
    for (const auto& key : keys) {
        names.push_back(key.right);
    }
    return names;
}

[[nodiscard]] inline auto join_key_output_names(const std::vector<JoinKey>& keys)
    -> std::vector<std::string> {
    std::vector<std::string> names;
    names.reserve(keys.size());
    for (const auto& key : keys) {
        names.emplace_back(key.output_name());
    }
    return names;
}

[[nodiscard]] inline auto join_keys_are_same_named(const std::vector<JoinKey>& keys) -> bool {
    return std::ranges::all_of(keys, [](const JoinKey& key) { return key.left == key.right; });
}

/// True when every key has one logical output column, whether its two inputs
/// use the same spelling or the join planner explicitly folded a mapped pair.
[[nodiscard]] inline auto join_keys_are_folded(const std::vector<JoinKey>& keys) -> bool {
    return std::ranges::all_of(keys, &JoinKey::folds_output);
}

/// Aggregation specification: apply function to column, store as alias.
struct AggSpec {
    AggFunc func = AggFunc::Sum;
    ColumnRef column;
    std::string alias;
    double param = 0.0;  ///< Function-specific parameter (e.g. alpha for Ewma).
    /// The second column of a two-column aggregate (`cov`, `corr`: the `y` of
    /// `f(x, y)`, with `column` the `x`); empty for every other function. A
    /// pass that reads, renames or demands an aggregate's input column must
    /// treat this one the same way.
    ColumnRef paired{};
    /// What `join_text` puts between two texts; empty for every other function.
    // NOLINTNEXTLINE(readability-redundant-member-init): lets an initializer leave it out.
    std::string separator{};
    /// Set by lowering when `alias` is its own temporary (`f(..,
    /// default = d)` reads one inside a `coalesce`, and a projection drops
    /// it): the user never sees it. A column the user named so is not one.
    bool temporary = false;
};

/// Rename specification: maps an old column name to a new column name.
struct RenameSpec {
    std::string new_name;
    std::string old_name;
};

/// Column scalar type used by schema propagation and schema ascription.
/// Mirrors `parser::ScalarType`; kept here so the `ir` layer is self-contained.
enum class ColumnType : std::uint8_t {
    Int32,
    Int64,
    Float32,
    Float64,
    Bool,
    String,
    Date,
    Timestamp,
    /// A dictionary-encoded string column (`Column<Categorical>` at runtime).
    /// Distinct from `String` because its cost shape is an integer's, not a
    /// variable-width string's: fixed-width dictionary codes plus a small,
    /// shared dictionary, not one allocation per row. No `parser::ScalarType`
    /// spells this -- a user always ascribes such a column as `String`, so
    /// every comparison against a user-written type must treat `String` and
    /// `Categorical` as compatible, never merely equal.
    Categorical,
    /// `Decimal(p, s)`; the precision and scale ride on `SchemaField::decimal`
    /// so this enum stays one byte.
    Decimal,
};

/// Whether a column may hold nulls.
///
/// A *proof*, like `SchemaInfo::unique_keys`: `Never` means an operator's
/// definition rules nulls out, never that a source promised it. `Maybe` is the
/// ⊥ every rule falls back to, so no rule may reach `Never` without an argument
/// for it. The rules, each with the argument for it, live in
/// `ir/nullability.hpp` / `src/ir/nullability.cpp`.
enum class Nullability : std::uint8_t {
    /// No proof; the column may hold nulls. Sound for any column whatever.
    Maybe,
    /// Proved null-free by construction.
    Never,
};

/// One column in a schema. `type` is `nullopt` when the column is known to
/// exist but its scalar type has not been inferred.
///
/// `nulls` defaults, unlike `JoinExpect`'s fields: its default is ⊥, so a
/// construction site that omits it under-claims rather than dropping something
/// a caller asked for.
struct SchemaField {
    std::string name;
    std::optional<ColumnType> type;
    Nullability nulls = Nullability::Maybe;
    /// Precision and scale when `type` is `Decimal` and they are known.
    std::optional<DecimalType> decimal = std::nullopt;

    /// True when this column is proved null-free.
    [[nodiscard]] auto non_null() const noexcept -> bool { return nulls == Nullability::Never; }
    /// True when nothing rules a null out — the conservative reading, spelled
    /// positively so a caller that wants it need not negate `non_null()`.
    [[nodiscard]] auto may_be_null() const noexcept -> bool { return !non_null(); }
};

/// The weaker of two proofs: `Never` only when both sides are `Never`. Used
/// wherever a column's values can come from either of two places (a folded join
/// key, a melted value column, an `rbind` operand).
[[nodiscard]] constexpr auto weaker(Nullability a, Nullability b) noexcept -> Nullability {
    return a == Nullability::Never && b == Nullability::Never ? Nullability::Never
                                                              : Nullability::Maybe;
}

/// IR node types.
/// See SPEC.md Section 1.3 (Mapping to Relational Algebra).
enum class NodeKind : std::uint8_t {
    Scan,
    Filter,
    Project,
    Distinct,
    Order,
    Head,
    Tail,
    Aggregate,
    Update,
    Rename,
    Window,
    Resample,
    AsTimeframe,
    Index,    ///< `index { keys }`: sort, and designate the time key.
    Ascribe,  ///< Runtime-checked schema ascription (`expr as DataFrame<{...}>`).
    Columns,
    ExternCall,
    Join,
    Melt,
    Dcast,
    Stream,
    Construct,      ///< Build a Table from inline literal column vectors.
    Program,        ///< Top-level program: zero or more preamble side-effect calls + one main node.
    Cov,            ///< Covariance matrix of all numeric columns.
    Corr,           ///< Pearson correlation matrix of all numeric columns.
    Transpose,      ///< Transpose: swap rows and columns (homogeneous-type DataFrames).
    Matmul,         ///< Matrix multiply: (m×k) × (k×n) → (m×n).
    Rbind,          ///< Row-bind: vertically concatenate operands with matching schemas.
    Model,          ///< Model fitting: formula → ModelResult.
    FilterHead,     ///< Fused Head(Filter(x)) — produced by canonicalize R7.
    FilterTail,     ///< Fused Tail(Filter(x)) — produced by canonicalize R8.
    TopK,           ///< Fused Head(Order(x)) / Tail(Order(x)) — produced by canonicalize R16.
    CollectPoison,  ///< Collects its input's poison in named columns (`mark_poison_carrying`).
    Map,            ///< Row-wise `map { name = expr, ... }`: one row per input row, only the
                    ///< named columns. All surfaces produce it; the optimizer treats it as an
                    ///< ordered, effectful barrier.
};

/// How a StreamNode triggers output emission.
/// Inferred from the transform IR — never specified by the user.
enum class StreamKind : std::uint8_t {
    /// Emit one output row for every incoming row (rolling window or plain transforms).
    PerRow,
    /// Buffer rows and emit when a time-bucket boundary is crossed (resample).
    TimeBucket,
};

/// Base IR node for the query plan.
///
/// Represents a single relational operation in the query DAG.
/// Children are owned via unique_ptr for clear ownership semantics.
class Node {
   public:
    explicit Node(NodeKind kind, NodeId id) : kind_(kind), id_(id) {}
    virtual ~Node() = default;

    Node(const Node&) = delete;
    auto operator=(const Node&) -> Node& = delete;
    Node(Node&&) = default;
    auto operator=(Node&&) -> Node& = default;

    [[nodiscard]] auto kind() const noexcept -> NodeKind { return kind_; }
    [[nodiscard]] auto id() const noexcept -> NodeId { return id_; }
    [[nodiscard]] auto children() const noexcept -> const std::vector<NodePtr>& {
        return children_;
    }
    [[nodiscard]] auto mutable_children() noexcept -> std::vector<NodePtr>& { return children_; }

    void add_child(NodePtr child) { children_.push_back(std::move(child)); }

   private:
    NodeKind kind_;
    NodeId id_;
    std::vector<NodePtr> children_;
};

/// A proven ascription fused onto its `Scan`, in place of a standalone
/// `AscribeNode` above it. Same shape `AscribeNode` carries (`schema()`/
/// `open()`) -- see `fuse_checked_ascriptions` in schema.hpp for how a bare
/// `Scan` comes to carry one.
struct AscribedSchema {
    std::vector<SchemaField> fields;
    bool open = false;
};

/// Scan node: reads from a named source.
class ScanNode final : public Node {
   public:
    ScanNode(NodeId id, std::string source_name)
        : Node(NodeKind::Scan, id), source_name_(std::move(source_name)) {}

    [[nodiscard]] auto source_name() const noexcept -> const std::string& { return source_name_; }

    /// The ascribed schema fused onto this scan by `fuse_checked_ascriptions`,
    /// if any. `std::nullopt` for every ordinary (unascribed) scan -- which is
    /// every scan constructed before fusion runs, since fusion is the only
    /// thing that ever sets this.
    [[nodiscard]] auto ascribed_schema() const noexcept -> const std::optional<AscribedSchema>& {
        return ascribed_schema_;
    }
    void set_ascribed_schema(std::vector<SchemaField> fields, bool open) {
        ascribed_schema_ = AscribedSchema{.fields = std::move(fields), .open = open};
    }

   private:
    std::string source_name_;
    std::optional<AscribedSchema> ascribed_schema_;
};

/// Filter node: applies a predicate to its child.
/// See SPEC.md Section 5.3 (filter clause).
class FilterNode final : public Node {
   public:
    FilterNode(NodeId id, Expr predicate)
        : Node(NodeKind::Filter, id), predicate_(std::move(predicate)) {}

    [[nodiscard]] auto predicate() const noexcept -> const Expr& { return predicate_; }
    /// Move the predicate out of this node. Only call when you are about to
    /// discard the FilterNode (e.g. during an IR rewrite into a fused node).
    [[nodiscard]] auto take_predicate() noexcept -> Expr { return std::move(predicate_); }

    /// Set by `mark_poison_carrying` when the predicate may be poisoned and
    /// the consumers carry row poison: a row whose predicate is poisoned is
    /// then kept as a row that may not exist (`ir::kRowPoisonColumn`) instead of
    /// failing the query. The runtime runs such a filter whole-table.
    [[nodiscard]] auto carry_row_poison() const noexcept -> bool { return carry_row_poison_; }
    void set_carry_row_poison(bool carry) noexcept { carry_row_poison_ = carry; }

   private:
    Expr predicate_;
    bool carry_row_poison_ = false;
};

/// Project node: selects and computes a subset of columns.
/// See SPEC.md Section 5.3 (select clause).
class ProjectNode final : public Node {
   public:
    ProjectNode(NodeId id, std::vector<ColumnRef> columns)
        : Node(NodeKind::Project, id), columns_(std::move(columns)) {}

    [[nodiscard]] auto columns() const noexcept -> const std::vector<ColumnRef>& {
        return columns_;
    }
    /// For `mark_poison_carrying`, which keeps the row-poison column.
    [[nodiscard]] auto mutable_columns() noexcept -> std::vector<ColumnRef>& { return columns_; }

   private:
    std::vector<ColumnRef> columns_;
};

/// Distinct node: drops duplicate rows.
class DistinctNode final : public Node {
   public:
    explicit DistinctNode(NodeId id) : Node(NodeKind::Distinct, id) {}
};

/// Collects the poison of `columns()` of its input, or of every column and the
/// row state when `all()`, or of every column but not the row state when
/// `every_column()` (the forward pass could not name them all,
/// `PoisonState::any_column`): a poisoned cell fails the query with its panic; otherwise the
/// input passes through unchanged. `mark_poison_carrying` puts one under an
/// operator whose keys decide its result (group, order, join and distinct
/// keys) when a key may be poisoned, so the key's poison is collected where
/// the operator reads it, for the rows that reach it, rather than where the
/// key is computed. Lowering never writes one.
class CollectPoisonNode final : public Node {
   public:
    CollectPoisonNode(NodeId id, std::vector<std::string> columns, bool all,
                      bool every_column = false)
        : Node(NodeKind::CollectPoison, id),
          columns_(std::move(columns)),
          all_(all),
          every_column_(every_column) {}

    [[nodiscard]] auto columns() const noexcept -> const std::vector<std::string>& {
        return columns_;
    }
    [[nodiscard]] auto all() const noexcept -> bool { return all_; }
    [[nodiscard]] auto every_column() const noexcept -> bool { return every_column_; }

   private:
    std::vector<std::string> columns_;
    bool all_ = false;
    bool every_column_ = false;
};

/// Order node: sorts rows by one or more keys.
class OrderNode final : public Node {
   public:
    OrderNode(NodeId id, std::vector<OrderKey> keys)
        : Node(NodeKind::Order, id), keys_(std::move(keys)) {}

    [[nodiscard]] auto keys() const noexcept -> const std::vector<OrderKey>& { return keys_; }

    /// Set by `mark_poison_carrying` when a key may be poisoned: the rows
    /// whose key is poisoned are put first, as unplaced rows
    /// (`kUnplacedColumn`).
    [[nodiscard]] auto unplaces_poisoned_keys() const noexcept -> bool { return unplaces_; }
    void set_unplaces_poisoned_keys(bool unplaces) noexcept { unplaces_ = unplaces; }

   private:
    std::vector<OrderKey> keys_;
    bool unplaces_ = false;
};

/// Head node: keep the first N rows, optionally per group.
class HeadNode final : public Node {
   public:
    HeadNode(NodeId id, Expr count, std::vector<ColumnRef> group_by = {})
        : Node(NodeKind::Head, id), count_(std::move(count)), group_by_(std::move(group_by)) {}

    HeadNode(NodeId id, std::size_t count, std::vector<ColumnRef> group_by = {})
        : Node(NodeKind::Head, id),
          count_(Expr{.node = Literal{.value = static_cast<std::int64_t>(count)}}),
          group_by_(std::move(group_by)) {}

    [[nodiscard]] auto count_expr() const noexcept -> const Expr& { return count_; }
    [[nodiscard]] auto count_literal() const noexcept -> std::optional<std::size_t> {
        if (const auto* lit = std::get_if<Literal>(&count_.node)) {
            if (const auto* i = std::get_if<std::int64_t>(&lit->value); i != nullptr && *i >= 0) {
                return static_cast<std::size_t>(*i);
            }
        }
        return std::nullopt;
    }
    [[nodiscard]] auto group_by() const noexcept -> const std::vector<ColumnRef>& {
        return group_by_;
    }

   private:
    Expr count_;
    std::vector<ColumnRef> group_by_;
};

/// Tail node: keep the last N rows, optionally per group.
class TailNode final : public Node {
   public:
    TailNode(NodeId id, Expr count, std::vector<ColumnRef> group_by = {})
        : Node(NodeKind::Tail, id), count_(std::move(count)), group_by_(std::move(group_by)) {}

    TailNode(NodeId id, std::size_t count, std::vector<ColumnRef> group_by = {})
        : Node(NodeKind::Tail, id),
          count_(Expr{.node = Literal{.value = static_cast<std::int64_t>(count)}}),
          group_by_(std::move(group_by)) {}

    [[nodiscard]] auto count_expr() const noexcept -> const Expr& { return count_; }
    [[nodiscard]] auto count_literal() const noexcept -> std::optional<std::size_t> {
        if (const auto* lit = std::get_if<Literal>(&count_.node)) {
            if (const auto* i = std::get_if<std::int64_t>(&lit->value); i != nullptr && *i >= 0) {
                return static_cast<std::size_t>(*i);
            }
        }
        return std::nullopt;
    }
    [[nodiscard]] auto group_by() const noexcept -> const std::vector<ColumnRef>& {
        return group_by_;
    }

   private:
    Expr count_;
    std::vector<ColumnRef> group_by_;
};

/// Aggregate node: groups and aggregates.
/// See SPEC.md Section 7 (Aggregation Rules).
class AggregateNode final : public Node {
   public:
    AggregateNode(NodeId id, std::vector<ColumnRef> group_by, std::vector<AggSpec> aggregations)
        : Node(NodeKind::Aggregate, id),
          group_by_(std::move(group_by)),
          aggregations_(std::move(aggregations)) {}

    [[nodiscard]] auto group_by() const noexcept -> const std::vector<ColumnRef>& {
        return group_by_;
    }
    [[nodiscard]] auto aggregations() const noexcept -> const std::vector<AggSpec>& {
        return aggregations_;
    }

    /// Set by `mark_poison_carrying` (poison_carrying.hpp) when an input column
    /// of an aggregation may be poisoned and every consumer of its result
    /// carries poison: the runtime then poisons the groups a poisoned row
    /// belongs to (rule P5) instead of reading the row as a null.
    [[nodiscard]] auto carry_poison() const noexcept -> bool { return carry_poison_; }
    void set_carry_poison(bool carry) noexcept { carry_poison_ = carry; }
    /// Set by `mark_poison_carrying` when a key column may be poisoned: the
    /// runtime then needs the whole input to place a row whose key is
    /// unknown (`aggregate_with_poisoned_keys`). Otherwise a carrying
    /// aggregate streams, deciding per chunk which groups a poisoned row
    /// poisons.
    [[nodiscard]] auto keys_may_hold_poison() const noexcept -> bool {
        return keys_may_hold_poison_;
    }
    void set_keys_may_hold_poison(bool may) noexcept { keys_may_hold_poison_ = may; }

   private:
    std::vector<ColumnRef> group_by_;
    std::vector<AggSpec> aggregations_;
    bool carry_poison_ = false;
    bool keys_may_hold_poison_ = false;
};

/// Update node: adds or replaces columns while retaining all existing ones.
/// See SPEC.md Section 5.3 (update clause).
///
/// When group_by is non-empty, expressions are evaluated per group and
/// broadcast back (SPEC.md Section 7.4).
class UpdateNode final : public Node {
   public:
    UpdateNode(NodeId id, std::vector<FieldSpec> fields,
               std::vector<TupleFieldSpec> tuple_fields = {}, std::vector<ColumnRef> group_by = {})
        : Node(NodeKind::Update, id),
          fields_(std::move(fields)),
          tuple_fields_(std::move(tuple_fields)),
          group_by_(std::move(group_by)) {}

    [[nodiscard]] auto fields() const noexcept -> const std::vector<FieldSpec>& { return fields_; }
    [[nodiscard]] auto mutable_fields() noexcept -> std::vector<FieldSpec>& { return fields_; }
    [[nodiscard]] auto tuple_fields() const noexcept -> const std::vector<TupleFieldSpec>& {
        return tuple_fields_;
    }
    /// A tuple field's `source` is a nested plan that hangs off the field
    /// rather than off `children()`, so a pass that rewrites subplans needs to
    /// reach it here.
    [[nodiscard]] auto mutable_tuple_fields() noexcept -> std::vector<TupleFieldSpec>& {
        return tuple_fields_;
    }
    [[nodiscard]] auto group_by() const noexcept -> const std::vector<ColumnRef>& {
        return group_by_;
    }

    /// Optional row guard from `where <predicate> update { ... }`: the update
    /// applies only to rows where the predicate is true; other rows keep their
    /// existing values. Null for an unguarded update.
    void set_guard(Expr guard) { guard_ = std::move(guard); }
    [[nodiscard]] auto guard() const noexcept -> const Expr* {
        return guard_.has_value() ? &*guard_ : nullptr;
    }

    /// Set by `mark_poison_carrying` (poison_carrying.hpp) on a grouped
    /// update whose input or fields may hold poison: the runtime then runs it
    /// field by field with rule P5 per group (`grouped_update_carrying_poison`).
    [[nodiscard]] auto carry_poison() const noexcept -> bool { return carry_poison_; }
    void set_carry_poison(bool carry) noexcept { carry_poison_ = carry; }

   private:
    std::vector<FieldSpec> fields_;
    std::vector<TupleFieldSpec> tuple_fields_;
    std::vector<ColumnRef> group_by_;
    std::optional<Expr> guard_;
    bool carry_poison_ = false;
};

/// Rename node: renames specified columns while keeping all others intact.
class RenameNode final : public Node {
   public:
    RenameNode(NodeId id, std::vector<RenameSpec> renames)
        : Node(NodeKind::Rename, id), renames_(std::move(renames)) {}

    [[nodiscard]] auto renames() const noexcept -> const std::vector<RenameSpec>& {
        return renames_;
    }

   private:
    std::vector<RenameSpec> renames_;
};

/// AsTimeframe node: promotes a DataFrame to a TimeFrame by designating a timestamp column.
/// See SPEC.md Section 8 (TimeFrame Extensions).
class AsTimeframeNode final : public Node {
   public:
    AsTimeframeNode(NodeId id, std::string column)
        : Node(NodeKind::AsTimeframe, id), column_(std::move(column)) {}

    [[nodiscard]] auto column() const noexcept -> const std::string& { return column_; }

   private:
    std::string column_;
};

/// Index node: `index { keys }`. Sorts by `keys` as an Order does, and makes the
/// result a TimeFrame on its time key (`index_time_key`) or, without one, a
/// DataFrame. `time_key` is the key a `time` after the keys names. A node of its own, not a flag on
/// OrderNode: many passes drop, move or shorten an Order, which here would change the type of the
/// result.
class IndexNode final : public Node {
   public:
    IndexNode(NodeId id, std::vector<OrderKey> keys, std::optional<std::string> time_key)
        : Node(NodeKind::Index, id), keys_(std::move(keys)), time_key_(std::move(time_key)) {}

    [[nodiscard]] auto keys() const noexcept -> const std::vector<OrderKey>& { return keys_; }
    [[nodiscard]] auto time_key() const noexcept -> const std::optional<std::string>& {
        return time_key_;
    }

   private:
    std::vector<OrderKey> keys_;
    std::optional<std::string> time_key_;
};

/// Ascribe node: a runtime-checked schema ascription (`expr as DataFrame<{...}>`).
/// At interpret time the child table is validated against `schema` (each listed
/// column must exist with a matching type); the table is then passed through
/// unchanged, including any extra columns. Statically, the result schema exposes
/// exactly `schema`; extra physical columns cannot be used until named by a later
/// ascription. This lets schema propagation recover a Known schema past an
/// Unknown source.
class AscribeNode final : public Node {
   public:
    AscribeNode(NodeId id, std::vector<SchemaField> schema, bool open, bool narrows)
        : Node(NodeKind::Ascribe, id), schema_(std::move(schema)), open_(open), narrows_(narrows) {}

    [[nodiscard]] auto schema() const noexcept -> const std::vector<SchemaField>& {
        return schema_;
    }
    /// True if the ascription was written with a trailing `*` wildcard.
    /// Retained for source/IR fidelity; ascriptions always permit extras.
    [[nodiscard]] auto open() const noexcept -> bool { return open_; }

    /// True for an ascription, typed `let` or declared return type: the result
    /// keeps only the listed columns (SPEC.md 3.6). False for a function
    /// parameter's schema, which checks the same contract but keeps the
    /// caller's extra columns (SPEC.md 10.3) -- a pure check, an identity on
    /// the data.
    [[nodiscard]] auto narrows() const noexcept -> bool { return narrows_; }

    /// True once `check_ascriptions` has proven this ascription holds against a
    /// statically known input schema. The assertion is about *shape*, so proving
    /// it needs names and types only — a Parquet footer, never a decoded value.
    /// Once proven the node is a pure identity: the interpreter skips its check
    /// and `required_columns` stops demanding the columns the check would have
    /// read, which is what keeps an ascription from disabling projection
    /// pushdown.
    [[nodiscard]] auto checked() const noexcept -> bool { return checked_; }
    void set_checked() noexcept { checked_ = true; }

   private:
    std::vector<SchemaField> schema_;
    bool open_;
    bool narrows_;
    bool checked_ = false;
};

/// Columns node: exposes the child table's column names as a one-column table.
class ColumnsNode final : public Node {
   public:
    explicit ColumnsNode(NodeId id) : Node(NodeKind::Columns, id) {}
};

/// ExternCall node: calls a table-returning extern C++ function.
///
/// This is produced by the lowerer when it sees a call to a declared extern fn
/// whose return type is DataFrame or TimeFrame.  At interpret time the call is
/// dispatched through the ExternRegistry; at compile time the emitter emits a
/// direct C++ function call.
class ExternCallNode final : public Node {
   public:
    ExternCallNode(NodeId id, std::string callee, std::vector<Expr> args)
        : Node(NodeKind::ExternCall, id), callee_(std::move(callee)), args_(std::move(args)) {}

    [[nodiscard]] auto callee() const noexcept -> const std::string& { return callee_; }
    [[nodiscard]] auto args() const noexcept -> const std::vector<Expr>& { return args_; }

   private:
    std::string callee_;
    std::vector<Expr> args_;
};

/// Join node: combines two tables using key equality (or as-of), or a
/// general non-equijoin predicate (theta join).
class JoinNode final : public Node {
   public:
    JoinNode(NodeId id, JoinKind kind, std::vector<JoinKey> keys,
             std::optional<Expr> predicate = std::nullopt, JoinSuffixPolicy suffix = {},
             NullMatch null_match = NullMatch::Never, JoinExpect expect = JoinExpect{},
             MatchSelection take = MatchSelection::All, AsofOptions asof = {})
        : Node(NodeKind::Join, id),
          kind_(kind),
          keys_(std::move(keys)),
          predicate_(std::move(predicate)),
          suffix_(std::move(suffix)),
          null_match_(null_match),
          expect_(expect),
          take_(take),
          asof_(asof) {}

    // The join's kind (inner, left, ...), not the node kind: Node::kind() stays
    // reachable as `node.Node::kind()` and through a `const Node&`.
    // NOLINTNEXTLINE(bugprone-derived-method-shadowing-base-method)
    [[nodiscard]] auto kind() const noexcept -> JoinKind { return kind_; }
    [[nodiscard]] auto keys() const noexcept -> const std::vector<JoinKey>& { return keys_; }
    [[nodiscard]] auto predicate() const noexcept -> const std::optional<Expr>& {
        return predicate_;
    }
    [[nodiscard]] auto suffix() const noexcept -> const JoinSuffixPolicy& { return suffix_; }
    [[nodiscard]] auto null_match() const noexcept -> NullMatch { return null_match_; }
    [[nodiscard]] auto expect() const noexcept -> const JoinExpect& { return expect_; }
    [[nodiscard]] auto take() const noexcept -> MatchSelection { return take_; }

    [[nodiscard]] auto asof() const noexcept -> AsofOptions { return asof_; }

    /// Keys an `order` directly above this join asks for, in the join's own
    /// output names. Empty when the plan has no such `order`.
    ///
    /// A hint about *cost*, never about results: it can only change which side
    /// the executor indexes, and the row order a join produces is outside the
    /// contract either way (SPEC.md Section 5.6). Dropping it changes timings
    /// and nothing else, which is why the transpiler is free to ignore it.
    ///
    /// The executor needs the keys rather than a bare flag because preferring
    /// the order-preserving side is only worth anything when the left's
    /// ordering actually satisfies what the `order` will ask for -- and only
    /// the executor knows what the left carries.
    [[nodiscard]] auto pending_order() const noexcept -> const std::vector<OrderKey>& {
        return pending_order_;
    }
    void set_pending_order(std::vector<OrderKey> keys) { pending_order_ = std::move(keys); }

    /// Whether the `order` behind `pending_order()` sorts exactly this join's
    /// rows, with at most column cuts between. Unlike the hint above this is
    /// about results: it lets an as-of join, whose rows otherwise come out in
    /// time order, emit them in any order that `order` cannot tell apart. A
    /// `head` between the two would keep other rows, so it is not set there.
    [[nodiscard]] auto order_follows() const noexcept -> bool { return order_follows_; }
    void set_order_follows(bool follows) noexcept { order_follows_ = follows; }

    /// Rewrite the key list in place for optimizer transformations that retain
    /// matching semantics while changing physical spellings or folded-output
    /// metadata.
    void set_keys(std::vector<JoinKey> keys) { keys_ = std::move(keys); }

    /// Replace the join predicate, or drop it with `std::nullopt`, for a
    /// rewrite that moves its terms into `keys` (`join_predicate_keys.hpp`).
    void set_predicate(std::optional<Expr> predicate) { predicate_ = std::move(predicate); }

    /// Set by `mark_poison_carrying` (poison_carrying.hpp) when an input
    /// column may be poisoned and its consumers carry poison: the runtime then
    /// moves each input row's poison to the output rows built from it.
    [[nodiscard]] auto carry_poison() const noexcept -> bool { return carry_poison_; }
    void set_carry_poison(bool carry) noexcept { carry_poison_ = carry; }

   private:
    JoinKind kind_;
    std::vector<JoinKey> keys_;
    std::optional<Expr> predicate_;
    JoinSuffixPolicy suffix_;
    NullMatch null_match_ = NullMatch::Never;
    JoinExpect expect_{};
    MatchSelection take_ = MatchSelection::All;
    AsofOptions asof_;
    std::vector<OrderKey> pending_order_;
    bool order_follows_ = false;
    bool carry_poison_ = false;
};

/// ResampleNode: time-bucket aggregation on a TimeFrame.
/// Groups rows into buckets of `duration` width; applies aggregations within
/// each (bucket, group_by) partition. Output has one row per partition.
class ResampleNode final : public Node {
   public:
    ResampleNode(NodeId id, Duration duration, std::vector<ColumnRef> group_by,
                 std::vector<AggSpec> aggregations)
        : Node(NodeKind::Resample, id),
          duration_(duration),
          group_by_(std::move(group_by)),
          aggregations_(std::move(aggregations)) {}

    [[nodiscard]] auto duration() const noexcept -> Duration { return duration_; }
    [[nodiscard]] auto group_by() const noexcept -> const std::vector<ColumnRef>& {
        return group_by_;
    }
    [[nodiscard]] auto aggregations() const noexcept -> const std::vector<AggSpec>& {
        return aggregations_;
    }

   private:
    Duration duration_;
    std::vector<ColumnRef> group_by_;
    std::vector<AggSpec> aggregations_;
};

/// Window node: specifies a time-based window for rolling computations.
/// See SPEC.md Section 8 (TimeFrame Extensions).
///
/// Valid only on TimeFrame operands. The duration defines the lookback
/// range (t - duration, t] for each row at time t — half-open on the left, so
/// a k*s duration over a grid of spacing s spans k rows, matching `resample`.
class WindowNode final : public Node {
   public:
    WindowNode(NodeId id, Duration duration) : Node(NodeKind::Window, id), duration_(duration) {}

    [[nodiscard]] auto duration() const noexcept -> Duration { return duration_; }

    /// True for the `window` + `select` form: the child Update computes the
    /// listed fields as rolling aggregates, and the result is then projected
    /// down to the time index, group keys, and those fields (row-preserving).
    /// False for `window` + `update`, which unions the new fields onto the input.
    [[nodiscard]] auto select_only() const noexcept -> bool { return select_only_; }
    void set_select_only(bool value) noexcept { select_only_ = value; }

    /// True for the `aligned` modifier: rolling duration windows reset on the
    /// epoch grid (`[floor(t/dur)*dur, t]`) instead of trailing (`[t-dur, t]`).
    [[nodiscard]] auto aligned() const noexcept -> bool { return aligned_; }
    void set_aligned(bool value) noexcept { aligned_ = value; }

    /// Set by `mark_poison_carrying` (poison_carrying.hpp) when the update's
    /// input or fields may hold poison: the runtime then applies rule P5 per
    /// window (`window_update_carrying_poison`).
    [[nodiscard]] auto carry_poison() const noexcept -> bool { return carry_poison_; }
    void set_carry_poison(bool carry) noexcept { carry_poison_ = carry; }

   private:
    Duration duration_;
    bool select_only_ = false;
    bool aligned_ = false;
    bool carry_poison_ = false;
};

/// Melt node: unpivots wide-format columns into long-format (variable, value) rows.
/// id_columns stay as-is; measure_columns are unpivoted.
/// If measure_columns is empty, all non-id columns are melted.
class MeltNode final : public Node {
   public:
    MeltNode(NodeId id, std::vector<std::string> id_columns,
             std::vector<std::string> measure_columns)
        : Node(NodeKind::Melt, id),
          id_columns_(std::move(id_columns)),
          measure_columns_(std::move(measure_columns)) {}

    [[nodiscard]] auto id_columns() const noexcept -> const std::vector<std::string>& {
        return id_columns_;
    }
    [[nodiscard]] auto measure_columns() const noexcept -> const std::vector<std::string>& {
        return measure_columns_;
    }

   private:
    std::vector<std::string> id_columns_;
    std::vector<std::string> measure_columns_;
};

/// Dcast node: pivots long-format data into wide-format columns.
/// pivot_column's distinct values become new column names; value_column fills cells.
/// row_keys are the grouping columns that become row identifiers.
class DcastNode final : public Node {
   public:
    DcastNode(NodeId id, std::string pivot_column, std::string value_column,
              std::vector<std::string> row_keys)
        : Node(NodeKind::Dcast, id),
          pivot_column_(std::move(pivot_column)),
          value_column_(std::move(value_column)),
          row_keys_(std::move(row_keys)) {}

    [[nodiscard]] auto pivot_column() const noexcept -> const std::string& { return pivot_column_; }
    [[nodiscard]] auto value_column() const noexcept -> const std::string& { return value_column_; }
    [[nodiscard]] auto row_keys() const noexcept -> const std::vector<std::string>& {
        return row_keys_;
    }

   private:
    std::string pivot_column_;
    std::string value_column_;
    std::vector<std::string> row_keys_;
};

/// A single named column in a Construct node.
///
/// Two mutually exclusive modes:
///   - Literal: `elements` is non-empty, `expr_node` is null.  Used for inline
///     array literals `[v, v, ...]`; all elements share the same variant type.
///   - Expression: `expr_node` is non-null, `elements` is empty.  The node is
///     evaluated at interpret/codegen time to produce a Table; the column is
///     extracted from that Table (single-column result, or column named `name`).
struct ConstructColumn {
    std::string name;
    std::vector<Literal> elements;  ///< non-empty iff expr_node is null
    /// Validity of `elements`, parallel to it. Empty means every element is
    /// valid — the common case. A `null` element still carries a well-typed
    /// placeholder in `elements` (the column's type comes from the first
    /// non-null element), so consumers may read `elements` uniformly and
    /// consult `valid` only to build the column's validity bitmap.
    std::vector<bool> valid;
    std::unique_ptr<Node> expr_node;  ///< non-null iff elements is empty
};

/// Construct node: builds a Table from column definitions.
///
/// Produced by lowering `Table { col1 = expr, ... }` expressions.
/// Each column is either an inline literal vector or an arbitrary expression
/// that evaluates to a single-column Table (or a Table with a matching column name).
/// All columns must have equal length (validated at interpret time).
class ConstructNode final : public Node {
   public:
    ConstructNode(NodeId id, std::vector<ConstructColumn> columns)
        : Node(NodeKind::Construct, id), columns_(std::move(columns)) {}

    /// Row-count form: `Table(n)` — an empty frame with `n` rows and no columns.
    /// `columns_` stays empty; `row_count_` holds the count expression.
    ConstructNode(NodeId id, Expr row_count)
        : Node(NodeKind::Construct, id), row_count_(std::move(row_count)) {}

    [[nodiscard]] auto columns() const noexcept -> const std::vector<ConstructColumn>& {
        return columns_;
    }
    /// A column's `expr_node` is a nested plan that hangs off the column rather
    /// than off `children()`, so a pass that rewrites subplans needs to reach
    /// it here.
    [[nodiscard]] auto mutable_columns() noexcept -> std::vector<ConstructColumn>& {
        return columns_;
    }

    /// Non-null for the `Table(n)` form; null for the `Table { ... }` literal form.
    [[nodiscard]] auto row_count() const noexcept -> const std::optional<Expr>& {
        return row_count_;
    }

    /// Whether the poison pass (`ir::mark_poison_carrying`) marked this
    /// literal, so that its collectors are in the plan: then a cell the
    /// testing hook poisons (`runtime::inject_source_poison`) stays poisoned,
    /// and otherwise it is collected as the literal is built.
    [[nodiscard]] auto passes_poison() const noexcept -> bool { return passes_poison_; }
    void set_passes_poison(bool passes) noexcept { passes_poison_ = passes; }

   private:
    std::vector<ConstructColumn> columns_;
    std::optional<Expr> row_count_;
    bool passes_poison_ = false;
};

/// Stream node: wires a source extern, an anonymous transform, and a sink extern into a
/// continuous event loop.
///
/// Children:
///   child[0] — transform IR (rooted at ScanNode("__stream_input__")); the event loop
///              substitutes the current buffer for "__stream_input__" on each iteration.
///
/// The source and sink are stored as callee names + pre-evaluated scalar argument lists
/// rather than as child nodes, because they are called with a fixed calling convention
/// by the event loop rather than being evaluated as part of the IR tree.
///
/// stream_kind is inferred by the lowerer:
///   ResampleNode anywhere in the transform → TimeBucket
///   WindowNode anywhere in the transform   → PerRow
///   Neither                                → PerRow
class StreamNode final : public Node {
   public:
    StreamNode(NodeId id, std::string source_callee, std::vector<Expr> source_args,
               std::string sink_callee, std::vector<Expr> sink_args, StreamKind kind,
               Duration bucket_duration)
        : Node(NodeKind::Stream, id),
          source_callee_(std::move(source_callee)),
          source_args_(std::move(source_args)),
          sink_callee_(std::move(sink_callee)),
          sink_args_(std::move(sink_args)),
          stream_kind_(kind),
          bucket_duration_(bucket_duration) {}

    [[nodiscard]] auto source_callee() const noexcept -> const std::string& {
        return source_callee_;
    }
    [[nodiscard]] auto source_args() const noexcept -> const std::vector<Expr>& {
        return source_args_;
    }
    [[nodiscard]] auto sink_callee() const noexcept -> const std::string& { return sink_callee_; }
    [[nodiscard]] auto sink_args() const noexcept -> const std::vector<Expr>& { return sink_args_; }
    [[nodiscard]] auto stream_kind() const noexcept -> StreamKind { return stream_kind_; }
    /// Bucket duration for TimeBucket streams (zero for PerRow streams).
    [[nodiscard]] auto bucket_duration() const noexcept -> Duration { return bucket_duration_; }
    /// The transform IR is stored as child[0].
    [[nodiscard]] auto transform_ir() const -> const Node& { return *children()[0]; }

   private:
    std::string source_callee_;
    std::vector<Expr> source_args_;
    std::string sink_callee_;
    std::vector<Expr> sink_args_;
    StreamKind stream_kind_;
    Duration bucket_duration_;  ///< set for TimeBucket; zero for PerRow
};

/// Top-level program node.
///
/// Holds zero or more preamble side-effect calls (e.g. `ws::listen(8765)`) as
/// `ExternCallNode` children emitted before the main expression, plus a single
/// main child node (the last expression in the program).
class ProgramNode final : public Node {
   public:
    ProgramNode(NodeId id, std::vector<NodePtr> preamble, NodePtr main_node)
        : Node(NodeKind::Program, id),
          preamble_(std::move(preamble)),
          main_node_(std::move(main_node)) {}

    [[nodiscard]] auto preamble() const noexcept -> const std::vector<NodePtr>& {
        return preamble_;
    }
    [[nodiscard]] auto mutable_preamble() noexcept -> std::vector<NodePtr>& { return preamble_; }
    [[nodiscard]] auto main_node() const noexcept -> const Node& { return *main_node_; }
    [[nodiscard]] auto mutable_main_node() noexcept -> NodePtr& { return main_node_; }

   private:
    std::vector<NodePtr> preamble_;
    NodePtr main_node_;
};

/// Cov node: compute covariance matrix of all numeric columns.
/// Output has a leading "column" String column + N Float64 columns named after the inputs.
class CovNode final : public Node {
   public:
    explicit CovNode(NodeId id) : Node(NodeKind::Cov, id) {}
};

/// Corr node: compute Pearson correlation matrix of all numeric columns.
/// Same output shape as CovNode; diagonal values are exactly 1.0.
class CorrNode final : public Node {
   public:
    explicit CorrNode(NodeId id) : Node(NodeKind::Corr, id) {}
};

/// Transpose node: swap rows and columns.
/// All data columns must share the same type (homogeneous).
/// One optional String/Categorical label column names the output columns; if absent
/// the output columns are named "r0", "r1", …
class TransposeNode final : public Node {
   public:
    explicit TransposeNode(NodeId id) : Node(NodeKind::Transpose, id) {}
};

/// Map node: row-wise `map { alias = expr, ... }`. Evaluates each field
/// expression once per input row against that row's columns and produces a
/// frame with one row per input row and exactly the named columns (unlike
/// `update`, which retains every input column). Row order is preserved.
///
/// Every execution surface lowers this node. Because its expressions may call
/// effectful externs, every optimizer pass must treat it as opaque, ordered and
/// effectful (mirror `NodeKind::Stream`).
class MapNode final : public Node {
   public:
    MapNode(NodeId id, std::vector<FieldSpec> fields)
        : Node(NodeKind::Map, id), fields_(std::move(fields)) {}

    [[nodiscard]] auto fields() const noexcept -> const std::vector<FieldSpec>& { return fields_; }

   private:
    std::vector<FieldSpec> fields_;
};

/// Matmul node: matrix multiply left × right.
/// child[0] = left (m×k), child[1] = right (k×n).
/// Numeric-only columns are extracted from each operand.
/// Output has nrow(left) rows; columns match the numeric columns of right.
class MatmulNode final : public Node {
   public:
    explicit MatmulNode(NodeId id) : Node(NodeKind::Matmul, id) {}
};

/// Rbind node: vertically concatenate two or more operands.
/// Every child must expose the same set of columns (by name and type); the
/// output carries the column order of child[0] with the rows of all children
/// appended in order. No wildcards — schemas must match completely.
class RbindNode final : public Node {
   public:
    explicit RbindNode(NodeId id) : Node(NodeKind::Rbind, id) {}
};

/// A single term in an IR-level model formula.
struct ModelTerm {
    std::vector<std::string> columns;
    bool is_dot = false;
};

/// IR-level model formula: response ~ terms.
struct ModelFormula {
    std::string response;
    std::vector<ModelTerm> terms;
    bool has_intercept = true;
};

/// Named parameter for a model node (e.g. method = "ols", lambda = 0.1).
struct ModelParamSpec {
    std::string name;
    Expr value;  ///< Scalar expression for the parameter value.
};

/// Model node: fit a statistical model via formula + method.
/// child[0] = input table.
/// The node carries the formula, method name, extra parameters, and the `by`
/// keys, with one fit per group.
/// Returns a ModelResult (wrapped in the runtime value system).
class ModelNode final : public Node {
   public:
    ModelNode(NodeId id, ModelFormula formula, std::string method,
              std::vector<ModelParamSpec> params, std::vector<ColumnRef> group_by = {})
        : Node(NodeKind::Model, id),
          formula_(std::move(formula)),
          method_(std::move(method)),
          params_(std::move(params)),
          group_by_(std::move(group_by)) {}

    [[nodiscard]] auto formula() const noexcept -> const ModelFormula& { return formula_; }
    [[nodiscard]] auto method() const noexcept -> const std::string& { return method_; }
    [[nodiscard]] auto params() const noexcept -> const std::vector<ModelParamSpec>& {
        return params_;
    }
    [[nodiscard]] auto group_by() const noexcept -> const std::vector<ColumnRef>& {
        return group_by_;
    }

   private:
    ModelFormula formula_;
    std::string method_;
    std::vector<ModelParamSpec> params_;
    std::vector<ColumnRef> group_by_;
};

/// Fused Head(Filter(x)) — produced by canonicalize R7 when the Head has
/// no group_by. The single child is the pre-filter input `x`.
class FilterHeadNode final : public Node {
   public:
    FilterHeadNode(NodeId id, Expr predicate, std::size_t count)
        : Node(NodeKind::FilterHead, id), predicate_(std::move(predicate)), count_(count) {}

    [[nodiscard]] auto predicate() const noexcept -> const Expr& { return predicate_; }
    [[nodiscard]] auto count() const noexcept -> std::size_t { return count_; }

    /// Set by `mark_poison_carrying` when the predicate reads a column that
    /// may be poisoned: a row whose decision is poisoned is kept as a row
    /// that may not exist, collected right above (`filter_limit_evaluating_poison`).
    [[nodiscard]] auto reads_poison() const noexcept -> bool { return reads_poison_; }
    void set_reads_poison(bool reads) noexcept { reads_poison_ = reads; }

   private:
    Expr predicate_;
    std::size_t count_;
    bool reads_poison_ = false;
};

/// Fused Tail(Filter(x)) — produced by canonicalize R8 when the Tail has
/// no group_by. The single child is the pre-filter input `x`.
class FilterTailNode final : public Node {
   public:
    FilterTailNode(NodeId id, Expr predicate, std::size_t count)
        : Node(NodeKind::FilterTail, id), predicate_(std::move(predicate)), count_(count) {}

    [[nodiscard]] auto predicate() const noexcept -> const Expr& { return predicate_; }
    [[nodiscard]] auto count() const noexcept -> std::size_t { return count_; }

    /// Set by `mark_poison_carrying` when the predicate reads a column that
    /// may be poisoned: a row whose decision is poisoned is kept as a row
    /// that may not exist, collected right above (`filter_limit_evaluating_poison`).
    [[nodiscard]] auto reads_poison() const noexcept -> bool { return reads_poison_; }
    void set_reads_poison(bool reads) noexcept { reads_poison_ = reads; }

   private:
    Expr predicate_;
    std::size_t count_;
    bool reads_poison_ = false;
};

/// Fused Head(Order(x)) / Tail(Order(x)) — produced by canonicalize R16.
/// A partial heap-select is asymptotically better than a full sort followed by
/// truncation: O(n log k) vs. O(n log n) when k ≪ n. The single child is the
/// pre-sort input `x`; `keep_mode` selects the top (Head) or bottom (Tail) k
/// rows according to `keys`.
class TopKNode final : public Node {
   public:
    enum class KeepMode : std::uint8_t { First, Last };

    TopKNode(NodeId id, std::vector<OrderKey> keys, std::size_t count,
             std::vector<ColumnRef> group_by, KeepMode keep_mode)
        : Node(NodeKind::TopK, id),
          keys_(std::move(keys)),
          count_(count),
          group_by_(std::move(group_by)),
          keep_mode_(keep_mode) {}

    [[nodiscard]] auto keys() const noexcept -> const std::vector<OrderKey>& { return keys_; }
    [[nodiscard]] auto count() const noexcept -> std::size_t { return count_; }
    [[nodiscard]] auto group_by() const noexcept -> const std::vector<ColumnRef>& {
        return group_by_;
    }
    [[nodiscard]] auto keep_mode() const noexcept -> KeepMode { return keep_mode_; }
    /// Set by `mark_poison_carrying` (or a compiled step) when the input may
    /// hold poison: the bounded heap copies cells one by one, so the runtime
    /// then runs it with the poison set aside (`select_rows_carrying_poison`).
    [[nodiscard]] auto carry_poison() const noexcept -> bool { return carry_poison_; }
    void set_carry_poison(bool carry) noexcept { carry_poison_ = carry; }

   private:
    std::vector<OrderKey> keys_;
    std::size_t count_;
    std::vector<ColumnRef> group_by_;
    KeepMode keep_mode_;
    bool carry_poison_ = false;
};

/// The `NodeKind` tag a concrete node type carries. Specialized for every type
/// usable with `node_cast`; adding a row here opts a type in.
template <typename T>
inline constexpr NodeKind node_kind_v = T::kind_is_not_registered_for_node_cast;
// clang-format off
template <> inline constexpr NodeKind node_kind_v<ScanNode>        = NodeKind::Scan;
template <> inline constexpr NodeKind node_kind_v<FilterNode>      = NodeKind::Filter;
template <> inline constexpr NodeKind node_kind_v<ProjectNode>     = NodeKind::Project;
template <> inline constexpr NodeKind node_kind_v<DistinctNode>    = NodeKind::Distinct;
template <> inline constexpr NodeKind node_kind_v<CollectPoisonNode> = NodeKind::CollectPoison;
template <> inline constexpr NodeKind node_kind_v<OrderNode>       = NodeKind::Order;
template <> inline constexpr NodeKind node_kind_v<HeadNode>        = NodeKind::Head;
template <> inline constexpr NodeKind node_kind_v<TailNode>        = NodeKind::Tail;
template <> inline constexpr NodeKind node_kind_v<AggregateNode>   = NodeKind::Aggregate;
template <> inline constexpr NodeKind node_kind_v<UpdateNode>      = NodeKind::Update;
template <> inline constexpr NodeKind node_kind_v<RenameNode>      = NodeKind::Rename;
template <> inline constexpr NodeKind node_kind_v<WindowNode>      = NodeKind::Window;
template <> inline constexpr NodeKind node_kind_v<ResampleNode>    = NodeKind::Resample;
template <> inline constexpr NodeKind node_kind_v<AsTimeframeNode> = NodeKind::AsTimeframe;
template <> inline constexpr NodeKind node_kind_v<IndexNode>       = NodeKind::Index;
template <> inline constexpr NodeKind node_kind_v<AscribeNode>     = NodeKind::Ascribe;
template <> inline constexpr NodeKind node_kind_v<ColumnsNode>     = NodeKind::Columns;
template <> inline constexpr NodeKind node_kind_v<ExternCallNode>  = NodeKind::ExternCall;
template <> inline constexpr NodeKind node_kind_v<JoinNode>        = NodeKind::Join;
template <> inline constexpr NodeKind node_kind_v<MeltNode>        = NodeKind::Melt;
template <> inline constexpr NodeKind node_kind_v<DcastNode>       = NodeKind::Dcast;
template <> inline constexpr NodeKind node_kind_v<StreamNode>      = NodeKind::Stream;
template <> inline constexpr NodeKind node_kind_v<ConstructNode>   = NodeKind::Construct;
template <> inline constexpr NodeKind node_kind_v<ProgramNode>     = NodeKind::Program;
template <> inline constexpr NodeKind node_kind_v<CovNode>         = NodeKind::Cov;
template <> inline constexpr NodeKind node_kind_v<CorrNode>        = NodeKind::Corr;
template <> inline constexpr NodeKind node_kind_v<TransposeNode>   = NodeKind::Transpose;
template <> inline constexpr NodeKind node_kind_v<MatmulNode>      = NodeKind::Matmul;
template <> inline constexpr NodeKind node_kind_v<RbindNode>       = NodeKind::Rbind;
template <> inline constexpr NodeKind node_kind_v<ModelNode>       = NodeKind::Model;
template <> inline constexpr NodeKind node_kind_v<FilterHeadNode>  = NodeKind::FilterHead;
template <> inline constexpr NodeKind node_kind_v<FilterTailNode>  = NodeKind::FilterTail;
template <> inline constexpr NodeKind node_kind_v<TopKNode>        = NodeKind::TopK;
template <> inline constexpr NodeKind node_kind_v<MapNode>         = NodeKind::Map;
// clang-format on

/// Checked downcast from the `Node` base to a concrete node type. The IR is a
/// tagged tree, so `kind()` is the discriminant: a caller that has already
/// established the kind uses this instead of a bare `static_cast`, keeping the
/// invariant check next to the cast rather than trusting a distant one. The
/// check is `assert`-only -- release builds pay nothing over `static_cast`.
template <typename T>
[[nodiscard]] auto node_cast(const Node& node) noexcept -> const T& {
    assert(node.kind() == node_kind_v<T> && "node_cast: kind mismatch");
    return static_cast<const T&>(node);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
}

template <typename T>
[[nodiscard]] auto node_cast(const Node* node) noexcept -> const T* {
    if (node == nullptr) {
        return nullptr;
    }
    return &node_cast<T>(*node);
}

template <typename T>
[[nodiscard]] auto node_cast(Node& node) noexcept -> T& {
    assert(node.kind() == node_kind_v<T> && "node_cast: kind mismatch");
    return static_cast<T&>(node);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
}

template <typename T>
[[nodiscard]] auto node_cast(Node* node) noexcept -> T* {
    if (node == nullptr) {
        return nullptr;
    }
    return &node_cast<T>(*node);
}

}  // namespace ibex::ir
