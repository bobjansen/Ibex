// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/core/asof.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/builder.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison_inject.hpp>

#include <cstddef>
#include <cstdint>
#include <exception>
#include <expected>
#include <functional>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

namespace ibex::ops {

struct NamedArgExpr {
    std::string name;
    ir::Expr value;
};

struct TupleSource {
    std::vector<std::string> aliases;
    runtime::Table table;
    /// `ir::TupleFieldSpec::carry_poison`, as the plan marked it.
    bool carry_poison = false;
};

void set_scalars(const runtime::ScalarRegistry* scalars);

/// The registry `set_scalars` published, or null.
[[nodiscard]] auto current_scalars() -> const runtime::ScalarRegistry*;

/// Publish the externs a compiled program's expressions call. Every `ops`
/// entry point evaluates with this registry, as the REPL evaluates with its
/// plugins' registry, so `t[update { y = f(x) }]` calls the header's `f`.
void set_externs(const runtime::ExternRegistry* externs);

/// The registry `set_externs` published, or null.
[[nodiscard]] auto current_externs() -> const runtime::ExternRegistry*;

/// A function body's scalars: a copy of the caller's registry at the call, with
/// the function's parameters added, published for the body and restored however
/// the body ends. The REPL runs a function against a copy of the caller's scalars
/// the same way, so a name a body reads that is not its own resolves as it would
/// there, and the body's own bindings never reach the caller.
class ScalarScope {
   public:
    ScalarScope();
    ~ScalarScope();
    ScalarScope(const ScalarScope&) = delete;
    auto operator=(const ScalarScope&) -> ScalarScope& = delete;
    ScalarScope(ScalarScope&&) = delete;
    auto operator=(ScalarScope&&) -> ScalarScope& = delete;

    void set(const std::string& name, runtime::ScalarValue value);

   private:
    runtime::ScalarRegistry own_;
    const runtime::ScalarRegistry* previous_;
};
[[nodiscard]] auto eval_row_count(const ir::Expr& expr) -> std::size_t;

/// Extract a scalar (possibly null) from a subquery result table. With
/// `zero_rows_is_null`, an empty table yields null (one-arg `scalar(<table>)`);
/// `column` empty means "the sole column". Used by deferred scalar `let`s.
[[nodiscard]] auto scalar_of_table(const runtime::Table& table, const std::string& column,
                                   bool zero_rows_is_null) -> runtime::ScalarValue;
/// The same with `scalar(.., default = d)`'s `d`, for an empty table.
[[nodiscard]] auto scalar_of_table(const runtime::Table& table, const std::string& column,
                                   bool zero_rows_is_null, const ir::Expr& fallback)
    -> runtime::ScalarValue;

/// Evaluate a scalar expression against the current scalar registry
/// (set via set_scalars).
[[nodiscard]] auto eval_scalar(const ir::Expr& expr) -> runtime::ScalarValue;

/// A deferred scalar `let`'s expression over its `scalar(...)` reads, each
/// evaluated only where the expression reaches it
/// (`runtime::evaluate_with_scalar_sources`), against the current registry.
[[nodiscard]] auto eval_scalar_with_sources(const ir::Expr& expr,
                                            const std::vector<runtime::LazyScalarSource>& sources)
    -> runtime::ScalarValue;

/// A non-literal extern-call / row-count argument, resolved at run time from the
/// scalar registry (a `scalar(...)` deferred `let`, or a `let` bound to a
/// computed expression). Implicitly converts to whatever scalar C++ type the
/// call site needs — the extern signature (or the `static_cast` a row count
/// sits under) is the type authority, exactly as it is for a literal argument.
struct ScalarArg {
    runtime::ScalarValue value;

    template <class T>
    // Converts implicitly to mirror a literal argument.
    // NOLINTNEXTLINE(*-explicit-constructor)
    operator T() const {
        // `std::get_if<T>` is only well-formed for a variant alternative, so
        // dispatch on the target C++ type rather than probing the variant with
        // an arbitrary `T` (e.g. a call site wanting `std::size_t`).
        if constexpr (std::is_same_v<T, std::string>) {
            if (const auto* s = std::get_if<std::string>(&value)) {
                return *s;
            }
        } else if constexpr (std::is_same_v<T, std::string_view>) {
            // A view of this argument's own string: good for the full expression
            // the call is in, which is as long as the call needs it.
            if (const auto* s = std::get_if<std::string>(&value)) {
                return std::string_view{*s};
            }
        } else if constexpr (std::is_same_v<T, bool>) {
            if (const auto* b = std::get_if<bool>(&value)) {
                return *b;
            }
        } else if constexpr (std::is_same_v<T, Date>) {
            if (const auto* d = std::get_if<Date>(&value)) {
                return *d;
            }
        } else if constexpr (std::is_same_v<T, Timestamp>) {
            if (const auto* t = std::get_if<Timestamp>(&value)) {
                return *t;
            }
        } else if constexpr (std::is_same_v<T, DecimalValue>) {
            if (const auto* d = std::get_if<DecimalValue>(&value)) {
                return *d;
            }
        } else if constexpr (std::is_arithmetic_v<T>) {
            if (const auto* i = std::get_if<std::int64_t>(&value)) {
                return static_cast<T>(*i);
            }
            if (const auto* d = std::get_if<double>(&value)) {
                return static_cast<T>(*d);
            }
            if (const auto* b = std::get_if<bool>(&value)) {
                return static_cast<T>(*b);
            }
        }
        throw std::runtime_error("extern scalar argument has the wrong type");
    }
};

/// Evaluate `expr` against the scalar registry set by `set_scalars` and wrap the
/// result so the generated call site can convert it to the parameter's type.
[[nodiscard]] auto scalar_arg(const ir::Expr& expr) -> ScalarArg;

namespace detail {

template <class T>
inline constexpr bool kIsOptional = false;
template <class T>
inline constexpr bool kIsOptional<std::optional<T>> = true;

template <class T>
inline constexpr bool kIsExpected = false;
template <class T, class E>
inline constexpr bool kIsExpected<std::expected<T, E>> = true;

}  // namespace detail

/// The value a compiled extern's C++ function returned, as a scalar of the
/// declared kind `Kind`. An empty `std::optional` is a null of that kind; a
/// `std::expected` error fails the call with its message.
template <ScalarKind Kind, class R>
[[nodiscard]] auto extern_result(R&& value) -> std::expected<runtime::ExternValue, std::string> {
    using V = std::remove_cvref_t<R>;
    if constexpr (detail::kIsOptional<V>) {
        if (!value.has_value()) {
            return runtime::ExternValue{runtime::ScalarValue{NullScalar{Kind}}};
        }
        return extern_result<Kind>(*std::forward<R>(value));
    } else if constexpr (detail::kIsExpected<V>) {
        if (!value.has_value()) {
            if constexpr (std::is_convertible_v<typename V::error_type, std::string>) {
                return std::unexpected(std::string(value.error()));
            } else {
                return std::unexpected(std::string("extern function failed"));
            }
        }
        return extern_result<Kind>(*std::forward<R>(value));
    } else if constexpr (Kind == ScalarKind::Int) {
        return runtime::ExternValue{runtime::ScalarValue{static_cast<std::int64_t>(value)}};
    } else if constexpr (Kind == ScalarKind::Double) {
        return runtime::ExternValue{runtime::ScalarValue{static_cast<double>(value)}};
    } else if constexpr (Kind == ScalarKind::Bool) {
        return runtime::ExternValue{runtime::ScalarValue{static_cast<bool>(value)}};
    } else if constexpr (Kind == ScalarKind::String) {
        return runtime::ExternValue{runtime::ScalarValue{std::string(std::forward<R>(value))}};
    } else if constexpr (Kind == ScalarKind::Date) {
        return runtime::ExternValue{runtime::ScalarValue{Date(value)}};
    } else if constexpr (Kind == ScalarKind::Timestamp) {
        return runtime::ExternValue{runtime::ScalarValue{Timestamp(value)}};
    } else {
        static_assert(Kind == ScalarKind::Decimal);
        return runtime::ExternValue{runtime::ScalarValue{DecimalValue(value)}};
    }
}

/// Column argument `index` of a column function, as the `const Column<T>&` the
/// header's C++ function takes. Throws when it is not one (`call_column_extern`
/// reports it).
template <class T>
[[nodiscard]] auto column_arg(const runtime::ExternArgs& args, std::size_t index)
    -> const Column<T>& {
    auto column = args.column_as<T>(index);
    if (!column.has_value()) {
        throw std::runtime_error(column.error());
    }
    return **column;
}

/// Call a compiled column function's C++ function for the interpreter (SPEC.md
/// Section 11.3): `call` returns its `Column<T>`, and a row where any column
/// argument is null is a null row of the result. A function that returns an
/// `runtime::ExternColumn` sets its own validity instead. A thrown exception
/// fails the call with `callee` and its message.
template <ScalarKind Kind, class F>
[[nodiscard]] auto call_column_extern(std::string_view callee, const runtime::ExternArgs& args,
                                      std::size_t rows, F&& call)
    -> std::expected<runtime::ExternColumn, std::string> {
    try {
        auto result = std::forward<F>(call)();
        if constexpr (std::is_same_v<std::remove_cvref_t<decltype(result)>,
                                     runtime::ExternColumn>) {
            return result;
        } else {
            return runtime::ExternColumn{.column = runtime::ColumnValue{std::move(result)},
                                         .validity = args.columns_validity(rows)};
        }
    } catch (const std::exception& error) {
        return std::unexpected(std::string(callee) + ": " + error.what());
    }
}

/// Call a compiled extern's C++ function for the interpreter: `call` invokes it
/// with its converted arguments. A thrown exception, including an argument of
/// the wrong type, fails the call with `callee` and the exception's message
/// rather than escaping a worker or the interpreter.
template <ScalarKind Kind, class F>
[[nodiscard]] auto call_extern(std::string_view callee, F&& call)
    -> std::expected<runtime::ExternValue, std::string> {
    try {
        return extern_result<Kind>(std::forward<F>(call)());
    } catch (const std::exception& error) {
        return std::unexpected(std::string(callee) + ": " + error.what());
    }
}

/// Publish a compiled program's own command-line arguments to `args::parse`,
/// which reads them from `IBEX_ARGS` (one entry per line) — the compiled
/// equivalent of `ibex script.ibex -- <args>`. A no-op when `argc <= 1`, so an
/// `IBEX_ARGS` already in the environment still applies to an argument-less run.
// `main`'s own argv type, so generated code passes it unchanged.
void forward_cli_args(int argc, char** argv);  // NOLINT(misc-const-correctness)

// ─── Core table operations ────────────────────────────────────────────────────
//  These are the functions emitted by ibex_compile into the generated C++ file.

/// `carry_row_poison`: keep a row whose predicate is poisoned as a poisoned
/// row (the plan's `FilterNode::carry_row_poison`).
[[nodiscard]] auto filter(const runtime::Table& t, ir::Expr pred, bool carry_row_poison = false)
    -> runtime::Table;

/// A fused filter and `head` (`tail`): the first (last) `count` rows `pred`
/// keeps. Emitted for a predicate that holds a `panic`
/// (`ir::predicate_evaluates_poison`), whose rows after the last one taken
/// are never decided.
/// The poison of `columns` of `t` (all of them and the row state when `all`,
/// every column when `every_column`), collected where an operator reads them
/// (the plan's `ir::CollectPoisonNode`).
[[nodiscard]] auto collect_poison(runtime::Table t, const std::vector<std::string>& columns,
                                  bool all, bool every_column = false) -> runtime::Table;
[[nodiscard]] auto filter_head(const runtime::Table& t, ir::Expr pred, std::size_t count)
    -> runtime::Table;
[[nodiscard]] auto filter_tail(const runtime::Table& t, ir::Expr pred, std::size_t count)
    -> runtime::Table;

// ─── Predicate builders ───────────────────────────────────────────────────────
//  Convenience factories for constructing boolean predicate expressions
//  (`ir::Expr`) in emitted and test code.

[[nodiscard]] auto filter_col(std::string name) -> ir::Expr;
/// A join predicate's `left(name)` / `right(name)`: a column reference tied to
/// one input of the enclosing join (SPEC.md Section 5.6).
[[nodiscard]] auto filter_col_side(std::string name, ir::JoinSide side) -> ir::Expr;
[[nodiscard]] auto filter_int(std::int64_t v) -> ir::Expr;
[[nodiscard]] auto filter_dbl(double v) -> ir::Expr;
[[nodiscard]] auto filter_bool(bool v) -> ir::Expr;
[[nodiscard]] auto filter_str(std::string v) -> ir::Expr;
[[nodiscard]] auto filter_date(Date v) -> ir::Expr;
[[nodiscard]] auto filter_timestamp(Timestamp v) -> ir::Expr;
[[nodiscard]] auto filter_decimal(DecimalValue v) -> ir::Expr;
/// The list on the right of a `CompareOp::In`.
[[nodiscard]] auto filter_list(ir::ValueList values) -> ir::Expr;
[[nodiscard]] auto filter_arith(ir::ArithmeticOp op, ir::Expr l, ir::Expr r) -> ir::Expr;
[[nodiscard]] auto filter_call(std::string callee, std::vector<ir::Expr> args) -> ir::Expr;
[[nodiscard]] auto filter_cmp(ir::CompareOp op, ir::Expr l, ir::Expr r,
                              ir::FloatComparison policy = ir::FloatComparison::IEEE) -> ir::Expr;
[[nodiscard]] auto filter_and(ir::Expr l, ir::Expr r) -> ir::Expr;
[[nodiscard]] auto filter_or(ir::Expr l, ir::Expr r) -> ir::Expr;
[[nodiscard]] auto filter_not(ir::Expr operand) -> ir::Expr;
[[nodiscard]] auto filter_is_null(ir::Expr operand) -> ir::Expr;
[[nodiscard]] auto filter_is_not_null(ir::Expr operand) -> ir::Expr;

/// `copies` names the outputs that are plain copies of an input column
/// (`ir::ColumnRef::copy_of`).
[[nodiscard]] auto project(const runtime::Table& t, const std::vector<std::string>& col_names,
                           const std::vector<ir::RenameSpec>& copies = {}) -> runtime::Table;

/// `t` cut down to the columns the compiled plan reads from it, sharing their
/// storage. Unlike `project` it is not a query step: names `t` lacks are
/// ignored, and columns its ordering, time index or grouping name are kept.
/// The emitter places it above each table source whose demand is bounded --
/// the same narrowing the REPL applies to its in-memory tables.
[[nodiscard]] auto narrow(const runtime::Table& t, const std::vector<std::string>& col_names)
    -> runtime::Table;

[[nodiscard]] auto distinct(const runtime::Table& t) -> runtime::Table;

/// `unplaces`: a key may be poisoned (`ir::OrderNode::unplaces_poisoned_keys`).
[[nodiscard]] auto order(const runtime::Table& t, const std::vector<ir::OrderKey>& keys,
                         bool unplaces = false) -> runtime::Table;

[[nodiscard]] auto head(const runtime::Table& t, std::size_t count,
                        const std::vector<std::string>& group_by = {}) -> runtime::Table;

[[nodiscard]] auto tail(const runtime::Table& t, std::size_t count,
                        const std::vector<std::string>& group_by = {}) -> runtime::Table;

/// Fused order + head/tail. `keep_first=true` keeps the first `count` rows
/// after sorting (Head(Order)); `keep_first=false` keeps the last (Tail(Order)).
/// Runs a partial heap-select internally — O(n log count) vs. O(n log n).
/// `carry_poison` is the plan's mark (`ir::TopKNode::carry_poison`).
[[nodiscard]] auto top_k(const runtime::Table& t, const std::vector<ir::OrderKey>& keys,
                         std::size_t count, const std::vector<std::string>& group_by = {},
                         bool keep_first = true, bool carry_poison = false) -> runtime::Table;

/// `carry_poison` and `keys_may_hold_poison` are the plan's marks
/// (`ir::AggregateNode`).
[[nodiscard]] auto aggregate(const runtime::Table& t, const std::vector<std::string>& group_by,
                             const std::vector<ir::AggSpec>& aggs, bool carry_poison = false,
                             bool keys_may_hold_poison = false) -> runtime::Table;

[[nodiscard]] auto resample(const runtime::Table& t, ir::Duration duration,
                            const std::vector<std::string>& group_by,
                            const std::vector<ir::AggSpec>& aggs) -> runtime::Table;

[[nodiscard]] auto update(const runtime::Table& t, const std::vector<ir::FieldSpec>& fields)
    -> runtime::Table;

/// `carry_poison` is the plan's mark (`ir::UpdateNode::carry_poison`, a
/// grouped update's).
[[nodiscard]] auto update(const runtime::Table& t, const std::vector<ir::FieldSpec>& fields,
                          const std::vector<TupleSource>& tuple_sources,
                          const std::vector<std::string>& group_by, bool carry_poison = false)
    -> runtime::Table;

/// `where <guard> update { ... }`: the update applies only to rows where `guard`
/// is true; the others keep their values. `tuple_sources` and `group_by` are as
/// in `update` above.
[[nodiscard]] auto update_where(const runtime::Table& t, const std::vector<ir::FieldSpec>& fields,
                                const std::vector<TupleSource>& tuple_sources,
                                const std::vector<std::string>& group_by, ir::Expr guard)
    -> runtime::Table;

[[nodiscard]] auto rename(const runtime::Table& t, const std::vector<ir::RenameSpec>& renames)
    -> runtime::Table;

/// Row-wise `map { alias = expr, ... }`: one row per input row, only the named
/// columns. Emitted by `ibex_compile` for a `map` clause.
[[nodiscard]] auto map(const runtime::Table& t, const std::vector<ir::FieldSpec>& fields)
    -> runtime::Table;

[[nodiscard]] auto index(const runtime::Table& t, const std::vector<ir::OrderKey>& keys,
                         const std::optional<std::string>& time_key = std::nullopt)
    -> runtime::Table;

[[nodiscard]] auto as_timeframe(const runtime::Table& t, const std::string& column)
    -> runtime::Table;

/// `narrows` defaults to true so C++ emitted before it existed still compiles.
[[nodiscard]] auto ascribe(const runtime::Table& t, std::vector<ir::SchemaField> schema, bool open,
                           bool narrows = true) -> runtime::Table;

[[nodiscard]] auto columns(const runtime::Table& t) -> runtime::Table;

/// `carry_poison` is the plan's mark (`ir::WindowNode::carry_poison`), as
/// for `window_update`.
[[nodiscard]] auto windowed_update(const runtime::Table& t, ir::Duration duration,
                                   const std::vector<ir::FieldSpec>& fields,
                                   const std::vector<std::string>& group_by = {},
                                   bool carry_poison = false) -> runtime::Table;

/// A `window` clause with its `select` form (rolling aggregates projected to the
/// time index, keys and the fields) and `aligned` grid windows. `windowed_update`
/// above is the common `window + update`.
[[nodiscard]] auto window_update(const runtime::Table& t, ir::Duration duration,
                                 const std::vector<ir::FieldSpec>& fields,
                                 const std::vector<std::string>& group_by, bool select_only,
                                 bool aligned, bool carry_poison = false) -> runtime::Table;

/// `window ..., where <guard> update { ... }`: `window_update` whose update
/// applies only to the rows where `guard` is true (SPEC.md 5.3).
[[nodiscard]] auto guarded_window_update(const runtime::Table& t, ir::Duration duration,
                                         const std::vector<ir::FieldSpec>& fields,
                                         const std::vector<std::string>& group_by, ir::Expr guard,
                                         bool select_only, bool aligned, bool carry_poison = false)
    -> runtime::Table;

[[nodiscard]] auto melt(const runtime::Table& t, const std::vector<std::string>& id_cols,
                        const std::vector<std::string>& measure_cols) -> runtime::Table;

[[nodiscard]] auto dcast(const runtime::Table& t, const std::string& pivot_col,
                         const std::string& value_col, const std::vector<std::string>& row_keys)
    -> runtime::Table;

/// Covariance matrix of all numeric columns. Drops non-numeric columns.
/// Output: leading "column" String column + N Float64 columns named after inputs.
[[nodiscard]] auto cov(const runtime::Table& t) -> runtime::Table;

/// Pearson correlation matrix of all numeric columns. Same shape as cov().
[[nodiscard]] auto corr(const runtime::Table& t) -> runtime::Table;

/// Transpose a homogeneous-type DataFrame (swap rows ↔ columns).
/// Optional String/Categorical label column names the output columns;
/// if absent output columns are named "r0", "r1", …
[[nodiscard]] auto transpose(const runtime::Table& t) -> runtime::Table;

/// Matrix multiply: left (m×k) × right (k×n) → (m×n).
/// Numeric-only columns are extracted from each operand.
[[nodiscard]] auto matmul(const runtime::Table& left, const runtime::Table& right)
    -> runtime::Table;

/// Row-bind: vertically concatenate operands sharing the same column schema
/// (matched by name and type). Output carries the first operand's column order.
[[nodiscard]] auto rbind(const std::vector<runtime::Table>& tables) -> runtime::Table;

/// Fit `formula` by `method` on `t` (built-in methods only: no plugin registry is
/// available in a compiled program). The fitted model goes in `out`; the returned
/// table is what the `model` clause evaluates to (the coefficients).
[[nodiscard]] auto fit_model(const runtime::Table& t, ir::ModelFormula formula, std::string method,
                             std::vector<ir::ModelParamSpec> params, runtime::ModelResult& out,
                             std::vector<ir::ColumnRef> group_by = {}) -> runtime::Table;

/// Model accessor functions — extract sub-tables from a ModelResult.
[[nodiscard]] auto model_coef(const runtime::ModelResult& m) -> runtime::Table;
[[nodiscard]] auto model_summary(const runtime::ModelResult& m) -> runtime::Table;
[[nodiscard]] auto model_fitted(const runtime::ModelResult& m) -> runtime::Table;
[[nodiscard]] auto model_residuals(const runtime::ModelResult& m) -> runtime::Table;
[[nodiscard]] auto model_importance(const runtime::ModelResult& m) -> runtime::Table;
[[nodiscard]] auto model_stats(const runtime::ModelResult& m) -> runtime::Table;
[[nodiscard]] auto model_r_squared(const runtime::ModelResult& m) -> double;

// Each join carries its `suffix { "_l", "_r" }` policy, defaulted to absent,
// and its `nulls equal` policy, defaulted to `Never`. A transpiled join that
// dropped either would disagree with the interpreter -- the first by rejecting
// a program it accepts, the second by silently returning different rows -- so
// the emitter passes both through whenever the clause is present.

[[nodiscard]] auto inner_join(const runtime::Table& left, const runtime::Table& right,
                              const std::vector<ir::JoinKey>& keys,
                              const ir::JoinSuffixPolicy& suffix = {},
                              ir::NullMatch null_match = ir::NullMatch::Never,

                              const ir::JoinExpect& expect = {},

                              ir::MatchSelection take = ir::MatchSelection::All) -> runtime::Table;

[[nodiscard]] auto left_join(const runtime::Table& left, const runtime::Table& right,
                             const std::vector<ir::JoinKey>& keys,
                             const ir::JoinSuffixPolicy& suffix = {},
                             ir::NullMatch null_match = ir::NullMatch::Never,

                             const ir::JoinExpect& expect = {},

                             ir::MatchSelection take = ir::MatchSelection::All) -> runtime::Table;

[[nodiscard]] auto right_join(const runtime::Table& left, const runtime::Table& right,
                              const std::vector<ir::JoinKey>& keys,
                              const ir::JoinSuffixPolicy& suffix = {},
                              ir::NullMatch null_match = ir::NullMatch::Never,

                              const ir::JoinExpect& expect = {},

                              ir::MatchSelection take = ir::MatchSelection::All) -> runtime::Table;

[[nodiscard]] auto outer_join(const runtime::Table& left, const runtime::Table& right,
                              const std::vector<ir::JoinKey>& keys,
                              const ir::JoinSuffixPolicy& suffix = {},
                              ir::NullMatch null_match = ir::NullMatch::Never,

                              const ir::JoinExpect& expect = {},

                              ir::MatchSelection take = ir::MatchSelection::All) -> runtime::Table;

[[nodiscard]] auto semi_join(const runtime::Table& left, const runtime::Table& right,
                             const std::vector<ir::JoinKey>& keys,
                             const ir::JoinSuffixPolicy& suffix = {},
                             ir::NullMatch null_match = ir::NullMatch::Never,

                             const ir::JoinExpect& expect = {},

                             ir::MatchSelection take = ir::MatchSelection::All) -> runtime::Table;

[[nodiscard]] auto anti_join(const runtime::Table& left, const runtime::Table& right,
                             const std::vector<ir::JoinKey>& keys,
                             const ir::JoinSuffixPolicy& suffix = {},
                             ir::NullMatch null_match = ir::NullMatch::Never,

                             const ir::JoinExpect& expect = {},

                             ir::MatchSelection take = ir::MatchSelection::All) -> runtime::Table;

[[nodiscard]] auto cross_join(const runtime::Table& left, const runtime::Table& right,
                              const ir::JoinSuffixPolicy& suffix = {}) -> runtime::Table;

[[nodiscard]] auto asof_join(const runtime::Table& left, const runtime::Table& right,
                             const std::vector<ir::JoinKey>& keys,
                             const ir::JoinSuffixPolicy& suffix = {},
                             ir::NullMatch null_match = ir::NullMatch::Never,

                             const ir::JoinExpect& expect = {},

                             ir::MatchSelection take = ir::MatchSelection::All,
                             AsofOptions asof = {}) -> runtime::Table;

[[nodiscard]] auto join_with_predicate(const runtime::Table& left, const runtime::Table& right,
                                       ir::JoinKind kind, const std::vector<ir::JoinKey>& keys,
                                       const ir::Expr& predicate,
                                       const ir::JoinSuffixPolicy& suffix = {},
                                       ir::NullMatch null_match = ir::NullMatch::Never,

                                       const ir::JoinExpect& expect = {},

                                       ir::MatchSelection take = ir::MatchSelection::All)
    -> runtime::Table;

/// One operator of the chain `join_chain` runs over a join's output, built
/// as `filter`, `project`, `rename` and `update` (no `by`, guard or tuple
/// sources) build theirs over a whole table.
struct ChainStep {
    std::function<ir::NodePtr(ir::Builder&)> make;
};
[[nodiscard]] auto filter_step(ir::Expr pred, bool carry_row_poison = false) -> ChainStep;
[[nodiscard]] auto project_step(std::vector<std::string> col_names,
                                std::vector<ir::RenameSpec> copies = {}) -> ChainStep;
[[nodiscard]] auto rename_step(std::vector<ir::RenameSpec> renames) -> ChainStep;
[[nodiscard]] auto update_step(std::vector<ir::FieldSpec> fields) -> ChainStep;

/// A join that carries poisoned keys and the chunkwise operators above it
/// (`ir::poison_join_below_chunkwise_chain`), `steps` bottom first, run as one
/// plan: the rows the poisoned keys add pass through the chain a slice at a
/// time, so only the rows it keeps accumulate. Such a join has no predicate,
/// suffix, `expect`, `take` or `nulls equal`.
[[nodiscard]] auto join_chain(const runtime::Table& left, const runtime::Table& right,
                              ir::JoinKind kind, const std::vector<ir::JoinKey>& keys,
                              const std::vector<ChainStep>& steps) -> runtime::Table;

void print(const runtime::Table& t, std::ostream& out = std::cout);
/// A program's scalar value, as the REPL prints a statement's.
void print(const runtime::ScalarValue& value, std::ostream& out = std::cout);
/// Collection of a statement's result: throws `panic: <message>` when a
/// poisoned value reaches it, and returns the table otherwise.
auto checked_result(runtime::Table t) -> runtime::Table;
/// The table a `let` binds: it keeps the poison of its cells, which each reader
/// collects where it reads them. Whether a poisoned row exists, and where an
/// unplaced one is, is decided here (throws `panic: <message>`).
[[nodiscard]] auto bound_table(runtime::Table t) -> runtime::Table;

// ─── Stream helpers ───────────────────────────────────────────────────────────
//  Used by the stream event loop generated by ibex_compile.

/// Append row `row` of `src` to `dst`.  On first call (dst is empty) the
/// column schema is initialised from `src`.
void stream_append_row(runtime::Table& dst, const runtime::Table& src, std::size_t row);

/// Return the nanosecond timestamp of row `row` in `t`, or nullopt if `t`
/// has no time index or the time-index column is not a Timestamp / Int column.
[[nodiscard]] auto stream_get_ts_ns(const runtime::Table& t, std::size_t row)
    -> std::optional<std::int64_t>;

// ─── Expression builders ──────────────────────────────────────────────────────
//  Convenience factories for constructing IR expression trees in emitted code.

[[nodiscard]] auto col_ref(std::string name) -> ir::Expr;
/// `^name` — a scope escape (SPEC.md Section 6.2): the reference resolves in
/// the scalar registry and never against a column of the same name.
[[nodiscard]] auto lexical_ref(std::string name) -> ir::Expr;
[[nodiscard]] auto int_lit(std::int64_t v) -> ir::Expr;
/// A duration literal (`5m`), in value and predicate positions alike.
[[nodiscard]] auto duration_lit(std::int64_t nanos) -> ir::Expr;
[[nodiscard]] auto bool_lit(bool v) -> ir::Expr;
[[nodiscard]] auto dbl_lit(double v) -> ir::Expr;
[[nodiscard]] auto str_lit(std::string v) -> ir::Expr;
[[nodiscard]] auto date_lit(Date v) -> ir::Expr;
[[nodiscard]] auto timestamp_lit(Timestamp v) -> ir::Expr;
[[nodiscard]] auto decimal_lit(DecimalValue v) -> ir::Expr;
/// A typed NULL (`Int64(NULL)`), in value and predicate positions alike.
[[nodiscard]] auto null_lit(NullScalar v) -> ir::Expr;
[[nodiscard]] auto binop(ir::ArithmeticOp op, ir::Expr lhs, ir::Expr rhs) -> ir::Expr;
[[nodiscard]] auto fn_call(std::string callee, std::vector<ir::Expr> args,
                           std::vector<NamedArgExpr> named_args = {}) -> ir::Expr;
[[nodiscard]] auto rank_expr(std::vector<ir::OrderKey> order_keys,
                             ir::RankMethod method = ir::RankMethod::Average,
                             ir::RankNaOption na_option = ir::RankNaOption::Keep, bool pct = false)
    -> ir::Expr;

// ─── Compound builders ────────────────────────────────────────────────────────

/// `carry_poison` and `collect_first` are the `FieldSpec` marks
/// `ir::mark_poison_carrying` set.
[[nodiscard]] auto make_field(std::string alias, ir::Expr expr, bool carry_poison = false,
                              std::vector<std::string> collect_first = {}) -> ir::FieldSpec;
/// `paired` is the second column of `cov` / `corr` (`AggSpec::paired`), and
/// `separator` that of `join_text`.
[[nodiscard]] auto make_agg(ir::AggFunc func, std::string col_name, std::string alias,
                            double param = 0.0, std::string paired = {}, std::string separator = {})
    -> ir::AggSpec;

}  // namespace ibex::ops
