// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <robin_hood.h>
#include <string>
#include <string_view>
#include <vector>

namespace ibex::ir {
/// The kind of a built-in function — its shape and row-dependency. Single front
/// door for the function taxonomy; the retired plan is at
/// `git show 80542c42:plans/function-kind-registry-plan.md`.
///
///   Scalar    — row-local: `out[i] = f(args[i])` (arithmetic, casts, math,
///               date parts, pmin/pmax, is_nan, round, ...).
///   Transform — non-row-local: reads neighbours/order (rolling_*, cumsum/
///               cumprod, lag/lead, fill_forward/fill_backward). The
///               null-handling scalars (fill_null, null_if_*, coalesce) are
///               Scalar: their per-row eval receives the null and decides.
///               `rank` is the RankExpr
///               node, classified at the node level.
///   Generator — produces a column from a sequence/pattern (rand_*, rep, seq).
///   Aggregate — reduces a column or group (sum/mean/.../kurtosis).
enum class FnKind : std::uint8_t { Scalar, Transform, Generator, Aggregate };

/// How a built-in's result relates to nulls in its arguments.
///
/// Consulted only for `FnKind::Scalar`: a non-row-local function's result at
/// row i does not stand in any fixed relation to its arguments at row i --
/// `lag(x)` is null in the first row of each group however present `x` is --
/// so the kind answers first and this never gets asked. Use
/// `scalar_null_behavior()`, which enforces that.
///
/// This is the single source of truth for the question, read by every pass that
/// reasons about nullability. `builtins()` cross-checks it against each entry's
/// runtime `NullPolicy` at startup, so a new null-handling built-in cannot be
/// added to one table and forgotten in the other.
enum class NullBehavior : std::uint8_t {
    /// Present exactly when every argument is present: a null argument yields a
    /// null result. What arithmetic and the math built-ins do, and the default.
    Propagates,
    /// Present when *any* argument is present. `coalesce(a, ..., z)` takes the
    /// first argument that has a value, and `fill_null(x, v)` is the two-
    /// argument spelling of the same rule.
    Absorbs,
    /// May be null however present its arguments are -- `null_if_nan(x)` turns
    /// a perfectly present NaN into a null, which is the point of it.
    Introduces,
};

enum class AnswerRequirement : std::uint8_t { None, OneValue, SeveralValues, RowAtOffset };

/// How an ordered transform reads poison within one group.
enum class OrderedPoison : std::uint8_t { Collect, Shift, Cumulative, Fill };

/// Metadata required by IR lowering and planning. Keep classification here,
/// rather than scattering function-name lists through those passes. Runtime
/// entries still carry their executable implementation in `BuiltinFn`.
///
/// A future plugin function registry should expose this same metadata to the
/// lowering context. Unknown functions are deliberately unclassified: planning
/// must not assume that arbitrary plugin code is row-local, deterministic, or
/// safe to duplicate.
///
/// `kind` has no default member initializer, deliberately: every entry in the
/// classification table below sets it explicitly via designated-initializer
/// syntax, and a default would let a future entry silently omit it (see the
/// rationale on `JoinExpect` in node.hpp for the concrete bug that pattern
/// caused elsewhere).
// NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
struct BuiltinFunctionInfo {
    FnKind kind;
    /// Only meaningful for `kind == Scalar`; see `NullBehavior`.
    NullBehavior null_behavior = NullBehavior::Propagates;
    bool rolling = false;
    /// True if the function's result at row i depends on rows other than i —
    /// it reads neighbours (lag/lead/rolling), accumulates along the row order
    /// (cumsum/cumprod), or propagates through it (fill_forward/fill_backward).
    /// Such a function is only meaningful when the rows are in a meaningful
    /// order, which is what `check_row_order` (runtime/update.cpp) enforces.
    bool order_dependent = false;
    /// True for an aggregate whose result depends on the order its rows
    /// arrive in (`first`, `last`, `ewma`), not only on which rows they are.
    /// Not `order_dependent`: it reads its group or table whole, so it needs
    /// no row order to be meaningful, but reordering its rows changes it.
    bool reads_in_order = false;
    /// OneValue and SeveralValues accept a fallback on a null result.
    /// RowAtOffset distinguishes missing rows from null source cells.
    AnswerRequirement answer = AnswerRequirement::None;
    OrderedPoison ordered_poison = OrderedPoison::Collect;
    /// Only meaningful for `kind == Generator`: the column depends on nothing but
    /// the arguments and the number of rows (`seq`, `rep`), so a second
    /// evaluation gives it again. `rand_*` draws from the shared stream.
    bool repeatable = false;
};

/// A conversion fallback applies only to failed conversions of present values.
/// Whether `callee` takes a list: `index_in(value, list)` and
/// `__ibex_list_get(list, index)`. The second is for frontends: what the
/// language itself has for the values of a list is left to list columns.
[[nodiscard]] inline auto takes_list(std::string_view callee) -> bool {
    return callee == "index_in" || callee == "__ibex_list_get";
}

/// The list of such a call, or null for any other. Its other argument is
/// `args[1 - at]` with `at` the place of the list, 1 for `index_in`.
[[nodiscard]] inline auto list_argument(const CallExpr& call) -> const ValueList* {
    if (!takes_list(call.callee) || call.args.size() != 2) {
        return nullptr;
    }
    const auto& arg = call.args[call.callee == "index_in" ? 1 : 0];
    const auto* literal = arg == nullptr ? nullptr : std::get_if<Literal>(&arg->node);
    const auto* list = literal == nullptr ? nullptr : std::get_if<ValueListPtr>(&literal->value);
    return list == nullptr ? nullptr : list->get();
}

[[nodiscard]] inline auto cast_default(const CallExpr& call) -> const Expr* {
    if (call.callee.starts_with("__ibex_try_") && call.named_args.size() == 1 &&
        call.named_args.front().name == "default") {
        return call.named_args.front().value.get();
    }
    return nullptr;
}

/// Returns metadata for a built-in function, or nullptr for an unknown name.
[[nodiscard]] auto builtin_function_info(std::string_view name) -> const BuiltinFunctionInfo*;

/// True for built-in rolling transforms. This is deliberately metadata-driven:
/// lowering uses it only to parse the rolling window argument syntax.
[[nodiscard]] auto is_rolling_func(std::string_view name) -> bool;

/// How many columns a rolling function reads, its first arguments: two for the
/// paired ones (`rolling_corr(x, y)`), none for `rolling_count()`.
[[nodiscard]] auto rolling_column_count(std::string_view name) -> std::size_t;

/// True for built-in aggregate functions.
[[nodiscard]] auto is_aggregate_func(std::string_view name) -> bool;

/// True when `expr` holds an aggregate call (`sum`, `mean`, ...).
[[nodiscard]] auto contains_aggregate_call(const Expr& expr) -> bool;
/// Whether `expr` holds a `rank`, at its top or below.
[[nodiscard]] auto contains_rank(const Expr& expr) -> bool;

/// True for built-ins whose result depends on the row order (see
/// BuiltinFunctionInfo::order_dependent).
[[nodiscard]] auto is_order_dependent_func(std::string_view name) -> bool;

/// Returns the name of the first order-dependent call found anywhere in
/// `expr`, or empty if there is none. Used to name the offending function in
/// the row-order diagnostic.
[[nodiscard]] auto find_order_dependent_call(const Expr& expr) -> std::string;

/// A rolling call in `expr` over a duration, of its own or, `in_window`, of the
/// `window` clause around it. Empty when there is none.
[[nodiscard]] auto find_duration_window_call(const Expr& expr, bool in_window) -> std::string;

/// The null behaviour of a *row-local* built-in, or `nullopt` when the name is
/// not one: an unknown callee (a plugin, about which nothing is assumed) or a
/// function whose kind rules the question out. `nullopt` means "no claim",
/// which every caller must treat as the conservative answer.
[[nodiscard]] auto scalar_null_behavior(std::string_view name) -> std::optional<NullBehavior>;

/// Whether an integer division (`%`, `floordiv`, `floormod`) by `divisor` can
/// never meet a zero divisor, which makes the row null (SPEC.md §3, Arithmetic Type Rules), from
/// the divisor's shape alone: a non-zero integer literal, or a float literal
/// (a float `%` is `fmod`, never null). Anything else may be 0 somewhere.
[[nodiscard]] auto divisor_never_zero(const Expr& divisor) -> bool;

/// True for `panic("message")` as the parser builds it: a call of `panic`
/// with one String literal argument.
[[nodiscard]] auto is_panic_call(const Expr& expr) -> bool;

/// The message of a `panic` call; empty when `expr` is not one.
[[nodiscard]] auto panic_message(const Expr& expr) -> std::string;

/// True if a `panic` appears anywhere in `expr`.
[[nodiscard]] auto contains_panic(const Expr& expr) -> bool;

/// Classify a known built-in by name. Unknown names have no classification.
/// The runtime builtin registry (builtins() in src/runtime/expr.cpp) checks at
/// construction that this table agrees with every entry's execution payload.
[[nodiscard]] auto fn_kind(std::string_view name) -> std::optional<FnKind>;

/// Structural equality: the same node kinds, operators, names and literals
/// throughout. A `rank` compares unequal to everything, itself included, so
/// a caller that merges equal expressions never merges one.
[[nodiscard]] auto expr_equal(const Expr& a, const Expr& b) -> bool;

/// True if every call in `expr` is `Scalar`-kind (no Transform, Generator, or
/// Aggregate) and there is no `RankExpr`. Such a field may be evaluated on just
/// a subset of rows (gather/scatter) — used by the guarded `where … update`.
/// `evaluation_needs(expr).row_local()` (expression_staging.hpp).
[[nodiscard]] auto is_subset_evaluable_expr(const Expr& expr) -> bool;

/// True if `expr` may be evaluated for several groups concurrently.
///
/// Permits Scalar, Transform and Aggregate calls — a grouped windowed update
/// runs each group over its own slice, so a rolling or aggregate call sees only
/// that group either way. Two things are refused:
///
/// - **An unknown callee**, i.e. an extern/plugin function. They are left
///   unclassified on purpose (see `BuiltinFunctionInfo`) so planning cannot
///   assume they are deterministic or safe to duplicate, and the runtime's rule
///   is that a plugin runs on the thread of the query that called it.
/// - **`Generator`** (`rand_*`), which draws from one shared RNG stream.
///   Running groups concurrently would reorder the draws and change the answer
///   rather than just the timing — the failure a value test would catch only by
///   luck.
///
/// `RankExpr` is refused too. Per-group rank would in fact be safe, but the
/// standing rule for this work is that anything unproven defaults to unsafe.
[[nodiscard]] auto is_group_parallel_safe_expr(const Expr& expr) -> bool;

/// True if, under an *aligned* window clause, every row's value depends only on
/// rows in its own window bucket.
///
/// This is what licenses splitting one group's rows at bucket boundaries and
/// evaluating the pieces independently — the split needs no halo because no
/// call reaches across the cut. Permits only Scalar calls (row-local) and the
/// rolling family without a per-call window override (bounded below by
/// `bucket_start`). Everything else — `lag`, `diff`, `cumsum`, a bare
/// Aggregate, an extern — is refused, because it reads across buckets.
///
/// Only meaningful for `aligned`: a trailing window spans `(t - dur, t]`, which
/// straddles any boundary we might pick.
[[nodiscard]] auto is_bucket_local_window_expr(const Expr& expr) -> bool;

/// How far back a windowed expression can reach from any one row.
///
/// The two limits are independent because the two window kinds are: a duration
/// window reaches `nanos` back in TIME, a count window reaches `rows` back in
/// ROWS, and an expression carrying both must satisfy each. Zero on both means
/// row-local.
struct WindowLookback {
    std::int64_t nanos = 0;
    std::size_t rows = 0;
};

/// The furthest back `expr` can read under a `window <clause_nanos>` clause, or
/// `nullopt` when some call inside it can read arbitrarily far back.
///
/// This is the halo contract for cutting one group into independently evaluated
/// pieces: give a piece every row within this bound before its first row, and
/// its results are identical to the whole group's. It is the general form of
/// `is_bucket_local_window_expr`, which is the same admission set specialised to
/// the case where an aligned cut makes the bound zero.
///
/// The admitted set is deliberately the same one: Scalar calls and
/// `window_start`/`window_end` (lookback zero), and the rolling family (bounded
/// by its own `__window_n`/`__window_ns`, else by the clause). `cumsum`, a bare
/// Aggregate, and an unknown extern reach back to the group's first row and are
/// refused. `lag`/`lead`/`diff` are refused too, though a backward-only `lag`
/// has an obvious row bound — `lead` reads FORWARD, which this halo, being a
/// prefix, does not supply, and admitting one of the pair without the other buys
/// little for the confusion it costs.
[[nodiscard]] auto expr_window_lookback(const Expr& expr, std::int64_t clause_nanos)
    -> std::optional<WindowLookback>;

/// Collects the set of column names referenced anywhere inside `expr` into `out`.
void collect_expr_column_refs(const Expr& expr, robin_hood::unordered_set<std::string>& out);

/// The longest chain of one logical operator that is built associated to the
/// left. A longer one, such as a list of values to match, becomes a balanced
/// tree, which code that recurses over it can walk without running out of stack.
inline constexpr std::size_t kMaxLinearLogicalChain = 64;

/// `parts`, at least one, joined in their order by `op`: And or Or.
[[nodiscard]] auto logical_chain(LogicalOp op, std::vector<Expr> parts) -> Expr;

}  // namespace ibex::ir
