// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// filter.cpp — vectorized predicate evaluation and filtering: typed
// arithmetic/comparison kernels, fused arith+compare and pair-compare
// dispatch, eval_value_vec / compute_mask (3VL nulls), and the
// filter_table / filter+project / filter+limit entry points.
// Split out of interpreter.cpp; shared declarations live in interpreter_internal.hpp.

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/morsel.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/safe_arith.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <expected>
#include <functional>
#include <limits>
#include <numeric>
#include <optional>
#include <robin_hood.h>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "bound_filter.hpp"
#include "decimal_ops.hpp"
#include "interpreter_internal.hpp"
#include "kernel_gather.hpp"
#include "kernel_types.hpp"
#include "runtime_internal.hpp"
#include "sorted_filter_range.hpp"

namespace ibex::runtime {

// ─── Vectorized filter ────────────────────────────────────────────────────────
//
// Instead of evaluating the predicate tree once per row (N × tree-depth
// variant dispatches), we:
//   1. compute_mask()  — walk the tree once, producing a uint8_t[N] mask via
//                        tight typed loops the compiler can auto-vectorize.
//   2. gather()        — a single pass over each column, copying only the rows
//                        where mask[i] != 0.
//
// For the common column-vs-literal case (e.g. price > 500.0) the literal is
// held as a scalar — no broadcast allocation, just a hoisted constant in the
// comparison loop.

// Column result: either a pointer into the table (zero-copy) or an owned computed column,
// plus optional validity tracking for null propagation.
auto merge_validity(const ValidityBitmap* a, std::size_t a_off, const ValidityBitmap* b,
                    std::size_t b_off, std::size_t n) -> std::optional<ValidityBitmap> {
    if (!a && !b)
        return std::nullopt;
    // Whole-width, unshifted operands keep the cheap paths: a shared copy of
    // one side, or an owned copy ANDed word for word. A non-zero offset, or a
    // range shorter than its source (whose copy would be the source's length,
    // not `n`), reads through the word-wise slice instead.
    const bool exact_width = (a == nullptr || a->size() == n) && (b == nullptr || b->size() == n);
    if (a_off == 0 && b_off == 0 && exact_width) {
        if (!a)
            return ValidityBitmap(*b);
        if (!b || a == b)
            return ValidityBitmap(*a);
    }
    if (!a)
        return slice_validity_bits(*b, b_off, n);
    ValidityBitmap out = (a_off == 0 && a->size() == n && !a->is_external())
                             ? ValidityBitmap(*a)
                             : slice_validity_bits(*a, a_off, n);
    if (b != nullptr && (a != b || a_off != b_off)) {
        and_validity_bits(out, *b, b_off, n);
    }
    return out;
}

namespace {

/// The rows of `values[0, n)` that are not 0, as a validity bitmap; nullopt
/// when none is 0. A branch-free scan first, so a divisor without zeros costs
/// one vectorized pass; the bitmap is then built a word at a time.
template <typename T>
auto nonzero_rows(const T* values, std::size_t n) -> std::optional<ValidityBitmap> {
    std::uint8_t any_zero = 0;
    for (std::size_t row = 0; row < n; ++row) {
        any_zero |= static_cast<std::uint8_t>(values[row] == 0);
    }
    if (any_zero == 0) {
        return std::nullopt;
    }
    ValidityBitmap bitmap(n, true);
    auto* words = bitmap.words_data();
    for (std::size_t base = 0; base < n; base += 64) {
        const std::size_t count = std::min<std::size_t>(64, n - base);
        std::uint64_t word = 0;
        for (std::size_t bit = 0; bit < count; ++bit) {
            word |= static_cast<std::uint64_t>(values[base + bit] != 0) << bit;
        }
        words[base / 64] = word;
    }
    return bitmap;
}

/// Integer `x % 0` has no value: it is null (SPEC.md §3, Arithmetic Type Rules), as in Polars.
/// Clears, in `validity` (dense, `n` rows), every row where `divisor` (read
/// from `divisor_off`) is 0, when the division is an integer one
/// (`integer_result`): a float `%` is `fmod`, whose zero divisor gives NaN.
void clear_zero_divisors(std::optional<ValidityBitmap>& validity, bool integer_result,
                         const ColumnValue& divisor, std::size_t divisor_off, std::size_t n) {
    const auto* ints = std::get_if<Column<std::int64_t>>(&divisor);
    if (!integer_result || ints == nullptr) {
        return;
    }
    auto nonzero = ::ibex::runtime::nonzero_rows(*ints, divisor_off, n);
    if (!nonzero.has_value()) {
        return;
    }
    if (!validity.has_value()) {
        validity = std::move(nonzero);
        return;
    }
    validity = merge_validity(&*validity, 0, &*nonzero, 0, n);
}

/// The type of `expr`'s value, read from its shape and its inputs' types
/// without evaluating it: literals, columns, scalar bindings, arithmetic and
/// built-in calls (through each built-in's `infer`). nullopt when the shape
/// does not say (an extern call, a column of another type).
// NOLINTNEXTLINE(misc-no-recursion)
auto shape_type(const ir::Expr& expr, const PredicateInput& input, const ScalarRegistry* scalars)
    -> std::optional<ExprType> {
    const auto of_value = [](const auto& value) -> std::optional<ExprType> {
        if (std::holds_alternative<std::int64_t>(value)) {
            return ExprType::Int;
        }
        if (std::holds_alternative<double>(value)) {
            return ExprType::Double;
        }
        if (std::holds_alternative<bool>(value)) {
            return ExprType::Bool;
        }
        return std::nullopt;
    };
    if (const auto* literal = std::get_if<ir::Literal>(&expr.node)) {
        return of_value(literal->value);
    }
    if (const auto* ref = std::get_if<ir::ColumnRef>(&expr.node)) {
        if (ref->lexical) {
            if (scalars == nullptr) {
                return std::nullopt;
            }
            const auto it = scalars->find(ref->name);
            return it == scalars->end() ? std::nullopt : of_value(it->second);
        }
        const auto* entry = input.find(ref->name);
        if (entry == nullptr) {
            return std::nullopt;
        }
        if (std::holds_alternative<Column<std::int64_t>>(*entry->column)) {
            return ExprType::Int;
        }
        if (std::holds_alternative<Column<double>>(*entry->column)) {
            return ExprType::Double;
        }
        if (std::holds_alternative<Column<bool>>(*entry->column)) {
            return ExprType::Bool;
        }
        return std::nullopt;
    }
    if (const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node)) {
        if (bin->op == ir::ArithmeticOp::Div) {
            return ExprType::Double;  // `/` is a float division
        }
        const auto left = shape_type(*bin->left, input, scalars);
        const auto right = shape_type(*bin->right, input, scalars);
        if (left == ExprType::Double || right == ExprType::Double) {
            return ExprType::Double;
        }
        if (left == ExprType::Int && right == ExprType::Int) {
            return ExprType::Int;
        }
        return std::nullopt;
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        const auto* fn = find_builtin(call->callee);
        if (fn == nullptr || fn->infer == nullptr) {
            return std::nullopt;
        }
        std::vector<ExprType> args;
        args.reserve(call->args.size());
        for (const auto& arg : call->args) {
            const auto type = arg != nullptr ? shape_type(*arg, input, scalars) : std::nullopt;
            if (!type.has_value()) {
                return std::nullopt;
            }
            args.push_back(*type);
        }
        if (auto type = fn->infer(call->callee, args); type.has_value()) {
            return *type;
        }
    }
    return std::nullopt;
}

}  // namespace

auto nonzero_rows(const Column<std::int64_t>& divisor, std::size_t offset, std::size_t n)
    -> std::optional<ValidityBitmap> {
    const IntegerView values = divisor.integer_view() + offset;
    if (const auto* wide = values.wide_data()) {
        return nonzero_rows(wide, n);
    }
    return nonzero_rows(static_cast<const std::int32_t*>(values.physical_data()), n);
}

// Collect the merged validity bitmap for all column refs in an ir::Expr.
// Returns nullopt if no referenced column has a validity bitmap. An integer
// `%` adds the rows its divisor is 0 in (`clear_zero_divisors`).
auto collect_expr_validity(const ir::Expr& expr, const PredicateInput& input, RowRange rows,
                           const ScalarRegistry* scalars, ZeroDivisorSearch search)
    -> std::optional<ValidityBitmap> {
    std::optional<ValidityBitmap> result;
    // `result` is already dense (offset 0); each newly merged table bitmap is
    // read from the range's start.
    auto merge_in = [&](const ValidityBitmap* v) {
        if (!v)
            return;
        result = merge_validity(result ? &*result : nullptr, 0, v, rows.begin, rows.count);
    };
    // `lag(col, k)` / `lead(col, k)` with a literal offset, as the numeric tree
    // plans it: row r is valid when its source row r -/+ k is in the table and
    // valid there. Any other shape is left to the generic walk.
    auto merge_shifted = [&](const ir::CallExpr& call) -> bool {
        if ((call.callee != "lag" && call.callee != "lead") || call.args.size() != 2 ||
            !call.named_args.empty()) {
            return false;
        }
        const auto* ref = std::get_if<ir::ColumnRef>(&call.args[0]->node);
        const auto* literal = std::get_if<ir::Literal>(&call.args[1]->node);
        const auto* offset =
            literal != nullptr ? std::get_if<std::int64_t>(&literal->value) : nullptr;
        if (ref == nullptr || ref->lexical || offset == nullptr || *offset < 0) {
            return false;
        }
        const auto* entry = input.find(ref->name);
        if (entry == nullptr) {
            return false;
        }
        const auto table_rows = static_cast<std::int64_t>(input.rows());
        const std::int64_t shift = call.callee == "lag" ? -*offset : *offset;
        const std::int64_t first = static_cast<std::int64_t>(rows.begin) + shift;
        const auto count = static_cast<std::int64_t>(rows.count);
        const ValidityBitmap* source = entry->validity ? &*entry->validity : nullptr;
        if (source == nullptr && first >= 0 && first + count <= table_rows) {
            return true;  // every source row exists and none is null
        }
        // Range rows whose source row exists: [lo, hi).
        const std::int64_t lo = std::clamp<std::int64_t>(-first, 0, count);
        const std::int64_t hi = std::clamp<std::int64_t>(table_rows - first, lo, count);
        ValidityBitmap shifted(rows.count, true);
        for (std::int64_t i = 0; i < lo; ++i) {
            shifted.set(static_cast<std::size_t>(i), false);
        }
        for (std::int64_t i = hi; i < count; ++i) {
            shifted.set(static_cast<std::size_t>(i), false);
        }
        if (source != nullptr) {
            for (std::int64_t i = lo; i < hi; ++i) {
                if (!(*source)[static_cast<std::size_t>(first + i)]) {
                    shifted.set(static_cast<std::size_t>(i), false);
                }
            }
        }
        result = merge_validity(result ? &*result : nullptr, 0, &shifted, 0, rows.count);
        return true;
    };
    // An operand of a `%` over the range. A chunk has no table, and a call
    // needs one (`eval_value_vec`), so for a chunk the columns the operand
    // reads are shared into a transient one; nothing is copied.
    auto eval_operand = [&](const ir::Expr& operand) -> std::expected<ColResult, std::string> {
        if (input.table() != nullptr) {
            return eval_value_vec(operand, input, scalars, rows);
        }
        std::vector<ir::ColumnRef> refs;
        ir::collect_expr_columns(operand, refs);
        Table transient;
        for (const auto& ref : refs) {
            if (ref.lexical || transient.find_entry(ref.name) != nullptr) {
                continue;
            }
            if (const auto* entry = input.find(ref.name)) {
                transient.add_column_from(ref.name, *entry);
            }
        }
        if (transient.columns.empty()) {
            return eval_value_vec(operand, input, scalars, rows);
        }
        return eval_value_vec(operand, PredicateInput(transient), scalars, rows);
    };
    // A `%` whose divisor may be 0: where the divisor is 0 its kernel computed
    // a placeholder; the row is null. Whether it is an integer division comes
    // from the operands' types (`shape_type`), and the divisor is read
    // where it already is (a column, a literal, a scalar binding); only a
    // computed divisor, or an operand whose type the shape does not give, is
    // evaluated over the range. That evaluation repeats work the kernel did,
    // so it is the last resort: it doubled the cost of `(a * 3 + b) % (b + 1)`.
    auto merge_nonzero = [&](std::optional<ValidityBitmap> nonzero) {
        if (nonzero.has_value()) {
            result = merge_validity(result ? &*result : nullptr, 0, &*nonzero, 0, rows.count);
        }
    };
    // The rows where an integer division's `divisor` is 0, made null.
    auto merge_divisor_zeros = [&](const ir::Expr& divisor) {
        if (shape_type(divisor, input, scalars) == ExprType::Double) {
            return;
        }
        const auto all_null = [&] { merge_nonzero(ValidityBitmap(rows.count, false)); };
        if (const auto* literal = std::get_if<ir::Literal>(&divisor.node)) {
            if (const auto* value = std::get_if<std::int64_t>(&literal->value);
                value && *value == 0) {
                all_null();
            }
            return;
        }
        if (const auto* ref = std::get_if<ir::ColumnRef>(&divisor.node)) {
            if (ref->lexical && scalars != nullptr) {
                if (const auto it = scalars->find(ref->name); it != scalars->end()) {
                    if (const auto* value = std::get_if<std::int64_t>(&it->second);
                        value && *value == 0) {
                        all_null();
                    }
                    return;
                }
            } else if (const auto* entry = !ref->lexical ? input.find(ref->name) : nullptr) {
                if (const auto* ints = std::get_if<Column<std::int64_t>>(entry->column.get())) {
                    merge_nonzero(nonzero_rows(*ints, rows.begin, rows.count));
                    return;
                }
            }
        }
        auto evaluated = eval_operand(divisor);
        if (!evaluated.has_value()) {
            return;
        }
        std::optional<ValidityBitmap> zeros;
        clear_zero_divisors(zeros, true, deref_col(*evaluated), evaluated->offset, rows.count);
        merge_nonzero(std::move(zeros));
    };
    auto merge_zero_divisors = [&](const ir::BinaryExpr& node) {
        // A float operand makes it `fmod`, never null.
        auto dividend = shape_type(*node.left, input, scalars);
        if (!dividend.has_value()) {
            auto lhs = eval_operand(*node.left);
            if (lhs.has_value()) {
                dividend = std::holds_alternative<Column<std::int64_t>>(deref_col(*lhs))
                               ? ExprType::Int
                               : ExprType::Double;
            }
        }
        // Neither its shape nor an evaluation over the range gives the
        // dividend's type (an extern call): take it as an integer, so a zero
        // divisor's row is null rather than the kernel's placeholder 0. That
        // is wrong only for a float dividend, whose `fmod` would give NaN.
        if (dividend.has_value() && *dividend != ExprType::Int) {
            return;
        }
        merge_divisor_zeros(*node.right);
    };
    std::function<void(const ir::Expr&)> walk = [&](const ir::Expr& e) {
        std::visit(
            [&](const auto& node) {
                using T = std::decay_t<decltype(node)>;
                if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                    if (node.lexical) {
                        return;  // `^name`: a scalar binding, never null
                    }
                    if (const auto* entry = input.find(node.name);
                        entry != nullptr && entry->validity.has_value()) {
                        merge_in(&*entry->validity);
                    }
                } else if constexpr (std::is_same_v<T, ir::BinaryExpr>) {
                    walk(*node.left);
                    walk(*node.right);
                    if (search.remainder && node.op == ir::ArithmeticOp::Mod &&
                        !ir::divisor_never_zero(*node.right)) {
                        merge_zero_divisors(node);
                    }
                } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                    if (merge_shifted(node)) {
                        return;
                    }
                    for (const auto& arg : node.args)
                        walk(*arg);
                    // Int64 only, and null where the divisor is 0, as `%`.
                    if (search.floor && (node.callee == "floordiv" || node.callee == "floormod") &&
                        node.args.size() == 2 && node.args[1] != nullptr &&
                        !ir::divisor_never_zero(*node.args[1])) {
                        merge_divisor_zeros(*node.args[1]);
                    }
                }
                // ir::Literal — no column refs
            },
            e.node);
    };
    walk(expr);
    return result;
}

namespace {

// Flip a comparison operator (swap lhs and rhs).
auto flip_cmp(ir::CompareOp op) -> ir::CompareOp {
    switch (op) {
        case ir::CompareOp::Lt:
            return ir::CompareOp::Gt;
        case ir::CompareOp::Le:
            return ir::CompareOp::Ge;
        case ir::CompareOp::Gt:
            return ir::CompareOp::Lt;
        case ir::CompareOp::Ge:
            return ir::CompareOp::Le;
        default:
            return op;  // Eq, Ne are symmetric
    }
}

}  // namespace

// Element-wise arithmetic: result type = common_type<L, R>.
namespace {

template <typename L, typename R>

auto arith_into(ir::ArithmeticOp op, const L* __restrict lp, const R* __restrict rp,
                std::common_type_t<L, R>* __restrict dp, std::size_t n) -> void {
    using Out = std::common_type_t<L, R>;
    switch (op) {
        case ir::ArithmeticOp::Add:
            for (std::size_t i = 0; i < n; ++i)
                dp[i] = static_cast<Out>(lp[i]) + static_cast<Out>(rp[i]);
            break;
        case ir::ArithmeticOp::Sub:
            for (std::size_t i = 0; i < n; ++i)
                dp[i] = static_cast<Out>(lp[i]) - static_cast<Out>(rp[i]);
            break;
        case ir::ArithmeticOp::Mul:
            for (std::size_t i = 0; i < n; ++i)
                dp[i] = static_cast<Out>(lp[i]) * static_cast<Out>(rp[i]);
            break;
        case ir::ArithmeticOp::Div:
            if constexpr (std::is_integral_v<Out>)
                for (std::size_t i = 0; i < n; ++i)
                    dp[i] = safe_idiv<Out>(static_cast<Out>(lp[i]), static_cast<Out>(rp[i]));
            else
                for (std::size_t i = 0; i < n; ++i)
                    dp[i] = static_cast<Out>(lp[i]) / static_cast<Out>(rp[i]);
            break;
        case ir::ArithmeticOp::Mod:
            if constexpr (std::is_integral_v<Out>)
                for (std::size_t i = 0; i < n; ++i)
                    dp[i] = safe_imod<Out>(static_cast<Out>(lp[i]), static_cast<Out>(rp[i]));
            else
                for (std::size_t i = 0; i < n; ++i)
                    dp[i] = std::fmod(static_cast<Out>(lp[i]), static_cast<Out>(rp[i]));
            break;
    }
}

}  // namespace

// Dispatch arith_into over all numeric column-type combinations.
namespace {

/// A Date's days or a Timestamp's nanoseconds.
auto temporal_units(Date& value) -> std::int32_t& {
    return value.days;
}
auto temporal_units(Timestamp& value) -> std::int64_t& {
    return value.nanos;
}

/// `T - T`, `T + Int64`, `Int64 + T` and `T - Int64` for a Date or Timestamp
/// `T`, counting its own units; nullopt for any other operands. Computed
/// unsigned, so that leaving the type's range is unspecified (SPEC 3.1) but
/// not undefined.
template <typename T>
auto arith_temporal_as(ir::ArithmeticOp op, const ColumnValue& lhs, std::size_t lhs_off,
                       const ColumnValue& rhs, std::size_t rhs_off, std::size_t n)
    -> std::optional<ColumnValue> {
    const bool add = op == ir::ArithmeticOp::Add;
    if (!add && op != ir::ArithmeticOp::Sub) {
        return std::nullopt;
    }
    const auto* l_time = std::get_if<Column<T>>(&lhs);
    const auto* r_time = std::get_if<Column<T>>(&rhs);
    if (!add && l_time != nullptr && r_time != nullptr) {
        Column<std::int64_t> out;
        out.resize(n);
        const T* l = l_time->data() + lhs_off;
        const T* r = r_time->data() + rhs_off;
        for (std::size_t i = 0; i < n; ++i) {
            T a = l[i];
            T b = r[i];
            out[i] = static_cast<std::int64_t>(
                static_cast<std::uint64_t>(std::int64_t{temporal_units(a)}) -
                static_cast<std::uint64_t>(std::int64_t{temporal_units(b)}));
        }
        return ColumnValue{std::move(out)};
    }
    const T* base = nullptr;
    const std::int64_t* delta = nullptr;
    ColumnMeta meta;  // a moved timestamp keeps its zone
    const auto* l_int = std::get_if<Column<std::int64_t>>(&lhs);
    const auto* r_int = std::get_if<Column<std::int64_t>>(&rhs);
    if (l_time != nullptr && r_int != nullptr) {
        base = l_time->data() + lhs_off;
        delta = r_int->data() + rhs_off;
        meta = l_time->meta();
    } else if (add && l_int != nullptr && r_time != nullptr) {
        base = r_time->data() + rhs_off;
        delta = l_int->data() + lhs_off;
        meta = r_time->meta();
    } else {
        return std::nullopt;
    }
    Column<T> out;
    out.set_meta(meta);
    out.resize(n);
    T* dst = out.data();
    using Units = std::remove_reference_t<decltype(temporal_units(*dst))>;
    using Wide = std::make_unsigned_t<Units>;
    for (std::size_t i = 0; i < n; ++i) {
        T moved = base[i];
        const auto from = static_cast<Wide>(temporal_units(moved));
        const auto by = static_cast<Wide>(delta[i]);
        temporal_units(moved) = static_cast<Units>(add ? from + by : from - by);
        dst[i] = moved;
    }
    return ColumnValue{std::move(out)};
}

auto arith_temporal(ir::ArithmeticOp op, const ColumnValue& lhs, std::size_t lhs_off,
                    const ColumnValue& rhs, std::size_t rhs_off, std::size_t n)
    -> std::optional<ColumnValue> {
    if (auto dates = arith_temporal_as<Date>(op, lhs, lhs_off, rhs, rhs_off, n)) {
        return dates;
    }
    return arith_temporal_as<Timestamp>(op, lhs, lhs_off, rhs, rhs_off, n);
}

}  // namespace

auto arith_vec(ir::ArithmeticOp op, const ColumnValue& lhs, std::size_t lhs_off,
               const ColumnValue& rhs, std::size_t rhs_off, std::size_t n)
    -> std::expected<ColumnValue, std::string> {
    const ColumnValue* lhs_input = &lhs;
    const ColumnValue* rhs_input = &rhs;
    ColumnValue left_storage;
    ColumnValue right_storage;
    if (const auto* col = std::get_if<Column<std::int64_t>>(&lhs); col && col->is_compact_int32()) {
        left_storage = col->widened_int64();
        lhs_input = &left_storage;
    }
    if (const auto* col = std::get_if<Column<std::int64_t>>(&rhs); col && col->is_compact_int32()) {
        right_storage = col->widened_int64();
        rhs_input = &right_storage;
    }
    // int64 × int64 → int64, except `/`: division yields Float64 regardless
    // of operand types — matching type inference and the fused numeric and
    // per-row paths (`20/0` → inf, not safe_idiv's 0). Only `%` stays
    // integral. Previously this truncated, so `sum(x*x)/sum(x)` in an
    // aggregate-broadcast field and `coalesce(a,b)/b` in a vectorized field
    // disagreed with plain `a/b`.
    if (const auto* l = std::get_if<Column<std::int64_t>>(lhs_input)) {
        if (const auto* r = std::get_if<Column<std::int64_t>>(rhs_input)) {
            if (op == ir::ArithmeticOp::Div) {
                Column<double> out;
                out.resize(n);
                double* __restrict dp = out.data();
                const std::int64_t* __restrict lp = l->data() + lhs_off;
                const std::int64_t* __restrict rp = r->data() + rhs_off;
                for (std::size_t i = 0; i < n; ++i) {
                    dp[i] = static_cast<double>(lp[i]) / static_cast<double>(rp[i]);
                }
                return ColumnValue{std::move(out)};
            }
            Column<std::int64_t> out;
            out.resize(n);
            arith_into(op, l->data() + lhs_off, r->data() + rhs_off, out.data(), n);
            return ColumnValue{std::move(out)};
        }
        if (const auto* r = std::get_if<Column<double>>(rhs_input)) {  // int64 × double → double
            Column<double> out;
            out.resize(n);
            arith_into(op, l->data() + lhs_off, r->data() + rhs_off, out.data(), n);
            return ColumnValue{std::move(out)};
        }
    }
    if (const auto* l = std::get_if<Column<double>>(lhs_input)) {
        if (const auto* r =
                std::get_if<Column<std::int64_t>>(rhs_input)) {  // double × int64 → double
            Column<double> out;
            out.resize(n);
            arith_into(op, l->data() + lhs_off, r->data() + rhs_off, out.data(), n);
            return ColumnValue{std::move(out)};
        }
        if (const auto* r = std::get_if<Column<double>>(rhs_input)) {  // double × double → double
            Column<double> out;
            out.resize(n);
            arith_into(op, l->data() + lhs_off, r->data() + rhs_off, out.data(), n);
            return ColumnValue{std::move(out)};
        }
    }
    if (auto temporal = arith_temporal(op, *lhs_input, lhs_off, *rhs_input, rhs_off, n)) {
        return std::move(*temporal);
    }
    const auto is_temporal = [](const ColumnValue& column) {
        return std::holds_alternative<Column<Date>>(column) ||
               std::holds_alternative<Column<Timestamp>>(column);
    };
    if (is_temporal(lhs) || is_temporal(rhs)) {
        return std::unexpected("filter: " + std::string(kTemporalArithmeticError));
    }
    if (std::holds_alternative<Column<bool>>(lhs) || std::holds_alternative<Column<bool>>(rhs)) {
        return std::unexpected(
            "filter: Bool arithmetic not supported; convert explicitly with Int64(x)");
    }
    return std::unexpected("filter: arithmetic on string column");
}

// Element-wise comparison between a column and a scalar literal.
// The scalar is hoisted out of the loop — no broadcast allocation.
namespace {

template <typename ColT, typename LitT>

auto cmp_col_scalar_into(ir::CompareOp op, ColT cp, LitT rv, uint8_t* __restrict mp, std::size_t n)
    -> void {
    using Common = std::common_type_t<std::remove_cvref_t<decltype(cp[0])>, LitT>;
    const auto crv = static_cast<Common>(rv);
    switch (op) {
        case ir::CompareOp::Eq:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(cp[i]) == crv;
            break;
        case ir::CompareOp::Ne:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(cp[i]) != crv;
            break;
        case ir::CompareOp::Lt:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(cp[i]) < crv;
            break;
        case ir::CompareOp::Le:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(cp[i]) <= crv;
            break;
        case ir::CompareOp::Gt:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(cp[i]) > crv;
            break;
        case ir::CompareOp::Ge:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(cp[i]) >= crv;
            break;
        case ir::CompareOp::In:
            break;  // `membership`
    }
}

// cmp_col_scalar_into over a projection of each element: a Date's days or a
// Timestamp's nanos, widened to the literal's type where it differs. One loop
// per operator, not a `switch (op)` per row, so the loop stays vectorizable
// however the caller gets inlined (see compare_vec's Date branch, 64dc786b).
template <typename ColT, typename LitT, typename Proj>
auto cmp_col_scalar_proj_into(ir::CompareOp op, const ColT* __restrict cp, Proj proj, LitT rv,
                              uint8_t* __restrict mp, std::size_t n) -> void {
    switch (op) {
        case ir::CompareOp::Eq:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = proj(cp[i]) == rv;
            break;
        case ir::CompareOp::Ne:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = proj(cp[i]) != rv;
            break;
        case ir::CompareOp::Lt:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = proj(cp[i]) < rv;
            break;
        case ir::CompareOp::Le:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = proj(cp[i]) <= rv;
            break;
        case ir::CompareOp::Gt:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = proj(cp[i]) > rv;
            break;
        case ir::CompareOp::Ge:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = proj(cp[i]) >= rv;
            break;
        case ir::CompareOp::In:
            break;  // `membership`
    }
}

}  // namespace

namespace {

template <ir::CompareOp Op>

auto cmp_col_scalar_into_double_op(const double* __restrict cp, double rv, uint8_t* __restrict mp,
                                   std::size_t n) -> void {
    if constexpr (Op == ir::CompareOp::Eq) {
        for (std::size_t i = 0; i < n; ++i)
            mp[i] = cp[i] == rv;
    } else if constexpr (Op == ir::CompareOp::Ne) {
        for (std::size_t i = 0; i < n; ++i)
            mp[i] = cp[i] != rv;
    } else if constexpr (Op == ir::CompareOp::Lt) {
        for (std::size_t i = 0; i < n; ++i)
            mp[i] = cp[i] < rv;
    } else if constexpr (Op == ir::CompareOp::Le) {
        for (std::size_t i = 0; i < n; ++i)
            mp[i] = cp[i] <= rv;
    } else if constexpr (Op == ir::CompareOp::Gt) {
        for (std::size_t i = 0; i < n; ++i)
            mp[i] = cp[i] > rv;
    } else if constexpr (Op == ir::CompareOp::Ge) {
        for (std::size_t i = 0; i < n; ++i)
            mp[i] = cp[i] >= rv;
    }
}

auto cmp_col_scalar_into_double(ir::CompareOp op, const double* __restrict cp, double rv,
                                uint8_t* __restrict mp, std::size_t n) -> void {
    switch (op) {
        case ir::CompareOp::Eq:
            cmp_col_scalar_into_double_op<ir::CompareOp::Eq>(cp, rv, mp, n);
            break;
        case ir::CompareOp::Ne:
            cmp_col_scalar_into_double_op<ir::CompareOp::Ne>(cp, rv, mp, n);
            break;
        case ir::CompareOp::Lt:
            cmp_col_scalar_into_double_op<ir::CompareOp::Lt>(cp, rv, mp, n);
            break;
        case ir::CompareOp::Le:
            cmp_col_scalar_into_double_op<ir::CompareOp::Le>(cp, rv, mp, n);
            break;
        case ir::CompareOp::Gt:
            cmp_col_scalar_into_double_op<ir::CompareOp::Gt>(cp, rv, mp, n);
            break;
        case ir::CompareOp::Ge:
            cmp_col_scalar_into_double_op<ir::CompareOp::Ge>(cp, rv, mp, n);
            break;
        case ir::CompareOp::In:
            break;  // `membership`
    }
}

}  // namespace

// Frontend-selected NaN ordering. Dispatch the operator once, outside the
// vector loop. Null propagation remains the same bitmap operation as IEEE.
//
// The terms combine with `|` and `&`, not `||` and `&&`: GCC kept the
// short-circuit as a branch per row (a filter keeping half its rows
// mispredicts every other one) and did not vectorize the loop. Clang made it
// branch-free either way; the Linux wheels are built with GCC.
template <ir::CompareOp Op, typename Left, typename Right>
void nan_high_loop(const Left& left, const Right& right, uint8_t* out, std::size_t n) {
    for (std::size_t i = 0; i < n; ++i) {
        const auto a = static_cast<double>(left(i));
        const auto b = static_cast<double>(right(i));
        const bool an = std::isnan(a);
        const bool bn = std::isnan(b);
        bool keep = false;
        if constexpr (Op == ir::CompareOp::Eq)
            keep = (a == b) | (an & bn);
        if constexpr (Op == ir::CompareOp::Ne)
            keep = (a != b) & !(an & bn);
        if constexpr (Op == ir::CompareOp::Lt)
            keep = (a < b) | (!an & bn);
        if constexpr (Op == ir::CompareOp::Le)
            keep = (a <= b) | bn;
        if constexpr (Op == ir::CompareOp::Gt)
            keep = (a > b) | (an & !bn);
        if constexpr (Op == ir::CompareOp::Ge)
            keep = (a >= b) | an;
        out[i] = static_cast<uint8_t>(keep);
    }
}

template <typename Left, typename Right>
void nan_high_mask(ir::CompareOp op, const Left& left, const Right& right, uint8_t* out,
                   std::size_t n) {
    switch (op) {
        case ir::CompareOp::Eq:
            nan_high_loop<ir::CompareOp::Eq>(left, right, out, n);
            break;
        case ir::CompareOp::Ne:
            nan_high_loop<ir::CompareOp::Ne>(left, right, out, n);
            break;
        case ir::CompareOp::Lt:
            nan_high_loop<ir::CompareOp::Lt>(left, right, out, n);
            break;
        case ir::CompareOp::Le:
            nan_high_loop<ir::CompareOp::Le>(left, right, out, n);
            break;
        case ir::CompareOp::Gt:
            nan_high_loop<ir::CompareOp::Gt>(left, right, out, n);
            break;
        case ir::CompareOp::Ge:
            nan_high_loop<ir::CompareOp::Ge>(left, right, out, n);
            break;
        case ir::CompareOp::In:
            break;  // `membership`
    }
}

// Dispatch column-vs-scalar comparison over all type combinations.
using LitVal = decltype(ir::Literal::value);
namespace {

// `off` is the source offset of `col` and `validity` (a borrowed column under a
// non-whole RowRange); the produced mask is always dense.
// Bool comparisons, with false < true as in SQL and Polars. `Column<bool>` is
// bit-packed, so it cannot go through cmp_into's pointer kernels; `lhs(i)` and
// `rhs(i)` read row i of each side.
template <typename Lhs, typename Rhs>
void cmp_bools(ir::CompareOp op, const Lhs& lhs, const Rhs& rhs, uint8_t* mp, std::size_t n) {
    switch (op) {
        case ir::CompareOp::Eq:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = lhs(i) == rhs(i);
            break;
        case ir::CompareOp::Ne:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = lhs(i) != rhs(i);
            break;
        case ir::CompareOp::Lt:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<int>(lhs(i)) < static_cast<int>(rhs(i));
            break;
        case ir::CompareOp::Le:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<int>(lhs(i)) <= static_cast<int>(rhs(i));
            break;
        case ir::CompareOp::Gt:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<int>(lhs(i)) > static_cast<int>(rhs(i));
            break;
        case ir::CompareOp::Ge:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<int>(lhs(i)) >= static_cast<int>(rhs(i));
            break;
        case ir::CompareOp::In:
            break;  // `membership`
    }
}

auto compare_col_scalar(ir::CompareOp op, const ColumnValue& col, std::size_t off,
                        const LitVal& lit, std::size_t n, const ValidityBitmap* validity = nullptr,
                        ir::FloatComparison policy = ir::FloatComparison::IEEE)
    -> std::expected<Mask, std::string> {
    Mask result;
    result.value.resize(n);
    uint8_t* mp = result.value.data();
    if (std::holds_alternative<NullScalar>(lit)) {
        // Comparing with a typed NULL is null on every row (three-valued).
        std::fill_n(mp, n, uint8_t{0});
        result.valid = std::vector<uint8_t>(n, 0);
        return result;
    }
    if (policy == ir::FloatComparison::NaNsEqualAndGreatest) {
        const auto* d = std::get_if<double>(&lit);
        const auto* integer = std::get_if<std::int64_t>(&lit);
        if (const auto* column = std::get_if<Column<double>>(&col); column && (d || integer)) {
            const double value = d ? *d : static_cast<double>(*integer);
            // A pointer taken once: `operator[]` checks for adopted storage on
            // every row, which GCC cannot hoist past the mask's byte stores.
            const double* values = column->data() + off;
            nan_high_mask(
                op, [values](std::size_t i) { return values[i]; },
                [value](std::size_t) { return value; }, mp, n);
            result.apply_validity(validity, off, n);
            return result;
        }
        if (const auto* column = std::get_if<Column<std::int64_t>>(&col); column && d) {
            nan_high_mask(
                op, [&](std::size_t i) { return (*column)[off + i]; },
                [&](std::size_t) { return *d; }, mp, n);
            result.apply_validity(validity, off, n);
            return result;
        }
    }
    if (const auto* bool_col = std::get_if<Column<bool>>(&col)) {
        const auto* value = std::get_if<bool>(&lit);
        if (value == nullptr) {
            return std::unexpected("filter: a Bool column compares only with a Bool");
        }
        cmp_bools(
            op, [&](std::size_t i) { return (*bool_col)[off + i]; },
            [&](std::size_t) { return *value; }, mp, n);
        result.apply_validity(validity, off, n);
        return result;
    }
    // Decimal: exact across scales, against a decimal, an integer, or a float
    // literal read back from its own text (`price > 10.5` means 10.5).
    if (std::holds_alternative<Column<Decimal>>(col) || std::holds_alternative<DecimalValue>(lit)) {
        std::optional<DecimalValue> rhs;
        if (const auto* d = std::get_if<DecimalValue>(&lit)) {
            rhs = *d;
        } else if (const auto* i = std::get_if<std::int64_t>(&lit)) {
            rhs = DecimalValue{.units = Int128{*i}, .type = decimal::kInt64Type};
        } else if (const auto* f = std::get_if<double>(&lit)) {
            auto v = decimal::literal_from_double(*f);
            if (!v) {
                return std::unexpected("filter: " + v.error());
            }
            rhs = *v;
        }
        if (!rhs.has_value() || !decimal_compare_col_scalar(op, col, off, *rhs, mp, n)) {
            return std::unexpected(
                "filter: Decimal compares only with Decimal, Int64, or a numeric literal");
        }
        result.apply_validity(validity, off, n);
        return result;
    }
    if (const auto* s = std::get_if<std::string>(&lit)) {
        if (const auto* str_col = std::get_if<Column<std::string>>(&col)) {
            switch (op) {
                case ir::CompareOp::Eq:
                    for (std::size_t i = 0; i < n; ++i)
                        mp[i] = std::string_view((*str_col)[off + i]) == *s;
                    break;
                case ir::CompareOp::Ne:
                    for (std::size_t i = 0; i < n; ++i)
                        mp[i] = std::string_view((*str_col)[off + i]) != *s;
                    break;
                case ir::CompareOp::Lt:
                    for (std::size_t i = 0; i < n; ++i)
                        mp[i] = std::string_view((*str_col)[off + i]) < *s;
                    break;
                case ir::CompareOp::Le:
                    for (std::size_t i = 0; i < n; ++i)
                        mp[i] = std::string_view((*str_col)[off + i]) <= *s;
                    break;
                case ir::CompareOp::Gt:
                    for (std::size_t i = 0; i < n; ++i)
                        mp[i] = std::string_view((*str_col)[off + i]) > *s;
                    break;
                case ir::CompareOp::Ge:
                    for (std::size_t i = 0; i < n; ++i)
                        mp[i] = std::string_view((*str_col)[off + i]) >= *s;
                    break;
                case ir::CompareOp::In:
                    break;  // `membership`
            }
            result.apply_validity(validity, off, n);
            return result;
        }
        if (const auto* cat_col = std::get_if<Column<Categorical>>(&col)) {
            if (auto code = cat_col->find_code(*s)) {
                // codes_data(), not codes(): on external (Arrow) codes, codes()
                // copies the whole column into a cache on first use, from
                // whichever morsel gets there first.
                const auto* codes = cat_col->codes_data() + off;
                const auto wanted = *code;
                switch (op) {
                    case ir::CompareOp::Eq:
                        for (std::size_t i = 0; i < n; ++i)
                            mp[i] = codes[i] == wanted;
                        break;
                    case ir::CompareOp::Ne:
                        for (std::size_t i = 0; i < n; ++i)
                            mp[i] = codes[i] != wanted;
                        break;
                    case ir::CompareOp::Lt:
                        for (std::size_t i = 0; i < n; ++i)
                            mp[i] = std::string_view((*cat_col)[off + i]) < *s;
                        break;
                    case ir::CompareOp::Le:
                        for (std::size_t i = 0; i < n; ++i)
                            mp[i] = std::string_view((*cat_col)[off + i]) <= *s;
                        break;
                    case ir::CompareOp::Gt:
                        for (std::size_t i = 0; i < n; ++i)
                            mp[i] = std::string_view((*cat_col)[off + i]) > *s;
                        break;
                    case ir::CompareOp::Ge:
                        for (std::size_t i = 0; i < n; ++i)
                            mp[i] = std::string_view((*cat_col)[off + i]) >= *s;
                        break;
                    case ir::CompareOp::In:
                        break;  // `membership`
                }
                result.apply_validity(validity, off, n);
                return result;
            }
            if (op == ir::CompareOp::Eq || op == ir::CompareOp::Ne) {
                const uint8_t v = (op == ir::CompareOp::Ne) ? 1 : 0;
                std::fill(mp, mp + n, v);
                result.apply_validity(validity, off, n);
                return result;
            }
            for (std::size_t i = 0; i < n; ++i) {
                const std::string_view cv = (*cat_col)[off + i];
                switch (op) {
                    case ir::CompareOp::Lt:
                        mp[i] = cv < *s;
                        break;
                    case ir::CompareOp::Le:
                        mp[i] = cv <= *s;
                        break;
                    case ir::CompareOp::Gt:
                        mp[i] = cv > *s;
                        break;
                    case ir::CompareOp::Ge:
                        mp[i] = cv >= *s;
                        break;
                    default:
                        mp[i] = 0;
                        break;
                }
            }
            result.apply_validity(validity, off, n);
            return result;
        }
        return std::unexpected("filter: cannot compare string and numeric");
    }

    if (const auto* date_value = std::get_if<Date>(&lit)) {
        if (const auto* date_col = std::get_if<Column<Date>>(&col)) {
            cmp_col_scalar_proj_into(
                op, date_col->data() + off, [](Date v) { return v.days; }, date_value->days, mp, n);
            result.apply_validity(validity, off, n);
            return result;
        }
        return std::unexpected("filter: cannot compare date and non-date");
    }

    if (const auto* ts_value = std::get_if<Timestamp>(&lit)) {
        if (const auto* ts_col = std::get_if<Column<Timestamp>>(&col)) {
            cmp_col_scalar_proj_into(
                op, ts_col->data() + off, [](Timestamp v) { return v.nanos; }, ts_value->nanos, mp,
                n);
            result.apply_validity(validity, off, n);
            return result;
        }
        return std::unexpected("filter: cannot compare timestamp and non-timestamp");
    }

    if (const auto* int_col = std::get_if<Column<std::int64_t>>(&col)) {
        // A raw pointer per width, not IntegerView's per-element width test.
        if (const auto* i = std::get_if<std::int64_t>(&lit)) {
            with_physical_values(
                *int_col, [&](const auto* cp) { cmp_col_scalar_into(op, cp + off, *i, mp, n); });
            result.apply_validity(validity, off, n);
            return result;
        }
        if (const auto* d = std::get_if<double>(&lit)) {
            with_physical_values(
                *int_col, [&](const auto* cp) { cmp_col_scalar_into(op, cp + off, *d, mp, n); });
            result.apply_validity(validity, off, n);
            return result;
        }
    }
    if (const auto* dbl_col = std::get_if<Column<double>>(&col)) {
        const double* cp = dbl_col->data() + off;
        if (const auto* i = std::get_if<std::int64_t>(&lit)) {
            cmp_col_scalar_into_double(op, cp, static_cast<double>(*i), mp, n);
            result.apply_validity(validity, off, n);
            return result;
        }
        if (const auto* d = std::get_if<double>(&lit)) {
            cmp_col_scalar_into_double(op, cp, *d, mp, n);
            result.apply_validity(validity, off, n);
            return result;
        }
    }
    if (const auto* date_col = std::get_if<Column<Date>>(&col)) {
        if (const auto* i = std::get_if<std::int64_t>(&lit)) {
            cmp_col_scalar_proj_into(
                op, date_col->data() + off, [](Date v) { return std::int64_t{v.days}; }, *i, mp, n);
            result.apply_validity(validity, off, n);
            return result;
        }
        if (const auto* d = std::get_if<double>(&lit)) {
            cmp_col_scalar_proj_into(
                op, date_col->data() + off, [](Date v) { return static_cast<double>(v.days); }, *d,
                mp, n);
            result.apply_validity(validity, off, n);
            return result;
        }
    }
    if (const auto* ts_col = std::get_if<Column<Timestamp>>(&col)) {
        if (const auto* i = std::get_if<std::int64_t>(&lit)) {
            cmp_col_scalar_proj_into(
                op, ts_col->data() + off, [](Timestamp v) { return v.nanos; }, *i, mp, n);
            result.apply_validity(validity, off, n);
            return result;
        }
        if (const auto* d = std::get_if<double>(&lit)) {
            cmp_col_scalar_proj_into(
                op, ts_col->data() + off, [](Timestamp v) { return static_cast<double>(v.nanos); },
                *d, mp, n);
            result.apply_validity(validity, off, n);
            return result;
        }
    }

    return std::unexpected("filter: cannot compare string and numeric");
}

}  // namespace

// Element-wise comparison between two full columns.
namespace {

template <typename L, typename R>

auto cmp_into(ir::CompareOp op, L lp, R rp, uint8_t* __restrict mp, std::size_t n) -> void {
    using Common = std::common_type_t<std::remove_cvref_t<decltype(lp[0])>,
                                      std::remove_cvref_t<decltype(rp[0])>>;
    switch (op) {
        case ir::CompareOp::Eq:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(lp[i]) == static_cast<Common>(rp[i]);
            break;
        case ir::CompareOp::Ne:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(lp[i]) != static_cast<Common>(rp[i]);
            break;
        case ir::CompareOp::Lt:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(lp[i]) < static_cast<Common>(rp[i]);
            break;
        case ir::CompareOp::Le:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(lp[i]) <= static_cast<Common>(rp[i]);
            break;
        case ir::CompareOp::Gt:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(lp[i]) > static_cast<Common>(rp[i]);
            break;
        case ir::CompareOp::Ge:
            for (std::size_t i = 0; i < n; ++i)
                mp[i] = static_cast<Common>(lp[i]) >= static_cast<Common>(rp[i]);
            break;
        case ir::CompareOp::In:
            break;  // `membership`
    }
}

// Dispatch column-vs-column comparison over all type combinations.
// `lhs_off`/`rhs_off` are the operands' source offsets (and their validity
// bitmaps'); the produced mask is dense.
auto compare_vec(ir::CompareOp op, const ColumnValue& lhs, std::size_t lhs_off,
                 const ColumnValue& rhs, std::size_t rhs_off, std::size_t n,
                 const ValidityBitmap* lv = nullptr, const ValidityBitmap* rv = nullptr,
                 ir::FloatComparison policy = ir::FloatComparison::IEEE)
    -> std::expected<Mask, std::string> {
    Mask result;
    result.value.resize(n);
    uint8_t* mp = result.value.data();
    if (policy == ir::FloatComparison::NaNsEqualAndGreatest) {
        const auto* ld = std::get_if<Column<double>>(&lhs);
        const auto* rd = std::get_if<Column<double>>(&rhs);
        const auto* li = std::get_if<Column<std::int64_t>>(&lhs);
        const auto* ri = std::get_if<Column<std::int64_t>>(&rhs);
        // Double columns are read through a pointer taken once (see
        // compare_col_scalar); an Int64 column may be compact Int32 storage.
        const auto reader = [](const auto& column, std::size_t offset) {
            if constexpr (std::is_same_v<std::decay_t<decltype(column)>, Column<double>>) {
                return [values = column.data() + offset](std::size_t i) { return values[i]; };
            } else {
                return [&column, offset](std::size_t i) { return column[offset + i]; };
            }
        };
        const auto fill = [&](const auto& left, const auto& right) {
            nan_high_mask(op, reader(left, lhs_off), reader(right, rhs_off), mp, n);
        };
        if (ld && rd)
            fill(*ld, *rd);
        else if (ld && ri)
            fill(*ld, *ri);
        else if (li && rd)
            fill(*li, *rd);
        if ((ld && (rd || ri)) || (li && rd)) {
            auto validity = merge_validity(lv, lhs_off, rv, rhs_off, n);
            result.apply_validity(validity ? &*validity : nullptr, 0, n);
            return result;
        }
    }
    if (std::holds_alternative<Column<Decimal>>(lhs) ||
        std::holds_alternative<Column<Decimal>>(rhs)) {
        if (!decimal_compare_columns(op, lhs, lhs_off, rhs, rhs_off, mp, n)) {
            return std::unexpected(
                "cannot compare a Decimal column with a non-Decimal, non-Int64 column; convert "
                "one side explicitly");
        }
        auto merged_v = merge_validity(lv, lhs_off, rv, rhs_off, n);
        result.apply_validity(merged_v ? &*merged_v : nullptr, 0, n);
        return result;
    }
    if (const auto* l = std::get_if<Column<std::int64_t>>(&lhs)) {
        if (const auto* r = std::get_if<Column<std::int64_t>>(&rhs)) {
            // Raw pointers, one width test per side: through IntegerView the
            // per-element width tests kept cmp_into from vectorizing.
            with_physical_values(*l, [&](const auto* lp) {
                with_physical_values(
                    *r, [&](const auto* rp) { cmp_into(op, lp + lhs_off, rp + rhs_off, mp, n); });
            });
            {
                auto merged_v = merge_validity(lv, lhs_off, rv, rhs_off, n);
                result.apply_validity(merged_v ? &*merged_v : nullptr, 0, n);
                return result;
            }
        }
        if (const auto* r = std::get_if<Column<double>>(&rhs)) {
            with_physical_values(*l, [&](const auto* lp) {
                cmp_into(op, lp + lhs_off, r->data() + rhs_off, mp, n);
            });
            {
                auto merged_v = merge_validity(lv, lhs_off, rv, rhs_off, n);
                result.apply_validity(merged_v ? &*merged_v : nullptr, 0, n);
                return result;
            }
        }
    }
    if (const auto* l = std::get_if<Column<double>>(&lhs)) {
        if (const auto* r = std::get_if<Column<double>>(&rhs)) {
            cmp_into(op, value_reader(*l) + lhs_off, value_reader(*r) + rhs_off, mp, n);
            {
                auto merged_v = merge_validity(lv, lhs_off, rv, rhs_off, n);
                result.apply_validity(merged_v ? &*merged_v : nullptr, 0, n);
                return result;
            }
        }
        if (const auto* r = std::get_if<Column<std::int64_t>>(&rhs)) {
            with_physical_values(*r, [&](const auto* rp) {
                cmp_into(op, l->data() + lhs_off, rp + rhs_off, mp, n);
            });
            {
                auto merged_v = merge_validity(lv, lhs_off, rv, rhs_off, n);
                result.apply_validity(merged_v ? &*merged_v : nullptr, 0, n);
                return result;
            }
        }
    }
    // Date and Timestamp go through cmp_into like the numeric types. The
    // per-row `switch (op)` this replaced was only fast while the optimizer
    // hoisted it out of the loop; once compare_vec grew and was inlined into
    // compute_mask it stopped doing so, and the loop went scalar and reloaded
    // both column pointers every row. That cost q04 6% at one core (7a9cdd54).
    // cmp_into's per-op loops and __restrict pointers don't depend on that.
    if (const auto* l = std::get_if<Column<Date>>(&lhs)) {
        if (const auto* r = std::get_if<Column<Date>>(&rhs)) {
            cmp_into(op, value_reader(*l) + lhs_off, value_reader(*r) + rhs_off, mp, n);
            {
                auto merged_v = merge_validity(lv, lhs_off, rv, rhs_off, n);
                result.apply_validity(merged_v ? &*merged_v : nullptr, 0, n);
                return result;
            }
        }
    }
    if (const auto* l = std::get_if<Column<Timestamp>>(&lhs)) {
        if (const auto* r = std::get_if<Column<Timestamp>>(&rhs)) {
            cmp_into(op, value_reader(*l) + lhs_off, value_reader(*r) + rhs_off, mp, n);
            {
                auto merged_v = merge_validity(lv, lhs_off, rv, rhs_off, n);
                result.apply_validity(merged_v ? &*merged_v : nullptr, 0, n);
                return result;
            }
        }
    }
    const auto cmp_string_views = [&](auto&& lcol, auto&& rcol) {
        switch (op) {
            case ir::CompareOp::Eq:
                for (std::size_t i = 0; i < n; ++i)
                    mp[i] =
                        std::string_view(lcol[lhs_off + i]) == std::string_view(rcol[rhs_off + i]);
                break;
            case ir::CompareOp::Ne:
                for (std::size_t i = 0; i < n; ++i)
                    mp[i] =
                        std::string_view(lcol[lhs_off + i]) != std::string_view(rcol[rhs_off + i]);
                break;
            case ir::CompareOp::Lt:
                for (std::size_t i = 0; i < n; ++i)
                    mp[i] =
                        std::string_view(lcol[lhs_off + i]) < std::string_view(rcol[rhs_off + i]);
                break;
            case ir::CompareOp::Le:
                for (std::size_t i = 0; i < n; ++i)
                    mp[i] =
                        std::string_view(lcol[lhs_off + i]) <= std::string_view(rcol[rhs_off + i]);
                break;
            case ir::CompareOp::Gt:
                for (std::size_t i = 0; i < n; ++i)
                    mp[i] =
                        std::string_view(lcol[lhs_off + i]) > std::string_view(rcol[rhs_off + i]);
                break;
            case ir::CompareOp::Ge:
                for (std::size_t i = 0; i < n; ++i)
                    mp[i] =
                        std::string_view(lcol[lhs_off + i]) >= std::string_view(rcol[rhs_off + i]);
                break;
            case ir::CompareOp::In:
                break;  // `membership`
        }
    };
    const auto return_with_validity = [&] -> Mask {
        auto merged_v = merge_validity(lv, lhs_off, rv, rhs_off, n);
        result.apply_validity(merged_v ? &*merged_v : nullptr, 0, n);
        return std::move(result);
    };

    if (const auto* l = std::get_if<Column<std::string>>(&lhs)) {
        if (const auto* r = std::get_if<Column<std::string>>(&rhs)) {
            cmp_string_views(*l, *r);
            return return_with_validity();
        }
        if (const auto* r = std::get_if<Column<Categorical>>(&rhs)) {
            cmp_string_views(*l, *r);
            return return_with_validity();
        }
    }
    if (const auto* l = std::get_if<Column<Categorical>>(&lhs)) {
        if (const auto* r = std::get_if<Column<Categorical>>(&rhs)) {
            if (l->dictionary_identity() == r->dictionary_identity()) {
                // Shared dictionary: compare the codes. Through cmp_into for
                // its __restrict pointers: the byte store into mp
                // may otherwise alias the code arrays and the trip count, and
                // the loops never vectorized.
                cmp_into(op, l->codes_data() + lhs_off, r->codes_data() + rhs_off, mp, n);
                return return_with_validity();
            }
            cmp_string_views(*l, *r);
            return return_with_validity();
        }
        if (const auto* r = std::get_if<Column<std::string>>(&rhs)) {
            cmp_string_views(*l, *r);
            return return_with_validity();
        }
    }
    if (const auto* l = std::get_if<Column<bool>>(&lhs)) {
        if (const auto* r = std::get_if<Column<bool>>(&rhs)) {
            cmp_bools(
                op, [&](std::size_t i) { return (*l)[lhs_off + i]; },
                [&](std::size_t i) { return (*r)[rhs_off + i]; }, mp, n);
            return return_with_validity();
        }
    }
    return std::unexpected("filter: incompatible column types in comparison");
}

enum class NumericSpecKind : std::uint8_t {
    Int64,
    Double,
};

struct NumericCmpSpec {
    NumericSpecKind kind{};
    ir::CompareOp op{};
    const std::int64_t* i64 = nullptr;
    const double* dbl = nullptr;
    bool lit_is_int = false;
    std::int64_t lit_i64 = 0;
    double lit_dbl = 0.0;
};

// `begin` is the evaluated range's first row: the captured data pointers are
// advanced past it so the kernels stay 0-based.
auto try_extract_numeric_cmp_spec(const ir::Expr& expr, const PredicateInput& input,
                                  std::size_t begin) -> std::optional<NumericCmpSpec> {
    const auto* cmp = std::get_if<ir::CompareExpr>(&expr.node);
    if (cmp == nullptr || cmp->float_comparison != ir::FloatComparison::IEEE) {
        return std::nullopt;
    }

    const ir::ColumnRef* col_node = nullptr;
    const ir::Literal* lit_node = nullptr;
    ir::CompareOp op = cmp->op;
    if (const auto* lcol = std::get_if<ir::ColumnRef>(&cmp->left->node);
        lcol != nullptr && !lcol->lexical) {
        if (const auto* rlit = std::get_if<ir::Literal>(&cmp->right->node)) {
            col_node = lcol;
            lit_node = rlit;
        }
    }
    if (col_node == nullptr) {
        if (const auto* llit = std::get_if<ir::Literal>(&cmp->left->node)) {
            if (const auto* rcol = std::get_if<ir::ColumnRef>(&cmp->right->node);
                rcol != nullptr && !rcol->lexical) {
                col_node = rcol;
                lit_node = llit;
                op = flip_cmp(op);
            }
        }
    }
    if (col_node == nullptr || lit_node == nullptr) {
        return std::nullopt;
    }

    const auto* entry = input.find(col_node->name);
    if (entry == nullptr) {
        return std::nullopt;
    }
    if (entry->validity.has_value()) {
        return std::nullopt;  // 3VL path handles null semantics
    }

    NumericCmpSpec spec{};
    spec.op = op;
    if (const auto* int_column = std::get_if<Column<std::int64_t>>(entry->column.get())) {
        if (int_column->is_compact_int32())
            return std::nullopt;
        spec.kind = NumericSpecKind::Int64;
        spec.i64 = int_column->data() + begin;
    } else if (const auto* double_column = std::get_if<Column<double>>(entry->column.get())) {
        spec.kind = NumericSpecKind::Double;
        spec.dbl = double_column->data() + begin;
    } else {
        return std::nullopt;
    }

    if (const auto* i = std::get_if<std::int64_t>(&lit_node->value)) {
        spec.lit_is_int = true;
        spec.lit_i64 = *i;
        spec.lit_dbl = static_cast<double>(*i);
        return spec;
    }
    if (const auto* d = std::get_if<double>(&lit_node->value)) {
        spec.lit_is_int = false;
        spec.lit_dbl = *d;
        return spec;
    }
    return std::nullopt;
}

struct NumericOperandSpec {
    NumericSpecKind kind{};
    bool is_lit = false;
    const std::int64_t* i64 = nullptr;
    const double* dbl = nullptr;
    std::int64_t lit_i64 = 0;
    double lit_dbl = 0.0;
};

struct NumericArithCmpSpec {
    ir::ArithmeticOp arith_op{};
    ir::CompareOp cmp_op{};
    NumericOperandSpec lhs;
    NumericOperandSpec rhs;
    bool lit_is_int = false;
    std::int64_t lit_i64 = 0;
    double lit_dbl = 0.0;
};

auto try_extract_numeric_operand_spec(const ir::Expr& expr, const PredicateInput& input,
                                      std::size_t begin) -> std::optional<NumericOperandSpec> {
    NumericOperandSpec spec{};
    if (const auto* lit = std::get_if<ir::Literal>(&expr.node)) {
        spec.is_lit = true;
        if (const auto* i = std::get_if<std::int64_t>(&lit->value)) {
            spec.kind = NumericSpecKind::Int64;
            spec.lit_i64 = *i;
            spec.lit_dbl = static_cast<double>(*i);
            return spec;
        }
        if (const auto* d = std::get_if<double>(&lit->value)) {
            spec.kind = NumericSpecKind::Double;
            spec.lit_dbl = *d;
            return spec;
        }
        return std::nullopt;
    }

    const auto* col_node = std::get_if<ir::ColumnRef>(&expr.node);
    if (col_node == nullptr || col_node->lexical) {
        return std::nullopt;
    }
    const auto* entry = input.find(col_node->name);
    if (entry == nullptr) {
        return std::nullopt;
    }
    if (entry->validity.has_value()) {
        return std::nullopt;
    }
    if (const auto* int_column = std::get_if<Column<std::int64_t>>(entry->column.get())) {
        if (int_column->is_compact_int32())
            return std::nullopt;
        spec.kind = NumericSpecKind::Int64;
        spec.i64 = int_column->data() + begin;
        return spec;
    }
    if (const auto* double_column = std::get_if<Column<double>>(entry->column.get())) {
        spec.kind = NumericSpecKind::Double;
        spec.dbl = double_column->data() + begin;
        return spec;
    }
    return std::nullopt;
}

auto try_extract_numeric_arith_cmp_spec(const ir::CompareExpr& cmp, const PredicateInput& input,
                                        std::size_t begin) -> std::optional<NumericArithCmpSpec> {
    if (cmp.float_comparison != ir::FloatComparison::IEEE)
        return std::nullopt;
    const ir::BinaryExpr* bin = nullptr;
    const ir::Literal* lit = nullptr;
    ir::CompareOp op = cmp.op;

    if (const auto* lbin = std::get_if<ir::BinaryExpr>(&cmp.left->node)) {
        if (const auto* rlit = std::get_if<ir::Literal>(&cmp.right->node)) {
            bin = lbin;
            lit = rlit;
        }
    }
    if (bin == nullptr) {
        if (const auto* llit = std::get_if<ir::Literal>(&cmp.left->node)) {
            if (const auto* rbin = std::get_if<ir::BinaryExpr>(&cmp.right->node)) {
                bin = rbin;
                lit = llit;
                op = flip_cmp(op);
            }
        }
    }
    if (bin == nullptr || lit == nullptr) {
        return std::nullopt;
    }

    auto lhs = try_extract_numeric_operand_spec(*bin->left, input, begin);
    auto rhs = try_extract_numeric_operand_spec(*bin->right, input, begin);
    if (!lhs || !rhs) {
        return std::nullopt;
    }
    NumericArithCmpSpec spec{};
    spec.arith_op = bin->op;
    spec.cmp_op = op;
    spec.lhs = *lhs;
    spec.rhs = *rhs;
    if (const auto* i = std::get_if<std::int64_t>(&lit->value)) {
        spec.lit_is_int = true;
        spec.lit_i64 = *i;
        spec.lit_dbl = static_cast<double>(*i);
        return spec;
    }
    if (const auto* d = std::get_if<double>(&lit->value)) {
        spec.lit_is_int = false;
        spec.lit_dbl = *d;
        return spec;
    }
    return std::nullopt;
}

}  // namespace

namespace {

template <ir::CompareOp Op, typename L, typename R>

auto cmp_eval(L lhs, R rhs) -> uint8_t {
    using C = std::common_type_t<L, R>;
    const C l = static_cast<C>(lhs);
    const C r = static_cast<C>(rhs);
    if constexpr (Op == ir::CompareOp::Eq) {
        return l == r;
    } else if constexpr (Op == ir::CompareOp::Ne) {
        return l != r;
    } else if constexpr (Op == ir::CompareOp::Lt) {
        return l < r;
    } else if constexpr (Op == ir::CompareOp::Le) {
        return l <= r;
    } else if constexpr (Op == ir::CompareOp::Gt) {
        return l > r;
    } else {
        return l >= r;
    }
}

}  // namespace

namespace {

template <typename T>

struct NumericColumnOperand {
    const T* data = nullptr;
    [[nodiscard]] auto value(std::size_t i) const noexcept -> T { return data[i]; }
};

}  // namespace

namespace {

template <typename T>

struct NumericLiteralOperand {
    T literal{};
    [[nodiscard]] auto value(std::size_t /*unused*/) const noexcept -> T { return literal; }
};

template <typename Fn>

auto visit_numeric_operand(const NumericOperandSpec& spec, const Fn& fn) -> void {
    if (spec.kind == NumericSpecKind::Int64) {
        if (spec.is_lit) {
            fn(NumericLiteralOperand<std::int64_t>{spec.lit_i64});
        } else {
            fn(NumericColumnOperand<std::int64_t>{spec.i64});
        }
    } else {
        if (spec.is_lit) {
            fn(NumericLiteralOperand<double>{spec.lit_dbl});
        } else {
            fn(NumericColumnOperand<double>{spec.dbl});
        }
    }
}

}  // namespace

namespace {

template <ir::ArithmeticOp Op, typename L, typename R>

/// `/` is a double whatever its operands; the others keep their common type.
auto arith_eval(L lhs, R rhs) {
    using Out = std::conditional_t<Op == ir::ArithmeticOp::Div, double, std::common_type_t<L, R>>;
    const Out l = static_cast<Out>(lhs);
    const Out r = static_cast<Out>(rhs);
    if constexpr (Op == ir::ArithmeticOp::Add) {
        return l + r;
    } else if constexpr (Op == ir::ArithmeticOp::Sub) {
        return l - r;
    } else if constexpr (Op == ir::ArithmeticOp::Mul) {
        return l * r;
    } else if constexpr (Op == ir::ArithmeticOp::Div) {
        return l / r;
    } else {
        if constexpr (std::is_integral_v<Out>) {
            return safe_imod<Out>(l, r);
        } else {
            return std::fmod(l, r);
        }
    }
}

}  // namespace

namespace {

/// Returns whether an integer `%` met a zero divisor (its rows are null; see
/// `null_zero_divisor_rows`), found in the same pass: always false otherwise.
template <ir::ArithmeticOp ArithOp, ir::CompareOp CmpOp, typename Lhs, typename Rhs, typename Lit>
auto numeric_arith_cmp_mask(Lhs lhs, Rhs rhs, Lit lit, uint8_t* __restrict out, std::size_t n)
    -> bool {
    using Out = std::common_type_t<decltype(lhs.value(0)), decltype(rhs.value(0))>;
    if constexpr (ArithOp == ir::ArithmeticOp::Mod && std::is_integral_v<Out>) {
        std::uint8_t zero = 0;
        for (std::size_t i = 0; i < n; ++i) {
            const auto divisor = rhs.value(i);
            zero |= static_cast<std::uint8_t>(divisor == 0);
            out[i] = cmp_eval<CmpOp>(arith_eval<ArithOp>(lhs.value(i), divisor), lit);
        }
        return zero != 0;
    } else {
        for (std::size_t i = 0; i < n; ++i) {
            out[i] = cmp_eval<CmpOp>(arith_eval<ArithOp>(lhs.value(i), rhs.value(i)), lit);
        }
        return false;
    }
}

}  // namespace

namespace {

template <ir::ArithmeticOp ArithOp, typename Lhs, typename Rhs, typename Lit>

auto dispatch_numeric_arith_cmp_op(ir::CompareOp cmp_op, Lhs lhs, Rhs rhs, Lit lit, uint8_t* out,
                                   std::size_t n) -> bool {
    switch (cmp_op) {
        case ir::CompareOp::Eq:
            return numeric_arith_cmp_mask<ArithOp, ir::CompareOp::Eq>(lhs, rhs, lit, out, n);
        case ir::CompareOp::Ne:
            return numeric_arith_cmp_mask<ArithOp, ir::CompareOp::Ne>(lhs, rhs, lit, out, n);
        case ir::CompareOp::Lt:
            return numeric_arith_cmp_mask<ArithOp, ir::CompareOp::Lt>(lhs, rhs, lit, out, n);
        case ir::CompareOp::Le:
            return numeric_arith_cmp_mask<ArithOp, ir::CompareOp::Le>(lhs, rhs, lit, out, n);
        case ir::CompareOp::Gt:
            return numeric_arith_cmp_mask<ArithOp, ir::CompareOp::Gt>(lhs, rhs, lit, out, n);
        case ir::CompareOp::Ge:
            return numeric_arith_cmp_mask<ArithOp, ir::CompareOp::Ge>(lhs, rhs, lit, out, n);
        case ir::CompareOp::In:
            break;  // `membership`
    }
    return false;
}

}  // namespace

namespace {

template <typename Lhs, typename Rhs, typename Lit>

auto dispatch_numeric_arith_op(ir::ArithmeticOp arith_op, ir::CompareOp cmp_op, Lhs lhs, Rhs rhs,
                               Lit lit, uint8_t* out, std::size_t n) -> bool {
    switch (arith_op) {
        case ir::ArithmeticOp::Add:
            return dispatch_numeric_arith_cmp_op<ir::ArithmeticOp::Add>(cmp_op, lhs, rhs, lit, out,
                                                                        n);
        case ir::ArithmeticOp::Sub:
            return dispatch_numeric_arith_cmp_op<ir::ArithmeticOp::Sub>(cmp_op, lhs, rhs, lit, out,
                                                                        n);
        case ir::ArithmeticOp::Mul:
            return dispatch_numeric_arith_cmp_op<ir::ArithmeticOp::Mul>(cmp_op, lhs, rhs, lit, out,
                                                                        n);
        case ir::ArithmeticOp::Div:
            return dispatch_numeric_arith_cmp_op<ir::ArithmeticOp::Div>(cmp_op, lhs, rhs, lit, out,
                                                                        n);
        case ir::ArithmeticOp::Mod:
            return dispatch_numeric_arith_cmp_op<ir::ArithmeticOp::Mod>(cmp_op, lhs, rhs, lit, out,
                                                                        n);
    }
    return false;
}

/// Returns whether an integer `%` met a zero divisor.
auto dispatch_numeric_arith_cmp_kernel(const NumericArithCmpSpec& spec, uint8_t* out, std::size_t n)
    -> bool {
    bool zero_divisor = false;
    visit_numeric_operand(spec.lhs, [&](auto lhs) {
        visit_numeric_operand(spec.rhs, [&](auto rhs) {
            if (spec.lit_is_int) {
                zero_divisor = dispatch_numeric_arith_op(spec.arith_op, spec.cmp_op, lhs, rhs,
                                                         spec.lit_i64, out, n);
            } else {
                zero_divisor = dispatch_numeric_arith_op(spec.arith_op, spec.cmp_op, lhs, rhs,
                                                         spec.lit_dbl, out, n);
            }
        });
    });
    return zero_divisor;
}

/// An integer `x % 0` is null (SPEC.md §3, Arithmetic Type Rules), and so is
/// its comparison: the rows of `mask` whose divisor is 0 are made null (3VL,
/// so a `!` or `||` above sees a null, not a false). The kernel's value there
/// compared the placeholder 0, which the null hides. The kernel reports
/// whether it met a zero divisor (`zero_divisor`); only then is the validity
/// built, so a divisor column without zeros costs nothing more.
void null_zero_divisor_rows(const NumericArithCmpSpec& spec, bool zero_divisor, Mask& mask,
                            std::size_t n) {
    if (!zero_divisor) {
        return;
    }
    if (spec.rhs.is_lit) {
        mask.valid.emplace(n, std::uint8_t{0});  // `x % 0`: every row
        return;
    }
    const std::int64_t* divisor = spec.rhs.i64;
    auto& valid = mask.valid.emplace(n);
    for (std::size_t i = 0; i < n; ++i) {
        valid[i] = static_cast<std::uint8_t>(divisor[i] != 0);
    }
}

}  // namespace

namespace {

template <ir::CompareOp LOp, ir::CompareOp ROp, bool UseAnd, typename L, typename LLit, typename R,
          typename RLit>

auto cmp_pair_mask(const L* __restrict lhs_data, LLit lhs_lit, const R* __restrict rhs_data,
                   RLit rhs_lit, uint8_t* __restrict out, std::size_t n) -> void {
    for (std::size_t i = 0; i < n; ++i) {
        const uint8_t l = cmp_eval<LOp>(lhs_data[i], lhs_lit);
        const uint8_t r = cmp_eval<ROp>(rhs_data[i], rhs_lit);
        out[i] = UseAnd ? (l & r) : (l | r);
    }
}

}  // namespace

namespace {

template <bool UseAnd, typename L, typename LLit, typename R, typename RLit>

auto dispatch_cmp_pair_ops(ir::CompareOp lop, ir::CompareOp rop, const L* lhs_data, LLit lhs_lit,
                           const R* rhs_data, RLit rhs_lit, uint8_t* out, std::size_t n) -> void {
    const auto dispatch_right = [&](auto left_op_tag) {
        constexpr ir::CompareOp LOp = decltype(left_op_tag)::value;
        const auto apply_right = [&](auto right_op_tag) {
            constexpr ir::CompareOp ROp = decltype(right_op_tag)::value;
            cmp_pair_mask<LOp, ROp, UseAnd>(lhs_data, lhs_lit, rhs_data, rhs_lit, out, n);
        };
        switch (rop) {
            case ir::CompareOp::Eq:
                apply_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Eq>{});
                break;
            case ir::CompareOp::Ne:
                apply_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Ne>{});
                break;
            case ir::CompareOp::Lt:
                apply_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Lt>{});
                break;
            case ir::CompareOp::Le:
                apply_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Le>{});
                break;
            case ir::CompareOp::Gt:
                apply_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Gt>{});
                break;
            case ir::CompareOp::Ge:
                apply_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Ge>{});
                break;
            case ir::CompareOp::In:
                break;  // `membership`
        }
    };
    switch (lop) {
        case ir::CompareOp::Eq:
            dispatch_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Eq>{});
            break;
        case ir::CompareOp::Ne:
            dispatch_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Ne>{});
            break;
        case ir::CompareOp::Lt:
            dispatch_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Lt>{});
            break;
        case ir::CompareOp::Le:
            dispatch_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Le>{});
            break;
        case ir::CompareOp::Gt:
            dispatch_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Gt>{});
            break;
        case ir::CompareOp::Ge:
            dispatch_right(std::integral_constant<ir::CompareOp, ir::CompareOp::Ge>{});
            break;
        case ir::CompareOp::In:
            break;  // `membership`
    }
}

}  // namespace

namespace {

template <bool UseAnd>

auto dispatch_numeric_cmp_pair_kernel(const NumericCmpSpec& lhs_spec,
                                      const NumericCmpSpec& rhs_spec, uint8_t* out, std::size_t n)
    -> void {
    const auto run_rhs = [&](auto* lhs_data, auto lhs_lit) {
        const auto apply_rhs = [&](auto* rhs_data, auto rhs_lit) {
            dispatch_cmp_pair_ops<UseAnd>(lhs_spec.op, rhs_spec.op, lhs_data, lhs_lit, rhs_data,
                                          rhs_lit, out, n);
        };
        if (rhs_spec.kind == NumericSpecKind::Int64) {
            if (rhs_spec.lit_is_int) {
                apply_rhs(rhs_spec.i64, rhs_spec.lit_i64);
            } else {
                apply_rhs(rhs_spec.i64, rhs_spec.lit_dbl);
            }
        } else {
            apply_rhs(rhs_spec.dbl, rhs_spec.lit_dbl);
        }
    };
    if (lhs_spec.kind == NumericSpecKind::Int64) {
        if (lhs_spec.lit_is_int) {
            run_rhs(lhs_spec.i64, lhs_spec.lit_i64);
        } else {
            run_rhs(lhs_spec.i64, lhs_spec.lit_dbl);
        }
    } else {
        run_rhs(lhs_spec.dbl, lhs_spec.lit_dbl);
    }
}

// ─── Fused conjunction ────────────────────────────────────────────────────────
//
// `a && b && c && ...` whose every leaf compares a numeric column without nulls
// with a literal, evaluated one block of rows at a time: each leaf ANDs into
// the same L1-resident block of mask bytes. Evaluated leaf by leaf, every leaf
// wrote a whole-range byte mask and every AND re-read two of them; a q06-shaped
// filter (`day` in a range, `price < x` under NaN ordering, `qty < y`) spent
// as much on those masks as on reading its columns. Compact Int32 columns and
// the NaN-ordered compare join in, which the pair kernel above takes neither.

/// Rows per block: a multiple of 64 (whole keep words). Small on purpose: each
/// leaf streams its own column, and the shorter the run of one leaf before the
/// next starts, the more of the columns' memory streams are in flight at once.
/// A q06-shaped global aggregate over 10M in-memory rows, its filter run in
/// 64K-row morsels on one core: 2048 rows 17.5 ms, 256 15.3, 128 15.2, 64 14.8
/// (8 cores: 4.1 -> 3.75). A standalone loop doing every compare per row, the
/// ceiling, reads the same columns in 7.8 ms against 10.6 for 2048-row blocks
/// and 8.2 for 64.
constexpr std::size_t kFusedBlockRows = 64;

/// ANDs leaf `values[i] op literal` into `out[i]` for `n` rows.
using FusedLeafFn = void (*)(const void* values, std::int64_t lit_int, double lit_dbl,
                             std::uint8_t* out, std::size_t n);

struct FusedLeaf {
    FusedLeafFn fn = nullptr;
    /// Physical values at the evaluated range's first row.
    const void* values = nullptr;
    std::size_t width = 0;  // bytes per value
    std::int64_t lit_int = 0;
    double lit_dbl = 0.0;
    /// Wide Int64 or Double under IEEE: a leaf the pair kernel also takes.
    bool pair_kernel_leaf = false;
};

/// `NanHigh`: Polars' order, NaN above every number. It is only instantiated
/// for Double values against a literal that is not NaN, where it differs from
/// IEEE only for `>` and `>=` (a NaN row passes): `!(a <= b)` and `!(a < b)`.
template <ir::CompareOp Op, bool NanHigh, typename V, typename L>
void fused_leaf_and(const void* values, std::int64_t lit_int, double lit_dbl,
                    std::uint8_t* __restrict out, std::size_t n) {
    const auto* __restrict v = static_cast<const V*>(values);
    L b{};
    if constexpr (std::is_same_v<L, double>) {
        b = lit_dbl;
    } else {
        b = static_cast<L>(lit_int);
    }
    for (std::size_t i = 0; i < n; ++i) {
        const auto a = static_cast<L>(v[i]);
        bool keep = false;
        if constexpr (Op == ir::CompareOp::Eq)
            keep = a == b;
        if constexpr (Op == ir::CompareOp::Ne)
            keep = a != b;
        if constexpr (Op == ir::CompareOp::Lt)
            keep = a < b;
        if constexpr (Op == ir::CompareOp::Le)
            keep = a <= b;
        if constexpr (Op == ir::CompareOp::Gt)
            keep = NanHigh ? !(a <= b) : a > b;
        if constexpr (Op == ir::CompareOp::Ge)
            keep = NanHigh ? !(a < b) : a >= b;
        out[i] &= static_cast<std::uint8_t>(keep);
    }
}

template <bool NanHigh, typename V, typename L>
auto fused_leaf_fn(ir::CompareOp op) -> FusedLeafFn {
    switch (op) {
        case ir::CompareOp::Eq:
            return &fused_leaf_and<ir::CompareOp::Eq, NanHigh, V, L>;
        case ir::CompareOp::Ne:
            return &fused_leaf_and<ir::CompareOp::Ne, NanHigh, V, L>;
        case ir::CompareOp::Lt:
            return &fused_leaf_and<ir::CompareOp::Lt, NanHigh, V, L>;
        case ir::CompareOp::Le:
            return &fused_leaf_and<ir::CompareOp::Le, NanHigh, V, L>;
        case ir::CompareOp::Gt:
            return &fused_leaf_and<ir::CompareOp::Gt, NanHigh, V, L>;
        case ir::CompareOp::Ge:
            return &fused_leaf_and<ir::CompareOp::Ge, NanHigh, V, L>;
        case ir::CompareOp::In:
            break;  // `membership`
    }
    return nullptr;
}

/// A leaf the fused kernel evaluates exactly as `compare_col_scalar` does, or
/// nullopt: a non-numeric or nullable column, a non-numeric literal, or a NaN
/// literal under NaN ordering.
auto try_fused_leaf(const ir::Expr& expr, const PredicateInput& input, std::size_t begin)
    -> std::optional<FusedLeaf> {
    const auto* cmp = std::get_if<ir::CompareExpr>(&expr.node);
    if (cmp == nullptr) {
        return std::nullopt;
    }
    const ir::ColumnRef* col_node = nullptr;
    const ir::Literal* lit_node = nullptr;
    ir::CompareOp op = cmp->op;
    if (const auto* lcol = std::get_if<ir::ColumnRef>(&cmp->left->node);
        lcol != nullptr && !lcol->lexical) {
        lit_node = std::get_if<ir::Literal>(&cmp->right->node);
        col_node = lit_node != nullptr ? lcol : nullptr;
    } else if (const auto* rcol = std::get_if<ir::ColumnRef>(&cmp->right->node);
               rcol != nullptr && !rcol->lexical) {
        lit_node = std::get_if<ir::Literal>(&cmp->left->node);
        col_node = lit_node != nullptr ? rcol : nullptr;
        op = flip_cmp(op);
    }
    if (col_node == nullptr) {
        return std::nullopt;
    }
    const auto* entry = input.find(col_node->name);
    if (entry == nullptr || entry->validity.has_value()) {
        return std::nullopt;
    }
    const auto* lit_int = std::get_if<std::int64_t>(&lit_node->value);
    const auto* lit_dbl = std::get_if<double>(&lit_node->value);
    if (lit_int == nullptr && lit_dbl == nullptr) {
        return std::nullopt;
    }
    const bool nan_high = cmp->float_comparison == ir::FloatComparison::NaNsEqualAndGreatest;
    if (nan_high && lit_dbl != nullptr && std::isnan(*lit_dbl)) {
        return std::nullopt;
    }
    FusedLeaf leaf;
    leaf.lit_int = lit_int != nullptr ? *lit_int : 0;
    leaf.lit_dbl = lit_int != nullptr ? static_cast<double>(*lit_int) : *lit_dbl;
    if (const auto* ints = std::get_if<Column<std::int64_t>>(entry->column.get())) {
        // Integers are never NaN: NaN ordering is IEEE here.
        if (ints->is_compact_int32()) {
            leaf.values = ints->compact_int32_data() + begin;
            leaf.width = sizeof(std::int32_t);
            if (lit_int == nullptr) {
                leaf.fn = fused_leaf_fn<false, std::int32_t, double>(op);
            } else if (*lit_int >= std::numeric_limits<std::int32_t>::min() &&
                       *lit_int <= std::numeric_limits<std::int32_t>::max()) {
                // Compared at 32 bits: twice the lanes of the widened compare.
                leaf.fn = fused_leaf_fn<false, std::int32_t, std::int32_t>(op);
            } else {
                leaf.fn = fused_leaf_fn<false, std::int32_t, std::int64_t>(op);
            }
        } else {
            leaf.values = ints->data() + begin;
            leaf.width = sizeof(std::int64_t);
            leaf.pair_kernel_leaf = !nan_high;
            leaf.fn = lit_int != nullptr ? fused_leaf_fn<false, std::int64_t, std::int64_t>(op)
                                         : fused_leaf_fn<false, std::int64_t, double>(op);
        }
    } else if (const auto* doubles = std::get_if<Column<double>>(entry->column.get())) {
        leaf.values = doubles->data() + begin;
        leaf.width = sizeof(double);
        leaf.pair_kernel_leaf = !nan_high;
        leaf.fn = nan_high ? fused_leaf_fn<true, double, double>(op)
                           : fused_leaf_fn<false, double, double>(op);
    } else {
        return std::nullopt;
    }
    return leaf;
}

/// Flattens the AND tree under `expr` into `leaves`; false if any leaf does not
/// fuse.
auto collect_fused_leaves(const ir::Expr& expr, const PredicateInput& input, std::size_t begin,
                          std::vector<FusedLeaf>& leaves) -> bool {
    if (const auto* logical = std::get_if<ir::LogicalExpr>(&expr.node)) {
        return logical->op == ir::LogicalOp::And &&
               collect_fused_leaves(*logical->left, input, begin, leaves) &&
               collect_fused_leaves(*logical->right, input, begin, leaves);
    }
    auto leaf = try_fused_leaf(expr, input, begin);
    if (!leaf) {
        return false;
    }
    leaves.push_back(*leaf);
    return true;
}

/// The leaves of `expr` if it is a conjunction the fused kernel evaluates and
/// the others do not already do as well. One leaf is a single compare, and two
/// the pair kernel takes are one pass already: on the filter suites both read
/// 3-6% slower block by block.
auto try_fused_conjunction(const ir::Expr& expr, const PredicateInput& input, std::size_t begin)
    -> std::optional<std::vector<FusedLeaf>> {
    std::vector<FusedLeaf> leaves;
    leaves.reserve(4);
    if (!collect_fused_leaves(expr, input, begin, leaves) || leaves.size() < 2 ||
        (leaves.size() == 2 && leaves[0].pair_kernel_leaf && leaves[1].pair_kernel_leaf)) {
        return std::nullopt;
    }
    return leaves;
}

/// The conjunction's mask bytes for rows `[first, first + n)` of the range,
/// `n` at most `kFusedBlockRows`.
void fused_conjunction_block(const std::vector<FusedLeaf>& leaves, std::size_t first, std::size_t n,
                             std::uint8_t* out) {
    std::fill_n(out, n, std::uint8_t{1});
    for (const auto& leaf : leaves) {
        leaf.fn(static_cast<const std::byte*>(leaf.values) + (first * leaf.width), leaf.lit_int,
                leaf.lit_dbl, out, n);
    }
}

}  // namespace

// The vectorized predicate evaluator below dispatches the same way the
// select/update field evaluator does, rather than reimplementing functions.
// Row-wise calls go to evaluate_field_column (which consults the builtin
// registry's Scalar entries: casts, ceil/floor/trunc, round, math, date parts,
// pmin/pmax, is_nan); whole-column builtins (Transform/Generator — rolling,
// cum, lag/lead, fill, rand_*, rep) dispatch through the same registry's
// column_eval, so eval_value_vec treats them as column leaves that can nest
// inside arithmetic. Nothing is duplicated here.

// Boolean predicate evaluator (comparisons, logical, is_null). eval_value_vec
// routes boolean-producing nodes here so a Bool result can be used in value
// position (e.g. `update { flag = x > 5 }`, `update { miss = is_null(x) }`).

// True if a field expression must go through the vectorized, validity-aware
// path (a boolean node or a whole-column builtin call anywhere in the tree).
// Defined far below; eval_value_vec needs it to decide which arguments of a
// scalar call to materialize.

namespace {

// Result of a sub-expression that could only be evaluated over the whole table.
//
// One evaluator branch cannot honour a partial range: a whole-column builtin
// (rolling/cum/lag — not row-local, so evaluating it over a slice would change
// its answer). `is_range_native_expr` rejects it, so **under a partial range it
// is not reachable** — reaching it means the gate and the evaluator have
// drifted apart.
//
// That drift is what this abort exists to catch. It is not a wrong answer: the
// natural alternative, evaluating whole-table and slicing, is perfectly
// correct. It is O(morsels x rows), and therefore silent — a filter pipeline that
// absorbed `abs(a) > 50` re-ran `abs` over the whole 20M-row input once per
// morsel and measured 10x slower than the serial path, with every correctness
// test still green. The previous version of this comment asserted these
// branches were unreachable from a pipeline and was simply wrong; an assert
// keeps the claim honest in a way a comment demonstrably did not.
//
// Widening `is_range_native_expr` ahead of the evaluators lands here. Widening
// an evaluator without the gate only costs a gather.
auto slice_computed(ComputedColumn col, RowRange rows, std::size_t table_rows) -> ColResult {
    if (!rows.is_whole(table_rows)) {
        invariant_violation(
            "filter: expression needs whole-table evaluation under a partial row range — "
            "is_range_native_expr admitted a predicate the evaluators cannot evaluate by "
            "range (see range_filter_head)");
    }
    return ColResult{std::move(col.column), std::move(col.validity)};
}

// Turn a boolean Mask into a `Column<Bool>` ColResult (3VL nulls -> validity).
inline auto mask_to_bool_result(Mask m, std::size_t n) -> ColResult {
    Column<bool> col;
    col.resize(n);
    pack_nonzero_bytes_into(m.value.data(), n, col.words_data());
    ColResult r{ColumnValue{std::move(col)}};
    if (m.valid.has_value()) {
        ValidityBitmap vb(n, false);
        pack_nonzero_bytes_into(m.valid->data(), n, vb.words_data());
        r.owned_validity = Nullness::fresh(std::move(vb));
    }
    return r;
}

}  // namespace

// Evaluate a value sub-expression over all n rows, returning a column.
// Returns a pointer into the table for simple column references (zero-copy),
// or an owned ColumnValue for computed intermediates.
namespace {

/// `duration_unit_error` for a BinaryExpr or CompareExpr over `input`.
template <typename Node>
auto predicate_unit_error(const Node& node, const PredicateInput& input,
                          const ScalarRegistry* scalars) -> std::optional<std::string> {
    return duration_unit_error(*node.left, *node.right, scalars,
                               [&](const std::string& name) -> const ColumnValue* {
                                   const auto* entry = input.find(name);
                                   return entry != nullptr ? entry->column.get() : nullptr;
                               });
}

}  // namespace

auto eval_value_vec(const ir::Expr& expr, const PredicateInput& input,
                    const ScalarRegistry* scalars, RowRange rows,
                    std::optional<ir::Duration> window, bool window_aligned,
                    const ExternRegistry* externs) -> std::expected<ColResult, std::string> {
    const std::size_t n = rows.count;
    return std::visit(
        [&](const auto& node) -> std::expected<ColResult, std::string> {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                // `^name` skips column scope: it resolves in the scalar
                // registry below even when a column shares its name.
                if (const auto* entry = node.lexical ? nullptr : input.find(node.name)) {
                    // The only borrowed leaf: the whole table column is handed
                    // back with the range's start as its offset, so no slice is
                    // materialized. Everything computed from it is dense.
                    ColResult r{entry->column.get()};
                    r.offset = rows.begin;
                    if (entry->validity.has_value())
                        r.validity = &*entry->validity;
                    return r;
                }
                if (scalars != nullptr) {
                    const auto it = scalars->find(node.name);
                    if (it != scalars->end()) {
                        // A null scalar broadcasts as an all-invalid column; a
                        // comparison against it is null for every row, so the
                        // predicate drops them all (SPEC section 3).
                        if (const auto* null = std::get_if<NullScalar>(&it->second)) {
                            auto [column, validity] = null_column(*null, n);
                            ColResult r{std::move(column)};
                            r.owned_validity = Nullness::fresh(std::move(validity));
                            return r;
                        }
                        // Broadcast scalar into a full column (a decimal keeps
                        // its precision and scale as column metadata).
                        return ColResult{broadcast_scalar_column(it->second, n)};
                    }
                }
                if (node.lexical) {
                    return std::unexpected("filter: '^" + node.name +
                                           "' does not resolve to a lexical binding");
                }
                return std::unexpected("filter: unknown column '" + node.name + "'");
            } else if constexpr (std::is_same_v<T, ir::Literal>) {
                // Broadcast literal into a full column (fallback; common path avoids this).
                if (const auto* null = std::get_if<NullScalar>(&node.value)) {
                    // A typed NULL: a column of its type, every row null.
                    auto [column, validity] = null_column(*null, n);
                    return ColResult{std::move(column), std::move(validity)};
                }
                return ColResult{broadcast_scalar_column(scalar_from_literal(node), n)};
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr>) {
                if (auto error = predicate_unit_error(node, input, scalars)) {
                    return std::unexpected(std::move(*error));
                }
                auto lhs = eval_value_vec(*node.left, input, scalars, rows, window, window_aligned,
                                          externs);
                if (!lhs)
                    return std::unexpected(lhs.error());
                auto rhs = eval_value_vec(*node.right, input, scalars, rows, window, window_aligned,
                                          externs);
                if (!rhs)
                    return std::unexpected(rhs.error());
                const bool left_dec = std::holds_alternative<Column<Decimal>>(deref_col(*lhs));
                const bool right_dec = std::holds_alternative<Column<Decimal>>(deref_col(*rhs));
                if (left_dec || right_dec) {
                    // A float literal beside a decimal is the exact decimal it
                    // was written as; broadcast it as one rather than as a
                    // Float64 column, which the decimal kernel (rightly) rejects.
                    const auto as_decimal_literal =
                        [n](const ir::Expr& e) -> std::optional<ColumnValue> {
                        const auto* lit = std::get_if<ir::Literal>(&e.node);
                        const auto* f = lit != nullptr ? std::get_if<double>(&lit->value) : nullptr;
                        if (f == nullptr) {
                            return std::nullopt;
                        }
                        auto v = decimal::literal_from_double(*f);
                        if (!v) {
                            return std::nullopt;
                        }
                        return broadcast_scalar_column(ScalarValue{*v}, n);
                    };
                    std::optional<ColumnValue> lit_col =
                        left_dec ? as_decimal_literal(*node.right) : as_decimal_literal(*node.left);
                    const ColumnValue& l_col = (!left_dec && lit_col) ? *lit_col : deref_col(*lhs);
                    const ColumnValue& r_col = (left_dec && lit_col) ? *lit_col : deref_col(*rhs);
                    const std::size_t l_off = (!left_dec && lit_col) ? 0 : lhs->offset;
                    const std::size_t r_off = (left_dec && lit_col) ? 0 : rhs->offset;
                    auto dec = decimal_arith_columns(node.op, l_col, l_off, lhs->get_validity(),
                                                     r_col, r_off, rhs->get_validity(), n);
                    if (!dec)
                        return std::unexpected(dec.error());
                    ColResult res{std::move(*dec)};
                    res.owned_validity = Nullness::fresh(merge_validity(
                        lhs->get_validity(), lhs->offset, rhs->get_validity(), rhs->offset, n));
                    return res;
                }
                auto result = arith_vec(node.op, deref_col(*lhs), lhs->offset, deref_col(*rhs),
                                        rhs->offset, n);
                if (!result)
                    return std::unexpected(result.error());
                auto validity = merge_validity(lhs->get_validity(), lhs->offset,
                                               rhs->get_validity(), rhs->offset, n);
                if (node.op == ir::ArithmeticOp::Mod) {
                    clear_zero_divisors(validity,
                                        std::holds_alternative<Column<std::int64_t>>(*result),
                                        deref_col(*rhs), rhs->offset, n);
                }
                ColResult res{std::move(*result)};
                res.owned_validity = Nullness::fresh(std::move(validity));
                return res;
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                // A row-local builtin's kernel only for the whole table; over a
                // partial range it is applied element by element (below).
                if (const auto* fn = find_builtin(node.callee);
                    fn != nullptr && use_column_kernel(*fn, node) &&
                    (rows.is_whole(input.rows()) || is_column_only(*fn))) {
                    // Whole-column builtin (Transform/Generator, or a hybrid
                    // null-handling scalar in kernel shape) as a column leaf —
                    // lets rolling/cum/lag/fill and rand_*/rep nest inside
                    // arithmetic (e.g. `px - rolling_mean(px, 20)` or
                    // `t + rand_normal(0, 1)`), using the same kernels as a
                    // bare field. Externs are not threaded into this evaluator
                    // (same as scalar calls below), but an enclosing `window`
                    // clause must reach nested rolling calls too.
                    const ColumnEvalCtx ctx{.scalars = scalars,
                                            .externs = externs,
                                            .window = window,
                                            .window_aligned = window_aligned};
                    // Not row-local: evaluated over the whole table and sliced,
                    // never over the range alone (see slice_computed).
                    const Table* table = input.table();
                    if (table == nullptr) {
                        return std::unexpected(node.callee +
                                               ": requires whole-table predicate evaluation");
                    }
                    const std::size_t kernel_rows = table->rows();
                    const ir::CallExpr* kernel_call = &node;
                    const Table* kernel_input = table;
                    ir::CallExpr rewritten_call;
                    Table materialized_input;
                    // Rolling kernels read whole columns. Materialize a row-local
                    // argument such as `price * volume` so windowed aggregate
                    // expressions can compose without a separate user-visible
                    // update step.
                    const std::size_t columns =
                        ir::is_rolling_func(node.callee)
                            ? std::min(ir::rolling_column_count(node.callee), node.args.size())
                            : 0;
                    for (std::size_t i = 0; i < columns; ++i) {
                        if (ir::as_column_ref(*node.args[i]) != nullptr) {
                            continue;
                        }
                        auto arg = eval_value_vec(*node.args[i], input, scalars,
                                                  RowRange::whole(kernel_rows), window,
                                                  window_aligned, externs);
                        if (!arg) {
                            return std::unexpected(arg.error());
                        }
                        ColumnValue argument = std::holds_alternative<ColumnValue>(arg->data)
                                                   ? std::move(std::get<ColumnValue>(arg->data))
                                                   : *std::get<const ColumnValue*>(arg->data);
                        if (kernel_call == &node) {
                            materialized_input = *table;
                            rewritten_call = node;
                            kernel_call = &rewritten_call;
                            kernel_input = &materialized_input;
                        }
                        std::string name = "__ibex_rolling_arg__";
                        while (materialized_input.find(name) != nullptr) {
                            name += '_';
                        }
                        if (const auto* validity = arg->get_validity()) {
                            materialized_input.add_column(name, std::move(argument), *validity);
                        } else {
                            materialized_input.add_column(name, std::move(argument));
                        }
                        ir::Expr ref;
                        ref.node = ir::ColumnRef{.name = std::move(name)};
                        rewritten_call.args[i] = ir::make_expr_ptr(std::move(ref));
                    }
                    auto col = column_eval_of(*fn)(*kernel_call, *kernel_input, kernel_rows, ctx);
                    if (!col) {
                        return std::unexpected(col.error());
                    }
                    // A generator may be told to produce fewer rows than the
                    // frame (rep's length_out); inside an expression that
                    // cannot line up row-for-row.
                    const std::size_t got =
                        std::visit([](const auto& c) { return c.size(); }, col->column);
                    if (got != kernel_rows) {
                        return std::unexpected(node.callee + ": generates " + std::to_string(got) +
                                               " rows but the expression needs " +
                                               std::to_string(kernel_rows));
                    }
                    return slice_computed(std::move(*col), rows, kernel_rows);
                }
                // A scalar call (abs, sqrt, casts, round, pmin/pmax, date
                // parts, case, a template, an extern): the field evaluator
                // applies it over its argument columns, range-aware. Its
                // poison stays on its rows, as a column's does: the filter
                // decides whether a row reads it (a predicate that does not
                // pass poison on has it collected below by the plan).
                const Table* table = input.table();
                if (table == nullptr) {
                    return std::unexpected(node.callee +
                                           ": requires whole-table predicate evaluation");
                }
                auto col = evaluate_field_carrying(expr, *table, rows,
                                                   ColumnEvalCtx{.scalars = scalars,
                                                                 .externs = externs,
                                                                 .window = window,
                                                                 .window_aligned = window_aligned});
                if (!col) {
                    return std::unexpected(col.error());
                }
                return ColResult{std::move(col->column), std::move(col->validity)};
            } else if constexpr (std::is_same_v<T, ir::CompareExpr> ||
                                 std::is_same_v<T, ir::LogicalExpr> ||
                                 std::is_same_v<T, ir::IsNullExpr>) {
                // Boolean-producing nodes used in value position: evaluate the
                // predicate to a Mask and return it as a Column<Bool> (3VL nulls
                // become column validity).
                auto m = compute_mask(expr, input, scalars, rows, externs, window, window_aligned);
                if (!m) {
                    return std::unexpected(m.error());
                }
                return mask_to_bool_result(std::move(*m), n);
            } else {
                return std::unexpected("filter: not a value expression");
            }
        },
        expr.node);
}

// coalesce(a, b, ...): first non-null argument, per row. Validity-aware — the
// null wrinkle: row-local by shape, but the per-row evaluator has no null, so
// it evaluates at column level. Lives here (not expr.cpp) because arguments
// are arbitrary expressions evaluated via eval_value_vec. Registered as a
// Transform in the builtin registry; arguments must share one column type
// (checked at inference; re-checked here since kernels are also called with
// unvalidated calls from the update ladders).
auto eval_coalesce_column(const ir::CallExpr& call, const Table& input,
                          const ScalarRegistry* scalars, RowRange rows)
    -> std::expected<ComputedColumn, std::string> {
    const std::size_t n = rows.count;
    if (call.args.empty()) {
        return std::unexpected("coalesce: expected an argument");
    }
    // A trailing NULL (`f(.., default = null)` is `coalesce(f(..), null)`)
    // adds no value: the answer is the other arguments' coalesce.
    if (call.args.size() >= 2 && call.args.back() != nullptr) {
        if (const auto* last = std::get_if<ir::CallExpr>(&call.args.back()->node);
            last != nullptr && last->callee == "__null" && last->args.empty()) {
            ir::CallExpr others{.callee = call.callee, .args = {}, .named_args = {}};
            for (std::size_t i = 0; i + 1 < call.args.size(); ++i) {
                others.args.push_back(ir::make_expr_ptr(*call.args[i]));
            }
            return eval_coalesce_column(others, input, scalars, rows);
        }
    }
    // An integer literal after a Float64 or Decimal first argument takes its
    // type (`coalesce(mean(x), 0)`, `sum(d, default = 0)`): exact for a
    // decimal, as Int64 meets decimals everywhere.
    if (const auto first = infer_expr_type(*call.args[0], input, scalars, nullptr);
        first.has_value() && (*first == ExprType::Double || *first == ExprType::Decimal) &&
        std::ranges::any_of(call.args.begin() + 1, call.args.end(), [](const ir::ExprPtr& arg) {
            const auto* literal = std::get_if<ir::Literal>(&arg->node);
            return literal != nullptr && std::holds_alternative<std::int64_t>(literal->value);
        })) {
        ir::CallExpr widened{.callee = call.callee, .args = {}, .named_args = {}};
        for (const auto& arg : call.args) {
            const auto* literal = std::get_if<ir::Literal>(&arg->node);
            const auto* integer =
                literal == nullptr ? nullptr : std::get_if<std::int64_t>(&literal->value);
            if (integer == nullptr || &arg == &call.args.front()) {
                widened.args.push_back(ir::make_expr_ptr(*arg));
                continue;
            }
            ir::Literal out;
            if (*first == ExprType::Double) {
                out.value = static_cast<double>(*integer);
            } else {
                const std::string digits = std::to_string(*integer < 0 ? -*integer : *integer);
                out.value = DecimalValue{
                    .units = static_cast<Int128>(*integer),
                    .type = DecimalType{.precision = static_cast<std::uint8_t>(digits.size()),
                                        .scale = 0}};
            }
            widened.args.push_back(ir::make_expr_ptr(ir::Expr{.node = std::move(out)}));
        }
        return eval_coalesce_column(widened, input, scalars, rows);
    }
    // Eager type check, mirroring registry inference (which the update ladders
    // bypass): without it a mismatched later argument would only error when a
    // null row actually reaches it. Inferred, so no argument is evaluated for it.
    std::optional<ExprType> t0;
    for (const auto& arg : call.args) {
        // A trailing panic takes the others' type; it runs below only when a
        // row is still null after every other argument.
        if (&arg == &call.args.back() && ir::is_panic_call(*arg)) {
            continue;
        }
        auto type = infer_expr_type(*arg, input, scalars, nullptr);
        if (!type) {
            return std::unexpected(type.error());
        }
        if (t0.has_value() && *type != *t0) {
            return std::unexpected(coalesce_type_error(*t0, *type));
        }
        t0 = *type;
    }

    // The first argument, then each later one only while some row is still
    // null: `chosen[i]` is the argument row i takes, `kNone` while it has none.
    constexpr std::uint32_t kNone = std::numeric_limits<std::uint32_t>::max();
    std::vector<ColResult> cols;
    cols.reserve(call.args.size());
    std::vector<std::uint32_t> chosen(n, kNone);
    std::vector<std::size_t> open;
    for (std::size_t k = 0; k < call.args.size(); ++k) {
        if (k > 0 && open.empty()) {
            break;
        }
        auto c = eval_value_vec(*call.args[k], input, scalars, rows);
        if (!c) {
            return std::unexpected(c.error());
        }
        const auto* validity = c->get_validity();
        if (k == 0) {
            for (std::size_t i = 0; i < n; ++i) {
                if (validity == nullptr || (*validity)[c->offset + i]) {
                    chosen[i] = 0;
                } else {
                    open.push_back(i);
                }
            }
        } else {
            std::vector<std::size_t> still_open;
            for (const std::size_t i : open) {
                if (validity == nullptr || (*validity)[c->offset + i]) {
                    chosen[i] = static_cast<std::uint32_t>(k);
                } else {
                    still_open.push_back(i);
                }
            }
            open = std::move(still_open);
        }
        cols.push_back(std::move(*c));
    }

    // A first argument that is a scalar states no time zone, so the first later
    // one that is a column does.
    if (std::holds_alternative<Column<Timestamp>>(deref_col(cols[0])) &&
        !infer_timestamp_meta(*call.args[0], input).has_value()) {
        if (auto* owned = std::get_if<ColumnValue>(&cols[0].data); owned != nullptr) {
            auto& stamps = std::get<Column<Timestamp>>(*owned);
            for (std::size_t k = 1; k < call.args.size() && !stamps.meta().zone.has_value(); ++k) {
                if (const auto meta = infer_timestamp_meta(*call.args[k], input)) {
                    stamps.set_meta(*meta);
                    break;
                }
            }
        }
    }

    // No null in the first argument: the answer is the first argument. A
    // Decimal keeps this shortcut only when its type is already the result's.
    const bool decimal = std::holds_alternative<Column<Decimal>>(deref_col(cols[0]));
    if (cols.size() == 1 && open.empty() && !decimal) {
        if (auto* owned = std::get_if<ColumnValue>(&cols[0].data); owned != nullptr) {
            return ComputedColumn{.column = std::move(*owned), .validity = std::nullopt};
        }
        return ComputedColumn{
            .column = gather_range(deref_col(cols[0]), cols[0].offset, cols[0].offset + n),
            .validity = std::nullopt};
    }

    std::optional<ValidityBitmap> validity;
    if (!open.empty()) {
        ValidityBitmap valid(n, true);
        for (const std::size_t i : open) {
            valid.set(i, false);
        }
        validity = std::move(valid);
    }
    if (decimal) {
        // Arguments may differ in scale (`coalesce(price, decimal"0")`): the
        // result takes the narrowest type holding them all, and each chosen
        // value is rescaled into it -- raw units are only comparable at one
        // scale. The type spans every argument, evaluated or not.
        DecimalType unified = decimal_type_of(std::get<Column<Decimal>>(deref_col(cols[0])));
        for (std::size_t k = 1; k < call.args.size(); ++k) {
            if (ir::is_panic_call(*call.args[k])) {
                continue;
            }
            auto type = infer_decimal_type(*call.args[k], input, scalars);
            if (!type) {
                return std::unexpected(type.error());
            }
            unified = decimal::union_type(unified, *type);
        }
        std::vector<const Column<Decimal>*> sources;
        sources.reserve(cols.size());
        for (const auto& cr : cols) {
            sources.push_back(&std::get<Column<Decimal>>(deref_col(cr)));
        }
        Column<Decimal> out = make_decimal_column(unified);
        out.reserve(n);
        for (std::size_t i = 0; i < n; ++i) {
            if (chosen[i] == kNone) {
                out.push_back(Decimal{});
                continue;
            }
            const auto& src = *sources[chosen[i]];
            Int128 units = 0;
            if (!decimal::rescale(src[cols[chosen[i]].offset + i].units, decimal_type_of(src).scale,
                                  unified.scale, units) ||
                !decimal::fits(units, unified.precision)) {
                return std::unexpected("coalesce: " + decimal_overflow(unified));
            }
            out.push_back(Decimal{units});
        }
        return ComputedColumn{.column = ColumnValue{std::move(out)},
                              .validity = Nullness::fresh(std::move(validity))};
    }
    return std::visit(
        [&](const auto& c0) -> std::expected<ComputedColumn, std::string> {
            using Col = std::decay_t<decltype(c0)>;
            // Each argument's column, resolved once rather than per row.
            std::vector<const Col*> sources;
            sources.reserve(cols.size());
            for (const auto& cr : cols) {
                const auto* typed = std::get_if<Col>(&deref_col(cr));
                if (typed == nullptr) {
                    return std::unexpected("coalesce: arguments must share one type");
                }
                sources.push_back(typed);
            }
            Col out;
            // A coalesced column means what its first argument means (a
            // Timestamp keeps its zone).
            out.set_meta(c0.meta());
            out.reserve(n);
            for (std::size_t i = 0; i < n; ++i) {
                const std::uint32_t k = chosen[i];
                if (k == kNone) {
                    if constexpr (std::is_same_v<Col, Column<Categorical>>) {
                        out.push_back(std::string_view{});
                    } else {
                        out.push_back(typename Col::value_type{});
                    }
                } else {
                    out.push_back((*sources[k])[cols[k].offset + i]);
                }
            }
            return ComputedColumn{.column = ColumnValue{std::move(out)},
                                  .validity = Nullness::fresh(std::move(validity))};
        },
        deref_col(cols[0]));
}

// Evaluate a scalar call whose arguments nest non-row-local sub-expressions
// (RNG / lag / lead / boolean nodes). Each such argument is materialized into a
// synthetic column of a copy of the input table; the call is then rewritten to
// reference those columns and run through the ordinary row-wise field evaluator
// (e.g. `abs(rand_normal(0, 1))` -> materialize the draw, then apply `abs`).
// Row-local arguments (columns, literals, arithmetic, round's mode identifier)
// are kept verbatim. The result is null wherever any materialized argument was
// null — standard scalar null propagation.
namespace {}  // namespace

namespace {

// Split a conjunct into (column, op, literal), normalizing `literal op column`
// into `column flip(op) literal`.
auto split_col_cmp_lit(const ir::Expr& expr, bool allow_nan_high = false)
    -> std::optional<std::tuple<const ir::ColumnRef*, ir::CompareOp, const ir::Literal*>> {
    const auto* cmp = std::get_if<ir::CompareExpr>(&expr.node);
    if (cmp == nullptr || (!allow_nan_high && cmp->float_comparison != ir::FloatComparison::IEEE)) {
        return std::nullopt;
    }
    if (const auto* col = std::get_if<ir::ColumnRef>(&cmp->left->node);
        col != nullptr && !col->lexical) {
        if (const auto* lit = std::get_if<ir::Literal>(&cmp->right->node)) {
            return std::tuple{col, cmp->op, lit};
        }
    }
    if (const auto* lit = std::get_if<ir::Literal>(&cmp->left->node)) {
        if (const auto* col = std::get_if<ir::ColumnRef>(&cmp->right->node);
            col != nullptr && !col->lexical) {
            return std::tuple{col, flip_cmp(cmp->op), lit};
        }
    }
    return std::nullopt;
}

// Flatten an OR tree into its leaves. `a || b || c` parses left-deep, and an
// IN-list is exactly the case where every leaf is `<same column> == <literal>`.
void flatten_or(const ir::Expr& expr, std::vector<const ir::Expr*>& out) {
    if (const auto* logical = std::get_if<ir::LogicalExpr>(&expr.node);
        logical && (logical->op == ir::LogicalOp::Or)) {
        flatten_or(*logical->left, out);
        flatten_or(*logical->right, out);
        return;
    }

    out.push_back(&expr);
}

/// The values of an IN-list, all of one type.
struct InList {
    const ir::ColumnRef* column = nullptr;
    std::variant<std::vector<std::string_view>, std::vector<std::int64_t>, std::vector<double>,
                 std::vector<Date>, std::vector<Timestamp>>
        values;

    /// The values, if they are of type `T`.
    template <typename T>
    [[nodiscard]] auto of() const -> const std::vector<T>* {
        return std::get_if<std::vector<T>>(&values);
    }

    /// Adds the value of a literal or a scalar; false where the list cannot hold it.
    template <typename... Ts>
    [[nodiscard]] auto add(const std::variant<Ts...>& value, bool first) -> bool {
        return std::visit(
            [&]<typename T>(const T& v) {
                using Held =
                    std::conditional_t<std::is_same_v<T, std::string>, std::string_view, T>;
                if constexpr (std::is_same_v<Held, std::string_view> ||
                              std::is_same_v<Held, std::int64_t> || std::is_same_v<Held, double> ||
                              std::is_same_v<Held, Date> || std::is_same_v<Held, Timestamp>) {
                    if (first) {
                        values.template emplace<std::vector<Held>>();
                    }
                    auto* held = std::get_if<std::vector<Held>>(&values);
                    if (held != nullptr) {
                        held->emplace_back(v);
                    }
                    return held != nullptr;
                } else {
                    return false;
                }
            },
            value);
    }
};

/// `col == v1 || col == v2 || …` → (col, {v1, v2, …}). One column, equality
/// only, each value a literal or a bound scalar, all of one type InList holds;
/// anything else is not an IN-list. The Polars adapter writes `is_in` this
/// way, with its values bound as scalars.
auto try_extract_in_list(const ir::Expr& expr, const ScalarRegistry* scalars)
    -> std::optional<InList> {
    const auto* logical = std::get_if<ir::LogicalExpr>(&expr.node);
    if (logical == nullptr || logical->op != ir::LogicalOp::Or) {
        return std::nullopt;
    }
    std::vector<const ir::Expr*> leaves;
    flatten_or(expr, leaves);

    InList list;
    for (const auto* leaf : leaves) {
        const auto* cmp = std::get_if<ir::CompareExpr>(&leaf->node);
        if (cmp == nullptr || cmp->op != ir::CompareOp::Eq ||
            cmp->float_comparison != ir::FloatComparison::IEEE) {
            return std::nullopt;
        }
        // One side the column, the other a literal or a bound scalar.
        const ir::ColumnRef* col = nullptr;
        const ir::Expr* value = nullptr;
        for (const auto& [side, other] : {std::pair{cmp->left.get(), cmp->right.get()},
                                          std::pair{cmp->right.get(), cmp->left.get()}}) {
            if (const auto* ref = std::get_if<ir::ColumnRef>(&side->node);
                ref != nullptr && !ref->lexical) {
                col = ref;
                value = other;
                break;
            }
        }
        if (col == nullptr) {
            return std::nullopt;
        }
        if (list.column == nullptr) {
            list.column = col;
        } else if (list.column->name != col->name) {
            return std::nullopt;  // an OR across two columns is not a membership test
        }
        bool added = false;
        if (const auto* lit = std::get_if<ir::Literal>(&value->node)) {
            added = list.add(lit->value, leaf == leaves.front());
        } else if (const auto* ref = std::get_if<ir::ColumnRef>(&value->node);
                   ref != nullptr && ref->lexical && scalars != nullptr) {
            if (const auto it = scalars->find(ref->name); it != scalars->end()) {
                added = list.add(it->second, leaf == leaves.front());
            }
        }
        if (!added) {
            return std::nullopt;
        }
    }
    if (list.column == nullptr) {
        return std::nullopt;
    }
    return list;
}

/// The bits of `value`, one pattern for the two zeros, which are equal, and one
/// for every NaN.
auto equality_bits(double value) -> std::int64_t {
    return std::bit_cast<std::int64_t>(std::isnan(value) ? std::numeric_limits<double>::quiet_NaN()
                                                         : value + 0.0);
}

/// Lists shorter than this are compared value by value, which vectorizes.
constexpr std::size_t kMinHashed = 8;

/// Whether each of `out`'s rows holds one of `keys`, where `key_at(row)` is the
/// row's: read from a byte per value where they lie close together, as days and
/// ids do, and else looked up in a hash set.
template <typename KeyAt>
void membership_mask(const std::vector<std::int64_t>& keys, const KeyAt& key_at,
                     std::span<std::uint8_t> out) {
    if (keys.size() < kMinHashed) {
        std::ranges::fill(out, std::uint8_t{0});
        for (const std::int64_t key : keys) {
            for (std::size_t row = 0; row < out.size(); ++row) {
                out[row] |= static_cast<std::uint8_t>(key_at(row) == key);
            }
        }
        return;
    }
    const auto [low, high] = std::ranges::minmax(keys);
    // Unsigned, so that neither the span nor a row below `low` can overflow.
    const auto base = static_cast<std::uint64_t>(low);
    const std::uint64_t span = static_cast<std::uint64_t>(high) - base;
    // No more work to clear than the rows are to read.
    constexpr std::uint64_t kSmallSpan = 4096;
    if (span < std::max<std::uint64_t>(kSmallSpan, out.size())) {
        std::vector<std::uint8_t> present(span + 1, std::uint8_t{0});
        for (const std::int64_t key : keys) {
            present[static_cast<std::uint64_t>(key) - base] = 1;
        }
        for (std::size_t row = 0; row < out.size(); ++row) {
            const std::uint64_t at = static_cast<std::uint64_t>(key_at(row)) - base;
            out[row] = at <= span ? present[at] : std::uint8_t{0};
        }
        return;
    }
    const robin_hood::unordered_flat_set<std::int64_t> set(keys.begin(), keys.end());
    for (std::size_t row = 0; row < out.size(); ++row) {
        out[row] = static_cast<std::uint8_t>(set.contains(key_at(row)));
    }
}

/// `membership` of text, whose list holds strings or views of them.
template <typename Text>
auto text_membership(const ColumnValue& column, std::size_t begin, const std::vector<Text>& values,
                     std::span<std::uint8_t> out) -> bool {
    const auto* text = std::get_if<Column<std::string>>(&column);
    if (text != nullptr && values.size() < kMinHashed) {
        for (std::size_t row = 0; row < out.size(); ++row) {
            const std::string_view value = (*text)[begin + row];
            out[row] = static_cast<std::uint8_t>(std::ranges::any_of(
                values, [value](const Text& wanted) { return value == wanted; }));
        }
        return true;
    }
    const robin_hood::unordered_set<std::string_view> set(values.begin(), values.end());
    if (const auto* cat = std::get_if<Column<Categorical>>(&column)) {
        const auto& dict = cat->dictionary();
        std::vector<std::uint8_t> code_ok(dict.size(), 0U);
        for (std::size_t code = 0; code < dict.size(); ++code) {
            code_ok[code] = static_cast<std::uint8_t>(set.contains(std::string_view{dict[code]}));
        }
        const auto* codes = cat->codes_data() + begin;
        for (std::size_t row = 0; row < out.size(); ++row) {
            out[row] = code_ok[static_cast<std::size_t>(codes[row])];
        }
        return true;
    }
    if (text != nullptr) {
        for (std::size_t row = 0; row < out.size(); ++row) {
            out[row] = static_cast<std::uint8_t>(set.contains((*text)[begin + row]));
        }
        return true;
    }
    return false;
}

/// `membership` where the column or the list is of decimals: exact, whatever
/// the scales. A value the column's scale cannot write equals none of its rows.
template <typename T>
auto decimal_membership(const ColumnValue& column, std::size_t begin, const std::vector<T>& values,
                        std::span<std::uint8_t> out) -> bool {
    const auto view = decimal_column_view(column, begin);
    if (!view) {
        return false;
    }
    std::vector<Int128> keys;
    keys.reserve(values.size());
    for (const T& value : values) {
        DecimalValue exact;
        if constexpr (std::is_same_v<T, DecimalValue>) {
            exact = value;
        } else if constexpr (std::is_same_v<T, std::int64_t>) {
            exact = DecimalValue{.units = Int128{value}, .type = decimal::kInt64Type};
        } else {
            auto read = decimal::literal_from_double(value);
            if (!read) {
                return false;
            }
            exact = *read;
        }
        Int128 units = 0;
        if (decimal::rescale(exact.units, exact.type.scale, view->type.scale, units) &&
            decimal::compare(units, view->type.scale, exact.units, exact.type.scale) == 0) {
            keys.push_back(units);
        }
    }
    std::ranges::sort(keys);
    for (std::size_t row = 0; row < out.size(); ++row) {
        out[row] = static_cast<std::uint8_t>(std::ranges::binary_search(keys, view->units(row)));
    }
    return true;
}

/// Whether each of `out`'s rows, from `begin` of `column`, equals a value of the
/// list, looked up in one pass however long the list is:
///   - text over a Categorical column: a byte-per-dictionary-code table;
///   - text over a String column: a hash set of the values;
///   - numbers, dates and timestamps: `membership_mask`. A comparison of an
///     Int64 with a Float64 is one of Float64s, and a NaN equals a NaN only
///     under `NaNsEqualAndGreatest`.
/// False where `==` could not compare the two.
template <typename... Lists>
auto membership(const ColumnValue& column, std::size_t begin, const std::variant<Lists...>& list,
                std::span<std::uint8_t> out, ir::FloatComparison policy) -> bool {
    return std::visit(
        [&]<typename T>(const std::vector<T>& values) -> bool {
            std::vector<std::int64_t> keys;
            const auto collect = [&](const auto& key_of) {
                keys.reserve(values.size());
                for (const auto& value : values) {
                    keys.push_back(key_of(value));
                }
            };
            if constexpr (std::is_same_v<T, std::string> || std::is_same_v<T, std::string_view>) {
                return text_membership(column, begin, values, out);
            } else if constexpr (std::is_same_v<T, bool>) {
                const auto* bools = std::get_if<Column<bool>>(&column);
                if (bools == nullptr) {
                    return false;
                }
                const bool with_true = std::ranges::find(values, true) != values.end();
                const bool with_false = std::ranges::find(values, false) != values.end();
                for (std::size_t row = 0; row < out.size(); ++row) {
                    out[row] =
                        static_cast<std::uint8_t>((*bools)[begin + row] ? with_true : with_false);
                }
                return true;
            } else if constexpr (std::is_same_v<T, Date>) {
                const auto* dates = std::get_if<Column<Date>>(&column);
                if (dates == nullptr) {
                    return false;
                }
                collect([](Date value) { return std::int64_t{value.days}; });
                const Date* data = dates->data() + begin;
                membership_mask(
                    keys, [&](std::size_t row) { return std::int64_t{data[row].days}; }, out);
                return true;
            } else if constexpr (std::is_same_v<T, Timestamp>) {
                const auto* stamps = std::get_if<Column<Timestamp>>(&column);
                if (stamps == nullptr) {
                    return false;
                }
                collect([](Timestamp value) { return value.nanos; });
                const Timestamp* data = stamps->data() + begin;
                membership_mask(keys, [&](std::size_t row) { return data[row].nanos; }, out);
                return true;
            } else if constexpr (std::is_same_v<T, DecimalValue>) {
                return decimal_membership(column, begin, values, out);
            } else {
                static_assert(std::is_same_v<T, std::int64_t> || std::is_same_v<T, double>);
                if (std::holds_alternative<Column<Decimal>>(column)) {
                    return decimal_membership(column, begin, values, out);
                }
                const auto* ints = std::get_if<Column<std::int64_t>>(&column);
                const auto* doubles = std::get_if<Column<double>>(&column);
                if (ints == nullptr && doubles == nullptr) {
                    return false;
                }
                if constexpr (std::is_same_v<T, std::int64_t>) {
                    if (ints != nullptr) {
                        const IntegerView view = ints->integer_view();
                        membership_mask(
                            values, [&](std::size_t row) { return view[begin + row]; }, out);
                        return true;
                    }
                }
                keys.reserve(values.size());
                for (const T value : values) {
                    if (const auto real = static_cast<double>(value);
                        !std::isnan(real) || policy == ir::FloatComparison::NaNsEqualAndGreatest) {
                        keys.push_back(equality_bits(real));
                    }
                }
                if (ints != nullptr) {
                    const IntegerView view = ints->integer_view();
                    membership_mask(
                        keys,
                        [&](std::size_t row) {
                            return equality_bits(static_cast<double>(view[begin + row]));
                        },
                        out);
                } else {
                    const double* data = doubles->data() + begin;
                    membership_mask(
                        keys, [&](std::size_t row) { return equality_bits(data[row]); }, out);
                }
                return true;
            }
        },
        list);
}

/// Evaluate an IN-list spelled as an OR-chain in one pass instead of one mask
/// per arm. Short lists keep the generic path, whose per-arm comparisons
/// vectorize, except over a Categorical column.
auto try_in_list_mask(const ir::Expr& expr, const PredicateInput& input,
                      const ScalarRegistry* scalars, RowRange rows) -> std::optional<Mask> {
    const auto in_list = try_extract_in_list(expr, scalars);
    if (!in_list.has_value()) {
        return std::nullopt;
    }
    const auto* entry = input.find(in_list->column->name);
    if (entry == nullptr) {
        return std::nullopt;
    }
    if (!std::holds_alternative<Column<Categorical>>(*entry->column) &&
        std::visit([](const auto& values) { return values.size() < kMinHashed; },
                   in_list->values)) {
        return std::nullopt;
    }
    Mask mask;
    mask.value.resize(rows.count);
    if (!membership(*entry->column, rows.begin, in_list->values, mask.value,
                    ir::FloatComparison::IEEE)) {
        return std::nullopt;
    }
    mask.apply_validity(entry->validity.has_value() ? &*entry->validity : nullptr, rows.begin,
                        rows.count);
    return mask;
}

/// `is_in(x, list)`, with `x` evaluated to `value`.
auto is_in_mask(const ColResult& value, const ir::Expr& list, std::size_t rows,
                ir::FloatComparison policy) -> std::expected<Mask, std::string> {
    const auto* literal = std::get_if<ir::Literal>(&list.node);
    const auto* values =
        literal != nullptr ? std::get_if<ir::ValueListPtr>(&literal->value) : nullptr;
    if (values == nullptr) {
        return std::unexpected("is_in: the second argument must be a list of values");
    }
    Mask mask;
    mask.value.resize(rows);
    // A list with no values has no type to disagree about.
    if ((*values)->size() == 0) {
        std::ranges::fill(mask.value, std::uint8_t{0});
    } else if (!membership(deref_col(value), value.offset, (*values)->values, mask.value, policy)) {
        return std::unexpected(
            "is_in: the values of the list are of another type than the first "
            "argument");
    }
    mask.apply_validity(value.get_validity(), value.offset, rows);
    return mask;
}

}  // namespace

namespace {

/// `null_if_nan(column) op literal` over a Float64 column, read off the column:
/// without a Table, and without a copy of the column to compare.
auto compare_nan_as_null(const ir::CompareExpr& node, const PredicateInput& input, RowRange rows)
    -> std::optional<std::expected<Mask, std::string>> {
    const auto* literal = std::get_if<ir::Literal>(&node.right->node);
    const auto* call = std::get_if<ir::CallExpr>(&node.left->node);
    if (literal == nullptr || call == nullptr || call->callee != "null_if_nan" ||
        call->args.size() != 1 || !call->named_args.empty()) {
        return std::nullopt;
    }
    const auto* ref = ir::as_column_ref(*call->args.front());
    const auto* entry = ref == nullptr ? nullptr : input.find(ref->name);
    const auto* values =
        entry == nullptr ? nullptr : std::get_if<Column<double>>(entry->column.get());
    if (values == nullptr || entry->validity.poison != nullptr) {
        return std::nullopt;
    }
    const std::size_t n = rows.count;
    auto mask = compare_col_scalar(node.op, *entry->column, rows.begin, literal->value, n,
                                   entry->validity.has_value() ? &*entry->validity : nullptr,
                                   node.float_comparison);
    if (!mask.has_value()) {
        return mask;
    }
    const double* data = values->data() + rows.begin;
    std::size_t missing = 0;
    for (std::size_t row = 0; row < n; ++row) {
        missing += static_cast<std::size_t>(std::isnan(data[row]));
    }
    if (missing != 0) {
        if (!mask->valid.has_value()) {
            mask->valid.emplace(n, std::uint8_t{1});
        }
        std::uint8_t* valid = mask->valid->data();
        for (std::size_t row = 0; row < n; ++row) {
            valid[row] &= static_cast<std::uint8_t>(!std::isnan(data[row]));
        }
    }
    return mask;
}

}  // namespace

// Compute a boolean Mask for all n rows, with 3-valued logic (3VL) for nulls.
// valid==nullopt means all rows are valid (common non-null path, zero overhead).
auto compute_mask(const ir::Expr& expr, const PredicateInput& input, const ScalarRegistry* scalars,
                  RowRange rows, const ExternRegistry* externs, std::optional<ir::Duration> window,
                  bool window_aligned) -> std::expected<Mask, std::string> {
    if (auto bound = bind_filter_constants(
            expr, scalars, [&](const std::string& name) { return input.find(name) != nullptr; })) {
        return compute_mask(*bound, input, scalars, rows, externs, window, window_aligned);
    }
    const std::size_t n = rows.count;
    return std::visit(
        [&](const auto& node) -> std::expected<Mask, std::string> {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::CompareExpr>) {
                if (node.op == ir::CompareOp::In) {
                    auto value = eval_value_vec(*node.left, input, scalars, rows, window,
                                                window_aligned, externs);
                    if (!value) {
                        return std::unexpected(value.error());
                    }
                    return is_in_mask(*value, *node.right, n, node.float_comparison);
                }
                if (auto error = predicate_unit_error(node, input, scalars)) {
                    return std::unexpected(std::move(*error));
                }
                // Fast path: row-local numeric arithmetic compared to a literal.
                // This avoids materializing expressions such as `price * qty`
                // when the filter only needs the final keep/drop mask.
                if (auto spec = try_extract_numeric_arith_cmp_spec(node, input, rows.begin);
                    spec.has_value()) {
                    Mask fused;
                    fused.value.resize(n);
                    const bool zero_divisor =
                        dispatch_numeric_arith_cmp_kernel(*spec, fused.value.data(), n);
                    null_zero_divisor_rows(*spec, zero_divisor, fused, n);
                    return fused;
                }
                // Fast path: a column whose NaNs count as null, op literal.
                if (auto cleaned = compare_nan_as_null(node, input, rows)) {
                    return std::move(*cleaned);
                }
                // Fast path: column/expr op literal (no broadcast needed).
                if (const auto* lit = std::get_if<ir::Literal>(&node.right->node)) {
                    auto lhs = eval_value_vec(*node.left, input, scalars, rows, window,
                                              window_aligned, externs);
                    if (!lhs)
                        return std::unexpected(lhs.error());
                    return compare_col_scalar(node.op, deref_col(*lhs), lhs->offset, lit->value, n,
                                              lhs->get_validity(), node.float_comparison);
                }
                // Fast path: literal op column/expr (flip the operator).
                if (const auto* lit = std::get_if<ir::Literal>(&node.left->node)) {
                    auto rhs = eval_value_vec(*node.right, input, scalars, rows, window,
                                              window_aligned, externs);
                    if (!rhs)
                        return std::unexpected(rhs.error());
                    return compare_col_scalar(flip_cmp(node.op), deref_col(*rhs), rhs->offset,
                                              lit->value, n, rhs->get_validity(),
                                              node.float_comparison);
                }
                // General: both sides are column expressions.
                auto lhs = eval_value_vec(*node.left, input, scalars, rows, window, window_aligned,
                                          externs);
                if (!lhs)
                    return std::unexpected(lhs.error());
                auto rhs = eval_value_vec(*node.right, input, scalars, rows, window, window_aligned,
                                          externs);
                if (!rhs)
                    return std::unexpected(rhs.error());
                auto res =
                    compare_vec(node.op, deref_col(*lhs), lhs->offset, deref_col(*rhs), rhs->offset,
                                n, lhs->get_validity(), rhs->get_validity(), node.float_comparison);
                return res;
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                if (node.op == ir::LogicalOp::Not) {
                    // NOT null = null; NOT true = false; NOT false = true
                    auto mask = compute_mask(*node.left, input, scalars, rows, externs, window,
                                             window_aligned);
                    if (!mask)
                        return std::unexpected(mask.error());
                    for (auto& v : mask->value)
                        v ^= 1U;
                    // valid stays as-is (null propagates)
                    return std::move(*mask);
                }
                const bool is_and = node.op == ir::LogicalOp::And;
                // Fast path: an IN-list (`col == a || col == b || …` on one
                // categorical column) is a membership test, not a chain of
                // independent ORs — one pass, no mask per arm.
                if (!is_and) {
                    if (auto in_mask = try_in_list_mask(expr, input, scalars, rows);
                        in_mask.has_value()) {
                        return std::move(*in_mask);
                    }
                }
                // Fast path: two numeric (column cmp literal) terms without nulls.
                // Evaluate both comparisons and combine in a single pass.
                if (auto lspec = try_extract_numeric_cmp_spec(*node.left, input, rows.begin);
                    lspec.has_value()) {
                    if (auto rspec = try_extract_numeric_cmp_spec(*node.right, input, rows.begin);
                        rspec.has_value()) {
                        Mask fused;
                        fused.value.resize(n);
                        uint8_t* out = fused.value.data();
                        if (is_and) {
                            dispatch_numeric_cmp_pair_kernel<true>(*lspec, *rspec, out, n);
                        } else {
                            dispatch_numeric_cmp_pair_kernel<false>(*lspec, *rspec, out, n);
                        }
                        return fused;
                    }
                }
                // Fast path: a wider conjunction of such terms, or one the pair
                // kernel does not take (compact Int32, NaN ordering).
                if (is_and) {
                    if (auto leaves = try_fused_conjunction(expr, input, rows.begin)) {
                        Mask fused;
                        fused.value.resize(n);
                        for (std::size_t first = 0; first < n; first += kFusedBlockRows) {
                            fused_conjunction_block(*leaves, first,
                                                    std::min(kFusedBlockRows, n - first),
                                                    fused.value.data() + first);
                        }
                        return fused;
                    }
                }

                // 3VL AND/OR (see truth tables): combine values, then recompute
                // validity so a known-false (AND) / known-true (OR) on either
                // side makes the row definitively valid.
                auto left =
                    compute_mask(*node.left, input, scalars, rows, externs, window, window_aligned);
                if (!left)
                    return std::unexpected(left.error());
                auto right = compute_mask(*node.right, input, scalars, rows, externs, window,
                                          window_aligned);
                if (!right)
                    return std::unexpected(right.error());
                // Raw pointers and a local count: a byte store through the
                // vector's operator[] may alias its data pointer and n, which
                // would then be reloaded every row and block vectorization.
                const std::size_t count = n;
                uint8_t* out = left->value.data();
                const uint8_t* lp = out;
                const uint8_t* rp = right->value.data();
                // Validity FIRST: it reads each side's own value, and the
                // combined value is written over the left side's in place.
                // In the other order `true AND null` read the combined 0 as a
                // known-false left side and came out a valid false (SPEC 3.5:
                // it is null).
                if (left->valid || right->valid) {
                    if (!left->valid)
                        left->valid.emplace(n, uint8_t{1});
                    if (!right->valid)
                        right->valid.emplace(n, uint8_t{1});
                    uint8_t* out_valid = left->valid->data();
                    const uint8_t* lval = out_valid;
                    const uint8_t* rval = right->valid->data();
                    // One loop per operator: a branch inside would leave a
                    // conditional byte store per arm, which does not vectorize.
                    if (is_and) {
                        for (std::size_t i = 0; i < count; ++i) {
                            // definitively false if either side is a known false
                            const uint8_t a_false = lval[i] & (1U - lp[i]);
                            const uint8_t b_false = rval[i] & (1U - rp[i]);
                            out_valid[i] = (lval[i] & rval[i]) | a_false | b_false;
                        }
                    } else {
                        for (std::size_t i = 0; i < count; ++i) {
                            // definitively true if either side is a known true
                            const uint8_t a_true = lval[i] & lp[i];
                            const uint8_t b_true = rval[i] & rp[i];
                            out_valid[i] = (lval[i] & rval[i]) | a_true | b_true;
                        }
                    }
                }
                for (std::size_t i = 0; i < count; ++i)
                    out[i] = is_and ? (lp[i] & rp[i]) : (lp[i] | rp[i]);
                return std::move(*left);
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                // IS NULL / IS NOT NULL: test the operand column's validity.
                // Always produces a valid Bool (never null itself).
                const bool want_null = !node.negated;
                const auto* col_node = std::get_if<ir::ColumnRef>(&node.operand->node);
                const auto* col_entry = (col_node == nullptr || col_node->lexical)
                                            ? nullptr
                                            : input.find(col_node->name);
                if (col_entry != nullptr) {
                    // A column of the input: read its bitmap directly.
                    const ValidityBitmap* bm =
                        col_entry->validity.has_value() ? &*col_entry->validity : nullptr;
                    Mask m;
                    m.value.resize(n);
                    // No validity bitmap → every row is valid, one constant fill.
                    // fill_n, not memset: with no rows the buffer is null.
                    if (bm == nullptr) {
                        std::fill_n(m.value.data(), n, want_null ? 0 : 1);
                        return m;
                    }
                    // Expand the bitmap a word at a time, at any offset and
                    // for an adopted Arrow slice too: probing bit by bit
                    // through `operator[]` re-tests for an external buffer on
                    // every row, and this mask is the whole of
                    // `where is_null(x) ...`.
                    unpack_validity_bytes(*bm, rows.begin, n, m.value.data());
                    if (want_null) {
                        flip_mask_bytes(m.value.data(), n);
                    }
                    return m;
                }
                if (std::holds_alternative<ir::CompareExpr>(node.operand->node) ||
                    std::holds_alternative<ir::LogicalExpr>(node.operand->node)) {
                    // A predicate is null where its mask is.
                    auto tested = compute_mask(*node.operand, input, scalars, rows, externs, window,
                                               window_aligned);
                    if (!tested) {
                        return std::unexpected(std::move(tested.error()));
                    }
                    if (!tested->valid.has_value()) {
                        std::fill_n(tested->value.data(), n, want_null ? 0 : 1);
                        return std::move(*tested);
                    }
                    std::copy_n(tested->valid->data(), n, tested->value.data());
                    tested->valid.reset();
                    if (want_null) {
                        flip_mask_bytes(tested->value.data(), n);
                    }
                    return std::move(*tested);
                }
                // Any other operand -- a scalar binding, arithmetic, a call --
                // is evaluated as a value, with its validity, and tested on
                // that: `(a + 1) is null`, `n is null` for a null scalar `n`.
                auto val = eval_value_vec(*node.operand, input, scalars, rows, window,
                                          window_aligned, externs);
                if (!val) {
                    return std::unexpected(val.error());
                }
                Mask m;
                m.value.resize(n);
                const ValidityBitmap* bm = val->get_validity();
                if (bm == nullptr) {
                    std::fill_n(m.value.data(), n, want_null ? 0 : 1);
                    return m;
                }
                unpack_validity_bytes(*bm, val->offset, n, m.value.data());
                if (want_null) {
                    flip_mask_bytes(m.value.data(), n);
                }
                return m;
            } else {
                if constexpr (std::is_same_v<T, ir::CallExpr>) {
                    // `is_nan(<Float64 column>)`, read straight off the column:
                    // no Table is needed, so a chunk predicate can use it, and
                    // no Bool column is built only to be unpacked again. A null
                    // input stays null. A column carrying poison takes the
                    // general path below, which keeps it on its rows.
                    if (node.callee == "is_nan" && node.args.size() == 1) {
                        const auto* ref = ir::as_column_ref(*node.args.front());
                        const auto* entry = ref == nullptr ? nullptr : input.find(ref->name);
                        const auto* values = entry == nullptr
                                                 ? nullptr
                                                 : std::get_if<Column<double>>(entry->column.get());
                        if (values != nullptr && entry->validity.poison == nullptr) {
                            Mask m;
                            m.value.resize(n);
                            const double* data = values->data();
                            for (std::size_t i = 0; i < n; ++i) {
                                m.value[i] = std::isnan(data[rows.begin + i]) ? 1 : 0;
                            }
                            m.apply_validity(
                                entry->validity.has_value() ? &*entry->validity : nullptr,
                                rows.begin, n);
                            return m;
                        }
                    }
                }
                // ColumnRef, Literal, BinaryExpr, CallExpr, RankExpr are not
                // structurally boolean (compare/logical/is-null), but may still
                // evaluate to a Bool-typed column — e.g. a bare boolean column
                // reference (`filter is_manual`) or a Bool-returning scalar
                // builtin (`filter is_nan(x)`). Evaluate and check the result
                // type before giving up.
                auto val =
                    eval_value_vec(expr, input, scalars, rows, window, window_aligned, externs);
                if (!val)
                    return std::unexpected(val.error());
                const auto* bcol = std::get_if<Column<bool>>(&deref_col(*val));
                if (bcol == nullptr) {
                    return std::unexpected("filter: not a boolean expression");
                }
                Mask m;
                m.value.resize(n);
                for (std::size_t i = 0; i < n; ++i)
                    m.value[i] = static_cast<uint8_t>((*bcol)[val->offset + i]);
                m.apply_validity(val->get_validity(), val->offset, n);
                return m;
            }
        },
        expr.node);
}

auto compute_mask(const ir::Expr& expr, const Table& table, const ScalarRegistry* scalars,
                  RowRange rows, const ExternRegistry* externs)
    -> std::expected<Mask, std::string> {
    return compute_mask(expr, PredicateInput{table}, scalars, rows, externs);
}

namespace {

// Yields the *source* row index of every selected row, so a gather reads the
// right rows whether or not the range starts at 0.
template <typename Fn>
void for_each_selected_row(const FilterSelection& sel, RowRange rows, const Fn& fn) {
    for (std::size_t w = 0; w < sel.keep_words.size(); ++w) {
        std::uint64_t bits = sel.keep_words[w];
        const std::size_t base = rows.begin + (w * 64);
        while (bits != 0) {
            const int bit = std::countr_zero(bits);
            fn(base + static_cast<std::size_t>(bit));
            bits &= (bits - 1);
        }
    }
}

}  // namespace

auto compute_filter_selection(const PredicateInput& input, const ir::Expr& predicate,
                              const ScalarRegistry* scalars, RowRange rows, std::size_t row_limit,
                              const ExternRegistry* externs)
    -> std::expected<FilterSelection, std::string> {
    const auto bound = bind_filter_constants(
        predicate, scalars, [&](const std::string& name) { return input.find(name) != nullptr; });
    const ir::Expr& expr = bound ? *bound : predicate;

    // `n` and every index below are range-relative: the mask and the keep-word
    // blocks are both dense.
    const std::size_t n = rows.count;

    // Block-wise compaction: keep bits per 64-row chunk + popcount for out size.
    // When `row_limit` is non-zero, stop scanning after we've accumulated that
    // many kept rows — any suffix words stay zero and gather skips them.
    FilterSelection sel;
    const std::size_t n_words = (n + 63) / 64;
    sel.keep_words.assign(n_words, 0);
    // Records word `w`'s keep bits; true once `row_limit` rows are kept.
    const auto keep_word = [&](std::size_t w, std::uint64_t bits) -> bool {
        const auto block_kept = static_cast<std::size_t>(std::popcount(bits));
        if (row_limit != 0 && sel.kept + block_kept >= row_limit) {
            // Trim this block's high-order keep bits so we emit exactly
            // `row_limit - kept` more rows and then stop.
            std::size_t remaining = row_limit - sel.kept;
            std::uint64_t trimmed = 0;
            std::uint64_t b = bits;
            while (remaining > 0 && b != 0) {
                trimmed |= b & (~b + 1);  // lowest set bit
                b &= b - 1;
                --remaining;
            }
            sel.keep_words[w] = trimmed;
            sel.kept = row_limit;
            return true;
        }
        sel.keep_words[w] = bits;
        sel.kept += block_kept;
        return false;
    };

    // Sorted rows: only the keep words the search cannot rule out are
    // evaluated, in whole words; the rest stay zero.
    std::size_t first_word = 0;
    if (const RowRange cut = sorted_filter_range(input, expr, rows); cut.count != n) {
        first_word = (cut.begin - rows.begin) / 64;
        const std::size_t first_row = first_word * 64;
        const std::size_t end_row =
            cut.count == 0 ? first_row : std::min(n, ((cut.end() - rows.begin + 63) / 64) * 64);
        rows = {.begin = rows.begin + first_row, .count = end_row - first_row};
    }
    const std::size_t scanned = rows.count;
    // A fused conjunction packs each block's mask while it is still in L1: no
    // mask for the whole range is written and read back.
    if (auto leaves = try_fused_conjunction(expr, input, rows.begin)) {
        std::array<std::uint8_t, kFusedBlockRows> block{};
        for (std::size_t first = 0; first < scanned; first += kFusedBlockRows) {
            const std::size_t count = std::min(kFusedBlockRows, scanned - first);
            fused_conjunction_block(*leaves, first, count, block.data());
            for (std::size_t base = 0; base < count; base += 64) {
                const std::size_t lim = std::min<std::size_t>(64, count - base);
                if (keep_word(first_word + ((first + base) / 64),
                              pack_nonzero_bytes(block.data() + base, lim))) {
                    return sel;
                }
            }
        }
        return sel;
    }

    auto mask_result = compute_mask(expr, input, scalars, rows, externs);
    if (!mask_result) {
        return std::unexpected(mask_result.error());
    }

    // 3VL: keep row iff value[i]==1 AND (no valid vector OR valid[i]==1)
    const uint8_t* mp = mask_result->value.data();
    const uint8_t* vp = mask_result->valid ? mask_result->valid->data() : nullptr;
    for (std::size_t w = 0; w * 64 < scanned; ++w) {
        const std::size_t base = w * 64;
        const std::size_t lim = std::min<std::size_t>(64, scanned - base);
        std::uint64_t bits = pack_nonzero_bytes(mp + base, lim);
        if (vp != nullptr) {
            bits &= pack_nonzero_bytes(vp + base, lim);
        }
        if (keep_word(first_word + w, bits)) {
            break;
        }
    }
    return sel;
}

auto compute_filter_selection(const Table& input, const ir::Expr& predicate,
                              const ScalarRegistry* scalars, RowRange rows, std::size_t row_limit,
                              const ExternRegistry* externs)
    -> std::expected<FilterSelection, std::string> {
    return compute_filter_selection(PredicateInput{input}, predicate, scalars, rows, row_limit,
                                    externs);
}

auto build_filter_output_layout(const Table& input, const std::vector<ir::ColumnRef>* project)
    -> std::expected<FilterOutputLayout, std::string> {
    FilterOutputLayout layout;
    if (project == nullptr) {
        layout.output.columns.reserve(input.columns.size());
        layout.src_of_dst.reserve(input.columns.size());
        for (std::size_t i = 0; i < input.columns.size(); ++i) {
            const auto& entry = input.columns[i];
            layout.output.add_column(entry.name, make_empty_like(*entry.column));
            layout.src_of_dst.push_back(i);
        }
        return layout;
    }
    layout.output.columns.reserve(project->size());
    layout.src_of_dst.reserve(project->size());
    for (const auto& col : *project) {
        const auto it = input.index.find(col.name);
        if (it == input.index.end() && ir::is_optional_hidden_column(col.name)) {
            continue;
        }
        if (it == input.index.end()) {
            return std::unexpected("select column not found: " + col.name);
        }
        const auto& entry = input.columns[it->second];
        layout.output.add_column(entry.name, make_empty_like(*entry.column));
        layout.src_of_dst.push_back(it->second);
    }
    return layout;
}

void count_selected_chars(const Table& input, const std::vector<std::size_t>& src_of_dst,
                          const FilterSelection& sel, RowRange rows,
                          std::vector<std::size_t>& chars) {
    for (std::size_t d = 0; d < src_of_dst.size(); ++d) {
        const auto* src =
            std::get_if<Column<std::string>>(input.columns[src_of_dst[d]].column.get());
        if (src == nullptr) {
            continue;
        }
        const uint32_t* src_off = src->offsets_data();
        std::size_t total = 0;
        for_each_selected_row(sel, rows,
                              [&](std::size_t si) { total += src_off[si + 1] - src_off[si]; });
        chars[d] += total;
    }
}

void presize_filter_output(Table& output, const Table& input,
                           const std::vector<std::size_t>& src_of_dst, std::size_t rows_total,
                           const std::vector<std::size_t>& chars_total) {
    for (std::size_t d = 0; d < output.columns.size(); ++d) {
        std::visit(
            [&](auto& dst) {
                using ColT = std::decay_t<decltype(dst)>;
                if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                    dst.resize_for_gather(rows_total, chars_total[d]);
                    // Row 0 starts at byte 0; every gather then writes only the
                    // *end* offset of each row it produces, so this one entry
                    // is what makes the offsets array well-formed no matter how
                    // the rows are divided up.
                    dst.offsets_data()[0] = 0;
                } else if constexpr (std::is_same_v<ColT, Column<Categorical>> ||
                                     (!std::is_same_v<ColT, Column<bool>> &&
                                      ::ibex::detail::overwrite_safe_v<
                                          typename ColT::value_type>)) {
                    // Every output row is written by exactly one gather, so
                    // value-initializing here would be a wasted pass over the
                    // whole column.
                    kernel::presize_fixed_width_gather(
                        dst, std::get<ColT>(*input.columns[src_of_dst[d]].column), rows_total);
                } else {
                    // Bool must be zero-filled: the bit appender ORs into its
                    // destination word rather than assigning it.
                    dst.resize(rows_total);
                }
            },
            *output.columns[d].column);
        if (input.columns[src_of_dst[d]].validity.has_value()) {
            output.columns[d].validity.emplace(rows_total, false);
        }
    }
}

void gather_selection_into(Table& output, const Table& input,
                           const std::vector<std::size_t>& src_of_dst, const FilterSelection& sel,
                           RowRange rows, GatherDest dst) {
    for (std::size_t d = 0; d < output.columns.size(); ++d) {
        const auto& src_entry = input.columns[src_of_dst[d]];
        auto& dst_entry = output.columns[d];
        const std::size_t char_base = dst.char_base == nullptr ? 0 : (*dst.char_base)[d];
        std::visit(
            [&](const auto& src) {
                using ColT = std::decay_t<decltype(src)>;
                auto* out = std::get_if<ColT>(dst_entry.column.get());
                if (out == nullptr) {
                    invariant_violation(
                        "filter_table: source/destination gather column type mismatch");
                }
                if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                    // Codes are a flat int32 array (CONTRACTS.md §1: one
                    // shared dictionary, codes copied verbatim), so the
                    // categorical gather IS the fixed-width kernel over codes.
                    using Code = Column<Categorical>::code_type;
                    kernel::gather_selected(
                        kernel::ColumnView<Code>(src.codes_data(), src.size(), nullptr),
                        kernel::Selection{kernel::RowWordBlocks{
                            .words = sel.keep_words.data(),
                            .word_count = sel.keep_words.size(),
                            .row_base = rows.begin,
                        }},
                        kernel::OutputSpan<Code>{
                            .data = out->codes_data(), .begin = dst.row, .count = sel.kept});
                } else if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                    kernel::gather_selected_strings(
                        kernel::StringView{.offsets = src.offsets_data(),
                                           .chars = src.chars_data(),
                                           .rows = src.size()},
                        kernel::Selection{kernel::RowWordBlocks{
                            .words = sel.keep_words.data(),
                            .word_count = sel.keep_words.size(),
                            .row_base = rows.begin,
                        }},
                        kernel::StringOutputSpan{
                            .offsets = out->offsets_data(),
                            .chars = out->chars_data(),
                            .begin = dst.row,
                            .count = sel.kept,
                            .char_base = static_cast<std::uint32_t>(char_base)});
                } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                    kernel::gather_selected_bool(
                        kernel::BoolView(src),
                        kernel::Selection{kernel::RowWordBlocks{
                            .words = sel.keep_words.data(),
                            .word_count = sel.keep_words.size(),
                            .row_base = rows.begin,
                        }},
                        kernel::BoolOutputSpan{
                            .words = out->words_data(), .begin = dst.row, .count = sel.kept});
                } else {
                    kernel::gather_selected_column(src, *out,
                                                   kernel::Selection{kernel::RowWordBlocks{
                                                       .words = sel.keep_words.data(),
                                                       .word_count = sel.keep_words.size(),
                                                       .row_base = rows.begin,
                                                   }},
                                                   dst.row, sel.kept);
                }
            },
            *src_entry.column);

        // Validity travels with the same selected row set.  The kernel leaves
        // false bits clear in the zero-filled destination, making its writes
        // monotonic and therefore safe at shared output-word boundaries.
        if (src_entry.validity.has_value()) {
            if (!dst_entry.validity.has_value()) {
                // The presize pass emplaces the destination validity under the
                // same src-has-validity condition, so this holds once presize
                // has run -- but the compiler cannot see across the two calls.
                invariant_violation(
                    "filter_table: destination validity missing where source has it");
            }
            kernel::gather_selected_validity(
                kernel::ValidityView(*src_entry.validity),
                kernel::Selection{kernel::RowWordBlocks{
                    .words = sel.keep_words.data(),
                    .word_count = sel.keep_words.size(),
                    .row_base = rows.begin,
                }},
                kernel::BoolOutputSpan{.words = dst_entry.validity->words_data(),
                                       .begin = dst.row,
                                       .count = sel.kept});
        }
        // Poison travels with the same rows. Disjoint writers add theirs in
        // any order; a parallel gather is serial when a source is poisoned
        // (filter_gather_is_thread_safe).
        poison::add(dst_entry.validity.poison,
                    poison::select_words(src_entry.validity.poison, sel.keep_words.data(),
                                         sel.keep_words.size(), rows.begin, dst.row));
    }
}

auto filter_gather_is_thread_safe(const Table& input, const std::vector<std::size_t>& src_of_dst)
    -> bool {
    // Listed per column kind rather than answered once, so that adding a
    // variant alternative defaults it to "not safe" and costs a fallback to the
    // ordered merger — never a silent data race. Every kind below either stores
    // at least one addressable unit per row (disjoint rows are then disjoint
    // memory) or is bit-packed and written through `or_bits_into_word`.
    // A poisoned column is not: its poison set is one shared value.
    if (std::ranges::any_of(src_of_dst, [&](std::size_t src_idx) {
            return input.columns[src_idx].validity.poisoned();
        })) {
        return false;
    }
    return std::ranges::all_of(src_of_dst, [&](std::size_t src_idx) {
        return std::visit(
            [](const auto& col) {
                using ColT = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<ColT, Column<bool>>) {
                    return true;  // bit-packed; shared-word rule
                } else if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                    return true;  // one offset per row, disjoint byte slabs
                } else if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                    return true;  // one code per row
                } else if constexpr (std::is_trivially_copyable_v<typename ColT::value_type>) {
                    return true;  // one value per row
                } else {
                    return false;
                }
            },
            *input.columns[src_idx].column);
    });
}

auto filter_table_selection(const Table& input, const FilterSelection& selection,
                            const std::vector<ir::ColumnRef>* project, RowRange rows)
    -> std::expected<Table, std::string> {
    auto layout = build_filter_output_layout(input, project);
    if (!layout) {
        return std::unexpected(std::move(layout.error()));
    }

    // This filter owns its whole output, so it is both the only writer and the
    // one that sizes it: count, presize, gather at offset zero. A parallel
    // filter runs the same three steps, but sizes once for every morsel and
    // hands each a different destination.
    std::vector<std::size_t> chars(layout->output.columns.size(), 0);
    count_selected_chars(input, layout->src_of_dst, selection, rows, chars);
    presize_filter_output(layout->output, input, layout->src_of_dst, selection.kept, chars);
    gather_selection_into(layout->output, input, layout->src_of_dst, selection, rows, GatherDest{});
    layout->output.row_state = row_state::select_words(input.row_state, selection.keep_words.data(),
                                                       selection.keep_words.size(), rows.begin, 0);

    // A row-local filter preserves order and time index; a fused projection
    // keeps each only when its column survives the selection.
    apply_table_properties(
        layout->output, TableProperties::derive(
                            table_properties_of(input),
                            [&](const std::string& name) -> KeyFate {
                                return (project == nullptr || layout->output.index.contains(name))
                                           ? KeyFate::kept(name)
                                           : projected_key_fate(*project, name);
                            },
                            RowTransform::Subset));
    return std::move(layout->output);
}

namespace {

auto filter_table_impl(const Table& input, const ir::Expr& predicate,
                       const std::vector<ir::ColumnRef>* project, std::size_t row_limit,
                       const ScalarRegistry* scalars, RowRange rows, const ExternRegistry* externs)
    -> std::expected<Table, std::string> {
    auto selection = compute_filter_selection(input, predicate, scalars, rows, row_limit, externs);
    if (!selection) {
        return std::unexpected(std::move(selection.error()));
    }
    return filter_table_selection(input, *selection, project, rows);
}

}  // namespace

auto filter_table(const Table& input, const ir::Expr& predicate, const ScalarRegistry* scalars,
                  const ExternRegistry* externs) -> std::expected<Table, std::string> {
    return filter_table_impl(input, predicate, nullptr, 0, scalars, RowRange::whole(input.rows()),
                             externs);
}

auto is_range_native_expr(const ir::Expr& expr) -> bool {
    return std::visit(
        [](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef> || std::is_same_v<T, ir::Literal>) {
                // A column ref is *the* borrowed leaf and a literal broadcasts
                // to the range's width — both range-native by construction.
                return true;
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                return is_range_native_expr(*node.left) && is_range_native_expr(*node.right);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                // `right` is null for unary Not.
                return is_range_native_expr(*node.left) &&
                       (node.right == nullptr || is_range_native_expr(*node.right));
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return is_range_native_expr(*node.operand);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                // Mirrors eval_value_vec's CallExpr branch. A whole-column
                // builtin is the one non-range-native outcome; every other call
                // goes to `evaluate_field`, which applies it over its argument
                // columns range by range -- `case` and `round` included, though
                // neither is in the value-based registry.
                const auto* fn = find_builtin(node.callee);
                if (fn == nullptr && node.callee != "round" && node.callee != "__case" &&
                    node.callee != "panic") {
                    return false;  // an extern, which this evaluator does not run
                }
                if (fn != nullptr && is_column_only(*fn)) {
                    return false;  // whole-column builtin — a range changes its answer
                }
                // A cast default can itself require the entire frame.
                if (const auto* fallback = ir::cast_default(node)) {
                    if (!is_range_native_expr(*fallback)) {
                        return false;
                    }
                }
                // A `null` arm is no value to evaluate: `case` and `coalesce`
                // leave the rows that take it null. Refused as an unknown
                // function, it kept every case with one on a single core.
                const bool takes_null_arms = node.callee == "__case" || node.callee == "coalesce";
                return std::ranges::all_of(node.args, [&](const auto& arg) {
                    const auto* call = std::get_if<ir::CallExpr>(&arg->node);
                    const bool null_arm =
                        call != nullptr && call->callee == "__null" && call->args.empty();
                    return (takes_null_arms && null_arm) || is_range_native_expr(*arg);
                });
            } else {
                // RankExpr and anything added later. Excluded by default, which
                // is the safe direction: a false negative only costs a gather,
                // a false positive costs O(morsels x rows).
                return false;
            }
        },
        expr.node);
}

namespace {

/// Enforce the precondition at the API boundary, so a caller that forgot the
/// gate fails here with its own name in the message rather than deep inside the
/// evaluator. Distinct from the abort in `slice_computed`: that one catches the
/// gate drifting out of step with the evaluators, this one catches not
/// consulting the gate at all.
void require_range_evaluable(const Table& input, const ir::Expr& predicate, RowRange rows) {
    if (!rows.is_whole(input.rows()) && !is_range_native_expr(predicate)) {
        invariant_violation(
            "filter_table_range: predicate is not range-native — callers passing a partial "
            "row range must check is_range_native_expr first");
    }
}

}  // namespace

auto filter_table_range(const Table& input, const ir::Expr& predicate, RowRange rows,
                        const ScalarRegistry* scalars) -> std::expected<Table, std::string> {
    require_range_evaluable(input, predicate, rows);
    // A range-native predicate calls no extern (is_range_native_expr refuses one).
    return filter_table_impl(input, predicate, nullptr, 0, scalars, rows, nullptr);
}

auto filter_project_table_range(const Table& input, const ir::Expr& predicate,
                                const std::vector<ir::ColumnRef>& columns, RowRange rows,
                                const ScalarRegistry* scalars)
    -> std::expected<Table, std::string> {
    require_range_evaluable(input, predicate, rows);
    return filter_table_impl(input, predicate, &columns, 0, scalars, rows, nullptr);
}

namespace {

// ─── Fused bounds ─────────────────────────────────────────────────────────────
//
// A filter pushed into a scan arrives as a list of conjuncts, and the generic
// path below evaluates them one at a time: a full-width mask per conjunct, then
// a remove_if over the surviving row ids. A multi-column range filter pays that
// per bound — q06 tests two bounds on l_shipdate, two on l_discount and one on
// l_quantity, so five mask passes over six million rows and five passes over a
// 48MB index vector, to keep ~1.8% of them.
//
// Fusing rewrites that into one pass. The conjuncts on each column collapse
// into a single lo/hi range (`l_discount >= 0.05 && l_discount <= 0.07` is one
// range test, not two comparisons), and every column's range is evaluated
// blockwise against the same L1-resident mask, appending survivors straight to
// the selection. Each predicate column is read exactly once and no full-width
// mask or full-width index vector is ever built.
//
// This is a pure optimization: AND is commutative and every conjunct here is
// row-local and side-effect free, so fusing and reordering cannot change which
// rows survive. Conjuncts that aren't `column <cmp> literal` over a numeric or
// time column stay in `leftover` and run on the (now much smaller) selection.

enum class BoundsKind : std::uint8_t { Int64, Double, Date, Timestamp };

struct BoundsSpec {
    BoundsKind kind{};
    const void* data = nullptr;
    const ValidityBitmap* validity = nullptr;  // null → no nulls to exclude
    std::int64_t lo_i = std::numeric_limits<std::int64_t>::min();
    std::int64_t hi_i = std::numeric_limits<std::int64_t>::max();
    double lo_d = -std::numeric_limits<double>::infinity();
    double hi_d = std::numeric_limits<double>::infinity();
    bool lo_incl = true;
    bool hi_incl = true;
    bool unsatisfiable = false;
    // Each absorbed conjunct intersects this flag. IEEE comparisons and
    // NaN-high upper/equality bounds reject NaNs; NaN-high lower bounds admit
    // them, even when the finite interval itself becomes empty.
    bool accept_nan = true;
};

template <typename T>
void tighten_lo(T& cur, bool& cur_incl, T v, bool incl) {
    if (v > cur) {
        cur = v;
        cur_incl = incl;
    } else if (v == cur && !incl) {
        cur_incl = false;
    }
}

template <typename T>
void tighten_hi(T& cur, bool& cur_incl, T v, bool incl) {
    if (v < cur) {
        cur = v;
        cur_incl = incl;
    } else if (v == cur && !incl) {
        cur_incl = false;
    }
}

// Fold one `column <op> literal` conjunct into the column's running range.
// Returns false when the literal's type doesn't match the column's, leaving the
// conjunct for the generic path rather than guessing at a conversion.
auto merge_bound(BoundsSpec& spec, ir::CompareOp op, const ir::Literal& lit,
                 ir::FloatComparison policy) -> bool {
    if (op == ir::CompareOp::Ne) {
        return false;
    }

    const bool integral = spec.kind != BoundsKind::Double;
    std::int64_t vi = 0;
    double vd = 0.0;
    if (spec.kind == BoundsKind::Int64) {
        const auto* i = std::get_if<std::int64_t>(&lit.value);
        if (i == nullptr) {
            return false;  // e.g. `int_col < 24.5` — let the generic path round it
        }
        vi = *i;
    } else if (spec.kind == BoundsKind::Date) {
        const auto* d = std::get_if<Date>(&lit.value);
        if (d == nullptr) {
            return false;
        }
        vi = d->days;
    } else if (spec.kind == BoundsKind::Timestamp) {
        const auto* t = std::get_if<Timestamp>(&lit.value);
        if (t == nullptr) {
            return false;
        }
        vi = t->nanos;
    } else {
        if (const auto* d = std::get_if<double>(&lit.value)) {
            vd = *d;
        } else if (const auto* i = std::get_if<std::int64_t>(&lit.value)) {
            vd = static_cast<double>(*i);
        } else {
            return false;
        }
        if (std::isnan(vd)) {
            return false;  // NaN literals retain their policy-aware generic path
        }
    }

    spec.accept_nan = spec.accept_nan && !integral &&
                      policy == ir::FloatComparison::NaNsEqualAndGreatest &&
                      (op == ir::CompareOp::Gt || op == ir::CompareOp::Ge);

    const bool lower = op == ir::CompareOp::Gt || op == ir::CompareOp::Ge;
    const bool upper = op == ir::CompareOp::Lt || op == ir::CompareOp::Le;
    const bool incl = op != ir::CompareOp::Gt && op != ir::CompareOp::Lt;
    if (lower || op == ir::CompareOp::Eq) {
        if (integral) {
            tighten_lo(spec.lo_i, spec.lo_incl, vi, incl);
        } else {
            tighten_lo(spec.lo_d, spec.lo_incl, vd, incl);
        }
    }
    if (upper || op == ir::CompareOp::Eq) {
        if (integral) {
            tighten_hi(spec.hi_i, spec.hi_incl, vi, incl);
        } else {
            tighten_hi(spec.hi_d, spec.hi_incl, vd, incl);
        }
    }

    // Contradictory bounds (`x > 5 && x < 3`, or `x >= 5 && x < 5`) select
    // nothing; recording that lets the whole scan short-circuit.
    if (integral) {
        spec.unsatisfiable =
            spec.lo_i > spec.hi_i || (spec.lo_i == spec.hi_i && !(spec.lo_incl && spec.hi_incl));
    } else {
        spec.unsatisfiable =
            spec.lo_d > spec.hi_d || (spec.lo_d == spec.hi_d && !(spec.lo_incl && spec.hi_incl));
    }
    return true;
}

// A membership test on a text column: `col == "x"`, `col != "x"`, or an
// OR-chain of equalities on one column — an IN-list, which is how SQL's
// `col IN (...)` reaches Ibex since there is no `in` operator.
//
// These are the other half of a pushed-down filter, and until now only the
// numeric half fused: q19 pushes `l_shipinstruct == 'DELIVER IN PERSON'` and
// `l_shipmode IN ('AIR','AIR REG')`, which cost a full-width mask for the
// first, a mask *per arm* plus a combine for the OR, and a remove_if over the
// survivors. Folding them into the same blocked pass as the ranges reads each
// column once and allocates no full-width mask at all.
//
// A Categorical column is tested against a byte per dictionary code, so the
// per-row work is one indexed load however long the IN-list is. Note a literal
// that is not in the dictionary simply matches no code — an impossible
// predicate then selects nothing, for free.
struct SetSpec {
    const Column<Categorical>* cat = nullptr;
    const Column<std::string>* str = nullptr;
    const ValidityBitmap* validity = nullptr;

    // Accumulated across conjuncts on this column before being compiled below.
    // `allowed` is only meaningful once has_allowed is set (no Eq/IN seen yet
    // means "any value"); `denied` collects the `!=` literals.
    std::vector<std::string_view> allowed;
    std::vector<std::string_view> denied;
    bool has_allowed = false;
    bool unsatisfiable = false;

    // Compiled forms.
    std::vector<std::uint8_t> code_ok;  // Categorical: indexed by dictionary code
    robin_hood::unordered_flat_set<std::string_view, StringViewHash, StringViewEq> allow_set;
    robin_hood::unordered_flat_set<std::string_view, StringViewHash, StringViewEq> deny_set;

    [[nodiscard]] auto matches(std::string_view value) const -> bool {
        if (has_allowed && !allow_set.contains(value)) {
            return false;
        }
        return deny_set.empty() || !deny_set.contains(value);
    }
};

struct BoundsPlan {
    std::vector<BoundsSpec> specs;
    std::vector<SetSpec> sets;
    std::vector<ir::Expr> leftover;
};

/// Bind a text column, or report that it is not one.
auto bind_set_column(const ColumnEntry& entry, SetSpec& spec) -> bool {
    if (const auto* c_cat = std::get_if<Column<Categorical>>(entry.column.get())) {
        spec.cat = c_cat;
    } else if (const auto* c_str = std::get_if<Column<std::string>>(entry.column.get())) {
        spec.str = c_str;
    } else {
        return false;
    }
    spec.validity = entry.validity.has_value() ? &*entry.validity : nullptr;
    return true;
}

/// Intersect this column's allowed values with `values` (an Eq or an IN-list).
/// Conjuncts AND together, so a second Eq narrows rather than widens.
void restrict_allowed(SetSpec& spec, const std::vector<std::string_view>& values) {
    if (!spec.has_allowed) {
        spec.allowed = values;
        spec.has_allowed = true;
        return;
    }
    std::vector<std::string_view> both;
    for (const auto& value : spec.allowed) {
        if (std::ranges::find(values, value) != values.end()) {
            both.push_back(value);
        }
    }
    spec.allowed = std::move(both);
    if (spec.allowed.empty()) {
        spec.unsatisfiable = true;
    }
}

/// Turn the accumulated allow/deny literals into the form the kernel reads.
void compile_set_spec(SetSpec& spec) {
    for (const auto& value : spec.allowed) {
        spec.allow_set.insert(value);
    }
    for (const auto& value : spec.denied) {
        spec.deny_set.insert(value);
    }
    if (spec.cat == nullptr) {
        return;
    }
    const auto& dict = spec.cat->dictionary();
    spec.code_ok.assign(dict.size(), 0U);
    bool any = false;
    for (std::size_t code = 0; code < dict.size(); ++code) {
        const bool ok = spec.matches(dict[code]);
        spec.code_ok[code] = static_cast<std::uint8_t>(ok);
        any = any || ok;
    }
    if (!any) {
        spec.unsatisfiable = true;
    }
}

auto build_bounds_plan(const Table& input, const std::vector<ir::Expr>& conjuncts) -> BoundsPlan {
    BoundsPlan plan;
    robin_hood::unordered_map<std::string, std::size_t> spec_of_column;
    robin_hood::unordered_map<std::string, std::size_t> set_of_column;
    plan.leftover.reserve(conjuncts.size());

    // A text column and the values it is allowed to take: an Eq, a `!=`, or an
    // OR-chain of equalities on that one column.
    const auto add_set_conjunct = [&](const ir::ColumnRef& col,
                                      const std::vector<std::string_view>& values,
                                      bool negated) -> bool {
        const auto index = input.index.find(col.name);
        if (index == input.index.end()) {
            return false;
        }
        const auto existing = set_of_column.find(col.name);
        std::size_t at = 0;
        if (existing != set_of_column.end()) {
            at = existing->second;
        } else {
            SetSpec spec;
            if (!bind_set_column(input.columns[index->second], spec)) {
                return false;  // not a text column
            }
            at = plan.sets.size();
            plan.sets.push_back(std::move(spec));
            set_of_column.emplace(col.name, at);
        }
        SetSpec& spec = plan.sets[at];
        if (negated) {
            spec.denied.insert(spec.denied.end(), values.begin(), values.end());
        } else {
            restrict_allowed(spec, values);
        }
        return true;
    };

    for (const auto& conjunct : conjuncts) {
        // Literal text values only here (no scalars), as before.
        if (auto in_list = try_extract_in_list(conjunct, nullptr); in_list.has_value()) {
            if (const auto* texts = in_list->of<std::string_view>();
                texts != nullptr && add_set_conjunct(*in_list->column, *texts, /*negated=*/false)) {
                continue;
            }
            plan.leftover.push_back(conjunct);
            continue;
        }

        auto split = split_col_cmp_lit(conjunct, /*allow_nan_high=*/true);
        if (!split.has_value()) {
            plan.leftover.push_back(conjunct);
            continue;
        }
        const auto& [col, op, lit] = *split;
        if (const auto* list = std::get_if<ir::ValueListPtr>(&lit->value)) {
            const auto* texts = std::get_if<std::vector<std::string>>(&(*list)->values);
            if (texts == nullptr ||
                !add_set_conjunct(*col, {texts->begin(), texts->end()}, /*negated=*/false)) {
                plan.leftover.push_back(conjunct);
            }
            continue;
        }
        const auto policy = std::get<ir::CompareExpr>(conjunct.node).float_comparison;

        // A text equality (or inequality) is a membership test, not a range.
        if (const auto* text = std::get_if<std::string>(&lit->value)) {
            if (policy == ir::FloatComparison::IEEE &&
                (op == ir::CompareOp::Eq || op == ir::CompareOp::Ne)) {
                const std::vector<std::string_view> values{std::string_view{*text}};
                if (add_set_conjunct(*col, values, op == ir::CompareOp::Ne)) {
                    continue;
                }
            }
            plan.leftover.push_back(conjunct);
            continue;
        }

        const auto index = input.index.find(col->name);
        if (index == input.index.end()) {
            plan.leftover.push_back(conjunct);
            continue;
        }
        const auto& entry = input.columns[index->second];

        const auto existing = spec_of_column.find(col->name);
        BoundsSpec candidate;
        if (existing != spec_of_column.end()) {
            candidate = plan.specs[existing->second];
        } else {
            const auto& column = *entry.column;
            if (const auto* c_int = std::get_if<Column<std::int64_t>>(&column)) {
                if (c_int->is_compact_int32()) {
                    plan.leftover.push_back(conjunct);
                    continue;
                }
                candidate.kind = BoundsKind::Int64;
                candidate.data = c_int->data();
            } else if (const auto* c_dbl = std::get_if<Column<double>>(&column)) {
                candidate.kind = BoundsKind::Double;
                candidate.data = c_dbl->data();
            } else if (const auto* c_date = std::get_if<Column<Date>>(&column)) {
                // Date is a single int32 field and Timestamp a single int64, so
                // their storage is the scalar array the kernels want.
                candidate.kind = BoundsKind::Date;
                candidate.data = c_date->data();
            } else if (const auto* c_ts = std::get_if<Column<Timestamp>>(&column)) {
                candidate.kind = BoundsKind::Timestamp;
                candidate.data = c_ts->data();
            } else {
                plan.leftover.push_back(conjunct);  // string/bool/categorical
                continue;
            }
            candidate.validity = entry.validity.has_value() ? &*entry.validity : nullptr;
        }

        if (!merge_bound(candidate, op, *lit, policy)) {
            plan.leftover.push_back(conjunct);
            continue;
        }
        if (existing != spec_of_column.end()) {
            plan.specs[existing->second] = candidate;
        } else {
            spec_of_column.emplace(col->name, plan.specs.size());
            plan.specs.push_back(candidate);
        }
    }

    for (auto& spec : plan.sets) {
        compile_set_spec(spec);
    }
    return plan;
}

template <typename T, bool LoIncl, bool HiIncl, bool AcceptNaN>
auto bounds_matches(T v, T lo, T hi) -> bool {
    const bool in_range = (LoIncl ? v >= lo : v > lo) && (HiIncl ? v <= hi : v < hi);
    if constexpr (AcceptNaN) {
        return in_range || std::isnan(v);
    }
    return in_range;
}

template <typename T, bool LoIncl, bool HiIncl, bool AcceptNaN>
void bounds_kernel(const T* __restrict values, T lo, T hi, std::uint8_t* __restrict mask,
                   std::size_t len, bool first) {
    if (first) {
        for (std::size_t i = 0; i < len; ++i) {
            const T v = values[i];
            const bool ok = bounds_matches<T, LoIncl, HiIncl, AcceptNaN>(v, lo, hi);
            mask[i] = static_cast<std::uint8_t>(ok);
        }
        return;
    }
    for (std::size_t i = 0; i < len; ++i) {
        const T v = values[i];
        const bool ok = bounds_matches<T, LoIncl, HiIncl, AcceptNaN>(v, lo, hi);
        mask[i] = static_cast<std::uint8_t>(mask[i] & static_cast<std::uint8_t>(ok));
    }
}

template <typename T, bool AcceptNaN = false>
void bounds_range(const T* values, T lo, T hi, bool lo_incl, bool hi_incl, std::uint8_t* mask,
                  std::size_t len, bool first) {
    if (lo_incl && hi_incl) {
        bounds_kernel<T, true, true, AcceptNaN>(values, lo, hi, mask, len, first);
    } else if (lo_incl) {
        bounds_kernel<T, true, false, AcceptNaN>(values, lo, hi, mask, len, first);
    } else if (hi_incl) {
        bounds_kernel<T, false, true, AcceptNaN>(values, lo, hi, mask, len, first);
    } else {
        bounds_kernel<T, false, false, AcceptNaN>(values, lo, hi, mask, len, first);
    }
}

template <typename T>
auto clamp_bound(std::int64_t v) -> T {
    if (v < static_cast<std::int64_t>(std::numeric_limits<T>::min())) {
        return std::numeric_limits<T>::min();
    }
    if (v > static_cast<std::int64_t>(std::numeric_limits<T>::max())) {
        return std::numeric_limits<T>::max();
    }
    return static_cast<T>(v);
}

void apply_bounds_spec(const BoundsSpec& spec, std::size_t base, std::size_t len,
                       std::uint8_t* mask, bool first) {
    switch (spec.kind) {
        case BoundsKind::Int64: {
            const auto* values = static_cast<const std::int64_t*>(spec.data) + base;
            bounds_range<std::int64_t>(values, spec.lo_i, spec.hi_i, spec.lo_incl, spec.hi_incl,
                                       mask, len, first);
            break;
        }
        case BoundsKind::Timestamp: {
            const auto* values =
                reinterpret_cast<const std::int64_t*>(  // NOLINT(*-reinterpret-cast)
                    static_cast<const Timestamp*>(spec.data)) +
                base;
            bounds_range<std::int64_t>(values, spec.lo_i, spec.hi_i, spec.lo_incl, spec.hi_incl,
                                       mask, len, first);
            break;
        }
        case BoundsKind::Date: {
            const auto* values =
                reinterpret_cast<const std::int32_t*>(  // NOLINT(*-reinterpret-cast)
                    static_cast<const Date*>(spec.data)) +
                base;
            bounds_range<std::int32_t>(values, clamp_bound<std::int32_t>(spec.lo_i),
                                       clamp_bound<std::int32_t>(spec.hi_i), spec.lo_incl,
                                       spec.hi_incl, mask, len, first);
            break;
        }
        case BoundsKind::Double: {
            const auto* values = static_cast<const double*>(spec.data) + base;
            if (spec.accept_nan) {
                bounds_range<double, true>(values, spec.lo_d, spec.hi_d, spec.lo_incl, spec.hi_incl,
                                           mask, len, first);
            } else {
                bounds_range<double>(values, spec.lo_d, spec.hi_d, spec.lo_incl, spec.hi_incl, mask,
                                     len, first);
            }
            break;
        }
    }
    // A null compares false against any bound, so it never survives a conjunct.
    if (spec.validity != nullptr) {
        and_validity_into_bytes(*spec.validity, base, len, mask);
    }
}

void apply_set_spec(const SetSpec& spec, std::size_t base, std::size_t len, std::uint8_t* mask,
                    bool first) {
    if (spec.cat != nullptr) {
        // One indexed load per row, whatever the IN-list's length.
        const auto* codes = spec.cat->codes_data() + base;
        const std::uint8_t* code_ok = spec.code_ok.data();
        if (first) {
            for (std::size_t i = 0; i < len; ++i) {
                mask[i] = code_ok[static_cast<std::size_t>(codes[i])];
            }
        } else {
            for (std::size_t i = 0; i < len; ++i) {
                mask[i] = static_cast<std::uint8_t>(mask[i] &
                                                    code_ok[static_cast<std::size_t>(codes[i])]);
            }
        }
    } else {
        const auto& column = *spec.str;
        for (std::size_t i = 0; i < len; ++i) {
            if (!first && mask[i] == 0) {
                continue;  // already rejected — skip the lookup
            }
            const bool ok = spec.matches(std::string_view{column[base + i]});
            mask[i] = static_cast<std::uint8_t>(ok);
        }
    }
    // A null matches no literal, so it survives no membership test either.
    if (spec.validity != nullptr) {
        and_validity_into_bytes(*spec.validity, base, len, mask);
    }
}

/// Scan rows [begin, end) and append the survivors, ascending, to `selected`.
///
/// Split out of `select_bounds` so one worker can own a row range. The range is
/// the only parallel axis that keeps this exact: survivors are row INDICES, so
/// concatenating ranges in ascending order reproduces the serial answer bit for
/// bit — there is no reduction and nothing to reassociate.
void select_bounds_range(const std::vector<BoundsSpec>& specs, const std::vector<SetSpec>& sets,
                         std::size_t begin, std::size_t end, Selection& selected) {
    constexpr std::size_t kBlock = 4096;
    const std::size_t rows = end - begin;
    selected.reserve(std::min<std::size_t>(rows, kBlock));

    std::array<std::uint8_t, kBlock> mask{};
    // Left-pack each block's survivors here, then bulk-copy them out. Appending
    // straight to `selected` under an `if (mask[i])` branches once per row on a
    // predicate the predictor cannot learn — at l_returnflag's ~25% hit rate
    // that alone cost more than the whole comparison (the same trap that made
    // the mask path's push_back slower than the remove_if it replaced). The
    // store below is unconditional and only the cursor moves, so there is no
    // branch to miss; one slot of slack keeps the final rejected row in bounds.
    std::array<std::size_t, kBlock + 1> hits{};

    for (std::size_t base = begin; base < end; base += kBlock) {
        const std::size_t len = std::min(kBlock, end - base);
        bool first = true;
        for (const auto& spec : specs) {
            apply_bounds_spec(spec, base, len, mask.data(), first);
            first = false;
        }
        for (const auto& spec : sets) {
            apply_set_spec(spec, base, len, mask.data(), first);
            first = false;
        }

        std::size_t kept = 0;
        for (std::size_t i = 0; i < len; ++i) {
            hits[kept] = base + i;
            kept += static_cast<std::size_t>(mask[i] != 0);
        }
        selected.insert(selected.end(), hits.begin(),
                        hits.begin() + static_cast<std::ptrdiff_t>(kept));
        if (base == begin && rows > kBlock) {
            // One up-front capacity estimate from the first block's hit rate.
            // Growing by doubling instead re-copies the vector ~10 times on a
            // q03-shaped scan (3.2M survivors, up to 26MB per re-copy). The
            // 12.5% headroom plus one block of slack absorbs drift; a
            // clustered predicate that defeats the estimate just falls back
            // to doubling from a larger base.
            const std::size_t blocks = (rows + kBlock - 1) / kBlock;
            const std::size_t estimated = selected.size() * blocks;
            selected.reserve(std::min(rows, estimated + (estimated / 8) + kBlock));
        }
    }
}

/// How many row ranges to split a fused-bounds scan into; 1 means run it here.
///
/// The settings come from the query's `ExecutionContext`, threaded in through
/// `filter_selection`, so there is exactly one authority on whether a query is
/// parallel — no second copy in the environment to disagree with it.
auto select_bounds_morsels(const ExecutionContext& exec, std::size_t rows) -> std::size_t {
    constexpr std::size_t kMaxMorsels = 64;
    if (!exec.can_fan_out() || on_worker_pool_thread() || rows < exec.parallel_min_rows) {
        return 1;
    }
    const std::size_t morsels = std::clamp<std::size_t>(
        rows / exec.operator_grain_policy.filter_bounds_rows, 1, kMaxMorsels);
    const std::size_t budget = exec.compute_budget();
    return std::min({morsels, budget, process_worker_pool().size()});
}

auto select_bounds(const std::vector<BoundsSpec>& specs, const std::vector<SetSpec>& sets,
                   const ExecutionContext& exec, std::size_t rows) -> Selection {
    constexpr std::size_t kBlock = 4096;
    Selection selected;
    for (const auto& spec : specs) {
        if (spec.unsatisfiable && !spec.accept_nan) {
            return selected;
        }
    }
    for (const auto& spec : sets) {
        if (spec.unsatisfiable) {
            return selected;  // e.g. `x == 'nope'` where 'nope' is not a value x takes
        }
    }

    const std::size_t morsels = select_bounds_morsels(exec, rows);
    if (morsels < 2) {
        select_bounds_range(specs, sets, 0, rows, selected);
        return selected;
    }

    // Ranges are whole blocks so every worker runs the same blocked kernel the
    // serial path does, with a full mask buffer.
    const std::size_t grain = ((rows / morsels) + kBlock - 1) / kBlock * kBlock;
    const std::size_t used = (rows + grain - 1) / grain;
    std::vector<Selection> parts(used);

    std::atomic<std::size_t> cursor{0};
    auto batch = process_worker_pool().submit(std::min(used, morsels), [&](std::size_t) {
        while (true) {
            const std::size_t m = cursor.fetch_add(1, std::memory_order_relaxed);
            if (m >= used) {
                return;
            }
            const std::size_t begin = m * grain;
            select_bounds_range(specs, sets, begin, std::min(rows, begin + grain), parts[m]);
        }
    });
    batch.wait();

    std::size_t total = 0;
    for (const auto& part : parts) {
        total += part.size();
    }
    // One reserve then one append per range: `resize` would value-initialize
    // the whole vector first, a second 8-bytes-per-row pass over a result that
    // reaches 26MB on a q03-shaped scan.
    selected.reserve(total);
    for (const auto& part : parts) {
        selected.insert(selected.end(), part.begin(), part.end());
    }
    return selected;
}

/// Writes `rows.begin + i` to `out`, ascending, for each `i` below `rows.count`
/// where `keeps(i)` is 1. Count first, then left-pack with an unconditional
/// store.
///
/// `keeps` returns 0 or 1 and must not use `&&`, `||` or a per-row null test:
/// GCC 14, which builds the Linux wheels, compiled that form to a conditional
/// jump per row, which made PDS-H q04 (63% kept) 1.3x slower than with Clang.
template <typename Keeps>
void pack_kept_rows(RowRange rows, Selection& out, Keeps keeps) {
    std::size_t kept = 0;
    for (std::size_t i = 0; i < rows.count; ++i) {
        kept += keeps(i);
    }
    // One slot of slack so the unconditional store below always lands
    // in-bounds, including on the final rejected row. Every slot below `kept`
    // is written, so there is nothing to zero first.
    out.resize(kept + 1);
    auto* const dst = out.data();
    const std::size_t begin = rows.begin;
    std::size_t pos = 0;
    for (std::size_t i = 0; i < rows.count; ++i) {
        dst[pos] = begin + i;
        pos += keeps(i);
    }
    out.resize(kept);
}

/// One range's survivors of `conjunct`, as ascending SOURCE row indices.
///
/// `compute_mask` produces a DENSE mask under a non-whole range, so mask row i
/// denotes source row `rows.begin + i` -- the convention `for_each_selected_row`
/// already relies on. Count first, then left-pack, for the same reason the
/// whole-table path does: sizing the result up front makes the fill branchless.
auto select_conjunct_range(const ir::Expr& conjunct, const Table& input,
                           const ScalarRegistry* scalars, RowRange rows, Selection& out)
    -> std::expected<void, std::string> {
    // Scan-pushed conjuncts are subset-evaluable, which refuses an extern call.
    auto mask = compute_mask(conjunct, input, scalars, rows, nullptr);
    if (!mask) {
        return std::unexpected(mask.error());
    }
    const auto* values = mask->value.data();
    if (!mask->valid) {
        pack_kept_rows(rows, out, [values](std::size_t i) { return std::size_t{values[i] != 0}; });
    } else {
        const auto* valid = mask->valid->data();
        pack_kept_rows(rows, out, [values, valid](std::size_t i) {
            return std::size_t{values[i] != 0} & std::size_t{valid[i] != 0};
        });
    }
    return {};
}

auto filter_selection_impl(const Table& input, const std::vector<ir::Expr>& conjuncts,
                           const ExecutionContext& exec, const ScalarRegistry* scalars,
                           Selection selected) -> std::expected<Selection, std::string> {
    constexpr std::size_t kCompactionFactor = 4;
    const std::size_t rows = input.rows();
    if (selected.empty()) {
        return selected;
    }
    const auto referenced_names = [&](const ir::Expr& conjunct) {
        robin_hood::unordered_set<std::string> referenced;
        ir::collect_expr_column_refs(conjunct, referenced);
        std::vector<std::string> names;
        names.reserve(referenced.size());
        for (const auto& entry : input.columns) {
            if (referenced.contains(entry.name)) {
                names.push_back(entry.name);
            }
        }
        return names;
    };

    for (std::size_t conjunct_index = 0; conjunct_index < conjuncts.size();) {
        const auto names = referenced_names(conjuncts[conjunct_index]);
        if (!names.empty() && selected.size() <= rows / kCompactionFactor) {
            std::size_t group_end = conjunct_index + 1;
            while (group_end < conjuncts.size() &&
                   referenced_names(conjuncts[group_end]) == names) {
                ++group_end;
            }

            // Once earlier conjuncts have rejected most rows, evaluating a
            // dense mask wastes work. Gather just this stage's columns into a
            // compact table, evaluate consecutive bounds together, then map
            // the local survivors back to input row indices.
            Table stage;
            for (const auto& name : names) {
                const auto* entry = input.find_entry(name);
                if (entry == nullptr) {
                    continue;
                }
                auto column =
                    gather_column(*entry->column, selected.data(), selected.size(), &exec);
                if (entry->validity.has_value()) {
                    const auto& source_validity = entry->validity.value();
                    ValidityBitmap validity(selected.size(), true);
                    for (std::size_t row = 0; row < selected.size(); ++row) {
                        validity.set(row, source_validity[selected[row]]);
                    }
                    stage.add_column(name, std::move(column), std::move(validity));
                } else {
                    stage.add_column(name, std::move(column));
                }
            }
            stage.logical_rows = selected.size();

            using ConjunctDiff = std::vector<ir::Expr>::difference_type;
            const std::vector<ir::Expr> stage_conjuncts(
                conjuncts.begin() + static_cast<ConjunctDiff>(conjunct_index),
                conjuncts.begin() + static_cast<ConjunctDiff>(group_end));
            Selection local(selected.size());
            // NOLINTNEXTLINE(modernize-use-ranges): Because Apple libc++
            std::iota(local.begin(), local.end(), std::size_t{0});
            auto local_selected =
                filter_selection_impl(stage, stage_conjuncts, exec, scalars, std::move(local));
            if (!local_selected) {
                return std::unexpected(local_selected.error());
            }
            Selection next;
            next.reserve(local_selected->size());
            for (const std::size_t row : *local_selected) {
                next.push_back(selected[row]);
            }
            selected = std::move(next);
            conjunct_index = group_end;
            if (selected.empty()) {
                break;
            }
            continue;
        }

        auto mask = compute_mask(conjuncts[conjunct_index], input, scalars,
                                 RowRange::whole(input.rows()), nullptr);
        if (!mask) {
            return std::unexpected(mask.error());
        }
        const auto* valid = mask->valid ? mask->valid->data() : nullptr;
        const auto end = std::ranges::remove_if(selected, [&](std::size_t row) {
                             return mask->value[row] == 0 || (valid != nullptr && valid[row] == 0);
                         }).begin();
        selected.erase(end, selected.end());
        if (selected.empty()) {
            break;
        }
        ++conjunct_index;
    }
    return selected;
}

}  // namespace

auto filter_selection(const Table& input, const std::vector<ir::Expr>& conjuncts,
                      const ExecutionContext& exec, const ScalarRegistry* scalars)
    -> std::expected<Selection, std::string> {
    if (!exec.operator_grain_policy.valid()) {
        return std::unexpected(
            "operator grain policy requires positive grains and an ordered map band");
    }

    std::optional<std::vector<ir::Expr>> bound;
    for (std::size_t i = 0; i < conjuncts.size(); ++i) {
        if (auto expr = bind_filter_constants(conjuncts[i], scalars, [&](const std::string& name) {
                return input.find_entry(name) != nullptr;
            })) {
            if (!bound) {
                bound = conjuncts;
            }
            (*bound)[i] = std::move(*expr);
        }
    }
    if (bound) {
        return filter_selection(input, *bound, exec, scalars);
    }
    // Range conjuncts fuse into one blocked pass that yields the selection
    // directly; whatever doesn't fuse runs against that selection instead of
    // against every row.
    const auto plan = build_bounds_plan(input, conjuncts);
    if (!plan.specs.empty() || !plan.sets.empty()) {
        auto selected = select_bounds(plan.specs, plan.sets, exec, input.rows());
        return filter_selection_impl(input, plan.leftover, exec, scalars, std::move(selected));
    }

    // Nothing fused — a string equality (`l_returnflag == "R"`) or an OR block.
    // The first conjunct still yields the selection directly from its mask:
    // numbering every row only to delete three quarters of them again costs
    // more than the comparison does (a 48MB index vector over lineitem, then a
    // remove_if pass across it).
    //
    // Count first, then left-pack. `push_back` loses to the remove_if it
    // replaces at moderate selectivity: it re-checks capacity every row and
    // branches on a predicate that, at q10's ~25% hit rate, the predictor
    // cannot learn. Sizing the result up front makes the fill branchless.
    if (!conjuncts.empty()) {
        const std::size_t rows = input.rows();
        // The mask pass, the count pass and the pack pass each walk every row,
        // and this is the ONLY path a column-vs-column predicate
        // (`l_receiptdate > l_commitdate`) can take -- there is no literal bound
        // for `build_bounds_plan` to fuse. Serially that is three passes over
        // lineitem: measured 283ms at SF-8, against 59ms for the same predicate
        // run by the pipeline's filter, which fans out. So fan out here too,
        // with the blocked morsel shape `select_bounds` above uses.
        //
        // `is_subset_evaluable_expr` is the licence to split at all: a
        // Transform/Generator call or a `rank` reads neighbouring rows, and a
        // range would not see them. Ranges are visited in order and appended in
        // order, so the selection is ascending and identical to the serial one.
        const std::size_t morsels =
            ir::is_subset_evaluable_expr(conjuncts.front()) ? select_bounds_morsels(exec, rows) : 1;
        Selection selected;
        if (morsels < 2) {
            if (auto packed = select_conjunct_range(conjuncts.front(), input, scalars,
                                                    RowRange::whole(rows), selected);
                !packed) {
                return std::unexpected(packed.error());
            }
        } else {
            constexpr std::size_t kBlock = 4096;
            const std::size_t grain = ((rows / morsels) + kBlock - 1) / kBlock * kBlock;
            const std::size_t used = (rows + grain - 1) / grain;
            std::vector<Selection> parts(used);
            std::vector<std::optional<std::string>> errors(used);

            std::atomic<std::size_t> cursor{0};
            auto batch = process_worker_pool().submit(std::min(used, morsels), [&](std::size_t) {
                while (true) {
                    const std::size_t m = cursor.fetch_add(1, std::memory_order_relaxed);
                    if (m >= used) {
                        return;
                    }
                    const std::size_t begin = m * grain;
                    const RowRange range{.begin = begin,
                                         .count = std::min(rows, begin + grain) - begin};
                    if (auto packed = select_conjunct_range(conjuncts.front(), input, scalars,
                                                            range, parts[m]);
                        !packed) {
                        errors[m] = std::move(packed.error());
                    }
                }
            });
            batch.wait();

            // Lowest-index morsel wins, so which error surfaces does not depend
            // on which worker happened to reach it first.
            for (const auto& error : errors) {
                if (error.has_value()) {
                    return std::unexpected(*error);
                }
            }
            std::size_t total = 0;
            for (const auto& part : parts) {
                total += part.size();
            }
            selected.reserve(total);
            for (const auto& part : parts) {
                selected.insert(selected.end(), part.begin(), part.end());
            }
        }

        using ConjunctDiff = std::vector<ir::Expr>::difference_type;
        const std::vector<ir::Expr> rest(conjuncts.begin() + ConjunctDiff{1}, conjuncts.end());
        return filter_selection_impl(input, rest, exec, scalars, std::move(selected));
    }

    Selection selected(input.rows());
    // NOLINTNEXTLINE(modernize-use-ranges): Because Apple libc++
    std::iota(selected.begin(), selected.end(), std::size_t{0});
    return filter_selection_impl(input, conjuncts, exec, scalars, std::move(selected));
}

auto filter_project_table(const Table& input, const ir::Expr& predicate,
                          const std::vector<ir::ColumnRef>& columns, const ScalarRegistry* scalars,
                          const ExternRegistry* externs) -> std::expected<Table, std::string> {
    return filter_table_impl(input, predicate, &columns, 0, scalars, RowRange::whole(input.rows()),
                             externs);
}

auto filter_table_limit(const Table& input, const ir::Expr& predicate, std::size_t row_limit,
                        const ScalarRegistry* scalars, const ExternRegistry* externs)
    -> std::expected<Table, std::string> {
    return filter_table_impl(input, predicate, nullptr, row_limit, scalars,
                             RowRange::whole(input.rows()), externs);
}

}  // namespace ibex::runtime
