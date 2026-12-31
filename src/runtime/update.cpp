// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// update.cpp — update/select field application: the scalar fast paths
// (compiled numeric expression trees, SIMD unary/pmin/pmax kernels), plain,
// grouped, windowed, and guarded update paths.
// Split out of interpreter.cpp; shared declarations live in interpreter_internal.hpp.

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/enums.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_grid.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/expression_staging.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/safe_arith.hpp>
#include <ibex/runtime/table_format.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <exception>
#include <expected>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <robin_hood.h>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "decimal_ops.hpp"
#include "execution_scope.hpp"
#include "float_extrema.hpp"
#include "interpreter_internal.hpp"
#include "kernel_update.hpp"
#include "numeric_math.hpp"
#include "ordered_endpoints.hpp"
#include "polars_quantile.hpp"
#include "polars_rolling.hpp"
#include "running.hpp"
#include "runtime_internal.hpp"
#include "welford.hpp"

namespace ibex::runtime {

namespace {

// Uninitialised owning array buffer. Wraps the one unavoidable C-array spelling
// (the `T[]` argument to make_unique_for_overwrite) so the NOLINT lives here
// once instead of at every call site, where clang-format keeps wrapping the
// directive off its statement.
template <typename T>
// NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays)
std::unique_ptr<T[]> make_owned_array(std::size_t n) {
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays)
    return std::make_unique_for_overwrite<T[]>(n);
}

struct FastOperand {
    bool is_column = false;
    const ColumnValue* column = nullptr;
    /// Set exactly when !is_column.
    std::optional<ScalarValue> literal;
    ExprType kind = ExprType::Int;
};

auto resolve_fast_operand(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars)
    -> std::optional<FastOperand> {
    // Every fast path below reads operands as int64 or double, which would
    // round an exact decimal (or, for a column, reach an invariant). Declining
    // hands a Decimal operand to the per-row evaluator, which is exact.
    const auto is_decimal = [](const ScalarValue& v) {
        return std::holds_alternative<DecimalValue>(v);
    };
    if (const auto* col = std::get_if<ir::ColumnRef>(&expr.node)) {
        // `^name` skips column scope and resolves in the scalar registry below.
        if (const auto* source = col->lexical ? nullptr : input.find(col->name);
            source != nullptr) {
            if (std::holds_alternative<Column<Decimal>>(*source)) {
                return std::nullopt;
            }
            return FastOperand{
                .is_column = true,
                .column = source,
                .literal = std::nullopt,
                .kind = expr_type_for_column(*source),
            };
        }
        if (scalars != nullptr) {
            if (const auto it = scalars->find(col->name); it != scalars->end()) {
                if (is_decimal(it->second)) {
                    return std::nullopt;
                }
                return FastOperand{
                    .is_column = false,
                    .column = nullptr,
                    .literal = it->second,
                    .kind = scalar_kind_from_value(it->second),
                };
            }
        }
        return std::nullopt;
    }
    if (const auto* lit = std::get_if<ir::Literal>(&expr.node)) {
        const ScalarValue value = scalar_from_literal(*lit);
        if (is_decimal(value) || is_null_scalar(value)) {
            return std::nullopt;
        }
        return FastOperand{
            .is_column = false,
            .column = nullptr,
            .literal = value,
            .kind = scalar_kind_from_value(value),
        };
    }
    return std::nullopt;
}

auto apply_int_op(ir::ArithmeticOp op, std::int64_t lhs, std::int64_t rhs) -> std::int64_t {
    switch (op) {
        case ir::ArithmeticOp::Add:
            return lhs + rhs;
        case ir::ArithmeticOp::Sub:
            return lhs - rhs;
        case ir::ArithmeticOp::Mul:
            return lhs * rhs;
        case ir::ArithmeticOp::Div:
            return safe_idiv(lhs, rhs);
        case ir::ArithmeticOp::Mod:
            return safe_imod(lhs, rhs);
    }
    return 0;
}

auto apply_double_op(ir::ArithmeticOp op, double lhs, double rhs) -> double {
    switch (op) {
        case ir::ArithmeticOp::Add:
            return lhs + rhs;
        case ir::ArithmeticOp::Sub:
            return lhs - rhs;
        case ir::ArithmeticOp::Mul:
            return lhs * rhs;
        case ir::ArithmeticOp::Div:
            return lhs / rhs;
        case ir::ArithmeticOp::Mod:
            return std::fmod(lhs, rhs);
    }
    return 0.0;
}

auto get_int_value(const FastOperand& op, std::size_t row) -> std::int64_t {
    if (op.literal.has_value()) {
        if (const auto* int_value = std::get_if<std::int64_t>(&*op.literal)) {
            return *int_value;
        }
        if (const auto* date_value = std::get_if<Date>(&*op.literal)) {
            return date_value->days;
        }
        if (const auto* ts_value = std::get_if<Timestamp>(&*op.literal)) {
            return ts_value->nanos;
        }
        return static_cast<std::int64_t>(std::get<double>(*op.literal));
    }
    if (const auto* int_col = std::get_if<Column<std::int64_t>>(op.column)) {
        return (*int_col)[row];
    }
    if (const auto* double_col = std::get_if<Column<double>>(op.column)) {
        return static_cast<std::int64_t>((*double_col)[row]);
    }
    if (const auto* date_col = std::get_if<Column<Date>>(op.column)) {
        return date_col->operator[](row).days;
    }
    if (const auto* ts_col = std::get_if<Column<Timestamp>>(op.column)) {
        return ts_col->operator[](row).nanos;
    }
    invariant_violation("get_int_value: unexpected operand column type");
}

auto get_double_value(const FastOperand& op, std::size_t row) -> double {
    if (op.literal.has_value()) {
        if (const auto* int_value = std::get_if<std::int64_t>(&*op.literal)) {
            return static_cast<double>(*int_value);
        }
        if (const auto* date_value = std::get_if<Date>(&*op.literal)) {
            return static_cast<double>(date_value->days);
        }
        if (const auto* ts_value = std::get_if<Timestamp>(&*op.literal)) {
            return static_cast<double>(ts_value->nanos);
        }
        return std::get<double>(*op.literal);
    }
    if (const auto* int_col = std::get_if<Column<std::int64_t>>(op.column)) {
        return static_cast<double>((*int_col)[row]);
    }
    if (const auto* double_col = std::get_if<Column<double>>(op.column)) {
        return (*double_col)[row];
    }
    if (const auto* date_col = std::get_if<Column<Date>>(op.column)) {
        return static_cast<double>(date_col->operator[](row).days);
    }
    if (const auto* ts_col = std::get_if<Column<Timestamp>>(op.column)) {
        return static_cast<double>(ts_col->operator[](row).nanos);
    }
    invariant_violation("get_double_value: unexpected operand column type");
}

auto try_fast_update_binary(const ir::Expr& expr, const Table& input, RowRange range,
                            ExprType output_kind, const ScalarRegistry* scalars)
    -> std::optional<ColumnValue> {
    // `rows` is the output width; `begin` offsets every read of an input column
    // so the result is dense for the range.
    const std::size_t rows = range.count;
    const std::size_t begin = range.begin;
    const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node);
    if (bin == nullptr) {
        return std::nullopt;
    }
    auto left = resolve_fast_operand(*bin->left, input, scalars);
    if (!left) {
        return std::nullopt;
    }
    auto right = resolve_fast_operand(*bin->right, input, scalars);
    if (!right) {
        return std::nullopt;
    }
    if (left->kind == ExprType::String || right->kind == ExprType::String ||
        left->kind == ExprType::Date || right->kind == ExprType::Date ||
        left->kind == ExprType::Timestamp || right->kind == ExprType::Timestamp) {
        return std::nullopt;
    }
    // Helper: dispatch on (op × layout) OUTSIDE the inner loop so each resulting
    // loop body is a branch-free array kernel that the compiler can auto-vectorize.
    // `run` receives a stateless lambda (unique type per op) and executes the
    // appropriate col/col, col/scalar, or scalar/col loop.
    const auto make_double_result = [&](auto op_fn, const double* lp, double ls, const double* rp,
                                        double rs) -> ColumnValue {
        Column<double> out;
        out.resize_for_overwrite(rows);
        double* dst = out.data();
        if (lp && rp) {
            for (std::size_t i = 0; i < rows; ++i)
                dst[i] = op_fn(lp[i], rp[i]);
        } else if (lp) {
            for (std::size_t i = 0; i < rows; ++i)
                dst[i] = op_fn(lp[i], rs);
        } else {
            for (std::size_t i = 0; i < rows; ++i)
                dst[i] = op_fn(ls, rp[i]);
        }
        return ColumnValue{std::move(out)};
    };
    const auto make_int_result = [&](auto op_fn, IntegerView lp, std::int64_t ls, IntegerView rp,
                                     std::int64_t rs) -> ColumnValue {
        Column<std::int64_t> out;
        out.resize_for_overwrite(rows);
        std::int64_t* dst = out.data();
        if (lp && rp) {
            for (std::size_t i = 0; i < rows; ++i)
                dst[i] = op_fn(lp[i], rp[i]);
        } else if (lp) {
            for (std::size_t i = 0; i < rows; ++i)
                dst[i] = op_fn(lp[i], rs);
        } else {
            for (std::size_t i = 0; i < rows; ++i)
                dst[i] = op_fn(ls, rp[i]);
        }
        return ColumnValue{std::move(out)};
    };

    if (output_kind == ExprType::Double) {
        if (!left->is_column && !right->is_column) {
            const double value =
                apply_double_op(bin->op, get_double_value(*left, 0), get_double_value(*right, 0));
            Column<double> out;
            out.assign(rows, value);
            return ColumnValue{std::move(out)};
        }
        // Hoist all variant/type dispatch outside the inner loop.
        // Falls back to nullptr + scalar=0 for int-typed columns (uncommon path
        // handled by the fallback reserve+push_back loop below).
        const double* lp = (left->is_column && left->kind == ExprType::Double)
                               ? std::get<Column<double>>(*left->column).data() + begin
                               : nullptr;
        const double* rp = (right->is_column && right->kind == ExprType::Double)
                               ? std::get<Column<double>>(*right->column).data() + begin
                               : nullptr;
        const double ls = left->is_column ? 0.0 : get_double_value(*left, 0);
        const double rs = right->is_column ? 0.0 : get_double_value(*right, 0);
        // Only take the SIMD path when every used operand resolved to a raw pointer.
        const bool left_ok = !left->is_column || lp != nullptr;
        const bool right_ok = !right->is_column || rp != nullptr;
        if (left_ok && right_ok) {
            // Dispatch on op once, outside the loop, so each kernel is branch-free.
            switch (bin->op) {
                case ir::ArithmeticOp::Add:
                    return make_double_result([](double a, double b) { return a + b; }, lp, ls, rp,
                                              rs);
                case ir::ArithmeticOp::Sub:
                    return make_double_result([](double a, double b) { return a - b; }, lp, ls, rp,
                                              rs);
                case ir::ArithmeticOp::Mul:
                    return make_double_result([](double a, double b) { return a * b; }, lp, ls, rp,
                                              rs);
                case ir::ArithmeticOp::Div:
                    return make_double_result([](double a, double b) { return a / b; }, lp, ls, rp,
                                              rs);
                case ir::ArithmeticOp::Mod:
                    return make_double_result([](double a, double b) { return std::fmod(a, b); },
                                              lp, ls, rp, rs);
            }
        }
        // Fallback: handles int-column inputs that need cast-to-double.
        Column<double> out;
        out.reserve(rows);
        for (std::size_t row = 0; row < rows; ++row)
            out.push_back(apply_double_op(bin->op, get_double_value(*left, begin + row),
                                          get_double_value(*right, begin + row)));
        return ColumnValue{std::move(out)};
    }
    if (output_kind == ExprType::Int) {
        if (!left->is_column && !right->is_column) {
            const std::int64_t value =
                apply_int_op(bin->op, get_int_value(*left, 0), get_int_value(*right, 0));
            Column<std::int64_t> out;
            out.assign(rows, value);
            return ColumnValue{std::move(out)};
        }
        const IntegerView lp =
            (left->is_column && left->kind == ExprType::Int)
                ? std::get<Column<std::int64_t>>(*left->column).integer_view() + begin
                : nullptr;
        const IntegerView rp =
            (right->is_column && right->kind == ExprType::Int)
                ? std::get<Column<std::int64_t>>(*right->column).integer_view() + begin
                : nullptr;
        const std::int64_t ls = left->is_column ? 0 : get_int_value(*left, 0);
        const std::int64_t rs = right->is_column ? 0 : get_int_value(*right, 0);
        const bool left_ok = !left->is_column || lp != nullptr;
        const bool right_ok = !right->is_column || rp != nullptr;
        if (left_ok && right_ok) {
            switch (bin->op) {
                case ir::ArithmeticOp::Add:
                    return make_int_result([](std::int64_t a, std::int64_t b) { return a + b; }, lp,
                                           ls, rp, rs);
                case ir::ArithmeticOp::Sub:
                    return make_int_result([](std::int64_t a, std::int64_t b) { return a - b; }, lp,
                                           ls, rp, rs);
                case ir::ArithmeticOp::Mul:
                    return make_int_result([](std::int64_t a, std::int64_t b) { return a * b; }, lp,
                                           ls, rp, rs);
                case ir::ArithmeticOp::Div:
                    return make_int_result(
                        [](std::int64_t a, std::int64_t b) { return safe_idiv(a, b); }, lp, ls, rp,
                        rs);
                case ir::ArithmeticOp::Mod:
                    return make_int_result(
                        [](std::int64_t a, std::int64_t b) { return safe_imod(a, b); }, lp, ls, rp,
                        rs);
            }
        }
        Column<std::int64_t> out;
        out.reserve(rows);
        for (std::size_t row = 0; row < rows; ++row)
            out.push_back(apply_int_op(bin->op, get_int_value(*left, begin + row),
                                       get_int_value(*right, begin + row)));
        return ColumnValue{std::move(out)};
    }
    return std::nullopt;
}

struct NumericUpdateNode {
    enum class Kind : std::uint8_t {
        IntColumn,
        DoubleColumn,
        IntLiteral,
        DoubleLiteral,
        Op,
        Min,          ///< pmin(left, right) — element-wise minimum
        Max,          ///< pmax(left, right) — element-wise maximum
        UnaryDouble,  ///< dbl_fn(child) — row-wise double→double math (child = left)
        UnaryToInt,   ///< round(child as double, round_mode): Double → Int (child = left)
    };

    Kind kind = Kind::IntLiteral;
    ExprType type = ExprType::Int;
    ir::ArithmeticOp op = ir::ArithmeticOp::Add;
    std::uint32_t left = 0;
    std::uint32_t right = 0;
    IntegerView i64 = nullptr;
    const double* dbl = nullptr;
    std::int64_t int_lit = 0;
    double dbl_lit = 0.0;
    UnaryMath dbl_fn = UnaryMath::Abs;
    RoundMode round_mode = RoundMode::Nearest;
};

// round(x, mode)'s mode: the `RoundMode::Member` literal lowering writes, or
// nullopt for any other argument.
auto round_mode_arg(const ir::Expr& arg) -> std::optional<RoundMode> {
    const auto* literal = std::get_if<ir::Literal>(&arg.node);
    const auto* text = literal != nullptr ? std::get_if<std::string>(&literal->value) : nullptr;
    if (text == nullptr) {
        return std::nullopt;
    }
    auto mode = resolve_round_mode(*text);
    return mode.has_value() ? std::optional(*mode) : std::nullopt;
}

/// round(x, mode) over `n` values into `dst` (Int64, or Double for a round
/// nested in Double arithmetic). The mode is switched on once, outside the
/// loop, so each loop is one inlined kernel that vectorises; a per-value call
/// through a function pointer to libm's llround was what made the range-split
/// path slower at two cores than one. Matches apply_round() exactly.
template <typename Out>
void round_into(const double* src, Out* dst, std::size_t n, RoundMode mode) {
    const auto run = [&](auto kernel) {
        for (std::size_t i = 0; i < n; ++i) {
            dst[i] = static_cast<Out>(kernel(src[i]));
        }
    };
    switch (mode) {
        case RoundMode::Nearest:
            // Round half away from zero, branchless so the loop vectorises
            // (trunc/fabs/copysign → vroundpd/vandpd/vorpd) instead of calling
            // libm llround per element. Exact: frac = v - trunc(v) is computed
            // without error for |v| < 2^52, and |frac| >= 0.5 is the exact
            // away-from-zero test (avoids the floor(v+0.5) double-rounding bug at
            // v = nextafter(0.5, 0)). For |v| >= 2^52 v is already integral,
            // frac is 0, and the result is v — matching llround.
            run([](double v) {
                const double t = std::trunc(v);
                const double frac = v - t;
                return static_cast<std::int64_t>(std::fabs(frac) >= 0.5 ? t + std::copysign(1.0, v)
                                                                        : t);
            });
            return;
        case RoundMode::Bankers:
            run([](double v) { return static_cast<std::int64_t>(std::llrint(v)); });
            return;
        case RoundMode::Floor:
            run([](double v) { return static_cast<std::int64_t>(std::floor(v)); });
            return;
        case RoundMode::Ceil:
            run([](double v) { return static_cast<std::int64_t>(std::ceil(v)); });
            return;
        case RoundMode::Trunc:
            run([](double v) { return static_cast<std::int64_t>(std::trunc(v)); });
            return;
    }
}

/// round(v, mode) for one value, through the same kernels as `round_into`.
auto round_one(double v, RoundMode mode) -> std::int64_t {
    std::int64_t out = 0;
    round_into(&v, &out, 1, mode);
    return out;
}

// Materialize `src` as a Column<int64_t> (want == Int) or Column<double>
// (want == Double), converting a bool/int/double source elementwise. Bool maps
// to 0/1, which is exactly what `Int64(like(...))` means. Returns nullopt for a
// source that is not a numeric-or-bool column.
auto to_numeric_column(const ColumnValue& src, ExprType want) -> std::optional<ColumnValue> {
    const auto build = [&](auto&& read, std::size_t n) -> ColumnValue {
        if (want == ExprType::Int) {
            Column<std::int64_t> out;
            out.reserve(n);
            for (std::size_t i = 0; i < n; ++i) {
                out.push_back(static_cast<std::int64_t>(read(i)));
            }
            return ColumnValue{std::move(out)};
        }
        Column<double> out;
        out.reserve(n);
        for (std::size_t i = 0; i < n; ++i) {
            out.push_back(static_cast<double>(read(i)));
        }
        return ColumnValue{std::move(out)};
    };
    if (const auto* c = std::get_if<Column<bool>>(&src)) {
        return build([&](std::size_t i) { return (*c)[i] ? 1 : 0; }, c->size());
    }
    if (const auto* c = std::get_if<Column<std::int64_t>>(&src)) {
        return build([&](std::size_t i) { return (*c)[i]; }, c->size());
    }
    if (const auto* c = std::get_if<Column<double>>(&src)) {
        return build([&](std::size_t i) { return (*c)[i]; }, c->size());
    }
    return std::nullopt;
}

// A sub-expression that is not natively numeric but produces a numeric column
// via a column KERNEL -- most usefully `Int64(like(col, "pat"))`, whose pattern
// compiles once instead of per row. Evaluate it once here and splice it in as an
// Int/DoubleColumn leaf so the surrounding arithmetic still vectorizes, instead
// of dropping the whole enclosing expression to the per-row evaluator.
//
// Recursion-safe by construction: the only kernels reached
// (`use_column_kernel`) take column/literal args, so this never re-enters the
// numeric compiler on the same node. The materialized column is owned by
// `temps`, whose heap buffers outlive the block evaluation (moving a Column on a
// `temps` reallocation preserves its data pointer).
// Splice counter. File-local in this host TU on purpose — see the declaration
// in interpreter_internal.hpp for why it must not be an inline header variable.
std::atomic<std::uint64_t> g_column_kernel_splices{0};

/// Whether `expr` calls floordiv/floormod anywhere.
auto contains_floor_division(const ir::Expr& expr) -> bool {
    return std::visit(
        [](const auto& n) -> bool {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, ir::BinaryExpr> || std::is_same_v<T, ir::CompareExpr>) {
                return contains_floor_division(*n.left) || contains_floor_division(*n.right);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return contains_floor_division(*n.left) ||
                       (n.right != nullptr && contains_floor_division(*n.right));
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return contains_floor_division(*n.operand);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                return n.callee == "floordiv" || n.callee == "floormod" ||
                       std::ranges::any_of(
                           n.args, [](const auto& a) { return contains_floor_division(*a); }) ||
                       std::ranges::any_of(n.named_args, [](const auto& na) {
                           return contains_floor_division(*na.value);
                       });
            } else {
                return false;
            }
        },
        expr.node);
}

/// `floor_nulls` is set when the spliced column may hold a floordiv/floormod
/// zero-divisor null that `collect_expr_validity` would have to find: the
/// floor kernel made nulls, or a floor call hides in another kernel's
/// arguments.
auto try_splice_column_leaf(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars,
                            std::vector<NumericUpdateNode>& nodes, std::vector<ColumnValue>& temps,
                            RowRange range, bool& floor_nulls) -> std::optional<std::uint32_t> {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || !call->named_args.empty()) {
        return std::nullopt;
    }
    // The spliced kernel (`like`, a numeric cast) runs over the WHOLE table, so
    // under a partial range this leaf would re-evaluate the entire column once
    // per morsel — the O(morsels x rows) shape that has bitten this path
    // before. Decline instead; the caller falls back to the per-row loop, which
    // is linear in the range.
    if (!range.is_whole(input.rows())) {
        return std::nullopt;
    }

    // Either `Cast(kernel_call(...))` or a bare `kernel_call(...)` whose result
    // is already numeric. The cast fixes the leaf type; otherwise the kernel's
    // own result type does.
    const ir::CallExpr* kernel_call = call;
    std::optional<ExprType> want;
    if ((call->callee == "Int" || call->callee == "Int64") && call->args.size() == 1) {
        want = ExprType::Int;
        kernel_call = std::get_if<ir::CallExpr>(&call->args[0]->node);
    } else if (call->callee == "Float64" && call->args.size() == 1) {
        want = ExprType::Double;
        kernel_call = std::get_if<ir::CallExpr>(&call->args[0]->node);
    }
    if (kernel_call == nullptr) {
        return std::nullopt;
    }

    const BuiltinFn* fn = find_builtin(kernel_call->callee);
    if (fn == nullptr || !use_column_kernel(*fn, *kernel_call)) {
        return std::nullopt;
    }
    // Splice a kernel only if its result validity is exactly its inputs'
    // validity. The numeric fast path recomputes the field's validity with
    // `collect_expr_validity`, which ANDs the input columns' masks; a kernel that
    // *changes* nulls would then be re-nulled on the rows it just resolved. The
    // null-handling kernels (fill_null/coalesce/float_clean) are exactly those.
    // A `switch` with no `default` makes a newly added kernel a compile error
    // here -- it must state its validity behaviour rather than default into the
    // fast (and possibly wrong) path.
    const auto preserves_input_validity = [](ScalarKernel kernel) {
        switch (kernel) {
            case ScalarKernel::Like:
            case ScalarKernel::StringLength:
            case ScalarKernel::NumericCast:
            // A zero divisor's null, which `collect_expr_validity` adds for
            // floordiv/floormod as it does for `%`.
            case ScalarKernel::FloorDivMod:
                return true;
            case ScalarKernel::FillNull:
            case ScalarKernel::Coalesce:
            case ScalarKernel::FloatClean:
            case ScalarKernel::None:
                return false;
        }
        // Unreachable: the switch is exhaustive (a new ScalarKernel is a
        // -Wswitch compile error above). Loud rather than a silent `false`.
        invariant_violation("preserves_input_validity: unhandled ScalarKernel");
    };
    if (!preserves_input_validity(fn->scalar_kernel)) {
        return std::nullopt;
    }
    const ColumnEvalFn kernel = column_eval_of(*fn);
    if (kernel == nullptr) {
        return std::nullopt;
    }
    const ColumnEvalCtx ctx{.scalars = scalars, .externs = nullptr, .window = std::nullopt};
    auto col = kernel(*kernel_call, input, input.rows(), ctx);
    if (!col.has_value()) {
        return std::nullopt;
    }
    // A floor kernel's validity carries its arguments' nulls too, so any
    // validity counts; another kernel's arguments are searched for a floor call.
    // (No kernel spliced today can hold one: a scalar kernel takes only columns
    // and literals, and the column-only builtins have no kernel to splice. The
    // search keeps a future one from hiding a floor null.)
    const bool floor_argument =
        std::ranges::any_of(kernel_call->args,
                            [](const auto& arg) { return contains_floor_division(*arg); }) ||
        std::ranges::any_of(kernel_call->named_args,
                            [](const auto& arg) { return contains_floor_division(*arg.value); });
    if (fn->scalar_kernel == ScalarKernel::FloorDivMod ? col->validity.has_value()
                                                       : floor_argument) {
        floor_nulls = true;
    }
    // No cast wrapper: keep the kernel's own numeric type; a bool result with no
    // cast is not a numeric leaf, so decline (the per-row path handles it).
    if (!want.has_value()) {
        if (std::holds_alternative<Column<std::int64_t>>(col->column)) {
            want = ExprType::Int;
        } else if (std::holds_alternative<Column<double>>(col->column)) {
            want = ExprType::Double;
        } else {
            return std::nullopt;
        }
    }

    auto numeric = to_numeric_column(col->column, *want);
    if (!numeric.has_value()) {
        return std::nullopt;
    }
    temps.push_back(std::move(*numeric));

    NumericUpdateNode node;
    node.type = *want;
    if (*want == ExprType::Int) {
        node.kind = NumericUpdateNode::Kind::IntColumn;
        node.i64 = std::get<Column<std::int64_t>>(temps.back()).data();
    } else {
        node.kind = NumericUpdateNode::Kind::DoubleColumn;
        node.dbl = std::get<Column<double>>(temps.back()).data();
    }
    nodes.push_back(node);
    g_column_kernel_splices.fetch_add(1, std::memory_order_relaxed);
    return static_cast<std::uint32_t>(nodes.size() - 1);
}

auto try_compile_numeric_update_expr(const ir::Expr& expr, const Table& input,
                                     const ScalarRegistry* scalars,
                                     std::vector<NumericUpdateNode>& nodes,
                                     std::vector<ColumnValue>& temps, RowRange range,
                                     bool& floor_nulls) -> std::optional<std::uint32_t> {
    if (const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node)) {
        auto left = try_compile_numeric_update_expr(*bin->left, input, scalars, nodes, temps, range,
                                                    floor_nulls);
        if (!left.has_value()) {
            return std::nullopt;
        }
        auto right = try_compile_numeric_update_expr(*bin->right, input, scalars, nodes, temps,
                                                     range, floor_nulls);
        if (!right.has_value()) {
            return std::nullopt;
        }

        const auto left_type = nodes[*left].type;
        const auto right_type = nodes[*right].type;
        NumericUpdateNode node;
        node.kind = NumericUpdateNode::Kind::Op;
        node.op = bin->op;
        node.left = *left;
        node.right = *right;
        node.type = bin->op == ir::ArithmeticOp::Div || left_type == ExprType::Double ||
                            right_type == ExprType::Double
                        ? ExprType::Double
                        : ExprType::Int;
        nodes.push_back(node);
        return static_cast<std::uint32_t>(nodes.size() - 1);
    }

    // round(x, mode) → Int: compile the value child and wrap in a UnaryToInt
    // node whose kernel is fixed by the (compile-time) mode.
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node);
        call && (call->callee == "round" && call->args.size() == 2 && call->named_args.empty())) {
        const auto mode = round_mode_arg(*call->args[1]);
        if (!mode.has_value()) {
            return std::nullopt;
        }

        auto child = try_compile_numeric_update_expr(*call->args[0], input, scalars, nodes, temps,
                                                     range, floor_nulls);
        if (!child.has_value()) {
            return std::nullopt;
        }
        NumericUpdateNode node;
        node.kind = NumericUpdateNode::Kind::UnaryToInt;
        node.type = ExprType::Int;
        node.left = *child;
        node.round_mode = *mode;
        nodes.push_back(node);
        return static_cast<std::uint32_t>(nodes.size() - 1);
    }

    // pmin / pmax over numeric args: fold the (variadic) argument list into a
    // left-associative chain of Min/Max nodes so the elementwise clip lands on
    // this no-variant fast path instead of the per-row scalar-registry loop.
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        const bool is_min = call->callee == "pmin";
        const bool is_max = call->callee == "pmax";
        if ((is_min || is_max) && call->args.size() >= 2 && call->named_args.empty()) {
            std::optional<std::uint32_t> acc;
            for (const auto& arg : call->args) {
                auto a = try_compile_numeric_update_expr(*arg, input, scalars, nodes, temps, range,
                                                         floor_nulls);
                if (!a.has_value()) {
                    return std::nullopt;  // non-numeric arg (string/date/…): slow path
                }
                if (!acc.has_value()) {
                    acc = a;
                    continue;
                }
                NumericUpdateNode node;
                node.kind = is_min ? NumericUpdateNode::Kind::Min : NumericUpdateNode::Kind::Max;
                node.left = *acc;
                node.right = *a;
                node.type =
                    (nodes[*acc].type == ExprType::Double || nodes[*a].type == ExprType::Double)
                        ? ExprType::Double
                        : ExprType::Int;
                nodes.push_back(node);
                acc = static_cast<std::uint32_t>(nodes.size() - 1);
            }
            return acc;
        }
        // Unary double→double math (sqrt/log/exp/…, and abs/floor/ceil/trunc on
        // a Double argument): compile the child, wrap in a UnaryDouble node.
        if (call->args.size() == 1 && call->named_args.empty()) {
            if (const auto fn = lookup_unary_math(call->callee); fn.has_value()) {
                auto child = try_compile_numeric_update_expr(*call->args[0], input, scalars, nodes,
                                                             temps, range, floor_nulls);
                if (!child.has_value()) {
                    return std::nullopt;
                }
                // abs/floor/ceil/trunc keep an Int argument Int — leave those to
                // the generic path (this fast node always yields Double).
                if (unary_math_is_type_preserving(*fn) && nodes[*child].type != ExprType::Double) {
                    return std::nullopt;
                }
                NumericUpdateNode node;
                node.kind = NumericUpdateNode::Kind::UnaryDouble;
                node.type = ExprType::Double;
                node.left = *child;
                node.dbl_fn = *fn;
                nodes.push_back(node);
                return static_cast<std::uint32_t>(nodes.size() - 1);
            }
        }
        // A column-kernel call (e.g. `Int64(like(col, "pat"))`): evaluate it once
        // into a numeric column leaf rather than dropping the whole enclosing
        // expression to the per-row evaluator.
        return try_splice_column_leaf(expr, input, scalars, nodes, temps, range, floor_nulls);
    }

    auto operand = resolve_fast_operand(expr, input, scalars);
    if (!operand.has_value()) {
        return std::nullopt;
    }
    if (operand->kind != ExprType::Int && operand->kind != ExprType::Double) {
        return std::nullopt;
    }

    NumericUpdateNode node;
    node.type = operand->kind;
    if (operand->is_column) {
        if (operand->kind == ExprType::Int) {
            node.kind = NumericUpdateNode::Kind::IntColumn;
            // Leaves are read as `node.i64[block_offset + i]` with a block
            // offset relative to the range, so advancing the base pointer here
            // is all the range costs the tree.
            node.i64 =
                std::get<Column<std::int64_t>>(*operand->column).integer_view() + range.begin;
        } else {
            node.kind = NumericUpdateNode::Kind::DoubleColumn;
            node.dbl = std::get<Column<double>>(*operand->column).data() + range.begin;
        }
    } else {
        if (operand->kind == ExprType::Int) {
            node.kind = NumericUpdateNode::Kind::IntLiteral;
            node.int_lit = get_int_value(*operand, 0);
        } else {
            node.kind = NumericUpdateNode::Kind::DoubleLiteral;
            node.dbl_lit = get_double_value(*operand, 0);
        }
    }

    nodes.push_back(node);
    return static_cast<std::uint32_t>(nodes.size() - 1);
}

constexpr std::size_t kNumericUpdateBlockRows = 256;
constexpr std::uint8_t kNumericEvalInt = 1U;
constexpr std::uint8_t kNumericEvalDouble = 2U;

// NumericUpdateNode is post-order. Evaluate it in small blocks so operator
// dispatch happens per node/block and each inner loop can auto-vectorize.
template <typename T>
struct NumericBlockValue {
    const T* data = nullptr;  // nullptr means broadcast `scalar`.
    T scalar{};
};

auto mark_numeric_double_subtree(const std::vector<NumericUpdateNode>& nodes, std::uint32_t idx,
                                 std::vector<std::uint8_t>& modes) -> void {
    if ((modes[idx] & kNumericEvalDouble) != 0U) {
        return;
    }
    modes[idx] |= kNumericEvalDouble;
    const auto& node = nodes[idx];
    switch (node.kind) {
        case NumericUpdateNode::Kind::Op:
        case NumericUpdateNode::Kind::Min:
        case NumericUpdateNode::Kind::Max:
            mark_numeric_double_subtree(nodes, node.left, modes);
            mark_numeric_double_subtree(nodes, node.right, modes);
            break;
        case NumericUpdateNode::Kind::UnaryDouble:
        case NumericUpdateNode::Kind::UnaryToInt:
            mark_numeric_double_subtree(nodes, node.left, modes);
            break;
        case NumericUpdateNode::Kind::IntColumn:
        case NumericUpdateNode::Kind::DoubleColumn:
        case NumericUpdateNode::Kind::IntLiteral:
        case NumericUpdateNode::Kind::DoubleLiteral:
            break;
    }
}

auto mark_numeric_int_subtree(const std::vector<NumericUpdateNode>& nodes, std::uint32_t idx,
                              std::vector<std::uint8_t>& modes) -> void {
    if ((modes[idx] & kNumericEvalInt) != 0U) {
        return;
    }
    modes[idx] |= kNumericEvalInt;
    const auto& node = nodes[idx];
    switch (node.kind) {
        case NumericUpdateNode::Kind::Op:
        case NumericUpdateNode::Kind::Min:
        case NumericUpdateNode::Kind::Max:
            mark_numeric_int_subtree(nodes, node.left, modes);
            mark_numeric_int_subtree(nodes, node.right, modes);
            break;
        case NumericUpdateNode::Kind::UnaryToInt:
            // round-like nodes evaluate their input with the Double semantics of
            // the old recursive evaluator, even when the child is Int-typed.
            mark_numeric_double_subtree(nodes, node.left, modes);
            break;
        case NumericUpdateNode::Kind::IntColumn:
        case NumericUpdateNode::Kind::IntLiteral:
            break;
        case NumericUpdateNode::Kind::DoubleColumn:
        case NumericUpdateNode::Kind::DoubleLiteral:
        case NumericUpdateNode::Kind::UnaryDouble:
            invariant_violation("mark_numeric_int_subtree: unexpected double node");
    }
}

template <typename T, typename Fn>
auto eval_numeric_binary_block(T* dst, NumericBlockValue<T> lhs, NumericBlockValue<T> rhs,
                               std::size_t count, const Fn& fn) -> void {
    if (lhs.data != nullptr && rhs.data != nullptr) {
        for (std::size_t i = 0; i < count; ++i) {
            dst[i] = fn(lhs.data[i], rhs.data[i]);
        }
    } else if (lhs.data != nullptr) {
        for (std::size_t i = 0; i < count; ++i) {
            dst[i] = fn(lhs.data[i], rhs.scalar);
        }
    } else if (rhs.data != nullptr) {
        for (std::size_t i = 0; i < count; ++i) {
            dst[i] = fn(lhs.scalar, rhs.data[i]);
        }
    } else {
        std::fill_n(dst, count, fn(lhs.scalar, rhs.scalar));
    }
}

auto eval_numeric_double_node_block(const NumericUpdateNode& node, std::uint32_t idx,
                                    std::vector<NumericBlockValue<double>>& values, double* dst,
                                    std::size_t row_offset, std::size_t count) -> void {
    auto& value = values[idx];
    switch (node.kind) {
        case NumericUpdateNode::Kind::IntColumn:
            for (std::size_t i = 0; i < count; ++i) {
                dst[i] = static_cast<double>(node.i64[row_offset + i]);
            }
            value = NumericBlockValue<double>{.data = dst};
            return;
        case NumericUpdateNode::Kind::DoubleColumn:
            value = NumericBlockValue<double>{.data = node.dbl + row_offset};
            return;
        case NumericUpdateNode::Kind::IntLiteral:
            value = NumericBlockValue<double>{.scalar = static_cast<double>(node.int_lit)};
            return;
        case NumericUpdateNode::Kind::DoubleLiteral:
            value = NumericBlockValue<double>{.scalar = node.dbl_lit};
            return;
        case NumericUpdateNode::Kind::Op: {
            const auto lhs = values[node.left];
            const auto rhs = values[node.right];
            value = NumericBlockValue<double>{.data = dst};
            switch (node.op) {
                case ir::ArithmeticOp::Add:
                    eval_numeric_binary_block(dst, lhs, rhs, count,
                                              [](double a, double b) { return a + b; });
                    return;
                case ir::ArithmeticOp::Sub:
                    eval_numeric_binary_block(dst, lhs, rhs, count,
                                              [](double a, double b) { return a - b; });
                    return;
                case ir::ArithmeticOp::Mul:
                    eval_numeric_binary_block(dst, lhs, rhs, count,
                                              [](double a, double b) { return a * b; });
                    return;
                case ir::ArithmeticOp::Div:
                    eval_numeric_binary_block(dst, lhs, rhs, count,
                                              [](double a, double b) { return a / b; });
                    return;
                case ir::ArithmeticOp::Mod:
                    eval_numeric_binary_block(dst, lhs, rhs, count,
                                              [](double a, double b) { return std::fmod(a, b); });
                    return;
            }
            invariant_violation("eval_numeric_double_node_block: unknown arithmetic op");
        }
        case NumericUpdateNode::Kind::Min:
            eval_numeric_binary_block(dst, values[node.left], values[node.right], count,
                                      [](double a, double b) { return row_min(a, b); });
            value = NumericBlockValue<double>{.data = dst};
            return;
        case NumericUpdateNode::Kind::Max:
            eval_numeric_binary_block(dst, values[node.left], values[node.right], count,
                                      [](double a, double b) { return row_max(a, b); });
            value = NumericBlockValue<double>{.data = dst};
            return;
        case NumericUpdateNode::Kind::UnaryDouble: {
            const auto src = values[node.left];
            if (src.data == nullptr) {
                value =
                    NumericBlockValue<double>{.scalar = apply_unary_math(node.dbl_fn, src.scalar)};
            } else {
                apply_unary_math(node.dbl_fn, src.data, dst, count);
                value = NumericBlockValue<double>{.data = dst};
            }
            return;
        }
        case NumericUpdateNode::Kind::UnaryToInt: {
            const auto src = values[node.left];
            if (src.data == nullptr) {
                value = NumericBlockValue<double>{
                    .scalar = static_cast<double>(round_one(src.scalar, node.round_mode))};
            } else {
                round_into(src.data, dst, count, node.round_mode);
                value = NumericBlockValue<double>{.data = dst};
            }
            return;
        }
    }
    invariant_violation("eval_numeric_double_node_block: unknown node kind");
}

auto eval_numeric_int_node_block(const NumericUpdateNode& node, std::uint32_t idx,
                                 std::vector<NumericBlockValue<std::int64_t>>& int_values,
                                 const std::vector<NumericBlockValue<double>>& double_values,
                                 std::int64_t* dst, std::size_t row_offset, std::size_t count)
    -> void {
    auto& value = int_values[idx];
    switch (node.kind) {
        case NumericUpdateNode::Kind::IntColumn:
            if (const auto* wide = node.i64.wide_data()) {
                value = NumericBlockValue<std::int64_t>{.data = wide + row_offset};
            } else {
                for (std::size_t i = 0; i < count; ++i)
                    dst[i] = node.i64[row_offset + i];
                value = NumericBlockValue<std::int64_t>{.data = dst};
            }
            return;
        case NumericUpdateNode::Kind::IntLiteral:
            value = NumericBlockValue<std::int64_t>{.scalar = node.int_lit};
            return;
        case NumericUpdateNode::Kind::Op: {
            const auto lhs = int_values[node.left];
            const auto rhs = int_values[node.right];
            value = NumericBlockValue<std::int64_t>{.data = dst};
            switch (node.op) {
                case ir::ArithmeticOp::Add:
                    eval_numeric_binary_block(dst, lhs, rhs, count,
                                              [](std::int64_t a, std::int64_t b) { return a + b; });
                    return;
                case ir::ArithmeticOp::Sub:
                    eval_numeric_binary_block(dst, lhs, rhs, count,
                                              [](std::int64_t a, std::int64_t b) { return a - b; });
                    return;
                case ir::ArithmeticOp::Mul:
                    eval_numeric_binary_block(dst, lhs, rhs, count,
                                              [](std::int64_t a, std::int64_t b) { return a * b; });
                    return;
                case ir::ArithmeticOp::Div:
                    eval_numeric_binary_block(
                        dst, lhs, rhs, count,
                        [](std::int64_t a, std::int64_t b) { return safe_idiv(a, b); });
                    return;
                case ir::ArithmeticOp::Mod:
                    eval_numeric_binary_block(
                        dst, lhs, rhs, count,
                        [](std::int64_t a, std::int64_t b) { return safe_imod(a, b); });
                    return;
            }
            invariant_violation("eval_numeric_int_node_block: unknown arithmetic op");
        }
        case NumericUpdateNode::Kind::Min:
            eval_numeric_binary_block(dst, int_values[node.left], int_values[node.right], count,
                                      [](std::int64_t a, std::int64_t b) { return b < a ? b : a; });
            value = NumericBlockValue<std::int64_t>{.data = dst};
            return;
        case NumericUpdateNode::Kind::Max:
            eval_numeric_binary_block(dst, int_values[node.left], int_values[node.right], count,
                                      [](std::int64_t a, std::int64_t b) { return b > a ? b : a; });
            value = NumericBlockValue<std::int64_t>{.data = dst};
            return;
        case NumericUpdateNode::Kind::UnaryToInt: {
            const auto src = double_values[node.left];
            if (src.data == nullptr) {
                value = NumericBlockValue<std::int64_t>{.scalar =
                                                            round_one(src.scalar, node.round_mode)};
            } else {
                round_into(src.data, dst, count, node.round_mode);
                value = NumericBlockValue<std::int64_t>{.data = dst};
            }
            return;
        }
        case NumericUpdateNode::Kind::DoubleColumn:
        case NumericUpdateNode::Kind::DoubleLiteral:
        case NumericUpdateNode::Kind::UnaryDouble:
            invariant_violation("eval_numeric_int_node_block: unexpected double node");
    }
    invariant_violation("eval_numeric_int_node_block: unknown node kind");
}

/// Evaluate a compiled numeric tree into one caller-owned dense range.  The
/// same block/scratch schedule serves both the ordinary materialising evaluator
/// and parallel update windows; only ownership of the root column differs.
auto eval_numeric_update_blocks_into(const std::vector<NumericUpdateNode>& nodes,
                                     std::uint32_t root, std::size_t rows, ExprType output_kind,
                                     std::int64_t* out_int, double* out_double) -> void {
    if (rows == 0) {
        // An empty range is a legitimate shape, not a missing destination: a
        // filter that selects nothing, or a zero-row morsel. `Column<T>::
        // resize_for_overwrite(0)` leaves `data()` null, so the output-pointer
        // checks below would report an absent destination for a write that has
        // nothing to write. Returning here also skips the scratch allocation,
        // which no block would have used. Before this function was split out of
        // `eval_numeric_update_blocks` the empty case fell out of the block loop
        // never running; the split turned it into an abort.
        return;
    }
    std::vector<std::uint8_t> modes(nodes.size(), 0U);
    if (output_kind == ExprType::Double) {
        mark_numeric_double_subtree(nodes, root, modes);
    } else {
        mark_numeric_int_subtree(nodes, root, modes);
    }

    const bool needs_double = std::ranges::any_of(
        modes, [](std::uint8_t mode) { return (mode & kNumericEvalDouble) != 0U; });
    const bool needs_int = std::ranges::any_of(
        modes, [](std::uint8_t mode) { return (mode & kNumericEvalInt) != 0U; });
    std::vector<double> double_scratch(needs_double ? nodes.size() * kNumericUpdateBlockRows : 0U);
    std::vector<std::int64_t> int_scratch(needs_int ? nodes.size() * kNumericUpdateBlockRows : 0U);
    std::vector<NumericBlockValue<double>> double_values(nodes.size());
    std::vector<NumericBlockValue<std::int64_t>> int_values(nodes.size());

    if (output_kind == ExprType::Double) {
        if (out_double == nullptr) {
            invariant_violation("eval_numeric_update_blocks_into: missing double output");
        }
        for (std::size_t offset = 0; offset < rows; offset += kNumericUpdateBlockRows) {
            const std::size_t count = std::min(kNumericUpdateBlockRows, rows - offset);
            for (std::uint32_t idx = 0; idx <= root; ++idx) {
                if ((modes[idx] & kNumericEvalDouble) == 0U) {
                    continue;
                }
                double* dst = idx == root ? out_double + offset
                                          : double_scratch.data() + (static_cast<std::size_t>(idx) *
                                                                     kNumericUpdateBlockRows);
                eval_numeric_double_node_block(nodes[idx], idx, double_values, dst, offset, count);
            }
            const auto root_value = double_values[root];
            double* out_block = out_double + offset;
            if (root_value.data == nullptr) {
                std::fill_n(out_block, count, root_value.scalar);
            } else if (root_value.data != out_block) {
                std::copy_n(root_value.data, count, out_block);
            }
        }
        return;
    }

    if (out_int == nullptr) {
        invariant_violation("eval_numeric_update_blocks_into: missing int output");
    }
    for (std::size_t offset = 0; offset < rows; offset += kNumericUpdateBlockRows) {
        const std::size_t count = std::min(kNumericUpdateBlockRows, rows - offset);
        for (std::uint32_t idx = 0; idx <= root; ++idx) {
            if ((modes[idx] & kNumericEvalDouble) != 0U) {
                double* dst = double_scratch.data() +
                              (static_cast<std::size_t>(idx) * kNumericUpdateBlockRows);
                eval_numeric_double_node_block(nodes[idx], idx, double_values, dst, offset, count);
            }
            if ((modes[idx] & kNumericEvalInt) != 0U) {
                std::int64_t* dst =
                    idx == root ? out_int + offset
                                : int_scratch.data() +
                                      (static_cast<std::size_t>(idx) * kNumericUpdateBlockRows);
                eval_numeric_int_node_block(nodes[idx], idx, int_values, double_values, dst, offset,
                                            count);
            }
        }
        const auto root_value = int_values[root];
        std::int64_t* out_block = out_int + offset;
        if (root_value.data == nullptr) {
            std::fill_n(out_block, count, root_value.scalar);
        } else if (root_value.data != out_block) {
            std::copy_n(root_value.data, count, out_block);
        }
    }
}

auto eval_numeric_update_blocks(const std::vector<NumericUpdateNode>& nodes, std::uint32_t root,
                                std::size_t rows, ExprType output_kind) -> ColumnValue {
    if (output_kind == ExprType::Double) {
        Column<double> out;
        out.resize_for_overwrite(rows);
        eval_numeric_update_blocks_into(nodes, root, rows, output_kind, nullptr, out.data());
        return ColumnValue{std::move(out)};
    }
    Column<std::int64_t> out;
    out.resize_for_overwrite(rows);
    eval_numeric_update_blocks_into(nodes, root, rows, output_kind, out.data(), nullptr);
    return ColumnValue{std::move(out)};
}

// SIMD fast path for the hot 2-argument `pmin`/`pmax` shape (e.g. the
// winsorising clip `pmin(price, 500.0)`), mirroring try_fast_update_binary's
// branch-free array kernels. Only fires when both operands resolve to a raw
// pointer/scalar of the *same* numeric category (both Double or both Int) — a
// mixed int/double clip or a nested pmin(pmax(...)) falls through to the generic
// blocked NumericUpdateNode evaluator.
auto try_fast_update_pminmax(const ir::Expr& expr, const Table& input, RowRange range,
                             ExprType output_kind, const ScalarRegistry* scalars)
    -> std::optional<ColumnValue> {
    // `rows` is the output width; `begin` offsets every read of an input column
    // so the result is dense for the range.
    const std::size_t rows = range.count;
    const std::size_t begin = range.begin;
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr) {
        return std::nullopt;
    }
    const bool is_min = call->callee == "pmin";
    const bool is_max = call->callee == "pmax";
    if ((!is_min && !is_max) || call->args.size() != 2 || !call->named_args.empty()) {
        return std::nullopt;
    }
    auto left = resolve_fast_operand(*call->args[0], input, scalars);
    auto right = resolve_fast_operand(*call->args[1], input, scalars);
    if (!left || !right || left->kind != output_kind || right->kind != output_kind) {
        return std::nullopt;  // mixed int/double or non-numeric: generic path
    }
    if (!left->is_column && !right->is_column) {
        return std::nullopt;  // two scalars: nothing to vectorize, and no column to read
    }

    const auto run = [&](auto* dst, auto lp, auto ls, auto rp, auto rs) {
        using V = std::decay_t<decltype(ls)>;
        const auto pick = [is_min](V a, V b) -> V {
            return is_min ? row_min(a, b) : row_max(a, b);
        };
        // A local trip count: an int64_t store may alias the captured size_t
        // rows, which would be reloaded every row and block vectorization.
        const std::size_t n = rows;
        if (lp && rp) {
            for (std::size_t i = 0; i < n; ++i)
                dst[i] = pick(lp[i], rp[i]);
        } else if (lp) {
            for (std::size_t i = 0; i < n; ++i)
                dst[i] = pick(lp[i], rs);
        } else {
            for (std::size_t i = 0; i < n; ++i)
                dst[i] = pick(ls, rp[i]);
        }
    };

    if (output_kind == ExprType::Double) {
        const double* lp =
            left->is_column ? std::get<Column<double>>(*left->column).data() + begin : nullptr;
        const double* rp =
            right->is_column ? std::get<Column<double>>(*right->column).data() + begin : nullptr;
        Column<double> out;
        out.resize_for_overwrite(rows);
        run(out.data(), lp, left->is_column ? 0.0 : get_double_value(*left, 0), rp,
            right->is_column ? 0.0 : get_double_value(*right, 0));
        return ColumnValue{std::move(out)};
    }
    if (output_kind == ExprType::Int) {
        const IntegerView lp =
            left->is_column ? std::get<Column<std::int64_t>>(*left->column).integer_view() + begin
                            : nullptr;
        const IntegerView rp =
            right->is_column ? std::get<Column<std::int64_t>>(*right->column).integer_view() + begin
                             : nullptr;
        Column<std::int64_t> out;
        out.resize_for_overwrite(rows);
        run(out.data(), lp, left->is_column ? std::int64_t{0} : get_int_value(*left, 0), rp,
            right->is_column ? std::int64_t{0} : get_int_value(*right, 0));
        return ColumnValue{std::move(out)};
    }
    return std::nullopt;
}

}  // namespace

// Forward declaration: try_fast_update_unary materialises a computed log/exp
// argument through the full numeric fast path, which is defined just below it.

namespace {

// SIMD fast path for the hot unary-over-column shapes: the auto-vectorisable
// double→double ops (sqrt/abs/floor/ceil/trunc) directly over a Double column,
// round(col, mode) → Int, and libmvec log/exp (which also accept a fast-
// computable argument, materialised first). Dispatching on the op outside the
// loop keeps each body a direct, inlinable kernel (vsqrtpd/vandpd/vroundpd) or a
// libmvec chunk. Remaining transcendentals (trig/hyperbolic) fall through to the
// scalar tree-walk.
auto try_fast_update_unary(const ir::Expr& expr, const Table& input, RowRange range,
                           ExprType output_kind, const ScalarRegistry* scalars)
    -> std::optional<ColumnValue> {
    // `rows` is the output width; `begin` offsets every read of an input column
    // so the result is dense for the range.
    const std::size_t rows = range.count;
    const std::size_t begin = range.begin;
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || !call->named_args.empty()) {
        return std::nullopt;
    }

    if (call->callee == "round" && call->args.size() == 2 && output_kind == ExprType::Int) {
        const auto mode = round_mode_arg(*call->args[1]);
        auto arg = resolve_fast_operand(*call->args[0], input, scalars);
        if (!mode.has_value() || !arg || !arg->is_column || arg->kind != ExprType::Double) {
            return std::nullopt;
        }
        const double* src = std::get<Column<double>>(*arg->column).data() + begin;
        Column<std::int64_t> out;
        out.resize_for_overwrite(rows);
        round_into(src, out.data(), rows, *mode);
        return ColumnValue{std::move(out)};
    }

    // double -> double math over a Double column: one column kernel
    // (`apply_unary_math`: vroundpd/vandpd/vsqrtpd, libmvec for the
    // transcendentals). A widening function also takes any fast-computable
    // argument, materialised to a temp column first; abs/floor/ceil/trunc over
    // anything but a Double column fall through to the blocked tree.
    const auto fn = call->args.size() == 1 ? lookup_unary_math(call->callee) : std::nullopt;
    if (fn.has_value() && output_kind == ExprType::Double) {
        auto arg = resolve_fast_operand(*call->args[0], input, scalars);
        ColumnValue owned;  // backing store if the argument is computed
        const double* src = nullptr;
        if (arg && arg->is_column && arg->kind == ExprType::Double) {
            src = std::get<Column<double>>(*arg->column).data() + begin;
        } else {
            if (unary_math_is_type_preserving(*fn)) {
                return std::nullopt;
            }
            // Ranged: the temp comes back dense for the range, so the
            // `owned` pointer below is read at offset 0, not `begin`.
            auto materialised = try_fast_update_numeric_expr(*call->args[0], input, range,
                                                             ExprType::Double, scalars);
            if (!materialised || !std::holds_alternative<Column<double>>(*materialised)) {
                return std::nullopt;  // non-double / non-fast arg: tree-walk
            }
            owned = std::move(*materialised);
            src = std::get<Column<double>>(owned).data();
        }
        Column<double> out;
        out.resize_for_overwrite(rows);
        apply_unary_math(*fn, src, out.data(), rows);
        return ColumnValue{std::move(out)};
    }
    return std::nullopt;
}

}  // namespace

auto column_kernel_splice_count() -> std::uint64_t {
    return g_column_kernel_splices.load(std::memory_order_relaxed);
}

void reset_column_kernel_splice_count() {
    g_column_kernel_splices.store(0, std::memory_order_relaxed);
}

auto try_fast_update_numeric_expr(const ir::Expr& expr, const Table& input, RowRange range,
                                  ExprType output_kind, const ScalarRegistry* scalars,
                                  bool* floor_nulls) -> std::optional<ColumnValue> {
    // Possible unless the compiled tree below proves otherwise: the paths
    // before it can evaluate a floor call through a materialised argument.
    if (floor_nulls != nullptr) {
        *floor_nulls = true;
    }
    const std::size_t rows = range.count;
    if (auto fast = try_fast_update_binary(expr, input, range, output_kind, scalars);
        fast.has_value()) {
        return fast;
    }
    if (auto fast = try_fast_update_pminmax(expr, input, range, output_kind, scalars);
        fast.has_value()) {
        return fast;
    }
    if (auto fast = try_fast_update_unary(expr, input, range, output_kind, scalars);
        fast.has_value()) {
        return fast;
    }
    if (output_kind != ExprType::Int && output_kind != ExprType::Double) {
        return std::nullopt;
    }

    std::vector<NumericUpdateNode> nodes;
    nodes.reserve(8);
    // Owns any columns materialized by `try_splice_column_leaf` (e.g. a compiled
    // `like`). Must outlive `eval_numeric_update_blocks`, which reads leaf data
    // pointers into these; reserved so pushes never reallocate mid-compile.
    std::vector<ColumnValue> temps;
    temps.reserve(8);
    bool spliced_floor_nulls = false;
    auto root = try_compile_numeric_update_expr(expr, input, scalars, nodes, temps, range,
                                                spliced_floor_nulls);
    if (!root.has_value() || nodes[*root].type != output_kind) {
        return std::nullopt;
    }
    if (floor_nulls != nullptr) {
        *floor_nulls = spliced_floor_nulls;
    }
    return eval_numeric_update_blocks(nodes, *root, rows, output_kind);
}

namespace {

/// The parallel field splitter owns a full destination column before it starts
/// its morsels.  Compile the same range-native numeric tree used by the serial
/// evaluator, but let its root write straight into this morsel's disjoint
/// output window.  A decline is intentional: callers keep the semantic
/// fallback for any expression the numeric compiler does not own.
auto try_write_compiled_numeric_update_expr(const ir::Expr& expr, const Table& input,
                                            RowRange range, ExprType output_kind,
                                            const ScalarRegistry* scalars, std::int64_t* dst_int,
                                            double* dst_double) -> bool {
    if ((output_kind != ExprType::Int && output_kind != ExprType::Double) ||
        (output_kind == ExprType::Int && dst_int == nullptr) ||
        (output_kind == ExprType::Double && dst_double == nullptr)) {
        return false;
    }
    std::vector<NumericUpdateNode> nodes;
    nodes.reserve(8);
    std::vector<ColumnValue> temps;
    temps.reserve(8);
    // The caller searches the validity for floor-division nulls itself.
    bool floor_nulls = true;
    const auto root =
        try_compile_numeric_update_expr(expr, input, scalars, nodes, temps, range, floor_nulls);
    if (!root.has_value() || nodes[*root].type != output_kind) {
        return false;
    }
    eval_numeric_update_blocks_into(nodes, *root, range.count, output_kind, dst_int, dst_double);
    return true;
}

// Append a computed field column, carrying its validity bitmap when present.
// Its whole null-ness is kept: a field marked `carry_poison` brings poison.
auto add_computed_column(Table& table, const std::string& alias, ComputedColumn col) -> void {
    table.add_column(alias, std::move(col.column));
    table.columns[table.index.at(alias)].validity = std::move(col.validity);
}

}  // namespace

namespace {

// Like update_table but passes the window clause's duration to the shared
// field evaluator, so rolling aggregates without a per-call window use it.
// An order-dependent field (lag/lead/cum*/rolling_*/fill_*) reads rows other
// than its own, so it only means anything when the adjacent row is the one the
// author meant. A `by` clause upstream establishes that some keys partition the
// rows; after that, an UNPARTITIONED order-dependent call reads across a
// partition into another group's rows.
//
// Both grouped layouts are hazardous and the check does not distinguish them:
// `window` + `by` emits group-major runs (only each run's last row reads
// across), while `resample` + `by` emits interleaved rows (every row does).
//
// The producers record the keys; this consults them. Per-group evaluation
// builds fresh slices that inherit no grouping, so the correctly-partitioned
// case passes without this needing to know about `by` at all.
auto check_row_order(const Table& input, const std::vector<ir::FieldSpec>& fields)
    -> std::expected<void, std::string> {
    if (input.rows() < 2) {
        return {};
    }
    std::string fn;
    for (const auto& field : fields) {
        fn = ir::find_order_dependent_call(field.expr);
        if (!fn.empty()) {
            break;
        }
    }
    if (fn.empty()) {
        return {};
    }
    if (!input.grouped_by().empty()) {
        std::string keys;
        for (const auto& key : input.grouped_by()) {
            if (!keys.empty()) {
                keys += ", ";
            }
            keys += key;
        }
        return std::unexpected(
            fn + ": depends on the row order, but an upstream `by " + keys +
            "` grouped the rows, so the adjacent row can belong to a different group. Add `by " +
            keys + "` here so " + fn +
            " stops at the group edge, or `order` the table first to state the order you intend.");
    }
    return {};
}

}  // namespace

auto windowed_update_table(Table input, const std::vector<ir::FieldSpec>& fields,
                           ir::Duration duration, const ScalarRegistry* scalars,
                           const ExternRegistry* externs, const ExecutionContext& exec,
                           bool aligned) -> std::expected<Table, std::string> {
    if (!exec.operator_grain_policy.valid()) {
        return std::unexpected(
            "operator grain policy requires positive grains and an ordered map band");
    }
    if (collects_first(fields)) {
        return run_collecting_first(
            std::move(input), fields, [&](Table table, const std::vector<ir::FieldSpec>& segment) {
                return windowed_update_table(std::move(table), segment, duration, scalars, externs,
                                             exec, aligned);
            });
    }

    Table output = std::move(input);
    const std::size_t rows = output.rows();
    if (!output.time_index().has_value()) {
        return std::unexpected("window: requires a TimeFrame");
    }
    if (auto ok = check_row_order(output, fields); !ok) {
        return std::unexpected(ok.error());
    }
    // Reject mutation of the time index column
    for (const auto& field : fields) {
        if (field.alias == *output.time_index()) {
            return std::unexpected("cannot update time index column: " + field.alias);
        }
    }
    for (const auto& field : fields) {
        if (std::holds_alternative<ir::RankExpr>(field.expr.node)) {
            return std::unexpected("rank(): not supported inside windowed update");
        }
        if (const auto* col_ref = std::get_if<ir::ColumnRef>(&field.expr.node)) {
            const auto* entry = col_ref->lexical ? nullptr : output.find_entry(col_ref->name);
            if (entry != nullptr) {
                // `alias = other_column` renames rather than computes, so the
                // two names can share one buffer under the copy-on-write
                // invariant. Deep-copying here moved 26MB per renamed key
                // column on a q03-shaped scan — the join-key alignment idiom
                // (`select { o_orderkey = l_orderkey }`) hits this on nearly
                // every query.
                output.add_column_from(field.alias, *entry);
                continue;
            }
            if (scalars != nullptr) {
                if (const auto it = scalars->find(col_ref->name); it != scalars->end()) {
                    if (const auto* null = std::get_if<NullScalar>(&it->second)) {
                        // An all-null column of the binding's type.
                        auto [column, validity] = null_column(*null, rows);
                        output.add_column(field.alias, std::move(column), std::move(validity));
                        continue;
                    }
                    output.add_column(field.alias, broadcast_scalar_column(it->second, rows));
                    continue;
                }
            }
            return std::unexpected("unknown column '" + col_ref->name + "'");
        }
        // Shared field evaluator; ctx.window carries the enclosing `window`
        // clause's duration as the rolling_* fallback (a per-call window
        // overrides it).
        auto col = evaluate_field(field.expr, output, RowRange::whole(output.rows()),
                                  ColumnEvalCtx{.scalars = scalars,
                                                .externs = externs,
                                                .window = duration,
                                                .window_aligned = aligned,
                                                .exec = &exec});
        if (!col) {
            return std::unexpected(col.error());
        }
        add_computed_column(output, field.alias, std::move(*col));
    }
    normalize_time_index(output);
    return output;
}

namespace {

/// Clear one bit of a shared validity bitmap.
///
/// Groups scatter to disjoint ROWS, but a bitmap packs 64 rows into a word, so
/// two groups can meet inside one word — and unlike a filter's output, the rows
/// a group owns are scattered rather than contiguous, so there is no "only the
/// two edge words are shared" structure to exploit here. Every write must be
/// atomic. It is sound because these writes only ever turn bits OFF: AND is
/// commutative and associative, so the interleaving cannot matter.
inline void clear_validity_bit(std::uint64_t* words, std::size_t bit) noexcept {
    const std::uint64_t mask = ~(std::uint64_t{1} << (bit % 64));
#ifdef __cpp_lib_atomic_ref
    std::atomic_ref<std::uint64_t>(words[bit / 64]).fetch_and(mask, std::memory_order_relaxed);
#else
    // Apple's libc++ (macOS clang-werror leg) doesn't ship std::atomic_ref yet.
    // std::atomic<uint64_t> is a lock-free integral specialization and therefore
    // layout-compatible with a plain uint64_t, so a reinterpret_cast view gives
    // the same fetch-AND without needing atomic_ref.
    reinterpret_cast<std::atomic<std::uint64_t>*>(&words[bit / 64])
        ->fetch_and(mask, std::memory_order_relaxed);
#endif
}

/// How many workers should split the per-row bucketing loop, or 0 for serial.
///
/// Unlike the group loop below, this does NOT cap at the group count: it splits
/// row ranges, so a two-symbol table parallelises as readily as a thousand-symbol
/// one. That matters because bucketing is the phase that does not care how many
/// groups there are — it is one hash and compare per ROW.
[[nodiscard]] auto bucketing_worker_count(const ExecutionContext& exec, std::size_t rows)
    -> std::size_t {
    if (on_worker_pool_thread() || !exec.can_fan_out() || rows < exec.parallel_min_rows) {
        return 0;
    }
    const std::size_t pool_size = process_worker_pool().size();
    const std::size_t budget = exec.compute_budget();
    // Enough rows per worker that the per-worker hash index is worth building.
    const std::size_t workers =
        std::min({budget, pool_size,
                  std::max<std::size_t>(rows / exec.operator_grain_policy.update_bucket_rows, 1)});
    return workers < 2 ? 0 : workers;
}

/// How many workers should share a grouped windowed update's groups, or 0 to
/// run them serially.
///
/// Parallelism here is across GROUPS, not row ranges: each group's rolling
/// buffer must not cross a group boundary, so a group is the natural
/// indivisible unit. That also caps the speedup at the group count, which is
/// The columns a grouped update must scatter back into its full-size output.
///
/// A field introducing a NEW column is appended to the sub-result, so it sits
/// past `first_new_idx`. A field OVERWRITING an existing column mutates it in
/// place inside the slice instead, so it never appears there. Collecting only
/// the appended ones is why an overwrite used to be computed, made visible to
/// later fields in the same block, and then silently dropped from the result --
/// while the ungrouped paths applied it.
[[nodiscard]] auto written_field_names_for(const Table& first, std::size_t first_new_idx,
                                           const std::vector<ir::FieldSpec>& fields)
    -> std::vector<std::string> {
    std::vector<std::string> names;
    names.reserve(fields.size());
    for (std::size_t c = first_new_idx; c < first.columns.size(); ++c) {
        names.push_back(first.columns[c].name);
    }
    for (const auto& field : fields) {
        const bool appended = std::ranges::find(names, field.alias) != names.end();
        if (!appended && first.find(field.alias) != nullptr) {
            names.push_back(field.alias);
        }
    }
    return names;
}

/// why a two-symbol table gains nothing however many cores are free.
[[nodiscard]] auto grouped_window_worker_count(const ExecutionContext& exec,
                                               std::size_t remaining_groups, std::size_t rows,
                                               const Table& first_sub,
                                               const std::vector<std::string>& written_field_names,
                                               const std::vector<ir::FieldSpec>& fields)
    -> std::size_t {
    // `run_group` is reached from a worker only through this function, but the
    // pipeline executor can call the whole update from a pool thread. A nested
    // submit is safe there, but an outer fan-out already owns the pool.
    if (on_worker_pool_thread() || !exec.can_fan_out() || remaining_groups < 2) {
        return 0;
    }
    if (rows < exec.parallel_min_rows) {
        return 0;
    }
    // An extern call or a Generator would not merely be slower out of order —
    // it would answer differently. See `is_group_parallel_safe_expr`.
    for (const auto& field : fields) {
        if (!ir::is_group_parallel_safe_expr(field.expr)) {
            return 0;
        }
    }
    // A bool output column is bit-packed, and a group's rows are scattered, so
    // two groups writing one word would lose bits. Validity has the same shape
    // but is monotone and handled atomically; a bool VALUE is not monotone, so
    // it is refused instead. Rolling/aggregate fields are numeric in practice.
    for (const auto& fname : written_field_names) {
        const auto* sample = first_sub.find(fname);
        if (sample != nullptr && std::holds_alternative<Column<bool>>(*sample)) {
            return 0;
        }
    }
    const std::size_t pool_size = process_worker_pool().size();
    const std::size_t budget = exec.compute_budget();
    const std::size_t workers = std::min({budget, pool_size, remaining_groups});
    return workers < 2 ? 0 : workers;
}

/// Native reductions have no cross-group state: each worker can reduce and
/// scatter a complete CSR group independently. Validity lands later, after
/// workers have published which groups were all-null, so packed bitmap bytes
/// are never concurrently modified.
[[nodiscard]] auto grouped_reduction_worker_count(const ExecutionContext& exec,
                                                  std::size_t group_count, std::size_t rows)
    -> std::size_t {
    if (on_worker_pool_thread() || !exec.can_fan_out() || group_count < 2 ||
        rows < exec.parallel_min_rows) {
        return 0;
    }
    const std::size_t pool_size = process_worker_pool().size();
    const std::size_t budget = exec.compute_budget();
    const std::size_t workers = std::min({budget, pool_size, group_count});
    return workers < 2 ? 0 : workers;
}

template <typename KeyValue>
struct HashedKeyIndex {
    using Value = KeyValue;
    robin_hood::unordered_flat_map<Value, std::uint32_t> ids;

    auto find_or_add(Value value, std::uint32_t next) -> std::uint32_t {
        return ids.emplace(value, next).first->second;
    }
};

/// For values that are all below a small bound: a table answers for a hash.
struct CodeKeyIndex {
    using Value = std::size_t;
    std::vector<std::uint32_t> ids;

    explicit CodeKeyIndex(std::size_t bound)
        : ids(bound, std::numeric_limits<std::uint32_t>::max()) {}

    auto find_or_add(std::size_t code, std::uint32_t next) -> std::uint32_t {
        std::uint32_t& id = ids[code];
        if (id == std::numeric_limits<std::uint32_t>::max()) {
            id = next;
        }
        return id;
    }
};

/// The distinct values one range of rows holds, in order of first appearance.
template <typename Value>
struct KeyRange {
    static constexpr std::uint32_t kNone = std::numeric_limits<std::uint32_t>::max();
    std::vector<Value> met;  // the null group's entry is a placeholder
    std::uint32_t null_id = kNone;
    std::vector<std::uint32_t> global;
};

/// Runs `body(range, first_row, end_row)` for every range, each on a worker
/// when there are several.
template <typename Value, typename Body>
void for_key_ranges(std::vector<KeyRange<Value>>& ranges, std::size_t rows, const Body& body) {
    if (ranges.size() < 2) {
        body(ranges[0], std::size_t{0}, rows);
        return;
    }
    const std::size_t span = (rows + ranges.size() - 1) / ranges.size();
    auto batch = process_worker_pool().submit(ranges.size(), [&](std::size_t w) {
        const std::size_t lo = std::min(rows, w * span);
        body(ranges[w], lo, std::min(rows, lo + span));
    });
    batch.wait();
}

/// Number the distinct values of one key column in order of first appearance,
/// nulls as a value of their own, and return how many there are.
///
/// Each of `ranges` equal row ranges numbers the values it meets in an index of
/// its own, a copy of `empty_index`; the ranges' lists are then merged in row
/// order, which gives the serial numbering, and the rows renumbered. An index's
/// `find_or_add(value, next)` returns the value's number, `next` if it is new.
/// Values with equal `merge_key`s are one group.
///
/// Called with named function objects: MSVC 14.52 fails with an internal error
/// on lambdas made inside a generic lambda here.
template <typename Index, typename ValueAt, typename MergeKey>
auto number_key_values(std::size_t rows, std::size_t ranges, const ValidityBitmap* validity,
                       const ValueAt& value_at, const Index& empty_index, const MergeKey& merge_key,
                       std::span<std::uint32_t> row_gid) -> std::size_t {
    using Value = Index::Value;
    using Range = KeyRange<Value>;
    constexpr std::uint32_t kNone = Range::kNone;
    if (rows == 0) {
        return 0;
    }
    std::vector<Range> found(std::max<std::size_t>(ranges, 1));
    for_key_ranges(found, rows, [&](Range& range, std::size_t lo, std::size_t hi) {
        Index index = empty_index;
        std::optional<Value> last;
        std::uint32_t last_id = 0;
        for (std::size_t r = lo; r < hi; ++r) {
            const auto next = static_cast<std::uint32_t>(range.met.size());
            if (validity != nullptr && !(*validity)[r]) {
                if (range.null_id == kNone) {
                    range.null_id = next;
                    range.met.emplace_back();
                }
                row_gid[r] = range.null_id;
                continue;
            }
            // Neighbouring rows often share a key.
            if (const Value value = value_at(r); !last.has_value() || value != *last) {
                last_id = index.find_or_add(value, next);
                if (last_id == next) {
                    range.met.push_back(value);
                }
                last = value;
            }
            row_gid[r] = last_id;
        }
    });

    robin_hood::unordered_flat_map<typename MergeKey::Result, std::uint32_t> all;
    std::uint32_t count = 0;
    std::uint32_t null_group = kNone;
    bool renumber = false;
    for (Range& range : found) {
        range.global.reserve(range.met.size());
        for (std::uint32_t id = 0; id < range.met.size(); ++id) {
            std::uint32_t group = count;
            if (id == range.null_id) {
                if (null_group == kNone) {
                    null_group = count;
                }
                group = null_group;
            } else {
                group = all.emplace(merge_key(range.met[id]), count).first->second;
            }
            count += group == count ? 1U : 0U;
            renumber = renumber || group != id;
            range.global.push_back(group);
        }
    }
    if (renumber) {
        for_key_ranges(found, rows, [&](Range& range, std::size_t lo, std::size_t hi) {
            const std::uint32_t* const global = range.global.data();
            for (std::size_t r = lo; r < hi; ++r) {
                row_gid[r] = global[row_gid[r]];
            }
        });
    }
    return count;
}

/// The least of `rows` values and how many there are from it to the greatest,
/// or nullopt when that is over `limit`. Widely spread values are given up on
/// after a block of rows.
template <typename ValueAt>
auto small_value_range(std::size_t rows, std::uint64_t limit, const ValueAt& value_at)
    -> std::optional<std::pair<std::int64_t, std::size_t>> {
    constexpr std::size_t kBlock = 4096;
    std::int64_t lo = std::numeric_limits<std::int64_t>::max();
    std::int64_t hi = std::numeric_limits<std::int64_t>::min();
    for (std::size_t begin = 0; begin < rows; begin += kBlock) {
        const std::size_t end = std::min(rows, begin + kBlock);
        for (std::size_t r = begin; r < end; ++r) {
            const std::int64_t value = value_at(r);
            lo = std::min(lo, value);
            hi = std::max(hi, value);
        }
        // Unsigned, as the difference of two int64s may not fit one.
        if (static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo) >= limit) {
            return std::nullopt;
        }
    }
    if (rows == 0) {
        return std::nullopt;
    }
    return std::pair{lo, static_cast<std::size_t>(hi - lo) + 1};
}

/// A key column's cell as an integer that is equal where the cells are.
template <typename ColT>
struct IntegerKeyAt {
    const ColT* column;

    auto operator()(std::size_t row) const -> std::int64_t {
        if constexpr (std::is_same_v<ColT, Column<Timestamp>>) {
            return (*column)[row].nanos;
        } else if constexpr (std::is_same_v<ColT, Column<Date>>) {
            return (*column)[row].days;
        } else {
            return static_cast<std::int64_t>((*column)[row]);
        }
    }
};

/// The same, counted from the least value.
template <typename ColT>
struct IntegerKeyOffsetAt {
    IntegerKeyAt<ColT> value_at;
    std::int64_t least;

    auto operator()(std::size_t row) const -> std::size_t {
        return static_cast<std::size_t>(value_at(row) - least);
    }
};

struct TextKeyAt {
    const Column<std::string>* column;

    auto operator()(std::size_t row) const -> std::string_view { return (*column)[row]; }
};

struct CodeKeyAt {
    const Column<Categorical>* column;

    auto operator()(std::size_t row) const -> std::size_t {
        return static_cast<std::size_t>(column->code_at(row));
    }
};

template <typename Value>
struct MergeByValue {
    using Result = Value;

    auto operator()(Value value) const -> Value { return value; }
};

/// Nothing forbids two codes from carrying the same string (a remap can produce
/// that), and those are one group.
struct MergeByText {
    using Result = std::string_view;
    const std::vector<std::string>* dictionary;

    auto operator()(std::size_t code) const -> std::string_view { return (*dictionary)[code]; }
};

template <typename ColT>
auto number_integer_key(const ColT& column, const ValidityBitmap* validity, std::size_t rows,
                        std::size_t workers, std::span<std::uint32_t> row_gid) -> std::size_t {
    constexpr std::uint64_t kMaxTableCells = std::uint64_t{1} << 16U;
    const IntegerKeyAt<ColT> value_at{&column};
    if (const auto range = small_value_range(rows, kMaxTableCells, value_at)) {
        return number_key_values(rows, workers, validity,
                                 IntegerKeyOffsetAt<ColT>{value_at, range->first},
                                 CodeKeyIndex{range->second}, MergeByValue<std::size_t>{}, row_gid);
    }
    return number_key_values(rows, workers, validity, value_at, HashedKeyIndex<std::int64_t>{},
                             MergeByValue<std::int64_t>{}, row_gid);
}

/// Group ids for one key column whose cells can be read as plain values, or
/// nullopt for a Float64 or Decimal one, whose equality is not that of its
/// bits.
auto number_single_key(const ColumnValue& column, const ValidityBitmap* validity, std::size_t rows,
                       const ExecutionContext& exec, std::span<std::uint32_t> row_gid)
    -> std::optional<std::size_t> {
    const std::size_t workers = std::max<std::size_t>(bucketing_worker_count(exec, rows), 1);
    if (const auto* ints = std::get_if<Column<std::int64_t>>(&column)) {
        return number_integer_key(*ints, validity, rows, workers, row_gid);
    }
    if (const auto* times = std::get_if<Column<Timestamp>>(&column)) {
        return number_integer_key(*times, validity, rows, workers, row_gid);
    }
    if (const auto* dates = std::get_if<Column<Date>>(&column)) {
        return number_integer_key(*dates, validity, rows, workers, row_gid);
    }
    if (const auto* flags = std::get_if<Column<bool>>(&column)) {
        return number_integer_key(*flags, validity, rows, workers, row_gid);
    }
    if (const auto* text = std::get_if<Column<std::string>>(&column)) {
        return number_key_values(rows, workers, validity, TextKeyAt{text},
                                 HashedKeyIndex<std::string_view>{},
                                 MergeByValue<std::string_view>{}, row_gid);
    }
    if (const auto* codes = std::get_if<Column<Categorical>>(&column)) {
        constexpr std::size_t kMaxCodeCells = std::size_t{1} << 22U;
        const auto& dictionary = codes->dictionary();
        return number_key_values(rows, workers * dictionary.size() <= kMaxCodeCells ? workers : 1,
                                 validity, CodeKeyAt{codes}, CodeKeyIndex{dictionary.size()},
                                 MergeByText{&dictionary}, row_gid);
    }
    return std::nullopt;
}

/// Two columns' group ids as one value: equal where both are.
struct PairKeyAt {
    const std::uint32_t* first;
    const std::uint32_t* second;
    std::size_t second_count;

    auto operator()(std::size_t row) const -> std::size_t {
        return (static_cast<std::size_t>(first[row]) * second_count) + second[row];
    }
};

/// Group ids for several key columns: each is numbered alone, then the numbers
/// are paired up and numbered again, a column at a time. No row's key is boxed
/// or hashed as text. nullopt where one column is outside `number_single_key`.
auto number_key_columns(const std::vector<const ColumnValue*>& columns,
                        const std::vector<const ValidityBitmap*>& validity, std::size_t rows,
                        const ExecutionContext& exec, std::span<std::uint32_t> row_gid)
    -> std::optional<std::size_t> {
    if (columns.empty() || std::ranges::any_of(columns, [](const ColumnValue* column) {
            return std::holds_alternative<Column<double>>(*column) ||
                   std::holds_alternative<Column<Decimal>>(*column);
        })) {
        return std::nullopt;
    }
    auto count = number_single_key(*columns[0], validity[0], rows, exec, row_gid);
    if (!count.has_value() || columns.size() == 1) {
        return count;
    }
    constexpr std::size_t kMaxTableCells = std::size_t{1} << 22U;
    const std::size_t workers = std::max<std::size_t>(bucketing_worker_count(exec, rows), 1);
    const auto next_gid = make_owned_array<std::uint32_t>(rows);
    for (std::size_t c = 1; c < columns.size(); ++c) {
        const auto next = number_single_key(*columns[c], validity[c], rows, exec,
                                            std::span<std::uint32_t>{next_gid.get(), rows});
        if (!next.has_value()) {
            return std::nullopt;
        }
        if (*next < 2) {
            continue;  // one value throughout splits nothing
        }
        // A row's pair is read before its number is written over the first half.
        const PairKeyAt pair_at{
            .first = row_gid.data(), .second = next_gid.get(), .second_count = *next};
        // Both counts fit 32 bits, so the product fits 64.
        const std::size_t cells = *count * *next;
        if (cells <= std::min(kMaxTableCells / workers, std::max(rows, std::size_t{1} << 16U))) {
            count = number_key_values(rows, workers, nullptr, pair_at, CodeKeyIndex{cells},
                                      MergeByValue<std::size_t>{}, row_gid);
        } else {
            count =
                number_key_values(rows, workers, nullptr, pair_at, HashedKeyIndex<std::size_t>{},
                                  MergeByValue<std::size_t>{}, row_gid);
        }
    }
    return count;
}

/// Assign every row a dense group id, writing them into `row_gid`, and return
/// the group count. Ids are in order of first appearance, at any thread count.
///
/// The key is hashed and compared IN PLACE against the candidate group's
/// stored key, so a `Key` is built once per GROUP rather than once per row.
/// Boxing one per row — a heap vector of ScalarValue, built only to probe the
/// index and then thrown away — measured ~60% of a grouped-window query's
/// runtime, dwarfing the window it exists to organize.
///
/// Shared by both grouped update paths. It lived inside the windowed one until
/// a profile showed the plain `by` update still boxing a key per row: 8M rows
/// of `rank/lag/cumsum by symbol` spent ~17% of the whole window suite in
/// KeyHash plus the string hashing under it, for a Categorical key whose codes
/// are already dense.
///
/// `row_gid` is left uninitialised by callers: every path below assigns all
/// `rows` entries before anything reads one, so value-initialising first would
/// be an 8MB memset at 2M rows whose every byte is overwritten. A path that
/// ever wrote only some rows would read garbage rather than a zero, so keep
/// them total.
[[nodiscard]] auto assign_group_ids(const std::vector<const ColumnValue*>& group_columns,
                                    const std::vector<const ValidityBitmap*>& group_validity,
                                    std::size_t rows, const ExecutionContext& exec,
                                    std::span<std::uint32_t> row_gid) -> std::size_t {
    if (const auto count = number_key_columns(group_columns, group_validity, rows, exec, row_gid)) {
        return *count;
    }

    // Bucket rows by group key — the row indices land in original
    // (time-sorted) order within each group, which is the precondition the
    // single-buffer rolling implementation relies on.
    //
    // The key is hashed and compared IN PLACE against the candidate group's
    // stored key, so a `Key` is built once per GROUP rather than once per row.
    // Boxing one per row — a heap vector of ScalarValue, built only to probe
    // the index and then thrown away — measured ~60% of a grouped-window
    // query's runtime, dwarfing the window it exists to organize. This is the
    // same treatment group-by and distinct already had.
    std::vector<KeyCol> key_cols;
    key_cols.reserve(group_columns.size());
    for (std::size_t ci = 0; ci < group_columns.size(); ++ci) {
        auto col = make_key_col(*group_columns[ci], group_validity[ci]);
        if (!col.has_value()) {
            key_cols.clear();  // a type the in-place path cannot resolve
            break;
        }
        key_cols.push_back(*col);
    }

    // Every grouping path below produces the same two things: a group id per
    // row, and a group count. The CSR bucketing that turns them into per-group
    // row lists is then shared.
    //
    // Left uninitialised: every path below assigns all `rows` entries before
    // anything reads one, so value-initialising first would be an 8MB memset at
    // 2M rows whose every byte is overwritten. A path that ever wrote only some
    // rows would read garbage here rather than a zero, so keep them total.
    std::size_t group_count = 0;
    if (key_cols.size() == group_columns.size()) {
        std::vector<Key> group_keys;

        auto make_key_at = [&](std::size_t r) {
            Key key;
            key.values.reserve(group_columns.size());
            for (std::size_t ci = 0; ci < group_columns.size(); ++ci) {
                push_key_value(key, *group_columns[ci], group_validity[ci], r);
            }
            return key;
        };

        const std::size_t bucket_workers = bucketing_worker_count(exec, rows);
        if (bucket_workers < 2) {
            KeyRowIndex index;
            for (std::size_t r = 0; r < rows; ++r) {
                row_gid[r] = index.find_or_insert(group_keys, key_cols, r, [&] {
                    group_keys.push_back(make_key_at(r));
                    return static_cast<std::uint32_t>(group_keys.size() - 1);
                });
            }
        } else {
            // Group each row range independently, then reconcile. Every worker
            // numbers groups from zero in its own range, so the reconcile step
            // maps local ids onto global ones — it is O(workers x groups),
            // never O(rows), which is what makes the split pay.
            //
            // Global ids are handed out by walking workers in row order and
            // each worker's groups in first-appearance order, so a group's id
            // is still "order of first appearance in the table" exactly as the
            // serial loop produces. Nothing downstream depends on that today,
            // but a numbering that changed with the thread count would be a
            // trap for whatever does next.
            const std::size_t span = (rows + bucket_workers - 1) / bucket_workers;
            struct Local {
                std::vector<Key> keys;
                std::vector<std::uint32_t> remap;  // local id -> global id
            };
            std::vector<Local> locals(bucket_workers);
            {
                auto batch = process_worker_pool().submit(bucket_workers, [&](std::size_t w) {
                    const std::size_t lo = w * span;
                    const std::size_t hi = std::min(lo + span, rows);
                    if (lo >= hi) {
                        return;
                    }
                    KeyRowIndex index;
                    auto& local = locals[w];
                    for (std::size_t r = lo; r < hi; ++r) {
                        row_gid[r] = index.find_or_insert(local.keys, key_cols, r, [&] {
                            local.keys.push_back(make_key_at(r));
                            return static_cast<std::uint32_t>(local.keys.size() - 1);
                        });
                    }
                });
                batch.wait();
            }

            robin_hood::unordered_flat_map<Key, std::uint32_t, KeyHash, KeyEq> global_index;
            for (auto& local : locals) {
                local.remap.resize(local.keys.size());
                for (std::size_t l = 0; l < local.keys.size(); ++l) {
                    auto [it, inserted] = global_index.emplace(
                        local.keys[l], static_cast<std::uint32_t>(group_keys.size()));
                    if (inserted) {
                        group_keys.push_back(std::move(local.keys[l]));
                    }
                    local.remap[l] = it->second;
                }
            }

            {
                auto batch =
                    process_worker_pool().submit(bucket_workers, [&](std::size_t w) noexcept {
                        const std::size_t lo = w * span;
                        const std::size_t hi = std::min(lo + span, rows);
                        const auto& remap = locals[w].remap;
                        for (std::size_t r = lo; r < hi; ++r) {
                            row_gid[r] = remap[row_gid[r]];
                        }
                    });
                batch.wait();
            }
        }

        group_count = group_keys.size();
    } else {
        // Fallback for a key column `make_key_col` cannot resolve. No built-in
        // type reaches it today; it exists so an added column kind degrades to
        // the slower grouping rather than to a wrong answer.
        robin_hood::unordered_flat_map<Key, std::uint32_t, KeyHash, KeyEq> group_index;
        for (std::size_t r = 0; r < rows; ++r) {
            Key key;
            key.values.reserve(group_columns.size());
            for (std::size_t ci = 0; ci < group_columns.size(); ++ci) {
                push_key_value(key, *group_columns[ci], group_validity[ci], r);
            }
            auto [it, inserted] =
                group_index.emplace(std::move(key), static_cast<std::uint32_t>(group_count));
            if (inserted) {
                ++group_count;
            }
            row_gid[r] = it->second;
        }
    }

    return group_count;
}

/// Bucket `row_gid` into CSR form.
///
/// Both passes — the histogram and the scatter — are split across workers when
/// the group count is small enough for a private histogram per worker. Each
/// worker owns a row range and writes only into the slice its own tally
/// reserved, so no two workers touch the same element and no atomics are
/// needed.
///
/// Group `g`'s region receives worker ranges in row order, so its row indices
/// come out ascending — the same order a serial append produces, and the order
/// the single-buffer rolling implementation requires. Getting this backwards
/// would not be slower, it would silently un-sort each group.
[[nodiscard]] auto build_grouped_rows(std::span<const std::uint32_t> row_gid,
                                      std::size_t group_count, const ExecutionContext& exec)
    -> GroupedRows {
    const std::size_t rows = row_gid.size();
    GroupedRows out;
    out.offsets.assign(group_count + 1, 0);
    out.flat = make_owned_array<std::size_t>(rows);

    // The private histograms are a workers x groups matrix, which must stay
    // small beside the rows it organizes: past that, clearing and summing it
    // costs more than the split saves.
    constexpr std::size_t kSmallHistogramCells = std::size_t{1} << 16U;
    constexpr std::size_t kMaxHistogramCells = std::size_t{1} << 22U;
    std::size_t workers = bucketing_worker_count(exec, rows);
    if (workers >= 2 &&
        workers * group_count > std::clamp(rows, kSmallHistogramCells, kMaxHistogramCells)) {
        workers = 0;
    }

    if (workers < 2) {
        for (std::size_t r = 0; r < rows; ++r) {
            ++out.offsets[row_gid[r] + 1];
        }
        for (std::size_t g = 0; g < group_count; ++g) {
            out.offsets[g + 1] += out.offsets[g];
        }
        std::vector<std::size_t> cursor(out.offsets.begin(), out.offsets.end() - 1);
        for (std::size_t r = 0; r < rows; ++r) {
            out.flat[cursor[row_gid[r]]++] = r;
        }
        return out;
    }

    const std::size_t span = (rows + workers - 1) / workers;
    // Row-major by worker: the inner loop over rows touches one worker's row of
    // the matrix, so that is the axis worth keeping contiguous.
    std::vector<std::size_t> hist(workers * group_count, 0);
    auto& pool = process_worker_pool();
    {
        auto batch = pool.submit(workers, [&](std::size_t w) noexcept {
            const std::size_t lo = w * span;
            const std::size_t hi = std::min(lo + span, rows);
            std::size_t* tally = hist.data() + (w * group_count);
            for (std::size_t r = lo; r < hi; ++r) {
                ++tally[row_gid[r]];
            }
        });
        batch.wait();
    }

    // Exclusive prefix in (group, worker) order, turning each tally into that
    // worker's write cursor for that group. Groups are contiguous in `flat`,
    // and workers within a group are in row order.
    std::size_t running = 0;
    for (std::size_t g = 0; g < group_count; ++g) {
        out.offsets[g] = running;
        for (std::size_t w = 0; w < workers; ++w) {
            std::size_t& cell = hist[(w * group_count) + g];
            const std::size_t n = cell;
            cell = running;
            running += n;
        }
    }
    out.offsets[group_count] = running;

    {
        auto batch = pool.submit(workers, [&](std::size_t w) noexcept {
            const std::size_t lo = w * span;
            const std::size_t hi = std::min(lo + span, rows);
            std::size_t* cursor = hist.data() + (w * group_count);
            for (std::size_t r = lo; r < hi; ++r) {
                out.flat[cursor[row_gid[r]]++] = r;
            }
        });
        batch.wait();
    }
    return out;
}

auto make_grouped_row_plan(const Table& input, const std::vector<ir::ColumnRef>& group_by,
                           const ExecutionContext& exec)
    -> std::expected<GroupedRowPlan, std::string> {
    std::vector<const ColumnValue*> group_columns;
    group_columns.reserve(group_by.size());
    for (const auto& key : group_by) {
        const auto* column = input.find(key.name);
        if (column == nullptr) {
            return std::unexpected("by: unknown group key '" + key.name +
                                   "' (available: " + format_columns(input) + ")");
        }
        group_columns.push_back(column);
    }
    const std::size_t row_count = input.rows();
    GroupedRowPlan plan;
    plan.row_gid_storage = make_owned_array<std::uint32_t>(row_count);
    const auto validity = collect_key_validity(input, group_by);
    const std::size_t group_count =
        assign_group_ids(group_columns, validity, row_count, exec,
                         std::span<std::uint32_t>{plan.row_gid_storage.get(), row_count});
    plan.rows = build_grouped_rows(plan.row_gid(row_count), group_count, exec);
    return plan;
}

}  // namespace

auto ExecutionScope::grouped(const Table& table, const std::vector<ir::ColumnRef>& group_by,
                             const ExecutionContext& exec)
    -> std::expected<ExecutionScope, std::string> {
    if (group_by.empty()) {
        return whole(table.rows());
    }
    auto plan = make_grouped_row_plan(table, group_by, exec);
    if (!plan) {
        return std::unexpected(std::move(plan.error()));
    }
    ExecutionScope scope;
    scope.plan_ = std::make_shared<const GroupedRowPlan>(std::move(*plan));
    scope.rows_ = table.rows();
    return scope;
}

auto ExecutionScope::whole(std::size_t rows) -> ExecutionScope {
    GroupedRowPlan plan;
    plan.row_gid_storage = make_owned_array<std::uint32_t>(rows);
    plan.rows.flat = make_owned_array<std::size_t>(rows);
    for (std::size_t r = 0; r < rows; ++r) {
        plan.row_gid_storage[r] = 0;
        plan.rows.flat[r] = r;
    }
    plan.rows.offsets = {0, rows};
    ExecutionScope scope;
    scope.plan_ = std::make_shared<const GroupedRowPlan>(std::move(plan));
    scope.rows_ = rows;
    return scope;
}

auto ExecutionScope::is_laid_out() const noexcept -> bool {
    for (std::size_t r = 0; r < rows_; ++r) {
        if (plan_->rows.flat[r] != r) {
            return false;
        }
    }
    return true;
}

auto ExecutionScope::laid_out() const -> ExecutionScope {
    if (is_laid_out()) {
        return *this;
    }
    GroupedRowPlan plan;
    plan.row_gid_storage = make_owned_array<std::uint32_t>(rows_);
    plan.rows.flat = make_owned_array<std::size_t>(rows_);
    plan.rows.offsets = plan_->rows.offsets;
    for (std::size_t p = 0; p < partition_count(); ++p) {
        for (std::size_t r = plan.rows.offsets[p]; r < plan.rows.offsets[p + 1]; ++r) {
            plan.row_gid_storage[r] = static_cast<std::uint32_t>(p);
            plan.rows.flat[r] = r;
        }
    }
    ExecutionScope scope;
    scope.plan_ = std::make_shared<const GroupedRowPlan>(std::move(plan));
    scope.rows_ = rows_;
    return scope;
}

namespace {

/// The first grouped-native reduction slice.  It deliberately accepts only
/// independent, bare numeric reductions: once a field can observe a preceding
/// field (or carries a scalar expression around an aggregate), the established
/// per-group table evaluator remains the semantic owner.
enum class NativeGroupedReduction : std::uint8_t {
    SumInt,
    SumDouble,
    Mean,
    MinInt,
    MinDouble,
    MaxInt,
    MaxDouble,
    CountRows,
    CountNonNull,
    /// Sample standard deviation (n - 1), by Welford's update in row order --
    /// the generic aggregate's arithmetic, so the two agree bit for bit. Null
    /// for a group with fewer than two values, as there.
    Stddev,
};

struct NativeGroupedReductionField {
    std::string alias;
    NativeGroupedReduction reduction = NativeGroupedReduction::CountRows;
    const ColumnEntry* source = nullptr;
};

/// The fixed-width reduction a callee runs over one source column, or nullopt
/// when the pair is outside the native contract. Type dispatch only: the
/// callers own the alias, the declaration-order question, and where the source
/// column came from.
auto native_reduction_for(std::string_view callee, const ColumnEntry& source)
    -> std::optional<NativeGroupedReduction> {
    // Counting non-null values reads the validity bitmap and never a value, so
    // it is fixed-width whatever the column holds.
    if (callee == "count") {
        return NativeGroupedReduction::CountNonNull;
    }
    const bool is_int = std::holds_alternative<Column<std::int64_t>>(*source.column);
    if (!is_int && !std::holds_alternative<Column<double>>(*source.column)) {
        return std::nullopt;
    }
    if (callee == "mean") {
        return NativeGroupedReduction::Mean;
    }
    if (callee == "sum") {
        return is_int ? NativeGroupedReduction::SumInt : NativeGroupedReduction::SumDouble;
    }
    if (callee == "min") {
        return is_int ? NativeGroupedReduction::MinInt : NativeGroupedReduction::MinDouble;
    }
    if (callee == "max") {
        return is_int ? NativeGroupedReduction::MaxInt : NativeGroupedReduction::MaxDouble;
    }
    if (callee == "std") {
        return NativeGroupedReduction::Stddev;
    }
    return std::nullopt;
}

/// Classify one call as a native group reduction over a column `input` already
/// holds. Shared by the bare-field planner and by the aggregate-subterm lifter,
/// so the two cannot disagree about what the native contract covers.
auto classify_native_grouped_reduction(const ir::CallExpr& call, const Table& input)
    -> std::optional<NativeGroupedReductionField> {
    if (!call.named_args.empty()) {
        return std::nullopt;
    }
    if (call.callee != "sum" && call.callee != "mean" && call.callee != "min" &&
        call.callee != "max" && call.callee != "count" && call.callee != "std") {
        return std::nullopt;
    }
    NativeGroupedReductionField item;
    if (call.callee == "count" && call.args.empty()) {
        item.reduction = NativeGroupedReduction::CountRows;
        return item;
    }
    if (call.args.size() != 1) {
        return std::nullopt;
    }
    const auto* ref = ir::as_column_ref(*call.args[0]);
    if (ref == nullptr) {
        return std::nullopt;
    }
    item.source = input.find_entry(ref->name);
    if (item.source == nullptr) {
        return std::nullopt;
    }
    const auto reduction = native_reduction_for(call.callee, *item.source);
    if (!reduction.has_value()) {
        return std::nullopt;
    }
    item.reduction = *reduction;
    return item;
}

/// Reduce one planned field over the CSR groups and broadcast each group's
/// value back to all of its absolute rows. Workers claim complete groups, so
/// their fixed-width writes are disjoint; the all-null markers they publish are
/// merged into one validity bitmap serially afterwards, which keeps packed
/// bitmap bytes out of the concurrent path.
auto compute_grouped_reduction_broadcast(const NativeGroupedReductionField& item,
                                         const GroupedRows& group_rows, std::size_t rows,
                                         std::size_t workers)
    -> std::pair<ColumnValue, std::optional<ValidityBitmap>> {
    const auto for_each_group = [&](const auto& body) {
        if (workers < 2) {
            for (std::size_t group = 0; group < group_rows.group_count(); ++group) {
                body(group);
            }
            return;
        }
        std::atomic<std::size_t> next_group{0};
        auto batch = process_worker_pool().submit(workers, [&](std::size_t) noexcept {
            while (true) {
                const std::size_t group = next_group.fetch_add(1, std::memory_order_relaxed);
                if (group >= group_rows.group_count()) {
                    return;
                }
                body(group);
            }
        });
        batch.wait();
    };

    if (item.reduction == NativeGroupedReduction::CountRows ||
        item.reduction == NativeGroupedReduction::CountNonNull) {
        Column<std::int64_t> result;
        result.resize(rows);
        const auto* validity =
            item.source != nullptr && item.source->validity ? &*item.source->validity : nullptr;
        for_each_group([&](std::size_t group) noexcept {
            std::int64_t count = 0;
            for (const auto row : group_rows[group]) {
                if (item.reduction == NativeGroupedReduction::CountRows || validity == nullptr ||
                    (*validity)[row]) {
                    ++count;
                }
            }
            for (const auto row : group_rows[group]) {
                result[row] = count;
            }
        });
        return {ColumnValue{std::move(result)}, std::nullopt};
    }

    std::vector<std::uint8_t> all_null(group_rows.group_count(), 0U);
    if (item.reduction == NativeGroupedReduction::Stddev) {
        const auto* validity = item.source->validity ? &*item.source->validity : nullptr;
        Column<double> result;
        result.resize_for_overwrite(rows);
        const auto welford = [&](const auto& source) {
            for_each_group([&](std::size_t group) noexcept {
                std::size_t count = 0;
                double mean = 0.0;
                double m2 = 0.0;
                for (const auto row : group_rows[group]) {
                    if (validity != nullptr && !(*validity)[row]) {
                        continue;
                    }
                    count += 1;
                    welford_add(static_cast<double>(source[row]), count, mean, m2);
                }
                const double value =
                    count < 2 ? 0.0 : std::sqrt(m2 / static_cast<double>(count - 1));
                all_null[group] = count < 2 ? 1U : 0U;
                for (const auto row : group_rows[group]) {
                    result[row] = value;
                }
            });
        };
        if (const auto* ints = std::get_if<Column<std::int64_t>>(&*item.source->column)) {
            welford(*ints);
        } else {
            welford(std::get<Column<double>>(*item.source->column));
        }
        std::optional<ValidityBitmap> output_validity;
        for (std::size_t group = 0; group < group_rows.group_count(); ++group) {
            if (all_null[group] == 0U) {
                continue;
            }
            if (!output_validity.has_value()) {
                output_validity = ValidityBitmap(rows, true);
            }
            for (const auto row : group_rows[group]) {
                output_validity->set(row, false);
            }
        }
        return {ColumnValue{std::move(result)}, std::move(output_validity)};
    }
    const auto reduce =
        [&]<typename Source, typename Result>(const Column<Source>& source) -> ColumnValue {
        const auto* validity = item.source->validity ? &*item.source->validity : nullptr;
        Column<Result> result;
        result.resize(rows);
        for_each_group([&](std::size_t group) noexcept {
            Result accumulator{};
            std::size_t count = 0;
            for (const auto row : group_rows[group]) {
                if (validity != nullptr && !(*validity)[row]) {
                    continue;
                }
                const auto next = static_cast<Result>(source[row]);
                if (item.reduction == NativeGroupedReduction::MinInt ||
                    item.reduction == NativeGroupedReduction::MinDouble) {
                    accumulator = count == 0 ? next : fold_min(accumulator, next);
                } else if (item.reduction == NativeGroupedReduction::MaxInt ||
                           item.reduction == NativeGroupedReduction::MaxDouble) {
                    accumulator = count == 0 ? next : fold_max(accumulator, next);
                } else {
                    accumulator += next;
                }
                ++count;
            }
            if (item.reduction == NativeGroupedReduction::Mean && count != 0) {
                accumulator /= static_cast<Result>(count);
            }
            // A sum over no values is 0 (SPEC §3), so only the others go null.
            const bool is_sum = item.reduction == NativeGroupedReduction::SumInt ||
                                item.reduction == NativeGroupedReduction::SumDouble;
            all_null[group] = count == 0 && !is_sum ? 1U : 0U;
            for (const auto row : group_rows[group]) {
                result[row] = accumulator;
            }
        });
        return ColumnValue{std::move(result)};
    };

    ColumnValue column = [&] {
        if (item.reduction == NativeGroupedReduction::Mean) {
            if (const auto* source = std::get_if<Column<std::int64_t>>(&*item.source->column)) {
                return reduce.template operator()<std::int64_t, double>(*source);
            }
            return reduce.template operator()<double, double>(
                std::get<Column<double>>(*item.source->column));
        }
        if (item.reduction == NativeGroupedReduction::SumInt ||
            item.reduction == NativeGroupedReduction::MinInt ||
            item.reduction == NativeGroupedReduction::MaxInt) {
            return reduce.template operator()<std::int64_t, std::int64_t>(
                std::get<Column<std::int64_t>>(*item.source->column));
        }
        return reduce.template operator()<double, double>(
            std::get<Column<double>>(*item.source->column));
    }();

    std::optional<ValidityBitmap> output_validity;
    for (std::size_t group = 0; group < group_rows.group_count(); ++group) {
        if (all_null[group] == 0U) {
            continue;
        }
        if (!output_validity.has_value()) {
            output_validity = ValidityBitmap(rows, true);
        }
        for (const auto row : group_rows[group]) {
            output_validity->set(row, false);
        }
    }
    return {std::move(column), std::move(output_validity)};
}

/// The properties a grouped update lands with: the rows never move, and every
/// written alias loses whatever the old column of that name claimed.
auto derive_grouped_update_properties(const Table& output, const std::vector<ir::FieldSpec>& fields)
    -> TableProperties {
    return TableProperties::derive(
        table_properties_of(output),
        [&](const std::string& name) -> KeyFate {
            const bool overwritten = std::ranges::any_of(
                fields, [&](const ir::FieldSpec& field) { return field.alias == name; });
            return overwritten ? KeyFate::overwritten() : KeyFate::kept(name);
        },
        RowTransform::Preserve);
}

/// Return a fully scattered update result when every field belongs to the
/// fixed-width native reduction contract. A null-producing numeric reduction
/// owns one output validity bitmap; count is never nullable. The group CSR
/// rows are read directly, and every group writes disjoint absolute output
/// rows.
auto try_native_grouped_reductions(const Table& input, const std::vector<ir::FieldSpec>& fields,
                                   const GroupedRows& group_rows, const ExecutionContext& exec)
    -> std::expected<std::optional<Table>, std::string> {
    std::vector<NativeGroupedReductionField> plan;
    plan.reserve(fields.size());
    for (const auto& field : fields) {
        const auto* call = std::get_if<ir::CallExpr>(&field.expr.node);
        if (call == nullptr) {
            return std::optional<Table>{};
        }
        auto item = classify_native_grouped_reduction(*call, input);
        if (!item.has_value()) {
            return std::optional<Table>{};
        }
        if (std::ranges::any_of(
                plan, [&](const auto& existing) { return existing.alias == field.alias; })) {
            return std::optional<Table>{};
        }
        // A source that is also an output alias relies on update's
        // declaration-order visibility.  Keep that contract on the
        // materialized evaluator until this protocol has dependencies.
        if (item->source != nullptr && std::ranges::any_of(fields, [&](const auto& candidate) {
                return candidate.alias == item->source->name;
            })) {
            return std::optional<Table>{};
        }
        item->alias = field.alias;
        plan.push_back(std::move(*item));
    }
    if (plan.empty()) {
        return std::optional<Table>{};
    }

    const std::size_t rows = input.rows();
    const std::size_t workers =
        grouped_reduction_worker_count(exec, group_rows.group_count(), rows);
    Table output = input;
    for (const auto& item : plan) {
        auto [column, validity] =
            compute_grouped_reduction_broadcast(item, group_rows, rows, workers);
        if (validity.has_value()) {
            output.add_column(item.alias, std::move(column), std::move(*validity));
        } else {
            output.add_column(item.alias, std::move(column));
        }
    }
    apply_table_properties(output, derive_grouped_update_properties(output, fields));
    return std::optional<Table>{std::move(output)};
}

enum class NativeGroupedOrderedKind : std::uint8_t {
    Lag,
    Lead,
    CumSum,
    CumProd,
    CumMax,
    CumMin,
    Reverse,
    FillForward,
    FillBackward,
};

/// The ordered group kernel a call names, with the row offset `lag`/`lead`
/// carry. Call shape only — the caller resolves the source column, which is why
/// the bare-field planner and the lifter can share this without agreeing on
/// where that column comes from.
struct NativeGroupedOrderedCall {
    NativeGroupedOrderedKind kind = NativeGroupedOrderedKind::Lag;
    std::size_t offset = 0;
};

auto classify_native_grouped_ordered(const ir::CallExpr& call)
    -> std::optional<NativeGroupedOrderedCall> {
    if (!call.named_args.empty() || call.args.empty() || call.args[0] == nullptr) {
        return std::nullopt;
    }
    if (call.callee == "lag" || call.callee == "lead") {
        if (call.args.size() != 2 || call.args[1] == nullptr) {
            return std::nullopt;
        }
        const auto* literal = std::get_if<ir::Literal>(&call.args[1]->node);
        const auto* value =
            literal == nullptr ? nullptr : std::get_if<std::int64_t>(&literal->value);
        if (value == nullptr || *value < 0) {
            return std::nullopt;
        }
        return NativeGroupedOrderedCall{.kind = call.callee == "lag"
                                                    ? NativeGroupedOrderedKind::Lag
                                                    : NativeGroupedOrderedKind::Lead,
                                        .offset = static_cast<std::size_t>(*value)};
    }
    if (call.args.size() != 1) {
        return std::nullopt;
    }
    if (call.callee == "cumsum") {
        return NativeGroupedOrderedCall{.kind = NativeGroupedOrderedKind::CumSum, .offset = 0};
    }
    if (call.callee == "cumprod") {
        return NativeGroupedOrderedCall{.kind = NativeGroupedOrderedKind::CumProd, .offset = 0};
    }
    if (call.callee == "cummax") {
        return NativeGroupedOrderedCall{.kind = NativeGroupedOrderedKind::CumMax, .offset = 0};
    }
    if (call.callee == "cummin") {
        return NativeGroupedOrderedCall{.kind = NativeGroupedOrderedKind::CumMin, .offset = 0};
    }
    if (call.callee == "reverse") {
        return NativeGroupedOrderedCall{.kind = NativeGroupedOrderedKind::Reverse, .offset = 0};
    }
    if (call.callee == "fill_forward") {
        return NativeGroupedOrderedCall{.kind = NativeGroupedOrderedKind::FillForward, .offset = 0};
    }
    if (call.callee == "fill_backward") {
        return NativeGroupedOrderedCall{.kind = NativeGroupedOrderedKind::FillBackward,
                                        .offset = 0};
    }
    return std::nullopt;
}

/// True when the ordered kernels can read this column at all: they carry a
/// state chain of the column's own type, which the fixed-width numerics are.
auto ordered_source_supported(const ColumnEntry& source) -> bool {
    return std::holds_alternative<Column<std::int64_t>>(*source.column) ||
           std::holds_alternative<Column<double>>(*source.column);
}

/// `lag`/`lead` by group in row order, or nullopt when it does not apply.
///
/// The CSR walk below visits one group's rows at a time, and with many groups
/// interleaved those rows sit far apart: every read and every write lands on
/// a different cache line. Here the rows are read in order instead, and each
/// group's last `offset` values sit in a small ring (a few hundred groups fit
/// in L1), so a row's lag is one ring read and its own value one ring write.
///
/// In parallel each range starts with empty rings. A row whose group has
/// fewer than `offset` earlier values in its own range cannot be answered yet:
/// it is written as null and noted (at most `offset` per group per range).
/// Walking the ranges in order afterwards, a running ring holds the most
/// recent values before each range; it answers those rows, then takes in the
/// range's own final ring. That costs ranges x groups x offset, and no second
/// pass over the rows. `lead` is the same walk taken backwards.
///
/// The values are only copied, never combined, so every thread count gives
/// the serial answer bit for bit.
auto grouped_shift_by_rows(const NativeGroupedOrderedCall& ordered, const ColumnEntry& source,
                           std::span<const std::uint32_t> row_gid, std::size_t group_count,
                           std::size_t rows, std::size_t workers)
    -> std::optional<std::pair<ColumnValue, std::optional<ValidityBitmap>>> {
    constexpr std::size_t kMaxOffset = 64;
    // Rings per range; past this the CSR walk's locality is no worse.
    constexpr std::size_t kMaxRingBytes = std::size_t{1} << 20;
    const bool lag = ordered.kind == NativeGroupedOrderedKind::Lag;
    const std::size_t k = ordered.offset;
    if ((!lag && ordered.kind != NativeGroupedOrderedKind::Lead) || k == 0 || k > kMaxOffset ||
        source.validity.has_value() || group_count * k * sizeof(double) > kMaxRingBytes ||
        rows == 0 || row_gid.size() != rows) {
        return std::nullopt;
    }
    const auto run =
        [&]<typename T>(
            const Column<T>& values) -> std::pair<ColumnValue, std::optional<ValidityBitmap>> {
        Column<T> result;
        result.set_meta(values.meta());
        result.resize_for_overwrite(rows);
        ::ibex::detail::NoInitVector<T> widened;  // only for a compact Int64 input
        const T* const in = contiguous_values(values, widened);
        T* const out = result.data();
        const std::uint32_t* const gid = row_gid.data();
        ValidityBitmap valid(rows, true);
        std::uint64_t* const valid_words = valid.words_data();

        // Ranges start on a 64-row boundary, so each owns whole validity words.
        const std::size_t ranges = std::max<std::size_t>(1, std::min(workers, rows / 64));
        const std::size_t grain = ((((rows + ranges - 1) / ranges) + 63) / 64) * 64;
        const std::size_t range_count = (rows + grain - 1) / grain;
        // One group's ring: `k` slots, `next` the slot the next value goes to
        // (the oldest once full), `seen` capped at `k`.
        struct Rings {
            std::vector<T> slots;
            std::vector<std::uint32_t> next;
            std::vector<std::uint32_t> seen;
        };
        struct Pending {
            std::size_t row;
            std::uint32_t group;
            std::uint32_t before;  // values of its group earlier in its range
        };
        std::vector<Rings> tails(range_count);
        std::vector<std::vector<Pending>> pending(range_count);
        const auto walk = [&](std::size_t r) {
            const std::size_t begin = r * grain;
            const std::size_t end = std::min(rows, begin + grain);
            Rings& ring = tails[r];
            ring.slots.resize(group_count * k);
            ring.next.assign(group_count, 0);
            ring.seen.assign(group_count, 0);
            auto& waiting = pending[r];
            const std::size_t count = end - begin;
            for (std::size_t step = 0; step < count; ++step) {
                const std::size_t row = lag ? begin + step : end - 1 - step;
                const std::uint32_t g = gid[row];
                T* const slots = ring.slots.data() + (static_cast<std::size_t>(g) * k);
                const std::uint32_t at = ring.next[g];
                if (ring.seen[g] == k) {
                    out[row] = slots[at];
                } else {
                    out[row] = T{};
                    waiting.push_back(Pending{.row = row, .group = g, .before = ring.seen[g]});
                    ++ring.seen[g];
                }
                slots[at] = in[row];
                ring.next[g] = at + 1 == k ? 0 : at + 1;
            }
            for (const auto& wait : waiting) {
                valid_words[wait.row / 64] &= ~(std::uint64_t{1} << (wait.row % 64));
            }
        };
        if (range_count < 2) {
            walk(0);
        } else {
            auto batch = process_worker_pool().submit(range_count, [&](std::size_t r) { walk(r); });
            batch.wait();
        }

        // The running ring: the most recent values before the range at hand,
        // in walk order. Ranges are visited in walk order too (backwards for
        // lead), so "before" is always the side the shift reads from.
        Rings prefix;
        prefix.slots.resize(group_count * k);
        prefix.next.assign(group_count, 0);
        prefix.seen.assign(group_count, 0);
        bool any_invalid = false;
        for (std::size_t visit = 0; visit < range_count; ++visit) {
            const std::size_t r = lag ? visit : range_count - 1 - visit;
            for (const auto& wait : pending[r]) {
                // It needs the value `k - before` places back from the range's
                // start; the running ring has `seen` of those, newest last.
                const std::uint32_t back = static_cast<std::uint32_t>(k) - wait.before;
                const std::uint32_t have = prefix.seen[wait.group];
                if (back > have) {
                    any_invalid = true;
                    continue;
                }
                const T* const slots =
                    prefix.slots.data() + (static_cast<std::size_t>(wait.group) * k);
                const std::uint32_t newest = prefix.next[wait.group];  // one past the newest
                const std::size_t slot = (newest + k - back) % k;
                out[wait.row] = slots[slot];
                valid_words[wait.row / 64] |= std::uint64_t{1} << (wait.row % 64);
            }
            // Take in this range's own last values, oldest first.
            const Rings& tail = tails[r];
            for (std::size_t g = 0; g < group_count; ++g) {
                const std::uint32_t n = tail.seen[g];
                const T* const from = tail.slots.data() + (g * k);
                T* const to = prefix.slots.data() + (g * k);
                const std::uint32_t oldest = n == k ? tail.next[g] : 0;
                for (std::uint32_t j = 0; j < n; ++j) {
                    to[prefix.next[g]] = from[(oldest + j) % k];
                    prefix.next[g] = prefix.next[g] + 1 == k ? 0 : prefix.next[g] + 1;
                }
                prefix.seen[g] =
                    std::min<std::uint32_t>(static_cast<std::uint32_t>(k), prefix.seen[g] + n);
            }
        }
        return {ColumnValue{std::move(result)},
                any_invalid ? std::optional<ValidityBitmap>{std::move(valid)} : std::nullopt};
    };
    if (const auto* ints = std::get_if<Column<std::int64_t>>(&*source.column)) {
        return run(*ints);
    }
    if (const auto* doubles = std::get_if<Column<double>>(&*source.column)) {
        return run(*doubles);
    }
    return std::nullopt;
}

/// Walk each CSR group in original row order and scatter to absolute output
/// rows. A worker owns its group's complete state chain, so nothing crosses a
/// group boundary; the byte validity staging avoids concurrent writes to packed
/// bitmap words and is merged only after the worker barrier.
auto compute_grouped_ordered_column(const NativeGroupedOrderedCall& ordered,
                                    const ColumnEntry& source, const GroupedRows& group_rows,
                                    std::span<const std::uint32_t> row_gid, std::size_t rows,
                                    std::size_t workers)
    -> std::pair<ColumnValue, std::optional<ValidityBitmap>> {
    if (auto by_rows = grouped_shift_by_rows(ordered, source, row_gid, group_rows.group_count(),
                                             rows, workers);
        by_rows.has_value()) {
        return std::move(*by_rows);
    }
    const auto kind = ordered.kind;
    const auto offset = ordered.offset;
    const bool running =
        kind == NativeGroupedOrderedKind::CumSum || kind == NativeGroupedOrderedKind::CumProd ||
        kind == NativeGroupedOrderedKind::CumMax || kind == NativeGroupedOrderedKind::CumMin;
    std::vector<std::uint8_t> invalid(running ? 0 : rows, 0U);
    const auto write = [&]<typename T>(const Column<T>& values) -> ColumnValue {
        Column<T> result;
        result.set_meta(values.meta());  // a Decimal's scale, a Timestamp's zone
        // Every row is in exactly one CSR group and every kernel below writes
        // every row of its group, so the output needs no zero-fill first.
        result.resize_for_overwrite(rows);
        // Resolve the input, output and bitmap storage once. Through
        // `values[row]`, `result[row]` and `(*validity)[row]` each access tests
        // for adopted Arrow storage and reloads its buffer pointer, and the
        // stores to the output may alias what those read, so none of it hoists:
        // that is the per-row cost of a gather that should be a load and a store.
        const auto in = value_reader(values);
        T* const out = result.data();
        const std::uint8_t* const validity_bits =
            source.validity ? source.validity->buffer_data() : nullptr;
        const std::size_t validity_base = source.validity ? source.validity->buffer_offset() : 0;
        const auto row_is_valid = [validity_bits, validity_base](std::size_t row) {
            if (validity_bits == nullptr) {
                return true;
            }
            const std::size_t bit = validity_base + row;
            return ((validity_bits[bit >> 3] >> (bit & 7U)) & 1U) != 0U;
        };
        const auto run_group = [&](std::size_t group) noexcept {
            const auto indices = group_rows[group];
            if (kind == NativeGroupedOrderedKind::Lag || kind == NativeGroupedOrderedKind::Lead) {
                for (std::size_t local = 0; local < indices.size(); ++local) {
                    const bool in_bounds = kind == NativeGroupedOrderedKind::Lag
                                               ? local >= offset
                                               : local + offset < indices.size();
                    const std::size_t row = indices[local];
                    if (!in_bounds) {
                        out[row] = T{};
                        invalid[row] = 1U;
                    } else {
                        const std::size_t source_local =
                            kind == NativeGroupedOrderedKind::Lag ? local - offset : local + offset;
                        const std::size_t source_row = indices[source_local];
                        out[row] = in[source_row];
                        if (!row_is_valid(source_row)) {
                            invalid[row] = 1U;  // a null source row shifts as a null
                        }
                    }
                }
                return;
            }
            if (kind == NativeGroupedOrderedKind::Reverse) {
                for (std::size_t local = 0; local < indices.size(); ++local) {
                    const std::size_t row = indices[local];
                    const std::size_t source_row = indices[indices.size() - 1 - local];
                    out[row] = in[source_row];
                    if (!row_is_valid(source_row)) {
                        invalid[row] = 1U;
                    }
                }
                return;
            }
            const auto reduce = [&]<Running Kind> {
                run_reduction<Kind>(
                    in, out, indices.size(),
                    [&](std::size_t local) -> std::size_t { return indices[local]; }, row_is_valid);
            };
            switch (kind) {
                case NativeGroupedOrderedKind::CumSum:
                    return reduce.template operator()<Running::Sum>();
                case NativeGroupedOrderedKind::CumProd:
                    return reduce.template operator()<Running::Product>();
                case NativeGroupedOrderedKind::CumMax:
                    return reduce.template operator()<Running::Max>();
                case NativeGroupedOrderedKind::CumMin:
                    return reduce.template operator()<Running::Min>();
                default:
                    break;
            }
            const bool forward = kind == NativeGroupedOrderedKind::FillForward;
            T carry{};
            bool have_carry = false;
            for (std::size_t pos = 0; pos < indices.size(); ++pos) {
                const std::size_t local = forward ? pos : indices.size() - 1 - pos;
                const std::size_t row = indices[local];
                if (row_is_valid(row)) {
                    out[row] = in[row];
                    carry = in[row];
                    have_carry = true;
                } else if (have_carry) {
                    out[row] = carry;
                } else {
                    out[row] = T{};
                    invalid[row] = 1U;
                }
            }
        };
        if (workers < 2) {
            for (std::size_t group = 0; group < group_rows.group_count(); ++group) {
                run_group(group);
            }
        } else {
            std::atomic<std::size_t> next_group{0};
            auto batch = process_worker_pool().submit(workers, [&](std::size_t) noexcept {
                while (true) {
                    const std::size_t group = next_group.fetch_add(1, std::memory_order_relaxed);
                    if (group >= group_rows.group_count()) {
                        return;
                    }
                    run_group(group);
                }
            });
            batch.wait();
        }
        return ColumnValue{std::move(result)};
    };

    ColumnValue column =
        std::holds_alternative<Column<std::int64_t>>(*source.column)
            ? write.template operator()<std::int64_t>(
                  std::get<Column<std::int64_t>>(*source.column))
            : write.template operator()<double>(std::get<Column<double>>(*source.column));
    std::optional<ValidityBitmap> validity;
    if (running && source.validity.has_value()) {
        // A running reduction is null where its input is.
        validity = ValidityBitmap(*source.validity);
    } else if (std::ranges::any_of(invalid, [](auto value) { return value != 0U; })) {
        validity = ValidityBitmap(rows, true);
        for (std::size_t row = 0; row < rows; ++row) {
            if (invalid[row] != 0U) {
                validity->set(row, false);
            }
        }
    }
    return {std::move(column), std::move(validity)};
}

/// One group-state call lifted out of a field expression -- an aggregate, or an
/// ordered kernel like `lag`/`cumsum`. Its per-row result is written into
/// `column`, a staging column the rewritten row-local expression then reads
/// like any other input.
struct LiftedGroupState {
    std::string column;
    std::string callee;
    /// The call as written, kept whole because an aggregate's later arguments
    /// are parameters rather than data — `quantile(x, 0.9)`'s 0.9. Its first
    /// argument is replaced by `source_column` when the spec is built.
    ir::CallExpr call;
    /// The column the reduction reads. Empty only for bare `count()`, which
    /// reads no column at all.
    std::string source_column;
    /// Set when the argument is an expression rather than a column reference:
    /// it is evaluated into `source_column` before the reduction runs.
    std::optional<ir::Expr> source_expr;
    /// Set for an ordered group kernel; absent for an aggregate. The two differ
    /// only in how `column` is filled: an aggregate broadcasts one value to the
    /// group's rows, an ordered kernel writes a distinct value per row.
    std::optional<NativeGroupedOrderedCall> ordered;
};

/// A staging column name that no column of `table` already holds. The prefix is
/// not a valid identifier in the surface language, so a collision means an
/// earlier stage of this same rewrite, not user data.
auto unique_staging_name(const Table& table, std::string_view prefix, std::size_t& counter)
    -> std::string {
    while (true) {
        std::string name = std::string(prefix) + std::to_string(counter++);
        if (table.find_entry(name) == nullptr) {
            return name;
        }
    }
}

/// Rewrite `expr` in place, replacing every aggregate and ordered group call
/// with a reference to the staging column that will hold its result. Returns
/// false when one of them is outside what the native group protocols compute,
/// which leaves the whole field to the materialized evaluator.
///
/// Ordered state is lifted for the same reason aggregates are: `lag(x, 1)` is a
/// value per row that the CSR walk already produces, and once it is a column
/// the expression around it -- `log(price / lag(price, 1))`, the log-return
/// shape -- is ordinary row-local work.
///
/// Aggregates over the same bare column collapse onto one staging column, so
/// `x / sum(x) - sum(x)` reduces once. Aggregates over an expression do not:
/// deciding that two argument trees are the same expression needs a structural
/// comparison the IR does not offer, and computing one twice is a bounded cost
/// against wrongly sharing two different reductions.
auto lift_group_state(ir::Expr& expr, const Table& input, std::size_t& counter,
                      std::vector<LiftedGroupState>& lifted) -> bool {
    return std::visit(
        [&](auto& node) -> bool {
            using NodeT = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<NodeT, ir::ColumnRef> ||
                          std::is_same_v<NodeT, ir::Literal>) {
                return true;
            } else if constexpr (std::is_same_v<NodeT, ir::RankExpr>) {
                return false;
            } else if constexpr (std::is_same_v<NodeT, ir::IsNullExpr>) {
                return node.operand != nullptr &&
                       lift_group_state(*node.operand, input, counter, lifted);
            } else if constexpr (std::is_same_v<NodeT, ir::BinaryExpr> ||
                                 std::is_same_v<NodeT, ir::CompareExpr> ||
                                 std::is_same_v<NodeT, ir::LogicalExpr>) {
                if (node.left == nullptr || !lift_group_state(*node.left, input, counter, lifted)) {
                    return false;
                }
                // `Not` is the one binary-shaped node with no right operand.
                return node.right == nullptr ||
                       lift_group_state(*node.right, input, counter, lifted);
            } else if constexpr (std::is_same_v<NodeT, ir::CallExpr>) {
                const auto ordered = classify_native_grouped_ordered(node);
                if (!ordered.has_value() && !ir::is_aggregate_func(node.callee)) {
                    for (auto& arg : node.args) {
                        if (arg == nullptr || !lift_group_state(*arg, input, counter, lifted)) {
                            return false;
                        }
                    }
                    for (auto& named : node.named_args) {
                        if (named.value == nullptr ||
                            !lift_group_state(*named.value, input, counter, lifted)) {
                            return false;
                        }
                    }
                    return true;
                }
                if (!node.named_args.empty()) {
                    return false;
                }
                // Every aggregate the group-by operator can name is liftable:
                // the fixed-width family reduces over the CSR rows, and the
                // rest is one grouped aggregation broadcast back. `count()`
                // names no column and so has no `AggSpec`, but it is the
                // simplest CSR reduction there is. An ordered kernel was
                // already classified above.
                const bool bare_count = node.callee == "count" && node.args.empty();
                if (!ordered.has_value() && !bare_count &&
                    !parse_aggregate_func(node.callee).has_value()) {
                    return false;
                }
                LiftedGroupState item{.column = {},
                                      .callee = node.callee,
                                      .call = node,
                                      .source_column = {},
                                      .source_expr = {},
                                      .ordered = ordered};
                if (node.args.empty()) {
                    if (!bare_count) {
                        return false;
                    }
                } else {
                    if (node.args[0] == nullptr) {
                        return false;
                    }
                    const ir::Expr& argument = *node.args[0];
                    // A nested aggregate has no group to reduce over, and an
                    // order-dependent or unknown call inside the argument is
                    // exactly what the materialized evaluator still owns.
                    if (!ir::evaluation_needs(argument).row_local()) {
                        return false;
                    }
                    if (const auto* ref = ir::as_column_ref(argument); ref != nullptr) {
                        const auto* entry = input.find_entry(ref->name);
                        if (entry == nullptr ||
                            (ordered.has_value() && !ordered_source_supported(*entry))) {
                            return false;
                        }
                        item.source_column = ref->name;
                    } else {
                        item.source_expr = argument;
                        item.source_column = unique_staging_name(input, "__grp_agg_arg_", counter);
                    }
                }
                // Two calls collapse onto one staging column only when they
                // agree on everything that makes them a different computation:
                // the same kernel over the same column, and the same parameter
                // -- `quantile`'s fraction, `lag`'s offset.
                const auto same = std::ranges::find_if(lifted, [&](const auto& existing) {
                    if (existing.source_expr.has_value() || existing.callee != item.callee ||
                        existing.source_column != item.source_column ||
                        existing.ordered.has_value() != item.ordered.has_value()) {
                        return false;
                    }
                    if (item.ordered.has_value()) {
                        return existing.ordered->offset == item.ordered->offset;
                    }
                    return existing.call.args.size() <= 1 && node.args.size() <= 1;
                });
                if (same != lifted.end()) {
                    expr.node = ir::ColumnRef{.name = same->column};
                    return true;
                }
                item.column = unique_staging_name(input, "__grp_agg_", counter);
                expr.node = ir::ColumnRef{.name = item.column};
                lifted.push_back(std::move(item));
                return true;
            } else {
                return false;
            }
        },
        expr.node);
}

/// The admission test for the lifted group-state path, and the rewrite it
/// implies. A field qualifies when every aggregate and ordered group call in it
/// becomes a staging column AND what is left is an ordinary row-local
/// expression -- which is the whole contract, asked of the rewritten
/// expression rather than guessed at from the original. An extern, a rolling
/// call, or a `rank` survives the rewrite and fails it here.
auto plan_lifted_group_state(const ir::Expr& expr, const Table& input, ir::Expr& rewritten,
                             std::size_t& counter, std::vector<LiftedGroupState>& lifted) -> bool {
    rewritten = expr;
    if (!lift_group_state(rewritten, input, counter, lifted) || lifted.empty()) {
        return false;
    }
    return ir::evaluation_needs(rewritten).row_local();
}

/// Return `table` without the staging columns named in `staged`. `Table` has no
/// column removal by design, so the surviving entries move into a fresh table
/// in their original order, sharing their storage rather than copying it.
auto without_staging_columns(Table table, const std::vector<std::string>& staged) -> Table {
    Table result;
    result.logical_rows = table.logical_rows;
    for (auto& entry : table.columns) {
        if (std::ranges::find(staged, entry.name) != staged.end()) {
            continue;
        }
        result.add_column_shared(entry.name, std::move(entry.column), std::move(entry.validity));
    }
    result.set_properties(table.properties());
    return result;
}

/// Broadcast the aggregates that are not in the fixed-width CSR family —
/// `median`, `std`, `quantile`, `first`, `last`, a string `min` — by running
/// the grouped aggregate operator itself once and gathering its per-group
/// result back onto the rows.
///
/// The key it aggregates by is the group id, not the user's `by` columns. That
/// is what makes this general: the operator never sees a multi-key, string, or
/// null-bearing key tuple, only one dense Int64, and the answer comes back
/// already addressed by the same ids the CSR rows use. It also means the
/// aggregate semantics here are not a reimplementation — they are the same
/// kernels `select ..., by ...` runs, so the two cannot answer differently.
///
/// Declines (rather than fails) when the operator will not take the call: the
/// materialized evaluator runs the identical aggregate and owns the diagnostic.
auto broadcast_general_group_aggregates(const Table& staged,
                                        std::span<const LiftedGroupState* const> items,
                                        std::span<const std::uint32_t> row_gid,
                                        std::size_t group_count, std::size_t& counter,
                                        const ExecutionContext& exec)
    -> std::expected<std::optional<std::vector<ColumnEntry>>, std::string> {
    const std::size_t rows = row_gid.size();
    Table keyed;
    const std::string key = unique_staging_name(staged, "__grp_key_", counter);
    Column<std::int64_t> gid;
    gid.resize(rows);
    for (std::size_t r = 0; r < rows; ++r) {
        gid[r] = static_cast<std::int64_t>(row_gid[r]);
    }
    keyed.add_column(key, std::move(gid));

    std::vector<ir::AggSpec> specs;
    specs.reserve(items.size());
    for (const auto* item : items) {
        const auto* source = staged.find_entry(item->source_column);
        if (source == nullptr) {
            return std::optional<std::vector<ColumnEntry>>{};
        }
        keyed.add_column_from(item->source_column, *source);
        ir::CallExpr call = item->call;
        if (call.args.empty()) {
            return std::optional<std::vector<ColumnEntry>>{};  // only bare count(), never general
        }
        call.args[0] = ir::make_expr_ptr(ir::Expr{ir::ColumnRef{.name = item->source_column}});
        auto spec = aggregate_call_to_spec(call, item->column);
        if (!spec.has_value() || !spec->has_value()) {
            return std::optional<std::vector<ColumnEntry>>{};
        }
        specs.push_back(std::move(**spec));
    }

    auto aggregated = aggregate_table(keyed, {ir::ColumnRef{.name = key}}, specs, &exec);
    if (!aggregated.has_value() || aggregated->rows() != group_count) {
        return std::optional<std::vector<ColumnEntry>>{};
    }
    const auto* key_column = aggregated->find(key);
    if (key_column == nullptr) {
        return std::optional<std::vector<ColumnEntry>>{};
    }
    const auto* key_values = std::get_if<Column<std::int64_t>>(key_column);
    if (key_values == nullptr) {
        return std::optional<std::vector<ColumnEntry>>{};
    }
    // The operator is free to emit its groups in any order, so the ids come
    // back as data and are read, never assumed.
    std::vector<std::size_t> position(group_count, 0);
    for (std::size_t i = 0; i < group_count; ++i) {
        const auto id = (*key_values)[i];
        if (id < 0 || std::cmp_greater_equal(id, group_count)) {
            return std::optional<std::vector<ColumnEntry>>{};
        }
        position[static_cast<std::size_t>(id)] = i;
    }
    std::vector<std::size_t> indices(rows);
    for (std::size_t r = 0; r < rows; ++r) {
        indices[r] = position[row_gid[r]];
    }

    std::vector<ColumnEntry> broadcast;
    broadcast.reserve(items.size());
    for (const auto* item : items) {
        const auto* result = aggregated->find_entry(item->column);
        if (result == nullptr) {
            return std::optional<std::vector<ColumnEntry>>{};
        }
        ColumnEntry entry{.name = item->column,
                          .column = std::make_shared<ColumnValue>(
                              gather_column(*result->column, indices.data(), rows, &exec)),
                          .validity = std::nullopt};
        if (result->validity.has_value()) {
            // The column above splits across row ranges; its validity takes
            // the same 64-aligned ranges through the shared gather kernel.
            ValidityBitmap validity(rows, true);
            for_row_ranges(&exec, rows, [&](std::size_t lo, std::size_t hi) {
                gather_validity_range(validity, *result->validity, indices, lo, hi);
            });
            entry.validity = Nullness::rebuilt_from(result->validity, std::move(validity));
        }
        broadcast.push_back(std::move(entry));
    }
    return std::optional<std::vector<ColumnEntry>>{std::move(broadcast)};
}

/// A field that MIXES an aggregate with row-local terms — `x - mean(x)`,
/// `x / sum(x)`, `sum(a * b)` — is the canonical grouped update, and until now
/// no native gate matched it: its root is not a bare aggregate call, so the
/// whole clause fell to the per-group gather-and-rebuild evaluator.
///
/// Nothing here needs a new aggregate kernel. Each aggregate subterm is a group
/// reduction that either the CSR path or the grouped aggregate operator already
/// owns, and once its broadcast value is a column, what remains of the
/// expression is row-local by construction and belongs to `update_table`'s
/// direct ChunkView output protocols. So the field is executed as: stage any
/// aggregate arguments, reduce and broadcast, then evaluate the residual
/// expression over original-order rows.
///
/// The staging columns live only on a local table that shares the input's
/// column storage; the caller's table never sees them.
auto try_native_grouped_aggregate_expr(const Table& input, const ir::FieldSpec& field,
                                       const GroupedRowPlan& grouped, const ScalarRegistry* scalars,
                                       const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<std::optional<Table>, std::string> {
    ir::Expr rewritten;
    std::size_t counter = 0;
    std::vector<LiftedGroupState> lifted;
    if (!plan_lifted_group_state(field.expr, input, rewritten, counter, lifted)) {
        return std::optional<Table>{};
    }

    std::vector<std::string> staged_names;
    staged_names.reserve(lifted.size() * 2);
    Table staged = input;
    for (const auto& item : lifted) {
        if (!item.source_expr.has_value()) {
            continue;
        }
        staged_names.push_back(item.source_column);
        auto argument =
            update_table(std::move(staged),
                         {ir::FieldSpec{.alias = item.source_column, .expr = *item.source_expr}},
                         scalars, externs, exec);
        if (!argument.has_value()) {
            return std::unexpected(std::move(argument.error()));
        }
        staged = std::move(*argument);
    }

    const std::size_t rows = input.rows();
    const GroupedRows& group_rows = grouped.rows;
    const std::size_t workers =
        grouped_reduction_worker_count(exec, group_rows.group_count(), rows);
    std::vector<const LiftedGroupState*> general;
    for (const auto& item : lifted) {
        if (item.ordered.has_value()) {
            const auto* source = staged.find_entry(item.source_column);
            if (source == nullptr || !ordered_source_supported(*source)) {
                return std::optional<Table>{};
            }
            auto [column, validity] = compute_grouped_ordered_column(
                *item.ordered, *source, group_rows, grouped.row_gid(rows), rows, workers);
            staged_names.push_back(item.column);
            if (validity.has_value()) {
                staged.add_column(item.column, std::move(column), std::move(*validity));
            } else {
                staged.add_column(item.column, std::move(column));
            }
            continue;
        }
        NativeGroupedReductionField plan{.alias = item.column};
        if (item.source_column.empty()) {
            plan.reduction = NativeGroupedReduction::CountRows;
        } else {
            plan.source = staged.find_entry(item.source_column);
            if (plan.source == nullptr) {
                return std::optional<Table>{};
            }
            // A staged argument's type is only known once it has been
            // evaluated, so the fixed-width question is asked here rather than
            // when the aggregate was lifted. Anything outside that family is
            // still native — it goes to the grouped aggregate operator below.
            const auto reduction = native_reduction_for(item.callee, *plan.source);
            if (!reduction.has_value()) {
                general.push_back(&item);
                continue;
            }
            plan.reduction = *reduction;
        }
        auto [column, validity] =
            compute_grouped_reduction_broadcast(plan, group_rows, rows, workers);
        staged_names.push_back(item.column);
        if (validity.has_value()) {
            staged.add_column(item.column, std::move(column), std::move(*validity));
        } else {
            staged.add_column(item.column, std::move(column));
        }
    }
    if (!general.empty()) {
        auto broadcast = broadcast_general_group_aggregates(
            staged, general, grouped.row_gid(rows), group_rows.group_count(), counter, exec);
        if (!broadcast.has_value()) {
            return std::unexpected(std::move(broadcast.error()));
        }
        if (!broadcast->has_value()) {
            return std::optional<Table>{};
        }
        for (auto& entry : **broadcast) {
            staged_names.push_back(entry.name);
            staged.add_column_shared(entry.name, std::move(entry.column),
                                     std::move(entry.validity));
        }
    }

    if (exec.parallel_stats != nullptr) {
        exec.parallel_stats->grouped_lifted_group_state.fetch_add(lifted.size(),
                                                                  std::memory_order_relaxed);
    }
    // A field that is nothing but one aggregate — `m = median(x)` — has already
    // been computed: its staging column IS the answer, addressed by absolute
    // row. Landing it directly hands the caller that column instead of
    // evaluating a whole-column copy of it.
    if (const auto* ref = ir::as_column_ref(rewritten);
        ref != nullptr && std::ranges::find(staged_names, ref->name) != staged_names.end()) {
        ColumnEntry landed = *staged.find_entry(ref->name);
        Table output = without_staging_columns(std::move(staged), staged_names);
        output.add_column_shared(field.alias, std::move(landed.column), std::move(landed.validity));
        apply_table_properties(output, derive_grouped_update_properties(output, {field}));
        return std::optional<Table>{std::move(output)};
    }

    auto evaluated =
        update_table(std::move(staged), {ir::FieldSpec{.alias = field.alias, .expr = rewritten}},
                     scalars, externs, exec);
    if (!evaluated.has_value()) {
        return std::unexpected(std::move(evaluated.error()));
    }
    Table output = without_staging_columns(std::move(*evaluated), staged_names);
    apply_table_properties(output, derive_grouped_update_properties(output, {field}));
    return std::optional<Table>{std::move(output)};
}

/// Fixed-width, bare ordered kernels over one CSR group.
auto try_native_grouped_ordered_field(const Table& input, const std::vector<ir::FieldSpec>& fields,
                                      const GroupedRows& group_rows,
                                      std::span<const std::uint32_t> row_gid,
                                      const ExecutionContext& exec)
    -> std::expected<std::optional<Table>, std::string> {
    if (fields.size() != 1) {
        return std::optional<Table>{};
    }
    const auto& field = fields.front();
    const auto* call = std::get_if<ir::CallExpr>(&field.expr.node);
    if (call == nullptr) {
        return std::optional<Table>{};
    }
    const auto ordered = classify_native_grouped_ordered(*call);
    if (!ordered.has_value()) {
        return std::optional<Table>{};
    }
    const auto* ref = ir::as_column_ref(*call->args[0]);
    if (ref == nullptr) {
        return std::optional<Table>{};
    }
    const auto* entry = input.find_entry(ref->name);
    if (entry == nullptr || !ordered_source_supported(*entry)) {
        return std::optional<Table>{};
    }

    const std::size_t rows = input.rows();
    const std::size_t workers =
        grouped_reduction_worker_count(exec, group_rows.group_count(), rows);
    auto [column, validity] =
        compute_grouped_ordered_column(*ordered, *entry, group_rows, row_gid, rows, workers);
    Table output = input;
    if (validity.has_value()) {
        output.add_column(field.alias, std::move(column), std::move(*validity));
    } else {
        output.add_column(field.alias, std::move(column));
    }
    apply_table_properties(output, derive_grouped_update_properties(output, fields));
    return std::optional<Table>{std::move(output)};
}

/// A cheap admission check for the ordered mixed-field dispatcher below. The
/// full planner remains authoritative; this merely avoids splitting a wholly
/// materialized update into one group pass per field.
[[nodiscard]] auto is_grouped_direct_field_candidate(const Table& input, const ir::FieldSpec& field)
    -> bool {
    if (ir::evaluation_needs(field.expr).row_local() ||
        std::holds_alternative<ir::RankExpr>(field.expr.node)) {
        return true;
    }
    // A field mixing group state into row-local terms is admitted on exactly
    // the test its executor uses -- a trial lift over a copy of the expression
    // -- rather than on a looser proxy. A clause of nothing but fields the
    // lifter declines must keep its single shared group pass instead of paying
    // one group plan per staged field for nothing.
    {
        ir::Expr probe;
        std::size_t counter = 0;
        std::vector<LiftedGroupState> lifted;
        if (plan_lifted_group_state(field.expr, input, probe, counter, lifted)) {
            return true;
        }
    }
    const auto* call = std::get_if<ir::CallExpr>(&field.expr.node);
    if (call == nullptr || !call->named_args.empty()) {
        return false;
    }
    if (call->callee == "__ibex_ordered_diff" || call->callee == "__ibex_grouped_endpoint" ||
        call->callee == "__ibex_temporal_quantile" || call->callee == "__ibex_numeric_quantile" ||
        is_polars_rolling(call->callee) || call->callee == "lag" || call->callee == "lead" ||
        running_reduction(call->callee).has_value() || call->callee == "fill_forward" ||
        call->callee == "fill_backward") {
        return true;
    }
    if (call->callee == "count" && call->args.empty()) {
        return true;
    }
    if ((call->callee != "sum" && call->callee != "mean" && call->callee != "min" &&
         call->callee != "max" && call->callee != "count") ||
        call->args.size() != 1) {
        return false;
    }
    const auto* ref = ir::as_column_ref(*call->args[0]);
    if (ref == nullptr || ref->name == field.alias) {
        return false;
    }
    const auto* source = input.find(ref->name);
    // A preceding materialized field may create this source. Treat that as a
    // candidate so the ordered dispatcher gets a chance to land it first; the
    // single-field native planner remains the type/error authority afterwards.
    return source == nullptr || std::holds_alternative<Column<std::int64_t>>(*source) ||
           std::holds_alternative<Column<double>>(*source);
}

/// A TimeFrame's index read as plain integer ticks: nanos for a Timestamp
/// column, days for a Date one. Both are single-field structs over their
/// integer, so this is a view rather than a copy — the whole point, since the
/// alternative at 5M rows is a 40MB widening pass to compare two numbers.
///
/// The two widths stay separate rather than being normalised to nanos: a Date
/// is int32 days, and the multiply would be a per-access cost paid for nothing.
/// Only ordering is ever asked of it, and ordering is the same either way.
class TimeIndexTicks {
   public:
    /// Absent when the table has no time index, or when its index is not one of
    /// the two integer-backed temporal types — a case the callers read as
    /// "cannot reason about this" rather than as a failure.
    [[nodiscard]] static auto of(const Table& table) -> std::optional<TimeIndexTicks> {
        if (!table.time_index().has_value()) {
            return std::nullopt;
        }
        const std::string& index_name = *table.time_index();
        const auto* column = table.find(index_name);
        if (column == nullptr) {
            return std::nullopt;
        }
        TimeIndexTicks ticks;
        ticks.name_ = index_name;
        if (const auto* ts = std::get_if<Column<Timestamp>>(column)) {
            static_assert(sizeof(Timestamp) == sizeof(std::int64_t));
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) -- {int64 nanos}
            ticks.nanos_ = reinterpret_cast<const std::int64_t*>(ts->data());
            return ticks;
        }
        if (const auto* date = std::get_if<Column<Date>>(column)) {
            static_assert(sizeof(Date) == sizeof(std::int32_t));
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) -- Date is {int32 days}
            ticks.days_ = reinterpret_cast<const std::int32_t*>(date->data());
            return ticks;
        }
        return std::nullopt;
    }

    /// The time-index column name this was built from. Always set on a live
    /// instance -- `of()` returns `nullopt` before reaching here without one.
    [[nodiscard]] auto name() const noexcept -> std::string_view { return name_; }

    [[nodiscard]] auto operator[](std::size_t row) const noexcept -> std::int64_t {
        return nanos_ != nullptr ? nanos_[row] : std::int64_t{days_[row]};
    }

    [[nodiscard]] auto is_sorted(std::size_t rows) const noexcept -> bool {
        return nanos_ != nullptr ? std::is_sorted(nanos_, nanos_ + rows)
                                 : std::is_sorted(days_, days_ + rows);
    }

    /// A nanosecond span expressed in this index's own ticks, rounded UP. Every
    /// caller is sizing a lookback, where too long costs work and too short
    /// costs correctness.
    [[nodiscard]] auto ticks_from_nanos_ceil(std::int64_t nanos) const noexcept -> std::int64_t {
        if (nanos_ != nullptr) {
            return nanos;
        }
        static constexpr std::int64_t kNsPerDay = 86'400'000'000'000LL;
        return (nanos + kNsPerDay - 1) / kNsPerDay;
    }

   private:
    const std::int64_t* nanos_ = nullptr;
    const std::int32_t* days_ = nullptr;
    std::string_view name_;
};

/// Does the table's stated ordering already prove that each group's rows are
/// time-ascending?
///
/// The exact rule: the ordering must reach the time index ascending after
/// nothing but grouping keys. Rows ordered by (k, ts) sit in one time-ascending
/// run per `k`; rows ordered by (ts) are time-ascending in every subset at all,
/// group or not. The direction of the *preceding* keys is irrelevant — they only
/// have to be keys this call also partitions by, so that a change in one of them
/// is a change of group rather than a jump backwards inside one.
///
/// Anything else — a key that is not grouped by here, a descending time index,
/// no ordering claim at all — is not a proof, and the caller falls back to
/// reading the data.
[[nodiscard]] auto ordering_proves_group_time_order(const Table& input,
                                                    const std::vector<ir::ColumnRef>& group_by)
    -> bool {
    const auto& ordering = input.ordering();
    if (!ordering.has_value() || !input.time_index().has_value()) {
        return false;
    }
    for (const auto& key : *ordering) {
        if (key.name == *input.time_index()) {
            return key.ascending;
        }
        if (std::ranges::none_of(group_by, [&](const ir::ColumnRef& group_key) {
                return group_key.name == key.name;
            })) {
            return false;
        }
    }
    return false;  // the ordering ran out before it reached the time index
}

/// A duration window over a group whose rows are NOT time-ascending reads a
/// later row into an earlier row's window and drops a row that belongs there.
/// It does so silently, which is the whole reason this check exists: the answer
/// is wrong, not absent.
///
/// The hazard is not hypothetical, and it is not user error either. This very
/// operator emits its rows GROUP-MAJOR while keeping the time index, so a second
/// grouped window over a *different* key sees a table that is a valid TimeFrame,
/// is genuinely ordered, and is still time-scrambled within the new groups.
///
/// Cost is paid only when it must be: a stated ordering proves the property for
/// free, and a globally ascending index proves it with one sequential pass —
/// far cheaper than the strided per-group walk, and the common case by a wide
/// margin. The per-group walk is the last resort, and is serial so that the
/// group it names never depends on thread timing.
[[nodiscard]] auto check_grouped_time_order(const Table& input,
                                            const std::vector<ir::ColumnRef>& group_by,
                                            const GroupedRows& group_rows)
    -> std::expected<void, std::string> {
    const std::size_t rows = input.rows();
    if (rows < 2 || ordering_proves_group_time_order(input, group_by)) {
        return {};
    }
    const auto ticks = TimeIndexTicks::of(input);
    if (!ticks.has_value()) {
        return {};  // not an integer-backed index; nothing to compare
    }
    if (ticks->is_sorted(rows)) {
        return {};
    }
    for (std::size_t group = 0; group < group_rows.group_count(); ++group) {
        const auto indices = group_rows[group];
        for (std::size_t local = 1; local < indices.size(); ++local) {
            if ((*ticks)[indices[local]] >= (*ticks)[indices[local - 1]]) {
                continue;
            }
            std::string keys;
            std::string values;
            for (const auto& key : group_by) {
                if (!keys.empty()) {
                    keys += ", ";
                    values += ", ";
                }
                keys += key.name;
                const auto* entry = input.find_entry(key.name);
                values +=
                    key.name + "=" +
                    (entry == nullptr ? std::string("?") : format_cell(*entry, indices[local]));
            }
            // NOLINTBEGIN(performance-inefficient-string-concatenation) -- cold diagnostic path
            return std::unexpected(
                "window + by: rows are not time-ascending within group (" + values + "): row " +
                std::to_string(indices[local]) + " is earlier in time than row " +
                std::to_string(indices[local - 1]) +
                ", which precedes it in this group — a duration window over them would read a "
                "later row into an earlier row's window"
                "\n  hint: `order { " +
                keys + ", " + std::string(ticks->name()) +
                " }` first. An upstream grouped `window`/`resample` leaves its rows group-major, "
                "so they are time-ascending only within ITS keys, not within these.");
            // NOLINTEND(performance-inefficient-string-concatenation)
        }
    }
    return {};
}

/// Cut one group's row list into pieces of at least `target` rows, each ending
/// on a window-bucket boundary. `bucket_of(row)` gives the bucket index of a
/// row; it is non-decreasing along `idx` because rows arrive time-sorted, which
/// is what lets each cut be a binary search instead of a scan.
template <typename BucketOf>
void split_at_bucket_bounds(std::span<const std::size_t> idx, std::size_t target,
                            BucketOf bucket_of, std::vector<std::span<const std::size_t>>& out) {
    const std::size_t m = idx.size();
    std::size_t p = 0;
    while (p < m) {
        if (m - p <= target) {  // the tail is too short to be worth cutting again
            out.push_back(idx.subspan(p));
            return;
        }
        // Nominal cut at p + target, then pushed forward to the end of whatever
        // bucket that row belongs to. Pushing forward (never back) keeps every
        // piece at least `target` rows long.
        const std::size_t q = p + target;
        const std::int64_t b = bucket_of(idx[q - 1]);
        std::size_t lo = q;
        std::size_t hi = m;
        while (lo < hi) {
            const std::size_t mid = lo + ((hi - lo) / 2);
            if (bucket_of(idx[mid]) <= b) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        out.push_back(idx.subspan(p, lo - p));
        p = lo;
    }
}

/// One unit of grouped-window work: the rows it is responsible for, plus the
/// rows immediately before them it must evaluate anyway to arrive at the right
/// state — the halo.
///
/// Halo rows are evaluated and then DISCARDED. They belong to the preceding
/// piece of the same group, which emits them itself, so every output row still
/// has exactly one writer. A whole group (or a cut on an aligned bucket
/// boundary) needs no halo and carries `halo == 0`.
struct WindowTask {
    /// The rows this task emits results for.
    std::span<const std::size_t> rows;
    /// How many rows immediately before `rows`, within the same group, must be
    /// evaluated to reach the correct state at the first emitted row.
    std::size_t halo = 0;
};

/// Build the work list for a grouped windowed update: normally one item per
/// group, but a group may be cut into several pieces.
///
/// Parallelism across groups caps the speedup at the group count — three
/// symbols leave thirteen of sixteen cores idle, which is exactly the shape a
/// per-symbol OHLC bar query has. Under an *aligned* window each row's value
/// depends only on rows in its own bucket (see `is_bucket_local_window_expr`),
/// so a group's rows can be cut at any bucket boundary and the pieces run
/// independently: no halo, no overlap, and each piece's rolling state starts
/// where the bucket would have reset it anyway.
///
/// A *trailing* window spans `(t - dur, t]` and straddles any boundary we might
/// pick, so its pieces cannot be independent for free. They can still be
/// independent for a KNOWN PRICE: every field's reach behind a row is bounded by
/// `expr_window_lookback`, so handing a piece the rows within that bound before
/// its first row — its halo — makes its results identical to the whole group's.
/// The halo rows are evaluated for their state and then dropped, since the
/// preceding piece emits them.
///
/// "Identical" there is mathematical, not bitwise, and the same caveat already
/// applies to the aligned cut below. The rolling kernels carry a running
/// accumulator that is never reset — values are added on entry and subtracted on
/// exit — so a piece reaches a row by a different sequence of additions than the
/// whole group does. Floating-point addition is not associative, so a float
/// aggregate can differ in its last bits. Measured on a deliberately awkward
/// input, the halo cut diverges by ~2e-11 relative and the aligned cut, shipped
/// long before it, by ~1e-10. Neither reorders, drops, or recomputes a window's
/// CONTENTS, which is the property the halo actually has to guarantee.
///
/// Splitting is skipped entirely once there are already at least `budget`
/// groups, so the high-cardinality case is untouched *by construction* rather
/// than by tuning. It is also skipped when no cut lands inside the group — a
/// window as long as the data has one bucket and nothing to divide.
[[nodiscard]] auto build_window_tasks(const GroupedRows& group_rows, const Table& input,
                                      ir::Duration duration, bool aligned,
                                      const std::vector<ir::FieldSpec>& fields,
                                      const ExecutionContext& exec, std::size_t rows)
    -> std::vector<WindowTask> {
    std::vector<WindowTask> tasks;
    tasks.reserve(group_rows.group_count());
    for (std::size_t g = 0; g < group_rows.group_count(); ++g) {
        tasks.push_back(WindowTask{.rows = group_rows[g], .halo = 0});
    }

    if (on_worker_pool_thread() || !exec.can_fan_out() || rows < exec.parallel_min_rows) {
        return tasks;
    }
    const std::size_t pool_size = process_worker_pool().size();
    const std::size_t budget = exec.compute_budget();
    const std::size_t workers = std::min(budget, pool_size);
    if (workers < 2 || group_rows.group_count() >= workers) {
        return tasks;  // enough groups to keep the pool busy already
    }

    // Aim past the worker count so a group whose buckets divide unevenly can
    // still be balanced by work stealing, but keep each piece large enough that
    // its own gather and scatter dominate the fixed per-piece cost.
    const std::size_t target =
        std::min(std::max<std::size_t>(rows, 1),
                 std::max(rows / (workers * 4), exec.operator_grain_policy.window_split_rows));

    // An aligned clause whose every field is bucket-local is the better cut when
    // it is available: the boundary itself resets the rolling state, so the
    // pieces need no halo at all.
    const bool bucket_local =
        aligned && std::ranges::all_of(fields, [](const ir::FieldSpec& field) {
            return ir::is_bucket_local_window_expr(field.expr);
        });
    // `bucket_local` implies an aligned time frame, so the time index is set;
    // the `has_value()` here is what lets the deref below stay checked.
    if (bucket_local && input.time_index().has_value()) {
        const auto* tcv = input.find(*input.time_index());
        std::vector<std::span<const std::size_t>> split;
        // Each piece holds at least `target` rows, so this bound is never exceeded.
        split.reserve((rows / target) + tasks.size());
        bool cut = false;
        if (const auto* ts = std::get_if<Column<Timestamp>>(tcv)) {
            const std::int64_t unit = duration.count();
            if (unit != 0) {
                const auto split_on = [&](auto&& bucket_start) {
                    const auto bucket_of = [&](std::size_t r) {
                        return bucket_start((*ts)[r].nanos);
                    };
                    for (const auto& task : tasks) {
                        split_at_bucket_bounds(task.rows, target, bucket_of, split);
                    }
                };
                if (const auto& zone = ts->meta().zone; zone.has_value()) {
                    if (!is_known_zone(zone_name(*zone))) {
                        return tasks;  // the evaluation says so
                    }
                    LocalGrid grid(*zone, unit);
                    split_on([&](std::int64_t nanos) { return grid.start(nanos); });
                } else {
                    const TimeGrid grid(unit, kTimestampTicksPerDay);
                    split_on([&](std::int64_t nanos) { return grid.start(nanos); });
                }
                cut = true;
            }
        } else if (const auto* dt = std::get_if<Column<Date>>(tcv)) {
            const std::int64_t unit = width_in_ticks(duration.count(), kDateTicksPerDay);
            if (unit != 0) {
                const TimeGrid grid(unit, kDateTicksPerDay);
                const auto bucket_of = [&](std::size_t r) { return grid.start((*dt)[r].days); };
                for (const auto& task : tasks) {
                    split_at_bucket_bounds(task.rows, target, bucket_of, split);
                }
                cut = true;
            }
        }
        if (cut && split.size() > tasks.size()) {
            std::vector<WindowTask> out;
            out.reserve(split.size());
            for (const auto& piece : split) {
                out.push_back(WindowTask{.rows = piece, .halo = 0});
            }
            return out;
        }
        return tasks;  // nothing divided; keep the plainer work list
    }

    // Otherwise: cut anywhere, and pay a halo. Every field must state a bound.
    std::optional<ir::WindowLookback> lookback = ir::WindowLookback{};
    for (const auto& field : fields) {
        const auto field_bound = ir::expr_window_lookback(field.expr, duration.count());
        if (!field_bound.has_value()) {
            return tasks;  // reads arbitrarily far back; only a whole group is safe
        }
        lookback->nanos = std::max(lookback->nanos, field_bound->nanos);
        lookback->rows = std::max(lookback->rows, field_bound->rows);
    }
    const auto ticks = TimeIndexTicks::of(input);
    if (!ticks.has_value()) {
        return tasks;
    }
    // On the clock of a zone a bucket or a month can be longer than its width, and
    // each window that a field nests adds its own.
    const auto& index = input.time_index();
    const auto* ts =
        index.has_value() ? std::get_if<Column<Timestamp>>(input.find(*index)) : nullptr;
    if (ts != nullptr && ts->meta().zone.has_value() && lookback->nanos > 0) {
        const std::int64_t slack = LocalGrid::slack(duration.count());
        const std::int64_t windows =
            (lookback->nanos / std::max<std::int64_t>(longest_nanos(duration.count()), 1)) + 1;
        if (slack > 0) {
            if (windows > (std::numeric_limits<std::int64_t>::max() - lookback->nanos) / slack) {
                return tasks;
            }
            lookback->nanos += windows * slack;
        }
    }
    // The lookback is stated in nanoseconds; a Date index counts days. Round the
    // conversion UP — a halo one tick too long is merely wasted work, one tick
    // too short is a wrong answer.
    const std::int64_t tick_lookback = ticks->ticks_from_nanos_ceil(lookback->nanos);

    std::vector<WindowTask> split;
    split.reserve((rows / target) + tasks.size());
    std::size_t halo_rows = 0;
    for (const auto& task : tasks) {
        const auto idx = task.rows;
        for (std::size_t begin = 0; begin < idx.size();) {
            const std::size_t remaining = idx.size() - begin;
            // Absorb a short tail rather than leaving a piece that cannot repay
            // its own halo.
            const std::size_t len = remaining <= target + (target / 2) ? remaining : target;
            std::size_t halo = 0;
            if (begin > 0) {
                // How far back the piece must reach, in rows: the count window's
                // bound directly, and for the duration bound the first row whose
                // tick still falls inside it. The group's rows are
                // time-ascending (established before this runs), so that row is
                // a binary search rather than a scan.
                halo = std::min(lookback->rows, begin);
                if (tick_lookback > 0) {
                    const std::int64_t first = (*ticks)[idx[begin]];
                    std::size_t lo = 0;
                    std::size_t hi = begin;
                    while (lo < hi) {
                        const std::size_t mid = lo + ((hi - lo) / 2);
                        if ((*ticks)[idx[mid]] <= first - tick_lookback) {
                            lo = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                    halo = std::max(halo, begin - lo);
                }
            }
            halo_rows += halo;
            split.push_back(WindowTask{.rows = idx.subspan(begin, len), .halo = halo});
            begin += len;
        }
    }
    if (split.size() <= tasks.size()) {
        return tasks;  // nothing divided
    }
    // A window long enough — or ticks dense enough — that the halos rival the
    // data itself turns the split into a loss: the same rows would be gathered
    // and evaluated several times over. One quarter is the point past which the
    // extra evaluation outweighs the cores it buys, and refusing here is what
    // keeps the decision honest for shapes this cannot help.
    if (halo_rows > rows / 4) {
        return tasks;
    }
    if (exec.parallel_stats != nullptr) {
        exec.parallel_stats->window_halo_pieces.fetch_add(split.size() - tasks.size(),
                                                          std::memory_order_relaxed);
    }
    return split;
}

}  // namespace

auto ExecutionScope::in_order(std::span<const std::size_t> order) const -> ExecutionScope {
    GroupedRowPlan plan;
    plan.row_gid_storage = make_owned_array<std::uint32_t>(rows_);
    plan.rows.flat = make_owned_array<std::size_t>(rows_);
    plan.rows.offsets.reserve(order.size() + 1);
    plan.rows.offsets.push_back(0);
    for (std::size_t p = 0; p < order.size(); ++p) {
        const auto rows = partition(order[p]);
        std::ranges::copy(rows, plan.rows.flat.get() + plan.rows.offsets.back());
        for (const std::size_t row : rows) {
            plan.row_gid_storage[row] = static_cast<std::uint32_t>(p);
        }
        plan.rows.offsets.push_back(plan.rows.offsets.back() + rows.size());
    }
    ExecutionScope scope;
    scope.plan_ = std::make_shared<const GroupedRowPlan>(std::move(plan));
    scope.rows_ = rows_;
    return scope;
}

auto ExecutionScope::grouped_as_if_time_sorted(const Table& table,
                                               const std::vector<ir::ColumnRef>& group_by,
                                               const ExecutionContext& exec)
    -> std::expected<std::optional<ExecutionScope>, std::string> {
    const auto ticks = TimeIndexTicks::of(table);
    const std::size_t rows = table.rows();
    if (group_by.empty() || !ticks.has_value() || rows < 2) {
        return std::nullopt;
    }
    // Rows stored a partition at a time step back in time once per partition.
    // Rows that do so often are not, and finding their groups only to sort
    // them anyway would be wasted.
    constexpr std::size_t kRowsPerStepBack = 16;
    constexpr std::size_t kFewStepsBack = 64;
    std::size_t steps_back = 0;
    for (std::size_t row = 1; row < rows; ++row) {
        steps_back += (*ticks)[row] < (*ticks)[row - 1] ? 1 : 0;
    }
    if (steps_back == 0 || steps_back > std::max(rows / kRowsPerStepBack, kFewStepsBack)) {
        return std::nullopt;
    }
    auto scope = grouped(table, group_by, exec);
    if (!scope.has_value()) {
        return std::unexpected(std::move(scope.error()));
    }
    const std::size_t count = scope->partition_count();
    for (std::size_t p = 0; p < count; ++p) {
        const auto indices = scope->partition(p);
        for (std::size_t i = 1; i < indices.size(); ++i) {
            if ((*ticks)[indices[i]] < (*ticks)[indices[i - 1]]) {
                return std::nullopt;
            }
        }
    }
    // A stable sort by time meets the partitions by their first time, and those
    // that share it in the order they have now.
    const auto first_time = [&](std::size_t p) { return (*ticks)[scope->partition(p).front()]; };
    std::vector<std::size_t> order(count);
    for (std::size_t p = 0; p < count; ++p) {
        order[p] = p;
    }
    std::ranges::stable_sort(order, {}, first_time);
    bool one_after_another = true;
    for (std::size_t i = 1; i < count && one_after_another; ++i) {
        one_after_another = (*ticks)[scope->partition(order[i - 1]).back()] <= first_time(order[i]);
    }
    if (one_after_another) {
        return std::nullopt;
    }
    return std::ranges::is_sorted(order) ? std::move(*scope) : scope->in_order(order);
}

/// Per-group windowed update: partition the input by `group_by`, run the
/// regular `windowed_update_table` on each per-group slice, then scatter the
/// new field columns back into a single full-sized output. The rolling
/// buffer therefore never crosses group boundaries.
///
/// Input rows are assumed time-sorted globally (precondition of TimeFrame),
/// which means within each group the sub-table is also time-sorted.
auto grouped_windowed_update_table(Table input, const std::vector<ir::FieldSpec>& fields,
                                   ir::Duration duration,
                                   const std::vector<ir::ColumnRef>& group_by,
                                   const ScalarRegistry* scalars, const ExternRegistry* externs,
                                   const ExecutionContext& exec, bool aligned,
                                   const ExecutionScope& scope)
    -> std::expected<Table, std::string> {
    if (!exec.operator_grain_policy.valid()) {
        return std::unexpected(
            "operator grain policy requires positive grains and an ordered map band");
    }
    if (collects_first(fields) && !group_by.empty()) {
        // Every segment over the groups decided on entering: the first lays
        // the rows out group by group, and the rest read the scope laid out
        // the same way.
        std::optional<ExecutionScope> current;
        return run_collecting_first(
            std::move(input), fields, [&](Table table, const std::vector<ir::FieldSpec>& segment) {
                const ExecutionScope& use = current.has_value() ? *current : scope;
                auto ran =
                    grouped_windowed_update_table(std::move(table), segment, duration, group_by,
                                                  scalars, externs, exec, aligned, use);
                current.emplace(use.laid_out());
                return ran;
            });
    }

    if (group_by.empty()) {
        return windowed_update_table(std::move(input), fields, duration, scalars, externs, exec,
                                     aligned);
    }
    if (!input.time_index().has_value()) {
        return std::unexpected("window: requires a TimeFrame");
    }
    for (const auto& field : fields) {
        if (field.alias == *input.time_index()) {
            return std::unexpected("cannot update time index column: " + field.alias);
        }
    }

    const std::size_t rows = input.rows();
    if (rows == 0) {
        return windowed_update_table(std::move(input), fields, duration, scalars, externs, exec,
                                     aligned);
    }
    // The groups the caller's scope decided (`ExecutionScope::grouped`): each
    // group's rows in original (time-sorted) order, which is the
    // precondition the single-buffer rolling implementation relies on.
    if (scope.rows() != rows) {
        return std::unexpected("window + by: the groups decided do not cover the rows");
    }
    const GroupedRows& group_rows = scope.plan().rows;

    // Every window kernel below — and the halo boundaries `build_window_tasks`
    // computes by binary search — reads each group's rows as a time-ascending
    // sequence. Establish that before anything relies on it.
    if (auto ordered = check_grouped_time_order(input, group_by, group_rows); !ordered) {
        return std::unexpected(std::move(ordered.error()));
    }

    // The unit of work is a piece of a group, not necessarily a whole one:
    // `build_window_tasks` may cut a group into several. Everything below treats
    // a piece exactly as it treats a group — the rows it EMITS are disjoint from
    // every other task's, which is all that independence requires. What a piece
    // additionally READS is its halo, and only the gather widens for it.
    const auto tasks = build_window_tasks(group_rows, input, duration, aligned, fields, exec, rows);

    // ── output row order ─────────────────────────────────────────────────
    // A grouped window emits its rows GROUP-MAJOR: all of group 0, then group
    // 1, and so on, each group still time-ascending. It does NOT file results
    // back into the rows they came from.
    //
    // Why: the per-group gather and the write-back are both strided -- a group
    // owns 1-in-`group_count` rows -- so filing results back pays cache-line
    // amplification twice. Permuting once up front makes both halves
    // sequential. Measured at 5M rows: 1.21x at 8 groups, 1.45x at 20, 1.63x at
    // 100. Below the crossover it costs about 9% (0.91x at 3 groups), and that
    // is accepted deliberately: gating on `group_count` would buy the 9% back
    // at the price of an output order that changes when a user's data grows
    // past a threshold. One rule beats two, especially when the second one is
    // invisible to a test suite whose fixtures are all small.
    //
    // Legal because SPEC's ordering rules have a grouped update DROP the
    // ordering constraint. The groups come out in first-appearance order, so
    // the rows claim no sort order, only their grouping.
    //
    // The decision lives here, not in the planner: `group_count` is exact and
    // already computed, whereas `distinct_estimate` covers only integer columns
    // with footer stats and declines on the string group key this is usually
    // about. Nor in the lowerer as a synthesized `order`, which would pay a
    // full radix sort to rediscover the grouping bucketing just produced.
    std::vector<std::size_t> perm;
    std::vector<std::size_t> task_offset(tasks.size() + 1, 0);
    perm.reserve(rows);
    for (std::size_t g = 0; g < tasks.size(); ++g) {
        task_offset[g + 1] = task_offset[g] + tasks[g].rows.size();
        perm.insert(perm.end(), tasks[g].rows.begin(), tasks[g].rows.end());
    }
    // `perm` is a permutation of [0, rows), so it is the identity exactly when
    // it is ascending -- i.e. the input is ALREADY group-major. That is the
    // common case for an explicit `order symbol` upstream, and skipping the
    // copy is what stops this operator permuting a second time for nothing.
    const bool needs_permute = !std::ranges::is_sorted(perm);
    Table permuted;
    if (needs_permute) {
        // The groups come out in the order they first appear, not sorted by
        // their keys, so no sort order holds across the rows: the ordering
        // claimed is empty (stated, so that the TimeFrame default of "time
        // ascending", also false here, is not filled in). The layout itself,
        // one run per group, is the grouping claim below.
        permuted = permute_table_rows(input, perm, {}, exec);
    }
    std::vector<std::string> grouping;
    if (group_rows.group_count() > 1) {
        grouping.reserve(group_by.size());
        for (const auto& key : group_by) {
            grouping.push_back(key.name);
        }
    }
    // A guarded window with only row-local assignments still needs the
    // group layout, but has no window columns to evaluate or scatter.
    if (fields.empty()) {
        Table output = needs_permute ? std::move(permuted) : std::move(input);
        apply_table_properties(output, output.properties().with_grouping(std::move(grouping)));
        return output;
    }
    const Table& slice_source = needs_permute ? permuted : input;
    // Task `g` owns rows [task_offset[g], task_offset[g + 1]) of `slice_source`,
    // and its results land in the same run. Contiguous either way: when the
    // permutation was skipped it is because those rows were already there.
    std::vector<std::size_t> out_positions(rows);
    for (std::size_t i = 0; i < rows; ++i) {
        out_positions[i] = i;
    }
    auto out_slot = [&](std::size_t g) -> std::span<const std::size_t> {
        return {out_positions.data() + task_offset[g], tasks[g].rows.size()};
    };
    // What the task must READ: its own rows preceded by its halo. The halo rows
    // are the tail of the preceding piece of the same group, and `perm` lays the
    // pieces of a group down in order, so they sit immediately before this
    // task's run — the read slot is simply the write slot extended backwards.
    auto eval_slot = [&](std::size_t g) -> std::span<const std::size_t> {
        return {out_positions.data() + task_offset[g] - tasks[g].halo,
                tasks[g].rows.size() + tasks[g].halo};
    };

    // Only the columns the window expressions actually read need to be gathered
    // into each per-group slice. The gather is strided -- a group's rows are
    // 1-in-`group_count` through the table -- so every column carried along
    // costs a full cache line per row it does not use. `symbol` is the standard
    // case: it is a group key, hence constant within the slice, hence gathered
    // once per row to be read never.
    //
    // Two things must stay in the set beyond the expression references:
    //   * the time index, which the windowing itself needs; and
    //   * any column a field would OVERWRITE. `windowed_update_table` replaces
    //     a same-named column in place instead of appending, and the
    //     append-only assumption below (`first_new_idx`) is what turns its
    //     result back into a list of new fields. Drop such a column from the
    //     slice and the field appends instead, which would then add a DUPLICATE
    //     to `output` -- it already carries every input column.
    robin_hood::unordered_set<std::string> needed;
    if (input.time_index().has_value()) {
        needed.insert(*input.time_index());
    }
    for (const auto& field : fields) {
        ir::collect_expr_column_refs(field.expr, needed);
        needed.insert(field.alias);  // no-op unless it names an input column
    }
    std::vector<const ColumnEntry*> slice_columns;
    slice_columns.reserve(slice_source.columns.size());
    for (const auto& entry : slice_source.columns) {
        if (needed.contains(entry.name)) {
            slice_columns.push_back(&entry);
        }
    }

    auto run_group =
        [&](std::span<const std::size_t> row_idx) -> std::expected<Table, std::string> {
        Table sub;
        for (const auto* entry_ptr : slice_columns) {
            const auto& entry = *entry_ptr;
            // Serial by decision, not omission: `run_group` is itself one task
            // of a per-group fan-out, so a nested split would only oversubscribe
            // (and `for_row_ranges` would refuse it anyway), and a single
            // group's slice is far below the row floor that makes a split pay.
            ColumnValue gathered =
                gather_column(*entry.column, row_idx.data(), row_idx.size(), nullptr);
            // Carry each input column's validity into the per-group slice — else a
            // rolling/lag field over a nullable input column (e.g. a computed
            // log-return whose first per-symbol row is null) would see a slice
            // with no validity bitmap and read the undefined null payload.
            if (entry.validity.has_value()) {
                ValidityBitmap vb(row_idx.size(), true);
                gather_validity_range(vb, *entry.validity, row_idx, 0, row_idx.size());
                sub.add_column(entry.name, std::move(gathered), std::move(vb));
            } else {
                sub.add_column(entry.name, std::move(gathered));
            }
        }
        // A per-group slice: it inherits the time index, but deliberately NOT
        // the grouping -- a single group has no boundary to read across, and
        // claiming one would make the row-order guard reject a correct
        // unpartitioned call inside the slice.
        if (input.time_index().has_value()) {
            sub.set_properties(TableProperties::time_frame(*input.time_index()));
        }
        return windowed_update_table(std::move(sub), fields, duration, scalars, externs, exec,
                                     aligned);
    };

    // Run the first group to learn the new field column types/names.
    auto first = run_group(eval_slot(0));
    if (!first.has_value()) {
        return std::unexpected(first.error());
    }
    // The slice carries only `slice_columns`, so that -- not the full input
    // width -- is where the appended fields begin.
    const std::size_t first_new_idx = slice_columns.size();
    auto written_field_names = written_field_names_for(*first, first_new_idx, fields);
    if (written_field_names.empty()) {
        return std::unexpected("window: grouped update produced no columns");
    }

    std::vector<bool> variable_output(written_field_names.size(), false);
    for (std::size_t f = 0; f < written_field_names.size(); ++f) {
        const auto* sample = first->find(written_field_names[f]);
        if (sample == nullptr) {
            return std::unexpected("window: missing new column '" + written_field_names[f] +
                                   "' in sub-result");
        }
        variable_output[f] = std::holds_alternative<Column<std::string>>(*sample) ||
                             std::holds_alternative<Column<Categorical>>(*sample);
    }
    struct VariableTaskPiece {
        std::vector<std::optional<ColumnEntry>> fields;
    };
    std::vector<VariableTaskPiece> variable_pieces(
        tasks.size(), VariableTaskPiece{.fields = std::vector<std::optional<ColumnEntry>>(
                                            written_field_names.size())});

    // Allocate fixed-width output columns at full size. Variable-width results
    // stay task-local until every window has completed; assembling them once in
    // output order preserves their packed storage and dictionary contracts.
    //
    // Shares column pointers with its source, exactly as the time-major path
    // shares them with `input`. NOT a move: `slice_source` still refers to
    // `permuted`, and the remaining groups are cut from it below.
    Table output = needs_permute ? permuted : input;
    const auto allocate_full =
        [&](const ColumnValue& sample) -> std::expected<ColumnValue, std::string> {
        return std::visit(
            [&](const auto& col) -> std::expected<ColumnValue, std::string> {
                using ColT = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<ColT, Column<std::string>> ||
                              std::is_same_v<ColT, Column<Categorical>>) {
                    return std::unexpected(
                        "window: variable-width result reached fixed-width path");
                } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                    ColT out;
                    out.set_meta(col.meta());
                    out.resize(rows);
                    return ColumnValue{std::move(out)};
                } else if constexpr (::ibex::detail::overwrite_safe_v<typename ColT::value_type>) {
                    // The groups partition every row, so each output element is
                    // written by exactly one scatter. Value-initialising first
                    // would be a second full pass over the column for nothing —
                    // at 5M rows and four computed fields that was ~35ms of
                    // memset, all of it serial.
                    ColT out;
                    out.set_meta(col.meta());
                    out.resize_for_overwrite(rows);
                    return ColumnValue{std::move(out)};
                } else {
                    ColT out;
                    out.set_meta(col.meta());
                    out.resize(rows);
                    return ColumnValue{std::move(out)};
                }
            },
            sample);
    };
    for (std::size_t f = 0; f < written_field_names.size(); ++f) {
        if (variable_output[f]) {
            continue;
        }
        auto full = allocate_full(*first->find(written_field_names[f]));
        if (!full.has_value()) {
            return std::unexpected(full.error());
        }
        output.add_column(written_field_names[f], std::move(full.value()));
    }

    // `skip` is the task's halo: rows the sub-result computed for their state
    // and which the preceding piece owns. Everything downstream of the window
    // itself reads the sub-result from there.
    auto scatter_into = [](ColumnValue& dst, const ColumnValue& src,
                           std::span<const std::size_t> indices,
                           std::size_t skip) -> std::optional<std::string> {
        return std::visit(
            [&](auto& dcol) -> std::optional<std::string> {
                using DT = std::decay_t<decltype(dcol)>;
                const DT* scol = std::get_if<DT>(&src);
                if (scol == nullptr) {
                    return "window: type mismatch in grouped scatter";
                }
                if constexpr (std::is_same_v<DT, Column<std::string>> ||
                              std::is_same_v<DT, Column<Categorical>>) {
                    return "window: variable-width scatter reached fixed-width path";
                } else if constexpr (std::is_same_v<DT, Column<bool>>) {
                    for (std::size_t i = 0; i < indices.size(); ++i) {
                        dcol.set(indices[i], (*scol)[skip + i]);
                    }
                } else {
                    auto* dp = dcol.data();
                    const auto sp = value_reader(*scol) + skip;
                    for (std::size_t i = 0; i < indices.size(); ++i) {
                        dp[indices[i]] = sp[i];
                    }
                }
                return std::nullopt;
            },
            dst);
    };

    // Lazy-allocated per-field validity bitmaps. We only construct one if at
    // least one group's sub-result has a validity bitmap for that field —
    // most pure-arithmetic outputs stay all-valid and pay nothing. The
    // laziness is what decides the OUTPUT REPRESENTATION (bitmap vs no
    // bitmap), so it has to survive parallelism unchanged rather than being
    // traded for a simpler eager allocation.
    std::vector<std::optional<ValidityBitmap>> output_validity(written_field_names.size());

    // Allocation happens at most once per field, so a mutex around just that is
    // uncontended in practice; the bit writes then proceed outside it. The
    // vector is pre-sized and never resized, so the pointer stays valid.
    std::mutex validity_mutex;
    auto ensure_validity = [&](std::size_t f_idx) -> ValidityBitmap* {
        const std::scoped_lock lock(validity_mutex);
        if (!output_validity[f_idx].has_value()) {
            output_validity[f_idx] = ValidityBitmap(rows, true);
        }
        return &*output_validity[f_idx];
    };

    auto scatter_validity = [&](std::size_t f_idx, const Table& sub_table,
                                std::span<const std::size_t> indices, std::size_t skip) {
        const auto* sub_entry = sub_table.find_entry(written_field_names[f_idx]);
        if (sub_entry == nullptr || !sub_entry->validity.has_value()) {
            return;
        }
        auto* out_bm = ensure_validity(f_idx);
        const auto& sub_bm = *sub_entry->validity;
        auto* words = out_bm->words_data();
        const auto* validity_bytes = sub_bm.buffer_data();
        const std::size_t validity_offset = sub_bm.buffer_offset() + skip;
        for (std::size_t i = 0; i < indices.size(); ++i) {
            const std::size_t bit = validity_offset + i;
            if (((validity_bytes[bit / 8] >> (bit % 8)) & 0x01U) == 0U) {
                clear_validity_bit(words, indices[i]);
            }
        }
    };

    // Resolved once: `find` walks a hash map, and every group would otherwise
    // repeat that per field.
    std::vector<ColumnValue*> dst_columns(written_field_names.size(), nullptr);
    for (std::size_t f = 0; f < written_field_names.size(); ++f) {
        if (!variable_output[f]) {
            dst_columns[f] = output.find(written_field_names[f]);
        }
    }

    // One group's whole contribution: run the windowed update over its slice,
    // then scatter the new columns into the rows it owns. Groups own disjoint
    // rows, which is exactly what makes them independent of each other.
    auto scatter_group = [&](std::size_t task, const Table& sub,
                             std::span<const std::size_t> indices) -> std::optional<std::string> {
        const std::size_t skip = tasks[task].halo;
        for (std::size_t f = 0; f < written_field_names.size(); ++f) {
            const auto* src = sub.find_entry(written_field_names[f]);
            if (src == nullptr) {
                return "window: missing column '" + written_field_names[f] +
                       "' in grouped sub-result";
            }
            if (variable_output[f]) {
                variable_pieces[task].fields[f] = *src;
                continue;
            }
            if (auto err = scatter_into(*dst_columns[f], *src->column, indices, skip)) {
                return err;
            }
            scatter_validity(f, sub, indices, skip);
        }
        return std::nullopt;
    };

    if (auto err = scatter_group(0, *first, out_slot(0))) {
        return std::unexpected(*err);
    }

    const std::size_t workers = grouped_window_worker_count(exec, tasks.size() - 1, rows, *first,
                                                            written_field_names, fields);
    if (workers < 2) {
        for (std::size_t g = 1; g < tasks.size(); ++g) {
            auto sub = run_group(eval_slot(g));
            if (!sub.has_value()) {
                return std::unexpected(sub.error());
            }
            if (auto err = scatter_group(g, *sub, out_slot(g))) {
                return std::unexpected(*err);
            }
        }
    } else {
        if (exec.parallel_stats != nullptr) {
            exec.parallel_stats->parallel_group_windows.fetch_add(1, std::memory_order_relaxed);
        }
        // Groups are claimed from one cursor rather than pre-assigned: group
        // sizes are data-dependent and can differ by orders of magnitude, so a
        // static split would leave workers idle behind the largest group.
        std::atomic<std::size_t> cursor{1};
        std::mutex error_mutex;
        std::optional<std::string> failure;
        std::size_t failure_group = 0;
        auto& pool = process_worker_pool();
        {
            auto batch = pool.submit(workers, [&](std::size_t) noexcept {
                while (true) {
                    const std::size_t g = cursor.fetch_add(1, std::memory_order_relaxed);
                    if (g >= tasks.size()) {
                        return;
                    }
                    {
                        // Abandon only groups above a recorded failure, so the
                        // reported error never depends on thread timing.
                        const std::scoped_lock lock(error_mutex);
                        if (failure.has_value() && failure_group < g) {
                            return;
                        }
                    }
                    std::optional<std::string> err;
                    try {
                        auto sub = run_group(eval_slot(g));
                        if (!sub.has_value()) {
                            err = std::move(sub.error());
                        } else {
                            err = scatter_group(g, *sub, out_slot(g));
                        }
                    } catch (const std::exception& e) {
                        err = std::string("window + by: worker exception: ") + e.what();
                    } catch (...) {
                        err = std::string("window + by: worker threw a non-standard exception");
                    }
                    if (err.has_value()) {
                        const std::scoped_lock lock(error_mutex);
                        if (!failure.has_value() || g < failure_group) {
                            failure = std::move(err);
                            failure_group = g;
                        }
                    }
                }
            });
            batch.wait();
        }
        if (failure.has_value()) {
            return std::unexpected(std::move(*failure));
        }
    }

    // Attach the lazy validity bitmaps to their output column entries.
    for (std::size_t f = 0; f < written_field_names.size(); ++f) {
        if (!output_validity[f].has_value()) {
            continue;
        }
        const auto idx_it = output.index.find(written_field_names[f]);
        if (idx_it != output.index.end()) {
            output.columns[idx_it->second].validity =
                Nullness::fresh(std::move(output_validity[f]));
        }
    }

    // Tasks already describe the final group-major order, so walk their
    // contiguous output runs rather than reconstructing original row indices.
    // This is also what preserves categorical dictionary insertion order.
    for (std::size_t f = 0; f < written_field_names.size(); ++f) {
        if (!variable_output[f]) {
            continue;
        }
        const bool has_validity = std::ranges::any_of(variable_pieces, [&](const auto& piece) {
            return piece.fields[f]->validity.has_value();
        });
        if (std::holds_alternative<Column<std::string>>(*variable_pieces[0].fields[f]->column)) {
            std::size_t total_chars = 0;
            for (std::size_t task = 0; task < tasks.size(); ++task) {
                const auto& source =
                    std::get<Column<std::string>>(*variable_pieces[task].fields[f]->column);
                // From the halo, not from zero: the leading rows of this
                // sub-result belong to the preceding piece, which emits them.
                for (std::size_t local = tasks[task].halo; local < source.size(); ++local) {
                    const std::size_t count =
                        source.offsets_data()[local + 1] - source.offsets_data()[local];
                    if (count > std::numeric_limits<std::uint32_t>::max() - total_chars) {
                        return std::unexpected("window + by: string output exceeds uint32 offsets");
                    }
                    total_chars += count;
                }
            }
            Column<std::string> result;
            result.resize_for_gather(rows, total_chars);
            auto* offsets = result.offsets_data();
            char* chars = result.chars_data();
            offsets[0] = 0;
            std::uint32_t cursor = 0;
            std::size_t row = 0;
            std::optional<ValidityBitmap> validity;
            if (has_validity) {
                validity = ValidityBitmap(rows, true);
            }
            for (std::size_t task = 0; task < tasks.size(); ++task) {
                const auto& entry = *variable_pieces[task].fields[f];
                const auto& source = std::get<Column<std::string>>(*entry.column);
                for (std::size_t local = tasks[task].halo; local < source.size(); ++local, ++row) {
                    const auto begin = source.offsets_data()[local];
                    const auto end = source.offsets_data()[local + 1];
                    if (end != begin) {
                        std::memcpy(chars + cursor, source.chars_data() + begin, end - begin);
                    }
                    cursor += end - begin;
                    offsets[row + 1] = cursor;
                    if (validity.has_value() && entry.validity.has_value()) {
                        validity->set(row, (*entry.validity)[local]);
                    }
                }
            }
            if (validity.has_value()) {
                output.add_column(written_field_names[f], ColumnValue{std::move(result)},
                                  std::move(*validity));
            } else {
                output.add_column(written_field_names[f], ColumnValue{std::move(result)});
            }
            continue;
        }

        using CategoricalColumn = Column<Categorical>;
        using Code = CategoricalColumn::code_type;
        constexpr Code kUnmapped = -1;
        CategoricalColumn result;
        result.reserve(rows);
        std::vector<std::vector<Code>> remaps(tasks.size());
        for (std::size_t task = 0; task < tasks.size(); ++task) {
            const auto& source =
                std::get<CategoricalColumn>(*variable_pieces[task].fields[f]->column);
            remaps[task].assign(source.dictionary_size(), kUnmapped);
        }
        std::optional<ValidityBitmap> validity;
        if (has_validity) {
            validity = ValidityBitmap(rows, true);
        }
        std::size_t row = 0;
        for (std::size_t task = 0; task < tasks.size(); ++task) {
            const auto& entry = *variable_pieces[task].fields[f];
            const auto& source = std::get<CategoricalColumn>(*entry.column);
            auto& remap = remaps[task];
            for (std::size_t local = tasks[task].halo; local < source.size(); ++local, ++row) {
                const Code input_code = source.code_at(local);
                if (input_code >= 0 && static_cast<std::size_t>(input_code) < remap.size() &&
                    remap[static_cast<std::size_t>(input_code)] != kUnmapped) {
                    result.push_code(remap[static_cast<std::size_t>(input_code)]);
                } else {
                    result.push_back(source[local]);
                    if (input_code >= 0 && static_cast<std::size_t>(input_code) < remap.size()) {
                        remap[static_cast<std::size_t>(input_code)] =
                            result.code_at(result.size() - 1);
                    }
                }
                if (validity.has_value() && entry.validity.has_value()) {
                    validity->set(row, (*entry.validity)[local]);
                }
            }
        }
        if (validity.has_value()) {
            output.add_column(written_field_names[f], ColumnValue{std::move(result)},
                              std::move(*validity));
        } else {
            output.add_column(written_field_names[f], ColumnValue{std::move(result)});
        }
    }

    // State what the rows actually are: one contiguous run per group, in the
    // order the groups first appear, each time-ascending. The permuting branch
    // claims no sort order for that (the groups are not sorted by key);
    // skipping the permutation means the input was ALREADY group-major and
    // its rows did not move, so its own ordering stands.
    //
    // The grouping claim matters for the same reason: an unpartitioned lag/lead
    // downstream would read across a run boundary. It holds whether or not the
    // permutation ran. The condition is the group count -- a single group has no
    // boundary to read across, and claiming a grouping there would reject a
    // correct unpartitioned lead.
    //
    // Both land through `apply_table_properties`, which sets `grouped_by` before
    // `normalize_time_index` consults it, so the ordering asserted here survives
    // instead of being rewritten to "time index ascending" (false for
    // group-major rows).
    // The fate applies the overwrite rule, exactly as the ungrouped update
    // does: a field that rewrites a column's values leaves it present but no
    // longer a valid key, so any ordering naming it is void. `Preserve` is the
    // ROW story (an update adds no rows, removes none, moves none); the column
    // story is the fate's, and stating only the first would let a stale key
    // survive its own overwrite.
    apply_table_properties(
        output, TableProperties::derive(
                    TableProperties::recovered(slice_source.ordering(), output.time_index(),
                                               std::move(grouping),
                                               slice_source.properties().ordering_basis()),
                    [&](const std::string& name) -> KeyFate {
                        const bool overwritten = std::ranges::any_of(
                            fields, [&](const ir::FieldSpec& f) { return f.alias == name; });
                        return overwritten ? KeyFate::overwritten() : KeyFate::kept(name);
                    },
                    RowTransform::Preserve));
    return output;
}

namespace {

/// Evaluate one update field across worker threads, or serially when that is
/// not worthwhile or not safe.
///
/// This is where a 1:1 operator wants its parallelism, rather than in a
/// morsel pipeline. `update_table` builds its output by *moving* the input
/// (`Table output = std::move(input)`), so a passthrough column costs nothing —
/// which means an pipeline's per-morsel gather and its merge concat are not "one
/// copy too many" for this shape, they are pure overhead invented by
/// morselization. Splitting only the field computation leaves the zero-copy
/// passthrough intact and adds one copy of the computed column, instead of two
/// copies of the entire table.
///
/// Declines, falling back to a single whole-range evaluation, when:
///   - parallelism is off, the table is small, or the pool has one thread;
///   - the expression is not `is_range_native_expr` — evaluating it per range
///     would re-read the whole table per range (see that function);
///   - the result is neither fixed-width nor a String. Categorical results
///     still need their per-piece dictionaries merged, and a wrong merge is
///     silent.
/// Whether `expr` calls `lag` or `lead` anywhere inside arithmetic.
auto has_shift_call(const ir::Expr& expr) -> bool {
    if (const auto* binary = std::get_if<ir::BinaryExpr>(&expr.node)) {
        return has_shift_call(*binary->left) || has_shift_call(*binary->right);
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        return call->callee == "lag" || call->callee == "lead" ||
               std::ranges::any_of(call->args,
                                   [](const auto& arg) { return has_shift_call(*arg); });
    }
    return false;
}

auto evaluate_field_maybe_parallel(const ir::Expr& expr, const Table& table,
                                   const ColumnEvalCtx& ctx, const ExecutionContext& exec,
                                   bool carry_poison = false)
    -> std::expected<ComputedColumn, std::string> {
    const std::size_t rows = table.rows();
    if (carry_poison) {
        // Its poison stays in the table, so it takes the one route that
        // returns poison uncollected. Only a field holding a `panic` is
        // marked, and that is never a hot path.
        return evaluate_field_carrying(expr, table, RowRange::whole(rows), ctx);
    }
    if (input_poison(expr, table, RowRange::whole(rows)) != nullptr) {
        // Unmarked, yet it reads poison: the direct kernels below would drop
        // it, so the field evaluator collects it instead.
        return evaluate_field(expr, table, RowRange::whole(rows), ctx);
    }
    const PredicateInput direct_input(table);
    // `table` is the whole input, so a numeric tree may read a row's
    // neighbours here: `x - lag(x, 1)` reads x[r - 1] in place instead of first
    // materializing the lagged column. Serially too, so one core gains it --
    // except a bare `lag(x, k)`, which is a plain copy: the lag kernel's single
    // memcpy beat the tree's block copies 7.2 vs 11.2 ms at 16M rows.
    const auto* bare = std::get_if<ir::CallExpr>(&expr.node);
    const bool bare_shift = bare != nullptr && (bare->callee == "lag" || bare->callee == "lead");
    const auto whole = [&] -> std::expected<ComputedColumn, std::string> {
        if (!bare_shift && has_shift_call(expr)) {
            if (const auto plan = kernel::try_plan_direct_numeric_tree(
                    expr, direct_input, ctx.scalars, kernel::ShiftedReads::Allow);
                plan.has_value()) {
                ColumnValue values;
                kernel::NumericOutputSpan window;
                if (plan->type == ExprType::Int) {
                    Column<std::int64_t> out;
                    out.resize_for_overwrite(rows);
                    values = std::move(out);
                    window.ints = std::get<Column<std::int64_t>>(values).data();
                } else {
                    Column<double> out;
                    out.resize_for_overwrite(rows);
                    values = std::move(out);
                    window.doubles = std::get<Column<double>>(values).data();
                }
                bool zero_divisor = false;
                if (kernel::write_direct_numeric_tree_range(*plan, RowRange::whole(rows), window,
                                                            &zero_divisor)) {
                    return ComputedColumn{.column = std::move(values),
                                          .validity = Nullness::fresh(collect_expr_validity(
                                              expr, direct_input, RowRange::whole(rows),
                                              ctx.scalars, {.remainder = zero_divisor}))};
                }
            }
        }
        return evaluate_field(expr, table, RowRange::whole(rows), ctx);
    };
    // The categorical arm is planned before the size gates because the
    // whole-range route below needs the same output dictionary the split route
    // would build, and building that twice is the one part of planning that is
    // not free. The other arms are planned only if this field is actually going
    // to be split.
    kernel::DirectFieldRoute route;
    route.categorical = kernel::try_plan_direct_categorical_field(expr, direct_input, ctx.scalars);
    const auto whole_categorical = [&] -> std::expected<ComputedColumn, std::string> {
        if (!route.categorical.has_value()) {
            return whole();
        }
        Column<Categorical>::codes_storage codes(rows, 0);
        auto validity = kernel::write_direct_categorical_field_range(
            *route.categorical, direct_input, RowRange::whole(rows), ctx.scalars,
            {.codes = codes.data(), .begin = 0, .count = rows});
        if (!validity.has_value()) {
            return std::unexpected(std::move(validity.error()));
        }
        Column<Categorical> categorical(route.categorical->dictionary, route.categorical->index,
                                        std::move(codes));
        return ComputedColumn{.column = ColumnValue{std::move(categorical)},
                              .validity = Nullness::fresh(std::move(*validity))};
    };

    // Nesting: the pipeline's fused FilterUpdateProject operator calls
    // update_table from a worker thread, so this can be reached on one. A
    // nested submit is safe (a waiting worker runs queued tasks), but the
    // morsel is already one worker's share of the table — splitting it again
    // would only add dispatch and merge overhead.
    if (on_worker_pool_thread()) {
        return whole_categorical();
    }
    if (!exec.can_fan_out() || rows < exec.parallel_min_rows) {
        return whole_categorical();
    }
    auto inferred = infer_expr_type(expr, table, ctx.scalars, ctx.externs);
    if (!inferred.has_value()) {
        return whole();
    }
    if (!route.categorical.has_value()) {
        route =
            kernel::plan_direct_field(expr, direct_input, ctx.scalars, kernel::ShiftedReads::Allow);
    }
    // The fallback below evaluates one range at a time, so an expression that
    // is not range-native would re-read the whole table per range; and a result
    // this splitter cannot pre-size a destination for has no window to write.
    // An elementwise column function splits too: one call per range.
    const bool column_call = !is_range_native_expr(expr) && !route.has_plan() &&
                             is_splittable_column_call(expr, ctx.externs);
    if ((!is_range_native_expr(expr) && !route.has_plan() && !column_call) ||
        (inferred.value() != ExprType::Int && inferred.value() != ExprType::Double &&
         inferred.value() != ExprType::Bool &&
         (inferred.value() != ExprType::Categorical || !route.categorical.has_value()) &&
         inferred.value() != ExprType::String) ||
        (inferred.value() == ExprType::Bool && !route.predicate.has_value())) {
        return whole();
    }

    // Everything the direct vocabulary does not cover: the compiled numeric
    // writer first, then the general evaluator with a copy into the window.
    // This is the one part of a split field that needs the Table itself, which
    // is why it is the caller's to supply.
    std::atomic<bool> direct_numeric_writer{false};
    const kernel::DirectFieldRangeWriter fallback = [&](RowRange range,
                                                        kernel::NumericOutputSpan window)
        -> std::expected<std::optional<ValidityBitmap>, std::string> {
        if (try_write_compiled_numeric_update_expr(expr, table, range, inferred.value(),
                                                   ctx.scalars, window.ints, window.doubles)) {
            direct_numeric_writer.store(true, std::memory_order_relaxed);
            return collect_expr_validity(expr, PredicateInput(table), range, ctx.scalars);
        }
        auto piece = evaluate_field(expr, table, range, ctx);
        if (!piece.has_value()) {
            return std::unexpected(std::move(piece.error()));
        }
        // `infer_expr_type` chose the destination, so a morsel of another type
        // means the two disagree. Report it rather than throwing out of a
        // worker.
        const void* src = nullptr;
        if (window.ints != nullptr) {
            if (const auto* ints = std::get_if<Column<std::int64_t>>(&piece->column)) {
                src = ints->data();
            }
        } else if (const auto* doubles = std::get_if<Column<double>>(&piece->column)) {
            src = doubles->data();
        }
        if (src == nullptr) {
            return std::unexpected(
                std::string("evaluate_field_maybe_parallel: morsel column type does not match "
                            "the inferred result type"));
        }
        void* at = window.ints != nullptr ? static_cast<void*>(window.ints)
                                          : static_cast<void*>(window.doubles);
        std::memcpy(at, src, range.count * sizeof(std::int64_t));
        return std::move(piece->validity);
    };

    // Text has no window to write before its size is known, so a range is
    // evaluated on its own and copied into place.
    const kernel::TextRangeEvaluator text_fallback = [&](RowRange range) {
        return evaluate_field(expr, table, range, ctx);
    };
    const bool computed_text = inferred.value() == ExprType::String && !route.has_plan();

    // A column function pays a fixed cost per call (for a Python UDF, work under
    // the GIL that no other call can overlap), so it gets two ranges per worker,
    // the fewest that still balance load, not cache-sized morsels. An explicit
    // grain (IBEX_MORSEL_ROWS) is still used as given.
    ExecutionContext call_exec = exec;
    if (column_call && call_exec.parallel_grain == 0) {
        const std::size_t threads =
            std::max<std::size_t>(std::min(exec.compute_budget(), process_worker_pool().size()), 1);
        call_exec.parallel_grain =
            std::max<std::size_t>((rows + (2 * threads) - 1) / (2 * threads), 1);
    }
    auto windows = kernel::evaluate_field_windows(
        expr, route, direct_input, inferred.value(), ctx.scalars, call_exec, &fallback,
        &direct_numeric_writer, computed_text ? &text_fallback : nullptr);
    if (!windows.has_value()) {
        return std::unexpected(std::move(windows.error()));
    }
    if (!windows->has_value()) {
        return whole_categorical();  // the split was declined, not attempted
    }
    return std::move(**windows);
}

}  // namespace

auto update_table(Table input, const std::vector<ir::FieldSpec>& fields,
                  const ScalarRegistry* scalars, const ExternRegistry* externs,
                  const ExecutionContext& exec) -> std::expected<Table, std::string> {
    if (!exec.operator_grain_policy.valid()) {
        return std::unexpected(
            "operator grain policy requires positive grains and an ordered map band");
    }
    if (collects_first(fields)) {
        return run_collecting_first(
            std::move(input), fields, [&](Table table, const std::vector<ir::FieldSpec>& segment) {
                return update_table(std::move(table), segment, scalars, externs, exec);
            });
    }

    Table output = std::move(input);
    if (output.time_index().has_value()) {
        if (auto ok = check_row_order(output, fields); !ok) {
            return std::unexpected(ok.error());
        }
        for (const auto& field : fields) {
            if (field.alias == *output.time_index()) {
                return std::unexpected("cannot update time index column: " + field.alias);
            }
        }
    }
    // Placement first (`place_update`): what a field reads of other rows
    // becomes stages of their own, whether or not the field carries poison,
    // and the kernels below run what that leaves.
    std::vector<std::string> hidden;
    std::vector<ir::FieldSpec> staged;
    const bool placing = std::ranges::any_of(fields, [](const ir::FieldSpec& field) {
        return !ir::evaluation_needs(field.expr).row_local();
    });
    if (placing) {
        auto placed = place_update(ir::UpdateNode(ir::NodeId{0}, fields), false, scalars, externs);
        staged = std::move(placed.fields);
        hidden = std::move(placed.hidden);
    }
    const auto& placed_fields = placing ? staged : fields;
    // An aggregate without `by` reads every row as one group (SPEC.md 7.5)
    // and is broadcast to each, as a grouped update's is to its group's rows.
    if (std::ranges::any_of(placed_fields, [](const ir::FieldSpec& field) {
            return ir::evaluation_needs(field.expr).group;
        })) {
        std::expected<Table, std::string> grouped;
        if (std::ranges::any_of(placed_fields,
                                [](const ir::FieldSpec& field) { return field.carry_poison; })) {
            ir::UpdateNode update(ir::NodeId{0}, placed_fields);
            update.set_carry_poison(true);
            grouped =
                grouped_update_carrying_poison(std::move(output), update, scalars, externs, exec);
        } else {
            const auto scope = ExecutionScope::whole(output.rows());
            grouped = grouped_update_table_with_plan(std::move(output), placed_fields, {},
                                                     scope.plan(), scalars, externs, exec);
        }
        if (!grouped.has_value() || hidden.empty()) {
            return grouped;
        }
        return drop_hidden_columns(*grouped, hidden);
    }
    const std::size_t rows = output.rows();
    for (const auto& field : placed_fields) {
        if (const auto* rank = std::get_if<ir::RankExpr>(&field.expr.node)) {
            auto res = evaluate_rank_column(output, *rank, {}, exec);
            if (!res) {
                return std::unexpected(res.error());
            }
            add_computed_column(output, field.alias, std::move(*res));
            continue;
        }
        if (const auto* col_ref = std::get_if<ir::ColumnRef>(&field.expr.node)) {
            const auto* entry = col_ref->lexical ? nullptr : output.find_entry(col_ref->name);
            if (entry != nullptr) {
                // `alias = other_column` renames rather than computes, so the
                // two names can share one buffer under the copy-on-write
                // invariant. Deep-copying here moved 26MB per renamed key
                // column on a q03-shaped scan — the join-key alignment idiom
                // (`select { o_orderkey = l_orderkey }`) hits this on nearly
                // every query.
                output.add_column_from(field.alias, *entry);
                continue;
            }
            if (scalars != nullptr) {
                if (const auto it = scalars->find(col_ref->name); it != scalars->end()) {
                    if (const auto* null = std::get_if<NullScalar>(&it->second)) {
                        // An all-null column of the binding's type.
                        auto [column, validity] = null_column(*null, rows);
                        output.add_column(field.alias, std::move(column), std::move(validity));
                        continue;
                    }
                    output.add_column(field.alias, broadcast_scalar_column(it->second, rows));
                    continue;
                }
            }
            return std::unexpected("unknown column '" + col_ref->name + "'");
        }
        // Everything else — whole-column builtins, vectorized validity-aware
        // fields, the numeric fast path, the per-row loop — goes through the
        // shared field evaluator. No enclosing `window` clause here, so
        // ctx.window stays empty (only a per-call window arg can supply a
        // rolling span).
        auto col = evaluate_field_maybe_parallel(
            field.expr, output,
            ColumnEvalCtx{
                .scalars = scalars, .externs = externs, .window = std::nullopt, .exec = &exec},
            exec, field.carry_poison);
        if (!col) {
            return std::unexpected(col.error());
        }
        add_computed_column(output, field.alias, std::move(*col));
    }
    if (!hidden.empty()) {
        auto dropped = drop_hidden_columns(output, hidden);
        if (!dropped) {
            return std::unexpected(std::move(dropped.error()));
        }
        output = std::move(*dropped);
    }
    // A field that writes a sort key's values in place invalidates it as a key
    // even though the column stays present (the overwrite rule); the time index
    // cannot be updated (rejected above), so it always survives. The column loop
    // never touches the metadata fields, so `output` still carries the input's.
    apply_table_properties(
        output, TableProperties::derive(
                    table_properties_of(output),
                    [&](const std::string& name) -> KeyFate {
                        const bool overwritten = std::ranges::any_of(
                            fields, [&](const ir::FieldSpec& f) { return f.alias == name; });
                        return overwritten ? KeyFate::overwritten() : KeyFate::kept(name);
                    },
                    RowTransform::Preserve));
    return output;
}

namespace {

struct GuardedWriteTarget {
    std::optional<std::size_t> existing;
};

/// Guarded writes retain the physical representation of their target: unmatched
/// rows still come from that target.  Strings are the language-level value type
/// of a categorical expression, so encode them before the representation check
/// when they are being written into an existing categorical column.
auto preserve_categorical_target(const ColumnEntry* target, std::shared_ptr<ColumnValue> values)
    -> std::shared_ptr<ColumnValue> {
    if (target == nullptr || !std::holds_alternative<Column<Categorical>>(*target->column) ||
        !std::holds_alternative<Column<std::string>>(*values)) {
        return values;
    }

    const auto& strings = std::get<Column<std::string>>(*values);
    Column<Categorical> categorical;
    categorical.reserve(strings.size());
    for (const auto string : strings) {
        categorical.push_back(string);
    }
    return std::make_shared<ColumnValue>(std::move(categorical));
}

/// The one numeric representation change permitted by a guarded write is the
/// standard Int-to-Double promotion. It gives the matched floating values and
/// untouched integer values the same representation as a mixed numeric CASE.
auto promote_integer_target(const std::shared_ptr<ColumnValue>& target,
                            const std::shared_ptr<ColumnValue>& values)
    -> std::shared_ptr<ColumnValue> {
    if (target == nullptr || !std::holds_alternative<Column<std::int64_t>>(*target) ||
        !std::holds_alternative<Column<double>>(*values)) {
        return target;
    }

    const auto& integers = std::get<Column<std::int64_t>>(*target);
    Column<double> widened;
    widened.resize_for_overwrite(integers.size());
    for (std::size_t row = 0; row < integers.size(); ++row) {
        widened[row] = static_cast<double>(integers[row]);
    }
    return std::make_shared<ColumnValue>(std::move(widened));
}

auto is_guarded_numeric_promotion(const ColumnValue& target, const ColumnValue& values) -> bool {
    return std::holds_alternative<Column<std::int64_t>>(target) &&
           std::holds_alternative<Column<double>>(values);
}

/// Validate the stable side of a guarded write before its variant-specific
/// scatter starts. A guarded update interleaves new values with old ones, so an
/// existing target cannot change representation except for the standard
/// Int-to-Double promotion above. This also keeps the time-index write
/// prohibition at the one point guarded fields land.
auto prepare_guarded_write(const Table& output, const std::string& alias, const ColumnValue& values)
    -> std::expected<GuardedWriteTarget, std::string> {
    if (output.time_index().has_value() && alias == *output.time_index()) {
        return std::unexpected("cannot update time index column: " + alias);
    }
    if (const auto it = output.index.find(alias); it != output.index.end()) {
        if (output.columns[it->second].column->index() != values.index() &&
            !is_guarded_numeric_promotion(*output.columns[it->second].column, values)) {
            return std::unexpected("guarded update cannot change the type of existing column '" +
                                   alias + "'");
        }
        return GuardedWriteTarget{.existing = it->second};
    }
    return GuardedWriteTarget{};
}

/// Bring the old and new values of a guarded Decimal field to one type, the
/// narrowest holding both, as the `case { guard => new, else => old }` it stands
/// for does: raw units are only comparable at one scale. Other types, and a
/// column the update creates, are left alone.
auto align_decimal_target(std::shared_ptr<ColumnValue>& old_values,
                          std::shared_ptr<ColumnValue>& new_values)
    -> std::expected<void, std::string> {
    const auto* before =
        old_values != nullptr ? std::get_if<Column<Decimal>>(old_values.get()) : nullptr;
    const auto* after = std::get_if<Column<Decimal>>(new_values.get());
    if (before == nullptr || after == nullptr ||
        decimal_type_of(*before) == decimal_type_of(*after)) {
        return {};
    }
    const DecimalType unified =
        decimal::union_type(decimal_type_of(*before), decimal_type_of(*after));
    const auto align = [&](std::shared_ptr<ColumnValue>& values,
                           const Column<Decimal>& source) -> std::expected<void, std::string> {
        const DecimalType type = decimal_type_of(source);
        if (type == unified) {
            return {};
        }
        Column<Decimal> out = make_decimal_column(unified);
        out.reserve(source.size());
        for (const Decimal value : source) {
            Int128 units = 0;
            if (!decimal::rescale(value.units, type.scale, unified.scale, units) ||
                !decimal::fits(units, unified.precision)) {
                return std::unexpected("guarded update: " + decimal_overflow(unified));
            }
            out.push_back(Decimal{units});
        }
        values = std::make_shared<ColumnValue>(std::move(out));
        return {};
    };
    if (auto aligned = align(old_values, *before); !aligned) {
        return aligned;
    }
    return align(new_values, *after);
}

/// The sole metadata landing point for a guarded field. Its target was checked
/// before the representation-specific merge, which guarantees that the mixed
/// old/new column is type-stable when it reaches this writer.
auto write_guarded_update(Table& output, const std::string& alias, GuardedWriteTarget target,
                          ColumnValue values, std::optional<ValidityBitmap> validity) -> void {
    if (target.existing.has_value()) {
        output.replace_column(*target.existing, std::move(values), std::move(validity));
    } else if (validity.has_value()) {
        output.add_column(alias, std::move(values), std::move(*validity));
    } else {
        output.add_column(alias, std::move(values));
    }
    apply_table_properties(output, TableProperties::derive(
                                       table_properties_of(output),
                                       [&](const std::string& name) -> KeyFate {
                                           return name == alias ? KeyFate::overwritten()
                                                                : KeyFate::kept(name);
                                       },
                                       RowTransform::Preserve));
}

/// True when evaluating `expr` on rows the guard does not select has no effect
/// anyone can observe, so a guarded field may be computed for every row and
/// then selected, like `when/then/otherwise`: Float64 column references,
/// numeric literals and arithmetic. Float64 arithmetic cannot fail, warn or
/// draw randomness, and `/` and `%` on integer literals are total. Anything
/// else (a call, a lexical scalar, an Int64 or Decimal column, which can
/// overflow) keeps the matched-rows-only evaluation SPEC.md promises.
auto is_speculation_safe(const ir::Expr& expr, const Table& table) -> bool {
    if (const auto* ref = std::get_if<ir::ColumnRef>(&expr.node)) {
        const auto* column = ref->lexical ? nullptr : table.find(ref->name);
        return column != nullptr && std::holds_alternative<Column<double>>(*column);
    }
    if (const auto* lit = std::get_if<ir::Literal>(&expr.node)) {
        return std::holds_alternative<double>(lit->value) ||
               std::holds_alternative<std::int64_t>(lit->value);
    }
    if (const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node)) {
        return is_speculation_safe(*bin->left, table) && is_speculation_safe(*bin->right, table);
    }
    return false;
}

}  // namespace

namespace {

/// The fused path of `apply_guarded_update` for `where x <op> c update { y =
/// v }` with x, y null-free columns of one type (Float64, or Int64 with Int64
/// literals); nullopt when the update has any other shape.
auto try_fused_literal_guard(const Table& input, const ir::UpdateNode& update,
                             const ExecutionContext& exec, bool parallel) -> std::optional<Table> {
    // With one worker the mask path (a vectorised compare into bytes, then a
    // byte select) measured faster than this fused loop: 4.2 vs 4.9 ms at 4M
    // rows. Split across workers the fused loop wins (2.7 -> 1.2 ms at 8).
    if (!parallel || update.fields().size() != 1) {
        return std::nullopt;
    }
    const auto& field = update.fields().front();
    const auto* value = std::get_if<ir::Literal>(&field.expr.node);
    if (value == nullptr) {
        return std::nullopt;
    }
    // `where is_null(y) update { y = v }` is fill_null: every null of y
    // becomes v and y has no nulls left. Read a validity word at a time.
    if (const auto* null_test = std::get_if<ir::IsNullExpr>(&update.guard()->node);
        null_test != nullptr && !null_test->negated) {
        const auto* ref = ir::as_column_ref(*null_test->operand);
        const auto* entry = ref != nullptr && !ref->lexical && ref->name == field.alias
                                ? input.find_entry(ref->name)
                                : nullptr;
        if (entry == nullptr || !entry->validity.has_value() || entry->validity->is_external() ||
            (input.time_index().has_value() && field.alias == *input.time_index())) {
            return std::nullopt;
        }
        const auto fill = [&]<typename T>(T v) -> std::optional<Table> {
            const auto old = value_reader(std::get<Column<T>>(*entry->column));
            const std::uint64_t* words = entry->validity->words_data();
            const std::size_t n = input.rows();
            Column<T> out;
            out.resize_for_overwrite(n);
            T* dst = out.data();
            for_row_ranges(&exec, n, [&](std::size_t b, std::size_t e) {
                for (std::size_t i = b; i < e; ++i) {
                    const bool valid = ((words[i / 64] >> (i % 64)) & 1U) != 0U;
                    dst[i] = valid ? old[i] : v;
                }
            });
            Table output = input;
            ColumnValue values{std::move(out)};
            auto landing = prepare_guarded_write(output, field.alias, values);
            if (!landing.has_value()) {
                return std::nullopt;
            }
            write_guarded_update(output, field.alias, *landing, std::move(values), std::nullopt);
            return output;
        };
        if (std::holds_alternative<Column<double>>(*entry->column)) {
            if (const auto* d = std::get_if<double>(&value->value)) {
                return fill(*d);
            }
            if (const auto* i = std::get_if<std::int64_t>(&value->value)) {
                return fill(static_cast<double>(*i));
            }
        } else if (std::holds_alternative<Column<std::int64_t>>(*entry->column)) {
            if (const auto* i = std::get_if<std::int64_t>(&value->value)) {
                return fill(*i);
            }
        }
        return std::nullopt;
    }
    const auto* cmp = std::get_if<ir::CompareExpr>(&update.guard()->node);
    if (cmp == nullptr || cmp->float_comparison != ir::FloatComparison::IEEE) {
        return std::nullopt;
    }
    // Normalise to `column <op> literal`.
    const auto* ref = ir::as_column_ref(*cmp->left);
    const auto* bound = std::get_if<ir::Literal>(&cmp->right->node);
    ir::CompareOp op = cmp->op;
    if (ref == nullptr || bound == nullptr) {
        ref = ir::as_column_ref(*cmp->right);
        bound = std::get_if<ir::Literal>(&cmp->left->node);
        switch (op) {
            case ir::CompareOp::Lt:
                op = ir::CompareOp::Gt;
                break;
            case ir::CompareOp::Le:
                op = ir::CompareOp::Ge;
                break;
            case ir::CompareOp::Gt:
                op = ir::CompareOp::Lt;
                break;
            case ir::CompareOp::Ge:
                op = ir::CompareOp::Le;
                break;
            default:
                break;
        }
    }
    if (ref == nullptr || bound == nullptr || ref->lexical) {
        return std::nullopt;
    }
    const auto* guard = input.find_entry(ref->name);
    const auto* target = input.find_entry(field.alias);
    if (guard == nullptr || target == nullptr || guard->validity.has_value() ||
        target->validity.has_value() || guard->column->index() != target->column->index() ||
        (input.time_index().has_value() && field.alias == *input.time_index())) {
        return std::nullopt;
    }
    const auto run = [&]<typename T>(T c, T v) -> std::optional<Table> {
        const auto x = value_reader(std::get<Column<T>>(*guard->column));
        const auto old = value_reader(std::get<Column<T>>(*target->column));
        const std::size_t n = input.rows();
        Column<T> out;
        out.resize_for_overwrite(n);
        T* dst = out.data();
        const auto select = [&](auto pick) {
            for_row_ranges(&exec, n, [&](std::size_t b, std::size_t e) {
                for (std::size_t i = b; i < e; ++i) {
                    dst[i] = pick(x[i]) ? v : old[i];
                }
            });
        };
        switch (op) {
            case ir::CompareOp::Eq:
                select([c](T a) { return a == c; });
                break;
            case ir::CompareOp::Ne:
                select([c](T a) { return a != c; });
                break;
            case ir::CompareOp::Lt:
                select([c](T a) { return a < c; });
                break;
            case ir::CompareOp::Le:
                select([c](T a) { return a <= c; });
                break;
            case ir::CompareOp::Gt:
                select([c](T a) { return a > c; });
                break;
            case ir::CompareOp::Ge:
                select([c](T a) { return a >= c; });
                break;
            case ir::CompareOp::In:
                return std::nullopt;
        }
        Table output = input;
        ColumnValue values{std::move(out)};
        auto landing = prepare_guarded_write(output, field.alias, values);
        if (!landing.has_value()) {
            return std::nullopt;  // the general path reports it
        }
        write_guarded_update(output, field.alias, *landing, std::move(values), std::nullopt);
        return output;
    };
    const auto as_double = [](const ir::Literal& lit) -> std::optional<double> {
        if (const auto* d = std::get_if<double>(&lit.value)) {
            return *d;
        }
        if (const auto* i = std::get_if<std::int64_t>(&lit.value)) {
            return static_cast<double>(*i);
        }
        return std::nullopt;
    };
    if (std::holds_alternative<Column<double>>(*guard->column)) {
        const auto c = as_double(*bound);
        const auto v = as_double(*value);
        if (!c.has_value() || !v.has_value()) {
            return std::nullopt;
        }
        return run(*c, *v);
    }
    if (std::holds_alternative<Column<std::int64_t>>(*guard->column)) {
        const auto* c = std::get_if<std::int64_t>(&bound->value);
        const auto* v = std::get_if<std::int64_t>(&value->value);
        if (c == nullptr || v == nullptr) {
            return std::nullopt;
        }
        return run(*c, *v);
    }
    return std::nullopt;
}

}  // namespace

namespace {

auto guarded_update_is_parallel(const ExecutionContext& exec, std::size_t rows) -> bool {
    return exec.can_fan_out() && !on_worker_pool_thread() && rows >= exec.parallel_min_rows &&
           exec.compute_budget() >= 2 && process_worker_pool().size() >= 2;
}

/// The fused path of `apply_guarded_update` for Float64 fields the block tree
/// computes: `where g update { y = f, ... }` evaluated a block of rows at a
/// time, the guard for the block, then each value tree into its output, then
/// the rows the guard rejects put back to the old value (or 0 and null for a
/// new column), all while the block is in cache. No table-sized mask is built:
/// the mask path wrote one for every row, and its parallel form copied it
/// again, before the blend read it back.
///
/// `f` may read neighbouring rows (`lag(price, 1)`). That is only correct
/// because the tree runs over every row of the whole table, which is how the
/// general path evaluates a field it cannot restrict to the matching rows. A
/// field it can restrict must also be speculation-safe, so computing it on a
/// rejected row has no effect anyone can see.
auto try_fused_guarded_tree(const Table& input, const ir::UpdateNode& update,
                            const ScalarRegistry* scalars, const ExecutionContext& exec,
                            bool parallel) -> std::optional<std::expected<Table, std::string>> {
    const auto& fields = update.fields();
    if (fields.empty() || !is_range_native_expr(*update.guard())) {
        return std::nullopt;
    }
    // A lone literal has its own path, which copies the old column once.
    if (fields.size() == 1 && std::holds_alternative<ir::Literal>(fields.front().expr.node)) {
        return std::nullopt;
    }

    // Every field's tree reads the input as it was. That is what the general
    // path does for a field it restricts to the matched rows (they read one
    // snapshot, taken at the first such field), but a field it cannot restrict
    // reads the table as the fields before it left it. So a field may read a
    // column an earlier field writes only while every field so far is one the
    // general path restricts: then that snapshot is the input itself.
    struct FieldPlan {
        const ir::FieldSpec* field = nullptr;
        kernel::DirectNumericTreePlan plan;
        const double* old_data = nullptr;
        bool may_be_null = false;
        Column<double> out;
        ValidityBitmap valid;
        std::atomic<bool> saw_invalid{false};
    };
    const std::size_t n = input.rows();
    const PredicateInput source(input);
    std::vector<std::unique_ptr<FieldPlan>> plans;
    plans.reserve(fields.size());
    robin_hood::unordered_set<std::string> written;
    bool all_restricted = true;
    for (const auto& field : fields) {
        const bool restricted = ir::is_subset_evaluable_expr(field.expr);
        all_restricted = all_restricted && restricted;
        if (restricted && !is_speculation_safe(field.expr, input)) {
            return std::nullopt;
        }
        robin_hood::unordered_set<std::string> refs;
        ir::collect_expr_column_refs(field.expr, refs);
        for (const auto& name : refs) {
            const auto* entry = input.find_entry(name);
            if (entry == nullptr || entry->validity.has_value() ||
                (!all_restricted && written.contains(name))) {
                return std::nullopt;
            }
        }
        if (!written.insert(field.alias).second) {
            return std::nullopt;  // one alias written twice
        }
        const ColumnEntry* old_entry = input.find_entry(field.alias);
        if (old_entry != nullptr && (!std::holds_alternative<Column<double>>(*old_entry->column) ||
                                     old_entry->validity.has_value())) {
            return std::nullopt;
        }
        auto plan = kernel::try_plan_direct_numeric_tree(field.expr, source, scalars,
                                                         kernel::ShiftedReads::Allow);
        if (!plan.has_value() || plan->type != ExprType::Double) {
            return std::nullopt;
        }
        auto fp = std::make_unique<FieldPlan>();
        fp->field = &field;
        fp->plan = std::move(*plan);
        fp->old_data =
            old_entry != nullptr ? std::get<Column<double>>(*old_entry->column).data() : nullptr;
        // Nulls can only come from a new column's unmatched rows or the value's
        // own null rows (a shift's edge); otherwise no bitmap is built.
        fp->may_be_null = fp->old_data == nullptr || has_shift_call(field.expr);
        fp->out.resize_for_overwrite(n);
        fp->valid = ValidityBitmap(fp->may_be_null ? n : 0, true);
        plans.push_back(std::move(fp));
    }

    std::mutex error_mutex;
    std::optional<std::string> error;
    // The guard is computed a span at a time, so its mask stays in cache
    // instead of being written for the whole table and read back; within a
    // span each field's value tree and select run a block at a time, so the
    // block they write is still in L1 when the select reads it back. Both
    // sizes are multiples of 64, and ranges start on a 64-row boundary, so
    // every block owns whole validity words.
    constexpr std::size_t kSpan = 16384;
    constexpr std::size_t kBlock = 1024;
    constexpr std::size_t kBits = 64;
    const auto run_span = [&](std::size_t begin, std::size_t end) -> bool {
        // The guard is range-native (checked above): no extern call.
        auto mask = compute_mask(*update.guard(), input, scalars,
                                 RowRange{.begin = begin, .count = end - begin}, nullptr);
        if (!mask) {
            const std::scoped_lock lock(error_mutex);
            error = std::move(mask.error());
            return false;
        }
        // "Matched" is true and not null; fold the guard's nulls in only when
        // it has any, so the select below reads one byte per row.
        std::uint8_t* hits = mask->value.data();
        if (mask->valid.has_value()) {
            const std::uint8_t* hit_valid = mask->valid->data();
            for (std::size_t i = 0; i < end - begin; ++i) {
                hits[i] = static_cast<std::uint8_t>(hits[i] != 0 && hit_valid[i] != 0);
            }
        }
        for (const auto& fp : plans) {
            bool local_invalid = false;
            double* dst = fp->out.data();
            const double* old_data = fp->old_data;
            std::uint64_t* valid_words = fp->valid.words_data();
            for (std::size_t b = begin; b < end; b += kBlock) {
                const std::size_t len = std::min(kBlock, end - b);
                const RowRange block{.begin = b, .count = len};
                (void)kernel::write_direct_numeric_tree_range(fp->plan, block,
                                                              {.doubles = dst + b});
                const std::uint8_t* hit = hits + (b - begin);
                double* row = dst + b;
                if (old_data != nullptr) {
                    const double* old_row = old_data + b;
                    // Both sides loaded unconditionally, so the select is a
                    // vector blend; written as `hit ? row[i] : old_row[i]` it
                    // compiled to a per-row pointer pick and scalar load (36 vs
                    // 25 ms at one core).
                    for (std::size_t i = 0; i < len; ++i) {
                        const double fresh = row[i];
                        const double old = old_row[i];
                        row[i] = hit[i] != 0 ? fresh : old;
                    }
                } else {
                    for (std::size_t i = 0; i < len; ++i) {
                        row[i] = hit[i] != 0 ? row[i] : 0.0;
                    }
                }
                if (!fp->may_be_null) {
                    continue;
                }
                // Null rows of the value itself: a shift's edge.
                const auto value_valid =
                    collect_expr_validity(fp->field->expr, source, block, scalars);
                for (std::size_t w = 0; w * kBits < len; ++w) {
                    const std::size_t base = w * kBits;
                    const std::size_t count = std::min(kBits, len - base);
                    const std::uint64_t all =
                        count == kBits ? ~std::uint64_t{0} : ((std::uint64_t{1} << count) - 1);
                    std::uint64_t m = 0;
                    for (std::size_t k = 0; k < count; ++k) {
                        m |= static_cast<std::uint64_t>(hit[base + k] != 0) << k;
                    }
                    const std::uint64_t value_bits =
                        value_valid.has_value() ? value_valid->words_data()[w] & all : all;
                    const std::uint64_t old_bits = old_data != nullptr ? all : 0;
                    const std::uint64_t merged = ((m & value_bits) | (~m & old_bits)) & all;
                    valid_words[(b + base) / kBits] = merged;
                    local_invalid = local_invalid || merged != all;
                }
            }
            if (local_invalid) {
                fp->saw_invalid.store(true, std::memory_order_relaxed);
            }
        }
        return true;
    };
    for_row_ranges(parallel ? &exec : nullptr, n, [&](std::size_t begin, std::size_t end) {
        for (std::size_t span = begin; span < end; span += kSpan) {
            if (!run_span(span, std::min(end, span + kSpan))) {
                return;
            }
        }
    });
    if (error.has_value()) {
        return std::unexpected(std::move(*error));
    }
    Table output = input;
    for (const auto& fp : plans) {
        ColumnValue values{std::move(fp->out)};
        auto target = prepare_guarded_write(output, fp->field->alias, values);
        if (!target.has_value()) {
            return std::unexpected(std::move(target.error()));
        }
        write_guarded_update(output, fp->field->alias, *target, std::move(values),
                             fp->saw_invalid.load(std::memory_order_relaxed)
                                 ? std::optional<ValidityBitmap>{std::move(fp->valid)}
                                 : std::nullopt);
    }
    return output;
}

}  // namespace

/// Execute a guarded update `where <predicate> update { ... }`: rows matching
/// the predicate get the field assignments; non-matching rows keep their values
/// (a new column is null off-mask). Each field is evaluated where it is needed —
/// row-local (Scalar-only, `is_subset_evaluable_expr`) fields on just the
/// matching rows (gather/scatter); non-row-local fields (lag/rolling/rank/...)
/// over the full table, then selected by the mask. Both produce the same result;
/// row-locality only decides where the work happens.
namespace {

/// A carrying guarded update's poison over `field`'s written column
/// (`apply_guarded_update`): the field's own (`made`, numbered by `matched`
/// when it ran on the matched rows alone) on the rows the guard takes, the
/// guard's on the rows it leaves unknown, the old cell's on the rows it
/// rejects. A field that does not carry collects what reaches it.
auto lay_guarded_poison(Table& output, const ir::FieldSpec& field, const PoisonPtr& made,
                        const std::vector<std::size_t>* matched, const std::uint8_t* matched_bytes,
                        const PoisonPtr& guard_poison, const PoisonPtr& old_poison)
    -> std::expected<void, std::string> {
    std::vector<std::pair<PoisonRow, PanicSiteId>> rows;
    if (made != nullptr) {
        for (std::size_t i = 0; i < made->rows.size(); ++i) {
            const std::size_t row = matched != nullptr ? (*matched)[made->rows[i]] : made->rows[i];
            if (matched_bytes[row] != 0) {
                rows.emplace_back(static_cast<PoisonRow>(row), made->sites[i]);
            }
        }
    }
    if (guard_poison != nullptr) {
        for (std::size_t i = 0; i < guard_poison->rows.size(); ++i) {
            rows.emplace_back(guard_poison->rows[i], guard_poison->sites[i]);
        }
    }
    if (!field.carry_poison) {
        if (!rows.empty()) {
            std::ranges::sort(rows);
            return std::unexpected(operator_panic(rows.front().second));
        }
        return {};
    }
    if (old_poison != nullptr) {
        for (std::size_t i = 0; i < old_poison->rows.size(); ++i) {
            const PoisonRow row = old_poison->rows[i];
            const bool unknown = guard_poison != nullptr && guard_poison->site_of(row).has_value();
            if (matched_bytes[row] == 0 && !unknown) {
                rows.emplace_back(row, old_poison->sites[i]);
            }
        }
    }
    if (rows.empty()) {
        return {};
    }
    std::ranges::sort(rows);
    PoisonSet set;
    for (const auto& [row, site] : rows) {
        if (set.rows.empty() || set.rows.back() != row) {
            set.rows.push_back(row);
            set.sites.push_back(site);
        }
    }
    const auto entry = std::ranges::find_if(
        output.columns, [&](const ColumnEntry& e) { return e.name == field.alias; });
    if (entry == output.columns.end()) {
        return std::unexpected("guarded update: field '" + field.alias + "' missing");
    }
    auto& validity = entry->validity;
    if (!validity.has_value()) {
        validity.emplace(output.rows(), true);
    }
    for (const PoisonRow row : set.rows) {
        validity->set(row, false);
    }
    validity.poison = poison::make(std::move(set));
    return {};
}

}  // namespace

namespace {

/// `apply_guarded_update`, which runs it `optimistic` first when that may
/// pay: the guard by the plain mask (parallel), the fused paths open. A field
/// holding a `panic` still evaluates carrying poison, so one that reaches it
/// comes back poisoned, not collected; the optimistic run then gives up (an
/// error) and the update runs again carrying poison.
auto apply_guarded_update_as(Table input, const ir::UpdateNode& update,
                             const ScalarRegistry* scalars, const ExternRegistry* externs,
                             const ExecutionContext& exec, bool optimistic)
    -> std::expected<Table, std::string> {
    if (!update.group_by().empty()) {
        return std::unexpected("guarded update (where ... update) does not support `by` yet");
    }
    if (!update.tuple_fields().empty()) {
        return std::unexpected(
            "guarded update (where ... update) does not support tuple-bound fields yet");
    }
    // A field that carries poison is `case { guard => value, else => old }`
    // (SPEC.md 2.7), still run on the rows the guard takes alone (SPEC.md
    // 5.3): the guard is computed with its poison, a row it takes is one
    // where it is true and not poisoned, each field runs on those rows by
    // the subset route below, and its poison is laid over its column with
    // the guard's poison where the guard is unknown and the old cell's where
    // it rejects the row. The fused paths and speculation, which cannot
    // carry poison, are skipped. Every other column, and the row state, is
    // the input's.
    const bool carrying =
        !optimistic && (!input.row_state.empty() ||
                        std::ranges::any_of(update.fields(), [](const ir::FieldSpec& field) {
                            return field.carry_poison;
                        }));
    const std::size_t n = input.rows();

    // Whether this update fans out. When it does not, every step below takes
    // the serial path it always took: evaluating a field on every row and
    // selecting pays only when the rows are split across workers.
    // The budget is checked before the pool, so a serial query never creates
    // the pool just to ask its size.
    const bool parallel = guarded_update_is_parallel(exec, n);

    // `where x <op> c update { y = v }` -- a column compared with a literal,
    // a literal assigned -- over null-free columns of one numeric type: no
    // mask at all, one select per row (`y = x <op> c ? v : y`). The mask path
    // computes, copies and reads a mask, then merges validity, in four passes.
    // NaN compares false, as in the mask, so it keeps the old value.
    if (!carrying) {
        if (auto fused = try_fused_literal_guard(input, update, exec, parallel);
            fused.has_value()) {
            return std::move(*fused);
        }
        if (auto fused = try_fused_guarded_tree(input, update, scalars, exec, parallel);
            fused.has_value()) {
            return std::move(*fused);
        }
    }

    // Mask: a row matches iff the predicate is true AND not null. The 3VL
    // validity is folded into the bytes: every consumer below asks the same
    // question — "true and not null?" — so answering it once turns each of
    // them into a single dense byte read instead of a byte read plus a
    // conditional bit probe, and lets the select loops vectorize. A guard the
    // evaluators can run by range is computed in parallel ranges.
    Mask whole_mask;
    ::ibex::detail::NoInitVector<std::uint8_t> range_mask;
    const std::uint8_t* matched_bytes = nullptr;
    PoisonPtr guard_poison;
    if (carrying) {
        const ColumnEvalCtx ctx{
            .scalars = scalars, .externs = externs, .window = std::nullopt, .exec = &exec};
        auto guard = evaluate_field_carrying(*update.guard(), input, RowRange::whole(n), ctx);
        if (!guard) {
            return std::unexpected(std::move(guard.error()));
        }
        const auto* truth = std::get_if<Column<bool>>(&guard->column);
        if (truth == nullptr) {
            return std::unexpected("guarded update: the `where` predicate must be Bool");
        }
        guard_poison = guard->validity.poison;
        range_mask.resize(n);
        for (std::size_t row = 0; row < n; ++row) {
            // A poisoned row is null in the guard, so it is not taken.
            range_mask[row] = static_cast<std::uint8_t>(
                (!guard->validity.has_value() || (*guard->validity)[row]) && (*truth)[row]);
        }
        matched_bytes = range_mask.data();
    } else if (parallel && is_range_native_expr(*update.guard())) {
        range_mask.resize(n);
        std::mutex error_mutex;
        std::optional<std::string> error;
        for_row_ranges(&exec, n, [&](std::size_t begin, std::size_t end) {
            auto mask = compute_mask(*update.guard(), input, scalars,
                                     RowRange{.begin = begin, .count = end - begin}, nullptr);
            if (!mask) {
                const std::scoped_lock lock(error_mutex);
                error = std::move(mask.error());
                return;
            }
            const std::uint8_t* values = mask->value.data();
            const std::uint8_t* valid = mask->valid.has_value() ? mask->valid->data() : nullptr;
            for (std::size_t i = 0; i < end - begin; ++i) {
                range_mask[begin + i] = static_cast<std::uint8_t>(
                    values[i] != 0 && (valid == nullptr || valid[i] != 0));
            }
        });
        if (error.has_value()) {
            return std::unexpected(std::move(*error));
        }
        matched_bytes = range_mask.data();
    } else {
        auto mask = compute_mask(*update.guard(), input, scalars, RowRange::whole(n), externs);
        if (!mask) {
            return std::unexpected(mask.error());
        }
        if (mask->valid.has_value()) {
            const std::uint8_t* mask_valid = mask->valid->data();
            std::uint8_t* bytes = mask->value.data();
            // n is captured by reference above, so a byte store may alias it;
            // a fresh local keeps the trip count in a register.
            const std::size_t rows = n;
            for (std::size_t i = 0; i < rows; ++i) {
                // `&`, not `&&`: a short-circuit makes the validity load
                // conditional, and the vectorizer's cost model then judges the
                // vector loop not worth it and keeps it scalar.
                bytes[i] = static_cast<std::uint8_t>((bytes[i] != 0) & (mask_valid[i] != 0));
            }
            mask->valid.reset();
        }
        // Only the folded bytes are kept. Moving the whole Mask out of the
        // expected also moved its (just reset) validity optional, which GCC
        // 13/14 at -O3 reports as maybe-uninitialized under -Werror.
        whole_mask.value = std::move(mask->value);
        matched_bytes = whole_mask.value.data();
    }

    // Common CASE-WHEN shape: replacing values in an existing, non-null,
    // fixed-width column with a literal. The general guarded-update path below
    // is deliberately able to evaluate arbitrary row-local expressions on a
    // gathered subset, but that is pure overhead for `where price > x update
    // { price = y }`: it builds an index, gathers every input column, broadcasts
    // the literal, deep-copies the old column, and scatters into another full
    // column. Copy the required output column once and apply the mask directly.
    // Restrict this to a single assignment so the snapshot semantics of a
    // multi-field guarded update remain unchanged.
    if (!carrying && update.fields().size() == 1) {
        const auto& field = update.fields().front();
        const auto* literal = std::get_if<ir::Literal>(&field.expr.node);
        const ColumnEntry* old_entry = input.find_entry(field.alias);
        if (literal != nullptr && old_entry != nullptr &&
            !std::holds_alternative<NullScalar>(literal->value)) {
            ColumnValue replacement =
                broadcast_scalar_column(scalar_from_literal(*literal), std::size_t{1});
            auto replacement_values = preserve_categorical_target(
                old_entry, std::make_shared<ColumnValue>(std::move(replacement)));
            auto old_values = promote_integer_target(old_entry->column, replacement_values);
            if (auto aligned = align_decimal_target(old_values, replacement_values); !aligned) {
                return std::unexpected(std::move(aligned.error()));
            }
            auto target = prepare_guarded_write(input, field.alias, *replacement_values);
            if (!target.has_value()) {
                return std::unexpected(std::move(target.error()));
            }

            using LiteralResult = std::pair<ColumnValue, std::optional<ValidityBitmap>>;
            const ValidityBitmap* old_validity =
                old_entry->validity.has_value() ? &*old_entry->validity : nullptr;
            auto result = std::visit(
                [&](const auto& old_col) -> std::optional<LiteralResult> {
                    using Col = std::decay_t<decltype(old_col)>;
                    if constexpr (std::is_same_v<Col, Column<std::string>> ||
                                  std::is_same_v<Col, Column<Categorical>>) {
                        // Flat strings cannot be overwritten in place, and a
                        // string literal is not dictionary-compatible with a
                        // categorical column. Keep their established path.
                        return std::nullopt;
                    } else {
                        const auto& scalar_col = std::get<Col>(*replacement_values);
                        const auto value = scalar_col[0];

                        Col out;
                        if constexpr (is_dense_column_v<Col>) {
                            // Select each output element from the guard in one
                            // pass. Copying the old column and then scattering
                            // the literal into it writes every element once and
                            // then rewrites the matched ones; this writes each
                            // exactly once, and because the guard is a dense
                            // byte array with no branch left in the body it
                            // vectorizes into a blend. Resolving the storage up
                            // front also drops the per-element re-test of
                            // whether the column holds adopted (Arrow) buffers,
                            // which cost more than the store it guarded.
                            using Value = Col::value_type;
                            if constexpr (::ibex::detail::overwrite_safe_v<Value>) {
                                out.resize_for_overwrite(n);
                            } else {
                                // The select below still writes every slot
                                // exactly once.
                                out.resize(n);
                            }
                            typename Col::value_type* dst = out.data();
                            const auto src = value_reader(old_col);
                            if (parallel) {
                                for_row_ranges(&exec, n,
                                               [dst, src, matched_bytes, value](std::size_t begin,
                                                                                std::size_t end) {
                                                   for (std::size_t i = begin; i < end; ++i) {
                                                       dst[i] =
                                                           matched_bytes[i] != 0 ? value : src[i];
                                                   }
                                               });
                            } else {
                                // Measured: the same loop run through the
                                // range helper's lambda is ~25% slower on one
                                // core than written out here. The trip count
                                // is a local because n is read through this
                                // lambda's closure, and an integer-width store
                                // may alias it.
                                const std::size_t rows = n;
                                for (std::size_t i = 0; i < rows; ++i) {
                                    dst[i] = matched_bytes[i] != 0 ? value : src[i];
                                }
                            }
                        } else {
                            // `Column<bool>` reaches here and is bit-packed, so
                            // it keeps copy-then-scatter through the indexed
                            // accessor.
                            out = old_col;
                            for (std::size_t i = 0; i < n; ++i) {
                                if (matched_bytes[i] != 0) {
                                    out[i] = value;
                                }
                            }
                        }

                        if (old_validity == nullptr) {
                            return LiteralResult{ColumnValue{std::move(out)}, std::nullopt};
                        }

                        // A nullable target still fits this shape: a non-null
                        // literal makes every matched row valid, and the rest
                        // keep the old value and the old validity bit —
                        // `where is_null(x) update { x = <lit> }` is a common
                        // idiom. Merge the two a word at a time rather than
                        // copying the old bitmap and setting a bit per matched
                        // row.
                        ValidityBitmap out_valid;
                        out_valid.resize(n);
                        bool any_invalid = false;
                        if (!old_validity->is_external()) {
                            // Ranges are 64-row aligned, so each owns whole words.
                            constexpr std::size_t kBits = 64;
                            const std::uint64_t* src = old_validity->words_data();
                            std::uint64_t* dst = out_valid.words_data();
                            std::atomic<bool> saw_invalid{false};
                            for_row_ranges(&exec, n, [&](std::size_t begin, std::size_t end) {
                                bool local_invalid = false;
                                for (std::size_t w = begin / kBits; w * kBits < end; ++w) {
                                    const std::size_t base = w * kBits;
                                    const std::size_t len = std::min(kBits, n - base);
                                    std::uint64_t bits = 0;
                                    for (std::size_t b = 0; b < len; ++b) {
                                        bits |=
                                            static_cast<std::uint64_t>(matched_bytes[base + b] != 0)
                                            << b;
                                    }
                                    const std::uint64_t all = len == kBits
                                                                  ? ~std::uint64_t{0}
                                                                  : ((std::uint64_t{1} << len) - 1);
                                    const std::uint64_t merged = (src[w] | bits) & all;
                                    dst[w] = merged;
                                    local_invalid = local_invalid || merged != all;
                                }
                                if (local_invalid) {
                                    saw_invalid.store(true, std::memory_order_relaxed);
                                }
                            });
                            any_invalid = saw_invalid.load(std::memory_order_relaxed);
                        } else {
                            // An adopted Arrow bitmap may sit at a bit offset
                            // and need not be word-aligned; read it bit by bit.
                            for (std::size_t i = 0; i < n; ++i) {
                                if (matched_bytes[i] != 0 || (*old_validity)[i]) {
                                    out_valid.set(i, true);
                                } else {
                                    any_invalid = true;
                                }
                            }
                        }
                        return LiteralResult{
                            ColumnValue{std::move(out)},
                            any_invalid ? std::optional<ValidityBitmap>{std::move(out_valid)}
                                        : std::nullopt};
                    }
                },
                *old_values);
            if (result.has_value()) {
                Table output = std::move(input);
                write_guarded_update(output, field.alias, *target,
                                     with_meta_of(std::move(result->first), *old_values),
                                     std::move(result->second));
                return output;
            }
        }
    }

    // The matched rows as indices, built the first time a field needs them:
    // the parallel blend below reads the mask bytes instead.
    std::vector<std::size_t> matched_idx;
    bool have_matched_idx = false;
    const auto need_matched_idx = [&] -> const std::vector<std::size_t>& {
        if (!have_matched_idx) {
            matched_idx.reserve(n / 8);
            for (std::size_t i = 0; i < n; ++i) {
                if (matched_bytes[i] != 0) {
                    matched_idx.push_back(i);
                }
            }
            have_matched_idx = true;
        }
        return matched_idx;
    };

    Table output = std::move(input);
    // The table as it stood when the first subset-evaluable field was reached:
    // every such field reads it, whether it runs on the matching rows (`sub`,
    // gathered from it) or speculatively on all of them.
    std::optional<Table> snapshot;
    std::optional<Table> sub;  // matching rows of `snapshot` (built lazily)
    robin_hood::unordered_set<std::string> subset_refs;
    for (const auto& field : update.fields()) {
        if (ir::is_subset_evaluable_expr(field.expr)) {
            ir::collect_expr_column_refs(field.expr, subset_refs);
        }
    }

    for (const auto& field : update.fields()) {
        // Retain the old column's shared storage rather than deep-copying it.
        // replace_column() reseats the output handle only after the result has
        // been built, so this remains a stable snapshot of the old values.
        const ColumnEntry* old_entry = output.find_entry(field.alias);
        std::shared_ptr<ColumnValue> old_col = old_entry != nullptr ? old_entry->column : nullptr;
        const ValidityBitmap* old_valid = old_entry != nullptr && old_entry->validity.has_value()
                                              ? &*old_entry->validity
                                              : nullptr;
        const PoisonPtr old_poison = old_entry != nullptr ? old_entry->validity.poison : nullptr;

        // Evaluate the field. Subset-evaluable fields run on the matching rows
        // only, unless they are speculation-safe, in which case they run on
        // every row of the same snapshot and are selected below; the rest run
        // over the full table.
        const bool subset_evaluable = ir::is_subset_evaluable_expr(field.expr);
        if (subset_evaluable && !snapshot.has_value()) {
            // A subset expression only needs the columns it references.
            // Avoid gathering unrelated payload columns (often the bulk
            // of a wide table) merely to evaluate one guarded assignment.
            Table subset_source;
            for (const auto& entry : output.columns) {
                if (subset_refs.contains(entry.name)) {
                    subset_source.add_column_from(entry.name, entry);
                }
            }
            if (subset_source.columns.empty()) {
                subset_source.logical_rows = n;
            }
            snapshot = std::move(subset_source);
        }
        const bool speculative =
            !carrying && parallel && subset_evaluable && is_speculation_safe(field.expr, *snapshot);
        const bool subset = subset_evaluable && !speculative;

        // Fused: plain Float64 arithmetic (speculation-safe, so it cannot fail
        // or warn on a row the guard rejects) over null-free columns, into a
        // Float64 target. The compiled numeric tree writes each block of rows
        // straight into the output, and the rows the guard rejects are put back
        // to the old value (or 0 and null for a new column) while the block is
        // in cache: one pass, where the subset path builds a row index, gathers,
        // evaluates, copies the old column and scatters.
        if (!carrying && subset_evaluable && is_speculation_safe(field.expr, *snapshot) &&
            std::ranges::none_of(snapshot->columns,
                                 [](const ColumnEntry& e) { return e.validity.has_value(); }) &&
            (old_col == nullptr ||
             (std::holds_alternative<Column<double>>(*old_col) && old_valid == nullptr))) {
            const PredicateInput source(*snapshot);
            const auto plan = kernel::try_plan_direct_numeric_tree(field.expr, source, scalars);
            if (plan.has_value() && plan->type == ExprType::Double) {
                Column<double> out;
                out.resize_for_overwrite(n);
                double* dst = out.data();
                const double* old_data =
                    old_col != nullptr ? std::get<Column<double>>(*old_col).data() : nullptr;
                ValidityBitmap valid(old_data == nullptr ? n : 0, true);
                std::uint64_t* valid_words = old_data == nullptr ? valid.words_data() : nullptr;
                std::atomic<bool> saw_invalid{false};
                constexpr std::size_t kBlock = 1024;
                constexpr std::size_t kBits = 64;
                for_row_ranges(
                    parallel ? &exec : nullptr, n, [&](std::size_t begin, std::size_t end) {
                        for (std::size_t b = begin; b < end; b += kBlock) {
                            const std::size_t len = std::min(kBlock, end - b);
                            (void)kernel::write_direct_numeric_tree_range(
                                *plan, RowRange{.begin = b, .count = len}, {.doubles = dst + b});
                            // An unconditional select, so it vectorizes into blends.
                            if (old_data != nullptr) {
                                for (std::size_t i = b; i < b + len; ++i) {
                                    dst[i] = matched_bytes[i] != 0 ? dst[i] : old_data[i];
                                }
                            } else {
                                for (std::size_t i = b; i < b + len; ++i) {
                                    dst[i] = matched_bytes[i] != 0 ? dst[i] : 0.0;
                                }
                            }
                        }
                        if (valid_words == nullptr) {
                            return;
                        }
                        bool local_invalid = false;
                        for (std::size_t w = begin / kBits; w * kBits < end; ++w) {
                            const std::size_t base = w * kBits;
                            const std::size_t len = std::min(kBits, n - base);
                            std::uint64_t m = 0;
                            for (std::size_t k = 0; k < len; ++k) {
                                m |= static_cast<std::uint64_t>(matched_bytes[base + k] != 0) << k;
                            }
                            const std::uint64_t all =
                                len == kBits ? ~std::uint64_t{0} : ((std::uint64_t{1} << len) - 1);
                            valid_words[w] = m;
                            local_invalid = local_invalid || m != all;
                        }
                        if (local_invalid) {
                            saw_invalid.store(true, std::memory_order_relaxed);
                        }
                    });
                ColumnValue fused{std::move(out)};
                auto target = prepare_guarded_write(output, field.alias, fused);
                if (!target.has_value()) {
                    return std::unexpected(std::move(target.error()));
                }
                write_guarded_update(output, field.alias, *target, std::move(fused),
                                     saw_invalid.load(std::memory_order_relaxed)
                                         ? std::optional<ValidityBitmap>{std::move(valid)}
                                         : std::nullopt);
                continue;
            }
        }

        std::shared_ptr<ColumnValue> new_vals;
        std::optional<ValidityBitmap> new_valid;
        PoisonPtr made;  // carrying: the field's poison, by its rows' positions
        {
            if (subset && !sub.has_value()) {
                if (snapshot->columns.empty()) {
                    Table empty;
                    empty.logical_rows = need_matched_idx().size();
                    sub = std::move(empty);
                } else {
                    sub = gather_rows(*snapshot, need_matched_idx());
                }
            }
            Table src_in = subset ? Table{*sub} : speculative ? Table{*snapshot} : Table{output};
            auto upd = update_table(std::move(src_in), {field}, scalars, externs, exec);
            if (!upd) {
                return std::unexpected(upd.error());
            }
            const ColumnEntry* e = upd->find_entry(field.alias);
            new_vals = e->column;
            if (carrying) {
                made = e->validity.poison;
            } else if (optimistic && e->validity.poisoned()) {
                return std::unexpected("guarded update: a field reached a panic");
            } else {
                e->validity.expect_unpoisoned();
            }
            new_valid = e->validity.validity();
        }

        new_vals = preserve_categorical_target(old_entry, std::move(new_vals));
        old_col = promote_integer_target(old_col, new_vals);
        if (auto aligned = align_decimal_target(old_col, new_vals); !aligned) {
            return std::unexpected(std::move(aligned.error()));
        }

        auto target = prepare_guarded_write(output, field.alias, *new_vals);
        if (!target.has_value()) {
            return std::unexpected(std::move(target.error()));
        }

        // Build the result column by pushing per row: matched -> new value
        // (subset values are aligned with matched_idx; full values indexed by i),
        // non-matched -> old value, or null for a new column.
        auto [result_col, result_valid] = std::visit(
            [&](const auto& src) -> std::pair<ColumnValue, std::optional<ValidityBitmap>> {
                using Col = std::decay_t<decltype(src)>;
                const Col* oldc = old_col != nullptr ? &std::get<Col>(*old_col) : nullptr;

                // Values computed for every row (a full-table or speculative
                // field) into a dense column: one select per row, in 64-aligned
                // ranges (parallel when the update is), which also makes the
                // validity writes word-disjoint. With one worker it still beats
                // indexing the matched rows: the values are already there.
                if constexpr (is_dense_column_v<Col>) {
                    if (!subset) {
                        using Value = Col::value_type;
                        Col out;
                        if constexpr (::ibex::detail::overwrite_safe_v<Value>) {
                            out.resize_for_overwrite(n);
                        } else {
                            out.resize(n);
                        }
                        Value* dst = out.data();
                        const auto new_data = value_reader(src);
                        const decltype(new_data) old_data =
                            oldc != nullptr ? value_reader(*oldc) : nullptr;
                        // A row is valid when it takes a valid value from its
                        // side: the new value where matched, the old one (if
                        // any) elsewhere. Worked a word at a time from the
                        // mask bytes and the two bitmaps.
                        const bool track_validity =
                            oldc == nullptr || old_valid != nullptr || new_valid.has_value();
                        const bool words_ok = (old_valid == nullptr || !old_valid->is_external()) &&
                                              (!new_valid.has_value() || !new_valid->is_external());
                        constexpr std::size_t kBits = 64;
                        const std::uint64_t* new_words =
                            new_valid.has_value() && words_ok ? new_valid->words_data() : nullptr;
                        const std::uint64_t* old_words =
                            old_valid != nullptr && words_ok ? old_valid->words_data() : nullptr;
                        ValidityBitmap valid(track_validity ? n : 0, true);
                        std::uint64_t* valid_words = track_validity ? valid.words_data() : nullptr;
                        std::atomic<bool> saw_invalid{false};
                        for_row_ranges(&exec, n, [&](std::size_t begin, std::size_t end) {
                            for (std::size_t i = begin; i < end; ++i) {
                                // The payload under a null is never read by
                                // Ibex, but goes to Arrow on export, so a new
                                // column's unmatched rows are zero, not garbage.
                                dst[i] = matched_bytes[i] != 0 ? new_data[i]
                                         : old_data != nullptr ? old_data[i]
                                                               : Value{};
                            }
                            if (!track_validity) {
                                return;
                            }
                            bool local_invalid = false;
                            for (std::size_t w = begin / kBits; w * kBits < end; ++w) {
                                const std::size_t base = w * kBits;
                                const std::size_t len = std::min(kBits, n - base);
                                const std::uint64_t all = len == kBits
                                                              ? ~std::uint64_t{0}
                                                              : ((std::uint64_t{1} << len) - 1);
                                std::uint64_t m = 0;
                                for (std::size_t b = 0; b < len; ++b) {
                                    m |= static_cast<std::uint64_t>(matched_bytes[base + b] != 0)
                                         << b;
                                }
                                std::uint64_t new_bits = all;
                                std::uint64_t old_bits = oldc != nullptr ? all : 0;
                                if (words_ok) {
                                    new_bits = new_words != nullptr ? new_words[w] : all;
                                    if (old_words != nullptr) {
                                        old_bits = old_words[w];
                                    }
                                } else {
                                    for (std::size_t b = 0; b < len; ++b) {
                                        const std::uint64_t bit = std::uint64_t{1} << b;
                                        if (new_valid.has_value() && !(*new_valid)[base + b]) {
                                            new_bits &= ~bit;
                                        }
                                        if (old_valid != nullptr && !(*old_valid)[base + b]) {
                                            old_bits &= ~bit;
                                        }
                                    }
                                }
                                const std::uint64_t merged =
                                    ((m & new_bits) | (~m & old_bits)) & all;
                                valid_words[w] = merged;
                                local_invalid = local_invalid || merged != all;
                            }
                            if (local_invalid) {
                                saw_invalid.store(true, std::memory_order_relaxed);
                            }
                        });
                        return {ColumnValue{std::move(out)},
                                saw_invalid.load(std::memory_order_relaxed)
                                    ? std::optional<ValidityBitmap>{std::move(valid)}
                                    : std::nullopt};
                    }
                }

                // The overwhelmingly common case has valid values on both
                // arms. Start with the required copy of the old output column,
                // then scatter only matching rows into it. This avoids a
                // branch and a validity-bit write for every input row.
                if constexpr (!std::is_same_v<Col, Column<std::string>> &&
                              !std::is_same_v<Col, Column<Categorical>>) {
                    if (oldc != nullptr && old_valid == nullptr && !new_valid.has_value()) {
                        Col out = *oldc;
                        // Resolve both ends once; see `ColumnAppender`. Only
                        // `Column<bool>` reaches this branch without a dense
                        // buffer, so it keeps the indexed path.
                        // Written through only in an `if constexpr` branch,
                        // which misc-const-correctness does not see.
                        // NOLINTNEXTLINE(misc-const-correctness)
                        typename Col::value_type* out_values = nullptr;
                        if constexpr (is_dense_column_v<Col>) {
                            out_values = out.data();
                        }
                        const auto scatter = [&](std::size_t dst, std::size_t s) {
                            if constexpr (is_dense_column_v<Col>) {
                                out_values[dst] = src[s];
                            } else {
                                out[dst] = src[s];
                            }
                        };
                        const auto& rows_matched = need_matched_idx();
                        if (subset) {
                            for (std::size_t k = 0; k < rows_matched.size(); ++k) {
                                scatter(rows_matched[k], k);
                            }
                        } else {
                            for (const std::size_t i : rows_matched) {
                                scatter(i, i);
                            }
                        }
                        return {ColumnValue{std::move(out)}, std::nullopt};
                    }

                    // A guarded assignment that CREATES a column. Every
                    // non-matching row is null by definition, so there is no
                    // old value to interleave and the row loop below is doing
                    // nothing but re-deriving `matched_idx`. Touch the matched
                    // rows only — for a selective guard that is a small
                    // fraction of the table.
                    if (oldc == nullptr) {
                        Col out;
                        // Value-initialized on purpose: the payload under a
                        // null is never read by Ibex, but it is still handed
                        // to Arrow on export, so it must not be garbage.
                        out.resize(n);
                        const auto& rows_matched = need_matched_idx();
                        ValidityBitmap valid(n, false);
                        bool any_invalid = rows_matched.size() < n;
                        // Written through only in an `if constexpr` branch,
                        // which misc-const-correctness does not see.
                        // NOLINTNEXTLINE(misc-const-correctness)
                        typename Col::value_type* out_values = nullptr;
                        if constexpr (is_dense_column_v<Col>) {
                            out_values = out.data();
                        }
                        for (std::size_t k = 0; k < rows_matched.size(); ++k) {
                            const std::size_t i = rows_matched[k];
                            const std::size_t si = subset ? k : i;
                            if (new_valid.has_value() && !(*new_valid)[si]) {
                                any_invalid = true;
                                continue;
                            }
                            if constexpr (is_dense_column_v<Col>) {
                                out_values[i] = src[si];
                            } else {
                                out[i] = src[si];
                            }
                            valid.set(i, true);
                        }
                        return {ColumnValue{std::move(out)},
                                any_invalid ? std::optional<ValidityBitmap>{std::move(valid)}
                                            : std::nullopt};
                    }
                }

                if constexpr (std::is_same_v<Col, Column<std::string>>) {
                    // Strings cannot be scattered through a flat value buffer,
                    // but their final source is known for every output row.
                    // Count the selected slabs first, then write the one
                    // pre-sized packed column. This retains the guarded
                    // snapshot rule while avoiding one allocation per row.
                    std::size_t total_chars = 0;
                    std::size_t source_row = 0;
                    bool fits_offsets = true;
                    for (std::size_t i = 0; i < n; ++i) {
                        std::string_view value;
                        if (matched_bytes[i] != 0) {
                            const std::size_t si = subset ? source_row++ : i;
                            value = src[si];
                        } else if (oldc != nullptr) {
                            value = (*oldc)[i];
                        }
                        if (value.size() >
                            std::numeric_limits<std::uint32_t>::max() - total_chars) {
                            fits_offsets = false;
                            break;
                        }
                        total_chars += value.size();
                    }
                    if (fits_offsets) {
                        Col out;
                        out.resize_for_gather(n, total_chars);
                        auto* offsets = out.offsets_data();
                        char* chars = out.chars_data();
                        offsets[0] = 0;
                        std::uint32_t cursor = 0;
                        source_row = 0;
                        ValidityBitmap valid(n, true);
                        bool any_invalid = false;
                        for (std::size_t i = 0; i < n; ++i) {
                            std::string_view value;
                            bool is_valid = false;
                            if (matched_bytes[i] != 0) {
                                const std::size_t si = subset ? source_row++ : i;
                                value = src[si];
                                is_valid = !new_valid.has_value() || (*new_valid)[si];
                            } else if (oldc != nullptr) {
                                value = (*oldc)[i];
                                is_valid = old_valid == nullptr || (*old_valid)[i];
                            }
                            if (!value.empty()) {
                                std::memcpy(chars + cursor, value.data(), value.size());
                            }
                            cursor += static_cast<std::uint32_t>(value.size());
                            offsets[i + 1] = cursor;
                            valid.set(i, is_valid);
                            any_invalid = any_invalid || !is_valid;
                        }
                        return {ColumnValue{std::move(out)},
                                any_invalid ? std::optional<ValidityBitmap>{std::move(valid)}
                                            : std::nullopt};
                    }
                }

                if constexpr (std::is_same_v<Col, Column<Categorical>>) {
                    // The old and replacement categoricals can carry distinct
                    // dictionaries. Rebuild the result dictionary in final-row
                    // order (the established appender contract), but memoize
                    // each input code's output code. Repeated categories then
                    // copy one code instead of hashing their label per row.
                    using Code = Col::code_type;
                    constexpr Code kUnmapped = -1;
                    Col out;
                    out.reserve(n);
                    std::vector<Code> old_codes(
                        oldc != nullptr ? oldc->dictionary_size() : std::size_t{0}, kUnmapped);
                    std::vector<Code> new_codes(src.dictionary_size(), kUnmapped);
                    std::optional<Code> empty_code;
                    const auto append_remapped = [&](const Col& source, std::size_t row,
                                                     std::vector<Code>& remap) {
                        const Code input_code = source.code_at(row);
                        if (input_code >= 0 &&
                            static_cast<std::size_t>(input_code) < remap.size() &&
                            remap[static_cast<std::size_t>(input_code)] != kUnmapped) {
                            out.push_code(remap[static_cast<std::size_t>(input_code)]);
                            return;
                        }
                        out.push_back(source[row]);
                        if (input_code >= 0 &&
                            static_cast<std::size_t>(input_code) < remap.size()) {
                            remap[static_cast<std::size_t>(input_code)] =
                                out.code_at(out.size() - 1);
                        }
                    };

                    ValidityBitmap valid(n, true);
                    bool any_invalid = false;
                    std::size_t source_row = 0;
                    for (std::size_t i = 0; i < n; ++i) {
                        bool is_valid = false;
                        if (matched_bytes[i] != 0) {
                            const std::size_t si = subset ? source_row++ : i;
                            append_remapped(src, si, new_codes);
                            is_valid = !new_valid.has_value() || (*new_valid)[si];
                        } else if (oldc != nullptr) {
                            append_remapped(*oldc, i, old_codes);
                            is_valid = old_valid == nullptr || (*old_valid)[i];
                        } else {
                            if (!empty_code.has_value()) {
                                out.push_back(std::string_view{});
                                empty_code = out.code_at(out.size() - 1);
                            } else {
                                out.push_code(*empty_code);
                            }
                        }
                        valid.set(i, is_valid);
                        any_invalid = any_invalid || !is_valid;
                    }
                    return {ColumnValue{std::move(out)},
                            any_invalid ? std::optional<ValidityBitmap>{std::move(valid)}
                                        : std::nullopt};
                }

                Col out;
                ColumnAppender<Col> appender(out, n);
                ValidityBitmap valid(n, true);
                bool any_invalid = false;
                std::size_t k = 0;  // running index into `src` for the subset case
                for (std::size_t i = 0; i < n; ++i) {
                    if (matched_bytes[i] != 0) {
                        const std::size_t si = subset ? k++ : i;
                        appender.push(src[si]);
                        const bool v = !new_valid.has_value() || (*new_valid)[si];
                        valid.set(i, v);
                        any_invalid = any_invalid || !v;
                    } else if (oldc != nullptr) {
                        appender.push((*oldc)[i]);
                        const bool v = old_valid == nullptr || (*old_valid)[i];
                        valid.set(i, v);
                        any_invalid = any_invalid || !v;
                    } else {
                        if constexpr (std::is_same_v<Col, Column<Categorical>>) {
                            appender.push(std::string_view{});
                        } else {
                            appender.push(typename Col::value_type{});
                        }
                        valid.set(i, false);
                        any_invalid = true;
                    }
                }
                return {
                    ColumnValue{std::move(out)},
                    any_invalid ? std::optional<ValidityBitmap>{std::move(valid)} : std::nullopt};
            },
            *new_vals);

        // A column the update edits keeps its time zone; a new one takes its values'.
        write_guarded_update(
            output, field.alias, *target,
            with_meta_of(std::move(result_col), old_col != nullptr ? *old_col : *new_vals),
            std::move(result_valid));
        if (carrying) {
            if (auto laid =
                    lay_guarded_poison(output, field, made, subset ? &need_matched_idx() : nullptr,
                                       matched_bytes, guard_poison, old_poison);
                !laid) {
                return std::unexpected(std::move(laid.error()));
            }
        }
    }
    return output;
}

}  // namespace

auto apply_guarded_update(Table input, const ir::UpdateNode& update, const ScalarRegistry* scalars,
                          const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    if (!update.group_by().empty()) {
        return grouped_guarded_update(std::move(input), update, scalars, externs, exec);
    }
    // A native shift can read the original row positions directly while
    // applying the guard. This executes the same full-input read as the
    // staged path without writing the shift to a temporary column.
    if (update.fields().size() == 1 && update.tuple_fields().empty() && update.guard() != nullptr &&
        input.row_state.empty()) {
        const auto& field = update.fields().front();
        const auto* call = std::get_if<ir::CallExpr>(&field.expr.node);
        if (call != nullptr && (call->callee == "lag" || call->callee == "lead") &&
            call->args.size() == 2 && call->named_args.empty() && !field.carry_poison &&
            field.collect_first.empty() && ir::evaluation_needs(*update.guard()).row_local() &&
            !ir::contains_panic(*update.guard()) && !expr_calls_extern(*update.guard(), externs) &&
            input_poison(*update.guard(), input, RowRange::whole(input.rows())) == nullptr) {
            if (auto fused = try_fused_guarded_tree(input, update, scalars, exec,
                                                    guarded_update_is_parallel(exec, input.rows()));
                fused.has_value()) {
                return std::move(*fused);
            }
        }
    }

    // What reads other rows is evaluated over the full table (SPEC.md 5.3):
    // it runs first (`place_update`), and the guard and fields read its
    // columns.
    if (auto placed = place_update(update, false, scalars, externs); !placed.ahead.empty()) {
        return guarded_update_in_stages(std::move(input), update, std::move(placed), scalars,
                                        externs, exec, nullptr);
    }
    // A field marks the update carrying only because it holds a `panic`.
    // When nothing else can bring poison (no row state, no poison in what the
    // guard and fields read or in the old cells a rejected row keeps, no
    // `panic` in the guard) and running a field twice is unobservable (no
    // extern call), a run that reaches no `panic` is the plain update: it is
    // tried first.
    const auto reads_poison = [&](const ir::Expr& expr) {
        return input_poison(expr, input, RowRange::whole(input.rows())) != nullptr;
    };
    const auto keeps_poison = [&](const ir::FieldSpec& field) {
        const ColumnEntry* old = input.find_entry(field.alias);
        return old != nullptr && old->validity.poisoned();
    };
    const bool optimistic =
        poison_optimizations() && input.row_state.empty() && update.guard() != nullptr &&
        !ir::contains_panic(*update.guard()) && !expr_calls_extern(*update.guard(), externs) &&
        !reads_poison(*update.guard()) &&
        std::ranges::any_of(update.fields(),
                            [](const ir::FieldSpec& field) { return field.carry_poison; }) &&
        std::ranges::none_of(update.fields(), [&](const ir::FieldSpec& field) {
            return reads_poison(field.expr) || keeps_poison(field) ||
                   expr_calls_extern(field.expr, externs);
        });
    if (optimistic) {
        if (auto plain = apply_guarded_update_as(input, update, scalars, externs, exec, true)) {
            return plain;
        }
    }
    return apply_guarded_update_as(std::move(input), update, scalars, externs, exec, false);
}

namespace {

/// A `by` clause is semantically inert for a wholly row-local update: every
/// field reads only its own absolute row, and `update_table` already owns the
/// direct ChunkView output protocols (numeric windows, predicates, strings,
/// categoricals, temporal parts, and validity). Bypassing group discovery for
/// such a clause is stronger than gathering CSR windows only to evaluate the
/// same rows again, and it retains the normal ordered field writer.
[[nodiscard]] auto is_group_inert_update(const std::vector<ir::FieldSpec>& fields) -> bool {
    return std::ranges::all_of(fields, [](const ir::FieldSpec& field) {
        return ir::evaluation_needs(field.expr).row_local();
    });
}

}  // namespace

/// Per-group update, over a grouping that has already been discovered: fields
/// the native CSR protocols own are reduced and scattered by absolute row, and
/// whatever is left partitions the input by `group_by`, runs the regular
/// `update_table` on each per-group slice, and scatters the new field columns
/// back into a single full-sized output. Ordered ops like `lag`, `lead`,
/// `cumsum`, and `fill_forward` therefore see only their group's rows; pure
/// arithmetic gives the same answer per row regardless.
///
/// Taking the plan rather than building one is what lets the ordered staging
/// loop below run field by field without paying for group discovery again: a
/// stage only ever ADDS a column, so the row count and the key columns — and
/// therefore the group ids and their CSR rows — are the same for every stage.
auto grouped_update_table_with_plan(Table input, const std::vector<ir::FieldSpec>& fields,
                                    const std::vector<ir::ColumnRef>& group_by,
                                    const GroupedRowPlan& grouped, const ScalarRegistry* scalars,
                                    const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    if (!exec.operator_grain_policy.valid()) {
        return std::unexpected(
            "operator grain policy requires positive grains and an ordered map band");
    }
    if (collects_first(fields)) {
        // Every segment over the groups decided on entering.
        return run_collecting_first(
            std::move(input), fields, [&](Table table, const std::vector<ir::FieldSpec>& segment) {
                return grouped_update_table_with_plan(std::move(table), segment, group_by, grouped,
                                                      scalars, externs, exec);
            });
    }

    if (is_group_inert_update(fields)) {
        return update_table(std::move(input), fields, scalars, externs, exec);
    }
    // Placement first (`place_update`): a field whose placement has stages
    // runs as them, each over the groups, then its row-local residue; the
    // kernels below see only what placement left whole (a call that is the
    // whole field). Whether a field carries poison plays no part.
    {
        const auto placed = place_update(ir::UpdateNode(ir::NodeId{0}, fields, {}, group_by), false,
                                         scalars, externs);
        if (!placed.hidden.empty()) {
            Table output = std::move(input);
            for (const auto& field : placed.fields) {
                auto next = grouped_update_table_with_plan(std::move(output), {field}, group_by,
                                                           grouped, scalars, externs, exec);
                if (!next.has_value()) {
                    return next;
                }
                output = std::move(*next);
            }
            return drop_hidden_columns(output, placed.hidden);
        }
    }
    const std::size_t rows = input.rows();
    const std::size_t group_count = grouped.rows.group_count();
    const GroupedRows& group_rows = grouped.rows;
    const auto row_gid = grouped.row_gid(rows);

    if (fields.size() == 1) {
        const auto& field = fields.front();
        const auto* call = std::get_if<ir::CallExpr>(&field.expr.node);
        if (call &&
            (call->callee == "__ibex_ordered_diff" || call->callee == "__ibex_grouped_endpoint" ||
             call->callee == "__ibex_temporal_quantile" ||
             call->callee == "__ibex_numeric_quantile" || is_polars_rolling(call->callee))) {
            const RollingPartitions partitions{
                .rows = {group_rows.flat.get(), rows},
                .offsets = group_rows.offsets,
                .workers = grouped_reduction_worker_count(exec, group_count, rows)};
            auto result = [&] {
                if (call->callee == "__ibex_ordered_diff")
                    return ordered_diff_column(*call, input, partitions);
                if (call->callee == "__ibex_grouped_endpoint")
                    return grouped_endpoint(*call, input, partitions.rows, partitions.offsets,
                                            partitions.workers);
                if (call->callee == "__ibex_temporal_quantile")
                    return polars_temporal_quantile(*call, input, partitions.rows,
                                                    partitions.offsets);
                if (call->callee == "__ibex_numeric_quantile")
                    return polars_numeric_quantile(*call, input, partitions.rows,
                                                   partitions.offsets);
                return polars_rolling_column(*call, input, partitions);
            }();
            if (!result)
                return std::unexpected(result.error());
            if (result->validity)
                input.add_column(field.alias, std::move(result->column),
                                 std::move(*result->validity));
            else
                input.add_column(field.alias, std::move(result->column));
            apply_table_properties(input, derive_grouped_update_properties(input, fields));
            return input;
        }
    }
    if (fields.size() == 1) {
        if (const auto* rank = std::get_if<ir::RankExpr>(&fields.front().expr.node)) {
            auto ranked = evaluate_rank_column(input, *rank, group_by, exec, &grouped);
            if (!ranked.has_value()) {
                return std::unexpected(std::move(ranked.error()));
            }
            add_computed_column(input, fields.front().alias, std::move(*ranked));
            apply_table_properties(input, derive_grouped_update_properties(input, fields));
            return input;
        }
    }
    if (auto ordered = try_native_grouped_ordered_field(input, fields, group_rows, row_gid, exec);
        !ordered) {
        return std::unexpected(ordered.error());
        // NOLINTNEXTLINE(readability-else-after-return) // ordered is defined in the if
    } else if (ordered->has_value()) {
        return std::move(**ordered);
    }
    if (auto native = try_native_grouped_reductions(input, fields, group_rows, exec); !native) {
        return std::unexpected(native.error());
        // NOLINTNEXTLINE(readability-else-after-return) // native is defined in the if
    } else if (native->has_value()) {
        return std::move(**native);
    }
    if (fields.size() == 1) {
        // Aggregates mixed into a row-local expression: lift each reduction to
        // a broadcast staging column and evaluate the remainder directly.
        if (auto lifted = try_native_grouped_aggregate_expr(input, fields.front(), grouped, scalars,
                                                            externs, exec);
            !lifted) {
            return std::unexpected(lifted.error());
            // NOLINTNEXTLINE(readability-else-after-return) // lifted is defined in the if
        } else if (lifted->has_value()) {
            return std::move(**lifted);
        }
    }

    // A mixed clause must retain update's declaration-order visibility: a
    // materialized field can feed a following native reduction, and a native
    // reduction can feed a following row-local field. Execute it as ordered
    // single-field stages, so each stage sees exactly its predecessors' landed
    // columns. Single supported reductions still take the CSR-native branch
    // above; fields without a native candidate stay together on the established
    // materialized path.
    if (fields.size() > 1 && std::ranges::any_of(fields, [&](const auto& field) {
            return is_grouped_direct_field_candidate(input, field);
        })) {
        Table output = std::move(input);
        for (const auto& field : fields) {
            auto staged = grouped_update_table_with_plan(std::move(output), {field}, group_by,
                                                         grouped, scalars, externs, exec);
            if (!staged) {
                return std::unexpected(staged.error());
            }
            output = std::move(*staged);
        }
        return output;
    }

    const bool time_ordered_groups = ordering_proves_group_time_order(input, group_by);
    const auto run_group =
        [&](std::span<const std::size_t> row_idx) -> std::expected<Table, std::string> {
        Table sub;
        for (const auto& entry : input.columns) {
            // Serial for the same reason as `grouped_windowed_update_table`'s
            // slice gather: one group's rows, under a per-group fan-out.
            ColumnValue gathered =
                gather_column(*entry.column, row_idx.data(), row_idx.size(), nullptr);
            // Carry each input column's validity into the per-group slice —
            // else an aggregate over a nullable column accumulates the null
            // cells' undefined payloads instead of skipping them (mirrors
            // grouped_windowed_update_table).
            if (entry.validity.has_value()) {
                ValidityBitmap vb(row_idx.size(), true);
                gather_validity_range(vb, *entry.validity, row_idx, 0, row_idx.size());
                sub.add_column(entry.name, std::move(gathered), std::move(vb));
            } else {
                sub.add_column(entry.name, std::move(gathered));
            }
        }
        // A per-group slice: it inherits the time index, but deliberately NOT
        // the grouping -- a single group has no boundary to read across, and
        // claiming one would make the row-order guard reject a correct
        // unpartitioned call inside the slice.
        // In time order only if the input's order proves it; if not, a duration
        // window looks.
        if (input.time_index().has_value()) {
            sub.set_properties(time_ordered_groups
                                   ? TableProperties::time_frame(*input.time_index())
                                   : TableProperties::recovered(std::vector<ir::OrderKey>{},
                                                                input.time_index(), {}));
        }

        std::vector<ir::FieldSpec> pending_row_fields;
        const auto flush_pending = [&] -> std::expected<void, std::string> {
            if (pending_row_fields.empty()) {
                return {};
            }
            auto updated = update_table(std::move(sub), pending_row_fields, scalars, externs, exec);
            if (!updated) {
                return std::unexpected(updated.error());
            }
            sub = std::move(updated.value());
            pending_row_fields.clear();
            return {};
        };

        for (const auto& field : fields) {
            auto aggregate = broadcast_aggregate_column(sub, field, scalars);
            if (!aggregate) {
                return std::unexpected(aggregate.error());
            }
            if (!aggregate->has_value()) {
                pending_row_fields.push_back(field);
                continue;
            }
            if (auto flushed = flush_pending(); !flushed) {
                return std::unexpected(flushed.error());
            }
            if ((*aggregate)->validity.has_value()) {
                sub.add_column(field.alias, std::move((*aggregate)->column),
                               std::move(*(*aggregate)->validity));
            } else {
                sub.add_column(field.alias, std::move((*aggregate)->column));
            }
        }
        if (auto flushed = flush_pending(); !flushed) {
            return std::unexpected(flushed.error());
        }
        return sub;
    };

    if (group_count == 0) {
        return run_group({});
    }
    auto first = run_group(group_rows[0]);
    if (!first.has_value()) {
        return std::unexpected(first.error());
    }
    const std::size_t first_new_idx = input.columns.size();
    auto written_field_names = written_field_names_for(*first, first_new_idx, fields);
    if (written_field_names.empty()) {
        return std::unexpected("update: grouped update produced no columns");
    }

    std::vector<bool> variable_output(written_field_names.size(), false);
    for (std::size_t f = 0; f < written_field_names.size(); ++f) {
        const auto* sample = first->find(written_field_names[f]);
        if (sample == nullptr) {
            return std::unexpected("update: missing new column '" + written_field_names[f] +
                                   "' in sub-result");
        }
        variable_output[f] = std::holds_alternative<Column<std::string>>(*sample) ||
                             std::holds_alternative<Column<Categorical>>(*sample);
    }
    struct VariableGroupPiece {
        std::vector<std::optional<ColumnEntry>> fields;
    };
    std::vector<VariableGroupPiece> variable_pieces(
        group_count, VariableGroupPiece{.fields = std::vector<std::optional<ColumnEntry>>(
                                            written_field_names.size())});

    Table output = input;
    const auto allocate_full =
        [&](const ColumnValue& sample) -> std::expected<ColumnValue, std::string> {
        return std::visit(
            [&](const auto& col) -> std::expected<ColumnValue, std::string> {
                using ColT = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<ColT, Column<bool>>) {
                    ColT out;
                    out.set_meta(col.meta());
                    out.resize(rows);
                    return ColumnValue{std::move(out)};
                } else {
                    ColT out;
                    out.set_meta(col.meta());
                    out.resize(rows);
                    return ColumnValue{std::move(out)};
                }
            },
            sample);
    };
    for (std::size_t f = 0; f < written_field_names.size(); ++f) {
        if (variable_output[f]) {
            continue;
        }
        auto full = allocate_full(*first->find(written_field_names[f]));
        if (!full.has_value()) {
            return std::unexpected(full.error());
        }
        output.add_column(written_field_names[f], std::move(full.value()));
    }

    auto scatter_into = [](ColumnValue& dst, const ColumnValue& src,
                           std::span<const std::size_t> indices) -> std::optional<std::string> {
        return std::visit(
            [&](auto& dcol) -> std::optional<std::string> {
                using DT = std::decay_t<decltype(dcol)>;
                const DT* scol = std::get_if<DT>(&src);
                if (scol == nullptr) {
                    return "update: type mismatch in grouped scatter";
                }
                if constexpr (std::is_same_v<DT, Column<std::string>> ||
                              std::is_same_v<DT, Column<Categorical>>) {
                    return "update: variable-width grouped scatter reached fixed-width path";
                } else if constexpr (std::is_same_v<DT, Column<bool>>) {
                    for (std::size_t i = 0; i < indices.size(); ++i) {
                        dcol.set(indices[i], (*scol)[i]);
                    }
                } else {
                    auto* dp = dcol.data();
                    const auto sp = value_reader(*scol);
                    for (std::size_t i = 0; i < indices.size(); ++i) {
                        dp[indices[i]] = sp[i];
                    }
                }
                return std::nullopt;
            },
            dst);
    };

    // Same lazy validity scatter as `grouped_windowed_update_table` —
    // ordered ops like `lag(c, 1)` produce a per-group validity bitmap with
    // the first `n` rows marked null; we OR those into the output's column.
    std::vector<std::optional<ValidityBitmap>> output_validity(written_field_names.size());

    auto scatter_validity = [&](std::size_t f_idx, const Table& sub_table,
                                std::span<const std::size_t> indices) {
        const auto* sub_entry = sub_table.find_entry(written_field_names[f_idx]);
        if (sub_entry == nullptr || !sub_entry->validity.has_value()) {
            return;
        }
        if (!output_validity[f_idx].has_value()) {
            output_validity[f_idx] = ValidityBitmap(rows, true);
        }
        const auto& sub_bm = *sub_entry->validity;
        auto& out_bm = *output_validity[f_idx];
        const auto* validity_bytes = sub_bm.buffer_data();
        const std::size_t validity_offset = sub_bm.buffer_offset();
        for (std::size_t i = 0; i < indices.size(); ++i) {
            const std::size_t bit = validity_offset + i;
            if (((validity_bytes[bit / 8] >> (bit % 8)) & 0x01U) == 0U) {
                out_bm.set(indices[i], false);
            }
        }
    };

    const auto scatter_group = [&](std::size_t group,
                                   const Table& sub) -> std::optional<std::string> {
        for (std::size_t f = 0; f < written_field_names.size(); ++f) {
            const auto& fname = written_field_names[f];
            const auto* src = sub.find_entry(fname);
            if (src == nullptr) {
                return "update: missing column '" + fname + "' in grouped sub-result";
            }
            if (variable_output[f]) {
                variable_pieces[group].fields[f] = *src;
                continue;
            }
            auto* dst = output.find(fname);
            if (auto err = scatter_into(*dst, *src->column, group_rows[group])) {
                return err;
            }
            scatter_validity(f, sub, group_rows[group]);
        }
        return std::nullopt;
    };

    if (auto err = scatter_group(0, *first)) {
        return std::unexpected(*err);
    }
    for (std::size_t g = 1; g < group_count; ++g) {
        auto sub = run_group(group_rows[g]);
        if (!sub.has_value()) {
            return std::unexpected(sub.error());
        }
        if (auto err = scatter_group(g, *sub)) {
            return std::unexpected(*err);
        }
    }
    for (std::size_t f = 0; f < written_field_names.size(); ++f) {
        if (!output_validity[f].has_value()) {
            continue;
        }
        const auto idx_it = output.index.find(written_field_names[f]);
        if (idx_it != output.index.end()) {
            output.columns[idx_it->second].validity =
                Nullness::fresh(std::move(output_validity[f]));
        }
    }

    // Group slices are group-major, while the result must remain in original
    // row order. Record each row's position within its group once so the two
    // variable-width assemblers can walk the final order directly.
    std::vector<std::size_t> group_offset(rows);
    for (std::size_t group = 0; group < group_count; ++group) {
        for (std::size_t local = 0; local < group_rows[group].size(); ++local) {
            group_offset[group_rows[group][local]] = local;
        }
    }
    for (std::size_t f = 0; f < written_field_names.size(); ++f) {
        if (!variable_output[f]) {
            continue;
        }
        // Every group wrote every variable-width field; resolve them once,
        // outside the row loops.
        std::vector<const ColumnEntry*> entries(group_count);
        for (std::size_t group = 0; group < group_count; ++group) {
            const std::optional<ColumnEntry>& field = variable_pieces[group].fields[f];
            if (!field.has_value()) {
                return std::unexpected("update + by: a group did not produce field '" +
                                       written_field_names[f] + "'");
            }
            entries[group] = &*field;
        }
        const bool has_validity = std::ranges::any_of(
            entries, [](const ColumnEntry* entry) { return entry->validity.has_value(); });
        if (std::holds_alternative<Column<std::string>>(*entries[0]->column)) {
            std::size_t total_chars = 0;
            for (std::size_t row = 0; row < rows; ++row) {
                const std::size_t group = row_gid[row];
                const auto& source = std::get<Column<std::string>>(*entries[group]->column);
                const auto local = group_offset[row];
                const std::size_t count =
                    source.offsets_data()[local + 1] - source.offsets_data()[local];
                if (count > std::numeric_limits<std::uint32_t>::max() - total_chars) {
                    return std::unexpected("update + by: string output exceeds uint32 offsets");
                }
                total_chars += count;
            }
            Column<std::string> result;
            result.resize_for_gather(rows, total_chars);
            auto* offsets = result.offsets_data();
            char* chars = result.chars_data();
            offsets[0] = 0;
            std::uint32_t cursor = 0;
            std::optional<ValidityBitmap> validity;
            if (has_validity) {
                validity = ValidityBitmap(rows, true);
            }
            for (std::size_t row = 0; row < rows; ++row) {
                const std::size_t group = row_gid[row];
                const ColumnEntry& entry = *entries[group];
                const auto& source = std::get<Column<std::string>>(*entry.column);
                const auto local = group_offset[row];
                const auto begin = source.offsets_data()[local];
                const auto end = source.offsets_data()[local + 1];
                if (end != begin) {
                    std::memcpy(chars + cursor, source.chars_data() + begin, end - begin);
                }
                cursor += end - begin;
                offsets[row + 1] = cursor;
                if (validity.has_value() && entry.validity.has_value()) {
                    validity->set(row, (*entry.validity)[local]);
                }
            }
            if (validity.has_value()) {
                output.add_column(written_field_names[f], ColumnValue{std::move(result)},
                                  std::move(*validity));
            } else {
                output.add_column(written_field_names[f], ColumnValue{std::move(result)});
            }
            continue;
        }

        using CategoricalColumn = Column<Categorical>;
        using Code = CategoricalColumn::code_type;
        constexpr Code kUnmapped = -1;
        CategoricalColumn result;
        result.reserve(rows);
        std::vector<std::vector<Code>> remaps(group_count);
        for (std::size_t group = 0; group < group_count; ++group) {
            const auto& source = std::get<CategoricalColumn>(*entries[group]->column);
            remaps[group].assign(source.dictionary_size(), kUnmapped);
        }
        std::optional<ValidityBitmap> validity;
        if (has_validity) {
            validity = ValidityBitmap(rows, true);
        }
        for (std::size_t row = 0; row < rows; ++row) {
            const std::size_t group = row_gid[row];
            const ColumnEntry& entry = *entries[group];
            const auto& source = std::get<CategoricalColumn>(*entry.column);
            const auto local = group_offset[row];
            const Code input_code = source.code_at(local);
            auto& remap = remaps[group];
            if (input_code >= 0 && static_cast<std::size_t>(input_code) < remap.size() &&
                remap[static_cast<std::size_t>(input_code)] != kUnmapped) {
                result.push_code(remap[static_cast<std::size_t>(input_code)]);
            } else {
                result.push_back(source[local]);
                if (input_code >= 0 && static_cast<std::size_t>(input_code) < remap.size()) {
                    remap[static_cast<std::size_t>(input_code)] = result.code_at(result.size() - 1);
                }
            }
            if (validity.has_value() && entry.validity.has_value()) {
                validity->set(row, (*entry.validity)[local]);
            }
        }
        if (validity.has_value()) {
            output.add_column(written_field_names[f], ColumnValue{std::move(result)},
                              std::move(*validity));
        } else {
            output.add_column(written_field_names[f], ColumnValue{std::move(result)});
        }
    }
    normalize_time_index(output);
    return output;
}

auto try_reduce_grouped_endpoints(const ir::AggregateNode& agg, const ir::Node& child,
                                  const TableRegistry& registry, const ScalarRegistry* scalars,
                                  const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::optional<std::expected<Table, std::string>> {
    const auto* project =
        child.kind() == ir::NodeKind::Project ? &ir::node_cast<ir::ProjectNode>(child) : nullptr;
    const auto& source =
        project && child.children().size() == 1 ? *child.children().front() : child;
    if (source.kind() != ir::NodeKind::Update || agg.group_by().empty())
        return std::nullopt;
    const auto& update = ir::node_cast<ir::UpdateNode>(source);
    const auto& fields = update.fields();
    if (update.children().size() != 1 || update.guard() || !update.tuple_fields().empty() ||
        fields.empty() || fields.size() != agg.aggregations().size() ||
        !std::ranges::equal(agg.group_by(), update.group_by(), {}, &ir::ColumnRef::name,
                            &ir::ColumnRef::name))
        return std::nullopt;

    std::set<std::string> keys;
    for (const auto& key : agg.group_by())
        keys.insert(key.name);
    if (keys.size() != agg.group_by().size())
        return std::nullopt;
    auto outputs = keys;
    std::set<std::string> written;
    for (std::size_t i = 0; i < fields.size(); ++i) {
        const auto& field = fields[i];
        const auto& spec = agg.aggregations()[i];
        const auto* call = std::get_if<ir::CallExpr>(&field.expr.node);
        if (!call || call->callee != "__ibex_grouped_endpoint" || !call->named_args.empty() ||
            spec.func != ir::AggFunc::FirstNull || spec.column.name != field.alias ||
            keys.contains(field.alias) || !outputs.insert(spec.alias).second)
            return std::nullopt;
        // Update assignments are sequential. A later endpoint reading a
        // previous result needs its broadcast values on every input row.
        for (const auto& arg : call->args) {
            const auto* ref = ir::as_column_ref(*arg);
            if (ref && written.contains(ref->name))
                return std::nullopt;
        }
        if (!written.insert(field.alias).second)
            return std::nullopt;
    }
    if (project) {
        auto needed = keys;
        needed.insert(written.begin(), written.end());
        for (const auto& col : project->columns()) {
            if (!needed.erase(col.name))
                return std::nullopt;
        }
        if (!needed.empty())
            return std::nullopt;
    }
    auto input = materialize_plan(*update.children().front(), registry, scalars, externs, exec);
    if (!input)
        return std::unexpected(input.error());

    // Direct gathers reproduce the aggregate representation for these keys
    // and payloads. Dictionary reconstruction and decimal finalization remain
    // with the existing aggregate kernel.
    const bool eligible_keys = std::ranges::all_of(agg.group_by(), [&](const auto& key) {
        const auto* entry = input->find_entry(key.name);
        return entry && (std::holds_alternative<Column<std::int64_t>>(*entry->column) ||
                         std::holds_alternative<Column<std::string>>(*entry->column) ||
                         std::holds_alternative<Column<Categorical>>(*entry->column));
    });
    const bool eligible_payloads = std::ranges::all_of(fields, [&](const auto& field) {
        const auto& call = std::get<ir::CallExpr>(field.expr.node);
        const auto* ref = call.args.empty() ? nullptr : ir::as_column_ref(*call.args.front());
        const auto* col = ref ? input->find(ref->name) : nullptr;
        return col && !std::holds_alternative<Column<Categorical>>(*col) &&
               !std::holds_alternative<Column<Decimal>>(*col);
    });
    if (!eligible_keys || !eligible_payloads || input->time_index() ||
        !exec.operator_grain_policy.valid()) {
        auto updated = grouped_update_table(std::move(*input), fields, update.group_by(), scalars,
                                            externs, exec);
        if (!updated)
            return std::unexpected(updated.error());
        return aggregate_table(*updated, agg.group_by(), agg.aggregations(), &exec);
    }
    if (auto pruned = prune_shared_endpoint_key(*input, fields, update.group_by(), exec))
        *input = std::move(*pruned);
    auto scope = ExecutionScope::grouped(*input, update.group_by(), exec);
    if (!scope)
        return std::unexpected(scope.error());
    const auto& rows = scope->plan().rows;
    std::vector<std::size_t> first(rows.group_count());
    for (std::size_t g = 0; g < first.size(); ++g)
        first[g] = rows[g].front();
    Table out;
    for (const auto& key : agg.group_by()) {
        const auto& entry = *input->find_entry(key.name);
        auto values = [&] -> ColumnValue {
            if (const auto* cats = std::get_if<Column<Categorical>>(entry.column.get())) {
                // Aggregate emits the first key by label. Two dictionary codes
                // can denote the same label, so copying the first code alone
                // can change the output dictionary representation.
                auto column = cats->with_codes();
                column.reserve(first.size());
                for (const auto row : first)
                    column.push_back((*cats)[row]);
                return column;
            }
            return gather_column(*entry.column, first.data(), first.size(), &exec);
        }();
        if (entry.validity &&
            std::ranges::any_of(first, [&](auto row) { return is_null(entry, row); })) {
            ValidityBitmap valid(first.size(), false);
            gather_validity_range(valid, *entry.validity, std::span<const std::size_t>{first}, 0,
                                  first.size());
            out.add_column(key.name, std::move(values), std::move(valid));
        } else {
            out.add_column(key.name, std::move(values));
        }
    }
    const auto workers = grouped_reduction_worker_count(exec, rows.group_count(), input->rows());
    for (std::size_t i = 0; i < fields.size(); ++i) {
        auto col = grouped_endpoint(std::get<ir::CallExpr>(fields[i].expr.node), *input,
                                    {rows.flat.get(), input->rows()}, rows.offsets, workers,
                                    EndpointOutput::PerGroup);
        if (!col)
            return std::unexpected(col.error());
        add_computed_column(out, agg.aggregations()[i].alias, std::move(*col));
    }
    return out;
}

auto grouped_update_table(Table input, const std::vector<ir::FieldSpec>& fields,
                          const std::vector<ir::ColumnRef>& group_by, const ScalarRegistry* scalars,
                          const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    if (!exec.operator_grain_policy.valid()) {
        return std::unexpected(
            "operator grain policy requires positive grains and an ordered map band");
    }

    if (group_by.empty()) {
        return update_table(std::move(input), fields, scalars, externs, exec);
    }
    if (input.time_index().has_value()) {
        for (const auto& field : fields) {
            if (field.alias == *input.time_index()) {
                return std::unexpected("cannot update time index column: " + field.alias);
            }
        }
    }
    // Asked before the grouping is discovered, so a row-local clause never pays
    // for a group plan it would not read. `grouped_update_table_with_plan` asks
    // the same question again per staged field, where the plan already exists.
    if (is_group_inert_update(fields)) {
        return update_table(std::move(input), fields, scalars, externs, exec);
    }
    auto scope = ExecutionScope::grouped(input, group_by, exec);
    if (!scope.has_value()) {
        return std::unexpected(std::move(scope.error()));
    }
    return grouped_update_table_with_plan(std::move(input), fields, group_by, scope->plan(),
                                          scalars, externs, exec);
}

}  // namespace ibex::runtime
