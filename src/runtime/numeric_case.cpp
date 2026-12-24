// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// `case` over numeric columns whose arms cannot fail: comparisons with a
// constant, null and NaN tests, and values that are constants, nulls or
// columns. Every arm is evaluated on every row, a block at a time, and the
// arms are blended from the last to the first -- no row lists, no gathers.

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

namespace {

/// Small enough for its masks and values to stay in L1; whole validity words.
constexpr std::size_t kBlockRows = 1024;
using ByteBlock = std::array<std::uint8_t, kBlockRows>;

/// Every integer below this is a double exactly, so an Int64 column compares
/// with such a bound alike as integers and as doubles.
constexpr double kExactIntegers = 9007199254740992.0;

enum class TestKind : std::uint8_t {
    Compare,  // operand <op> bound; null operand: not taken
    IsNull,
    IsNan,
};

struct Test {
    TestKind kind = TestKind::Compare;
    ir::CompareOp op = ir::CompareOp::Eq;
    const ColumnEntry* column = nullptr;
    bool nan_is_null = false;  // the operand is `null_if_nan(column)`
    double bound = 0.0;
};

template <typename T>
struct Value {
    const ColumnEntry* column = nullptr;  // null: a constant
    T constant{};
    bool null = false;
};

template <typename T>
struct Plan {
    std::vector<Test> tests;
    std::vector<Value<T>> values;  // one per test, then the else value
};

/// The column `ref` names, as the general evaluator resolves it, or null.
auto column_of(const ir::Expr& expr, const Table& input) -> const ColumnEntry* {
    const auto* ref = std::get_if<ir::ColumnRef>(&expr.node);
    if (ref == nullptr || ref->lexical) {
        return nullptr;
    }
    const auto* entry = input.find_entry(ref->name);
    // Poison has to stay on its rows, which the general evaluator sees to.
    return entry != nullptr && entry->validity.poison == nullptr ? entry : nullptr;
}

/// A literal, or a name bound to a scalar and not to a column.
auto constant_of(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars)
    -> std::optional<ScalarValue> {
    if (const auto* literal = std::get_if<ir::Literal>(&expr.node)) {
        return scalar_from_literal(*literal);
    }
    const auto* ref = std::get_if<ir::ColumnRef>(&expr.node);
    if (ref == nullptr || scalars == nullptr ||
        (!ref->lexical && input.find_entry(ref->name) != nullptr)) {
        return std::nullopt;
    }
    const auto found = scalars->find(ref->name);
    return found == scalars->end() ? std::nullopt : std::optional{found->second};
}

/// Resolve `column` or `null_if_nan(column)` into `test`.
auto plan_operand(const ir::Expr& expr, const Table& input, Test& test) -> bool {
    const ir::Expr* column = &expr;
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        if (call->callee != "null_if_nan" || call->args.size() != 1 || !call->named_args.empty()) {
            return false;
        }
        column = call->args.front().get();
        test.nan_is_null = true;
    }
    test.column = column_of(*column, input);
    if (test.column == nullptr) {
        return false;
    }
    const auto& values = *test.column->column;
    return std::holds_alternative<Column<double>>(values) ||
           (!test.nan_is_null && std::holds_alternative<Column<std::int64_t>>(values));
}

auto plan_compare(const ir::CompareExpr& compare, const Table& input, const ScalarRegistry* scalars,
                  Test& test) -> bool {
    if (compare.op == ir::CompareOp::In || !plan_operand(*compare.left, input, test)) {
        return false;
    }
    const auto constant = constant_of(*compare.right, input, scalars);
    if (!constant.has_value()) {
        return false;
    }
    if (const auto* whole = std::get_if<std::int64_t>(&*constant)) {
        test.bound = static_cast<double>(*whole);
    } else if (const auto* number = std::get_if<double>(&*constant)) {
        test.bound = *number;
    } else {
        return false;
    }
    // A NaN that takes part in a comparison follows `float_comparison`: left
    // to the general evaluator.
    const bool floating = std::holds_alternative<Column<double>>(*test.column->column);
    if (std::isnan(test.bound) || (floating && !test.nan_is_null)) {
        return false;
    }
    const bool exact = std::abs(test.bound) < kExactIntegers;
    if ((!floating || std::holds_alternative<std::int64_t>(*constant)) && !exact) {
        return false;
    }
    test.op = compare.op;
    return true;
}

auto plan_test(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars)
    -> std::optional<Test> {
    Test test;
    if (const auto* compare = std::get_if<ir::CompareExpr>(&expr.node)) {
        return plan_compare(*compare, input, scalars, test) ? std::optional{test} : std::nullopt;
    }
    if (const auto* missing = std::get_if<ir::IsNullExpr>(&expr.node)) {
        if (missing->negated) {
            return std::nullopt;
        }
        // The bound is not null, so a comparison is null where its operand is.
        const auto* compare = std::get_if<ir::CompareExpr>(&missing->operand->node);
        const bool planned = compare != nullptr ? plan_compare(*compare, input, scalars, test)
                                                : plan_operand(*missing->operand, input, test);
        test.kind = TestKind::IsNull;
        return planned ? std::optional{test} : std::nullopt;
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node);
        call != nullptr && call->callee == "is_nan" && call->args.size() == 1 &&
        call->named_args.empty()) {
        test.kind = TestKind::IsNan;
        test.column = column_of(*call->args.front(), input);
        if (test.column != nullptr &&
            std::holds_alternative<Column<double>>(*test.column->column)) {
            return test;
        }
    }
    return std::nullopt;
}

template <typename T>
auto plan_value(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars)
    -> std::optional<Value<T>> {
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        if (call->callee == "__null" && call->args.empty()) {
            return Value<T>{.null = true};
        }
        return std::nullopt;
    }
    if (const auto* entry = column_of(expr, input)) {
        return std::holds_alternative<Column<T>>(*entry->column)
                   ? std::optional{Value<T>{.column = entry}}
                   : std::nullopt;
    }
    const auto constant = constant_of(expr, input, scalars);
    if (!constant.has_value()) {
        return std::nullopt;
    }
    if (const auto* same = std::get_if<T>(&*constant)) {
        return Value<T>{.constant = *same};
    }
    if constexpr (std::is_same_v<T, double>) {
        if (const auto* whole = std::get_if<std::int64_t>(&*constant)) {
            return Value<T>{.constant = static_cast<double>(*whole)};
        }
    }
    return std::nullopt;
}

template <typename T>
auto make_plan(const ir::CallExpr& call, const Table& input, const ScalarRegistry* scalars)
    -> std::optional<Plan<T>> {
    Plan<T> plan;
    // `else => case { ... }` continues the arms of the case around it.
    const ir::CallExpr* current = &call;
    while (true) {
        const auto& args = current->args;
        if (args.size() % 2 == 0 || !current->named_args.empty()) {
            return std::nullopt;
        }
        for (std::size_t arm = 0; arm + 1 < args.size(); arm += 2) {
            const auto test = plan_test(*args[arm], input, scalars);
            if (!test.has_value()) {
                return std::nullopt;
            }
            const auto value = plan_value<T>(*args[arm + 1], input, scalars);
            if (!value.has_value()) {
                return std::nullopt;
            }
            plan.tests.push_back(*test);
            plan.values.push_back(*value);
        }
        const auto* nested = std::get_if<ir::CallExpr>(&args.back()->node);
        if (nested == nullptr || nested->callee != "__case") {
            break;
        }
        current = nested;
    }
    const auto last = plan_value<T>(*current->args.back(), input, scalars);
    if (!last.has_value()) {
        return std::nullopt;
    }
    plan.values.push_back(*last);
    return plan;
}

template <typename V, typename Bound>
void compare_rows(const V* values, ir::CompareOp op, Bound bound, std::size_t n,
                  std::uint8_t* out) {
    const auto fill = [&](const auto& matches) {
        for (std::size_t i = 0; i < n; ++i) {
            out[i] = static_cast<std::uint8_t>(matches(static_cast<Bound>(values[i])));
        }
    };
    switch (op) {
        case ir::CompareOp::Eq:
            return fill([bound](Bound v) { return v == bound; });
        case ir::CompareOp::Ne:
            return fill([bound](Bound v) { return v != bound; });
        case ir::CompareOp::Lt:
            return fill([bound](Bound v) { return v < bound; });
        case ir::CompareOp::Le:
            return fill([bound](Bound v) { return v <= bound; });
        case ir::CompareOp::Gt:
            return fill([bound](Bound v) { return v > bound; });
        case ir::CompareOp::Ge:
            return fill([bound](Bound v) { return v >= bound; });
        case ir::CompareOp::In:
            break;  // refused by plan_compare
    }
}

/// `taken[i]`: row `begin + i` passes `test` (which is then not null).
void run_test(const Test& test, std::size_t begin, std::size_t n, std::uint8_t* taken) {
    const auto* doubles = std::get_if<Column<double>>(&*test.column->column);
    const double* numbers = doubles == nullptr ? nullptr : doubles->data() + begin;
    const ValidityBitmap* valid =
        test.column->validity.has_value() ? &*test.column->validity : nullptr;
    if (test.kind == TestKind::IsNull) {
        if (valid != nullptr) {
            unpack_validity_bytes(*valid, begin, n, taken);
            flip_mask_bytes(taken, n);
        } else {
            std::fill_n(taken, n, std::uint8_t{0});
        }
        if (test.nan_is_null) {
            for (std::size_t i = 0; i < n; ++i) {
                taken[i] |= static_cast<std::uint8_t>(std::isnan(numbers[i]));
            }
        }
        return;
    }
    if (test.kind == TestKind::IsNan) {
        for (std::size_t i = 0; i < n; ++i) {
            taken[i] = static_cast<std::uint8_t>(std::isnan(numbers[i]));
        }
    } else if (numbers != nullptr) {
        compare_rows(numbers, test.op, test.bound, n, taken);
        // Every other comparison with a NaN is already false.
        if (test.op == ir::CompareOp::Ne) {
            for (std::size_t i = 0; i < n; ++i) {
                taken[i] &= static_cast<std::uint8_t>(!std::isnan(numbers[i]));
            }
        }
    } else {
        with_physical_values(std::get<Column<std::int64_t>>(*test.column->column),
                             [&](const auto* values) {
                                 compare_rows(values + begin, test.op, test.bound, n, taken);
                             });
    }
    if (valid != nullptr) {
        and_validity_into_bytes(*valid, begin, n, taken);
    }
}

/// Write `value` to the rows `taken` marks, and whether it is present.
template <typename T>
void blend(const Value<T>& value, std::size_t begin, std::size_t n, const std::uint8_t* taken,
           T* out, std::uint8_t* present) {
    if (value.column == nullptr) {
        const T constant = value.constant;
        for (std::size_t i = 0; i < n; ++i) {
            out[i] = taken[i] != 0 ? constant : out[i];
        }
        const std::uint8_t is_present = value.null ? 0 : 1;
        for (std::size_t i = 0; i < n; ++i) {
            present[i] = taken[i] != 0 ? is_present : present[i];
        }
        return;
    }
    with_physical_values(std::get<Column<T>>(*value.column->column), [&](const auto* values) {
        values += begin;
        for (std::size_t i = 0; i < n; ++i) {
            out[i] = taken[i] != 0 ? static_cast<T>(values[i]) : out[i];
        }
    });
    ByteBlock valid{};
    if (value.column->validity.has_value()) {
        unpack_validity_bytes(*value.column->validity, begin, n, valid.data());
    } else {
        std::fill_n(valid.data(), n, std::uint8_t{1});
    }
    for (std::size_t i = 0; i < n; ++i) {
        present[i] = taken[i] != 0 ? valid[i] : present[i];
    }
}

template <typename T>
auto run_plan(const Plan<T>& plan, RowRange range) -> ComputedColumn {
    Column<T> out;
    out.resize_for_overwrite(range.count);
    ValidityBitmap validity(range.count, true);
    auto* const words = validity.words_data();
    bool any_null = false;
    ByteBlock taken{};
    ByteBlock present{};
    for (std::size_t first = 0; first < range.count; first += kBlockRows) {
        const std::size_t n = std::min(kBlockRows, range.count - first);
        const std::size_t begin = range.begin + first;
        T* const values = out.data() + first;
        std::fill_n(values, n, T{});
        std::fill_n(taken.data(), n, std::uint8_t{1});
        std::fill_n(present.data(), n, std::uint8_t{1});
        blend(plan.values.back(), begin, n, taken.data(), values, present.data());
        for (std::size_t arm = plan.tests.size(); arm-- > 0;) {
            run_test(plan.tests[arm], begin, n, taken.data());
            blend(plan.values[arm], begin, n, taken.data(), values, present.data());
        }
        std::uint8_t all = 1;
        for (std::size_t i = 0; i < n; ++i) {
            all &= present[i];
        }
        if (all == 0) {
            any_null = true;
            // A null cell holds zero, whatever its column stored there.
            for (std::size_t i = 0; i < n; ++i) {
                values[i] = present[i] != 0 ? values[i] : T{};
            }
            pack_nonzero_bytes_into(present.data(), n, words + (first / 64));
        }
    }
    return ComputedColumn{
        .column = ColumnValue{std::move(out)},
        .validity = Nullness::fresh(any_null ? std::optional<ValidityBitmap>{std::move(validity)}
                                             : std::nullopt)};
}

template <typename T>
auto try_case(const ir::CallExpr& call, const Table& input, RowRange range,
              const ScalarRegistry* scalars) -> std::optional<ComputedColumn> {
    const auto plan = make_plan<T>(call, input, scalars);
    return plan.has_value() ? std::optional{run_plan(*plan, range)} : std::nullopt;
}

}  // namespace

auto try_numeric_case(const ir::CallExpr& call, const Table& input, RowRange range,
                      const ScalarRegistry* scalars, ExprType type)
    -> std::optional<ComputedColumn> {
    if (type == ExprType::Double) {
        return try_case<double>(call, input, range, scalars);
    }
    if (type == ExprType::Int) {
        return try_case<std::int64_t>(call, input, range, scalars);
    }
    return std::nullopt;
}

}  // namespace ibex::runtime
