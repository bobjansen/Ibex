// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// extern_call.cpp — extern-function invocation: `invoke_extern_call` (scalar
// and chunked-table-returning externs) and `execute_program_preamble` (the
// leading extern-call statements a Program runs before its plan). Split out of
// runtime_entry.cpp (formerly chunked.cpp); declared in interpreter_internal.hpp.

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/operator.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <exception>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#if defined(__AVX2__) || defined(__BMI2__)
#include <immintrin.h>
#endif

#include "interpreter_internal.hpp"

namespace ibex::runtime {

namespace {

// The column a `Series<T>` argument stands for: its literal elements, of the
// kind lowering checked them against.
auto series_arg_column(const ir::CallExpr& call) -> std::expected<ColumnValue, std::string> {
    const auto kind = ir::series_arg_kind(call);
    if (!kind.has_value()) {
        return std::unexpected("Series argument without an element type");
    }
    const auto fill = [&]<typename T>(Column<T> column) -> std::expected<ColumnValue, std::string> {
        column.reserve(call.args.size());
        for (const auto& element : call.args) {
            const auto* literal =
                element == nullptr ? nullptr : std::get_if<ir::Literal>(&element->node);
            const T* value = literal == nullptr ? nullptr : std::get_if<T>(&literal->value);
            if (value == nullptr) {
                return std::unexpected("Series argument element is not a literal of its type");
            }
            column.push_back(*value);
        }
        return ColumnValue{std::move(column)};
    };
    switch (*kind) {
        case ScalarKind::Int:
            return fill(Column<std::int64_t>{});
        case ScalarKind::Double:
            return fill(Column<double>{});
        case ScalarKind::Bool:
            return fill(Column<bool>{});
        case ScalarKind::String:
            return fill(Column<std::string>{});
        case ScalarKind::Date:
            return fill(Column<Date>{});
        case ScalarKind::Timestamp:
            return fill(Column<Timestamp>{});
        case ScalarKind::Decimal:
            break;
    }
    return std::unexpected("Series argument of an unsupported element type");
}

// An extern's arguments where there is no row to read.
auto eval_extern_args(const std::vector<ir::Expr>& exprs, const ScalarRegistry* scalars,
                      const ExternRegistry* externs) -> std::expected<ExternArgs, std::string> {
    return evaluate_extern_args(exprs, scalars, externs);
}

// The argument columns of an extern call over a field's rows, from `begin`.
auto eval_arg_columns(const std::vector<ir::ExprPtr>& exprs, std::size_t begin, const Table& input,
                      RowRange range, const ColumnEvalCtx& ctx)
    -> std::expected<std::vector<ColResult>, std::string> {
    std::vector<ColResult> columns;
    columns.reserve(exprs.size() - std::min(begin, exprs.size()));
    for (std::size_t i = begin; i < exprs.size(); ++i) {
        auto column = eval_value_vec(*exprs[i], input, ctx.scalars, range, ctx.window,
                                     ctx.window_aligned, ctx.externs);
        if (!column) {
            return std::unexpected(std::move(column.error()));
        }
        columns.push_back(std::move(*column));
    }
    return columns;
}

// Row `row`'s arguments, read from their columns.
auto row_args(const std::vector<ColResult>& columns, std::size_t row, std::string_view callee)
    -> std::expected<ExternArgs, std::string> {
    ExternArgs args;
    args.reserve(columns.size());
    for (const auto& column : columns) {
        auto value = cell_value(column, row);
        if (is_null_scalar(value)) {
            return std::unexpected(std::string(callee) + ": null argument in extern function call");
        }
        args.push_back(std::move(value));
    }
    return args;
}

// A table-producing extern call, as a consumer's table argument.
auto call_table_extern(const ExternFunction& fn, const std::string& callee, const ExternArgs& args)
    -> std::expected<Table, std::string> {
    if (fn.chunked_table_func) {
        auto source = fn.chunked_table_func(args);
        if (source) {
            return materialize_operator(std::move(*source));
        }
    }
    if (!fn.func) {
        return std::unexpected("extern table function has no materializing implementation: " +
                               callee);
    }
    auto result = fn.func(args);
    if (!result) {
        return std::unexpected(std::move(result.error()));
    }
    if (auto* table = std::get_if<Table>(&*result)) {
        return std::move(*table);
    }
    return std::unexpected(
        "extern function returned a non-table value where a table was required: " + callee);
}

}  // namespace

auto evaluate_extern_args(const std::vector<ir::Expr>& exprs, const ScalarRegistry* scalars,
                          const ExternRegistry* externs) -> std::expected<ExternArgs, std::string> {
    ExternArgs args;
    args.reserve(exprs.size());
    for (const auto& arg : exprs) {
        if (const auto* series = ir::as_series_arg(arg)) {
            auto column = series_arg_column(*series);
            if (!column.has_value()) {
                return std::unexpected(std::move(column.error()));
            }
            args.push_column(std::make_shared<const ColumnValue>(std::move(*column)));
            continue;
        }
        auto value = evaluate_scalar_expr(arg, scalars, externs);
        if (!value.has_value()) {
            return std::unexpected(std::move(value.error()));
        }
        // Externs take null-free arguments: a null is rejected here, in front of
        // the call, rather than reaching extern code.
        if (is_null_scalar(*value)) {
            return std::unexpected("null argument in extern function call");
        }
        args.push_back(std::move(*value));
    }
    return args;
}

namespace {

auto kind_name(ScalarKind kind) -> std::string_view {
    switch (kind) {
        case ScalarKind::Int:
            return "Int64";
        case ScalarKind::Double:
            return "Float64";
        case ScalarKind::Bool:
            return "Bool";
        case ScalarKind::String:
            return "String";
        case ScalarKind::Date:
            return "Date";
        case ScalarKind::Timestamp:
            return "Timestamp";
        case ScalarKind::Decimal:
            return "Decimal";
    }
    return "?";
}

// Whether `column` holds elements of `kind`. A String may be stored either way.
auto column_is_kind(const ColumnValue& column, ScalarKind kind) -> bool {
    switch (kind) {
        case ScalarKind::Int:
            return std::holds_alternative<Column<std::int64_t>>(column);
        case ScalarKind::Double:
            return std::holds_alternative<Column<double>>(column);
        case ScalarKind::Bool:
            return std::holds_alternative<Column<bool>>(column);
        case ScalarKind::String:
            return std::holds_alternative<Column<std::string>>(column) ||
                   std::holds_alternative<Column<Categorical>>(column);
        case ScalarKind::Date:
            return std::holds_alternative<Column<Date>>(column);
        case ScalarKind::Timestamp:
            return std::holds_alternative<Column<Timestamp>>(column);
        case ScalarKind::Decimal:
            return std::holds_alternative<Column<Decimal>>(column);
    }
    return false;
}

// `column` as the declared element kind of a column argument: a categorical
// column decodes to strings (a plugin reads one string type), and an integer
// column widens to Float64, as an integer argument does anywhere.
auto as_declared_kind(ColumnValue column, ScalarKind kind) -> std::optional<ColumnValue> {
    if (kind == ScalarKind::String) {
        if (const auto* categorical = std::get_if<Column<Categorical>>(&column)) {
            Column<std::string> strings;
            strings.reserve(categorical->size());
            for (std::size_t row = 0; row < categorical->size(); ++row) {
                strings.push_back((*categorical)[row]);
            }
            return ColumnValue{std::move(strings)};
        }
    }
    if (kind == ScalarKind::Double) {
        if (const auto* ints = std::get_if<Column<std::int64_t>>(&column)) {
            Column<double> doubles;
            doubles.reserve(ints->size());
            for (const auto value : *ints) {
                doubles.push_back(static_cast<double>(value));
            }
            return ColumnValue{std::move(doubles)};
        }
    }
    if (kind != ScalarKind::Decimal && column_is_kind(column, kind)) {
        return column;
    }
    return std::nullopt;
}

}  // namespace

auto is_splittable_column_call(const ir::Expr& expr, const ExternRegistry* externs) -> bool {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || externs == nullptr) {
        return false;
    }
    const auto* fn = externs->find(call->callee);
    if (fn == nullptr || fn->kind != ExternReturnKind::Column || !fn->elementwise ||
        !fn->column_func) {
        return false;
    }
    // Column arguments are evaluated per range, so each must be range-native;
    // a scalar argument is evaluated once, without a row.
    return std::ranges::all_of(call->args, [](const ir::ExprPtr& arg) {
        const auto* marker = arg == nullptr ? nullptr : ir::as_column_arg(*arg);
        return marker == nullptr || is_range_native_expr(*marker->args[0]);
    });
}

auto eval_extern_column(const ir::CallExpr& call, const Table& input, RowRange range,
                        const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string> {
    const auto* fn = ctx.externs == nullptr ? nullptr : ctx.externs->find(call.callee);
    if (fn == nullptr || fn->kind != ExternReturnKind::Column || !fn->column_func ||
        !fn->scalar_kind.has_value()) {
        return std::unexpected("not a column function: " + call.callee);
    }
    const std::size_t rows = range.count;
    ExternArgs args;
    args.reserve(call.args.size());
    for (std::size_t i = 0; i < call.args.size(); ++i) {
        if (const auto* marker = ir::as_column_arg(*call.args[i])) {
            const auto kind = ir::column_arg_kind(*marker);
            // A bare column over every row, already stored as the declared
            // element type, is shared rather than copied: the function only
            // reads it (columns are copy-on-write, see Table::add_column_shared).
            // A categorical for a String, or an Int64 for a Float64, still
            // converts below.
            if (const auto* ref = ir::as_column_ref(*marker->args[0]);
                ref != nullptr && kind.has_value() && range.is_whole(input.rows())) {
                if (const auto* entry = input.find_entry(ref->name);
                    entry != nullptr && entry->column != nullptr &&
                    column_size(*entry->column) == rows &&
                    !std::holds_alternative<Column<Categorical>>(*entry->column) &&
                    *kind != ScalarKind::Decimal && column_is_kind(*entry->column, *kind)) {
                    entry->validity.expect_unpoisoned();
                    args.push_column(std::shared_ptr<const ColumnValue>(entry->column),
                                     entry->validity.validity());
                    continue;
                }
            }
            auto value = evaluate_field(*marker->args[0], input, range, ctx);
            if (!value.has_value()) {
                return std::unexpected(std::move(value.error()));
            }
            if (!kind.has_value() || column_size(value->column) != rows) {
                return std::unexpected(call.callee + ": argument " + std::to_string(i) +
                                       " is not a column of the clause's rows");
            }
            auto column = as_declared_kind(std::move(value->column), *kind);
            if (!column.has_value()) {
                return std::unexpected(call.callee + ": argument " + std::to_string(i) +
                                       " is not a column of " + std::string(kind_name(*kind)));
            }
            args.push_column(std::make_shared<const ColumnValue>(std::move(*column)),
                             std::move(value->validity));
            continue;
        }
        // A scalar argument is the same for every row: evaluated once, with no
        // row to read. One that reads a column fails here.
        auto value = evaluate_scalar_expr(*call.args[i], ctx.scalars, ctx.externs);
        if (!value.has_value()) {
            return std::unexpected(call.callee + ": argument " + std::to_string(i) +
                                   " must be the same for every row (" + value.error() + ")");
        }
        if (is_null_scalar(*value)) {
            return std::unexpected(call.callee + ": null argument in extern function call");
        }
        args.push_back(std::move(*value));
    }
    std::expected<ExternColumn, std::string> result = std::unexpected(call.callee + ": no result");
    try {
        result = fn->column_func(args, rows);
    } catch (const std::exception& error) {
        return std::unexpected(call.callee + ": " + error.what());
    }
    if (!result.has_value()) {
        return std::unexpected(std::move(result.error()));
    }
    if (column_size(result->column) != rows) {
        return std::unexpected(call.callee + ": returned " +
                               std::to_string(column_size(result->column)) + " rows for " +
                               std::to_string(rows));
    }
    if (result->validity.has_value() && result->validity->size() != rows) {
        return std::unexpected(call.callee + ": returned a validity of the wrong length");
    }
    if (*fn->scalar_kind == ScalarKind::Decimal ||
        !column_is_kind(result->column, *fn->scalar_kind)) {
        return std::unexpected(call.callee + ": returned a column that is not of " +
                               std::string(kind_name(*fn->scalar_kind)));
    }
    return ComputedColumn{.column = std::move(result->column),
                          .validity = Nullness::fresh(std::move(result->validity))};
}

auto eval_extern_values(const ir::CallExpr& call, const Table& input, RowRange range,
                        const ColumnEvalCtx& ctx)
    -> std::expected<std::vector<ScalarValue>, std::string> {
    if (ctx.externs == nullptr) {
        return std::unexpected("extern call with no registry: " + call.callee);
    }
    const auto* fn = ctx.externs->find(call.callee);
    if (fn == nullptr) {
        return std::unexpected("unknown extern function: " + call.callee);
    }
    if (fn->kind != ExternReturnKind::Scalar) {
        return std::unexpected("function not usable in expression: " + call.callee);
    }
    // A table first argument is itself an extern call producing a table, whose
    // own arguments are read per row like the consumer's.
    const ExternFunction* table_fn = nullptr;
    const ir::CallExpr* table_call = nullptr;
    std::vector<ColResult> table_args;
    if (fn->first_arg_is_table) {
        if (call.args.empty() || !fn->table_consumer_func) {
            return std::unexpected(call.callee + " requires a table first argument");
        }
        table_call = std::get_if<ir::CallExpr>(&call.args.front()->node);
        if (table_call == nullptr) {
            return std::unexpected("table argument to an extern consumer must be an extern call");
        }
        table_fn = ctx.externs->find(table_call->callee);
        if (table_fn == nullptr) {
            return std::unexpected("unknown extern function: " + table_call->callee);
        }
        if (table_fn->kind != ExternReturnKind::Table || table_fn->first_arg_is_table) {
            return std::unexpected("function does not produce a table: " + table_call->callee);
        }
        auto columns = eval_arg_columns(table_call->args, 0, input, range, ctx);
        if (!columns) {
            return std::unexpected(std::move(columns.error()));
        }
        table_args = std::move(*columns);
    } else if (!fn->func) {
        return std::unexpected("extern scalar function has no implementation: " + call.callee);
    }
    auto columns = eval_arg_columns(call.args, fn->first_arg_is_table ? 1 : 0, input, range, ctx);
    if (!columns) {
        return std::unexpected(std::move(columns.error()));
    }

    std::vector<ScalarValue> values;
    values.reserve(range.count);
    for (std::size_t row = 0; row < range.count; ++row) {
        auto args = row_args(*columns, row, call.callee);
        if (!args) {
            return std::unexpected(std::move(args.error()));
        }
        std::expected<ExternValue, std::string> result =
            std::unexpected("extern function has no implementation: " + call.callee);
        if (table_fn != nullptr) {
            auto table_arguments = row_args(table_args, row, table_call->callee);
            if (!table_arguments) {
                return std::unexpected(std::move(table_arguments.error()));
            }
            auto table = call_table_extern(*table_fn, table_call->callee, *table_arguments);
            if (!table) {
                return std::unexpected(std::move(table.error()));
            }
            result = fn->table_consumer_func(*table, *args);
        } else {
            result = fn->func(*args);
        }
        if (!result) {
            return std::unexpected(std::move(result.error()));
        }
        if (const auto* scalar = std::get_if<ScalarValue>(&*result)) {
            values.push_back(*scalar);
        } else if (std::holds_alternative<ResourcePtr>(*result)) {
            return std::unexpected("a resource cannot be used in a query expression: " +
                                   call.callee);
        } else {
            return std::unexpected("extern function returned table in expression: " + call.callee);
        }
    }
    return values;
}

auto invoke_extern_call(const ir::ExternCallNode& ec, const ScalarRegistry* scalars,
                        const ExternRegistry* externs) -> std::expected<ExternValue, std::string> {
    if (externs == nullptr) {
        return std::unexpected("extern call with no registry: " + ec.callee());
    }
    const auto* fn = externs->find(ec.callee());
    if (fn == nullptr) {
        return std::unexpected("unknown extern function: " + ec.callee());
    }
    if (fn->first_arg_is_table) {
        return std::unexpected("extern function requires a table input: " + ec.callee());
    }
    if (fn->kind == ExternReturnKind::Column) {
        return std::unexpected(ec.callee() + " is a column function: call it inside a clause");
    }
    auto args = eval_extern_args(ec.args(), scalars, externs);
    if (!args.has_value()) {
        return std::unexpected(std::move(args.error()));
    }
    if (fn->kind == ExternReturnKind::Table && fn->chunked_table_func) {
        auto source = fn->chunked_table_func(args.value());
        if (source.has_value()) {
            auto materialized = materialize_operator(std::move(source.value()));
            if (!materialized.has_value()) {
                return std::unexpected(std::move(materialized.error()));
            }
            return ExternValue{std::move(materialized.value())};
        }
    }
    auto result = fn->func(args.value());
    if (!result.has_value()) {
        return std::unexpected(std::move(result.error()));
    }
    return result;
}

auto execute_program_preamble(const std::vector<ir::NodePtr>& preamble,
                              const ScalarRegistry* scalars, const ExternRegistry* externs)
    -> std::expected<void, std::string> {
    for (const auto& node : preamble) {
        if (node->kind() != ir::NodeKind::ExternCall) {
            return std::unexpected("program preamble only supports extern calls");
        }
        const auto& ec = ir::node_cast<ir::ExternCallNode>(*node);
        auto result = invoke_extern_call(ec, scalars, externs);
        if (!result.has_value()) {
            return std::unexpected(std::move(result.error()));
        }
    }
    return {};
}

}  // namespace ibex::runtime
