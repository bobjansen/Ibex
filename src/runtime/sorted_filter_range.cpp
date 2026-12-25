// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include "sorted_filter_range.hpp"

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"

namespace ibex::runtime {

namespace {

/// The first index in [begin, end) where `before` is false. `before` holds for
/// a prefix of the range.
template <typename Before>
auto partition_index(std::size_t begin, std::size_t end, const Before& before) -> std::size_t {
    while (begin < end) {
        const std::size_t middle = begin + ((end - begin) / 2);
        if (before(middle)) {
            begin = middle + 1;
        } else {
            end = middle;
        }
    }
    return begin;
}

/// A column the input has, whose values are all usable as they stand.
auto clean_column(const PredicateInput& input, const ir::ColumnRef& ref) -> const ColumnEntry* {
    if (ref.lexical) {
        return nullptr;
    }
    const auto* entry = input.find(ref.name);
    return entry != nullptr && !entry->validity.poisoned() ? entry : nullptr;
}

/// Arithmetic over Int64 and Float64 only. Decimal and date arithmetic can
/// report a value out of range.
auto is_infallible_number(const ir::Expr& expr, const PredicateInput& input) -> bool {
    if (const auto* ref = std::get_if<ir::ColumnRef>(&expr.node)) {
        const auto* entry = clean_column(input, *ref);
        return entry != nullptr && (std::holds_alternative<Column<std::int64_t>>(*entry->column) ||
                                    std::holds_alternative<Column<double>>(*entry->column));
    }
    if (const auto* literal = std::get_if<ir::Literal>(&expr.node)) {
        return std::holds_alternative<std::int64_t>(literal->value) ||
               std::holds_alternative<double>(literal->value);
    }
    if (const auto* binary = std::get_if<ir::BinaryExpr>(&expr.node)) {
        return is_infallible_number(*binary->left, input) &&
               is_infallible_number(*binary->right, input);
    }
    return false;
}

/// Whether evaluating `expr` on a row cannot fail because of the row's values,
/// nor read another row. A type error does not depend on the rows: it is
/// reported over an empty range too.
auto is_infallible(const ir::Expr& expr, const PredicateInput& input) -> bool {
    return std::visit(
        [&](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                return clean_column(input, node) != nullptr;
            } else if constexpr (std::is_same_v<T, ir::Literal>) {
                return true;
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr>) {
                return is_infallible_number(expr, input);
            } else if constexpr (std::is_same_v<T, ir::CompareExpr>) {
                return is_infallible(*node.left, input) && is_infallible(*node.right, input);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return is_infallible(*node.left, input) &&
                       (node.right == nullptr || is_infallible(*node.right, input));
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return is_infallible(*node.operand, input);
            } else {
                return false;  // calls and ranks
            }
        },
        expr.node);
}

/// `column <op> literal`, the column on the left.
struct KeyBound {
    const std::string* column = nullptr;
    ir::CompareOp op = ir::CompareOp::Eq;
    const ir::Literal* literal = nullptr;
};

auto mirrored(ir::CompareOp op) -> ir::CompareOp {
    switch (op) {
        case ir::CompareOp::Lt:
            return ir::CompareOp::Gt;
        case ir::CompareOp::Le:
            return ir::CompareOp::Ge;
        case ir::CompareOp::Gt:
            return ir::CompareOp::Lt;
        case ir::CompareOp::Ge:
            return ir::CompareOp::Le;
        case ir::CompareOp::Eq:
        case ir::CompareOp::Ne:
        case ir::CompareOp::In:
            return op;
    }
    return op;
}

void collect_bounds(const ir::Expr& expr, std::vector<KeyBound>& bounds) {
    if (const auto* logical = std::get_if<ir::LogicalExpr>(&expr.node)) {
        if (logical->op == ir::LogicalOp::And) {
            collect_bounds(*logical->left, bounds);
            collect_bounds(*logical->right, bounds);
        }
        return;
    }
    const auto* compare = std::get_if<ir::CompareExpr>(&expr.node);
    // Neither `!=` nor a list of values leaves one range.
    if (compare == nullptr || compare->op == ir::CompareOp::Ne ||
        compare->op == ir::CompareOp::In) {
        return;
    }
    const auto* column = std::get_if<ir::ColumnRef>(&compare->left->node);
    const auto* literal = std::get_if<ir::Literal>(&compare->right->node);
    auto op = compare->op;
    if (column == nullptr || literal == nullptr) {
        column = std::get_if<ir::ColumnRef>(&compare->right->node);
        literal = std::get_if<ir::Literal>(&compare->left->node);
        op = mirrored(op);
    }
    if (column != nullptr && literal != nullptr && !column->lexical) {
        bounds.push_back({.column = &column->name, .op = op, .literal = literal});
    }
}

/// Where a value stands against the literal: -1 below, 0 equal, 1 above.
template <typename T>
auto three_way(const T& value, const T& literal) -> int {
    if (value < literal) {
        return -1;
    }
    return value == literal ? 0 : 1;
}

/// The rows of [rows.begin, rows.end()) whose key satisfies `op`, given
/// `compare(row)` against the literal and rows sorted by key.
template <typename Compare>
auto bound_rows(RowRange rows, ir::CompareOp op, bool ascending, const Compare& compare)
    -> RowRange {
    const int before = ascending ? -1 : 1;
    // The rows equal to the literal are [equal_begin, equal_end).
    const auto equal_begin = [&] {
        return partition_index(rows.begin, rows.end(),
                               [&](std::size_t row) { return compare(row) == before; });
    };
    const auto equal_end = [&](std::size_t from) {
        return partition_index(from, rows.end(),
                               [&](std::size_t row) { return compare(row) != -before; });
    };
    // Descending rows meet the large keys first.
    const auto direction = ascending ? op : mirrored(op);
    std::size_t begin = rows.begin;
    std::size_t end = rows.end();
    switch (direction) {
        case ir::CompareOp::Eq:
            begin = equal_begin();
            end = equal_end(begin);
            break;
        case ir::CompareOp::Lt:
            end = equal_begin();
            break;
        case ir::CompareOp::Le:
            end = equal_end(begin);
            break;
        case ir::CompareOp::Gt:
            begin = equal_end(begin);
            break;
        case ir::CompareOp::Ge:
            begin = equal_begin();
            break;
        case ir::CompareOp::Ne:
        case ir::CompareOp::In:
            break;
    }
    return {.begin = begin, .count = end - begin};
}

/// What one bound did: the rows it leaves, and whether they all hold one key.
struct Narrowed {
    RowRange rows;
    bool single_key = false;
};

/// nullopt when the column's type and the literal's are not compared here.
auto narrow(const ColumnValue& column, const KeyBound& bound, bool ascending, RowRange rows)
    -> std::optional<Narrowed> {
    const auto search = [&](const auto& compare) {
        return Narrowed{.rows = bound_rows(rows, bound.op, ascending, compare),
                        .single_key = bound.op == ir::CompareOp::Eq};
    };
    const auto& literal = bound.literal->value;
    const auto* integer = std::get_if<std::int64_t>(&literal);
    const auto* real = std::get_if<double>(&literal);
    if (real != nullptr && std::isnan(*real)) {
        return std::nullopt;
    }
    if (const auto* ints = std::get_if<Column<std::int64_t>>(&column)) {
        const auto value = [ints](std::size_t row) -> std::int64_t {
            return ints->is_compact_int32() ? ints->compact_int32_data()[row] : ints->data()[row];
        };
        if (integer != nullptr) {
            return search([&](std::size_t row) { return three_way(value(row), *integer); });
        }
        if (real != nullptr) {
            // As the filter compares them. Large integers that round to the
            // literal are equal to it without being one key.
            auto result = search(
                [&](std::size_t row) { return three_way(static_cast<double>(value(row)), *real); });
            result.single_key = false;
            return result;
        }
        return std::nullopt;
    }
    if (const auto* doubles = std::get_if<Column<double>>(&column)) {
        if (integer == nullptr && real == nullptr) {
            return std::nullopt;
        }
        // NaN sorts above every number, which is where `three_way` puts it.
        const double limit = real != nullptr ? *real : static_cast<double>(*integer);
        const double* values = doubles->data();
        return search([&](std::size_t row) { return three_way(values[row], limit); });
    }
    if (const auto* dates = std::get_if<Column<Date>>(&column)) {
        const auto* date = std::get_if<Date>(&literal);
        if (date == nullptr) {
            return std::nullopt;
        }
        const Date* values = dates->data();
        return search([&](std::size_t row) { return three_way(values[row].days, date->days); });
    }
    if (const auto* stamps = std::get_if<Column<Timestamp>>(&column)) {
        const auto* stamp = std::get_if<Timestamp>(&literal);
        if (stamp == nullptr) {
            return std::nullopt;
        }
        const Timestamp* values = stamps->data();
        return search([&](std::size_t row) { return three_way(values[row].nanos, stamp->nanos); });
    }
    const auto* text = std::get_if<std::string>(&literal);
    if (text == nullptr) {
        return std::nullopt;
    }
    const std::string_view limit{*text};
    if (const auto* strings = std::get_if<Column<std::string>>(&column)) {
        return search(
            [&](std::size_t row) { return three_way(std::string_view{(*strings)[row]}, limit); });
    }
    if (const auto* categories = std::get_if<Column<Categorical>>(&column)) {
        // Sorted by the category's text, not by its code.
        return search([&](std::size_t row) {
            return three_way(std::string_view{(*categories)[row]}, limit);
        });
    }
    return std::nullopt;
}

}  // namespace

auto sorted_filter_range(const PredicateInput& input, const ir::Expr& predicate, RowRange rows)
    -> RowRange {
    if (rows.count < kSortedFilterMinRows || input.properties() == nullptr) {
        return rows;
    }
    const auto& ordering = input.properties()->ordering();
    if (!ordering.has_value() || ordering->empty()) {
        return rows;
    }
    std::vector<KeyBound> bounds;
    collect_bounds(predicate, bounds);
    if (bounds.empty() || !is_infallible(predicate, input)) {
        return rows;
    }

    RowRange out = rows;
    for (const auto& key : *ordering) {
        const auto* entry = input.find(key.name);
        if (entry == nullptr) {
            break;
        }
        bool searched_nulls = false;
        bool single_key = false;
        for (const auto& bound : bounds) {
            if (*bound.column != key.name) {
                continue;
            }
            RowRange present = out;
            if (entry->validity.has_value() && !searched_nulls) {
                // Nulls are together at one end, and no comparison keeps them.
                const auto& valid = *entry->validity;
                const std::size_t edge =
                    partition_index(out.begin, out.end(),
                                    [&](std::size_t row) { return valid[row] != key.nulls_first; });
                present = key.nulls_first ? RowRange{.begin = edge, .count = out.end() - edge}
                                          : RowRange{.begin = out.begin, .count = edge - out.begin};
            }
            const auto narrowed = narrow(*entry->column, bound, key.ascending, present);
            if (!narrowed.has_value()) {
                continue;
            }
            searched_nulls = true;
            out = narrowed->rows;
            single_key = single_key || narrowed->single_key;
        }
        if (!single_key) {
            break;  // the next key is sorted only within one value of this one
        }
    }
    return out;
}

}  // namespace ibex::runtime
