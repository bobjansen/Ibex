// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <cmath>
#include <compare>
#include <cstddef>
#include <string_view>
#include <type_traits>
#include <variant>

namespace ibex::runtime {

/// How row `a_row` of `a` stands to row `b_row` of `b` under one `order` key:
/// `less` when it comes first. The two are the same column, possibly in two
/// chunks of one stream.
///
/// The rule is the sort's (SPEC.md 3.5): nulls together at the end the key
/// names, whichever way the values run, and every NaN tied above all numbers.
/// For checking an order someone claims, one pair of rows at a time; a sort
/// builds flat keys instead.
[[nodiscard]] inline auto compare_rows(const ColumnEntry& a, std::size_t a_row,
                                       const ColumnEntry& b, std::size_t b_row, bool ascending,
                                       bool nulls_first) -> std::weak_ordering {
    const bool a_null = a.validity.has_value() && !(*a.validity)[a_row];
    const bool b_null = b.validity.has_value() && !(*b.validity)[b_row];
    if (a_null || b_null) {
        if (a_null == b_null) {
            return std::weak_ordering::equivalent;
        }
        return a_null == nulls_first ? std::weak_ordering::less : std::weak_ordering::greater;
    }
    const auto order = std::visit(
        [&](const auto& left) -> std::weak_ordering {
            using ColT = std::decay_t<decltype(left)>;
            const auto& right = std::get<ColT>(*b.column);
            if constexpr (std::is_same_v<ColT, Column<double>>) {
                const double x = left[a_row];
                const double y = right[b_row];
                if (std::isnan(x) || std::isnan(y)) {
                    return std::isnan(x) <=> std::isnan(y);
                }
                return x < y   ? std::weak_ordering::less
                       : y < x ? std::weak_ordering::greater
                               : std::weak_ordering::equivalent;
            } else if constexpr (std::is_same_v<ColT, Column<std::string>> ||
                                 std::is_same_v<ColT, Column<Categorical>>) {
                // A category's text decides, not its code.
                return std::string_view{left[a_row]} <=> std::string_view{right[b_row]};
            } else {
                return left[a_row] <=> right[b_row];
            }
        },
        *a.column);
    return ascending ? order : 0 <=> order;
}

}  // namespace ibex::runtime
