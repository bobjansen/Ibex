// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include "list_functions.hpp"

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <robin_hood.h>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

namespace {

constexpr std::int64_t kAbsent = -1;

using TextPositions = robin_hood::unordered_flat_map<std::string_view, std::int64_t>;

/// The first position of each text.
auto text_positions(const std::vector<std::string>& values) -> TextPositions {
    TextPositions positions;
    positions.reserve(values.size());
    for (std::size_t i = 0; i < values.size(); ++i) {
        positions.try_emplace(values[i], static_cast<std::int64_t>(i));
    }
    return positions;
}

auto position_of(const TextPositions& positions, std::string_view text) -> std::int64_t {
    const auto found = positions.find(text);
    return found == positions.end() ? kAbsent : found->second;
}

/// Bits that are equal where two doubles are. A NaN has none.
auto number_key(double value) -> std::optional<std::int64_t> {
    if (std::isnan(value)) {
        return std::nullopt;
    }
    return std::bit_cast<std::int64_t>(value == 0.0 ? 0.0 : value);
}

template <typename T>
auto exact_key(T value) -> std::optional<std::int64_t> {
    if constexpr (std::is_same_v<T, Date>) {
        return value.days;
    } else if constexpr (std::is_same_v<T, Timestamp>) {
        return value.nanos;
    } else {
        return static_cast<std::int64_t>(value);
    }
}

/// `position_at(row)` for the rows that have a value, null where it is
/// `kAbsent`.
template <typename PositionAt>
auto positions_column(const ColResult& value, std::size_t rows, PositionAt position_at)
    -> ComputedColumn {
    const ValidityBitmap* valid = value.get_validity();
    Column<std::int64_t> out;
    out.resize(rows);
    std::optional<ValidityBitmap> validity;
    for (std::size_t row = 0; row < rows; ++row) {
        const std::size_t at = value.offset + row;
        const std::int64_t position = valid != nullptr && !(*valid)[at] ? kAbsent : position_at(at);
        if (position == kAbsent) {
            if (!validity) {
                validity.emplace(rows, true);
            }
            validity->set(row, false);
        } else {
            out[row] = position;
        }
    }
    return ComputedColumn{.column = ColumnValue{std::move(out)},
                          .validity = Nullness::fresh(std::move(validity))};
}

/// `positions_column` of values that compare equal where `value_key` and
/// `list_key` give the same.
template <typename Values, typename List, typename ValueKey, typename ListKey>
auto keyed_positions(const ColResult& value, const Values& values, const List& list,
                     std::size_t rows, ValueKey value_key, ListKey list_key) -> ComputedColumn {
    robin_hood::unordered_flat_map<std::int64_t, std::int64_t> positions;
    positions.reserve(list.size());
    for (std::size_t i = 0; i < list.size(); ++i) {
        if (const auto key = list_key(list[i])) {
            positions.try_emplace(*key, static_cast<std::int64_t>(i));
        }
    }
    return positions_column(value, rows, [&](std::size_t at) -> std::int64_t {
        const auto key = value_key(values[at]);
        if (!key) {
            return kAbsent;
        }
        const auto found = positions.find(*key);
        return found == positions.end() ? kAbsent : found->second;
    });
}

}  // namespace

auto list_value_type(const ir::ValueList& list) -> ExprType {
    return std::visit(
        []<typename T>(const std::vector<T>&) -> ExprType {
            if constexpr (std::is_same_v<T, std::int64_t>) {
                return ExprType::Int;
            } else if constexpr (std::is_same_v<T, double>) {
                return ExprType::Double;
            } else if constexpr (std::is_same_v<T, bool>) {
                return ExprType::Bool;
            } else if constexpr (std::is_same_v<T, std::string>) {
                return ExprType::Categorical;
            } else if constexpr (std::is_same_v<T, Date>) {
                return ExprType::Date;
            } else if constexpr (std::is_same_v<T, Timestamp>) {
                return ExprType::Timestamp;
            } else {
                static_assert(std::is_same_v<T, DecimalValue>);
                return ExprType::Decimal;
            }
        },
        list.values);
}

auto index_in_type_error(ExprType type, const ir::ValueList& list) -> std::string {
    // A list with no values has no type to disagree about.
    const ExprType held = list.size() == 0 ? type : list_value_type(list);
    if (type == ExprType::Decimal || held == ExprType::Decimal) {
        return "index_in: does not take Decimal values";
    }
    const auto kind = [](ExprType of) {
        if (of == ExprType::Double) {
            return ExprType::Int;
        }
        return of == ExprType::Categorical ? ExprType::String : of;
    };
    return kind(type) == kind(held)
               ? std::string{}
               : "index_in: the values of the list are of another type than the first argument";
}

auto index_in(const ColResult& value, const ir::ValueList& list, std::size_t rows)
    -> std::expected<ComputedColumn, std::string> {
    if (list.size() == 0) {
        return positions_column(value, rows, [](std::size_t) { return kAbsent; });
    }
    return std::visit(
        [&]<typename Values, typename T>(const Values& values, const std::vector<T>& held)
            -> std::expected<ComputedColumn, std::string> {
            using V = Values::value_type;
            constexpr bool kText = std::is_same_v<T, std::string>;
            if constexpr (kText && std::is_same_v<Values, Column<Categorical>>) {
                const TextPositions positions = text_positions(held);
                const auto& dictionary = values.dictionary();
                std::vector<std::int64_t> by_code(dictionary.size());
                for (std::size_t code = 0; code < dictionary.size(); ++code) {
                    by_code[code] = position_of(positions, dictionary[code]);
                }
                return positions_column(value, rows, [&](std::size_t at) {
                    return by_code[static_cast<std::size_t>(values.code_at(at))];
                });
            } else if constexpr (kText && std::is_same_v<Values, Column<std::string>>) {
                const TextPositions positions = text_positions(held);
                return positions_column(value, rows, [&](std::size_t at) {
                    return position_of(positions, values[at]);
                });
            } else if constexpr (std::is_same_v<V, T> && !std::is_same_v<T, double> &&
                                 !std::is_same_v<T, DecimalValue> && !kText) {
                return keyed_positions(
                    value, values, held, rows, [](T of) { return exact_key(of); },
                    [](T of) { return exact_key(of); });
            } else if constexpr ((std::is_same_v<V, std::int64_t> || std::is_same_v<V, double>) &&
                                 (std::is_same_v<T, std::int64_t> || std::is_same_v<T, double>)) {
                // An Int64 compares with a Float64 as one.
                const auto key = [](auto of) { return number_key(static_cast<double>(of)); };
                return keyed_positions(value, values, held, rows, key, key);
            } else {
                return std::unexpected(
                    "index_in: the values of the list are of another type than the first argument");
            }
        },
        deref_col(value), list.values);
}

auto list_get(const ir::ValueList& list, const ColResult& index, std::size_t rows)
    -> std::expected<ComputedColumn, std::string> {
    const auto* indices = std::get_if<Column<std::int64_t>>(&deref_col(index));
    if (indices == nullptr) {
        return std::unexpected("__ibex_list_get: the index must be Int");
    }
    const IntegerView view = indices->integer_view();
    const ValidityBitmap* valid = index.get_validity();
    const auto size = static_cast<std::int64_t>(list.size());
    std::optional<ValidityBitmap> validity;
    // `put(row, i)` for the rows with a value, `i` within the list.
    const auto fill = [&](const auto& put) {
        for (std::size_t row = 0; row < rows; ++row) {
            const std::size_t at = index.offset + row;
            const bool present = valid == nullptr || (*valid)[at];
            const std::int64_t asked = present ? view[at] : 0;
            const std::int64_t i = asked < 0 && asked >= -size ? asked + size : asked;
            if (present && i >= 0 && i < size) {
                put(row, static_cast<std::size_t>(i));
                continue;
            }
            if (!validity) {
                validity.emplace(rows, true);
            }
            validity->set(row, false);
        }
    };
    auto column = std::visit(
        [&]<typename T>(const std::vector<T>& values) -> std::expected<ColumnValue, std::string> {
            if constexpr (std::is_same_v<T, std::string>) {
                using Codes = Column<Categorical>;
                // A dictionary holds a text once.
                std::vector<std::string> dictionary;
                std::vector<Codes::code_type> code_of(values.size());
                TextPositions codes;
                for (std::size_t i = 0; i < values.size(); ++i) {
                    const auto next = static_cast<std::int64_t>(dictionary.size());
                    const auto [code, added] = codes.try_emplace(values[i], next);
                    if (added) {
                        dictionary.push_back(values[i]);
                    }
                    code_of[i] = static_cast<Codes::code_type>(code->second);
                }
                if (dictionary.empty()) {
                    dictionary.emplace_back();
                }
                Codes::codes_storage out(rows);
                std::ranges::fill(out, 0);
                fill([&](std::size_t row, std::size_t i) { out[row] = code_of[i]; });
                return ColumnValue{Codes(std::move(dictionary), std::move(out))};
            } else if constexpr (std::is_same_v<T, DecimalValue>) {
                return std::unexpected("__ibex_list_get: does not take Decimal values");
            } else {
                Column<T> out;
                out.resize(rows);
                fill([&](std::size_t row, std::size_t i) {
                    if constexpr (std::is_same_v<T, bool>) {
                        out.set(row, values[i]);
                    } else {
                        out[row] = values[i];
                    }
                });
                return ColumnValue{std::move(out)};
            }
        },
        list.values);
    if (!column) {
        return std::unexpected(std::move(column.error()));
    }
    return ComputedColumn{.column = std::move(*column),
                          .validity = Nullness::fresh(std::move(validity))};
}

}  // namespace ibex::runtime
