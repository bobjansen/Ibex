// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <cstddef>
#include <expected>
#include <string>

#include "interpreter_internal.hpp"

namespace ibex::runtime {

/// The type `__ibex_list_get` gives for `list`: text comes as a Categorical.
[[nodiscard]] auto list_value_type(const ir::ValueList& list) -> ExprType;

/// Why `index_in` cannot look a value of `type` up in `list`, or empty.
[[nodiscard]] auto index_in_type_error(ExprType type, const ir::ValueList& list) -> std::string;

/// `index_in(value, list)`: where each of the `rows` rows of `value` is in the
/// list, from 0, the first place if there are more. Null for a null and for a
/// value that is not in it, as a NaN never is.
[[nodiscard]] auto index_in(const ColResult& value, const ir::ValueList& list, std::size_t rows)
    -> std::expected<ComputedColumn, std::string>;

/// `__ibex_list_get(list, index)`: the value at each index, from 0, or from the end
/// where it is negative. Null for a null and where the list has none. The
/// dictionary of a Categorical result is the list, in its order.
[[nodiscard]] auto list_get(const ir::ValueList& list, const ColResult& index, std::size_t rows)
    -> std::expected<ComputedColumn, std::string>;

}  // namespace ibex::runtime
