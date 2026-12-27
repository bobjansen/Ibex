// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/runtime/interpreter.hpp>

#include <cstddef>
#include <optional>
#include <vector>

#include "interpreter_internal.hpp"

namespace ibex::runtime {

/// The first row of every key among the first `rows` rows of `keys`, as the
/// rows a filter keeps. Two keys are the same as in a grouping: null equals
/// null, NaN equals NaN, and -0.0 equals 0.0.
///
/// `workers` is a power of two; 1 runs on the calling thread. Nullopt when a
/// column has a type that cannot be compared in place, or there are more
/// columns or rows than the index can hold.
[[nodiscard]] auto first_row_of_each_key(const std::vector<const ColumnEntry*>& keys,
                                         std::size_t rows, std::size_t workers)
    -> std::optional<FilterSelection>;

}  // namespace ibex::runtime
