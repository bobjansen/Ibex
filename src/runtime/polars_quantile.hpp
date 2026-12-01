// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen
#pragma once

#include <cstddef>
#include <expected>
#include <span>
#include <string>

#include "interpreter_internal.hpp"

namespace ibex::runtime {
/// Polars' `quantile(q, method)` of an Int64 or Float64 column, broadcast to
/// each row of its group (`offsets` over `rows`), or of the whole column
/// without them. Arguments: the column, q, and the method index (nearest,
/// lower, higher, linear, midpoint, equiprobable). Float64 result; nulls are
/// skipped, NaN sorts last and counts, and an all-null group gives null.
[[nodiscard]] auto polars_numeric_quantile(const ir::CallExpr& call, const Table& input,
                                           std::span<const std::size_t> rows = {},
                                           std::span<const std::size_t> offsets = {})
    -> std::expected<ComputedColumn, std::string>;
[[nodiscard]] auto polars_temporal_quantile(const ir::CallExpr& call, const Table& input,
                                            std::span<const std::size_t> rows = {},
                                            std::span<const std::size_t> offsets = {})
    -> std::expected<ComputedColumn, std::string>;
}  // namespace ibex::runtime
