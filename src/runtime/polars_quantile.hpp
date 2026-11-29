// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen
#pragma once

#include <cstddef>
#include <expected>
#include <span>
#include <string>

#include "interpreter_internal.hpp"

namespace ibex::runtime {
[[nodiscard]] auto polars_temporal_quantile(const ir::CallExpr& call, const Table& input,
                                            std::span<const std::size_t> rows = {},
                                            std::span<const std::size_t> offsets = {})
    -> std::expected<ComputedColumn, std::string>;
}  // namespace ibex::runtime
