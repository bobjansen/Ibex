// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <cstddef>
#include <expected>
#include <optional>
#include <span>
#include <string>

#include "interpreter_internal.hpp"

namespace ibex::runtime {

/// Broadcast the payload of the stable first or last row under a lexicographic
/// order. Empty partition metadata denotes one partition over the whole table.
[[nodiscard]] auto grouped_endpoint(const ir::CallExpr& call, const Table& input,
                                    std::span<const std::size_t> rows = {},
                                    std::span<const std::size_t> offsets = {},
                                    std::size_t workers = 1)
    -> std::expected<ComputedColumn, std::string>;

/// Reduce stable sorted endpoints over resident groups. Declines when the
/// aggregate needs interior rows or pruning would retain too much input.
[[nodiscard]] auto try_ordered_endpoints(const ir::AggregateNode& agg, const ir::Node& child,
                                         const TableRegistry& registry,
                                         const ExecutionContext& exec)
    -> std::optional<std::expected<Table, std::string>>;

}  // namespace ibex::runtime
