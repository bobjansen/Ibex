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
#include <vector>

#include "interpreter_internal.hpp"

namespace ibex::runtime {

enum class EndpointOutput { Broadcast, PerGroup };

/// Select the payload of the stable first or last row under a lexicographic
/// order. Empty partition metadata denotes one partition over the whole table.
[[nodiscard]] auto grouped_endpoint(const ir::CallExpr& call, const Table& input,
                                    std::span<const std::size_t> rows = {},
                                    std::span<const std::size_t> offsets = {},
                                    std::size_t workers = 1,
                                    EndpointOutput output = EndpointOutput::Broadcast)
    -> std::expected<ComputedColumn, std::string>;

/// Retain each group's first appearance and tied extremes when all endpoint
/// calls share one numeric order key. The caller has validated the payloads.
[[nodiscard]] auto prune_shared_endpoint_key(const Table& input,
                                             const std::vector<ir::FieldSpec>& fields,
                                             const std::vector<ir::ColumnRef>& groups,
                                             const ExecutionContext& exec) -> std::optional<Table>;

/// Match a grouped endpoint update whose results are immediately collapsed
/// by the same keys. The update input is evaluated exactly once.
[[nodiscard]] auto try_reduce_grouped_endpoints(const ir::AggregateNode& agg, const ir::Node& child,
                                                const TableRegistry& registry,
                                                const ScalarRegistry* scalars,
                                                const ExternRegistry* externs,
                                                const ExecutionContext& exec)
    -> std::optional<std::expected<Table, std::string>>;

/// Reduce stable sorted endpoints over resident groups. Declines when the
/// aggregate needs interior rows or pruning would retain too much input.
[[nodiscard]] auto try_ordered_endpoints(const ir::AggregateNode& agg, const ir::Node& child,
                                         const TableRegistry& registry,
                                         const ExecutionContext& exec)
    -> std::optional<std::expected<Table, std::string>>;

}  // namespace ibex::runtime
