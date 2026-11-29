// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <expected>
#include <optional>
#include <string>

namespace ibex::runtime {

/// Reduce stable sorted endpoints over resident groups. Declines when the
/// aggregate needs interior rows or pruning would retain too much input.
[[nodiscard]] auto try_ordered_endpoints(const ir::AggregateNode& agg, const ir::Node& child,
                                         const TableRegistry& registry,
                                         const ExecutionContext& exec)
    -> std::optional<std::expected<Table, std::string>>;

}  // namespace ibex::runtime
