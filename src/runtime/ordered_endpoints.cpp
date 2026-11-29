// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen

#include "ordered_endpoints.hpp"

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <mutex>
#include <optional>
#include <robin_hood.h>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {
namespace {

// Keep both ends of each group's stable order in each worker range. Ordering
// only these candidates gives the same first/last payloads AND the same
// order of first group occurrences as ordering the complete input.
template <typename Groups, typename Less>
auto endpoint_candidates(const Table& input, const ColumnEntry& group, const Groups& groups,
                         const ExecutionContext& exec, const Less& less)
    -> std::optional<std::vector<std::size_t>> {
    struct Ends {
        std::size_t first = std::numeric_limits<std::size_t>::max();
        std::size_t last = 0;
    };
    using GroupValue = std::remove_cvref_t<decltype(groups[0])>;
    std::vector<std::size_t> candidates;
    std::mutex mutex;
    bool declined = false;
    for_row_ranges(&exec, input.rows(), [&](std::size_t begin, std::size_t end) {
        // Small nonnegative integers and category codes can index their slots
        // directly. Other keys share the ordinary hash path.
        // Only integral-key instantiations write the direct slots.
        // NOLINTNEXTLINE(misc-const-correctness)
        std::array<Ends, std::is_integral_v<GroupValue> ? 256 : 0> dense{};
        robin_hood::unordered_flat_map<GroupValue, Ends> sparse;
        Ends null_group;
        std::size_t distinct = 0;
        const auto slot = [&](GroupValue key) -> Ends& {
            if constexpr (std::is_integral_v<GroupValue>) {
                const auto index = static_cast<std::uint64_t>(key);
                if (index < dense.size()) {
                    return dense[static_cast<std::size_t>(index)];
                }
            }
            return sparse[key];
        };
        for (auto row = begin; row < end; ++row) {
            auto& ends = is_null(group, row) ? null_group : slot(groups[row]);
            if (ends.first == std::numeric_limits<std::size_t>::max()) {
                // High cardinality leaves little to prune. Use the regular
                // sort before spending a full table's worth of hash state.
                if (++distinct > (end - begin) / 8) {
                    const std::scoped_lock lock(mutex);
                    declined = true;
                    return;
                }
                ends = Ends{.first = row, .last = row};
                continue;
            }
            if (less(row, ends.first)) {
                ends.first = row;
            } else if (!less(row, ends.last)) {
                ends.last = row;
            }
        }
        const std::scoped_lock lock(mutex);
        const auto append = [&](const Ends& ends) {
            if (ends.first == std::numeric_limits<std::size_t>::max()) {
                return;
            }
            candidates.push_back(ends.first);
            if (ends.last != ends.first) {
                candidates.push_back(ends.last);
            }
        };
        for (const auto& ends : dense) {
            append(ends);
        }
        for (const auto& entry : sparse) {
            append(entry.second);
        }
        append(null_group);
    });
    if (declined) {
        return std::nullopt;
    }
    // The subsequent stable sort must see tied candidates in input order,
    // regardless of hash iteration order and worker completion order.
    std::ranges::sort(candidates);
    return candidates;
}

}  // namespace

auto try_ordered_endpoints(const ir::AggregateNode& agg, const ir::Node& child,
                           const TableRegistry& registry, const ExecutionContext& exec)
    -> std::optional<std::expected<Table, std::string>> {
    if (agg.group_by().size() != 1 ||
        !std::ranges::all_of(agg.aggregations(), [](const ir::AggSpec& spec) {
            return spec.func == ir::AggFunc::FirstNull || spec.func == ir::AggFunc::LastNull;
        })) {
        return std::nullopt;
    }
    // Projection pruning can put the aggregate's payload projection on
    // either side of Order, depending on whether it retains the sort key.
    const auto* after =
        child.kind() == ir::NodeKind::Project ? &ir::node_cast<ir::ProjectNode>(child) : nullptr;
    const auto& ordered_child =
        after && after->children().size() == 1 ? *after->children().front() : child;
    if (ordered_child.kind() != ir::NodeKind::Order) {
        return std::nullopt;
    }
    const auto& order = ir::node_cast<ir::OrderNode>(ordered_child);
    if (order.keys().size() != 1 || order.children().size() != 1) {
        return std::nullopt;
    }
    const auto& source = *order.children().front();
    const auto* before =
        source.kind() == ir::NodeKind::Project ? &ir::node_cast<ir::ProjectNode>(source) : nullptr;
    const auto& scan_node =
        before && before->children().size() == 1 ? *before->children().front() : source;
    if (scan_node.kind() != ir::NodeKind::Scan) {
        return std::nullopt;
    }
    const auto& scan = ir::node_cast<ir::ScanNode>(scan_node);
    const auto found = registry.find(scan.source_name());
    if (scan.ascribed_schema() || found == registry.end()) {
        return std::nullopt;
    }
    if (found->second.time_index() || !found->second.properties().grouped_by().empty()) {
        return std::nullopt;
    }
    std::optional<Table> projected;
    if (before) {
        auto table = project_table(found->second, before->columns());
        if (!table) {
            return std::unexpected(table.error());
        }
        projected = std::move(*table);
    }
    const auto& input = projected ? *projected : found->second;
    if (input.rows() < 8) {
        return std::nullopt;
    }
    const auto& key = order.keys().front();
    const auto* group = input.find_entry(agg.group_by().front().name);
    const auto* ordered = input.find_entry(key.name);
    if (!group || !ordered) {
        return std::nullopt;
    }
    const auto scan_keys =
        [&](const auto& values,
            const auto& before_value) -> std::optional<std::vector<std::size_t>> {
        const auto less = [&](std::size_t a, std::size_t b) {
            if (ordered->validity) {
                const bool a_null = is_null(*ordered, a);
                const bool b_null = is_null(*ordered, b);
                if (a_null || b_null) {
                    return a_null != b_null && a_null == key.nulls_first;
                }
            }
            return key.ascending ? before_value(values[a], values[b])
                                 : before_value(values[b], values[a]);
        };
        if (const auto* ids = std::get_if<Column<std::int64_t>>(group->column.get())) {
            return endpoint_candidates(input, *group, value_reader(*ids), exec, less);
        }
        if (const auto* cats = std::get_if<Column<Categorical>>(group->column.get())) {
            return endpoint_candidates(input, *group, IntegerView(cats->codes_data()), exec, less);
        }
        if (const auto* strings = std::get_if<Column<std::string>>(group->column.get())) {
            return endpoint_candidates(input, *group, *strings, exec, less);
        }
        return std::nullopt;
    };
    auto candidates = std::visit(
        [&](const auto& column) {
            using Col = std::decay_t<decltype(column)>;
            if constexpr (std::is_same_v<Col, Column<double>>) {
                return scan_keys(value_reader(column), order_less_double);
            } else if constexpr (std::is_same_v<Col, Column<std::int64_t>>) {
                return scan_keys(value_reader(column), std::less<>{});
            } else {
                return scan_keys(column, std::less<>{});
            }
        },
        std::as_const(*ordered->column));
    if (!candidates) {
        return std::nullopt;
    }
    auto sorted = order_table(gather_rows(input, *candidates), order.keys(), exec);
    if (!sorted) {
        return std::unexpected(sorted.error());
    }
    if (after) {
        sorted = project_table(*sorted, after->columns());
        if (!sorted) {
            return std::unexpected(sorted.error());
        }
    }
    return aggregate_table(*sorted, agg.group_by(), agg.aggregations(), &exec);
}

}  // namespace ibex::runtime
