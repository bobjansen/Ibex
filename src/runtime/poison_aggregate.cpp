// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Rule P5 for aggregates (SPEC.md 7.1, "Poison values"):
// a poisoned input row poisons its group's result of every aggregation that
// reads it. The aggregate kernels run unchanged and read a poisoned cell as
// the null it is stored as; this post-pass then visits only the poisoned
// rows, finds each one's group, and overwrites that group's result with a
// poisoned null.

#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <cstddef>
#include <expected>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "ibex/core/scalar_value.hpp"
#include "interpreter_internal.hpp"

namespace ibex::runtime {

namespace {

auto cell(const ColumnEntry& entry, std::size_t row) -> ScalarValue {
    ColResult column{entry.column.get()};
    column.validity = entry.validity.has_value() ? &*entry.validity : nullptr;
    return cell_value(column, row);
}

auto first_panic(const PoisonPtr& poison) -> std::string {
    return panic_error(panic_site(poison->sites.front()).message);
}

}  // namespace

auto poison_aggregate_groups(const Table& input, const std::vector<ir::ColumnRef>& group_by,
                             const std::vector<ir::AggSpec>& aggregations, Table& output)
    -> std::expected<void, std::string> {
    // A poisoned key would decide which group a row is in: collected.
    std::vector<const ColumnEntry*> in_keys;
    std::vector<const ColumnEntry*> out_keys;
    for (const auto& key : group_by) {
        const auto* in = input.find_entry(key.name);
        const auto* out = output.find_entry(key.name);
        if (in == nullptr || out == nullptr) {
            return std::unexpected("aggregate: key column '" + key.name + "' not found");
        }
        if (in->validity.poisoned()) {
            return std::unexpected(first_panic(in->validity.poison));
        }
        in_keys.push_back(in);
        out_keys.push_back(out);
    }
    // Each poisoned row's group, found by its key among the output rows. Only
    // poisoned rows are looked up, so a scan of the output per row is fine.
    std::map<PoisonRow, std::optional<std::size_t>> group_of;
    const auto find_group = [&](PoisonRow row) -> std::optional<std::size_t> {
        if (const auto it = group_of.find(row); it != group_of.end()) {
            return it->second;
        }
        std::optional<std::size_t> found;
        if (group_by.empty()) {
            found = output.rows() == 1 ? std::optional<std::size_t>{0} : std::nullopt;
        } else {
            std::vector<ScalarValue> key;
            key.reserve(in_keys.size());
            for (const auto* entry : in_keys) {
                key.push_back(cell(*entry, row));
            }
            for (std::size_t g = 0; g < output.rows() && !found.has_value(); ++g) {
                bool same = true;
                for (std::size_t k = 0; k < out_keys.size() && same; ++k) {
                    same = cell(*out_keys[k], g) == key[k];
                }
                if (same) {
                    found = g;
                }
            }
        }
        group_of.emplace(row, found);
        return found;
    };
    // Whether poisoned row `row` of `group` can change what `spec` returns.
    // Most aggregates read every row of the group. The endpoints read one: a
    // row after the one `first` returns (before the one `last` returns) is
    // never consulted, so its poison does not matter. `first_null`/`last_null`
    // read the group's first/last row, null or not.
    const auto relevant = [&](const ir::AggSpec& spec, const ColumnEntry& column, std::size_t group,
                              PoisonRow row) -> bool {
        const bool first = spec.func == ir::AggFunc::First || spec.func == ir::AggFunc::FirstNull;
        const bool last = spec.func == ir::AggFunc::Last || spec.func == ir::AggFunc::LastNull;
        if (!first && !last) {
            return true;
        }
        const bool skips_nulls = spec.func == ir::AggFunc::First || spec.func == ir::AggFunc::Last;
        const std::size_t total = column_size(*column.column);
        // Walk from the endpoint inwards to `row`: the first group member that
        // would be returned shadows it. A poisoned member is stored null, so
        // it never shadows a null-skipping endpoint, and any member shadows a
        // null-keeping one.
        const auto shadows = [&](std::size_t q) {
            if (find_group(static_cast<PoisonRow>(q)) != group) {
                return false;
            }
            return !skips_nulls || !std::holds_alternative<NullScalar>(cell(column, q));
        };
        if (first) {
            for (std::size_t q = 0; q < row; ++q) {
                if (shadows(q)) {
                    return false;
                }
            }
        } else {
            for (std::size_t q = total; q-- > static_cast<std::size_t>(row) + 1;) {
                if (shadows(q)) {
                    return false;
                }
            }
        }
        return true;
    };
    // Per output column, the poisoned groups and the panic of the first
    // poisoned row (in input order) of each.
    std::map<std::string, std::map<std::size_t, PanicSiteId>> poisoned;
    for (const auto& spec : aggregations) {
        for (const auto* column : {&spec.column, &spec.paired}) {
            if (column->name.empty()) {
                continue;
            }
            const auto* entry = input.find_entry(column->name);
            if (entry == nullptr || !entry->validity.poisoned()) {
                continue;
            }
            const auto& set = *entry->validity.poison;
            for (std::size_t i = 0; i < set.rows.size(); ++i) {
                const auto group = find_group(set.rows[i]);
                if (!group.has_value()) {
                    // No group to poison (a key that does not compare equal to
                    // itself): collected rather than dropped.
                    return std::unexpected(first_panic(entry->validity.poison));
                }
                if (!relevant(spec, *entry, *group, set.rows[i])) {
                    continue;
                }
                auto& sites = poisoned[spec.alias];
                const auto it = sites.find(*group);
                if (it == sites.end()) {
                    sites.emplace(*group, set.sites[i]);
                }
            }
        }
    }
    for (auto& [alias, sites] : poisoned) {
        const auto idx = output.index.find(alias);
        if (idx == output.index.end()) {
            return std::unexpected("aggregate: result column '" + alias + "' not found");
        }
        auto& validity = output.columns[idx->second].validity;
        if (!validity.has_value()) {
            validity.emplace(output.rows(), true);
        }
        PoisonSet set;
        for (const auto& [group, site] : sites) {
            validity->set(group, false);
            set.rows.push_back(static_cast<runtime::PoisonRow>(group));
            set.sites.push_back(site);
        }
        poison::add(validity.poison, poison::make(std::move(set)));
    }
    return {};
}

}  // namespace ibex::runtime
