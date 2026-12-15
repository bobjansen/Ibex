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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <robin_hood.h>
#include <source_location>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "ibex/core/scalar_value.hpp"
#include "interpreter_internal.hpp"
#include "reshape_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

namespace {

auto cell(const ColumnEntry& entry, std::size_t row) -> ScalarValue {
    ColResult column{entry.column.get()};
    column.validity = entry.validity.has_value() ? &*entry.validity : nullptr;
    return cell_value(column, row);
}

/// Groups by their key, as the aggregate groups them (a poisoned cell is the
/// null it is stored as).
template <typename V>
using GroupIndex = robin_hood::unordered_map<Key, V, KeyHash, KeyEq>;

auto first_panic(const PoisonPtr& poison,
                 std::source_location caller = std::source_location::current()) -> std::string {
    return operator_panic(poison->sites.front(), caller);
}

/// Overwrites each listed group's result (alias -> group -> panic) with a
/// poisoned null.
auto poison_results(const std::map<std::string, std::map<std::size_t, PanicSiteId>>& poisoned,
                    Table& output) -> std::expected<void, std::string> {
    for (const auto& [alias, sites] : poisoned) {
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
    return poison_results(poisoned, output);
}

auto poison_aggregate_recorded(const std::vector<RecordedAggregatePoison>& recorded,
                               const std::vector<ir::ColumnRef>& group_by,
                               const std::vector<ir::AggSpec>& aggregations, Table& output)
    -> std::expected<void, std::string> {
    std::vector<const ColumnEntry*> out_keys;
    for (const auto& key : group_by) {
        const auto* out = output.find_entry(key.name);
        if (out == nullptr) {
            return std::unexpected("aggregate: key column '" + key.name + "' not found");
        }
        out_keys.push_back(out);
    }
    // As `poison_aggregate_groups`, from the rows the input stream recorded
    // instead of from the whole input.
    const auto find_group = [&](const std::vector<ScalarValue>& key) -> std::optional<std::size_t> {
        if (group_by.empty()) {
            return output.rows() == 1 ? std::optional<std::size_t>{0} : std::nullopt;
        }
        for (std::size_t g = 0; g < output.rows(); ++g) {
            bool same = true;
            for (std::size_t k = 0; k < out_keys.size() && same; ++k) {
                same = cell(*out_keys[k], g) == key[k];
            }
            if (same) {
                return g;
            }
        }
        return std::nullopt;
    };
    std::map<std::string, std::map<std::size_t, PanicSiteId>> poisoned;
    for (const auto& spec : aggregations) {
        for (const auto* column : {&spec.column, &spec.paired}) {
            if (column->name.empty()) {
                continue;
            }
            std::optional<PanicSiteId> first;
            for (const auto& row : recorded) {
                if (row.column != column->name) {
                    continue;
                }
                if (!first.has_value()) {
                    first = row.site;
                }
                const auto group = find_group(row.key);
                if (!group.has_value()) {
                    return std::unexpected(operator_panic(*first));
                }
                poisoned[spec.alias].emplace(*group, row.site);
            }
        }
    }
    return poison_results(poisoned, output);
}

namespace {

/// Poison `cells` (row -> site) of `entry`; a cell already poisoned keeps its
/// site.
void poison_cells(ColumnEntry& entry, const std::map<std::size_t, PanicSiteId>& cells,
                  std::size_t rows) {
    if (cells.empty()) {
        return;
    }
    std::map<std::size_t, PanicSiteId> merged = cells;
    if (entry.validity.poisoned()) {
        const PoisonSet& before = *entry.validity.poison;
        for (std::size_t i = 0; i < before.rows.size(); ++i) {
            merged.insert_or_assign(static_cast<std::size_t>(before.rows[i]), before.sites[i]);
        }
    }
    if (!entry.validity.has_value()) {
        entry.validity.emplace(rows, true);
    }
    PoisonSet set;
    set.rows.reserve(merged.size());
    set.sites.reserve(merged.size());
    for (const auto& [row, site] : merged) {
        entry.validity->set(row, false);
        set.rows.push_back(static_cast<PoisonRow>(row));
        set.sites.push_back(site);
    }
    entry.validity.poison = poison::make(std::move(set));
}

/// `cells` (row -> site) as a poison set.
auto marks(const std::map<std::size_t, PanicSiteId>& cells) -> PoisonPtr {
    PoisonSet set;
    for (const auto& [row, site] : cells) {
        set.rows.push_back(static_cast<PoisonRow>(row));
        set.sites.push_back(site);
    }
    return poison::make(std::move(set));
}

}  // namespace

auto aggregate_with_poisoned_keys(const Table& input, const std::vector<ir::ColumnRef>& group_by,
                                  const std::vector<ir::AggSpec>& aggregations,
                                  const ExecutionContext& exec)
    -> std::expected<std::optional<Table>, std::string> {
    const std::vector<std::uint64_t> unknown = rows_with_poisoned_keys(input, group_by);
    if (unknown.empty()) {
        return std::nullopt;
    }
    std::vector<std::uint64_t> known;
    known.reserve(input.rows() - unknown.size());
    for (std::size_t row = 0, next = 0; row < input.rows(); ++row) {
        if (next < unknown.size() && unknown[next] == row) {
            ++next;
        } else {
            known.push_back(row);
        }
    }
    // The groups of the rows whose keys are known, with rule P5.
    const Table clean = gather_rows(input, known);
    auto output = aggregate_table(clean, group_by, aggregations, &exec);
    if (!output.has_value()) {
        return std::unexpected(std::move(output.error()));
    }
    if (auto poisoned = poison_aggregate_groups(clean, group_by, aggregations, *output);
        !poisoned.has_value()) {
        return std::unexpected(std::move(poisoned.error()));
    }
    auto expanded = expand_poisoned_keys(std::move(*output), gather_rows(input, unknown), group_by,
                                         aggregations, exec);
    if (!expanded.has_value()) {
        return std::unexpected(std::move(expanded.error()));
    }
    return std::optional<Table>{std::move(*expanded)};
}

auto rows_with_poisoned_keys(const Table& input, const std::vector<ir::ColumnRef>& group_by)
    -> std::vector<std::uint64_t> {
    std::vector<std::uint64_t> rows;
    for (const auto& key : group_by) {
        const auto* entry = input.find_entry(key.name);
        if (entry == nullptr || !entry->validity.poisoned()) {
            continue;
        }
        for (const auto row : entry->validity.poison->rows) {
            rows.push_back(static_cast<std::uint64_t>(row));
        }
    }
    std::ranges::sort(rows);
    const auto [first, last] = std::ranges::unique(rows);
    rows.erase(first, last);
    return rows;
}

auto expand_poisoned_keys(Table output, const Table& unknown,
                          const std::vector<ir::ColumnRef>& group_by,
                          const std::vector<ir::AggSpec>& aggregations,
                          const ExecutionContext& exec) -> std::expected<Table, std::string> {
    if (unknown.rows() == 0) {
        return output;
    }
    // Each row's first poisoned key (the leftmost).
    std::vector<std::optional<PanicSiteId>> sites(unknown.rows());
    std::vector<const ColumnEntry*> keys;
    keys.reserve(group_by.size());
    for (const auto& key : group_by) {
        const auto* entry = unknown.find_entry(key.name);
        if (entry == nullptr) {
            return std::unexpected("aggregate: key column '" + key.name + "' not found");
        }
        keys.push_back(entry);
        if (!entry->validity.poisoned()) {
            continue;
        }
        const PoisonSet& poison = *entry->validity.poison;
        for (std::size_t at = 0; at < poison.rows.size(); ++at) {
            auto& site = sites[static_cast<std::size_t>(poison.rows[at])];
            if (!site.has_value()) {
                site = poison.sites[at];
            }
        }
    }
    const auto key_poisoned = [&](std::size_t k, std::size_t row) {
        return keys[k]->validity.poisoned() && keys[k]->validity.poison->site_of(row).has_value();
    };
    // Every row of `unknown` has a poisoned key, so each has a site.
    const auto site_at = [&](std::size_t row) -> PanicSiteId {
        if (!sites[row].has_value()) {
            invariant_violation("aggregate: a row with an unknown key has no panic site");
        }
        return *sites[row];
    };
    const auto key_site = [&](std::size_t k, std::size_t row) -> PanicSiteId {
        const auto site = keys[k]->validity.poison->site_of(row);
        if (!site.has_value()) {
            invariant_violation("aggregate: a poisoned key cell has no panic site");
        }
        return *site;
    };
    // A row whose key is poisoned may belong to any group that agrees with it
    // on its known keys: every result of such a group is poisoned.
    std::vector<const ColumnEntry*> out_keys;
    out_keys.reserve(group_by.size());
    for (const auto& key : group_by) {
        out_keys.push_back(output.find_entry(key.name));
    }
    // Rows that agree on which keys are poisoned and on the others match the
    // same groups, so only the first of them is looked up: the work is
    // bounded by the groups times the distinct patterns, not by the rows.
    std::map<std::vector<bool>, GroupIndex<std::size_t>> firsts;
    for (std::size_t row = 0; row < unknown.rows(); ++row) {
        std::vector<bool> mask(keys.size());
        Key known;
        for (std::size_t k = 0; k < keys.size(); ++k) {
            mask[k] = key_poisoned(k, row);
            if (!mask[k]) {
                push_key_value(known, *keys[k], row);
            }
        }
        firsts[mask].try_emplace(std::move(known), row);
    }
    std::map<std::size_t, std::size_t> candidate_rows;  // group -> its first row
    for (const auto& [mask, rows_by_known] : firsts) {
        GroupIndex<std::vector<std::size_t>> groups;
        for (std::size_t g = 0; g < output.rows(); ++g) {
            Key known;
            for (std::size_t k = 0; k < keys.size(); ++k) {
                if (!mask[k]) {
                    push_key_value(known, *out_keys[k], g);
                }
            }
            groups[std::move(known)].push_back(g);
        }
        for (const auto& [known, row] : rows_by_known) {
            const auto found = groups.find(known);
            if (found == groups.end()) {
                continue;
            }
            for (const auto g : found->second) {
                auto [at, inserted] = candidate_rows.try_emplace(g, row);
                if (!inserted && row < at->second) {
                    at->second = row;
                }
            }
        }
    }
    std::map<std::size_t, PanicSiteId> candidates;
    for (const auto& [g, row] : candidate_rows) {
        candidates.emplace(g, site_at(row));
    }
    for (const auto& spec : aggregations) {
        if (const auto idx = output.index.find(spec.alias); idx != output.index.end()) {
            poison_cells(output.columns[idx->second], candidates, output.rows());
        }
    }
    // Or to a group of its own, which may or may not exist: one row per such
    // group, its unknown keys and its results poisoned, kept as a row that
    // may not exist and whose place is unknown (its `RowState`). The
    // poisoned keys compare as nulls here.
    Table stripped = unknown;
    for (auto& entry : stripped.columns) {
        entry.validity.poison = nullptr;
    }
    auto own = aggregate_table(stripped, group_by, aggregations, &exec);
    if (!own.has_value()) {
        return std::unexpected(std::move(own.error()));
    }
    for (auto& entry : own->columns) {
        entry.validity.poison = nullptr;
    }
    std::vector<const ColumnEntry*> own_keys;
    own_keys.reserve(group_by.size());
    for (const auto& key : group_by) {
        own_keys.push_back(own->find_entry(key.name));
    }
    GroupIndex<std::size_t> own_group_of;
    for (std::size_t g = 0; g < own->rows(); ++g) {
        Key key;
        key.values.reserve(keys.size());
        for (const auto* entry : own_keys) {
            push_key_value(key, *entry, g);
        }
        own_group_of.try_emplace(std::move(key), g);
    }
    std::map<std::size_t, PanicSiteId> own_rows;
    std::vector<std::map<std::size_t, PanicSiteId>> own_key_cells(keys.size());
    for (std::size_t row = 0; row < unknown.rows(); ++row) {
        Key key;
        key.values.reserve(keys.size());
        for (const auto* entry : keys) {
            push_key_value(key, *entry, row);
        }
        const auto found = own_group_of.find(key);
        if (found == own_group_of.end()) {
            continue;
        }
        const std::size_t g = found->second;
        own_rows.try_emplace(g, site_at(row));
        for (std::size_t k = 0; k < keys.size(); ++k) {
            if (key_poisoned(k, row)) {
                own_key_cells[k].try_emplace(g, key_site(k, row));
            }
        }
    }
    for (std::size_t k = 0; k < group_by.size(); ++k) {
        if (const auto idx = own->index.find(group_by[k].name); idx != own->index.end()) {
            poison_cells(own->columns[idx->second], own_key_cells[k], own->rows());
        }
    }
    for (const auto& spec : aggregations) {
        if (const auto idx = own->index.find(spec.alias); idx != own->index.end()) {
            poison_cells(own->columns[idx->second], own_rows, own->rows());
        }
    }
    // A group of its own may not exist, and where it is is unknown.
    own->row_state = {.poisoned = marks(own_rows), .unplaced = marks(own_rows)};
    // Their own groups first, as a sort puts its unplaced rows.
    const std::vector<const Table*> parts{&*own, &output};
    auto joined = rbind_table(parts);
    if (!joined.has_value()) {
        return std::unexpected(std::move(joined.error()));
    }
    return std::move(*joined);
}

}  // namespace ibex::runtime
