// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include "ordered_endpoints.hpp"

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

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
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {
namespace {

constexpr auto no_row = std::numeric_limits<std::size_t>::max();

struct StableEnds {
    std::size_t first;
    std::size_t last;

    // A separate non-explicit default constructor: MSVC's std::array<T, 0>
    // copy-list-initializes its placeholder element.
    StableEnds() : StableEnds(no_row) {}
    explicit StableEnds(std::size_t row) : first(row), last(row) {}

    void observe(std::size_t row, const auto& less) {
        if (less(row, first))
            first = row;
        else if (!less(row, last))
            last = row;
    }
    void append(std::vector<std::size_t>& rows) const {
        rows.push_back(first);
        if (last != first)
            rows.push_back(last);
    }
};

// The group result is in original first-appearance order. Either end of a
// tied extremum can win when reductions choose their directions independently.
struct MixedEnds {
    std::size_t first;
    std::size_t min_first;
    std::size_t min_last;
    std::size_t max_first;
    std::size_t max_last;

    MixedEnds() : MixedEnds(no_row) {}
    explicit MixedEnds(std::size_t row)
        : first(row), min_first(row), min_last(row), max_first(row), max_last(row) {}

    void observe(std::size_t row, const auto& compare) {
        const int lo = compare(row, min_first);
        if (lo <= 0) {
            min_last = row;
            if (lo < 0)
                min_first = row;
        }
        const int hi = compare(row, max_first);
        if (hi >= 0) {
            max_last = row;
            if (hi > 0)
                max_first = row;
        }
    }
    void append(std::vector<std::size_t>& rows) const {
        rows.insert(rows.end(), {first, min_first, min_last, max_first, max_last});
    }
};

constexpr std::size_t dense_group_slots = 256;

// A pair of physical category codes may distinguish two equal labels. This
// only retains extra candidates: final grouping compares the gathered labels.
struct EndpointPairHash {
    template <typename A, typename B>
    auto operator()(const std::pair<A, B>& key) const noexcept -> std::size_t {
        const std::array words{robin_hood::hash<A>{}(key.first), robin_hood::hash<B>{}(key.second)};
        return robin_hood::hash_bytes(words.data(), sizeof(words));
    }
};

template <typename Ends, bool DenseCodes = false, typename KeyAt, typename Compare,
          typename GroupValue = std::invoke_result_t<KeyAt, std::size_t>,
          typename Hash = robin_hood::hash<GroupValue>>
auto endpoint_candidates(const Table& input, const ValidityBitmap* validity, const KeyAt& key_at,
                         const ExecutionContext& exec, const Compare& compare, Hash hash = {})
    -> std::optional<std::vector<std::size_t>> {
    std::vector<std::size_t> candidates;
    std::mutex mutex;
    bool declined = false;
    for_row_ranges(&exec, input.rows(), [&](std::size_t begin, std::size_t end) {
        // Keep frequent integer pairs in a small direct-mapped table. A
        // colliding pair goes to the exact-key map for the rest of the range.
        constexpr bool integer_pair =
            std::is_same_v<GroupValue, std::pair<std::int64_t, std::int64_t>>;
        constexpr std::size_t dense_slots =
            integer_pair ? 1024 : (std::is_integral_v<GroupValue> ? dense_group_slots : 0);
        // NOLINTNEXTLINE(misc-const-correctness)
        std::array<Ends, dense_slots> dense;
        // NOLINTNEXTLINE(misc-const-correctness)
        std::array<GroupValue, integer_pair ? dense_slots : 0> tags;
        robin_hood::unordered_flat_map<GroupValue, Ends, Hash> sparse(0, hash);
        Ends null_group;
        std::size_t distinct = 0;
        const auto slot = [&](GroupValue key) -> Ends& {
            if constexpr (DenseCodes) {
                return dense[static_cast<std::size_t>(key)];
            } else if constexpr (std::is_integral_v<GroupValue>) {
                const auto index = static_cast<std::uint64_t>(key);
                if (index < dense.size()) {
                    return dense[static_cast<std::size_t>(index)];
                }
            } else if constexpr (integer_pair) {
                const auto index = ((static_cast<std::uint64_t>(key.first) * 257U) +
                                    static_cast<std::uint64_t>(key.second)) %
                                   dense_slots;
                if (dense[index].first == no_row) {
                    tags[index] = key;
                    return dense[index];
                }
                if (tags[index] == key)
                    return dense[index];
            }
            return sparse[key];
        };
        for (auto row = begin; row < end; ++row) {
            auto& ends = validity && !(*validity)[row] ? null_group : slot(key_at(row));
            if (ends.first == no_row) {
                ++distinct;
                // A nearly unique prefix is enough to decline a composite
                // scan before populating a map proportional to the range.
                const bool sparse_pair = std::is_same_v<Hash, EndpointPairHash> &&
                                         distinct == 1024 && row - begin < 1088;
                if (distinct > (end - begin) / 8 || sparse_pair) {
                    const std::scoped_lock lock(mutex);
                    declined = true;
                    return;
                }
                ends = Ends(row);
                continue;
            }
            ends.observe(row, compare);
        }
        const std::scoped_lock lock(mutex);
        const auto append = [&](const Ends& ends) {
            if (ends.first == no_row) {
                return;
            }
            ends.append(candidates);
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
    if constexpr (std::is_same_v<Ends, MixedEnds>)
        candidates.erase(std::ranges::unique(candidates).begin(), candidates.end());
    return candidates;
}

// Dispatch the physical reader once, outside the row loop.
auto with_endpoint_group(const ColumnEntry& group, const auto& scan)
    -> std::optional<std::vector<std::size_t>> {
    if (const auto* ids = std::get_if<Column<std::int64_t>>(group.column.get()))
        return scan(value_reader(*ids));
    if (const auto* cats = std::get_if<Column<Categorical>>(group.column.get()))
        return scan(IntegerView(cats->codes_data()));
    if (const auto* strings = std::get_if<Column<std::string>>(group.column.get()))
        return scan(*strings);
    return std::nullopt;
}

template <typename Ends, typename Compare>
auto scan_endpoint_groups(const Table& input, const ColumnEntry& group,
                          const ExecutionContext& exec, const Compare& compare)
    -> std::optional<std::vector<std::size_t>> {
    // A small resident dictionary proves that every valid code fits a slot.
    // Null rows bypass the lookup before their code is read.
    if (const auto* cats = std::get_if<Column<Categorical>>(group.column.get());
        cats && cats->dictionary_size() != 0 && cats->dictionary_size() <= dense_group_slots) {
        const auto* codes = cats->codes_data();
        return endpoint_candidates<Ends, true>(
            input, group.validity ? &*group.validity : nullptr,
            [codes](std::size_t row) { return codes[row]; }, exec, compare);
    }
    return with_endpoint_group(group, [&](const auto& groups) {
        return endpoint_candidates<Ends>(
            input, group.validity ? &*group.validity : nullptr,
            [&](std::size_t row) { return groups[row]; }, exec, compare);
    });
}

}  // namespace

auto prune_shared_endpoint_key(const Table& input, const std::vector<ir::FieldSpec>& fields,
                               const std::vector<ir::ColumnRef>& groups,
                               const ExecutionContext& exec) -> std::optional<Table> {
    if (groups.empty() || groups.size() > 2 || input.rows() < exec.parallel_min_rows)
        return std::nullopt;
    const auto& group = *input.find_entry(groups.front().name);
    const auto* second = groups.size() == 2 ? input.find_entry(groups.back().name) : nullptr;
    if (second && (group.validity || second->validity))
        return std::nullopt;
    const ColumnEntry* key = nullptr;
    auto needed = groups;
    const auto keep = [&](const ir::ColumnRef& col) {
        if (std::ranges::find(needed, col.name, &ir::ColumnRef::name) == needed.end())
            needed.push_back(col);
    };
    for (const auto& field : fields) {
        const auto& call = std::get<ir::CallExpr>(field.expr.node);
        if (call.args.size() != 4)
            return std::nullopt;
        const auto* ordered = ir::as_column_ref(*call.args[2]);
        const auto* col = ordered ? input.find_entry(ordered->name) : nullptr;
        if (!col || col->validity || (key && key != col))
            return std::nullopt;
        key = col;
        keep(*ordered);
        keep(*ir::as_column_ref(*call.args[0]));
    }
    const auto scan = [&](const auto& values, const auto& cmp) {
        const auto compare = [&](std::size_t a, std::size_t b) {
            return cmp(values[a], values[b]);
        };
        if (!second)
            return scan_endpoint_groups<MixedEnds>(input, group, exec, compare);
        return with_endpoint_group(group, [&](const auto& left) {
            return with_endpoint_group(*second, [&](const auto& right) {
                return endpoint_candidates<MixedEnds>(
                    input, nullptr,
                    [&](std::size_t row) { return std::pair{left[row], right[row]}; }, exec,
                    compare, EndpointPairHash{});
            });
        });
    };
    std::optional<std::vector<std::size_t>> candidates;
    if (const auto* ints = std::get_if<Column<std::int64_t>>(key->column.get())) {
        candidates = scan(value_reader(*ints), [](auto a, auto b) { return (a > b) - (a < b); });
    } else if (const auto* floats = std::get_if<Column<double>>(key->column.get())) {
        candidates = scan(value_reader(*floats), order_compare_double);
    }
    if (!candidates)
        return std::nullopt;
    // Each retained column was resolved by the endpoint matcher.
    Table selected;
    for (const auto& col : needed)
        selected.add_column_from(col.name, *input.find_entry(col.name));
    return gather_rows(selected, *candidates);
}

auto grouped_endpoint(const ir::CallExpr& call, const Table& input,
                      std::span<const std::size_t> rows, std::span<const std::size_t> offsets,
                      std::size_t workers, EndpointOutput output)
    -> std::expected<ComputedColumn, std::string> {
    if (call.args.size() < 4 || call.args.size() % 2 != 0)
        return std::unexpected("expected a payload, endpoint and pairs of order keys and flags");
    const auto column = [&](std::size_t i) {
        const auto* ref = ir::as_column_ref(*call.args[i]);
        return ref ? input.find_entry(ref->name) : nullptr;
    };
    const auto integer = [&](std::size_t i) {
        const auto* lit = std::get_if<ir::Literal>(&call.args[i]->node);
        return lit ? std::get_if<std::int64_t>(&lit->value) : nullptr;
    };
    const auto* payload = column(0);
    const auto* last = integer(1);
    if (!payload || !last || (*last != 0 && *last != 1))
        return std::unexpected("invalid ordered endpoint payload or direction");

    using Compare = std::function<int(std::size_t, std::size_t)>;
    std::vector<Compare> keys;
    for (std::size_t i = 2; i < call.args.size(); i += 2) {
        const auto* key = column(i);
        const auto* flags = integer(i + 1);
        if (!key || !flags || *flags < 0 || *flags > 3)
            return std::unexpected("invalid ordered endpoint key or sort options");
        const bool descending = (*flags & 1) != 0;
        const bool nulls_last = (*flags & 2) != 0;
        std::visit(
            [&](const auto& values) {
                keys.emplace_back(
                    [&values, key, descending, nulls_last](std::size_t a, std::size_t b) {
                        if (key->validity) {
                            const bool an = is_null(*key, a);
                            const bool bn = is_null(*key, b);
                            if (an || bn)
                                return an == bn ? 0 : (an == nulls_last ? 1 : -1);
                        }
                        const auto lhs = values[a];
                        const auto rhs = values[b];
                        int cmp = 0;
                        if constexpr (std::is_same_v<decltype(lhs), const double>)
                            cmp = order_compare_double(lhs, rhs);
                        else
                            cmp = (lhs > rhs) - (lhs < rhs);
                        return descending ? -cmp : cmp;
                    });
            },
            std::as_const(*key->column));
    }

    const auto n = input.rows();
    const auto groups = offsets.empty() ? std::size_t{1} : offsets.size() - 1;
    std::vector<std::size_t> winners(output == EndpointOutput::PerGroup ? groups : n);
    const auto row_at = [&](std::size_t pos) { return offsets.empty() ? pos : rows[pos]; };
    const auto scan = [&](std::size_t group) {
        const auto begin = offsets.empty() ? 0 : offsets[group];
        const auto end = offsets.empty() ? n : offsets[group + 1];
        if (begin == end)
            return;
        auto winner = row_at(begin);
        for (auto pos = begin + 1; pos < end; ++pos) {
            const auto row = row_at(pos);
            int cmp = 0;
            for (const auto& key : keys) {
                cmp = key(row, winner);
                if (cmp != 0)
                    break;
            }
            // CSR rows retain input order, so the last endpoint replaces a tie.
            if (*last ? cmp >= 0 : cmp < 0)
                winner = row;
        }
        if (is_null(*payload, winner))
            winner = n;
        if (output == EndpointOutput::PerGroup) {
            winners[group] = winner;
        } else {
            for (auto pos = begin; pos < end; ++pos)
                winners[row_at(pos)] = winner;
        }
    };
    workers = std::min(workers, groups);
    if (workers > 1) {
        auto batch = process_worker_pool().submit(workers, [&](std::size_t w) {
            for (auto g = w; g < groups; g += workers)
                scan(g);
        });
        batch.wait();
    } else {
        for (std::size_t g = 0; g < groups; ++g)
            scan(g);
    }
    auto [out, validity] =
        gather_column_with_nulls(*payload->column, winners.data(), winners.size(),
                                 payload->validity ? std::optional{n} : std::nullopt, nullptr);
    return ComputedColumn{.column = std::move(out),
                          .validity = Nullness::fresh(std::move(validity))};
}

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
    const auto scan_keys = [&](const auto& values, const auto& before_value) {
        const auto less = [&, ascending = key.ascending](std::size_t a, std::size_t b) {
            return ascending ? before_value(values[a], values[b])
                             : before_value(values[b], values[a]);
        };
        if (!ordered->validity)
            return scan_endpoint_groups<StableEnds>(input, *group, exec, less);
        return scan_endpoint_groups<StableEnds>(
            input, *group, exec, [&, nulls_first = key.nulls_first](std::size_t a, std::size_t b) {
                const bool a_null = is_null(*ordered, a);
                const bool b_null = is_null(*ordered, b);
                if (a_null || b_null)
                    return a_null != b_null && a_null == nulls_first;
                return less(a, b);
            });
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
