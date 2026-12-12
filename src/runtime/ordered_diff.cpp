// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <numeric>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"
#include "polars_rolling.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

auto ordered_diff_column(const ir::CallExpr& call, const Table& input, RollingPartitions partitions)
    -> std::expected<ComputedColumn, std::string> {
    if (call.args.size() < 3 || call.args.size() % 2 != 1)
        return std::unexpected("ordered diff requires a price and pairs of order keys and flags");
    const auto column = [&](std::size_t i) {
        const auto* ref = ir::as_column_ref(*call.args[i]);
        return ref ? input.find_entry(ref->name) : nullptr;
    };
    const auto* price = column(0);
    const auto* values = price ? std::get_if<Column<double>>(price->column.get()) : nullptr;
    if (!values)
        return std::unexpected("ordered diff requires a Float64 column");
    struct Key {
        IntegerView values;
        const ValidityBitmap* valid;
        bool descending;
        bool nulls_last;
    };
    std::vector<Key> keys;
    for (std::size_t i = 1; i < call.args.size(); i += 2) {
        const auto* entry = column(i);
        const auto* ints = entry ? std::get_if<Column<std::int64_t>>(entry->column.get()) : nullptr;
        const auto* lit = std::get_if<ir::Literal>(&call.args[i + 1]->node);
        const auto* flags = lit ? std::get_if<std::int64_t>(&lit->value) : nullptr;
        if (!ints || !flags || *flags < 0 || *flags > 3)
            return std::unexpected("ordered diff requires Int64 order keys and valid sort flags");
        keys.push_back({.values = ints->integer_view(),
                        .valid = entry->validity ? &*entry->validity : nullptr,
                        .descending = (*flags & 1) != 0,
                        .nulls_last = (*flags & 2) != 0});
    }

    std::ranges::reverse(keys);
    const auto n = input.rows();
    Column<double> result;
    result.resize(n);
    auto* out = result.data();
    const auto* prices = values->data();
    std::vector<std::uint8_t> valid(n, 0);
    const auto groups = partitions.offsets.empty() ? std::size_t{1} : partitions.offsets.size() - 1;
    const auto workers =
        std::clamp(partitions.workers, std::size_t{1}, std::max(groups, std::size_t{1}));
    const auto scan = [&](std::size_t worker) {
        RadixSliceScratch scratch;
        std::vector<std::size_t> rows;
        std::vector<std::uint64_t> codes;
        for (auto g = worker; g < groups; g += workers) {
            if (partitions.offsets.empty()) {
                rows.resize(n);
                // NOLINTNEXTLINE(modernize-use-ranges): Apple libc++ does not provide ranges::iota.
                std::iota(rows.begin(), rows.end(), std::size_t{0});
            } else {
                const auto group = partitions.rows.subspan(
                    partitions.offsets[g], partitions.offsets[g + 1] - partitions.offsets[g]);
                rows.assign(group.begin(), group.end());
            }
            if (rows.size() < 2)
                continue;
            // Each stable pass preserves lower-priority keys and original tie order.
            for (const auto& key : keys) {
                auto begin = rows.begin();
                auto end = rows.end();
                if (key.valid) {
                    const auto split = std::stable_partition(
                        begin, end, [&](auto row) { return (*key.valid)[row] == key.nulls_last; });
                    if (key.nulls_last)
                        end = split;
                    else
                        begin = split;
                }
                const auto count = static_cast<std::size_t>(end - begin);
                if (count < 2)
                    continue;
                auto* indices = &*begin;
                codes.resize(count);
                const auto flip = (std::uint64_t{1} << 63) ^ (key.descending ? UINT64_MAX : 0);
                for (std::size_t i = 0; i < count; ++i)
                    codes[i] = static_cast<std::uint64_t>(key.values[indices[i]]) ^ flip;
                if (!std::ranges::is_sorted(codes))
                    sort_key_index_slice(codes.data(), indices, count, scratch);
            }
            for (std::size_t i = 1; i < rows.size(); ++i) {
                const auto previous = rows[i - 1];
                const auto row = rows[i];
                if (is_null(*price, row) || is_null(*price, previous))
                    continue;
                out[row] = prices[row] - prices[previous];
                valid[row] = 1;
            }
        }
    };
    if (workers > 1) {
        auto batch = process_worker_pool().submit(workers, scan);
        batch.wait();
    } else {
        scan(0);
    }
    ValidityBitmap bitmap(n, false);
    pack_nonzero_bytes_into(valid.data(), n, bitmap.words_data());
    return ComputedColumn{.column = std::move(result),
                          .validity = Nullness::fresh(std::move(bitmap))};
}

}  // namespace ibex::runtime
