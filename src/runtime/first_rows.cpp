// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include "first_rows.hpp"

#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <string_view>
#include <vector>

#include "hyperloglog.hpp"
#include "interpreter_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

namespace {

/// Whether rows `a` and `b` of the same columns hold the same key.
auto same_key(const std::vector<KeyCol>& cols, std::size_t a, std::size_t b) -> bool {
    return std::ranges::all_of(cols, [a, b](const KeyCol& col) {
        const bool null = col.is_null(a);
        if (null || col.is_null(b)) {
            return null && col.is_null(b);
        }
        switch (col.kind) {
            case KeyCol::Kind::Int64:
                return col.i64[a] == col.i64[b];
            case KeyCol::Kind::Double:
                return key_doubles_equal(col.f64[a], col.f64[b]);
            case KeyCol::Kind::Bool:
                return (*col.boolean)[a] == (*col.boolean)[b];
            case KeyCol::Kind::Date:
                return col.date[a].days == col.date[b].days;
            case KeyCol::Kind::Ts:
                return col.ts[a].nanos == col.ts[b].nanos;
            case KeyCol::Kind::Dec:
                return col.dec[a].units == col.dec[b].units;
            case KeyCol::Kind::Cat:
                return col.cat->code_at(a) == col.cat->code_at(b) || col.text(a) == col.text(b);
            case KeyCol::Kind::Str:
                return col.text(a) == col.text(b);
        }
        return false;
    });
}

/// The keys of one partition, each held as the number of its first row.
class RowSet {
   public:
    RowSet(const std::vector<KeyCol>& cols, const std::vector<std::uint64_t>& hashes,
           std::size_t expected)
        : cols_(&cols),
          hashes_(&hashes),
          slots_(std::bit_ceil(std::max<std::size_t>(expected * 10 / 7, 1024))) {}

    /// Whether `row` is the first with its key. Rows must come in ascending.
    auto insert(std::size_t row) -> bool {
        const std::uint64_t hash = (*hashes_)[row];
        const std::size_t mask = slots_.size() - 1;
        const std::uint32_t tag = tag_of(hash);
        std::size_t probe = home_of(hash) & mask;
        while (slots_[probe].row != 0) {
            const Slot& slot = slots_[probe];
            if (slot.tag == tag && (*hashes_)[slot.row - 1] == hash &&
                same_key(*cols_, slot.row - 1, row)) {
                return false;
            }
            probe = (probe + 1) & mask;
        }
        slots_[probe] = {.row = static_cast<std::uint32_t>(row) + 1, .tag = tag};
        if (++size_ * 10 > slots_.size() * 7) {
            grow();
        }
        return true;
    }

   private:
    /// `row` is one more than the row number, and 0 in an empty slot.
    struct Slot {
        std::uint32_t row = 0;
        std::uint32_t tag = 0;
    };

    // The lowest bits of a hash chose the partition, so they say nothing here.
    static auto home_of(std::uint64_t hash) -> std::size_t {
        return static_cast<std::size_t>(hash >> 8U);
    }
    static auto tag_of(std::uint64_t hash) -> std::uint32_t {
        return static_cast<std::uint32_t>(hash >> 32U);
    }

    void grow() {
        std::vector<Slot> old(slots_.size() * 2);
        old.swap(slots_);
        const std::size_t mask = slots_.size() - 1;
        for (const Slot& slot : old) {
            if (slot.row == 0) {
                continue;
            }
            std::size_t probe = home_of((*hashes_)[slot.row - 1]) & mask;
            while (slots_[probe].row != 0) {
                probe = (probe + 1) & mask;
            }
            slots_[probe] = slot;
        }
    }

    const std::vector<KeyCol>* cols_;
    const std::vector<std::uint64_t>* hashes_;
    std::vector<Slot> slots_;
    std::size_t size_ = 0;
};

}  // namespace

auto first_row_of_each_key(const std::vector<const ColumnEntry*>& keys, std::size_t rows,
                           std::size_t workers) -> std::optional<FilterSelection> {
    if (keys.empty() || keys.size() > kMaxKeyColumns ||
        rows >= std::numeric_limits<std::uint32_t>::max()) {
        return std::nullopt;
    }
    // Partitions are numbered in a byte.
    workers = std::clamp<std::size_t>(std::bit_floor(workers), 1, 128);
    std::vector<KeyCol> cols;
    cols.reserve(keys.size());
    std::vector<std::vector<std::size_t>> dictionary_hashes(keys.size());
    for (std::size_t k = 0; k < keys.size(); ++k) {
        auto col = make_key_col(*keys[k]);
        if (!col.has_value()) {
            return std::nullopt;
        }
        if (col->kind == KeyCol::Kind::Cat && col->cat->dictionary_size() < rows) {
            auto& hashes = dictionary_hashes[k];
            hashes.reserve(col->cat->dictionary_size());
            for (std::size_t code = 0; code < col->cat->dictionary_size(); ++code) {
                hashes.push_back(
                    std::hash<std::string_view>{}(std::string_view{col->cat->dictionary()[code]}));
            }
            col->cat_hashes = hashes.data();
        }
        cols.push_back(*col);
    }
    const auto run = [workers](const auto& body) {
        if (workers == 1) {
            body(std::size_t{0});
            return;
        }
        auto batch = process_worker_pool().submit(workers, body);
        batch.wait();
    };

    // Each worker hashes a range of rows, whole words of the keep bitmap.
    const std::size_t grain = (((rows + workers - 1) / workers) + 63) / 64 * 64;
    std::vector<std::uint64_t> hashes(rows);
    std::vector<std::uint8_t> partition(rows);
    std::vector<HyperLogLog> sketches(workers);
    run([&](std::size_t w) {
        const std::size_t end = std::min(rows, (w + 1) * grain);
        for (std::size_t row = w * grain; row < end; ++row) {
            const std::uint64_t hash = hash_key_row(cols, row);
            hashes[row] = hash;
            partition[row] = static_cast<std::uint8_t>(hash & (workers - 1));
            sketches[w].add(key_hash_finalize(hash));
        }
    });
    for (std::size_t w = 1; w < workers; ++w) {
        sketches[0].merge(sketches[w]);
    }
    // The margin covers the error of the estimate; a low one costs a `grow`.
    const double keys_expected = std::min(sketches[0].estimate(), static_cast<double>(rows));
    const auto share =
        static_cast<std::size_t>(keys_expected / static_cast<double>(workers) * 1.15);

    // Equal keys have equal hashes, so a key's rows all fall in one partition.
    // Each worker takes its rows ascending and so finds the first one.
    std::vector<std::uint8_t> keep(rows, 0);
    run([&](std::size_t w) {
        RowSet seen(cols, hashes, share);
        for (std::size_t row = 0; row < rows; ++row) {
            if (partition[row] == w && seen.insert(row)) {
                keep[row] = 1;
            }
        }
    });

    FilterSelection selection;
    selection.keep_words.assign((rows + 63) / 64, 0);
    std::vector<std::size_t> kept(workers, 0);
    run([&](std::size_t w) {
        const std::size_t end = std::min(rows, (w + 1) * grain);
        std::size_t count = 0;
        for (std::size_t row = w * grain; row < end; ++row) {
            selection.keep_words[row / 64] |= std::uint64_t{keep[row]} << (row % 64);
            count += keep[row];
        }
        kept[w] = count;
    });
    for (const std::size_t count : kept) {
        selection.kept += count;
    }
    return selection;
}

}  // namespace ibex::runtime
