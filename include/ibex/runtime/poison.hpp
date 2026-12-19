// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

// Poison values (SPEC.md 7.1, "Poison values").
//
// `panic("message")` does not fail a query when it is evaluated: it yields a
// poisoned value. A poisoned cell is stored as a null (its validity bit is
// clear) plus an entry in a sparse side table, the `PoisonSet`, naming the
// panic that produced it. Poison propagates through every computation whose
// result depends on it, and the query fails only when a poisoned value is
// collected (the result, a sink, an extern call, a key, ...).
//
// This header holds the side table and the row-space operations every
// operator needs to carry it: slicing, gathering, concatenating, merging. A kernel
// never handles poison itself; the rules (P1-P5) are applied around it.

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <source_location>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace ibex::runtime {

/// The `panic` call a poisoned value came from: an index into the query's
/// panic site table.
using PanicSiteId = std::uint16_t;

/// A row number in a poison set: 64 bits, as a column's length is.
using PoisonRow = std::uint64_t;

/// The poisoned rows of one column (or the row poison of one chunk): row
/// indices, ascending and unique, each with the panic that poisoned it.
/// Immutable once built and shared between columns like column data.
struct PoisonSet {
    std::vector<PoisonRow> rows;
    std::vector<PanicSiteId> sites;  // parallel to `rows`

    [[nodiscard]] auto size() const noexcept -> std::size_t { return rows.size(); }
    [[nodiscard]] auto empty() const noexcept -> bool { return rows.empty(); }

    /// The site of `row`, or nullopt when it is not poisoned.
    [[nodiscard]] auto site_of(std::size_t row) const -> std::optional<PanicSiteId> {
        const auto it = std::ranges::lower_bound(rows, row);
        if (it == rows.end() || *it != row) {
            return std::nullopt;
        }
        return sites[static_cast<std::size_t>(it - rows.begin())];
    }

    /// True when the rows are ascending and unique and the sites line up.
    [[nodiscard]] auto well_formed() const -> bool {
        return rows.size() == sites.size() && std::ranges::adjacent_find(rows, [](auto a, auto b) {
                                                  return a >= b;
                                              }) == rows.end();
    }
};

/// No poison is `nullptr`, never an empty set, so the common case costs one
/// pointer test.
using PoisonPtr = std::shared_ptr<const PoisonSet>;

namespace poison {

/// `nullptr` for an empty set, so "no poison" has one spelling.
[[nodiscard]] inline auto make(PoisonSet set) -> PoisonPtr {
    if (set.empty()) {
        return nullptr;
    }
    return std::make_shared<PoisonSet>(std::move(set));
}

/// Every row of `[0, rows)` poisoned by `site`: what `panic(..)` evaluates to
/// over the rows that reach it.
[[nodiscard]] inline auto all_rows(std::size_t rows, PanicSiteId site) -> PoisonPtr {
    PoisonSet set;
    set.rows.reserve(rows);
    for (std::size_t r = 0; r < rows; ++r) {
        set.rows.push_back(static_cast<PoisonRow>(r));
    }
    set.sites.assign(rows, site);
    return make(std::move(set));
}

/// Rows `[begin, end)`, renumbered from 0: a morsel or a range slice.
[[nodiscard]] inline auto slice(const PoisonPtr& src, std::size_t begin, std::size_t end)
    -> PoisonPtr {
    if (src == nullptr) {
        return nullptr;
    }
    const auto first = std::ranges::lower_bound(src->rows, begin);
    const auto last = std::ranges::lower_bound(src->rows, end);
    if (first == last) {
        return nullptr;
    }
    PoisonSet out;
    const auto from = static_cast<std::size_t>(first - src->rows.begin());
    const auto to = static_cast<std::size_t>(last - src->rows.begin());
    out.rows.reserve(to - from);
    out.sites.reserve(to - from);
    for (std::size_t i = from; i < to; ++i) {
        out.rows.push_back(src->rows[i] - begin);
        out.sites.push_back(src->sites[i]);
    }
    return make(std::move(out));
}

/// Output row `i` is input row `indices[i]`: a filter's selection, a sort's
/// permutation, a join's gather. Rows no index names lose their poison; a row
/// named twice (a join fan-out) is poisoned at both outputs.
template <typename Index>
[[nodiscard]] auto gather(const PoisonPtr& src, std::span<const Index> indices) -> PoisonPtr {
    if (src == nullptr) {
        return nullptr;
    }
    // Poison is sparse: an index outside its span (nearly all of them) costs
    // two compares, not a binary search.
    const std::uint64_t first = src->rows.front();
    const std::uint64_t last = src->rows.back();
    PoisonSet out;
    for (std::size_t i = 0; i < indices.size(); ++i) {
        const auto index = static_cast<std::uint64_t>(indices[i]);
        if (index < first || index > last) {
            continue;
        }
        if (const auto site = src->site_of(static_cast<std::size_t>(index))) {
            out.rows.push_back(static_cast<PoisonRow>(i));
            out.sites.push_back(*site);
        }
    }
    return make(std::move(out));
}

/// The rows a filter keeps, given as 64-row keep words (bit `b` of word `w`
/// keeps source row `row_base + w*64 + b`), renumbered densely from
/// `out_base`: output row `out_base + k` is the k-th kept row.
[[nodiscard]] inline auto select_words(const PoisonPtr& src, const std::uint64_t* words,
                                       std::size_t word_count, std::size_t row_base,
                                       std::size_t out_base) -> PoisonPtr {
    if (src == nullptr) {
        return nullptr;
    }
    PoisonSet out;
    std::size_t word = 0;
    std::size_t kept_before_word = 0;  // popcount of words [0, word)
    for (std::size_t i = 0; i < src->rows.size(); ++i) {
        const std::size_t row = src->rows[i];
        if (row < row_base) {
            continue;
        }
        const std::size_t rel = row - row_base;
        const std::size_t w = rel / 64;
        if (w >= word_count) {
            break;
        }
        for (; word < w; ++word) {
            kept_before_word += static_cast<std::size_t>(std::popcount(words[word]));
        }
        const std::uint64_t bit = std::uint64_t{1} << (rel % 64);
        if ((words[w] & bit) == 0) {
            continue;
        }
        const auto below = static_cast<std::size_t>(std::popcount(words[w] & (bit - 1)));
        out.rows.push_back(static_cast<PoisonRow>(out_base + kept_before_word + below));
        out.sites.push_back(src->sites[i]);
    }
    return make(std::move(out));
}

/// One chunk's poison in a concatenation: its set, and the output row its
/// first row lands on.
struct Part {
    std::size_t offset = 0;
    PoisonPtr set;
};

/// The poison of chunks laid end to end, each part's rows shifted by its
/// offset; parts come in row order. Built once from every part, so a
/// concatenation of k chunks is linear in their poison and no set is ever
/// changed after it is made: collect the parts while the chunks are appended,
/// then call this.
[[nodiscard]] inline auto concat(std::span<const Part> parts) -> PoisonPtr {
    std::size_t total = 0;
    std::size_t count = 0;
    const Part* only = nullptr;
    for (const auto& part : parts) {
        if (part.set != nullptr) {
            total += part.set->size();
            only = &part;
            ++count;
        }
    }
    if (count == 0) {
        return nullptr;
    }
    if (count == 1 && only->offset == 0) {
        return only->set;  // shared, as sets are
    }
    PoisonSet out;
    out.rows.reserve(total);
    out.sites.reserve(total);
    for (const auto& part : parts) {
        if (part.set == nullptr) {
            continue;
        }
        for (const PoisonRow row : part.set->rows) {
            out.rows.push_back(part.offset + row);
        }
        out.sites.insert(out.sites.end(), part.set->sites.begin(), part.set->sites.end());
    }
    return make(std::move(out));
}

/// Rule P1: a row is poisoned when any input is poisoned there, with the
/// site of the leftmost poisoned input (deterministic whatever the order the
/// inputs were evaluated in).
[[nodiscard]] inline auto merge(std::span<const PoisonPtr> inputs) -> PoisonPtr {
    const PoisonPtr* only = nullptr;
    std::size_t count = 0;
    for (const auto& input : inputs) {
        if (input != nullptr) {
            only = &input;
            ++count;
        }
    }
    if (count == 0) {
        return nullptr;
    }
    if (count == 1) {
        return *only;
    }
    PoisonSet out;
    for (const auto& input : inputs) {
        if (input == nullptr) {
            continue;
        }
        PoisonSet merged;
        merged.rows.reserve(out.rows.size() + input->rows.size());
        merged.sites.reserve(out.rows.size() + input->rows.size());
        std::size_t a = 0;
        std::size_t b = 0;
        while (a < out.rows.size() || b < input->rows.size()) {
            // `out` holds the inputs to the left, so it wins a tie.
            if (b == input->rows.size() || (a < out.rows.size() && out.rows[a] <= input->rows[b])) {
                if (b < input->rows.size() && out.rows[a] == input->rows[b]) {
                    ++b;
                }
                merged.rows.push_back(out.rows[a]);
                merged.sites.push_back(out.sites[a]);
                ++a;
            } else {
                merged.rows.push_back(input->rows[b]);
                merged.sites.push_back(input->sites[b]);
                ++b;
            }
        }
        out = std::move(merged);
    }
    return make(std::move(out));
}

/// `dst` with `src` added: rows from disjoint writers (filter morsels).
inline void add(PoisonPtr& dst, const PoisonPtr& src) {
    if (src == nullptr) {
        return;
    }
    const std::array<PoisonPtr, 2> both{dst, src};
    dst = merge(both);
}

/// The rows of `src` that `keep(row)` accepts: rule P2 keeps the poisoned rows
/// whose output is null, rule P4 the rows that took the poisoned alternative.
template <typename Keep>
[[nodiscard]] auto keep_if(const PoisonPtr& src, Keep keep) -> PoisonPtr {
    if (src == nullptr) {
        return nullptr;
    }
    PoisonSet out;
    for (std::size_t i = 0; i < src->rows.size(); ++i) {
        if (keep(static_cast<std::size_t>(src->rows[i]))) {
            out.rows.push_back(src->rows[i]);
            out.sites.push_back(src->sites[i]);
        }
    }
    if (out.size() == src->size()) {
        return src;
    }
    return make(std::move(out));
}

}  // namespace poison

/// The row-level poison of a table or chunk (SPEC.md 2.7): rows that may not
/// exist (a filter could not decide them, a join or a grouping may not have
/// made them), and rows whose place is unknown (a sort whose key was
/// poisoned put them first). Each set holds the panic that would decide its
/// rows. Cell poison lives in column validity instead. Never part of a
/// schema: it moves with the rows, not with the columns.
struct RowState {
    PoisonPtr poisoned;  ///< rows that may not exist
    PoisonPtr unplaced;  ///< rows whose position is unknown

    [[nodiscard]] auto empty() const noexcept -> bool {
        return poisoned == nullptr && unplaced == nullptr;
    }
};

namespace row_state {

/// Rows `[begin, end)`, renumbered from 0.
[[nodiscard]] inline auto slice(const RowState& src, std::size_t begin, std::size_t end)
    -> RowState {
    if (src.empty()) {
        return {};
    }
    return {.poisoned = poison::slice(src.poisoned, begin, end),
            .unplaced = poison::slice(src.unplaced, begin, end)};
}

/// Output row `i` is input row `indices[i]`.
template <typename Index>
[[nodiscard]] auto gather(const RowState& src, std::span<const Index> indices) -> RowState {
    if (src.empty()) {
        return {};
    }
    return {.poisoned = poison::gather(src.poisoned, indices),
            .unplaced = poison::gather(src.unplaced, indices)};
}

/// The rows a filter keeps, as `poison::select_words`.
[[nodiscard]] inline auto select_words(const RowState& src, const std::uint64_t* words,
                                       std::size_t word_count, std::size_t row_base,
                                       std::size_t out_base) -> RowState {
    if (src.empty()) {
        return {};
    }
    return {.poisoned = poison::select_words(src.poisoned, words, word_count, row_base, out_base),
            .unplaced = poison::select_words(src.unplaced, words, word_count, row_base, out_base)};
}

/// One chunk's row state in a concatenation, and the output row its first
/// row lands on.
struct Part {
    std::size_t offset = 0;
    RowState state;
};

/// The row states of chunks laid end to end, in row order.
[[nodiscard]] inline auto concat(std::span<const Part> parts) -> RowState {
    std::vector<poison::Part> poisoned;
    std::vector<poison::Part> unplaced;
    for (const auto& part : parts) {
        if (part.state.poisoned != nullptr) {
            poisoned.push_back({.offset = part.offset, .set = part.state.poisoned});
        }
        if (part.state.unplaced != nullptr) {
            unplaced.push_back({.offset = part.offset, .set = part.state.unplaced});
        }
    }
    return {.poisoned = poison::concat(poisoned), .unplaced = poison::concat(unplaced)};
}

}  // namespace row_state

/// What a `panic` was written as, and where: the message the query fails
/// with when one of its poisoned values is collected.
struct PanicSite {
    std::string message;
};

/// The id of the site with this message, made on first use. The table is
/// process-wide and only grows: a message is a string literal, so the number
/// of sites is the number of distinct `panic` messages ever run. Thread-safe.
[[nodiscard]] auto intern_panic_site(std::string_view message) -> PanicSiteId;

/// The site `id` names; `id` must come from `intern_panic_site`.
[[nodiscard]] auto panic_site(PanicSiteId id) -> const PanicSite&;

/// The error a collected poisoned value raises.
[[nodiscard]] inline auto panic_error(std::string_view message) -> std::string {
    return "panic: " + std::string(message);
}

/// The error an operator raises when it collects a poisoned value itself
/// instead of producing it for a collector (`CollectPoisonNode` or the
/// result boundary). Every such site goes through here. With the test-only
/// `IBEX_POISON_STRICT` set, it aborts the process instead, naming the
/// caller, so that a run shows which operators still raise outside a
/// collector; `IBEX_POISON_STRICT=log` names it on stderr and goes on.
[[nodiscard]] auto operator_panic(PanicSiteId site,
                                  std::source_location caller = std::source_location::current())
    -> std::string;

/// Whether the runtime takes its poison fast paths: each is a faster way to
/// the result of a general path that is kept beside it (streaming a poison
/// filter or aggregate or a collector, a join's probe side, the known-key
/// index and the poisoned-key scan skip, the optimistic plain guarded update,
/// the `case` kernel's else-arm shortcut when carrying). The test-only
/// `IBEX_POISON_OPTIMIZATIONS=0` turns them all off, for the verification
/// matrix's reference configuration (tests/parity/cases/README.md).
[[nodiscard]] auto poison_optimizations() -> bool;

}  // namespace ibex::runtime
