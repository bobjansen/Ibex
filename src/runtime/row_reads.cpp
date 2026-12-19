// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include "row_reads.hpp"

#include <ibex/runtime/poison.hpp>

#include <algorithm>
#include <cstddef>
#include <map>
#include <optional>
#include <span>
#include <vector>

#include "execution_scope.hpp"
#include "interpreter_internal.hpp"

namespace ibex::runtime {

namespace {

/// The sites of a set at each position of a partition.
auto sites_at(const PoisonSet* set, std::span<const std::size_t> partition)
    -> std::vector<std::optional<PanicSiteId>> {
    std::vector<std::optional<PanicSiteId>> out(partition.size());
    if (set == nullptr || set->empty()) {
        return out;
    }
    for (std::size_t p = 0; p < partition.size(); ++p) {
        out[p] = set->site_of(partition[p]);
    }
    return out;
}

}  // namespace

void propagate_reads(const RowReads& reads, std::span<const std::size_t> partition,
                     const ReadUncertainty& uncertainty, std::map<PoisonRow, PanicSiteId>& out) {
    const std::size_t m = partition.size();
    const auto cell = sites_at(uncertainty.cells, partition);
    const auto maybe = sites_at(uncertainty.maybe, partition);
    const auto null = [&](std::size_t p) {
        return uncertainty.null && uncertainty.null(partition[p]);
    };
    // A row decided by `site`, if there is one.
    const auto mark = [&](std::size_t p, const std::optional<PanicSiteId>& site) {
        if (site.has_value()) {
            out.emplace(static_cast<PoisonRow>(partition[p]), *site);
        }
    };
    const auto any = [](const std::vector<std::optional<PanicSiteId>>& sites) {
        return std::ranges::any_of(sites, [](const auto& site) { return site.has_value(); });
    };
    const bool has_cells = any(cell);
    const bool has_maybe = any(maybe);
    if (!has_cells && !has_maybe) {
        return;
    }

    switch (reads.kind) {
        case RowReads::Kind::Group: {
            // Every row reads every row: the first row that may not exist
            // decides the others (and the second decides it); the first
            // poisoned cell decides the rest.
            std::optional<std::size_t> first;
            std::optional<std::size_t> second;
            for (std::size_t p = 0; p < m && !second; ++p) {
                if (maybe[p]) {
                    (first ? second : first) = p;
                }
            }
            if (first) {
                for (std::size_t p = 0; p < m; ++p) {
                    const auto from = p != *first ? first : second;
                    if (from) {
                        mark(p, maybe[*from]);
                    }
                }
            }
            if (const auto cell_first =
                    std::ranges::find_if(cell, [](const auto& s) { return s.has_value(); });
                cell_first != cell.end()) {
                for (std::size_t p = 0; p < m; ++p) {
                    mark(p, *cell_first);
                }
            }
            return;
        }
        case RowReads::Kind::Frame: {
            // The earliest poisoned row still in the frame decides it; the
            // earliest row that may not exist before the frame's own end
            // (without it, a time frame loses it and a count frame reaches
            // one row further back). Both edges move forward: one pass each.
            const auto& bounds = *reads.frame;
            const auto sweep = [&](const std::vector<std::optional<PanicSiteId>>& sites,
                                   bool itself) {
                std::size_t first = 0;
                for (std::size_t i = 0; i < m; ++i) {
                    const std::size_t end = itself ? i + 1 : i;
                    while (first < end &&
                           (bounds.expired(partition[first], partition[i], i - first) ||
                            !sites[first])) {
                        ++first;
                    }
                    if (first < end && sites[first]) {
                        mark(i, sites[first]);
                    }
                }
            };
            if (has_maybe) {
                sweep(maybe, false);
            }
            if (has_cells) {
                sweep(cell, true);
            }
            return;
        }
        case RowReads::Kind::Endpoint: {
            // Walk from the end inwards: the first row that would be returned
            // decides. A poisoned cell reached first (a null, so reached
            // before any value only when it comes first) decides the whole
            // partition; a row that may not exist where it would be returned
            // decides the rest (without it, a row further in is) and returns
            // itself; one that would be passed over decides nothing.
            std::optional<PanicSiteId> site;
            std::optional<std::size_t> itself;
            for (std::size_t k = 0; k < m; ++k) {
                const std::size_t p = reads.from_front ? k : m - 1 - k;
                if (cell[p]) {
                    site = cell[p];
                    break;
                }
                const bool returned = !reads.skips_nulls || !null(p);
                if (returned && maybe[p]) {
                    site = maybe[p];
                    itself = p;
                    break;
                }
                if (returned) {
                    break;
                }
            }
            if (site) {
                for (std::size_t p = 0; p < m; ++p) {
                    if (p != itself) {
                        mark(p, site);
                    }
                }
            }
            return;
        }
        case RowReads::Kind::Offset: {
            const std::size_t k = reads.offset;
            const bool lag = reads.backward;
            const ShiftMapping shift(m, k, lag);
            for (std::size_t p = 0; p < m; ++p) {
                if (cell[p] && p >= shift.source && p - shift.source < shift.length) {
                    mark(shift.destination + (p - shift.source), cell[p]);
                }
            }
            // Without row r, the rows within k after it (before it, for
            // `lead`) read one row further back (on) -- those that read a
            // row at all: `lag` at j reads row j - k, so only j >= k can
            // change. The spans ascend, so one sweep claims each row once.
            std::size_t next = 0;
            for (std::size_t r = 0; r < m; ++r) {
                if (!maybe[r]) {
                    continue;
                }
                std::size_t lo = 0;
                std::size_t hi = 0;  // [lo, hi)
                if (lag) {
                    lo = std::max(r + 1, k);
                    hi = r + 1 >= m ? 0 : r + 1 + std::min(k, m - 1 - r);
                } else {
                    lo = r >= k ? r - k : 0;
                    hi = std::min(r, k >= m ? 0 : m - k);
                }
                for (std::size_t j = std::max(lo, next); j < hi; ++j) {
                    mark(j, maybe[r]);
                }
                next = std::max(next, hi);
            }
            return;
        }
        case RowReads::Kind::Prefix: {
            // Every running total from the first poisoned row on, and every
            // one after a row that may not exist: from whichever comes first.
            std::size_t start = m;
            std::optional<PanicSiteId> site;
            if (const auto c =
                    std::ranges::find_if(cell, [](const auto& s) { return s.has_value(); });
                c != cell.end()) {
                start = static_cast<std::size_t>(c - cell.begin());
                site = *c;
            }
            if (const auto r =
                    std::ranges::find_if(maybe, [](const auto& s) { return s.has_value(); });
                r != maybe.end() && static_cast<std::size_t>(r - maybe.begin()) + 1 < start) {
                start = static_cast<std::size_t>(r - maybe.begin()) + 1;
                site = *r;
            }
            for (std::size_t p = start; p < m; ++p) {
                mark(p, site);
            }
            return;
        }
        case RowReads::Kind::Fill: {
            // A poisoned row is unknown, and so is every null it would fill,
            // up to the next row with a value. A row that may not exist
            // decides only the nulls it would fill, if it holds a value.
            const bool forward = reads.from_front;
            const auto spread = [&](std::size_t start, const std::optional<PanicSiteId>& site) {
                if (forward) {
                    for (std::size_t p = start + 1; p < m && null(p) && !cell[p]; ++p) {
                        mark(p, site);
                    }
                } else {
                    for (std::size_t p = start; p > 0;) {
                        --p;
                        if (!null(p) || cell[p]) {
                            break;
                        }
                        mark(p, site);
                    }
                }
            };
            for (std::size_t p = 0; p < m; ++p) {
                if (cell[p]) {
                    mark(p, cell[p]);
                    spread(p, cell[p]);
                }
            }
            for (std::size_t p = 0; p < m; ++p) {
                if (maybe[p] && !cell[p] && !null(p)) {
                    spread(p, maybe[p]);
                }
            }
            return;
        }
    }
}

void propagate_reads(const RowReads& reads, const ExecutionScope& scope,
                     const ReadUncertainty& uncertainty, std::map<PoisonRow, PanicSiteId>& out) {
    // The partitions holding an uncertain row, each once, ascending.
    const auto gid = scope.plan().row_gid(scope.rows());
    std::vector<std::size_t> touched;
    for (const PoisonSet* set : {uncertainty.cells, uncertainty.maybe}) {
        if (set == nullptr) {
            continue;
        }
        for (const PoisonRow row : set->rows) {
            if (row < scope.rows()) {
                touched.push_back(gid[static_cast<std::size_t>(row)]);
            }
        }
    }
    std::ranges::sort(touched);
    const auto [last, end] = std::ranges::unique(touched);
    touched.erase(last, end);
    for (const std::size_t p : touched) {
        propagate_reads(reads, scope.partition(p), uncertainty, out);
    }
}

}  // namespace ibex::runtime
