// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// rank_window.cpp — window/rank column evaluation: `evaluate_rank_column`
// (rank, dense_rank, row_number, percent_rank, cume_dist, ntile, and the
// ordering/NA/tie policies) plus the scalar comparison it rests on. Pure
// Table → Column computation with no operator or plan dispatch. Split out of
// runtime_entry.cpp (formerly chunked.cpp); declared in interpreter_internal.hpp.

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <expected>
#include <numeric>
#include <optional>
#include <pdqsort.h>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#if defined(__AVX2__) || defined(__BMI2__)
#include <immintrin.h>
#endif

#include "aggregate_chunked_internal.hpp"
#include "execution_scope.hpp"
#include "interpreter_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

auto compare_scalar_for_order(const ScalarValue& lhs, const ScalarValue& rhs) -> int {
    return std::visit(
        [](const auto& l, const auto& r) -> int {
            using L = std::decay_t<decltype(l)>;
            using R = std::decay_t<decltype(r)>;
            if constexpr (std::is_same_v<L, R> && std::is_same_v<L, DecimalValue>) {
                const auto ord = decimal::compare(l, r);
                return ord < 0 ? -1 : (ord > 0 ? 1 : 0);
            } else if constexpr (std::is_same_v<L, R> && std::is_same_v<L, NullScalar>) {
                return 0;  // two nulls tie
            } else if constexpr (std::is_same_v<L, R> && std::is_same_v<L, double>) {
                return order_compare_double(l, r);
            } else if constexpr (std::is_same_v<L, R>) {
                if (l < r) {
                    return -1;
                }
                if (r < l) {
                    return 1;
                }
                return 0;
            } else {
                invariant_violation("compare_scalar_for_order: mismatched scalar types");
            }
        },
        lhs, rhs);
}

auto evaluate_rank_column(const Table& input, const ir::RankExpr& rank,
                          const std::vector<ir::ColumnRef>& group_by, const ExecutionContext& exec,
                          const GroupedRowPlan* grouping)
    -> std::expected<ComputedColumn, std::string> {
    const std::size_t rows = input.rows();
    const auto order_keys = ordering_keys_for_table(input, rank.order_keys);
    if (order_keys.empty()) {
        return std::unexpected("rank(): expected at least one order key");
    }

    struct ResolvedKey {
        const ColumnEntry* entry = nullptr;
        bool ascending = true;
    };
    std::vector<ResolvedKey> resolved_keys;
    resolved_keys.reserve(order_keys.size());
    for (const auto& key : order_keys) {
        const auto* entry = input.find_entry(key.name);
        if (entry == nullptr) {
            return std::unexpected("rank(): order column not found: " + key.name +
                                   " (available: " + format_columns(input) + ")");
        }
        resolved_keys.push_back(ResolvedKey{.entry = entry, .ascending = key.ascending});
    }

    // The caller's groups, or those of `group_by`; none for one group.
    std::optional<ExecutionScope> own_groups;
    if (grouping == nullptr && !group_by.empty()) {
        auto scope = ExecutionScope::grouped(input, group_by, exec);
        if (!scope.has_value()) {
            return std::unexpected(std::move(scope.error()));
        }
        own_groups = std::move(*scope);
        grouping = &own_groups->plan();
    }
    const GroupedRows* const groups =
        grouping != nullptr && grouping->rows.group_count() >= 2 ? &grouping->rows : nullptr;
    const std::size_t group_count = groups != nullptr ? groups->group_count() : 1;

    // Pre-flatten every order key into a typed array so the hot sort
    // comparator does plain vector indexing instead of per-comparison variant
    // dispatch. Crucially, string keys are flattened to string_view (views into
    // the column's storage) rather than the std::string that scalar_at_for_order
    // allocates on every access — without this, sorting 4M rows by a string key
    // performs hundreds of millions of heap allocations.
    constexpr std::uint64_t kSignFlip = std::uint64_t{1} << 63U;
    enum class FlatKind : std::uint8_t { I64, F64, Str };
    struct FlatCol {
        FlatKind kind = FlatKind::I64;
        std::vector<std::uint64_t> u64;  // Int / Date.days / Timestamp.nanos / bool, sign-flipped
        std::vector<double> f64;
        std::vector<std::string_view> str;  // views into original column storage
        const ValidityBitmap* validity = nullptr;
        bool ascending = true;
    };

    const auto flatten = [&](const ColumnEntry* entry, bool ascending) -> FlatCol {
        FlatCol fc;
        fc.ascending = ascending;
        if (entry->validity.has_value()) {
            fc.validity = &*entry->validity;
        }
        std::visit(
            [&](const auto& col) {
                using ColT = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                    fc.kind = FlatKind::I64;
                    fc.u64.reserve(rows);
                    for (const auto v : col)
                        fc.u64.push_back(static_cast<std::uint64_t>(v) ^ kSignFlip);
                } else if constexpr (std::is_same_v<ColT, Column<double>>) {
                    fc.kind = FlatKind::F64;
                    fc.f64.assign(col.begin(), col.end());
                } else if constexpr (std::is_same_v<ColT, Column<Date>>) {
                    fc.kind = FlatKind::I64;
                    fc.u64.reserve(rows);
                    for (const auto& d : col)
                        fc.u64.push_back(static_cast<std::uint64_t>(d.days) ^ kSignFlip);
                } else if constexpr (std::is_same_v<ColT, Column<Timestamp>>) {
                    fc.kind = FlatKind::I64;
                    fc.u64.reserve(rows);
                    for (const auto& ts : col)
                        fc.u64.push_back(static_cast<std::uint64_t>(ts.nanos) ^ kSignFlip);
                } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                    fc.kind = FlatKind::I64;
                    fc.u64.reserve(rows);
                    for (std::size_t i = 0; i < rows; ++i)
                        fc.u64.push_back(static_cast<std::uint64_t>(col[i] ? 1 : 0) ^ kSignFlip);
                } else if constexpr (std::is_same_v<ColT, Column<Decimal>>) {
                    fc.kind = FlatKind::I64;
                    fc.u64 = decimal_order_keys(col, rows);
                } else {
                    // Column<std::string> or categorical: view, no allocation.
                    fc.kind = FlatKind::Str;
                    fc.str.reserve(rows);
                    for (std::size_t i = 0; i < rows; ++i)
                        fc.str.push_back(col[i]);
                }
            },
            *entry->column);
        return fc;
    };

    std::vector<FlatCol> order_flat;
    order_flat.reserve(resolved_keys.size());
    for (const auto& key : resolved_keys)
        order_flat.push_back(flatten(key.entry, key.ascending));

    auto flat_is_null = [](const FlatCol& fc, std::size_t row) -> bool {
        return fc.validity != nullptr && !(*fc.validity)[row];
    };
    // Three-way compare of a single flat key; sign-flipped u64 compares as signed,
    // string_view as lexicographic — both match compare_scalar_for_order.
    auto flat_cmp = [](const FlatCol& fc, std::size_t lhs, std::size_t rhs) -> int {
        switch (fc.kind) {
            case FlatKind::I64: {
                const auto l = fc.u64[lhs];
                const auto r = fc.u64[rhs];
                return (l > r) - (l < r);
            }
            case FlatKind::F64:
                return order_compare_double(fc.f64[lhs], fc.f64[rhs]);
            case FlatKind::Str: {
                const auto& l = fc.str[lhs];
                const auto& r = fc.str[rhs];
                return (l > r) - (l < r);
            }
        }
        return 0;
    };

    auto is_null_row_for_keys = [&](std::size_t row) -> bool {
        return std::ranges::any_of(order_flat,
                                   [&](const FlatCol& fc) { return flat_is_null(fc, row); });
    };

    auto equal_rank_keys = [&](std::size_t lhs, std::size_t rhs) -> bool {
        const bool lhs_null = is_null_row_for_keys(lhs);
        const bool rhs_null = is_null_row_for_keys(rhs);
        if (lhs_null || rhs_null) {
            return lhs_null == rhs_null;
        }
        return std::ranges::all_of(order_flat,
                                   [&](const FlatCol& fc) { return flat_cmp(fc, lhs, rhs) == 0; });
    };

    // Runs `body(g)` for every group; groups are independent, so workers claim
    // them one at a time. `make_scratch()` makes what one worker reuses.
    const std::size_t group_workers = group_count >= 2 ? group_barrier_worker_count(exec, rows) : 0;
    const auto for_groups = [&](bool parallel, const auto& make_scratch, const auto& body) {
        if (!parallel || group_workers < 2) {
            auto scratch = make_scratch();
            for (std::size_t g = 0; g < group_count; ++g) {
                body(g, scratch);
            }
            return;
        }
        std::atomic<std::size_t> next{0};
        auto batch = process_worker_pool().submit(group_workers, [&](std::size_t) {
            auto scratch = make_scratch();
            while (true) {
                const std::size_t g = next.fetch_add(1, std::memory_order_relaxed);
                if (g >= group_count) {
                    return;
                }
                body(g, scratch);
            }
        });
        batch.wait();
    };
    // Group g's rows are idx[group_begin(g)..group_begin(g + 1)), sorted below.
    const auto group_begin = [&](std::size_t g) -> std::size_t {
        return groups != nullptr ? groups->offsets[g] : g * rows;
    };

    std::vector<std::size_t> idx(rows);

    // Fast path: a single numeric order key, radix-sorted by an order-preserving
    // code. Falls back to a comparison sort for string order keys or several
    // order keys. Rows with a null order key stay out of the sort: they keep row
    // order, before or after the values as na_option says.
    const bool radix_order = order_flat.size() == 1 && order_flat[0].kind != FlatKind::Str;
    if (radix_order) {
        const FlatCol& ok = order_flat[0];
        const bool nulls_first = rank.na_option == ir::RankNaOption::Top;
        // Inverted for a descending key, so an ascending radix sort yields
        // descending order.
        const auto code_at = [&](std::size_t row) -> std::uint64_t {
            const std::uint64_t c =
                ok.kind == FlatKind::F64 ? double_to_sortable_u64(ok.f64[row]) : ok.u64[row];
            return ok.ascending ? c : ~c;
        };
        if (groups == nullptr) {
            std::vector<std::uint64_t> codes(rows);
            for_row_ranges(&exec, rows, [&](std::size_t b, std::size_t e) {
                for (std::size_t i = b; i < e; ++i) {
                    codes[i] = code_at(i);
                }
            });
            // Ungrouped: one run, so there is nothing to bucket and the whole
            // table is the slice.
            // The rows with a value, when some have none: the sort then numbers
            // these instead of the table's rows.
            std::vector<std::size_t> present;
            std::vector<std::size_t> nulls;
            if (ok.validity != nullptr) {
                present.reserve(rows);
                for (std::size_t row = 0; row < rows; ++row) {
                    if (flat_is_null(ok, row)) {
                        nulls.push_back(row);
                    } else {
                        codes[present.size()] = codes[row];
                        present.push_back(row);
                    }
                }
                codes.resize(present.size());
            }
            const std::size_t values = rows - nulls.size();
            auto sort_result =
                radix_sort_u64_asc(std::move(codes), values, 1, exec.radix_sort_min_rows);
            const std::size_t first_value = nulls_first ? nulls.size() : 0;
            std::ranges::copy(nulls,
                              idx.begin() + static_cast<std::ptrdiff_t>(nulls_first ? 0 : values));
            std::visit(
                [&](const auto& sorted) {
                    // Locals: a size_t store may alias the captured rows and
                    // idx's data pointer, which would be reloaded every row.
                    const std::size_t n = values;
                    std::size_t* const out = idx.data() + first_value;
                    if (nulls.empty()) {
                        for (std::size_t i = 0; i < n; ++i)
                            out[i] =
                                static_cast<std::size_t>(sorted[i]);  // Row index is below rows.
                    } else {
                        for (std::size_t i = 0; i < n; ++i)
                            out[i] = present[static_cast<std::size_t>(sorted[i])];
                    }
                },
                sort_result);
        } else {
            // Each group's run is gathered and sorted on its own: it fits the
            // cache, and the runs sort concurrently. The key travels with the
            // row so each run holds its own keys contiguously; rows enter a run
            // in ascending row order and the slice sort is stable, so ties break
            // by row.
            struct Scratch {
                RadixSliceScratch radix;
                std::vector<std::uint64_t> keys;
                std::vector<std::size_t> nulls;
            };
            for_groups(
                true, [] { return Scratch{}; },
                [&](std::size_t g, Scratch& scratch) {
                    const std::span<const std::size_t> members = (*groups)[g];
                    std::size_t* const run_idx = idx.data() + group_begin(g);
                    scratch.keys.resize(members.size());
                    scratch.nulls.clear();
                    std::size_t values = 0;
                    for (const std::size_t row : members) {
                        if (flat_is_null(ok, row)) {
                            scratch.nulls.push_back(row);
                        } else {
                            run_idx[values] = row;
                            scratch.keys[values] = code_at(row);
                            ++values;
                        }
                    }
                    sort_key_index_slice(scratch.keys.data(), run_idx, values, scratch.radix);
                    if (nulls_first) {
                        std::copy_backward(run_idx, run_idx + values, run_idx + members.size());
                        std::ranges::copy(scratch.nulls, run_idx);
                    } else {
                        std::ranges::copy(scratch.nulls, run_idx + values);
                    }
                });
        }
    } else {
        // Within a group, order by the rank keys (honouring na_option). pdqsort
        // is unstable, but the final `lhs < rhs` makes the order total, so the
        // result matches a stable sort.
        const auto precedes = [&](std::size_t lhs, std::size_t rhs) -> bool {
            const bool lhs_null = is_null_row_for_keys(lhs);
            const bool rhs_null = is_null_row_for_keys(rhs);
            if (lhs_null || rhs_null) {
                if (lhs_null != rhs_null) {
                    if (rank.na_option == ir::RankNaOption::Top) {
                        return lhs_null;
                    }
                    // `Bottom` and `Keep` both put nulls after the values.
                    // `Keep` overwrites their ranks with null further down, so
                    // where they sit does not show — but it has to be SOMEWHERE
                    // consistent. Ordering them by row index instead made the
                    // comparator intransitive: with rows 7, null, 3 it said
                    // 7 < null and null < 3 and 3 < 7, and a sort given a
                    // comparator like that produces an arbitrary permutation,
                    // which is how every rank came out in row order.
                    //
                    // Putting them last also keeps the ordinals right: nulls
                    // consume rank positions as they are walked, so they must
                    // be walked after every value.
                    return !lhs_null;
                }
                return lhs < rhs;
            }
            for (const auto& fc : order_flat) {
                const int cmp = flat_cmp(fc, lhs, rhs);
                if (cmp != 0) {
                    return fc.ascending ? (cmp < 0) : (cmp > 0);
                }
            }
            return lhs < rhs;
        };
        for_groups(
            true, [] { return 0; },
            [&](std::size_t g, int&) {
                const auto begin = idx.begin() + static_cast<std::ptrdiff_t>(group_begin(g));
                const auto end = idx.begin() + static_cast<std::ptrdiff_t>(group_begin(g + 1));
                if (groups != nullptr) {
                    std::ranges::copy((*groups)[g], begin);
                } else {
                    // std::ranges::iota is C++23 (P2440) and libc++ does not implement
                    // it; the macOS CI build fails on it. Keep the iterator-pair form.
                    // NOLINTNEXTLINE(modernize-use-ranges)
                    std::iota(begin, end, std::size_t{0});
                }
                pdqsort(begin, end, precedes);
            });
    }

    // The tie scan below is the hot loop of the whole function: one call per
    // row. `equal_rank_keys` answers it in full generality — an any_of for
    // nulls, then an all_of of three-way compares each dispatching on the
    // key's kind — none of which a single numeric key needs. That is
    // exactly the shape the radix path above requires, so when it ran the
    // comparison is one array read per side, and a null test where it has any.
    const FlatCol* solo_key = radix_order ? order_flat.data() : nullptr;
    auto same_rank_keys = [&](std::size_t lhs, std::size_t rhs) -> bool {
        if (solo_key != nullptr) {
            if (solo_key->validity != nullptr) {
                const bool null = flat_is_null(*solo_key, lhs);
                if (null || flat_is_null(*solo_key, rhs)) {
                    return null && flat_is_null(*solo_key, rhs);
                }
            }
            return solo_key->kind == FlatKind::F64
                       ? order_compare_double(solo_key->f64[lhs], solo_key->f64[rhs]) == 0
                       : solo_key->u64[lhs] == solo_key->u64[rhs];
        }
        return equal_rank_keys(lhs, rhs);
    };

    ::ibex::detail::NoInitVector<double> rank_values(rows);
    // Under `na_option = keep` a rank is null where its key is, so a single
    // key's bitmap is the answer. Only several keys write it below.
    const bool shares_validity = order_flat.size() == 1 && order_flat[0].validity != nullptr;
    ValidityBitmap validity;
    if (rank.na_option == ir::RankNaOption::Keep) {
        if (shares_validity) {
            validity = *order_flat[0].validity;
        } else {
            validity.resize(rows, true);
        }
    }

    // One group's ranks. Groups share no rows, and every write below is to
    // `rank_values[idx[k]]` — a row this group owns — so groups are
    // independent and the loop over them can be split.
    auto rank_group = [&](std::size_t pos, std::size_t group_end) {
        std::size_t dense_rank = 1;
        std::size_t ordinal = 1;
        std::size_t i = pos;
        while (i < group_end) {
            std::size_t tie_end = i + 1;
            while (tie_end < group_end && same_rank_keys(idx[i], idx[tie_end])) {
                ++tie_end;
            }

            const bool null_tie = is_null_row_for_keys(idx[i]);
            double assigned = 0.0;
            if (null_tie && rank.na_option == ir::RankNaOption::Keep) {
                for (std::size_t k = i; k < tie_end; ++k) {
                    rank_values[idx[k]] = 0.0;  // The cell of a null holds 0, not garbage.
                    if (!shares_validity) {
                        validity.set(idx[k], false);
                    }
                }
            } else {
                switch (rank.method) {
                    case ir::RankMethod::Average: {
                        const auto first_rank = static_cast<double>(ordinal);
                        const auto last_rank = static_cast<double>(ordinal + (tie_end - i) - 1);
                        assigned = (first_rank + last_rank) / 2.0;
                        break;
                    }
                    case ir::RankMethod::Min:
                    case ir::RankMethod::Dense:
                        assigned = static_cast<double>(
                            rank.method == ir::RankMethod::Dense ? dense_rank : ordinal);
                        break;
                    case ir::RankMethod::Max:
                        assigned = static_cast<double>(ordinal + (tie_end - i) - 1);
                        break;
                    case ir::RankMethod::First:
                        break;
                }
                if (rank.method == ir::RankMethod::First) {
                    for (std::size_t k = i; k < tie_end; ++k) {
                        const auto value = static_cast<double>(ordinal + (k - i));
                        rank_values[idx[k]] =
                            rank.pct ? value / static_cast<double>(group_end - pos) : value;
                    }
                } else {
                    if (rank.pct) {
                        assigned /= static_cast<double>(group_end - pos);
                    }
                    for (std::size_t k = i; k < tie_end; ++k) {
                        rank_values[idx[k]] = assigned;
                    }
                }
            }

            ordinal += (tie_end - i);
            if (!null_tie || rank.na_option != ir::RankNaOption::Keep) {
                ++dense_rank;
            }
            i = tie_end;
        }
    };

    // Each group's ranks go to its own rows, so groups can be split -- unless
    // they write the shared validity bitmap, whose neighbouring bits share a
    // word and could not be written concurrently.
    const bool writes_validity = rank.na_option == ir::RankNaOption::Keep && !shares_validity;
    for_groups(
        !writes_validity, [] { return 0; },
        [&](std::size_t g, int&) { rank_group(group_begin(g), group_begin(g + 1)); });

    const bool integral = !rank.pct && rank.method != ir::RankMethod::Average;
    if (integral) {
        Column<std::int64_t> out;
        out.resize_for_overwrite(rows);
        std::int64_t* dst = out.data();
        for_row_ranges(&exec, rows, [&](std::size_t b, std::size_t e) {
            for (std::size_t r = b; r < e; ++r) {
                dst[r] = static_cast<std::int64_t>(rank_values[r]);
            }
        });
        ComputedColumn result{.column = std::move(out), .validity = std::nullopt};
        if (rank.na_option == ir::RankNaOption::Keep) {
            result.validity = Nullness::fresh(std::move(validity));
        }
        return result;
    }

    Column<double> out;
    out.resize_for_overwrite(rows);
    std::memcpy(out.data(), rank_values.data(), rows * sizeof(double));
    ComputedColumn result{.column = std::move(out), .validity = std::nullopt};
    if (rank.na_option == ir::RankNaOption::Keep) {
        result.validity = Nullness::fresh(std::move(validity));
    }
    return result;
}

}  // namespace ibex::runtime
