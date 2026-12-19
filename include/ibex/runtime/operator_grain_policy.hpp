// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#pragma once

#include <cstddef>

namespace ibex::runtime {

/// Work grains for the remaining row-range executors. Shared query admission
/// (parallel_min_rows), worker budgets and algorithm memory limits still apply.
struct OperatorGrainPolicy {
    std::size_t filter_bounds_rows = 65536;
    std::size_t update_bucket_rows = 32768;
    std::size_t window_split_rows = 32768;
    std::size_t decimal_partial_rows = 65536;
    std::size_t map_min_rows = 4096;
    std::size_t map_max_rows = 65536;
    std::size_t map_morsels_per_worker = 4;
    /// The most rows, and bytes, in one slice of the rows a join adds for its
    /// poisoned keys (`PoisonJoinCursor`); a single larger row still makes one.
    std::size_t poison_join_slice_rows = 65536;
    std::size_t poison_join_slice_bytes = std::size_t{16} << 20U;
    /// The most bytes the indexes that join's poisoned rows build on their
    /// known key components may take; past it they scan. Zero: always scan.
    std::size_t poison_join_index_bytes = std::size_t{64} << 20U;

    [[nodiscard]] constexpr auto valid() const noexcept -> bool {
        return filter_bounds_rows != 0 && update_bucket_rows != 0 && window_split_rows != 0 &&
               decimal_partial_rows != 0 && map_min_rows != 0 && map_max_rows >= map_min_rows &&
               map_morsels_per_worker != 0 && poison_join_slice_rows != 0 &&
               poison_join_slice_bytes != 0;
    }
};

}  // namespace ibex::runtime
