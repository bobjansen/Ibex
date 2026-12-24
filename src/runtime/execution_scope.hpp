// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace ibex::runtime {

/// Row indices bucketed by group, in CSR form.
///
/// CSR — "compressed sparse row", the sparse-matrix layout the name is
/// borrowed from — means two arrays instead of a container per group: one flat
/// buffer holding every element once, and an offsets array marking where each
/// group's run begins. Group `g` owns `flat[offsets[g] .. offsets[g + 1])`,
/// ascending, so `offsets` has one more entry than there are groups and the
/// last one is the total. Reading a group is a pointer and a length; there is
/// no per-group allocation and nothing to chase.
///
/// One flat buffer rather than a vector per group. The per-group vectors it
/// replaces cost an allocation each, and — because a parallel scatter must
/// write by index rather than append — could only be filled concurrently after
/// a `resize` that value-initialised every element. Writing 16MB of zeroes to
/// overwrite them immediately is what made the previous attempt at threading
/// this slower than the serial loop it replaced.
struct GroupedRows {
    // Runtime-sized, deliberately uninitialised, filled by a parallel index
    // scatter -- see the struct comment for why a resize-then-overwrite vector
    // regressed this. `unique_ptr<T[]>` is the idiom for exactly that.
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays)
    std::unique_ptr<std::size_t[]> flat;
    std::vector<std::size_t> offsets;  // group_count + 1 entries

    [[nodiscard]] auto group_count() const noexcept -> std::size_t {
        return offsets.empty() ? 0 : offsets.size() - 1;
    }
    [[nodiscard]] auto operator[](std::size_t g) const noexcept -> std::span<const std::size_t> {
        return {flat.get() + offsets[g], offsets[g + 1] - offsets[g]};
    }
};

/// Immutable, table-global grouping state shared by grouped update stages.
/// `row_gid_storage` owns one deterministic id per absolute input row; `rows`
/// owns the CSR inverse mapping used by every later group-local reader and
/// scatter.
struct GroupedRowPlan {
    // One uninitialised id per absolute input row, written once by
    // `assign_group_ids`; `unique_ptr<T[]>` avoids the value-init a vector forces.
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays)
    std::unique_ptr<std::uint32_t[]> row_gid_storage;
    GroupedRows rows;

    [[nodiscard]] auto row_gid(std::size_t count) const noexcept -> std::span<const std::uint32_t> {
        return {row_gid_storage.get(), count};
    }
};

/// A grouped update over a grouping already decided (`ExecutionScope`).
[[nodiscard]] auto grouped_update_table_with_plan(
    Table input, const std::vector<ir::FieldSpec>& fields,
    const std::vector<ir::ColumnRef>& group_by, const GroupedRowPlan& grouped,
    const ScalarRegistry* scalars, const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<Table, std::string>;

/// What an update decides once, as it is entered, and every stage after
/// reads (SPEC.md 7.4): which partition each row belongs to and the order
/// its rows are read in. A field may overwrite a key column; the scope, not
/// the table, says where each row belongs. The rows' state (rows that may
/// not exist, rows whose place is unknown) stays on the table, which carries
/// it wherever its rows go.
class ExecutionScope {
   public:
    /// Partitioned by `group_by` over `table`'s rows: in order of first
    /// appearance, each partition's rows ascending. The one place a grouped
    /// operator's groups are decided: the keys are resolved once and each
    /// row's partition made explicit, never assigned per chunk (equal keys
    /// recur in later chunks and keep this same partition). Without keys, one
    /// partition holding every row (`whole`), as an aggregate without `by`
    /// reads them.
    [[nodiscard]] static auto grouped(const Table& table,
                                      const std::vector<ir::ColumnRef>& group_by,
                                      const ExecutionContext& exec)
        -> std::expected<ExecutionScope, std::string>;
    /// One partition holding every row, in order.
    [[nodiscard]] static auto whole(std::size_t rows) -> ExecutionScope;
    /// The partitions `grouped` would decide once `table` is sorted by its time
    /// index, over the rows as they are: a row list per partition in the same
    /// order, naming rows of `table`. Nullopt when the sort is needed after all
    /// -- a partition is not in time order as it is -- or when it is cheap or
    /// its order is worth claiming: the rows are sorted already, or sorting
    /// them lays them out partition by partition.
    [[nodiscard]] static auto grouped_as_if_time_sorted(const Table& table,
                                                        const std::vector<ir::ColumnRef>& group_by,
                                                        const ExecutionContext& exec)
        -> std::expected<std::optional<ExecutionScope>, std::string>;

    [[nodiscard]] auto rows() const noexcept -> std::size_t { return rows_; }
    [[nodiscard]] auto partition_count() const noexcept -> std::size_t {
        return plan_->rows.group_count();
    }
    [[nodiscard]] auto partition(std::size_t p) const noexcept -> std::span<const std::size_t> {
        return plan_->rows[p];
    }
    [[nodiscard]] auto plan() const noexcept -> const GroupedRowPlan& { return *plan_; }

    /// The same partitions over the rows laid out partition by partition, as
    /// a grouped window emits them: partition `p` becomes the run of rows
    /// that held it, in the order it held them.
    [[nodiscard]] auto laid_out() const -> ExecutionScope;
    /// Whether the rows already lie partition by partition, in order.
    [[nodiscard]] auto is_laid_out() const noexcept -> bool;

   private:
    /// The same partitions, `order[p]` as partition `p`.
    [[nodiscard]] auto in_order(std::span<const std::size_t> order) const -> ExecutionScope;

    std::shared_ptr<const GroupedRowPlan> plan_;
    std::size_t rows_ = 0;
};

}  // namespace ibex::runtime
