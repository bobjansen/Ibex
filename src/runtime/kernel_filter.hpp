// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/operator.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>
#include <vector>

namespace ibex::runtime::kernel {

/// Predicate route chosen once at operator construction. `Auto` preserves the
/// compatibility behavior for non-physical callers; `NativePredicate` skips
/// re-classifying an already-proven ChunkView predicate for every morsel.
enum class FilterChunkRoute : std::uint8_t { Auto, NativePredicate };

[[nodiscard]] auto supports_native_chunk_predicate(const ir::Expr& predicate) -> bool;

/// Chunk-level entry points for the established vectorized filter evaluator.
/// They own the temporary Table bridge and preserve morsel transport identity,
/// leaving chunked operators and the physical executor one shared seam.
///
/// `externs` runs an extern call in the predicate; see `compute_mask`.
[[nodiscard]] auto filter_chunk(Chunk input, const ir::Expr& predicate,
                                const ScalarRegistry* scalars, const ExternRegistry* externs,
                                FilterChunkRoute route = FilterChunkRoute::Auto)
    -> std::expected<Chunk, std::string>;
[[nodiscard]] auto filter_project_chunk(Chunk input, const ir::Expr& predicate,
                                        const std::vector<ir::ColumnRef>& columns,
                                        const ScalarRegistry* scalars,
                                        const ExternRegistry* externs,
                                        FilterChunkRoute route = FilterChunkRoute::Auto)
    -> std::expected<Chunk, std::string>;
[[nodiscard]] auto filter_limit_chunk(Chunk input, const ir::Expr& predicate, std::size_t row_limit,
                                      const ScalarRegistry* scalars,
                                      const ExternRegistry* externs)
    -> std::expected<Chunk, std::string>;
[[nodiscard]] auto project_chunk(const Chunk& input, const std::vector<ir::ColumnRef>& columns)
    -> std::expected<Chunk, std::string>;
/// The input columns a fused filter→update→project reads: every column an
/// update field references, and every projected column the update does not
/// produce. A filter gathers only these.
[[nodiscard]] auto update_project_input_columns(const std::vector<ir::FieldSpec>& fields,
                                                const std::vector<ir::ColumnRef>& project_columns)
    -> std::vector<ir::ColumnRef>;
/// The update and projection of a fused filter→update→project, over rows
/// that already passed its filter.
[[nodiscard]] auto update_project_chunk(Chunk input, const std::vector<ir::FieldSpec>& fields,
                                        const std::vector<ir::ColumnRef>& project_columns,
                                        const ScalarRegistry* scalars,
                                        const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<Chunk, std::string>;
[[nodiscard]] auto filter_update_project_chunk(
    Chunk input, const ir::Expr& predicate, const std::vector<ir::FieldSpec>& fields,
    const std::vector<ir::ColumnRef>& project_columns,
    const std::vector<ir::ColumnRef>& gather_columns, const ScalarRegistry* scalars,
    const ExternRegistry* externs, const ExecutionContext& exec,
    FilterChunkRoute route = FilterChunkRoute::Auto) -> std::expected<Chunk, std::string>;

}  // namespace ibex::runtime::kernel
