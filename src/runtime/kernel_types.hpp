// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/core/column.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

namespace ibex::runtime::kernel {

/// The non-owning vocabulary kernels exchange data through, per the ownership
/// model CONTRACTS.md states (section 0 for the architecture). Views carry length, validity, and
/// position explicitly and own nothing; the referenced storage must outlive
/// the view (the one-query lease and the operator's chunk lifetime provide
/// that, as they already do for `TableRangeMorsel`).
///
/// Scope of this first slice: the fixed-width representations only
/// (`Int64`, `Double`, `Date`, `Timestamp`). `bool` (bit-packed words) and
/// `std::string` (cumulative offsets) are deliberately not viewable yet —
/// they are the next representations in the plan's "one at a time" order and
/// need their own access shapes rather than a lie that pretends they are
/// arrays.

/// Non-owning view of one fixed-width value array plus its optional
/// validity. Constrained to trivially-copyable value types: that is the
/// type-level claim "a flat array a kernel may copy by `sizeof(T)`" — it
/// covers the fixed-width `Column` alternatives AND raw code arrays
/// (`Column<Categorical>::codes_data()` is `const uint32_t*`, with no
/// `Column<uint32_t>` existing).
/// `validity == nullptr` means every row is valid — the zero-overhead
/// common case CONTRACTS.md §1 defines; `is_valid` never branches on a
/// `nullopt` per row.
///
/// Validity is a raw pointer, never `const std::optional<ValidityBitmap>&`:
/// an optional-by-const-ref parameter silently materializes a temporary
/// from a bare bitmap argument, the temporary dies at the end of the full
/// expression, and the view is left dangling — the plan-borrowing trap in
/// miniature. The borrowing rule is the view's contract.
template <typename T>
    requires std::is_trivially_copyable_v<T>
class ColumnView {
   public:
    ColumnView(const T* data, std::size_t rows, const ValidityBitmap* validity) noexcept
        : data_(data), rows_(rows), validity_(validity) {}

    ColumnView(const Column<T>& column, const ValidityBitmap* validity) noexcept
        : ColumnView(column.data(), column.size(), validity) {}

    [[nodiscard]] auto rows() const noexcept -> std::size_t { return rows_; }
    [[nodiscard]] auto data() const noexcept -> const T* { return data_; }
    [[nodiscard]] auto values() const noexcept -> std::span<const T> { return {data_, rows_}; }
    [[nodiscard]] auto validity() const noexcept -> const ValidityBitmap* { return validity_; }

    /// Row `row` is non-null. A null `validity` view answers true for every
    /// row; a present one is consulted per row.
    [[nodiscard]] auto is_valid(std::size_t row) const noexcept -> bool {
        return validity_ == nullptr || (*validity_)[row];
    }

    [[nodiscard]] auto value(std::size_t row) const noexcept -> const T& { return data_[row]; }

   private:
    const T* data_;
    std::size_t rows_;
    const ValidityBitmap* validity_;
};

/// Integer input values can have either physical width. Pointer-only kernels
/// must explicitly request an owned widening rather than assume contiguity.
template <>
class ColumnView<std::int64_t> {
   public:
    ColumnView(const std::int64_t* data, std::size_t rows, const ValidityBitmap* validity) noexcept
        : wide_(data), rows_(rows), validity_(validity) {}
    // noexcept holds: Column<int64_t>::data() throws only for compact storage,
    // and it is called here only when the column is not compact.
    // NOLINTNEXTLINE(bugprone-exception-escape)
    ColumnView(const Column<std::int64_t>& column, const ValidityBitmap* validity) noexcept
        : wide_(column.is_compact_int32() ? nullptr : column.data()),
          compact_(column.is_compact_int32() ? column.compact_int32_data() : nullptr),
          rows_(column.size()),
          validity_(validity) {}
    [[nodiscard]] auto rows() const noexcept -> std::size_t { return rows_; }
    [[nodiscard]] auto data() const noexcept -> const std::int64_t* { return wide_; }
    [[nodiscard]] auto compact_data() const noexcept -> const std::int32_t* { return compact_; }
    [[nodiscard]] auto validity() const noexcept -> const ValidityBitmap* { return validity_; }
    [[nodiscard]] auto is_valid(std::size_t row) const noexcept -> bool {
        return !validity_ || (*validity_)[row];
    }
    [[nodiscard]] auto value(std::size_t row) const noexcept -> std::int64_t {
        return compact_ ? static_cast<std::int64_t>(compact_[row]) : wide_[row];
    }

   private:
    // A kernel view has no iterator position. Bind the physical base once;
    // retaining IntegerView here leaves its offset in selected-row hot loops.
    const std::int64_t* wide_;
    const std::int32_t* compact_ = nullptr;
    std::size_t rows_;
    const ValidityBitmap* validity_;
};

/// Non-owning view of a chunk's columns, addressed by absolute position.
/// Column identity is by position, not name: a kernel is told positions by
/// the pipeline that resolved names once at construction. Carries the
/// chunk's position in the source index space (`row_offset`, `sequence`)
/// so range kernels can address the shared input the way
/// `TableRangeMorsel` does.
class ChunkView {
   public:
    ChunkView(const Chunk& chunk) : chunk_(&chunk) {}

    [[nodiscard]] auto rows() const noexcept -> std::size_t { return chunk_->rows(); }
    [[nodiscard]] auto columns() const noexcept -> std::size_t { return chunk_->columns.size(); }
    [[nodiscard]] auto column(std::size_t pos) const noexcept -> const ColumnValue& {
        return *chunk_->columns.at(pos).column;
    }
    [[nodiscard]] auto entry(std::size_t pos) const noexcept -> const ColumnEntry& {
        return chunk_->columns.at(pos);
    }
    [[nodiscard]] auto find_column(std::string_view name) const noexcept
        -> std::optional<std::size_t> {
        for (std::size_t pos = 0; pos < columns(); ++pos) {
            if (entry(pos).name == name) {
                return pos;
            }
        }
        return std::nullopt;
    }
    [[nodiscard]] auto validity(std::size_t pos) const noexcept
        -> const std::optional<ValidityBitmap>& {
        return chunk_->columns.at(pos).validity;
    }
    [[nodiscard]] auto row_offset() const noexcept -> std::size_t { return chunk_->row_offset; }
    [[nodiscard]] auto row_state() const noexcept -> const RowState& { return chunk_->row_state; }
    [[nodiscard]] auto sequence() const noexcept -> std::uint64_t { return chunk_->sequence; }
    [[nodiscard]] auto properties() const noexcept -> const TableProperties& {
        return chunk_->properties();
    }

    /// Typed view of column `pos`; terminates on a representation mismatch,
    /// which is a pipeline-construction bug (dispatch chose the wrong
    /// kernel), never a data condition.
    template <typename T>
    [[nodiscard]] auto view(std::size_t pos) const noexcept -> ColumnView<T> {
        const auto& valid = validity(pos);
        return ColumnView<T>(std::get<Column<T>>(column(pos)),
                             valid.has_value() ? &*valid : nullptr);
    }

   private:
    const Chunk* chunk_;
};

/// One output column of a metadata-only map. `source_position` is resolved by
/// the pipeline before this kernel runs; the copied `ColumnEntry` keeps its
/// shared column/validity ownership, while `name` gives project/rename its
/// output label.
struct MappedChunkColumn {
    std::size_t source_position = 0;
    std::string name;
};

/// Project or relabel a chunk without visiting a value row.  The map is an
/// explicit position-addressed kernel input, so project/rename do not rebuild
/// a Table index or hide a name lookup in their row-local execution path.
/// `properties` has already been derived by the caller because whether a
/// column was dropped (project) or relabeled (rename) is logical semantics,
/// not an ownership decision for this kernel.
[[nodiscard]] inline auto map_chunk(ChunkView input, std::span<const MappedChunkColumn> map,
                                    const TableProperties& properties) -> Chunk {
    Chunk output;
    output.columns.reserve(map.size());
    for (const auto& mapped : map) {
        output.columns.push_back(input.entry(mapped.source_position));
        output.columns.back().name = mapped.name;
    }
    output.set_properties(properties);
    output.sequence = input.sequence();
    output.row_offset = input.row_offset();
    output.row_state = input.row_state();  // the same rows
    if (output.columns.empty() && input.columns() == 0) {
        output.logical_rows = input.rows();
    }
    return output;
}

/// The explicit selection shapes a kernel may be handed (CONTRACTS.md §2):
/// never a hidden `std::vector` convention. All three address the SOURCE
/// row space; a contiguous `RowRange` additionally promises that survivor
/// rows are adjacent in the input, which is what lets a gather skip the
/// indirection entirely.
struct RowRange {
    std::size_t begin = 0;
    std::size_t end = 0;  // exclusive

    [[nodiscard]] auto rows() const noexcept -> std::size_t { return end - begin; }
};

struct RowIndices {
    const std::size_t* data = nullptr;
    std::size_t count = 0;  // ascending; duplicates are a caller bug

    [[nodiscard]] auto rows() const noexcept -> std::size_t { return count; }
    [[nodiscard]] auto operator[](std::size_t i) const noexcept -> std::size_t { return data[i]; }
};

struct RowBitmap {
    const ValidityBitmap* bits = nullptr;  // one entry per SOURCE row

    [[nodiscard]] auto test(std::size_t row) const noexcept -> bool { return (*bits)[row]; }
};

/// The engine's native mask shape: 64-row keep-word blocks, as produced by
/// `compute_filter_selection` and consumed word-at-a-time everywhere a
/// filter's survivors are compacted. Words are relative to `row_base`
/// (word `w`, bit `b` denotes source row `row_base + w*64 + b`); iteration
/// yields absolute source rows, ascending — the convention
/// `for_each_selected_row` established.
struct RowWordBlocks {
    const std::uint64_t* words = nullptr;
    std::size_t word_count = 0;
    std::size_t row_base = 0;
};

using Selection = std::variant<RowRange, RowIndices, RowBitmap, RowWordBlocks>;

/// Number of surviving rows a selection denotes. `RowBitmap` cannot answer
/// without the source length, which its caller supplies.
[[nodiscard]] inline auto selection_rows(const Selection& selection, std::size_t source_rows)
    -> std::size_t {
    return std::visit(
        [&](const auto& sel) -> std::size_t {
            using S = std::decay_t<decltype(sel)>;
            if constexpr (std::is_same_v<S, RowBitmap>) {
                std::size_t n = 0;
                for (std::size_t r = 0; r < source_rows; ++r) {
                    n += sel.test(r) ? 1U : 0U;
                }
                return n;
            } else if constexpr (std::is_same_v<S, RowWordBlocks>) {
                std::size_t n = 0;
                for (std::size_t w = 0; w < sel.word_count; ++w) {
                    n += static_cast<std::size_t>(std::popcount(sel.words[w]));
                }
                return n;
            } else {
                return sel.rows();
            }
        },
        selection);
}

}  // namespace ibex::runtime::kernel
