// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <optional>
#include <robin_hood.h>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#ifdef __AVX2__
#include <immintrin.h>
#endif

namespace ibex::runtime {

template <typename T>
[[nodiscard]] inline auto value_reader(const Column<T>& column) {
    if constexpr (std::is_same_v<T, std::int64_t>)
        return column.integer_view();
    else
        return column.data();
}

/// Calls `body` with a raw pointer to `column`'s physical values: `const T*`,
/// or `const std::int32_t*` for an Int64 column held as compact Int32. The
/// width is tested once per call, not per row: hot loops that read through
/// `value_reader`'s `IntegerView` instead cost h2o's one-core joins ~10%.
/// `body` is instantiated for both widths and must return one type.
template <typename T, typename Body>
decltype(auto) with_physical_values(const Column<T>& column, Body&& body) {
    if constexpr (std::is_same_v<T, std::int64_t>) {
        if (column.is_compact_int32()) {
            return body(column.compact_int32_data());
        }
    }
    return body(column.data());
}

/// Widen `count` Int32 values into `dst`. A large output is written with
/// streaming stores, as glibc's memmove does for the equal-width copy it
/// replaces: a plain vector store reads each output line first, which cost a
/// 5M-row compact `lag` +22% against the wide memcpy.
inline void widen_int32(const std::int32_t* src, std::size_t count, std::int64_t* dst) noexcept {
#ifdef __AVX2__
    // 8 MB of output: well past L2, where the read-for-ownership is the cost.
    constexpr std::size_t kStreamRows = std::size_t{1} << 20;
    if (count >= kStreamRows) {
        std::size_t i = 0;
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        for (; i < count && (reinterpret_cast<std::uintptr_t>(dst + i) & 31U) != 0; ++i) {
            dst[i] = src[i];
        }
        for (; i + 4 <= count; i += 4) {
            // NOLINTBEGIN(cppcoreguidelines-pro-type-reinterpret-cast)
            const __m128i narrow = _mm_loadu_si128(reinterpret_cast<const __m128i*>(src + i));
            _mm256_stream_si256(reinterpret_cast<__m256i*>(dst + i), _mm256_cvtepi32_epi64(narrow));
            // NOLINTEND(cppcoreguidelines-pro-type-reinterpret-cast)
        }
        _mm_sfence();
        for (; i < count; ++i) {
            dst[i] = src[i];
        }
        return;
    }
#endif
    std::copy_n(src, count, dst);
}

/// A raw `const T*` over `column`'s values for a long kernel that is not
/// worth compiling per width: the column's own buffer, or for a compact Int64
/// column a copy widened once into `scratch` (the operation's own explicit
/// widening, so only compact storage pays for it). `scratch` must outlive the
/// pointer.
template <typename T>
[[nodiscard]] auto contiguous_values(const Column<T>& column,
                                     ::ibex::detail::NoInitVector<T>& scratch) -> const T* {
    if constexpr (std::is_same_v<T, std::int64_t>) {
        if (column.is_compact_int32()) {
            scratch.resize(column.size());
            widen_int32(column.compact_int32_data(), column.size(), scratch.data());
            return scratch.data();
        }
    }
    return column.data();
}

/// The same for a reader already resolved to an `IntegerView`.
template <typename Body>
decltype(auto) with_physical_values(IntegerView view, Body&& body) {
    if (const auto* wide = view.wide_data()) {
        return body(wide);
    }
    return body(static_cast<const std::int32_t*>(view.physical_data()));
}

enum class ExprType : std::uint8_t {
    Int,
    Double,
    Bool,
    String,
    Categorical,
    Date,
    Timestamp,
    /// Precision and scale come from `infer_decimal_type`, which is only
    /// consulted once this says Decimal.
    Decimal,
};

/// The message for `coalesce` arguments of different types (also an
/// aggregate's `default =` of the wrong type, which is one).
[[nodiscard]] auto coalesce_type_error(ExprType first, ExprType other) -> std::string;

struct StringViewHash {
    using is_transparent = void;
    auto operator()(std::string_view sv) const noexcept -> std::size_t {
        return std::hash<std::string_view>{}(sv);
    }
};

struct StringViewEq {
    using is_transparent = void;
    auto operator()(std::string_view a, std::string_view b) const noexcept -> bool {
        return a == b;
    }
};

// ─── Word-wise validity reads ────────────────────────────────────────────────
//
// A validity bitmap is read through its byte buffer (`buffer_data()` from
// `buffer_offset()`), so an owned bitmap and an external Arrow slice at any bit
// offset take the same path. `operator[]` per row re-tests for an external
// buffer and reassembles one bit at a time; under a partial RowRange, which is
// every morsel after the first, that was the whole cost of carrying nulls.

static_assert(std::endian::native == std::endian::little,
              "validity buffers are read as little-endian words");

/// Bytes of `v`'s buffer a read may touch: exactly enough for its bits, so a
/// load never runs past an external buffer sized to its slice.
[[nodiscard]] inline auto validity_byte_count(const ValidityBitmap& v) noexcept -> std::size_t {
    return (v.buffer_offset() + v.size() + 7) / 8;
}

/// The 64 bits of `bytes` starting at bit `bit`; bits past `byte_count` read 0.
[[nodiscard]] inline auto load_bits64(const std::uint8_t* bytes, std::size_t byte_count,
                                      std::size_t bit) noexcept -> std::uint64_t {
    const std::size_t at = bit / 8;
    const auto shift = static_cast<unsigned>(bit % 8);
    const std::size_t avail = byte_count > at ? byte_count - at : 0;
    std::uint64_t lo = 0;
    if (avail >= 8) {
        std::memcpy(&lo, bytes + at, sizeof(lo));
    } else {
        for (std::size_t k = 0; k < avail; ++k) {
            lo |= std::uint64_t{bytes[at + k]} << (8 * k);
        }
    }
    if (shift == 0) {
        return lo;
    }
    const std::uint64_t hi = avail > 8 ? std::uint64_t{bytes[at + 8]} : 0;
    return (lo >> shift) | (hi << (64 - shift));
}

/// Rows `[off, off + n)` of `v`, one 0/1 byte per row, stored into `out` or
/// (with `kAnd`) ANDed into it. Shared by the two public forms below.
template <bool kAnd>
inline void spread_validity_bytes(const ValidityBitmap& v, std::size_t off, std::size_t n,
                                  std::uint8_t* out) noexcept {
    const std::uint8_t* bytes = v.buffer_data();
    const std::size_t byte_count = validity_byte_count(v);
    const std::size_t first = v.buffer_offset() + off;
    // Spread 8 bits to 8 bytes: replicate the byte, keep bit k in byte k, then
    // carry each nonzero byte (a single power of two) into its low bit.
    const auto spread = [](std::uint64_t byte) noexcept {
        const std::uint64_t x = (byte * 0x0101010101010101ULL) & 0x8040201008040201ULL;
        return ((x + 0x7F7F7F7F7F7F7F7FULL) >> 7U) & 0x0101010101010101ULL;
    };
    std::size_t base = 0;
    for (; base + 64 <= n; base += 64) {
        const std::uint64_t word = load_bits64(bytes, byte_count, first + base);
        for (unsigned k = 0; k < 64; k += 8) {
            std::uint64_t spread_bytes = spread((word >> k) & 0xFFU);
            if constexpr (kAnd) {
                std::uint64_t current = 0;
                std::memcpy(&current, out + base + k, sizeof(current));
                spread_bytes &= current;
            }
            std::memcpy(out + base + k, &spread_bytes, sizeof(spread_bytes));
        }
    }
    if (base < n) {
        const std::uint64_t word = load_bits64(bytes, byte_count, first + base);
        for (std::size_t i = base; i < n; ++i) {
            const auto bit = static_cast<std::uint8_t>((word >> (i - base)) & 1U);
            if constexpr (kAnd) {
                out[i] = static_cast<std::uint8_t>(out[i] & bit);
            } else {
                out[i] = bit;
            }
        }
    }
}

/// Row `off + i` of `v` as a 0/1 byte in `out[i]`, for `i < n`. Writes nothing
/// past `out + n`.
inline void unpack_validity_bytes(const ValidityBitmap& v, std::size_t off, std::size_t n,
                                  std::uint8_t* out) noexcept {
    spread_validity_bytes<false>(v, off, n, out);
}

/// Clear `mask[i]` for every null row `off + i` of `v`, for `i < n`. With 0/1
/// mask bytes this is `mask[i] &= valid(off + i)`.
inline void and_validity_into_bytes(const ValidityBitmap& v, std::size_t off, std::size_t n,
                                    std::uint8_t* mask) noexcept {
    spread_validity_bytes<true>(v, off, n, mask);
}

/// Turn 0/1 mask bytes into their negation in place.
inline void flip_mask_bytes(std::uint8_t* mask, std::size_t n) noexcept {
    for (std::size_t i = 0; i < n; ++i) {
        mask[i] = static_cast<std::uint8_t>(mask[i] ^ 1U);
    }
}

/// AND rows `[off, off + n)` of `v` into the first `n` bits of `out` (which
/// must hold at least `n` bits). Bits of `out` past `n` are left as they are.
inline void and_validity_bits(ValidityBitmap& out, const ValidityBitmap& v, std::size_t off,
                              std::size_t n) {
    const std::uint8_t* bytes = v.buffer_data();
    const std::size_t byte_count = validity_byte_count(v);
    const std::size_t first = v.buffer_offset() + off;
    auto* words = out.words_data();
    const std::size_t full = n / 64;
    for (std::size_t w = 0; w < full; ++w) {
        words[w] &= load_bits64(bytes, byte_count, first + (w * 64));
    }
    if (const std::size_t tail = n % 64; tail != 0) {
        const std::uint64_t keep_high = ~((std::uint64_t{1} << tail) - 1);
        words[full] &= load_bits64(bytes, byte_count, first + (full * 64)) | keep_high;
    }
}

/// Rows `[off, off + n)` of `v` as a dense owned bitmap of `n` bits.
[[nodiscard]] inline auto slice_validity_bits(const ValidityBitmap& v, std::size_t off,
                                              std::size_t n) -> ValidityBitmap {
    ValidityBitmap out(n, true);
    and_validity_bits(out, v, off, n);
    return out;
}

/// Bit `i` set when `bytes[i] != 0`, for the first `lim` (at most 64) bytes;
/// higher bits are zero. The byte-mask-to-bitmap step of every filter result:
/// a whole word at a time, where a per-row `set()` re-tests for an external
/// buffer and does a read-modify-write per bit.
[[nodiscard]] inline auto pack_nonzero_bytes(const std::uint8_t* bytes, std::size_t lim) noexcept
    -> std::uint64_t {
#ifdef __AVX2__
    if (lim == 64) {
        const __m256i zero = _mm256_setzero_si256();
        __m256i lo;
        __m256i hi;
        std::memcpy(&lo, bytes, sizeof(lo));
        std::memcpy(&hi, bytes + 32, sizeof(hi));
        const auto lo_zero =
            static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(lo, zero)));
        const auto hi_zero =
            static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(hi, zero)));
        return ~(static_cast<std::uint64_t>(lo_zero) | (static_cast<std::uint64_t>(hi_zero) << 32));
    }
#endif
    std::uint64_t bits = 0;
    for (std::size_t i = 0; i < lim; ++i) {
        bits |= static_cast<std::uint64_t>(bytes[i] != 0) << i;
    }
    return bits;
}

/// Pack `n` mask bytes into `words` (at least `(n + 63) / 64` of them),
/// overwriting each; bits past `n` in the last word come out zero.
inline void pack_nonzero_bytes_into(const std::uint8_t* bytes, std::size_t n,
                                    std::uint64_t* words) noexcept {
    for (std::size_t w = 0; w * 64 < n; ++w) {
        words[w] = pack_nonzero_bytes(bytes + (w * 64), std::min<std::size_t>(64, n - (w * 64)));
    }
}

// ─── Float64 key identity ───────────────────────────────────────────────────
//
// How a Float64 behaves as a `by`, `distinct`, `count_distinct` or `dcast`
// key: every NaN is ONE key whatever its payload or sign, and -0.0 is 0.0 --
// what Polars, DuckDB and PostgreSQL do. IEEE `==` gives each NaN a group of
// its own, which no grouping wants. Joins keep `==` (SPEC section 5.6): a NaN
// join key matches nothing. Every grouping hash and equality on a double goes
// through these, so a hash and the equality it pairs with cannot disagree.

/// The representative of `v`'s key class: one quiet NaN, and 0.0 for -0.0.
[[nodiscard]] inline auto canonical_key_double(double v) noexcept -> double {
    if (std::isnan(v)) {
        return std::numeric_limits<double>::quiet_NaN();
    }
    return v == 0.0 ? 0.0 : v;
}

/// Whether two doubles are the same key: `==`, plus NaN equals NaN.
[[nodiscard]] inline auto key_doubles_equal(double a, double b) noexcept -> bool {
    return a == b || (std::isnan(a) && std::isnan(b));
}

/// The bits of `v`'s key class; equal exactly when `key_doubles_equal`.
[[nodiscard]] inline auto key_double_bits(double v) noexcept -> std::uint64_t {
    return std::bit_cast<std::uint64_t>(canonical_key_double(v));
}

/// The hash of `v`'s key class.
[[nodiscard]] inline auto key_double_hash(double v) noexcept -> std::size_t {
    return std::hash<double>{}(canonical_key_double(v));
}

/// Hash and equality for a hash container keyed on a double grouping key.
struct KeyDoubleHash {
    auto operator()(double v) const noexcept -> std::size_t { return key_double_hash(v); }
};
struct KeyDoubleEq {
    auto operator()(double a, double b) const noexcept -> bool { return key_doubles_equal(a, b); }
};

/// Hash and equality for a container keyed on a grouping value of type `T`:
/// the key-class pair for a double, the container defaults otherwise.
template <typename T>
using GroupKeyHash =
    std::conditional_t<std::is_same_v<T, double>, KeyDoubleHash, robin_hood::hash<T>>;
template <typename T>
using GroupKeyEq = std::conditional_t<std::is_same_v<T, double>, KeyDoubleEq, std::equal_to<T>>;

struct Mask {
    /// One byte per row, and every filter kernel writes all of them — so the
    /// buffer is left uninitialized rather than filled first. The fill is a
    /// whole extra pass over the mask against a predicate that is often a
    /// single compare, which measured 5-23% on the filter suite. Any new
    /// producer must write every slot: an unwritten byte is garbage, and
    /// garbage is usually truthy, so it selects a row it should not.
    ibex::detail::NoInitVector<uint8_t> value;
    std::optional<std::vector<uint8_t>> valid;  // nullopt = all rows valid

    /// Adopt `v` as this mask's 3VL validity. `off` is the source offset — the
    /// mask itself is always dense, so row `i` reads `(*v)[off + i]`.
    void apply_validity(const ValidityBitmap* v, std::size_t off, std::size_t n) {
        if (v == nullptr) {
            return;
        }
        valid.emplace(n);
        unpack_validity_bytes(*v, off, n, valid->data());
    }
};

[[nodiscard]] auto is_simple_identifier(std::string_view name) -> bool;
[[nodiscard]] auto format_columns(const Table& table) -> std::string;
/// Re-establish the TimeFrame ordering invariant: a table with a time index and
/// no grouping is ordered by that index ascending. A group-major table (any
/// `by` upstream, recorded in `grouped_by`) is left alone -- its ordering is the
/// operator's to state. Callers must therefore set `grouped_by` BEFORE calling
/// this, which `apply_table_properties` does by construction.
auto normalize_time_index(Table& table) -> void;

/// Extract the order-sensitive metadata from a materialized table, so it can be
/// fed to `TableProperties::derive`.
[[nodiscard]] auto table_properties_of(const Table& table) -> TableProperties;

/// Write derived `props` onto `table` (setting or clearing `ordering` /
/// `time_index`) and re-establish the TimeFrame invariant via
/// `normalize_time_index`. The single place metadata lands on a table, so the
/// serial operators and the merger apply it identically — an operator that
/// assigns `table.ordering()` / `table.time_index()` / `table.grouped_by()` directly
/// is bypassing every rule in `TableProperties` and will drift from them.
auto apply_table_properties(Table& table, const TableProperties& props) -> void;
[[nodiscard]] auto int64_to_date_checked(std::int64_t value) -> Date;
[[nodiscard]] auto scalar_from_column(const ColumnValue& column, std::size_t row) -> ScalarValue;
[[nodiscard]] auto column_kind(const ColumnValue& column) -> ExprType;
/// A null of an expression type (a Categorical is a String as a scalar);
/// `decimal` is used only for Decimal.
[[nodiscard]] auto null_of_expr_type(ExprType type, DecimalType decimal = {}) -> NullScalar;
/// The expression type a scalar kind is.
[[nodiscard]] auto expr_type_of_kind(ScalarKind kind) -> ExprType;

inline auto append_value(ColumnValue& out, const ColumnValue& src, std::size_t index) -> void {
    std::visit(
        [&](auto& dst_col) {
            using ColType = std::decay_t<decltype(dst_col)>;
            const auto* src_col = std::get_if<ColType>(&src);
            if (src_col == nullptr) {
                throw std::runtime_error("append_value: source/destination column type mismatch");
            }
            if constexpr (std::is_same_v<ColType, Column<Categorical>>) {
                // A code means something in its own dictionary only.
                if (dst_col.dictionary_identity() == src_col->dictionary_identity()) {
                    dst_col.push_code(src_col->code_at(index));
                } else {
                    dst_col.push_back((*src_col)[index]);
                }
            } else {
                dst_col.push_back((*src_col)[index]);
            }
        },
        out);
}

/// Run `body(begin, end)` over `n` rows, across workers when that is worth it.
///
/// The unit of work is a row range and every range writes a disjoint slice of
/// an already-sized output, so there is no merge and the result is identical to
/// running the ranges in order — which is what lets a gather be threaded without
/// changing a single byte of its answer.
/// The row floor is `exec.parallel_min_rows` — the same knob the rest of the
/// engine gates on, rather than a private constant a test could not reach.
///
/// **Range boundaries are aligned to 64 rows.** That is what makes a bit-packed
/// destination — `Column<bool>`, a validity bitmap — safe to write from several
/// ranges at once: each 64-row word then belongs to exactly one range. The
/// alignment is the same rule `gather_range_into` documents and the sort's
/// (column x range) tasks obey, and it costs only a rounding of the grain. The
/// alternative this replaced was leaving bit-packed columns serial, which
/// answered the same question differently in the same engine.
template <typename Body>
void for_row_ranges(const ExecutionContext* exec, std::size_t n, const Body& body) {
    constexpr std::size_t kMaxRanges = 64;
    constexpr std::size_t kAlign = 64;
    std::size_t ranges = 1;
    if (exec != nullptr && exec->can_fan_out() && n >= exec->parallel_min_rows &&
        !on_worker_pool_thread()) {
        const std::size_t min_rows = std::max<std::size_t>(exec->parallel_min_rows, 1);
        auto& pool = process_worker_pool();
        const std::size_t budget = exec->compute_budget();
        ranges = std::clamp<std::size_t>(n / min_rows, 1, kMaxRanges);
        ranges = std::min({ranges, budget, pool.size()});
    }
    if (ranges < 2) {
        body(std::size_t{0}, n);
        return;
    }
    // Round the grain up to a whole number of 64-row words. Rounding UP (rather
    // than down) keeps the range count at or below `ranges`, so no range is left
    // unvisited by the fixed-size batch below.
    const std::size_t grain = (((n + ranges - 1) / ranges) + kAlign - 1) / kAlign * kAlign;
    std::atomic<std::size_t> cursor{0};
    auto batch = process_worker_pool().submit(ranges, [&](std::size_t) {
        while (true) {
            const std::size_t r = cursor.fetch_add(1, std::memory_order_relaxed);
            const std::size_t begin = r * grain;
            if (begin >= n) {
                return;
            }
            body(begin, std::min(n, begin + grain));
        }
    });
    batch.wait();
}

// Abort with a diagnostic on a broken internal invariant (defined in
// interpreter.cpp). Declared here rather than in interpreter_internal.hpp
// because the gather kernel below needs it and this is the lower layer.
[[noreturn]] void invariant_violation(std::string_view detail);

/// The poison invariants at an operator boundary (SPEC.md 7.1,
/// "Testing", layer 3): each poisoned column's rows ascending, unique, in
/// range and null. Cheap, so always on: it touches only the poisoned rows.
/// A violation is an internal error (`invariant_violation`), naming `where`.
void check_poison_invariants(const Table& table, std::string_view where);

/// Allocate an output column of `rows` rows shaped like `src`, ready to be
/// filled by `gather_range_into`.
///
/// A `Column<std::string>` cannot be sized without first totalling its bytes,
/// so it comes back empty and is built whole by the gather itself.
inline auto make_gather_column(const ColumnValue& src, std::size_t rows) -> ColumnValue {
    return with_meta_of(
        std::visit(
            [&](const auto& col) -> ColumnValue {
                using ColT = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                    if (col.is_compact_int32()) {
                        return ColT::from_compact_int32(
                            ::ibex::detail::NoInitVector<std::int32_t>(rows));
                    }
                }
                if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                    // Shares the source dictionary; only the codes are gathered.
                    return col.with_codes(Column<Categorical>::codes_storage(rows));
                } else if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                    return ColT{};
                } else if constexpr (!std::is_same_v<ColT, Column<bool>> &&
                                     requires(ColT c) { c.resize_for_overwrite(rows); }) {
                    // `gather_range_into` writes every slot in
                    // [0, rows), so value-initializing first is
                    // a whole extra pass over the output.
                    // Date/Timestamp carry default member
                    // initializers and so are not trivially
                    // default constructible; they keep resize().
                    //
                    // Column<bool> is excluded deliberately: its
                    // last word extends past `rows`, and those
                    // tail bits are never written by a gather.
                    // Leaving them indeterminate would make a
                    // whole-word read of the bitmap depend on
                    // uninitialized memory.
                    ColT dst;
                    dst.resize_for_overwrite(rows);
                    return dst;
                } else {
                    ColT dst;
                    dst.resize(rows);
                    return dst;
                }
            },
            src),
        src);
}

/// Copy output rows `[lo, hi)` from `src` through `idx` into an already-sized
/// `dst`.
///
/// **This is the one gather kernel.** Every path that rewrites a column through
/// an index array goes through it — the serial `gather_rows`, the sort's
/// parallel (column x range) tasks, and `gather_column`'s row ranges — so the
/// rules below are stated once and cannot be answered three different ways.
/// (The two-phase filter is the deliberate exception: it writes into a
/// caller-presized output at a prefix-summed offset, which is a different
/// operation and is what lets it split strings this cannot. See
/// `filter_gather_is_thread_safe`.)
///
/// **Concurrency:** output rows are contiguous, so two ranges write disjoint
/// memory for every column that stores at least one addressable unit per row.
/// `Column<bool>` and validity bitmaps pack 64 rows per word, so a caller
/// splitting one column across threads must align its range boundaries to 64 —
/// which is cheap here precisely because the ranges are contiguous, unlike a
/// scattered scatter. Aligning is strictly better than the obvious alternative
/// of leaving bit-packed columns serial: it costs a rounding of the grain and
/// buys the same parallelism every other type gets.
///
/// A string column has no partial form: its flat offsets are cumulative, so it
/// is built whole and `[lo, hi)` must be the entire column. A caller with
/// several columns to gather still parallelizes across them by treating a
/// string as one indivisible task.
///
/// `idx` is a span so a caller holding a raw pointer and a count can call this
/// without materializing a vector; `std::vector<Idx>` converts implicitly.
template <typename Idx>
void gather_range_into(ColumnValue& dst_v, const ColumnValue& src_v, std::span<const Idx> idx,
                       std::size_t lo, std::size_t hi) {
    std::visit(
        [&](const auto& src) {
            using ColT = std::decay_t<decltype(src)>;
            if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                if (lo != 0 || hi != idx.size()) {
                    invariant_violation("gather_rows: a string column has no partial-range form");
                }
                std::size_t total_chars = 0;
                const auto* src_off = src.offsets_data();
                const auto* src_char = src.chars_data();
                for (std::size_t pos = 0; pos < hi; ++pos) {
                    auto si = static_cast<std::size_t>(idx[pos]);
                    total_chars += src_off[si + 1] - src_off[si];
                }
                ColT dst;
                dst.resize_for_gather(hi, total_chars);
                auto* dst_off = dst.offsets_data();
                auto* dst_char = dst.chars_data();
                dst_off[0] = 0;
                // All strings empty: the char buffers may be null, and
                // memcpy from null is undefined even for zero bytes.
                if (total_chars == 0) {
                    std::fill_n(dst_off + 1, hi, 0U);
                    dst_v = std::move(dst);
                    return;
                }
                std::uint32_t cur = 0;
                for (std::size_t pos = 0; pos < hi; ++pos) {
                    auto si = static_cast<std::size_t>(idx[pos]);
                    std::uint32_t len = src_off[si + 1] - src_off[si];
                    std::memcpy(dst_char + cur, src_char + src_off[si], len);
                    cur += len;
                    dst_off[pos + 1] = cur;
                }
                dst_v = std::move(dst);
            } else {
                auto* dst = std::get_if<ColT>(&dst_v);
                if (dst == nullptr) {
                    invariant_violation("gather_rows: source/destination column type mismatch");
                }
                if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                    auto* dp = dst->codes_data();
                    const auto* sp = src.codes_data();
                    for (std::size_t pos = lo; pos < hi; ++pos) {
                        dp[pos] = sp[static_cast<std::size_t>(idx[pos])];
                    }
                } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                    for (std::size_t pos = lo; pos < hi; ++pos) {
                        dst->set(pos, src[static_cast<std::size_t>(idx[pos])]);
                    }
                } else {
                    if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                        if (src.is_compact_int32()) {
                            auto* dp = dst->compact_int32_output();
                            const auto* sp = src.compact_int32_data();
                            for (std::size_t pos = lo; pos < hi; ++pos) {
                                dp[pos] = sp[static_cast<std::size_t>(idx[pos])];
                            }
                            return;
                        }
                    }
                    // Compact sources returned above: the raw Int64 pointer.
                    auto* dp = dst->data();
                    const auto* sp = src.data();
                    for (std::size_t pos = lo; pos < hi; ++pos) {
                        dp[pos] = sp[static_cast<std::size_t>(idx[pos])];
                    }
                }
            }
        },
        src_v);
}

/// Vector overload. Deduction does not convert `std::vector<Idx>` to
/// `std::span<const Idx>`, so the common caller gets a forwarder rather than an
/// explicit template argument at every call site.
template <typename Idx>
void gather_range_into(ColumnValue& dst_v, const ColumnValue& src_v, const std::vector<Idx>& idx,
                       std::size_t lo, std::size_t hi) {
    gather_range_into<Idx>(dst_v, src_v, std::span<const Idx>{idx}, lo, hi);
}

/// Copy output rows `[lo, hi)` of a validity bitmap. Same 64-row alignment rule
/// as `gather_range_into`.
template <typename Idx>
void gather_validity_range(ValidityBitmap& dst, const ValidityBitmap& src, std::span<const Idx> idx,
                           std::size_t lo, std::size_t hi) {
    auto* dst_words = dst.words_data();
    const auto* src_bytes = src.buffer_data();
    const std::size_t src_offset = src.buffer_offset();
    for (std::size_t pos = lo; pos < hi; ++pos) {
        const std::size_t source_bit = src_offset + static_cast<std::size_t>(idx[pos]);
        const bool valid = ((src_bytes[source_bit / 8] >> (source_bit % 8)) & 0x01U) != 0U;
        const auto mask = ValidityBitmap::word_type{1} << (pos % 64);
        if (valid) {
            dst_words[pos / 64] |= mask;
        } else {
            dst_words[pos / 64] &= ~mask;
        }
    }
}

/// Vector overload, for the same deduction reason as `gather_range_into`'s.
template <typename Idx>
void gather_validity_range(ValidityBitmap& dst, const ValidityBitmap& src,
                           const std::vector<Idx>& idx, std::size_t lo, std::size_t hi) {
    gather_validity_range<Idx>(dst, src, std::span<const Idx>{idx}, lo, hi);
}

/// Bulk-gather rows from `src` into a new column using the index array.
/// One std::visit per column, not per row — much faster for large gathers.
///
/// This is `gather_rows`' single-column form and shares its kernel:
/// `make_gather_column` sizes the output and `gather_range_into` fills it, so
/// the per-type concurrency rules are stated once, in that kernel, instead of
/// being answered differently here. `exec` splits the fill across 64-row-aligned
/// row ranges, which covers every type but `std::string` — a string's flat
/// offsets are cumulative, so a range cannot know where to write without a
/// prefix pass, and it is gathered whole in one call.
///
/// `exec` is REQUIRED rather than defaulted. It was optional, and half the call
/// sites then gathered serially by omission rather than by decision — nothing in
/// the signature said which was intended. Pass `nullptr` to mean serial, and say
/// why.
[[nodiscard]] inline auto gather_column(const ColumnValue& src, const std::size_t* indices,
                                        std::size_t n, const ExecutionContext* exec)
    -> ColumnValue {
    const std::span<const std::size_t> idx{indices, n};
    ColumnValue out = make_gather_column(src, n);
    if (std::holds_alternative<Column<std::string>>(src)) {
        gather_range_into(out, src, idx, 0, n);  // indivisible: whole column or nothing
        return out;
    }
    for_row_ranges(exec, n, [&](std::size_t begin, std::size_t end) {
        gather_range_into(out, src, idx, begin, end);
    });
    return out;
}

/// True when `value` occurs in `idx[0, n)`. The usual question is "did a join
/// emit any null sentinel", and the usual answer is no, so the whole index is
/// read: it goes as a vectorized OR over fixed blocks, stopping at the first
/// block with a hit, where a test-and-exit per row stays scalar.
[[nodiscard]] inline auto index_contains(const std::size_t* idx, std::size_t n,
                                         std::size_t value) noexcept -> bool {
    constexpr std::size_t kBlock = 512;
    std::size_t i = 0;
    for (; i + kBlock <= n; i += kBlock) {
        std::uint64_t hit = 0;
        for (std::size_t k = 0; k < kBlock; ++k) {
            hit |= static_cast<std::uint64_t>(idx[i + k] == value);
        }
        if (hit != 0) {
            return true;
        }
    }
    std::uint64_t hit = 0;
    for (; i < n; ++i) {
        hit |= static_cast<std::uint64_t>(idx[i] == value);
    }
    return hit != 0;
}

/// Bulk-gather rows from `src`, treating sentinel values (`null_index`, e.g. SIZE_MAX) as null
/// positions that receive default values. Returns the new column plus a validity bitmap if any
/// nulls exist. `null_index` is nullopt when the caller already knows `indices` holds no
/// sentinel: the answer is the same, without a scan of the whole index array per column.
[[nodiscard]] inline auto gather_column_with_nulls(const ColumnValue& src,
                                                   const std::size_t* indices, std::size_t n,
                                                   std::optional<std::size_t> null_index,
                                                   const ExecutionContext* exec)
    -> std::pair<ColumnValue, std::optional<ValidityBitmap>> {
    auto gathered = std::visit(
        [&](const auto& col) -> std::pair<ColumnValue, std::optional<ValidityBitmap>> {
            using ColT = std::decay_t<decltype(col)>;
            if (!null_index.has_value() || !index_contains(indices, n, *null_index)) {
                // The no-sentinel fast path is a plain gather, so it gets the
                // shared kernel and the caller's parallelism. The sentinel path
                // below stays serial: it branches per row and writes a validity
                // bit alongside each value, which is a different kernel.
                return {gather_column(src, indices, n, exec), std::nullopt};
            }
            const std::size_t null_row = *null_index;
            ValidityBitmap bm(n, true);
            if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                Column<Categorical>::codes_storage codes(n);
                const auto* sp = col.codes_data();
                for (std::size_t i = 0; i < n; ++i) {
                    if (indices[i] != null_row) {
                        codes[i] = sp[indices[i]];
                    } else {
                        codes[i] = 0;
                        bm.set(i, false);
                    }
                }
                return {col.with_codes(std::move(codes)), std::move(bm)};
            } else if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                const auto* src_off = col.offsets_data();
                const char* src_char = col.chars_data();
                std::size_t total_chars = 0;
                for (std::size_t i = 0; i < n; ++i) {
                    if (indices[i] != null_row)
                        total_chars += src_off[indices[i] + 1] - src_off[indices[i]];
                }
                ColT dst;
                dst.resize_for_gather(n, total_chars);
                auto* dst_off = dst.offsets_data();
                char* dst_char = dst.chars_data();
                dst_off[0] = 0;
                std::uint32_t cur = 0;
                for (std::size_t i = 0; i < n; ++i) {
                    if (indices[i] != null_row) {
                        std::uint32_t len = src_off[indices[i] + 1] - src_off[indices[i]];
                        ::memcpy(dst_char + cur, src_char + src_off[indices[i]], len);
                        cur += len;
                    } else {
                        bm.set(i, false);
                    }
                    dst_off[i + 1] = cur;
                }
                return {std::move(dst), std::move(bm)};
            } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                ColT dst;
                dst.resize(n, false);
                for (std::size_t i = 0; i < n; ++i) {
                    if (indices[i] != null_row) {
                        dst.set(i, col[indices[i]]);
                    } else {
                        bm.set(i, false);
                    }
                }
                return {std::move(dst), std::move(bm)};
            } else {
                if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                    // Compact stays compact, as in `gather_columns_batched`.
                    if (col.is_compact_int32()) {
                        auto dst =
                            ColT::from_compact_int32(::ibex::detail::NoInitVector<std::int32_t>(n));
                        auto* dp = dst.compact_int32_output();
                        const auto* sp = col.compact_int32_data();
                        for (std::size_t i = 0; i < n; ++i) {
                            if (indices[i] != null_row) {
                                dp[i] = sp[indices[i]];
                            } else {
                                dp[i] = 0;
                                bm.set(i, false);
                            }
                        }
                        return {std::move(dst), std::move(bm)};
                    }
                }
                ColT dst;
                dst.resize(n);
                auto* dp = dst.data();
                const auto* sp = col.data();  // compact sources returned above
                for (std::size_t i = 0; i < n; ++i) {
                    if (indices[i] != null_row) {
                        dp[i] = sp[indices[i]];
                    } else {
                        dp[i] = {};
                        bm.set(i, false);
                    }
                }
                return {std::move(dst), std::move(bm)};
            }
        },
        src);
    // The values keep their meaning through a gather; only the rows changed.
    gathered.first = with_meta_of(std::move(gathered.first), src);
    return gathered;
}

/// A gathered column and the validity bitmap that came with it.
using GatheredColumn = std::pair<ColumnValue, std::optional<ValidityBitmap>>;

/// Gather a whole column entry through `idx`, serially. A `null_index` entry
/// and a null source row both come out null, so the result carries the
/// sentinel nulls and the source's own together. Pass nullopt when `idx` is
/// known to hold no sentinel (see `gather_column_with_nulls`).
[[nodiscard]] inline auto gather_entry_with_nulls(const ColumnEntry& entry, const std::size_t* idx,
                                                  std::size_t total,
                                                  std::optional<std::size_t> null_index)
    -> GatheredColumn {
    auto [column, validity] =
        gather_column_with_nulls(*entry.column, idx, total, null_index, nullptr);
    if (!entry.validity.has_value()) {
        return {std::move(column), std::move(validity)};
    }
    // No sentinel: every index is a real row, and SIZE_MAX is never one.
    const std::size_t null_row = null_index.value_or(static_cast<std::size_t>(-1));
    ValidityBitmap bitmap =
        validity.has_value() ? std::move(*validity) : ValidityBitmap(total, true);
    for (std::size_t i = 0; i < total; ++i) {
        if (idx[i] != null_row && !(*entry.validity)[idx[i]]) {
            bitmap.set(i, false);
        }
    }
    return {std::move(column), std::move(bitmap)};
}

/// One column in a multi-column gather.
struct ColumnGatherJob {
    const ColumnValue* column = nullptr;
    const ValidityBitmap* validity = nullptr;  ///< null when the source has none
    const std::size_t* idx = nullptr;          ///< output row -> source row
    /// Set when the CALLER knows this column cannot be written by range.
    bool indivisible = false;
    /// Set when `idx` holds this sentinel for an output row with no source row
    /// (a join's unmatched side). Such a row comes out as the type's default
    /// and null, and the result always carries a validity bitmap -- the
    /// `gather_column_with_nulls` contract, written by range.
    std::optional<std::size_t> null_index = std::nullopt;
};

/// Gather several columns in ONE worker batch, as (column x range) tasks.
///
/// This is the shape `gather_rows_parallel` (sort.cpp) uses, made available to
/// the operators that gather a whole output at once. The alternative — calling
/// `gather_column` in a loop over columns and letting each call fan out its own
/// rows — submits and waits a batch PER COLUMN, and measurement says the
/// barrier eats the parallel gather it buys (the two inner-join benchmarks came
/// out +1.8% / +5.0% that way: inside the noise floor, so not a regression, but
/// no win either on an output that clears every gate).
///
/// Two kinds of task share the list:
///   * a (column, range) task, whose ranges are 64-ALIGNED so a bit-packed
///     destination (`Column<bool>`, a validity bitmap) never has two ranges in
///     one word;
///   * a whole-column task, for a job the caller marked `indivisible` or a
///     bit-packed column with sentinels. Those still run CONCURRENTLY WITH the
///     other columns, which is the point of batching.
///
/// String columns are written by range too: a first batch counts each range's
/// bytes, which fixes every range's first byte, and the main batch then writes
/// offsets and bytes per range. A whole-column string task left one worker
/// gathering every string while the rest waited (a left join's one string
/// column: 21 ms of a 21 ms statement was that wait).
///
/// `gather_whole(j)` produces job `j`'s column in full. It is used for the
/// indivisible tasks and for the serial fallback, so a caller with extra
/// per-column semantics (the join's sentinel handling) keeps them in one place.
/// It takes the INDEX rather than the job so a caller can reach its own
/// parallel array of per-column state.
template <typename GatherWhole>
[[nodiscard]] auto gather_columns_batched(std::span<const ColumnGatherJob> jobs, std::size_t total,
                                          const ExecutionContext* exec,
                                          const GatherWhole& gather_whole)
    -> std::vector<GatheredColumn> {
    std::vector<GatheredColumn> out(jobs.size());

    const std::size_t pool_size = process_worker_pool().size();
    // `exec` is checked for null by `worth_it` below, so the budget must be
    // null-safe rather than assume it: the value is unused when there is no
    // context, but reading it is not.
    const std::size_t budget = exec != nullptr ? exec->compute_budget() : pool_size;
    const std::size_t threads = std::min(budget, pool_size);
    const bool worth_it = exec != nullptr && exec->can_fan_out() && !on_worker_pool_thread() &&
                          threads >= 2 && !jobs.empty() && total > 0 &&
                          total >= exec->parallel_min_rows;

    if (!worth_it) {
        // Serial by decision: the fan-out choice is made here, once, so the
        // per-column body must not make it again.
        for (std::size_t j = 0; j < jobs.size(); ++j) {
            out[j] = gather_whole(j);
        }
        return out;
    }

    struct Task {
        std::size_t job = 0;
        std::size_t lo = 0;
        std::size_t hi = 0;
        bool indivisible = false;
        std::uint64_t char_base = 0;  ///< a string range's first output byte
    };

    // Enough tasks that one slow column cannot strand the rest, rounded up to
    // whole 64-row words so no two tasks share a bit-packed word.
    constexpr std::size_t kAlign = 64;
    std::size_t span = (total + (threads * 4) - 1) / (threads * 4);
    span = ((span + kAlign - 1) / kAlign) * kAlign;
    span = std::max(span, kAlign);

    const auto is_string = [&](const ColumnGatherJob& job) {
        return std::holds_alternative<Column<std::string>>(*job.column);
    };
    // Tasks are laid out range-major and a worker claims a whole range, every
    // column of it (below), so a range's index slice is read from memory once
    // and from cache for the other columns. Column-major, each column re-read
    // its whole index from memory -- for a nine-column join output, most of
    // the bytes the gather moved (h2o join q1: output assembly 28 -> 21 ms).
    // Ranges are capped so that slice (8 bytes a row) stays in L2 while the
    // worker goes through the columns: interleaved, h2o join q1 ran ~31 ms
    // with the cap against ~35 ms without, q2 ~35 against ~38.
    constexpr std::size_t kCachedRangeRows = std::size_t{1} << 14;
    span = std::min(span, kCachedRangeRows);
    std::vector<Task> tasks;
    tasks.reserve(jobs.size() * ((total / span) + 1));
    std::vector<std::size_t> ranged_jobs;
    ranged_jobs.reserve(jobs.size());
    for (std::size_t j = 0; j < jobs.size(); ++j) {
        const auto& job = jobs[j];
        const bool bool_with_nulls =
            job.null_index.has_value() && std::holds_alternative<Column<bool>>(*job.column);
        if (job.indivisible || bool_with_nulls) {
            tasks.push_back({.job = j, .lo = 0, .hi = total, .indivisible = true});
            continue;
        }
        // Allocate before the fan-out: the destinations must not be reshaped
        // once workers hold references into `out`. A string column is sized
        // once its byte count is known, below.
        if (!is_string(job)) {
            out[j].first = make_gather_column(*job.column, total);
        }
        if (job.validity != nullptr || job.null_index.has_value()) {
            out[j].second = ValidityBitmap(total, false);
        }
        ranged_jobs.push_back(j);
    }
    // Indivisible tasks first, each its own unit; then one unit per range,
    // holding that range's task for every ranged column.
    std::vector<std::size_t> unit_begin;
    unit_begin.reserve(tasks.size() + (total / span) + 2);
    for (std::size_t t = 0; t < tasks.size(); ++t) {
        unit_begin.push_back(t);
    }
    if (!ranged_jobs.empty()) {
        for (std::size_t lo = 0; lo < total; lo += span) {
            unit_begin.push_back(tasks.size());
            for (const std::size_t j : ranged_jobs) {
                tasks.push_back(
                    {.job = j, .lo = lo, .hi = std::min(lo + span, total), .indivisible = false});
            }
        }
    }
    unit_begin.push_back(tasks.size());
    if (tasks.empty()) {
        return out;
    }
    const std::size_t units = unit_begin.size() - 1;

    std::atomic<std::size_t> cursor{0};
    // A worker claims a unit -- an indivisible task, or one range of every
    // ranged column -- and runs its tasks in order.
    const auto run_tasks = [&](const auto& body) {
        cursor.store(0, std::memory_order_relaxed);
        auto batch = process_worker_pool().submit(std::min(threads, units), [&](std::size_t) {
            while (true) {
                const std::size_t u = cursor.fetch_add(1, std::memory_order_relaxed);
                if (u >= units) {
                    return;
                }
                for (std::size_t t = unit_begin[u]; t < unit_begin[u + 1]; ++t) {
                    body(t);
                }
            }
        });
        batch.wait();
    };

    // Strings: count each range's bytes, then give every range its first byte
    // (ranges in row order) and size each column once.
    if (std::ranges::any_of(
            tasks, [&](const Task& t) { return !t.indivisible && is_string(jobs[t.job]); })) {
        std::vector<std::uint64_t> range_chars(tasks.size(), 0);
        run_tasks([&](std::size_t t) {
            const auto& task = tasks[t];
            const auto& job = jobs[task.job];
            if (task.indivisible || !is_string(job)) {
                return;
            }
            const auto* offsets = std::get<Column<std::string>>(*job.column).offsets_data();
            std::uint64_t chars = 0;
            for (std::size_t pos = task.lo; pos < task.hi; ++pos) {
                const std::size_t row = job.idx[pos];
                if (job.null_index.has_value() && row == *job.null_index) {
                    continue;
                }
                chars += offsets[row + 1] - offsets[row];
            }
            range_chars[t] = chars;
        });
        std::vector<std::uint64_t> job_chars(jobs.size(), 0);
        for (std::size_t t = 0; t < tasks.size(); ++t) {
            if (!tasks[t].indivisible && is_string(jobs[tasks[t].job])) {
                tasks[t].char_base = job_chars[tasks[t].job];
                job_chars[tasks[t].job] += range_chars[t];
            }
        }
        for (std::size_t j = 0; j < jobs.size(); ++j) {
            if (is_string(jobs[j]) && std::ranges::any_of(tasks, [&](const Task& t) {
                    return t.job == j && !t.indivisible;
                })) {
                Column<std::string> strings;
                strings.resize_for_gather(total, static_cast<std::size_t>(job_chars[j]));
                strings.offsets_data()[0] = 0;
                out[j].first = std::move(strings);
            }
        }
    }

    run_tasks([&](std::size_t t) {
        const auto& task = tasks[t];
        const auto& job = jobs[task.job];
        if (task.indivisible) {
            out[task.job] = gather_whole(task.job);
            return;
        }
        const std::span<const std::size_t> idx{job.idx, total};
        if (!job.null_index.has_value() && !is_string(job)) {
            gather_range_into(out[task.job].first, *job.column, idx, task.lo, task.hi);
            if (job.validity != nullptr) {
                gather_validity_range(*out[task.job].second, *job.validity, idx, task.lo, task.hi);
            }
            return;
        }
        // A sentinel row is the default value and null; any other row is the
        // source value, null where the source is.
        const std::size_t null_row = job.null_index.value_or(static_cast<std::size_t>(-1));
        ValidityBitmap* valid = out[task.job].second ? &*out[task.job].second : nullptr;
        const auto mark = [&](std::size_t pos, std::size_t row) {
            if (valid != nullptr) {
                valid->set(pos,
                           row != null_row && (job.validity == nullptr || (*job.validity)[row]));
            }
        };
        std::visit(
            [&](auto& dst) {
                using ColT = std::decay_t<decltype(dst)>;
                const auto& src = std::get<ColT>(*job.column);
                if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                    const auto* src_off = src.offsets_data();
                    const char* src_char = src.chars_data();
                    auto* dst_off = dst.offsets_data();
                    char* dst_char = dst.chars_data();
                    auto cur = static_cast<std::uint32_t>(task.char_base);
                    for (std::size_t pos = task.lo; pos < task.hi; ++pos) {
                        const std::size_t row = idx[pos];
                        if (row != null_row) {
                            const std::uint32_t len = src_off[row + 1] - src_off[row];
                            if (len != 0) {
                                std::memcpy(dst_char + cur, src_char + src_off[row], len);
                            }
                            cur += len;
                        }
                        dst_off[pos + 1] = cur;
                        mark(pos, row);
                    }
                } else if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                    auto* dp = dst.codes_data();
                    const auto* sp = src.codes_data();
                    for (std::size_t pos = task.lo; pos < task.hi; ++pos) {
                        const std::size_t row = idx[pos];
                        dp[pos] = row != null_row ? sp[row] : 0;
                        mark(pos, row);
                    }
                } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                    invariant_violation("gather_columns_batched: bool with nulls is whole-column");
                } else {
                    if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                        if (src.is_compact_int32()) {
                            auto* dp = dst.compact_int32_output();
                            const auto* sp = src.compact_int32_data();
                            for (std::size_t pos = task.lo; pos < task.hi; ++pos) {
                                const std::size_t row = idx[pos];
                                dp[pos] = row != null_row ? sp[row] : 0;
                                mark(pos, row);
                            }
                            return;
                        }
                    }
                    auto* dp = dst.data();
                    const auto* sp = src.data();  // compact sources returned above
                    for (std::size_t pos = task.lo; pos < task.hi; ++pos) {
                        const std::size_t row = idx[pos];
                        dp[pos] = row != null_row ? sp[row] : typename ColT::value_type{};
                        mark(pos, row);
                    }
                }
            },
            out[task.job].first);
    });
    return out;
}

/// Append a default (zero / empty) value to a type-erased column.
inline auto append_default(ColumnValue& col) -> void {
    std::visit(
        [](auto& c) {
            using ColType = std::decay_t<decltype(c)>;
            if constexpr (std::is_same_v<ColType, Column<std::int64_t>>) {
                c.push_back(std::int64_t{0});
            } else if constexpr (std::is_same_v<ColType, Column<double>>) {
                c.push_back(0.0);
            } else if constexpr (std::is_same_v<ColType, Column<std::string>>) {
                c.push_back(std::string_view{});
            } else if constexpr (std::is_same_v<ColType, Column<Categorical>>) {
                c.push_code(0);
            } else {
                c.push_back({});
            }
        },
        col);
}

/// Append `count` default (zero / empty) values to a type-erased column.
inline auto append_defaults(ColumnValue& col, std::size_t count) -> void {
    std::visit(
        [count](auto& c) {
            using ColType = std::decay_t<decltype(c)>;
            if constexpr (std::is_same_v<ColType, Column<std::int64_t>>) {
                (void)c.insert(c.end(), count, std::int64_t{0});
            } else if constexpr (std::is_same_v<ColType, Column<double>>) {
                (void)c.insert(c.end(), count, 0.0);
            } else if constexpr (std::is_same_v<ColType, Column<std::string>>) {
                for (std::size_t i = 0; i < count; ++i)
                    c.push_back(std::string_view{});
            } else if constexpr (std::is_same_v<ColType, Column<Categorical>>) {
                for (std::size_t i = 0; i < count; ++i)
                    c.push_code(0);
            } else {
                for (std::size_t i = 0; i < count; ++i)
                    c.push_back({});
            }
        },
        col);
}

[[nodiscard]] inline auto make_empty_like(const ColumnValue& src) -> ColumnValue {
    return with_meta_of(std::visit(
                            [](const auto& col) -> ColumnValue {
                                using ColType = std::decay_t<decltype(col)>;
                                if constexpr (std::is_same_v<ColType, Column<Categorical>>) {
                                    return col.with_codes();
                                }
                                return ColType{};
                            },
                            src),
                        src);
}

}  // namespace ibex::runtime
