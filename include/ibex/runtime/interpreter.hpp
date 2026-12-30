// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/core/asof.hpp>
#include <ibex/core/column.hpp>
#include <ibex/core/compiler.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/aggregate_discovery_policy.hpp>
#include <ibex/runtime/aggregate_phase_policy.hpp>
#include <ibex/runtime/join_threshold_policy.hpp>
#include <ibex/runtime/operator_grain_policy.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <functional>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::runtime {

class ExecutionProfileState;
class ExternRegistry;

/// The kind of a scalar value; lives in core so the null alternative of every
/// ScalarValue alias can record it.
using ibex::ScalarKind;

// Column<Decimal> is last so no alternative index that predates it moves.
using ColumnValue =
    std::variant<Column<std::int64_t>, Column<double>, Column<std::string>, Column<Categorical>,
                 Column<Date>, Column<Timestamp>, Column<bool>, Column<Decimal>>;
// A scalar value, or a null of a recorded type (core/scalar_value.hpp): the one
// value type of every evaluator. Extern arguments remain null-free -- a null
// is rejected before the call, it never reaches an extern.
using ibex::ScalarValue;

/// The precision and scale of a Decimal column. Absent metadata on a Decimal
/// column is a producer bug; reading it as scale 0 is the least surprising
/// fallback (see `ColumnMeta::decimal`).
[[nodiscard]] inline auto decimal_type_of(const Column<Decimal>& col) noexcept -> DecimalType {
    return col.meta().decimal.value_or(DecimalType{});
}

/// The units a scalar holds when written into a `Decimal(target)` column.
/// Decimals are rescaled (rounding half away from zero), Int64 read exactly.
/// A value that does not fit is a `decimal overflow` error -- thrown, since
/// the value-appending helpers this serves have no error channel and the
/// interpreter's entry points turn an exception into a query error.
[[nodiscard]] inline auto decimal_units_for(const ScalarValue& value, DecimalType target)
    -> Int128 {
    Int128 out = 0;
    if (const auto* d = std::get_if<DecimalValue>(&value)) {
        if (!decimal::rescale(d->units, d->type.scale, target.scale, out) ||
            !decimal::fits(out, target.precision)) {
            throw std::runtime_error("decimal overflow: " + decimal::to_string(*d) +
                                     " does not fit " + decimal::type_name(target));
        }
        return out;
    }
    if (const auto* i = std::get_if<std::int64_t>(&value)) {
        auto r = decimal::from_int64(*i, target);
        if (!r) {
            throw std::runtime_error(r.error());
        }
        return *r;
    }
    throw std::runtime_error("expected a Decimal value for a " + decimal::type_name(target) +
                             " column");
}

/// An empty Decimal column of type `t`.
[[nodiscard]] inline auto make_decimal_column(DecimalType t) -> Column<Decimal> {
    Column<Decimal> col;
    ColumnMeta meta;
    meta.decimal = t;
    col.set_meta(meta);
    return col;
}

/// A `Decimal(t)` column holding `values`, each fitted to `t` (see
/// `decimal_units_for`). The spelling generated C++ uses for a decimal list.
[[nodiscard]] inline auto decimal_column(DecimalType t, std::initializer_list<DecimalValue> values)
    -> Column<Decimal> {
    Column<Decimal> col = make_decimal_column(t);
    col.reserve(values.size());
    for (const auto& v : values) {
        col.push_back(Decimal{decimal_units_for(ScalarValue{v}, t)});
    }
    return col;
}

/// True when a ScalarValue holds the null alternative.
[[nodiscard]] inline auto is_null_scalar(const ScalarValue& v) -> bool {
    return std::holds_alternative<ibex::NullScalar>(v);
}

/// The kind of a scalar: the alternative it holds, or for a null the kind it
/// stands in for.
[[nodiscard]] auto scalar_kind(const ScalarValue& v) -> ScalarKind;

/// A null of `column`'s type: what a null cell of it is as a scalar. A
/// Categorical column's cells are Strings.
[[nodiscard]] auto null_of_column(const ColumnValue& column) -> NullScalar;

/// Copy the value-metadata of `src` onto a column derived from it.
///
/// The single place a derived column inherits what its values mean. Every
/// helper that builds one column out of another routes through it, so an
/// operator that gathers, copies, or empties a column cannot silently strip its
/// time zone -- the alternative is remembering to carry it at ~40 call sites,
/// which is how the table-metadata bugs happened.
[[nodiscard]] inline auto with_meta_of(ColumnValue out, const ColumnValue& src) -> ColumnValue {
    const ColumnMeta meta = std::visit([](const auto& col) { return col.meta(); }, src);
    std::visit([&](auto& col) { col.set_meta(meta); }, out);
    return out;
}

/// Packed validity bitmap (1 bit per row): true = valid, false = null.
/// Designed for row-validity propagation where bulk bitwise ops dominate.
class ValidityBitmap {
   public:
    using word_type = std::uint64_t;
    using size_type = std::size_t;

   private:
    static constexpr size_type kBitsPerWord = sizeof(word_type) * 8;

    std::vector<word_type> words_;
    size_type size_bits_ = 0;
    std::shared_ptr<const void> external_owner_;
    const std::uint8_t* external_data_ = nullptr;
    size_type external_offset_ = 0;

    static constexpr auto word_index(size_type bit) noexcept -> size_type {
        return bit / kBitsPerWord;
    }
    static constexpr auto bit_offset(size_type bit) noexcept -> size_type {
        return bit % kBitsPerWord;
    }
    static constexpr auto bit_mask(size_type bit) noexcept -> word_type {
        return word_type{1} << bit_offset(bit);
    }
    static constexpr auto words_for_bits(size_type bits) noexcept -> size_type {
        return (bits + kBitsPerWord - 1) / kBitsPerWord;
    }
    static constexpr auto low_bits_mask(size_type bits) noexcept -> word_type {
        if (bits == 0) {
            return word_type{0};
        }
        if (bits >= kBitsPerWord) {
            return ~word_type{0};
        }
        return (word_type{1} << bits) - 1;
    }

    auto clear_unused_tail_bits() noexcept -> void {
        if (words_.empty()) {
            return;
        }
        const size_type rem = bit_offset(size_bits_);
        if (rem == 0) {
            return;
        }
        words_.back() &= low_bits_mask(rem);
    }

    /// The 64 bits of `bytes` starting at bit `bit`, LSB first; bits past
    /// `byte_count` read as zero, so a load never runs off an external buffer
    /// sized to its slice.
    static auto load_word(const std::uint8_t* bytes, size_type byte_count, size_type bit) noexcept
        -> word_type {
        const size_type at = bit / 8;
        const auto shift = static_cast<unsigned>(bit % 8);
        const size_type avail = byte_count > at ? byte_count - at : 0;
        word_type lo = 0;
        if (avail >= sizeof(word_type)) {
            std::memcpy(&lo, bytes + at, sizeof(lo));
        } else {
            for (size_type k = 0; k < avail; ++k) {
                lo |= word_type{bytes[at + k]} << (8 * k);
            }
        }
        if (shift == 0) {
            return lo;
        }
        const word_type hi = avail > sizeof(word_type) ? word_type{bytes[at + 8]} : 0;
        return (lo >> shift) | (hi << (kBitsPerWord - shift));
    }

    auto drop_external() noexcept -> void {
        external_owner_.reset();
        external_data_ = nullptr;
        external_offset_ = 0;
    }

    // Split so the owned case — every row of every per-row validity build — is
    // a single predictable branch the caller can inline, with the copy kept
    // out of line. `set()`/`push_back()` are called once per row against ~2
    // instructions of real work, so an out-of-line call here is the whole
    // cost: before this split it measured as a ~15% regression on the
    // guarded-update benchmarks. See the identical fix on `Column::push_back`.
    IBEX_ALWAYS_INLINE auto detach_external() -> void {
        if (!external_owner_) [[likely]] {
            return;
        }
        detach_external_slow();
    }

    IBEX_NOINLINE auto detach_external_slow() -> void {
        std::vector<word_type> owned(words_for_bits(size_bits_), 0);
        for (size_type i = 0; i < size_bits_; ++i) {
            const size_type source_bit = external_offset_ + i;
            const auto byte = external_data_[source_bit / 8];
            if (((byte >> (source_bit % 8)) & 0x01U) != 0U) {
                owned[word_index(i)] |= bit_mask(i);
            }
        }
        words_ = std::move(owned);
        drop_external();
    }

   public:
    ValidityBitmap() = default;

    explicit ValidityBitmap(size_type count, bool value = false) { assign(count, value); }

    // Implicit on purpose: a std::vector<bool> is accepted wherever a
    // validity bitmap is (`add_column` with a validity argument).
    // NOLINTNEXTLINE(*-explicit-constructor)
    ValidityBitmap(const std::vector<bool>& values) {
        reserve(values.size());
        for (const bool v : values) {
            push_back(v);
        }
    }

    ValidityBitmap(std::initializer_list<bool> init) {
        reserve(init.size());
        for (const bool v : init) {
            push_back(v);
        }
    }

    /// Adopt an immutable Arrow-compatible bitmap slice. `owner` keeps
    /// `data` alive; `offset` and `count` are measured in bits.
    [[nodiscard]] static auto from_external(std::shared_ptr<const void> owner,
                                            const std::uint8_t* data, size_type offset,
                                            size_type count) -> ValidityBitmap {
        if (!owner) {
            throw std::invalid_argument("external validity requires a lifetime owner");
        }
        if (count != 0 && data == nullptr) {
            throw std::invalid_argument("non-empty external validity requires a bitmap buffer");
        }
        ValidityBitmap bitmap;
        bitmap.size_bits_ = count;
        bitmap.external_owner_ = std::move(owner);
        bitmap.external_data_ = data;
        bitmap.external_offset_ = offset;
        return bitmap;
    }

    [[nodiscard]] auto is_external() const noexcept -> bool {
        return static_cast<bool>(external_owner_);
    }

    [[nodiscard]] auto size() const noexcept -> size_type { return size_bits_; }
    [[nodiscard]] auto empty() const noexcept -> bool { return size_bits_ == 0; }
    [[nodiscard]] auto word_count() const noexcept -> size_type {
        return words_for_bits(size_bits_);
    }

    [[nodiscard]] auto operator[](size_type idx) const noexcept -> bool {
        if (is_external()) {
            const size_type source_bit = external_offset_ + idx;
            return ((external_data_[source_bit / 8] >> (source_bit % 8)) & 0x01U) != 0U;
        }
        return (words_[word_index(idx)] & bit_mask(idx)) != 0;
    }

    IBEX_ALWAYS_INLINE auto set(size_type idx, bool value) -> void {
        detach_external();
        auto& w = words_[word_index(idx)];
        const word_type m = bit_mask(idx);
        if (value) {
            w |= m;
        } else {
            w &= ~m;
        }
    }

    IBEX_ALWAYS_INLINE auto push_back(bool value) -> void {
        detach_external();
        const size_type idx = size_bits_;
        if (bit_offset(idx) == 0) {
            words_.push_back(0);
        }
        if (value) {
            words_.back() |= bit_mask(idx);
        }
        ++size_bits_;
    }

    auto reserve(size_type count_bits) -> void {
        detach_external();
        words_.reserve(words_for_bits(count_bits));
    }

    auto resize(size_type count_bits) -> void { resize(count_bits, false); }

    auto resize(size_type count_bits, bool value) -> void {
        detach_external();
        if (count_bits <= size_bits_) {
            size_bits_ = count_bits;
            words_.resize(words_for_bits(count_bits));
            clear_unused_tail_bits();
            return;
        }

        const size_type old_size = size_bits_;
        const size_type new_words = words_for_bits(count_bits);
        words_.resize(new_words, 0);
        size_bits_ = count_bits;
        if (value) {
            // Whole words, not a set() per bit: the bits past `old_size` in
            // its word are zero (the tail invariant), so OR-ing them on is safe.
            size_type w = word_index(old_size);
            if (bit_offset(old_size) != 0) {
                words_[w] |= ~low_bits_mask(bit_offset(old_size));
                ++w;
            }
            for (; w < new_words; ++w) {
                words_[w] = ~word_type{0};
            }
            clear_unused_tail_bits();
        }
    }

    /// Append the first `count` bits of `src` (owned, or an external slice at
    /// any offset; `count <= src.size()`) after the last bit of this bitmap, a
    /// word at a time.
    auto append(const ValidityBitmap& src, size_type count) -> void {
        if (&src == this) {
            // Not unnecessary: `src` is `*this`, and the resize below would
            // move the words it is read from.
            // NOLINTNEXTLINE(performance-unnecessary-copy-initialization)
            const ValidityBitmap copy = src;
            append(copy, count);
            return;
        }
        const size_type n = std::min(count, src.size_bits_);
        if (n == 0) {
            return;
        }
        detach_external();
        const size_type old_size = size_bits_;
        // Geometric growth from `resize`, never an exact `reserve`: a concat
        // appends once per chunk, and an exact reservation each time would
        // reallocate and copy the whole bitmap per chunk.
        words_.resize(words_for_bits(old_size + n), 0);
        size_bits_ = old_size + n;
        const std::uint8_t* bytes = src.buffer_data();
        const size_type first = src.buffer_offset();
        const size_type byte_count = (first + n + 7) / 8;
        const auto shift = static_cast<unsigned>(bit_offset(old_size));
        size_type dst = word_index(old_size);
        for (size_type b = 0; b < n; b += kBitsPerWord, ++dst) {
            const word_type w = load_word(bytes, byte_count, first + b) & low_bits_mask(n - b);
            words_[dst] |= w << shift;
            if (shift != 0 && dst + 1 < words_.size()) {
                words_[dst + 1] |= w >> (kBitsPerWord - shift);
            }
        }
    }

    auto assign(size_type count_bits, bool value) -> void {
        drop_external();
        size_bits_ = count_bits;
        words_.assign(words_for_bits(count_bits), value ? ~word_type{0} : word_type{0});
        clear_unused_tail_bits();
    }

    /// Base Arrow-compatible bitmap pointer and logical bit offset.
    [[nodiscard]] auto buffer_data() const noexcept -> const std::uint8_t* {
        if (is_external()) {
            return external_data_;
        }
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        return reinterpret_cast<const std::uint8_t*>(words_.data());
    }
    [[nodiscard]] auto buffer_offset() const noexcept -> size_type {
        return is_external() ? external_offset_ : 0;
    }

    /// Word access is zero-based. Mutable access detaches an external slice;
    /// const callers must consult `buffer_offset()` before bulk word reads.
    [[nodiscard]] auto words_data() -> word_type* {
        detach_external();
        return words_.data();
    }
    [[nodiscard]] auto words_data() const noexcept -> const word_type* {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        return reinterpret_cast<const word_type*>(buffer_data());
    }
};

/// A column's null-ness: its validity bitmap (`nullopt`: every row is valid)
/// and its poison (`nullptr`: none), which travel together.
///
/// Every poisoned row is also null in the bitmap (SPEC.md 7.1,
/// "Poison values"), so code that knows nothing of poison reads a poisoned
/// cell as a null and never its payload. What such code must not do is build
/// a column's null-ness afresh from another column's bitmap, which would drop
/// that column's poison. So a `Nullness` is never made implicitly from a bare
/// bitmap: `Nullness::fresh` spells out "a kernel computed this validity",
/// whose poison the caller applies by rule, and the helpers below (`slice`,
/// `gather_nullness`, `append_nullness`) carry poison wherever rows move.
class Nullness : public std::optional<ValidityBitmap> {
   public:
    using Base = std::optional<ValidityBitmap>;

    PoisonPtr poison;

    Nullness() = default;
    // Implicit on purpose: `std::nullopt` spells "all valid".
    // NOLINTNEXTLINE(google-explicit-constructor,hicpp-explicit-conversions,misc-explicit-constructor,cppcoreguidelines-explicit-constructor)
    Nullness(std::nullopt_t /*all_valid*/) noexcept {}
    explicit Nullness(Base validity, PoisonPtr poisoned = nullptr) noexcept
        : Base(std::move(validity)), poison(std::move(poisoned)) {}

    /// Validity a kernel computed, with no poison of its own: the caller adds
    /// the output's poison from its inputs by the function's rule.
    [[nodiscard]] static auto fresh(Base validity) -> Nullness {
        return Nullness(std::move(validity));
    }
    [[nodiscard]] static auto fresh(ValidityBitmap validity) -> Nullness {
        return Nullness(Base(std::move(validity)));
    }
    [[nodiscard]] static auto fresh(const std::vector<bool>& validity) -> Nullness {
        return fresh(ValidityBitmap(validity));
    }

    /// Validity an operator rebuilt from `source`'s, moving rows, without
    /// carrying `source`'s poison yet. Fails loudly rather than drop poison:
    /// every caller is a place the poison work (SPEC.md 7.1,
    /// step 1b.3) still has to teach to carry it.
    [[nodiscard]] static auto rebuilt_from(const Nullness& source, Base validity) -> Nullness {
        source.expect_unpoisoned();
        return Nullness(std::move(validity));
    }
    [[nodiscard]] static auto rebuilt_from(const Nullness& source, ValidityBitmap validity)
        -> Nullness {
        return rebuilt_from(source, Base(std::move(validity)));
    }

    /// All rows valid and none poisoned.
    void reset() noexcept {
        Base::reset();
        poison.reset();
    }

    [[nodiscard]] auto validity() const noexcept -> const Base& { return *this; }
    [[nodiscard]] auto poisoned() const noexcept -> bool { return poison != nullptr; }

    /// Throws if poisoned: for an operator that moves rows and does not carry
    /// poison yet (step 1b.3), so poison is never silently dropped.
    void expect_unpoisoned() const {
        if (poison != nullptr) {
            throw std::logic_error("poison reached an operator that does not carry it yet");
        }
    }
};

/// The error an operator that cannot carry a poisoned column raises where it
/// needs its values, naming the panic of its first poisoned row
/// (`operator_panic`); nullopt when it holds no poison.
[[nodiscard]] inline auto collect_poison(
    const Nullness& nullness, std::source_location caller = std::source_location::current())
    -> std::optional<std::string> {
    if (nullness.poison == nullptr || nullness.poison->empty()) {
        return std::nullopt;
    }
    return operator_panic(nullness.poison->sites.front(), caller);
}

struct ColumnEntry {
    std::string name;
    std::shared_ptr<ColumnValue> column;
    // Validity bitmap: true = valid (not null), false = null.
    // nullopt means every row is valid — the common case, with zero overhead.
    Nullness validity;
};

/// Returns true if row `row` of `entry` is null.
[[nodiscard]] inline auto is_null(const ColumnEntry& entry, std::size_t row) -> bool {
    return entry.validity.has_value() && !(*entry.validity)[row];
}

/// Shared by IR ascriptions and the statement interpreter's table declarations.
[[nodiscard]] inline auto non_null_error(const ColumnEntry& entry) -> std::optional<std::string> {
    if (entry.validity.has_value()) {
        const auto& bits = *entry.validity;
        for (std::size_t row = 0; row < bits.size(); ++row) {
            if (!bits[row]) {
                return "schema ascription: column '" + entry.name +
                       "' is declared non-null but row " + std::to_string(row) +
                       " is null; write `" + entry.name + ": T?` to allow nulls";
            }
        }
    }
    return std::nullopt;
}

/// Returns the number of elements in a type-erased column. Every Column<T> move is
/// noexcept, so ColumnValue never becomes valueless-by-exception; std::visit cannot throw.
// NOLINTNEXTLINE(bugprone-exception-escape)
[[nodiscard]] inline auto column_size(const ColumnValue& column) noexcept -> std::size_t {
    return std::visit([](const auto& col) { return col.size(); }, column);
}

struct Table {
    std::vector<ColumnEntry> columns;
    robin_hood::unordered_map<std::string, std::size_t> index;

    /// Order-sensitive metadata. Private because assembling it field by field is
    /// what produced the bugs `TableProperties` exists to prevent: an operator
    /// that copies `time_index` through and forgets that its rows moved has
    /// written something false, and nothing in a plain struct stops it. Read it
    /// here; replace it wholesale through `set_properties`.
    [[nodiscard]] auto properties() const noexcept -> const TableProperties& { return props_; }
    [[nodiscard]] auto ordering() const noexcept
        -> const std::optional<std::vector<ir::OrderKey>>& {
        return props_.ordering();
    }
    [[nodiscard]] auto time_index() const noexcept -> const std::optional<std::string>& {
        return props_.time_index();
    }
    [[nodiscard]] auto grouped_by() const noexcept -> const std::vector<std::string>& {
        return props_.grouped_by();
    }

    /// The single mutator. Applies the TimeFrame invariant on the way in, so a
    /// caller cannot land a half-stated claim.
    void set_properties(const TableProperties& props) { props_ = props.normalized(); }

    /// Logical row count for a column-less frame (e.g. produced by `Table(n)`).
    /// Only consulted by `rows()` when `columns` is empty; once any column is
    /// added the count is derived from the columns as usual.
    std::optional<std::size_t> logical_rows;

    /// Rows that may not exist or whose place is unknown (`RowState`). Moves
    /// with the rows: an operator that slices, gathers or concatenates rows
    /// moves it as it moves the columns.
    RowState row_state;

    void add_column(std::string name, ColumnValue column);
    /// Add a column with an explicit validity bitmap (true = valid, false = null).
    void add_column(std::string name, ColumnValue column, ValidityBitmap validity);
    /// Replace the storage for an existing column, preserving its name and validity.
    /// This keeps copy-on-write explicit: callers reseat the column handle rather
    /// than mutating a potentially shared ColumnValue in place.
    void replace_column(std::size_t pos, ColumnValue column);
    /// Replace the storage and validity for an existing column.
    void replace_column(std::size_t pos, ColumnValue column,
                        std::optional<ValidityBitmap> validity);
    /// Rename an existing column and keep the index map in sync.
    void rename_column(std::size_t pos, std::string name);

   private:
    TableProperties props_;

   public:
    /// Return a mutable column after detaching shared storage if necessary.
    [[nodiscard]] auto mutable_column(std::size_t pos) -> ColumnValue&;
    /// Share an existing column without copying its data. Safe under the
    /// copy-on-write invariant: shared columns are never mutated in place —
    /// any modification reseats a fresh shared_ptr (see add_column above).
    /// Used by zero-copy projection/rename to avoid deep-copying key columns.
    void add_column_shared(std::string name, std::shared_ptr<ColumnValue> column,
                           std::optional<ValidityBitmap> validity = std::nullopt);
    /// As above, keeping `validity`'s poison: a `Nullness` would otherwise
    /// slice to its bitmap and silently drop it.
    void add_column_shared(std::string name, std::shared_ptr<ColumnValue> column,
                           Nullness validity);
    /// Share `source`'s storage and validity under `name`. Takes the entry
    /// whole rather than its parts, so the two cannot be mismatched at a call
    /// site. Column metadata needs no help here -- it lives on the column
    /// itself, so sharing the storage shares it.
    void add_column_from(std::string name, const ColumnEntry& source);
    [[nodiscard]] auto find(const std::string& name) -> ColumnValue*;
    [[nodiscard]] auto find(const std::string& name) const -> const ColumnValue*;
    [[nodiscard]] auto find_entry(const std::string& name) const -> const ColumnEntry*;
    [[nodiscard]] auto rows() const noexcept -> std::size_t {
        if (columns.empty()) {
            return logical_rows.value_or(0);
        }
        return column_size(*columns.front().column);
    }
};

using TableRegistry = robin_hood::unordered_map<std::string, Table>;
using ScalarRegistry = robin_hood::unordered_map<std::string, ScalarValue>;

/// One `scalar(...)` read of a deferred binding (ir::DeferredScalarSource):
/// its value lands under `name`, evaluated only when the binding's
/// expression reaches it.
struct LazyScalarSource {
    std::string name;
    /// Types the read while it is not evaluated; nullopt: the source is
    /// evaluated before anything else.
    std::optional<NullScalar> null;
    std::function<std::expected<ScalarValue, std::string>()> evaluate;
};

/// `value`, a binding's expression over `sources`, against `scalars`. A source
/// is evaluated only where the expression reaches it: past the condition a
/// `case` takes, where `&&` / `||` is not decided by its left side, and up to
/// the first `coalesce` argument that is not null (`fill_null(x, v)`: `v`
/// only where `x` is null). A condition or argument
/// evaluated to decide that is not evaluated again.
[[nodiscard]] auto evaluate_with_scalar_sources(const ir::Expr& value,
                                                std::span<const LazyScalarSource> sources,
                                                const ScalarRegistry* scalars,
                                                const ExternRegistry* externs)
    -> std::expected<ScalarValue, std::string>;

/// Evaluate `bindings` in order against `tables` / `scalars`, inserting each
/// result (including null) into `scalars`. See ir::DeferredScalarBinding; a
/// source is evaluated as `evaluate_with_scalar_sources` says.
[[nodiscard]] auto materialize_deferred_scalar_bindings(
    std::span<const ir::DeferredScalarBinding> bindings, const TableRegistry& tables,
    ScalarRegistry& scalars, const ExternRegistry* externs) -> std::expected<void, std::string>;

/// Specialize a lowered plan for one execution: every `^name` that names a
/// binding in `scalars` becomes a literal of that value, in filter, update,
/// join, head/tail count and fused filter-limit expressions. Extern call
/// arguments stay as written: reader schemas are keyed by them. Literal-only
/// planner and kernel gates then fire for bound constants too (the Polars
/// adapter binds every constant). Call only on a plan that executes once,
/// against exactly these bindings, never on one that is cached and run again.
[[nodiscard]] auto bind_plan_constants(ir::NodePtr plan, const ScalarRegistry& scalars)
    -> ir::NodePtr;

class LazyTable;

/// Register-blocked Bloom filter over int64 join keys: each key sets two bits
/// inside one 64-bit word, so a membership probe touches a single cache line.
/// Sized at ~16 bits per expected key, which keeps the false-positive rate in
/// the low single-digit percent — false positives only cost wasted decode,
/// never wrong answers.
class JoinBloomFilter {
   public:
    explicit JoinBloomFilter(std::size_t expected_keys) {
        const std::size_t words = words_for(expected_keys);
        words_.assign(words, 0);
        mask_ = words - 1;
    }

    /// The size a filter for `expected_keys` would have, without building it,
    /// so a caller can compare it with an alternative first.
    [[nodiscard]] static auto bits_for(std::size_t expected_keys) noexcept -> std::size_t {
        return words_for(expected_keys) * 64;
    }

    void insert(std::int64_t key) noexcept {
        const auto [word, bits] = position(key);
        words_[word] |= bits;
    }

    [[nodiscard]] IBEX_ALWAYS_INLINE auto contains(std::int64_t key) const noexcept -> bool {
        const auto [word, bits] = position(key);
        return (words_[word] & bits) == bits;
    }

    [[nodiscard]] auto bit_count() const noexcept -> std::size_t { return words_.size() * 64; }

   private:
    // 16 bits/key = 4 keys per 64-bit word, rounded up to a power of two so
    // the word index is a mask, not a modulo.
    [[nodiscard]] static auto words_for(std::size_t expected_keys) noexcept -> std::size_t {
        std::size_t words = 8;
        while (words * 4 < expected_keys) {
            words *= 2;
        }
        return words;
    }

    // splitmix64 finalizer: cheap, and mixes well enough that the word index
    // (low bits) and the two bit choices (high bits) are independent.
    [[nodiscard]] auto position(std::int64_t key) const noexcept
        -> std::pair<std::size_t, std::uint64_t> {
        auto h = static_cast<std::uint64_t>(key) + 0x9e3779b97f4a7c15ULL;
        h = (h ^ (h >> 30U)) * 0xbf58476d1ce4e5b9ULL;
        h = (h ^ (h >> 27U)) * 0x94d049bb133111ebULL;
        h ^= h >> 31U;
        const std::uint64_t bits =
            (std::uint64_t{1} << ((h >> 32U) & 63U)) | (std::uint64_t{1} << ((h >> 38U) & 63U));
        return {static_cast<std::size_t>(h & mask_), bits};
    }

    std::vector<std::uint64_t> words_;
    std::uint64_t mask_ = 0;
};

/// Exact membership over a DENSE int64 key range: one bit per possible key
/// between the build side's min and max. Where the Bloom above hashes a key to
/// a random word (a cache miss per distinct probe key once the table outgrows
/// L2), this indexes by `key - min`, so a probe side sorted or clustered by the
/// key walks the bitmap in address order and the hardware prefetcher streams
/// it: one 64-byte line answers 512 consecutive keys. It is also exact, so
/// false positives never reach the join. Only built when the range is dense
/// enough that the bitmap is not much bigger than the Bloom; see
/// `JoinKeyBitmap::worth_building`.
class JoinKeyBitmap {
   public:
    /// `max >= min` required; build only after `worth_building` said yes.
    JoinKeyBitmap(std::int64_t min, std::int64_t max)
        : base_(min),
          bits_(static_cast<std::uint64_t>(max) - static_cast<std::uint64_t>(min) + 1),
          words_(static_cast<std::size_t>((bits_ + 63) / 64), 0) {}

    /// Dense enough to pay: at most `ratio` times the Bloom's bits (a sparse
    /// range would cost more memory than it saves misses) and an absolute cap.
    [[nodiscard]] static auto worth_building(std::int64_t min, std::int64_t max,
                                             std::size_t bloom_bits) noexcept -> bool {
        constexpr std::uint64_t kMaxBits = std::uint64_t{1} << 29;  // 64 MiB
        constexpr std::uint64_t kMaxRatio = 4;
        if (max < min) {
            return false;
        }
        const std::uint64_t span =
            static_cast<std::uint64_t>(max) - static_cast<std::uint64_t>(min);
        if (span >= kMaxBits) {  // also rejects the full-int64 span, whose +1 wraps
            return false;
        }
        return span + 1 <= kMaxRatio * static_cast<std::uint64_t>(bloom_bits);
    }

    void insert(std::int64_t key) noexcept {
        const std::uint64_t offset =
            static_cast<std::uint64_t>(key) - static_cast<std::uint64_t>(base_);
        words_[static_cast<std::size_t>(offset >> 6U)] |= std::uint64_t{1} << (offset & 63U);
    }

    /// Keys outside [min, max] are simply absent (the unsigned offset wraps
    /// above `bits_`), so this is safe to call without a separate range check.
    [[nodiscard]] IBEX_ALWAYS_INLINE auto contains(std::int64_t key) const noexcept -> bool {
        const std::uint64_t offset =
            static_cast<std::uint64_t>(key) - static_cast<std::uint64_t>(base_);
        return offset < bits_ &&
               ((words_[static_cast<std::size_t>(offset >> 6U)] >> (offset & 63U)) & 1U) != 0;
    }

    /// How many keys in [lo, hi] are present: the build keys a probe key
    /// spread evenly over that interval could match, for one popcount per
    /// word. The interval is clamped to the bitmap; an empty one counts 0.
    [[nodiscard]] auto count_range(std::int64_t lo, std::int64_t hi) const noexcept -> std::size_t {
        const std::int64_t last = base_ + static_cast<std::int64_t>(bits_ - 1);
        lo = std::max(lo, base_);
        hi = std::min(hi, last);
        if (lo > hi) {
            return 0;
        }
        const auto a = static_cast<std::uint64_t>(lo) - static_cast<std::uint64_t>(base_);
        const auto b = static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(base_);
        const auto first = static_cast<std::size_t>(a >> 6U);
        const auto end = static_cast<std::size_t>(b >> 6U);
        const std::uint64_t low_mask = ~std::uint64_t{0} << (a & 63U);
        const std::uint64_t high_mask = ~std::uint64_t{0} >> (63U - (b & 63U));
        if (first == end) {
            return static_cast<std::size_t>(std::popcount(words_[first] & low_mask & high_mask));
        }
        auto n = static_cast<std::size_t>(std::popcount(words_[first] & low_mask));
        for (std::size_t w = first + 1; w < end; ++w) {
            n += static_cast<std::size_t>(std::popcount(words_[w]));
        }
        return n + static_cast<std::size_t>(std::popcount(words_[end] & high_mask));
    }

    /// The number of distinct keys inserted: the exact build-side key
    /// cardinality, for one pass over the words.
    [[nodiscard]] auto count() const noexcept -> std::size_t {
        std::size_t n = 0;
        for (const std::uint64_t word : words_) {
            n += static_cast<std::size_t>(std::popcount(word));
        }
        return n;
    }

   private:
    std::int64_t base_;
    std::uint64_t bits_;
    std::vector<std::uint64_t> words_;
};

/// The integer a `DynamicScanFilter` tests a join key as: Int64 as itself,
/// Date as its day count, Timestamp as its nanoseconds, Bool as 0 or 1.
///
/// One definition, because three parties must agree on it: the join that
/// publishes a filter from its build keys, `LazyTable`'s decode-then-filter
/// path, and a source's fused key scan. A join's keys have the same type on
/// both sides, so values of different types never meet in one filter. String
/// and Categorical keys are tested as strings instead (`StringKeySet`). Decimal
/// and Double keys have no filter; a join over them publishes nothing, which is
/// always sound.
[[nodiscard]] constexpr auto join_key_domain(std::int64_t key) noexcept -> std::int64_t {
    return key;
}
[[nodiscard]] constexpr auto join_key_domain(Date key) noexcept -> std::int64_t {
    return key.days;
}
[[nodiscard]] constexpr auto join_key_domain(Timestamp key) noexcept -> std::int64_t {
    return key.nanos;
}
[[nodiscard]] constexpr auto join_key_domain(bool key) noexcept -> std::int64_t {
    return key ? 1 : 0;
}

/// Exact membership over strings, for a join on a String or Categorical key:
/// the build side's distinct non-null values. The views index the owned
/// strings, which never move after construction.
class StringKeySet {
   public:
    explicit StringKeySet(std::vector<std::string> distinct) : owned_(std::move(distinct)) {
        index_.reserve(owned_.size());
        for (const auto& key : owned_) {
            index_.insert(std::string_view{key});
        }
    }
    StringKeySet(const StringKeySet&) = delete;
    StringKeySet(StringKeySet&&) = delete;
    auto operator=(const StringKeySet&) -> StringKeySet& = delete;
    auto operator=(StringKeySet&&) -> StringKeySet& = delete;
    ~StringKeySet() = default;

    [[nodiscard]] auto contains(std::string_view key) const -> bool { return index_.contains(key); }
    [[nodiscard]] auto size() const noexcept -> std::size_t { return owned_.size(); }

   private:
    std::vector<std::string> owned_;
    robin_hood::unordered_flat_set<std::string_view> index_;
};

/// Key filter a join derives from its build side for a deferred probe scan.
/// `ready` flips exactly once, before the scan is materialized, when the
/// owning join has decided (filter present or deliberately absent). A scan
/// materialized while `ready` is still false simply decodes without dynamic
/// filtering — absence is always sound, only slower.
///
/// Keys are tested as `join_key_domain` integers, or as strings (`strings`).
struct DynamicScanFilter {
    bool ready = false;
    std::optional<std::int64_t> min;
    std::optional<std::int64_t> max;
    /// Exact membership: sorted distinct build keys, published when the build
    /// side is small (dimension chains). Empty means "not published". Always
    /// accompanied by `bloom`: the Bloom is the cheap reject path (a binary
    /// search per probe key costs ~8 mispredicting branches — measured 88% of
    /// a q17 run), the list only confirms the rare Bloom passes exactly.
    std::vector<std::int64_t> in_list;
    /// Approximate membership; false positives only.
    std::optional<JoinBloomFilter> bloom;
    /// Exact membership for a dense key range, published INSTEAD of `bloom`
    /// when it pays (`JoinKeyBitmap::worth_building`): it is exact, so a Bloom
    /// beside it would only cost a second pass over the build keys.
    std::shared_ptr<const JoinKeyBitmap> bitmap;
    /// The build side's distinct key count when it is known exactly (with
    /// `bitmap`, its population count); 0 = unknown. Lets a join estimate how
    /// many probe rows can survive before the probe scan has run.
    std::size_t distinct_keys = 0;
    /// A range-only filter (no `bloom`) is not worth a fused scan when the
    /// interval leaves most rows in place, and the source can tell from its
    /// footer before reading a page: it declines when row groups lying wholly
    /// inside [min, max] hold more than this fraction of the rows. Lower when
    /// the caller will decode the key again for the rows that pass.
    double footer_pass_rate_limit = 0.75;
    /// Exact membership for a String or Categorical key, published INSTEAD of
    /// the integer structures above (which then stay empty). A separate member
    /// with its own `passes`, so the integer test below does not grow.
    std::shared_ptr<const StringKeySet> strings;

    [[nodiscard]] auto has_membership() const noexcept -> bool {
        return bloom.has_value() || bitmap != nullptr || strings != nullptr;
    }

    /// Only meaningful when `strings` is set; false means "cannot match".
    [[nodiscard]] auto passes(std::string_view key) const -> bool {
        return strings == nullptr || strings->contains(key);
    }

    /// Only meaningful when `has_membership()`; false means "cannot match".
    /// Called per probe row inside the scan loops, so it must stay inlined
    /// there. It is small, but growing it (the bitmap branch) was enough to
    /// push it over the compiler's inline threshold: an out-of-line call per
    /// row made q18 18% slower while its filter did not change at all.
    [[nodiscard]] IBEX_ALWAYS_INLINE auto passes(std::int64_t key) const noexcept -> bool {
        if ((min.has_value() && key < *min) || (max.has_value() && key > *max)) {
            return false;
        }
        if (bitmap != nullptr) {
            return bitmap->contains(key);  // exact: no Bloom, no list
        }
        // Static literal ranges share the source-side scan machinery but do
        // not publish a join Bloom filter.
        if (!bloom.has_value()) {
            return true;
        }
        if (!bloom->contains(key)) {
            return false;
        }
        return in_list.empty() || std::ranges::binary_search(in_list, key);
    }
};

/// A lazy source whose decode the whole-script driver deferred so the join
/// probing it can narrow the scan with build-side bounds first (see
/// `ir::deferrable_probe_scans` for eligibility). The driver still owns the
/// static conjuncts and column demand it would have used to pre-decode.
struct DeferredScan {
    std::shared_ptr<LazyTable> lazy;
    std::vector<ir::Expr> conjuncts;  ///< static scan predicates proven for this source
    std::set<std::string> demand;     ///< columns the plan reads from this scan
    bool demand_all = false;
    std::string key_column;  ///< join key in the scan's own column names
    std::shared_ptr<DynamicScanFilter> filter;
    /// A streamed scan that is the LEFT input of an inner join carries a slot
    /// here (and `key_column`), into which the join publishes its built right
    /// side's keys before pulling a single left row. Separate from `filter`,
    /// whose absence is what marks a scan as streamed rather than a deferred
    /// probe whose decode the join owns. The explicit {} keeps the many
    /// registrations that predate it silent under
    /// -Wmissing-designated-field-initializers.
    // NOLINTNEXTLINE(readability-redundant-member-init)
    std::shared_ptr<DynamicScanFilter> stream_filter{};
    /// Call-scoped lexical bindings used by static scan predicates. The
    /// registry must outlive execution of this scan, including worker tasks.
    const ScalarRegistry* scalars = nullptr;
};

/// A range of source rows a reader can decode without touching the rest.
///
/// This is the streaming unit: a Parquet row group or a run of them, an Arrow
/// batch, whatever decomposition the source has natively. `start` is a
/// **source-global** row index and every `Selection` stays in source-global
/// indices too, so a selection means the same thing whether it is handed to a
/// whole-source decode or restricted to one unit. That is what lets the
/// per-unit path reuse the whole-source pushdown machinery unchanged instead of
/// growing a second, unit-local index space.
struct SourceUnit {
    std::size_t start = 0;
    std::size_t rows = 0;
};

/// Keyed by scan (instance) name as it appears in the plan.
using DeferredScanRegistry = std::map<std::string, DeferredScan>;

/// Query-scoped execution context. Created once at the `interpret()` boundary
/// and threaded explicitly through operator construction (`build_operator`) and
/// the whole-table kernels it falls back to (`run_materialized_node`) instead of
/// an execution-scoped thread-local. Making per-query state an explicit parameter is the
/// prerequisite for moving work onto worker threads (see the runtime
/// multithreading plan, Phase 0): a worker must be able to see this state
/// without relying on the thread it happens to run on.
///
/// Phase 0 owns only the deferred-scan registry; the query thread budget, RNG
/// seed, and worker-failure/cancellation state are added by later phases. A
/// default-constructed context (no deferred scans) reproduces the pre-context
/// serial behavior.
/// Per-query counters for the morsel-parallel executor. Optional: a query only
/// pays for them when an `ExecutionContext` points at one, and they are touched
/// once per pipeline (never per row or per morsel), so they are free on the hot
/// path.
///
/// Their reason to exist is that the decision is invisible from the
/// outside — a morsel-parallel pipeline and a serial one produce identical output by
/// construction. Without a counter, a benchmark or a test cannot tell "ran in
/// parallel" from "silently fell back to serial", which is the failure mode
/// that makes a parallel test hollow.
struct ParallelPipelineStats {
    std::atomic<std::uint64_t> parallel_pipelines{0};  ///< pipelines run on worker threads
    std::atomic<std::uint64_t> serial_pipelines{0};    ///< pipelines below the grain threshold
    std::atomic<std::uint64_t> morsels{0};             ///< morsels those pipelines partitioned into
    /// Streamed scan pipelines, with or without fused row-local maps, that have
    /// no whole-table boundary between the source and the next breaker.
    std::atomic<std::uint64_t> pipelined_scans{0};
    /// Bounded producer/consumer stages inserted after a streamable breaker.
    /// A stage owns one pull chain and publishes its ordered output while its
    /// parent is already processing earlier chunks. This makes scheduler
    /// activation observable separately from source-level scan pipelining.
    std::atomic<std::uint64_t> pipelined_stages{0};
    /// Pipelines whose head operator was absorbed into a range-evaluating source
    /// instead of being run above a gathered morsel. Observability for the
    /// zero-copy path: it is a silent optimization, so without a counter a
    /// regression to gathering everywhere would only show up as a slow
    /// benchmark.
    std::atomic<std::uint64_t> range_heads{0};
    /// Update fields whose evaluation was split across worker threads inside
    /// `update_table`, rather than run as one whole-table evaluation. Same
    /// reason as `range_heads`: the split is invisible in the output, so
    /// without a counter a regression to serial would leave every test green
    /// and only show up as a slow benchmark.
    std::atomic<std::uint64_t> parallel_fields{0};
    /// Parallel update fields whose arithmetic kernel wrote directly into the
    /// field splitter's preallocated output windows.  This is distinct from
    /// `parallel_fields`: both answers are identical, but a regression to
    /// per-morsel temporary columns silently restores an allocation and copy
    /// per window.
    std::atomic<std::uint64_t> parallel_direct_numeric_fields{0};
    /// Pipelines run as a two-phase filter — output presized from per-morsel
    /// popcounts, then gathered into disjoint slices — instead of through the
    /// ordered merger. Same reason as `range_heads`: both produce identical
    /// output, so without a counter a silent fall back to the merger (a
    /// narrowed gate, a newly nullable column) would cost the merge copy again
    /// with every test still green.
    std::atomic<std::uint64_t> two_phase_filters{0};
    /// Top-k queries ranked on their key columns and a row id, with the whole
    /// plan then run over the winners (`try_late_topk`). The answer is the same
    /// either way, and the first phase falls back to the ordinary operator on
    /// any failure, so a pruning gap would cost the speed with every test green.
    std::atomic<std::uint64_t> late_topks{0};
    /// Range-headed morsel runs driven on the calling thread at a compute budget
    /// of one (`SerialMorselRunOperator`). The whole-table chunk gives the same
    /// answer, so a narrowed gate would cost the speed with every test green.
    std::atomic<std::uint64_t> serial_range_runs{0};
    /// Distincts answered by the dense first-occurrence path
    /// (`try_dense_whole_input`), whole-input or held across chunks. The hash
    /// path gives the same rows, so without this a narrowed gate would cost
    /// the speed with every test green.
    std::atomic<std::uint64_t> dense_distincts{0};
    /// Grouped windowed updates whose groups were spread across worker threads.
    /// Same reason as the counters above: the output is identical either way,
    /// so without this a gate that quietly stopped matching — a newly nullable
    /// field, an extern call added to a query — would cost the parallelism with
    /// every test still green.
    std::atomic<std::uint64_t> parallel_group_windows{0};
    /// Grouped-window pieces that carried a halo — i.e. cuts made INSIDE a group
    /// under a trailing window, each re-evaluating the rows within the window's
    /// reach before it. Counted for the same reason as the others, and for one
    /// more: unlike them the halo is real duplicated work, so a gate that
    /// silently stopped matching would be invisible while a halo that silently
    /// grew would be a slow query with no explanation. Zero means every task was
    /// a whole group or an aligned bucket-boundary cut.
    std::atomic<std::uint64_t> window_halo_pieces{0};
    /// Inner-join probe scans fanned out across worker ranges instead of run
    /// as one serial walk. Same reason as the counters above: the concatenated
    /// range outputs are byte-identical to the serial probe, so without this a
    /// gate that quietly stopped matching (a smaller probe chunk, a budget
    /// change) would cost the parallelism with every test still green.
    std::atomic<std::uint64_t> parallel_probes{0};
    /// Inner-join hash builds that filled the head table across partitions
    /// instead of one serial insert loop. Byte-identical to the serial build in
    /// any partition count, so -- exactly like `parallel_probes` -- without this
    /// a gate that silently stopped matching would lose the parallelism with
    /// every test still green.
    std::atomic<std::uint64_t> parallel_hash_builds{0};
    /// Join probes that run per unit inside a streaming pipeline
    /// (`stream_probes`): deferred probes run as a unit pipeline, and probes
    /// attached to a streaming left's worker chains. Their output matches the
    /// whole-relation join, so only this says a chain stayed streamed.
    std::atomic<std::uint64_t> streamed_probes{0};
    /// Hash-aggregate `partition` phases (radix scatter+accumulate or the
    /// partition-owned path) that fanned out across workers, and `finalize`
    /// phases (the co-ranking / ordered-run / first-row-seed merges) that did.
    /// The plan now owns the worker cap and fan-out permission for both
    /// (src/runtime/PARALLELISM.md); the output is byte-identical to the serial
    /// path in any worker count, so -- like `parallel_probes` -- a gate that
    /// silently stopped matching would lose the parallelism with every test
    /// still green.
    std::atomic<std::uint64_t> parallel_aggregate_partitions{0};
    std::atomic<std::uint64_t> parallel_aggregate_finalizes{0};
    /// Row-local update fields a chunk executed through the direct kernel
    /// vocabulary, rather than converting to a Table so the established
    /// evaluator could run them. Counted per chunk and field, and counted for
    /// both execution shapes -- a split field and a whole-chunk write -- since
    /// what it observes is the seam, not the parallelism. Without it, a plan
    /// that silently stopped matching would still answer correctly, through the
    /// bridge, with every test green.
    std::atomic<std::uint64_t> chunk_direct_updates{0};
    /// Group state -- an aggregate, or an ordered kernel like `lag`/`cumsum` --
    /// lifted out of a grouped update field's expression into a staging column,
    /// letting the rest of the field run as an ordinary row-local update.
    /// Counted because the alternative is silent: a shape this gate stops
    /// matching (a new aggregate name, an argument type outside the fixed-width
    /// contract) still answers correctly, on the per-group gather-and-rebuild
    /// evaluator, at many times the cost.
    std::atomic<std::uint64_t> grouped_lifted_group_state{0};
    /// Categorical columns a streamed scan emitted over their unit's own
    /// dictionary, skipping the per-row remap onto the shared one, because the
    /// consumer took that unit's worker partial and reads a handful of rows'
    /// codes itself (`ScanWorkerSink::untranslated_columns`). Silent like the
    /// others: a sink that stopped accepting would cost the remap again with
    /// every test green.
    std::atomic<std::uint64_t> untranslated_categorical_columns{0};
};

struct ExecutionContext {
    /// Whether `interpret()` collects its result's poison (fails with the
    /// panic of a poisoned value in it). False only where the result is an
    /// intermediate table the caller passes on, such as each `ibex::ops` step
    /// of a compiled program, which collects at its own result instead.
    bool collect_poison = true;
    /// Whether `interpret()` marks a copy of the plan for the poisoned
    /// columns of the tables it scans (`ir::mark_poison_carrying` with them
    /// as sources). False only where the caller marked the program as a
    /// whole, as compiled programs do.
    bool mark_scanned_poison = true;
    /// Whether `interpret()` keeps its result's row state (`RowState`) for
    /// the next step. True only for each
    /// `ibex::ops` step of a compiled program, whose plan the compiler marked
    /// as a whole: `checked_result` collects and strips it at the end.
    bool keep_row_poison = false;

    /// Deferred lazy scans the whole-script driver installed for this query, or
    /// null when the query has none. Not owned: the driver keeps the registry
    /// alive for the whole `interpret()` call.
    const DeferredScanRegistry* deferred_scans = nullptr;

    /// Opt-in internal operator/source profile, installed by
    /// configure_parallel_from_env() when IBEX_PROFILE_OPERATORS is present.
    /// Shared ownership keeps the report alive across streamed operators and
    /// prints it when the query's last execution context/operator releases it.
    /// The explicit {} keeps this field silenced under
    /// -Wmissing-designated-field-initializers, matching every other field here; see the
    /// note on JoinExpect (node.hpp) for why that matters.
    // NOLINTNEXTLINE(readability-redundant-member-init)
    std::shared_ptr<ExecutionProfileState> execution_profile{};

    /// Morsel row-grain for the pipeline source when `parallel` is set. The input
    /// is partitioned into contiguous ranges of at most this many rows, and one
    /// range is one parallel task. Ignored when `parallel` is false.
    ///
    /// **0 means derive it from the input** (`morsel_grain`), which is the
    /// default: a measured sweep found no grain in a 1000x band that loses to
    /// serial, so there is nothing here worth asking a user to tune. A non-zero
    /// value is an explicit override and is used as given.
    std::size_t parallel_grain = 0;

    /// Compute thread budget. `configure_parallel_from_env` pins this to
    /// `compute_thread_count()` (`IBEX_CORES`); 0 falls back to the pool size,
    /// which is now sized for DECODE and therefore larger, so compute paths
    /// must not rely on that fallback. Clamped to the pool size and the morsel
    /// count.
    std::size_t parallel_threads = 0;

    /// How many compute threads this query may ask for. **Use this rather than
    /// reading `parallel_threads` directly**; every compute fan-out went
    /// through the same hand-spelled ternary before it existed, and they did
    /// not all spell it the same way.
    ///
    /// `parallel_threads` when set, `compute_thread_count()` when it is 0. The
    /// zero case is a caller-built context that never passed through
    /// `configure_parallel_from_env`, and it is the reason this is a function:
    /// the ~28 sites that open-coded it fell back to the process pool's size,
    /// which is sized for DECODE and deliberately larger than the core count
    /// (`decode_thread_count`). So an unconfigured context silently handed
    /// every compute path the decode budget -- the oversubscription that same
    /// function measures at q01 +4.6%, q17 +3.2% -- while the field's own
    /// documentation said compute paths must not rely on that fallback. No
    /// in-tree caller reaches it (all four run `configure_parallel_from_env`),
    /// so this closes a trap rather than fixing a live bug.
    ///
    /// This answers only "how many compute threads may I ask for". Clamping to
    /// what the pool can actually supply stays with the caller, which is also
    /// where the decode side differs: `scan_pipeline_worker_count` draws on the
    /// whole pool on purpose and must not use this.
    [[nodiscard]] auto compute_budget() const -> std::size_t;

    /// Whether this query may use more than one compute thread at all.
    ///
    /// Derived, not stored. A `parallel` boolean sat next to
    /// `parallel_threads` until 2026-08-24 and the two could disagree: "off"
    /// with a budget of eight, or "on" with a budget of one. They are the same
    /// statement, and saying it twice is what let `IBEX_PARALLEL=0` and
    /// `IBEX_CORES=1` drift into meaning different things.
    ///
    /// This says only that fanning out is permitted. Whether it is *worthwhile*
    /// is each caller's own gate (row floors, morsel counts, merge
    /// costs), and whether it is desirable here can also depend on
    /// `on_worker_pool_thread()`, since an outer batch already owns the pool.
    [[nodiscard]] auto can_fan_out() const -> bool;

    /// The plan's grain-size serial threshold: an pipeline input smaller than
    /// this stays on the serial morsel chain rather than paying task,
    /// synchronization, and merge overhead to parallelize cache-resident work.
    /// Tests that need the worker path on a small table set this to 0.
    ///
    /// This is a floor on ROWS, which is the right unit for splitting one
    /// expression across ranges (`evaluate_field_maybe_parallel`, whose work is
    /// per row). Pipelines, sort gathers and join/reshape payload gathers use
    /// it too. A width-scaled cell floor used to sit on top for those copy
    /// paths; it was removed on 2026-11-17 after `benchmarking/width-policy`
    /// measured 131,072 x 2 filters and 65,536 x 2 gathers 30-65% faster in
    /// parallel, and turning it off left PDS-H unchanged.
    std::size_t parallel_min_rows = 65536;

    /// Optional pipeline counters, or null to record nothing. Not owned.
    ParallelPipelineStats* parallel_stats = nullptr;

    /// Whether a lazy source is streamed through its scan operator rather than
    /// decoded whole before the plan runs.
    ///
    /// **On by default** (Phases 1-2 of the retired
    /// `git show ec861712:plans/pipelined-execution-plan.md`):
    /// streaming measures 7.8% faster than materializing on PDS-H at 8 cores
    /// and 5.7% faster on one, and it bounds how much of a source is decoded at
    /// once. `IBEX_STREAM_SCAN=0` (or `off`/`false`/`no`) turns it off, which is
    /// the escape hatch for a bug in it or an A/B against it.
    ///
    /// Three places consult it — the driver that decides whether to defer a
    /// source, and the two scan-operator build seams — and they must agree.
    /// That is why it is a field rather than a `getenv` at each site: three
    /// reads of the environment are three authorities free to disagree with
    /// each other and with the context, and a caller-built context is the one
    /// spelling for "ignore the environment" (see the `interpret()` overload
    /// without an `ExecutionContext`).
    bool stream_scans = true;

    /// Whether an inner-join probe may fan its scan out across worker ranges.
    ///
    /// `IBEX_JOIN_PROBE=0` turns it off for A/B measurement and bug isolation;
    /// the output is byte-identical either way. A field for the same reason as
    /// `stream_scans`: three probe gates consult it (the whole-table join, the
    /// chunked join, and the lazy-table keep-rows scan) and must agree.
    bool parallel_join_probe = true;

    /// Whether streaming pipelines run join probes on the worker that produced
    /// the unit (`plans/streaming-pipelines-plan.md`, slice 1): a deferred probe
    /// scan runs its key scan, probe and selected decode per unit, and a join
    /// that builds on its right side attaches its probe to the worker chains of
    /// a streaming left input. `IBEX_STREAM_PROBES=1` turns it on; off by
    /// default until it is measured.
    bool stream_probes = false;

    /// Optional per-query Discovery policy for tuning without recompilation.
    /// Its admission floor replaces Discovery's plan floor before row-estimate
    /// admission. Leave unset to preserve explicit physical-plan floors.
    std::optional<AggregateDiscoveryPolicy> aggregate_discovery_policy = std::nullopt;

    /// Optional per-query Accumulation and FinalOrdering thresholds.
    std::optional<AggregatePhasePolicy> aggregate_phase_policy = std::nullopt;

    /// Optional row floors shared by streaming, materialized and semi/anti joins.
    std::optional<JoinThresholdPolicy> join_threshold_policy = std::nullopt;

    /// LSD-to-MSD radix strategy switch; distinct from the shared sort fan-out floor.
    static constexpr std::size_t default_radix_sort_min_rows = 1U << 16U;
    std::size_t radix_sort_min_rows = default_radix_sort_min_rows;

    /// Row-range strategy grains; does not override the shared admission floor.
    OperatorGrainPolicy operator_grain_policy{};

    [[nodiscard]] auto join_thresholds() const noexcept -> const JoinThresholdPolicy& {
        static const JoinThresholdPolicy defaults;
        return join_threshold_policy ? *join_threshold_policy : defaults;
    }

    /// Look up a deferred scan by its plan (instance) name, or null if there is
    /// no registry or no matching entry.
    [[nodiscard]] auto deferred_scan(const std::string& name) const -> const DeferredScan* {
        if (deferred_scans == nullptr) {
            return nullptr;
        }
        const auto it = deferred_scans->find(name);
        return it == deferred_scans->end() ? nullptr : &it->second;
    }
};

/// Apply the parallel-execution environment switches to `exec`, once, so no
/// use site re-reads the environment (see `src/runtime/PARALLELISM.md`, "Who
/// owns which decision").
///
/// - `IBEX_CORES` → `parallel_threads` (the compute budget). Parallel execution
///   is enabled whenever `can_fan_out()` is true, i.e. the budget is ≥ 2 —
///   which is the default on any multicore box. There is no separate on/off
///   flag; `IBEX_PARALLEL` was removed precisely so a budget of one and
///   "parallel off" could not drift into meaning different things.
/// - `IBEX_STREAM_SCAN` → `stream_scans`, `IBEX_JOIN_PROBE` →
///   `parallel_join_probe` (both default on; three seams each consult the
///   field and must agree). `IBEX_STREAM_PROBES` → `stream_probes` (off).
/// - `IBEX_MORSEL_ROWS` → `parallel_grain`, and when set explicitly also drops
///   `parallel_min_rows` to that grain so a deliberately small grain is honored.
///
/// Unset variables leave `exec` untouched, so a context built by hand still
/// means "ignore the environment" (contrast the `interpret()` overload with no
/// `ExecutionContext`).
void configure_parallel_from_env(ExecutionContext& exec);

/// A process-lifetime pipeline counter when `IBEX_PARALLEL_STATS` is set in the
/// environment, else null. `configure_parallel_from_env` installs it, and the
/// accumulated totals are written to stderr at process exit.
///
/// This exists because the pipeline decision is invisible from the outside: an
/// pipeline and the serial chain produce identical output by construction, so a
/// benchmark cannot tell "ran in parallel" from "silently fell back to serial".
/// Without it an A/B showing no difference has two indistinguishable readings —
/// the parallelism did not pay, or it never happened. `ExecutionContext::
/// parallel_stats` already answers that for one query in a test; this answers
/// it for a whole process that a harness drives through stdin.
///
/// Accumulating across queries is the point rather than a limitation: a PDS-H
/// run is 22 queries in one warm process, and the question worth asking is how
/// many pipelines the *suite* formed.
[[nodiscard]] auto process_pipeline_stats() -> ParallelPipelineStats*;

/// Materialize a deferred scan now: static conjuncts plus whatever bounds its
/// filter slot carries (if `ready`). The single decode path for deferred
/// sources — both the chunked join and the interpret fallback use it.
[[nodiscard]] auto materialize_deferred_scan(const DeferredScan& scan, const ExecutionContext& exec)
    -> std::expected<Table, std::string>;

/// What a deferred scan decided to apply, worked out once from the filter
/// slot's published state.
///
/// `materialize_deferred_scan` does this and the decode in one call, which is
/// all a whole-table consumer needs. A streaming consumer decodes many times
/// and must not re-decide in between: the filter slot is shared mutable state,
/// so re-reading it per unit could apply a bound to unit 3 that units 0-2 never
/// saw, and the concatenation would be missing rows no predicate excluded.
struct DeferredScanPlan {
    std::set<std::string> names;      ///< columns to decode, already expanded for demand_all
    std::vector<ir::Expr> conjuncts;  ///< static predicates plus any synthesized bounds
    /// Non-null when a membership filter applies, in which case the key is
    /// `scan.key_column`. Borrowed from the scan's filter slot.
    const DynamicScanFilter* dynamic = nullptr;
};

[[nodiscard]] auto plan_deferred_scan(const DeferredScan& scan) -> DeferredScanPlan;

/// The scan's streaming decomposition, or empty when its source has none (a
/// non-lazy source, or a reader with no unit decode). Decodes nothing.
[[nodiscard]] auto deferred_scan_units(const DeferredScan& scan) -> std::vector<SourceUnit>;

/// One unit of a deferred scan, under a plan already fixed by
/// `plan_deferred_scan`. Concatenating every unit in order reproduces
/// `materialize_deferred_scan`.
[[nodiscard]] auto materialize_deferred_scan_unit(const DeferredScan& scan,
                                                  const DeferredScanPlan& plan,
                                                  const SourceUnit& unit,
                                                  const ExecutionContext& exec)
    -> std::expected<Table, std::string>;

/// The values each String predictor had where a model was fitted, by column name,
/// in the order its 0/1 columns stand in the design matrix.
using ModelLevels = robin_hood::unordered_map<std::string, std::vector<std::string>>;

/// What predicting takes from the fit of one group of `model { ... }, by ..`.
struct ModelGroup {
    ModelLevels levels;
    std::vector<double> estimates;  ///< empty when the group could not be fitted
};

/// Opaque model result produced by the `model { ... }` clause. With `by`, every
/// table starts with the key columns, and `group_keys` has one row per group.
/// Accessor functions (`coef`, `residuals`, `fitted`, `summary`) extract
/// sub-tables; `predict` applies the stored formula to new data.
struct ModelResult {
    Table coefficients;   ///< term | estimate (empty for non-linear plugins)
    Table summary;        ///< term | estimate | std_error | t_stat | p_value
    Table fitted_values;  ///< single column: fitted
    Table residuals;      ///< single column: residual
    Table importance;     ///< term | gain (tree models; empty otherwise)
    Table stats;          ///< r_squared | adj_r_squared | n_obs | n_params, a row per fit
    Table group_keys;     ///< the `by` keys of each of `groups`
    std::vector<ModelGroup> groups;  ///< with `by`: one for each group
    /// Opaque, self-freeing handle to a plugin-owned native model (e.g. a
    /// LightGBM booster), set by model plugins. Reused by model_predict; null
    /// for built-in linear methods. See ExternRegistry::ModelOps.
    std::shared_ptr<void> native;
    ir::ModelFormula formula;  ///< as fitted: `.` stands written out
    ModelLevels levels;
    std::string method;
    double r_squared = 0.0;
    double adj_r_squared = 0.0;
    std::size_t n_obs = 0;
    std::size_t n_params = 0;
};

using ModelRegistry = robin_hood::unordered_map<std::string, ModelResult>;

/// Interpret an IR node tree against a table registry. This is a top-level
/// runtime entry point: extern/plugin callbacks must not call it re-entrantly.
/// Plugins provide data/functions to the host query; they do not initiate
/// nested query execution.
class ExternRegistry;
class ExternArgs;

/// `input` with only the columns named in `names`, in `input`'s order, the
/// ordering / time index carried through as a projection would. What a
/// declared table schema leaves of a table (SPEC.md 3.6): an unlisted column
/// cannot be named downstream, so it is not kept. Names `input` lacks are
/// ignored. Columns are shared, not copied.
[[nodiscard]] auto keep_columns(const Table& input, const std::set<std::string>& names) -> Table;

/// Interpret `node` under an ExecutionContext built from the environment
/// (`configure_parallel_from_env`: `IBEX_CORES`, `IBEX_MORSEL_ROWS`,
/// `IBEX_STREAM_SCAN`, `IBEX_JOIN_PROBE`, `IBEX_STREAM_PROBES`,
/// `IBEX_PARALLEL_STATS`, `IBEX_PROFILE_OPERATORS`) on top of the defaults.
/// Use the overload below to supply a context directly — that is also how a
/// caller opts OUT of the environment.
[[nodiscard]] auto interpret(const ir::Node& node, const TableRegistry& registry,
                             const ScalarRegistry* scalars = nullptr,
                             const ExternRegistry* externs = nullptr,
                             ModelResult* model_out = nullptr) -> std::expected<Table, std::string>;

/// `interpret()` overload for callers that supply an explicit query
/// `ExecutionContext` (e.g. the whole-script driver installing deferred scans).
/// The context is borrowed for the duration of the call and must outlive it.
[[nodiscard]] auto interpret(const ir::Node& node, const TableRegistry& registry,
                             const ScalarRegistry* scalars, const ExternRegistry* externs,
                             ModelResult* model_out, const ExecutionContext& exec)
    -> std::expected<Table, std::string>;

/// Receives a query's result one chunk at a time; an error stops the query.
/// Collection of a whole table (the result of a statement): the error of its
/// first poisoned value in result order (lowest row, then leftmost column),
/// or nullopt when it holds none.
[[nodiscard]] auto collect_table_poison(const Table& table) -> std::optional<std::string>;
/// `collect_table_poison` over the columns `names` of `table` only, or over
/// all of them when `all` (an `ir::CollectPoisonNode`), or over every column
/// but not the row state when `every_column`. A name `table` lacks holds no
/// poison. `ir::kRowPoisonColumn` and `ir::kUnplacedColumn` name the two
/// parts of its row state.
[[nodiscard]] auto collect_columns_poison(const Table& table, const std::vector<std::string>& names,
                                          bool all, bool every_column = false)
    -> std::optional<std::string>;
/// What an `ir::CollectPoisonNode` does: collects `columns` (all when `all`,
/// every column when `every_column`) of `table` and clears the row state it
/// collected.
[[nodiscard]] auto collect_poison_node(Table& table, const std::vector<std::string>& columns,
                                       bool all, bool every_column = false)
    -> std::optional<std::string>;
/// `table` without its row state, once that has been collected: the result
/// a caller sees never has it.
void clear_row_state(Table& table);

using TableChunkSink = std::function<std::expected<void, std::string>(Table)>;

/// `interpret()` that hands each result chunk to `sink` as it is produced
/// instead of concatenating them, so a consumer (a file writer) can work while
/// the query still runs. The chunks, in order, are the rows `interpret` would
/// return; a result with no rows produces no call.
[[nodiscard]] auto interpret_chunks(const ir::Node& node, const TableRegistry& registry,
                                    const ScalarRegistry* scalars, const ExternRegistry* externs,
                                    const ExecutionContext& exec, const TableChunkSink& sink)
    -> std::expected<void, std::string>;

/// Invoke an extern whose first argument is a table. The scalar result, if
/// any, is intentionally discarded: this API is the execution seam for
/// top-level script effects such as csv::write and parquet::write.
[[nodiscard]] auto invoke_table_consumer(const ExternRegistry& externs, const std::string& callee,
                                         const Table& input, const ExternArgs& args)
    -> std::expected<void, std::string>;

/// Ascending, zero-based row indices: a filter's survivors, or the rows of a
/// deferred source to decode. Not value-initialized on `resize`: a selection
/// sized up front is always filled by the code that sized it, often by several
/// workers at once, and zeroing it first was a serial page-faulting pass on the
/// calling thread (tens of MB on PDS-H lineitem key scans).
using Selection = ::ibex::detail::NoInitVector<std::size_t>;

/// Evaluate row-local filter conjuncts and return the surviving row indices in
/// ascending order. Null predicate values do not survive (the same three-valued
/// logic used by a Filter node). This is the seam used by deferred file readers
/// to late-materialize non-predicate columns without duplicating expression
/// evaluation inside an I/O plugin. Later conjuncts compact their referenced
/// columns once earlier conjuncts have made the candidate set selective.
/// `exec` supplies the parallel settings: a fused-bounds scan splits into row
/// ranges under it. Row indices are exact, so a range split reproduces the
/// serial answer bit for bit.
[[nodiscard]] auto filter_selection(const Table& input, const std::vector<ir::Expr>& conjuncts,
                                    const ExecutionContext& exec,
                                    const ScalarRegistry* scalars = nullptr)
    -> std::expected<Selection, std::string>;

/// `r_squared(m)`; an error for a model with `by`, which has one per group.
[[nodiscard]] auto model_r_squared(const ModelResult& model) -> std::expected<double, std::string>;

/// Predicts on new data with a fitted model. Rebuilds the design matrix from
/// `newdata` using the model's stored formula. Returns a "prediction" column,
/// after the key columns for a model with `by`.
[[nodiscard]] auto predict_model(const ModelResult& model, const Table& newdata,
                                 const ExternRegistry& externs)
    -> std::expected<Table, std::string>;

[[nodiscard]] auto join_tables(
    const Table& left, const Table& right, ir::JoinKind kind, const std::vector<ir::JoinKey>& keys,
    const ir::Expr* predicate = nullptr, const ScalarRegistry* scalars = nullptr,
    const ir::JoinSuffixPolicy& suffix = {}, ir::NullMatch null_match = ir::NullMatch::Never,
    const ir::JoinExpect& expect = {}, ir::MatchSelection take = ir::MatchSelection::All,
    AsofOptions asof = {}) -> std::expected<Table, std::string>;

/// Extract the single cell of `column` from a one-row table. A null cell yields
/// a null scalar (NullScalar). With `zero_rows_is_null`, an empty table also
/// yields null (the one-argument `scalar(<table>)` form, SPEC 5.7); otherwise a
/// row count other than 1 is an error.
[[nodiscard]] auto extract_scalar(const Table& table, const std::string& column,
                                  bool zero_rows_is_null = false)
    -> std::expected<ScalarValue, std::string>;

/// `extract_scalar` with `scalar(.., default = d)`'s `d`: for an empty table,
/// `fallback` evaluated (a `panic` fails with its message), which must have
/// the column's type (an Int widens to a Float64 column). A null `fallback`
/// is the column's null. Without a fallback, `extract_scalar`.
[[nodiscard]] auto extract_scalar_or(const Table& table, const std::string& column,
                                     bool zero_rows_is_null, const ir::Expr* fallback,
                                     const ScalarRegistry* scalars, const ExternRegistry* externs)
    -> std::expected<ScalarValue, std::string>;

/// `value` as the default of `scalar(table, column, default = value)`: of
/// the column's type (an Int widens to a Float64 column; a null is the
/// column's null), or an error.
[[nodiscard]] auto fit_scalar_default(const Table& table, const std::string& column,
                                      ScalarValue value) -> std::expected<ScalarValue, std::string>;

/// Row-wise scalar builtins (abs, sqrt, the transcendentals, ceil/floor/trunc,
/// date parts, pmin/pmax, is_nan, casts) live in one registry shared by the
/// table-expression evaluators. These expose that registry so a scalar-only
/// caller (the REPL's scalar evaluator) can route to it instead of maintaining
/// a parallel table. `is_scalar_builtin` reports membership; `eval_scalar_builtin`
/// applies the builtin to already-evaluated scalar arguments (validating arity).
[[nodiscard]] auto is_scalar_builtin(std::string_view name) -> bool;
[[nodiscard]] auto eval_scalar_builtin(std::string_view name, const std::vector<ScalarValue>& args)
    -> std::expected<ScalarValue, std::string>;

/// Reduce a whole series to a scalar with an aggregate function (sum, mean, min,
/// max, count, median, std, first, last, skew, kurtosis, and ewma/quantile with
/// `param`). Lets `max(series)` etc. work in scalar position — distinct from the
/// element-wise `pmax`/`pmin` (which are `is_scalar_builtin`).
[[nodiscard]] auto aggregate_series(std::string_view name, const ColumnValue& column,
                                    double param = 0.0, std::string separator = {})
    -> std::expected<ScalarValue, std::string>;

[[nodiscard]] auto evaluate_row_count_expr(const ir::Expr& expr,
                                           const ScalarRegistry* scalars = nullptr,
                                           const ExternRegistry* externs = nullptr)
    -> std::expected<std::size_t, std::string>;

/// The error for a NULL that nothing gives a type (SPEC.md Section 6.7).
inline constexpr std::string_view kUntypedNullError =
    "NULL has no type here: give it one with a cast, `Int64(NULL)`, or a declaration, "
    "`let x: Int64 = NULL;`";

/// The error for a `panic` outside the places that give it a type.
inline constexpr std::string_view kUntypedPanicError =
    "panic(...) has no type of its own: use it as a `case` value arm or as the last "
    "argument of `coalesce`";

/// The type `expr` would have as a scalar, as a null of that type: what
/// `case { c => 1, else => NULL }` is when it takes the NULL arm. An error
/// when the expression has no type (a NULL nothing types).
[[nodiscard]] auto infer_scalar_null(const ir::Expr& expr, const ScalarRegistry* scalars = nullptr,
                                     const ExternRegistry* externs = nullptr)
    -> std::expected<NullScalar, std::string>;

/// Evaluate a scalar-valued expression against `scalars` (no column input).
/// A null result is a NullScalar of the expression's type.
[[nodiscard]] auto evaluate_scalar_expr(const ir::Expr& expr,
                                        const ScalarRegistry* scalars = nullptr,
                                        const ExternRegistry* externs = nullptr)
    -> std::expected<ScalarValue, std::string>;

/// An extern call's arguments where there is no row to read: a scalar
/// expression becomes a scalar, a `Series<T>` argument (`ir::as_series_arg`)
/// one whole column. A null scalar is rejected here, as an extern never receives
/// one (SPEC.md Section 11.2).
[[nodiscard]] auto evaluate_extern_args(const std::vector<ir::Expr>& exprs,
                                        const ScalarRegistry* scalars,
                                        const ExternRegistry* externs)
    -> std::expected<ExternArgs, std::string>;

/// Merge two validity bitmaps (`a && b`) for the first `n` rows.
/// Returns nullopt when both inputs are nullopt-equivalent (nullptr).
/// Exposed for micro-benchmarking and runtime-level utilities.
[[nodiscard]] auto merge_validity_bitmaps(const ValidityBitmap* a, const ValidityBitmap* b,
                                          std::size_t n) -> std::optional<ValidityBitmap>;

}  // namespace ibex::runtime
