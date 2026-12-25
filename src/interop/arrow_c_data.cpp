// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Arrow C Data Interface requires C-style arrays for ABI compatibility.
// NOLINTBEGIN(modernize-avoid-c-arrays,cppcoreguidelines-avoid-c-arrays)
#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/interop/arrow_c_data.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::interop {

namespace {

static_assert(std::endian::native == std::endian::little,
              "Arrow C Data export currently requires little-endian hosts");
static_assert(sizeof(Date) == sizeof(std::int32_t));
static_assert(offsetof(Date, days) == 0);
static_assert(sizeof(Timestamp) == sizeof(std::int64_t));
static_assert(offsetof(Timestamp, nanos) == 0);
static_assert(sizeof(Column<Categorical>::code_type) == sizeof(std::int32_t));

struct StringBufferBacking {
    std::vector<std::uint32_t> offsets;
    std::vector<char> chars;
};

struct SchemaExportState {
    std::string format;
    std::string name;
    std::string metadata;
    std::vector<std::unique_ptr<ArrowSchema>> children_storage;
    std::unique_ptr<ArrowSchema*[]> children;
    std::unique_ptr<ArrowSchema> dictionary;
};

struct ArrayExportState {
    std::shared_ptr<const runtime::Table> table_owner;
    std::shared_ptr<void> extra_owner;
    std::vector<const void*> buffers_storage;
    std::unique_ptr<const void*[]> buffers;
    std::vector<std::unique_ptr<ArrowArray>> children_storage;
    std::unique_ptr<ArrowArray*[]> children;
    std::unique_ptr<ArrowArray> dictionary;
};

struct AdoptedArrayOwner {
    ArrowArray array{};
    bool owns = false;

    explicit AdoptedArrayOwner(const ArrowArray& source) : array(source) {}

    AdoptedArrayOwner(const AdoptedArrayOwner&) = delete;
    auto operator=(const AdoptedArrayOwner&) -> AdoptedArrayOwner& = delete;

    ~AdoptedArrayOwner() {
        if (owns && array.release != nullptr) {
            array.release(&array);
        }
    }

    AdoptedArrayOwner(AdoptedArrayOwner&&) = delete;
    auto operator=(AdoptedArrayOwner&&) -> AdoptedArrayOwner& = delete;
};

auto clear_schema(ArrowSchema* schema) noexcept -> void {
    if (schema == nullptr) {
        return;
    }
    schema->format = nullptr;
    schema->name = nullptr;
    schema->metadata = nullptr;
    schema->flags = 0;
    schema->n_children = 0;
    schema->children = nullptr;
    schema->dictionary = nullptr;
    schema->release = nullptr;
    schema->private_data = nullptr;
}

auto clear_array(ArrowArray* array) noexcept -> void {
    if (array == nullptr) {
        return;
    }
    array->length = 0;
    array->null_count = 0;
    array->offset = 0;
    array->n_buffers = 0;
    array->n_children = 0;
    array->buffers = nullptr;
    array->children = nullptr;
    array->dictionary = nullptr;
    array->release = nullptr;
    array->private_data = nullptr;
}

auto clear_stream(ArrowArrayStream* stream) noexcept -> void {
    if (stream == nullptr) {
        return;
    }
    stream->get_schema = nullptr;
    stream->get_next = nullptr;
    stream->get_last_error = nullptr;
    stream->release = nullptr;
    stream->private_data = nullptr;
}

auto count_nulls(const runtime::ValidityBitmap& validity) noexcept -> std::int64_t {
    if (validity.buffer_offset() != 0) {
        std::size_t valid_count = 0;
        for (std::size_t i = 0; i < validity.size(); ++i) {
            valid_count += validity[i] ? 1U : 0U;
        }
        return static_cast<std::int64_t>(validity.size() - valid_count);
    }

    const std::size_t n = validity.size();
    const std::size_t word_bits = sizeof(runtime::ValidityBitmap::word_type) * 8;
    const std::size_t full_words = n / word_bits;
    const std::size_t tail_bits = n % word_bits;
    const auto* words = validity.words_data();
    std::size_t valid_count = 0;
    for (std::size_t i = 0; i < full_words; ++i) {
        valid_count += static_cast<std::size_t>(std::popcount(words[i]));
    }
    if (tail_bits != 0) {
        const auto mask = (runtime::ValidityBitmap::word_type{1} << tail_bits) - 1;
        valid_count += static_cast<std::size_t>(std::popcount(words[full_words] & mask));
    }
    return static_cast<std::int64_t>(n - valid_count);
}

auto append_i32_le(std::string& out, std::int32_t value) -> void {
    for (int shift = 0; shift < 32; shift += 8) {
        out.push_back(static_cast<char>((value >> shift) & 0xff));
    }
}

auto encode_metadata(const std::vector<std::pair<std::string, std::string>>& pairs) -> std::string {
    if (pairs.empty()) {
        return {};
    }
    std::string encoded;
    encoded.reserve(16 * pairs.size());
    append_i32_le(encoded, static_cast<std::int32_t>(pairs.size()));
    for (const auto& [key, value] : pairs) {
        append_i32_le(encoded, static_cast<std::int32_t>(key.size()));
        encoded.append(key);
        append_i32_le(encoded, static_cast<std::int32_t>(value.size()));
        encoded.append(value);
    }
    return encoded;
}

auto ordering_metadata(const std::optional<std::vector<ir::OrderKey>>& ordering) -> std::string {
    if (!ordering.has_value() || ordering->empty()) {
        return {};
    }
    std::string out;
    for (std::size_t i = 0; i < ordering->size(); ++i) {
        if (i != 0) {
            out.push_back(',');
        }
        out.append((*ordering)[i].name);
        out.push_back(':');
        out.append((*ordering)[i].ascending ? "asc" : "desc");
        if ((*ordering)[i].nulls_first) {
            out.append("_nulls_first");
        }
    }
    return out;
}

/// Comma-separated grouping keys, mirroring `ordering_metadata`. Without this
/// an export drops the group-major claim, and the re-import then sees an empty
/// grouping -- so the scan's `normalize_time_index` rewrites the (correct)
/// multi-key ordering to "time index ascending", which is false for those rows.
auto grouped_by_metadata(const std::vector<std::string>& grouped_by) -> std::string {
    std::string out;
    for (std::size_t i = 0; i < grouped_by.size(); ++i) {
        if (i != 0) {
            out.push_back(',');
        }
        out.append(grouped_by[i]);
    }
    return out;
}

auto parse_grouped_by(std::string_view text) -> std::vector<std::string> {
    std::vector<std::string> keys;
    std::size_t pos = 0;
    while (pos <= text.size() && !text.empty()) {
        const std::size_t next = text.find(',', pos);
        const std::string_view item =
            next == std::string_view::npos ? text.substr(pos) : text.substr(pos, next - pos);
        if (!item.empty()) {
            keys.emplace_back(item);
        }
        if (next == std::string_view::npos) {
            break;
        }
        pos = next + 1;
    }
    return keys;
}

auto read_i32_le(const char* p) -> std::int32_t {
    return static_cast<std::int32_t>(static_cast<unsigned char>(p[0])) |
           (static_cast<std::int32_t>(static_cast<unsigned char>(p[1])) << 8) |
           (static_cast<std::int32_t>(static_cast<unsigned char>(p[2])) << 16) |
           (static_cast<std::int32_t>(static_cast<unsigned char>(p[3])) << 24);
}

auto decode_metadata(const char* metadata)
    -> std::expected<std::vector<std::pair<std::string, std::string>>, std::string> {
    std::vector<std::pair<std::string, std::string>> out;
    if (metadata == nullptr) {
        return out;
    }

    const char* p = metadata;
    const auto pair_count = read_i32_le(p);
    if (pair_count < 0) {
        return std::unexpected("Arrow metadata has a negative pair count");
    }
    p += 4;
    out.reserve(static_cast<std::size_t>(pair_count));
    for (std::int32_t i = 0; i < pair_count; ++i) {
        const auto key_len = read_i32_le(p);
        p += 4;
        if (key_len < 0) {
            return std::unexpected("Arrow metadata has a negative key length");
        }
        std::string key(p, p + key_len);
        p += key_len;

        const auto value_len = read_i32_le(p);
        p += 4;
        if (value_len < 0) {
            return std::unexpected("Arrow metadata has a negative value length");
        }
        std::string value(p, p + value_len);
        p += value_len;
        out.emplace_back(std::move(key), std::move(value));
    }
    return out;
}

/// Is row `a` of `entry` ordered at-or-before row `b`, treating a null as
/// greater than every value (Ibex sorts nulls last)?
auto row_at_or_before(const runtime::ColumnEntry& entry, std::size_t a, std::size_t b,
                      bool ascending, bool nulls_first) -> bool {
    const auto is_null = [&](std::size_t row) {
        return entry.validity.has_value() && !(*entry.validity)[row];
    };
    if (is_null(a) || is_null(b)) {
        // Nulls sort last whichever way the values run, so `desc` does not flip
        // them — the same rule `order` follows -- or first for `*_nulls_first`.
        return nulls_first ? is_null(a) : is_null(b);
    }
    return std::visit(
        [&](const auto& col) -> bool {
            using ColT = std::decay_t<decltype(col)>;
            if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                const std::string_view lhs =
                    col.dictionary()[static_cast<std::size_t>(col.code_at(a))];
                const std::string_view rhs =
                    col.dictionary()[static_cast<std::size_t>(col.code_at(b))];
                return ascending ? lhs <= rhs : rhs <= lhs;
            } else if constexpr (std::is_same_v<ColT, Column<Timestamp>>) {
                return ascending ? col[a].nanos <= col[b].nanos : col[b].nanos <= col[a].nanos;
            } else if constexpr (std::is_same_v<ColT, Column<Date>>) {
                return ascending ? col[a].days <= col[b].days : col[b].days <= col[a].days;
            } else {
                return ascending ? !(col[b] < col[a]) : !(col[a] < col[b]);
            }
        },
        *entry.column);
}

/// Check the `ibex.*` claims against the data they describe.
///
/// This is a trust boundary. Inside the process a claim is made by the operator
/// that laid the rows out, and can be believed because nothing else can write
/// one. Metadata arriving through the C Data Interface is just bytes from
/// another producer, and both claims below are load-bearing for correctness:
/// a stated ordering lets `order` skip its work entirely, and a time index is
/// what `asof join`, `window` and `resample` navigate by. A wrong one does not
/// degrade the answer, it changes it.
auto validate_imported_claims(const runtime::Table& table,
                              const std::optional<std::vector<ir::OrderKey>>& ordering,
                              const std::optional<std::string>& time_index,
                              const std::vector<std::string>& grouped_by)
    -> std::expected<void, std::string> {
    if (time_index.has_value()) {
        const auto* entry = table.find_entry(*time_index);
        if (entry == nullptr) {
            return std::unexpected("ibex.time_index names a column not in the table: '" +
                                   *time_index + "'");
        }
        if (!std::holds_alternative<Column<Timestamp>>(*entry->column) &&
            !std::holds_alternative<Column<Date>>(*entry->column)) {
            return std::unexpected("ibex.time_index column '" + *time_index +
                                   "' must be Timestamp or Date");
        }
        // Same rule as `as_timeframe`: a null has no position in time, so it
        // cannot be an index.
        if (entry->validity.has_value()) {
            for (std::size_t row = 0; row < table.rows(); ++row) {
                if (!(*entry->validity)[row]) {
                    return std::unexpected("ibex.time_index '" + *time_index + "' is null at row " +
                                           std::to_string(row) +
                                           "; a TimeFrame's index must have no nulls");
                }
            }
        }
    }
    for (const auto& name : grouped_by) {
        if (table.find_entry(name) == nullptr) {
            return std::unexpected("ibex.grouped_by names a column not in the table: '" + name +
                                   "'");
        }
    }
    if (!ordering.has_value()) {
        return {};
    }
    std::vector<const runtime::ColumnEntry*> entries;
    entries.reserve(ordering->size());
    for (const auto& key : *ordering) {
        const auto* entry = table.find_entry(key.name);
        if (entry == nullptr) {
            return std::unexpected("ibex.ordering names a column not in the table: '" + key.name +
                                   "'");
        }
        entries.push_back(entry);
    }
    // The rows have to actually be in the claimed order. Verifying costs one
    // pass, against an import that already copied every value; believing a
    // false claim costs the caller a wrong answer from an `order` that skipped
    // its sort.
    for (std::size_t row = 1; row < table.rows(); ++row) {
        for (std::size_t k = 0; k < entries.size(); ++k) {
            const auto& key = (*ordering)[k];
            if (!row_at_or_before(*entries[k], row - 1, row, key.ascending, key.nulls_first)) {
                return std::unexpected("ibex.ordering claims '" + key.name +
                                       "' is sorted, but row " + std::to_string(row) +
                                       " breaks it");
            }
            // Equal on this key: the next key decides. Otherwise this key
            // already settled the pair and the rest do not apply.
            if (!row_at_or_before(*entries[k], row, row - 1, key.ascending, key.nulls_first)) {
                break;
            }
        }
    }
    return {};
}

auto find_metadata_value(const std::vector<std::pair<std::string, std::string>>& metadata,
                         std::string_view key) -> std::optional<std::string> {
    for (const auto& [k, v] : metadata) {
        if (k == key) {
            return v;
        }
    }
    return std::nullopt;
}

auto parse_ordering(std::string_view text)
    -> std::expected<std::optional<std::vector<ir::OrderKey>>, std::string> {
    if (text.empty()) {
        return std::nullopt;
    }

    std::vector<ir::OrderKey> ordering;
    std::size_t pos = 0;
    while (pos < text.size()) {
        const std::size_t next = text.find(',', pos);
        const std::string_view item =
            next == std::string_view::npos ? text.substr(pos) : text.substr(pos, next - pos);
        const std::size_t colon = item.rfind(':');
        if (colon == std::string_view::npos || colon == 0 || colon + 1 >= item.size()) {
            return std::unexpected("invalid ibex.ordering metadata");
        }
        std::string_view direction = item.substr(colon + 1);
        constexpr std::string_view kNullsFirst = "_nulls_first";
        const bool nulls_first = direction.ends_with(kNullsFirst);
        if (nulls_first) {
            direction.remove_suffix(kNullsFirst.size());
        }
        if (direction != "asc" && direction != "desc") {
            return std::unexpected("invalid ibex.ordering direction");
        }
        ordering.push_back({.name = std::string(item.substr(0, colon)),
                            .ascending = direction == "asc",
                            .nulls_first = nulls_first});
        if (next == std::string_view::npos) {
            break;
        }
        pos = next + 1;
    }
    return ordering;
}

auto read_bitmap_bit(const std::uint8_t* bytes, std::int64_t index) -> bool {
    const auto byte_index = static_cast<std::size_t>(index / 8);
    const auto bit_index = static_cast<unsigned>(index % 8);
    return ((bytes[byte_index] >> bit_index) & 0x01U) != 0U;
}

auto import_validity(const ArrowArray& array, const std::shared_ptr<const void>& owner)
    -> std::optional<runtime::ValidityBitmap> {
    if (array.null_count == 0 || array.buffers == nullptr || array.n_buffers < 1 ||
        array.buffers[0] == nullptr) {
        return std::nullopt;
    }

    if (owner) {
        return runtime::ValidityBitmap::from_external(
            owner, static_cast<const std::uint8_t*>(array.buffers[0]),
            static_cast<std::size_t>(array.offset), static_cast<std::size_t>(array.length));
    }

    runtime::ValidityBitmap validity(static_cast<std::size_t>(array.length), false);
    const auto* bitmap = static_cast<const std::uint8_t*>(array.buffers[0]);
    for (std::int64_t i = 0; i < array.length; ++i) {
        validity.set(static_cast<std::size_t>(i), read_bitmap_bit(bitmap, array.offset + i));
    }
    return validity;
}

auto validate_child(const ArrowArray& array, const ArrowSchema& schema, std::string_view where)
    -> std::expected<void, std::string> {
    if (schema.release == nullptr) {
        return std::unexpected(std::string(where) + ": Arrow schema is released");
    }
    if (array.release == nullptr) {
        return std::unexpected(std::string(where) + ": Arrow array is released");
    }
    if (array.length < 0 || array.offset < 0) {
        return std::unexpected(std::string(where) + ": negative Arrow length or offset");
    }
    return {};
}

template <typename T>
auto import_plain_column(const ArrowArray& array, std::size_t data_buffer_index)
    -> std::expected<Column<T>, std::string> {
    if (array.buffers == nullptr || std::cmp_less_equal(array.n_buffers, data_buffer_index) ||
        array.buffers[data_buffer_index] == nullptr) {
        return std::unexpected("Arrow array is missing a primitive data buffer");
    }

    const auto* values = static_cast<const T*>(array.buffers[data_buffer_index]);
    Column<T> column;
    column.reserve(static_cast<std::size_t>(array.length));
    for (std::int64_t i = 0; i < array.length; ++i) {
        column.push_back(values[array.offset + i]);
    }
    return column;
}

template <typename T>
auto import_primitive_column(const ArrowArray& array, std::size_t data_buffer_index,
                             const std::shared_ptr<const void>& owner)
    -> std::expected<runtime::ColumnValue, std::string> {
    if (owner) {
        if (array.buffers == nullptr || std::cmp_less_equal(array.n_buffers, data_buffer_index) ||
            array.buffers[data_buffer_index] == nullptr) {
            return std::unexpected("Arrow array is missing a primitive data buffer");
        }
        const auto* values = static_cast<const T*>(array.buffers[data_buffer_index]);
        return runtime::ColumnValue{
            Column<T>::from_external(owner, values, static_cast<std::size_t>(array.offset),
                                     static_cast<std::size_t>(array.length))};
    }

    auto column = import_plain_column<T>(array, data_buffer_index);
    if (!column) {
        return std::unexpected(column.error());
    }
    return runtime::ColumnValue{std::move(*column)};
}

/// An Arrow timestamp type, decomposed. The format string is
/// `ts{s|m|u|n}:{zone}` -- a unit letter and an optional IANA zone.
struct TimestampFormat {
    /// Nanoseconds per stored unit: 1e9 (s), 1e6 (ms), 1e3 (us), 1 (ns).
    std::int64_t nanos_per_unit = 1;
    /// The IANA zone, empty when the producer supplied none.
    std::string zone;
};

/// Recognize any Arrow timestamp, at any resolution, zoned or not.
///
/// The value needs no adjustment for the zone: an Arrow timestamp is
/// UTC-relative whenever a zone is present, and Ibex's `Timestamp` is an
/// instant (SPEC 2.4). The zone is still carried, because it says which wall
/// clock a reader should render that instant on, and losing it would hand a
/// producer back its own data relabelled UTC. A zone-less Arrow timestamp is
/// nominally a naive wall clock; Ibex reads it as UTC, which is the same rule
/// the rest of the language follows.
/// An Arrow decimal type, decomposed from `d:precision,scale[,bitwidth]`.
struct DecimalFormat {
    DecimalType type;
    int bit_width = 128;
};

/// Recognize an Arrow decimal. Returns nullopt for a non-decimal format, and an
/// error for a decimal Ibex does not store: 256-bit, precision above 38, or a
/// negative scale or one larger than the precision (both legal in Arrow).
/// Saying so explicitly beats "unsupported Arrow column format".
auto parse_decimal_format(std::string_view format)
    -> std::optional<std::expected<DecimalFormat, std::string>> {
    if (!format.starts_with("d:")) {
        return std::nullopt;
    }
    const std::string text(format);
    const auto fail =
        [&](std::string why) -> std::optional<std::expected<DecimalFormat, std::string>> {
        return std::expected<DecimalFormat, std::string>{
            std::unexpected("unsupported Arrow decimal '" + text + "': " + std::move(why))};
    };
    std::array<long long, 3> parts{0, 0, 128};
    std::size_t count = 0;
    const char* cursor = format.data() + 2;
    const char* end = format.data() + format.size();
    while (cursor < end && count < parts.size()) {
        const auto [ptr, ec] = std::from_chars(cursor, end, parts[count]);
        if (ec != std::errc{}) {
            return fail("malformed format");
        }
        ++count;
        cursor = ptr;
        if (cursor < end) {
            if (*cursor != ',') {
                return fail("malformed format");
            }
            ++cursor;
        }
    }
    if (count < 2 || cursor != end) {
        return fail("malformed format");
    }
    const long long precision = parts[0];
    const long long scale = parts[1];
    const long long bits = parts[2];
    if (bits == 256) {
        return fail("Decimal256 is not supported (at most 38 digits)");
    }
    if (bits != 32 && bits != 64 && bits != 128) {
        return fail("bit width must be 32, 64 or 128");
    }
    if (precision < 1 || precision > decimal::kMaxPrecision) {
        return fail("precision must be 1..38");
    }
    if (scale < 0 || scale > precision) {
        return fail("scale must be 0..precision");
    }
    return std::expected<DecimalFormat, std::string>{
        DecimalFormat{.type = DecimalType{.precision = static_cast<std::uint8_t>(precision),
                                          .scale = static_cast<std::uint8_t>(scale)},
                      .bit_width = static_cast<int>(bits)}};
}

/// Import an Arrow decimal array. A 128-bit buffer is Arrow's little-endian
/// two's complement, which is `Decimal`'s own layout, so it is adopted in
/// place -- but only when 16-byte aligned: Arrow promises 8, and an int128
/// load from an 8-aligned address is undefined. Anything else is copied.
auto import_decimal_column(const ArrowArray& array, const DecimalFormat& fmt,
                           const std::shared_ptr<const void>& owner, bool& adopted)
    -> std::expected<runtime::ColumnValue, std::string> {
    static_assert(sizeof(Decimal) == 16 && std::is_trivially_copyable_v<Decimal>);
    adopted = false;
    if (array.buffers == nullptr || array.n_buffers < 2 || array.buffers[1] == nullptr) {
        return std::unexpected("Arrow decimal array is missing its data buffer");
    }
    const auto length = static_cast<std::size_t>(array.length);
    const auto offset = static_cast<std::size_t>(array.offset);
    ColumnMeta meta;
    meta.decimal = fmt.type;
    const void* raw = array.buffers[1];
    if (fmt.bit_width == 128 && owner &&
        reinterpret_cast<std::uintptr_t>(raw) % alignof(Decimal) == 0) {  // NOLINT
        auto column =
            Column<Decimal>::from_external(owner, static_cast<const Decimal*>(raw), offset, length);
        column.set_meta(meta);
        adopted = true;
        return runtime::ColumnValue{std::move(column)};
    }
    Column<Decimal> column;
    column.set_meta(meta);
    column.resize(length);
    Decimal* out = column.data();
    const auto* bytes = static_cast<const unsigned char*>(raw);
    const std::size_t width = static_cast<std::size_t>(fmt.bit_width) / 8;
    for (std::size_t i = 0; i < length; ++i) {
        const unsigned char* src = bytes + ((offset + i) * width);
        if (fmt.bit_width == 128) {
            std::memcpy(&out[i].units, src, sizeof(Int128));
        } else if (fmt.bit_width == 64) {
            std::int64_t v = 0;
            std::memcpy(&v, src, sizeof(v));
            out[i].units = Int128{v};
        } else {
            std::int32_t v = 0;
            std::memcpy(&v, src, sizeof(v));
            out[i].units = Int128{v};
        }
    }
    return runtime::ColumnValue{std::move(column)};
}

auto parse_timestamp_format(std::string_view format) -> std::optional<TimestampFormat> {
    if (format.size() < 4 || !format.starts_with("ts") || format[3] != ':') {
        return std::nullopt;
    }
    std::string zone(format.substr(4));
    switch (format[2]) {
        case 's':
            return TimestampFormat{.nanos_per_unit = 1'000'000'000, .zone = std::move(zone)};
        case 'm':
            return TimestampFormat{.nanos_per_unit = 1'000'000, .zone = std::move(zone)};
        case 'u':
            return TimestampFormat{.nanos_per_unit = 1'000, .zone = std::move(zone)};
        case 'n':
            return TimestampFormat{.nanos_per_unit = 1, .zone = std::move(zone)};
        default:
            return std::nullopt;
    }
}

template <typename Temporal, typename Raw>
auto import_temporal_column(const ArrowArray& array, const std::shared_ptr<const void>& owner)
    -> std::expected<runtime::ColumnValue, std::string> {
    static_assert(std::is_trivially_copyable_v<Temporal>);
    static_assert(std::is_standard_layout_v<Temporal>);
    static_assert(sizeof(Temporal) == sizeof(Raw));
    static_assert(alignof(Temporal) == alignof(Raw));

    if (array.buffers == nullptr || array.n_buffers < 2 ||
        (array.buffers[1] == nullptr && array.length != 0)) {
        return std::unexpected("Arrow temporal array is missing a data buffer");
    }

    const void* values = array.buffers[1];
    if (owner) {
        return runtime::ColumnValue{Column<Temporal>::from_external(
            owner, static_cast<const Temporal*>(values), static_cast<std::size_t>(array.offset),
            static_cast<std::size_t>(array.length))};
    }

    const auto* raw_values = static_cast<const Raw*>(values);
    Column<Temporal> column;
    column.reserve(static_cast<std::size_t>(array.length));
    for (std::int64_t i = 0; i < array.length; ++i) {
        if constexpr (std::is_same_v<Temporal, Date>) {
            column.push_back(Date{raw_values[array.offset + i]});
        } else {
            column.push_back(Timestamp{raw_values[array.offset + i]});
        }
    }
    return runtime::ColumnValue{std::move(column)};
}

/// Import a timestamp column at any Arrow resolution, rescaling to nanoseconds.
///
/// Nanosecond input is the only resolution whose buffer can be adopted as-is;
/// every other unit has to be multiplied, so it materializes owned storage. The
/// caller must therefore not treat a rescaled column as buffer-adopting.
///
/// Payload bytes at null positions are unspecified in Arrow, so they are read
/// as zero rather than multiplied -- otherwise a null slot holding garbage
/// could trip the range check below and reject an otherwise valid array.
auto import_timestamp_column(const ArrowArray& array, std::int64_t nanos_per_unit,
                             const std::shared_ptr<const void>& owner)
    -> std::expected<runtime::ColumnValue, std::string> {
    if (nanos_per_unit == 1) {
        return import_temporal_column<Timestamp, std::int64_t>(array, owner);
    }

    if (array.buffers == nullptr || array.n_buffers < 2 ||
        (array.buffers[1] == nullptr && array.length != 0)) {
        return std::unexpected("Arrow temporal array is missing a data buffer");
    }

    const auto* values = static_cast<const std::int64_t*>(array.buffers[1]);
    const auto* validity = static_cast<const std::uint8_t*>(array.buffers[0]);
    const std::int64_t limit = std::numeric_limits<std::int64_t>::max() / nanos_per_unit;

    Column<Timestamp> column;
    column.reserve(static_cast<std::size_t>(array.length));
    for (std::int64_t i = 0; i < array.length; ++i) {
        if (validity != nullptr && !read_bitmap_bit(validity, array.offset + i)) {
            column.push_back(Timestamp{0});
            continue;
        }
        const std::int64_t value = values[array.offset + i];
        if (value > limit || value < -limit) {
            return std::unexpected(
                "Arrow timestamp column does not fit in nanoseconds since the epoch");
        }
        column.push_back(Timestamp{value * nanos_per_unit});
    }
    return runtime::ColumnValue{std::move(column)};
}

auto import_bool_column(const ArrowArray& array, const std::shared_ptr<const void>& owner)
    -> std::expected<runtime::ColumnValue, std::string> {
    if (array.buffers == nullptr || array.n_buffers < 2 ||
        (array.buffers[1] == nullptr && array.length != 0)) {
        return std::unexpected("Arrow bool array is missing a data buffer");
    }

    const auto* bitmap = static_cast<const std::uint8_t*>(array.buffers[1]);
    if (owner) {
        return runtime::ColumnValue{
            Column<bool>::from_external(owner, bitmap, static_cast<std::size_t>(array.offset),
                                        static_cast<std::size_t>(array.length))};
    }
    Column<bool> column;
    column.reserve(static_cast<std::size_t>(array.length));
    for (std::int64_t i = 0; i < array.length; ++i) {
        column.push_back(read_bitmap_bit(bitmap, array.offset + i));
    }
    return runtime::ColumnValue{std::move(column)};
}

auto import_string_column(const ArrowArray& array, const std::shared_ptr<const void>& owner)
    -> std::expected<runtime::ColumnValue, std::string> {
    if (array.buffers == nullptr || array.n_buffers < 3 || array.buffers[1] == nullptr) {
        return std::unexpected("Arrow utf8 array is missing offsets or char buffers");
    }

    const void* offset_buffer = array.buffers[1];
    const auto* offsets = static_cast<const std::int32_t*>(offset_buffer);
    const auto* chars = static_cast<const char*>(array.buffers[2]);
    const auto start_base = offsets[array.offset];
    if (start_base < 0) {
        return std::unexpected("Arrow utf8 array has invalid offsets");
    }
    if (chars == nullptr && offsets[array.offset + array.length] != 0) {
        return std::unexpected("Arrow utf8 array is missing a character buffer");
    }

    std::size_t total_chars = 0;
    for (std::int64_t i = 0; i < array.length; ++i) {
        const auto start = offsets[array.offset + i];
        const auto end = offsets[array.offset + i + 1];
        if (start < start_base || end < start) {
            return std::unexpected("Arrow utf8 array has invalid offsets");
        }
        total_chars += static_cast<std::size_t>(end - start);
    }

    if (owner) {
        // Validated nonnegative int32 offsets have the same unsigned values;
        // C++ permits accessing an integer through its corresponding unsigned type.
        return runtime::ColumnValue{Column<std::string>::from_external(
            owner, static_cast<const std::uint32_t*>(offset_buffer), chars,
            static_cast<std::size_t>(array.offset), static_cast<std::size_t>(array.length))};
    }

    Column<std::string> column;
    column.reserve(static_cast<std::size_t>(array.length), total_chars);

    for (std::int64_t i = 0; i < array.length; ++i) {
        const auto start = offsets[array.offset + i];
        const auto end = offsets[array.offset + i + 1];
        column.push_back(
            start == end ? std::string_view{}
                         : std::string_view(chars + start, static_cast<std::size_t>(end - start)));
    }
    return runtime::ColumnValue{std::move(column)};
}

auto import_dictionary_strings(const ArrowArray& dictionary)
    -> std::expected<std::vector<std::string>, std::string> {
    if (dictionary.buffers == nullptr || dictionary.n_buffers < 3 ||
        dictionary.buffers[1] == nullptr) {
        return std::unexpected("Arrow dictionary array is missing utf8 buffers");
    }

    const auto* offsets = static_cast<const std::int32_t*>(dictionary.buffers[1]);
    const auto* chars = static_cast<const char*>(dictionary.buffers[2]);
    if (chars == nullptr && offsets[dictionary.offset + dictionary.length] != 0) {
        return std::unexpected("Arrow dictionary array is missing a character buffer");
    }
    std::vector<std::string> values;
    values.reserve(static_cast<std::size_t>(dictionary.length));
    for (std::int64_t i = 0; i < dictionary.length; ++i) {
        const auto start = offsets[dictionary.offset + i];
        const auto end = offsets[dictionary.offset + i + 1];
        if (end < start) {
            return std::unexpected("Arrow dictionary utf8 array has invalid offsets");
        }
        if (start == end) {
            values.emplace_back();
        } else {
            values.emplace_back(chars + start, chars + end);
        }
    }
    return values;
}

/// Import a narrower integer column, widening to the Int64 Ibex stores.
///
/// Every width handled here (8/16/32-bit signed, 8/16/32-bit unsigned) fits in
/// an Int64 exactly, so the conversion is lossless and needs no range check --
/// including at null positions, whose payload Arrow leaves unspecified. The
/// widening is a real conversion, so unlike a native Int64 column this cannot
/// adopt the producer's buffer. Signed Int32 is the exception: it keeps compact
/// storage, and an adopting import retains the physical buffer and owner.
template <typename Raw>
auto import_widened_int_column(const ArrowArray& array, const std::shared_ptr<const void>& owner)
    -> std::expected<runtime::ColumnValue, std::string> {
    static_assert(sizeof(Raw) <= 4, "widening import is only lossless below 64 bits");
    if (array.buffers == nullptr || array.n_buffers < 2 ||
        (array.buffers[1] == nullptr && array.length != 0)) {
        return std::unexpected("Arrow integer array is missing a data buffer");
    }
    const auto* values = static_cast<const Raw*>(array.buffers[1]);
    if constexpr (std::is_same_v<Raw, std::int32_t>) {
        if (owner) {
            return runtime::ColumnValue{Column<std::int64_t>::from_external_int32(
                owner, values == nullptr ? nullptr : values + array.offset,
                static_cast<std::size_t>(array.length))};
        }
        ibex::detail::NoInitVector<std::int32_t> compact(static_cast<std::size_t>(array.length));
        for (std::int64_t i = 0; i < array.length; ++i) {
            compact[static_cast<std::size_t>(i)] = values[array.offset + i];
        }
        return runtime::ColumnValue{Column<std::int64_t>::from_compact_int32(std::move(compact))};
    } else {
        Column<std::int64_t> column;
        column.reserve(static_cast<std::size_t>(array.length));
        for (std::int64_t i = 0; i < array.length; ++i) {
            column.push_back(static_cast<std::int64_t>(values[array.offset + i]));
        }
        return runtime::ColumnValue{std::move(column)};
    }
}

/// Import a float32 column, widening to the Float64 Ibex stores. Every float32
/// value, NaN and infinities included, is exactly representable as a double,
/// so the conversion is lossless. Like the integer widening, it copies.
auto import_widened_float_column(const ArrowArray& array)
    -> std::expected<runtime::ColumnValue, std::string> {
    if (array.buffers == nullptr || array.n_buffers < 2 ||
        (array.buffers[1] == nullptr && array.length != 0)) {
        return std::unexpected("Arrow float array is missing a data buffer");
    }
    const auto* values = static_cast<const float*>(array.buffers[1]);
    Column<double> column;
    column.reserve(static_cast<std::size_t>(array.length));
    for (std::int64_t i = 0; i < array.length; ++i) {
        column.push_back(static_cast<double>(values[array.offset + i]));
    }
    return runtime::ColumnValue{std::move(column)};
}

/// The column's metadata value for `key`, if the producer attached one.
/// Malformed metadata reads as absent: it only refines messages and tags.
auto column_metadata(const ArrowSchema& schema, std::string_view key)
    -> std::optional<std::string> {
    auto metadata = decode_metadata(schema.metadata);
    if (!metadata) {
        return std::nullopt;
    }
    return find_metadata_value(*metadata, key);
}

/// Whether the column holds UUIDs: the canonical Arrow extension type, or the
/// ADBC PostgreSQL driver's type name.
auto is_uuid_column(const ArrowSchema& schema) -> bool {
    return column_metadata(schema, "ARROW:extension:name") == "arrow.uuid" ||
           column_metadata(schema, "ADBC:postgresql:typname") == "uuid";
}

/// Import 16-byte UUIDs, from `fixed_size_binary(16)` or `binary`, as their
/// canonical lowercase 8-4-4-4-12 text. Null slots are not read.
auto import_uuid_column(const ArrowArray& array, bool fixed_size)
    -> std::expected<runtime::ColumnValue, std::string> {
    constexpr std::size_t kBytes = 16;
    const std::size_t data_index = fixed_size ? 1 : 2;
    if (array.buffers == nullptr || std::cmp_less_equal(array.n_buffers, data_index) ||
        (array.length != 0 &&
         (array.buffers[data_index] == nullptr || (!fixed_size && array.buffers[1] == nullptr)))) {
        return std::unexpected("Arrow uuid array is missing a buffer");
    }
    const auto* validity = static_cast<const std::uint8_t*>(array.buffers[0]);
    const auto* offsets = static_cast<const std::int32_t*>(array.buffers[1]);
    const auto* bytes = static_cast<const unsigned char*>(array.buffers[data_index]);
    constexpr std::string_view kHex = "0123456789abcdef";

    Column<std::string> column;
    column.reserve(static_cast<std::size_t>(array.length));
    std::string text;
    for (std::int64_t i = 0; i < array.length; ++i) {
        const std::int64_t row = array.offset + i;
        if (validity != nullptr && !read_bitmap_bit(validity, row)) {
            column.push_back(std::string_view{});
            continue;
        }
        const unsigned char* value = nullptr;
        if (fixed_size) {
            value = bytes + (static_cast<std::size_t>(row) * kBytes);
        } else {
            if (offsets[row + 1] - offsets[row] != static_cast<std::int32_t>(kBytes)) {
                return std::unexpected("Arrow uuid value is not 16 bytes");
            }
            value = bytes + offsets[row];
        }
        text.clear();
        for (std::size_t b = 0; b < kBytes; ++b) {
            if (b == 4 || b == 6 || b == 8 || b == 10) {
                text.push_back('-');
            }
            text.push_back(kHex[value[b] >> 4U]);
            text.push_back(kHex[value[b] & 0x0FU]);
        }
        column.push_back(std::string_view(text));
    }
    return runtime::ColumnValue{std::move(column)};
}

/// A readable name for an Arrow format string.
auto describe_arrow_format(std::string_view format) -> std::string {
    static constexpr std::array<std::pair<std::string_view, std::string_view>, 34> kNames{{
        {"n", "null"},
        {"b", "bool"},
        {"c", "int8"},
        {"C", "uint8"},
        {"s", "int16"},
        {"S", "uint16"},
        {"i", "int32"},
        {"I", "uint32"},
        {"l", "int64"},
        {"L", "uint64"},
        {"f", "float32"},
        {"g", "float64"},
        {"u", "utf8"},
        {"tdD", "date32"},
        {"e", "float16"},
        {"z", "binary"},
        {"Z", "large_binary"},
        {"vz", "binary_view"},
        {"U", "large_utf8"},
        {"vu", "utf8_view"},
        {"tdm", "date64"},
        {"tts", "time32[s]"},
        {"ttm", "time32[ms]"},
        {"ttu", "time64[us]"},
        {"ttn", "time64[ns]"},
        {"tiM", "interval[months]"},
        {"tiD", "interval[days_time]"},
        {"tin", "interval[month_day_nano]"},
        {"+l", "list"},
        {"+L", "large_list"},
        {"+vl", "list_view"},
        {"+s", "struct"},
        {"+m", "map"},
    }};
    for (const auto& [code, name] : kNames) {
        if (format == code) {
            return std::string(name);
        }
    }
    if (format.starts_with("w:")) {
        return "fixed_size_binary(" + std::string(format.substr(2)) + ")";
    }
    // Timestamps: `ts<unit>:<timezone>`, the timezone possibly empty.
    if (format.size() >= 4 && format.starts_with("ts") && format[3] == ':') {
        static constexpr std::array<std::pair<char, std::string_view>, 4> kUnits{
            {{'s', "s"}, {'m', "ms"}, {'u', "us"}, {'n', "ns"}}};
        for (const auto& [code, unit] : kUnits) {
            if (format[2] == code) {
                std::string name = "timestamp[" + std::string(unit);
                if (format.size() > 4) {
                    name += ", " + std::string(format.substr(4));
                }
                return name + "]";
            }
        }
    }
    // Decimals: `d:<precision>,<scale>[,<bit width>]`, 128 bits by default.
    if (format.starts_with("d:")) {
        const std::string_view spec = format.substr(2);
        const auto first = spec.find(',');
        const auto second = spec.find(',', first == std::string_view::npos ? 0 : first + 1);
        if (first != std::string_view::npos) {
            const std::string_view width =
                second == std::string_view::npos ? "128" : spec.substr(second + 1);
            const std::string_view scale =
                spec.substr(first + 1, second == std::string_view::npos ? std::string_view::npos
                                                                        : second - first - 1);
            return "decimal" + std::string(width) + "(" + std::string(spec.substr(0, first)) +
                   ", " + std::string(scale) + ")";
        }
    }
    if (format.starts_with("+w:")) {
        return "fixed_size_list(" + std::string(format.substr(3)) + ")";
    }
    if (format.starts_with("tD")) {
        return "duration";
    }
    if (format.starts_with("+u")) {
        return "union";
    }
    return "format '" + std::string(format) + "'";
}

}  // namespace

auto describe_arrow_type(const ArrowSchema& schema) -> std::string {
    const std::string_view format = schema.format != nullptr ? schema.format : "";
    std::string name = describe_arrow_format(format);
    const bool is_list =
        format == "+l" || format == "+L" || format == "+vl" || format.starts_with("+w:");
    if (is_list && schema.n_children == 1 && schema.children[0] != nullptr) {
        name += "<" + describe_arrow_type(*schema.children[0]) + ">";
    }
    if (schema.dictionary != nullptr) {
        name = "dictionary<" + describe_arrow_type(*schema.dictionary) + ", " + name + ">";
    }
    if (auto extension = column_metadata(schema, "ARROW:extension:name"); extension.has_value()) {
        name = *extension + " (" + name + ")";
    }
    return name;
}

namespace {

/// The error for a column Ibex cannot hold: which column, which type, and,
/// when an ADBC PostgreSQL driver tagged it, the SQL that converts it.
auto unsupported_column_error(const ArrowSchema& schema, std::string_view format) -> std::string {
    const std::string name = schema.name != nullptr ? schema.name : "";
    std::string message = "column `" + name + "`: ";
    const auto pg_type = column_metadata(schema, "ADBC:postgresql:typname");
    if (pg_type.has_value()) {
        message += "PostgreSQL " + *pg_type + " (Arrow " + describe_arrow_format(format) + ")";
    } else {
        message += "Arrow " + describe_arrow_format(format);
    }
    message += " has no Ibex column type";
    if (!pg_type.has_value()) {
        return message + "; " + std::string(kUnsupportedColumnAdvice);
    }
    message += "; select it as " + name + "::text";
    if (format.starts_with("tt")) {
        message += " or extract(epoch from " + name + ")";
    } else if (*pg_type == "bytea") {
        message += " or encode(" + name + ", 'hex')";
    } else if (format == "+l" || format == "+L") {
        message += " or array_to_string(" + name + ", ',')";
    }
    return message;
}

auto import_categorical_column(const ArrowArray& array, const ArrowSchema& schema,
                               const std::shared_ptr<const void>& owner)
    -> std::expected<runtime::ColumnValue, std::string> {
    if (schema.dictionary == nullptr || array.dictionary == nullptr) {
        return std::unexpected("Arrow dictionary column is missing dictionary storage");
    }
    if (std::string_view(schema.dictionary->format != nullptr ? schema.dictionary->format : "") !=
        "u") {
        return std::unexpected("Arrow dictionary column currently requires utf8 dictionary values");
    }
    if (array.buffers == nullptr || array.n_buffers < 2 ||
        (array.buffers[1] == nullptr && array.length != 0)) {
        return std::unexpected("Arrow dictionary column is missing indices");
    }
    const auto* codes = static_cast<const std::int32_t*>(array.buffers[1]);

    const ArrowArray& dictionary = *array.dictionary;
    if (dictionary.buffers == nullptr || dictionary.n_buffers < 3 ||
        dictionary.buffers[1] == nullptr) {
        return std::unexpected("Arrow dictionary array is missing utf8 buffers");
    }
    const void* dict_offset_buffer = dictionary.buffers[1];
    const auto* dict_offsets = static_cast<const std::int32_t*>(dict_offset_buffer);
    const auto* dict_chars = static_cast<const char*>(dictionary.buffers[2]);
    if (dict_chars == nullptr && dict_offsets[dictionary.offset + dictionary.length] != 0) {
        return std::unexpected("Arrow dictionary array is missing a character buffer");
    }
    if (dict_offsets[dictionary.offset] < 0) {
        return std::unexpected("Arrow dictionary utf8 array has invalid offsets");
    }
    for (std::int64_t i = 0; i < dictionary.length; ++i) {
        const auto start = dict_offsets[dictionary.offset + i];
        const auto end = dict_offsets[dictionary.offset + i + 1];
        if (start < 0 || end < start) {
            return std::unexpected("Arrow dictionary utf8 array has invalid offsets");
        }
    }

    const auto* validity = static_cast<const std::uint8_t*>(array.buffers[0]);
    for (std::int64_t i = 0; i < array.length; ++i) {
        if (validity != nullptr && !read_bitmap_bit(validity, array.offset + i)) {
            // Arrow leaves payload bytes at null positions unspecified. In
            // particular, nanoarrow's factor converter writes INT32_MIN here.
            continue;
        }
        const auto code = codes[array.offset + i];
        if (code < 0 || code >= dictionary.length) {
            return std::unexpected("Arrow dictionary column has an out-of-range index");
        }
    }

    if (owner) {
        return runtime::ColumnValue{Column<Categorical>::from_external(
            owner, codes, static_cast<std::size_t>(array.offset),
            static_cast<std::size_t>(array.length),
            static_cast<const std::uint32_t*>(dict_offset_buffer), dict_chars,
            static_cast<std::size_t>(dictionary.offset),
            static_cast<std::size_t>(dictionary.length))};
    }

    auto dict_values = import_dictionary_strings(dictionary);
    if (!dict_values.has_value()) {
        return std::unexpected(dict_values.error());
    }
    Column<Categorical> column(std::move(*dict_values));
    column.reserve(static_cast<std::size_t>(array.length));
    for (std::int64_t i = 0; i < array.length; ++i) {
        column.push_code(codes[array.offset + i]);
    }
    return runtime::ColumnValue{std::move(column)};
}

auto import_column(const ArrowArray& array, const ArrowSchema& schema,
                   const std::shared_ptr<const void>& owner)
    -> std::expected<std::pair<runtime::ColumnValue, std::optional<runtime::ValidityBitmap>>,
                     std::string> {
    auto ready = validate_child(array, schema, "Arrow column import");
    if (!ready) {
        return std::unexpected(ready.error());
    }

    const std::string_view format = schema.format != nullptr ? schema.format : "";
    std::expected<runtime::ColumnValue, std::string> column =
        std::unexpected(unsupported_column_error(schema, format));

    // Any timestamp resolution is accepted; only nanoseconds can be adopted
    // without a rescaling copy.
    const std::optional<TimestampFormat> timestamp = parse_timestamp_format(format);

    // Arrow spells int32 and the usual dictionary INDEX type identically ("i").
    // Only the presence of dictionary storage tells them apart, and reading "i"
    // as "always categorical" is why a plain int32 column -- an ordinary R
    // integer, among others -- failed with a complaint about missing dictionary
    // storage rather than being imported.
    using NarrowIntImport = std::expected<runtime::ColumnValue, std::string> (*)(
        const ArrowArray&, const std::shared_ptr<const void>&);
    std::optional<NarrowIntImport> narrow_int;
    if (schema.dictionary == nullptr) {
        if (format == "c") {
            narrow_int = &import_widened_int_column<std::int8_t>;
        } else if (format == "s") {
            narrow_int = &import_widened_int_column<std::int16_t>;
        } else if (format == "i") {
            narrow_int = &import_widened_int_column<std::int32_t>;
        } else if (format == "C") {
            narrow_int = &import_widened_int_column<std::uint8_t>;
        } else if (format == "S") {
            narrow_int = &import_widened_int_column<std::uint16_t>;
        } else if (format == "I") {
            narrow_int = &import_widened_int_column<std::uint32_t>;
        }
    }

    bool decimal_adopted = false;
    if (auto dec = parse_decimal_format(format); dec.has_value()) {
        if (!dec->has_value()) {
            return std::unexpected(dec->error());
        }
        auto imported = import_decimal_column(array, **dec, owner, decimal_adopted);
        if (!imported) {
            return std::unexpected(imported.error());
        }
        return std::pair{
            std::move(*imported),
            import_validity(array, decimal_adopted ? owner : std::shared_ptr<const void>{})};
    }
    if (format == "l") {
        column = import_primitive_column<std::int64_t>(array, 1, owner);
    } else if (format == "g") {
        column = import_primitive_column<double>(array, 1, owner);
    } else if (format == "f") {
        column = import_widened_float_column(array);
    } else if (format == "b") {
        column = import_bool_column(array, owner);
    } else if (format == "tdD") {
        column = import_temporal_column<Date, std::int32_t>(array, owner);
    } else if (timestamp.has_value()) {
        column = import_timestamp_column(array, timestamp->nanos_per_unit, owner);
    } else if (format == "u") {
        column = import_string_column(array, owner);
    } else if (narrow_int.has_value()) {
        column = (*narrow_int)(array, owner);
    } else if (format == "i") {
        column = import_categorical_column(array, schema, owner);
    } else if ((format == "w:16" || format == "z") && is_uuid_column(schema)) {
        column = import_uuid_column(array, format == "w:16");
    }

    if (!column) {
        return std::unexpected(column.error());
    }
    const bool buffer_adopted =
        owner && (format == "l" || format == "g" || format == "b" || format == "tdD" ||
                  (timestamp.has_value() && timestamp->nanos_per_unit == 1) || format == "u" ||
                  format == "i");
    return std::pair{
        std::move(*column),
        import_validity(array, buffer_adopted ? owner : std::shared_ptr<const void>{})};
}

auto build_dictionary_strings(const Column<Categorical>& col)
    -> std::shared_ptr<StringBufferBacking> {
    auto backing = std::make_shared<StringBufferBacking>();
    const auto& dict = col.dictionary();
    backing->offsets.reserve(dict.size() + 1);
    backing->offsets.push_back(0);
    std::size_t total_chars = 0;
    for (const auto& s : dict) {
        total_chars += s.size();
    }
    backing->chars.reserve(total_chars);
    for (const auto& s : dict) {
        backing->chars.insert(backing->chars.end(), s.begin(), s.end());
        backing->offsets.push_back(static_cast<std::uint32_t>(backing->chars.size()));
    }
    return backing;
}

auto finalize_schema(ArrowSchema* out, std::unique_ptr<SchemaExportState> state) -> void {
    out->format = state->format.c_str();
    out->name = state->name.empty() ? nullptr : state->name.c_str();
    out->metadata = state->metadata.empty() ? nullptr : state->metadata.data();
    out->flags = 0;
    out->n_children = static_cast<std::int64_t>(state->children_storage.size());
    out->children = state->children.get();
    out->dictionary = state->dictionary.get();
    out->release = &release_arrow_schema;
    out->private_data = state.release();
}

auto finalize_array(ArrowArray* out, std::unique_ptr<ArrayExportState> state, std::int64_t length,
                    std::int64_t null_count, std::int64_t offset = 0) -> void {
    out->length = length;
    out->null_count = null_count;
    out->offset = offset;
    out->n_buffers = static_cast<std::int64_t>(state->buffers_storage.size());
    out->n_children = static_cast<std::int64_t>(state->children_storage.size());
    out->buffers = state->buffers.get();
    out->children = state->children.get();
    out->dictionary = state->dictionary.get();
    out->release = &release_arrow_array;
    out->private_data = state.release();
}

auto export_column_schema(const runtime::ColumnEntry& entry, ArrowSchema* out_schema)
    -> std::expected<void, std::string>;
auto export_column_array(const runtime::ColumnEntry& entry,
                         std::shared_ptr<const runtime::Table> owner, ArrowArray* out_array)
    -> std::expected<void, std::string>;

auto export_column_schema(const runtime::ColumnEntry& entry, ArrowSchema* out_schema)
    -> std::expected<void, std::string> {
    auto state = std::make_unique<SchemaExportState>();
    state->name = entry.name;
    const bool nullable = entry.validity.has_value();

    auto set_format = [&](std::string format) {
        state->format = std::move(format);
        finalize_schema(out_schema, std::move(state));
        out_schema->flags = nullable ? kArrowFlagNullable : 0;
    };

    return std::visit(
        [&](const auto& col) -> std::expected<void, std::string> {
            using ColT = std::decay_t<decltype(col)>;
            if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                set_format(col.is_compact_int32() ? "i" : "l");
            } else if constexpr (std::is_same_v<ColT, Column<double>>) {
                set_format("g");
            } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                set_format("b");
            } else if constexpr (std::is_same_v<ColT, Column<Date>>) {
                set_format("tdD");
            } else if constexpr (std::is_same_v<ColT, Column<Timestamp>>) {
                // Nanoseconds, plus the column's zone when it has one, so a
                // zoned producer gets its own wall clock back rather than UTC.
                {
                    const auto& zone = std::get<Column<Timestamp>>(*entry.column).meta().zone;
                    set_format(zone.has_value() ? "tsn:" + zone_name(*zone) : "tsn:");
                }
            } else if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                set_format("u");
            } else if constexpr (std::is_same_v<ColT, Column<Decimal>>) {
                // decimal128 (Arrow's default width), precision and scale as
                // declared -- the values need no conversion on the way out.
                const DecimalType t = runtime::decimal_type_of(col);
                set_format("d:" + std::to_string(t.precision) + "," + std::to_string(t.scale));
            } else if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                state->format = "i";
                state->dictionary = std::make_unique<ArrowSchema>();
                clear_schema(state->dictionary.get());
                auto dict_state = std::make_unique<SchemaExportState>();
                dict_state->format = "u";
                finalize_schema(state->dictionary.get(), std::move(dict_state));
                finalize_schema(out_schema, std::move(state));
                out_schema->flags =
                    (nullable ? kArrowFlagNullable : 0) | (kArrowFlagDictionaryOrdered * 0);
            } else {
                return std::unexpected("unsupported column type for Arrow schema export");
            }
            return {};
        },
        *entry.column);
}

template <typename T>
auto primitive_buffers(const runtime::ColumnEntry& entry, const Column<T>& column)
    -> std::expected<std::unique_ptr<ArrayExportState>, std::string> {
    if (entry.validity.has_value() && entry.validity->buffer_offset() != column.buffer_offset()) {
        return std::unexpected(
            "Arrow export requires primitive value and validity offsets to match");
    }

    auto state = std::make_unique<ArrayExportState>();
    state->buffers_storage.reserve(2);
    state->buffers_storage.push_back(entry.validity.has_value()
                                         ? static_cast<const void*>(entry.validity->buffer_data())
                                         : nullptr);
    state->buffers_storage.push_back(static_cast<const void*>(column.buffer_data()));
    state->buffers = std::make_unique<const void*[]>(state->buffers_storage.size());
    for (std::size_t i = 0; i < state->buffers_storage.size(); ++i) {
        state->buffers[i] = state->buffers_storage[i];
    }
    return state;
}

auto export_column_array(const runtime::ColumnEntry& entry,
                         std::shared_ptr<const runtime::Table> owner, ArrowArray* out_array)
    -> std::expected<void, std::string> {
    return std::visit(
        [&](const auto& col) -> std::expected<void, std::string> {
            using ColT = std::decay_t<decltype(col)>;
            const std::int64_t null_count =
                entry.validity.has_value() ? count_nulls(*entry.validity) : 0;

            if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                if (col.is_compact_int32()) {
                    auto state = std::make_unique<ArrayExportState>();
                    const void* validity = nullptr;
                    if (entry.validity.has_value()) {
                        if (entry.validity->buffer_offset() == 0) {
                            validity = entry.validity->buffer_data();
                        } else {
                            auto rebased =
                                std::make_shared<runtime::ValidityBitmap>(col.size(), true);
                            for (std::size_t row = 0; row < col.size(); ++row)
                                rebased->set(row, (*entry.validity)[row]);
                            validity = rebased->buffer_data();
                            state->extra_owner = std::move(rebased);
                        }
                    }
                    state->buffers_storage = {validity, col.compact_int32_data()};
                    state->buffers = std::make_unique<const void*[]>(2);
                    std::copy(state->buffers_storage.begin(), state->buffers_storage.end(),
                              state->buffers.get());
                    state->table_owner = std::move(owner);
                    finalize_array(out_array, std::move(state),
                                   static_cast<std::int64_t>(col.size()), null_count);
                    return {};
                }
                auto state = primitive_buffers(entry, col);
                if (!state) {
                    return std::unexpected(state.error());
                }
                (*state)->table_owner = std::move(owner);
                finalize_array(out_array, std::move(*state), static_cast<std::int64_t>(col.size()),
                               null_count, static_cast<std::int64_t>(col.buffer_offset()));
            } else if constexpr (std::is_same_v<ColT, Column<double>>) {
                auto state = primitive_buffers(entry, col);
                if (!state) {
                    return std::unexpected(state.error());
                }
                (*state)->table_owner = std::move(owner);
                finalize_array(out_array, std::move(*state), static_cast<std::int64_t>(col.size()),
                               null_count, static_cast<std::int64_t>(col.buffer_offset()));
            } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                if (entry.validity.has_value() &&
                    entry.validity->buffer_offset() != col.buffer_offset()) {
                    return std::unexpected(
                        "Arrow export requires bool value and validity offsets to match");
                }
                auto state = std::make_unique<ArrayExportState>();
                state->buffers_storage = {
                    entry.validity.has_value()
                        ? static_cast<const void*>(entry.validity->buffer_data())
                        : nullptr,
                    static_cast<const void*>(col.buffer_data())};
                state->buffers = std::make_unique<const void*[]>(state->buffers_storage.size());
                for (std::size_t i = 0; i < state->buffers_storage.size(); ++i) {
                    state->buffers[i] = state->buffers_storage[i];
                }
                state->table_owner = std::move(owner);
                finalize_array(out_array, std::move(state), static_cast<std::int64_t>(col.size()),
                               null_count, static_cast<std::int64_t>(col.buffer_offset()));
            } else if constexpr (std::is_same_v<ColT, Column<Date>>) {
                auto state = primitive_buffers(entry, col);
                if (!state) {
                    return std::unexpected(state.error());
                }
                (*state)->table_owner = std::move(owner);
                finalize_array(out_array, std::move(*state), static_cast<std::int64_t>(col.size()),
                               null_count, static_cast<std::int64_t>(col.buffer_offset()));
            } else if constexpr (std::is_same_v<ColT, Column<Timestamp>> ||
                                 std::is_same_v<ColT, Column<Decimal>>) {
                // A Decimal column's units are decimal128's exact layout, so it
                // exports zero-copy like any other fixed-width column.
                auto state = primitive_buffers(entry, col);
                if (!state) {
                    return std::unexpected(state.error());
                }
                (*state)->table_owner = std::move(owner);
                finalize_array(out_array, std::move(*state), static_cast<std::int64_t>(col.size()),
                               null_count, static_cast<std::int64_t>(col.buffer_offset()));
            } else if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                if (entry.validity.has_value() &&
                    entry.validity->buffer_offset() != col.buffer_offset()) {
                    return std::unexpected(
                        "Arrow export requires string value and validity offsets to match");
                }
                auto state = std::make_unique<ArrayExportState>();
                state->table_owner = std::move(owner);
                state->buffers_storage = {
                    entry.validity.has_value()
                        ? static_cast<const void*>(entry.validity->buffer_data())
                        : nullptr,
                    static_cast<const void*>(col.offsets_buffer_data()),
                    static_cast<const void*>(col.chars_buffer_data())};
                state->buffers = std::make_unique<const void*[]>(state->buffers_storage.size());
                for (std::size_t i = 0; i < state->buffers_storage.size(); ++i) {
                    state->buffers[i] = state->buffers_storage[i];
                }
                finalize_array(out_array, std::move(state), static_cast<std::int64_t>(col.size()),
                               null_count, static_cast<std::int64_t>(col.buffer_offset()));
            } else if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                if (entry.validity.has_value() &&
                    entry.validity->buffer_offset() != col.buffer_offset()) {
                    return std::unexpected(
                        "Arrow export requires categorical value and validity offsets to match");
                }
                auto state = std::make_unique<ArrayExportState>();
                state->table_owner = owner;
                state->buffers_storage = {
                    entry.validity.has_value()
                        ? static_cast<const void*>(entry.validity->buffer_data())
                        : nullptr,
                    static_cast<const void*>(col.codes_buffer_data())};
                state->buffers = std::make_unique<const void*[]>(state->buffers_storage.size());
                for (std::size_t i = 0; i < state->buffers_storage.size(); ++i) {
                    state->buffers[i] = state->buffers_storage[i];
                }

                auto dict_array = std::make_unique<ArrowArray>();
                clear_array(dict_array.get());
                auto dict_state = std::make_unique<ArrayExportState>();
                std::int64_t dictionary_offset = 0;
                std::int64_t dictionary_length = 0;
                if (col.dictionary_is_external()) {
                    dict_state->table_owner = owner;
                    dict_state->buffers_storage = {
                        nullptr, static_cast<const void*>(col.dictionary_offsets_buffer_data()),
                        static_cast<const void*>(col.dictionary_chars_buffer_data())};
                    dictionary_offset = static_cast<std::int64_t>(col.dictionary_buffer_offset());
                    dictionary_length = static_cast<std::int64_t>(col.dictionary_size());
                } else {
                    const auto dict_backing = build_dictionary_strings(col);
                    dictionary_length = static_cast<std::int64_t>(dict_backing->offsets.size() - 1);
                    dict_state->extra_owner = dict_backing;
                    dict_state->buffers_storage = {
                        nullptr, static_cast<const void*>(dict_backing->offsets.data()),
                        static_cast<const void*>(dict_backing->chars.data())};
                }
                dict_state->buffers =
                    std::make_unique<const void*[]>(dict_state->buffers_storage.size());
                for (std::size_t i = 0; i < dict_state->buffers_storage.size(); ++i) {
                    dict_state->buffers[i] = dict_state->buffers_storage[i];
                }
                finalize_array(dict_array.get(), std::move(dict_state), dictionary_length, 0,
                               dictionary_offset);
                state->dictionary = std::move(dict_array);

                finalize_array(out_array, std::move(state), static_cast<std::int64_t>(col.size()),
                               null_count, static_cast<std::int64_t>(col.buffer_offset()));
            } else {
                return std::unexpected("unsupported column type for Arrow array export");
            }
            return {};
        },
        *entry.column);
}

auto ensure_export_target(ArrowArray* out_array, ArrowSchema* out_schema)
    -> std::expected<void, std::string> {
    if (out_array == nullptr || out_schema == nullptr) {
        return std::unexpected("Arrow export requires non-null ArrowArray and ArrowSchema");
    }
    if (out_array->release != nullptr || out_schema->release != nullptr) {
        return std::unexpected("Arrow export target must be empty (release == nullptr)");
    }
    clear_array(out_array);
    clear_schema(out_schema);
    return {};
}

auto export_table_impl(const std::shared_ptr<const runtime::Table>& table, ArrowArray* out_array,
                       ArrowSchema* out_schema) -> std::expected<void, std::string> {
    auto ready = ensure_export_target(out_array, out_schema);
    if (!ready) {
        return std::unexpected(ready.error());
    }

    auto schema_state = std::make_unique<SchemaExportState>();
    schema_state->format = "+s";
    std::vector<std::pair<std::string, std::string>> metadata;
    if (table->time_index().has_value()) {
        metadata.emplace_back("ibex.time_index", *table->time_index());
    }
    if (auto ord = ordering_metadata(table->ordering()); !ord.empty()) {
        metadata.emplace_back("ibex.ordering", std::move(ord));
        if (table->properties().ordering_shortened()) {
            metadata.emplace_back("ibex.ordering_shortened", "true");
        }
    }
    if (auto grouped = grouped_by_metadata(table->grouped_by()); !grouped.empty()) {
        metadata.emplace_back("ibex.grouped_by", std::move(grouped));
    }
    schema_state->metadata = encode_metadata(metadata);
    schema_state->children_storage.reserve(table->columns.size());
    schema_state->children = std::make_unique<ArrowSchema*[]>(table->columns.size());

    auto array_state = std::make_unique<ArrayExportState>();
    array_state->table_owner = table;
    array_state->buffers_storage = {nullptr};
    array_state->buffers = std::make_unique<const void*[]>(1);
    array_state->buffers[0] = nullptr;
    array_state->children_storage.reserve(table->columns.size());
    array_state->children = std::make_unique<ArrowArray*[]>(table->columns.size());

    for (std::size_t i = 0; i < table->columns.size(); ++i) {
        auto child_schema = std::make_unique<ArrowSchema>();
        auto child_array = std::make_unique<ArrowArray>();
        clear_schema(child_schema.get());
        clear_array(child_array.get());
        auto schema_result = export_column_schema(table->columns[i], child_schema.get());
        if (!schema_result) {
            return std::unexpected(schema_result.error());
        }
        auto array_result = export_column_array(table->columns[i], table, child_array.get());
        if (!array_result) {
            return std::unexpected(array_result.error());
        }
        schema_state->children[i] = child_schema.get();
        array_state->children[i] = child_array.get();
        schema_state->children_storage.push_back(std::move(child_schema));
        array_state->children_storage.push_back(std::move(child_array));
    }

    finalize_schema(out_schema, std::move(schema_state));
    finalize_array(out_array, std::move(array_state), static_cast<std::int64_t>(table->rows()), 0);
    return {};
}

}  // namespace

auto release_arrow_schema(ArrowSchema* schema) noexcept -> void {
    if (schema == nullptr || schema->release == nullptr) {
        return;
    }
    if (schema->release != &release_arrow_schema) {
        // A foreign producer's release, called as the Arrow C Data contract
        // has it: with `release` still installed, for the producer itself to
        // clear. Clearing it first made a producer that checks it (the ADBC
        // driver manager's stream wrapper) return without freeing anything.
        schema->release(schema);
        clear_schema(schema);
        return;
    }
    auto* state = static_cast<SchemaExportState*>(schema->private_data);
    schema->release = nullptr;
    if (state != nullptr) {
        if (state->dictionary && state->dictionary->release != nullptr) {
            state->dictionary->release(state->dictionary.get());
        }
        for (auto& child : state->children_storage) {
            if (child && child->release != nullptr) {
                child->release(child.get());
            }
        }
        delete state;
    }
    clear_schema(schema);
}

auto release_arrow_array(ArrowArray* array) noexcept -> void {
    if (array == nullptr || array->release == nullptr) {
        return;
    }
    if (array->release != &release_arrow_array) {
        // As for a foreign schema above: the producer clears `release`.
        array->release(array);
        clear_array(array);
        return;
    }
    auto* state = static_cast<ArrayExportState*>(array->private_data);
    array->release = nullptr;
    if (state != nullptr) {
        if (state->dictionary && state->dictionary->release != nullptr) {
            state->dictionary->release(state->dictionary.get());
        }
        for (auto& child : state->children_storage) {
            if (child && child->release != nullptr) {
                child->release(child.get());
            }
        }
        delete state;
    }
    clear_array(array);
}

auto release_arrow_stream(ArrowArrayStream* stream) noexcept -> void {
    if (stream == nullptr || stream->release == nullptr) {
        return;
    }
    // The producer's release, with `release` still installed: the ADBC driver
    // manager wraps a driver's stream in one that frees itself (and the
    // driver's stream inside it) only when `stream->release` is still its own
    // function. Clearing it first leaked both on every PostgreSQL read.
    stream->release(stream);
    clear_stream(stream);
}

auto export_table_to_arrow(const runtime::Table& table, ArrowArray* out_array,
                           ArrowSchema* out_schema) -> std::expected<void, std::string> {
    return export_table_impl(std::make_shared<runtime::Table>(table), out_array, out_schema);
}

auto export_table_to_arrow(const std::shared_ptr<const runtime::Table>& table,
                           ArrowArray* out_array, ArrowSchema* out_schema)
    -> std::expected<void, std::string> {
    if (!table) {
        return std::unexpected("Arrow export requires a non-null table");
    }
    return export_table_impl(table, out_array, out_schema);
}

auto import_table_impl(const ArrowArray& array, const ArrowSchema& schema,
                       const std::shared_ptr<const void>& owner)
    -> std::expected<runtime::Table, std::string> {
    auto ready = validate_child(array, schema, "Arrow table import");
    if (!ready) {
        return std::unexpected(ready.error());
    }

    if (std::string_view(schema.format != nullptr ? schema.format : "") != "+s") {
        return std::unexpected("Arrow table import currently requires a struct schema");
    }
    if (schema.n_children != array.n_children) {
        return std::unexpected("Arrow table import requires matching child counts");
    }
    if ((schema.children == nullptr || array.children == nullptr) &&
        (schema.n_children != 0 || array.n_children != 0)) {
        return std::unexpected("Arrow table import is missing child arrays or schemas");
    }

    runtime::Table table;
    if (schema.n_children == 0) {
        table.logical_rows = static_cast<std::size_t>(array.length);
    }
    for (std::int64_t i = 0; i < schema.n_children; ++i) {
        const ArrowSchema* child_schema = schema.children[i];
        const ArrowArray* child_array = array.children[i];
        if (child_schema == nullptr || child_array == nullptr) {
            return std::unexpected("Arrow table import encountered a null child");
        }
        ArrowArray child_view = *child_array;
        if (child_view.length != array.length) {
            // A canonical sliced struct keeps full-length children and applies
            // the struct offset to each child logically. Also accept already-
            // sliced children for producers that materialize that view.
            if (array.offset < 0 || child_view.length < array.offset + array.length) {
                return std::unexpected(
                    "Arrow table import requires every column to cover the table slice");
            }
            child_view.offset += array.offset;
            child_view.length = array.length;
        }
        auto imported = import_column(child_view, *child_schema, owner);
        if (!imported) {
            return std::unexpected(imported.error());
        }
        const std::string name = child_schema->name != nullptr ? child_schema->name : "";
        if (name.empty()) {
            return std::unexpected("Arrow table import requires named child columns");
        }
        auto& [column, validity] = *imported;
        if (validity.has_value()) {
            table.add_column(name, std::move(column), std::move(*validity));
        } else {
            table.add_column(name, std::move(column));
        }

        // Carry the producer's zone. The instant already needed no adjustment;
        // this is what stops a round trip from relabelling the column UTC.
        const std::string_view child_format =
            child_schema->format != nullptr ? child_schema->format : "";
        if (const auto timestamp = parse_timestamp_format(child_format);
            timestamp.has_value() && !timestamp->zone.empty()) {
            auto& stored = *table.columns[table.index.at(name)].column;
            if (auto* stamps = std::get_if<Column<Timestamp>>(&stored)) {
                stamps->set_meta(
                    ColumnMeta{.zone = intern_zone(timestamp->zone), .decimal = std::nullopt});
            }
        }
    }

    auto metadata = decode_metadata(schema.metadata);
    if (!metadata) {
        return std::unexpected(metadata.error());
    }
    // Restore the producer's claim. The grouping matters as much as the other
    // two: the scan that reads this table runs `normalize_time_index`, which
    // rewrites the ordering to "time index ascending" unless the rows are
    // group-major. Dropping the grouping here would therefore not just lose the
    // row-order hazard flag, it would silently replace a correct multi-key
    // ordering with a false one on the way back in.
    std::optional<std::vector<ir::OrderKey>> ordering;
    if (auto ordering_text = find_metadata_value(*metadata, "ibex.ordering");
        ordering_text.has_value()) {
        auto parsed = parse_ordering(*ordering_text);
        if (!parsed) {
            return std::unexpected(parsed.error());
        }
        ordering = std::move(*parsed);
    }
    std::vector<std::string> grouped_by;
    if (auto grouped_text = find_metadata_value(*metadata, "ibex.grouped_by");
        grouped_text.has_value()) {
        grouped_by = parse_grouped_by(*grouped_text);
    }
    auto time_index = find_metadata_value(*metadata, "ibex.time_index");
    if (auto ok = validate_imported_claims(table, ordering, time_index, grouped_by);
        !ok.has_value()) {
        return std::unexpected(std::move(ok.error()));
    }
    // Means nothing without the ordering it qualifies, which a consumer may
    // have removed.
    const bool shortened =
        ordering.has_value() && find_metadata_value(*metadata, "ibex.ordering_shortened") == "true";
    if (time_index.has_value() && !ordering.has_value()) {
        // A producer that states no order for a time index may have laid the
        // rows out by something else. Left unstated, the ordering would default
        // to the index ascending, so look before that is claimed.
        const auto& index = *table.find_entry(*time_index);
        ordering.emplace();
        bool ascending = true;
        for (std::size_t row = 1; ascending && row < table.rows(); ++row) {
            ascending = row_at_or_before(index, row - 1, row, true, false);
        }
        if (ascending) {
            ordering->push_back({.name = *time_index, .ascending = true});
        }
    }
    table.set_properties(runtime::TableProperties::recovered(
        std::move(ordering), std::move(time_index), std::move(grouped_by), shortened));

    return table;
}

auto import_table_from_arrow(const ArrowArray& array, const ArrowSchema& schema)
    -> std::expected<runtime::Table, std::string> {
    return import_table_impl(array, schema, {});
}

auto adopt_table_from_arrow(ArrowArray* array, const ArrowSchema& schema)
    -> std::expected<runtime::Table, std::string> {
    if (array == nullptr) {
        return std::unexpected("Arrow table adoption requires a non-null array");
    }

    const auto owner = std::make_shared<AdoptedArrayOwner>(*array);
    auto imported = import_table_impl(owner->array, schema, owner);
    if (!imported) {
        return std::unexpected(imported.error());
    }

    owner->owns = true;
    clear_array(array);
    return imported;
}

namespace {

/// A zero-length ArrowArray tree shaped like a schema. Every buffer slot points
/// at one shared zeroed block: with length 0 no value is read, and the zero
/// block doubles as the single `0` offset a string or dictionary array needs.
struct EmptyArrayNode {
    ArrowArray array{};
    std::vector<const void*> buffers;
    std::vector<std::unique_ptr<EmptyArrayNode>> children;
    std::vector<ArrowArray*> child_ptrs;
    std::unique_ptr<EmptyArrayNode> dictionary;
};

auto build_empty_array(const ArrowSchema& schema, int depth) -> std::unique_ptr<EmptyArrayNode> {
    alignas(64) static constexpr std::uint64_t kZeroBlock[8] = {};
    // Arrow layouts use at most three buffers (validity, offsets, data).
    constexpr std::int64_t kBuffers = 3;

    auto node = std::make_unique<EmptyArrayNode>();
    node->buffers.assign(kBuffers, static_cast<const void*>(kZeroBlock));
    // Nesting deeper than any importable layout is cut off; the importer
    // rejects such a column by format anyway.
    if (depth < 8 && schema.n_children > 0 && schema.children != nullptr) {
        node->children.reserve(static_cast<std::size_t>(schema.n_children));
        node->child_ptrs.reserve(static_cast<std::size_t>(schema.n_children));
        for (std::int64_t i = 0; i < schema.n_children; ++i) {
            const ArrowSchema* child = schema.children[i];
            node->children.push_back(child != nullptr ? build_empty_array(*child, depth + 1)
                                                      : nullptr);
            node->child_ptrs.push_back(child != nullptr ? &node->children.back()->array : nullptr);
        }
    }
    if (depth < 8 && schema.dictionary != nullptr) {
        node->dictionary = build_empty_array(*schema.dictionary, depth + 1);
    }

    ArrowArray& array = node->array;
    array.length = 0;
    array.null_count = 0;
    array.offset = 0;
    array.n_buffers = kBuffers;
    array.buffers = node->buffers.data();
    array.n_children = static_cast<std::int64_t>(node->child_ptrs.size());
    array.children = node->child_ptrs.empty() ? nullptr : node->child_ptrs.data();
    array.dictionary = node->dictionary != nullptr ? &node->dictionary->array : nullptr;
    // Never released through the C interface: the node owns everything.
    array.release = [](ArrowArray* self) { self->release = nullptr; };
    array.private_data = nullptr;
    return node;
}

}  // namespace

auto empty_table_from_arrow_schema(const ArrowSchema& schema)
    -> std::expected<runtime::Table, std::string> {
    const auto root = build_empty_array(schema, 0);
    return import_table_impl(root->array, schema, {});
}

}  // namespace ibex::interop
// NOLINTEND(modernize-avoid-c-arrays,cppcoreguidelines-avoid-c-arrays)
