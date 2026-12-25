// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/interop/arrow_c_data.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <expected>
#include <initializer_list>
#include <interpreter_internal.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace {

auto read_i32_le(const char* p) -> std::int32_t {
    return static_cast<std::int32_t>(static_cast<unsigned char>(p[0])) |
           (static_cast<std::int32_t>(static_cast<unsigned char>(p[1])) << 8) |
           (static_cast<std::int32_t>(static_cast<unsigned char>(p[2])) << 16) |
           (static_cast<std::int32_t>(static_cast<unsigned char>(p[3])) << 24);
}

auto decode_metadata(const char* metadata) -> robin_hood::unordered_map<std::string, std::string> {
    robin_hood::unordered_map<std::string, std::string> out;
    if (metadata == nullptr) {
        return out;
    }
    const char* p = metadata;
    const auto pairs = read_i32_le(p);
    p += 4;
    for (std::int32_t i = 0; i < pairs; ++i) {
        const auto key_len = read_i32_le(p);
        p += 4;
        std::string key(p, p + key_len);
        p += key_len;
        const auto value_len = read_i32_le(p);
        p += 4;
        std::string value(p, p + value_len);
        p += value_len;
        out.emplace(std::move(key), std::move(value));
    }
    return out;
}

auto string_at(const ArrowArray& array, std::int64_t index) -> std::string {
    const auto* offsets = static_cast<const std::uint32_t*>(array.buffers[1]);
    const auto* chars = static_cast<const char*>(array.buffers[2]);
    const auto start = static_cast<std::size_t>(offsets[index]);
    const auto end = static_cast<std::size_t>(offsets[index + 1]);
    return std::string(chars + start, chars + end);
}

/// The zone of a table's first column, as a name.
auto zone_of(const ibex::runtime::Table& table, std::size_t col = 0) -> std::optional<std::string> {
    const auto& zone =
        std::get<ibex::Column<ibex::Timestamp>>(*table.columns[col].column).meta().zone;
    if (!zone.has_value()) {
        return std::nullopt;
    }
    return ibex::zone_name(*zone);
}

struct FakeArrowStreamState {
    bool released = false;
};

struct FakeArrowArrayState {
    bool released = false;
};

struct FakeArrowSchemaState {
    bool released = false;
};

auto release_fake_array(ArrowArray* array) -> void {
    auto* state = static_cast<FakeArrowArrayState*>(array->private_data);
    if (state != nullptr) {
        state->released = true;
    }
    array->release = nullptr;
}

auto release_fake_schema(ArrowSchema* schema) -> void {
    auto* state = static_cast<FakeArrowSchemaState*>(schema->private_data);
    if (state != nullptr) {
        state->released = true;
    }
    schema->release = nullptr;
}

auto release_fake_stream(ArrowArrayStream* stream) -> void {
    auto* state = static_cast<FakeArrowStreamState*>(stream->private_data);
    if (state != nullptr) {
        state->released = true;
    }
    stream->release = nullptr;
}

}  // namespace

TEST_CASE("Arrow C Data export preserves zero-copy buffers and table metadata",
          "[interop][arrow]") {
    ibex::runtime::Table table;
    auto ids = ibex::Column<std::int64_t>{10, 20, 30};
    auto flags = ibex::Column<bool>{true, false, true};
    auto names = ibex::Column<std::string>{"alpha", "beta", "gamma"};
    auto dates = ibex::Column<ibex::Date>{{ibex::Date{1}, ibex::Date{2}, ibex::Date{3}}};
    auto ts = ibex::Column<ibex::Timestamp>{
        {ibex::Timestamp{100}, ibex::Timestamp{200}, ibex::Timestamp{300}}};

    table.add_column("id", ids);
    table.add_column("flag", flags);
    table.add_column("name", names);
    table.add_column("trade_date", dates);
    table.add_column("ts", ts);
    table.set_properties(ibex::runtime::TableProperties::recovered(
        std::vector<ibex::ir::OrderKey>{{.name = "ts", .ascending = true},
                                        {.name = "id", .ascending = false}},
        "ts", {}));

    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(table, &array, &schema);
    REQUIRE(exported.has_value());

    REQUIRE(std::string(schema.format) == "+s");
    REQUIRE(array.length == 3);
    REQUIRE(schema.n_children == 5);
    REQUIRE(array.n_children == 5);

    const auto metadata = decode_metadata(schema.metadata);
    REQUIRE(metadata.at("ibex.time_index") == "ts");
    REQUIRE(metadata.at("ibex.ordering") == "ts:asc,id:desc");

    REQUIRE(std::string(schema.children[0]->name) == "id");
    REQUIRE(std::string(schema.children[0]->format) == "l");

    const auto* id_col = std::get_if<ibex::Column<std::int64_t>>(table.find("id"));
    const auto* flag_col = std::get_if<ibex::Column<bool>>(table.find("flag"));
    const auto* name_col = std::get_if<ibex::Column<std::string>>(table.find("name"));
    const auto* date_col = std::get_if<ibex::Column<ibex::Date>>(table.find("trade_date"));
    const auto* ts_col = std::get_if<ibex::Column<ibex::Timestamp>>(table.find("ts"));
    REQUIRE(id_col != nullptr);
    REQUIRE(flag_col != nullptr);
    REQUIRE(name_col != nullptr);
    REQUIRE(date_col != nullptr);
    REQUIRE(ts_col != nullptr);

    REQUIRE(std::string(schema.children[1]->format) == "b");
    REQUIRE(std::string(schema.children[2]->format) == "u");
    REQUIRE(std::string(schema.children[3]->format) == "tdD");
    REQUIRE(std::string(schema.children[4]->format) == "tsn:");

    REQUIRE(array.children[0]->buffers[1] == static_cast<const void*>(id_col->data()));
    REQUIRE(array.children[1]->buffers[1] == static_cast<const void*>(flag_col->words_data()));
    REQUIRE(array.children[2]->buffers[1] == static_cast<const void*>(name_col->offsets_data()));
    REQUIRE(array.children[2]->buffers[2] == static_cast<const void*>(name_col->chars_data()));
    REQUIRE(array.children[3]->buffers[1] == static_cast<const void*>(date_col->data()));
    REQUIRE(array.children[4]->buffers[1] == static_cast<const void*>(ts_col->data()));

    schema.release(&schema);
    array.release(&array);
    REQUIRE(schema.release == nullptr);
    REQUIRE(array.release == nullptr);
}

TEST_CASE("Arrow C Data export maps categoricals to dictionary arrays", "[interop][arrow]") {
    ibex::runtime::Table table;
    ibex::Column<ibex::Categorical> cat;
    cat.push_back("AAPL");
    cat.push_back("MSFT");
    cat.push_back("AAPL");
    table.add_column("symbol", std::move(cat));

    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(table, &array, &schema);
    REQUIRE(exported.has_value());

    REQUIRE(schema.n_children == 1);
    REQUIRE(std::string(schema.children[0]->format) == "i");
    REQUIRE(schema.children[0]->dictionary != nullptr);
    REQUIRE(std::string(schema.children[0]->dictionary->format) == "u");

    const ArrowArray& child = *array.children[0];
    REQUIRE(child.dictionary != nullptr);
    REQUIRE(child.length == 3);
    REQUIRE(child.dictionary->length == 2);

    REQUIRE(string_at(*child.dictionary, 0) == "AAPL");
    REQUIRE(string_at(*child.dictionary, 1) == "MSFT");

    const auto* cat_col = std::get_if<ibex::Column<ibex::Categorical>>(table.find("symbol"));
    REQUIRE(cat_col != nullptr);
    REQUIRE(child.buffers[1] == static_cast<const void*>(cat_col->codes_data()));

    schema.release(&schema);
    array.release(&array);
}

TEST_CASE("Arrow C Data preserves the height of a column-less table", "[interop][arrow]") {
    ibex::runtime::Table table;
    table.logical_rows = 5;
    ArrowArray array{};
    ArrowSchema schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(table, &array, &schema));

    const auto imported = ibex::interop::import_table_from_arrow(array, schema);
    ibex::interop::release_arrow_array(&array);
    ibex::interop::release_arrow_schema(&schema);
    REQUIRE(imported);
    CHECK(imported->columns.empty());
    CHECK(imported->rows() == 5);
}

TEST_CASE("Arrow C Data import round-trips values, validity, and table metadata",
          "[interop][arrow]") {
    ibex::runtime::Table table;
    table.add_column("id", ibex::Column<std::int64_t>{10, 20, 30});

    ibex::Column<std::string> names{"alpha", "", "gamma"};
    ibex::runtime::ValidityBitmap name_validity{true, false, true};
    table.add_column("name", std::move(names), std::move(name_validity));

    ibex::Column<bool> flags{true, false, true};
    ibex::runtime::ValidityBitmap flag_validity{true, true, false};
    table.add_column("flag", std::move(flags), std::move(flag_validity));

    table.add_column("trade_date",
                     ibex::Column<ibex::Date>{{ibex::Date{1}, ibex::Date{2}, ibex::Date{3}}});
    table.add_column("ts", ibex::Column<ibex::Timestamp>{
                               {ibex::Timestamp{100}, ibex::Timestamp{200}, ibex::Timestamp{300}}});
    table.set_properties(ibex::runtime::TableProperties::recovered(
        std::vector<ibex::ir::OrderKey>{{.name = "ts", .ascending = true},
                                        {.name = "id", .ascending = false}},
        "ts", {}));

    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(table, &array, &schema);
    REQUIRE(exported.has_value());

    auto imported = ibex::interop::import_table_from_arrow(array, schema);
    REQUIRE(imported.has_value());

    REQUIRE(imported->time_index() == table.time_index());
    REQUIRE(imported->ordering().has_value());
    REQUIRE(table.ordering().has_value());
    REQUIRE(imported->ordering()->size() == table.ordering()->size());
    for (std::size_t i = 0; i < imported->ordering()->size(); ++i) {
        CHECK((*imported->ordering())[i].name == (*table.ordering())[i].name);
        CHECK((*imported->ordering())[i].ascending == (*table.ordering())[i].ascending);
    }

    const auto* ids = std::get_if<ibex::Column<std::int64_t>>(imported->find("id"));
    const auto* imported_names = std::get_if<ibex::Column<std::string>>(imported->find("name"));
    const auto* imported_flags = std::get_if<ibex::Column<bool>>(imported->find("flag"));
    REQUIRE(ids != nullptr);
    REQUIRE(imported_names != nullptr);
    REQUIRE(imported_flags != nullptr);

    REQUIRE((*ids)[0] == 10);
    REQUIRE((*ids)[1] == 20);
    REQUIRE((*imported_names)[0] == "alpha");
    REQUIRE((*imported_names)[1] == "");
    REQUIRE((*imported_names)[2] == "gamma");
    REQUIRE((*imported_flags)[0]);
    REQUIRE(!(*imported_flags)[1]);
    REQUIRE((*imported_flags)[2]);

    const auto* imported_name_entry = imported->find_entry("name");
    const auto* imported_flag_entry = imported->find_entry("flag");
    REQUIRE(imported_name_entry != nullptr);
    REQUIRE(imported_flag_entry != nullptr);
    REQUIRE(imported_name_entry->validity.has_value());
    REQUIRE(imported_flag_entry->validity.has_value());
    CHECK((*imported_name_entry->validity)[0]);
    CHECK(!(*imported_name_entry->validity)[1]);
    CHECK((*imported_name_entry->validity)[2]);
    CHECK((*imported_flag_entry->validity)[0]);
    CHECK((*imported_flag_entry->validity)[1]);
    CHECK(!(*imported_flag_entry->validity)[2]);

    schema.release(&schema);
    array.release(&array);
}

// ── Narrow integers ─────────────────────────────────────────────────────────
//
// Arrow spells int32 and the usual dictionary INDEX type identically ("i"), and
// only the presence of dictionary storage tells them apart. Reading "i" as
// "always categorical" made a plain int32 column -- an ordinary R integer among
// others -- fail with a complaint about missing dictionary storage.

namespace {

/// A released Arrow object is one whose callback is null, so a hand-built array
/// needs a no-op rather than nothing: the storage belongs to the fixture.
inline void noop_release_array(ArrowArray* array) {
    array->release = nullptr;
}
inline void noop_release_schema(ArrowSchema* schema) {
    schema->release = nullptr;
}

/// A one-column struct array over caller-owned integer (or float32) storage.
/// Hand-built because Ibex has no narrow numeric column to export from.
template <typename Raw>
struct ForeignIntColumn {
    std::vector<Raw> values;
    std::array<const void*, 2> child_buffers{};
    std::array<ArrowArray*, 1> children{};
    std::array<ArrowSchema*, 1> schema_children{};
    ArrowArray child{};
    ArrowArray array{};
    ArrowSchema child_schema{};
    ArrowSchema schema{};

    ForeignIntColumn(std::initializer_list<Raw> init, const char* format) : values(init) {
        child_buffers = {nullptr, values.data()};
        child.length = static_cast<std::int64_t>(values.size());
        child.null_count = 0;
        child.n_buffers = 2;
        child.buffers = child_buffers.data();
        child.release = noop_release_array;
        children = {&child};

        array.length = child.length;
        array.n_children = 1;
        array.children = children.data();
        array.release = noop_release_array;

        child_schema.format = format;
        child_schema.name = "n";
        child_schema.release = noop_release_schema;
        schema_children = {&child_schema};

        schema.format = "+s";
        schema.n_children = 1;
        schema.children = schema_children.data();
        schema.release = noop_release_schema;
    }
};

}  // namespace

TEST_CASE("Arrow C Data imports a plain int32 column", "[interop][arrow][int]") {
    ForeignIntColumn<std::int32_t> source({7, -3, 0}, "i");

    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    REQUIRE(imported.has_value());

    const auto* values = std::get_if<ibex::Column<std::int64_t>>(imported->find("n"));
    REQUIRE(values != nullptr);
    CHECK((*values)[0] == 7);
    CHECK((*values)[1] == -3);
    CHECK((*values)[2] == 0);
}

TEST_CASE("Arrow C Data widens every lossless integer width", "[interop][arrow][int]") {
    SECTION("int8") {
        ForeignIntColumn<std::int8_t> source({-128, 127}, "c");
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        REQUIRE(imported.has_value());
        const auto* values = std::get_if<ibex::Column<std::int64_t>>(imported->find("n"));
        REQUIRE(values != nullptr);
        CHECK((*values)[0] == -128);
        CHECK((*values)[1] == 127);
    }

    SECTION("uint32 uses its full range") {
        // The value that would be negative if the width were read as signed.
        ForeignIntColumn<std::uint32_t> source({4'294'967'295U}, "I");
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        REQUIRE(imported.has_value());
        const auto* values = std::get_if<ibex::Column<std::int64_t>>(imported->find("n"));
        REQUIRE(values != nullptr);
        CHECK((*values)[0] == 4'294'967'295LL);
    }
}

TEST_CASE("Arrow C Data widens float32 to Float64", "[interop][arrow][float]") {
    const float inf = std::numeric_limits<float>::infinity();
    ForeignIntColumn<float> source(
        {9.0F, 1.5F, -0.1F, inf, std::numeric_limits<float>::quiet_NaN()}, "f");
    // Slice off the first value and null out the second remaining one: both
    // the offset and the validity bitmap must carry through the copy.
    const std::uint8_t validity = 0b11011;  // bit 2, the -0.1, is null
    source.child_buffers[0] = &validity;
    source.child.offset = 1;
    source.child.length = 4;
    source.child.null_count = 1;
    source.array.length = 4;

    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    INFO((imported.has_value() ? std::string{} : imported.error()));
    REQUIRE(imported.has_value());
    const auto* entry = imported->find_entry("n");
    REQUIRE(entry != nullptr);
    const auto* values = std::get_if<ibex::Column<double>>(entry->column.get());
    REQUIRE(values != nullptr);
    REQUIRE(values->size() == 4);
    CHECK((*values)[0] == 1.5);
    // A null slot still holds the widened payload.
    CHECK((*values)[1] == static_cast<double>(-0.1F));
    CHECK((*values)[2] == std::numeric_limits<double>::infinity());
    CHECK(std::isnan((*values)[3]));
    REQUIRE(entry->validity.has_value());
    CHECK((*entry->validity)[0]);
    CHECK_FALSE((*entry->validity)[1]);
    CHECK((*entry->validity)[2]);
    CHECK((*entry->validity)[3]);

    // An empty result (schema only) gets the same column type.
    auto empty = ibex::interop::empty_table_from_arrow_schema(source.schema);
    REQUIRE(empty.has_value());
    CHECK(std::holds_alternative<ibex::Column<double>>(*empty->columns.at(0).column));
}

namespace {

/// Arrow's metadata encoding: int32 pair count, then length-prefixed keys and
/// values, all little-endian.
auto encode_test_metadata(std::initializer_list<std::pair<std::string, std::string>> pairs)
    -> std::string {
    std::string out;
    const auto put = [&](std::int32_t n) {
        for (int shift = 0; shift < 32; shift += 8) {
            out.push_back(static_cast<char>((static_cast<std::uint32_t>(n) >> shift) & 0xFFU));
        }
    };
    put(static_cast<std::int32_t>(pairs.size()));
    for (const auto& [key, value] : pairs) {
        put(static_cast<std::int32_t>(key.size()));
        out += key;
        put(static_cast<std::int32_t>(value.size()));
        out += value;
    }
    return out;
}

/// A one-column struct over caller-supplied buffers, format and metadata.
struct ForeignColumn {
    std::vector<const void*> buffers;
    std::string format;
    std::string metadata;
    std::array<ArrowArray*, 1> children{};
    std::array<ArrowSchema*, 1> schema_children{};
    ArrowArray child{};
    ArrowArray array{};
    ArrowSchema child_schema{};
    ArrowSchema schema{};

    ForeignColumn(std::vector<const void*> column_buffers, std::int64_t length,
                  std::string column_format, std::string column_metadata = {})
        : buffers(std::move(column_buffers)),
          format(std::move(column_format)),
          metadata(std::move(column_metadata)) {
        child.length = length;
        child.n_buffers = static_cast<std::int64_t>(buffers.size());
        child.buffers = buffers.data();
        child.release = noop_release_array;
        children = {&child};
        array.length = length;
        array.n_children = 1;
        array.children = children.data();
        array.release = noop_release_array;

        child_schema.format = format.c_str();
        child_schema.name = "u";
        child_schema.metadata = metadata.empty() ? nullptr : metadata.data();
        child_schema.release = noop_release_schema;
        schema_children = {&child_schema};
        schema.format = "+s";
        schema.n_children = 1;
        schema.children = schema_children.data();
        schema.release = noop_release_schema;
    }
};

// Three UUIDs back to back: a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, then all
// zeros (a null slot), then ff...ff.
constexpr std::array<unsigned char, 48> kUuidBytes{
    0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11,
    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff};

}  // namespace

TEST_CASE("Arrow C Data imports tagged UUIDs as canonical strings", "[interop][arrow][uuid]") {
    const std::uint8_t validity = 0b101;  // the middle UUID is null
    const auto check = [](ForeignColumn& source) {
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        INFO((imported.has_value() ? std::string{} : imported.error()));
        REQUIRE(imported.has_value());
        const auto* entry = imported->find_entry("u");
        REQUIRE(entry != nullptr);
        const auto* values = std::get_if<ibex::Column<std::string>>(entry->column.get());
        REQUIRE(values != nullptr);
        REQUIRE(values->size() == 3);
        CHECK((*values)[0] == "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
        CHECK((*values)[2] == "ffffffff-ffff-ffff-ffff-ffffffffffff");
        CHECK(ibex::runtime::is_null(*entry, 1));
        CHECK_FALSE(ibex::runtime::is_null(*entry, 0));
    };

    SECTION("fixed_size_binary(16) with the arrow.uuid extension type") {
        ForeignColumn source({&validity, kUuidBytes.data()}, 3, "w:16",
                             encode_test_metadata({{"ARROW:extension:name", "arrow.uuid"}}));
        source.child.null_count = 1;
        check(source);
    }

    SECTION("binary tagged uuid by the ADBC PostgreSQL driver, sliced") {
        // A leading value the slice skips; the null slot holds no bytes.
        const std::array<std::int32_t, 5> offsets{0, 16, 32, 32, 48};
        std::array<unsigned char, 48> bytes{};
        std::copy_n(kUuidBytes.begin(), 16, bytes.begin() + 16);
        std::copy_n(kUuidBytes.begin() + 32, 16, bytes.begin() + 32);
        const std::uint8_t sliced_validity = 0b1011;  // row 2 of 4 is null
        ForeignColumn source({&sliced_validity, offsets.data(), bytes.data()}, 3, "z",
                             encode_test_metadata({{"ADBC:postgresql:typname", "uuid"}}));
        source.child.offset = 1;
        source.child.null_count = 1;
        check(source);
    }

    SECTION("an empty result keeps the String type") {
        ForeignColumn source({nullptr, nullptr}, 0, "w:16",
                             encode_test_metadata({{"ARROW:extension:name", "arrow.uuid"}}));
        auto empty = ibex::interop::empty_table_from_arrow_schema(source.schema);
        REQUIRE(empty.has_value());
        CHECK(std::holds_alternative<ibex::Column<std::string>>(*empty->columns.at(0).column));
    }

    SECTION("16 untagged bytes are not guessed to be a UUID") {
        ForeignColumn source({nullptr, kUuidBytes.data()}, 3, "w:16");
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        REQUIRE_FALSE(imported.has_value());
        CHECK(imported.error() ==
              "column `u`: Arrow fixed_size_binary(16) has no Ibex column type; convert it to a "
              "supported type before reading");
    }
}

TEST_CASE("A refused column is named, with its type and a way out", "[interop][arrow]") {
    const std::array<std::int64_t, 1> micros{0};
    SECTION("a PostgreSQL time column") {
        ForeignColumn source({nullptr, micros.data()}, 1, "ttu",
                             encode_test_metadata({{"ADBC:postgresql:typname", "time"}}));
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        REQUIRE_FALSE(imported.has_value());
        CHECK(imported.error() ==
              "column `u`: PostgreSQL time (Arrow time64[us]) has no Ibex column type; select it "
              "as u::text or extract(epoch from u)");
    }
    SECTION("an untagged interval") {
        ForeignColumn source({nullptr, micros.data()}, 0, "tin");
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        REQUIRE_FALSE(imported.has_value());
        CHECK(imported.error().starts_with(
            "column `u`: Arrow interval[month_day_nano] has no Ibex column type"));
    }
}

TEST_CASE("Arrow C Data import round-trips dictionary encoded categoricals", "[interop][arrow]") {
    ibex::runtime::Table table;
    ibex::Column<ibex::Categorical> cat;
    cat.push_back("AAPL");
    cat.push_back("MSFT");
    cat.push_back("AAPL");
    table.add_column("symbol", std::move(cat));

    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(table, &array, &schema);
    REQUIRE(exported.has_value());

    auto imported = ibex::interop::import_table_from_arrow(array, schema);
    REQUIRE(imported.has_value());

    const auto* symbols = std::get_if<ibex::Column<ibex::Categorical>>(imported->find("symbol"));
    REQUIRE(symbols != nullptr);
    REQUIRE(symbols->dictionary().size() == 2);
    REQUIRE(symbols->dictionary()[0] == "AAPL");
    REQUIRE(symbols->dictionary()[1] == "MSFT");
    REQUIRE((*symbols)[0] == "AAPL");
    REQUIRE((*symbols)[1] == "MSFT");
    REQUIRE((*symbols)[2] == "AAPL");

    schema.release(&schema);
    array.release(&array);
}

TEST_CASE("Arrow C Data adoption keeps sliced primitive buffers zero-copy until mutation",
          "[interop][arrow][adopt]") {
    ibex::runtime::Table source;
    source.add_column("id", ibex::Column<std::int64_t>{10, 20, 30, 40},
                      ibex::runtime::ValidityBitmap{true, false, true, true});

    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(source, &array, &schema);
    REQUIRE(exported.has_value());

    const auto* exported_values = static_cast<const std::int64_t*>(array.children[0]->buffers[1]);
    const auto* exported_validity = static_cast<const std::uint8_t*>(array.children[0]->buffers[0]);
    array.length = 2;
    array.children[0]->length = 2;
    array.children[0]->offset = 1;

    auto imported = ibex::interop::adopt_table_from_arrow(&array, schema);
    REQUIRE(imported.has_value());
    REQUIRE(array.release == nullptr);

    const auto& borrowed_table = std::as_const(*imported);
    const auto* borrowed_values =
        std::get_if<ibex::Column<std::int64_t>>(borrowed_table.find("id"));
    REQUIRE(borrowed_values != nullptr);
    REQUIRE(borrowed_values->is_external());
    REQUIRE(borrowed_values->data() == exported_values + 1);
    REQUIRE((*borrowed_values)[0] == 20);
    REQUIRE((*borrowed_values)[1] == 30);
    const auto* borrowed_entry = borrowed_table.find_entry("id");
    REQUIRE(borrowed_entry != nullptr);
    REQUIRE(borrowed_entry->validity.has_value());
    REQUIRE(borrowed_entry->validity->is_external());
    REQUIRE(borrowed_entry->validity->buffer_data() == exported_validity);
    REQUIRE(borrowed_entry->validity->buffer_offset() == 1);
    REQUIRE_FALSE((*borrowed_entry->validity)[0]);
    REQUIRE((*borrowed_entry->validity)[1]);

    ArrowArray roundtrip_array{};
    ArrowSchema roundtrip_schema{};
    auto roundtrip_export =
        ibex::interop::export_table_to_arrow(borrowed_table, &roundtrip_array, &roundtrip_schema);
    REQUIRE(roundtrip_export.has_value());
    REQUIRE(roundtrip_array.children[0]->offset == 1);
    REQUIRE(roundtrip_array.children[0]->buffers[0] == exported_validity);
    REQUIRE(roundtrip_array.children[0]->buffers[1] == exported_values);
    roundtrip_schema.release(&roundtrip_schema);
    roundtrip_array.release(&roundtrip_array);

    auto& mutable_values = std::get<ibex::Column<std::int64_t>>(imported->mutable_column(0));
    mutable_values[0] = 200;

    REQUIRE_FALSE(mutable_values.is_external());
    REQUIRE(std::as_const(mutable_values).data() != exported_values + 1);
    REQUIRE(std::as_const(mutable_values)[0] == 200);
    REQUIRE(exported_values[1] == 20);

    auto& mutable_validity = *imported->columns[0].validity;
    mutable_validity.set(0, true);
    REQUIRE_FALSE(mutable_validity.is_external());
    REQUIRE(mutable_validity[0]);
    REQUIRE_FALSE((source.columns[0].validity.value())[1]);

    schema.release(&schema);
}

TEST_CASE("Arrow C Data adoption keeps sliced temporal buffers zero-copy until mutation",
          "[interop][arrow][adopt]") {
    ibex::runtime::Table source;
    const ibex::runtime::ValidityBitmap validity{true, false, true, true};
    source.add_column(
        "day",
        ibex::Column<ibex::Date>{ibex::Date{10}, ibex::Date{11}, ibex::Date{12}, ibex::Date{13}},
        validity);
    source.add_column("ts",
                      ibex::Column<ibex::Timestamp>{ibex::Timestamp{100}, ibex::Timestamp{200},
                                                    ibex::Timestamp{300}, ibex::Timestamp{400}},
                      validity);

    ArrowArray array{};
    ArrowSchema schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());

    const auto* date_values = static_cast<const ibex::Date*>(array.children[0]->buffers[1]);
    const auto* timestamp_values =
        static_cast<const ibex::Timestamp*>(array.children[1]->buffers[1]);

    array.length = 2;
    array.offset = 1;

    auto imported = ibex::interop::adopt_table_from_arrow(&array, schema);
    REQUIRE(imported.has_value());
    REQUIRE(array.release == nullptr);

    const auto& borrowed = std::as_const(*imported);
    const auto* dates = std::get_if<ibex::Column<ibex::Date>>(borrowed.find("day"));
    const auto* timestamps = std::get_if<ibex::Column<ibex::Timestamp>>(borrowed.find("ts"));
    REQUIRE(dates != nullptr);
    REQUIRE(timestamps != nullptr);

    REQUIRE(dates->is_external());
    REQUIRE(dates->buffer_data() == date_values);
    REQUIRE(dates->buffer_offset() == 1);
    CHECK((*dates)[0] == ibex::Date{11});
    CHECK((*dates)[1] == ibex::Date{12});

    REQUIRE(timestamps->is_external());
    REQUIRE(timestamps->buffer_data() == timestamp_values);
    REQUIRE(timestamps->buffer_offset() == 1);
    CHECK((*timestamps)[0] == ibex::Timestamp{200});
    CHECK((*timestamps)[1] == ibex::Timestamp{300});

    for (const auto& entry : borrowed.columns) {
        REQUIRE(entry.validity.has_value());
        REQUIRE(entry.validity->is_external());
        REQUIRE(entry.validity->buffer_offset() == 1);
    }

    ArrowArray roundtrip_array{};
    ArrowSchema roundtrip_schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(borrowed, &roundtrip_array, &roundtrip_schema)
                .has_value());
    REQUIRE(roundtrip_array.children[0]->offset == 1);
    REQUIRE(roundtrip_array.children[0]->buffers[1] == date_values);
    REQUIRE(roundtrip_array.children[1]->offset == 1);
    REQUIRE(roundtrip_array.children[1]->buffers[1] == timestamp_values);
    roundtrip_schema.release(&roundtrip_schema);
    roundtrip_array.release(&roundtrip_array);

    auto& mutable_dates = std::get<ibex::Column<ibex::Date>>(imported->mutable_column(0));
    mutable_dates[0] = ibex::Date{99};
    REQUIRE_FALSE(mutable_dates.is_external());
    CHECK(std::as_const(mutable_dates)[0] == ibex::Date{99});
    CHECK(date_values[1] == ibex::Date{11});

    auto& mutable_timestamps = std::get<ibex::Column<ibex::Timestamp>>(imported->mutable_column(1));
    mutable_timestamps.push_back(ibex::Timestamp{500});
    REQUIRE_FALSE(mutable_timestamps.is_external());
    CHECK(std::as_const(mutable_timestamps)[0] == ibex::Timestamp{200});
    CHECK(std::as_const(mutable_timestamps)[2] == ibex::Timestamp{500});
    CHECK(timestamp_values[1] == ibex::Timestamp{200});

    schema.release(&schema);
}

TEST_CASE("Arrow C Data adoption keeps sliced bool, utf8, and categorical buffers zero-copy",
          "[interop][arrow][adopt]") {
    ibex::runtime::Table source;
    const ibex::runtime::ValidityBitmap validity{true, false, true, true};
    source.add_column("flag", ibex::Column<bool>{false, true, false, true}, validity);
    source.add_column("name", ibex::Column<std::string>{"zero", "one", "two", "three"}, validity);

    ibex::Column<ibex::Categorical> symbols;
    symbols.push_back("A");
    symbols.push_back("B");
    symbols.push_back("A");
    symbols.push_back("C");
    source.add_column("symbol", std::move(symbols), validity);

    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(source, &array, &schema);
    REQUIRE(exported.has_value());

    const auto* flag_bits = static_cast<const std::uint8_t*>(array.children[0]->buffers[1]);
    const auto* name_offsets = static_cast<const std::uint32_t*>(array.children[1]->buffers[1]);
    const auto* name_chars = static_cast<const char*>(array.children[1]->buffers[2]);
    const auto* symbol_codes = static_cast<const ibex::Column<ibex::Categorical>::code_type*>(
        array.children[2]->buffers[1]);
    const auto* dictionary_offsets =
        static_cast<const std::uint32_t*>(array.children[2]->dictionary->buffers[1]);
    const auto* dictionary_chars =
        static_cast<const char*>(array.children[2]->dictionary->buffers[2]);

    array.length = 2;
    array.offset = 1;

    auto imported = ibex::interop::adopt_table_from_arrow(&array, schema);
    REQUIRE(imported.has_value());
    REQUIRE(array.release == nullptr);

    const auto& borrowed = std::as_const(*imported);
    const auto* flags = std::get_if<ibex::Column<bool>>(borrowed.find("flag"));
    const auto* names = std::get_if<ibex::Column<std::string>>(borrowed.find("name"));
    const auto* cats = std::get_if<ibex::Column<ibex::Categorical>>(borrowed.find("symbol"));
    REQUIRE(flags != nullptr);
    REQUIRE(names != nullptr);
    REQUIRE(cats != nullptr);

    REQUIRE(flags->is_external());
    REQUIRE(flags->buffer_data() == flag_bits);
    REQUIRE(flags->buffer_offset() == 1);
    CHECK((*flags)[0]);
    CHECK_FALSE((*flags)[1]);

    REQUIRE(names->is_external());
    REQUIRE(names->offsets_buffer_data() == name_offsets);
    REQUIRE(names->chars_buffer_data() == name_chars);
    REQUIRE(names->buffer_offset() == 1);
    CHECK((*names)[0] == "one");
    CHECK((*names)[1] == "two");

    REQUIRE(cats->codes_are_external());
    REQUIRE(cats->dictionary_is_external());
    REQUIRE(cats->codes_buffer_data() == symbol_codes);
    REQUIRE(cats->buffer_offset() == 1);
    REQUIRE(cats->dictionary_offsets_buffer_data() == dictionary_offsets);
    REQUIRE(cats->dictionary_chars_buffer_data() == dictionary_chars);
    CHECK((*cats)[0] == "B");
    CHECK((*cats)[1] == "A");

    for (const auto& entry : borrowed.columns) {
        REQUIRE(entry.validity.has_value());
        REQUIRE(entry.validity->is_external());
        REQUIRE(entry.validity->buffer_offset() == 1);
    }

    ArrowArray roundtrip_array{};
    ArrowSchema roundtrip_schema{};
    auto roundtrip =
        ibex::interop::export_table_to_arrow(borrowed, &roundtrip_array, &roundtrip_schema);
    REQUIRE(roundtrip.has_value());
    REQUIRE(roundtrip_array.children[0]->offset == 1);
    REQUIRE(roundtrip_array.children[0]->buffers[1] == flag_bits);
    REQUIRE(roundtrip_array.children[1]->offset == 1);
    REQUIRE(roundtrip_array.children[1]->buffers[1] == name_offsets);
    REQUIRE(roundtrip_array.children[1]->buffers[2] == name_chars);
    REQUIRE(roundtrip_array.children[2]->offset == 1);
    REQUIRE(roundtrip_array.children[2]->buffers[1] == symbol_codes);
    REQUIRE(roundtrip_array.children[2]->dictionary->buffers[1] == dictionary_offsets);
    REQUIRE(roundtrip_array.children[2]->dictionary->buffers[2] == dictionary_chars);
    roundtrip_schema.release(&roundtrip_schema);
    roundtrip_array.release(&roundtrip_array);

    auto& mutable_flags = std::get<ibex::Column<bool>>(imported->mutable_column(0));
    mutable_flags.set(0, false);
    REQUIRE_FALSE(mutable_flags.is_external());
    CHECK_FALSE(std::as_const(mutable_flags)[0]);
    CHECK((flag_bits[0] & 0x02U) != 0U);

    auto& mutable_names = std::get<ibex::Column<std::string>>(imported->mutable_column(1));
    mutable_names.push_back("tail");
    REQUIRE_FALSE(mutable_names.is_external());
    CHECK(std::as_const(mutable_names)[0] == "one");
    CHECK(std::as_const(mutable_names)[2] == "tail");
    CHECK(name_offsets[1] == 4);

    auto& mutable_cats = std::get<ibex::Column<ibex::Categorical>>(imported->mutable_column(2));
    mutable_cats.push_code(1);
    REQUIRE_FALSE(mutable_cats.codes_are_external());
    REQUIRE(mutable_cats.dictionary_is_external());
    mutable_cats.push_back("NEW");
    REQUIRE_FALSE(mutable_cats.is_external());
    CHECK(std::as_const(mutable_cats)[0] == "B");
    CHECK(std::as_const(mutable_cats)[3] == "NEW");
    CHECK(symbol_codes[1] == 1);

    schema.release(&schema);
}

TEST_CASE("Arrow C Data adoption accepts empty and zero-byte value buffers",
          "[interop][arrow][adopt]") {
    SECTION("zero rows") {
        ibex::runtime::Table source;
        source.add_column("flag", ibex::Column<bool>{});
        source.add_column("day", ibex::Column<ibex::Date>{});
        source.add_column("ts", ibex::Column<ibex::Timestamp>{});
        source.add_column("name", ibex::Column<std::string>{});
        source.add_column("symbol", ibex::Column<ibex::Categorical>{});

        ArrowArray array{};
        ArrowSchema schema{};
        REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());

        auto imported = ibex::interop::adopt_table_from_arrow(&array, schema);
        REQUIRE(imported.has_value());
        REQUIRE(imported->rows() == 0);
        REQUIRE(array.release == nullptr);
        schema.release(&schema);
    }

    SECTION("non-empty columns whose string payload buffers have zero bytes") {
        ibex::runtime::Table source;
        source.add_column("flag", ibex::Column<bool>{false, true});
        source.add_column("name", ibex::Column<std::string>{"", ""});
        ibex::Column<ibex::Categorical> symbols;
        symbols.push_back("");
        symbols.push_back("");
        source.add_column("symbol", std::move(symbols));

        ArrowArray array{};
        ArrowSchema schema{};
        REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());

        auto imported = ibex::interop::adopt_table_from_arrow(&array, schema);
        REQUIRE(imported.has_value());
        const auto& borrowed = std::as_const(*imported);
        const auto* names = std::get_if<ibex::Column<std::string>>(borrowed.find("name"));
        const auto* cats = std::get_if<ibex::Column<ibex::Categorical>>(borrowed.find("symbol"));
        REQUIRE(names != nullptr);
        REQUIRE(cats != nullptr);
        CHECK((*names)[0].empty());
        CHECK((*names)[1].empty());
        CHECK((*cats)[0].empty());
        CHECK((*cats)[1].empty());
        REQUIRE(array.release == nullptr);
        schema.release(&schema);
    }
}

TEST_CASE("Arrow C Data adoption retains and releases producer ownership",
          "[interop][arrow][adopt]") {
    auto source = std::make_shared<ibex::runtime::Table>();
    source->add_column("value", ibex::Column<double>{1.5, 2.5});
    std::weak_ptr<ibex::runtime::Table> source_lifetime = source;

    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(
        std::static_pointer_cast<const ibex::runtime::Table>(source), &array, &schema);
    REQUIRE(exported.has_value());
    source.reset();

    {
        auto imported = ibex::interop::adopt_table_from_arrow(&array, schema);
        REQUIRE(imported.has_value());
        REQUIRE_FALSE(source_lifetime.expired());
    }

    REQUIRE(source_lifetime.expired());
    schema.release(&schema);
}

TEST_CASE("Arrow C Data adoption ignores dictionary indices in null slots",
          "[interop][arrow][adopt][categorical]") {
    ibex::runtime::Table source;
    ibex::Column<ibex::Categorical> symbols;
    symbols.push_back("A");
    symbols.push_back("B");
    symbols.push_back("A");
    source.add_column("symbol", std::move(symbols),
                      ibex::runtime::ValidityBitmap{true, false, true});

    ArrowArray array{};
    ArrowSchema schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());

    auto* codes = const_cast<ibex::Column<ibex::Categorical>::code_type*>(
        static_cast<const ibex::Column<ibex::Categorical>::code_type*>(
            array.children[0]->buffers[1]));
    codes[1] = std::numeric_limits<ibex::Column<ibex::Categorical>::code_type>::min();
    const auto* source_codes = codes;

    auto imported = ibex::interop::adopt_table_from_arrow(&array, schema);
    REQUIRE(imported.has_value());
    const auto& borrowed = std::as_const(*imported);
    const auto* categorical = std::get_if<ibex::Column<ibex::Categorical>>(borrowed.find("symbol"));
    REQUIRE(categorical != nullptr);
    REQUIRE(categorical->codes_are_external());
    CHECK(categorical->codes_buffer_data() == source_codes);
    REQUIRE(borrowed.columns[0].validity.has_value());
    CHECK_FALSE((*borrowed.columns[0].validity)[1]);

    schema.release(&schema);
}

TEST_CASE("Arrow C Data adoption leaves ownership with caller on failure",
          "[interop][arrow][adopt]") {
    ibex::runtime::Table source;
    source.add_column("id", ibex::Column<std::int64_t>{10, 20});

    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(source, &array, &schema);
    REQUIRE(exported.has_value());

    ArrowSchema invalid_schema = schema;
    invalid_schema.format = "l";
    auto imported = ibex::interop::adopt_table_from_arrow(&array, invalid_schema);

    REQUIRE_FALSE(imported.has_value());
    REQUIRE(array.release != nullptr);

    schema.release(&schema);
    array.release(&array);
}

TEST_CASE("Arrow C stream release clears callbacks and calls producer release",
          "[interop][arrow]") {
    FakeArrowStreamState state{};
    ArrowArrayStream stream{};
    stream.release = release_fake_stream;
    stream.private_data = &state;

    ibex::interop::release_arrow_stream(&stream);

    REQUIRE(state.released);
    REQUIRE(stream.release == nullptr);
    REQUIRE(stream.get_schema == nullptr);
    REQUIRE(stream.get_next == nullptr);
    REQUIRE(stream.get_last_error == nullptr);
    REQUIRE(stream.private_data == nullptr);
}

TEST_CASE("Arrow C release wrappers handle foreign arrays and schemas", "[interop][arrow]") {
    FakeArrowArrayState array_state{};
    ArrowArray array{};
    array.release = release_fake_array;
    array.private_data = &array_state;

    FakeArrowSchemaState schema_state{};
    ArrowSchema schema{};
    schema.release = release_fake_schema;
    schema.private_data = &schema_state;

    ibex::interop::release_arrow_array(&array);
    ibex::interop::release_arrow_schema(&schema);

    REQUIRE(array_state.released);
    REQUIRE(schema_state.released);
    REQUIRE(array.release == nullptr);
    REQUIRE(schema.release == nullptr);
    REQUIRE(array.private_data == nullptr);
    REQUIRE(schema.private_data == nullptr);
}

namespace {

// Producers that, like the ADBC driver manager's error-reporting stream
// wrapper, release only while their own release is still installed. The
// Arrow C Data contract has the CONSUMER call `x->release(x)` and the
// PRODUCER mark the struct released; a consumer that cleared `release` first
// made these return without freeing (a real leak under PostgreSQL's driver).
int guarded_releases = 0;

void guarded_stream_release(ArrowArrayStream* stream) {
    if (stream->release != &guarded_stream_release) {
        return;
    }
    ++guarded_releases;
    stream->release = nullptr;
}

void guarded_array_release(ArrowArray* array) {
    if (array->release != &guarded_array_release) {
        return;
    }
    ++guarded_releases;
    array->release = nullptr;
}

void guarded_schema_release(ArrowSchema* schema) {
    if (schema->release != &guarded_schema_release) {
        return;
    }
    ++guarded_releases;
    schema->release = nullptr;
}

}  // namespace

TEST_CASE("Arrow C release wrappers call a producer's release with it still installed",
          "[interop][arrow]") {
    guarded_releases = 0;
    ArrowArrayStream stream{};
    stream.release = guarded_stream_release;
    ArrowArray array{};
    array.release = guarded_array_release;
    ArrowSchema schema{};
    schema.release = guarded_schema_release;

    ibex::interop::release_arrow_stream(&stream);
    ibex::interop::release_arrow_array(&array);
    ibex::interop::release_arrow_schema(&schema);

    CHECK(guarded_releases == 3);
    CHECK(stream.release == nullptr);
    CHECK(array.release == nullptr);
    CHECK(schema.release == nullptr);
}

// ── Timestamp resolutions ───────────────────────────────────────────────────
//
// Arrow timestamps come in four resolutions and may carry an IANA zone, so the
// format string is `ts{s|m|u|n}:{zone}`. Ibex stores an instant in nanoseconds
// (SPEC 2.4), so every resolution is accepted and rescaled, and the zone is
// dropped -- an Arrow value is UTC-relative whenever a zone is present, so the
// instant survives. R is the motivating producer: it emits `tsu:UTC` or
// `tsu:America/New_York` for a POSIXct and nothing else.

namespace {

/// Export one Timestamp column, then relabel its Arrow type. The exported
/// schema owns its state through `private_data`; `format` is only ever read, so
/// pointing it at a literal is safe until release.
struct RelabelledTimestamps {
    ArrowArray array{};
    ArrowSchema schema{};

    RelabelledTimestamps(std::initializer_list<ibex::Timestamp> values, const char* format,
                         const ibex::runtime::ValidityBitmap* validity = nullptr) {
        ibex::runtime::Table source;
        if (validity != nullptr) {
            source.add_column("ts", ibex::Column<ibex::Timestamp>{values}, *validity);
        } else {
            source.add_column("ts", ibex::Column<ibex::Timestamp>{values});
        }
        REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());
        schema.children[0]->format = format;
    }

    ~RelabelledTimestamps() {
        if (schema.release != nullptr) {
            schema.release(&schema);
        }
        if (array.release != nullptr) {
            array.release(&array);
        }
    }

    RelabelledTimestamps(const RelabelledTimestamps&) = delete;
    auto operator=(const RelabelledTimestamps&) -> RelabelledTimestamps& = delete;
};

auto imported_nanos(const ibex::runtime::Table& table, std::size_t index) -> std::int64_t {
    const auto* column = std::get_if<ibex::Column<ibex::Timestamp>>(table.find("ts"));
    REQUIRE(column != nullptr);
    return (*column)[index].nanos;
}

}  // namespace

TEST_CASE("Arrow C Data import rescales every timestamp resolution to nanoseconds",
          "[interop][arrow][timestamp]") {
    SECTION("seconds") {
        RelabelledTimestamps source({ibex::Timestamp{1}, ibex::Timestamp{-2}}, "tss:");
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        REQUIRE(imported.has_value());
        CHECK(imported_nanos(*imported, 0) == 1'000'000'000);
        CHECK(imported_nanos(*imported, 1) == -2'000'000'000);
    }

    SECTION("milliseconds") {
        RelabelledTimestamps source({ibex::Timestamp{1}}, "tsm:");
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        REQUIRE(imported.has_value());
        CHECK(imported_nanos(*imported, 0) == 1'000'000);
    }

    SECTION("microseconds") {
        RelabelledTimestamps source({ibex::Timestamp{1}}, "tsu:");
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        REQUIRE(imported.has_value());
        CHECK(imported_nanos(*imported, 0) == 1'000);
    }

    SECTION("nanoseconds pass through") {
        RelabelledTimestamps source({ibex::Timestamp{1}}, "tsn:");
        auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
        REQUIRE(imported.has_value());
        CHECK(imported_nanos(*imported, 0) == 1);
    }
}

TEST_CASE("Arrow C Data import keeps the instant of a zoned timestamp",
          "[interop][arrow][timestamp]") {
    // An Arrow timestamp with a zone is already UTC-relative, so the zone is
    // metadata about rendering and the instant needs no adjustment. This is
    // exactly the type R hands over for a POSIXct.
    RelabelledTimestamps source({ibex::Timestamp{1'357'000'000'000'000}}, "tsu:America/New_York");
    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    REQUIRE(imported.has_value());
    CHECK(imported_nanos(*imported, 0) == 1'357'000'000'000'000'000);
}

TEST_CASE("Arrow C Data adoption is zero-copy only at nanosecond resolution",
          "[interop][arrow][timestamp][adopt]") {
    SECTION("nanoseconds adopt the producer buffer") {
        RelabelledTimestamps source({ibex::Timestamp{7}}, "tsn:");
        auto imported = ibex::interop::adopt_table_from_arrow(&source.array, source.schema);
        REQUIRE(imported.has_value());
        const auto* column =
            std::get_if<ibex::Column<ibex::Timestamp>>(std::as_const(*imported).find("ts"));
        REQUIRE(column != nullptr);
        CHECK(column->is_external());
    }

    SECTION("a rescaled resolution must materialize") {
        RelabelledTimestamps source({ibex::Timestamp{7}}, "tsu:");
        auto imported = ibex::interop::adopt_table_from_arrow(&source.array, source.schema);
        REQUIRE(imported.has_value());
        const auto* column =
            std::get_if<ibex::Column<ibex::Timestamp>>(std::as_const(*imported).find("ts"));
        REQUIRE(column != nullptr);
        CHECK_FALSE(column->is_external());
        CHECK((*column)[0].nanos == 7'000);
    }
}

TEST_CASE("Arrow C Data import rejects a timestamp that cannot be held in nanoseconds",
          "[interop][arrow][timestamp]") {
    RelabelledTimestamps source({ibex::Timestamp{std::numeric_limits<std::int64_t>::max() / 2}},
                                "tss:");
    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    REQUIRE_FALSE(imported.has_value());
    CHECK(imported.error().find("nanoseconds") != std::string::npos);
}

TEST_CASE("Arrow C Data import ignores payload bytes in null timestamp slots",
          "[interop][arrow][timestamp]") {
    // Arrow leaves the payload at a null position unspecified. A rescaling
    // import must not range-check that garbage, or a valid array with a null in
    // it would be rejected.
    const ibex::runtime::ValidityBitmap validity{true, false};
    RelabelledTimestamps source(
        {ibex::Timestamp{1}, ibex::Timestamp{std::numeric_limits<std::int64_t>::max()}},
        "tss:", &validity);

    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    REQUIRE(imported.has_value());
    CHECK(imported_nanos(*imported, 0) == 1'000'000'000);
    REQUIRE(imported->columns[0].validity.has_value());
    CHECK_FALSE((*imported->columns[0].validity)[1]);
}

TEST_CASE("Arrow C Data round-trips a timestamp column's zone", "[interop][arrow][timestamp]") {
    // The zone is what tells a reader which wall clock to render the instant
    // on. Losing it hands a zoned producer back its own data relabelled UTC.
    RelabelledTimestamps source({ibex::Timestamp{1'357'000'000'000'000}}, "tsu:America/New_York");
    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    REQUIRE(imported.has_value());
    REQUIRE(imported->columns.size() == 1);
    CHECK(zone_of(*imported) == std::optional<std::string>{"America/New_York"});

    ArrowArray out_array{};
    ArrowSchema out_schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(*imported, &out_array, &out_schema).has_value());
    CHECK(std::string(out_schema.children[0]->format) == "tsn:America/New_York");
    out_schema.release(&out_schema);
    out_array.release(&out_array);
}

TEST_CASE("A zone-less timestamp column stays zone-less", "[interop][arrow][timestamp]") {
    RelabelledTimestamps source({ibex::Timestamp{5}}, "tsn:");
    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    REQUIRE(imported.has_value());
    CHECK_FALSE(zone_of(*imported).has_value());

    ArrowArray out_array{};
    ArrowSchema out_schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(*imported, &out_array, &out_schema).has_value());
    CHECK(std::string(out_schema.children[0]->format) == "tsn:");
    out_schema.release(&out_schema);
    out_array.release(&out_array);
}

TEST_CASE("A zone belongs to the column, not to the name", "[interop][arrow][timestamp]") {
    // Metadata that describes the DATA has to travel with the data. Installing
    // different storage under the same name is a different column, and it
    // carries its own (absent) zone rather than inheriting one that described
    // values it never held.
    RelabelledTimestamps source({ibex::Timestamp{5}}, "tsu:Europe/Amsterdam");
    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    REQUIRE(imported.has_value());
    REQUIRE(zone_of(*imported) == std::optional<std::string>{"Europe/Amsterdam"});

    imported->add_column("ts", ibex::Column<ibex::Timestamp>{ibex::Timestamp{1}});
    CHECK_FALSE(zone_of(*imported).has_value());
}

TEST_CASE("A gathered column keeps its zone", "[interop][arrow][timestamp]") {
    // The single reason this design was chosen over carrying the zone on the
    // table: every helper that builds one column out of another routes through
    // `with_meta_of`, so a row gather cannot silently strip it.
    RelabelledTimestamps source({ibex::Timestamp{5}, ibex::Timestamp{6}}, "tsu:Europe/Amsterdam");
    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    REQUIRE(imported.has_value());

    const std::vector<std::size_t> idx{1};
    auto gathered = ibex::runtime::gather_rows(*imported, idx);
    CHECK(zone_of(gathered) == std::optional<std::string>{"Europe/Amsterdam"});
}

TEST_CASE("Arrow C Data round-trips the group-major claim", "[interop][arrow][properties]") {
    // `grouped_by` is the flag that stops an unpartitioned lag/rolling call from
    // reading across a group boundary. It also gates `normalize_time_index`, so
    // losing it across the boundary does two things: it disarms the guard, and
    // it lets the re-imported table have its true (group keys..., time) ordering
    // rewritten to the false "time index ascending".
    ibex::runtime::Table source;
    source.add_column("symbol", ibex::Column<std::int64_t>{1, 1, 2, 2});
    source.add_column("ts", ibex::Column<ibex::Timestamp>{ibex::Timestamp{1}, ibex::Timestamp{2},
                                                          ibex::Timestamp{1}, ibex::Timestamp{2}});
    source.set_properties(ibex::runtime::TableProperties::recovered(
        std::vector<ibex::ir::OrderKey>{{.name = "symbol", .ascending = true},
                                        {.name = "ts", .ascending = true}},
        "ts", {"symbol"}));

    ArrowArray array{};
    ArrowSchema schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());

    auto imported = ibex::interop::import_table_from_arrow(array, schema);
    REQUIRE(imported.has_value());

    CHECK(imported->grouped_by() == std::vector<std::string>{"symbol"});
    CHECK(imported->time_index() == std::optional<std::string>{"ts"});
    REQUIRE(imported->ordering().has_value());
    REQUIRE(imported->ordering()->size() == 2);
    CHECK((*imported->ordering())[0].name == "symbol");
    CHECK((*imported->ordering())[1].name == "ts");

    schema.release(&schema);
    array.release(&array);
}

TEST_CASE("Arrow C Data checks an ordering claim with NaN above every number",
          "[interop][arrow][properties]") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const auto accepts = [](ibex::Column<double> values, bool ascending) {
        ibex::runtime::Table source;
        source.add_column("x", std::move(values));
        source.set_properties(
            ibex::runtime::TableProperties::sorted_by({{.name = "x", .ascending = ascending}}));
        ArrowArray array{};
        ArrowSchema schema{};
        REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());
        const bool accepted = ibex::interop::import_table_from_arrow(array, schema).has_value();
        schema.release(&schema);
        array.release(&array);
        return accepted;
    };
    CHECK(accepts({0.0, 1.0, nan, nan}, true));
    CHECK(accepts({nan, 1.0, 0.0}, false));
    // Compared with `<` alone, neither neighbour of the NaN is out of order.
    CHECK_FALSE(accepts({1.0, nan, 0.0}, true));
    CHECK_FALSE(accepts({0.0, nan, 1.0}, false));
}

TEST_CASE("Arrow C Data round-trips why an ordering is believed", "[interop][arrow][properties]") {
    using ibex::runtime::OrderingBasis;
    for (const auto basis :
         {OrderingBasis::Stated, OrderingBasis::Shortened, OrderingBasis::Source}) {
        ibex::runtime::Table source;
        source.add_column("symbol", ibex::Column<std::int64_t>{1, 1, 2});
        source.set_properties(ibex::runtime::TableProperties::recovered(
            std::vector<ibex::ir::OrderKey>{{.name = "symbol", .ascending = true}}, std::nullopt,
            {}, basis));
        ArrowArray array{};
        ArrowSchema schema{};
        REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());
        const auto imported = ibex::interop::import_table_from_arrow(array, schema);
        REQUIRE(imported.has_value());
        CHECK(imported->properties().ordering_basis() == basis);
        CHECK(imported->ordering().has_value());
        schema.release(&schema);
        array.release(&array);
    }
}

TEST_CASE("Arrow C Data does not invent an order for a time index",
          "[interop][arrow][properties]") {
    for (const bool ascending : {true, false}) {
        ibex::runtime::Table source;
        source.add_column("ts",
                          ibex::Column<ibex::Timestamp>{ibex::Timestamp{1}, ibex::Timestamp{3},
                                                        ibex::Timestamp{ascending ? 3 : 2}});
        // Rows laid out by a key the table no longer has.
        source.set_properties(
            ibex::runtime::TableProperties::recovered(std::vector<ibex::ir::OrderKey>{}, "ts", {}));

        ArrowArray array{};
        ArrowSchema schema{};
        REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());
        const auto imported = ibex::interop::import_table_from_arrow(array, schema);
        REQUIRE(imported.has_value());
        CHECK(imported->time_index() == std::optional<std::string>{"ts"});
        REQUIRE(imported->ordering().has_value());
        CHECK(imported->ordering()->size() == (ascending ? 1U : 0U));

        schema.release(&schema);
        array.release(&array);
    }
}

// Export reaches for a column's raw buffer — `codes_buffer_data()` for a
// categorical, `words_data()` for a bool. Both used to answer from a member
// mirrored by every mutation; they now resolve the storage in use instead, and
// a column built in Ibex (never adopted from Arrow) is the case that mirror was
// hiding. Getting it wrong ships a stale or null pointer to the consumer, which
// is silent corruption rather than a crash — and nothing covered it.
TEST_CASE("Owned categorical and bool columns export their own buffers",
          "[interop][arrow][export]") {
    ibex::runtime::Table source;
    ibex::Column<ibex::Categorical> tags;
    tags.push_back("alpha");
    tags.push_back("beta");
    tags.push_back("alpha");
    source.add_column("tag", std::move(tags));
    source.add_column("flag", ibex::Column<bool>{true, false, true});

    ArrowArray array{};
    ArrowSchema schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());

    auto imported = ibex::interop::import_table_from_arrow(array, schema);
    REQUIRE(imported.has_value());

    const auto* tag = std::get_if<ibex::Column<ibex::Categorical>>(imported->find("tag"));
    REQUIRE(tag != nullptr);
    REQUIRE(tag->size() == 3);
    CHECK((*tag)[0] == "alpha");
    CHECK((*tag)[1] == "beta");
    CHECK((*tag)[2] == "alpha");

    const auto* flag = std::get_if<ibex::Column<bool>>(imported->find("flag"));
    REQUIRE(flag != nullptr);
    REQUIRE(flag->size() == 3);
    CHECK((*flag)[0]);
    CHECK_FALSE((*flag)[1]);
    CHECK((*flag)[2]);

    schema.release(&schema);
    array.release(&array);
}

TEST_CASE("A dictionary-encoded index is still a categorical", "[interop][arrow][int]") {
    // The regression guard for the fix above: "i" with dictionary storage must
    // keep going to the categorical importer, not be read as a plain int32.
    ibex::runtime::Table source;
    ibex::Column<ibex::Categorical> symbols;
    symbols.push_back("a");
    symbols.push_back("b");
    symbols.push_back("a");
    source.add_column("sym", std::move(symbols));

    ArrowArray array{};
    ArrowSchema schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(source, &array, &schema).has_value());
    REQUIRE(std::string(schema.children[0]->format) == "i");
    REQUIRE(schema.children[0]->dictionary != nullptr);

    auto imported = ibex::interop::import_table_from_arrow(array, schema);
    REQUIRE(imported.has_value());
    const auto* codes = std::get_if<ibex::Column<ibex::Categorical>>(imported->find("sym"));
    REQUIRE(codes != nullptr);
    CHECK((*codes)[0] == "a");
    CHECK((*codes)[1] == "b");

    schema.release(&schema);
    array.release(&array);
}

// ── The `ibex.*` metadata is a claim, and import is a trust boundary ──────
//
// Inside the process a claim is made by the operator that laid the rows out.
// Arriving through the C Data Interface it is just bytes, and both claims are
// load-bearing: a stated ordering lets `order` skip its work entirely, and a
// time index is what asof/window/resample navigate by. A wrong one does not
// degrade the answer, it changes it — so import checks rather than believes.
//
// `TableProperties::recovered` is what makes these testable: it is the one
// constructor that asserts nothing, so a deliberately false claim can be built
// and shipped through a real export.

namespace {

auto import_with_claim(ibex::runtime::Table table)
    -> std::expected<ibex::runtime::Table, std::string> {
    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(table, &array, &schema);
    REQUIRE(exported.has_value());
    auto imported = ibex::interop::import_table_from_arrow(array, schema);
    schema.release(&schema);
    array.release(&array);
    return imported;
}

}  // namespace

TEST_CASE("Arrow import rejects a time index that is not there", "[interop][arrow][claims]") {
    ibex::runtime::Table table;
    table.add_column("id", ibex::Column<std::int64_t>{1, 2});
    table.set_properties(ibex::runtime::TableProperties::recovered(std::nullopt, "nope", {}));

    auto imported = import_with_claim(std::move(table));
    REQUIRE_FALSE(imported.has_value());
    CHECK(imported.error().find("time_index") != std::string::npos);
}

TEST_CASE("Arrow import rejects a null in the time index", "[interop][arrow][claims]") {
    // The same rule as_timeframe enforces, at the other door into a TimeFrame.
    ibex::runtime::Table table;
    ibex::runtime::ValidityBitmap tv(2, true);
    tv.set(1, false);
    table.add_column("ts", ibex::Column<ibex::Timestamp>{ibex::Timestamp{100}, ibex::Timestamp{0}},
                     tv);
    table.set_properties(ibex::runtime::TableProperties::recovered(std::nullopt, "ts", {}));

    auto imported = import_with_claim(std::move(table));
    REQUIRE_FALSE(imported.has_value());
    CHECK(imported.error().find("null at row 1") != std::string::npos);
}

TEST_CASE("Arrow import rejects an ordering the rows do not have", "[interop][arrow][claims]") {
    ibex::runtime::Table table;
    table.add_column("k", ibex::Column<std::int64_t>{3, 1, 2});
    table.set_properties(ibex::runtime::TableProperties::recovered(
        std::vector<ibex::ir::OrderKey>{{.name = "k", .ascending = true}}, std::nullopt, {}));

    auto imported = import_with_claim(std::move(table));
    REQUIRE_FALSE(imported.has_value());
    CHECK(imported.error().find("ordering") != std::string::npos);
}

TEST_CASE("Arrow import accepts an ordering the rows do have", "[interop][arrow][claims]") {
    // Including the multi-key case, where the second key only decides the pairs
    // the first leaves tied.
    ibex::runtime::Table table;
    table.add_column("a", ibex::Column<std::int64_t>{1, 1, 2});
    table.add_column("b", ibex::Column<std::int64_t>{9, 4, 7});
    table.set_properties(ibex::runtime::TableProperties::recovered(
        std::vector<ibex::ir::OrderKey>{{.name = "a", .ascending = true},
                                        {.name = "b", .ascending = false}},
        std::nullopt, {}));

    auto imported = import_with_claim(std::move(table));
    REQUIRE(imported.has_value());
    REQUIRE(imported->ordering().has_value());
    CHECK((*imported->ordering())[0].name == "a");
}

TEST_CASE("Arrow import puts nulls last when checking a claimed ordering",
          "[interop][arrow][claims]") {
    // A null sorts last whichever way the values run, so a trailing null keeps
    // the claim and a leading one breaks it — even though the null's cell holds
    // the zero that would look perfectly ascending.
    auto build = [](bool null_first) {
        ibex::runtime::Table table;
        ibex::runtime::ValidityBitmap kv(2, true);
        kv.set(null_first ? 0 : 1, false);
        table.add_column("k", ibex::Column<std::int64_t>{0, 0}, kv);
        table.set_properties(ibex::runtime::TableProperties::recovered(
            std::vector<ibex::ir::OrderKey>{{.name = "k", .ascending = true}}, std::nullopt, {}));
        return table;
    };
    CHECK(import_with_claim(build(false)).has_value());
    CHECK_FALSE(import_with_claim(build(true)).has_value());
}

TEST_CASE("Arrow import puts nulls first for a nulls-first ordering claim",
          "[interop][arrow][claims]") {
    // The twin of the test above: under `desc_nulls_first` a leading null keeps
    // the claim and a trailing one breaks it, and the metadata says which.
    auto build = [](bool null_first) {
        ibex::runtime::Table table;
        ibex::runtime::ValidityBitmap kv(3, true);
        kv.set(null_first ? 0 : 2, false);
        table.add_column("k", ibex::Column<std::int64_t>{5, 3, 0}, kv);
        table.set_properties(ibex::runtime::TableProperties::recovered(
            std::vector<ibex::ir::OrderKey>{{.name = "k", .ascending = false, .nulls_first = true}},
            std::nullopt, {}));
        return table;
    };
    auto kept = import_with_claim(build(true));
    REQUIRE(kept.has_value());
    REQUIRE(kept->ordering().has_value());
    CHECK((*kept->ordering())[0].nulls_first);
    CHECK_FALSE((*kept->ordering())[0].ascending);
    CHECK_FALSE(import_with_claim(build(false)).has_value());
}

// ── Schema-only import ──────────────────────────────────────────────────────
//
// A stream can report a schema and then end without a single batch (an empty
// SQL result). The table built from the schema alone must have the columns a
// non-empty import would have had, type for type.

TEST_CASE("Arrow C Data builds an empty table from a schema alone", "[interop][arrow][empty]") {
    ibex::runtime::Table table;
    table.add_column("id", ibex::Column<std::int64_t>{10, 20});
    table.add_column("px", ibex::Column<double>{1.5, 2.5});
    table.add_column("name", ibex::Column<std::string>{"a", ""},
                     ibex::runtime::ValidityBitmap{true, false});
    table.add_column("flag", ibex::Column<bool>{true, false});
    table.add_column("day", ibex::Column<ibex::Date>{{ibex::Date{1}, ibex::Date{2}}});
    table.add_column("ts", ibex::Column<ibex::Timestamp>{{ibex::Timestamp{1}, ibex::Timestamp{2}}});
    ibex::Column<ibex::Categorical> symbols;
    symbols.push_back("AAPL");
    symbols.push_back("MSFT");
    table.add_column("symbol", std::move(symbols));
    const ibex::DecimalType amount_type{.precision = 12, .scale = 3};
    auto amounts = ibex::runtime::make_decimal_column(amount_type);
    amounts.push_back(ibex::Decimal{1234});
    amounts.push_back(ibex::Decimal{-5});
    table.add_column("amount", std::move(amounts));

    ArrowArray array{};
    ArrowSchema schema{};
    REQUIRE(ibex::interop::export_table_to_arrow(table, &array, &schema).has_value());

    auto empty = ibex::interop::empty_table_from_arrow_schema(schema);
    INFO((empty.has_value() ? std::string{} : empty.error()));
    REQUIRE(empty.has_value());
    CHECK(empty->rows() == 0);
    REQUIRE(empty->columns.size() == table.columns.size());
    for (std::size_t i = 0; i < table.columns.size(); ++i) {
        INFO(table.columns[i].name);
        CHECK(empty->columns[i].name == table.columns[i].name);
        CHECK(empty->columns[i].column->index() == table.columns[i].column->index());
    }
    const auto* imported_amounts = std::get_if<ibex::Column<ibex::Decimal>>(empty->find("amount"));
    REQUIRE(imported_amounts != nullptr);
    const auto imported_type = ibex::runtime::decimal_type_of(*imported_amounts);
    CHECK(imported_type.precision == 12);
    CHECK(imported_type.scale == 3);

    schema.release(&schema);
    array.release(&array);
}

TEST_CASE("Arrow C Data schema-only import refuses what a batch import refuses",
          "[interop][arrow][empty]") {
    const auto release_schema = [](ArrowSchema* self) { self->release = nullptr; };
    ArrowSchema blob{};
    blob.format = "z";  // binary: not an Ibex column type
    blob.name = "blob";
    blob.release = release_schema;
    std::array<ArrowSchema*, 1> children{&blob};
    ArrowSchema root{};
    root.format = "+s";
    root.name = "";
    root.n_children = 1;
    root.children = children.data();
    root.release = release_schema;

    auto empty = ibex::interop::empty_table_from_arrow_schema(root);
    REQUIRE_FALSE(empty.has_value());
    CHECK(empty.error().find("column `blob`: Arrow binary has no Ibex column type") !=
          std::string::npos);
}

TEST_CASE("Arrow C Data schema-only import of a column-less struct is empty",
          "[interop][arrow][empty]") {
    const auto release_schema = [](ArrowSchema* self) { self->release = nullptr; };
    ArrowSchema root{};
    root.format = "+s";
    root.name = "";
    root.release = release_schema;

    auto empty = ibex::interop::empty_table_from_arrow_schema(root);
    REQUIRE(empty.has_value());
    CHECK(empty->columns.empty());
}

namespace {
struct Int32Release {
    std::shared_ptr<ForeignIntColumn<std::int32_t>> source;
    std::shared_ptr<int> releases;
};
void release_int32_source(ArrowArray* array) {
    auto* state = static_cast<Int32Release*>(array->private_data);
    ++*state->releases;
    array->release = nullptr;
    delete state;
}
}  // namespace

TEST_CASE("Arrow Int32 adoption retains sliced physical values and validity",
          "[interop][arrow][int][ingestion]") {
    auto source = std::make_shared<ForeignIntColumn<std::int32_t>>(
        std::initializer_list<std::int32_t>{99, INT32_MIN, 77, INT32_MAX, 99}, "i");
    const std::uint8_t bits = 0x0a;  // positions 1 and 3 valid, position 2 null
    source->child_buffers[0] = &bits;
    source->child.offset = 1;
    source->child.length = source->array.length = 3;
    source->child.null_count = 1;
    auto releases = std::make_shared<int>(0);
    source->array.release = release_int32_source;
    source->array.private_data = new Int32Release{source, releases};
    const auto* original = source->values.data() + 1;
    auto imported = ibex::interop::adopt_table_from_arrow(&source->array, source->schema);
    REQUIRE(imported.has_value());
    REQUIRE(source->array.release == nullptr);
    source.reset();
    REQUIRE(*releases == 0);
    auto* entry = imported->find_entry("n");
    REQUIRE(entry != nullptr);
    auto& values = std::get<ibex::Column<std::int64_t>>(*entry->column);
    REQUIRE(values.is_compact_int32());
    REQUIRE(values.compact_int32_data() == original);
    REQUIRE(values.compact_int32_data()[0] == INT32_MIN);
    REQUIRE(values.compact_int32_data()[2] == INT32_MAX);
    REQUIRE(entry->validity.has_value());
    REQUIRE((*entry->validity)[0]);
    REQUIRE_FALSE((*entry->validity)[1]);
    REQUIRE((*entry->validity)[2]);
    // A wider write detaches from foreign storage without truncation.
    values[0] = INT64_C(4000000000);
    REQUIRE(std::as_const(values)[0] == INT64_C(4000000000));
    REQUIRE(original[0] == INT32_MIN);  // validity still retains the producer
    imported = std::unexpected("released");
    REQUIRE(*releases == 1);
}

TEST_CASE("Arrow borrowed Int32 import copies slices and unsigned values stay wide",
          "[interop][arrow][int][ingestion]") {
    ForeignIntColumn<std::int32_t> source({99, INT32_MIN, INT32_MAX}, "i");
    source.child.offset = 1;
    source.child.length = source.array.length = 2;
    auto imported = ibex::interop::import_table_from_arrow(source.array, source.schema);
    REQUIRE(imported.has_value());
    const auto& values = std::get<ibex::Column<std::int64_t>>(*imported->find("n"));
    REQUIRE(values.is_compact_int32());
    REQUIRE(values.compact_int32_data() != source.values.data() + 1);
    source.values[1] = 0;
    REQUIRE(values.compact_int32_data()[0] == INT32_MIN);
    ForeignIntColumn<std::uint32_t> unsigned_source({UINT32_MAX}, "I");
    auto unsigned_result =
        ibex::interop::import_table_from_arrow(unsigned_source.array, unsigned_source.schema);
    REQUIRE(unsigned_result.has_value());
    const auto& unsigned_values = std::get<ibex::Column<std::int64_t>>(*unsigned_result->find("n"));
    REQUIRE_FALSE(unsigned_values.is_compact_int32());
    REQUIRE(unsigned_values[0] == INT64_C(4294967295));
}

TEST_CASE("Arrow exports compact integers without a wide buffer",
          "[interop][arrow][compact-int32][no-cache]") {
    auto table = std::make_shared<ibex::runtime::Table>();
    auto column = ibex::Column<std::int64_t>::from_compact_int32({INT32_MIN, 0, INT32_MAX});
    const auto* original = column.compact_int32_data();
    auto bitmap_owner =
        std::make_shared<std::array<std::uint8_t, 1>>(std::array<std::uint8_t, 1>{0x0a});
    auto validity =
        ibex::runtime::ValidityBitmap::from_external(bitmap_owner, bitmap_owner->data(), 1, 3);
    table->add_column("v", std::move(column), std::move(validity));
    ArrowArray array{};
    ArrowSchema schema{};
    auto exported = ibex::interop::export_table_to_arrow(
        std::shared_ptr<const ibex::runtime::Table>(table), &array, &schema);
    REQUIRE(exported.has_value());
    CHECK(std::string(schema.children[0]->format) == "i");
    REQUIRE(array.children[0]->offset == 0);
    REQUIRE(array.children[0]->buffers[1] == original);
    REQUIRE(array.children[0]->null_count == 1);
    const auto* bits = static_cast<const std::uint8_t*>(array.children[0]->buffers[0]);
    REQUIRE((bits[0] & 7) == 5);
    table.reset();
    bitmap_owner.reset();
    const auto* values = static_cast<const std::int32_t*>(array.children[0]->buffers[1]);
    CHECK(values[0] == INT32_MIN);
    CHECK(values[2] == INT32_MAX);
    ibex::interop::release_arrow_array(&array);
    ibex::interop::release_arrow_schema(&schema);
}
