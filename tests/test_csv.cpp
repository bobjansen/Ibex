// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/runtime/compression.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <cstddef>
#include <cstdint>
#include <csv.hpp>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <ios>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace {

auto write_text_file(const std::filesystem::path& path, const char* content) {
    std::ofstream out(path);
    out << content;
}

auto tmp(const char* name) -> std::filesystem::path {
    return std::filesystem::temp_directory_path() / name;
}

auto get_string_at(const ibex::runtime::Table& table, const char* name, std::size_t row)
    -> std::string {
    if (const auto* col = std::get_if<ibex::Column<std::string>>(table.find(name))) {
        return std::string((*col)[row]);
    }
    if (const auto* col = std::get_if<ibex::Column<ibex::Categorical>>(table.find(name))) {
        return std::string((*col)[row]);
    }
    return {};
}

auto is_null_at(const ibex::runtime::Table& table, const char* name, std::size_t row) -> bool {
    const auto* entry = table.find_entry(name);
    REQUIRE(entry != nullptr);
    return ibex::runtime::is_null(*entry, row);
}

}  // namespace

TEST_CASE("Read simple CSV - int and string columns") {
    auto path = tmp("ibex_test_simple.csv");
    write_text_file(path, "price,symbol\n10,A\n20,B\n30,A\n");

    auto table = ibex::ext::csv::read(path.string());
    const auto* prices = std::get_if<ibex::Column<std::int64_t>>(table.find("price"));
    REQUIRE(prices != nullptr);
    REQUIRE(prices->size() == 3);
    REQUIRE((*prices)[0] == 10);
    REQUIRE((*prices)[1] == 20);
    REQUIRE((*prices)[2] == 30);
    REQUIRE(get_string_at(table, "symbol", 0) == "A");
    REQUIRE(get_string_at(table, "symbol", 1) == "B");
    REQUIRE(get_string_at(table, "symbol", 2) == "A");
}

TEST_CASE("Read CSV - categorical promotion preserves single code per distinct value",
          "[csv][categorical]") {
    // Reproduces a bug where the categorical-inference path stored
    // `std::string_view` keys in its dedup map, with the views pointing into
    // `dict.back()`. As `dict` grew it could reallocate, invalidating every
    // existing key view; subsequent rows that should have hashed to an
    // existing entry instead created fresh dictionary entries with new codes.
    // Symptom downstream: `select { ... } by symbol` returned more groups than
    // distinct symbols. This test guards a many-distinct-key CSV that's small
    // enough to stay under the 10% categorical-promotion ratio.
    auto path = tmp("ibex_test_categorical_dedup.csv");
    constexpr std::size_t kSymbols = 252;
    constexpr std::size_t kRepeats = 200;
    {
        std::ofstream out(path);
        out << "symbol,price\n";
        std::uint64_t lcg = 0x9E3779B97F4A7C15ULL;
        for (std::size_t i = 0; i < kSymbols * kRepeats; ++i) {
            lcg = (lcg * 6364136223846793005ULL) + 1442695040888963407ULL;
            const std::size_t s = static_cast<std::size_t>(lcg >> 32) % kSymbols;
            char sym[4] = {
                static_cast<char>('A' + ((s / (26 * 26)) % 26)),
                static_cast<char>('A' + ((s / 26) % 26)),
                static_cast<char>('A' + (s % 26)),
                '\0',
            };
            out << sym << "," << s << "\n";
        }
    }

    auto table = ibex::ext::csv::read(path.string());
    const auto* sym_col = std::get_if<ibex::Column<ibex::Categorical>>(table.find("symbol"));
    REQUIRE(sym_col != nullptr);
    REQUIRE(sym_col->size() == kSymbols * kRepeats);

    // The dictionary must contain exactly the kSymbols distinct values; if the
    // bug is present the dictionary swells past kSymbols because re-encountered
    // values get fresh codes after each `dict` reallocation.
    REQUIRE(sym_col->dictionary().size() == kSymbols);

    // Every code must round-trip through the dictionary back to the same
    // 3-character symbol that was written for that row.
    std::uint64_t lcg = 0x9E3779B97F4A7C15ULL;
    for (std::size_t i = 0; i < kSymbols * kRepeats; ++i) {
        lcg = (lcg * 6364136223846793005ULL) + 1442695040888963407ULL;
        const std::size_t s = static_cast<std::size_t>(lcg >> 32) % kSymbols;
        const std::string expected = {
            static_cast<char>('A' + ((s / (26 * 26)) % 26)),
            static_cast<char>('A' + ((s / 26) % 26)),
            static_cast<char>('A' + (s % 26)),
        };
        REQUIRE((*sym_col)[i] == expected);
    }
}

TEST_CASE("Read CSV - schema-hinted categorical preserves single code per distinct value",
          "[csv][categorical][schema]") {
    auto path = tmp("ibex_test_categorical_schema.csv");
    constexpr std::size_t kSymbols = 252;
    constexpr std::size_t kRepeats = 200;
    {
        std::ofstream out(path);
        out << "symbol,price\n";
        std::uint64_t lcg = 0x9E3779B97F4A7C15ULL;
        for (std::size_t i = 0; i < kSymbols * kRepeats; ++i) {
            lcg = (lcg * 6364136223846793005ULL) + 1442695040888963407ULL;
            const std::size_t s = static_cast<std::size_t>(lcg >> 32) % kSymbols;
            char sym[4] = {
                static_cast<char>('A' + ((s / (26 * 26)) % 26)),
                static_cast<char>('A' + ((s / 26) % 26)),
                static_cast<char>('A' + (s % 26)),
                '\0',
            };
            out << sym << "," << s << "\n";
        }
    }

    auto table = ibex::ext::csv::read(path.string(), /*nulls=*/ibex::Column<std::string>{},
                                      /*delimiter=*/",",
                                      /*has_header=*/true, /*schema=*/"symbol:cat,price:int");
    const auto* sym_col = std::get_if<ibex::Column<ibex::Categorical>>(table.find("symbol"));
    REQUIRE(sym_col != nullptr);
    REQUIRE(sym_col->size() == kSymbols * kRepeats);
    REQUIRE(sym_col->dictionary().size() == kSymbols);
}

TEST_CASE("Read CSV - float64 column detection") {
    auto path = tmp("ibex_test_float.csv");
    write_text_file(path, "price,qty\n1.5,10\n2.25,20\n0.5,5\n");

    auto table = ibex::ext::csv::read(path.string());
    const auto* prices = std::get_if<ibex::Column<double>>(table.find("price"));
    const auto* qtys = std::get_if<ibex::Column<std::int64_t>>(table.find("qty"));
    REQUIRE(prices != nullptr);
    REQUIRE(qtys != nullptr);
    REQUIRE(prices->size() == 3);
    REQUIRE((*prices)[0] == Catch::Approx(1.5));
    REQUIRE((*prices)[1] == Catch::Approx(2.25));
    REQUIRE((*prices)[2] == Catch::Approx(0.5));
    REQUIRE((*qtys)[0] == 10);
}

TEST_CASE("Read CSV - large int64 values") {
    auto path = tmp("ibex_test_int64.csv");
    // Value exceeds int32 range
    write_text_file(path, "ts\n9999999999\n1000000000\n");

    auto table = ibex::ext::csv::read(path.string());
    const auto* ts = std::get_if<ibex::Column<std::int64_t>>(table.find("ts"));
    REQUIRE(ts != nullptr);
    REQUIRE((*ts)[0] == 9999999999LL);
    REQUIRE((*ts)[1] == 1000000000LL);
}

TEST_CASE("Read CSV - single column") {
    auto path = tmp("ibex_test_single.csv");
    write_text_file(path, "value\n1\n2\n3\n");

    auto table = ibex::ext::csv::read(path.string());
    REQUIRE(table.rows() == 3);
    const auto* col = std::get_if<ibex::Column<std::int64_t>>(table.find("value"));
    REQUIRE(col != nullptr);
    REQUIRE((*col)[0] == 1);
    REQUIRE((*col)[2] == 3);
}

TEST_CASE("Read CSV - mixed numeric/non-numeric falls back to string") {
    auto path = tmp("ibex_test_mixed.csv");
    // "price" column has a non-numeric value -> whole column must become string
    write_text_file(path, "price\n10\n20\nN/A\n30\n");

    auto table = ibex::ext::csv::read(path.string());
    REQUIRE(table.rows() == 4);
    REQUIRE(get_string_at(table, "price", 0) == "10");
    REQUIRE(get_string_at(table, "price", 2) == "N/A");
}

TEST_CASE("Read CSV - bare empty field in numeric column infers as null, not string") {
    auto path = tmp("ibex_test_empty_numeric.csv");
    // No null spec passed: an empty cell in an otherwise-double column must
    // still infer as Float64 with a null, not demote the column to String.
    // A second, always-populated column keeps the middle row from being a
    // blank line (which the parser treats as a row separator, not a row of
    // empty fields).
    write_text_file(path, "price,tag\n1.5,a\n,b\n2.5,c\n");

    auto table = ibex::ext::csv::read(path.string());
    REQUIRE(table.rows() == 3);
    const auto* prices = std::get_if<ibex::Column<double>>(table.find("price"));
    REQUIRE(prices != nullptr);
    REQUIRE((*prices)[0] == Catch::Approx(1.5));
    REQUIRE_FALSE(is_null_at(table, "price", 0));
    REQUIRE(is_null_at(table, "price", 1));
    REQUIRE_FALSE(is_null_at(table, "price", 2));
    REQUIRE((*prices)[2] == Catch::Approx(2.5));
}

TEST_CASE("Read CSV - bare empty field in int column infers as nullable Int64") {
    auto path = tmp("ibex_test_empty_int.csv");
    write_text_file(path, "qty,tag\n10,a\n,b\n30,c\n");

    auto table = ibex::ext::csv::read(path.string());
    REQUIRE(table.rows() == 3);
    const auto* qtys = std::get_if<ibex::Column<std::int64_t>>(table.find("qty"));
    REQUIRE(qtys != nullptr);
    REQUIRE((*qtys)[0] == 10);
    REQUIRE(is_null_at(table, "qty", 1));
    REQUIRE((*qtys)[2] == 30);
}

TEST_CASE("Read CSV - column of only empty fields still falls back to string") {
    auto path = tmp("ibex_test_all_empty.csv");
    write_text_file(path, "a,tag\n,x\n,y\n");

    auto table = ibex::ext::csv::read(path.string());
    REQUIRE(table.rows() == 2);
    REQUIRE(get_string_at(table, "a", 0) == "");
    REQUIRE(get_string_at(table, "a", 1) == "");
}

TEST_CASE("Read CSV - single data row") {
    auto path = tmp("ibex_test_onerow.csv");
    write_text_file(path, "a,b\n42,hello\n");

    auto table = ibex::ext::csv::read(path.string());
    REQUIRE(table.rows() == 1);
    const auto* a = std::get_if<ibex::Column<std::int64_t>>(table.find("a"));
    REQUIRE(a != nullptr);
    REQUIRE((*a)[0] == 42);
    REQUIRE(get_string_at(table, "b", 0) == "hello");
}

TEST_CASE("Read CSV - trailing comma produces empty last field") {
    auto path = tmp("ibex_test_trailing.csv");
    write_text_file(path, "a,b,c\n1,2,\n3,4,\n");

    auto table = ibex::ext::csv::read(path.string());
    REQUIRE(table.rows() == 2);
    REQUIRE(get_string_at(table, "c", 0) == "");
    REQUIRE(get_string_at(table, "c", 1) == "");
}

TEST_CASE("Read CSV - RFC 4180 quoted fields with embedded commas") {
    auto path = tmp("ibex_test_quoted.csv");
    // "name" column has commas inside quotes - old parser would split incorrectly
    write_text_file(path, "id,name,score\n1,\"Smith, John\",95\n2,\"Doe, Jane\",87\n");

    auto table = ibex::ext::csv::read(path.string());
    REQUIRE(table.rows() == 2);
    const auto* ids = std::get_if<ibex::Column<std::int64_t>>(table.find("id"));
    const auto* scores = std::get_if<ibex::Column<std::int64_t>>(table.find("score"));
    REQUIRE(ids != nullptr);
    REQUIRE(scores != nullptr);
    REQUIRE(get_string_at(table, "name", 0) == "Smith, John");
    REQUIRE(get_string_at(table, "name", 1) == "Doe, Jane");
    REQUIRE((*ids)[0] == 1);
    REQUIRE((*scores)[0] == 95);
}

TEST_CASE("Read CSV - RFC 4180 escaped quotes inside quoted field") {
    auto path = tmp("ibex_test_escaped_quotes.csv");
    // "" inside a quoted field represents a literal quote character
    write_text_file(path, "msg\n\"say \"\"hello\"\"\"\n\"world\"\n");

    auto table = ibex::ext::csv::read(path.string());
    REQUIRE(table.rows() == 2);
    REQUIRE(get_string_at(table, "msg", 0) == "say \"hello\"");
    REQUIRE(get_string_at(table, "msg", 1) == "world");
}

// Each `nulls` element is one field value, matched exactly: a comma is part of
// the value (the old comma-separated spec could not say this), spaces are not
// trimmed, case matters, duplicates are harmless, and "" means an empty field
// just as "<empty>" does.
TEST_CASE("Read CSV - nulls list elements match exactly", "[csv]") {
    auto path = tmp("ibex_test_nulls_exact.csv");
    write_text_file(path, "k,note\n1,\"a,b\"\n2,\" a,b\"\n3,NA\n4,na\n5,\n6,keep\n");

    const auto null_rows = [&](const ibex::Column<std::string>& nulls) {
        const auto table = ibex::ext::csv::read(path.string(), nulls);
        REQUIRE(table.rows() == 6);
        std::string out;
        for (std::size_t row = 0; row < 6; ++row) {
            out += is_null_at(table, "note", row) ? '1' : '0';
        }
        return out;
    };
    CHECK(null_rows({"a,b"}) == "100000");
    CHECK(null_rows({" a,b"}) == "010000");
    CHECK(null_rows({"NA", "NA"}) == "001000");
    CHECK(null_rows({"<empty>"}) == "000010");
    CHECK(null_rows({""}) == "000010");
    CHECK(null_rows({}) == "000000");
}

TEST_CASE("Read CSV - nullable parsing via a nulls list") {
    auto path = tmp("ibex_test_nullable_parse.csv");
    write_text_file(path, "price,qty,note\n10,1,ok\n,2,NA\n30,NA,\n");

    auto table = ibex::ext::csv::read(path.string(), ibex::Column<std::string>{"<empty>", "NA"});
    REQUIRE(table.rows() == 3);

    const auto* prices = std::get_if<ibex::Column<std::int64_t>>(table.find("price"));
    const auto* qtys = std::get_if<ibex::Column<std::int64_t>>(table.find("qty"));
    const auto* notes = std::get_if<ibex::Column<std::string>>(table.find("note"));
    REQUIRE(prices != nullptr);
    REQUIRE(qtys != nullptr);
    REQUIRE(notes != nullptr);

    REQUIRE((*prices)[0] == 10);
    REQUIRE((*prices)[1] == 0);  // null payload
    REQUIRE((*prices)[2] == 30);
    REQUIRE_FALSE(is_null_at(table, "price", 0));
    REQUIRE(is_null_at(table, "price", 1));
    REQUIRE_FALSE(is_null_at(table, "price", 2));

    REQUIRE((*qtys)[0] == 1);
    REQUIRE((*qtys)[1] == 2);
    REQUIRE((*qtys)[2] == 0);  // null payload
    REQUIRE_FALSE(is_null_at(table, "qty", 0));
    REQUIRE_FALSE(is_null_at(table, "qty", 1));
    REQUIRE(is_null_at(table, "qty", 2));

    REQUIRE((*notes)[0] == "ok");
    REQUIRE((*notes)[1] == "");  // null payload
    REQUIRE((*notes)[2] == "");  // null payload
    REQUIRE_FALSE(is_null_at(table, "note", 0));
    REQUIRE(is_null_at(table, "note", 1));
    REQUIRE(is_null_at(table, "note", 2));
}

TEST_CASE("Read CSV - custom delimiter preserves quoted commas and numeric inference") {
    auto path = tmp("ibex_test_semicolon.csv");
    write_text_file(path, "station;temp\n\"Washington, D.C.\";12.5\nAmsterdam;-1.0\n");

    auto table = ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ";");
    REQUIRE(table.rows() == 2);
    REQUIRE(get_string_at(table, "station", 0) == "Washington, D.C.");
    REQUIRE(get_string_at(table, "station", 1) == "Amsterdam");

    const auto* temp = std::get_if<ibex::Column<double>>(table.find("temp"));
    REQUIRE(temp != nullptr);
    REQUIRE((*temp)[0] == Catch::Approx(12.5));
    REQUIRE((*temp)[1] == Catch::Approx(-1.0));
}

TEST_CASE("Read CSV - no-header mode numbers columns and infers types") {
    auto path = tmp("ibex_test_no_header_semicolon.csv");
    write_text_file(path, "\"Washington, D.C.\";12.5\nAmsterdam;-1.0\n");

    auto table = ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ";", false);
    REQUIRE(table.rows() == 2);
    REQUIRE(get_string_at(table, "col1", 0) == "Washington, D.C.");
    REQUIRE(get_string_at(table, "col1", 1) == "Amsterdam");

    const auto* temp = std::get_if<ibex::Column<double>>(table.find("col2"));
    REQUIRE(temp != nullptr);
    REQUIRE((*temp)[0] == Catch::Approx(12.5));
    REQUIRE((*temp)[1] == Catch::Approx(-1.0));
}

TEST_CASE("Read CSV - schema hint forces categorical and double types") {
    auto path = tmp("ibex_test_schema_hint.csv");
    write_text_file(path, "Amsterdam;12.5\nBerlin;-1.0\nAmsterdam;3.25\n");

    auto table =
        ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ";", false, "cat,f64");
    REQUIRE(table.rows() == 3);
    const auto* stations = std::get_if<ibex::Column<ibex::Categorical>>(table.find("col1"));
    REQUIRE(stations != nullptr);
    REQUIRE(stations->size() == 3);
    REQUIRE(std::string((*stations)[0]) == "Amsterdam");
    REQUIRE(std::string((*stations)[2]) == "Amsterdam");

    const auto* temp = std::get_if<ibex::Column<double>>(table.find("col2"));
    REQUIRE(temp != nullptr);
    REQUIRE((*temp)[0] == Catch::Approx(12.5));
    REQUIRE((*temp)[1] == Catch::Approx(-1.0));
    REQUIRE((*temp)[2] == Catch::Approx(3.25));
}

TEST_CASE("Read CSV - schema hint named columns override inference") {
    auto path = tmp("ibex_test_schema_hint_named.csv");
    write_text_file(path, "id,code\n1,100\n2,200\n3,300\n");

    auto table =
        ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ",", true, "code:str");
    const auto* codes = std::get_if<ibex::Column<std::string>>(table.find("code"));
    REQUIRE(codes != nullptr);
    REQUIRE((*codes)[0] == "100");
    REQUIRE((*codes)[2] == "300");
    // id has no hint — falls through to inference and becomes int64.
    const auto* ids = std::get_if<ibex::Column<std::int64_t>>(table.find("id"));
    REQUIRE(ids != nullptr);
    REQUIRE((*ids)[1] == 2);
}

TEST_CASE("Read CSV - schema hint parse failure throws") {
    auto path = tmp("ibex_test_schema_hint_fail.csv");
    write_text_file(path, "x\nnot_a_number\n");

    REQUIRE_THROWS_AS(
        ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ",", true, "f64"),
        std::runtime_error);
}

TEST_CASE("Read CSV - schema hint 'date' parses YYYY-MM-DD into days-since-epoch") {
    auto path = tmp("ibex_test_schema_hint_date.csv");
    write_text_file(path, "id,d\n1,1970-01-01\n2,1996-03-13\n3,2026-07-12\n");

    auto table =
        ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ",", true, "d:date");
    const auto* dates = std::get_if<ibex::Column<ibex::Date>>(table.find("d"));
    REQUIRE(dates != nullptr);
    REQUIRE((*dates)[0].days == 0);
    REQUIRE((*dates)[1].days == 9568);   // matches parser.cpp's date"1996-03-13" literal
    REQUIRE((*dates)[2].days == 20646);  // matches parser.cpp's date"2026-07-12" literal
}

TEST_CASE("Read CSV - schema hint 'timestamp' parses instants") {
    const auto parsed = [](std::string_view text) -> std::optional<std::int64_t> {
        std::int64_t nanos{};
        return ibex::csv::detail::CsvTimestampParser{}.parse(text, nanos) ? std::optional{nanos}
                                                                          : std::nullopt;
    };
    constexpr std::int64_t kSecond = 1'000'000'000;
    constexpr std::int64_t kNoon = 1'767'614'400 * kSecond;  // 2026-01-05T12:00:00Z
    CHECK(parsed("1970-01-01 00:00:00") == 0);
    CHECK(parsed("2026-01-05 12:00:00") == kNoon);
    CHECK(parsed("2026-01-05T12:00:00Z") == kNoon);
    CHECK(parsed("2026-01-05 12:00") == kNoon);
    CHECK(parsed("2026-01-05T12:00Z") == kNoon);
    CHECK(parsed("2026-01-05") == kNoon - (43'200 * kSecond));
    CHECK(parsed("2026-01-05 12:00:00.5") == kNoon + 500'000'000);
    CHECK(parsed("2026-01-05 12:00:00.000000001Z") == kNoon + 1);
    CHECK(parsed("2026-01-05 12:00:00.123456789") == kNoon + 123'456'789);
    CHECK(parsed("1969-12-31 23:59:59.25") == -750'000'000);
    CHECK(parsed("2026-01-05T13:00:00+01:00") == kNoon);
    CHECK(parsed("2026-01-05T06:30:00-0530") == kNoon);
    CHECK(parsed("2026-01-05T11:00:00-01") == kNoon);
    CHECK(parsed("2026-01-05T17:30:00.5+05:30") == kNoon + 500'000'000);
    for (const char* bad : {"",
                            "2026-01-05 ",
                            "2026-01-05T",
                            "2026-01-05 12",
                            "2026-01-05 24:00:00",
                            "2026-01-05 12:60:00",
                            "2026-01-05 12:00:60",
                            "2026-02-30 12:00:00",
                            "2026-01-05 12:00:00.",
                            "2026-01-05 12:00:00.1234567890",
                            "2026-01-05 12:00:00 Z",
                            "2026-01-05 12:00:00ZZ",
                            "2026-01-05 12:00:00+",
                            "2026-01-05 12:00:00+1",
                            "2026-01-05 12:00:00+01:",
                            "2026-01-05 12:00:00+01:0",
                            "2026-01-05 12:00:00+24:00",
                            "2026-01-05Z",
                            "2026-01-05 -1:00:00",
                            "2026/01/05 12:00:00",
                            "05-01-2026 12:00:00",
                            "1767614400",
                            "9999-12-31 00:00:00",
                            "1600-01-01 00:00:00"}) {
        INFO(bad);
        CHECK_FALSE(parsed(bad).has_value());
    }
}

TEST_CASE("Read CSV - schema hint 'timestamp(Zone)' reads local times") {
    using ibex::csv::detail::CsvTimestampParser;
    constexpr std::int64_t kHour = 3'600'000'000'000;
    constexpr std::int64_t kNoon = 1'767'614'400'000'000'000;  // 2026-01-05T12:00:00Z
    CsvTimestampParser new_york{ibex::intern_zone("America/New_York")};
    const auto parsed = [&](std::string_view text) -> std::optional<std::int64_t> {
        std::int64_t nanos{};
        return new_york.parse(text, nanos) ? std::optional{nanos} : std::nullopt;
    };
    CHECK(parsed("2026-01-05 07:00:00") == kNoon);
    CHECK(parsed("2026-01-05") == kNoon - (7 * kHour));
    // A time that says where it stands is not a local time.
    CHECK(parsed("2026-01-05 12:00:00Z") == kNoon);
    CHECK(parsed("2026-01-05T13:00:00+01:00") == kNoon);
    CHECK(parsed("2026-07-05 08:00:00.5") == kNoon + (181 * 24 * kHour) + 500'000'000);
    // 01:30 came twice on 1 November, and 02:30 not at all on 8 March.
    CHECK(parsed("2026-11-01 01:30:00") == kNoon + (((299 * 24) + 17) * kHour) + (kHour / 2));
    CHECK_FALSE(parsed("2026-03-08 02:30:00").has_value());
    CHECK(parsed("2026-03-08 03:00:00") == kNoon + (((61 * 24) + 19) * kHour));
    CHECK_FALSE(parsed("2262-04-10 00:00:00").has_value());
    CHECK_FALSE(parsed("noon").has_value());

    // Havana skipped the midnight of 8 March, and that day began at 01:00.
    std::int64_t nanos{};
    CsvTimestampParser havana{ibex::intern_zone("America/Havana")};
    CHECK(havana.parse("2026-03-08", nanos));
    CHECK(nanos == kNoon + (((61 * 24) + 17) * kHour));
    CHECK_FALSE(havana.parse("2026-03-08 00:00:00", nanos));
}

TEST_CASE("Read CSV - schema type 'timestamp(Zone)' names a known zone") {
    using ibex::csv::detail::csv_parse_schema;
    const auto hint = csv_parse_schema("a:int, t:timestamp( America/New_York ),u:timestamp(UTC)");
    REQUIRE(hint.entries.size() == 3);
    CHECK(hint.entries[1].meta.zone == ibex::intern_zone("America/New_York"));
    CHECK_FALSE(hint.entries[2].meta.zone.has_value());
    CHECK_THROWS_WITH(csv_parse_schema("t:timestamp(Mars/Olympus)"),
                      "csv::read: unknown time zone 'Mars/Olympus' in schema type "
                      "'timestamp(Mars/Olympus)'");
    CHECK_THROWS(csv_parse_schema("t:timestamp()"));
    CHECK_THROWS(csv_parse_schema("t:timestamp(UTC"));

    const auto path = tmp("ibex_test_schema_zone_skipped.csv");
    write_text_file(path, "t\n2026-03-08 01:30:00\n2026-03-08 02:30:00\n");
    CHECK_THROWS_WITH(ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ",", true,
                                           "timestamp(America/New_York)"),
                      "csv::read: column 't' row 1: '2026-03-08 02:30:00' does not exist in time "
                      "zone America/New_York (the clocks skipped it)");
}

TEST_CASE("Read CSV - schema hint 'timestamp' with nulls and in chunks") {
    const auto path = tmp("ibex_test_schema_hint_timestamp.csv");
    write_text_file(path, "t,x\n1970-01-01 00:00:01,1\nNA,2\n");
    const auto table = ibex::ext::csv::read(path.string(), ibex::Column<std::string>{"NA"}, ",",
                                            true, "t:timestamp,x:int");
    const auto* entry = table.find_entry("t");
    REQUIRE(entry != nullptr);
    const auto* stamps = std::get_if<ibex::Column<ibex::Timestamp>>(entry->column.get());
    REQUIRE(stamps != nullptr);
    CHECK((*stamps)[0].nanos == 1'000'000'000);
    CHECK_FALSE(ibex::runtime::is_null(*entry, 0));
    CHECK(ibex::runtime::is_null(*entry, 1));
    CHECK_THROWS_WITH(
        ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ",", true, "t:timestamp"),
        "csv::read: column 't' row 1 failed to parse as timestamp (expected YYYY-MM-DD HH:MM:SS)");

    // The zone reaches the column with nulls, without them, and in chunks.
    const auto new_york = ibex::intern_zone("America/New_York");
    const auto check_zoned = [&](const ibex::runtime::ColumnValue& column, std::int64_t nanos) {
        const auto& values = std::get<ibex::Column<ibex::Timestamp>>(column);
        CHECK(values.meta().zone == new_york);
        CHECK(values[0].nanos == nanos);
    };
    constexpr std::int64_t kLocal = ((5 * 3600) + 1) * 1'000'000'000LL;
    check_zoned(*ibex::ext::csv::read(path.string(), ibex::Column<std::string>{"NA"}, ",", true,
                                      "t:timestamp(America/New_York),x:int")
                     .find("t"),
                kLocal);
    write_text_file(path, "1970-01-01 00:00:01\n1970-01-01 00:00:02\n");
    check_zoned(*ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ",", false,
                                      "timestamp(America/New_York)")
                     .find("col1"),
                kLocal);
    ibex::csv::detail::ChunkedCsvSourceOperator zoned(
        path.string(), {"t"}, {ibex::csv::detail::CsvColumnKind::Timestamp}, ',', 1,
        {ibex::ColumnMeta{.zone = new_york, .decimal = std::nullopt}});
    const auto zoned_chunk = zoned.next();
    REQUIRE(zoned_chunk.has_value());
    REQUIRE(zoned_chunk->has_value());
    check_zoned(*(**zoned_chunk).columns[0].column, kLocal);

    ibex::csv::detail::ChunkedCsvSourceOperator op(
        path.string(), {"t"}, {ibex::csv::detail::CsvColumnKind::Timestamp}, ',', 1);
    for (const std::int64_t second : {1, 2}) {
        const auto chunk = op.next();
        REQUIRE(chunk.has_value());
        REQUIRE(chunk->has_value());
        const auto* column =
            std::get_if<ibex::Column<ibex::Timestamp>>((**chunk).columns[0].column.get());
        REQUIRE(column != nullptr);
        CHECK((*column)[0].nanos == second * 1'000'000'000);
    }
}

TEST_CASE("Read CSV - schema hint 'date' parse failure throws") {
    auto path = tmp("ibex_test_schema_hint_date_fail.csv");
    write_text_file(path, "d\nnot-a-date\n");

    REQUIRE_THROWS_AS(
        ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ",", true, "date"),
        std::runtime_error);
}

TEST_CASE(
    "ChunkedCsvSourceOperator - pipe-delimited, no-header, trailing-delimiter rows with a "
    "date column (matches TPC-H dbgen .tbl layout)") {
    auto path = tmp("ibex_test_chunked_tbl.csv");
    // dbgen emits a trailing '|' on every row; the last field is therefore empty.
    write_text_file(path, "1|17|1996-03-13|\n2|36|1996-04-12|\n3|8|1996-01-29|\n");

    ibex::csv::detail::ChunkedCsvSourceOperator op(
        path.string(), {"id", "qty", "shipdate", "trailing"},
        {ibex::csv::detail::CsvColumnKind::Int, ibex::csv::detail::CsvColumnKind::Int,
         ibex::csv::detail::CsvColumnKind::Date, ibex::csv::detail::CsvColumnKind::String},
        '|',
        /*rows_per_chunk=*/64);

    auto first = op.next();
    REQUIRE(first.has_value());
    REQUIRE(first.value().has_value());
    auto& chunk = *first.value();
    REQUIRE(chunk.rows() == 3);

    auto find_col = [&](const char* name) -> const ibex::runtime::ColumnValue* {
        for (const auto& entry : chunk.columns) {
            if (entry.name == name) {
                return entry.column.get();
            }
        }
        return nullptr;
    };

    const auto* id_col = std::get_if<ibex::Column<std::int64_t>>(find_col("id"));
    REQUIRE(id_col != nullptr);
    REQUIRE((*id_col)[0] == 1);
    REQUIRE((*id_col)[2] == 3);

    const auto* date_col = std::get_if<ibex::Column<ibex::Date>>(find_col("shipdate"));
    REQUIRE(date_col != nullptr);
    REQUIRE((*date_col)[0].days == 9568);  // 1996-03-13

    const auto* trailing_col = std::get_if<ibex::Column<std::string>>(find_col("trailing"));
    REQUIRE(trailing_col != nullptr);
    REQUIRE((*trailing_col)[0].empty());

    auto second = op.next();
    REQUIRE(second.has_value());
    REQUIRE_FALSE(second.value().has_value());
}

// ---------------------------------------------------------------------------
// csv::write tests
// ---------------------------------------------------------------------------

TEST_CASE("Write CSV - int and string columns round-trip") {
    auto path = tmp("ibex_test_write_simple.csv");
    write_text_file(path, "price,symbol\n10,A\n20,B\n30,A\n");

    auto original = ibex::ext::csv::read(path.string());
    auto out_path = tmp("ibex_test_write_simple_out.csv");
    auto rows_written = ibex::ext::csv::write(original, out_path.string());
    REQUIRE(rows_written == 3);

    auto reread = ibex::ext::csv::read(out_path.string());
    REQUIRE(reread.rows() == 3);
    const auto* prices = std::get_if<ibex::Column<std::int64_t>>(reread.find("price"));
    REQUIRE(prices != nullptr);
    REQUIRE((*prices)[0] == 10);
    REQUIRE((*prices)[1] == 20);
    REQUIRE((*prices)[2] == 30);
    REQUIRE(get_string_at(reread, "symbol", 0) == "A");
    REQUIRE(get_string_at(reread, "symbol", 1) == "B");
    REQUIRE(get_string_at(reread, "symbol", 2) == "A");
}

TEST_CASE("Write CSV - double column round-trip") {
    auto path = tmp("ibex_test_write_double.csv");
    write_text_file(path, "x,y\n1.5,2.25\n0.5,3.0\n");

    auto original = ibex::ext::csv::read(path.string());
    auto out_path = tmp("ibex_test_write_double_out.csv");
    auto rows_written = ibex::ext::csv::write(original, out_path.string());
    REQUIRE(rows_written == 2);

    auto reread = ibex::ext::csv::read(out_path.string());
    const auto* x = std::get_if<ibex::Column<double>>(reread.find("x"));
    const auto* y = std::get_if<ibex::Column<double>>(reread.find("y"));
    REQUIRE(x != nullptr);
    REQUIRE(y != nullptr);
    REQUIRE((*x)[0] == Catch::Approx(1.5));
    REQUIRE((*x)[1] == Catch::Approx(0.5));
    REQUIRE((*y)[0] == Catch::Approx(2.25));
    REQUIRE((*y)[1] == Catch::Approx(3.0));
}

TEST_CASE("Write CSV - double column preserves full precision for large-magnitude values") {
    // `out << double` truncates to the stream's default 6-significant-digit
    // precision (e.g. 3083843.06 -> "3.08384e+06"), which silently corrupts
    // any sum/aggregate large enough to exceed 6 digits -- exactly the shape
    // of TPC-H revenue totals. csv::write must round-trip exactly instead.
    ibex::runtime::Table table;
    table.add_column("revenue", ibex::Column<double>({3083843.06, 55908965222.827362}));

    auto out_path = tmp("ibex_test_write_double_precision.csv");
    ibex::ext::csv::write(table, out_path.string());

    auto reread = ibex::ext::csv::read(out_path.string());
    const auto* revenue = std::get_if<ibex::Column<double>>(reread.find("revenue"));
    REQUIRE(revenue != nullptr);
    REQUIRE((*revenue)[0] == Catch::Approx(3083843.06));
    REQUIRE((*revenue)[1] == Catch::Approx(55908965222.827362));
}

TEST_CASE("Write CSV - fields with commas are quoted") {
    // Build a table that has a string column containing commas.
    ibex::runtime::Table table;
    table.add_column("name", ibex::Column<std::string>({"Smith, John", "Doe, Jane"}));
    table.add_column("score", ibex::Column<std::int64_t>({95, 87}));

    auto out_path = tmp("ibex_test_write_quoted.csv");
    auto rows_written = ibex::ext::csv::write(table, out_path.string());
    REQUIRE(rows_written == 2);

    // Read back and verify the commas survived the round-trip.
    auto reread = ibex::ext::csv::read(out_path.string());
    REQUIRE(reread.rows() == 2);
    REQUIRE(get_string_at(reread, "name", 0) == "Smith, John");
    REQUIRE(get_string_at(reread, "name", 1) == "Doe, Jane");
    const auto* scores = std::get_if<ibex::Column<std::int64_t>>(reread.find("score"));
    REQUIRE(scores != nullptr);
    REQUIRE((*scores)[0] == 95);
    REQUIRE((*scores)[1] == 87);
}

TEST_CASE("Write CSV - fields with double-quotes are escaped") {
    ibex::runtime::Table table;
    table.add_column("msg", ibex::Column<std::string>({"say \"hello\"", "world"}));

    auto out_path = tmp("ibex_test_write_escaped.csv");
    ibex::ext::csv::write(table, out_path.string());

    auto reread = ibex::ext::csv::read(out_path.string());
    REQUIRE(get_string_at(reread, "msg", 0) == "say \"hello\"");
    REQUIRE(get_string_at(reread, "msg", 1) == "world");
}

TEST_CASE("Write CSV - null values written as empty fields") {
    auto src_path = tmp("ibex_test_write_nulls_src.csv");
    write_text_file(src_path, "price,note\n10,ok\n,NA\n30,\n");

    auto original =
        ibex::ext::csv::read(src_path.string(), ibex::Column<std::string>{"<empty>", "NA"});
    auto out_path = tmp("ibex_test_write_nulls_out.csv");
    auto rows_written = ibex::ext::csv::write(original, out_path.string());
    REQUIRE(rows_written == 3);

    // Re-read with the same null spec to verify round-trip.
    auto reread =
        ibex::ext::csv::read(out_path.string(), ibex::Column<std::string>{"<empty>", "NA"});
    REQUIRE(reread.rows() == 3);
    REQUIRE_FALSE(is_null_at(reread, "price", 0));
    REQUIRE(is_null_at(reread, "price", 1));
    REQUIRE_FALSE(is_null_at(reread, "price", 2));
    REQUIRE_FALSE(is_null_at(reread, "note", 0));
    REQUIRE(is_null_at(reread, "note", 1));
    REQUIRE(is_null_at(reread, "note", 2));
}

TEST_CASE("Write CSV - dates and timestamps read back as they were") {
    ibex::Column<ibex::Date> dates;
    ibex::Column<ibex::Timestamp> stamps;
    ibex::ColumnMeta zoned;
    zoned.zone = ibex::intern_zone("America/New_York");
    stamps.set_meta(zoned);
    const std::vector<std::int32_t> days{0, -1, 20'458, -10'000};
    const std::vector<std::int64_t> nanos{0, -750'000'000, 1'767'605'400'000'000'000, 1};
    for (std::size_t i = 0; i < days.size(); ++i) {
        dates.push_back(ibex::Date{days[i]});
        stamps.push_back(ibex::Timestamp{nanos[i]});
    }
    ibex::runtime::Table table;
    table.add_column("d", std::move(dates));
    table.add_column("t", std::move(stamps));

    const auto path = tmp("ibex_test_write_times.csv");
    ibex::ext::csv::write(table, path.string());
    std::ifstream in(path);
    const std::string text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    CHECK(text ==
          "d,t\n"
          "1970-01-01,1970-01-01T00:00:00Z\n"
          "1969-12-31,1969-12-31T23:59:59.25Z\n"
          "2026-01-05,2026-01-05T09:30:00Z\n"
          "1942-08-16,1970-01-01T00:00:00.000000001Z\n");

    const auto reread = ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ",", true,
                                             "d:date,t:timestamp");
    for (std::size_t i = 0; i < days.size(); ++i) {
        CHECK(std::get<ibex::Column<ibex::Date>>(*reread.find("d"))[i].days == days[i]);
        CHECK(std::get<ibex::Column<ibex::Timestamp>>(*reread.find("t"))[i].nanos == nanos[i]);
    }
}

TEST_CASE("Write CSV - booleans") {
    ibex::Column<bool> flags;
    flags.push_back(true);
    flags.push_back(false);
    flags.push_back(false);
    ibex::runtime::ValidityBitmap validity;
    validity.assign(3, true);
    validity.set(2, false);
    ibex::runtime::Table table;
    table.add_column("b", std::move(flags), std::move(validity));
    table.add_column("n", ibex::Column<std::int64_t>{1, 2, 3});

    const auto path = tmp("ibex_test_write_bool.csv");
    ibex::ext::csv::write(table, path.string());
    std::ifstream in(path);
    const std::string text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    CHECK(text == "b,n\ntrue,1\nfalse,2\n,3\n");
}

TEST_CASE("Write CSV - empty table writes only header") {
    ibex::runtime::Table table;
    table.add_column("a", ibex::Column<std::int64_t>{});
    table.add_column("b", ibex::Column<std::string>{});

    auto out_path = tmp("ibex_test_write_empty.csv");
    auto rows_written = ibex::ext::csv::write(table, out_path.string());
    REQUIRE(rows_written == 0);

    // File should contain only the header line.
    std::ifstream f(out_path);
    std::string line;
    REQUIRE(std::getline(f, line));
    REQUIRE(line == "a,b");
    REQUIRE_FALSE(std::getline(f, line));  // no data rows
}

TEST_CASE("empty chunked CSV retains typed columns", "[schema][csv]") {
    const auto path = tmp("ibex_test_empty_chunked_schema.csv");
    write_text_file(path, "");
    const auto eager = ibex::ext::csv::read(path.string(), ibex::Column<std::string>{}, ",", false,
                                            "v:i64,s:string,d:date,c:cat");
    REQUIRE(eager.columns.size() == 4);
    CHECK(eager.rows() == 0);
    CHECK(std::holds_alternative<ibex::Column<std::int64_t>>(*eager.find("v")));
    CHECK(std::holds_alternative<ibex::Column<std::string>>(*eager.find("s")));
    CHECK(std::holds_alternative<ibex::Column<ibex::Date>>(*eager.find("d")));
    CHECK(std::holds_alternative<ibex::Column<ibex::Categorical>>(*eager.find("c")));
    using Kind = ibex::csv::detail::CsvColumnKind;
    ibex::csv::detail::ChunkedCsvSourceOperator op(
        path.string(), {"v", "s", "d", "c"},
        {Kind::Int, Kind::String, Kind::Date, Kind::Categorical}, ',', 64);
    auto first = op.next();
    REQUIRE(first.has_value());
    REQUIRE(first->has_value());
    CHECK((**first).rows() == 0);
    REQUIRE((**first).columns.size() == 4);
    CHECK((**first).columns[0].name == "v");
    CHECK(std::holds_alternative<ibex::Column<std::int64_t>>(*(**first).columns[0].column));
    CHECK(std::holds_alternative<ibex::Column<std::string>>(*(**first).columns[1].column));
    CHECK(std::holds_alternative<ibex::Column<ibex::Date>>(*(**first).columns[2].column));
    CHECK(std::holds_alternative<ibex::Column<ibex::Categorical>>(*(**first).columns[3].column));
    for (int i = 0; i < 2; ++i) {
        auto end = op.next();
        REQUIRE(end.has_value());
        CHECK_FALSE(end->has_value());
    }
}

namespace {

void write_bytes(const std::filesystem::path& path, std::string_view bytes) {
    std::ofstream out(path, std::ios::binary);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

/// `id,s` and 400 rows, in three parts as `cat a.gz b.gz c.gz` joins them. Each has
/// another kind of block: the fixed codes, codes of its own, and no compression.
const std::string& gzip_file() {
    using namespace std::string_literals;
    static const std::string bytes =
        "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\x03\xcb\x4c\xd1\x29\xe6\x32\xd4\x49\xe4\x32"
        "\xd2\x49\x52\x48\xe2\x02\x00\xfd\x32\x6b\xe6\x0f\x00\x00\x00"s
        "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\x03\x4d\x97\x4d\xce\x1c\x37\x0c\x05\xf7\x3e"
        "\x8b\x17\x4d\x3e\xfd\xf5\x71\xb2\x08\x90\x55\x0c\xc4\xce\xfd\x13\xe0\x53\xd5\x78"
        "\xd5\x1c\xb5\xe6\x91\xa2\x54\xf3\x34\xf9\xfe\xe7\x1f\x3f\x7f\x7d\x1b\xdf\x7f\xfe"
        "\xf8\xf7\xd7\x5f\xdf\xe6\xd7\xc7\x75\x3f\xee\xaf\x8f\xe7\xeb\xf1\x7e\x3d\xea\xb9"
        "\xcf\xfa\xfe\xf7\x8f\x7f\xfe\x9f\x55\x7d\xa7\x57\x18\x19\x77\xca\x64\x60\x11\x6c"
        "\x82\xc3\x97\xde\x1b\xf4\x73\x5f\x75\x31\xd2\x5f\x32\x8d\x6e\x5f\xdd\x46\xb7\xd1"
        "\xed\x5b\x6a\x1f\x06\x90\xcd\x43\x40\xbd\xa1\xde\xa0\x9b\x41\x80\x70\xd6\x97\x5e"
        "\xae\x6e\x28\x37\xef\x9d\x31\x28\x77\xa0\x3b\x9a\x00\xdd\x81\xee\x40\x77\x50\xf0"
        "\xd8\x57\x70\xa0\x3c\x50\x9e\xb7\xc1\xb3\xee\xf3\xb6\x61\x22\x3b\x91\x9d\x77\xbf"
        "\x26\xaa\x13\xd5\x89\xea\x44\x75\xd1\x87\x45\x7b\x17\xf5\x2e\x84\x17\xe7\x60\x51"
        "\xef\xe2\x28\x2c\x94\xd7\x3d\x0d\xeb\x1e\x87\x4d\x1f\xf6\x2d\x77\xdf\x72\x77\xee"
        "\x13\xd1\x8d\xe8\xf6\x7c\x21\xba\x29\x77\xb3\x6d\xe7\x36\xe1\x50\xed\xa1\xda\x13"
        "\x46\x10\x3e\xb7\x0d\x87\x36\x1c\x4e\xd9\x41\xf7\xd0\x86\xf7\xea\xbe\xe8\xbe\x9c"
        "\x86\x97\x2e\xbc\xf7\x94\xbd\x93\x37\xd4\xfb\x52\xef\x0b\x12\xc8\xd6\x43\x7b\xeb"
        "\x91\x8b\xa7\x21\x46\x30\x1e\xc8\x78\x44\xe3\x91\x8d\x47\x38\x1e\xe9\x78\x68\x48"
        "\x7d\xb8\x2b\x87\x48\x50\x71\x68\x18\x99\xa1\x16\xd3\x36\x81\xfa\xe2\x57\xf2\x57"
        "\x02\x58\xdd\x8e\xb9\x84\x36\x43\xdf\xbe\x57\x93\xa0\xb7\xef\x8e\xf3\xcd\x20\x8a"
        "\x95\x7b\x56\x2a\xac\x40\x16\x2b\xea\x07\xfd\x2c\x87\x4c\x10\x13\x88\x64\x0d\x5a"
        "\x24\x93\x35\x48\x30\x42\xa0\xfe\x98\x46\xee\xc1\xa0\x45\x43\x7d\xc1\x2c\xc8\x2c"
        "\xd0\xac\xe9\x6f\x9f\x74\x96\x78\x16\x7c\xd6\xa4\x41\x02\x5a\x12\x5a\xd3\x06\x2d"
        "\xf4\x65\xb4\x84\xb4\xa4\xb4\x16\x87\x68\x7d\x7e\x5f\xed\x90\xa0\xd6\x72\x05\xcb"
        "\x15\x6c\x32\x40\x6b\x6d\x13\x00\x6c\x49\x6c\x89\x6c\xed\xcf\x2f\xb8\x09\xa4\xb6"
        "\xb6\x09\x8e\xa7\x48\x72\xeb\xd8\xa4\xe3\x1a\x84\xb7\xa0\xb7\xc4\xb7\x0e\x9b\x20"
        "\xbf\x75\x6c\x12\x04\xd7\xcb\x12\x44\xb8\x5e\x39\x78\xd5\x17\xe3\x92\xe3\x12\xe4"
        "\x7a\x6d\x92\x2c\xb7\x2c\xf7\x73\x53\xf4\xd3\xbe\x0c\x43\xc3\x59\xd3\x48\x3f\x92"
        "\xe5\x96\xe5\x96\xe5\x86\xe5\x2e\x12\x80\x72\x8b\x72\xd7\xd0\x10\x4d\x00\xca\x0d"
        "\xca\x5d\x87\xc0\xfa\xdb\xfa\x7f\xb3\x52\xf4\x9b\xfa\x35\xd3\x56\xbd\x97\xd1\x36"
        "\x42\xbf\x5f\xdc\x58\xf9\x28\x1f\xad\x5a\xaf\x0e\xfa\x9a\x6a\xcb\x71\xe3\xab\xad"
        "\xb1\x76\xec\x0e\x18\xf7\x50\x7f\xb4\x91\xfd\x19\x24\x18\x93\x80\xee\xe8\xae\xad"
        "\xbd\xf6\x50\x1f\x8c\x7b\xaa\x8f\xc7\xf6\x54\x7e\xba\xbf\xd3\x05\xc0\x71\xcb\x71"
        "\xcb\x71\xcb\x71\xc3\x71\xaf\xf2\xa2\x42\x02\x31\xee\xe5\xfe\x2e\x77\x40\x8e\x5b"
        "\x8e\x1b\xc7\x6d\x31\x6e\x30\x6e\x30\x6e\x5c\xb7\xb7\x0b\xd8\xea\x6f\x1a\xb4\xa9"
        "\x7f\xd3\xff\x8d\xb8\xce\xdb\xc7\xfd\x3d\xa8\x1f\xd4\x0f\xa7\x47\x7e\x1b\x7e\x5b"
        "\x7e\x5b\xff\xed\xe3\x7d\xec\x70\x7c\x5e\xe5\x01\xb8\x5f\xe4\xf5\xe0\x7e\x2d\xfe"
        "\x45\xff\x55\xff\xa5\x7a\x7c\xb8\x85\x37\xc2\x1b\x8d\x38\xd2\x1b\x9d\x38\x8f\x77"
        "\x3e\xad\x38\xcf\xf2\xbb\xdb\x31\x6f\x7e\x8f\x39\xc0\x37\xde\x81\xe3\x25\x38\x02"
        "\x1c\xbd\x38\x02\x1c\x00\x0e\x00\xa7\x8e\x1a\xb7\x45\xd1\x8a\xd3\x9f\x4b\x6b\xf3"
        "\x52\xfd\x76\x09\x22\x1c\x11\x8e\x08\xa7\x5d\x42\xbb\x84\xb0\x04\xac\x38\xbf\x5d"
        "\x8b\x6d\x12\x0c\x07\x2b\x8e\x08\x27\xb6\xe8\x73\x39\x0e\x2b\x00\xe1\x88\x70\x70"
        "\xe2\x48\x70\xb4\xe2\x78\x41\xce\x30\x81\x10\x67\x1c\xbe\x8a\x3e\x08\x47\x84\xa3"
        "\x15\x47\x2b\xce\xfc\x5c\xec\x59\xc0\x54\x7f\xb2\x03\x22\x1c\x6f\xcb\x59\x6e\xc1"
        "\xa2\x41\x5a\x71\x96\x2b\xc0\x8a\xb3\x3e\xff\x1c\x4c\xb0\xec\xd0\x32\x03\xd7\xe6"
        "\x80\x70\x40\x38\x3a\x71\x64\x38\x1b\x7d\x10\x8e\x97\xe7\x68\xc4\xd1\x88\xa3\x11"
        "\x47\x8a\xa3\x11\x47\x23\x0e\x1c\x47\x8e\x73\x3c\x43\x82\x9c\xe3\xdf\x1f\x76\x40"
        "\x1f\x0e\x3e\x1c\xaf\xd2\xd1\x88\xa3\x11\x47\x23\xce\x6b\x8b\x34\xe2\x68\xc4\x79"
        "\x3f\xff\xb0\x48\xf1\x1f\x5f\xc0\xf9\x82\x9d\x0e\x00\x00"s
        "\x1f\x8b\x08\x00\x00\x00\x00\x00\x04\x03\x01\x09\x00\xf6\xff\x34\x30\x30\x2c\x77"
        "\x65\x73\x74\x0a\x19\x0e\x2f\x72\x09\x00\x00\x00"s;
    return bytes;
}

}  // namespace

TEST_CASE("csv::read decompresses a gzip file", "[csv][gzip]") {
    // By its contents: the name says nothing.
    const auto path = tmp("ibex_test_gzip.csv");
    write_bytes(path, gzip_file());
    const auto check = [](const ibex::runtime::Table& table) {
        REQUIRE(table.rows() == 400);
        const auto& id = std::get<ibex::Column<std::int64_t>>(*table.find("id"));
        std::int64_t sum = 0;
        for (const std::int64_t value : id) {
            sum += value;
        }
        CHECK(sum == 80200);
        CHECK(get_string_at(table, "s", 1) == "b b");
        CHECK(get_string_at(table, "s", 399) == "west");
    };
    check(ibex::ext::csv::read(path.string()));
    const ibex::Column<std::string> none;
    check(ibex::ext::csv::read(path.string(), none, ",", true, "id:int,s:str"));
    // Not lazily, which would decompress it for every query.
    ibex::csv::detail::CsvReadOptions options;
    options.schema = ibex::csv::detail::csv_parse_schema("id:int,s:str");
    auto lazy = ibex::csv::detail::csv_lazy_read(path.string(), options);
    REQUIRE(lazy.has_value());
    CHECK(*lazy == nullptr);

    // Zeros after the end are padding.
    write_bytes(path, gzip_file() + std::string(512, '\0'));
    check(ibex::ext::csv::read(path.string()));
    std::filesystem::remove(path);
}

TEST_CASE("csv::read reports a damaged or unknown compressed file", "[csv][gzip]") {
    using Catch::Matchers::ContainsSubstring;
    using namespace std::string_literals;
    const auto path = tmp("ibex_test_damaged.csv.gz");
    const std::string& whole = gzip_file();
    // Cut off at every length. Where a part ends, what is left is a whole file.
    std::size_t refused = 0;
    for (std::size_t size = 2; size < whole.size(); ++size) {
        try {
            (void)ibex::runtime::gunzip(std::string_view{whole}.substr(0, size));
        } catch (const std::runtime_error&) {
            ++refused;
        }
    }
    CHECK(refused == whole.size() - 4);

    write_bytes(path, std::string_view{whole}.substr(0, 60));
    CHECK_THROWS_WITH(ibex::ext::csv::read(path.string()),
                      ContainsSubstring("is a gzip file, and it is damaged or not complete"));
    std::string changed = whole;
    changed[changed.size() - 12] ^= 1;
    write_bytes(path, changed);
    CHECK_THROWS_WITH(ibex::ext::csv::read(path.string()), ContainsSubstring("damaged"));
    write_bytes(path, whole + "id,s\n");
    CHECK_THROWS_WITH(ibex::ext::csv::read(path.string()), ContainsSubstring("other data"));

    for (const auto& [mark, name] : std::initializer_list<std::pair<std::string, std::string>>{
             {"\x28\xb5\x2f\xfd more", "zstd"},
             {"\xfd\x37zXZ\0 more"s, "xz"},
             {"PK\x03\x04 more", "zip"},
             {"BZh91AY&SY", "bzip2"}}) {
        write_bytes(path, mark);
        CHECK_THROWS_WITH(ibex::ext::csv::read(path.string()),
                          ContainsSubstring("is compressed with " + name + ". Only gzip"));
    }
    write_text_file(path, "BZh,x\n1,2\n");
    CHECK(ibex::ext::csv::read(path.string()).rows() == 1);
    std::filesystem::remove(path);
}

TEST_CASE("csv::write keeps the rows in order and every null", "[csv][write]") {
    // More rows than one worker formats at a time, and more blocks than a round.
    constexpr std::size_t kRows = 1'200'000;
    ibex::Column<std::int64_t> id;
    id.resize(kRows);
    for (std::size_t i = 0; i < kRows; ++i) {
        id[i] = static_cast<std::int64_t>(i) - 5;
    }
    ibex::runtime::Table table;
    table.add_column("id", std::move(id));
    const auto path = tmp("ibex_test_write_blocks.csv");
    CHECK(ibex::ext::csv::write(table, path.string()) == static_cast<std::int64_t>(kRows));
    const auto back = ibex::ext::csv::read(path.string());
    REQUIRE(back.rows() == kRows);
    const auto& read = std::get<ibex::Column<std::int64_t>>(*back.find("id"));
    std::size_t wrong = 0;
    for (std::size_t i = 0; i < kRows; ++i) {
        wrong += read[i] == static_cast<std::int64_t>(i) - 5 ? 0U : 1U;
    }
    CHECK(wrong == 0);

    // The only column has a null, and a reader skips an empty line.
    write_text_file(path, "x,y\n1,1\n,1\n3,1\n");
    const ibex::Column<std::string> empty{"<empty>"};
    auto nulls = ibex::ext::csv::read(path.string(), empty);
    nulls.columns.pop_back();
    CHECK(ibex::ext::csv::write(nulls, path.string()) == 3);
    const auto again = ibex::ext::csv::read(path.string(), empty);
    REQUIRE(again.rows() == 3);
    CHECK(is_null_at(again, "x", 1));
    std::filesystem::remove(path);

    CHECK_THROWS_WITH(ibex::ext::csv::write(table, tmp("ibex_test.csv.gz").string()),
                      Catch::Matchers::ContainsSubstring("does not compress"));
}
