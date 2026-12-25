// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A Parquet timestamp column may name a time zone. The column read from it
// carries that zone whichever way the file is decoded, and the instants are
// the same with it or without.

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <arrow/array/builder_primitive.h>
#include <arrow/io/file.h>
#include <arrow/table.h>
#include <arrow/type.h>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>
#include <random>
#include <string>
#include <system_error>
#include <variant>
#include <vector>

#include "../libs/parquet/parquet.hpp"

using namespace ibex;

namespace {

// Enough rows, in enough row groups, for the decode to fan out.
constexpr std::int64_t kRows = 100'000;
constexpr std::int64_t kRowGroupRows = 10'000;

/// Timestamps one microsecond apart: `us` and `ns` in New York, `utc` in UTC,
/// `plain` without a zone, and `holey` in Tokyo with a null in every tenth row.
class ZonedFile {
   public:
    ZonedFile()
        : path_(std::filesystem::temp_directory_path() /
                ("ibex_zones_" + std::to_string(std::random_device{}()) + ".parquet")) {
        const std::vector<std::shared_ptr<arrow::DataType>> types{
            arrow::timestamp(arrow::TimeUnit::MICRO, "America/New_York"),
            arrow::timestamp(arrow::TimeUnit::NANO, "America/New_York"),
            arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"),
            arrow::timestamp(arrow::TimeUnit::MICRO),
            arrow::timestamp(arrow::TimeUnit::MICRO, "Asia/Tokyo"),
        };
        const std::vector<std::string> names{"us", "ns", "utc", "plain", "holey"};
        arrow::FieldVector fields;
        arrow::ArrayVector arrays;
        for (std::size_t c = 0; c < types.size(); ++c) {
            arrow::TimestampBuilder builder(types[c], arrow::default_memory_pool());
            for (std::int64_t row = 0; row < kRows; ++row) {
                const bool null = names[c] == "holey" && row % 10 == 0;
                REQUIRE((null ? builder.AppendNull()
                              : builder.Append(names[c] == "ns" ? row * 1000 : row))
                            .ok());
            }
            fields.push_back(arrow::field(names[c], types[c]));
            arrays.push_back(builder.Finish().ValueOrDie());
        }
        const auto table = arrow::Table::Make(arrow::schema(fields), arrays);
        const auto output = arrow::io::FileOutputStream::Open(path_.string()).ValueOrDie();
        REQUIRE(parquet::arrow::WriteTable(
                    *table, arrow::default_memory_pool(), output, kRowGroupRows,
                    parquet::WriterProperties::Builder().build(),
                    parquet::ArrowWriterProperties::Builder().store_schema()->build())
                    .ok());
        REQUIRE(output->Close().ok());
    }
    ZonedFile(const ZonedFile&) = delete;
    ZonedFile& operator=(const ZonedFile&) = delete;
    ZonedFile(ZonedFile&&) = delete;
    ZonedFile& operator=(ZonedFile&&) = delete;
    ~ZonedFile() {
        std::error_code ignored;
        std::filesystem::remove(path_, ignored);
    }

    [[nodiscard]] auto path() const -> std::string { return path_.string(); }

   private:
    std::filesystem::path path_;
};

/// The name of the zone a column carries, empty when it carries none.
auto zone_of(const runtime::ColumnValue* column) -> std::string {
    REQUIRE(column != nullptr);
    const auto* stamps = std::get_if<Column<Timestamp>>(column);
    REQUIRE(stamps != nullptr);
    const auto zone = stamps->meta().zone;
    return zone.has_value() ? zone_name(*zone) : std::string{};
}

void check_zones(const runtime::Table& table) {
    CHECK(zone_of(table.find("us")) == "America/New_York");
    CHECK(zone_of(table.find("ns")) == "America/New_York");
    CHECK(zone_of(table.find("utc")).empty());
    CHECK(zone_of(table.find("plain")).empty());
    CHECK(zone_of(table.find("holey")) == "Asia/Tokyo");
}

void check_instant(const runtime::Table& table, std::size_t row, std::int64_t micros) {
    for (const char* name : {"us", "ns", "utc", "plain", "holey"}) {
        INFO(name);
        CHECK(std::get<Column<Timestamp>>(*table.find(name))[row].nanos == micros * 1000);
    }
}

}  // namespace

TEST_CASE("Parquet timestamps keep the zone the file names", "[parquet][timezone]") {
    const ZonedFile file;

    SECTION("read whole") {
        const auto table = ibex::ext::parquet::read(file.path());
        check_zones(table);
        check_instant(table, 1, 1);
    }
    for (const std::size_t threads : {std::size_t{1}, std::size_t{4}}) {
        DYNAMIC_SECTION("read lazily with " << threads << " threads") {
            const auto lazy = read_parquet_lazy(file.path());
            REQUIRE(lazy != nullptr);
            check_zones(lazy->schema());
            runtime::ExecutionContext exec;
            exec.parallel_threads = threads;
            const auto table = lazy->materialize(exec);
            REQUIRE(table.has_value());
            check_zones(*table);
            check_instant(*table, 54'321, 54'321);

            const auto some = lazy->project_rows({"us", "ns", "utc", "plain", "holey"},
                                                 runtime::Selection{3, 9, 77'777}, exec);
            REQUIRE(some.has_value());
            check_zones(*some);
            check_instant(*some, 2, 77'777);
        }
    }
    SECTION("streamed") {
        auto source = ChunkedParquetSourceOperator::create(file.path());
        REQUIRE(source.has_value());
        const auto chunk = (*source)->next();
        REQUIRE(chunk.has_value());
        REQUIRE(chunk->has_value());
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
        for (const auto& entry : (**chunk).columns) {
            INFO(entry.name);
            const bool new_york = entry.name == "us" || entry.name == "ns";
            CHECK(zone_of(entry.column.get()) == (new_york                ? "America/New_York"
                                                  : entry.name == "holey" ? "Asia/Tokyo"
                                                                          : ""));
        }
    }
}
