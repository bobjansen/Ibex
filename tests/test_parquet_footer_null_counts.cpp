// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A footer's null count is read for every column, not only the integers that
// also give a range: an `as` that asserts a Float64 or String column holds no
// null is settled from it instead of decoding the column to check.

#include <ibex/runtime/lazy_table.hpp>

#include <catch2/catch_test_macros.hpp>

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/io/memory.h>
#include <arrow/table.h>
#include <arrow/type.h>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>

#include "../libs/parquet/parquet.hpp"

namespace {

constexpr std::int64_t kRows = 40;
constexpr std::int64_t kRowGroupRows = 10;

auto written_reader() -> std::unique_ptr<parquet::arrow::FileReader> {
    arrow::Int64Builder ints;
    arrow::DoubleBuilder clean_doubles;
    arrow::DoubleBuilder holey_doubles;
    arrow::StringBuilder clean_strings;
    arrow::StringBuilder holey_strings;
    arrow::TimestampBuilder micros(arrow::timestamp(arrow::TimeUnit::MICRO),
                                   arrow::default_memory_pool());
    for (std::int64_t row = 0; row < kRows; ++row) {
        REQUIRE(ints.Append(row).ok());
        REQUIRE(clean_doubles.Append(static_cast<double>(row) / 2.0).ok());
        REQUIRE((row == 25 ? holey_doubles.AppendNull() : holey_doubles.Append(1.5)).ok());
        REQUIRE(clean_strings.Append("s").ok());
        REQUIRE(micros.Append(row).ok());
        REQUIRE((row == 33 ? holey_strings.AppendNull() : holey_strings.Append("t")).ok());
    }
    const auto table = arrow::Table::Make(
        arrow::schema({arrow::field("i", arrow::int64()), arrow::field("d", arrow::float64()),
                       arrow::field("dn", arrow::float64()), arrow::field("s", arrow::utf8()),
                       arrow::field("sn", arrow::utf8()),
                       arrow::field("us", arrow::timestamp(arrow::TimeUnit::MICRO))}),
        {ints.Finish().ValueOrDie(), clean_doubles.Finish().ValueOrDie(),
         holey_doubles.Finish().ValueOrDie(), clean_strings.Finish().ValueOrDie(),
         holey_strings.Finish().ValueOrDie(), micros.Finish().ValueOrDie()});
    const auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    REQUIRE(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), output, kRowGroupRows,
                                       parquet::WriterProperties::Builder().build())
                .ok());
    return make_parquet_reader(
        std::make_shared<arrow::io::BufferReader>(output->Finish().ValueOrDie()), "memory");
}

}  // namespace

TEST_CASE("parquet footer: every column reports its null count, not only the integers",
          "[parquet][stats]") {
    auto reader = written_reader();
    std::shared_ptr<arrow::Schema> schema;
    REQUIRE(reader->GetSchema(&schema).ok());
    const auto stats = read_column_stats(*reader->parquet_reader()->metadata(), *schema);

    const auto nulls = [&](const char* column) -> std::optional<std::size_t> {
        const auto found = stats.find(column);
        return found == stats.end() ? std::nullopt : found->second.null_count;
    };
    CHECK(nulls("i") == std::size_t{0});
    CHECK(nulls("d") == std::size_t{0});
    CHECK(nulls("s") == std::size_t{0});
    CHECK(nulls("dn") == std::size_t{1});
    CHECK(nulls("sn") == std::size_t{1});
    // Its bounds are in microseconds and unusable, its null count is not.
    CHECK(nulls("us") == std::size_t{0});
    CHECK_FALSE(stats.at("us").min.has_value());
    // Only an integer has a range to prune on.
    CHECK(stats.at("i").min.has_value());
    CHECK_FALSE(stats.at("d").min.has_value());
}
