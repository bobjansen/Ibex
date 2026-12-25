// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A Parquet file Ibex writes says what order its rows are in, and every reader
// gives the rows that claim back. A false claim loses rows (filters search by
// it), so most of what follows is about when there must be none.

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <arrow/io/file.h>
#include <arrow/memory_pool.h>
#include <arrow/table.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <parquet/file_reader.h>
#include <parquet/properties.h>
#include <parquet/schema.h>
#include <parquet/types.h>
#include <set>
#include <string>
#include <system_error>
#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif
#include <utility>
#include <variant>
#include <vector>

#include "../libs/parquet/parquet.hpp"

using namespace ibex;
using runtime::OrderingBasis;
using runtime::Table;
using runtime::TableProperties;
using Keys = std::vector<ir::OrderKey>;

namespace {

auto current_process_id() -> int {
#ifdef _WIN32
    return _getpid();
#else
    return getpid();
#endif
}

class TempParquet {
   public:
    explicit TempParquet(const std::string& name = "a")
        : path_(
              std::filesystem::temp_directory_path() /
              ("ibex_file_ordering_" + name + std::to_string(current_process_id()) + ".parquet")) {}
    TempParquet(const TempParquet&) = delete;
    TempParquet(TempParquet&&) = delete;
    auto operator=(const TempParquet&) -> TempParquet& = delete;
    auto operator=(TempParquet&&) -> TempParquet& = delete;
    ~TempParquet() {
        std::error_code ignored;
        std::filesystem::remove(path_, ignored);
    }
    [[nodiscard]] auto path() const -> std::string { return path_.string(); }

   private:
    std::filesystem::path path_;
};

/// The ordering as text, "-" for none: `a asc, b desc nulls first`.
auto describe(const std::optional<Keys>& ordering) -> std::string {
    if (!ordering.has_value() || ordering->empty()) {
        return "-";
    }
    std::string out;
    for (const auto& key : *ordering) {
        out += (out.empty() ? "" : ", ") + key.name + (key.ascending ? " asc" : " desc") +
               (key.nulls_first ? " nulls first" : "");
    }
    return out;
}

/// Integer columns `a` and `b` claiming `keys`.
auto pair_table(Column<std::int64_t> a, Column<std::int64_t> b, Keys keys) -> Table {
    Table table;
    table.add_column("a", std::move(a));
    table.add_column("b", std::move(b));
    if (!keys.empty()) {
        table.set_properties(TableProperties::sorted_by(std::move(keys)));
    }
    return table;
}

/// What the file holding `chunks`, pushed one by one, claims.
auto claim_of(std::vector<Table> chunks) -> std::string {
    const TempParquet file;
    ext::parquet::Writer writer(file.path(), "zstd", 3, 2, true);
    for (auto& chunk : chunks) {
        writer.push(std::move(chunk));
    }
    writer.finish();
    return describe(ext::parquet::read(file.path()).ordering());
}

/// Ordered by `a`, then `b`.
auto by_a_b() -> Keys {
    return {{.name = "a", .ascending = true}, {.name = "b", .ascending = true}};
}

auto run(const std::string& path, const std::string& query) -> std::expected<Table, std::string> {
    runtime::ExternRegistry externs;
    externs.register_chunked_table("file", [path](const runtime::ExternArgs&) {
        return ChunkedParquetSourceOperator::create(path);
    });
    auto parsed = parser::parse("extern fn file() -> DataFrame from \"x.hpp\"; " + query);
    REQUIRE(parsed.has_value());
    auto ir = parser::lower(*parsed);
    REQUIRE(ir.has_value());
    return runtime::interpret(**ir, {}, nullptr, &externs);
}

}  // namespace

TEST_CASE("Every Parquet reader returns the order a file was written in", "[parquet][ordering]") {
    Table table;
    table.add_column("s", Column<std::string>{"b", "b", "a", "a", "a"});
    table.add_column("x",
                     Column<double>{1.0, 2.0, 0.5, std::numeric_limits<double>::quiet_NaN(), 0.0},
                     runtime::ValidityBitmap{true, true, true, true, false});
    table.add_column("n", Column<std::int64_t>{1, 2, 3, 4, 5});
    table.set_properties(TableProperties::sorted_by(
        {{.name = "s", .ascending = false}, {.name = "x", .ascending = true}}));
    const TempParquet file;
    ext::parquet::write(table, file.path(), "zstd", 3, 2);

    const auto whole = ext::parquet::read(file.path());
    CHECK(describe(whole.ordering()) == "s desc, x asc");
    CHECK(whole.properties().ordering_basis() == OrderingBasis::Source);
    CHECK_FALSE(whole.time_index().has_value());

    const auto source = ChunkedParquetSourceOperator::create(file.path());
    REQUIRE(source.has_value());
    std::size_t groups = 0;
    while (true) {
        const auto chunk = (*source)->next();
        REQUIRE(chunk.has_value());
        if (!chunk->has_value()) {
            break;
        }
        ++groups;
        CHECK(describe((*chunk)->ordering()) == "s desc, x asc");
        CHECK((*chunk)->properties().ordering_basis() == OrderingBasis::Source);
    }
    CHECK(groups == 3);

    const runtime::ExecutionContext exec;
    const auto lazy = read_parquet_lazy(file.path());
    const auto projected = [&](const std::set<std::string>& names) {
        auto out = lazy->project(names, exec);
        REQUIRE(out.has_value());
        return describe(out->ordering());
    };
    CHECK(projected({"s", "x", "n"}) == "s desc, x asc");
    CHECK(projected({"s", "n"}) == "s desc");
    CHECK(projected({"x", "n"}) == "-");
    const std::vector<ir::Expr> conjuncts{ir::Expr{ir::CompareExpr{
        .op = ir::CompareOp::Ge,
        .left = ir::make_expr_ptr(ir::Expr{ir::ColumnRef{.name = "n"}}),
        .right = ir::make_expr_ptr(ir::Expr{ir::Literal{.value = std::int64_t{3}}}),
    }}};
    const auto filtered = lazy->project_where({"s"}, conjuncts, exec);
    REQUIRE(filtered.has_value());
    CHECK(filtered->rows() == 3);
    CHECK(describe(filtered->ordering()) == "s desc");
    for (const auto& unit : lazy->scan_units()) {
        const auto rows = lazy->project_where_unit({"s", "x"}, conjuncts, unit, exec);
        REQUIRE(rows.has_value());
        CHECK(describe(rows->ordering()) == "s desc, x asc");
    }
    const auto some = lazy->project_rows({"s", "x"}, runtime::Selection{1, 4}, exec);
    REQUIRE(some.has_value());
    CHECK(describe(some->ordering()) == "s desc, x asc");
}

// Both facts about a time column in one file: what its rows are sorted by, and the
// zone its instants are shown in. The filter searches the sorted rows and the
// aggregate folds them in parallel, and neither may lose the zone.
TEST_CASE("A sorted Parquet file keeps the time zone of its keys", "[parquet][ordering]") {
    constexpr std::int64_t kRows = 50'000;
    constexpr std::int64_t kMinute = 60'000'000'000;
    const auto new_york = intern_zone("America/New_York");
    Column<std::int64_t> group;
    Column<Timestamp> time;
    time.set_meta(ColumnMeta{.zone = new_york, .decimal = std::nullopt});
    for (std::int64_t row = 0; row < kRows; ++row) {
        group.push_back(row / 25'000);
        time.push_back(Timestamp{(row % 25'000) / 2 * kMinute});
    }
    Table table;
    table.add_column("g", std::move(group));
    table.add_column("t", std::move(time));
    table.set_properties(TableProperties::sorted_by(
        {{.name = "g", .ascending = true}, {.name = "t", .ascending = true}}));
    const TempParquet file;
    ext::parquet::write(table, file.path(), "zstd", 3, 10'000);

    const auto times = [&](const Table& from) -> const Column<Timestamp>& {
        const auto& column = std::get<Column<Timestamp>>(*from.find("t"));
        CHECK(column.meta().zone == new_york);
        return column;
    };
    const auto whole = ext::parquet::read(file.path());
    CHECK(describe(whole.ordering()) == "g asc, t asc");
    CHECK(times(whole).size() == kRows);

    const auto range = run(file.path(),
                           "file()[filter g == 1 && t >= ts\"1970-01-01T01:00:00Z\" && "
                           "t < ts\"1970-01-01T02:00:00Z\"];");
    REQUIRE(range.has_value());
    REQUIRE(range->rows() == 120);
    CHECK(times(*range)[0].nanos == 60 * kMinute);

    const auto groups = run(file.path(), "file()[select { n = count() }, by { g, t }];");
    REQUIRE(groups.has_value());
    REQUIRE(groups->rows() == kRows / 2);
    CHECK(times(*groups)[12'501].nanos == kMinute);
}

TEST_CASE("A Parquet file keeps direction and null placement", "[parquet][ordering]") {
    CHECK(claim_of({pair_table({3, 2}, {1, 2},
                               {{.name = "a", .ascending = false, .nulls_first = true},
                                {.name = "b", .ascending = true, .nulls_first = true}})}) ==
          "a desc nulls first, b asc nulls first");
    CHECK(claim_of({pair_table({3, 2}, {1, 2}, {})}) == "-");
}

TEST_CASE("A Parquet file claims only what holds across the chunks pushed", "[parquet][ordering]") {
    // In order throughout, tied on the first key at the seam.
    CHECK(claim_of({pair_table({1, 2}, {5, 6}, by_a_b()), pair_table({2, 3}, {6, 0}, by_a_b())}) ==
          "a asc, b asc");
    // The first key alone decides the seam, whatever the second does.
    CHECK(claim_of({pair_table({1, 2}, {5, 6}, by_a_b()), pair_table({3, 3}, {0, 1}, by_a_b())}) ==
          "a asc, b asc");
    // The second key steps back within a tie.
    CHECK(claim_of({pair_table({1, 2}, {5, 6}, by_a_b()), pair_table({2, 3}, {5, 0}, by_a_b())}) ==
          "a asc");
    // The first key steps back: each chunk is sorted, the file is not.
    CHECK(claim_of({pair_table({1, 2}, {5, 6}, by_a_b()), pair_table({1, 3}, {9, 9}, by_a_b())}) ==
          "-");
    // A later chunk that agrees again does not bring the claim back.
    CHECK(claim_of({pair_table({1, 2}, {5, 6}, by_a_b()), pair_table({1, 3}, {9, 9}, by_a_b()),
                    pair_table({4, 5}, {0, 0}, by_a_b())}) == "-");
    // A chunk without a claim, or with a shorter or another one.
    CHECK(claim_of({pair_table({1, 2}, {5, 6}, by_a_b()), pair_table({3, 4}, {0, 0}, {})}) == "-");
    CHECK(claim_of({pair_table({1, 2}, {5, 6}, {}), pair_table({3, 4}, {0, 0}, by_a_b())}) == "-");
    CHECK(claim_of({pair_table({1, 2}, {5, 6}, by_a_b()),
                    pair_table({3, 3}, {9, 0}, {{.name = "a", .ascending = true}})}) == "a asc");
    // Empty chunks have no say, first, between or last.
    CHECK(claim_of({pair_table({}, {}, {}), pair_table({1, 2}, {5, 6}, by_a_b()),
                    pair_table({}, {}, {}), pair_table({2, 3}, {6, 0}, by_a_b()),
                    pair_table({}, {}, {})}) == "a asc, b asc");
}

TEST_CASE("A Parquet file rewritten by another tool makes no claim", "[parquet][ordering]") {
    const TempParquet original("original");
    const TempParquet rewritten("rewritten");
    ext::parquet::write(pair_table({1, 2, 3}, {1, 2, 3}, by_a_b()), original.path());
    REQUIRE(describe(ext::parquet::read(original.path()).ordering()) == "a asc, b asc");

    // What pyarrow does: the footer's entries stay on the table and are
    // written out again, whatever happened to the rows.
    auto reader =
        parquet::arrow::OpenFile(arrow::io::ReadableFile::Open(original.path()).ValueOrDie(),
                                 arrow::default_memory_pool())
            .ValueOrDie();
    std::shared_ptr<arrow::Table> table;
    REQUIRE(reader->ReadTable(&table).ok());
    const auto shuffled =
        arrow::ConcatenateTables({table->Slice(2, 1), table->Slice(0, 2)}).ValueOrDie();
    const auto output = arrow::io::FileOutputStream::Open(rewritten.path()).ValueOrDie();
    REQUIRE(parquet::arrow::WriteTable(
                *shuffled, arrow::default_memory_pool(), output, 1024,
                parquet::WriterProperties::Builder().build(),
                parquet::ArrowWriterProperties::Builder().store_schema()->build())
                .ok());
    REQUIRE(output->Close().ok());

    // The entry did survive the rewrite, or this proves nothing.
    const auto footer = parquet::ParquetFileReader::OpenFile(rewritten.path())->metadata();
    REQUIRE(footer->key_value_metadata()->Contains("ibex.file_ordering"));
    CHECK(describe(ext::parquet::read(rewritten.path()).ordering()) == "-");
}

TEST_CASE("A malformed Parquet ordering entry is no claim", "[parquet][ordering]") {
    const auto schema = arrow::schema({arrow::field("a", arrow::int64())});
    const auto parsed = [&](const std::string& entry) {
        const TempParquet file;
        const auto properties =
            parquet::WriterProperties::Builder().created_by(std::string{kFileCreatedBy})->build();
        const auto output = arrow::io::FileOutputStream::Open(file.path()).ValueOrDie();
        const auto node = parquet::schema::GroupNode::Make(
            "schema", parquet::Repetition::REQUIRED,
            {parquet::schema::PrimitiveNode::Make("a", parquet::Repetition::REQUIRED,
                                                  parquet::Type::INT64)});
        auto writer = parquet::ParquetFileWriter::Open(
            output, std::static_pointer_cast<parquet::schema::GroupNode>(node), properties,
            arrow::key_value_metadata({"ibex.file_ordering"}, {entry}));
        writer->Close();
        REQUIRE(output->Close().ok());
        const auto metadata = parquet::ParquetFileReader::OpenFile(file.path())->metadata();
        return describe(parquet_file_ordering(*metadata, *schema));
    };
    CHECK(parsed("0;0:asc") == "a asc");
    CHECK(parsed("0;0:desc_nulls_first") == "a desc nulls first");
    for (const char* entry :
         {"", ";", "0", "0;", "1;0:asc", "0;1:asc", "0;-1:asc", "0;a:asc", "0;0:", "0;0:as",
          "0;0:ascending", "0;0:asc_nulls_last", "0;0:asc,1:asc", "0;0:asc,x"}) {
        INFO("entry: '" << entry << "'");
        CHECK(parsed(entry) == "-");
    }
}

TEST_CASE("Whether a script is accepted does not depend on a file's ordering",
          "[parquet][ordering]") {
    const TempParquet file;
    ext::parquet::write(pair_table({1, 1, 2}, {1, 2, 3}, by_a_b()), file.path(), "zstd", 3, 2);
    const std::string left = "Table { a = [1, 2] }";
    const auto direct = run(file.path(), left + " join file() on a take first;");
    REQUIRE_FALSE(direct.has_value());
    CHECK(direct.error().contains("only the file"));
    // An aggregate that streams over the sorted rows passes the claim on.
    const auto grouped =
        run(file.path(), left + " join file()[select { s = sum(b) }, by a] on a take first;");
    CHECK_FALSE(grouped.has_value());
    const auto ordered = run(file.path(), left + " join file()[order { a, b }] on a take first;");
    INFO((ordered.has_value() ? std::string{} : ordered.error()));
    REQUIRE(ordered.has_value());
    CHECK(ordered->rows() == 2);
}
