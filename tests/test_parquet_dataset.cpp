// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A folder of Parquet files reads as the one file with the same rows.

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/repl/repl.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/lazy_table.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/table_compare.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <expected>
#include <filesystem>
#include <optional>
#include <random>
#include <ranges>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "../libs/parquet/parquet.hpp"

namespace {

using namespace ibex;
using runtime::Table;
namespace fs = std::filesystem;

class TempFolder {
   public:
    TempFolder()
        : root_(fs::temp_directory_path() /
                ("ibex_parquet_dataset_" + std::to_string(std::random_device{}()))) {
        fs::create_directories(root_);
    }
    TempFolder(const TempFolder&) = delete;
    TempFolder(TempFolder&&) = delete;
    auto operator=(const TempFolder&) -> TempFolder& = delete;
    auto operator=(TempFolder&&) -> TempFolder& = delete;
    ~TempFolder() {
        std::error_code ignored;
        fs::remove_all(root_, ignored);
    }
    [[nodiscard]] auto path(const std::string& name = "") const -> std::string {
        return (root_ / name).string();
    }
    /// Write `table` as file `name`.
    void add(const std::string& name, const Table& table, std::int64_t row_group = 1000) const {
        fs::create_directories((root_ / name).parent_path());
        ext::parquet::write(table, path(name), "zstd", 3, row_group);
    }

   private:
    fs::path root_;
};

constexpr std::size_t kRows = 20'000;

/// Rows [begin, end) of a table with sorted, random, repeated and missing values. The
/// texts in `sym` change along the table, so files have different dictionaries.
auto rows_of(std::size_t begin, std::size_t end) -> Table {
    Column<std::int64_t> id;
    Column<std::int64_t> key;
    Column<double> price;
    Column<double> holes;
    Column<std::string> sym;
    Column<std::string> note;
    Column<std::string> gaps;
    Column<bool> flag;
    Column<Date> day;
    Column<Timestamp> at;
    runtime::ValidityBitmap has_price(end - begin, true);
    runtime::ValidityBitmap has_text(end - begin, true);
    for (std::size_t row = begin; row < end; ++row) {
        std::mt19937_64 random(row);
        id.push_back(static_cast<std::int64_t>(row));
        key.push_back(static_cast<std::int64_t>(random() % 5000));
        price.push_back(static_cast<double>(random() % 1000) / 8.0);
        holes.push_back(static_cast<double>(random() % 1000));
        if (random() % 5 == 0) {
            has_price.set(row - begin, false);
        }
        sym.push_back("s" + std::to_string((row / 4000) + (random() % 4)));
        note.push_back("note " + std::to_string(random() % 100'000));
        gaps.push_back("g" + std::to_string(random() % 9));
        if (random() % 7 == 0) {
            has_text.set(row - begin, false);
        }
        flag.push_back(random() % 3 == 0);
        day.push_back(Date{static_cast<std::int32_t>(20'000 + (row / 500))});
        at.push_back(Timestamp{static_cast<std::int64_t>(row) * 1'000'000'000});
    }
    Table table;
    table.add_column("id", std::move(id));
    table.add_column("key", std::move(key));
    table.add_column("price", std::move(price));
    table.add_column("holes", std::move(holes), std::move(has_price));
    table.add_column("sym", std::move(sym));
    table.add_column("note", std::move(note));
    table.add_column("gaps", std::move(gaps), std::move(has_text));
    table.add_column("flag", std::move(flag));
    table.add_column("day", std::move(day));
    table.add_column("at", std::move(at));
    return table;
}

void split(const TempFolder& folder, const std::string& name, std::size_t files) {
    const std::size_t rows = (kRows + files - 1) / files;
    for (std::size_t i = 0; i < files; ++i) {
        std::string file = name;
        file.append("/part-").append(std::to_string(1000 + i)).append(".parquet");
        folder.add(file, rows_of(std::min(kRows, i * rows), std::min(kRows, (i + 1) * rows)));
    }
}

/// The conditions of `t[filter ...]`.
auto conjuncts(const std::string& filter) -> std::vector<ir::Expr> {
    if (filter.empty()) {
        return {};
    }
    auto parsed = parser::parse("t[filter " + filter + "];");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    REQUIRE((*lowered)->kind() == ir::NodeKind::Filter);
    std::vector<ir::Expr> out;
    const auto split = [&](const auto& self, const ir::Expr& expr) -> void {
        const auto* both = std::get_if<ir::LogicalExpr>(&expr.node);
        if (both == nullptr || both->op != ir::LogicalOp::And) {
            out.push_back(expr);
            return;
        }
        self(self, *both->left);
        self(self, *both->right);
    };
    split(split, ir::node_cast<ir::FilterNode>(**lowered).predicate());
    return out;
}

auto context(std::size_t threads) -> runtime::ExecutionContext {
    runtime::ExecutionContext exec;
    exec.parallel_threads = threads;
    exec.parallel_min_rows = 0;
    return exec;
}

/// `table` with each text column as String, as files number their texts differently,
/// and without a bitmap where no row is null.
auto normal(const Table& table) -> Table {
    Table out;
    for (const auto& entry : table.columns) {
        const auto* validity = entry.validity.has_value() ? &*entry.validity : nullptr;
        bool any_null = false;
        for (std::size_t row = 0; validity != nullptr && row < validity->size(); ++row) {
            any_null = any_null || !(*validity)[row];
        }
        runtime::ColumnValue column = *entry.column;
        if (const auto* codes = std::get_if<Column<Categorical>>(entry.column.get())) {
            Column<std::string> texts;
            for (std::size_t row = 0; row < codes->size(); ++row) {
                const bool is_null = any_null && !(*validity)[row];
                texts.push_back(is_null ? std::string_view{} : (*codes)[row]);
            }
            column = std::move(texts);
        }
        if (any_null) {
            out.add_column(entry.name, std::move(column), *validity);
        } else {
            out.add_column(entry.name, std::move(column));
        }
    }
    return out;
}

void check_same(const Table& expected, const Table& actual) {
    CHECK(expected.rows() == actual.rows());
    if (auto mismatch = runtime::compare_tables(normal(expected), normal(actual));
        mismatch.has_value()) {
        FAIL_CHECK(mismatch->message());
    }
}

template <typename T>
auto value_of(std::expected<T, std::string> result) -> T {
    INFO((result.has_value() ? std::string{} : result.error()));
    REQUIRE(result.has_value());
    return std::move(*result);
}

auto error_of(const std::string& path) -> std::string {
    try {
        (void)read_parquet_lazy(path);
    } catch (const std::exception& error) {
        return error.what();
    }
    return "";
}

}  // namespace

TEST_CASE("parquet folder: every read is that of one file", "[parquet][dataset]") {
    const TempFolder folder;
    folder.add("one.parquet", rows_of(0, kRows));
    split(folder, "s1", 1);
    split(folder, "s7", 7);
    split(folder, "s200", 200);

    const std::set<std::string> all{"id",   "key",  "price", "holes", "sym",
                                    "note", "gaps", "flag",  "day",   "at"};
    const std::vector<std::pair<std::string, std::set<std::string>>> reads{
        {"", all},
        {"", {"sym"}},
        {"id >= 4500 && id < 12345", all},
        {"id >= 4500 && id < 12345", {"price", "sym"}},
        {"id >= 7777 && id < 7780", all},
        {"id < 19000", {"id", "holes"}},
        {"id > 50000", all},
        {"key < 40", {"key", "note", "sym"}},
        {R"(day >= date"2024-10-20" && day < date"2024-10-25")", {"id", "sym"}},
        {"sym == \"s2\"", {"id", "gaps"}},
        {"sym == \"s6\" && key < 1000", {"id", "sym"}},
        {"gaps == \"g3\"", {"id"}},
        {R"(note == "note 77" || like(note, "%99%"))", {"id"}},
        {"like(note, \"%123%\")", {"id", "flag"}},
        {"like(note, \"%12%\") && id > 9000 && id < 15000", {"id", "at"}},
        {"holes > 500.0 && flag", {"id", "holes", "gaps"}},
    };
    for (const char* name : {"s1", "s7", "s200"}) {
        for (const auto& [filter, names] : reads) {
            const auto where = conjuncts(filter);
            const auto expected = value_of(read_parquet_lazy(folder.path("one.parquet"))
                                               ->project_where(names, where, context(1)));
            for (const std::size_t threads : {std::size_t{1}, std::size_t{4}}) {
                INFO(name << " with " << threads << " threads, filter " << filter);
                const auto exec = context(threads);
                const auto lazy = read_parquet_lazy(folder.path(name));
                REQUIRE(lazy->rows() == kRows);
                check_same(expected, value_of(lazy->project_where(names, where, exec)));

                std::vector<Table> parts;
                std::size_t rows = 0;
                for (const auto& unit : lazy->scan_units()) {
                    REQUIRE(unit.start == rows);
                    rows += unit.rows;
                    parts.push_back(value_of(lazy->project_where_unit(names, where, unit, exec)));
                    parts.back().logical_rows = parts.back().rows();
                }
                REQUIRE(rows == kRows);
                check_same(expected, value_of(join_dataset_parts(std::move(parts), exec)));
            }
        }
    }
}

TEST_CASE("parquet folder: chosen rows, whole tables and chunks", "[parquet][dataset]") {
    const TempFolder folder;
    folder.add("one.parquet", rows_of(0, kRows));
    split(folder, "s30", 30);
    const auto one = read_parquet_lazy(folder.path("one.parquet"));
    const auto lazy = read_parquet_lazy(folder.path("s30"));

    runtime::Selection some;
    // NOLINTNEXTLINE(bugprone-random-generator-seed,cert-msc51-cpp,cert-msc32-c)
    std::mt19937 random(3);
    for (std::size_t row = 0; row < kRows; row += 1 + (random() % 400)) {
        some.push_back(row);
    }
    const std::set<std::string> names{"id", "sym", "note", "gaps", "flag"};
    for (const std::size_t threads : {std::size_t{1}, std::size_t{4}}) {
        const auto exec = context(threads);
        check_same(value_of(one->project_rows(names, some, exec)),
                   value_of(lazy->project_rows(names, some, exec)));
        CHECK(value_of(lazy->project_rows(names, {}, exec)).rows() == 0);
        lazy->clear_cache();
        check_same(value_of(one->materialize(exec)), value_of(lazy->materialize(exec)));
    }
    const auto whole = ext::parquet::read(folder.path("one.parquet"));
    check_same(whole, ext::parquet::read(folder.path("s30")));
    check_same(whole, ext::parquet::read(folder.path("s30/part-*.parquet")));
    auto chunks = value_of(ChunkedParquetSourceOperator::create(folder.path("s30")));
    check_same(whole, value_of(runtime::MaterializeOperator(std::move(chunks)).run()));
}

TEST_CASE("parquet folder: the filter of a join loses no row", "[parquet][dataset]") {
    const TempFolder folder;
    split(folder, "s30", 30);
    const auto whole = rows_of(0, kRows);
    const auto& key = std::get<Column<std::int64_t>>(*whole.find("key"));
    const auto& id = std::get<Column<std::int64_t>>(*whole.find("id"));
    for (const bool sorted : {false, true}) {
        // Keys all over the table, or only in some files.
        const auto& column = sorted ? id : key;
        const std::int64_t last = sorted ? 6000 : 60;
        runtime::DynamicScanFilter filter;
        filter.ready = true;
        filter.min = 0;
        filter.max = last;
        filter.bloom.emplace(static_cast<std::size_t>(last) + 1);
        for (std::int64_t value = 0; value <= last; ++value) {
            filter.bloom->insert(value);
        }
        std::vector<std::int64_t> expected;
        for (std::size_t row = 0; row < kRows; ++row) {
            if (column[row] <= last) {
                expected.push_back(id[row]);
            }
        }
        const std::string name = sorted ? "id" : "key";
        for (const std::size_t threads : {std::size_t{1}, std::size_t{4}}) {
            const auto lazy = read_parquet_lazy(folder.path("s30"));
            const auto found = value_of(
                lazy->project_where({"id", "key"}, {}, context(threads), nullptr, &filter, &name));
            const auto& ids = std::get<Column<std::int64_t>>(*found.find("id"));
            const auto& keys = std::get<Column<std::int64_t>>(*found.find("key"));
            std::vector<std::int64_t> kept;
            for (std::size_t row = 0; row < found.rows(); ++row) {
                if ((sorted ? ids[row] : keys[row]) <= last) {
                    kept.push_back(ids[row]);
                }
            }
            CHECK(kept == expected);
            CHECK(found.rows() < kRows);
        }
    }
}

TEST_CASE("parquet folder: columns in another order, and empty files", "[parquet][dataset]") {
    const TempFolder folder;
    folder.add("d/0.parquet", rows_of(0, 0));
    folder.add("d/1.parquet", rows_of(0, 3000));
    const auto second = rows_of(3000, 6000);
    Table turned;
    for (const auto& column : std::views::reverse(second.columns)) {
        turned.add_column_from(column.name, column);
    }
    folder.add("d/2.parquet", turned);
    folder.add("d/3.parquet", rows_of(6000, 6000));
    folder.add("one.parquet", rows_of(0, 6000));
    for (const std::size_t threads : {std::size_t{1}, std::size_t{4}}) {
        check_same(
            value_of(read_parquet_lazy(folder.path("one.parquet"))->materialize(context(threads))),
            value_of(read_parquet_lazy(folder.path("d"))->materialize(context(threads))));
    }

    folder.add("none/a.parquet", rows_of(0, 0));
    folder.add("none/b.parquet", rows_of(0, 0));
    const auto none = value_of(read_parquet_lazy(folder.path("none"))->materialize(context(1)));
    CHECK(none.rows() == 0);
    CHECK(none.columns.size() == second.columns.size());
}

TEST_CASE("parquet folder: the footers say what one footer would", "[parquet][dataset]") {
    const TempFolder folder;
    folder.add("one.parquet", rows_of(0, kRows));
    split(folder, "s7", 7);
    const auto one = read_parquet_lazy(folder.path("one.parquet"));
    const auto lazy = read_parquet_lazy(folder.path("s7"));
    REQUIRE(lazy->column_stats().size() == one->column_stats().size());
    for (const auto& [name, stats] : one->column_stats()) {
        INFO(name);
        const auto& joined = lazy->column_stats().at(name);
        CHECK(joined.min == stats.min);
        CHECK(joined.max == stats.max);
        CHECK(joined.null_count == stats.null_count);
    }
}

TEST_CASE("parquet folder: files that do not fit together are an error", "[parquet][dataset]") {
    const TempFolder folder;
    const auto with = [](const char* name, auto column) {
        Table table;
        table.add_column("a", Column<std::int64_t>{1, 2});
        table.add_column(name, std::move(column));
        return table;
    };
    folder.add("name/1.parquet", with("b", Column<double>{1.0, 2.0}));
    folder.add("name/2.parquet", with("c", Column<double>{1.0, 2.0}));
    CHECK(error_of(folder.path("name")).contains("2.parquet' has no column 'b'"));

    folder.add("type/1.parquet", with("b", Column<double>{1.0, 2.0}));
    folder.add("type/2.parquet", with("b", Column<std::string>{"x", "y"}));
    CHECK(error_of(folder.path("type")).contains("column 'b' is String in"));
    CHECK(error_of(folder.path("type")).contains("but Float64 in"));

    folder.add("more/1.parquet", with("b", Column<double>{1.0, 2.0}));
    auto more = with("b", Column<double>{1.0, 2.0});
    more.add_column("c", Column<bool>{true, false});
    folder.add("more/2.parquet", more);
    CHECK(error_of(folder.path("more")).contains("1.parquet' has no column 'c'"));

    fs::create_directories(folder.path("empty"));
    CHECK(error_of(folder.path("empty")).contains("no Parquet files in"));
}

TEST_CASE("parquet folder: a file that changes after opening is an error", "[parquet][dataset]") {
    const TempFolder folder;
    split(folder, "s7", 7);
    const auto lazy = read_parquet_lazy(folder.path("s7"));
    folder.add("s7/part-1003.parquet", rows_of(0, 10));
    const auto changed = lazy->materialize(context(1));
    REQUIRE_FALSE(changed.has_value());
    CHECK(changed.error().contains("part-1003.parquet"));
    CHECK(changed.error().contains("changed"));
    // Opened again, it is read as it is now.
    CHECK(read_parquet_lazy(folder.path("s7"))->rows() < kRows);

    fs::remove(folder.path("s7/part-1004.parquet"));
    CHECK_FALSE(
        read_parquet_lazy(folder.path("s7"))->materialize(context(1)).value().columns.empty());
}

namespace {

/// Rows [begin, end) with the columns that `hive` puts in the folder names.
auto rows_with_folders(std::size_t begin, std::size_t end, std::int64_t year,
                       const std::optional<std::string>& place, Date day) -> Table {
    Table table = rows_of(begin, end);
    const std::size_t rows = end - begin;
    Column<std::int64_t> years;
    Column<std::string> places;
    Column<Date> days;
    for (std::size_t row = 0; row < rows; ++row) {
        years.push_back(year);
        places.push_back(place.value_or(""));
        days.push_back(day);
    }
    table.add_column("year", std::move(years));
    if (place.has_value()) {
        table.add_column("place", std::move(places));
    } else {
        table.add_column("place", std::move(places), runtime::ValidityBitmap(rows, false));
    }
    table.add_column("week", std::move(days));
    return table;
}

/// 24 files below `hive`, and the same rows and columns in `one.parquet`.
void write_hive(const TempFolder& folder) {
    std::vector<Table> parts;
    std::size_t row = 0;
    for (const std::int64_t year : {2024, 2025, 2026}) {
        // In the order of the folder names.
        for (const char* place : {"New%20York", "__HIVE_DEFAULT_PARTITION__", "a", "z=z"}) {
            for (const char* week : {"2026-01-05", "2026-01-12"}) {
                const std::size_t rows = 100 + ((row * 7) % 1500);
                std::string name = "hive/year=" + std::to_string(year);
                name.append("/place=").append(place).append("/week=").append(week);
                folder.add(name + "/0.parquet", rows_of(row, row + rows));
                const std::string text = place;
                const auto shown = text == "New%20York"     ? std::optional<std::string>{"New York"}
                                   : text.starts_with("__") ? std::nullopt
                                                            : std::optional{text};
                parts.push_back(rows_with_folders(
                    row, row + rows, year, shown,
                    Date{std::string_view{week} == "2026-01-05" ? 20'458 : 20'465}));
                parts.back().logical_rows = rows;
                row += rows;
            }
        }
    }
    folder.add("one.parquet", value_of(join_dataset_parts(std::move(parts), context(1))));
}

/// `table` without the parts that `where` rules out, as a planner asks for it.
auto pruned_by(const runtime::LazyTable& table, const std::vector<ir::Expr>& where)
    -> runtime::LazyTable::Pruned {
    auto pruned = table.pruned(where, nullptr);
    if (!pruned.has_value()) {
        throw std::runtime_error("no condition is on a folder column");
    }
    return std::move(*pruned);
}

/// A query on a source, as a planner runs it: whole parts are left out first.
auto pruned_where(const runtime::LazyTable& table, const std::set<std::string>& names,
                  const std::vector<ir::Expr>& where, const runtime::ExecutionContext& exec)
    -> Table {
    const auto pruned = pruned_by(table, where);
    return value_of(pruned.source->project_where(names, pruned.conjuncts, exec));
}

}  // namespace

TEST_CASE("parquet folder: the folder names give columns", "[parquet][dataset]") {
    const TempFolder folder;
    write_hive(folder);
    const auto one = read_parquet_lazy(folder.path("one.parquet"));
    const auto shape = read_parquet_lazy(folder.path("hive"));
    std::set<std::string> all;
    REQUIRE(shape->schema().columns.size() == one->schema().columns.size());
    for (std::size_t i = 0; i < one->schema().columns.size(); ++i) {
        all.insert(one->schema().columns[i].name);
        CHECK(shape->schema().columns[i].name == one->schema().columns[i].name);
    }
    CHECK(shape->column_stats().at("year").min == 2024);
    CHECK(shape->column_stats().at("year").max == 2026);
    CHECK(shape->column_stats().at("place").null_count ==
          one->column_stats().at("place").null_count);

    // The filter, the columns, and whether a folder column decides some of it.
    using Read = std::tuple<std::string, std::set<std::string>, bool>;
    const std::vector<Read> reads{
        {"", all, false},
        {"", {"year"}, false},
        {"", {"place", "id"}, false},
        {"year == 2025", all, true},
        {"year == 2025", {"id"}, true},
        {"year == 2025", {"place"}, true},
        {"year >= 2025 && id < 9000", {"id", "week"}, true},
        {"year == 2031", all, true},
        {"year == 2031 && holes > 5.0", {"id", "place"}, true},
        {R"(place == "New York")", all, true},
        {R"(place != "a" && key < 700)", {"key", "place"}, true},
        {"place is null", {"id", "place"}, true},
        {R"(place is not null && sym == "s2")", {"id"}, true},
        {R"(week == date"2026-01-12" && note == "note 77")", {"id", "week"}, true},
        {R"(year == 2024 || place == "a")", {"id", "year"}, true},
        {"year == 2024 || key < 100", {"id", "year"}, false},
        {"year + key > 6000", {"id", "place"}, false},
        {"id >= 3000 && id < 9000", {"id", "year", "place"}, false},
    };
    for (const auto& [filter, names, by_folder] : reads) {
        const auto where = conjuncts(filter);
        const auto expected = value_of(one->project_where(names, where, context(1)));
        for (const std::size_t threads : {std::size_t{1}, std::size_t{4}}) {
            INFO(threads << " threads, filter " << filter);
            const auto exec = context(threads);
            const auto lazy = read_parquet_lazy(folder.path("hive"));
            check_same(expected, value_of(lazy->project_where(names, where, exec)));
            CHECK(lazy->pruned(where, nullptr).has_value() == by_folder);

            lazy->clear_cache();
            runtime::LazyTablePtr source = lazy;
            auto rest = where;
            if (by_folder) {
                check_same(expected, pruned_where(*lazy, names, where, exec));
                const auto pruned = pruned_by(*lazy, where);
                source = pruned.source;
                rest = pruned.conjuncts;
                CHECK(rest.size() < where.size());
            }
            std::vector<Table> parts;
            for (const auto& unit : source->scan_units()) {
                parts.push_back(value_of(source->project_where_unit(names, rest, unit, exec)));
                parts.back().logical_rows = parts.back().rows();
            }
            if (!parts.empty()) {
                check_same(expected, value_of(join_dataset_parts(std::move(parts), exec)));
            }
        }
    }
    check_same(ext::parquet::read(folder.path("one.parquet")),
               ext::parquet::read(folder.path("hive")));
}

TEST_CASE("parquet folder: a filter on a folder does not read the others", "[parquet][dataset]") {
    const TempFolder folder;
    write_hive(folder);
    const auto lazy = read_parquet_lazy(folder.path("hive"));
    fs::remove_all(folder.path("hive/year=2024"));
    fs::remove_all(folder.path("hive/year=2025"));
    const auto where = conjuncts("year == 2026 && key < 2500");
    const auto expected = value_of(
        read_parquet_lazy(folder.path("one.parquet"))->project_where({"id"}, where, context(1)));
    REQUIRE(expected.rows() > 0);
    for (const std::size_t threads : {std::size_t{1}, std::size_t{4}}) {
        check_same(expected, pruned_where(*lazy, {"id"}, where, context(threads)));
    }
    // Narrowed, as a declared schema does, and narrowed further.
    const auto some = lazy->narrowed({"id", "year"});
    const auto pruned = pruned_by(*some, conjuncts("year == 2026"));
    CHECK(pruned.source->schema().columns.size() == 2);
    CHECK(pruned_by(*pruned.source, conjuncts("year < 2026")).source->rows() == 0);
    CHECK_FALSE(lazy->materialize(context(1)).has_value());
}

TEST_CASE("parquet folder: a query opens only the folders its filters keep", "[parquet][dataset]") {
    const TempFolder folder;
    write_hive(folder);
    const auto run = [&](const std::string& path, const std::string& query, bool cut) {
        std::optional<Table> captured;
        runtime::LazyTablePtr lazy;
        runtime::ExternRegistry registry;
        registry.register_lazy_table(
            "read",
            [&](const runtime::ExternArgs&) -> std::expected<runtime::LazyTablePtr, std::string> {
                if (lazy == nullptr) {
                    lazy = read_parquet_lazy(folder.path(path));
                    if (cut) {  // any read of these files is now an error
                        fs::rename(folder.path("hive/year=2024"), folder.path("away"));
                    }
                }
                return lazy;
            });
        registry.register_scalar_table_consumer(
            "capture", runtime::ScalarKind::Int,
            [&](const Table& table,
                const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
                captured = table;
                return runtime::ExternValue{std::int64_t{0}};
            });
        const std::string script =
            "extern fn read() -> DataFrame from \"x.hpp\";"
            "extern fn capture(df: DataFrame) -> Int from "
            "\"x.hpp\"; let t = read(); capture(" +
            query + ");";
        CHECK(repl::execute_script(script, registry));
        if (cut) {
            fs::rename(folder.path("away"), folder.path("hive/year=2024"));
        }
        REQUIRE(captured.has_value());
        return *captured;
    };
    for (const std::string query : {
             "t[filter year == 2025]",
             "t[filter year > 2024 && id > 8000 && place is null, select { id, week }]",
             "t[filter year > 2024, select { n = count(), s = sum(id) }, by { place }]",
             "t[filter year == 2026][head 3]",
             "t[filter year == 2030, select { n = count() }]",
             // Two parts of one source, and a part of it on either side of a join.
             "t[filter year == 2025, select { key, a = id }] join "
             "t[filter year == 2026, select { key, b = id }] on key",
             "t[filter year == 2025 && id < 6000, select { key, a = id }] semi join "
             "t[filter year == 2026 && holes > 100.0, select { key }] on key",
         }) {
        INFO(query);
        check_same(run("one.parquet", query, false), run("hive", query, true));
    }
    // Here all of the table is read, once.
    const std::string both =
        "t[select { key, a = id }] join t[filter year == 2026, "
        "select { key, b = id }] on key";
    check_same(run("one.parquet", both, false), run("hive", both, false));
}

TEST_CASE("parquet folder: a column in the folder and in the files", "[parquet][dataset]") {
    const TempFolder folder;
    const auto table = [](auto first, Column<double> second) {
        Table out;
        out.add_column("k", std::move(first));
        out.add_column("v", std::move(second));
        return out;
    };
    // As Polars writes them: the column keeps its place.
    folder.add("same/k=1/a.parquet", table(Column<std::int64_t>{1, 1}, {1.0, 2.0}));
    folder.add("same/k=2/a.parquet", table(Column<std::int64_t>{2, 2}, {3.0, 4.0}));
    const auto same = read_parquet_lazy(folder.path("same"));
    CHECK(same->schema().columns.front().name == "k");
    CHECK(same->schema().columns.size() == 2);
    check_same(table(Column<std::int64_t>{1, 1, 2, 2}, {1.0, 2.0, 3.0, 4.0}),
               value_of(same->materialize(context(1))));
    // With every column in memory there is nothing to leave out.
    CHECK_FALSE(same->pruned(conjuncts("k == 2"), nullptr).has_value());
    same->clear_cache();
    CHECK(pruned_where(*same, {"v"}, conjuncts("k == 2"), context(1)).rows() == 2);

    folder.add("other/k=1/a.parquet", table(Column<std::int64_t>{1, 1}, {1.0, 2.0}));
    folder.add("other/k=2/a.parquet", table(Column<std::int64_t>{2, 7}, {3.0, 4.0}));
    CHECK(error_of(folder.path("other")).contains("column 'k' has other values in"));
    CHECK(error_of(folder.path("other")).contains("k=2/a.parquet"));

    folder.add("text/k=x/a.parquet", table(Column<std::int64_t>{1, 1}, {1.0, 2.0}));
    CHECK(error_of(folder.path("text")).contains("its folder says 'x'"));

    // The type is that of the files: text keeps its zero.
    folder.add("zero/k=01/a.parquet", table(Column<std::string>{"01", "01"}, {1.0, 2.0}));
    check_same(table(Column<std::string>{"01", "01"}, {1.0, 2.0}),
               value_of(read_parquet_lazy(folder.path("zero"))->materialize(context(1))));

    // A folder name is no exact Float64, so the files give it.
    folder.add("float/k=1.5/a.parquet", table(Column<double>{1.5, 1.5}, {1.0, 2.0}));
    const auto floats = read_parquet_lazy(folder.path("float"));
    check_same(table(Column<double>{1.5, 1.5}, {1.0, 2.0}),
               value_of(floats->materialize(context(1))));
    CHECK_FALSE(floats->pruned(conjuncts("k > 1.0"), nullptr).has_value());
}
