// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A folder of Parquet files reads as the one file with the same rows.

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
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
#include <random>
#include <ranges>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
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

/// `table` with each text column as String: files number their texts differently.
auto with_plain_text(const Table& table) -> Table {
    Table out;
    for (const auto& entry : table.columns) {
        const auto* codes = std::get_if<Column<Categorical>>(entry.column.get());
        if (codes == nullptr) {
            out.add_column_from(entry.name, entry);
            continue;
        }
        const auto* validity = entry.validity.has_value() ? &*entry.validity : nullptr;
        Column<std::string> texts;
        for (std::size_t row = 0; row < codes->size(); ++row) {
            const bool is_null = validity != nullptr && !(*validity)[row];
            texts.push_back(is_null ? std::string_view{} : (*codes)[row]);
        }
        if (validity != nullptr) {
            out.add_column(entry.name, std::move(texts), *validity);
        } else {
            out.add_column(entry.name, std::move(texts));
        }
    }
    return out;
}

void check_same(const Table& expected, const Table& actual) {
    CHECK(expected.rows() == actual.rows());
    if (auto mismatch = runtime::compare_tables(with_plain_text(expected), with_plain_text(actual));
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
