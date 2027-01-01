// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// `parquet::write` with `by`: a table divided over folders, which `parquet::read`
// reads as the same table.

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_compare.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "../libs/parquet/parquet.hpp"

namespace {

using namespace ibex;
using Catch::Matchers::ContainsSubstring;
using ext::parquet::DividedWriter;
using runtime::Table;
namespace fs = std::filesystem;

class Folder {
   public:
    Folder()
        : root_(fs::temp_directory_path() /
                ("ibex_parquet_divided_" + std::to_string(std::random_device{}()))) {}
    Folder(const Folder&) = delete;
    Folder(Folder&&) = delete;
    auto operator=(const Folder&) -> Folder& = delete;
    auto operator=(Folder&&) -> Folder& = delete;
    ~Folder() {
        std::error_code ignored;
        fs::remove_all(root_, ignored);
    }
    [[nodiscard]] auto path(const std::string& name = "") const -> std::string {
        return (name.empty() ? root_ : root_ / name).generic_string();
    }
    /// All files and folders below it, also the hidden ones.
    [[nodiscard]] auto names() const -> std::set<std::string> {
        std::set<std::string> out;
        if (fs::exists(root_)) {
            for (const auto& entry : fs::recursive_directory_iterator(root_)) {
                if (!entry.is_directory()) {
                    out.insert(entry.path().lexically_relative(root_).generic_string());
                }
            }
        }
        return out;
    }

   private:
    fs::path root_;
};

auto names_of(std::initializer_list<std::string_view> names) -> Column<std::string> {
    Column<std::string> out;
    for (const auto name : names) {
        out.push_back(name);
    }
    return out;
}

auto write(const Table& table, const std::string& path, std::initializer_list<std::string_view> by,
           std::string_view existing = "error") -> std::int64_t {
    return ext::parquet::write(table, path, "zstd", 3, 1000, true, names_of(by), existing);
}

auto read(const std::string& path) -> Table {
    return ext::parquet::read(path);
}

/// `table` with its rows in the order of column `id`, which holds 0, 1, and so on.
auto by_id(const Table& table) -> Table {
    const auto& id = std::get<Column<std::int64_t>>(*table.find("id"));
    std::vector<std::size_t> rows(id.size());
    for (std::size_t row = 0; row < rows.size(); ++row) {
        rows.at(static_cast<std::size_t>(id[row])) = row;
    }
    Table out;
    for (const auto& column : table.columns) {
        runtime::ValidityBitmap validity(rows.size(), true);
        for (std::size_t i = 0; i < rows.size(); ++i) {
            validity.set(i, !runtime::is_null(column, rows[i]));
        }
        std::visit(
            [&]<typename C>(const C& values) {
                using Out = std::conditional_t<std::is_same_v<C, Column<Categorical>>,
                                               Column<std::string>, C>;
                Out some;
                for (const auto row : rows) {
                    if (runtime::is_null(column, row)) {
                        some.push_back({});  // what is below a null does not matter
                    } else {
                        some.push_back(values[row]);
                    }
                }
                out.add_column(column.name, std::move(some), std::move(validity));
            },
            *column.column);
    }
    return out;
}

/// Every type, with nulls in the columns that divide and in the others.
auto rows_of(std::size_t rows, unsigned seed) -> Table {
    std::mt19937 random(seed);
    const std::vector<std::string> venues = {"X",    "New York", "a/b=c%20",  "_hidden",
                                             ".dot", "tail.",    "caf\u00e9", "tail "};
    Column<std::int64_t> id;
    Column<double> price;
    Column<std::string> note;
    Column<Categorical> sym(std::vector<std::string>{"p", "q", "unused"});
    Column<Timestamp> at;
    Column<std::int64_t> year;
    Column<Date> day;
    Column<std::string> venue;
    runtime::ValidityBitmap has_price(rows, true);
    runtime::ValidityBitmap has_year(rows, true);
    runtime::ValidityBitmap has_venue(rows, true);
    for (std::size_t row = 0; row < rows; ++row) {
        id.push_back(static_cast<std::int64_t>(row));
        price.push_back(static_cast<double>(random() % 1000) / 8);
        note.push_back("n" + std::to_string(random() % 1000));
        sym.push_back(random() % 2 == 0 ? "p" : "q");
        at.push_back(Timestamp{static_cast<std::int64_t>(random())});
        year.push_back(static_cast<std::int64_t>(random() % 3) - 1);
        day.push_back(Date{static_cast<std::int32_t>(20'000 + (random() % 2))});
        venue.push_back(venues[random() % venues.size()]);
        has_price.set(row, random() % 5 != 0);
        has_year.set(row, random() % 9 != 0);
        has_venue.set(row, random() % 9 != 0);
    }
    Table out;
    out.add_column("id", std::move(id));
    out.add_column("price", std::move(price), std::move(has_price));
    out.add_column("note", std::move(note));
    out.add_column("sym", std::move(sym));
    out.add_column("at", std::move(at));
    out.add_column("year", std::move(year), std::move(has_year));
    out.add_column("day", std::move(day));
    out.add_column("venue", std::move(venue), std::move(has_venue));
    return out;
}

void check_same(const Table& expected, const Table& actual) {
    const auto mismatch = runtime::compare_tables(by_id(expected), by_id(actual));
    INFO((mismatch ? mismatch->message() : std::string{}));
    CHECK_FALSE(mismatch.has_value());
}

auto small(std::initializer_list<std::int64_t> ids, std::initializer_list<std::int64_t> years)
    -> Table {
    Table out;
    Column<std::int64_t> id;
    Column<std::int64_t> year;
    for (const auto value : ids) {
        id.push_back(value);
    }
    for (const auto value : years) {
        year.push_back(value);
    }
    out.add_column("id", std::move(id));
    out.add_column("year", std::move(year));
    return out;
}

auto ids(const Table& table) -> std::vector<std::int64_t> {
    const auto& id = std::get<Column<std::int64_t>>(*table.find("id"));
    return {id.begin(), id.end()};
}

}  // namespace

TEST_CASE("parquet divided: reading gives the same table", "[parquet][divided]") {
    for (const std::size_t rows : {1U, 50U, 20'000U}) {
        const Table table = rows_of(rows, static_cast<unsigned>(rows));
        const Folder folder;
        CHECK(write(table, folder.path(), {"year", "day", "venue"}) ==
              static_cast<std::int64_t>(rows));
        check_same(table, read(folder.path()));
        for (const auto& name : folder.names()) {
            CHECK(name.ends_with("/part-0000.parquet"));  // and nothing is left behind
        }
        const Folder one;
        write(table, one.path(), {"day"});
        check_same(table, [&] {
            // The folder column comes last.
            const Table back = read(one.path());
            Table out;
            for (const auto& column : table.columns) {
                out.add_column_from(column.name, *back.find_entry(column.name));
            }
            return out;
        }());
    }
}

TEST_CASE("parquet divided: a table in parts may give several files", "[parquet][divided]") {
    const Table table = rows_of(5000, 7);
    const Folder folder;
    {
        DividedWriter writer(folder.path(), {"day", "year"}, false, {.held_rows = 1500});
        std::vector<Table> parts(5);
        for (std::size_t part = 0; part < parts.size(); ++part) {
            for (const auto& column : table.columns) {
                runtime::ValidityBitmap validity(1000, true);
                std::visit(
                    [&]<typename C>(const C& values) {
                        C some;
                        if constexpr (std::is_same_v<C, Column<Categorical>>) {
                            // Each part has its own dictionary.
                            some = C(std::vector<std::string>{part % 2 == 0 ? "q" : "p"});
                        }
                        for (std::size_t i = 0; i < 1000; ++i) {
                            const auto row = (part * 1000) + i;
                            some.push_back(values[row]);
                            validity.set(i, !runtime::is_null(column, row));
                        }
                        parts[part].add_column(column.name, std::move(some), std::move(validity));
                    },
                    *column.column);
            }
            writer.push(std::move(parts[part]));
        }
        CHECK(writer.finish() == 5000);
    }
    CHECK(folder.names().contains("day=2024-10-04/year=1/part-0000.parquet"));
    CHECK(folder.names().contains("day=2024-10-04/year=1/part-0002.parquet"));
    CHECK_FALSE(folder.names().contains("day=2024-10-04/year=1/part-0003.parquet"));
    const Table back = read(folder.path());
    Table ordered;
    for (const auto& column : table.columns) {
        ordered.add_column_from(column.name, *back.find_entry(column.name));
    }
    check_same(table, ordered);
}

TEST_CASE("parquet divided: files that are there are kept unless replaced", "[parquet][divided]") {
    const Folder folder;
    write(small({0, 1, 2}, {2024, 2025, 2026}), folder.path(), {"year"});
    const auto before = folder.names();
    CHECK_THROWS_WITH(write(small({9}, {2027}), folder.path(), {"year"}),
                      ContainsSubstring("there are files in") && ContainsSubstring("replace"));
    CHECK(folder.names() == before);

    // Only the folders that the new rows are in.
    write(small({7, 8, 9}, {2026, 2027, 2026}), folder.path(), {"year"}, "replace");
    CHECK(ids(read(folder.path())) == std::vector<std::int64_t>{0, 1, 7, 9, 8});

    // A file with another name in a folder that is written is replaced as well, and
    // so is a folder whose name says the same number.
    fs::rename(folder.path("year=2026"), folder.path("year=02026"));
    fs::copy_file(folder.path("year=2025/part-0000.parquet"),
                  folder.path("year=2025/other.parquet"));
    write(small({3, 4}, {2025, 2026}), folder.path(), {"year"}, "replace");
    CHECK(ids(read(folder.path())) == std::vector<std::int64_t>{0, 3, 4, 8});

    // Files that are divided in another way would make the folder unreadable.
    ext::parquet::write(small({1}, {1}), folder.path("loose.parquet"));
    CHECK_THROWS_WITH(write(small({3}, {2025}), folder.path(), {"year"}, "replace"),
                      ContainsSubstring("loose.parquet' is not in folders by the same columns"));
    fs::remove(folder.path("loose.parquet"));
    CHECK_THROWS_WITH(write(small({3}, {2025}), folder.path(), {"id"}, "replace"),
                      ContainsSubstring("is not in folders by the same columns"));
}

TEST_CASE("parquet divided: an error leaves what was there", "[parquet][divided]") {
    const Folder folder;
    write(small({0, 1}, {2024, 2025}), folder.path(), {"year"});
    const auto before = folder.names();
    {
        DividedWriter writer(folder.path(), {"year"}, true, {});
        writer.push(small({5}, {2024}));
        // Not finished, as when the query fails.
    }
    CHECK(folder.names() == before);
    CHECK(ids(read(folder.path())) == std::vector<std::int64_t>{0, 1});

    // A file where a folder must come: the one that moved already goes back.
    std::ofstream(folder.path("year=2026")) << "in the way";
    CHECK_THROWS(write(small({5, 6}, {2024, 2026}), folder.path(), {"year"}, "replace"));
    CHECK(ids(read(folder.path())) == std::vector<std::int64_t>{0, 1});
    fs::remove(folder.path("year=2026"));
    // A folder where a file must come fails only when 2024 has been replaced.
    fs::create_directories(folder.path("year=2026/part-0000.parquet/x"));
    CHECK_THROWS(write(small({5, 6}, {2024, 2026}), folder.path(), {"year"}, "replace"));
    CHECK(ids(read(folder.path())) == std::vector<std::int64_t>{0, 1});
    fs::remove_all(folder.path("year=2026"));
    CHECK(folder.names() == before);

    const Folder none;
    CHECK_THROWS(write(small({1}, {1}), none.path(), {"month"}));
    CHECK_FALSE(fs::exists(none.path()));
}

TEST_CASE("parquet divided: what cannot be written is an error", "[parquet][divided]") {
    const Folder folder;
    const auto path = folder.path();
    const Table table = rows_of(20, 1);
    CHECK_THROWS_WITH(write(table, path, {"nope"}), ContainsSubstring("no such column"));
    CHECK_THROWS_WITH(write(table, path, {"year", "year"}), ContainsSubstring("twice"));
    CHECK_THROWS_WITH(write(table, path, {"price"}), ContainsSubstring("cannot divide by"));
    CHECK_THROWS_WITH(write(table, path, {"at"}), ContainsSubstring("cannot divide by"));
    CHECK_THROWS_WITH(write(small({1}, {1}), path, {"id", "year"}),
                      ContainsSubstring("none are left"));
    CHECK_THROWS_WITH(write(table, "s3://bucket/x", {"year"}), ContainsSubstring("local folder"));
    CHECK_THROWS_WITH(write(table, path, {"year"}, "append"), ContainsSubstring("`existing`"));
    CHECK_THROWS_WITH(write(table, path, {}, "replace"), ContainsSubstring("`existing` is for"));
    Table empty_text = small({1}, {1});
    empty_text.add_column("venue", names_of({""}));
    CHECK_THROWS_WITH(write(empty_text, path, {"venue"}), ContainsSubstring("empty text"));
    Table many;
    Column<std::int64_t> id;
    for (std::int64_t i = 0; i < 10'001; ++i) {
        id.push_back(i);
    }
    many.add_column("x", id);
    many.add_column("id", std::move(id));
    CHECK_THROWS_WITH(write(many, path, {"id"}), ContainsSubstring("more than 10000 folders"));
    CHECK_FALSE(fs::exists(path));
    std::ofstream(path) << "a file";
    CHECK_THROWS_WITH(write(table, path, {"year"}), ContainsSubstring("is a file"));
}

TEST_CASE("parquet divided: each folder keeps the order of the rows", "[parquet][divided]") {
    Table table = small({0, 1, 2, 3, 4, 5}, {1, 1, 2, 1, 2, 2});
    table.set_properties(runtime::TableProperties::sorted_by({{.name = "id", .ascending = true}}));
    const Folder folder;
    write(table, folder.path(), {"year"});
    const Table part = read(folder.path("year=2/part-0000.parquet"));
    CHECK(ids(part) == std::vector<std::int64_t>{2, 4, 5});
    CHECK(part.find("year") == nullptr);
    const auto& ordering = part.ordering();
    CHECK((ordering.has_value() && ordering->front().name == "id"));
}

TEST_CASE("parquet divided: values that differ only in case", "[parquet][divided]") {
    Table table = small({0, 1}, {1, 2});
    table.add_column("venue", names_of({"x", "X"}));
    const Folder folder;
    // On a file system that does not tell them apart this is an error, not a mixture.
    try {
        write(table, folder.path(), {"venue"});
        CHECK(read(folder.path()).rows() == 2);
    } catch (const std::runtime_error& error) {
        CHECK_THAT(error.what(), ContainsSubstring("upper from lower case"));
    }
}
