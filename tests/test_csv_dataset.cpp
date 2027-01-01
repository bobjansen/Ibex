// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A folder of CSV files reads as the one file with the same rows.

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <csv.hpp>
#include <filesystem>
#include <fstream>
#include <ios>
#include <iterator>
#include <random>
#include <string>
#include <string_view>
#include <system_error>
#include <variant>
#include <vector>

namespace {

using namespace ibex;
using Catch::Matchers::ContainsSubstring;
using runtime::Table;
namespace fs = std::filesystem;

/// The size of the ranges that a worker parses, or the usual one.
void set_range_bytes(const char* value) {
    constexpr const char* kName = "IBEX_CSV_PARALLEL_RANGE_BYTES";
#ifdef _WIN32
    _putenv_s(kName, value == nullptr ? "" : value);
#else
    if (value == nullptr) {
        ::unsetenv(kName);
    } else {
        ::setenv(kName, value, 1);
    }
#endif
}

class Folder {
   public:
    Folder()
        : root_(fs::temp_directory_path() /
                ("ibex_csv_dataset_" + std::to_string(std::random_device{}()))) {
        fs::create_directories(root_);
    }
    Folder(const Folder&) = delete;
    Folder(Folder&&) = delete;
    auto operator=(const Folder&) -> Folder& = delete;
    auto operator=(Folder&&) -> Folder& = delete;
    ~Folder() {
        std::error_code ignored;
        fs::remove_all(root_, ignored);
    }
    [[nodiscard]] auto path(const std::string& name = "") const -> std::string {
        return (root_ / name).generic_string();
    }
    void add(const std::string& name, std::string_view text) const {
        fs::create_directories((root_ / name).parent_path());
        std::ofstream(root_ / name, std::ios::binary) << text;
    }

   private:
    fs::path root_;
};

/// The types, names and values of `table`, and the order of its dictionaries.
auto shown(const Table& table, const Folder& scratch) -> std::string {
    std::string out;
    for (const auto& column : table.columns) {
        out += column.name + ":" + std::to_string(column.column->index());
        if (const auto* cat = std::get_if<Column<Categorical>>(column.column.get())) {
            for (const auto& label : cat->dictionary()) {
                out += "|" + label;
            }
        }
        for (std::size_t row = 0; row < table.rows(); ++row) {
            out += runtime::is_null(column, row) ? '0' : '1';
        }
        out += '\n';
    }
    const auto file = scratch.path("shown.txt");
    ext::csv::write(table, file);
    std::ifstream in(file, std::ios::binary);
    out.append(std::istreambuf_iterator<char>(in), {});
    return out;
}

auto read(const std::string& path, const std::vector<std::string>& nulls = {},
          std::string_view schema = "", bool has_header = true) -> Table {
    Column<std::string> tokens;
    for (const auto& token : nulls) {
        tokens.push_back(token);
    }
    return ext::csv::read(path, tokens, ",", has_header, schema);
}

auto ints(const Table& table, const char* name) -> std::vector<std::int64_t> {
    const auto* column = std::get_if<Column<std::int64_t>>(table.find(name));
    REQUIRE(column != nullptr);
    return {column->begin(), column->end()};
}

}  // namespace

TEST_CASE("A folder of CSV files reads as one file with the same rows", "[csv][dataset]") {
    const Folder scratch;
    for (unsigned seed = 0; seed < 60; ++seed) {
        std::mt19937 random(seed);
        const Folder folder;
        const auto pick = [&](unsigned n) { return static_cast<std::size_t>(random() % n); };
        // Each column begins to hold something else at some row, if at all.
        const std::size_t rows = 1 + pick(seed % 5 == 0 ? 3000 : 60);
        const std::size_t decimals = pick(static_cast<unsigned>(rows) * 2);
        const std::size_t words = pick(static_cast<unsigned>(rows) * 2);
        const std::string header = "whole,late_decimal,late_word,word,quoted,gaps\n";
        const std::size_t files = 1 + pick(7);
        std::string whole = header;
        std::size_t row = 0;
        for (std::size_t file = 0; file < files; ++file) {
            const std::size_t end = file + 1 == files ? rows : row + pick(40);
            std::string text = header;
            const std::size_t begin = text.size();
            for (; row < std::min(end, rows); ++row) {
                const auto n = std::to_string(random() % 1000);
                text.append(n).append(",").append(n).append(row >= decimals ? ".5," : ",");
                text.append(row >= words ? "w" : "").append(n).append(",k");
                text.append(std::to_string(random() % 4)).append(R"(,"a "")").append(n);
                text.append("\"\",\nb\",").append(random() % 3 == 0 ? "" : n).append("\n");
            }
            if (random() % 4 == 0 && text.size() > begin) {
                text.pop_back();  // no newline at the end
            }
            whole.append(text, begin);
            if (!whole.ends_with('\n')) {
                whole += '\n';
            }
            folder.add("part-" + std::to_string(file) + ".csv", text);
        }
        scratch.add("whole.csv", whole);
        INFO("seed " << seed);
        set_range_bytes(seed % 2 == 0 ? "199" : nullptr);
        for (const auto& nulls : {std::vector<std::string>{}, {"<empty>", "7"}}) {
            CHECK(shown(read(folder.path(), nulls), scratch) ==
                  shown(read(scratch.path("whole.csv"), nulls), scratch));
        }
        const std::string schema = "whole:double,gaps:str,word:cat";
        CHECK(shown(read(folder.path(), {}, schema), scratch) ==
              shown(read(scratch.path("whole.csv"), {}, schema), scratch));
    }
    set_range_bytes(nullptr);
}

TEST_CASE("Folders of CSV files may differ in the order of columns", "[csv][dataset]") {
    const Folder folder;
    folder.add("a.csv", "x,y,z\n1,one,a\n2,two,b\n");
    folder.add("b.csv", "z,x,y\nc,3,three\n");
    folder.add("c.csv", "y,z,x\n");    // no rows
    folder.add("d.csv", "");           // nothing at all
    folder.add("e.txt", "no such\n");  // not a CSV file
    const auto table = read(folder.path());
    REQUIRE(table.columns.size() == 3);
    CHECK(table.columns[2].name == "z");
    CHECK(ints(table, "x") == std::vector<std::int64_t>{1, 2, 3});
    const Folder scratch;
    scratch.add("whole.csv", "x,y,z\n1,one,a\n2,two,b\n3,three,c\n");
    CHECK(shown(table, scratch) == shown(read(scratch.path("whole.csv")), scratch));
    // A number that turns out to be text is read a second time.
    folder.add("f.csv", "z,x,y\nd,four,4\n");
    const auto again = read(folder.path());
    scratch.add("whole.csv", "x,y,z\n1,one,a\n2,two,b\n3,three,c\nfour,4,d\n");
    CHECK(shown(again, scratch) == shown(read(scratch.path("whole.csv")), scratch));
}

TEST_CASE("Folders of CSV files must have the same columns", "[csv][dataset]") {
    const Folder folder;
    folder.add("a.csv", "x,y\n1,2\n");
    folder.add("b.csv", "x\n1\n");
    CHECK_THROWS_WITH(read(folder.path()), ContainsSubstring("b.csv' has no column 'y', which"));
    folder.add("b.csv", "x,y,z\n1,2,3\n");
    CHECK_THROWS_WITH(read(folder.path()), ContainsSubstring("a.csv' has no column 'z', which"));
    CHECK_THROWS_WITH(read(folder.path(), {}, "", false), ContainsSubstring("has 3 columns"));
    CHECK_THROWS_WITH(read(folder.path("none*")), ContainsSubstring("no CSV files in"));
}

TEST_CASE("CSV files without a header and without rows", "[csv][dataset]") {
    const Folder folder;
    folder.add("a.csv", "1,2\n");
    folder.add("b.csv", "");
    folder.add("c.csv", "3,4");
    CHECK(ints(read(folder.path(), {}, "", false), "col1") == std::vector<std::int64_t>{1, 3});
    const Folder empty;
    empty.add("year=2026/a.csv", "x,y\n");
    const auto table = read(empty.path());
    CHECK(table.rows() == 0);
    REQUIRE(table.columns.size() == 3);
    CHECK(ints(table, "year").empty());
}

TEST_CASE("Folder names give columns beside those of CSV files", "[csv][dataset]") {
    const Folder folder;
    folder.add("year=2025/day=2025-12-31/venue=X/a.csv", "x\n1\n2\n");
    folder.add("year=2026/day=2026-01-01/venue=New%20York/a.csv", "x\n3\n");
    folder.add("year=2026/day=2026-01-02/venue=__HIVE_DEFAULT_PARTITION__/a.csv", "x\n4\n");
    const auto table = read(folder.path());
    REQUIRE(table.columns.size() == 4);
    CHECK(ints(table, "x") == std::vector<std::int64_t>{1, 2, 3, 4});
    CHECK(ints(table, "year") == std::vector<std::int64_t>{2025, 2025, 2026, 2026});
    CHECK(std::holds_alternative<Column<Date>>(*table.find("day")));
    const auto* venue = std::get_if<Column<Categorical>>(table.find("venue"));
    REQUIRE(venue != nullptr);
    CHECK((*venue)[2] == "New York");
    CHECK(runtime::is_null(*table.find_entry("venue"), 3));
    CHECK_FALSE(runtime::is_null(*table.find_entry("venue"), 1));
    // A narrower path has the same columns.
    CHECK(ints(read(folder.path("year=2026/*/*/*.csv")), "year").size() == 2);
    // A declared type, but only one that names the column.
    CHECK(std::holds_alternative<Column<std::string>>(
        *read(folder.path(), {}, "year:str").find("year")));
    CHECK(ints(read(folder.path(), {}, "int,str"), "year").size() == 4);
    CHECK_THROWS_WITH(read(folder.path(), {}, "venue:int"), ContainsSubstring("column 'venue'"));
}

TEST_CASE("A CSV column that is also in the folder names must agree", "[csv][dataset]") {
    const Folder folder;
    folder.add("month=01/a.csv", "month,x\n1,1\n1,2\n");
    folder.add("month=02/a.csv", "month,x\n2,3\n");
    const auto table = read(folder.path());
    CHECK(table.columns.size() == 2);
    CHECK(ints(table, "month") == std::vector<std::int64_t>{1, 1, 2});
    folder.add("month=02/b.csv", "month,x\n2,3\n3,4\n");
    CHECK_THROWS_WITH(read(folder.path()),
                      ContainsSubstring("has other values in") && ContainsSubstring("b.csv"));
    const Folder text;
    text.add("venue=X/a.csv", "venue,x\nX,1\n");
    text.add("venue=Y/a.csv", "venue,x\nZ,1\n");
    CHECK_THROWS_WITH(read(text.path()), ContainsSubstring("which is Y"));
}

TEST_CASE("Errors in a folder of CSV files name the file", "[csv][dataset]") {
    const Folder folder;
    folder.add("a.csv", "x\n1\n");
    folder.add("b.csv", "x\n1\ntwo\n");
    CHECK_THROWS_WITH(read(folder.path(), {}, "x:int"),
                      ContainsSubstring("failed to parse as i64") && ContainsSubstring("b.csv"));
    folder.add("c.csv.gz", std::string_view("\x1f\x8b\x08\x00zzzzzzzzzzzzzzzzzzz", 23));
    CHECK_THROWS_WITH(read(folder.path()), ContainsSubstring("c.csv.gz' is a gzip file, and"));
}

TEST_CASE("CSV files may have names outside ASCII", "[csv][dataset]") {
    // Names are UTF-8, also on Windows, where the system's own are not.
    const Folder scratch;
    const std::string name =
        "venue=caf\xC3\xA9/donn\xC3\xA9"
        "es.csv";
    scratch.add("plain.csv", "id\n1\n2\n");
    ext::csv::write(read(scratch.path("plain.csv")), scratch.path() + "/trades/" + name);
    CHECK(ints(read(scratch.path() + "/trades/" + name), "id") == std::vector<std::int64_t>{1, 2});
    const auto folder = read(scratch.path("trades"));
    CHECK(ints(folder, "id") == std::vector<std::int64_t>{1, 2});
    CHECK(folder.find("venue") != nullptr);
    ibex::csv::detail::CsvReadOptions options;
    options.schema = ibex::csv::detail::csv_parse_schema("id:int");
    const auto lazy = ibex::csv::detail::csv_lazy_read(scratch.path() + "/trades/" + name, options);
    REQUIRE(lazy.has_value());
    CHECK(*lazy != nullptr);
}
