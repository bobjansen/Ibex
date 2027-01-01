// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// The files and folder columns of a folder or a pattern that is read as one table.

#include <ibex/runtime/dataset_paths.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <variant>
#include <vector>

namespace {

using namespace ibex::dataset;
namespace fs = std::filesystem;

constexpr std::array<std::string_view, 1> kEndings{".parquet"};
constexpr FileKind kParquet{.name = "Parquet", .endings = kEndings};

/// A folder with these (empty) files, removed at the end.
class Tree {
   public:
    Tree(std::initializer_list<std::string_view> files)
        : root_(fs::temp_directory_path() /
                ("ibex_dataset_" + std::to_string(std::random_device{}()))) {
        fs::create_directories(root_);
        for (const auto file : files) {
            const auto path = root_ / detail::to_path(file);
            fs::create_directories(path.parent_path());
            std::ofstream{path}.put('x');
        }
    }
    Tree(const Tree&) = delete;
    Tree(Tree&&) = delete;
    auto operator=(const Tree&) -> Tree& = delete;
    auto operator=(Tree&&) -> Tree& = delete;
    ~Tree() {
        std::error_code ignored;
        fs::remove_all(root_, ignored);
    }

    [[nodiscard]] auto root() const -> const fs::path& { return root_; }
    [[nodiscard]] auto at(std::string_view path) const -> std::string {
        return detail::to_text(root_) + "/" + std::string{path};
    }
    /// The files that `path` stands for, below the root.
    [[nodiscard]] auto files(std::string_view path) const -> std::vector<std::string> {
        const auto found = list_dataset(at(path), kParquet);
        if (!found.has_value()) {
            return {"error: " + found.error()};
        }
        std::vector<std::string> out;
        for (const auto& file : found->files) {
            out.push_back(file.substr(at("").size()));
        }
        return out;
    }
    [[nodiscard]] auto error(std::string_view path) const -> std::string {
        const auto found = list_dataset(at(path), kParquet);
        return found.has_value() ? "" : found.error();
    }

   private:
    fs::path root_;
};

using Names = std::vector<std::string>;

}  // namespace

TEST_CASE("parquet dataset: * and ? in a name", "[parquet][dataset]") {
    CHECK(detail::matches("*.parquet", "a.parquet"));
    CHECK(detail::matches("*", ""));
    CHECK(detail::matches("a*b*c", "a-b-b-c"));
    CHECK(detail::matches("part-??", "part-07"));
    CHECK(detail::matches("caf?", "caf\u00e9"));
    CHECK(detail::matches("*?", "\u00e9"));
    CHECK_FALSE(detail::matches("part-??", "part-7"));
    CHECK_FALSE(detail::matches("*.parquet", "a.parquet.crc"));
    CHECK_FALSE(detail::matches("a*b", "a-b-c"));
    CHECK_FALSE(detail::matches("?", ""));
    CHECK_FALSE(detail::matches("", "a"));
}

TEST_CASE("parquet dataset: a folder is read with its subfolders, in order", "[parquet][dataset]") {
    const Tree tree{"b.parquet",      "a/z.parquet", "a/y/x.PARQUET",  "a-b/z.parquet",
                    "_SUCCESS",       "notes.txt",   ".b.parquet.crc", "_tmp/x.parquet",
                    ".git/x.parquet", "_x.parquet",  ".parquet"};
    const Names all{"a/y/x.PARQUET", "a/z.parquet", "a-b/z.parquet", "b.parquet"};
    CHECK(is_dataset(tree.at("")));
    CHECK(tree.files("") == all);
    CHECK(tree.files("**") == all);
    CHECK(tree.files("**/*") == all);
    CHECK(tree.files("a") == Names{"a/y/x.PARQUET", "a/z.parquet"});
    CHECK(list_dataset(tree.at("a"), kParquet)->columns.empty());
}

TEST_CASE("parquet dataset: a pattern matches files, and folders to read", "[parquet][dataset]") {
    const Tree tree{"y=1/m=1/a.parquet", "y=1/m=2/a.parquet", "y=1/m=2/b.pq",
                    "y=2/m=1/a.parquet", "y=2/c.txt",         "y=2/_x.parquet"};
    CHECK(is_dataset(tree.at("y=*")));
    CHECK(tree.files("y=1/*/*.parquet") == Names{"y=1/m=1/a.parquet", "y=1/m=2/a.parquet"});
    CHECK(tree.files("*/m=1") == Names{"y=1/m=1/a.parquet", "y=2/m=1/a.parquet"});
    CHECK(tree.files("*/m=1/a.parquet") == Names{"y=1/m=1/a.parquet", "y=2/m=1/a.parquet"});
    CHECK(tree.files("y=1*") == Names{"y=1/m=1/a.parquet", "y=1/m=2/a.parquet"});
    CHECK(tree.files("**/m=1/*") == Names{"y=1/m=1/a.parquet", "y=2/m=1/a.parquet"});
    CHECK(tree.files("**/**/a.parquet") ==
          Names{"y=1/m=1/a.parquet", "y=1/m=2/a.parquet", "y=2/m=1/a.parquet"});
    // An ending or an underscore that is asked for is taken.
    CHECK(tree.files("**/*.pq") == Names{"y=1/m=2/b.pq"});
    CHECK(tree.files("y=2/_*.parquet") == Names{"y=2/_x.parquet"});

    CHECK(tree.error("*/m=3").contains("no Parquet files in"));
    CHECK(tree.error("*/c.txt/*").contains("no Parquet files in"));
    CHECK(tree.error("missing/*").contains("no Parquet files in"));
}

TEST_CASE("parquet dataset: one file is not a dataset", "[parquet][dataset]") {
    const Tree tree{"y=1/a.parquet"};
    CHECK_FALSE(is_dataset(tree.at("y=1/a.parquet")));
    CHECK_FALSE(is_dataset(tree.at("missing.parquet")));
    CHECK_FALSE(is_dataset("s3://bucket/year=*/a.parquet"));
    CHECK_FALSE(is_dataset("https://example.com/a.parquet?x=1"));
#ifndef _WIN32  // where a name cannot hold these
    const Tree odd{"a*b?.parquet"};
    CHECK_FALSE(is_dataset(odd.at("a*b?.parquet")));
#endif
}

TEST_CASE("parquet dataset: folder names give columns", "[parquet][dataset]") {
    const Tree tree{"year=2026/day=2026-01-31/sym=A/f.parquet",
                    "year=2026/day=2026-02-01/sym=x%20%2F%zz%4/f.parquet",
                    "year=-1/day=__HIVE_DEFAULT_PARTITION__/sym=2/plain/f.parquet"};
    const auto found = list_dataset(tree.at(""), kParquet);
    REQUIRE(found.has_value());
    REQUIRE(found->columns.size() == 3);
    const auto& [year, day, sym] =
        std::tie(found->columns[0], found->columns[1], found->columns[2]);
    CHECK(year.name == "year");
    CHECK(year.type == FolderType::Int);
    CHECK(year.values ==
          std::vector<FolderValue>{std::int64_t{-1}, std::int64_t{2026}, std::int64_t{2026}});
    CHECK(day.name == "day");
    CHECK(day.type == FolderType::Date);
    using namespace std::chrono;
    CHECK(day.values == std::vector<FolderValue>{std::monostate{}, sys_days{2026y / 1 / 31},
                                                 sys_days{2026y / 2 / 1}});
    CHECK(sym.type == FolderType::Text);
    CHECK(sym.values ==
          std::vector<FolderValue>{std::string{"2"}, std::string{"A"}, std::string{"x /%zz%4"}});

    // A narrower path has the same columns.
    for (const char* path : {"year=2026", "year=2026/*/*/*.parquet", "year=2026/day=2026-01-31"}) {
        INFO(path);
        const auto part = list_dataset(tree.at(path), kParquet);
        REQUIRE(part.has_value());
        REQUIRE(part->columns.size() == 3);
        CHECK(part->columns[0].values.front() == FolderValue{std::int64_t{2026}});
    }
}

TEST_CASE("parquet dataset: the type of a folder column", "[parquet][dataset]") {
    const auto type_of = [](const std::vector<std::optional<std::string>>& texts) {
        return detail::typed_column("k", texts).type;
    };
    CHECK(type_of({"01", "2"}) == FolderType::Int);
    CHECK(type_of({"1", std::nullopt}) == FolderType::Int);
    CHECK(type_of({"1", "x"}) == FolderType::Text);
    CHECK(type_of({"1", "2026-01-01"}) == FolderType::Text);
    CHECK(type_of({"1.5"}) == FolderType::Text);
    CHECK(type_of({"+1"}) == FolderType::Text);
    CHECK(type_of({"9223372036854775807"}) == FolderType::Int);
    CHECK(type_of({"9223372036854775808"}) == FolderType::Text);
    CHECK(type_of({"2026-02-28"}) == FolderType::Date);
    CHECK(type_of({"2026-02-29"}) == FolderType::Text);
    CHECK(type_of({"2026-1-2"}) == FolderType::Text);
    CHECK(type_of({"2026--1-01"}) == FolderType::Text);
    CHECK(type_of({std::nullopt}) == FolderType::Text);
}

TEST_CASE("parquet dataset: folders that do not agree are an error", "[parquet][dataset]") {
    CHECK(Tree{"y=1/a.parquet", "m=1/a.parquet"}.error("").contains("same columns"));
    CHECK(Tree{"y=1/a.parquet", "b.parquet"}.error("").contains("same columns"));
    CHECK(Tree{"b.parquet", "y=1/a.parquet"}.error("").contains("same columns"));
    CHECK(Tree{"y=1/y=2/a.parquet"}.error("").contains("two folders give column 'y'"));
    // `=1` and `a` are not columns.
    const Tree plain{"=1/a.parquet", "a/b.parquet"};
    CHECK(plain.files("") == Names{"=1/a.parquet", "a/b.parquet"});
}

#ifndef _WIN32  // where a link needs a permission
TEST_CASE("parquet dataset: links are followed, but not in circles", "[parquet][dataset]") {
    const Tree tree{"a/f.parquet", "other/g.parquet"};
    fs::create_directory_symlink(tree.root() / "a", tree.root() / "a" / "loop");
    fs::create_directory_symlink(tree.root() / "other", tree.root() / "a" / "link");
    CHECK(tree.files("a") == Names{"a/f.parquet", "a/link/g.parquet"});
    CHECK(tree.files("a/**/g.parquet") == Names{"a/link/g.parquet"});
}
#endif
