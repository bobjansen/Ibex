// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

// The files of a folder or a pattern that `parquet::read` and `csv::read` take as one
// table, and the columns that folders named `year=2026` give. Knows nothing about
// what is in the files.

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::dataset {

/// The files that a folder stands for.
struct FileKind {
    /// What they are called in a message.
    std::string_view name;
    /// How their names end, in lower case.
    std::span<const std::string_view> endings;
};

/// A value from a folder name. Null is `std::monostate`; a date is in days since 1970.
using FolderValue = std::variant<std::monostate, std::int64_t, std::chrono::sys_days, std::string>;

enum class FolderType : std::uint8_t { Int, Date, Text };

/// A column that the folder names give: one value for each file.
struct FolderColumn {
    std::string name;
    FolderType type = FolderType::Text;
    std::vector<FolderValue> values;
    /// The same values as written, without the `%20`s. For a column that the files
    /// have too, whose type is theirs.
    std::vector<std::optional<std::string>> texts;
};

struct Dataset {
    /// In the order in which their rows are read.
    std::vector<std::string> files;
    std::vector<FolderColumn> columns;
};

namespace detail {

/// Paths are UTF-8 on every platform, as they are where Arrow opens them.
inline auto to_path(std::string_view text) -> std::filesystem::path {
    return {std::u8string(text.begin(), text.end())};
}

inline auto to_text(const std::filesystem::path& path) -> std::string {
    const std::u8string text = path.generic_u8string();
    return {text.begin(), text.end()};
}

inline auto has_wildcard(std::string_view text) -> bool {
    return text.find_first_of("*?") != std::string_view::npos;
}

/// Whether `name` matches `pattern`, where `*` stands for any text and `?` for any
/// one character (of UTF-8).
inline auto matches(std::string_view pattern, std::string_view name) -> bool {
    const auto after_character = [&](std::size_t at) {
        ++at;
        while (at < name.size() && (static_cast<unsigned char>(name[at]) & 0xC0U) == 0x80U) {
            ++at;
        }
        return at;
    };
    std::size_t p = 0;
    std::size_t n = 0;
    std::optional<std::size_t> star;  // the last `*`, and where its text ends
    std::size_t star_end = 0;
    while (n < name.size()) {
        if (p < pattern.size() && pattern[p] == '*') {
            star = p++;
            star_end = n;
        } else if (p < pattern.size() && pattern[p] == '?') {
            ++p;
            n = after_character(n);
        } else if (p < pattern.size() && pattern[p] == name[n]) {
            ++p;
            ++n;
        } else if (star.has_value()) {
            p = *star + 1;
            star_end = after_character(star_end);
            n = star_end;
        } else {
            return false;
        }
    }
    return pattern.find_first_not_of('*', p) == std::string_view::npos;
}

/// Tools write files such as `_SUCCESS` and `.part-0.crc` beside the data.
inline auto is_hidden(std::string_view name) -> bool {
    return name.starts_with('_') || name.starts_with('.');
}

/// Whether `name` ends in one of `endings`, in upper or lower case.
inline auto has_ending(std::string_view name, std::span<const std::string_view> endings) -> bool {
    const auto lower = [](char c) {
        return c >= 'A' && c <= 'Z' ? static_cast<char>(c - 'A' + 'a') : c;
    };
    return std::ranges::any_of(endings, [&](std::string_view ending) {
        return name.size() > ending.size() &&
               std::ranges::equal(ending, name.substr(name.size() - ending.size()), {}, {}, lower);
    });
}

/// `%20` and the like, as Hive and Spark write what a folder name cannot hold.
inline auto percent_decoded(std::string_view text) -> std::string {
    std::string out;
    out.reserve(text.size());
    for (std::size_t i = 0; i < text.size(); ++i) {
        unsigned code = 0;
        if (text[i] == '%' && i + 2 < text.size()) {
            const auto [end, error] =
                std::from_chars(text.data() + i + 1, text.data() + i + 3, code, 16);
            if (error == std::errc{} && end == text.data() + i + 3) {
                out.push_back(static_cast<char>(code));
                i += 2;
                continue;
            }
        }
        out.push_back(text[i]);
    }
    return out;
}

/// The reverse, for what a file system or another tool may not take in a name.
inline auto percent_encoded(std::string_view text) -> std::string {
    constexpr std::string_view kDigits = "0123456789ABCDEF";
    constexpr std::string_view kSpecial = "\"#%'*/:<=>?\\[]^{|}\x7f";
    std::string out;
    out.reserve(text.size());
    for (std::size_t i = 0; i < text.size(); ++i) {
        const char c = text[i];
        const auto code = static_cast<unsigned char>(c);
        // A name that begins like this is hidden, and Windows drops such an end.
        const bool at_edge =
            (i == 0 && (c == '_' || c == '.')) || (i + 1 == text.size() && (c == '.' || c == ' '));
        if (code < 0x20U || at_edge || kSpecial.contains(c)) {
            out.push_back('%');
            out.push_back(kDigits[code >> 4U]);
            out.push_back(kDigits[code & 0x0fU]);
        } else {
            out.push_back(c);
        }
    }
    return out;
}

inline constexpr std::string_view kNullFolder = "__HIVE_DEFAULT_PARTITION__";

inline auto as_int(std::string_view text) -> std::optional<std::int64_t> {
    std::int64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc{} || end != text.data() + text.size()) {
        return std::nullopt;
    }
    return value;
}

/// Only `2026-01-31`.
inline auto as_date(std::string_view text) -> std::optional<std::chrono::sys_days> {
    if (text.size() != 10 || text[4] != '-' || text[7] != '-' ||
        !std::ranges::all_of(text, [](char c) { return c == '-' || (c >= '0' && c <= '9'); })) {
        return std::nullopt;
    }
    const auto year = as_int(text.substr(0, 4));
    const auto month = as_int(text.substr(5, 2));
    const auto day = as_int(text.substr(8, 2));
    if (!year.has_value() || !month.has_value() || !day.has_value() || *month < 0 || *day < 0) {
        return std::nullopt;
    }
    const std::chrono::year_month_day date{std::chrono::year{static_cast<int>(*year)},
                                           std::chrono::month{static_cast<unsigned>(*month)},
                                           std::chrono::day{static_cast<unsigned>(*day)}};
    return date.ok() ? std::optional{std::chrono::sys_days{date}} : std::nullopt;
}

/// The files below a folder, or those that a pattern matches.
class Lister {
   public:
    explicit Lister(std::span<const std::string_view> endings) : endings_(endings) {}

    /// All files of the kind below `folder`. `parents` are the folders it was reached
    /// through, to end at a link that leads back to one of them.
    auto add_folder(const std::filesystem::path& folder,
                    std::vector<std::filesystem::path> parents = {}) -> bool {
        std::error_code error;
        auto real = std::filesystem::canonical(folder, error);
        if (error) {
            return failed(folder, error);
        }
        if (std::ranges::find(parents, real) != parents.end()) {
            return true;
        }
        parents.push_back(std::move(real));
        return for_each_entry(folder, [&](const std::filesystem::path& path,
                                          const std::string& name, bool is_folder) {
            if (is_hidden(name)) {
                return true;
            }
            if (is_folder) {
                return add_folder(path, parents);
            }
            if (has_ending(name, endings_)) {
                files_.push_back(path);
            }
            return true;
        });
    }

    /// What the parts of a pattern from `at` on match below `folder`.
    auto add_matches(const std::filesystem::path& folder,
                     const std::vector<std::filesystem::path>& pattern, std::size_t at,
                     std::vector<std::filesystem::path> parents = {}) -> bool {
        std::error_code error;
        const std::string part = to_text(pattern[at]);
        const bool last = at + 1 == pattern.size();
        if (!has_wildcard(part)) {
            const auto path = folder / pattern[at];
            const auto status = std::filesystem::status(path, error);
            if (!std::filesystem::exists(status)) {
                return true;
            }
            const bool is_folder = std::filesystem::is_directory(status);
            if (last) {
                return add_match(path, is_folder);
            }
            return !is_folder || add_matches(path, pattern, at + 1);
        }
        if (part != "**") {
            return for_each_entry(folder, [&](const std::filesystem::path& path,
                                              const std::string& name, bool is_folder) {
                if (!matches(part, name) || (is_hidden(name) && !is_hidden(part))) {
                    return true;
                }
                if (!last) {
                    return !is_folder || add_matches(path, pattern, at + 1);
                }
                // `*` says nothing about the kind of file, and `*.pq` does.
                if (!is_folder && part.ends_with('*') && !has_ending(name, endings_)) {
                    return true;
                }
                return add_match(path, is_folder);
            });
        }
        if (last) {
            return add_folder(folder);
        }
        auto real = std::filesystem::canonical(folder, error);
        if (error) {
            return failed(folder, error);
        }
        if (std::ranges::find(parents, real) != parents.end()) {
            return true;
        }
        parents.push_back(std::move(real));
        return add_matches(folder, pattern, at + 1) &&
               for_each_entry(folder, [&](const std::filesystem::path& path,
                                          const std::string& name, bool is_folder) {
                   return !is_folder || is_hidden(name) || add_matches(path, pattern, at, parents);
               });
    }

    /// Each file once, by the names of its folders and then its own.
    auto take() -> std::expected<std::vector<std::filesystem::path>, std::string> {
        if (error_.has_value()) {
            return std::unexpected(std::move(*error_));
        }
        std::ranges::sort(files_);
        const auto rest = std::ranges::unique(files_);
        files_.erase(rest.begin(), rest.end());
        return std::move(files_);
    }

   private:
    auto add_match(const std::filesystem::path& path, bool is_folder) -> bool {
        if (is_folder) {
            return add_folder(path);
        }
        files_.push_back(path);
        return true;
    }

    template <typename Visit>
    auto for_each_entry(const std::filesystem::path& folder, const Visit& visit) -> bool {
        std::error_code error;
        std::filesystem::directory_iterator entry(folder, error);
        for (; !error && entry != std::filesystem::directory_iterator{}; entry.increment(error)) {
            std::error_code ignored;  // a broken link is an error where it is opened
            const bool is_folder = entry->is_directory(ignored);
            if (!visit(entry->path(), to_text(entry->path().filename()), is_folder)) {
                return false;
            }
        }
        return !error || failed(folder, error);
    }

    auto failed(const std::filesystem::path& folder, const std::error_code& error) -> bool {
        error_ = "cannot list folder '" + to_text(folder) + "' (" + error.message() + ")";
        return false;
    }

    std::span<const std::string_view> endings_;
    std::vector<std::filesystem::path> files_;
    std::optional<std::string> error_;
};

using FolderName = std::pair<std::string, std::optional<std::string>>;

/// The `name=value` folders of `file`, from the outermost.
inline auto folder_names(const std::filesystem::path& file) -> std::vector<FolderName> {
    std::vector<FolderName> out;
    for (const auto& part : file.parent_path()) {
        const std::string text = to_text(part);
        const std::size_t equals = text.find('=');
        if (equals == std::string::npos || equals == 0) {
            continue;
        }
        const std::string_view value = std::string_view{text}.substr(equals + 1);
        const bool is_null = value.empty() || value == kNullFolder;
        out.emplace_back(percent_decoded(std::string_view{text}.substr(0, equals)),
                         is_null ? std::nullopt : std::optional{percent_decoded(value)});
    }
    return out;
}

/// Whole numbers if all values are, or else dates if all are, or else text.
inline auto typed_column(std::string name, std::vector<std::optional<std::string>> texts)
    -> FolderColumn {
    FolderColumn out{.name = std::move(name), .type = FolderType::Text, .values = {}, .texts = {}};
    const auto all = [&](const auto& parse) {
        return std::ranges::all_of(
            texts, [&](const auto& text) { return !text.has_value() || parse(*text).has_value(); });
    };
    if (std::ranges::any_of(texts, [](const auto& text) { return text.has_value(); })) {
        out.type = all(as_int) ? FolderType::Int : all(as_date) ? FolderType::Date : out.type;
    }
    out.values.reserve(texts.size());
    for (const auto& text : texts) {
        if (!text.has_value()) {
            out.values.emplace_back(std::monostate{});
        } else if (out.type == FolderType::Int) {
            out.values.emplace_back(as_int(*text).value_or(0));
        } else if (out.type == FolderType::Date) {
            out.values.emplace_back(as_date(*text).value_or(std::chrono::sys_days{}));
        } else {
            out.values.emplace_back(*text);
        }
    }
    out.texts = std::move(texts);
    return out;
}

}  // namespace detail

/// The folder that gives its files `value`, or null, in column `name`.
inline auto folder_name(std::string_view name, const std::optional<std::string>& value)
    -> std::string {
    return detail::percent_encoded(name) + "=" +
           (value.has_value() ? detail::percent_encoded(*value) : std::string{detail::kNullFolder});
}

/// Whether `path` names more than one file: a folder, or a pattern with `*` or `?`.
/// A file that exists is itself, whatever its name, and so is anything with a scheme.
inline auto is_dataset(std::string_view path) -> bool {
    if (path.contains("://")) {
        return false;
    }
    std::error_code error;
    const auto status = std::filesystem::status(detail::to_path(path), error);
    return std::filesystem::is_directory(status) ||
           (!std::filesystem::exists(status) && detail::has_wildcard(path));
}

/// The files that `path`, a folder or a pattern, stands for, and the columns that
/// their folders give. Every `name=value` folder in the path counts, also one that
/// the caller wrote out, so a narrower path has the same columns.
inline auto list_dataset(std::string_view path, const FileKind& kind)
    -> std::expected<Dataset, std::string> {
    detail::Lister lister(kind.endings);
    const auto whole = detail::to_path(path);
    std::error_code error;
    if (std::filesystem::is_directory(whole, error)) {
        lister.add_folder(whole);
    } else {
        std::filesystem::path base;
        std::vector<std::filesystem::path> pattern;
        for (const auto& part : whole) {
            if (pattern.empty() && !detail::has_wildcard(detail::to_text(part))) {
                base /= part;
            } else if (!part.empty()) {
                pattern.push_back(part);
            }
        }
        // Without a folder, the names are those of the working directory.
        const auto folder = base.empty() ? std::filesystem::path{"."} : base;
        if (!pattern.empty() && std::filesystem::is_directory(folder, error)) {
            lister.add_matches(folder, pattern, 0);
        }
    }
    auto files = lister.take();
    if (!files.has_value()) {
        return std::unexpected(std::move(files.error()));
    }
    if (files->empty()) {
        return std::unexpected("no " + std::string{kind.name} + " files in '" + std::string{path} +
                               "'");
    }

    Dataset out;
    out.files.reserve(files->size());
    std::vector<std::string> names;
    std::vector<std::vector<std::optional<std::string>>> values;
    for (const auto& file : *files) {
        auto folders = detail::folder_names(file);
        out.files.push_back(detail::to_text(file));
        if (out.files.size() == 1) {
            for (const auto& [name, value] : folders) {
                if (std::ranges::find(names, name) != names.end()) {
                    return std::unexpected("two folders give column '" + name + "' in '" +
                                           out.files.front() + "'");
                }
                names.push_back(name);
            }
            values.resize(names.size());
        }
        if (!std::ranges::equal(folders, names, {}, &detail::FolderName::first)) {
            return std::unexpected("the folders of '" + out.files.front() + "' and '" +
                                   out.files.back() + "' do not give the same columns");
        }
        for (std::size_t i = 0; i < folders.size(); ++i) {
            values[i].push_back(std::move(folders[i].second));
        }
    }
    out.columns.reserve(names.size());
    for (std::size_t i = 0; i < names.size(); ++i) {
        out.columns.push_back(detail::typed_column(std::move(names[i]), std::move(values[i])));
    }
    return out;
}

}  // namespace ibex::dataset
