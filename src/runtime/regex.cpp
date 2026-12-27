// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#include <ibex/runtime/like.hpp>
#include <ibex/runtime/regex.hpp>

#include <charconv>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <list>
#include <memory>
#include <optional>
#include <re2/re2.h>
#include <re2/stringpiece.h>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace ibex::runtime {
namespace {
auto piece(std::string_view text) -> re2::StringPiece {
    // Preserve the distinction between an empty match and an unmatched capture.
    return {text.empty() ? "" : text.data(), text.size()};
}

bool capture_name_byte(char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
}

void expand(std::string& out, std::string_view replacement, const re2::RE2& regex,
            const std::vector<re2::StringPiece>& groups) {
    while (!replacement.empty()) {
        const auto dollar = replacement.find('$');
        out.append(replacement.substr(0, dollar));
        if (dollar == std::string_view::npos)
            break;
        replacement.remove_prefix(dollar + 1);
        if (replacement.starts_with('$')) {
            out.push_back('$');
            replacement.remove_prefix(1);
            continue;
        }
        const bool braces = replacement.starts_with('{');
        std::size_t end = 0;
        if (braces) {
            end = replacement.find('}');
        } else {
            while (end < replacement.size() && capture_name_byte(replacement[end]))
                ++end;
        }
        if (end == std::string_view::npos || end == 0) {
            out.push_back('$');
            continue;
        }
        const auto name = replacement.substr(braces ? 1 : 0, end - (braces ? 1 : 0));
        replacement.remove_prefix(end + (braces ? 1 : 0));
        std::size_t index = 0;
        if (name.empty())
            continue;
        auto [ptr, error] = std::from_chars(name.data(), name.data() + name.size(), index);
        if (error != std::errc{} || ptr != name.data() + name.size()) {
            const auto& names = regex.NamedCapturingGroups();
            const auto found = names.find(std::string(name));
            if (found == names.end())
                continue;
            index = static_cast<std::size_t>(found->second);
        }
        if (index < groups.size() && groups[index].data()) {
            out.append(groups[index].data(), groups[index].size());
        }
    }
}
}  // namespace

bool is_fragment_regex(std::string_view pattern) {
    while (!pattern.empty()) {
        const auto at = pattern.find_first_of(R"(.^$*+?{}[]\()|)");
        if (at == std::string_view::npos)
            return true;
        pattern.remove_prefix(at);
        if (!pattern.starts_with(".*"))
            return false;
        pattern.remove_prefix(2);
    }
    return true;
}

auto compile_regex(std::string_view pattern) -> std::expected<CompiledRegex, std::string> {
    // Per-worker cache bounds memory for a pattern column without locking
    // across workers. The common constant-pattern case hits the front.
    thread_local std::list<CompiledRegex> cache;
    for (auto it = cache.begin(); it != cache.end(); ++it) {
        if ((*it)->pattern() == pattern) {
            cache.splice(cache.begin(), cache, it);
            return cache.front();
        }
    }
    re2::RE2::Options options;
    options.set_log_errors(false);
    auto regex = std::make_shared<re2::RE2>(piece(pattern), options);
    if (!regex->ok())
        return std::unexpected("invalid RE2 pattern: " + regex->error());
    // Byte-wise matches could split a UTF-8 code point during replacement.
    bool quoted = false;
    for (std::size_t i = 0; i + 1 < pattern.size(); ++i) {
        if (pattern[i] != '\\')
            continue;
        if (quoted) {
            if (pattern[i + 1] == 'E') {
                quoted = false;
                ++i;
            }
        } else {
            const char escape = pattern[++i];
            if (escape == 'C')
                return std::unexpected(
                    "invalid RE2 pattern: byte-wise \\C is unsupported for String");
            quoted = escape == 'Q';
        }
    }
    cache.push_front(std::move(regex));
    if (cache.size() > 16)
        cache.pop_back();
    return cache.front();
}

bool regex_matches(const CompiledRegex& regex, std::string_view text) {
    return re2::RE2::PartialMatch(piece(text), *regex);
}

auto extract_regex(const CompiledRegex& regex, std::string_view text, std::int64_t group)
    -> std::optional<std::string> {
    if (group < 0 || group > regex->NumberOfCapturingGroups())
        return std::nullopt;
    const auto input = piece(text);
    std::vector<re2::StringPiece> groups(static_cast<std::size_t>(group) + 1);
    if (!regex->Match(input, 0, input.size(), re2::RE2::UNANCHORED, groups.data(),
                      static_cast<int>(groups.size())) ||
        !groups.back().data())
        return std::nullopt;
    return std::string(groups.back().data(), groups.back().size());
}

auto find_regex(const CompiledRegex& regex, std::string_view text) -> std::optional<std::size_t> {
    const auto input = piece(text);
    re2::StringPiece match;
    if (!regex->Match(input, 0, input.size(), re2::RE2::UNANCHORED, &match, 1)) {
        return std::nullopt;
    }
    return static_cast<std::size_t>(match.data() - input.data());
}

auto count_regex(const CompiledRegex& regex, std::string_view text) -> std::int64_t {
    const auto input = piece(text);
    re2::StringPiece match;
    std::int64_t count = 0;
    std::size_t counted = 0;
    std::size_t pos = 0;
    while (regex->Match(input, pos, input.size(), re2::RE2::UNANCHORED, &match, 1)) {
        const auto begin = static_cast<std::size_t>(match.data() - input.data());
        const auto end = begin + match.size();
        // An empty match right after another one is not one more.
        if (count == 0 || end != counted || begin != end) {
            ++count;
            counted = end;
        }
        if (begin == end && end == text.size()) {
            break;
        }
        pos = begin == end ? like_next_code_point(text, end) : end;
    }
    return count;
}

auto replace_regex(const CompiledRegex& regex, std::string_view text, std::string_view replacement,
                   std::int64_t limit) -> std::string {
    const auto input = piece(text);
    // Finding the groups costs a second search, so only when one is asked for.
    const auto captures = replacement.contains('$') ? regex->NumberOfCapturingGroups() : 0;
    std::vector<re2::StringPiece> groups(static_cast<std::size_t>(captures) + 1);
    std::string out;
    std::size_t emitted = 0;
    std::size_t pos = 0;
    bool matched = false;
    while (limit != 0 && regex->Match(input, pos, input.size(), re2::RE2::UNANCHORED, groups.data(),
                                      static_cast<int>(groups.size()))) {
        const auto begin = static_cast<std::size_t>(groups[0].data() - input.data());
        const auto end = begin + groups[0].size();
        if (!matched || end != emitted || begin != end) {
            out.append(text.substr(emitted, begin - emitted));
            expand(out, replacement, *regex, groups);
            emitted = end;
            matched = true;
            if (limit > 0)
                --limit;
        }
        if (begin == end && end == text.size())
            break;
        pos = begin == end ? like_next_code_point(text, end) : end;
    }
    out.append(text.substr(emitted));
    return out;
}
}  // namespace ibex::runtime
