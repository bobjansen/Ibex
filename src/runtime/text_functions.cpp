// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#include "text_functions.hpp"

#include <ibex/core/scalar_value.hpp>
#include <ibex/runtime/regex.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <iterator>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

namespace ibex::runtime {

namespace {

/// Every `step`th code point from `first` to `last` maps `delta` further.
struct CaseRange {
    std::uint32_t first;
    std::uint32_t last;
    std::uint32_t step;
    std::int32_t delta;
};

struct LongUpper {
    std::uint32_t code;
    std::string_view text;
};

struct CodeRange {
    std::uint32_t first;
    std::uint32_t last;
};

#include "unicode_case_table.inc"

constexpr std::uint32_t kInvalid = 0xffffffff;
constexpr std::uint32_t kCapitalSigma = 0x3a3;
constexpr std::uint32_t kCapitalDottedI = 0x130;

struct CodePoint {
    std::uint32_t code = kInvalid;
    std::size_t bytes = 1;
};

auto is_continuation(char byte) -> bool {
    return (static_cast<unsigned char>(byte) & 0xc0U) == 0x80U;
}

/// The code point at `at`, or `kInvalid` for a byte that starts none.
auto decode(std::string_view text, std::size_t at) -> CodePoint {
    const auto lead = static_cast<unsigned char>(text[at]);
    if (lead < 0x80) {
        return {.code = lead, .bytes = 1};
    }
    const std::size_t bytes = lead >= 0xf0 ? 4 : lead >= 0xe0 ? 3 : 2;
    if (lead < 0xc2 || lead > 0xf4 || text.size() - at < bytes) {
        return {};
    }
    std::uint32_t code = lead & (0x7fU >> bytes);
    for (std::size_t i = 1; i < bytes; ++i) {
        if (!is_continuation(text[at + i])) {
            return {};
        }
        code = (code << 6U) | (static_cast<unsigned char>(text[at + i]) & 0x3fU);
    }
    return {.code = code, .bytes = bytes};
}

void encode(std::uint32_t code, std::string& out) {
    const auto push = [&](std::uint32_t byte) { out.push_back(static_cast<char>(byte)); };
    const auto continuation = [&](unsigned shift) { push(0x80U | ((code >> shift) & 0x3fU)); };
    if (code < 0x80) {
        push(code);
    } else if (code < 0x800) {
        push(0xc0U | (code >> 6U));
        continuation(0);
    } else if (code < 0x10000) {
        push(0xe0U | (code >> 12U));
        continuation(6);
        continuation(0);
    } else {
        push(0xf0U | (code >> 18U));
        continuation(12);
        continuation(6);
        continuation(0);
    }
}

/// The range that holds `code`, or null. The ranges are in order.
template <typename Range>
auto find_range(std::span<const Range> ranges, std::uint32_t code) -> const Range* {
    const auto after = std::ranges::upper_bound(ranges, code, {}, &Range::first);
    if (after == ranges.begin()) {
        return nullptr;
    }
    const Range& range = *std::prev(after);
    return code <= range.last ? &range : nullptr;
}

auto map_code(std::span<const CaseRange> ranges, std::uint32_t code) -> std::uint32_t {
    const auto* range = find_range(ranges, code);
    return range != nullptr && (code - range->first) % range->step == 0
               ? static_cast<std::uint32_t>(static_cast<std::int64_t>(code) + range->delta)
               : code;
}

/// Whether the sigma from `begin` to `end` ends a word: a cased letter comes before
/// it and none after, not counting characters such as an apostrophe.
auto ends_word(std::string_view text, std::size_t begin, std::size_t end) -> bool {
    const auto ignorable = [](std::uint32_t code) {
        return find_range<CodeRange>(kCaseIgnorable, code) != nullptr;
    };
    const auto cased = [](std::uint32_t code) {
        return find_range<CodeRange>(kCased, code) != nullptr;
    };
    bool letter_before = false;
    while (begin > 0) {
        --begin;
        while (begin > 0 && is_continuation(text[begin])) {
            --begin;
        }
        const auto code = decode(text, begin).code;
        if (!ignorable(code)) {
            letter_before = cased(code);
            break;
        }
    }
    if (!letter_before) {
        return false;
    }
    while (end < text.size()) {
        const auto [code, bytes] = decode(text, end);
        if (!ignorable(code)) {
            return !cased(code);
        }
        end += bytes;
    }
    return true;
}

/// Append `text`, with `ascii` moved to the other case, and `other` called to append
/// what stands for each other code point: `(code, at, bytes)`.
template <typename Other>
void append_mapped(std::string_view text, char ascii_first, std::string& out, const Other& other) {
    std::size_t at = 0;
    while (at < text.size()) {
        std::size_t end = at;
        while (end < text.size() && static_cast<unsigned char>(text[end]) < 0x80) {
            ++end;
        }
        const std::size_t from = out.size();
        out.append(text.substr(at, end - at));
        for (char& c : std::span{out}.subspan(from)) {
            const auto letter = static_cast<unsigned char>(c - ascii_first);
            c = static_cast<char>(letter < 26 ? c ^ 0x20 : c);
        }
        at = end;
        if (at < text.size()) {
            const auto [code, bytes] = decode(text, at);
            if (code == kInvalid) {
                out.push_back(text[at]);
            } else {
                other(code, at, bytes);
            }
            at += bytes;
        }
    }
}

/// Unicode White_Space, including NEL and excluding zero-width space.
constexpr std::string_view kWhitespace =
    "\t\n\v\f\r \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005"
    "\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000";

auto strip(std::string_view text, std::string_view chars, bool start, bool end)
    -> std::string_view {
    const auto width_at = [](std::string_view rest) {
        std::size_t width = 1;
        while (width < rest.size() && width < 4 && is_continuation(rest[width])) {
            ++width;
        }
        return width;
    };
    while (start && !text.empty()) {
        const std::size_t width = width_at(text);
        if (!chars.contains(text.substr(0, width))) {
            break;
        }
        text.remove_prefix(width);
    }
    while (end && !text.empty()) {
        std::size_t at = text.size() - 1;
        while (at > 0 && is_continuation(text[at])) {
            --at;
        }
        if (!chars.contains(text.substr(at))) {
            break;
        }
        text.remove_suffix(text.size() - at);
    }
    return text;
}

/// The one text that `pattern` matches, when it is a plain one.
auto literal_pattern(std::string_view pattern) -> std::optional<std::string> {
    constexpr std::string_view special = R"(.^$*+?{}[]()|)";
    std::string literal;
    for (std::size_t at = 0; at < pattern.size(); ++at) {
        if (pattern[at] == '\\') {
            ++at;
            if (at == pattern.size() || (!special.contains(pattern[at]) && pattern[at] != '\\')) {
                return std::nullopt;
            }
        } else if (special.contains(pattern[at])) {
            return std::nullopt;
        }
        literal.push_back(pattern[at]);
    }
    return literal.empty() ? std::nullopt : std::optional{std::move(literal)};
}

/// `replacement` as it is written, when it refers to no group.
auto literal_replacement(std::string_view replacement) -> std::optional<std::string> {
    std::string literal;
    for (std::size_t at = 0; at < replacement.size(); ++at) {
        if (replacement[at] == '$') {
            ++at;
            if (at == replacement.size() || replacement[at] != '$') {
                return std::nullopt;
            }
        }
        literal.push_back(replacement[at]);
    }
    return literal;
}

auto replace_function(std::span<const ScalarValue> constants)
    -> std::expected<TextFunction, std::string> {
    const auto& pattern = std::get<std::string>(constants[0]);
    const auto& replacement = std::get<std::string>(constants[1]);
    const std::int64_t limit = constants.size() == 3 ? std::get<std::int64_t>(constants[2]) : 1;
    // Compiled first, for an invalid pattern is an error.
    auto regex = compile_regex(pattern);
    if (!regex.has_value()) {
        return std::unexpected(std::move(regex.error()));
    }
    auto find = literal_pattern(pattern);
    auto put = literal_replacement(replacement);
    if (find.has_value() && put.has_value()) {
        return [find = std::move(*find), put = std::move(*put), limit](
                   std::string_view text, std::string& scratch) -> std::optional<std::string_view> {
            std::size_t at = limit == 0 ? std::string_view::npos : text.find(find);
            if (at == std::string_view::npos) {
                return text;
            }
            scratch.clear();
            std::size_t from = 0;
            for (std::int64_t left = limit; at != std::string_view::npos;
                 at = text.find(find, from)) {
                scratch.append(text.substr(from, at - from)).append(put);
                from = at + find.size();
                if (--left == 0) {
                    break;
                }
            }
            scratch.append(text.substr(from));
            return scratch;
        };
    }
    return [regex = std::move(*regex), replacement, limit](
               std::string_view text, std::string& scratch) -> std::optional<std::string_view> {
        scratch = replace_regex(regex, text, replacement, limit);
        return scratch;
    };
}

}  // namespace

void append_upper(std::string_view text, CaseMapping mapping, std::string& out) {
    append_mapped(text, 'a', out, [&](std::uint32_t code, std::size_t, std::size_t) {
        if (mapping == CaseMapping::Full) {
            const auto* found = std::ranges::lower_bound(kLongUpper, code, {}, &LongUpper::code);
            if (found != std::end(kLongUpper) && found->code == code) {
                out.append(found->text);
                return;
            }
        }
        encode(map_code(kToUpper, code), out);
    });
}

void append_lower(std::string_view text, CaseMapping mapping, std::string& out) {
    append_mapped(text, 'A', out, [&](std::uint32_t code, std::size_t at, std::size_t bytes) {
        if (mapping == CaseMapping::Full && code == kCapitalSigma &&
            ends_word(text, at, at + bytes)) {
            encode(0x3c2, out);
            return;
        }
        encode(map_code(kToLower, code), out);
        if (mapping == CaseMapping::Full && code == kCapitalDottedI) {
            encode(0x307, out);  // the dot
        }
    });
}

auto is_text_function(std::string_view name) -> bool {
    return name == "strip_chars" || name == "strip_chars_start" || name == "strip_chars_end" ||
           name == "regex_replace" || name == "regex_extract" || name == "to_upper" ||
           name == "to_lower" || name == "__ibex_simple_upper" || name == "__ibex_simple_lower";
}

auto text_function(std::string_view name, std::span<const ScalarValue> constants)
    -> std::expected<TextFunction, std::string> {
    using Result = std::optional<std::string_view>;
    if (name == "regex_replace") {
        return replace_function(constants);
    }
    if (name == "regex_extract") {
        auto regex = compile_regex(std::get<std::string>(constants[0]));
        if (!regex.has_value()) {
            return std::unexpected(std::move(regex.error()));
        }
        return [regex = std::move(*regex), group = std::get<std::int64_t>(constants[1])](
                   std::string_view text, std::string& scratch) -> Result {
            auto match = extract_regex(regex, text, group);
            if (!match.has_value()) {
                return std::nullopt;
            }
            scratch = std::move(*match);
            return scratch;
        };
    }
    if (name.starts_with("strip_chars")) {
        return [chars = std::string{constants.empty() ? kWhitespace
                                                      : std::get<std::string>(constants[0])},
                start = name != "strip_chars_end",
                end = name != "strip_chars_start"](std::string_view text, std::string&) -> Result {
            return strip(text, chars, start, end);
        };
    }
    const bool upper = name.ends_with("upper");
    const auto mapping = name.starts_with("__") ? CaseMapping::Simple : CaseMapping::Full;
    return [upper, mapping](std::string_view text, std::string& scratch) -> Result {
        scratch.clear();
        (upper ? append_upper : append_lower)(text, mapping, scratch);
        return scratch;
    };
}

}  // namespace ibex::runtime
