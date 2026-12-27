// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#include "text_functions.hpp"

#include <ibex/core/scalar_value.hpp>
#include <ibex/runtime/regex.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <expected>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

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

auto code_points(std::string_view text) -> std::vector<std::string_view> {
    std::vector<std::string_view> points;
    points.reserve(text.size());
    for (std::size_t at = 0; at < text.size();) {
        const std::size_t bytes = decode(text, at).bytes;
        points.push_back(text.substr(at, bytes));
        at += bytes;
    }
    return points;
}

/// Characters of one text that become those of another.
struct CharacterMap {
    /// What replaces each ASCII character; itself for most.
    std::array<std::string, 128> ascii;
    robin_hood::unordered_map<std::uint32_t, std::string> others;
};

auto replace_chars_function(const std::string& from, const std::string& to)
    -> std::expected<TextFunction, std::string> {
    const auto olds = code_points(from);
    const auto news = code_points(to);
    if (olds.size() != news.size()) {
        return std::unexpected("the characters and their replacements differ in number");
    }
    auto map = std::make_shared<CharacterMap>();
    for (std::size_t c = 0; c < map->ascii.size(); ++c) {
        map->ascii.at(c) = static_cast<char>(c);
    }
    for (std::size_t i = 0; i < olds.size(); ++i) {
        const std::uint32_t code = decode(olds[i], 0).code;
        if (code < 0x80) {
            map->ascii.at(code) = news[i];
        } else if (code != kInvalid) {
            map->others[code] = news[i];
        }
    }
    return [map = std::shared_ptr<const CharacterMap>{std::move(map)}](
               std::string_view text, std::string& scratch) -> std::optional<std::string_view> {
        scratch.clear();
        for (std::size_t at = 0; at < text.size();) {
            const auto [code, bytes] = decode(text, at);
            if (code < 0x80) {
                scratch.append(map->ascii.at(code));
            } else if (const auto found = map->others.find(code); found != map->others.end()) {
                scratch.append(found->second);
            } else {
                scratch.append(text.substr(at, bytes));
            }
            at += bytes;
        }
        return scratch;
    };
}

/// The `index`th piece of the text between separators, from the end if negative.
auto split_get(std::string_view text, std::string_view separator, std::int64_t index)
    -> std::optional<std::string_view> {
    if (index >= 0) {
        for (; index > 0; --index) {
            const std::size_t at = text.find(separator);
            if (at == std::string_view::npos) {
                return std::nullopt;
            }
            text.remove_prefix(at + separator.size());
        }
        return text.substr(0, text.find(separator));
    }
    // From the left as well, for separators such as "aa" in "aaa".
    std::int64_t pieces = 1;
    for (std::size_t at = text.find(separator); at != std::string_view::npos;
         at = text.find(separator, at + separator.size())) {
        ++pieces;
    }
    return -index > pieces ? std::nullopt : split_get(text, separator, pieces + index);
}

/// Upper case for the first letter of each word, and lower case for the others. A
/// word is letters, digits and underscores, with an apostrophe, a point or a colon
/// between two letters. One that starts with a digit has no capital.
void append_title(std::string_view text, std::string& out) {
    enum class Kind : std::uint8_t { Letter, Digit, Underscore, Joint, Other };
    const auto kind_of = [](std::uint32_t code) {
        if (code < 0x80) {
            const auto c = static_cast<char>(code);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
                return Kind::Letter;
            }
            if (c >= '0' && c <= '9') {
                return Kind::Digit;
            }
            if (c == '_') {
                return Kind::Underscore;
            }
            return c == '\'' || c == '.' || c == ':' ? Kind::Joint : Kind::Other;
        }
        if (code == 0x2019 || code == 0x2018 || code == 0xb7) {
            return Kind::Joint;
        }
        return code != kInvalid && find_range<CodeRange>(kCased, code) != nullptr ? Kind::Letter
                                                                                  : Kind::Other;
    };
    const auto combining = [](std::uint32_t code) {
        return code >= 0x80 && code != kInvalid &&
               find_range<CodeRange>(kCaseIgnorable, code) != nullptr;
    };
    Kind before = Kind::Other;
    Kind letter_before_joint = Kind::Other;
    bool underscore_inside = false;
    for (std::size_t at = 0; at < text.size();) {
        const auto [code, bytes] = decode(text, at);
        const std::string_view point = text.substr(at, bytes);
        at += bytes;
        const Kind kind = kind_of(code);
        if (kind == Kind::Other && combining(code)) {
            out.append(point);
            continue;
        }
        const bool inside =
            before == Kind::Letter || before == Kind::Digit ||
            (before == Kind::Underscore && underscore_inside) ||
            (kind == Kind::Letter && before == Kind::Joint && letter_before_joint == Kind::Letter);
        if (kind == Kind::Letter && !inside) {
            const std::size_t from = out.size();
            append_upper(point, CaseMapping::Full, out);
            // What becomes several letters, such as a sharp s, has one capital.
            const std::string capital = out.substr(from);
            const std::size_t first = capital.empty() ? 0 : decode(capital, 0).bytes;
            if (first < capital.size()) {
                out.resize(from + first);
                append_lower(std::string_view{capital}.substr(first), CaseMapping::Full, out);
            }
        } else if (kind == Kind::Letter && code == kCapitalSigma) {
            encode(ends_word(text, at - bytes, at) ? 0x3c2 : 0x3c3, out);
        } else {
            append_lower(point, CaseMapping::Full, out);
        }
        letter_before_joint = kind == Kind::Joint ? before : Kind::Other;
        // One that comes first leaves the capital to the letter after it.
        underscore_inside = kind == Kind::Underscore && inside;
        before = kind;
    }
}

/// R's as.character(): 15 significant digits, fixed or scientific, whichever is
/// shorter.
void append_r_number(double value, std::string& out) {
    if (value == 0.0) {
        out.push_back('0');
        return;
    }
    std::array<char, 32> buffer{};
    const char* const end = std::to_chars(buffer.data(), buffer.data() + buffer.size(), value,
                                          std::chars_format::scientific, 14)
                                .ptr;
    const std::string_view text{buffer.data(), static_cast<std::size_t>(end - buffer.data())};
    const std::size_t e = text.find('e');
    std::string_view mantissa = text.substr(0, e);
    mantissa = mantissa.substr(0, mantissa.find_last_not_of('0') + 1);
    if (mantissa.ends_with('.')) {
        mantissa.remove_suffix(1);
    }
    const bool negative = value < 0;
    const int digits =
        static_cast<int>(mantissa.size()) - (negative ? 1 : 0) - (mantissa.contains('.') ? 1 : 0);
    int exponent = 0;
    std::string_view power = text.substr(e + 1);
    const bool small = power.starts_with('-');
    power.remove_prefix(1);
    std::from_chars(power.data(), power.data() + power.size(), exponent);
    exponent = small ? -exponent : exponent;
    const int decimals = std::max(digits - 1 - exponent, 0);
    const int fixed_width = std::max(exponent, 0) + 1 + (decimals > 0 ? decimals + 1 : 0);
    const int scientific_width =
        digits + (digits > 1 ? 1 : 0) + (std::abs(exponent) >= 100 ? 5 : 4);
    if (fixed_width > scientific_width) {
        out.append(mantissa).append(text.substr(e));
        return;
    }
    std::array<char, 64> fixed{};
    char* const last = std::to_chars(fixed.data(), fixed.data() + fixed.size(), value,
                                     std::chars_format::fixed, decimals)
                           .ptr;
    out.append(fixed.data(), last);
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
           name == "to_lower" || name == "__ibex_simple_upper" || name == "__ibex_simple_lower" ||
           name == "to_title" || name == "replace_chars" || name == "split_get" || name == "repeat";
}

auto is_text_counter(std::string_view name) -> bool {
    return name == "regex_count" || name == "regex_find";
}

auto text_counter(std::string_view name, std::string_view pattern)
    -> std::expected<TextCounter, std::string> {
    auto regex = compile_regex(pattern);
    if (!regex.has_value()) {
        return std::unexpected(std::move(regex.error()));
    }
    if (name == "regex_count") {
        return [regex = std::move(*regex)](std::string_view text) -> std::optional<std::int64_t> {
            return count_regex(regex, text);
        };
    }
    return [regex = std::move(*regex)](std::string_view text) -> std::optional<std::int64_t> {
        const auto at = find_regex(regex, text);
        if (!at.has_value()) {
            return std::nullopt;
        }
        return std::ranges::count_if(text.substr(0, *at),
                                     [](char byte) { return !is_continuation(byte); });
    };
}

auto is_number_format(std::string_view name) -> bool {
    return name == "format_fixed" || name == "__ibex_r_fixed" || name == "__ibex_r_number";
}

auto number_format(std::string_view name, std::int64_t digits)
    -> std::expected<NumberFormat, std::string> {
    constexpr std::int64_t kMaxDigits = 100;
    if (digits < 0 || digits > kMaxDigits) {
        return std::unexpected("the number of digits must be from 0 to 100");
    }
    const bool r_names = name != "format_fixed";
    const bool shortest = name == "__ibex_r_number";
    return [r_names, shortest, digits = static_cast<int>(digits)](double value, std::string& out) {
        if (std::isnan(value)) {
            out.append(r_names ? "NaN" : "nan");
        } else if (std::isinf(value)) {
            out.append(value < 0 ? "-" : "").append(r_names ? "Inf" : "inf");
        } else if (shortest) {
            append_r_number(value, out);
        } else {
            // The largest double has 309 digits before the point.
            std::array<char, 512> buffer{};
            char* const end = std::to_chars(buffer.data(), buffer.data() + buffer.size(), value,
                                            std::chars_format::fixed, digits)
                                  .ptr;
            out.append(buffer.data(), end);
        }
    };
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
    if (name == "to_title") {
        return [](std::string_view text, std::string& scratch) -> Result {
            scratch.clear();
            append_title(text, scratch);
            return scratch;
        };
    }
    if (name == "replace_chars") {
        return replace_chars_function(std::get<std::string>(constants[0]),
                                      std::get<std::string>(constants[1]));
    }
    if (name == "split_get") {
        const auto& separator = std::get<std::string>(constants[0]);
        const std::int64_t index = std::get<std::int64_t>(constants[1]);
        if (separator.empty()) {
            return std::unexpected("the separator is empty");
        }
        if (index == std::numeric_limits<std::int64_t>::min()) {
            return std::unexpected("the index is out of range");
        }
        return [separator, index](std::string_view text, std::string&) -> Result {
            return split_get(text, separator, index);
        };
    }
    if (name == "repeat") {
        constexpr std::int64_t kMaxTimes = std::int64_t{1} << 30;
        const std::int64_t times = std::get<std::int64_t>(constants[0]);
        if (times < 0 || times > kMaxTimes) {
            return std::unexpected("the number of times must be from 0 to 1073741824");
        }
        return [times](std::string_view text, std::string& scratch) -> Result {
            scratch.clear();
            scratch.reserve(text.size() * static_cast<std::size_t>(times));
            for (std::int64_t i = text.empty() ? times : 0; i < times; ++i) {
                scratch.append(text);
            }
            return scratch;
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
