// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#pragma once

#include <ibex/core/scalar_value.hpp>

#include <cstdint>
#include <expected>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace ibex::runtime {

/// Which case mapping of Unicode to use. `Full` may change the length of a text
/// (ß becomes SS) and looks at the end of a word (Σ becomes ς there). `Simple`
/// replaces one code point by one, as C's towupper() and R's toupper() do.
enum class CaseMapping : std::uint8_t { Full, Simple };

/// Append `text` to `out` in upper or lower case. Bytes that are not UTF-8 stay.
void append_upper(std::string_view text, CaseMapping mapping, std::string& out);
void append_lower(std::string_view text, CaseMapping mapping, std::string& out);

/// A function of one text whose other arguments are fixed. The result points into
/// the text, into `scratch`, or into the function; nullopt is a null.
using TextFunction =
    std::function<std::optional<std::string_view>(std::string_view text, std::string& scratch)>;

/// Whether `text_function` knows `name`.
[[nodiscard]] auto is_text_function(std::string_view name) -> bool;

/// `name(text, constants...)`: strip_chars and its variants, regex_replace,
/// regex_extract, to_upper, to_lower, to_title, replace_chars, split_get and
/// repeat. The constants have been checked to have the
/// types that the function takes, and are not null. An error is an invalid constant.
[[nodiscard]] auto text_function(std::string_view name, std::span<const ScalarValue> constants)
    -> std::expected<TextFunction, std::string>;

/// A function that counts something in a text; nullopt is a null.
using TextCounter = std::function<std::optional<std::int64_t>(std::string_view text)>;

/// Whether `text_counter` knows `name`.
[[nodiscard]] auto is_text_counter(std::string_view name) -> bool;

/// `regex_count(text, pattern)`, the matches that do not overlap, or
/// `regex_find(text, pattern)`, the code points before the first one.
[[nodiscard]] auto text_counter(std::string_view name, std::string_view pattern)
    -> std::expected<TextCounter, std::string>;

/// A function that writes a number.
using NumberFormat = std::function<void(double value, std::string& out)>;

/// Whether `number_format` knows `name`.
[[nodiscard]] auto is_number_format(std::string_view name) -> bool;

/// `format_fixed(x, digits)`, C's `%.*f`; `__ibex_r_fixed`, which writes `Inf` and
/// `NaN` as R does; and `__ibex_r_number(x)`, R's as.character().
[[nodiscard]] auto number_format(std::string_view name, std::int64_t digits)
    -> std::expected<NumberFormat, std::string>;

}  // namespace ibex::runtime
