// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#pragma once

#include <ibex/core/scalar_value.hpp>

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
/// regex_extract, to_upper and to_lower. The constants have been checked to have the
/// types that the function takes, and are not null. An error is an invalid pattern.
[[nodiscard]] auto text_function(std::string_view name, std::span<const ScalarValue> constants)
    -> std::expected<TextFunction, std::string>;

}  // namespace ibex::runtime
