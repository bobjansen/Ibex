// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace re2 {
class RE2;
}

namespace ibex::runtime {
using CompiledRegex = std::shared_ptr<const re2::RE2>;
auto compile_regex(std::string_view pattern) -> std::expected<CompiledRegex, std::string>;
bool regex_matches(const CompiledRegex& regex, std::string_view text);
auto extract_regex(const CompiledRegex& regex, std::string_view text, std::int64_t group)
    -> std::optional<std::string>;
/// The matches that do not overlap, as `replace_regex` finds them.
auto count_regex(const CompiledRegex& regex, std::string_view text) -> std::int64_t;
/// The byte at which the first match starts.
auto find_regex(const CompiledRegex& regex, std::string_view text) -> std::optional<std::size_t>;
auto replace_regex(const CompiledRegex& regex, std::string_view text, std::string_view replacement,
                   std::int64_t limit) -> std::string;
bool is_fragment_regex(std::string_view pattern);
}  // namespace ibex::runtime
