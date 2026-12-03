// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen
#include "polars_regex.hpp"

#include <algorithm>
#include <re2/re2.h>
#include <set>

#include "polars_regex_classes.hpp"

namespace ibex::python {
auto polars_regex(std::string_view pattern, bool allow_re2_casefold)
    -> std::expected<std::string, std::string> {
    // Match one syntax token at a time; an unrecognized (? prefix must never
    // be consumed as an ordinary opening parenthesis.
    static const RE2 token(
        R"rx(\\[dwsnrtAz#&~.^$*+?{}\[\]\\()|-]|\[\^?[A-Za-z0-9 /_-]+\]|\(\?P<([A-Za-z_][A-Za-z0-9_]*)>|\(\?:|\(\?([ims]{1,3})[:)]|\{[0-9]+(?:,[0-9]*)?\}|[^\\\[\]{}(]+|\()rx");
    re2::StringPiece rest(pattern.data(), pattern.size());
    std::set<std::string> names;
    bool casefold = false;
    std::string translated;
    while (!rest.empty()) {
        auto before = rest;
        re2::StringPiece name, flags;
        if (!RE2::Consume(&rest, token, &name, &flags)) {
            // Let the compiler diagnose an unclosed class so a non-strict
            // per-row search can produce a null for this particular pattern.
            if (before[0] == '[' &&
                std::string_view(before.data(), before.size()).find(']') == pattern.npos) {
                translated.append(before.data(), before.size());
                break;
            }
            return std::unexpected("regular-expression syntax outside the Polars/RE2 subset");
        }
        std::string_view part(before.data(), before.size() - rest.size());
        if ((part == "(" && !rest.empty() && rest[0] == '?') ||
            (part.starts_with('[') && part.contains("--")) ||
            (!name.empty() && !names.emplace(name.data(), name.size()).second))
            return std::unexpected("regular-expression syntax outside the Polars/RE2 subset");
        for (std::size_t i = 0; i < flags.size(); ++i) {
            if (std::string_view(flags.data(), i).contains(flags[i]))
                return std::unexpected("duplicate regular-expression flag");
        }
        casefold |= !flags.empty() && std::string_view(flags.data(), flags.size()).contains('i');
        if (part == R"(\d)" || part == R"(\w)" || part == R"(\s)") {
            translated.push_back('[');
            translated.append(part[1] == 'd'   ? decimal_digits
                              : part[1] == 'w' ? word_chars
                                               : whitespace);
            translated.push_back(']');
        } else {
            translated.append(part);
        }
    }
    if (!allow_re2_casefold && casefold &&
        std::ranges::any_of(pattern, [](unsigned char c) { return c >= 128; }))
        return std::unexpected(
            "case-insensitive regular-expression patterns must be ASCII by default; use "
            "IbexEngine(allow_re2_casefold=True) for RE2 Unicode case folding");
    return translated;
}
}  // namespace ibex::python
