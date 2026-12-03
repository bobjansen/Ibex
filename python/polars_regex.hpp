// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen
#pragma once

#include <expected>
#include <string>
#include <string_view>

namespace ibex::python {
// Validate the common Polars/RE2 syntax and translate Unicode character classes.
auto polars_regex(std::string_view pattern, bool allow_re2_casefold)
    -> std::expected<std::string, std::string>;
}  // namespace ibex::python
