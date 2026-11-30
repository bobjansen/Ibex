// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen

// Row-local scalar externs for the parity suite. A transpiled program calls
// these through the header; the interpreter calls the same functions through
// the parity_scalar plugin (parity_scalar.cpp).

#pragma once

#include <cstdint>
#include <optional>
#include <string>

namespace ibex::ext::pscalar {

inline auto scale(double x, double k) -> double {
    return x * k;
}

inline auto label(const std::string& s, std::int64_t n) -> std::string {
    return s + "#" + std::to_string(n);
}

inline auto is_even(std::int64_t n) -> bool {
    return n % 2 == 0;
}

/// Null for a negative input: an empty optional is a null of the declared type.
inline auto half_or_null(std::int64_t n) -> std::optional<std::int64_t> {
    if (n < 0) {
        return std::nullopt;
    }
    return n / 2;
}

}  // namespace ibex::ext::pscalar
