// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen

// Externs for the parity suite: row-local scalar functions, and functions
// taking a whole `Series<T>` argument. A transpiled program calls these through
// the header; the interpreter calls the same functions through the
// parity_scalar plugin (parity_scalar.cpp).

#pragma once

#include <ibex/core/column.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <cstdint>
#include <optional>
#include <string>
#include <utility>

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

/// The parts joined with `sep`: a scalar from a whole `Series<String>`.
inline auto joined(const ibex::Column<std::string>& parts, const std::string& sep) -> std::string {
    std::string out;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        if (i > 0) {
            out += sep;
        }
        out += parts[i];
    }
    return out;
}

/// A one-column table `v` of `values` times `scale`: a table from a whole
/// `Series<Int>`.
inline auto table_of(const ibex::Column<std::int64_t>& values, std::int64_t scale)
    -> ibex::runtime::Table {
    ibex::Column<std::int64_t> scaled;
    scaled.reserve(values.size());
    for (std::size_t i = 0; i < values.size(); ++i) {
        scaled.push_back(values[i] * scale);
    }
    ibex::runtime::Table table;
    table.add_column("v", std::move(scaled));
    return table;
}

}  // namespace ibex::ext::pscalar
