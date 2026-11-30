// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen

// A column function for column_functions.ibex: each value clamped to [lo, hi].
// A transpiled program calls it directly; the REPL calls it through the plugin
// built from clamp.cpp. Each row's result depends on that row alone, which is
// what makes it a column function (SPEC.md Section 11.3).

#pragma once

#include <ibex/core/column.hpp>

#include <algorithm>

namespace ibex::ext::stats {

inline auto clamp(const ibex::Column<double>& x, double lo, double hi) -> ibex::Column<double> {
    ibex::Column<double> out;
    out.reserve(x.size());
    for (const double value : x) {
        out.push_back(std::clamp(value, lo, hi));
    }
    return out;
}

}  // namespace ibex::ext::stats
