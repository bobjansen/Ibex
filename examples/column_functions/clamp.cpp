// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen

// The REPL's side of clamp.hpp: `stats::clamp` registered as a column function.
// Build with scripts/ibex-plugin-build.sh (see README.md).

#include "clamp.hpp"

#include <ibex/core/scalar_value.hpp>
#include <ibex/runtime/extern_registry.hpp>

#include <cstddef>
#include <expected>
#include <string>

extern "C" IBEX_PLUGIN_EXPORT void ibex_register(ibex::runtime::ExternRegistry* registry) {
    registry->register_column(
        "stats::clamp", ibex::ScalarKind::Double,
        [](const ibex::runtime::ExternArgs& args,
           std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
            auto x = args.column_as<double>(0);
            if (!x.has_value()) {
                return std::unexpected("stats::clamp: " + x.error());
            }
            const double lo = std::get<double>(args.at(1));
            const double hi = std::get<double>(args.at(2));
            if (lo > hi) {
                return std::unexpected("stats::clamp: lo is greater than hi");
            }
            // A null row of `x` is a null row of the result.
            return ibex::runtime::ExternColumn{.column = ibex::ext::stats::clamp(**x, lo, hi),
                                               .validity = args.columns_validity(rows)};
        });
}
