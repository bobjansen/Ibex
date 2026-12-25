// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>

#include <expected>
#include <optional>
#include <string>
#include <vector>

namespace ibex::ir {

/// The time index `index { keys }` designates (SPEC.md 5.3): the one ascending
/// key of type Date or Timestamp, wherever it stands, since time ascends within
/// each combination of the keys before it. None when no key is one, an error
/// when several are. `is_time(name)` says whether a column has such a type.
template <typename IsTime>
[[nodiscard]] auto index_time_key(const std::vector<OrderKey>& keys, const IsTime& is_time)
    -> std::expected<std::optional<std::string>, std::string> {
    std::optional<std::string> found;
    for (const auto& key : keys) {
        if (!key.ascending || key.name == found || !is_time(key.name)) {
            continue;
        }
        if (found.has_value()) {
            return std::unexpected("index: both '" + *found + "' and '" + key.name +
                                   "' could be the time index; use `order` with these keys, on "
                                   "as_timeframe(table, column) if the result is to be a "
                                   "TimeFrame");
        }
        found = key.name;
    }
    return found;
}

}  // namespace ibex::ir
