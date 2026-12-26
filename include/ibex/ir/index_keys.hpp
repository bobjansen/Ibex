// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>

#include <expected>
#include <optional>
#include <string>
#include <vector>

namespace ibex::ir {

/// The time index `index { keys }, time named` designates (SPEC.md 5.3): the key
/// `named` or, without one, the one ascending key of type Date or Timestamp,
/// wherever it stands, since time ascends within each combination of the keys
/// before it. None when no key is one, an error when several are and none is
/// named. `is_time(name)` says whether a column has such a type.
template <typename IsTime>
[[nodiscard]] auto index_time_key(const std::vector<OrderKey>& keys,
                                  const std::optional<std::string>& named, const IsTime& is_time)
    -> std::expected<std::optional<std::string>, std::string> {
    if (named.has_value()) {
        if (!is_time(*named)) {
            return std::unexpected("index: the time index '" + *named +
                                   "' must be a Date or Timestamp column");
        }
        return named;
    }
    std::optional<std::string> found;
    for (const auto& key : keys) {
        if (!key.ascending || key.name == found || !is_time(key.name)) {
            continue;
        }
        if (found.has_value()) {
            return std::unexpected("index: both '" + *found + "' and '" + key.name +
                                   "' could be the time index; name it after the keys, as in "
                                   "`index { ... }, time " +
                                   *found + "`");
        }
        found = key.name;
    }
    return found;
}

}  // namespace ibex::ir
