// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <cstdint>

namespace ibex {

enum class AsofDirection : std::uint8_t { Backward, Forward, Nearest };

struct AsofOptions {
    AsofDirection direction = AsofDirection::Backward;
    bool allow_exact = true;
    bool all_ties = false;
    bool operator==(const AsofOptions&) const = default;
};

}  // namespace ibex
