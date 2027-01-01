// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <optional>
#include <string_view>
#include <vector>

namespace ibex::runtime {

/// The name of the compression ("gzip", "zstd", "xz", "zip" or "bzip2") whose mark
/// `data` begins with.
[[nodiscard]] auto compression_of(std::string_view data) -> std::optional<std::string_view>;

/// The contents of a gzip file, which may have several parts one after the other.
/// Throws `std::runtime_error` if it is damaged or not complete.
[[nodiscard]] auto gunzip(std::string_view data) -> std::vector<char>;

}  // namespace ibex::runtime
