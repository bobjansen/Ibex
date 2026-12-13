// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/lazy_table.hpp>

#include <cstddef>
#include <expected>
#include <string>

namespace ibex::repl::detail {

/// `:head` of a lazy binding: its first `count` rows of every column, rendered
/// as the REPL renders a table, with the header reporting the source's own row
/// count. Only the units those rows lie in are decoded (one row group of a
/// Parquet file), not the whole source, and the source's column cache is left
/// alone.
[[nodiscard]] auto format_lazy_head(runtime::LazyTable& lazy, std::size_t count,
                                    const runtime::ExecutionContext& exec)
    -> std::expected<std::string, std::string>;

/// What a column of `table` holds that its values do not show: the rows a
/// `panic` poisoned (`SPEC.md 7.1`). Such a row displays as
/// null, and reading it fails the query, so `:schema` and `:head` name the
/// columns, how many rows, and the first. Empty for a table with no poison.
[[nodiscard]] auto poison_note(const runtime::ColumnEntry& entry) -> std::string;

}  // namespace ibex::repl::detail
