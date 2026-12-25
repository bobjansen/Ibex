// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>

#include <cstddef>

#include "interpreter_internal.hpp"

namespace ibex::runtime {

/// Ranges shorter than this are scanned: the searches would cost about as much
/// as the compares they replace.
inline constexpr std::size_t kSortedFilterMinRows = 1024;

/// The part of `rows` that can hold a row `predicate` keeps, found by binary
/// search on the ordering the input claims; `rows` itself when nothing narrows
/// it. The caller still evaluates the whole predicate over the result, so this
/// may be wider than the answer but never narrower.
///
/// A conjunct `key <op> literal` on the first ordering key narrows the range.
/// An equality leaves rows that all share that key, which the next ordering key
/// therefore sorts, so `symbol == "A" && ts >= t` on rows ordered by
/// (symbol, ts) searches both.
///
/// Rows left out are never evaluated, so nothing narrows when evaluating the
/// rest of the predicate on them could have failed the query: only expressions
/// that cannot fail on a row's values are accepted beside the keys.
///
/// `predicate` has its scalar bindings already replaced by literals.
[[nodiscard]] auto sorted_filter_range(const PredicateInput& input, const ir::Expr& predicate,
                                       RowRange rows) -> RowRange;

}  // namespace ibex::runtime
