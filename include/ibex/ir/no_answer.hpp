// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>

#include <cstddef>
#include <string>
#include <vector>

namespace ibex::ir {

/// The calls that may have no answer and state no fallback
/// (SPEC.md 7.1, migration step 2; SPEC.md §7.1 "When a
/// default is needed").
///
/// A partial function (an aggregate that skips nulls, a rolling function,
/// `lag`/`lead`) needs `default =` unless the compiler proves it always has
/// an answer. The proofs are:
///
/// - a null-skipping aggregate (`sum`, `min`, `max`, `sql_min`, `sql_max`,
///   `first`, `last`, `mean`, `median`, `quantile`, `ewma`) of a column that
///   is never null, over a group that is never empty: every group of `by` or
///   `resample`, every row of an `update` (its group holds the row), or an
///   ungrouped input with at least one row (`min_row_count`);
/// - the same rolling functions over a never-null column (a window holds its
///   own row);
/// - `std`, `skew`, `kurtosis`, `cov`, `corr` and their rolling forms, and
///   `lag`/`lead`, are never proved;
/// - in a `filter`, a call that is a direct operand of a comparison which is
///   a top-level conjunct needs nothing: no answer is null there, and the
///   row does not match.
///
/// A fallback is stated by `default =` (a value, `null` or `panic`) or by an
/// enclosing `coalesce` that the call is not the last argument of.
///
/// Returns one message per such call, for the caller to report as a warning.
/// Run it on a lowered plan before the optimizer rewrites it.
///
/// `assume_unknown_present`: a column the schemas do not describe (a reader's
/// output, before its footer is read) is taken to be never null. That is the
/// check that cannot be wrong about data it has not seen, for a caller that
/// has to decide before the sources are opened.
[[nodiscard]] auto calls_without_answer(const Node& root, const SourceSchemas& sources = {},
                                        bool assume_unknown_present = false)
    -> std::vector<std::string>;

/// `sources` with what was observed in data erased: an `observed()` schema
/// keeps its columns and types, but every column becomes Maybe-null and its
/// row floor 0. Acceptance rests on declarations (`as`, typed `let`, `fn`
/// signatures, extern schemas) and on what the program proves (literals,
/// filters, generators), never on the contents of a file, so a script that
/// runs today is not rejected tomorrow because a column gained a null.
/// `calls_without_answer` applies it itself; a caller that derives schemas
/// from `sources` before the check (a script's shared bindings) applies it
/// first, so nothing observed reaches the check through a derived schema.
[[nodiscard]] auto declared_facts(SourceSchemas sources) -> SourceSchemas;

/// A sound lower bound on `node`'s row count: 0 unless the plan proves more
/// (a literal table, an ungrouped aggregate, operators that keep every row,
/// a scan of a source whose schema records its row count).
[[nodiscard]] auto min_row_count(const Node& node, const SourceSchemas& sources = {})
    -> std::size_t;

}  // namespace ibex::ir
