// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

// Which `update` fields may keep their poison (plans/total-functions-plan.md,
// "Poison values", step 1b.3).
//
// A `panic` a row reaches yields a poisoned value, and the query fails only
// when a poisoned value is collected. Operators learn to carry poison one at a
// time; until an operator does, a field whose column it reads must collect its
// poison where it is computed (the phase 1 behaviour, which fails at least as
// often). This pass marks the fields whose column is consumed only by
// operators that carry poison, so their poison can stay in the table.

#include <ibex/ir/node.hpp>

namespace ibex::ir {

/// Mark `FieldSpec::carry_poison` on the `update` fields under `root` whose
/// column reaches only carrying consumers. `root` must be a statement's result
/// plan: its output is collected as a whole, so every column it returns may
/// carry poison up to that point. Only fields that contain a `panic` are
/// marked; the rest cannot be poisoned yet.
void mark_poison_carrying(Node& root);

/// True when `expr` passes poison on by rules P1 and P2 alone: column
/// references, literals, arithmetic, comparisons and `&&` / `||` / `!`. Its
/// value is null wherever an input's poison could matter, so the poison of
/// its result is that of its inputs at the rows where the result is null
/// (`false && p` is `false`, unpoisoned). Calls are not, yet: a null-inspecting
/// one (`is_null`, `coalesce`, `case`) must not lose an input's poison.
[[nodiscard]] auto is_poison_transparent(const Expr& expr) -> bool;

}  // namespace ibex::ir
