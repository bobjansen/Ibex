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

#include <cstdint>
#include <map>
#include <set>
#include <string>

namespace ibex::ir {

/// Mark `FieldSpec::carry_poison` on the `update` fields under `root` whose
/// column reaches only carrying consumers. `root` must be a statement's result
/// plan: its output is collected as a whole, so every column it returns may
/// carry poison up to that point. Only fields that contain a `panic` are
/// marked; the rest cannot be poisoned yet.
///
/// Each scan records which of its source's columns it may pass on poisoned
/// (`ScanNode::poison_allowance`); the runtime collects any other poisoned
/// column where it is scanned. `sources`, when given, names each source's
/// poisoned columns (a `let` that bound a poisoned table), so that the
/// fields reading them keep their marks.
using SourcePoison = std::map<std::string, std::set<std::string>>;
/// A `SourcePoison` key: the literal columns of every `Table { }` may hold
/// poison (the testing hook `runtime::inject_source_poison` is on).
inline constexpr const char* kLiteralSources = "\x1fliterals";
void mark_poison_carrying(Node& root, const SourcePoison* sources = nullptr);

/// True when an expression anywhere in `plan` calls `panic`: its result may
/// hold poison. A `let` binds such a plan rather than its table, so that
/// each read collects only the poison that read reaches.
[[nodiscard]] auto plan_contains_panic(const Node& plan) -> bool;

/// True when `expr` passes poison on by rules P1 and P2 alone: column
/// references, literals, arithmetic, comparisons and `&&` / `||` / `!`. Its
/// value is null wherever an input's poison could matter, so the poison of
/// its result is that of its inputs at the rows where the result is null
/// (`false && p` is `false`, unpoisoned). Calls are not, yet: a null-inspecting
/// one (`is_null`, `coalesce`, `case`) must not lose an input's poison.
[[nodiscard]] auto is_poison_transparent(const Expr& expr) -> bool;

/// How a field's expression passes on the poison of the columns it reads.
enum class FieldPoisonRule : std::uint8_t {
    /// It does not, yet: the poison of the columns it reads is collected.
    Collects,
    /// `is_poison_transparent`: its inputs' poison where its result is null.
    Transparent,
    /// A null-inspecting call at the top of the field, over transparent
    /// arguments: `x is null`, `coalesce`, `fill_null` and `case`
    /// (rules P3 and P4). A row its rule finds poisoned is overwritten with a
    /// poisoned null. Nested deeper, such a call would hide poison from the
    /// rule of the expression around it, so it is not accepted there.
    Inspecting,
    /// An order-dependent call at the top of the field over a transparent
    /// argument, in an ungrouped update (rule P5): `lag` / `lead` move the
    /// poison with the row, `cumsum` / `cumprod` poison every row from the
    /// first poisoned one on, `fill_forward` / `fill_backward` poison the
    /// poisoned row and the nulls they would fill from it.
    Ordered,
    /// A transparent expression in which aggregate calls over transparent
    /// arguments stand as leaves, such as `sum(r)` or `x - mean(x)` (rule
    /// P5): every row of a group (the whole table, ungrouped) in which an
    /// aggregate reads a poisoned row is a poisoned null; elsewhere, as
    /// `Transparent`.
    Spread,
};

/// True when `expr` holds an aggregate call (`sum`, `mean`, ...).
[[nodiscard]] auto contains_aggregate_call(const Expr& expr) -> bool;

[[nodiscard]] auto field_poison_rule(const Expr& expr) -> FieldPoisonRule;

/// `expr` without the one-argument null-propagating calls around it (casts,
/// `abs`, ...): what `Inspecting` applies its rule to. Such a wrapper is P1,
/// so a row the inner rule poisons is poisoned in the field too (`count(x)`
/// lowers to `Int64(x is not null)`).
[[nodiscard]] auto peel_poison_wrappers(const Expr& expr) -> const Expr&;

}  // namespace ibex::ir
