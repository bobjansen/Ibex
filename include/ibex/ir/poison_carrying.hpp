// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

// Which `update` fields may keep their poison (SPEC.md 7.1,
// "Poison values", step 1b.3).
//
// A `panic` a row reaches yields a poisoned value, and the query fails only
// when a poisoned value is collected. Operators learn to carry poison one at a
// time; until an operator does, a field whose column it reads must collect its
// poison where it is computed (the phase 1 behaviour, which fails at least as
// often). This pass marks the fields whose column is consumed only by
// operators that carry poison, so their poison can stay in the table.

#include <ibex/ir/node.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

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
/// The hidden column that holds row poison: a row a filter kept because its
/// predicate was poisoned is null and poisoned here (its other columns are
/// untouched). Operators that carry row poison keep it with the row; the
/// result is collected with it and then loses it.
inline constexpr const char* kRowPoisonColumn = "\x1frow_poison";
/// The hidden column a sort adds for its unplaced rows: a row whose sort key
/// is poisoned has no known position, so the sort puts it before the others,
/// and this column is null and poisoned there (with the key's panic). A
/// row-local operator keeps it with its row; any other operator, and the
/// result, collects it (`CollectPoisonNode`), so the query fails only if an
/// unplaced row reaches something that depends on where it is.
inline constexpr const char* kUnplacedColumn = "\x1funplaced";
/// A projection lists `kUnplacedColumn` when a sort below may unplace rows;
/// the sort adds it only when one does, so a projection skips it when it is
/// missing (no row is unplaced).
[[nodiscard]] inline auto is_unplaced_column(std::string_view name) -> bool {
    return name == kUnplacedColumn;
}
void mark_poison_carrying(Node& root, const SourcePoison* sources = nullptr);

/// True when a predicate holds a `panic` whose poison its rule passes on
/// (`FieldPoisonRule::Nested` or `Inspecting`): the filter evaluates it with
/// its poison and decides each row by Kleene logic, so a row that a guard
/// (`y != 0 && ..`) drops never reaches the `panic`. A filter that does not
/// carry row poison then collects only the rows it cannot decide.
[[nodiscard]] auto predicate_evaluates_poison(const Expr& predicate) -> bool;

/// A filter that runs whole-table with its predicate's poison: one that
/// carries row poison, or whose predicate `predicate_evaluates_poison`.
[[nodiscard]] auto filter_evaluates_poison(const FilterNode& filter) -> bool;

/// True when an expression anywhere in `plan` calls `panic`: its result may
/// hold poison. A `let` binds such a plan rather than its table, so that
/// each read collects only the poison that read reaches.
[[nodiscard]] auto plan_contains_panic(const Node& plan) -> bool;

/// Poisonability, for the rewrites that read a key on more rows than the
/// plan as written does (join reordering): false only when nothing in
/// `plan` can be poisoned -- no `panic`, no scan of a source in `poisoned`,
/// and no literal when `literals` may be.
[[nodiscard]] auto may_hold_poison(const Node& plan, const std::set<std::string>& poisoned,
                                   bool literals) -> bool;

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
    /// Rules P1-P4 applied at every level of a row-local expression, so that
    /// a null-inspecting call or a `panic` may stand below other operators:
    /// `y != 0 && case { y == 0 => panic(..), else => x / y > 0 }`. `&&` and
    /// `||` decide as Kleene logic (`false && p` is `false`). The runtime
    /// computes its value with each `panic` read as a NULL, then its poison
    /// bottom-up (`evaluate_field_carrying`).
    Nested,
};

/// True when `expr` is row-local and every operator in it passes poison on
/// by rules P1-P4: the expressions `FieldPoisonRule::Nested` covers.
[[nodiscard]] auto is_nested_transparent(const Expr& expr) -> bool;

/// `expr` with each `panic` read as a NULL: a case arm becomes `NULL`, and
/// coalesce's last argument is dropped. Its value is the expression's at
/// every row a `panic` does not reach.
[[nodiscard]] auto without_panics(const Expr& expr) -> Expr;

/// True when `expr` holds an aggregate call (`sum`, `mean`, ...).
[[nodiscard]] auto contains_aggregate_call(const Expr& expr) -> bool;

[[nodiscard]] auto field_poison_rule(const Expr& top) -> FieldPoisonRule;

/// True when a field or the guard of `update` holds a `panic`: a rewrite
/// barrier. Such a `panic` may be collected where it is computed (its field
/// is `Collects`, or a consumer above cannot take its poison, such as a group
/// or order key), so it fails for every row that reaches it, and which rows
/// reach it must not depend on the plan: no rewrite drops rows below it that
/// the query drops above it (SPEC.md 7.1, "Plan rewrites"). Where its poison
/// is carried instead, the rows are dropped with their poison above it, so
/// leaving them in changes nothing.
[[nodiscard]] auto update_holds_panic(const UpdateNode& update) -> bool;

/// An aggregate's argument that holds a `panic` and is row-local, by a rule
/// that carries poison (not `Collects`). A grouped update computes it first,
/// as a hidden row-local field that carries its poison, so the aggregate then
/// reads a poisoned column (P5): `sum(case { x == 2 => panic(..), else => x })`
/// means what naming the `case` in an earlier `update` does.
[[nodiscard]] auto is_hoistable_aggregate_argument(const Expr& arg) -> bool;

/// `expr` with each hoistable argument of an aggregate call replaced by the
/// column `name(i)`, `i` its position in `hoisted`, to which the argument is
/// appended. `expr` itself when it has none.
[[nodiscard]] auto hoist_aggregate_arguments(Expr expr,
                                             const std::function<std::string(std::size_t)>& name,
                                             std::vector<Expr>& hoisted) -> Expr;

/// `expr` without the one-argument null-propagating calls around it (casts,
/// `abs`, ...): what `Inspecting` applies its rule to. Such a wrapper is P1,
/// so a row the inner rule poisons is poisoned in the field too (`count(x)`
/// lowers to `Int64(x is not null)`).
[[nodiscard]] auto peel_poison_wrappers(const Expr& expr) -> const Expr&;

}  // namespace ibex::ir
