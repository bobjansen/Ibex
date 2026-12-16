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
/// Each scan passes every poisoned column of its source on
/// (`ScanNode::poison_allowance`). `sources`, when given, names each
/// source's poisoned columns (a `let` that bound a poisoned table), so that
/// the fields reading them keep their marks.
using SourcePoison = std::map<std::string, std::set<std::string>>;
/// A `SourcePoison` key: the literal columns of every `Table { }` may hold
/// poison (the testing hook `runtime::inject_source_poison` is on).
inline constexpr const char* kLiteralSources = "\x1fliterals";
/// The name this pass gives row poison, wherever it tracks what an operator
/// may hold or collect (`CollectPoisonNode::columns`, projection lists): a row
/// a filter kept because its predicate was poisoned may not exist. At run
/// time it is a table's `runtime::RowState::poisoned`, never a column.
/// Operators that carry row poison keep it with the row; the result is
/// collected with it and then loses it.
inline constexpr const char* kRowPoisonColumn = "\x1frow_poison";
/// The name this pass gives unplaced rows (`runtime::RowState::unplaced` at
/// run time): a row whose sort key is poisoned has no known position, so the
/// sort puts it before the others. A row-local operator keeps it with its
/// row; any other operator, and the result, collects it
/// (`CollectPoisonNode`), so the query fails only if an unplaced row reaches
/// something that depends on where it is.
inline constexpr const char* kUnplacedColumn = "\x1funplaced";
/// A projection lists the row-state names (`kUnplacedColumn`,
/// `kRowPoisonColumn`) when an operator below may make that state; they name
/// no column, so a projection skips them.
[[nodiscard]] inline auto is_optional_hidden_column(std::string_view name) -> bool {
    return name == kUnplacedColumn || name == kRowPoisonColumn;
}
void mark_poison_carrying(Node& root, const SourcePoison* sources = nullptr);

/// The pass is forward for the row-local operators and the limits
/// (plans/poison-propagation-plan.md, step 1a): filter, project, rename,
/// keyed order and top-k, head, tail, the fused filter-limits and row-local
/// updates decide what they carry from what their inputs may hold, never from
/// their consumers, and collect just before themselves only what they need
/// present. Scans pass every poisoned column on. Every other operator keeps
/// the marks its consumers' allowances give it, behind an adapter that
/// collects before it what those would not have let it receive.
///
/// How many operators that may see poison (an input that may hold it, or a
/// `panic` of their own) the last pass on this thread decided forward, and
/// how many it left to the legacy marks.
struct PoisonPassStats {
    std::size_t forward = 0;
    std::size_t legacy = 0;
};
[[nodiscard]] auto last_poison_pass_stats() -> PoisonPassStats;
/// Whether a join carries a poisoned key on the side whose rows it keeps
/// (SPEC.md 7.1, "Keys"): an inner, left, semi or anti equijoin with no
/// predicate, match selection, assertion or suffix clause, whose null keys
/// match nothing. Such a row may match any row of the other side that agrees
/// with it on its known keys: it becomes one row that may not exist per
/// such key (`kRowPoisonColumn`). Every other join collects its keys.
[[nodiscard]] inline auto join_expands_poisoned_keys(JoinKind kind, bool has_predicate,
                                                     std::size_t keys, NullMatch null_match,
                                                     const JoinExpect& expect, MatchSelection take,
                                                     const JoinSuffixPolicy& suffix) -> bool {
    return (kind == JoinKind::Inner || kind == JoinKind::Left || kind == JoinKind::Semi ||
            kind == JoinKind::Anti) &&
           !has_predicate && keys > 0 && null_match == NullMatch::Never &&
           !expect.asserts_anything() && take == MatchSelection::All && !suffix.present;
}

/// The columns of input `side` (0 left, 1 right) that a join `predicate`
/// reads, collected where the join reads them: each `left(name)` on the left,
/// each `right(name)` on the right, and an unqualified name on both (only one
/// side can hold it; a name both hold is an ambiguity the join rejects). A
/// lexical `^name` is no column. Shared by the pass and `runtime::join_tables`.
[[nodiscard]] auto join_predicate_reads(const Expr& predicate, std::size_t side)
    -> std::vector<std::string>;

/// The keys of input `side` (0 left, 1 right) that a join does not carry and
/// so collects where it reads them: every key of a join that does not expand
/// poisoned keys (`join_expands_poisoned_keys`), and the right keys of a
/// left, semi or anti join that does. An inner join that expands carries
/// both sides'. The pass collects them under the join; `runtime::join_tables`
/// collects them for a caller that has no pass below it.
[[nodiscard]] inline auto join_uncarried_keys(JoinKind kind, bool has_predicate,
                                              const std::vector<JoinKey>& keys,
                                              NullMatch null_match, const JoinExpect& expect,
                                              MatchSelection take, const JoinSuffixPolicy& suffix,
                                              std::size_t side) -> std::vector<std::string> {
    if (join_expands_poisoned_keys(kind, has_predicate, keys.size(), null_match, expect, take,
                                   suffix) &&
        (side == 0 || kind == JoinKind::Inner)) {
        return {};
    }
    std::vector<std::string> names;
    names.reserve(keys.size());
    for (const auto& key : keys) {
        names.push_back(side == 0 ? key.left : key.right);
    }
    return names;
}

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

/// Whether `node` runs on each chunk of its input on its own, so it can
/// stream over an operator that emits its rows a slice at a time: a filter, a
/// projection, a rename, or an update with no `by`, guard or tuple fields,
/// whose expressions call only classified scalar built-ins
/// (`is_subset_evaluable_expr`). An extern or plugin call is refused: a column
/// function is called once over all the rows of its clause (SPEC.md 11.3).
/// The runtime's operator building and the code generator both decide with
/// this, so the two backends stream the same operators.
[[nodiscard]] auto is_chunkwise_step(const Node& node) -> bool;

/// The join at the bottom of a chain of `is_chunkwise_step` operators that
/// starts at `top`, when it carries poison and expands poisoned keys
/// (`join_expands_poisoned_keys`): the rows those keys add then reach the
/// chain a slice at a time, and only the rows it keeps accumulate. Null when
/// `top` is not such a step or the chain ends anywhere else.
[[nodiscard]] auto poison_join_below_chunkwise_chain(const Node& top) -> const JoinNode*;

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

/// A field as its poison rules read it: in a guarded update,
/// `case { guard => expr, else => alias }` (the old column, or NULL where
/// `old_column` is false because the update adds it); otherwise its own
/// expression.
[[nodiscard]] auto guarded_field_expr(const UpdateNode& update, const FieldSpec& field,
                                      bool old_column = true) -> Expr;

/// True when `update` holds a `panic` whose poison is collected where it is
/// computed rather than carried: a rewrite barrier. Such a `panic` fails for
/// every row that reaches it, so which rows reach it must not depend on the
/// plan: no rewrite drops rows below it that the query drops above it
/// (SPEC.md 2.7, "Plan rewrites"). A carried `panic` is no barrier: the rows
/// a filter drops take their poison with them, below the update or above.
/// Kept for a guarded update whose guard or a field reads other rows (the
/// legacy pass decides it). Not
/// for an update under a `window` clause, which no such rewrite reaches.
[[nodiscard]] auto update_collects_panic(const UpdateNode& update) -> bool;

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
