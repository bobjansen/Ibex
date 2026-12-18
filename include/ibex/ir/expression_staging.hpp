// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

/// How an expression is evaluated: the calls in it that read rows other than
/// their own, each a stage computed over the rows it needs, and the
/// row-local expression over the stages' columns that is left (SPEC.md 9.4:
/// evaluate the argument, apply the call, evaluate the enclosing
/// expression). The structure follows from the expression and the operator
/// around it alone, whatever the values its columns hold: poison analysis,
/// the optimizer and the executors all read it rather than rediscovering it.

#include <ibex/ir/node.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <vector>

namespace ibex::ir {

/// Which rows a stage reads to compute one row of its result.
enum class EvaluationScope : std::uint8_t {
    /// Its own row: an order-dependent call's argument.
    RowLocal,
    /// Its neighbours in row order (within its group under `by`): `lag`,
    /// `lead`, `cumsum`, `cumprod`, `fill_forward`, `fill_backward`, and a
    /// rolling call that names its own window.
    Ordered,
    /// Its group's rows (every row without `by`): an aggregate call, and a
    /// placed `rank`.
    Group,
    /// Its window's rows, under a `window` clause: an aggregate or rolling
    /// call.
    Window,
};

/// One stage: `expression` computed into the column `output`. An
/// order-dependent call reads its argument as a column (an earlier stage's
/// or the input's); an aggregate's or rolling call's arguments are its own,
/// evaluated by its kernel.
struct ExpressionStage {
    EvaluationScope scope = EvaluationScope::RowLocal;
    Expr expression;
    std::string output;
};

enum class DecompositionKind : std::uint8_t {
    /// No stage: the expression reads its own row only.
    RowLocal,
    /// Stages, then a row-local residue over their columns.
    Staged,
    /// The residue still reads other rows (an order-dependent call whose
    /// argument reads other rows itself, a `rank`, an extern): it needs the
    /// whole input, as the expression did. An order-dependent call's
    /// argument that cannot be staged leaves the expression unstaged.
    WholeInput,
    /// A call the decomposition cannot read (an order-dependent call with no
    /// argument): left in the residue for its kernel to report.
    Invalid,
};

/// The operator around the expression, as far as it changes the structure.
/// Grouping does not: it changes how a scope is realized (`Ordered` and
/// `Group` run per group), not which stages there are.
struct ExpressionContext {
    /// A `window` clause: aggregate and rolling calls read the window.
    bool windowed = false;
    /// Placed for an operator that runs stages (`stage_update_field`,
    /// `stage_update_guard`, `stage_filter_predicate`): a `rank` is a `Group`
    /// stage, computed over its partition's rows, rather than left in the
    /// residue for the operator to run whole (which an expression evaluator
    /// can do only at the top of a field).
    bool stage_rank = false;
};

/// How one call is evaluated: over its own row (its arguments then decide),
/// as a stage of `scope`, or by reading the whole input in a way no stage
/// describes (an order-dependent call other than the staged ones, a
/// generator, an extern or plugin call, which cannot be classified).
struct CallEvaluation {
    enum class Kind : std::uint8_t { RowLocal, Staged, WholeInput };
    Kind kind = Kind::RowLocal;
    EvaluationScope scope = EvaluationScope::RowLocal;
    /// Its result depends on the order of the rows it reads, not only on
    /// which they are: an ordered or rolling call, any call in a window, an
    /// order-reading aggregate (`first`, `last`, `ewma`), and every
    /// `WholeInput` call, which cannot be shown not to.
    bool in_order = false;
};
[[nodiscard]] auto classify_call(const CallExpr& call, const ExpressionContext& context)
    -> CallEvaluation;

/// Which rows an expression reads to compute one of its rows, from how
/// each call in it is evaluated (`classify_call`), arguments included: what
/// `decompose` would stage, without building the stages.
struct EvaluationNeeds {
    bool ordered = false;      // an `Ordered` stage: neighbours in row order
    bool group = false;        // a `Group` stage: its group's rows
    bool window = false;       // a `Window` stage: its window's rows
    bool whole_input = false;  // a call (or `rank`) no stage describes
    bool in_order = false;     // a call whose result depends on row order

    /// Its own row only: evaluable over any subset of rows, in any order.
    [[nodiscard]] auto row_local() const -> bool {
        return !ordered && !group && !window && !whole_input;
    }
    /// Its own row, and at most its whole group (an aggregate's value is the
    /// same on every row of the group): no neighbours, no window.
    [[nodiscard]] auto row_or_group_local() const -> bool {
        return !ordered && !window && !whole_input;
    }
    /// Reordering its input rows reorders its result with them and changes
    /// nothing else: it may move across an `order` (or any reordering).
    [[nodiscard]] auto order_independent() const -> bool { return !in_order; }
};
[[nodiscard]] auto evaluation_needs(const Expr& expr, const ExpressionContext& context = {})
    -> EvaluationNeeds;

/// `stages` in dependency order (a stage reads only the input and earlier
/// stages), then `residue` over their columns. When the whole expression is
/// one staged call, `residue` is its stage's column (`direct_stage`): an
/// executor may compute that stage straight into its destination.
struct Decomposition {
    DecompositionKind kind = DecompositionKind::RowLocal;
    std::vector<ExpressionStage> stages;
    Expr residue;
};

/// `expr` decomposed; stage `i`'s column is `name(i)`.
[[nodiscard]] auto decompose(const Expr& expr, const ExpressionContext& context,
                             const std::function<std::string(std::size_t)>& name) -> Decomposition;

/// The stage whose column is the whole residue, or nullptr.
[[nodiscard]] auto direct_stage(const Decomposition& decomposition) -> const ExpressionStage*;

/// Whether `call` is evaluated as an `Ordered` stage over its argument as a
/// column (`lag`, `lead`, `cumsum`, `cumprod`, `fill_forward`,
/// `fill_backward`).
[[nodiscard]] auto is_staged_ordered_call(const CallExpr& call) -> bool;

/// `expr` with each column reference named in `columns` replaced by its
/// expression.
void substitute_columns(Expr& expr, const std::function<const Expr*(const std::string&)>& columns);

/// A stage as its operator runs it: a field computing its column.
struct FieldStage {
    EvaluationScope scope = EvaluationScope::RowLocal;
    FieldSpec field;
};

/// An update field or a filter predicate placed for its operator: `stages`
/// in order, each computed over every row of the operator's input, unguarded
/// (a `Window` stage: by the window, as one of its fields), then `residue`,
/// which the operator evaluates itself (under its guard; after the window
/// when a stage is `Window`). No stages when the operator runs the field as
/// it is.
///
/// Invariant: every stage and the residue read the same version of every
/// column the original expression reads (its values, validity and poison).
/// A stage run ahead of an update reads no column an earlier field writes;
/// an operator that runs its fields in passes (a window, then the residues
/// after it) starts a new pass at a field that reads, or writes, a column
/// another field of the pass writes or reads (`runtime::place_update`).
struct StagedField {
    std::vector<FieldStage> stages;
    FieldSpec residue;
};

/// The field of `update` before field `index` whose value a read of `name`
/// in that field sees: in an unguarded update fields run in order, so a read
/// of a column an earlier field wrote sees that field's value. None when it
/// reads the input (a guarded update's fields all read the input as it
/// stood, its snapshot).
[[nodiscard]] auto earlier_writer(const UpdateNode& update, std::size_t index,
                                  const std::string& name) -> std::optional<std::size_t>;

/// `update.fields()[index]` placed for its update (`decompose`); `windowed`:
/// under a `window` clause. An unguarded update outside a `window` clause
/// runs a field's stages right before the field, after the fields before
/// it, and a call that is the whole field stays in it; a `rank` below the
/// top is a stage, and so are aggregates below the top (without `by`, over
/// every row). A windowed update runs
/// its order-dependent calls ahead of itself, the top one too, unless one reads a column an earlier
/// field writes; in a window, the rolling calls below the top of an unguarded field are `Window`
/// stages when what is left is row-local and reads no other field of the update. A guarded update
/// outside a `window` clause runs every call that reads other rows ahead of
/// itself, over every row (per group under `by`), the top one too:
/// order-dependent, rolling and aggregate calls and `rank`
/// (`ExpressionContext::stage_rank`); what is left is row-local unless a call
/// no stage describes (an extern) remains.
[[nodiscard]] auto stage_update_field(const UpdateNode& update, std::size_t index, bool windowed,
                                      const std::function<std::string(std::size_t)>& name)
    -> StagedField;

/// A guarded update's guard placed as its fields are (`stage_update_field`):
/// its stages computed ahead of the update over every row, then the guard
/// over their columns; `windowed`, under a `window` clause, where a rolling
/// call or an aggregate reads its row's frame. No stages for an unguarded
/// update.
[[nodiscard]] auto stage_update_guard(const UpdateNode& update,
                                      const std::function<std::string(std::size_t)>& name,
                                      bool windowed = false) -> StagedField;

/// A filter predicate placed for its filter: each order-dependent or
/// rolling call, the top one too, a stage computed over every row of the
/// filter's input (SPEC.md 9.4: it reads its neighbours, not the rows the
/// filter keeps), then the predicate over their columns.
[[nodiscard]] auto stage_filter_predicate(const Expr& predicate,
                                          const std::function<std::string(std::size_t)>& name)
    -> StagedField;

}  // namespace ibex::ir
