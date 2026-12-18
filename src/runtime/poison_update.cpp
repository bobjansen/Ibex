// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Poison through grouped updates (SPEC.md 7.1, step 1b.3).
// Rare (a `panic` or a poisoned binding feeds the update), so the fields run
// one at a time rather than teaching each grouped kernel poison: a row-local
// field as an ungrouped update, which already carries poison (rules P1-P4),
// and a field that reads its group (an aggregate, an order-dependent call)
// over the input with its poison set aside, after which rule P5 is applied
// group by group:
//
//   - `FieldPoisonRule::Spread` (`sum(r)`, `x - mean(x)`): every row of a
//     group in which an aggregate reads a poisoned row is a poisoned null;
//     elsewhere the field's inputs' poison where it is null;
//   - `FieldPoisonRule::Ordered` (`lag(r, 1)`, `cumsum(r)`): the ungrouped
//     rule, within each group.
//
// Fields are evaluated in order, each seeing the ones before it, which is
// the clause's own semantics. A poisoned key decides the groups: collected.

#include <ibex/core/column.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/expression_staging.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <optional>
#include <robin_hood.h>
#include <set>
#include <source_location>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "execution_scope.hpp"
#include "interpreter_internal.hpp"
#include "row_reads.hpp"

namespace ibex::runtime {

namespace {

auto first_panic(const PoisonPtr& poison,
                 std::source_location caller = std::source_location::current()) -> std::string {
    return operator_panic(poison->sites.front(), caller);
}

/// The group-reading calls of `expr` (aggregates and rolling calls), which
/// `FieldPoisonRule::Spread` allows as leaves.
// NOLINTNEXTLINE(misc-no-recursion)
void spread_leaves(const ir::Expr& expr, std::vector<const ir::CallExpr*>& out) {
    std::visit(
        [&](const auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::CallExpr>) {
                const auto* info = ir::builtin_function_info(node.callee);
                if (ir::is_rolling_func(node.callee) ||
                    (info != nullptr && info->kind == ir::FnKind::Aggregate)) {
                    out.push_back(&node);
                    return;
                }
                for (const auto& arg : node.args) {
                    if (arg != nullptr) {
                        spread_leaves(*arg, out);
                    }
                }
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr> ||
                                 std::is_same_v<T, ir::LogicalExpr>) {
                if (node.left != nullptr) {
                    spread_leaves(*node.left, out);
                }
                if (node.right != nullptr) {
                    spread_leaves(*node.right, out);
                }
            }
        },
        expr.node);
}

/// The columns `expr` reads outside its group-reading calls.
// NOLINTNEXTLINE(misc-no-recursion)
void outside_leaves(const ir::Expr& expr, std::vector<ir::ColumnRef>& out) {
    std::visit(
        [&](const auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                out.push_back(node);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                const auto* info = ir::builtin_function_info(node.callee);
                if (ir::is_rolling_func(node.callee) ||
                    (info != nullptr && info->kind == ir::FnKind::Aggregate)) {
                    return;
                }
                for (const auto& arg : node.args) {
                    if (arg != nullptr) {
                        outside_leaves(*arg, out);
                    }
                }
                for (const auto& named : node.named_args) {
                    if (named.value != nullptr) {
                        outside_leaves(*named.value, out);
                    }
                }
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr> ||
                                 std::is_same_v<T, ir::LogicalExpr>) {
                if (node.left != nullptr) {
                    outside_leaves(*node.left, out);
                }
                if (node.right != nullptr) {
                    outside_leaves(*node.right, out);
                }
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                if (node.operand != nullptr) {
                    outside_leaves(*node.operand, out);
                }
            }
        },
        expr.node);
}

}  // namespace

auto spread_rows(const ir::Expr& expr, const Table& input, const ExecutionScope& scope,
                 const WindowClause* clause, const ColumnEvalCtx& ctx,
                 const std::function<bool(std::size_t)>& null_at,
                 std::map<PoisonRow, PanicSiteId>& out) -> std::expected<void, std::string> {
    const auto whole = RowRange::whole(input.rows());
    std::vector<const ir::CallExpr*> leaves;
    spread_leaves(expr, leaves);
    for (const auto* call : leaves) {
        // The call's arguments, each evaluated as any field with its poison:
        // a `case` arm not taken, a `coalesce` fallback not reached, adds
        // none. The first is kept, whose nulls decide `first`/`last`.
        std::optional<ComputedColumn> value;
        std::vector<PoisonPtr> parts;
        const auto evaluate = [&](const ir::ExprPtr& arg) -> std::expected<void, std::string> {
            if (arg == nullptr || std::holds_alternative<ir::Literal>(arg->node)) {
                return {};
            }
            auto column = evaluate_field_carrying(*arg, input, whole, ctx);
            if (!column) {
                return std::unexpected(std::move(column.error()));
            }
            if (column->validity.poisoned()) {
                parts.push_back(column->validity.poison);
            }
            if (!value.has_value() && &arg == &call->args.front()) {
                value = std::move(*column);
            }
            return {};
        };
        for (const auto& arg : call->args) {
            if (auto evaluated = evaluate(arg); !evaluated) {
                return evaluated;
            }
        }
        const std::size_t positional = parts.size();
        for (const auto& named : call->named_args) {
            if (auto evaluated = evaluate(named.value); !evaluated) {
                return evaluated;
            }
        }
        const auto read = poison::merge(parts);
        const bool rolling = ir::is_rolling_func(call->callee);
        // A row that may not exist is read by the other rows of its frame
        // (a rolling call) or its group (an aggregate): `propagate_reads`.
        const PoisonPtr& maybe = input.row_state.poisoned;
        const bool reads_maybe = maybe != nullptr && !maybe->empty();
        if (read == nullptr && !reads_maybe) {
            continue;
        }
        std::optional<RollingBounds> bounds;
        if (rolling) {
            std::optional<ir::Duration> duration;
            if (clause != nullptr) {
                duration = ir::Duration{clause->nanos};
            }
            auto spec = rolling_window_spec(*call, duration);
            if (!spec) {
                return std::unexpected(std::move(spec.error()));
            }
            auto resolved =
                rolling_bounds(*call, input, *spec, clause != nullptr && clause->aligned);
            if (!resolved) {
                return std::unexpected(std::move(resolved.error()));
            }
            bounds.emplace(std::move(*resolved));
        }
        // What each row reads among its group's rows. `first`/`last` read
        // only up to the row they return, `first_null`/`last_null` only the
        // group's end row: a poisoned row beyond that does not poison the
        // group (the rule `poison_aggregate_groups` applies to a `select`).
        // A named argument is read by the whole group. The first argument as
        // a literal (`first(1)`, `first(Int64(NULL))`) is evaluated by no
        // column: present in every row, or null in every row.
        const bool from_front = call->callee == "first" || call->callee == "first_null";
        const bool from_back = call->callee == "last" || call->callee == "last_null";
        const ir::Literal* literal =
            call->args.empty() ? nullptr : std::get_if<ir::Literal>(&call->args.front()->node);
        RowReads reads;
        std::function<bool(std::size_t)> null;
        if (bounds) {
            reads.kind = RowReads::Kind::Frame;
            reads.frame = &*bounds;
        } else if ((from_front || from_back) && (value.has_value() || literal != nullptr) &&
                   parts.size() == positional) {
            reads.kind = RowReads::Kind::Endpoint;
            reads.from_front = from_front;
            reads.skips_nulls = call->callee == "first" || call->callee == "last";
            null = [&](std::size_t row) {
                if (literal != nullptr) {
                    return std::holds_alternative<NullScalar>(literal->value);
                }
                return value->validity.has_value() && !(*value->validity)[row];
            };
        }
        const ReadUncertainty uncertainty{
            .cells = read.get(), .maybe = reads_maybe ? maybe.get() : nullptr, .null = null};
        propagate_reads(reads, scope, uncertainty, out);
    }
    // Elsewhere, as a transparent expression: the poison of the columns it
    // reads outside those calls, where it is null.
    std::vector<ir::ColumnRef> refs;
    outside_leaves(expr, refs);
    for (const auto& ref : refs) {
        const auto* entry = ref.lexical ? nullptr : input.find_entry(ref.name);
        if (entry == nullptr || !entry->validity.poisoned()) {
            continue;
        }
        const auto& set = *entry->validity.poison;
        for (std::size_t i = 0; i < set.rows.size(); ++i) {
            if (null_at(set.rows[i])) {
                out.emplace(set.rows[i], set.sites[i]);
            }
        }
    }
    return {};
}

namespace {

/// Overwrite `rows` of `entry` with poisoned nulls, each with its site.
void poison_rows(ColumnEntry& entry, const PoisonSet& set) {
    if (set.empty()) {
        return;
    }
    Nullness validity = entry.validity;
    if (!validity.has_value()) {
        validity.emplace(column_size(*entry.column), true);  // keeps the poison it carries
    }
    for (const auto row : set.rows) {
        validity->set(row, false);
    }
    PoisonSet copy = set;
    poison::add(validity.poison, poison::make(std::move(copy)));
    entry.validity = std::move(validity);
}

/// Rule P5 over the groups for one group-reading field, whose column `alias`
/// of `output` was computed from `input` with its poison set aside.
auto apply_group_poison(const ir::FieldSpec& field, const Table& input, Table& output,
                        const ExecutionScope& scope, const ColumnEvalCtx& ctx)
    -> std::expected<void, std::string> {
    const std::size_t rows = input.rows();
    const auto whole = RowRange::whole(rows);
    const auto inputs = input_poison(field.expr, input, whole);
    // A row that may not exist is read by the rest of its group.
    const PoisonPtr& maybe = input.row_state.poisoned;
    const bool has_maybe = maybe != nullptr && !maybe->empty();
    if (inputs == nullptr && !has_maybe) {
        return {};
    }
    const auto rule = ir::field_poison_rule(field.expr);
    if (!field.carry_poison ||
        (rule != ir::FieldPoisonRule::Spread && rule != ir::FieldPoisonRule::Ordered)) {
        return std::unexpected(first_panic(inputs != nullptr ? inputs : maybe));
    }
    const auto idx = output.index.find(field.alias);
    if (idx == output.index.end()) {
        return std::unexpected("update: result column '" + field.alias + "' not found");
    }
    ColumnEntry& out = output.columns[idx->second];
    std::map<PoisonRow, PanicSiteId> poisoned;

    if (rule == ir::FieldPoisonRule::Spread) {
        if (auto spread = spread_rows(
                field.expr, input, scope, nullptr, ctx,
                [&](std::size_t row) { return is_null(out, row); }, poisoned);
            !spread) {
            return spread;
        }
    } else {
        // Ordered: the ungrouped rule, inside each group.
        if (auto ordered = ordered_poison_rows(field.expr, input, whole, ctx, &scope, poisoned);
            !ordered) {
            return ordered;
        }
    }
    PoisonSet set;
    for (const auto& [row, site] : poisoned) {
        set.rows.push_back(row);
        set.sites.push_back(site);
    }
    poison_rows(out, set);
    return {};
}

}  // namespace

namespace {

constexpr const char* kSourceRow = "\x1fpoison_source_row";

/// Overwrite rows of `entry` with poisoned nulls: `poisoned` maps source
/// rows to their panic, `out_row` a source row to its row in `entry`.
void poison_source_rows(ColumnEntry& entry, const std::map<PoisonRow, PanicSiteId>& poisoned,
                        const std::vector<std::size_t>& out_row) {
    std::map<PoisonRow, PanicSiteId> by_out;
    for (const auto& [row, site] : poisoned) {
        by_out.emplace(static_cast<PoisonRow>(out_row[row]), site);
    }
    PoisonSet set;
    for (const auto& [row, site] : by_out) {
        set.rows.push_back(row);
        set.sites.push_back(site);
    }
    poison_rows(entry, set);
}

/// The columns a `window` clause's update outputs: without the row ids, and
/// with `select` only the time index, the keys and the fields.
auto window_output(const Table& windowed, const ir::WindowNode& window,
                   const ir::UpdateNode& update) -> std::expected<Table, std::string> {
    std::vector<ir::ColumnRef> keep;
    robin_hood::unordered_set<std::string> seen;
    const auto keep_col = [&](const std::string& name) {
        if (seen.insert(name).second) {
            keep.push_back(ir::ColumnRef{.name = name});
        }
    };
    if (window.select_only()) {
        if (windowed.time_index().has_value()) {
            keep_col(*windowed.time_index());
        }
        for (const auto& key : update.group_by()) {
            keep_col(key.name);
        }
        for (const auto& field : update.fields()) {
            keep_col(field.alias);
        }
    } else {
        for (const auto& entry : windowed.columns) {
            if (entry.name != kSourceRow) {
                keep_col(entry.name);
            }
        }
    }
    return project_table(windowed, keep);
}

}  // namespace

namespace {

/// One pass of a windowed update over `source`: every field computed by
/// the window, its poison by the rules the fields carry (P5 over each row's
/// window or prefix), read from `source` as the fields' expressions do.
auto run_window_pass(const Table& source, const ir::WindowNode& window,
                     const ir::UpdateNode& update, const ExecutionScope& scope,
                     const ScalarRegistry* scalars, const ExternRegistry* externs,
                     const ExecutionContext& exec) -> std::expected<Table, std::string> {
    const std::size_t rows = source.rows();
    // The windowed kernels never see poison, nor the row state, which is
    // carried below; the row ids say where each source row went.
    Table clean = source;
    clean.row_state = {};
    std::map<std::string, PoisonPtr> set_aside;
    for (auto& entry : clean.columns) {
        if (entry.validity.poisoned()) {
            set_aside.emplace(entry.name, std::move(entry.validity.poison));
            entry.validity.poison = nullptr;
        }
    }
    std::vector<ir::FieldSpec> plain = update.fields();
    for (auto& field : plain) {
        field.carry_poison = false;
    }
    if (set_aside.empty() && source.row_state.empty()) {
        // Nothing to carry (a guard that never fired): no rows to track.
        auto windowed = update.group_by().empty()
                            ? windowed_update_table(std::move(clean), plain, window.duration(),
                                                    scalars, externs, exec, window.aligned())
                            : grouped_windowed_update_table(
                                  std::move(clean), plain, window.duration(), update.group_by(),
                                  scalars, externs, exec, window.aligned(), scope);
        if (!windowed.has_value()) {
            return windowed;
        }
        return window_output(*windowed, window, update);
    }
    {
        Column<std::int64_t> ids;
        ids.reserve(rows);
        for (std::size_t r = 0; r < rows; ++r) {
            ids.push_back(static_cast<std::int64_t>(r));
        }
        clean.add_column(kSourceRow, std::move(ids));
    }
    auto windowed = update.group_by().empty()
                        ? windowed_update_table(std::move(clean), plain, window.duration(), scalars,
                                                externs, exec, window.aligned())
                        : grouped_windowed_update_table(std::move(clean), plain, window.duration(),
                                                        update.group_by(), scalars, externs, exec,
                                                        window.aligned(), scope);
    if (!windowed.has_value()) {
        return windowed;
    }
    const auto* id_entry = windowed->find_entry(kSourceRow);
    if (id_entry == nullptr || windowed->rows() != rows) {
        return std::unexpected("window: lost track of its rows");
    }
    const auto& ids = std::get<Column<std::int64_t>>(*id_entry->column);
    std::vector<std::size_t> source_row(rows);
    std::vector<std::size_t> out_row(rows);
    for (std::size_t o = 0; o < rows; ++o) {
        source_row[o] = static_cast<std::size_t>(ids[o]);
        out_row[source_row[o]] = o;
    }
    // The rows come out as the scope lays them out (`ExecutionScope::laid_out`),
    // which the passes after this one take as their scope.
    if (!update.group_by().empty()) {
        std::size_t o = 0;
        for (std::size_t p = 0; p < scope.partition_count(); ++p) {
            for (const auto row : scope.partition(p)) {
                if (source_row[o++] != row) {
                    return std::unexpected("window: rows not laid out by their groups");
                }
            }
        }
    }
    const auto is_field = [&](const std::string& name) {
        return std::ranges::any_of(update.fields(),
                                   [&](const ir::FieldSpec& f) { return f.alias == name; });
    };
    for (auto& entry : windowed->columns) {
        if (const auto it = set_aside.find(entry.name);
            it != set_aside.end() && !is_field(entry.name)) {
            entry.validity.poison =
                poison::gather(it->second, std::span<const std::size_t>(source_row));
        }
    }
    // The row state follows the rows wherever the window put them.
    windowed->row_state =
        row_state::gather(source.row_state, std::span<const std::size_t>(source_row));
    const PoisonPtr& maybe = source.row_state.poisoned;
    const bool has_maybe = maybe != nullptr && !maybe->empty();

    const WindowClause clause{.nanos = window.duration().count(), .aligned = window.aligned()};
    const ColumnEvalCtx ctx{
        .scalars = scalars, .externs = externs, .window = std::nullopt, .exec = &exec};
    for (const auto& field : update.fields()) {
        const auto inputs = input_poison(field.expr, source, RowRange::whole(rows));
        const auto rule = ir::field_poison_rule(field.expr);
        // A row that may not exist is read by the rest of its window, prefix
        // or offset; a row-local field reads only its own row.
        const bool reads_maybe = has_maybe && (rule == ir::FieldPoisonRule::Spread ||
                                               rule == ir::FieldPoisonRule::Ordered);
        if (inputs == nullptr && !reads_maybe) {
            continue;
        }
        if (!field.carry_poison ||
            (rule != ir::FieldPoisonRule::Transparent && rule != ir::FieldPoisonRule::Spread &&
             rule != ir::FieldPoisonRule::Ordered)) {
            return std::unexpected(first_panic(inputs != nullptr ? inputs : maybe));
        }
        const auto idx = windowed->index.find(field.alias);
        if (idx == windowed->index.end()) {
            return std::unexpected("window: result column '" + field.alias + "' not found");
        }
        ColumnEntry& out = windowed->columns[idx->second];
        std::map<PoisonRow, PanicSiteId> poisoned;
        if (rule == ir::FieldPoisonRule::Ordered) {
            // The ungrouped rule, inside each of the scope's partitions.
            if (auto ordered = ordered_poison_rows(field.expr, source, RowRange::whole(rows), ctx,
                                                   &scope, poisoned);
                !ordered) {
                return std::unexpected(std::move(ordered.error()));
            }
        } else if (auto spread = spread_rows(
                       field.expr, source, scope, &clause, ctx,
                       [&](std::size_t row) { return is_null(out, out_row[row]); }, poisoned);
                   !spread) {
            return std::unexpected(std::move(spread.error()));
        }
        poison_source_rows(out, poisoned, out_row);
    }

    return window_output(*windowed, window, update);
}

}  // namespace

auto window_update_carrying_poison(const Table& source, const ir::WindowNode& window,
                                   const ir::UpdateNode& update, const ScalarRegistry* scalars,
                                   const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    if (update.guard() != nullptr) {
        return guarded_window_update(source, window, update, scalars, externs, exec);
    }
    if (!source.time_index().has_value()) {
        return std::unexpected(
            "window requires a TimeFrame — use as_timeframe() to designate a timestamp column");
    }
    for (const auto& key : update.group_by()) {
        if (const auto* entry = source.find_entry(key.name);
            entry != nullptr && entry->validity.poisoned()) {
            return std::unexpected(first_panic(entry->validity.poison));
        }
    }
    // Each field in its stages (`place_update`): order-dependent calls read
    // no window, so they run first, and the window's fields read their
    // columns. The window then runs in passes: rolling calls below the top
    // of a field as fields of their own, the expressions around them after
    // it, row-locally over their columns, and a field that depends on
    // another of the same pass in the next.
    auto placed = place_update(update, true, scalars, externs);
    // The groups are decided once, here, and every stage and pass reads them
    // (SPEC.md 7.4): a pass lays the rows out group by group, and the next
    // takes the scope laid out the same way.
    const auto enter =
        [&](const Table& table,
            const std::vector<ir::ColumnRef>& keys) -> std::expected<ExecutionScope, std::string> {
        if (keys.empty()) {
            return ExecutionScope::whole(table.rows());
        }
        return ExecutionScope::grouped(table, keys, exec);
    };
    if (!placed.staged() && !collects_first(update.fields())) {
        auto scope = enter(source, update.group_by());
        if (!scope) {
            return std::unexpected(std::move(scope.error()));
        }
        return run_window_pass(source, window, update, *scope, scalars, externs, exec);
    }
    Table current = source;
    // The groups, decided once on the input as it arrived (SPEC.md 7.4): a
    // pass that overwrites a key does not regroup the passes after it, which
    // run over this scope (laid out by each pass), not over the key columns.
    const std::vector<ir::ColumnRef>& group_by = update.group_by();
    auto entered = enter(current, group_by);
    if (!entered) {
        return std::unexpected(std::move(entered.error()));
    }
    ExecutionScope scope = std::move(*entered);
    if (!placed.ahead.empty()) {
        const ir::UpdateNode ahead(update.id(), {}, {}, group_by);
        auto staged =
            run_stages(current, ahead, std::move(placed.ahead), scalars, externs, exec, &scope);
        if (!staged) {
            return std::unexpected(std::move(staged.error()));
        }
        current = std::move(*staged);
    }
    // Every column stays for the fields after each pass.
    ir::WindowNode keep_all(window.id(), window.duration());
    keep_all.set_aligned(window.aligned());
    for (auto& pass : placed.passes) {
        // What a field of the pass collects first, before the pass runs: a
        // field that reads another's column is in a later pass than it.
        std::vector<std::string> collect;
        for (auto* part : {&pass.window, &pass.after}) {
            for (auto& field : *part) {
                collect.insert(collect.end(), field.collect_first.begin(),
                               field.collect_first.end());
                field.collect_first.clear();
            }
        }
        if (auto error = collect_poison_node(current, collect, false)) {
            return std::unexpected(std::move(*error));
        }
        ir::UpdateNode fields(update.id(), std::move(pass.window), {}, group_by);
        if (update.guard() != nullptr) {
            fields.set_guard(*update.guard());
        }
        fields.set_carry_poison(update.carry_poison());
        auto windowed = run_window_pass(current, keep_all, fields, scope, scalars, externs, exec);
        if (!windowed) {
            return windowed;
        }
        current = std::move(*windowed);
        scope = scope.laid_out();
        if (!pass.after.empty()) {
            auto after = update_table(std::move(current), pass.after, scalars, externs, exec);
            if (!after) {
                return after;
            }
            current = std::move(*after);
        }
    }
    // The columns in the order one pass gives: the input's, then the new
    // fields in the update's order.
    std::vector<ir::ColumnRef> order;
    robin_hood::unordered_set<std::string> placed_columns;
    order.reserve(current.columns.size());
    const auto place = [&](const std::string& name) {
        if (current.find_entry(name) != nullptr && placed_columns.insert(name).second) {
            order.push_back(ir::ColumnRef{.name = name});
        }
    };
    for (const auto& entry : source.columns) {
        place(entry.name);
    }
    for (const auto& field : update.fields()) {
        place(field.alias);
    }
    for (const auto& entry : current.columns) {
        place(entry.name);
    }
    auto ordered = project_table(current, order);
    if (!ordered) {
        return ordered;
    }
    auto shown = window_output(*ordered, window, update);
    if (!shown) {
        return shown;
    }
    return drop_hidden_columns(*shown, placed.hidden);
}

auto guarded_window_update(const Table& source, const ir::WindowNode& window,
                           const ir::UpdateNode& update, const ScalarRegistry* scalars,
                           const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    if (!update.tuple_fields().empty()) {
        return std::unexpected("window: a guarded window update does not support tuple fields");
    }
    if (!source.time_index().has_value()) {
        return std::unexpected(
            "window requires a TimeFrame — use as_timeframe() to designate a timestamp column");
    }
    // The placement: every call that reads other rows, in the guard or a
    // field, is a stage computed over every row, before the guard selects any
    // (SPEC.md 5.3); what is left is row-local.
    std::vector<ir::FieldStage> stages;
    std::vector<std::string> hidden;
    const auto take = [&](ir::StagedField staged) -> std::expected<ir::FieldSpec, std::string> {
        for (auto& stage : staged.stages) {
            stage.field.expr =
                resolve_ordered_scalars(std::move(stage.field.expr), scalars, externs);
            stage.field.carry_poison = true;
            hidden.push_back(stage.field.alias);
            stages.push_back(std::move(stage));
        }
        if (!ir::evaluation_needs(staged.residue.expr).row_local()) {
            return std::unexpected(
                "window: a guarded window update does not support a call no stage describes (an "
                "extern) yet");
        }
        return std::move(staged.residue);
    };
    const auto name = [&](std::size_t stage) {
        return "\x1f"
               "window_stage_" +
               std::to_string(hidden.size() + stage);
    };
    auto guard = take(ir::stage_update_guard(update, name, true));
    if (!guard) {
        return std::unexpected(std::move(guard.error()));
    }
    std::vector<ir::FieldSpec> rest;
    rest.reserve(update.fields().size());
    for (std::size_t index = 0; index < update.fields().size(); ++index) {
        auto residue = take(ir::stage_update_field(update, index, true, name));
        if (!residue) {
            return std::unexpected(std::move(residue.error()));
        }
        rest.push_back(std::move(*residue));
    }
    // Keep dependency order across scope changes. A rank sees its entire
    // group, while a window reduction sees only its frame. After the first
    // grouped window pass the same partitions have group-major row ids.
    Table current = source;
    if (!stages.empty() || !update.group_by().empty()) {
        for (const auto& key : update.group_by()) {
            if (const auto* entry = source.find_entry(key.name);
                entry != nullptr && entry->validity.poisoned()) {
                return std::unexpected(first_panic(entry->validity.poison));
            }
        }
        auto scope = ExecutionScope::grouped(source, update.group_by(), exec);
        if (!scope) {
            return std::unexpected(std::move(scope.error()));
        }
        ir::WindowNode keep_all(window.id(), window.duration());
        keep_all.set_aligned(window.aligned());
        bool laid_out = false;
        const auto run_window =
            [&](std::vector<ir::FieldSpec> fields) -> std::expected<Table, std::string> {
            const ir::UpdateNode pass(update.id(), std::move(fields), {}, update.group_by());
            return run_window_pass(current, keep_all, pass, *scope, scalars, externs, exec);
        };
        for (std::size_t i = 0; i < stages.size();) {
            const bool windowed = stages[i].scope == ir::EvaluationScope::Window;
            std::vector<ir::FieldSpec> batch;
            do {
                batch.push_back(std::move(stages[i++].field));
            } while (i < stages.size() &&
                     (stages[i].scope == ir::EvaluationScope::Window) == windowed);
            auto result = windowed ? run_window(std::move(batch))
                                   : run_stages(current, update, std::move(batch), scalars, externs,
                                                exec, &*scope);
            if (!result) {
                return result;
            }
            current = std::move(*result);
            if (windowed && !laid_out) {
                *scope = scope->laid_out();
                laid_out = true;
            }
        }
        if (!laid_out && !update.group_by().empty()) {
            auto layout = run_window({});
            if (!layout) {
                return layout;
            }
            current = std::move(*layout);
        }
    }
    // The guard and the rest of each field, row-locally over the stages'
    // columns: a rejected row keeps its old cell, or null in a new column.
    ir::UpdateNode guarded(update.id(), std::move(rest));
    guarded.set_guard(std::move(guard->expr));
    auto applied = apply_guarded_update(std::move(current), guarded, scalars, externs, exec);
    if (!applied) {
        return applied;
    }
    auto shown = window_output(*applied, window, update);
    if (!shown || hidden.empty()) {
        return shown;
    }
    return drop_hidden_columns(*shown, hidden);
}

namespace {

// NOLINTNEXTLINE(misc-no-recursion)
void resolve_ordered_scalars_in(ir::Expr& expr, const ScalarRegistry* scalars,
                                const ExternRegistry* externs) {
    const auto resolve = [&](ir::ExprPtr& arg) {
        if (arg == nullptr || std::holds_alternative<ir::Literal>(arg->node) ||
            ir::is_panic_call(*arg)) {
            return;
        }
        if (const auto* call = std::get_if<ir::CallExpr>(&arg->node);
            call != nullptr && call->callee == "__null") {
            return;
        }
        auto value = evaluate_scalar_expr(*arg, scalars, externs);
        if (!value) {
            return;
        }
        ir::Expr literal;
        std::visit([&](const auto& scalar) { literal.node = ir::Literal{.value = scalar}; },
                   *value);
        arg = ir::make_expr_ptr(std::move(literal));
    };
    const auto child = [&](ir::ExprPtr& ptr) {
        if (ptr != nullptr) {
            resolve_ordered_scalars_in(*ptr, scalars, externs);
        }
    };
    std::visit(
        [&](auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::CallExpr>) {
                for (auto& arg : node.args) {
                    child(arg);
                }
                for (auto& named : node.named_args) {
                    child(named.value);
                }
                if (node.callee == "lag" || node.callee == "lead") {
                    for (std::size_t index = 1; index < node.args.size(); ++index) {
                        resolve(node.args[index]);
                    }
                    for (auto& named : node.named_args) {
                        if (named.name == "default") {
                            resolve(named.value);
                        }
                    }
                }
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr> ||
                                 std::is_same_v<T, ir::LogicalExpr>) {
                child(node.left);
                child(node.right);
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                child(node.operand);
            }
        },
        expr.node);
}

}  // namespace

auto resolve_ordered_scalars(ir::Expr expr, const ScalarRegistry* scalars,
                             const ExternRegistry* externs) -> ir::Expr {
    resolve_ordered_scalars_in(expr, scalars, externs);
    return expr;
}

auto holds_unplaced_rank(const ir::Expr& expr) -> bool {
    return !std::holds_alternative<ir::RankExpr>(expr.node) &&
           ir::evaluation_needs(expr).whole_input;
}

auto place_update(const ir::UpdateNode& update, bool windowed, const ScalarRegistry* scalars,
                  const ExternRegistry* externs) -> PlacedUpdate {
    PlacedUpdate out;
    const bool in_pass = !windowed && update.guard() == nullptr;
    const bool guarded = !windowed && update.guard() != nullptr;
    out.fields.reserve(windowed ? 0 : update.fields().size());
    // A guarded update's stages run in an update of their own, which may
    // stage what they hold again: their columns are named apart.
    const auto stage_name = [&](std::size_t stage) {
        return (guarded ? "\x1f"
                          "guarded_stage_"
                        : "\x1f"
                          "stage_") +
               std::to_string(out.hidden.size() + stage);
    };
    if (guarded) {
        auto staged = ir::stage_update_guard(update, stage_name);
        for (auto& stage : staged.stages) {
            out.hidden.push_back(stage.field.alias);
            out.ahead.push_back(ir::FieldSpec{
                .alias = std::move(stage.field.alias),
                .expr = resolve_ordered_scalars(std::move(stage.field.expr), scalars, externs),
                .carry_poison = true});
        }
        out.guard = resolve_ordered_scalars(std::move(staged.residue.expr), scalars, externs);
    }
    // A windowed update's current pass, with the columns it reads and writes.
    PlacedUpdate::WindowPass pass;
    std::set<std::string> pass_reads;
    std::set<std::string> pass_writes;
    for (std::size_t index = 0; index < update.fields().size(); ++index) {
        const auto& field = update.fields()[index];
        std::vector<ir::FieldSpec> in_window;
        std::vector<ir::FieldSpec> after;
        // Outside a window every field is placed, whether or not it carries
        // poison: what it reads of other rows runs as stages ahead of it. In
        // a window a field that carries no poison runs as it is, unless its
        // placement stages a `rank`, which no window kernel runs.
        std::optional<ir::StagedField> placement;
        if (!windowed || field.carry_poison || holds_unplaced_rank(field.expr)) {
            placement = ir::stage_update_field(update, index, windowed, stage_name);
        }
        if (!placement.has_value()) {
            (windowed ? in_window : out.fields).push_back(field);
        } else {
            auto& staged = *placement;
            // What the field collects first is collected before any of its
            // parts runs.
            if (!staged.stages.empty()) {
                staged.stages.front().field.collect_first = std::move(staged.residue.collect_first);
                staged.residue.collect_first.clear();
            }
            bool reads_window = false;
            for (auto& stage : staged.stages) {
                stage.field.expr =
                    resolve_ordered_scalars(std::move(stage.field.expr), scalars, externs);
                out.hidden.push_back(stage.field.alias);
                if (stage.scope == ir::EvaluationScope::Window) {
                    reads_window = true;
                    in_window.push_back(std::move(stage.field));
                } else {
                    (in_pass ? out.fields : out.ahead).push_back(std::move(stage.field));
                }
            }
            staged.residue.expr =
                resolve_ordered_scalars(std::move(staged.residue.expr), scalars, externs);
            (reads_window ? after
             : windowed   ? in_window
                          : out.fields)
                .push_back(std::move(staged.residue));
        }
        if (!windowed) {
            continue;
        }
        // A guarded update's fields all read its input (no field reads
        // another's value), so they share one pass.
        std::set<std::string> reads;
        for (const auto* part : {&in_window, &after}) {
            for (const auto& placed : *part) {
                std::vector<ir::ColumnRef> refs;
                ir::collect_expr_columns(placed.expr, refs);
                for (const auto& ref : refs) {
                    if (!ref.lexical) {
                        reads.insert(ref.name);
                    }
                }
            }
        }
        const bool depends =
            std::ranges::any_of(
                reads, [&](const std::string& name) { return pass_writes.contains(name); }) ||
            pass_reads.contains(field.alias) || pass_writes.contains(field.alias);
        if (update.guard() == nullptr && depends) {
            out.passes.push_back(std::move(pass));
            pass = {};
            pass_reads.clear();
            pass_writes.clear();
        }
        pass_reads.insert(reads.begin(), reads.end());
        pass_writes.insert(field.alias);
        for (auto& placed : in_window) {
            pass.window.push_back(std::move(placed));
        }
        for (auto& placed : after) {
            pass.after.push_back(std::move(placed));
        }
    }
    if (windowed) {
        out.passes.push_back(std::move(pass));
    }
    return out;
}

auto collects_first(const std::vector<ir::FieldSpec>& fields) -> bool {
    return std::ranges::any_of(
        fields, [](const ir::FieldSpec& field) { return !field.collect_first.empty(); });
}

auto run_collecting_first(Table input, const std::vector<ir::FieldSpec>& fields,
                          const std::function<std::expected<Table, std::string>(
                              Table, const std::vector<ir::FieldSpec>&)>& run)
    -> std::expected<Table, std::string> {
    Table table = std::move(input);
    std::vector<ir::FieldSpec> segment;
    for (std::size_t index = 0; index <= fields.size(); ++index) {
        const bool collect = index < fields.size() && !fields[index].collect_first.empty();
        if ((index == fields.size() || collect) && !segment.empty()) {
            auto ran = run(std::move(table), segment);
            if (!ran) {
                return ran;
            }
            table = std::move(*ran);
            segment = {};
        }
        if (index == fields.size()) {
            break;
        }
        if (collect) {
            if (auto error = collect_poison_node(table, fields[index].collect_first, false)) {
                return std::unexpected(std::move(*error));
            }
        }
        segment.push_back(fields[index]);
        segment.back().collect_first.clear();
    }
    return table;
}

auto drop_hidden_columns(const Table& table, const std::vector<std::string>& hidden)
    -> std::expected<Table, std::string> {
    std::vector<ir::ColumnRef> keep;
    keep.reserve(table.columns.size());
    for (const auto& entry : table.columns) {
        if (std::ranges::find(hidden, entry.name) == hidden.end()) {
            keep.push_back(ir::ColumnRef{.name = entry.name});
        }
    }
    return project_table(table, keep);
}

auto run_stages(const Table& input, const ir::UpdateNode& update, std::vector<ir::FieldSpec> stages,
                const ScalarRegistry* scalars, const ExternRegistry* externs,
                const ExecutionContext& exec, const ExecutionScope* scope)
    -> std::expected<Table, std::string> {
    // Without `by`, a stage that aggregates reads every row as one partition.
    if (update.group_by().empty() && std::ranges::none_of(stages, [](const ir::FieldSpec& stage) {
            return ir::evaluation_needs(stage.expr).group;
        })) {
        return update_table(input, stages, scalars, externs, exec);
    }
    ir::UpdateNode grouped(update.id(), std::move(stages), {}, update.group_by());
    grouped.set_carry_poison(true);
    return grouped_update_carrying_poison(input, grouped, scalars, externs, exec, scope);
}

auto guarded_update_in_stages(Table input, const ir::UpdateNode& update, PlacedUpdate placed,
                              const ScalarRegistry* scalars, const ExternRegistry* externs,
                              const ExecutionContext& exec, const ExecutionScope* scope)
    -> std::expected<Table, std::string> {
    // The stages carry their poison when the update does (a field carries,
    // or the input holds rows that may not exist); otherwise a `panic` in
    // one is collected where it is computed, as the update would collect it.
    const bool carry =
        !input.row_state.empty() ||
        std::ranges::any_of(update.fields(), [](const auto& field) { return field.carry_poison; });
    Table table = std::move(input);
    if (!placed.ahead.empty()) {
        for (auto& stage : placed.ahead) {
            stage.carry_poison = carry;
        }
        auto staged =
            run_stages(table, update, std::move(placed.ahead), scalars, externs, exec, scope);
        if (!staged) {
            return staged;
        }
        table = std::move(*staged);
    }
    ir::UpdateNode rest(update.id(), std::move(placed.fields));
    rest.set_guard(placed.guard.has_value() ? *placed.guard : *update.guard());
    rest.set_carry_poison(update.carry_poison());
    auto output = apply_guarded_update(std::move(table), rest, scalars, externs, exec);
    if (!output || placed.hidden.empty()) {
        return output;
    }
    return drop_hidden_columns(*output, placed.hidden);
}

auto grouped_guarded_update(Table input, const ir::UpdateNode& update,
                            const ScalarRegistry* scalars, const ExternRegistry* externs,
                            const ExecutionContext& exec) -> std::expected<Table, std::string> {
    if (!update.tuple_fields().empty()) {
        return std::unexpected(
            "guarded update (where ... update) does not support tuple-bound fields yet");
    }
    for (const auto& key : update.group_by()) {
        if (const auto* entry = input.find_entry(key.name);
            entry != nullptr && entry->validity.poisoned()) {
            return std::unexpected(first_panic(entry->validity.poison));
        }
    }
    // What reads other rows -- in the guard and in each field -- reads its
    // whole group, not the rows the guard takes (SPEC.md 5.3): its stages
    // (`place_update`) run ahead over every row, per group, into hidden
    // columns. What is left is row-local, and runs as the ungrouped guarded
    // update does: on the rows the guard takes, each field reading the
    // input as it arrived. A call no stage describes (an extern) would have
    // to run over each group's rows whole: not supported yet.
    auto placed = place_update(update, false, scalars, externs);
    const auto row_local = [](const ir::Expr& expr) {
        return ir::evaluation_needs(expr).row_local();
    };
    if ((placed.guard.has_value() && !row_local(*placed.guard)) ||
        !std::ranges::all_of(placed.fields,
                             [&](const ir::FieldSpec& field) { return row_local(field.expr); })) {
        return std::unexpected(
            "guarded update (where ... update) with `by` does not support a call no stage "
            "describes (an extern or plugin call reading other rows) yet");
    }
    // The groups, decided once on the input as it arrived (SPEC.md 7.4).
    auto scope = ExecutionScope::grouped(input, update.group_by(), exec);
    if (!scope) {
        return std::unexpected(std::move(scope.error()));
    }
    return guarded_update_in_stages(std::move(input), update, std::move(placed), scalars, externs,
                                    exec, &*scope);
}

auto grouped_update_carrying_poison(Table input, const ir::UpdateNode& update,
                                    const ScalarRegistry* scalars, const ExternRegistry* externs,
                                    const ExecutionContext& exec, const ExecutionScope* entered)
    -> std::expected<Table, std::string> {
    if (update.guard() != nullptr) {
        return grouped_guarded_update(std::move(input), update, scalars, externs, exec);
    }
    for (const auto& key : update.group_by()) {
        if (const auto* entry = input.find_entry(key.name);
            entry != nullptr && entry->validity.poisoned()) {
            return std::unexpected(first_panic(entry->validity.poison));
        }
    }
    if (collects_first(update.fields())) {
        // In segments, each over the groups decided here, on entering.
        std::optional<ExecutionScope> own;
        if (entered == nullptr) {
            auto scope = ExecutionScope::grouped(input, update.group_by(), exec);
            if (!scope) {
                return std::unexpected(std::move(scope.error()));
            }
            own.emplace(std::move(*scope));
        }
        const ExecutionScope* scope = entered != nullptr ? entered : &*own;
        return run_collecting_first(std::move(input), update.fields(),
                                    [&](Table table, const std::vector<ir::FieldSpec>& segment) {
                                        ir::UpdateNode part(update.id(), segment, {},
                                                            update.group_by());
                                        part.set_carry_poison(update.carry_poison());
                                        return grouped_update_carrying_poison(
                                            std::move(table), part, scalars, externs, exec, scope);
                                    });
    }
    const ColumnEvalCtx ctx{
        .scalars = scalars, .externs = externs, .window = std::nullopt, .exec = &exec};
    Table table = std::move(input);
    // A field runs in stages (`place_update`): an aggregate below
    // the top of an expression is a field of its own, which carries its
    // poison by its own rule, and the expression around it then runs over its
    // column row-locally. A poisoned aggregate reaches the result only where
    // it matters: `coalesce(sum(r), 0)` adds nothing from an unused fallback,
    // a `panic` fallback fires only for the groups whose aggregates are all
    // null, and `false && sum(r) > 0` is false (rule P3).
    //
    // An aggregate's argument that holds a `panic` and is row-local is
    // hoisted the same way (`ir::hoist_aggregate_arguments`): computed first,
    // as a hidden row-local field that carries its poison, so the aggregate
    // reads a poisoned column and rule P5 poisons only its row's group.
    std::vector<ir::FieldSpec> fields;
    std::vector<std::string> hidden;
    auto placed = place_update(update, false, scalars, externs);
    hidden = std::move(placed.hidden);
    for (const auto& original : placed.fields) {
        ir::FieldSpec field = original;
        if (field.carry_poison && ir::contains_aggregate_call(field.expr)) {
            std::vector<ir::Expr> arguments;
            const std::size_t first = hidden.size();
            field.expr = ir::hoist_aggregate_arguments(
                std::move(field.expr),
                [&](std::size_t index) {
                    return "\x1f"
                           "aggregate_arg_" +
                           std::to_string(first + index);
                },
                arguments);
            for (std::size_t index = 0; index < arguments.size(); ++index) {
                std::string name =
                    "\x1f"
                    "aggregate_arg_" +
                    std::to_string(first + index);
                fields.push_back(ir::FieldSpec{
                    .alias = name, .expr = std::move(arguments[index]), .carry_poison = true});
                hidden.push_back(std::move(name));
            }
        }
        fields.push_back(std::move(field));
    }
    const std::vector<ir::ColumnRef>& group_by = update.group_by();
    if (table.time_index().has_value()) {
        for (const auto& field : fields) {
            if (field.alias == *table.time_index()) {
                return std::unexpected("cannot update time index column: " + field.alias);
            }
        }
    }
    // The groups, decided once as the update is entered (SPEC.md 7.4), before
    // any field runs, unless an enclosing update decided them: a field that
    // overwrites a key moves no row to another group, since every field runs
    // over this scope, not over the key columns.
    std::optional<ExecutionScope> own;
    if (entered == nullptr) {
        auto scope = ExecutionScope::grouped(table, group_by, exec);
        if (!scope) {
            return std::unexpected(std::move(scope.error()));
        }
        own.emplace(std::move(*scope));
    } else if (entered->rows() != table.rows()) {
        return std::unexpected("update + by: the groups decided do not cover the rows");
    }
    const ExecutionScope& scope = entered != nullptr ? *entered : *own;
    for (const auto& field : fields) {
        const bool row_local = ir::evaluation_needs(field.expr).row_local();
        if (row_local) {
            auto updated = update_table(std::move(table), {field}, scalars, externs, exec);
            if (!updated.has_value()) {
                return updated;
            }
            table = std::move(*updated);
            continue;
        }
        // The group-reading kernels never see poison.
        Table clean = table;
        std::map<std::string, PoisonPtr> set_aside;
        for (auto& entry : clean.columns) {
            if (entry.validity.poisoned()) {
                set_aside.emplace(entry.name, std::move(entry.validity.poison));
                entry.validity.poison = nullptr;
            }
        }
        ir::FieldSpec plain = field;
        plain.carry_poison = false;
        // `lag`/`lead`'s `default = panic(..)`: the kernel runs with the edge
        // left null, and each group's edge rows are poisoned below.
        std::optional<PanicSiteId> edge_panic;
        std::size_t edge_offset = 0;
        bool edge_is_lag = true;
        if (auto* call = std::get_if<ir::CallExpr>(&plain.expr.node);
            call != nullptr && (call->callee == "lag" || call->callee == "lead") &&
            call->args.size() == 2) {
            const auto defaulted =
                std::ranges::find_if(call->named_args, [](const ir::NamedArg& named) {
                    return named.name == "default" && named.value != nullptr &&
                           ir::is_panic_call(*named.value);
                });
            const auto* literal = std::get_if<ir::Literal>(&call->args[1]->node);
            const auto* offset =
                literal == nullptr ? nullptr : std::get_if<std::int64_t>(&literal->value);
            if (defaulted != call->named_args.end() && offset != nullptr && *offset >= 0) {
                edge_panic = intern_panic_site(ir::panic_message(*defaulted->value));
                edge_offset = static_cast<std::size_t>(*offset);
                edge_is_lag = call->callee == "lag";
                call->named_args.erase(defaulted);
            }
        }
        // A row that may not exist is read by the rest of its group.
        const bool reads_poison =
            input_poison(field.expr, table, RowRange::whole(table.rows())) != nullptr ||
            (table.row_state.poisoned != nullptr && !table.row_state.poisoned->empty());
        auto updated = grouped_update_table_with_plan(std::move(clean), {plain}, group_by,
                                                      scope.plan(), scalars, externs, exec);
        if (!updated.has_value()) {
            return updated;
        }
        // A grouped update keeps its rows where they are, so they keep their
        // row state, whichever kernel rebuilt the table.
        updated->row_state = table.row_state;
        if (edge_panic.has_value() && edge_offset > 0) {
            if (!field.carry_poison) {
                if (updated->rows() > 0) {
                    return std::unexpected(operator_panic(*edge_panic));
                }
            } else {
                std::vector<PoisonRow> edge;
                for (std::size_t p = 0; p < scope.partition_count(); ++p) {
                    const auto group = scope.partition(p);
                    const ShiftMapping shift(group.size(), edge_offset, edge_is_lag);
                    for (std::size_t i = shift.edge_begin; i < shift.edge_end; ++i) {
                        edge.push_back(static_cast<PoisonRow>(group[i]));
                    }
                }
                std::ranges::sort(edge);
                PoisonSet set;
                for (const auto row : edge) {
                    set.rows.push_back(row);
                    set.sites.push_back(*edge_panic);
                }
                const auto idx = updated->index.find(field.alias);
                if (idx != updated->index.end()) {
                    poison_rows(updated->columns[idx->second], set);
                }
            }
        }
        for (auto& entry : updated->columns) {
            if (entry.name == field.alias) {
                continue;
            }
            if (const auto it = set_aside.find(entry.name); it != set_aside.end()) {
                entry.validity.poison = it->second;
            }
        }
        if (reads_poison) {
            if (auto applied = apply_group_poison(field, table, *updated, scope, ctx); !applied) {
                return std::unexpected(std::move(applied.error()));
            }
        }
        table = std::move(*updated);
    }
    if (!hidden.empty()) {
        return drop_hidden_columns(table, hidden);
    }
    return table;
}

}  // namespace ibex::runtime
