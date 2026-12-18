// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A filter that keeps a row whose predicate is poisoned as a poisoned row
// (SPEC.md 7.1, "Filters: row poison instead of a
// decision"). Marked by `ir::mark_poison_carrying` only when the consumers
// carry row poison, which is rare (a `panic`, or poison, reaches the
// predicate), so it runs whole-table.

#include <ibex/core/column.hpp>
#include <ibex/ir/expression_staging.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"

namespace ibex::runtime {

namespace {

/// The conjuncts of a top-level `&&` chain.
// NOLINTNEXTLINE(misc-no-recursion)
void flatten_conjuncts(const ir::Expr& expr, std::vector<const ir::Expr*>& out) {
    if (const auto* logical = std::get_if<ir::LogicalExpr>(&expr.node);
        logical != nullptr && logical->op == ir::LogicalOp::And && logical->left != nullptr &&
        logical->right != nullptr) {
        flatten_conjuncts(*logical->left, out);
        flatten_conjuncts(*logical->right, out);
        return;
    }
    out.push_back(&expr);
}

}  // namespace

auto evaluate_predicate_carrying(const ir::Expr& predicate, const Table& input,
                                 const ColumnEvalCtx& ctx)
    -> std::expected<ComputedColumn, std::string> {
    const std::size_t rows = input.rows();
    auto decided = evaluate_field_carrying(predicate, input, RowRange::whole(rows), ctx);
    if (!decided || decided->validity.poison == nullptr) {
        return decided;
    }
    // As a value, `null && p` is poisoned (it is null or false). A filter
    // drops the row either way: a row is undecided only if every conjunct
    // could be true, so one that is null or false without poison decides it.
    std::vector<const ir::Expr*> conjuncts;
    flatten_conjuncts(predicate, conjuncts);
    if (conjuncts.size() < 2) {
        return decided;
    }
    std::vector<ComputedColumn> parts;
    for (const auto* conjunct : conjuncts) {
        auto part = evaluate_field_carrying(*conjunct, input, RowRange::whole(rows), ctx);
        if (!part) {
            return part;
        }
        parts.push_back(std::move(*part));
    }
    const auto dropped = [&](std::size_t row) {
        return std::ranges::any_of(parts, [&](const ComputedColumn& part) {
            if (part.validity.poison != nullptr && part.validity.poison->site_of(row)) {
                return false;
            }
            const auto* bools = std::get_if<Column<bool>>(&part.column);
            const bool null = part.validity.has_value() && !(*part.validity)[row];
            return bools != nullptr && (null || !(*bools)[row]);
        });
    };
    decided->validity.poison =
        poison::keep_if(decided->validity.poison, [&](std::size_t row) { return !dropped(row); });
    return decided;
}

namespace {

/// `input` with a predicate's order-dependent and rolling calls computed
/// over every row (`ir::stage_filter_predicate`), as an ungrouped update's
/// stages that carry their poison (`run_stages`), and the predicate over
/// their columns.
struct StagedPredicate {
    Table input;
    ir::Expr predicate;
    std::vector<std::string> hidden;
};
auto stage_predicate_calls(const Table& input, const ir::Expr& predicate, const ColumnEvalCtx& ctx)
    -> std::expected<std::optional<StagedPredicate>, std::string> {
    auto placed = ir::stage_filter_predicate(predicate, [](std::size_t index) {
        return "\x1f"
               "filter_call_" +
               std::to_string(index);
    });
    if (placed.stages.empty()) {
        return std::nullopt;
    }
    if (ctx.exec == nullptr) {
        return std::unexpected("filter: no execution context for its order-dependent calls");
    }
    StagedPredicate out{.input = {}, .predicate = std::move(placed.residue.expr), .hidden = {}};
    std::vector<ir::FieldSpec> stages;
    stages.reserve(placed.stages.size());
    out.hidden.reserve(placed.stages.size());
    for (auto& stage : placed.stages) {
        out.hidden.push_back(stage.field.alias);
        stages.push_back(std::move(stage.field));
    }
    // Run as an update's stages are (`run_stages`): a filter has no groups,
    // so each reads every row of the input.
    auto staged = run_stages(input, ir::UpdateNode(ir::NodeId{0}, {}), std::move(stages),
                             ctx.scalars, ctx.externs, *ctx.exec);
    if (!staged) {
        return std::unexpected(std::move(staged.error()));
    }
    out.input = std::move(*staged);
    return out;
}

}  // namespace

auto filter_keeping_row_poison(const Table& input, const ir::Expr& predicate,
                               const ColumnEvalCtx& ctx, bool keep)
    -> std::expected<Table, std::string> {
    auto staged = stage_predicate_calls(input, predicate, ctx);
    if (!staged) {
        return std::unexpected(std::move(staged.error()));
    }
    if (staged->has_value()) {
        auto kept = filter_keeping_row_poison((*staged)->input, (*staged)->predicate, ctx, keep);
        if (!kept) {
            return kept;
        }
        return drop_hidden_columns(*kept, (*staged)->hidden);
    }
    const std::size_t rows = input.rows();
    auto decided = evaluate_predicate_carrying(predicate, input, ctx);
    if (!decided) {
        return std::unexpected(std::move(decided.error()));
    }
    const auto* values = std::get_if<Column<bool>>(&decided->column);
    if (values == nullptr) {
        return std::unexpected("filter: predicate must be Bool");
    }
    const auto& validity = decided->validity;
    const PoisonPtr& unknown = validity.poison;
    if (!keep && unknown != nullptr && !unknown->empty()) {
        // Not carried: the first row the filter cannot decide is collected.
        return std::unexpected(operator_panic(unknown->sites.front()));
    }
    // Kept: a true row, and a row whose predicate is poisoned (its fate is
    // unknown). A null or false row is dropped, its poison with it.
    std::vector<std::uint64_t> kept;
    PoisonSet row_poison;
    std::size_t next = 0;  // into unknown->rows, ascending
    for (std::size_t row = 0; row < rows; ++row) {
        std::optional<PanicSiteId> site;
        if (unknown != nullptr && next < unknown->rows.size() && unknown->rows[next] == row) {
            site = unknown->sites[next++];
        }
        const bool valid = !validity.has_value() || (*validity)[row];
        if (site.has_value()) {
            row_poison.rows.push_back(static_cast<runtime::PoisonRow>(kept.size()));
            row_poison.sites.push_back(*site);
            kept.push_back(static_cast<std::uint64_t>(row));
        } else if (valid && (*values)[row]) {
            kept.push_back(static_cast<std::uint64_t>(row));
        }
    }
    Table out = gather_rows(input, kept);
    if (!keep) {
        return out;
    }
    // A row a filter below already kept as poisoned stays so; its earlier
    // site wins (rule P1's leftmost input).
    const std::array<PoisonPtr, 2> both{out.row_state.poisoned,
                                        poison::make(std::move(row_poison))};
    out.row_state.poisoned = poison::merge(both);
    return out;
}

auto filter_limit_evaluating_poison(const Table& input, const ir::Expr& predicate,
                                    std::size_t count, bool from_end, const ColumnEvalCtx& ctx)
    -> std::expected<Table, std::string> {
    auto staged = stage_predicate_calls(input, predicate, ctx);
    if (!staged) {
        return std::unexpected(std::move(staged.error()));
    }
    if (staged->has_value()) {
        auto kept = filter_limit_evaluating_poison((*staged)->input, (*staged)->predicate, count,
                                                   from_end, ctx);
        if (!kept) {
            return kept;
        }
        return drop_hidden_columns(*kept, (*staged)->hidden);
    }
    const std::size_t rows = input.rows();
    auto decided = evaluate_predicate_carrying(predicate, input, ctx);
    if (!decided) {
        return std::unexpected(std::move(decided.error()));
    }
    const auto* values = std::get_if<Column<bool>>(&decided->column);
    if (values == nullptr) {
        return std::unexpected("filter: predicate must be Bool");
    }
    const auto& validity = decided->validity;
    // In order (from the end for a tail), the first `count` rows that are
    // true or whose predicate is poisoned. A poisoned one may not exist, and
    // were it missing the next row would take its place: it is kept as a
    // row-poisoned row, which is collected right above (as for `head`).
    std::vector<std::pair<std::uint64_t, std::optional<PanicSiteId>>> taken;
    for (std::size_t i = 0; i < rows && taken.size() < count; ++i) {
        const std::size_t row = from_end ? rows - 1 - i : i;
        std::optional<PanicSiteId> site;
        if (validity.poison != nullptr) {
            site = validity.poison->site_of(row);
        }
        if (site.has_value() || ((!validity.has_value() || (*validity)[row]) && (*values)[row])) {
            taken.emplace_back(static_cast<std::uint64_t>(row), site);
        }
    }
    if (from_end) {
        std::ranges::reverse(taken);
    }
    std::vector<std::uint64_t> kept;
    kept.reserve(taken.size());
    PoisonSet row_poison;
    for (const auto& [row, site] : taken) {
        if (site.has_value()) {
            row_poison.rows.push_back(static_cast<runtime::PoisonRow>(kept.size()));
            row_poison.sites.push_back(*site);
        }
        kept.push_back(row);
    }
    Table out = gather_rows(input, kept);
    if (!row_poison.rows.empty()) {
        const std::array<PoisonPtr, 2> both{out.row_state.poisoned,
                                            poison::make(std::move(row_poison))};
        out.row_state.poisoned = poison::merge(both);
    }
    return out;
}

auto collect_poison_node(Table& table, const std::vector<std::string>& columns, bool all,
                         bool every_column) -> std::optional<std::string> {
    if (auto error = collect_columns_poison(table, columns, all, every_column)) {
        return error;
    }
    // The row state it collected is spent.
    const auto collected = [&](const char* name) {
        return all || std::ranges::find(columns, name) != columns.end();
    };
    if (collected(ir::kRowPoisonColumn)) {
        table.row_state.poisoned = nullptr;
    }
    if (collected(ir::kUnplacedColumn)) {
        table.row_state.unplaced = nullptr;
    }
    return std::nullopt;
}

auto collect_columns_poison(const Table& table, const std::vector<std::string>& names, bool all,
                            bool every_column) -> std::optional<std::string> {
    if (all) {
        return collect_table_poison(table);
    }
    // In the table's column order, as the result would be collected, then
    // the named row state.
    const auto named = [&](const std::string& name) {
        return std::ranges::find(names, name) != names.end();
    };
    Table keys;
    for (const auto& entry : table.columns) {
        if (entry.validity.poisoned() && (every_column || named(entry.name))) {
            keys.add_column_from(entry.name, entry);
        }
    }
    if (named(ir::kRowPoisonColumn)) {
        keys.row_state.poisoned = table.row_state.poisoned;
    }
    if (named(ir::kUnplacedColumn)) {
        keys.row_state.unplaced = table.row_state.unplaced;
    }
    if (keys.columns.empty() && keys.row_state.empty()) {
        return std::nullopt;
    }
    return collect_table_poison(keys);
}

void strip_hidden_column(Table& table, const std::string& name) {
    const auto it = table.index.find(name);
    if (it == table.index.end()) {
        return;
    }
    Table out;
    out.set_properties(table.properties());
    for (auto& entry : table.columns) {
        if (entry.name != name) {
            out.add_column_shared(entry.name, std::move(entry.column), std::move(entry.validity));
        }
    }
    if (out.columns.empty()) {
        out.logical_rows = table.rows();
    }
    out.row_state = table.row_state;
    table = std::move(out);
}

void clear_row_state(Table& table) {
    table.row_state = {};
}

auto order_unplacing_poisoned_keys(const Table& input, const std::vector<ir::OrderKey>& keys,
                                   const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    const std::size_t rows = input.rows();
    // Each row's first poisoned key (rule P1's leftmost input), if any.
    std::vector<std::optional<PanicSiteId>> sites(rows);
    for (const auto& key : keys) {
        const auto* entry = input.find_entry(key.name);
        if (entry == nullptr || !entry->validity.poisoned()) {
            continue;
        }
        const PoisonSet& poison = *entry->validity.poison;
        for (std::size_t at = 0; at < poison.rows.size(); ++at) {
            auto& site = sites[static_cast<std::size_t>(poison.rows[at])];
            if (!site.has_value()) {
                site = poison.sites[at];
            }
        }
    }
    // No row unplaced (and none unplaced below): an ordinary sort, which
    // also records the table's ordering.
    if (std::ranges::none_of(sites, [](const auto& site) { return site.has_value(); }) &&
        input.row_state.unplaced == nullptr) {
        return order_table(input, keys, exec);
    }
    std::vector<std::uint64_t> placed;
    std::vector<std::uint64_t> unplaced;
    placed.reserve(rows);
    for (std::size_t row = 0; row < rows; ++row) {
        (sites[row].has_value() ? unplaced : placed).push_back(row);
    }
    // The placed rows, sorted by their keys alone, carrying their row numbers.
    Table sortable;
    for (const auto& key : keys) {
        const auto* entry = input.find_entry(key.name);
        if (entry == nullptr) {
            return std::unexpected("order: column '" + key.name + "' not found");
        }
        if (sortable.find_entry(key.name) == nullptr) {
            sortable.add_column_from(key.name, *entry);
        }
    }
    sortable = gather_rows(sortable, placed);
    const std::string index_column = "\x1fplaced_row";
    Column<std::int64_t> numbers;
    numbers.reserve(placed.size());
    for (const auto row : placed) {
        numbers.push_back(static_cast<std::int64_t>(row));
    }
    sortable.add_column(index_column, std::move(numbers));
    auto sorted = order_table(sortable, keys, exec);
    if (!sorted.has_value()) {
        return std::unexpected(std::move(sorted.error()));
    }
    const auto* order_entry = sorted->find_entry(index_column);
    const auto* order_numbers = order_entry == nullptr
                                    ? nullptr
                                    : std::get_if<Column<std::int64_t>>(order_entry->column.get());
    if (order_numbers == nullptr) {
        return std::unexpected("order: lost the placed rows' numbers");
    }
    // The unplaced rows first, in input order, then the sorted ones: where an
    // unplaced row belongs is unknown, and first keeps the panic collected
    // from them the one the input order would give.
    std::vector<std::uint64_t> permutation;
    permutation.reserve(rows);
    for (const auto row : unplaced) {
        permutation.push_back(row);
    }
    for (const auto number : *order_numbers) {
        permutation.push_back(static_cast<std::uint64_t>(number));
    }
    // A row unplaced by a sort below stays unplaced (its earlier site wins).
    const PoisonSet* earlier = input.row_state.unplaced.get();
    PoisonSet marks;
    for (std::size_t at = 0; at < permutation.size(); ++at) {
        const auto row = static_cast<std::size_t>(permutation[at]);
        std::optional<PanicSiteId> site = earlier != nullptr ? earlier->site_of(row) : std::nullopt;
        if (!site.has_value()) {
            site = sites[row];
        }
        if (site.has_value()) {
            marks.rows.push_back(static_cast<PoisonRow>(at));
            marks.sites.push_back(*site);
        }
    }
    Table out = gather_rows(input, permutation);
    out.row_state.unplaced = poison::make(std::move(marks));
    return out;
}

}  // namespace ibex::runtime
