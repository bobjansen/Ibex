// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Poison through grouped updates (plans/total-functions-plan.md, step 1b.3).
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

#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"

namespace ibex::runtime {

namespace {

auto first_panic(const PoisonPtr& poison) -> std::string {
    return panic_error(panic_site(poison->sites.front()).message);
}

/// The columns the aggregate calls in `expr` read.
// NOLINTNEXTLINE(misc-no-recursion)
void aggregate_reads(const ir::Expr& expr, std::vector<ir::ColumnRef>& out) {
    std::visit(
        [&](const auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::CallExpr>) {
                const auto* info = ir::builtin_function_info(node.callee);
                if (info != nullptr && info->kind == ir::FnKind::Aggregate) {
                    ir::collect_expr_columns(expr, out);
                    return;
                }
                for (const auto& arg : node.args) {
                    if (arg != nullptr) {
                        aggregate_reads(*arg, out);
                    }
                }
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr> ||
                                 std::is_same_v<T, ir::LogicalExpr>) {
                if (node.left != nullptr) {
                    aggregate_reads(*node.left, out);
                }
                if (node.right != nullptr) {
                    aggregate_reads(*node.right, out);
                }
            }
        },
        expr.node);
}

/// Overwrite `rows` of `entry` with poisoned nulls, each with its site.
void poison_rows(ColumnEntry& entry, const PoisonSet& set) {
    if (set.empty()) {
        return;
    }
    Nullness validity = entry.validity;
    if (!validity.has_value()) {
        validity = Nullness(Nullness::Base(ValidityBitmap(column_size(*entry.column), true)),
                            std::move(validity.poison));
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
                        const std::vector<std::vector<std::size_t>>& groups,
                        const ColumnEvalCtx& ctx) -> std::expected<void, std::string> {
    const std::size_t rows = input.rows();
    const auto whole = RowRange::whole(rows);
    const auto inputs = input_poison(field.expr, input, whole);
    if (inputs == nullptr) {
        return {};
    }
    const auto rule = ir::field_poison_rule(field.expr);
    if (!field.carry_poison ||
        (rule != ir::FieldPoisonRule::Spread && rule != ir::FieldPoisonRule::Ordered)) {
        return std::unexpected(first_panic(inputs));
    }
    const auto idx = output.index.find(field.alias);
    if (idx == output.index.end()) {
        return std::unexpected("update: result column '" + field.alias + "' not found");
    }
    ColumnEntry& out = output.columns[idx->second];
    std::map<std::uint32_t, PanicSiteId> poisoned;

    if (rule == ir::FieldPoisonRule::Spread) {
        // The rows whose aggregates read a poisoned row: their whole group.
        std::vector<ir::ColumnRef> refs;
        aggregate_reads(field.expr, refs);
        std::vector<PoisonPtr> parts;
        for (const auto& ref : refs) {
            if (const auto* entry = input.find_entry(ref.name);
                !ref.lexical && entry != nullptr && entry->validity.poisoned()) {
                parts.push_back(entry->validity.poison);
            }
        }
        const auto read = poison::merge(parts);
        for (const auto& group : groups) {
            std::optional<PanicSiteId> site;
            if (read != nullptr) {
                for (const auto row : group) {
                    if ((site = read->site_of(row))) {
                        break;
                    }
                }
            }
            if (site.has_value()) {
                for (const auto row : group) {
                    poisoned.emplace(static_cast<std::uint32_t>(row), *site);
                }
            }
        }
        // Elsewhere, as a transparent field: its inputs' poison where it is
        // null.
        for (std::size_t i = 0; i < inputs->rows.size(); ++i) {
            const auto row = inputs->rows[i];
            if (is_null(out, row)) {
                poisoned.emplace(row, inputs->sites[i]);
            }
        }
    } else {
        // Ordered: the ungrouped rule, inside each group.
        for (const auto& group : groups) {
            if (std::ranges::none_of(
                    group, [&](std::size_t row) { return inputs->site_of(row).has_value(); })) {
                continue;
            }
            const std::vector<std::size_t> local_rows(group.begin(), group.end());
            const Table sub_input = gather_rows(input, local_rows);
            Table one;
            one.add_column_from(field.alias, out);
            Table sub_out = gather_rows(one, local_rows);
            ComputedColumn computed{.column = *sub_out.columns.front().column,
                                    .validity = sub_out.columns.front().validity};
            if (auto applied = apply_ordered_poison(
                    field.expr, sub_input, RowRange::whole(local_rows.size()), ctx, computed);
                !applied) {
                return std::unexpected(std::move(applied.error()));
            }
            if (computed.validity.poison != nullptr) {
                const auto& set = *computed.validity.poison;
                for (std::size_t i = 0; i < set.rows.size(); ++i) {
                    poisoned.emplace(static_cast<std::uint32_t>(local_rows[set.rows[i]]),
                                     set.sites[i]);
                }
            }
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

auto grouped_update_carrying_poison(Table input, const ir::UpdateNode& update,
                                    const ScalarRegistry* scalars, const ExternRegistry* externs,
                                    const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    for (const auto& key : update.group_by()) {
        if (const auto* entry = input.find_entry(key.name);
            entry != nullptr && entry->validity.poisoned()) {
            return std::unexpected(first_panic(entry->validity.poison));
        }
    }
    const ColumnEvalCtx ctx{.scalars = scalars, .externs = externs, .exec = &exec};
    Table table = std::move(input);
    std::optional<std::vector<std::vector<std::size_t>>> groups;
    const auto is_key = [&](const std::string& name) {
        return std::ranges::any_of(update.group_by(),
                                   [&](const ir::ColumnRef& key) { return key.name == name; });
    };
    bool key_written = false;
    for (const auto& field : update.fields()) {
        if (key_written) {
            groups.reset();  // an earlier field rewrote a key: new groups
        }
        key_written = is_key(field.alias);
        const bool row_local =
            ir::is_row_local_update_expr(field.expr) && !ir::contains_aggregate_call(field.expr);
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
        auto updated =
            grouped_update_table(clean, {plain}, update.group_by(), scalars, externs, exec);
        if (!updated.has_value()) {
            return updated;
        }
        for (auto& entry : updated->columns) {
            if (entry.name == field.alias) {
                continue;
            }
            if (const auto it = set_aside.find(entry.name); it != set_aside.end()) {
                entry.validity.poison = it->second;
            }
        }
        if (input_poison(field.expr, table, RowRange::whole(table.rows())) != nullptr) {
            if (!groups.has_value()) {
                auto found = group_rows_of(table, update.group_by(), exec);
                if (!found.has_value()) {
                    return std::unexpected(std::move(found.error()));
                }
                groups = std::move(*found);
            }
            if (auto applied = apply_group_poison(field, table, *updated, *groups, ctx); !applied) {
                return std::unexpected(std::move(applied.error()));
            }
        }
        table = std::move(*updated);
    }
    return table;
}

}  // namespace ibex::runtime
