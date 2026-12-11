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
#include <functional>
#include <map>
#include <optional>
#include <robin_hood.h>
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

auto floor_div(std::int64_t value, std::int64_t by) -> std::int64_t {
    const std::int64_t q = value / by;
    return (value % by != 0 && ((value < 0) != (by < 0))) ? q - 1 : q;
}

}  // namespace

auto spread_rows(const ir::Expr& expr, const Table& input,
                 const std::vector<std::vector<std::size_t>>& groups, const WindowClause* clause,
                 const std::function<bool(std::size_t)>& null_at,
                 std::map<std::uint32_t, PanicSiteId>& out) -> std::expected<void, std::string> {
    std::vector<const ir::CallExpr*> leaves;
    spread_leaves(expr, leaves);
    for (const auto* call : leaves) {
        // The poison of the rows this call reads.
        std::vector<ir::ColumnRef> refs;
        ir::collect_expr_columns(ir::Expr{.node = *call}, refs);
        std::vector<PoisonPtr> parts;
        for (const auto& ref : refs) {
            if (const auto* entry = input.find_entry(ref.name);
                !ref.lexical && entry != nullptr && entry->validity.poisoned()) {
                parts.push_back(entry->validity.poison);
            }
        }
        const auto read = poison::merge(parts);
        if (read == nullptr) {
            continue;
        }
        // Which rows' windows hold a row: the whole group (an aggregate, or
        // a rolling call with no window to bound it), the next `count` rows,
        // or the rows within `nanos` after it (`aligned`: in its bucket).
        std::int64_t count = 0;
        std::int64_t nanos = 0;
        bool aligned = false;
        if (ir::is_rolling_func(call->callee)) {
            for (const auto& named : call->named_args) {
                const auto* lit =
                    named.value == nullptr ? nullptr : std::get_if<ir::Literal>(&named.value->node);
                const auto* value =
                    lit == nullptr ? nullptr : std::get_if<std::int64_t>(&lit->value);
                if (value != nullptr && named.name == "__window_n") {
                    count = *value;
                } else if (value != nullptr && named.name == "__window_ns") {
                    nanos = *value;
                }
            }
            if (count <= 0 && nanos <= 0 && clause != nullptr && clause->nanos > 0) {
                nanos = clause->nanos;
                aligned = clause->aligned;
            }
        }
        const Column<Timestamp>* times = nullptr;
        if (nanos > 0) {
            const auto* entry =
                input.time_index().has_value() ? input.find(*input.time_index()) : nullptr;
            times = entry == nullptr ? nullptr : std::get_if<Column<Timestamp>>(entry);
            if (times == nullptr) {
                return std::unexpected(panic_error(panic_site(read->sites.front()).message));
            }
        }
        for (const auto& group : groups) {
            for (std::size_t q = 0; q < group.size(); ++q) {
                const auto site = read->site_of(group[q]);
                if (!site.has_value()) {
                    continue;
                }
                if (count <= 0 && nanos <= 0) {
                    for (const auto row : group) {
                        out.emplace(static_cast<std::uint32_t>(row), *site);
                    }
                    break;  // the whole group is poisoned already
                }
                if (count > 0) {
                    const std::size_t last =
                        std::min(group.size(), q + static_cast<std::size_t>(count));
                    for (std::size_t i = q; i < last; ++i) {
                        out.emplace(static_cast<std::uint32_t>(group[i]), *site);
                    }
                    continue;
                }
                // A duration window. Rows of equal time before `q` are taken
                // too: a window that ends at a time sees all of it.
                const std::int64_t tq = (*times)[group[q]].nanos;
                std::size_t i = q;
                while (i > 0 && (*times)[group[i - 1]].nanos == tq) {
                    --i;
                }
                for (; i < group.size(); ++i) {
                    const std::int64_t ti = (*times)[group[i]].nanos;
                    const bool inside =
                        aligned ? floor_div(ti, nanos) == floor_div(tq, nanos) : ti - nanos < tq;
                    if (ti < tq) {
                        continue;  // out of time order: not after it
                    }
                    if (!inside) {
                        break;
                    }
                    out.emplace(static_cast<std::uint32_t>(group[i]), *site);
                }
            }
        }
    }
    // Elsewhere, as a transparent expression: its inputs' poison where it is
    // null.
    if (const auto inputs = input_poison(expr, input, RowRange::whole(input.rows()))) {
        for (std::size_t i = 0; i < inputs->rows.size(); ++i) {
            if (null_at(inputs->rows[i])) {
                out.emplace(inputs->rows[i], inputs->sites[i]);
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
        if (auto spread = spread_rows(
                field.expr, input, groups, nullptr,
                [&](std::size_t row) { return is_null(out, row); }, poisoned);
            !spread) {
            return spread;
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

namespace {

constexpr const char* kSourceRow = "\x1fpoison_source_row";

/// Overwrite rows of `entry` with poisoned nulls: `poisoned` maps source
/// rows to their panic, `out_row` a source row to its row in `entry`.
void poison_source_rows(ColumnEntry& entry, const std::map<std::uint32_t, PanicSiteId>& poisoned,
                        const std::vector<std::size_t>& out_row) {
    std::map<std::uint32_t, PanicSiteId> by_out;
    for (const auto& [row, site] : poisoned) {
        by_out.emplace(static_cast<std::uint32_t>(out_row[row]), site);
    }
    PoisonSet set;
    for (const auto& [row, site] : by_out) {
        set.rows.push_back(row);
        set.sites.push_back(site);
    }
    poison_rows(entry, set);
}

}  // namespace

auto window_update_carrying_poison(Table source, const ir::WindowNode& window,
                                   const ir::UpdateNode& update, const ScalarRegistry* scalars,
                                   const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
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
    const std::size_t rows = source.rows();
    // The windowed kernels never see poison; the row ids say where each
    // source row went.
    Table clean = source;
    std::map<std::string, PoisonPtr> set_aside;
    for (auto& entry : clean.columns) {
        if (entry.validity.poisoned()) {
            set_aside.emplace(entry.name, std::move(entry.validity.poison));
            entry.validity.poison = nullptr;
        }
    }
    {
        Column<std::int64_t> ids;
        ids.reserve(rows);
        for (std::size_t r = 0; r < rows; ++r) {
            ids.push_back(static_cast<std::int64_t>(r));
        }
        clean.add_column(kSourceRow, std::move(ids));
    }
    std::vector<ir::FieldSpec> plain = update.fields();
    for (auto& field : plain) {
        field.carry_poison = false;
    }
    auto windowed = update.group_by().empty()
                        ? windowed_update_table(std::move(clean), plain, window.duration(), scalars,
                                                externs, exec, window.aligned())
                        : grouped_windowed_update_table(std::move(clean), plain, window.duration(),
                                                        update.group_by(), scalars, externs, exec,
                                                        window.aligned());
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

    std::optional<std::vector<std::vector<std::size_t>>> groups;
    const WindowClause clause{.nanos = window.duration().count(), .aligned = window.aligned()};
    const ColumnEvalCtx ctx{.scalars = scalars, .externs = externs, .exec = &exec};
    for (const auto& field : update.fields()) {
        const auto inputs = input_poison(field.expr, source, RowRange::whole(rows));
        if (inputs == nullptr) {
            continue;
        }
        const auto rule = ir::field_poison_rule(field.expr);
        if (!field.carry_poison ||
            (rule != ir::FieldPoisonRule::Transparent && rule != ir::FieldPoisonRule::Spread &&
             rule != ir::FieldPoisonRule::Ordered)) {
            return std::unexpected(first_panic(inputs));
        }
        if (!groups.has_value()) {
            if (update.group_by().empty()) {
                std::vector<std::size_t> all(rows);
                for (std::size_t r = 0; r < rows; ++r) {
                    all[r] = r;
                }
                groups = std::vector<std::vector<std::size_t>>{std::move(all)};
            } else {
                auto found = group_rows_of(source, update.group_by(), exec);
                if (!found.has_value()) {
                    return std::unexpected(std::move(found.error()));
                }
                groups = std::move(*found);
            }
        }
        const auto idx = windowed->index.find(field.alias);
        if (idx == windowed->index.end()) {
            return std::unexpected("window: result column '" + field.alias + "' not found");
        }
        ColumnEntry& out = windowed->columns[idx->second];
        std::map<std::uint32_t, PanicSiteId> poisoned;
        if (rule == ir::FieldPoisonRule::Ordered) {
            for (const auto& group : *groups) {
                if (std::ranges::none_of(
                        group, [&](std::size_t row) { return inputs->site_of(row).has_value(); })) {
                    continue;
                }
                std::vector<std::size_t> at_out;
                at_out.reserve(group.size());
                for (const auto row : group) {
                    at_out.push_back(out_row[row]);
                }
                const Table sub_input = gather_rows(source, group);
                Table one;
                one.add_column_from(field.alias, out);
                Table sub_out = gather_rows(one, at_out);
                ComputedColumn computed{.column = *sub_out.columns.front().column,
                                        .validity = sub_out.columns.front().validity};
                if (auto applied = apply_ordered_poison(
                        field.expr, sub_input, RowRange::whole(group.size()), ctx, computed);
                    !applied) {
                    return std::unexpected(std::move(applied.error()));
                }
                if (computed.validity.poison != nullptr) {
                    const auto& set = *computed.validity.poison;
                    for (std::size_t i = 0; i < set.rows.size(); ++i) {
                        poisoned.emplace(static_cast<std::uint32_t>(group[set.rows[i]]),
                                         set.sites[i]);
                    }
                }
            }
        } else if (auto spread = spread_rows(
                       field.expr, source, *groups, &clause,
                       [&](std::size_t row) { return is_null(out, out_row[row]); }, poisoned);
                   !spread) {
            return std::unexpected(std::move(spread.error()));
        }
        poison_source_rows(out, poisoned, out_row);
    }

    // Drop the row ids; `window` + `select` keeps only the time index, the
    // keys and the fields.
    std::vector<ir::ColumnRef> keep;
    robin_hood::unordered_set<std::string> seen;
    const auto keep_col = [&](const std::string& name) {
        if (seen.insert(name).second) {
            keep.push_back(ir::ColumnRef{.name = name});
        }
    };
    if (window.select_only()) {
        if (windowed->time_index().has_value()) {
            keep_col(*windowed->time_index());
        }
        for (const auto& key : update.group_by()) {
            keep_col(key.name);
        }
        for (const auto& field : update.fields()) {
            keep_col(field.alias);
        }
    } else {
        for (const auto& entry : windowed->columns) {
            if (entry.name != kSourceRow) {
                keep_col(entry.name);
            }
        }
    }
    return project_table(*windowed, keep);
}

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
        auto updated =
            grouped_update_table(clean, {plain}, update.group_by(), scalars, externs, exec);
        if (!updated.has_value()) {
            return updated;
        }
        if (edge_panic.has_value() && edge_offset > 0) {
            if (!field.carry_poison) {
                if (updated->rows() > 0) {
                    return std::unexpected(panic_error(panic_site(*edge_panic).message));
                }
            } else {
                auto found = group_rows_of(table, update.group_by(), exec);
                if (!found.has_value()) {
                    return std::unexpected(std::move(found.error()));
                }
                std::vector<std::uint32_t> edge;
                for (const auto& group : *found) {
                    const std::size_t k = std::min(edge_offset, group.size());
                    for (std::size_t i = 0; i < k; ++i) {
                        edge.push_back(static_cast<std::uint32_t>(
                            edge_is_lag ? group[i] : group[group.size() - 1 - i]));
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
