// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Poison through joins (plans/total-functions-plan.md, step 1b.3): an output
// row takes the poison of the input rows it was built from, in the columns it
// takes from them. The join kernels run unchanged on the inputs with their
// poison set aside (a poisoned cell is the null it is stored as) and a
// row-id column added to each poisoned side; the poison is then gathered
// through the row ids the output carries, and the ids dropped. One wrapper
// serves every join kind and kernel, so no kernel has to learn poison.
//
// A key or a column the predicate reads decides which rows match: such a
// column is collected instead.

#include <ibex/core/column.hpp>
#include <ibex/ir/join_output.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "interpreter_internal.hpp"
#include "join_internal.hpp"

namespace ibex::runtime {

namespace {

// Names no identifier can spell, so neither collides with a user column, nor
// with each other under a suffix clause.
constexpr const char* kLeftRow = "\x1fpoison_left_row";
constexpr const char* kRightRow = "\x1fpoison_right_row";

auto has_poison(const Table& table) -> bool {
    return std::ranges::any_of(table.columns,
                               [](const ColumnEntry& entry) { return entry.validity.poisoned(); });
}

/// `table` with its poison set aside (returned per column) and, when it held
/// any, a row-id column named `row_name`.
auto set_poison_aside(const Table& table, const char* row_name, std::vector<PoisonPtr>& poison)
    -> Table {
    Table out = table;
    poison.assign(out.columns.size(), nullptr);
    bool any = false;
    for (std::size_t c = 0; c < out.columns.size(); ++c) {
        if (out.columns[c].validity.poisoned()) {
            poison[c] = std::move(out.columns[c].validity.poison);
            out.columns[c].validity.poison = nullptr;
            any = true;
        }
    }
    if (any) {
        Column<std::int64_t> ids;
        const std::size_t rows = out.rows();
        ids.reserve(rows);
        for (std::size_t r = 0; r < rows; ++r) {
            ids.push_back(static_cast<std::int64_t>(r));
        }
        out.add_column(row_name, std::move(ids));
    }
    return out;
}

/// Output row -> input row, from the row-id column the join carried; a row
/// with no input on that side (an outer join's padding) maps nowhere.
auto row_ids(const ColumnEntry& entry) -> std::vector<std::size_t> {
    const auto& ids = std::get<Column<std::int64_t>>(*entry.column);
    std::vector<std::size_t> out(ids.size());
    for (std::size_t i = 0; i < ids.size(); ++i) {
        out[i] = is_null(entry, i) ? std::numeric_limits<std::size_t>::max()
                                   : static_cast<std::size_t>(ids[i]);
    }
    return out;
}

auto first_panic(const PoisonPtr& poison) -> std::string {
    return panic_error(panic_site(poison->sites.front()).message);
}

/// The right side's row poison, while both sides hold it.
constexpr const char* kRightRowPoison = "\x1frow_poison\x1fright";

/// `table` with its column `from` named `to`.
auto renamed(const Table& table, const std::string& from, const std::string& to) -> Table {
    Table out;
    out.set_properties(table.properties());
    for (const auto& entry : table.columns) {
        out.add_column_shared(entry.name == from ? to : entry.name, entry.column, entry.validity);
    }
    if (out.columns.empty()) {
        out.logical_rows = table.rows();
    }
    return out;
}

/// An output row is row-poisoned when either input row is: the right side's
/// row poison folded into the left's (the left site wins).
auto fold_right_row_poison(Table joined) -> Table {
    const auto* right = joined.find_entry(kRightRowPoison);
    if (right == nullptr) {
        return joined;
    }
    const auto* left = joined.find_entry(ir::kRowPoisonColumn);
    if (left == nullptr) {
        return renamed(joined, kRightRowPoison, ir::kRowPoisonColumn);
    }
    const std::size_t rows = joined.rows();
    ValidityBitmap marks(rows, true);
    for (const auto* side : {left, right}) {
        if (side->validity.poison != nullptr) {
            for (const auto row : side->validity.poison->rows) {
                marks.set(row, false);
            }
        }
    }
    const std::array<PoisonPtr, 2> both{left->validity.poison, right->validity.poison};
    const Nullness merged(std::move(marks), poison::merge(both));
    Table out;
    out.set_properties(joined.properties());
    for (const auto& entry : joined.columns) {
        if (entry.name == kRightRowPoison) {
            continue;
        }
        if (entry.name == ir::kRowPoisonColumn) {
            out.add_column(ir::kRowPoisonColumn, Column<bool>(rows, false));
            out.columns.back().validity = merged;
            continue;
        }
        out.add_column_shared(entry.name, entry.column, entry.validity);
    }
    return out;
}

}  // namespace

auto join_carrying_poison(const Table& left, const Table& right, ir::JoinKind kind,
                          const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                          const ir::JoinSuffixPolicy& suffix, const JoinRunner& join)
    -> std::expected<Table, std::string> {
    // Both sides' row poison (`ir::mark_poison_carrying` allows it on both
    // only for an inner or cross join) under names that do not collide.
    if (left.find_entry(ir::kRowPoisonColumn) != nullptr &&
        right.find_entry(ir::kRowPoisonColumn) != nullptr) {
        auto joined =
            join_carrying_poison(left, renamed(right, ir::kRowPoisonColumn, kRightRowPoison), kind,
                                 keys, predicate, suffix, join);
        if (!joined.has_value()) {
            return joined;
        }
        return fold_right_row_poison(std::move(*joined));
    }
    if (!has_poison(left) && !has_poison(right)) {
        return join(left, right);
    }

    // The columns that decide the matches are collected.
    std::set<std::string> left_read;
    std::set<std::string> right_read;
    for (const auto& key : keys) {
        left_read.insert(key.left);
        right_read.insert(key.right);
    }
    if (predicate != nullptr) {
        std::vector<ir::ColumnRef> refs;
        ir::collect_expr_columns(*predicate, refs);
        for (const auto& ref : refs) {
            left_read.insert(ref.name);
            right_read.insert(ref.name);
        }
    }
    const bool right_out = kind != ir::JoinKind::Semi && kind != ir::JoinKind::Anti;
    const auto check = [](const Table& table, const std::set<std::string>& read,
                          bool all) -> std::optional<std::string> {
        for (const auto& entry : table.columns) {
            if (entry.validity.poisoned() && (all || read.contains(entry.name))) {
                return first_panic(entry.validity.poison);
            }
        }
        return std::nullopt;
    };
    if (auto error = check(left, left_read, false)) {
        return std::unexpected(std::move(*error));
    }
    // A semi or anti join emits no right column, so the right side's poison
    // that it does not read is dropped with it.
    if (auto error = check(right, right_read, false)) {
        return std::unexpected(std::move(*error));
    }

    std::vector<PoisonPtr> left_poison;
    std::vector<PoisonPtr> right_poison;
    const Table clean_left = set_poison_aside(left, kLeftRow, left_poison);
    const Table clean_right = right_out ? set_poison_aside(right, kRightRow, right_poison) : [&] {
        Table out = right;
        for (auto& entry : out.columns) {
            entry.validity.poison = nullptr;
        }
        return out;
    }();

    auto joined = join(clean_left, clean_right);
    if (!joined.has_value()) {
        return joined;
    }
    auto plan = ir::plan_join_output(kind, keys, table_column_names(clean_left),
                                     table_column_names(clean_right), suffix);
    if (!plan.has_value()) {
        return std::unexpected(std::move(plan.error()));
    }

    const auto* left_ids = joined->find_entry(kLeftRow);
    const auto* right_ids = joined->find_entry(kRightRow);
    std::vector<std::size_t> left_rows;
    std::vector<std::size_t> right_rows;
    if (left_ids != nullptr) {
        left_rows = row_ids(*left_ids);
    }
    if (right_ids != nullptr) {
        right_rows = row_ids(*right_ids);
    }

    Table out;
    out.set_properties(joined->properties());
    for (const auto& column : *plan) {
        if (column.name == kLeftRow || column.name == kRightRow) {
            continue;
        }
        const auto* entry = joined->find_entry(column.name);
        if (entry == nullptr) {
            return std::unexpected("join: output column '" + column.name + "' not found");
        }
        const bool from_left = column.side == ir::JoinOutputSide::Left;
        const auto& poison = from_left ? left_poison : right_poison;
        const auto& rows = from_left ? left_rows : right_rows;
        Nullness validity = entry->validity;
        if (!column.is_key && column.source_index < poison.size() &&
            poison[column.source_index] != nullptr) {
            validity.poison =
                poison::gather(poison[column.source_index], std::span<const std::size_t>(rows));
        }
        out.add_column_shared(entry->name, entry->column, std::move(validity));
    }
    return out;
}

auto select_rows_carrying_poison(const Table& input, const RowSelectionRunner& select)
    -> std::expected<Table, std::string> {
    constexpr const char* kRow = "\x1fpoison_row";
    std::vector<PoisonPtr> poison;
    Table clean = set_poison_aside(input, kRow, poison);
    if (clean.find_entry(kRow) == nullptr) {
        return select(std::move(clean));
    }
    auto selected = select(std::move(clean));
    if (!selected.has_value()) {
        return selected;
    }
    const auto* ids = selected->find_entry(kRow);
    if (ids == nullptr) {
        return std::unexpected("internal: a row selection dropped its row ids");
    }
    const std::vector<std::size_t> rows = row_ids(*ids);
    Table out;
    out.set_properties(selected->properties());
    for (const auto& entry : selected->columns) {
        if (entry.name == kRow) {
            continue;
        }
        Nullness validity = entry.validity;
        if (const auto it = input.index.find(entry.name); it != input.index.end()) {
            if (const auto& from = poison[it->second]; from != nullptr) {
                validity.poison = poison::gather(from, std::span<const std::size_t>(rows));
            }
        }
        out.add_column_shared(entry.name, entry.column, std::move(validity));
    }
    return out;
}

}  // namespace ibex::runtime
