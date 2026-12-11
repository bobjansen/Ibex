// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A filter that keeps a row whose predicate is poisoned as a poisoned row
// (plans/total-functions-plan.md, "Filters: row poison instead of a
// decision"). Marked by `ir::mark_poison_carrying` only when the consumers
// carry row poison, which is rare (a `panic`, or poison, reaches the
// predicate), so it runs whole-table.

#include <ibex/core/column.hpp>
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

auto filter_keeping_row_poison(const Table& input, const ir::Expr& predicate,
                               const ColumnEvalCtx& ctx, bool keep)
    -> std::expected<Table, std::string> {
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
        return std::unexpected(panic_error(panic_site(unknown->sites.front()).message));
    }
    // Kept: a true row, and a row whose predicate is poisoned (its fate is
    // unknown). A null or false row is dropped, its poison with it.
    std::vector<std::uint32_t> kept;
    PoisonSet row_poison;
    std::size_t next = 0;  // into unknown->rows, ascending
    for (std::size_t row = 0; row < rows; ++row) {
        std::optional<PanicSiteId> site;
        if (unknown != nullptr && next < unknown->rows.size() && unknown->rows[next] == row) {
            site = unknown->sites[next++];
        }
        const bool valid = !validity.has_value() || (*validity)[row];
        if (site.has_value()) {
            row_poison.rows.push_back(static_cast<std::uint32_t>(kept.size()));
            row_poison.sites.push_back(*site);
            kept.push_back(static_cast<std::uint32_t>(row));
        } else if (valid && (*values)[row]) {
            kept.push_back(static_cast<std::uint32_t>(row));
        }
    }
    Table out = gather_rows(input, kept);
    if (!keep) {
        return out;
    }
    const std::size_t out_rows = kept.size();
    ValidityBitmap marks(out_rows, true);
    for (const auto row : row_poison.rows) {
        marks.set(row, false);
    }
    PoisonPtr fresh = poison::make(std::move(row_poison));
    if (const auto* existing = out.find_entry(ir::kRowPoisonColumn)) {
        // A row a filter below already kept as poisoned stays so; its
        // earlier site wins (rule P1's leftmost input).
        Nullness merged = existing->validity;
        if (merged.has_value()) {
            for (std::size_t row = 0; row < out_rows; ++row) {
                if (!(*merged)[row]) {
                    marks.set(row, false);
                }
            }
        }
        const std::array<PoisonPtr, 2> both{merged.poison, std::move(fresh)};
        Nullness validity_out(std::move(marks), poison::merge(both));
        out.add_column_shared(ir::kRowPoisonColumn, existing->column, std::move(validity_out));
        return out;
    }
    // Always added, so the schema does not depend on whether a row was
    // poisoned: the projections above list it (`mark_poison_carrying`).
    out.add_column(ir::kRowPoisonColumn, Column<bool>(out_rows, false));
    out.columns.back().validity = Nullness(std::move(marks), std::move(fresh));
    return out;
}

auto filter_limit_evaluating_poison(const Table& input, const ir::Expr& predicate,
                                    std::size_t count, bool from_end, const ColumnEvalCtx& ctx)
    -> std::expected<Table, std::string> {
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
    // In order (from the end for a tail), a row whose predicate is poisoned
    // may be one of the `count` rows, which shifts the rest: it is collected
    // when it comes before the last row taken, and ignored after it.
    std::vector<std::uint32_t> kept;
    for (std::size_t i = 0; i < rows && kept.size() < count; ++i) {
        const std::size_t row = from_end ? rows - 1 - i : i;
        if (validity.poison != nullptr) {
            if (const auto site = validity.poison->site_of(row)) {
                return std::unexpected(panic_error(panic_site(*site).message));
            }
        }
        if ((!validity.has_value() || (*validity)[row]) && (*values)[row]) {
            kept.push_back(static_cast<std::uint32_t>(row));
        }
    }
    if (from_end) {
        std::ranges::reverse(kept);
    }
    return gather_rows(input, kept);
}

void strip_row_poison_column(Table& table) {
    const auto it = table.index.find(ir::kRowPoisonColumn);
    if (it == table.index.end()) {
        return;
    }
    Table out;
    out.set_properties(table.properties());
    for (auto& entry : table.columns) {
        if (entry.name != ir::kRowPoisonColumn) {
            out.add_column_shared(entry.name, std::move(entry.column), std::move(entry.validity));
        }
    }
    if (out.columns.empty()) {
        out.logical_rows = table.rows();
    }
    table = std::move(out);
}

}  // namespace ibex::runtime
