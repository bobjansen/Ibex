// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Poison through joins (SPEC.md 7.1, step 1b.3): an output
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
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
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
#include <functional>
#include <limits>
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

#include "interpreter_internal.hpp"
#include "join_internal.hpp"
#include "reshape_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

namespace {

// Names no identifier can spell, so neither collides with a user column, nor
// with each other under a suffix clause.
constexpr const char* kLeftRow = "\x1fpoison_left_row";
constexpr const char* kRightRow = "\x1fpoison_right_row";

/// `join_carrying_poison` over tables whose row state is in working columns.
auto join_carrying_poison_columns(const Table& left, const Table& right, ir::JoinKind kind,
                                  const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                                  const ir::JoinSuffixPolicy& suffix, bool expand_keys,
                                  const JoinRunner& join) -> std::expected<Table, std::string>;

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
    // The rows' own state is set aside too; the caller gathers it back.
    bool any = !out.row_state.empty();
    out.row_state = {};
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

auto first_panic(const PoisonPtr& poison,
                 std::source_location caller = std::source_location::current()) -> std::string {
    return operator_panic(poison->sites.front(), caller);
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

auto cell(const ColumnEntry& entry, std::size_t row) -> ScalarValue {
    ColResult column{entry.column.get()};
    column.validity = entry.validity.has_value() ? &*entry.validity : nullptr;
    return cell_value(column, row);
}

auto key_poisoned(const ColumnEntry& entry, std::size_t row) -> bool {
    return entry.validity.poisoned() && entry.validity.poison->site_of(row).has_value();
}

/// A key tuple's hash, for the distinct keys of the other side.
struct TupleHash {
    auto operator()(const std::vector<ScalarValue>& tuple) const -> std::size_t {
        std::size_t seed = tuple.size();
        for (const auto& value : tuple) {
            const std::size_t h = std::visit(
                []<typename T>(const T& v) -> std::size_t {
                    if constexpr (std::is_same_v<T, NullScalar>) {
                        return 0;
                    } else if constexpr (std::is_same_v<T, Date>) {
                        return std::hash<std::int32_t>{}(v.days);
                    } else if constexpr (std::is_same_v<T, Timestamp>) {
                        return std::hash<std::int64_t>{}(v.nanos);
                    } else {
                        return std::hash<T>{}(v);
                    }
                },
                value);
            seed ^= h + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
        }
        return seed;
    }
};

/// One side of a join with its poisoned-key rows expanded.
struct ExpandedSide {
    Table table;
    /// Per key, the rows of `table` whose key cell is unknown in the output
    /// (and their sites): re-poisoned after the join, which matched on the
    /// value the cell was given, or on none.
    std::vector<std::map<std::size_t, PanicSiteId>> key_after;
};

/// How a row of `side` whose key is poisoned joins (SPEC.md 7.1, "Keys"): it
/// may match any row of `other` whose key agrees with its known keys, so it
/// becomes one row that may not exist per such distinct key, given that key
/// (an inner or left join's matches); a left join also keeps it unmatched (it
/// exists if no match does), a semi join keeps it once if it may match, an
/// anti join keeps it, existing for certain only if it cannot match. Rows
/// that may not exist are row-poisoned (`ir::kRowPoisonColumn`). nullopt when
/// no key of `side` is poisoned.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
auto expand_poisoned_keys(const Table& side, const Table& other,
                          const std::vector<std::string>& side_keys,
                          const std::vector<std::string>& other_keys, ir::JoinKind kind)
    -> std::expected<std::optional<ExpandedSide>, std::string> {
    const std::size_t nkeys = side_keys.size();
    std::vector<const ColumnEntry*> mine;
    std::vector<const ColumnEntry*> theirs;
    mine.reserve(nkeys);
    theirs.reserve(nkeys);
    for (std::size_t k = 0; k < nkeys; ++k) {
        mine.push_back(side.find_entry(side_keys[k]));
        theirs.push_back(other.find_entry(other_keys[k]));
        if (mine.back() == nullptr || theirs.back() == nullptr) {
            return std::nullopt;  // the kernel reports the missing key
        }
    }
    // Each row's first poisoned key's site (in key order).
    std::map<std::size_t, PanicSiteId> poisoned;
    for (const auto* entry : mine) {
        if (!entry->validity.poisoned()) {
            continue;
        }
        const PoisonSet& set = *entry->validity.poison;
        for (std::size_t i = 0; i < set.rows.size(); ++i) {
            poisoned.try_emplace(static_cast<std::size_t>(set.rows[i]), set.sites[i]);
        }
    }
    if (poisoned.empty()) {
        return std::nullopt;
    }
    // The other side's distinct keys a row can match: none poisoned, none
    // null (a null key matches nothing), in order of first appearance.
    std::vector<std::vector<ScalarValue>> tuples;
    {
        robin_hood::unordered_set<std::vector<ScalarValue>, TupleHash> seen;
        for (std::size_t j = 0; j < other.rows(); ++j) {
            if (std::ranges::any_of(theirs,
                                    [&](const ColumnEntry* e) { return key_poisoned(*e, j); })) {
                continue;  // a pair of poisoned keys: `poisoned_pairs`
            }
            std::vector<ScalarValue> tuple;
            tuple.reserve(nkeys);
            for (const auto* entry : theirs) {
                tuple.push_back(cell(*entry, j));
            }
            if (std::ranges::any_of(tuple, [](const ScalarValue& v) {
                    return std::holds_alternative<NullScalar>(v);
                })) {
                continue;
            }
            if (seen.insert(tuple).second) {
                tuples.push_back(std::move(tuple));
            }
        }
    }
    const auto agrees = [&](std::size_t row, const std::vector<ScalarValue>& tuple) {
        for (std::size_t k = 0; k < nkeys; ++k) {
            if (key_poisoned(*mine[k], row)) {
                continue;
            }
            const ScalarValue value = cell(*mine[k], row);
            if (std::holds_alternative<NullScalar>(value) || !(value == tuple[k])) {
                return false;
            }
        }
        return true;
    };
    struct Emit {
        std::size_t row;
        std::optional<std::size_t> tuple;  // the key it is given
        bool may_not_exist;
        bool key_unknown;  // its poisoned key cells stay unknown
    };
    std::vector<Emit> emits;
    emits.reserve(side.rows());
    for (std::size_t row = 0; row < side.rows(); ++row) {
        if (!poisoned.contains(row)) {
            emits.push_back(
                {.row = row, .tuple = std::nullopt, .may_not_exist = false, .key_unknown = false});
            continue;
        }
        std::vector<std::size_t> candidates;
        for (std::size_t t = 0; t < tuples.size(); ++t) {
            if (agrees(row, tuples[t])) {
                candidates.push_back(t);
            }
        }
        const bool may_match = !candidates.empty();
        switch (kind) {
            case ir::JoinKind::Inner:
                for (const auto t : candidates) {
                    emits.push_back(
                        {.row = row, .tuple = t, .may_not_exist = true, .key_unknown = false});
                }
                break;
            case ir::JoinKind::Left:
                for (const auto t : candidates) {
                    emits.push_back(
                        {.row = row, .tuple = t, .may_not_exist = true, .key_unknown = false});
                }
                emits.push_back({.row = row,
                                 .tuple = std::nullopt,
                                 .may_not_exist = may_match,
                                 .key_unknown = true});
                break;
            case ir::JoinKind::Semi:
                if (may_match) {
                    emits.push_back({.row = row,
                                     .tuple = candidates.front(),
                                     .may_not_exist = true,
                                     .key_unknown = true});
                }
                break;
            case ir::JoinKind::Anti:
                emits.push_back({.row = row,
                                 .tuple = std::nullopt,
                                 .may_not_exist = may_match,
                                 .key_unknown = true});
                break;
            default:
                return std::unexpected("internal: a join that does not expand poisoned keys");
        }
    }

    std::vector<std::uint64_t> rows;
    rows.reserve(emits.size());
    for (const auto& emit : emits) {
        rows.push_back(emit.row);
    }
    Table gathered = gather_rows(side, rows);
    ExpandedSide out;
    out.key_after.resize(nkeys);
    out.table.set_properties({});  // keys change: no ordering survives
    for (auto& entry : gathered.columns) {
        const auto key = std::ranges::find(side_keys, entry.name);
        if (key == side_keys.end()) {
            out.table.add_column_shared(entry.name, std::move(entry.column),
                                        std::move(entry.validity));
            continue;
        }
        // A key: a row given a key takes it, valid; a poisoned cell loses its
        // poison (it is re-poisoned after the join when it stays unknown).
        const auto k = static_cast<std::size_t>(key - side_keys.begin());
        const ColumnEntry& from = *mine[k];
        ColumnValue values = make_empty_like(*entry.column);
        ValidityBitmap validity(emits.size(), true);
        for (std::size_t r = 0; r < emits.size(); ++r) {
            const auto& emit = emits[r];
            const bool unknown = key_poisoned(from, emit.row);
            if (emit.tuple.has_value() && unknown) {
                append_scalar(values, tuples[*emit.tuple][k]);
            } else {
                append_value(values, *entry.column, r);
                validity.set(r, !is_null(entry, r));
            }
            if (unknown && emit.key_unknown) {
                if (const auto site = from.validity.poison->site_of(emit.row)) {
                    out.key_after[k].emplace(r, *site);
                }
            }
        }
        if (column_size(values) != emits.size()) {
            // A key type `append_scalar` cannot write: collected instead.
            return std::unexpected(operator_panic(poisoned.begin()->second));
        }
        out.table.add_column(entry.name, std::move(values));
        out.table.columns.back().validity = Nullness(std::move(validity), nullptr);
    }
    // Row poison: a row that may not exist, merged with any it held.
    std::map<std::size_t, PanicSiteId> marks;
    if (const auto* existing = out.table.find_entry(ir::kRowPoisonColumn);
        existing != nullptr && existing->validity.poisoned()) {
        const PoisonSet& set = *existing->validity.poison;
        for (std::size_t i = 0; i < set.rows.size(); ++i) {
            marks.emplace(static_cast<std::size_t>(set.rows[i]), set.sites[i]);
        }
    }
    for (std::size_t r = 0; r < emits.size(); ++r) {
        if (emits[r].may_not_exist) {
            marks.try_emplace(r, poisoned.at(emits[r].row));
        }
    }
    ValidityBitmap mark_bits(emits.size(), true);
    PoisonSet mark_set;
    for (const auto& [r, site] : marks) {
        mark_bits.set(r, false);
        mark_set.rows.push_back(static_cast<PoisonRow>(r));
        mark_set.sites.push_back(site);
    }
    strip_hidden_column(out.table, ir::kRowPoisonColumn);
    out.table.add_column(ir::kRowPoisonColumn, Column<bool>(emits.size(), false));
    out.table.columns.back().validity =
        Nullness(std::move(mark_bits), poison::make(std::move(mark_set)));
    return std::optional<ExpandedSide>{std::move(out)};
}

/// Merge `cells` (row -> site) into `table`'s hidden Bool column `name`
/// (null and poisoned at those rows), adding the column if it is missing.
void mark_hidden(Table& table, const char* name, const std::map<std::size_t, PanicSiteId>& cells) {
    const std::size_t rows = table.rows();
    std::map<std::size_t, PanicSiteId> merged = cells;
    if (const auto* existing = table.find_entry(name);
        existing != nullptr && existing->validity.poisoned()) {
        const PoisonSet& set = *existing->validity.poison;
        for (std::size_t i = 0; i < set.rows.size(); ++i) {
            merged.insert_or_assign(static_cast<std::size_t>(set.rows[i]), set.sites[i]);
        }
    }
    ValidityBitmap bits(rows, true);
    PoisonSet set;
    for (const auto& [row, site] : merged) {
        bits.set(row, false);
        set.rows.push_back(static_cast<PoisonRow>(row));
        set.sites.push_back(site);
    }
    strip_hidden_column(table, name);
    table.add_column(name, Column<bool>(rows, false));
    table.columns.back().validity = Nullness(std::move(bits), poison::make(std::move(set)));
}

/// Poison `cells` of column `name` of `table` (a cell already poisoned keeps
/// its site).
void poison_column_cells(Table& table, const std::string& name,
                         const std::map<std::size_t, PanicSiteId>& cells) {
    const auto idx = table.index.find(name);
    if (idx == table.index.end() || cells.empty()) {
        return;
    }
    Nullness& validity = table.columns[idx->second].validity;
    std::map<std::size_t, PanicSiteId> merged = cells;
    if (validity.poisoned()) {
        const PoisonSet& before = *validity.poison;
        for (std::size_t i = 0; i < before.rows.size(); ++i) {
            merged.insert_or_assign(static_cast<std::size_t>(before.rows[i]), before.sites[i]);
        }
    }
    if (!validity.has_value()) {
        validity.emplace(table.rows(), true);
    }
    PoisonSet set;
    for (const auto& [row, site] : merged) {
        validity->set(row, false);
        set.rows.push_back(static_cast<PoisonRow>(row));
        set.sites.push_back(site);
    }
    validity.poison = poison::make(std::move(set));
}

/// A value of a key's type that both sides of a pair can take, for a key
/// poisoned on both: its zero; nullopt for a type without one here.
auto zero_of(ScalarKind kind) -> std::optional<ScalarValue> {
    switch (kind) {
        case ScalarKind::Int:
            return ScalarValue{std::int64_t{0}};
        case ScalarKind::Double:
            return ScalarValue{0.0};
        case ScalarKind::Bool:
            return ScalarValue{false};
        case ScalarKind::String:
            return ScalarValue{std::string{}};
        case ScalarKind::Date:
            return ScalarValue{Date{}};
        case ScalarKind::Timestamp:
            return ScalarValue{Timestamp{}};
        default:
            return std::nullopt;
    }
}

/// `table`'s key `name` rebuilt from `values`, valid.
auto with_key(const Table& table, const std::string& name, const ScalarValue& value)
    -> std::expected<Table, std::string> {
    Table out;
    for (const auto& entry : table.columns) {
        if (entry.name != name) {
            out.add_column_shared(entry.name, entry.column, entry.validity);
            continue;
        }
        ColumnValue column = make_empty_like(*entry.column);
        append_scalar(column, value);
        if (column_size(column) != 1) {
            return std::unexpected("internal: a key type a poisoned pair cannot take");
        }
        out.add_column(entry.name, std::move(column));
    }
    return out;
}

/// An inner join's pairs of rows whose keys are both poisoned and may be
/// equal (they agree where both are known): each may match, so each is one
/// output row that may not exist, its keys poisoned where both were, and
/// unplaced (its place among the matches is unknown). nullopt when there is
/// no such pair.
auto poisoned_pairs(const Table& left, const Table& right, const std::vector<ir::JoinKey>& keys,
                    const ir::Expr* predicate, const ir::JoinSuffixPolicy& suffix,
                    const JoinRunner& join) -> std::expected<std::optional<Table>, std::string> {
    std::vector<const ColumnEntry*> lk;
    std::vector<const ColumnEntry*> rk;
    for (const auto& key : keys) {
        lk.push_back(left.find_entry(key.left));
        rk.push_back(right.find_entry(key.right));
        if (lk.back() == nullptr || rk.back() == nullptr) {
            return std::nullopt;
        }
    }
    const auto poisoned_rows = [](const std::vector<const ColumnEntry*>& entries) {
        std::set<std::size_t> rows;
        for (const auto* entry : entries) {
            if (entry->validity.poisoned()) {
                for (const auto row : entry->validity.poison->rows) {
                    rows.insert(static_cast<std::size_t>(row));
                }
            }
        }
        return rows;
    };
    const std::set<std::size_t> lp = poisoned_rows(lk);
    const std::set<std::size_t> rp = poisoned_rows(rk);
    if (lp.empty() || rp.empty()) {
        return std::nullopt;
    }
    std::vector<Table> parts;
    for (const auto l : lp) {
        // The row's site: its first poisoned key's.
        PanicSiteId site{};
        for (const auto* entry : lk) {
            if (key_poisoned(*entry, l)) {
                site = *entry->validity.poison->site_of(l);
                break;
            }
        }
        for (const auto r : rp) {
            std::vector<ScalarValue> values;
            std::vector<std::size_t> unknown;  // keys poisoned on both sides
            bool may_match = true;
            for (std::size_t k = 0; k < keys.size() && may_match; ++k) {
                const bool lu = key_poisoned(*lk[k], l);
                const bool ru = key_poisoned(*rk[k], r);
                if (lu && ru) {
                    const auto null = std::get<NullScalar>(cell(*lk[k], l));
                    auto zero = zero_of(null.kind);
                    if (!zero.has_value()) {
                        return std::unexpected(operator_panic(site));
                    }
                    values.push_back(std::move(*zero));
                    unknown.push_back(k);
                    continue;
                }
                const ScalarValue value = lu ? cell(*rk[k], r) : cell(*lk[k], l);
                may_match = !std::holds_alternative<NullScalar>(value) &&
                            (lu || ru || value == cell(*rk[k], r));
                values.push_back(value);
            }
            if (!may_match) {
                continue;
            }
            Table one_left = gather_rows(left, std::vector<std::uint64_t>{l});
            Table one_right = gather_rows(right, std::vector<std::uint64_t>{r});
            for (std::size_t k = 0; k < keys.size(); ++k) {
                auto l_keyed = with_key(one_left, keys[k].left, values[k]);
                auto r_keyed = with_key(one_right, keys[k].right, values[k]);
                if (!l_keyed.has_value() || !r_keyed.has_value()) {
                    return std::unexpected(operator_panic(site));
                }
                one_left = std::move(*l_keyed);
                one_right = std::move(*r_keyed);
            }
            auto pair =
                join_carrying_poison_columns(one_left, one_right, ir::JoinKind::Inner, keys,
                                             predicate, suffix, /*expand_keys=*/false, join);
            if (!pair.has_value()) {
                return std::unexpected(std::move(pair.error()));
            }
            std::map<std::size_t, PanicSiteId> rows;
            for (std::size_t row = 0; row < pair->rows(); ++row) {
                rows.emplace(row, site);
            }
            for (const auto k : unknown) {
                std::map<std::size_t, PanicSiteId> cells;
                for (std::size_t row = 0; row < pair->rows(); ++row) {
                    cells.emplace(row, *lk[k]->validity.poison->site_of(l));
                }
                poison_column_cells(*pair, keys[k].left, cells);
                poison_column_cells(*pair, keys[k].right, cells);
            }
            mark_hidden(*pair, ir::kRowPoisonColumn, rows);
            mark_hidden(*pair, ir::kUnplacedColumn, rows);
            parts.push_back(std::move(*pair));
        }
    }
    if (parts.empty()) {
        return std::nullopt;
    }
    std::vector<const Table*> ptrs;
    ptrs.reserve(parts.size());
    for (const auto& part : parts) {
        ptrs.push_back(&part);
    }
    auto bound = rbind_table(ptrs);
    if (!bound.has_value()) {
        return std::unexpected(std::move(bound.error()));
    }
    return std::optional<Table>{std::move(*bound)};
}

/// `pairs` (unplaced: first) then `joined`, both with the hidden columns.
auto with_pairs(std::optional<Table> pairs, Table joined)
    -> std::expected<std::optional<Table>, std::string> {
    if (!pairs.has_value()) {
        return std::optional<Table>{std::move(joined)};
    }
    if (joined.find_entry(ir::kRowPoisonColumn) == nullptr) {
        mark_hidden(joined, ir::kRowPoisonColumn, {});
    }
    mark_hidden(joined, ir::kUnplacedColumn, {});
    // In the joined table's column order.
    Table ordered;
    for (const auto& entry : joined.columns) {
        const auto* from = pairs->find_entry(entry.name);
        if (from == nullptr) {
            return std::unexpected("internal: a poisoned pair lacks column '" + entry.name + "'");
        }
        ordered.add_column_shared(entry.name, from->column, from->validity);
    }
    const std::vector<const Table*> parts{&ordered, &joined};
    auto bound = rbind_table(parts);
    if (!bound.has_value()) {
        return std::unexpected(std::move(bound.error()));
    }
    return std::optional<Table>{std::move(*bound)};
}

/// The join of `left` and `right` with their poisoned-key rows expanded
/// (`expand_poisoned_keys`), or nullopt when no kept side's key is poisoned.
auto join_expanding_keys(const Table& left, const Table& right, ir::JoinKind kind,
                         const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                         const ir::JoinSuffixPolicy& suffix, const JoinRunner& join)
    -> std::expected<std::optional<Table>, std::string> {
    std::vector<std::string> left_keys;
    std::vector<std::string> right_keys;
    for (const auto& key : keys) {
        left_keys.push_back(key.left);
        right_keys.push_back(key.right);
    }
    const bool inner = kind == ir::JoinKind::Inner;
    auto expanded_left = expand_poisoned_keys(left, right, left_keys, right_keys, kind);
    if (!expanded_left.has_value()) {
        return std::unexpected(std::move(expanded_left.error()));
    }
    std::optional<ExpandedSide> expanded_right;
    if (inner) {
        // Against the left side as it was: an expanded left row matches
        // only rows whose keys are known, so no pair is built twice.
        auto expanded = expand_poisoned_keys(right, left, right_keys, left_keys, kind);
        if (!expanded.has_value()) {
            return std::unexpected(std::move(expanded.error()));
        }
        expanded_right = std::move(*expanded);
    }
    if (!expanded_left->has_value() && !expanded_right.has_value()) {
        return std::nullopt;
    }
    std::optional<Table> pairs;
    if (inner) {
        auto made = poisoned_pairs(left, right, keys, predicate, suffix, join);
        if (!made.has_value()) {
            return std::unexpected(std::move(made.error()));
        }
        pairs = std::move(*made);
    }
    constexpr const char* kExpandedRow = "\x1fpoison_expanded_row";
    Table new_left = expanded_left->has_value() ? (*expanded_left)->table : left;
    const Table new_right = expanded_right.has_value() ? expanded_right->table : right;
    const bool key_after =
        expanded_left->has_value() &&
        std::ranges::any_of((*expanded_left)->key_after, [](const auto& m) { return !m.empty(); });
    if (key_after) {
        Column<std::int64_t> ids;
        ids.reserve(new_left.rows());
        for (std::size_t r = 0; r < new_left.rows(); ++r) {
            ids.push_back(static_cast<std::int64_t>(r));
        }
        new_left.add_column(kExpandedRow, std::move(ids));
    }
    auto joined = join_carrying_poison_columns(new_left, new_right, kind, keys, predicate, suffix,
                                               /*expand_keys=*/false, join);
    if (!joined.has_value()) {
        return std::unexpected(std::move(joined.error()));
    }
    if (!key_after) {
        return with_pairs(std::move(pairs), std::move(*joined));
    }
    // The key cells still unknown: null and poisoned in the output.
    const auto* ids_entry = joined->find_entry(kExpandedRow);
    if (ids_entry == nullptr) {
        return std::unexpected("internal: a join dropped its expanded row ids");
    }
    const std::vector<std::size_t> ids = row_ids(*ids_entry);
    Table out;
    out.set_properties(joined->properties());
    for (const auto& entry : joined->columns) {
        if (entry.name == kExpandedRow) {
            continue;
        }
        const auto key = std::ranges::find(left_keys, entry.name);
        if (key == left_keys.end()) {
            out.add_column_shared(entry.name, entry.column, entry.validity);
            continue;
        }
        const auto& after =
            (*expanded_left)->key_after[static_cast<std::size_t>(key - left_keys.begin())];
        std::map<std::size_t, PanicSiteId> cells;
        for (std::size_t r = 0; r < ids.size(); ++r) {
            if (const auto it = after.find(ids[r]); it != after.end()) {
                cells.emplace(r, it->second);
            }
        }
        Nullness validity = entry.validity;
        if (!cells.empty()) {
            if (!validity.has_value()) {
                validity.emplace(ids.size(), true);
            }
            std::map<std::size_t, PanicSiteId> merged = cells;
            if (validity.poisoned()) {
                const PoisonSet& before = *validity.poison;
                for (std::size_t i = 0; i < before.rows.size(); ++i) {
                    merged.try_emplace(static_cast<std::size_t>(before.rows[i]), before.sites[i]);
                }
            }
            PoisonSet set;
            for (const auto& [r, site] : merged) {
                validity->set(r, false);
                set.rows.push_back(static_cast<PoisonRow>(r));
                set.sites.push_back(site);
            }
            validity.poison = poison::make(std::move(set));
        }
        out.add_column_shared(entry.name, entry.column, std::move(validity));
    }
    return with_pairs(std::move(pairs), std::move(out));
}

/// A Bool working column named `name`, null and poisoned at `set`'s rows.
void add_state_column(Table& table, const char* name, const PoisonPtr& set) {
    const std::size_t rows = table.rows();
    ValidityBitmap bits(rows, true);
    for (const auto row : set->rows) {
        bits.set(static_cast<std::size_t>(row), false);
    }
    table.add_column(name, Column<bool>(rows, false));
    table.columns.back().validity = Nullness(std::move(bits), set);
}

/// `table` with its row state as working columns (`ir::kRowPoisonColumn`,
/// `ir::kUnplacedColumn`) instead.
auto row_state_as_columns(const Table& table) -> Table {
    if (table.row_state.empty()) {
        return table;
    }
    Table out = table;
    out.row_state = {};
    if (table.row_state.poisoned != nullptr) {
        add_state_column(out, ir::kRowPoisonColumn, table.row_state.poisoned);
    }
    if (table.row_state.unplaced != nullptr) {
        add_state_column(out, ir::kUnplacedColumn, table.row_state.unplaced);
    }
    return out;
}

/// The inverse: the working columns' poison back as `table`'s row state.
void row_state_from_columns(Table& table) {
    RowState state;
    for (const auto& entry : table.columns) {
        if (entry.name == ir::kRowPoisonColumn) {
            state.poisoned = entry.validity.poison;
        } else if (entry.name == ir::kUnplacedColumn) {
            state.unplaced = entry.validity.poison;
        }
    }
    strip_hidden_column(table, ir::kRowPoisonColumn);
    strip_hidden_column(table, ir::kUnplacedColumn);
    table.row_state = std::move(state);
}

}  // namespace

auto join_carrying_poison(const Table& left, const Table& right, ir::JoinKind kind,
                          const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                          const ir::JoinSuffixPolicy& suffix, bool expand_keys,
                          const JoinRunner& join) -> std::expected<Table, std::string> {
    // The join moves row state as working columns, which its kernels gather
    // like any other: in for each side, out for the result.
    auto joined =
        join_carrying_poison_columns(row_state_as_columns(left), row_state_as_columns(right), kind,
                                     keys, predicate, suffix, expand_keys, join);
    if (joined.has_value()) {
        row_state_from_columns(*joined);
    }
    return joined;
}

namespace {

auto join_carrying_poison_columns(const Table& left, const Table& right, ir::JoinKind kind,
                                  const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                                  const ir::JoinSuffixPolicy& suffix, bool expand_keys,
                                  const JoinRunner& join) -> std::expected<Table, std::string> {
    if (expand_keys) {
        auto expanded = join_expanding_keys(left, right, kind, keys, predicate, suffix, join);
        if (!expanded.has_value()) {
            return std::unexpected(std::move(expanded.error()));
        }
        if (expanded->has_value()) {
            return std::move(**expanded);
        }
    }
    // Both sides' row poison (`ir::mark_poison_carrying` allows it on both
    // only for an inner or cross join) under names that do not collide.
    if (left.find_entry(ir::kRowPoisonColumn) != nullptr &&
        right.find_entry(ir::kRowPoisonColumn) != nullptr) {
        auto joined = join_carrying_poison_columns(
            left, renamed(right, ir::kRowPoisonColumn, kRightRowPoison), kind, keys, predicate,
            suffix, /*expand_keys=*/false, join);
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

}  // namespace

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
    out.row_state = row_state::gather(input.row_state, std::span<const std::size_t>(rows));
    return out;
}

}  // namespace ibex::runtime
