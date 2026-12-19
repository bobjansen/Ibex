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
#include <ibex/core/decimal.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/join_output.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"
#include "join_internal.hpp"
#include "poison_join_cursor.hpp"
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
                                  const ir::JoinSuffixPolicy& suffix, const JoinRunner& join)
    -> std::expected<Table, std::string>;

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

auto key_poisoned(const ColumnEntry& entry, std::size_t row) -> bool {
    return entry.validity.poisoned() && entry.validity.poison->site_of(row).has_value();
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

/// `poison_join_drains`.
std::atomic<std::uint64_t> drains{0};

/// `poison_join_storage`.
std::atomic<std::uint64_t> storage_live{0};
std::atomic<std::uint64_t> storage_peak{0};

/// Charges `bytes` to the live storage while it exists.
class SliceCharge {
   public:
    explicit SliceCharge(std::uint64_t bytes) : bytes_(bytes) {
        const auto live = storage_live.fetch_add(bytes_, std::memory_order_relaxed) + bytes_;
        auto peak = storage_peak.load(std::memory_order_relaxed);
        while (live > peak &&
               !storage_peak.compare_exchange_weak(peak, live, std::memory_order_relaxed)) {
        }
    }
    ~SliceCharge() { storage_live.fetch_sub(bytes_, std::memory_order_relaxed); }
    SliceCharge(const SliceCharge&) = delete;
    auto operator=(const SliceCharge&) -> SliceCharge& = delete;
    SliceCharge(SliceCharge&&) = delete;
    auto operator=(SliceCharge&&) -> SliceCharge& = delete;

   private:
    std::uint64_t bytes_;
};

/// `slice`'s columns, each holding one shared charge of `bytes`: the charge
/// ends when the last of them is freed.
void charge_slice(Table& slice, std::uint64_t bytes) {
    const auto charge = std::make_shared<const SliceCharge>(bytes);
    for (auto& entry : slice.columns) {
        auto column = std::move(entry.column);
        auto* raw = column.get();
        entry.column = std::shared_ptr<ColumnValue>(
            raw, [column = std::move(column), charge](ColumnValue*) mutable {
                column.reset();  // the values first, then the charge
            });
    }
}

/// `clean`, then every slice of `rest`: the whole result, for a caller that
/// wants a table. Rows follow the clean ones, so their ordering claim goes.

auto drain_poison_join(Table clean, PoisonJoinCursor& rest) -> std::expected<Table, std::string> {
    drains.fetch_add(1, std::memory_order_relaxed);
    std::vector<Table> parts;
    parts.push_back(std::move(clean));
    while (true) {
        auto slice = rest.next();
        if (!slice.has_value()) {
            return std::unexpected(std::move(slice.error()));
        }
        if (!slice->has_value()) {
            break;
        }
        parts.push_back(std::move(**slice));
    }
    if (parts.size() == 1) {
        return std::move(parts.front());
    }
    std::vector<const Table*> ptrs;
    ptrs.reserve(parts.size());
    for (const auto& part : parts) {
        ptrs.push_back(&part);
    }
    auto bound = rbind_table(ptrs);
    if (bound.has_value()) {
        bound->set_properties({});
    }
    return bound;
}

}  // namespace

auto poison_join_drains() noexcept -> std::uint64_t {
    return drains.load(std::memory_order_relaxed);
}

auto poison_join_storage() noexcept -> PoisonJoinStorage {
    return {.live = storage_live.load(std::memory_order_relaxed),
            .peak = storage_peak.load(std::memory_order_relaxed)};
}

void reset_poison_join_storage_peak() noexcept {
    storage_peak.store(storage_live.load(std::memory_order_relaxed), std::memory_order_relaxed);
}

auto join_carrying_poison(const Table& left, const Table& right, ir::JoinKind kind,
                          const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                          const ir::JoinSuffixPolicy& suffix, bool expand_keys,
                          const JoinRunner& join) -> std::expected<Table, std::string> {
    if (expand_keys) {
        // The kernel joins the rows whose keys are known; the cursor adds
        // the rest, all of it here for a caller that wants the whole table.
        auto split = split_poisoned_keys(left, right, kind, keys, suffix, PoisonJoinLimits{});
        if (!split.has_value()) {
            return std::unexpected(std::move(split.error()));
        }
        if (split->has_value()) {
            auto& parts = **split;
            auto clean = join_carrying_poison(parts.left, parts.right, kind, keys, predicate,
                                              suffix, /*expand_keys=*/false, join);
            if (!clean.has_value()) {
                return clean;
            }
            return drain_poison_join(std::move(*clean), parts.rest);
        }
    }
    // The join moves row state as working columns, which its kernels gather
    // like any other: in for each side, out for the result.
    auto joined =
        join_carrying_poison_columns(row_state_as_columns(left), row_state_as_columns(right), kind,
                                     keys, predicate, suffix, join);
    if (joined.has_value()) {
        row_state_from_columns(*joined);
    }
    return joined;
}

namespace {

auto join_carrying_poison_columns(const Table& left, const Table& right, ir::JoinKind kind,
                                  const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                                  const ir::JoinSuffixPolicy& suffix, const JoinRunner& join)
    -> std::expected<Table, std::string> {
    // Both sides' row poison (`ir::mark_poison_carrying` allows it on both
    // only for an inner or cross join) under names that do not collide.
    if (left.find_entry(ir::kRowPoisonColumn) != nullptr &&
        right.find_entry(ir::kRowPoisonColumn) != nullptr) {
        auto joined = join_carrying_poison_columns(
            left, renamed(right, ir::kRowPoisonColumn, kRightRowPoison), kind, keys, predicate,
            suffix, join);
        if (!joined.has_value()) {
            return joined;
        }
        return fold_right_row_poison(std::move(*joined));
    }
    if (!has_poison(left) && !has_poison(right)) {
        return join(left, right);
    }

    // The columns that decide the matches were collected below the join (the
    // pass's `settle`, or `join_tables` for a direct call): a poisoned one
    // here is a caller that skipped it.
    std::set<std::string> left_read;
    std::set<std::string> right_read;
    for (const auto& key : keys) {
        left_read.insert(key.left);
        right_read.insert(key.right);
    }
    if (predicate != nullptr) {
        for (auto& name : ir::join_predicate_reads(*predicate, 0)) {
            left_read.insert(std::move(name));
        }
        for (auto& name : ir::join_predicate_reads(*predicate, 1)) {
            right_read.insert(std::move(name));
        }
    }
    const bool right_out = kind != ir::JoinKind::Semi && kind != ir::JoinKind::Anti;
    const auto check = [](const Table& table, const std::set<std::string>& read) {
        for (const auto& entry : table.columns) {
            if (entry.validity.poisoned() && read.contains(entry.name)) {
                invariant_violation("join: column '" + entry.name +
                                    "' decides the matches but holds poison nothing collected");
            }
        }
    };
    check(left, left_read);
    // A semi or anti join emits no right column, so the right side's poison
    // that it does not read is dropped with it.
    check(right, right_read);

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

// ── The rows a join adds for its poisoned keys ───────────────────────────────

namespace {

template <typename C>
constexpr bool kTextColumn =
    std::is_same_v<C, Column<std::string>> || std::is_same_v<C, Column<Categorical>>;

/// Whether a left row's key equals a right row's, by the kernel's equality:
/// the same type, or String and Categorical compared as text.
auto key_equality(const ColumnValue& left, const ColumnValue& right)
    -> std::function<bool(std::size_t, std::size_t)> {
    return std::visit(
        [](const auto& l, const auto& r) -> std::function<bool(std::size_t, std::size_t)> {
            using L = std::decay_t<decltype(l)>;
            using R = std::decay_t<decltype(r)>;
            if constexpr (std::is_same_v<L, R> || (kTextColumn<L> && kTextColumn<R>)) {
                return [&l, &r](std::size_t i, std::size_t j) { return l[i] == r[j]; };
            } else {
                // Types the kernel rejects before this cursor is read.
                return [](std::size_t /*i*/, std::size_t /*j*/) { return false; };
            }
        },
        left, right);
}

/// Whether keys of these two columns hash alike when `key_equality` finds
/// them equal (`key_cell_hash`): the same type or both text, not Decimal.
auto key_hashable(const ColumnValue& left, const ColumnValue& right) -> bool {
    return std::visit(
        [](const auto& l, const auto& r) {
            using L = std::decay_t<decltype(l)>;
            using R = std::decay_t<decltype(r)>;
            return (kTextColumn<L> && kTextColumn<R>) ||
                   (std::is_same_v<L, R> && !std::is_same_v<L, Column<Decimal>>);
        },
        left, right);
}

/// A key cell's hash, equal for cells `key_equality` finds equal: text by
/// its bytes, a double with -0 as 0. Nullopt for a NaN, which equals nothing.
auto key_cell_hash(const ColumnValue& column, std::size_t row) -> std::optional<std::uint64_t> {
    return std::visit(
        [row](const auto& c) -> std::optional<std::uint64_t> {
            using C = std::decay_t<decltype(c)>;
            if constexpr (kTextColumn<C>) {
                const std::string_view text = c[row];
                return robin_hood::hash_bytes(text.data(), text.size());
            } else if constexpr (std::is_same_v<C, Column<double>>) {
                const double value = c[row];
                if (value != value) {
                    return std::nullopt;
                }
                return value == 0.0 ? 0 : std::bit_cast<std::uint64_t>(value);
            } else if constexpr (std::is_same_v<C, Column<bool>>) {
                return c[row] ? 1U : 0U;
            } else if constexpr (std::is_same_v<C, Column<Date>>) {
                return static_cast<std::uint64_t>(c[row].days);
            } else if constexpr (std::is_same_v<C, Column<Timestamp>>) {
                return static_cast<std::uint64_t>(c[row].nanos);
            } else if constexpr (std::is_same_v<C, Column<std::int64_t>>) {
                return static_cast<std::uint64_t>(c[row]);
            } else {
                return std::nullopt;  // not `key_hashable`
            }
        },
        column);
}

/// Mix `value` into the running hash `hash` (splitmix64's finalizer).
auto mix_hash(std::uint64_t hash, std::uint64_t value) -> std::uint64_t {
    hash ^= value + 0x9e3779b97f4a7c15ULL + (hash << 6U) + (hash >> 2U);
    hash = (hash ^ (hash >> 30U)) * 0xbf58476d1ce4e5b9ULL;
    hash = (hash ^ (hash >> 27U)) * 0x94d049bb133111ebULL;
    return hash ^ (hash >> 31U);
}

/// Append row `row` of `src`, a key of the other side, to `out`: the same
/// type, or text into a String or Categorical column. A Categorical code is
/// copied only within one dictionary: the two sides' dictionaries differ.
void append_key_value(ColumnValue& out, const ColumnValue& src, std::size_t row) {
    const auto* dst_cat = std::get_if<Column<Categorical>>(&out);
    const auto* src_cat = std::get_if<Column<Categorical>>(&src);
    const bool other_dictionary = dst_cat != nullptr && src_cat != nullptr &&
                                  dst_cat->dictionary_identity() != src_cat->dictionary_identity();
    if (out.index() == src.index() && !other_dictionary) {
        append_value(out, src, row);
        return;
    }
    std::visit(
        [&](auto& dst, const auto& from) {
            using D = std::decay_t<decltype(dst)>;
            using F = std::decay_t<decltype(from)>;
            if constexpr (kTextColumn<D> && kTextColumn<F>) {
                dst.push_back(from[row]);
            } else {
                invariant_violation("poison join: key types the kernel joins differ");
            }
        },
        out, src);
}

/// Append a placeholder under a null.
void append_placeholder(ColumnValue& out) {
    std::visit(
        [](auto& column) {
            using C = std::decay_t<decltype(column)>;
            if constexpr (kTextColumn<C>) {
                column.push_back(std::string_view{});
            } else {
                column.push_back(typename C::value_type{});
            }
        },
        out);
}

/// Bytes a cell of `column` takes, row `row` (`kNone`: a null with no row).
auto cell_bytes(const ColumnValue& column, std::size_t row, std::size_t none) -> std::size_t {
    return std::visit(
        [&](const auto& c) -> std::size_t {
            using C = std::decay_t<decltype(c)>;
            if constexpr (std::is_same_v<C, Column<std::string>>) {
                return sizeof(std::uint64_t) + (row == none ? 0 : c[row].size());
            } else if constexpr (std::is_same_v<C, Column<Categorical>>) {
                return sizeof(Column<Categorical>::code_type);
            } else {
                return sizeof(typename C::value_type);
            }
        },
        column);
}

/// The rows of `table` whose key `keys` holds poison at, ascending, and a flag
/// per row.
auto poisoned_key_rows(const Table& table, const std::vector<std::size_t>& keys,
                       std::vector<bool>& flags) -> std::vector<std::size_t> {
    flags.assign(table.rows(), false);
    for (const auto k : keys) {
        const auto& validity = table.columns[k].validity;
        if (validity.poisoned()) {
            for (const auto row : validity.poison->rows) {
                flags[static_cast<std::size_t>(row)] = true;
            }
        }
    }
    std::vector<std::size_t> rows;
    for (std::size_t row = 0; row < flags.size(); ++row) {
        if (flags[row]) {
            rows.push_back(row);
        }
    }
    return rows;
}

/// `table` without the rows `flags` marks.
auto without_rows(const Table& table, const std::vector<bool>& flags, std::size_t marked) -> Table {
    if (marked == 0) {
        return table;
    }
    std::vector<std::uint64_t> kept;
    kept.reserve(flags.size() - marked);
    for (std::size_t row = 0; row < flags.size(); ++row) {
        if (!flags[row]) {
            kept.push_back(row);
        }
    }
    return gather_rows(table, kept);
}

}  // namespace

auto split_poisoned_keys(const Table& left, const Table& right, ir::JoinKind kind,
                         const std::vector<ir::JoinKey>& keys, const ir::JoinSuffixPolicy& suffix,
                         PoisonJoinLimits limits)
    -> std::expected<std::optional<PoisonKeySplit>, std::string> {
    std::vector<std::size_t> left_keys;
    std::vector<std::size_t> right_keys;
    for (const auto& key : keys) {
        const auto l = left.index.find(key.left);
        const auto r = right.index.find(key.right);
        if (l == left.index.end() || r == right.index.end()) {
            return std::nullopt;  // the kernel reports the missing key
        }
        left_keys.push_back(l->second);
        right_keys.push_back(r->second);
    }
    const auto any_poisoned = [](const Table& table, const std::vector<std::size_t>& ids) {
        return std::ranges::any_of(
            ids, [&](std::size_t k) { return table.columns[k].validity.poisoned(); });
    };
    if (poison_optimizations() && !any_poisoned(left, left_keys) &&
        !any_poisoned(right, right_keys)) {
        return std::nullopt;  // every join without poison passes here: no per-row work
    }
    std::vector<bool> left_flags;
    std::vector<bool> right_flags;
    auto left_poisoned = poisoned_key_rows(left, left_keys, left_flags);
    auto right_poisoned = poisoned_key_rows(right, right_keys, right_flags);
    if (kind != ir::JoinKind::Inner && !right_poisoned.empty()) {
        invariant_violation(
            "join: a left, semi or anti join's right key holds poison nothing collected");
    }
    if (left_poisoned.empty() && right_poisoned.empty()) {
        return std::nullopt;
    }
    auto plan = ir::plan_join_output(kind, keys, table_column_names(left),
                                     table_column_names(right), suffix);
    if (!plan.has_value()) {
        return std::unexpected(std::move(plan.error()));
    }

    PoisonKeySplit split{
        .left = without_rows(left, left_flags, left_poisoned.size()),
        .right = without_rows(right, right_flags, right_poisoned.size()),
        .rest = PoisonJoinCursor{},
    };
    PoisonJoinCursor& rest = split.rest;
    rest.left_ = left;
    rest.right_ = right;
    rest.kind_ = kind;
    rest.limits_ = limits;
    rest.left_keys_ = std::move(left_keys);
    rest.right_keys_ = std::move(right_keys);
    for (std::size_t k = 0; k < keys.size(); ++k) {
        rest.equal_.push_back(key_equality(*rest.left_.columns[rest.left_keys_[k]].column,
                                           *rest.right_.columns[rest.right_keys_[k]].column));
    }
    for (std::size_t k = 0; k < keys.size(); ++k) {
        rest.hashable_.push_back(key_hashable(*rest.left_.columns[rest.left_keys_[k]].column,
                                              *rest.right_.columns[rest.right_keys_[k]].column));
    }
    rest.all_known_.assign(keys.size(), true);
    rest.left_poisoned_ = std::move(left_poisoned);
    rest.right_poisoned_ = std::move(right_poisoned);
    rest.left_is_poisoned_ = std::move(left_flags);
    rest.right_is_poisoned_ = std::move(right_flags);
    rest.output_ = std::move(*plan);
    for (const auto& column : rest.output_) {
        std::optional<std::size_t> key;
        if (column.is_key) {
            const bool from_left = column.side == ir::JoinOutputSide::Left;
            const auto& ids = from_left ? rest.left_keys_ : rest.right_keys_;
            const auto it = std::ranges::find(ids, column.source_index);
            if (it != ids.end()) {
                key = static_cast<std::size_t>(it - ids.begin());
            }
        }
        rest.output_key_.push_back(key);
    }
    return std::optional<PoisonKeySplit>{std::move(split)};
}

auto PoisonJoinCursor::key(std::size_t side, std::size_t k) const -> const ColumnEntry& {
    return side == 0 ? left_.columns[left_keys_[k]] : right_.columns[right_keys_[k]];
}

auto PoisonJoinCursor::probe(std::size_t side, std::size_t row) const -> Probe {
    Probe out;
    out.known.assign(left_keys_.size(), true);
    bool sited = false;
    for (std::size_t k = 0; k < left_keys_.size(); ++k) {
        const ColumnEntry& entry = key(side, k);
        const auto site =
            entry.validity.poisoned() ? entry.validity.poison->site_of(row) : std::nullopt;
        if (site.has_value()) {
            out.known[k] = false;
            if (!sited) {
                out.site = *site;
                sited = true;
            }
        } else if (is_null(entry, row)) {
            out.known_null = true;
        }
    }
    return out;
}

auto PoisonJoinCursor::agrees(std::size_t side, std::size_t row, const Probe& probe,
                              std::size_t other, const std::vector<bool>& other_known) const
    -> bool {
    for (std::size_t k = 0; k < left_keys_.size(); ++k) {
        if (!other_known[k]) {
            continue;  // unknown on both sides, or known on this one only
        }
        if (is_null(key(1 - side, k), other)) {
            return false;  // a null key matches nothing
        }
        if (probe.known[k] && !(side == 0 ? equal_[k](row, other) : equal_[k](other, row))) {
            return false;
        }
    }
    return true;
}

auto PoisonJoinCursor::pattern(const Probe& probe) const -> std::uint64_t {
    if (left_keys_.size() > 64) {
        return 0;
    }
    std::uint64_t bits = 0;
    for (std::size_t k = 0; k < left_keys_.size(); ++k) {
        if (probe.known[k] && hashable_[k]) {
            bits |= std::uint64_t{1} << k;
        }
    }
    return bits;
}

auto PoisonJoinCursor::pattern_hash(std::size_t side, std::size_t row, std::uint64_t pattern) const
    -> std::optional<std::uint64_t> {
    std::uint64_t hash = 0;
    for (std::size_t k = 0; k < left_keys_.size(); ++k) {
        if ((pattern & (std::uint64_t{1} << k)) == 0) {
            continue;
        }
        const ColumnEntry& entry = key(side, k);
        if (is_null(entry, row)) {
            return std::nullopt;
        }
        const auto value = key_cell_hash(*entry.column, row);
        if (!value.has_value()) {
            return std::nullopt;
        }
        hash = mix_hash(hash, *value);
    }
    return hash;
}

auto PoisonJoinCursor::build_index(std::size_t side, std::uint64_t pattern) -> KnownKeyIndex {
    const std::size_t other_side = 1 - side;
    const Table& other = side == 0 ? right_ : left_;
    const auto& other_poisoned = side == 0 ? right_is_poisoned_ : left_is_poisoned_;
    const std::size_t rows = other.rows();
    KnownKeyIndex index;
    const std::size_t budget =
        limits_.index_bytes > index_bytes_used_ ? limits_.index_bytes - index_bytes_used_ : 0;
    const std::size_t chain_bytes = rows * sizeof(std::uint32_t);
    constexpr std::size_t kEntryBytes = sizeof(std::uint64_t) + sizeof(std::uint32_t);
    if (rows >= kEndOfChain || chain_bytes > budget) {
        return index;
    }
    index.next.assign(rows, kEndOfChain);
    // From the last row back, so each chain runs in row order.
    for (std::size_t r = rows; r-- > 0;) {
        if (other_poisoned[r]) {
            continue;
        }
        const auto hash = pattern_hash(other_side, r, pattern);
        if (!hash.has_value()) {
            continue;
        }
        const auto row = static_cast<std::uint32_t>(r);
        auto [at, inserted] = index.first.try_emplace(*hash, row);
        if (!inserted) {
            index.next[r] = at->second;
            at->second = row;
        } else if (chain_bytes + (index.first.size() * kEntryBytes) > budget) {
            return {};
        }
    }
    index_bytes_used_ += chain_bytes + (index.first.size() * kEntryBytes);
    index.usable = true;
    return index;
}

void PoisonJoinCursor::start_probe(std::size_t side, std::size_t row, Probe& probe) {
    const std::size_t end = (side == 0 ? right_ : left_).rows();
    inner_ = probe.known_null ? end : 0;
    const std::uint64_t bits = pattern(probe);
    if (probe.known_null || bits == 0) {
        return;
    }
    const auto at = std::pair{side, bits};
    // One row with a pattern scans: an index costs about as much as a scan.
    if (!poison_optimizations() || ++seen_[at] < 2) {
        return;
    }
    auto found = indexes_.find(at);
    if (found == indexes_.end()) {
        found = indexes_.emplace(at, build_index(side, bits)).first;
    }
    const KnownKeyIndex& index = found->second;
    if (!index.usable) {
        return;
    }
    probe.chain = &index.next;
    const auto hash = pattern_hash(side, row, bits);
    const auto first = hash.has_value() ? index.first.find(*hash) : index.first.end();
    inner_ = first == index.first.end() ? end : first->second;
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity)
auto PoisonJoinCursor::advance() -> std::optional<Emission> {
    const bool stops_at_first = kind_ == ir::JoinKind::Semi || kind_ == ir::JoinKind::Anti;
    while (true) {
        switch (phase_) {
            case Phase::LeftPoisoned:
            case Phase::RightPoisoned: {
                const std::size_t side = phase_ == Phase::LeftPoisoned ? 0 : 1;
                const auto& poisoned = side == 0 ? left_poisoned_ : right_poisoned_;
                if (outer_ == poisoned.size()) {
                    phase_ = kind_ != ir::JoinKind::Inner ? Phase::Done
                             : side == 0                  ? Phase::RightPoisoned
                                                          : Phase::Pairs;
                    outer_ = 0;
                    continue;
                }
                const std::size_t row = poisoned[outer_];
                const Table& other = side == 0 ? right_ : left_;
                const auto& other_poisoned = side == 0 ? right_is_poisoned_ : left_is_poisoned_;
                if (!current_.has_value()) {
                    current_ = probe(side, row);
                    found_ = false;
                    start_probe(side, row, *current_);
                }
                while (inner_ < other.rows()) {
                    const std::size_t candidate = inner_;
                    if (current_->chain == nullptr) {
                        ++inner_;
                    } else {
                        const std::uint32_t next = (*current_->chain)[candidate];
                        inner_ = next == kEndOfChain ? other.rows() : next;
                    }
                    ++tried_;
                    if (other_poisoned[candidate] ||
                        !agrees(side, row, *current_, candidate, all_known_)) {
                        continue;
                    }
                    found_ = true;
                    if (stops_at_first) {
                        inner_ = other.rows();
                        break;
                    }
                    ++generated_;
                    return side == 0 ? Emission{.left = row,
                                                .right = candidate,
                                                .site = current_->site,
                                                .may_not_exist = true}
                                     : Emission{.left = candidate,
                                                .right = row,
                                                .site = current_->site,
                                                .may_not_exist = true};
                }
                // The scan is done: the row itself, by the join's kind.
                const PanicSiteId site = current_->site;
                current_.reset();
                ++outer_;
                if (kind_ == ir::JoinKind::Inner || (kind_ == ir::JoinKind::Semi && !found_)) {
                    continue;
                }
                ++generated_;
                return Emission{.left = row,
                                .right = kNone,
                                .site = site,
                                .may_not_exist = kind_ == ir::JoinKind::Semi || found_};
            }
            case Phase::Pairs: {
                if (outer_ == left_poisoned_.size()) {
                    phase_ = Phase::Done;
                    continue;
                }
                const std::size_t row = left_poisoned_[outer_];
                if (!current_.has_value()) {
                    current_ = probe(0, row);
                    inner_ = current_->known_null ? right_poisoned_.size() : 0;
                }
                while (inner_ < right_poisoned_.size()) {
                    const std::size_t other = right_poisoned_[inner_++];
                    const Probe theirs = probe(1, other);
                    if (theirs.known_null || !agrees(0, row, *current_, other, theirs.known)) {
                        continue;
                    }
                    ++generated_;
                    return Emission{.left = row,
                                    .right = other,
                                    .site = current_->site,
                                    .may_not_exist = true,
                                    .unplaced = true};
                }
                current_.reset();
                ++outer_;
                continue;
            }
            case Phase::Done:
                return std::nullopt;
        }
    }
}

auto PoisonJoinCursor::row_bytes(const Emission& emission) const -> std::size_t {
    std::size_t bytes = sizeof(Emission);
    for (const auto& column : output_) {
        const bool from_left = column.side == ir::JoinOutputSide::Left;
        const Table& table = from_left ? left_ : right_;
        const std::size_t row = from_left ? emission.left : emission.right;
        bytes += cell_bytes(*table.columns[column.source_index].column, row, kNone);
    }
    return bytes;
}

auto PoisonJoinCursor::next() -> std::expected<std::optional<Table>, std::string> {
    std::vector<Emission> rows;
    std::size_t bytes = 0;
    while (rows.size() < limits_.rows) {
        if (!pending_.has_value()) {
            pending_ = advance();
            if (!pending_.has_value()) {
                break;
            }
        }
        const std::size_t cost = row_bytes(*pending_);
        if (!rows.empty() && bytes + cost > limits_.bytes) {
            break;  // the row waits for the next slice
        }
        rows.push_back(*pending_);
        pending_.reset();
        bytes += cost;
    }
    if (rows.empty()) {
        return std::optional<Table>{};
    }
    auto slice = gather(rows);
    charge_slice(slice, bytes);
    return std::optional<Table>{std::move(slice)};
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity)
auto PoisonJoinCursor::gather(const std::vector<Emission>& rows) const -> Table {
    const std::size_t n = rows.size();
    std::vector<std::size_t> left_rows;
    std::vector<std::size_t> right_rows;
    left_rows.reserve(n);
    right_rows.reserve(n);
    bool right_missing = false;
    for (const auto& emission : rows) {
        left_rows.push_back(emission.left);
        right_rows.push_back(emission.right);
        right_missing = right_missing || emission.right == kNone;
    }
    Table out;
    for (std::size_t c = 0; c < output_.size(); ++c) {
        const auto& column = output_[c];
        const bool from_left = column.side == ir::JoinOutputSide::Left;
        const std::size_t side = from_left ? 0 : 1;
        const ColumnEntry& entry = (from_left ? left_ : right_).columns[column.source_index];
        const auto& own = from_left ? left_rows : right_rows;
        if (!output_key_[c].has_value()) {
            auto [values, validity] = gather_entry_with_nulls(
                entry, own.data(), n,
                !from_left && right_missing ? std::optional<std::size_t>{kNone} : std::nullopt);
            PoisonPtr poison =
                poison::gather(entry.validity.poison, std::span<const std::size_t>(own));
            if (poison != nullptr && !validity.has_value()) {
                invariant_violation("poison join: a poisoned cell that is not null");
            }
            out.add_column(column.name, std::move(values));
            if (validity.has_value()) {
                out.columns.back().validity = Nullness(std::move(validity), std::move(poison));
            }
            continue;
        }
        // A key: its own row's value when known there, else the other
        // side's, which the row agreed with; unknown on both, poisoned.
        const std::size_t k = *output_key_[c];
        const ColumnEntry& peer = key(1 - side, k);
        const auto& theirs = from_left ? right_rows : left_rows;
        ColumnValue values = make_empty_like(*entry.column);
        ValidityBitmap validity(n, true);
        bool any_null = false;
        PoisonSet poisoned;
        for (std::size_t i = 0; i < n; ++i) {
            const std::size_t row = own[i];
            const auto site = row != kNone && entry.validity.poisoned()
                                  ? entry.validity.poison->site_of(row)
                                  : std::nullopt;
            if (row != kNone && !site.has_value()) {
                append_value(values, *entry.column, row);
                if (is_null(entry, row)) {
                    validity.set(i, false);
                    any_null = true;
                }
                continue;
            }
            if (const std::size_t other = theirs[i]; other != kNone && !key_poisoned(peer, other)) {
                append_key_value(values, *peer.column, other);
                continue;  // it agreed, so it is not null
            }
            append_placeholder(values);
            validity.set(i, false);
            any_null = true;
            if (site.has_value()) {
                poisoned.rows.push_back(static_cast<PoisonRow>(i));
                poisoned.sites.push_back(*site);
            }
        }
        out.add_column(column.name, std::move(values));
        if (any_null) {
            out.columns.back().validity =
                Nullness(std::move(validity), poison::make(std::move(poisoned)));
        }
    }
    if (out.columns.empty()) {
        out.logical_rows = n;
    }
    // Each row's state: its input rows' (the left one's site first), and
    // may not exist or unplaced where the cursor says so.
    PoisonSet row_poison;
    PoisonSet unplaced;
    const auto site_in = [](const PoisonPtr& set, std::size_t row) -> std::optional<PanicSiteId> {
        if (set == nullptr || row == kNone) {
            return std::nullopt;
        }
        return set->site_of(row);
    };
    for (std::size_t i = 0; i < n; ++i) {
        const auto& emission = rows[i];
        auto poisoned = site_in(left_.row_state.poisoned, emission.left);
        if (!poisoned.has_value()) {
            poisoned = site_in(right_.row_state.poisoned, emission.right);
        }
        if (!poisoned.has_value() && emission.may_not_exist) {
            poisoned = emission.site;
        }
        if (poisoned.has_value()) {
            row_poison.rows.push_back(static_cast<PoisonRow>(i));
            row_poison.sites.push_back(*poisoned);
        }
        auto placed = site_in(left_.row_state.unplaced, emission.left);
        if (!placed.has_value()) {
            placed = site_in(right_.row_state.unplaced, emission.right);
        }
        if (!placed.has_value() && emission.unplaced) {
            placed = emission.site;
        }
        if (placed.has_value()) {
            unplaced.rows.push_back(static_cast<PoisonRow>(i));
            unplaced.sites.push_back(*placed);
        }
    }
    out.row_state = {.poisoned = poison::make(std::move(row_poison)),
                     .unplaced = poison::make(std::move(unplaced))};
    return out;
}

}  // namespace ibex::runtime
