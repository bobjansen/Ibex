// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/asof.hpp>
#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/join_output.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <expected>
#include <functional>
#include <limits>
#include <optional>
#include <robin_hood.h>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "decimal_ops.hpp"
#include "interpreter_internal.hpp"
#include "join_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

namespace {

// Sentinel: SIZE_MAX means "emit a default/null value for this position".
constexpr std::size_t kNull = SIZE_MAX;

// Sentinel group id: "this row's key is not in the index".
constexpr std::uint32_t kNoGroup = UINT32_MAX;

/// Mark a join row as matched while multiple probe ranges may reach it.
inline void set_matched_flag(std::uint8_t& flag) noexcept {
#ifdef __cpp_lib_atomic_ref
    std::atomic_ref<std::uint8_t>(flag).store(1U, std::memory_order_relaxed);
#else
    // Apple's libc++ (macOS clang-werror leg) doesn't ship std::atomic_ref yet.
    // A byte atomic is lock-free on the supported targets, so this view gives
    // the same relaxed store without needing atomic_ref.
    static_assert(std::atomic<std::uint8_t>::is_always_lock_free);
    reinterpret_cast<std::atomic<std::uint8_t>*>(&flag)->store(1U, std::memory_order_relaxed);
#endif
}

/// CSR view over the build side: matches(gid) is the ascending list of build
/// rows whose key belongs to group gid.
///
/// CSR ("compressed sparse row", after the sparse-matrix layout) means one
/// flat buffer holding every row index once, plus an offsets array marking
/// where each group's run starts — so group `g` is `rows[offsets[g] ..
/// offsets[g + 1])` and `offsets` carries one entry more than there are
/// groups. Replaces one heap-allocated
/// vector<size_t> per distinct key — on a PK build side (every TPC-H join)
/// that was one single-element heap vector per build row — with two flat
/// arrays.
struct GroupedRows {
    std::vector<std::size_t> offsets;  ///< n_groups + 1
    std::vector<std::size_t> rows;     ///< grouped build rows, ascending per group

    [[nodiscard]] auto matches(std::uint32_t gid) const -> std::span<const std::size_t> {
        return {rows.data() + offsets[gid], offsets[gid + 1] - offsets[gid]};
    }
    /// Every group holds exactly one build row (unique build keys).
    [[nodiscard]] auto unique() const noexcept -> bool { return rows.size() + 1 == offsets.size(); }
};

/// Scatter build rows into CSR order by group id. `kNoGroup` rows (null keys,
/// which match nothing) are left out of the index entirely.
auto group_rows_csr(const std::vector<std::uint32_t>& row_gid, std::uint32_t n_groups)
    -> GroupedRows {
    GroupedRows out;
    out.offsets.assign(static_cast<std::size_t>(n_groups) + 1, 0);
    std::size_t indexed = 0;
    for (const std::uint32_t gid : row_gid) {
        if (gid != kNoGroup) {
            ++out.offsets[gid + 1];
            ++indexed;
        }
    }
    for (std::uint32_t g = 0; g < n_groups; ++g) {
        out.offsets[g + 1] += out.offsets[g];
    }
    out.rows.resize(indexed);
    std::vector<std::size_t> cursor(out.offsets.begin(), out.offsets.end() - 1);
    for (std::size_t row = 0; row < row_gid.size(); ++row) {
        const std::uint32_t gid = row_gid[row];
        if (gid != kNoGroup) {
            out.rows[cursor[gid]++] = row;
        }
    }
    return out;
}

/// Do two rows carry equal key values? `a` and `b` are the resolved key
/// columns of the two sides; they may differ in representation (a String
/// column joins against a Categorical one — both compare as text) but never
/// in ExprType, which key validation already enforced.
///
/// Null-ness is compared before value, and this is not optional even though
/// under `NullMatch::Never` no null-keyed row reaches here: a null cell carries
/// its type's zero, so comparing values alone would make a null equal a genuine
/// zero. Under `Equal` that is exactly the pair that must NOT match, while two
/// nulls must — which is the same rule stated once, for both.
auto key_rows_equal(const std::vector<KeyCol>& a, std::size_t ra, const std::vector<KeyCol>& b,
                    std::size_t rb) -> bool {
    for (std::size_t i = 0; i < a.size(); ++i) {
        const KeyCol& ca = a[i];
        const KeyCol& cb = b[i];
        const bool a_null = ca.is_null(ra);
        if (a_null != cb.is_null(rb)) {
            return false;
        }
        if (a_null) {
            continue;  // both null in this component: equal, and no value to read
        }
        switch (ca.kind) {
            case KeyCol::Kind::Dec:
                // Units compare as values only at one scale; key setup aligns
                // two Decimal key columns to a common scale before this runs.
                if (ca.dec[ra].units != cb.dec[rb].units) {
                    return false;
                }
                break;
            case KeyCol::Kind::Int64:
                if (ca.i64[ra] != cb.i64[rb]) {
                    return false;
                }
                break;
            case KeyCol::Kind::Double:
                if (!(ca.f64[ra] == cb.f64[rb])) {
                    return false;
                }
                break;
            case KeyCol::Kind::Bool:
                if ((*ca.boolean)[ra] != (*cb.boolean)[rb]) {
                    return false;
                }
                break;
            case KeyCol::Kind::Date:
                if (ca.date[ra].days != cb.date[rb].days) {
                    return false;
                }
                break;
            case KeyCol::Kind::Ts:
                if (ca.ts[ra].nanos != cb.ts[rb].nanos) {
                    return false;
                }
                break;
            case KeyCol::Kind::Str:
            case KeyCol::Kind::Cat:
                if (ca.text(ra) != cb.text(rb)) {
                    return false;
                }
                break;
        }
    }
    return true;
}

/// Open-addressed key→gid index for the generic multi-key join, hashing and
/// comparing the key columns in place. Each group is represented by its first
/// build row (rep_rows) — no boxed Key is ever built, which is the fix the
/// grouped aggregate already got (KeyRowIndex). Unlike KeyRowIndex it keeps
/// no keys at all: a join's build side stays resident, so the representative
/// row IS the key.
struct RowKeyIndex {
    std::vector<std::uint32_t> slots;   ///< 0 = empty, else gid + 1
    std::vector<std::uint64_t> hashes;  ///< per gid
    std::vector<std::size_t> rep_rows;  ///< per gid: first build row with this key

    [[nodiscard]] auto size() const noexcept -> std::uint32_t {
        return static_cast<std::uint32_t>(rep_rows.size());
    }

    void reserve(std::size_t n_rows) {
        hashes.reserve(n_rows);
        rep_rows.reserve(n_rows);
        rehash(std::bit_ceil(std::max<std::size_t>(n_rows * 10 / 7, 1024)));
    }

    void rehash(std::size_t capacity) {
        slots.assign(capacity, 0U);
        const std::size_t mask = capacity - 1;
        for (std::size_t gid = 0; gid < hashes.size(); ++gid) {
            std::size_t probe = static_cast<std::size_t>(hashes[gid]) & mask;
            while (slots[probe] != 0) {
                probe = (probe + 1) & mask;
            }
            slots[probe] = static_cast<std::uint32_t>(gid) + 1;
        }
    }

    auto find_or_insert(const std::vector<KeyCol>& cols, std::size_t row) -> std::uint32_t {
        if (slots.empty()) {
            rehash(1024);
        }
        const std::uint64_t hash = hash_key_row(cols, row);
        const std::size_t mask = slots.size() - 1;
        std::size_t probe = static_cast<std::size_t>(hash) & mask;
        while (true) {
            const std::uint32_t slot = slots[probe];
            if (slot == 0) {
                const auto gid = static_cast<std::uint32_t>(rep_rows.size());
                rep_rows.push_back(row);
                hashes.push_back(hash);
                slots[probe] = gid + 1;
                if ((hashes.size() * 10) > (slots.size() * 7)) {
                    rehash(slots.size() * 2);
                }
                return gid;
            }
            const std::uint32_t gid = slot - 1;
            if (hashes[gid] == hash && key_rows_equal(cols, row, cols, rep_rows[gid])) {
                return gid;
            }
            probe = (probe + 1) & mask;
        }
    }

    /// Probe with a row of the other side's key columns.
    [[nodiscard]] auto find(const std::vector<KeyCol>& probe_cols, std::size_t row,
                            const std::vector<KeyCol>& build_cols) const -> std::uint32_t {
        if (slots.empty()) {
            return kNoGroup;
        }
        const std::uint64_t hash = hash_key_row(probe_cols, row);
        const std::size_t mask = slots.size() - 1;
        std::size_t probe = static_cast<std::size_t>(hash) & mask;
        while (true) {
            const std::uint32_t slot = slots[probe];
            if (slot == 0) {
                return kNoGroup;
            }
            const std::uint32_t gid = slot - 1;
            if (hashes[gid] == hash && key_rows_equal(probe_cols, row, build_cols, rep_rows[gid])) {
                return gid;
            }
            probe = (probe + 1) & mask;
        }
    }
};

/// Pick a column on `side` that's a plausible time index — first preference
/// `Timestamp`, then `Date`, then `Int`. Used to make the asof "not a
/// TimeFrame" error actionable (suggest `as_timeframe(side, "<col>")`).
auto find_candidate_time_column(const Table& side) -> std::optional<std::string> {
    std::optional<std::string> ts_match;
    std::optional<std::string> date_match;
    std::optional<std::string> int_match;
    for (const auto& entry : side.columns) {
        const auto kind = column_kind(*entry.column);
        if (kind == ExprType::Timestamp && !ts_match.has_value()) {
            ts_match = entry.name;
        } else if (kind == ExprType::Date && !date_match.has_value()) {
            date_match = entry.name;
        } else if (kind == ExprType::Int && !int_match.has_value()) {
            int_match = entry.name;
        }
    }
    if (ts_match.has_value()) {
        return ts_match;
    }
    if (date_match.has_value()) {
        return date_match;
    }
    return int_match;
}

/// Gather `entry` through `idx`, keeping BOTH kinds of null: the sentinel
/// positions (`kNull` — a row with no counterpart) and the rows that were
/// already null in the source. `gather_column_with_nulls` produces only the
/// first, so a source null came out as the type's zero — the very conflation
/// the join's key rules go to such lengths to avoid, one step later.
///
/// Takes no `ExecutionContext`: this is a whole-column body, and whether it runs
/// on a worker is `gather_entries`' decision, made once for all the columns.
/// Passing a context here would re-open that decision per column, which is the
/// per-column fan-out this batching exists to remove.
///
/// `has_sentinel` is the side's answer, scanned once by the caller; without it
/// every column rescanned the whole index array for a sentinel it already knew
/// was absent.
auto gather_entry(const ColumnEntry& entry, const std::size_t* idx, std::size_t total,
                  bool has_sentinel) -> std::pair<ColumnValue, std::optional<ValidityBitmap>> {
    return gather_entry_with_nulls(entry, idx, total,
                                   has_sentinel ? std::optional<std::size_t>{kNull} : std::nullopt);
}

/// True when `idx` holds at least one `kNull`, i.e. an output row with no
/// counterpart on this side.
auto index_has_sentinel(const std::size_t* idx, std::size_t total) -> bool {
    return index_contains(idx, total, kNull);
}

/// One output column the join still has to gather.
struct GatherJob {
    const ColumnEntry* entry = nullptr;  ///< source column
    const std::size_t* idx = nullptr;    ///< output row -> source row
    std::size_t out_index = 0;           ///< destination column in the output table
    bool has_sentinel = false;           ///< `idx` contains kNull
};

/// Gather every job in ONE worker batch, delegating the task shape to
/// `gather_columns_batched`.
///
/// The join used to call `gather_entry` in a loop and let each call fan its own
/// rows out, which submitted and waited a batch per column. See that helper for
/// the measurement that motivated batching. The join-specific part is only
/// which side's index carries the `kNull` sentinel (gathered by range as default
/// and null) and what a whole-column gather means here (`gather_entry`, which
/// merges the sentinel nulls with the source's own).
auto gather_entries(std::span<const GatherJob> jobs, std::size_t total,
                    const ExecutionContext* exec) -> std::vector<GatheredColumn> {
    std::vector<ColumnGatherJob> column_jobs;
    column_jobs.reserve(jobs.size());
    for (const auto& job : jobs) {
        const auto& validity = job.entry->validity;
        column_jobs.push_back({
            .column = job.entry->column.get(),
            .validity = validity.has_value() ? &*validity : nullptr,
            .idx = job.idx,
            .null_index = job.has_sentinel ? std::optional<std::size_t>{kNull} : std::nullopt,
        });
    }
    return gather_columns_batched(column_jobs, total, exec, [&](std::size_t j) -> GatheredColumn {
        return gather_entry(*jobs[j].entry, jobs[j].idx, total, jobs[j].has_sentinel);
    });
}

auto format_expr_type(ExprType kind) -> std::string {
    switch (kind) {
        case ExprType::Int:
            return "Int";
        case ExprType::Double:
            return "Double";
        case ExprType::Bool:
            return "Bool";
        case ExprType::Date:
            return "Date";
        case ExprType::Timestamp:
            return "Timestamp";
        case ExprType::String:
            return "String";
        case ExprType::Categorical:
            return "Categorical";
        case ExprType::Decimal:
            return "Decimal";
    }
    return "?";
}

/// `expect n:1` as written, for the diagnostic.
auto format_expect(const ir::JoinExpect& expect) -> std::string {
    const auto side = [](ir::JoinMultiplicity m) {
        return m == ir::JoinMultiplicity::One ? "1" : "n";
    };
    return std::string(side(expect.left)) + ":" + side(expect.right);
}

auto format_key(const ir::JoinKey& key) -> std::string {
    return key.left == key.right ? key.left : key.left + " = " + key.right;
}

auto format_keys(const std::vector<ir::JoinKey>& keys) -> std::string {
    if (keys.empty()) {
        return "<none>";
    }
    if (keys.size() == 1) {
        return format_key(keys.front());
    }
    std::string out = "{";
    for (std::size_t i = 0; i < keys.size(); ++i) {
        if (i > 0) {
            out.append(", ");
        }
        out.append(format_key(keys[i]));
    }
    out.push_back('}');
    return out;
}

/// Build the "not a TimeFrame" diagnostic. Names which side(s) are bare
/// DataFrames, lists their columns, and — when there's an obvious time-like
/// column on a failing side — suggests the precise `as_timeframe(...)` call
/// that would fix the call site.
auto asof_not_timeframe_error(const Table& left, const Table& right) -> std::string {
    const bool left_bad = !left.time_index().has_value();
    const bool right_bad = !right.time_index().has_value();

    std::string msg = "asof join requires both sides to be TimeFrame";
    if (left_bad && right_bad) {
        msg.append("; neither side has been promoted with as_timeframe()");
    } else if (left_bad) {
        msg.append("; left side is a DataFrame (right is TimeFrame on '" + *right.time_index() +
                   "')");
    } else {
        msg.append("; right side is a DataFrame (left is TimeFrame on '" + *left.time_index() +
                   "')");
    }

    const auto add_side_hint = [&](const Table& side, const char* label) {
        if (side.time_index().has_value()) {
            return;
        }
        msg.append("\n  ");
        msg.append(label);
        msg.append(" columns: ");
        msg.append(format_columns(side));
        if (auto cand = find_candidate_time_column(side); cand.has_value()) {
            msg.append("\n  hint: promote it first — let ");
            msg.append(label);
            msg.append("_tf = as_timeframe(");
            msg.append(label);
            msg.append(", \"" + *cand + "\");");
        }
    };
    add_side_hint(left, "left");
    add_side_hint(right, "right");
    return msg;
}

/// Batch-table name for a right column in a nested-loop join predicate.
/// `#` cannot appear in an Ibex identifier, so this name is unreachable from
/// source and cannot shadow a left column.
auto nlj_right_batch_name(std::string_view name) -> std::string {
    return "#right#" + std::string(name);
}

/// Rewrites a join predicate's column references to the names the batch table
/// uses, resolving which side each one means.
///
/// `left(x)` and `right(x)` say it outright. A bare name resolves to whichever
/// input has the column; a name both inputs have is ambiguous and is rejected
/// rather than silently picking one. A bare name neither input has is left
/// alone — it may still resolve as a scalar binding (SPEC.md Section 6.2).
auto resolve_predicate_sides(const ir::Expr& predicate, const Table& left, const Table& right)
    -> std::expected<ir::Expr, std::string> {
    // `ExprPtr` deep-copies, so this is an independent tree to rewrite in place.
    ir::Expr rewritten = predicate;
    std::optional<std::string> failure;

    const auto resolve_ref = [&](ir::ColumnRef& ref) {
        if (ref.lexical) {
            return;  // `^name` never names a column
        }
        const bool in_left = left.find(ref.name) != nullptr;
        const bool in_right = right.find(ref.name) != nullptr;
        switch (ref.side) {
            case ir::JoinSide::Left:
                if (!in_left) {
                    failure = "join predicate: left(" + ref.name +
                              ") but the left input has no column \"" + ref.name + "\"";
                }
                break;
            case ir::JoinSide::Right:
                if (!in_right) {
                    failure = "join predicate: right(" + ref.name +
                              ") but the right input has no column \"" + ref.name + "\"";
                    break;
                }
                ref.name = nlj_right_batch_name(ref.name);
                break;
            case ir::JoinSide::Any:
                if (in_left && in_right) {
                    failure = "join predicate: \"" + ref.name +
                              "\" exists in both inputs; write left(" + ref.name + ") or right(" +
                              ref.name + ")";
                    break;
                }
                if (in_right) {
                    ref.name = nlj_right_batch_name(ref.name);
                }
                break;
        }
        ref.side = ir::JoinSide::Any;  // resolved: the batch is one namespace
    };

    const auto walk = [&](ir::Expr& expr, const auto& self) -> void {
        std::visit(
            [&](auto& node) {
                using T = std::decay_t<decltype(node)>;
                if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                    resolve_ref(node);
                } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                     std::is_same_v<T, ir::CompareExpr> ||
                                     std::is_same_v<T, ir::LogicalExpr>) {
                    self(*node.left, self);
                    if (node.right != nullptr) {  // unary `not` has no right
                        self(*node.right, self);
                    }
                } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                    self(*node.operand, self);
                } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                    for (auto& arg : node.args) {
                        self(*arg, self);
                    }
                } else {
                    // Literal and RankExpr hold no column references.
                    static_assert(std::is_same_v<T, ir::Literal> || std::is_same_v<T, ir::RankExpr>,
                                  "join predicate walk is missing an Expr alternative");
                }
            },
            expr.node);
    };

    walk(rewritten, walk);
    if (failure.has_value()) {
        return std::unexpected(std::move(*failure));
    }
    return rewritten;
}

/// How many fixed row ranges an as-of pass over `n` rows splits into: one
/// unless the context may fan out and `n` clears the row floor, then up to the
/// worker budget. The ranges are fixed and numbered in row order, which is what
/// lets per-range state be combined in row order afterwards.
auto asof_range_count(const ExecutionContext* exec, std::size_t n) -> std::size_t {
    if (exec == nullptr || !exec->can_fan_out() || on_worker_pool_thread() ||
        n < std::max<std::size_t>(exec->parallel_min_rows, 1)) {
        return 1;
    }
    return std::max<std::size_t>(
        1, std::min({exec->compute_budget(), process_worker_pool().size(), n}));
}

/// Run `body(range, begin, end)` over `ranges` equal contiguous ranges of
/// [0, n), across workers when there is more than one.
template <typename Body>
void for_fixed_ranges(std::size_t ranges, std::size_t n, const Body& body) {
    const std::size_t grain = (n + ranges - 1) / std::max<std::size_t>(ranges, 1);
    if (ranges < 2) {
        body(std::size_t{0}, std::size_t{0}, n);
        return;
    }
    auto batch = process_worker_pool().submit(ranges, [&](std::size_t r) {
        const std::size_t begin = std::min(n, r * grain);
        body(r, begin, std::min(n, begin + grain));
    });
    batch.wait();
}

// Positions in one ordered right-hand group. Each boundary advances once
// through the group, including when many left rows share a timestamp.
struct AsofCursor {
    std::size_t lower = 0;
    std::size_t upper = 0;
    std::size_t next_end = 0;

    template <typename RowAt, typename TimeAt>
    auto match(std::int64_t time, std::size_t size, RowAt row, TimeAt at, AsofOptions options)
        -> std::size_t {
        if (options.direction == AsofDirection::Backward && options.allow_exact) {
            while (upper < size && at(row(upper)) <= time) {
                ++upper;
            }
            return upper ? row(upper - 1) : kNull;
        }
        while (lower < size && at(row(lower)) < time) {
            ++lower;
        }
        if (options.direction == AsofDirection::Forward && options.allow_exact) {
            return lower < size ? row(lower) : kNull;
        }
        if (options.direction == AsofDirection::Backward && !options.allow_exact) {
            return lower ? row(lower - 1) : kNull;
        }

        upper = std::max(lower, upper);
        while (upper < size && at(row(upper)) == time) {
            ++upper;
        }
        if (options.direction == AsofDirection::Forward) {
            return upper < size ? row(upper) : kNull;
        }
        if (options.allow_exact && upper > lower) {
            return row(upper - 1);
        }
        if (upper == size) {
            return lower ? row(lower - 1) : kNull;
        }

        const auto later = at(row(upper));
        if (lower &&
            static_cast<std::uint64_t>(time) - static_cast<std::uint64_t>(at(row(lower - 1))) <
                static_cast<std::uint64_t>(later) - static_cast<std::uint64_t>(time)) {
            return row(lower - 1);
        }
        // Nearest chooses the later instant on a tie, and the last row
        // at the chosen instant. Unsigned subtraction spans the full domain.
        next_end = std::max(next_end, upper + 1);
        while (next_end < size && at(row(next_end)) == later) {
            ++next_end;
        }
        return row(next_end - 1);
    }
};

/// Rows grouped by code, stably: the rows whose code is `g`, ascending. A
/// `kNoGroup` row is left out. Where every code's rows already lie together,
/// as in a table sorted by the key, they are `[begin[g], end[g])` themselves;
/// otherwise `rows[begin[g], end[g])`, counted per (range, code) and scattered
/// in row order, so the result is the serial one.
struct CodeBuckets {
    std::vector<std::size_t> begin;
    std::vector<std::size_t> end;
    ::ibex::detail::NoInitVector<std::size_t> rows;
    bool in_place = false;

    /// `body(size, row_at)` for the rows of code `g`.
    template <typename Body>
    void visit(std::size_t g, const Body& body) const {
        const std::size_t first = begin[g];
        const std::size_t size = end[g] - first;
        if (in_place) {
            body(size, [first](std::size_t i) { return first + i; });
        } else {
            body(size, [at = rows.data() + first](std::size_t i) { return at[i]; });
        }
    }
};

/// `code_at(row)` is the row's code. The scan for codes that lie together ends
/// at the first one seen again, soon where the keys interleave.
template <typename CodeAt>
auto bucket_rows_by_code(const CodeAt& code_at, std::size_t n, std::size_t groups,
                         std::size_t ranges) -> CodeBuckets {
    CodeBuckets out;
    out.begin.assign(groups, 0);
    out.end.assign(groups, 0);
    out.in_place = true;
    for (std::size_t i = 0; i < n && out.in_place;) {
        const std::uint32_t code = code_at(i);
        const std::size_t first = i;
        do {
            ++i;
        } while (i < n && code_at(i) == code);
        if (code == kNoGroup) {
            continue;
        }
        out.in_place = out.end[code] == 0;
        out.begin[code] = first;
        out.end[code] = i;
    }
    if (out.in_place) {
        return out;
    }
    std::vector<std::size_t> counts(ranges * groups, 0);
    for_fixed_ranges(ranges, n, [&](std::size_t r, std::size_t b, std::size_t e) {
        std::size_t* local = counts.data() + (r * groups);
        for (std::size_t i = b; i < e; ++i) {
            if (const std::uint32_t code = code_at(i); code != kNoGroup) {
                ++local[code];
            }
        }
    });
    std::size_t total = 0;
    for (std::size_t g = 0; g < groups; ++g) {
        out.begin[g] = total;
        for (std::size_t r = 0; r < ranges; ++r) {
            const std::size_t c = counts[(r * groups) + g];
            counts[(r * groups) + g] = total;  // this range's first slot for g
            total += c;
        }
        out.end[g] = total;
    }
    out.rows.resize(total);
    for_fixed_ranges(ranges, n, [&](std::size_t r, std::size_t b, std::size_t e) {
        std::size_t* next = counts.data() + (r * groups);
        for (std::size_t i = b; i < e; ++i) {
            if (const std::uint32_t code = code_at(i); code != kNoGroup) {
                out.rows[next[code]++] = i;
            }
        }
    });
    return out;
}

/// The key column of an outer or right join over text the two sides encode
/// apart: `left`'s value, or `right`'s where `left_idx` has no row. The rows
/// under a null hold any code. The left's dictionary comes first, then what the
/// rows only the right has add to it, each text looked up once. nullopt where
/// the codes, or the texts, of the two sides can be copied as they are.
auto fold_text_key(const ColumnEntry& left, const ColumnEntry& right,
                   const std::vector<std::size_t>& left_idx,
                   const std::vector<std::size_t>& right_idx) -> std::optional<ColumnValue> {
    const auto* lcat = std::get_if<Column<Categorical>>(left.column.get());
    const auto* rcat = std::get_if<Column<Categorical>>(right.column.get());
    const auto* ltext = std::get_if<Column<std::string>>(left.column.get());
    const auto* rtext = std::get_if<Column<std::string>>(right.column.get());
    if ((lcat == nullptr && ltext == nullptr) || (rcat == nullptr && rtext == nullptr) ||
        (ltext != nullptr && rtext != nullptr) ||
        (lcat != nullptr && rcat != nullptr &&
         lcat->dictionary_identity() == rcat->dictionary_identity())) {
        return std::nullopt;
    }
    const std::size_t total = left_idx.size();
    if (ltext != nullptr) {
        Column<std::string> out;
        out.reserve(total);
        for (std::size_t i = 0; i < total; ++i) {
            out.push_back(left_idx[i] != kNull ? (*ltext)[left_idx[i]] : (*rcat)[right_idx[i]]);
        }
        return ColumnValue{std::move(out)};
    }
    using Code = Column<Categorical>::code_type;
    constexpr Code kUnknown = -1;
    Column<Categorical> out{std::vector<std::string>(lcat->dictionary())};
    out.reserve(total);
    std::vector<Code> translated(rcat != nullptr ? rcat->dictionary().size() : 0, kUnknown);
    for (std::size_t i = 0; i < total; ++i) {
        if (left_idx[i] != kNull) {
            out.push_code(lcat->code_at(left_idx[i]));
            continue;
        }
        const std::size_t row = right_idx[i];
        if (right.validity.has_value() && !(*right.validity)[row]) {
            if (out.dictionary().empty()) {
                out.push_back(std::string_view{});
            } else {
                out.push_code(0);
            }
            continue;
        }
        if (rcat == nullptr) {
            out.push_back((*rtext)[row]);
            continue;
        }
        Code& code = translated[static_cast<std::size_t>(rcat->code_at(row))];
        if (code == kUnknown) {
            out.push_back((*rcat)[row]);
            code = out.code_at(i);
        } else {
            out.push_code(code);
        }
    }
    return ColumnValue{std::move(out)};
}

/// Codes shared by two Categorical key columns: for each dictionary entry the
/// right dictionary's first entry with that text, `kNoGroup` for a left entry
/// the right lacks. Hashes each dictionary once instead of each row's text.
struct SharedCodes {
    std::vector<std::uint32_t> left;
    std::vector<std::uint32_t> right;
    bool left_misses = false;
};

auto share_codes(const Column<Categorical>& left, const Column<Categorical>& right) -> SharedCodes {
    SharedCodes out;
    const auto& right_text = right.dictionary();
    robin_hood::unordered_map<std::string_view, std::uint32_t> first;
    first.reserve(right_text.size());
    out.right.reserve(right_text.size());
    for (const auto& text : right_text) {
        out.right.push_back(
            first.try_emplace(text, static_cast<std::uint32_t>(out.right.size())).first->second);
    }
    if (left.dictionary_identity() == right.dictionary_identity()) {
        out.left = out.right;
        return out;
    }
    const auto& left_text = left.dictionary();
    out.left.reserve(left_text.size());
    for (const auto& text : left_text) {
        const auto it = first.find(text);
        out.left.push_back(it == first.end() ? kNoGroup : it->second);
        out.left_misses = out.left_misses || it == first.end();
    }
    return out;
}

}  // namespace

namespace {

// NOLINTNEXTLINE(readability-function-size)
auto join_table_kernel(const Table& left, const Table& right, ir::JoinKind kind,
                       const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                       const ScalarRegistry* scalars, PredicateMaskEvaluator mask_evaluator,
                       const ir::JoinSuffixPolicy& suffix,
                       const std::vector<ir::OrderKey>& pending_order, ir::NullMatch null_match,
                       const ir::JoinExpect& expect, ir::MatchSelection take,
                       const ExecutionContext* exec, AsofOptions asof, AsofRowOrder right_order,
                       AsofRowOrder left_order) -> std::expected<Table, std::string>;

}  // namespace

// Every whole-table join goes through here, so poison is carried (or a
// poisoned key collected) whichever route reached it; the kernel below never
// sees poison.
auto join_table_impl(const Table& left, const Table& right, ir::JoinKind kind,
                     const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                     const ScalarRegistry* scalars, PredicateMaskEvaluator mask_evaluator,
                     const ir::JoinSuffixPolicy& suffix,
                     const std::vector<ir::OrderKey>& pending_order, ir::NullMatch null_match,
                     const ir::JoinExpect& expect, ir::MatchSelection take,
                     const ExecutionContext* exec, AsofOptions asof, AsofRowOrder right_order,
                     AsofRowOrder left_order) -> std::expected<Table, std::string> {
    const bool expand_keys = ir::join_expands_poisoned_keys(kind, predicate != nullptr, keys.size(),
                                                            null_match, expect, take, suffix);
    return join_carrying_poison(left, right, kind, keys, predicate, suffix, expand_keys,
                                [&](const Table& l, const Table& r) {
                                    return join_table_kernel(l, r, kind, keys, predicate, scalars,
                                                             mask_evaluator, suffix, pending_order,
                                                             null_match, expect, take, exec, asof,
                                                             right_order, left_order);
                                });
}

namespace {

// NOLINTNEXTLINE(readability-function-size)
auto join_table_kernel(const Table& left, const Table& right, ir::JoinKind kind,
                       const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                       const ScalarRegistry* scalars, PredicateMaskEvaluator mask_evaluator,
                       const ir::JoinSuffixPolicy& suffix,
                       const std::vector<ir::OrderKey>& pending_order, ir::NullMatch null_match,
                       const ir::JoinExpect& expect, ir::MatchSelection take,
                       const ExecutionContext* exec, AsofOptions asof, AsofRowOrder right_order,
                       AsofRowOrder left_order) -> std::expected<Table, std::string> {
    if (predicate == nullptr && kind != ir::JoinKind::Cross && keys.empty()) {
        return std::unexpected("join requires at least one key");
    }

    if (asof.all_ties && (kind != ir::JoinKind::Asof || take != ir::MatchSelection::All)) {
        return std::unexpected("'ties all' requires an asof join without match selection");
    }

    // Asof preconditions run before per-key column validation: a typical
    // "forgot as_timeframe" mistake produces a Timestamp-vs-Int mismatch on
    // the time key, but the actionable diagnosis is "promote the other side",
    // not "your types don't match".
    std::optional<std::size_t> asof_time_key_pos;
    if (kind == ir::JoinKind::Asof) {
        if (!left.time_index().has_value() || !right.time_index().has_value()) {
            return std::unexpected(asof_not_timeframe_error(left, right));
        }
        const std::string& left_time_key = *left.time_index();
        const std::string& right_time_key = *right.time_index();
        for (std::size_t i = 0; i < keys.size(); ++i) {
            if (keys[i].left == left_time_key && keys[i].right == right_time_key) {
                asof_time_key_pos = i;
                break;
            }
        }
        if (!asof_time_key_pos.has_value()) {
            std::string suggested;
            if (keys.empty()) {
                suggested = left_time_key == right_time_key
                                ? left_time_key
                                : left_time_key + " = " + right_time_key;
            } else {
                suggested = "{" + (left_time_key == right_time_key
                                       ? left_time_key
                                       : left_time_key + " = " + right_time_key);
                for (const auto& k : keys) {
                    suggested.append(", ");
                    suggested.append(format_key(k));
                }
                suggested.push_back('}');
            }
            return std::unexpected(
                "asof join: the 'on' keys must include the time index '" + left_time_key +
                "' (left) and '" + right_time_key + "' (right)\n  got:  on " + format_keys(keys) +
                "\n  hint: did you mean `... asof join ... on " + suggested + "`?");
        }
    }

    std::vector<const ColumnValue*> left_keys;
    std::vector<const ColumnValue*> right_keys;
    left_keys.reserve(keys.size());
    right_keys.reserve(keys.size());
    for (const auto& key : keys) {
        const auto* left_col = left.find(key.left);
        if (left_col == nullptr) {
            return std::unexpected("join key not found in left: " + key.left +
                                   " (available: " + format_columns(left) + ")");
        }
        const auto* right_col = right.find(key.right);
        if (right_col == nullptr) {
            return std::unexpected("join key not found in right: " + key.right +
                                   " (available: " + format_columns(right) + ")");
        }
        if (column_kind(*left_col) != column_kind(*right_col)) {
            // Same wording as the static `ir::check_joins` diagnostic: this is
            // the same failure, reached only when a schema was not known ahead
            // of execution.
            return std::unexpected("join key type mismatch: left '" + key.left + "' is " +
                                   format_expr_type(column_kind(*left_col)) + " but right '" +
                                   key.right + "' is " + format_expr_type(column_kind(*right_col)));
        }
        if (auto mismatch =
                decimal_key_scale_mismatch(*left_col, *right_col, key.left, key.right)) {
            return std::unexpected(*mismatch);
        }
        left_keys.push_back(left_col);
        right_keys.push_back(right_col);
    }

    // A null key matches nothing — not even another null (SQL: `NULL = NULL` is
    // not true; Polars' join_nulls=False). This is deliberately unlike group-by,
    // where nulls DO group together.
    //
    // Enforcing it takes both halves: a null-keyed row is never inserted into the
    // hash index, and a null-keyed probe row is never looked up. The second half
    // is not redundant — a null cell's payload is unspecified (whatever the
    // reader or producing operator left there), so a null probe key could
    // otherwise hit any genuine key on the other side.
    std::vector<const ValidityBitmap*> left_key_validity;
    std::vector<const ValidityBitmap*> right_key_validity;
    bool has_null_keys = false;
    for (const auto& key : keys) {
        const auto* left_entry = left.find_entry(key.left);
        const auto* right_entry = right.find_entry(key.right);
        const auto* lv = left_entry != nullptr && left_entry->validity.has_value()
                             ? &*left_entry->validity
                             : nullptr;
        const auto* rv = right_entry != nullptr && right_entry->validity.has_value()
                             ? &*right_entry->validity
                             : nullptr;
        left_key_validity.push_back(lv);
        right_key_validity.push_back(rv);
        has_null_keys = has_null_keys || lv != nullptr || rv != nullptr;
    }
    const auto row_key_is_null = [](const std::vector<const ValidityBitmap*>& validity,
                                    std::size_t row) {
        return std::ranges::any_of(
            validity, [&row](const auto* bitmap) { return bitmap != nullptr && !(*bitmap)[row]; });
    };
    // Under `Never` a null-keyed row is kept out of the index and never looked
    // up -- the pair of half-measures that makes it match nothing. Under
    // `Equal` it takes part like any other key, and the null-aware hashing and
    // equality below pair it with the nulls on the other side and nothing else.
    const bool skip_null_keys = null_match == ir::NullMatch::Never;

    const std::size_t n_left = left.rows();
    const std::size_t n_right = right.rows();

    const bool preserve_left_rows =
        (kind == ir::JoinKind::Left || kind == ir::JoinKind::Outer || kind == ir::JoinKind::Asof);
    const bool preserve_right_rows = (kind == ir::JoinKind::Right || kind == ir::JoinKind::Outer);
    const bool semi_join = (kind == ir::JoinKind::Semi);
    const bool anti_join = (kind == ir::JoinKind::Anti);

    // The output column list and its collision names come from the shared
    // planner (see ir/join_output.hpp), the same one IR schema inference uses.
    // Resolve the predicate before planning the output. Both an ambiguous
    // predicate name and an output collision can be true of the same join, and
    // the predicate is the more actionable of the two: a suffix clause renames
    // output columns but leaves `on v < v` just as ambiguous, so reporting the
    // collision first would send the reader to the wrong fix.
    std::optional<ir::Expr> resolved_predicate;
    if (predicate != nullptr) {
        auto resolved = resolve_predicate_sides(*predicate, left, right);
        if (!resolved.has_value()) {
            return std::unexpected(std::move(resolved.error()));
        }
        resolved_predicate = std::move(*resolved);
    }

    auto planned = ir::plan_join_output(kind, keys, table_column_names(left),
                                        table_column_names(right), suffix);
    if (!planned.has_value()) {
        return std::unexpected(std::move(planned.error()));
    }
    const std::vector<ir::JoinOutputColumn>& plan = *planned;

    Table output;
    output.columns.reserve(plan.size());

    struct RightOut {
        const ColumnEntry* entry = nullptr;  ///< source column, with its validity
        std::size_t out_index = 0;
    };
    std::vector<RightOut> right_out;
    right_out.reserve(plan.size() - left.columns.size());
    for (const auto& column : plan) {
        const Table& source = column.side == ir::JoinOutputSide::Left ? left : right;
        const ColumnValue* src = source.columns[column.source_index].column.get();
        output.add_column(column.name, make_empty_like(*src));
        if (column.side == ir::JoinOutputSide::Right) {
            right_out.push_back(RightOut{.entry = &source.columns[column.source_index],
                                         .out_index = output.columns.size() - 1});
        }
    }

    const bool preserve_left_only =
        preserve_left_rows && !preserve_right_rows && kind != ir::JoinKind::Asof;

    // ── Row order carried over from the left input ────────────────────────
    // A join promises no row order (SPEC.md), and this changes nothing about
    // that. But a path that happens to emit the left rows in their own order
    // still *produces* one, and saying so lets a following `order` skip a sort
    // instead of re-establishing what the rows already satisfy. Which path runs
    // is a build-side decision made from the two row counts, so this is knowable
    // here and nowhere earlier.
    //
    // Duplicate matches for one left row are emitted adjacently, which a
    // non-strict ordering tolerates: (1, 1, 3) is still ascending.
    std::vector<ir::OrderKey> carried_ordering;
    if (left.properties().ordering().has_value()) {
        // The output planner renames a colliding left column and drops every
        // left column from neither semi nor anti, so a claim has to be restated
        // in the output's own names -- or dropped when a key cannot be named.
        robin_hood::unordered_map<std::string, std::string> left_output_name;
        for (const auto& column : plan) {
            if (column.side == ir::JoinOutputSide::Left) {
                left_output_name.emplace(left.columns[column.source_index].name, column.name);
            }
        }
        for (const auto& key : *left.properties().ordering()) {
            const auto it = left_output_name.find(key.name);
            if (it == left_output_name.end()) {
                carried_ordering.clear();
                break;
            }
            carried_ordering.push_back(ir::OrderKey{
                .name = it->second, .ascending = key.ascending, .nulls_first = key.nulls_first});
        }
    }

    auto claim_carried_ordering = [&] {
        if (!carried_ordering.empty()) {
            output.set_properties(output.properties().with_ordering(
                carried_ordering, left.properties().ordering_basis()));
        }
    };

    // ── Build side ────────────────────────────────────────────────────────
    // The default is to index the smaller side, which is right whenever there
    // is nothing else to weigh: the probe side is scanned once either way, and
    // a smaller index is the one that stays in cache.
    //
    // The exception is a pending `order` the left already satisfies. Indexing
    // the right instead scans the left, which emits in left-row order, which
    // that `order` then finds it has nothing to do. Trading a bigger index for
    // a whole sort is worth it -- but only while "bigger" stays modest, since
    // the index is probed once per row of the other side and a large one misses
    // cache on nearly every probe. Beyond the ratio the sort is the cheaper of
    // the two costs and the default wins.
    //
    // Measured with a String key (the expensive sort), as query minus a control
    // without the trailing `order`:
    //
    //     right/left   extra join cost   sort saved   net
    //        1.33         -105 ms          674 ms     -779 ms
    //        4             +51 ms          160 ms     -109 ms
    //        8             +65 ms           67 ms       -2 ms
    //       16             +80 ms           33 ms      +47 ms
    //
    // Break-even is near 8; the guard sits at 4 because an integer key reaches
    // the pre-sorted data check, saves far less, and moves break-even down.
    //
    // Semi and anti joins are excluded because they emit in left-row order
    // whichever side is indexed (see `build_indices_from_right_scan`), so there
    // is no trade to make -- forcing the side would pay the cost for nothing.
    constexpr std::size_t kMaxOrderPreservingBuildRatio = 4;
    const bool order_preserving_pays =
        !pending_order.empty() && !carried_ordering.empty() && !semi_join && !anti_join &&
        TableProperties::sorted_by(carried_ordering).satisfies(pending_order) &&
        n_right <= kMaxOrderPreservingBuildRatio * n_left;
    // True means "index the left, scan the right", which does NOT preserve the
    // left's order. Hence the negation: preserving it means indexing the right.
    const bool build_left = n_left < n_right && !order_preserving_pays;

    // ── `expect L:R` ──────────────────────────────────────────────────────
    // Checked against the pairs actually emitted, which is what makes one
    // check serve every join kind and every path through this function: a
    // violation is a row index appearing twice in the emitted array, whatever
    // produced it.
    //
    // Nothing is checked when the clause is absent, so a join that does not
    // declare a shape pays nothing.
    std::string expect_error;
    // Index arrays of `total` entries; null means the identity (each row of
    // that side once, in order).
    auto check_expect = [&](const std::size_t* left_idx, const std::size_t* right_idx,
                            std::size_t total) {
        const auto first_repeat = [&](const std::size_t* idx,
                                      std::size_t side_rows) -> std::optional<std::size_t> {
            if (idx == nullptr) {
                return std::nullopt;  // identity: each row of that side appears once
            }
            std::vector<std::uint8_t> seen(side_rows, 0U);
            for (std::size_t i = 0; i < total; ++i) {
                const std::size_t row = idx[i];
                if (row == kNull) {
                    continue;  // an unmatched row matched nothing, so it repeats nothing
                }
                if (seen[row] != 0U) {
                    return row;
                }
                seen[row] = 1U;
            }
            return std::nullopt;
        };
        if (expect.right_at_most_one()) {
            if (auto row = first_repeat(left_idx, n_left)) {
                expect_error = "join declared `expect " + format_expect(expect) +
                               "`, but left row " + std::to_string(*row) +
                               " matches more than one row on the right";
                return;
            }
        }
        if (expect.left_at_most_one()) {
            if (auto row = first_repeat(right_idx, n_right)) {
                expect_error = "join declared `expect " + format_expect(expect) +
                               "`, but right row " + std::to_string(*row) +
                               " matches more than one row on the left";
            }
        }
    };

    // ── `take first` / `last` / `any` ─────────────────────────────────────
    // Collapse a left row's matches to one. `first` and `last` are meaningful
    // only against a stated order, so they read the RIGHT value's own ordering
    // claim -- which describes its physical row layout, so "first in that
    // order" is its lowest row index and "last" its highest. A right value
    // carrying no claim is an error rather than a silent pick.
    //
    // `any` needs no claim: the caller has said the choice does not matter.
    // Taking the lowest index makes it stable for the same input rows, so a
    // golden test still works -- an implementation property, not a promise.
    // Either check may have failed by the time a path returns; both are raised
    // through here so no exit forgets one.
    std::string take_error;
    if ((take == ir::MatchSelection::First || take == ir::MatchSelection::Last) &&
        (!right.ordering().has_value() || right.ordering()->empty())) {
        take_error = "`take " + std::string(take == ir::MatchSelection::First ? "first" : "last") +
                     "` needs the right input to state an order, and this one carries none; add "
                     "`order` to it, or use `take any` if the choice does not matter";
    } else if ((take == ir::MatchSelection::First || take == ir::MatchSelection::Last) &&
               right.properties().ordering_basis() != OrderingBasis::Stated) {
        const bool from_source = right.properties().ordering_basis() == OrderingBasis::Source;
        take_error = "`take " + std::string(take == ir::MatchSelection::First ? "first" : "last") +
                     "` needs the right input to state an order, and " +
                     (from_source ? "only the file it was read from says that it has one; add "
                                    "`order` to the input"
                                  : "a later key of the one it was sorted by has been dropped or "
                                    "overwritten; keep that column, add `order` to the input "
                                    "again") +
                     ", or use `take any` if the choice does not matter";
    }

    const auto keep_lowest_index =
        take == ir::MatchSelection::First || take == ir::MatchSelection::Any;

    struct MutableJoinIndices {
        std::vector<std::size_t>* left;
        std::vector<std::size_t>* right;
    };

    /// Rewrite the emitted pairs so each left row keeps one match. Rows with no
    /// match (an outer join's padding) are left alone: there is nothing to
    /// choose between. A preserved right row that loses all its matches to
    /// other left rows is padded, since a right or outer join keeps every
    /// right row.
    auto apply_take = [&](MutableJoinIndices indices) {
        auto& left_idx = *indices.left;
        auto& right_idx = *indices.right;
        const std::size_t total = left_idx.size();
        std::vector<std::size_t> chosen(n_left, kNull);
        bool any_choice = false;
        for (std::size_t i = 0; i < total; ++i) {
            const std::size_t l = left_idx[i];
            const std::size_t r = right_idx[i];
            if (l == kNull || r == kNull) {
                continue;
            }
            std::size_t& best = chosen[l];
            if (best == kNull) {
                best = r;
                continue;
            }
            any_choice = true;
            best = keep_lowest_index ? std::min(best, r) : std::max(best, r);
        }
        if (!any_choice) {
            return;  // nothing had a second match
        }
        std::vector<std::uint8_t> emitted(n_left, 0U);
        std::vector<std::uint8_t> right_kept;
        if (preserve_right_rows) {
            right_kept.assign(n_right, 0U);
        }
        std::vector<std::size_t> out_left;
        std::vector<std::size_t> out_right;
        out_left.reserve(total);
        out_right.reserve(total);
        for (std::size_t i = 0; i < total; ++i) {
            const std::size_t l = left_idx[i];
            const std::size_t r = right_idx[i];
            if (l != kNull && r != kNull) {
                if (r != chosen[l] || emitted[l] != 0U) {
                    continue;
                }
                emitted[l] = 1U;
            }
            out_left.push_back(l);
            out_right.push_back(r);
            if (preserve_right_rows && r != kNull) {
                right_kept[r] = 1U;
            }
        }
        // `take` picks pairs; it does not decide which rows a right or outer
        // join preserves. A right row whose every match went to some other
        // left row now has no pair, so it is emitted as the unmatched row it
        // has become, exactly as if it had never matched.
        if (preserve_right_rows) {
            for (std::size_t r = 0; r < n_right; ++r) {
                if (right_kept[r] != 0U) {
                    continue;
                }
                out_left.push_back(kNull);
                out_right.push_back(r);
            }
        }
        left_idx = std::move(out_left);
        right_idx = std::move(out_right);
    };

    auto join_failure = [&](Table& out) -> std::expected<Table, std::string> {
        if (!take_error.empty()) {
            return std::unexpected(take_error);
        }
        if (!expect_error.empty()) {
            return std::unexpected(expect_error);
        }
        return std::move(out);
    };

    // Prove the claim from the emitted index array rather than from which path
    // produced it. The paths are many and change for performance reasons; the
    // indices are what actually determine the row order.
    auto claim_if_left_ordered = [&](const std::vector<std::size_t>& left_idx) {
        if (carried_ordering.empty()) {
            return;
        }
        for (std::size_t i = 0; i < left_idx.size(); ++i) {
            // kNull is an unmatched right row, whose left columns are null: the
            // left's ordering says nothing about where such a row belongs.
            if (left_idx[i] == kNull || (i > 0 && left_idx[i] < left_idx[i - 1])) {
                return;
            }
        }
        claim_carried_ordering();
    };

    // Run one batch of gather jobs and land the results on the output. Every
    // assembly path funnels through here, so they all get the single fan-out
    // rather than one per column.
    auto run_gather_jobs = [&](const std::vector<GatherJob>& jobs, std::size_t rows) {
        if (jobs.empty()) {
            return;
        }
        auto gathered = gather_entries(jobs, rows, exec);
        for (std::size_t j = 0; j < jobs.size(); ++j) {
            output.replace_column(jobs[j].out_index, std::move(gathered[j].first),
                                  std::move(gathered[j].second));
        }
    };

    // `right_idx` is a contiguous array of one entry per left row.
    auto materialize_left_identity = [&](const auto& right_idx) {
        // The output's left half is the left input unchanged, so it shares the
        // input's columns rather than copying them.
        for (std::size_t c = 0; c < left.columns.size(); ++c) {
            output.columns[c].column = left.columns[c].column;
            output.columns[c].validity = left.columns[c].validity;
        }

        const bool right_sentinel = index_has_sentinel(right_idx.data(), right_idx.size());
        std::vector<GatherJob> jobs;
        jobs.reserve(right_out.size());
        for (const auto& item : right_out) {
            jobs.push_back({.entry = item.entry,
                            .idx = right_idx.data(),
                            .out_index = item.out_index,
                            .has_sentinel = right_sentinel});
        }
        run_gather_jobs(jobs, right_idx.size());

        normalize_time_index(output);
        // Every left row, once, in its own order: the strongest form of the
        // claim, and it needs no index array to prove it.
        claim_carried_ordering();
        check_expect(nullptr, right_idx.data(), right_idx.size());
    };

    // A left join whose right keys are unique keeps every left row once, in
    // order, so only each row's right match varies. Rows are independent: probe
    // them in ranges, into an array every range writes in full.
    // `match_of(l)` is the matching right row, or kNull.
    auto probe_left_identity = [&](const auto& match_of) {
        ::ibex::detail::NoInitVector<std::size_t> ri(n_left);
        for_row_ranges(exec, n_left, [&](std::size_t begin, std::size_t end) {
            for (std::size_t l = begin; l < end; ++l) {
                ri[l] = match_of(l);
            }
        });
        materialize_left_identity(ri);
    };

    // ── Materialize output columns from index arrays ─────────────────────
    // left_idx[i]  = left  row for output row i, or kNull for default.
    // right_idx[i] = right row for output row i, or kNull for default.
    // Folded keys use right_idx wherever left_idx is null; a third index
    // array would only duplicate that same right row at those positions.
    auto materialize = [&](const std::vector<std::size_t>& in_left_idx,
                           const std::vector<std::size_t>& in_right_idx) {
        // `expect` describes how the inputs actually match, so it is checked
        // against the pairs BEFORE `take` drops any of them -- otherwise
        // `take first` would satisfy every `expect n:1` by construction and the
        // declaration would assert nothing.
        check_expect(in_left_idx.data(), in_right_idx.data(), in_left_idx.size());

        std::vector<std::size_t> taken_left;
        std::vector<std::size_t> taken_right;
        const std::vector<std::size_t>* left_idx_p = &in_left_idx;
        const std::vector<std::size_t>* right_idx_p = &in_right_idx;
        if (take != ir::MatchSelection::All && take_error.empty()) {
            taken_left = in_left_idx;
            taken_right = in_right_idx;
            apply_take(MutableJoinIndices{.left = &taken_left, .right = &taken_right});
            left_idx_p = &taken_left;
            right_idx_p = &taken_right;
        }
        const std::vector<std::size_t>& left_idx = *left_idx_p;
        const std::vector<std::size_t>& right_idx = *right_idx_p;

        const std::size_t total = left_idx.size();

        // ── Left columns ──
        // Check whether any left rows are null (outer/right join unmatched).
        const bool has_left_nulls = index_has_sentinel(left_idx.data(), total);

        if (!has_left_nulls) {
            std::vector<GatherJob> jobs;
            jobs.reserve(left.columns.size());
            for (std::size_t c = 0; c < left.columns.size(); ++c) {
                jobs.push_back({.entry = &left.columns[c],
                                .idx = left_idx.data(),
                                .out_index = c,
                                .has_sentinel = false});
            }
            run_gather_jobs(jobs, total);
        } else {
            // The plan's left columns are its first `left.columns.size()`
            // entries, in input order, so `plan[c]` describes `left.columns[c]`.
            std::vector<GatherJob> plain_jobs;
            plain_jobs.reserve(left.columns.size());
            for (std::size_t c = 0; c < left.columns.size(); ++c) {
                // A folded key is the one output column two inputs feed, so it
                // is the only one an unmatched right row can fill. The planner
                // recorded which right column that is; recovering it from the
                // key list here would restate folding rules it owns.
                const auto peer = plan[c].folded_peer_index;
                if (peer.has_value()) {
                    const ColumnEntry& right_key = right.columns[*peer];
                    ColumnValue out_col = make_empty_like(*left.columns[c].column);
                    if (!left.columns[c].validity.has_value() && !right_key.validity.has_value()) {
                        const bool filled = std::visit(
                            [&](auto& values) {
                                using Col = std::decay_t<decltype(values)>;
                                if constexpr (requires(Col& column) {
                                                  column.resize_for_overwrite(std::size_t{});
                                                  column.data();
                                              }) {
                                    const auto* lc = std::get_if<Col>(left.columns[c].column.get());
                                    const auto* rc = std::get_if<Col>(right_key.column.get());
                                    if (rc == nullptr) {
                                        return false;
                                    }
                                    // Dispatch once per column and write disjoint ranges,
                                    // rather than visiting and appending for every row.
                                    values.resize_for_overwrite(total);
                                    auto* dst = values.data();
                                    using V = Col::value_type;
                                    with_physical_values(*lc, [&](const auto* ld) {
                                        with_physical_values(*rc, [&](const auto* rd) {
                                            for_row_ranges(
                                                exec, total,
                                                [&](std::size_t begin, std::size_t end) {
                                                    for (std::size_t i = begin; i < end; ++i) {
                                                        dst[i] =
                                                            left_idx[i] == kNull
                                                                ? static_cast<V>(rd[right_idx[i]])
                                                                : static_cast<V>(ld[left_idx[i]]);
                                                    }
                                                });
                                        });
                                    });
                                    return true;
                                }
                                return false;
                            },
                            out_col);
                        if (filled) {
                            output.replace_column(c, std::move(out_col), std::nullopt);
                            continue;
                        }
                    }
                    auto folded_text =
                        fold_text_key(left.columns[c], right_key, left_idx, right_idx);
                    if (folded_text.has_value()) {
                        out_col = std::move(*folded_text);
                    } else {
                        std::visit([total](auto& cc) { cc.reserve(total); }, out_col);
                    }
                    // A key can be null in a row this join emitted: an
                    // unmatched row keeps its own null key under `nulls never`,
                    // and under `nulls equal` a null key even matches. Copying
                    // the value alone would land the type's default here -- an
                    // empty string, a zero -- so the source row's validity has
                    // to come across with it.
                    std::optional<ValidityBitmap> out_validity;
                    const auto carry_null = [&](std::size_t row) {
                        if (!out_validity.has_value()) {
                            out_validity = ValidityBitmap(total, true);
                        }
                        out_validity->set(row, false);
                    };
                    for (std::size_t i = 0; i < total; ++i) {
                        const bool from_left = left_idx[i] != kNull;
                        const ColumnEntry& source = from_left ? left.columns[c] : right_key;
                        const std::size_t row = from_left ? left_idx[i] : right_idx[i];
                        if (!folded_text.has_value()) {
                            append_value(out_col, *source.column, row);
                        }
                        if (source.validity.has_value() && !(*source.validity)[row]) {
                            carry_null(i);
                        }
                    }
                    output.replace_column(c, std::move(out_col), std::move(out_validity));
                } else {
                    // Collected rather than gathered here, so the plain columns
                    // still share one fan-out. A folded key is built per row
                    // just above and is not one of them.
                    plain_jobs.push_back({.entry = &left.columns[c],
                                          .idx = left_idx.data(),
                                          .out_index = c,
                                          .has_sentinel = true});
                }
            }
            run_gather_jobs(plain_jobs, total);
        }

        // ── Right columns ──
        if (right_out.empty()) {
            // semi/anti — no right columns to emit.
        } else {
            // Scanned once for the whole side rather than once per column:
            // every right column reads the same index array, so the answer
            // cannot differ between them. (This was already computed here and
            // then dropped on the floor, while `gather_column_with_nulls`
            // rescanned inside every column's gather.)
            const bool has_right_nulls = index_has_sentinel(right_idx.data(), total);

            std::vector<GatherJob> jobs;
            jobs.reserve(right_out.size());
            for (const auto& item : right_out) {
                jobs.push_back({.entry = item.entry,
                                .idx = right_idx.data(),
                                .out_index = item.out_index,
                                .has_sentinel = has_right_nulls});
            }
            run_gather_jobs(jobs, total);
        }

        normalize_time_index(output);
        claim_if_left_ordered(left_idx);
    };

    // ── Cross join ───────────────────────────────────────────────────────
    if (kind == ir::JoinKind::Cross) {
        const std::size_t total = n_left * n_right;
        std::vector<std::size_t> li(total);
        std::vector<std::size_t> ri(total);
        std::size_t pos = 0;
        for (std::size_t l = 0; l < n_left; ++l) {
            for (std::size_t r = 0; r < n_right; ++r) {
                li[pos] = l;
                ri[pos] = r;
                ++pos;
            }
        }
        materialize(li, ri);
        return join_failure(output);
    }

    // ── Predicate (nested-loop) join ─────────────────────────────────────
    if (predicate != nullptr) {
        if (mask_evaluator == nullptr) {
            return std::unexpected("join predicate evaluation callback is not available");
        }

        // The predicate is evaluated over a batch table holding one left row
        // broadcast against every right row. Right columns go in under an
        // internal name no identifier can spell, so a right column can never
        // capture a reference meant for the left one; the predicate's column
        // references are rewritten to match, once, before the row loop.
        struct NLJRightCol {
            const ColumnEntry* entry = nullptr;
            std::string batch_name;
        };
        std::vector<NLJRightCol> nlj_right;
        nlj_right.reserve(right.columns.size());
        for (const auto& entry : right.columns) {
            nlj_right.push_back({.entry = &entry, .batch_name = nlj_right_batch_name(entry.name)});
        }

        // Resolved once, above, so its diagnostics precede the output plan's.
        const ir::Expr& batch_predicate = *resolved_predicate;

        std::vector<std::size_t> left_idx;
        std::vector<std::size_t> right_idx;
        std::vector<std::uint8_t> right_matched_pred;
        if (preserve_right_rows) {
            right_matched_pred.assign(n_right, 0U);
        }

        for (std::size_t l = 0; l < n_left; ++l) {
            Table batch;
            batch.columns.reserve(left.columns.size() + nlj_right.size());

            for (const auto& column : left.columns) {
                auto col = make_empty_like(*column.column);
                for (std::size_t j = 0; j < n_right; ++j) {
                    append_value(col, *column.column, l);
                }
                // The predicate reads the *inputs* (SPEC.md Section 5.6), so
                // the batch carries the left column's own name. Using the
                // output name here was invisible until a suffix clause made
                // the two differ, and then `left(v)` could not find `v`.
                batch.add_column(column.name, std::move(col));
                // Broadcast validity along with the value. A null's stored
                // payload must not become a real value in the predicate.
                if (is_null(column, l)) {
                    batch.columns.back().validity =
                        Nullness::rebuilt_from(column.validity, ValidityBitmap(n_right, false));
                }
            }
            for (const auto& item : nlj_right) {
                batch.add_column_from(item.batch_name, *item.entry);
            }

            auto mask_res =
                mask_evaluator(batch_predicate, batch, scalars, RowRange::whole(n_right));
            if (!mask_res) {
                return std::unexpected(mask_res.error());
            }

            bool left_had_match = false;
            for (std::size_t j = 0; j < n_right; ++j) {
                const bool match =
                    mask_res->value[j] != 0 && (!mask_res->valid || (*mask_res->valid)[j] != 0);
                if (!match) {
                    continue;
                }
                left_had_match = true;
                if (semi_join) {
                    left_idx.push_back(l);
                    right_idx.push_back(kNull);  // semi: no right columns
                    break;
                }
                if (anti_join) {
                    break;
                }
                left_idx.push_back(l);
                right_idx.push_back(j);
                if (preserve_right_rows) {
                    right_matched_pred[j] = 1U;
                }
            }

            if ((!left_had_match) && (anti_join || preserve_left_rows)) {
                left_idx.push_back(l);
                right_idx.push_back(kNull);
            }
        }

        if (preserve_right_rows) {
            for (std::size_t r = 0; r < n_right; ++r) {
                if (right_matched_pred[r] == 0U) {
                    left_idx.push_back(kNull);
                    right_idx.push_back(r);
                }
            }
        }

        materialize(left_idx, right_idx);
        return join_failure(output);
    }

    // ── Parallel probe-scan fan-out ──────────────────────────────────────
    // The probe scan is the largest serial block left in this function: on
    // PDS-H (SF-2, 8 cores) it is 120ms of q13's left join, 33ms of q05, 21ms
    // of q09 and 18ms of q20 — the joins that never reach
    // `ChunkedInnerJoinOperator`, which is where W1's parallel probe lives.
    // Those are exactly the shapes the chunked operator excludes: a LEFT join
    // (q13) and multi-key joins (q05/q09/q20).
    //
    // Same contract as `probe_ranges_parallel` there, for the same reason:
    // ranges are contiguous and their parts concatenate in range order, and
    // each range appends in row order, so the result is byte-identical to the
    // serial loop however the workers interleave. The build index is complete
    // and read-only by now — `RowKeyIndex::find` is const and the fast paths
    // probe a `robin_hood` map they no longer write — so no locking is needed.
    const auto probe_workers = [&](std::size_t n) -> std::size_t {
        // Below this the fan-out and the concatenation cost more than the
        // probes they spread; the same threshold the chunked probe uses.
        if (exec == nullptr || !exec->can_fan_out() || !exec->parallel_join_probe ||
            on_worker_pool_thread() || n < exec->join_thresholds().probe_min_rows) {
            return 0;
        }
        const auto& pool = process_worker_pool();
        const std::size_t budget = exec->compute_budget();
        const std::size_t workers = std::min({budget, pool.size(), std::size_t{64}});
        return workers < 2 ? 0 : workers;
    };

    // Run `body(begin, end, out_li, out_ri)` over contiguous ranges of [0, n)
    // and append the parts to `li`/`ri` in range order. Returns false when the
    // shape does not qualify and the caller should run `body(0, n, li, ri)`.
    //
    // Per-worker output rather than count-then-fill: counting first would probe
    // the hash table twice per row, and a second cache-missing lookup per probe
    // row costs more than the one concatenating memcpy it would save.
    const auto scan_ranges_parallel = [&](std::size_t n, std::vector<std::size_t>& li,
                                          std::vector<std::size_t>& ri, const auto& body) -> bool {
        const std::size_t workers = probe_workers(n);
        if (workers == 0) {
            return false;
        }
        struct Part {
            std::vector<std::size_t> li;
            std::vector<std::size_t> ri;
        };
        std::vector<Part> parts(workers);
        auto& pool = process_worker_pool();
        const std::size_t grain = (n + workers - 1) / workers;
        {
            auto batch = pool.submit(workers, [&](std::size_t w) {
                const std::size_t begin = w * grain;
                const std::size_t end = std::min(n, begin + grain);
                if (begin >= end) {
                    return;
                }
                // One match per row is the common case; a fan-out join grows
                // past it, which is what a vector is for.
                // Keep frequently updated vector metadata on this worker's
                // stack. Adjacent Part objects can share a cache line; only
                // publish their buffers once, after probing finishes.
                Part local;
                local.li.reserve(end - begin);
                local.ri.reserve(end - begin);
                body(begin, end, local.li, local.ri);
                parts[w] = std::move(local);
            });
            batch.wait();
        }
        std::size_t total = 0;
        for (const auto& part : parts) {
            total += part.li.size();
        }
        li.reserve(li.size() + total);
        ri.reserve(ri.size() + total);
        for (auto& part : parts) {
            li.insert(li.end(), part.li.begin(), part.li.end());
            ri.insert(ri.end(), part.ri.begin(), part.ri.end());
        }
        if (exec->parallel_stats != nullptr) {
            exec->parallel_stats->parallel_probes.fetch_add(1, std::memory_order_relaxed);
        }
        return true;
    };

    // ── Helper: build index arrays from a right-row → left-matches lookup ─
    // Used by the small-left/large-right paths. Probes the index ONCE per
    // right row, in scan order, and emits matches immediately in that same
    // order — the probe side's natural row order (parquet/CSV scan order,
    // or an upstream join's own probe order). An earlier shape reassembled
    // hits grouped by LEFT row instead, which reads as "preserve left
    // order" but SPEC.md §5.6 puts row order outside the join contract on
    // purpose — there is no language-level guarantee here to preserve. Grouping by left row
    // silently permutes the output away from the probe side's scan order,
    // which then hurts cache locality on any DOWNSTREAM join that probes
    // this join's output (measured ~10-15% on a chained TPC-H-style join
    // sequence). Preserving scan order costs nothing extra: this phase
    // already visits right rows in order once.
    auto build_indices_from_right_scan = [&](auto&& left_matches_for_right_row)
        -> std::pair<std::vector<std::size_t>, std::vector<std::size_t>> {
        if (semi_join || anti_join) {
            // Membership join: left-only output. No right columns are
            // emitted, so there's no probe-side order to preserve here —
            // keep the simple left-row-order scan.
            std::vector<std::uint8_t> left_matched(n_left, 0U);
            for (std::size_t r = 0; r < n_right; ++r) {
                for (const std::size_t l : left_matches_for_right_row(r)) {
                    left_matched[l] = 1U;
                }
            }
            std::vector<std::size_t> li;
            li.reserve(n_left);
            for (std::size_t l = 0; l < n_left; ++l) {
                const bool has_match = left_matched[l] != 0U;
                if ((semi_join && has_match) || (anti_join && !has_match)) {
                    li.push_back(l);
                }
            }
            std::vector<std::size_t> ri(li.size(), kNull);
            return std::make_pair(std::move(li), std::move(ri));
        }

        // Preserving join: probe once per right row, in scan order, and
        // emit matches immediately in that same order.
        std::vector<std::size_t> li;
        std::vector<std::size_t> ri;
        li.reserve(n_right);
        ri.reserve(n_right);
        std::vector<std::uint8_t> left_matched_flags;
        if (preserve_left_rows) {
            left_matched_flags.assign(n_left, 0U);
        }
        std::vector<std::uint8_t> right_matched_flags;
        if (preserve_right_rows) {
            right_matched_flags.assign(n_right, 0U);
        }

        // One body for both paths, so the parallel and serial results cannot
        // drift: the parallel one runs it per range, the serial one once.
        //
        // `left_matched_flags` is the only cross-range write — a left row can
        // be matched from any right row — so it goes through an atomic store. The
        // store is relaxed and always the same value, which on every target
        // here is the plain byte store the serial path already did; it is
        // present to make the race well defined, not to order anything.
        // `right_matched_flags[r]` needs none of that: `r` is the range's own.
        const auto scan = [&](std::size_t begin, std::size_t end, std::vector<std::size_t>& out_l,
                              std::vector<std::size_t>& out_r) {
            for (std::size_t r = begin; r < end; ++r) {
                const std::span<const std::size_t> matches = left_matches_for_right_row(r);
                if (matches.empty()) {
                    continue;
                }
                for (const std::size_t l : matches) {
                    out_l.push_back(l);
                    out_r.push_back(r);
                    if (preserve_left_rows) {
                        set_matched_flag(left_matched_flags[l]);
                    }
                }
                if (preserve_right_rows) {
                    right_matched_flags[r] = 1U;
                }
            }
        };
        if (!scan_ranges_parallel(n_right, li, ri, scan)) {
            scan(0, n_right, li, ri);
        }

        if (preserve_left_rows) {
            for (std::size_t l = 0; l < n_left; ++l) {
                if (left_matched_flags[l] == 0U) {
                    li.push_back(l);
                    ri.push_back(kNull);
                }
            }
        }

        if (preserve_right_rows) {
            for (std::size_t r = 0; r < n_right; ++r) {
                if (right_matched_flags[r] == 0U) {
                    li.push_back(kNull);
                    ri.push_back(r);
                }
            }
        }

        return std::make_pair(std::move(li), std::move(ri));
    };

    // ── Helper: build index arrays from a left-row → right-matches lookup ─
    // Used by the large-left/small-right paths. An empty span means "no
    // match".
    auto build_indices_from_left_scan = [&](auto&& right_matches_for_left_row)
        -> std::pair<std::vector<std::size_t>, std::vector<std::size_t>> {
        std::vector<std::size_t> li;
        std::vector<std::size_t> ri;
        li.reserve(n_left);
        ri.reserve(n_left);

        std::vector<std::uint8_t> right_matched_flags;
        if (preserve_right_rows) {
            right_matched_flags.assign(n_right, 0U);
        }

        // As in the right scan: one body, run per range in parallel or once
        // serially. Here the cross-range write is `right_matched_flags` —
        // a right row can be matched from any left row.
        const auto scan = [&](std::size_t begin, std::size_t end, std::vector<std::size_t>& out_l,
                              std::vector<std::size_t>& out_r) {
            for (std::size_t l = begin; l < end; ++l) {
                const std::span<const std::size_t> matches = right_matches_for_left_row(l);
                const bool has_match = !matches.empty();
                if (semi_join) {
                    if (has_match) {
                        out_l.push_back(l);
                        out_r.push_back(kNull);
                    }
                    continue;
                }
                if (anti_join) {
                    if (!has_match) {
                        out_l.push_back(l);
                        out_r.push_back(kNull);
                    }
                    continue;
                }
                if (!has_match) {
                    if (preserve_left_rows) {
                        out_l.push_back(l);
                        out_r.push_back(kNull);
                    }
                    continue;
                }
                for (const std::size_t r : matches) {
                    out_l.push_back(l);
                    out_r.push_back(r);
                    if (preserve_right_rows) {
                        set_matched_flag(right_matched_flags[r]);
                    }
                }
            }
        };
        if (!scan_ranges_parallel(n_left, li, ri, scan)) {
            scan(0, n_left, li, ri);
        }

        if (preserve_right_rows) {
            for (std::size_t r = 0; r < n_right; ++r) {
                if (right_matched_flags[r] == 0U) {
                    li.push_back(kNull);
                    ri.push_back(r);
                }
            }
        }

        return std::make_pair(std::move(li), std::move(ri));
    };

    // ── Single string/categorical key fast path ──────────────────────────
    if (kind != ir::JoinKind::Asof && !has_null_keys && keys.size() == 1 &&
        (std::holds_alternative<Column<std::string>>(*left_keys[0]) ||
         std::holds_alternative<Column<Categorical>>(*left_keys[0]))) {
        // Which side is indexed was decided once, above.
        const ColumnValue& build_col = build_left ? *left_keys[0] : *right_keys[0];
        const std::size_t n_build = build_left ? n_left : n_right;

        robin_hood::unordered_map<std::string_view, std::uint32_t, StringViewHash, std::equal_to<>>
            key_gid;
        key_gid.reserve(n_build);
        std::vector<std::uint32_t> row_gid(n_build);
        std::uint32_t n_groups = 0;
        const auto assign_gids = [&](const auto& col) {
            for (std::size_t i = 0; i < n_build; ++i) {
                auto [it, inserted] = key_gid.try_emplace(col[i], n_groups);
                n_groups += inserted ? 1U : 0U;
                row_gid[i] = it->second;
            }
        };
        if (const auto* bs = std::get_if<Column<std::string>>(&build_col)) {
            assign_gids(*bs);
        } else {
            assign_gids(std::get<Column<Categorical>>(build_col));
        }
        const GroupedRows grouped = group_rows_csr(row_gid, n_groups);

        if (build_left) {
            // Sides may mix String and Categorical (both are ExprType::String).
            const auto* rs = std::get_if<Column<std::string>>(right_keys[0]);
            const auto* rc = std::get_if<Column<Categorical>>(right_keys[0]);
            auto lookup = [&](std::size_t r) -> std::span<const std::size_t> {
                const std::string_view sv = rs != nullptr ? (*rs)[r] : (*rc)[r];
                const auto it = key_gid.find(sv);
                return it == key_gid.end() ? std::span<const std::size_t>{}
                                           : grouped.matches(it->second);
            };
            auto [li, ri] = build_indices_from_right_scan(lookup);
            materialize(li, ri);
            return join_failure(output);
        }

        if (const auto* lc = std::get_if<Column<Categorical>>(left_keys[0])) {
            // Resolve each left dictionary code to a build-side gid once, then
            // probe by code — no per-row hashing at all.
            const auto& dict = *lc->dictionary_ptr();
            std::vector<std::uint32_t> code_gid(dict.size(), kNoGroup);
            for (std::size_t code = 0; code < dict.size(); ++code) {
                const auto it = key_gid.find(std::string_view{dict[code]});
                if (it != key_gid.end()) {
                    code_gid[code] = it->second;
                }
            }
            const auto* codes = lc->codes_data();
            if (preserve_left_only && grouped.unique()) {
                probe_left_identity([&](std::size_t l) {
                    const std::uint32_t gid = code_gid[static_cast<std::size_t>(codes[l])];
                    return gid == kNoGroup ? kNull : grouped.rows[grouped.offsets[gid]];
                });
                return join_failure(output);
            }
            auto lookup = [&](std::size_t l) -> std::span<const std::size_t> {
                const std::uint32_t gid = code_gid[static_cast<std::size_t>(codes[l])];
                return gid == kNoGroup ? std::span<const std::size_t>{} : grouped.matches(gid);
            };
            auto [li, ri] = build_indices_from_left_scan(lookup);
            materialize(li, ri);
        } else {
            const auto& ls = std::get<Column<std::string>>(*left_keys[0]);
            if (preserve_left_only && grouped.unique()) {
                probe_left_identity([&](std::size_t l) {
                    const auto it = key_gid.find(ls[l]);
                    return it == key_gid.end() ? kNull : grouped.rows[grouped.offsets[it->second]];
                });
                return join_failure(output);
            }
            auto lookup = [&](std::size_t l) -> std::span<const std::size_t> {
                const auto it = key_gid.find(ls[l]);
                return it == key_gid.end() ? std::span<const std::size_t>{}
                                           : grouped.matches(it->second);
            };
            auto [li, ri] = build_indices_from_left_scan(lookup);
            materialize(li, ri);
        }
        return join_failure(output);
    }

    // ── Single int64 key fast path ───────────────────────────────────────
    if (kind != ir::JoinKind::Asof && !has_null_keys && keys.size() == 1 &&
        std::holds_alternative<Column<std::int64_t>>(*left_keys[0])) {
        const auto& left_ints = std::get<Column<std::int64_t>>(*left_keys[0]);
        const auto& right_ints = std::get<Column<std::int64_t>>(*right_keys[0]);
        // Which side is indexed was decided once, above; the other is probed.
        const auto& probe_ints = build_left ? right_ints : left_ints;
        const std::size_t n_build = build_left ? n_left : n_right;

        // Raw build keys, resolved once: through IntegerView every read tested
        // the width (left join +9% at one core). A compact build key is
        // widened into its scratch; the probe side is read at its own width
        // below, so a compact probe key is never widened.
        ::ibex::detail::NoInitVector<std::int64_t> build_widened;
        const std::int64_t* const build_data =
            contiguous_values(build_left ? left_ints : right_ints, build_widened);

        robin_hood::unordered_map<std::int64_t, std::uint32_t> key_gid;
        key_gid.reserve(n_build);
        std::vector<std::uint32_t> row_gid(n_build);
        std::uint32_t n_groups = 0;
        for (std::size_t i = 0; i < n_build; ++i) {
            auto [it, inserted] = key_gid.try_emplace(build_data[i], n_groups);
            n_groups += inserted ? 1U : 0U;
            row_gid[i] = it->second;
        }

        // A direct-address gid table when the build keys fill enough of their
        // range: a probe row is then a bounds check and one load instead of a
        // hash. h2o's left join (10M rows onto 1e4 keys `id2` = 1..1e4) spent
        // 60% of its 54 ms in the map probe. At most four slots per key, so
        // the table stays about the size of the map it shadows.
        std::vector<std::uint32_t> dense_gid;
        std::int64_t dense_lo = 0;
        if (n_groups > 0) {
            std::int64_t lo = std::numeric_limits<std::int64_t>::max();
            std::int64_t hi = std::numeric_limits<std::int64_t>::min();
            for (const auto& entry : key_gid) {
                lo = std::min(lo, entry.first);
                hi = std::max(hi, entry.first);
            }
            const std::uint64_t span =
                static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo);
            if (span < (std::uint64_t{1} << 27) && span < (std::uint64_t{4} * n_groups) + 1024) {
                dense_gid.assign(static_cast<std::size_t>(span) + 1, kNoGroup);
                dense_lo = lo;
                for (const auto& entry : key_gid) {
                    dense_gid[static_cast<std::size_t>(static_cast<std::uint64_t>(entry.first) -
                                                       static_cast<std::uint64_t>(lo))] =
                        entry.second;
                }
            }
        }

        // `probe_gid(row)` is the probe side's row's build gid, or kNoGroup.
        const auto run_probe = [&](const auto& probe_gid) -> std::expected<Table, std::string> {
            if (kind == ir::JoinKind::Outer && !build_left && n_groups == n_build) {
                // Unique right keys give exactly one output slot per left row.
                // In insertion order the gid is already the right row number:
                // no CSR indirection, growing worker vectors, or merge is needed.
                std::vector<std::size_t> li;
                std::vector<std::size_t> ri;
                li.reserve(n_left + n_right);
                ri.reserve(n_left + n_right);
                li.resize(n_left);
                ri.resize(n_left);
                const auto scan = [&](std::size_t begin, std::size_t end) {
                    for (std::size_t l = begin; l < end; ++l) {
                        const std::uint32_t gid = probe_gid(l);
                        li[l] = l;
                        ri[l] = gid == kNoGroup ? kNull : std::size_t{gid};
                    }
                };
                const std::size_t workers = probe_workers(n_left);
                if (workers == 0) {
                    scan(0, n_left);
                } else {
                    auto& pool = process_worker_pool();
                    const std::size_t grain = (n_left + workers - 1) / workers;
                    auto batch = pool.submit(workers, [&](std::size_t w) {
                        const std::size_t begin = w * grain;
                        scan(begin, std::min(n_left, begin + grain));
                    });
                    batch.wait();
                    if (exec->parallel_stats != nullptr) {
                        exec->parallel_stats->parallel_probes.fetch_add(1,
                                                                        std::memory_order_relaxed);
                    }
                }
                // Mark from the completed row indices rather than having all
                // workers contend on the same right-side match bitmap.
                std::vector<std::uint8_t> matched(n_right, 0U);
                for (const std::size_t r : ri) {
                    if (r != kNull) {
                        matched[r] = 1U;
                    }
                }
                for (std::size_t r = 0; r < n_right; ++r) {
                    if (matched[r] == 0U) {
                        li.push_back(kNull);
                        ri.push_back(r);
                    }
                }
                materialize(li, ri);
                return join_failure(output);
            }

            const GroupedRows grouped = group_rows_csr(row_gid, n_groups);
            auto lookup = [&](std::size_t row) -> std::span<const std::size_t> {
                const std::uint32_t gid = probe_gid(row);
                return gid == kNoGroup ? std::span<const std::size_t>{} : grouped.matches(gid);
            };

            if (build_left) {
                auto [li, ri] = build_indices_from_right_scan(lookup);
                materialize(li, ri);
                return join_failure(output);
            }

            if (preserve_left_only && grouped.unique()) {
                probe_left_identity([&](std::size_t l) {
                    const std::uint32_t gid = probe_gid(l);
                    return gid == kNoGroup ? kNull : grouped.rows[grouped.offsets[gid]];
                });
                return join_failure(output);
            }

            auto [li, ri] = build_indices_from_left_scan(lookup);
            materialize(li, ri);
            return join_failure(output);
        };

        return with_physical_values(probe_ints, [&](const auto* const probe) {
            if (!dense_gid.empty()) {
                const std::uint32_t* const table = dense_gid.data();
                const std::uint64_t slots = dense_gid.size();
                const auto lo = static_cast<std::uint64_t>(dense_lo);
                return run_probe([table, slots, lo, probe](std::size_t row) -> std::uint32_t {
                    const std::uint64_t at =
                        static_cast<std::uint64_t>(static_cast<std::int64_t>(probe[row])) - lo;
                    return at < slots ? table[at] : kNoGroup;
                });
            }
            return run_probe([&key_gid, probe](std::size_t row) -> std::uint32_t {
                const auto it = key_gid.find(static_cast<std::int64_t>(probe[row]));
                return it == key_gid.end() ? kNoGroup : it->second;
            });
        });
    }

    // ── Asof join ────────────────────────────────────────────────────────
    if (kind == ir::JoinKind::Asof) {
        const std::size_t time_pos = *asof_time_key_pos;
        const auto* left_time_col = left_keys[time_pos];
        const auto* right_time_col = right_keys[time_pos];

        auto time_value = [](const ColumnValue& col,
                             std::size_t row) -> std::optional<std::int64_t> {
            if (const auto* ts = std::get_if<Column<Timestamp>>(&col)) {
                return (*ts)[row].nanos;
            }
            if (const auto* day = std::get_if<Column<Date>>(&col)) {
                return static_cast<std::int64_t>((*day)[row].days);
            }
            if (const auto* ints = std::get_if<Column<std::int64_t>>(&col)) {
                return (*ints)[row];
            }
            return std::nullopt;
        };

        auto wrong_type_error = [&](const char* label, const ColumnValue& col) {
            const std::string& time_key =
                std::string_view{label} == "left" ? keys[time_pos].left : keys[time_pos].right;
            return "asof join: time index column '" + time_key + "' on " + label + " has type " +
                   format_expr_type(column_kind(col)) +
                   ", but asof requires Timestamp, Date, or Int";
        };

        // Keep Timestamp storage typed: treating its `nanos` members as an
        // int64_t array would make pointer arithmetic cross distinct subobjects.
        // The merge below is instantiated for Timestamp or int64_t storage, so
        // Timestamp remains zero-copy without compromising the hot loops.
        std::vector<std::int64_t> left_times_buf;
        std::vector<std::int64_t> right_times_buf;
        using TimeStorage = std::variant<const Timestamp*, const std::int64_t*>;
        const auto as_time_storage =
            [&](const ColumnValue& col, std::size_t n, std::vector<std::int64_t>& buf,
                const char* label) -> std::expected<TimeStorage, std::string> {
            if (const auto* ts = std::get_if<Column<Timestamp>>(&col)) {
                return ts->data();
            }
            buf.reserve(n);
            for (std::size_t i = 0; i < n; ++i) {
                auto v = time_value(col, i);
                if (!v.has_value()) {
                    return std::unexpected(wrong_type_error(label, col));
                }
                buf.push_back(*v);
            }
            return buf.data();
        };

        auto left_times_v = as_time_storage(*left_time_col, n_left, left_times_buf, "left");
        if (!left_times_v) {
            return std::unexpected(left_times_v.error());
        }
        auto right_times_v = as_time_storage(*right_time_col, n_right, right_times_buf, "right");
        if (!right_times_v) {
            return std::unexpected(right_times_v.error());
        }
        return std::visit(
            [&]<typename LeftTime, typename RightTime>(
                const LeftTime* left_times,
                const RightTime* right_times) -> std::expected<Table, std::string> {
                const auto time_value_to_int = [](const auto& value) -> std::int64_t {
                    using TimeT = std::decay_t<decltype(value)>;
                    if constexpr (std::is_same_v<TimeT, Timestamp>) {
                        return value.nanos;
                    } else {
                        return value;
                    }
                };
                // Checked by range, each range also against its predecessor's
                // last row, so the answer is std::is_sorted's.
                const auto sorted = [&](const auto* times, std::size_t n) {
                    std::atomic<bool> ok{true};
                    for_fixed_ranges(asof_range_count(exec, n), n,
                                     [&](std::size_t, std::size_t b, std::size_t e) {
                                         const std::size_t from = b == 0 ? 0 : b - 1;
                                         if (e > from && !std::is_sorted(times + from, times + e)) {
                                             ok.store(false, std::memory_order_relaxed);
                                         }
                                     });
                    return ok.load();
                };
                // A side in another order is only read by the single-key path below,
                // and only once it has seen each key's rows ascend.
                const bool left_by_time = sorted(left_times, n_left);
                const bool left_sorted = left_by_time || left_order == AsofRowOrder::AsStored;
                const bool right_by_time = sorted(right_times, n_right);
                const bool right_sorted = right_by_time || right_order == AsofRowOrder::AsStored;
                if (!left_sorted || !right_sorted) {
                    const char* which = (!left_sorted && !right_sorted)
                                            ? "both sides are"
                                            : (!left_sorted ? "left is" : "right is");
                    const std::string sort_key =
                        !left_sorted ? keys[time_pos].left : keys[time_pos].right;
                    return std::unexpected(
                        std::string("asof join: ") + which +
                        " not sorted ascending by time index '" + sort_key +
                        "' — silent look-ahead bias would be the result if this were allowed"
                        "\n  hint: order the offending side first, e.g. `<table>[order " +
                        sort_key + "]` before promoting with as_timeframe()");
                }

                std::vector<const ColumnValue*> left_eq_keys;
                std::vector<const ColumnValue*> right_eq_keys;
                left_eq_keys.reserve(keys.size() - 1);
                right_eq_keys.reserve(keys.size() - 1);
                std::vector<const ValidityBitmap*> left_eq_validity;
                std::vector<const ValidityBitmap*> right_eq_validity;
                bool has_null_eq_keys = false;
                for (std::size_t i = 0; i < keys.size(); ++i) {
                    if (i == time_pos) {
                        continue;
                    }
                    left_eq_keys.push_back(left_keys[i]);
                    right_eq_keys.push_back(right_keys[i]);
                    left_eq_validity.push_back(left_key_validity[i]);
                    right_eq_validity.push_back(right_key_validity[i]);
                    has_null_eq_keys = has_null_eq_keys || left_key_validity[i] != nullptr ||
                                       right_key_validity[i] != nullptr;
                }
                // As in an equi-join, a null equality key matches nothing — not even
                // another null. A null-keyed right row is never a candidate, and a
                // null-keyed left row is left unmatched.
                const auto left_eq_is_null = [&](std::size_t l) {
                    return has_null_eq_keys && skip_null_keys &&
                           row_key_is_null(left_eq_validity, l);
                };
                const auto right_eq_is_null = [&](std::size_t r) {
                    return has_null_eq_keys && skip_null_keys &&
                           row_key_is_null(right_eq_validity, r);
                };
                // `Key` carries one null bit per column, so a null equality key groups
                // with the nulls rather than with the zero its cell physically holds.
                // Past 64 columns the bit is dropped and nulls would silently rejoin the
                // zero group, so that case is refused instead of answered wrongly.
                if (!skip_null_keys && has_null_eq_keys && left_eq_keys.size() > kMaxKeyColumns) {
                    return std::unexpected("asof join: `nulls equal` supports at most " +
                                           std::to_string(kMaxKeyColumns) + " equality keys");
                }
                const auto mark_nulls = [&](Key& key,
                                            const std::vector<const ValidityBitmap*>& validity,
                                            std::size_t row) {
                    if (skip_null_keys) {
                        return;
                    }
                    for (std::size_t i = 0; i < validity.size(); ++i) {
                        if (validity[i] != nullptr && !(*validity[i])[row]) {
                            key.set_null(i);
                        }
                    }
                };

                // Asof keeps every left row exactly once in input order, so the left
                // side is the identity permutation — only the matched right row per left
                // row varies. We therefore build just right_idx and materialise the left
                // columns wholesale (no identity gather, no n_left index array).
                ::ibex::detail::NoInitVector<std::size_t> right_idx(n_left);
                bool grouped_done = false;
                std::atomic<bool> key_descends{false};

                const auto time_at = [&](std::size_t r) {
                    return time_value_to_int(right_times[r]);
                };
                // The directional cursor still picks the same timestamp. For ties
                // all, link the equal-time runs within each right equality group so
                // a cursor's chosen row can expand directly to the whole run.
                struct TiedRows {
                    std::size_t first = kNull;
                    std::size_t next = kNull;
                };
                // Built only where a key holds one time twice; without that every
                // left row has one match at most, as without `ties all`.
                std::vector<TiedRows> ties;
                std::atomic<bool> any_tie{false};
                const auto link_ties = [&](std::size_t size, const auto& row_at) {
                    if (size == 0) {
                        return;
                    }
                    std::size_t previous = row_at(std::size_t{0});
                    ties[previous].first = previous;
                    for (std::size_t i = 1; i < size; ++i) {
                        const std::size_t row = row_at(i);
                        if (time_at(row) == time_at(previous)) {
                            ties[row].first = ties[previous].first;
                            ties[previous].next = row;
                        } else {
                            ties[row].first = row;
                        }
                        previous = row;
                    }
                };
                // One key's right rows, before anything is read from them: note a
                // time held twice, and false where the times descend.
                const auto scan_right_rows = [&](std::size_t size, const auto& row_at) {
                    bool tied = false;
                    for (std::size_t i = 1; i < size; ++i) {
                        const std::int64_t before = time_at(row_at(i - 1));
                        const std::int64_t t = time_at(row_at(i));
                        if (t < before) {
                            return false;
                        }
                        tied = tied || t == before;
                    }
                    if (tied) {
                        any_tie.store(true, std::memory_order_relaxed);
                    }
                    return true;
                };
                // Every left row's match, given both sides' rows by a key code:
                // one two-pointer merge per code, codes claimed by workers. False
                // where some key's rows turn out not to ascend in time.
                const auto merge_by_code = [&](const auto& right_code_at, const auto& left_code_at,
                                               std::size_t groups) {
                    // The per-(range, key) counts are bounded: a high
                    // cardinality key gets fewer ranges.
                    constexpr std::size_t kMaxCountCells = std::size_t{1} << 22;
                    const auto bucket_ranges = [&](std::size_t n) {
                        const std::size_t r = asof_range_count(exec, n);
                        return std::max<std::size_t>(
                            1, std::min(r, kMaxCountCells / std::max<std::size_t>(groups, 1)));
                    };
                    const CodeBuckets right_rows =
                        bucket_rows_by_code(right_code_at, n_right, groups, bucket_ranges(n_right));
                    const CodeBuckets left_rows =
                        bucket_rows_by_code(left_code_at, n_left, groups, bucket_ranges(n_left));
                    const auto each_group = [&](const auto& body) {
                        std::atomic<std::size_t> next_group{0};
                        const auto claim = [&] {
                            while (true) {
                                const std::size_t g =
                                    next_group.fetch_add(1, std::memory_order_relaxed);
                                if (g >= groups || key_descends.load(std::memory_order_relaxed)) {
                                    return;
                                }
                                body(g);
                            }
                        };
                        const std::size_t workers =
                            std::min(asof_range_count(exec, std::max(n_left, n_right)), groups);
                        if (workers < 2) {
                            claim();
                        } else {
                            auto batch = process_worker_pool().submit(
                                workers, [&](std::size_t) { claim(); });
                            batch.wait();
                        }
                    };
                    each_group([&](std::size_t g) {
                        right_rows.visit(g, [&](std::size_t size, const auto& row_at) {
                            if ((asof.all_ties || !right_by_time) &&
                                !scan_right_rows(size, row_at)) {
                                key_descends.store(true, std::memory_order_relaxed);
                                return;
                            }
                            left_rows.visit(g, [&](std::size_t left_size, const auto& left_row_at) {
                                AsofCursor cursor;
                                std::int64_t before = std::numeric_limits<std::int64_t>::min();
                                for (std::size_t k = 0; k < left_size; ++k) {
                                    const std::size_t l = left_row_at(k);
                                    const std::int64_t t = time_value_to_int(left_times[l]);
                                    if (t < before) {
                                        key_descends.store(true, std::memory_order_relaxed);
                                        return;
                                    }
                                    before = t;
                                    right_idx[l] = cursor.match(t, size, row_at, time_at, asof);
                                }
                            });
                        });
                    });
                    if (key_descends.load(std::memory_order_relaxed)) {
                        return false;
                    }
                    if (asof.all_ties && any_tie.load(std::memory_order_relaxed)) {
                        ties.resize(n_right);
                        each_group([&](std::size_t g) { right_rows.visit(g, link_ties); });
                    }
                    return true;
                };
                const bool single_key = left_eq_keys.size() == 1 && !has_null_eq_keys;
                if (!(left_by_time && right_by_time) && !single_key) {
                    // Sorted below.
                } else if (left_eq_keys.empty()) {
                    if (asof.all_ties && scan_right_rows(n_right, std::identity{}) &&
                        any_tie.load(std::memory_order_relaxed)) {
                        ties.resize(n_right);
                        link_ties(n_right, std::identity{});
                    }
                    // Independent left ranges start at the first possible exact match
                    // and then walk the sorted right input.
                    for_fixed_ranges(
                        asof_range_count(exec, n_left), n_left,
                        [&](std::size_t, std::size_t b, std::size_t e) {
                            if (b == e) {
                                return;
                            }
                            std::size_t pos = 0;
                            if (n_right != 0) {
                                pos = static_cast<std::size_t>(
                                    std::lower_bound(right_times, right_times + n_right,
                                                     time_value_to_int(left_times[b]),
                                                     [&](const auto& rt, std::int64_t t) {
                                                         return time_value_to_int(rt) < t;
                                                     }) -
                                    right_times);
                            }
                            AsofCursor cursor{.lower = pos, .upper = pos};
                            for (std::size_t l = b; l < e; ++l) {
                                right_idx[l] =
                                    cursor.match(time_value_to_int(left_times[l]), n_right,
                                                 std::identity{}, time_at, asof);
                            }
                        });
                    grouped_done = true;
                } else if (single_key) {
                    // Single equality key (the common asof-by case, e.g. by symbol):
                    // factorise the key column into dense codes by hashing its native
                    // values into a small dictionary (one entry per distinct key), bucket
                    // the right rows by code in ascending-time order, then two-pointer
                    // merge per bucket. No per-row Key/ScalarValue heap allocation or
                    // string copy — just value hashing into a dictionary sized to the key
                    // cardinality, and one cursor per group instead of a second hash map.
                    // Falls through to the generic path for key column types without a
                    // usable hash (Timestamp/Date) or a left/right column type mismatch.
                    const ColumnValue& rcol = *right_eq_keys[0];
                    const ColumnValue& lcol = *left_eq_keys[0];
                    const auto* rcat = std::get_if<Column<Categorical>>(&rcol);
                    const auto* lcat = std::get_if<Column<Categorical>>(&lcol);
                    // Two Categorical keys: through the dictionaries, unless a
                    // filter left fewer rows than those have entries.
                    if (rcat != nullptr && lcat != nullptr &&
                        rcat->dictionary_size() + lcat->dictionary_size() <= n_left + n_right) {
                        const SharedCodes shared = share_codes(*lcat, *rcat);
                        const auto* rcodes = rcat->codes_data();
                        const auto* lcodes = lcat->codes_data();
                        const auto left_code_at = [&](std::size_t l) {
                            return shared.left[static_cast<std::size_t>(lcodes[l])];
                        };
                        if (shared.left_misses) {
                            for_fixed_ranges(asof_range_count(exec, n_left), n_left,
                                             [&](std::size_t, std::size_t b, std::size_t e) {
                                                 for (std::size_t l = b; l < e; ++l) {
                                                     if (left_code_at(l) == kNoGroup) {
                                                         right_idx[l] = kNull;
                                                     }
                                                 }
                                             });
                        }
                        grouped_done = merge_by_code(
                            [&](std::size_t r) {
                                return shared.right[static_cast<std::size_t>(rcodes[r])];
                            },
                            left_code_at, shared.right.size());
                    } else {
                        std::visit(
                            [&](const auto& rc) {
                                using ColT = std::decay_t<decltype(rc)>;
                                using KeyV = std::decay_t<decltype(rc[std::size_t{0}])>;
                                if constexpr (std::is_same_v<KeyV, std::string_view> ||
                                              std::is_arithmetic_v<KeyV>) {
                                    const auto* lcp = std::get_if<ColT>(&lcol);
                                    if (lcp == nullptr) {
                                        return;  // left/right key types differ -> generic path
                                    }
                                    const auto& lc = *lcp;
                                    // A NaN key matches nothing, itself included: a
                                    // dictionary would take each one for a new key.
                                    const auto is_nan_key = [&](std::size_t row) {
                                        if constexpr (std::is_floating_point_v<KeyV>) {
                                            return std::isnan(rc[row]);
                                        } else {
                                            return false;
                                        }
                                    };
                                    // One worker: a single pass that buckets each right
                                    // row as it hashes it. The parallel form below makes
                                    // more passes over the rows, which only pays when
                                    // they are split across workers.
                                    if (asof_range_count(exec, n_right) < 2) {
                                        robin_hood::unordered_map<KeyV, std::size_t> dict;
                                        std::vector<std::vector<std::size_t>> buckets;
                                        for (std::size_t r = 0; r < n_right; ++r) {
                                            if (is_nan_key(r)) {
                                                continue;
                                            }
                                            auto [it, inserted] =
                                                dict.try_emplace(rc[r], buckets.size());
                                            if (inserted) {
                                                buckets.emplace_back();
                                            }
                                            auto& rows = buckets[it->second];
                                            if (!right_by_time && !rows.empty() &&
                                                time_at(r) < time_at(rows.back())) {
                                                key_descends.store(true, std::memory_order_relaxed);
                                                return;
                                            }
                                            rows.push_back(r);
                                        }
                                        // Whether a time repeats only shows in the scan,
                                        // whose answer is known: the rows ascend.
                                        if (asof.all_ties) {
                                            for (const auto& rows : buckets) {
                                                (void)scan_right_rows(
                                                    rows.size(),
                                                    [&](std::size_t i) { return rows[i]; });
                                            }
                                            if (any_tie.load(std::memory_order_relaxed)) {
                                                ties.resize(n_right);
                                                for (const auto& rows : buckets) {
                                                    link_ties(rows.size(), [&](std::size_t i) {
                                                        return rows[i];
                                                    });
                                                }
                                            }
                                        }
                                        // per-key merge cursors advance through `pos`.
                                        // NOLINTNEXTLINE(misc-const-correctness)
                                        std::vector<AsofCursor> cursor(buckets.size());
                                        std::vector<std::int64_t> latest(
                                            left_by_time ? 0 : buckets.size(),
                                            std::numeric_limits<std::int64_t>::min());
                                        for (std::size_t l = 0; l < n_left; ++l) {
                                            const auto it = dict.find(lc[l]);
                                            if (it == dict.end()) {
                                                right_idx[l] = kNull;
                                                continue;
                                            }
                                            const auto& rows = buckets[it->second];
                                            const std::int64_t t = time_value_to_int(left_times[l]);
                                            if (!left_by_time) {
                                                if (t < latest[it->second]) {
                                                    key_descends.store(true,
                                                                       std::memory_order_relaxed);
                                                    return;
                                                }
                                                latest[it->second] = t;
                                            }
                                            right_idx[l] = cursor[it->second].match(
                                                t, rows.size(),
                                                [&](std::size_t i) { return rows[i]; }, time_at,
                                                asof);
                                        }
                                        grouped_done = true;
                                        return;
                                    }
                                    // 1. Codes for the right keys: each fixed range
                                    //    numbers its keys in a local dictionary;
                                    //    those merge in range order into one.
                                    const std::size_t ranges = asof_range_count(exec, n_right);
                                    std::vector<robin_hood::unordered_map<KeyV, std::uint32_t>>
                                        local(ranges);
                                    std::vector<std::vector<KeyV>> local_keys(ranges);
                                    // The first and last time of each key in a
                                    // range, kept for a right side not in time order.
                                    struct KeySpan {
                                        std::int64_t first;
                                        std::int64_t last;
                                    };
                                    std::vector<std::vector<KeySpan>> spans(ranges);
                                    ::ibex::detail::NoInitVector<std::uint32_t> rcode(n_right);
                                    for_fixed_ranges(
                                        ranges, n_right,
                                        [&](std::size_t r, std::size_t b, std::size_t e) {
                                            auto& map = local[r];
                                            for (std::size_t i = b; i < e; ++i) {
                                                if (is_nan_key(i)) {
                                                    rcode[i] = kNoGroup;
                                                    continue;
                                                }
                                                auto [it, inserted] = map.try_emplace(
                                                    rc[i], static_cast<std::uint32_t>(
                                                               local_keys[r].size()));
                                                if (inserted) {
                                                    local_keys[r].push_back(rc[i]);
                                                }
                                                rcode[i] = it->second;
                                                if (right_by_time) {
                                                    continue;
                                                }
                                                const std::int64_t t = time_at(i);
                                                if (inserted) {
                                                    spans[r].push_back({t, t});
                                                    continue;
                                                }
                                                auto& last = spans[r][it->second].last;
                                                if (t < last || ((i & 0xFFFU) == 0 &&
                                                                 key_descends.load(
                                                                     std::memory_order_relaxed))) {
                                                    key_descends.store(true,
                                                                       std::memory_order_relaxed);
                                                    return;
                                                }
                                                last = t;
                                            }
                                        });
                                    if (key_descends.load(std::memory_order_relaxed)) {
                                        return;
                                    }
                                    robin_hood::unordered_map<KeyV, std::uint32_t> dict;
                                    std::vector<std::vector<std::uint32_t>> remap(ranges);
                                    for (std::size_t r = 0; r < ranges; ++r) {
                                        remap[r].reserve(local_keys[r].size());
                                        for (const auto& key : local_keys[r]) {
                                            auto [it, inserted] = dict.try_emplace(
                                                key, static_cast<std::uint32_t>(dict.size()));
                                            remap[r].push_back(it->second);
                                        }
                                    }
                                    const std::size_t groups = dict.size();
                                    if (!right_by_time) {
                                        // Each key again from one range to the next.
                                        std::vector<std::int64_t> latest(
                                            groups, std::numeric_limits<std::int64_t>::min());
                                        for (std::size_t r = 0; r < ranges; ++r) {
                                            for (std::size_t k = 0; k < spans[r].size(); ++k) {
                                                auto& last = latest[remap[r][k]];
                                                if (spans[r][k].first < last) {
                                                    key_descends.store(true,
                                                                       std::memory_order_relaxed);
                                                    return;
                                                }
                                                last = spans[r][k].last;
                                            }
                                        }
                                    }
                                    if (ranges > 1) {
                                        for_fixed_ranges(
                                            ranges, n_right,
                                            [&](std::size_t r, std::size_t b, std::size_t e) {
                                                for (std::size_t i = b; i < e; ++i) {
                                                    if (rcode[i] != kNoGroup) {
                                                        rcode[i] = remap[r][rcode[i]];
                                                    }
                                                }
                                            });
                                    }
                                    // 2. Left codes: a read-only lookup per row. A key
                                    //    the right lacks matches nothing.
                                    ::ibex::detail::NoInitVector<std::uint32_t> lcode(n_left);
                                    for_fixed_ranges(
                                        asof_range_count(exec, n_left), n_left,
                                        [&](std::size_t, std::size_t b, std::size_t e) {
                                            for (std::size_t l = b; l < e; ++l) {
                                                const auto it = dict.find(lc[l]);
                                                lcode[l] = it == dict.end() ? kNoGroup : it->second;
                                                if (lcode[l] == kNoGroup) {
                                                    right_idx[l] =
                                                        kNull;  // no such key on the right
                                                }
                                            }
                                        });
                                    // 3. One merge per key.
                                    grouped_done = merge_by_code(
                                        [&](std::size_t r) { return rcode[r]; },
                                        [&](std::size_t l) { return lcode[l]; }, groups);
                                }
                            },
                            rcol);
                    }
                }

                if (!grouped_done && !left_by_time) {
                    const ExecutionContext serial;
                    Table unordered = left;
                    unordered.set_properties(TableProperties{});
                    auto by_time =
                        order_table(unordered, {{.name = keys[time_pos].left, .ascending = true}},
                                    exec != nullptr ? *exec : serial);
                    if (!by_time.has_value()) {
                        return std::unexpected(std::move(by_time.error()));
                    }
                    by_time->set_properties(TableProperties::time_frame(keys[time_pos].left));
                    return join_table_kernel(*by_time, right, kind, keys, predicate, scalars,
                                             mask_evaluator, suffix, pending_order, null_match,
                                             expect, take, exec, asof, right_order,
                                             AsofRowOrder::ByTime);
                }

                if (!grouped_done && !right_by_time) {
                    const ExecutionContext serial;
                    // Its properties claim the order it has yet to be given.
                    Table unordered = right;
                    unordered.set_properties(TableProperties{});
                    auto by_time =
                        order_table(unordered, {{.name = keys[time_pos].right, .ascending = true}},
                                    exec != nullptr ? *exec : serial);
                    if (!by_time.has_value()) {
                        return std::unexpected(std::move(by_time.error()));
                    }
                    by_time->set_properties(TableProperties::time_frame(keys[time_pos].right));
                    return join_table_kernel(left, *by_time, kind, keys, predicate, scalars,
                                             mask_evaluator, suffix, pending_order, null_match,
                                             expect, take, exec, asof, AsofRowOrder::ByTime,
                                             left_order);
                }

                if (!grouped_done) {
                    // IEEE equality: a NaN join key matches nothing (SPEC 5.6),
                    // unlike a NaN group key.
                    robin_hood::unordered_map<Key, std::vector<std::size_t>, KeyHash, KeyEqIeee>
                        right_groups;
                    right_groups.reserve(n_right);
                    // What a null's cell holds does not count.
                    const auto has_nan_value = [](const Key& key) {
                        for (std::size_t i = 0; i < key.values.size(); ++i) {
                            const auto* number = std::get_if<double>(&key.values[i]);
                            if (number != nullptr && !key.is_null(i) && std::isnan(*number)) {
                                return true;
                            }
                        }
                        return false;
                    };
                    for (std::size_t r = 0; r < n_right; ++r) {
                        if (right_eq_is_null(r)) {
                            continue;  // never a candidate for any left row
                        }
                        Key group;
                        group.values.reserve(right_eq_keys.size());
                        for (const auto* col : right_eq_keys) {
                            group.values.push_back(scalar_from_column(*col, r));
                        }
                        mark_nulls(group, right_eq_validity, r);
                        if (has_nan_value(group)) {
                            continue;  // matches nothing, itself included
                        }
                        right_groups[group].push_back(r);
                    }

                    if (asof.all_ties) {
                        any_tie.store(true, std::memory_order_relaxed);
                        ties.resize(n_right);
                        for (const auto& [key, rows] : right_groups) {
                            link_ties(rows.size(), [&](std::size_t i) { return rows[i]; });
                        }
                    }

                    robin_hood::unordered_map<Key, AsofCursor, KeyHash, KeyEqIeee> right_pos;
                    right_pos.reserve(right_groups.size());

                    for (std::size_t l = 0; l < n_left; ++l) {
                        if (left_eq_is_null(l)) {
                            right_idx[l] = kNull;  // matches nothing, including another null
                            continue;
                        }
                        Key group;
                        group.values.reserve(left_eq_keys.size());
                        for (const auto* col : left_eq_keys) {
                            group.values.push_back(scalar_from_column(*col, l));
                        }
                        mark_nulls(group, left_eq_validity, l);

                        const auto it = right_groups.find(group);
                        if (it == right_groups.end()) {
                            right_idx[l] = kNull;
                            continue;
                        }

                        auto& cursor = right_pos[group];
                        const auto& rows = it->second;
                        right_idx[l] = cursor.match(
                            time_value_to_int(left_times[l]), rows.size(),
                            [&](std::size_t i) { return rows[i]; }, time_at, asof);
                    }
                }

                if (asof.all_ties && any_tie.load(std::memory_order_relaxed)) {
                    std::vector<std::size_t> left_pairs;
                    std::vector<std::size_t> right_pairs;
                    left_pairs.reserve(n_left);
                    right_pairs.reserve(n_left);
                    for (std::size_t l = 0; l < n_left; ++l) {
                        const std::size_t match = right_idx[l];
                        if (match == kNull) {
                            left_pairs.push_back(l);
                            right_pairs.push_back(kNull);
                        } else {
                            for (auto r = ties[match].first; r != kNull; r = ties[r].next) {
                                left_pairs.push_back(l);
                                right_pairs.push_back(r);
                            }
                        }
                    }
                    materialize(left_pairs, right_pairs);
                } else {
                    materialize_left_identity(right_idx);
                }
                // Consecutive repetitions of a left row retain its ordering,
                // time index and group boundaries, just like the identity path.
                // Keep only claims whose columns survive the join.
                apply_table_properties(output, TableProperties::derive(
                                                   table_properties_of(left),
                                                   [&](const std::string& name) -> KeyFate {
                                                       return output.index.contains(name)
                                                                  ? KeyFate::kept(name)
                                                                  : KeyFate::dropped();
                                                   },
                                                   RowTransform::Preserve));
                return join_failure(output);
            },
            *left_times_v, *right_times_v);
    }

    // ── Generic multi-key fallback ───────────────────────────────────────
    // Hash and compare the key columns in place. The old shape boxed a Key —
    // a heap-allocated vector<ScalarValue>, one std::visit hash per component,
    // a string copy per string key — for EVERY row on both sides; that was
    // the exact pattern already removed from group-by (see KeyRowIndex).
    std::vector<KeyCol> left_cols;
    std::vector<KeyCol> right_cols;
    left_cols.reserve(keys.size());
    right_cols.reserve(keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        // The KeyCols carry validity because under `Equal` a null key is hashed
        // and compared like any other, and a null cell holds its type's zero --
        // so without it a null would match a genuine zero. Under `Never` no
        // null-keyed row reaches the comparison and the pointers go unread.
        auto lc = make_key_col(*left_keys[i], left_key_validity[i]);
        auto rc = make_key_col(*right_keys[i], right_key_validity[i]);
        if (!lc.has_value() || !rc.has_value()) {
            return std::unexpected("join: unsupported key column type for " + format_key(keys[i]));
        }
        left_cols.push_back(*lc);
        right_cols.push_back(*rc);
    }

    const auto& build_cols = build_left ? left_cols : right_cols;
    const auto& probe_cols = build_left ? right_cols : left_cols;
    const auto& build_key_validity = build_left ? left_key_validity : right_key_validity;
    const auto& probe_key_validity = build_left ? right_key_validity : left_key_validity;
    const std::size_t n_build = build_left ? n_left : n_right;

    RowKeyIndex index;
    index.reserve(n_build);
    std::vector<std::uint32_t> row_gid(n_build, kNoGroup);
    // `key_rows_equal` and `hash_key_row` tag a null by position rather than
    // substituting a sentinel, which could collide with real data.
    for (std::size_t i = 0; i < n_build; ++i) {
        if (has_null_keys && skip_null_keys && row_key_is_null(build_key_validity, i)) {
            continue;  // never matchable, so never indexed
        }
        row_gid[i] = index.find_or_insert(build_cols, i);
    }
    const GroupedRows grouped = group_rows_csr(row_gid, index.size());

    auto lookup = [&](std::size_t row) -> std::span<const std::size_t> {
        if (has_null_keys && skip_null_keys && row_key_is_null(probe_key_validity, row)) {
            return {};  // matches nothing, including another null
        }
        const std::uint32_t gid = index.find(probe_cols, row, build_cols);
        return gid == kNoGroup ? std::span<const std::size_t>{} : grouped.matches(gid);
    };

    if (build_left) {
        auto [li, ri] = build_indices_from_right_scan(lookup);
        materialize(li, ri);
        return join_failure(output);
    }

    if (preserve_left_only && grouped.unique()) {
        std::vector<std::size_t> ri(n_left, kNull);
        for (std::size_t l = 0; l < n_left; ++l) {
            const std::span<const std::size_t> matches = lookup(l);
            if (!matches.empty()) {
                ri[l] = matches.front();
            }
        }
        materialize_left_identity(ri);
        return join_failure(output);
    }

    auto [li, ri] = build_indices_from_left_scan(lookup);
    materialize(li, ri);
    return join_failure(output);
}

/// The column a field counts, when the field is exactly what `count(col)`
/// lowers to: `alias = Int64(col is not null)` (see `make_count_flag_field` in
/// the lowerer). Matched structurally rather than by name, because the alias is
/// generated and the shape is the actual contract.
auto count_flag_source_column(const ir::Expr& expr) -> std::optional<std::string> {
    const auto* cast = std::get_if<ir::CallExpr>(&expr.node);
    if (cast == nullptr || cast->callee != "Int64" || cast->args.size() != 1 ||
        !cast->named_args.empty() || cast->args.front() == nullptr) {
        return std::nullopt;
    }
    const auto* is_null = std::get_if<ir::IsNullExpr>(&cast->args.front()->node);
    if (is_null == nullptr || !is_null->negated || is_null->operand == nullptr) {
        return std::nullopt;
    }
    const auto* column = std::get_if<ir::ColumnRef>(&is_null->operand->node);
    return column != nullptr ? std::optional{column->name} : std::nullopt;
}

}  // namespace

auto plan_fused_left_join_count(const ir::AggregateNode& aggregate)
    -> std::optional<FusedLeftJoinCount> {
    if (aggregate.children().empty()) {
        return std::nullopt;
    }
    // Only nodes the rewrite can account for may be walked past, because it
    // aggregates the JOIN's output directly and never builds the skipped ones.
    // A Project selects columns the join output already has; an Update has to
    // be vetted by `fused_left_join_counted_column`, which is why they are
    // collected rather than counted. FilterProject and FilterUpdateProject are
    // deliberately absent: skipping one silently dropped its predicate.
    const ir::Node* child = aggregate.children().front().get();
    std::vector<const ir::UpdateNode*> skipped_updates;
    while (child != nullptr &&
           (child->kind() == ir::NodeKind::Project || child->kind() == ir::NodeKind::Update) &&
           !child->children().empty()) {
        if (child->kind() == ir::NodeKind::Update) {
            const auto& update = ir::node_cast<ir::UpdateNode>(*child);
            // The fallback, when the left keys turn out unusable at run time,
            // applies the skipped nodes itself with the plain whole-table
            // kernels; a guarded, grouped or tuple update is not one of those.
            if (update.guard() != nullptr || !update.group_by().empty() ||
                !update.tuple_fields().empty()) {
                return std::nullopt;
            }
            skipped_updates.push_back(&update);
        }
        child = child->children().front().get();
    }
    if (child == nullptr || child->kind() != ir::NodeKind::Join) {
        return std::nullopt;
    }
    const auto& join = ir::node_cast<ir::JoinNode>(*child);
    auto counted = fused_left_join_counted_column(aggregate, skipped_updates);
    if (aggregate.group_by().size() != 1) {
        return std::nullopt;
    }
    // The group key, followed back through plain copies the same way.
    std::string group_source = aggregate.group_by().front().name;
    for (const ir::UpdateNode* update : skipped_updates) {
        for (const ir::FieldSpec& field : update->fields()) {
            if (field.alias != group_source) {
                continue;
            }
            const auto* ref = std::get_if<ir::ColumnRef>(&field.expr.node);
            if (ref == nullptr || ref->lexical) {
                return std::nullopt;  // computed here, not read from the join
            }
            group_source = ref->name;
        }
    }
    const bool candidate = join.kind() == ir::JoinKind::Left && join.keys().size() == 1 &&
                           !join.predicate().has_value() && aggregate.aggregations().size() == 1 &&
                           (aggregate.aggregations().front().func == ir::AggFunc::Count ||
                            aggregate.aggregations().front().func == ir::AggFunc::Sum) &&
                           counted.has_value() && group_source == join.keys().front().left;
    if (!candidate) {
        return std::nullopt;
    }
    return FusedLeftJoinCount{.join = &join,
                              .counted_column = std::move(*counted),
                              .group_source = std::move(group_source)};
}

auto fused_left_join_counted_column(const ir::AggregateNode& aggregate,
                                    std::span<const ir::UpdateNode* const> skipped_updates)
    -> std::optional<std::string> {
    if (aggregate.aggregations().size() != 1 || aggregate.group_by().size() != 1) {
        return std::nullopt;
    }
    std::string counted = aggregate.aggregations().front().column.name;
    const std::string& group_key = aggregate.group_by().front().name;
    if (counted.empty()) {
        return std::nullopt;
    }
    // Aggregate-first: each update's aliases name columns produced below it, so
    // resolving in this order follows the same direction the data flows back up.
    for (const ir::UpdateNode* update : skipped_updates) {
        for (const ir::FieldSpec& field : update->fields()) {
            if (field.alias == group_key) {
                // A plain copy of a join column is resolved by the caller;
                // anything else computes the key here instead of reading it.
                const auto* ref = std::get_if<ir::ColumnRef>(&field.expr.node);
                if (ref == nullptr || ref->lexical) {
                    return std::nullopt;
                }
                continue;
            }
            if (field.alias != counted) {
                continue;
            }
            // The count flag `count(col)` lowers to, or a plain copy of the
            // counted column (its nulls are the source's nulls).
            auto source = count_flag_source_column(field.expr);
            if (const auto* ref = std::get_if<ir::ColumnRef>(&field.expr.node);
                !source.has_value() && ref != nullptr && !ref->lexical) {
                source = ref->name;
            }
            if (!source.has_value()) {
                return std::nullopt;
            }
            counted = std::move(*source);
        }
    }
    return counted;
}

auto LeftJoinCounter::prepare(const ir::JoinNode& join, const ir::AggregateNode& aggregate,
                              const Table& left, std::string_view counted_column,
                              std::string_view group_source) -> std::optional<LeftJoinCounter> {
    if (join.kind() != ir::JoinKind::Left || join.keys().size() != 1 ||
        join.predicate().has_value() || join.null_match() != ir::NullMatch::Never ||
        join.take() != ir::MatchSelection::All || join.expect().asserts_anything() ||
        !join.pending_order().empty() || aggregate.group_by().size() != 1 ||
        aggregate.aggregations().size() != 1 ||
        (aggregate.aggregations().front().func != ir::AggFunc::Count &&
         (aggregate.aggregations().front().func != ir::AggFunc::Sum ||
          counted_column == aggregate.aggregations().front().column.name)) ||
        aggregate.aggregations().front().column.name.empty() ||
        group_source != join.keys().front().left) {
        return std::nullopt;
    }
    const auto* left_key = left.find_entry(join.keys().front().left);
    if (left_key == nullptr || !std::holds_alternative<Column<std::int64_t>>(*left_key->column) ||
        left_key->validity.has_value()) {
        return std::nullopt;
    }
    LeftJoinCounter counter;
    // The left keys are required to be unique by this fusion, so each names one
    // output row and the counts need no merge: whoever counts a right row adds
    // to its key's slot.
    if (!counter.counts_.prepare(std::get<Column<std::int64_t>>(*left_key->column), left.rows())) {
        return std::nullopt;
    }
    counter.left_keys_ = left_key->column;
    counter.group_key_ = aggregate.group_by().front().name;
    counter.alias_ = aggregate.aggregations().front().alias;
    counter.right_key_ = join.keys().front().right;
    counter.counted_ = std::string(counted_column);
    return counter;
}

auto LeftJoinCounter::accepts(const Chunk& right) const -> bool {
    const ColumnEntry* key = nullptr;
    const ColumnEntry* counted = nullptr;
    return columns_of(right, key, counted);
}

auto LeftJoinCounter::columns_of(const Chunk& right, const ColumnEntry*& key,
                                 const ColumnEntry*& counted) const -> bool {
    for (const auto& entry : right.columns) {
        if (entry.name == right_key_) {
            key = &entry;
        }
        if (entry.name == counted_) {
            counted = &entry;
        }
    }
    return key != nullptr && counted != nullptr &&
           std::holds_alternative<Column<std::int64_t>>(*key->column);
}

auto LeftJoinCounter::count(const Chunk& right) -> bool {
    const ColumnEntry* key = nullptr;
    const ColumnEntry* counted = nullptr;
    if (!columns_of(right, key, counted)) {
        return false;
    }
    with_physical_values(std::get<Column<std::int64_t>>(*key->column), [&](const auto* keys) {
        counts_.count<false>(keys, key->validity.has_value() ? &*key->validity : nullptr,
                             counted->validity.has_value() ? &*counted->validity : nullptr, 0,
                             right.rows());
    });
    return true;
}

auto LeftJoinCounter::count_parallel(const Chunk& right, const ExecutionContext* exec) -> bool {
    const ColumnEntry* key = nullptr;
    const ColumnEntry* counted = nullptr;
    if (!columns_of(right, key, counted)) {
        return false;
    }
    const ValidityBitmap* key_validity = key->validity.has_value() ? &*key->validity : nullptr;
    const ValidityBitmap* counted_validity =
        counted->validity.has_value() ? &*counted->validity : nullptr;
    with_physical_values(std::get<Column<std::int64_t>>(*key->column), [&](const auto* keys) {
        for_row_ranges(exec, right.rows(), [&](std::size_t begin, std::size_t end) {
            counts_.count<true>(keys, key_validity, counted_validity, begin, end);
        });
    });
    return true;
}

auto LeftJoinCounter::finish() const -> Table {
    const auto& keys = std::get<Column<std::int64_t>>(*left_keys_);
    Table out;
    out.add_column(group_key_, *left_keys_);
    // data() throws for compact Int32 keys; read them at their own width.
    out.add_column(alias_, with_physical_values(keys, [&](const auto* values) {
                       return counts_.finish(values, keys.size());
                   }));
    return out;
}

}  // namespace ibex::runtime
