// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// ordered_chunked.cpp — the ordering breaker family: chunk-preserving `order`
// and the bounded-heap `TopK` select, plus their physical-plan construction
// sites (`build_physical_order`, `build_physical_topk`). Split out of
// chunked.cpp; the operators are fully private to this translation unit.
// `build_physical_tail` stays in runtime_entry.cpp (it materializes and calls
// `tail_table` rather than driving an ordering operator); `as_timeframe` is a
// whole-table `run_materialized_node` implementation with no streaming operator.

#include <ibex/core/column.hpp>
#include <ibex/core/compiler.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/builder.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/morsel.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/pipeline.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <ranges>
#include <robin_hood.h>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "chunk_conversion_internal.hpp"
#include "interpreter_internal.hpp"
#include "physical_executor_internal.hpp"
#include "physical_plan.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

namespace {

/// Chunk-preserving `Order`: buffers incoming chunks, validates sortedness
/// on-the-fly, and at EOF either emits the buffered chunks unchanged (with
/// `ordering` stamped) or falls back to `order_table` on the concatenated
/// input. Downstream operators see a chunked stream either way — the win
/// over the materializing path is avoiding the final big concat+sort when
/// the input is already ordered, plus preserving chunk shape for whatever
/// runs next.
class ChunkedOrderOperator final : public Operator {
   public:
    ChunkedOrderOperator(OperatorPtr child, const std::vector<ir::OrderKey>* keys,
                         const ExecutionContext& exec)
        : child_(std::move(child)), keys_(keys), exec_(&exec) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (mode_ == Mode::Ingest) {
            auto drained = drain_and_check();
            if (!drained.has_value()) {
                return std::unexpected(std::move(drained.error()));
            }
        }
        if (mode_ == Mode::EmitSorted) {
            if (emit_idx_ >= buffered_.size()) {
                mode_ = Mode::Done;
                return std::optional<Chunk>{};
            }
            Chunk out = std::move(buffered_[emit_idx_++]);
            out.set_properties(out.properties().with_ordering(resolved_keys_));
            return std::optional<Chunk>{std::move(out)};
        }
        if (mode_ == Mode::EmitUnsorted) {
            mode_ = Mode::Done;
            if (!sorted_result_.has_value()) {
                return std::optional<Chunk>{};
            }
            Chunk out = table_to_chunk(std::move(*sorted_result_));
            sorted_result_.reset();
            return std::optional<Chunk>{std::move(out)};
        }
        return schema_.release();
    }

   private:
    enum class Mode : std::uint8_t { Ingest, EmitSorted, EmitUnsorted, Done };

    auto drain_and_check() -> std::expected<void, std::string> {
        while (true) {
            auto chunk_res = child_->next();
            if (!chunk_res.has_value()) {
                return std::unexpected(std::move(chunk_res.error()));
            }
            if (!chunk_res.value().has_value()) {
                break;
            }
            Chunk chunk = std::move(*chunk_res.value());
            if (chunk.rows() == 0) {
                if (!schema_.holding()) {
                    const auto identity = chunk_identity_of(chunk);
                    auto empty = order_table(chunk_to_table(std::move(chunk)), *keys_, *exec_);
                    if (!empty.has_value()) {
                        return std::unexpected(std::move(empty.error()));
                    }
                    schema_.hold(std::move(*empty), identity);
                }
                continue;
            }
            if (resolved_keys_.empty()) {
                // A bare `order` (no keys) on a TimeFrame is rejected — the
                // time-sorted invariant makes an all-column sort meaningless.
                // Ordering by explicit non-time keys is allowed and reshuffles
                // the rows (the still-sorted check below then fails, so the EOF
                // fallback routes through `order_table`, which appends the time
                // index as an implicit tiebreaker and keeps the TimeFrame).
                if (chunk.time_index().has_value() && keys_->empty()) {
                    return std::unexpected("order on TimeFrame must be by time index ascending");
                }
                auto resolved = resolve_keys(chunk);
                if (!resolved.has_value()) {
                    return std::unexpected(std::move(resolved.error()));
                }
                resolved_keys_ = std::move(*resolved);
            }
            if (still_sorted_) {
                // A chunk that already claims this ordering needs no checking:
                // the claim was made by the operator that laid the rows out.
                // This is what carries an upstream `order`, or a join that
                // emitted its left rows in order, past a second sort -- and it
                // covers multi-key, descending and string orderings, which the
                // data check below deliberately does not.
                if (chunk.properties().satisfies(resolved_keys_)) {
                    // The boundary snapshot still has to advance: a later chunk
                    // that makes no claim is compared against the last row seen,
                    // and a stale one would compare it against the wrong rows.
                    if (auto ok = record_chunk_boundary(chunk); !ok.has_value()) {
                        return std::unexpected(std::move(ok.error()));
                    }
                } else {
                    auto ok = validate_chunk(chunk);
                    if (!ok.has_value()) {
                        return std::unexpected(std::move(ok.error()));
                    }
                    if (!*ok) {
                        still_sorted_ = false;
                    }
                }
            }
            schema_.emitted();
            buffered_.push_back(std::move(chunk));
        }

        if (buffered_.empty()) {
            mode_ = Mode::Done;
            return {};
        }
        if (still_sorted_) {
            mode_ = Mode::EmitSorted;
            return {};
        }
        // Fallback: concat everything into one Table and sort.
        Table concat;
        auto concatenated = concat_buffered(concat);
        buffered_.clear();
        if (!concatenated.has_value()) {
            return std::unexpected(std::move(concatenated.error()));
        }
        auto sorted = order_table(concat, *keys_, *exec_);
        if (!sorted.has_value()) {
            return std::unexpected(std::move(sorted.error()));
        }
        sorted_result_ = std::move(*sorted);
        mode_ = Mode::EmitUnsorted;
        return {};
    }

    auto resolve_keys(const Chunk& chunk) -> std::expected<std::vector<ir::OrderKey>, std::string> {
        if (!keys_->empty()) {
            return *keys_;
        }
        std::vector<ir::OrderKey> resolved;
        resolved.reserve(chunk.columns.size());
        for (const auto& entry : chunk.columns) {
            resolved.push_back(ir::OrderKey{.name = entry.name, .ascending = true});
        }
        return resolved;
    }

    // Returns true if the chunk is internally sorted on the resolved keys and
    // its first row is ordered correctly relative to the last row of the
    // previously buffered chunk (if any).
    auto validate_chunk(const Chunk& chunk) -> std::expected<bool, std::string> {
        const std::size_t rows = chunk.rows();
        if (rows == 0) {
            return true;
        }
        // Index of each key within this chunk's column list.
        std::vector<std::size_t> key_idx;
        key_idx.reserve(resolved_keys_.size());
        for (const auto& key : resolved_keys_) {
            std::size_t found = chunk.columns.size();
            for (std::size_t i = 0; i < chunk.columns.size(); ++i) {
                if (chunk.columns[i].name == key.name) {
                    found = i;
                    break;
                }
            }
            if (found == chunk.columns.size()) {
                return std::unexpected("order column not found in chunk: " + key.name);
            }
            key_idx.push_back(found);
        }

        // Every scalar and typed-column comparison below reads the key's VALUE,
        // and a null cell holds its type's zero -- so a null would be judged
        // against a real zero, and in the wrong place: nulls sort last, and a
        // column whose values happen to ascend would be declared already sorted
        // with its nulls still at the front. Int64, Date and Timestamp keys are
        // read through `IntegerKeyReader`, which ranks nulls the way the sort
        // does. Any other nullable key gives up the shortcut rather than answer
        // wrongly, as the materialized `order_table_resolved` does.
        const bool nullable = std::ranges::any_of(
            key_idx, [&](std::size_t i) { return chunk.columns[i].validity.has_value(); });
        std::vector<IntegerKeyReader> readers;
        readers.reserve(key_idx.size());
        for (std::size_t k = 0; k < key_idx.size(); ++k) {
            auto reader = IntegerKeyReader::make(chunk.columns[key_idx[k]], resolved_keys_[k]);
            if (!reader.has_value()) {
                readers.clear();
                break;
            }
            readers.push_back(*reader);
        }
        const bool typed = readers.size() == key_idx.size();
        if (nullable && !typed) {
            return false;
        }

        // Boundary check against last row of previous chunk. Typed keys compare
        // the remembered cells, which know about nulls; the scalars below do not.
        if (!prev_last_.empty()) {
            if (typed && !prev_cells_.empty()) {
                if (row_precedes_cells(readers, 0, prev_cells_)) {
                    return false;
                }
            } else if (compare_keys_cross(prev_last_, chunk, 0, key_idx) > 0) {
                return false;
            }
        }

        // Internal sort check. Single-key fast path uses typed column access
        // to avoid the per-row scalar_from_column + variant dispatch cost
        // (which dominates pre-sorted runs: a 2M-row scan goes from ~10 ms
        // with scalars to ~0.5 ms with typed compare).
        if (typed && (nullable || resolved_keys_.size() > 1)) {
            for (std::size_t r = 1; r < rows; ++r) {
                if (row_precedes_previous(readers, r)) {
                    return false;
                }
            }
        } else if (resolved_keys_.size() == 1) {
            const bool asc = resolved_keys_[0].ascending;
            const auto& col_var = *chunk.columns[key_idx[0]].column;
            bool sorted = true;
            bool handled = false;
            std::visit(
                [&](const auto& col) {
                    using ColT = std::decay_t<decltype(col)>;
                    if constexpr (std::is_same_v<ColT, Column<Timestamp>>) {
                        handled = true;
                        for (std::size_t i = 1; i < rows; ++i) {
                            const bool bad = asc ? (col[i].nanos < col[i - 1].nanos)
                                                 : (col[i].nanos > col[i - 1].nanos);
                            if (bad) {
                                sorted = false;
                                break;
                            }
                        }
                    } else if constexpr (std::is_same_v<ColT, Column<Date>>) {
                        handled = true;
                        for (std::size_t i = 1; i < rows; ++i) {
                            const bool bad = asc ? (col[i].days < col[i - 1].days)
                                                 : (col[i].days > col[i - 1].days);
                            if (bad) {
                                sorted = false;
                                break;
                            }
                        }
                    } else if constexpr (std::is_same_v<ColT, Column<double>>) {
                        handled = true;
                        for (std::size_t i = 1; i < rows; ++i) {
                            const bool bad = asc ? order_less_double(col[i], col[i - 1])
                                                 : order_less_double(col[i - 1], col[i]);
                            if (bad) {
                                sorted = false;
                                break;
                            }
                        }
                    } else if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                        handled = true;
                        for (std::size_t i = 1; i < rows; ++i) {
                            const bool bad = asc ? (col[i] < col[i - 1]) : (col[i] > col[i - 1]);
                            if (bad) {
                                sorted = false;
                                break;
                            }
                        }
                    }
                },
                col_var);
            if (handled) {
                if (!sorted) {
                    return false;
                }
            } else {
                for (std::size_t r = 1; r < rows; ++r) {
                    if (compare_keys_within(chunk, r - 1, r, key_idx) > 0) {
                        return false;
                    }
                }
            }
        } else {
            for (std::size_t r = 1; r < rows; ++r) {
                if (compare_keys_within(chunk, r - 1, r, key_idx) > 0) {
                    return false;
                }
            }
        }

        if (auto ok = record_chunk_boundary(chunk); !ok.has_value()) {
            return std::unexpected(std::move(ok.error()));
        }
        return true;
    }

    /// Snapshot this chunk's last row as the boundary the next chunk's first
    /// row is compared against. Separate from `validate_chunk` because a chunk
    /// whose ordering claim was believed still has to advance the boundary.
    auto record_chunk_boundary(const Chunk& chunk) -> std::expected<void, std::string> {
        const std::size_t rows = chunk.rows();
        if (rows == 0) {
            return {};
        }
        prev_last_.clear();
        prev_cells_.clear();
        prev_last_.reserve(resolved_keys_.size());
        std::vector<IntegerKeyReader> readers;
        for (const auto& key : resolved_keys_) {
            std::size_t found = chunk.columns.size();
            for (std::size_t i = 0; i < chunk.columns.size(); ++i) {
                if (chunk.columns[i].name == key.name) {
                    found = i;
                    break;
                }
            }
            if (found == chunk.columns.size()) {
                return std::unexpected("order column not found in chunk: " + key.name);
            }
            prev_last_.push_back(scalar_from_column(*chunk.columns[found].column, rows - 1));
            if (auto reader = IntegerKeyReader::make(chunk.columns[found], key)) {
                readers.push_back(*reader);
            }
        }
        if (readers.size() == resolved_keys_.size()) {
            for (const auto& reader : readers) {
                prev_cells_.push_back(key_cell(reader, rows - 1));
            }
        }
        return {};
    }

    // Lexicographic comparison of two rows within the same chunk, honoring
    // per-key `ascending`. Returns >0 if lhs > rhs in the chosen order
    // (i.e. out-of-order), 0 if equal, <0 otherwise.
    auto compare_keys_within(const Chunk& chunk, std::size_t a, std::size_t b,
                             const std::vector<std::size_t>& key_idx) -> int {
        for (std::size_t i = 0; i < resolved_keys_.size(); ++i) {
            const auto& col = *chunk.columns[key_idx[i]].column;
            const auto sa = scalar_from_column(col, a);
            const auto sb = scalar_from_column(col, b);
            const int c = compare_scalar_for_order(sa, sb);
            if (c != 0) {
                return resolved_keys_[i].ascending ? c : -c;
            }
        }
        return 0;
    }

    // Compare a cached row of scalars (previous chunk's last row) to a row of
    // the current chunk. Returns >0 iff cached > current (i.e. boundary
    // violates sort order).
    auto compare_keys_cross(const std::vector<ScalarValue>& cached, const Chunk& chunk,
                            std::size_t row, const std::vector<std::size_t>& key_idx) -> int {
        for (std::size_t i = 0; i < resolved_keys_.size(); ++i) {
            const auto& col = *chunk.columns[key_idx[i]].column;
            const auto sb = scalar_from_column(col, row);
            const int c = compare_scalar_for_order(cached[i], sb);
            if (c != 0) {
                return resolved_keys_[i].ascending ? c : -c;
            }
        }
        return 0;
    }

    auto concat_buffered(Table& out) -> std::expected<void, std::string> {
        Chunk first = std::move(buffered_.front());
        // Carry the TimeFrame designation into the concatenated table so the
        // `order_table` fallback can honor the TimeFrame ordering policy
        // (keeping the index, appending it as an implicit tiebreaker).
        out.set_properties(first.properties());
        out.columns = std::move(first.columns);
        std::vector<row_state::Part> state_parts;
        state_parts.push_back({.offset = 0, .state = std::move(first.row_state)});
        for (std::size_t i = 0; i < out.columns.size(); ++i) {
            out.index[out.columns[i].name] = i;
        }
        const std::size_t n_cols = out.columns.size();
        std::vector<std::vector<poison::Part>> poison_parts(n_cols);
        for (std::size_t i = 0; i < n_cols; ++i) {
            if (out.columns[i].validity.poison != nullptr) {
                poison_parts[i].push_back(
                    poison::Part{.offset = 0, .set = out.columns[i].validity.poison});
            }
        }
        for (std::size_t bi = 1; bi < buffered_.size(); ++bi) {
            Chunk& chunk = buffered_[bi];
            if (chunk.columns.size() != n_cols) {
                return std::unexpected("order: chunk schema mismatch (column count)");
            }
            // Before any column is appended — see the matching note above.
            const std::size_t dst_rows = out.rows();
            const std::size_t src_rows = chunk.rows();
            state_parts.push_back({.offset = dst_rows, .state = std::move(chunk.row_state)});
            for (std::size_t i = 0; i < n_cols; ++i) {
                if (chunk.columns[i].name != out.columns[i].name) {
                    return std::unexpected("order: chunk schema mismatch (column name)");
                }
                if (chunk.columns[i].column->index() != out.columns[i].column->index()) {
                    return std::unexpected("order: chunk schema mismatch (column type)");
                }
                append_validity(out.columns[i].validity, dst_rows, chunk.columns[i].validity,
                                src_rows, poison_parts[i]);
                append_column_values(out.mutable_column(i), *chunk.columns[i].column);
            }
        }
        for (std::size_t i = 0; i < n_cols; ++i) {
            out.columns[i].validity.poison = poison::concat(poison_parts[i]);
        }
        out.row_state = row_state::concat(state_parts);
        return {};
    }

    OperatorPtr child_;
    const std::vector<ir::OrderKey>* keys_;
    const ExecutionContext* exec_;
    Mode mode_ = Mode::Ingest;
    SchemaCarrier schema_;
    std::vector<Chunk> buffered_;
    std::vector<ir::OrderKey> resolved_keys_;
    std::vector<ScalarValue> prev_last_;
    // The same row as `prev_last_`, for keys read as raw integers; empty otherwise.
    std::vector<KeyCell> prev_cells_;
    std::size_t emit_idx_ = 0;
    std::optional<Table> sorted_result_;
    bool still_sorted_ = true;
};

// Ribex lowers !is.na(x) to !is_null(x) for non-floats and to
// !is_null(x) && !is_nan(x) for Float64. Only fuse tests of the sort key itself.
auto missing_key_filter(const ir::Expr& predicate, const std::string& key) -> std::optional<bool> {
    const auto not_null = [&](const ir::Expr& expr) {
        const auto* logical = std::get_if<ir::LogicalExpr>(&expr.node);
        const bool negated = logical != nullptr && logical->op == ir::LogicalOp::Not;
        const auto& test = negated ? *logical->left : expr;
        const auto* null = std::get_if<ir::IsNullExpr>(&test.node);
        const auto* column = null != nullptr ? ir::as_column_ref(*null->operand) : nullptr;
        return column != nullptr && column->name == key && null->negated != negated;
    };
    if (not_null(predicate)) {
        return false;
    }
    const auto* both = std::get_if<ir::LogicalExpr>(&predicate.node);
    if (both == nullptr || both->op != ir::LogicalOp::And || !not_null(*both->left)) {
        return std::nullopt;
    }
    const auto* negation = std::get_if<ir::LogicalExpr>(&both->right->node);
    if (negation == nullptr || negation->op != ir::LogicalOp::Not) {
        return std::nullopt;
    }
    const auto* call = std::get_if<ir::CallExpr>(&negation->left->node);
    if (call == nullptr || call->callee != "is_nan" || call->args.size() != 1) {
        return std::nullopt;
    }
    const auto* column = ir::as_column_ref(*call->args.front());
    return column != nullptr && column->name == key ? std::optional{true} : std::nullopt;
}

/// `0, 1, ..., rows - 1` as an Int64 column over shared compact Int32
/// storage: grown once and adopted by every top-k after that needs row ids, so
/// a query pays no per-run fill for them.
auto shared_row_ids(std::size_t rows) -> Column<std::int64_t> {
    static std::mutex mutex;
    static std::shared_ptr<ibex::detail::NoInitVector<std::int32_t>> ids;
    const std::scoped_lock lock(mutex);
    if (ids == nullptr || ids->size() < rows) {
        auto grown = std::make_shared<ibex::detail::NoInitVector<std::int32_t>>(rows);
        // NOLINTNEXTLINE(modernize-use-ranges): Apple libc++ does not provide ranges::iota.
        std::iota(grown->begin(), grown->end(), std::int32_t{0});
        ids = std::move(grown);
    }
    return Column<std::int64_t>::from_external_int32(ids, ids->data(), rows);
}

class ChunkedOrderedLimitOperator final : public Operator {
   public:
    enum class KeepMode : std::uint8_t { First, Last };

    ChunkedOrderedLimitOperator(OperatorPtr child, const std::vector<ir::OrderKey>* keys,
                                std::size_t count, const std::vector<ir::ColumnRef>* group_by,
                                KeepMode keep_mode, ExecutionContext exec,
                                const ir::Expr* missing_filter = nullptr, bool drop_nan = false,
                                const ScalarRegistry* scalars = nullptr,
                                const ExternRegistry* externs = nullptr)
        : child_(std::move(child)),
          keys_(keys),
          count_(count),
          group_by_(group_by),
          keep_mode_(keep_mode),
          exec_(std::move(exec)),
          missing_filter_(missing_filter),
          drop_nan_(drop_nan),
          scalars_(scalars),
          externs_(externs),
          bulk_(group_by->empty() && !keys->empty() && count >= kBulkMinCount) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (emitted_) {
            return std::optional<Chunk>{};
        }

        while (true) {
            auto chunk_res = child_->next();
            if (!chunk_res.has_value()) {
                return std::unexpected(std::move(chunk_res.error()));
            }
            if (!chunk_res.value().has_value()) {
                break;
            }

            Table t = chunk_to_table(std::move(*chunk_res.value()));
            if (missing_filter_ != nullptr) {
                const auto* key = t.find_entry(keys_->front().name);
                if (bulk_ || key == nullptr || key->validity.poison != nullptr ||
                    (drop_nan_ && !std::holds_alternative<Column<double>>(*key->column))) {
                    auto filtered = filter_table(t, *missing_filter_, scalars_, externs_);
                    if (!filtered.has_value()) {
                        return std::unexpected(std::move(filtered.error()));
                    }
                    t = std::move(*filtered);
                }
            }
            if (!empty_template_.has_value()) {
                const std::vector<std::size_t> idx;
                empty_template_ = gather_rows(t, idx);
            }
            auto err = bulk_ ? accept_bulk(std::move(t)) : accept_chunk(std::move(t));
            if (err.has_value()) {
                return std::unexpected(std::move(*err));
            }
        }
        if (auto err = flush_pending(); err.has_value()) {
            return std::unexpected(std::move(*err));
        }

        emitted_ = true;
        if (!empty_template_.has_value()) {
            return std::optional<Chunk>{};
        }
        if (bulk_) {
            if (auto err = trim_bulk(); err.has_value()) {
                return std::unexpected(std::move(*err));
            }
            return std::optional<Chunk>{table_to_chunk(bulk_pieces_.empty()
                                                           ? empty_template_.value_or(Table{})
                                                           : std::move(bulk_pieces_.front()))};
        }
        return std::optional<Chunk>{table_to_chunk(build_output())};
    }

   private:
    struct MissingKeys {
        const ValidityBitmap* validity = nullptr;
        const double* nan_values = nullptr;

        [[nodiscard]] auto active() const -> bool {
            return validity != nullptr || nan_values != nullptr;
        }

        [[nodiscard]] auto excludes(std::size_t row) const -> bool {
            return (validity != nullptr && !(*validity)[row]) ||
                   (nan_values != nullptr && std::isnan(nan_values[row]));
        }
    };

    [[nodiscard]] auto missing_keys(const ColumnEntry& key) const -> MissingKeys {
        if (missing_filter_ == nullptr) {
            return {};
        }
        const auto* floats = drop_nan_ ? std::get_if<Column<double>>(key.column.get()) : nullptr;
        return {.validity = key.validity.has_value() ? &*key.validity : nullptr,
                .nan_values = floats != nullptr ? floats->data() : nullptr};
    }

    /// An ungrouped top-k fed many small chunks (a morsel pipeline emits
    /// ~13k-row chunks) would rank every row serially: each chunk is below
    /// the per-chunk fan-out floor. Such chunks are held, up to one row range
    /// per worker, and ranked as one batch across workers. A chunk that is
    /// large by itself goes straight to `process_chunk`, which splits it.
    auto accept_chunk(Table chunk) -> std::optional<std::string> {
        if (!batch_rows_.has_value()) {
            const std::size_t workers =
                group_by_->empty() && count_ > 0
                    ? group_barrier_worker_count(exec_, std::numeric_limits<std::size_t>::max())
                    : 0;
            batch_rows_ = workers >= 2 ? workers * exec_.parallel_min_rows : 0;
        }
        if (*batch_rows_ == 0 || (pending_.empty() && chunk.rows() >= *batch_rows_)) {
            return process_chunk(chunk);
        }
        pending_rows_ += chunk.rows();
        pending_.push_back(std::move(chunk));
        return pending_rows_ >= *batch_rows_ ? flush_pending() : std::nullopt;
    }

    /// Rank the held chunks: one heap per worker, which takes whole chunks
    /// in turn, merged into this one. Sequences are the serial ones, so as
    /// in the per-chunk split the winners do not depend on the schedule.
    auto flush_pending() -> std::optional<std::string> {
        std::vector<Table> pending = std::move(pending_);
        pending_.clear();
        pending_rows_ = 0;
        if (pending.size() <= 1) {
            return pending.empty() ? std::nullopt : process_chunk(pending.front());
        }
        struct Part {
            const Table* chunk = nullptr;
            std::vector<const ColumnEntry*> key_columns;
            std::vector<KeyCol> cols;
            std::size_t base = 0;
        };
        std::vector<Part> parts;
        parts.reserve(pending.size());
        std::size_t base = next_sequence_;
        bool in_place = true;
        for (const Table& chunk : pending) {
            Part part{.chunk = &chunk, .key_columns = {}, .cols = {}, .base = base};
            base += chunk.rows();
            part.key_columns.reserve(keys_->size());
            for (const auto& key : *keys_) {
                const auto* column = chunk.find_entry(key.name);
                if (column == nullptr) {
                    return "order column not found: " + key.name +
                           " (available: " + format_columns(chunk) + ")";
                }
                part.key_columns.push_back(column);
            }
            auto cols = order_key_cols(part.key_columns);
            if (!cols.has_value()) {
                in_place = false;
                break;
            }
            part.cols = std::move(*cols);
            parts.push_back(std::move(part));
        }
        if (!in_place) {
            for (const Table& chunk : pending) {
                if (auto err = process_chunk(chunk); err.has_value()) {
                    return err;
                }
            }
            return std::nullopt;
        }
        const std::size_t workers = std::min(parts.size(), process_worker_pool().size());
        std::vector<std::vector<Entry>> local(workers);
        std::atomic<std::size_t> next_part{0};
        auto batch = process_worker_pool().submit(workers, [&](std::size_t r) {
            std::vector<Entry>& heap = local[r];
            for (std::size_t p = next_part.fetch_add(1); p < parts.size();
                 p = next_part.fetch_add(1)) {
                const Part& part = parts[p];
                const std::size_t rows = part.chunk->rows();
                RankedHeap ranked{.heap = &heap,
                                  .rank = FastRank::make(part.key_columns, *keys_,
                                                         keep_mode_ == KeepMode::First)};
                ranked.reload(count_);
                const auto missing = part.key_columns.empty()
                                         ? MissingKeys{}
                                         : missing_keys(*part.key_columns.front());
                for (std::size_t row = 0; row < rows; ++row) {
                    if (missing.excludes(row)) {
                        continue;
                    }
                    const std::size_t sequence = part.base + row;
                    if (heap.size() == count_ &&
                        !(ranked.loaded ? ranked.rank->preferred(row, sequence)
                                        : row_preferred(part.cols, row, sequence, heap.front()))) {
                        continue;
                    }
                    Entry entry;
                    entry.key.values.reserve(keys_->size());
                    for (const auto* column : part.key_columns) {
                        push_key_value(entry.key, *column, row);
                    }
                    entry.sequence = sequence;
                    entry.row = snapshot_row(*part.chunk, row);
                    push_entry(heap, std::move(entry));
                    ranked.reload(count_);
                }
            }
        });
        batch.wait();
        next_sequence_ = base;
        for (auto& heap : local) {
            for (auto& entry : heap) {
                if (heap_.size() == count_ && !entry_preferred(entry, heap_.front())) {
                    continue;
                }
                push_entry(heap_, std::move(entry));
            }
        }
        return std::nullopt;
    }

    struct RowSnapshot {
        std::vector<ScalarValue> values;
        std::vector<uint8_t> valid;
    };

    struct Entry {
        Key key;
        std::size_t sequence = 0;
        RowSnapshot row;
    };

    struct GroupState {
        std::vector<Entry> heap;
    };

    static auto snapshot_row(const Table& chunk, std::size_t row) -> RowSnapshot {
        RowSnapshot snapshot;
        snapshot.values.reserve(chunk.columns.size());
        snapshot.valid.reserve(chunk.columns.size());
        for (const auto& column : chunk.columns) {
            snapshot.values.push_back(scalar_from_column(*column.column, row));
            snapshot.valid.push_back(
                column.validity.has_value() ? static_cast<uint8_t>((*column.validity)[row]) : 1U);
        }
        return snapshot;
    }

    [[nodiscard]] auto row_comes_first(const Entry& lhs, const Entry& rhs) const -> bool {
        for (std::size_t i = 0; i < lhs.key.values.size(); ++i) {
            // A null sorts after every value under asc and desc alike, as
            // `order` puts it (before, under `*_nulls_first`); two nulls tie. A
            // null slot's value is undefined.
            const bool lhs_null = lhs.key.is_null(i);
            const bool rhs_null = rhs.key.is_null(i);
            if (lhs_null != rhs_null) {
                return (*keys_)[i].nulls_first ? lhs_null : rhs_null;
            }
            if (lhs_null) {
                continue;
            }
            const int cmp = compare_scalar_for_order(lhs.key.values[i], rhs.key.values[i]);
            if (cmp == 0) {
                continue;
            }
            return (*keys_)[i].ascending ? (cmp < 0) : (cmp > 0);
        }
        return lhs.sequence < rhs.sequence;
    }

    /// The order keys resolved for in-place reads, or nullopt when one has a
    /// type `KeyCol` does not read or a Decimal, whose order compares scales.
    [[nodiscard]] static auto order_key_cols(const std::vector<const ColumnEntry*>& key_columns)
        -> std::optional<std::vector<KeyCol>> {
        std::vector<KeyCol> cols;
        cols.reserve(key_columns.size());
        for (const auto* column : key_columns) {
            auto col = make_key_col(*column);
            if (!col.has_value() || col->kind == KeyCol::Kind::Dec) {
                return std::nullopt;
            }
            cols.push_back(*col);
        }
        return cols;
    }

    /// `compare_scalar_for_order(row's value, value)` for key `col`'s
    /// non-null cell at `row`, read where it sits.
    [[nodiscard]] static auto compare_row_for_order(const KeyCol& col, std::size_t row,
                                                    const ScalarValue& value) -> int {
        const auto three_way = [](const auto& lhs, const auto& rhs) -> int {
            return lhs < rhs ? -1 : (rhs < lhs ? 1 : 0);
        };
        switch (col.kind) {
            case KeyCol::Kind::Int64:
                return three_way(col.i64[row], std::get<std::int64_t>(value));
            case KeyCol::Kind::Double:
                return order_compare_double(col.f64[row], std::get<double>(value));
            case KeyCol::Kind::Bool:
                return three_way((*col.boolean)[row], std::get<bool>(value));
            case KeyCol::Kind::Date:
                return three_way(col.date[row].days, std::get<Date>(value).days);
            case KeyCol::Kind::Ts:
                return three_way(col.ts[row].nanos, std::get<Timestamp>(value).nanos);
            case KeyCol::Kind::Str:
            case KeyCol::Kind::Cat:
                return three_way(col.text(row), std::string_view{std::get<std::string>(value)});
            case KeyCol::Kind::Dec:
                break;
        }
        invariant_violation("ChunkedOrderedLimitOperator: Decimal key read in place");
    }

    /// `entry_preferred(row's entry, rhs)` without boxing the row: the row at
    /// `row`, numbered `sequence`, against a heap entry.
    [[nodiscard]] auto row_preferred(const std::vector<KeyCol>& cols, std::size_t row,
                                     std::size_t sequence, const Entry& rhs) const -> bool {
        bool row_first = sequence < rhs.sequence;
        for (std::size_t i = 0; i < cols.size(); ++i) {
            // As row_comes_first: a null sorts last under asc and desc alike
            // (first under `*_nulls_first`).
            const bool row_null = cols[i].is_null(row);
            const bool rhs_null = rhs.key.is_null(i);
            if (row_null != rhs_null) {
                row_first = (*keys_)[i].nulls_first ? row_null : rhs_null;
                break;
            }
            if (row_null) {
                continue;
            }
            const int cmp = compare_row_for_order(cols[i], row, rhs.key.values[i]);
            if (cmp != 0) {
                row_first = (*keys_)[i].ascending ? (cmp < 0) : (cmp > 0);
                break;
            }
        }
        return keep_mode_ == KeepMode::First ? row_first : !row_first;
    }

    /// `row_preferred` against one heap's worst entry, for keys that are all
    /// fixed-width with no nulls: the entry is decoded once into plain
    /// numbers, and a row reads its keys straight from their buffers. The
    /// generic test re-dispatches on each key's variant and reads an Int64
    /// through `IntegerView` and a Bool through `operator[]` per row; on a
    /// top 100 over 2M filtered rows it was 17% of the query's CPU.
    class FastRank {
       public:
        /// Nullopt when a key is nullable or not fixed-width.
        static auto make(const std::vector<const ColumnEntry*>& columns,
                         const std::vector<ir::OrderKey>& keys, bool keep_first)
            -> std::optional<FastRank> {
            FastRank rank;
            rank.keep_first_ = keep_first;
            rank.keys_.reserve(columns.size());
            for (std::size_t i = 0; i < columns.size(); ++i) {
                const ColumnEntry& entry = *columns[i];
                if (entry.validity.has_value()) {
                    return std::nullopt;
                }
                Key key{.ascending = keys[i].ascending, .nulls_first = keys[i].nulls_first};
                const ColumnValue& column = *entry.column;
                if (const auto* ints = std::get_if<Column<std::int64_t>>(&column)) {
                    key.kind = ints->is_compact_int32() ? Kind::I32 : Kind::I64;
                    key.values = ints->is_compact_int32()
                                     ? static_cast<const void*>(ints->compact_int32_data())
                                     : static_cast<const void*>(ints->data());
                } else if (const auto* doubles = std::get_if<Column<double>>(&column)) {
                    key.kind = Kind::F64;
                    key.values = doubles->data();
                } else if (const auto* flags = std::get_if<Column<bool>>(&column)) {
                    key.kind = Kind::Bool;
                    key.values = flags->buffer_data();
                    key.bit_offset = flags->buffer_offset();
                } else if (const auto* dates = std::get_if<Column<Date>>(&column)) {
                    key.kind = Kind::Date;
                    key.values = dates->data();
                } else if (const auto* stamps = std::get_if<Column<Timestamp>>(&column)) {
                    key.kind = Kind::Ts;
                    key.values = stamps->data();
                } else {
                    return std::nullopt;
                }
                rank.keys_.push_back(key);
            }
            rank.ints_.resize(rank.keys_.size());
            rank.doubles_.resize(rank.keys_.size());
            rank.nulls_.resize(rank.keys_.size());
            return rank;
        }

        /// Take `front` as the entry rows are tested against. False when one
        /// of its values is not of its key's type; the caller then keeps to
        /// `row_preferred`.
        auto load(const Entry& front) -> bool {
            for (std::size_t i = 0; i < keys_.size(); ++i) {
                nulls_[i] = front.key.is_null(i) ? 1U : 0U;
                if (nulls_[i] != 0U) {
                    continue;
                }
                const ScalarValue& value = front.key.values[i];
                bool typed = false;
                switch (keys_[i].kind) {
                    case Kind::I64:
                    case Kind::I32:
                        if (const auto* v = std::get_if<std::int64_t>(&value)) {
                            ints_[i] = *v;
                            typed = true;
                        }
                        break;
                    case Kind::F64:
                        if (const auto* v = std::get_if<double>(&value)) {
                            doubles_[i] = *v;
                            typed = true;
                        }
                        break;
                    case Kind::Bool:
                        if (const auto* v = std::get_if<bool>(&value)) {
                            ints_[i] = *v ? 1 : 0;
                            typed = true;
                        }
                        break;
                    case Kind::Date:
                        if (const auto* v = std::get_if<Date>(&value)) {
                            ints_[i] = v->days;
                            typed = true;
                        }
                        break;
                    case Kind::Ts:
                        if (const auto* v = std::get_if<Timestamp>(&value)) {
                            ints_[i] = v->nanos;
                            typed = true;
                        }
                        break;
                }
                if (!typed) {
                    return false;
                }
            }
            sequence_ = front.sequence;
            return true;
        }

        /// Whether `row` (numbered `sequence`) beats the loaded entry.
        [[nodiscard]] auto preferred(std::size_t row, std::size_t sequence) const -> bool {
            bool row_first = sequence < sequence_;
            for (std::size_t i = 0; i < keys_.size(); ++i) {
                const Key& key = keys_[i];
                if (nulls_[i] != 0U) {
                    // This row's key is never null; the entry's null sorts last
                    // (first under `*_nulls_first`).
                    row_first = !key.nulls_first;
                    break;
                }
                int cmp = 0;
                if (key.kind == Kind::F64) {
                    cmp = order_compare_double(static_cast<const double*>(key.values)[row],
                                               doubles_[i]);
                } else {
                    const std::int64_t value = int_at(key, row);
                    cmp = value < ints_[i] ? -1 : (ints_[i] < value ? 1 : 0);
                }
                if (cmp != 0) {
                    row_first = key.ascending ? (cmp < 0) : (cmp > 0);
                    break;
                }
            }
            return keep_first_ ? row_first : !row_first;
        }

       private:
        enum class Kind : std::uint8_t { I64, I32, F64, Bool, Date, Ts };
        struct Key {
            Kind kind = Kind::I64;
            const void* values = nullptr;
            std::size_t bit_offset = 0;  ///< Bool: the bitmap's first bit
            bool ascending = true;
            bool nulls_first = false;
        };

        [[nodiscard]] static auto int_at(const Key& key, std::size_t row) -> std::int64_t {
            switch (key.kind) {
                case Kind::I64:
                    return static_cast<const std::int64_t*>(key.values)[row];
                case Kind::I32:
                    return static_cast<const std::int32_t*>(key.values)[row];
                case Kind::Bool: {
                    const std::size_t bit = key.bit_offset + row;
                    return (static_cast<const std::uint8_t*>(key.values)[bit / 8] >> (bit % 8)) &
                           1U;
                }
                case Kind::Date:
                    return static_cast<const Date*>(key.values)[row].days;
                case Kind::Ts:
                    return static_cast<const Timestamp*>(key.values)[row].nanos;
                case Kind::F64:
                    break;
            }
            return 0;
        }

        std::vector<Key> keys_;
        std::vector<std::int64_t> ints_;
        std::vector<double> doubles_;
        std::vector<std::uint8_t> nulls_;
        std::size_t sequence_ = 0;
        bool keep_first_ = true;
    };

    /// A worker's heap with its `FastRank`, if the keys allow one, kept loaded
    /// with the heap's worst entry once the heap is full.
    struct RankedHeap {
        std::vector<Entry>* heap = nullptr;
        std::optional<FastRank> rank;
        bool loaded = false;

        void reload(std::size_t count) {
            loaded = rank.has_value() && heap->size() == count && rank->load(heap->front());
        }
    };

    [[nodiscard]] auto entry_preferred(const Entry& lhs, const Entry& rhs) const -> bool {
        return keep_mode_ == KeepMode::First ? row_comes_first(lhs, rhs)
                                             // NOLINTNEXTLINE(readability-suspicious-call-argument)
                                             : row_comes_first(rhs, lhs);
    }

    /// Three-way key compare for the typed heaps: the Float64 order for a
    /// double (every NaN ties and sorts last ascending), `<` otherwise. One
    /// call per input row, so it keeps the old `==`-then-`<` cost.
    template <typename T>
    [[nodiscard]] static auto key_compare(const T& lhs, const T& rhs) -> int {
        if constexpr (std::is_same_v<T, double>) {
            return order_compare_double(lhs, rhs);
        } else {
            return lhs < rhs ? -1 : (rhs < lhs ? 1 : 0);
        }
    }

    template <typename T>
    [[nodiscard]] auto single_key_better(const T& lhs, std::size_t lhs_sequence, const Entry& rhs,
                                         bool ascending) const -> bool {
        // Neither side is null: a chunk with a null key takes the boxed path,
        // and so does every chunk after it (`saw_null_key_`), whose heap may
        // then hold the null entries this test does not rank.
        const auto* rhs_key = std::get_if<T>(&rhs.key.values.front());
        if (rhs_key == nullptr) {
            invariant_violation("ChunkedOrderedLimitOperator: single-key type mismatch");
        }
        const int cmp = key_compare(lhs, *rhs_key);
        if (cmp == 0) {
            return keep_mode_ == KeepMode::First ? (lhs_sequence < rhs.sequence)
                                                 : (rhs.sequence < lhs_sequence);
        }
        const bool lhs_first = ascending ? cmp < 0 : cmp > 0;
        return keep_mode_ == KeepMode::First ? lhs_first : !lhs_first;
    }

    /// The bulk path: an ungrouped top-k of many rows.
    ///
    /// The heaps box every row they take, and copy the winners out cell by
    /// cell. For a hundred rows that is nothing; `order u, head 200000` over 2M
    /// rows took fourteen times as long as sorting them all. Here rows are held
    /// as tables instead. Each time enough have come in, their keys are sorted
    /// beside a row number and the best `count_` rows gathered, so what is held
    /// stays within a few times the output. The worst row kept is then a bound
    /// that most later rows fail in place.
    ///
    /// Both sorts are stable and held rows precede newer ones, so ties break by
    /// arrival, as in the heaps.
    static constexpr std::size_t kBulkMinCount = 4096;

    /// The held rows at which they are cut back to the best `count_`.
    [[nodiscard]] auto bulk_block_rows() const -> std::size_t {
        constexpr std::size_t kMinRows = std::size_t{1} << 18;
        constexpr std::size_t kPerWinner = 4;
        return count_ > std::numeric_limits<std::size_t>::max() / kPerWinner
                   ? std::numeric_limits<std::size_t>::max()
                   : std::max(count_ * kPerWinner, kMinRows);
    }

    [[nodiscard]] auto find_key_columns(const Table& table) const
        -> std::expected<std::vector<const ColumnEntry*>, std::string> {
        std::vector<const ColumnEntry*> columns;
        columns.reserve(keys_->size());
        for (const auto& key : *keys_) {
            const auto* column = table.find_entry(key.name);
            if (column == nullptr) {
                return std::unexpected("order column not found: " + key.name +
                                       " (available: " + format_columns(table) + ")");
            }
            columns.push_back(column);
        }
        return columns;
    }

    auto accept_bulk(Table chunk) -> std::optional<std::string> {
        if (chunk.rows() == 0) {
            return std::nullopt;
        }
        const auto key_columns = find_key_columns(chunk);
        if (!key_columns.has_value()) {
            return key_columns.error();
        }
        if (bulk_bound_.has_value()) {
            const auto rows = rows_within(*key_columns, 0, chunk.rows(), *bulk_bound_);
            if (rows.empty()) {
                return std::nullopt;
            }
            if (rows.size() < chunk.rows()) {
                chunk = permute_table_rows(chunk, rows, {}, exec_);
            }
        }
        bulk_rows_ += chunk.rows();
        bulk_pieces_.push_back(std::move(chunk));
        bulk_trimmed_ = false;
        return bulk_rows_ >= bulk_block_rows() ? trim_bulk() : std::nullopt;
    }

    /// Cut the held rows back to the best `count_`, in order.
    auto trim_bulk() -> std::optional<std::string> {
        if (bulk_trimmed_ || bulk_pieces_.empty()) {
            return std::nullopt;
        }
        Table held;
        if (bulk_pieces_.size() == 1) {
            held = std::move(bulk_pieces_.front());
        } else {
            std::vector<Chunk> chunks;
            chunks.reserve(bulk_pieces_.size());
            for (auto& piece : bulk_pieces_) {
                chunks.push_back(table_to_chunk(std::move(piece)));
            }
            auto table = materialize_operator(std::make_unique<ChunkListSource>(std::move(chunks)));
            if (!table.has_value()) {
                return std::move(table.error());
            }
            held = std::move(*table);
        }
        bulk_pieces_.clear();
        const auto best = best_rows(held);
        if (!best.has_value()) {
            return best.error();
        }
        Table kept = permute_table_rows(held, *best, *keys_, exec_);
        bulk_rows_ = kept.rows();
        if (bulk_rows_ == count_) {
            const auto key_columns = find_key_columns(kept);
            if (!key_columns.has_value()) {
                return key_columns.error();
            }
            bulk_bound_ = bound_at(*key_columns, worst_of(bulk_rows_));
        }
        bulk_pieces_.push_back(std::move(kept));
        bulk_trimmed_ = true;
        return std::nullopt;
    }

    /// Where the worst of `size` winners in output order sits: a `tail` keeps
    /// the end of the order, so its first row is the one to beat.
    [[nodiscard]] auto worst_of(std::size_t size) const -> std::size_t {
        return keep_mode_ == KeepMode::First ? size - 1 : 0;
    }

    /// Row `row`'s keys as an entry that every row tested against it follows.
    [[nodiscard]] static auto bound_at(const std::vector<const ColumnEntry*>& key_columns,
                                       std::size_t row) -> Entry {
        Entry entry;
        entry.key.values.reserve(key_columns.size());
        for (const auto* column : key_columns) {
            push_key_value(entry.key, *column, row);
        }
        return entry;
    }

    /// The rows of [begin, end) that beat `bound`, a row that came before them,
    /// in input order. All of them when a key cannot be read in place.
    [[nodiscard]] auto rows_within(const std::vector<const ColumnEntry*>& key_columns,
                                   std::size_t begin, std::size_t end, const Entry& bound) const
        -> std::vector<std::size_t> {
        const std::size_t rows = end - begin;
        const auto cols = order_key_cols(key_columns);
        if (!cols.has_value()) {
            std::vector<std::size_t> all(rows);
            // NOLINTNEXTLINE(modernize-use-ranges): Apple libc++ does not provide ranges::iota.
            std::iota(all.begin(), all.end(), begin);
            return all;
        }
        auto rank = FastRank::make(key_columns, *keys_, keep_mode_ == KeepMode::First);
        const bool ranked = rank.has_value() && rank->load(bound);
        const std::size_t after = bound.sequence + 1;
        const std::size_t workers =
            std::max<std::size_t>(1, group_barrier_worker_count(exec_, rows));
        const std::size_t grain = (rows + workers - 1) / workers;
        std::vector<std::vector<std::size_t>> parts(workers);
        const auto scan = [&](std::size_t w) {
            std::vector<std::size_t> found;
            const std::size_t last = begin + std::min(rows, (w + 1) * grain);
            for (std::size_t row = begin + std::min(rows, w * grain); row < last; ++row) {
                if (ranked ? rank->preferred(row, after)
                           : row_preferred(*cols, row, after, bound)) {
                    found.push_back(row);
                }
            }
            parts[w] = std::move(found);
        };
        if (workers < 2) {
            scan(0);
            return std::move(parts.front());
        }
        auto batch = process_worker_pool().submit(workers, scan);
        batch.wait();
        std::size_t total = 0;
        for (const auto& part : parts) {
            total += part.size();
        }
        std::vector<std::size_t> out;
        out.reserve(total);
        for (const auto& part : parts) {
            out.insert(out.end(), part.begin(), part.end());
        }
        return out;
    }

    /// The best `count_` rows of `table`, in output order.
    [[nodiscard]] auto best_rows(const Table& table) const
        -> std::expected<std::vector<std::size_t>, std::string> {
        const auto key_columns = find_key_columns(table);
        if (!key_columns.has_value()) {
            return std::unexpected(key_columns.error());
        }
        Table keys;
        for (std::size_t i = 0; i < keys_->size(); ++i) {
            if (keys.find_entry((*keys_)[i].name) == nullptr) {
                keys.add_column_from((*keys_)[i].name, *(*key_columns)[i]);
            }
        }
        const std::size_t rows = table.rows();
        const std::size_t block = bulk_block_rows();
        constexpr std::size_t kMinBlocks = 4;
        if (rows / kMinBlocks < block || !order_key_cols(*key_columns).has_value()) {
            return sort_best(std::move(keys));
        }
        // Many times the block: the best rows of the first block bound the
        // rest, and only the rows within that bound are sorted.
        std::vector<std::size_t> candidates(block);
        // NOLINTNEXTLINE(modernize-use-ranges): Apple libc++ does not provide ranges::iota.
        std::iota(candidates.begin(), candidates.end(), std::size_t{0});
        auto first = sort_best(permute_table_rows(keys, candidates, {}, exec_));
        if (!first.has_value()) {
            return first;
        }
        const Entry bound = bound_at(*key_columns, (*first)[worst_of(first->size())]);
        const auto rest = rows_within(*key_columns, block, rows, bound);
        // Equal keys among the first are in arrival order, as the sort needs them.
        candidates = std::move(*first);
        candidates.insert(candidates.end(), rest.begin(), rest.end());
        auto best = sort_best(permute_table_rows(keys, candidates, {}, exec_));
        if (best.has_value()) {
            for (auto& row : *best) {
                row = candidates[row];
            }
        }
        return best;
    }

    /// The best `count_` rows of `keys`, a table of the order keys alone, by a
    /// stable sort of all of them.
    [[nodiscard]] auto sort_best(Table keys) const
        -> std::expected<std::vector<std::size_t>, std::string> {
        const std::size_t rows = keys.rows();
        std::string row_name = "__ibex_topk_row";
        while (keys.find_entry(row_name) != nullptr) {
            row_name += '_';
        }
        if (rows < std::numeric_limits<std::int32_t>::max()) {
            keys.add_column(row_name, shared_row_ids(rows));
        } else {
            Column<std::int64_t> ids;
            ids.reserve(rows);
            for (std::size_t row = 0; row < rows; ++row) {
                ids.push_back(static_cast<std::int64_t>(row));
            }
            keys.add_column(row_name, std::move(ids));
        }
        const auto sorted = order_table(keys, *keys_, exec_);
        if (!sorted.has_value()) {
            return std::unexpected(sorted.error());
        }
        const auto& ids = std::get<Column<std::int64_t>>(*sorted->find(row_name));
        const auto view = ids.integer_view();
        const std::size_t take = std::min(count_, rows);
        const std::size_t begin = keep_mode_ == KeepMode::First ? 0 : rows - take;
        std::vector<std::size_t> best(take);
        for (std::size_t i = 0; i < take; ++i) {
            best[i] = static_cast<std::size_t>(view[begin + i]);
        }
        return best;
    }

    auto push_entry(Entry entry) -> void { push_entry(heap_, std::move(entry)); }

    auto push_entry(std::vector<Entry>& heap, Entry entry) const -> void {
        if (heap.size() < count_) {
            heap.push_back(std::move(entry));
            std::ranges::push_heap(
                heap, [&](const Entry& a, const Entry& b) { return entry_preferred(a, b); });
            return;
        }

        std::ranges::pop_heap(
            heap, [&](const Entry& a, const Entry& b) { return entry_preferred(a, b); });
        heap.back() = std::move(entry);
        std::ranges::push_heap(
            heap, [&](const Entry& a, const Entry& b) { return entry_preferred(a, b); });
    }

    // Resolves this row's group heap without boxing a Key (a heap-allocated
    // vector of ScalarValue) on every row: group_key_cols reads column
    // storage in place, and group_index_ probes a dense gid by hash, only
    // building a boxed Key the first time a group is seen. With a few hundred
    // distinct groups over millions of rows (e.g. `by symbol`), that turns the
    // per-row cost from an allocation + string hash into a hash-and-compare
    // over existing memory. Only called when group_by_ is non-empty — the
    // ungrouped case stays a direct `&heap_` at the call site so it never pays
    // for a function call it doesn't need.
    auto resolve_group_heap(const Table& chunk, const std::vector<KeyCol>& group_key_cols,
                            std::size_t row) -> std::vector<Entry>* {
        // Fast path: single Categorical key, non-null row. A null carries no
        // meaningful code, and the generic index already folds every null into
        // one group, so nulls stay on the slow path rather than being memoed.
        if (!cat_gid_memo_.empty() && !group_key_cols.front().is_null(row)) {
            const auto code = static_cast<std::size_t>(group_key_cols.front().cat->code_at(row));
            if (code < cat_gid_memo_.size()) {
                std::uint32_t& slot = cat_gid_memo_[code];
                if (slot == kNoCatGid) {
                    slot = resolve_group_slow(chunk, group_key_cols, row);
                }
                return &group_states_[slot].heap;
            }
        }
        return &group_states_[resolve_group_slow(chunk, group_key_cols, row)].heap;
    }

    auto resolve_group_slow(const Table& chunk, const std::vector<KeyCol>& group_key_cols,
                            std::size_t row) -> std::uint32_t {
        return group_index_.find_or_insert(group_keys_, group_key_cols, row, [&] {
            Key key;
            key.values.reserve(group_by_->size());
            for (const auto& ref : *group_by_) {
                const auto* entry = chunk.find_entry(ref.name);
                push_key_value(key, *entry, row);
            }
            group_keys_.push_back(std::move(key));
            group_states_.emplace_back();
            return static_cast<std::uint32_t>(group_states_.size() - 1);
        });
    }

    template <typename T>
    auto process_single_key_chunk(const Table& chunk, const Column<T>& key_column, bool ascending,
                                  const std::vector<KeyCol>& group_key_cols,
                                  const std::vector<const ColumnEntry*>& key_columns)
        -> std::optional<std::string> {
        // The key's physical values, resolved once. A compact Int64 key is read
        // as its Int32 values and widened per row: through IntegerView it tested
        // the width per element, and widening the column first cost top-k +22%.
        // An explicit second instantiation, not a generic lambda: Clang 18 drops
        // member-template instantiations reached through nested generic lambdas.
        if constexpr (std::is_same_v<T, std::int64_t>) {
            if (key_column.is_compact_int32()) {
                return process_single_key_values(chunk, key_column, key_column.compact_int32_data(),
                                                 ascending, group_key_cols, key_columns);
            }
        }
        if constexpr (is_dense_column_v<Column<T>>) {
            return process_single_key_values(chunk, key_column, key_column.data(), ascending,
                                             group_key_cols, key_columns);
        } else {
            // `Column<bool>` is bit-packed and has no dense buffer; it keeps
            // the indexed read and never reads `key_values`.
            return process_single_key_values(chunk, key_column, static_cast<const T*>(nullptr),
                                             ascending, group_key_cols, key_columns);
        }
    }

    template <typename T, typename Value>
    auto process_single_key_values(const Table& chunk, const Column<T>& key_column,
                                   const Value* key_values, bool ascending,
                                   const std::vector<KeyCol>& group_key_cols,
                                   const std::vector<const ColumnEntry*>& key_columns)
        -> std::optional<std::string> {
        // A null cell holds its type's zero, and the typed heaps below compare
        // raw values, so they would rank a null as a zero instead of last. The
        // POD heaps flag a null themselves (they hold their own storage, which
        // a later chunk must keep feeding); every other typed branch shares
        // the Entry heaps with the boxed path, which carries the null.
        // One reference, so the check and the dereference are visibly the
        // same optional (bugprone-unchecked-optional-access).
        const std::optional<ValidityBitmap>& key_bitmap = key_columns.front()->validity;
        const auto missing = missing_keys(*key_columns.front());
        const ValidityBitmap* key_validity =
            missing_filter_ == nullptr && key_bitmap.has_value() ? &*key_bitmap : nullptr;
        // `chunk.rows()` is a std::visit over the column variant, and this loop
        // runs once per input row — it measured as ~15% of a top-k query while
        // sitting in the loop CONDITION. `key_column[row]` likewise re-tests
        // for adopted (Arrow) storage on every element. Resolve both once.
        const std::size_t rows = chunk.rows();
        // Every T reaching here is trivially copyable.
        auto key_at = [&](std::size_t r) -> T {
            if constexpr (is_dense_column_v<Column<T>>) {
                return static_cast<T>(key_values[r]);
            } else {
                return key_column[r];
            }
        };
        if constexpr (!std::is_same_v<T, bool>) {
            if (!group_by_->empty() && count_ <= kPodMaxCount) {
                using K = std::conditional_t<std::is_same_v<T, double>, double, std::int64_t>;
                return process_grouped_pod<K>(
                    chunk,
                    [&](std::size_t r) -> K {
                        if constexpr (std::is_same_v<T, Date>) {
                            return key_at(r).days;
                        } else if constexpr (std::is_same_v<T, Timestamp>) {
                            return key_at(r).nanos;
                        } else {
                            return key_at(r);
                        }
                    },
                    ascending, group_key_cols, rows, key_validity, missing);
            }
        }
        // A null key ranks by its null-ness, which only the boxed path's
        // Entry comparisons do; once one has entered the heaps, a later chunk
        // without nulls could meet it at the heap's front, so it stays boxed
        // too. Testing for it per row instead cost a top 100 by price 5%.
        if (key_validity != nullptr || saw_null_key_) {
            saw_null_key_ = true;
            return process_boxed_chunk(chunk, key_columns, group_key_cols);
        }
        // Grouped by one Categorical key with no nulls, across workers: each
        // fixed row range keeps a heap per dictionary code, then per code the
        // range heaps merge into that group's heap. The output is sorted by
        // (key, sequence) at the end, so which group a winner sits in first
        // does not matter, and a group's winners -- its top k under that strict
        // order -- do not depend on the merge order.
        constexpr std::size_t kMaxRangeCodeHeaps = std::size_t{1} << 16;
        const std::size_t group_workers = group_by_->size() == 1 && !cat_gid_memo_.empty() &&
                                                  group_key_cols.front().validity == nullptr
                                              ? group_barrier_worker_count(exec_, rows)
                                              : 0;
        if (group_workers >= 2 && group_workers * cat_gid_memo_.size() <= kMaxRangeCodeHeaps) {
            const auto& cat = *group_key_cols.front().cat;
            const std::size_t dict = cat_gid_memo_.size();
            constexpr std::size_t kNoRow = std::numeric_limits<std::size_t>::max();
            const std::size_t base = next_sequence_;
            const std::size_t grain = (rows + group_workers - 1) / group_workers;
            std::vector<std::vector<std::vector<Entry>>> local(group_workers);
            std::vector<std::vector<std::size_t>> sample(group_workers);
            auto batch = process_worker_pool().submit(group_workers, [&](std::size_t r) {
                auto& heaps = local[r];
                auto& first_row = sample[r];
                heaps.resize(dict);
                first_row.assign(dict, kNoRow);
                const std::size_t begin = std::min(rows, r * grain);
                const std::size_t end = std::min(rows, begin + grain);
                for (std::size_t row = begin; row < end; ++row) {
                    if (missing.excludes(row)) {
                        continue;
                    }
                    const auto code = static_cast<std::size_t>(cat.code_at(row));
                    std::vector<Entry>& heap = heaps[code];
                    if (first_row[code] == kNoRow) {
                        first_row[code] = row;
                    }
                    const std::size_t sequence = base + row;
                    const T key = key_at(row);
                    if (heap.size() == count_ &&
                        !single_key_better(key, sequence, heap.front(), ascending)) {
                        continue;
                    }
                    Entry entry;
                    entry.key.values.reserve(1);
                    entry.key.values.emplace_back(key);
                    entry.sequence = sequence;
                    entry.row = snapshot_row(chunk, row);
                    push_entry(heap, std::move(entry));
                }
            });
            batch.wait();
            next_sequence_ += rows;
            for (std::size_t code = 0; code < dict; ++code) {
                std::size_t any_row = kNoRow;
                for (std::size_t r = 0; r < group_workers && any_row == kNoRow; ++r) {
                    any_row = sample[r][code];
                }
                if (any_row == kNoRow) {
                    continue;
                }
                std::vector<Entry>* heap = resolve_group_heap(chunk, group_key_cols, any_row);
                for (std::size_t r = 0; r < group_workers; ++r) {
                    for (auto& entry : local[r][code]) {
                        if (heap->size() == count_ && !entry_preferred(entry, heap->front())) {
                            continue;
                        }
                        push_entry(*heap, std::move(entry));
                    }
                }
            }
            return std::nullopt;
        }

        // Ungrouped ranges share the same ranking loop, whether they run
        // directly or on workers. Their sequence numbers refer to source rows.
        if (group_by_->empty()) {
            const std::size_t base = next_sequence_;
            const bool keep_first = keep_mode_ == KeepMode::First;
            const bool prefer_lower = ascending == keep_first;
            const auto rank_range = [&]<bool DropNaN>(std::vector<Entry>& heap, std::size_t begin,
                                                      std::size_t end) {
                T bound{};
                if constexpr (DropNaN) {
                    if (heap.size() == count_) {
                        bound = std::get<T>(heap.front().key.values.front());
                    }
                }
                for (std::size_t row = begin; row < end; ++row) {
                    const T key = key_at(row);
                    const std::size_t sequence = base + row;
                    if (heap.size() == count_) {
                        if constexpr (DropNaN) {
                            // IEEE comparisons reject NaN. Equal challengers
                            // arrive later, so only a tail replaces on ties.
                            const bool better = prefer_lower ? key < bound : key > bound;
                            if (!better && (keep_first || key != bound)) {
                                continue;
                            }
                        } else if (!single_key_better(key, sequence, heap.front(), ascending)) {
                            continue;
                        }
                    }
                    if (missing.excludes(row)) {
                        continue;
                    }
                    Entry entry;
                    entry.key.values.reserve(1);
                    entry.key.values.emplace_back(key);
                    entry.sequence = sequence;
                    entry.row = snapshot_row(chunk, row);
                    push_entry(heap, std::move(entry));
                    if constexpr (DropNaN) {
                        bound = std::get<T>(heap.front().key.values.front());
                    }
                }
            };
            const auto rank = [&](std::vector<Entry>& heap, std::size_t begin, std::size_t end) {
                if constexpr (std::is_same_v<T, double>) {
                    if (drop_nan_) {
                        rank_range.template operator()<true>(heap, begin, end);
                        return;
                    }
                }
                rank_range.template operator()<false>(heap, begin, end);
            };
            next_sequence_ += rows;
            const std::size_t workers = group_barrier_worker_count(exec_, rows);
            if (workers < 2) {
                rank(heap_, 0, rows);
                return std::nullopt;
            }
            const std::size_t grain = (rows + workers - 1) / workers;
            std::vector<std::vector<Entry>> local(workers);
            auto batch = process_worker_pool().submit(workers, [&](std::size_t r) {
                const std::size_t begin = std::min(rows, r * grain);
                rank(local[r], begin, std::min(rows, begin + grain));
            });
            batch.wait();
            for (auto& heap : local) {
                for (auto& entry : heap) {
                    if (heap_.size() == count_ && !entry_preferred(entry, heap_.front())) {
                        continue;
                    }
                    push_entry(heap_, std::move(entry));
                }
            }
            return std::nullopt;
        }
        for (std::size_t row = 0; row < rows; ++row) {
            const std::size_t sequence = next_sequence_++;
            if (missing.excludes(row)) {
                continue;
            }
            const T key = key_at(row);
            auto* heap = resolve_group_heap(chunk, group_key_cols, row);
            if (heap->size() == count_ &&
                !single_key_better(key, sequence, heap->front(), ascending)) {
                continue;
            }

            Entry entry;
            entry.key.values.reserve(1);
            entry.key.values.emplace_back(key);
            entry.sequence = sequence;
            entry.row = snapshot_row(chunk, row);
            push_entry(*heap, std::move(entry));
        }
        return std::nullopt;
    }

    // ── Grouped top-k over one order key, in flat POD heaps ─────────────────
    //
    // `order { v }, head k, by g` (h2o q8: two largest v3 per id6) used to
    // resolve every row's group through one serial boxed index and to box a
    // full-row snapshot for every heap candidate, so it ran on one core and
    // at 5M groups held gigabytes of `ScalarValue`s. Here the rows are hash
    // partitioned by group key and each partition, on its own worker, keeps
    // its groups' heaps as `k` flat (order key, sequence, ref) slots. A
    // group lives in exactly one partition and its rows are visited in row
    // order, so every heap sees what the serial loop would. Only rows still
    // in a heap when the chunk ends are copied, into a stored piece; the
    // winners are gathered from those pieces once, at the end, in the same
    // (key, sequence) order `build_output` sorts by.

    static constexpr std::size_t kPodMaxCount = 16;
    static constexpr std::size_t kPodPartsPerWorker = 8;
    /// A ref of a row in the chunk being processed, not yet in a piece.
    static constexpr std::uint64_t kPodCurrentChunk = std::uint64_t{1} << 63;
    /// Set in `PodEntry::sequence` when the row's order key is null: a
    /// sequence never reaches 2^63, so the flag costs no space. A null sorts
    /// after every value under asc and desc alike, as `order` puts it.
    static constexpr std::uint64_t kPodNullKey = std::uint64_t{1} << 63;

    template <typename K>
    struct PodEntry {
        K key{};
        std::uint64_t sequence = 0;
        std::uint64_t ref = 0;  ///< (piece << 32) | row, or kPodCurrentChunk | row
    };

    template <typename K>
    struct PodPartition {
        KeyRowIndex index;
        std::vector<Key> keys;
        /// The index instead, when the group key is one integer column.
        robin_hood::unordered_flat_map<std::int64_t, std::uint32_t> int_index;
        std::uint32_t null_gid = std::numeric_limits<std::uint32_t>::max();
        std::vector<PodEntry<K>> heaps;  ///< gid * count_ .. + sizes[gid]
        std::vector<std::uint32_t> sizes;
        std::vector<std::uint32_t> stamp;    ///< chunk number + 1 that last changed gid
        std::vector<std::uint32_t> touched;  ///< gids changed by the current chunk
    };

    template <typename K>
    auto pod_partitions() -> std::vector<PodPartition<K>>& {
        if constexpr (std::is_same_v<K, double>) {
            return pod_double_;
        } else {
            return pod_int_;
        }
    }

    template <typename K>
    [[nodiscard]] auto pod_better(const PodEntry<K>& lhs, const PodEntry<K>& rhs,
                                  bool ascending) const -> bool {
        // `single_key_better`, on the flat entry, with a null key last. Either
        // flag set is rare: the common case pays one test for both.
        bool lhs_first = false;
        if (((lhs.sequence | rhs.sequence) & kPodNullKey) != 0) [[unlikely]] {
            const bool lhs_null = (lhs.sequence & kPodNullKey) != 0;
            const bool rhs_null = (rhs.sequence & kPodNullKey) != 0;
            if (lhs_null == rhs_null) {
                const std::uint64_t lhs_sequence = lhs.sequence & ~kPodNullKey;
                const std::uint64_t rhs_sequence = rhs.sequence & ~kPodNullKey;
                return keep_mode_ == KeepMode::First ? (lhs_sequence < rhs_sequence)
                                                     : (rhs_sequence < lhs_sequence);
            }
            lhs_first = (*keys_)[0].nulls_first ? lhs_null : rhs_null;
        } else {
            const int cmp = key_compare(lhs.key, rhs.key);
            if (cmp == 0) {
                return keep_mode_ == KeepMode::First ? (lhs.sequence < rhs.sequence)
                                                     : (rhs.sequence < lhs.sequence);
            }
            lhs_first = ascending ? cmp < 0 : cmp > 0;
        }
        return keep_mode_ == KeepMode::First ? lhs_first : !lhs_first;
    }

    static constexpr std::uint32_t kPodNoGid = std::numeric_limits<std::uint32_t>::max();

    /// Decide, for a chunk, whether its single partition finds groups by
    /// `key - lo` (`pod_dense_`). On one thread the probe was the whole of
    /// h2o q8 -- a hash-map lookup per row, most rows then rejected by one
    /// comparison with the group's worst kept entry -- and `id6`'s values
    /// fill their range. Only the first chunk may start it, since the map
    /// would not know its groups; a later chunk that widens the range
    /// rebuilds the array, and one that widens it too far moves the groups
    /// into `int_index` for good.
    template <typename K, typename IntKey>
    void prepare_pod_dense(PodPartition<K>& part, const KeyCol& key0, const IntKey& int_key,
                           std::size_t rows, std::span<const std::uint32_t> selected) {
        constexpr std::uint64_t kMaxCells = std::uint64_t{1} << 26;
        if (pod_dense_retired_ || (!pod_dense_ && !part.sizes.empty())) {
            pod_dense_retired_ = true;
            return;
        }
        std::int64_t lo = std::numeric_limits<std::int64_t>::max();
        std::int64_t hi = std::numeric_limits<std::int64_t>::min();
        const auto bounds = [&](const auto& indices) {
            for (const std::size_t row : indices) {
                if (!key0.is_null(row)) {
                    const std::int64_t v = int_key(row);
                    lo = std::min(lo, v);
                    hi = std::max(hi, v);
                }
            }
        };
        if (selected.empty()) {
            bounds(std::views::iota(std::size_t{0}, rows));
        } else {
            bounds(selected);
        }
        if (lo > hi) {
            return;  // every key null: nothing to place yet
        }
        if (pod_dense_cells_are_gids_) {
            const std::int64_t old_hi =
                pod_dense_lo_ + static_cast<std::int64_t>(pod_dense_cells_) - 1;
            if (lo >= pod_dense_lo_ && hi <= old_hi) {
                return;
            }
            // The cells cannot move, so the groups move into the map, keeping
            // their ids; a cell no row reached stays an empty group.
            for (std::size_t cell = 0; cell < pod_dense_cells_; ++cell) {
                if (part.sizes[cell] != 0) {
                    part.int_index.emplace(pod_dense_lo_ + static_cast<std::int64_t>(cell),
                                           static_cast<std::uint32_t>(cell));
                }
            }
            pod_dense_ = false;
            pod_dense_cells_are_gids_ = false;
            pod_dense_retired_ = true;
            return;
        }
        if (pod_dense_) {
            const std::int64_t old_hi =
                pod_dense_lo_ + static_cast<std::int64_t>(pod_dense_gid_.size()) - 1;
            lo = std::min(lo, pod_dense_lo_);
            hi = std::max(hi, old_hi);
        }
        const std::uint64_t span =
            static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo) + 1;
        const bool fits = span != 0 && span <= kMaxCells &&
                          (pod_dense_ || span <= (std::uint64_t{4} * rows) + 1024);
        if (!fits) {
            if (pod_dense_) {
                for (std::size_t cell = 0; cell < pod_dense_gid_.size(); ++cell) {
                    if (pod_dense_gid_[cell] != kPodNoGid) {
                        part.int_index.emplace(pod_dense_lo_ + static_cast<std::int64_t>(cell),
                                               pod_dense_gid_[cell]);
                    }
                }
                std::vector<std::uint32_t>().swap(pod_dense_gid_);
                pod_dense_ = false;
            }
            pod_dense_retired_ = true;
            return;
        }
        if (!pod_dense_ && span <= rows) {
            // At most a cell a row: make every cell's group now.
            pod_dense_lo_ = lo;
            pod_dense_ = true;
            pod_dense_cells_are_gids_ = true;
            pod_dense_cells_ = static_cast<std::size_t>(span);
            part.sizes.assign(pod_dense_cells_, 0);
            part.stamp.assign(pod_dense_cells_, 0);
            part.heaps.resize(pod_dense_cells_ * count_);
            return;
        }
        if (!pod_dense_) {
            pod_dense_gid_.assign(static_cast<std::size_t>(span), kPodNoGid);
            pod_dense_lo_ = lo;
            pod_dense_ = true;
            // The cells bound the groups, so grow the per-group arrays once:
            // at 5M groups their doubling copied the heaps (24 bytes an
            // entry) over and over. Capacity alone touches no pages.
            const std::size_t groups = std::min(static_cast<std::size_t>(span), rows);
            part.sizes.reserve(groups);
            part.stamp.reserve(groups);
            part.touched.reserve(groups);
            part.heaps.reserve(groups * count_);
            return;
        }
        if (lo == pod_dense_lo_ && span == pod_dense_gid_.size()) {
            return;
        }
        std::vector<std::uint32_t> grown(static_cast<std::size_t>(span), kPodNoGid);
        const auto shift = static_cast<std::size_t>(pod_dense_lo_ - lo);
        std::ranges::copy(pod_dense_gid_, grown.begin() + static_cast<std::ptrdiff_t>(shift));
        pod_dense_gid_ = std::move(grown);
        pod_dense_lo_ = lo;
    }

    template <typename K, typename KeyAt>
    auto process_grouped_pod(const Table& chunk, const KeyAt& key_at, bool ascending,
                             const std::vector<KeyCol>& group_key_cols, std::size_t rows,
                             const ValidityBitmap* key_validity, MissingKeys missing)
        -> std::optional<std::string> {
        if (!pod_active_) {
            // One integer key, read as its raw value; fixed for the stream,
            // since a group must be found by the same index in every chunk.
            pod_int_key_ =
                group_key_cols.size() == 1 && (group_key_cols.front().kind == KeyCol::Kind::Int64 ||
                                               group_key_cols.front().kind == KeyCol::Kind::Date ||
                                               group_key_cols.front().kind == KeyCol::Kind::Ts);
        }
        pod_active_ = true;
        pod_ascending_ = ascending;
        const std::size_t workers = group_barrier_worker_count(exec_, rows);
        auto& parts = pod_partitions<K>();
        if (parts.empty()) {
            // Fixed by the first chunk: a group's partition is a function of
            // its hash and this count, for the life of the operator.
            // Several per worker: each partition's index and heaps are a
            // fraction of the groups (h2o q8 at K=2: 5M), small enough to stay
            // in cache, and partitions are claimed dynamically.
            std::size_t count = 1;
            while (count * 2 <= workers) {
                count *= 2;
            }
            parts.resize(count == 1 ? 1 : count * kPodPartsPerWorker);
        }
        const std::size_t n_parts = parts.size();
        const std::uint64_t base = next_sequence_;
        next_sequence_ += rows;
        ++pod_chunks_;
        const auto chunk_stamp = static_cast<std::uint32_t>(pod_chunks_);

        // Every row's key hash, once. A lone non-null Categorical hashes per
        // dictionary entry, exactly as `hash_key_row` hashes its text.
        const bool need_hashes = !pod_int_key_ || n_parts > 1;
        std::vector<std::uint64_t> hashes(need_hashes ? rows : 0);
        const auto run_ranges = [&](const auto& body) {
            if (workers < 2) {
                body(std::size_t{0}, rows);
                return;
            }
            const std::size_t grain = (rows + workers - 1) / workers;
            auto batch = process_worker_pool().submit(workers, [&](std::size_t r) {
                const std::size_t begin = std::min(rows, r * grain);
                body(begin, std::min(rows, begin + grain));
            });
            batch.wait();
        };
        const KeyCol& key0 = group_key_cols.front();
        // An Int64 key as a raw pointer, as before IntegerView: the view's
        // per-row width test cost h2o q8 (top two by id6) ~5% at one core. A
        // compact key is widened here once per chunk, this operation's own
        // explicit widening, so only compact storage pays for it.
        ::ibex::detail::NoInitVector<std::int64_t> widened_key;
        const std::int64_t* key_i64 = nullptr;
        if (key0.kind == KeyCol::Kind::Int64) {
            key_i64 = key0.i64.wide_data();
            if (key_i64 == nullptr) {
                const auto* compact = static_cast<const std::int32_t*>(key0.i64.physical_data());
                widened_key.resize(rows);
                std::copy(compact, compact + rows, widened_key.begin());
                key_i64 = widened_key.data();
            }
        }
        const auto int_key = [&key0, key_i64](std::size_t row) -> std::int64_t {
            switch (key0.kind) {
                case KeyCol::Kind::Date:
                    return key0.date[row].days;
                case KeyCol::Kind::Ts:
                    return key0.ts[row].nanos;
                default:
                    return key_i64[row];
            }
        };
        // Any fixed value: a null's partition only has to be the same in
        // every chunk.
        constexpr std::uint64_t kNullHash = 0x9e3779b97f4a7c15ULL;
        if (pod_int_key_) {
            // The lone integer partition probes directly with the group key.
            if (need_hashes) {
                run_ranges([&](std::size_t begin, std::size_t end) {
                    for (std::size_t row = begin; row < end; ++row) {
                        hashes[row] = key0.is_null(row)
                                          ? kNullHash
                                          : robin_hood::hash<std::int64_t>{}(int_key(row));
                    }
                });
            }
        } else if (group_key_cols.size() == 1 && group_key_cols.front().kind == KeyCol::Kind::Cat &&
                   group_key_cols.front().validity == nullptr) {
            const auto& cat = *group_key_cols.front().cat;
            const auto& dict = cat.dictionary();
            std::vector<std::uint64_t> code_hash(dict.size());
            for (std::size_t code = 0; code < dict.size(); ++code) {
                CompositeKeyHash seed;
                key_hash_mix(seed, std::hash<std::string_view>{}(dict[code]));
                code_hash[code] = key_hash_finalize(seed);
            }
            const auto* codes = cat.codes_data();
            run_ranges([&](std::size_t begin, std::size_t end) {
                for (std::size_t row = begin; row < end; ++row) {
                    hashes[row] = code_hash[static_cast<std::size_t>(codes[row])];
                }
            });
        } else {
            run_ranges([&](std::size_t begin, std::size_t end) {
                for (std::size_t row = begin; row < end; ++row) {
                    hashes[row] = hash_key_row(group_key_cols, row);
                }
            });
        }

        std::vector<const ColumnEntry*> group_entries;
        group_entries.reserve(group_by_->size());
        for (const auto& ref : *group_by_) {
            group_entries.push_back(chunk.find_entry(ref.name));
        }
        const std::size_t k = count_;
        const auto worse_first = [&](const PodEntry<K>& a, const PodEntry<K>& b) {
            return pod_better(a, b, ascending);
        };
        // High hash bits pick the partition; the index probes with the low.
        const auto part_of = [n_parts](std::uint64_t hash) {
            return static_cast<std::size_t>(hash >> 40U) & (n_parts - 1);
        };
        // Every row to its partition, in row order within each, so a
        // partition's worker reads only its own rows: each scanning all of
        // them was 8x the hash reads, and at more partitions far worse.
        std::vector<std::uint32_t> part_rows(rows);
        std::vector<std::size_t> part_begin(n_parts + 1, 0);
        // With one integer group key, what the probe reads of a row travels
        // with it: the key, the order key and both null flags, so a partition
        // reads its own contiguous slice. Read through the row instead, every
        // partition touched a line per row of three row-indexed arrays that
        // its neighbours' rows share -- each line fetched up to once per
        // partition (h2o q8 at K=2: the probe was ~190 ms).
        const bool carry = pod_int_key_ && n_parts > 1;
        std::vector<std::int64_t> carried_key;
        std::vector<K> carried_value;
        std::vector<std::uint8_t> carried_nulls;  ///< bit 0 group key, bit 1 order key
        if (carry) {
            carried_key.resize(rows);
            carried_value.resize(rows);
            carried_nulls.resize(rows);
        }
        if (n_parts == 1) {
            if (missing.active()) {
                std::size_t kept = 0;
                for (std::size_t row = 0; row < rows; ++row) {
                    if (!missing.excludes(row)) {
                        part_rows[kept++] = static_cast<std::uint32_t>(row);
                    }
                }
                part_begin[1] = kept;
            } else {
                // NOLINTNEXTLINE(modernize-use-ranges): Apple libc++ lacks ranges::iota.
                std::iota(part_rows.begin(), part_rows.end(), std::uint32_t{0});
                part_begin[1] = rows;
            }
        } else {
            const std::size_t ranges = std::max<std::size_t>(workers, 1);
            const std::size_t grain = (rows + ranges - 1) / ranges;
            std::vector<std::size_t> counts(ranges * n_parts, 0);
            const auto each_range = [&](const auto& body) {
                if (ranges < 2) {
                    body(std::size_t{0});
                    return;
                }
                auto batch = process_worker_pool().submit(ranges, body);
                batch.wait();
            };
            each_range([&](std::size_t r) {
                const std::size_t begin = std::min(rows, r * grain);
                const std::size_t end = std::min(rows, begin + grain);
                std::size_t* local = counts.data() + (r * n_parts);
                for (std::size_t row = begin; row < end; ++row) {
                    if (!missing.excludes(row)) {
                        ++local[part_of(hashes[row])];
                    }
                }
            });
            std::size_t total = 0;
            for (std::size_t p = 0; p < n_parts; ++p) {
                part_begin[p] = total;
                for (std::size_t r = 0; r < ranges; ++r) {
                    const std::size_t c = counts[(r * n_parts) + p];
                    counts[(r * n_parts) + p] = total;
                    total += c;
                }
            }
            part_begin[n_parts] = total;
            each_range([&](std::size_t r) {
                const std::size_t begin = std::min(rows, r * grain);
                const std::size_t end = std::min(rows, begin + grain);
                std::size_t* next = counts.data() + (r * n_parts);
                for (std::size_t row = begin; row < end; ++row) {
                    if (missing.excludes(row)) {
                        continue;
                    }
                    const std::size_t at = next[part_of(hashes[row])]++;
                    part_rows[at] = static_cast<std::uint32_t>(row);
                    if (carry) {
                        const bool group_null = key0.is_null(row);
                        const bool order_null = key_validity != nullptr && !(*key_validity)[row];
                        carried_key[at] = group_null ? 0 : int_key(row);
                        carried_value[at] = order_null ? K{} : key_at(row);
                        carried_nulls[at] = static_cast<std::uint8_t>((group_null ? 1U : 0U) |
                                                                      (order_null ? 2U : 0U));
                    }
                }
            });
        }
        if (part_begin[n_parts] == 0) {
            return std::nullopt;
        }
        if (pod_int_key_ && n_parts == 1) {
            const auto selected =
                missing.active() ? std::span<const std::uint32_t>{part_rows}.first(part_begin[1])
                                 : std::span<const std::uint32_t>{};
            prepare_pod_dense(parts.front(), key0, int_key, part_begin[1], selected);
        } else {
            pod_dense_retired_ = true;
        }
        const bool dense = pod_dense_;
        const bool cells_are_gids = pod_dense_cells_are_gids_;
        // Which groups this chunk changed is tracked per row (`stamp`,
        // `touched`) only when there are many more groups than rows; else
        // the bookkeeping below visits every group, which costs less than a
        // random `stamp` access per row (h2o q8 at K=2 on one thread: one
        // chunk, 5M groups).
        std::size_t groups_before = 0;
        for (const auto& part : parts) {
            groups_before += part.sizes.size();
        }
        const bool track = groups_before > 3 * rows;
        const auto run_partition = [&](std::size_t p) {
            PodPartition<K>& part = parts[p];
            // Once a sample of this partition's rows shows most start groups
            // (h2o q8 at K=2: two rows a group), size its index and heaps for
            // the rest at that rate rather than regrow and rehash on the way.
            constexpr std::size_t kReserveSample = 1024;
            const std::size_t sample_end = part_begin[p] + kReserveSample;
            const std::size_t groups_at_start = part.sizes.size();
            for (std::size_t at = part_begin[p]; at < part_begin[p + 1]; ++at) {
                if (at == sample_end && part_begin[p + 1] - at > 4 * kReserveSample) {
                    const std::size_t fresh = part.sizes.size() - groups_at_start;
                    if (fresh * 2 > kReserveSample) {
                        const std::size_t total =
                            part.sizes.size() + ((part_begin[p + 1] - at) * fresh / kReserveSample);
                        if (pod_int_key_) {
                            part.int_index.reserve(total);
                        }
                        part.sizes.reserve(total);
                        part.stamp.reserve(total);
                        part.touched.reserve(total);
                        part.heaps.reserve(total * k);
                    }
                }
                const std::size_t row = part_rows[at];
                if (cells_are_gids) {
                    // A row's group is its key, so fetch the group's size and
                    // heap a few rows ahead: at 5M groups each is a cache
                    // miss, and this loop otherwise waits on them one by one.
                    constexpr std::size_t kAhead = 16;
                    if (at + kAhead < part_begin[p + 1]) {
                        const std::size_t ahead = part_rows[at + kAhead];
                        if (!key0.is_null(ahead)) {
                            const auto cell = static_cast<std::size_t>(
                                static_cast<std::uint64_t>(int_key(ahead)) -
                                static_cast<std::uint64_t>(pod_dense_lo_));
                            ::ibex::detail::prefetch(part.sizes.data() + cell);
                            ::ibex::detail::prefetch(part.heaps.data() + (cell * k));
                        }
                    }
                }
                const auto new_group = [&] {
                    const auto gid = static_cast<std::uint32_t>(part.sizes.size());
                    part.sizes.push_back(0);
                    part.stamp.push_back(0);
                    part.heaps.resize(part.sizes.size() * k);
                    return gid;
                };
                std::uint32_t gid = 0;
                if (pod_int_key_) {
                    if (carry ? (carried_nulls[at] & 1U) != 0 : key0.is_null(row)) {
                        if (part.null_gid == std::numeric_limits<std::uint32_t>::max()) {
                            part.null_gid = new_group();
                        }
                        gid = part.null_gid;
                    } else if (cells_are_gids) {
                        gid = static_cast<std::uint32_t>(static_cast<std::uint64_t>(int_key(row)) -
                                                         static_cast<std::uint64_t>(pod_dense_lo_));
                    } else if (dense) {
                        std::uint32_t& slot = pod_dense_gid_[static_cast<std::size_t>(
                            static_cast<std::uint64_t>(int_key(row)) -
                            static_cast<std::uint64_t>(pod_dense_lo_))];
                        if (slot == kPodNoGid) {
                            slot = new_group();
                        }
                        gid = slot;
                    } else {
                        auto [it, fresh] =
                            part.int_index.try_emplace(carry ? carried_key[at] : int_key(row), 0U);
                        if (fresh) {
                            it->second = new_group();
                        }
                        gid = it->second;
                    }
                } else {
                    gid = part.index.find_or_insert_hashed(
                        hashes[row],
                        [&](std::uint32_t g) {
                            return key_equals_row(part.keys[g], group_key_cols, row);
                        },
                        [&] {
                            Key key;
                            key.values.reserve(group_entries.size());
                            for (const ColumnEntry* entry : group_entries) {
                                push_key_value(key, *entry, row);
                            }
                            part.keys.push_back(std::move(key));
                            return new_group();
                        });
                }
                const bool null_key = carry ? (carried_nulls[at] & 2U) != 0
                                            : key_validity != nullptr && !(*key_validity)[row];
                const PodEntry<K> entry{null_key ? K{}
                                        : carry  ? carried_value[at]
                                                 : key_at(row),
                                        (base + row) | (null_key ? kPodNullKey : 0),
                                        kPodCurrentChunk | row};
                PodEntry<K>* heap = part.heaps.data() + (static_cast<std::size_t>(gid) * k);
                std::uint32_t& size = part.sizes[gid];
                if (size == k) {
                    if (!pod_better(entry, heap[0], ascending)) {
                        continue;
                    }
                    std::pop_heap(heap, heap + k, worse_first);
                    heap[k - 1] = entry;
                    std::push_heap(heap, heap + k, worse_first);
                } else {
                    heap[size] = entry;
                    ++size;
                    std::push_heap(heap, heap + size, worse_first);
                }
                if (track && part.stamp[gid] != chunk_stamp) {
                    part.stamp[gid] = chunk_stamp;
                    part.touched.push_back(gid);
                }
            }
        };
        if (workers >= 2 && n_parts >= 2) {
            std::atomic<std::size_t> cursor{0};
            auto batch = process_worker_pool().submit(std::min(workers, n_parts), [&](std::size_t) {
                for (std::size_t p = cursor.fetch_add(1); p < n_parts; p = cursor.fetch_add(1)) {
                    run_partition(p);
                }
            });
            batch.wait();
        } else {
            for (std::size_t p = 0; p < n_parts; ++p) {
                run_partition(p);
            }
        }

        if (!track) {
            // Every group, as `touched` would hold had each been stamped.
            const auto all_groups = [&](std::size_t p) {
                auto& part = parts[p];
                part.touched.resize(part.sizes.size());
                for (std::size_t gid = 0; gid < part.sizes.size(); ++gid) {
                    part.touched[gid] = static_cast<std::uint32_t>(gid);
                }
            };
            if (workers >= 2 && n_parts >= 2) {
                std::atomic<std::size_t> cursor{0};
                auto batch =
                    process_worker_pool().submit(std::min(workers, n_parts), [&](std::size_t) {
                        for (std::size_t p = cursor.fetch_add(1); p < n_parts;
                             p = cursor.fetch_add(1)) {
                            all_groups(p);
                        }
                    });
                batch.wait();
            } else {
                for (std::size_t p = 0; p < n_parts; ++p) {
                    all_groups(p);
                }
            }
        }
        // Copy the rows this chunk left in a heap into a piece, and point
        // their entries at it.
        // A row's place in the piece is its rank among the kept rows: mark,
        // then number in row order (no sort; at 5M groups nearly every row
        // is kept).
        // Each pass below is per partition or per row range: at 5M groups
        // nearly every row is kept, and serially these were ~100 ms.
        const auto each_part = [&](const auto& body) {
            if (workers < 2 || n_parts < 2) {
                for (std::size_t p = 0; p < n_parts; ++p) {
                    body(p);
                }
                return;
            }
            std::atomic<std::size_t> cursor{0};
            auto batch = process_worker_pool().submit(std::min(workers, n_parts), [&](std::size_t) {
                for (std::size_t p = cursor.fetch_add(1); p < n_parts; p = cursor.fetch_add(1)) {
                    body(p);
                }
            });
            batch.wait();
        };
        // How many of this chunk's rows a heap still holds. When that is
        // most of them the chunk is kept whole and a row is its own place,
        // so the ranks below are not needed.
        std::vector<std::size_t> part_kept(n_parts, 0);
        each_part([&](std::size_t p) {
            const auto& part = parts[p];
            std::size_t count = 0;
            for (const std::uint32_t gid : part.touched) {
                const PodEntry<K>* heap = part.heaps.data() + (static_cast<std::size_t>(gid) * k);
                for (std::uint32_t i = 0; i < part.sizes[gid]; ++i) {
                    count += (heap[i].ref & kPodCurrentChunk) != 0 ? 1 : 0;
                }
            }
            part_kept[p] = count;
        });
        std::size_t kept_rows = 0;
        for (const std::size_t count : part_kept) {
            kept_rows += count;
        }
        if (kept_rows == 0) {
            for (auto& part : parts) {
                part.touched.clear();
            }
            return std::nullopt;
        }
        // Mostly kept (many groups, few rows each): keep the chunk itself,
        // whose columns are shared, rather than copying nearly all of it.
        const bool whole_chunk = kept_rows * 2 >= rows;
        std::vector<std::uint32_t> rank(whole_chunk ? 0 : rows, 0);
        std::vector<std::uint32_t> kept;
        if (!whole_chunk) {
            each_part([&](std::size_t p) {
                const auto& part = parts[p];
                for (const std::uint32_t gid : part.touched) {
                    const PodEntry<K>* heap =
                        part.heaps.data() + (static_cast<std::size_t>(gid) * k);
                    for (std::uint32_t i = 0; i < part.sizes[gid]; ++i) {
                        if ((heap[i].ref & kPodCurrentChunk) != 0) {
                            rank[static_cast<std::uint32_t>(heap[i].ref)] = 1;
                        }
                    }
                }
            });
            // A kept row's rank is its place among the kept rows, in row order.
            {
                const std::size_t ranges = std::max<std::size_t>(workers, 1);
                const std::size_t grain = (rows + ranges - 1) / ranges;
                std::vector<std::size_t> first(ranges + 1, 0);
                const auto each_range = [&](const auto& body) {
                    if (ranges < 2) {
                        body(std::size_t{0});
                        return;
                    }
                    auto batch = process_worker_pool().submit(ranges, body);
                    batch.wait();
                };
                each_range([&](std::size_t r) {
                    const std::size_t begin = std::min(rows, r * grain);
                    const std::size_t end = std::min(rows, begin + grain);
                    std::size_t n = 0;
                    for (std::size_t row = begin; row < end; ++row) {
                        n += rank[row] != 0 ? 1 : 0;
                    }
                    first[r + 1] = n;
                });
                for (std::size_t r = 0; r < ranges; ++r) {
                    first[r + 1] += first[r];
                }
                kept.resize(first[ranges]);
                each_range([&](std::size_t r) {
                    const std::size_t begin = std::min(rows, r * grain);
                    const std::size_t end = std::min(rows, begin + grain);
                    auto at = static_cast<std::uint32_t>(first[r]);
                    for (std::size_t row = begin; row < end; ++row) {
                        if (rank[row] != 0) {
                            rank[row] = at;
                            kept[at++] = static_cast<std::uint32_t>(row);
                        }
                    }
                });
            }
        }
        const auto piece = static_cast<std::uint64_t>(pod_pieces_.size());
        each_part([&](std::size_t p) {
            auto& part = parts[p];
            for (const std::uint32_t gid : part.touched) {
                PodEntry<K>* heap = part.heaps.data() + (static_cast<std::size_t>(gid) * k);
                for (std::uint32_t i = 0; i < part.sizes[gid]; ++i) {
                    if ((heap[i].ref & kPodCurrentChunk) != 0) {
                        const auto row = static_cast<std::uint32_t>(heap[i].ref);
                        heap[i].ref = (piece << 32U) | (whole_chunk ? row : rank[row]);
                    }
                }
            }
            part.touched.clear();
        });
        pod_piece_rows_ += whole_chunk ? rows : kept.size();
        pod_pieces_.push_back(whole_chunk ? chunk : gather_rows(chunk, kept));
        pod_compact_if_sparse<K>();
        return std::nullopt;
    }

    /// The live entries' refs, in output order: `row_comes_first`, the order
    /// key then arrival, with null keys last. Two stable radix passes over
    /// indexes (arrival first, then the key gathered in that order), composed
    /// at the end, rather than permuting the 24-byte entries after each; every
    /// pass is split across workers. At h2o q8's K=2 there are 7.3M winners,
    /// and the serial collection and permutes were ~300 ms.
    template <typename K>
    auto pod_winners() -> std::vector<std::uint64_t> {
        auto& parts = pod_partitions<K>();
        const std::size_t n_parts = parts.size();
        std::vector<std::size_t> part_first(n_parts + 1, 0);
        for (std::size_t p = 0; p < n_parts; ++p) {
            std::size_t live = 0;
            for (const auto size : parts[p].sizes) {
                live += size;
            }
            part_first[p + 1] = part_first[p] + live;
        }
        const std::size_t n = part_first[n_parts];
        const std::size_t workers = group_barrier_worker_count(exec_, n);
        std::vector<std::uint64_t> sequence(n);
        std::vector<std::uint64_t> key_bits(n);
        std::vector<std::uint64_t> refs(n);
        std::vector<std::uint8_t> null_key(n);
        std::atomic<bool> any_null{false};
        const auto each_part = [&](const auto& body) {
            if (workers < 2 || n_parts < 2) {
                for (std::size_t p = 0; p < n_parts; ++p) {
                    body(p);
                }
                return;
            }
            std::atomic<std::size_t> cursor{0};
            auto batch = process_worker_pool().submit(std::min(workers, n_parts), [&](std::size_t) {
                for (std::size_t p = cursor.fetch_add(1); p < n_parts; p = cursor.fetch_add(1)) {
                    body(p);
                }
            });
            batch.wait();
        };
        each_part([&](std::size_t p) {
            const auto& part = parts[p];
            std::size_t at = part_first[p];
            bool nulls = false;
            for (std::size_t gid = 0; gid < part.sizes.size(); ++gid) {
                const PodEntry<K>* heap = part.heaps.data() + (gid * count_);
                for (std::uint32_t i = 0; i < part.sizes[gid]; ++i, ++at) {
                    const PodEntry<K>& entry = heap[i];
                    sequence[at] = entry.sequence & ~kPodNullKey;
                    const bool null = (entry.sequence & kPodNullKey) != 0;
                    nulls = nulls || null;
                    null_key[at] = null ? 1 : 0;
                    std::uint64_t bits = 0;
                    if constexpr (std::is_same_v<K, double>) {
                        bits = double_to_sortable_u64(entry.key);
                    } else {
                        bits = static_cast<std::uint64_t>(entry.key) ^ (std::uint64_t{1} << 63U);
                    }
                    key_bits[at] = pod_ascending_ ? bits : ~bits;
                    refs[at] = entry.ref;
                }
            }
            if (nulls) {
                any_null.store(true, std::memory_order_relaxed);
            }
        });
        // `order[i]` indexes the entries; each pass sorts by one more
        // significant key, stably, so equal keys keep the order before it.
        std::vector<std::uint64_t> order(n);
        for_row_ranges(&exec_, n, [&](std::size_t begin, std::size_t end) {
            for (std::size_t i = begin; i < end; ++i) {
                order[i] = i;
            }
        });
        const auto pass = [&](const std::vector<std::uint64_t>& key) {
            std::vector<std::uint64_t> gathered(n);
            for_row_ranges(&exec_, n, [&](std::size_t begin, std::size_t end) {
                for (std::size_t i = begin; i < end; ++i) {
                    gathered[i] = key[order[i]];
                }
            });
            const SortIdx sorted =
                radix_sort_u64_asc(std::move(gathered), n, workers, exec_.radix_sort_min_rows);
            std::vector<std::uint64_t> next(n);
            std::visit(
                [&](const auto& idx) {
                    for_row_ranges(&exec_, n, [&](std::size_t begin, std::size_t end) {
                        for (std::size_t i = begin; i < end; ++i) {
                            next[i] = order[static_cast<std::size_t>(idx[i])];
                        }
                    });
                },
                sorted);
            order = std::move(next);
        };
        // Arrival first. Sequences are distinct row numbers below
        // `next_sequence_`, so when the winners are a fair share of the rows
        // seen, placing each at its sequence and reading the places in order
        // sorts them outright, with no radix pass.
        const std::uint64_t span = next_sequence_;
        if (n != 0 && span <= (std::uint64_t{4} * n) + 4096 &&
            span < std::numeric_limits<std::uint32_t>::max()) {
            constexpr std::uint32_t kEmpty = std::numeric_limits<std::uint32_t>::max();
            const auto places = static_cast<std::size_t>(span);
            std::vector<std::uint32_t> at_sequence(places);
            for_row_ranges(&exec_, places, [&](std::size_t begin, std::size_t end) {
                std::fill(at_sequence.begin() + static_cast<std::ptrdiff_t>(begin),
                          at_sequence.begin() + static_cast<std::ptrdiff_t>(end), kEmpty);
            });
            for_row_ranges(&exec_, n, [&](std::size_t begin, std::size_t end) {
                for (std::size_t i = begin; i < end; ++i) {
                    at_sequence[static_cast<std::size_t>(sequence[i])] =
                        static_cast<std::uint32_t>(i);
                }
            });
            const std::size_t ranges = std::max<std::size_t>(workers, 1);
            const std::size_t grain = (places + ranges - 1) / ranges;
            std::vector<std::size_t> first(ranges + 1, 0);
            const auto each_range = [&](const auto& body) {
                if (ranges < 2) {
                    body(std::size_t{0});
                    return;
                }
                auto batch = process_worker_pool().submit(ranges, body);
                batch.wait();
            };
            each_range([&](std::size_t r) {
                const std::size_t begin = std::min(places, r * grain);
                const std::size_t end = std::min(places, begin + grain);
                std::size_t count = 0;
                for (std::size_t q = begin; q < end; ++q) {
                    count += at_sequence[q] != kEmpty ? 1 : 0;
                }
                first[r + 1] = count;
            });
            for (std::size_t r = 0; r < ranges; ++r) {
                first[r + 1] += first[r];
            }
            each_range([&](std::size_t r) {
                const std::size_t begin = std::min(places, r * grain);
                const std::size_t end = std::min(places, begin + grain);
                std::size_t out = first[r];
                for (std::size_t q = begin; q < end; ++q) {
                    if (at_sequence[q] != kEmpty) {
                        order[out++] = at_sequence[q];
                    }
                }
            });
        } else {
            pass(sequence);
        }
        pass(key_bits);
        if (any_null.load(std::memory_order_relaxed)) {
            // Most significant of all: null keys last (first under
            // `*_nulls_first`), the passes above kept them in (key, arrival)
            // order and a null's key is a placeholder.
            const bool nulls_first = (*keys_)[0].nulls_first;
            std::vector<std::uint64_t> nulls(n);
            for_row_ranges(&exec_, n, [&](std::size_t begin, std::size_t end) {
                for (std::size_t i = begin; i < end; ++i) {
                    nulls[i] = nulls_first ? 1U - null_key[i] : null_key[i];
                }
            });
            pass(nulls);
        }
        std::vector<std::uint64_t> out(n);
        for_row_ranges(&exec_, n, [&](std::size_t begin, std::size_t end) {
            for (std::size_t i = begin; i < end; ++i) {
                out[i] = refs[order[i]];
            }
        });
        return out;
    }

    /// The stored pieces as one table, and each piece's first row in it.
    auto pod_concat_pieces() -> std::pair<Table, std::vector<std::size_t>> {
        std::vector<std::size_t> offsets;
        offsets.reserve(pod_pieces_.size());
        std::size_t total = 0;
        for (const auto& piece : pod_pieces_) {
            offsets.push_back(total);
            total += piece.rows();
        }
        if (pod_pieces_.size() == 1) {
            return {std::move(pod_pieces_.front()), std::move(offsets)};
        }
        std::vector<Chunk> chunks;
        chunks.reserve(pod_pieces_.size());
        for (auto& piece : pod_pieces_) {
            chunks.push_back(table_to_chunk(std::move(piece)));
        }
        auto table = materialize_operator(std::make_unique<ChunkListSource>(std::move(chunks)));
        if (!table.has_value()) {
            invariant_violation("grouped top-k: concatenating stored rows failed: " +
                                table.error());
        }
        return {std::move(*table), std::move(offsets)};
    }

    /// Once most stored rows have been displaced from every heap, keep only
    /// the live ones: worst case (each row better than the last) every row
    /// is stored once.
    template <typename K>
    void pod_compact_if_sparse() {
        std::size_t live = 0;
        for (const auto& part : pod_partitions<K>()) {
            for (const auto size : part.sizes) {
                live += size;
            }
        }
        constexpr std::size_t kMinGarbageRows = std::size_t{1} << 16;
        if (pod_pieces_.size() < 2 || pod_piece_rows_ < (2 * live) + kMinGarbageRows) {
            return;
        }
        auto [table, offsets] = pod_concat_pieces();
        std::vector<std::uint64_t> rows;
        rows.reserve(live);
        for (auto& part : pod_partitions<K>()) {
            for (std::size_t gid = 0; gid < part.sizes.size(); ++gid) {
                PodEntry<K>* heap = part.heaps.data() + (gid * count_);
                for (std::uint32_t i = 0; i < part.sizes[gid]; ++i) {
                    rows.push_back(offsets[heap[i].ref >> 32U] + (heap[i].ref & 0xffffffffU));
                    heap[i].ref = rows.size() - 1;
                }
            }
        }
        pod_pieces_.clear();
        pod_pieces_.push_back(gather_rows(table, rows));
        pod_piece_rows_ = rows.size();
    }

    template <typename K>
    auto build_pod_output() -> Table {
        const auto winners = pod_winners<K>();
        if (winners.empty()) {
            return empty_template_.value_or(Table{});
        }
        auto [table, offsets] = pod_concat_pieces();
        std::vector<std::size_t> rows(winners.size());
        for_row_ranges(&exec_, rows.size(), [&](std::size_t begin, std::size_t end) {
            for (std::size_t i = begin; i < end; ++i) {
                rows[i] = offsets[winners[i] >> 32U] + (winners[i] & 0xffffffffU);
            }
        });
        // Across workers: the winners are in order-key order, so this is a
        // random gather of every output row (7.3M at h2o q8's K=2), bound by
        // latency rather than bandwidth -- serially it was ~90 ms.
        Table out = permute_table_rows(table, rows, *keys_, exec_);
        return out;
    }

    auto process_chunk(const Table& chunk) -> std::optional<std::string> {
        if (count_ == 0 || chunk.rows() == 0) {
            return std::nullopt;
        }

        std::vector<KeyCol> group_key_cols;
        group_key_cols.reserve(group_by_->size());
        for (const auto& ref : *group_by_) {
            const auto* entry = chunk.find_entry(ref.name);
            if (entry == nullptr) {
                return "topk group-by column not found: " + ref.name +
                       " (available: " + format_columns(chunk) + ")";
            }
            auto col = make_key_col(*entry);
            if (!col.has_value()) {
                return "topk group-by column has unsupported type: " + ref.name;
            }
            group_key_cols.push_back(*col);
        }

        // `by <categorical>` is the common shape (`by symbol`), and the generic
        // index answers it the expensive way: resolve the code to its
        // dictionary string, hash the bytes, then memcmp on every probe — once
        // per ROW, to rediscover one of a handful of groups. Within one chunk
        // the dictionary is fixed, so code -> gid is a function; memo it.
        cat_gid_memo_.clear();
        if (group_key_cols.size() == 1 && group_key_cols.front().kind == KeyCol::Kind::Cat) {
            cat_gid_memo_.assign(group_key_cols.front().cat->dictionary_size(), kNoCatGid);
        }

        std::vector<const ColumnEntry*> key_columns;
        key_columns.reserve(keys_->size());
        for (const auto& key : *keys_) {
            const auto* column = chunk.find_entry(key.name);
            if (column == nullptr) {
                return "order column not found: " + key.name +
                       " (available: " + format_columns(chunk) + ")";
            }
            key_columns.push_back(column);
        }

        if (keys_->size() == 1) {
            const bool ascending = keys_->front().ascending;
            const ColumnValue& key_column = *key_columns.front()->column;
            if (const auto* col = std::get_if<Column<std::int64_t>>(&key_column)) {
                return process_single_key_chunk(chunk, *col, ascending, group_key_cols,
                                                key_columns);
            }
            if (const auto* col = std::get_if<Column<double>>(&key_column)) {
                return process_single_key_chunk(chunk, *col, ascending, group_key_cols,
                                                key_columns);
            }
            if (const auto* col = std::get_if<Column<bool>>(&key_column)) {
                return process_single_key_chunk(chunk, *col, ascending, group_key_cols,
                                                key_columns);
            }
            if (const auto* col = std::get_if<Column<Date>>(&key_column)) {
                return process_single_key_chunk(chunk, *col, ascending, group_key_cols,
                                                key_columns);
            }
            if (const auto* col = std::get_if<Column<Timestamp>>(&key_column)) {
                return process_single_key_chunk(chunk, *col, ascending, group_key_cols,
                                                key_columns);
            }
        }

        return process_boxed_chunk(chunk, key_columns, group_key_cols);
    }

    /// Every row boxed into a `Key` that carries its nulls: any key count or
    /// type, and the one path a null-bearing key takes into the Entry heaps.
    auto process_boxed_chunk(const Table& chunk, const std::vector<const ColumnEntry*>& key_columns,
                             const std::vector<KeyCol>& group_key_cols)
        -> std::optional<std::string> {
        // As above: `rows()` visits the column variant, so it does not belong
        // in a per-row loop condition.
        const std::size_t rows = chunk.rows();
        const auto missing =
            key_columns.empty() ? MissingKeys{} : missing_keys(*key_columns.front());
        // Most rows lose to a full heap's worst entry. Ranking the row in place
        // first skips building a boxed Key (a heap-allocated vector) for each
        // of them. `order { a, b }, head 100` over 2M rows: 88 ms boxed, 26 ms
        // ranked in place, 12 ms across workers (24 threads).
        const auto order_cols = order_key_cols(key_columns);
        // Ungrouped, across workers, as the single-key path does: a heap per
        // fixed row range, merged into this one. (key, sequence) is a strict
        // total order, so the winners do not depend on the split.
        const std::size_t workers = order_cols.has_value() && group_by_->empty()
                                        ? group_barrier_worker_count(exec_, rows)
                                        : 0;
        if (workers >= 2) {
            const std::size_t base = next_sequence_;
            const std::size_t grain = (rows + workers - 1) / workers;
            std::vector<std::vector<Entry>> local(workers);
            auto batch = process_worker_pool().submit(workers, [&](std::size_t r) {
                std::vector<Entry>& heap = local[r];
                const std::size_t begin = std::min(rows, r * grain);
                const std::size_t end = std::min(rows, begin + grain);
                RankedHeap ranked{
                    .heap = &heap,
                    .rank = FastRank::make(key_columns, *keys_, keep_mode_ == KeepMode::First)};
                for (std::size_t row = begin; row < end; ++row) {
                    if (missing.excludes(row)) {
                        continue;
                    }
                    const std::size_t sequence = base + row;
                    if (heap.size() == count_ &&
                        !(ranked.loaded
                              ? ranked.rank->preferred(row, sequence)
                              : row_preferred(*order_cols, row, sequence, heap.front()))) {
                        continue;
                    }
                    Entry entry;
                    entry.key.values.reserve(keys_->size());
                    for (const auto* column : key_columns) {
                        push_key_value(entry.key, *column, row);
                    }
                    entry.sequence = sequence;
                    entry.row = snapshot_row(chunk, row);
                    push_entry(heap, std::move(entry));
                    ranked.reload(count_);
                }
            });
            batch.wait();
            next_sequence_ += rows;
            for (auto& heap : local) {
                for (auto& entry : heap) {
                    if (heap_.size() == count_ && !entry_preferred(entry, heap_.front())) {
                        continue;
                    }
                    push_entry(heap_, std::move(entry));
                }
            }
            return std::nullopt;
        }
        for (std::size_t row = 0; row < rows; ++row) {
            if (missing.excludes(row)) {
                ++next_sequence_;
                continue;
            }
            std::vector<Entry>* heap = &heap_;
            if (!group_by_->empty()) {
                heap = resolve_group_heap(chunk, group_key_cols, row);
            }
            if (order_cols.has_value() && heap->size() == count_ &&
                !row_preferred(*order_cols, row, next_sequence_, heap->front())) {
                ++next_sequence_;
                continue;
            }

            Entry entry;
            entry.key.values.reserve(keys_->size());
            for (const auto* column : key_columns) {
                push_key_value(entry.key, *column, row);
            }
            entry.sequence = next_sequence_++;
            if (heap->size() == count_ && !entry_preferred(entry, heap->front())) {
                continue;
            }
            entry.row = snapshot_row(chunk, row);
            push_entry(*heap, std::move(entry));
        }
        return std::nullopt;
    }

    auto build_output() -> Table {
        if (pod_active_) {
            return pod_double_.empty() ? build_pod_output<std::int64_t>()
                                       : build_pod_output<double>();
        }
        std::vector<Entry> winners;
        if (group_by_->empty()) {
            winners = heap_;
        } else {
            for (auto& state : group_states_) {
                for (auto& entry : state.heap) {
                    winners.push_back(std::move(entry));
                }
            }
        }

        if (count_ == 0 || winners.empty()) {
            return empty_template_.value_or(Table{});
        }

        std::ranges::sort(winners,
                          [&](const Entry& a, const Entry& b) { return row_comes_first(a, b); });

        Table out = empty_template_.value_or(Table{});
        for (const auto& entry : winners) {
            for (std::size_t col = 0; col < out.columns.size(); ++col) {
                auto& out_col = out.mutable_column(col);
                append_scalar(out_col, entry.row.values[col]);
                auto& out_entry = out.columns[col];
                if (entry.row.valid[col] == 0U) {
                    if (!out_entry.validity.has_value()) {
                        out_entry.validity.emplace(column_size(out_col) - 1, true);
                    }
                    out_entry.validity->push_back(false);
                } else if (out_entry.validity.has_value()) {
                    ValidityBitmap* const validity = &*out_entry.validity;
                    validity->push_back(true);
                }
            }
        }

        out.set_properties(out.properties().with_ordering(*keys_));
        return out;
    }

    OperatorPtr child_;
    const std::vector<ir::OrderKey>* keys_;
    std::size_t count_;
    const std::vector<ir::ColumnRef>* group_by_;
    KeepMode keep_mode_;
    bool emitted_ = false;
    std::size_t next_sequence_ = 0;
    std::vector<Entry> heap_;
    ExecutionContext exec_;
    const ir::Expr* missing_filter_;
    bool drop_nan_;
    const ScalarRegistry* scalars_;
    const ExternRegistry* externs_;
    /// `accept_chunk`'s held small chunks and the row count that flushes
    /// them; zero when batches are off (grouped, or no workers to fan to).
    std::optional<std::size_t> batch_rows_;
    std::vector<Table> pending_;
    std::size_t pending_rows_ = 0;
    std::vector<Key> group_keys_;
    std::vector<GroupState> group_states_;
    KeyRowIndex group_index_;
    std::optional<Table> empty_template_;
    /// Per-chunk memo for a single Categorical group key: dictionary code ->
    /// gid. Empty when the fast path does not apply. Rebuilt every chunk
    /// because a later chunk may carry a DIFFERENT dictionary, which would
    /// make a retained code->gid mapping silently wrong.
    std::vector<std::uint32_t> cat_gid_memo_;
    static constexpr std::uint32_t kNoCatGid = std::numeric_limits<std::uint32_t>::max();
    /// `process_grouped_pod`'s state; one of the two partition sets is used,
    /// by the order key's storage.
    bool pod_active_ = false;
    bool pod_ascending_ = true;
    /// A chunk with a null single key went to the boxed path: see
    /// `process_single_key_values`.
    bool saw_null_key_ = false;
    bool pod_int_key_ = false;
    /// One partition and one integer key whose values fill a small range: a
    /// group is found at `pod_dense_gid_[key - pod_dense_lo_]` rather than
    /// through `int_index` (see `prepare_pod_dense`). Off for good once a
    /// chunk's keys do not fit.
    bool pod_dense_ = false;
    /// The dense cells ARE the gids: group `key - lo` was made up front, so a
    /// row needs no gid lookup at all (`pod_dense_gid_` stays empty).
    bool pod_dense_cells_are_gids_ = false;
    std::size_t pod_dense_cells_ = 0;
    bool pod_dense_retired_ = false;
    std::int64_t pod_dense_lo_ = 0;
    std::vector<std::uint32_t> pod_dense_gid_;
    std::size_t pod_chunks_ = 0;
    std::vector<PodPartition<std::int64_t>> pod_int_;
    std::vector<PodPartition<double>> pod_double_;
    std::vector<Table> pod_pieces_;
    std::size_t pod_piece_rows_ = 0;
    /// The bulk path's state: see `kBulkMinCount`.
    bool bulk_ = false;
    bool bulk_trimmed_ = false;  ///< the held rows are the best so far, in order
    std::vector<Table> bulk_pieces_;
    std::size_t bulk_rows_ = 0;
    std::optional<Entry> bulk_bound_;
};

}  // namespace

namespace physical_executor_detail {

/// Build an ordering breaker. Phase 4 item 3.
///
/// No strategy vocabulary here on purpose: `ChunkedOrderOperator` handles every
/// Order there is, so unlike `plan_join` and `plan_aggregate` there is no
/// decision to describe. Adding a one-valued enum would be the ceremony the
/// plan document's risk table warns about -- what this buys is that the plan
/// owns construction, not that it makes a choice.
auto build_physical_order(const ir::Node& node, const TableRegistry& registry,
                          const ScalarRegistry* scalars, const ExternRegistry* externs,
                          const ExecutionContext& exec, ModelResult* model_out)
    -> std::expected<OperatorPtr, std::string> {
    const auto& order = ir::node_cast<ir::OrderNode>(node);
    if (order.children().empty()) {
        return std::unexpected("order node missing child");
    }
    auto child_op =
        build_operator(*order.children().front(), registry, scalars, externs, exec, model_out);
    if (!child_op.has_value()) {
        return std::unexpected(std::move(child_op.error()));
    }
    return std::make_unique<ChunkedOrderOperator>(std::move(child_op.value()), &order.keys(), exec);
}

/// Build a `TopK` breaker (fused `Head(Order(x))` / `Tail(Order(x))`, canonicalize
/// R16). `ChunkedOrderedLimitOperator` is a bounded-heap select (O(n log k),
/// one pass), or a sort of row numbers for many rows -- deliberately not a fan-out point, see
/// src/runtime/PARALLELISM.md. Moved verbatim from the per-kind switch.
namespace {

/// The row-id column a late top-k's first phase carries through its chain.
constexpr std::string_view kLateTopKRow = "__ibex_topk_row";

/// One step of a late top-k's key-only chain, pruned to what the keys need.
struct LateStep {
    const ir::Node* node = nullptr;
    std::vector<ir::ColumnRef> project;  ///< Project: the columns kept
    std::vector<ir::FieldSpec> fields;   ///< Update: the fields kept
    bool keep_rename = false;            ///< Rename: whether it is kept, whole
};

/// An ungrouped top-k over a chain of row-local map steps over a registered
/// table runs in two phases when its keys need few of the table's columns.
///
/// Phase 1 runs the chain pruned to what the keys (and every filter) read,
/// over those columns of the table plus a row id, and keeps the winners' row
/// ids. Phase 2 gathers just those rows of the whole table and runs the
/// original plan over them: the chain is row-local, so each row passes the
/// same filters and gets the same keys, and the gathered rows keep their
/// order, so ties break as before. The answer is the original's.
///
/// Evaluated whole, the chain gathered every column of every surviving row
/// to keep a hundred of them: `filter venue == x` then `order notional desc,
/// head 100` over 10M rows gathered eight columns of 2M rows, 44% of the
/// query's CPU.
///
/// Nullopt when the shape does not qualify; the caller then builds the
/// ordinary operator.
auto try_late_topk(const ir::TopKNode& topk, const TableRegistry& registry,
                   const ScalarRegistry* scalars, const ExternRegistry* externs,
                   const ExecutionContext& exec, ModelResult* model_out)
    -> std::optional<std::expected<OperatorPtr, std::string>> {
    constexpr std::size_t kMinRowsPerWinner = 64;
    constexpr std::size_t kMaxCount = 100'000;
    if (!topk.group_by().empty() || topk.count() == 0 || topk.count() > kMaxCount) {
        return std::nullopt;
    }
    // The chain, top to bottom, down to the scan.
    std::vector<const ir::Node*> chain;
    const ir::Node* cur = topk.children().front().get();
    while (cur != nullptr && cur->kind() != ir::NodeKind::Scan) {
        bool row_local = false;
        switch (cur->kind()) {
            case ir::NodeKind::Filter:
            case ir::NodeKind::Project:
            case ir::NodeKind::Rename:
                row_local = map_step_expressions_are_subset_evaluable(*cur);
                break;
            case ir::NodeKind::Update:
                row_local = physical::is_stream_admissible_update(*cur);
                break;
            default:
                break;
        }
        if (!row_local || cur->children().size() != 1) {
            return std::nullopt;
        }
        chain.push_back(cur);
        cur = cur->children().front().get();
    }
    // The gather this saves is a filter's, of its survivors. Without one the
    // chain shares the table's columns and the heap copies only its winners,
    // so a first phase would be pure overhead: `prices[order price desc,
    // head 100]` read +5%.
    if (cur == nullptr || std::ranges::none_of(chain, [](const ir::Node* node) {
            return node->kind() == ir::NodeKind::Filter;
        })) {
        return std::nullopt;
    }
    const auto& scan = ir::node_cast<ir::ScanNode>(*cur);
    const auto found = registry.find(scan.source_name());
    if (found == registry.end() || scan.ascribed_schema().has_value()) {
        return std::nullopt;
    }
    const Table& source = found->second;
    const std::size_t rows = source.rows();
    if (rows < topk.count() * kMinRowsPerWinner ||
        rows >= std::numeric_limits<std::int32_t>::max() || source.time_index().has_value() ||
        source.find_entry(std::string(kLateTopKRow)) != nullptr) {
        return std::nullopt;
    }

    // What the keys need, walking down: a superset is always safe.
    robin_hood::unordered_set<std::string> needed;
    for (const auto& key : topk.keys()) {
        needed.insert(key.name);
    }
    std::vector<LateStep> steps;
    steps.reserve(chain.size());
    for (const ir::Node* node : chain) {
        LateStep step;
        step.node = node;
        switch (node->kind()) {
            case ir::NodeKind::Filter:
                ir::collect_expr_column_refs(ir::node_cast<ir::FilterNode>(*node).predicate(),
                                             needed);
                break;
            case ir::NodeKind::Project:
                for (const auto& column : ir::node_cast<ir::ProjectNode>(*node).columns()) {
                    if (needed.contains(column.name)) {
                        step.project.push_back(column);
                    }
                }
                step.project.push_back(ir::ColumnRef{.name = std::string(kLateTopKRow)});
                break;
            case ir::NodeKind::Rename: {
                // Whole or not at all: a rename whose source a projection
                // below pruned would fail, and dropping one rename of a swap
                // (`{ a = b, b = a }`) would collide with the column it left.
                const auto& renames = ir::node_cast<ir::RenameNode>(*node).renames();
                step.keep_rename = std::ranges::any_of(
                    renames, [&](const ir::RenameSpec& r) { return needed.contains(r.new_name); });
                if (step.keep_rename) {
                    for (const auto& rename : renames) {
                        needed.insert(rename.old_name);
                    }
                }
            } break;
            case ir::NodeKind::Update: {
                // A kept field may read another field's alias, so keep
                // whatever kept fields name, to a fixpoint.
                const auto& fields = ir::node_cast<ir::UpdateNode>(*node).fields();
                std::vector<bool> keep(fields.size(), false);
                bool grew = true;
                while (grew) {
                    grew = false;
                    for (std::size_t f = 0; f < fields.size(); ++f) {
                        if (!keep[f] && needed.contains(fields[f].alias)) {
                            keep[f] = true;
                            ir::collect_expr_column_refs(fields[f].expr, needed);
                            grew = true;
                        }
                    }
                }
                for (std::size_t f = 0; f < fields.size(); ++f) {
                    if (keep[f]) {
                        step.fields.push_back(fields[f]);
                    }
                }
                break;
            }
            default:
                break;
        }
        steps.push_back(std::move(step));
    }

    // Phase 1's input: the needed columns, shared, and the row ids.
    Table narrow;
    for (const auto& entry : source.columns) {
        if (needed.contains(entry.name)) {
            narrow.add_column_from(entry.name, entry);
        }
    }
    if (narrow.columns.size() >= source.columns.size()) {
        return std::nullopt;  // the keys read everything: no gather to save
    }
    narrow.add_column(std::string(kLateTopKRow), shared_row_ids(rows));

    // The pruned chain, bottom up, under the same top-k.
    ir::Builder builder;
    ir::NodePtr plan = builder.scan(scan.source_name());
    for (const LateStep& step : std::views::reverse(steps)) {
        ir::NodePtr next;
        switch (step.node->kind()) {
            case ir::NodeKind::Filter:
                next = builder.filter(ir::node_cast<ir::FilterNode>(*step.node).predicate());
                break;
            case ir::NodeKind::Project:
                next = builder.project(step.project);
                break;
            case ir::NodeKind::Rename:
                if (!step.keep_rename) {
                    continue;
                }
                next = builder.rename(ir::node_cast<ir::RenameNode>(*step.node).renames());
                break;
            case ir::NodeKind::Update:
                if (step.fields.empty()) {
                    continue;
                }
                next = builder.update(step.fields);
                break;
            default:
                return std::nullopt;
        }
        next->add_child(std::move(plan));
        plan = std::move(next);
    }
    ir::NodePtr phase_one = builder.top_k(topk.keys(), topk.count(), {}, topk.keep_mode());
    phase_one->add_child(std::move(plan));

    TableRegistry narrow_registry;
    narrow_registry.emplace(scan.source_name(), std::move(narrow));
    // Unprofiled: the profile keys its entries by node id, and the pruned
    // chain's fresh ids would be filed under unrelated nodes of the plan.
    ExecutionContext phase_one_exec = exec;
    phase_one_exec.execution_profile = nullptr;
    auto winners_op =
        build_operator(*phase_one, narrow_registry, scalars, externs, phase_one_exec, model_out);
    if (!winners_op.has_value()) {
        return std::nullopt;  // the pruned chain is not buildable: run the original
    }
    // A failure here is the pruned chain's: the original plan, run as usual,
    // reports any error that is really the query's.
    auto winners = materialize_operator(std::move(*winners_op));
    if (!winners.has_value()) {
        return std::nullopt;
    }
    const auto* row_entry = winners->find_entry(std::string(kLateTopKRow));
    const auto* row_ids =
        row_entry != nullptr ? std::get_if<Column<std::int64_t>>(row_entry->column.get()) : nullptr;
    if (row_ids == nullptr) {
        return std::nullopt;
    }
    std::vector<std::size_t> picked;
    picked.reserve(row_ids->size());
    for (const std::int64_t row : *row_ids) {
        picked.push_back(static_cast<std::size_t>(row));
    }
    std::ranges::sort(picked);

    // Phase 2: the original plan over the winning rows alone. Too few rows
    // for phase 1 to qualify again.
    TableRegistry winner_registry;
    winner_registry.emplace(scan.source_name(), gather_rows(source, picked));
    auto final_op = build_operator(topk, winner_registry, scalars, externs, exec, model_out);
    if (!final_op.has_value()) {
        return std::unexpected(std::move(final_op.error()));
    }
    auto result = materialize_operator(std::move(*final_op));
    if (!result.has_value()) {
        return std::unexpected(std::move(result.error()));
    }
    if (exec.parallel_stats != nullptr) {
        exec.parallel_stats->late_topks.fetch_add(1, std::memory_order_relaxed);
    }
    return make_table_source(std::move(*result));
}

}  // namespace

auto build_physical_topk(const ir::Node& node, const TableRegistry& registry,
                         const ScalarRegistry* scalars, const ExternRegistry* externs,
                         const ExecutionContext& exec, ModelResult* model_out)
    -> std::expected<OperatorPtr, std::string> {
    const auto& topk = ir::node_cast<ir::TopKNode>(node);
    if (topk.children().empty()) {
        return std::unexpected("topk node missing child");
    }
    const auto keep = (topk.keep_mode() == ir::TopKNode::KeepMode::First)
                          ? ChunkedOrderedLimitOperator::KeepMode::First
                          : ChunkedOrderedLimitOperator::KeepMode::Last;
    if (topk.carry_poison()) {
        // The heap copies cells one by one: run it over the input with its
        // poison set aside, then give each kept row its poison back.
        auto input = materialize_plan(*topk.children().front(), registry, scalars, externs, exec);
        if (!input.has_value()) {
            return std::unexpected(std::move(input.error()));
        }
        auto kept = select_rows_carrying_poison(
            *input, [&](Table clean) -> std::expected<Table, std::string> {
                return materialize_operator(std::make_unique<ChunkedOrderedLimitOperator>(
                    make_table_source(std::move(clean)), &topk.keys(), topk.count(),
                    &topk.group_by(), keep, exec));
            });
        if (!kept.has_value()) {
            return std::unexpected(std::move(kept.error()));
        }
        return make_table_source(std::move(*kept));
    }
    const auto& child = *topk.children().front();
    if (topk.keys().size() == 1 && child.kind() == ir::NodeKind::Filter &&
        child.children().size() == 1) {
        const auto& filter = ir::node_cast<ir::FilterNode>(child);
        const auto drop_nan = missing_key_filter(filter.predicate(), topk.keys().front().name);
        if (drop_nan.has_value() && !filter.carry_row_poison()) {
            auto input = build_operator(*child.children().front(), registry, scalars, externs, exec,
                                        model_out);
            if (!input.has_value()) {
                return std::unexpected(std::move(input.error()));
            }
            return std::make_unique<ChunkedOrderedLimitOperator>(
                std::move(*input), &topk.keys(), topk.count(), &topk.group_by(), keep, exec,
                &filter.predicate(), *drop_nan, scalars, externs);
        }
    }
    if (auto late = try_late_topk(topk, registry, scalars, externs, exec, model_out)) {
        return std::move(*late);
    }
    auto child_op =
        build_operator(*topk.children().front(), registry, scalars, externs, exec, model_out);
    if (!child_op.has_value()) {
        return std::unexpected(std::move(child_op.error()));
    }
    return std::make_unique<ChunkedOrderedLimitOperator>(
        std::move(child_op.value()), &topk.keys(), topk.count(), &topk.group_by(), keep, exec);
}

}  // namespace physical_executor_detail

}  // namespace ibex::runtime
