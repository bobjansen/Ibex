// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/asof.hpp>
#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/builder.hpp>
#include <ibex/ir/column_name_map.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/runtime/env.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/lazy_table.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/poison_inject.hpp>
#include <ibex/runtime/query_lease.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <expected>
#include <memory>
#include <mutex>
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

#if defined(__AVX2__) || defined(__BMI2__)
#include <immintrin.h>
#endif

#ifdef __GLIBC__
#include <malloc.h>  // mallopt
#endif

#include "decimal_ops.hpp"
#include "interpreter_internal.hpp"
#include "join_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

namespace detail {

namespace {
std::atomic<bool> query_in_flight{false};
}

auto try_claim_query_execution() noexcept -> bool {
    bool expected = false;
    // A successful claim observes all writes from the preceding query's release;
    // a failed claim only needs to observe that the slot is occupied.
    return query_in_flight.compare_exchange_strong(expected, true, std::memory_order_acq_rel,
                                                   std::memory_order_acquire);
}

auto release_query_execution() noexcept -> void {
    query_in_flight.store(false, std::memory_order_release);
}

}  // namespace detail

namespace {

// Process-wide allocator tuning to flatten the large-buffer page-fault cliff.
//
// Every result column is backed by std::vector<T>, so any column above glibc's
// dynamic mmap threshold (grows up to 32 MB = 4M float64 rows) is served by a
// fresh mmap and munmapped on free. The next same-size allocation re-mmaps and
// re-faults every 4 KB page on first touch — a ~5x throughput cliff once columns
// cross ~32 MB (cumsum 0.7 -> 3.3 ns/row from 4M to 8M rows). Serving large
// allocations from the main arena and never trimming the heap top lets freed
// buffers recycle already-faulted pages across the warmup/timed iterations.
// glibc-only; a no-op elsewhere. IBEX_ALLOCATOR_POLICY=system leaves the
// host allocator alone; retain (the default) enables this reuse policy.
//
// What it does not fix is the FIRST run's faults: a fresh q21 touches ~2.7 GB
// (~760k faults, against ~75k warm), which is why Ibex gains ~38% from a warm
// process on q21 and Polars ~8%. Measured 2026-09-24 (PDS-H SF-8, paired):
//   - jemalloc instead of glibc: +3.7% fresh at 1 core (q21 +14%), a wash at
//     8. No. It could only reach Ibex's own executables anyway, not the Python
//     or R modules running inside someone else's process.
//   - whole-heap huge pages (`GLIBC_TUNABLES=glibc.malloc.hugetlb=1`): -8.0%
//     fresh at 1 core, -4.9% at 8, neutral warm. Re-measured 2026-10-23
//     (SF-10, 8 cores): -6.1% / -6.8% total, all 22 queries faster, q21 -19%.
//     Adopted: `ibex`, `ibex_eval` and compiled programs re-exec themselves
//     with the tunable (`enable_huge_pages`, env.hpp). The Python and R
//     modules run inside someone else's process and cannot; set the variable
//     before starting that process.
//   - huge pages for column buffers only (`madvise` in NoInitAllocator):
//     -0.6% / -1.8%, q04 +5%; reverted. The gain comes from every allocation
//     (hash tables, selection vectors, Arrow buffers), not one class of them.
// The full write-up of the September round: the retired
// plans/allocator-and-huge-pages.md (`git show e2bd45bc:plans/allocator-and-huge-pages.md`).
auto tune_allocator_once() -> std::expected<void, std::string> {
    static std::once_flag flag;
    static std::expected<void, std::string> status;
    std::call_once(flag, [] {
        const auto policy = allocator_policy(std::getenv("IBEX_ALLOCATOR_POLICY"),
                                             std::getenv("IBEX_NO_MALLOC_TUNING"));
        if (!policy) {
            status = std::unexpected(policy.error());
            return;
        }
        if (*policy == AllocatorPolicy::System) {
            return;
        }
#ifdef __GLIBC__
        mallopt(M_MMAP_MAX, 0);         // large allocs from sbrk arena, not mmap
        mallopt(M_TRIM_THRESHOLD, -1);  // keep freed buffers resident for reuse
#endif
    });
    return status;
}

}  // namespace

auto ordering_keys_for_table(const Table& input, const std::vector<ir::OrderKey>& keys)
    -> std::vector<ir::OrderKey> {
    if (!keys.empty()) {
        return keys;
    }
    std::vector<ir::OrderKey> resolved;
    resolved.reserve(input.columns.size());
    for (const auto& entry : input.columns) {
        resolved.push_back(ir::OrderKey{.name = entry.name, .ascending = true});
    }
    return resolved;
}

auto format_tables(const TableRegistry& registry) -> std::string {
    if (registry.empty()) {
        return "<none>";
    }
    std::vector<std::string_view> names;
    names.reserve(registry.size());
    for (const auto& entry : registry) {
        names.emplace_back(entry.first);
    }
    std::ranges::sort(names);
    std::string out;
    for (std::size_t i = 0; i < names.size(); ++i) {
        if (i > 0) {
            out.append(", ");
        }
        out.append(names[i]);
    }
    return out;
}

[[noreturn]] void invariant_violation(std::string_view detail) {
    // This is triggered by a severe bug, everything in here is on a best effort basis
    (void)std::fputs("ibex internal invariant violated (runtime/interpreter): ", stderr);
    (void)std::fwrite(detail.data(), sizeof(char), detail.size(), stderr);
    (void)std::fputc('\n', stderr);
    std::abort();
}

void check_poison_invariants(const Table& table, std::string_view where) {
    const std::size_t rows = table.rows();
    for (const auto& entry : table.columns) {
        const auto& poison = entry.validity.poison;
        if (poison == nullptr) {
            continue;
        }
        const bool in_range = poison->empty() || poison->rows.back() < rows;
        const bool null =
            entry.validity.has_value() && std::ranges::none_of(poison->rows, [&](PoisonRow row) {
                return row < entry.validity->size() && (*entry.validity)[row];
            });
        if (!poison->well_formed() || !in_range || !null) {
            invariant_violation(std::string(where) + ": malformed poison set in column '" +
                                entry.name + "'");
        }
    }
    for (const auto* set : {table.row_state.poisoned.get(), table.row_state.unplaced.get()}) {
        if (set != nullptr &&
            (!set->well_formed() || (!set->empty() && set->rows.back() >= rows))) {
            invariant_violation(std::string(where) + ": malformed row state");
        }
    }
}

auto project_table(const Table& input, const std::vector<ir::ColumnRef>& columns)
    -> std::expected<Table, std::string> {
    Table output;
    for (const auto& col : columns) {
        if (col.name.empty()) {
            if (const auto& time_index = input.time_index();
                time_index.has_value() && !output.index.contains(*time_index)) {
                output.add_column_from(*time_index, *input.find_entry(*time_index));
            }
            continue;
        }
        const auto* entry = input.find_entry(col.name);
        if (entry == nullptr && ir::is_optional_hidden_column(col.name)) {
            continue;
        }
        if (entry == nullptr) {
            return std::unexpected("select column not found: " + col.name +
                                   " (available: " + format_columns(input) + ")");
        }
        // Share the column's shared_ptr instead of deep-copying its data. The
        // projected table is a read-only selection; under copy-on-write any
        // later mutation reseats a fresh column, so sharing is safe.
        output.add_column_from(col.name, *entry);
    }
    // A key or the time index survives only if its column survives the
    // selection; a dropped time index also voids the ordering.
    apply_table_properties(output, TableProperties::derive(
                                       table_properties_of(input),
                                       [&](const std::string& name) -> KeyFate {
                                           return output.index.contains(name) ? KeyFate::kept(name)
                                                                              : KeyFate::dropped();
                                       },
                                       RowTransform::Preserve));
    output.row_state = input.row_state;  // the same rows
    return output;
}

auto keep_columns(const Table& input, const std::set<std::string>& names) -> Table {
    std::vector<ir::ColumnRef> keep;
    keep.reserve(names.size());
    for (const auto& entry : input.columns) {
        if (names.contains(entry.name)) {
            keep.push_back(ir::ColumnRef{.name = entry.name});
        }
    }
    if (keep.size() == input.columns.size()) {
        return input;
    }
    // Every name comes from `input`, so the projection cannot fail.
    return std::move(project_table(input, keep).value());
}

namespace {

/// Whether synthesizing `[min, max]` bound conjuncts is worth it for this
/// scan: only when the estimated pruning against the source's footer range is
/// at least ~20% (uniform-distribution estimate — the only one a min/max pair
/// supports). A near-full selection would push every non-key column onto the
/// gather-decode path, slower than the dense decode it replaces; no stats
/// means no proof, so no bounds. The publisher records raw bounds always —
/// this is the consumer-side policy.
auto bounds_worth_applying(const DeferredScan& scan, const DynamicScanFilter& filter) -> bool {
    const auto& stats = scan.lazy->column_stats();
    const auto stat = stats.find(scan.key_column);
    if (stat == stats.end()) {
        return false;
    }
    const auto& col_stat = stat->second;
    if (!col_stat.min.has_value() || !col_stat.max.has_value() || !filter.min.has_value() ||
        !filter.max.has_value()) {
        return false;
    }
    const auto source_min = static_cast<double>(*col_stat.min);
    const auto source_max = static_cast<double>(*col_stat.max);
    const double kept_min = std::max(static_cast<double>(*filter.min), source_min);
    const double kept_max = std::min(static_cast<double>(*filter.max), source_max);
    const double source_span = source_max - source_min + 1.0;
    const double kept_span = std::max(0.0, kept_max - kept_min + 1.0);
    return kept_span / source_span <= 0.8;
}

}  // namespace

auto plan_deferred_scan(const DeferredScan& scan) -> DeferredScanPlan {
    DeferredScanPlan plan;
    plan.conjuncts = scan.conjuncts;
    // A deferred probe's slot, or a streamed left input's: the join fills
    // whichever one this scan has before the scan decodes anything.
    const DynamicScanFilter* slot =
        scan.filter != nullptr ? scan.filter.get() : scan.stream_filter.get();
    if (slot != nullptr && slot->ready) {
        if (slot->has_membership()) {
            plan.dynamic = slot;
        }
        // Bound conjuncts only when there is no membership filter (the Bloom
        // was built from exactly these keys, so bounds add nothing to it) and
        // they provably prune.
        if (plan.dynamic == nullptr && slot->min.has_value() && slot->max.has_value() &&
            bounds_worth_applying(scan, *slot)) {
            const auto bound = [&](ir::CompareOp op, std::int64_t value) {
                plan.conjuncts.push_back(ir::Expr{ir::CompareExpr{
                    .op = op,
                    .left = ir::make_expr_ptr(ir::Expr{ir::ColumnRef{.name = scan.key_column}}),
                    .right = ir::make_expr_ptr(ir::Expr{ir::Literal{.value = value}}),
                }});
            };
            bound(ir::CompareOp::Ge, *slot->min);
            bound(ir::CompareOp::Le, *slot->max);
        }
    }
    plan.names = scan.demand;
    if (scan.demand_all) {
        for (const auto& field : scan.lazy->schema().columns) {
            plan.names.insert(field.name);
        }
    }
    return plan;
}

auto materialize_deferred_scan(const DeferredScan& scan, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    const auto plan = plan_deferred_scan(scan);
    if (plan.conjuncts.empty() && plan.dynamic == nullptr) {
        return scan.demand_all ? scan.lazy->materialize(exec)
                               : scan.lazy->project(scan.demand, exec);
    }
    return scan.lazy->project_where(plan.names, plan.conjuncts, exec, scan.scalars, plan.dynamic,
                                    plan.dynamic != nullptr ? &scan.key_column : nullptr);
}

auto deferred_scan_units(const DeferredScan& scan) -> std::vector<SourceUnit> {
    return scan.lazy == nullptr ? std::vector<SourceUnit>{} : scan.lazy->scan_units();
}

auto materialize_deferred_scan_unit(const DeferredScan& scan, const DeferredScanPlan& plan,
                                    const SourceUnit& unit, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    return scan.lazy->project_where_unit(plan.names, plan.conjuncts, unit, exec, scan.scalars,
                                         plan.dynamic,
                                         plan.dynamic != nullptr ? &scan.key_column : nullptr);
}

auto deferred_scan_key_selection(const DeferredScan& scan, const ExecutionContext& exec,
                                 const SourceUnit* unit)
    -> std::expected<std::optional<LazyTable::JoinKeySelection>, std::string> {
    if (scan.filter == nullptr || !scan.filter->ready) {
        return std::optional<LazyTable::JoinKeySelection>{};
    }
    // Static conjuncts only — bound conjuncts are never synthesized when
    // membership exists (see materialize_deferred_scan), and phase A only
    // runs with membership.
    return scan.lazy->join_key_selection(scan.conjuncts, exec, scan.scalars, *scan.filter,
                                         scan.key_column, unit);
}

auto materialize_deferred_scan_rows(const DeferredScan& scan, const Selection& rows,
                                    const ExecutionContext& exec, const ColumnEntry& key_column,
                                    const SourceUnit* unit) -> std::expected<Table, std::string> {
    std::set<std::string> names = scan.demand;
    if (scan.demand_all) {
        for (const auto& field : scan.lazy->schema().columns) {
            names.insert(field.name);
        }
    }
    names.erase(scan.key_column);
    auto rest = scan.lazy->project_rows(names, rows, exec, unit);
    if (!rest) {
        return std::unexpected(rest.error());
    }
    Table out;
    for (const auto& field : scan.lazy->schema().columns) {
        if (field.name == scan.key_column) {
            out.add_column_from(key_column.name, key_column);
            continue;
        }
        if (const auto* entry = rest->find_entry(field.name); entry != nullptr) {
            out.add_column_from(entry->name, *entry);
        }
    }
    out.logical_rows = rows.size();
    normalize_time_index(out);
    return out;
}

auto rename_table(Table input, const std::vector<ir::RenameSpec>& renames)
    -> std::expected<Table, std::string> {
    std::vector<std::string_view> input_names;
    input_names.reserve(input.columns.size());
    for (const auto& entry : input.columns) {
        input_names.push_back(entry.name);
    }
    const ir::ColumnNameMap names(renames);
    if (auto valid = names.validate_input(input_names); !valid.has_value()) {
        return std::unexpected(valid.error() + " (available: " + format_columns(input) + ")");
    }

    // Rename never drops a column, it relabels it; rewrite each key and the
    // time index to its new name.
    const TableProperties properties = TableProperties::derive(
        table_properties_of(input),
        [&](const std::string& name) -> KeyFate {
            return KeyFate::kept(std::string(names.output_name(name)));
        },
        RowTransform::Preserve);

    // The Table value is owned here. Relabel its entries and rebuild the name
    // index in place; column buffers and validity bitmaps are untouched.
    input.index.clear();
    input.index.reserve(input.columns.size());
    for (std::size_t pos = 0; pos < input.columns.size(); ++pos) {
        auto& entry = input.columns[pos];
        entry.name = names.output_name(entry.name);
        input.index.emplace(entry.name, pos);
    }
    apply_table_properties(input, properties);
    return input;
}

auto columns_table(const Table& input) -> std::expected<Table, std::string> {
    Table output;
    Column<std::string> names;
    names.reserve(input.columns.size());
    for (const auto& entry : input.columns) {
        names.push_back(entry.name);
    }
    output.add_column("name", std::move(names));
    return output;
}

auto expr_type_for_column(const ColumnValue& column) -> ExprType {
    if (std::holds_alternative<Column<std::int64_t>>(column)) {
        return ExprType::Int;
    }
    if (std::holds_alternative<Column<double>>(column)) {
        return ExprType::Double;
    }
    if (std::holds_alternative<Column<bool>>(column)) {
        return ExprType::Bool;
    }
    if (std::holds_alternative<Column<Date>>(column)) {
        return ExprType::Date;
    }
    if (std::holds_alternative<Column<Timestamp>>(column)) {
        return ExprType::Timestamp;
    }
    if (std::holds_alternative<Column<Decimal>>(column)) {
        return ExprType::Decimal;
    }
    return ExprType::String;
}

auto evaluate_row_count_expr(const ir::Expr& expr, const ScalarRegistry* scalars,
                             const ExternRegistry* externs)
    -> std::expected<std::size_t, std::string> {
    return evaluate_row_count_expr_impl(expr, scalars, externs);
}

auto scalar_kind(const ScalarValue& v) -> ScalarKind {
    return std::visit(
        [](const auto& x) -> ScalarKind {
            using T = std::decay_t<decltype(x)>;
            if constexpr (std::is_same_v<T, NullScalar>) {
                return x.kind;
            } else if constexpr (std::is_same_v<T, std::int64_t>) {
                return ScalarKind::Int;
            } else if constexpr (std::is_same_v<T, double>) {
                return ScalarKind::Double;
            } else if constexpr (std::is_same_v<T, bool>) {
                return ScalarKind::Bool;
            } else if constexpr (std::is_same_v<T, std::string>) {
                return ScalarKind::String;
            } else if constexpr (std::is_same_v<T, Date>) {
                return ScalarKind::Date;
            } else if constexpr (std::is_same_v<T, Timestamp>) {
                return ScalarKind::Timestamp;
            } else {
                static_assert(std::is_same_v<T, DecimalValue>);
                return ScalarKind::Decimal;
            }
        },
        v);
}

auto null_of_column(const ColumnValue& column) -> NullScalar {
    const auto* decimal = std::get_if<Column<Decimal>>(&column);
    return null_of_expr_type(column_kind(column),
                             decimal != nullptr ? decimal_type_of(*decimal) : DecimalType{});
}

auto infer_scalar_null(const ir::Expr& expr, const ScalarRegistry* scalars,
                       const ExternRegistry* externs) -> std::expected<NullScalar, std::string> {
    return infer_null_of(expr, Table{}, scalars, externs);
}

auto infer_null_of(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars,
                   const ExternRegistry* externs) -> std::expected<NullScalar, std::string> {
    auto type = infer_expr_type(expr, input, scalars, externs);
    if (!type) {
        return std::unexpected(type.error());
    }
    DecimalType decimal{};
    if (*type == ExprType::Decimal) {
        auto inferred = infer_decimal_type(expr, input, scalars);
        if (!inferred) {
            return std::unexpected(inferred.error());
        }
        decimal = *inferred;
    }
    return null_of_expr_type(*type, decimal);
}

auto evaluate_scalar_expr(const ir::Expr& expr, const ScalarRegistry* scalars,
                          const ExternRegistry* externs)
    -> std::expected<ScalarValue, std::string> {
    // A scalar is a field of a one-row, column-less frame: the same typed
    // evaluation a `select` field runs, nulls included, read back as its cell.
    Table one_row;
    one_row.logical_rows = 1;
    auto cell = evaluate_field(
        expr, one_row, RowRange{.begin = 0, .count = 1},
        ColumnEvalCtx{.scalars = scalars, .externs = externs, .window = std::nullopt});
    if (!cell) {
        return std::unexpected(cell.error());
    }
    if (cell->validity.has_value() && !(*cell->validity)[0]) {
        return ScalarValue{null_of_column(cell->column)};
    }
    return scalar_from_column(cell->column, 0);
}

auto merge_validity_bitmaps(const ValidityBitmap* a, const ValidityBitmap* b, std::size_t n)
    -> std::optional<ValidityBitmap> {
    return merge_validity(a, 0, b, 0, n);
}

void Table::add_column(std::string name, ColumnValue column) {
    if (const auto it = index.find(name); it != index.end()) {
        // Reseat the shared_ptr rather than mutating shared data (copy-on-write).
        columns[it->second].column = std::make_shared<ColumnValue>(std::move(column));
        columns[it->second].validity.reset();
        // New storage under an existing name is a new column, not an edit of
        // the old one: its zone (if any) is the caller's to set afresh.
        return;
    }
    const std::size_t pos = columns.size();
    columns.push_back(ColumnEntry{
        .name = std::move(name),
        .column = std::make_shared<ColumnValue>(std::move(column)),
        .validity = std::nullopt,
    });
    index[columns.back().name] = pos;
}

void Table::add_column(std::string name, ColumnValue column, ValidityBitmap validity) {
    if (const auto it = index.find(name); it != index.end()) {
        columns[it->second].column = std::make_shared<ColumnValue>(std::move(column));
        columns[it->second].validity = Nullness::fresh(std::move(validity));
        return;
    }
    const std::size_t pos = columns.size();
    columns.push_back(ColumnEntry{
        .name = std::move(name),
        .column = std::make_shared<ColumnValue>(std::move(column)),
        .validity = Nullness::fresh(std::move(validity)),
    });
    index[columns.back().name] = pos;
}

void Table::replace_column(std::size_t pos, ColumnValue column) {
    auto& entry = columns.at(pos);
    entry.column = std::make_shared<ColumnValue>(std::move(column));
}

void Table::replace_column(std::size_t pos, ColumnValue column,
                           std::optional<ValidityBitmap> validity) {
    auto& entry = columns.at(pos);
    entry.column = std::make_shared<ColumnValue>(std::move(column));
    entry.validity = Nullness::fresh(std::move(validity));
}

void Table::rename_column(std::size_t pos, std::string name) {
    auto& entry = columns.at(pos);
    if (const auto it = index.find(entry.name); it != index.end() && it->second == pos) {
        index.erase(it);
    }
    entry.name = std::move(name);
    index[entry.name] = pos;
}

auto Table::mutable_column(std::size_t pos) -> ColumnValue& {
    auto& column = columns.at(pos).column;
    if (column.use_count() != 1) {
        column = std::make_shared<ColumnValue>(*column);
    }
    return *column;
}

void Table::add_column_from(std::string name, const ColumnEntry& source) {
    // Shares the entry whole, poison included: the column moves no rows.
    // Copy first: `source` may live in this table and be moved by the insert.
    Nullness validity = source.validity;
    add_column_shared(std::move(name), source.column, std::move(validity));
}

void Table::add_column_shared(std::string name, std::shared_ptr<ColumnValue> column,
                              Nullness validity) {
    const std::string key = name;
    add_column_shared(std::move(name), std::move(column), std::optional<ValidityBitmap>{});
    columns[index.at(key)].validity = std::move(validity);
}

void Table::add_column_shared(std::string name, std::shared_ptr<ColumnValue> column,
                              std::optional<ValidityBitmap> validity) {
    if (const auto it = index.find(name); it != index.end()) {
        columns[it->second].column = std::move(column);
        columns[it->second].validity = Nullness::fresh(std::move(validity));
        return;
    }
    const std::size_t pos = columns.size();
    columns.push_back(ColumnEntry{
        .name = std::move(name),
        .column = std::move(column),
        .validity = Nullness::fresh(std::move(validity)),
    });
    index[columns.back().name] = pos;
}

auto Table::find_entry(const std::string& name) const -> const ColumnEntry* {
    if (const auto it = index.find(name); it != index.end()) {
        return &columns[it->second];
    }
    return nullptr;
}

auto Table::find(const std::string& name) -> ColumnValue* {
    if (const auto it = index.find(name); it != index.end()) {
        return columns[it->second].column.get();
    }
    return nullptr;
}

auto Table::find(const std::string& name) const -> const ColumnValue* {
    if (const auto it = index.find(name); it != index.end()) {
        return columns[it->second].column.get();
    }
    return nullptr;
}

namespace {

/// Collection at the scans: a poisoned column of a scanned table that the
/// scan does not pass on (`ir::ScanNode::poison_allowance`, set by
/// `ir::mark_poison_carrying`; a scan no pass marked passes none on). The
/// first such panic, by row, is the error.
void find_scanned_poison(const ir::Node& node, const TableRegistry& registry,
                         const PoisonSet*& first) {
    if (node.kind() == ir::NodeKind::Scan) {
        const auto& scan = ir::node_cast<ir::ScanNode>(node);
        if (const auto it = registry.find(scan.source_name()); it != registry.end()) {
            for (const auto& entry : it->second.columns) {
                const auto& poison = entry.validity.poison;
                if (poison != nullptr && !poison->empty() &&
                    !scan.poison_allowance().allows(entry.name) &&
                    (first == nullptr || poison->rows.front() < first->rows.front())) {
                    first = poison.get();
                }
            }
        }
    }
    if (node.kind() == ir::NodeKind::Update) {
        for (const auto& tuple : ir::node_cast<ir::UpdateNode>(node).tuple_fields()) {
            if (tuple.source != nullptr) {
                find_scanned_poison(*tuple.source, registry, first);
            }
        }
    }
    if (node.kind() == ir::NodeKind::Construct) {
        for (const auto& column : ir::node_cast<ir::ConstructNode>(node).columns()) {
            if (column.expr_node != nullptr) {
                find_scanned_poison(*column.expr_node, registry, first);
            }
        }
    }
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            find_scanned_poison(*child, registry, first);
        }
    }
}

/// The poisoned columns of each registered table `node` scans and passes on.
void find_passed_poison(const ir::Node& node, const TableRegistry& registry,
                        ir::SourcePoison& found) {
    if (node.kind() == ir::NodeKind::Scan) {
        const auto& scan = ir::node_cast<ir::ScanNode>(node);
        if (const auto it = registry.find(scan.source_name()); it != registry.end()) {
            for (const auto& entry : it->second.columns) {
                if (entry.validity.poisoned() && scan.poison_allowance().allows(entry.name)) {
                    found[scan.source_name()].insert(entry.name);
                }
            }
        }
    }
    if (node.kind() == ir::NodeKind::Update) {
        for (const auto& tuple : ir::node_cast<ir::UpdateNode>(node).tuple_fields()) {
            if (tuple.source != nullptr) {
                find_passed_poison(*tuple.source, registry, found);
            }
        }
    }
    if (node.kind() == ir::NodeKind::Construct) {
        for (const auto& column : ir::node_cast<ir::ConstructNode>(node).columns()) {
            if (column.expr_node != nullptr) {
                find_passed_poison(*column.expr_node, registry, found);
            }
        }
    }
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            find_passed_poison(*child, registry, found);
        }
    }
}

auto collect_scanned_poison(const ir::Node& node, const TableRegistry& registry)
    -> std::optional<std::string> {
    const PoisonSet* first = nullptr;
    find_scanned_poison(node, registry, first);
    if (first == nullptr) {
        return std::nullopt;
    }
    return panic_error(panic_site(first->sites.front()).message);
}

/// Keep query-specific marks and hidden projection columns off the caller's
/// plan. The common clean-source path uses the original plan directly.
auto prepare_scanned_poison(const ir::Node& node, const TableRegistry& registry,
                            ir::NodePtr& execution_plan) -> std::optional<std::string> {
    if (auto error = collect_scanned_poison(node, registry)) {
        return error;
    }
    ir::SourcePoison passed;
    find_passed_poison(node, registry, passed);
    if (poison_injection().has_value()) {
        passed[ir::kLiteralSources];  // the testing hook poisons literals
    }
    if (!passed.empty()) {
        ir::Builder builder;
        execution_plan = builder.clone_node(node);
        ir::mark_poison_carrying(*execution_plan, &passed);
    }
    return std::nullopt;
}

}  // namespace

auto interpret(const ir::Node& node, const TableRegistry& registry, const ScalarRegistry* scalars,
               const ExternRegistry* externs, ModelResult* model_out, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    // One query at a time (Phase 0 item 6): a concurrent or re-entrant top-level
    // entry is rejected rather than serialized. This is the single chokepoint —
    // internal recursion goes through build_operator, never back through this
    // public entry — so the lease is claimed exactly once per query.
    const QueryExecutionLease lease;
    if (!lease.held()) {
        return std::unexpected(query_in_flight_message());
    }
    if (auto tuned = tune_allocator_once(); !tuned) {
        return std::unexpected(tuned.error());
    }
    ir::NodePtr execution_plan;
    if (exec.collect_scanned_poison) {
        if (auto error = prepare_scanned_poison(node, registry, execution_plan)) {
            return std::unexpected(std::move(*error));
        }
    }
    auto op = build_operator(execution_plan ? *execution_plan : node, registry, scalars, externs,
                             exec, model_out);
    if (!op.has_value()) {
        return std::unexpected(std::move(op.error()));
    }
    auto table = materialize_operator(std::move(op.value()));
    if (table.has_value()) {
        if (exec.collect_poison) {
            if (auto error = collect_table_poison(*table)) {
                return std::unexpected(std::move(*error));
            }
        } else if (exec.keep_row_poison) {
            return table;
        } else {
            // A table kept with its poison (a `let`) holds no row poison and
            // no unplaced row: whether such a row exists, and where it is,
            // is decided here.
            for (const char* state : {ir::kRowPoisonColumn, ir::kUnplacedColumn}) {
                if (auto error = collect_columns_poison(*table, {state}, false)) {
                    return std::unexpected(std::move(*error));
                }
            }
        }
        clear_row_state(*table);
    }
    return table;
}

auto collect_table_poison(const Table& table) -> std::optional<std::string> {
    // The lowest poisoned row; at a tie its cells (leftmost first), then
    // whether it exists, then where it is.
    const PoisonSet* first = nullptr;
    const auto consider = [&](const PoisonPtr& poison) {
        if (poison != nullptr && !poison->empty() &&
            (first == nullptr || poison->rows.front() < first->rows.front())) {
            first = poison.get();
        }
    };
    for (const auto& entry : table.columns) {
        consider(entry.validity.poison);
    }
    consider(table.row_state.poisoned);
    consider(table.row_state.unplaced);
    if (first == nullptr) {
        return std::nullopt;
    }
    return panic_error(panic_site(first->sites.front()).message);
}

auto interpret_chunks(const ir::Node& node, const TableRegistry& registry,
                      const ScalarRegistry* scalars, const ExternRegistry* externs,
                      const ExecutionContext& exec, const TableChunkSink& sink)
    -> std::expected<void, std::string> {
    const QueryExecutionLease lease;
    if (!lease.held()) {
        return std::unexpected(query_in_flight_message());
    }
    if (auto tuned = tune_allocator_once(); !tuned) {
        return std::unexpected(tuned.error());
    }
    ir::NodePtr execution_plan;
    if (exec.collect_scanned_poison) {
        if (auto error = prepare_scanned_poison(node, registry, execution_plan)) {
            return std::unexpected(std::move(*error));
        }
    }
    auto op = build_operator(execution_plan ? *execution_plan : node, registry, scalars, externs,
                             exec, nullptr);
    if (!op.has_value()) {
        return std::unexpected(std::move(op.error()));
    }
    // Chunks arrive in result order, so the first poisoned one is collected.
    return drain_operator_chunks(std::move(op.value()),
                                 [&sink](Table chunk) -> std::expected<void, std::string> {
                                     if (auto error = collect_table_poison(chunk)) {
                                         return std::unexpected(std::move(*error));
                                     }
                                     clear_row_state(chunk);
                                     return sink(std::move(chunk));
                                 });
}

auto interpret(const ir::Node& node, const TableRegistry& registry, const ScalarRegistry* scalars,
               const ExternRegistry* externs, ModelResult* model_out)
    -> std::expected<Table, std::string> {
    // The environment is applied here, not left to each caller. Before this,
    // `ExecutionContext{}` was the only spelling available to a caller with no
    // opinion, and it meant "library defaults, ignore IBEX_*" — so every tool
    // that used this overload silently opted out of the knobs. `ibex_bench`
    // did, which made the suite's `-st` pass a second identical run of the
    // parallel binary and every ibex-vs-ibex-st ratio read exactly 1.00.
    // Nothing about that was visible in the output: `parallel` defaults to
    // true, so the work WAS parallel, and only the off switch and the stats
    // counter were dead.
    //
    // A caller that wants the environment ignored has a spelling for it —
    // build an ExecutionContext and pass it to the overload above. There was
    // no spelling for the opposite, which is the wrong way round for variables
    // named IBEX_*.
    ExecutionContext exec;
    configure_parallel_from_env(exec);
    return interpret(node, registry, scalars, externs, model_out, exec);
}

auto invoke_table_consumer(const ExternRegistry& externs, const std::string& callee,
                           const Table& input, const ExternArgs& args)
    -> std::expected<void, std::string> {
    const auto* function = externs.find(callee);
    if (function == nullptr) {
        return std::unexpected("unknown table consumer: " + callee);
    }
    if (!function->first_arg_is_table || !function->table_consumer_func) {
        return std::unexpected("extern function is not a table consumer: " + callee);
    }
    auto result = function->table_consumer_func(input, args);
    if (!result.has_value()) {
        return std::unexpected(result.error());
    }
    return {};
}

auto collect_join_inputs(const Table& left, const Table& right, ir::JoinKind kind,
                         const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                         ir::NullMatch null_match, const ir::JoinExpect& expect,
                         ir::MatchSelection take, const ir::JoinSuffixPolicy& suffix)
    -> std::optional<std::string> {
    for (std::size_t side = 0; side < 2; ++side) {
        const Table& input = side == 0 ? left : right;
        auto names = ir::join_uncarried_keys(kind, predicate != nullptr, keys, null_match, expect,
                                             take, suffix, side);
        if (predicate != nullptr) {
            for (auto& name : ir::join_predicate_reads(*predicate, side)) {
                names.push_back(std::move(name));
            }
        }
        if (auto error = collect_columns_poison(input, names, false)) {
            return error;
        }
    }
    return std::nullopt;
}

auto join_tables(const Table& left, const Table& right, ir::JoinKind kind,
                 const std::vector<ir::JoinKey>& keys, const ir::Expr* predicate,
                 const ScalarRegistry* scalars, const ir::JoinSuffixPolicy& suffix,
                 ir::NullMatch null_match, const ir::JoinExpect& expect, ir::MatchSelection take,
                 AsofOptions asof) -> std::expected<Table, std::string> {
    // A caller of this API (each `ops::*_join`) has no pass below it to
    // collect what the join does not carry, so it is collected here.
    if (auto error = collect_join_inputs(left, right, kind, keys, predicate, null_match, expect,
                                         take, suffix)) {
        return std::unexpected(std::move(*error));
    }
    return join_table_impl(left, right, kind, keys, predicate, scalars, join_predicate_mask, suffix,
                           {}, null_match, expect, take, nullptr, asof);
}

auto extract_scalar(const Table& table, const std::string& column, bool zero_rows_is_null)
    -> std::expected<ScalarValue, std::string> {
    const auto* entry = table.find_entry(column);
    if (table.rows() == 0 && zero_rows_is_null) {
        // No row, but the column still has a type: the null is of it.
        if (entry == nullptr || entry->column == nullptr) {
            return std::unexpected("column not found: " + column);
        }
        return ScalarValue{null_of_column(*entry->column)};
    }
    if (table.rows() != 1) {
        return std::unexpected("scalar() requires exactly one row");
    }
    if (entry == nullptr || entry->column == nullptr) {
        return std::unexpected("column not found: " + column);
    }
    // A null cell yields a null scalar of the column's type, not an error --
    // see SPEC.md §6.7.
    if (entry->validity.has_value() && !(*entry->validity)[0]) {
        return ScalarValue{null_of_column(*entry->column)};
    }
    return scalar_from_column(*entry->column, 0);
}

auto extract_scalar_or(const Table& table, const std::string& column, bool zero_rows_is_null,
                       const ir::Expr* fallback, const ScalarRegistry* scalars,
                       const ExternRegistry* externs) -> std::expected<ScalarValue, std::string> {
    if (fallback == nullptr) {
        return extract_scalar(table, column, zero_rows_is_null);
    }
    const auto* entry = table.find_entry(column);
    if (entry == nullptr || entry->column == nullptr) {
        return std::unexpected("column not found: " + column);
    }
    const bool panics = ir::is_panic_call(*fallback);
    const auto* call = std::get_if<ir::CallExpr>(&fallback->node);
    const bool null_default = call != nullptr && call->callee == "__null";
    // A default of the wrong type is an error whether or not the table has
    // a row: the data must not decide whether the program is accepted.
    std::optional<ScalarValue> fitted;
    if (!panics && !null_default) {
        auto value = evaluate_scalar_expr(*fallback, scalars, externs);
        if (!value) {
            return value;
        }
        auto fit = fit_scalar_default(table, column, std::move(*value));
        if (!fit) {
            return fit;
        }
        fitted = std::move(*fit);
    }
    if (table.rows() != 0) {
        return extract_scalar(table, column, zero_rows_is_null);
    }
    if (panics) {
        return std::unexpected(panic_error(ir::panic_message(*fallback)));
    }
    if (null_default) {
        return ScalarValue{null_of_column(*entry->column)};
    }
    return std::move(*fitted);
}

auto fit_scalar_default(const Table& table, const std::string& column, ScalarValue value)
    -> std::expected<ScalarValue, std::string> {
    const auto* entry = table.find_entry(column);
    if (entry == nullptr || entry->column == nullptr) {
        return std::unexpected("column not found: " + column);
    }
    const NullScalar null = null_of_column(*entry->column);
    if (is_null_scalar(value)) {
        return ScalarValue{null};
    }
    if (null.kind == ScalarKind::Double) {
        if (const auto* whole = std::get_if<std::int64_t>(&value)) {
            return ScalarValue{static_cast<double>(*whole)};
        }
    }
    if (scalar_kind(value) != null.kind) {
        return std::unexpected("scalar(): the default must have the column's type");
    }
    return value;
}

namespace {

/// Calls `visit` on each direct operand of `expr` (`E`: `ir::Expr`, const or not).
template <typename E, typename Visit>
void for_each_child_expr(E& expr, const Visit& visit) {
    const auto child = [&](auto& ptr) {
        if (ptr) {
            visit(*ptr);
        }
    };
    std::visit(
        [&](auto& node) {
            using N = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<N, ir::BinaryExpr> || std::is_same_v<N, ir::CompareExpr> ||
                          std::is_same_v<N, ir::LogicalExpr>) {
                child(node.left);
                child(node.right);
            } else if constexpr (std::is_same_v<N, ir::IsNullExpr>) {
                child(node.operand);
            } else if constexpr (std::is_same_v<N, ir::CallExpr>) {
                for (auto& arg : node.args) {
                    child(arg);
                }
                for (auto& named : node.named_args) {
                    child(named.value);
                }
            }
        },
        expr.node);
}

}  // namespace

auto evaluate_with_scalar_sources(const ir::Expr& value, std::span<const LazyScalarSource> sources,
                                  const ScalarRegistry* scalars, const ExternRegistry* externs)
    -> std::expected<ScalarValue, std::string> {
    if (sources.empty()) {
        return evaluate_scalar_expr(value, scalars, externs);
    }
    ScalarRegistry local = scalars != nullptr ? *scalars : ScalarRegistry{};
    robin_hood::unordered_map<std::string, std::size_t> index;
    std::vector<bool> evaluated(sources.size(), false);
    for (std::size_t i = 0; i < sources.size(); ++i) {
        index.emplace(sources[i].name, i);
    }
    const auto evaluate_source = [&](std::size_t i) -> std::optional<std::string> {
        if (evaluated[i]) {
            return std::nullopt;
        }
        auto result = sources[i].evaluate();
        if (!result) {
            return std::move(result.error());
        }
        local.insert_or_assign(sources[i].name, std::move(*result));
        evaluated[i] = true;
        return std::nullopt;
    };
    // A source of unknown type is evaluated now; the rest stand as their
    // type's null until reached, which only types them.
    for (std::size_t i = 0; i < sources.size(); ++i) {
        if (const auto& null = sources[i].null; null.has_value()) {
            local.insert_or_assign(sources[i].name, ScalarValue{*null});
        } else if (auto error = evaluate_source(i)) {
            return std::unexpected(std::move(*error));
        }
    }
    // Whether `expr` reads a source not yet evaluated.
    const auto pending = [&](const auto& self, const ir::Expr& expr) -> bool {
        if (const auto* ref = std::get_if<ir::ColumnRef>(&expr.node)) {
            const auto it = index.find(ref->name);
            return it != index.end() && !evaluated[it->second];
        }
        bool found = false;
        for_each_child_expr(expr,
                            [&](const ir::Expr& child) { found = found || self(self, child); });
        return found;
    };
    // `expr`, evaluated now and put back as its value: what decides a branch
    // is evaluated once.
    std::size_t decided = 0;
    const auto decide = [&](ir::Expr& expr) -> std::expected<ScalarValue, std::string> {
        auto result = evaluate_scalar_expr(expr, &local, externs);
        if (!result) {
            return result;
        }
        std::string name = "__ibex_decided_" + std::to_string(decided++);
        local.insert_or_assign(name, *result);
        expr.node = ir::ColumnRef{.name = std::move(name), .lexical = true};
        return result;
    };
    const auto is_bool = [](const ScalarValue& v, bool want) {
        const auto* b = std::get_if<bool>(&v);
        return b != nullptr && *b == want;
    };
    // Evaluates the sources `expr` reaches.
    const auto reach = [&](const auto& self, ir::Expr& expr) -> std::optional<std::string> {
        if (!pending(pending, expr)) {
            return std::nullopt;
        }
        if (const auto* ref = std::get_if<ir::ColumnRef>(&expr.node)) {
            return evaluate_source(index.at(ref->name));
        }
        if (auto* logical = std::get_if<ir::LogicalExpr>(&expr.node);
            logical != nullptr && logical->right) {
            if (auto error = self(self, *logical->left)) {
                return error;
            }
            if (!pending(pending, *logical->right)) {
                return std::nullopt;
            }
            auto left = decide(*logical->left);
            if (!left) {
                return std::move(left.error());
            }
            // `false && _` and `true || _` do not read their right side.
            if (is_bool(*left, logical->op == ir::LogicalOp::Or)) {
                return std::nullopt;
            }
            return self(self, *logical->right);
        }
        if (auto* call = std::get_if<ir::CallExpr>(&expr.node);
            call != nullptr && (call->callee == "__case" || call->callee == "coalesce" ||
                                (call->callee == "fill_null" && call->args.size() == 2))) {
            auto& args = call->args;
            const auto rest_pending = [&](std::size_t from) {
                for (std::size_t k = from; k < args.size(); ++k) {
                    if (args[k] && pending(pending, *args[k])) {
                        return true;
                    }
                }
                return false;
            };
            // `fill_null(x, v)` reads `v` only where `x` is null, as `coalesce`
            // reads its later arguments.
            if (call->callee != "__case") {
                for (std::size_t k = 0; k < args.size(); ++k) {
                    if (auto error = self(self, *args[k])) {
                        return error;
                    }
                    if (!rest_pending(k + 1)) {
                        return std::nullopt;
                    }
                    auto arg = decide(*args[k]);
                    if (!arg) {
                        return std::move(arg.error());
                    }
                    if (!std::holds_alternative<NullScalar>(*arg)) {
                        return std::nullopt;
                    }
                }
                return std::nullopt;
            }
            // `__case(condition, value, ..., else)`: a null condition is not taken.
            for (std::size_t k = 0; k + 1 < args.size(); k += 2) {
                if (auto error = self(self, *args[k])) {
                    return error;
                }
                if (!rest_pending(k + 1)) {
                    return std::nullopt;
                }
                auto condition = decide(*args[k]);
                if (!condition) {
                    return std::move(condition.error());
                }
                if (is_bool(*condition, true)) {
                    return self(self, *args[k + 1]);
                }
            }
            return args.empty() ? std::nullopt : self(self, *args.back());
        }
        std::optional<std::string> error;
        for_each_child_expr(expr, [&](ir::Expr& child) {
            if (!error) {
                error = self(self, child);
            }
        });
        return error;
    };
    ir::Expr working = value;
    if (auto error = reach(reach, working)) {
        return std::unexpected(std::move(*error));
    }
    return evaluate_scalar_expr(working, &local, externs);
}

auto materialize_deferred_scalar_bindings(std::span<const ir::DeferredScalarBinding> bindings,
                                          const TableRegistry& tables, ScalarRegistry& scalars,
                                          const ExternRegistry* externs)
    -> std::expected<void, std::string> {
    for (const auto& binding : bindings) {
        std::vector<LazyScalarSource> sources;
        sources.reserve(binding.sources.size());
        for (const auto& source : binding.sources) {
            sources.push_back(LazyScalarSource{
                .name = source.tmp_name,
                .null = source.null,
                .evaluate = [&] -> std::expected<ScalarValue, std::string> {
                    if (source.plan == nullptr) {
                        return std::unexpected("missing subplan");
                    }
                    auto table = interpret(*source.plan, tables, &scalars, externs);
                    if (!table) {
                        return std::unexpected(table.error());
                    }
                    const std::string column = source.column.value_or(
                        table->columns.empty() ? std::string{} : table->columns.front().name);
                    if (!source.column.has_value() && table->columns.size() != 1) {
                        return std::unexpected("scalar(<table>): '" + binding.name +
                                               "' subquery must have exactly one column");
                    }
                    return extract_scalar_or(*table, column, /*zero_rows_is_null=*/!source.column,
                                             source.fallback ? &*source.fallback : nullptr,
                                             &scalars, externs);
                }});
        }
        auto result = evaluate_with_scalar_sources(binding.value, sources, &scalars, externs);
        if (!result) {
            return std::unexpected("deferred scalar '" + binding.name + "': " + result.error());
        }
        scalars.insert_or_assign(binding.name, std::move(*result));
    }
    return {};
}

auto is_scalar_builtin(std::string_view name) -> bool {
    // The registry also holds column-kind builtins (Generators); "scalar
    // builtin" means the row-local kind only, as before the generalization.
    const auto* fn = find_builtin(name);
    return fn != nullptr && std::holds_alternative<ScalarExec>(fn->exec);
}

auto eval_scalar_builtin(std::string_view name, const std::vector<ScalarValue>& args)
    -> std::expected<ScalarValue, std::string> {
    const auto* found = find_builtin(name);
    const auto* scalar_exec = found != nullptr ? std::get_if<ScalarExec>(&found->exec) : nullptr;
    if (scalar_exec == nullptr || scalar_exec->eval == nullptr) {
        return std::unexpected("not a scalar builtin: " + std::string(name));
    }
    const auto argc = static_cast<int>(args.size());
    if (argc < found->min_args || (found->max_args >= 0 && argc > found->max_args)) {
        return std::unexpected(std::string(name) + ": wrong number of arguments");
    }
    // The registry evaluates ScalarValue; conversion to and from ScalarValue is
    // lossless, including ScalarValue's ibex::NullScalar null alternative.
    std::vector<ScalarValue> expr_args;
    expr_args.reserve(args.size());
    for (const auto& a : args) {
        expr_args.push_back(a);
    }
    auto result = scalar_exec->eval(name, expr_args);
    if (!result) {
        return std::unexpected(result.error());
    }
    if (std::holds_alternative<NullScalar>(*result)) {
        // A null result is of the builtin's return type, which its argument
        // types (a typed null's included) determine.
        std::vector<ExprType> types;
        types.reserve(args.size());
        for (const auto& a : args) {
            types.push_back(expr_type_of_kind(scalar_kind(a)));
        }
        if (!found->infer) {
            return std::unexpected(std::string(name) + ": cannot type a null result");
        }
        auto returned = found->infer(name, types);
        if (!returned) {
            return std::unexpected(returned.error());
        }
        return ScalarValue{null_of_expr_type(*returned)};
    }
    return *result;
}

auto aggregate_series(std::string_view name, const ColumnValue& column, double param)
    -> std::expected<ScalarValue, std::string> {
    auto func = parse_aggregate_func(name);
    if (!func.has_value()) {
        return std::unexpected("not an aggregate function: " + std::string(name));
    }
    // Reduce the series via the shared aggregate kernel on a one-column table.
    Table t;
    t.add_column("__series", column);
    ir::AggSpec spec{
        .func = *func,
        .column = ir::ColumnRef{.name = "__series"},
        .alias = "__agg",
        .param = param,
    };
    auto agg = aggregate_table(t, {}, std::vector<ir::AggSpec>{std::move(spec)});
    if (!agg.has_value()) {
        return std::unexpected(agg.error());
    }
    const auto* entry = agg->find_entry("__agg");
    if (entry == nullptr || entry->column == nullptr) {
        return std::unexpected(std::string(name) + "(): produced no result");
    }
    // An aggregate with no valid observations reduces to a null scalar of its
    // result type, consistent with the column path.
    if (entry->validity.has_value() && !(*entry->validity)[0]) {
        return ScalarValue{null_of_column(*entry->column)};
    }
    return scalar_from_column(*entry->column, 0);
}

}  // namespace ibex::runtime
