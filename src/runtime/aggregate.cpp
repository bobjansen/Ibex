// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// aggregate.cpp — grouped and global aggregation: aggregate_table, the
// aggregate-call parser/spec builder, compound aggregate scalar evaluation,
// and the broadcast (update+by mixed aggregate) path.
// Split out of interpreter.cpp; shared declarations live in interpreter_internal.hpp.

#include <ibex/core/column.hpp>
#include <ibex/core/compiler.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <expected>
#include <limits>
#include <memory>
#include <optional>
#include <robin_hood.h>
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

#include "float_extrema.hpp"
#include "interpreter_internal.hpp"
#include "runtime_internal.hpp"
#include "welford.hpp"

namespace ibex::runtime {

namespace {
// Counts are already shifted to the caller's destination bins. Keep source
// bounds and validity dispatch outside the row loop, away from captured state
// in the general aggregate evaluator.
IBEX_NOINLINE void count_collect_groups(const std::uint32_t* groups, std::size_t rows,
                                        const ValidityBitmap* validity,
                                        std::size_t* counts) noexcept {
    if (validity == nullptr) {
        for (std::size_t row = 0; row < rows; ++row) {
            ++counts[groups[row]];
        }
    } else {
        for (std::size_t row = 0; row < rows; ++row) {
            if ((*validity)[row]) {
                ++counts[groups[row]];
            }
        }
    }
}
}  // namespace

auto global_aggregate_of_empty(const std::vector<ColumnEntry>& empty_columns,
                               const std::vector<ir::AggSpec>& aggregations)
    -> std::vector<ColumnEntry> {
    std::vector<ColumnEntry> row;
    row.reserve(empty_columns.size());
    for (const ColumnEntry& entry : empty_columns) {
        const auto spec = std::ranges::find(aggregations, entry.name, &ir::AggSpec::alias);
        // A sum over no values is 0 (SPEC §3): like a count, it has an answer.
        const bool counts =
            spec != aggregations.end() &&
            (spec->func == ir::AggFunc::Count || spec->func == ir::AggFunc::CountDistinct ||
             spec->func == ir::AggFunc::Sum);
        // Copying the empty column keeps its type and metadata (a Decimal's
        // precision/scale, a Categorical's dictionary) for the one row added.
        ColumnValue column = *entry.column;
        std::visit(
            [&](auto& col) {
                using Col = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<Col, Column<std::int64_t>>) {
                    col.resize(1, 0);
                } else if constexpr (std::is_same_v<Col, Column<Categorical>>) {
                    // A code needs a dictionary entry to point at, even under
                    // a null: an empty dictionary has no valid code 0.
                    col.push_back(std::string_view{});
                } else {
                    col.resize(1);
                }
            },
            column);
        ColumnEntry out{.name = entry.name,
                        .column = std::make_shared<ColumnValue>(std::move(column)),
                        .validity = std::nullopt};
        if (!counts) {
            out.validity = Nullness::fresh(ValidityBitmap(1, false));
        }
        row.push_back(std::move(out));
    }
    return row;
}

void zero_fill_sums(std::vector<ColumnEntry>& columns,
                    const std::vector<ir::AggSpec>& aggregations) {
    for (const ir::AggSpec& spec : aggregations) {
        if (spec.func != ir::AggFunc::Sum) {
            continue;
        }
        const auto entry = std::ranges::find(columns, spec.alias, &ColumnEntry::name);
        if (entry == columns.end()) {
            continue;
        }
        const std::optional<ValidityBitmap>& present = entry->validity.validity();
        if (!present.has_value()) {
            continue;
        }
        const ValidityBitmap& validity = *present;
        const PoisonPtr& poison = entry->validity.poison;
        const std::size_t rows = validity.size();
        bool any_null = false;
        bool any_poison = false;
        for (std::size_t r = 0; r < rows; ++r) {
            if (!validity[r]) {
                if (poison != nullptr && poison->site_of(r).has_value()) {
                    any_poison = true;
                } else {
                    any_null = true;
                }
            }
        }
        if (!any_null) {
            continue;
        }
        ColumnValue column = *entry->column;
        ValidityBitmap kept(rows, true);
        std::visit(
            [&](auto& col) {
                using Col = std::decay_t<decltype(col)>;
                using T = Col::value_type;
                if constexpr (std::is_same_v<T, std::int64_t> || std::is_same_v<T, double> ||
                              std::is_same_v<T, Decimal>) {
                    for (std::size_t r = 0; r < rows; ++r) {
                        if (validity[r]) {
                            continue;
                        }
                        if (poison != nullptr && poison->site_of(r).has_value()) {
                            kept.set(r, false);
                        } else {
                            col[r] = T{};
                        }
                    }
                }
            },
            column);
        entry->column = std::make_shared<ColumnValue>(std::move(column));
        if (any_poison) {
            entry->validity = Nullness(Nullness::Base(std::move(kept)), poison);
        } else {
            entry->validity.reset();
        }
    }
}

namespace {
auto aggregate_table_kernels(const Table& input, const std::vector<ir::ColumnRef>& group_by,
                             const std::vector<ir::AggSpec>& aggregations,
                             const ExecutionContext* exec) -> std::expected<Table, std::string>;
}  // namespace

auto aggregate_table(const Table& input, const std::vector<ir::ColumnRef>& group_by,
                     const std::vector<ir::AggSpec>& aggregations, const ExecutionContext* exec)
    -> std::expected<Table, std::string> {
    auto result = aggregate_table_kernels(input, group_by, aggregations, exec);
    if (result.has_value()) {
        zero_fill_sums(result->columns, aggregations);
    }
    return result;
}

auto aggregate_whole_table(const Table& input, ir::AggSpec aggregation)
    -> std::expected<Table, std::string> {
    const std::vector<ir::AggSpec> aggregations{std::move(aggregation)};
    auto result = aggregate_table(input, {}, aggregations, nullptr);
    if (!result.has_value() || result->rows() != 0) {
        return result;
    }
    Table row;
    for (auto& entry : global_aggregate_of_empty(result->columns, aggregations)) {
        row.add_column_shared(std::move(entry.name), std::move(entry.column),
                              std::move(entry.validity));
    }
    return row;
}

namespace {

/// Whether `agg` picks one of a Date or Timestamp column's values by its order
/// or position, which its days or nanoseconds do just as well.
auto is_temporal_pick(const Table& input, const ir::AggSpec& agg) -> bool {
    if (agg.func != ir::AggFunc::Min && agg.func != ir::AggFunc::Max &&
        agg.func != ir::AggFunc::First && agg.func != ir::AggFunc::Last) {
        return false;
    }
    const auto* column = input.find(agg.column.name);
    return column != nullptr && (std::holds_alternative<Column<Date>>(*column) ||
                                 std::holds_alternative<Column<Timestamp>>(*column));
}

/// `aggregations`, with each temporal pick reduced as an Int64 column of days
/// or nanoseconds and its result turned back: the accumulators below hold
/// numbers and text only.
auto aggregate_temporal_picks(const Table& input, const std::vector<ir::ColumnRef>& group_by,
                              const std::vector<ir::AggSpec>& aggregations,
                              const ExecutionContext* exec) -> std::expected<Table, std::string> {
    Table working = input;
    std::vector<ir::AggSpec> specs = aggregations;
    robin_hood::unordered_map<std::string, std::string> stand_ins;
    for (auto& spec : specs) {
        if (!is_temporal_pick(input, spec)) {
            continue;
        }
        const auto [it, fresh] =
            stand_ins.try_emplace(spec.column.name, "__ibex_temporal_" + spec.column.name);
        if (fresh) {
            const auto* entry = input.find_entry(spec.column.name);
            Column<std::int64_t> units;
            units.resize(input.rows());
            const auto fill = [&](const auto& values, auto unit) {
                for (std::size_t row = 0; row < values.size(); ++row) {
                    units[row] = unit(values[row]);
                }
            };
            if (const auto* dates = std::get_if<Column<Date>>(entry->column.get())) {
                fill(*dates, [](Date v) { return std::int64_t{v.days}; });
            } else {
                fill(std::get<Column<Timestamp>>(*entry->column),
                     [](Timestamp v) { return v.nanos; });
            }
            if (entry->validity.has_value()) {
                working.add_column(it->second, std::move(units), *entry->validity);
            } else {
                working.add_column(it->second, std::move(units));
            }
        }
        spec.column.name = it->second;
    }
    auto result = aggregate_table(working, group_by, specs, exec);
    if (!result.has_value()) {
        return result;
    }
    for (std::size_t i = 0; i < aggregations.size(); ++i) {
        if (!is_temporal_pick(input, aggregations[i])) {
            continue;
        }
        // The aggregates follow the group keys, in order.
        const std::size_t at = group_by.size() + i;
        const auto& units = std::get<Column<std::int64_t>>(*result->columns[at].column);
        const auto restore = [&](auto make) {
            Column<decltype(make(std::int64_t{}))> values;
            values.reserve(units.size());
            for (const std::int64_t unit : units) {
                values.push_back(make(unit));
            }
            auto validity = std::move(result->columns[at].validity);
            result->replace_column(at, with_meta_of(ColumnValue{std::move(values)},
                                                    *input.find(aggregations[i].column.name)));
            result->columns[at].validity = std::move(validity);
        };
        if (std::holds_alternative<Column<Date>>(*input.find(aggregations[i].column.name))) {
            restore([](std::int64_t v) { return Date{static_cast<std::int32_t>(v)}; });
        } else {
            restore([](std::int64_t v) { return Timestamp{v}; });
        }
    }
    return result;
}

// NOLINTNEXTLINE(readability-function-size)
auto aggregate_table_kernels(const Table& input, const std::vector<ir::ColumnRef>& group_by,
                             const std::vector<ir::AggSpec>& aggregations,
                             const ExecutionContext* exec) -> std::expected<Table, std::string> {
    // sql_max differs from max only in how it ranks NaN, so over anything but
    // Float64 it is max, and the paths below meet it only on Float64.
    if (std::ranges::any_of(aggregations, [&](const ir::AggSpec& agg) {
            const auto* col = input.find(agg.column.name);
            return agg.func == ir::AggFunc::SqlMax &&
                   (col == nullptr || !std::holds_alternative<Column<double>>(*col));
        })) {
        std::vector<ir::AggSpec> as_max = aggregations;
        for (auto& agg : as_max) {
            const auto* col = input.find(agg.column.name);
            if (agg.func == ir::AggFunc::SqlMax &&
                (col == nullptr || !std::holds_alternative<Column<double>>(*col))) {
                agg.func = ir::AggFunc::Max;
            }
        }
        return aggregate_table(input, group_by, as_max, exec);
    }
    if (std::ranges::any_of(aggregations,
                            [&](const ir::AggSpec& agg) { return is_temporal_pick(input, agg); })) {
        return aggregate_temporal_picks(input, group_by, aggregations, exec);
    }
    // A Decimal input needs int128 accumulators with checked overflow, which
    // the fixed-width slots below do not have; that path delegates any other
    // aggregate in the query back here.
    for (const auto& agg : aggregations) {
        if (agg.func == ir::AggFunc::Count) {
            continue;
        }
        if (const auto* col = input.find(agg.column.name);
            col != nullptr && std::holds_alternative<Column<Decimal>>(*col)) {
            return aggregate_table_decimal(input, group_by, aggregations, exec);
        }
    }
    std::vector<const ColumnValue*> group_columns;
    group_columns.reserve(group_by.size());
    for (const auto& key : group_by) {
        const auto* column = input.find(key.name);
        if (column == nullptr) {
            return std::unexpected("group-by column not found: " + key.name +
                                   " (available: " + format_columns(input) + ")");
        }
        group_columns.push_back(column);
    }

    std::vector<const Column<Categorical>*> group_cats;
    group_cats.reserve(group_columns.size());
    for (const auto* col : group_columns) {
        if (const auto* cat = std::get_if<Column<Categorical>>(col)) {
            group_cats.push_back(cat);
        } else {
            group_cats.push_back(nullptr);
        }
    }

    // A key column's nulls have to become their own group. Every path below keys
    // off the column's *value*, and a null slot's payload is unspecified, so
    // without this a null key would silently merge into whichever genuine group
    // its leftover payload happens to match, and the null group would vanish
    // from the result.
    //
    // Only a key column that actually has nulls pays for this: when there are
    // none — the overwhelmingly common case — the fast paths below run exactly
    // as before.
    std::vector<const ValidityBitmap*> group_validity;
    group_validity.reserve(group_by.size());
    bool has_null_keys = false;
    for (const auto& key : group_by) {
        const auto* entry = input.find_entry(key.name);
        if (entry != nullptr && entry->validity.has_value()) {
            group_validity.push_back(&*entry->validity);
            has_null_keys = true;
        } else {
            group_validity.push_back(nullptr);
        }
    }

    std::vector<const ColumnValue*> agg_columns;
    agg_columns.reserve(aggregations.size());
    std::vector<const ColumnEntry*> agg_entries;
    agg_entries.reserve(aggregations.size());
    for (const auto& agg : aggregations) {
        if (agg.func == ir::AggFunc::Count) {
            agg_columns.push_back(nullptr);
            agg_entries.push_back(nullptr);
            continue;
        }
        const auto* entry = input.find_entry(agg.column.name);
        if (entry == nullptr) {
            return std::unexpected("aggregate column not found: " + agg.column.name +
                                   " (available: " + format_columns(input) + ")");
        }
        agg_entries.push_back(entry);
        agg_columns.push_back(entry->column.get());
    }

    // The `y` of cov(x, y) / corr(x, y); nullptr for every other aggregate.
    std::vector<const ColumnEntry*> paired_entries(aggregations.size(), nullptr);
    for (std::size_t i = 0; i < aggregations.size(); ++i) {
        if (!ir::agg_is_paired(aggregations[i].func)) {
            continue;
        }
        const auto* entry = input.find_entry(aggregations[i].paired.name);
        if (entry == nullptr) {
            return std::unexpected("aggregate column not found: " + aggregations[i].paired.name +
                                   " (available: " + format_columns(input) + ")");
        }
        paired_entries[i] = entry;
    }

    std::vector<const ValidityBitmap*> agg_validity;
    agg_validity.reserve(aggregations.size());
    bool has_nullable_agg_inputs = false;
    for (const auto* entry : agg_entries) {
        if (entry != nullptr && entry->validity.has_value()) {
            agg_validity.push_back(&*entry->validity);
            has_nullable_agg_inputs = true;
        } else {
            agg_validity.push_back(nullptr);
        }
    }

    struct AggPlanItem {
        ir::AggFunc func = ir::AggFunc::Sum;
        ExprType kind = ExprType::Int;
        double param = 0.0;  ///< Function-specific parameter (e.g. EWMA alpha).
        const Column<std::int64_t>* int_col = nullptr;
        const Column<double>* dbl_col = nullptr;
        const Column<std::string>* str_col = nullptr;
        const Column<Categorical>* cat_col = nullptr;
    };

    std::vector<AggPlanItem> plan;
    plan.reserve(aggregations.size());
    bool numeric_only = true;
    bool has_complex_agg = false;  // true when Median/Stddev/Ewma require the row-wise path
    for (std::size_t i = 0; i < aggregations.size(); ++i) {
        const auto& agg = aggregations[i];
        AggPlanItem item;
        item.func = agg.func;
        item.param = agg.param;
        if (agg.func == ir::AggFunc::Count) {
            item.kind = ExprType::Int;
        } else {
            item.kind = expr_type_for_column(*agg_columns[i]);
            if (const auto* int_col = std::get_if<Column<std::int64_t>>(agg_columns[i])) {
                item.int_col = int_col;
            } else if (const auto* dbl_col = std::get_if<Column<double>>(agg_columns[i])) {
                item.dbl_col = dbl_col;
            } else if (const auto* str_col = std::get_if<Column<std::string>>(agg_columns[i])) {
                item.str_col = str_col;
            } else if (const auto* cat_col = std::get_if<Column<Categorical>>(agg_columns[i])) {
                item.cat_col = cat_col;
            }
        }

        if ((item.kind == ExprType::Date || item.kind == ExprType::Timestamp) &&
            agg.func != ir::AggFunc::CountDistinct && agg.func != ir::AggFunc::FirstNull &&
            agg.func != ir::AggFunc::LastNull) {
            return std::unexpected("date/time aggregation not supported");
        }

        if (item.kind == ExprType::String &&
            (agg.func == ir::AggFunc::Sum || agg.func == ir::AggFunc::SumOrNull ||
             agg.func == ir::AggFunc::Mean || agg.func == ir::AggFunc::Median ||
             agg.func == ir::AggFunc::Stddev || agg.func == ir::AggFunc::Ewma ||
             agg.func == ir::AggFunc::Quantile || agg.func == ir::AggFunc::Skew ||
             agg.func == ir::AggFunc::Kurtosis)) {
            return std::unexpected("string aggregation not supported");
        }

        if (agg.func == ir::AggFunc::JoinText && item.kind != ExprType::String) {
            return std::unexpected(
                "join_text(" + agg.column.name +
                ", ...): the column must be text (convert with String(x) first)");
        }

        if (ir::agg_is_paired(agg.func)) {
            const auto numeric = [](const ColumnValue& column) {
                return std::holds_alternative<Column<std::int64_t>>(column) ||
                       std::holds_alternative<Column<double>>(column);
            };
            if (!numeric(*agg_columns[i]) || !numeric(*paired_entries[i]->column)) {
                return std::unexpected(
                    std::string(agg.func == ir::AggFunc::Cov    ? "cov"
                                : agg.func == ir::AggFunc::Corr ? "corr"
                                                                : "corr_or_nan") +
                    "(" + agg.column.name + ", " + agg.paired.name +
                    "): both columns must be Int64 or Float64 (convert with Float64(x) first)");
            }
            item.kind = ExprType::Double;
        }

        if (agg.func == ir::AggFunc::FirstNull || agg.func == ir::AggFunc::LastNull ||
            agg.func == ir::AggFunc::SqlMax || agg.func == ir::AggFunc::Median ||
            agg.func == ir::AggFunc::Stddev || agg.func == ir::AggFunc::Ewma ||
            agg.func == ir::AggFunc::Quantile || agg.func == ir::AggFunc::Skew ||
            agg.func == ir::AggFunc::Kurtosis || agg.func == ir::AggFunc::CountDistinct ||
            agg.func == ir::AggFunc::JoinText || ir::agg_is_paired(agg.func)) {
            // CountDistinct keeps a per-group set of seen values -- like the
            // moment aggregates it cannot be folded into a scalar accumulator,
            // so it takes the row-wise grouping path below.
            has_complex_agg = true;
            numeric_only = false;
        } else if (agg.func == ir::AggFunc::First || agg.func == ir::AggFunc::Last) {
            // Numeric First/Last use fixed-width slots. Boolean values need
            // the generic scalar path, including when no other aggregate does.
            if (item.kind == ExprType::Bool) {
                has_complex_agg = true;
            }
            if (item.kind != ExprType::Int && item.kind != ExprType::Double) {
                numeric_only = false;
            }
        } else if (agg.func != ir::AggFunc::Count && agg.func != ir::AggFunc::Sum &&
                   agg.func != ir::AggFunc::SumOrNull && agg.func != ir::AggFunc::Mean &&
                   agg.func != ir::AggFunc::Min && agg.func != ir::AggFunc::Max) {
            numeric_only = false;
        }
        if (item.kind == ExprType::String) {
            numeric_only = false;
        }

        plan.push_back(item);
    }

    // Paired global reductions have exactly one group. Do not discover that
    // group once per row or allocate a row-to-group array before reducing it.
    // Keep the validation above shared with the grouped/mixed-aggregate path.
    if (group_by.empty() && !aggregations.empty() &&
        std::ranges::all_of(aggregations,
                            [](const ir::AggSpec& agg) { return ir::agg_is_paired(agg.func); })) {
        return global_paired_aggregate(input, aggregations, exec);
    }

    auto make_state = [&] -> AggState {
        AggState state;
        state.slots.reserve(aggregations.size());
        for (const auto& i : plan) {
            AggSlot slot;
            slot.func = i.func;
            slot.kind = i.kind;
            state.slots.push_back(slot);
        }
        return state;
    };

    // Set once the aggregates are known: the ones a pass after grouping folds,
    // which update_state leaves alone. Empty when there are none.
    std::vector<char> after_grouping;
    const auto update_state = [&](AggSlot* slots, std::size_t row) -> std::optional<std::string> {
        for (std::size_t i = 0; i < aggregations.size(); ++i) {
            const auto& agg = aggregations[i];
            AggSlot& slot = slots[i];
            if (!after_grouping.empty() && after_grouping[i] != 0) {
                continue;
            }
            if (agg.func == ir::AggFunc::Count) {
                slot.count += 1;
                continue;
            }
            if (ir::agg_is_paired(agg.func)) {
                continue;  // the co-moment pass below, after grouping
            }
            // These reducers skip null rows. FirstNull/LastNull below select
            // an edge row independently of its validity.
            if ((agg.func == ir::AggFunc::Sum || agg.func == ir::AggFunc::SumOrNull ||
                 agg.func == ir::AggFunc::Mean || agg.func == ir::AggFunc::Min ||
                 agg.func == ir::AggFunc::Max || agg.func == ir::AggFunc::SqlMax ||
                 agg.func == ir::AggFunc::First || agg.func == ir::AggFunc::Last ||
                 agg.func == ir::AggFunc::Median || agg.func == ir::AggFunc::Stddev ||
                 agg.func == ir::AggFunc::Ewma || agg.func == ir::AggFunc::Quantile ||
                 agg.func == ir::AggFunc::Skew || agg.func == ir::AggFunc::Kurtosis) &&
                agg_validity[i] != nullptr && !(*agg_validity[i])[row]) {
                continue;
            }
            const ColumnValue& column = *agg_columns[i];
            if (agg.func == ir::AggFunc::SqlMax) {  // Float64 only, see the top
                const double value = std::get<Column<double>>(column)[row];
                slot.double_value =
                    slot.has_value ? float_sql_max(slot.double_value, value) : value;
                slot.has_value = true;
                continue;
            }
            if (agg.func == ir::AggFunc::FirstNull || agg.func == ir::AggFunc::LastNull) {
                // count records encounter, independently of the selected row's validity.
                if (agg.func == ir::AggFunc::FirstNull && slot.count != 0) {
                    continue;
                }
                slot.count = 1;
                slot.has_value = agg_validity[i] == nullptr || (*agg_validity[i])[row];
                if (slot.has_value) {
                    ScalarValue value = scalar_from_column(column, row);
                    if (const auto* iv = std::get_if<std::int64_t>(&value)) {
                        slot.int_value = *iv;
                    } else if (const auto* dv = std::get_if<double>(&value)) {
                        slot.double_value = *dv;
                    } else {
                        slot.text_value = std::move(value);
                    }
                }
                continue;
            }
            if (agg.func == ir::AggFunc::First) {
                if (!slot.has_value) {
                    ScalarValue value = scalar_from_column(column, row);
                    // append_agg_values_flat reads int_value/double_value for a
                    // numeric slot.kind (fast, no ScalarValue on the hot path
                    // elsewhere); keep this row-wise path's slot consistent with
                    // that contract instead of only writing first_value, which
                    // finalize would silently ignore for numeric columns.
                    if (const auto* iv = std::get_if<std::int64_t>(&value)) {
                        slot.int_value = *iv;
                    } else if (const auto* dv = std::get_if<double>(&value)) {
                        slot.double_value = *dv;
                    } else {
                        slot.text_value = std::move(value);
                    }
                }
                slot.has_value = true;
                continue;
            }
            if (agg.func == ir::AggFunc::Last) {
                ScalarValue value = scalar_from_column(column, row);
                if (const auto* iv = std::get_if<std::int64_t>(&value)) {
                    slot.int_value = *iv;
                } else if (const auto* dv = std::get_if<double>(&value)) {
                    slot.double_value = *dv;
                } else {
                    slot.text_value = std::move(value);
                }
                slot.has_value = true;
                continue;
            }
            if (agg.func == ir::AggFunc::Median || agg.func == ir::AggFunc::Quantile ||
                agg.func == ir::AggFunc::Skew || agg.func == ir::AggFunc::Kurtosis ||
                agg.func == ir::AggFunc::CountDistinct) {
                // Collected contiguously after grouping (reserve-then-fill from the
                // value column directly), not per row here — see the collect pass
                // below. Per-row push_back into one growing vector per group was the
                // dominant cost of median/quantile by-group. CountDistinct fills a
                // per-group set in its own pass after grouping for the same reason.
                continue;
            }
            if (agg.func == ir::AggFunc::Stddev) {
                double x{};
                if (std::holds_alternative<Column<std::int64_t>>(column)) {
                    x = static_cast<double>(
                        std::get<std::int64_t>(scalar_from_column(column, row)));
                } else {
                    x = std::get<double>(scalar_from_column(column, row));
                }
                slot.count += 1;
                welford_add(x, static_cast<std::size_t>(slot.count), slot.double_value, slot.m2);
                continue;
            }
            if (agg.func == ir::AggFunc::Ewma) {
                double x{};
                if (std::holds_alternative<Column<std::int64_t>>(column)) {
                    x = static_cast<double>(
                        std::get<std::int64_t>(scalar_from_column(column, row)));
                } else {
                    x = std::get<double>(scalar_from_column(column, row));
                }
                if (!slot.has_value) {
                    slot.double_value = x;
                    slot.has_value = true;
                } else {
                    // The EWMA alpha is a property of the AGGREGATION, not of
                    // the group — read it from the plan rather than storing a
                    // copy in every slot of every group. A second such
                    // parameter would otherwise cost another 8 bytes per group
                    // per aggregate for a value that never varies.
                    const double alpha = plan[i].param;
                    slot.double_value = (alpha * x) + ((1.0 - alpha) * slot.double_value);
                }
                continue;
            }
            if ((agg.func == ir::AggFunc::Min || agg.func == ir::AggFunc::Max) &&
                slot.kind == ExprType::String) {
                const std::string_view value = text_cell(column, row);
                if (!slot.has_value ||
                    text_extreme_replaces(agg.func, value,
                                          std::get<std::string>(slot.text_value))) {
                    slot.text_value = std::string(value);
                }
                slot.has_value = true;
                continue;
            }

            if (slot.kind == ExprType::Int) {
                std::int64_t value = 0;
                if (std::holds_alternative<Column<std::int64_t>>(column)) {
                    value = std::get<std::int64_t>(scalar_from_column(column, row));
                } else {
                    value = static_cast<std::int64_t>(
                        std::get<double>(scalar_from_column(column, row)));
                }
                switch (agg.func) {
                    case ir::AggFunc::Sum:
                    case ir::AggFunc::SumOrNull:
                        slot.int_value += value;
                        break;
                    case ir::AggFunc::Mean:
                        slot.double_value += static_cast<double>(value);
                        slot.count += 1;
                        break;
                    case ir::AggFunc::Min:
                        if (!slot.has_value || value < slot.int_value) {
                            slot.int_value = value;
                        }
                        break;
                    case ir::AggFunc::Max:
                        if (!slot.has_value || value > slot.int_value) {
                            slot.int_value = value;
                        }
                        break;
                    case ir::AggFunc::Count:
                    case ir::AggFunc::CountDistinct:
                    case ir::AggFunc::First:
                    case ir::AggFunc::Last:
                    case ir::AggFunc::FirstNull:
                    case ir::AggFunc::LastNull:
                    case ir::AggFunc::SqlMax:
                    case ir::AggFunc::Median:
                    case ir::AggFunc::Stddev:
                    case ir::AggFunc::Ewma:
                    case ir::AggFunc::Quantile:
                    case ir::AggFunc::Skew:
                    case ir::AggFunc::Kurtosis:
                    case ir::AggFunc::Cov:
                    case ir::AggFunc::Corr:
                    case ir::AggFunc::CorrOrNan:
                    case ir::AggFunc::JoinText:
                        break;
                }
                slot.has_value = true;
            } else {
                double value = 0.0;
                if (std::holds_alternative<Column<double>>(column)) {
                    value = std::get<double>(scalar_from_column(column, row));
                } else {
                    value = static_cast<double>(
                        std::get<std::int64_t>(scalar_from_column(column, row)));
                }
                switch (agg.func) {
                    case ir::AggFunc::Sum:
                    case ir::AggFunc::SumOrNull:
                        slot.double_value += value;
                        break;
                    case ir::AggFunc::Mean:
                        slot.double_value += value;
                        slot.count += 1;
                        break;
                    case ir::AggFunc::Min:
                        slot.double_value =
                            slot.has_value ? float_min(slot.double_value, value) : value;
                        break;
                    case ir::AggFunc::Max:
                        slot.double_value =
                            slot.has_value ? float_max(slot.double_value, value) : value;
                        break;
                    case ir::AggFunc::Count:
                    case ir::AggFunc::CountDistinct:
                    case ir::AggFunc::First:
                    case ir::AggFunc::Last:
                    case ir::AggFunc::FirstNull:
                    case ir::AggFunc::LastNull:
                    case ir::AggFunc::SqlMax:
                    case ir::AggFunc::Median:
                    case ir::AggFunc::Stddev:
                    case ir::AggFunc::Ewma:
                    case ir::AggFunc::Quantile:
                    case ir::AggFunc::Skew:
                    case ir::AggFunc::Kurtosis:
                    case ir::AggFunc::Cov:
                    case ir::AggFunc::Corr:
                    case ir::AggFunc::CorrOrNan:
                    case ir::AggFunc::JoinText:
                        break;
                }
                slot.has_value = true;
            }
        }
        return std::nullopt;
    };

    const auto update_state_numeric = [&](AggSlot* slots,
                                          std::size_t row) -> std::optional<std::string> {
        for (std::size_t i = 0; i < plan.size(); ++i) {
            const auto& item = plan[i];
            AggSlot& slot = slots[i];
            if (item.func == ir::AggFunc::Count) {
                slot.count += 1;
                continue;
            }
            if (item.func == ir::AggFunc::First) {
                if (!slot.has_value) {
                    if (item.int_col != nullptr) {
                        slot.int_value = (*item.int_col)[row];
                    } else if (item.dbl_col != nullptr) {
                        slot.double_value = (*item.dbl_col)[row];
                    }
                    slot.has_value = true;
                }
                continue;
            }
            if (item.func == ir::AggFunc::Last) {
                if (item.int_col != nullptr) {
                    slot.int_value = (*item.int_col)[row];
                } else if (item.dbl_col != nullptr) {
                    slot.double_value = (*item.dbl_col)[row];
                }
                slot.has_value = true;
                continue;
            }

            if (slot.kind == ExprType::Int) {
                std::int64_t value = 0;
                if (item.int_col != nullptr) {
                    value = (*item.int_col)[row];
                } else if (item.dbl_col != nullptr) {
                    value = static_cast<std::int64_t>((*item.dbl_col)[row]);
                }

                switch (item.func) {
                    case ir::AggFunc::Sum:
                    case ir::AggFunc::SumOrNull:
                        slot.int_value += value;
                        break;
                    case ir::AggFunc::Mean:
                        slot.double_value += static_cast<double>(value);
                        slot.count += 1;
                        break;
                    case ir::AggFunc::Min:
                        if (!slot.has_value || value < slot.int_value) {
                            slot.int_value = value;
                        }
                        break;
                    case ir::AggFunc::Max:
                        if (!slot.has_value || value > slot.int_value) {
                            slot.int_value = value;
                        }
                        break;
                    case ir::AggFunc::Count:
                    case ir::AggFunc::CountDistinct:
                    case ir::AggFunc::First:
                    case ir::AggFunc::Last:
                    case ir::AggFunc::FirstNull:
                    case ir::AggFunc::LastNull:
                    case ir::AggFunc::SqlMax:
                    case ir::AggFunc::Median:
                    case ir::AggFunc::Stddev:
                    case ir::AggFunc::Ewma:
                    case ir::AggFunc::Quantile:
                    case ir::AggFunc::Skew:
                    case ir::AggFunc::Kurtosis:
                    case ir::AggFunc::Cov:
                    case ir::AggFunc::Corr:
                    case ir::AggFunc::CorrOrNan:
                    case ir::AggFunc::JoinText:
                        break;
                }
                slot.has_value = true;
            } else {
                double value = 0.0;
                if (item.dbl_col != nullptr) {
                    value = (*item.dbl_col)[row];
                } else if (item.int_col != nullptr) {
                    value = static_cast<double>((*item.int_col)[row]);
                }
                switch (item.func) {
                    case ir::AggFunc::Sum:
                    case ir::AggFunc::SumOrNull:
                        slot.double_value += value;
                        break;
                    case ir::AggFunc::Mean:
                        slot.double_value += value;
                        slot.count += 1;
                        break;
                    case ir::AggFunc::Min:
                        slot.double_value =
                            slot.has_value ? float_min(slot.double_value, value) : value;
                        break;
                    case ir::AggFunc::Max:
                        slot.double_value =
                            slot.has_value ? float_max(slot.double_value, value) : value;
                        break;
                    case ir::AggFunc::Count:
                    case ir::AggFunc::CountDistinct:
                    case ir::AggFunc::First:
                    case ir::AggFunc::Last:
                    case ir::AggFunc::FirstNull:
                    case ir::AggFunc::LastNull:
                    case ir::AggFunc::SqlMax:
                    case ir::AggFunc::Median:
                    case ir::AggFunc::Stddev:
                    case ir::AggFunc::Ewma:
                    case ir::AggFunc::Quantile:
                    case ir::AggFunc::Skew:
                    case ir::AggFunc::Kurtosis:
                    case ir::AggFunc::Cov:
                    case ir::AggFunc::Corr:
                    case ir::AggFunc::CorrOrNan:
                    case ir::AggFunc::JoinText:
                        break;
                }
                slot.has_value = true;
            }
        }
        return std::nullopt;
    };

    const auto build_output = [&] -> std::expected<Table, std::string> {
        Table output;
        for (std::size_t i = 0; i < group_by.size(); ++i) {
            const auto* column = input.find(group_by[i].name);
            if (column == nullptr) {
                return std::unexpected("group-by column not found: " + group_by[i].name);
            }
            if (group_cats[i] != nullptr) {
                output.add_column(group_by[i].name, group_cats[i]->with_codes());
            } else {
                output.add_column(group_by[i].name, make_empty_like(*column));
            }
        }
        for (const auto& agg : aggregations) {
            ColumnValue column;
            switch (agg.func) {
                case ir::AggFunc::Count:
                case ir::AggFunc::CountDistinct:
                    column = Column<std::int64_t>{};
                    break;
                case ir::AggFunc::Mean:
                case ir::AggFunc::Median:
                case ir::AggFunc::Stddev:
                case ir::AggFunc::Ewma:
                case ir::AggFunc::Quantile:
                case ir::AggFunc::Skew:
                case ir::AggFunc::Kurtosis:
                case ir::AggFunc::Cov:
                case ir::AggFunc::Corr:
                case ir::AggFunc::CorrOrNan:
                case ir::AggFunc::SqlMax:  // Float64 only, see the top
                    column = Column<double>{};
                    break;
                case ir::AggFunc::JoinText:
                    column = Column<std::string>{};
                    break;
                case ir::AggFunc::Sum:
                case ir::AggFunc::SumOrNull:
                case ir::AggFunc::Min:
                case ir::AggFunc::Max: {
                    const auto* input_col = input.find(agg.column.name);
                    if (input_col == nullptr) {
                        return std::unexpected("aggregate column not found: " + agg.column.name);
                    }
                    if (std::holds_alternative<Column<double>>(*input_col)) {
                        column = Column<double>{};
                    } else if (agg.func != ir::AggFunc::Sum && agg.func != ir::AggFunc::SumOrNull &&
                               expr_type_for_column(*input_col) == ExprType::String) {
                        column = make_empty_like(*input_col);
                    } else {
                        column = Column<std::int64_t>{};
                    }
                    break;
                }
                case ir::AggFunc::First:
                case ir::AggFunc::Last:
                case ir::AggFunc::FirstNull:
                case ir::AggFunc::LastNull: {
                    const auto* input_col = input.find(agg.column.name);
                    if (input_col == nullptr) {
                        return std::unexpected("aggregate column not found: " + agg.column.name);
                    }
                    column = make_empty_like(*input_col);
                    break;
                }
            }
            output.add_column(agg.alias, std::move(column));
        }
        return output;
    };

    // Non-const slots: Median/Quantile select in place (std::nth_element) on
    // slot.values rather than copying + fully sorting it. Every caller passes a
    // mutable, about-to-be-discarded slot array, so the in-place reorder is safe.
    const auto append_agg_values_flat = [&](Table& output,
                                            AggSlot* slots) -> std::optional<std::string> {
        for (std::size_t i = 0; i < aggregations.size(); ++i) {
            const auto& agg = aggregations[i];
            auto* column = output.find(agg.alias);
            if (column == nullptr) {
                return "missing aggregate column in output";
            }
            AggSlot& slot = slots[i];
            switch (agg.func) {
                case ir::AggFunc::Count:
                case ir::AggFunc::CountDistinct:
                    // CountDistinct's per-group distinct count is written to
                    // `slot.count` by the collect pass below, the same slot
                    // field a row count uses.
                    append_scalar(*column, slot.count);
                    break;
                case ir::AggFunc::Mean:
                    if (slot.count == 0) {
                        append_scalar(*column, 0.0);
                    } else {
                        append_scalar(*column, slot.double_value / static_cast<double>(slot.count));
                    }
                    break;
                case ir::AggFunc::Sum:
                case ir::AggFunc::SumOrNull:
                case ir::AggFunc::Min:
                case ir::AggFunc::Max:
                case ir::AggFunc::SqlMax:
                    if (slot.kind == ExprType::Double) {
                        append_scalar(*column, slot.double_value);
                    } else if (slot.kind == ExprType::String) {
                        append_text_cell(*column, slot.text_value);
                    } else {
                        append_scalar(*column, slot.int_value);
                    }
                    break;
                case ir::AggFunc::FirstNull:
                case ir::AggFunc::LastNull:
                    // A null last row can follow a valid row. Never emit
                    // that earlier payload under the selected row's null bit.
                    if (!slot.has_value) {
                        if (slot.kind == ExprType::String) {
                            append_scalar(*column, ScalarValue{std::string{}});
                        } else {
                            append_default(*column);
                        }
                        break;
                    }
                    [[fallthrough]];
                case ir::AggFunc::First:
                case ir::AggFunc::Last:
                    if (slot.kind == ExprType::Int) {
                        append_scalar(*column, slot.int_value);
                    } else if (slot.kind == ExprType::Double) {
                        append_scalar(*column, slot.double_value);
                    } else if (slot.kind == ExprType::Bool) {
                        append_scalar(*column,
                                      slot.has_value ? slot.text_value : ScalarValue{false});
                    } else if (slot.kind == ExprType::Date) {
                        append_scalar(*column,
                                      slot.has_value ? slot.text_value : ScalarValue{Date{}});
                    } else if (slot.kind == ExprType::Timestamp) {
                        append_scalar(*column,
                                      slot.has_value ? slot.text_value : ScalarValue{Timestamp{}});
                    } else {
                        append_text_cell(*column, slot.text_value);
                    }
                    break;
                // Median/Quantile/Skew/Kurtosis are reduced in the contiguous
                // collect pass (above); the scalar result is already in
                // slot.double_value, so just emit it.
                case ir::AggFunc::Median:
                    append_scalar(*column, slot.double_value);
                    break;
                case ir::AggFunc::Stddev:
                    if (slot.count < 2) {
                        append_scalar(*column, 0.0);
                    } else {
                        append_scalar(*column,
                                      std::sqrt(slot.m2 / static_cast<double>(slot.count - 1)));
                    }
                    break;
                case ir::AggFunc::Ewma:
                case ir::AggFunc::Quantile:
                case ir::AggFunc::Skew:
                case ir::AggFunc::Kurtosis:
                case ir::AggFunc::Cov:
                case ir::AggFunc::Corr:
                case ir::AggFunc::CorrOrNan:
                    append_scalar(*column, slot.double_value);
                    break;
                case ir::AggFunc::JoinText:  // joined in its pass after grouping
                    append_text_cell(*column, slot.text_value);
                    break;
            }
        }
        return std::nullopt;
    };

    const auto agg_result_is_valid = [&](std::size_t agg_index, const AggSlot& slot) -> bool {
        const auto func = aggregations[agg_index].func;
        switch (func) {
            case ir::AggFunc::Mean:
                return slot.count > 0;
            case ir::AggFunc::Sum:
            case ir::AggFunc::SumOrNull:
            case ir::AggFunc::Min:
            case ir::AggFunc::Max:
            case ir::AggFunc::SqlMax:
            case ir::AggFunc::First:
            case ir::AggFunc::Last:
            case ir::AggFunc::FirstNull:
            case ir::AggFunc::LastNull:
                return slot.has_value;
            // Median/Quantile/Skew/Kurtosis are reduced in the contiguous collect
            // pass, which records the group's value count in slot.count.
            case ir::AggFunc::Median:
            case ir::AggFunc::Quantile:
                return slot.count > 0;
            case ir::AggFunc::Stddev:
                return slot.count >= 2;
            case ir::AggFunc::Ewma:
                return slot.has_value;
            case ir::AggFunc::Skew:
                return slot.count >= 3;
            case ir::AggFunc::Kurtosis:
                return slot.count >= 4;
            // The co-moment pass sets has_value exactly when the result is
            // defined (two pairs, and for corr neither side constant).
            case ir::AggFunc::Cov:
            case ir::AggFunc::Corr:
            case ir::AggFunc::CorrOrNan:
            case ir::AggFunc::JoinText:
                return slot.has_value;
            case ir::AggFunc::Count:
            case ir::AggFunc::CountDistinct:
                return true;
        }
        return true;
    };

    std::size_t rows = input.rows();

    const auto run_flat_pass2 = [&](const std::uint32_t* gids, std::uint32_t n_groups, AggSlot* fs,
                                    std::size_t n_aggs_flat) -> void {
        for (std::size_t agg_i = 0; agg_i < plan.size(); ++agg_i) {
            const auto& item = plan[agg_i];
            const auto slot_for = [&](std::uint32_t g) -> AggSlot& {
                return fs[(static_cast<std::size_t>(g) * n_aggs_flat) + agg_i];
            };

            if (item.func == ir::AggFunc::Count) {
                std::vector<std::int64_t> acc(n_groups, 0);
                for (std::size_t row = 0; row < rows; ++row) {
                    acc[gids[row]]++;
                }
                for (std::uint32_t g = 0; g < n_groups; ++g) {
                    slot_for(g).count = acc[g];
                }
                continue;
            }

            if (item.func == ir::AggFunc::First) {
                std::vector<std::uint8_t> found(n_groups, 0U);
                if (item.int_col != nullptr) {
                    std::vector<std::int64_t> acc(n_groups, 0);
                    for (std::size_t row = 0; row < rows; ++row) {
                        const std::uint32_t g = gids[row];
                        if (found[g] == 0U) {
                            acc[g] = (*item.int_col)[row];
                            found[g] = 1U;
                        }
                    }
                    for (std::uint32_t g = 0; g < n_groups; ++g) {
                        auto& slot = slot_for(g);
                        slot.int_value = acc[g];
                        slot.has_value = true;
                    }
                } else if (item.dbl_col != nullptr) {
                    std::vector<double> acc(n_groups, 0.0);
                    const double* data = item.dbl_col->data();
                    for (std::size_t row = 0; row < rows; ++row) {
                        const std::uint32_t g = gids[row];
                        if (found[g] == 0U) {
                            acc[g] = data[row];
                            found[g] = 1U;
                        }
                    }
                    for (std::uint32_t g = 0; g < n_groups; ++g) {
                        auto& slot = slot_for(g);
                        slot.double_value = acc[g];
                        slot.has_value = true;
                    }
                } else if (item.str_col != nullptr) {
                    std::vector<std::string> acc(n_groups);
                    for (std::size_t row = 0; row < rows; ++row) {
                        const std::uint32_t g = gids[row];
                        if (found[g] == 0U) {
                            acc[g] = (*item.str_col)[row];
                            found[g] = 1U;
                        }
                    }
                    for (std::uint32_t g = 0; g < n_groups; ++g) {
                        auto& slot = slot_for(g);
                        slot.text_value = std::move(acc[g]);
                        slot.has_value = true;
                    }
                } else if (item.cat_col != nullptr) {
                    std::vector<std::string> acc(n_groups);
                    for (std::size_t row = 0; row < rows; ++row) {
                        const std::uint32_t g = gids[row];
                        if (found[g] == 0U) {
                            acc[g] = std::string((*item.cat_col)[row]);
                            found[g] = 1U;
                        }
                    }
                    for (std::uint32_t g = 0; g < n_groups; ++g) {
                        auto& slot = slot_for(g);
                        slot.text_value = std::move(acc[g]);
                        slot.has_value = true;
                    }
                }
                continue;
            }

            if (item.func == ir::AggFunc::Last) {
                if (item.int_col != nullptr) {
                    std::vector<std::int64_t> acc(n_groups, 0);
                    for (std::size_t row = 0; row < rows; ++row) {
                        acc[gids[row]] = (*item.int_col)[row];
                    }
                    for (std::uint32_t g = 0; g < n_groups; ++g) {
                        auto& slot = slot_for(g);
                        slot.int_value = acc[g];
                        slot.has_value = true;
                    }
                } else if (item.dbl_col != nullptr) {
                    std::vector<double> acc(n_groups, 0.0);
                    const double* data = item.dbl_col->data();
                    for (std::size_t row = 0; row < rows; ++row) {
                        acc[gids[row]] = data[row];
                    }
                    for (std::uint32_t g = 0; g < n_groups; ++g) {
                        auto& slot = slot_for(g);
                        slot.double_value = acc[g];
                        slot.has_value = true;
                    }
                } else if (item.str_col != nullptr) {
                    std::vector<std::string> acc(n_groups);
                    for (std::size_t row = 0; row < rows; ++row) {
                        acc[gids[row]] = (*item.str_col)[row];
                    }
                    for (std::uint32_t g = 0; g < n_groups; ++g) {
                        slot_for(g).text_value = std::move(acc[g]);
                        slot_for(g).has_value = true;
                    }
                } else if (item.cat_col != nullptr) {
                    std::vector<std::string> acc(n_groups);
                    for (std::size_t row = 0; row < rows; ++row) {
                        acc[gids[row]] = std::string((*item.cat_col)[row]);
                    }
                    for (std::uint32_t g = 0; g < n_groups; ++g) {
                        slot_for(g).text_value = std::move(acc[g]);
                        slot_for(g).has_value = true;
                    }
                }
                continue;
            }

            if ((item.func == ir::AggFunc::Min || item.func == ir::AggFunc::Max) &&
                item.kind == ExprType::String) {
                // Hold a view per group and copy only the winner: the column
                // outlives this pass, and most rows lose the comparison.
                const ColumnValue& column = *agg_columns[agg_i];
                std::vector<std::string_view> acc(n_groups);
                std::vector<std::uint8_t> found(n_groups, 0U);
                for (std::size_t row = 0; row < rows; ++row) {
                    const std::uint32_t g = gids[row];
                    const std::string_view value = text_cell(column, row);
                    if (found[g] == 0U || text_extreme_replaces(item.func, value, acc[g])) {
                        acc[g] = value;
                        found[g] = 1U;
                    }
                }
                for (std::uint32_t g = 0; g < n_groups; ++g) {
                    if (found[g] != 0U) {
                        slot_for(g).text_value = std::string(acc[g]);
                        slot_for(g).has_value = true;
                    }
                }
                continue;
            }

            if (item.dbl_col != nullptr) {
                const double* data = item.dbl_col->data();
                switch (item.func) {
                    case ir::AggFunc::Sum:
                    case ir::AggFunc::SumOrNull: {
                        std::vector<double> acc(n_groups, 0.0);
                        for (std::size_t row = 0; row < rows; ++row) {
                            acc[gids[row]] += data[row];
                        }
                        for (std::uint32_t g = 0; g < n_groups; ++g) {
                            slot_for(g).double_value = acc[g];
                            slot_for(g).has_value = true;
                        }
                        break;
                    }
                    case ir::AggFunc::Mean: {
                        std::vector<double> acc(n_groups, 0.0);
                        std::vector<std::int64_t> counts(n_groups, 0);
                        for (std::size_t row = 0; row < rows; ++row) {
                            const std::uint32_t g = gids[row];
                            acc[g] += data[row];
                            counts[g]++;
                        }
                        for (std::uint32_t g = 0; g < n_groups; ++g) {
                            slot_for(g).double_value = acc[g];
                            slot_for(g).count = counts[g];
                        }
                        break;
                    }
                    case ir::AggFunc::Min: {
                        std::vector<double> acc(n_groups, std::numeric_limits<double>::quiet_NaN());
                        for (std::size_t row = 0; row < rows; ++row) {
                            const std::uint32_t g = gids[row];
                            acc[g] = float_min(acc[g], data[row]);
                        }
                        for (std::uint32_t g = 0; g < n_groups; ++g) {
                            slot_for(g).double_value = acc[g];
                            slot_for(g).has_value = true;
                        }
                        break;
                    }
                    case ir::AggFunc::Max: {
                        std::vector<double> acc(n_groups, std::numeric_limits<double>::quiet_NaN());
                        for (std::size_t row = 0; row < rows; ++row) {
                            const std::uint32_t g = gids[row];
                            acc[g] = float_max(acc[g], data[row]);
                        }
                        for (std::uint32_t g = 0; g < n_groups; ++g) {
                            slot_for(g).double_value = acc[g];
                            slot_for(g).has_value = true;
                        }
                        break;
                    }
                    default:
                        break;
                }
            } else if (item.int_col != nullptr) {
                const auto data = item.int_col->integer_view();
                switch (item.func) {
                    case ir::AggFunc::Sum:
                    case ir::AggFunc::SumOrNull: {
                        std::vector<std::int64_t> acc(n_groups, 0);
                        for (std::size_t row = 0; row < rows; ++row) {
                            acc[gids[row]] += data[row];
                        }
                        for (std::uint32_t g = 0; g < n_groups; ++g) {
                            slot_for(g).int_value = acc[g];
                            slot_for(g).has_value = true;
                        }
                        break;
                    }
                    case ir::AggFunc::Mean: {
                        std::vector<double> acc(n_groups, 0.0);
                        std::vector<std::int64_t> counts(n_groups, 0);
                        for (std::size_t row = 0; row < rows; ++row) {
                            const std::uint32_t g = gids[row];
                            acc[g] += static_cast<double>(data[row]);
                            counts[g]++;
                        }
                        for (std::uint32_t g = 0; g < n_groups; ++g) {
                            slot_for(g).double_value = acc[g];
                            slot_for(g).count = counts[g];
                        }
                        break;
                    }
                    case ir::AggFunc::Min: {
                        std::vector<std::int64_t> acc(n_groups,
                                                      std::numeric_limits<std::int64_t>::max());
                        for (std::size_t row = 0; row < rows; ++row) {
                            const std::uint32_t g = gids[row];
                            acc[g] = std::min(data[row], acc[g]);
                        }
                        for (std::uint32_t g = 0; g < n_groups; ++g) {
                            slot_for(g).int_value = acc[g];
                            slot_for(g).has_value = true;
                        }
                        break;
                    }
                    case ir::AggFunc::Max: {
                        std::vector<std::int64_t> acc(n_groups,
                                                      std::numeric_limits<std::int64_t>::min());
                        for (std::size_t row = 0; row < rows; ++row) {
                            const std::uint32_t g = gids[row];
                            acc[g] = std::max(data[row], acc[g]);
                        }
                        for (std::uint32_t g = 0; g < n_groups; ++g) {
                            slot_for(g).int_value = acc[g];
                            slot_for(g).has_value = true;
                        }
                        break;
                    }
                    default:
                        break;
                }
            }
        }
    };

    // Null-aware / complex-agg fallback path:
    // use row-wise state updates so SUM/MEAN/MIN/MAX can ignore null rows and
    // emit null when every input row is null for a group.
    // Also required for Median/Stddev/Ewma which need per-row sequential processing.
    if (has_nullable_agg_inputs || has_complex_agg) {
        // Median/quantile/ewma land here, and this is the only grouping they
        // get. It used to box a Key — a heap-allocated vector<ScalarValue> —
        // for every row just to probe the index, so `median(price) by symbol`
        // over 4M rows built 4M keys to discover 252 groups. Resolve the key
        // columns once, hash each row where it sits, and build a Key only when
        // a new group appears.
        std::vector<KeyCol> key_cols;
        key_cols.reserve(group_columns.size());
        for (std::size_t ci = 0; ci < group_columns.size(); ++ci) {
            auto col = make_key_col(*group_columns[ci], group_validity[ci]);
            if (!col.has_value()) {
                return std::unexpected("group-by: unsupported key column type");
            }
            key_cols.push_back(*col);
        }

        // Sized for groups, not rows: the old reserves asked for one map entry,
        // one Key and one AggState per row, which for the 4M-row median above
        // reserved hundreds of megabytes to hold 252 groups.
        KeyRowIndex index;
        std::vector<Key> group_order;
        std::vector<AggState> states;

        // Collect-aggregates (median/quantile/skew/kurtosis) gather every value
        // into a per-group buffer. Doing that per row (push_back into one growing
        // vector per group, via scalar_from_column) dominates their cost. Instead
        // record each row's group id during grouping and fill the buffers in a
        // contiguous reserve-then-scatter pass below, reading the value column
        // directly. Only allocate row_gid when a collect-aggregate is present.
        std::vector<std::size_t> collect_aggs;
        std::vector<std::size_t> count_distinct_aggs;
        std::vector<std::size_t> paired_aggs;
        std::vector<std::size_t> text_aggs;
        std::vector<std::size_t> moment_aggs;
        std::vector<std::size_t> plain_aggs;
        for (std::size_t i = 0; i < plan.size(); ++i) {
            const bool numeric = plan[i].int_col != nullptr || plan[i].dbl_col != nullptr;
            if (plan[i].func == ir::AggFunc::Median || plan[i].func == ir::AggFunc::Quantile ||
                plan[i].func == ir::AggFunc::Skew || plan[i].func == ir::AggFunc::Kurtosis) {
                collect_aggs.push_back(i);
            } else if (plan[i].func == ir::AggFunc::CountDistinct) {
                count_distinct_aggs.push_back(i);
            } else if (ir::agg_is_paired(plan[i].func)) {
                paired_aggs.push_back(i);
            } else if (plan[i].func == ir::AggFunc::JoinText) {
                text_aggs.push_back(i);
            } else if (plan[i].func == ir::AggFunc::Stddev && numeric) {
                moment_aggs.push_back(i);
            } else if (plan[i].func == ir::AggFunc::Count ||
                       (numeric &&
                        (plan[i].func == ir::AggFunc::Sum ||
                         plan[i].func == ir::AggFunc::SumOrNull ||
                         plan[i].func == ir::AggFunc::Mean || plan[i].func == ir::AggFunc::Min ||
                         plan[i].func == ir::AggFunc::Max))) {
                plain_aggs.push_back(i);
            }
        }
        // std(), sum(), count() and the like alongside a collected aggregate
        // (h2o q6: median and sd by two ids) used to fold per row in the serial
        // state loop -- the only serial pass left there, and one such aggregate
        // was enough to bring it back. With row_gid already needed, they fold
        // per row range after grouping instead, like cov/corr.
        const bool needs_row_gid = !collect_aggs.empty() || !count_distinct_aggs.empty() ||
                                   !paired_aggs.empty() || !text_aggs.empty();
        if (needs_row_gid) {
            after_grouping.assign(plan.size(), 0);
            for (const auto* aggs : {&collect_aggs, &count_distinct_aggs, &paired_aggs, &text_aggs,
                                     &moment_aggs, &plain_aggs}) {
                for (const std::size_t i : *aggs) {
                    after_grouping[i] = 1;
                }
            }
        } else {
            moment_aggs.clear();
            plain_aggs.clear();
        }
        // Whether any aggregate is left for the row loop to update.
        const bool per_row_states =
            after_grouping.empty() ||
            std::ranges::any_of(after_grouping, [](char done) { return done == 0; });
        // Every path below writes each row's group id before anything reads it.
        ::ibex::detail::NoInitVector<std::uint32_t> row_gid;
        if (needs_row_gid) {
            row_gid.resize(rows);
        }
        // Fixed contiguous row ranges, one per worker, numbered in row order.
        const std::size_t range_workers =
            exec != nullptr ? group_barrier_worker_count(*exec, rows) : 0;
        // The cell grouping below also runs on one range: it is the cheap way
        // to group integer and code keys even without workers to share it.
        const std::size_t cell_ranges = std::max<std::size_t>(range_workers, 1);
        const auto for_row_range = [&](std::size_t ranges, const auto& body) {
            if (ranges <= 1) {
                body(0, 0, rows);
                return;
            }
            const std::size_t grain = (rows + ranges - 1) / ranges;
            auto batch = process_worker_pool().submit(ranges, [&](std::size_t r) {
                const std::size_t begin = std::min(rows, r * grain);
                body(r, begin, std::min(rows, begin + grain));
            });
            batch.wait();
        };
        // Per-(range, bucket) count tables are only worth their size when the
        // bucket count is small.
        constexpr std::size_t kMaxRangeCells = std::size_t{1} << 22;

        auto new_group = [&](std::size_t row) {
            Key key;
            key.values.reserve(group_columns.size());
            for (std::size_t ci = 0; ci < group_columns.size(); ++ci) {
                push_key_value(key, *group_columns[ci], group_validity[ci], row);
            }
            group_order.push_back(std::move(key));
            states.push_back(make_state());
            return static_cast<std::uint32_t>(states.size() - 1);
        };

        // `by <categorical>` still resolved each row's group the expensive way:
        // code -> dictionary string -> hash the bytes -> memcmp on every probe,
        // once per ROW. That measured ~22% of `median(price) by symbol`. The
        // dictionary is fixed for this table, so code -> gid is a function —
        // memo it. Nulls keep the slow path: a null has no meaningful code, and
        // the index already folds every null into one group.
        constexpr std::uint32_t kNoCatGid = std::numeric_limits<std::uint32_t>::max();
        std::vector<std::uint32_t> cat_gid_memo;
        if (key_cols.size() == 1 && key_cols.front().kind == KeyCol::Kind::Cat) {
            cat_gid_memo.assign(key_cols.front().cat->dictionary_size(), kNoCatGid);
        }

        // When the keys are all integers or codes with a small Cartesian span
        // (`median(x) by <categorical>`, h2o q6's `by { id4, id5 }` over
        // 100 x 100 ids), number the groups and fill row_gid -- across the
        // workers when there are several -- instead of probing the boxed index
        // once per row. On one core that probe hashes a Categorical as text;
        // skipping it took h2o q9 at 1 core from 390 to 54 ms. A
        // row's cell is its keys' offsets from their minimums; each range
        // records the first row of every cell, the earliest wins, and the
        // groups are created in that row order through the same index calls
        // the loop makes. The row loop then only updates the per-row states,
        // and is skipped when a pass below folds every aggregate. A nullable
        // key has one more offset past its span for null; the index the
        // groups are created through already tells null from the payload.
        std::vector<std::int64_t> cell_lo(key_cols.size(), 0);
        std::vector<std::uint64_t> cell_stride(key_cols.size(), 0);
        std::vector<std::uint64_t> cell_null(key_cols.size(), 0);
        std::size_t n_cells = 0;
        // `body(key_at)` with a reader typed for this key column, chosen once:
        // a per-row switch on the kind and IntegerView's per-row width test
        // cost h2o q6 (median, sd by id4, id5) ~4% at one core.
        const auto with_key_reader = [](const KeyCol& col, const auto& body) {
            switch (col.kind) {
                case KeyCol::Kind::Cat: {
                    const auto* codes = col.cat->codes_data();
                    body(
                        [codes](std::size_t row) { return static_cast<std::int64_t>(codes[row]); });
                    return;
                }
                case KeyCol::Kind::Date: {
                    const Date* dates = col.date;
                    body([dates](std::size_t row) -> std::int64_t { return dates[row].days; });
                    return;
                }
                case KeyCol::Kind::Ts: {
                    const Timestamp* stamps = col.ts;
                    body([stamps](std::size_t row) { return stamps[row].nanos; });
                    return;
                }
                default:
                    with_physical_values(col.i64, [&](const auto* ints) {
                        body([ints](std::size_t row) -> std::int64_t { return ints[row]; });
                    });
                    return;
            }
        };
        const bool cell_keys =
            rows > 0 && !key_cols.empty() && std::ranges::all_of(key_cols, [](const KeyCol& col) {
                return col.kind == KeyCol::Kind::Int64 || col.kind == KeyCol::Kind::Cat ||
                       col.kind == KeyCol::Kind::Date || col.kind == KeyCol::Kind::Ts;
            });
        if (cell_keys) {
            // Bounds per key: a Categorical's are its dictionary's; the rest
            // are measured, range by range.
            std::vector<std::pair<std::int64_t, std::int64_t>> bounds(
                cell_ranges * key_cols.size(), {std::numeric_limits<std::int64_t>::max(),
                                                std::numeric_limits<std::int64_t>::min()});
            const bool measured = std::ranges::any_of(
                key_cols, [](const KeyCol& col) { return col.kind != KeyCol::Kind::Cat; });
            if (measured) {
                for_row_range(cell_ranges, [&](std::size_t r, std::size_t b, std::size_t e) {
                    for (std::size_t c = 0; c < key_cols.size(); ++c) {
                        if (key_cols[c].kind == KeyCol::Kind::Cat) {
                            continue;
                        }
                        auto& [lo, hi] = bounds[(r * key_cols.size()) + c];
                        const KeyCol& col = key_cols[c];
                        with_key_reader(col, [&](const auto& key_at) {
                            for (std::size_t row = b; row < e; ++row) {
                                if (col.is_null(row)) {
                                    continue;
                                }
                                const std::int64_t v = key_at(row);
                                lo = std::min(lo, v);
                                hi = std::max(hi, v);
                            }
                        });
                    }
                });
            }
            std::uint64_t cells = 1;
            for (std::size_t c = key_cols.size(); c-- > 0 && cells != 0;) {
                std::int64_t lo = 0;
                std::int64_t hi = 0;
                if (key_cols[c].kind == KeyCol::Kind::Cat) {
                    hi = static_cast<std::int64_t>(key_cols[c].cat->dictionary_size()) - 1;
                } else {
                    lo = std::numeric_limits<std::int64_t>::max();
                    hi = std::numeric_limits<std::int64_t>::min();
                    for (std::size_t r = 0; r < cell_ranges; ++r) {
                        lo = std::min(lo, bounds[(r * key_cols.size()) + c].first);
                        hi = std::max(hi, bounds[(r * key_cols.size()) + c].second);
                    }
                }
                // Unsigned, so a span straddling zero cannot overflow; a span
                // of the whole int64 range wraps to 0 and declines.
                std::uint64_t span =
                    hi < lo ? 0
                            : static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo) + 1;
                // A nullable key's null offset is one past its span. With every
                // row null the span is empty and the null offset is the only
                // one; a wrapped (full-range) span stays 0 and declines.
                if (key_cols[c].validity != nullptr && (span != 0 || hi < lo)) {
                    cell_null[c] = span;
                    ++span;
                }
                cell_lo[c] = lo;
                cell_stride[c] = cells;
                cells = (span == 0 || span > kMaxRangeCells / cells) ? 0 : cells * span;
            }
            if (cells != 0 && cell_ranges * cells <= kMaxRangeCells) {
                n_cells = static_cast<std::size_t>(cells);
            }
        }
        const bool cell_groups = n_cells != 0;
        if (cell_groups) {
            if (row_gid.empty()) {
                row_gid.resize(rows);
            }
            constexpr std::size_t kUnseen = std::numeric_limits<std::size_t>::max();
            // Number the groups from `cell_at(row)`, then fill row_gid.
            const auto group_cells = [&](const auto& cell_at) {
                std::vector<std::size_t> first(cell_ranges * n_cells, kUnseen);
                for_row_range(cell_ranges, [&](std::size_t r, std::size_t b, std::size_t e) {
                    std::size_t* local = first.data() + (r * n_cells);
                    for (std::size_t row = b; row < e; ++row) {
                        const std::size_t cell = cell_at(row);
                        if (local[cell] == kUnseen) {
                            local[cell] = row;
                        }
                    }
                });
                std::vector<std::pair<std::size_t, std::size_t>> seen;  // (first row, cell)
                for (std::size_t cell = 0; cell < n_cells; ++cell) {
                    std::size_t row = kUnseen;
                    for (std::size_t r = 0; r < cell_ranges; ++r) {
                        row = std::min(row, first[(r * n_cells) + cell]);
                    }
                    if (row != kUnseen) {
                        seen.emplace_back(row, cell);
                    }
                }
                std::ranges::sort(seen);
                std::vector<std::uint32_t> cell_gid(n_cells, 0);
                for (const auto& [row, cell] : seen) {
                    cell_gid[cell] = index.find_or_insert(group_order, key_cols, row,
                                                          [&] { return new_group(row); });
                }
                for_row_range(cell_ranges, [&](std::size_t, std::size_t b, std::size_t e) {
                    for (std::size_t row = b; row < e; ++row) {
                        row_gid[row] = cell_gid[cell_at(row)];
                    }
                });
            };
            // A key's part of the cell, typed so the dispatch stays out of
            // the row loops.
            const auto with_part = [&](std::size_t c, const auto& body) {
                const KeyCol& col = key_cols[c];
                const std::int64_t lo = cell_lo[c];
                const auto stride = static_cast<std::uint32_t>(cell_stride[c]);
                const auto part = [lo, stride](std::int64_t v) {
                    return static_cast<std::uint32_t>(v - lo) * stride;
                };
                // Nullable: a null row takes the last offset, whatever its
                // payload holds.
                const auto with_values = [&](const auto& value_at) {
                    if (col.validity == nullptr) {
                        body([=](std::size_t row) { return part(value_at(row)); });
                        return;
                    }
                    const ValidityBitmap* valid = col.validity;
                    const std::uint32_t null_part =
                        static_cast<std::uint32_t>(cell_null[c]) * stride;
                    body([=](std::size_t row) {
                        return (*valid)[row] ? part(value_at(row)) : null_part;
                    });
                };
                with_key_reader(col, with_values);
            };
            if (key_cols.size() == 1) {
                with_part(0, group_cells);
            } else {
                // Several keys: sum the parts into one buffer, a column at a
                // time.
                ::ibex::detail::NoInitVector<std::uint32_t> row_cell;
                row_cell.resize(rows);
                std::uint32_t* out = row_cell.data();
                for_row_range(cell_ranges, [&](std::size_t, std::size_t b, std::size_t e) {
                    for (std::size_t c = 0; c < key_cols.size(); ++c) {
                        with_part(c, [&](const auto& part_at) {
                            for (std::size_t row = b; row < e; ++row) {
                                out[row] = c == 0 ? part_at(row) : out[row] + part_at(row);
                            }
                        });
                    }
                });
                group_cells([out](std::size_t row) { return out[row]; });
            }
            for (std::size_t row = 0; per_row_states && row < rows; ++row) {
                if (auto err = update_state(states[row_gid[row]].slots.data(), row)) {
                    return std::unexpected(*err);
                }
            }
        }

        for (std::size_t row = 0; !cell_groups && row < rows; ++row) {
            std::uint32_t gid = 0;
            if (!cat_gid_memo.empty() && !key_cols.front().is_null(row)) {
                const auto code = static_cast<std::size_t>(key_cols.front().cat->code_at(row));
                if (code < cat_gid_memo.size()) {
                    std::uint32_t& slot = cat_gid_memo[code];
                    if (slot == kNoCatGid) {
                        slot = index.find_or_insert(group_order, key_cols, row,
                                                    [&] { return new_group(row); });
                    }
                    gid = slot;
                } else {
                    gid = index.find_or_insert(group_order, key_cols, row,
                                               [&] { return new_group(row); });
                }
            } else {
                gid = index.find_or_insert(group_order, key_cols, row,
                                           [&] { return new_group(row); });
            }
            if (!row_gid.empty()) {
                row_gid[row] = gid;
            }

            if (!per_row_states) {
                continue;
            }
            if (auto err = update_state(states[gid].slots.data(), row)) {
                return std::unexpected(*err);
            }
        }

        // Per-group distinct counts. One pass over the value column per
        // CountDistinct aggregate, hashing (group, value) into a per-group set.
        // Groups own disjoint `states[g].slots[ai]`, so the result is written
        // straight in with nothing to merge -- the same shape as the collect
        // pass below. Nulls are not values and do not count.
        if (!count_distinct_aggs.empty() && rows > 0) {
            const std::size_t n_groups = states.size();
            for (const std::size_t ai : count_distinct_aggs) {
                const ColumnValue& col = *agg_columns[ai];
                const ValidityBitmap* vb = agg_validity[ai];
                std::vector<std::int64_t> counts(n_groups, 0);
                const auto count_with = [&](auto key_of) {
                    std::vector<robin_hood::unordered_flat_set<
                        std::decay_t<decltype(key_of(std::size_t{0}))>>>
                        seen(n_groups);
                    for (std::size_t row = 0; row < rows; ++row) {
                        if (vb != nullptr && !(*vb)[row]) {
                            continue;
                        }
                        seen[row_gid[row]].insert(key_of(row));
                    }
                    for (std::size_t g = 0; g < n_groups; ++g) {
                        counts[g] = static_cast<std::int64_t>(seen[g].size());
                    }
                };
                if (const auto* ic = std::get_if<Column<std::int64_t>>(&col)) {
                    count_with([&](std::size_t row) { return (*ic)[row]; });
                } else if (const auto* dc = std::get_if<Column<double>>(&col)) {
                    count_with([&](std::size_t row) { return key_double_bits((*dc)[row]); });
                } else if (const auto* bc = std::get_if<Column<bool>>(&col)) {
                    count_with(
                        [&](std::size_t row) -> std::uint8_t { return (*bc)[row] ? 1U : 0U; });
                } else if (const auto* dtc = std::get_if<Column<Date>>(&col)) {
                    count_with([&](std::size_t row) { return (*dtc)[row].days; });
                } else if (const auto* tsc = std::get_if<Column<Timestamp>>(&col)) {
                    count_with([&](std::size_t row) { return (*tsc)[row].nanos; });
                } else if (const auto* cc = std::get_if<Column<Categorical>>(&col)) {
                    count_with([&](std::size_t row) { return cc->code_at(row); });
                } else if (const auto* sc = std::get_if<Column<std::string>>(&col)) {
                    count_with([&](std::size_t row) { return std::string_view((*sc)[row]); });
                } else {
                    return std::unexpected("count_distinct: unsupported column type");
                }
                for (std::size_t g = 0; g < n_groups; ++g) {
                    states[g].slots[ai].count = counts[g];
                }
            }
        }

        // join_text(col, separator): append each group's texts in row order, to a
        // string that has its full length from the start.
        for (const std::size_t ai : text_aggs) {
            const ColumnValue& column = *agg_columns[ai];
            const ValidityBitmap* validity = agg_validity[ai];
            const std::string& separator = aggregations[ai].separator;
            std::visit(
                [&](const auto& texts) {
                    if constexpr (requires { std::string_view{texts[0]}; }) {
                        std::vector<std::size_t> length(states.size(), 0);
                        const auto for_each_text = [&](const auto& body) {
                            for (std::size_t row = 0; row < rows; ++row) {
                                if (validity == nullptr || (*validity)[row]) {
                                    body(row_gid[row], std::string_view{texts[row]});
                                }
                            }
                        };
                        for_each_text([&](std::uint32_t g, std::string_view text) {
                            length[g] += text.size() + separator.size();
                        });
                        std::vector<std::string> joined(states.size());
                        for (std::size_t g = 0; g < joined.size(); ++g) {
                            joined[g].reserve(length[g]);
                        }
                        for_each_text([&](std::uint32_t g, std::string_view text) {
                            AggSlot& slot = states[g].slots[ai];
                            if (slot.has_value) {
                                joined[g] += separator;
                            }
                            joined[g] += text;
                            slot.has_value = true;
                        });
                        for (std::size_t g = 0; g < joined.size(); ++g) {
                            states[g].slots[ai].text_value = std::move(joined[g]);
                        }
                    }
                },
                column);
        }

        // cov(x, y) / corr(x, y): fold each row where both sides are present
        // into its group's co-moment, then finish into the slot -- the value
        // in double_value, and has_value exactly when it is defined. With
        // several workers and few enough groups, each row range folds into
        // its own co-moments, merged per group in range order.
        if (!paired_aggs.empty()) {
            const std::size_t n_groups = states.size();
            for (const std::size_t ai : paired_aggs) {
                const ColumnValue& xs = *agg_columns[ai];
                const ColumnValue& ys = *paired_entries[ai]->column;
                const ValidityBitmap* xv = agg_validity[ai];
                const ValidityBitmap* yv = paired_entries[ai]->validity.has_value()
                                               ? &*paired_entries[ai]->validity
                                               : nullptr;
                const auto value_at = [](const ColumnValue& column, std::size_t row) {
                    if (const auto* d = std::get_if<Column<double>>(&column)) {
                        return (*d)[row];
                    }
                    return static_cast<double>(std::get<Column<std::int64_t>>(column)[row]);
                };
                const auto fold = [&](std::span<CoMoment> acc, std::size_t begin, std::size_t end) {
                    for (std::size_t row = begin; row < end; ++row) {
                        if ((xv != nullptr && !(*xv)[row]) || (yv != nullptr && !(*yv)[row])) {
                            continue;
                        }
                        co_moment_add(acc[row_gid[row]], value_at(xs, row), value_at(ys, row));
                    }
                };
                std::vector<CoMoment> acc(n_groups);
                constexpr std::size_t kMaxPartialGroups = std::size_t{1} << 20;
                const std::size_t workers =
                    exec != nullptr ? group_barrier_worker_count(*exec, rows) : 0;
                if (workers >= 2 && rows > 0 && n_groups * workers <= kMaxPartialGroups) {
                    std::vector<CoMoment> partial(workers * n_groups);
                    for_row_range(workers, [&](std::size_t r, std::size_t b, std::size_t e) {
                        fold(std::span<CoMoment>(partial).subspan(r * n_groups, n_groups), b, e);
                    });
                    for (std::size_t r = 0; r < workers; ++r) {
                        for (std::size_t g = 0; g < n_groups; ++g) {
                            co_moment_merge(acc[g], partial[(r * n_groups) + g]);
                        }
                    }
                } else {
                    fold(acc, 0, rows);
                }
                const ir::AggFunc func = plan[ai].func;
                for (std::size_t g = 0; g < n_groups; ++g) {
                    AggSlot& slot = states[g].slots[ai];
                    const auto result = func == ir::AggFunc::Corr  ? co_moment_corr(acc[g])
                                        : func == ir::AggFunc::Cov ? co_moment_cov(acc[g])
                                                                   : co_moment_corr_or_nan(acc[g]);
                    slot.count = static_cast<std::int64_t>(acc[g].n);
                    slot.has_value = result.has_value();
                    slot.double_value = result.value_or(0.0);
                }
            }
        }

        // std(): each row range folds its rows into per-group moments, merged
        // per group in range order, into the slot's count, mean and M2.
        for (const std::size_t ai : moment_aggs) {
            const std::size_t n_groups = states.size();
            const ColumnValue& col = *agg_columns[ai];
            const ValidityBitmap* vb = agg_validity[ai];
            const auto fold = [&](std::span<Moment> acc, std::size_t begin, std::size_t end) {
                const auto run = [&](const auto data) {
                    for (std::size_t row = begin; row < end; ++row) {
                        if (vb == nullptr || (*vb)[row]) {
                            moment_add(acc[row_gid[row]], static_cast<double>(data[row]));
                        }
                    }
                };
                if (const auto* d = std::get_if<Column<double>>(&col)) {
                    run(d->data());
                } else {
                    run(std::get<Column<std::int64_t>>(col).integer_view());
                }
            };
            std::vector<Moment> acc(n_groups);
            constexpr std::size_t kMaxPartialGroups = std::size_t{1} << 20;
            if (range_workers >= 2 && rows > 0 && n_groups * range_workers <= kMaxPartialGroups) {
                std::vector<Moment> partial(range_workers * n_groups);
                for_row_range(range_workers, [&](std::size_t r, std::size_t b, std::size_t e) {
                    fold(std::span<Moment>(partial).subspan(r * n_groups, n_groups), b, e);
                });
                for (std::size_t r = 0; r < range_workers; ++r) {
                    for (std::size_t g = 0; g < n_groups; ++g) {
                        moment_merge(acc[g], partial[(r * n_groups) + g]);
                    }
                }
            } else {
                fold(acc, 0, rows);
            }
            for (std::size_t g = 0; g < n_groups; ++g) {
                AggSlot& slot = states[g].slots[ai];
                slot.count = static_cast<std::int64_t>(acc[g].n);
                slot.double_value = acc[g].mean;
                slot.m2 = acc[g].m2;
            }
        }

        // count(), sum(), mean(), min() and max(): the same per-range fold,
        // into slots `agg_combine` merges per group in range order.
        for (const std::size_t ai : plain_aggs) {
            const std::size_t n_groups = states.size();
            const ir::AggFunc func = plan[ai].func;
            const ExprType kind = plan[ai].kind;
            const ValidityBitmap* vb = agg_validity[ai];
            const auto fold = [&](std::span<AggSlotCore> acc, std::size_t begin, std::size_t end) {
                if (func == ir::AggFunc::Count) {
                    for (std::size_t row = begin; row < end; ++row) {
                        acc[row_gid[row]].count += 1;
                    }
                    return;
                }
                const auto each = [&](const auto* data, const auto& add) {
                    for (std::size_t row = begin; row < end; ++row) {
                        if (vb == nullptr || (*vb)[row]) {
                            add(acc[row_gid[row]], data[row]);
                        }
                    }
                };
                const auto run = [&](const auto* data) {
                    constexpr bool kDouble =
                        std::is_same_v<std::remove_cvref_t<decltype(*data)>, double>;
                    if (func == ir::AggFunc::Mean) {
                        each(data, [](AggSlotCore& slot, auto v) {
                            slot.double_value += static_cast<double>(v);
                            slot.count += 1;
                        });
                    } else if (func == ir::AggFunc::Min || func == ir::AggFunc::Max) {
                        const bool is_min = func == ir::AggFunc::Min;
                        each(data, [is_min](AggSlotCore& slot, auto v) {
                            if constexpr (kDouble) {
                                slot.double_value = !slot.present() ? v
                                                    : is_min ? float_min(slot.double_value, v)
                                                             : float_max(slot.double_value, v);
                            } else {
                                const auto value = static_cast<std::int64_t>(v);
                                slot.int_value = !slot.present() ? value
                                                 : is_min        ? std::min(slot.int_value, value)
                                                                 : std::max(slot.int_value, value);
                            }
                            slot.mark_present();
                        });
                    } else {
                        each(data, [](AggSlotCore& slot, auto v) {
                            if constexpr (kDouble) {
                                slot.double_value += v;
                            } else {
                                slot.int_value += static_cast<std::int64_t>(v);
                            }
                            slot.mark_present();
                        });
                    }
                };
                if (plan[ai].dbl_col != nullptr) {
                    run(plan[ai].dbl_col->data());
                } else {
                    with_physical_values(*plan[ai].int_col, run);
                }
            };
            std::vector<AggSlotCore> acc(n_groups);
            constexpr std::size_t kMaxPartialGroups = std::size_t{1} << 20;
            if (range_workers >= 2 && rows > 0 && n_groups * range_workers <= kMaxPartialGroups) {
                std::vector<AggSlotCore> partial(range_workers * n_groups);
                for_row_range(range_workers, [&](std::size_t r, std::size_t b, std::size_t e) {
                    fold(std::span<AggSlotCore>(partial).subspan(r * n_groups, n_groups), b, e);
                });
                for (std::size_t r = 0; r < range_workers; ++r) {
                    for (std::size_t g = 0; g < n_groups; ++g) {
                        agg_combine(acc[g], partial[(r * n_groups) + g], func, kind);
                    }
                }
            } else {
                fold(acc, 0, rows);
            }
            for (std::size_t g = 0; g < n_groups; ++g) {
                AggSlot& slot = states[g].slots[ai];
                slot.count = acc[g].count;
                slot.has_value = acc[g].present();
                if (kind == ExprType::Double || func == ir::AggFunc::Mean) {
                    slot.double_value = acc[g].double_value;
                } else {
                    slot.int_value = acc[g].int_value;
                }
            }
        }

        // Contiguous collect pass: per aggregate, histogram group sizes into a
        // prefix-sum offset table, scatter the value column into ONE flat buffer
        // by group id (buf[cursor[g]++] = v — no per-group vector, no pointer
        // chase), then reduce each contiguous group slice in place. The result
        // lands in slot.double_value and the group size in slot.count, so the
        // finalize below and validity just read those.
        if (!collect_aggs.empty() && rows > 0) {
            const std::size_t n_groups = states.size();
            std::vector<std::size_t> offsets(n_groups + 1);
            std::vector<std::size_t> cursor(n_groups);
            std::vector<double> buf;
            for (const std::size_t ai : collect_aggs) {
                const ColumnValue& col = *agg_columns[ai];
                const ValidityBitmap* vb = agg_validity[ai];
                // With several workers: counted per (range, group) and scattered
                // range by range into group-major slots, so every group's values
                // keep row order (skew and kurtosis sum in that order).
                const bool parallel_collect =
                    range_workers >= 2 && range_workers * n_groups <= kMaxRangeCells;
                std::vector<std::size_t> range_cursor;
                std::ranges::fill(offsets, std::size_t{0});
                if (parallel_collect) {
                    range_cursor.assign(range_workers * n_groups, 0);
                    for_row_range(range_workers, [&](std::size_t r, std::size_t b, std::size_t e) {
                        std::size_t* local = range_cursor.data() + (r * n_groups);
                        for (std::size_t row = b; row < e; ++row) {
                            if (vb == nullptr || (*vb)[row]) {
                                ++local[row_gid[row]];
                            }
                        }
                    });
                    std::size_t total = 0;
                    for (std::size_t g = 0; g < n_groups; ++g) {
                        offsets[g] = total;
                        for (std::size_t r = 0; r < range_workers; ++r) {
                            const std::size_t c = range_cursor[(r * n_groups) + g];
                            range_cursor[(r * n_groups) + g] = total;
                            total += c;
                        }
                    }
                    offsets[n_groups] = total;
                } else {
                    count_collect_groups(row_gid.data(), rows, vb, offsets.data() + 1);
                    for (std::size_t g = 0; g < n_groups; ++g) {
                        offsets[g + 1] += offsets[g];
                    }
                }
                buf.resize(offsets[n_groups]);
                std::copy(offsets.begin(), offsets.end() - 1, cursor.begin());
                // Whether any scattered value is NaN, noted while it is in a
                // register: without one, the reduce below skips moving NaNs
                // aside, a whole extra pass over every group's values.
                bool any_nan = false;
                const auto scatter = [&](const auto* data) {
                    using V = std::remove_cvref_t<decltype(*data)>;
                    if (parallel_collect) {
                        std::vector<char> range_nan(range_workers, 0);
                        for_row_range(
                            range_workers, [&](std::size_t r, std::size_t b, std::size_t e) {
                                std::size_t* next = range_cursor.data() + (r * n_groups);
                                bool nan = false;
                                for (std::size_t row = b; row < e; ++row) {
                                    if (vb == nullptr || (*vb)[row]) {
                                        const auto v = static_cast<double>(data[row]);
                                        nan |= std::is_floating_point_v<V> && std::isnan(v);
                                        buf[next[row_gid[row]]++] = v;
                                    }
                                }
                                range_nan[r] = static_cast<char>(nan);
                            });
                        any_nan = std::ranges::any_of(range_nan, [](char c) { return c != 0; });
                        return;
                    }
                    bool nan = false;
                    for (std::size_t row = 0; row < rows; ++row) {
                        if (vb == nullptr || (*vb)[row]) {
                            const auto v = static_cast<double>(data[row]);
                            nan |= std::is_floating_point_v<V> && std::isnan(v);
                            buf[cursor[row_gid[row]]++] = v;
                        }
                    }
                    any_nan = nan;
                };
                if (const auto* dc = std::get_if<Column<double>>(&col)) {
                    scatter(dc->data());
                } else if (const auto* ic = std::get_if<Column<std::int64_t>>(&col)) {
                    with_physical_values(*ic, scatter);
                }

                const ir::AggFunc f = plan[ai].func;
                const double p = plan[ai].param;
                // Reduce group g. Groups own disjoint slices of `buf` and
                // distinct `states[g].slots[ai]`, so this is independent work
                // with nothing to merge — `nth_element` alone was 22% of
                // `median(price) by symbol` and ran on one core.
                auto reduce_group = [&](std::size_t g) {
                    double* lo = buf.data() + offsets[g];
                    double* hi = buf.data() + offsets[g + 1];
                    const auto n = static_cast<std::size_t>(hi - lo);
                    AggSlot& slot = states[g].slots[ai];
                    slot.count = static_cast<std::int64_t>(n);
                    double result = 0.0;
                    if (f == ir::AggFunc::Median || f == ir::AggFunc::Quantile) {
                        // NaN ranks above every number, as in `order` (and
                        // Polars and DuckDB): the NaNs fill the top positions.
                        // Selecting among the numbers alone keeps the strict
                        // weak ordering `nth_element` needs; a selected
                        // position in the NaN tail is NaN.
                        double* const numbers_end =
                            any_nan
                                ? std::partition(lo, hi, [](double v) { return !std::isnan(v); })
                                : hi;
                        const auto numbers = static_cast<std::size_t>(numbers_end - lo);
                        constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
                        if (f == ir::AggFunc::Median) {
                            if (n > 0) {
                                const std::size_t mid = n / 2;
                                if (mid >= numbers) {
                                    result = kNaN;
                                } else {
                                    std::nth_element(lo, lo + static_cast<std::ptrdiff_t>(mid),
                                                     numbers_end);
                                    const double upper = lo[mid];
                                    result = (n % 2 == 0)
                                                 ? (*std::max_element(
                                                        lo, lo + static_cast<std::ptrdiff_t>(mid)) +
                                                    upper) /
                                                       2.0
                                                 : upper;
                                }
                            }
                        } else if (n > 0) {
                            const double idx = p * static_cast<double>(n - 1);
                            const auto qlo = static_cast<std::size_t>(idx);
                            const double frac = idx - static_cast<double>(qlo);
                            if (qlo >= numbers) {
                                result = kNaN;
                            } else {
                                std::nth_element(lo, lo + static_cast<std::ptrdiff_t>(qlo),
                                                 numbers_end);
                                const double vlo = lo[qlo];
                                if (frac == 0.0) {
                                    // An exact position needs no neighbour, so
                                    // a NaN (or inf) above it cannot leak in.
                                    result = vlo;
                                } else {
                                    const double vhi =
                                        qlo + 1 < numbers
                                            ? *std::min_element(
                                                  lo + static_cast<std::ptrdiff_t>(qlo + 1),
                                                  numbers_end)
                                            : kNaN;
                                    // Between two equal infinities too.
                                    result = vlo == vhi ? vlo : vlo + (frac * (vhi - vlo));
                                }
                            }
                        }
                    } else if (f == ir::AggFunc::Skew) {
                        if (n >= 3) {
                            double mean = 0.0;
                            for (const double* it = lo; it != hi; ++it)
                                mean += *it;
                            mean /= static_cast<double>(n);
                            double m2 = 0.0;
                            double m3 = 0.0;
                            for (const double* it = lo; it != hi; ++it) {
                                const double d = *it - mean;
                                m2 += d * d;
                                m3 += d * d * d;
                            }
                            if (m2 != 0.0) {
                                const auto dn = static_cast<double>(n);
                                result = (dn * std::sqrt(dn - 1.0) / (dn - 2.0)) *
                                         (m3 / std::pow(m2, 1.5));
                            }
                        }
                    } else {  // Kurtosis
                        if (n >= 4) {
                            double mean = 0.0;
                            for (const double* it = lo; it != hi; ++it)
                                mean += *it;
                            mean /= static_cast<double>(n);
                            double m2 = 0.0;
                            double m4 = 0.0;
                            for (const double* it = lo; it != hi; ++it) {
                                const double d = *it - mean;
                                const double d2 = d * d;
                                m2 += d2;
                                m4 += d2 * d2;
                            }
                            if (m2 != 0.0) {
                                const auto dn = static_cast<double>(n);
                                result = (dn - 1.0) / ((dn - 2.0) * (dn - 3.0)) *
                                         (((dn + 1.0) * dn * m4 / (m2 * m2)) - (3.0 * (dn - 1.0)));
                            }
                        }
                    }
                    slot.double_value = result;
                };

                const std::size_t reduce_workers = (exec != nullptr && n_groups >= 2)
                                                       ? group_barrier_worker_count(*exec, rows)
                                                       : 0;
                if (reduce_workers >= 2) {
                    std::atomic<std::size_t> next{0};
                    auto batch =
                        process_worker_pool().submit(reduce_workers, [&](std::size_t) noexcept {
                            while (true) {
                                const std::size_t g = next.fetch_add(1, std::memory_order_relaxed);
                                if (g >= n_groups) {
                                    return;
                                }
                                reduce_group(g);
                            }
                        });
                    batch.wait();
                } else {
                    for (std::size_t g = 0; g < n_groups; ++g) {
                        reduce_group(g);
                    }
                }
            }
        }

        auto output = build_output();
        if (!output.has_value()) {
            return std::unexpected(output.error());
        }

        std::vector<ValidityBitmap> agg_validity_out(aggregations.size());
        std::vector<std::uint8_t> track_agg_validity(aggregations.size(), 0U);
        for (std::size_t i = 0; i < aggregations.size(); ++i) {
            const auto func = aggregations[i].func;
            if (func == ir::AggFunc::Sum || func == ir::AggFunc::SumOrNull ||
                func == ir::AggFunc::Mean || func == ir::AggFunc::Min || func == ir::AggFunc::Max ||
                func == ir::AggFunc::SqlMax || func == ir::AggFunc::First ||
                func == ir::AggFunc::Last || func == ir::AggFunc::FirstNull ||
                func == ir::AggFunc::LastNull || func == ir::AggFunc::Median ||
                func == ir::AggFunc::Stddev || func == ir::AggFunc::Ewma ||
                func == ir::AggFunc::Quantile || func == ir::AggFunc::Skew ||
                func == ir::AggFunc::Kurtosis || func == ir::AggFunc::JoinText ||
                ir::agg_is_paired(func)) {
                track_agg_validity[i] = 1U;
                agg_validity_out[i].reserve(group_order.size());
            }
        }

        for (std::size_t g = 0; g < group_order.size(); ++g) {
            const Key& key = group_order[g];
            for (std::size_t ci = 0; ci < key.values.size(); ++ci) {
                auto* column = output->find(group_by[ci].name);
                if (column == nullptr) {
                    return std::unexpected("missing group-by column in output");
                }
                append_scalar(*column, key.values[ci]);
            }

            AggSlot* slots = states[g].slots.data();
            for (std::size_t i = 0; i < aggregations.size(); ++i) {
                if (track_agg_validity[i] != 0U) {
                    agg_validity_out[i].push_back(agg_result_is_valid(i, slots[i]));
                }
            }

            if (auto err = append_agg_values_flat(*output, slots)) {
                return std::unexpected(*err);
            }
        }

        for (std::size_t i = 0; i < aggregations.size(); ++i) {
            if (track_agg_validity[i] == 0U || agg_validity_out[i].empty()) {
                continue;
            }
            bool has_null = false;
            for (std::size_t row = 0; row < agg_validity_out[i].size(); ++row) {
                if (!agg_validity_out[i][row]) {
                    has_null = true;
                    break;
                }
            }
            if (!has_null) {
                continue;
            }
            const auto out_it = output->index.find(aggregations[i].alias);
            if (out_it == output->index.end()) {
                return std::unexpected("missing aggregate column in output");
            }
            output->columns[out_it->second].validity =
                Nullness::fresh(std::move(agg_validity_out[i]));
        }

        // A null key was appended as its payload; mark it null.
        for (std::size_t ci = 0; ci < group_by.size(); ++ci) {
            if (std::ranges::none_of(group_order,
                                     [&](const Key& key) { return key.is_null(ci); })) {
                continue;
            }
            ValidityBitmap valid;
            valid.reserve(group_order.size());
            for (const Key& key : group_order) {
                valid.push_back(!key.is_null(ci));
            }
            const auto out_it = output->index.find(group_by[ci].name);
            if (out_it == output->index.end()) {
                return std::unexpected("missing group-by column in output");
            }
            output->columns[out_it->second].validity = Nullness::fresh(std::move(valid));
        }

        return output;
    }

    // A null-bearing key falls through to the general factorized path below,
    // which is the one place taught to give nulls their own code. These
    // single-key fast paths key straight off the raw value and cannot express
    // "null" — keeping them null-free is what lets them stay untouched.
    if (group_by.size() == 1 && !has_null_keys) {
        const ColumnValue& key_column = *group_columns.front();
        if (group_cats.front() != nullptr) {
            const auto& col = *group_cats.front();
            const auto* codes = col.codes_data();

            // Pass 1: Assign group IDs. Categorical codes are dense dictionary indexes,
            // so use a direct code -> gid table instead of hashing each distinct code.
            constexpr std::uint32_t no_gid = std::numeric_limits<std::uint32_t>::max();
            std::vector<std::uint32_t> code_to_id(col.dictionary_size(), no_gid);
            std::vector<Column<Categorical>::code_type> order;
            order.reserve(std::min<std::size_t>(rows, col.dictionary_size()));
            // Flat AggSlot array: one contiguous allocation replaces n_groups heap allocations.
            // Layout: flat_slots[g * n_aggs + agg_i] is the slot for group g, aggregation agg_i.
            const std::size_t n_aggs = plan.size();
            AggState tmpl = make_state();
            std::vector<AggSlot> flat_slots;
            flat_slots.reserve(order.capacity() * (n_aggs == 0 ? 1 : n_aggs));
            std::vector<std::uint32_t> group_ids(rows);
            {
                Column<Categorical>::code_type prev_key = -1;
                std::uint32_t prev_gid = no_gid;
                for (std::size_t row = 0; row < rows; ++row) {
                    const auto key = codes[row];
                    std::uint32_t gid{};
                    if (key == prev_key) {
                        gid = prev_gid;
                    } else {
                        if (key < 0 || static_cast<std::size_t>(key) >= code_to_id.size()) {
                            return std::unexpected("invalid categorical code in group-by column: " +
                                                   group_by.front().name);
                        }
                        gid = code_to_id[static_cast<std::size_t>(key)];
                        if (gid == no_gid) {
                            gid = static_cast<std::uint32_t>(order.size());
                            code_to_id[static_cast<std::size_t>(key)] = gid;
                            order.push_back(key);
                            flat_slots.insert(flat_slots.end(), tmpl.slots.begin(),
                                              tmpl.slots.end());
                        }
                        prev_key = key;
                        prev_gid = gid;
                    }
                    group_ids[row] = gid;
                }
            }

            auto n_groups = static_cast<std::uint32_t>(order.size());
            const std::uint32_t* gids = group_ids.data();
            AggSlot* fs = flat_slots.data();
            run_flat_pass2(gids, n_groups, fs, n_aggs);

            auto output = build_output();
            if (!output.has_value()) {
                return std::unexpected(output.error());
            }
            if (auto* out_col = output->find(group_by.front().name);
                out_col != nullptr && std::holds_alternative<Column<Categorical>>(*out_col)) {
                auto& out_cat = std::get<Column<Categorical>>(*out_col);
                out_cat.reserve(order.size());
                for (const auto code : order) {
                    out_cat.push_code(code);
                }
            } else {
                for (const int i : order) {
                    auto* column = output->find(group_by.front().name);
                    if (column == nullptr) {
                        return std::unexpected("missing group-by column in output");
                    }
                    append_scalar(*column,
                                  std::string(col.dictionary()[static_cast<std::size_t>(i)]));
                }
            }
            for (std::size_t i = 0; i < order.size(); ++i) {
                if (auto err = append_agg_values_flat(*output, &fs[i * n_aggs])) {
                    return std::unexpected(*err);
                }
            }
            return output;
        }
        if (std::holds_alternative<Column<Categorical>>(key_column)) {
            const auto& col = std::get<Column<Categorical>>(key_column);
            robin_hood::unordered_flat_map<Column<Categorical>::code_type, std::size_t> index;
            index.reserve(rows);
            std::vector<Column<Categorical>::code_type> order;
            order.reserve(rows);
            const std::size_t n_aggs_cat = plan.size();
            AggState tmpl_cat = make_state();
            std::vector<AggSlot> flat_slots_cat;
            flat_slots_cat.reserve(rows * (n_aggs_cat == 0 ? 1 : n_aggs_cat));
            for (std::size_t row = 0; row < rows; ++row) {
                const auto key = col.code_at(row);
                const auto it = index.find(key);
                std::size_t slot_index = 0;
                if (it == index.end()) {
                    slot_index = order.size();
                    index.emplace(key, slot_index);
                    order.push_back(key);
                    flat_slots_cat.insert(flat_slots_cat.end(), tmpl_cat.slots.begin(),
                                          tmpl_cat.slots.end());
                } else {
                    slot_index = it->second;
                }
                if (auto err =
                        (numeric_only
                             ? update_state_numeric(&flat_slots_cat[slot_index * n_aggs_cat], row)
                             : update_state(&flat_slots_cat[slot_index * n_aggs_cat], row))) {
                    return std::unexpected(*err);
                }
            }
            auto output = build_output();
            if (!output.has_value()) {
                return std::unexpected(output.error());
            }
            for (std::size_t i = 0; i < order.size(); ++i) {
                auto* column = output->find(group_by.front().name);
                if (column == nullptr) {
                    return std::unexpected("missing group-by column in output");
                }
                const auto& dict = col.dictionary();
                append_scalar(*column, dict[static_cast<std::size_t>(order[i])]);
                if (auto err = append_agg_values_flat(*output, &flat_slots_cat[i * n_aggs_cat])) {
                    return std::unexpected(*err);
                }
            }
            return output;
        }
        if (std::holds_alternative<Column<std::int64_t>>(key_column)) {
            const auto& col = std::get<Column<std::int64_t>>(key_column);
            robin_hood::unordered_flat_map<std::int64_t, std::size_t> index;
            index.reserve(rows);
            std::vector<std::int64_t> order;
            order.reserve(rows);
            const std::size_t n_aggs_i64 = plan.size();
            AggState tmpl_i64 = make_state();
            std::vector<AggSlot> flat_slots_i64;
            flat_slots_i64.reserve(rows * (n_aggs_i64 == 0 ? 1 : n_aggs_i64));
            for (std::size_t row = 0; row < rows; ++row) {
                const std::int64_t key = col[row];
                const auto it = index.find(key);
                std::size_t slot_index = 0;
                if (it == index.end()) {
                    slot_index = order.size();
                    index.emplace(key, slot_index);
                    order.push_back(key);
                    flat_slots_i64.insert(flat_slots_i64.end(), tmpl_i64.slots.begin(),
                                          tmpl_i64.slots.end());
                } else {
                    slot_index = it->second;
                }
                if (auto err =
                        (numeric_only
                             ? update_state_numeric(&flat_slots_i64[slot_index * n_aggs_i64], row)
                             : update_state(&flat_slots_i64[slot_index * n_aggs_i64], row))) {
                    return std::unexpected(*err);
                }
            }
            auto output = build_output();
            if (!output.has_value()) {
                return std::unexpected(output.error());
            }
            for (std::size_t i = 0; i < order.size(); ++i) {
                auto* column = output->find(group_by.front().name);
                if (column == nullptr) {
                    return std::unexpected("missing group-by column in output");
                }
                append_scalar(*column, order[i]);
                if (auto err = append_agg_values_flat(*output, &flat_slots_i64[i * n_aggs_i64])) {
                    return std::unexpected(*err);
                }
            }
            return output;
        }
        if (std::holds_alternative<Column<double>>(key_column)) {
            const auto& col = std::get<Column<double>>(key_column);
            robin_hood::unordered_flat_map<double, std::size_t, KeyDoubleHash, KeyDoubleEq> index;
            index.reserve(rows);
            std::vector<double> order;
            order.reserve(rows);
            const std::size_t n_aggs_dbl = plan.size();
            AggState tmpl_dbl = make_state();
            std::vector<AggSlot> flat_slots_dbl;
            flat_slots_dbl.reserve(rows * (n_aggs_dbl == 0 ? 1 : n_aggs_dbl));
            for (std::size_t row = 0; row < rows; ++row) {
                const double key = col[row];
                const auto it = index.find(key);
                std::size_t slot_index = 0;
                if (it == index.end()) {
                    slot_index = order.size();
                    index.emplace(key, slot_index);
                    order.push_back(key);
                    flat_slots_dbl.insert(flat_slots_dbl.end(), tmpl_dbl.slots.begin(),
                                          tmpl_dbl.slots.end());
                } else {
                    slot_index = it->second;
                }
                if (auto err =
                        (numeric_only
                             ? update_state_numeric(&flat_slots_dbl[slot_index * n_aggs_dbl], row)
                             : update_state(&flat_slots_dbl[slot_index * n_aggs_dbl], row))) {
                    return std::unexpected(*err);
                }
            }
            auto output = build_output();
            if (!output.has_value()) {
                return std::unexpected(output.error());
            }
            for (std::size_t i = 0; i < order.size(); ++i) {
                auto* column = output->find(group_by.front().name);
                if (column == nullptr) {
                    return std::unexpected("missing group-by column in output");
                }
                append_scalar(*column, order[i]);
                if (auto err = append_agg_values_flat(*output, &flat_slots_dbl[i * n_aggs_dbl])) {
                    return std::unexpected(*err);
                }
            }
            return output;
        }
        if (std::holds_alternative<Column<std::string>>(key_column)) {
            const auto& col = std::get<Column<std::string>>(key_column);
            const char* src_chars = col.chars_data();
            const std::uint32_t* src_off = col.offsets_data();

            // Pass 1: code assignment + flat output dictionary (no heap-allocated std::string
            // per distinct key; string_views in the map point into the original column buffer).
            //
            // Reserve based on rows (capped at 64K). High-cardinality string group-bys
            // like `sum by user_id` (~100K distinct in 2M rows) previously started at 1024
            // and paid ~7 rehashes of growing cost; starting larger cuts that to ~1.
            robin_hood::unordered_flat_map<std::string_view, std::uint32_t> key_to_gid;
            const std::size_t reserve_hint =
                std::min<std::size_t>(rows, static_cast<std::size_t>(65536));
            key_to_gid.reserve(reserve_hint);
            std::vector<std::uint32_t> dict_offsets;
            dict_offsets.reserve(reserve_hint + 1);
            dict_offsets.push_back(0);
            std::vector<char> dict_chars;
            dict_chars.reserve(reserve_hint * 16);
            // Flat AggSlot array: one contiguous allocation replaces n_groups heap allocations.
            // Layout: flat_slots[g * n_aggs + agg_i] is the slot for group g, aggregation agg_i.
            const std::size_t n_aggs = plan.size();
            AggState tmpl = make_state();
            std::vector<AggSlot> flat_slots;
            flat_slots.reserve(reserve_hint * (n_aggs == 0 ? 1 : n_aggs));
            std::uint32_t n_groups = 0;
            std::vector<std::uint32_t> group_ids(rows);
            {
                // Single-probe emplace: `find`+`emplace` re-hashes the key on
                // insertion. At 100K distinct keys that's ~100K extra probes.
                // robin_hood::emplace returns (iterator, inserted) so we can
                // do the full find-or-insert in one call.
                // `have_prev`, not an empty `prev_key`: a default-built
                // string_view IS the empty string, so a first key of "" would
                // match the empty cache and take the sentinel gid. I could not
                // construct an input that reaches it here — the keys come from
                // an already-densified dictionary — but it is the same shape as
                // the crash fixed in the multi-key path below, and the cost of
                // ruling it out is one bool.
                std::string_view prev_key;
                std::uint32_t prev_gid = 0;
                bool have_prev = false;
                for (std::size_t row = 0; row < rows; ++row) {
                    const std::string_view key{src_chars + src_off[row],
                                               src_off[row + 1] - src_off[row]};
                    std::uint32_t gid{};
                    if (have_prev && key == prev_key) {
                        gid = prev_gid;
                    } else {
                        const auto result = key_to_gid.emplace(key, n_groups);
                        if (result.second) {
                            gid = n_groups++;
                            dict_chars.insert(dict_chars.end(), key.begin(), key.end());
                            dict_offsets.push_back(static_cast<std::uint32_t>(dict_chars.size()));
                            flat_slots.insert(flat_slots.end(), tmpl.slots.begin(),
                                              tmpl.slots.end());
                        } else {
                            gid = result.first->second;
                        }
                        prev_key = key;
                        prev_gid = gid;
                        have_prev = true;
                    }
                    group_ids[row] = gid;
                }
            }

            const std::uint32_t* gids = group_ids.data();
            AggSlot* fs = flat_slots.data();
            run_flat_pass2(gids, n_groups, fs, n_aggs);

            auto output = build_output();
            if (!output.has_value()) {
                return std::unexpected(output.error());
            }
            for (std::uint32_t g = 0; g < n_groups; ++g) {
                auto* column = output->find(group_by.front().name);
                if (column == nullptr) {
                    return std::unexpected("missing group-by column in output");
                }
                const std::string_view key_sv{dict_chars.data() + dict_offsets[g],
                                              dict_offsets[g + 1] - dict_offsets[g]};
                if (auto* str_col = std::get_if<Column<std::string>>(column)) {
                    str_col->push_back(key_sv);
                } else {
                    append_scalar(*column, std::string(key_sv));
                }
                if (auto err = append_agg_values_flat(
                        *output, fs + (static_cast<std::size_t>(g) * n_aggs))) {
                    return std::unexpected(*err);
                }
            }
            return output;
        }
    }

    // Multi-column GROUP BY: 2-pass integer-coding (mirrors the single-key string path).
    //
    // Pass 1a: per-column code assignment — one hash-map lookup per row per column,
    //          each on a small per-column map. No heap allocation per row.
    // Pass 1b: compound group ID assignment. Cartesian encoding (code0*n1 + code1 + …)
    //          produces a unique uint64_t per combination; flat array lookup when the
    //          total Cartesian cells ≤ 4M, otherwise a robin_hood<uint64_t> map.
    // Pass 2:  Per-aggregation scatter-accumulate into flat AggState[] indexed by gid
    //          — same pattern as the single-key string path.
    const std::size_t n_keys = group_columns.size();

    // ── Pass 1a: per-column uint32_t code arrays ─────────────────────────────
    // Categorical key columns are handled zero-copy: cat_raw points directly into
    // the column's existing codes array; cc.codes is left empty. code_at() picks
    // the right source so pass 1b and output reconstruction need no special-casing.
    // Sentinel for "this key column has no nulls".
    constexpr std::uint32_t kNoNullCode = std::numeric_limits<std::uint32_t>::max();

    struct ColCodes {
        std::vector<std::uint32_t> codes;  // codes[row]; empty for categorical
        std::uint32_t n_distinct{0};
        std::vector<ScalarValue> vals;  // distinct values; empty for string columns
        const Column<Categorical>::code_type* cat_raw{nullptr};  // non-null → categorical
        // Flat dict for string key columns (avoids heap-allocating n_distinct std::strings).
        std::vector<std::uint32_t> str_offsets;
        std::vector<char> str_chars;
        bool is_str{false};
        /// The code reserved for this column's nulls, or kNoNullCode when it has
        /// none. Pass 1b treats it as an ordinary code — it counts toward
        /// n_distinct and takes part in the Cartesian encoding — so nulls group
        /// together, and stay distinct from every real value, for free.
        // Do not refer to the enclosing function's local constexpr here:
        // MSVC then treats the implicitly generated default constructor as
        // unavailable when vector value-initializes ColCodes.
        std::uint32_t null_code{std::numeric_limits<std::uint32_t>::max()};

        [[nodiscard]] auto is_null_code(std::uint32_t code) const noexcept -> bool {
            return code == null_code;
        }

        [[nodiscard]] std::uint32_t code_at(std::size_t row) const noexcept {
            return cat_raw ? static_cast<std::uint32_t>(cat_raw[row]) : codes[row];
        }

        [[nodiscard]] std::string_view str_val_at(std::uint32_t code) const noexcept {
            return {str_chars.data() + str_offsets[code],
                    str_offsets[code + 1] - str_offsets[code]};
        }
    };
    std::vector<ColCodes> per_col(n_keys);

    for (std::size_t ci = 0; ci < n_keys; ++ci) {
        ColCodes& cc = per_col[ci];
        const ValidityBitmap* key_valid = group_validity[ci];
        const auto is_null_row = [key_valid](std::size_t row) {
            return key_valid != nullptr && !(*key_valid)[row];
        };
        std::visit(
            [&](const auto& col) {
                using ColType = std::decay_t<decltype(col)>;
                using T = ColType::value_type;
                if constexpr (std::is_same_v<ColType, Column<Categorical>>) {
                    const auto& dict = col.dictionary();
                    cc.n_distinct = static_cast<std::uint32_t>(dict.size());
                    cc.vals.reserve(dict.size());
                    for (const auto& entry : dict) {
                        cc.vals.emplace_back(entry);
                    }
                    if (key_valid == nullptr) {
                        // Zero-copy: borrow the column's own codes array.
                        cc.cat_raw = col.codes_data();
                    } else {
                        // Nulls force a materialized code array: a null row's
                        // dictionary code is the code of "" and would otherwise
                        // collide with a genuine empty string.
                        cc.null_code = cc.n_distinct++;
                        cc.vals.emplace_back(std::string{});  // keep vals code-aligned
                        cc.codes.resize(rows);
                        for (std::size_t row = 0; row < rows; ++row) {
                            cc.codes[row] = is_null_row(row)
                                                ? cc.null_code
                                                : static_cast<std::uint32_t>(col.code_at(row));
                        }
                    }
                } else if constexpr (is_string_like_v<T>) {
                    cc.codes.resize(rows);
                    cc.is_str = true;
                    cc.str_offsets.reserve(65);
                    cc.str_offsets.push_back(0);
                    cc.str_chars.reserve(512);
                    robin_hood::unordered_flat_map<std::string_view, std::uint32_t> map;
                    map.reserve(64);
                    // `have_prev` rather than a sentinel `prev_code`: the cache
                    // is compared with `key == prev_key`, and a default-built
                    // string_view IS the empty string — so a first row holding a
                    // genuine "" matched the empty cache and took the sentinel as
                    // its code. That code then indexes the Cartesian cell array,
                    // out of bounds, which is a wild write and a crash.
                    std::string_view prev_key;
                    std::uint32_t prev_code = 0;
                    bool have_prev = false;
                    for (std::size_t row = 0; row < rows; ++row) {
                        if (is_null_row(row)) {
                            if (cc.null_code == kNoNullCode) {
                                cc.null_code = cc.n_distinct++;
                                // str_offsets is indexed BY CODE, so the null code
                                // needs its own (empty) slot or every later key's
                                // dictionary entry shifts out of alignment.
                                cc.str_offsets.push_back(
                                    static_cast<std::uint32_t>(cc.str_chars.size()));
                            }
                            cc.codes[row] = cc.null_code;
                            // Leave the run-length cache alone: a null must never
                            // seed prev_key, or a following genuine "" would reuse
                            // the null code.
                            continue;
                        }
                        const std::string_view key{col[row]};
                        std::uint32_t code{};
                        if (have_prev && key == prev_key) {
                            code = prev_code;
                        } else {
                            const auto it = map.find(key);
                            if (it == map.end()) {
                                code = cc.n_distinct++;
                                map.emplace(key, code);
                                // Flat dict: no heap-allocated std::string per distinct key.
                                cc.str_chars.insert(cc.str_chars.end(), key.begin(), key.end());
                                cc.str_offsets.push_back(
                                    static_cast<std::uint32_t>(cc.str_chars.size()));
                            } else {
                                code = it->second;
                            }
                            prev_key = key;
                            prev_code = code;
                            have_prev = true;
                        }
                        cc.codes[row] = code;
                    }
                } else {
                    cc.codes.resize(rows);
                    robin_hood::unordered_flat_map<T, std::uint32_t, GroupKeyHash<T>, GroupKeyEq<T>>
                        map;
                    map.reserve(64);
                    // A boxed key is a ScalarValue; a decimal one needs its
                    // column's precision and scale to mean anything.
                    const auto box = [&](const T& v) -> ScalarValue {
                        if constexpr (std::is_same_v<T, Decimal>) {
                            return DecimalValue{.units = v.units, .type = decimal_type_of(col)};
                        } else {
                            return ScalarValue{v};
                        }
                    };
                    for (std::size_t row = 0; row < rows; ++row) {
                        if (is_null_row(row)) {
                            if (cc.null_code == kNoNullCode) {
                                cc.null_code = cc.n_distinct++;
                                // vals is indexed BY CODE; keep it aligned. The
                                // placeholder is never read — output reconstruction
                                // checks is_null_code first.
                                cc.vals.emplace_back(box(T{}));
                            }
                            cc.codes[row] = cc.null_code;
                            continue;
                        }
                        const T key = col[row];
                        const auto it = map.find(key);
                        std::uint32_t code{};
                        if (it == map.end()) {
                            code = cc.n_distinct++;
                            map.emplace(key, code);
                            cc.vals.emplace_back(box(key));
                        } else {
                            code = it->second;
                        }
                        cc.codes[row] = code;
                    }
                }
            },
            *group_columns[ci]);
    }

    // ── Pass 1b: compound group ID assignment ────────────────────────────────
    // Cartesian strides: cell = code[0]*strides[0] + code[1]*strides[1] + …
    //
    // The cell identifies a key tuple only while the stride product fits in 64
    // bits. Past that the multiply wraps: distinct tuples collide, and
    // `total_cells` wraps with them — a product of exactly 2^64 (16 keys of 16
    // distinct values, say) comes out as 0, passing the bound below and
    // indexing a zero-length array. On overflow the cell is abandoned entirely
    // and groups are identified by their codes.
    std::vector<std::uint64_t> strides(n_keys);
    std::uint64_t total_cells = 1;
    bool cells_overflow = false;
    {
        std::uint64_t s = 1;
        for (int ci = static_cast<int>(n_keys) - 1; ci >= 0; --ci) {
            strides[static_cast<std::size_t>(ci)] = s;
            const std::uint64_t distinct = per_col[static_cast<std::size_t>(ci)].n_distinct;
            if (distinct != 0 && s > std::numeric_limits<std::uint64_t>::max() / distinct) {
                cells_overflow = true;
                break;
            }
            s *= distinct;
        }
        total_cells = s;
    }

    std::vector<std::uint32_t> compound_gids(rows);
    // Flat AggSlot array: one contiguous allocation replaces n_groups heap allocations.
    // Layout: flat_slots[g * n_aggs + agg_i] is the slot for group g, aggregation agg_i.
    const std::size_t n_aggs = plan.size();
    AggState tmpl = make_state();
    std::vector<AggSlot> flat_slots;
    // group_col_codes_flat[g*n_keys + ci] = per-column code for group g
    std::vector<std::uint32_t> group_col_codes_flat;
    std::uint32_t n_groups_m = 0;

    if (!cells_overflow && total_cells <= 4'000'000ULL) {
        // Fast path: plain array lookup — no hashing at all in the hot loop.
        std::vector<std::uint32_t> cell_to_gid(static_cast<std::size_t>(total_cells),
                                               std::numeric_limits<std::uint32_t>::max());
        flat_slots.reserve(256 * (n_aggs == 0 ? 1 : n_aggs));
        group_col_codes_flat.reserve(256 * n_keys);

        // Hoist per-key data out of the row loop so the compiler can see plain
        // pointer/scalar arithmetic instead of struct access through per_col[ci].
        // For all-categorical multi-key (the common case after CSV/Categorical
        // inference) this collapses the inner key loop into a couple of array
        // loads and a multiply.
        struct KeyAccess {
            const Column<Categorical>::code_type* cat_raw;
            const std::uint32_t* nonsparse_codes;
            std::uint32_t stride;
        };
        std::vector<KeyAccess> kacc(n_keys);
        bool all_cat = true;
        for (std::size_t ci = 0; ci < n_keys; ++ci) {
            kacc[ci].cat_raw = per_col[ci].cat_raw;
            kacc[ci].nonsparse_codes =
                per_col[ci].cat_raw == nullptr ? per_col[ci].codes.data() : nullptr;
            kacc[ci].stride = static_cast<std::uint32_t>(strides[ci]);
            if (per_col[ci].cat_raw == nullptr)
                all_cat = false;
        }

        const auto code_at_fast = [&](std::size_t ci, std::size_t row) -> std::uint32_t {
            return kacc[ci].cat_raw != nullptr ? static_cast<std::uint32_t>(kacc[ci].cat_raw[row])
                                               : kacc[ci].nonsparse_codes[row];
        };

        if (all_cat && n_keys == 2) {
            // Two-key all-categorical specialization: by far the dominant
            // shape (e.g. `by {symbol, day}` over CSV-inferred columns).
            const auto* k0 = kacc[0].cat_raw;
            const auto* k1 = kacc[1].cat_raw;
            const std::uint32_t s0 = kacc[0].stride;
            const std::uint32_t s1 = kacc[1].stride;
            std::uint32_t* const cell_to_gid_data = cell_to_gid.data();
            for (std::size_t row = 0; row < rows; ++row) {
                const std::uint32_t cell = (static_cast<std::uint32_t>(k0[row]) * s0) +
                                           (static_cast<std::uint32_t>(k1[row]) * s1);
                std::uint32_t gid = cell_to_gid_data[cell];
                if (gid == std::numeric_limits<std::uint32_t>::max()) {
                    gid = n_groups_m++;
                    cell_to_gid_data[cell] = gid;
                    flat_slots.insert(flat_slots.end(), tmpl.slots.begin(), tmpl.slots.end());
                    group_col_codes_flat.push_back(static_cast<std::uint32_t>(k0[row]));
                    group_col_codes_flat.push_back(static_cast<std::uint32_t>(k1[row]));
                }
                compound_gids[row] = gid;
            }
        } else {
            for (std::size_t row = 0; row < rows; ++row) {
                std::uint32_t cell = 0;
                for (std::size_t ci = 0; ci < n_keys; ++ci)
                    cell += code_at_fast(ci, row) * kacc[ci].stride;
                std::uint32_t gid = cell_to_gid[cell];
                if (gid == std::numeric_limits<std::uint32_t>::max()) {
                    gid = n_groups_m++;
                    cell_to_gid[cell] = gid;
                    flat_slots.insert(flat_slots.end(), tmpl.slots.begin(), tmpl.slots.end());
                    for (std::size_t ci = 0; ci < n_keys; ++ci)
                        group_col_codes_flat.push_back(code_at_fast(ci, row));
                }
                compound_gids[row] = gid;
            }
        }
    } else {
        // Fallback: identify a group by its code tuple, hashed and then verified
        // against the codes already stored for the candidate group. Keying the
        // map on the Cartesian cell instead — as this did — is only sound while
        // that cell is unique, and it silently is not once the strides wrap.
        std::vector<std::uint32_t> slots(1024, 0U);  // 0 empty, else gid + 1
        std::vector<std::uint64_t> hashes;
        flat_slots.reserve(1024 * (n_aggs == 0 ? 1 : n_aggs));
        group_col_codes_flat.reserve(1024 * n_keys);
        hashes.reserve(1024);

        const auto hash_codes = [](const std::uint32_t* codes, std::size_t n) -> std::uint64_t {
            std::uint64_t seed = 0;
            for (std::size_t i = 0; i < n; ++i) {
                seed ^= std::hash<std::uint32_t>{}(codes[i]) + 0x9e3779b97f4a7c15ULL + (seed << 6) +
                        (seed >> 2);
            }
            return seed;
        };
        const auto rehash = [&](std::size_t capacity) {
            slots.assign(capacity, 0U);
            const std::size_t mask = capacity - 1;
            for (std::size_t group = 0; group < hashes.size(); ++group) {
                std::size_t probe = static_cast<std::size_t>(hashes[group]) & mask;
                while (slots[probe] != 0) {
                    probe = (probe + 1) & mask;
                }
                slots[probe] = static_cast<std::uint32_t>(group) + 1;
            }
        };

        std::vector<std::uint32_t> row_codes(n_keys);
        for (std::size_t row = 0; row < rows; ++row) {
            for (std::size_t ci = 0; ci < n_keys; ++ci) {
                row_codes[ci] = per_col[ci].code_at(row);
            }
            const std::uint64_t hash = hash_codes(row_codes.data(), n_keys);
            const std::size_t mask = slots.size() - 1;
            std::size_t probe = static_cast<std::size_t>(hash) & mask;
            std::uint32_t gid = 0;
            while (true) {
                const std::uint32_t slot = slots[probe];
                if (slot == 0) {
                    gid = n_groups_m++;
                    flat_slots.insert(flat_slots.end(), tmpl.slots.begin(), tmpl.slots.end());
                    group_col_codes_flat.insert(group_col_codes_flat.end(), row_codes.begin(),
                                                row_codes.end());
                    hashes.push_back(hash);
                    slots[probe] = gid + 1;
                    if ((hashes.size() * 10) > (slots.size() * 7)) {
                        rehash(slots.size() * 2);
                    }
                    break;
                }
                const std::uint32_t candidate = slot - 1;
                if (hashes[candidate] == hash &&
                    std::equal(row_codes.begin(), row_codes.end(),
                               group_col_codes_flat.begin() +
                                   static_cast<std::ptrdiff_t>(candidate * n_keys))) {
                    gid = candidate;
                    break;
                }
                probe = (probe + 1) & mask;
            }
            compound_gids[row] = gid;
        }
    }

    const std::uint32_t* gids = compound_gids.data();
    AggSlot* fs = flat_slots.data();
    run_flat_pass2(gids, n_groups_m, fs, n_aggs);

    // ── Output reconstruction ─────────────────────────────────────────────────
    auto output = build_output();
    if (!output.has_value()) {
        return std::unexpected(output.error());
    }
    // The null group's key cell is marked by a clear validity bit; its payload
    // is unspecified, as for any null in a Table.
    std::vector<ValidityBitmap> key_validity(n_keys);
    for (std::size_t ci = 0; ci < n_keys; ++ci) {
        if (per_col[ci].null_code != kNoNullCode) {
            key_validity[ci].assign(n_groups_m, true);
        }
    }

    for (std::uint32_t g = 0; g < n_groups_m; ++g) {
        const std::uint32_t* gc =
            group_col_codes_flat.data() + (static_cast<std::size_t>(g) * n_keys);
        for (std::size_t ci = 0; ci < n_keys; ++ci) {
            auto* column = output->find(group_by[ci].name);
            if (column == nullptr) {
                return std::unexpected("missing group-by column in output");
            }
            const bool is_null_group = per_col[ci].is_null_code(gc[ci]);
            if (is_null_group) {
                key_validity[ci].set(g, false);
            }

            if (group_cats[ci] != nullptr && std::holds_alternative<Column<Categorical>>(*column)) {
                auto& out_cat = std::get<Column<Categorical>>(*column);
                // The null code has no dictionary entry, so park the row on code 0
                // and let the validity bit carry the meaning.
                out_cat.push_code(is_null_group
                                      ? Column<Categorical>::code_type{0}
                                      : static_cast<Column<Categorical>::code_type>(gc[ci]));
            } else if (per_col[ci].is_str) {
                const auto sv = is_null_group ? std::string_view{} : per_col[ci].str_val_at(gc[ci]);
                if (auto* str_col = std::get_if<Column<std::string>>(column)) {
                    str_col->push_back(sv);
                } else {
                    append_scalar(*column, std::string(sv));
                }
            } else {
                append_scalar(*column, per_col[ci].vals[gc[ci]]);
            }
        }
        if (auto err = append_agg_values_flat(*output, &fs[g * n_aggs])) {
            return std::unexpected(*err);
        }
    }

    for (std::size_t ci = 0; ci < n_keys; ++ci) {
        if (per_col[ci].null_code == kNoNullCode) {
            continue;
        }
        if (const auto pos = output->index.find(group_by[ci].name); pos != output->index.end()) {
            output->columns[pos->second].validity = Nullness::fresh(std::move(key_validity[ci]));
        }
    }

    return output;
}
}  // namespace

auto parse_aggregate_func(std::string_view name) -> std::optional<ir::AggFunc> {
    // The registry (builtins() in expr.cpp) is the single name-to-AggFunc
    // mapping: an aggregate is exactly an entry holding an AggregateExec.
    const auto* fn = find_builtin(name);
    if (fn == nullptr) {
        return std::nullopt;
    }
    const auto* agg = std::get_if<AggregateExec>(&fn->exec);
    if (agg == nullptr) {
        return std::nullopt;
    }
    return agg->func;
}

namespace {

/// The separator of a `join_text(column, separator)` call.
auto join_text_separator(const ir::CallExpr& call) -> std::expected<std::string, std::string> {
    const auto* literal =
        call.args.size() == 2 ? std::get_if<ir::Literal>(&call.args[1]->node) : nullptr;
    const auto* text = literal != nullptr ? std::get_if<std::string>(&literal->value) : nullptr;
    if (text == nullptr) {
        return std::unexpected("join_text(): expected a column and a text literal (separator)");
    }
    return *text;
}

}  // namespace

auto aggregate_call_to_spec(const ir::CallExpr& call, std::string alias)
    -> std::expected<std::optional<ir::AggSpec>, std::string> {
    auto func = parse_aggregate_func(call.callee);
    if (!func.has_value()) {
        return std::optional<ir::AggSpec>{};
    }
    if (call.callee == "count") {
        if (call.args.size() > 1) {
            return std::unexpected(
                "count() takes at most one argument: count() counts rows, count(col) counts "
                "non-null values");
        }
        if (!call.args.empty()) {
            // count(col) is a sum over a derived 0/1 column, which no AggSpec can
            // name — decline the bare-aggregate fast path so the caller routes it
            // through the fold path (eval_aggregate_call_scalar), which can
            // materialise that column.
            return std::optional<ir::AggSpec>{};
        }
        return std::optional<ir::AggSpec>{
            ir::AggSpec{.func = *func, .column = ir::ColumnRef{.name = ""}, .alias = alias}};
    }
    if (call.args.empty()) {
        return std::unexpected(call.callee + "(): expected column argument");
    }
    if (ir::agg_is_paired(*func)) {
        if (call.args.size() != 2) {
            return std::unexpected(call.callee + "() takes two arguments: " + call.callee +
                                   "(x, y)");
        }
        const auto* x = ir::as_column_ref(*call.args[0]);
        const auto* y = ir::as_column_ref(*call.args[1]);
        if (x == nullptr || y == nullptr) {
            // A computed argument: the fold path materialises it.
            return std::optional<ir::AggSpec>{};
        }
        return std::optional<ir::AggSpec>{ir::AggSpec{.func = *func,
                                                      .column = ir::ColumnRef{.name = x->name},
                                                      .alias = std::move(alias),
                                                      .paired = ir::ColumnRef{.name = y->name}}};
    }
    std::string separator;
    if (*func == ir::AggFunc::JoinText) {
        auto text = join_text_separator(call);
        if (!text.has_value()) {
            return std::unexpected(text.error());
        }
        separator = std::move(*text);
    } else if (call.callee == "ewma" || call.callee == "quantile") {
        if (call.args.size() != 2) {
            return std::unexpected(call.callee + "(): expected two arguments");
        }
    } else if (call.args.size() != 1) {
        return std::unexpected("aggregate functions take one argument");
    }

    const auto* col_ref = ir::as_column_ref(*call.args[0]);
    if (col_ref == nullptr) {
        // A computed argument: the fold path materialises it.
        return std::optional<ir::AggSpec>{};
    }

    double param = 0.0;
    if (call.callee == "ewma" || call.callee == "quantile") {
        const auto* lit = std::get_if<ir::Literal>(&call.args[1]->node);
        if (lit == nullptr) {
            return std::unexpected(call.callee + "(): second argument must be a numeric literal");
        }
        if (const auto* dv = std::get_if<double>(&lit->value)) {
            param = *dv;
        } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
            param = static_cast<double>(*iv);
        } else {
            return std::unexpected(call.callee + "(): second argument must be a numeric literal");
        }
    }

    return std::optional<ir::AggSpec>{ir::AggSpec{
        .func = *func,
        .column = ir::ColumnRef{.name = col_ref->name},
        .alias = std::move(alias),
        .param = param,
        .separator = std::move(separator),
    }};
}

/// True iff `expr` mentions at least one built-in aggregate function call.
/// Used by `update + by` to decide whether to broadcast the field as a
/// per-group scalar (compound aggregate expression) or fall through to the
/// per-row value-expression evaluator.
auto expr_contains_aggregate_call(const ir::Expr& expr) -> bool {
    return std::visit(
        [](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::CallExpr>) {
                if (parse_aggregate_func(node.callee).has_value()) {
                    return true;
                }
                return std::ranges::any_of(
                    node.args, [](const auto& arg) { return expr_contains_aggregate_call(*arg); });
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                return expr_contains_aggregate_call(*node.left) ||
                       expr_contains_aggregate_call(*node.right);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                if (expr_contains_aggregate_call(*node.left)) {
                    return true;
                }
                return node.right && expr_contains_aggregate_call(*node.right);
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return expr_contains_aggregate_call(*node.operand);
            } else {
                return false;
            }
        },
        expr.node);
}

/// Reduce a single aggregate call (e.g. `mean(price)`, `sum(p*w)`) over the
/// per-group `input` to one scalar. Shared by the scalar-collapse path
/// (`eval_aggregate_scalar`) and the mixed per-row/aggregate path
/// (`fold_aggregates_to_columns`). Returns Null when the aggregate has no
/// value (an all-null group) — read from the result's validity, never from
/// the undefined payload.
auto eval_aggregate_call_scalar(const ir::CallExpr& node, const Table& input,
                                const ScalarRegistry* scalars)
    -> std::expected<ScalarValue, std::string> {
    auto func = parse_aggregate_func(node.callee);
    if (!func.has_value()) {
        return std::unexpected("update + by: non-aggregate function '" + node.callee +
                               "' in aggregate-broadcast field expression");
    }
    if (node.callee == "count") {
        if (node.args.size() > 1) {
            return std::unexpected(
                "count() takes at most one argument: count() counts rows, count(col) counts "
                "non-null values");
        }
        if (node.args.empty()) {
            ir::AggSpec spec{
                .func = *func,
                .column = ir::ColumnRef{.name = ""},
                .alias = "__agg_broadcast",
            };
            auto agg = aggregate_whole_table(input, std::move(spec));
            if (!agg) {
                return std::unexpected(agg.error());
            }
            const auto* entry = agg->find_entry("__agg_broadcast");
            return scalar_from_column(*entry->column, 0);
        }
        // count(col) is the non-null count — the same rewrite lower.cpp applies
        // (sum of a 0/1 column), repeated here because `update + by` parses its
        // aggregates at run time rather than at lowering. The recursion lands in
        // the computed-argument branch below, which materialises the flag column.
        ir::Expr not_null;
        not_null.node = ir::IsNullExpr{.operand = node.args[0], .negated = true};
        ir::CallExpr cast;
        cast.callee = "Int64";
        cast.args.push_back(ir::make_expr_ptr(std::move(not_null)));
        ir::Expr cast_expr;
        cast_expr.node = std::move(cast);
        ir::CallExpr sum_call;
        sum_call.callee = "sum";
        sum_call.args.push_back(ir::make_expr_ptr(std::move(cast_expr)));
        return eval_aggregate_call_scalar(sum_call, input, scalars);
    }
    if (node.args.empty()) {
        return std::unexpected(node.callee + "(): expected column argument");
    }
    // ewma(col, alpha) / quantile(col, p) carry a literal numeric param.
    double param = 0.0;
    std::string separator;
    const bool has_param = node.callee == "ewma" || node.callee == "quantile";
    if (has_param) {
        if (node.args.size() != 2) {
            return std::unexpected(node.callee + "(): expected two arguments");
        }
        const auto* lit = std::get_if<ir::Literal>(&node.args[1]->node);
        if (lit == nullptr) {
            return std::unexpected(node.callee + "(): second argument must be a numeric literal");
        }
        if (const auto* dv = std::get_if<double>(&lit->value)) {
            param = *dv;
        } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
            param = static_cast<double>(*iv);
        } else {
            return std::unexpected(node.callee + "(): second argument must be a numeric literal");
        }
    } else if (*func == ir::AggFunc::JoinText) {
        auto text = join_text_separator(node);
        if (!text.has_value()) {
            return std::unexpected(text.error());
        }
        separator = std::move(*text);
    } else if (ir::agg_is_paired(*func)) {
        if (node.args.size() != 2) {
            return std::unexpected(node.callee + "() takes two arguments: " + node.callee +
                                   "(x, y)");
        }
    } else if (node.args.size() != 1) {
        return std::unexpected("aggregate functions take one argument");
    }
    // A bare column argument is aggregated directly; a computed one is
    // materialised as a temp column appended to a shallow copy of the input
    // (columns are shared_ptr-backed, so the copy is cheap).
    Table working;
    bool copied = false;
    const auto argument_column =
        [&](const ir::Expr& arg) -> std::expected<std::string, std::string> {
        if (const auto* col_ref = ir::as_column_ref(arg)) {
            return col_ref->name;
        }
        auto col_result = eval_value_vec(arg, input, scalars, RowRange::whole(input.rows()));
        if (!col_result) {
            return std::unexpected(col_result.error());
        }
        if (!copied) {
            working = input;
            copied = true;
        }
        std::string agg_col_name = "__agg_broadcast_arg";
        while (working.find(agg_col_name) != nullptr) {
            agg_col_name += '_';
        }
        ColumnValue materialised = std::visit(
            [](auto& d) -> ColumnValue {
                using D = std::decay_t<decltype(d)>;
                if constexpr (std::is_same_v<D, const ColumnValue*>) {
                    return *d;
                } else {
                    return std::move(d);
                }
            },
            col_result->data);
        // Carry the computed argument's validity — the null-aware aggregate
        // kernels must skip its null cells, not accumulate their payloads.
        if (const auto* v = col_result->get_validity()) {
            working.add_column(agg_col_name, std::move(materialised), *v);
        } else {
            working.add_column(agg_col_name, std::move(materialised));
        }
        return agg_col_name;
    };
    auto agg_col_name = argument_column(*node.args[0]);
    if (!agg_col_name) {
        return std::unexpected(agg_col_name.error());
    }
    std::string paired_name;
    if (ir::agg_is_paired(*func)) {
        auto paired = argument_column(*node.args[1]);
        if (!paired) {
            return std::unexpected(paired.error());
        }
        paired_name = std::move(*paired);
    }
    const Table* effective_input = copied ? &working : &input;
    ir::AggSpec spec{
        .func = *func,
        .column = ir::ColumnRef{.name = std::move(*agg_col_name)},
        .alias = "__agg_broadcast",
        .param = param,
        .paired = ir::ColumnRef{.name = std::move(paired_name)},
        .separator = std::move(separator),
    };
    auto agg = aggregate_whole_table(*effective_input, std::move(spec));
    if (!agg) {
        return std::unexpected(agg.error());
    }
    const auto* entry = agg->find_entry("__agg_broadcast");
    if (entry == nullptr || entry->column == nullptr || column_size(*entry->column) != 1) {
        return std::unexpected("update + by: internal error computing aggregate broadcast");
    }
    if (entry->validity.has_value() && !(*entry->validity)[0]) {
        // No valid observations in the group: a null of the aggregate's type.
        return ScalarValue{null_of_column(*entry->column)};
    }
    return scalar_from_column(*entry->column, 0);
}

/// Evaluate a compound aggregate expression to a single scalar. Each
/// aggregate sub-call is computed against the (per-group) `input`; other
/// nodes compose via the existing column-arithmetic helpers on 1-row
/// columns so int/double promotion matches the column path. Bare
/// ColumnRefs resolve only against `scalars` — a column reference outside
/// an aggregate would not collapse to a per-group scalar.
auto eval_aggregate_scalar(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars)
    -> std::expected<ScalarValue, std::string> {
    return std::visit(
        [&](const auto& node) -> std::expected<ScalarValue, std::string> {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::Literal>) {
                return scalar_from_literal(node);
            } else if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                if (scalars != nullptr) {
                    const auto it = scalars->find(node.name);
                    if (it != scalars->end()) {
                        return it->second;
                    }
                }
                if (node.lexical) {
                    return std::unexpected("update + by: '^" + node.name +
                                           "' does not resolve to a lexical binding");
                }
                return std::unexpected("update + by: non-aggregate column '" + node.name +
                                       "' in aggregate-broadcast field expression");
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr>) {
                if (auto error = duration_unit_error(
                        *node.left, *node.right, scalars,
                        [&](const std::string& name) { return input.find(name); })) {
                    return std::unexpected(std::move(*error));
                }
                auto lhs = eval_aggregate_scalar(*node.left, input, scalars);
                if (!lhs) {
                    return std::unexpected(lhs.error());
                }
                auto rhs = eval_aggregate_scalar(*node.right, input, scalars);
                if (!rhs) {
                    return std::unexpected(rhs.error());
                }
                // A null aggregate nulls the compound. Its type is what the
                // same column arithmetic yields, so a null operand stands in
                // as a one-row null column of its own type.
                const auto one_row = [](const ScalarValue& v) -> ColumnValue {
                    if (const auto* null = std::get_if<NullScalar>(&v)) {
                        return null_column(*null, 1).first;
                    }
                    return broadcast_scalar_column(v, 1);
                };
                auto result = arith_vec(node.op, one_row(*lhs), 0, one_row(*rhs), 0, 1);
                if (!result) {
                    return std::unexpected(result.error());
                }
                if (is_null_scalar(*lhs) || is_null_scalar(*rhs)) {
                    return ScalarValue{null_of_column(*result)};
                }
                return scalar_from_column(*result, 0);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                return eval_aggregate_call_scalar(node, input, scalars);
            } else {
                return std::unexpected(
                    "update + by: unsupported expression shape in aggregate-broadcast field");
            }
        },
        expr.node);
}

/// True iff `expr` has a column reference that is *not* enclosed in an
/// aggregate call. In an `update + by` field this distinguishes a per-row
/// result (`price - mean(price)` — `price` is bare) from one that collapses to
/// a single per-group scalar (`sum(p*w) / sum(w)` — every column sits inside an
/// aggregate). Aggregate arguments are deliberately skipped: a column inside
/// `mean(...)` is consumed by the reduction, not read row-wise.
auto expr_has_bare_column(const ir::Expr& expr) -> bool {
    return std::visit(
        [](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                return !node.lexical;  // `^name` is a scalar, not a column read
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                if (parse_aggregate_func(node.callee).has_value()) {
                    return false;  // columns inside an aggregate are not bare
                }
                return std::ranges::any_of(
                    node.args, [](const auto& arg) { return expr_has_bare_column(*arg); });
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                return expr_has_bare_column(*node.left) || expr_has_bare_column(*node.right);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return expr_has_bare_column(*node.left) ||
                       (node.right && expr_has_bare_column(*node.right));
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return expr_has_bare_column(*node.operand);
            } else {
                return false;
            }
        },
        expr.node);
}

/// Rewrite `expr` in place for the mixed per-row/aggregate case: each aggregate
/// sub-call is reduced over the per-group `group_input` to a scalar, broadcast
/// into a fresh column appended to `working`, and the call node is replaced by a
/// reference to that column. The rewritten expression then evaluates row-wise
/// via `eval_value_vec`, so `price - mean(price)` becomes `price - __agg_bcast_0`
/// with `__agg_bcast_0` a constant column holding the group mean.
auto fold_aggregates_to_columns(ir::Expr& expr, const Table& group_input, Table& working,
                                const ScalarRegistry* scalars, int& counter)
    -> std::expected<void, std::string> {
    return std::visit(
        [&](auto& node) -> std::expected<void, std::string> {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::CallExpr>) {
                if (parse_aggregate_func(node.callee).has_value()) {
                    auto scalar = eval_aggregate_call_scalar(node, group_input, scalars);
                    if (!scalar) {
                        return std::unexpected(scalar.error());
                    }
                    std::string name = "__agg_bcast_" + std::to_string(counter++);
                    while (working.find(name) != nullptr) {
                        name += '_';
                    }
                    if (const auto* null = std::get_if<NullScalar>(&*scalar)) {
                        // A null aggregate (all-null group) broadcasts as an
                        // all-invalid column of its type.
                        auto [column, validity] = null_column(*null, working.rows());
                        working.add_column(name, std::move(column), std::move(validity));
                    } else {
                        working.add_column(name, broadcast_scalar_column(*scalar, working.rows()));
                    }
                    expr.node = ir::ColumnRef{.name = std::move(name)};
                    return {};
                }
                for (auto& arg : node.args) {
                    if (auto r = fold_aggregates_to_columns(*arg, group_input, working, scalars,
                                                            counter);
                        !r) {
                        return r;
                    }
                }
                return {};
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                if (auto r = fold_aggregates_to_columns(*node.left, group_input, working, scalars,
                                                        counter);
                    !r) {
                    return r;
                }
                return fold_aggregates_to_columns(*node.right, group_input, working, scalars,
                                                  counter);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                if (auto r = fold_aggregates_to_columns(*node.left, group_input, working, scalars,
                                                        counter);
                    !r) {
                    return r;
                }
                if (node.right) {
                    return fold_aggregates_to_columns(*node.right, group_input, working, scalars,
                                                      counter);
                }
                return {};
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return fold_aggregates_to_columns(*node.operand, group_input, working, scalars,
                                                  counter);
            } else {
                return {};  // Literal, ColumnRef, RankExpr — left as-is
            }
        },
        expr.node);
}

auto broadcast_aggregate_column(const Table& input, const ir::FieldSpec& field,
                                const ScalarRegistry* scalars)
    -> std::expected<std::optional<BroadcastAggregateColumn>, std::string> {
    // Fast path: bare aggregate call (e.g. `mean(p)`). Preserves null
    // propagation from the aggregate-table machinery.
    if (const auto* call = std::get_if<ir::CallExpr>(&field.expr.node)) {
        auto spec = aggregate_call_to_spec(*call, field.alias);
        if (!spec) {
            return std::unexpected(spec.error());
        }
        if (spec->has_value()) {
            auto aggregated = aggregate_whole_table(input, std::move(**spec));
            if (!aggregated) {
                return std::unexpected(aggregated.error());
            }
            const auto* entry = aggregated->find_entry(field.alias);
            if (entry == nullptr || entry->column == nullptr || column_size(*entry->column) != 1) {
                return std::unexpected("grouped update aggregate produced invalid result: " +
                                       field.alias);
            }
            const auto scalar = scalar_from_column(*entry->column, 0);
            BroadcastAggregateColumn result{
                .column = broadcast_scalar_column(scalar, input.rows()),
                .validity = std::nullopt,
            };
            if (entry->validity.has_value() && !(*entry->validity)[0]) {
                result.validity = ValidityBitmap(input.rows(), false);
            }
            return std::optional<BroadcastAggregateColumn>{std::move(result)};
        }
    }
    // No aggregate at all: a pure per-row field, handled by `update_table`.
    if (!expr_contains_aggregate_call(field.expr)) {
        return std::optional<BroadcastAggregateColumn>{};
    }
    // Mixed path: the expression both reduces (an aggregate call) and reads a
    // column row-wise (e.g. `price - mean(price)`, the demean/z-score kernel).
    // Fold each aggregate into a per-group broadcast column, then evaluate the
    // rewritten expression row-wise so the result is a full per-group column.
    if (expr_has_bare_column(field.expr)) {
        Table working = input;            // shallow: columns are shared_ptr-backed
        ir::Expr rewritten = field.expr;  // deep copy (ExprPtr has value semantics)
        int counter = 0;
        if (auto folded = fold_aggregates_to_columns(rewritten, input, working, scalars, counter);
            !folded) {
            return std::unexpected(folded.error());
        }
        auto col = eval_value_vec(rewritten, working, scalars, RowRange::whole(input.rows()));
        if (!col) {
            return std::unexpected(col.error());
        }
        ColumnValue materialised = std::visit(
            [](auto& d) -> ColumnValue {
                using D = std::decay_t<decltype(d)>;
                if constexpr (std::is_same_v<D, const ColumnValue*>) {
                    return *d;
                } else {
                    return std::move(d);
                }
            },
            col->data);
        BroadcastAggregateColumn result{
            .column = std::move(materialised),
            .validity = std::nullopt,
        };
        if (const auto* v = col->get_validity()) {
            result.validity = *v;
        }
        return std::optional<BroadcastAggregateColumn>{std::move(result)};
    }
    // Compound scalar path: every column sits inside an aggregate (e.g.
    // `sum(p*w) / sum(w)`, or any aggregate-UDF body inlined to such a shape).
    // Evaluate to a single scalar, then broadcast over the group's rows.
    auto scalar = eval_aggregate_scalar(field.expr, input, scalars);
    if (!scalar) {
        return std::unexpected(scalar.error());
    }
    if (const auto* null = std::get_if<NullScalar>(&*scalar)) {
        // A null compound aggregate broadcasts as an all-invalid column of its type.
        auto [column, validity] = null_column(*null, input.rows());
        BroadcastAggregateColumn result{
            .column = std::move(column),
            .validity = std::move(validity),
        };
        return std::optional<BroadcastAggregateColumn>{std::move(result)};
    }
    BroadcastAggregateColumn result{
        .column = broadcast_scalar_column(*scalar, input.rows()),
        .validity = std::nullopt,
    };
    return std::optional<BroadcastAggregateColumn>{std::move(result)};
}

}  // namespace ibex::runtime
