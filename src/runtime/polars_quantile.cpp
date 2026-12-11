// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include "polars_quantile.hpp"

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "interpreter_internal.hpp"

namespace ibex::runtime {
namespace {

enum class Interpolation : std::uint8_t { Nearest, Lower, Higher, Linear, Midpoint, Equiprobable };

auto select_quantile(std::vector<std::int64_t>& values, double q, Interpolation method) -> double {
    const double position = static_cast<double>(values.size() - 1) * q;
    const double rank = method == Interpolation::Nearest  ? std::round(position)
                        : method == Interpolation::Higher ? std::ceil(position)
                                                          : std::floor(position);
    const auto selected = values.begin() + static_cast<std::ptrdiff_t>(rank);
    std::nth_element(values.begin(), selected, values.end());
    const auto lower = static_cast<double>(*selected);
    if (method != Interpolation::Linear || position == rank)
        return lower;
    const auto upper = static_cast<double>(*std::min_element(selected + 1, values.end()));
    // Polars converts the selected physical values to Float64 and rounds the
    // multiplication before adding the lower value (no fused multiply-add).
    const volatile double delta = (position - rank) * (upper - lower);
    return lower + delta;
}

/// Polars' total order on floats: NaN above every number (and equal to NaN).
auto nan_last_less(double a, double b) -> bool {
    return !std::isnan(a) && (std::isnan(b) || a < b);
}

/// Polars' quantile of `values` (no nulls; NaN sorts last and counts), with
/// every interpolation method Polars has. `values` is reordered.
auto select_numeric_quantile(std::vector<double>& values, double q, Interpolation method)
    -> double {
    const auto n = values.size();
    const auto element = [&](std::size_t index) {
        const auto at = values.begin() + static_cast<std::ptrdiff_t>(index);
        std::nth_element(values.begin(), at, values.end(), nan_last_less);
        return *at;
    };
    if (method == Interpolation::Equiprobable) {
        // The inverse empirical CDF: index ceil(n q) - 1, at least 0.
        const double index = std::ceil(static_cast<double>(n) * q) - 1.0;
        return element(index <= 0.0 ? 0 : std::min(static_cast<std::size_t>(index), n - 1));
    }
    const double position = static_cast<double>(n - 1) * q;
    const double rank = method == Interpolation::Nearest  ? std::round(position)
                        : method == Interpolation::Higher ? std::ceil(position)
                                                          : std::floor(position);
    const auto index = static_cast<std::size_t>(rank);
    const double lower = element(index);
    if ((method != Interpolation::Linear && method != Interpolation::Midpoint) ||
        position == rank) {
        return lower;
    }
    // The next value up: the least of the elements nth_element left above it.
    const double upper = *std::min_element(values.begin() + static_cast<std::ptrdiff_t>(index) + 1,
                                           values.end(), nan_last_less);
    if (method == Interpolation::Midpoint) {
        const volatile double sum = lower + upper;
        return sum / 2.0;
    }
    // Equal neighbours need no interpolation: for two equal infinities the
    // formula below would give NaN, where Polars returns the infinity.
    if (lower == upper) {
        return lower;
    }
    // As for temporal values: the multiplication is rounded before the add.
    const volatile double delta = (position - rank) * (upper - lower);
    return lower + delta;
}

}  // namespace

auto polars_numeric_quantile(const ir::CallExpr& call, const Table& input,
                             std::span<const std::size_t> rows,
                             std::span<const std::size_t> offsets)
    -> std::expected<ComputedColumn, std::string> {
    if (call.args.size() != 3)
        return std::unexpected("invalid numeric quantile arguments");
    const auto* ref = ir::as_column_ref(*call.args[0]);
    const auto* source = ref ? input.find_entry(ref->name) : nullptr;
    const auto literal = [&](std::size_t i) {
        return std::get_if<ir::Literal>(&call.args[i]->node);
    };
    const auto* q = literal(1) ? std::get_if<double>(&literal(1)->value) : nullptr;
    const auto* method = literal(2) ? std::get_if<std::int64_t>(&literal(2)->value) : nullptr;
    if (!source || !q || !std::isfinite(*q) || *q < 0 || *q > 1 || !method || *method < 0 ||
        *method > static_cast<std::int64_t>(Interpolation::Equiprobable))
        return std::unexpected("invalid numeric quantile parameters");
    const auto* doubles = std::get_if<Column<double>>(&*source->column);
    const auto* ints = std::get_if<Column<std::int64_t>>(&*source->column);
    if (!doubles && !ints)
        return std::unexpected("numeric quantile requires an Int64 or Float64 column");

    const auto n = input.rows();
    Column<double> out;
    out.resize_for_overwrite(n);
    auto* dest = out.data();
    std::optional<ValidityBitmap> validity;
    std::vector<double> values;
    const auto row = [&](std::size_t i) { return offsets.empty() ? i : rows[i]; };
    const auto groups = offsets.empty() ? 1 : offsets.size() - 1;
    for (std::size_t group = 0; group < groups; ++group) {
        const auto begin = offsets.empty() ? 0 : offsets[group];
        const auto end = offsets.empty() ? n : offsets[group + 1];
        values.clear();
        values.reserve(end - begin);
        for (auto i = begin; i < end; ++i) {
            const auto pos = row(i);
            if (!source->validity || (*source->validity)[pos])
                values.push_back(doubles ? (*doubles)[pos] : static_cast<double>((*ints)[pos]));
        }
        std::optional<double> result;
        if (!values.empty())
            result = select_numeric_quantile(values, *q, static_cast<Interpolation>(*method));
        for (auto i = begin; i < end; ++i) {
            const auto pos = row(i);
            dest[pos] = result.value_or(0.0);
            if (!result) {
                if (!validity)
                    validity.emplace(n, true);
                validity->set(pos, false);
            }
        }
    }
    return ComputedColumn{.column = std::move(out),
                          .validity = Nullness::fresh(std::move(validity))};
}

auto polars_temporal_quantile(const ir::CallExpr& call, const Table& input,
                              std::span<const std::size_t> rows,
                              std::span<const std::size_t> offsets)
    -> std::expected<ComputedColumn, std::string> {
    if (call.args.size() != 4)
        return std::unexpected("invalid temporal quantile arguments");
    const auto* ref = ir::as_column_ref(*call.args[0]);
    const auto* source = ref ? input.find_entry(ref->name) : nullptr;
    const auto literal = [&](std::size_t i) {
        return std::get_if<ir::Literal>(&call.args[i]->node);
    };
    const auto* q = literal(1) ? std::get_if<double>(&literal(1)->value) : nullptr;
    const auto* method = literal(2) ? std::get_if<std::int64_t>(&literal(2)->value) : nullptr;
    const auto* unit = literal(3) ? std::get_if<std::int64_t>(&literal(3)->value) : nullptr;
    if (!source || !q || !std::isfinite(*q) || *q < 0 || *q > 1 || !method || *method < 0 ||
        *method > 3 || !unit)
        return std::unexpected("invalid temporal quantile parameters");
    const auto* days = std::get_if<Column<Date>>(&*source->column);
    const auto* ticks = std::get_if<Column<std::int64_t>>(&*source->column);
    if ((!days && !ticks) || (*unit != 1 && *unit != 1000 && *unit != 1000000) ||
        (days && *unit != 1000))
        return std::unexpected("invalid temporal quantile column or time unit");

    const auto n = input.rows();
    Column<std::int64_t> out;
    out.resize_for_overwrite(n);
    auto* dest = out.data();
    std::optional<ValidityBitmap> validity;
    std::vector<std::int64_t> values;
    const auto row = [&](std::size_t i) { return offsets.empty() ? i : rows[i]; };
    const auto groups = offsets.empty() ? 1 : offsets.size() - 1;
    for (std::size_t group = 0; group < groups; ++group) {
        const auto begin = offsets.empty() ? 0 : offsets[group];
        const auto end = offsets.empty() ? n : offsets[group + 1];
        values.clear();
        values.reserve(end - begin);
        for (auto i = begin; i < end; ++i) {
            const auto pos = row(i);
            if (!source->validity || (*source->validity)[pos])
                values.push_back(days ? (*days)[pos].days : (*ticks)[pos] / *unit);
        }
        std::optional<std::int64_t> result;
        if (!values.empty()) {
            double value = select_quantile(values, *q, static_cast<Interpolation>(*method));
            // Date interpolation is in days and Polars returns Datetime(us).
            if (days)
                value *= 86'400'000'000.0;
            if (value >= -0x1p63 && value < 0x1p63) {
                const auto physical = static_cast<std::int64_t>(value);
                if (physical > std::numeric_limits<std::int64_t>::max() / *unit ||
                    physical < std::numeric_limits<std::int64_t>::min() / *unit)
                    return std::unexpected("temporal quantile outside the Int64 nanosecond range");
                result = physical * *unit;
            }
        }

        for (auto i = begin; i < end; ++i) {
            const auto pos = row(i);
            dest[pos] = result.value_or(0);
            if (!result) {
                if (!validity)
                    validity.emplace(n, true);
                validity->set(pos, false);
            }
        }
    }
    return ComputedColumn{.column = std::move(out),
                          .validity = Nullness::fresh(std::move(validity))};
}
}  // namespace ibex::runtime
