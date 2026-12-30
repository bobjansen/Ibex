// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// expr.cpp — expression evaluation: the row-wise scalar-builtin registry
// (single source of truth for infer + eval), type inference, per-field column
// evaluation (calls over columns), lag/lead/cum/fill/float-clean transforms,
// and the RNG/rep column generators.
// Split out of interpreter.cpp; shared declarations live in interpreter_internal.hpp.

#include <ibex/core/column.hpp>
#include <ibex/core/compiler.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/enums.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/like.hpp>
#include <ibex/runtime/morsel.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/regex.hpp>
#include <ibex/runtime/rng.hpp>
#include <ibex/runtime/safe_arith.hpp>
#include <ibex/runtime/table_format.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <expected>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <robin_hood.h>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#if defined(__AVX2__) || defined(__BMI2__)
#include <immintrin.h>
#endif

#include "calendar.hpp"
#include "decimal_ops.hpp"
#include "execution_scope.hpp"
#include "interpreter_internal.hpp"
#include "kernel_gather.hpp"
#include "kernel_update.hpp"
#include "list_functions.hpp"
#include "numeric_math.hpp"
#include "ordered_endpoints.hpp"
#include "polars_quantile.hpp"
#include "polars_rolling.hpp"
#include "row_reads.hpp"
#include "running.hpp"
#include "runtime_internal.hpp"
#include "text_functions.hpp"

namespace ibex::runtime {

namespace {

/// An `ExprType` as the language spells it, for messages.
auto user_type_name(ExprType type) -> std::string {
    switch (type) {
        case ExprType::Int:
            return "Int64";
        case ExprType::Double:
            return "Float64";
        case ExprType::Bool:
            return "Bool";
        case ExprType::String:
            return "String";
        case ExprType::Categorical:
            return "Categorical";
        case ExprType::Date:
            return "Date";
        case ExprType::Timestamp:
            return "Timestamp";
        case ExprType::Decimal:
            return "Decimal";
    }
    return "?";
}

}  // namespace

auto coalesce_type_error(ExprType first, ExprType other) -> std::string {
    return "coalesce: arguments must share one type, got " + user_type_name(first) + " and " +
           user_type_name(other) + " (an aggregate's `default =` must have its result type)";
}

namespace {

constexpr auto rng_func_returns_int(std::string_view name) -> bool;

}  // namespace

// ── Row-wise scalar builtins: one source of truth ───────────────────────────
//
// A pure row-wise scalar function is a function of its already-evaluated
// arguments — one value in each row maps to one value out. Both the
// type-inference pass (`infer_expr_type`, which picks the output column type)
// and the column evaluator (`eval_call_columns`, which applies the function to
// each row of its argument columns) dispatch these functions through this
// single table. Previously each pass had
// its own hand-maintained switch, so functions could drift out of sync — casts,
// ceil/floor/trunc, and round were usable at the REPL top level but missing
// from `update`/`select`. Registering once here keeps both passes in lockstep.
//
// Functions that need column-level context (fill_*, cum*, rolling_*, lag/lead,
// RNG, rep, externs) or that are not pure functions of their evaluated
// arguments (round's mode is a syntactic identifier; is_null is null-aware) are
// handled outside this table, in the call sites below.

// Parse an entire string as an Int64 / Float64. Leading and trailing ASCII
// whitespace is tolerated; anything else left over is a failure. Used by the
// String -> numeric casts (SPEC 3.1.1).
auto parse_string_as_int(std::string_view s) -> std::optional<std::int64_t> {
    while (!s.empty() && (std::isspace(static_cast<unsigned char>(s.front())) != 0)) {
        s.remove_prefix(1);
    }
    while (!s.empty() && (std::isspace(static_cast<unsigned char>(s.back())) != 0)) {
        s.remove_suffix(1);
    }
    if (s.empty()) {
        return std::nullopt;
    }
    std::int64_t out{};
    const auto* begin = s.data();
    if (!s.empty() && s.front() == '+') {
        begin += 1;  // std::from_chars rejects a leading '+'
    }
    const auto [ptr, ec] = std::from_chars(begin, s.data() + s.size(), out);
    if (ec != std::errc{} || ptr != s.data() + s.size()) {
        return std::nullopt;
    }
    return out;
}

auto parse_string_as_double(std::string_view s) -> std::optional<double> {
    const std::string owned(s);
    const char* begin = owned.c_str();
    char* end = nullptr;
    // Beyond the range of a double this gives an infinity, or the nearest value
    // to zero, as rounding does.
    const double value = std::strtod(begin, &end);
    if (end == begin) {
        return std::nullopt;
    }
    while (*end != '\0' && (std::isspace(static_cast<unsigned char>(*end)) != 0)) {
        ++end;
    }
    if (*end != '\0') {
        return std::nullopt;
    }
    return value;
}

auto expr_value_to_double(const ScalarValue& v) -> std::optional<double> {
    if (const auto* i = std::get_if<std::int64_t>(&v)) {
        return static_cast<double>(*i);
    }
    if (const auto* d = std::get_if<double>(&v)) {
        return *d;
    }
    if (const auto* dv = std::get_if<DecimalValue>(&v)) {
        return decimal::to_double(dv->units, dv->type.scale);
    }
    if (const auto* s = std::get_if<std::string>(&v)) {
        return parse_string_as_double(*s);
    }
    return std::nullopt;
}

// Render a scalar value as text for string interpolation (`__interp`). Mirrors
// the table/REPL display formatting (floats via format_float_mixed, dates/
// timestamps via their formatters) so an interpolated value reads the same as a
// printed one.
auto expr_value_to_string(const ScalarValue& v) -> std::string {
    if (const auto* s = std::get_if<std::string>(&v)) {
        return *s;
    }
    if (const auto* i = std::get_if<std::int64_t>(&v)) {
        return std::to_string(*i);
    }
    if (const auto* d = std::get_if<double>(&v)) {
        return format_float_mixed(*d);
    }
    if (const auto* b = std::get_if<bool>(&v)) {
        return *b ? "true" : "false";
    }
    if (const auto* dt = std::get_if<Date>(&v)) {
        return format_date(*dt);
    }
    if (const auto* ts = std::get_if<Timestamp>(&v)) {
        return format_timestamp(*ts);
    }
    if (const auto* dv = std::get_if<DecimalValue>(&v)) {
        return decimal::to_string(*dv);
    }
    return "null";  // Null — matches the table display of a missing cell
}

namespace {

/// The functions of `text_function` on one row; no argument is null.
auto eval_text_function(std::string_view name, const std::vector<ScalarValue>& args)
    -> std::expected<ScalarValue, std::string> {
    const auto failed = [&](const std::string& error) {
        return std::unexpected(error.starts_with("invalid RE2") ? error
                                                                : std::string(name) + ": " + error);
    };
    if (std::ranges::any_of(args, [](const auto& arg) { return is_null_scalar(arg); })) {
        // Only those that may give a null meet one.
        return ScalarValue{
            NullScalar{is_text_counter(name) ? ScalarKind::Int : ScalarKind::String}};
    }
    if (is_text_counter(name)) {
        const auto counter = text_counter(name, std::get<std::string>(args[1]));
        if (!counter) {
            return failed(counter.error());
        }
        const auto count = (*counter)(std::get<std::string>(args[0]));
        return count.has_value() ? ScalarValue{*count} : ScalarValue{NullScalar{ScalarKind::Int}};
    }
    if (is_number_format(name)) {
        const auto format =
            number_format(name, args.size() == 2 ? std::get<std::int64_t>(args[1]) : 0);
        if (!format) {
            return failed(format.error());
        }
        const auto* whole = std::get_if<std::int64_t>(args.data());
        std::string text;
        (*format)(whole != nullptr ? static_cast<double>(*whole) : std::get<double>(args[0]), text);
        return ScalarValue{std::move(text)};
    }
    const auto function = text_function(name, std::span{args}.subspan(1));
    if (!function) {
        return failed(function.error());
    }
    std::string scratch;
    const auto value = (*function)(std::get<std::string>(args[0]), scratch);
    return value.has_value() ? ScalarValue{std::string{*value}}
                             : ScalarValue{NullScalar{ScalarKind::String}};
}

/// What a function of `eval_text_function` takes and gives.
struct TextSignature {
    std::string_view name;
    std::vector<ExprType> takes;
    ExprType gives;
    /// Whether it gives a null for some texts.
    bool may_be_null = false;
};

auto text_signatures() -> const std::vector<TextSignature>& {
    static const std::vector<TextSignature> signatures{
        {.name = "to_title", .takes = {ExprType::String}, .gives = ExprType::String},
        {.name = "replace_chars",
         .takes = {ExprType::String, ExprType::String, ExprType::String},
         .gives = ExprType::String},
        {.name = "split_get",
         .takes = {ExprType::String, ExprType::String, ExprType::Int},
         .gives = ExprType::String,
         .may_be_null = true},
        {.name = "repeat", .takes = {ExprType::String, ExprType::Int}, .gives = ExprType::String},
        {.name = "regex_count",
         .takes = {ExprType::String, ExprType::String},
         .gives = ExprType::Int},
        {.name = "regex_find",
         .takes = {ExprType::String, ExprType::String},
         .gives = ExprType::Int,
         .may_be_null = true},
        {.name = "format_fixed",
         .takes = {ExprType::Double, ExprType::Int},
         .gives = ExprType::String},
        {.name = "__ibex_r_fixed",
         .takes = {ExprType::Double, ExprType::Int},
         .gives = ExprType::String},
        {.name = "__ibex_r_number", .takes = {ExprType::Double}, .gives = ExprType::String},
    };
    return signatures;
}

auto infer_text_signature(std::string_view fn, const std::vector<ExprType>& types)
    -> std::expected<ExprType, std::string> {
    const auto signature = std::ranges::find(text_signatures(), fn, &TextSignature::name);
    std::string expected;
    bool fits = true;
    for (std::size_t i = 0; i < types.size(); ++i) {
        const ExprType wanted = signature->takes[i];
        // An Int will do for a Double.
        fits = fits &&
               (types[i] == wanted || (wanted == ExprType::Double && types[i] == ExprType::Int));
        expected += expected.empty() ? "" : ", ";
        expected += wanted == ExprType::String ? "String"
                    : wanted == ExprType::Int  ? "Int"
                                               : "Float64";
    }
    if (!fits) {
        return std::unexpected(std::string(fn) + ": expected (" + expected + ")");
    }
    return signature->gives;
}

// Extract a calendar/clock field from a Date or Timestamp value.
auto eval_date_part(std::string_view name, const ScalarValue& v)
    -> std::expected<ScalarValue, std::string> {
    using namespace std::chrono;
    const bool date_ok = (name == "year" || name == "month" || name == "day");
    if (const auto* dv = std::get_if<Date>(&v)) {
        if (!date_ok) {
            return std::unexpected(std::string(name) + ": argument must be Timestamp");
        }
        const year_month_day ymd{sys_days{days{dv->days}}};
        if (name == "year") {
            return ScalarValue{static_cast<std::int64_t>(static_cast<int>(ymd.year()))};
        }
        if (name == "month") {
            return ScalarValue{static_cast<std::int64_t>(static_cast<unsigned>(ymd.month()))};
        }
        return ScalarValue{static_cast<std::int64_t>(static_cast<unsigned>(ymd.day()))};
    }
    if (const auto* tv = std::get_if<Timestamp>(&v)) {
        const sys_time<nanoseconds> tp{nanoseconds{tv->nanos}};
        const auto day_pt = floor<days>(tp);
        const year_month_day ymd{day_pt};
        const hh_mm_ss<nanoseconds> hms{tp - day_pt};
        if (name == "year") {
            return ScalarValue{static_cast<std::int64_t>(static_cast<int>(ymd.year()))};
        }
        if (name == "month") {
            return ScalarValue{static_cast<std::int64_t>(static_cast<unsigned>(ymd.month()))};
        }
        if (name == "day") {
            return ScalarValue{static_cast<std::int64_t>(static_cast<unsigned>(ymd.day()))};
        }
        if (name == "hour") {
            return ScalarValue{static_cast<std::int64_t>(hms.hours().count())};
        }
        if (name == "minute") {
            return ScalarValue{static_cast<std::int64_t>(hms.minutes().count())};
        }
        return ScalarValue{static_cast<std::int64_t>(hms.seconds().count())};
    }
    return std::unexpected(std::string(name) + ": argument must be Date or Timestamp");
}

// ── Scalar whole-column kernels ──────────────────────────────────────────────
// Fast paths for the three null-handling scalars, resolved from the one-byte
// ScalarKernel id on their registry entries (see scalar_kernel_fn). Each must
// agree with its entry's per-row eval — the eval is the semantic reference.

auto fill_null_kernel(const ir::CallExpr& call, const Table& input, std::size_t /*rows*/,
                      const ColumnEvalCtx& /*ctx*/) -> std::expected<ComputedColumn, std::string> {
    auto res = eval_fill_null(call, input);
    if (!res) {
        return std::unexpected(res.error());
    }
    return ComputedColumn{.column = std::move(res->column),
                          .validity = Nullness::fresh(std::move(res->validity))};
}

auto float_clean_kernel(const ir::CallExpr& call, const Table& input, std::size_t /*rows*/,
                        const ColumnEvalCtx& /*ctx*/)
    -> std::expected<ComputedColumn, std::string> {
    auto res = eval_float_clean(
        call, input,
        call.callee == "null_if_nan" ? FloatCleanMode::NullIfNan : FloatCleanMode::NullIfNotFinite);
    if (!res) {
        return std::unexpected(res.error());
    }
    return ComputedColumn{.column = std::move(res->column),
                          .validity = Nullness::fresh(std::move(res->validity))};
}

auto coalesce_kernel(const ir::CallExpr& call, const Table& input, std::size_t rows,
                     const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string> {
    return eval_coalesce_column(call, input, ctx.scalars, RowRange::whole(rows));
}

// One `like` argument in kernel shape: a String literal / lexical String scalar,
// a dense String column, or a Categorical column. The string_view borrows the
// literal or the registry entry, both of which outlive the call.
struct LikeArg {
    const Column<std::string>* dense = nullptr;
    const Column<Categorical>* categorical = nullptr;
    const ValidityBitmap* validity = nullptr;
    std::string_view scalar;  // meaningful only when neither column is set
};

/// The arguments common to the two zone casts, already validated and resolved.
struct ZoneCallArgs {
    const std::string* zone_text = nullptr;  // borrowed from the literal in `call`
    const ColumnEntry* entry = nullptr;
    const Column<Timestamp>* stamps = nullptr;
    const Column<Date>* dates = nullptr;  // set instead of `stamps` for a Date column
};

/// Both zone casts take the same shape -- `f(timestamp_column, "Zone")` -- and
/// differ only in what they do once the pieces are in hand, so the checking and
/// the error wording live here once, parameterised by the caller's name and by
/// whether it takes a Date column as well.
auto resolve_zone_call(std::string_view fn, const ir::CallExpr& call, const Table& input,
                       bool takes_dates) -> std::expected<ZoneCallArgs, std::string> {
    const std::string prefix(fn);
    if (call.args.size() != 2) {
        return std::unexpected(prefix + ": expected 2 arguments (column, zone)");
    }
    const auto* lit = std::get_if<ir::Literal>(&call.args[1]->node);
    const auto* zone_text = lit != nullptr ? std::get_if<std::string>(&lit->value) : nullptr;
    if (zone_text == nullptr) {
        return std::unexpected(prefix + ": the zone must be a String literal");
    }

    if (!is_known_zone(*zone_text)) {
        return std::unexpected(prefix + ": unknown time zone '" + *zone_text + "'");
    }

    const auto* col_ref = ir::as_column_ref(*call.args[0]);
    if (col_ref == nullptr) {
        return std::unexpected(prefix + ": first argument must be a column name");
    }
    const auto* entry = input.find_entry(col_ref->name);
    if (entry == nullptr) {
        return std::unexpected(prefix + ": unknown column '" + col_ref->name + "'");
    }
    const auto* stamps = std::get_if<Column<Timestamp>>(entry->column.get());
    const auto* dates = takes_dates ? std::get_if<Column<Date>>(entry->column.get()) : nullptr;
    if (stamps == nullptr && dates == nullptr) {
        return std::unexpected(prefix + ": '" + col_ref->name + "' is not a Timestamp " +
                               (takes_dates ? "or Date column" : "column"));
    }
    return ZoneCallArgs{.zone_text = zone_text, .entry = entry, .stamps = stamps, .dates = dates};
}

/// `in_timezone(ts, "Zone")` -- tag a Timestamp column with `Zone`, leaving every
/// instant exactly as it was.
///
/// The sibling of `with_timezone`, and the two are worth keeping straight because
/// they are opposites:
///
///   * `with_timezone` says the VALUES are wrong -- they are wall clocks that
///     were mistaken for instants -- and shifts them.
///   * `in_timezone` says the values are already right and only the RENDERING
///     was missing, so it changes nothing but the label.
///
/// The label is not merely cosmetic: `resample` cuts on local boundaries once a
/// zone is present, so relabelling a correct UTC column moves its day boundaries
/// onto the zone's calendar without moving any of its data.
auto eval_in_timezone(const ir::CallExpr& call, const Table& input)
    -> std::expected<ComputedColumn, std::string> {
    auto args = resolve_zone_call("in_timezone", call, input, /*takes_dates=*/false);
    if (!args) {
        return std::unexpected(args.error());
    }
    Column<Timestamp> out = *args->stamps;
    out.set_meta(ColumnMeta{.zone = intern_zone(*args->zone_text), .decimal = std::nullopt});
    return ComputedColumn{.column = ColumnValue{std::move(out)}, .validity = args->entry->validity};
}

/// `with_timezone(x, "Zone")` -- the instants a column's values denote in
/// `Zone`, tagged with the zone.
///
/// A Timestamp column's values are read as wall clocks. This is the cast for
/// "these timestamps were never UTC". Ibex stores an instant (SPEC 2.4), so a
/// column loaded from a source that recorded local wall clocks holds the right
/// NUMBERS interpreted the wrong way; this shifts them by the zone's offset AT
/// THAT LOCAL TIME, which is what makes it correct across a DST boundary where a
/// fixed offset is not.
///
/// The two irregular local times are handled rather than rejected wholesale:
///   * Ambiguous (the hour repeated when clocks go back) resolves to the
///     earlier instant, which is the conventional reading of a bare wall clock.
///   * Nonexistent (the hour skipped when clocks go forward) yields NULL. That
///     wall clock never happened, so there is no instant to name -- and failing
///     the whole query over one bad row would be worse than saying so per row.
///
/// A Date names a day, not a wall clock, and becomes the day's first instant. So
/// a day whose midnight was skipped starts at the transition, and only a day the
/// zone skipped whole is NULL.
auto eval_with_timezone(const ir::CallExpr& call, const Table& input)
    -> std::expected<ComputedColumn, std::string> {
    auto args = resolve_zone_call("with_timezone", call, input, /*takes_dates=*/true);
    if (!args) {
        return std::unexpected(args.error());
    }
    // A poisoned row is null here too, and stays so.
    Nullness validity = args->entry->validity;
    const std::size_t rows = column_size(*args->entry->column);
    Column<Timestamp> out;
    out.reserve(rows);
    const auto append = [&](std::size_t row, std::optional<std::int64_t> instant) {
        if (!instant.has_value()) {
            if (!validity.has_value()) {
                validity.emplace(rows, true);
            }
            validity->set(row, false);
        }
        out.push_back(Timestamp{instant.value_or(0)});
    };

    const ZoneId zone = intern_zone(*args->zone_text);
    WallClock clock(zone);
    if (args->stamps != nullptr) {
        for (std::size_t row = 0; row < rows; ++row) {
            append(row, clock.instant((*args->stamps)[row].nanos));
        }
    } else {
        // Leaves room for the offset at both ends of what a Timestamp holds.
        constexpr std::int64_t kNanosPerDay = 86'400'000'000'000;
        constexpr std::int64_t kMaxDays =
            (std::numeric_limits<std::int64_t>::max() / kNanosPerDay) - 2;
        for (std::size_t row = 0; row < rows; ++row) {
            if (is_null(*args->entry, row)) {
                out.push_back(Timestamp{0});
                continue;
            }
            const std::int64_t days = (*args->dates)[row].days;
            if (days > kMaxDays || days < -kMaxDays) {
                return std::unexpected(
                    "with_timezone: a date is outside the range of a Timestamp (1677 to 2262)");
            }
            append(row, clock.day_start(days * kNanosPerDay));
        }
    }
    out.set_meta(ColumnMeta{.zone = zone, .decimal = std::nullopt});

    return ComputedColumn{.column = ColumnValue{std::move(out)}, .validity = std::move(validity)};
}

auto resolve_like_arg(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars)
    -> std::expected<LikeArg, std::string> {
    if (const auto* lit = std::get_if<ir::Literal>(&expr.node)) {
        const auto* text = std::get_if<std::string>(&lit->value);
        if (text == nullptr) {
            return std::unexpected("arguments must be String");
        }
        return LikeArg{.scalar = *text};
    }
    const auto* ref = std::get_if<ir::ColumnRef>(&expr.node);
    if (ref == nullptr) {
        return std::unexpected("arguments must be columns, string literals, or scalars");
    }
    if (const auto* entry = ref->lexical ? nullptr : input.find_entry(ref->name);
        entry != nullptr) {
        LikeArg arg;
        arg.validity = entry->validity.has_value() ? &*entry->validity : nullptr;
        if (const auto* dense = std::get_if<Column<std::string>>(entry->column.get())) {
            arg.dense = dense;
            return arg;
        }
        if (const auto* cat = std::get_if<Column<Categorical>>(entry->column.get())) {
            arg.categorical = cat;
            return arg;
        }
        return std::unexpected("column '" + ref->name + "' is not a String column");
    }
    if (scalars != nullptr) {
        if (const auto it = scalars->find(ref->name); it != scalars->end()) {
            const auto* text = std::get_if<std::string>(&it->second);
            if (text == nullptr) {
                return std::unexpected("arguments must be String");
            }
            return LikeArg{.scalar = *text};
        }
    }
    if (ref->lexical) {
        return std::unexpected("'^" + ref->name + "' does not resolve to a lexical binding");
    }
    return std::unexpected("unknown column '" + ref->name + "'");
}

// like(value, pattern) over whole columns: compile the pattern once, then scan.
// The per-row registry eval is the semantic reference; this only avoids
// re-compiling the pattern and copying every value into an ScalarValue.
auto like_kernel(const ir::CallExpr& call, const Table& input, std::size_t rows,
                 const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string> {
    if (call.args.size() != 2) {
        return std::unexpected(call.callee + ": expected 2 arguments (value, pattern)");
    }
    auto value = resolve_like_arg(*call.args[0], input, ctx.scalars);
    if (!value) {
        return std::unexpected(call.callee + ": " + value.error());
    }
    auto pattern = resolve_like_arg(*call.args[1], input, ctx.scalars);
    if (!pattern) {
        return std::unexpected(call.callee + ": " + pattern.error());
    }

    const auto evaluate = [&](auto compile,
                              auto match) -> std::expected<ComputedColumn, std::string> {
        Column<bool> out;
        out.resize(rows);
        const bool scalar_pattern = pattern->dense == nullptr && pattern->categorical == nullptr;

        if (scalar_pattern) {
            auto compiled = compile(pattern->scalar);
            if (!compiled) {
                return std::unexpected(compiled.error());
            }
            if (value->categorical != nullptr) {
                // The dictionary is the work: match each distinct value once, then
                // map the answer through the codes.
                const auto& dict = value->categorical->dictionary();
                std::vector<bool> dict_match(dict.size(), false);
                for (std::size_t d = 0; d < dict.size(); ++d) {
                    dict_match[d] = match(*compiled, dict[d]);
                }
                const auto* codes = value->categorical->codes_data();
                for (std::size_t i = 0; i < rows; ++i) {
                    out.set(i, dict_match[static_cast<std::size_t>(codes[i])]);
                }
            } else if (value->dense != nullptr) {
                for (std::size_t i = 0; i < rows; ++i) {
                    out.set(i, match(*compiled, (*value->dense)[i]));
                }
            } else {
                const bool matched = match(*compiled, value->scalar);
                out.assign(rows, matched);
            }
        } else {
            // Pattern column: compile per row, caching the last one — dynamic
            // patterns in practice repeat (a joined-in pattern column, a grouped
            // key), and a cache miss only costs the compile it would have done.
            const auto value_at = [&value](std::size_t i) -> std::string_view {
                if (value->dense != nullptr) {
                    return (*value->dense)[i];
                }
                if (value->categorical != nullptr) {
                    return (*value->categorical)[i];
                }
                return value->scalar;
            };
            std::string_view cached_text;
            typename decltype(compile(std::string_view{}))::value_type cached{};
            bool have_cached = false;
            for (std::size_t i = 0; i < rows; ++i) {
                const std::string_view pattern_text =
                    pattern->dense != nullptr ? (*pattern->dense)[i] : (*pattern->categorical)[i];
                if ((pattern->validity && !(*pattern->validity)[i]) ||
                    (value->validity && !(*value->validity)[i])) {
                    continue;
                }
                if (!have_cached || pattern_text != cached_text) {
                    auto compiled = compile(pattern_text);
                    if (!compiled) {
                        return std::unexpected(compiled.error());
                    }
                    cached = std::move(*compiled);
                    cached_text = pattern_text;
                    have_cached = true;
                }
                out.set(i, match(cached, value_at(i)));
            }
        }

        return ComputedColumn{.column = ColumnValue{std::move(out)},
                              .validity = Nullness::fresh(
                                  merge_validity(value->validity, 0, pattern->validity, 0, rows))};
    };
    if (call.callee == "regex_contains" &&
        (pattern->dense || pattern->categorical || !is_fragment_regex(pattern->scalar))) {
        return evaluate(compile_regex, regex_matches);
    }
    const auto compile = [&](std::string_view pat) {
        return compile_string_pattern(call.callee, pat);
    };
    return evaluate(compile, like_match);
}

// Int64/Int32/Int and Float64/Float32 over a bare column, literal, or lexical
// scalar. The per-row eval boxes every cell into an ScalarValue and re-runs the
// registry dispatch per row; the cast is an identity or widening loop. This is
// the path `count(col)` takes — it lowers to `sum(Int64(col is not null))`,
// whose bool column lands here after the boolean arm is materialized.
// Semantics mirror the per-row eval exactly: Bool -> 0/1 for Int, non-integer
// Float -> Int errors, null cells propagate untouched (their payload is never
// read, so a garbage NaN in a null slot cannot fail the integrality check).
// Broadcast a scalar cast result into a full column. A null (NullScalar) scalar
// becomes an all-null column of the cast's target type -- `Int64(null)` is null,
// not an error.
auto broadcast_cast_result(const ScalarValue& value, bool to_int, std::size_t rows)
    -> ComputedColumn {
    if (is_null_scalar(value)) {
        ValidityBitmap none(rows, false);
        if (to_int) {
            Column<std::int64_t> col;
            col.resize(rows, 0);
            return ComputedColumn{.column = ColumnValue{std::move(col)},
                                  .validity = Nullness::fresh(std::move(none))};
        }
        Column<double> col;
        col.resize(rows, 0.0);
        return ComputedColumn{.column = ColumnValue{std::move(col)},
                              .validity = Nullness::fresh(std::move(none))};
    }
    return ComputedColumn{.column = broadcast_scalar_column(value, rows), .validity = std::nullopt};
}

auto numeric_cast_kernel(const ir::CallExpr& call, const Table& input, std::size_t rows,
                         const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string> {
    if (call.args.size() != 1) {
        return std::unexpected(call.callee + "(): expected one argument");
    }
    const bool to_int = call.callee.front() == 'I';  // Int64/Int32/Int vs Float64/Float32

    const ir::Expr& arg = *call.args[0];
    const ColumnEntry* entry = nullptr;
    if (const auto* ref = std::get_if<ir::ColumnRef>(&arg.node)) {
        entry = ref->lexical ? nullptr : input.find_entry(ref->name);
        if (entry == nullptr) {
            // A lexical scalar: convert once through the per-row eval (the
            // semantic reference), then broadcast.
            if (ctx.scalars != nullptr) {
                if (const auto it = ctx.scalars->find(ref->name); it != ctx.scalars->end()) {
                    // The raw eval skips the registry's null propagation, so a
                    // null binding is handled here: a cast of null is null.
                    if (is_null_scalar(it->second)) {
                        return broadcast_cast_result(it->second, to_int, rows);
                    }
                    const auto& eval = std::get<ScalarExec>(find_builtin(call.callee)->exec).eval;
                    auto value = eval(call.callee, {it->second});
                    if (!value) {
                        return std::unexpected(value.error());
                    }
                    // A null result is a null of the cast's type.
                    return broadcast_cast_result(
                        is_null_scalar(*value)
                            ? ScalarValue{NullScalar{to_int ? ScalarKind::Int : ScalarKind::Double}}
                            : *value,
                        to_int, rows);
                }
            }
            return std::unexpected(call.callee + "(): unknown column '" + ref->name + "'");
        }
    } else {
        // Literal argument: convert once, broadcast. As above, a null one (a
        // bound scalar, or `Bool(NULL)`) never reaches the raw eval.
        const auto& lit = std::get<ir::Literal>(arg.node);
        if (std::holds_alternative<NullScalar>(lit.value)) {
            return broadcast_cast_result(scalar_from_literal(lit), to_int, rows);
        }
        const auto& eval = std::get<ScalarExec>(find_builtin(call.callee)->exec).eval;
        auto value = eval(call.callee, {scalar_from_literal(lit)});
        if (!value) {
            return std::unexpected(value.error());
        }
        return broadcast_cast_result(
            is_null_scalar(*value)
                ? ScalarValue{NullScalar{to_int ? ScalarKind::Int : ScalarKind::Double}}
                : *value,
            to_int, rows);
    }

    const ValidityBitmap* validity = entry->validity.has_value() ? &*entry->validity : nullptr;
    std::optional<ValidityBitmap> out_validity;
    if (validity != nullptr) {
        out_validity = *validity;
    }
    const ColumnValue& col = *entry->column;

    if (to_int) {
        if (const auto* ints = std::get_if<Column<std::int64_t>>(&col)) {
            return ComputedColumn{.column = *ints,
                                  .validity = Nullness::fresh(std::move(out_validity))};
        }
        if (const auto* bools = std::get_if<Column<bool>>(&col)) {
            Column<std::int64_t> out;
            out.resize(rows);
            auto* op = out.data();
            // A word of source bits per 64 rows: `operator[]` per row
            // re-tests for an external buffer and keeps this scalar.
            const kernel::BoolView view{*bools};
            for (std::size_t base = 0; base < rows; base += 64) {
                const std::uint64_t word = view.source_word(base);
                const std::size_t len = std::min<std::size_t>(64, rows - base);
                for (std::size_t b = 0; b < len; ++b) {
                    op[base + b] = static_cast<std::int64_t>((word >> b) & 1U);
                }
            }
            return ComputedColumn{.column = ColumnValue{std::move(out)},
                                  .validity = Nullness::fresh(std::move(out_validity))};
        }
        if (const auto* dbls = std::get_if<Column<double>>(&col)) {
            Column<std::int64_t> out;
            out.resize(rows);
            auto* op = out.data();
            const auto* dp = dbls->data();
            for (std::size_t i = 0; i < rows; ++i) {
                if (validity != nullptr && !(*validity)[i]) {
                    op[i] = 0;  // null propagates via the bitmap; payload unread
                    continue;
                }
                if (dp[i] != std::trunc(dp[i])) {
                    return std::unexpected(call.callee +
                                           "(): cannot cast non-integer Float to Int (use "
                                           "floor(), ceil(), or round())");
                }
                op[i] = static_cast<std::int64_t>(dp[i]);
            }
            return ComputedColumn{.column = ColumnValue{std::move(out)},
                                  .validity = Nullness::fresh(std::move(out_validity))};
        }
        if (const auto* strs = std::get_if<Column<std::string>>(&col)) {
            Column<std::int64_t> out;
            out.resize(rows);
            auto* op = out.data();
            for (std::size_t i = 0; i < rows; ++i) {
                if (validity != nullptr && !(*validity)[i]) {
                    op[i] = 0;
                    continue;
                }
                auto parsed = parse_string_as_int((*strs)[i]);
                if (!parsed) {
                    return std::unexpected(call.callee + "(): cannot parse '" +
                                           std::string((*strs)[i]) + "' as an integer");
                }
                op[i] = *parsed;
            }
            return ComputedColumn{.column = ColumnValue{std::move(out)},
                                  .validity = Nullness::fresh(std::move(out_validity))};
        }
        if (const auto* decs = std::get_if<Column<Decimal>>(&col)) {
            const int scale = decimal_type_of(*decs).scale;
            Column<std::int64_t> out;
            out.resize(rows);
            auto* op = out.data();
            for (std::size_t i = 0; i < rows; ++i) {
                if (validity != nullptr && !(*validity)[i]) {
                    op[i] = 0;
                    continue;
                }
                auto whole = decimal::to_int64((*decs)[i].units, scale);
                if (!whole) {
                    return std::unexpected(call.callee + "(): " + whole.error() +
                                           " (use Decimal(x, p, 0) to round first)");
                }
                op[i] = *whole;
            }
            return ComputedColumn{.column = ColumnValue{std::move(out)},
                                  .validity = Nullness::fresh(std::move(out_validity))};
        }
        return std::unexpected(call.callee + "(): cannot cast non-numeric to Int");
    }

    if (const auto* decs = std::get_if<Column<Decimal>>(&col)) {
        const int scale = decimal_type_of(*decs).scale;
        Column<double> out;
        out.resize(rows);
        auto* op = out.data();
        for (std::size_t i = 0; i < rows; ++i) {
            op[i] = decimal::to_double((*decs)[i].units, scale);
        }
        return ComputedColumn{.column = ColumnValue{std::move(out)},
                              .validity = Nullness::fresh(std::move(out_validity))};
    }
    if (const auto* dbls = std::get_if<Column<double>>(&col)) {
        return ComputedColumn{.column = *dbls,
                              .validity = Nullness::fresh(std::move(out_validity))};
    }
    if (const auto* ints = std::get_if<Column<std::int64_t>>(&col)) {
        Column<double> out;
        out.resize(rows);
        auto* op = out.data();
        // One width test, not IntegerView's per element: a vectorized loop.
        with_physical_values(*ints, [&](const auto* ip) {
            for (std::size_t i = 0; i < rows; ++i) {
                op[i] = static_cast<double>(ip[i]);
            }
        });
        return ComputedColumn{.column = ColumnValue{std::move(out)},
                              .validity = Nullness::fresh(std::move(out_validity))};
    }
    if (const auto* strs = std::get_if<Column<std::string>>(&col)) {
        Column<double> out;
        out.resize(rows);
        auto* op = out.data();
        for (std::size_t i = 0; i < rows; ++i) {
            if (validity != nullptr && !(*validity)[i]) {
                op[i] = 0.0;
                continue;
            }
            auto parsed = parse_string_as_double((*strs)[i]);
            if (!parsed) {
                return std::unexpected(call.callee + "(): cannot parse '" +
                                       std::string((*strs)[i]) + "' as a number");
            }
            op[i] = *parsed;
        }
        return ComputedColumn{.column = ColumnValue{std::move(out)},
                              .validity = Nullness::fresh(std::move(out_validity))};
    }
    return std::unexpected(call.callee + "(): cannot cast non-numeric to Float");
}

auto string_length_kernel(const ir::CallExpr& call, const Table& input, std::size_t rows,
                          const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string>;

/// `floordiv(a, b)` / `floormod(a, b)` over Int64 columns: one pass, one
/// division per row (see safe_ifloordiv). A row null in either argument is
/// null, and so is a row whose divisor is 0, as for `%` (SPEC.md §3, Arithmetic Type Rules).
auto floor_divmod_kernel(const ir::CallExpr& call, const Table& input, std::size_t rows,
                         const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string> {
    if (call.args.size() != 2) {
        return std::unexpected(call.callee + "(): expected two arguments");
    }
    const bool divide = call.callee == "floordiv";
    auto lhs =
        eval_value_vec(*call.args[0], PredicateInput(input), ctx.scalars, RowRange::whole(rows));
    if (!lhs) {
        return std::unexpected(lhs.error());
    }
    auto rhs =
        eval_value_vec(*call.args[1], PredicateInput(input), ctx.scalars, RowRange::whole(rows));
    if (!rhs) {
        return std::unexpected(rhs.error());
    }
    const auto* a = std::get_if<Column<std::int64_t>>(&deref_col(*lhs));
    const auto* b = std::get_if<Column<std::int64_t>>(&deref_col(*rhs));
    if (a == nullptr || b == nullptr) {
        return std::unexpected(call.callee + "(): arguments must be Int64");
    }
    // Integer views, so compact Int32 storage is read in place.
    const IntegerView av = a->integer_view();
    const IntegerView bv = b->integer_view();
    const std::size_t a_off = lhs->offset;
    const std::size_t b_off = rhs->offset;
    Column<std::int64_t> out;
    out.resize_for_overwrite(rows);
    std::int64_t* dest = out.data();
    // A zero divisor's row is null. Integer division does not vectorize, so
    // noting a zero in the same loop costs next to nothing; the rows are
    // found again only when there is one.
    std::uint8_t zero_divisor = 0;
    if (divide) {
        for (std::size_t i = 0; i < rows; ++i) {
            const std::int64_t divisor = bv[b_off + i];
            zero_divisor |= static_cast<std::uint8_t>(divisor == 0);
            dest[i] = safe_ifloordiv(av[a_off + i], divisor);
        }
    } else {
        for (std::size_t i = 0; i < rows; ++i) {
            const std::int64_t divisor = bv[b_off + i];
            zero_divisor |= static_cast<std::uint8_t>(divisor == 0);
            dest[i] = safe_ifloormod(av[a_off + i], divisor);
        }
    }
    std::optional<ValidityBitmap> validity;
    for (const ColResult* operand : {&*lhs, &*rhs}) {
        if (const ValidityBitmap* valid = operand->get_validity()) {
            validity =
                merge_validity(validity ? &*validity : nullptr, 0, valid, operand->offset, rows);
        }
    }
    if (zero_divisor != 0) {
        if (auto nonzero = nonzero_rows(*b, b_off, rows)) {
            validity = merge_validity(validity ? &*validity : nullptr, 0, &*nonzero, 0, rows);
        }
    }
    return ComputedColumn{.column = ColumnValue{std::move(out)},
                          .validity = Nullness::fresh(std::move(validity))};
}

}  // namespace

auto scalar_kernel_fn(ScalarKernel kernel) -> ColumnEvalFn {
    switch (kernel) {
        case ScalarKernel::None:
            return nullptr;
        case ScalarKernel::FillNull:
            return &fill_null_kernel;
        case ScalarKernel::FloatClean:
            return &float_clean_kernel;
        case ScalarKernel::Coalesce:
            return &coalesce_kernel;
        case ScalarKernel::Like:
            return &like_kernel;
        case ScalarKernel::StringLength:
            return &string_length_kernel;
        case ScalarKernel::NumericCast:
            return &numeric_cast_kernel;
        case ScalarKernel::FloorDivMod:
            return &floor_divmod_kernel;
    }
    return nullptr;  // unreachable; MSVC C4715
}

namespace {

[[noreturn]] auto builtin_invariant(std::string_view name, std::string_view detail) -> void {
    invariant_violation("builtins(): invalid entry for '" + std::string(name) +
                        "': " + std::string(detail));
}

auto validate_builtin(std::string_view name, const BuiltinFn& fn) -> void {
    if (fn.min_args < 0 || fn.max_args < -1 || (fn.max_args >= 0 && fn.max_args < fn.min_args)) {
        builtin_invariant(name, "invalid arity range");
    }
    if (fn.infer == nullptr) {
        builtin_invariant(name, "missing type-inference function");
    }

    if (const auto* scalar = std::get_if<ScalarExec>(&fn.exec)) {
        if (scalar->eval == nullptr) {
            builtin_invariant(name, "ScalarExec is missing its row evaluator");
        }
        if (fn.scalar_kernel != ScalarKernel::None &&
            scalar_kernel_fn(fn.scalar_kernel) == nullptr) {
            builtin_invariant(name, "scalar kernel id has no evaluator");
        }
        return;
    }

    if (fn.null_policy != NullPolicy::Propagate) {
        builtin_invariant(name, "non-scalar entry has a scalar null policy");
    }
    if (fn.scalar_kernel != ScalarKernel::None) {
        builtin_invariant(name, "non-scalar entry has a scalar kernel id");
    }
    if (const auto* transform = std::get_if<TransformExec>(&fn.exec);
        transform != nullptr && transform->column_eval == nullptr) {
        builtin_invariant(name, "TransformExec is missing its column evaluator");
    }
    if (const auto* generator = std::get_if<GeneratorExec>(&fn.exec);
        generator != nullptr && generator->column_eval == nullptr) {
        builtin_invariant(name, "GeneratorExec is missing its column evaluator");
    }
    if (const auto* aggregate = std::get_if<AggregateExec>(&fn.exec);
        aggregate != nullptr && static_cast<std::uint8_t>(aggregate->func) >
                                    static_cast<std::uint8_t>(ir::AggFunc::JoinText)) {
        builtin_invariant(name, "AggregateExec has an invalid aggregate function id");
    }
}

/// Byte offset where each UTF-8 codepoint starts, with a trailing sentinel
/// equal to the string length; so the codepoint count is `size() - 1` and
/// codepoint `i` spans `[out[i], out[i + 1])`. A malformed lead or truncated
/// sequence is treated as a single-byte codepoint, which keeps the walk in
/// bounds rather than reading past the end.
auto utf8_codepoint_advance(std::string_view s, std::size_t i) -> std::size_t {
    const auto lead = static_cast<unsigned char>(s[i]);
    std::size_t advance = 1;
    if (lead >= 0xF0) {
        advance = 4;
    } else if (lead >= 0xE0) {
        advance = 3;
    } else if (lead >= 0xC0) {
        advance = 2;
    }
    return std::min(advance, s.size() - i);
}

[[nodiscard]] auto utf8_codepoint_count(std::string_view s) -> std::int64_t {
    std::int64_t count = 0;
    for (std::size_t i = 0; i < s.size(); i += utf8_codepoint_advance(s, i)) {
        ++count;
    }
    return count;
}

/// `substring(s, start[, length])` on Unicode codepoints, Polars `str.slice`
/// semantics: `start` is 0-based and may be negative (counted from the end);
/// `length` is optional (to the end when omitted). Indices clamp into range
/// rather than erroring, so an out-of-range slice is empty, not a failure.
auto utf8_substring(const std::string& s, std::int64_t start, std::optional<std::int64_t> length)
    -> std::string {
    if (length.has_value() && *length <= 0) {
        return {};
    }
    // Only negative starts need the full codepoint count. Walk forward with
    // the same decoder even in that case, preserving malformed-byte behavior.
    if (start < 0) {
        start = std::max<std::int64_t>(0, start + utf8_codepoint_count(s));
    }
    std::size_t begin = 0;
    while (begin < s.size() && start > 0) {
        begin += utf8_codepoint_advance(s, begin);
        --start;
    }
    std::size_t end = s.size();
    if (length.has_value()) {
        end = begin;
        auto remaining = *length;
        while (end < s.size() && remaining > 0) {
            end += utf8_codepoint_advance(s, end);
            --remaining;
        }
    }
    return s.substr(begin, end - begin);
}

auto string_length_kernel(const ir::CallExpr& call, const Table& input, std::size_t rows,
                          const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string> {
    if (call.args.size() != 1) {
        return std::unexpected(call.callee + ": expected 1 String argument");
    }
    auto value = resolve_like_arg(*call.args[0], input, ctx.scalars);
    if (!value) {
        return std::unexpected(call.callee + ": " + value.error());
    }

    const bool bytes = call.callee == "byte_length";
    const auto measure = [bytes](std::string_view text) -> std::int64_t {
        return bytes ? static_cast<std::int64_t>(text.size()) : utf8_codepoint_count(text);
    };

    Column<std::int64_t> out;
    if (value->categorical != nullptr) {
        out.resize(rows);
        auto* values = out.data();
        const auto& dict = value->categorical->dictionary();
        std::vector<std::int64_t> dictionary_lengths(dict.size());
        for (std::size_t i = 0; i < dict.size(); ++i) {
            dictionary_lengths[i] = measure(dict[i]);
        }
        const auto* codes = value->categorical->codes_data();
        for (std::size_t i = 0; i < rows; ++i) {
            values[i] = dictionary_lengths[static_cast<std::size_t>(codes[i])];
        }
    } else if (value->dense != nullptr) {
        out.resize(rows);
        auto* values = out.data();
        for (std::size_t i = 0; i < rows; ++i) {
            values[i] = measure((*value->dense)[i]);
        }
    } else {
        out.resize(rows, measure(value->scalar));
    }

    std::optional<ValidityBitmap> validity;
    if (value->validity != nullptr) {
        validity = *value->validity;
    }
    return ComputedColumn{.column = ColumnValue{std::move(out)},
                          .validity = Nullness::fresh(std::move(validity))};
}

/// A call's kernel over its argument as a column: a bare
/// column directly, anything else evaluated once into a column, with its
/// validity and poison, which the kernel then reads as it would that column.
template <typename Kernel>
auto with_argument_column(const ir::CallExpr& call, const Table& input, const ColumnEvalCtx& ctx,
                          const Kernel& kernel) -> std::expected<ComputedColumn, std::string> {
    if (call.args.empty() || call.args.front() == nullptr ||
        std::holds_alternative<ir::ColumnRef>(call.args.front()->node)) {
        return kernel(call, input);
    }
    auto argument =
        evaluate_field_carrying(*call.args.front(), input, RowRange::whole(input.rows()), ctx);
    if (!argument) {
        return std::unexpected(std::move(argument.error()));
    }
    constexpr const char* kArgument =
        "\x1f"
        "argument";
    Table column;
    column.add_column(kArgument, std::move(argument->column));
    column.columns.back().validity = std::move(argument->validity);
    ir::CallExpr direct = call;
    direct.args.front() = ir::make_expr_ptr(ir::Expr{.node = ir::ColumnRef{.name = kArgument}});
    return kernel(direct, column);
}

}  // namespace

// NOLINTNEXTLINE(readability-function-size): the built-in scalar registry, one entry each
const robin_hood::unordered_map<std::string_view, BuiltinFn>& builtins() {
    using IT = std::expected<ExprType, std::string>;
    using IV = std::expected<ScalarValue, std::string>;
    static const robin_hood::unordered_map<std::string_view, BuiltinFn> table = [] {
        robin_hood::unordered_map<std::string_view, BuiltinFn> m;

        // abs: numeric -> same numeric type.
        m.emplace("abs",
                  BuiltinFn{
                      .min_args = 1,
                      .max_args = 1,
                      .infer = [](std::string_view, const std::vector<ExprType>& a) -> IT {
                          if (a[0] == ExprType::Int || a[0] == ExprType::Double ||
                              a[0] == ExprType::Decimal) {
                              return a[0];
                          }
                          return std::unexpected("abs: argument must be numeric");
                      },
                      .exec = ScalarExec{.eval = [](std::string_view,
                                                    const std::vector<ScalarValue>& a) -> IV {
                          if (const auto* i = std::get_if<std::int64_t>(a.data())) {
                              return ScalarValue{safe_iabs(*i)};
                          }
                          if (const auto* d = std::get_if<double>(a.data())) {
                              return ScalarValue{std::abs(*d)};
                          }
                          if (const auto* d = std::get_if<DecimalValue>(a.data())) {
                              return ScalarValue{DecimalValue{
                                  .units = d->units < 0 ? -d->units : d->units, .type = d->type}};
                          }
                          return std::unexpected("abs: argument must be numeric");
                      }},
                  });

        // __interp: string interpolation, generated by the parser for backtick
        // template strings (`a=${a} b=${b}`). Variadic; every argument is
        // stringified and concatenated, so literal segments (string args) carry
        // through verbatim and embedded values are formatted in place. Always
        // yields String.
        m.emplace("__interp",
                  BuiltinFn{
                      .min_args = 0,
                      .max_args = -1,
                      .infer = [](std::string_view, const std::vector<ExprType>&) -> IT {
                          return ExprType::String;
                      },
                      .exec = ScalarExec{.eval = [](std::string_view,
                                                    const std::vector<ScalarValue>& a) -> IV {
                          std::string out;
                          for (const auto& v : a) {
                              out += expr_value_to_string(v);
                          }
                          return ScalarValue{std::move(out)};
                      }},
                  });

        // sqrt / log / exp: numeric -> Float64.
        const BuiltinFn transcendental{
            .min_args = 1,
            .max_args = 1,
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                if (a[0] == ExprType::Int || a[0] == ExprType::Double) {
                    return ExprType::Double;
                }
                return std::unexpected(std::string(name) + ": argument must be numeric");
            },
            .exec = ScalarExec{.eval = [](std::string_view name,
                                          const std::vector<ScalarValue>& a) -> IV {
                auto x = expr_value_to_double(a[0]);
                if (!x) {
                    return std::unexpected(std::string(name) + ": argument must be numeric");
                }
                const double v = *x;
                if (name == "sqrt")
                    return ScalarValue{std::sqrt(v)};
                if (name == "log")
                    return ScalarValue{std::log(v)};
                if (name == "log2")
                    return ScalarValue{std::log2(v)};
                if (name == "log10")
                    return ScalarValue{std::log10(v)};
                if (name == "log1p")
                    return ScalarValue{std::log1p(v)};
                if (name == "expm1")
                    return ScalarValue{std::expm1(v)};
                if (name == "exp")
                    return ScalarValue{std::exp(v)};
                if (name == "sin")
                    return ScalarValue{std::sin(v)};
                if (name == "cos")
                    return ScalarValue{std::cos(v)};
                if (name == "tan")
                    return ScalarValue{std::tan(v)};
                if (name == "asin")
                    return ScalarValue{std::asin(v)};
                if (name == "acos")
                    return ScalarValue{std::acos(v)};
                if (name == "atan")
                    return ScalarValue{std::atan(v)};
                if (name == "sinh")
                    return ScalarValue{std::sinh(v)};
                if (name == "cosh")
                    return ScalarValue{std::cosh(v)};
                return ScalarValue{std::tanh(v)};  // tanh
            }},
        };
        for (const auto* fn : {
                 "sqrt",
                 "log",
                 "log2",
                 "log10",
                 "log1p",
                 "expm1",
                 "exp",
                 "sin",
                 "cos",
                 "tan",
                 "asin",
                 "acos",
                 "atan",
                 "sinh",
                 "cosh",
                 "tanh",
             }) {
            m.emplace(fn, transcendental);
        }

        // pow / atan2 / round_digits / round_significant: two numbers -> Float64.
        const BuiltinFn binary_math{
            .min_args = 2,
            .max_args = 2,
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                for (const ExprType type : a) {
                    if (type != ExprType::Int && type != ExprType::Double) {
                        return std::unexpected(std::string(name) + ": arguments must be numeric");
                    }
                }
                return ExprType::Double;
            },
            .exec = ScalarExec{.eval = [](std::string_view name,
                                          const std::vector<ScalarValue>& a) -> IV {
                const auto fn = lookup_binary_math(name);
                const auto x = expr_value_to_double(a[0]);
                const auto y = expr_value_to_double(a[1]);
                if (!fn || !x || !y) {
                    return std::unexpected(std::string(name) + ": arguments must be numeric");
                }
                return ScalarValue{apply_binary_math(*fn, *x, *y)};
            }},
        };
        for (const auto* fn : {"pow", "atan2", "round_digits", "round_significant"}) {
            m.emplace(fn, binary_math);
        }

        // ceil / floor / trunc: round to an integral value, preserving the
        // numeric type (Int is already integral, so it passes through). Use
        // round(x, ceil|floor|trunc) for a Float -> Int64 conversion.
        const BuiltinFn integral{
            .min_args = 1,
            .max_args = 1,
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                if (a[0] == ExprType::Int || a[0] == ExprType::Double) {
                    return a[0];
                }
                return std::unexpected(std::string(name) + ": argument must be numeric");
            },
            .exec = ScalarExec{.eval = [](std::string_view name,
                                          const std::vector<ScalarValue>& a) -> IV {
                if (std::holds_alternative<std::int64_t>(a[0])) {
                    return a[0];
                }
                if (const auto* d = std::get_if<double>(a.data())) {
                    if (name == "ceil") {
                        return ScalarValue{std::ceil(*d)};
                    }
                    if (name == "floor") {
                        return ScalarValue{std::floor(*d)};
                    }
                    return ScalarValue{std::trunc(*d)};
                }
                return std::unexpected(std::string(name) + ": argument must be numeric");
            }},
        };
        m.emplace("ceil", integral);
        m.emplace("floor", integral);
        m.emplace("trunc", integral);

        // Float64 / Float32: cast Int or Float to Float64. The column kernel
        // handles the bare column/literal/scalar shape; this eval is the
        // semantic reference and handles computed arguments.
        const BuiltinFn to_float{
            .min_args = 1,
            .max_args = 1,
            .scalar_kernel = ScalarKernel::NumericCast,
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                if (a[0] == ExprType::Int || a[0] == ExprType::Double || a[0] == ExprType::String ||
                    a[0] == ExprType::Decimal) {
                    return ExprType::Double;
                }
                return std::unexpected(std::string(name) + "(): cannot cast non-numeric to Float");
            },
            .exec =
                ScalarExec{.eval = [](std::string_view, const std::vector<ScalarValue>& a) -> IV {
                    if (const auto* dv = std::get_if<DecimalValue>(a.data())) {
                        return ScalarValue{decimal::to_double(dv->units, dv->type.scale)};
                    }
                    if (const auto* s = std::get_if<std::string>(a.data())) {
                        if (auto d = parse_string_as_double(*s)) {
                            return ScalarValue{*d};
                        }
                        return std::unexpected("Float64(): cannot parse '" + *s + "' as a number");
                    }
                    if (auto d = expr_value_to_double(a[0])) {
                        return ScalarValue{*d};
                    }
                    return std::unexpected("cast: cannot cast non-numeric to Float");
                }},
        };
        m.emplace("Float64", to_float);
        m.emplace("Float32", to_float);

        // Int64 / Int32 / Int: cast Int or whole-valued Float to Int64. Column
        // kernel as for Float64 — notably it vectorizes the 0/1 column that
        // `count(col)` lowers to.
        const BuiltinFn to_int{
            .min_args = 1,
            .max_args = 1,
            .scalar_kernel = ScalarKernel::NumericCast,
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                // Bool casts to 0/1 — the standard SQL spelling for counting a
                // predicate (`sum(Int64(is_not_null(x)))`, which is what
                // `count(x)` lowers to).
                if (a[0] == ExprType::Int || a[0] == ExprType::Double || a[0] == ExprType::Bool ||
                    a[0] == ExprType::String || a[0] == ExprType::Decimal) {
                    return ExprType::Int;
                }
                return std::unexpected(std::string(name) + "(): cannot cast non-numeric to Int");
            },
            .exec = ScalarExec{.eval = [](std::string_view name,
                                          const std::vector<ScalarValue>& a) -> IV {
                if (const auto* i = std::get_if<std::int64_t>(a.data())) {
                    return ScalarValue{*i};
                }
                if (const auto* dv = std::get_if<DecimalValue>(a.data())) {
                    auto whole = decimal::to_int64(dv->units, dv->type.scale);
                    if (!whole) {
                        return std::unexpected(std::string(name) + "(): " + whole.error() +
                                               " (use Decimal(x, p, 0) to round first)");
                    }
                    return ScalarValue{*whole};
                }
                if (const auto* b = std::get_if<bool>(a.data())) {
                    return ScalarValue{static_cast<std::int64_t>(*b ? 1 : 0)};
                }
                if (const auto* d = std::get_if<double>(a.data())) {
                    if (*d != std::trunc(*d)) {
                        return std::unexpected(std::string(name) +
                                               "(): cannot cast non-integer Float to Int (use "
                                               "floor(), ceil(), or round())");
                    }
                    return ScalarValue{static_cast<std::int64_t>(*d)};
                }
                if (const auto* s = std::get_if<std::string>(a.data())) {
                    if (auto parsed = parse_string_as_int(*s)) {
                        return ScalarValue{*parsed};
                    }
                    return std::unexpected(std::string(name) + "(): cannot parse '" + *s +
                                           "' as an integer");
                }
                return std::unexpected(std::string(name) + "(): cannot cast non-numeric to Int");
            }},
        };
        m.emplace("Int64", to_int);
        m.emplace("Int32", to_int);
        m.emplace("Int", to_int);

        // `__ibex_try_<cast>(x)`: the cast, null where it has no answer (a
        // string that does not parse, a Float or Decimal that is not whole).
        // A named fallback is applied by eval_call_columns only on failure.
        const auto try_cast = [](BuiltinFn cast, RowEvalFn eval) {
            cast.scalar_kernel = ScalarKernel::None;  // the column kernel fails rows
            cast.null_policy = NullPolicy::Handles;   // it makes nulls of its own
            cast.exec = ScalarExec{.eval = eval};
            return cast;
        };
        static constexpr std::string_view kTryPrefix = "__ibex_try_";
        const RowEvalFn try_int = [](std::string_view name,
                                     const std::vector<ScalarValue>& a) -> IV {
            const auto cast = name.substr(kTryPrefix.size());
            if (is_null_scalar(a.front())) {
                return ScalarValue{NullScalar{ScalarKind::Int}};
            }
            const auto value = std::get<ScalarExec>(find_builtin(cast)->exec).eval(cast, a);
            return value ? value : IV{ScalarValue{NullScalar{ScalarKind::Int}}};
        };
        const RowEvalFn try_float = [](std::string_view name,
                                       const std::vector<ScalarValue>& a) -> IV {
            const auto cast = name.substr(kTryPrefix.size());
            if (is_null_scalar(a.front())) {
                return ScalarValue{NullScalar{ScalarKind::Double}};
            }
            const auto value = std::get<ScalarExec>(find_builtin(cast)->exec).eval(cast, a);
            return value ? value : IV{ScalarValue{NullScalar{ScalarKind::Double}}};
        };
        m.emplace("__ibex_try_Int64", try_cast(to_int, try_int));
        m.emplace("__ibex_try_Int32", try_cast(to_int, try_int));
        m.emplace("__ibex_try_Int", try_cast(to_int, try_int));
        m.emplace("__ibex_try_Float64", try_cast(to_float, try_float));
        m.emplace("__ibex_try_Float32", try_cast(to_float, try_float));

        // Decimal(x, precision, scale): Int (exact), Decimal (rescaled, half
        // away from zero), String (exact parse), or Float64 (its shortest
        // round-trip text) -> Decimal(p, s). The parser guarantees p and s
        // are valid integer literals; infer_decimal_type reads them.
        m.emplace(
            "Decimal",
            BuiltinFn{
                .min_args = 3,
                .max_args = 3,
                .infer = [](std::string_view, const std::vector<ExprType>& a) -> IT {
                    if (a[1] != ExprType::Int || a[2] != ExprType::Int) {
                        return std::unexpected(
                            "Decimal(x, precision, scale): precision and scale must be integers");
                    }
                    if (a[0] == ExprType::Int || a[0] == ExprType::Double ||
                        a[0] == ExprType::String || a[0] == ExprType::Decimal) {
                        return ExprType::Decimal;
                    }
                    return std::unexpected(
                        "Decimal(): cannot cast to Decimal (expected Int, Float, String, or "
                        "Decimal)");
                },
                .exec = ScalarExec{.eval = [](std::string_view,
                                              const std::vector<ScalarValue>& a) -> IV {
                    const auto* p = std::get_if<std::int64_t>(&a[1]);
                    const auto* s = std::get_if<std::int64_t>(&a[2]);
                    if (p == nullptr || s == nullptr || *p < 1 || *p > decimal::kMaxPrecision ||
                        *s < 0 || *s > *p) {
                        return std::unexpected("Decimal(x, precision, scale): invalid type");
                    }
                    const DecimalType t{.precision = static_cast<std::uint8_t>(*p),
                                        .scale = static_cast<std::uint8_t>(*s)};
                    std::expected<Int128, std::string> units =
                        std::unexpected("Decimal(): cannot cast to Decimal");
                    if (const auto* str = std::get_if<std::string>(a.data())) {
                        units = decimal::parse(*str, t);
                        if (!units) {
                            return std::unexpected("Decimal(): cannot parse '" + *str +
                                                   "': " + units.error());
                        }
                    } else if (const auto* f = std::get_if<double>(a.data())) {
                        units = decimal::from_double(*f, t);
                    } else {
                        units = fit_decimal(a[0], t);
                    }
                    if (!units) {
                        return std::unexpected("Decimal(): " + units.error());
                    }
                    return ScalarValue{DecimalValue{.units = *units, .type = t}};
                }},
            });

        // `Decimal(x, p, s, default = d)`: as the number casts' try forms.
        m.emplace("__ibex_try_Decimal",
                  try_cast(m.at("Decimal"),
                           [](std::string_view name, const std::vector<ScalarValue>& a) -> IV {
                               const auto* p = std::get_if<std::int64_t>(&a[1]);
                               const auto* s = std::get_if<std::int64_t>(&a[2]);
                               const DecimalType t{
                                   .precision = static_cast<std::uint8_t>(p != nullptr ? *p : 0),
                                   .scale = static_cast<std::uint8_t>(s != nullptr ? *s : 0)};
                               if (is_null_scalar(a.front())) {
                                   return ScalarValue{NullScalar{ScalarKind::Decimal, t}};
                               }
                               const auto cast = name.substr(kTryPrefix.size());
                               const auto value =
                                   std::get<ScalarExec>(find_builtin(cast)->exec).eval(cast, a);
                               return value ? value
                                            : IV{ScalarValue{NullScalar{ScalarKind::Decimal, t}}};
                           }));

        // year / month / day / hour / minute / second: Date|Timestamp -> Int.
        const BuiltinFn date_part{
            .min_args = 1,
            .max_args = 1,
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                const bool date_ok = (name == "year" || name == "month" || name == "day");
                if (a[0] == ExprType::Timestamp || (date_ok && a[0] == ExprType::Date)) {
                    return ExprType::Int;
                }
                return std::unexpected(std::string(name) +
                                       (date_ok ? ": argument must be Date or Timestamp"
                                                : ": argument must be Timestamp"));
            },
            .exec = ScalarExec{.eval = [](std::string_view name, const std::vector<ScalarValue>& a)
                                   -> IV { return eval_date_part(name, a[0]); }},
        };
        m.emplace("year", date_part);
        m.emplace("month", date_part);
        m.emplace("day", date_part);
        m.emplace("hour", date_part);
        m.emplace("minute", date_part);
        m.emplace("second", date_part);

        // The other calendar functions (calendar.hpp), all on the UTC clock.
        const BuiltinFn calendar{
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                const auto fn = lookup_calendar_function(name);
                const auto wrong = [&](const char* expected) {
                    return std::unexpected(std::string(name) + ": expected " + expected);
                };
                if (fn == CalendarFunction::MakeDate) {
                    return std::ranges::all_of(a, [](auto type) { return type == ExprType::Int; })
                               ? IT{ExprType::Date}
                               : wrong("(Int, Int, Int)");
                }
                if (fn && reads_time_text(*fn)) {
                    if (a[0] != ExprType::String || a[1] != ExprType::String) {
                        return wrong("(String, String)");
                    }
                    return fn == CalendarFunction::ParseDate || fn == CalendarFunction::RParseDate
                               ? ExprType::Date
                               : ExprType::Timestamp;
                }
                if (fn == CalendarFunction::LocalTime) {
                    return a[0] == ExprType::Timestamp && a[1] == ExprType::String
                               ? IT{ExprType::Timestamp}
                               : wrong("(Timestamp, String)");
                }
                if (a[0] != ExprType::Date && a[0] != ExprType::Timestamp) {
                    return wrong("a Date or Timestamp");
                }
                if (fn == CalendarFunction::AddMonths) {
                    return a[1] == ExprType::Int ? IT{a[0]} : wrong("a whole number of months");
                }
                if (fn == CalendarFunction::DateTrunc || fn == CalendarFunction::Strftime) {
                    if (a[1] != ExprType::String) {
                        return wrong(fn == CalendarFunction::Strftime ? "a String as format"
                                                                      : "a String as unit");
                    }
                    return fn == CalendarFunction::Strftime ? ExprType::String : a[0];
                }
                return ExprType::Int;
            },
            .exec = ScalarExec{.eval = [](std::string_view name,
                                          const std::vector<ScalarValue>& a) -> IV {
                auto value = eval_calendar_function(*lookup_calendar_function(name), a);
                if (!value) {
                    return std::unexpected(std::string(name) + ": " + value.error());
                }
                return value;
            }},
        };
        for (const auto* name : {"quarter", "iso_week", "iso_year", "weekday", "day_of_year"}) {
            m.emplace(name, calendar);
        }
        BuiltinFn calendar_two = calendar;
        calendar_two.min_args = calendar_two.max_args = 2;
        for (const auto* name : {"local_time", "date_trunc", "strftime", "add_months"}) {
            m.emplace(name, calendar_two);
        }
        BuiltinFn calendar_reader = calendar_two;
        calendar_reader.null_policy = NullPolicy::Handles;
        for (const auto* name :
             {"parse_date", "parse_timestamp", "__ibex_r_parse_date", "__ibex_r_parse_timestamp"}) {
            m.emplace(name, calendar_reader);
        }
        BuiltinFn calendar_three = calendar;
        calendar_three.min_args = calendar_three.max_args = 3;
        calendar_three.null_policy = NullPolicy::Handles;
        m.emplace("make_date", calendar_three);

        // Date: Timestamp|Date|Int -> Date. Truncating an instant to its
        // calendar day cuts on UTC, like every other calendar-boundary
        // operation over a zone-less Timestamp (SPEC section 2). An Int is
        // read as days since the epoch, which is Date's storage.
        m.emplace(
            "Date",
            BuiltinFn{
                .min_args = 1,
                .max_args = 1,
                .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                    if (a[0] == ExprType::Timestamp || a[0] == ExprType::Date ||
                        a[0] == ExprType::Int) {
                        return ExprType::Date;
                    }
                    return std::unexpected(std::string(name) +
                                           "(): cannot cast to Date (expected Timestamp, Date, or "
                                           "Int days since the epoch)");
                },
                .exec = ScalarExec{.eval = [](std::string_view name,
                                              const std::vector<ScalarValue>& a) -> IV {
                    if (const auto* ts = std::get_if<Timestamp>(a.data())) {
                        return ScalarValue{timestamp_to_date(*ts)};
                    }
                    if (const auto* d = std::get_if<Date>(a.data())) {
                        return ScalarValue{*d};
                    }
                    if (const auto* i = std::get_if<std::int64_t>(a.data())) {
                        if (*i < std::numeric_limits<std::int32_t>::min() ||
                            *i > std::numeric_limits<std::int32_t>::max()) {
                            return std::unexpected(std::string(name) + "(): date out of range");
                        }
                        return ScalarValue{Date{static_cast<std::int32_t>(*i)}};
                    }
                    return std::unexpected(std::string(name) + "(): cannot cast to Date");
                }},
            });

        // `Date(x, default = d)`: the out-of-range Int day counts take `d`.
        m.emplace("__ibex_try_Date",
                  try_cast(m.at("Date"),
                           [](std::string_view name, const std::vector<ScalarValue>& a) -> IV {
                               if (is_null_scalar(a.front())) {
                                   return ScalarValue{NullScalar{ScalarKind::Date}};
                               }
                               const auto cast = name.substr(kTryPrefix.size());
                               const auto value =
                                   std::get<ScalarExec>(find_builtin(cast)->exec).eval(cast, a);
                               return value ? value : IV{ScalarValue{NullScalar{ScalarKind::Date}}};
                           }));

        // is_nan: Float64 -> Bool.
        m.emplace("is_nan",
                  BuiltinFn{
                      .min_args = 1,
                      .max_args = 1,
                      .infer = [](std::string_view, const std::vector<ExprType>& a) -> IT {
                          if (a[0] == ExprType::Double) {
                              return ExprType::Bool;
                          }
                          return std::unexpected("is_nan: argument must be Float64");
                      },
                      .exec = ScalarExec{.eval = [](std::string_view,
                                                    const std::vector<ScalarValue>& a) -> IV {
                          if (const auto* d = std::get_if<double>(a.data())) {
                              return ScalarValue{std::isnan(*d)};
                          }
                          return std::unexpected("is_nan: argument must be Float64");
                      }},
                  });

        // like(value, pattern): SQL-LIKE matching, String x String -> Bool. The
        // column kernel (compile the pattern once, scan) is the fast path for
        // the bare column-and-literal form; this eval is the semantic reference
        // and handles computed arguments.
        for (const auto* name : {"like", "contains_fragments", "regex_contains"}) {
            m.emplace(
                name,
                BuiltinFn{
                    .min_args = 2,
                    .max_args = 2,
                    .scalar_kernel = ScalarKernel::Like,
                    .infer = [](std::string_view function, const std::vector<ExprType>& a) -> IT {
                        if (a[0] != ExprType::String || a[1] != ExprType::String) {
                            return std::unexpected(std::string(function) +
                                                   ": both arguments must be String");
                        }
                        return ExprType::Bool;
                    },
                    .exec = ScalarExec{.eval = [](std::string_view function,
                                                  const std::vector<ScalarValue>& a) -> IV {
                        const auto* value = std::get_if<std::string>(a.data());
                        const auto* pattern = std::get_if<std::string>(&a[1]);
                        if (value == nullptr || pattern == nullptr) {
                            return std::unexpected(std::string(function) +
                                                   ": both arguments must be String");
                        }
                        if (function == "regex_contains") {
                            auto regex = compile_regex(*pattern);
                            if (!regex)
                                return std::unexpected(regex.error());
                            return ScalarValue{regex_matches(*regex, *value)};
                        }
                        auto compiled = compile_string_pattern(function, *pattern);
                        if (!compiled) {
                            return std::unexpected(compiled.error());
                        }
                        return ScalarValue{like_match(*compiled, *value)};
                    }},
                });
        }

        for (const auto* name : {"pad_start", "pad_end", "zfill"}) {
            m.emplace(
                name,
                BuiltinFn{
                    .min_args = 2,
                    .max_args =
                        static_cast<std::int16_t>(std::string_view(name) == "zfill" ? 2 : 3),
                    .infer = [](std::string_view fn, const std::vector<ExprType>& types) -> IT {
                        if (types[0] != ExprType::String || types[1] != ExprType::Int ||
                            (types.size() == 3 && types[2] != ExprType::String))
                            return std::unexpected(std::string(fn) +
                                                   ": expected (String, Int[, String])");
                        return ExprType::String;
                    },
                    .exec = ScalarExec{.eval = [](std::string_view fn,
                                                  const std::vector<ScalarValue>& args) -> IV {
                        std::string_view text = std::get<std::string>(args[0]);
                        const auto width = std::get<std::int64_t>(args[1]);
                        const std::string_view fill =
                            args.size() == 3 ? std::string_view(std::get<std::string>(args[2]))
                            : fn == "zfill"  ? "0"
                                             : " ";
                        if (width < 0 || fill.empty() ||
                            utf8_codepoint_advance(fill, 0) != fill.size())
                            return std::unexpected(
                                std::string(fn) +
                                ": expected a nonnegative width and a single fill character");
                        auto padding = width - utf8_codepoint_count(text);
                        if (padding <= 0)
                            return args[0];
                        std::string out;
                        if (static_cast<std::uint64_t>(padding) >
                            (out.max_size() - text.size()) / fill.size())
                            return std::unexpected(std::string(fn) +
                                                   ": padded string is too large");
                        out.reserve(text.size() +
                                    (static_cast<std::size_t>(padding) * fill.size()));
                        if (fn == "pad_end") {
                            out.append(text);
                            text = {};
                        } else if (fn == "zfill" &&
                                   (text.starts_with('+') || text.starts_with('-'))) {
                            out.push_back(text.front());
                            text.remove_prefix(1);
                        }
                        if (fill.size() == 1)
                            out.append(static_cast<std::size_t>(padding), fill.front());
                        else
                            for (; padding > 0; --padding)
                                out.append(fill);
                        out.append(text);
                        return ScalarValue{std::move(out)};
                    }}});
        }

        m.emplace(
            "regex_escape",
            BuiltinFn{.min_args = 1,
                      .max_args = 1,
                      .infer = [](std::string_view, const std::vector<ExprType>& types) -> IT {
                          if (types[0] != ExprType::String)
                              return std::unexpected("regex_escape: expected String");
                          return ExprType::String;
                      },
                      .exec = ScalarExec{
                          .eval = [](std::string_view, const std::vector<ScalarValue>& args) -> IV {
                              constexpr std::string_view metacharacters = R"(#$&()*+-.?[\]^{|}~)";
                              std::string escaped;
                              for (const char c : std::get<std::string>(args[0])) {
                                  if (metacharacters.contains(c))
                                      escaped.push_back('\\');
                                  escaped.push_back(c);
                              }
                              return ScalarValue{std::move(escaped)};
                          }}});

        m.emplace(
            "from_code_point",
            BuiltinFn{.min_args = 1,
                      .max_args = 1,
                      .infer = [](std::string_view, const std::vector<ExprType>& types) -> IT {
                          if (types[0] != ExprType::Int)
                              return std::unexpected(
                                  "from_code_point: expected an integer code point");
                          return ExprType::String;
                      },
                      .exec = ScalarExec{.eval = [](std::string_view,
                                                    const std::vector<ScalarValue>& args) -> IV {
                          const auto value = std::get<std::int64_t>(args[0]);
                          if (value < 0 || value > 0x10ffff || (value >= 0xd800 && value <= 0xdfff))
                              return std::unexpected("invalid Unicode code point: " +
                                                     std::to_string(value));
                          if (value < 0x80)
                              return ScalarValue{std::string(1, static_cast<char>(value))};
                          const unsigned width = value < 0x800 ? 2 : value < 0x10000 ? 3 : 4;
                          auto bits = static_cast<unsigned>(value);
                          std::string bytes(width, '\0');
                          for (auto index = width - 1; index > 0; --index) {
                              bytes[index] = static_cast<char>(0x80U | (bits & 0x3fU));
                              bits >>= 6;
                          }
                          bytes[0] = static_cast<char>((width == 2   ? 0xc0U
                                                        : width == 3 ? 0xe0U
                                                                     : 0xf0U) |
                                                       bits);
                          return ScalarValue{std::move(bytes)};
                      }}});

        m.emplace(
            "regex_extract",
            BuiltinFn{.min_args = 3,
                      .max_args = 3,
                      .null_policy = NullPolicy::Handles,
                      .infer = [](std::string_view, const std::vector<ExprType>& types) -> IT {
                          if (types[0] != ExprType::String || types[1] != ExprType::String ||
                              types[2] != ExprType::Int)
                              return std::unexpected(
                                  "regex_extract: expected (String, String, Int)");
                          return ExprType::String;
                      },
                      .exec = ScalarExec{.eval = eval_text_function}});

        for (const auto& [name, takes, gives, may_be_null] : text_signatures()) {
            const auto arity = static_cast<std::int16_t>(takes.size());
            m.emplace(name, BuiltinFn{.min_args = arity,
                                      .max_args = arity,
                                      .null_policy =
                                          may_be_null ? NullPolicy::Handles : NullPolicy::Propagate,
                                      .infer = infer_text_signature,
                                      .exec = ScalarExec{.eval = eval_text_function}});
        }

        m.emplace(
            "regex_replace",
            BuiltinFn{.min_args = 3,
                      .max_args = 4,
                      .infer = [](std::string_view, const std::vector<ExprType>& types) -> IT {
                          if (types[0] != ExprType::String || types[1] != ExprType::String ||
                              types[2] != ExprType::String ||
                              (types.size() == 4 && types[3] != ExprType::Int))
                              return std::unexpected(
                                  "regex_replace: expected (String, String, String[, Int])");
                          return ExprType::String;
                      },
                      .exec = ScalarExec{.eval = eval_text_function}});

        for (const auto* name : {"strip_chars", "strip_chars_start", "strip_chars_end"}) {
            m.emplace(name,
                      BuiltinFn{.min_args = 1,
                                .max_args = 2,
                                .infer = [](std::string_view fn,
                                            const std::vector<ExprType>& types) -> IT {
                                    for (const auto type : types) {
                                        if (type != ExprType::String) {
                                            return std::unexpected(std::string(fn) +
                                                                   ": arguments must be String");
                                        }
                                    }
                                    return ExprType::String;
                                },
                                .exec = ScalarExec{.eval = eval_text_function}});
        }

        // The internal two map one code point to one, as R's toupper() does.
        for (const auto* name :
             {"to_upper", "to_lower", "__ibex_simple_upper", "__ibex_simple_lower"}) {
            m.emplace(name, BuiltinFn{.min_args = 1,
                                      .max_args = 1,
                                      .infer = [](std::string_view fn,
                                                  const std::vector<ExprType>& a) -> IT {
                                          if (a[0] != ExprType::String) {
                                              return std::unexpected(std::string(fn) +
                                                                     ": argument must be String");
                                          }
                                          return ExprType::String;
                                      },
                                      .exec = ScalarExec{.eval = eval_text_function}});
        }

        // substring(s, start[, length]): a Unicode-codepoint slice with Polars
        // `str.slice` semantics — start is 0-based and may be negative (from the
        // end), length is optional (to the end when omitted). String -> String.
        // No column kernel yet; the per-row eval is both semantics and impl.
        m.emplace("substring",
                  BuiltinFn{
                      .min_args = 2,
                      .max_args = 3,
                      .infer = [](std::string_view, const std::vector<ExprType>& a) -> IT {
                          if (a[0] != ExprType::String) {
                              return std::unexpected("substring: first argument must be String");
                          }
                          for (std::size_t i = 1; i < a.size(); ++i) {
                              if (a[i] != ExprType::Int) {
                                  return std::unexpected("substring: start and length must be Int");
                              }
                          }
                          return ExprType::String;
                      },
                      .exec = ScalarExec{.eval = [](std::string_view,
                                                    const std::vector<ScalarValue>& a) -> IV {
                          const auto* value = std::get_if<std::string>(a.data());
                          const auto* start = std::get_if<std::int64_t>(&a[1]);
                          if (value == nullptr || start == nullptr) {
                              return std::unexpected("substring: expects (String, Int[, Int])");
                          }
                          std::optional<std::int64_t> length;
                          if (a.size() == 3) {
                              const auto* len = std::get_if<std::int64_t>(&a[2]);
                              if (len == nullptr) {
                                  return std::unexpected("substring: length must be Int");
                              }
                              length = *len;
                          }
                          return ScalarValue{utf8_substring(*value, *start, length)};
                      }},
                  });

        for (const std::string_view name : {"length", "byte_length"}) {
            m.emplace(name,
                      BuiltinFn{
                          .min_args = 1,
                          .max_args = 1,
                          .scalar_kernel = ScalarKernel::StringLength,
                          .infer = [](std::string_view function_name,
                                      const std::vector<ExprType>& a) -> IT {
                              if (a[0] != ExprType::String) {
                                  return std::unexpected(std::string(function_name) +
                                                         ": argument must be String");
                              }
                              return ExprType::Int;
                          },
                          .exec = ScalarExec{.eval = [](std::string_view function_name,
                                                        const std::vector<ScalarValue>& a) -> IV {
                              const auto* value = std::get_if<std::string>(a.data());
                              if (value == nullptr) {
                                  return std::unexpected(std::string(function_name) +
                                                         ": argument must be String");
                              }
                              if (function_name == "byte_length") {
                                  return ScalarValue{static_cast<std::int64_t>(value->size())};
                              }
                              return ScalarValue{utf8_codepoint_count(*value)};
                          }},
                      });
        }

        // pmin / pmax: 2+ comparable args of one type (Int/Float widen to Float).
        const BuiltinFn pminmax{
            .min_args = 2,
            .max_args = -1,
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                std::optional<ExprType> result;
                for (ExprType t : a) {
                    if (!result) {
                        result = t;
                        continue;
                    }
                    if ((*result == ExprType::Int && t == ExprType::Double) ||
                        (*result == ExprType::Double && t == ExprType::Int)) {
                        result = ExprType::Double;
                        continue;
                    }
                    if (*result != t) {
                        return std::unexpected(
                            std::string(name) +
                            ": arguments must all be comparable and of one type");
                    }
                }
                if (*result == ExprType::Bool) {
                    return std::unexpected(std::string(name) +
                                           ": Bool arguments are not supported");
                }
                return *result;
            },
            .exec = ScalarExec{.eval = [](std::string_view name,
                                          const std::vector<ScalarValue>& a) -> IV {
                const bool want_min = (name == "pmin");
                const auto better =
                    [&](const ScalarValue& cand,
                        const ScalarValue& best) -> std::expected<bool, std::string> {
                    const auto num = [](const ScalarValue& v) -> std::optional<double> {
                        return expr_value_to_double(v);
                    };
                    if (auto c = num(cand)) {
                        auto b = num(best);
                        if (!b) {
                            return std::unexpected(std::string(name) +
                                                   ": arguments must all be comparable");
                        }
                        // As `row_min` / `row_max`: a NaN wins and is kept.
                        return std::isnan(*c) || (want_min ? *c < *b : *c > *b);
                    }
                    if (std::holds_alternative<std::string>(cand) &&
                        std::holds_alternative<std::string>(best)) {
                        return want_min ? std::get<std::string>(cand) < std::get<std::string>(best)
                                        : std::get<std::string>(cand) > std::get<std::string>(best);
                    }
                    if (std::holds_alternative<Date>(cand) && std::holds_alternative<Date>(best)) {
                        return want_min ? std::get<Date>(cand) < std::get<Date>(best)
                                        : std::get<Date>(cand) > std::get<Date>(best);
                    }
                    if (std::holds_alternative<Timestamp>(cand) &&
                        std::holds_alternative<Timestamp>(best)) {
                        return want_min ? std::get<Timestamp>(cand) < std::get<Timestamp>(best)
                                        : std::get<Timestamp>(cand) > std::get<Timestamp>(best);
                    }
                    return std::unexpected(std::string(name) +
                                           ": arguments must all be comparable and of one type");
                };
                ScalarValue best = a[0];
                if (std::holds_alternative<bool>(best)) {
                    return std::unexpected(std::string(name) +
                                           ": Bool arguments are not supported");
                }
                for (std::size_t i = 1; i < a.size(); ++i) {
                    auto take = better(a[i], best);
                    if (!take) {
                        return std::unexpected(take.error());
                    }
                    if (*take) {
                        best = a[i];
                    }
                }
                return best;
            }},
        };
        m.emplace("pmin", pminmax);
        m.emplace("pmax", pminmax);

        // Integer division with floor semantics (SPEC.md 12.6): floordiv
        // rounds toward minus infinity and floormod takes the divisor's sign,
        // as Python's and Polars' `//` and `%` do; the `%` operator truncates.
        // Int64 only; a zero divisor gives null, as `%` does.
        const BuiltinFn floor_divmod{
            .min_args = 2,
            .max_args = 2,
            // It makes a null of its own, for a zero divisor.
            .null_policy = NullPolicy::Handles,
            .scalar_kernel = ScalarKernel::FloorDivMod,
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                if (a[0] != ExprType::Int || a[1] != ExprType::Int) {
                    return std::unexpected(std::string(name) + ": arguments must be Int64");
                }
                return ExprType::Int;
            },
            .exec = ScalarExec{.eval = [](std::string_view name,
                                          const std::vector<ScalarValue>& a) -> IV {
                const ScalarValue& dividend = a[0];
                const ScalarValue& divisor = a[1];
                if (is_null_scalar(dividend) || is_null_scalar(divisor)) {
                    return ScalarValue{NullScalar{ScalarKind::Int}};
                }
                const auto* x = std::get_if<std::int64_t>(&dividend);
                const auto* y = std::get_if<std::int64_t>(&divisor);
                if (x == nullptr || y == nullptr) {
                    return std::unexpected(std::string(name) + ": arguments must be Int64");
                }
                if (*y == 0) {
                    return ScalarValue{NullScalar{ScalarKind::Int}};  // x % 0 is null
                }
                return ScalarValue{name == "floordiv" ? safe_ifloordiv(*x, *y)
                                                      : safe_ifloormod(*x, *y)};
            }},
        };
        m.emplace("floordiv", floor_divmod);
        m.emplace("floormod", floor_divmod);

        // ── Generators (∅→N): produce a column from parameters/pattern; no
        // input rows are read. Their GeneratorExec payload is whole-column by
        // construction (no per-row form exists); every evaluator dispatches
        // them through the registry
        // instead of a bespoke `is_rng_func`/`callee == "rep"` branch. Arity
        // and argument values are validated by the kernels (which have the
        // precise messages), so min/max stay lenient here.
        const BuiltinFn rng_generator{
            .min_args = 0,
            .max_args = -1,
            .infer = [](std::string_view name, const std::vector<ExprType>&) -> IT {
                return rng_func_returns_int(name) ? ExprType::Int : ExprType::Double;
            },
            .exec = GeneratorExec{.column_eval = [](const ir::CallExpr& call, const Table&,
                                                    std::size_t rows, const ColumnEvalCtx&)
                                      -> std::expected<ComputedColumn, std::string> {
                auto col = apply_rng_func(call, rows);
                if (!col) {
                    return std::unexpected(col.error());
                }
                return ComputedColumn{.column = std::move(*col), .validity = std::nullopt};
            }},
        };
        for (const auto* fn : {
                 "rand_uniform",
                 "rand_normal",
                 "rand_student_t",
                 "rand_gamma",
                 "rand_exponential",
                 "rand_bernoulli",
                 "rand_poisson",
                 "rand_int",
             }) {
            m.emplace(fn, rng_generator);
        }

        // rep(x, ...) / rep([e0, e1, ...], ...): yields the type of its first
        // positional argument (the array form lowers its elements to positional
        // args, so args[0] is the first element either way).
        m.emplace(
            "rep",
            BuiltinFn{
                .min_args = 1,
                .max_args = -1,
                .infer = [](std::string_view, const std::vector<ExprType>& a) -> IT {
                    return a[0];
                },
                .exec =
                    GeneratorExec{.column_eval = [](const ir::CallExpr& call, const Table& input,
                                                    std::size_t rows, const ColumnEvalCtx&)
                                      -> std::expected<ComputedColumn, std::string> {
                        auto col = apply_rep_func(call, input, rows);
                        if (!col) {
                            return std::unexpected(col.error());
                        }
                        return ComputedColumn{.column = std::move(*col), .validity = std::nullopt};
                    }},
            });

        // seq(from=0, by=1): an arithmetic ramp the length of the frame. Both
        // parameters are positional because `infer` is handed positional types
        // only — Int when both are Int, Float as soon as either one is.
        m.emplace(
            "seq",
            BuiltinFn{
                .min_args = 0,
                .max_args = 2,
                .infer = [](std::string_view, const std::vector<ExprType>& a) -> IT {
                    for (const auto t : a) {
                        if (t == ExprType::Double) {
                            return ExprType::Double;
                        }
                        if (t != ExprType::Int) {
                            return std::unexpected(
                                std::string("seq: from and by must be Int or Float"));
                        }
                    }
                    return ExprType::Int;
                },
                .exec = GeneratorExec{.column_eval = [](const ir::CallExpr& call, const Table&,
                                                        std::size_t rows, const ColumnEvalCtx&)
                                          -> std::expected<ComputedColumn, std::string> {
                    auto col = apply_seq_func(call, rows);
                    if (!col) {
                        return std::unexpected(col.error());
                    }
                    return ComputedColumn{.column = std::move(*col), .validity = std::nullopt};
                }},
            });

        // ── Transforms (N→N, ordered/validity-aware): the output row i depends
        // on other rows (rolling/cum/lag/lead/fill_forward/fill_backward) or on
        // column validity (fill_null, null_if_*), so they evaluate at column
        // level via `column_eval`. As with Generators, arity and argument shape
        // (e.g. "first argument must be a column name") are validated by the
        // kernels, which carry the precise messages; `infer` only reports the
        // result type so nested transforms type-check.
        m.emplace("lag",
                  BuiltinFn{
                      .min_args = 0,
                      .max_args = -1,
                      .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                          if (a.empty()) {
                              return std::unexpected(std::string(name) + ": expected 2 arguments");
                          }
                          return a[0];
                      },
                      .exec = TransformExec{.column_eval = [](const ir::CallExpr& call,
                                                              const Table& input, std::size_t,
                                                              const ColumnEvalCtx& ctx)
                                                -> std::expected<ComputedColumn, std::string> {
                          return with_argument_column(
                              call, input, ctx,
                              [&](const ir::CallExpr& direct, const Table& argument_table)
                                  -> std::expected<ComputedColumn, std::string> {
                                  auto res = eval_lag_lead_column(direct, argument_table,
                                                                  direct.callee == "lag",
                                                                  ctx.scalars, ctx.externs);
                                  if (!res) {
                                      return std::unexpected(res.error());
                                  }
                                  Nullness validity = Nullness::fresh(std::move(res->validity));
                                  validity.poison = std::move(res->poison);
                                  return ComputedColumn{.column = std::move(res->column),
                                                        .validity = std::move(validity)};
                              });
                      }},
                  });
        m.emplace("lead", m.at("lag"));

        m.emplace("reverse",
                  BuiltinFn{
                      .min_args = 1,
                      .max_args = 1,
                      .infer = [](std::string_view, const std::vector<ExprType>& a) -> IT {
                          return a[0];
                      },
                      .exec = TransformExec{.column_eval = [](const ir::CallExpr& call,
                                                              const Table& input, std::size_t,
                                                              const ColumnEvalCtx& ctx)
                                                -> std::expected<ComputedColumn, std::string> {
                          return with_argument_column(
                              call, input, ctx,
                              [](const ir::CallExpr& direct, const Table& argument_table)
                                  -> std::expected<ComputedColumn, std::string> {
                                  const auto* ref = ir::as_column_ref(*direct.args.at(0));
                                  const auto* entry = ref == nullptr
                                                          ? nullptr
                                                          : argument_table.find_entry(ref->name);
                                  if (entry == nullptr) {
                                      return std::unexpected("reverse: expected a column");
                                  }
                                  const std::size_t rows = argument_table.rows();
                                  std::vector<std::size_t> from(rows);
                                  for (std::size_t row = 0; row < rows; ++row) {
                                      from[row] = rows - 1 - row;
                                  }
                                  Table source;
                                  source.columns.push_back(*entry);
                                  source.index[entry->name] = 0;
                                  Table reversed = gather_rows(source, from);
                                  auto& column = reversed.columns.front();
                                  return ComputedColumn{.column = std::move(*column.column),
                                                        .validity = std::move(column.validity)};
                              });
                      }},
                  });

        m.emplace("with_timezone",
                  BuiltinFn{
                      .min_args = 2,
                      .max_args = 2,
                      .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                          if (a.size() != 2) {
                              return std::unexpected(std::string(name) +
                                                     ": expected 2 arguments (column, zone)");
                          }
                          return ExprType::Timestamp;
                      },
                      .exec = TransformExec{.column_eval = [](const ir::CallExpr& call,
                                                              const Table& input, std::size_t,
                                                              const ColumnEvalCtx& ctx)
                                                -> std::expected<ComputedColumn, std::string> {
                          return with_argument_column(call, input, ctx, eval_with_timezone);
                      }},
                  });

        m.emplace("in_timezone",
                  BuiltinFn{
                      .min_args = 2,
                      .max_args = 2,
                      .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                          if (a.size() != 2) {
                              return std::unexpected(std::string(name) +
                                                     ": expected 2 arguments (column, zone)");
                          }
                          return ExprType::Timestamp;
                      },
                      .exec = TransformExec{.column_eval = [](const ir::CallExpr& call,
                                                              const Table& input, std::size_t,
                                                              const ColumnEvalCtx& ctx)
                                                -> std::expected<ComputedColumn, std::string> {
                          return with_argument_column(call, input, ctx, eval_in_timezone);
                      }},
                  });

        m.emplace("cumsum",
                  BuiltinFn{
                      .min_args = 0,
                      .max_args = -1,
                      .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                          if (a.empty()) {
                              return std::unexpected(std::string(name) + ": expected 1 argument");
                          }
                          return a[0];
                      },
                      .exec = TransformExec{.column_eval = [](const ir::CallExpr& call,
                                                              const Table& input, std::size_t,
                                                              const ColumnEvalCtx& ctx)
                                                -> std::expected<ComputedColumn, std::string> {
                          return with_argument_column(call, input, ctx, eval_running_column);
                      }},
                  });
        m.emplace("cumprod", m.at("cumsum"));
        m.emplace("cummax", m.at("cumsum"));
        m.emplace("cummin", m.at("cumsum"));

        // fill_forward / fill_backward: genuinely ordered (LOCF / NOCB read
        // neighbouring rows), so they stay Transform-kind, column-only.
        m.emplace("fill_forward",
                  BuiltinFn{
                      .min_args = 0,
                      .max_args = -1,
                      .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                          if (a.empty()) {
                              return std::unexpected(std::string(name) +
                                                     ": expected at least 1 argument");
                          }
                          return a[0];
                      },
                      .exec = TransformExec{.column_eval = [](const ir::CallExpr& call,
                                                              const Table& input, std::size_t,
                                                              const ColumnEvalCtx& ctx)
                                                -> std::expected<ComputedColumn, std::string> {
                          return with_argument_column(
                              call, input, ctx,
                              [&](const ir::CallExpr& direct, const Table& argument_table)
                                  -> std::expected<ComputedColumn, std::string> {
                                  auto res =
                                      direct.callee == "fill_forward"
                                          ? eval_fill_forward(direct, argument_table, ctx.exec)
                                          : eval_fill_backward(direct, argument_table, ctx.exec);
                                  if (!res) {
                                      return std::unexpected(res.error());
                                  }
                                  return ComputedColumn{
                                      .column = std::move(res->column),
                                      .validity = Nullness::fresh(std::move(res->validity))};
                              });
                      }},
                  });
        m.emplace("fill_backward", m.at("fill_forward"));

        // ── Null-handling scalars: row-local functions whose *purpose* is
        // null, so their per-row eval opts into receiving a null
        // (NullPolicy::Handles) instead of the
        // central propagation. Each keeps its column kernel as a whole-column
        // fast path for the top-level bare form; the per-row eval is the
        // general form and the semantic reference — the two must agree.
        m.emplace("fill_null",
                  BuiltinFn{
                      .min_args = 0,
                      .max_args = -1,
                      .null_policy = NullPolicy::Handles,
                      .scalar_kernel = ScalarKernel::FillNull,
                      .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                          if (a.size() != 2) {
                              return std::unexpected(std::string(name) +
                                                     ": expected 2 arguments (col, value)");
                          }
                          const bool numeric_widen =
                              a[0] == ExprType::Double && a[1] == ExprType::Int;
                          if (a[1] != a[0] && !numeric_widen) {
                              return std::unexpected(std::string(name) +
                                                     ": fill value must match the column type");
                          }
                          return a[0];
                      },
                      .exec = ScalarExec{.eval = [](std::string_view,
                                                    const std::vector<ScalarValue>& a) -> IV {
                          if (std::holds_alternative<NullScalar>(a[0])) {
                              return a[1];
                          }
                          return a[0];
                      }},
                  });

        m.emplace(
            "null_if_nan",
            BuiltinFn{
                .min_args = 0,
                .max_args = -1,
                .null_policy = NullPolicy::Handles,
                .scalar_kernel = ScalarKernel::FloatClean,
                .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                    if (a.size() != 1) {
                        return std::unexpected(std::string(name) + ": expected 1 argument");
                    }
                    if (a[0] != ExprType::Double) {
                        return std::unexpected(std::string(name) + ": column must be Float64");
                    }
                    return ExprType::Double;
                },
                .exec = ScalarExec{.eval = [](std::string_view name,
                                              const std::vector<ScalarValue>& a) -> IV {
                    if (std::holds_alternative<NullScalar>(a[0])) {
                        return a[0];  // already null: stays null
                    }
                    const auto* d = std::get_if<double>(a.data());
                    if (d == nullptr) {
                        return std::unexpected(std::string(name) + ": column must be Float64");
                    }
                    const bool to_null =
                        name == "null_if_nan" ? std::isnan(*d) : !std::isfinite(*d);
                    return to_null ? ScalarValue{NullScalar{ScalarKind::Double}} : a[0];
                }},
            });
        m.emplace("null_if_not_finite", m.at("null_if_nan"));

        // `__ibex_null_if_none(value, count)`: `value`, or null where `count`
        // is 0. The Python and R frontends write `sum(x)` as
        // `__ibex_null_if_none(sum(x), count(x))` where their contract is
        // SQL's null sum of no values; Ibex's own sum of no values is 0.
        m.emplace("__ibex_null_if_none",
                  BuiltinFn{
                      .min_args = 2,
                      .max_args = 2,
                      .null_policy = NullPolicy::Handles,
                      .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                          if (a.size() != 2 || a[1] != ExprType::Int) {
                              return std::unexpected(std::string(name) +
                                                     ": expected (value, Int64 count)");
                          }
                          return a[0];
                      },
                      .exec = ScalarExec{.eval = [](std::string_view name,
                                                    const std::vector<ScalarValue>& a) -> IV {
                          const auto* count = std::get_if<std::int64_t>(&a[1]);
                          if (count == nullptr && !std::holds_alternative<NullScalar>(a[1])) {
                              return std::unexpected(std::string(name) + ": count must be Int64");
                          }
                          if (count != nullptr && *count != 0) {
                              return a[0];
                          }
                          if (std::holds_alternative<NullScalar>(a[0])) {
                              return a[0];
                          }
                          if (std::holds_alternative<std::int64_t>(a[0])) {
                              return ScalarValue{NullScalar{ScalarKind::Int}};
                          }
                          if (std::holds_alternative<double>(a[0])) {
                              return ScalarValue{NullScalar{ScalarKind::Double}};
                          }
                          if (const auto* dec = std::get_if<DecimalValue>(a.data())) {
                              return ScalarValue{NullScalar{ScalarKind::Decimal, dec->type}};
                          }
                          return std::unexpected(std::string(name) + ": value must be numeric");
                      }},
                  });

        // coalesce(a, b, ...): first non-null argument, per row. The column
        // kernel lives in filter.cpp because its arguments are arbitrary
        // expressions evaluated through eval_value_vec.
        m.emplace("coalesce",
                  BuiltinFn{
                      .min_args = 0,
                      .max_args = -1,
                      .null_policy = NullPolicy::Handles,
                      .scalar_kernel = ScalarKernel::Coalesce,
                      .infer = [](std::string_view, const std::vector<ExprType>& a) -> IT {
                          // A coalesce without a fallback states nothing; the
                          // parser rejects it, and `default = null` is
                          // `coalesce(f(..), null)`.
                          if (a.size() < 2) {
                              return std::unexpected("coalesce: expected a fallback argument");
                          }
                          const bool categorical = std::ranges::any_of(
                              a, [](ExprType type) { return type == ExprType::Categorical; });
                          for (const auto& t : a) {
                              // An Int64 after a Float64 or Decimal: an integer
                              // literal widens (`eval_coalesce_column`).
                              const bool widens = t == ExprType::Int && (a[0] == ExprType::Double ||
                                                                         a[0] == ExprType::Decimal);
                              if (t != a[0] && !widens && (t != ExprType::String || !categorical) &&
                                  (t != ExprType::Categorical || a[0] != ExprType::String)) {
                                  return std::unexpected(coalesce_type_error(a[0], t));
                              }
                          }
                          return categorical ? ExprType::Categorical : a[0];
                      },
                      .exec = ScalarExec{.eval = [](std::string_view,
                                                    const std::vector<ScalarValue>& a) -> IV {
                          for (const auto& v : a) {
                              if (!std::holds_alternative<NullScalar>(v)) {
                                  return v;
                              }
                          }
                          return a.back();  // every argument null
                      }},
                  });

        // rolling_*: the per-call window arg was peeled into the __window_n /
        // __window_ns sentinel named args by lowering; the enclosing `window`
        // clause (if any) arrives via ctx.window as the fallback.
        const BuiltinFn rolling_transform{
            .min_args = 0,
            .max_args = -1,
            .infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
                if (name == "rolling_count") {
                    return ExprType::Int;
                }
                if (name == "rolling_sum" || name == "rolling_min" || name == "rolling_max" ||
                    name == "rolling_first" || name == "rolling_last") {
                    if (a.empty()) {
                        return std::unexpected(std::string(name) + ": expected 1 argument");
                    }
                    return a[0];
                }
                return ExprType::Double;
            },
            .exec = TransformExec{.column_eval = [](const ir::CallExpr& call, const Table& input,
                                                    std::size_t, const ColumnEvalCtx& ctx)
                                      -> std::expected<ComputedColumn, std::string> {
                auto spec = rolling_window_spec(call, ctx.window);
                if (!spec) {
                    return std::unexpected(spec.error());
                }
                // A computed argument is evaluated once, with its validity and
                // poison, beside the input's columns (its rows and time index
                // bound the windows), and the kernel reads it as a column.
                std::optional<Table> with_arguments;
                ir::CallExpr direct = call;
                const std::size_t columns =
                    std::min(ir::rolling_column_count(call.callee), call.args.size());
                for (std::size_t i = 0; i < columns; ++i) {
                    if (call.args[i] == nullptr ||
                        std::holds_alternative<ir::ColumnRef>(call.args[i]->node)) {
                        continue;
                    }
                    auto argument = evaluate_field_carrying(*call.args[i], input,
                                                            RowRange::whole(input.rows()), ctx);
                    if (!argument) {
                        return std::unexpected(std::move(argument.error()));
                    }
                    if (!with_arguments) {
                        with_arguments = input;
                    }
                    const std::string name =
                        "\x1f"
                        "rolling_argument_" +
                        std::to_string(i);
                    with_arguments->add_column(name, std::move(argument->column));
                    with_arguments->columns.back().validity = std::move(argument->validity);
                    direct.args[i] =
                        ir::make_expr_ptr(ir::Expr{.node = ir::ColumnRef{.name = name}});
                }
                return apply_rolling_func(direct, with_arguments ? *with_arguments : input, *spec,
                                          ctx.window_aligned);
            }},
        };
        for (const auto* fn : {
                 "rolling_sum",
                 "rolling_mean",
                 "rolling_min",
                 "rolling_max",
                 "rolling_count",
                 "rolling_median",
                 "rolling_std",
                 "rolling_ewma",
                 "rolling_quantile",
                 "rolling_skew",
                 "rolling_kurtosis",
                 "rolling_cov",
                 "rolling_corr",
                 "rolling_beta",
                 "rolling_first",
                 "rolling_last",
             }) {
            m.emplace(fn, rolling_transform);
        }

        const BuiltinFn polars_rolling{
            .min_args = 5,
            .max_args = 5,
            .infer = [](std::string_view name, const std::vector<ExprType>& args) -> IT {
                if (name.starts_with("__ibex_rolling_rank"))
                    return ExprType::Int;
                if (name.starts_with("__ibex_rolling_avg_rank"))
                    return ExprType::Double;
                return name.starts_with("__ibex_rolling_mean") ? ExprType::Double : args.front();
            },
            .exec = TransformExec{.column_eval =
                                      [](const ir::CallExpr& call, const Table& input, std::size_t,
                                         const ColumnEvalCtx& ctx) {
                                          RollingPartitions partitions{};
                                          if (ctx.exec && (call.callee.ends_with("rank") ||
                                                           call.callee.ends_with("rank_by")))
                                              partitions.workers = group_barrier_worker_count(
                                                  *ctx.exec, input.rows());
                                          return polars_rolling_column(call, input, partitions);
                                      }},
        };
        m.emplace("__ibex_temporal_quantile",
                  BuiltinFn{
                      .min_args = 4,
                      .max_args = 4,
                      .infer = [](std::string_view, const std::vector<ExprType>&) -> IT {
                          return ExprType::Int;
                      },
                      .exec = TransformExec{.column_eval =
                                                [](const ir::CallExpr& call, const Table& input,
                                                   std::size_t, const ColumnEvalCtx&) {
                                                    return polars_temporal_quantile(call, input);
                                                }},
                  });
        m.emplace("__ibex_numeric_quantile",
                  BuiltinFn{
                      .min_args = 3,
                      .max_args = 3,
                      .infer = [](std::string_view, const std::vector<ExprType>&) -> IT {
                          return ExprType::Double;
                      },
                      .exec = TransformExec{.column_eval =
                                                [](const ir::CallExpr& call, const Table& input,
                                                   std::size_t, const ColumnEvalCtx&) {
                                                    return polars_numeric_quantile(call, input);
                                                }},
                  });
        auto edge = polars_rolling;
        edge.min_args = 4;
        edge.exec = TransformExec{
            .column_eval = [](const ir::CallExpr& call, const Table& input, std::size_t,
                              const ColumnEvalCtx&) { return polars_rolling_edge(call, input); }};
        m.emplace("__ibex_rolling_edge", edge);
        auto endpoint = edge;
        endpoint.max_args = -1;
        endpoint.exec = TransformExec{
            .column_eval = [](const ir::CallExpr& call, const Table& input, std::size_t,
                              const ColumnEvalCtx&) { return grouped_endpoint(call, input); }};
        m.emplace("__ibex_grouped_endpoint", endpoint);
        auto diff = endpoint;
        diff.min_args = 3;
        diff.infer = [](std::string_view, const std::vector<ExprType>&) -> IT {
            return ExprType::Double;
        };
        diff.exec = TransformExec{
            .column_eval = [](const ir::CallExpr& call, const Table& input, std::size_t,
                              const ColumnEvalCtx&) { return ordered_diff_column(call, input); }};
        m.emplace("__ibex_ordered_diff", diff);
        auto rank = polars_rolling;
        rank.max_args += 2;
        m.emplace("__ibex_rolling_rank", rank);
        m.emplace("__ibex_rolling_avg_rank", polars_rolling);
        m.emplace("__ibex_rolling_sum", polars_rolling);
        m.emplace("__ibex_rolling_mean", polars_rolling);
        auto indexed_rolling = polars_rolling;
        indexed_rolling.min_args = indexed_rolling.max_args = 6;
        auto indexed_rank = indexed_rolling;
        indexed_rank.max_args += 2;
        m.emplace("__ibex_rolling_rank_by", indexed_rank);
        m.emplace("__ibex_rolling_avg_rank_by", indexed_rolling);
        m.emplace("__ibex_rolling_sum_by", indexed_rolling);
        m.emplace("__ibex_rolling_mean_by", indexed_rolling);

        // window_start() / window_end(): the nominal bounds of the enclosing
        // `window` clause's window for each row (grid boundaries when aligned,
        // else [t-dur, t]). Zero-arg; the duration/alignment arrive via ctx.
        const BuiltinFn window_bound{
            .min_args = 0,
            .max_args = 0,
            .infer = [](std::string_view, const std::vector<ExprType>&) -> IT {
                return ExprType::Timestamp;
            },
            .exec = TransformExec{.column_eval = [](const ir::CallExpr& call, const Table& input,
                                                    std::size_t, const ColumnEvalCtx& ctx)
                                      -> std::expected<ComputedColumn, std::string> {
                if (!ctx.window.has_value()) {
                    return std::unexpected(call.callee + ": requires an enclosing `window` clause");
                }
                return window_bound_column(input, *ctx.window, ctx.window_aligned,
                                           /*want_end=*/call.callee == "window_end");
            }},
        };
        m.emplace("window_start", window_bound);
        m.emplace("window_end", window_bound);

        // ── Aggregates (N→1, per group): reduce a column to one scalar. The
        // registry is the single name-to-ir::AggFunc mapping — execution
        // (aggregate.cpp) resolves the enum through parse_aggregate_func,
        // which reads the AggregateExec payload here.
        const auto agg_infer = [](std::string_view name, const std::vector<ExprType>& a) -> IT {
            if (name == "count" || name == "count_distinct") {
                return ExprType::Int;
            }
            if (name == "sum" || name == "sum_or_null" || name == "min" || name == "max" ||
                name == "first" || name == "last" || name == "first_null" || name == "last_null" ||
                name == "sql_min" || name == "sql_max") {
                // Type-preserving reductions.
                if (a.empty()) {
                    return std::unexpected(std::string(name) + "(): expected column argument");
                }
                return a[0];
            }
            if (name == "join_text") {
                return ExprType::String;
            }
            return ExprType::
                Double;  // mean/median/std/ewma/quantile/skew/kurtosis/cov/corr/corr_or_nan
        };
        for (const auto& [name, func] : ir::kAggregateNames) {
            m.emplace(name, BuiltinFn{
                                .min_args = 0,
                                .max_args = -1,
                                .infer = agg_infer,
                                .exec = AggregateExec{.func = func},
                            });
        }

        // One source of truth for kind: the IR-side classifier (ir::fn_kind,
        // used by lowering/planning, which cannot see this registry) must
        // agree with the exec alternative each entry holds. Checked once, at
        // registry construction.
        for (const auto& [name, fn] : m) {
            validate_builtin(name, fn);
            const auto kind = ir::fn_kind(name);
            if (!kind.has_value() || *kind != fn_kind_of(fn)) {
                invariant_violation(
                    "builtins(): ir::fn_kind disagrees with the registry's exec "
                    "alternative for '" +
                    std::string(name) + "'");
            }
            // Same idea for null behaviour, which the IR side also cannot see.
            // A scalar opts into receiving Null exactly when its result does
            // not simply follow its arguments' presence, so the two tables have
            // one answer between them and disagreeing is a bug in whichever was
            // edited alone. Without this, adding the next `coalesce` and
            // forgetting the IR entry would leave the schema pass quietly
            // proving a column null-free that is not.
            const auto behavior = ir::scalar_null_behavior(name);
            if (behavior.has_value() && (fn.null_policy == NullPolicy::Handles) ==
                                            (*behavior == ir::NullBehavior::Propagates)) {
                invariant_violation(
                    "builtins(): ir::NullBehavior disagrees with the registry's null policy "
                    "for '" +
                    std::string(name) + "'");
            }
        }

        return m;
    }();
    return table;
}

auto find_builtin(std::string_view name) -> const BuiltinFn* {
    const auto& m = builtins();
    const auto it = m.find(name);
    return it == m.end() ? nullptr : &it->second;
}

namespace {

// round(x, mode): lowering resolves the mode to its canonical `RoundMode::Member`
// string literal (SPEC.md Section 3.7), so round is dispatched separately from
// the value-based scalar registry above.
auto extract_ir_round_mode(const ir::Expr& arg) -> std::expected<RoundMode, std::string> {
    if (const auto* literal = std::get_if<ir::Literal>(&arg.node)) {
        if (const auto* text = std::get_if<std::string>(&literal->value)) {
            auto mode = resolve_round_mode(*text);
            if (!mode.has_value()) {
                return std::unexpected("round(): " + mode.error());
            }
            return *mode;
        }
    }
    return std::unexpected("round(): second argument must be a RoundMode such as Nearest");
}

auto apply_round(double v, RoundMode mode) -> std::int64_t {
    switch (mode) {
        case RoundMode::Nearest:
            return static_cast<std::int64_t>(std::llround(v));
        case RoundMode::Bankers:
            return static_cast<std::int64_t>(std::llrint(v));  // FE_TONEAREST: ties to even
        case RoundMode::Floor:
            return static_cast<std::int64_t>(std::floor(v));
        case RoundMode::Ceil:
            return static_cast<std::int64_t>(std::ceil(v));
        case RoundMode::Trunc:
            break;
    }
    return static_cast<std::int64_t>(std::trunc(v));
}

auto apply_decimal_round(const DecimalValue& value, RoundMode mode)
    -> std::expected<DecimalValue, std::string> {
    const int scale = value.type.scale;
    const Int128 divisor = decimal::pow10(scale);
    Int128 quotient = value.units / divisor;
    const Int128 remainder = value.units % divisor;
    const bool has_remainder = remainder != 0;
    bool increment = false;
    if (mode == RoundMode::Floor) {
        increment = value.units < 0 && has_remainder;
    } else if (mode == RoundMode::Ceil) {
        increment = value.units > 0 && has_remainder;
    } else if (mode == RoundMode::Nearest || mode == RoundMode::Bankers) {
        const Int128 magnitude = remainder < 0 ? -remainder : remainder;
        const Int128 half = divisor / 2;
        increment = magnitude > half ||
                    (magnitude == half && (mode == RoundMode::Nearest || (quotient % 2) != 0));
    }
    if (increment) {
        quotient += value.units < 0 ? -1 : 1;
    }
    const auto precision = static_cast<std::uint8_t>(
        std::min<int>(decimal::kMaxPrecision, std::max<int>(1, value.type.precision - scale + 1)));
    const DecimalType type{.precision = precision, .scale = 0};
    if (!decimal::fits(quotient, precision)) {
        return std::unexpected(decimal_overflow(type));
    }
    return DecimalValue{.units = quotient, .type = type};
}

}  // namespace

namespace {

/// Whether `expr` is a duration literal or a sum, multiple or remainder of
/// one, and so a count of nanoseconds.
auto counts_nanos(const ir::Expr& expr) -> bool {
    if (const auto* literal = std::get_if<ir::Literal>(&expr.node)) {
        return literal->duration;
    }
    const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node);
    return bin != nullptr && bin->op != ir::ArithmeticOp::Div &&
           (counts_nanos(*bin->left) || counts_nanos(*bin->right));
}

enum class DateUnit : std::uint8_t { None, Date, Days };

/// What `expr` measures in days: a date, or a difference of two.
auto date_unit(const ir::Expr& expr, const ScalarRegistry* scalars,
               const std::function<const ColumnValue*(const std::string&)>& column) -> DateUnit {
    if (const auto* ref = std::get_if<ir::ColumnRef>(&expr.node)) {
        if (const auto* values = ref->lexical ? nullptr : column(ref->name)) {
            return std::holds_alternative<Column<Date>>(*values) ? DateUnit::Date : DateUnit::None;
        }
        if (scalars != nullptr) {
            if (const auto it = scalars->find(ref->name);
                it != scalars->end() && scalar_kind(it->second) == ScalarKind::Date) {
                return DateUnit::Date;
            }
        }
        return DateUnit::None;
    }
    if (const auto* literal = std::get_if<ir::Literal>(&expr.node)) {
        return std::holds_alternative<Date>(literal->value) ? DateUnit::Date : DateUnit::None;
    }
    if (const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node)) {
        if (bin->op == ir::ArithmeticOp::Div) {
            return DateUnit::None;
        }
        const DateUnit left = date_unit(*bin->left, scalars, column);
        const DateUnit right = date_unit(*bin->right, scalars, column);
        if (left == DateUnit::Date && right == DateUnit::Date) {
            return DateUnit::Days;
        }
        if (left == DateUnit::Date || right == DateUnit::Date) {
            return DateUnit::Date;
        }
        return left == DateUnit::Days || right == DateUnit::Days ? DateUnit::Days : DateUnit::None;
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node); call != nullptr) {
        // The calls that give back one of their first argument's values, or
        // its size.
        if (call->callee == "Date") {
            return DateUnit::Date;
        }
        constexpr std::array<std::string_view, 10> kKeepsUnit{
            "lag", "lead", "min", "max", "first", "last", "coalesce", "pmin", "pmax", "abs"};
        if (!call->args.empty() &&
            std::ranges::find(kKeepsUnit, call->callee) != kKeepsUnit.end()) {
            return date_unit(*call->args.front(), scalars, column);
        }
    }
    return DateUnit::None;
}

}  // namespace

auto duration_unit_error(const ir::Expr& left, const ir::Expr& right, const ScalarRegistry* scalars,
                         const std::function<const ColumnValue*(const std::string&)>& column)
    -> std::optional<std::string> {
    const bool left_nanos = counts_nanos(left);
    if (left_nanos == counts_nanos(right)) {
        return std::nullopt;
    }
    switch (date_unit(left_nanos ? right : left, scalars, column)) {
        case DateUnit::Date:
            return "a Date moves by whole days, not by a duration: write `date + 1`, not "
                   "`date + 1d`";
        case DateUnit::Days:
            return "a difference of Dates counts days, not a duration: write `a - b > 7`, not "
                   "`a - b > 7d`";
        case DateUnit::None:
            break;
    }
    return std::nullopt;
}

auto infer_expr_type(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars,
                     const ExternRegistry* externs) -> std::expected<ExprType, std::string> {
    if (const auto* col = std::get_if<ir::ColumnRef>(&expr.node)) {
        // `^name` resolves in lexical scope only, so the input's columns are
        // skipped even when one shares the name.
        const auto* source = col->lexical ? nullptr : input.find(col->name);
        if (source == nullptr) {
            if (scalars != nullptr) {
                if (const auto it = scalars->find(col->name); it != scalars->end()) {
                    // A binding's type, null or not (a null records its kind).
                    return expr_type_of_kind(scalar_kind(it->second));
                }
            }
            if (col->lexical) {
                return std::unexpected("'^" + col->name +
                                       "' does not resolve to a lexical binding");
            }
            return std::unexpected("unknown column in expression: " + col->name +
                                   " (available: " + format_columns(input) + ")");
        }
        // Most physical consumers intentionally see a categorical as String.
        // Expression inference retains the representation so CASE/coalesce can
        // plan a categorical result without changing aggregate signatures.
        return std::holds_alternative<Column<Categorical>>(*source) ? ExprType::Categorical
                                                                    : expr_type_for_column(*source);
    }
    if (const auto* lit = std::get_if<ir::Literal>(&expr.node)) {
        // Visited rather than tested alternative by alternative: a literal
        // arm that falls through to String allocates a String column for a
        // `date"..."`/`ts"..."` value that evaluation then hands back as a
        // Date/Timestamp, which the column append rejects. An
        // exhaustive visit makes a new Literal alternative a compile error
        // instead.
        return std::visit(
            [](const auto& value) -> ExprType {
                using T = std::decay_t<decltype(value)>;
                if constexpr (std::is_same_v<T, std::int64_t>) {
                    return ExprType::Int;
                } else if constexpr (std::is_same_v<T, double>) {
                    return ExprType::Double;
                } else if constexpr (std::is_same_v<T, bool>) {
                    return ExprType::Bool;
                } else if constexpr (std::is_same_v<T, Date>) {
                    return ExprType::Date;
                } else if constexpr (std::is_same_v<T, Timestamp>) {
                    return ExprType::Timestamp;
                } else if constexpr (std::is_same_v<T, DecimalValue>) {
                    return ExprType::Decimal;
                } else if constexpr (std::is_same_v<T, NullScalar>) {
                    return expr_type_of_kind(value.kind);
                } else if constexpr (std::is_same_v<T, ir::ValueListPtr>) {
                    throw std::logic_error("a list of values has no scalar type");
                } else {
                    static_assert(std::is_same_v<T, std::string>);
                    return ExprType::String;
                }
            },
            lit->value);
    }
    if (const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node)) {
        if (auto error =
                duration_unit_error(*bin->left, *bin->right, scalars,
                                    [&](const std::string& name) { return input.find(name); })) {
            return std::unexpected(std::move(*error));
        }
        auto left = infer_expr_type(*bin->left, input, scalars, externs);
        if (!left) {
            return left;
        }
        auto right = infer_expr_type(*bin->right, input, scalars, externs);
        if (!right) {
            return right;
        }
        if (left.value() == ExprType::Decimal || right.value() == ExprType::Decimal) {
            // A decimal meets only exact operands: another decimal, an Int64
            // (exactly Decimal(19, 0)), or a float *literal*, read back from
            // its text. A Float64 column is rejected rather than silently
            // rounding every exact value it touches.
            const bool left_dec = left.value() == ExprType::Decimal;
            const ExprType other = left_dec ? right.value() : left.value();
            const ir::Expr& other_expr = left_dec ? *bin->right : *bin->left;
            const bool exact_other = other == ExprType::Decimal || other == ExprType::Int ||
                                     (other == ExprType::Double && is_float_literal(other_expr));
            if (!exact_other) {
                return std::unexpected(
                    other == ExprType::Double
                        ? "cannot mix Decimal and Float64 in arithmetic; convert one side "
                          "explicitly with Decimal(x, precision, scale) or Float64(x)"
                        : "Decimal arithmetic needs Decimal or Int64 operands");
            }
            if (bin->op == ir::ArithmeticOp::Div) {
                return ExprType::Double;
            }
            auto type = infer_decimal_type(expr, input, scalars);
            if (!type) {
                return std::unexpected(type.error());
            }
            return ExprType::Decimal;
        }
        if (left.value() == ExprType::String || right.value() == ExprType::String ||
            left.value() == ExprType::Categorical || right.value() == ExprType::Categorical) {
            return std::unexpected("string arithmetic not supported");
        }
        if (left.value() == ExprType::Date || right.value() == ExprType::Date ||
            left.value() == ExprType::Timestamp || right.value() == ExprType::Timestamp) {
            const bool add = bin->op == ir::ArithmeticOp::Add;
            const bool sub = bin->op == ir::ArithmeticOp::Sub;
            const auto is_temporal = [](ExprType type) {
                return type == ExprType::Date || type == ExprType::Timestamp;
            };
            if (sub && is_temporal(left.value()) && left.value() == right.value()) {
                return ExprType::Int;
            }
            if ((add || sub) && is_temporal(left.value()) && right.value() == ExprType::Int) {
                return left.value();
            }
            if (add && left.value() == ExprType::Int && is_temporal(right.value())) {
                return right.value();
            }
            return std::unexpected(std::string(kTemporalArithmeticError));
        }
        if (left.value() == ExprType::Bool || right.value() == ExprType::Bool) {
            // Not an implicit 0/1 (SPEC 3.2): `n / b` would be `n` or a division
            // by zero. Counting a predicate is spelled `Int64(b)`.
            return std::unexpected(
                "Bool arithmetic not supported; convert explicitly with Int64(x)");
        }
        if (bin->op == ir::ArithmeticOp::Div) {
            return ExprType::Double;
        }
        if (left.value() == ExprType::Double || right.value() == ExprType::Double) {
            return ExprType::Double;
        }
        return ExprType::Int;
    }
    // Boolean-producing nodes are valid in value position (a `Column<Bool>`):
    // comparisons, logical connectives, and `is_null` / `is_not_null`.
    if (std::holds_alternative<ir::CompareExpr>(expr.node) ||
        std::holds_alternative<ir::LogicalExpr>(expr.node) ||
        std::holds_alternative<ir::IsNullExpr>(expr.node)) {
        return ExprType::Bool;
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        if (call->callee == "__null") {
            if (!call->args.empty()) {
                return std::unexpected("NULL takes no arguments");
            }
            return std::unexpected(std::string(kUntypedNullError));
        }
        if (call->callee == "panic") {
            return std::unexpected(std::string(kUntypedPanicError));
        }
        if (call->callee == "__case") {
            if (call->args.empty() || call->args.size() % 2 == 0) {
                return std::unexpected("case: expected condition/value arm pairs followed by else");
            }
            for (std::size_t i = 0; i + 1 < call->args.size(); i += 2) {
                auto condition = infer_expr_type(*call->args[i], input, scalars, externs);
                if (!condition) {
                    return condition;
                }
                if (*condition != ExprType::Bool) {
                    return std::unexpected("case: each condition must have type Bool");
                }
            }
            std::optional<ExprType> result;
            bool categorical_result = false;
            // The value arms are the odd arguments, then `else` last: every one
            // is checked, whichever a row would take.
            std::vector<std::size_t> values;
            for (std::size_t i = 1; i + 1 < call->args.size(); i += 2) {
                values.push_back(i);
            }
            values.push_back(call->args.size() - 1);
            for (const std::size_t i : values) {
                const auto* null_arm = std::get_if<ir::CallExpr>(&call->args[i]->node);
                if ((null_arm != nullptr && null_arm->callee == "__null") ||
                    ir::is_panic_call(*call->args[i])) {
                    continue;  // NULL and panic take the type of the other arms
                }
                auto type = infer_expr_type(*call->args[i], input, scalars, externs);
                if (!type) {
                    return type;
                }
                categorical_result = categorical_result || *type == ExprType::Categorical;
                if (!result.has_value()) {
                    result = *type;
                } else if (*result == ExprType::Int && *type == ExprType::Double) {
                    result = ExprType::Double;
                } else if ((*result != ExprType::Double || *type != ExprType::Int) &&
                           (*result != ExprType::Categorical || *type != ExprType::String) &&
                           (*result != ExprType::String || *type != ExprType::Categorical) &&
                           *result != *type) {
                    return std::unexpected(
                        "case: all value arms must have the same type (or Int/Float)");
                }
            }
            if (!result.has_value()) {
                return std::unexpected(
                    "case: at least one arm must provide a value (not NULL or panic)");
            }
            return categorical_result ? ExprType::Categorical : *result;
        }
        if (ir::takes_list(call->callee)) {
            const auto* list = ir::list_argument(*call);
            if (list == nullptr) {
                return std::unexpected(call->callee + ": expected a list");
            }
            const bool finds = call->callee == "index_in";
            auto type = infer_expr_type(*call->args[finds ? 0 : 1], input, scalars, externs);
            if (!type) {
                return type;
            }
            if (finds) {
                if (auto why = index_in_type_error(*type, *list); !why.empty()) {
                    return std::unexpected(std::move(why));
                }
                return ExprType::Int;
            }
            if (*type != ExprType::Int) {
                return std::unexpected("__ibex_list_get: the index must be Int");
            }
            if (list_value_type(*list) == ExprType::Decimal) {
                return std::unexpected("__ibex_list_get: does not take Decimal values");
            }
            return list_value_type(*list);
        }
        // Pure row-wise scalar builtins: single source of truth (see
        // builtins()). Both this pass and eval_call_columns dispatch here.
        if (const auto it = builtins().find(call->callee); it != builtins().end()) {
            const auto& fn = it->second;
            const auto argc = static_cast<int>(call->args.size());
            if (argc < fn.min_args || (fn.max_args >= 0 && argc > fn.max_args)) {
                return std::unexpected(std::string(call->callee) + ": wrong number of arguments");
            }
            std::vector<ExprType> arg_types;
            arg_types.reserve(call->args.size());
            for (std::size_t a = 0; a < call->args.size(); ++a) {
                const auto& arg = call->args[a];
                // `coalesce(x, ..., panic("..."))` and `coalesce(x, ..., null)`
                // (what `default = null` is): a panic or NULL last takes the type
                // of the other arguments. Anywhere else it is an error below.
                if (call->callee == "coalesce" && a + 1 == call->args.size() && a > 0 &&
                    (ir::is_panic_call(*arg) || [&] {
                        const auto* null_call = std::get_if<ir::CallExpr>(&arg->node);
                        return null_call != nullptr && null_call->callee == "__null";
                    }())) {
                    arg_types.push_back(arg_types.front());
                    continue;
                }
                auto t = infer_expr_type(*arg, input, scalars, externs);
                if (!t) {
                    return t;
                }
                // Categorical is a physical String representation. Only
                // CASE/coalesce preserve it; every other builtin keeps its
                // established String-facing signature (length, like, etc.).
                arg_types.push_back(call->callee == "coalesce" || *t != ExprType::Categorical
                                        ? *t
                                        : ExprType::String);
            }
            auto result = fn.infer(call->callee, arg_types);
            if (const auto* fallback = ir::cast_default(*call);
                result && fallback && !ir::is_panic_call(*fallback)) {
                auto other = infer_expr_type(*fallback, input, scalars, externs);
                if (!other) {
                    return other;
                }
                const bool widens = *other == ExprType::Int &&
                                    (*result == ExprType::Double || *result == ExprType::Decimal);
                if (*other != *result && !widens) {
                    std::string_view cast = call->callee;
                    cast.remove_prefix(
                        std::min(cast.size(), std::string_view{"__ibex_try_"}.size()));
                    const bool int_widens =
                        *result == ExprType::Double || *result == ExprType::Decimal;
                    return std::unexpected(std::string(cast) + "(): `default =` must have type " +
                                           user_type_name(*result) +
                                           (int_widens ? " (or Int, which widens)" : "") +
                                           ", got " + user_type_name(*other));
                }
            }
            return result;
        }
        // round(x, mode): mode is a RoundMode literal, so it is dispatched apart
        // from the value-based registry. Always yields Int64.
        if (call->callee == "round") {
            if (call->args.size() != 2) {
                return std::unexpected("round: expected 2 arguments (value, mode)");
            }
            auto mode = extract_ir_round_mode(*call->args[1]);
            if (!mode) {
                return std::unexpected(mode.error());
            }
            auto arg_type = infer_expr_type(*call->args[0], input, scalars, externs);
            if (!arg_type) {
                return arg_type;
            }
            if (*arg_type != ExprType::Int && *arg_type != ExprType::Double &&
                *arg_type != ExprType::Decimal) {
                return std::unexpected("round: first argument must be numeric");
            }
            return *arg_type == ExprType::Decimal ? ExprType::Decimal : ExprType::Int;
        }
        // Transforms (rolling/cum/lag/lead/fill/null_if_*) infer through the
        // registry entries above, same as Scalars and Generators.
        // Extern scalar function lookup
        if (externs == nullptr) {
            return std::unexpected("unknown function in expression: " + call->callee);
        }
        const auto* fn = externs->find(call->callee);
        if (fn == nullptr) {
            return std::unexpected("unknown function in expression: " + call->callee);
        }
        // A column function's result has the registered element kind; its
        // arguments are checked when it runs.
        if (fn->kind == ExternReturnKind::Column && fn->scalar_kind.has_value()) {
            return expr_type_of_kind(*fn->scalar_kind);
        }
        if (fn->kind != ExternReturnKind::Scalar || !fn->scalar_kind.has_value()) {
            return std::unexpected("function not usable in expression: " + call->callee);
        }
        std::size_t scalar_begin = 0;
        if (fn->first_arg_is_table) {
            if (call->args.empty()) {
                return std::unexpected(call->callee + " requires a table first argument");
            }
            const auto* table_call = std::get_if<ir::CallExpr>(&call->args.front()->node);
            const auto* table_fn =
                table_call == nullptr ? nullptr : externs->find(table_call->callee);
            if (table_fn == nullptr || table_fn->kind != ExternReturnKind::Table ||
                table_fn->first_arg_is_table) {
                return std::unexpected(call->callee +
                                       ": first argument must be a table-returning extern call");
            }
            scalar_begin = 1;
        }
        for (std::size_t i = scalar_begin; i < call->args.size(); ++i) {
            const auto& arg = call->args[i];
            auto arg_type = infer_expr_type(*arg, input, scalars, externs);
            if (!arg_type) {
                return arg_type;
            }
        }
        return expr_type_of_kind(fn->scalar_kind.value());
    }
    return std::unexpected("unsupported expression");
}

auto infer_decimal_type(const ir::Expr& expr, const Table& input, const ScalarRegistry* scalars)
    -> std::expected<DecimalType, std::string> {
    if (const auto* col = std::get_if<ir::ColumnRef>(&expr.node)) {
        if (const auto* source = col->lexical ? nullptr : input.find(col->name)) {
            if (const auto* d = std::get_if<Column<Decimal>>(source)) {
                return decimal_type_of(*d);
            }
            if (std::holds_alternative<Column<std::int64_t>>(*source)) {
                return decimal::kInt64Type;
            }
            return std::unexpected("column '" + col->name + "' is not Decimal");
        }
        if (scalars != nullptr) {
            if (const auto it = scalars->find(col->name); it != scalars->end()) {
                if (const auto* d = std::get_if<DecimalValue>(&it->second)) {
                    return d->type;
                }
                if (const auto* null = std::get_if<NullScalar>(&it->second);
                    null != nullptr && null->kind == ScalarKind::Decimal) {
                    return null->decimal;
                }
                if (std::holds_alternative<std::int64_t>(it->second)) {
                    return decimal::kInt64Type;
                }
            }
        }
        return std::unexpected("'" + col->name + "' is not Decimal");
    }
    if (const auto* lit = std::get_if<ir::Literal>(&expr.node)) {
        if (const auto* d = std::get_if<DecimalValue>(&lit->value)) {
            return d->type;
        }
        if (std::holds_alternative<std::int64_t>(lit->value)) {
            return decimal::kInt64Type;
        }
        if (const auto* f = std::get_if<double>(&lit->value)) {
            auto v = decimal::literal_from_double(*f);
            if (!v) {
                return std::unexpected(v.error());
            }
            return v->type;
        }
        if (const auto* null = std::get_if<NullScalar>(&lit->value);
            null != nullptr && null->kind == ScalarKind::Decimal) {
            return null->decimal;
        }
        return std::unexpected("literal is not Decimal");
    }
    if (const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node)) {
        auto left = infer_decimal_type(*bin->left, input, scalars);
        if (!left) {
            return left;
        }
        auto right = infer_decimal_type(*bin->right, input, scalars);
        if (!right) {
            return right;
        }
        return decimal_arith_type(bin->op, *left, *right);
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        if ((call->callee == "abs" || call->callee == "rolling_min" ||
             call->callee == "rolling_max" || call->callee == "rolling_first" ||
             call->callee == "rolling_last" || call->callee == "cummax" ||
             call->callee == "cummin") &&
            !call->args.empty()) {
            return infer_decimal_type(*call->args[0], input, scalars);
        }
        if ((call->callee == "cumsum" || call->callee == "rolling_sum") && !call->args.empty()) {
            auto input_type = infer_decimal_type(*call->args[0], input, scalars);
            if (!input_type) {
                return input_type;
            }
            return decimal::sum_result_type(*input_type);
        }
        if ((call->callee == "abs" || call->callee == "round") && !call->args.empty()) {
            auto input_type = infer_decimal_type(*call->args[0], input, scalars);
            if (!input_type) {
                return input_type;
            }
            if (call->callee == "abs") {
                return *input_type;
            }
            const auto precision = static_cast<std::uint8_t>(
                std::min<int>(decimal::kMaxPrecision,
                              std::max<int>(1, input_type->precision - input_type->scale + 1)));
            return DecimalType{.precision = precision, .scale = 0};
        }
        if ((call->callee == "Decimal" || call->callee == "__ibex_try_Decimal") &&
            call->args.size() == 3) {
            const auto* p = std::get_if<ir::Literal>(&call->args[1]->node);
            const auto* s = std::get_if<ir::Literal>(&call->args[2]->node);
            const auto* pi = p != nullptr ? std::get_if<std::int64_t>(&p->value) : nullptr;
            const auto* si = s != nullptr ? std::get_if<std::int64_t>(&s->value) : nullptr;
            if (pi == nullptr || si == nullptr) {
                return std::unexpected(
                    "Decimal(x, precision, scale): precision and scale must "
                    "be integer literals");
            }
            const DecimalType t{.precision = static_cast<std::uint8_t>(*pi),
                                .scale = static_cast<std::uint8_t>(*si)};
            if (*pi < 1 || *pi > decimal::kMaxPrecision || *si < 0 || *si > *pi) {
                return std::unexpected("unsupported " + decimal::type_name(t));
            }
            return t;
        }
        // CASE arms and coalesce arguments: the narrowest type holding every
        // non-NULL alternative exactly.
        if (call->callee == "__case" || call->callee == "coalesce") {
            std::optional<DecimalType> result;
            for (std::size_t i = 0; i < call->args.size(); ++i) {
                if (call->callee == "__case" && i + 1 < call->args.size() && i % 2 == 0) {
                    continue;  // a condition, not a value arm
                }
                const auto* null_arm = std::get_if<ir::CallExpr>(&call->args[i]->node);
                if ((null_arm != nullptr && null_arm->callee == "__null") ||
                    ir::is_panic_call(*call->args[i])) {
                    continue;
                }
                auto t = infer_decimal_type(*call->args[i], input, scalars);
                if (!t) {
                    return t;
                }
                result = result.has_value() ? decimal::union_type(*result, *t) : *t;
            }
            if (result.has_value()) {
                return *result;
            }
        }
    }
    return std::unexpected("cannot determine the Decimal precision and scale of this expression");
}

auto evaluate_row_count_expr_impl(const ir::Expr& expr, const ScalarRegistry* scalars,
                                  const ExternRegistry* externs)
    -> std::expected<std::size_t, std::string> {
    auto value = evaluate_scalar_expr(expr, scalars, externs);
    if (!value) {
        return std::unexpected("row count expression: " + value.error());
    }
    if (is_null_scalar(value.value())) {
        return std::unexpected("row count expression is null; a count must be a present value");
    }
    if (const auto* i = std::get_if<std::int64_t>(&value.value())) {
        if (*i < 0) {
            return std::unexpected("row count expression must be non-negative");
        }
        return static_cast<std::size_t>(*i);
    }
    return std::unexpected("row count expression must evaluate to Int64");
}

// ── Column evaluation of calls ────────────────────────────────────────────────
//
// Every field is typed before any row runs (`infer_expr_type`), and a call is
// evaluated over columns: its arguments as columns over the field's rows, then
// the function applied element by element into a column of the call's type.
// Nulls are validity bits throughout.

auto cell_value(const ColResult& arg, std::size_t i) -> ScalarValue {
    const std::size_t at = arg.offset + i;
    if (const auto* validity = arg.get_validity(); validity != nullptr && !(*validity)[at]) {
        return ScalarValue{null_of_column(deref_col(arg))};
    }
    return std::visit(
        [&](const auto& column) -> ScalarValue {
            using ColType = std::decay_t<decltype(column)>;
            if constexpr (std::is_same_v<ColType, Column<Categorical>> ||
                          std::is_same_v<ColType, Column<std::string>>) {
                return std::string(column[at]);
            } else if constexpr (std::is_same_v<ColType, Column<Decimal>>) {
                return DecimalValue{.units = column[at].units, .type = decimal_type_of(column)};
            } else {
                return column[at];
            }
        },
        deref_col(arg));
}

auto is_row_local(const ir::Expr& expr) -> bool {
    return std::visit(
        [](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef> || std::is_same_v<T, ir::Literal>) {
                return true;
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                return is_row_local(*node.left) && is_row_local(*node.right);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return is_row_local(*node.left) &&
                       (node.right == nullptr || is_row_local(*node.right));
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return is_row_local(*node.operand);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                if (const auto* fn = find_builtin(node.callee);
                    fn != nullptr && is_column_only(*fn)) {
                    return false;
                }
                return std::ranges::all_of(node.args,
                                           [](const auto& arg) { return is_row_local(*arg); }) &&
                       std::ranges::all_of(node.named_args, [](const auto& named) {
                           return is_row_local(*named.value);
                       });
            } else {
                return false;
            }
        },
        expr.node);
}

auto expr_calls_extern(const ir::Expr& expr, const ExternRegistry* externs) -> bool {
    if (externs == nullptr) {
        return false;
    }
    return std::visit(
        [&](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::BinaryExpr> || std::is_same_v<T, ir::CompareExpr>) {
                return expr_calls_extern(*node.left, externs) ||
                       expr_calls_extern(*node.right, externs);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return expr_calls_extern(*node.left, externs) ||
                       (node.right != nullptr && expr_calls_extern(*node.right, externs));
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return expr_calls_extern(*node.operand, externs);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                if (find_builtin(node.callee) == nullptr && externs->find(node.callee) != nullptr) {
                    return true;
                }
                return std::ranges::any_of(
                           node.args,
                           [&](const auto& arg) { return expr_calls_extern(*arg, externs); }) ||
                       std::ranges::any_of(node.named_args, [&](const auto& named) {
                           return expr_calls_extern(*named.value, externs);
                       });
            } else {
                return false;
            }
        },
        expr.node);
}

/// The column metadata (time zone) of a Timestamp expression that takes its
/// values from its arguments unchanged. The first argument that is a column
/// decides, as it does for an eager `coalesce`; a literal or scalar has no zone
/// to state. Nullopt when no argument states one.
// NOLINTNEXTLINE(misc-no-recursion)
auto infer_timestamp_meta(const ir::Expr& expr, const Table& input) -> std::optional<ColumnMeta> {
    if (const auto* col = std::get_if<ir::ColumnRef>(&expr.node)) {
        const auto* source = col->lexical ? nullptr : input.find(col->name);
        const auto* stamps = source != nullptr ? std::get_if<Column<Timestamp>>(source) : nullptr;
        return stamps != nullptr ? std::optional{stamps->meta()} : std::nullopt;
    }
    if (const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node)) {
        // A moved timestamp: `t + 5m`, `5m + t`.
        const auto left = infer_timestamp_meta(*bin->left, input);
        return left.has_value() ? left : infer_timestamp_meta(*bin->right, input);
    }
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr) {
        return std::nullopt;
    }
    if (call->callee == "window_start" || call->callee == "window_end") {
        // A window's bounds are instants in the time index's zone.
        return input.time_index().has_value()
                   ? infer_timestamp_meta(
                         ir::Expr{.node = ir::ColumnRef{.name = *input.time_index()}}, input)
                   : std::nullopt;
    }
    const bool is_case = call->callee == "__case";
    static constexpr std::array<std::string_view, 13> kKeepsValues{
        "coalesce",    "fill_null",     "fill_forward", "fill_backward", "pmin",
        "pmax",        "lag",           "lead",         "rep",           "rolling_min",
        "rolling_max", "rolling_first", "rolling_last"};
    if (!is_case && !std::ranges::contains(kKeepsValues, call->callee)) {
        return std::nullopt;
    }
    for (std::size_t i = 0; i < call->args.size(); ++i) {
        if (is_case && i + 1 < call->args.size() && i % 2 == 0) {
            continue;  // a condition, not a value arm
        }
        if (auto meta = infer_timestamp_meta(*call->args[i], input)) {
            return meta;
        }
    }
    return std::nullopt;
}

namespace {

// An empty column of the field's static type.
auto typed_column_for(ExprType type, const ir::Expr& expr, const Table& input,
                      const ScalarRegistry* scalars) -> std::expected<ColumnValue, std::string> {
    switch (type) {
        case ExprType::Int:
            return Column<std::int64_t>{};
        case ExprType::Double:
            return Column<double>{};
        case ExprType::Bool:
            return Column<bool>{};
        case ExprType::String:
            return Column<std::string>{};
        case ExprType::Categorical:
            return Column<Categorical>{};
        case ExprType::Date:
            return Column<Date>{};
        case ExprType::Timestamp: {
            Column<Timestamp> stamps;
            stamps.set_meta(infer_timestamp_meta(expr, input).value_or(ColumnMeta{}));
            return stamps;
        }
        case ExprType::Decimal: {
            auto decimal = infer_decimal_type(expr, input, scalars);
            if (!decimal) {
                return std::unexpected(decimal.error());
            }
            return make_decimal_column(*decimal);
        }
    }
    return std::unexpected("evaluate_field: unknown expression type");
}

// Append a null row: a placeholder payload the validity bit masks.
void append_null(ColumnValue& column) {
    std::visit(
        [](auto& col) {
            using ColType = std::decay_t<decltype(col)>;
            if constexpr (std::is_same_v<typename ColType::value_type, std::string_view>) {
                col.push_back(std::string_view{});
            } else {
                col.push_back(typename ColType::value_type{});
            }
        },
        column);
}

// Append a present value to a column of the field's type (Int widens to
// Float, a Decimal is fitted to the column's precision and scale).
auto append_value(ColumnValue& column, const ScalarValue& value)
    -> std::expected<void, std::string> {
    // Fitting a value to the column's Decimal(p, s) can overflow, which is a
    // query error -- so it is handled here, where one can be returned.
    if (auto* dec_col = std::get_if<Column<Decimal>>(&column)) {
        auto units = fit_decimal(value, decimal_type_of(*dec_col));
        if (!units) {
            return std::unexpected(units.error());
        }
        dec_col->push_back(Decimal{*units});
        return {};
    }
    std::visit(
        [&](auto& col) {
            using ColType = std::decay_t<decltype(col)>;
            using ValueType = ColType::value_type;
            if constexpr (std::is_same_v<ValueType, std::int64_t>) {
                if (const auto* int_value = std::get_if<std::int64_t>(&value)) {
                    col.push_back(*int_value);
                } else if (const auto* double_value = std::get_if<double>(&value)) {
                    col.push_back(static_cast<std::int64_t>(*double_value));
                } else {
                    invariant_violation(
                        "evaluate_field: expected Int64-compatible expression value");
                }
            } else if constexpr (std::is_same_v<ValueType, double>) {
                if (const auto* int_value = std::get_if<std::int64_t>(&value)) {
                    col.push_back(static_cast<double>(*int_value));
                } else if (const auto* double_value = std::get_if<double>(&value)) {
                    col.push_back(*double_value);
                } else {
                    invariant_violation(
                        "evaluate_field: expected Float64-compatible expression value");
                }
            } else if constexpr (std::is_same_v<ValueType, bool>) {
                if (const auto* bool_value = std::get_if<bool>(&value)) {
                    col.push_back(*bool_value);
                } else if (const auto* int_value = std::get_if<std::int64_t>(&value)) {
                    col.push_back(*int_value != 0);
                } else {
                    invariant_violation(
                        "evaluate_field: expected Bool-compatible expression value");
                }
            } else if constexpr (std::is_same_v<ValueType, std::string_view>) {
                // Column<std::string>::value_type is std::string_view; the
                // ScalarValue holds an owned std::string, which push_back copies
                // into the column's arena.
                if (const auto* v = std::get_if<std::string>(&value)) {
                    col.push_back(*v);
                } else {
                    invariant_violation("evaluate_field: expected String expression value");
                }
            } else if constexpr (std::is_same_v<ValueType, Date>) {
                if (const auto* date_value = std::get_if<Date>(&value)) {
                    col.push_back(*date_value);
                } else if (const auto* int_value = std::get_if<std::int64_t>(&value)) {
                    col.push_back(int64_to_date_checked(*int_value));
                } else {
                    invariant_violation(
                        "evaluate_field: expected Date-compatible expression value");
                }
            } else if constexpr (std::is_same_v<ValueType, Timestamp>) {
                if (const auto* timestamp_value = std::get_if<Timestamp>(&value)) {
                    col.push_back(*timestamp_value);
                } else if (const auto* int_value = std::get_if<std::int64_t>(&value)) {
                    col.push_back(Timestamp{*int_value});
                } else {
                    invariant_violation(
                        "evaluate_field: expected Timestamp-compatible expression value");
                }
            }
        },
        column);
    return {};
}

auto is_null_call(const ir::Expr& expr) -> bool {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    return call != nullptr && call->callee == "__null" && call->args.empty();
}

// An argument column over some rows, read back by position. `by_row` when it
// was evaluated over every row of the field (indexed by row), otherwise over
// the selected rows only (indexed by position among them).
struct RowsValue {
    ColResult column;
    bool by_row;
};

auto gather_expr_rows(const ir::Expr& expr, const Table& input, RowRange range,
                      const std::vector<std::size_t>& rows) -> Table {
    std::vector<ir::ColumnRef> refs;
    ir::collect_expr_columns(expr, refs);
    Table narrow;
    for (const auto& ref : refs) {
        if (ref.lexical || narrow.find(ref.name) != nullptr) {
            continue;
        }
        if (const auto* entry = input.find_entry(ref.name)) {
            narrow.add_column_from(ref.name, *entry);
        }
    }
    std::vector<std::uint64_t> absolute;
    absolute.reserve(rows.size());
    for (const std::size_t row : rows) {
        absolute.push_back(range.begin + row);
    }
    Table subset = gather_rows(narrow, absolute);
    subset.logical_rows = rows.size();
    return subset;
}

// `expr` over the `rows` (relative to `range`) of the field. All of them: the
// field's own range. Some: a gather of just those rows of the columns `expr`
// reads, so an arm is evaluated only where it is taken -- unless it is not
// row-local, which evaluates over every row and is read back by row.
auto eval_over_rows(const ir::Expr& expr, const Table& input, RowRange range,
                    const std::vector<std::size_t>& rows, const ColumnEvalCtx& ctx)
    -> std::expected<RowsValue, std::string> {
    if (rows.size() == range.count || !is_row_local(expr)) {
        auto all = eval_value_vec(expr, input, ctx.scalars, range, ctx.window, ctx.window_aligned,
                                  ctx.externs);
        if (!all) {
            return std::unexpected(all.error());
        }
        return RowsValue{.column = std::move(*all), .by_row = true};
    }
    const Table subset = gather_expr_rows(expr, input, range, rows);
    auto some = eval_value_vec(expr, subset, ctx.scalars, RowRange::whole(rows.size()), ctx.window,
                               ctx.window_aligned, ctx.externs);
    if (!some) {
        return std::unexpected(some.error());
    }
    // A bare column comes back borrowed from `subset`, which ends here: own it.
    if (const auto* const* borrowed = std::get_if<const ColumnValue*>(&some->data)) {
        std::optional<ValidityBitmap> validity;
        if (const auto* v = some->get_validity()) {
            validity = *v;
        }
        ColResult owned{ColumnValue{**borrowed}, std::move(validity)};
        return RowsValue{.column = std::move(owned), .by_row = false};
    }
    return RowsValue{.column = std::move(*some), .by_row = false};
}

/// The rows of a `case` whose output is an Int64, Double or Bool column and
/// each of whose evaluated arms is a column of exactly that type, written in
/// place: no per-cell `ScalarValue`. Nullopt for any other shape (a
/// conversion between arm and output types, strings, decimals, ...), which the
/// general loop handles.
auto assemble_case_direct(const ColumnValue& typed, std::size_t n,
                          const std::vector<std::size_t>& arm_of,
                          const std::vector<std::size_t>& position,
                          const std::vector<std::optional<RowsValue>>& values,
                          const std::vector<std::optional<PanicSiteId>>& panic_arms)
    -> std::optional<ComputedColumn> {
    const bool supported = std::holds_alternative<Column<std::int64_t>>(typed) ||
                           std::holds_alternative<Column<double>>(typed) ||
                           std::holds_alternative<Column<bool>>(typed);
    if (!supported || std::ranges::any_of(values, [&](const std::optional<RowsValue>& value) {
            return value.has_value() && deref_col(value->column).index() != typed.index();
        })) {
        return std::nullopt;
    }
    return std::visit(
        [&](const auto& like) -> std::optional<ComputedColumn> {
            using Col = std::decay_t<decltype(like)>;
            if constexpr (!std::is_same_v<Col, Column<std::int64_t>> &&
                          !std::is_same_v<Col, Column<double>> &&
                          !std::is_same_v<Col, Column<bool>>) {
                return std::nullopt;
            } else {
                using Value = Col::value_type;
                ValidityBitmap validity(n, true);
                bool any_null = false;
                PoisonSet poisoned;
                Col out = [&] {
                    if constexpr (std::is_same_v<Col, Column<bool>>) {
                        return Col(n, false);
                    } else {
                        Col fresh;
                        fresh.resize_for_overwrite(n);
                        return fresh;
                    }
                }();
                out.set_meta(like.meta());
                // Reads arm `arm`'s value for output row `row`; nullopt when null.
                const auto read = [&](std::size_t arm, std::size_t row) -> std::optional<Value> {
                    const auto& taken = values[arm];
                    if (!taken.has_value()) {
                        return std::nullopt;
                    }
                    const std::size_t at =
                        taken->column.offset + (taken->by_row ? row : position[row]);
                    if (const auto* valid = taken->column.get_validity();
                        valid != nullptr && !(*valid)[at]) {
                        return std::nullopt;
                    }
                    const auto& source = std::get<Col>(deref_col(taken->column));
                    if constexpr (std::is_same_v<Col, Column<std::int64_t>>) {
                        return source.integer_view()[at];
                    } else {
                        return static_cast<Value>(source[at]);
                    }
                };
                for (std::size_t row = 0; row < n; ++row) {
                    const std::size_t arm = arm_of[row];
                    if (const auto site = panic_arms[arm]) {
                        poisoned.rows.push_back(static_cast<runtime::PoisonRow>(row));
                        poisoned.sites.push_back(*site);
                    }
                    const auto value = read(arm, row);
                    if constexpr (std::is_same_v<Col, Column<bool>>) {
                        out[row] = value.value_or(false);
                    } else {
                        out.data()[row] = value.value_or(Value{});
                    }
                    if (!value.has_value()) {
                        validity.set(row, false);
                        any_null = true;
                    }
                }
                return ComputedColumn{
                    .column = std::move(out),
                    .validity =
                        Nullness(any_null ? std::optional<ValidityBitmap>{std::move(validity)}
                                          : std::nullopt,
                                 poison::make(std::move(poisoned)))};
            }
        },
        typed);
}

/// `sub` over the `rows` (relative to `range`) a `case` arm or `coalesce`
/// argument is evaluated on (`eval_over_rows`), and with `carry` its poison,
/// numbered by row.
// NOLINTNEXTLINE(misc-no-recursion)
auto selected_rows_value(const ir::Expr& sub, const Table& input, RowRange range,
                         const std::vector<std::size_t>& rows, const ColumnEvalCtx& ctx, bool carry)
    -> std::expected<std::pair<RowsValue, PoisonPtr>, std::string> {
    if (!carry) {
        auto value = eval_over_rows(sub, input, range, rows, ctx);
        if (!value) {
            return std::unexpected(std::move(value.error()));
        }
        return std::pair{std::move(*value), PoisonPtr{}};
    }
    const bool by_row = rows.size() == range.count || !is_row_local(sub);
    auto value = [&] {
        if (by_row) {
            return evaluate_field_carrying(sub, input, range, ctx);
        }
        const Table subset = gather_expr_rows(sub, input, range, rows);
        return evaluate_field_carrying(sub, subset, RowRange::whole(rows.size()), ctx);
    }();
    if (!value) {
        return std::unexpected(std::move(value.error()));
    }
    const PoisonPtr poison = std::move(value->validity.poison);
    PoisonSet by_rows;
    if (poison != nullptr) {
        for (std::size_t i = 0; i < poison->rows.size(); ++i) {
            by_rows.rows.push_back(by_row ? poison->rows[i]
                                          : static_cast<PoisonRow>(rows[poison->rows[i]]));
            by_rows.sites.push_back(poison->sites[i]);
        }
    }
    std::optional<ValidityBitmap> nulls;
    if (value->validity.has_value()) {
        nulls = std::move(*value->validity);
    }
    return std::pair{RowsValue{.column = ColResult{std::move(value->column), std::move(nulls)},
                               .by_row = by_row},
                     poison::make(std::move(by_rows))};
}

/// The column of a selection (`case`, lazy `coalesce`): row `row` takes
/// `values[arm_of[row]]` at `position[row]` (or at `row` for a value read by
/// row), a null where that is empty, poisoned where `panic_arms` names a
/// site; `carried` is the poison the selection read beside them.
auto assemble_selected(ExprType type, const ir::Expr& expr, const Table& input,
                       const ColumnEvalCtx& ctx, std::size_t n,
                       const std::vector<std::size_t>& arm_of,
                       const std::vector<std::size_t>& position,
                       const std::vector<std::optional<RowsValue>>& values,
                       const std::vector<std::optional<PanicSiteId>>& panic_arms,
                       std::vector<PoisonPtr> carried)
    -> std::expected<ComputedColumn, std::string> {
    // The poison of the conditions and values beside the panic arms'.
    const auto with_carried = [&](ComputedColumn column) -> ComputedColumn {
        if (!carried.empty()) {
            carried.push_back(std::move(column.validity.poison));
            column.validity.poison = poison::merge(carried);
        }
        return column;
    };
    auto column = typed_column_for(type, expr, input, ctx.scalars);
    if (!column) {
        return std::unexpected(column.error());
    }
    if (auto direct = assemble_case_direct(*column, n, arm_of, position, values, panic_arms)) {
        return with_carried(std::move(*direct));
    }
    std::visit([&](auto& col) { col.reserve(n); }, *column);
    ValidityBitmap validity(n, true);
    bool any_null = false;
    PoisonSet poisoned;
    // A NULL arm, or an arm no row took: a null of the case's type.
    const ScalarValue case_null{null_of_column(*column)};
    for (std::size_t row = 0; row < n; ++row) {
        if (const auto site = panic_arms[arm_of[row]]) {
            poisoned.rows.push_back(static_cast<runtime::PoisonRow>(row));
            poisoned.sites.push_back(*site);
        }
        const auto& taken = values[arm_of[row]];
        const ScalarValue value =
            taken.has_value() ? cell_value(taken->column, taken->by_row ? row : position[row])
                              : case_null;
        if (std::holds_alternative<NullScalar>(value)) {
            append_null(*column);
            validity.set(row, false);
            any_null = true;
        } else if (auto appended = append_value(*column, value); !appended) {
            return std::unexpected(appended.error());
        }
    }
    return with_carried(ComputedColumn{
        .column = std::move(*column),
        .validity =
            Nullness(any_null ? std::optional<ValidityBitmap>{std::move(validity)} : std::nullopt,
                     poison::make(std::move(poisoned)))});
}

/// Whether `expr`, as a later `coalesce` or `fill_null` argument, is evaluated
/// on every row by the kernels: a column, a literal, NULL or a `panic`, which
/// cannot fail. Any other is evaluated only on the rows left null before it.
auto eager_fallback(const ir::Expr& expr) -> bool {
    return std::holds_alternative<ir::ColumnRef>(expr.node) ||
           std::holds_alternative<ir::Literal>(expr.node) || is_null_call(expr) ||
           ir::is_panic_call(expr);
}

// `case` over columns. Arms are tried in order, and a row's later conditions
// and untaken values are never evaluated -- each condition runs over the rows
// no earlier arm took, each value over the rows that take it -- so an arm a
// row does not take cannot fail it or call an extern for it.
//
// `carry`: the conditions and values are evaluated with their poison
// (SPEC.md 2.7), in the same selection. A row whose condition is poisoned
// takes no arm, neither this one nor a later one: it is a poisoned null. A
// row's value carries the poison of the arm it takes.
// NOLINTNEXTLINE(misc-no-recursion)
auto eval_case_columns(const ir::CallExpr& call, const ir::Expr& expr, const Table& input,
                       RowRange range, const ColumnEvalCtx& ctx, ExprType type, bool carry)
    -> std::expected<ComputedColumn, std::string> {
    if (call.args.empty() || call.args.size() % 2 == 0) {
        return std::unexpected("case: expected condition/value arm pairs followed by else");
    }
    if (!carry) {
        // Arms that cannot fail need not be kept from the rows that skip them.
        if (auto blended = try_numeric_case(call, input, range, ctx.scalars, type)) {
            return std::move(*blended);
        }
        if (type == ExprType::String) {
            const PredicateInput source(input);
            const auto plan = kernel::make_direct_string_plan(expr, source, ctx.scalars);
            if (plan.has_value()) {
                if (auto text =
                        kernel::evaluate_direct_string(*plan, expr, source, range, ctx.scalars)) {
                    return std::move(*text);
                }
            }
        }
    }
    const std::size_t n = range.count;
    const std::size_t arms = call.args.size() / 2;  // the else arm is index `arms`
    const std::size_t no_arm = arms + 1;            // carry: a poisoned condition's rows
    std::vector<std::size_t> arm_of(n, arms);
    std::vector<std::size_t> open(n);
    // NOLINTNEXTLINE(modernize-use-ranges): Apple libc++ does not provide ranges::iota.
    std::iota(open.begin(), open.end(), std::size_t{0});
    std::vector<PoisonPtr> carried;  // carry: the poison of the conditions and values
    const auto over_rows = [&](const ir::Expr& sub, const std::vector<std::size_t>& rows) {
        return selected_rows_value(sub, input, range, rows, ctx, carry);
    };
    for (std::size_t arm = 0; arm < arms && !open.empty(); ++arm) {
        auto evaluated = over_rows(*call.args[2 * arm], open);
        if (!evaluated) {
            return std::unexpected(std::move(evaluated.error()));
        }
        const RowsValue* condition = &evaluated->first;
        std::vector<std::size_t> still_open;
        if (const auto& poisoned = evaluated->second; poisoned != nullptr && !poisoned->empty()) {
            // Its poisoned rows take no arm; the rest are tried as below.
            carried.push_back(poisoned);
            for (std::size_t p = 0; p < open.size(); ++p) {
                const std::size_t row = open[p];
                if (poisoned->site_of(static_cast<PoisonRow>(row)).has_value()) {
                    arm_of[row] = no_arm;
                    continue;
                }
                const auto value = cell_value(condition->column, condition->by_row ? row : p);
                if (const auto* matched = std::get_if<bool>(&value);
                    matched != nullptr && *matched) {
                    arm_of[row] = arm;
                } else if (std::holds_alternative<bool>(value) ||
                           std::holds_alternative<NullScalar>(value)) {
                    still_open.push_back(row);
                } else {
                    return std::unexpected("case: each condition must evaluate to Bool");
                }
            }
            open = std::move(still_open);
            continue;
        }
        if (const auto* bools = std::get_if<Column<bool>>(&deref_col(condition->column))) {
            // The common shape: a Bool column, read in place.
            const auto* valid = condition->column.get_validity();
            const std::size_t offset = condition->column.offset;
            const auto matches = [&](std::size_t p) {
                const std::size_t at = offset + (condition->by_row ? open[p] : p);
                return (valid == nullptr || (*valid)[at]) && (*bools)[at];
            };
            std::size_t first = 0;
            while (first < open.size() && !matches(first)) {
                ++first;
            }
            if (first == open.size()) {
                continue;  // no row takes this arm (a guard that never fires)
            }
            still_open.reserve(open.size());
            for (std::size_t p = 0; p < open.size(); ++p) {
                const std::size_t at = offset + (condition->by_row ? open[p] : p);
                if ((valid == nullptr || (*valid)[at]) && (*bools)[at]) {
                    arm_of[open[p]] = arm;
                } else {
                    still_open.push_back(open[p]);
                }
            }
            open = std::move(still_open);
            continue;
        }
        for (std::size_t p = 0; p < open.size(); ++p) {
            const auto value = cell_value(condition->column, condition->by_row ? open[p] : p);
            // A null condition does not match (three-valued logic).
            if (const auto* matched = std::get_if<bool>(&value); matched != nullptr && *matched) {
                arm_of[open[p]] = arm;
            } else if (std::holds_alternative<bool>(value) ||
                       std::holds_alternative<NullScalar>(value)) {
                still_open.push_back(open[p]);
            } else {
                return std::unexpected("case: each condition must evaluate to Bool");
            }
        }
        open = std::move(still_open);
    }

    // Every row takes the else arm (no condition matched): the case is that
    // arm, over the whole range.
    if ((!carry || poison_optimizations()) && open.size() == n && n > 0 &&
        !is_null_call(*call.args.back()) && !ir::is_panic_call(*call.args.back())) {
        auto evaluated = over_rows(*call.args.back(), open);
        if (!evaluated) {
            return std::unexpected(std::move(evaluated.error()));
        }
        // Every row takes it, so its poison (by row) is the case's.
        if (evaluated->second != nullptr) {
            carried.push_back(std::move(evaluated->second));
        }
        auto column = typed_column_for(type, expr, input, ctx.scalars);
        if (!column) {
            return std::unexpected(column.error());
        }
        RowsValue& arm = evaluated->first;
        if (auto* owned = std::get_if<ColumnValue>(&arm.column.data);
            owned != nullptr && arm.column.offset == 0 && owned->index() == column->index() &&
            arm.column.validity == nullptr) {
            // Computed for this range alone, of the case's own type: taken as
            // is. Its nulls only, as the general assembly reads them.
            Nullness validity = std::move(arm.column.owned_validity);
            validity.poison = poison::merge(carried);
            return ComputedColumn{.column = std::move(*owned), .validity = std::move(validity)};
        }
        std::vector<std::optional<RowsValue>> values(arms + 2);
        values[arms] = std::move(arm);
        const std::vector<std::optional<PanicSiteId>> no_panics(arms + 2);
        if (carry) {
            // Assembled from this evaluation: an arm runs once on a row.
            return assemble_selected(type, expr, input, ctx, n, arm_of, {}, values, no_panics,
                                     std::move(carried));
        }
        if (auto direct = assemble_case_direct(*column, n, arm_of, {}, values, no_panics)) {
            return std::move(*direct);
        }
        // Another shape: the general assembly below re-evaluates the arm.
    }

    // Each arm's rows, and each row's position among them.
    std::vector<std::vector<std::size_t>> rows_of(arms + 2);
    std::vector<std::size_t> position(n);
    for (std::size_t row = 0; row < n; ++row) {
        position[row] = rows_of[arm_of[row]].size();
        rows_of[arm_of[row]].push_back(row);
    }
    // `no_arm` has no value: its rows are nulls of the case's type.
    std::vector<std::optional<RowsValue>> values(arms + 2);
    std::vector<std::optional<PanicSiteId>> panic_arms(arms + 2);
    for (std::size_t arm = 0; arm <= arms; ++arm) {
        const ir::Expr& value = arm < arms ? *call.args[(2 * arm) + 1] : *call.args.back();
        if (rows_of[arm].empty() || is_null_call(value)) {
            continue;  // untaken, or a NULL arm: null of the case's type
        }
        if (ir::is_panic_call(value)) {
            // A panic arm poisons the rows that take it, and only those
            // (rule P4): they are nulls of the case's type plus poison.
            panic_arms[arm] = intern_panic_site(ir::panic_message(value));
            continue;
        }
        auto evaluated = over_rows(value, rows_of[arm]);
        if (!evaluated) {
            return std::unexpected(std::move(evaluated.error()));
        }
        if (const auto& poisoned = evaluated->second; poisoned != nullptr) {
            // Read by row, a value was also evaluated on rows that do not take it.
            PoisonSet taken;
            for (std::size_t i = 0; i < poisoned->rows.size(); ++i) {
                if (arm_of[poisoned->rows[i]] == arm) {
                    taken.rows.push_back(poisoned->rows[i]);
                    taken.sites.push_back(poisoned->sites[i]);
                }
            }
            carried.push_back(poison::make(std::move(taken)));
        }
        values[arm] = std::move(evaluated->first);
    }
    return assemble_selected(type, expr, input, ctx, n, arm_of, position, values, panic_arms,
                             std::move(carried));
}

/// `coalesce(a, b, ...)` and `fill_null(a, b)`, each argument evaluated only
/// on the rows every earlier one left null, as a `case` takes its arms: a
/// later argument that would fail on a row an earlier one fills never runs
/// there. With `carry`, an argument poisoned at a row decides it, a poisoned
/// null (SPEC.md 2.7), and a `panic` last poisons the rows still open.
// NOLINTNEXTLINE(misc-no-recursion)
auto eval_coalesce_lazy(const ir::CallExpr& call, const ir::Expr& expr, const Table& input,
                        RowRange range, const ColumnEvalCtx& ctx, ExprType type, bool carry)
    -> std::expected<ComputedColumn, std::string> {
    const std::size_t n = range.count;
    const std::size_t args = call.args.size();
    const std::size_t none = args;  // rows no argument fills: nulls
    std::vector<std::size_t> arm_of(n, none);
    std::vector<std::size_t> position(n, 0);
    std::vector<std::optional<RowsValue>> values(args + 1);
    std::vector<std::optional<PanicSiteId>> panic_arms(args + 1);
    std::vector<PoisonPtr> carried;
    std::vector<std::size_t> open(n);
    // NOLINTNEXTLINE(modernize-use-ranges): Apple libc++ does not provide ranges::iota.
    std::iota(open.begin(), open.end(), std::size_t{0});
    for (std::size_t a = 0; a < args && !open.empty(); ++a) {
        const ir::Expr& arg = *call.args[a];
        if (is_null_call(arg)) {
            continue;
        }
        if (ir::is_panic_call(arg)) {
            panic_arms[a] = intern_panic_site(ir::panic_message(arg));
            for (const std::size_t row : open) {
                arm_of[row] = a;
            }
            break;
        }
        auto evaluated = selected_rows_value(arg, input, range, open, ctx, carry);
        if (!evaluated) {
            return std::unexpected(std::move(evaluated.error()));
        }
        const PoisonPtr& poisoned = evaluated->second;
        if (poisoned != nullptr && !poisoned->empty()) {
            carried.push_back(poisoned);
        }
        const RowsValue& value = evaluated->first;
        const ValidityBitmap* valid = value.column.get_validity();
        std::vector<std::size_t> still_open;
        for (std::size_t p = 0; p < open.size(); ++p) {
            const std::size_t row = open[p];
            const std::size_t at = value.by_row ? row : p;
            if (poisoned != nullptr && poisoned->site_of(static_cast<PoisonRow>(row)).has_value()) {
                continue;  // decided: a poisoned null (`none` has no value)
            }
            if (valid == nullptr || (*valid)[value.column.offset + at]) {
                arm_of[row] = a;
                position[row] = p;
            } else {
                still_open.push_back(row);
            }
        }
        values[a] = std::move(evaluated->first);
        open = std::move(still_open);
    }
    return assemble_selected(type, expr, input, ctx, n, arm_of, position, values, panic_arms,
                             std::move(carried));
}

/// Whether a `coalesce` or `fill_null` call takes `eval_coalesce_lazy`: some
/// argument after the first is not `eager_fallback`.
auto lazy_coalesce_call(const ir::CallExpr& call) -> bool {
    const bool shape = (call.callee == "coalesce" && call.args.size() >= 2) ||
                       (call.callee == "fill_null" && call.args.size() == 2);
    return shape && call.named_args.empty() &&
           !std::all_of(std::next(call.args.begin()), call.args.end(),
                        [](const ir::ExprPtr& arg) { return eager_fallback(*arg); });
}

// Pass all loop state by value: stores through dst must not force reloads of
// a storage visitor's captured offset/count, nor mutable Column detach checks.
template <typename Input>
IBEX_NOINLINE void integer_abs_into(const Input* src, std::int64_t* dst, std::size_t offset,
                                    std::size_t count) {
    for (std::size_t i = 0; i < count; ++i) {
        dst[i] = safe_iabs(static_cast<std::int64_t>(src[offset + i]));
    }
}

// Unary math (sqrt, log, abs, floor, ...) over an evaluated argument column:
// one vectorized kernel rather than a call per row, whatever produced the
// argument. floor/ceil/trunc of an Int are the Int itself. nullopt for a
// shape it does not cover (Decimal `abs`), which the per-row path handles.
auto unary_math_over_column(UnaryMath fn, const ColResult& arg, std::size_t n, ExprType type)
    -> std::optional<ComputedColumn> {
    const auto& source = deref_col(arg);
    std::optional<ValidityBitmap> validity;
    if (const auto* v = arg.get_validity()) {
        validity = gather_validity(std::optional<ValidityBitmap>{*v}, arg.offset, arg.offset + n);
    }
    if (const auto* ints = std::get_if<Column<std::int64_t>>(&source)) {
        if (unary_math_is_type_preserving(fn)) {
            if (type != ExprType::Int) {
                return std::nullopt;
            }
            Column<std::int64_t> out;
            out.resize_for_overwrite(n);
            if (fn == UnaryMath::Abs) {
                // Bind storage before iterating: neither mutable-output detach
                // checks nor physical-width selection belong in the row loop.
                auto* const dst = out.data();
                const auto offset = arg.offset;
                ints->visit_integer_storage([dst, offset, n](auto values) {
                    integer_abs_into(values.data(), dst, offset, n);
                });
            } else {
                std::copy_n(ints->integer_view() + arg.offset, n, out.data());
            }
            return ComputedColumn{.column = std::move(out),
                                  .validity = Nullness::fresh(std::move(validity))};
        }
        if (type != ExprType::Double) {
            return std::nullopt;
        }
        Column<double> out;
        out.resize_for_overwrite(n);
        const auto src = ints->integer_view() + arg.offset;
        for (std::size_t i = 0; i < n; ++i) {
            out.data()[i] = static_cast<double>(src[i]);
        }
        apply_unary_math(fn, out.data(), out.data(), n);
        return ComputedColumn{.column = std::move(out),
                              .validity = Nullness::fresh(std::move(validity))};
    }
    if (const auto* doubles = std::get_if<Column<double>>(&source);
        doubles != nullptr && type == ExprType::Double) {
        Column<double> out;
        out.resize_for_overwrite(n);
        apply_unary_math(fn, doubles->data() + arg.offset, out.data(), n);
        return ComputedColumn{.column = std::move(out),
                              .validity = Nullness::fresh(std::move(validity))};
    }
    return std::nullopt;
}

/// `pow` and its like over evaluated numeric argument columns. nullopt for
/// another type, which the per-row path refuses.
auto binary_math_over_columns(BinaryMath fn, const ColResult& x, const ColResult& y, std::size_t n)
    -> std::optional<ComputedColumn> {
    std::array<std::vector<double>, 2> widened;
    std::array<const double*, 2> values{};
    std::optional<ValidityBitmap> validity;
    for (std::size_t a = 0; a < 2; ++a) {
        const ColResult& arg = a == 0 ? x : y;
        const auto& source = deref_col(arg);
        if (const auto* doubles = std::get_if<Column<double>>(&source)) {
            values[a] = doubles->data() + arg.offset;
        } else if (const auto* ints = std::get_if<Column<std::int64_t>>(&source)) {
            const auto view = ints->integer_view() + arg.offset;
            widened[a].resize(n);
            for (std::size_t i = 0; i < n; ++i) {
                widened[a][i] = static_cast<double>(view[i]);
            }
            values[a] = widened[a].data();
        } else {
            return std::nullopt;
        }
        if (const auto* valid = arg.get_validity()) {
            validity = merge_validity(validity ? &*validity : nullptr, 0, valid, arg.offset, n);
        }
    }
    Column<double> out;
    out.resize_for_overwrite(n);
    apply_binary_math(fn, values[0], values[1], out.data(), n);
    return ComputedColumn{.column = std::move(out),
                          .validity = Nullness::fresh(std::move(validity))};
}

/// `coalesce` over evaluated Int64 or Float64 argument columns, a bare NULL
/// among them being an empty argument: the first one's column, its null rows
/// taken from the next that has a value. A column without nulls is the answer
/// as it stands, which is what a rolling function's `default` mostly meets.
/// nullopt for other types, which the per-row path handles.
auto coalesce_over_columns(std::vector<std::optional<ColResult>>& args, std::size_t n,
                           ExprType type) -> std::optional<ComputedColumn> {
    const auto covers = [&](const std::optional<ColResult>& arg) {
        return !arg.has_value() || std::holds_alternative<Column<std::int64_t>>(deref_col(*arg)) ||
               (type == ExprType::Double &&
                std::holds_alternative<Column<double>>(deref_col(*arg)));
    };
    const auto first = std::ranges::find_if(args, [](const auto& arg) { return arg.has_value(); });
    if ((type != ExprType::Int && type != ExprType::Double) || first == args.end() ||
        !std::ranges::all_of(args, covers)) {
        return std::nullopt;
    }
    const auto run = [&]<typename T>(std::type_identity<T>) -> ComputedColumn {
        // `body(at)`: a reader of the argument's values by row.
        const auto with_values = [](const ColResult& arg, const auto& body) {
            if constexpr (std::is_same_v<T, double>) {
                if (const auto* doubles = std::get_if<Column<double>>(&deref_col(arg))) {
                    body([at = doubles->data() + arg.offset](std::size_t i) { return at[i]; });
                    return;
                }
            }
            const auto ints = std::get<Column<std::int64_t>>(deref_col(arg)).integer_view();
            body([at = ints + arg.offset](std::size_t i) { return static_cast<T>(at[i]); });
        };
        ColResult& source = **first;
        std::optional<ValidityBitmap> validity;
        if (const auto* valid = source.get_validity()) {
            validity = gather_validity(std::optional<ValidityBitmap>{*valid}, source.offset,
                                       source.offset + n);
        }
        Column<T> out;
        auto* owned = std::get_if<ColumnValue>(&source.data);
        auto* same = owned != nullptr ? std::get_if<Column<T>>(owned) : nullptr;
        if (same != nullptr && source.offset == 0 && same->size() == n) {
            out = std::move(*same);
        } else {
            out.resize_for_overwrite(n);
            with_values(source, [&, dst = out.data()](const auto& value_at) {
                for (std::size_t i = 0; i < n; ++i) {
                    dst[i] = value_at(i);
                }
            });
        }
        if (!validity.has_value()) {
            return ComputedColumn{.column = std::move(out), .validity = std::nullopt};
        }
        std::vector<std::size_t> open;
        for (std::size_t i = 0; i < n; ++i) {
            if (!(*validity)[i]) {
                open.push_back(i);
            }
        }
        auto* const dst = out.data();
        for (auto next = std::next(first); next != args.end() && !open.empty(); ++next) {
            if (!next->has_value()) {
                continue;
            }
            const ColResult& arg = **next;
            const auto* valid = arg.get_validity();
            with_values(arg, [&](const auto& value_at) {
                std::erase_if(open, [&](std::size_t i) {
                    if (valid != nullptr && !(*valid)[arg.offset + i]) {
                        return false;
                    }
                    dst[i] = value_at(i);
                    validity->set(i, true);
                    return true;
                });
            });
        }
        if (open.empty()) {
            validity.reset();
        }
        for (const std::size_t i : open) {
            dst[i] = T{};
        }
        return ComputedColumn{.column = std::move(out),
                              .validity = Nullness::fresh(std::move(validity))};
    };
    return type == ExprType::Double ? run(std::type_identity<double>{})
                                    : run(std::type_identity<std::int64_t>{});
}

// Only failed conversions reach the default. Like a case arm, a row-local
// default sees just those rows, while a window function needs the original frame.
auto fill_cast_failures(const ir::Expr& fallback, const Table& input, RowRange range,
                        const ColumnEvalCtx& ctx, const std::vector<std::size_t>& rows,
                        ColumnValue& column, ValidityBitmap& validity, std::size_t& nulls)
    -> std::expected<PoisonPtr, std::string> {
    PoisonSet failed;
    if (ir::is_panic_call(fallback)) {
        const auto site = intern_panic_site(ir::panic_message(fallback));
        for (auto row : rows) {
            failed.rows.push_back(static_cast<runtime::PoisonRow>(row));
            failed.sites.push_back(site);
        }
        return poison::make(std::move(failed));
    }
    const bool subset = rows.size() != range.count && is_row_local(fallback);
    auto alternative =
        subset ? evaluate_field_carrying(fallback, gather_expr_rows(fallback, input, range, rows),
                                         RowRange::whole(rows.size()), ctx)
               : evaluate_field_carrying(fallback, input, range, ctx);
    if (!alternative) {
        return std::unexpected(std::move(alternative.error()));
    }
    ColResult replacement{std::move(alternative->column)};
    replacement.owned_validity = std::move(alternative->validity);
    const auto& poisoned = replacement.owned_validity.poison;
    for (std::size_t i = 0; i < rows.size(); ++i) {
        const auto row = rows[i];
        const auto index = subset ? i : row;
        if (const auto site = poisoned ? poisoned->site_of(index) : std::nullopt) {
            failed.rows.push_back(static_cast<runtime::PoisonRow>(row));
            failed.sites.push_back(*site);
            continue;
        }
        const auto value = cell_value(replacement, index);
        if (is_null_scalar(value)) {
            continue;
        }
        if (auto* decimal = std::get_if<Column<Decimal>>(&column)) {
            auto units = fit_decimal(value, decimal_type_of(*decimal));
            if (!units) {
                return std::unexpected(units.error());
            }
            (*decimal)[row] = Decimal{*units};
        } else if (auto* floats = std::get_if<Column<double>>(&column)) {
            (*floats)[row] = std::holds_alternative<std::int64_t>(value)
                                 ? static_cast<double>(std::get<std::int64_t>(value))
                                 : std::get<double>(value);
        } else if (auto* dates = std::get_if<Column<Date>>(&column)) {
            (*dates)[row] = std::get<Date>(value);
        } else {
            std::get<Column<std::int64_t>>(column)[row] = std::get<std::int64_t>(value);
        }
        validity.set(row, true);
        --nulls;
    }
    return poison::make(std::move(failed));
}

/// A text function whose arguments after the first are constants, over the column
/// of the first. Nullopt for another shape, which is evaluated row by row.
auto text_call_kernel(const ir::CallExpr& call, const Table& input, RowRange range,
                      const ColumnEvalCtx& ctx)
    -> std::optional<std::expected<ComputedColumn, std::string>> {
    if (call.args.empty() || !call.named_args.empty()) {
        return std::nullopt;
    }
    std::vector<ScalarValue> constants;
    constants.reserve(call.args.size());
    for (std::size_t a = 1; a < call.args.size(); ++a) {
        const auto& arg = call.args[a]->node;
        if (const auto* literal = std::get_if<ir::Literal>(&arg)) {
            constants.push_back(scalar_from_literal(*literal));
        } else {
            const auto* ref = std::get_if<ir::ColumnRef>(&arg);
            if (ref == nullptr || ctx.scalars == nullptr ||
                (!ref->lexical && input.find_entry(ref->name) != nullptr)) {
                return std::nullopt;
            }
            const auto found = ctx.scalars->find(ref->name);
            if (found == ctx.scalars->end()) {
                return std::nullopt;
            }
            constants.push_back(found->second);
        }
        if (is_null_scalar(constants.back())) {
            return std::nullopt;
        }
    }
    auto source = eval_value_vec(*call.args[0], input, ctx.scalars, range, ctx.window,
                                 ctx.window_aligned, ctx.externs);
    if (!source) {
        return std::unexpected(std::move(source.error()));
    }
    const ValidityBitmap* valid = source->get_validity();
    ValidityBitmap validity(range.count, true);
    bool nulls = false;
    // The value of each row, from `f(row in the source)`; nullopt is a null.
    const auto build = [&]<typename T>(Column<T> out, const auto& f) {
        out.reserve(range.count);
        for (std::size_t row = 0; row < range.count; ++row) {
            const std::size_t at = source->offset + row;
            const auto value = valid == nullptr || (*valid)[at] ? f(at) : std::nullopt;
            if (value.has_value()) {
                out.push_back(*value);
            } else {
                out.push_back({});
                validity.set(row, false);
                nulls = true;
            }
        }
        return ComputedColumn{
            .column = ColumnValue{std::move(out)},
            .validity = Nullness::fresh(nulls ? std::optional<ValidityBitmap>{std::move(validity)}
                                              : std::nullopt)};
    };
    std::string scratch;
    if (is_number_format(call.callee)) {
        const auto format = number_format(
            call.callee, constants.empty() ? 0 : std::get<std::int64_t>(constants[0]));
        if (!format) {
            return std::nullopt;
        }
        const auto write = [&](const auto& numbers) {
            return build(Column<std::string>{}, [&](std::size_t at) {
                scratch.clear();
                (*format)(static_cast<double>(numbers[at]), scratch);
                return std::optional<std::string_view>{scratch};
            });
        };
        const auto& numbers = deref_col(*source);
        if (const auto* doubles = std::get_if<Column<double>>(&numbers)) {
            return write(*doubles);
        }
        if (const auto* ints = std::get_if<Column<std::int64_t>>(&numbers)) {
            return write(*ints);
        }
        return std::nullopt;
    }
    const auto* texts = std::get_if<Column<std::string>>(&deref_col(*source));
    if (texts == nullptr) {
        return std::nullopt;
    }
    if (is_text_counter(call.callee)) {
        const auto counter = text_counter(call.callee, std::get<std::string>(constants.at(0)));
        if (!counter) {
            return std::nullopt;
        }
        return build(Column<std::int64_t>{},
                     [&](std::size_t at) { return (*counter)((*texts)[at]); });
    }
    // Made on this thread, for its regex is.
    const auto function = text_function(call.callee, constants);
    if (!function) {
        // An error only if a row meets it.
        return std::nullopt;
    }
    return build(Column<std::string>{},
                 [&](std::size_t at) { return (*function)((*texts)[at], scratch); });
}

// `f` on each of the `n` rows from `offset` that has a value; the others hold a
// zero. A function, for clang 18 crashes on the same loop in a generic lambda.
template <typename T, typename Out, typename F>
auto map_present(const Column<T>& values, std::size_t offset, std::size_t n,
                 const ValidityBitmap* valid, Column<Out>& out, const F& f)
    -> std::expected<void, std::string> {
    out.resize(n);
    for (std::size_t row = 0; row < n; ++row) {
        const std::size_t at = offset + row;
        if (valid != nullptr && !(*valid)[at]) {
            continue;
        }
        const auto value = f(values[at]);
        if constexpr (requires { value.error(); }) {
            if (!value) {
                return std::unexpected(value.error());
            }
            out[row] = *value;
        } else {
            out[row] = value;
        }
    }
    return {};
}

/// The calendar functions over a Date or Timestamp column, with a literal for the
/// unit, format or zone, which is read once. nullopt leaves the call to the
/// per-row path.
auto calendar_call_kernel(CalendarFunction fn, const ir::CallExpr& call, const Table& input,
                          RowRange range, const ColumnEvalCtx& ctx)
    -> std::optional<std::expected<ComputedColumn, std::string>> {
    if (fn == CalendarFunction::MakeDate || call.args.empty() || !call.named_args.empty()) {
        return std::nullopt;
    }
    const std::string prefix = call.callee + ": ";
    const auto* literal =
        call.args.size() == 2 ? std::get_if<ir::Literal>(&call.args[1]->node) : nullptr;
    const auto* text = literal != nullptr ? std::get_if<std::string>(&literal->value) : nullptr;
    const auto* months = literal != nullptr ? std::get_if<std::int64_t>(&literal->value) : nullptr;
    if (call.args.size() == 2 &&
        (fn == CalendarFunction::AddMonths ? months == nullptr : text == nullptr)) {
        return std::nullopt;
    }
    // What the constant says, wrong or not, does not depend on the rows.
    CalendarUnit unit = CalendarUnit::Day;
    TimeFormat format;
    std::optional<LocalClock> clock;
    std::optional<TimeReader> reader;
    if (reads_time_text(fn)) {
        auto parsed = TimeReader::parse(fn, *text);
        if (!parsed) {
            return std::unexpected(prefix + parsed.error());
        }
        reader = std::move(*parsed);
    } else if (fn == CalendarFunction::DateTrunc) {
        const auto parsed = parse_calendar_unit(*text);
        if (!parsed) {
            return std::unexpected(prefix + parsed.error());
        }
        unit = *parsed;
    } else if (fn == CalendarFunction::Strftime) {
        auto parsed = TimeFormat::parse(*text);
        if (!parsed) {
            return std::unexpected(prefix + parsed.error());
        }
        format = std::move(*parsed);
    } else if (fn == CalendarFunction::LocalTime) {
        if (!is_known_zone(*text)) {
            return std::unexpected(prefix + "unknown time zone '" + *text + "'");
        }
        clock.emplace(intern_zone(*text));
    }
    auto source = eval_value_vec(*call.args[0], input, ctx.scalars, range, ctx.window,
                                 ctx.window_aligned, ctx.externs);
    if (!source) {
        return std::unexpected(std::move(source.error()));
    }
    const std::size_t n = range.count;
    const ValidityBitmap* valid = source->get_validity();
    std::optional<ValidityBitmap> validity;
    if (valid != nullptr) {
        validity = merge_validity(nullptr, 0, valid, source->offset, n);
    }
    const auto done = [&](auto column) -> std::expected<ComputedColumn, std::string> {
        return ComputedColumn{.column = ColumnValue{std::move(column)},
                              .validity = Nullness::fresh(std::move(validity))};
    };
    const auto map = [&](const auto& values, auto out,
                         const auto& f) -> std::expected<ComputedColumn, std::string> {
        if (auto mapped = map_present(values, source->offset, n, valid, out, f); !mapped) {
            return std::unexpected(prefix + mapped.error());
        }
        return done(std::move(out));
    };
    const auto over =
        [&]<typename T>(const Column<T>& values) -> std::expected<ComputedColumn, std::string> {
        switch (fn) {
            case CalendarFunction::DateTrunc:
                return map(values, Column<T>{}, [&](T value) { return date_trunc(value, unit); });
            case CalendarFunction::AddMonths:
                return map(values, Column<T>{},
                           [&](T value) { return add_months(value, *months); });
            case CalendarFunction::Strftime: {
                Column<std::string> out;
                out.reserve(n);
                std::string scratch;
                for (std::size_t row = 0; row < n; ++row) {
                    const std::size_t at = source->offset + row;
                    scratch.clear();
                    if (valid == nullptr || (*valid)[at]) {
                        format.append(values[at], scratch);
                    }
                    out.push_back(scratch);
                }
                return done(std::move(out));
            }
            default:
                return map(values, Column<std::int64_t>{}, [&](T value) {
                    if constexpr (std::is_same_v<T, Date>) {
                        return calendar_part(fn, value);
                    } else {
                        return calendar_part(fn, day_of(value));
                    }
                });
        }
    };
    const auto& column = deref_col(*source);
    if (reader.has_value()) {
        // A text that does not match is null.
        const auto read = [&]<typename T>(const auto& texts, Column<T> out, const auto& value_of) {
            out.resize(n);
            for (std::size_t row = 0; row < n; ++row) {
                const std::size_t at = source->offset + row;
                if (valid != nullptr && !(*valid)[at]) {
                    continue;
                }
                if (const auto value = value_of(std::string_view{texts[at]})) {
                    out[row] = *value;
                } else {
                    if (!validity.has_value()) {
                        validity.emplace(n, true);
                    }
                    validity->set(row, false);
                }
            }
            return done(std::move(out));
        };
        const auto read_column = [&](const auto& texts) {
            if (fn == CalendarFunction::ParseDate || fn == CalendarFunction::RParseDate) {
                return read(texts, Column<Date>{},
                            [&](std::string_view s) { return reader->date(s); });
            }
            return read(texts, Column<Timestamp>{},
                        [&](std::string_view s) { return reader->timestamp(s); });
        };
        if (const auto* texts = std::get_if<Column<std::string>>(&column)) {
            return read_column(*texts);
        }
        if (const auto* labels = std::get_if<Column<Categorical>>(&column)) {
            return read_column(*labels);
        }
        return std::nullopt;
    }
    if (const auto* stamps = std::get_if<Column<Timestamp>>(&column)) {
        if (clock.has_value()) {
            return map(*stamps, Column<Timestamp>{},
                       [&](Timestamp value) { return Timestamp{clock->wall(value.nanos)}; });
        }
        return over(*stamps);
    }
    if (const auto* dates = std::get_if<Column<Date>>(&column); dates != nullptr && !clock) {
        return over(*dates);
    }
    return std::nullopt;
}

// Any other call over columns: a scalar builtin, `round`, or an extern.
auto eval_call_columns(const ir::CallExpr& call, const ir::Expr& expr, const Table& input,
                       RowRange range, const ColumnEvalCtx& ctx, ExprType type)
    -> std::expected<ComputedColumn, std::string> {
    if (call.callee == "__case") {
        return eval_case_columns(call, expr, input, range, ctx, type, false);
    }
    if (call.callee == "__null") {
        return std::unexpected(std::string(kUntypedNullError));
    }
    if (type == ExprType::String) {
        const PredicateInput source(input);
        const auto plan = kernel::make_direct_string_plan(expr, source, ctx.scalars);
        if (plan.has_value()) {
            if (auto text =
                    kernel::evaluate_direct_string(*plan, expr, source, range, ctx.scalars)) {
                return std::move(*text);
            }
        }
    }
    if (lazy_coalesce_call(call)) {
        return eval_coalesce_lazy(call, expr, input, range, ctx, type, false);
    }
    if (call.callee == "coalesce" && call.args.size() >= 2 &&
        ir::is_panic_call(*call.args.back())) {
        // `coalesce(a, ..., panic("m"))`: the other arguments' coalesce, and
        // the panic for the rows it leaves null. Evaluated without the panic,
        // so a row that has a value never reaches it.
        // The rows it leaves null are poisoned by the panic; a row the rest
        // already poisoned keeps its own, leftmost, panic (rule P1).
        std::expected<ComputedColumn, std::string> rest;
        if (call.args.size() == 2) {
            rest = evaluate_field_carrying(*call.args.front(), input, range, ctx);
        } else {
            ir::CallExpr others{.callee = "coalesce", .args = {}, .named_args = {}};
            others.args.assign(call.args.begin(), std::prev(call.args.end()));
            rest = evaluate_field_carrying(ir::Expr{.node = std::move(others)}, input, range, ctx);
        }
        if (!rest || !rest->validity.has_value()) {
            return rest;
        }
        const PanicSiteId site = intern_panic_site(ir::panic_message(*call.args.back()));
        PoisonSet missing;
        for (std::size_t row = 0; row < range.count; ++row) {
            if (!(*rest->validity)[row]) {
                missing.rows.push_back(static_cast<runtime::PoisonRow>(row));
                missing.sites.push_back(site);
            }
        }
        const std::array<PoisonPtr, 2> sources{rest->validity.poison,
                                               poison::make(std::move(missing))};
        rest->validity.poison = poison::merge(sources);
        return rest;
    }
    if (const auto* list = ir::list_argument(call)) {
        const bool finds = call.callee == "index_in";
        auto value = eval_value_vec(*call.args[finds ? 0 : 1], input, ctx.scalars, range,
                                    ctx.window, ctx.window_aligned, ctx.externs);
        if (!value) {
            return std::unexpected(std::move(value.error()));
        }
        return finds ? index_in(*value, *list, range.count) : list_get(*list, *value, range.count);
    }
    const auto* entry = find_builtin(call.callee);
    const auto* scalar_exec = entry != nullptr ? std::get_if<ScalarExec>(&entry->exec) : nullptr;
    if (scalar_exec != nullptr && scalar_exec->eval == nullptr) {
        scalar_exec = nullptr;
    }
    std::optional<RoundMode> mode;
    // An extern is called per row, in order, over its argument columns.
    std::optional<std::vector<ScalarValue>> extern_values;
    if (scalar_exec != nullptr) {
        const auto argc = static_cast<int>(call.args.size());
        if (argc < entry->min_args || (entry->max_args >= 0 && argc > entry->max_args)) {
            return std::unexpected(call.callee + ": wrong number of arguments");
        }
    } else if (call.callee == "round") {
        // round(x, mode): the mode is a RoundMode member, fixed for the call.
        if (call.args.size() != 2) {
            return std::unexpected("round: expected 2 arguments (value, mode)");
        }
        auto parsed = extract_ir_round_mode(*call.args[1]);
        if (!parsed) {
            return std::unexpected(parsed.error());
        }
        mode = *parsed;
    } else {
        const auto* fn = ctx.externs == nullptr ? nullptr : ctx.externs->find(call.callee);
        if (fn == nullptr) {
            return std::unexpected("unknown function in expression: " + call.callee);
        }
        // A column function: one call over the range, its column returned as is.
        if (fn->kind == ExternReturnKind::Column) {
            return eval_extern_column(call, input, range, ctx);
        }
        auto values = eval_extern_values(call, input, range, ctx);
        if (!values) {
            return std::unexpected(values.error());
        }
        extern_values = std::move(*values);
    }

    if (const auto calendar = lookup_calendar_function(call.callee)) {
        if (auto column = calendar_call_kernel(*calendar, call, input, range, ctx)) {
            return std::move(*column);
        }
    }
    if (is_text_function(call.callee) || is_text_counter(call.callee) ||
        is_number_format(call.callee)) {
        if (auto text = text_call_kernel(call, input, range, ctx)) {
            return std::move(*text);
        }
    }

    const std::size_t n = range.count;
    // The arguments, as columns over the field's rows. A bare NULL argument is
    // null in every row; round's mode is not a value.
    const auto* fallback = ir::cast_default(call);
    PoisonPtr poisoned;
    std::vector<std::optional<ColResult>> args;
    args.reserve(call.args.size());
    for (std::size_t a = 0; a < call.args.size(); ++a) {
        if ((mode.has_value() && a == 1) || is_null_call(*call.args[a]) ||
            extern_values.has_value()) {
            args.emplace_back();
            continue;
        }
        if (a == 0 && fallback != nullptr &&
            std::holds_alternative<ir::ColumnRef>(call.args[a]->node)) {
            // Keep the ordinary borrowed column path for a bare source.
            poisoned = input_poison(*call.args[a], input, range);
        } else if (a == 0 && fallback != nullptr) {
            auto source = evaluate_field_carrying(*call.args[a], input, range, ctx);
            if (!source) {
                return std::unexpected(std::move(source.error()));
            }
            poisoned = std::move(source->validity.poison);
            args.emplace_back(ColResult{std::move(source->column), std::move(source->validity)});
            continue;
        }
        auto column = eval_value_vec(*call.args[a], input, ctx.scalars, range, ctx.window,
                                     ctx.window_aligned, ctx.externs);
        if (!column) {
            return std::unexpected(column.error());
        }
        args.emplace_back(std::move(*column));
    }
    if (const auto unary = call.args.size() == 1 ? lookup_unary_math(call.callee) : std::nullopt) {
        if (const auto& first = args.front(); first.has_value()) {
            if (auto applied = unary_math_over_column(*unary, *first, n, type)) {
                return std::move(*applied);
            }
        }
    }

    if (const auto binary = args.size() == 2 ? lookup_binary_math(call.callee) : std::nullopt) {
        const auto& x = args[0];
        const auto& y = args[1];
        if (x.has_value() && y.has_value()) {
            if (auto applied = binary_math_over_columns(*binary, *x, *y, n)) {
                return std::move(*applied);
            }
        }
    }

    if (call.callee == "coalesce") {
        if (auto merged = coalesce_over_columns(args, n, type)) {
            return std::move(*merged);
        }
    }

    auto column = typed_column_for(type, expr, input, ctx.scalars);
    if (!column) {
        return std::unexpected(column.error());
    }
    std::visit([&](auto& col) { col.reserve(n); }, *column);
    // A null of the call's type: what a bare NULL argument is, and the result
    // until the function says otherwise.
    const ScalarValue call_null{null_of_column(*column)};
    const auto arg_at = [&](std::size_t a, std::size_t row) -> ScalarValue {
        return args[a].has_value() ? cell_value(*args[a], row) : call_null;
    };
    std::vector<std::size_t> failures;
    ValidityBitmap validity(n, true);
    std::size_t nulls = 0;
    std::vector<ScalarValue> row_args;
    row_args.reserve(call.args.size());
    for (std::size_t row = 0; row < n; ++row) {
        std::expected<ScalarValue, std::string> value = call_null;
        if (scalar_exec != nullptr) {
            // NullPolicy::Propagate, applied centrally: a null argument nulls
            // the call, so `eval` never sees one. Handles entries (coalesce,
            // fill_null, null_if_*) receive the null and decide.
            bool null_argument = false;
            row_args.clear();
            for (std::size_t a = 0; a < call.args.size(); ++a) {
                row_args.push_back(arg_at(a, row));
                null_argument = null_argument || is_null_scalar(row_args.back());
            }
            if (!null_argument || entry->null_policy != NullPolicy::Propagate) {
                value = scalar_exec->eval(call.callee, row_args);
            }
        } else if (mode.has_value()) {
            const auto x = arg_at(0, row);
            if (const auto* decimal_value = std::get_if<DecimalValue>(&x)) {
                auto rounded = apply_decimal_round(*decimal_value, *mode);
                if (!rounded) {
                    return std::unexpected(rounded.error());
                }
                value = ScalarValue{*rounded};
            } else if (const auto* integer = std::get_if<std::int64_t>(&x)) {
                value = ScalarValue{*integer};
            } else if (!std::holds_alternative<NullScalar>(x)) {
                auto d = expr_value_to_double(x);
                if (!d) {
                    return std::unexpected("round: first argument must be numeric");
                }
                value = ScalarValue{apply_round(*d, *mode)};
            }
        } else if (extern_values.has_value()) {
            value = std::move((*extern_values)[row]);
        }
        if (!value) {
            return std::unexpected(value.error());
        }
        if (fallback != nullptr && is_null_scalar(*value) && !is_null_scalar(row_args.front())) {
            failures.push_back(row);
        }
        if (std::holds_alternative<NullScalar>(*value)) {
            append_null(*column);
            validity.set(row, false);
            ++nulls;
        } else if (auto appended = append_value(*column, *value); !appended) {
            return std::unexpected(appended.error());
        }
    }
    if (!failures.empty()) {
        auto extra =
            fill_cast_failures(*fallback, input, range, ctx, failures, *column, validity, nulls);
        if (!extra) {
            return std::unexpected(std::move(extra.error()));
        }
        poison::add(poisoned, *extra);
    }
    return ComputedColumn{
        .column = std::move(*column),
        .validity =
            Nullness(nulls != 0 ? std::optional<ValidityBitmap>{std::move(validity)} : std::nullopt,
                     std::move(poisoned))};
}

}  // namespace

// The single field-expression evaluator: every field/value dispatch runs
// through here exactly once, typed before any row --
//   1. a top-level whole-column builtin (Transform/Generator) via the
//      registry's `column_eval`, with a row-count guard so a short generator
//      (rep's length_out) errors instead of reading out of bounds;
//   2. the fused numeric tree;
//   3. a call over its argument columns (eval_call_columns);
//   4. the vectorized, validity-aware evaluator for everything else.
// update_table and windowed_update_table (and through them the grouped,
// guarded, and chunked variants), scalars, `map`, and evaluate_field_column all
// dispatch here.
namespace {

/// A String range is borrowed, not copied: per-row appends were the cost of a
/// ranged `like` (Q22 copied its phone column once per alternative). The view
/// shares the source column's ownership, so a kernel that hands an argument
/// back as its result cannot outlive the data it reads.
auto borrow_or_gather_range(const ColumnEntry& entry, RowRange range) -> ColumnValue {
    if (const auto* strings = std::get_if<Column<std::string>>(entry.column.get())) {
        return with_meta_of(
            Column<std::string>::from_external(
                std::shared_ptr<const void>(entry.column), strings->offsets_buffer_data(),
                strings->chars_buffer_data(), strings->buffer_offset() + range.begin, range.count),
            *entry.column);
    }
    return gather_range(*entry.column, range.begin, range.end());
}

}  // namespace

auto evaluate_field(const ir::Expr& expr, const Table& input, RowRange range,
                    const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string> {
    auto field = evaluate_field_carrying(expr, input, range, ctx);
    if (field) {
        if (const auto& poisoned = field->validity.poison) {
            // Cheap, so always on: it touches only the poisoned rows. A
            // poisoned row must be null, in range, and listed once in order.
            const bool in_range = poisoned->empty() || poisoned->rows.back() < range.count;
            const bool null = field->validity.has_value() &&
                              std::ranges::none_of(poisoned->rows, [&](PoisonRow row) {
                                  return (*field->validity)[row];
                              });
            if (!poisoned->well_formed() || !in_range || !null) {
                invariant_violation("evaluate_field: malformed poison set");
            }
        }
        if (auto error = collect_poison(field->validity)) {
            return std::unexpected(std::move(*error));
        }
    }
    return field;
}

auto input_poison(const ir::Expr& expr, const Table& input, RowRange range) -> PoisonPtr {
    std::vector<ir::ColumnRef> refs;
    ir::collect_expr_columns(expr, refs);
    std::vector<PoisonPtr> parts;
    for (const auto& ref : refs) {
        if (ref.lexical) {
            continue;
        }
        if (const auto* entry = input.find_entry(ref.name);
            entry != nullptr && entry->validity.poisoned()) {
            parts.push_back(poison::slice(entry->validity.poison, range.begin, range.end()));
        }
    }
    return poison::merge(parts);
}

namespace {

auto evaluate_field_kernels(const ir::Expr& expr, const Table& input, RowRange range,
                            const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string>;

/// One argument of a null-inspecting call, evaluated over the whole range
/// with its poison: whether row `r` is poisoned, null, or (for a condition)
/// true.
struct InspectedArgument {
    ComputedColumn column;
    [[nodiscard]] auto poisoned(std::size_t row) const -> std::optional<PanicSiteId> {
        return column.validity.poison == nullptr ? std::nullopt
                                                 : column.validity.poison->site_of(row);
    }
    [[nodiscard]] auto null(std::size_t row) const -> bool {
        return column.validity.has_value() && !(*column.validity)[row];
    }
    [[nodiscard]] auto truthy(std::size_t row) const -> bool {
        const auto* bools = std::get_if<Column<bool>>(&column.column);
        return bools != nullptr && !null(row) && (*bools)[row];
    }
};

auto inspect_argument(const ir::Expr& arg, const Table& input, RowRange range,
                      const ColumnEvalCtx& ctx) -> std::expected<InspectedArgument, std::string> {
    auto column = evaluate_field_carrying(arg, input, range, ctx);
    if (!column) {
        return std::unexpected(std::move(column.error()));
    }
    return InspectedArgument{.column = std::move(*column)};
}

}  // namespace

auto ordered_poison_rows(const ir::Expr& expr, const Table& input, RowRange range,
                         const ColumnEvalCtx& ctx, const ExecutionScope* scope,
                         std::map<PoisonRow, PanicSiteId>& marked)
    -> std::expected<void, std::string> {
    const auto& call = std::get<ir::CallExpr>(expr.node);
    if (scope != nullptr && (range.begin != 0 || range.count != scope->rows())) {
        return std::unexpected("ordered poison: the scope does not cover the rows");
    }
    const std::size_t n = range.count;
    // The input's row state, numbered from `range.begin`: a row whose place
    // is unknown makes every neighbour unknown, so it is collected (SPEC.md
    // 2.7, "unplaced rows, where order matters"); a row that may not exist
    // decides the rows whose offset or prefix spans it, as a poisoned cell
    // decides the rows that read it.
    const auto in_range = [&](const PoisonPtr& set) {
        PoisonSet local;
        if (set == nullptr) {
            return local;
        }
        for (std::size_t i = 0; i < set->rows.size(); ++i) {
            const auto row = static_cast<std::size_t>(set->rows[i]);
            if (row >= range.begin && row - range.begin < n) {
                local.rows.push_back(static_cast<PoisonRow>(row - range.begin));
                local.sites.push_back(set->sites[i]);
            }
        }
        return local;
    };
    if (const PoisonSet unplaced = in_range(input.row_state.unplaced); !unplaced.empty()) {
        return std::unexpected(operator_panic(unplaced.sites.front()));
    }
    const PoisonSet maybe = in_range(input.row_state.poisoned);
    auto arg = inspect_argument(*call.args.front(), input, range, ctx);
    if (!arg) {
        return std::unexpected(std::move(arg.error()));
    }
    const auto& poison = arg->column.validity.poison;
    if (poison == nullptr && maybe.empty()) {
        return {};
    }
    const auto rule = ir::builtin_function_info(call.callee)->ordered_poison;

    RowReads reads;
    if (rule == ir::OrderedPoison::Shift) {
        reads.kind = RowReads::Kind::Offset;
        reads.backward = call.callee == "lag";
        if (call.args.size() > 1) {
            const auto* lit = std::get_if<ir::Literal>(&call.args[1]->node);
            const auto* offset = lit != nullptr ? std::get_if<std::int64_t>(&lit->value) : nullptr;
            if (offset == nullptr || *offset < 0) {
                const auto& any = poison != nullptr ? *poison : maybe;
                return std::unexpected(operator_panic(any.sites.front()));
            }
            reads.offset = static_cast<std::size_t>(*offset);
        }
    } else if (rule == ir::OrderedPoison::Cumulative) {
        reads.kind = RowReads::Kind::Prefix;
    } else {
        reads.kind = RowReads::Kind::Fill;
        reads.from_front = call.callee == "fill_forward";
    }
    const ReadUncertainty uncertainty{.cells = poison.get(),
                                      .maybe = &maybe,
                                      .null = [&](std::size_t row) { return arg->null(row); }};
    if (scope == nullptr) {
        std::vector<std::size_t> rows(n);
        for (std::size_t r = 0; r < n; ++r) {
            rows[r] = r;
        }
        propagate_reads(reads, rows, uncertainty, marked);
        return {};
    }
    propagate_reads(reads, *scope, uncertainty, marked);
    return {};
}

/// Rule P5 for an order-dependent call at the top of a field (`lag`, `lead`,
/// `cumsum` and its kin, `fill_forward`, `fill_backward`) over a transparent
/// argument: its output rows that read a poisoned row become poisoned nulls.
/// The argument is evaluated again with its poison, only when it reads some.
auto apply_ordered_poison(const ir::Expr& expr, const Table& input, RowRange range,
                          const ColumnEvalCtx& ctx, ComputedColumn& field)
    -> std::expected<void, std::string> {
    std::map<PoisonRow, PanicSiteId> marked;
    if (auto rows = ordered_poison_rows(expr, input, range, ctx, nullptr, marked); !rows) {
        return rows;
    }
    const std::size_t n = range.count;
    PoisonSet out;
    for (const auto& [row, site] : marked) {
        out.rows.push_back(row);
        out.sites.push_back(site);
    }
    if (out.empty()) {
        return {};
    }
    auto& validity = field.validity;
    if (!validity.has_value()) {
        validity.emplace(n, true);
    }
    for (const PoisonRow row : out.rows) {
        validity->set(row, false);
    }
    const std::array<PoisonPtr, 2> both{poison::make(std::move(out)), validity.poison};
    validity.poison = poison::merge(both);
    return {};
}

namespace {

/// The value of `expr` with each `panic` read as a NULL (`ir::without_panics`):
/// its kernels then run without reaching one.
auto nested_value(const ir::Expr& expr, const Table& input, RowRange range,
                  const ColumnEvalCtx& ctx) -> std::expected<ComputedColumn, std::string> {
    // Nested calls may collect poison themselves. Read poisoned cells as
    // plain nulls here and let nested_poison decide which sites survive.
    if (input_poison(expr, input, range)) {
        Table clean = input;
        for (auto& entry : clean.columns) {
            entry.validity.poison.reset();
        }
        return evaluate_field_kernels(ir::without_panics(expr), clean, range, ctx);
    }
    return evaluate_field_kernels(ir::without_panics(expr), input, range, ctx);
}

/// Whether `expr` holds a node whose result a poisoned operand need not
/// poison (`case`, `coalesce`, `fill_null`, `&&`, `||`): the value and
/// poison of such a node are decided together (`evaluate_nested_carrying`).
// NOLINTNEXTLINE(misc-no-recursion)
auto holds_decider(const ir::Expr& expr) -> bool {
    const auto holds = [](const ir::ExprPtr& sub) { return sub != nullptr && holds_decider(*sub); };
    return std::visit(
        [&](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return node.op != ir::LogicalOp::Not || holds(node.left) || holds(node.right);
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                return holds(node.left) || holds(node.right);
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return holds(node.operand);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                if (node.callee == "__case" || node.callee == "coalesce" ||
                    node.callee == "fill_null") {
                    return true;
                }
                return std::ranges::any_of(node.args, holds) ||
                       std::ranges::any_of(node.named_args,
                                           [&](const auto& named) { return holds(named.value); });
            } else {
                return false;
            }
        },
        expr.node);
}

auto evaluate_nested_carrying(const ir::Expr& expr, const Table& input, RowRange range,
                              const ColumnEvalCtx& ctx)
    -> std::expected<ComputedColumn, std::string>;

/// The poison of a `FieldPoisonRule::Nested` expression, bottom-up: a column
/// its own; a `case`, `coalesce`, `fill_null` or `is null` by rules P3 and P4
/// over its arguments' poison and values; `&&` and `||` by Kleene logic
/// (P2); any other operator or pure row-local call the poison of all its
/// arguments, named ones included (P1).
// NOLINTNEXTLINE(misc-no-recursion)
auto nested_poison(const ir::Expr& expr, const Table& input, RowRange range,
                   const ColumnEvalCtx& ctx) -> std::expected<PoisonPtr, std::string> {
    using Result = std::expected<PoisonPtr, std::string>;
    if (holds_decider(expr)) {
        auto carried = evaluate_nested_carrying(expr, input, range, ctx);
        if (!carried) {
            return std::unexpected(std::move(carried.error()));
        }
        return std::move(carried->validity.poison);
    }
    // Rule P1 over `children`: a null-propagating operator is null, so
    // poisoned, wherever an operand is poisoned. (Its value cannot decide
    // that: it reads the poisoned operand as a plain null, which a nested
    // `coalesce` could fill.)
    const auto merged_children = [&](const std::vector<const ir::Expr*>& children) -> Result {
        std::vector<PoisonPtr> parts;
        for (const auto* child : children) {
            if (child == nullptr) {
                continue;
            }
            auto part = nested_poison(*child, input, range, ctx);
            if (!part) {
                return part;
            }
            if (*part != nullptr) {
                parts.push_back(std::move(*part));
            }
        }
        return poison::merge(parts);
    };
    return std::visit(
        [&](const auto& node) -> Result {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                if (node.lexical) {
                    return PoisonPtr{};
                }
                const auto* entry = input.find_entry(node.name);
                if (entry == nullptr || !entry->validity.poisoned()) {
                    return PoisonPtr{};
                }
                return poison::slice(entry->validity.poison, range.begin, range.end());
            } else if constexpr (std::is_same_v<T, ir::Literal>) {
                return PoisonPtr{};
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                // Whether a poisoned value is null is unknown.
                return nested_poison(*node.operand, input, range, ctx);
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                return merged_children({node.left.get(), node.right.get()});
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return merged_children({node.left.get(), node.right.get()});  // `not`
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                if (node.callee == "__null") {
                    return PoisonPtr{};
                }
                if (ir::cast_default(node) != nullptr) {
                    auto converted = evaluate_field_kernels(expr, input, range, ctx);
                    if (!converted) {
                        return std::unexpected(std::move(converted.error()));
                    }
                    return std::move(converted->validity.poison);
                }
                std::vector<const ir::Expr*> children;
                children.reserve(node.args.size() + node.named_args.size());
                for (const auto& arg : node.args) {
                    children.push_back(arg.get());
                }
                for (const auto& named : node.named_args) {
                    children.push_back(named.value.get());
                }
                return merged_children(children);
            } else {
                return std::unexpected(std::string("poison: an operator that does not carry it"));
            }
        },
        expr.node);
}

/// `field` with exactly the rows of `poisoned` a poisoned null.
void poison_field_rows(ComputedColumn& field, PoisonPtr poisoned, RowRange range) {
    auto& validity = field.validity;
    validity.poison = nullptr;
    if (poisoned != nullptr && !poisoned->empty()) {
        if (!validity.has_value()) {
            validity.emplace(range.count, true);
        }
        for (const PoisonRow row : poisoned->rows) {
            validity->set(row, false);
        }
        validity.poison = std::move(poisoned);
    }
}

/// A field the nested or inspecting rule covers: its value and its poison
/// (SPEC.md 2.7), node by node and each node once. A subtree without a node
/// that can decide past a poisoned operand (`holds_decider`) is evaluated by
/// its kernels with each `panic` read as a NULL, and is poisoned wherever an
/// operand is (rule P1). A `case`, `coalesce` or `fill_null` is its lazy
/// kernel with `carry`: one selection for value and poison, a poisoned
/// condition or argument deciding its row. Any other node evaluates its
/// operands this way, then runs over their columns, and is poisoned by its
/// own rule: `&&` and `||` (rule P2) unless a side decides, `is null` and
/// the rest wherever an operand is.
// NOLINTNEXTLINE(misc-no-recursion)
auto evaluate_nested_carrying(const ir::Expr& expr, const Table& input, RowRange range,
                              const ColumnEvalCtx& ctx)
    -> std::expected<ComputedColumn, std::string> {
    if (!holds_decider(expr)) {
        auto field = nested_value(expr, input, range, ctx);
        if (!field) {
            return field;
        }
        auto poisoned = nested_poison(expr, input, range, ctx);
        if (!poisoned) {
            return std::unexpected(std::move(poisoned.error()));
        }
        poison_field_rows(*field, std::move(*poisoned), range);
        return field;
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node);
        call != nullptr &&
        (call->callee == "__case" ||
         (call->named_args.empty() && ((call->callee == "coalesce" && call->args.size() >= 2) ||
                                       (call->callee == "fill_null" && call->args.size() == 2))))) {
        auto type = infer_expr_type(expr, input, ctx.scalars, ctx.externs);
        if (!type) {
            return std::unexpected(std::move(type.error()));
        }
        return call->callee == "__case"
                   ? eval_case_columns(*call, expr, input, range, ctx, *type, true)
                   : eval_coalesce_lazy(*call, expr, input, range, ctx, *type, true);
    }

    // Each operand once, with its poison, as a column of `operands`, which
    // `over` (this node) reads in its place. A literal stays; a `panic` is a
    // NULL that is poisoned on every row.
    struct Operand {
        std::optional<std::string> column;  // evaluated: its name in `operands`
        PoisonPtr poison;
        std::optional<PanicSiteId> panic;
        const ir::Literal* literal = nullptr;
        bool null = false;  // a NULL literal
    };
    const std::size_t n = range.count;
    Table operands;
    operands.logical_rows = n;
    std::vector<Operand> ops;
    ir::Expr over = expr;
    std::optional<std::string> error;
    const auto take = [&](ir::ExprPtr& slot) {
        if (slot == nullptr || error.has_value()) {
            return;
        }
        Operand op;
        if (ir::is_panic_call(*slot)) {
            op.panic = intern_panic_site(ir::panic_message(*slot));
            slot = ir::ExprPtr(ir::without_panics(*slot));
        } else if (is_null_call(*slot)) {
            op.null = true;
        } else if (const auto* literal = std::get_if<ir::Literal>(&slot->node)) {
            op.literal = literal;
        } else {
            auto value = evaluate_field_carrying(*slot, input, range, ctx);
            if (!value) {
                error = std::move(value.error());
                return;
            }
            std::string name = "\x1fnested" + std::to_string(ops.size());
            op.poison = std::move(value->validity.poison);
            if (value->validity.has_value()) {
                operands.add_column(name, std::move(value->column), std::move(*value->validity));
            } else {
                operands.add_column(name, std::move(value->column));
            }
            op.column = name;
            slot = ir::ExprPtr(ir::Expr{ir::ColumnRef{.name = std::move(name)}});
        }
        ops.push_back(std::move(op));
    };
    std::visit(
        [&](auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::BinaryExpr> || std::is_same_v<T, ir::CompareExpr> ||
                          std::is_same_v<T, ir::LogicalExpr>) {
                take(node.left);
                take(node.right);
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                take(node.operand);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                for (auto& arg : node.args) {
                    take(arg);
                }
                for (auto& named : node.named_args) {
                    take(named.value);
                }
            }
        },
        over.node);
    if (error.has_value()) {
        return std::unexpected(std::move(*error));
    }
    // Literals read from `ops` are pointers into `over`, which stays put.
    auto field = evaluate_field_kernels(over, operands, RowRange::whole(n), ctx);
    if (!field) {
        return field;
    }

    const auto site = [&](const Operand& op, std::size_t row) -> std::optional<PanicSiteId> {
        if (op.panic.has_value()) {
            return op.panic;
        }
        return op.poison == nullptr ? std::nullopt
                                    : op.poison->site_of(static_cast<PoisonRow>(row));
    };
    const auto entry_of = [&](const Operand& op) -> const ColumnEntry* {
        return op.column.has_value() ? operands.find_entry(*op.column) : nullptr;
    };
    const auto null_in = [](const ColumnEntry* entry, std::size_t row) {
        return entry->validity.has_value() && !(*entry->validity)[row];
    };
    PoisonSet out;
    const auto poison_row = [&](std::size_t row, PanicSiteId at) {
        out.rows.push_back(static_cast<PoisonRow>(row));
        out.sites.push_back(at);
    };
    const auto* logical = std::get_if<ir::LogicalExpr>(&expr.node);
    if (logical != nullptr && logical->op != ir::LogicalOp::Not) {
        // Rule P2: `a && b` is false where either side is a false value, and
        // `a || b` true where either is a true one; elsewhere a poisoned side
        // poisons it.
        const bool decider = logical->op == ir::LogicalOp::Or;
        const auto decides = [&](const Operand& op, std::size_t row) {
            if (op.literal != nullptr) {
                const auto* value = std::get_if<bool>(&op.literal->value);
                return value != nullptr && *value == decider;
            }
            const ColumnEntry* entry = entry_of(op);
            if (entry == nullptr || null_in(entry, row)) {
                return false;
            }
            const auto* bools = std::get_if<Column<bool>>(entry->column.get());
            return bools != nullptr && (*bools)[row] == decider;
        };
        for (std::size_t row = 0; row < n; ++row) {
            std::optional<PanicSiteId> at;
            bool decided = false;
            for (const Operand& op : ops) {
                if (const auto poisoned = site(op, row)) {
                    at = at.has_value() ? at : poisoned;
                } else if (decides(op, row)) {
                    decided = true;
                }
            }
            if (at.has_value() && !decided) {
                poison_row(row, *at);
            }
        }
    } else {
        // Any operand's poison (`is null`: whether a poisoned value is null is
        // unknown), and what the node's own kernel made.
        for (std::size_t row = 0; row < n; ++row) {
            for (const Operand& op : ops) {
                if (const auto at = site(op, row)) {
                    poison_row(row, *at);
                    break;
                }
            }
        }
    }
    const std::array<PoisonPtr, 2> both{poison::make(std::move(out)),
                                        std::move(field->validity.poison)};
    poison_field_rows(*field, poison::merge(both), range);
    return field;
}

/// The poison the `panic`s in `expr` make, for an expression no carrying
/// rule covers (`FieldPoisonRule::Collects`): the union, row by row, of the
/// poison of its largest subexpressions that hold a `panic` and that a rule
/// covers. Nullopt when a `panic` stands directly in an expression no rule
/// covers, whose rows only its kernel knows.
// NOLINTNEXTLINE(misc-no-recursion)
auto panic_poison(const ir::Expr& expr, const Table& input, RowRange range,
                  const ColumnEvalCtx& ctx)
    -> std::expected<std::optional<PoisonPtr>, std::string> {
    if (!ir::contains_panic(expr)) {
        return PoisonPtr{};
    }
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call != nullptr && ir::is_panic_call(expr)) {
        return std::nullopt;
    }
    if ((call != nullptr && ir::cast_default(*call) != nullptr) ||
        ir::field_poison_rule(expr) != ir::FieldPoisonRule::Collects) {
        auto carried = evaluate_field_carrying(expr, input, range, ctx);
        if (!carried) {
            return std::unexpected(std::move(carried.error()));
        }
        return std::move(carried->validity.poison);
    }
    std::vector<PoisonPtr> parts;
    std::optional<std::string> error;
    bool opaque = false;
    const auto add = [&](const ir::ExprPtr& sub) {
        if (sub == nullptr || error.has_value() || opaque) {
            return;
        }
        auto part = panic_poison(*sub, input, range, ctx);
        if (!part) {
            error = std::move(part.error());
        } else if (!part->has_value()) {
            opaque = true;
        } else {
            parts.push_back(std::move(**part));
        }
    };
    std::visit(
        [&](const auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::BinaryExpr> || std::is_same_v<T, ir::CompareExpr> ||
                          std::is_same_v<T, ir::LogicalExpr>) {
                add(node.left);
                add(node.right);
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                add(node.operand);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                for (const auto& arg : node.args) {
                    add(arg);
                }
                for (const auto& named : node.named_args) {
                    add(named.value);
                }
            }
        },
        expr.node);
    if (error.has_value()) {
        return std::unexpected(std::move(*error));
    }
    if (opaque) {
        return std::nullopt;
    }
    return poison::merge(parts);
}

}  // namespace

auto evaluate_field_carrying(const ir::Expr& expr, const Table& input, RowRange range,
                             const ColumnEvalCtx& ctx)
    -> std::expected<ComputedColumn, std::string> {
    // The cast kernel already combines source poison with the selected
    // default rows. Merging all referenced columns would include unused defaults.
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node); call && ir::cast_default(*call)) {
        return evaluate_field_kernels(expr, input, range, ctx);
    }
    // Value and poison together, node by node: a `case` takes its arms by one
    // selection, so a poisoned condition runs no arm (SPEC.md 5.3).
    const auto top_rule = ir::field_poison_rule(expr);
    if ((top_rule == ir::FieldPoisonRule::Nested || top_rule == ir::FieldPoisonRule::Inspecting) &&
        (ir::contains_panic(expr) || input_poison(expr, input, range) != nullptr)) {
        return evaluate_nested_carrying(expr, input, range, ctx);
    }
    if (ir::field_poison_rule(expr) == ir::FieldPoisonRule::Collects && ir::contains_panic(expr) &&
        input_poison(expr, input, range) == nullptr) {
        // Its kernels would collect the poison of a `panic` below them: its
        // value is computed with each `panic` read as a NULL, and its poison
        // is that of the `panic`s, which the plan collects right above the
        // update (SPEC.md 7.1, "Plan rewrites").
        auto made = panic_poison(expr, input, range, ctx);
        if (!made) {
            return std::unexpected(std::move(made.error()));
        }
        if (made->has_value()) {
            auto field = evaluate_field_kernels(ir::without_panics(expr), input, range, ctx);
            if (field) {
                poison_field_rows(*field, std::move(**made), range);
            }
            return field;
        }
    }
    auto field = evaluate_field_kernels(expr, input, range, ctx);
    if (!field) {
        return field;
    }
    const auto inputs = input_poison(expr, input, range);
    if (inputs == nullptr &&
        (input.row_state.empty() || (ir::field_poison_rule(expr) != ir::FieldPoisonRule::Ordered &&
                                     ir::field_poison_rule(expr) != ir::FieldPoisonRule::Spread))) {
        // No poisoned cell reaches it, and an ordered or rolling call's rows
        // are certain.
        return field;
    }
    const auto rule = ir::field_poison_rule(expr);
    if (rule == ir::FieldPoisonRule::Collects) {
        // Its kernels would read the poisoned cells as nulls and lose the
        // poison, so they are collected here instead. The poison-carrying
        // marks keep poison away from such an expression; this is the net.
        return std::unexpected(operator_panic(inputs->sites.front()));
    }
    if (rule == ir::FieldPoisonRule::Ordered) {
        if (auto applied = apply_ordered_poison(expr, input, range, ctx, *field); !applied) {
            return std::unexpected(std::move(applied.error()));
        }
        return field;
    }
    if (rule == ir::FieldPoisonRule::Spread) {
        // Rolling calls with their own windows (an aggregate needs a group,
        // which an ungrouped update has not: it is the whole range).
        if (range.begin != 0 || range.count != input.rows()) {
            const PoisonPtr& any = inputs != nullptr ? inputs : input.row_state.poisoned;
            return std::unexpected(operator_panic(any->sites.front()));
        }
        const auto scope = ExecutionScope::whole(range.count);
        auto& validity = field->validity;
        std::map<PoisonRow, PanicSiteId> poisoned;
        // Under a `window` clause, its rolling calls take the clause's frame.
        std::optional<WindowClause> clause;
        if (ctx.window.has_value()) {
            clause = WindowClause{.nanos = ctx.window->count(), .aligned = ctx.window_aligned};
        }
        if (auto spread = spread_rows(
                expr, input, scope, clause ? &*clause : nullptr, ctx,
                [&](std::size_t row) { return validity.has_value() && !(*validity)[row]; },
                poisoned);
            !spread) {
            return std::unexpected(std::move(spread.error()));
        }
        if (!poisoned.empty()) {
            if (!validity.has_value()) {
                validity.emplace(range.count, true);  // keeps the poison it carries
            }
            PoisonSet set;
            for (const auto& [row, site] : poisoned) {
                validity->set(row, false);
                set.rows.push_back(row);
                set.sites.push_back(site);
            }
            poison::add(validity.poison, poison::make(std::move(set)));
        }
        return field;
    }
    // Rules P1 and P2: the inputs' poison where the result is null (a
    // poisoned row is null in every input, so a propagating kernel leaves it
    // null; `false && p` is not, and is not poisoned).
    const auto& validity = field->validity;
    auto kept = poison::keep_if(
        inputs, [&](std::size_t row) { return validity.has_value() && !(*validity)[row]; });
    const std::array<PoisonPtr, 2> both{field->validity.poison, std::move(kept)};
    field->validity.poison = poison::merge(both);
    return field;
}

namespace {

auto evaluate_field_kernels(const ir::Expr& expr, const Table& input, RowRange range,
                            const ColumnEvalCtx& ctx)
    -> std::expected<ComputedColumn, std::string> {
    const std::size_t table_rows = input.rows();
    const bool whole = range.is_whole(table_rows);
    // Row count of the *result*. The paths that honour a partial range produce
    // exactly this many rows; the ones that do not are guarded below.
    const std::size_t rows = range.count;
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        // A row-local builtin with a column kernel (a cast, `like`, coalesce,
        // ...) over a partial range: its arguments are columns and literals, so
        // the kernel runs over just the columns it reads, sliced to the range.
        if (const auto* fn = find_builtin(call->callee);
            fn != nullptr && !whole && use_column_kernel(*fn, *call) && !is_column_only(*fn)) {
            std::vector<ir::ColumnRef> refs;
            ir::collect_expr_columns(expr, refs);
            Table slice;
            for (const auto& ref : refs) {
                if (ref.lexical || slice.find(ref.name) != nullptr) {
                    continue;
                }
                if (const auto* entry = input.find_entry(ref.name)) {
                    auto column = borrow_or_gather_range(*entry, range);
                    if (auto validity =
                            gather_validity(entry->validity, range.begin, range.end())) {
                        slice.add_column(ref.name, std::move(column), std::move(*validity));
                    } else {
                        slice.add_column(ref.name, std::move(column));
                    }
                }
            }
            slice.logical_rows = rows;
            return column_eval_of(*fn)(*call, slice, rows, ctx);
        }
        if (const auto* fn = find_builtin(call->callee);
            fn != nullptr && use_column_kernel(*fn, *call)) {
            // A whole-column builtin (rolling/cum/lag, generators) reads
            // neighbouring rows or the whole frame, so a range would change its
            // answer rather than just its cost. These are permanently
            // non-range-native, not merely un-threaded yet.
            if (!whole) {
                invariant_violation(
                    "evaluate_field: whole-column builtin under a partial row range — "
                    "is_range_native_expr must never admit a column-kernel call");
            }
            auto col = column_eval_of(*fn)(*call, input, rows, ctx);
            if (!col) {
                return col;
            }
            // A generator told to produce fewer rows than the frame (rep's
            // length_out) must error, not leave a short column whose missing
            // tail reads out of bounds. rows == 0 is the data-gen bootstrap:
            // a generator field on an empty frame grows it.
            const std::size_t got = std::visit([](const auto& c) { return c.size(); }, col->column);
            if (rows != 0 && got != rows) {
                return std::unexpected(call->callee + ": generates " + std::to_string(got) +
                                       " rows but the frame has " + std::to_string(rows));
            }
            return col;
        }
    }
    auto inferred = infer_expr_type(expr, input, ctx.scalars, ctx.externs);
    if (!inferred) {
        return std::unexpected(inferred.error());
    }
    // The fused numeric tree is range-aware: its leaves advance their base
    // pointers by `range.begin`. It declines anything it cannot compile.
    bool floor_nulls = true;
    if (auto fast = try_fast_update_numeric_expr(expr, input, range, inferred.value(), ctx.scalars,
                                                 &floor_nulls);
        fast.has_value()) {
        return ComputedColumn{.column = std::move(fast.value()),
                              .validity = Nullness::fresh(collect_expr_validity(
                                  expr, input, range, ctx.scalars, {.floor = floor_nulls}))};
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        return eval_call_columns(*call, expr, input, range, ctx, inferred.value());
    }
    // Everything else -- a column, a literal, arithmetic, a comparison, logic,
    // `is null` -- is the vectorized, validity-aware evaluator's.
    auto res = eval_value_vec(expr, input, ctx.scalars, range, ctx.window, ctx.window_aligned,
                              ctx.externs);
    if (!res) {
        return std::unexpected(res.error());
    }
    // A bare column comes back borrowed, at the range's offset: copy its rows.
    if (const auto* const* borrowed = std::get_if<const ColumnValue*>(&res->data)) {
        std::optional<ValidityBitmap> validity;
        if (const auto* v = res->get_validity()) {
            validity =
                gather_validity(std::optional<ValidityBitmap>{*v}, res->offset, res->offset + rows);
        }
        // A borrowed table column carries no poison yet: poison stops at the
        // field boundary until propagation lands (plan step 1b.3).
        return ComputedColumn{.column = gather_range(**borrowed, res->offset, res->offset + rows),
                              .validity = Nullness::fresh(std::move(validity))};
    }
    Nullness validity;
    if (res->owned_validity.has_value() || res->owned_validity.poisoned()) {
        validity = std::move(res->owned_validity);
    } else if (const auto* v = res->get_validity()) {
        validity = Nullness::fresh(*v);
    }
    return ComputedColumn{.column = std::move(std::get<ColumnValue>(res->data)),
                          .validity = std::move(validity)};
}

}  // namespace

namespace {

/// Whether `value` may stand in `column`'s type (an integer widens to a
/// Float64 or Decimal).
auto scalar_fits_column(const ColumnValue& column, const ScalarValue& value) -> bool {
    return std::visit(
        [&](const auto& col) -> bool {
            using T = std::decay_t<decltype(col)>::value_type;
            if constexpr (std::is_same_v<T, std::int64_t>) {
                return std::holds_alternative<std::int64_t>(value);
            } else if constexpr (std::is_same_v<T, double>) {
                return std::holds_alternative<double>(value) ||
                       std::holds_alternative<std::int64_t>(value);
            } else if constexpr (std::is_same_v<T, bool>) {
                return std::holds_alternative<bool>(value);
            } else if constexpr (std::is_same_v<T, Date>) {
                return std::holds_alternative<Date>(value);
            } else if constexpr (std::is_same_v<T, Timestamp>) {
                return std::holds_alternative<Timestamp>(value);
            } else if constexpr (std::is_same_v<T, Decimal>) {
                return std::holds_alternative<DecimalValue>(value) ||
                       std::holds_alternative<std::int64_t>(value);
            } else {
                return std::holds_alternative<std::string>(value);  // String, Categorical
            }
        },
        column);
}

}  // namespace

auto apply_shift_default(const std::string& fname, const ir::Expr& value_expr,
                         const ShiftMapping& shift, LagLeadResult& result,
                         const ScalarRegistry* scalars, const ExternRegistry* externs)
    -> std::expected<void, std::string> {
    const std::size_t rows = std::visit([](const auto& col) { return col.size(); }, result.column);
    const auto is_edge = [&](std::size_t i) { return i >= shift.edge_begin && i < shift.edge_end; };
    if (ir::is_panic_call(value_expr)) {
        // `default = panic(..)`: the edge rows are poisoned (still null).
        PoisonSet set;
        const PanicSiteId site = intern_panic_site(ir::panic_message(value_expr));
        for (std::size_t i = 0; i < rows; ++i) {
            if (is_edge(i)) {
                set.rows.push_back(static_cast<runtime::PoisonRow>(i));
                set.sites.push_back(site);
            }
        }
        result.poison = poison::make(std::move(set));
        return {};
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&value_expr.node);
        call != nullptr && call->callee == "__null") {
        return {};  // `default = null`: the edge stays null
    }
    auto value = evaluate_scalar_expr(value_expr, scalars, externs);
    if (!value) {
        return std::unexpected(fname + ": default: " + value.error());
    }
    if (std::holds_alternative<NullScalar>(*value)) {
        return {};  // `default = null`: the edge stays null
    }
    if (!scalar_fits_column(result.column, *value)) {
        return std::unexpected(fname + ": the default must have the column's type");
    }
    ColumnValue filled = std::visit(
        [&](const auto& col) -> ColumnValue {
            using ColT = std::decay_t<decltype(col)>;
            ColT out;
            out.set_meta(col.meta());
            out.reserve(rows);
            return ColumnValue{std::move(out)};
        },
        result.column);
    std::visit(
        [&](const auto& col) {
            using ColT = std::decay_t<decltype(col)>;
            auto& out = std::get<ColT>(filled);
            for (std::size_t i = 0; i < rows; ++i) {
                if (is_edge(i)) {
                    append_scalar(filled, *value);
                } else {
                    out.push_back(col[i]);
                }
            }
        },
        result.column);
    result.column = std::move(filled);
    if (result.validity.has_value()) {
        for (std::size_t i = 0; i < rows; ++i) {
            if (is_edge(i)) {
                result.validity->set(i, true);
            }
        }
    }
    return {};
}

// Produce a shifted copy of a column: lag(col, n)[i] = col[i-n], lead(col, n)[i] = col[i+n].
// Out-of-bounds entries are filled with type-appropriate zero/default values.
// LagLeadResult is declared up top (before eval_value_vec, which also calls this).
auto eval_lag_lead_column(const ir::CallExpr& call, const Table& input, bool is_lag,
                          const ScalarRegistry* scalars, const ExternRegistry* externs)
    -> std::expected<LagLeadResult, std::string> {
    const std::string fname = is_lag ? "lag" : "lead";
    if (call.args.size() != 2) {
        return std::unexpected(fname + ": expected 2 arguments");
    }
    const auto* col_ref = ir::as_column_ref(*call.args[0]);
    if (!col_ref) {
        return std::unexpected(fname + ": first argument must be a column name");
    }
    auto offset_value = evaluate_scalar_expr(*call.args[1], scalars, externs);
    if (!offset_value) {
        return std::unexpected(fname + ": " + offset_value.error());
    }
    const auto* offset_val = std::get_if<std::int64_t>(&offset_value.value());
    if (offset_val == nullptr || *offset_val < 0) {
        return std::unexpected(fname + ": second argument must evaluate to a non-negative Int64");
    }
    const auto* src = input.find(col_ref->name);
    if (!src) {
        return std::unexpected(fname + ": unknown column '" + col_ref->name + "'");
    }
    auto n = static_cast<std::size_t>(*offset_val);
    std::size_t rows = input.rows();
    LagLeadResult result;
    result.column = std::visit(
        [&](const auto& col) -> ColumnValue {
            using ColT = std::decay_t<decltype(col)>;
            ColT out;
            // A shifted column means what its source means: a Decimal keeps
            // its scale, a Timestamp its zone.
            out.set_meta(col.meta());
            if constexpr (std::is_same_v<ColT, Column<Categorical>> ||
                          std::is_same_v<ColT, Column<std::string>>) {
                // Categorical/string: element-wise fallback (no plain memcpy).
                out.reserve(rows);
                const auto push_default = [&] {
                    if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                        out.push_back(std::string_view{});
                    } else {
                        using T = ColT::value_type;
                        out.push_back(T{});
                    }
                };
                if (is_lag) {
                    for (std::size_t i = 0; i < rows; ++i) {
                        if (i < n) {
                            push_default();
                        } else {
                            out.push_back(col[i - n]);
                        }
                    }
                } else {
                    for (std::size_t i = 0; i < rows; ++i) {
                        if (i + n >= rows) {
                            push_default();
                        } else {
                            out.push_back(col[i + n]);
                        }
                    }
                }
            } else {
                // POD column: bulk-copy the shifted region and default only
                // the `n` boundary rows (null below), rather than zero-filling
                // the whole column first.
                using T = ColT::value_type;
                if constexpr (!std::is_same_v<ColT, Column<bool>> &&
                              ::ibex::detail::overwrite_safe_v<T>) {
                    out.resize_for_overwrite(rows);
                    const std::size_t edge = std::min(n, rows);
                    std::fill_n(is_lag ? out.data() : out.data() + (rows - edge), edge, T{});
                } else {
                    out.resize(rows);  // zero-initialises
                }
                if constexpr (std::is_same_v<ColT, Column<bool>>) {
                    if (is_lag) {
                        for (std::size_t i = n; i < rows; ++i) {
                            out.set(i, col[i - n]);
                        }
                    } else {
                        for (std::size_t i = 0; i + n < rows; ++i) {
                            out.set(i, col[i + n]);
                        }
                    }
                } else {
                    if constexpr (std::is_same_v<T, std::int64_t>) {
                        if (col.is_compact_int32()) {
                            if (n < rows) {
                                // A raw widening copy; through IntegerView it
                                // tested the width per element (+29%).
                                widen_int32(col.compact_int32_data() + (is_lag ? 0 : n), rows - n,
                                            out.data() + (is_lag ? n : 0));
                            }
                            return out;
                        }
                    }
                    if (is_lag) {
                        if (n < rows)
                            std::memcpy(out.data() + n, col.data(), (rows - n) * sizeof(T));
                    } else {
                        if (n < rows)
                            std::memcpy(out.data(), col.data() + n, (rows - n) * sizeof(T));
                    }
                }
            }
            return out;
        },
        *src);

    // Mark the out-of-bounds rows null. For lag, that's the first `n` rows;
    // for lead, the last `n`. Without this every consumer would have to know
    // that `lag(x, k)` returns 0/empty for the boundary rather than null —
    // and `(close - lag(close, 1)) / lag(close, 1)` would silently produce a
    // meaningful-looking number for the first row of each group.
    const ShiftMapping shift(rows, n, is_lag);
    if (shift.edge_begin != shift.edge_end) {
        ValidityBitmap bm(rows, true);
        for (std::size_t i = shift.edge_begin; i < shift.edge_end; ++i) {
            bm.set(i, false);
        }
        result.validity = std::move(bm);
    }
    // A null source row is null where it lands: `lag(x, 1)` after a null `x`
    // is null, not the type's zero.
    if (const auto* entry = input.find_entry(col_ref->name);
        entry != nullptr && entry->validity.has_value() && rows > 0) {
        if (!result.validity.has_value()) {
            result.validity.emplace(rows, true);
        }
        const auto& source = *entry->validity;
        for (std::size_t i = 0; i < shift.length; ++i) {
            if (!source[shift.source + i]) {
                result.validity->set(shift.destination + i, false);
            }
        }
    }
    const auto defaulted = std::ranges::find_if(
        call.named_args, [](const ir::NamedArg& named) { return named.name == "default"; });
    if (defaulted != call.named_args.end() && n > 0 && rows > 0) {
        if (auto applied =
                apply_shift_default(fname, *defaulted->value, shift, result, scalars, externs);
            !applied) {
            return std::unexpected(std::move(applied.error()));
        }
    }
    return result;
}

/// `cumsum`, `cumprod`, `cummax` and `cummin` of a column: each row's value
/// reduces the rows up to it. A null row takes no part and stays null.
auto eval_running_column(const ir::CallExpr& call, const Table& input)
    -> std::expected<ComputedColumn, std::string> {
    const std::string& fname = call.callee;
    const Running kind = running_reduction(fname).value_or(Running::Sum);
    if (call.args.size() != 1) {
        return std::unexpected(fname + ": expected 1 argument");
    }
    const auto* col_ref = ir::as_column_ref(*call.args[0]);
    if (!col_ref) {
        return std::unexpected(fname + ": argument must be a column name");
    }
    const auto* entry = input.find_entry(col_ref->name);
    if (entry == nullptr) {
        return std::unexpected(fname + ": unknown column '" + col_ref->name + "'");
    }
    const std::size_t rows = input.rows();
    const ValidityBitmap* validity = entry->validity.has_value() ? &*entry->validity : nullptr;
    const auto result_validity = [&] {
        return validity != nullptr ? Nullness::fresh(ValidityBitmap(*validity))
                                   : Nullness(std::nullopt);
    };
    const bool extreme = kind == Running::Max || kind == Running::Min;
    if (const auto* decimal_col = std::get_if<Column<Decimal>>(entry->column.get());
        decimal_col != nullptr && !extreme) {
        if (kind == Running::Product) {
            return std::unexpected("cumprod: Decimal result precision and scale are not fixed");
        }
        const DecimalType result_type = decimal::sum_result_type(decimal_type_of(*decimal_col));
        Column<Decimal> result = make_decimal_column(result_type);
        result.resize(rows);
        Int128 sum = 0;
        const Decimal* values = decimal_col->data();
        Decimal* output = result.data();
        for (std::size_t i = 0; i < rows; ++i) {
            if (validity != nullptr && !(*validity)[i]) {
                output[i] = Decimal{};
                continue;
            }
            Int128 next = 0;
            if (!decimal::checked_add(sum, values[i].units, next) ||
                !decimal::fits(next, result_type.precision)) {
                return std::unexpected("cumsum(" + col_ref->name +
                                       "): decimal overflow: "
                                       "result does not fit " +
                                       decimal::type_name(result_type));
            }
            sum = next;
            output[i] = Decimal{sum};
        }
        return ComputedColumn{.column = ColumnValue{std::move(result)},
                              .validity = result_validity()};
    }
    return std::visit(
        [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
            using ColT = std::decay_t<decltype(col)>;
            using T = ColT::value_type;
            constexpr bool kNumber = std::is_same_v<T, std::int64_t> || std::is_same_v<T, double>;
            constexpr bool kOrdered = kNumber || std::is_same_v<T, Decimal> ||
                                      std::is_same_v<T, Date> || std::is_same_v<T, Timestamp>;
            if constexpr (kOrdered) {
                // Both ends are hoisted out of the loop on purpose. A Column
                // may hold adopted (Arrow) storage, so every `col[i]` and every
                // `push_back` would otherwise re-test which storage is in use —
                // two branches per row, against ~1 cycle of real work. Resolving
                // the pointers once costs the same branch twice in total.
                const auto run = [&]<Running Kind> -> ComputedColumn {
                    ColT result;
                    result.set_meta(col.meta());
                    // Every slot is written below, so skip the value-initialising
                    // fill `resize` would do — that fill is a second full pass
                    // over the output, as expensive as the computation itself.
                    result.resize_for_overwrite(rows);
                    const auto in = value_reader(col);
                    const auto row_at = [](std::size_t i) { return i; };
                    if (validity == nullptr) {
                        run_reduction<Kind>(in, result.data(), rows, row_at,
                                            [](std::size_t) { return true; });
                    } else {
                        run_reduction<Kind>(in, result.data(), rows, row_at,
                                            [&](std::size_t i) { return (*validity)[i]; });
                    }
                    return ComputedColumn{.column = ColumnValue{std::move(result)},
                                          .validity = result_validity()};
                };
                if (extreme) {
                    return kind == Running::Max ? run.template operator()<Running::Max>()
                                                : run.template operator()<Running::Min>();
                }
                if constexpr (kNumber) {
                    return kind == Running::Sum ? run.template operator()<Running::Sum>()
                                                : run.template operator()<Running::Product>();
                }
            }
            return std::unexpected(
                fname + (extreme ? ": column must be a number, a Decimal, a Date or a Timestamp"
                                 : ": column must be numeric (Int or Float)"));
        },
        *entry->column);
}

// ─── Null-fill functions ──────────────────────────────────────────────────────
//
// fill_null(col, value)  — constant fill: replace every null cell with `value`
// fill_forward(col)      — LOCF: carry the last valid value forward
// fill_backward(col)     — NOCB: carry the next valid value backward
//
// fill_forward/fill_backward leave unfillable leading/trailing nulls as null.
// fill_null produces a column with no validity bitmap (all rows are valid).

/// LOCF (`forward`) or NOCB over a dense column in parallel row ranges: each
/// range finds its last (first) valid row, a scan over the ranges gives each
/// one the carry from the nearest earlier (later) range that has a value, and
/// every range then fills on its own. Rows with nothing to carry -- before the
/// first valid row (after the last) -- get T{}; their nulls are the caller's,
/// from the returned edge: the first valid row for LOCF, one past the last for
/// NOCB (`rows` / 0 when there is none).
/// The carry step of a fill: `value` at a valid row, else `carry`, without a
/// branch. As a plain ternary Clang compiled a branch on the null bit, which
/// a scattered 10% of nulls mispredicts (fill_backward over Int64 7.3-9.1 ms
/// with code placement alone, against 5.3 branch-free): x86's cmov conversion
/// turns a select whose operand comes straight from a load into a branch. The
/// empty asm makes `value` an opaque register, so the select stays a cmov.
template <typename T>
[[nodiscard]] inline auto fill_pick(bool valid, T value, T carry) noexcept -> T {
#if defined(__GNUC__) || defined(__clang__)
    if constexpr (std::is_integral_v<T>) {
        asm("" : "+r"(value));
    }
#endif
    return valid ? value : carry;
}

template <typename Source, typename T, typename Valid>
auto fill_carry_ranges(Source in, T* dst, std::size_t rows, Valid is_valid, std::size_t ranges,
                       bool forward) -> std::size_t {
    constexpr std::size_t kNone = std::numeric_limits<std::size_t>::max();
    const std::size_t grain = (rows + ranges - 1) / ranges;
    std::vector<std::size_t> edge(ranges, kNone);   // last (LOCF) / first (NOCB) valid
    std::vector<std::size_t> first(ranges, kNone);  // first valid (LOCF edge)
    std::vector<std::size_t> last(ranges, kNone);   // last valid (NOCB edge)
    const auto run = [&](const auto& body) {
        auto batch = process_worker_pool().submit(ranges, [&](std::size_t r) {
            const std::size_t b = std::min(rows, r * grain);
            body(r, b, std::min(rows, b + grain));
        });
        batch.wait();
    };
    run([&](std::size_t r, std::size_t b, std::size_t e) {
        for (std::size_t i = b; i < e; ++i) {
            if (is_valid(i)) {
                first[r] = i;
                break;
            }
        }
        for (std::size_t i = e; i-- > b;) {
            if (is_valid(i)) {
                last[r] = i;
                break;
            }
        }
        edge[r] = forward ? last[r] : first[r];
    });
    // carry[r]: the row whose value range r starts from, or kNone.
    std::vector<std::size_t> carry(ranges, kNone);
    if (forward) {
        for (std::size_t r = 1; r < ranges; ++r) {
            carry[r] = edge[r - 1] != kNone ? edge[r - 1] : carry[r - 1];
        }
    } else {
        for (std::size_t r = ranges - 1; r-- > 0;) {
            carry[r] = edge[r + 1] != kNone ? edge[r + 1] : carry[r + 1];
        }
    }
    run([&](std::size_t r, std::size_t b, std::size_t e) {
        bool have = carry[r] != kNone;
        T value = have ? T{in[carry[r]]} : T{};
        if (forward) {
            for (std::size_t i = b; i < e; ++i) {
                if (is_valid(i)) {
                    value = in[i];
                    have = true;
                }
                dst[i] = have ? value : T{};
            }
        } else {
            for (std::size_t i = e; i-- > b;) {
                if (is_valid(i)) {
                    value = in[i];
                    have = true;
                }
                dst[i] = have ? value : T{};
            }
        }
    });
    if (forward) {
        for (std::size_t r = 0; r < ranges; ++r) {
            if (first[r] != kNone) {
                return first[r];
            }
        }
        return rows;
    }
    for (std::size_t r = ranges; r-- > 0;) {
        if (last[r] != kNone) {
            return last[r] + 1;
        }
    }
    return 0;
}

// fill_null(col, value): replace every null cell with the scalar `value`.
// Accepts any column type; `value` must be a literal matching the column type.
// Returns a column with no validity bitmap.
auto eval_fill_null(const ir::CallExpr& call, const Table& input)
    -> std::expected<FillResult, std::string> {
    if (call.args.size() != 2) {
        return std::unexpected("fill_null: expected 2 arguments (col, value)");
    }
    const auto* col_ref = ir::as_column_ref(*call.args[0]);
    if (!col_ref) {
        return std::unexpected("fill_null: first argument must be a column name");
    }
    const auto* entry = input.find_entry(col_ref->name);
    if (!entry) {
        return std::unexpected("fill_null: unknown column '" + col_ref->name + "'");
    }
    const auto* fill_lit = std::get_if<ir::Literal>(&call.args[1]->node);
    if (!fill_lit) {
        return std::unexpected("fill_null: second argument must be a literal value");
    }

    std::size_t rows = input.rows();
    const bool has_validity = entry->validity.has_value();

    return std::visit(
        [&](const auto& col) -> std::expected<FillResult, std::string> {
            using ColT = std::decay_t<decltype(col)>;
            using T = ColT::value_type;

            // Extract the fill value of type T from the literal using std::get_if.
            // Each branch is a constexpr-guarded check on a specific alternative.
            std::optional<T> maybe_fill;
            if constexpr (std::is_same_v<T, std::int64_t>) {
                if (const auto* int_value = std::get_if<std::int64_t>(&fill_lit->value))
                    maybe_fill = *int_value;
                else if (const auto* double_value = std::get_if<double>(&fill_lit->value))
                    maybe_fill = static_cast<std::int64_t>(*double_value);
            } else if constexpr (std::is_same_v<T, double>) {
                if (const auto* double_value = std::get_if<double>(&fill_lit->value))
                    maybe_fill = *double_value;
                else if (const auto* int_value = std::get_if<std::int64_t>(&fill_lit->value))
                    maybe_fill = static_cast<double>(*int_value);
            } else if constexpr (std::is_same_v<T, bool>) {
                if (const auto* v = std::get_if<bool>(&fill_lit->value))
                    maybe_fill = *v;
            } else if constexpr (std::is_same_v<T, std::string_view>) {
                // Covers both Column<std::string> and Column<Categorical>.
                // The literal's std::string lives as long as the IR tree.
                if (const auto* v = std::get_if<std::string>(&fill_lit->value))
                    maybe_fill = std::string_view(*v);
            } else if constexpr (std::is_same_v<T, Date>) {
                if (const auto* v = std::get_if<Date>(&fill_lit->value))
                    maybe_fill = *v;
            } else if constexpr (std::is_same_v<T, Timestamp>) {
                if (const auto* v = std::get_if<Timestamp>(&fill_lit->value))
                    maybe_fill = *v;
            } else if constexpr (std::is_same_v<T, Decimal>) {
                // A decimal or integer literal, fitted to the column's own
                // Decimal(p, s): the fill must not change the column's type.
                if (std::holds_alternative<DecimalValue>(fill_lit->value) ||
                    std::holds_alternative<std::int64_t>(fill_lit->value)) {
                    auto units = fit_decimal(scalar_from_literal(*fill_lit), decimal_type_of(col));
                    if (!units) {
                        return std::unexpected("fill_null: " + units.error());
                    }
                    maybe_fill = Decimal{*units};
                }
            }

            if (!maybe_fill) {
                return std::unexpected(
                    "fill_null: fill value type does not match column type for '" + col_ref->name +
                    "'");
            }
            const T fill_val = *maybe_fill;

            ColT result;
            // Filling nulls does not change what the values mean: a Decimal
            // keeps its scale, a Timestamp its zone.
            result.set_meta(col.meta());
            ColumnAppender<ColT> out(result, rows);
            for (std::size_t i = 0; i < rows; ++i) {
                const bool is_null_row = has_validity && !(*entry->validity)[i];
                out.push(is_null_row ? fill_val : col[i]);
            }
            // All rows are now valid (nulls replaced).
            return FillResult{std::move(result), std::nullopt};
        },
        *entry->column);
}

// fill_forward(col): LOCF — carry the last valid (non-null) value forward.
// Unfillable leading nulls (no prior valid value) remain null.
auto eval_fill_forward(const ir::CallExpr& call, const Table& input, const ExecutionContext* exec)
    -> std::expected<FillResult, std::string> {
    if (call.args.size() != 1) {
        return std::unexpected("fill_forward: expected 1 argument (col)");
    }
    const auto* col_ref = ir::as_column_ref(*call.args[0]);
    if (!col_ref) {
        return std::unexpected("fill_forward: argument must be a column name");
    }
    const auto* entry = input.find_entry(col_ref->name);
    if (!entry) {
        return std::unexpected("fill_forward: unknown column '" + col_ref->name + "'");
    }

    // If there's no validity bitmap, no nulls exist — return the column unchanged.
    if (!entry->validity.has_value()) {
        return FillResult{.column = *entry->column, .validity = std::nullopt};
    }

    std::size_t rows = input.rows();
    const auto& validity = *entry->validity;

    return std::visit(
        [&](const auto& col) -> std::expected<FillResult, std::string> {
            using ColT = std::decay_t<decltype(col)>;
            using T = ColT::value_type;
            ColT result;
            // As in `fill_null`: a filled Decimal keeps its scale, a Timestamp
            // its zone.
            result.set_meta(col.meta());
            ColumnAppender<ColT> out(result, rows);
            std::optional<ValidityBitmap> out_validity;

            if constexpr (is_dense_column_v<ColT>) {
                // The input storage is resolved once, here, and the carry lives in
                // a register. Reading through `col[i]` and `validity[i]` re-tests
                // "is this adopted Arrow storage?" and reloads both buffer
                // pointers on every row, because the store to the output may
                // alias the members they read -- about twenty instructions and a
                // spilled carry per row for one load, one bit test and one store.
                // IntegerView's per-row width test did the same for Int64, and
                // widening a compact column first cost +32%: the loop below is
                // compiled per physical width and widens as it stores.
                T* const dst = out.data();
                const std::uint8_t* const bits = validity.buffer_data();
                const std::size_t bit_base = validity.buffer_offset();
                const auto is_valid = [bits, bit_base](std::size_t row) {
                    const std::size_t bit = bit_base + row;
                    return ((bits[bit >> 3] >> (bit & 7U)) & 1U) != 0U;
                };

                const std::size_t workers =
                    exec != nullptr ? group_barrier_worker_count(*exec, rows) : 0;
                with_physical_values(col, [&, rows](const auto* const in) {
                    // `rows` and the predicate by value: by reference an Int64
                    // store to `dst` may alias them, and they were reloaded
                    // every row (+10%).
                    const auto valid = is_valid;
                    if (workers >= 2) {
                        const std::size_t lead =
                            fill_carry_ranges(in, dst, rows, valid, workers, /*forward=*/true);
                        if (lead > 0) {
                            out_validity.emplace(rows, true);
                            for (std::size_t row = 0; row < lead; ++row) {
                                out_validity->set(row, false);
                            }
                        }
                        return;
                    }
                    // Leading nulls have no value to carry; they stay null.
                    std::size_t i = 0;
                    while (i < rows && !valid(i)) {
                        dst[i] = T{};
                        ++i;
                    }
                    if (i > 0) {
                        out_validity.emplace(rows, true);
                        for (std::size_t row = 0; row < i; ++row) {
                            out_validity->set(row, false);
                        }
                    }
                    if (i < rows) {
                        T carry = in[i];
                        for (; i < rows; ++i) {
                            carry = fill_pick(valid(i), T{in[i]}, carry);
                            dst[i] = carry;
                        }
                    }
                });
            } else {
                // carry: last seen valid value (safe for string_view: points into source col).
                T carry{};
                bool have_carry = false;

                for (std::size_t i = 0; i < rows; ++i) {
                    if (validity[i]) {
                        out.push(col[i]);
                        carry = col[i];
                        have_carry = true;
                    } else if (have_carry) {
                        out.push(carry);
                    } else {
                        // Leading null — no value to carry; stays null.
                        out.push(T{});
                        if (!out_validity) {
                            out_validity.emplace(rows, true);
                        }
                        out_validity->set(i, false);
                    }
                }
            }
            return FillResult{std::move(result), std::move(out_validity)};
        },
        *entry->column);
}

// fill_backward(col): NOCB — carry the next valid (non-null) value backward.
// Unfillable trailing nulls (no subsequent valid value) remain null.
auto eval_fill_backward(const ir::CallExpr& call, const Table& input, const ExecutionContext* exec)
    -> std::expected<FillResult, std::string> {
    if (call.args.size() != 1) {
        return std::unexpected("fill_backward: expected 1 argument (col)");
    }
    const auto* col_ref = ir::as_column_ref(*call.args[0]);
    if (!col_ref) {
        return std::unexpected("fill_backward: argument must be a column name");
    }
    const auto* entry = input.find_entry(col_ref->name);
    if (!entry) {
        return std::unexpected("fill_backward: unknown column '" + col_ref->name + "'");
    }

    // If there's no validity bitmap, no nulls exist — return the column unchanged.
    if (!entry->validity.has_value()) {
        return FillResult{.column = *entry->column, .validity = std::nullopt};
    }

    std::size_t rows = input.rows();
    const auto& validity = *entry->validity;

    return std::visit(
        [&](const auto& col) -> std::expected<FillResult, std::string> {
            using ColT = std::decay_t<decltype(col)>;
            using T = ColT::value_type;

            std::optional<ValidityBitmap> out_validity;

            if constexpr (is_dense_column_v<ColT>) {
                // One right-to-left pass straight into the output, with the
                // storage resolved once; see eval_fill_forward.
                ColT result;
                result.set_meta(col.meta());
                ColumnAppender<ColT> out(result, rows);
                T* const dst = out.data();
                const std::uint8_t* const bits = validity.buffer_data();
                const std::size_t bit_base = validity.buffer_offset();
                const auto is_valid = [bits, bit_base](std::size_t row) {
                    const std::size_t bit = bit_base + row;
                    return ((bits[bit >> 3] >> (bit & 7U)) & 1U) != 0U;
                };

                const std::size_t workers =
                    exec != nullptr ? group_barrier_worker_count(*exec, rows) : 0;
                with_physical_values(col, [&, rows](const auto* const in) {
                    // `rows` and the predicate by value: by reference an Int64
                    // store to `dst` may alias them, and they were reloaded
                    // every row (+10%).
                    const auto valid = is_valid;
                    if (workers >= 2) {
                        const std::size_t trail =
                            fill_carry_ranges(in, dst, rows, valid, workers, /*forward=*/false);
                        if (trail < rows) {
                            out_validity.emplace(rows, true);
                            for (std::size_t row = trail; row < rows; ++row) {
                                out_validity->set(row, false);
                            }
                        }
                        return;
                    }
                    // Trailing nulls have no following value; they stay null.
                    std::size_t end = rows;
                    while (end > 0 && !valid(end - 1)) {
                        dst[--end] = T{};
                    }
                    if (end < rows) {
                        out_validity.emplace(rows, true);
                        for (std::size_t row = end; row < rows; ++row) {
                            out_validity->set(row, false);
                        }
                    }
                    if (end > 0) {
                        T next = in[end - 1];
                        for (std::size_t i = end; i-- > 0;) {
                            next = fill_pick(valid(i), T{in[i]}, next);
                            dst[i] = next;
                        }
                    }
                });
                return FillResult{std::move(result), std::move(out_validity)};
            } else {
                // Scan right-to-left to compute (value, valid) for each row,
                // storing in plain vectors so we can then push_back into ColT.
                std::vector<T> vals(rows);

                bool have_val = false;
                T next_val{};
                for (std::size_t ri = 0; ri < rows; ++ri) {
                    const std::size_t i = rows - 1 - ri;
                    if (validity[i]) {
                        vals[i] = col[i];
                        next_val = col[i];
                        have_val = true;
                    } else if (have_val) {
                        vals[i] = next_val;
                    } else {
                        // Trailing null — no following value; stays null.
                        vals[i] = T{};
                        if (!out_validity) {
                            out_validity.emplace(rows, true);
                        }
                        out_validity->set(i, false);
                    }
                }
                // Build the output column, resolving its storage once.
                ColT result;
                result.set_meta(col.meta());
                ColumnAppender<ColT> out(result, rows);
                for (std::size_t i = 0; i < rows; ++i) {
                    out.push(vals[i]);
                }
                return FillResult{std::move(result), std::move(out_validity)};
            }
        },
        *entry->column);
}

auto eval_float_clean(const ir::CallExpr& call, const Table& input, FloatCleanMode mode)
    -> std::expected<FillResult, std::string> {
    const std::string_view fname =
        mode == FloatCleanMode::NullIfNan ? "null_if_nan" : "null_if_not_finite";
    if (call.args.size() != 1) {
        return std::unexpected(std::string(fname) + ": expected 1 argument (col)");
    }
    const auto* col_ref = ir::as_column_ref(*call.args[0]);
    if (!col_ref) {
        return std::unexpected(std::string(fname) + ": argument must be a column name");
    }
    const auto* entry = input.find_entry(col_ref->name);
    if (!entry) {
        return std::unexpected(std::string(fname) + ": unknown column '" + col_ref->name + "'");
    }
    const auto* src = std::get_if<Column<double>>(entry->column.get());
    if (src == nullptr) {
        return std::unexpected(std::string(fname) + ": column must be Float64");
    }

    Column<double> result = *src;
    std::optional<ValidityBitmap> validity;
    if (entry->validity.has_value()) {
        validity = *entry->validity;
    }

    bool changed = false;
    for (std::size_t i = 0; i < result.size(); ++i) {
        const bool is_valid = !validity.has_value() || (*validity)[i];
        if (!is_valid) {
            continue;
        }
        const double value = result[i];
        const bool should_null =
            mode == FloatCleanMode::NullIfNan ? std::isnan(value) : !std::isfinite(value);
        if (!should_null) {
            continue;
        }
        if (!validity.has_value()) {
            validity.emplace(result.size(), true);
        }
        validity->set(i, false);
        changed = true;
    }

    if (!changed && !entry->validity.has_value()) {
        validity.reset();
    }
    return FillResult{.column = ColumnValue{std::move(result)}, .validity = std::move(validity)};
}

// ─── Vectorized RNG ───────────────────────────────────────────────────────────

namespace {
constexpr auto rng_func_returns_int(std::string_view name) -> bool {
    return name == "rand_bernoulli" || name == "rand_poisson" || name == "rand_int";
}
}  // namespace

// get_rng() is defined in rng.hpp (returns thread-local Xoshiro256pp).

namespace {

// Extract a numeric parameter from a CallExpr argument at `pos`.
// Returns the value as double; the caller is responsible for range validation.
auto extract_rng_param(const ir::CallExpr& call, std::size_t pos, std::string_view func_name)
    -> std::expected<double, std::string> {
    if (pos >= call.args.size()) {
        return std::unexpected(std::string(func_name) + ": missing argument at position " +
                               std::to_string(pos));
    }
    const auto* lit = std::get_if<ir::Literal>(&call.args[pos]->node);
    if (!lit) {
        return std::unexpected(std::string(func_name) + ": argument " + std::to_string(pos) +
                               " must be a numeric literal");
    }
    return std::visit(
        [&](const auto& v) -> std::expected<double, std::string> {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, std::int64_t>) {
                return static_cast<double>(v);
            } else if constexpr (std::is_same_v<T, double>) {
                return v;
            } else {
                return std::unexpected(std::string(func_name) + ": argument " +
                                       std::to_string(pos) + " must be numeric");
            }
        },
        lit->value);
}

}  // namespace

// Generate a full column of `rows` independent draws from the named distribution.
//
//   rand_uniform(low, high)          – Uniform[low, high)            → Float
//   rand_normal(mean, stddev)        – Normal(mean, stddev²)          → Float
//   rand_student_t(df)               – Student-t(df)                  → Float
//   rand_gamma(shape, scale)         – Gamma(shape, scale)            → Float
//   rand_exponential(lambda)         – Exponential(1/lambda)          → Float
//   rand_bernoulli(p)                – Bernoulli(p)  → 0 or 1         → Int
//   rand_poisson(lambda)             – Poisson(lambda)                → Int
//   rand_int(lo, hi)                 – Uniform integer [lo, hi]       → Int
//
auto apply_rng_func(const ir::CallExpr& call, std::size_t rows)
    -> std::expected<ColumnValue, std::string> {
    auto& rng = get_rng();
    const auto& name = call.callee;

    if (name == "rand_uniform") {
        if (call.args.size() != 2) {
            return std::unexpected("rand_uniform: expected 2 arguments (low, high)");
        }
        auto low = extract_rng_param(call, 0, name);
        if (!low)
            return std::unexpected(low.error());
        auto high = extract_rng_param(call, 1, name);
        if (!high)
            return std::unexpected(high.error());
        if (*low >= *high) {
            return std::unexpected("rand_uniform: low must be less than high");
        }
        // x4 fill over independent xoshiro streams.
        Column<double> col;
        col.resize(rows);
        fill_uniform(col.data(), rows, *low, *high);
        return col;
    }

    if (name == "rand_normal") {
        if (call.args.size() != 2) {
            return std::unexpected("rand_normal: expected 2 arguments (mean, stddev)");
        }
        auto mean = extract_rng_param(call, 0, name);
        if (!mean)
            return std::unexpected(mean.error());
        auto stddev = extract_rng_param(call, 1, name);
        if (!stddev)
            return std::unexpected(stddev.error());
        if (*stddev <= 0.0) {
            return std::unexpected("rand_normal: stddev must be positive");
        }
        // Generate all normals into the column buffer via the portable x4 path.
        Column<double> col;
        col.resize(rows);
        fill_normal(col.data(), rows, *mean, *stddev);
        return col;
    }

    if (name == "rand_student_t") {
        if (call.args.size() != 1) {
            return std::unexpected("rand_student_t: expected 1 argument (degrees_of_freedom)");
        }
        auto df = extract_rng_param(call, 0, name);
        if (!df)
            return std::unexpected(df.error());
        if (*df <= 0.0) {
            return std::unexpected("rand_student_t: degrees_of_freedom must be positive");
        }
        std::student_t_distribution<double> dist(*df);
        Column<double> col;
        col.reserve(rows);
        for (std::size_t i = 0; i < rows; ++i)
            col.push_back(dist(rng));
        return col;
    }

    if (name == "rand_gamma") {
        if (call.args.size() != 2) {
            return std::unexpected("rand_gamma: expected 2 arguments (shape, scale)");
        }
        auto shape = extract_rng_param(call, 0, name);
        if (!shape)
            return std::unexpected(shape.error());
        auto scale = extract_rng_param(call, 1, name);
        if (!scale)
            return std::unexpected(scale.error());
        if (*shape <= 0.0) {
            return std::unexpected("rand_gamma: shape must be positive");
        }
        if (*scale <= 0.0) {
            return std::unexpected("rand_gamma: scale must be positive");
        }
        std::gamma_distribution<double> dist(*shape, *scale);
        Column<double> col;
        col.reserve(rows);
        for (std::size_t i = 0; i < rows; ++i)
            col.push_back(dist(rng));
        return col;
    }

    if (name == "rand_exponential") {
        if (call.args.size() != 1) {
            return std::unexpected("rand_exponential: expected 1 argument (lambda)");
        }
        auto lambda = extract_rng_param(call, 0, name);
        if (!lambda)
            return std::unexpected(lambda.error());
        if (*lambda <= 0.0) {
            return std::unexpected("rand_exponential: lambda must be positive");
        }
        // Direct inverse-CDF via the x4 engine.
        Column<double> col;
        col.resize(rows);
        fill_exponential(col.data(), rows, *lambda);
        return col;
    }

    if (name == "rand_bernoulli") {
        if (call.args.size() != 1) {
            return std::unexpected("rand_bernoulli: expected 1 argument (p)");
        }
        auto p = extract_rng_param(call, 0, name);
        if (!p)
            return std::unexpected(p.error());
        if (*p < 0.0 || *p > 1.0) {
            return std::unexpected("rand_bernoulli: p must be in [0, 1]");
        }
        Column<std::int64_t> col;
        col.resize(rows);
        fill_bernoulli(col.data(), rows, *p);
        return col;
    }

    if (name == "rand_poisson") {
        if (call.args.size() != 1) {
            return std::unexpected("rand_poisson: expected 1 argument (lambda)");
        }
        auto lambda = extract_rng_param(call, 0, name);
        if (!lambda)
            return std::unexpected(lambda.error());
        if (*lambda <= 0.0) {
            return std::unexpected("rand_poisson: lambda must be positive");
        }
        std::poisson_distribution<std::int64_t> dist(static_cast<double>(*lambda));
        Column<std::int64_t> col;
        col.reserve(rows);
        for (std::size_t i = 0; i < rows; ++i)
            col.push_back(dist(rng));
        return col;
    }

    if (name == "rand_int") {
        if (call.args.size() != 2) {
            return std::unexpected("rand_int: expected 2 arguments (lo, hi)");
        }
        auto lo_d = extract_rng_param(call, 0, name);
        if (!lo_d)
            return std::unexpected(lo_d.error());
        auto hi_d = extract_rng_param(call, 1, name);
        if (!hi_d)
            return std::unexpected(hi_d.error());
        auto lo = static_cast<std::int64_t>(*lo_d);
        auto hi = static_cast<std::int64_t>(*hi_d);
        if (lo > hi) {
            return std::unexpected("rand_int: lo must be <= hi");
        }
        // span as uint64: hi - lo + 1. When lo == INT64_MIN and hi == INT64_MAX,
        // this wraps to 0 (the full 2^64 range). Handle that edge case separately.
        const auto span = static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo) + 1;
        Column<std::int64_t> col;
        col.resize(rows);
        if (span == 0) {
            // Full int64 range: every 64-bit word is a valid sample.
            auto& rng4 = get_rng_x4();
            std::size_t i = 0;
            while (i + 4 <= rows) {
                const auto bits = rng4();
                col[i] = static_cast<std::int64_t>(bits[0]);
                col[i + 1] = static_cast<std::int64_t>(bits[1]);
                col[i + 2] = static_cast<std::int64_t>(bits[2]);
                col[i + 3] = static_cast<std::int64_t>(bits[3]);
                i += 4;
            }
            if (i < rows) {
                const auto bits = rng4();
                for (std::size_t lane = 0; i < rows; ++lane, ++i)
                    col[i] = static_cast<std::int64_t>(bits[lane]);
            }
        } else {
            fill_int(col.data(), rows, lo, span);
        }
        return col;
    }

    return std::unexpected("unknown rng function: " + name);
}

// ─── rep ─────────────────────────────────────────────────────────────────────
//
// rep(x, times=1, each=1, length_out=-1)
//
//   x          – scalar literal (Int, Float, Bool, String) or column reference.
//   times      – repeat the whole sequence this many times (default 1).
//   each       – repeat each element this many times before advancing (default 1).
//   length_out – desired output length; default is the current table row count.
//                Shorter sequences are cycled; longer ones are truncated.
//
// Mirrors R's rep() semantics within the columnar context.

auto apply_rep_func(const ir::CallExpr& call, const Table& input, std::size_t rows)
    -> std::expected<ColumnValue, std::string> {
    if (call.args.empty()) {
        return std::unexpected("rep: expected one positional argument (x or [array])");
    }

    // ── detect array-literal form (lowered by lower_expr_to_ir) ────────────
    // When `rep([e0,e1,...])` is lowered, each element becomes a positional arg
    // and a sentinel named arg `__array_len = N` is added. In that form all
    // positional args are the elements to cycle over (not a single scalar x).
    std::int64_t array_len_sentinel = 0;
    for (const auto& narg : call.named_args) {
        if (narg.name == "__array_len") {
            const auto* lit = std::get_if<ir::Literal>(&narg.value->node);
            if (lit != nullptr) {
                if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                    array_len_sentinel = *iv;
                }
            }
        }
    }

    // ── parse named args ────────────────────────────────────────────────────
    std::int64_t times = 1;
    std::int64_t each = 1;
    auto length_out = static_cast<std::int64_t>(rows);  // default = table rows

    for (const auto& narg : call.named_args) {
        if (narg.name == "__array_len") {
            continue;  // already consumed above
        }
        const auto* lit = std::get_if<ir::Literal>(&narg.value->node);
        const auto as_int = [&] -> std::expected<std::int64_t, std::string> {
            if (lit == nullptr) {
                return std::unexpected("rep: named argument '" + narg.name + "' must be a literal");
            }
            if (const auto* i = std::get_if<std::int64_t>(&lit->value)) {
                return *i;
            }
            if (const auto* d = std::get_if<double>(&lit->value)) {
                return static_cast<std::int64_t>(*d);
            }
            return std::unexpected("rep: named argument '" + narg.name + "' must be an integer");
        };
        if (narg.name == "times") {
            auto v = as_int();
            if (!v)
                return std::unexpected(v.error());
            times = *v;
            if (times <= 0)
                return std::unexpected("rep: times must be positive");
        } else if (narg.name == "each") {
            auto v = as_int();
            if (!v)
                return std::unexpected(v.error());
            each = *v;
            if (each <= 0)
                return std::unexpected("rep: each must be positive");
        } else if (narg.name == "length_out") {
            auto v = as_int();
            if (!v)
                return std::unexpected(v.error());
            length_out = *v;
            if (length_out < 0)
                return std::unexpected("rep: length_out must be non-negative");
        } else {
            return std::unexpected("rep: unknown named argument '" + narg.name + "'");
        }
    }

    const auto out_len = static_cast<std::size_t>(length_out);
    const auto n_times = static_cast<std::size_t>(times);
    const auto n_each = static_cast<std::size_t>(each);

    // ── scalar literal x ────────────────────────────────────────────────────
    if (array_len_sentinel == 0) {
        if (const auto* lit = std::get_if<ir::Literal>(&call.args[0]->node)) {
            if (std::holds_alternative<NullScalar>(lit->value)) {
                return std::unexpected("rep: a NULL has no value to repeat");
            }
            return std::visit(
                [&](const auto& v) -> ColumnValue {
                    using T = std::decay_t<decltype(v)>;
                    if constexpr (std::is_same_v<T, bool>) {
                        Column<bool> col;
                        col.reserve(out_len);
                        for (std::size_t i = 0; i < out_len; ++i)
                            col.push_back(v);
                        return col;
                    } else if constexpr (std::is_same_v<T, std::int64_t>) {
                        Column<std::int64_t> col;
                        col.reserve(out_len);
                        for (std::size_t i = 0; i < out_len; ++i)
                            col.push_back(v);
                        return col;
                    } else if constexpr (std::is_same_v<T, double>) {
                        Column<double> col;
                        col.reserve(out_len);
                        for (std::size_t i = 0; i < out_len; ++i)
                            col.push_back(v);
                        return col;
                    } else if constexpr (std::is_same_v<T, std::string>) {
                        Column<std::string> col;
                        col.reserve(out_len);
                        for (std::size_t i = 0; i < out_len; ++i)
                            col.push_back(std::string_view{v});
                        return col;
                    } else if constexpr (std::is_same_v<T, Date>) {
                        Column<Date> col;
                        col.reserve(out_len);
                        for (std::size_t i = 0; i < out_len; ++i)
                            col.push_back(v);
                        return col;
                    } else if constexpr (std::is_same_v<T, DecimalValue>) {
                        Column<Decimal> col = make_decimal_column(v.type);
                        col.resize(out_len, Decimal{v.units});
                        return col;
                    } else if constexpr (std::is_same_v<T, NullScalar> ||
                                         std::is_same_v<T, ir::ValueListPtr>) {
                        return Column<std::int64_t>{};  // rejected above
                    } else {
                        static_assert(std::is_same_v<T, Timestamp>);
                        Column<Timestamp> col;
                        col.reserve(out_len);
                        for (std::size_t i = 0; i < out_len; ++i)
                            col.push_back(v);
                        return col;
                    }
                },
                lit->value);
        }
    }  // end: array_len_sentinel == 0 guard around scalar arm

    // ── array-literal form: rep([e0,e1,...]) cycles the elements ────────────
    if (array_len_sentinel > 0) {
        // All positional args are literal elements of the array pattern.
        const auto arr_len = static_cast<std::size_t>(array_len_sentinel);
        if (call.args.size() != arr_len) {
            return std::unexpected("rep: internal error: arg count mismatch for array form");
        }
        if (arr_len == 0) {
            return std::unexpected("rep: array literal must not be empty");
        }
        const auto* first_lit = std::get_if<ir::Literal>(&call.args[0]->node);
        if (first_lit == nullptr) {
            return std::unexpected("rep: array literal elements must be literals");
        }
        // Build the output column cycling over the elements. The `each` and
        // `times` named args apply to the array as a whole pattern (R semantics:
        // each repeats each element before the next, times repeats the whole
        // pattern, length_out trims/pads).
        std::size_t pattern_len = arr_len * n_each * n_times;
        return std::visit(
            [&](const auto& proto) -> std::expected<ColumnValue, std::string> {
                using T = std::decay_t<decltype(proto)>;
                if constexpr (std::is_same_v<T, std::int64_t> || std::is_same_v<T, double> ||
                              std::is_same_v<T, bool> || std::is_same_v<T, std::string> ||
                              std::is_same_v<T, Date> || std::is_same_v<T, Timestamp>) {
                    using ColT = Column<T>;
                    // Collect all elements.
                    ColT elements;
                    elements.reserve(arr_len);
                    for (std::size_t j = 0; j < arr_len; ++j) {
                        const auto* lit = std::get_if<ir::Literal>(&call.args[j]->node);
                        if (lit == nullptr) {
                            return std::unexpected("rep: array element " + std::to_string(j) +
                                                   " is not a literal");
                        }
                        const auto* v = std::get_if<T>(&lit->value);
                        if (v == nullptr) {
                            return std::unexpected("rep: array literal has mixed element types");
                        }
                        if constexpr (std::is_same_v<T, std::string>) {
                            elements.push_back(std::string_view{*v});
                        } else {
                            elements.push_back(*v);
                        }
                    }
                    // Fill output by cycling the elements.
                    ColT result;
                    result.reserve(out_len);
                    for (std::size_t i = 0; i < out_len; ++i) {
                        const std::size_t pos_in_pattern = pattern_len > 0 ? (i % pattern_len) : 0;
                        const std::size_t pos_in_each_seq = pos_in_pattern % (arr_len * n_each);
                        const std::size_t src_idx = pos_in_each_seq / n_each;
                        if constexpr (std::is_same_v<T, std::string>) {
                            result.push_back(std::string_view{elements[src_idx]});
                        } else {
                            result.push_back(elements[src_idx]);
                        }
                    }
                    return ColumnValue{std::move(result)};
                } else {
                    return std::unexpected("rep: unsupported array element type");
                }
            },
            first_lit->value);
    }

    // ── column reference x ───────────────────────────────────────────────────
    if (const auto* col_ref = ir::as_column_ref(*call.args[0])) {
        const auto* src_col = input.find(col_ref->name);
        if (src_col == nullptr) {
            return std::unexpected("rep: unknown column '" + col_ref->name + "'");
        }
        return std::visit(
            [&](const auto& col) -> ColumnValue {
                using ColT = std::decay_t<decltype(col)>;
                const std::size_t src_len = col.size();
                if (src_len == 0) {
                    return ColT{};
                }
                // pattern_len = src_len * each * times (the logical full sequence)
                const std::size_t pattern_len = src_len * n_each * n_times;
                ColT result;
                result.set_meta(col.meta());
                result.reserve(out_len);
                for (std::size_t i = 0; i < out_len; ++i) {
                    // Position within the repeating pattern (cycled via %)
                    const std::size_t pos_in_pattern = pattern_len > 0 ? (i % pattern_len) : 0;
                    // Within one "times" cycle: position in (each-repeated sequence)
                    const std::size_t pos_in_each_seq = pos_in_pattern % (src_len * n_each);
                    // Index into original column
                    const std::size_t src_idx = pos_in_each_seq / n_each;
                    result.push_back(col[src_idx]);
                }
                return result;
            },
            *src_col);
    }

    return std::unexpected("rep: first argument must be a scalar literal or column reference");
}

// seq(from=0, by=1) — an arithmetic ramp over the frame's rows.
//
//   seq()          – 0, 1, 2, ...
//   seq(10)        – 10, 11, 12, ...
//   seq(10, 5)     – 10, 15, 20, ...
//   seq(0.0, 0.5)  – 0.0, 0.5, 1.0, ...
//
// `from` and `by` are positional, not named: `infer` receives only positional
// argument types (see infer_expr_type), so a named `from=0.0` would type the
// column Int and then be filled with Doubles. Named args are refused rather
// than ignored, so that mismatch cannot be written.
//
// There is no `length_out`. The output is always the frame's row count, which
// is the only length `rep`'s `length_out` accepts either — evaluate_field's
// generator guard rejects a generated length that differs from the frame.
auto apply_seq_func(const ir::CallExpr& call, std::size_t rows)
    -> std::expected<ColumnValue, std::string> {
    if (call.args.size() > 2) {
        return std::unexpected("seq: expected at most 2 arguments (from, by)");
    }
    if (!call.named_args.empty()) {
        return std::unexpected("seq: unknown named argument '" + call.named_args.front().name +
                               "'; from and by are positional — seq(from, by)");
    }

    // Whether either literal was written as a Float decides the column type:
    // Int only when both are Int, which is what `infer` concludes from these
    // same two literals.
    std::int64_t from_i = 0;
    std::int64_t by_i = 1;
    double from_d = 0.0;
    double by_d = 1.0;
    bool is_double = false;
    std::string err;

    const auto read = [&](std::size_t pos, std::int64_t& out_i, double& out_d) {
        if (pos >= call.args.size() || !err.empty()) {
            return;
        }
        const auto* lit = std::get_if<ir::Literal>(&call.args[pos]->node);
        if (lit == nullptr) {
            err = "seq: argument " + std::to_string(pos + 1) + " must be a numeric literal";
            return;
        }
        if (const auto* i = std::get_if<std::int64_t>(&lit->value)) {
            out_i = *i;
            out_d = static_cast<double>(*i);
            return;
        }
        if (const auto* d = std::get_if<double>(&lit->value)) {
            out_d = *d;
            out_i = static_cast<std::int64_t>(*d);
            is_double = true;
            return;
        }
        err = "seq: argument " + std::to_string(pos + 1) + " must be numeric";
    };
    read(0, from_i, from_d);
    read(1, by_i, by_d);
    if (!err.empty()) {
        return std::unexpected(err);
    }

    // Row i is computed from i rather than accumulated: a running `+= by` would
    // drift on the Float path.
    if (is_double) {
        Column<double> col;
        col.reserve(rows);
        for (std::size_t i = 0; i < rows; ++i) {
            col.push_back(from_d + (by_d * static_cast<double>(i)));
        }
        return col;
    }
    Column<std::int64_t> col;
    col.reserve(rows);
    for (std::size_t i = 0; i < rows; ++i) {
        col.push_back(from_i + (by_i * static_cast<std::int64_t>(i)));
    }
    return col;
}

}  // namespace ibex::runtime
