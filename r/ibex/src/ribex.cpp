// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#define R_NO_REMAP

// The R bindings. Every evaluation runs on `repl::ReplSession` -- the same
// evaluator as the `ibex` REPL and `ibex_eval` -- so a script that runs there
// runs here: imports, functions, scalar bindings, resources. This file only
// converts between R values and Ibex tables/scalars and exports results as
// Arrow C data.

#include <ibex/core/time_zone.hpp>
#include <ibex/interop/arrow_c_data.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/repl/repl.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/lazy_table.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <climits>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <expected>
#include <fstream>
#include <limits>
#include <memory>
#include <optional>
#include <R_ext/Arith.h>
#include <R_ext/Error.h>
#include <R_ext/Print.h>
#include <Rinternals.h>
#include <robin_hood.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace {

auto make_error(std::string_view stage, const std::string& message) -> std::string {
    return "ibex " + std::string(stage) + ": " + message;
}

/// One R `ibex_session`. The extern registry outlives the session that holds a
/// reference to it, hence the declaration order. `generation` changes on every
/// reset, so the dplyr backend can tell a reset session from the one it bound
/// its tables in.
struct RSession {
    ibex::runtime::ExternRegistry registry;
    std::vector<std::string> plugin_paths;
    std::unique_ptr<ibex::repl::ReplSession> repl;
    std::uint64_t generation = 0;
};

std::atomic<std::uint64_t> next_session_generation{1};

auto make_repl_config(const std::vector<std::string>& plugin_paths) -> ibex::repl::ReplConfig {
    ibex::repl::ReplConfig config;
    config.plugin_search_paths = plugin_paths;  // also where `import` finds its stubs
    config.persistent_history = false;
    return config;
}

auto make_session(std::vector<std::string> plugin_paths) -> std::unique_ptr<RSession> {
    auto session = std::make_unique<RSession>();
    session->plugin_paths = std::move(plugin_paths);
    session->repl = std::make_unique<ibex::repl::ReplSession>(
        make_repl_config(session->plugin_paths), session->registry);
    session->generation = next_session_generation.fetch_add(1, std::memory_order_relaxed);
    return session;
}

/// What one evaluation hands back to R: the last value it produced, which is a
/// table, a scalar, or nothing.
struct Evaluated {
    std::shared_ptr<const ibex::runtime::Table> table;
    std::optional<ibex::runtime::ScalarValue> scalar;
};

/// The values one call passes besides its tables, by the name the query gives
/// them: length-one ones, and whole vectors.
struct CapturedValues {
    ibex::runtime::ScalarRegistry scalars;
    ibex::repl::SeriesRegistry series;
};

/// Runs `source` in `session` with this call's own tables and scalars. What
/// the script prints reaches the R console; the result is the last value it
/// produced.
auto run_in_session(RSession& session, const std::string& source,
                    ibex::runtime::TableRegistry tables, CapturedValues captured)
    -> std::expected<Evaluated, std::string> {
    ibex::repl::ReplSession::ExecuteOptions options;
    options.tables = std::move(tables);
    options.scalars = std::move(captured.scalars);
    options.series = std::move(captured.series);
    options.render = false;
    auto result = session.repl->execute(source, std::move(options));
    if (!result.output.empty()) {
        Rprintf("%s", result.output.c_str());
    }
    if (!result.ok) {
        return std::unexpected(make_error("error", result.error));
    }
    Evaluated evaluated;
    if (result.table.has_value()) {
        evaluated.table = std::make_shared<const ibex::runtime::Table>(std::move(*result.table));
    } else if (result.scalar.has_value()) {
        evaluated.scalar = std::move(result.scalar);
    }
    return evaluated;
}

auto read_text_file(const std::string& path) -> std::expected<std::string, std::string> {
    std::ifstream in(path);
    if (!in.is_open()) {
        return std::unexpected(make_error("file error", "failed to open Ibex file '" + path + "'"));
    }

    std::ostringstream buffer;
    buffer << in.rdbuf();
    if (!in.good() && !in.eof()) {
        return std::unexpected(make_error("file error", "failed to read Ibex file '" + path + "'"));
    }
    return buffer.str();
}

auto parse_plugin_paths(SEXP plugin_paths_sexp)
    -> std::expected<std::vector<std::string>, std::string> {
    std::vector<std::string> paths;
    if (plugin_paths_sexp == R_NilValue) {
        return paths;
    }
    if (TYPEOF(plugin_paths_sexp) != STRSXP) {
        return std::unexpected("'plugin_paths' must be a character vector");
    }

    const auto n = Rf_length(plugin_paths_sexp);
    paths.reserve(static_cast<std::size_t>(n));
    for (R_xlen_t i = 0; i < n; ++i) {
        SEXP elt = STRING_ELT(plugin_paths_sexp, i);
        if (elt == NA_STRING) {
            return std::unexpected("'plugin_paths' must not contain NA");
        }
        paths.emplace_back(CHAR(elt));
    }
    return paths;
}

auto named_list_name(SEXP names, R_xlen_t i, const char* what)
    -> std::expected<std::string, std::string> {
    if (names == R_NilValue || TYPEOF(names) != STRSXP || i >= Rf_length(names)) {
        return std::unexpected(std::string(what) + " must be a named list");
    }
    SEXP name = STRING_ELT(names, i);
    if (name == NA_STRING || std::string_view(CHAR(name)).empty()) {
        return std::unexpected(std::string(what) + " must not contain empty or NA names");
    }
    return std::string(CHAR(name));
}

auto parse_date_days(double days, const std::string& context)
    -> std::expected<ibex::Date, std::string> {
    if (ISNA(days)) {
        return std::unexpected(context + " must not be NA");
    }
    if (ISNAN(days) || !std::isfinite(days)) {
        return std::unexpected(context + " must be finite");
    }
    if (days < static_cast<double>(std::numeric_limits<std::int32_t>::min()) ||
        days > static_cast<double>(std::numeric_limits<std::int32_t>::max())) {
        return std::unexpected(context + " is out of range for Ibex Date");
    }
    return ibex::Date{static_cast<std::int32_t>(std::llround(days))};
}

constexpr std::int64_t kNanosPerSecond = 1'000'000'000;

auto parse_timestamp_seconds(double seconds, const std::string& context)
    -> std::expected<ibex::Timestamp, std::string> {
    if (ISNA(seconds)) {
        return std::unexpected(context + " must not be NA");
    }
    if (ISNAN(seconds) || !std::isfinite(seconds)) {
        return std::unexpected(context + " must be finite");
    }
    const long double nanos = static_cast<long double>(seconds) * 1000000000.0L;
    if (nanos < static_cast<long double>(std::numeric_limits<std::int64_t>::min()) ||
        nanos > static_cast<long double>(std::numeric_limits<std::int64_t>::max())) {
        return std::unexpected(context + " is out of range for Ibex Timestamp");
    }
    // The whole seconds go apart: a `long double` is only a double on some
    // platforms, which does not hold the nanoseconds of a present-day time.
    const double whole = std::trunc(seconds);
    return ibex::Timestamp{(static_cast<std::int64_t>(whole) * kNanosPerSecond) +
                           std::llround((seconds - whole) * 1e9)};
}

auto build_scalar_from_r(SEXP value, const std::string& name)
    -> std::expected<ibex::runtime::ScalarValue, std::string> {
    if (value == R_NilValue || Rf_length(value) != 1) {
        return std::unexpected("scalar '" + name + "' must be a length-1 R value");
    }

    if (Rf_inherits(value, "POSIXct")) {
        if (TYPEOF(value) != REALSXP) {
            return std::unexpected("scalar '" + name + "' POSIXct value must be numeric");
        }
        if (ISNA(REAL(value)[0])) {
            return ibex::runtime::ScalarValue{ibex::NullScalar{ibex::ScalarKind::Timestamp}};
        }
        auto ts = parse_timestamp_seconds(REAL(value)[0], "scalar '" + name + "'");
        if (!ts.has_value()) {
            return std::unexpected(ts.error());
        }
        return ibex::runtime::ScalarValue{*ts};
    }

    if (Rf_inherits(value, "Date")) {
        const ibex::runtime::ScalarValue null{ibex::NullScalar{ibex::ScalarKind::Date}};
        double raw = 0.0;
        if (TYPEOF(value) == REALSXP) {
            raw = REAL(value)[0];
            if (ISNA(raw)) {
                return null;
            }
        } else if (TYPEOF(value) == INTSXP) {
            if (INTEGER(value)[0] == NA_INTEGER) {
                return null;
            }
            raw = static_cast<double>(INTEGER(value)[0]);
        } else {
            return std::unexpected("scalar '" + name + "' Date value must be numeric");
        }
        auto date = parse_date_days(raw, "scalar '" + name + "'");
        if (!date.has_value()) {
            return std::unexpected(date.error());
        }
        return ibex::runtime::ScalarValue{*date};
    }

    switch (TYPEOF(value)) {
        case LGLSXP:
            if (LOGICAL(value)[0] == NA_LOGICAL) {
                return ibex::runtime::ScalarValue{ibex::NullScalar{ibex::ScalarKind::Bool}};
            }
            return ibex::runtime::ScalarValue{LOGICAL(value)[0] != 0};
        case INTSXP:
            if (Rf_inherits(value, "factor")) {
                return std::unexpected("scalar '" + name +
                                       "': factor is not supported; convert to character");
            }
            if (INTEGER(value)[0] == NA_INTEGER) {
                return ibex::runtime::ScalarValue{ibex::NullScalar{ibex::ScalarKind::Int}};
            }
            return ibex::runtime::ScalarValue{static_cast<std::int64_t>(INTEGER(value)[0])};
        case REALSXP:
            if (ISNA(REAL(value)[0])) {
                return ibex::runtime::ScalarValue{ibex::NullScalar{ibex::ScalarKind::Double}};
            }
            return ibex::runtime::ScalarValue{REAL(value)[0]};
        case STRSXP:
            if (STRING_ELT(value, 0) == NA_STRING) {
                return ibex::runtime::ScalarValue{ibex::NullScalar{ibex::ScalarKind::String}};
            }
            return ibex::runtime::ScalarValue{std::string(CHAR(STRING_ELT(value, 0)))};
        default:
            return std::unexpected("scalar '" + name + "' has unsupported R type");
    }
}

/// R's NA, told from other NaNs. Asking R costs a call, so only for a NaN.
auto is_na(double value) -> bool {
    return std::isnan(value) && R_IsNA(value) != 0;
}

template <typename T, typename PushFn>
auto build_column_with_validity(R_xlen_t size, PushFn&& push)
    -> std::pair<ibex::runtime::ColumnValue, std::optional<ibex::runtime::ValidityBitmap>> {
    ibex::Column<T> column;
    column.reserve(static_cast<std::size_t>(size));
    bool has_nulls = false;
    ibex::runtime::ValidityBitmap validity;

    auto mark_validity = [&](R_xlen_t i, bool valid) {
        if (!has_nulls && !valid) {
            has_nulls = true;
            validity.assign(static_cast<std::size_t>(size), true);
        }
        if (has_nulls) {
            validity.set(static_cast<std::size_t>(i), valid);
        }
    };

    for (R_xlen_t i = 0; i < size; ++i) {
        auto [value, valid] = push(i);
        column.push_back(std::move(value));
        mark_validity(i, valid);
    }

    return std::pair{ibex::runtime::ColumnValue{std::move(column)},
                     has_nulls ? std::optional<ibex::runtime::ValidityBitmap>(std::move(validity))
                               : std::nullopt};
}

/// How the rows of an R vector are divided over the worker pool.
struct RowRanges {
    std::size_t rows = 0;
    std::size_t count = 1;
    std::size_t grain = 0;

    /// `body(range, begin, end)` for every range. Ranges start at a multiple of
    /// 64 rows, so that two of them never write to one validity word.
    ///
    /// A body may read R strings from a pool thread. That is safe for `CHAR` and
    /// `LENGTH` of the elements of a plain vector, which only read memory, while
    /// this thread waits and so cannot collect. Nothing else in R's API is.
    template <typename Body>
    void run(const Body& body) const {
        const auto one = [&](std::size_t range) {
            body(range, std::min(rows, range * grain), std::min(rows, (range + 1) * grain));
        };
        if (count == 1) {
            one(0);
            return;
        }
        auto batch = ibex::runtime::process_worker_pool().submit(count, one);
        batch.wait();
    }
};

auto split_rows(std::size_t rows) -> RowRanges {
    constexpr std::size_t kMinRows = 32768;
    constexpr std::size_t kAlign = 64;
    std::size_t count = std::min(ibex::runtime::compute_thread_count(), rows / kMinRows);
    if (count > 1) {
        count = std::min(count, ibex::runtime::process_worker_pool().size());
    }
    count = std::max<std::size_t>(count, 1);
    const std::size_t grain = ((rows + count - 1) / count + kAlign - 1) / kAlign * kAlign;
    return {.rows = rows, .count = count, .grain = grain};
}

/// Bind an R character vector as a String column: measure every string, then
/// copy each to its place.
auto build_strings(const std::string& name, SEXP column_sexp, R_xlen_t size)
    -> std::pair<ibex::runtime::ColumnValue, std::optional<ibex::runtime::ValidityBitmap>> {
    const auto rows = static_cast<std::size_t>(size);
    // Asked for here: a deferred vector allocates its strings on this call.
    const SEXP* const values = STRING_PTR_RO(column_sexp);
    const SEXP missing = NA_STRING;
    const RowRanges ranges = split_rows(rows);

    struct Measured {
        std::size_t chars = 0;
        bool has_nulls = false;
    };
    std::vector<Measured> measured(ranges.count);
    ranges.run([&](std::size_t range, std::size_t begin, std::size_t end) {
        Measured found;
        for (std::size_t i = begin; i < end; ++i) {
            if (values[i] == missing) {
                found.has_nulls = true;
            } else {
                found.chars += static_cast<std::size_t>(LENGTH(values[i]));
            }
        }
        measured[range] = found;
    });

    std::vector<std::size_t> starts(ranges.count);
    std::size_t chars = 0;
    bool has_nulls = false;
    for (std::size_t range = 0; range < ranges.count; ++range) {
        starts[range] = chars;
        chars += measured[range].chars;
        has_nulls = has_nulls || measured[range].has_nulls;
    }
    if (chars > std::numeric_limits<std::uint32_t>::max()) {
        throw std::runtime_error("column '" + name +
                                 "' holds more than 4 GiB of text; bind it as a factor instead");
    }

    ibex::Column<std::string> column;
    column.resize_for_gather(rows, chars);
    std::uint32_t* const offsets = column.offsets_data();
    char* const text = column.chars_data();
    ibex::runtime::ValidityBitmap validity;
    if (has_nulls) {
        validity.assign(rows, true);
    }
    offsets[0] = 0;
    ranges.run([&](std::size_t range, std::size_t begin, std::size_t end) {
        std::size_t at = starts[range];
        for (std::size_t i = begin; i < end; ++i) {
            if (values[i] == missing) {
                validity.set(i, false);
            } else {
                const auto length = static_cast<std::size_t>(LENGTH(values[i]));
                std::memcpy(text + at, CHAR(values[i]), length);
                at += length;
            }
            offsets[i + 1] = static_cast<std::uint32_t>(at);
        }
    });
    return std::pair{ibex::runtime::ColumnValue{std::move(column)},
                     has_nulls ? std::optional<ibex::runtime::ValidityBitmap>(std::move(validity))
                               : std::nullopt};
}

/// Bind an R character vector as a Categorical column.
///
/// Every other Ibex frontend already hands string columns over dictionary
/// encoded -- `csv::read` and the Parquet reader both produce Categorical -- so
/// binding R's character vector as a String column made the R path the only
/// one whose group-by, distinct and sort hashed text per row. On 8M rows and
/// 252 distinct symbols that was 100ms against 3ms for the same query over the
/// same values as codes.
///
/// The encoding is cheap here in a way it would not be for an arbitrary string
/// column: R interns strings in a global CHARSXP cache, so equal strings in a
/// character vector are usually the same SEXP, and identity alone decides the
/// code. That makes the common row a pointer hash rather than a string hash
/// plus a string copy.
///
/// "Usually" is not "always" -- the cache is keyed by encoding as well as by
/// text, so the same characters can arrive as two distinct CHARSXPs. Two
/// dictionary entries holding equal text would split one group in two, so a
/// pointer miss falls through to a lookup by text and only a text miss appends
/// to the dictionary. That map is also the index the column needs, so it is
/// handed over rather than built a second time.
///
/// Each range of rows numbers its own strings by pointer. The ranges' strings
/// are then numbered together, in row order, so the dictionary lists them by
/// first appearance however many ranges there were.
auto build_categorical_from_strings(SEXP column_sexp, R_xlen_t size)
    -> std::pair<ibex::runtime::ColumnValue, std::optional<ibex::runtime::ValidityBitmap>> {
    using Categorical = ibex::Column<ibex::Categorical>;
    using code_type = Categorical::code_type;
    // Keyed by the pointer's integer value, not by `const void*`: the pointer
    // specialization hashes by identity, and CHARSXPs are aligned, so every
    // key landed in a handful of buckets. That is not a slow hash, it is a
    // quadratic scan -- 8M lookups against 252 colliding entries took 7.8s,
    // against 25ms once the value is mixed.
    using PointerCodes = robin_hood::unordered_map<std::uintptr_t, code_type>;

    const auto rows = static_cast<std::size_t>(size);
    const SEXP* const values = STRING_PTR_RO(column_sexp);
    const SEXP missing = NA_STRING;
    const RowRanges ranges = split_rows(rows);

    Categorical::codes_storage codes(rows);
    code_type* const out = codes.data();
    std::vector<std::vector<SEXP>> found(ranges.count);
    // Not vector<bool>: ranges write their own element at the same time.
    std::vector<char> range_has_nulls(ranges.count, 0);
    ranges.run([&](std::size_t range, std::size_t begin, std::size_t end) {
        PointerCodes by_pointer;
        std::vector<SEXP> strings;
        SEXP last = nullptr;
        code_type last_code = 0;
        for (std::size_t i = begin; i < end; ++i) {
            const SEXP value = values[i];
            // Neighbouring rows often hold the same string.
            if (value != last) {
                if (value == missing) {
                    range_has_nulls[range] = 1;
                    out[i] = 0;
                    continue;
                }
                const auto [slot, inserted] =
                    by_pointer.try_emplace(reinterpret_cast<std::uintptr_t>(value),
                                           static_cast<code_type>(strings.size() + 1));
                if (inserted) {
                    strings.push_back(value);
                }
                last = value;
                last_code = slot->second;
            }
            out[i] = last_code;
        }
        found[range] = std::move(strings);
    });

    auto dictionary = std::make_shared<std::vector<std::string>>();
    auto by_text = std::make_shared<Categorical::index_map>();
    PointerCodes by_pointer;
    // At least this many are distinct.
    std::size_t distinct = 0;
    for (const auto& strings : found) {
        distinct = std::max(distinct, strings.size());
    }
    dictionary->reserve(distinct);
    by_text->reserve(distinct);
    if (ranges.count > 1) {
        by_pointer.reserve(distinct);
    }
    std::vector<std::vector<code_type>> renumbered(ranges.count);
    for (std::size_t range = 0; range < ranges.count; ++range) {
        renumbered[range].reserve(found[range].size() + 1);
        renumbered[range].push_back(0);
        for (const SEXP value : found[range]) {
            const auto next = static_cast<code_type>(dictionary->size());
            code_type code = next;
            // One range has met each pointer once already.
            const auto known = ranges.count == 1
                                   ? by_pointer.end()
                                   : by_pointer.find(reinterpret_cast<std::uintptr_t>(value));
            if (known != by_pointer.end()) {
                code = known->second;
            } else {
                const std::string_view text(CHAR(value), static_cast<std::size_t>(LENGTH(value)));
                const auto [slot, inserted] = by_text->try_emplace(std::string(text), next);
                code = slot->second;
                if (inserted) {
                    dictionary->emplace_back(text);
                }
                if (ranges.count > 1) {
                    by_pointer.emplace(reinterpret_cast<std::uintptr_t>(value), code);
                }
            }
            renumbered[range].push_back(code);
        }
    }

    const bool has_nulls = std::ranges::find(range_has_nulls, 1) != range_has_nulls.end();
    ibex::runtime::ValidityBitmap validity;
    if (has_nulls) {
        validity.assign(rows, true);
    }
    // Without a branch on the row: missing values in no pattern mispredict it.
    auto* const words = has_nulls ? validity.words_data() : nullptr;
    ranges.run([&](std::size_t range, std::size_t begin, std::size_t end) {
        const code_type* const final_codes = renumbered[range].data();
        for (std::size_t block = begin; block < end; block += 64) {
            const std::size_t stop = std::min(end, block + 64);
            std::uint64_t present = 0;
            for (std::size_t i = block; i < stop; ++i) {
                // Code 0 is a missing value, and what one becomes.
                const code_type local = out[i];
                present |= std::uint64_t{local != 0} << (i - block);
                out[i] = final_codes[static_cast<std::size_t>(local)];
            }
            if (words != nullptr) {
                words[block / 64] = present;
            }
        }
    });

    Categorical column(std::move(dictionary), std::move(by_text), std::move(codes));
    return std::pair{ibex::runtime::ColumnValue{std::move(column)},
                     has_nulls ? std::optional<ibex::runtime::ValidityBitmap>(std::move(validity))
                               : std::nullopt};
}

/// The zone a POSIXct prints in: its `tzone`, or the session's zone when that is
/// absent or empty, which is also how nanoarrow labels one. R answers for the
/// session, because `TZ` can change between calls.
///
/// Returns nullopt for UTC, which is what an unlabelled column means, and for a
/// name the time-zone database lacks. R renders the latter as UTC too, while a
/// label Ibex cannot resolve would make `resample` fail.
auto posixct_zone(SEXP column_sexp) -> std::optional<ibex::ZoneId> {
    SEXP tzone = Rf_getAttrib(column_sexp, Rf_install("tzone"));
    std::string name;
    if (TYPEOF(tzone) == STRSXP && XLENGTH(tzone) > 0 && STRING_ELT(tzone, 0) != NA_STRING) {
        name = CHAR(STRING_ELT(tzone, 0));
    }
    if (name.empty()) {
        SEXP call = PROTECT(Rf_lang1(Rf_install("Sys.timezone")));
        int failed = 0;
        SEXP session = PROTECT(R_tryEvalSilent(call, R_BaseEnv, &failed));
        if (failed == 0 && TYPEOF(session) == STRSXP && XLENGTH(session) == 1 &&
            STRING_ELT(session, 0) != NA_STRING) {
            name = CHAR(STRING_ELT(session, 0));
        }
        UNPROTECT(2);
    }
    if (name.empty() || name == "UTC" || !ibex::is_known_zone(name)) {
        return std::nullopt;
    }
    return ibex::intern_zone(name);
}

auto build_column_from_r_vector(const std::string& name, SEXP column_sexp, bool encode_strings)
    -> std::expected<
        std::pair<ibex::runtime::ColumnValue, std::optional<ibex::runtime::ValidityBitmap>>,
        std::string> {
    const auto size = XLENGTH(column_sexp);
    try {
        if (Rf_inherits(column_sexp, "POSIXct")) {
            if (TYPEOF(column_sexp) != REALSXP) {
                return std::unexpected("column '" + name + "' POSIXct data must be numeric");
            }
            const double* const values = REAL_RO(column_sexp);
            const std::string context = "column '" + name + "'";
            auto built = build_column_with_validity<ibex::Timestamp>(size, [&](R_xlen_t i) {
                const double value = values[i];
                if (is_na(value)) {
                    return std::pair{ibex::Timestamp{}, false};
                }
                // A whole number of seconds needs no rounding.
                constexpr double kWholeLimit = 9.0e9;
                if (value > -kWholeLimit && value < kWholeLimit) {
                    const auto whole = static_cast<std::int64_t>(value);
                    if (static_cast<double>(whole) == value) {
                        return std::pair{ibex::Timestamp{whole * kNanosPerSecond}, true};
                    }
                }
                auto ts = parse_timestamp_seconds(value, context);
                if (!ts.has_value()) {
                    throw std::runtime_error(ts.error());
                }
                return std::pair{*ts, true};
            });
            std::get<ibex::Column<ibex::Timestamp>>(built.first)
                .set_meta(
                    ibex::ColumnMeta{.zone = posixct_zone(column_sexp), .decimal = std::nullopt});
            return built;
        }

        if (Rf_inherits(column_sexp, "Date")) {
            if (TYPEOF(column_sexp) != REALSXP && TYPEOF(column_sexp) != INTSXP) {
                return std::unexpected("column '" + name + "' Date data must be numeric");
            }
            const std::string context = "column '" + name + "'";
            if (TYPEOF(column_sexp) == INTSXP) {
                const int* const values = INTEGER_RO(column_sexp);
                return build_column_with_validity<ibex::Date>(size, [&](R_xlen_t i) {
                    const bool valid = values[i] != NA_INTEGER;
                    return std::pair{valid ? ibex::Date{values[i]} : ibex::Date{}, valid};
                });
            }
            const double* const values = REAL_RO(column_sexp);
            return build_column_with_validity<ibex::Date>(size, [&](R_xlen_t i) {
                const double value = values[i];
                if (is_na(value)) {
                    return std::pair{ibex::Date{}, false};
                }
                // A whole number of days needs no rounding.
                constexpr double kWholeLimit = 2.0e9;
                if (value > -kWholeLimit && value < kWholeLimit) {
                    const auto whole = static_cast<std::int32_t>(value);
                    if (static_cast<double>(whole) == value) {
                        return std::pair{ibex::Date{whole}, true};
                    }
                }
                auto date = parse_date_days(value, context);
                if (!date.has_value()) {
                    throw std::runtime_error(date.error());
                }
                return std::pair{*date, true};
            });
        }

        if (Rf_inherits(column_sexp, "integer64")) {
            // bit64 stores 64-bit integers in the payload of a double vector:
            // the SEXP is a REALSXP and only the class attribute says the bits
            // are an int64. Without this branch the switch below reaches
            // `case REALSXP` and reads each element as the double those bits
            // happen to spell -- so 9007199254740993 arrives as 4.45e-308.
            // Silent, and worst for exactly the values a caller reaches for
            // bit64 to hold.
            if (TYPEOF(column_sexp) != REALSXP) {
                return std::unexpected("column '" + name + "' integer64 data must be numeric");
            }
            const double* const values = REAL_RO(column_sexp);
            return build_column_with_validity<std::int64_t>(size, [&](R_xlen_t i) {
                std::int64_t value = 0;
                std::memcpy(&value, &values[i], sizeof(value));
                // bit64 spells NA as the smallest int64 rather than R's NA
                // real, so ISNA() would not see it.
                if (value == std::numeric_limits<std::int64_t>::min()) {
                    return std::pair{std::int64_t{0}, false};
                }
                return std::pair{value, true};
            });
        }

        if (Rf_inherits(column_sexp, "factor")) {
            if (TYPEOF(column_sexp) != INTSXP) {
                return std::unexpected("column '" + name + "' factor data must be integer");
            }
            SEXP levels = Rf_getAttrib(column_sexp, R_LevelsSymbol);
            if (TYPEOF(levels) != STRSXP) {
                return std::unexpected("column '" + name + "' factor must have character levels");
            }

            std::vector<std::string> dictionary;
            dictionary.reserve(static_cast<std::size_t>(XLENGTH(levels)));
            for (R_xlen_t i = 0; i < XLENGTH(levels); ++i) {
                SEXP level = STRING_ELT(levels, i);
                if (level == NA_STRING) {
                    return std::unexpected("column '" + name + "' factor must not have NA levels");
                }
                dictionary.emplace_back(CHAR(level));
            }

            ibex::Column<ibex::Categorical> column(std::move(dictionary));
            column.reserve(static_cast<std::size_t>(size));
            bool has_nulls = false;
            ibex::runtime::ValidityBitmap validity;
            const int* const codes = INTEGER_RO(column_sexp);
            const R_xlen_t level_count = XLENGTH(levels);
            for (R_xlen_t i = 0; i < size; ++i) {
                const int value = codes[i];
                const bool valid = value != NA_INTEGER;
                if (valid && (value < 1 || value > level_count)) {
                    return std::unexpected("column '" + name + "' factor has an out-of-range code");
                }
                if (!valid && !has_nulls) {
                    has_nulls = true;
                    validity.assign(static_cast<std::size_t>(size), true);
                }
                if (has_nulls) {
                    validity.set(static_cast<std::size_t>(i), valid);
                }
                column.push_code(
                    valid ? static_cast<ibex::Column<ibex::Categorical>::code_type>(value - 1) : 0);
            }
            return std::pair{ibex::runtime::ColumnValue{std::move(column)},
                             has_nulls
                                 ? std::optional<ibex::runtime::ValidityBitmap>(std::move(validity))
                                 : std::nullopt};
        }

        switch (TYPEOF(column_sexp)) {
            case LGLSXP: {
                const int* const values = LOGICAL_RO(column_sexp);
                return build_column_with_validity<bool>(size, [&](R_xlen_t i) {
                    const int value = values[i];
                    if (value == NA_LOGICAL) {
                        return std::pair{false, false};
                    }
                    return std::pair{value != 0, true};
                });
            }
            case INTSXP: {
                const int* const values = INTEGER_RO(column_sexp);
                return build_column_with_validity<std::int64_t>(size, [&](R_xlen_t i) {
                    const int value = values[i];
                    if (value == NA_INTEGER) {
                        return std::pair{std::int64_t{0}, false};
                    }
                    return std::pair{static_cast<std::int64_t>(value), true};
                });
            }
            case REALSXP: {
                const double* const values = REAL_RO(column_sexp);
                return build_column_with_validity<double>(size, [&](R_xlen_t i) {
                    const double value = values[i];
                    if (is_na(value)) {
                        return std::pair{0.0, false};
                    }
                    return std::pair{value, true};
                });
            }
            case STRSXP:
                if (encode_strings) {
                    return build_categorical_from_strings(column_sexp, size);
                }
                return build_strings(name, column_sexp, size);
            default:
                return std::unexpected("column '" + name + "' has unsupported R type");
        }
    } catch (const std::runtime_error& err) {
        return std::unexpected(err.what());
    }
}

auto build_runtime_table_from_r(SEXP table_obj)
    -> std::expected<ibex::runtime::Table, std::string> {
    if (TYPEOF(table_obj) == EXTPTRSXP && Rf_inherits(table_obj, "nanoarrow_array")) {
        SEXP schema_obj = Rf_getAttrib(table_obj, Rf_install("schema_xptr"));
        if (schema_obj == R_NilValue) {
            schema_obj = Rf_getAttrib(table_obj, Rf_install("schema"));
        }
        if (TYPEOF(schema_obj) != EXTPTRSXP) {
            return std::unexpected(
                "unsupported nanoarrow table binding; expected a schema_xptr attribute");
        }

        auto* array = static_cast<ArrowArray*>(R_ExternalPtrAddr(table_obj));
        auto* schema = static_cast<ArrowSchema*>(R_ExternalPtrAddr(schema_obj));
        if (array == nullptr || schema == nullptr) {
            return std::unexpected("invalid nanoarrow table binding");
        }

        return ibex::interop::import_table_from_arrow(*array, *schema);
    }

    if (TYPEOF(table_obj) == VECSXP) {
        SEXP names = Rf_getAttrib(table_obj, R_NamesSymbol);
        if (TYPEOF(names) == STRSXP && XLENGTH(table_obj) == 2) {
            int array_idx = -1;
            int schema_idx = -1;
            for (R_xlen_t i = 0; i < XLENGTH(table_obj); ++i) {
                const auto* name = CHAR(STRING_ELT(names, i));
                if (std::strcmp(name, "array") == 0) {
                    array_idx = static_cast<int>(i);
                } else if (std::strcmp(name, "schema") == 0) {
                    schema_idx = static_cast<int>(i);
                }
            }
            if (array_idx >= 0 && schema_idx >= 0) {
                SEXP array_obj = VECTOR_ELT(table_obj, array_idx);
                SEXP schema_obj = VECTOR_ELT(table_obj, schema_idx);
                if (TYPEOF(array_obj) != EXTPTRSXP || TYPEOF(schema_obj) != EXTPTRSXP) {
                    return std::unexpected(
                        "Arrow payload table binding requires externalptr array and schema");
                }
                auto* array = static_cast<ArrowArray*>(R_ExternalPtrAddr(array_obj));
                auto* schema = static_cast<ArrowSchema*>(R_ExternalPtrAddr(schema_obj));
                if (array == nullptr || schema == nullptr) {
                    return std::unexpected("invalid Arrow payload table binding");
                }
                if (Rf_inherits(table_obj, "ibex_arrow_export")) {
                    return ibex::interop::adopt_table_from_arrow(array, *schema);
                }
                return ibex::interop::import_table_from_arrow(*array, *schema);
            }
        }
    }

    if (!Rf_inherits(table_obj, "data.frame")) {
        return std::unexpected(
            "unsupported table binding object; expected data.frame or nanoarrow_array");
    }

    ibex::runtime::Table table;
    SEXP names = Rf_getAttrib(table_obj, R_NamesSymbol);
    // Opt-in dictionary encoding for character columns, set by `ibex_tbl()`.
    // It is an attribute rather than an argument because the binder is reached
    // through three registered entry points that all take `tables` as a plain
    // named list, and a per-binding switch does not belong in any of their
    // signatures.
    SEXP encode_flag = Rf_getAttrib(table_obj, Rf_install("ibex_categorical_strings"));
    const bool encode_strings = TYPEOF(encode_flag) == LGLSXP && XLENGTH(encode_flag) == 1 &&
                                LOGICAL(encode_flag)[0] == TRUE;
    std::optional<R_xlen_t> row_count;
    for (R_xlen_t i = 0; i < XLENGTH(table_obj); ++i) {
        auto name = named_list_name(names, i, "data.frame columns");
        if (!name.has_value()) {
            return std::unexpected(name.error());
        }
        SEXP column = VECTOR_ELT(table_obj, i);
        const auto size = XLENGTH(column);
        if (!row_count.has_value()) {
            row_count = size;
        } else if (*row_count != size) {
            return std::unexpected("data.frame columns must all have the same length");
        }

        auto built = build_column_from_r_vector(*name, column, encode_strings);
        if (!built.has_value()) {
            return std::unexpected(built.error());
        }
        auto& [column_value, validity] = *built;
        if (validity.has_value()) {
            table.add_column(*name, std::move(column_value), std::move(*validity));
        } else {
            table.add_column(*name, std::move(column_value));
        }
    }
    return table;
}

/// `scalars_sexp`: a named list of length-one values, and of vectors that the
/// class `ibex_series` wraps.
auto build_captured_values_from_r(SEXP scalars_sexp) -> std::expected<CapturedValues, std::string> {
    CapturedValues captured;
    if (scalars_sexp == R_NilValue) {
        return captured;
    }
    if (TYPEOF(scalars_sexp) != VECSXP) {
        return std::unexpected("'scalars' must be a named list");
    }

    SEXP names = Rf_getAttrib(scalars_sexp, R_NamesSymbol);
    for (R_xlen_t i = 0; i < XLENGTH(scalars_sexp); ++i) {
        auto name = named_list_name(names, i, "'scalars'");
        if (!name.has_value()) {
            return std::unexpected(name.error());
        }
        SEXP value = VECTOR_ELT(scalars_sexp, i);
        if (Rf_inherits(value, "ibex_series")) {
            auto column = build_column_from_r_vector(*name, VECTOR_ELT(value, 0),
                                                     /*encode_strings=*/false);
            if (!column.has_value()) {
                return std::unexpected(column.error());
            }
            if (column->second.has_value()) {
                return std::unexpected("series '" + *name + "' has a missing value");
            }
            captured.series.insert_or_assign(*name, std::move(column->first));
            continue;
        }
        auto scalar = build_scalar_from_r(value, *name);
        if (!scalar.has_value()) {
            return std::unexpected(scalar.error());
        }
        captured.scalars.insert_or_assign(*name, std::move(*scalar));
    }
    return captured;
}

auto build_table_registry_from_r(SEXP tables_sexp)
    -> std::expected<ibex::runtime::TableRegistry, std::string> {
    ibex::runtime::TableRegistry registry;
    if (tables_sexp == R_NilValue) {
        return registry;
    }
    if (TYPEOF(tables_sexp) != VECSXP) {
        return std::unexpected(
            "'tables' must be a named list from name to data.frame or nanoarrow_array");
    }

    SEXP names = Rf_getAttrib(tables_sexp, R_NamesSymbol);
    for (R_xlen_t i = 0; i < XLENGTH(tables_sexp); ++i) {
        auto name = named_list_name(names, i, "'tables'");
        if (!name.has_value()) {
            return std::unexpected(name.error());
        }
        auto table = build_runtime_table_from_r(VECTOR_ELT(tables_sexp, i));
        if (!table.has_value()) {
            return std::unexpected("while importing table '" + *name + "': " + table.error());
        }
        registry.insert_or_assign(*name, std::move(*table));
    }
    return registry;
}

// The finalizers below are where R hands ownership back. Between the export and
// this call the object is owned by R's collector, through a raw `void*` in the
// external pointer -- a smart pointer cannot live in that slot, which is the
// contract `R_RegisterCFinalizerEx` is built on. What *can* be expressed is the
// hand-back: adopt the pointer into a `unique_ptr` so the object is destroyed by
// a destructor rather than a bare `delete`, matching the `make_unique(...)
// .release()` (and `new`) that produced it.

void schema_finalizer(SEXP ext) {
    const std::unique_ptr<ArrowSchema> schema(static_cast<ArrowSchema*>(R_ExternalPtrAddr(ext)));
    if (!schema) {
        return;
    }
    ibex::interop::release_arrow_schema(schema.get());
    R_ClearExternalPtr(ext);
}

void array_finalizer(SEXP ext) {
    const std::unique_ptr<ArrowArray> array(static_cast<ArrowArray*>(R_ExternalPtrAddr(ext)));
    if (!array) {
        return;
    }
    ibex::interop::release_arrow_array(array.get());
    R_ClearExternalPtr(ext);
}

void session_finalizer(SEXP ext) {
    const std::unique_ptr<RSession> session(static_cast<RSession*>(R_ExternalPtrAddr(ext)));
    if (!session) {
        return;
    }
    R_ClearExternalPtr(ext);
}

auto make_nanoarrow_xptr(void* ptr, SEXP tag, R_CFinalizer_t finalizer, const char* class_name)
    -> SEXP {
    SEXP ext = PROTECT(R_MakeExternalPtr(ptr, tag, R_NilValue));
    R_RegisterCFinalizerEx(ext, finalizer, TRUE);
    SEXP cls = PROTECT(Rf_mkString(class_name));
    Rf_classgets(ext, cls);
    UNPROTECT(2);
    return ext;
}

// Borrowed, not owned: `export_table_to_arrow` takes the handle by reference and
// the exported Arrow structures take their own shared owners -- one for the
// array plus one per column buffer -- so the payload keeps the table alive on
// its own and outlives this call regardless of what the caller does next.
auto export_table_payload(const std::shared_ptr<const ibex::runtime::Table>& table)
    -> std::expected<SEXP, std::string> {
    auto schema = std::make_unique<ArrowSchema>();
    auto array = std::make_unique<ArrowArray>();
    auto exported = ibex::interop::export_table_to_arrow(table, array.get(), schema.get());
    if (!exported.has_value()) {
        return std::unexpected(exported.error());
    }

    SEXP out = PROTECT(Rf_allocVector(VECSXP, 2));
    SEXP names = PROTECT(Rf_allocVector(STRSXP, 2));

    SET_STRING_ELT(names, 0, Rf_mkChar("array"));
    SET_STRING_ELT(names, 1, Rf_mkChar("schema"));
    Rf_setAttrib(out, R_NamesSymbol, names);

    SET_VECTOR_ELT(out, 0,
                   make_nanoarrow_xptr(array.release(), Rf_install("nanoarrow_array"),
                                       array_finalizer, "nanoarrow_array"));
    SET_VECTOR_ELT(out, 1,
                   make_nanoarrow_xptr(schema.release(), Rf_install("nanoarrow_schema"),
                                       schema_finalizer, "nanoarrow_schema"));

    UNPROTECT(2);
    return out;
}

auto scalar_string(SEXP value, const char* what) -> std::expected<std::string, std::string> {
    if (TYPEOF(value) != STRSXP || Rf_length(value) != 1 || STRING_ELT(value, 0) == NA_STRING) {
        return std::unexpected(std::string(what) + " must be a length-1 character value");
    }
    return std::string(CHAR(STRING_ELT(value, 0)));
}

auto session_from_sexp(SEXP session_sexp) -> std::expected<RSession*, std::string> {
    if (TYPEOF(session_sexp) != EXTPTRSXP) {
        return std::unexpected("'session' must be a ibex session");
    }
    auto* session = static_cast<RSession*>(R_ExternalPtrAddr(session_sexp));
    if (session == nullptr) {
        return std::unexpected("invalid ibex session");
    }
    return session;
}

auto column_type_name(const ibex::runtime::ColumnValue& value) -> const char* {
    return std::visit(
        [](const auto& column) -> const char* {
            using Column = std::decay_t<decltype(column)>;
            if constexpr (std::is_same_v<Column, ibex::Column<std::int64_t>>) {
                return "Int64";
            } else if constexpr (std::is_same_v<Column, ibex::Column<double>>) {
                return "Float64";
            } else if constexpr (std::is_same_v<Column, ibex::Column<bool>>) {
                return "Bool";
            } else if constexpr (std::is_same_v<Column, ibex::Column<ibex::Date>>) {
                return "Date";
            } else if constexpr (std::is_same_v<Column, ibex::Column<ibex::Timestamp>>) {
                return "Timestamp";
            } else if constexpr (std::is_same_v<Column, ibex::Column<ibex::Categorical>>) {
                return "Categorical";
            } else {
                return "String";
            }
        },
        value);
}

auto export_table_info(RSession& session, const std::string& name)
    -> std::expected<SEXP, std::string> {
    // A file says what it holds in its metadata. Reading its rows to describe it
    // would cost more than most queries over it.
    const ibex::runtime::LazyTable* const lazy = session.repl->lazy_source(name);
    auto bound = lazy != nullptr ? std::expected<ibex::runtime::Table, std::string>{lazy->schema()}
                                 : session.repl->table_binding(name);
    if (!bound.has_value()) {
        return std::unexpected(bound.error());
    }
    const auto& table = *bound;
    const auto may_be_null = [lazy](const ibex::runtime::ColumnEntry& entry) {
        if (lazy == nullptr) {
            return entry.validity.has_value();
        }
        const auto stats = lazy->column_stats().find(entry.name);
        return stats == lazy->column_stats().end() || stats->second.null_count != std::size_t{0};
    };
    const auto column_count = static_cast<R_xlen_t>(table.columns.size());

    SEXP out = PROTECT(Rf_allocVector(VECSXP, 11));
    SEXP out_names = PROTECT(Rf_allocVector(STRSXP, 11));
    constexpr const char* field_names[] = {"names",      "types",      "nullable",  "categorical",
                                           "timezone",   "rows",       "ordering",  "descending",
                                           "time_index", "generation", "grouped_by"};
    for (R_xlen_t i = 0; i < 11; ++i) {
        SET_STRING_ELT(out_names, i, Rf_mkChar(field_names[i]));
    }
    Rf_setAttrib(out, R_NamesSymbol, out_names);

    SEXP names = PROTECT(Rf_allocVector(STRSXP, column_count));
    SEXP types = PROTECT(Rf_allocVector(STRSXP, column_count));
    SEXP nullable = PROTECT(Rf_allocVector(LGLSXP, column_count));
    SEXP categorical = PROTECT(Rf_allocVector(LGLSXP, column_count));
    SEXP timezone = PROTECT(Rf_allocVector(STRSXP, column_count));
    for (R_xlen_t i = 0; i < column_count; ++i) {
        const auto& entry = table.columns[static_cast<std::size_t>(i)];
        SET_STRING_ELT(names, i, Rf_mkCharCE(entry.name.c_str(), CE_UTF8));
        SET_STRING_ELT(types, i, Rf_mkChar(column_type_name(*entry.column)));
        LOGICAL(nullable)[i] = may_be_null(entry) ? TRUE : FALSE;
        const auto* categorical_column =
            std::get_if<ibex::Column<ibex::Categorical>>(entry.column.get());
        LOGICAL(categorical)[i] = categorical_column != nullptr ? TRUE : FALSE;
        const auto* timestamp = std::get_if<ibex::Column<ibex::Timestamp>>(entry.column.get());
        if (timestamp != nullptr && timestamp->meta().zone.has_value()) {
            const auto& zone = ibex::zone_name(*timestamp->meta().zone);
            SET_STRING_ELT(timezone, i, Rf_mkCharCE(zone.c_str(), CE_UTF8));
        } else {
            SET_STRING_ELT(timezone, i, NA_STRING);
        }
    }
    SET_VECTOR_ELT(out, 0, names);
    SET_VECTOR_ELT(out, 1, types);
    SET_VECTOR_ELT(out, 2, nullable);
    SET_VECTOR_ELT(out, 3, categorical);
    SET_VECTOR_ELT(out, 4, timezone);

    SET_VECTOR_ELT(
        out, 5, Rf_ScalarReal(static_cast<double>(lazy != nullptr ? lazy->rows() : table.rows())));
    const auto& ordering = table.ordering();
    const auto order_count = ordering.has_value() ? static_cast<R_xlen_t>(ordering->size()) : 0;
    SEXP order_names = PROTECT(Rf_allocVector(STRSXP, order_count));
    SEXP descending = PROTECT(Rf_allocVector(LGLSXP, order_count));
    if (ordering.has_value()) {
        for (R_xlen_t i = 0; i < order_count; ++i) {
            const auto& key = (*ordering)[static_cast<std::size_t>(i)];
            SET_STRING_ELT(order_names, i, Rf_mkCharCE(key.name.c_str(), CE_UTF8));
            LOGICAL(descending)[i] = key.ascending ? FALSE : TRUE;
        }
    }
    SET_VECTOR_ELT(out, 6, order_names);
    SET_VECTOR_ELT(out, 7, descending);
    if (table.time_index().has_value()) {
        SET_VECTOR_ELT(out, 8, Rf_mkString(table.time_index()->c_str()));
    } else {
        SET_VECTOR_ELT(out, 8, R_NilValue);
    }
    SET_VECTOR_ELT(out, 9, Rf_ScalarReal(static_cast<double>(session.generation)));

    const auto group_count = static_cast<R_xlen_t>(table.grouped_by().size());
    SEXP grouped_by = PROTECT(Rf_allocVector(STRSXP, group_count));
    for (R_xlen_t i = 0; i < group_count; ++i) {
        const auto& group = table.grouped_by()[static_cast<std::size_t>(i)];
        SET_STRING_ELT(grouped_by, i, Rf_mkCharCE(group.c_str(), CE_UTF8));
    }
    SET_VECTOR_ELT(out, 10, grouped_by);

    UNPROTECT(10);
    return out;
}

void collect_buffer_addresses(const ArrowArray& array, const std::string& path,
                              std::vector<std::pair<std::string, std::string>>& out) {
    for (std::int64_t i = 0; i < array.n_buffers; ++i) {
        std::ostringstream address;
        address << "0x" << std::hex << reinterpret_cast<std::uintptr_t>(array.buffers[i]);
        out.emplace_back(path + ".buffer" + std::to_string(i), address.str());
    }
    for (std::int64_t i = 0; i < array.n_children; ++i) {
        if (array.children[i] != nullptr) {
            collect_buffer_addresses(*array.children[i], path + ".child" + std::to_string(i), out);
        }
    }
    if (array.dictionary != nullptr) {
        collect_buffer_addresses(*array.dictionary, path + ".dictionary", out);
    }
}
}  // namespace

// NOLINTBEGIN(bugprone-easily-swappable-parameters)
// NOLINTBEGIN(cppcoreguidelines-pro-type-vararg)

extern "C" SEXP ibex_c_int64_precision_risk(SEXP column_sexp) {
    if (TYPEOF(column_sexp) != REALSXP) {
        return Rf_ScalarLogical(FALSE);
    }
    constexpr double limit = 0x1p53;
    const double* values = REAL(column_sexp);
    const R_xlen_t size = XLENGTH(column_sexp);
    for (R_xlen_t i = 0; i < size; ++i) {
        if (std::abs(values[i]) >= limit && std::isfinite(values[i])) {
            return Rf_ScalarLogical(TRUE);
        }
    }
    return Rf_ScalarLogical(FALSE);
}

namespace {

auto is_null_at(const ArrowArray& array, int64_t row) -> bool {
    if (array.null_count == 0 || array.n_buffers < 1 || array.buffers[0] == nullptr) {
        return false;
    }
    const auto bit = static_cast<uint64_t>(row + array.offset);
    const auto* bits = static_cast<const uint8_t*>(array.buffers[0]);
    return ((bits[bit / 8] >> (bit % 8)) & 1U) == 0;
}

/// The factor a dictionary column is, its parts copied as they stand, or
/// `R_NilValue` for one with other than int32 codes over plain text.
auto dictionary_factor(const ArrowArray& codes, const ArrowSchema& schema) -> SEXP {
    const ArrowArray* const text = codes.dictionary;
    if (text == nullptr || std::string_view(schema.format) != "i" ||
        std::string_view(schema.dictionary->format) != "u" || text->length > INT_MAX) {
        return R_NilValue;
    }
    SEXP levels = PROTECT(Rf_allocVector(STRSXP, text->length));
    if (text->length > 0) {
        const auto* const offsets = static_cast<const int32_t*>(text->buffers[1]) + text->offset;
        const auto* const chars = static_cast<const char*>(text->buffers[2]);
        for (int64_t i = 0; i < text->length; ++i) {
            const int size = offsets[i + 1] - offsets[i];
            SET_STRING_ELT(levels, i,
                           is_null_at(*text, i) ? NA_STRING
                           : size == 0 ? R_BlankString
                                       : Rf_mkCharLenCE(chars + offsets[i], size, CE_UTF8));
        }
    }
    SEXP out = PROTECT(Rf_allocVector(INTSXP, codes.length));
    int* const values = INTEGER(out);
    const auto* const source =
        codes.length > 0 ? static_cast<const int32_t*>(codes.buffers[1]) + codes.offset : nullptr;
    for (int64_t i = 0; i < codes.length; ++i) {
        // Zero-based in Arrow and one-based in R.
        values[i] = is_null_at(codes, i) ? NA_INTEGER : source[i] + 1;
    }
    Rf_setAttrib(out, R_LevelsSymbol, levels);
    SEXP factor_class = PROTECT(Rf_mkString("factor"));
    Rf_setAttrib(out, R_ClassSymbol, factor_class);
    UNPROTECT(3);
    return out;
}

/// Converts a nanosecond timestamp column to a POSIXct vector. Returns
/// `R_NilValue` for any other type of column.
///
/// Each value is rounded to the nearest double, so a time that came from R goes
/// back unchanged. We don't leave this to nanoarrow because it multiplies the
/// nanoseconds by 1e-9, and the rounding error in that changes about one in six
/// whole-second times.
auto timestamp_posixct(const ArrowArray& column, const ArrowSchema& schema) -> SEXP {
    constexpr std::string_view kNanoseconds = "tsn:";
    const std::string_view format = schema.format;
    if (!format.starts_with(kNanoseconds)) {
        return R_NilValue;
    }
    SEXP out = PROTECT(Rf_allocVector(REALSXP, column.length));
    if (column.length > 0) {
        double* const seconds = REAL(out);
        const double missing = NA_REAL;
        const auto* const nanos = static_cast<const int64_t*>(column.buffers[1]) + column.offset;
        split_rows(static_cast<std::size_t>(column.length))
            .run([&](std::size_t /*range*/, std::size_t begin, std::size_t end) {
                for (std::size_t i = begin; i < end; ++i) {
                    const int64_t whole = nanos[i] / kNanosPerSecond;
                    const int64_t rest = nanos[i] % kNanosPerSecond;
                    seconds[i] =
                        is_null_at(column, static_cast<int64_t>(i))
                            ? missing
                            : static_cast<double>(whole) + (static_cast<double>(rest) / 1e9);
                }
            });
    }
    SEXP posixct = PROTECT(Rf_allocVector(STRSXP, 2));
    SET_STRING_ELT(posixct, 0, Rf_mkChar("POSIXct"));
    SET_STRING_ELT(posixct, 1, Rf_mkChar("POSIXt"));
    Rf_setAttrib(out, R_ClassSymbol, posixct);
    const char* const zone = schema.format + kNanoseconds.size();
    SEXP tzone = PROTECT(Rf_mkString(*zone == '\0' ? "UTC" : zone));
    Rf_setAttrib(out, Rf_install("tzone"), tzone);
    UNPROTECT(3);
    return out;
}

}  // namespace

/// What R needs to know of a result's columns, asked once for all of them:
/// `list(dictionary =, int64 =, converted =)`. `converted` holds the R vector of
/// each dictionary and timestamp column it can be made for, and NULL otherwise.
extern "C" SEXP ibex_c_result_columns(SEXP array_sexp, SEXP schema_sexp) {
    const auto* array = static_cast<const ArrowArray*>(R_ExternalPtrAddr(array_sexp));
    const auto* schema = static_cast<const ArrowSchema*>(R_ExternalPtrAddr(schema_sexp));
    if (array == nullptr || array->release == nullptr || schema == nullptr ||
        schema->release == nullptr || array->n_children != schema->n_children) {
        Rf_error("a result's array and schema must be live and match");
    }
    const auto count = static_cast<R_xlen_t>(schema->n_children);
    SEXP dictionary = PROTECT(Rf_allocVector(LGLSXP, count));
    SEXP int64 = PROTECT(Rf_allocVector(LGLSXP, count));
    SEXP converted = PROTECT(Rf_allocVector(VECSXP, count));
    for (R_xlen_t i = 0; i < count; ++i) {
        const ArrowSchema& column = *schema->children[i];
        const bool encoded = column.dictionary != nullptr;
        LOGICAL(dictionary)[i] = encoded ? TRUE : FALSE;
        // Timestamps are int64 too but spell themselves differently.
        LOGICAL(int64)[i] = std::string_view(column.format) == "l" ? TRUE : FALSE;
        if (array->offset == 0) {
            const ArrowArray& values = *array->children[i];
            SET_VECTOR_ELT(
                converted, i,
                encoded ? dictionary_factor(values, column) : timestamp_posixct(values, column));
        }
    }
    SEXP out = PROTECT(Rf_allocVector(VECSXP, 3));
    SEXP names = PROTECT(Rf_allocVector(STRSXP, 3));
    SET_VECTOR_ELT(out, 0, dictionary);
    SET_VECTOR_ELT(out, 1, int64);
    SET_VECTOR_ELT(out, 2, converted);
    SET_STRING_ELT(names, 0, Rf_mkChar("dictionary"));
    SET_STRING_ELT(names, 1, Rf_mkChar("int64"));
    SET_STRING_ELT(names, 2, Rf_mkChar("converted"));
    Rf_setAttrib(out, R_NamesSymbol, names);
    UNPROTECT(5);
    return out;
}

extern "C" SEXP ibex_c_arrow_buffer_addresses(SEXP array_sexp) {
    if (TYPEOF(array_sexp) != EXTPTRSXP || !Rf_inherits(array_sexp, "nanoarrow_array")) {
        Rf_error("'array' must be a nanoarrow_array");
    }
    auto* array = static_cast<ArrowArray*>(R_ExternalPtrAddr(array_sexp));
    if (array == nullptr || array->release == nullptr) {
        Rf_error("'array' must point to a live ArrowArray");
    }

    std::vector<std::pair<std::string, std::string>> addresses;
    collect_buffer_addresses(*array, "root", addresses);

    SEXP result = PROTECT(Rf_allocVector(STRSXP, static_cast<R_xlen_t>(addresses.size())));
    SEXP names = PROTECT(Rf_allocVector(STRSXP, static_cast<R_xlen_t>(addresses.size())));
    for (R_xlen_t i = 0; i < static_cast<R_xlen_t>(addresses.size()); ++i) {
        SET_STRING_ELT(result, i, Rf_mkChar(addresses[static_cast<std::size_t>(i)].second.c_str()));
        SET_STRING_ELT(names, i, Rf_mkChar(addresses[static_cast<std::size_t>(i)].first.c_str()));
    }
    Rf_setAttrib(result, R_NamesSymbol, names);
    UNPROTECT(2);
    return result;
}

namespace {

/// The tables, scalars and plugin paths every evaluation entry point takes from
/// R, converted; raises an R error on a bad argument.
struct CallInputs {
    ibex::runtime::TableRegistry tables;
    CapturedValues captured;
};

auto call_inputs(SEXP tables_sexp, SEXP scalars_sexp) -> CallInputs {
    auto tables = build_table_registry_from_r(tables_sexp);
    if (!tables.has_value()) {
        Rf_error("%s", make_error("table import error", tables.error()).c_str());
    }
    auto captured = build_captured_values_from_r(scalars_sexp);
    if (!captured.has_value()) {
        Rf_error("%s", make_error("scalar import error", captured.error()).c_str());
    }
    return CallInputs{.tables = std::move(*tables), .captured = std::move(*captured)};
}

auto source_text(SEXP text_sexp, bool is_path) -> std::string {
    auto text = scalar_string(text_sexp, is_path ? "'path'" : "'query'");
    if (!text.has_value()) {
        Rf_error("%s", text.error().c_str());
    }
    if (!is_path) {
        return std::move(*text);
    }
    auto source = read_text_file(*text);
    if (!source.has_value()) {
        Rf_error("%s", source.error().c_str());
    }
    return std::move(*source);
}

/// One placeholder cell of the type a null scalar stands for.
auto null_cell(const ibex::NullScalar& null) -> ibex::runtime::ColumnValue {
    switch (null.kind) {
        case ibex::ScalarKind::Int:
            return ibex::Column<std::int64_t>{0};
        case ibex::ScalarKind::Double:
            return ibex::Column<double>{0.0};
        case ibex::ScalarKind::Bool:
            return ibex::Column<bool>{false};
        case ibex::ScalarKind::String:
            return ibex::Column<std::string>{std::string{}};
        case ibex::ScalarKind::Date:
            return ibex::Column<ibex::Date>{ibex::Date{}};
        case ibex::ScalarKind::Timestamp:
            return ibex::Column<ibex::Timestamp>{ibex::Timestamp{}};
        case ibex::ScalarKind::Decimal: {
            auto column = ibex::runtime::make_decimal_column(null.decimal);
            column.push_back(ibex::Decimal{});
            return column;
        }
    }
    return ibex::Column<std::int64_t>{0};
}

/// A scalar as a one-row table with one column, `value`, so it reaches R by the
/// same Arrow conversion as a table column: Date, Timestamp, Decimal and Int64
/// come back exactly as they would in a table. A null scalar is a null cell of
/// its own type, so R gets the matching `NA` (NA_character_, a Date NA, ...).
auto scalar_as_table(const ibex::runtime::ScalarValue& value)
    -> std::shared_ptr<const ibex::runtime::Table> {
    auto table = std::make_shared<ibex::runtime::Table>();
    std::visit(
        [&](const auto& v) {
            using V = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<V, ibex::NullScalar>) {
                table->add_column("value", null_cell(v), ibex::runtime::ValidityBitmap(1, false));
            } else if constexpr (std::is_same_v<V, ibex::DecimalValue>) {
                auto column = ibex::runtime::make_decimal_column(v.type);
                column.push_back(ibex::Decimal{v.units});
                table->add_column("value", std::move(column));
            } else {
                ibex::Column<V> column;
                column.push_back(v);
                table->add_column("value", std::move(column));
            }
        },
        value);
    return table;
}

/// The result of one evaluation as R gets it: NULL when it produced nothing,
/// otherwise an Arrow payload -- `list(array, schema)`,
/// plus `scalar = TRUE` when it carries a one-row scalar for R to unwrap.
auto result_payload(const std::expected<Evaluated, std::string>& evaluated) -> SEXP {
    if (!evaluated.has_value()) {
        Rf_error("%s", evaluated.error().c_str());
    }
    std::shared_ptr<const ibex::runtime::Table> table = evaluated->table;
    const bool is_scalar = evaluated->scalar.has_value();
    if (is_scalar) {
        table = scalar_as_table(*evaluated->scalar);
    }
    if (!table) {
        return R_NilValue;
    }
    auto payload = export_table_payload(table);
    if (!payload.has_value()) {
        Rf_error("%s", payload.error().c_str());
    }
    if (!is_scalar) {
        return *payload;
    }
    SEXP base = PROTECT(*payload);
    SEXP out = PROTECT(Rf_allocVector(VECSXP, 3));
    SEXP names = PROTECT(Rf_allocVector(STRSXP, 3));
    SET_VECTOR_ELT(out, 0, VECTOR_ELT(base, 0));
    SET_VECTOR_ELT(out, 1, VECTOR_ELT(base, 1));
    SET_VECTOR_ELT(out, 2, Rf_ScalarLogical(TRUE));
    SET_STRING_ELT(names, 0, Rf_mkChar("array"));
    SET_STRING_ELT(names, 1, Rf_mkChar("schema"));
    SET_STRING_ELT(names, 2, Rf_mkChar("scalar"));
    Rf_setAttrib(out, R_NamesSymbol, names);
    UNPROTECT(3);
    return out;
}

/// A one-off evaluation (`eval_ibex`, `eval_file`): a fresh session for the call.
auto eval_once(SEXP text_sexp, bool is_path, SEXP plugin_paths_sexp, SEXP tables_sexp,
               SEXP scalars_sexp) -> SEXP {
    auto source = source_text(text_sexp, is_path);
    auto plugin_paths = parse_plugin_paths(plugin_paths_sexp);
    if (!plugin_paths.has_value()) {
        Rf_error("%s", plugin_paths.error().c_str());
    }
    auto inputs = call_inputs(tables_sexp, scalars_sexp);
    auto session = make_session(std::move(*plugin_paths));
    return result_payload(
        run_in_session(*session, source, std::move(inputs.tables), std::move(inputs.captured)));
}

auto eval_in_session(SEXP session_sexp, SEXP text_sexp, bool is_path, SEXP tables_sexp,
                     SEXP scalars_sexp) -> SEXP {
    auto session = session_from_sexp(session_sexp);
    if (!session.has_value()) {
        Rf_error("%s", session.error().c_str());
    }
    auto source = source_text(text_sexp, is_path);
    auto inputs = call_inputs(tables_sexp, scalars_sexp);
    return result_payload(
        run_in_session(**session, source, std::move(inputs.tables), std::move(inputs.captured)));
}

}  // namespace

extern "C" SEXP ibex_c_eval_ibex(SEXP query_sexp, SEXP plugin_paths_sexp, SEXP tables_sexp,
                                 SEXP scalars_sexp) {
    return eval_once(query_sexp, false, plugin_paths_sexp, tables_sexp, scalars_sexp);
}

extern "C" SEXP ibex_c_eval_file(SEXP path_sexp, SEXP plugin_paths_sexp, SEXP tables_sexp,
                                 SEXP scalars_sexp) {
    return eval_once(path_sexp, true, plugin_paths_sexp, tables_sexp, scalars_sexp);
}

extern "C" SEXP ibex_c_create_session(SEXP plugin_paths_sexp) {
    auto plugin_paths = parse_plugin_paths(plugin_paths_sexp);
    if (!plugin_paths.has_value()) {
        Rf_error("%s", plugin_paths.error().c_str());
    }

    auto* session = make_session(std::move(*plugin_paths)).release();
    SEXP ext = PROTECT(R_MakeExternalPtr(session, Rf_install("ibex_session"), R_NilValue));
    R_RegisterCFinalizerEx(ext, session_finalizer, TRUE);
    SEXP cls = PROTECT(Rf_mkString("ibex_session"));
    Rf_classgets(ext, cls);
    UNPROTECT(2);
    return ext;
}

extern "C" SEXP ibex_c_shutdown_runtime() {
    // R can unload a namespace while its host process remains alive (notably
    // during RStudio restart/reload flows).  The pool executes functions from
    // this DLL, so it must be joined before R removes the DLL mapping.
    ibex::runtime::shutdown_process_worker_pool();
    return R_NilValue;
}

extern "C" void ibex_shutdown_runtime_for_unload() {
    ibex::runtime::shutdown_process_worker_pool();
}

extern "C" SEXP ibex_c_reset_session(SEXP session_sexp) {
    auto session = session_from_sexp(session_sexp);
    if (!session.has_value()) {
        Rf_error("%s", session.error().c_str());
    }

    auto fresh = make_session((*session)->plugin_paths);
    const std::unique_ptr<RSession> old(*session);
    R_SetExternalPtrAddr(session_sexp, fresh.release());
    return session_sexp;
}

extern "C" SEXP ibex_c_session_table_info(SEXP session_sexp, SEXP name_sexp) {
    auto session = session_from_sexp(session_sexp);
    if (!session.has_value()) {
        Rf_error("%s", session.error().c_str());
    }
    auto name = scalar_string(name_sexp, "'name'");
    if (!name.has_value()) {
        Rf_error("%s", name.error().c_str());
    }
    auto info = export_table_info(**session, *name);
    if (!info.has_value()) {
        Rf_error("%s", make_error("session error", info.error()).c_str());
    }
    return *info;
}

/// The session's generation when it holds a table named `name`, else NULL. Runs
/// nothing, so every verb can afford to ask.
extern "C" SEXP ibex_c_session_table_generation(SEXP session_sexp, SEXP name_sexp) {
    auto session = session_from_sexp(session_sexp);
    auto name = scalar_string(name_sexp, "'name'");
    if (!session.has_value() || !name.has_value() || !(*session)->repl->has_table(*name)) {
        return R_NilValue;
    }
    return Rf_ScalarReal(static_cast<double>((*session)->generation));
}

namespace {

/// The table bound to `source` with the columns of `added`, under the name
/// `target`. The columns of `source` are shared, not copied.
auto attach_columns(RSession& session, const std::string& source, SEXP added_sexp,
                    const std::string& target) -> std::expected<void, std::string> {
    auto table = session.repl->table_binding(source);
    if (!table.has_value()) {
        return std::unexpected(table.error());
    }
    auto added = build_runtime_table_from_r(added_sexp);
    if (!added.has_value()) {
        return std::unexpected(added.error());
    }
    if (added->rows() != table->rows()) {
        return std::unexpected("the columns to attach have another number of rows");
    }
    bool replaced = false;
    for (const auto& entry : added->columns) {
        if (table->time_index() == entry.name) {
            return std::unexpected("cannot replace the time index '" + entry.name + "'");
        }
        replaced = replaced || table->index.contains(entry.name);
        table->add_column_from(entry.name, entry);
    }
    if (replaced && !table->time_index().has_value()) {
        // The rows may no longer be in the order the table claims.
        table->set_properties(ibex::runtime::TableProperties::none());
    }
    const std::string input = target + "_input";
    ibex::runtime::TableRegistry tables;
    tables.insert_or_assign(input, std::move(*table));
    auto evaluated = run_in_session(session, "let " + target + " = collect(" + input + ");",
                                    std::move(tables), {});
    if (!evaluated.has_value()) {
        return std::unexpected(evaluated.error());
    }
    return {};
}

}  // namespace

extern "C" SEXP ibex_c_session_attach_columns(SEXP session_sexp, SEXP source_sexp, SEXP added_sexp,
                                              SEXP target_sexp) {
    auto session = session_from_sexp(session_sexp);
    auto source = scalar_string(source_sexp, "'source'");
    auto target = scalar_string(target_sexp, "'target'");
    if (!session.has_value() || !source.has_value() || !target.has_value()) {
        Rf_error("invalid arguments to ibex_c_session_attach_columns");
    }
    const auto attached = attach_columns(**session, *source, added_sexp, *target);
    if (!attached.has_value()) {
        Rf_error("%s", attached.error().c_str());
    }
    return R_NilValue;
}

extern "C" SEXP ibex_c_session_erase(SEXP session_sexp, SEXP name_sexp) {
    auto session = session_from_sexp(session_sexp);
    auto name = scalar_string(name_sexp, "'name'");
    if (session.has_value() && name.has_value()) {
        static_cast<void>((*session)->repl->erase(*name));
    }
    return R_NilValue;
}

namespace {

/// The row positions of an observed join, ordered by the left one, nulls last,
/// then by the right one. They are one-based; an unmatched row lacks the other
/// side's.
struct JoinPairs {
    ibex::runtime::ColumnEntry left_entry;
    ibex::runtime::ColumnEntry right_entry;
    std::size_t rows = 0;

    /// 0 for none.
    [[nodiscard]] auto left(std::size_t row) const -> std::int64_t { return at(left_entry, row); }
    [[nodiscard]] auto right(std::size_t row) const -> std::int64_t { return at(right_entry, row); }

   private:
    static auto at(const ibex::runtime::ColumnEntry& entry, std::size_t row) -> std::int64_t {
        return ibex::runtime::is_null(entry, row)
                   ? 0
                   : std::get<ibex::Column<std::int64_t>>(*entry.column)[row];
    }
};

auto join_pairs(RSession& session, const std::string& binding, const std::string& left_name,
                const std::string& right_name) -> std::expected<JoinPairs, std::string> {
    auto table = session.repl->table_binding(binding);
    if (!table.has_value()) {
        return std::unexpected(table.error());
    }
    const auto* left = table->find_entry(left_name);
    const auto* right = table->find_entry(right_name);
    const auto positions = [](const ibex::runtime::ColumnEntry* entry) {
        return entry != nullptr &&
               std::holds_alternative<ibex::Column<std::int64_t>>(*entry->column);
    };
    if (!positions(left) || !positions(right)) {
        return std::unexpected("Missing Int64 row positions in a materialized join");
    }
    return JoinPairs{.left_entry = *left, .right_entry = *right, .rows = table->rows()};
}

struct JoinRepeats {
    std::int64_t left = 0;
    std::int64_t right = 0;
};

/// The first row of each side with a second match among the first `rows` pairs,
/// or 0.
auto join_repeats(const JoinPairs& pairs, bool both, std::size_t rows) -> JoinRepeats {
    JoinRepeats repeats;
    std::int64_t previous_left = 0;
    robin_hood::unordered_flat_set<std::int64_t> seen_right;
    for (std::size_t row = 0; row < rows; ++row) {
        const auto left = pairs.left(row);
        const auto right = pairs.right(row);
        if (left == 0 || right == 0) {
            continue;
        }
        if (repeats.left == 0 && left == previous_left) {
            repeats.left = left;
        }
        previous_left = left;
        if (both && repeats.right == 0 && !seen_right.insert(right).second) {
            repeats.right = right;
        }
        if (repeats.left != 0 && (!both || repeats.right != 0)) {
            break;
        }
    }
    return repeats;
}

/// What a validated join promises about its pairs, as the bits of a mask.
enum JoinPromise : unsigned {
    kLeftOnce = 1,      ///< A left row has at most one match.
    kRightOnce = 2,     ///< A right row has at most one match.
    kLeftMatched = 4,   ///< Every left row has a match.
    kRightMatched = 8,  ///< Every right row has a match.
};

struct BrokenPromise {
    unsigned promise = 0;  ///< One `JoinPromise`, or 0 for none.
    std::int64_t row = 0;  ///< The one-based row of its side.
    std::size_t pair = 0;  ///< The number of pairs before the one that shows it.
};

/// The first promise that the observed pairs break, in dplyr's order: along the
/// left rows, a second match before a match shared with an earlier row, and the
/// unmatched right rows last. The pairs hold every row that must be matched.
auto broken_promise(const JoinPairs& pairs, unsigned promises) -> BrokenPromise {
    const auto promised = [promises](JoinPromise promise) { return (promises & promise) != 0; };
    robin_hood::unordered_flat_set<std::int64_t> seen_right;
    for (std::size_t row = 0; row < pairs.rows; ++row) {
        const auto left = pairs.left(row);
        const auto right = pairs.right(row);
        if (left == 0) {
            return promised(kRightMatched)
                       ? BrokenPromise{.promise = kRightMatched, .row = right, .pair = row}
                       : BrokenPromise{.pair = row};
        }
        if (right == 0) {
            if (promised(kLeftMatched)) {
                return {.promise = kLeftMatched, .row = left, .pair = row};
            }
            continue;
        }
        if (promised(kLeftOnce) && row + 1 < pairs.rows && pairs.left(row + 1) == left) {
            return {.promise = kLeftOnce, .row = left, .pair = row};
        }
        if (promised(kRightOnce) && !seen_right.insert(right).second) {
            return {.promise = kRightOnce, .row = right, .pair = row};
        }
    }
    return {.pair = pairs.rows};
}

}  // namespace

extern "C" SEXP ibex_c_session_join_broken_promise(SEXP session_sexp, SEXP name_sexp,
                                                   SEXP left_sexp, SEXP right_sexp,
                                                   SEXP promises_sexp) {
    auto session = session_from_sexp(session_sexp);
    auto name = scalar_string(name_sexp, "'name'");
    auto left = scalar_string(left_sexp, "'left'");
    auto right = scalar_string(right_sexp, "'right'");
    if (!session.has_value() || !name.has_value() || !left.has_value() || !right.has_value()) {
        Rf_error("Invalid join validation arguments");
    }
    auto pairs = join_pairs(**session, *name, *left, *right);
    if (!pairs.has_value()) {
        Rf_error("%s", pairs.error().c_str());
    }
    const auto broken = broken_promise(*pairs, static_cast<unsigned>(Rf_asInteger(promises_sexp)));
    SEXP out = PROTECT(Rf_allocVector(REALSXP, 3));
    REAL(out)[0] = static_cast<double>(broken.promise);
    REAL(out)[1] = static_cast<double>(broken.row);
    REAL(out)[2] = static_cast<double>(broken.pair);
    UNPROTECT(1);
    return out;
}

extern "C" SEXP ibex_c_session_join_repeats(SEXP session_sexp, SEXP name_sexp, SEXP left_sexp,
                                            SEXP right_sexp, SEXP both_sexp, SEXP rows_sexp) {
    auto session = session_from_sexp(session_sexp);
    auto name = scalar_string(name_sexp, "'name'");
    auto left = scalar_string(left_sexp, "'left'");
    auto right = scalar_string(right_sexp, "'right'");
    if (!session.has_value() || !name.has_value() || !left.has_value() || !right.has_value()) {
        Rf_error("Invalid join diagnostics arguments");
    }
    auto pairs = join_pairs(**session, *name, *left, *right);
    if (!pairs.has_value()) {
        Rf_error("%s", pairs.error().c_str());
    }
    const auto repeats =
        join_repeats(*pairs, Rf_asLogical(both_sexp) == TRUE,
                     std::min(pairs->rows, static_cast<std::size_t>(Rf_asReal(rows_sexp))));
    SEXP out = PROTECT(Rf_allocVector(REALSXP, 2));
    REAL(out)[0] = static_cast<double>(repeats.left);
    REAL(out)[1] = static_cast<double>(repeats.right);
    UNPROTECT(1);
    return out;
}

/// Infer the schema of a rendered lazy-plan query without executing it.
///
namespace {

auto inferred_type_name(ibex::ir::ColumnType type) -> const char* {
    using ibex::ir::ColumnType;
    switch (type) {
        case ColumnType::Int32:
            return "Int32";
        case ColumnType::Int64:
            return "Int64";
        case ColumnType::Float32:
            return "Float32";
        case ColumnType::Float64:
            return "Float64";
        case ColumnType::Bool:
            return "Bool";
        case ColumnType::String:
            return "String";
        case ColumnType::Date:
            return "Date";
        case ColumnType::Timestamp:
            return "Timestamp";
        case ColumnType::Categorical:
            return "Categorical";
        case ColumnType::Decimal:
            return "Decimal";
    }
    return nullptr;
}

}  // namespace

/// The zone a POSIXct value would label a column with, "UTC" when it has none.
extern "C" SEXP ibex_c_posixct_zone(SEXP value_sexp) {
    const auto zone = posixct_zone(value_sexp);
    return Rf_mkString(zone.has_value() ? ibex::zone_name(*zone).c_str() : "UTC");
}

/// Deliberately total: every way this can fail to reach a Known schema returns
/// NULL rather than an error, because the caller's fallback -- assume every
/// column nullable -- is sound for all of them.
extern "C" SEXP ibex_c_session_infer_schema(SEXP session_sexp, SEXP query_sexp, SEXP scalars_sexp) {
    auto session = session_from_sexp(session_sexp);
    if (!session.has_value()) {
        Rf_error("%s", session.error().c_str());
    }
    auto query = scalar_string(query_sexp, "'query'");
    if (!query.has_value()) {
        Rf_error("%s", query.error().c_str());
    }

    // Scalars captured from the R environment (`.env$cutoff`) are supplied at
    // eval time, not bound in the session, so the caller passes them here too.
    const auto captured = build_captured_values_from_r(scalars_sexp);
    if (!captured.has_value()) {
        return R_NilValue;
    }

    const auto schema = (*session)->repl->infer_schema(*query, captured->scalars, captured->series);
    if (!schema.has_value()) {
        return R_NilValue;
    }

    const auto column_count = static_cast<R_xlen_t>(schema->fields().size());
    SEXP out = PROTECT(Rf_allocVector(VECSXP, 3));
    SEXP out_names = PROTECT(Rf_allocVector(STRSXP, 3));
    SET_STRING_ELT(out_names, 0, Rf_mkChar("names"));
    SET_STRING_ELT(out_names, 1, Rf_mkChar("nullable"));
    SET_STRING_ELT(out_names, 2, Rf_mkChar("types"));
    Rf_setAttrib(out, R_NamesSymbol, out_names);

    SEXP names = PROTECT(Rf_allocVector(STRSXP, column_count));
    SEXP nullable = PROTECT(Rf_allocVector(LGLSXP, column_count));
    SEXP types = PROTECT(Rf_allocVector(STRSXP, column_count));
    for (R_xlen_t i = 0; i < column_count; ++i) {
        const auto& field = schema->fields()[static_cast<std::size_t>(i)];
        SET_STRING_ELT(names, i, Rf_mkCharCE(field.name.c_str(), CE_UTF8));
        const auto* type = field.type ? inferred_type_name(*field.type) : nullptr;
        SET_STRING_ELT(types, i, type ? Rf_mkChar(type) : NA_STRING);
        LOGICAL(nullable)[i] = field.non_null() ? FALSE : TRUE;
    }
    SET_VECTOR_ELT(out, 0, names);
    SET_VECTOR_ELT(out, 1, nullable);
    SET_VECTOR_ELT(out, 2, types);
    UNPROTECT(5);
    return out;
}

extern "C" SEXP ibex_c_session_eval_ibex(SEXP session_sexp, SEXP query_sexp, SEXP tables_sexp,
                                         SEXP scalars_sexp) {
    return eval_in_session(session_sexp, query_sexp, false, tables_sexp, scalars_sexp);
}

extern "C" SEXP ibex_c_session_eval_file(SEXP session_sexp, SEXP path_sexp, SEXP tables_sexp,
                                         SEXP scalars_sexp) {
    return eval_in_session(session_sexp, path_sexp, true, tables_sexp, scalars_sexp);
}
// NOLINTEND(cppcoreguidelines-pro-type-vararg)
// NOLINTEND(bugprone-easily-swappable-parameters)
