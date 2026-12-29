// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
//
// Calendar buckets and windows (core/time_grid.hpp): the arithmetic against
// std::chrono, and `resample` and `window` against a direct count of the rows.

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_grid.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <random>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace {

using namespace ibex;
using std::chrono::days;
using std::chrono::months;
using std::chrono::sys_days;
using std::chrono::year_month_day;
using std::chrono::year_month_day_last;

constexpr std::int64_t kDay = kTimestampTicksPerDay;
constexpr std::int64_t kHour = kDay / 24;

auto day_number(int year, unsigned month, unsigned day) -> std::int64_t {
    return sys_days{std::chrono::year{year} / std::chrono::month{month} / std::chrono::day{day}}
        .time_since_epoch()
        .count();
}

/// `trailing_month_edge` for a day, by the calendar of the standard library.
auto edge_by_chrono(std::int64_t day, int back) -> std::int64_t {
    const year_month_day ymd{sys_days{days{day}}};
    const year_month_day moved = ymd - months{back};
    const sys_days edge =
        moved.ok()
            ? sys_days{moved}
            : sys_days{year_month_day_last{moved.year() / moved.month() / std::chrono::last}};
    return edge.time_since_epoch().count();
}

auto execute(const std::string& src, const runtime::TableRegistry& tables,
             const runtime::ExternRegistry* externs = nullptr,
             const runtime::ExecutionContext& exec = {}) -> runtime::Table {
    auto parsed = parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    INFO((lowered.has_value() ? std::string{} : lowered.error().message));
    REQUIRE(lowered.has_value());
    auto result = runtime::interpret(**lowered, tables, nullptr, externs, nullptr, exec);
    INFO((result.has_value() ? std::string{} : result.error()));
    REQUIRE(result.has_value());
    return std::move(*result);
}

template <typename T>
auto values(const runtime::Table& t, const char* name) -> const Column<T>& {
    const auto* column = t.find(name);
    REQUIRE(column != nullptr);
    return std::get<Column<T>>(*column);
}

/// Rows from 2019 to 2025 in time order, dense enough to fill every month, with
/// some at midnight on the first and last days of months.
auto sample_times() -> std::vector<std::int64_t> {
    std::mt19937_64 random(7);
    std::vector<std::int64_t> out;
    const std::int64_t from = day_number(2019, 1, 1);
    const std::int64_t to = day_number(2025, 3, 15);
    for (std::int64_t day = from; day < to; ++day) {
        out.push_back(day * kDay);
        out.push_back((day * kDay) + static_cast<std::int64_t>(random() % kDay));
    }
    std::ranges::sort(out);
    return out;
}

auto timed_table(const std::vector<std::int64_t>& times) -> runtime::Table {
    runtime::Table t;
    Column<Timestamp> ts;
    Column<std::int64_t> v;
    Column<std::string> g;
    for (std::size_t i = 0; i < times.size(); ++i) {
        ts.push_back(Timestamp{times[i]});
        v.push_back(static_cast<std::int64_t>(i));
        g.push_back(i % 3 == 0 ? "a" : "b");
    }
    t.add_column("ts", std::move(ts));
    t.add_column("v", std::move(v));
    t.add_column("g", std::move(g));
    return t;
}

struct Width {
    const char* text;
    int months;
};
constexpr Width kWidths[] = {{"1mo", 1}, {"3mo", 3}, {"5mo", 5}, {"1y", 12}, {"2y", 24}};

}  // namespace

TEST_CASE("time grid: months and trailing edges agree with std::chrono", "[time_grid]") {
    for (const auto width : {1, 2, 3, 5, 12, 24}) {
        const TimeGrid grid(calendar_months(width).count(), kDateTicksPerDay);
        std::int64_t previous_edge = std::numeric_limits<std::int64_t>::min();
        for (std::int64_t day = day_number(1890, 1, 1); day < day_number(2110, 1, 1); ++day) {
            const year_month_day ymd{sys_days{days{day}}};
            const int month = ((static_cast<int>(ymd.year()) - 1970) * 12) +
                              static_cast<int>(static_cast<unsigned>(ymd.month())) - 1;
            const int first = month - (((month % width) + width) % width);
            const auto start = sys_days{std::chrono::year{1970} / 1 / 1 + months{first}};
            const auto end = sys_days{std::chrono::year{1970} / 1 / 1 + months{first + width}};
            const std::int64_t edge = trailing_month_edge(day, -width, kDateTicksPerDay);
            if (grid.start(day) != start.time_since_epoch().count() ||
                grid.end(day) != end.time_since_epoch().count() ||
                edge != edge_by_chrono(day, width) || edge < previous_edge) {
                FAIL("width " << width << ", day " << day);
            }
            previous_edge = edge;
        }
    }
}

TEST_CASE("time grid: a window's edge never moves back within a day either", "[time_grid]") {
    // The 29th at 10:00 and the 30th at 09:00 both have no day in February: with
    // the time of day kept, the later one would reach further back.
    const std::int64_t first =
        trailing_month_edge((day_number(2023, 3, 29) * kDay) + (10 * kHour), -1, kDay);
    const std::int64_t second =
        trailing_month_edge((day_number(2023, 3, 30) * kDay) + (9 * kHour), -1, kDay);
    CHECK(first == second);
    CHECK(first == (day_number(2023, 3, 1) * kDay) - 1);
    // A day that exists keeps its time.
    CHECK(trailing_month_edge((day_number(2023, 2, 15) * kDay) + kHour, -1, kDay) ==
          (day_number(2023, 1, 15) * kDay) + kHour);
}

TEST_CASE("time grid: whole weeks start on Monday, other widths at the epoch", "[time_grid]") {
    const TimeGrid week(7 * kDay, kDay);
    for (std::int64_t day = -1000; day < 1000; ++day) {
        const std::int64_t start = week.start((day * kDay) + (5 * kHour));
        CHECK(std::chrono::weekday{sys_days{days{start / kDay}}} == std::chrono::Monday);
        CHECK(start <= day * kDay);
        CHECK(day * kDay < start + (7 * kDay));
    }
    CHECK(TimeGrid(7, kDateTicksPerDay).start(0) == -3);
    CHECK(TimeGrid(3 * kDay, kDay).start(kDay) == 0);
    CHECK(TimeGrid(kHour, kDay).start(-1) == -kHour);
}

TEST_CASE("time grid: the ends of the Timestamp range do not overflow", "[time_grid]") {
    constexpr auto kMin = std::numeric_limits<std::int64_t>::min();
    constexpr auto kMax = std::numeric_limits<std::int64_t>::max();
    for (const std::int64_t width : {std::int64_t{1}, kHour, 7 * kDay, std::int64_t{-1},
                                     std::int64_t{-12}, std::int64_t{-3420}}) {
        CAPTURE(width);
        const TimeGrid grid(width, kDay);
        CHECK(grid.start(kMin) <= kMin + 1);
        CHECK(grid.start(kMax) <= kMax);
        CHECK(grid.end(kMax) >= grid.start(kMax));
        CHECK(longest_nanos(width) > 0);
        if (width < 0) {
            CHECK(trailing_month_edge(kMin, width, kDay) == kMin);
            CHECK(trailing_month_edge(kMax, width, kDay) < kMax);
        }
    }
}

TEST_CASE("resample by calendar months and years counts each row in its own",
          "[time_grid][resample]") {
    const auto times = sample_times();
    const runtime::TableRegistry tables{{"t", timed_table(times)}};
    for (const auto& width : kWidths) {
        CAPTURE(width.text);
        std::vector<std::pair<std::int64_t, std::int64_t>> expected;  // start, rows
        for (const std::int64_t time : times) {
            const year_month_day ymd{std::chrono::floor<days>(
                std::chrono::sys_time<std::chrono::nanoseconds>{std::chrono::nanoseconds{time}})};
            const int month = ((static_cast<int>(ymd.year()) - 1970) * 12) +
                              static_cast<int>(static_cast<unsigned>(ymd.month())) - 1;
            const auto start = sys_days{std::chrono::year{1970} / 1 / 1 +
                                        months{(month / width.months) * width.months}};
            const std::int64_t nanos = start.time_since_epoch().count() * kDay;
            if (expected.empty() || expected.back().first != nanos) {
                expected.emplace_back(nanos, 0);
            }
            ++expected.back().second;
        }
        const std::string head =
            "as_timeframe(t, \"ts\")[resample " + std::string(width.text) + ", select { ";
        // The ungrouped kernel, serial and split over workers, and the general one.
        runtime::ExecutionContext workers;
        workers.parallel_threads = 4;
        workers.parallel_min_rows = 0;
        workers.parallel_grain = 64;
        const auto serial = execute(head + "n = count(), s = sum(v) }];", tables);
        const auto parallel =
            execute(head + "n = count(), s = sum(v) }];", tables, nullptr, workers);
        const auto general =
            execute(head + "n = count(), m = median(v, default = null) }];", tables);
        for (const auto* out : {&serial, &parallel, &general}) {
            REQUIRE(out->rows() == expected.size());
            for (std::size_t i = 0; i < expected.size(); ++i) {
                REQUIRE(values<Timestamp>(*out, "ts")[i].nanos == expected[i].first);
                REQUIRE(values<std::int64_t>(*out, "n")[i] == expected[i].second);
            }
        }
        // The grouped kernel: the groups of a bucket add up to it.
        const auto grouped = execute(head + "n = count() }, by g];", tables);
        std::vector<std::pair<std::int64_t, std::int64_t>> totals;
        for (std::size_t i = 0; i < grouped.rows(); ++i) {
            const std::int64_t start = values<Timestamp>(grouped, "ts")[i].nanos;
            if (totals.empty() || totals.back().first != start) {
                totals.emplace_back(start, 0);
            }
            totals.back().second += values<std::int64_t>(grouped, "n")[i];
        }
        CHECK(totals == expected);
    }
}

TEST_CASE("windows of calendar months hold the rows after the same day, months before",
          "[time_grid][window]") {
    const auto times = sample_times();
    runtime::Table by_date;
    Column<Date> dates;
    Column<std::int64_t> v;
    for (std::size_t i = 0; i < times.size(); ++i) {
        dates.push_back(Date{static_cast<std::int32_t>(times[i] / kDay)});
        v.push_back(static_cast<std::int64_t>(i));
    }
    by_date.add_column("ts", std::move(dates));
    by_date.add_column("v", std::move(v));
    const runtime::TableRegistry tables{{"t", timed_table(times)}, {"d", by_date}};

    for (const auto& width : kWidths) {
        for (const bool on_dates : {false, true}) {
            for (const bool aligned : {false, true}) {
                CAPTURE(width.text, on_dates, aligned);
                const std::int64_t per_day = on_dates ? kDateTicksPerDay : kDay;
                const TimeGrid grid(-width.months, per_day);
                const std::string source = on_dates ? "d" : "t";
                const std::string clause =
                    "window " + std::string(width.text) + (aligned ? " aligned" : "");
                // rolling_max keeps its own queue, rolling_sum and rolling_mean have
                // a separate loop for windows of a fixed width.
                const auto out =
                    execute("as_timeframe(" + source + ", \"ts\")[" + clause +
                                ", update { n = rolling_count(), s = rolling_sum(v), lo = "
                                "rolling_min(v, default = 0), f = rolling_first(v), m = "
                                "rolling_mean(Float64(v), default = 0.0), w = window_start() }];",
                            tables);
                std::size_t low = 0;
                std::int64_t sum = 0;
                for (std::size_t i = 0; i < times.size(); ++i) {
                    const std::int64_t tick = on_dates ? times[i] / kDay : times[i];
                    const auto inside = [&](std::size_t row) {
                        const std::int64_t other = on_dates ? times[row] / kDay : times[row];
                        return aligned ? other >= grid.start(tick)
                                       : other > trailing_month_edge(tick, -width.months, per_day);
                    };
                    sum += static_cast<std::int64_t>(i);
                    while (!inside(low)) {
                        sum -= static_cast<std::int64_t>(low++);
                    }
                    const auto first = static_cast<std::int64_t>(low);
                    const auto count = static_cast<std::int64_t>(i - low + 1);
                    const std::int64_t bound =
                        on_dates ? values<Date>(out, "ts").size() == 0
                                       ? 0
                                       : std::int64_t{values<Date>(out, "w")[i].days}
                                 : values<Timestamp>(out, "w")[i].nanos;
                    if (values<std::int64_t>(out, "n")[i] != count ||
                        values<std::int64_t>(out, "s")[i] != sum ||
                        values<std::int64_t>(out, "lo")[i] != first ||
                        values<std::int64_t>(out, "f")[i] != first ||
                        values<double>(out, "m")[i] !=
                            static_cast<double>(sum) / static_cast<double>(count) ||
                        bound != (aligned ? grid.start(tick)
                                          : trailing_month_edge(tick, -width.months, per_day))) {
                        FAIL("row " << i);
                    }
                }
            }
        }
    }
}

TEST_CASE("windows of calendar months do not depend on how a group is split",
          "[time_grid][window][parallel]") {
    const runtime::TableRegistry tables{{"t", timed_table(sample_times())}};
    runtime::ExecutionContext workers;
    workers.parallel_threads = 4;
    workers.parallel_min_rows = 0;
    workers.parallel_grain = 64;
    for (const char* query : {"[window 1mo, update { s = rolling_sum(v) }, by g];",
                              "[window 1mo aligned, update { s = rolling_sum(v) }, by g];",
                              "[update { s = rolling_sum(v, 1mo) }, by g];",
                              "[window 1w aligned, update { s = "
                              "rolling_sum(v) }, by g];"}) {
        CAPTURE(query);
        const std::string src = "as_timeframe(t, \"ts\")" + std::string(query);
        const auto serial = execute(src, tables);
        const auto parallel = execute(src, tables, nullptr, workers);
        REQUIRE(serial.rows() == parallel.rows());
        CHECK(std::ranges::equal(values<std::int64_t>(serial, "s"),
                                 values<std::int64_t>(parallel, "s")));
    }
}

TEST_CASE("an aligned window ends on the bar resample makes", "[time_grid][window][resample]") {
    const runtime::TableRegistry tables{{"t", timed_table(sample_times())}};
    for (const char* width : {"1w", "2w", "10d", "1mo", "3mo", "1y"}) {
        CAPTURE(width);
        const auto bars = execute(
            "as_timeframe(t, \"ts\")[resample " + std::string(width) + ", select { s = sum(v) }];",
            tables);
        const auto rows = execute("as_timeframe(t, \"ts\")[window " + std::string(width) +
                                      " aligned, update { s = rolling_sum(v), w = window_start(), "
                                      "e = window_end() }];",
                                  tables);
        std::size_t bar = 0;
        for (std::size_t i = 0; i < rows.rows(); ++i) {
            const bool last = i + 1 == rows.rows() || values<Timestamp>(rows, "w")[i + 1].nanos !=
                                                          values<Timestamp>(rows, "w")[i].nanos;
            REQUIRE(values<Timestamp>(rows, "e")[i].nanos > values<Timestamp>(rows, "ts")[i].nanos);
            if (last) {
                REQUIRE(bar < bars.rows());
                REQUIRE(values<Timestamp>(rows, "w")[i].nanos ==
                        values<Timestamp>(bars, "ts")[bar].nanos);
                REQUIRE(values<std::int64_t>(rows, "s")[i] == values<std::int64_t>(bars, "s")[bar]);
                ++bar;
            }
        }
        CHECK(bar == bars.rows());
    }
}

TEST_CASE("resample by month follows the clock of a zoned time index",
          "[time_grid][resample][timezone]") {
    runtime::Table t;
    // 23:00 on the 31st of January and 01:00 on the 1st of February in New York.
    t.add_column("ts0",
                 Column<Timestamp>{Timestamp{(day_number(2024, 2, 1) * kDay) + (4 * kHour)},
                                   Timestamp{(day_number(2024, 2, 1) * kDay) + (6 * kHour)}});
    t.add_column("v", Column<std::int64_t>{1, 2});
    const auto out = execute(
        "as_timeframe(as_timeframe(t, \"ts0\")[select { ts = in_timezone(ts0, "
        "\"America/New_York\"), v }], \"ts\")[resample 1mo, select { s = sum(v) }];",
        {{"t", t}});
    REQUIRE(out.rows() == 2);
    CHECK(values<Timestamp>(out, "ts")[0].nanos == (day_number(2024, 1, 1) * kDay) + (5 * kHour));
    CHECK(values<Timestamp>(out, "ts")[1].nanos == (day_number(2024, 2, 1) * kDay) + (5 * kHour));
}

TEST_CASE("a stream emits one bar for each week and month", "[time_grid][stream]") {
    // Thursday 2024-02-29 lies within a week and ends a month.
    const std::vector<std::int64_t> ticks{day_number(2024, 2, 27), day_number(2024, 2, 29),
                                          day_number(2024, 3, 1), day_number(2024, 3, 31),
                                          day_number(2024, 4, 1)};
    const auto bars_of = [&](const std::string& width) {
        std::vector<std::int64_t> starts;
        bool sent = false;
        runtime::ExternRegistry registry;
        registry.register_table(
            "ticks",
            [&](const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
                runtime::Table t;
                if (!std::exchange(sent, true)) {
                    Column<Timestamp> ts;
                    for (const std::int64_t day : ticks) {
                        ts.push_back(Timestamp{day * kDay});
                    }
                    t.add_column("ts", std::move(ts));
                    t.set_properties(runtime::TableProperties::time_frame("ts"));
                }
                return runtime::ExternValue{t};
            });
        registry.register_scalar_table_consumer(
            "keep", runtime::ScalarKind::Int,
            [&](const runtime::Table& t,
                const runtime::ExternArgs&) -> std::expected<runtime::ExternValue, std::string> {
                for (const Timestamp start : values<Timestamp>(t, "ts")) {
                    starts.push_back(start.nanos / kDay);
                }
                return runtime::ExternValue{std::int64_t{0}};
            });
        (void)execute(
            "extern fn ticks() -> TimeFrame from \"f.hpp\";\n"
            "extern fn keep(df: DataFrame) -> Int from \"f.hpp\";\n"
            "Stream { source = ticks(), transform = [resample " +
                width + ", select { n = count() }], sink = keep() };",
            {}, &registry);
        return starts;
    };
    CHECK(bars_of("1w") == std::vector<std::int64_t>{day_number(2024, 2, 26),
                                                     day_number(2024, 3, 25),
                                                     day_number(2024, 4, 1)});
    CHECK(bars_of("1mo") == std::vector<std::int64_t>{day_number(2024, 2, 1),
                                                      day_number(2024, 3, 1),
                                                      day_number(2024, 4, 1)});
}

TEST_CASE("a duration of months out of range is an error", "[time_grid][parser]") {
    for (const char* width : {"3421mo", "286y", "99999999999999999999mo"}) {
        auto parsed =
            parser::parse("t[resample " + std::string(width) + ", select { n = count() }];");
        REQUIRE(parsed.has_value());
        CHECK_FALSE(parser::lower(*parsed).has_value());
    }
}
