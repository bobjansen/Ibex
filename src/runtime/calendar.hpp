// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#pragma once

#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>

#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace ibex::runtime {

/// The calendar functions beyond year() and its like. All of them read a
/// Timestamp on the UTC clock; `local_time` gives them another one.
enum class CalendarFunction : std::uint8_t {
    LocalTime,  // local_time(ts, "Zone")
    DateTrunc,  // date_trunc(t, "unit")
    Strftime,   // strftime(t, "format")
    AddMonths,  // add_months(t, n)
    MakeDate,   // make_date(year, month, day)
    Quarter,
    IsoWeek,
    IsoYear,
    Weekday,
    DayOfYear,
};

[[nodiscard]] auto lookup_calendar_function(std::string_view name)
    -> std::optional<CalendarFunction>;

/// The units of date_trunc().
enum class CalendarUnit : std::uint8_t { Second, Minute, Hour, Day, Week, Month, Quarter, Year };

/// The unit with that name, or an error that lists them.
[[nodiscard]] auto parse_calendar_unit(std::string_view name)
    -> std::expected<CalendarUnit, std::string>;

/// The start of the unit that holds `value`. A week starts on Monday. A Date has
/// no unit below the day; a Timestamp has no start before the year 1678. Both
/// are errors.
[[nodiscard]] auto date_trunc(Date value, CalendarUnit unit) -> std::expected<Date, std::string>;
[[nodiscard]] auto date_trunc(Timestamp value, CalendarUnit unit)
    -> std::expected<Timestamp, std::string>;

/// `value` moved by `months`, to the last day of the month where that is shorter.
[[nodiscard]] auto add_months(Date value, std::int64_t months) -> std::expected<Date, std::string>;
[[nodiscard]] auto add_months(Timestamp value, std::int64_t months)
    -> std::expected<Timestamp, std::string>;

/// The date of a year, month and day; nullopt if there is none.
[[nodiscard]] auto make_date(std::int64_t year, std::int64_t month, std::int64_t day)
    -> std::optional<Date>;

/// Quarter, IsoWeek, IsoYear, Weekday (Monday is 1) or DayOfYear of a day.
[[nodiscard]] auto calendar_part(CalendarFunction part, Date value) -> std::int64_t;

/// The day a Timestamp falls on.
[[nodiscard]] auto day_of(Timestamp value) -> Date;

/// A format for strftime(), read once.
class TimeFormat {
   public:
    /// An error if the format holds a directive that is not supported.
    [[nodiscard]] static auto parse(std::string_view format)
        -> std::expected<TimeFormat, std::string>;

    void append(Date value, std::string& out) const;
    void append(Timestamp value, std::string& out) const;

   private:
    /// A directive, or with 0 the literal text.
    struct Piece {
        char directive;
        std::string text;
    };
    void append(Date day, std::int64_t second_of_day, std::string& out) const;

    std::vector<Piece> pieces_;
};

/// The function on one row. Only make_date() takes a null, and gives one back.
[[nodiscard]] auto eval_calendar_function(CalendarFunction fn, const std::vector<ScalarValue>& args)
    -> std::expected<ScalarValue, std::string>;

}  // namespace ibex::runtime
