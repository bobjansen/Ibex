// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#include "calendar.hpp"

#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::runtime {

namespace {

using std::chrono::days;
using std::chrono::sys_days;
using std::chrono::year_month_day;

constexpr std::int64_t kNanosPerSecond = 1'000'000'000;
constexpr std::int64_t kNanosPerMinute = 60 * kNanosPerSecond;
constexpr std::int64_t kNanosPerHour = 60 * kNanosPerMinute;
constexpr std::int64_t kNanosPerDay = 24 * kNanosPerHour;
/// The days that a Timestamp holds from midnight to midnight, either way.
constexpr std::int64_t kMaxTimestampDays = 106'750;

constexpr std::array<std::string_view, 12> kMonths{"January",   "February", "March",    "April",
                                                   "May",       "June",     "July",     "August",
                                                   "September", "October",  "November", "December"};
constexpr std::array<std::string_view, 7> kWeekdays{"Monday", "Tuesday",  "Wednesday", "Thursday",
                                                    "Friday", "Saturday", "Sunday"};

auto floor_mod(std::int64_t value, std::int64_t divisor) -> std::int64_t {
    const std::int64_t rest = value % divisor;
    return rest < 0 ? rest + divisor : rest;
}

auto floor_div(std::int64_t value, std::int64_t divisor) -> std::int64_t {
    return (value / divisor) - (value % divisor < 0 ? 1 : 0);
}

auto civil(Date value) -> year_month_day {
    return year_month_day{sys_days{days{value.days}}};
}

auto to_date(year_month_day value) -> Date {
    return Date{static_cast<std::int32_t>(sys_days{value}.time_since_epoch().count())};
}

/// Monday is 0. 1970-01-01 was a Thursday.
auto days_since_monday(Date value) -> std::int64_t {
    return floor_mod(std::int64_t{value.days} + 3, 7);
}

auto at_midnight(Date value) -> std::expected<Timestamp, std::string> {
    if (value.days > kMaxTimestampDays || value.days < -kMaxTimestampDays) {
        return std::unexpected("the result is outside the range of a Timestamp (1677 to 2262)");
    }
    return Timestamp{std::int64_t{value.days} * kNanosPerDay};
}

void append_padded(std::int64_t value, std::size_t width, char fill, std::string& out) {
    if (value < 0) {
        out.push_back('-');
        value = -value;
    }
    const std::string digits = std::to_string(value);
    out.append(width > digits.size() ? width - digits.size() : 0, fill);
    out.append(digits);
}

/// The directives that stand for several others.
auto expansion(char directive) -> std::string_view {
    switch (directive) {
        case 'F':
            return "%Y-%m-%d";
        case 'T':
            return "%H:%M:%S";
        case 'R':
            return "%H:%M";
        case 'D':
            return "%m/%d/%y";
        default:
            return {};
    }
}

constexpr std::string_view kDirectives = "YymdeHIMSpjbhBaAuwVG";

}  // namespace

auto lookup_calendar_function(std::string_view name) -> std::optional<CalendarFunction> {
    constexpr std::array<std::pair<std::string_view, CalendarFunction>, 10> kNames{{
        {"local_time", CalendarFunction::LocalTime},
        {"date_trunc", CalendarFunction::DateTrunc},
        {"strftime", CalendarFunction::Strftime},
        {"add_months", CalendarFunction::AddMonths},
        {"make_date", CalendarFunction::MakeDate},
        {"quarter", CalendarFunction::Quarter},
        {"iso_week", CalendarFunction::IsoWeek},
        {"iso_year", CalendarFunction::IsoYear},
        {"weekday", CalendarFunction::Weekday},
        {"day_of_year", CalendarFunction::DayOfYear},
    }};
    for (const auto& [known, fn] : kNames) {
        if (known == name) {
            return fn;
        }
    }
    return std::nullopt;
}

auto parse_calendar_unit(std::string_view name) -> std::expected<CalendarUnit, std::string> {
    constexpr std::array<std::pair<std::string_view, CalendarUnit>, 8> kUnits{{
        {"second", CalendarUnit::Second},
        {"minute", CalendarUnit::Minute},
        {"hour", CalendarUnit::Hour},
        {"day", CalendarUnit::Day},
        {"week", CalendarUnit::Week},
        {"month", CalendarUnit::Month},
        {"quarter", CalendarUnit::Quarter},
        {"year", CalendarUnit::Year},
    }};
    for (const auto& [known, unit] : kUnits) {
        if (known == name) {
            return unit;
        }
    }
    return std::unexpected("unknown unit '" + std::string(name) +
                           "'; expected second, minute, hour, day, week, month, quarter or year");
}

auto day_of(Timestamp value) -> Date {
    return Date{static_cast<std::int32_t>(floor_div(value.nanos, kNanosPerDay))};
}

auto date_trunc(Date value, CalendarUnit unit) -> std::expected<Date, std::string> {
    switch (unit) {
        case CalendarUnit::Second:
        case CalendarUnit::Minute:
        case CalendarUnit::Hour:
            return std::unexpected("a Date has no unit below the day");
        case CalendarUnit::Day:
            return value;
        case CalendarUnit::Week:
            return Date{static_cast<std::int32_t>(value.days - days_since_monday(value))};
        case CalendarUnit::Month:
        case CalendarUnit::Quarter:
        case CalendarUnit::Year:
            break;
    }
    const year_month_day ymd = civil(value);
    if (unit == CalendarUnit::Month) {
        return Date{value.days - static_cast<std::int32_t>(static_cast<unsigned>(ymd.day())) + 1};
    }
    const unsigned month = static_cast<unsigned>(ymd.month());
    const unsigned first = unit == CalendarUnit::Year ? 1 : (((month - 1) / 3) * 3) + 1;
    return to_date(ymd.year() / std::chrono::month{first} / 1);
}

auto date_trunc(Timestamp value, CalendarUnit unit) -> std::expected<Timestamp, std::string> {
    const std::int64_t size = unit == CalendarUnit::Second   ? kNanosPerSecond
                              : unit == CalendarUnit::Minute ? kNanosPerMinute
                              : unit == CalendarUnit::Hour   ? kNanosPerHour
                                                             : 0;
    if (size > 0) {
        const std::int64_t rest = floor_mod(value.nanos, size);
        if (value.nanos < -kMaxTimestampDays * kNanosPerDay) {
            return at_midnight(Date{-kMaxTimestampDays - 1});
        }
        return Timestamp{value.nanos - rest};
    }
    const auto day = date_trunc(day_of(value), unit);
    if (!day) {
        return std::unexpected(day.error());
    }
    return at_midnight(*day);
}

auto add_months(Date value, std::int64_t months) -> std::expected<Date, std::string> {
    // Further than any Date reaches, and safe to add.
    constexpr std::int64_t kMaxMonths = std::int64_t{12} * 60'000;
    const year_month_day ymd = civil(value);
    const std::int64_t month = months > kMaxMonths || months < -kMaxMonths
                                   ? 0
                                   : (std::int64_t{static_cast<int>(ymd.year())} * 12) +
                                         static_cast<unsigned>(ymd.month()) - 1 + months;
    const std::int64_t year = floor_div(month, 12);
    if (months > kMaxMonths || months < -kMaxMonths || year < -32767 || year > 32767) {
        return std::unexpected("the result is outside the range of a Date");
    }
    const std::chrono::year_month target{
        std::chrono::year{static_cast<int>(year)},
        std::chrono::month{static_cast<unsigned>(floor_mod(month, 12)) + 1}};
    const std::chrono::day last = (target / std::chrono::last).day();
    return to_date(target / (ymd.day() < last ? ymd.day() : last));
}

auto add_months(Timestamp value, std::int64_t months) -> std::expected<Timestamp, std::string> {
    const auto day = add_months(day_of(value), months);
    if (!day) {
        return std::unexpected(day.error());
    }
    auto moved = at_midnight(*day);
    if (moved) {
        moved->nanos += floor_mod(value.nanos, kNanosPerDay);
    }
    return moved;
}

auto make_date(std::int64_t year, std::int64_t month, std::int64_t day) -> std::optional<Date> {
    if (year < -32767 || year > 32767 || month < 1 || month > 12 || day < 1 || day > 31) {
        return std::nullopt;
    }
    const year_month_day ymd{std::chrono::year{static_cast<int>(year)},
                             std::chrono::month{static_cast<unsigned>(month)},
                             std::chrono::day{static_cast<unsigned>(day)}};
    return ymd.ok() ? std::optional{to_date(ymd)} : std::nullopt;
}

auto calendar_part(CalendarFunction part, Date value) -> std::int64_t {
    if (part == CalendarFunction::Weekday) {
        return days_since_monday(value) + 1;
    }
    // An ISO week belongs to the year of its Thursday.
    const bool iso = part == CalendarFunction::IsoWeek || part == CalendarFunction::IsoYear;
    const Date day =
        iso ? Date{static_cast<std::int32_t>(value.days - days_since_monday(value) + 3)} : value;
    const year_month_day ymd = civil(day);
    if (part == CalendarFunction::Quarter) {
        return ((static_cast<unsigned>(ymd.month()) - 1) / 3) + 1;
    }
    if (part == CalendarFunction::IsoYear) {
        return static_cast<int>(ymd.year());
    }
    const std::int64_t in_year =
        std::int64_t{day.days} - to_date(ymd.year() / std::chrono::January / 1).days;
    return iso ? (in_year / 7) + 1 : in_year + 1;
}

auto TimeFormat::parse(std::string_view format) -> std::expected<TimeFormat, std::string> {
    TimeFormat out;
    const auto literal = [&out](std::string_view text) {
        if (out.pieces_.empty() || out.pieces_.back().directive != 0) {
            out.pieces_.push_back({.directive = 0, .text = {}});
        }
        out.pieces_.back().text.append(text);
    };
    for (std::size_t at = 0; at < format.size(); ++at) {
        if (format[at] != '%') {
            literal(format.substr(at, 1));
            continue;
        }
        const char directive = ++at < format.size() ? format[at] : '\0';
        if (directive == '%') {
            literal("%");
        } else if (const auto parts = expansion(directive); !parts.empty()) {
            auto expanded = parse(parts);
            for (auto& piece : expanded->pieces_) {
                if (piece.directive == 0) {
                    literal(piece.text);
                } else {
                    out.pieces_.push_back(std::move(piece));
                }
            }
        } else if (directive != '\0' && kDirectives.contains(directive)) {
            out.pieces_.push_back({.directive = directive, .text = {}});
        } else {
            return std::unexpected("unsupported directive '%" +
                                   std::string(directive == '\0' ? 0 : 1, directive) +
                                   "' in the format");
        }
    }
    return out;
}

void TimeFormat::append(Date value, std::string& out) const {
    append(value, 0, out);
}

void TimeFormat::append(Timestamp value, std::string& out) const {
    append(day_of(value), floor_mod(value.nanos, kNanosPerDay) / kNanosPerSecond, out);
}

void TimeFormat::append(Date day, std::int64_t second_of_day, std::string& out) const {
    const year_month_day ymd = civil(day);
    const int year = static_cast<int>(ymd.year());
    const unsigned month = static_cast<unsigned>(ymd.month());
    const std::int64_t hour = second_of_day / 3600;
    const auto weekday = static_cast<std::size_t>(days_since_monday(day));
    for (const auto& piece : pieces_) {
        switch (piece.directive) {
            case 'Y':
                append_padded(year, 4, '0', out);
                break;
            case 'y':
                append_padded(floor_mod(year, 100), 2, '0', out);
                break;
            case 'm':
                append_padded(month, 2, '0', out);
                break;
            case 'd':
                append_padded(static_cast<unsigned>(ymd.day()), 2, '0', out);
                break;
            case 'e':
                append_padded(static_cast<unsigned>(ymd.day()), 2, ' ', out);
                break;
            case 'H':
                append_padded(hour, 2, '0', out);
                break;
            case 'I':
                append_padded(hour % 12 == 0 ? 12 : hour % 12, 2, '0', out);
                break;
            case 'M':
                append_padded(second_of_day / 60 % 60, 2, '0', out);
                break;
            case 'S':
                append_padded(second_of_day % 60, 2, '0', out);
                break;
            case 'p':
                out.append(hour < 12 ? "AM" : "PM");
                break;
            case 'j':
                append_padded(calendar_part(CalendarFunction::DayOfYear, day), 3, '0', out);
                break;
            case 'b':
            case 'h':
                out.append(kMonths[month - 1].substr(0, 3));
                break;
            case 'B':
                out.append(kMonths[month - 1]);
                break;
            case 'a':
                out.append(kWeekdays[weekday].substr(0, 3));
                break;
            case 'A':
                out.append(kWeekdays[weekday]);
                break;
            case 'u':
                append_padded(static_cast<std::int64_t>(weekday) + 1, 1, '0', out);
                break;
            case 'w':
                append_padded((static_cast<std::int64_t>(weekday) + 1) % 7, 1, '0', out);
                break;
            case 'V':
                append_padded(calendar_part(CalendarFunction::IsoWeek, day), 2, '0', out);
                break;
            case 'G':
                append_padded(calendar_part(CalendarFunction::IsoYear, day), 4, '0', out);
                break;
            default:
                out.append(piece.text);
                break;
        }
    }
}

auto eval_calendar_function(CalendarFunction fn, const std::vector<ScalarValue>& args)
    -> std::expected<ScalarValue, std::string> {
    if (fn == CalendarFunction::MakeDate) {
        if (std::ranges::any_of(
                args, [](const auto& arg) { return std::holds_alternative<NullScalar>(arg); })) {
            return ScalarValue{NullScalar{ScalarKind::Date}};
        }
        const auto date =
            make_date(std::get<std::int64_t>(args[0]), std::get<std::int64_t>(args[1]),
                      std::get<std::int64_t>(args[2]));
        return date ? ScalarValue{*date} : ScalarValue{NullScalar{ScalarKind::Date}};
    }
    const auto on_value = [&](auto value) -> std::expected<ScalarValue, std::string> {
        const auto boxed = [](auto result) -> std::expected<ScalarValue, std::string> {
            if (!result) {
                return std::unexpected(std::move(result.error()));
            }
            return ScalarValue{*result};
        };
        switch (fn) {
            case CalendarFunction::DateTrunc: {
                const auto unit = parse_calendar_unit(std::get<std::string>(args[1]));
                if (!unit) {
                    return std::unexpected(unit.error());
                }
                return boxed(date_trunc(value, *unit));
            }
            case CalendarFunction::AddMonths:
                return boxed(add_months(value, std::get<std::int64_t>(args[1])));
            case CalendarFunction::Strftime: {
                const auto format = TimeFormat::parse(std::get<std::string>(args[1]));
                if (!format) {
                    return std::unexpected(format.error());
                }
                std::string text;
                format->append(value, text);
                return ScalarValue{std::move(text)};
            }
            default:
                if constexpr (std::is_same_v<decltype(value), Date>) {
                    return ScalarValue{calendar_part(fn, value)};
                } else {
                    return ScalarValue{calendar_part(fn, day_of(value))};
                }
        }
    };
    if (const auto* date = std::get_if<Date>(&args.front())) {
        return on_value(*date);
    }
    const auto stamp = std::get<Timestamp>(args[0]);
    if (fn == CalendarFunction::LocalTime) {
        const auto& zone = std::get<std::string>(args[1]);
        if (!is_known_zone(zone)) {
            return std::unexpected("unknown time zone '" + zone + "'");
        }
        return ScalarValue{Timestamp{LocalClock(intern_zone(zone)).wall(stamp.nanos)}};
    }
    return on_value(stamp);
}

}  // namespace ibex::runtime
