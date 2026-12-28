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
/// Those that a text can be read by.
constexpr std::string_view kReadDirectives = "YymdeHIMSpjbhB";

/// The pieces of a format, of which `known` are the directives. The shorthands
/// are written out.
auto format_pieces(std::string_view format, std::string_view known)
    -> std::expected<std::vector<FormatPiece>, std::string> {
    std::vector<FormatPiece> out;
    const auto literal = [&out](std::string_view text) {
        if (out.empty() || out.back().directive != 0) {
            out.push_back({.directive = 0, .text = {}});
        }
        out.back().text.append(text);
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
            auto expanded = format_pieces(parts, known);
            for (auto& piece : *expanded) {
                if (piece.directive == 0) {
                    literal(piece.text);
                } else {
                    out.push_back(std::move(piece));
                }
            }
        } else if (directive != '\0' && known.contains(directive)) {
            out.push_back({.directive = directive, .text = {}});
        } else {
            return std::unexpected("unsupported directive '%" +
                                   std::string(directive == '\0' ? 0 : 1, directive) +
                                   "' in the format");
        }
    }
    return out;
}

auto is_space(char c) -> bool {
    return c == ' ' || (c >= '\t' && c <= '\r');
}

auto is_digit(char c) -> bool {
    return c >= '0' && c <= '9';
}

auto lower(char c) -> char {
    return c >= 'A' && c <= 'Z' ? static_cast<char>(c - 'A' + 'a') : c;
}

/// The text that is left to read.
class TextCursor {
   public:
    explicit TextCursor(std::string_view text) : rest_(text) {}

    [[nodiscard]] auto rest() const -> std::string_view { return rest_; }

    void skip_spaces() {
        while (!rest_.empty() && is_space(rest_.front())) {
            rest_.remove_prefix(1);
        }
    }

    /// A number up to `most`, after any spaces. It takes as many digits as there
    /// are, up to `width`.
    auto number(int width, int most) -> std::optional<int> {
        skip_spaces();
        if (rest_.empty() || !is_digit(rest_.front())) {
            return std::nullopt;
        }
        int value = 0;
        do {
            value = (value * 10) + (rest_.front() - '0');
            rest_.remove_prefix(1);
        } while (--width > 0 && !rest_.empty() && is_digit(rest_.front()));
        return value <= most ? std::optional{value} : std::nullopt;
    }

    /// `word`, in any case.
    auto accept(std::string_view word) -> bool {
        if (rest_.size() < word.size() ||
            !std::ranges::equal(rest_.substr(0, word.size()), word,
                                [](char a, char b) { return lower(a) == lower(b); })) {
            return false;
        }
        rest_.remove_prefix(word.size());
        return true;
    }

    /// The month whose name comes next, in full or its first three letters.
    auto month() -> std::optional<int> {
        for (std::size_t at = 0; at < kMonths.size(); ++at) {
            if (accept(kMonths[at]) || accept(kMonths[at].substr(0, 3))) {
                return static_cast<int>(at) + 1;
            }
        }
        return std::nullopt;
    }

    /// The nanoseconds of a fraction such as `.25`, or 0 if there is none.
    /// Digits past the ninth are dropped.
    auto fraction() -> std::int64_t {
        if (rest_.size() < 2 || rest_.front() != '.' || !is_digit(rest_[1])) {
            return 0;
        }
        rest_.remove_prefix(1);
        std::int64_t nanos = 0;
        for (std::int64_t unit = kNanosPerSecond / 10; !rest_.empty() && is_digit(rest_.front());
             unit /= 10) {
            nanos += unit * (rest_.front() - '0');
            rest_.remove_prefix(1);
        }
        return nanos;
    }

    /// Literal text of a format. A space there is any number of them here.
    auto literal(std::string_view text) -> bool {
        return std::ranges::all_of(text, [this](char c) {
            if (is_space(c)) {
                skip_spaces();
                return true;
            }
            if (rest_.empty() || rest_.front() != c) {
                return false;
            }
            rest_.remove_prefix(1);
            return true;
        });
    }

   private:
    std::string_view rest_;
};

}  // namespace

auto lookup_calendar_function(std::string_view name) -> std::optional<CalendarFunction> {
    constexpr std::array<std::pair<std::string_view, CalendarFunction>, 14> kNames{{
        {"local_time", CalendarFunction::LocalTime},
        {"date_trunc", CalendarFunction::DateTrunc},
        {"strftime", CalendarFunction::Strftime},
        {"add_months", CalendarFunction::AddMonths},
        {"make_date", CalendarFunction::MakeDate},
        {"parse_date", CalendarFunction::ParseDate},
        {"parse_timestamp", CalendarFunction::ParseTimestamp},
        {"__ibex_r_parse_date", CalendarFunction::RParseDate},
        {"__ibex_r_parse_timestamp", CalendarFunction::RParseTimestamp},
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
    auto pieces = format_pieces(format, kDirectives);
    if (!pieces) {
        return std::unexpected(std::move(pieces.error()));
    }
    TimeFormat out;
    out.pieces_ = std::move(*pieces);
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

auto reads_time_text(CalendarFunction fn) -> bool {
    return fn == CalendarFunction::ParseDate || fn == CalendarFunction::ParseTimestamp ||
           fn == CalendarFunction::RParseDate || fn == CalendarFunction::RParseTimestamp;
}

auto TimeReader::parse(CalendarFunction fn, std::string_view format)
    -> std::expected<TimeReader, std::string> {
    auto pieces = format_pieces(format, kReadDirectives);
    if (!pieces) {
        return std::unexpected(std::move(pieces.error()));
    }
    const auto has = [&](std::string_view any_of) {
        return std::ranges::any_of(*pieces, [&](const FormatPiece& piece) {
            return piece.directive != 0 && any_of.contains(piece.directive);
        });
    };
    if (!has("Yy") || !(has("j") || (has("mbhB") && has("de")))) {
        return std::unexpected("the format must name the year, month and day");
    }
    if (has("I") != has("p")) {
        return std::unexpected("%I and %p go together in the format");
    }
    TimeReader out;
    out.pieces_ = std::move(*pieces);
    out.open_ended_ = fn == CalendarFunction::RParseDate || fn == CalendarFunction::RParseTimestamp;
    return out;
}

auto TimeReader::read(std::string_view text) const -> std::optional<Moment> {
    TextCursor cursor(text);
    int year = 0;
    int month = 0;
    int day = 0;
    int day_of_year = 0;
    int hour = 0;
    int minute = 0;
    int second = 0;
    std::int64_t fraction = 0;
    bool afternoon = false;
    bool twelve_hours = false;
    const auto number = [&cursor](int& field, int width, int least, int most) {
        const auto value = cursor.number(width, most);
        field = value.value_or(0);
        return value.has_value() && field >= least;
    };
    for (const auto& piece : pieces_) {
        bool matched = true;
        switch (piece.directive) {
            case 'Y':
                matched = number(year, 4, 0, 9999);
                break;
            case 'y':
                // As in C: 69 to 99 are in the last century.
                matched = number(year, 2, 0, 99);
                year += year < 69 ? 2000 : 1900;
                break;
            case 'm':
                matched = number(month, 2, 1, 12);
                break;
            case 'b':
            case 'h':
            case 'B':
                month = cursor.month().value_or(0);
                matched = month > 0;
                break;
            case 'd':
            case 'e':
                matched = number(day, 2, 1, 31);
                break;
            case 'j':
                matched = number(day_of_year, 3, 1, 366);
                break;
            case 'H':
                matched = number(hour, 2, 0, 24);
                break;
            case 'I':
                matched = number(hour, 2, 1, 12);
                twelve_hours = true;
                break;
            case 'M':
                matched = number(minute, 2, 0, 59);
                break;
            case 'S':
                // 60 is a leap second.
                matched = number(second, 2, 0, 60);
                if (!open_ended_) {
                    fraction = cursor.fraction();
                }
                break;
            case 'p':
                afternoon = cursor.accept("PM");
                matched = afternoon || cursor.accept("AM");
                break;
            default:
                matched = cursor.literal(piece.text);
                break;
        }
        if (!matched) {
            return std::nullopt;
        }
    }
    if (!open_ended_ && !cursor.rest().empty()) {
        return std::nullopt;
    }
    if (twelve_hours) {
        hour = (hour % 12) + (afternoon ? 12 : 0);
    }
    // 24:00 is the midnight that ends the day.
    if (hour == 24 && (minute != 0 || second != 0 || fraction != 0)) {
        return std::nullopt;
    }
    auto date = month > 0 && day > 0 ? make_date(year, month, day) : make_date(year, 1, 1);
    if (date && (month == 0 || day == 0)) {
        date->days += day_of_year - 1;
        if (static_cast<int>(civil(*date).year()) != year) {
            return std::nullopt;
        }
    }
    if (!date) {
        return std::nullopt;
    }
    if (hour == 24) {
        ++date->days;
        hour = 0;
    }
    // A leap second at the end of a day still belongs to that day.
    return Moment{.day = *date,
                  .nanos = (hour * kNanosPerHour) + (minute * kNanosPerMinute) +
                           (second * kNanosPerSecond) + fraction};
}

auto TimeReader::date(std::string_view text) const -> std::optional<Date> {
    const auto moment = read(text);
    return moment ? std::optional{moment->day} : std::nullopt;
}

auto TimeReader::timestamp(std::string_view text) const -> std::optional<Timestamp> {
    const auto moment = read(text);
    if (!moment) {
        return std::nullopt;
    }
    const auto midnight = at_midnight(moment->day);
    return midnight ? std::optional{Timestamp{midnight->nanos + moment->nanos}} : std::nullopt;
}

auto eval_calendar_function(CalendarFunction fn, const std::vector<ScalarValue>& args)
    -> std::expected<ScalarValue, std::string> {
    const bool gives_time =
        fn == CalendarFunction::ParseTimestamp || fn == CalendarFunction::RParseTimestamp;
    if ((fn == CalendarFunction::MakeDate || reads_time_text(fn)) &&
        std::ranges::any_of(
            args, [](const auto& arg) { return std::holds_alternative<NullScalar>(arg); })) {
        return ScalarValue{NullScalar{gives_time ? ScalarKind::Timestamp : ScalarKind::Date}};
    }
    if (fn == CalendarFunction::MakeDate) {
        const auto date =
            make_date(std::get<std::int64_t>(args[0]), std::get<std::int64_t>(args[1]),
                      std::get<std::int64_t>(args[2]));
        return date ? ScalarValue{*date} : ScalarValue{NullScalar{ScalarKind::Date}};
    }
    if (reads_time_text(fn)) {
        const auto reader = TimeReader::parse(fn, std::get<std::string>(args[1]));
        if (!reader) {
            return std::unexpected(reader.error());
        }
        const auto& text = std::get<std::string>(args[0]);
        if (!gives_time) {
            const auto date = reader->date(text);
            return date ? ScalarValue{*date} : ScalarValue{NullScalar{ScalarKind::Date}};
        }
        const auto time = reader->timestamp(text);
        return time ? ScalarValue{*time} : ScalarValue{NullScalar{ScalarKind::Timestamp}};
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
