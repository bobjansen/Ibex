// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <chrono>
#include <cstdint>
#include <limits>

/// The arithmetic of time buckets and windows, over a tick count since 1970:
/// nanoseconds for a Timestamp, days for a Date.
///
/// A width is one Int64. Above zero it is a number of ticks. Below zero it is a
/// number of calendar months, negated: a month has no length in ticks, and code
/// that does not know of months takes the width for an invalid one and says so,
/// rather than computing with the wrong length.
namespace ibex {

/// The ticks in a day of a Timestamp, in nanoseconds, and of a Date.
inline constexpr std::int64_t kTimestampTicksPerDay = 86'400'000'000'000;
inline constexpr std::int64_t kDateTicksPerDay = 1;

/// `count` calendar months (a year is twelve), as a duration of the IR.
[[nodiscard]] constexpr auto calendar_months(std::int64_t count) -> std::chrono::nanoseconds {
    return std::chrono::nanoseconds{-count};
}

[[nodiscard]] constexpr auto is_calendar_width(std::int64_t width) -> bool {
    return width < 0;
}

/// A width in nanoseconds as one in ticks of `ticks_per_day` a day. Below one
/// tick it is 0.
[[nodiscard]] constexpr auto width_in_ticks(std::int64_t nanos, std::int64_t ticks_per_day)
    -> std::int64_t {
    return is_calendar_width(nanos) ? nanos : nanos / (kTimestampTicksPerDay / ticks_per_day);
}

/// No window of this width reaches further back than this many nanoseconds.
[[nodiscard]] constexpr auto longest_nanos(std::int64_t width) -> std::int64_t {
    constexpr std::int64_t kLongestMonth = 31 * kTimestampTicksPerDay;
    if (!is_calendar_width(width)) {
        return width;
    }
    return width < -(std::numeric_limits<std::int64_t>::max() / kLongestMonth)
               ? std::numeric_limits<std::int64_t>::max()
               : -width * kLongestMonth;
}

namespace time_grid_detail {

[[nodiscard]] constexpr auto floor_div(std::int64_t value, std::int64_t divisor) -> std::int64_t {
    return (value / divisor) - (value % divisor < 0 ? 1 : 0);
}

[[nodiscard]] constexpr auto floor_mod(std::int64_t value, std::int64_t divisor) -> std::int64_t {
    const std::int64_t rest = value % divisor;
    return rest < 0 ? rest + divisor : rest;
}

/// Days since 1970-01-01 of the first of a month, itself counted from January
/// 1970. The calendar of `std::chrono::year_month_day`, without its limit to
/// the years below 32768: a Date reaches further.
[[nodiscard]] constexpr auto first_day_of(std::int64_t month) -> std::int64_t {
    // Years that begin in March end with the leap day.
    const std::int64_t from_march = month + (std::int64_t{1970} * 12) - 2;
    const std::int64_t year = floor_div(from_march, 12);
    const std::int64_t days_before_month = ((153 * floor_mod(from_march, 12)) + 2) / 5;
    return (365 * year) + floor_div(year, 4) - floor_div(year, 100) + floor_div(year, 400) +
           days_before_month - 719'468;
}

/// The month that holds a day, both counted from January 1970.
[[nodiscard]] constexpr auto month_of(std::int64_t day) -> std::int64_t {
    // 400 years are 146097 days: the estimate is off by one month at most.
    std::int64_t month = floor_div(day * 4800, 146'097);
    while (first_day_of(month) > day) {
        --month;
    }
    while (first_day_of(month + 1) <= day) {
        ++month;
    }
    return month;
}

/// `days` in ticks, held at the ends of the Int64 range.
[[nodiscard]] constexpr auto ticks_of(std::int64_t days, std::int64_t ticks_per_day)
    -> std::int64_t {
    constexpr auto kMin = std::numeric_limits<std::int64_t>::min();
    constexpr auto kMax = std::numeric_limits<std::int64_t>::max();
    if (days >= kMax / ticks_per_day) {
        return kMax;
    }
    if (days <= kMin / ticks_per_day) {
        return kMin;
    }
    return days * ticks_per_day;
}

}  // namespace time_grid_detail

/// The grid of a `resample` and of an `aligned` window. Buckets are counted from
/// 1970-01-01, those of whole weeks from the Monday after it, so that a week
/// begins on Monday, and those of months from January 1970, so that three months
/// are a quarter and twelve a year.
class TimeGrid {
   public:
    constexpr TimeGrid() = default;
    constexpr TimeGrid(std::int64_t width, std::int64_t ticks_per_day)
        : width_(width),
          ticks_per_day_(ticks_per_day),
          anchor_(width > 0 && width % (7 * ticks_per_day) == 0 ? 4 * ticks_per_day : 0) {}

    /// The start of the bucket that holds `tick`.
    [[nodiscard]] constexpr auto start(std::int64_t tick) const -> std::int64_t {
        if (is_calendar_width(width_)) {
            return month_start(bucket_month(tick));
        }
        std::int64_t rest = time_grid_detail::floor_mod(tick, width_) - anchor_;
        if (rest < 0) {
            rest += width_;
        }
        constexpr auto kMin = std::numeric_limits<std::int64_t>::min();
        return tick < kMin + rest ? kMin : tick - rest;
    }

    /// The start of the bucket after the one that holds `tick`.
    [[nodiscard]] constexpr auto end(std::int64_t tick) const -> std::int64_t {
        if (is_calendar_width(width_)) {
            return month_start(bucket_month(tick) - width_);
        }
        const std::int64_t begin = start(tick);
        constexpr auto kMax = std::numeric_limits<std::int64_t>::max();
        return begin > kMax - width_ ? kMax : begin + width_;
    }

   private:
    [[nodiscard]] constexpr auto bucket_month(std::int64_t tick) const -> std::int64_t {
        const std::int64_t month =
            time_grid_detail::month_of(time_grid_detail::floor_div(tick, ticks_per_day_));
        return month - time_grid_detail::floor_mod(month, -width_);
    }

    [[nodiscard]] constexpr auto month_start(std::int64_t month) const -> std::int64_t {
        return time_grid_detail::ticks_of(time_grid_detail::first_day_of(month), ticks_per_day_);
    }

    std::int64_t width_ = 1;
    std::int64_t ticks_per_day_ = 1;
    std::int64_t anchor_ = 0;
};

/// The excluded left edge of the trailing window of a calendar `width` that ends
/// at a tick: the same day and time that many months before. A month without that
/// day gives its last instant, so a window that ends on the 31st of March holds
/// all of March, and a later row never has an earlier edge.
///
/// It keeps the month of the last tick: rows in time order share one for long.
class TrailingMonths {
   public:
    constexpr TrailingMonths(std::int64_t width, std::int64_t ticks_per_day)
        : month_(-1, ticks_per_day), width_(width), ticks_per_day_(ticks_per_day) {}

    [[nodiscard]] constexpr auto edge(std::int64_t tick) -> std::int64_t {
        if (tick < begin_ || tick >= end_) {
            move_to(tick);
        }
        const std::int64_t into = tick - begin_;
        return into < target_length_ ? target_ + into : target_ + target_length_ - 1;
    }

   private:
    constexpr void move_to(std::int64_t tick) {
        using time_grid_detail::first_day_of;
        using time_grid_detail::ticks_of;
        begin_ = month_.start(tick);
        end_ = month_.end(tick);
        const std::int64_t month =
            time_grid_detail::month_of(time_grid_detail::floor_div(tick, ticks_per_day_)) + width_;
        target_ = ticks_of(first_day_of(month), ticks_per_day_);
        // At least one tick, where the start is held at the end of the range.
        target_length_ = ticks_of(first_day_of(month + 1), ticks_per_day_) - target_;
        target_length_ = target_length_ > 0 ? target_length_ : 1;
    }

    TimeGrid month_;
    std::int64_t width_;
    std::int64_t ticks_per_day_;
    std::int64_t begin_ = 0;
    std::int64_t end_ = 0;  // no tick is in [0, 0), so the first one moves it
    std::int64_t target_ = 0;
    std::int64_t target_length_ = 1;
};

[[nodiscard]] constexpr auto trailing_month_edge(std::int64_t tick, std::int64_t width,
                                                 std::int64_t ticks_per_day) -> std::int64_t {
    return TrailingMonths(width, ticks_per_day).edge(tick);
}

}  // namespace ibex
