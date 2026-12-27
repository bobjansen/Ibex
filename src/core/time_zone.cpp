// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/time_zone.hpp>

// `locate_zone` lives here, and it is used under `IBEX_HAS_STD_CHRONO_TIME_ZONES`.
// A tool that prunes includes cannot see into a disabled branch, so this one has
// to survive an include-what-you-use pass run with the macro off.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <deque>
#include <exception>
#include <iterator>
#include <mutex>
#include <optional>
#include <robin_hood.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

// libc++ on macOS does not yet expose chrono's tzdb. Keep the headers for its
// POSIX-backed fallback out of the normal chrono-tzdb configuration so
// include-what-you-use can analyse each configuration independently.
#ifndef IBEX_HAS_STD_CHRONO_TIME_ZONES
#include <filesystem>
#include <limits>
#include <system_error>
#endif

namespace ibex {

/// Names live in a `deque` because its references are stable across growth:
/// `zone_name` hands out a reference that must outlive later interning.
struct ZoneTable {
    std::mutex mutex;
    std::deque<std::string> names;
    robin_hood::unordered_map<std::string, ZoneId> ids;
};

namespace {

/// The table this module reads and writes: its own, or in a plugin the host's.
auto table_slot() -> std::atomic<ZoneTable*>& {
    static ZoneTable own;
    static std::atomic<ZoneTable*> slot{&own};
    return slot;
}

auto table() -> ZoneTable& {
    return *table_slot().load(std::memory_order_acquire);
}

}  // namespace

auto zone_table() noexcept -> ZoneTable* {
    return &table();
}

void bind_zone_table(ZoneTable* host) noexcept {
    table_slot().store(host, std::memory_order_release);
}

auto intern_zone(std::string_view name) -> ZoneId {
    auto& t = table();
    const std::scoped_lock lock(t.mutex);
    std::string key(name);
    if (const auto it = t.ids.find(key); it != t.ids.end()) {
        return it->second;
    }
    if (t.names.size() >= std::size_t{1} << 16U) {
        // 65k distinct zones is not a workload, it is a leak: the table is
        // process-lifetime, so failing loudly beats growing without bound.
        throw std::length_error("time zone table exhausted");
    }
    const auto id = static_cast<ZoneId>(t.names.size());
    t.names.push_back(key);
    t.ids.emplace(std::move(key), id);
    return id;
}

auto zone_name(ZoneId id) -> const std::string& {
    auto& t = table();
    const std::scoped_lock lock(t.mutex);
    const auto index = static_cast<std::size_t>(id);
    if (index >= t.names.size()) {
        throw std::out_of_range("unknown time zone id");
    }
    // Safe to return after unlocking: `deque` never moves an existing element.
    return t.names[index];
}

auto is_known_zone(std::string_view name) -> bool {
#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
    try {
        static_cast<void>(std::chrono::locate_zone(name));
        return true;
    } catch (const std::exception&) {
        return false;
    }
#else
    // macOS's libc++ does not expose chrono's tzdb, but the OS still ships the
    // same IANA database used by localtime(3). Canonicalise before accepting a
    // name: a lexical relative-path check alone would let a symlink beneath the
    // database root escape it.
    if (name.empty() || name.find('\0') != std::string_view::npos) {
        return false;
    }
    const std::filesystem::path relative{std::string(name)};
    if (relative.is_absolute()) {
        return false;
    }
    for (const auto& component : relative) {
        if (component == "..") {
            return false;
        }
    }

    std::error_code error;
    const std::filesystem::path root = std::filesystem::canonical("/usr/share/zoneinfo", error);
    if (error) {
        return false;
    }
    const std::filesystem::path candidate = std::filesystem::canonical(root / relative, error);
    if (error || !std::filesystem::is_regular_file(candidate, error) || error) {
        return false;
    }

    const auto mismatch =
        std::mismatch(root.begin(), root.end(), candidate.begin(), candidate.end());
    return mismatch.first == root.end();
#endif
}

#ifndef IBEX_HAS_STD_CHRONO_TIME_ZONES
namespace {

auto floor_div(std::int64_t value, std::int64_t divisor) -> std::int64_t {
    std::int64_t quotient = value / divisor;
    if (value < 0 && value % divisor != 0) {
        --quotient;
    }
    return quotient;
}

auto gmtime_safe(const std::time_t& value, std::tm& out) -> bool {
#ifdef _WIN32
    return gmtime_s(&out, &value) == 0;
#else
    return gmtime_r(&value, &out) != nullptr;
#endif
}

auto localtime_safe(const std::time_t& value, std::tm& out) -> bool {
#ifdef _WIN32
    return localtime_s(&out, &value) == 0;
#else
    return localtime_r(&value, &out) != nullptr;
#endif
}

auto civil_time_to_utc(std::tm* value) -> std::time_t {
#ifdef _WIN32
    return _mkgmtime64(value);
#else
    return timegm(value);
#endif
}

auto same_civil_time(const std::tm& lhs, const std::tm& rhs) -> bool {
    return lhs.tm_year == rhs.tm_year && lhs.tm_mon == rhs.tm_mon && lhs.tm_mday == rhs.tm_mday &&
           lhs.tm_hour == rhs.tm_hour && lhs.tm_min == rhs.tm_min && lhs.tm_sec == rhs.tm_sec;
}

/// TZ and tzset are process-global, so every with_zone call shares this one
/// lock. It must not be a static local of the template below: each
/// instantiation would get its own mutex, and two callers with different
/// lambdas (local_bucket_start and local_time_to_sys) could then restore TZ
/// under each other mid-conversion.
auto timezone_mutex() -> std::mutex& {
    static std::mutex mutex;
    return mutex;
}

template <typename F>
auto with_zone(std::string_view zone, F&& fn) -> decltype(fn()) {
    // The fallback is used only on platforms whose standard library lacks
    // chrono tzdb; serialising here preserves correctness for concurrent
    // resamples and casts.
    const std::scoped_lock lock(timezone_mutex());
    const char* previous = std::getenv("TZ");
    const std::optional<std::string> saved =
        previous != nullptr ? std::optional<std::string>(previous) : std::nullopt;
#ifdef _WIN32
    _putenv_s("TZ", std::string(zone).c_str());
    _tzset();
#else
    setenv("TZ", std::string(zone).c_str(), 1);
    tzset();
#endif
    auto result = fn();
    if (saved.has_value()) {
#ifdef _WIN32
        _putenv_s("TZ", saved->c_str());
#else
        setenv("TZ", saved->c_str(), 1);
#endif
    } else {
#ifdef _WIN32
        _putenv_s("TZ", "");
#else
        unsetenv("TZ");
#endif
    }
#ifdef _WIN32
    _tzset();
#else
    tzset();
#endif
    return result;
}

}  // namespace

auto local_time_to_sys(std::string_view zone, std::int64_t nanos) -> std::optional<std::int64_t> {
    constexpr std::int64_t nanos_per_second = 1'000'000'000;
    const std::int64_t seconds = floor_div(nanos, nanos_per_second);
    const std::int64_t remainder = nanos - seconds * nanos_per_second;
    const std::time_t wall_seconds = static_cast<std::time_t>(seconds);
    if (static_cast<std::int64_t>(wall_seconds) != seconds) {
        return std::nullopt;
    }
    std::tm wall{};
    if (!gmtime_safe(wall_seconds, wall)) {
        return std::nullopt;
    }

    return with_zone(zone, [&] -> std::optional<std::int64_t> {
        std::optional<std::time_t> earliest;
        for (const int is_dst : {-1, 0, 1}) {
            std::tm candidate = wall;
            candidate.tm_isdst = is_dst;
            const std::time_t instant = std::mktime(&candidate);
            std::tm rendered{};
            if (!localtime_safe(instant, rendered) || !same_civil_time(rendered, wall)) {
                continue;
            }
            if (!earliest.has_value() || instant < *earliest) {
                earliest = instant;
            }
        }
        if (!earliest.has_value()) {
            return std::nullopt;
        }
        const auto instant_seconds = static_cast<std::int64_t>(*earliest);
        if ((instant_seconds > 0 &&
             instant_seconds >
                 (std::numeric_limits<std::int64_t>::max() - remainder) / nanos_per_second) ||
            (instant_seconds < 0 &&
             instant_seconds <
                 (std::numeric_limits<std::int64_t>::min() - remainder) / nanos_per_second)) {
            return std::nullopt;
        }
        return instant_seconds * nanos_per_second + remainder;
    });
}

auto local_day_start(std::string_view zone, std::int64_t nanos) -> std::optional<std::int64_t> {
    if (const auto midnight = local_time_to_sys(zone, nanos)) {
        return midnight;
    }
    constexpr std::int64_t nanos_per_second = 1'000'000'000;
    constexpr std::int64_t day = 86'400;
    const std::int64_t wall = floor_div(nanos, nanos_per_second);
    return with_zone(zone, [&] -> std::optional<std::int64_t> {
        const auto local_seconds = [](std::int64_t instant) -> std::optional<std::int64_t> {
            std::tm local{};
            if (!localtime_safe(static_cast<std::time_t>(instant), local)) {
                return std::nullopt;
            }
            return static_cast<std::int64_t>(civil_time_to_utc(&local));
        };
        // The clock jumps over midnight once, and offsets stay within a day of
        // UTC, so the first instant that reads midnight or later is the jump.
        std::int64_t before = wall - (2 * day);
        std::int64_t after = wall + (2 * day);
        while (after - before > 1) {
            const std::int64_t middle = before + ((after - before) / 2);
            const auto local = local_seconds(middle);
            if (!local.has_value()) {
                return std::nullopt;
            }
            (*local < wall ? before : after) = middle;
        }
        const auto local = local_seconds(after);
        if (!local.has_value() || *local >= wall + day) {
            return std::nullopt;
        }
        return after * nanos_per_second;
    });
}

auto sys_time_to_local(std::string_view zone, std::int64_t nanos) -> std::int64_t {
    constexpr std::int64_t nanos_per_second = 1'000'000'000;
    const std::int64_t seconds = floor_div(nanos, nanos_per_second);
    const std::int64_t remainder = nanos - seconds * nanos_per_second;
    const std::time_t instant = static_cast<std::time_t>(seconds);
    if (static_cast<std::int64_t>(instant) != seconds) {
        return nanos;
    }
    return with_zone(zone, [&] {
        std::tm local{};
        if (!localtime_safe(instant, local)) {
            return nanos;
        }
        const std::time_t civil_seconds = civil_time_to_utc(&local);
        return static_cast<std::int64_t>(civil_seconds) * nanos_per_second + remainder;
    });
}

auto local_bucket_start(std::string_view zone, std::int64_t nanos, std::int64_t duration_nanos)
    -> std::int64_t {
    const std::int64_t local_nanos = sys_time_to_local(zone, nanos);
    const std::int64_t boundary = floor_div(local_nanos, duration_nanos) * duration_nanos;
    // A bucket boundary is normally a valid local time. If a transition skips
    // it, mktime-based conversion below follows chrono::choose::earliest.
    return local_time_to_sys(zone, boundary).value_or(nanos);
}
#endif

void ZoneOffsets::add(std::int64_t begin, std::int64_t end, std::int64_t offset) {
    current_ = {.begin = begin, .end = end, .offset = offset};
    known_.insert(std::ranges::upper_bound(known_, begin, {}, &Interval::begin), current_);
}

auto ZoneOffsets::recall(std::int64_t nanos) -> bool {
    const auto after = std::ranges::upper_bound(known_, nanos, {}, &Interval::begin);
    if (after == known_.begin() || nanos >= std::prev(after)->end) {
        return false;
    }
    current_ = *std::prev(after);
    return true;
}

#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
WallClock::WallClock(ZoneId zone)
    : name_(&zone_name(zone)), zone_(std::chrono::locate_zone(*name_)) {}

auto WallClock::resolve(std::int64_t nanos) -> std::optional<std::int64_t> {
    // `to_sys` with a `choose` resolves a nonexistent local time instead of
    // reporting it, so the classification comes from `get_info` directly. It
    // also avoids exception machinery on the hot path.
    using std::chrono::nanoseconds;
    const auto* zone = static_cast<const std::chrono::time_zone*>(zone_);
    const std::chrono::local_info info =
        zone->get_info(std::chrono::local_time<nanoseconds>{nanoseconds{nanos}});
    if (info.result == std::chrono::local_info::nonexistent) {
        return std::nullopt;
    }
    // `first` is the interval in effect before any transition at this local
    // time, so for an ambiguous reading it is the earlier of the two
    // instants -- the conventional reading of a bare wall clock.
    const std::int64_t offset = nanoseconds{info.first.offset}.count();
    if (info.result == std::chrono::local_info::unique) {
        std::int64_t begin = zone_change_nanos(info.first.begin) + offset;
        const std::int64_t end = zone_change_nanos(info.first.end) + offset;
        // Where the clocks went back into this interval, its first wall clocks were
        // read before as well, and that earlier reading is the one that counts.
        // A whole second back, not a nanosecond: MSVC looks the time up in
        // milliseconds held in a double, where one nanosecond is lost.
        constexpr std::int64_t kSecond = 1'000'000'000;
        const std::int64_t before =
            nanoseconds{zone->get_info(std::chrono::sys_time<nanoseconds>{
                                           nanoseconds{begin - offset - kSecond}})
                            .offset}
                .count();
        begin += std::max<std::int64_t>(before - offset, 0);
        offsets_.add(begin, end, offset);
    }
    return nanos - offset;
}

auto WallClock::resolve_day_start(std::int64_t nanos) -> std::optional<std::int64_t> {
    using std::chrono::nanoseconds;
    using LocalTime = std::chrono::local_time<nanoseconds>;
    const LocalTime midnight{nanoseconds{nanos}};
    const std::chrono::local_info info =
        static_cast<const std::chrono::time_zone*>(zone_)->get_info(midnight);
    if (info.result != std::chrono::local_info::nonexistent) {
        return resolve(nanos);
    }
    const auto transition = info.second.begin.time_since_epoch();
    const LocalTime after{transition + info.second.offset};
    if (std::chrono::floor<std::chrono::days>(after) != midnight) {
        return std::nullopt;
    }
    return nanoseconds{transition}.count();
}

LocalClock::LocalClock(ZoneId zone)
    : name_(&zone_name(zone)), zone_(std::chrono::locate_zone(*name_)) {}

auto LocalClock::resolve(std::int64_t nanos) -> std::int64_t {
    using std::chrono::nanoseconds;
    const std::chrono::sys_info info = static_cast<const std::chrono::time_zone*>(zone_)->get_info(
        std::chrono::sys_time<nanoseconds>{nanoseconds{nanos}});
    const std::int64_t offset = nanoseconds{info.offset}.count();
    offsets_.add(zone_change_nanos(info.begin), zone_change_nanos(info.end), offset);
    return nanos + offset;
}
#else
WallClock::WallClock(ZoneId zone) : name_(&zone_name(zone)) {
    if (!is_known_zone(*name_)) {
        throw std::runtime_error("unknown time zone '" + *name_ + "'");
    }
}

auto WallClock::resolve(std::int64_t nanos) -> std::optional<std::int64_t> {
    return local_time_to_sys(*name_, nanos);
}

auto WallClock::resolve_day_start(std::int64_t nanos) -> std::optional<std::int64_t> {
    return local_day_start(*name_, nanos);
}

LocalClock::LocalClock(ZoneId zone) : name_(&zone_name(zone)) {
    if (!is_known_zone(*name_)) {
        throw std::runtime_error("unknown time zone '" + *name_ + "'");
    }
}

auto LocalClock::resolve(std::int64_t nanos) -> std::int64_t {
    return sys_time_to_local(*name_, nanos);
}
#endif

}  // namespace ibex
