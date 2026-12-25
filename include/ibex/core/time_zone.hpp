// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/core/decimal.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace ibex {

/// An interned IANA time zone name, e.g. "America/New_York".
///
/// Interned rather than stored inline for two reasons. The obvious one is size:
/// a zone rides on every `Column<T>`, and `std::optional<std::string>` is 40
/// bytes against this one's 4. The less obvious one is allocation --
/// "America/New_York" is 16 characters and libstdc++'s small-string capacity is
/// 15, so an inline zone name heap-allocates on *every copy of the column*, and
/// chunked execution copies columns per chunk.
///
/// Zones are few, repeated across every column of a table, and compared far more
/// often than they are created, so an id is the right shape: copies are trivial,
/// comparison is an integer compare, and a zone-aware operation resolves the id
/// to a `std::chrono::time_zone` once per query rather than once per column.
enum class ZoneId : std::uint16_t;

/// Intern `name`, returning its id. Repeated names return the same id.
[[nodiscard]] auto intern_zone(std::string_view name) -> ZoneId;

/// The name behind an id. The reference is stable for the process lifetime.
[[nodiscard]] auto zone_name(ZoneId id) -> const std::string&;

/// The table behind `intern_zone` and `zone_name`. A plugin links its own copy of
/// the runtime, so it is pointed at the host's table when it registers. Without
/// that, an id from one of them would name another zone, or none, in the other.
struct ZoneTable;
[[nodiscard]] auto zone_table() noexcept -> ZoneTable*;
void bind_zone_table(ZoneTable* host) noexcept;

/// Whether `name` is available in the host's IANA time-zone database.
[[nodiscard]] auto is_known_zone(std::string_view name) -> bool;

#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
/// The instant a zone's offset changes, in nanoseconds. The first and last
/// changes of a zone lie millennia outside the range of a Timestamp; those are
/// held two days inside it, which leaves room to add an offset.
[[nodiscard]] constexpr auto zone_change_nanos(std::chrono::sys_seconds change) -> std::int64_t {
    using std::chrono::seconds;
    constexpr seconds kLimit =
        std::chrono::duration_cast<seconds>(std::chrono::nanoseconds::max()) - std::chrono::days{2};
    return std::chrono::nanoseconds{std::clamp<seconds>(change.time_since_epoch(), -kLimit, kLimit)}
        .count();
}
#endif

#ifndef IBEX_HAS_STD_CHRONO_TIME_ZONES
/// Convert a wall-clock Timestamp in `zone` to its instant. A nonexistent
/// local time returns nullopt; an ambiguous one selects its earlier instant.
[[nodiscard]] auto local_time_to_sys(std::string_view zone, std::int64_t nanos)
    -> std::optional<std::int64_t>;

/// First instant of the day in `zone` whose midnight is the wall clock `nanos`:
/// the transition where the zone skipped midnight, nullopt where it skipped the
/// whole day.
[[nodiscard]] auto local_day_start(std::string_view zone, std::int64_t nanos)
    -> std::optional<std::int64_t>;

/// Start of the local `duration_nanos` bucket containing `nanos` in `zone`.
[[nodiscard]] auto local_bucket_start(std::string_view zone, std::int64_t nanos,
                                      std::int64_t duration_nanos) -> std::int64_t;
#endif

/// Reads wall clocks in one zone as the instants they denote.
///
/// The offset only changes at a transition -- twice a year for most zones -- so
/// the last answer is cached and reused while the value still falls inside the
/// local interval it covers. Timestamp columns are usually sorted, which makes
/// that nearly every row.
///
/// Nothing here depends on whether the standard library has a tzdb, so a plugin
/// built without that setting still agrees with the library on this layout.
class WallClock {
   public:
    /// Throws std::runtime_error if the zone is not known.
    explicit WallClock(ZoneId zone);

    /// The instant of the wall clock `nanos`: the earlier one where the clock read
    /// it twice, nullopt where it skipped it.
    [[nodiscard]] auto instant(std::int64_t nanos) -> std::optional<std::int64_t> {
        return cached(nanos) ? nanos - offset_ : resolve(nanos);
    }

    /// The first instant of the day whose midnight is the wall clock `nanos`:
    /// midnight, or the transition that skipped it. Nullopt where the zone
    /// skipped the whole day.
    [[nodiscard]] auto day_start(std::int64_t nanos) -> std::optional<std::int64_t> {
        return cached(nanos) ? nanos - offset_ : resolve_day_start(nanos);
    }

   private:
    [[nodiscard]] auto cached(std::int64_t nanos) const -> bool {
        return nanos >= cache_begin_ && nanos < cache_end_;
    }
    [[nodiscard]] auto resolve(std::int64_t nanos) -> std::optional<std::int64_t>;
    [[nodiscard]] auto resolve_day_start(std::int64_t nanos) -> std::optional<std::int64_t>;

    /// The zone's name, which lives as long as the process.
    const std::string* name_;
    /// Its `std::chrono::time_zone`, where the standard library has them.
    [[maybe_unused]] const void* zone_ = nullptr;
    /// The wall clocks `offset_` holds for; none at first.
    std::int64_t cache_begin_ = 0;
    std::int64_t cache_end_ = 0;
    std::int64_t offset_ = 0;
};

/// What a column's VALUES mean, as opposed to where its rows sit.
///
/// The distinction decides where this lives. Table metadata (ordering, time
/// index, grouping) describes the row layout, so every operator has to re-derive
/// it -- a filter's output is ordered differently from its input's. Column
/// metadata describes the data itself: a zone says which wall clock these
/// instants render on, and that stays true wherever the column goes. So it
/// travels WITH the column rather than being restated, and the helpers that
/// build a column from another one carry it automatically.
struct ColumnMeta {
    /// Set only on Timestamp columns. `nullopt` means UTC, which is also what a
    /// producer that supplies no zone means (SPEC 2.4).
    std::optional<ZoneId> zone;

    /// Set only on Decimal columns: the precision and scale every row's units
    /// are counted in. A Decimal column without it is a construction bug --
    /// its values are meaningless without the scale -- so readers treat
    /// absent as `Decimal(38, 0)` rather than guess, and producers always set
    /// it (SPEC.md §3.1).
    std::optional<DecimalType> decimal;

    [[nodiscard]] auto operator==(const ColumnMeta&) const -> bool = default;
};

}  // namespace ibex
