# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# R emits `tsu:<zone>` for a POSIXct -- microseconds, with an IANA zone. Ibex
# stores an instant in nanoseconds, so the import rescales the unit and carries
# the zone as column metadata. The instant needs no adjustment (an Arrow
# timestamp is UTC-relative whenever a zone is present); the zone is what says
# which wall clock to render it on, so keeping it is what stops a round trip
# from handing a producer back its own data relabelled UTC.
#
# Before the units were handled, the nanoarrow path rejected every POSIXct.

skip_if_no_nanoarrow <- function() {
    skip_if_not_installed("nanoarrow")
}

test_that("a zoned POSIXct binds through the Arrow path with its instant intact", {
    skip_if_no_nanoarrow()

    local <- as.POSIXct("2013-01-01 23:30:00", tz = "America/New_York")
    input <- nanoarrow::as_nanoarrow_array(data.frame(t = local, v = 1.5))

    out <- eval_ibex("src;", tables = list(src = input))

    # 23:30 in New York is 04:30 the next day in UTC.
    expect_equal(format(out$t, tz = "UTC"), "2013-01-02 04:30:00")
    expect_equal(as.numeric(out$t), as.numeric(local))
})

test_that("a UTC POSIXct binds unchanged", {
    skip_if_no_nanoarrow()

    utc <- as.POSIXct("2013-01-01 23:30:00", tz = "UTC")
    input <- nanoarrow::as_nanoarrow_array(data.frame(t = utc, v = 1.5))

    out <- eval_ibex("src;", tables = list(src = input))
    expect_equal(as.numeric(out$t), as.numeric(utc))
})

test_that("nulls survive the rescaling import", {
    skip_if_no_nanoarrow()

    stamps <- as.POSIXct(c("2013-06-01 12:00:00", NA), tz = "America/New_York")
    input <- nanoarrow::as_nanoarrow_array(data.frame(t = stamps, v = c(1.5, 2.5)))

    out <- eval_ibex("src;", tables = list(src = input))
    expect_false(is.na(out$t[1]))
    expect_true(is.na(out$t[2]))
})

test_that("timestamps bound through a data.frame agree with the Arrow path", {
    skip_if_no_nanoarrow()

    stamps <- as.POSIXct(c("2013-01-01 23:30:00", "2013-07-04 09:15:00"),
                         tz = "America/New_York")
    df <- data.frame(t = stamps, v = c(1.5, 2.5))

    via_frame <- eval_ibex("src;", tables = list(src = df))
    via_arrow <- eval_ibex("src;", tables = list(src = nanoarrow::as_nanoarrow_array(df)))

    expect_equal(as.numeric(via_frame$t), as.numeric(via_arrow$t))
    expect_equal(as.numeric(via_frame$t), as.numeric(stamps))
})

test_that("a POSIXct comes back in the zone it was handed over in", {
    skip_if_no_nanoarrow()

    stamps <- as.POSIXct(c("2013-01-01 23:30:00", "2013-07-04 09:15:00"),
                         tz = "America/New_York")
    input <- nanoarrow::as_nanoarrow_array(data.frame(t = stamps, v = c(1.5, 2.5)))

    out <- eval_ibex("src;", tables = list(src = input))

    expect_equal(attr(out$t, "tzone"), "America/New_York")
    # Same wall clock the caller supplied, not the UTC rendering of it.
    expect_equal(format(out$t), format(stamps))
})

test_that("a zoned index resamples on local days, not UTC days", {
    skip_if_no_nanoarrow()
    skip_if_not_installed("nycflights13")

    f <- as.data.frame(nycflights13::flights)[c("time_hour", "dep_delay")]
    f <- f[!is.na(f$dep_delay), ]
    query <- paste(
        'let tf = as_timeframe(src, "time_hour");',
        "tf[resample 1d, select { n = count() }];"
    )

    # The index carries New York, so the buckets are New York calendar days.
    local <- suppressWarnings(eval_ibex(query, tables = list(src = f)))
    # The same instants labelled UTC bucket on the UTC grid.
    attr(f$time_hour, "tzone") <- "UTC"
    utc <- suppressWarnings(eval_ibex(query, tables = list(src = f)))

    expect_equal(nrow(utc), length(unique(as.Date(f$time_hour))))
    expect_equal(nrow(local),
                 length(unique(as.Date(f$time_hour, tz = "America/New_York"))))
    # 2013 has 366 UTC days' worth of NYC departures but only 365 local ones.
    expect_equal(nrow(utc), 366L)
    expect_equal(nrow(local), 365L)
})

test_that("a POSIXct comes back as the double it was", {
    # 1e-9 is not a double, so scaling nanoseconds by it misses many of these.
    # Long enough to be converted in parallel.
    n <- 80000
    whole <- seq(-2e9, 4e9, length.out = n) %/% 1
    for (seconds in list(whole, round(whole + (seq_len(n) %% 1009) / 1009, 3),
                         round(whole + (seq_len(n) %% 1009) / 1009, 6))) {
        seconds[c(2, 40001, n)] <- NA
        df <- data.frame(k = seq_len(n) + 0, t = as.POSIXct(seconds, tz = "Europe/Berlin"))
        expect_no_warning(out <- eval_ibex("src;", tables = list(src = df)))
        expect_identical(out, df)
        out <- eval_ibex("src[filter k > 40000.0];", tables = list(src = df))
        expect_identical(out$t, df$t[-seq_len(40000)])
    }

    one <- as.POSIXct(1000000007, tz = "UTC")
    expect_identical(eval_ibex("x;", scalars = list(x = one)), one)
    expect_identical(eval_ibex("src[update { u = x }];", tables = list(src = data.frame(k = 1)),
                               scalars = list(x = one))$u, one)
})

test_that("a data.frame POSIXct keeps its zone", {
    zone <- "America/New_York"
    df <- data.frame(t = as.POSIXct(c("2013-01-01 23:30:00", NA), tz = zone), v = 1:2)

    out <- suppressWarnings(eval_ibex("src[update { u = t + 1m }];", tables = list(src = df)))
    expect_equal(attr(out$t, "tzone"), zone)
    expect_equal(format(out$t), format(df$t))
    expect_equal(attr(out$u, "tzone"), zone)
    expect_equal(format(out$u), c("2013-01-01 23:31:00", NA))

    none <- suppressWarnings(eval_ibex("src;", tables = list(src = df[0, ])))
    expect_equal(attr(none$t, "tzone"), zone)
})

test_that("summarise() and mutate() keep the zone of the timestamp they keep", {
    skip_if_not_installed("dplyr")
    zone <- "America/New_York"
    data <- tibble::tibble(g = c(1, 1, 2), p = as.POSIXct("2024-06-01", tz = zone) + 1:3)
    lazy <- ibex_tbl(data, fallback = "error")
    run <- function(query) suppressWarnings(dplyr::collect(query))

    expect_equal(run(dplyr::summarise(lazy, k = max(p))), dplyr::summarise(data, k = max(p)))
    expect_equal(run(dplyr::summarise(lazy, k = min(p) + 60, .by = g)),
                 dplyr::summarise(data, k = min(p) + 60, .by = g))
    expect_equal(run(dplyr::mutate(lazy, k = max(p), .by = g)),
                 dplyr::mutate(data, k = max(p), .by = g))
})

test_that("a data.frame POSIXct without a zone takes the session's", {
    old <- Sys.getenv("TZ", unset = NA)
    on.exit(if (is.na(old)) Sys.unsetenv("TZ") else Sys.setenv(TZ = old))
    zone_of <- function(tzone) {
        t <- structure(0, class = c("POSIXct", "POSIXt"), tzone = tzone)
        attr(suppressWarnings(eval_ibex("src;", tables = list(src = data.frame(t = t))))$t, "tzone")
    }

    Sys.setenv(TZ = "Europe/Amsterdam")
    expect_equal(zone_of(NULL), "Europe/Amsterdam")
    expect_equal(zone_of(""), "Europe/Amsterdam")
    # as.POSIXct() on a POSIXlt can leave the abbreviations behind the name.
    expect_equal(zone_of(c("", "CET", "CEST")), "Europe/Amsterdam")
    expect_equal(zone_of("Asia/Tokyo"), "Asia/Tokyo")
    # R renders a zone it does not know as UTC.
    expect_equal(zone_of("Not/AZone"), "UTC")
    Sys.setenv(TZ = "Asia/Tokyo")
    expect_equal(zone_of(NULL), "Asia/Tokyo")
})

test_that("a zoned data.frame index resamples on local days", {
    # One New York day that straddles midnight UTC.
    df <- data.frame(t = as.POSIXct(c("2013-01-01 12:00:00", "2013-01-01 23:30:00"),
                                    tz = "America/New_York"))
    query <- 'as_timeframe(src, "t")[resample 1d, select { n = count() }];'

    local <- suppressWarnings(eval_ibex(query, tables = list(src = df)))
    expect_equal(local$n, 2)
    expect_equal(format(local$t, "%Y-%m-%d %H:%M"), "2013-01-01 00:00")

    attr(df$t, "tzone") <- "UTC"
    utc <- suppressWarnings(eval_ibex(query, tables = list(src = df)))
    expect_equal(utc$n, c(1, 1))
})

test_that("a rolling max() or min() keeps the time zone", {
    zone <- "America/New_York"
    df <- data.frame(p = as.POSIXct("2024-06-01 09:30:00", tz = zone) + 0:3)
    windowed <- ibex_tbl(df, fallback = "error") |>
        as_timeframe(p) |>
        window("5s")
    high <- dplyr::collect(dplyr::mutate(windowed, k = max(p)))$k
    low <- dplyr::collect(dplyr::mutate(windowed, k = min(p)))$k
    expect_equal(high, df$p)
    expect_equal(low, rep(df$p[1], 4))
    expect_equal(attr(high, "tzone"), zone)
    expect_equal(attr(low, "tzone"), zone)
})

test_that("a captured POSIXct brings its time zone", {
    df <- data.frame(p = as.POSIXct("2024-06-01 09:30:00", tz = "Asia/Tokyo") + 0:3,
                     g = c("a", "b", "a", "b"))
    start <- as.POSIXct("2024-05-31 20:30:01", tz = "America/New_York")
    utc <- as.POSIXct("2024-06-01 00:30:01", tz = "UTC")
    lazy <- ibex_tbl(df, fallback = "error")
    # The same verbs on both, compared with their zones.
    same <- function(verbs) {
        actual <- dplyr::collect(verbs(lazy))
        expected <- as.data.frame(dplyr::collect(verbs(df)))
        expect_equal(as.data.frame(actual), expected)
        for (name in names(expected)) {
            expect_identical(attr(actual[[name]], "tzone"), attr(expected[[name]], "tzone"))
        }
    }
    same(function(d) dplyr::mutate(d, k = start, later = start + 60, again = k + 1))
    same(function(d) dplyr::mutate(d, a = pmax(start, p), b = pmax(p, start), c = pmax(utc, p),
                                   d = dplyr::coalesce(start, p)))
    same(function(d) dplyr::mutate(d, p = start))
    same(function(d) dplyr::transmute(d, k = .env$start))
    same(function(d) dplyr::filter(d, p > start))
    same(function(d) dplyr::summarise(dplyr::group_by(d, g), a = pmax(start, max(p)),
                                      b = pmax(max(p), start)))
    same(function(d) dplyr::summarise(d, k = max(dplyr::coalesce(start, p))))
    same(function(d) dplyr::ungroup(dplyr::mutate(dplyr::group_by(d, g), k = start, m = max(p))))

    rolled <- lazy |>
        as_timeframe(p) |>
        window("5s") |>
        dplyr::mutate(a = pmax(start, max(p)), b = max(p)) |>
        dplyr::collect()
    expect_equal(attr(rolled$a, "tzone"), "America/New_York")
    expect_equal(attr(rolled$b, "tzone"), "Asia/Tokyo")

    # Without a tzone a value takes the session's zone, as a column does.
    old_tz <- Sys.getenv("TZ", unset = NA)
    on.exit(if (is.na(old_tz)) Sys.unsetenv("TZ") else Sys.setenv(TZ = old_tz))
    Sys.setenv(TZ = "Europe/Amsterdam")
    unzoned <- as.POSIXct("2024-06-01 09:30:00")
    out <- dplyr::collect(dplyr::mutate(lazy, k = unzoned))
    expect_equal(attr(out$k, "tzone"), "Europe/Amsterdam")
    expect_equal(as.numeric(out$k), rep(as.numeric(unzoned), 4))
})

test_that("lag(), lead() and if_else() take timestamps and dates", {
    at <- function(x, tz) as.POSIXct(x, tz = tz)
    df <- data.frame(p = at("2024-06-01 09:30:00", "Asia/Tokyo") + c(3, 0, 2, 1),
                     q = at("2024-06-01 03:00:00", "Europe/London") + 0:3,
                     x = c(1, NA, 3, 4), flag = c(TRUE, FALSE, NA, TRUE), g = c("a", "b", "a", "b"))
    df$q[2L] <- NA
    df$d <- as.Date("2024-06-01") + 0:3
    start <- at("2024-05-31 20:30:01", "America/New_York")
    utc <- at("2024-06-01 00:30:01", "UTC")
    local <- as.POSIXct("2024-06-01 00:30:01")
    day <- as.Date("2024-01-01")
    lazy <- ibex_tbl(df, fallback = "error")
    same <- function(verbs) {
        actual <- as.data.frame(dplyr::collect(verbs(lazy)))
        expected <- as.data.frame(dplyr::collect(verbs(df)))
        expect_equal(actual, expected)
        for (name in names(expected)) {
            expect_identical(attr(actual[[name]], "tzone"), attr(expected[[name]], "tzone"))
        }
    }
    same(function(x) dplyr::mutate(x, a = dplyr::lag(p), b = dplyr::lead(q, 2L),
                                   c = dplyr::lag(p, default = start), e = dplyr::lag(p) + 60,
                                   f = dplyr::lag(p, default = as.POSIXct(NA)),
                                   h = p > dplyr::lag(p), i = dplyr::lag(d),
                                   j = dplyr::lead(d, default = day)))
    same(function(x) dplyr::ungroup(dplyr::mutate(dplyr::group_by(x, g), a = dplyr::lag(p),
                                                  b = dplyr::lead(p, default = start))))
    same(function(x) dplyr::mutate(x, a = dplyr::lag(p, order_by = p),
                                   b = pmax(dplyr::lag(p, order_by = p, default = start), start),
                                   c = pmax(start, dplyr::lag(p, order_by = p, default = start))))

    # Which zone wins: true, false, missing; never the condition.
    same(function(x) dplyr::mutate(x,
        a = dplyr::if_else(flag, p, q), b = dplyr::if_else(flag, q, p, missing = start),
        c = dplyr::if_else(flag, start, p), e = dplyr::if_else(flag, p, start),
        f = dplyr::if_else(flag, utc, p), h = dplyr::if_else(flag, local, p),
        i = dplyr::if_else(p > start, start, utc), j = dplyr::if_else(flag, NA, q, missing = p),
        k = dplyr::if_else(is.na(q), local, q), l = dplyr::coalesce(local, q),
        m = dplyr::if_else(x > 2, start, start + 60),
        n = dplyr::if_else(flag, dplyr::if_else(x > 2, local, q), start),
        o = dplyr::if_else(flag, d, day), r = dplyr::if_else(flag, d, NA)))
    same(function(x) dplyr::filter(x, dplyr::if_else(flag, p, q) > start))

    expect_error(dplyr::mutate(lazy, a = dplyr::lag(p, default = 1)), "scalar of the input type")
})

test_that("a captured NA timestamp or date is a typed null", {
    df <- data.frame(p = as.POSIXct("2024-06-01 09:30:00", tz = "Asia/Tokyo") + 0:3,
                     d = as.Date("2024-06-01") + 0:3, flag = c(TRUE, FALSE, NA, TRUE))
    none <- as.POSIXct(NA, tz = "America/New_York")
    unzoned <- as.POSIXct(NA)
    nan <- as.POSIXct(NaN, origin = "1970-01-01", tz = "Asia/Tokyo")
    no_day <- as.Date(NA)
    logical_na <- structure(NA, class = "Date")
    lazy <- ibex_tbl(df, fallback = "error")
    same <- function(verbs) {
        actual <- as.data.frame(dplyr::collect(verbs(lazy)))
        expected <- as.data.frame(dplyr::collect(verbs(df)))
        expect_equal(actual, expected)
        for (name in names(expected)) {
            expect_identical(attr(actual[[name]], "tzone"), attr(expected[[name]], "tzone"))
        }
    }
    same(function(x) dplyr::mutate(x, a = none, b = none + 60, c = nan, e = no_day, f = no_day + 1,
                                   g = is.na(none), h = p > none, i = is.na(p + 60)))
    same(function(x) dplyr::mutate(x, a = dplyr::if_else(flag, none, p),
                                   b = dplyr::if_else(flag, p, unzoned),
                                   c = dplyr::if_else(flag, unzoned, p),
                                   e = dplyr::coalesce(none, p), f = dplyr::coalesce(p, none),
                                   g = pmax(p, none), h = dplyr::lag(p, default = none),
                                   i = dplyr::if_else(flag, d, no_day),
                                   j = dplyr::lead(d, default = no_day)))
    same(function(x) dplyr::filter(x, p > none))
    same(function(x) dplyr::filter(x, p > none | flag))
    same(function(x) dplyr::filter(x, is.na(none)))
    expect_true(all(is.na(dplyr::collect(dplyr::mutate(lazy, k = logical_na))$k)))

    out <- suppressWarnings(eval_ibex("src[update { k = coalesce(^none, p), n = is_null(^day) }];",
                                      tables = list(src = df), scalars = list(none = none, day = no_day)))
    expect_equal(as.numeric(out$k), as.numeric(df$p))
    expect_true(all(out$n))
})

test_that("an R integer column binds through the Arrow path", {
    skip_if_no_nanoarrow()

    # R integers are Arrow int32, which is spelled "i" -- the same as the usual
    # dictionary index type. Reading that as "always categorical" used to reject
    # every integer column with a complaint about missing dictionary storage.
    df <- data.frame(i = c(1L, 2L, NA_integer_), v = c(1.5, 2.5, 3.5),
                     f = factor(c("a", "b", "a")))
    out <- suppressWarnings(
        eval_ibex("src;", tables = list(src = nanoarrow::as_nanoarrow_array(df)))
    )

    expect_equal(out$i, c(1, 2, NA))
    # The factor is also "i", but with dictionary storage: still a categorical.
    # A Categorical collects back as the factor it was handed over as, rather
    # than being decoded to one R string per row.
    expect_equal(out$f, factor(c("a", "b", "a")))
})

test_that("a date among timestamps is midnight in their zone", {
    old <- Sys.getenv("TZ", NA)
    Sys.setenv(TZ = "Europe/Amsterdam")
    on.exit(if (is.na(old)) Sys.unsetenv("TZ") else Sys.setenv(TZ = old))
    `%||%` <- rlang::`%||%`
    ny <- "America/New_York"
    df <- data.frame(
        d = as.Date(c("2024-03-10", NA, "1960-05-05", "2024-07-01")),
        p = as.POSIXct("2024-03-10 12:30:00", tz = ny) + c(0, NA, 86400, NA),
        u = as.POSIXct("2024-03-10 12:30:00", tz = "UTC") + c(NA, 1, NA, 3),
        l = as.POSIXct("2024-03-10 12:30:00") + c(0, NA, 2, NA),
        flag = c(TRUE, FALSE, NA, FALSE)
    )
    lazy <- ibex_tbl(df, fallback = "error")
    day <- as.Date("2024-03-10")
    none <- as.Date(NA)
    start <- as.POSIXct("2024-03-10", tz = ny)
    noon <- as.POSIXct("2024-03-10 12:00:00", tz = ny)
    same <- function(verbs) {
        # Ibex names the session's zone, which R leaves empty.
        named <- function(t) {
            t[] <- lapply(as.data.frame(t), function(v) {
                if (inherits(v, "POSIXct") && !nzchar(attr(v, "tzone") %||% "")) {
                    attr(v, "tzone") <- "Europe/Amsterdam"
                }
                v
            })
            as.data.frame(t)
        }
        expect_equal(named(dplyr::collect(verbs(lazy))), named(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = dplyr::lag(p, default = day), b = dplyr::lead(u, default = day),
                                   c = dplyr::lag(l, default = day), e = dplyr::lag(p, default = none)))
    utc_start <- as.POSIXct("2024-07-01", tz = "UTC")
    same(function(t) dplyr::mutate(t, a = dplyr::lag(d, default = start), b = dplyr::lead(d, default = utc_start)))
    same(function(t) dplyr::mutate(t, a = dplyr::coalesce(p, day), b = dplyr::coalesce(u, day),
                                   c = dplyr::coalesce(l, day), e = dplyr::coalesce(day, p)))
    same(function(t) dplyr::mutate(t, a = dplyr::if_else(flag, p, day), b = dplyr::if_else(flag, day, start),
                                   c = dplyr::if_else(flag, u, noon, missing = day)))
    # A date column.
    for (column in c("u", "p", "l")) {
        time <- rlang::sym(column)
        same(function(t) dplyr::mutate(t, a = dplyr::coalesce(d, !!time), b = dplyr::coalesce(!!time, d),
                                       c = dplyr::if_else(flag, d, !!time)))
    }
    same(function(t) dplyr::mutate(t, a = dplyr::coalesce(d, start), b = dplyr::if_else(flag, noon, d + 1)))
    same(function(t) dplyr::mutate(t, a = dplyr::coalesce(dplyr::lag(d), p), .by = flag))
    same(function(t) dplyr::filter(t, dplyr::coalesce(d, p) > start))
    same(function(t) dplyr::summarise(t, a = dplyr::coalesce(dplyr::first(d, na_rm = TRUE),
                                                             dplyr::first(p, na_rm = TRUE)), .by = flag))
    # The zone of a computed column is known too.
    same(function(t) dplyr::mutate(dplyr::mutate(t, k = p + 60, m = k), a = dplyr::coalesce(k, day),
                                   b = dplyr::lag(m, default = day)))
    same(function(t) dplyr::mutate(dplyr::summarise(t, k = dplyr::first(p, na_rm = TRUE), .by = flag),
                                   a = dplyr::lag(k, default = day)))
    same(function(t) dplyr::mutate(dplyr::mutate(t, k = dplyr::lag(p, order_by = d)), a = dplyr::coalesce(k, day)))

    expect_error(dplyr::mutate(lazy, a = dplyr::lag(d, default = noon)), "only at midnight")
    expect_error(dplyr::mutate(df, a = dplyr::lag(d, default = noon)))
})

test_that("a date column starts where its zone skipped midnight", {
    origin <- as.POSIXct(0)
    # Not 1993-08-21, which Kwajalein skipped: some C++ libraries date that change a day early.
    days <- as.Date(c("2018-11-04", "1993-08-22", "2023-04-28", "2024-07-01", NA))
    # Not a zone that repeats midnight: R's choice there depends on the date before.
    for (zone in c("America/Sao_Paulo", "Pacific/Kwajalein", "Africa/Cairo", "UTC")) {
        df <- data.frame(d = days, p = as.POSIXct("2024-01-01 12:00:00", tz = zone) + 0:4)
        midnight <- function(t) dplyr::mutate(t, a = dplyr::if_else(p > origin, d, p))
        lazy <- ibex_tbl(df, fallback = "error")
        expect_equal(as.data.frame(dplyr::collect(midnight(lazy))), midnight(df))
    }
    far <- ibex_tbl(data.frame(d = as.Date("9999-12-31"), p = as.POSIXct("2024-01-01", tz = "UTC")),
                    fallback = "error")
    expect_error(dplyr::collect(dplyr::mutate(far, a = dplyr::coalesce(d, p))), "outside the range")
})

test_that("between() mixes dates and timestamps, and other comparisons are left to R", {
    ny <- "America/New_York"
    df <- data.frame(
        p = as.POSIXct("2024-03-10", tz = ny) + c(0, 3600, NA, -1, 82800, 82801),
        d = as.Date(c("2024-03-10", "2024-03-11", "2024-03-10", NA, "2024-03-10", "2024-03-09"))
    )
    lazy <- ibex_tbl(df, fallback = "error")
    day <- as.Date("2024-03-10")
    start <- as.POSIXct("2024-03-10", tz = ny)
    tokyo <- as.POSIXct("2024-03-10", tz = "Asia/Tokyo")
    same <- function(verbs) {
        expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = dplyr::between(p, day, day + 1), b = dplyr::between(d, start, start),
                                   c = dplyr::between(p, d, d + 1), e = dplyr::between(p, day, start),
                                   f = dplyr::between(d, tokyo, start), g = dplyr::between(d, day, start),
                                   h = dplyr::between(p, day, as.Date(NA)), i = dplyr::between(p, NA, day)))
    same(function(t) dplyr::filter(t, dplyr::between(p, day, day + 1)))
    same(function(t) dplyr::filter(t, !dplyr::between(d, start, p)))

    # Refused before the query runs, so that local dplyr can take over.
    refused <- "days with seconds"
    expect_error(dplyr::mutate(lazy, a = p > day), refused)
    expect_error(dplyr::mutate(lazy, a = d == start), refused)
    expect_error(dplyr::filter(lazy, d < p), refused)
    expect_error(dplyr::mutate(lazy, a = pmax(p, day)), refused)
    local <- ibex_tbl(df, fallback = "collect")
    suppressMessages(suppressWarnings(expect_equal(
        as.data.frame(dplyr::collect(dplyr::filter(local, p > day))), dplyr::filter(df, p > day))))
})

test_that("text compared with a date or timestamp is read as R reads it", {
    old <- Sys.getenv("TZ", NA)
    Sys.setenv(TZ = "Europe/Amsterdam")
    on.exit(if (is.na(old)) Sys.unsetenv("TZ") else Sys.setenv(TZ = old))
    df <- data.frame(
        # An hour around midnight in Amsterdam, which is the zone of a text.
        p = as.POSIXct("2024-03-10", tz = "Europe/Amsterdam") + c(0, 3600, NA, -1, 0.5),
        d = as.Date(c("2024-03-10", "2024-03-11", "2024-03-10", NA, "2024-01-01")),
        s = c("2024-03-10", "2024-03-11", NA, "2024-01-01", "2024-01-01")
    )
    attr(df$p, "tzone") <- "America/New_York"
    df$f <- factor(df$s)
    lazy <- ibex_tbl(df, fallback = "error")
    text <- "2024-03-10"
    same <- function(verbs) {
        expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = d > "2024-03-10", b = text == d, c = d >= "2024/03/10",
                                   e = d != "2024-3-1", g = d < "2024-03-10 23:00", h = d > "",
                                   i = d > NA_character_, j = d + 1 > !!text, k = as.Date(p) == text))
    same(function(t) dplyr::mutate(t, a = p > "2024-03-10", b = text <= p, c = p >= "2024-03-10 01:00",
                                   e = p == "2024-03-10T01:00:00", g = p >= "2024-03-10 00:00:00.5",
                                   h = p > NA_character_))
    same(function(t) dplyr::filter(t, d >= "2024-03-10", p < "2024-03-10 01:00"))
    same(function(t) dplyr::filter(t, !(d == text)))
    same(function(t) dplyr::summarise(t, n = sum(d > "2024-01-01", na.rm = TRUE)))
    # `%in%` matches the text a date prints as.
    same(function(t) dplyr::mutate(t, a = d %in% "2024-03-10", b = d %in% c("2024-01-01", NA, "nope"),
                                   c = d %in% "2024/03/10", e = d %in% c("2024-3-10", "2024-03-11"),
                                   g = d %in% character()))

    # R fails on these too, or has its own rules, so they are refused in time.
    for (verb in rlang::exprs(d > "nope", p > "nope", p > "", d < "2024-02-30", d > s, p > s, d == f,
                              dplyr::between(d, "2024-01-01", "2024-03-10"), pmax(d, "2024-03-10"))) {
        expect_error(dplyr::mutate(lazy, a = !!verb), "text|Text")
    }
})

test_that("%in% takes dates and timestamps", {
    ny <- "America/New_York"
    start <- as.POSIXct("2024-03-10", tz = ny)
    day <- as.Date("2024-03-10")
    df <- data.frame(
        p = start + c(0, 3600, NA, 0.5, -18000),
        d = as.Date(c("2024-03-10", "2024-03-11", "2024-03-10", NA, "1960-01-01"))
    )
    lazy <- ibex_tbl(df, fallback = "error")
    days <- c(as.Date(c("2024-03-11", NA, "1960-01-01")), as.Date("12024-01-01", "%Y-%m-%d"))
    far <- .Date(3672000)
    tokyo <- start
    attr(tokyo, "tzone") <- "Asia/Tokyo"
    same <- function(verbs) {
        expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = d %in% day, b = d %in% days, c = d %in% (day + 0.5),
                                   e = d %in% day[0], g = d %in% as.Date(NaN), h = (d + 1) %in% days,
                                   i = !(d %in% days), j = d %in% c(day, far), k = d %in% .Date(Inf)))
    same(function(t) dplyr::mutate(t, a = p %in% start, b = p %in% c(tokyo, NA), c = p %in% (start + 0.5),
                                   e = p %in% start[0], g = p %in% .POSIXct(NaN), h = p %in% (start - 0:5 * 3600)))
    # A date and a timestamp do not match, though their missing values do.
    same(function(t) dplyr::mutate(t, a = d %in% start, b = p %in% day, c = d %in% c(start, NA),
                                   e = p %in% c(day, NA)))
    same(function(t) dplyr::filter(t, d %in% days))
    same(function(t) dplyr::filter(t, !(p %in% c(start, NA))))
    same(function(t) dplyr::summarise(t, n = sum(p %in% start)))
    same(function(t) dplyr::filter(dplyr::mutate(t, .by = d, q = dplyr::first(p, na_rm = TRUE)), q %in% tokyo))
    expect_error(dplyr::mutate(lazy, a = p %in% 1710046800), "compatible")
})

test_that("a date or time compared with a number goes to dplyr", {
    input <- tibble::tibble(d = as.Date("1970-01-01") + 0:3, p = as.POSIXct("1970-01-01", tz = "UTC") + 0:3, i = c(2L, 0L, 5L, 1L))
    queries <- list(function(t) dplyr::filter(t, d > i), function(t) dplyr::mutate(t, a = p == i, b = d <= 1),
                    function(t) dplyr::filter(t, p > 1))
    for (query in queries) {
        expect_error(query(ibex_tbl(input, fallback = "error")), class = "ibex_translation_error")
        expect_equal(dplyr::collect(query(ibex_tbl(input, fallback = "collect"))), query(input))
    }
})
