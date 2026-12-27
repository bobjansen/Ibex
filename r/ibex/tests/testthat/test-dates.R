# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

skip_if_not_installed("lubridate")

# Around the changes of the clock in New York, at the ends of months and years.
moments <- c(
    "2026-01-31 13:47:52.5", "2026-03-07 23:30:00", "2026-03-08 06:59:59", "2026-03-08 07:00:00",
    "2026-07-01 00:00:00", "2026-11-01 04:30:00", "2026-11-01 07:15:00", "2024-02-29 12:00:00",
    "1969-12-31 23:59:58.25", "2027-01-01 00:00:00", NA, "2026-05-04 03:59:59"
)
input <- tibble::tibble(
    id = seq_along(moments),
    p = as.POSIXct(moments, tz = "UTC"),
    q = lubridate::with_tz(p, "America/New_York"),
    d = as.Date(p),
    i = c(1L, -1L, 12L, NA, 3L, 0L, -14L, 1L, 2L, 5L, 1L, -2L)
)
lazy <- ibex_tbl(input, fallback = "error")

same <- function(expr) {
    expr <- substitute(expr)
    run <- function(t) dplyr::collect(eval(expr, list(t = t), asNamespace("ibex")))
    expect_equal(as.data.frame(run(lazy)), as.data.frame(run(input)), label = deparse1(expr))
}

`%m+%` <- lubridate::`%m+%`
`%m-%` <- lubridate::`%m-%`
floor_date <- lubridate::floor_date
ceiling_date <- lubridate::ceiling_date

test_that("floor_date() and ceiling_date() run natively", {
    for (unit in c("week", "month", "bimonth", "quarter", "halfyear", "year", "5 years", "2 months", "day")) {
        run <- function(t) dplyr::mutate(t, a = floor_date(d, !!unit), b = floor_date(p, !!unit), c = floor_date(q, !!unit))
        expect_equal(dplyr::collect(run(lazy)), run(input), label = unit)
        if (unit == "5 years") next
        run <- function(t) {
            dplyr::mutate(t, a = ceiling_date(d, !!unit), b = ceiling_date(p, !!unit), c = ceiling_date(q, !!unit),
                          e = ceiling_date(d, !!unit, change_on_boundary = FALSE),
                          f = ceiling_date(p, !!unit, change_on_boundary = TRUE))
        }
        expect_equal(dplyr::collect(run(lazy)), run(input), label = unit)
    }
    for (unit in c("hour", "minute", "second", "15 minutes", "30 mins", "7 minutes")) {
        run <- function(t) dplyr::mutate(t, b = floor_date(p, !!unit), c = floor_date(q, !!unit))
        expect_equal(dplyr::collect(run(lazy)), run(input), label = unit)
        if (unit == "7 minutes") next
        run <- function(t) dplyr::mutate(t, b = ceiling_date(p, !!unit), c = ceiling_date(q, !!unit))
        expect_equal(dplyr::collect(run(lazy)), run(input), label = unit)
    }
    run <- function(t) dplyr::mutate(t, a = floor_date(p, "6 hours"), b = floor_date(d, "week", week_start = 1),
                                     c = floor_date(q, "10 days"))
    expect_equal(dplyr::collect(run(lazy)), run(input))
})

test_that("rounded dates group, filter and nest", {
    by_month <- function(t) {
        t |>
            dplyr::group_by(month = floor_date(q, "month")) |>
            dplyr::summarise(n = dplyr::n(), last = max(floor_date(q, "day"))) |>
            dplyr::arrange(month)
    }
    expect_equal(dplyr::collect(by_month(lazy)), by_month(input))
    keep <- function(t) dplyr::filter(t, floor_date(d, "month") == as.Date("2026-03-01"), lubridate::hour(q) < 3)
    expect_equal(dplyr::collect(keep(lazy)), keep(input))
    nested <- function(t) dplyr::mutate(t, a = ceiling_date(floor_date(q, "month"), "hour") + lubridate::days(1))
    expect_equal(dplyr::collect(nested(lazy)), nested(input))
})

test_that("a day starts at its first moment where the clock skips midnight", {
    local <- tibble::tibble(q = as.POSIXct("2018-11-04 02:00", tz = "UTC") + 0:4 * 3600)
    attr(local$q, "tzone") <- "America/Sao_Paulo"
    run <- function(t) dplyr::mutate(t, a = floor_date(q, "day"), b = ceiling_date(q, "day"), c = ceiling_date(q, "hour"))
    expect_equal(dplyr::collect(run(ibex_tbl(local, fallback = "error"))), run(local))
})

test_that("parts of dates and times run natively in any zone", {
    run <- function(t) {
        t |>
            dplyr::mutate(
                a = lubridate::yday(q), b = lubridate::week(q), c = lubridate::isoweek(q), e = lubridate::isoyear(q),
                f = lubridate::quarter(q), g = lubridate::semester(q), h = lubridate::days_in_month(d),
                j = lubridate::leap_year(q), k = lubridate::hour(q), l = lubridate::am(q), m = lubridate::pm(q),
                n = lubridate::wday(q), o = lubridate::wday(d, week_start = 1), r = lubridate::date(q),
                s = lubridate::second(q), u = lubridate::year(q)
            ) |>
            dplyr::mutate(a = weekdays(q), b = weekdays(d, abbreviate = TRUE), c = months(d), e = quarters(q),
                          f = as.Date(q), g = as.Date(q, tz = "America/New_York"), h = lubridate::as_date(q))
    }
    # days_in_month() names its result.
    expect_equal(as.data.frame(dplyr::collect(run(lazy))), as.data.frame(run(input)), ignore_attr = "names")
    old <- options(lubridate.week.start = 1)
    on.exit(options(old))
    week <- function(t) dplyr::mutate(t, a = lubridate::wday(d), b = floor_date(d, "week"))
    expect_equal(dplyr::collect(week(lazy)), week(input))
})

test_that("periods move dates and times", {
    run <- function(t) {
        dplyr::mutate(
            t,
            a = d + lubridate::days(1), b = d - lubridate::weeks(2), c = d + months(1), e = d - lubridate::years(i),
            f = d %m+% months(i), g = d %m-% lubridate::years(1), h = p + lubridate::hours(i),
            j = q + lubridate::days(1), k = q - lubridate::minutes(90), l = q + months(1), m = p %m+% months(1),
            n = q + lubridate::dhours(2), o = lubridate::days(i) + d, r = d + lubridate::days(i)
        )
    }
    expect_equal(dplyr::collect(run(lazy)), run(input))
    refuse <- function(expr) expect_error(dplyr::mutate(lazy, a = {{ expr }}), class = "ibex_translation_error")
    refuse(d + lubridate::hours(1))
    refuse(d + months(1.5))
    refuse(q %m+% months(1))
    refuse(lubridate::days(i))
})

test_that("dates and times are written, built and subtracted", {
    run <- function(t) {
        dplyr::mutate(
            t,
            a = format(d, "%Y-%m"), b = format(q, "%d/%m/%y %H:%M:%S"), c = strftime(p, "%G-W%V-%u %j", tz = "Asia/Tokyo"),
            e = format(d, format = "100%% \"%F\""), f = lubridate::make_date(lubridate::year(d), i, 31),
            g = lubridate::make_date(2026, 2, 1L), h = as.numeric(difftime(p, q, units = "mins")),
            j = as.numeric(difftime(d, d - 3, units = "weeks")), k = as.numeric(q - p, units = "hours")
        )
    }
    expect_equal(dplyr::collect(run(lazy)), run(input))
})
