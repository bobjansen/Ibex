# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

parts <- function(package) {
    names <- c("year", "month", "mday", "hour", "minute", "second", "wday", if (package == "lubridate") "day")
    stats::setNames(lapply(names, function(name) getExportedValue(package, name)), names)
}

# `verbs` with the functions of `package` attached, as a script would have them.
with_parts <- function(package, verbs) {
    environment(verbs) <- list2env(parts(package), parent = environment(verbs))
    verbs
}

input <- tibble::tibble(
    g = c("a", "b", "a", "b", "a"),
    d = as.Date(c("2026-02-28", "1969-12-31", "2024-02-29", NA, "1970-01-01")),
    p = as.POSIXct(c("2026-03-29 02:30:15.75", "1969-12-31 23:59:58.25", "2024-02-29 00:00:00", NA,
                     "1900-01-01 12:34:56"), tz = "UTC"),
    x = 1:5
)

for (package in c("lubridate", "data.table")) {
    test_that(paste("date parts of", package, "run natively"), {
        skip_if_not_installed(package)
        t <- ibex_tbl(input, fallback = "error")
        same <- function(verbs) {
            verbs <- with_parts(package, verbs)
            expect_equal(as.data.frame(dplyr::collect(verbs(t))), as.data.frame(verbs(input)))
        }
        same(function(t) dplyr::mutate(t, a = year(d), b = month(d), c = mday(d), e = wday(d)))
        same(function(t) dplyr::mutate(t, a = year(p), b = month(p), c = mday(p), e = wday(p),
                                       h = hour(p), i = minute(p), s = second(p)))
        same(function(t) dplyr::filter(t, year(d) == 2026L, month(p) %in% 1:3))
        same(function(t) dplyr::mutate(t, minutes = hour(p) * 60 + minute(p), next_year = year(d + 1)))
        same(function(t) dplyr::arrange(dplyr::summarise(t, n = sum(x), last = max(x), .by = c(g)), g))
        same(function(t) dplyr::arrange(dplyr::count(t, y = year(d), m = month(d)), y, m))
    })
}

test_that("lubridate's day() and qualified calls run natively", {
    skip_if_not_installed("lubridate")
    t <- ibex_tbl(input, fallback = "error")
    verbs <- function(t) dplyr::mutate(t, a = lubridate::day(d), b = lubridate::year(p),
                                       m = lubridate::month(d, label = TRUE), w = lubridate::wday(p, label = TRUE),
                                       long = lubridate::month(p, label = TRUE, abbr = FALSE),
                                       monday = lubridate::wday(d, label = TRUE, abbr = FALSE, week_start = 1))
    expect_equal(dplyr::collect(verbs(t)), verbs(input))
})

test_that("date parts leave other options to dplyr", {
    skip_if_not_installed("lubridate")
    t <- ibex_tbl(input, fallback = "error")
    refuse <- function(...) expect_error(dplyr::mutate(t, ...), class = "ibex_translation_error")
    refuse(a = lubridate::hour(d))
    refuse(a = lubridate::month(d, label = x > 1))
    refuse(a = lubridate::floor_date(d, "hour"))
    refuse(a = lubridate::floor_date(d, "season"))
    refuse(a = lubridate::ceiling_date(d, "5 months"))
    refuse(a = format(p, "%U"))
    refuse(a = format(p))

    replay <- ibex_tbl(input, fallback = "collect")
    verbs <- function(t) dplyr::mutate(t, a = lubridate::month(d, label = TRUE))
    expect_equal(dplyr::collect(verbs(replay)), verbs(input))
})
