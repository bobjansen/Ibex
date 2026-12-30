# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

input <- tibble::tibble(g = c("a", "b", "a"), x = c(1, 2, 3), d = as.Date("2026-01-09") + 0:2,
                        p = as.POSIXct("2026-01-05 09:00:00", tz = "UTC") + 60 * 0:2)

test_that("a call that uses no column is evaluated by R", {
    t <- ibex_tbl(input, fallback = "error")
    square <- function(v) v^2
    from <- "2026-01-10"
    same <- function(verbs) expect_equal(dplyr::collect(verbs(t)), verbs(input))

    same(function(t) dplyr::filter(t, d >= as.Date("2026-01-10")))
    same(function(t) dplyr::filter(t, d >= as.Date(from), d < as.Date("11/01/2026", format = "%d/%m/%Y")))
    same(function(t) dplyr::filter(t, p > as.POSIXct("2026-01-05 09:00:30", tz = "UTC")))
    same(function(t) dplyr::filter(t, p > as.POSIXct("2026-01-05 10:00:30", tz = "Europe/Amsterdam")))
    same(function(t) dplyr::filter(t, d > Sys.Date() - 36500))
    same(function(t) dplyr::filter(t, x < square(1.5), x > local({ low <- 0; low })))
    same(function(t) dplyr::mutate(t, a = square(3), b = x + square(2), s = toupper("abc"),
                                   e = as.Date("2026-02-01"), n = as.Date(NA_character_)))
    same(function(t) dplyr::mutate(t, a = x * square(2), .by = g))
})

test_that("a call that may depend on the rows is not", {
    t <- ibex_tbl(input, fallback = "error")
    x <- 100
    size <- function() dplyr::n()
    refuse <- function(...) expect_error(dplyr::mutate(t, ...), class = "ibex_translation_error")
    refuse(a = get("x"))
    refuse(a = eval(quote(x)))
    refuse(a = rev(c(1, 2, 3)))
    refuse(a = list(1))
    refuse(a = as.Date("not a date"))
    refuse(a = as.integer("one"))

    # Functions written in R: their body decides.
    same <- function(verbs) expect_equal(dplyr::collect(verbs(t)), verbs(input))
    same(function(t) dplyr::mutate(t, a = identity(x), b = identity(.env$x)))
    same(function(t) dplyr::mutate(t, a = size(), b = identity(dplyr::n()), .by = g))

    set.seed(1)
    before <- .Random.seed
    refuse(a = runif(1))
    expect_identical(.Random.seed, before)

    replay <- ibex_tbl(input, fallback = "collect")
    draw <- function(t) { set.seed(1); dplyr::mutate(t, a = runif(1), .by = g) }
    expect_equal(draw(replay), draw(input))
    expect_equal(dplyr::mutate(replay, a = get("x")), dplyr::mutate(input, a = get("x")))
    expect_error(dplyr::mutate(replay, a = as.Date("not a date")), "standard unambiguous format")
})
