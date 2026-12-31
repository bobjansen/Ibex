# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

test_that("n_distinct counts as dplyr does", {
    input <- tibble::tibble(
        g = c("a", "a", "a", "a", "b", "b", "b", "c"),
        x = c(1.5, NaN, NA, NaN, 0, -0, NA, NA),
        i = c(1L, 1L, 2L, NA, 3L, 3L, 3L, NA),
        s = c("p", "q", NA, "p", "r", "r", "s", "t"),
        f = factor(c("u", "v", "u", NA, "v", "v", "v", "u")),
        b = c(TRUE, FALSE, NA, TRUE, TRUE, TRUE, TRUE, NA),
        d = as.Date("2026-01-01") + c(0, 0, 1, NA, 2, 3, 2, 0),
        p = as.POSIXct("2026-01-01", tz = "UTC") + c(0, 0, 1, NA, 2, 3, 2, 0)
    )
    t <- ibex_tbl(input, fallback = "error")
    drop <- TRUE
    same <- function(verbs) {
        got <- verbs(t)
        expect_s3_class(got, "ibex_tbl")
        expect_equal(dplyr::collect(got), verbs(input))
    }

    for (na_rm in c(FALSE, TRUE)) {
        counts <- function(t, ...) dplyr::summarise(t,
            x = dplyr::n_distinct(x, na.rm = !!na_rm), i = dplyr::n_distinct(i, na.rm = !!na_rm),
            s = dplyr::n_distinct(s, na.rm = !!na_rm), f = dplyr::n_distinct(f, na.rm = !!na_rm),
            b = dplyr::n_distinct(b, na.rm = !!na_rm), d = dplyr::n_distinct(d, na.rm = !!na_rm),
            p = dplyr::n_distinct(p, na.rm = !!na_rm), ...)
        same(function(t) counts(t))
        same(function(t) dplyr::arrange(counts(t, .by = g), g))
        same(function(t) counts(dplyr::filter(t, g == "none")))
    }
    same(function(t) dplyr::arrange(dplyr::summarise(t,
        share = dplyr::n_distinct(s) / dplyr::n(), big = dplyr::n_distinct(i > 1L),
        captured = dplyr::n_distinct(i, na.rm = drop), scaled = dplyr::n_distinct(x * 2), .by = g), g))
    same(function(t) dplyr::mutate(t, n = dplyr::n_distinct(s), .by = g))
    same(function(t) dplyr::filter(t, dplyr::n_distinct(i) > 1, .by = g))
    same(function(t) dplyr::summarise(t, dplyr::across(c(x, i, s), dplyr::n_distinct)))
})

test_that("n_distinct leaves the rest to dplyr", {
    input <- tibble::tibble(a = c(1, 1, 2), b = c("x", "y", "x"))
    t <- ibex_tbl(input, fallback = "error")
    values <- c(1, 2)
    expect_error(dplyr::summarise(t, n = dplyr::n_distinct(a, values)), class = "ibex_translation_error")
    expect_error(dplyr::summarise(t, n = dplyr::n_distinct(values)), class = "ibex_translation_error")
    expect_error(dplyr::summarise(t, n = dplyr::n_distinct(1)), class = "ibex_translation_error")
    replay <- ibex_tbl(input, fallback = "collect")
    expect_equal(dplyr::summarise(replay, n = dplyr::n_distinct(values)),
                 dplyr::summarise(input, n = dplyr::n_distinct(values)))
})
