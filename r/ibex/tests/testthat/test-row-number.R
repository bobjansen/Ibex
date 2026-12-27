# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

test_that("row_number() counts rows as they come", {
    input <- tibble::tibble(g = c("b", "a", "b", "a", "b", NA), x = c(3, 1, NA, 2, 5, 4),
                            t = as.POSIXct("2026-01-01", tz = "UTC") + c(5, 3, 1, 4, 2, 6))
    lazy <- ibex_tbl(input, fallback = "error")
    keep <- 2
    same <- function(verbs) {
        got <- verbs(lazy)
        expect_s3_class(got, "ibex_tbl")
        expect_equal(as.data.frame(dplyr::collect(got)), as.data.frame(verbs(input)))
        expect_identical(dplyr::group_vars(got), dplyr::group_vars(verbs(input)))
    }

    same(function(t) dplyr::mutate(t, id = dplyr::row_number()))
    same(function(t) dplyr::mutate(t, id = dplyr::row_number(), .by = g))
    same(function(t) dplyr::mutate(dplyr::group_by(t, g), id = dplyr::row_number(), last = dplyr::row_number() == dplyr::n()))
    same(function(t) dplyr::mutate(t, odd = dplyr::row_number() %% 2 == 1, share = dplyr::row_number() / dplyr::n(),
                                   y = x * dplyr::row_number(), id = dplyr::row_number(), next_id = id + 1L))
    same(function(t) dplyr::mutate(dplyr::arrange(t, dplyr::desc(x)), id = dplyr::row_number()))
    same(function(t) dplyr::mutate(dplyr::arrange(t, x), id = dplyr::row_number(), .by = g))
    same(function(t) dplyr::mutate(dplyr::filter(t, x > 1), id = dplyr::row_number()))
    same(function(t) dplyr::group_by(t, id = dplyr::row_number()))

    same(function(t) dplyr::filter(t, dplyr::row_number() <= 2))
    same(function(t) dplyr::filter(t, dplyr::row_number() <= keep, x > 1))
    same(function(t) dplyr::filter(t, x > 1 | dplyr::row_number() == 3))
    same(function(t) dplyr::filter(t, dplyr::row_number() == 1, .by = g))
    same(function(t) dplyr::filter(dplyr::group_by(t, g), dplyr::row_number() == 1))
    same(function(t) dplyr::filter(dplyr::group_by(t, g), dplyr::row_number() == dplyr::n()))
    same(function(t) dplyr::filter(dplyr::arrange(t, dplyr::desc(x)), dplyr::row_number() == 1, .by = g))
    same(function(t) dplyr::filter(t, dplyr::row_number() == 1, dplyr::min_rank(x) > 0, .by = g))
    same(function(t) dplyr::filter(t, dplyr::between(dplyr::row_number(), 2, 4)))
    same(function(t) dplyr::filter(dplyr::filter(t, g == "none"), dplyr::row_number() == 1))
})

test_that("row_number() works on a TimeFrame, in time order", {
    input <- tibble::tibble(g = c("b", "a", "b"), t = as.POSIXct("2026-01-01", tz = "UTC") + 3:1)
    sorted <- dplyr::arrange(input, t)
    frame <- as_timeframe(ibex_tbl(input, fallback = "error"), t)
    expect_equal(dplyr::collect(dplyr::mutate(frame, id = dplyr::row_number())),
                 dplyr::mutate(sorted, id = dplyr::row_number()))
    expect_equal(dplyr::collect(dplyr::mutate(frame, id = dplyr::row_number(), .by = g)),
                 dplyr::mutate(sorted, id = dplyr::row_number(), .by = g))
})

test_that("row_number() in a summary goes to dplyr", {
    input <- tibble::tibble(x = c(3, 1))
    lazy <- ibex_tbl(input, fallback = "error")
    expect_error(dplyr::summarise(lazy, n = max(dplyr::row_number())), class = "ibex_translation_error")
    expect_error(dplyr::mutate(lazy, n = sum(dplyr::row_number())), class = "ibex_translation_error")
    replay <- ibex_tbl(input, fallback = "collect")
    expect_equal(dplyr::summarise(replay, n = max(dplyr::row_number())),
                 dplyr::summarise(input, n = max(dplyr::row_number())))
})
