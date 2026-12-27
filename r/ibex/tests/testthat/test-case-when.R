# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

cases <- tibble::tibble(
    g = c("a", "b", "a", "b", "a", "b"),
    x = c(2, 0, NA, NaN, -1, 5),
    i = c(3L, 4L, NA, 6L, 7L, 8L),
    flag = c(TRUE, FALSE, NA, TRUE, FALSE, NA),
    s = c("p", NA, "q", "r", "p", "q"),
    d = as.Date("2026-01-01") + 0:5,
    p = as.POSIXct("2026-01-01 09:00:00", tz = "America/New_York") + 0:5,
    u = as.POSIXct("2026-01-01 09:00:00", tz = "UTC") + 0:5
)

test_that("case_when runs natively", {
    t <- ibex_tbl(cases, fallback = "error")
    limit <- 1
    label <- "captured"
    same <- function(verbs) {
        got <- verbs(t)
        expect_s3_class(got, "ibex_tbl")
        expect_equal(dplyr::collect(got), verbs(cases))
    }

    same(function(t) dplyr::mutate(t,
        first_match = dplyr::case_when(x > 1 ~ "high", x > -5 ~ "low", TRUE ~ "none"),
        default = dplyr::case_when(x > 1 ~ "high", .default = "rest"),
        no_default = dplyr::case_when(x > 1 ~ "high", x <= 0 ~ "low"),
        negated = dplyr::case_when(!(x > 1) ~ "not high", .default = "high or missing"),
        missing = dplyr::case_when(is.na(x) ~ 0, .default = x),
        missing_condition = dplyr::case_when(flag ~ 1L, !flag ~ 2L, .default = 3L)))
    same(function(t) dplyr::mutate(t,
        columns = dplyr::case_when(flag ~ x, .default = i),
        widened = dplyr::case_when(flag ~ 1L, is.na(flag) ~ 0.5, TRUE ~ NA),
        typed_na = dplyr::case_when(flag ~ NA_character_, .default = s),
        captured = dplyr::case_when(x > limit ~ label, s == "q" ~ s),
        logical = dplyr::case_when(i > 5 ~ x > 0, .default = flag),
        nested = dplyr::case_when(flag ~ dplyr::case_when(x > 1 ~ "a", TRUE ~ "b"), .default = "c"),
        computed = dplyr::case_when(i %% 2 == 0 ~ i * 2, TRUE ~ x + 1)))
    # A case after TRUE is never reached but still widens the type.
    same(function(t) dplyr::mutate(t, a = dplyr::case_when(flag ~ 1L, TRUE ~ 2L, i > 1 ~ 0.5)))
    same(function(t) dplyr::filter(t, dplyr::case_when(flag ~ x > 0, .default = FALSE)))
    same(function(t) dplyr::arrange(dplyr::summarise(t,
        n = sum(dplyr::case_when(i > 4 ~ 1L, .default = 0L)), .by = g), g))
    same(function(t) dplyr::arrange(dplyr::count(t, k = dplyr::case_when(i > 4 ~ "big", TRUE ~ "small")), k))
})

test_that("case_when takes dates and timestamps", {
    t <- ibex_tbl(cases, fallback = "error")
    verbs <- function(t) dplyr::mutate(t,
        a = dplyr::case_when(flag ~ d, .default = as.Date(NA)),
        b = dplyr::case_when(flag ~ p, .default = u),
        c = dplyr::case_when(flag ~ u, .default = p),
        e = dplyr::case_when(flag ~ d, .default = p))
    got <- dplyr::collect(verbs(t))
    expect_equal(got, verbs(cases))
    expect_identical(attr(got$b, "tzone"), "America/New_York")
    expect_identical(attr(got$c, "tzone"), "UTC")
})

test_that("case_when leaves the rest to dplyr", {
    t <- ibex_tbl(cases, fallback = "error")
    yes <- TRUE
    unsupported <- function(...) expect_error(dplyr::mutate(t, ...), class = "ibex_translation_error")
    unsupported(a = dplyr::case_when(x > 1 ~ "a", .default = 1))
    unsupported(a = dplyr::case_when(x > 1 ~ 1, .ptype = double()))
    unsupported(a = dplyr::case_when(TRUE ~ 1))
    unsupported(a = dplyr::case_when(yes ~ x))
    unsupported(a = dplyr::case_when(i ~ x))
    unsupported(a = dplyr::case_when(x > 1 ~ NA))
    unsupported(a = dplyr::case_when(mean(x, na.rm = TRUE) > 1 ~ x))

    replay <- ibex_tbl(cases, fallback = "collect")
    verbs <- function(t) dplyr::mutate(t, a = dplyr::case_when(mean(x, na.rm = TRUE) > 1 ~ 1))
    expect_equal(verbs(replay), verbs(cases))
})
