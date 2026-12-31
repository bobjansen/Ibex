# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Window functions in mutate() and filter(). Each query gives what dplyr gives, natively.
values <- tibble::tibble(
    g = c("b", "a", "b", NA, "a", "b", "a", NA, "b", "a"),
    h = c(1L, 1L, 2L, 2L, 1L, 1L, NA, 2L, 2L, 1L),
    i = c(3L, -2L, 3L, 7L, 5L, 0L, 5L, 5L, 1L, -2L),
    n = c(3L, 1L, NA, 7L, 5L, NA, 5L, 5L, 1L, 9L),
    x = c(2.5, 1, NaN, -1, 1, Inf, NA, 0, 2.5, 4),
    y = c(1.5, 2.5, 1.5, 4, 8, 0.5, 3, 3, 2, 1),
    s = c("x", "y", "y", "", NA, "Z", "Z", "x", "x", "\u00e9"),
    b = c(TRUE, TRUE, NA, FALSE, TRUE, TRUE, TRUE, NA, FALSE, TRUE),
    d = as.Date("2026-01-01") + c(1, 1, NA, 0, 5, 5, 2, 3, 3, 1),
    p = as.POSIXct("2026-01-01", tz = "America/New_York") + 3600 * c(1, 1, NA, 0, 5, 5, 2, 3, 3, 1)
)
same <- function(...) {
    dots <- rlang::enquos(...)
    lazy <- ibex_tbl(values, fallback = "error")
    empty <- values[0, ]
    for (verbs in list(
        function(t) dplyr::mutate(t, !!!dots),
        function(t) dplyr::mutate(dplyr::group_by(t, g), !!!dots),
        function(t) dplyr::mutate(t, !!!dots, .by = c(g, h))
    )) {
        expect_equal(dplyr::collect(verbs(lazy)), verbs(values))
        expect_equal(dplyr::collect(verbs(ibex_tbl(empty, fallback = "error"))), verbs(empty))
    }
}
same_filter <- function(...) {
    dots <- rlang::enquos(...)
    lazy <- ibex_tbl(values, fallback = "error")
    expect_equal(dplyr::collect(dplyr::filter(lazy, !!!dots)), dplyr::filter(values, !!!dots))
    expect_equal(dplyr::collect(dplyr::filter(lazy, !!!dots, .by = g)), dplyr::filter(values, !!!dots, .by = g))
    expect_equal(dplyr::collect(dplyr::filter(dplyr::group_by(lazy, g, h), !!!dots)),
                 dplyr::filter(dplyr::group_by(values, g, h), !!!dots))
}
refuse <- function(...) {
    expect_error(dplyr::mutate(ibex_tbl(values, fallback = "error"), ...), class = "ibex_translation_error")
}

test_that("running values are missing from the first missing one on", {
    same(a = cumsum(i), c = cumsum(n), e = cumsum(x), f = cumsum(b))
    same(a = cumprod(i), c = cumprod(n), e = cumprod(y), f = cumprod(x))
    same(a = cummax(i), c = cummax(n), e = cummax(x), f = cummax(y), k = cummax(b))
    same(a = cummin(i), c = cummin(n), e = cummin(x), f = cummin(y))
    same(a = dplyr::cummean(i), c = dplyr::cummean(n), e = dplyr::cummean(y))
    same(a = dplyr::cumany(i > 3), c = dplyr::cumall(i > -2), e = dplyr::cumany(b), f = dplyr::cumall(b))
    same(a = cummax(y) - y, c = cumsum(y) / sum(y), e = cumsum(y / sum(y)), f = cummax(cumsum(i)))
    # An NA after a NaN: cumsum() and its kin give NA from there on.
    mixed <- tibble::tibble(x = c(1, NaN, 2, NA, 3))
    query <- function(t) dplyr::mutate(t, a = cummax(x), b = cummin(x), c = cumprod(x), e = cumsum(x))
    got <- dplyr::collect(query(ibex_tbl(mixed, fallback = "error")))
    for (name in c("a", "b", "c", "e")) {
        expect_identical(is.nan(got[[name]]), c(FALSE, TRUE, TRUE, FALSE, FALSE), info = name)
        expect_identical(is.na(got[[name]]), c(FALSE, TRUE, TRUE, TRUE, TRUE), info = name)
    }
    refuse(a = cummax(d))
    refuse(a = cummax(s))
    refuse(a = cummax(2))
    refuse(a = dplyr::cumany(x))
    refuse(a = sum(cummax(2)))
})

test_that("ranks take columns, expressions and desc()", {
    same(a = dplyr::min_rank(i), c = dplyr::min_rank(dplyr::desc(i)), e = dplyr::min_rank(dplyr::desc(x)), f = dplyr::min_rank(-x),
         k = dplyr::min_rank(dplyr::desc(d)), l = dplyr::min_rank(dplyr::desc(p)), m = dplyr::min_rank(b))
    same(a = dplyr::dense_rank(dplyr::desc(n)), c = dplyr::dense_rank(s), e = dplyr::row_number(dplyr::desc(x)),
         f = dplyr::row_number(y * 2), k = dplyr::dense_rank(abs(i)))
    same(a = dplyr::percent_rank(i), c = dplyr::percent_rank(x), e = dplyr::percent_rank(dplyr::desc(n)),
         f = dplyr::cume_dist(dplyr::desc(x)), k = dplyr::cume_dist(d))
    same(a = dplyr::min_rank(y - mean(y)), c = dplyr::min_rank(cumsum(i)), e = dplyr::min_rank(dplyr::desc(cumsum(i))))
    same(a = rank(i), c = rank(n), e = rank(x), f = rank(-y), k = rank(d), l = rank(b))
    same(a = rank(n, na.last = "keep"), c = rank(x, na.last = FALSE), e = rank(x, ties.method = "min"),
         f = rank(n, na.last = "keep", ties.method = "first"), k = rank(n, ties.method = "max", na.last = FALSE))
    refuse(a = dplyr::min_rank(dplyr::desc(s)))
    refuse(a = rank(s))
    refuse(a = rank(i, ties.method = "random"))
    refuse(a = rank(i, na.last = NA))
    refuse(a = dplyr::min_rank(3))
})

test_that("ntile fills the first buckets", {
    for (buckets in c(1, 2, 3, 4, 7, 20)) {
        same(a = dplyr::ntile(i, !!buckets), c = dplyr::ntile(x, !!buckets), e = dplyr::ntile(dplyr::desc(n), !!buckets),
             f = dplyr::ntile(n = !!buckets), k = dplyr::ntile(dplyr::row_number(), !!buckets))
    }
    buckets <- 3L
    same(a = dplyr::ntile(i, buckets))
    refuse(a = dplyr::ntile(i, h))
    refuse(a = dplyr::ntile(i, 2.5))
})

test_that("runs and groups are numbered", {
    same(k = dplyr::cur_group_id(), l = dplyr::cur_group_id() + dplyr::n())
    skip_if_not("consecutive_id" %in% getNamespaceExports("dplyr"))
    same(a = dplyr::consecutive_id(g), c = dplyr::consecutive_id(b, i > 2), e = dplyr::consecutive_id(p), f = dplyr::consecutive_id(n))
    runs <- tibble::tibble(x = c(NaN, NaN, NA, NA, 1, 1, NaN, NA))
    query <- function(t) dplyr::mutate(t, a = dplyr::consecutive_id(x))
    expect_equal(dplyr::collect(query(ibex_tbl(runs, fallback = "error"))), query(runs))
    # Every type of key, with its missing value last.
    for (key in c("i", "n", "x", "b", "d", "p", "s")) {
        query <- function(t) dplyr::mutate(dplyr::group_by(t, .data[[key]], h), id = dplyr::cur_group_id())
        expect_equal(dplyr::collect(query(ibex_tbl(values, fallback = "error"))), query(values), info = key)
    }
})

test_that("scale() and findInterval()", {
    same(a = scale(y)[, 1], c = as.numeric(scale(i)), e = as.vector(scale(n)))
    equal <- tibble::tibble(x = rep(0.1, 7), y = c(0.3, rep(NA, 6)))
    query <- function(t) dplyr::mutate(t, a = scale(x)[, 1], b = scale(y)[, 1])
    expect_equal(dplyr::collect(query(ibex_tbl(equal, fallback = "error"))), query(equal))
    cuts <- c(0, 1, 2.5)
    same(a = findInterval(x, cuts), c = findInterval(n, c(1, 5)), e = findInterval(y, 2))
    refuse(a = scale(y, center = FALSE)[, 1])
    refuse(a = findInterval(x, cuts, left.open = TRUE))
    refuse(a = findInterval(x, c(2, 1)))
})

test_that("shifts take grouped values and a captured offset", {
    k <- 2
    same(a = dplyr::lag(i, k), c = dplyr::lag(cumsum(i)), e = dplyr::lead(y - mean(y)), f = cumsum(dplyr::lag(i, default = 0L)))
    refuse(a = dplyr::lag(i, h))
})

test_that("conditionals read the group", {
    same(a = dplyr::if_else(y > mean(y), y, 0), c = dplyr::if_else(dplyr::row_number() == 1, "first", s),
         f = dplyr::if_else(i > dplyr::lag(i), i, 0L, missing = -1L))
    same(a = dplyr::case_when(dplyr::row_number() == 1 ~ 0, y > mean(y) ~ 1, y < dplyr::lag(y) ~ mean(y), .default = y))
    query <- function(t) dplyr::mutate(t, a = ifelse(y == max(y), 1, 0), .by = g)
    expect_equal(dplyr::collect(query(ibex_tbl(values, fallback = "error"))), query(values))
    refuse(a = dplyr::if_else(mean(y) > 1, y, 0))
    refuse(a = dplyr::case_when(dplyr::n() > 1 ~ y))
})

test_that("filter() reads window functions of the rows it had", {
    same_filter(i > dplyr::lag(i))
    same_filter(cumsum(i) > 5, y > 1)
    same_filter(y > 1, dplyr::lag(y) > 1)
    same_filter(dplyr::cumall(i > -2))
    same_filter(y == cummax(y))
    same_filter(dplyr::min_rank(dplyr::desc(x)) <= 2)
    same_filter(dplyr::min_rank(dplyr::desc(d)) <= 2 | dplyr::ntile(y, 2) == 1)
    same_filter(dplyr::percent_rank(y) >= 0.5)
    same_filter(dplyr::cur_group_id() == 2)
})

test_that("window functions leave no trace, also with a time index", {
    lazy <- ibex_tbl(values, fallback = "error")
    query <- function(t) dplyr::mutate(t, r = dplyr::min_rank(dplyr::desc(x)), .keep = "used")
    expect_equal(dplyr::collect(query(lazy)), query(values))
    rows <- values[order(values$p, na.last = NA), ]
    frame <- as_timeframe(ibex_tbl(rows, fallback = "error"), "p")
    query <- function(t) dplyr::mutate(t, r = dplyr::min_rank(dplyr::desc(x)), id = dplyr::cur_group_id(), m = cummax(y), .by = g)
    result <- query(frame)
    expect_identical(result$time_index, "p")
    expect_equal(dplyr::collect(result), query(rows))
})
