# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

groups <- tibble::tibble(
    g = c(1L, 1L, 1L, 1L, 2L, 2L, 2L, 3L),
    x = c(1.5, NA, 4, 2.5, 7, 7, 1, NA),
    y = c(3, 1, 2, 2, -1, 5, 0, 4),
    w = c(1, 0, 2, 1, 0, 3, 1, 1),
    i = c(4L, 2L, NA, 1L, 3L, 3L, 5L, NA),
    b = c(TRUE, FALSE, NA, TRUE, FALSE, FALSE, FALSE, NA),
    s = c("d", "a", NA, "b", "e", "c", "f", "g"),
    p = as.POSIXct("2026-01-01", tz = "Europe/Paris") + c(3, 1, NA, 2, 9, 8, 7, 4)
)

# The same on an ibex_tbl, without a fallback, as on a data frame: whole, and by group.
expect_summary <- function(...) {
    dots <- rlang::enquos(...)
    run <- function(t) suppressWarnings(dplyr::summarise(t, !!!dots))
    plain <- function(t) as.data.frame(lapply(t, unname))
    by_group <- function(t) dplyr::arrange(dplyr::collect(run(dplyr::group_by(t, g))), g)
    lazy <- ibex_tbl(groups, fallback = "error")
    expect_equal(plain(dplyr::collect(run(lazy))), plain(run(groups)))
    expect_equal(plain(by_group(lazy)), plain(by_group(groups)))
}

test_that("spread and quantiles are native", {
    expect_summary(a = var(x), b2 = var(y), c = var(x, na.rm = TRUE), d = cov(y, w), e = cov(x, y))
    expect_summary(a = quantile(y, 0.3), b2 = quantile(x, 0.9, na.rm = TRUE), c = IQR(y), d = IQR(i, na.rm = TRUE))
    expect_summary(a = median(x, na.rm = TRUE), b2 = diff(range(y)), c = diff(range(x, na.rm = TRUE)))
    lazy <- ibex_tbl(groups, fallback = "error")
    expect_error(dplyr::collect(dplyr::summarise(lazy, a = quantile(x, 0.5))))
})

test_that("weighted means, any() and all() are native", {
    expect_summary(a = weighted.mean(y, w), b2 = weighted.mean(x, w), c = weighted.mean(x, w, na.rm = TRUE),
                   d = weighted.mean(y, i, na.rm = TRUE))
    expect_summary(a = any(b), b2 = all(b), c = any(b, na.rm = TRUE), d = all(b, na.rm = TRUE), e = any(y > 4), f = all(y > -2))
})

test_that("sizes are native", {
    expect_summary(a = length(x), b2 = length(unique(x)), c = length(unique(s)), d = length(x[b]))
})

test_that("a subset is reduced", {
    expect_summary(a = sum(y[b]), b2 = sum(y[b], na.rm = TRUE), c = mean(x[y > 0], na.rm = TRUE), d = mean(y[y > 0]),
                   e = max(y[w > 0]), f = min(x[w > 0]), h = sd(y[w > 0]), j = var(x[w > 0]),
                   k = median(x[y > 1], na.rm = TRUE))
})

test_that("a position in the group is native", {
    expect_summary(a = dplyr::first(x), b2 = dplyr::last(x), c = dplyr::nth(s, 2), d = dplyr::nth(y, -2),
                   e = dplyr::nth(i, 9), f = x[1], h = s[3])
    expect_summary(a = dplyr::first(s, order_by = i), b2 = dplyr::last(s, order_by = i),
                   c = dplyr::nth(y, 2, order_by = s), d = dplyr::first(s, order_by = dplyr::desc(x)),
                   e = dplyr::last(p, order_by = y))
    expect_summary(a = s[which.max(y)], b2 = y[which.min(w)], c = p[which.min(y)])
    by_group <- function(t) dplyr::arrange(dplyr::collect(dplyr::summarise(t, a = s[dplyr::n()], .by = g)), g)
    expect_equal(by_group(ibex_tbl(groups, fallback = "error")), by_group(groups))
    # dplyr refuses the group without a value, and so does the native query.
    expect_error(dplyr::collect(dplyr::summarise(ibex_tbl(groups, fallback = "error"), a = s[which.max(x)], .by = g)),
                 "which.max")
})

test_that("a field reads those before it", {
    expect_summary(total = sum(y), n = dplyr::n(), mean = total / n, twice = mean * 2)
    expect_summary(a = mean(y), b2 = dplyr::if_else(a > 1, "high", "low"),
                   c = dplyr::case_when(dplyr::n() < 2 ~ NA, a > 1 ~ sd(y), .default = 0))
    expect_error(dplyr::summarise(ibex_tbl(groups, fallback = "error"), a = sum(y), b = sum(a)),
                 class = "ibex_translation_error")
})

test_that("the texts of the rows are joined", {
    k <- 7
    expect_summary(a = paste(s, collapse = ", "), b2 = paste(s, i, sep = "-", collapse = " "), c = paste0("<", s, ">", collapse = ""),
                   d = paste(x, collapse = "\"\\"), e = paste("n", k, s, collapse = ";"), f = toString(i))
    expect_summary(a = paste(unique(s), collapse = ","), b2 = toString(unique(y)), c = paste(s[b], collapse = ","),
                   d = nchar(paste(toupper(s), collapse = "")), e = paste(dplyr::n(), toString(b)))
    skip_if_not_installed("stringr")
    expect_summary(a = stringr::str_flatten(s, "-"), b2 = stringr::str_flatten(s, "-", na.rm = TRUE),
                   c = stringr::str_c(s, collapse = ""), d = stringr::str_flatten(y))
    none <- function(t) dplyr::collect(dplyr::summarise(dplyr::filter(t, y > 99), a = toString(s), b = paste("k", s, collapse = ""),
                                                        c = paste(s, i, collapse = ""), d = prod(y), e = mad(y)))
    expect_equal(none(ibex_tbl(groups, fallback = "error")), none(groups))
    expect_error(dplyr::summarise(ibex_tbl(groups, fallback = "error"), a = stringr::str_flatten(s, ", ", last = " and ")),
                 class = "ibex_translation_error")
})

test_that("prod(), mad() and cur_group_id() are native", {
    expect_summary(a = prod(x), b2 = prod(x, na.rm = TRUE), c = prod(y), d = prod(b), e = prod(y[w > 0]), f = prod(i, na.rm = TRUE))
    expect_summary(a = mad(y), b2 = mad(x), c = mad(x, na.rm = TRUE), d = mad(y, constant = 1), e = mad(y[w > 0], na.rm = TRUE))
    expect_summary(id = dplyr::cur_group_id(), total = sum(y))
    by <- function(t) dplyr::arrange(dplyr::collect(dplyr::summarise(t, id = dplyr::cur_group_id(), .by = s)), id)
    expect_equal(by(ibex_tbl(groups, fallback = "error")), by(groups))
    each <- function(t) dplyr::collect(dplyr::mutate(t, a = prod(y), b = mad(y), c = toString(s), .by = g))
    expect_equal(each(ibex_tbl(groups, fallback = "error")), each(groups))
    expect_error(dplyr::summarise(ibex_tbl(groups, fallback = "error"), a = mad(y, center = 0)), class = "ibex_translation_error")
})

test_that("a summary reads a column by the .data pronoun", {
    input <- tibble::tibble(g = c("a", "a", "b"), q = c(1, 2, -1), b = c(TRUE, NA, FALSE))
    name <- "q"
    run <- function(t) {
        dplyr::summarise(t, total = sum(.data$q), more = max(.data[[name]] * 2), high = sum(.data$q > 0),
                         share = mean(.data$q > 0), known = sum(.data$b, na.rm = TRUE), .by = g)
    }
    actual <- dplyr::arrange(dplyr::collect(run(ibex_tbl(input, fallback = "error"))), g)
    expect_equal(actual, run(input))
    # Outside an aggregate it is still no summary.
    expect_error(dplyr::summarise(ibex_tbl(input, fallback = "error"), a = sum(q) + .data$q),
                 class = "ibex_translation_error")
})
