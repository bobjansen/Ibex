# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

everyday_input <- function() {
    tibble::tibble(
        id = 1:14,
        k = c(1L, 2L, 1L, 2L, 1L, 2L, 1L, 2L, 3L, 1L, 3L, 4L, 4L, 1L),
        g = c("b", "a", "C", "b", "a", "a", "B", "C", "b", "b", "a", "a", "a", "b"),
        h = c("x", NA, "Y", "x", "y", NA, "x", "y", NA, "Y", NA, "y", "x", "x"),
        y = c(1, 0, 2.25, -1.5, 0, 7, 1, 1, 2.25, 0, 7, -1.5, 1, 1),
        x = c(NA, 1, 2, NaN, 3.5, 1, NaN, -4, NA, 2, NaN, 2, 2, NA),
        i = c(NA, 1L, 2L, 4L, 1L, 1L, 3L, NA, NA, 2L, NA, 4L, 2L, 3L),
        b = c(TRUE, NA, FALSE, TRUE, TRUE, FALSE, NA, FALSE, TRUE, TRUE, FALSE, NA, NA, FALSE),
        d = as.Date("2026-01-01") + c(3, NA, 1, 1, 0, 9, 4, 5, NA, 2, NA, 6, 6, 8),
        e = as.Date("2026-02-01") + c(0, 5, 2, 2, 9, 1, 3, 3, 4, 8, 7, 6, 0, 1),
        f = factor(c("lo", "hi", "mid", "lo", "hi", "hi", "mid", "lo", "lo", "mid", "hi", "lo", "mid", "mid"),
                   levels = c("lo", "mid", "hi")),
        p = as.POSIXct("2026-01-01", tz = "UTC") + 60 * c(0, 1, 0, 2, 3, 3, 4, 1, 1, 0, 5, 5, 5, 6)
    )
}

# Each expression gives in Ibex what it gives in dplyr, for the table and by group.
expect_everyday <- function(verb, ..., input = everyday_input()) {
    plain <- function(t) lapply(t, function(v) if (is.integer(v)) as.double(v) else unname(v))
    for (expr in rlang::enquos(...)) {
        for (grouped in c(FALSE, TRUE)) {
            run <- function(t) {
                value <- if (grouped) rlang::inject(verb(t, v = !!expr, .by = k)) else rlang::inject(verb(t, v = !!expr))
                suppressWarnings(as.data.frame(dplyr::collect(value)))
            }
            info <- paste(rlang::as_label(expr), if (grouped) "by group")
            expect_equal(plain(run(ibex_tbl(input, fallback = "error"))), plain(run(input)), info = info)
        }
    }
}

refuses <- function(verb, ...) {
    for (expr in rlang::enquos(...)) {
        expect_error(rlang::inject(verb(ibex_tbl(everyday_input(), fallback = "error"), v = !!expr)),
                     class = "ibex_translation_error", info = rlang::as_label(expr))
    }
}

test_that("a summary may reduce what is computed for every row", {
    away <- function(v) abs(v - mean(v))
    expect_everyday(dplyr::summarise,
        mean(abs(y - mean(y))), sum(away(y)), mean(away(x)), max(cumsum(y)), min(cummax(x)), sum(cumsum(i)),
        sum(y > dplyr::lag(y)), sum(y > dplyr::lag(y), na.rm = TRUE), sum(x[x > mean(x, na.rm = TRUE)], na.rm = TRUE),
        sum(rank(y)), sum(dplyr::min_rank(y) == 1), max(dplyr::ntile(y, 3)), dplyr::n_distinct(dplyr::lag(g)),
        sum(pmax(y, mean(y))), stats::cor(y, cumsum(y)), max(dplyr::row_number()), h[y == max(y)][1])
    expect_everyday(dplyr::mutate, y / max(cumsum(id)), mean(abs(y - mean(y))), sum(y > dplyr::lag(y), na.rm = TRUE))
    # A single value is reduced once, and not once for each row.
    one <- function(v) mean(v)
    refuses(dplyr::summarise, sum(mean(y)), sum(one(y)), sum(mean(y) + dplyr::n()), sum(y[1]), sum(ifelse(mean(y) > 1, y, 0)))
    input <- everyday_input()
    fields <- function(t) dplyr::summarise(t, m = mean(y), v = mean(abs(y - m)), .by = k)
    expect_equal(dplyr::collect(fields(ibex_tbl(input, fallback = "error"))), fields(input))
    again <- function(t) dplyr::summarise(t, y = mean(y), v = sum(y), .by = k)
    expect_equal(as.data.frame(dplyr::collect(suppressMessages(again(ibex_tbl(input))))), as.data.frame(again(input)))
    # Inside a window() a reduction is one over the window.
    expect_error(dplyr::mutate(window(ibex_tbl(input, fallback = "error"), "3 rows"), v = mean(abs(y - mean(y)))),
                 class = "ibex_translation_error")
})

test_that("diff() is native in a summary and after a first value", {
    expect_everyday(dplyr::summarise,
        sum(diff(y)), mean(diff(y)), max(abs(diff(y))), sum(diff(x), na.rm = TRUE), stats::sd(diff(y)), stats::median(diff(y)),
        sum(diff(y) > 0), any(diff(y) < 0), all(diff(i) >= 0), sum(diff(y) * diff(id)), mean(diff(log(id))))
    expect_everyday(dplyr::mutate, c(NA, diff(y)), c(0, diff(y)), c(0L, diff(i)), c(1.5, diff(id)), diff(c(NA, x)),
                    cumsum(c(0, diff(y))))
    refuses(dplyr::summarise, sum(diff(y) * y))
    refuses(dplyr::mutate, c(1, y), c(NA, diff(d)))
})

test_that("row numbers have their other names", {
    expect_everyday(dplyr::mutate, seq_along(g), seq_len(dplyr::n()), 1:dplyr::n(), dplyr::n():1, cumsum(y) / seq_along(y))
    expect_everyday(dplyr::summarise, sum(1:dplyr::n() * y), sum(seq_along(y)))
    refuses(dplyr::mutate, seq_along(1:3), seq_len(14))
})

test_that("equal rows are found natively", {
    expect_everyday(dplyr::mutate, duplicated(x), !duplicated(g), duplicated(h) & y > 0, duplicated(f), duplicated(p),
                    duplicated(paste(g, h)), cumsum(duplicated(g)))
    expect_everyday(dplyr::summarise, sum(duplicated(x)), sum(!duplicated(h)), sum(y[!duplicated(g)]), sum(duplicated(d)),
                    dplyr::n_distinct(x, h), dplyr::n_distinct(x, h, na.rm = TRUE), dplyr::n_distinct(g, i, b),
                    dplyr::n_distinct(f, p))
    input <- everyday_input()
    first <- function(t) dplyr::filter(t, !duplicated(g))
    expect_equal(as.data.frame(dplyr::collect(first(ibex_tbl(input, fallback = "error")))), as.data.frame(first(input)))
    refuses(dplyr::mutate, duplicated(g, fromLast = TRUE))
})

test_that("rows are reduced across columns", {
    expect_everyday(dplyr::mutate,
        rowSums(dplyr::across(c(x, y))), rowSums(dplyr::across(c(x, i)), na.rm = TRUE), rowMeans(dplyr::pick(y, id)),
        rowMeans(dplyr::across(c(x, y, i)), na.rm = TRUE), rowSums(is.na(dplyr::across(tidyselect::everything()))),
        rowSums(dplyr::across(c(x, y)) > 1, na.rm = TRUE), rowSums(cbind(x, i, b), na.rm = TRUE),
        pmin(x, y, na.rm = TRUE), pmax(x, x, na.rm = TRUE), pmin(i, id, na.rm = TRUE), pmax(d, e, na.rm = TRUE),
        pmax(x, y, i, na.rm = TRUE), pmin(x, 0, na.rm = TRUE), pmax(x, y, na.rm = FALSE))
    expect_everyday(dplyr::summarise, max(x, y, na.rm = TRUE), max(x, y), min(i, id, na.rm = TRUE), max(-Inf, y), sum(i, id),
                    max(c(1, 9), y))
    refuses(dplyr::mutate, rowSums(dplyr::across(c(g, h))), rowSums(cbind(y, 1)))
})

test_that("differences of dates are numbers of days", {
    expect_everyday(dplyr::mutate, as.numeric(d - dplyr::lag(d)), as.integer(e - d), as.integer(d - min(d, na.rm = TRUE)),
                    as.numeric(d - as.Date("2026-01-01")))
    # Where every date is missing, R has an infinity.
    expect_everyday(dplyr::summarise, as.numeric(max(d) - min(d)), as.numeric(max(d, na.rm = TRUE) - min(d, na.rm = TRUE)),
                    as.integer(max(d, na.rm = TRUE) - min(d, na.rm = TRUE)), max(d, na.rm = TRUE) - min(d, na.rm = TRUE) > 3)
    refuses(dplyr::mutate, as.numeric(p - dplyr::lag(p)))
})

test_that("ends, places and pairs are native", {
    expect_everyday(dplyr::summarise,
        anyNA(x), anyNA(y), range(y)[1], range(x, na.rm = TRUE)[2], head(y, 1), tail(x, 1), head(f, 1), sum(head(y, 3)),
        mean(tail(x, 2), na.rm = TRUE), length(na.omit(x)), mean(na.omit(x)), dplyr::first(y[y > 1]), dplyr::last(y[x > 1]),
        dplyr::first(x[b]), y[x > 1][3], length(which(x > 1)), stats::quantile(y, 0.3, type = 7, names = FALSE),
        stats::cor(x, y, use = "pairwise.complete.obs"))
    expect_everyday(dplyr::mutate, match(g, c("b", "a")), match(x, c(2, 1)), match(f, c("hi", "lo")), is.element(g, c("a", "b")),
                    proportions(y), y - head(y, 1), (y - range(y)[1]) / (range(y)[2] - range(y)[1]))
    refuses(dplyr::mutate, match(g, c("a", "a")), match(g, c("a", NA)), sort(y), order(y))
    pairs <- tibble::tibble(x = c(1, NA), y = c(NA, 1))
    expect_error(dplyr::collect(dplyr::summarise(ibex_tbl(pairs, fallback = "error"), v = stats::cor(x, y, use = "complete.obs"))),
                 "no complete element pairs")
})

test_that("text is joined in sorted order, in the language of the session", {
    expect_everyday(dplyr::summarise,
        paste(sort(g), collapse = ","), paste(sort(unique(g)), collapse = ","), paste(unique(sort(g)), collapse = ","),
        paste(sort(unique(h)), collapse = "|"), paste(sort(x), collapse = ","), paste(sort(unique(y), decreasing = TRUE), collapse = ","),
        toString(sort(i)), paste(sort(f), collapse = ","), paste(sort(d), collapse = ","), paste(sort(y[y > 0]), collapse = ","),
        paste(h[order(y)], collapse = ","), paste(id[order(x)], collapse = ","), paste(id[order(-y)], collapse = ","),
        paste(id[order(y, decreasing = TRUE)], collapse = ","), paste(rev(g), collapse = ""), paste(head(g, 3), collapse = ","),
        paste(na.omit(h), collapse = ","), paste(cumsum(id), collapse = ","))
    input <- everyday_input()
    both <- function(t) dplyr::summarise(t, a = paste(sort(unique(g)), collapse = ","), b = sum(y), c = mean(cumsum(y)), .by = k)
    expect_equal(dplyr::collect(both(ibex_tbl(input, fallback = "error"))), both(input))
    # The rows have one order at a time.
    for (run in list(
        function(t) dplyr::summarise(t, a = paste(sort(g), collapse = ","), b = paste(sort(i), collapse = ","), .by = k),
        function(t) dplyr::summarise(t, a = paste(sort(g), collapse = ","), b = paste(g, collapse = ","), .by = k),
        function(t) dplyr::summarise(t, a = paste(sort(g), collapse = ","), b = dplyr::first(id), .by = k)
    )) {
        expect_error(run(ibex_tbl(input, fallback = "error")), class = "ibex_translation_error")
        expect_equal(as.data.frame(dplyr::collect(suppressMessages(run(ibex_tbl(input))))), as.data.frame(run(input)))
    }
})

test_that("everyday calls take a table without rows, and constants", {
    empty <- everyday_input()[0, ]
    expect_everyday(dplyr::summarise, sum(diff(y)), max(cumsum(y)), mean(abs(y - mean(y))), sum(!duplicated(g)), dplyr::n_distinct(g, h),
                    paste(sort(unique(g)), collapse = ","), anyNA(x), sum(head(y, 3)), input = empty)
    expect_everyday(dplyr::mutate, duplicated(g), seq_along(y), c(NA, diff(y)), rowSums(dplyr::across(c(x, y))), input = empty)
    limits <- c(3, 1, 2)
    expect_everyday(dplyr::mutate, y > head(limits, 1), y + match("b", letters), y > sort(limits)[2], y > limits[2], id * seq_len(1))
})
