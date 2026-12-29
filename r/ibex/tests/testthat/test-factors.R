# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Factors: their levels, in every verb, and cut() and factor(). Each query gives
# what dplyr gives, natively.
rows <- function() {
    size <- c("low", "mid", "high", "none")
    tibble::tibble(
        i = 1:8,
        f = factor(c("mid", "low", "high", NA, "low", "mid", "high", "low"), levels = size),
        h = factor(c("b", "a", "b", "a", "a", "b", "a", "b"), levels = c("b", "a")),
        o = factor(c("l", "m", "l", "m", NA, "l", "m", "l"), levels = c("m", "l"), ordered = TRUE),
        s = c("b", "a", "B", "A", "b", "c", NA, "a"),
        x = c(5, 3, 8, 1, 2, NaN, NA, 9)
    )
}
expect_native <- function(..., input = rows()) {
    for (query in list(...)) {
        info <- paste(deparse(body(query)), collapse = " ")
        for (data in list(input, input[0, ])) {
            got <- dplyr::collect(query(ibex_tbl(data, fallback = "error")))
            expect_equal(got, query(data), info = info)
        }
    }
}
refuse <- function(...) {
    for (query in list(...)) {
        expect_error(query(ibex_tbl(rows(), fallback = "error")), class = "ibex_translation_error",
                     info = paste(deparse(body(query)), collapse = " "))
    }
}

test_that("rows sort by the levels of a factor", {
    expect_native(
        function(t) dplyr::arrange(t, f),
        function(t) dplyr::arrange(t, dplyr::desc(f), h),
        function(t) dplyr::arrange(t, o, x),
        function(t) dplyr::arrange(dplyr::filter(t, i > 2), f),
        function(t) dplyr::slice_min(t, f, n = 2),
        function(t) dplyr::slice_max(t, f, n = 1, with_ties = FALSE),
        function(t) dplyr::slice_head(dplyr::group_by(t, h, f), n = 1),
        function(t) dplyr::slice_tail(dplyr::group_by(t, f), n = 2),
        function(t) dplyr::mutate(t, a = dplyr::min_rank(f), b = dplyr::dense_rank(dplyr::desc(o)), c = dplyr::consecutive_id(f)),
        function(t) dplyr::mutate(dplyr::group_by(t, f, h), id = dplyr::cur_group_id())
    )
})

test_that("levels and their order survive a query", {
    expect_native(
        function(t) dplyr::filter(t, i > 6),
        function(t) dplyr::select(t, size = f, o),
        function(t) dplyr::relocate(t, o),
        function(t) dplyr::distinct(t, f, o),
        function(t) dplyr::mutate(t, a = dplyr::lag(f), b = dplyr::lead(o, 2), c = rev(f), .by = h),
        function(t) dplyr::mutate(t, a = dplyr::coalesce(f, h)),
        function(t) dplyr::mutate(t, f = i),
        function(t) dplyr::mutate(t, a = as.character(f), b = nchar(as.character(o))),
        function(t) dplyr::mutate(t, a = as.integer(f), b = as.numeric(o) + 1, c = as.factor(f)),
        function(t) dplyr::mutate(t, dplyr::across(tidyselect::where(is.factor), as.integer))
    )
    lazy <- ibex_tbl(rows(), fallback = "error")
    # Groups come in no promised order.
    count <- function(t) dplyr::arrange(dplyr::summarise(t, a = dplyr::first(f), b = dplyr::last(o), .by = c(h)), h)
    expect_equal(dplyr::collect(count(lazy)), count(rows()))
    # compute() keeps them too.
    kept <- dplyr::arrange(dplyr::compute(dplyr::filter(lazy, i > 1)), o, f)
    expect_equal(dplyr::collect(kept), dplyr::arrange(dplyr::filter(rows(), i > 1), o, f))
    refuse(function(t) dplyr::summarise(t, a = max(o)), function(t) dplyr::mutate(t, a = dplyr::if_else(i > 2, f, o)))
})

test_that("factors compare as in R", {
    expect_native(
        function(t) dplyr::filter(t, f == "low"),
        function(t) dplyr::filter(t, f != "low"),
        function(t) dplyr::filter(t, f == "other"),
        function(t) dplyr::filter(t, f %in% c("low", "none")),
        function(t) dplyr::filter(t, o > "m"),
        function(t) dplyr::filter(t, "l" >= o),
        function(t) dplyr::mutate(t, a = o < "l", b = f == f, c = o <= o)
    )
    # These warn or fail in R, which dplyr reports.
    refuse(function(t) dplyr::filter(t, f > "low"), function(t) dplyr::filter(t, f == h),
           function(t) dplyr::filter(t, o < "other"))
})

test_that("a joined key has the levels of both sides", {
    right <- tibble::tibble(f = factor(c("high", "new", "low"), levels = c("new", "high", "low")), z = 1:3)
    lazy <- ibex_tbl(rows(), fallback = "error")
    for (join in list(dplyr::left_join, dplyr::inner_join, dplyr::right_join, dplyr::full_join, dplyr::semi_join)) {
        expect_equal(dplyr::collect(join(lazy, ibex_tbl(right), by = "f")), join(rows(), right, by = "f"))
    }
    other <- tibble::tibble(o = factor("l", levels = c("l", "m"), ordered = TRUE), z = 1)
    expect_error(dplyr::left_join(lazy, ibex_tbl(other), by = "o"), class = "ibex_translation_error")
})

test_that("cut() names the intervals as base R does", {
    for (right in c(TRUE, FALSE)) {
        for (lowest in c(TRUE, FALSE)) {
            expect_native(
                function(t) dplyr::mutate(t, a = cut(x, c(1, 2, 5, 9), right = right, include.lowest = lowest)),
                function(t) dplyr::mutate(t, a = cut(i, c(8, 1, 3), right = right, include.lowest = lowest)),
                function(t) dplyr::mutate(t, a = cut(x, c(-Inf, 2, Inf), right = right, include.lowest = lowest)),
                function(t) dplyr::mutate(t, a = cut(x, c(1, 3, 9), labels = FALSE, right = right, include.lowest = lowest))
            )
        }
    }
    expect_native(
        function(t) dplyr::mutate(t, a = cut(x, c(0, 2, 5, 9), labels = c("a", "b", "a"))),
        function(t) dplyr::mutate(t, a = cut(x, c(0, 2.12345, 9), dig.lab = 5, ordered_result = TRUE)),
        function(t) dplyr::filter(t, cut(x, c(0, 2, 5)) == "(0,2]"),
        function(t) dplyr::mutate(t, a = cut(x - mean(i), c(-5, 0, 5)), .by = h),
        function(t) dplyr::arrange(dplyr::mutate(t, a = cut(x, c(0, 2, 5, 10))), a)
    )
    refuse(function(t) dplyr::mutate(t, a = cut(x, 3)), function(t) dplyr::mutate(t, a = cut(x, c(1, 1, 2))),
           function(t) dplyr::mutate(t, a = cut(x, c(0, 5, 9), labels = "one")), function(t) dplyr::mutate(t, a = cut(s, 1:3)))
})

test_that("factor() takes constant levels", {
    known <- c("c", "b", "a")
    expect_native(
        function(t) dplyr::mutate(t, a = factor(s, levels = known), b = factor(s, c("a", "b"), c("A", "B"))),
        function(t) dplyr::mutate(t, a = factor(i, levels = 1:3), b = factor(i, levels = c("1", "2")), c = factor(x, c(1, 2, 3), "v")),
        function(t) dplyr::mutate(t, a = factor(i > 2, levels = c(TRUE, FALSE), labels = c("yes", "no"))),
        function(t) dplyr::mutate(t, a = factor(f, levels = c("high", "low", "mid"), labels = c("H", "L", "L"))),
        function(t) dplyr::mutate(t, a = factor(o, levels = c("l", "m")), b = ordered(s, levels = known)),
        function(t) dplyr::arrange(dplyr::mutate(t, a = factor(s, levels = known)), a)
    )
    refuse(function(t) dplyr::mutate(t, a = factor(s)), function(t) dplyr::mutate(t, a = as.factor(s)),
           function(t) dplyr::mutate(t, a = factor(x, levels = c(1, 1.5))),
           function(t) dplyr::mutate(t, a = factor(i, levels = c("a", "b"))),
           function(t) dplyr::mutate(t, a = factor(s, levels = c("a", "a"))))
})

test_that("rev() turns the rows of a group around", {
    expect_native(
        function(t) dplyr::mutate(t, a = rev(i), b = rev(s), c = rev(x), d = rev(o)),
        function(t) dplyr::mutate(dplyr::group_by(t, h), a = rev(i), b = rev(s), c = rev(cumsum(rev(i)))),
        function(t) dplyr::filter(t, rev(i) > 3)
    )
    refuse(function(t) dplyr::mutate(t, a = rev(3)))
})

test_that("if_else() and case_when() give factors with the levels of all values", {
    expect_native(
        function(t) dplyr::mutate(t, a = dplyr::if_else(i > 2, f, h), b = dplyr::if_else(x > 2, h, f, h)),
        function(t) dplyr::mutate(t, a = dplyr::if_else(i > 2, o, NA), b = dplyr::if_else(i > 2, f, factor("new"))),
        function(t) dplyr::mutate(t, a = dplyr::case_when(x > 4 ~ f, i > 3 ~ h), b = dplyr::case_when(i > 3 ~ factor("q"), .default = f)),
        function(t) dplyr::arrange(dplyr::mutate(t, a = dplyr::if_else(i > 2, f, h)), a)
    )
})
