# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

numbers <- tibble::tibble(
    x = c(1.25, -2.5, 0.15, NaN, NA, Inf, -Inf, 0, 1e10),
    y = c(2, 0, NA, 1, 0, 3, 0.5, -1, 2.5),
    i = c(3L, NA, 0L, -2L, 7L, 1L, 0L, 2L, 3L),
    b = c(TRUE, FALSE, NA, TRUE, FALSE, TRUE, NA, FALSE, TRUE),
    s = c("a", "b", NA, "", "c", "a", "b", "zz", NA),
    u = c("3.7", " 4 ", "1e3", "abc", "", NA, "TRUE", "F", "1e400"),
    g = c(1L, 1L, 1L, 2L, 2L, 2L, 3L, 3L, 3L)
)

# `verbs` gives the same on an ibex_tbl, without a fallback, as on a data frame.
expect_native <- function(verbs, data = numbers) {
    quiet <- function(value) suppressWarnings(suppressMessages(value))
    native <- quiet(dplyr::collect(verbs(ibex_tbl(data, fallback = "error"))))
    expect_equal(as.data.frame(native), as.data.frame(quiet(verbs(data))))
}

test_that("arrange() puts NaN last with NA", {
    data <- tibble::tibble(x = c(NaN, 2, NA, 1, NaN, 3), y = c(3, NaN, 1, 2, 1, NA), n = 1:6)
    expect_native(function(t) dplyr::arrange(t, x), data)
    expect_native(function(t) dplyr::arrange(t, dplyr::desc(x)), data)
    expect_native(function(t) dplyr::arrange(t, x, y), data)
    expect_native(function(t) dplyr::arrange(t, dplyr::desc(y), x), data)
    expect_native(function(t) head(dplyr::arrange(t, dplyr::desc(x)), 2), data)
    expect_native(function(t) dplyr::select(dplyr::arrange(t, dplyr::desc(x)), n), data)
    expect_native(function(t) dplyr::arrange(dplyr::group_by(t, n), dplyr::desc(x)), data)
})

test_that("functions of numbers are native", {
    expect_native(function(t) dplyr::mutate(t, a = log2(x), b2 = log10(y), c = log1p(y), d = expm1(y), e = log(y, 2),
                                            f = log(y, base = 3)))
    expect_native(function(t) dplyr::mutate(t, a = sin(y), b2 = cos(i), c = tan(y), d = asin(y / 10), e = acos(y / 10),
                                            f = atan(x), h = sinh(y), j = cosh(y), k = tanh(x), l = atan2(y, i)))
    expect_native(function(t) dplyr::mutate(t, a = sign(x), b2 = sign(i), c = abs(b), d = sqrt(b)))
    expect_native(function(t) dplyr::mutate(t, a = round(x), b2 = round(x, 1), c = round(x, digits = i), d = signif(x, 2),
                                            e = signif(x), f = round(x * 1234.5, -2)))
    expect_native(function(t) dplyr::summarise(dplyr::group_by(t, g), a = round(mean(y, na.rm = TRUE), 1)))
    expect_type(dplyr::collect(dplyr::mutate(ibex_tbl(numbers), r = round(x)))$r, "double")
})

test_that("a power is a double, and that of a missing value follows R", {
    expect_native(function(t) dplyr::mutate(t, a = x^2, b2 = i^2, c = x^3, d = 2^i, e = x^y, f = y^x, h = 1^i, j = i^0,
                                            k = x^-1, l = x^0.5, m = b^2))
    expect_type(dplyr::collect(dplyr::mutate(ibex_tbl(numbers), r = i^2))$r, "double")
})

test_that("tests of numbers are native", {
    expect_native(function(t) dplyr::mutate(t, a = is.finite(x), b2 = is.infinite(x), c = is.finite(i), d = is.finite(b)))
    expect_native(function(t) dplyr::filter(t, is.finite(x)))
    expect_native(function(t) dplyr::filter(t, !is.infinite(x)))
    expect_native(function(t) dplyr::mutate(t, a = dplyr::near(sqrt(y)^2, y), b2 = dplyr::near(x, y, tol = 1),
                                            c = xor(b, y > 1)))
    expect_native(function(t) dplyr::mutate(t, a = b > 0, c = dplyr::between(b, 0, 1), d = pmin(b, i)))
})

test_that("missing values are made and replaced", {
    expect_native(function(t) dplyr::mutate(t, a = dplyr::na_if(x, 0), b2 = dplyr::na_if(i, 3), c = dplyr::na_if(s, ""),
                                            d = dplyr::na_if(x, y), e = dplyr::na_if(b, TRUE)))
    expect_native(function(t) dplyr::mutate(t, a = tidyr::replace_na(x, 0), b2 = tidyr::replace_na(i, 9),
                                            c = tidyr::replace_na(s, "none"), d = tidyr::replace_na(b, FALSE)))
    expect_native(function(t) dplyr::mutate(t, a = replace(x, is.na(x), 0), b2 = replace(s, s == "a", NA)))
    lazy <- ibex_tbl(numbers, fallback = "error")
    expect_error(dplyr::mutate(lazy, a = dplyr::na_if(i, 2.5)), class = "ibex_translation_error")
    expect_error(dplyr::mutate(lazy, a = tidyr::replace_na(i, 0.5)), class = "ibex_translation_error")
})

test_that("values map to others", {
    expect_native(function(t) dplyr::mutate(t, a = dplyr::case_match(s, "a" ~ 1, c("b", NA) ~ 2, .default = 0),
                                            b2 = dplyr::case_match(i, 0 ~ "none", 1:3 ~ "few"),
                                            c = dplyr::case_match(x, NaN ~ 1, NA ~ 2, .default = y)))
    expect_native(function(t) dplyr::mutate(t, a = dplyr::recode(s, a = "A", b = "B"),
                                            b2 = dplyr::recode(s, a = 1, .default = 0),
                                            c = dplyr::recode(s, a = "A", .default = "other", .missing = "none")))
    skip_if_not_installed("dplyr", "1.2.0")
    expect_native(function(t) dplyr::mutate(t, a = dplyr::recode_values(s, "a" ~ 1, "b" ~ 2, default = 0),
                                            b2 = dplyr::replace_values(s, c("a", "b") ~ "ab"),
                                            c = dplyr::replace_when(x, is.nan(x) ~ 0, y > 2 ~ 5)))
})

test_that("casts are native", {
    expect_native(function(t) dplyr::mutate(t, a = as.integer(x), b2 = as.integer(b), c = as.numeric(i), d = as.double(b)))
    expect_native(function(t) dplyr::mutate(t, a = as.numeric(u), b2 = as.integer(u), c = as.logical(u),
                                            d = as.logical(x), e = as.logical(i)))
    data <- tibble::tibble(d = as.Date(c("2026-01-02", NA)), p = as.POSIXct(c(0.5, NA), tz = "UTC"))
    expect_native(function(t) dplyr::mutate(t, a = as.numeric(d), b = as.integer(d), c = as.numeric(p), e = as.integer(p)), data)
})

test_that("a constant is reduced once", {
    lazy <- ibex_tbl(numbers, fallback = "error")
    expect_error(dplyr::summarise(lazy, a = sum(1)), class = "ibex_translation_error")
    expect_error(dplyr::summarise(lazy, a = sum(is.na(3))), class = "ibex_translation_error")
    expect_equal(dplyr::collect(suppressMessages(dplyr::summarise(ibex_tbl(numbers), a = sum(TRUE))))$a, 1)
})

test_that("a logical compares with a number as zero or one", {
    expect_native(function(t) dplyr::mutate(t, a = b > 0, c = b == i))
    expect_native(function(t) dplyr::filter(t, b >= 1))
    expect_error(dplyr::filter(ibex_tbl(numbers, fallback = "error"), s == 1), class = "ibex_translation_error")
})

test_that("the median of no values is NA", {
    expect_native(function(t) dplyr::summarise(dplyr::filter(t, is.na(x)), a = median(x, na.rm = TRUE)))
    lazy <- dplyr::filter(ibex_tbl(numbers), is.na(i))
    expect_false(is.nan(dplyr::collect(dplyr::summarise(lazy, a = median(i, na.rm = TRUE)))$a))
})

test_that("`&`, `|` and `!` take numbers as R does", {
    input <- tidyr::expand_grid(x = c(0, 1, -0.5, NA, NaN), i = c(0L, 2L, NA), flag = c(TRUE, FALSE, NA))
    input$s <- "a"
    input$d <- as.Date("2026-01-01")
    table <- ibex_tbl(input, fallback = "error")
    none <- 0
    calls <- rlang::exprs(x | i, x & i, x & flag, flag | i, !x, !i, !(x | i), !x & !i, xor(x, i), x | 0, x & 2L,
                          i & none, !none, x | NA, (x + 1) & i, !(x > 0) | i, is.na(x) | x, !is.na(x) & i)
    for (call in calls) {
        info <- rlang::expr_text(call)
        expect_identical(dplyr::collect(dplyr::mutate(table, a = !!call))$a, dplyr::mutate(input, a = !!call)$a,
                         info = info)
        expect_equal(nrow(dplyr::collect(dplyr::filter(table, !!call))), nrow(dplyr::filter(input, !!call)),
                     info = info)
    }
    grouped <- function(t) dplyr::summarise(t, a = sum(x | i, na.rm = TRUE), b = sum(i, na.rm = TRUE) | 0, .by = flag)
    expect_equal(as.data.frame(dplyr::collect(grouped(table))), as.data.frame(grouped(input)))
    for (call in rlang::exprs(s | flag, d & flag, !s)) {
        expect_error(dplyr::mutate(table, a = !!call), "logical operators", class = "ibex_translation_error")
    }
})
