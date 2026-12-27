# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Tests run inside the package's namespace, where `$` reads the fields of an
# ibex_tbl. This evaluates `code` as a user's script does.
as_user <- function(code, ...) {
    eval(substitute(code), list2env(list(...), parent = globalenv()))
}

test_that("$ and [[ return a column", {
    input <- tibble::tibble(g = c("a", "b", "a"), x = c(1, NA, 3), d = as.Date("2026-01-01") + 0:2)
    t <- ibex_tbl(input, fallback = "error")

    expect_identical(as_user(t$x, t = t), input$x)
    expect_identical(as_user(t$d, t = t), input$d)
    expect_identical(as_user(t[["g"]], t = t), input$g)
    expect_identical(as_user(t[[2]], t = t), input$x)
    expect_identical(as_user(t[[2L]], t = t), input$x)
})

test_that("$ runs the verbs before it, on grouped tables too", {
    t <- ibex_tbl(tibble::tibble(g = c("a", "b", "a"), x = c(1, 2, 3)), fallback = "error")
    kept <- dplyr::mutate(dplyr::filter(dplyr::group_by(t, g), x > 1), y = x * 2)

    expect_identical(as_user(kept$y, kept = kept), c(4, 6))
    expect_identical(as_user(kept[["g"]], kept = kept), c("b", "a"))
})

test_that("a column may have the name of one of the fields of an ibex_tbl", {
    input <- tibble::tibble(schema = c(1.5, 2.5), source = c("p", "q"), steps = c(TRUE, FALSE),
                            name = 5:6, x = 7:8, i = 9:10)
    t <- ibex_tbl(input, fallback = "error")

    expect_identical(as_user(t$schema, t = t), input$schema)
    expect_identical(as_user(t[["source"]], t = t), input$source)
    expect_equal(as_user(t$name, t = t), input$name)
    expect_equal(as_user(t[["x"]], t = t), input$x)
    expect_equal(as_user(t[[6]], t = t), input$i)
    expect_equal(dplyr::collect(dplyr::filter(t, steps, schema > 1)), input[1, ])
})

test_that("a missing column gives NULL and a warning", {
    t <- ibex_tbl(tibble::tibble(price = 1), fallback = "error")

    expect_warning(value <- as_user(t$pric, t = t), "Unknown column: `pric`")
    expect_null(value)
    # Nor are the fields of the object columns.
    expect_warning(value <- as_user(t$schema, t = t), "Unknown column: `schema`")
    expect_null(value)
    expect_warning(value <- as_user(t[["pric"]], t = t), "Unknown column: `pric`")
    expect_null(value)
    expect_error(as_user(t[[2]], t = t), "one column")
    expect_error(as_user(t[[c("price", "price")]], t = t), "one column name or position")
    expect_error(as_user(t[[NA_character_]], t = t), "one column name or position")
    expect_error(as_user(t[[1, 1]], t = t), "collect")
})

test_that("assigning to a column is an error", {
    t <- ibex_tbl(tibble::tibble(x = 1), fallback = "error")

    expect_error(as_user({t$y <- 2; t}, t = t), "mutate")
    expect_error(as_user({t[["y"]] <- 2; t}, t = t), "mutate")
    expect_error(as_user({t$session <- NULL; t}, t = t), "mutate")
})

test_that("as.list, sapply and str see columns, not fields", {
    input <- tibble::tibble(g = c("a", "b"), x = c(1, 2))
    t <- ibex_tbl(input, fallback = "error")

    expect_identical(as_user(as.list(t), t = t), as.list(input))
    expect_identical(as_user(sapply(t, class), t = t), c(g = "character", x = "numeric"))
    shown <- as_user(utils::capture.output(utils::str(t)), t = t)
    expect_match(shown, "ibex_tbl", all = FALSE)
    expect_false(any(grepl("externalptr", shown)))
})
