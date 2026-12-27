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

test_that("[ selects columns and stays lazy", {
    input <- tibble::tibble(g = c("a", "b", "a"), x = c(1, 2, 3), y = 4:6 + 0.5)
    t <- ibex_tbl(input, fallback = "error")

    one <- as_user(t["x"], t = t)
    expect_s3_class(one, "ibex_tbl")
    expect_equal(dplyr::collect(one), input["x"])
    expect_equal(dplyr::collect(as_user(t[c("y", "g")], t = t)), input[c("y", "g")])
    expect_equal(dplyr::collect(as_user(t[c(3, 1)], t = t)), input[c(3, 1)])
    expect_equal(dplyr::collect(as_user(t[-1], t = t)), input[-1])
    expect_equal(dplyr::collect(as_user(t[c(TRUE, FALSE, TRUE)], t = t)), input[c(1, 3)])
    expect_equal(dplyr::collect(as_user(t[, "x"], t = t)), input[, "x"])
    expect_equal(dplyr::collect(as_user(t[, c("x", "y"), drop = FALSE], t = t)), input[c("x", "y")])
    expect_equal(dplyr::collect(as_user(t["x", drop = FALSE], t = t)), input["x"])
    expect_equal(dplyr::collect(as_user(t[], t = t)), input)
    expect_equal(dplyr::collect(as_user(t[, ], t = t)), input)
})

test_that("[ groups by the grouping columns it keeps", {
    input <- dplyr::group_by(tibble::tibble(g = c("a", "b"), h = 1:2, x = 3:4), g, h)
    t <- dplyr::group_by(ibex_tbl(dplyr::ungroup(input), fallback = "error"), g, h)

    for (columns in list("x", c("g", "x"), c("h", "x", "g"))) {
        expect_identical(dplyr::group_vars(as_user(t[columns], t = t, columns = columns)),
                         dplyr::group_vars(input[columns]))
        expect_identical(names(as_user(t[columns], t = t, columns = columns)), columns)
    }
})

test_that("[ explains what it cannot do", {
    t <- ibex_tbl(tibble::tibble(g = "a", x = 1), fallback = "error")

    expect_error(as_user(t[1, ], t = t), "no rows to index")
    expect_error(as_user(t[1, "x"], t = t), "no rows to index")
    expect_error(as_user(t[t$x > 0, ], t = t), "no rows to index")
    expect_error(as_user(t[, "x", drop = TRUE], t = t), "always gives a table")
    expect_error(as_user(t["z"], t = t), "z")
    expect_error(as_user(t[3], t = t), "3")
    expect_error(as_user(t[c("x", "x")], t = t), "twice")
    expect_error(as_user({t["x"] <- 1; t}, t = t), "mutate")
    expect_error(as_user({t[1, "x"] <- 1; t}, t = t), "mutate")
})
