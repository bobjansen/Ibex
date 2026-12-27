# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

verbs_input <- function() {
    tibble::tibble(
        id = 1:9,
        g = c("b", "a", NA, "a", "b", "c", "a", "b", NA),
        x = c(2, NA, NaN, 2, 1, 5, 2, 1, 7),
        y = c(1.5, 2.5, NA, 4, 5, 5, 0, -1, 3),
        i = c(3L, 1L, NA, 1L, 3L, 2L, 5L, 3L, 1L),
        s = c("u", NA, "", "v", "u", "w", NA, "v", "u"),
        b = c(TRUE, NA, FALSE, TRUE, FALSE, TRUE, NA, NA, TRUE),
        d = as.Date("2026-01-01") + c(3, NA, 1, 1, 0, 2, NA, 5, 4),
        p = as.POSIXct("2026-01-01", tz = "America/New_York") + 3600 * c(3, NA, 1, 1, 0, 2, NA, 5, 4),
        f = factor(c("u", "v", NA, "u", "v", "u", "v", NA, "u"))
    )
}

# Int64 collects as a double.
comparable <- function(data) {
    data <- dplyr::ungroup(data)
    whole <- vapply(data, is.integer, logical(1))
    data[whole] <- lapply(data[whole], as.double)
    as.list(data)
}

# Each query gives what dplyr gives, natively and with the rest in local dplyr.
# Ibex promises no order of the groups, so `sorted` compares the rows in any order.
expect_verbs <- function(queries, native = TRUE, sorted = FALSE, input = verbs_input()) {
    rows <- function(data) comparable(if (sorted) dplyr::arrange(dplyr::ungroup(data), dplyr::pick(tidyselect::everything())) else data)
    for (run in queries) {
        info <- paste(deparse(body(run)), collapse = " ")
        expected <- run(input)
        if (native) {
            lazy <- run(ibex_tbl(input, fallback = "error"))
            expect_true(inherits(lazy, "ibex_tbl"), info = info)
            expect_identical(names(lazy), names(expected), info = info)
        } else {
            expect_error(run(ibex_tbl(input, fallback = "error")), class = "ibex_translation_error", info = info)
            expect_warning(lazy <- run(ibex_tbl(input)), class = "ibex_fallback_warning")
            expect_false(inherits(lazy, "ibex_tbl"), info = info)
        }
        actual <- dplyr::collect(lazy)
        expect_identical(dplyr::group_vars(actual), dplyr::group_vars(expected), info = info)
        expect_equal(rows(actual), rows(expected), info = info)
    }
}

no_factor <- function(t) dplyr::select(t, -f)

test_that("head and tail count rows of the table, not of each group", {
    expect_verbs(list(
        function(t) head(t, 2),
        function(t) tail(t, 2),
        function(t) tail(t),
        function(t) head(dplyr::group_by(t, g), 2),
        function(t) tail(dplyr::group_by(t, g), 3),
        function(t) head(dplyr::group_by(t, f), 2)
    ))
    expect_verbs(list(function(t) head(dplyr::group_by(t, g), -2), function(t) tail(t, -2)), native = FALSE)
})

test_that("slice takes constant row numbers", {
    k <- 3L
    expect_verbs(list(
        function(t) dplyr::slice(t, 1),
        function(t) dplyr::slice(t, 1:3),
        function(t) dplyr::slice(t, 2, 4, 20),
        function(t) dplyr::slice(t, c(2, 5), 7),
        function(t) dplyr::slice(t, k),
        function(t) dplyr::slice(t, dplyr::n()),
        function(t) dplyr::slice(t, -1),
        function(t) dplyr::slice(t, -(2:4)),
        function(t) dplyr::slice(t, 0),
        function(t) dplyr::slice(t, 0, 2),
        function(t) dplyr::slice(dplyr::group_by(t, g), 1),
        function(t) dplyr::slice(dplyr::group_by(t, g), 2:3),
        function(t) dplyr::slice(dplyr::group_by(t, g), 1, 3),
        function(t) dplyr::slice(dplyr::group_by(t, g), -1),
        function(t) dplyr::slice(dplyr::group_by(t, g), dplyr::n()),
        function(t) dplyr::slice(t, 2, .by = g),
        function(t) dplyr::slice(t, -2, .by = c(g, b)),
        function(t) dplyr::slice(dplyr::filter(t, id > 2), 2:3)
    ))
    expect_verbs(list(
        function(t) dplyr::slice(t, 3, 1),
        function(t) dplyr::slice(t, 1, 1),
        function(t) dplyr::slice(t, i),
        function(t) dplyr::slice(t, which.max(y)),
        function(t) dplyr::slice(dplyr::group_by(t, f), 1)
    ), native = FALSE)
    expect_error(dplyr::collect(dplyr::slice(ibex_tbl(verbs_input(), fallback = "collect"), 1, -1)))
})

test_that("slice_min and slice_max keep ties", {
    queries <- list()
    for (verb in c("slice_min", "slice_max")) for (key in c("x", "y", "i", "d", "s", "b")) for (n in c(1, 2, 4, 20)) {
        slice <- getExportedValue("dplyr", verb)
        key <- rlang::sym(key)
        queries <- c(queries, eval(bquote(list(
            function(t) .(slice)(t, .(key), n = .(n)),
            function(t) .(slice)(t, .(key), n = .(n), na_rm = TRUE),
            function(t) .(slice)(dplyr::group_by(t, g), .(key), n = .(n)),
            function(t) .(slice)(t, dplyr::desc(.(key)), n = .(n))
        ))))
    }
    expect_verbs(queries)
    expect_verbs(list(function(t) dplyr::slice_min(t, x), function(t) dplyr::slice_max(dplyr::group_by(t, g), i),
                      function(t) dplyr::slice_min(t, x, n = 0)))
    expect_verbs(list(function(t) dplyr::slice_min(t, x, prop = 0.5),
                      function(t) dplyr::slice_min(t, x, n = 1, by = g)), native = FALSE)
})

test_that("distinct keeps the first row of each key", {
    expect_verbs(list(
        function(t) dplyr::distinct(t, g, .keep_all = TRUE),
        function(t) dplyr::distinct(t, g, b, .keep_all = TRUE),
        function(t) dplyr::distinct(t, f, .keep_all = TRUE),
        function(t) dplyr::distinct(t, x, .keep_all = TRUE),
        function(t) dplyr::distinct(dplyr::group_by(t, g), i, .keep_all = TRUE)
    ))
})

test_that("reframe is native where each group gives one row", {
    expect_verbs(list(
        function(t) dplyr::reframe(t, m = mean(y, na.rm = TRUE), n = dplyr::n()),
        function(t) dplyr::reframe(t, m = max(id), .by = g),
        function(t) dplyr::reframe(dplyr::group_by(t, g, b), m = max(id))
    ), sorted = TRUE)
    expect_verbs(list(
        function(t) dplyr::reframe(t, r = range(id), .by = g),
        function(t) dplyr::reframe(dplyr::group_by(t, g), q = quantile(y, c(0.1, 0.9), na.rm = TRUE))
    ), native = FALSE)
})

test_that("set operations are native for columns of the same types", {
    left <- function(t) dplyr::select(dplyr::filter(t, id < 7), i, g, d, p, b)
    right <- function(t) dplyr::select(dplyr::filter(t, id > 3 | is.na(d)), b, d, g, i, p)
    twice <- function(t) dplyr::select(t, g, i)
    expect_verbs(list(
        function(t) dplyr::union_all(left(t), right(t)),
        function(t) dplyr::union(left(t), right(t)),
        function(t) dplyr::intersect(left(t), right(t)),
        function(t) dplyr::setdiff(left(t), right(t)),
        function(t) dplyr::symdiff(left(t), right(t)),
        function(t) dplyr::union(twice(t), twice(t)),
        function(t) dplyr::intersect(twice(t), twice(t)),
        function(t) dplyr::union_all(dplyr::group_by(twice(t), g), twice(t)),
        function(t) dplyr::union(dplyr::group_by(twice(t), g), twice(t)),
        function(t) dplyr::filter(dplyr::union_all(twice(t), dplyr::filter(twice(t), i > !!1L)), i < !!4L)
    ))
    expect_verbs(list(
        function(t) dplyr::union_all(no_factor(t), no_factor(t)),
        function(t) dplyr::union(no_factor(t), no_factor(t))
    ))
    expect_verbs(list(
        function(t) dplyr::union_all(t, t),
        function(t) dplyr::union_all(dplyr::select(t, a = i), dplyr::select(t, a = y)),
        function(t) dplyr::intersect(dplyr::select(t, x), dplyr::select(t, x))
    ), native = FALSE)
    # A local table on the right joins the session.
    input <- verbs_input()[c("g", "i")]
    out <- dplyr::union(ibex_tbl(input, fallback = "error"), input[1:2, ])
    expect_equal(comparable(dplyr::collect(out)), comparable(dplyr::union(input, input[1:2, ])))
    skip_if_not_installed("dplyr", "1.1.1")
    # A join on the right still reports what it has to.
    expect_verbs(list(function(t) dplyr::union_all(twice(t), dplyr::left_join(
        dplyr::select(t, g, id), dplyr::select(t, id, i), by = "id", relationship = "one-to-one")[c("g", "i")])))
    broken <- dplyr::left_join(ibex_tbl(input, fallback = "error"), input, by = "g", relationship = "one-to-one")
    broken <- dplyr::select(broken, g, i = i.x)
    expect_error(dplyr::collect(dplyr::union_all(ibex_tbl(input, fallback = "error"), broken)), "one-to-one|at most")
})

test_that("other verbs run in local dplyr under each fallback policy", {
    patch <- tibble::tibble(id = 2:3, y = c(20, 30))
    expect_verbs(list(
        function(t) dplyr::slice_sample(t, n = 9, replace = FALSE)[0, ],
        function(t) dplyr::group_modify(dplyr::group_by(t, g), ~ head(.x, 1)),
        function(t) dplyr::do(dplyr::group_by(t, g), head(., 1)),
        function(t) dplyr::ungroup(dplyr::mutate(dplyr::rowwise(t), z = max(c(id, i)))),
        function(t) dplyr::group_keys(dplyr::group_by(t, g)),
        function(t) dplyr::rows_update(t, patch, by = "id"),
        function(t) dplyr::rows_patch(t, patch, by = "id"),
        function(t) dplyr::rows_upsert(t, patch, by = "id"),
        function(t) dplyr::rows_delete(t, patch["id"], by = "id"),
        function(t) dplyr::rows_append(t, patch),
        function(t) dplyr::rows_insert(t, tibble::tibble(id = 20L), by = "id")
    ), native = FALSE)
    lazy <- ibex_tbl(verbs_input(), fallback = "collect")
    set.seed(4)
    sampled <- dplyr::slice_sample(lazy, n = 3)
    set.seed(4)
    expect_equal(comparable(sampled), comparable(dplyr::slice_sample(verbs_input(), n = 3)))
    grouped <- dplyr::group_by(lazy, g)
    expect_length(dplyr::group_split(grouped), 4L)
    expect_identical(unlist(dplyr::group_map(grouped, ~ nrow(.x))), c(3L, 3L, 1L, 2L))
    expect_identical(dplyr::n_groups(grouped), 4L)
    expect_equal(comparable(dplyr::rows_update(lazy, ibex_tbl(patch), by = "id")),
                 comparable(dplyr::rows_update(verbs_input(), patch, by = "id")))
    expect_error(dplyr::rowwise(ibex_tbl(verbs_input(), fallback = "error")), "Ibex has no native rowwise\\(\\)")
})

test_that("tidyr verbs are native for the common forms", {
    skip_if_not_installed("tidyr", "1.3.0")
    expect_verbs(list(
        function(t) tidyr::drop_na(t),
        function(t) tidyr::drop_na(t, x),
        function(t) tidyr::drop_na(t, g, d:f),
        function(t) tidyr::drop_na(dplyr::group_by(t, g), y),
        function(t) tidyr::replace_na(t, list(x = 0, i = 9, s = "none", b = FALSE, d = as.Date("2020-01-01"), no = 1)),
        function(t) tidyr::replace_na(t, list()),
        function(t) tidyr::fill(t, x, i, s, b, d, p),
        function(t) tidyr::fill(t, x, i, s, .direction = "up"),
        function(t) tidyr::fill(t, x, i, s, .direction = "downup"),
        function(t) tidyr::fill(t, x, i, s, .direction = "updown"),
        function(t) tidyr::fill(t, f),
        function(t) tidyr::fill(dplyr::group_by(t, g), x, s, i),
        function(t) tidyr::fill(dplyr::group_by(t, f), x, .direction = "downup"),
        function(t) tidyr::fill(t),
        function(t) tidyr::unite(t, "z", g, i, b, d),
        function(t) tidyr::unite(t, z, s, g, sep = "", remove = FALSE),
        function(t) tidyr::unite(dplyr::group_by(t, g), z, s, f),
        function(t) tidyr::unite(dplyr::select(t, g, s, i), z),
        function(t) tidyr::unite(t, "z", g, y),
        function(t) tidyr::pivot_longer(t, c(x, y)),
        function(t) tidyr::pivot_longer(t, c(y, x), names_to = "what", values_to = "id2"),
        function(t) tidyr::pivot_longer(t, c(i, y), values_drop_na = TRUE),
        function(t) tidyr::pivot_longer(t, c(g, s), names_to = "variable"),
        function(t) tidyr::pivot_longer(t, d),
        function(t) tidyr::pivot_longer(t, p),
        function(t) tidyr::pivot_longer(dplyr::group_by(t, g), c(x, y)),
        function(t) tidyr::pivot_longer(dplyr::group_by(t, g), c(g, s)),
        function(t) tidyr::pivot_longer(dplyr::select(t, x, y), tidyselect::everything())
    ))
    expect_verbs(list(
        function(t) dplyr::count(tidyr::pivot_longer(t, c(x, y), values_drop_na = TRUE), name)
    ), sorted = TRUE)
    expect_verbs(list(
        function(t) tidyr::replace_na(t, list(f = "u")),
        function(t) tidyr::unite(t, "z", g, s, na.rm = TRUE),
        function(t) tidyr::pivot_longer(t, c(x, s), values_transform = as.character),
        function(t) tidyr::pivot_longer(t, c(x, y), names_prefix = "x"),
        function(t) tidyr::pivot_wider(dplyr::select(t, id, b, y), names_from = b, values_from = y),
        function(t) tidyr::separate(t, d, c("year", "month", "day")),
        function(t) tidyr::complete(t, id, b),
        function(t) tidyr::expand(t, g, b),
        function(t) tidyr::uncount(t, id)
    ), native = FALSE)
    grouped_fill <- tryCatch(tidyr::fill(verbs_input(), x, .by = g), error = function(e) NULL)
    if (!is.null(grouped_fill)) expect_verbs(list(function(t) tidyr::fill(t, x, i, .by = g)))
})
