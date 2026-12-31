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
            # By default the result goes back to Ibex, or a warning says that it does not
            # fit. Its columns have no names of their own.
            warned <- FALSE
            back <- withCallingHandlers(suppressMessages(run(ibex_tbl(input))), ibex_fallback_warning = function(w) {
                warned <<- TRUE
                invokeRestart("muffleWarning")
            })
            expect_identical(inherits(back, "ibex_tbl"), !warned, info = info)
            back <- dplyr::collect(back)
            expect_identical(dplyr::group_vars(back), dplyr::group_vars(expected), info = info)
            expect_equal(lapply(rows(back), unname), lapply(rows(expected), unname), info = info)

            expect_warning(lazy <- run(ibex_tbl(input, fallback = "warn")), class = "ibex_fallback_warning")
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

test_that("count and tally name their column as dplyr does", {
    named <- function(t) dplyr::rename(t, n = i)
    expect_verbs(list(
        function(t) dplyr::count(t, b, name = "y"),
        function(t) dplyr::count(named(t), b),
        function(t) dplyr::count(named(t), b, name = "n"),
        function(t) dplyr::tally(dplyr::group_by(named(t), b), wt = id),
        function(t) suppressMessages(dplyr::count(named(t), n))
    ), sorted = TRUE)
    # After a fallback the result has the groups of the input too.
    expect_verbs(list(
        function(t) dplyr::count(t, b, name = "b"),
        function(t) dplyr::count(t, b, i, wt = bitwAnd(id, 1L))
    ), native = FALSE)
    lazy <- named(ibex_tbl(verbs_input(), fallback = "error"))
    expect_message(dplyr::count(lazy, n), "Storing counts in `nn`")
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
        function(t) dplyr::slice(dplyr::group_by(t, f), 1),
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
        function(t) dplyr::slice(t, which.max(y))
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
        function(t) dplyr::union_all(t, t),
        function(t) dplyr::union(t, t),
        function(t) dplyr::intersect(t, dplyr::filter(t, id > 2)),
        function(t) dplyr::setdiff(dplyr::select(t, x, f), dplyr::select(dplyr::filter(t, x > 1), f, x)),
        function(t) dplyr::union(dplyr::select(t, f), dplyr::mutate(dplyr::select(t, f), f = factor(f, c("v", "q"))))
    ))
    expect_verbs(list(
        function(t) dplyr::union_all(dplyr::select(t, a = i), dplyr::select(t, a = y)),
        function(t) dplyr::union_all(dplyr::select(t, a = f), dplyr::select(t, a = s))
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

test_that("rows are changed by key natively", {
    patch <- tibble::tibble(id = 2:3, y = c(20, NA), f = factor(c(NA, "v")))
    more <- tibble::tibble(id = c(20L, 3L), y = 1:2)
    expect_verbs(list(
        function(t) dplyr::rows_update(t, patch, by = "id"),
        function(t) dplyr::rows_update(t, more, by = "id", unmatched = "ignore"),
        function(t) dplyr::rows_update(t, tibble::tibble(g = c("a", NA), x = 0, p = as.POSIXct(NA, tz = "America/New_York")), by = "g"),
        function(t) dplyr::rows_update(dplyr::group_by(t, g), tibble::tibble(id = 1L, g = "new"), by = "id"),
        function(t) dplyr::rows_patch(t, tibble::tibble(id = 1:3, x = 9, s = "z"), by = "id"),
        function(t) dplyr::rows_upsert(t, more, by = "id"),
        function(t) dplyr::rows_insert(t, more, by = "id", conflict = "ignore"),
        function(t) dplyr::rows_append(t, patch),
        function(t) dplyr::rows_append(t, t),
        function(t) dplyr::rows_delete(t, patch["id"], by = "id"),
        function(t) dplyr::rows_delete(t, more["id"], by = "id", unmatched = "ignore"),
        # A decimal key, which finds NaN and NA.
        function(t) dplyr::rows_update(t, tibble::tibble(x = c(NaN, NA, 2), s = c("nan", "na", "two")), by = "x")
    ))
    lazy <- ibex_tbl(verbs_input(), fallback = "error")
    expect_message(updated <- dplyr::rows_update(lazy, patch), 'Matching, by = "id"')
    expect_equal(comparable(dplyr::collect(updated)), comparable(dplyr::rows_update(verbs_input(), patch, by = "id")))
    expect_message(dplyr::rows_delete(lazy, patch, by = "id"), "Ignoring extra `y` columns: y, f")
    expect_error(dplyr::collect(dplyr::rows_update(lazy, more, by = "id")), "must be matched|must have a match")
    expect_error(dplyr::collect(dplyr::rows_delete(lazy, more["id"], by = "id")), "must be matched|must have a match")
    # A key that repeats is for dplyr to refuse.
    twice <- tibble::tibble(id = c(1L, 1L), y = 1)
    expect_error(dplyr::rows_update(lazy, twice, by = "id"), class = "ibex_translation_error")
    expect_error(suppressWarnings(dplyr::rows_update(ibex_tbl(verbs_input()), twice, by = "id")), "unique")
})

test_that("samples have the rows that dplyr draws from the same seed", {
    seeded <- function(run) {
        body(run) <- call("{", quote(set.seed(4)), body(run))
        run
    }
    expect_verbs(lapply(list(
        function(t) dplyr::slice_sample(t),
        function(t) dplyr::slice_sample(t, n = 3),
        function(t) dplyr::slice_sample(t, n = 0),
        function(t) dplyr::slice_sample(t, n = 50),
        function(t) dplyr::slice_sample(t, n = -2),
        function(t) dplyr::slice_sample(t, prop = 0.5),
        function(t) dplyr::slice_sample(t, prop = 1),
        function(t) dplyr::slice_sample(t, n = 20, replace = TRUE),
        function(t) dplyr::slice_sample(t, prop = 2, replace = TRUE),
        function(t) dplyr::slice_sample(t, n = 4, weight_by = id),
        function(t) dplyr::slice_sample(t, n = 4, weight_by = id / sum(id), replace = TRUE),
        function(t) dplyr::slice_sample(t, n = 2, by = g),
        function(t) dplyr::slice_sample(t, prop = 0.5, by = c(g, b)),
        function(t) dplyr::slice_sample(t, n = 3, by = f, replace = TRUE),
        function(t) dplyr::slice_sample(t, n = 1, by = g, weight_by = id),
        function(t) dplyr::slice_sample(dplyr::group_by(t, g), n = 2),
        function(t) dplyr::slice_sample(dplyr::group_by(t, f, b), prop = 0.6),
        function(t) dplyr::slice_sample(dplyr::group_by(t, x), n = 2, weight_by = id / max(id)),
        function(t) dplyr::slice_sample(dplyr::filter(t, id > 100), n = 2),
        function(t) dplyr::slice_sample(dplyr::filter(dplyr::group_by(t, g), id > 100), n = 2),
        function(t) dplyr::mutate(dplyr::slice_sample(dplyr::filter(t, id > 2), n = 4), z = id * 2),
        function(t) dplyr::sample_n(t, 4),
        function(t) dplyr::sample_n(t, 12, replace = TRUE),
        function(t) dplyr::sample_n(dplyr::group_by(t, g), 1, weight = id),
        function(t) dplyr::sample_frac(t),
        function(t) dplyr::sample_frac(t, 0.4),
        function(t) dplyr::sample_frac(dplyr::group_by(t, g), 0.5)
    ), seeded))
    # Only dplyr knows the size of each group here, and its errors are its own.
    expect_verbs(list(seeded(function(t) dplyr::sample_n(dplyr::group_by(t, g), dplyr::n()))), native = FALSE)
    lazy <- ibex_tbl(verbs_input(), fallback = "error")
    expect_error(dplyr::sample_n(lazy, 10), "`size` must be less than or equal to 9")
    expect_error(dplyr::slice_sample(lazy, n = 2, weight_by = id * 0), "probabilities")
    expect_error(suppressWarnings(dplyr::slice_sample(ibex_tbl(verbs_input()), n = 1, prop = 1)), "not both")
    expect_error(suppressWarnings(dplyr::sample_frac(ibex_tbl(verbs_input()), 2)), "less or equal to one")
    # The levels of a factor read from a file are not known. Only sorted groups need them.
    local <- dplyr::filter(verbs_input()[c("id", "s")], nzchar(s))
    path <- tempfile(fileext = ".csv")
    on.exit(unlink(path), add = TRUE)
    utils::write.csv(local, path, row.names = FALSE, quote = FALSE)
    read <- ibex_read_csv(path, col_types = c(s = "cat"), fallback = "error")
    by_text <- seeded(function(t) dplyr::slice_sample(t, n = 1, by = s))
    expect_equal(dplyr::collect(by_text(read))$id, by_text(local)$id)
    expect_error(dplyr::slice_sample(dplyr::group_by(read, s), n = 1), class = "ibex_translation_error")
    # One draw, however often the plan runs.
    sampled <- dplyr::slice_sample(lazy, n = 5)
    expect_identical(dplyr::collect(sampled), dplyr::collect(sampled))
})

test_that("Ibex draws samples itself on request", {
    old <- options(ibex.sampling = "ibex")
    on.exit(options(old), add = TRUE)
    input <- tibble::tibble(id = 1:1000, g = rep(c("b", "a", NA, "c"), c(500, 300, 150, 50)), w = rep(c(0, 1), 500))
    lazy <- ibex_tbl(input, fallback = "error")
    sizes <- function(t) table(factor(t$g, c("a", "b", "c")), useNA = "always")
    # As many rows as dplyr takes of each group, each once, in the order of its groups.
    for (run in list(
        function(t) dplyr::slice_sample(t),
        function(t) dplyr::slice_sample(t, n = 0),
        function(t) dplyr::slice_sample(t, n = 40),
        function(t) dplyr::slice_sample(t, n = 20000),
        function(t) dplyr::slice_sample(t, n = -3),
        function(t) dplyr::slice_sample(t, prop = 0.333),
        function(t) dplyr::slice_sample(t, prop = -0.333),
        function(t) dplyr::slice_sample(t, n = 60, by = g),
        function(t) dplyr::slice_sample(t, n = -60, by = g),
        function(t) dplyr::slice_sample(t, prop = 0.07, by = g),
        function(t) dplyr::slice_sample(t, prop = -0.07, by = g),
        function(t) dplyr::slice_sample(dplyr::group_by(t, g), n = 7, weight_by = w),
        function(t) dplyr::sample_n(dplyr::group_by(t, g), 50),
        function(t) dplyr::sample_frac(t),
        function(t) dplyr::sample_frac(dplyr::group_by(t, g), 0.05)
    )) {
        info <- paste(deparse(body(run)), collapse = " ")
        query <- run(lazy)
        expect_true(inherits(query, "ibex_tbl"), info = info)
        actual <- dplyr::collect(query)
        expected <- run(input)
        expect_identical(nrow(actual), nrow(expected), info = info)
        expect_identical(names(actual), names(expected), info = info)
        expect_identical(dplyr::group_vars(actual), dplyr::group_vars(expected), info = info)
        expect_false(anyDuplicated(actual$id) > 0L, info = info)
        expect_identical(actual$g, input$g[actual$id], info = info)
        if (grepl("g)", info, fixed = TRUE)) {
            expect_identical(sizes(actual), sizes(expected), info = info)
            expect_identical(actual$g, expected$g, info = info)
        }
        expect_identical(dplyr::collect(query), actual, info = info)
    }
    draw <- function(seed) {
        set.seed(seed)
        dplyr::collect(dplyr::slice_sample(lazy, n = 20))$id
    }
    expect_identical(draw(1), draw(1))
    expect_false(identical(draw(1), draw(2)))
    expect_true(all(dplyr::collect(dplyr::slice_sample(lazy, n = 400, weight_by = w))$w == 1))
    # The chance of a row is the one that sample.int() gives it.
    set.seed(11)
    few <- ibex_tbl(tibble::tibble(id = rep(1:3, 20000), k = rep(1:20000, each = 3)), fallback = "error")
    chosen <- dplyr::collect(dplyr::slice_sample(few, n = 2, by = k, weight_by = id))
    # P(1 in the two) = 1 - P(2 then 3) - P(3 then 2) = 1 - 2/6 * 3/4 - 3/6 * 2/3.
    expect_equal(mean(chosen$id == 1) * 2, 1 - 1 / 4 - 1 / 3, tolerance = 0.03)

    # Every row has the same chance, also when a cutoff leaves out most of them.
    many <- ibex_tbl(tibble::tibble(id = 1:200000), fallback = "error")
    fifth <- dplyr::collect(dplyr::slice_sample(many, prop = 0.2))$id
    expect_length(unique(fifth), 40000L)
    expect_equal(tabulate(ceiling(fifth / 50000), 4) / 10000, rep(1, 4), tolerance = 0.05)
    expect_lt(abs(stats::cor(seq_along(fifth), fifth)), 0.03)
    # A cutoff that leaves too few rows.
    bounds <- 0
    testthat::with_mocked_bindings({
        drawn <- dplyr::collect(dplyr::slice_sample(many, n = 5000))$id
    }, ibex_sample_cutoff = function(wanted, rows) {
        bounds <<- bounds + 1
        wanted / rows / 2
    }, .package = "ibex")
    expect_identical(bounds, 1)
    expect_length(unique(drawn), 5000L)

    expect_error(dplyr::sample_n(dplyr::group_by(lazy, g), 51), "less than or equal to 50")
    expect_error(dplyr::slice_sample(lazy, n = 501, weight_by = w), "[Tt]oo few positive")
    expect_error(dplyr::slice_sample(lazy, n = 5, weight_by = w - 1), "not negative")
    # R still draws with replacement.
    set.seed(5)
    repeated <- dplyr::collect(dplyr::slice_sample(lazy, n = 9, replace = TRUE))$id
    set.seed(5)
    expect_equal(repeated, dplyr::slice_sample(input, n = 9, replace = TRUE)$id)
    options(ibex.sampling = "fast")
    expect_error(dplyr::slice_sample(lazy), "must be \"dplyr\" or \"ibex\"")
})

test_that("pivot_wider takes a column named n", {
    input <- tibble::tibble(id = c(1, 1, 2), n = c("a", "b", "a"), v = 1:3)
    expect_verbs(list(
        function(t) tidyr::pivot_wider(t, names_from = n, values_from = v),
        function(t) tidyr::pivot_wider(dplyr::rename(t, n = id, k = n), names_from = k, values_from = v)
    ), sorted = TRUE, input = input)
})

test_that("gather and spread give the rows of tidyr in its order", {
    expect_verbs(list(
        function(t) tidyr::gather(t, k, v, x, y),
        function(t) tidyr::gather(t, "k", "v", x, i, na.rm = TRUE),
        function(t) tidyr::gather(dplyr::select(t, id, g, s), "k", "v", -id),
        function(t) tidyr::gather(dplyr::select(t, x, y)),
        function(t) tidyr::gather(dplyr::group_by(dplyr::select(t, g, x, y), g), k, v, y, x, factor_key = TRUE),
        function(t) tidyr::spread(dplyr::select(dplyr::filter(t, !is.na(g)), id, g, x), g, x),
        function(t) tidyr::spread(dplyr::select(dplyr::filter(t, !is.na(g)), id, g, i), g, i, fill = 0L),
        function(t) tidyr::spread(dplyr::select(dplyr::filter(t, !is.na(f)), id, f, s), f, s, fill = "?", sep = "_"),
        function(t) tidyr::spread(dplyr::group_by(dplyr::select(t, g, id, y), g), id, y)
    ))
    # Numbers sort as numbers.
    expect_verbs(list(function(t) tidyr::spread(t, k, v)),
                 input = tibble::tibble(id = c(2, 1, 2), k = c(10, 9, 9), v = c("a", "b", "c")))
    expect_verbs(list(
        function(t) tidyr::gather(t, k, v, x, y, convert = TRUE),
        function(t) tidyr::spread(dplyr::select(t, id, g, x), g, x)
    ), native = FALSE)
    expect_error(tidyr::spread(ibex_tbl(tibble::tibble(k = c("a", "a"), v = 1:2, id = 1), fallback = "collect"), k, v),
                 "unique combination")
})

test_that("separate and extract split text as tidyr does", {
    input <- tibble::tibble(
        id = 1:9, s = c("a-b", "a", "a-b-c", NA, "", "-a", "\u00e9_\u00fc", "a--b", "x-y-"),
        g = rep(c("u", "v", "w"), 3), f = factor(rep(c("p.q", "r.s", NA), 3)), n = 11:19,
        d = as.Date("2026-01-30") + 0:8
    )
    expect_verbs(input = input, list(
        function(t) tidyr::separate(t, s, c("x", "y"), extra = "drop", fill = "right"),
        function(t) tidyr::separate(t, s, c("x", "y", "z"), sep = "-", extra = "drop", fill = "left"),
        function(t) tidyr::separate(t, s, c("x", "y"), extra = "merge", fill = "left"),
        function(t) tidyr::separate(t, s, c("x", "y"), sep = "-", extra = "merge", fill = "right"),
        function(t) tidyr::separate(t, s, "x", sep = "-", extra = "merge"),
        function(t) tidyr::separate(t, s, c("s", NA), sep = "[-_]", extra = "drop", fill = "right"),
        function(t) tidyr::separate(t, s, c("x", "y"), sep = "\\.", remove = FALSE, fill = "right"),
        function(t) tidyr::separate(dplyr::group_by(t, g), f, c("x", "y")),
        function(t) tidyr::separate(t, d, c("year", "month", "day")),
        function(t) tidyr::separate(t, n, c("x", "y"), sep = 1),
        function(t) tidyr::separate(t, s, c("x", "y", "z"), sep = c(1, 2)),
        function(t) tidyr::extract(t, s, "x"),
        function(t) tidyr::extract(t, s, c("x", "y"), "([a-z])-([a-z])"),
        # A group that takes no part is empty, not missing.
        function(t) tidyr::extract(t, s, c("x", "y"), "(a)(-b)?"),
        function(t) tidyr::extract(t, s, c("x", NA), "^([a-z]*)(-)", remove = FALSE),
        function(t) tidyr::extract(t, f, "x", "\\.(.)$")
    ))
    # The warnings of tidyr, with their rows.
    warned <- function(t, ...) {
        said <- character()
        withCallingHandlers(dplyr::collect(tidyr::separate(t, s, c("x", "y"), ...)), warning = function(w) {
            said <<- c(said, gsub("\n", " ", conditionMessage(w)))
            invokeRestart("muffleWarning")
        })
        said
    }
    long <- tibble::tibble(s = rep(c("a", "a b", "a b c"), 25))
    for (local in list(input, long)) {
        lazy <- ibex_tbl(local, fallback = "error")
        expect_length(warned(local), 2L)
        expect_identical(warned(lazy), warned(local))
        expect_identical(warned(lazy, extra = "merge"), warned(local, extra = "merge"))
        expect_identical(warned(lazy, fill = "left"), warned(local, fill = "left"))
    }
    lazy <- ibex_tbl(input, fallback = "error")
    refused <- function(query) expect_error(query, class = "ibex_translation_error")
    refused(tidyr::separate(lazy, s, c("x", "y"), convert = TRUE))
    refused(tidyr::separate(lazy, s, c("x", "y"), sep = -1))
    refused(tidyr::separate(lazy, s, c("x", "y"), sep = "(?=-)"))
    refused(tidyr::separate(lazy, s, c("id", "y")))
    refused(tidyr::separate(dplyr::group_by(lazy, s), s, c("x", "y")))
    refused(tidyr::extract(lazy, s, "x", "(a)|(b)"))
    # Ibex marks the splits with this character.
    marked <- ibex_tbl(tibble::tibble(s = "a\u001fb-c"), fallback = "error")
    refused(tidyr::separate(marked, s, c("x", "y"), sep = "[-]"))
})

test_that("uncount and separate_rows repeat rows in order", {
    input <- tibble::tibble(
        id = 1:6, a = c("x,y", "z", NA, "", "p;q,r", "\u00e9,\u00fc"), b = c("1,2", "3", "4", "5", "7,8,9", "6"),
        n = c(2, 0, 1, 3, 1, 2), f = factor(c("k,l", "m", NA, "k,l", "m", "m")), g = rep(c("u", "v"), 3)
    )
    expect_verbs(input = input, list(
        function(t) tidyr::uncount(t, n),
        function(t) tidyr::uncount(t, n, .id = "n"),
        function(t) tidyr::uncount(t, n, .remove = FALSE, .id = "copy"),
        function(t) tidyr::uncount(t, 2L),
        function(t) tidyr::uncount(t, 0),
        function(t) tidyr::uncount(t, n + 1),
        function(t) tidyr::uncount(dplyr::group_by(t, g), dplyr::n()),
        function(t) tidyr::uncount(tidyr::uncount(t, n, .id = "one"), one, .id = "two"),
        function(t) tidyr::separate_rows(t, a),
        function(t) tidyr::separate_rows(t, b, sep = ","),
        function(t) tidyr::separate_rows(t, f),
        # A text of one piece stands beside each piece of the other.
        function(t) tidyr::separate_rows(t, a, b),
        function(t) tidyr::separate_rows(t, b, a, sep = "[,;]"),
        function(t) tidyr::separate_rows(dplyr::group_by(t, g, a), a),
        function(t) tidyr::separate_rows(t)
    ))
    lazy <- ibex_tbl(input, fallback = "error")
    refused <- function(query) expect_error(query, class = "ibex_translation_error")
    refused(tidyr::uncount(lazy, -1))
    refused(tidyr::uncount(lazy, n / 2))
    refused(tidyr::uncount(lazy, nchar(a)))
    refused(tidyr::uncount(lazy, n, .id = "a"))
    refused(tidyr::uncount(dplyr::group_by(lazy, n), n))
    refused(tidyr::separate_rows(lazy, n))
    uneven <- tibble::tibble(a = "x,y", b = "1,2,3")
    refused(tidyr::separate_rows(ibex_tbl(uneven, fallback = "error"), a, b))
    expect_error(tidyr::separate_rows(ibex_tbl(uneven, fallback = "collect"), a, b), "recycle")
    refused(tidyr::separate_rows(ibex_tbl(tibble::tibble(a = "x\u001fy"), fallback = "error"), a))
    # Of no rows, tidyr forgets the types.
    none <- dplyr::collect(tidyr::separate_rows(dplyr::filter(lazy, id > 9), a, b))
    expect_identical(dim(none), c(0L, 6L))
})

test_that("other verbs run in local dplyr under each fallback policy", {
    patch <- tibble::tibble(id = 2:3, y = c(20, 30))
    expect_verbs(list(
        function(t) dplyr::group_modify(dplyr::group_by(t, g), ~ head(.x, 1)),
        function(t) dplyr::do(dplyr::group_by(t, g), head(., 1)),
        function(t) dplyr::ungroup(dplyr::mutate(dplyr::rowwise(t), z = max(c(id, i)))),
        function(t) dplyr::group_data(dplyr::group_by(t, g))["g"],
        function(t) dplyr::rows_insert(t, tibble::tibble(id = c(20L, 20L)), by = "id", conflict = "ignore", copy = TRUE)
    ), native = FALSE)
    lazy <- ibex_tbl(verbs_input(), fallback = "collect")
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
        function(t) tidyr::pivot_wider(t, id_cols = g, names_from = b, values_from = y, values_fn = length),
        function(t) tidyr::separate(t, d, c("year", "month", "day"), convert = TRUE),
        function(t) tidyr::complete(dplyr::group_by(t, g), id),
        function(t) tidyr::complete(t, b, fill = list(x = 0), explicit = FALSE),
        function(t) tidyr::expand(t, id / 2),
        function(t) tidyr::expand(t, n = 1:2, m = n + 1),
        function(t) tidyr::separate_rows(t, s, convert = TRUE)
    ), native = FALSE)
    expect_verbs(list(
        function(t) tidyr::expand(t, f),
        function(t) tidyr::expand(t, g, b),
        function(t) tidyr::expand(t, x, f),
        function(t) tidyr::expand(t, tidyr::nesting(g, f), n = c(3L, 1L, 1L)),
        function(t) tidyr::expand(t, day = d, s),
        function(t) tidyr::complete(t, id, b),
        function(t) tidyr::complete(t, f, x, fill = list(i = 0L, s = "none")),
        function(t) tidyr::complete(t, id = 5:12, fill = list(y = 0)),
        function(t) tidyr::complete(t, tidyr::nesting(id, g), f),
        function(t) tidyr::expand(t, g, half = id / 2),
        function(t) tidyr::expand(t, n = seq(id), m = .data$i),
        function(t) tidyr::complete(dplyr::filter(t, id %in% c(2, 5)), id = tidyr::full_seq(id, 1)),
        function(t) tidyr::complete(dplyr::rename(t, day = d), day = seq(min(day, na.rm = TRUE), max(day, na.rm = TRUE), by = "day"), b),
        function(t) tidyr::complete(t, p = seq(min(p, na.rm = TRUE), max(p, na.rm = TRUE), by = "hour"), fill = list(x = 0))
    ))
    grouped_fill <- tryCatch(tidyr::fill(verbs_input(), x, .by = g), error = function(e) NULL)
    if (!is.null(grouped_fill)) expect_verbs(list(function(t) tidyr::fill(t, x, i, .by = g)))
})

test_that("arrange() and distinct() take computed values, and pick() names columns", {
    expect_verbs(list(
        function(t) dplyr::arrange(t, is.na(x), dplyr::desc(abs(x)), id),
        function(t) dplyr::arrange(dplyr::group_by(t, g), x - mean(x, na.rm = TRUE), id),
        function(t) dplyr::arrange(dplyr::group_by(t, g), -id, .by_group = TRUE),
        function(t) dplyr::arrange(t, dplyr::pick(g, i)),
        function(t) dplyr::arrange(t, .data$g, -id),
        function(t) dplyr::distinct(t, z = i %% 2L, g),
        function(t) dplyr::distinct(t, i > 1),
        function(t) dplyr::distinct(t, z = i + 1L, .keep_all = TRUE),
        function(t) dplyr::distinct(dplyr::group_by(t, g), z = i * 2L),
        function(t) dplyr::distinct(t, dplyr::pick(g, f)),
        function(t) dplyr::distinct(dplyr::rename(t, one = g, two = x), one)
    ))
    expect_verbs(list(
        function(t) dplyr::count(t, dplyr::pick(tidyselect::any_of(c("g", "none")))),
        function(t) dplyr::summarise(dplyr::group_by(t, dplyr::pick(g, b)), n = dplyr::n(), .groups = "drop")
    ), sorted = TRUE)
})

test_that("a join with keep = TRUE has the keys of both sides", {
    left <- tibble::tibble(id = c(1L, 2L, NA, 4L), v = 1:4, k = c("a", "b", "c", "d"))
    right <- tibble::tibble(id = c(2L, 4L, 9L, NA), v = 5:8, w = c(1L, 2L, 3L, 4L))
    sorted <- function(data) dplyr::arrange(data, dplyr::across(tidyselect::everything()))
    for (join in list(dplyr::left_join, dplyr::inner_join, dplyr::right_join, dplyr::full_join)) {
        for (by in list("id", c(v = "w"), c(id = "v"), c("id", v = "w"))) {
            for (na in c("na", "never")) {
                native <- join(ibex_tbl(left, fallback = "error"), right, by = by, keep = TRUE, na_matches = na,
                               suffix = c("_l", "_r"))
                expect_equal(sorted(dplyr::collect(native)),
                             sorted(join(left, right, by = by, keep = TRUE, na_matches = na, suffix = c("_l", "_r"))))
            }
        }
    }
})

test_that("rows_insert() stops at a key that is there already", {
    data <- tibble::tibble(id = 1:3, v = c("a", "b", NA))
    source <- ibex_tbl(data, fallback = "error")
    new <- tibble::tibble(id = 4:5, v = c("d", "e"))
    expect_equal(dplyr::collect(dplyr::rows_insert(source, new, by = "id")), dplyr::rows_insert(data, new, by = "id"))
    expect_error(dplyr::collect(dplyr::rows_insert(source, tibble::tibble(id = 3:4), by = "id")), "already exist")
})

test_that("pivot_wider() is native where a cell has one value", {
    long <- tibble::tibble(
        id = c(2L, 1L, 2L, NA, 1L), g = c("b", "a", "a", "b", NA), k = c(1L, 2L, 1L, 2L, 1L),
        x = c(1.5, NaN, 3, NA, 5), d = as.Date("2026-01-01") + 0:4, f = factor(c("u", "v", "u", NA, "v"))
    )
    source <- ibex_tbl(long, fallback = "error")
    same <- function(pivot) expect_equal(dplyr::collect(pivot(source)), pivot(long))
    same(function(t) tidyr::pivot_wider(t, id_cols = id, names_from = g, values_from = x))
    same(function(t) tidyr::pivot_wider(t, id_cols = id, names_from = g, values_from = c(x, d, f)))
    same(function(t) tidyr::pivot_wider(t, id_cols = id, names_from = c(g, k), values_from = f, names_sep = "."))
    same(function(t) tidyr::pivot_wider(t, id_cols = id, names_from = d, values_from = k, names_sort = TRUE,
                                        values_fill = 0L))
    same(function(t) tidyr::pivot_wider(t, id_cols = c(id, k), names_from = g, values_from = d, names_prefix = "g_"))
    same(function(t) tidyr::pivot_wider(dplyr::group_by(t, id), id_cols = id, names_from = g, values_from = k))
    same(function(t) tidyr::pivot_wider(dplyr::select(t, id, name = g, value = k)))
    refuse <- function(...) expect_error(tidyr::pivot_wider(source, ...), class = "ibex_translation_error")
    # Lists of values, and a missing value that is not an empty cell.
    refuse(id_cols = k, names_from = f, values_from = x)
    refuse(id_cols = id, names_from = g, values_from = x, values_fill = 0)
    refuse(id_cols = id, names_from = g, values_from = k, values_fn = sum)
})

test_that("the keys and sizes of groups are asked of Ibex", {
    data <- tibble::tibble(g = c("b", NA, "a", "b"), f = factor(c("v", "u", NA, "v"), levels = c("v", "u")))
    for (keys in list("g", "f", c("f", "g"))) {
        grouped <- dplyr::group_by(data, dplyr::pick(tidyselect::all_of(keys)))
        native <- dplyr::group_by(ibex_tbl(data, fallback = "error"), dplyr::pick(tidyselect::all_of(!!keys)))
        expect_equal(dplyr::group_keys(native), dplyr::group_keys(grouped), ignore_attr = TRUE)
        expect_identical(dplyr::group_size(native), dplyr::group_size(grouped))
        expect_identical(dplyr::n_groups(native), dplyr::n_groups(grouped))
    }
})
