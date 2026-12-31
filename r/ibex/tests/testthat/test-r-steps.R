# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# With fallback = "r", the default, what Ibex cannot run is run in R and the table stays in Ibex.

steps_input <- function() tibble::tibble(
    g = rep(c("b", "a", "b"), c(4, 5, 3)),
    x = c(1, 5, 2, 8, 3, 9, 4, 7, 6, 10, NA, 0),
    i = 1:12,
    s = letters[1:12],
    f = factor(rep(c("u", "v"), 6), levels = c("v", "u")),
    d = as.Date("2026-01-01") + 0:11,
    p = as.POSIXct("2026-01-01 10:00:00", tz = "Europe/Amsterdam") + 3600 * (0:11)
)
clip <- function(v) if (length(v) > 3) pmin(v, 5) else -v

expect_stays <- function(run, input = steps_input()) {
    # From a data frame, and from a plan with steps in it.
    for (table in list(ibex_tbl(input),
                       dplyr::filter(ibex_tbl(input), i < 100L))) {
        expect_no_warning(got <- suppressMessages(run(table)))
        expect_s3_class(got, "ibex_tbl")
        expected <- run(input)
        expect_identical(dplyr::group_vars(got), dplyr::group_vars(expected))
        expect_equal(as.data.frame(dplyr::collect(got)), as.data.frame(expected))
    }
}

test_that("mutate() and transmute() keep the table in Ibex", {
    expect_stays(\(t) dplyr::mutate(t, a = dnorm(x)))
    expect_stays(\(t) dplyr::mutate(t, a = clip(x), .by = g))
    expect_stays(\(t) dplyr::group_by(t, g) |> dplyr::mutate(a = clip(x), b = mean(i)))
    expect_stays(\(t) dplyr::mutate(t, a = x * 2, b = clip(a), c = b + 1, x = clip(x), .by = g))
    expect_stays(\(t) dplyr::mutate(t, dplyr::across(c(x, i), clip), .by = g))
    expect_stays(\(t) dplyr::mutate(t, a = purrr::map_dbl(x, \(v) if (is.na(v)) 0 else v)))
    expect_stays(\(t) dplyr::mutate(t, data.frame(lo = clip(x), hi = rev(i))))
    expect_stays(\(t) dplyr::mutate(t, a = rev(s), b = rev(f), c = rev(d), e = rev(p), h = rev(x > 3)))
    expect_stays(\(t) dplyr::mutate(t, a = clip(x), .keep = "none"))
    expect_stays(\(t) dplyr::mutate(t, a = clip(x), .before = 1))
    expect_stays(\(t) dplyr::transmute(t, a = clip(x), i))
    expect_stays(\(t) dplyr::mutate(t, a = rev(seq_len(dplyr::n())), .by = g))
})

test_that("later verbs are native again", {
    expect_stays(\(t) dplyr::mutate(t, a = clip(x)) |> dplyr::filter(a > 2) |>
                     dplyr::summarise(m = mean(a), .by = g) |> dplyr::arrange(g))
    expect_stays(\(t) dplyr::arrange(t, dplyr::desc(x)) |> dplyr::mutate(x = clip(x)) |> dplyr::arrange(x, i))
})

test_that("filter() takes predicates from R", {
    expect_stays(\(t) dplyr::filter(t, clip(x) > 2))
    expect_stays(\(t) dplyr::filter(t, clip(x) > 2) |> dplyr::filter(FALSE) |> dplyr::mutate(a = clip(x)))
    expect_stays(\(t) dplyr::filter(t, x > 1, clip(x) > 2, i < 11, rev(i) > 2))
    expect_stays(\(t) dplyr::filter(t, clip(x) > 2, x == max(x, na.rm = TRUE) | i > 1, .by = g))
    expect_stays(\(t) dplyr::group_by(t, g) |> dplyr::filter(clip(x) > 2))
    if (utils::packageVersion("dplyr") >= "1.2.0") {
        expect_stays(\(t) dplyr::filter_out(t, clip(x) > 2, i > 3))
    }
})

test_that("summarise() leaves to R only the fields that need it", {
    model <- function(v, w) coef(lm(v ~ w))[[2]]
    # The columns that R gets.
    seen <- NULL
    real <- ibex_local_columns
    local_mocked_bindings(ibex_local_columns = function(x, columns, by) {
        seen <<- c(seen, list(sort(unique(columns))))
        real(x, columns, by)
    })
    only <- function(query, columns) {
        seen <<- NULL
        expect_stays(query)
        expect_true(length(seen) > 0L && all(vapply(seen, identical, logical(1), columns)), info = paste(deparse(query), collapse = ""))
    }
    only(\(t) dplyr::summarise(t, n = dplyr::n(), slope = model(x, i), m = max(d), .by = g), c("g", "i", "x"))
    only(\(t) dplyr::group_by(t, g, f) |> dplyr::summarise(a = clip(x)[1], n = dplyr::n(), .groups = "drop_last"), c("f", "g", "x"))
    only(\(t) dplyr::group_by(t, g, f) |> dplyr::summarise(n = dplyr::n(), a = clip(x)[1], .groups = "keep"), c("f", "g", "x"))
    only(\(t) dplyr::summarise(t, n = dplyr::n(), a = clip(x)[1], m = mean(i)), "x")
    only(\(t) dplyr::filter(t, i > 2) |> dplyr::summarise(n = dplyr::n(), a = clip(x)[1], .by = g), c("g", "x"))
    # A field goes where those that it reads go, also one that takes the name of a column.
    only(\(t) dplyr::summarise(t, n = dplyr::n(), a = clip(x)[1], b = a + 1, c = n * 2, .by = g), c("g", "x"))
    expect_stays(\(t) dplyr::summarise(t, x = mean(i), a = clip(x)[1], n = dplyr::n(), .by = g))
    expect_stays(\(t) dplyr::summarise(t, a = clip(i)[1], i = a, n = dplyr::n(), .by = g))
    expect_stays(\(t) dplyr::summarise(t, dplyr::across(c(x, i), \(v) clip(v)[1]), n = dplyr::n(), .by = g))
    # Numbers drawn at random are those of dplyr.
    draw <- function(t) dplyr::summarise(t, n = dplyr::n(), a = stats::rnorm(1), .by = g)
    input <- tibble::tibble(g = c(2, 1, NA, 2, NaN))
    set.seed(4)
    got <- dplyr::collect(suppressMessages(draw(ibex_tbl(input))))
    set.seed(4)
    expect_equal(as.data.frame(got), as.data.frame(draw(input)))
    # What Ibex cannot hold, and errors, are those of dplyr.
    listed <- function(t) dplyr::summarise(t, n = dplyr::n(), a = list(range(g)), .by = g)
    expect_equal(as.data.frame(suppressWarnings(listed(ibex_tbl(input)))), as.data.frame(listed(input)))
    expect_error(suppressMessages(dplyr::summarise(ibex_tbl(input), n = dplyr::n(), a = stop("no such luck"), .by = g)))
})

test_that("the other verbs take from R only what they group and sort by", {
    label <- function(v) vapply(v, function(e) if (is.na(e)) NA_character_ else if (e > 4) "many" else "few", "")
    only <- NULL
    real <- ibex_local_columns
    local_mocked_bindings(ibex_local_columns = function(x, columns, by) {
        only <<- unique(columns)
        real(x, columns, by)
    }, ibex_replay_in_r = function(...) stop("The whole table went to R."))
    expect_reads <- function(query, columns) {
        only <<- NULL
        expect_stays(query)
        expect_setequal(only, columns)
    }
    expect_reads(\(t) dplyr::arrange(t, clip(x), i), "x")
    expect_reads(\(t) dplyr::group_by(t, g) |> dplyr::arrange(dplyr::desc(label(x)), .by_group = TRUE), "x")
    expect_reads(\(t) dplyr::count(t, k = label(x)) |> dplyr::arrange(k), "x")
    expect_reads(\(t) dplyr::add_count(t, k = label(x)), "x")
    expect_reads(\(t) dplyr::group_by(t, g) |> dplyr::group_by(k = label(x), .add = TRUE), "x")
    expect_reads(\(t) dplyr::distinct(t, k = label(x)), "x")
    expect_reads(\(t) dplyr::distinct(t, g, k = label(x), .keep_all = TRUE), "x")
    expect_reads(\(t) dplyr::slice_max(t, clip(x), n = 2), "x")
    expect_reads(\(t) dplyr::group_by(t, g) |> dplyr::slice_min(dplyr::desc(clip(x)), n = 1, with_ties = FALSE), c("g", "x"))
    expect_reads(\(t) dplyr::reframe(t, q = quantile(i, c(0.1, 0.9)), .by = g), c("g", "i"))
})

test_that("slice_max() orders by an expression, of which each row has a value", {
    input <- tibble::tibble(g = c(1, 1, 2, 2, 2), x = c(-3, 2, NA, NaN, 1))
    for (run in list(function(t) dplyr::slice_max(t, abs(x), n = 1), function(t) dplyr::slice_min(t, x * 2, n = 2),
                     function(t) dplyr::slice_max(dplyr::group_by(t, g), x - mean(x, na.rm = TRUE), n = 1),
                     function(t) dplyr::slice_max(t, -x, n = 2, with_ties = FALSE, na_rm = TRUE))) {
        expect_equal(as.data.frame(dplyr::collect(run(ibex_tbl(input, fallback = "error")))), as.data.frame(run(input)))
    }
    total <- function(v) { s <- 0; for (e in v) s <- s + e; s }
    for (run in list(function(t) dplyr::slice_max(t, mean(x), n = 1), function(t) dplyr::slice_max(t, total(x), n = 1))) {
        expect_error(run(input))
        expect_error(suppressMessages(run(ibex_tbl(input))))
    }
})

test_that("a file is read once for R and Ibex", {
    path <- tempfile(fileext = ".csv")
    on.exit(unlink(path))
    writeLines(c("g,x,z", "a,1,5", "b,2,6", "a,4,7"), path)
    typed <- ibex_read_csv(path, col_types = c("string", "f64", "f64"))
    got <- suppressMessages(dplyr::summarise(typed, n = dplyr::n(), a = clip(x)[1], .by = g))
    expect_equal(as.data.frame(dplyr::collect(got)), data.frame(g = c("a", "b"), n = c(2, 1), a = clip(c(1, 4, 2))[c(1, 3)]))
})

test_that("summarise() goes back to Ibex", {
    model <- function(v, w) coef(lm(v ~ w))[[2]]
    expect_stays(\(t) dplyr::summarise(t, slope = model(x, i), n = dplyr::n(), .by = g))
    expect_stays(\(t) dplyr::group_by(t, g) |> dplyr::summarise(a = model(x, i)) |> dplyr::arrange(dplyr::desc(a)))
    expect_stays(\(t) dplyr::group_by(t, g, f) |> dplyr::summarise(a = clip(x)[1], .groups = "drop_last"))
    expect_stays(\(t) dplyr::summarise(t, a = weighted.mean(x, i, na.rm = TRUE)))
})

test_that("only the columns that the expression reads go to R", {
    read <- function(expr) {
        quo <- rlang::enquo(expr)
        ibex:::ibex_columns_read(rlang::quo_get_expr(quo), rlang::quo_get_env(quo), ibex_tbl(steps_input()))
    }
    all <- names(steps_input())
    named <- function(v) paste(v, get("s"))
    picks <- function() ncol(dplyr::pick(dplyr::everything()))
    nested <- function() picks()
    column <- "x"
    expect_identical(read(dnorm(x)), "x")
    expect_identical(read(clip(x) + i), c("x", "i"))
    expect_identical(read(dplyr::n()), character())
    expect_identical(read(rnorm(3)), character())
    expect_identical(read(.data$x + 1), "x")
    expect_identical(read(.data[["x"]]), "x")
    # rlang looks `column` up when it captures the call.
    expect_identical(read(.data[[column]]), "x")
    expect_identical(read(named(x)), all)
    expect_identical(read(nested()), all)
    # A function in a package may do so too, and this one is not known.
    home <- new.env(parent = globalenv())
    home$inner <- function() ncol(dplyr::pick(dplyr::everything()))
    packaged <- function() inner()
    environment(packaged) <- home
    expect_identical(read(packaged()), all)
    expect_stays(\(t) dplyr::mutate(t, a = nested(), b = rev(.data[[column]])))
})

test_that("random numbers are drawn once, in dplyr's order", {
    draw <- function(run) { set.seed(3); run }
    expect_equal(dplyr::collect(draw(dplyr::mutate(ibex_tbl(steps_input(), fallback = "r"),
                                                   a = runif(dplyr::n()), b = x + 1, c = rnorm(dplyr::n()), .by = g))),
                 draw(dplyr::mutate(steps_input(), a = runif(dplyr::n()), b = x + 1, c = rnorm(dplyr::n()), .by = g)))
    # Also when the verb turns out to need dplyr as a whole.
    expect_warning(got <- draw(dplyr::mutate(ibex_tbl(steps_input(), fallback = "r"),
                                             a = runif(dplyr::n()), b = as.list(i))),
                   class = "ibex_fallback_warning")
    expect_equal(got, draw(dplyr::mutate(steps_input(), a = runif(dplyr::n()), b = as.list(i))))
})

test_that("a verb that Ibex does not have gives its table back", {
    expect_stays(\(t) dplyr::group_by(t, g) |> dplyr::group_modify(~ head(.x, 1)) |> dplyr::filter(i > 1))
    expect_stays(\(t) dplyr::group_by(t, g) |> dplyr::do(head(., 2)))
    expect_stays(\(t) dplyr::arrange(t, dnorm(x)))
    expect_stays(\(t) dplyr::mutate(t, a = clip(x), .keep = "used"))
    grouped <- dplyr::group_by(ibex_tbl(steps_input()), g)
    expect_length(suppressMessages(dplyr::group_split(grouped)), 2L)
})

test_that("R does not run a function inside a window()", {
    for (policy in c("r", "warn", "error")) {
        table <- window(ibex_tbl(steps_input(), fallback = policy), "2 rows")
        expect_error(dplyr::mutate(table, a = clip(x)), if (policy == "error") "Cannot translate" else "R has no window",
                     class = "ibex_translation_error")
    }
})

test_that("a message says what R runs, once", {
    odd <- function(v) if (length(v)) v
    table <- ibex_tbl(steps_input())
    said <- function(code) {
        messages <- character()
        withCallingHandlers(code, ibex_r_step_message = function(m) {
            messages <<- c(messages, strsplit(conditionMessage(m), "\n")[[1L]][[1L]])
            invokeRestart("muffleMessage")
        })
        messages
    }
    expect_identical(said(dplyr::mutate(table, a = odd(x + 41), b = x + 1)), "Ibex cannot run `odd(x + 41)`, so R does.")
    expect_identical(said(dplyr::filter(table, odd(x + 41) > 1)), character())
    expect_identical(said(dplyr::group_indices(table)), "Ibex cannot run `group_indices()`, so R does.")
    expect_identical(said(dplyr::mutate(table, a = x + 1)), character())
    long <- said(dplyr::mutate(table, a = odd(x + 1000000 + 2000000 + 3000000 + 4000000 + 5000000 + 6000000)))
    expect_lt(nchar(long), 100)
    expect_identical(said(dplyr::mutate(ibex_tbl(steps_input(), fallback = "collect"), a = odd(x + 42))), character())
})

test_that("what does not fit falls back as a whole, with a warning", {
    table <- ibex_tbl(steps_input(), fallback = "r")
    whole <- function(run) {
        expect_warning(got <- run(table), class = "ibex_fallback_warning")
        expect_s3_class(got, "tbl_df")
        expect_equal(got, run(steps_input()))
    }
    whole(\(t) dplyr::mutate(t, a = as.list(x)))
    whole(\(t) dplyr::mutate(t, a = d - rev(d)))
    # A date between two days, one without an end, and a missing level.
    whole(\(t) dplyr::mutate(t, a = mean(d)))
    whole(\(t) dplyr::mutate(t, a = structure(rep(Inf, dplyr::n()), class = "Date")))
    whole(\(t) dplyr::mutate(t, a = addNA(factor(ifelse(i > 3, NA, s)))))
    whole(\(t) dplyr::rowwise(t))
    # dplyr's own error.
    fails <- function(v) stop("no luck")
    expect_error(dplyr::mutate(table, a = fails(x)), "a = fails(x)", fixed = TRUE)
    expect_error(dplyr::filter(table, fails(x)), "no luck|filter")
    # The other settings do what they did.
    expect_error(dplyr::mutate(ibex_tbl(steps_input(), fallback = "error"), a = clip(x)),
                 class = "ibex_translation_error")
    expect_s3_class(dplyr::mutate(ibex_tbl(steps_input(), fallback = "collect"), a = clip(x)), "tbl_df")
})

test_that("a TimeFrame keeps its index", {
    frame <- as_timeframe(ibex_tbl(steps_input(), fallback = "r"), p)
    got <- dplyr::mutate(frame, a = clip(x))
    expect_s3_class(got, "ibex_tbl")
    bars <- function(t) dplyr::collect(resample(t, "2h", a = sum(a, na.rm = TRUE)))
    expect_equal(sum(bars(got)$a), sum(clip(steps_input()$x), na.rm = TRUE))
    # Overwritten, it is an index no more.
    expect_null(suppressMessages(dplyr::mutate(frame, p = rev(p)))$time_index)
})
