# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

across_input <- function() {
    tibble::tibble(
        g = c("b", "a", "b", "a", "b"),
        x = c(1, 2, NA, 4, 8),
        y = c(10, NaN, 30, 40, 5),
        i = c(3L, 1L, 2L, 5L, 4L),
        flag = c(TRUE, FALSE, NA, TRUE, FALSE),
        day = as.Date("2026-01-01") + c(4, 2, 0, 1, 3)
    )
}

# Each query runs natively, and gives what dplyr gives. Int64 collects as a double.
expect_native <- function(queries, input = across_input()) {
    doubles <- function(data) {
        whole <- vapply(data, is.integer, logical(1))
        data[whole] <- lapply(data[whole], as.double)
        data
    }
    for (run in queries) {
        info <- paste(deparse(body(run)), collapse = " ")
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expected <- run(input)
        actual <- dplyr::collect(lazy)
        expect_identical(names(lazy), names(expected), info = info)
        expect_identical(dplyr::group_vars(actual), dplyr::group_vars(expected), info = info)
        expect_equal(doubles(dplyr::ungroup(actual)), doubles(dplyr::ungroup(expected)), info = info)
    }
}

expect_local <- function(queries, input = across_input()) {
    for (run in queries) {
        info <- paste(deparse(body(run)), collapse = " ")
        expect_error(run(ibex_tbl(input, fallback = "error")), class = "ibex_translation_error", info = info)
        expect_equal(dplyr::collect(run(ibex_tbl(input, fallback = "collect"))), run(input), info = info)
    }
}

test_that("across() adds and replaces columns in mutate()", {
    scale <- 10
    expect_native(list(
        function(data) dplyr::mutate(data, dplyr::across(c(x, y), ~ .x * scale)),
        function(data) dplyr::mutate(data, dplyr::across(c(x, y), function(v) v + i)),
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), \(x) { x / 2 })),
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), abs)),
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), list(abs, half = ~ .x / 2))),
        function(data) dplyr::mutate(data, dplyr::across(x, list(abs))),
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), ~ . + 1, .names = "{toupper(.col)}_{.fn}")),
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), list(a = abs, b = ~ -.x), .names = "{.fn}.{.col}")),
        function(data) dplyr::mutate(data, dplyr::across(c(new = x, i), ~ .x + 1)),
        function(data) dplyr::mutate(data, dplyr::across(c(x, y))),
        function(data) dplyr::mutate(data, dplyr::across(c(x, y), .names = "{.col}_copy")),
        function(data) dplyr::mutate(data, dplyr::across(dplyr::starts_with("nothing"), abs), z = i),
        function(data) dplyr::mutate(data, dplyr::across(where(is.numeric), ~ dplyr::coalesce(.x, 0))),
        function(data) dplyr::mutate(data, dplyr::across(where(~ is.logical(.x) || is.numeric(.x)), is.na)),
        function(data) dplyr::mutate(data, dplyr::across(day, ~ dplyr::lag(.x))),
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), ~ .data$x + .x)),
        function(data) dplyr::transmute(data, dplyr::across(c(x, y), ~ .x + 1), i)
    ))
})

test_that("the fields of one across() read the columns as they were", {
    expect_native(list(
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), ~ .x / x)),
        function(data) dplyr::mutate(data, dplyr::across(c(i, x), ~ .x + i, .names = "{.col}")),
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), ~ .x + x, .names = "{.col}2"), z = x2 + i2),
        function(data) dplyr::mutate(data, dplyr::across(c(i, x), ~ .x + i), z = i, .before = x),
        function(data) dplyr::mutate(data, dplyr::across(c(day, i), ~ dplyr::lag(.x, order_by = i))),
        # Those of the next argument read what it wrote.
        function(data) dplyr::mutate(data, dplyr::across(i, ~ .x + 1, .names = "j"), dplyr::across(j, ~ .x * 2)),
        function(data) dplyr::mutate(data, k = i * 2, dplyr::across(c(i, k), ~ .x + k))
    ))
    # An order survives, unless a field replaces it.
    sorted <- function(data) {
        dplyr::arrange(data, i) |> dplyr::mutate(dplyr::across(c(x, y), ~ .x + x)) |> dplyr::slice_head(n = 3)
    }
    expect_native(list(sorted))
})

test_that("across() leaves out the grouping columns", {
    expect_native(list(
        function(data) dplyr::group_by(data, g) |> dplyr::mutate(dplyr::across(where(is.numeric), ~ .x - min(i))),
        function(data) dplyr::mutate(data, dplyr::across(c(i, flag), ~ sum(.x, na.rm = TRUE)), .by = g),
        function(data) dplyr::group_by(data, g) |>
            dplyr::summarise(dplyr::across(dplyr::everything(), ~ sum(is.na(.x)))) |>
            dplyr::arrange(g),
        function(data) dplyr::mutate(data, dplyr::across(c(i, x), ~ .x + 1), .keep = "used"),
        function(data) dplyr::mutate(data, dplyr::across(c(i, x), ~ .x + 1, .names = "{.col}1"), .keep = "unused")
    ))
    # dplyr's own error, with nothing collected.
    grouped <- dplyr::group_by(ibex_tbl(across_input(), fallback = "warn"), g)
    expect_no_warning(expect_error(dplyr::summarise(grouped, dplyr::across(c(g, i), max)), "`g` doesn't exist"))
    expect_no_warning(expect_error(dplyr::mutate(grouped, dplyr::across(zzz, abs)), "`zzz` doesn't exist"))
})

test_that("across() summarises", {
    keys <- c("i", "x")
    narrow <- function(data, cols) dplyr::summarise(data, dplyr::across({{ cols }}, ~ mean(.x, na.rm = TRUE)))
    expect_native(list(
        function(data) dplyr::summarise(data, dplyr::across(c(i, day), max)),
        function(data) dplyr::summarise(data, dplyr::across(c(x, y), list(lo = ~ min(.x, na.rm = TRUE),
                                                                          hi = ~ max(.x, na.rm = TRUE)))),
        function(data) dplyr::summarise(data, dplyr::across(dplyr::all_of(keys), ~ sum(.x, na.rm = TRUE)), n = dplyr::n()),
        function(data) dplyr::summarise(data, n = dplyr::n(), dplyr::across(i, base::mean)),
        function(data) narrow(data, c(x, i)),
        function(data) dplyr::summarise(data, dplyr::across(i, mean), .by = g) |> dplyr::arrange(g),
        function(data) dplyr::summarise(data, dplyr::across(c(i, flag), ~ sum(is.na(.x))))
    ))
    # Extra arguments still pass, though dplyr retired them.
    lazy <- ibex_tbl(across_input(), fallback = "error")
    expect_equal(dplyr::collect(dplyr::summarise(lazy, dplyr::across(c(x, i), mean, na.rm = TRUE))),
                 tibble::tibble(x = 3.75, i = 3))
    # Here across() selects `n` too, a value of the summary.
    expect_local(list(
        function(data) dplyr::summarise(data, n = dplyr::n(), dplyr::across(where(is.numeric), ~ max(.x, 0))),
        function(data) dplyr::summarise(data, dplyr::across(c(x, i), ~ mean(.x, na.rm = TRUE)), s = sd(i))
    ))
})

test_that("across() names keys", {
    expect_native(list(
        function(data) dplyr::group_by(data, dplyr::across(c(g, flag))),
        function(data) dplyr::group_by(data, dplyr::across(c(g, i), .names = "k_{.col}")),
        function(data) dplyr::group_by(data, g) |> dplyr::group_by(dplyr::across(c(flag, g)), .add = TRUE),
        function(data) dplyr::count(data, dplyr::across(g)) |> dplyr::arrange(g),
        function(data) dplyr::arrange(data, dplyr::across(c(g, i))),
        function(data) dplyr::arrange(data, dplyr::across(c(g, i), dplyr::desc)),
        function(data) dplyr::group_by(data, g) |> dplyr::arrange(dplyr::across(c(g, i))),
        function(data) dplyr::distinct(data, dplyr::across(g)) |> dplyr::arrange(g),
        function(data) dplyr::distinct(data, dplyr::across(dplyr::everything())) |> dplyr::arrange(i)
    ))
})

test_that("if_any() and if_all() combine predicates", {
    expect_native(list(
        function(data) dplyr::filter(data, dplyr::if_any(c(x, y), ~ .x > 5)),
        function(data) dplyr::filter(data, dplyr::if_all(c(x, y), ~ .x > 1)),
        function(data) dplyr::filter(data, dplyr::if_any(dplyr::everything(), is.na)),
        function(data) dplyr::filter(data, !dplyr::if_any(c(x, y, flag), is.na)),
        function(data) dplyr::filter(data, !dplyr::if_all(c(x, y), ~ .x > 1)),
        function(data) dplyr::filter(data, dplyr::if_all(flag)),
        function(data) dplyr::filter(data, dplyr::if_any(c(x, i), \(v) v == 1) | g == "a", i < 5),
        function(data) dplyr::filter(data, dplyr::if_any(c(x, i), list(~ .x == 1, ~ .x == 8))),
        function(data) dplyr::mutate(data, any = dplyr::if_any(c(x, y), ~ .x > 5), all = dplyr::if_all(c(x, y), ~ .x > 5)),
        function(data) dplyr::mutate(data, z = dplyr::if_else(dplyr::if_any(c(x, flag), is.na), 0, 1)),
        function(data) dplyr::summarise(data, n = sum(dplyr::if_any(c(x, y), is.na))),
        function(data) dplyr::group_by(data, g) |> dplyr::filter(dplyr::if_all(c(i), ~ .x == max(.x))),
        # `g` is text, which no number would compare with.
        function(data) dplyr::filter(data, dplyr::if_all(!c(flag, day), ~ .x > 1), .by = g)
    ))
    if (utils::packageVersion("dplyr") >= "1.2.0") {
        expect_native(list(function(data) dplyr::filter_out(data, dplyr::if_any(c(x, y), ~ .x > 5))))
    }
    expect_local(list(
        function(data) dplyr::filter(data, dplyr::if_any(dplyr::starts_with("nothing"), is.na)),
        function(data) dplyr::filter(data, dplyr::if_all(dplyr::starts_with("nothing"), is.na))
    ))
})

test_that("across() leaves the rest to dplyr", {
    double_it <- function(v) v * 2
    fns <- list(lo = min, hi = max)
    expect_local(list(
        function(data) dplyr::summarise(data, dplyr::across(i, fns)),
        function(data) dplyr::mutate(data, both = dplyr::across(c(x, i))),
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), ~ .x * nchar(dplyr::cur_column()))),
        # The empty table a selection is resolved against has no values to test.
        function(data) dplyr::mutate(data, dplyr::across(where(anyNA), is.na)),
        function(data) dplyr::mutate(data, dplyr::across(where(~ is.numeric(.x) && !anyNA(.x)), ~ .x + 1))
    ))
    expect_native(list(
        function(data) dplyr::mutate(data, dplyr::across(c(x, i), double_it)),
        function(data) dplyr::mutate(data, dplyr::across(i, function(v, by = 2) v * by))
    ))
    # A package or a user may have an across() of their own.
    across <- function(...) 1
    expect_native(list(function(data) dplyr::mutate(data, z = across(x))))
})

test_that("a where() that reads values sees the values", {
    is_number <- function(v) is.numeric(v)
    has_na <- function(v) any(is.na(v))
    expect_native(list(
        function(data) dplyr::select(data, where(is.numeric), !where(~ is.numeric(.x))),
        function(data) dplyr::select(data, g, where(is_number)),
        function(data) dplyr::select(data, g, where(function(v) inherits(v, "Date"))),
        function(data) dplyr::relocate(data, where(is.numeric), .after = where(is.logical)),
        function(data) dplyr::rename_with(data, toupper, where(is.numeric)),
        function(data) dplyr::mutate(data, dplyr::across(where(is_number), ~ .x + 1))
    ))
    expect_local(list(
        function(data) dplyr::select(data, where(anyNA)),
        function(data) dplyr::select(data, g, !where(has_na)),
        function(data) dplyr::select(data, where(~ dplyr::n_distinct(.x) < 3)),
        function(data) dplyr::rename_with(data, toupper, where(anyNA)),
        function(data) dplyr::rename(data, only = where(~ is.character(.x) && !anyNA(.x))),
        function(data) dplyr::relocate(data, where(anyNA)),
        function(data) dplyr::relocate(data, g, .after = where(anyNA)),
        function(data) dplyr::mutate(data, z = i, .before = where(anyNA)),
        function(data) dplyr::mutate(data, n = dplyr::n(), .by = where(~ is.character(.x) && !anyNA(.x))),
        function(data) dplyr::filter(data, i == max(i), .by = where(~ is.character(.x) && !anyNA(.x))),
        function(data) dplyr::summarise(data, n = dplyr::n(), .by = where(~ is.character(.x) && !anyNA(.x)))
    ))
    expect_warning(dplyr::select(ibex_tbl(across_input(), fallback = "warn"), where(anyNA)),
                   class = "ibex_fallback_warning")
})

test_that("across() works on a TimeFrame", {
    ticks <- data.frame(ts = as.POSIXct("2024-06-01 09:30:00", tz = "UTC") + c(0, 60, 120, 180),
                        bid = c(1, 2, 3, 4), ask = c(2, 4, 6, 8))
    frame <- as_timeframe(ibex_tbl(ticks, fallback = "error"), ts)
    windowed <- window(frame, "2m") |>
        dplyr::mutate(dplyr::across(c(bid, ask), rolling_sum, .names = "{.col}_sum")) |>
        dplyr::collect()
    expect_equal(windowed$bid_sum, c(1, 3, 5, 7))
    expect_equal(windowed$ask_sum, c(2, 6, 10, 14))
    replaced <- window(frame, "2m") |>
        dplyr::mutate(dplyr::across(c(bid, ask), ~ max(.x) - bid)) |>
        dplyr::collect()
    expect_equal(replaced$bid, c(0, 0, 0, 0))
    expect_equal(replaced$ask, c(1, 2, 3, 4))
    bars <- dplyr::collect(resample(frame, "2m", dplyr::across(dplyr::everything(), max), n = dplyr::n()))
    expect_equal(names(bars), c("ts", "bid", "ask", "n"))
    expect_equal(bars$ask, c(4, 8))
})
