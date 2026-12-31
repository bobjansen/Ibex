# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

test_that("ibex_tbl identity is lazy, repeatable, and schema-aware", {
    input <- tibble::tibble(
        symbol = c("A", "B", "A"),
        price = c(11, 5, 20),
        size = c(2L, 3L, 4L)
    )
    query <- ibex_tbl(input, fallback = "error")

    expect_s3_class(query, "ibex_tbl")
    expect_identical(names(query), names(input))
    expect_equal(dim(query), c(3L, 3L))
    expect_equal(dplyr::collect(query), input)
    expect_equal(dplyr::collect(query), input)

    schema <- session_table_schema(query$session, query$source)
    expect_identical(schema$name, names(input))
    expect_identical(schema$type, c("String", "Float64", "Int64"))
    expect_false(any(schema$nullable))
    expect_identical(attr(schema, "rows"), 3)
    expect_named(attr(schema, "ordering"), c("name", "descending"))
    expect_length(attr(schema, "time_index"), 0L)
    expect_identical(attr(schema, "generation"), query$generation)
    expect_length(attr(schema, "grouped_by"), 0L)
})

test_that("integer extrema are infinite where no value is left", {
    input <- tibble::tibble(g = c("a", "a", "b", "b"), i = c(3L, 1L, NA, NA), j = 1:4,
                            flag = c(TRUE, FALSE, NA, NA), day = as.Date("2026-01-01") + 0:3)
    extrema <- list(
        function(data) dplyr::summarise(data, lo = min(i, na.rm = TRUE), hi = max(i, na.rm = TRUE), .by = g),
        function(data) dplyr::summarise(data, lo = min(flag, na.rm = TRUE), hi = max(flag, na.rm = TRUE), .by = g),
        function(data) dplyr::summarise(data, hi = max(i, na.rm = TRUE), top = max(j)),
        function(data) dplyr::summarise(dplyr::filter(data, j > 1), lo = min(j), hi = max(j)),
        function(data) dplyr::summarise(dplyr::filter(data, j > 9), lo = min(j), hi = max(j)),
        # A group has a row, so its extrema keep their type.
        function(data) dplyr::summarise(dplyr::filter(data, j > 1), hi = max(j), last = max(day), .by = g),
        function(data) dplyr::summarise(dplyr::filter(data, j > 9), hi = max(j), last = max(day), .by = g),
        function(data) dplyr::summarise(dplyr::filter(data, j > 1), last = max(day), first = min(day))
    )
    for (run in extrema) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), suppressWarnings(run(input)), info = deparse(body(run)))
    }
    kept <- extrema[[6]](ibex_tbl(input, fallback = "error"))
    expect_identical(unname(kept$schema$types), c("String", "Int64", "Date"))
})

test_that("integer extrema may be infinite in mutate() and filter()", {
    input <- tibble::tibble(g = c("a", "a", "b", "b", "c"), i = c(3L, 1L, NA, NA, 7L), j = 1:5,
                            flag = c(TRUE, FALSE, NA, NA, NA))
    rows <- list(
        function(data) dplyr::mutate(data, lo = min(i, na.rm = TRUE), hi = max(i, na.rm = TRUE), .by = g),
        function(data) dplyr::mutate(data, i = i - max(i, na.rm = TRUE)),
        function(data) dplyr::mutate(data, top = i == max(i, na.rm = TRUE), low = -max(i, na.rm = TRUE) < i,
                                     above = j > max(i, na.rm = TRUE), .by = g),
        function(data) dplyr::mutate(data, any = max(flag, na.rm = TRUE), is = max(flag, na.rm = TRUE) == 1L, .by = g),
        function(data) dplyr::mutate(data, dplyr::across(c(i, j), ~ max(.x, na.rm = TRUE))),
        function(data) dplyr::filter(data, i == max(i, na.rm = TRUE)),
        function(data) dplyr::filter(data, i == max(i, na.rm = TRUE), .by = g),
        function(data) dplyr::filter(data, i != max(i, na.rm = TRUE), .by = g),
        function(data) dplyr::filter(data, j > max(i, na.rm = TRUE), .by = g),
        function(data) dplyr::filter(data, !(j <= max(i, na.rm = TRUE)), .by = g),
        function(data) dplyr::filter(data, max(i, na.rm = TRUE) > min(i, na.rm = TRUE), .by = g),
        function(data) dplyr::filter(data, max(i, na.rm = TRUE) > 3.5, .by = g),
        function(data) dplyr::filter(data, i > 99, j == max(i, na.rm = TRUE))
    )
    for (run in rows) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), suppressWarnings(run(input)), info = deparse(body(run)))
    }

    # Neighbours beyond 2^53, which are one double.
    skip_if_not_installed("bit64")
    ids <- tibble::tibble(id = bit64::as.integer64(c("9007199254740992", "9007199254740993", NA)), v = 1:3)
    lazy <- ibex_tbl(ids, fallback = "error")
    expect_equal(dplyr::collect(dplyr::select(dplyr::filter(lazy, id == max(id, na.rm = TRUE)), v))$v, 2)
    expect_equal(dplyr::collect(dplyr::select(dplyr::filter(lazy, id < max(id, na.rm = TRUE)), v))$v, 1)
})

test_that("extrema of dates and times are missing where no value is left", {
    zone <- "America/New_York"
    input <- tibble::tibble(
        g = c("a", "a", "b", "b", "c"), v = 1:5,
        day = as.Date("2026-01-01") + c(3, 1, NA, NA, 7), other = as.Date("2026-01-01") + c(2, 5, 1, NA, 7),
        time = as.POSIXct("2026-01-01", tz = zone) + c(3, 1, NA, NA, 7),
        then = as.POSIXct("2026-01-01", tz = zone) + c(2, 5, 1, NA, 7)
    )
    cut <- as.Date("2026-01-03")
    run_all <- list(
        function(data) dplyr::summarise(data, lo = min(day, na.rm = TRUE), hi = max(day, na.rm = TRUE), .by = g),
        function(data) dplyr::summarise(data, lo = min(time, na.rm = TRUE), hi = max(time, na.rm = TRUE), .by = g),
        function(data) dplyr::summarise(dplyr::filter(data, v > 9), hi = max(day, na.rm = TRUE),
                                        late = max(time, na.rm = TRUE)),
        function(data) dplyr::summarise(data, late = max(day, na.rm = TRUE) > cut,
                                        text = min(day, na.rm = TRUE) > "2026-01-03", .by = g),
        function(data) dplyr::mutate(data, hi = max(day, na.rm = TRUE), lo = min(time, na.rm = TRUE), .by = g),
        function(data) dplyr::mutate(data, dplyr::across(c(day, time), ~ max(.x, na.rm = TRUE)), .by = g),
        function(data) dplyr::filter(data, day == max(day, na.rm = TRUE)),
        function(data) dplyr::filter(data, time == min(time, na.rm = TRUE), .by = g),
        function(data) dplyr::filter(data, max(day, na.rm = TRUE) == min(day, na.rm = TRUE), .by = g),
        function(data) dplyr::filter(data, max(day, na.rm = TRUE) == max(day, na.rm = TRUE), .by = g)
    )
    # Every operator, against a column that may itself be missing.
    for (operator in c("==", "!=", "<", "<=", ">", ">=")) {
        compare <- rlang::new_function(rlang::pairlist2(data = ), rlang::expr({
            dplyr::mutate(data,
                          a = !!rlang::call2(operator, quote(other), quote(max(day, na.rm = TRUE))),
                          b = !!rlang::call2(operator, quote(min(time, na.rm = TRUE)), quote(then)),
                          c = !!rlang::call2(operator, quote(min(day, na.rm = TRUE)), quote(max(day, na.rm = TRUE))),
                          .by = g)
        }))
        keep <- rlang::new_function(rlang::pairlist2(data = ), rlang::expr({
            dplyr::filter(data, !(!!rlang::call2(operator, quote(other), quote(max(day, na.rm = TRUE)))), .by = g)
        }))
        run_all <- c(run_all, compare, keep)
    }
    finite <- function(data) {
        # R's infinite date prints as NA.
        data[] <- lapply(data, function(column) {
            if (inherits(column, c("Date", "POSIXct"))) column[is.infinite(unclass(column))] <- NA
            column
        })
        data
    }
    for (run in run_all) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), finite(suppressWarnings(run(input))),
                     info = paste(deparse(body(run)), collapse = " "))
    }
    # Elsewhere the infinity would show.
    for (run in list(
        function(data) dplyr::mutate(data, m = pmax(other, max(day, na.rm = TRUE)), .by = g),
        function(data) dplyr::mutate(data, m = is.na(max(day, na.rm = TRUE)), .by = g),
        function(data) dplyr::mutate(data, m = dplyr::between(other, min(day, na.rm = TRUE), cut), .by = g),
        function(data) dplyr::mutate(data, m = max(day, na.rm = TRUE) %in% NA, .by = g),
        function(data) dplyr::mutate(data, m = other > max(day, na.rm = TRUE) + 1, .by = g)
    )) {
        expect_error(run(ibex_tbl(input, fallback = "error")), class = "ibex_translation_error")
    }
})

test_that("extrema of text are missing where no value is left", {
    # Lower case only, which every locale orders as Ibex does.
    input <- tibble::tibble(g = c("a", "a", "b", "b", "c"), v = 1:5,
                            s = c("pear", "fig", NA, NA, "plum"), t = c("kiwi", "pear", "fig", "date", "plum"))
    run_all <- list(
        function(data) dplyr::summarise(data, lo = min(s, na.rm = TRUE), hi = max(s, na.rm = TRUE), .by = g),
        function(data) dplyr::summarise(data, none = is.na(max(s, na.rm = TRUE)), .by = g),
        function(data) dplyr::summarise(dplyr::filter(data, v > 1), lo = min(t), hi = max(t)),
        function(data) dplyr::summarise(dplyr::filter(data, v > 9), lo = min(t), hi = max(s, na.rm = TRUE)),
        function(data) dplyr::mutate(data, hi = max(s, na.rm = TRUE), after = t > max(s, na.rm = TRUE), .by = g),
        function(data) dplyr::mutate(data, hi = max(s, na.rm = TRUE), lo = min(t)),
        function(data) dplyr::mutate(data, dplyr::across(c(s, t), ~ max(.x, na.rm = TRUE)), .by = g),
        function(data) dplyr::mutate(data, s = dplyr::coalesce(max(s, na.rm = TRUE), "none"), .by = g),
        function(data) dplyr::mutate(dplyr::filter(data, v > 9), hi = max(t), lo = min(s, na.rm = TRUE)),
        function(data) dplyr::filter(data, s == max(s, na.rm = TRUE)),
        function(data) dplyr::filter(data, t >= max(s, na.rm = TRUE), .by = g),
        function(data) dplyr::filter(data, is.na(max(s, na.rm = TRUE)), .by = g)
    )
    for (run in run_all) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), suppressWarnings(run(input)), info = deparse(body(run)))
    }
})

test_that("mutate() takes an extremum of an empty table", {
    input <- tibble::tibble(v = 1:2, day = as.Date("2026-01-01") + 0:1, x = c(1, 2),
                            time = as.POSIXct("2026-01-01", tz = "UTC") + 0:1)
    run <- function(data) {
        dplyr::mutate(dplyr::filter(data, v > 9), a = max(day), b = min(time), c = max(v), d = median(x), e = day < max(day))
    }
    expect_equal(dplyr::collect(run(ibex_tbl(input, fallback = "error"))), suppressWarnings(run(input)))
})

test_that("is.na() takes an aggregate in summarise()", {
    input <- tibble::tibble(g = c("a", "a", "b"), v = 1:3)
    run <- function(data) dplyr::summarise(data, single = is.na(sd(v)), top = !is.na(max(v)), .by = g)
    expect_equal(dplyr::collect(run(ibex_tbl(input, fallback = "error"))), run(input))
})

test_that("summarise() does not read a column that an earlier field replaced", {
    input <- tibble::tibble(x = c(1, 2, 4), y = 1:3)
    total <- 100
    replaced <- list(
        function(data) dplyr::summarise(data, x = mean(x), s = sd(x)),
        function(data) dplyr::summarise(data, x = mean(x), s = sum(.data$x))
    )
    for (run in replaced) {
        expect_error(run(ibex_tbl(input, fallback = "error")), "Cannot translate",
                     class = "ibex_translation_error")
        expect_equal(run(ibex_tbl(input, fallback = "collect")), run(input))
    }
    kept <- function(data) dplyr::summarise(data, s = sd(x), x = mean(x), y = max(y))
    expect_equal(dplyr::collect(kept(ibex_tbl(input, fallback = "error"))), kept(input))
    # The field and not the variable of its name.
    share <- function(data) dplyr::summarise(data, total = sum(x), share = max(x) / total)
    expect_equal(dplyr::collect(share(ibex_tbl(input, fallback = "error"))), share(input))
})

test_that("window() counts rows", {
    ticks <- data.frame(g = c("a", "b", "a", "b", "a"), x = c(1, 2, 4, 8, 16))
    lazy <- ibex_tbl(ticks, fallback = "error")
    result <- window(lazy, "2 rows") |>
        dplyr::mutate(total = sum(x), mean = rolling_mean(x), own = rolling_sum(x, 3)) |>
        dplyr::collect()
    expect_equal(result$total, c(1, 3, 6, 12, 24))
    expect_equal(result$mean, c(1, 1.5, 3, 6, 12))
    expect_equal(result$own, c(1, 3, 7, 14, 28))
    grouped <- window(lazy, "2 rows") |>
        dplyr::mutate(total = sum(x), .by = g) |>
        dplyr::collect()
    expect_equal(grouped$total, c(1, 2, 5, 10, 20))
    expect_error(window(lazy, "2 rows", aligned = TRUE), "needs a window of time")
    expect_error(window(lazy, "0 rows"), "requires as_timeframe")
    expect_error(window(lazy, "2m"), "requires as_timeframe")
})

test_that("a windowed mutate() takes several min() and max() fields", {
    ticks <- data.frame(
        ts = as.POSIXct("2024-06-01 09:30:00", tz = "America/New_York") + c(0, 60, 120, 180),
        price = c(20, 10, 30, 15),
        n = c(2L, 1L, 3L, 1L),
        g = c("a", "a", "b", "b"),
        gap = c(1, NA, 3, 4)
    )
    windowed <- ibex_tbl(ticks, fallback = "error") |>
        as_timeframe(ts) |>
        window("2m")
    result <- windowed |>
        dplyr::mutate(high = max(price), low = min(price), top = max(n), bottom = min(n),
                      last = max(ts), first = min(ts), spread = high - low) |>
        dplyr::collect()
    expect_equal(result$high, c(20, 20, 30, 30))
    expect_equal(result$low, c(20, 10, 10, 15))
    expect_equal(result$top, c(2, 2, 3, 3))
    expect_equal(result$bottom, c(2, 1, 1, 1))
    expect_equal(result$last, ticks$ts)
    expect_equal(result$first, ticks$ts[c(1, 1, 2, 3)])
    expect_equal(result$spread, c(0, 10, 20, 15))

    grouped <- windowed |>
        dplyr::group_by(g) |>
        dplyr::mutate(high = max(price), low = min(price)) |>
        dplyr::collect()
    expect_equal(grouped$high, c(20, 20, 30, 30))
    expect_equal(grouped$low, c(20, 10, 30, 15))

    # NA in just the windows that hold the missing value, also where such a
    # column has overwritten another.
    gaps <- dplyr::collect(dplyr::mutate(windowed, high = max(price), low = min(gap)))
    expect_equal(gaps$high, result$high)
    expect_equal(gaps$low, c(1, NA, NA, 3))
    expect_equal(dplyr::collect(dplyr::mutate(windowed, price = gap, low = min(price)))$low, c(1, NA, NA, 3))
})

test_that("TimeFrame windows render lazily and execute rolling expressions", {
    ticks <- tibble::tibble(
        ts = as.POSIXct(c(0, 60, 120), origin = "1970-01-01", tz = "UTC"),
        price = c(10, 20, 30)
    )
    query <- ibex_tbl(ticks, fallback = "error") |>
        as_timeframe(ts) |>
        window("2m") |>
        dplyr::mutate(avg = rolling_mean(price), n = rolling_count())

    expect_s3_class(query, "ibex_tbl")
    rendered <- ibex_render_plan(query)
    expect_match(rendered, "as_timeframe\\(")
    expect_match(rendered, "window 2m, update")
    result <- dplyr::collect(query)
    expect_equal(result$avg, c(10, 15, 25))
    expect_equal(result$n, c(1, 2, 2))
})

test_that("rolling_cov(), rolling_corr() and rolling_beta() match R", {
    x <- c(1, 2, 4, NA, 3, 3, 3, 8)
    y <- c(2, 1, 5, 6, 2, 9, 4, 4)
    data <- ibex_tbl(tibble::tibble(id = 1:8, x = x, y = y), fallback = "error")
    result <- data |> dplyr::arrange(id) |>
        dplyr::mutate(v = rolling_cov(x, y, 3), r = rolling_corr(x, y, 3), b = rolling_beta(y, x, 3)) |>
        dplyr::collect()
    by_window <- function(f) vapply(1:8, function(i) {
        rows <- max(1L, i - 2L):i
        rows <- rows[!is.na(x[rows])]
        if (length(rows) < 2L) NA_real_ else suppressWarnings(f(x[rows], y[rows]))
    }, numeric(1))
    expect_equal(result$v, by_window(stats::cov))
    expect_equal(result$r, by_window(stats::cor))
    expect_equal(result$b, by_window(function(x, y) if (stats::var(x) == 0) NA_real_ else stats::cov(x, y) / stats::var(x)))
    expect_error(dplyr::mutate(data, r = rolling_corr(x)), "two columns")
})

test_that("resample() bars are known to hold no missing values", {
    data <- tibble::tibble(
        ts = as.POSIXct("2024-06-01", tz = "UTC") + 86400 * c(0, 0, 1, 3),
        g = c(1L, 2L, 1L, 1L), v = c(1, 2, 3, 4), gap = c(NA, 2, 3, 4)
    )
    bars <- as_timeframe(ibex_tbl(data, fallback = "error"), "ts") |>
        resample("1d", n = dplyr::n(), avg = mean(v), low = min(v),
                 most = max(gap, na.rm = TRUE))
    nullable <- stats::setNames(bars$schema$nullable, bars$schema$names)
    expect_false(any(nullable[c("ts", "n", "avg", "low")]))

    # So a column derived from the bar label can index another TimeFrame.
    out <- bars |>
        dplyr::mutate(day = as.Date(ts)) |>
        dplyr::select(day, avg) |>
        as_timeframe("day") |>
        window("2d") |>
        dplyr::mutate(trail = mean(avg)) |>
        dplyr::collect()
    expect_equal(out$day, as.Date(c("2024-06-01", "2024-06-02", "2024-06-04")))
    expect_equal(out$trail, c(1.5, 2.25, 4))
})

test_that("resample creates lazy time bars, optionally partitioned", {
    ticks <- tibble::tibble(
        ts = as.POSIXct(c(0, 30, 60, 90), origin = "1970-01-01", tz = "UTC"),
        symbol = c("A", "A", "B", "B"),
        price = c(10, 20, 30, 40)
    )
    query <- ibex_tbl(ticks, fallback = "error") |>
        as_timeframe(ts) |>
        resample("1m", close = dplyr::last(price), n = dplyr::n(), .by = symbol)

    expect_s3_class(query, "ibex_tbl")
    expect_match(ibex_render_plan(query), "resample 1m, select")
    result <- dplyr::collect(query)
    expect_equal(result$symbol, c("A", "B"))
    expect_equal(result$close, c(20, 40))
    expect_equal(result$n, c(2, 2))
    expect_equal(as.numeric(result$ts), c(0, 60))
})

test_that("R factors bind as categorical columns", {
    input <- tibble::tibble(
        symbol = factor(c("A", NA, "B", "A"), levels = c("B", "A")),
        value = 1:4
    )
    query <- ibex_tbl(input, fallback = "error")
    schema <- session_table_schema(query$session, query$source)

    expect_identical(schema$type, c("Categorical", "Int64"))
    expect_identical(schema$categorical, c(TRUE, FALSE))
    expect_identical(schema$nullable, c(TRUE, FALSE))
    expect_equal(as.character(dplyr::collect(query)$symbol), as.character(input$symbol))
})

test_that("a categorical column collects back as a factor, levels intact", {
    input <- tibble::tibble(
        symbol = factor(c("A", NA, "B", "A"), levels = c("B", "A")),
        value = 1:4
    )
    collected <- dplyr::collect(ibex_tbl(input, fallback = "error"))

    # Decoding the dictionary to one R string per row loses the encoding and
    # costs a per-row materialization; a Categorical is an R factor already.
    expect_s3_class(collected$symbol, "factor")
    expect_identical(levels(collected$symbol), c("B", "A"))
    expect_identical(collected$symbol, input$symbol)
})

test_that("character columns stay String, and stay character on the way back", {
    input <- tibble::tibble(g = c("a", "b", "a"), v = 1:3)
    query <- ibex_tbl(input, fallback = "error")

    expect_identical(session_table_schema(query$session, query$source)$type[[1]], "String")
    expect_identical(dplyr::collect(query)$g, c("a", "b", "a"))
})

test_that("categorical_strings binds character columns as Categorical", {
    input <- tibble::tibble(g = c("a", NA, "b", "a"), v = 1:4)
    query <- ibex_tbl(input, fallback = "error", categorical_strings = TRUE)
    schema <- session_table_schema(query$session, query$source)

    expect_identical(schema$type, c("Categorical", "Int64"))
    expect_identical(schema$nullable, c(TRUE, FALSE))

    collected <- dplyr::collect(query)
    expect_s3_class(collected$g, "factor")
    expect_identical(as.character(collected$g), input$g)

    # The point of the encoding is that grouping sees the codes; the answer
    # must not change because of it.
    expect_equal(
        dplyr::collect(dplyr::summarise(dplyr::group_by(query, g), n = dplyr::n(),
                                        .groups = "drop")) |>
            dplyr::mutate(g = as.character(g)) |>
            dplyr::arrange(g),
        dplyr::arrange(dplyr::count(input, g, name = "n"), g),
        ignore_attr = TRUE
    )
})

test_that("a text column long enough to be read in parallel arrives as it was", {
    n <- 300007L
    key <- (seq_len(n) * 7919L) %% 5003L
    text <- paste0(strrep("x", key %% 23L), key)
    text[key == 11L] <- ""
    late <- c(rep("first", n - 3L), "second", NA, "third")
    df <- data.frame(plain = text, gaps = replace(text, key %% 5L == 0L, NA), late = late,
                     all_na = rep(NA_character_, n), unique = as.character(seq_len(n)))
    for (encoded in c(FALSE, TRUE)) {
        # Data frames of a few rows are read in one piece.
        for (rows in list(seq_len(n), 1:70, integer())) {
            input <- df[rows, , drop = FALSE]
            rownames(input) <- NULL
            session <- create_session()
            out <- as.data.frame(session_eval(session, "src;", tables = list(
                src = if (encoded) structure(input, ibex_categorical_strings = TRUE) else input)))
            for (name in names(input)) {
                expect_identical(as.character(out[[name]]), input[[name]], label = paste(name, encoded, length(rows)))
            }
            if (encoded && length(rows)) {
                # The dictionary lists the strings by first appearance.
                expect_identical(levels(out$gaps), unique(stats::na.omit(input$gaps)), ignore_attr = TRUE)
            }
        }
    }
    # The same bytes in two encodings are two R strings, here in different parts.
    marked <- "caf\u00e9"
    unmarked <- marked
    Encoding(unmarked) <- "bytes"
    input <- structure(data.frame(g = c(rep(marked, n), unmarked)), ibex_categorical_strings = TRUE)
    out <- session_eval(create_session(), "src;", tables = list(src = input))
    expect_identical(nlevels(as.data.frame(out)$g), 1L)
})

test_that("the display name is the caller's expression, not the data", {
    # `substitute(x)` reports the promise's expression only until something
    # rebinds `x`. Both the nanoarrow conversion and `categorical_strings`
    # rebind it, and deparsing the *value* names the table after its own
    # contents -- and costs seconds on a large one.
    prices <- tibble::tibble(g = c("a", "b"), v = 1:2)

    expect_identical(ibex_tbl(prices, fallback = "error")$display_name, "prices")
    expect_identical(
        ibex_tbl(prices, fallback = "error", categorical_strings = TRUE)$display_name,
        "prices"
    )
    expect_identical(ibex_tbl(prices, fallback = "error", name = "custom")$display_name, "custom")
})

test_that("string encoding survives duplicate text arriving as distinct CHARSXPs", {
    # Two equal strings can reach C++ as different CHARSXPs when their
    # encodings differ, and two dictionary entries with equal text would split
    # one group in two.
    native <- "café"
    utf8 <- enc2utf8(native)
    input <- tibble::tibble(g = c(native, utf8, "x"), v = c(1L, 1L, 1L))
    query <- ibex_tbl(input, fallback = "error", categorical_strings = TRUE)

    grouped <- dplyr::collect(
        dplyr::summarise(dplyr::group_by(query, g), n = dplyr::n(), .groups = "drop")
    )
    expect_identical(nrow(grouped), 2L)
    expect_setequal(as.character(grouped$g), c(native, "x"))
    expect_identical(sort(grouped$n), c(1, 2))
})

test_that("core analytical pipeline stays lazy and matches dplyr", {
    input <- tibble::tibble(
        symbol = c("A", "B", "A", "B"),
        price = c(11, 5, 20, 12),
        size = c(2L, 3L, 4L, 2L)
    )
    cutoff <- 10

    actual <- ibex_tbl(input, fallback = "error") |>
        dplyr::filter(price > cutoff) |>
        dplyr::mutate(notional = price * size) |>
        dplyr::group_by(symbol) |>
        dplyr::summarise(total = sum(notional), .groups = "drop") |>
        dplyr::arrange(dplyr::desc(total))

    expected <- input |>
        dplyr::filter(price > cutoff) |>
        dplyr::mutate(notional = price * size) |>
        dplyr::group_by(symbol) |>
        dplyr::summarise(total = sum(notional), .groups = "drop") |>
        dplyr::arrange(dplyr::desc(total))

    expect_s3_class(actual, "ibex_tbl")
    expect_equal(dplyr::collect(actual), expected)
    rendered <- paste(capture.output(dplyr::show_query(actual)), collapse = "\n")
    expect_match(rendered, "\\^__ibex_dplyr_scalar_0001<numeric>")
    # The captured value must not survive into the rendered plan. Anchor on the
    # comparison rather than searching for "10" anywhere: generated binding
    # names are zero-padded counters, so a bare substring search starts failing
    # the moment the tenth binding of the session is rendered.
    expect_false(any(grepl("> 10", rendered, fixed = TRUE)))
})

test_that("select rename relocate transmute and distinct preserve names", {
    input <- tibble::tibble(a = c(1L, 1L, 2L), `odd name` = c(2, 2, 3), z = 4:6)
    source <- ibex_tbl(input, fallback = "error")

    projected <- source |>
        dplyr::select(z, a, `odd name`) |>
        dplyr::rename(id = a) |>
        dplyr::relocate(`odd name`, .after = id)
    expect_equal(dplyr::collect(projected), input |> dplyr::select(z, a, `odd name`) |> dplyr::rename(id = a) |> dplyr::relocate(`odd name`, .after = id))

    expect_equal(
        dplyr::collect(dplyr::transmute(source, doubled = a * 2L)),
        dplyr::transmute(input, doubled = a * 2L)
    )
    expect_equal(
        dplyr::collect(dplyr::select(source, tidyselect::where(is.numeric))),
        dplyr::select(input, tidyselect::where(is.numeric))
    )
    expect_equal(dplyr::collect(dplyr::distinct(source, a)), dplyr::distinct(input, a))

    grouped <- source |>
        dplyr::group_by(a) |>
        dplyr::select(id = a, z)
    expect_identical(dplyr::group_vars(grouped), "id")
    expect_equal(
        dplyr::collect(grouped),
        input |> dplyr::group_by(a) |> dplyr::select(id = a, z)
    )
})

test_that("identifier quoting and translation identity are conservative", {
    quote_identifier <- getFromNamespace("ibex_quote_identifier", "ibex")
    expect_identical(quote_identifier("a`b\\c"), "`a\\`b\\\\c`")
    expect_error(quote_identifier("a${b}"), class = "ibex_unsupported")

    input <- tibble::tibble(x = 1:3)
    source <- ibex_tbl(input, fallback = "error")
    expect_s3_class(dplyr::summarise(source, avg = base::mean(x)), "ibex_tbl")

    mean <- function(...) 123
    expect_error(
        dplyr::summarise(source, avg = mean(x)),
        class = "ibex_translation_error"
    )
})

test_that("group metadata, grouped head, and compute are retained", {
    input <- tibble::tibble(g = c("a", "a", "b"), x = c(3L, 1L, 2L))
    query <- ibex_tbl(input, fallback = "error") |>
        dplyr::group_by(g) |>
        dplyr::arrange(x, .by_group = TRUE) |>
        dplyr::slice_head(n = 1L)

    expect_identical(dplyr::group_vars(query), "g")
    expect_equal(dplyr::collect(query), input |> dplyr::group_by(g) |> dplyr::arrange(x, .by_group = TRUE) |> dplyr::slice_head(n = 1L))

    materialized <- dplyr::compute(query)
    expect_s3_class(materialized, "ibex_tbl")
    expect_length(materialized$steps, 0L)
    expect_equal(dplyr::collect(materialized), dplyr::collect(query))
})

test_that("fallback is visible, one-way, and policy controlled", {
    input <- tibble::tibble(id = 1:3, x = c("a", "b", "c"))
    cutoff <- 1L
    warn_source <- ibex_tbl(input, fallback = "warn") |>
        dplyr::filter(id > .env$cutoff)
    expect_warning(
        local <- dplyr::mutate(warn_source, upper = casefold(x, upper = TRUE)),
        class = "ibex_fallback_warning"
    )
    expect_s3_class(local, "tbl_df")
    expect_false(inherits(local, "ibex_tbl"))
    expect_equal(local$upper, c("B", "C"))

    error_source <- ibex_tbl(input, fallback = "error")
    expect_error(
        dplyr::mutate(error_source, upper = casefold(x, upper = TRUE)),
        class = "ibex_translation_error"
    )
})

test_that("median and sd propagate NA per group like R", {
    input <- tibble::tibble(
        g = c("a", "a", "b", "b", "c", "c", "c"),
        x = c(1, NA, 3, 5, 2, NaN, 4)
    )
    query <- function(data) {
        data |>
            dplyr::group_by(g) |>
            dplyr::summarise(m = median(x), s = sd(x), .groups = "drop")
    }
    expect_equal(
        dplyr::collect(query(ibex_tbl(input, fallback = "error"))),
        query(input)
    )
})

test_that("cor is missing when either column has a missing value, like R", {
    input <- tibble::tibble(
        g = c("a", "a", "a", "b", "b", "b", "c", "c", "c"),
        x = c(1, 2, 4, 3, NA, 5, 2, 6, 4),
        y = c(4, 3, 1, 2, 7, 5, 1, NaN, 3),
        i = c(3L, 1L, 2L, NA, 5L, 4L, 7L, 9L, 8L)
    )
    for (run in list(
        function(data) dplyr::summarise(data, xy = cor(x, y), xi = cor(x, i), ii = cor(i, i)),
        function(data) dplyr::summarise(data, xy = cor(x, y), yx = cor(y, x), xi = cor(x, i),
                                        sum = cor(x + 1, i), .by = g)
    )) {
        expected <- run(input)
        expect_true(anyNA(expected))
        expect_equal(dplyr::collect(run(ibex_tbl(input, fallback = "error"))), expected)
    }
    complete <- tibble::tibble(x = c(1L, 2L, 4L), y = c(4L, 3L, 1L))
    expect_equal(dplyr::collect(dplyr::summarise(ibex_tbl(complete, fallback = "error"), k = cor(x, y))),
                 dplyr::summarise(complete, k = cor(x, y)))
})

test_that("timestamps move by seconds like R", {
    input <- tibble::tibble(
        g = c(1, 1, 2), n = c(1L, -90L, NA), x = c(1.5, 2, NA), flag = c(TRUE, FALSE, NA),
        p = as.POSIXct(c("2024-01-01 00:00:00", "1969-12-31 23:59:59", NA), tz = "UTC"),
        s = as.POSIXct("2024-01-01", tz = "UTC") + c(3, 2, 1)
    )
    minute <- 60
    minutes <- 5L
    start <- as.POSIXct("2023-12-31 23:59:00", tz = "UTC")
    native <- list(
        function(data) dplyr::mutate(data, a = p + 60, b = 60 + p, c = p - minute, d = p + 90L),
        function(data) dplyr::mutate(data, a = p + 5 * 60, b = p - 2 * minute, c = p + -60),
        function(data) dplyr::mutate(data, a = p + 1.5, b = p - 0.25, c = p - -1.5, d = p + minutes * 60L),
        function(data) dplyr::mutate(data, a = p + n, b = p - n, c = p + n * 60L, d = p + flag),
        function(data) dplyr::mutate(data, a = p + 1e9, b = p + 0),
        function(data) dplyr::mutate(data, a = max(s) + 60),
        function(data) dplyr::summarise(data, a = max(s) + 60),
        function(data) dplyr::filter(data, p > start + 30),
        function(data) dplyr::filter(data, p + 60 > start)
    )
    for (run in native) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), run(input))
    }
    for (run in list(
        function(data) dplyr::mutate(data, a = p + x),
        function(data) dplyr::mutate(data, a = p + 1e10),
        function(data) dplyr::mutate(data, a = p - p),
        function(data) dplyr::filter(data, p - start > 60)
    )) {
        expect_error(run(ibex_tbl(input, fallback = "error")), class = "ibex_translation_error")
        expect_equal(dplyr::collect(run(ibex_tbl(input, fallback = "collect"))), run(input))
    }
    expect_error(dplyr::mutate(ibex_tbl(input, fallback = "error"), a = 60 - p),
                 class = "ibex_translation_error")
})

test_that("%% takes the sign of its divisor like R", {
    input <- expand.grid(
        KEEP.OUT.ATTRS = FALSE,
        a = c(-7.5, -7, 0, 0.3, 5.5, 7, Inf, -Inf, NA, NaN),
        b = c(-3, -0.1, 0, 0.1, 2.5, 3, Inf, -Inf, NA)
    )
    # `NA %% 0` is NaN in R and NA here.
    input <- input[!(is.na(input$a) & input$b %in% 0), ]
    input$i <- rep_len(c(-7L, 7L, 0L, NA, 5L), nrow(input))
    input$j <- rep_len(c(3L, -3L, 0L), nrow(input))
    input$flag <- rep_len(c(TRUE, FALSE), nrow(input))
    input <- tibble::as_tibble(input)
    two <- 2L
    runs <- list(
        function(data) dplyr::mutate(data, x = a %% b),
        function(data) dplyr::mutate(data, x = i %% j, y = i %% 3, z = a %% j, w = flag %% two),
        function(data) dplyr::mutate(data, x = -7 %% i),
        function(data) dplyr::filter(data, i %% two == 1L),
        function(data) dplyr::summarise(data, x = sum(j %% two), y = sum(j) %% 4L, z = sum(j) %% 4),
        function(data) dplyr::filter(data, dplyr::row_number(a) %% 2 == 1)
    )
    for (run in runs) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), run(input))
    }
})

test_that("%/% rounds toward minus infinity like R", {
    input <- expand.grid(
        KEEP.OUT.ATTRS = FALSE,
        a = c(-7.5, -7, 0, 0.3, 1, 5.5, 7, 1e17, 1e300, Inf, -Inf, NA, NaN),
        b = c(-3, -0.1, 0, 0.1, 0.2, 2.5, 3, Inf, -Inf, NA)
    )
    # `NaN %/% NA` is NaN in R and NA here.
    input <- input[!(is.nan(input$a) & is.na(input$b)), ]
    input$i <- rep_len(c(-7L, 7L, 0L, NA, 5L), nrow(input))
    input$j <- rep_len(c(3L, -3L, 0L), nrow(input))
    input$k <- rep_len(c(-7L, 7L, 0L, 5L), nrow(input))
    input$flag <- rep_len(c(TRUE, FALSE), nrow(input))
    input <- tibble::as_tibble(input)
    two <- 2L
    runs <- list(
        function(data) dplyr::mutate(data, x = a %/% b),
        function(data) dplyr::mutate(data, x = i %/% j, y = i %/% 3, z = a %/% j, w = flag %/% two),
        function(data) dplyr::mutate(data, x = k %/% 30, y = k %/% -3, z = k %/% 2.5, w = k %/% 0, v = k %/% 0L),
        function(data) dplyr::mutate(data, x = -7 %/% i, y = i %/% NA, z = k %/% 1e10),
        function(data) dplyr::filter(data, i %/% two == 3L),
        function(data) dplyr::summarise(data, x = sum(k %/% 2), y = sum(k) %/% 4L, z = sum(k) %/% 4),
        function(data) dplyr::arrange(dplyr::count(data, bucket = k %/% 5L), bucket)
    )
    for (run in runs) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), run(input))
    }
})

test_that("arithmetic on constants is done once, in R", {
    input <- tibble::tibble(i = c(-3L, 0L, 5L, NA), z = c(-2.5, NaN, 0.4, NA))
    source <- ibex_tbl(input, fallback = "error")
    k <- 3L
    runs <- list(
        function(t) dplyr::mutate(t, a = dplyr::if_else(z < -2, -1, 1 / 4), b = i > -k, c = z * (60 * 5)^2),
        function(t) dplyr::mutate(t, a = i + -NA_integer_, b = i %/% -(k - 1L), c = -(-k) %% 2L + i),
        function(t) dplyr::filter(t, z > -1 / 3),
        # Neither has a number to put in its place.
        function(t) dplyr::mutate(t, a = z + 0 / 0),
        function(t) dplyr::mutate(t, a = -TRUE + i)
    )
    for (run in runs) {
        expect_equal(dplyr::collect(run(source)), run(input))
    }
    plan <- capture.output(dplyr::show_query(runs[[1L]](source)))
    expect_false(any(grepl("(-^", plan, fixed = TRUE)))
    expect_false(any(grepl("is_nan(^", plan, fixed = TRUE)))
})

test_that("a column is read as such when a variable has its name", {
    input <- tibble::tibble(x = c(1, NA, 3), p = as.POSIXct("2024-01-01", tz = "UTC") + 0:2, n = 1:3)
    x <- 5
    n <- 100
    runs <- list(
        function(t) dplyr::summarise(t, s = sum(dplyr::coalesce(x, 0)), m = max(dplyr::coalesce(x / 2, 0))),
        function(t) dplyr::mutate(t, a = dplyr::coalesce(x, 0) - mean(dplyr::coalesce(x, 0))),
        function(t) dplyr::summarise(t, last = max(p + n))
    )
    for (run in runs) {
        expect_equal(dplyr::collect(run(ibex_tbl(input, fallback = "error"))), run(input))
    }
})

test_that("cumsum() runs over a table or its groups like R", {
    input <- tibble::tibble(
        g = c("a", "b", "a", "b", "a", "c", "b", "a"),
        i = 1:8, n = c(1L, NA, 3L, 4L, NA, 6L, 7L, 8L),
        x = c(0.5, 1.5, -2, 4, 8, 16, 32, 64), y = c(1, 2, NA, 4, NaN, 6, 7, 8),
        z = c(1, NaN, 3, 4, 5, 6, 7, 8), up = c(TRUE, FALSE, TRUE, TRUE, FALSE, TRUE, FALSE, TRUE),
        maybe = c(TRUE, TRUE, NA, TRUE, FALSE, TRUE, NA, TRUE),
        d = as.Date("2024-01-01") + 0:7
    )
    runs <- list(
        function(data, ...) dplyr::mutate(data, a = cumsum(i), b = cumsum(x), c = cumsum(up), ...),
        function(data, ...) dplyr::mutate(data, a = cumsum(n), b = cumsum(y), c = cumsum(maybe), e = cumsum(z), ...),
        function(data, ...) dplyr::mutate(data, vwap = cumsum(x * i) / cumsum(i), a = cumsum(x = x) + 1, ...),
        function(data, ...) dplyr::mutate(data, a = cumsum(x / sum(x)), b = cumsum(x) / sum(x),
                                          c = cumsum(x - mean(x)), ...),
        function(data, ...) dplyr::mutate(data, run = cumsum(up != dplyr::lag(up, default = FALSE)), ...),
        function(data, ...) dplyr::mutate(data, a = dplyr::lag(x), b = cumsum(a), e = cumsum(dplyr::lead(i)),
                                          f = cumsum(cumsum(i)), ...),
        function(data, ...) dplyr::mutate(data, one = 1L, row = cumsum(one), ...),
        function(data, ...) dplyr::mutate(data, a = cumsum(dplyr::if_else(is.na(n), 0L, n)), ...),
        function(data, ...) dplyr::mutate(data, dplyr::across(c(i, x), cumsum), ...),
        function(data, ...) dplyr::filter(dplyr::mutate(data, a = cumsum(i), ...), a > 5),
        # The sum of complete data is complete, so mean() needs no `na.rm`.
        function(data, ...) dplyr::summarise(dplyr::mutate(data, a = cumsum(x * i) / cumsum(i), ...), a = mean(a))
    )
    for (run in runs) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), run(input))
        expect_equal(dplyr::collect(run(ibex_tbl(input, fallback = "error"), .by = g)), run(input, .by = g))
    }
    empty <- input[0, ]
    expect_equal(dplyr::collect(runs[[2]](ibex_tbl(empty, fallback = "error"))), runs[[2]](empty))

    refused <- list(
        function(data) dplyr::mutate(data, a = cumsum(dplyr::n())),
        function(data) dplyr::mutate(data, a = cumsum(sum(i))),
        function(data) dplyr::mutate(data, a = cumsum(2)),
        function(data) dplyr::summarise(data, a = cumsum(sum(x)))
    )
    for (run in refused) {
        expect_error(run(ibex_tbl(input, fallback = "error")), class = "ibex_translation_error")
        expect_equal(dplyr::collect(run(ibex_tbl(input, fallback = "collect"))), run(input))
    }
    for (bad in c("d", "g")) {
        expect_error(dplyr::mutate(ibex_tbl(input, fallback = "error"), a = cumsum(.data[[bad]])),
                     class = "ibex_translation_error")
    }
    cumsum <- function(x) x
    masked <- dplyr::collect(dplyr::mutate(ibex_tbl(input, fallback = "error"), a = cumsum(x)))
    expect_equal(masked$a, input$x)
})

test_that("dates and logical values take part in arithmetic like R", {
    input <- tibble::tibble(
        g = c(1, 1, 2), n = c(1L, -2L, NA), x = c(1.5, 2, NA), flag = c(TRUE, FALSE, NA),
        a = as.Date("2024-01-30") + c(0L, 3L, 30L),
        b = as.Date(c("2024-02-02", NA, "2024-03-31")),
        p = as.POSIXct("2024-01-01", tz = "UTC") + 0:2
    )
    week <- 7
    start <- as.Date("2024-01-31")
    native <- list(
        function(data) dplyr::mutate(data, due = a + 7 * 2),
        function(data) dplyr::mutate(data, due = a + 30, later = 1L + a, before = a - week),
        function(data) dplyr::mutate(data, due = a + n, moved = a + flag),
        function(data) dplyr::summarise(data, after = max(a) + 1),
        function(data) dplyr::filter(data, b - a > 3),
        function(data) dplyr::filter(data, 2.5 < (b - a)),
        function(data) dplyr::filter(data, a >= start + 1),
        function(data) dplyr::mutate(data, late = b - a > n),
        function(data) dplyr::mutate(data, k = flag + 1, l = x * flag, m = flag / 2, o = -flag,
                                     q = flag + flag)
    )
    for (run in native) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), run(input))
    }
    local <- list(
        function(data) dplyr::mutate(data, wait = b - a),
        function(data) dplyr::mutate(data, due = a + 1.5),
        function(data) dplyr::mutate(data, due = a + x),
        function(data) dplyr::mutate(data, wait = p - p),
        function(data) dplyr::filter(data, (b - a) + 1 > 3),
        function(data) dplyr::summarise(data, wait = max(a) - min(a))
    )
    for (run in local) {
        expect_error(run(ibex_tbl(input, fallback = "error")), class = "ibex_translation_error")
        expect_equal(dplyr::collect(run(ibex_tbl(input, fallback = "collect"))), run(input))
    }
    expect_error(dplyr::mutate(ibex_tbl(input, fallback = "error"), k = a * 2),
                 class = "ibex_translation_error")
})

test_that("distinct reads its arguments as expressions, not selections", {
    input <- tibble::tibble(g = c(1, 1, 2, 1), h = c("a", "b", "a", "a"), y = c(1, 3, 5, 1))
    native <- list(
        function(data) dplyr::distinct(data, y, g),
        function(data) dplyr::distinct(data, g, g),
        function(data) dplyr::distinct(data, .data$y, .data[["g"]]),
        function(data) dplyr::distinct(data, g = g),
        function(data) dplyr::distinct(data, y, g, h, .keep_all = TRUE),
        function(data) dplyr::distinct(dplyr::group_by(data, g), y),
        function(data) dplyr::distinct(dplyr::group_by(data, h, g), y, g),
        function(data) dplyr::distinct(dplyr::group_by(data, g)),
        function(data) dplyr::distinct(data, big = y > 2),
        function(data) dplyr::distinct(data, g, y > 2),
        function(data) dplyr::distinct(data, -g),
        function(data) dplyr::distinct(data, "g"),
        function(data) dplyr::distinct(data, w = g),
        function(data) dplyr::distinct(dplyr::group_by(data, g), big = y > 2)
    )
    for (run in native) {
        lazy <- run(ibex_tbl(input, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        expect_equal(dplyr::collect(lazy), run(input))
    }
    # A mistake in the call raises dplyr's own error, with nothing collected.
    expect_error(dplyr::distinct(ibex_tbl(input, fallback = "warn"), missing_column),
                 "Must use existing variables")
})

test_that("joins on a unique bound right side order by the left row number alone", {
    left <- tibble::tibble(id = c(3L, 1L, 2L, 1L, 9L), v = c(30, 10, 20, 11, 90))
    unique_right <- tibble::tibble(id = c(1L, 2L, 3L), w = c(5, 6, 7))
    repeated_right <- tibble::tibble(id = c(1L, 1L, 2L), w = c(5, 6, 7))
    lt <- ibex_tbl(left, fallback = "error")
    row_numbers <- function(query) {
        rendered <- paste(capture.output(dplyr::show_query(query)), collapse = "\n")
        lengths(regmatches(rendered, gregexpr("= cumsum(1)", rendered, fixed = TRUE)))
    }
    supports_relationship <- "relationship" %in% names(formals(utils::getS3method(
        "left_join", "data.frame", envir = asNamespace("dplyr")
    )))
    relationships <- if (supports_relationship) list("many-to-many", NULL) else list(NULL)
    for (join in list(dplyr::inner_join, dplyr::left_join)) {
        for (relationship in relationships) {
            if (is.null(relationship) && !identical(join, dplyr::left_join)) next
            run <- function(right) {
                rhs <- ibex_tbl(right, fallback = "error")
                if (is.null(relationship)) join(lt, rhs, by = "id")
                else join(lt, rhs, by = "id", relationship = relationship)
            }
            unique_query <- run(unique_right)
            if (!is.null(relationship)) expect_identical(row_numbers(unique_query), 1L)
            expect_equal(dplyr::collect(unique_query),
                         if (is.null(relationship)) join(left, unique_right, by = "id")
                         else join(left, unique_right, by = "id", relationship = relationship))
            if (!is.null(relationship)) {
                repeated <- run(repeated_right)
                expect_identical(row_numbers(repeated), 2L)
                expect_equal(dplyr::collect(repeated),
                             join(left, repeated_right, by = "id", relationship = relationship))
            }
        }
    }
    # Under na_matches = "never" a null key never matches, so only the complete
    # tuples must be distinct; by default two NAs match each other and repeat.
    if (supports_relationship) {
        nulls <- tibble::tibble(id = c(1L, NA, NA), w = c(5, 6, 7))
        expect_identical(row_numbers(dplyr::inner_join(
            lt, ibex_tbl(nulls, fallback = "error"), by = "id", na_matches = "never",
            relationship = "many-to-many")), 1L)
        expect_identical(row_numbers(dplyr::inner_join(
            lt, ibex_tbl(nulls, fallback = "error"), by = "id", relationship = "many-to-many")), 2L)
    }
})

test_that("a missing value makes an aggregate missing without na.rm", {
    input <- tibble::tibble(g = c("a", "a"), x = c(1, NA_real_))

    native <- ibex_tbl(input, fallback = "error") |>
        dplyr::group_by(g) |>
        dplyr::summarise(total = sum(x, na.rm = TRUE), .groups = "drop")
    expect_equal(dplyr::collect(native), input |> dplyr::group_by(g) |> dplyr::summarise(total = sum(x, na.rm = TRUE), .groups = "drop"))

    ts <- as.POSIXct("2024-01-01", tz = "Asia/Tokyo")
    input <- tibble::tibble(
        g = c("a", "a", "b", "b", "c", "c", "d"),
        i = c(1L, NA, 3L, 4L, NA, NA, 7L), x = c(1, 2, NA, 4, NA, NA, 0.5), y = c(1, NaN, 3, 4, NA, 6, 7),
        b = c(TRUE, FALSE, NA, TRUE, NA, NA, FALSE), s = c("q", NA, "p", "r", NA, NA, "z"),
        d = as.Date("2024-01-01") + i, t = ts + i
    )
    runs <- list(
        function(t, ...) dplyr::summarise(t, dplyr::across(c(i, x, y, b), list(sum = sum, mean = mean)), ...),
        function(t, ...) dplyr::summarise(t, dplyr::across(c(i, x, y, b, s, d, t), list(min = min, max = max)), ...),
        function(t, ...) dplyr::summarise(t, a = sum(i * 2) / dplyr::n(), b = max(x) - min(x), c = mean(i > 3), ...),
        function(t, ...) dplyr::mutate(t, a = i - mean(i), b = x / sum(x), c = max(d), e = d == max(d), ...),
        function(t, ...) dplyr::mutate(t, a = max(i) == 7L, b = min(t) < max(t), ...),
        function(t, ...) dplyr::filter(t, x >= mean(x), ...),
        function(t, ...) dplyr::filter(t, i == max(i), ...),
        # A NaN makes the comparison, and so the sum, missing.
        function(t, ...) dplyr::summarise(dplyr::mutate(t, a = dplyr::if_else(y > 2, 1L, 0L)), a = sum(a), ...)
    )
    for (data in list(input, input[c(3, 5, 6), ], input[c(4, 7), ])) {
        for (run in runs) {
            lazy <- ibex_tbl(data, fallback = "error")
            expect_equal(dplyr::collect(run(lazy)), run(data))
            expect_equal(dplyr::collect(run(lazy, .by = g)), run(data, .by = g))
        }
    }
    # Of no rows, R's extremum of dates is infinite.
    empty <- dplyr::filter(input, g == "none")
    late <- as.Date("2030-01-01")
    for (run in list(
        function(t) dplyr::summarise(t, dplyr::across(c(i, x, b), list(sum = sum, mean = mean, max = max))),
        function(t) dplyr::summarise(t, a = max(d) < late, b = min(d) < late, c = max(d) == max(d))
    )) {
        lazy <- dplyr::filter(ibex_tbl(input, fallback = "error"), g == "none")
        expect_equal(dplyr::collect(run(lazy)), suppressWarnings(run(empty)))
    }
    # An endpoint keeps its position.
    ends <- function(t) dplyr::summarise(t, a = dplyr::first(x), b = dplyr::last(x))
    expect_equal(dplyr::collect(ends(ibex_tbl(input, fallback = "error"))), ends(input))
})

test_that("as.Date translates to the native Date cast and buckets on UTC", {
    # `as.Date.POSIXct` defaults to `tz = "UTC"`, and Ibex's `Date()` cast cuts
    # on UTC too, so the two agree without either being told about a zone.
    input <- tibble::tibble(
        ts = as.POSIXct(
            c("2024-01-15 00:00:00", "2024-01-15 23:59:59", "2024-01-16 00:00:00"),
            tz = "UTC"
        ),
        v = c(1, 2, 4)
    )
    source <- ibex_tbl(input, fallback = "error")

    day <- dplyr::mutate(source, day = as.Date(ts))
    expect_s3_class(day, "ibex_tbl")
    expect_match(
        paste(capture.output(dplyr::show_query(day)), collapse = "\n"),
        "Date(`ts`)",
        fixed = TRUE
    )
    collected <- dplyr::collect(day)
    expect_s3_class(collected$day, "Date")
    expect_equal(collected$day, as.Date(input$ts))

    # And it groups: the first two rows share a day, the third does not.
    grouped <- dplyr::summarise(day, n = dplyr::n(), total = sum(v, na.rm = TRUE), .by = day)
    expect_equal(
        as.data.frame(dplyr::arrange(dplyr::collect(grouped), day)),
        as.data.frame(
            input |>
                dplyr::mutate(day = as.Date(ts)) |>
                dplyr::summarise(n = dplyr::n(), total = sum(v), .by = day) |>
                dplyr::arrange(day)
        )
    )
})

test_that("as.Date takes a time zone and declines numbers", {
    input <- tibble::tibble(
        ts = as.POSIXct("2024-01-15 23:00:00", tz = "UTC"),
        number = 19737
    )
    source <- ibex_tbl(input, fallback = "error")

    # Another `tz` cuts days there.
    local <- dplyr::collect(dplyr::mutate(source, day = as.Date(ts, tz = "Asia/Tokyo")))
    expect_identical(local$day, as.Date("2024-01-16"))
    expect_error(
        dplyr::mutate(source, day = as.Date(number)),
        class = "ibex_translation_error"
    )
})

test_that("reset_session invalidates dependent lazy tables", {
    # An explicit session, so resetting it cannot disturb the shared default.
    query <- ibex_tbl(tibble::tibble(x = 1:3), session = create_session())
    reset_session(query$session)
    expect_error(dplyr::collect(query), class = "ibex_invalid_session")
})

test_that("branches do not mutate one another", {
    source <- ibex_tbl(tibble::tibble(x = 1:3), fallback = "error")
    plus_one <- dplyr::mutate(source, y = x + 1L)
    plus_two <- dplyr::mutate(source, y = x + 2L)

    expect_identical(names(source), "x")
    expect_equal(dplyr::collect(plus_one)$y, 2:4)
    expect_equal(dplyr::collect(plus_two)$y, 3:5)
})

test_that("count and weighted count lower through native primitives", {
    input <- tibble::tibble(g = c("a", "a", "b"), w = c(1, 2, 3))
    source <- ibex_tbl(input, fallback = "error")

    expect_equal(dplyr::collect(dplyr::count(source, g)), dplyr::count(input, g))
    expect_equal(
        dplyr::collect(dplyr::count(source, g, wt = w, sort = TRUE)),
        dplyr::count(input, g, wt = w, sort = TRUE)
    )
    expect_equal(dplyr::pull(source, w), input$w)
})

test_that("join fallback applies the current verb once and stays local", {
    left <- tibble::tibble(id = c(1L, 2L), x = c("a", "b"))
    right <- tibble::tibble(id = 2L, y = "hit")
    source <- ibex_tbl(left, fallback = "collect")

    # Any unsupported option would do -- what is under test is the fallback,
    # not the gate.
    result <- dplyr::left_join(source, right, by = "id", multiple = "any")
    expect_false(inherits(result, "ibex_tbl"))
    expect_equal(result, dplyr::left_join(left, right, by = "id", multiple = "any"))
})

# Nullability comes from Ibex's own schema inference rather than a rule written
# out again per verb. These tests assert the proofs the adapter could not make
# for itself, and one that it must still not make.
test_that("column nullability is inferred by Ibex for the whole plan", {
    input <- tibble::tibble(g = c("a", "a", "b"), x = c(1, NA_real_, 3))
    query <- ibex_tbl(input, fallback = "error")

    # The base table is ground truth: a materialized column with no validity
    # bitmap holds no nulls.
    expect_identical(query$schema$nullable, c(FALSE, TRUE))

    # A filter proves the columns its predicate had to read, including the
    # null check inside the translated `!is.na(x)` predicate.
    expect_identical(dplyr::filter(query, !is.na(x))$schema$nullable, c(FALSE, FALSE))
    expect_identical(dplyr::filter(query, x > 0)$schema$nullable, c(FALSE, FALSE))

    # A disjunction proves neither branch, so the proof must not appear.
    expect_identical(dplyr::filter(query, x > 0 | g == "a")$schema$nullable, c(FALSE, TRUE))
})

test_that("a proved column lifts the na_rm requirement on a default", {
    # The gate of first() and last() with a default reads nullability, so a better
    # proof is the difference between running natively and falling back to dplyr.
    input <- tibble::tibble(x = c(NA_real_, 1, 3))
    first <- function(t) dplyr::summarise(t, m = dplyr::first(x, default = 0))
    lazy <- ibex_tbl(input, fallback = "error")
    expect_error(first(lazy), class = "ibex_translation_error")
    present <- function(t) first(dplyr::filter(t, !is.na(x)))
    expect_equal(dplyr::collect(present(lazy)), present(input))
})

test_that("join nullability follows Ibex's rules, not the adapter's", {
    session <- create_session()
    left <- tibble::tibble(id = c(1L, NA_integer_, 2L), lv = c(1, 2, 3))
    right <- tibble::tibble(id = c(2L, 3L), rv = c(10, 20))
    lt <- ibex_tbl(left, session = session, fallback = "error")
    rt <- ibex_tbl(right, session = session, fallback = "error")
    expect_true(lt$schema$nullable[[match("id", lt$schema$names)]])

    # An inner join proves its key null-free even though neither input did: a
    # null key matches nothing, so no row carrying one survives. The adapter
    # had no way to say this.
    inner <- dplyr::inner_join(lt, rt, by = "id", na_matches = "never")
    expect_identical(inner$schema$names, c("id", "lv", "rv"))
    expect_identical(inner$schema$nullable, c(FALSE, FALSE, FALSE))

    # A left join nulls the right side for unmatched rows, and leaves the key
    # alone -- the folded key column takes the left value, which was nullable.
    outer <- dplyr::left_join(lt, rt, by = "id", na_matches = "never")
    expect_identical(outer$schema$names, c("id", "lv", "rv"))
    expect_identical(outer$schema$nullable, c(TRUE, FALSE, TRUE))
})

test_that("separately wrapped tables share a session and join natively", {
    # Every other join test threads one explicit session through both sides,
    # which is not how a user writes it. Two bare `ibex_tbl()` calls used to
    # land in two sessions and silently collect into local dplyr.
    left <- tibble::tibble(id = c(1L, 2L, 3L), lv = c(1, 2, 3))
    right <- tibble::tibble(id = c(2L, 3L), rv = c(10, 20))
    lt <- ibex_tbl(left, fallback = "error")
    rt <- ibex_tbl(right, fallback = "error")

    expect_identical(lt$session, rt$session)
    joined <- dplyr::inner_join(lt, rt, by = "id")
    expect_s3_class(joined, "ibex_tbl")
    expect_equal(
        as.data.frame(dplyr::collect(joined)),
        as.data.frame(dplyr::inner_join(left, right, by = "id"))
    )
})

test_that("an explicit session still overrides the shared default", {
    session <- create_session()
    isolated <- ibex_tbl(tibble::tibble(x = 1:3), session = session)
    expect_identical(isolated$session, session)
    expect_false(identical(isolated$session, ibex_default_session()))
})

test_that("dplyr's default NA matching runs natively across every kind", {
    # `na_matches = "na"` is dplyr's default, so this is the form nearly every
    # join is written in. It maps to Ibex's `nulls equal`.
    session <- create_session()
    left <- tibble::tibble(id = c("a", NA, "b"), lv = 1:3)
    right <- tibble::tibble(id = c("b", NA, "c"), rv = 4:6)
    lt <- ibex_tbl(left, session = session, fallback = "error")

    sorted <- function(data) {
        data <- as.data.frame(dplyr::collect(data))
        data[do.call(order, c(unname(as.list(data)), list(na.last = TRUE))), , drop = FALSE]
    }

    for (verb in c("inner_join", "left_join", "right_join", "full_join")) {
        join <- getExportedValue("dplyr", verb)
        for (na_matches in c("na", "never")) {
            actual <- join(lt, right, by = "id", na_matches = na_matches)
            expect_s3_class(actual, "ibex_tbl")
            expect_equal(
                sorted(actual),
                sorted(join(left, right, by = "id", na_matches = na_matches)),
                ignore_attr = TRUE,
                info = paste(verb, na_matches)
            )
        }
    }

    # The clause is only emitted when it says something: `never` is Ibex's
    # default, so it would be noise in the plan.
    rendered <- function(query) {
        paste(capture.output(dplyr::show_query(query)), collapse = "\n")
    }
    expect_match(rendered(dplyr::inner_join(lt, right, by = "id")), "nulls equal", fixed = TRUE)
    expect_false(grepl(
        "nulls", rendered(dplyr::inner_join(lt, right, by = "id", na_matches = "never")),
        fixed = TRUE
    ))

    # And a matching null key is a key that can be null, so the proof an inner
    # join otherwise carries is withdrawn -- by the core, on reading the clause.
    expect_identical(
        dplyr::inner_join(lt, right, by = "id")$schema$nullable[[1]], TRUE
    )
    expect_identical(
        dplyr::inner_join(lt, right, by = "id", na_matches = "never")$schema$nullable[[1]], FALSE
    )
})

test_that("a decimal key joins as in dplyr, NaN with NaN and NA with NA", {
    left <- tibble::tibble(id = c(1, NA, 2, NaN, 2, 0), lv = 1:6)
    right <- tibble::tibble(id = c(2, NaN, NA, 3, 0), rv = 4:8)
    sorted <- function(data) {
        data <- as.data.frame(dplyr::collect(data))
        data[order(data$id, is.nan(data$id), data[[2L]], data[[ncol(data)]]), , drop = FALSE] |> `rownames<-`(NULL)
    }
    whole <- tibble::tibble(id = c(2L, NA, 7L), rv = 1:3)
    for (verb in c("inner_join", "left_join", "right_join", "full_join", "semi_join", "anti_join")) {
        join <- getExportedValue("dplyr", verb)
        for (match in c("na", "never")) {
            for (y in list(right, right[c(1, 4), ], whole)) {
                for (x in list(left, left[c(1, 3), ], dplyr::mutate(left, id = as.integer(replace(id, is.nan(id), 9))))) {
                    want <- join(x, y, by = "id", na_matches = match)
                    # A table in the session, and one that R holds.
                    for (other in list(y, ibex_tbl(y, fallback = "error"))) {
                        got <- join(ibex_tbl(x, fallback = "error"), other, by = "id", na_matches = match)
                        expect_identical(names(got), names(want))
                        expect_equal(sorted(got), sorted(want), info = paste(verb, match))
                    }
                }
            }
        }
        renamed <- join(ibex_tbl(left, fallback = "error"), dplyr::rename(right, key = id), by = c(id = "key"))
        expect_equal(sorted(renamed), sorted(join(left, dplyr::rename(right, key = id), by = c(id = "key"))))
        by <- join(ibex_tbl(left, fallback = "error"), right, by = dplyr::join_by(id))
        expect_equal(sorted(by), sorted(join(left, right, by = dplyr::join_by(id))))
    }
    # Keys that a verb computes may hold NaN as well.
    query <- function(t) dplyr::arrange(dplyr::inner_join(dplyr::mutate(t, id = id / id), right, by = "id"), lv)
    expect_equal(dplyr::collect(query(ibex_tbl(left, fallback = "error"))), query(left))
    # Whole numbers compare with decimal bounds.
    skip_if(utils::packageVersion("dplyr") < "1.1.4")
    bounds <- tibble::tibble(low = c(0.5, 2), high = c(2, 5.5))
    query <- function(t) dplyr::inner_join(t, bounds, by = dplyr::join_by(lv >= low, lv <= high))
    expect_equal(dplyr::collect(query(ibex_tbl(left, fallback = "error"))), query(left))
})

test_that("right and full joins run natively and agree with dplyr", {
    session <- create_session()
    # A duplicate left key, a left-only row and a right-only row, so each join
    # differs from the others in what it keeps.
    left <- tibble::tibble(id = c(1L, 2L, 2L, 4L), lv = c(10L, 20L, 21L, 40L))
    right <- tibble::tibble(id = c(2L, 3L), rv = c(200L, 300L))
    lt <- ibex_tbl(left, session = session, fallback = "error")

    # A join promises no row order, so compare as sets. dplyr's own order is
    # not the contract being tested here.
    sorted <- function(data) {
        data <- as.data.frame(dplyr::collect(data))
        data[do.call(order, c(unname(as.list(data)), list(na.last = TRUE))), , drop = FALSE]
    }

    for (verb in c("right_join", "full_join")) {
        join <- getExportedValue("dplyr", verb)
        actual <- join(lt, right, by = "id", na_matches = "never")
        expect_s3_class(actual, "ibex_tbl")
        expect_identical(actual$schema$names, c("id", "lv", "rv"))
        expect_equal(
            sorted(actual),
            sorted(join(left, right, by = "id", na_matches = "never")),
            ignore_attr = TRUE
        )
    }

    # The key stays proved through both, which is what unblocked these verbs:
    # an unmatched row's folded key comes from whichever side turned up, so it
    # needs a proof from each -- and both inputs have one.
    expect_identical(
        dplyr::right_join(lt, right, by = "id", na_matches = "never")$schema$nullable,
        c(FALSE, TRUE, FALSE)
    )
    expect_identical(
        dplyr::full_join(lt, right, by = "id", na_matches = "never")$schema$nullable,
        c(FALSE, TRUE, TRUE)
    )
})

test_that("a full join's key is only as proved as the two sides together", {
    # The mirror of the case above: one nullable input is enough to withdraw
    # the folded key's proof, because that side's rows reach the output.
    session <- create_session()
    left <- tibble::tibble(id = c(1L, NA_integer_), lv = c(1, 2))
    right <- tibble::tibble(id = 1L, rv = 10)
    lt <- ibex_tbl(left, session = session, fallback = "error")

    expect_identical(
        dplyr::full_join(lt, right, by = "id", na_matches = "never")$schema$nullable,
        c(TRUE, TRUE, TRUE)
    )
    # A right join drops the left-only rows, so the left's missing proof
    # cannot reach the key -- the right's proof carries every row.
    expect_identical(
        dplyr::right_join(lt, right, by = "id", na_matches = "never")$schema$nullable,
        c(FALSE, TRUE, FALSE)
    )
})

test_that("a mapped key joins columns whose names differ", {
    session <- create_session()
    left <- tibble::tibble(id = 1:3, v = c("a", "b", "c"))
    right <- tibble::tibble(rid = c(2L, 3L, 4L), w = c(20, 30, 40))
    lt <- ibex_tbl(left, session = session, fallback = "error")

    sorted <- function(data) {
        data <- as.data.frame(dplyr::collect(data))
        data[do.call(order, c(unname(as.list(data)), list(na.last = TRUE))), , drop = FALSE]
    }

    for (verb in c("inner_join", "left_join", "right_join", "full_join",
                   "semi_join", "anti_join")) {
        join <- getExportedValue("dplyr", verb)
        actual <- join(lt, right, by = c(id = "rid"))
        expect_s3_class(actual, "ibex_tbl")
        expect_equal(
            sorted(actual),
            sorted(join(left, right, by = c(id = "rid"))),
            ignore_attr = TRUE
        )
    }

    # One key column out, under the left name: Ibex keeps both halves of a
    # mapped pair, and dplyr keeps one.
    expect_identical(
        dplyr::inner_join(lt, right, by = c(id = "rid"))$schema$names,
        c("id", "v", "w")
    )
    query <- paste(
        capture.output(dplyr::show_query(dplyr::inner_join(lt, right, by = c(id = "rid")))),
        collapse = "\n"
    )
    expect_true(grepl("on { `id` = `rid` }", query, fixed = TRUE))

    # A bare name is Ibex's shorthand for a same-name pair, so a `by` mixing
    # both forms renders as a mix of both spellings.
    mixed_left <- tibble::tibble(g = c("p", "q"), id = 1:2, v = c(1, 2))
    mixed_right <- tibble::tibble(g = c("p", "q"), rid = 1:2, w = c(5, 6))
    mixed <- dplyr::inner_join(
        ibex_tbl(mixed_left, session = session, fallback = "error"),
        mixed_right, by = c("g", id = "rid")
    )
    expect_identical(mixed$schema$names, c("g", "id", "v", "w"))
    expect_true(grepl(
        "on { `g`, `id` = `rid` }",
        paste(capture.output(dplyr::show_query(mixed)), collapse = "\n"),
        fixed = TRUE
    ))
    expect_equal(
        sorted(mixed),
        sorted(dplyr::inner_join(mixed_left, mixed_right, by = c("g", id = "rid"))),
        ignore_attr = TRUE
    )
})

test_that("a mapped key merges to the right value where a row has no left side", {
    session <- create_session()
    left <- tibble::tibble(id = 1:3, v = c("a", "b", "c"))
    right <- tibble::tibble(rid = c(2L, 3L, 4L), w = c(20, 30, 40))
    lt <- ibex_tbl(left, session = session, fallback = "error")

    # The row that separates a correct translation from a plausible one. dplyr
    # reports `id = 4` for the right-only row; the left key is null there, so
    # simply dropping the right column would report NA. Ibex does this fold
    # itself for a same-name key and declines to for a mapped pair, which is
    # what leaves the coalesce to the backend.
    right_only <- dplyr::collect(dplyr::right_join(lt, right, by = c(id = "rid")))
    # Compared by value: an Int64 column comes back to R as a double, which is
    # the bridge's business and not this test's.
    expect_equal(right_only$id[is.na(right_only$v)], 4)
    expect_equal(
        right_only,
        dplyr::right_join(left, right, by = c(id = "rid")),
        ignore_attr = TRUE
    )

    plan_of <- function(query) {
        paste(capture.output(dplyr::show_query(query)), collapse = "\n")
    }
    expect_true(grepl(
        "`id` = coalesce(`id`, `rid`)",
        plan_of(dplyr::right_join(lt, right, by = c(id = "rid"))), fixed = TRUE
    ))
    # An inner or left join emits no row without a left side, so the left key
    # is already the answer and the coalesce would be dead weight.
    expect_false(grepl(
        "coalesce", plan_of(dplyr::left_join(lt, right, by = c(id = "rid"))), fixed = TRUE
    ))

    # The merge does not cost the key its proof: `coalesce` of a null-free
    # right key is null-free, and the core says so.
    expect_identical(
        dplyr::right_join(lt, right, by = c(id = "rid"))$schema$nullable,
        c(FALSE, TRUE, FALSE)
    )
})

test_that("a mapped key that the two would suffix differently falls back", {
    session <- create_session()
    # Ibex sees the right key `b` as an ordinary column colliding with the
    # left's `b`, and suffixes both. dplyr drops the right key outright and so
    # leaves the left `b` alone. Suffixing a column the caller never mentioned
    # is the wrong answer, not a different one.
    left <- tibble::tibble(a = 1:2, b = c("x", "y"))
    right <- tibble::tibble(b = 1:2, w = c(9, 8))
    expect_error(
        dplyr::inner_join(ibex_tbl(left, session = session, fallback = "error"),
                          right, by = c(a = "b")),
        class = "ibex_translation_error"
    )
    # The mirror: the left key's name occurs on the right as a non-key.
    expect_error(
        dplyr::inner_join(
            ibex_tbl(tibble::tibble(id = 1:2, v = c("x", "y")),
                     session = session, fallback = "error"),
            tibble::tibble(rid = 1:2, id = c(7L, 8L)), by = c(id = "rid")
        ),
        class = "ibex_translation_error"
    )
    # A filtering join emits no right column, so neither shape can arise and
    # the same `by` translates natively.
    semi <- dplyr::semi_join(ibex_tbl(left, session = session, fallback = "error"),
                             right, by = c(a = "b"))
    expect_s3_class(semi, "ibex_tbl")
    expect_equal(dplyr::collect(semi), dplyr::semi_join(left, right, by = c(a = "b")))

    # Two left keys naming one right column: dplyr rejects this outright, so
    # falling back is what reproduces its error rather than inventing one.
    expect_error(
        dplyr::inner_join(ibex_tbl(left, session = session, fallback = "error"),
                          right, by = c(a = "b", b = "b")),
        class = "ibex_translation_error"
    )
})

test_that("a cross join pairs every row with every row", {
    session <- create_session()
    left <- tibble::tibble(id = c(1L, 2L), v = c("x", "y"))
    right <- tibble::tibble(k = c("p", "q", "r"), w = c(10, 20, 30))
    lt <- ibex_tbl(left, session = session, fallback = "error")

    sorted <- function(data) {
        data <- as.data.frame(dplyr::collect(data))
        data[do.call(order, c(unname(as.list(data)), list(na.last = TRUE))), , drop = FALSE]
    }

    actual <- dplyr::cross_join(lt, right)
    expect_s3_class(actual, "ibex_tbl")
    expect_identical(nrow(dplyr::collect(actual)), nrow(left) * nrow(right))
    expect_equal(sorted(actual), sorted(dplyr::cross_join(left, right)), ignore_attr = TRUE)

    # Two clauses must be absent, and for opposite reasons: Ibex has no
    # spelling for an empty `on`, and it rejects a `nulls` clause outright on a
    # join with no equality keys rather than accepting an inert one.
    query <- paste(capture.output(dplyr::show_query(actual)), collapse = "\n")
    expect_false(grepl(" on ", query, fixed = TRUE))
    expect_false(grepl("nulls", query, fixed = TRUE))

    # An empty side makes an empty product, not an error.
    expect_identical(nrow(dplyr::collect(dplyr::cross_join(lt, right[0, ]))), 0L)
})

test_that("a cross join suffixes every shared name, having no key to fold", {
    session <- create_session()
    left <- tibble::tibble(id = 1:2, v = c("a", "b"))
    right <- tibble::tibble(id = 3:4, v = c("c", "d"))
    lt <- ibex_tbl(left, session = session, fallback = "error")

    # `id` would be a folded key in any other kind. Here it is an ordinary
    # collision on both counts, so all four columns survive under suffixes.
    expect_identical(
        dplyr::cross_join(lt, right)$schema$names,
        c("id.x", "v.x", "id.y", "v.y")
    )
    expect_identical(
        dplyr::cross_join(lt, right, suffix = c("_L", "_R"))$schema$names,
        c("id_L", "v_L", "id_R", "v_R")
    )
    expect_equal(
        as.data.frame(dplyr::collect(dplyr::cross_join(lt, right))),
        as.data.frame(dplyr::cross_join(left, right)),
        ignore_attr = TRUE
    )
    # Ibex would reject the join it produces, so refuse before submitting.
    expect_error(
        dplyr::cross_join(lt, right, suffix = c("", "")),
        class = "ibex_translation_error"
    )
})

test_that("the filtering joins keep left rows, and keep each of them once", {
    session <- create_session()
    # The right side repeats a key that the left also repeats. A filtering join
    # must not multiply rows the way an inner join on the same data would --
    # that is the whole difference between the two.
    left <- tibble::tibble(id = c("a", "b", NA, "c", "b"), lv = 1:5)
    right <- tibble::tibble(id = c("b", "b", NA, "e"), rv = 1:4)
    lt <- ibex_tbl(left, session = session, fallback = "error")

    sorted <- function(data) {
        data <- as.data.frame(dplyr::collect(data))
        data[do.call(order, c(unname(as.list(data)), list(na.last = TRUE))), , drop = FALSE]
    }

    for (verb in c("semi_join", "anti_join")) {
        join <- getExportedValue("dplyr", verb)
        for (na_matches in c("na", "never")) {
            actual <- join(lt, right, by = "id", na_matches = na_matches)
            expect_s3_class(actual, "ibex_tbl")
            # The left schema, unchanged: no right column, no suffix, no
            # reordering. This is what makes these the simplest kinds.
            expect_identical(actual$schema$names, c("id", "lv"))
            expect_equal(
                sorted(actual),
                sorted(join(left, right, by = "id", na_matches = na_matches)),
                ignore_attr = TRUE
            )
        }
    }

    # Named separately from the comparison above, because a semi join that
    # duplicated `b` would agree with dplyr on every column and disagree only
    # on how many rows carry them.
    expect_identical(nrow(dplyr::collect(dplyr::semi_join(lt, right, by = "id"))), 3L)
})

test_that("a filtering join's key proof follows the rows it keeps", {
    session <- create_session()
    left <- tibble::tibble(id = c("a", NA), lv = 1:2)
    right <- tibble::tibble(id = c("a", NA), rv = 1:2)
    lt <- ibex_tbl(left, session = session, fallback = "error")

    # A semi join keeps the rows that matched, and under `nulls never` a null
    # key matches nothing -- so every surviving key is present.
    expect_identical(
        dplyr::semi_join(lt, right, by = "id", na_matches = "never")$schema$nullable,
        c(FALSE, FALSE)
    )
    # The anti join is the exact mirror and gets the opposite answer from the
    # same rule: the rows it keeps are the ones that did not match, which is
    # precisely where a null key ends up.
    expect_identical(
        dplyr::anti_join(lt, right, by = "id", na_matches = "never")$schema$nullable,
        c(TRUE, FALSE)
    )
    # `nulls equal` lets a null match, so the semi join's proof goes away.
    expect_identical(
        dplyr::semi_join(lt, right, by = "id", na_matches = "na")$schema$nullable,
        c(TRUE, FALSE)
    )
})

test_that("a filtering join keeps the grouping it was handed", {
    session <- create_session()
    left <- tibble::tibble(g = c("a", "a", "b"), x = 1:3)
    right <- tibble::tibble(g = "a")
    grouped <- dplyr::group_by(ibex_tbl(left, session = session, fallback = "error"), g)

    # Unlike the mutating kinds, nothing here can rename a group column or add
    # nulls to it, so the grouping survives -- as it does in dplyr.
    expect_identical(dplyr::group_vars(dplyr::semi_join(grouped, right, by = "g")), "g")
    expect_identical(dplyr::group_vars(dplyr::anti_join(grouped, right, by = "g")), "g")
    expect_identical(
        dplyr::group_vars(dplyr::semi_join(dplyr::group_by(left, g), right, by = "g")),
        "g"
    )
})

test_that("a captured scalar does not cost the plan its nullability proofs", {
    # The plan carries `^name` for a scalar bound at eval time rather than in
    # the session, so inference has to be told the name exists. Without that
    # the plan fails to lower and every column falls back to nullable.
    input <- tibble::tibble(x = c(1, NA_real_, 3), y = c(5, 6, 7))
    cutoff <- 0
    query <- ibex_tbl(input, fallback = "error") |>
        dplyr::filter(y > .env$cutoff & !is.na(x))
    expect_identical(query$schema$nullable, c(FALSE, FALSE))
})

test_that("a mutate serves untouched columns from the caller's own vectors", {
    input <- tibble::tibble(g = factor(c("a", "b", "a")), v = c(1.5, 2.5, 3.5))
    query <- ibex_tbl(input, fallback = "error") |> dplyr::mutate(w = v * 2)
    collected <- dplyr::collect(query)

    # Same answer, same column order, same types as a full materialization.
    expect_identical(names(collected), c("g", "v", "w"))
    expect_identical(collected$g, input$g)
    expect_identical(collected$v, input$v)
    expect_identical(collected$w, c(3, 5, 7))
})

test_that("a mutate that overwrites a column takes it from Ibex, not the source", {
    # `v` is derived here, so serving it from the caller's vector would return
    # the input values and silently drop the computation.
    input <- tibble::tibble(g = c("a", "b"), v = c(1.5, 2.5))
    collected <- dplyr::collect(
        ibex_tbl(input, fallback = "error") |> dplyr::mutate(v = v * 10)
    )
    expect_identical(collected$v, c(15, 25))
    expect_identical(collected$g, c("a", "b"))
})

test_that("a column whose R type differs from the collected type is not reused", {
    # An R integer binds as Int64 and collects back as a double. Handing the
    # caller's integer vector back would make the same query return a different
    # type depending on whether the reuse path ran.
    input <- tibble::tibble(i = c(1L, 2L, 3L), v = c(1.5, 2.5, 3.5))
    collected <- dplyr::collect(
        ibex_tbl(input, fallback = "error") |> dplyr::mutate(w = v * 2)
    )
    expect_type(collected$i, "double")
    expect_identical(collected$i, c(1, 2, 3))
})

test_that("a step that breaks the row correspondence releases the caller's table", {
    # The retained reference is strong, so it must not outlive its usefulness:
    # anything that changes which rows come back, or their order, drops it.
    input <- tibble::tibble(g = c("a", "b", "a"), v = c(1.5, 2.5, 3.5))
    source <- ibex_tbl(input, fallback = "error")
    expect_false(is.null(source$source_frame))

    expect_null((source |> dplyr::filter(v > 2))$source_frame)
    expect_null((source |> dplyr::arrange(v))$source_frame)
    expect_null((source |> dplyr::distinct(g))$source_frame)
    expect_null((source |> dplyr::group_by(g) |> dplyr::mutate(w = v * 2))$source_frame)
    # A plain mutate keeps it, which is the whole point.
    expect_false(is.null((source |> dplyr::mutate(w = v * 2))$source_frame))
})

test_that("filtering after a mutate still returns the filtered rows", {
    # The reuse path must not fire once a filter is in the plan: the caller's
    # vectors have every row, the answer does not.
    input <- tibble::tibble(g = c("a", "b", "a"), v = c(1.5, 2.5, 3.5))
    collected <- dplyr::collect(
        ibex_tbl(input, fallback = "error") |>
            dplyr::mutate(w = v * 2) |>
            dplyr::filter(v > 2)
    )
    expect_identical(nrow(collected), 2L)
    expect_identical(collected$v, c(2.5, 3.5))
    expect_identical(collected$w, c(5, 7))
})

test_that("ordered joins accept Categorical keys and match dplyr", {
    skip_if(utils::packageVersion("dplyr") < "1.1.1", "dplyr lacks relationship support")
    left <- tibble::tibble(k = c("b", "a", NA, "c", "a", "b"), x = 1:6)
    right_unique <- tibble::tibble(k = c("a", "b", NA, "d"), y = c(10, 20, 30, 40))
    right_dup <- tibble::tibble(k = c("a", "b", "a", NA, "b"), y = c(1, 2, 3, 4, 5))
    for (right in list(right_unique, right_dup)) {
        l <- ibex_tbl(left, fallback = "error", categorical_strings = TRUE)
        r <- ibex_tbl(right, fallback = "error", categorical_strings = TRUE)
        for (na in c("na", "never")) {
            for (verb in list(dplyr::inner_join, dplyr::left_join)) {
                got <- dplyr::collect(verb(l, r, by = "k", na_matches = na,
                                           relationship = "many-to-many"))
                want <- verb(left, right, by = "k", na_matches = na,
                             relationship = "many-to-many")
                got$k <- as.character(got$k)
                expect_equal(as.data.frame(got), as.data.frame(want), ignore_attr = TRUE)
            }
        }
    }
})

test_that("Categorical collection keeps codes, levels, nulls and column order", {
    input <- tibble::tibble(a = c("b", NA, "a", "b", "c"), n = 1:5, g = c("x", "x", NA, "y", "y"),
                            d = as.Date("2024-01-01") + 0:4)
    query <- ibex_tbl(input, fallback = "error", categorical_strings = TRUE)
    got <- dplyr::collect(query)
    expect_named(got, c("a", "n", "g", "d"))
    expect_s3_class(got$a, "factor")
    expect_s3_class(got$g, "factor")
    expect_identical(as.character(got$a), input$a)
    expect_identical(as.character(got$g), input$g)
    expect_identical(got$d, input$d)
    expect_equal(got$n, as.numeric(input$n))
    expect_identical(nrow(dplyr::collect(dplyr::filter(query, n > 10L))), 0L)
    expect_identical(dplyr::collect(dplyr::select(query, a))$a, got$a)
})

test_that("grouped slice_head and slice_tail order by the group keys alone", {
    set.seed(11)
    input <- tibble::tibble(g = sample(c(5L, 1L, 3L, 2L, 4L), 400, TRUE),
                            h = sample(c("b", "a"), 400, TRUE),
                            v = sample(c(1, 2, 3, NA), 400, TRUE), i = seq_len(400))
    query <- ibex_tbl(input, fallback = "error")
    for (slice in list(dplyr::slice_head, dplyr::slice_tail)) {
        ranked <- function(x) dplyr::arrange(x, dplyr::desc(v))
        got <- query |> ranked() |> dplyr::group_by(g, h) |> slice(n = 2L) |> dplyr::ungroup()
        want <- input |> ranked() |> dplyr::group_by(g, h) |> slice(n = 2L) |> dplyr::ungroup()
        # Ties in `v` must keep encounter order, so compare every column, `i` included.
        expect_equal(dplyr::collect(got), want)
        expect_false(grepl("__ibex_slice", ibex_compile_plan(got)$code, fixed = TRUE))
    }
    # `by =` orders groups by first appearance, which does need the position.
    by_got <- query |> dplyr::arrange(dplyr::desc(v)) |> dplyr::slice_head(n = 2L, by = g)
    by_want <- input |> dplyr::arrange(dplyr::desc(v)) |> dplyr::slice_head(n = 2L, by = g)
    expect_equal(dplyr::collect(by_got), by_want)
})

test_that("slice_min and slice_max without ties match dplyr and run natively", {
    set.seed(5)
    input <- tibble::tibble(
        g = sample(c("b", "a", "c"), 60, TRUE), h = sample(1:2, 60, TRUE),
        v = sample(c(1, 2, 3, 3, NA, NaN), 60, TRUE), w = sample(c(5L, 7L, NA), 60, TRUE),
        i = seq_len(60)
    )
    query <- ibex_tbl(input, fallback = "error")
    for (verb in c("slice_min", "slice_max")) {
        slice <- getExportedValue("dplyr", verb)
        for (n in c(1L, 2L, 70L)) {
            for (na_rm in c(FALSE, TRUE)) {
                for (col in c("v", "w")) {
                    label <- paste(verb, n, na_rm, col)
                    order_by <- rlang::sym(col)
                    got <- slice(query, !!order_by, n = n, with_ties = FALSE, na_rm = na_rm)
                    want <- slice(input, !!order_by, n = n, with_ties = FALSE, na_rm = na_rm)
                    expect_equal(dplyr::collect(got), want, info = label)
                    got_g <- query |> dplyr::group_by(g, h) |>
                        slice(!!order_by, n = n, with_ties = FALSE, na_rm = na_rm)
                    want_g <- input |> dplyr::group_by(g, h) |>
                        slice(!!order_by, n = n, with_ties = FALSE, na_rm = na_rm)
                    expect_equal(dplyr::collect(got_g), want_g, info = paste(label, "grouped"))
                }
            }
        }
        for (column in c("v", "w")) {
            order_by <- rlang::expr(dplyr::desc(!!rlang::sym(column)))
            expect_equal(dplyr::collect(slice(query, !!order_by, n = 3L, with_ties = FALSE)),
                         slice(input, !!order_by, n = 3L, with_ties = FALSE))
        }
    }
    # `by` is not native; the local replay still matches dplyr.
    expect_error(slice_min(query, v, n = 1L, by = g, with_ties = FALSE),
                 class = "ibex_translation_error")
    collecting <- ibex_tbl(input, fallback = "collect")
    expect_equal(dplyr::collect(suppressWarnings(
        slice_min(collecting, w, n = 1L, by = g, with_ties = FALSE))),
        dplyr::slice_min(input, w, n = 1L, by = g, with_ties = FALSE))
    expect_equal(dplyr::collect(slice_max(query, v, n = 2L)), dplyr::slice_max(input, v, n = 2L))
})

test_that("head counts rows of the table, not of each group", {
    input <- tibble::tibble(g = c("b", "a", "b", "a"), x = 1:4)
    grouped <- dplyr::group_by(ibex_tbl(input, fallback = "error"), g)
    expect_equal(dplyr::collect(head(grouped, 3)), head(dplyr::group_by(input, g), 3))
    expect_identical(dplyr::group_vars(head(grouped, 3)), "g")
})

test_that("rename_with uses the schema and preserves grouping and ordering", {
    input <- tibble::tibble(group = c("b", "a"), value = c(2, 1), keep = c(TRUE, FALSE))
    rx <- dplyr::arrange(dplyr::group_by(ibex_tbl(input, fallback = "error"), group), value)
    rename <- function(x) dplyr::rename_with(x, paste0, !keep, " renamed")
    got <- rename(rx)
    expect_s3_class(got, "ibex_tbl")
    expect_identical(got$ordering$name, "value renamed")
    expect_identical(dplyr::group_vars(got), "group renamed")
    expect_equal(dplyr::collect(got), rename(dplyr::arrange(dplyr::group_by(input, group), value)))
    expect_identical(dplyr::rename_with(rx, toupper, tidyselect::any_of("missing")), rx)
    expect_error(dplyr::rename_with(rx, function(names) rep("keep", length(names)), !keep), "unique")
})

test_that("add_count and add_tally retain rows and restore grouping", {
    input <- tibble::tibble(g = c("b", "a", "b", "a"), h = c(1, 1, 1, 2), w = c(1, NA, 2, NaN))
    rx <- ibex_tbl(input, fallback = "error")
    if (utils::packageVersion("dplyr") >= "1.2.0") {
        expect_equal(dplyr::collect(dplyr::add_tally(rx)), dplyr::add_tally(input))
        expect_equal(dplyr::collect(dplyr::add_tally(rx, wt = w)), dplyr::add_tally(input, wt = w))
    }
    expect_equal(dplyr::collect(dplyr::add_count(rx, g)), dplyr::add_count(input, g))
    counted <- function(x) {
        increment <- 2
        dplyr::add_count(dplyr::group_by(x, g), h, wt = w + increment,
                         sort = TRUE, name = "total weight")
    }
    got <- counted(rx)
    expect_s3_class(got, "ibex_tbl")
    expect_identical(dplyr::group_vars(got), "g")
    expect_equal(dplyr::collect(got), counted(input))
    expect_error(dplyr::add_count(rx, bucket = factor(h, exclude = "a")), class = "ibex_translation_error")
    replay <- ibex_tbl(input, fallback = "collect")
    expect_equal(dplyr::add_count(replay, bucket = factor(h, exclude = "a")),
                 dplyr::add_count(input, bucket = factor(h, exclude = "a")))
})

test_that("filter_out drops only true predicates and preserves group semantics", {
    skip_if(utils::packageVersion("dplyr") < "1.2.0")
    input <- tibble::tibble(g = c("b", "b", "b", "a", "a", "a"),
                            x = c(1, 3, NA, 2, NaN, 4), keep = c(TRUE, TRUE, TRUE, NA, FALSE, TRUE))
    rx <- ibex_tbl(input, fallback = "error")
    variants <- list(
        function(x) dplyr::filter_out(x, x > 1, keep),
        function(x) dplyr::filter_out(x, NA),
        function(x) dplyr::filter_out(x, x > 1 | keep),
        function(x) dplyr::filter_out(x, x > mean(x, na.rm = TRUE), .by = g),
        function(x) dplyr::filter_out(dplyr::group_by(x, g), x > mean(x, na.rm = TRUE)),
        function(x) dplyr::filter_out(x)
    )
    for (variant in variants) {
        got <- variant(rx)
        expect_s3_class(got, "ibex_tbl")
        expect_equal(dplyr::collect(got), variant(input))
    }
    replay <- ibex_tbl(input, fallback = "collect")
    expect_equal(dplyr::filter_out(replay, make.unique(g) == "b"), dplyr::filter_out(input, make.unique(g) == "b"))
})

test_that("mutate() comparisons with NaN are NA, as in R", {
    df <- data.frame(g = c("a", "a", "b", "b", "b"), i = c(1L, 2L, NA, 4L, 5L),
                     x = c(1.5, NaN, NA, 0.5, 3), y = c(NaN, 1, 2, 0.5, NA), z = c(1, 2, 3, 4, 5))
    lazy <- ibex_tbl(df, fallback = "error")
    limit <- 1
    same <- function(verbs) {
        expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = x > 1, b = x >= 1, c = x < 1, d = x <= limit, e = x == 1.5,
                                   f = x != 1, h = 1 < x, j = x > i, k = x == y, l = x != y))
    same(function(t) dplyr::mutate(t, a = !(x > 1), b = !(x != y), c = x > 1 & z > 1, d = x > 1 | z > 1,
                                   e = x + 1 > 2, f = x * y > 1, h = z / 0 > 1, j = is.na(x > 1),
                                   k = dplyr::coalesce(x > 1, FALSE)))
    same(function(t) dplyr::mutate(t, a = dplyr::between(x, 1, 2), b = !dplyr::between(x, 1, 2),
                                   c = dplyr::between(z, x, y), d = dplyr::between(x, NA, 2)))
    same(function(t) dplyr::mutate(t, a = x > mean(x, na.rm = TRUE), b = dplyr::lag(x) > 1,
                                   c = x > dplyr::lag(x), .by = g))
    same(function(t) dplyr::transmute(t, a = x != 1))
    # One missing comparison makes the reduction NA, without falling back.
    same(function(t) dplyr::mutate(t, a = sum(x > 1), b = sum(z > 1), c = mean(z > 1), d = max(x > 1),
                                   e = min(z > 1), f = sd(x > 1), h = sum(x > 1, na.rm = TRUE)))
    same(function(t) dplyr::mutate(t, a = sum(x > 1), b = sum(z > 1), c = max(z > 1), .by = g))
    same(function(t) dplyr::summarise(dplyr::mutate(t, p = z > 1, q = x > 1),
                                      n = sum(p), m = sum(q), k = max(p), .by = g))
})

test_that("filter() reads a comparison with NaN as missing", {
    df <- data.frame(i = c(1L, 2L, NA, 4L, 5L), x = c(1.5, NaN, NA, 0.5, 3),
                     y = c(NaN, 1, 2, 0.5, NA), z = c(1, 2, 3, 4, 5))
    lazy <- ibex_tbl(df, fallback = "error")
    predicates <- rlang::exprs(
        x > 1, x != 1, !(x > 1), !(x != 1), x == y, x != y, !(x != y), dplyr::between(x, 1, 2),
        !dplyr::between(x, 1, 2), is.na(x > 1), !is.na(x > 1), x != 1 | z == 2, !(x > 1 | z > 4),
        !(x > 1 & z > 1), x > 1 & y != 1, (x > 1) == FALSE, dplyr::coalesce(x > 1, TRUE),
        dplyr::if_else(x > 1, FALSE, TRUE), x != mean(x, na.rm = TRUE), x + 1 != 2, i != 1
    )
    for (predicate in predicates) {
        expect_equal(as.data.frame(dplyr::collect(dplyr::filter(lazy, !!predicate))),
                     as.data.frame(dplyr::filter(df, !!predicate)), ignore_attr = "row.names",
                     info = rlang::expr_text(predicate))
    }
    if (exists("filter_out", asNamespace("dplyr"), inherits = FALSE)) {
        for (predicate in predicates) {
            expect_equal(as.data.frame(dplyr::collect(dplyr::filter_out(lazy, !!predicate))),
                         as.data.frame(dplyr::filter_out(df, !!predicate)), ignore_attr = "row.names",
                         info = rlang::expr_text(predicate))
        }
    }

    # The filter still proves the column present, so no na.rm is needed.
    kept <- dplyr::collect(dplyr::summarise(dplyr::filter(lazy, x != 1), total = sum(x)))
    expect_equal(kept$total, 5)
    # A NaN fails a plain comparison anyway, so a scan sees it unchanged.
    query <- paste(capture.output(dplyr::show_query(dplyr::filter(lazy, x > 1, x < 9 | z > 1))), collapse = "\n")
    expect_false(grepl("nan", query))
})

test_that("summarise() reads a comparison with NaN as missing", {
    df <- data.frame(g = c("a", "a", "b", "b", "b"), x = c(1.5, NaN, NA, 0.5, 3), z = c(1, 2, 3, 4, 5))
    lazy <- ibex_tbl(df, fallback = "error")
    reduce <- function(t, ...) {
        dplyr::summarise(t, a = sum(x > 1), b = sum(x != 1, na.rm = TRUE), c = mean(x != 1, na.rm = TRUE),
                         d = sum(!(x > 1), na.rm = TRUE), e = sum(z > 1), f = max(x > 1),
                         h = sum(dplyr::between(x, 1, 2), na.rm = TRUE), j = sum(is.na(x > 1)),
                         k = sum(x > 1 | z > 1, na.rm = TRUE), l = mean(z) > 1, ...)
    }
    expect_equal(as.data.frame(dplyr::collect(reduce(lazy))), as.data.frame(reduce(df)))
    expect_equal(as.data.frame(dplyr::collect(reduce(lazy, .by = g))), as.data.frame(reduce(df, .by = g)))
})

test_that("sd() is NA where a value is missing", {
    df <- data.frame(g = c("a", "a", "b", "b", "b"), i = c(1L, 2L, NA, 4L, 5L),
                     x = c(1.5, NaN, NA, 0.5, 3), y = c(1, NaN, 2, 5, 9), z = c(1, 2, 3, 4, Inf))
    lazy <- ibex_tbl(df, fallback = "error")
    fields <- rlang::exprs(a = sd(i), b = sd(x), c = sd(y), d = sd(z), e = sd(i, na.rm = TRUE),
                           f = sd(x, na.rm = TRUE), h = sd(y, na.rm = TRUE))
    same <- function(verb, ...) {
        actual <- as.data.frame(dplyr::collect(verb(lazy, !!!fields, ...)))
        expected <- as.data.frame(verb(df, !!!fields, ...))
        expect_equal(actual, expected)
        expect_identical(lapply(actual, is.nan), lapply(expected, is.nan))
    }
    same(dplyr::summarise)
    same(dplyr::summarise, .by = g)
    same(dplyr::mutate)
    same(dplyr::mutate, .by = g)
})

test_that("pmax() and pmin() give R's NA or NaN for a missing argument", {
    values <- c(1, NaN, NA, 0.5, -Inf, Inf)
    df <- as.data.frame(expand.grid(x = values, y = values, w = c(2, NaN, NA), KEEP.OUT.ATTRS = FALSE))
    df$i <- rep_len(c(1L, NA, 3L, 4L, 5L), nrow(df))
    df$z <- seq_len(nrow(df)) / 10
    lazy <- ibex_tbl(df, fallback = "error")
    none <- NA_real_
    same <- function(verbs) {
        actual <- as.data.frame(dplyr::collect(verbs(lazy)))
        expected <- as.data.frame(verbs(df))
        expect_equal(actual, expected)
        expect_identical(lapply(actual, is.nan), lapply(expected, is.nan))
    }
    # The last missing argument decides between NA and NaN.
    same(function(t) dplyr::mutate(t, a = pmax(x, y), b = pmax(y, x), c = pmin(x, y), d = pmin(w, x, y),
                                   e = pmax(x, y, w), f = pmax(x, 1), h = pmin(1, x), j = pmax(x, none),
                                   k = pmax(none, x), l = pmin(x, none, y), m = pmin(x, pmax(y, w))))
    same(function(t) dplyr::mutate(t, a = pmax(i, x), b = pmin(x, i), c = pmax(i, 2.5), d = pmax(i, 2L),
                                   e = pmin(i, x, NA), f = pmax(x + 1, y * 2), h = pmin(z, i),
                                   j = pmax(dplyr::lag(x), x), k = pmax(x, mean(z))))
    # An integer first argument does not make the result one.
    same(function(t) dplyr::mutate(t, a = pmax(x, y) > 1, b = pmax(i, x) > 1, c = !(pmin(i, x) > 1)))
    same(function(t) dplyr::filter(t, pmax(i, x) != 3, pmin(1, y) == 1))
    same(function(t) dplyr::summarise(t, a = pmax(max(z), sum(i, na.rm = TRUE)),
                                      b = pmin(sum(z / 0) - sum(z / 0), 1),
                                      c = pmin(1, sum(z / 0) - sum(z / 0)),
                                      d = sum(pmax(x, y), na.rm = TRUE)))
})

test_that("coalesce() passes over a NaN", {
    values <- c(1, NaN, NA, -Inf)
    df <- as.data.frame(expand.grid(x = values, y = values, w = c(2, NaN, NA), KEEP.OUT.ATTRS = FALSE))
    df$i <- rep_len(c(1L, NA, 3L), nrow(df))
    df$z <- seq_len(nrow(df)) / 10
    lazy <- ibex_tbl(df, fallback = "error")
    same <- function(verbs) {
        actual <- as.data.frame(dplyr::collect(verbs(lazy)))
        expected <- as.data.frame(verbs(df))
        expect_equal(actual, expected)
        expect_identical(lapply(actual, is.nan), lapply(expected, is.nan))
    }
    same(function(t) dplyr::mutate(t, a = dplyr::coalesce(x, 0), b = dplyr::coalesce(x, y),
                                   c = dplyr::coalesce(x, y, w), d = dplyr::coalesce(NA, x),
                                   e = dplyr::coalesce(x + 1, y * 2, -1), f = dplyr::coalesce(pmax(x, y), 0),
                                   h = dplyr::coalesce(i, 0L), j = dplyr::coalesce(x, 0) > 1,
                                   k = dplyr::coalesce(mean(x, na.rm = TRUE), 1)))
    same(function(t) dplyr::filter(t, dplyr::coalesce(x, 2) != 1, !(dplyr::coalesce(y, w) > 1)))
    # A constant fallback leaves nothing missing, so no na.rm is needed.
    same(function(t) dplyr::summarise(t, a = sum(dplyr::coalesce(x, 0) > 0), b = max(dplyr::coalesce(x, -1)),
                                      c = dplyr::coalesce(sum(z / 0) - sum(z / 0), 7)))
})

test_that("coalesce() gives mixed numbers and logicals R's common type", {
    df <- data.frame(i = c(1L, NA, 3L, NA), j = c(NA, 7L, NA, NA), x = c(NaN, 2.5, NA, NaN),
                     b = c(TRUE, NA, FALSE, NA), s = c("p", NA, "q", NA), d = as.Date("2024-01-01") + c(0, NA, 2, NA))
    lazy <- ibex_tbl(df, fallback = "error")
    int <- NA_integer_
    dbl <- NA_real_
    same <- function(verbs) {
        expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = dplyr::coalesce(i, 2.5), b2 = dplyr::coalesce(i, 0), c = dplyr::coalesce(i, -1),
                                   d2 = dplyr::coalesce(x, 0L), e = dplyr::coalesce(i, x), f = dplyr::coalesce(x, i),
                                   h = dplyr::coalesce(i, j, x), k = dplyr::coalesce(NA, i, 2.5),
                                   l = dplyr::coalesce(x, int), m = dplyr::coalesce(i, dbl)))
    same(function(t) dplyr::mutate(t, a = dplyr::coalesce(b, 0L), c = dplyr::coalesce(b, 0.5), e = dplyr::coalesce(i, b),
                                   f = dplyr::coalesce(x, b), h = dplyr::coalesce(b, i, x)))
    same(function(t) dplyr::mutate(t, a = dplyr::coalesce(i, 2.5) > 2, c = x + dplyr::coalesce(i, 0),
                                   e = dplyr::coalesce(dplyr::lag(i), 0)))
    same(function(t) dplyr::filter(t, dplyr::coalesce(i, 2.5) == 2.5))
    same(function(t) dplyr::summarise(t, a = sum(dplyr::coalesce(i, 0.5)), c = sum(dplyr::coalesce(x, 1L)),
                                      e = dplyr::coalesce(sum(i, na.rm = TRUE), 0)))

    # What has no common type is left to dplyr, rather than failing on collect.
    expect_error(dplyr::mutate(lazy, a = dplyr::coalesce(s, 1)), "does not combine")
    expect_error(dplyr::mutate(lazy, a = dplyr::coalesce(d, 0)), "does not combine")
})

test_that("coalesce() of a factor and text is text", {
    df <- data.frame(f = factor(c("u", NA, "v", NA)), s = c("p", "q", NA, NA), g = c(1, 1, 2, 2))
    lazy <- ibex_tbl(df, fallback = "error")
    same <- function(verbs) {
        actual <- as.data.frame(dplyr::collect(verbs(lazy)))
        expect_equal(actual, as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = dplyr::coalesce(f, "z"), b = dplyr::coalesce(f, "u"),
                                   c = dplyr::coalesce(f, s), d = dplyr::coalesce(s, f, "none")))
    same(function(t) dplyr::filter(t, dplyr::coalesce(f, "z") == "z"))
    same(function(t) dplyr::arrange(dplyr::count(dplyr::mutate(t, a = dplyr::coalesce(f, "z")), a), a))
    # Without text it stays a factor.
    same(function(t) dplyr::mutate(t, a = dplyr::coalesce(f, NA)))
})

test_that("a value computed from a present capture is known to be present", {
    df <- data.frame(i = c(1L, NA, 3L), k = 1:3, f = factor(c("u", NA, "v")))
    lazy <- ibex_tbl(df, fallback = "error")
    same <- function(verbs) {
        expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    # No na.rm: neither column can hold a missing value.
    same(function(t) dplyr::summarise(dplyr::mutate(t, a = dplyr::coalesce(i, 0L), b = dplyr::coalesce(i, 0.5)),
                                      a = sum(a), b = max(b)))
    same(function(t) dplyr::summarise(dplyr::mutate(t, a = k + 1L, b = k > 1L), a = sum(a), b = sum(b)))
    none <- NA_integer_
    expect_true(dplyr::mutate(lazy, a = dplyr::coalesce(i, none))$schema$nullable[[4]])
    expect_true(dplyr::mutate(lazy, a = k + none)$schema$nullable[[4]])
})

test_that("a default takes the type of the input where it keeps its value", {
    df <- data.frame(i = c(1L, NA, 3L), x = c(1.5, NA, 3), b = c(TRUE, NA, FALSE), s = c("a", "b", NA),
                     g = c(1, 1, 2))
    lazy <- ibex_tbl(df, fallback = "error")
    zero <- 0
    missing <- NA_real_
    same <- function(verbs) {
        actual <- as.data.frame(dplyr::collect(verbs(lazy)))
        expect_equal(actual, as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = dplyr::lag(i, default = 0), c = dplyr::lead(i, default = -1),
                                   d = dplyr::lag(i, 2, default = zero), e = dplyr::lead(i, default = TRUE),
                                   f = dplyr::lag(i, default = missing), h = dplyr::lag(i, default = NaN)))
    same(function(t) dplyr::mutate(t, a = dplyr::lag(x, default = 0L), c = dplyr::lead(x, default = TRUE),
                                   d = dplyr::lag(b, default = 0), e = dplyr::lead(b, default = 1L)))
    same(function(t) dplyr::mutate(t, a = dplyr::lag(i, default = 0), c = i - dplyr::lead(i, default = 9), .by = g))
    same(function(t) dplyr::mutate(t, a = dplyr::lag(i, default = 0, order_by = x)))
    nan <- function(t) dplyr::mutate(t, a = dplyr::lag(x, default = NaN), c = dplyr::lead(x, 2, default = 0 / 0))
    same(nan)
    expect_identical(lapply(dplyr::collect(nan(lazy)), is.nan), lapply(nan(df), is.nan))
    none <- function(t) dplyr::summarise(dplyr::filter(t, g > 5), a = dplyr::first(i, default = 0, na_rm = TRUE),
                                         c = dplyr::last(b, default = 1, na_rm = TRUE))
    expect_equal(as.data.frame(dplyr::collect(none(lazy))), as.data.frame(none(df)))
    # dplyr has no answer for these either.
    for (default in list(2.5, 3e9, Inf, "a")) {
        expect_error(dplyr::mutate(df, a = dplyr::lag(i, default = !!default)))
        expect_error(dplyr::mutate(lazy, a = dplyr::lag(i, default = !!default)), "scalar of the input type")
    }
    expect_error(dplyr::mutate(lazy, a = dplyr::lag(b, default = 2)), "scalar of the input type")
    expect_error(dplyr::mutate(lazy, a = dplyr::lag(s, default = 1)), "scalar of the input type")
})

test_that("a captured NA is a null of its type", {
    df <- data.frame(i = c(1L, NA, 3L), x = c(1.5, NaN, NA), s = c("a", NA, "c"),
                     f = factor(c("u", "v", NA)), flag = c(TRUE, FALSE, NA),
                     d = as.Date("2024-06-01") + 0:2,
                     p = as.POSIXct("2024-06-01", tz = "Asia/Tokyo") + 0:2)
    none <- NA
    int <- NA_integer_
    dbl <- NA_real_
    chr <- NA_character_
    lazy <- ibex_tbl(df, fallback = "error")
    same <- function(verbs) {
        expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = none, b = int, c = dbl, e = chr, g = NA, h = NA_character_))
    same(function(t) dplyr::mutate(t, a = i + int, b = i * dbl, c = i - none, e = NA + 1, g = i / NA,
                                   h = i %% int, j = d + int, k = d - NA, l = p + dbl, m = p - NA,
                                   n = p + int, o = none + none, q = -NA, r = -none,
                                   u = dplyr::if_else(flag, int, x)))
    same(function(t) dplyr::mutate(t, a = i > int, b = i == NA, c = s == chr, e = s == NA, g = f == chr,
                                   h = d < NA, j = p > NA, k = flag & NA, l = flag | none, m = !none))
    same(function(t) dplyr::mutate(t, a = is.na(none), b = is.na(dbl), c = is.nan(dbl),
                                   e = dplyr::coalesce(i, int), g = dplyr::coalesce(chr, s),
                                   h = dplyr::coalesce(NA, i), j = pmax(i, NA), k = pmin(i, int),
                                   l = abs(int), m = sqrt(NA), n = as.Date(NA),
                                   o = dplyr::between(i, NA, 5L)))
    same(function(t) dplyr::mutate(t, a = dplyr::if_else(flag, i, int), b = dplyr::if_else(flag, x, none),
                                   c = dplyr::if_else(flag, chr, s), e = dplyr::if_else(none, 1, 2),
                                   g = dplyr::if_else(flag, d, none, missing = d),
                                   h = dplyr::lag(i, default = int), j = dplyr::lead(s, default = none)))
    same(function(t) dplyr::filter(t, is.na(dbl)))
    for (dropped in rlang::exprs(NA, none, i > int, s == chr, x < dbl, flag & none, f == NA)) {
        same(function(t) dplyr::filter(t, !!dropped))
    }
    same(function(t) dplyr::filter(t, i > int | flag))
    same(function(t) dplyr::summarise(t, a = dplyr::n() + int, b = dplyr::n() > none))
    same(function(t) dplyr::ungroup(dplyr::mutate(dplyr::group_by(t, flag), a = int, b = dplyr::n() + NA)))

    expect_error(dplyr::mutate(lazy, a = NaN), "NaN")
    expect_error(dplyr::mutate(lazy, a = sum(int, na.rm = TRUE)), "captured NA")
    out <- suppressWarnings(eval_ibex(
        "src[select { a = ^l, b = ^i, c = ^x, e = ^s }];", tables = list(src = df),
        scalars = list(l = NA, i = int, x = dbl, s = chr)
    ))
    expect_true(all(is.na(out)))
    expect_type(out$a, "logical")
    expect_type(out$e, "character")
    expect_false(any(is.nan(out$c)))
})

test_that("if_else uses a typed case and handles missing conditions", {
    input <- tibble::tibble(flag = c(TRUE, FALSE, NA, TRUE),
                            x = c(2, 0, NA_real_, NaN), value = c(3L, 4L, 5L, 6L))
    rx <- ibex_tbl(input, fallback = "error")
    apply <- function(tbl) {
        threshold <- 1
        dplyr::mutate(tbl,
            label = dplyr::if_else(flag, "yes", "no", missing = "unknown"),
            optional_label = dplyr::if_else(flag, "yes", "no"),
            typed_missing = dplyr::if_else(flag, value, NA_real_),
            promoted = dplyr::if_else(false = x, condition = flag, true = value),
            from_compare = dplyr::if_else(x > threshold, "large", "small", "unknown"),
            from_computed = dplyr::if_else(x + 1 > threshold, "large", "small", "unknown"),
            from_between = dplyr::if_else(dplyr::between(x, 1, 3), "inside", "outside", "unknown"),
            branch_comparison = dplyr::if_else(flag, x != 1, FALSE),
            scalar = dplyr::if_else(TRUE, "a", "b"))
    }
    got <- apply(rx)
    expect_s3_class(got, "ibex_tbl")
    expect_equal(dplyr::collect(got), apply(input))
    expect_equal(dplyr::collect(dplyr::filter(rx, dplyr::if_else(flag, x > 0, FALSE))),
                 dplyr::filter(input, dplyr::if_else(flag, x > 0, FALSE)))
    expect_error(dplyr::mutate(rx, bad = dplyr::if_else(TRUE, x, 0)),
                 class = "ibex_translation_error")
    replay <- ibex_tbl(input, fallback = "collect")
    expect_equal(dplyr::mutate(replay, v = dplyr::if_else(flag, 1, 2, ptype = double())),
                 dplyr::mutate(input, v = dplyr::if_else(flag, 1, 2, ptype = double())))
})

test_that("ifelse() answers as R does where its types agree", {
    day <- as.Date("2026-01-02")
    df <- tibble::tibble(flag = c(TRUE, FALSE, NA, TRUE), i = c(1L, NA, 3L, 4L), x = c(2, 0, NA, NaN),
                         s = c("a", "b", NA, "c"), d = as.Date("2026-01-01") + 0:3,
                         p = as.POSIXct("2026-01-01", tz = "UTC") + 0:3, f = factor(c("u", "v", "u", NA)))
    lazy <- ibex_tbl(df, fallback = "error")
    same <- function(verbs) {
        expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = ifelse(flag, i, x), b = ifelse(x > 1, "high", "low"),
                                   c = ifelse(is.na(s), "none", s), e = ifelse(flag, i, NA),
                                   g = ifelse(no = -x, test = d > day, yes = x),
                                   h = base::ifelse(flag, x > 1, FALSE), j = ifelse(i > 1L, ifelse(flag, 1, 2), 3),
                                   k = ifelse(d == day, 1L, 0L), l = ifelse(TRUE, "a", "b")))
    same(function(t) dplyr::filter(t, ifelse(flag, x > 0, FALSE)))
    same(function(t) dplyr::summarise(t, a = sum(ifelse(f == "u", i, 0L), na.rm = TRUE), .by = flag))

    refused <- rlang::exprs(
        ifelse(flag, d, p), ifelse(flag, d, s), ifelse(flag, f, f), ifelse(flag, i, s), ifelse(i, 1, 2),
        ifelse(TRUE, x, 0), ifelse(flag, x)
    )
    for (call in refused) {
        expect_error(dplyr::mutate(lazy, a = !!call), "Cannot translate `ifelse(", fixed = TRUE,
                     class = "ibex_translation_error")
    }
    replay <- ibex_tbl(df, fallback = "collect")
    expect_equal(dplyr::mutate(replay, a = ifelse(flag, d, p), b = ifelse(flag, i, s)),
                 dplyr::mutate(df, a = ifelse(flag, d, p), b = ifelse(flag, i, s)))
    ifelse <- function(test, yes, no) no
    expect_equal(dplyr::collect(dplyr::mutate(lazy, a = ifelse(flag, 1, 2)))$a, rep(2, nrow(df)))
})

test_that("ifelse() turns dates and times into the numbers R does", {
    day <- as.Date("1969-12-30")
    now <- as.POSIXct("2026-07-01 12:34:56.789", tz = "America/New_York")
    no_day <- as.Date(NA)
    df <- tibble::tibble(flag = c(TRUE, FALSE, NA, TRUE, TRUE), x = c(2, 0, NA, 1, 1),
                         d = as.Date(c("2026-01-01", "2026-01-02", NA, NA, "1960-05-05")),
                         p = as.POSIXct(c(1709996748.343, 1796345572.453, NA, NA, -304759503.211), tz = "America/New_York"))
    lazy <- ibex_tbl(df, fallback = "error")
    # Exact: the last digit of a double is what a rounded conversion loses.
    same <- function(verbs) {
        expect_identical(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::transmute(t, a = ifelse(flag, d, NA), b = ifelse(flag, NA, d), c = ifelse(flag, d, 0L),
                                      e = ifelse(d > day, d, day), g = ifelse(flag, no_day, d), h = ifelse(flag, d, x)))
    same(function(t) dplyr::transmute(t, a = ifelse(flag, p, NA), b = ifelse(flag, now, p), c = ifelse(flag, p, 1.5),
                                      e = ifelse(p > now, p, now), g = ifelse(flag, p + 60, ifelse(is.na(p), 0, p))))
    same(function(t) dplyr::summarise(t, a = max(ifelse(is.na(d), day, d)), .by = flag))
    same(function(t) dplyr::filter(dplyr::transmute(t, a = ifelse(flag, p, 0)), a > 0))
})

test_that("fifelse() answers as data.table does", {
    skip_if_not_installed("data.table")
    fifelse <- data.table::fifelse
    berlin <- as.POSIXct("2026-01-01", tz = "Europe/Berlin")
    unzoned <- as.POSIXct("2026-01-01")
    day <- as.Date("2026-01-02")
    df <- tibble::tibble(flag = c(TRUE, FALSE, NA, TRUE), i = c(1L, NA, 3L, 4L), x = c(2, 0, NA, NaN),
                         s = c("a", "b", NA, "c"), d = as.Date("2026-01-01") + 0:3,
                         p = as.POSIXct("2026-01-01", tz = "America/New_York") + 0:3, q = berlin + 0:3,
                         f = factor(c("u", "v", "u", NA)))
    lazy <- ibex_tbl(df, fallback = "error")
    same <- function(verbs) {
        expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), as.data.frame(verbs(df)))
    }
    same(function(t) dplyr::mutate(t, a = fifelse(flag, i, x), b = fifelse(x > 1, "high", "low", "none"),
                                   c = fifelse(flag, x, i, na = 9L), e = fifelse(flag, i, NA),
                                   g = fifelse(no = -x, test = d > day, yes = x), h = fifelse(flag, 1L, NA, 2.5),
                                   j = data.table::fifelse(flag, x > 1, FALSE, na = TRUE),
                                   k = fifelse(flag, d, NA), l = fifelse(flag, NA, d, day), m = fifelse(flag, i, 0L, NULL)))
    same(function(t) dplyr::filter(t, fifelse(flag, x > 0, FALSE, TRUE)))
    same(function(t) dplyr::summarise(t, a = sum(fifelse(f == "u", i, 0L, 0L), na.rm = TRUE), .by = flag))

    # The first branch that is not a plain NA gives the time zone, set or not.
    zoned <- function(t) {
        dplyr::mutate(t, a = fifelse(flag, p, q), b = fifelse(flag, q, p), c = fifelse(flag, NA, q, p),
                      e = fifelse(flag, berlin, p), g = fifelse(flag, p, berlin), h = fifelse(flag, unzoned, p),
                      j = fifelse(flag, NA, unzoned, berlin), k = fifelse(is.na(q), NA, p))
    }
    old_tz <- Sys.getenv("TZ", NA)
    on.exit(if (is.na(old_tz)) Sys.unsetenv("TZ") else Sys.setenv(TZ = old_tz))
    Sys.setenv(TZ = "Asia/Tokyo")
    want <- zoned(df)
    got <- dplyr::collect(zoned(lazy))
    zone <- function(v) if (nzchar(attr(v, "tzone") %||% "")) attr(v, "tzone") else "Asia/Tokyo"
    for (name in setdiff(names(want), names(df))) {
        expect_equal(as.numeric(got[[name]]), as.numeric(want[[name]]), info = name)
        expect_identical(zone(got[[name]]), zone(want[[name]]), info = name)
    }

    refused <- rlang::exprs(
        fifelse(flag, d, p), fifelse(flag, p, NA, day), fifelse(flag, f, f), fifelse(flag, i, s),
        fifelse(flag, x, 1, "a"), fifelse(i, 1, 2), fifelse(TRUE, x, 0), fifelse(flag, x)
    )
    for (call in refused) {
        expect_error(dplyr::mutate(lazy, a = !!call), "Cannot translate `fifelse(", fixed = TRUE,
                     class = "ibex_translation_error")
    }
    fifelse <- function(test, yes, no) no
    expect_equal(dplyr::collect(dplyr::mutate(lazy, a = fifelse(flag, 1, 2)))$a, rep(2, nrow(df)))
})

test_that("mutate retains columns and places only new ones", {
    input <- tibble::tibble(g = c("b", "a", "b"), x = c(1, 2, 4), w = c(2, 3, 5),
                            spare = c(TRUE, FALSE, TRUE))
    rx <- ibex_tbl(input, fallback = "error")
    column <- "x"
    apply <- function(tbl, keep) {
        dplyr::mutate(tbl, y = .data[[column]] + sum(w), x = y + 1, z = y * 2,
                      .by = g, .keep = keep, .before = c(spare, x))
    }
    for (keep in c("all", "used", "unused", "none")) {
        got <- apply(rx, keep)
        expect_s3_class(got, "ibex_tbl")
        expect_identical(dplyr::group_vars(got), character())
        expect_equal(dplyr::collect(got), apply(input, keep))
    }
    place <- function(tbl) {
        tbl |>
            dplyr::group_by(g) |>
            dplyr::mutate(y = sum(w), .keep = "used", .after = c(spare, g))
    }
    expect_equal(dplyr::collect(place(rx)), place(input))
    expect_equal(dplyr::collect(dplyr::mutate(rx, y = x + 1, .after = y)),
                 dplyr::mutate(input, y = x + 1, .after = y))
    expect_error(dplyr::mutate(rx, y = x, .before = g, .after = g), "both")
    replay <- ibex_tbl(input, fallback = "collect")
    expect_equal(dplyr::mutate(replay, .keep = "none"), dplyr::mutate(input, .keep = "none"))
})

test_that("computed group keys are evaluated on the whole input in sequence", {
    input <- tibble::tibble(g = c("a", "a", "b", "b"), x = c(1, 2, 3, 10))
    rx <- ibex_tbl(input, fallback = "error")
    apply <- function(tbl, add) {
        tbl |>
            dplyr::group_by(g) |>
            dplyr::group_by(shifted = x + 1, bucket = shifted > mean(shifted, na.rm = TRUE),
                            x > 2, .add = add)
    }
    for (add in c(FALSE, TRUE)) {
        got <- apply(rx, add)
        expected <- apply(input, add)
        expect_s3_class(got, "ibex_tbl")
        expect_identical(dplyr::group_vars(got), dplyr::group_vars(expected))
        expect_equal(dplyr::collect(got), expected)
        expect_equal(dplyr::collect(dplyr::summarise(got, n = dplyr::n(), .groups = "drop")),
                     dplyr::summarise(expected, n = dplyr::n(), .groups = "drop"))
    }
    expect_equal(dplyr::collect(dplyr::group_by(rx, .data$g, alias = x)),
                 dplyr::group_by(input, .data$g, alias = x))
    expect_equal(dplyr::collect(dplyr::count(rx, bucket = x > 2)),
                 dplyr::count(input, bucket = x > 2))
    expect_equal(dplyr::collect(dplyr::add_count(rx, bucket = x > 2)),
                 dplyr::add_count(input, bucket = x > 2))
    missing <- tibble::tibble(x = c(1, 2, NaN, NA_real_))
    check_missing <- function(tbl) dplyr::group_by(tbl, direct = x > 1, computed = x + 1 > 2)
    expect_equal(dplyr::collect(check_missing(ibex_tbl(missing, fallback = "error"))),
                 check_missing(missing))
    replay <- ibex_tbl(input, fallback = "collect")
    expect_equal(dplyr::group_by(replay, bucket = factor(x, exclude = 1)),
                 dplyr::group_by(input, bucket = factor(x, exclude = 1)))
})

test_that("%in% takes a long list", {
    n <- 1000L
    df <- data.frame(i = seq_len(n), x = as.double(seq_len(n)), s = paste0("k", seq_len(n)),
                     d = as.Date("2000-01-01") + seq_len(n))
    df$f <- factor(df$s)
    df$i[3] <- NA
    df$x[4:5] <- c(NA, NaN)
    df$d[6] <- NA
    lazy <- ibex_tbl(df, fallback = "error")
    pick <- c(seq(2L, 20000L, by = 2L), NA)
    for (name in names(df)) {
        x <- as.name(name)
        wanted <- if (name %in% c("s", "f")) paste0("k", pick) else if (name == "d") as.Date("2000-01-01") + pick else pick
        same <- function(verbs) {
            expect_equal(as.data.frame(dplyr::collect(verbs(lazy))), verbs(df), ignore_attr = TRUE)
        }
        same(function(t) dplyr::filter(t, (!!x) %in% wanted))
        same(function(t) dplyr::filter(t, !((!!x) %in% wanted) | i == 8L))
        same(function(t) dplyr::mutate(t, a = (!!x) %in% wanted))
        # The list is passed as it is, not written out in the query.
        plan <- ibex_compile_plan(dplyr::filter(lazy, (!!x) %in% wanted))
        expect_length(plan$scalars, 1L)
        expect_lt(nchar(plan$code), 200L)
    }
})

test_that("a bound column keeps every value and what is missing", {
    session <- create_session()
    zone <- "UTC"
    data <- data.frame(
        number = c(1.5, NA, NaN, -0, Inf, 2^53),
        integer = c(1L, NA, -3L, 0L, .Machine$integer.max, 7L),
        flag = c(TRUE, NA, FALSE, TRUE, FALSE, NA),
        # Whole and fractional seconds, on both sides of 1970.
        time = as.POSIXct(c(1700000000, NA, 1700000000.25, -1.5, -86400, 0), origin = "1970-01-01", tz = zone),
        day = as.Date(c(20000, NA, -1, 0, 1, 2), origin = "1970-01-01"),
        whole_day = structure(c(20000L, NA, -1L, 0L, 1L, 2L), class = "Date")
    )
    data$row <- 1:6
    data$text <- c("b", "a", NA, "a", "", "\u00e9t\u00e9")
    data$level <- factor(c("x", NA, "\u00e9", "x", "x", "\u00e9"), levels = c("\u00e9", "unused", "x"))
    for (encoded in c(FALSE, TRUE)) {
        lazy <- ibex_tbl(data, session = session, categorical_strings = encoded)
        # A filter, so that the values come back from Ibex.
        got <- as.data.frame(dplyr::collect(dplyr::filter(lazy, row > 0L)))
        expect_identical(is.nan(got$number), is.nan(data$number))
        expect_identical(got$number, data$number)
        expect_identical(as.integer(got$integer), data$integer)
        expect_identical(got$flag, data$flag)
        expect_equal(as.numeric(got$time), as.numeric(data$time), tolerance = 0)
        expect_identical(as.numeric(got$day), as.numeric(data$day))
        expect_identical(as.numeric(got$whole_day), as.numeric(data$day))
        expect_identical(as.character(got$text), data$text)
        expect_identical(as.character(got$level), as.character(data$level))
        expect_s3_class(got$level, "factor")
    }
    expect_error(ibex_tbl(data.frame(t = as.POSIXct(1e300, tz = zone)), session = session),
                 "column 't' is out of range for Ibex Timestamp")
    expect_error(ibex_tbl(data.frame(d = as.Date(Inf)), session = session), "column 'd' must be finite")
})

test_that("a result's factors come from its codes, also of a part of a table", {
    session <- create_session()
    data <- data.frame(id = 1:5, level = factor(c("b", NA, "a", "b", "a")))
    lazy <- ibex_tbl(data, session = session)
    got <- dplyr::collect(dplyr::filter(lazy, id > 1L))
    expect_identical(as.character(got$level), c(NA, "a", "b", "a"))
    none <- dplyr::collect(dplyr::filter(lazy, id > 9L))
    expect_identical(nrow(none), 0L)
    expect_s3_class(none$level, "factor")
})

test_that("a plan's kept text stays that of its own steps", {
    local <- data.frame(g = c(1L, 1L, 2L), v = c(1, 2, 3))
    lazy <- ibex_tbl(local, fallback = "error")
    fresh <- function(x) {
        x$rendered <- NULL
        ibex_compile_plan(x)
    }
    limit <- 1
    base <- dplyr::filter(lazy, v > !!limit)
    # Two plans from one start, each with a value of its own.
    left <- dplyr::mutate(base, w = v * !!3)
    right <- dplyr::mutate(base, w = v * !!5)
    # A column named as a captured value is, so that the value takes another name.
    named <- dplyr::mutate(base, `__ibex_dplyr_scalar_0001` = v + 1)
    joined <- dplyr::left_join(dplyr::select(left, g, w), dplyr::summarise(right, m = max(w), .by = g), by = "g")
    for (plan in list(base, left, right, named, dplyr::filter(named, v < !!10), joined)) {
        kept <- ibex_compile_plan(plan)
        expect_identical(kept$code, fresh(plan)$code)
        expect_identical(kept$scalars, fresh(plan)$scalars)
    }
    expect_equal(dplyr::collect(left)$w, c(6, 9))
    expect_equal(dplyr::collect(right)$w, c(10, 15))
    expect_equal(dplyr::collect(dplyr::filter(named, v < !!3))$`__ibex_dplyr_scalar_0001`, 3)
    expect_equal(dplyr::collect(joined)$m, c(10, 15))
})

test_that("groups come in the order of dplyr", {
    input <- tibble::tibble(
        s = c("b", "a", NA, "C", "b", "", "a", "C"), x = c(2, NaN, NA, -1, NaN, 2, NA, -1), i = c(3L, NA, 1L, 2L, 3L, 1L, NA, 2L),
        b = c(TRUE, NA, FALSE, TRUE, FALSE, NA, TRUE, TRUE), d = as.Date("2026-01-01") + c(3, 1, NA, 2, 1, 0, 3, NA),
        f = factor(c("z", "y", NA, "w", "y", "z", "w", "w"), levels = c("z", "w", "q", "y")), v = 1:8 / 2
    )
    pick <- dplyr::pick
    for (keys in list("s", "x", "i", "b", "d", "f", c("f", "s"), c("b", "x"))) for (run in list(
        function(t) dplyr::group_by(t, pick(tidyselect::all_of(keys))) |> dplyr::summarise(m = mean(v), .groups = "keep"),
        function(t) dplyr::count(t, pick(tidyselect::all_of(keys))),
        function(t) dplyr::count(t, pick(tidyselect::all_of(keys)), sort = TRUE),
        function(t) dplyr::count(t, pick(tidyselect::all_of(keys))) |> dplyr::mutate(c = cumsum(n)) |> head(3),
        function(t) dplyr::group_by(t, pick(tidyselect::all_of(keys))) |> dplyr::reframe(m = max(v)),
        function(t) dplyr::summarise(t, m = mean(v), .by = tidyselect::all_of(keys))
    )) {
        expect_equal(as.data.frame(dplyr::collect(run(ibex_tbl(input, fallback = "error")))), as.data.frame(run(input)),
                     info = paste(keys, collapse = " "))
    }
    # A field may take the name of a key, by which the groups are still sorted.
    for (run in list(function(t) dplyr::group_by(t, f) |> dplyr::summarise(f = mean(v)),
                     function(t) dplyr::group_by(t, i, s) |> dplyr::summarise(i = max(v), n = dplyr::n(), .groups = "drop"))) {
        expect_equal(as.data.frame(dplyr::collect(suppressMessages(run(ibex_tbl(input))))), as.data.frame(run(input)))
    }
    # Also where R computes the key.
    kind <- function(v) vapply(v, function(e) if (e > 2) "a" else "b", "")
    counted <- function(t) dplyr::count(t, k = kind(v))
    expect_equal(dplyr::collect(suppressMessages(counted(ibex_tbl(input)))), counted(input))
})
