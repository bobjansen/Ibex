# SPDX-License-Identifier: Apache-2.0

compare_native_syntax <- function(input, run, query, convert = identity) {
    expected <- convert(run(input))
    lazy <- run(ibex_tbl(input, fallback = "error"))
    expect_s3_class(lazy, "ibex_tbl")
    expect_output(dplyr::show_query(lazy), query)
    expect_identical(dplyr::collect(lazy), expected)
}

capture_join_warnings <- function(expr) {
    messages <- character()
    value <- withCallingHandlers(expr, dplyr_warning_join = function(warning) {
        messages <<- c(messages, gsub("[[:space:]]+", " ", conditionMessage(warning)))
        invokeRestart("muffleWarning")
    })
    list(value = value, messages = messages)
}

test_that("reducers use the R empty and all-missing defaults for doubles", {
    for (x in list(numeric(), c(NA_real_, NaN), c(NA_real_, NaN, 3, 1))) {
        compare_native_syntax(tibble::tibble(x = x), function(data) {
            suppressWarnings(dplyr::summarise(
                data, total = sum(x, na.rm = TRUE), avg = mean(x, na.rm = TRUE),
                lo = min(x, na.rm = TRUE), hi = max(x, na.rm = TRUE)
            ))
        }, "null_if_nan.*default = 0.0 / 0.0")
    }
    compare_native_syntax(tibble::tibble(x = c(1, NaN, 2)), function(data) {
        dplyr::summarise(data, total = sum(x), avg = mean(x), lo = min(x), hi = max(x))
    }, "case")
})

test_that("reducers count logical values as zero and one", {
    input <- tibble::tibble(g = c("b", "a", "b", "a", "b"), x = c(4, 1, NA, 3, 2),
                            flag = c(TRUE, FALSE, TRUE, TRUE, FALSE))
    as_doubles <- function(data) dplyr::mutate(data, dplyr::across(dplyr::where(is.integer), as.double))
    compare_native_syntax(input, function(data) {
        dplyr::summarise(data, over = sum(x > 1, na.rm = TRUE), share = mean(x > 1, na.rm = TRUE),
                         missing = sum(is.na(x)), flags = sum(flag), lo = min(flag),
                         hi = max(flag))
    }, "sum\\(Int64\\(", as_doubles)
    spread <- dplyr::summarise(ibex_tbl(input, fallback = "error"), s = sd(flag))
    expect_equal(dplyr::collect(spread)$s, stats::sd(input$flag))
    compare_native_syntax(input, function(data) {
        dplyr::summarise(data, over = sum(x > 1, na.rm = TRUE), share = mean(flag), .by = g) |>
            dplyr::arrange(g)
    }, "by", as_doubles)
    compare_native_syntax(input, function(data) dplyr::mutate(data, n = sum(flag), .by = g),
                          "sum.*by", as_doubles)
    compare_native_syntax(input, function(data) dplyr::filter(data, mean(flag) > 0.5, .by = g),
                          "mean")
    compare_native_syntax(input[0, ], function(data) {
        dplyr::summarise(data, n = sum(flag), share = mean(flag))
    }, "Int64", as_doubles)
})

test_that("reducers decline types the core cannot reduce before execution", {
    input <- tibble::tibble(flag = c(TRUE, FALSE, TRUE), day = as.Date("2026-01-01") + 0:2)
    for (run in list(
        function(data) dplyr::summarise(data, m = median(flag)),
        function(data) dplyr::summarise(data, m = mean(day)),
        function(data) dplyr::summarise(data, m = median(day)),
        function(data) dplyr::summarise(data, m = sd(day))
    )) {
        expect_error(run(ibex_tbl(input, fallback = "error")), class = "ibex_translation_error")
        expect_identical(run(ibex_tbl(input, fallback = "collect")), run(input))
    }
})

test_that("grouped mutate broadcasts reductions while preserving encounter order", {
    input <- tibble::tibble(g = c("b", "a", "b", "a", "c"), x = c(1, 2, 4, 8, 3))
    for (data in list(input, input[0, ])) {
        compare_native_syntax(data, function(x) {
            dplyr::mutate(x, centered = x - mean(x), .by = g)
        }, "mean.*by")
    }
})

test_that("every predicate sees the original rows and helpers do not leak", {
    input <- tibble::tibble(
        g = c("b", "a", "b", "a", "b", "a"),
        x = c(1, 2, 4, 8, 100, 8),
        `__ibex_filter_0001` = rep("user", 6)
    )
    compare_native_syntax(input, function(x) dplyr::filter(x, x < 10, x > mean(x), .by = g),
                          "__ibex_filter_0002.*select")
    compare_native_syntax(input, function(x) dplyr::filter(x, x < 50, x > mean(x)),
                          "update.*filter.*select")
    compare_native_syntax(input, function(x) {
        dplyr::group_by(x, g) |> dplyr::filter(x >= mean(x), x < 90)
    }, "mean.*by")
})

test_that("missing-value predicates distinguish NA and NaN like R", {
    input <- tibble::tibble(
        g = c("b", "a", "a", "b", "a", "b"),
        x = c(NA_real_, NaN, 0, NaN, Inf, -Inf),
        label = c("a", NA_character_, "c", "d", "e", "f")
    )
    for (data in list(input, input[0, ])) {
        compare_native_syntax(data, function(x) {
            dplyr::mutate(x, missing = is.na(x), nan = is.nan(x),
                          non_nan = !is.nan(x), label_nan = is.nan(label))
        }, "is_null.*is_nan.*coalesce")
        compare_native_syntax(data, function(x) {
            dplyr::filter(x, is.na(x), .by = g)
        }, "is_null.*is_nan")
        compare_native_syntax(data, function(x) {
            dplyr::filter(x, !is.nan(x))
        }, "coalesce.*is_nan")
    }
    finite <- tibble::tibble(g = c("b", "a", "a", "b", "b"), x = c(NA, NaN, 1, 2, 4))
    compare_native_syntax(finite, function(x) {
        dplyr::filter(x, !is.na(x)) |> dplyr::summarise(avg = mean(x), .by = g)
    }, "is_null.*is_nan.*mean")
    compare_native_syntax(input, function(x) {
        dplyr::mutate(x, missing = is.na(x), nan = is.nan(x)) |>
            dplyr::group_by(missing, nan) |>
            dplyr::slice_tail(n = 1L)
    }, "is_null.*is_nan.*tail")
})

test_that("membership is total and matches NA and NaN separately", {
    input <- tibble::tibble(
        g = c("b", "a", "a", "b", "a", "b"),
        x = c(NA_real_, NaN, 0, 1, Inf, -Inf),
        label = c("NA", NA_character_, "NaN", "a", "b", "c"),
        flag = c(TRUE, NA, FALSE, TRUE, NA, FALSE)
    )
    choices <- c(NA_real_, NaN, 1)
    for (data in list(input, input[0, ])) {
        compare_native_syntax(data, function(x) {
            dplyr::mutate(x,
                          no_missing = x %in% c(0, Inf),
                          with_na = x %in% c(1, NA_real_),
                          with_nan = x %in% c(0, NaN),
                          with_both = x %in% choices,
                          only_na = x %in% NA_real_,
                          only_nan = x %in% NaN,
                          empty = x %in% numeric(0),
                          missing_label = label %in% c("NA", "NaN", NA_character_),
                          logical_match = flag %in% c(TRUE, NA),
                          logical_numeric = flag %in% c(0, 2, NaN, NA))
        }, "is_null.*is_nan")
        compare_native_syntax(data, function(x) {
            dplyr::filter(x, !(x %in% c(NaN, -Inf)), .by = g)
        }, "is_null.*is_nan")
    }
    compare_native_syntax(input, function(x) {
        dplyr::filter(x, x %in% c(0, 1)) |> dplyr::summarise(avg = mean(x), .by = g)
    }, "is_null.*mean")
    compare_native_syntax(input, function(x) {
        dplyr::mutate(x, member = x %in% c(NA_real_, NaN, 1)) |>
            dplyr::group_by(member) |> dplyr::slice_tail(n = 1L)
    }, "is_null.*is_nan.*tail")
})

test_that("rank filters use ties and original rows with NA and NaN", {
    input <- tibble::tibble(id = letters[1:6], score = c(1, 1, 2, 3, NaN, NA_real_))
    compare_native_syntax(input, function(x) {
        dplyr::filter(x, id != "a", dplyr::min_rank(score) <= 2L)
    }, "rank.*method = min")
    compare_native_syntax(input, function(x) {
        dplyr::mutate(x, pct = dplyr::cume_dist(score))
    }, "rank.*count")
})

test_that("grouped rank filters preserve ties, missing values and encounter order", {
    input <- tibble::tibble(
        id = letters[1:12],
        g = rep(c("b", "a", NA_character_), 4),
        score = c(9, 2, NaN, 9, 7, NA, 4, NaN, 3, 10, NA, 3)
    )
    for (data in list(input, input[0, ])) {
        compare_native_syntax(data, function(x) {
            dplyr::filter(x, id != "j", dplyr::min_rank(dplyr::desc(score)) <= 2L,
                          .by = g)
        }, "rank.*ascending = false.*by")
        compare_native_syntax(data, function(x) {
            dplyr::group_by(x, g) |>
                dplyr::filter(dplyr::dense_rank(score) <= 2L, score >= mean(score, na.rm = TRUE))
        }, "rank.*mean.*by")
        compare_native_syntax(data, function(x) {
            dplyr::filter(x, dplyr::cume_dist(score) <= 0.75, .by = g)
        }, "rank.*count.*by")
    }
})

test_that("lag and lead broadcast within groups and accept typed scalar defaults", {
    input <- tibble::tibble(g = c("b", "a", "b", "c", "a"), x = c(2, 4, 2, NA_real_, 5))
    for (data in list(input, input[0, ])) {
        compare_native_syntax(data, function(x) {
            dplyr::mutate(
                x, before = dplyr::lag(x, default = -1),
                after = dplyr::lead(x, n = 2L, default = NA_real_), .by = g
            )
        }, "lag.*default.*lead.*2, default = null")
    }
})

test_that("ordered shifts restore input order and keep missing keys stable", {
    input <- tibble::tibble(
        g = c("b", "a", "b", "b", "a", "a", "b", "c", "a"),
        x = c(4, 3, 5, NA_real_, 1, 2, 8, 9, 6),
        time = c(NA_real_, 1, NaN, 0, NA, 1, -Inf, 1, NaN),
        label = c("z", "z", "a", "ä", NA, "A", "A", "c", "a"),
        `__ibex_shift_order_0001` = as.double(seq_len(9L))
    )
    for (data in list(input, input[0, ])) {
        compare_native_syntax(data, function(x) {
            dplyr::mutate(
                x,
                `__ibex_shift_0001` = dplyr::lag(x, order_by = time, default = -1),
                x = dplyr::lead(x, n = 2L, order_by = label, default = 0) +
                    dplyr::lag(x, order_by = time, default = 0) +
                    dplyr::lag(x, default = 0),
                check = dplyr::lag(x, order_by = time),
                .by = g
            )
        }, "cumsum.*null_if_nan.*order.*lag.*order.*select")
        compare_native_syntax(data, function(x) {
            dplyr::group_by(x, g) |>
                dplyr::transmute(before = dplyr::lag(x, order_by = time))
        }, "order.*lag.*by.*order.*select")
    }
    compare_native_syntax(input, function(x) {
        dplyr::arrange(x, label) |> dplyr::mutate(after = dplyr::lead(x, order_by = time))
    }, "order.*lead.*order.*select")
})

test_that("ordered shifts accept logical and temporal keys and earlier mutate fields", {
    input <- tibble::tibble(
        value = c(3, 5, 4, 2),
        date = as.Date(c(2, 1, 1, NA), origin = "1970-01-01"),
        timestamp = as.POSIXct(c(3, 1, 2, NA), origin = "1970-01-01", tz = "UTC")
    )
    compare_native_syntax(input, function(x) {
        dplyr::mutate(x, key = value > 3, logical_shift = dplyr::lag(value, order_by = key),
                      date_shift = dplyr::lead(value, order_by = .data$date),
                      time_shift = dplyr::lag(value, order_by = timestamp, n = 0L))
    }, "order.*lag.*order.*lead.*order.*lag")
})

test_that("tail uses encounter order, clips counts and preserves zero-column height", {
    input <- tibble::tibble(x = c(3, NA, 1, 2))
    for (data in list(input, input[0, ], tibble::tibble(.rows = 4))) {
        for (n in c(0L, 2L, 8L)) {
            compare_native_syntax(data, function(x) dplyr::slice_tail(x, n = n), "\\[tail")
        }
    }
})

test_that("grouped head and tail use dplyr's group order and retain row order within groups", {
    input <- tibble::tibble(
        g = c("b", "a", "b", "a", "b", "b", "a", "b", "ä"),
        h = c(NA_real_, 1, NaN, 1, NA, NaN, 1, NA, 0),
        `__ibex_slice_0001` = letters[1:9]
    )
    for (slice in list(dplyr::slice_head, dplyr::slice_tail)) {
        for (n in c(1L, 2L, 9L)) {
            compare_native_syntax(input, function(x) {
                dplyr::group_by(x, g, h) |> slice(n = n)
            }, "by.*order")
            compare_native_syntax(input, function(x) {
                slice(x, n = n, by = c(g, h))
            }, if (n == 1L && identical(slice, dplyr::slice_head)) "head 1, by" else "by.*order.*select")
        }
        compare_native_syntax(input[0, ], function(x) slice(x, by = g), "(head|tail) 1.*by")
        compare_native_syntax(input, function(x) slice(x, n = 0, by = g), "(head|tail) 0")
    }
})

test_that("filtering join_by equality preserves order, grouping and missing key rules", {
    input <- tibble::tibble(k = c("c", NA, "b", "a", "b"), v = c(4, 3, 2, 1, 0))
    right <- tibble::tibble(key = c("b", "b", NA))
    for (match in c("na", "never")) {
        compare_native_syntax(input, function(x) {
            dplyr::group_by(x, k) |>
                dplyr::semi_join(right, by = dplyr::join_by(k == key), na_matches = match)
        }, "semi join.*on")
    }
})

test_that("unsupported variants replay the current verb under each fallback policy", {
    input <- tibble::tibble(g = c("a", "b", "a"), x = c(2, 1, 6))
    operations <- list(
        function(x) dplyr::slice_tail(x, prop = .5),
        function(x) dplyr::filter(x, x %in% c("2", NA_character_)),
        function(x) dplyr::mutate(x, shifted = dplyr::lag(x, order_by = dplyr::desc(g))),
        function(x) dplyr::mutate(x, g = "all", shifted = dplyr::lag(x, order_by = x), .by = g),
        function(x) dplyr::semi_join(x, tibble::tibble(y = c(2, 3)), by = dplyr::join_by(x < y))
    )
    for (run in operations) {
        local <- dplyr::filter(input, x > 1)
        source <- function(policy) {
            dplyr::filter(ibex_tbl(input, fallback = policy), x > 1)
        }
        expect_error(run(source("error")), class = "ibex_translation_error")
        expect_warning(result <- run(source("warn")), class = "ibex_fallback_warning")
        expect_identical(result, run(local))
        expect_no_warning(result <- run(source("collect")))
        expect_identical(result, run(local))
    }
})

test_that("first and last use typed defaults when no values remain", {
    for (x in list(character(), NA_character_, c(NA_character_, "mid", "end", NA_character_))) {
        compare_native_syntax(tibble::tibble(x = x), function(data) {
            dplyr::summarise(data, first = dplyr::first(x, default = "empty", na_rm = TRUE),
                             last = dplyr::last(x, default = "empty", na_rm = TRUE))
        }, "first.*default.*<character>.*last.*default")
    }
})

test_that("mutating join_by reports implicit multiplicity and honors explicit many-to-many", {
    skip_if(utils::packageVersion("dplyr") < "1.1.4")
    left <- tibble::tibble(key = c("b", "b", "a"), x = c(3, 2, 1))
    right <- tibble::tibble(key = c("b", "b"), y = c(9, 8))
    by <- dplyr::join_by(key)
    expect_warning(local <- dplyr::left_join(left, right, by = by), "many-to-many")
    expect_no_warning(explicit <- dplyr::left_join(left, right, by = by, relationship = "many-to-many"))
    expect_identical(explicit, local)
    expect_no_warning(lazy <- dplyr::left_join(ibex_tbl(left, fallback = "error"), right, by = by))
    expect_s3_class(lazy, "ibex_tbl")
    expect_warning(observed <- dplyr::collect(lazy), "many-to-many",
                   class = "dplyr_warning_join_relationship_many_to_many")
    expect_identical(observed, local)
    expect_no_warning(
        native <- dplyr::left_join(ibex_tbl(left, fallback = "error"), right,
                                  by = by, relationship = "many-to-many")
    )
    expect_s3_class(native, "ibex_tbl")
    expect_no_warning(result <- dplyr::collect(native))
    expect_identical(result, explicit)
})

test_that("explicit many-to-many equality joins preserve pair order and grouping", {
    skip_if(utils::packageVersion("dplyr") < "1.1.4")
    left <- tibble::tibble(
        key = c("b", NA, "a", "b", "left"), value = c(2, 1, 5, 4, 3),
        `__ibex_join_row_0001` = letters[1:5]
    )
    right <- tibble::tibble(
        id = c("b", "right", NA, "a", "b"), value = c(6, 9, 8, 7, 5),
        `__ibex_join_row_0002` = letters[6:10]
    )
    run <- function(x, y, join, match) {
        x <- dplyr::filter(x, value > 0) |>
            dplyr::arrange(dplyr::desc(value)) |>
            dplyr::group_by(key, value)
        y <- dplyr::filter(y, value > 4) |> dplyr::arrange(value)
        join(x, y, by = dplyr::join_by(key == id), na_matches = match,
             suffix = c(".left", ".right"), relationship = "many-to-many")
    }
    for (join in list(dplyr::inner_join, dplyr::left_join, dplyr::right_join, dplyr::full_join)) {
        for (match in c("na", "never")) {
            expected <- run(left, right, join, match)
            x <- ibex_tbl(left, fallback = "error")
            y <- ibex_tbl(right, session = x$session, fallback = "error")
            lazy <- run(x, y, join, match)
            expect_s3_class(lazy, "ibex_tbl")
            expect_output(dplyr::show_query(lazy), "cumsum.*join.*cumsum.*order.*select")
            expect_identical(dplyr::collect(lazy), expected)
        }
    }

    for (data in list(left[0, ], left)) {
        for (peer in list(right[0, ], right)) {
            expected <- run(data, peer, dplyr::full_join, "na")
            native <- run(ibex_tbl(data, fallback = "error"), peer, dplyr::full_join, "na")
            expect_identical(dplyr::collect(native), expected)
        }
    }
})

test_that("new mutating join shapes keep unsupported coercion and suffixes at the verb boundary", {
    skip_if(utils::packageVersion("dplyr") < "1.1.4")
    left <- tibble::tibble(k = "a", value = 2, value.x = 4)
    right <- tibble::tibble(k = "a", value = 3)
    run <- function(x) dplyr::left_join(x, right, by = dplyr::join_by(k), relationship = "many-to-many")
    expect_error(run(ibex_tbl(left, fallback = "error")), class = "ibex_translation_error")
    expect_warning(observed <- run(ibex_tbl(left, fallback = "warn")), class = "ibex_fallback_warning")
    expect_identical(observed, run(left))
    expect_no_warning(observed <- run(ibex_tbl(left, fallback = "collect")))
    expect_identical(observed, run(left))

    # An integer key and a decimal one give a decimal key.
    run <- function(x) dplyr::inner_join(x, tibble::tibble(k = c(1, 2.5)), by = dplyr::join_by(k),
                                         na_matches = "never", relationship = "many-to-many")
    expect_identical(dplyr::collect(run(ibex_tbl(tibble::tibble(k = 1:2), fallback = "error"))),
                     run(tibble::tibble(k = 1:2)))
})

test_that("an ordered full join drops the TimeFrame index when right-only rows pad it", {
    skip_if(utils::packageVersion("dplyr") < "1.1.4")
    input <- tibble::tibble(
        timestamp = as.POSIXct(c(4, 1, 3), origin = "1970-01-01", tz = "UTC"),
        k = c("b", "a", "b")
    )
    right <- tibble::tibble(k = c("b", "c"), y = c(4, 9))
    run <- function(x) {
        dplyr::full_join(x, right, by = dplyr::join_by(k), relationship = "many-to-many")
    }
    source <- as_timeframe(ibex_tbl(input, fallback = "error"), timestamp)
    native <- run(source)
    expect_s3_class(native, "ibex_tbl")
    expect_null(native$time_index)
    expect_identical(dplyr::collect(native), run(dplyr::arrange(input, timestamp)))
})

test_that("default left join_by stays native with unique local composite keys", {
    left <- tibble::tibble(
        key = c("b", "a", "b", "missing", NA_character_),
        region = c("south", "north", "south", "north", "north"),
        value = c(1, 2, 3, 4, 5)
    )
    right <- tibble::tibble(
        id = c("b", NA_character_, "b", "a"),
        zone = c("north", "north", "south", "north"),
        value = c(10, 20, 30, 40)
    )
    run <- function(x, y, matches) {
        dplyr::group_by(x, region) |>
            dplyr::left_join(y, by = dplyr::join_by(key == id, region == zone),
                             na_matches = matches)
    }
    for (matches in c("na", "never")) {
        for (peer in list(right, right[0, ])) {
            expected <- run(left, peer, matches)
            lazy <- run(ibex_tbl(left, fallback = "error"), peer, matches)
            expect_s3_class(lazy, "ibex_tbl")
            expect_output(dplyr::show_query(lazy), "cumsum.*left join.*on.*order.*select")
            expect_identical(dplyr::collect(lazy), expected)
        }
    }

    # Repeated missing tuples cannot match under na_matches = "never".
    peer <- rbind(right, right[2L, ])
    native <- run(ibex_tbl(left, fallback = "error"), peer, "never")
    expect_s3_class(native, "ibex_tbl")
    expect_identical(dplyr::collect(native), run(left, peer, "never"))
    native <- run(ibex_tbl(left, fallback = "error"), peer, "na")
    expect_s3_class(native, "ibex_tbl")
    observed <- capture_join_warnings(dplyr::collect(native))
    expected <- capture_join_warnings(run(left, peer, "na"))
    expect_identical(observed, expected)
})

test_that("default left join_by uses uniqueness proved by an unevaluated right plan", {
    left <- tibble::tibble(k = c("b", "a", "b", "missing"))
    right <- tibble::tibble(key = c("b", "a", "b"), v = c(1, 2, 3))
    right_branch <- function(x) {
        dplyr::distinct(x, key) |>
            dplyr::rename(k = key) |>
            dplyr::filter(k != "unused") |>
            dplyr::select(k)
    }
    join <- function(x, y) dplyr::left_join(x, y, by = dplyr::join_by(k))
    x <- ibex_tbl(left, fallback = "error")
    y <- ibex_tbl(right, session = x$session, fallback = "error")
    native <- join(x, right_branch(y))
    expect_s3_class(native, "ibex_tbl")
    expect_output(dplyr::show_query(native), "left join.*distinct")
    expect_identical(dplyr::collect(native), join(left, right_branch(right)))

    aggregate <- function(x) dplyr::summarise(x, total = sum(v), .by = key)
    join_mapped <- function(x, y) dplyr::left_join(x, y, by = dplyr::join_by(k == key))
    native <- join_mapped(x, aggregate(y))
    expect_s3_class(native, "ibex_tbl")
    expect_identical(dplyr::collect(native), join_mapped(left, aggregate(right)))

    # Replacing a key after deduplication invalidates the uniqueness proof.
    changed <- function(x) dplyr::mutate(right_branch(x), k = "b")
    for (run in list(
        function(x, y) join(x, changed(y)),
        join_mapped
    )) {
        native <- run(x, y)
        expect_s3_class(native, "ibex_tbl")
        expect_identical(capture_join_warnings(dplyr::collect(native)),
                         capture_join_warnings(run(left, right)))
    }
})


test_that("default left join_by diagnoses actual matches at execution", {
    fixtures <- list(
        list(x = c("b", "a", "missing"), y = c("b", "b", "z")),
        list(x = c("b", "b", "a"), y = c("b", "a", "a")),
        list(x = c("b", "a"), y = c("z", "z")),
        list(x = c(NA, NA, "a"), y = c(NA, NA, "a")),
        list(x = character(), y = c("b", "b"))
    )
    for (fixture in fixtures) {
        left <- tibble::tibble(k = fixture$x, row = as.double(seq_along(fixture$x)))
        right <- tibble::tibble(k = fixture$y, value = as.double(seq_along(fixture$y)))
        for (matches in c("na", "never")) {
            run <- function(x) dplyr::left_join(x, right, by = dplyr::join_by(k), na_matches = matches)
            expected <- capture_join_warnings(run(left))
            expect_no_warning(native <- run(ibex_tbl(left, fallback = "error")))
            expect_s3_class(native, "ibex_tbl")
            expect_identical(capture_join_warnings(dplyr::collect(native)), expected)
        }
    }

    left <- tibble::tibble(k = c("b", "a", "b"))
    right <- tibble::tibble(k = c("b", "b", "a"), value = c(1, 2, 3))
    run <- function(x) dplyr::left_join(x, right, by = dplyr::join_by(k), multiple = "all")
    native <- run(ibex_tbl(left, fallback = "error"))
    expect_identical(capture_join_warnings(dplyr::collect(native)), capture_join_warnings(run(left)))
})

test_that("join warnings survive downstream pruning and compute detaches its result", {
    left <- tibble::tibble(k = c("b", "b", "a"))
    right <- tibble::tibble(k = c("b", "b", "a"), value = c(1, 2, 3))
    run <- function(x) dplyr::left_join(x, right, by = dplyr::join_by(k))
    expected <- capture_join_warnings(run(left))
    query <- run(ibex_tbl(left, fallback = "error"))
    expect_no_warning(invisible(capture.output(dplyr::show_query(query))))
    pruned <- query |> dplyr::filter(k == "a") |> dplyr::select(k)
    expect_identical(capture_join_warnings(dplyr::collect(pruned)),
                     list(value = tibble::tibble(k = "a"), messages = expected$messages))
    empty <- dplyr::slice_head(query, n = 0L)
    expect_identical(capture_join_warnings(dplyr::collect(empty)),
                     list(value = expected$value[0, ], messages = expected$messages))

    computed <- capture_join_warnings(dplyr::compute(query))
    expect_identical(computed$messages, expected$messages)
    expect_no_warning(result <- dplyr::collect(computed$value))
    expect_identical(result, expected$value)

    # Reusing a branch in the same execution reuses the observed join.
    reused <- dplyr::semi_join(query, query, by = dplyr::join_by(k))
    expect_identical(capture_join_warnings(dplyr::collect(reused)), expected)
})

test_that("join diagnostics release their temporary binding even if a warning stops collection", {
    left <- tibble::tibble(k = c("b", "b"))
    right <- tibble::tibble(k = c("b", "b"), v = c(1, 2))
    x <- ibex_tbl(left, fallback = "error")
    native <- dplyr::left_join(x, right, by = dplyr::join_by(k))
    binding <- sprintf("__ibex_dplyr_observed_join_%08d", ibex:::ibex_dplyr_state$binding_id + 1L)
    expect_error(
        withCallingHandlers(dplyr::collect(native), dplyr_warning_join = function(warning) {
            stop("Stopped during join warning")
        }),
        "Stopped during join warning"
    )
    expect_error(session_table_schema(x$session, binding), "no table binding")
    expect_length(capture_join_warnings(dplyr::collect(native))$messages, 1L)
})

test_that("native first and last use right encounter order and preserve left output order", {
    left <- tibble::tibble(
        key = c("b", "missing", "b", "a", NA),
        group = c("x", "x", "x", "x", "y"),
        value = c(4, 2, 1, 5, 3),
        `__ibex_join_row_0001` = letters[1:5]
    )
    right <- tibble::tibble(
        id = c("b", "b", "a", NA, "b", NA, "b"),
        bucket = c("x", "x", "x", "y", "x", "y", "unused"),
        value = c(9, 2, 4, 7, 9, 7, 0),
        tag = letters[1:7],
        `__ibex_join_row_0002` = letters[8:14]
    )
    run <- function(x, y, join, multiple, matches) {
        x <- dplyr::arrange(x, value) |> dplyr::group_by(group)
        y <- dplyr::arrange(y, value)
        join(x, y, by = dplyr::join_by(key == id, group == bucket),
             multiple = multiple, na_matches = matches, suffix = c(".left", ".right"))
    }
    for (join in list(dplyr::inner_join, dplyr::left_join)) {
        for (multiple in c("first", "last")) {
            for (matches in c("na", "never")) {
                x <- ibex_tbl(left, fallback = "error")
                y <- ibex_tbl(right, session = x$session, fallback = "error")
                expect_no_warning(expected <- run(left, right, join, multiple, matches))
                expect_no_warning(lazy <- run(x, y, join, multiple, matches))
                expect_s3_class(lazy, "ibex_tbl")
                expect_output(dplyr::show_query(lazy), paste("take", multiple))
                expect_no_warning(result <- dplyr::collect(lazy))
                expect_identical(result, expected)
            }
        }
    }
})

test_that("native first and last support empty inputs and character keys", {
    left <- tibble::tibble(id = c("b", "b", "a"), label = c("x", "y", "z"))
    right <- tibble::tibble(key = c("b", "b", "c"), value = c(9, 8, 7))
    for (join in list(dplyr::inner_join, dplyr::left_join)) {
        for (multiple in c("first", "last")) {
            for (x in list(left, left[0, ])) {
                for (y in list(right, right[0, ])) {
                    run <- function(input) join(input, y, by = c(id = "key"), multiple = multiple)
                    native <- run(ibex_tbl(x, fallback = "error"))
                    expect_s3_class(native, "ibex_tbl")
                    expect_identical(dplyr::collect(native), run(x))
                }
            }
        }
    }
    if (utils::packageVersion("dplyr") >= "1.1.4") {
        run <- function(x) dplyr::left_join(x, right, by = dplyr::join_by(id == key),
                                           multiple = "last", relationship = "many-to-many")
        native <- run(ibex_tbl(left, fallback = "error"))
        expect_s3_class(native, "ibex_tbl")
        expect_identical(dplyr::collect(native), run(left))
    }
})

test_that("unsupported match selection keeps all three fallback policies", {
    left <- tibble::tibble(k = c("b", "a"))
    right <- tibble::tibble(k = c("b", "b"), v = c(1, 2))
    run <- function(x) dplyr::right_join(x, right, by = dplyr::join_by(k), multiple = "last")
    expected <- run(left)
    expect_error(run(ibex_tbl(left, fallback = "error")), class = "ibex_translation_error")
    expect_warning(observed <- run(ibex_tbl(left, fallback = "warn")), class = "ibex_fallback_warning")
    expect_identical(observed, expected)
    expect_no_warning(observed <- run(ibex_tbl(left, fallback = "collect")))
    expect_identical(observed, expected)
})

test_that("a downstream predicate cannot change which match first or last selects", {
    left <- tibble::tibble(k = c("b", "b", "a"))
    right <- tibble::tibble(k = c("b", "b", "a"), value = c(1, 2, 3))
    for (multiple in c("first", "last")) {
        run <- function(x) {
            dplyr::left_join(x, right, by = dplyr::join_by(k), multiple = multiple) |>
                dplyr::filter(value == 2)
        }
        expect_identical(dplyr::collect(run(ibex_tbl(left, fallback = "error"))), run(left))
    }
})

test_that("native inequality joins handle compound predicates and missing pairs", {
    left <- tibble::tibble(
        group = c("b", "a", "a", "a", "a", NA),
        time = c(2, 4, NaN, NA, 1, 2),
        label = letters[1:6],
        `__ibex_join_col_0001` = rep("user", 6)
    )
    right <- tibble::tibble(
        key = c("b", "a", "a", "a", "a", NA),
        time = c(1, 3, NaN, NA, 4, 1),
        endpoint = c(3, 5, NaN, NA, 5, 3),
        label = letters[7:12]
    )
    clauses <- list(
        dplyr::join_by(group == key, time >= time),
        dplyr::join_by(group == key, time > time),
        dplyr::join_by(group == key, between(time, time, endpoint))
    )
    for (join in list(dplyr::inner_join, dplyr::left_join)) {
        for (by in clauses) {
            for (matches in c("na", "never")) {
                run <- function(x) {
                    dplyr::group_by(x, group, label) |>
                        join(right, by = by, na_matches = matches, suffix = c(".l", ".r"))
                }
                lazy <- run(ibex_tbl(left, fallback = "error"))
                expect_s3_class(lazy, "ibex_tbl")
                expect_output(dplyr::show_query(lazy), "on .*left.*right")
                expect_identical(capture_join_warnings(dplyr::collect(lazy)),
                                 capture_join_warnings(run(left)))
            }
        }
    }
})

test_that("native rolling joins retain all ties in both directions", {
    left <- tibble::tibble(
        g = c("b", "a", "a", "a", "a", "b", "absent"),
        time = c(2, 2, NaN, NA, 0, 3, 4),
        tag = letters[1:7]
    )
    right <- tibble::tibble(
        g = c("a", "b", "a", "a", "a", "a", "b", "a", "a"),
        time = c(0, 3, 2, 1, 2, NA, 3, NaN, 3),
        id = letters[8:16]
    )
    clauses <- list(
        dplyr::join_by(g, closest(time >= time)),
        dplyr::join_by(g, closest(time > time)),
        dplyr::join_by(g, closest(time <= time)),
        dplyr::join_by(g, closest(time < time))
    )
    for (join in list(dplyr::inner_join, dplyr::left_join)) {
        for (by in clauses) {
            for (matches in c("na", "never")) {
                run <- function(x, y) join(x, y, by = by, na_matches = matches)
                x <- ibex_tbl(left, fallback = "error")
                y <- ibex_tbl(right, session = x$session, fallback = "error")
                expect_no_warning(lazy <- run(x, y))
                expect_s3_class(lazy, "ibex_tbl")
                expect_output(dplyr::show_query(lazy), "rank.*method = min")
                expect_identical(capture_join_warnings(dplyr::collect(lazy)),
                                 capture_join_warnings(run(left, right)))
            }
        }
    }
})

test_that("rolling joins support temporal keys and decide closest before downstream filters", {
    left <- tibble::tibble(day = as.Date("2024-01-01") + c(4, 0, 3))
    right <- tibble::tibble(start = as.Date("2024-01-01") + c(1, 3, 3),
                           label = c("older", "recent", "tie"))
    run <- function(x, y) {
        dplyr::left_join(x, y, by = dplyr::join_by(closest(day >= start)),
                         multiple = "all") |>
            dplyr::filter(label != "recent")
    }
    for (peer in list(right, right[0, ])) {
        lazy <- run(ibex_tbl(left, fallback = "error"), peer)
        expect_s3_class(lazy, "ibex_tbl")
        expect_identical(dplyr::collect(lazy), run(left, peer))
    }
})

test_that("unsupported inequality options still use the configured verb fallback", {
    left <- tibble::tibble(time = c(2, 3))
    right <- tibble::tibble(time = c(2, 1), value = c(8, 7))
    run <- function(x) dplyr::left_join(x, right, by = dplyr::join_by(time >= time), multiple = "first")
    expect_error(run(ibex_tbl(left, fallback = "error")), class = "ibex_translation_error")
    expect_warning(observed <- run(ibex_tbl(left, fallback = "warn")), class = "ibex_fallback_warning")
    expect_identical(observed, run(left))
    expect_no_warning(observed <- run(ibex_tbl(left, fallback = "collect")))
    expect_identical(observed, run(left))
})

test_that("indexed closest joins keep all ties and restore independent input orders", {
    origin <- as.Date("2026-01-01")
    left <- tibble::tibble(
        key = c("b", "a", "missing", "a", "b", NA),
        day = origin + c(4, 3, 5, 1, 2, 4),
        id = letters[1:6]
    )
    right <- tibble::tibble(
        symbol = c("a", "b", "a", NA, "a", "b", "a", NA, "b"),
        ts = origin + c(3, 3, 2, 3, 2, 3, 3, 3, 5),
        id = letters[7:15]
    )
    predicates <- list(
        dplyr::join_by(key == symbol, closest(day >= ts)),
        dplyr::join_by(key == symbol, closest(day > ts)),
        dplyr::join_by(key == symbol, closest(day <= ts)),
        dplyr::join_by(key == symbol, closest(day < ts))
    )
    for (join in list(dplyr::inner_join, dplyr::left_join)) {
        for (by in predicates) {
            for (matches in c("na", "never")) {
                run <- function(x, y) join(x, y, by = by, na_matches = matches)
                x <- ibex_tbl(left, fallback = "error")
                y <- ibex_tbl(right, session = x$session, fallback = "error")
                native <- run(x, y)
                expect_s3_class(native, "ibex_tbl")
                expect_output(dplyr::show_query(native), "asof join.*ties all")
                expect_identical(capture_join_warnings(dplyr::collect(native)),
                                 capture_join_warnings(run(left, right)))
            }
        }
    }
})

test_that("inequality and rolling joins match factor keys by their text", {
    trades <- tibble::tibble(
        symbol = factor(c("b", "a", "b", NA, "c", "a"), levels = c("c", "b", "a")),
        side = factor(c("u", "v", "u", "v", "u", "u")), at = c(3L, 6L, 0L, 4L, 5L, 2L), size = 1:6
    )
    quotes <- tibble::tibble(
        symbol = factor(c("a", "b", "x", "a", "b", NA, "a")),
        side = factor(c("v", "u", "u", "v", "u", "v", "u"), levels = c("v", "u")),
        ts = c(1L, 1L, 1L, 5L, 5L, 2L, 5L), mid = c(10, 20, 30, 40, 50, 60, 70)
    )
    # The key keeps the levels of the left table, where dplyr adds the right's.
    text <- function(data) dplyr::mutate(data, symbol = as.character(symbol))
    spec <- list(
        dplyr::join_by(symbol, closest(at >= ts)), dplyr::join_by(symbol, closest(at < ts)),
        dplyr::join_by(symbol, side, closest(at >= ts)), dplyr::join_by(symbol, at >= ts)
    )
    for (by in spec) for (join in list(dplyr::left_join, dplyr::inner_join)) for (na in c("na", "never")) {
        for (time in list(as.integer, as.double)) {
            x <- dplyr::mutate(trades, at = time(at))
            y <- dplyr::mutate(quotes, ts = time(ts))
            lazy <- join(ibex_tbl(x, fallback = "error"), ibex_tbl(y, fallback = "error"), by = by, na_matches = na)
            result <- dplyr::collect(lazy)
            expect_s3_class(result$symbol, "factor")
            expect_equal(text(result), text(join(x, y, by = by, na_matches = na)), ignore_attr = "levels")
        }
    }
    # A factor against text needs dplyr's conversion.
    expect_error(dplyr::left_join(ibex_tbl(trades, fallback = "error"), ibex_tbl(text(quotes), fallback = "error"),
                                  by = spec[[1]]), class = "ibex_translation_error")
})

test_that("indexed closest uses private timestamps for integer ordering keys", {
    left <- tibble::tibble(k = c(3L, 1L, 3L))
    right <- tibble::tibble(key = c(2L, 2L), value = c("a", "b"))
    run <- function(x) dplyr::left_join(x, right, by = dplyr::join_by(closest(k >= key)),
                                        multiple = "all")
    native <- run(ibex_tbl(left, fallback = "error"))
    expect_output(dplyr::show_query(native), "asof join.*ties all")
    expected <- dplyr::mutate(run(left), k = as.double(k), key = as.double(key))
    expect_identical(dplyr::collect(native), expected)
})

test_that("set operations compare rows under each fallback policy", {
    # Ordered factors of different levels keep them out of Ibex, and dplyr
    # combines a factor with text.
    left <- tibble::tibble(g = factor(c("b", "a", "b", NA)), x = c(1, 2, 1, 3))
    right <- tibble::tibble(x = c(2, 9), g = c("a", "c"))
    for (verb in c("union", "union_all", "intersect", "setdiff", "symdiff", "setequal")) {
        run <- getExportedValue("dplyr", verb)
        source <- function(data, policy) dplyr::filter(ibex_tbl(data, fallback = policy), x > 0)
        expected <- run(left, right)
        expect_identical(run(source(left, "collect"), source(right, "collect")), expected)
        expect_identical(run(source(left, "collect"), right), expected)
        expect_warning(observed <- run(source(left, "warn"), right), class = "ibex_fallback_warning")
        expect_identical(observed, expected)
        expect_error(run(source(left, "error"), right), class = "ibex_translation_error")
    }
    same <- ibex_tbl(left, fallback = "collect")
    expect_true(dplyr::setequal(same, left[c(4, 3, 2, 1), ]))
    expect_false(dplyr::setequal(same, right))
    expect_error(dplyr::union(same, right["x"]), "not compatible")
})

test_that("every default equality join reports the repeats dplyr reports", {
    fixtures <- list(
        many_to_many = list(x = c("b", "a", "b", "left"), y = c("a", "b", "b", "right")),
        one_to_many = list(x = c("b", "a", "left"), y = c("b", "b", "z")),
        many_to_one = list(x = c("b", "b", "a"), y = c("b", "a", "z")),
        # Rows without a partner must not count as repeats of each other.
        unmatched = list(x = c("l", "l", "b"), y = c("r", "r", "b", "b")),
        missing = list(x = c(NA, NA, "a"), y = c(NA, NA, "a"))
    )
    spellings <- list(
        character = function(join, x, y, ...) join(x, y, by = "k", ...),
        natural = function(join, x, y, ...) suppressMessages(join(x, y, ...)),
        join_by = function(join, x, y, ...) join(x, y, by = dplyr::join_by(k), ...)
    )
    sorted <- function(data) dplyr::arrange(data, row, value)
    for (kind in c("inner_join", "left_join", "right_join", "full_join")) {
        join <- getExportedValue("dplyr", kind)
        for (fixture in fixtures) {
            left <- tibble::tibble(k = fixture$x, row = as.double(seq_along(fixture$x)))
            right <- tibble::tibble(k = fixture$y, value = as.double(seq_along(fixture$y)))
            for (spelling in spellings) {
                for (matches in c("na", "never")) {
                    run <- function(x) spelling(join, x, right, na_matches = matches)
                    expected <- capture_join_warnings(run(left))
                    observed <- capture_join_warnings(dplyr::collect(run(ibex_tbl(left, fallback = "collect"))))
                    expect_identical(observed$messages, expected$messages, info = kind)
                    expect_identical(sorted(observed$value), sorted(expected$value), info = kind)
                }
            }
        }
    }
})

test_that("character joins check repeats natively and leak no row numbers", {
    left <- tibble::tibble(k = c("b", "b", "a"), v = c(1, 2, 3), `__ibex_join_row_0001` = letters[1:3])
    right <- tibble::tibble(id = c("b", "b", "c"), v = c(4, 5, 6))
    for (kind in c("inner_join", "left_join", "right_join", "full_join")) {
        join <- getExportedValue("dplyr", kind)
        run <- function(x) join(x, right, by = c(k = "id"))
        expected <- capture_join_warnings(run(left))
        native <- run(ibex_tbl(left, fallback = "error"))
        expect_s3_class(native, "ibex_tbl")
        expect_identical(names(native), names(expected$value))
        observed <- capture_join_warnings(dplyr::collect(native))
        expect_identical(observed$messages, expected$messages)
        expect_identical(dplyr::arrange(observed$value, v.x, v.y), dplyr::arrange(expected$value, v.x, v.y))
        pruned <- native |> dplyr::filter(v.x > 100) |> dplyr::select(k)
        expect_identical(capture_join_warnings(dplyr::collect(pruned))$messages, expected$messages)
    }
})

test_that("unique keys of any type add no repeat check", {
    days <- as.Date("2026-01-01") + 0:2
    left <- tibble::tibble(k = days[c(1, 1, 2)], v = c(1, 2, 3))
    for (key in list(days, days[c(1, 1, 2)])) {
        right <- tibble::tibble(k = key, w = c(4, 5, 6))
        lazy <- dplyr::inner_join(ibex_tbl(left, fallback = "error"), right, by = "k")
        query <- paste(utils::capture.output(dplyr::show_query(lazy)), collapse = " ")
        expect_identical(grepl("cumsum", query), anyDuplicated(key) > 0L)
    }

    # One-to-many matches concern only releases before 1.1.1.
    lazy <- dplyr::inner_join(ibex_tbl(tibble::tibble(k = days), fallback = "error"), left, by = "k")
    query <- paste(utils::capture.output(dplyr::show_query(lazy)), collapse = " ")
    expect_identical(grepl("cumsum", query), utils::packageVersion("dplyr") < "1.1.1")
})

test_that("joins called from package code stay silent, as in dplyr", {
    left <- tibble::tibble(k = c("b", "b"), x = c(1, 2))
    right <- tibble::tibble(k = c("b", "b"), y = c(3, 4))
    from_package <- function(x, by) dplyr::left_join(x, right, by = by)
    environment(from_package) <- rlang::env(asNamespace("tibble"), right = right)
    for (by in list("k", dplyr::join_by(k))) {
        expect_no_warning(expected <- from_package(left, by))
        for (policy in c("error", "collect")) {
            expect_no_warning(observed <- dplyr::collect(from_package(ibex_tbl(left, fallback = policy), by)))
            expect_identical(dplyr::arrange(observed, x, y), expected)
        }
    }
})

test_that("joins keep the left grouping that dplyr keeps", {
    left <- tibble::tibble(k = c("a", "b", "a"), v = c(1, 2, 3), w = c(5, 5, 6))
    same <- tibble::tibble(k = c("a", "b"), v = c(3, 4))
    mapped <- tibble::tibble(id = c("a", "b"), z = c(3, 4))
    # `v` collides with the right input, so its suffix ends that grouping.
    joins <- list(
        function(join, x) join(dplyr::group_by(x, k, w), same, by = "k"),
        function(join, x) join(dplyr::group_by(x, k, v), same, by = "k"),
        function(join, x) join(dplyr::group_by(x, w, k), mapped, by = c(k = "id"))
    )
    for (kind in c("inner_join", "left_join", "right_join", "full_join", "semi_join", "anti_join")) {
        join <- getExportedValue("dplyr", kind)
        for (run in joins) {
            expected <- run(join, left)
            native <- run(join, ibex_tbl(left, fallback = "error"))
            expect_s3_class(native, "ibex_tbl")
            expect_identical(dplyr::group_vars(native), dplyr::group_vars(expected), info = kind)
            expect_identical(dplyr::group_vars(dplyr::collect(native)), dplyr::group_vars(expected))
        }
    }
    crossed <- function(x) dplyr::cross_join(dplyr::group_by(x, k, w), same)
    expect_identical(dplyr::group_vars(crossed(ibex_tbl(left, fallback = "error"))),
                     dplyr::group_vars(crossed(left)))
    compare_native_syntax(left, function(x) {
        dplyr::group_by(x, k) |>
            dplyr::left_join(mapped, by = c(k = "id")) |>
            dplyr::summarise(total = sum(v)) |>
            dplyr::arrange(k)
    }, "join.*by")
})

test_that("joins report that the TimeFrame index is gone", {
    input <- tibble::tibble(ts = as.POSIXct(1:3, origin = "1970-01-01", tz = "UTC"),
                            k = c("a", "b", "a"), v = c(1, 2, 3))
    right <- tibble::tibble(k = c("a", "b"), y = c(10, 20))
    source <- as_timeframe(ibex_tbl(input, fallback = "error"), ts)
    joins <- list(dplyr::inner_join, dplyr::left_join, dplyr::right_join, dplyr::full_join,
                  dplyr::semi_join, dplyr::anti_join)
    lazy <- c(lapply(joins, function(join) join(source, right, by = "k")),
              list(dplyr::cross_join(source, right)))
    for (joined in lazy) {
        expect_null(joined$time_index)
        # The adapter's claim must match the table the core returns.
        expect_null(dplyr::compute(joined)$time_index)
        expect_error(window(joined, "10s"), "requires as_timeframe\\(\\) first")
    }
    totals <- lazy[[2L]] |> as_timeframe(ts) |> window("10s") |>
        dplyr::mutate(total = rolling_sum(y)) |> dplyr::collect()
    expect_identical(totals$total, c(10, 30, 40))
})

timeframe_fixture <- function(fallback = "error") {
    input <- tibble::tibble(ts = as.POSIXct(1:3, origin = "1970-01-01", tz = "UTC"),
                            k = c("a", "b", "a"), v = c(1, 2, 3))
    list(input = input, lazy = as_timeframe(ibex_tbl(input, fallback = fallback), ts))
}

# The adapter's index claim must match the table the core returns.
expect_time_index <- function(lazy, index) {
    expect_identical(lazy$time_index, index)
    expect_identical(dplyr::compute(lazy)$time_index, index)
}

test_that("projections report whether the TimeFrame index is still there", {
    data <- timeframe_fixture()
    dropping <- list(
        function(x) dplyr::select(x, k),
        function(x) dplyr::transmute(x, double = v * 2),
        function(x) dplyr::mutate(x, double = v * 2, .keep = "none"),
        function(x) dplyr::mutate(x, double = v * 2, .keep = "used"),
        function(x) dplyr::distinct(x, k)
    )
    for (run in dropping) {
        expect_time_index(run(data$lazy), NULL)
        expect_identical(dplyr::collect(run(data$lazy)), run(data$input))
        expect_error(window(run(data$lazy), "5s"), "requires as_timeframe\\(\\) first")
    }
    expect_time_index(dplyr::select(data$lazy, v, ts), "ts")
    expect_time_index(dplyr::distinct(data$lazy, ts, k), "ts")
    expect_time_index(dplyr::rename(data$lazy, time = ts), "time")
    renamed <- dplyr::select(data$lazy, v, time = ts)
    expect_time_index(renamed, "time")
    expect_identical(dplyr::collect(renamed), dplyr::select(data$input, v, time = ts))
    expect_identical(
        window(renamed, "5s") |> dplyr::mutate(total = sum(v)) |> dplyr::collect() |>
            dplyr::pull(total),
        window(data$lazy, "5s") |> dplyr::mutate(total = sum(v)) |> dplyr::collect() |>
            dplyr::pull(total)
    )
})

test_that("summaries of a TimeFrame are regular tables", {
    data <- timeframe_fixture()
    for (run in list(
        function(x) dplyr::summarise(x, total = sum(v)),
        function(x) dplyr::summarise(x, total = sum(v), .by = k) |> dplyr::arrange(k),
        function(x) dplyr::summarise(x, total = sum(v), .by = ts) |> dplyr::arrange(ts),
        function(x) dplyr::count(x, k, wt = v)
    )) {
        expect_time_index(run(data$lazy), NULL)
        expect_identical(dplyr::collect(run(data$lazy)), run(data$input))
    }
    expect_error(window(dplyr::summarise(data$lazy, total = sum(v), .by = ts), "5s"),
                 "requires as_timeframe\\(\\) first")
    expect_time_index(resample(data$lazy, "2s", total = sum(v)), "ts")
})

test_that("overwriting the TimeFrame index follows the fallback policy", {
    for (run in list(
        function(x) dplyr::mutate(x, ts = v),
        function(x) dplyr::transmute(x, ts = v),
        function(x) dplyr::group_by(x, ts = v),
        function(x) dplyr::add_count(x, k, name = "ts")
    )) {
        expect_error(run(timeframe_fixture()$lazy), class = "ibex_translation_error")
        data <- timeframe_fixture("collect")
        expect_identical(run(data$lazy), run(data$input))
    }
    data <- timeframe_fixture()
    expect_time_index(dplyr::mutate(data$lazy, ts = ts, later = v), "ts")
})

test_that("a window before a summary is rejected under every fallback policy", {
    for (policy in c("error", "warn", "collect")) {
        windowed <- window(timeframe_fixture(policy)$lazy, "5s")
        for (run in list(
            function(x) dplyr::summarise(x, total = sum(v)),
            function(x) dplyr::summarise(x, total = sum(v), .by = k),
            function(x) dplyr::count(x, k),
            function(x) dplyr::tally(x)
        )) {
            expect_error(run(windowed), "window\\(\\) cannot be followed by summarise")
        }
        rolled <- dplyr::mutate(windowed, total = rolling_sum(v))
        expect_identical(dplyr::collect(dplyr::summarise(rolled, top = max(total, na.rm = TRUE)))$top, 6)
    }
})

test_that("a variable that is not a function does not hide a translated call", {
    # Bare n(), lag() and desc() need dplyr's functions in scope.
    script <- new.env(parent = asNamespace("dplyr"))
    script$lazy <- ibex_tbl(data.frame(g = c("a", "a", "b"), x = c(1, 2, 4)), fallback = "error")
    script$n <- 10L
    script$sum <- 3
    script$lag <- "text"
    script$desc <- TRUE
    totals <- local(summarise(lazy, k = n(), total = sum(x) + sum, .by = g) |> arrange(desc(total)), script)
    expect_equal(dplyr::collect(totals), tibble::tibble(g = c("b", "a"), k = c(1L, 2L), total = c(7, 6)))
    changes <- local(mutate(lazy, y = x - lag(x), .by = g), script)
    expect_equal(dplyr::collect(changes)$y, c(NA, 1, NA))

    script$sum <- function(x) 0
    script$desc <- function(x) x
    expect_error(local(summarise(lazy, total = sum(x), .by = g), script), class = "ibex_translation_error")
    expect_error(local(arrange(lazy, desc(x)), script), class = "ibex_translation_error")
})
