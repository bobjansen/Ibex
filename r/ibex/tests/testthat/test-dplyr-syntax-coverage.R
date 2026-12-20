# SPDX-License-Identifier: Apache-2.0

compare_native_syntax <- function(input, run, query, convert = identity) {
    expected <- convert(run(input))
    lazy <- run(ibex_tbl(input, fallback = "error"))
    expect_s3_class(lazy, "ibex_tbl")
    expect_output(dplyr::show_query(lazy), query)
    expect_identical(dplyr::collect(lazy), expected)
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

test_that("rank filters use ties and original rows with NA and NaN", {
    input <- tibble::tibble(id = letters[1:6], score = c(1, 1, 2, 3, NaN, NA_real_))
    compare_native_syntax(input, function(x) {
        dplyr::filter(x, id != "a", dplyr::min_rank(score) <= 2L)
    }, "rank.*method = min")
    compare_native_syntax(input, function(x) {
        dplyr::mutate(x, pct = dplyr::cume_dist(score))
    }, "rank.*count")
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

test_that("tail uses encounter order, clips counts and preserves zero-column height", {
    input <- tibble::tibble(x = c(3, NA, 1, 2))
    for (data in list(input, input[0, ], tibble::tibble(.rows = 4))) {
        for (n in c(0L, 2L, 8L)) {
            compare_native_syntax(data, function(x) dplyr::slice_tail(x, n = n), "\\[tail")
        }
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
        function(x) dplyr::mutate(x, shifted = dplyr::lag(x, order_by = g)),
        function(x) dplyr::filter(x, dplyr::min_rank(x) < 2, .by = g),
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

test_that("mutating join_by falls back at the boundary with dplyr relationship semantics", {
    skip_if(utils::packageVersion("dplyr") < "1.1.4")
    left <- tibble::tibble(key = c("b", "b", "a"), x = c(3, 2, 1))
    right <- tibble::tibble(key = c("b", "b"), y = c(9, 8))
    by <- dplyr::join_by(key)
    expect_warning(local <- dplyr::left_join(left, right, by = by), "many-to-many")
    expect_no_warning(explicit <- dplyr::left_join(left, right, by = by, relationship = "many-to-many"))
    expect_identical(explicit, local)
    expect_error(dplyr::left_join(ibex_tbl(left, fallback = "error"), right, by = by),
                 class = "ibex_translation_error")
    expect_warning(
        fallback <- dplyr::left_join(ibex_tbl(left, fallback = "collect"), right, by = by),
        "many-to-many"
    )
    expect_identical(fallback, local)
    expect_no_warning(
        fallback <- dplyr::left_join(ibex_tbl(left, fallback = "collect"), right,
                                    by = by, relationship = "many-to-many")
    )
    expect_identical(fallback, explicit)
})
