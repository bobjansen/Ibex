# SPDX-License-Identifier: Apache-2.0
# Fixtures adapted from dplyr 1.1.4. See ../dplyr-1.1.4.md.

upstream_compare <- function(input, run, expected, convert = identity) {
    local <- run(input)
    expect_identical(local, expected)
    lazy <- run(ibex_tbl(input, fallback = "error"))
    expect_s3_class(lazy, "ibex_tbl")
    expect_identical(dplyr::collect(lazy), convert(local))
}

test_that("upstream filter discards NA", {
    input <- tibble::tibble(i = 1:5, x = c(NA, 1L, 1L, 0L, 0L))
    upstream_compare(input, function(x) dplyr::filter(x, x == 1), input[2:3, ],
                     function(x) dplyr::mutate(x, i = as.double(i), x = as.double(x)))
})

test_that("upstream mutations apply progressively", {
    upstream_compare(tibble::tibble(x = 1),
                     function(x) dplyr::mutate(x, y = x + 1, z = y + 1),
                     tibble::tibble(x = 1, y = 2, z = 3))
})

test_that("upstream empty summary still returns a row", {
    upstream_compare(tibble::tibble(x = integer()),
                     function(x) dplyr::summarise(x, n = dplyr::n(), sum = sum(x)),
                     tibble::tibble(n = 0L, sum = 0L),
                     function(x) tibble::tibble(n = as.double(x$n), sum = as.double(x$sum)))
})

test_that("upstream head truncates to available rows and supports zero", {
    input <- tibble::tibble(x = 1:5)
    for (n in c(0L, 6L)) {
        upstream_compare(input, function(x) dplyr::slice_head(x, n = n),
                         input[seq_len(min(n, nrow(input))), ],
                         function(x) tibble::tibble(x = as.double(x$x)))
    }
})

test_that("upstream filtering joins preserve left row and column order", {
    left <- tibble::tibble(a = 4:1, b = 1)
    right <- tibble::tibble(b = 1, c = 2, a = 2:3)
    for (join in list(dplyr::semi_join, dplyr::anti_join)) {
        rows <- if (identical(join, dplyr::semi_join)) 2:3 else c(1L, 4L)
        upstream_compare(left, function(x) join(x, right, by = "a"), left[rows, ],
                         function(x) tibble::tibble(a = as.double(x$a), b = x$b))
    }
})

test_that("upstream min_rank leaves NA and NaN unranked", {
    input <- tibble::tibble(x = c(1, 2, NA, 1, 0, NaN))
    upstream_compare(input, function(x) dplyr::mutate(x, rank = dplyr::min_rank(x)),
                     tibble::tibble(x = input$x, rank = c(2L, 4L, NA, 2L, 1L, NA)),
                     function(x) dplyr::mutate(x, rank = as.double(rank)))
})

test_that("upstream lead and lag shift in opposite directions", {
    upstream_compare(tibble::tibble(x = 1:5), function(x) {
        dplyr::mutate(x, next_value = dplyr::lead(x), previous = dplyr::lag(x))
    }, tibble::tibble(x = 1:5, next_value = c(2:5, NA), previous = c(NA, 1:4)),
    function(x) dplyr::mutate(x, dplyr::across(dplyr::everything(), as.double)))
})
