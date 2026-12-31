# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Calls to functions of the user. Every native answer is compared with dplyr's.

data <- tibble::tibble(
    g = rep(c("a", "b"), each = 5),
    x = c(1, 5, 2, 8, 3, 9, 4, 7, 6, 10),
    y = c(2.5, NA, 1, 4, 3, 8, 6, 5, 7, 9),
    k = 1:10
)

# `query`, a function of a table, gives in Ibex what it gives in dplyr.
expect_native <- function(query) {
    native <- dplyr::collect(query(ibex_tbl(data, fallback = "error")))
    expect_equal(as.data.frame(native), as.data.frame(query(data)))
}
expect_refused <- function(query, reason = NULL) {
    expect_error(query(ibex_tbl(data, fallback = "error")), reason, class = "ibex_translation_error")
    # With a fallback the answer is dplyr's.
    expect_equal(as.data.frame(dplyr::collect(query(ibex_tbl(data, fallback = "collect")))),
                 as.data.frame(query(data)))
}

test_that("a function of one expression runs in Ibex, in every verb", {
    line <- function(v) v * 2 + 1
    score <- function(v) (v - mean(v)) / sd(v)
    spread <- function(v, ...) max(v, ...) - min(v, ...)
    expect_native(\(t) dplyr::mutate(t, a = line(x)))
    expect_native(\(t) dplyr::mutate(t, line(x)))
    expect_native(\(t) dplyr::mutate(t, a = score(x), .by = g))
    expect_native(\(t) dplyr::mutate(t, a = line(x), b = line(a) + line(k)))
    expect_native(\(t) dplyr::filter(t, line(x) > 9))
    expect_native(\(t) dplyr::filter(t, line(y) > 9))
    expect_native(\(t) dplyr::summarise(t, a = spread(x), b = spread(y, na.rm = TRUE), .by = g))
    expect_native(\(t) dplyr::summarise(t, a = mean(x), b = line(a), .by = g))
    expect_native(\(t) dplyr::arrange(t, dplyr::desc(line(x))))
    expect_native(\(t) dplyr::mutate(t, dplyr::across(c(x, k), line)))
    expect_native(\(t) dplyr::mutate(t, dplyr::across(c(x, k), ~ line(.x))))
    expect_native(\(t) dplyr::summarise(t, dplyr::across(c(x, k), list(m = mean, s = spread)), .by = g))
    suppressWarnings(expect_native(\(t) dplyr::summarise(t, dplyr::across(c(x, y), spread, na.rm = TRUE), .by = g)))
    # Those of a package too, however they are called.
    near <- dplyr::near
    expect_native(\(t) dplyr::mutate(t, a = near(x, 5), b = dplyr::near(y, 4), c = stats::na.pass(x)))
    expect_native(\(t) dplyr::mutate(t, a = x + stats::qnorm(0.9)))
})

test_that("arguments match as in R, with defaults", {
    scale_by <- function(v, by = 10, plus = by / 2) v / by + plus
    expect_native(\(t) dplyr::mutate(t, a = scale_by(x), b = scale_by(by = 4, x), c = scale_by(x, pl = 1)))
    expect_native(\(t) dplyr::mutate(t, a = scale_by(x, by = k)))
    apply_it <- function(v, fn, ...) fn(v, ...)
    expect_native(\(t) dplyr::summarise(t, a = apply_it(x, mean), b = apply_it(y, max, na.rm = TRUE), .by = g))
    expect_native(\(t) dplyr::mutate(t, a = apply_it(x, \(v) v + k)))
    # A parameter that is not a function does not hide one.
    odd <- function(mean) mean(mean)
    expect_native(\(t) dplyr::summarise(t, a = odd(x), .by = g))
    needs <- function(v, w) v + w
    expect_error(dplyr::mutate(ibex_tbl(data, fallback = "error"), a = needs(x)), "missing, with no default")
    expect_error(dplyr::mutate(ibex_tbl(data, fallback = "error"), a = needs(x, z = 1)), "unused argument")
    # An argument that is not used is not evaluated.
    first_only <- function(v, w) v + 1
    expect_native(\(t) dplyr::mutate(t, a = first_only(x, stop("no"))))
})

test_that("a name in the body is never a column", {
    y <- 100
    add_y <- function(v) v + y
    expect_native(\(t) dplyr::mutate(t, a = add_y(x)))
    # The same name on both sides: the column in the call, the value in the body.
    expect_native(\(t) dplyr::mutate(t, a = add_y(y)))
    swap <- function(y, x) y - 2 * x
    expect_native(\(t) dplyr::mutate(t, a = swap(x, k)))
    unknown <- function(v) v + g_that_is_not_there
    expect_error(dplyr::mutate(ibex_tbl(data, fallback = "error"), a = unknown(x)), "Unknown R name")
    # `k` is a column, but not to the function.
    sees_k <- function(v) v + k
    expect_error(dplyr::mutate(ibex_tbl(data, fallback = "error"), a = sees_k(x)), "Unknown R name `k`")
})

test_that("a function keeps the variables and functions of its own environment", {
    make <- function(rate, limits = list(low = 2)) {
        half <- function(v) v / 2
        function(v) half(v) * rate + limits$low
    }
    rate <- -1
    half <- function(v) stop("the wrong one")
    times3 <- make(3)
    expect_native(\(t) dplyr::mutate(t, a = times3(x), b = times3(x * rate)))
    # `half` in the call and in the function are two functions.
    half <- function(v) v * 50
    expect_refused(\(t) dplyr::mutate(t, a = times3(half(x))), "one function here and another")
    mean <- function(v) base::mean(v, na.rm = TRUE)
    expect_native(\(t) dplyr::summarise(t, a = mean(y), .by = g))
})

test_that("local variables run in Ibex", {
    steps <- function(v, up = 1) {
        low <- min(v)
        size = max(v) - low
        v <- v - low
        return(v / size + up)
    }
    expect_native(\(t) dplyr::mutate(t, a = steps(x), .by = g))
    expect_native(\(t) dplyr::mutate(t, dplyr::across(c(x, k), \(v) { w <- v * 2; w + 1 })))
    expect_native(\(t) dplyr::mutate(t, dplyr::across(c(x, k), \(v, by = 3) v / by)))
    expect_native(\(t) dplyr::mutate(t, a = (\(v) v + k)(x)))
    # The default is evaluated after `v` has changed.
    late <- function(v, m = max(v)) { v <- v * 2; v / m }
    expect_refused(\(t) dplyr::mutate(t, a = late(x)), "default of `m`")
    unused <- function(v) { w <- v * 2; v }
    expect_refused(\(t) dplyr::mutate(t, a = unused(x)), "assigned but not used")
})

test_that("a constant is evaluated once", {
    calls <- 0
    tick <- function() { calls <<- calls + 1; calls }
    zero <- function(v, w) v + w - w
    table <- ibex_tbl(data, fallback = "error")
    expect_equal(dplyr::collect(dplyr::mutate(table, a = zero(x, tick())))$a, data$x)
    expect_equal(calls, 1)
    inside <- function(v, among = c(1, 5, 8)) v %in% among
    expect_native(\(t) dplyr::filter(t, inside(x)))
    expect_native(\(t) dplyr::filter(t, inside(x, c(2, 3))))
})

test_that("a function that needs R falls back, and says why", {
    named <- function(v) paste(deparse(substitute(v)), v)
    branch <- function(v) if (length(v) > 3) v else -v
    loop <- function(v) { for (i in 1:2) v <- v + i; v }
    expect_refused(\(t) dplyr::mutate(t, a = named(k)), "more than an expression")
    expect_refused(\(t) dplyr::mutate(t, a = branch(x)), "if \\(length")
    expect_refused(\(t) dplyr::mutate(t, a = loop(x)))
    expect_refused(\(t) dplyr::mutate(t, a = dnorm(x)), "dnorm")
    expect_refused(\(t) dplyr::mutate(t, a = Vectorize(\(v) v + 1)(x)))
    forever <- function(v) forever(v + 1)
    expect_error(dplyr::mutate(ibex_tbl(data, fallback = "error"), a = forever(x)), "nest too deep")
    # The warning names the call as it was written.
    expect_warning(dplyr::mutate(ibex_tbl(data, fallback = "warn"), a = branch(x)), "`branch(x)`", fixed = TRUE)
})

test_that("the values a function brings are hidden in show_query()", {
    secret <- 123456
    add <- function(v) v + secret
    out <- paste(capture.output(dplyr::show_query(dplyr::mutate(ibex_tbl(data), a = add(x)))), collapse = "\n")
    expect_no_match(out, "123456")
})
