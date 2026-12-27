numbers <- tibble::tibble(
    x = c(1.25, -2.5, 0.15, NaN, NA, Inf, -Inf, 0, 1e10),
    y = c(2, 0, NA, 1, 0, 3, 0.5, -1, 2.5),
    i = c(3L, NA, 0L, -2L, 7L, 1L, 0L, 2L, 3L),
    b = c(TRUE, FALSE, NA, TRUE, FALSE, TRUE, NA, FALSE, TRUE),
    s = c("a", "b", NA, "", "c", "a", "b", "zz", NA),
    u = c("3.7", " 4 ", "1e3", "abc", "", NA, "TRUE", "F", "1e400"),
    g = c(1L, 1L, 1L, 2L, 2L, 2L, 3L, 3L, 3L)
)

# `verbs` gives the same on an ibex_tbl, without a fallback, as on a data frame.
expect_native <- function(verbs, data = numbers) {
    quiet <- function(value) suppressWarnings(suppressMessages(value))
    native <- quiet(dplyr::collect(verbs(ibex_tbl(data, fallback = "error"))))
    expect_equal(as.data.frame(native), as.data.frame(quiet(verbs(data))))
}

test_that("arrange() puts NaN last with NA", {
    data <- tibble::tibble(x = c(NaN, 2, NA, 1, NaN, 3), y = c(3, NaN, 1, 2, 1, NA), n = 1:6)
    expect_native(function(t) dplyr::arrange(t, x), data)
    expect_native(function(t) dplyr::arrange(t, dplyr::desc(x)), data)
    expect_native(function(t) dplyr::arrange(t, x, y), data)
    expect_native(function(t) dplyr::arrange(t, dplyr::desc(y), x), data)
    expect_native(function(t) head(dplyr::arrange(t, dplyr::desc(x)), 2), data)
    expect_native(function(t) dplyr::select(dplyr::arrange(t, dplyr::desc(x)), n), data)
    expect_native(function(t) dplyr::arrange(dplyr::group_by(t, n), dplyr::desc(x)), data)
})
