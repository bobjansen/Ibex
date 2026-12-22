# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# What a join gives: its rows, or the classes and text of what it raises.
join_outcome <- function(run) {
    warnings <- character()
    result <- tryCatch(
        withCallingHandlers(as.data.frame(run()), warning = function(w) {
            warnings <<- c(warnings, grep("^dplyr_warning_join_", class(w), value = TRUE))
            invokeRestart("muffleWarning")
        }),
        error = function(e) {
            list(class = grep("^dplyr_error", class(e), value = TRUE),
                 message = gsub("[[:space:]]+", " ", conditionMessage(e)))
        }
    )
    list(result = result, warnings = warnings)
}

expect_same_outcome <- function(join, x, y, ...) {
    args <- rlang::list2(...)
    call <- function(left, right) rlang::exec(join, left, right, !!!args, .env = globalenv())
    actual <- join_outcome(function() {
        lazy <- call(ibex_tbl(x, fallback = "error"), ibex_tbl(y, fallback = "error"))
        expect_s3_class(lazy, "ibex_tbl")
        dplyr::collect(lazy)
    })
    expect_equal(actual, join_outcome(function() call(x, y)),
                 info = paste(deparse(args), collapse = " "))
}

unique_keys <- tibble::tibble(k = c(3L, 1L, 2L), v = 1:3)
tables <- list(
    unique = unique_keys,
    subset = unique_keys[2:3, ],
    repeated = tibble::tibble(k = c(2L, 1L, 1L, 4L), v = 1:4),
    doubled = tibble::tibble(k = c(1L, 2L, 2L, 3L), v = 1:4),
    missing = tibble::tibble(k = c(NA, 1L, 3L), v = 1:3),
    empty = unique_keys[0, ]
)

# Pairs that keep every promise, or break one or more of them first.
table_pairs <- list(
    c("unique", "unique"), c("subset", "unique"), c("unique", "subset"), c("unique", "doubled"),
    c("repeated", "unique"), c("repeated", "doubled"), c("doubled", "repeated"), c("missing", "missing"),
    c("missing", "unique"), c("empty", "unique"), c("unique", "empty")
)

test_that("`relationship` is checked as dplyr checks it", {
    skip_if(utils::packageVersion("dplyr") < "1.1.1", "dplyr lacks relationship support")
    for (relationship in c("one-to-one", "one-to-many", "many-to-one")) {
        for (pair in table_pairs) {
            x <- tables[[pair[[1L]]]]
            y <- tables[[pair[[2L]]]]
            for (join in list(dplyr::inner_join, dplyr::left_join, dplyr::right_join, dplyr::full_join)) {
                expect_same_outcome(join, x, y, by = "k", relationship = relationship)
            }
            expect_same_outcome(dplyr::left_join, x, y, by = dplyr::join_by(k), na_matches = "never",
                                relationship = relationship)
            expect_same_outcome(dplyr::left_join, x, y, by = "k", relationship = relationship, multiple = "last")
        }
    }
})

test_that("`unmatched` is checked as dplyr checks it", {
    explicit <- if (utils::packageVersion("dplyr") >= "1.1.1") {
        list(list(relationship = "one-to-one"))
    }
    for (pair in table_pairs) {
        x <- tables[[pair[[1L]]]]
        y <- tables[[pair[[2L]]]]
        for (more in c(list(list(multiple = "all")), explicit)) {
            for (unmatched in list("error", c("error", "drop"), c("drop", "error"))) {
                expect_same_outcome(dplyr::inner_join, x, y, by = "k", unmatched = unmatched, !!!more)
            }
            expect_same_outcome(dplyr::left_join, x, y, by = "k", unmatched = "error", !!!more)
            expect_same_outcome(dplyr::right_join, x, y, by = "k", unmatched = "error", !!!more)
            expect_same_outcome(dplyr::inner_join, x, y, by = "k", unmatched = "error", na_matches = "never", !!!more)
        }
        expect_same_outcome(dplyr::right_join, x, y, by = dplyr::join_by(k), unmatched = "error", multiple = "all")
        expect_same_outcome(dplyr::inner_join, x, y, by = "k", unmatched = c("error", "drop"), multiple = "first")
    }
})

test_that("a validated join takes mapped, temporal and inequality keys", {
    skip_if(utils::packageVersion("dplyr") < "1.1.1", "dplyr lacks relationship support")
    days <- as.Date("2026-01-01") + 0:2
    times <- as.POSIXct("2026-01-01", tz = "America/New_York") + 0:2
    x <- tibble::tibble(d = days, t = times, a = c("x", "y", "z"), i = c(1L, 5L, 9L))
    y <- tibble::tibble(d = days[c(3, 1)], t = times[c(3, 1)], b = c("z", "x"), j = c(2L, 6L))
    for (by in list("d", "t", c("d", "t"), c(a = "b"))) {
        keep <- unique(c(by, "j"))
        expect_same_outcome(dplyr::left_join, x, y[keep], by = by, relationship = "one-to-one", unmatched = "error")
        expect_same_outcome(dplyr::right_join, x, y[keep], by = by, relationship = "one-to-one", unmatched = "error")
    }
    expect_same_outcome(dplyr::left_join, x, y["j"], by = dplyr::join_by(i <= j), relationship = "one-to-many")
    expect_same_outcome(dplyr::inner_join, x, y["j"], by = dplyr::join_by(i <= j), relationship = "many-to-one")
    expect_same_outcome(dplyr::left_join, x, y["j"], by = dplyr::join_by(closest(i <= j)), relationship = "one-to-one")
})

test_that("a join is validated whatever follows it, and only then", {
    skip_if(utils::packageVersion("dplyr") < "1.1.1", "dplyr lacks relationship support")
    x <- ibex_tbl(tables$unique, fallback = "error")
    y <- ibex_tbl(tables$doubled, fallback = "error")
    joined <- dplyr::left_join(x, y, by = "k", relationship = "one-to-one")
    for (query in list(joined, dplyr::filter(joined, k == 1L), dplyr::summarise(joined, n = dplyr::n()))) {
        expect_error(dplyr::collect(query), class = "dplyr_error_join_relationship_one_to_one")
        expect_error(dplyr::compute(query), class = "dplyr_error_join_relationship_one_to_one")
    }
    # The rows kept for the check do not reach the next verb, nor cost it a proof.
    matched <- dplyr::inner_join(x, y, by = "k", unmatched = c("error", "error"), relationship = "one-to-many")
    expect_equal(dplyr::collect(dplyr::summarise(matched, n = dplyr::n(), total = sum(v.y))),
                 tibble::tibble(n = 4, total = 10))
    # Keys known to be unique need no check.
    keyed <- dplyr::distinct(y, k)
    checked <- function(query) any(vapply(query$steps, function(step) !is.null(step$join_diagnostic), logical(1)))
    expect_false(checked(dplyr::left_join(x, keyed, by = "k", relationship = "many-to-one")))
    expect_true(checked(joined))
    # What dplyr rejects, it still rejects.
    lazy <- ibex_tbl(tables$unique, fallback = "collect")
    expect_error(dplyr::left_join(lazy, y, by = "k", relationship = "one-to-none"), "must be one of")
    expect_error(dplyr::left_join(lazy, y, by = "k", unmatched = c("error", "error")), "must be length 1")
})
