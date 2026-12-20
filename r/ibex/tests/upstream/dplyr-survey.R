# SPDX-License-Identifier: Apache-2.0
# Run with dplyr 1.1.4 and an installed ibex, passing the pinned source directory.

main <- function(source) {
    stopifnot(length(source) == 1L, utils::packageVersion("dplyr") == "1.1.4",
              read.dcf(file.path(source, "DESCRIPTION"), fields = "Version")[[1L]] == "1.1.4")
    originals <- list(
        filter = "filter discards NA",
        mutate = "mutations applied progressively",
        summarise = "works with empty data frames",
        slice = c("functions silently truncate results", "slice helpers with n = 0 return no rows"),
        join = "filtering joins preserve row and column order of x (#2964)",
        rank = "rank functions deal pass NA (and NaN) through (#774, #1132)",
        `lead-lag` = "`lead()` / `lag()` get the direction right"
    )
    env <- new.env(parent = asNamespace("dplyr"))
    for (name in c("test_that", "expect_equal", "expect_identical", "expect_named")) {
        env[[name]] <- getExportedValue("testthat", name)
    }
    for (file in names(originals)) {
        code <- parse(file.path(source, "tests", "testthat", paste0("test-", file, ".R")))
        tests <- Filter(function(x) is.call(x) && identical(x[[1]], quote(test_that)) &&
                            x[[2]] %in% originals[[file]], as.list(code))
        stopifnot(length(tests) == length(originals[[file]]))
        for (test in tests) eval(test, env)
    }

    compare <- function(label, input, run, bridge = identity) {
        local <- bridge(run(input))
        status <- tryCatch({
            lazy <- run(ibex::ibex_tbl(input, fallback = "error"))
            if (!inherits(lazy, "ibex_tbl")) stop("Native-required case returned a local result")
            if (identical(dplyr::collect(lazy), local)) "native pass" else "wrong answer"
        }, ibex_translation_error = function(e) {
            paste("translation decline", conditionMessage(e$parent), sep = "\t")
        }, error = function(e) paste("wrong error", conditionMessage(e), sep = "\t"))
        cat(label, status, sep = "\t")
        cat("\n")
    }

    sample <- tibble::tibble(g = c("b", "a", "b", "a"), x = c(4, 3, 2, 1))
    compare("grouped aggregate filter", sample, function(x) dplyr::filter(x, x > mean(x), .by = g))
    compare("grouped rank filter", sample, function(x) dplyr::filter(x, dplyr::min_rank(x) < 2, .by = g))
    compare("rank NA and NaN", tibble::tibble(x = c(1, 2, NA, 1, 0, NaN)),
            function(x) dplyr::mutate(x, r = dplyr::min_rank(x)),
            function(x) dplyr::mutate(x, r = as.double(r)))
    compare("ordered lag", sample, function(x) dplyr::mutate(x, v = dplyr::lag(x, order_by = g)))
    compare("grouped tail", sample, function(x) dplyr::group_by(x, g) |> dplyr::slice_tail(n = 1L))
    compare("constant tail", sample, function(x) dplyr::slice_tail(x, n = 2L))
    compare("zero-column tail", tibble::tibble(.rows = 5), function(x) dplyr::slice_tail(x, n = 2L))
    compare("empty floating mean", tibble::tibble(x = numeric()), function(x) dplyr::summarise(x, m = mean(x)))
    compare("equality filtering join_by", sample, function(x) {
        dplyr::semi_join(x, tibble::tibble(key = "b"), by = dplyr::join_by(g == key))
    })
    compare("multiple first", sample, function(x) {
        dplyr::left_join(x, tibble::tibble(g = c("a", "a", "b"), z = c(3, 1, 2)),
                         by = "g", multiple = "first")
    })
    cat("matrix shift\tout of scope\nlist-column nest_join\tout of scope\n")
}

main(commandArgs(trailingOnly = TRUE))
