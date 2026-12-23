# SPDX-License-Identifier: Apache-2.0

test_that("nullable ascriptions and aggregate defaults survive the R boundary", {
    session <- create_session()
    query <- paste0(
        "(input as { x: Float64? })",
        "[select { total = sum(x), partial = sum_or_null(x), ",
        "average = mean(x, default = 9.0) }];"
    )
    for (x in list(c(2, NA_real_), NA_real_, numeric())) {
        tables <- list(input = data.frame(x = x))
        answer <- session_eval(session, query, tables = tables)
        expect_identical(answer$total, sum(x, na.rm = TRUE))
        expect_identical(answer$partial, if (any(!is.na(x))) 2 else NA_real_)
        expect_identical(answer$average, if (any(!is.na(x))) 2 else 9)
        arrow <- session_eval(session, query, tables = tables, format = "nanoarrow")
        expect_identical(as.data.frame(arrow), answer)
    }
    tables <- list(input = data.frame(x = c(2, NA_real_)))
    expect_error(session_eval(session, "input as { x: Float64 };", tables = tables),
                 "non-null")
    expect_identical(session_eval(session, "Float64(NULL);"), NA_real_)
    expect_identical(session_eval(session, 'Float64("bad", default = 5.0);'), 5)
})

test_that("lazy poison is discarded where permitted and errors allow recovery", {
    session <- create_session()
    session_eval(session, paste0(
        'let source = Table { x = [1, 2, 3] }',
        '[update { y = case { x == 2 => panic("demanded"), else => x } }];'
    ))
    expect_identical(
        session_eval(session, "source[filter x != 2];")$y,
        c(1, 3)
    )
    expect_identical(session_eval(session, "source[select { x }];")$x, c(1, 2, 3))
    expect_error(session_eval(session, "source;"), "demanded")
    expect_identical(
        session_eval(session, 'Table { x = [1.0] }[select { m = mean(x, default = panic("unused")) }];')$m,
        1
    )
})

test_that("guarded tuple and merge updates preserve cells and sequential fields", {
    session <- create_session()
    session_eval(session, "let source = Table { x = [1, 2, 3], y = [10, 20, 30] };")
    tuple <- session_eval(session, paste0(
        "source[where x > 1 update { ",
        "(y, z) = Table { a = [7, 8, 9], b = [4, 5, 6] } }];"
    ))
    merge <- session_eval(session, paste0(
        "source[where x > 1 update = Table { y = [7, 8, 9], z = [4, 5, 6] }];"
    ))
    expect_identical(tuple, merge)
    expect_identical(tuple$y, c(10, 8, 9))
    expect_identical(tuple$z, c(NA_real_, 5, 6))
    result <- session_eval(session, "source[update { y = x + 1, z = y * 2 }];")
    expect_identical(result$z, c(4, 6, 8))
})

test_that("row-reading updates and filters use the original rows", {
    session <- create_session()
    tables <- list(input = data.frame(g = c(1L, 2L, 1L, 2L), x = 1:4))
    grouped <- session_eval(session, paste0(
        "input[where x > 1 update { s = sum(x), l = lag(x, 1, default = 0), ",
        "r = lead(x, 1, default = 0) }, by g][order { x }];"
    ), tables = tables)
    expect_identical(grouped$s, c(NA_real_, 6, 4, 6))
    expect_identical(grouped$l, c(NA_real_, 0, 1, 2))
    expect_identical(grouped$r, c(NA_real_, 4, 0, 0))
    ranked <- session_eval(session, paste0(
        "Table { id = [1, 2, 3, 4], score = [1, 1, 3, 2] }",
        "[filter id != 1 && rank(score, method = min) <= 3][order { id }];"
    ))
    expect_identical(ranked$id, c(2, 4))
})

test_that("raw queries can resolve host inputs alongside session join sources", {
    session <- create_session()
    session_eval(session, "let keys = Table { k = [1, null], payload = [10, 20] };")
    tables <- list(input = data.frame(id = 1:3, k = c(1L, 2L, NA_integer_)))
    answer <- session_eval(session, paste0(
        "(input left join keys on k nulls equal)[order { id }];"
    ), tables = tables)
    expect_identical(answer$payload, c(10, NA_real_, 20))
    answer <- session_eval(session, "input[filter exists(keys[filter k == outer(k)])];",
                           tables = tables)
    expect_identical(answer$id, 1)
    expect_identical(session_eval(session, "scalar(keys[filter k == 1], payload);"), 10)
})

test_that("file and one-shot evaluation share nullable aggregate semantics", {
    query <- "Table { x = [Float64(NULL)] }[select { s = sum(x), n = sum_or_null(x) }];"
    file <- tempfile(fileext = ".ibex")
    on.exit(unlink(file))
    writeLines(query, file)
    expected <- data.frame(s = 0, n = NA_real_)
    expect_identical(eval_ibex(query), expected)
    expect_identical(eval_file(file), expected)
})

test_that("a guarded duration window and a later function call preserve frame order", {
    session <- create_session()
    session_eval(session, paste0(
        'let prices = as_timeframe(Table { ts = [1, 2, 3, 4], ',
        'x = [1, 2, 3, 4] }, "ts");'
    ))
    answer <- session_eval(session, paste0(
        "prices[window 2ns, where x > 1 update { ",
        "s = rolling_sum(x) * 2 + lag(x, 1, default = 0), y = x }];"
    ))
    expect_identical(answer$s, c(NA_real_, 7, 12, 17))
    expect_identical(answer$y, c(NA_real_, 2, 3, 4))
    session_eval(session, paste0(
        "fn shifted(t: DataFrame) -> DataFrame { ",
        "t[update { prev = lag(x, 1, default = 0) }]; }"
    ))
    expect_identical(session_eval(session, "shifted(prices);")$prev, c(0, 1, 2, 3))
})

test_that("ordered take preserves unmatched rows and checks expect before selection", {
    session <- create_session()
    session_eval(session, paste0(
        "let quotes = Table { k = [1, 1], stamp = [2, 1], ",
        "payload = [100, 200] }[order stamp];"
    ))
    query <- "(Table { k = [1, 2] } left join quotes on k %stake %s)[order k];"
    expect_identical(session_eval(session, sprintf(query, "", "first"))$payload,
                     c(200, NA_real_))
    expect_identical(session_eval(session, sprintf(query, "", "last"))$payload,
                     c(100, NA_real_))
    expect_error(session_eval(session, sprintf(query, "expect n:1 ", "first")),
                 "matches more than one")
})

test_that("a rejected CSV write argument prevents the effect", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, "csv.ibex"))), "csv library not on the plugin path")
    path <- tempfile(fileext = ".csv")
    on.exit(unlink(path))
    session <- create_session(plugin_paths = paths)
    session_eval(session, 'import "csv";')
    session_eval(session, "let source = Table { x = [1, null] };")
    invalid <- sprintf('csv::write(source[select { m = min(x) }], "%s");', path)
    expect_error(session_eval(session, invalid),
                 "may have no answer")
    expect_false(file.exists(path))
    session_eval(session, sprintf('csv::write(source, "%s");', path))
    expect_true(file.exists(path))
})

test_that("a local Parquet plugin source supports a lazy constructor", {
    paths <- default_plugin_paths()
    modules <- file.path(paths, paste0("parquet", .Platform$dynlib.ext))
    skip_if_not(any(file.exists(modules)), "Parquet plugin not on the plugin path")
    path <- tempfile(fileext = ".parquet")
    on.exit(unlink(path))
    session <- create_session(plugin_paths = paths)
    session_eval(session, sprintf(
        'import "parquet"; parquet::write(Table { x = [1, null, 3] }, "%s");', path
    ))
    query <- ibex_read_parquet(path, session = session, fallback = "error") |>
        dplyr::filter(x > 1)
    expect_s3_class(query, "ibex_tbl")
    expect_identical(dplyr::collect(query), tibble::tibble(x = 3))
})

test_that("verbs do not run the table they are applied to", {
    # Asking for a table's description runs a table that is held as a plan.
    lazy <- ibex_tbl(data.frame(g = c("a", "a", "b"), x = c(1, 2, 4)), fallback = "error")
    computed <- dplyr::compute(dplyr::mutate(lazy, y = x * 2))
    local_mocked_bindings(ibex_table_info = function(...) stop("described a table"))
    for (input in list(lazy, computed)) {
        query <- dplyr::filter(dplyr::mutate(input, z = x + 1), z > 2)
        expect_identical(dplyr::collect(dplyr::select(query, z)), tibble::tibble(z = c(3, 5)))
    }
})

test_that("compute() keeps its rows when the Parquet file it read is gone", {
    paths <- default_plugin_paths()
    modules <- file.path(paths, paste0("parquet", .Platform$dynlib.ext))
    skip_if_not(any(file.exists(modules)), "Parquet plugin not on the plugin path")
    path <- tempfile(fileext = ".parquet")
    on.exit(unlink(path))
    session <- create_session(plugin_paths = paths)
    session_eval(session, sprintf(
        'import "parquet"; parquet::write(Table { x = [1, null, 3] }, "%s");', path
    ))
    computed <- ibex_read_parquet(path, session = session, fallback = "error") |>
        dplyr::filter(x > 1) |>
        dplyr::compute()
    unlink(path)
    expect_identical(dplyr::collect(computed), tibble::tibble(x = 3))
})

test_that("a session releases a bound table once nothing refers to it", {
    session <- create_session()
    held <- function(source) !is.null(.Call(ibex:::ibex_c_session_table_generation, session, source))
    # Binding a table is what erases the released ones.
    sweep <- function() {
        gc(FALSE)
        ibex_tbl(data.frame(z = 1), session = session)$source
    }
    input <- data.frame(id = 1:3, x = c(1, 2, 4))

    source <- local({
        t <- ibex_tbl(input, session = session)
        expect_equal(dplyr::collect(dplyr::summarise(t, x = sum(x)))$x, 7)
        t$source
    })
    expect_true(held(source))
    sweep()
    expect_false(held(source))

    # A table made from it, by itself or as the right side of a join, holds it.
    derived <- dplyr::filter(ibex_tbl(input, session = session), x > 1)
    joined <- dplyr::inner_join(ibex_tbl(input, session = session),
                                dplyr::rename(ibex_tbl(input, session = session), y = x), by = "id")
    computed <- dplyr::compute(dplyr::mutate(ibex_tbl(input, session = session), y = x * 2))
    result <- dplyr::collect(computed)
    sources <- c(derived$source, joined$source, joined$steps[[1L]]$right$source, computed$source)
    sweep()
    expect_true(all(vapply(sources, held, logical(1))))
    expect_equal(dplyr::collect(derived)$x, c(2, 4))
    expect_equal(dplyr::collect(joined)$y, input$x)
    expect_equal(dplyr::collect(computed)$y, input$x * 2)
    rm(derived, joined, computed)
    sweep()
    expect_false(any(vapply(sources, held, logical(1))))
    # What was collected outlives the table it came from.
    expect_equal(result$y, input$x * 2)

    # A table of a session that has been reset is gone already.
    late <- ibex_tbl(input, session = session)
    reset_session(session)
    rm(late)
    expect_true(held(sweep()))
})
