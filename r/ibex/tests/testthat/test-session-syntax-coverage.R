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

test_that("ibex_read_parquet() finds its file after setwd()", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("parquet", .Platform$dynlib.ext)))),
                "Parquet plugin not on the plugin path")
    dir <- tempfile()
    dir.create(dir)
    old <- setwd(dir)
    on.exit({setwd(old); unlink(dir, recursive = TRUE)})
    session <- create_session(plugin_paths = paths)
    session_eval(session, 'import "parquet"; parquet::write(Table { x = [1, 2] }, "a.parquet");')
    lazy <- ibex_read_parquet("a.parquet", session = session, fallback = "error")
    setwd(old)
    expect_identical(dplyr::collect(lazy), tibble::tibble(x = c(1, 2)))
    expect_error(ibex_read_parquet("a.parquet", session = session), "`path` does not exist: a.parquet", fixed = TRUE)
})

test_that("ibex_read_parquet() reads a folder and a pattern as one table", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("parquet", .Platform$dynlib.ext)))),
                "Parquet plugin not on the plugin path")
    dir <- tempfile()
    for (year in 2024:2026) for (place in c("a%20b", "c")) {
        dir.create(file.path(dir, "trades", paste0("year=", year), paste0("place=", place)), recursive = TRUE)
    }
    old <- setwd(dir)
    on.exit({setwd(old); unlink(dir, recursive = TRUE)})
    session <- create_session(plugin_paths = paths)
    session_eval(session, 'import "parquet";')
    x <- 0
    for (year in 2024:2026) for (place in c("a%20b", "c")) {
        x <- x + 1
        session_eval(session, sprintf(
            'parquet::write(Table { x = [%d.0, %d.5] }, "trades/year=%d/place=%s/0.parquet");', x, x, year, place
        ))
    }
    whole <- tibble::tibble(x = rep(1:6, each = 2) + c(0, 0.5), year = rep(c(2024, 2025, 2026), each = 4),
                            place = factor(rep(rep(c("a b", "c"), each = 2), 3)))
    all <- ibex_read_parquet("trades", session = session, fallback = "error")
    some <- ibex_read_parquet("trades/year=202?/place=c/*.parquet", session = session, fallback = "error")
    # The other years are not read.
    unlink("trades/year=2024", recursive = TRUE)
    setwd(old)
    late <- dplyr::filter(all, year > 2024)
    expect_equal(dplyr::collect(late), whole[whole$year > 2024, ])
    expect_equal(dplyr::collect(dplyr::summarise(late, x = sum(x), .by = c(year, place))),
                 dplyr::summarise(whole[whole$year > 2024, ], x = sum(x), .by = c(year, place)))
    expect_equal(dplyr::collect(dplyr::filter(some, year == 2026))$x, c(6, 6.5))
    expect_error(ibex_read_parquet(file.path(dir, "trades", "*.csv"), session = session), "no Parquet files in")
    expect_error(ibex_read_parquet(file.path(dir, "nothing"), session = session), "`path` does not exist")
})

test_that("ibex_read_parquet() knows from the footer which columns have missing values", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("parquet", .Platform$dynlib.ext)))),
                "Parquet plugin not on the plugin path")
    skip_if_not_installed("arrow")
    session <- create_session(plugin_paths = paths)
    path <- tempfile(fileext = ".parquet")
    on.exit(unlink(path))
    data <- tibble::tibble(s = c("a", "a", "b"), t = as.POSIXct("2026-01-05", tz = "UTC") + 1:3,
                           d = as.Date("2026-01-05") + 0:2, x = c(1, NA, 3))
    arrow::write_parquet(data, path)
    lazy <- ibex_read_parquet(path, session = session, fallback = "error")
    expect_identical(lazy$schema$nullable, c(FALSE, FALSE, FALSE, TRUE))
    expect_identical(lazy$schema$rows, 3)
    # Still known after a verb, so that these stay native.
    later <- dplyr::mutate(lazy, y = 1)
    expect_identical(later$schema$nullable, c(FALSE, FALSE, FALSE, TRUE, FALSE))
    expect_identical(dplyr::collect(dplyr::summarise(as_timeframe(later, t), t = max(t), .by = s)),
                     dplyr::mutate(dplyr::summarise(data, t = max(t), .by = s), s = factor(s)))
    expect_identical(dplyr::collect(lazy), dplyr::mutate(data, s = factor(s)))
})

test_that("timestamps from Parquet keep the time zone of the file", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("parquet", .Platform$dynlib.ext)))),
                "Parquet plugin not on the plugin path")
    skip_if_not_installed("arrow")
    session <- create_session(plugin_paths = paths)
    path <- tempfile(fileext = ".parquet")
    out <- tempfile(fileext = ".parquet")
    on.exit(unlink(c(path, out)))
    # The first zone Ibex itself meets differs from the first one in the file.
    ibex_tbl(data.frame(z = as.POSIXct("2026-01-05", tz = "Asia/Kolkata")), session = session)
    at <- as.POSIXct("2026-01-05 22:30:00", tz = "America/New_York") + c(0, 3600, 7200)
    data <- tibble::tibble(ny = at, tk = as.POSIXct(at, tz = "Asia/Tokyo"), utc = as.POSIXct(at, tz = "UTC"),
                           x = c(1, 2, 4))
    arrow::write_parquet(data, path)
    lazy <- ibex_read_parquet(path, session = session, fallback = "error")
    expect_identical(dplyr::collect(lazy), data)
    expect_identical(dplyr::collect(dplyr::filter(lazy, x > 1)), dplyr::filter(data, x > 1))
    # New York's day ends after the second row; in UTC all three share a day.
    expect_identical(dplyr::collect(dplyr::summarise(lazy, x = sum(x), .by = ny)), data[c("ny", "x")])
    days <- session_eval(session, paste0("as_timeframe(", lazy$source, ', "ny")[resample 1d, select { x = sum(x) }];'))
    expect_equal(as.data.frame(days)$x, c(3, 4))
    # And back into a file.
    session_eval(session, 'import "parquet";')
    invisible(session_eval(session, sprintf('parquet::write(%s, "%s");', lazy$source, out)))
    expect_identical(attr(arrow::read_parquet(out)$ny, "tzone"), "America/New_York")
})

# With every worker of the pool decoding a part of the file, each asks the pool
# for more. In a process of its own, because it hangs if that goes wrong.
test_that("a Parquet file of many row groups is read on several cores", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("parquet", .Platform$dynlib.ext)))),
                "Parquet plugin not on the plugin path")
    script <- tempfile(fileext = ".R")
    path <- tempfile(fileext = ".parquet")
    on.exit(unlink(c(script, path)))
    writeLines(c(
        sprintf(".libPaths(%s); library(ibex)", paste(deparse(.libPaths()), collapse = "")),
        sprintf("path <- %s; session <- create_session(%s)", deparse(path), paste(deparse(paths), collapse = "")),
        "n <- 2e6",
        "data <- data.frame(g = rep(c('a', 'b', 'c', 'd'), n / 4), x = as.numeric(seq_len(n)))",
        "for (i in 1:6) data[[paste0('z', i)]] <- data$x * i",
        "session_eval(session, 'import \"parquet\";')",
        "invisible(session_eval(session, sprintf('parquet::write(t, \"%s\", row_group_size = 200000);', path),",
        "                       tables = list(t = data)))",
        "lazy <- ibex_read_parquet(path, session = session, fallback = 'error')",
        "for (i in 1:5) out <- dplyr::collect(dplyr::summarise(lazy, x = sum(x), z = sum(z6), .by = g))",
        "stopifnot(all.equal(sum(out$x), n * (n + 1) / 2), all.equal(out$z, out$x * 6))",
        "cat('finished')"
    ), script)
    old <- Sys.getenv("IBEX_CORES", NA)
    on.exit(if (is.na(old)) Sys.unsetenv("IBEX_CORES") else Sys.setenv(IBEX_CORES = old), add = TRUE)
    Sys.setenv(IBEX_CORES = "4")
    out <- suppressWarnings(system2(file.path(R.home("bin"), "Rscript"), c("--vanilla", shQuote(script)),
                                    stdout = TRUE, stderr = TRUE, timeout = 120))
    expect_identical(tail(out, 1), "finished")
})

test_that("a query is written to a file without going through R", {
    paths <- default_plugin_paths()
    for (plugin in c("csv", "parquet")) {
        skip_if_not(any(file.exists(file.path(paths, paste0(plugin, .Platform$dynlib.ext)))),
                    paste(plugin, "plugin not on the plugin path"))
    }
    dir <- tempfile()
    dir.create(dir)
    old <- setwd(dir)
    on.exit({setwd(old); unlink(dir, recursive = TRUE)})
    session <- create_session(plugin_paths = paths)
    data <- tibble::tibble(s = factor(c("a", "b,c", NA)), x = c(1.5, NA, 3), i = c(1, 2, 3),
                           d = as.Date("2026-01-05") + 0:2, b = c(TRUE, NA, FALSE),
                           t = as.POSIXct("2026-01-05 09:30:00", tz = "UTC") + 0:2)
    table <- ibex_tbl(data, session = session, fallback = "error")
    limit <- 2
    query <- dplyr::filter(table, i <= limit)
    expect_invisible(ibex_write_parquet(query, "new/a.parquet"))
    expect_identical(ibex_write_parquet(query, "a.parquet", compression = "snappy"), query)
    back <- function(path) ibex_read_parquet(path, session = session, fallback = "error")
    expect_equal(dplyr::collect(back("new/a.parquet")), droplevels(data[1:2, ]))
    expect_equal(dplyr::collect(back("a.parquet")), droplevels(data[1:2, ]))

    ibex_write_csv(query, "a.csv")
    expect_identical(readLines("a.csv"), c("s,x,i,d,b,t", "a,1.5,1,2026-01-05,true,2026-01-05T09:30:00Z",
                                           "\"b,c\",,2,2026-01-06,,2026-01-05T09:30:01Z"))
    read <- ibex_read_csv("a.csv", col_types = c(s = "cat", d = "date", t = "timestamp"), session = session)
    expect_equal(dplyr::collect(read)[c("s", "x", "d", "t")], droplevels(data[1:2, c("s", "x", "d", "t")]))

    # Groups, a join, and a step that runs in R.
    grouped <- dplyr::group_by(ibex_tbl(data, session = session), s)
    ibex_write_parquet(dplyr::mutate(grouped, n = dplyr::n()), "g.parquet")
    expect_equal(dplyr::collect(back("g.parquet"))$n, c(1, 1, 1))
    ibex_write_csv(dplyr::inner_join(table, dplyr::select(table, i, y = x), by = "i"), "j.csv")
    expect_length(readLines("j.csv"), 4L)
    f <- function(x) rev(x)
    environment(f) <- globalenv()
    ibex_write_csv(dplyr::mutate(ibex_tbl(data, session = session), r = f(i)), "r.csv")
    expect_equal(utils::read.csv("r.csv")$r, c(3, 2, 1))

    # A data frame, without a session.
    ibex_write_csv(data.frame(a = 1:2), "d.csv")
    expect_identical(readLines("d.csv"), c("a", "1", "2"))

    expect_error(ibex_write_csv(table, "a.csv.gz"), "does not compress")
    expect_error(ibex_write_csv(table, "new"), "`path` is a folder: new")
    expect_error(ibex_write_parquet(table, "s3://bucket/a.parquet"), "local file")
    expect_error(ibex_write_parquet(table, character()), "one non-empty")
    bad <- dplyr::mutate(table, y = x)
    file.create("file")
    expect_error(ibex_write_parquet(bad, "file/a.parquet"), "could not write file/a.parquet")
})

test_that("a query may replace the Parquet file that it reads", {
    skip_on_os("windows")  # which does not replace an open file
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("parquet", .Platform$dynlib.ext)))),
                "Parquet plugin not on the plugin path")
    session <- create_session(plugin_paths = paths)
    path <- tempfile(fileext = ".parquet")
    on.exit(unlink(path))
    ibex_write_parquet(ibex_tbl(data.frame(x = as.numeric(1:300000)), session = session), path)
    lazy <- ibex_read_parquet(path, session = session, fallback = "error")
    ibex_write_parquet(dplyr::mutate(dplyr::filter(lazy, x > 10), x = x * 2), path)
    again <- dplyr::collect(ibex_read_parquet(path, session = session))
    expect_equal(again$x, 2 * (11:300000))
})

test_that("ibex_read_csv() reads a gzip file", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("csv", .Platform$dynlib.ext)))), "CSV plugin not on the plugin path")
    session <- create_session(plugin_paths = paths)
    path <- tempfile(fileext = ".csv.gz")
    on.exit(unlink(path))
    data <- data.frame(id = as.numeric(1:5000), s = rep(c("x", "y z"), 2500))
    connection <- gzfile(path, "w")
    utils::write.csv(data, connection, row.names = FALSE)
    close(connection)
    expect_equal(as.data.frame(dplyr::collect(ibex_read_csv(path, col_types = c(s = "str"), session = session))), data)
    writeBin(readBin(path, "raw", file.size(path))[1:200], path)
    expect_error(ibex_read_csv(path, session = session), "is damaged or not complete")
})

test_that("ibex_read_csv() returns a lazy table", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("csv", .Platform$dynlib.ext)))), "CSV plugin not on the plugin path")
    session <- create_session(plugin_paths = paths)
    path <- tempfile(fileext = ".csv")
    on.exit(unlink(path))
    read <- function(...) ibex_read_csv(path, ..., session = session, fallback = "error")

    writeLines(c("s,d,x,n", '"a, ""b""",2026-01-05,1.5,1', "NA,NA,,", "c,2026-01-07,-2,3"), path)
    whole <- tibble::tibble(s = c('a, "b"', NA, "c"), d = c("2026-01-05", NA, "2026-01-07"),
                            x = c(1.5, NA, -2), n = c(1, NA, 3))
    expect_s3_class(read(), "ibex_tbl")
    expect_identical(dplyr::collect(read()), whole)
    expect_identical(dplyr::collect(dplyr::summarise(read(), x = sum(x, na.rm = TRUE))), tibble::tibble(x = -0.5))

    typed <- whole
    typed$d <- as.Date(typed$d)
    typed$s <- factor(typed$s, levels = unique(na.omit(typed$s)))
    expect_identical(dplyr::collect(read(col_types = c(d = "date", s = "cat"))), typed)
    all_typed <- read(col_types = c("cat", "date", "double", "int"))
    expect_identical(all_typed$schema$nullable, rep(TRUE, 4))
    expect_identical(dplyr::collect(all_typed), typed)
    # Only the texts in `na` are missing.
    expect_identical(dplyr::collect(read(na = "c"))$s, c('a, "b"', "NA", NA))
    expect_identical(dplyr::collect(read(na = character()))$s, c('a, "b"', "NA", "c"))

    writeLines(c("1\tx", "2\ty"), path)
    expect_identical(dplyr::collect(read(delim = "\t", col_names = FALSE)), tibble::tibble(col1 = c(1, 2), col2 = c("x", "y")))

    expect_error(read(delim = "ab"), "`delim` must be")
    expect_error(read(col_names = "a"), "`col_names` must be")
    expect_error(read(na = NA), "`na` must be")
    expect_error(read(col_types = c(a = "int", "int")), "with a name for each or for none")
    expect_error(read(col_types = c("a:b" = "int")), "cannot name a column with a comma or colon")
    writeLines(c("t", "2026-01-05 09:30:00.5", "2026-01-05T10:30:00+01:00", "2026-01-06", "NA"), path)
    stamps <- as.POSIXct(c("2026-01-05 09:30:00", "2026-01-05 09:30:00", "2026-01-06 00:00:00", NA), tz = "UTC") +
        c(0.5, 0, 0, 0)
    expect_equal(dplyr::collect(read(col_types = "timestamp")), tibble::tibble(t = stamps))

    # Local times, in winter, in summer, and with an offset of their own.
    writeLines(c("t,u", "2026-01-05 09:30:00,2026-01-05 09:30:00", "2026-07-05 09:30:00,NA", "2026-01-05T12:00:00Z,NA"), path)
    local <- read(col_types = c(t = "timestamp", u = "timestamp(Europe/London)"), tz = "America/New_York")
    expect_equal(dplyr::collect(local), tibble::tibble(
        t = as.POSIXct(c("2026-01-05 09:30:00", "2026-07-05 09:30:00", "2026-01-05 07:00:00"), tz = "America/New_York"),
        u = as.POSIXct(c("2026-01-05 09:30:00", NA, NA), tz = "Europe/London")
    ))
    expect_identical(dplyr::collect(read(col_types = "timestamp"))$t[1], as.POSIXct("2026-01-05 09:30:00", tz = "UTC"))
    expect_error(read(col_types = "timestamp", tz = "Mars/Olympus"), "unknown time zone 'Mars/Olympus'")
    expect_error(read(col_types = "timestamp", tz = ""), "`tz` must be the name of a time zone")
    expect_error(read(col_types = "str", tz = "Europe/London"), "`tz` applies to the columns")
    expect_error(read(tz = "Europe/London"), "`tz` applies to the columns")
    writeLines(c("t", "2026-03-08 02:30:00"), path)
    expect_error(read(col_types = "timestamp", tz = "America/New_York"), "the clocks skipped it")
    expect_error(ibex_read_csv("missing.csv"), "`path` does not exist: missing.csv", fixed = TRUE)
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

test_that("ibex_read_csv() reads a folder and a pattern as one table", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("csv", .Platform$dynlib.ext)))), "CSV plugin not on the plugin path")
    session <- create_session(plugin_paths = paths)
    dir <- tempfile()
    on.exit(unlink(dir, recursive = TRUE))
    for (year in 2025:2026) dir.create(file.path(dir, paste0("year=", year)), recursive = TRUE)
    writeLines(c("x,s", "1,a", "NA,b"), file.path(dir, "year=2025", "a.csv"))
    gz <- gzfile(file.path(dir, "year=2026", "b.csv.gz"), "w")
    writeLines(c("s,x", "c,2.5"), gz)
    close(gz)
    all <- ibex_read_csv(dir, session = session, fallback = "error")
    expect_equal(dplyr::collect(all), tibble::tibble(x = c(1, NA, 2.5), s = c("a", "b", "c"), year = c(2025, 2025, 2026)))
    some <- ibex_read_csv(file.path(dir, "*", "*.gz"), session = session)
    expect_equal(dplyr::collect(some)$year, 2026)
    expect_error(ibex_read_csv(file.path(dir, "*.csv"), session = session), "no CSV files in")
})

test_that("ibex_write_parquet() divides the rows over folders", {
    paths <- default_plugin_paths()
    skip_if_not(any(file.exists(file.path(paths, paste0("parquet", .Platform$dynlib.ext)))),
                "Parquet plugin not on the plugin path")
    session <- create_session(plugin_paths = paths)
    dir <- tempfile()
    on.exit(unlink(dir, recursive = TRUE))
    data <- tibble::tibble(x = c(1, 2, 3, 4), venue = factor(c("X", "New York", "X", NA)), year = c(2025L, 2026L, 2026L, 2026L))
    table <- ibex_tbl(data, session = session)
    read <- function() dplyr::collect(dplyr::arrange(ibex_read_parquet(dir, session = session), x))
    expect_identical(ibex_write_parquet(table, dir, by = c("year", "venue")), table)
    expect_equal(sort(list.files(dir, recursive = TRUE)),
                 sort(c("year=2025/venue=X/part-0000.parquet", "year=2026/venue=New York/part-0000.parquet",
                        "year=2026/venue=X/part-0000.parquet",
                        "year=2026/venue=__HIVE_DEFAULT_PARTITION__/part-0000.parquet")))
    back <- read()
    expect_equal(back$x, data$x)
    expect_equal(back$year, as.numeric(data$year))
    expect_equal(as.character(back$venue), as.character(data$venue))
    expect_error(ibex_write_parquet(table, dir, by = c("year", "venue")), "could not write")
    ibex_write_parquet(dplyr::mutate(dplyr::filter(table, year == 2025L), x = -1), dir,
                       by = c("year", "venue"), existing = "replace")
    expect_equal(read()$x, c(-1, 2, 3, 4))
    expect_error(ibex_write_parquet(table, dir, by = character()), "character vector of column names")
    expect_error(ibex_write_parquet(table, dir, existing = "replace"), "`existing` is for")
    expect_error(ibex_write_parquet(table, dir), "`path` is a folder")
})
