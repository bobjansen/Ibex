# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

ibex_dplyr_state <- new.env(parent = emptyenv())
ibex_dplyr_state$binding_id <- 0L
ibex_dplyr_state$capture_id <- 0
ibex_dplyr_state$join_id <- 0
ibex_dplyr_state$default_session <- NULL
# Bindings no table refers to any more, by name: see `ibex_lease()`.
ibex_dplyr_state$released <- new.env(parent = emptyenv())

ibex_quote_identifier <- function(name) {
    stopifnot(is.character(name), length(name) == 1L, !is.na(name))
    # Asked for every name in every step, and nearly always a plain one.
    if (!grepl("[$\\\\`]", name)) return(paste0("`", name, "`"))
    if (grepl("${", name, fixed = TRUE)) {
        rlang::abort(
            paste0("Ibex cannot currently quote a column name containing '${': ", encodeString(name)),
            class = "ibex_unsupported"
        )
    }
    name <- gsub("([\\\\`])", "\\\\\\1", name)
    paste0("`", name, "`")
}

# A double-quoted Ibex string literal. Used for join suffixes, which are data
# rather than identifiers and so cannot go through the backtick form.
ibex_quote_string <- function(value) {
    stopifnot(is.character(value), length(value) == 1L, !is.na(value))
    characters <- strsplit(value, "", fixed = TRUE)[[1]]
    escaped <- paste0(
        ifelse(characters %in% c("\\", "\""), paste0("\\", characters), characters),
        collapse = ""
    )
    paste0("\"", escaped, "\"")
}

# A binding lasts as long as its lease, which a lazy table shares with every
# table and join made from it. The collector can run while the session executes
# a query, so the finalizer only notes the name; the next binding erases it.
ibex_lease <- function(session, source, generation) {
    lease <- new.env(parent = emptyenv())
    lease$session <- session
    lease$source <- source
    lease$generation <- generation
    reg.finalizer(lease, ibex_end_lease)
    lease
}

ibex_end_lease <- function(lease) {
    assign(lease$source, lease, envir = ibex_dplyr_state$released)
}

ibex_erase_released <- function() {
    released <- ibex_dplyr_state$released
    for (name in names(released)) {
        lease <- released[[name]]
        rm(list = name, envir = released)
        # A reset session has forgotten the binding already.
        generation <- .Call(ibex_c_session_table_generation, lease$session, name)
        if (identical(generation, as.numeric(lease$generation))) {
            .Call(ibex_c_session_erase, lease$session, name)
        }
    }
}

ibex_new_binding_name <- function(session, kind = "source") {
    ibex_erase_released()
    repeat {
        ibex_dplyr_state$binding_id <- ibex_dplyr_state$binding_id + 1L
        candidate <- sprintf("__ibex_dplyr_%s_%08d", kind, ibex_dplyr_state$binding_id)
        if (is.null(.Call(ibex_c_session_table_generation, session, candidate))) {
            return(candidate)
        }
    }
}

session_table_schema <- function(session, name) {
    stopifnot(is.character(name), length(name) == 1L, !is.na(name), nzchar(name))
    info <- .Call(ibex_c_session_table_info, session, name)
    schema <- tibble::tibble(
        name = info$names,
        type = info$types,
        nullable = info$nullable,
        categorical = info$categorical,
        timezone = info$timezone
    )
    attr(schema, "rows") <- info$rows
    attr(schema, "ordering") <- tibble::tibble(
        name = info$ordering,
        descending = info$descending
    )
    attr(schema, "time_index") <- info$time_index
    attr(schema, "generation") <- info$generation
    attr(schema, "grouped_by") <- info$grouped_by
    schema
}

# `levels` holds those of the columns it names.
ibex_schema_from_info <- function(info, levels = list()) {
    list(
        names = info$names,
        types = info$types,
        nullable = info$nullable,
        categorical = info$categorical,
        timezone = info$timezone,
        levels = unname(lapply(info$names, function(name) levels[[name]])),
        rows = info$rows
    )
}

ibex_table_info <- function(session, source) {
    .Call(ibex_c_session_table_info, session, source)
}

# Every verb asks this, so it must not run anything: `ibex_table_info()` runs a
# binding held as a plan.
ibex_assert_live <- function(x) {
    generation <- .Call(ibex_c_session_table_generation, x$session, x$source)
    if (is.null(generation)) {
        rlang::abort(
            "This ibex_tbl was invalidated because its session was reset or finalized.",
            class = "ibex_invalid_session"
        )
    }
    if (!identical(generation, as.numeric(x$generation))) {
        rlang::abort(
            "This ibex_tbl was invalidated because its session was reset.",
            class = "ibex_invalid_session"
        )
    }
    invisible(x)
}

new_ibex_tbl <- function(session, source, schema, generation, steps = list(), groups = character(),
                         ordering = NULL, captured_scalars = list(), fallback_policy = "r",
                         display_name = NULL, source_frame = NULL, time_index = NULL,
                         pending_window = NULL) {
    structure(
        list(
            session = session,
            source = source,
            source_names = schema$names,
            source_frame = source_frame,
            time_index = time_index,
            pending_window = pending_window,
            schema = schema,
            steps = steps,
            groups = groups,
            ordering = ordering,
            captured_scalars = captured_scalars,
            fallback_policy = fallback_policy,
            host_bound = FALSE,
            # Key-uniqueness answers for this binding, filled by
            # `ibex_source_keys_unique`. One environment per `new_ibex_tbl`
            # call, so it never outlives the binding it describes; derived
            # tables copy the reference and share the answers.
            unique_cache = new.env(parent = emptyenv()),
            generation = generation,
            lease = ibex_lease(session, source, generation),
            display_name = display_name %||% source
        ),
        class = c("ibex_tbl", "tbl")
    )
}

#' The shared session `ibex_tbl()` uses by default
#'
#' Tables can only be combined natively — joined, or referenced from the same
#' query — when they live in the same Ibex session. `ibex_tbl()` therefore
#' binds into one lazily created per-R-session default rather than calling
#' [create_session()] afresh for every table, which would make even
#' `inner_join(ibex_tbl(a), ibex_tbl(b))` fall back to local dplyr.
#'
#' A table is held while an `ibex_tbl` made from it is in use. Once R has
#' collected the last one as garbage, the next `ibex_tbl()` or `compute()`
#' releases it. [ibex_reset_default_session()] drops every table at once.
#'
#' @return An Ibex session handle.
#' @export
ibex_default_session <- function() {
    session <- ibex_dplyr_state$default_session
    if (is.null(session)) {
        session <- create_session()
        ibex_dplyr_state$default_session <- session
    }
    session
}

#' Discard the shared default Ibex session
#'
#' Invalidates every `ibex_tbl` created against the default session; the next
#' call to [ibex_default_session()] creates a fresh one.
#'
#' @return Invisibly, `NULL`.
#' @export
ibex_reset_default_session <- function() {
    ibex_dplyr_state$default_session <- NULL
    invisible(NULL)
}

#' Create a lazy dplyr table backed by Ibex
#'
#' @param x An in-memory data frame, tibble, or nanoarrow-compatible table.
#' @param session A persistent ibex session. Defaults to the shared session
#'   returned by [ibex_default_session()], so that tables wrapped separately
#'   can still be joined natively.
#' @param name An optional display name. Native binding names are generated.
#' @param fallback What to do with an expression or a verb that Ibex cannot run.
#'   `"r"` runs it in R and puts the result back in Ibex: in `mutate()`,
#'   `transmute()`, `filter()` and `summarise()` only the columns the expression
#'   reads go to R, for other verbs the whole table does. A message says so, once
#'   per session for each expression. `"warn"` collects the table, warns, and
#'   leaves the rest of the pipeline to dplyr; `"collect"` does that silently.
#'   `"error"` stops.
#' @param categorical_strings Bind `character` columns as Ibex `Categorical`
#'   (dictionary-encoded) rather than `String`. Grouping, `distinct()` and
#'   sorting on a dictionary-encoded key compare dense integer codes instead of
#'   hashing text per row, which on 8M rows over 252 distinct symbols is 3ms
#'   against 100ms. The cost is on the way back: a Categorical column collects
#'   into R as a `factor`, and a large result pays to rebuild the levels, so a
#'   query that returns most of its rows as strings is better off without it.
#'   Off by default, because a `character` column collecting back as `character`
#'   is the contract every other dplyr backend keeps. Columns already passed as
#'   factors bind as Categorical either way.
#' @export
ibex_tbl <- function(x, session = ibex_default_session(), name = NULL,
                     fallback = c("r", "warn", "error", "collect"),
                     categorical_strings = FALSE) {
    # Capture the caller's expression before anything below rebinds `x`.
    # `substitute(x)` reports the promise's expression only while `x` is still
    # the untouched argument binding; after an assignment to `x` it reports the
    # *value* instead, and deparsing a multi-million-row data frame to build a
    # display name took 4 seconds on an 8M-row table.
    default_display_name <- deparse1(substitute(x))
    fallback_missing <- missing(fallback)
    if (inherits(x, "ibex_tbl")) {
        if (!missing(session) && !identical(session, x$session)) {
            rlang::abort("An existing ibex_tbl cannot be moved to a different session.")
        }
        if (!fallback_missing) x$fallback_policy <- match.arg(fallback)
        return(x)
    }
    fallback <- match.arg(fallback)
    if (!inherits(x, "data.frame") && !inherits(x, "nanoarrow_array")) {
        converted <- tryCatch(nanoarrow::as_nanoarrow_array(x), error = function(e) NULL)
        if (is.null(converted)) {
            rlang::abort("`x` must be a data frame, tibble, or nanoarrow-compatible table.")
        }
        x <- converted
    }
    if (isTRUE(categorical_strings) && inherits(x, "data.frame")) {
        attr(x, "ibex_categorical_strings") <- TRUE
    }
    binding <- ibex_new_binding_name(session)
    input_name <- paste0(binding, "_input")
    session_eval(
        session,
        # Without collect() the binding is a plan over a hidden table, and every
        # statement walks all plans the session holds.
        paste0("let ", binding, " = collect(", input_name, ");"),
        tables = stats::setNames(list(x), input_name)
    )
    info <- ibex_table_info(session, binding)
    new_ibex_tbl(
        session = session,
        source = binding,
        schema = ibex_schema_from_info(info, if (inherits(x, "data.frame")) lapply(x, ibex_factor_levels) else list()),
        generation = info$generation,
        ordering = if (length(info$ordering)) {
            data.frame(name = info$ordering, descending = info$descending)
        } else {
            NULL
        },
        fallback_policy = fallback,
        display_name = name %||% default_display_name,
        # Held only while the plan can still use it; `ibex_append_step()` drops
        # it at the first step that makes reuse impossible. See
        # `ibex_reusable_source_columns()`.
        source_frame = if (inherits(x, "data.frame")) x else NULL,
        time_index = if (length(info$time_index)) info$time_index[[1]] else NULL
    )
}

#' Read a Parquet or CSV file as a lazy Ibex table
#'
#' Ibex reads the file itself, so the data does not pass through R: dplyr verbs
#' add to the plan, and only the result of [dplyr::collect()] becomes an R
#' object.
#'
#' `ibex_read_parquet()` reads nothing but the file's description at first. When the
#' plan runs, it reads the columns the plan uses, and skips rows a filter rules
#' out where it can. Timestamps keep the time zone the file names.
#'
#' A folder is read as one table, with its subfolders, and so is a pattern: `*` stands
#' for any text in one name, `?` for one character and `**` for any folders. The
#' rows come in the order of the sorted paths. All files must have the same columns,
#' in any order. A folder called `year=2026` gives every row in it the value 2026 in
#' the column `year`, and `filter(year == 2026)` then reads only that folder. Such
#' columns hold whole numbers or dates if all their values are, and otherwise text,
#' which collects as a factor.
#'
#' `ibex_read_csv()` reads the whole file at once, and its rows stay in Ibex. It also
#' takes a folder or a pattern, for all `.csv` and `.csv.gz` files, as above, but then
#' reads them all: to read one year, name its folder in `path`. Numbers
#' are recognised, in a folder by the values of all files together; dates and timestamps need `col_types`, or they are read as
#' text. A timestamp looks like `2026-01-05 09:30:00`. A CSV file cannot say which
#' time zone such times are in, so name it with `tz` if it is not UTC. A timestamp
#' that ends in `Z` or an offset such as `+01:00` needs no such help. A file
#' compressed with gzip, such as `trades.csv.gz`, is read as it is.
#'
#' @param path A local path: a file, a folder such as `"trades/"`, or a pattern such as
#'   `"trades/year=2026/*.parquet"`.
#' @param delim The character between fields.
#' @param col_names Whether the first row holds the column names. Without them
#'   the columns are called `col1`, `col2` and so on.
#' @param col_types A character vector of column types: `"int"`, `"double"`,
#'   `"str"`, `"cat"` (text that collects as a factor and groups faster),
#'   `"date"`, `"timestamp"` or `"decimal(p,s)"`. With names, each is the type of the column of
#'   that name. Without, they go by position. Other columns are inferred.
#' @param na The texts read as `NA`. `""` is an empty field.
#' @param tz The time zone of the timestamps in the file, such as
#'   `"America/New_York"`, as in `data.table::fread()`. The columns also carry this
#'   zone afterwards, so that days begin at its midnight. It applies to the columns
#'   `col_types` calls `"timestamp"`; to give one column another zone, write its type
#'   as `"timestamp(Europe/London)"`. A time the clocks skipped is an error, and one
#'   they repeated is the earlier of the two.
#' @param session A persistent Ibex session. Defaults to the shared session
#'   returned by [ibex_default_session()].
#' @param name An optional display name used when printing the lazy table.
#' @param fallback What to do with an expression or a verb that Ibex cannot run:
#'   by default, run it in R and go on in Ibex. See [ibex_tbl()].
#' @return An immutable lazy `ibex_tbl` backed by the file.
#' @export
ibex_read_parquet <- function(path, session = ibex_default_session(), name = NULL,
                              fallback = c("r", "warn", "error", "collect")) {
    file <- ibex_file_path(path, several = TRUE)
    # Declaring the extern is also the activation boundary for the R host: its
    # session loader finds parquet.so in default_plugin_paths() and registers it
    # once. Repeating the declaration in a session is harmless.
    ibex_file_tbl(session, "parquet", 'extern fn parquet::read(path: String) -> DataFrame from "parquet.hpp";',
                  paste0("parquet::read(", ibex_quote_string(file), ")"), name %||% path, match.arg(fallback))
}

#' @rdname ibex_read_parquet
#' @export
ibex_read_csv <- function(path, delim = ",", col_names = TRUE, col_types = NULL, na = c("", "NA"),
                          tz = "UTC", session = ibex_default_session(), name = NULL,
                          fallback = c("r", "warn", "error", "collect")) {
    file <- ibex_file_path(path, several = TRUE)
    if (!is.character(delim) || length(delim) != 1L || is.na(delim) || nchar(delim, "bytes") != 1L) {
        rlang::abort("`delim` must be a single one-byte character.")
    }
    if (!is.logical(col_names) || length(col_names) != 1L || is.na(col_names)) {
        rlang::abort("`col_names` must be TRUE or FALSE.")
    }
    if (!is.character(na) || anyNA(na)) rlang::abort("`na` must be a character vector without missing values.")
    na[!nzchar(na)] <- "<empty>"
    call <- paste0(
        # A type for every column makes the read lazy, and a CSV file cannot say
        # which columns have missing values.
        "collect(csv::read(", ibex_quote_string(file),
        ", nulls = [", paste(vapply(na, ibex_quote_string, character(1)), collapse = ", "), "]",
        ", delimiter = ", ibex_quote_string(delim),
        ", has_header = ", if (col_names) "true" else "false",
        ", schema = ", ibex_quote_string(ibex_csv_schema(col_types, tz)), "))"
    )
    ibex_file_tbl(session, "csv", 'import "csv";', call, name %||% path, match.arg(fallback))
}

#' Write a table to a Parquet or CSV file
#'
#' Ibex runs the query and writes its result itself, so that the rows do not pass
#' through R. A query on a Parquet file is written while it is read where that is
#' possible, so the data may be larger than memory.
#'
#' Missing values are empty fields in a CSV file, and dates and times are written as
#' `2026-01-05` and `2026-01-05T09:30:00Z`, in UTC. To read those back as dates and
#' times, name them in the `col_types` of [ibex_read_csv()]. A Parquet file keeps all
#' types, and factors as text with a dictionary.
#'
#' Folders that do not exist yet are made, and a file that does is replaced. A Parquet
#' file may be replaced by a query that reads it.
#'
#' With `by`, `ibex_write_parquet()` divides the rows over folders. `by = "year"` makes
#' the folders `year=2025`, `year=2026` and so on below `path`, with the rows of each
#' year. `ibex_read_parquet(path)` gives the whole table back, with `year` as its last
#' column, and a filter on `year` then reads only the folders it needs. The columns can
#' hold whole numbers (integers, not doubles), dates or text. Text that looks like a
#' number, such as `"01"`, is read back as one. All files are complete before any is
#' put in place, so an error leaves the folder as it was.
#'
#' @param x An `ibex_tbl`, or a data frame. Groups are not written.
#' @param path The path of the local file to write, or with `by` of the folder.
#' @param by The names of columns to divide the rows by, from the outer folder in.
#' @param existing With `by`, what to do if the folder has files in it already. By
#'   default that is an error. `"replace"` puts the new files in place of those in the
#'   same folders, and leaves the other folders as they are: to write one year again,
#'   write only that year.
#' @param compression `"zstd"`, `"snappy"` or `"uncompressed"`.
#' @return `x`, invisibly.
#' @examples
#' \dontrun{
#' library(dplyr)
#'
#' ibex_read_csv("trades.csv.gz") |>
#'   filter(price > 10) |>
#'   ibex_write_parquet("trades.parquet")
#'
#' # One folder for each year
#' ibex_read_parquet("trades.parquet") |>
#'   ibex_write_parquet("trades", by = "year")
#' }
#' @export
ibex_write_parquet <- function(x, path, by = NULL, existing = c("error", "replace"),
                               compression = c("zstd", "snappy", "uncompressed")) {
    existing <- match.arg(existing)
    compression <- match.arg(compression)
    if (!is.null(by) && (!is.character(by) || !length(by) || anyNA(by))) {
        rlang::abort("`by` must be a character vector of column names.")
    }
    if (is.null(by) && existing != "error") {
        rlang::abort("`existing` is for a table divided with `by`. One file always replaces the one that is there.")
    }
    divided <- if (!is.null(by)) {
        paste0(", by = [", paste(vapply(by, ibex_quote_string, character(1)), collapse = ", "),
               "], existing = ", ibex_quote_string(existing))
    }
    ibex_write_file(x, path, 'import "parquet";', "parquet::write",
                    paste0(", compression = ", ibex_quote_string(compression), divided),
                    folder = !is.null(by))
}

#' @rdname ibex_write_parquet
#' @export
ibex_write_csv <- function(x, path) {
    if (is.character(path) && any(grepl("[.](gz|zst|bz2|xz|zip)$", path))) {
        rlang::abort("ibex_write_csv() does not compress. Give a `path` that ends in .csv.")
    }
    ibex_write_file(x, path, 'import "csv";', "csv::write", "")
}

ibex_write_file <- function(x, path, declaration, writer, arguments, folder = FALSE) {
    if (!is.character(path) || length(path) != 1L || is.na(path) || !nzchar(path)) {
        rlang::abort("`path` must be one non-empty, non-missing character string.")
    }
    if (grepl("^[A-Za-z][A-Za-z0-9+.-]+://", path)) rlang::abort("`path` must be the path of a local file.")
    if (!folder && dir.exists(path)) rlang::abort(paste0("`path` is a folder: ", path))
    table <- if (inherits(x, "ibex_tbl")) x else ibex_tbl(x)
    ibex_assert_live(table)
    session_eval(table$session, declaration)
    file <- ibex_quote_string(ibex_absolute_path(path))
    tryCatch(
        ibex_execute_plan(table, function(query, observed) session_eval(
            table$session,
            paste0(writer, "(", sub(";$", "", query$code), ", ", file, arguments, ");"),
            scalars = if (length(query$scalars)) query$scalars else NULL
        )),
        error = function(e) {
            if (inherits(e, "dplyr_error_join")) rlang::cnd_signal(e)
            rlang::abort(paste0("Ibex could not write ", path, "."), parent = e, class = "ibex_execution_error")
        }
    )
    invisible(x)
}

# The `schema` argument of csv::read() for `col_types`, with the timestamps in `tz`.
ibex_csv_schema <- function(col_types, tz) {
    if (!is.character(tz) || length(tz) != 1L || is.na(tz) || !nzchar(tz)) {
        rlang::abort("`tz` must be the name of a time zone, such as \"America/New_York\".")
    }
    if (!identical(tz, "UTC") && !any(trimws(col_types) == "timestamp")) {
        rlang::abort("`tz` applies to the columns that `col_types` calls \"timestamp\", and there are none.")
    }
    if (is.null(col_types)) return("")
    columns <- names(col_types)
    if (!is.character(col_types) || anyNA(col_types) || !all(nzchar(col_types)) ||
        (!is.null(columns) && !all(nzchar(columns)))) {
        rlang::abort("`col_types` must be a character vector of types, with a name for each or for none.")
    }
    if (any(grepl("[,:]", columns))) {
        rlang::abort("`col_types` cannot name a column with a comma or colon in its name. Give the types by position.")
    }
    if (!identical(tz, "UTC")) {
        col_types[trimws(col_types) == "timestamp"] <- paste0("timestamp(", tz, ")")
    }
    paste(c(if (!is.null(columns)) paste0(columns, ":", col_types) else col_types), collapse = ",")
}

# `path` as Ibex can open it later, also after setwd(). With `several`, it may also be a
# folder or a pattern.
ibex_file_path <- function(path, several = FALSE) {
    if (!is.character(path) || length(path) != 1L || is.na(path) || !nzchar(path)) {
        rlang::abort("`path` must be one non-empty, non-missing character string.")
    }
    if (grepl("^[A-Za-z][A-Za-z0-9+.-]+://", path)) return(path)
    if (several && (dir.exists(path) || (!file.exists(path) && grepl("[*?]", path)))) {
        return(ibex_absolute_path(path))
    }
    if (!file.exists(path)) rlang::abort(paste0("`path` does not exist: ", path))
    enc2utf8(normalizePath(path, winslash = "/"))
}

# Not normalizePath(): a link called year=2026 must keep its name, and a file to write
# need not exist.
ibex_absolute_path <- function(path) {
    path <- path.expand(path)
    if (.Platform$OS.type == "windows") path <- chartr("\\", "/", path)
    if (!grepl("^([A-Za-z]:)?/", path)) path <- paste0(sub("/$", "", getwd()), "/", path)
    enc2utf8(path)
}

# The lazy table that `call`, a read by `plugin`, gives. `declaration` makes the
# plugin known to the session.
ibex_file_tbl <- function(session, plugin, declaration, call, display_name, fallback) {
    session_eval(session, declaration)
    binding <- ibex_new_binding_name(session, plugin)
    session_eval(session, paste0("let ", binding, " = ", call, ";"))
    info <- ibex_table_info(session, binding)
    out <- new_ibex_tbl(
        session = session,
        source = binding,
        schema = ibex_schema_from_info(info),
        generation = info$generation,
        ordering = if (length(info$ordering)) {
            data.frame(name = info$ordering, descending = info$descending)
        } else {
            NULL
        },
        fallback_policy = fallback,
        display_name = display_name,
        time_index = if (length(info$time_index)) info$time_index[[1]] else NULL
    )
    # The rows of a CSV file are in the session already.
    out$unique_cache$file <- plugin != "csv"
    out
}

# An `ibex_tbl` is a list of fields, and a table may have a column called
# `schema` or `source`. So the operators have two sets of methods. R looks for a
# method where the call is before it looks at the registered ones: code in this
# package finds the ones below and reads fields, and everyone else gets the
# `ibex_column` functions that NAMESPACE registers.
`$.ibex_tbl` <- function(x, name) .subset2(x, name)

`[[.ibex_tbl` <- function(x, i, ...) .subset2(x, i, ...)

`$<-.ibex_tbl` <- function(x, name, value) {
    class <- oldClass(x)
    x <- unclass(x)
    x[[name]] <- value
    structure(x, class = class)
}

`[[<-.ibex_tbl` <- `$<-.ibex_tbl`

`[<-.ibex_tbl` <- function(x, i, value) {
    class <- oldClass(x)
    x <- unclass(x)
    x[i] <- value
    structure(x, class = class)
}

ibex_column <- function(x, name) {
    if (name %in% names(x)) return(collect(x)[[name]])
    # As a tibble does.
    rlang::warn(paste0("Unknown column: `", name, "`."))
    NULL
}

ibex_column2 <- function(x, i, ...) {
    if (...length()) {
        rlang::abort("An ibex_tbl has no rows to index until you collect() it.")
    }
    if (length(i) != 1L || is.na(i) || !(is.character(i) || is.numeric(i))) {
        rlang::abort("`[[` on an ibex_tbl takes one column name or position.")
    }
    if (is.character(i)) return(ibex_column(x, i))
    if (!i %in% seq_along(names(x))) {
        rlang::abort(paste0("There is no column ", i, ": `[[` takes one column of the ", length(names(x)), "."))
    }
    collect(x)[[i]]
}

# `t["x"]` and `t[, "x"]` select columns and stay lazy.
ibex_columns <- function(x, i, j, ..., drop = FALSE) {
    # `t[i]` has two arguments besides `drop`, and `t[i, ]` has three.
    columns_only <- nargs() - (!missing(drop)) == 2L
    if (...length() || (!columns_only && !missing(i))) {
        rlang::abort("An ibex_tbl has no rows to index until you collect() it. Use filter() or slice_head().")
    }
    if (!isFALSE(drop)) {
        rlang::abort("`[` on an ibex_tbl always gives a table. Use `[[` or pull() for a vector.")
    }
    if (if (columns_only) missing(i) else missing(j)) return(x)
    columns <- names(x)
    wanted <- if (columns_only) i else j
    names <- unname(stats::setNames(columns, columns)[wanted])
    if (anyNA(names)) {
        unknown <- if (is.logical(wanted)) length(wanted) else wanted[is.na(names)]
        rlang::abort(paste0("There is no column ", paste0("`", unknown, "`", collapse = ", "), "."))
    }
    if (anyDuplicated(names)) {
        rlang::abort("`[` on an ibex_tbl cannot select a column twice.")
    }
    # As in dplyr, a grouping column that goes leaves the others.
    x$groups <- intersect(x$groups, names)
    ibex_select_impl(x, stats::setNames(match(names, columns), names))
}

ibex_column_assign <- function(x, ..., value) {
    rlang::abort("A column of an ibex_tbl cannot be assigned to. Use mutate(), or collect() first.")
}

as.list.ibex_tbl <- function(x, ...) as.list(collect(x))

str.ibex_tbl <- function(object, ...) {
    print(object)
    invisible(NULL)
}

names.ibex_tbl <- function(x) x$schema$names

tbl_vars.ibex_tbl <- function(x) names(x)

dim.ibex_tbl <- function(x) {
    rows <- x$schema$rows
    c(if (is.na(rows)) NA_integer_ else as.integer(rows), length(x$schema$names))
}

ibex_schema_proxy <- function(x) {
    columns <- Map(function(type, categorical, timezone, levels) {
        if (isTRUE(categorical) || identical(type, "Categorical")) {
            return(ibex_restore_factor(factor(), levels))
        }
        zone <- if (length(timezone) && !is.na(timezone) && nzchar(timezone)) timezone else "UTC"
        switch(
            type,
            Int64 = integer(),
            Float64 = double(),
            Bool = logical(),
            String = character(),
            Date = as.Date(numeric(), origin = "1970-01-01"),
            Timestamp = as.POSIXct(numeric(), origin = "1970-01-01", tz = zone),
            logical()
        )
    }, x$schema$types, x$schema$categorical, x$schema$timezone, x$schema$levels)
    stats::setNames(columns, x$schema$names)
}

ibex_append_step <- function(x, step, schema = x$schema, groups = x$groups,
                             ordering = x$ordering, scalars = x$captured_scalars) {
    ibex_assert_live(x)
    # Release the caller's table the moment the plan stops being one whose rows
    # and row order match it. Reuse is the only reason it is held, so holding it
    # past that point would extend a lifetime for nothing -- and a plan that
    # filters, sorts, joins or aggregates can never use it again.
    if (!identical(step$kind, "update") || length(step$groups) || length(groups)) {
        x$source_frame <- NULL
    }
    x$steps <- c(x$steps, list(step))
    x$schema <- schema
    x$groups <- groups
    x$ordering <- ordering
    x$captured_scalars <- scalars
    inferred <- ibex_infer_plan_schema(x)
    x$schema <- inferred$schema
    x["rendered"] <- list(inferred$rendered)
    x
}

# Use the core's proofs when it can describe the plan. Match by name so a
# missing field cannot transfer a type or nullability proof to another column.
ibex_infer_plan_schema <- function(x) {
    schema <- x$schema
    schema$nullable <- rep(TRUE, length(schema$names))
    # Between the fields of a windowed mutate() the window is still pending, but
    # the steps so far carry it already. A pending window refuses to render, which
    # would lose every proof.
    x$pending_window <- NULL
    rendered <- NULL
    inferred <- tryCatch({
        query <- ibex_compile_plan(x)
        rendered <- query$rendered
        .Call(
            ibex_c_session_infer_schema, x$session, query$code,
            if (length(query$scalars)) query$scalars else NULL
        )
    }, error = function(e) NULL)
    if (!is.null(inferred)) {
        pos <- match(schema$names, inferred$names)
        schema$nullable <- ifelse(is.na(pos), TRUE, inferred$nullable[pos])
        types <- inferred$types[pos]
        known <- !is.na(types)
        schema$types[known] <- types[known]
        schema$categorical[known] <- types[known] == "Categorical"
    }
    list(schema = schema, rendered = rendered)
}

ibex_render_expr <- function(expr, captures, redact) {
    if (is.character(expr)) return(expr)
    render <- function(x) ibex_render_expr(x, captures, redact)
    switch(expr$kind,
        column = ibex_quote_identifier(expr$name),
        capture = {
            binding <- captures[[expr$id]]
            paste0("^", binding, if (redact) paste0("<", expr$r_class, ">") else "")
        },
        call = {
            args <- vapply(expr$args, render, character(1))
            named <- nzchar(names(expr$args) %||% rep("", length(args)))
            args[named] <- paste0(names(args)[named], " = ", args[named])
            paste0(expr$name, "(", paste(args, collapse = ", "), ")")
        },
        fragment = paste(vapply(expr$parts, render, character(1)), collapse = expr$sep)
    )
}

ibex_render_fields <- function(fields, captures, redact) {
    paste(vapply(fields, function(field) {
        name <- ibex_quote_identifier(field$name)
        code <- ibex_render_expr(field$code, captures, redact)
        if (identical(code, name)) code else paste0(name, " = ", code)
    }, character(1)), collapse = ", ")
}

# Allocate once across the whole query so copied branches share their original
# captures and independent branches never shadow one another's bindings.
ibex_plan_names <- function(x) {
    names <- c(x$source, x$source_names, x$schema$names, x$groups)
    for (step in x$steps) {
        names <- c(names, step$names, step$groups,
                   vapply(step$fields, `[[`, character(1), "name"),
                   unlist(step$mappings, use.names = FALSE))
        if (step$kind %in% c("join", "rbind")) names <- c(names, ibex_plan_names(step$right))
    }
    names
}

ibex_compile_plan <- function(x, redact = FALSE, observe = NULL) {
    scalars <- x$captured_scalars
    ids <- names(scalars)
    bindings <- character(length(ids))
    if (length(ids)) {
        occupied <- ibex_plan_names(x)
        candidates <- sprintf("__ibex_dplyr_scalar_%04d", seq_len(length(ids) + length(occupied)))
        bindings <- head(setdiff(candidates, occupied), length(ids))
    }
    bound <- stats::setNames(scalars, bindings)
    # An environment, which finds each of many names at once.
    captures <- list2env(as.list(stats::setNames(bindings, ids)), parent = emptyenv())
    # The next step adds to this query's text, so keep it for `ibex_append_step()`.
    # A run that observes joins puts other text in their place.
    from <- if (!redact && is.null(observe)) x$rendered
    code <- ibex_render_steps(x, captures, redact, observe, bound,
                              from = if (ibex_still_rendered(from, x, bindings, ids)) from)
    list(
        code = code, scalars = bound,
        rendered = if (!redact && is.null(observe)) {
            list(code = code, steps = length(x$steps), ids = ids, bindings = bindings)
        }
    )
}

# Whether the text kept with a plan is still that of its first steps: each value
# captured by then goes by the name it had. A later step may have claimed one.
ibex_still_rendered <- function(rendered, x, bindings, ids) {
    if (is.null(rendered) || rendered$steps > length(x$steps)) return(FALSE)
    held <- seq_along(rendered$ids)
    identical(rendered$ids, ids[held]) && identical(rendered$bindings, bindings[held])
}

ibex_render_window <- function(window) {
    paste0("window ", window$duration, if (isTRUE(window$aligned)) " aligned" else "")
}

ibex_render_steps <- function(x, captures, redact, observe = NULL, scalars = NULL, from = NULL) {
    ibex_assert_live(x)
    if (!is.null(x$pending_window)) {
        rlang::abort("window() must be followed by mutate() before execution.",
                     class = "ibex_unsupported")
    }
    code <- x$source
    steps <- x$steps
    if (!is.null(from)) {
        code <- substr(from$code, 1L, nchar(from$code) - 1L)  # without its `;`
        steps <- steps[-seq_len(from$steps)]
    }
    for (step in steps) {
        code <- switch(
            step$kind,
            filter = paste0(code, "[filter ", paste(vapply(step$predicates, ibex_render_expr, character(1), captures, redact), collapse = " && "), "]"),
            project = paste0(code, "[select { ", ibex_render_fields(step$fields, captures, redact), " }]"),
            rename = paste0(code, "[rename { ", paste(vapply(step$mappings, function(mapping) {
                paste0(ibex_quote_identifier(mapping$new), " = ", ibex_quote_identifier(mapping$old))
            }, character(1)), collapse = ", "), " }]"),
            update = paste0(
                code, "[", if (!is.null(step$window)) paste0(ibex_render_window(step$window), ", ") else "",
                "update { ", ibex_render_fields(step$fields, captures, redact), " }",
                if (length(step$groups)) paste0(", by { ", paste(vapply(step$groups, ibex_quote_identifier, character(1)), collapse = ", "), " }") else "",
                "]"
            ),
            aggregate = paste0(
                code, "[select { ", ibex_render_fields(step$fields, captures, redact), " }",
                if (length(step$groups)) paste0(", by { ", paste(vapply(step$groups, ibex_quote_identifier, character(1)), collapse = ", "), " }") else "",
                "]"
            ),
            timeframe = paste0("as_timeframe(", code, ", ", ibex_quote_string(step$index), ")"),
            resample = paste0(
                code, "[resample ", step$duration, if (isTRUE(step$aligned)) " aligned" else "",
                ", select { ", ibex_render_fields(step$fields, captures, redact), " }",
                if (length(step$groups)) paste0(", by { ", paste(vapply(step$groups, ibex_quote_identifier, character(1)), collapse = ", "), " }") else "",
                "]"
            ),
            order = paste0(code, "[order { ", paste(vapply(seq_along(step$names), function(i) {
                paste(ibex_quote_identifier(step$names[[i]]), if (step$descending[[i]]) "desc" else "asc")
            }, character(1)), collapse = ", "), " }]"),
            slice = paste0(
                code, "[", step$direction, " ", step$n,
                if (length(step$groups)) paste0(", by { ", paste(vapply(step$groups, ibex_quote_identifier, character(1)), collapse = ", "), " }") else "",
                "]"
            ),
            melt = paste0(code, "[melt { ", paste(vapply(step$names, ibex_quote_identifier, character(1)), collapse = ", "), " }]"),
            dcast = paste0(
                code, "[dcast ", ibex_quote_identifier(step$key), ", select ", ibex_quote_identifier(step$value),
                ", by { ", paste(vapply(step$names, ibex_quote_identifier, character(1)), collapse = ", "), " }]"
            ),
            rbind = paste0("rbind(", code, ", ",
                           sub(";$", "", ibex_render_steps(step$right, captures, redact, observe, scalars)), ")"),
            distinct = paste0(code, "[distinct { ", paste(vapply(step$names, ibex_quote_identifier, character(1)), collapse = ", "), " }]"),
            join = paste0(
                "(", code,
                ibex_join_operator(if (is.null(observe)) step$join_kind else step$observed_kind %||% step$join_kind),
                sub(";$", "", ibex_render_steps(step$right, captures, redact, observe, scalars)),
                # A cross join has no keys, and Ibex has no spelling for an
                # empty `on`. Every other kind carries at least one.
                if (!is.null(step$predicate)) {
                    paste0(" on ", ibex_render_expr(step$predicate, captures, redact))
                } else if (length(step$keys)) {
                    paste0(" on { ",
                           paste(vapply(seq_along(step$keys), function(i) {
                               left <- step$keys[[i]]
                               right <- step$right_keys[[i]]
                               # `a` is Ibex's shorthand for `a = a`. Spelling
                               # the pair out only when it differs keeps the
                               # rendered plan the one a reader would write.
                               if (identical(left, right)) {
                                   ibex_quote_identifier(left)
                               } else {
                                   paste0(ibex_quote_identifier(left), " = ",
                                          ibex_quote_identifier(right))
                               }
                           }, character(1)), collapse = ", "),
                           " }")
                } else "",
                # Ibex refuses a non-key collision without this clause, and its
                # two-suffix form is exactly dplyr's `suffix` argument, so the
                # names come out right without a rename pass afterwards.
                if (isTRUE(step$strict_asof)) " strict" else "",
                if (isTRUE(step$all_ties)) " ties all" else "",
                if (length(step$suffix) == 2L) {
                    paste0(" suffix { ", ibex_quote_string(step$suffix[[1]]), ", ",
                           ibex_quote_string(step$suffix[[2]]), " }")
                } else "",
                # Trails the suffix clause, which is where Ibex's grammar wants
                # it. `never` is the default, so only `equal` needs saying --
                # and saying it is what tells the core to withdraw the key's
                # non-null proof, since a null key now matches.
                if (identical(step$null_match, "equal")) " nulls equal" else "",
                if (!is.null(step$take)) paste(" take", step$take) else "",
                ")"
            ),
            rlang::abort(paste0("Unknown ibex lazy-plan step: ", step$kind))
        )
        if (!is.null(observe) && !is.null(step$join_diagnostic)) {
            code <- observe(code, step$join_diagnostic, scalars)
        }
    }
    paste0(code, ";")
}

ibex_render_plan <- function(x, redact = FALSE) {
    ibex_compile_plan(x, redact)$code
}

show_query.ibex_tbl <- function(x, ...) {
    cat("<Ibex lazy query>\n", ibex_render_plan(x, redact = TRUE), "\n", sep = "")
    invisible(x)
}

print.ibex_tbl <- function(x, ..., n = NULL, width = NULL) {
    ibex_assert_live(x)
    dims <- if (is.na(x$schema$rows)) "? rows" else paste0(format(x$schema$rows, scientific = FALSE), " rows")
    cat("# ibex_tbl [", dims, " x ", length(x$schema$names), "]\n", sep = "")
    cat("# Source: ", x$display_name, "\n", sep = "")
    if (length(x$groups)) cat("# Groups: ", paste(x$groups, collapse = ", "), "\n", sep = "")
    if (length(x$schema$names)) {
        columns <- paste0(x$schema$names, " <", x$schema$types, ifelse(x$schema$nullable, "?", ""), ">")
        cat("# Columns: ", paste(columns, collapse = ", "), "\n", sep = "")
    }
    cat("# Query: ", ibex_compile_plan(x, redact = TRUE)$code, "\n", sep = "")
    invisible(x)
}

# The R class `collect()` produces for each Ibex column type. A source column
# may only be handed back verbatim when its class already equals the one a full
# collect would have produced -- otherwise the two paths would disagree about
# the type of the same query's result. An R `integer` bound as Int64 comes back
# as a double, for instance, and a `character` bound with
# `categorical_strings = TRUE` comes back as a factor; neither is reusable.
ibex_collect_class <- c(
    Float64 = "numeric", Int64 = "numeric", String = "character",
    Categorical = "factor", Bool = "logical", Date = "Date", Timestamp = "POSIXct"
)

# Which output columns can be served from the caller's own R vectors.
#
# Materializing a column out of Ibex costs what its bytes cost -- ~3ms per 8M
# doubles, ~10ms for 8M dictionary codes -- and a `mutate` re-materializes every
# column it did not touch. Those columns are, by construction, the ones the
# caller already holds: same values, same order, same rows.
#
# The plan therefore has to be one that changes neither the row set nor its
# order, which restricts this to a chain of ungrouped `update` steps. A filter,
# a sort, a join, a distinct, an aggregate or a grouped update all break the
# correspondence and disqualify the whole plan. Returns NULL when nothing can be
# reused, in which case the caller collects normally.
#
# The reference to the caller's table is a strong one, and deliberately narrow
# because of it: R can only weakly reference environments and external pointers,
# never a data frame, so there is no way to hold one that a collection can take
# back. `ibex_append_step()` therefore drops it at the first step that makes
# reuse impossible, which bounds the retention to plans that can actually use
# it. While the caller still holds the table -- the ordinary case, since they
# are the one who passed it -- this costs nothing at all.
ibex_reusable_source_columns <- function(x) {
    if (is.null(x$source_frame) || !length(x$steps) || length(x$groups)) {
        return(NULL)
    }
    derived <- character()
    for (step in x$steps) {
        if (!identical(step$kind, "update") || length(step$groups)) {
            return(NULL)
        }
        derived <- c(derived, vapply(step$fields, `[[`, character(1), "name"))
    }

    source <- x$source_frame

    candidates <- setdiff(x$schema$names, derived)
    keep <- candidates[vapply(candidates, function(name) {
        if (!name %in% names(source)) return(FALSE)
        type <- x$schema$types[[match(name, x$schema$names)]]
        expected <- ibex_collect_class[[type]] %||% NA_character_
        !is.na(expected) && identical(class(source[[name]])[[1]], expected)
    }, logical(1))]
    if (!length(keep)) {
        return(NULL)
    }
    list(source = source, reuse = keep)
}

# Collect a plan while serving `reusable$reuse` from the caller's own vectors.
#
# Ibex is asked for exactly the columns that are left, via a projection appended
# to the plan, and the result is reassembled in the schema's column order so it
# is indistinguishable from a full collect.
ibex_collect_reusing <- function(x, reusable, format) {
    wanted <- setdiff(x$schema$names, reusable$reuse)
    computed <- NULL
    if (length(wanted)) {
        projected <- x
        projected$steps <- c(
            x$steps,
            list(list(kind = "project", fields = lapply(wanted, function(name) {
                list(name = name, code = ibex_quote_identifier(name))
            })))
        )
        computed <- collect(projected, format = "data.frame")
    }

    columns <- lapply(x$schema$names, function(name) {
        if (name %in% reusable$reuse) reusable$source[[name]] else computed[[name]]
    })
    names(columns) <- x$schema$names
    if (identical(format, "data.frame")) {
        return(as.data.frame(columns, stringsAsFactors = FALSE, optional = TRUE))
    }
    tibble::as_tibble(columns)
}

ibex_warn_join_repeats <- function(rows, both) {
    if (rows[[1L]] == 0 || (both && rows[[2L]] == 0)) return(invisible(NULL))
    if (both) {
        message <- c(
            "Detected an unexpected many-to-many relationship between `x` and `y`.",
            i = sprintf("Row %.0f of `x` matches multiple rows in `y`.", rows[[1L]]),
            i = sprintf("Row %.0f of `y` matches multiple rows in `x`.", rows[[2L]]),
            i = 'If a many-to-many relationship is expected, set `relationship = "many-to-many"` to silence this warning.'
        )
        class <- "dplyr_warning_join_relationship_many_to_many"
    } else {
        message <- c(
            "Each row in `x` is expected to match at most 1 row in `y`.",
            i = sprintf("Row %.0f of `x` matches multiple rows.", rows[[1L]]),
            i = 'If multiple matches are expected, set `multiple = "all"` to silence this warning.'
        )
        class <- "dplyr_warning_join_matches_multiple"
    }
    rlang::warn(message, class = c(class, "dplyr_warning_join", "dplyr_warning"))
}

# The promises of a validated join, in the bits the native scan reads.
ibex_join_promises <- c(x_once = 1, y_once = 2, x_matched = 4, y_matched = 8)

# What dplyr raises for the first promise the pairs broke.
ibex_abort_join_promise <- function(promise, row, relationship) {
    once <- c(x = "Each row in `x` must match at most 1 row in `y`.",
              y = "Each row in `y` must match at most 1 row in `x`.")
    repeated <- paste0("dplyr_error_join_relationship_", gsub("-", "_", relationship, fixed = TRUE))
    problem <- switch(
        promise,
        x_once = list(once[["x"]], sprintf("Row %.0f of `x` matches multiple rows in `y`.", row), repeated),
        y_once = list(once[["y"]], sprintf("Row %.0f of `y` matches multiple rows in `x`.", row), repeated),
        x_matched = list("Each row of `x` must have a match in `y`.",
                         sprintf("Row %.0f of `x` does not have a match.", row),
                         "dplyr_error_join_matches_nothing"),
        y_matched = list("Each row of `y` must be matched by `x`.",
                         sprintf("Row %.0f of `y` was not matched.", row),
                         "dplyr_error_join_matches_remaining")
    )
    rlang::abort(c(problem[[1L]], i = problem[[2L]]), call = NULL,
                 class = c(problem[[3L]], "dplyr_error_join", "dplyr_error"))
}

# Materialize observed pairs at their join boundary so a downstream filter,
# projection or slice cannot remove the evidence before the warning is checked.
# Keep the intermediate in the native session and scan it once for repeats.
ibex_plan_joins <- function(x) {
    any(vapply(x$steps, function(step) {
        step$kind == "join" || (step$kind == "rbind" && ibex_plan_joins(step$right))
    }, logical(1)))
}

ibex_execute_plan <- function(x, execute) {
    bindings <- new.env(parent = emptyenv())
    on.exit({
        for (binding in as.list(bindings)) .Call(ibex_c_session_erase, x$session, binding)
    })
    observe <- function(code, diagnostic, scalars) {
        # A join run as a wider one, to see the rows it would drop, drops them now.
        dropped <- if (length(diagnostic$present)) {
            paste0("[filter ", paste0("!is_null(", vapply(diagnostic$present, ibex_quote_identifier, character(1)),
                                      ")", collapse = " && "), "]")
        }
        binding <- bindings[[diagnostic$id]]
        if (!is.null(binding)) return(paste0(binding, dropped))
        binding <- ibex_new_binding_name(x$session, "observed_join")
        bindings[[diagnostic$id]] <- binding
        session_eval(x$session, paste0("let ", binding, " = collect(", code, ");"),
                     scalars = if (length(scalars)) scalars else NULL)
        pairs <- binding
        if (!diagnostic$ordered) {
            # The scan needs the pairs in dplyr's match order, and the query
            # goes on with the join's own rows. Sort the positions separately.
            pairs <- ibex_new_binding_name(x$session, "observed_pairs")
            bindings[[pairs]] <- pairs
            positions <- paste(vapply(diagnostic$positions, ibex_quote_identifier, character(1)),
                               collapse = ", ")
            session_eval(x$session, paste0("let ", pairs, " = collect(", binding, "[select { ",
                                           positions, " }][order { ", positions, " }]);"))
        }
        # The promise broken, the row that broke it, and the pairs before that one.
        broken <- if (length(diagnostic$promises)) {
            .Call(ibex_c_session_join_broken_promise, x$session, pairs,
                  diagnostic$positions[[1L]], diagnostic$positions[[2L]],
                  sum(ibex_join_promises[diagnostic$promises]))
        } else {
            c(0, 0, 2^53)
        }
        if (diagnostic$warns) {
            rows <- .Call(ibex_c_session_join_repeats, x$session, pairs,
                          diagnostic$positions[[1L]], diagnostic$positions[[2L]], diagnostic$both, broken[[3L]])
            ibex_warn_join_repeats(rows, diagnostic$both)
        }
        if (broken[[1L]] != 0) {
            ibex_abort_join_promise(names(ibex_join_promises)[match(broken[[1L]], ibex_join_promises)],
                                    broken[[2L]], diagnostic$relationship)
        }
        paste0(binding, dropped)
    }
    observed <- ibex_plan_joins(x)
    query <- ibex_compile_plan(x, observe = if (observed) observe)
    execute(query, length(bindings) > 0L)
}

collect.ibex_tbl <- function(x, ..., format = c("tibble", "data.frame", "nanoarrow")) {
    format <- match.arg(format)
    ibex_assert_live(x)
    if (!identical(format, "nanoarrow")) {
        reusable <- ibex_reusable_source_columns(x)
        if (!is.null(reusable)) {
            return(ibex_collect_reusing(x, reusable, format))
        }
    }
    native_format <- if (identical(format, "nanoarrow")) "nanoarrow" else "data.frame"
    result <- tryCatch(
        ibex_execute_plan(x, function(query, observed) session_eval(
            x$session,
            query$code,
            scalars = if (length(query$scalars)) query$scalars else NULL,
            format = native_format
        )),
        error = function(e) {
            if (inherits(e, "dplyr_error_join")) rlang::cnd_signal(e)
            rlang::abort("Ibex failed while executing a lazy dplyr query.", parent = e, class = "ibex_execution_error")
        }
    )
    if (identical(format, "nanoarrow")) return(result)
    result <- ibex_restore_factors(result, x$schema)
    if (identical(format, "data.frame")) return(result)
    result <- tibble::as_tibble(result, .name_repair = "minimal")
    if (length(x$groups)) {
        result <- rlang::inject(dplyr::group_by(result, !!!rlang::syms(x$groups)))
    }
    result
}

compute.ibex_tbl <- function(x, name = NULL, temporary = TRUE, ...) {
    ibex_assert_live(x)
    binding <- ibex_new_binding_name(x$session, "compute")
    ibex_execute_plan(x, function(query, observed) {
        code <- sub(";$", "", query$code)
        session_eval(x$session, paste0("let ", binding, " = collect(", code, ");"),
                     scalars = if (length(query$scalars)) query$scalars else NULL)
    })
    info <- ibex_table_info(x$session, binding)
    new_ibex_tbl(
        session = x$session,
        source = binding,
        schema = ibex_schema_from_info(info, stats::setNames(x$schema$levels, x$schema$names)),
        generation = info$generation,
        groups = x$groups,
        ordering = x$ordering,
        time_index = if (length(info$time_index)) info$time_index[[1]] else NULL,
        fallback_policy = x$fallback_policy,
        display_name = name %||% binding
    )
}

as.data.frame.ibex_tbl <- function(x, row.names = NULL, optional = FALSE, ...) {
    collect(x, format = "data.frame")
}

as_tibble.ibex_tbl <- function(x, ...) collect(x, format = "tibble")

pull.ibex_tbl <- function(.data, var = -1, name = NULL, ...) {
    var <- rlang::enquo(var)
    name <- rlang::enquo(name)
    dplyr::pull(collect(.data), var = !!var, name = !!name, ...)
}

ibex_unsupported <- function(message, expr = NULL) {
    label <- if (is.null(expr)) NULL else rlang::expr_text(expr)
    rlang::abort(message, class = "ibex_unsupported", expression = label)
}

ibex_fallback <- function(x, verb, condition, replay) {
    expression <- condition$expression %||% condition$message
    problem <- if (isTRUE(condition$whole_verb)) {
        paste0("Ibex has no native ", verb, "()")
    } else {
        paste0("Ibex cannot translate `", expression, "` in ", verb, "()")
    }
    if (identical(x$fallback_policy, "error")) {
        rlang::abort(
            paste0(sub("^Ibex cannot", "Cannot", problem), ". Call collect() explicitly or choose a collection fallback."),
            parent = condition,
            class = "ibex_translation_error"
        )
    }
    if (!is.null(x$pending_window)) {
        rlang::abort(c(paste0(problem, ", and R has no window() to run it in."),
                       i = "collect() first, or use a function that runs in Ibex."),
                     parent = condition, class = "ibex_translation_error")
    }
    if (identical(x$fallback_policy, "r")) return(ibex_replay_in_r(x, verb, condition, replay))
    if (identical(x$fallback_policy, "warn")) {
        rlang::warn(
            paste0(problem, "; collected native prefix and continuing in local dplyr."),
            class = "ibex_fallback_warning"
        )
    }
    replay(collect(x))
}

ibex_with_fallback <- function(x, verb, native, replay) {
    tryCatch(native(), ibex_unsupported = function(e) ibex_fallback(x, verb, e, replay))
}

ibex_capture_scalar <- function(state, value, expr) {
    if (length(value) != 1L || !is.atomic(value) || is.object(value) && !inherits(value, c("Date", "POSIXct"))) {
        ibex_unsupported("Captured values must be supported length-one scalars.", expr)
    }
    missing <- is.na(value)
    if (missing && inherits(value, c("Date", "POSIXct"))) {
        # A typed null in Ibex. R may store the NA as a logical or a NaN; the
        # attributes hold the time zone.
        value[] <- NA
        storage.mode(value) <- "double"
    } else if (is.double(value) && is.nan(value)) {
        ibex_unsupported("Captured NaN values are not supported by the scalar bridge.", expr)
    }
    if (!is.logical(value) && !is.integer(value) && !is.double(value) && !is.character(value) &&
        !inherits(value, c("Date", "POSIXct"))) {
        ibex_unsupported("Captured value has no Ibex scalar representation.", expr)
    }
    ibex_dplyr_state$capture_id <- ibex_dplyr_state$capture_id + 1
    id <- as.character(ibex_dplyr_state$capture_id)
    state$scalars[[id]] <- value
    type <- if (inherits(value, "Date")) "Date" else if (inherits(value, "POSIXct")) "Timestamp" else if (is.logical(value)) "Bool" else if (is.integer(value)) "Int64" else if (is.double(value)) "Float64" else "String"
    result <- ibex_expr_result(list(kind = "capture", id = id, r_class = class(value)[[1]]), type, missing)
    # R's plain `NA` is logical, and takes the type of whatever it meets.
    if (missing && type == "Bool") result$plain_na <- TRUE
    result
}

# The code of `values`, a vector without missing ones, as one Ibex Series. The
# class tells the bridge so.
ibex_capture_series <- function(state, values) {
    ibex_dplyr_state$capture_id <- ibex_dplyr_state$capture_id + 1
    id <- as.character(ibex_dplyr_state$capture_id)
    state$scalars[[id]] <- structure(list(values), class = "ibex_series")
    list(kind = "capture", id = id, r_class = class(values)[[1]])
}

# `value`, or for a plain NA the NA of `type`.
ibex_adapt_na <- function(value, type, state, expr) {
    if (!isTRUE(value$plain_na)) return(value)
    na <- switch(type, Int64 = NA_integer_, Float64 = NA_real_, String = , Categorical = NA_character_,
                 Date = as.Date(NA), Timestamp = as.POSIXct(NA), NULL)
    if (is.null(na)) return(value)
    state$scalars[[value$code$id]] <- NULL
    ibex_capture_scalar(state, na, expr)
}

ibex_fragment <- function(..., sep = "") {
    list(kind = "fragment", parts = list(...), sep = sep)
}

ibex_call <- function(name, args) {
    list(kind = "call", name = name, args = args)
}

# `zone` is that of the input, and read only where a date must become a time.
ibex_translate_default <- function(default, type, env, state, expr, zone = "") {
    if (is.null(default)) return("null")
    scalar <- tryCatch(rlang::eval_bare(default, env), error = function(e) NULL)
    if (length(scalar) == 1L && type == "Date" && inherits(scalar, "POSIXct")) {
        scalar <- ibex_midnight_date(scalar, expr)
    } else if (length(scalar) == 1L && type == "Timestamp" && inherits(scalar, "Date")) {
        scalar <- ibex_date_midnight(scalar, zone, expr)
    }
    class <- switch(type, Date = "Date", Timestamp = "POSIXct", NULL)
    if (length(scalar) == 1L && !is.null(class) && inherits(scalar, class)) {
        if (is.na(scalar)) return("null")
        return(ibex_capture_scalar(state, scalar, expr)$code)
    }
    if (length(scalar) != 1L || is.object(scalar)) {
        ibex_unsupported("The default must be a scalar of the input type.", expr)
    }
    # As in dplyr, a number or a logical takes the type of the input if it keeps
    # its value: `0` is a default for an integer, and `2.5` is not.
    target <- switch(type, Int64 = "integer", Float64 = "double", Bool = "logical", NULL)
    if (!is.null(target) && typeof(scalar) %in% c("logical", "integer", "double")) {
        cast <- suppressWarnings(as.vector(scalar, target))
        if (is.na(scalar) || (!is.na(cast) && cast == scalar)) scalar <- cast
    }
    if (type == "Float64" && is.nan(scalar)) return("0.0 / 0.0")
    if (is.na(scalar)) {
        if (!is.nan(scalar) && typeof(scalar) %in%
            c("logical", target, if (type == "String") "character")) return("null")
    } else {
        capture <- ibex_capture_scalar(state, scalar, expr)
        if (identical(capture$type, type)) return(capture$code)
    }
    ibex_unsupported("The default must be a scalar of the input type.", expr)
}

ibex_expr_result <- function(code, type = "Unknown", nullable = TRUE, aggregate = FALSE,
                             refs = character(), rank = FALSE, ordered = rank) {
    list(code = code, type = type, nullable = nullable, aggregate = aggregate,
         refs = unique(refs), rank = rank, ordered = ordered)
}

ibex_column_expr <- function(name, x, state) {
    if (name %in% state$created) {
        # The value an earlier field of this summarise() gave the group.
        if (!is.null(state$fields[[name]])) return(state$fields[[name]])
        ibex_unsupported(paste0("`", name, "` is an earlier field of the same summarise()."), as.name(name))
    }
    pos <- match(name, x$schema$names)
    if (is.na(pos)) ibex_unsupported(paste0("Unknown column `", name, "`."), as.name(name))
    if (!is.null(state$used_columns)) state$used_columns <- union(state$used_columns, name)
    result <- ibex_expr_result(
        list(kind = "column", name = name), x$schema$types[[pos]], x$schema$nullable[[pos]], FALSE, name
    )
    result$levels <- x$schema$levels[[pos]]
    result
}

# The function a call to `name` runs. As in R, a variable of that name that is
# not a function does not hide it: `n()` works next to `n <- 10`.
ibex_called_function <- function(name, env) {
    tryCatch(get0(name, envir = env, mode = "function"), error = function(e) NULL)
}

# The functions the translator knows by their bare names: the function each name
# has to run, and what the translator calls it. Built once, on first use.
ibex_known_calls <- function() {
    if (!is.null(ibex_dplyr_state$known_calls)) return(ibex_dplyr_state$known_calls)
    names <- list(
        base = c("abs", "log", "sqrt", "exp", "ceiling", "floor", "trunc", "pmin", "pmax", "sum",
                 "mean", "min", "max", "is.na", "is.nan", "as.Date", "ifelse",
                 "cut", "factor", "ordered", "as.factor", ibex_text_calls$base, ibex_number_calls$base,
                 ibex_date_calls$base, ibex_summary_calls$base, ibex_window_calls$base, ibex_everyday_calls$base),
        stats = c("median", "cor", "sd", ibex_summary_calls$stats, ibex_everyday_calls$stats),
        utils = ibex_everyday_calls$utils,
        dplyr = c("coalesce", "between", "if_else", "case_when", "first", "last", "nth", "n", "n_distinct",
                  "desc", intersect(ibex_window_calls$dplyr, getNamespaceExports("dplyr")), "across", "pick", "if_any", "if_all",
                  intersect(ibex_number_calls$dplyr, getNamespaceExports("dplyr"))),
        ibex = c("rolling_sum", "rolling_mean", "rolling_min", "rolling_max", "rolling_count", "rolling_median",
                 "rolling_std", "rolling_ewma", "rolling_quantile", "rolling_skew", "rolling_kurtosis",
                 "rolling_cov", "rolling_corr", "rolling_beta",
                 "rolling_first", "rolling_last", "window_start", "window_end")
    )
    known <- new.env(parent = emptyenv())
    for (package in names(names)) {
        for (name in names[[package]]) {
            known[[name]] <- list(fn = get(name, envir = asNamespace(package)),
                                  identity = paste0(package, "::", name))
        }
    }
    ibex_dplyr_state$known_calls <- known
    known
}

ibex_call_identity <- function(head, env) {
    if (is.call(head) && identical(head[[1]], as.name("::")) && length(head) == 3L) {
        package <- as.character(head[[2]])
        name <- as.character(head[[3]])
        identity <- paste0(package, "::", name)
        known <- identical(ibex_known_calls()[[name]]$identity, identity) || name %in% ibex_optional_calls[[package]]
        return(if (known) identity)
    }
    if (!is.symbol(head)) return(NULL)
    name <- as.character(head)
    known <- ibex_known_calls()[[name]]
    packages <- names(Filter(function(names) name %in% names, ibex_optional_calls))
    if (is.null(known) && !length(packages)) return(NULL)
    fn <- ibex_called_function(name, env)
    if (!is.null(known) && identical(fn, known$fn)) return(known$identity)
    # Ibex does not need these packages, which may be loaded after the first query.
    for (package in packages) {
        if (isNamespaceLoaded(package) && identical(fn, getExportedValue(package, name))) {
            return(paste0(package, "::", name))
        }
    }
    NULL
}

# Functions the translator knows from packages that Ibex does not depend on.
ibex_optional_calls <- list(
    data.table = c("fifelse", "year", "month", "mday", "hour", "minute", "second", "wday", "yday", "isoweek", "quarter"),
    lubridate = c("ymd", "mdy", "dmy", "ymd_hms", "ymd_hm", "year", "month", "day", "mday", "hour", "minute", "second", "wday", "yday", "week", "isoweek",
                  "isoyear", "quarter", "semester", "days_in_month", "leap_year", "am", "pm", "date", "as_date",
                  "make_date", "floor_date", "ceiling_date", "%m+%", "%m-%",
                  "years", "weeks", "days", "hours", "minutes", "seconds",
                  "dweeks", "ddays", "dhours", "dminutes", "dseconds"),
    stringr = c("str_detect", "str_starts", "str_ends", "str_replace", "str_replace_all", "str_remove",
                "str_remove_all", "str_length", "str_sub", "str_trim", "str_c", "str_extract",
                "str_to_upper", "str_to_lower", "str_to_title", "str_count", "str_locate", "str_match", "str_dup",
                "str_pad", "str_trunc", "str_squish", "str_split_i", "word", "str_glue", "str_flatten"),
    tidyr = "replace_na"
)

ibex_text_calls <- list(
    base = c("grepl", "sub", "gsub", "startsWith", "endsWith", "nchar", "substr", "substring", "trimws",
             "as.character", "paste", "paste0", "sprintf", "toupper", "tolower", "regexpr", "strrep", "chartr",
             "formatC", "sapply", "strsplit", "toString"),
    stringr = ibex_optional_calls$stringr
)

# Whether every where() in the selection `expr` asks only for a column's type,
# which the empty proxy of a lazy table can answer.
ibex_selects_by_type <- function(expr, env) {
    if (rlang::is_quosure(expr)) return(ibex_selects_by_type(rlang::quo_get_expr(expr), rlang::quo_get_env(expr)))
    if (!is.call(expr)) return(TRUE)
    if (rlang::is_call(expr, "where", ns = c("", "tidyselect", "dplyr"))) {
        tests <- c("is.numeric", "is.integer", "is.double", "is.character", "is.logical", "is.factor",
                   "is.Date", "is.POSIXct", "is.POSIXt", "is.instant", "is.timepoint",
                   "is_character", "is_logical", "is_integer", "is_double", "inherits")
        predicate <- expr[[length(expr)]]
        body <- if (rlang::is_call(predicate, "function")) {
            predicate[[3]]
        } else if (rlang::is_formula(predicate, lhs = FALSE)) {
            predicate[[2]]
        } else {
            name <- if (is.symbol(predicate) || rlang::is_call(predicate, "::")) as.character(predicate)
            if (length(name) && name[[length(name)]] %in% tests) return(TRUE)
            value <- tryCatch(rlang::eval_bare(predicate, env), error = function(e) NULL)
            if (rlang::is_closure(value)) body(value)
        }
        called <- setdiff(all.names(body), all.vars(body))
        return(length(called) > 0L && all(called %in% c(tests, "::", "!", "&&", "||", "(", "{")))
    }
    all(vapply(as.list(expr)[-1L], ibex_selects_by_type, logical(1), env = env))
}

ibex_require_type_selection <- function(...) {
    for (selection in list(...)) {
        if (!ibex_selects_by_type(selection, baseenv())) {
            ibex_unsupported("A selection that reads the values of a column is not native.", selection)
        }
    }
}

# `expr` with the parameter of a lambda, one of `names`, replaced by `column`.
ibex_substitute_parameter <- function(expr, names, column) {
    if (is.symbol(expr)) return(if (as.character(expr) %in% names) column else expr)
    if (rlang::is_quosure(expr)) {
        return(rlang::quo_set_expr(expr, ibex_substitute_parameter(rlang::quo_get_expr(expr), names, column)))
    }
    # An inner lambda has parameters of its own.
    if (!is.call(expr) || rlang::is_call(expr, c("function", "~"))) return(expr)
    last <- if (rlang::is_call(expr, c("$", "@"))) 2L else length(expr)
    for (i in seq_len(last)[-1L]) {
        if (!rlang::is_missing(expr[[i]]) && !is.null(expr[[i]])) {
            expr[[i]] <- ibex_substitute_parameter(expr[[i]], names, column)
        }
    }
    expr
}

# The function `fn` of an across(), as written, applied to one column.
ibex_across_call <- function(fn, column, extra, env) {
    if (rlang::is_quosure(fn)) return(ibex_across_call(rlang::quo_get_expr(fn), column, extra, rlang::quo_get_env(fn)))
    if (is.null(fn)) return(rlang::new_quosure(column, env))
    if (is.symbol(fn) || rlang::is_call(fn, "::")) {
        return(rlang::new_quosure(as.call(c(list(fn, column), extra)), env))
    }
    if (rlang::is_formula(fn, lhs = FALSE)) {
        parameters <- c(".x", ".", "..1")
        body <- fn[[2]]
        env <- attr(fn, ".Environment") %||% env
    } else if (rlang::is_call(fn, "function")) {
        body <- fn[[3]]
        while (rlang::is_call(body, "{", n = 1L)) body <- body[[2]]
        if (length(extra) || length(fn[[2]]) != 1L || rlang::is_call(body, "{")) {
            return(rlang::new_quosure(as.call(c(list(fn, column), extra)), env))
        }
        parameters <- names(fn[[2]])
    } else {
        ibex_unsupported("The functions of a native across() are names or lambdas.", fn)
    }
    if (length(extra)) ibex_unsupported("Pass further arguments of across() inside a lambda.", fn)
    while (rlang::is_call(body, "{", n = 1L)) body <- body[[2]]
    rlang::new_quosure(ibex_substitute_parameter(body, parameters, column), env)
}

# across(), if_any() or if_all(), as one quosure per column and function, named
# as dplyr names them. dplyr itself resolves the selection and the names, against
# an empty table of the columns' types.
ibex_across_quosures <- function(expr, env, x, groups) {
    matched <- tryCatch(as.list(rlang::call_match(expr, dplyr::across, dots_expand = TRUE))[-1L],
                        error = function(e) ibex_unsupported("Unsupported arguments to across().", expr))
    if (!is.null(matched$.unpack) && !isFALSE(matched$.unpack)) {
        ibex_unsupported("`.unpack` is not native.", expr)
    }
    ibex_require_type_selection(rlang::new_quosure(matched$.cols, env))
    extra <- matched[!names(matched) %in% c(".cols", ".fns", ".names", ".unpack")]
    fns <- matched$.fns
    several <- rlang::is_call(fns, c("list", "c")) &&
        !is.na(match(list(rlang::eval_bare(fns[[1]], env)), list(base::list, base::c)))
    fns <- if (several) as.list(fns)[-1L] else list(fns)

    marks <- lapply(seq_along(fns), function(i) {
        force(i)
        function(x) list(list(column = dplyr::cur_column(), fn = i))
    })
    names(marks) <- names(fns)
    call <- matched[names(matched) %in% c(".cols", ".names")]
    call$.fns <- if (several) marks else marks[[1L]]
    call <- rlang::call2("across", !!!call, .ns = "dplyr")
    proxy <- ibex_schema_proxy(x)
    proxy <- tibble::as_tibble(proxy[setdiff(names(proxy), groups)], .name_repair = "minimal")
    pieces <- tryCatch(dplyr::summarise(proxy, !!rlang::new_quosure(call, env)), error = function(e) {
        # A mistake in the call. Its cause does not mention the proxy.
        while (inherits(e$parent, "error")) e <- e$parent
        rlang::cnd_signal(e)
    })
    lapply(pieces, function(piece) {
        ibex_across_call(fns[[piece[[1L]]$fn]], as.name(piece[[1L]]$column), extra, env)
    })
}

# The fields of `dot`, one argument of a verb: those of an across(), or itself.
ibex_expand_dot <- function(dot, x, groups = x$groups) {
    expr <- rlang::quo_get_expr(dot[[1L]])
    env <- rlang::quo_get_env(dot[[1L]])
    identity <- if (is.call(expr)) ibex_call_identity(expr[[1L]], env)
    if (is.null(identity) || !identity %in% c("dplyr::across", "dplyr::pick")) return(as.list(dot))
    if (any(nzchar(names(dot)))) {
        ibex_unsupported("across() and pick() with a name make a data frame column.", expr)
    }
    if (identity == "dplyr::pick") {
        # pick(a, b) is across(c(a, b)), without a function.
        expr <- rlang::call2("across", rlang::call2("c", !!!as.list(expr)[-1L]))
    }
    ibex_across_quosures(expr, env, x, groups)
}

# if_any() and if_all(), as the `|` or `&` of their predicates.
ibex_translate_if_across <- function(expr, any_of, quo_env, x, context, state, inside_aggregate, drops_missing) {
    operands <- lapply(ibex_across_quosures(expr, quo_env, x, state$groups), function(quo) {
        state$drops_missing <- drops_missing
        ibex_translate_expr(quo, quo_env, x, context, state, inside_aggregate)
    })
    # What the empty selection gives changed between versions of dplyr.
    if (!length(operands)) ibex_unsupported("Native if_any() and if_all() require a column.", expr)
    if (!all(vapply(operands, function(value) identical(value$type, "Bool"), logical(1)))) {
        ibex_unsupported("Native if_any() and if_all() require logical predicates.", expr)
    }
    found <- function(what) any(vapply(operands, `[[`, logical(1), what))
    code <- list(kind = "fragment", parts = unname(lapply(operands, `[[`, "code")),
                 sep = if (any_of) " || " else " && ")
    ibex_expr_result(ibex_fragment("(", code, ")"), "Bool", found("nullable"), found("aggregate"),
                     unlist(lapply(operands, `[[`, "refs"), use.names = FALSE), found("rank"), found("ordered"))
}

# `left` compared with `right`, of one type, where either is a min() or max() that
# is infinite if it has no value; NULL for anything else. The core's extremum is
# null there, and what decides is the place of the infinity: a minimum above every
# value, and a maximum below. Integers stay integers, for as doubles those beyond
# 2^53 would equal their neighbours.
ibex_compare_extrema <- function(left, right, operator) {
    if (is.null(ibex_infinite_extremum(left)) && is.null(ibex_infinite_extremum(right))) return(NULL)
    side <- function(value) {
        extremum <- ibex_infinite_extremum(value)
        missing <- ibex_call("is_null", list(extremum$code %||% value$code))
        list(
            type = extremum$type %||% value$type,
            code = extremum$code %||% value$code,
            place = if (!is.null(extremum)) {
                ibex_fragment("case { ", if (is.null(extremum$missing)) "" else ibex_fragment(extremum$missing, " => null, "),
                              missing, " => ", if (extremum$fn == "min") "1" else "-1", ", else => 0 }")
            } else if (value$nullable) {
                ibex_fragment("case { ", missing, " => null, else => 0 }")
            } else {
                "0"
            }
        )
    }
    l <- side(left)
    r <- side(right)
    if (!identical(l$type, r$type)) return(NULL)
    compare <- function(x, y) ibex_fragment("(", x, " ", operator, " ", y, ")")
    ibex_expr_result(ibex_call("coalesce", list(compare(l$code, r$code), compare(l$place, r$place))), "Bool",
                     left$nullable || right$nullable, left$aggregate || right$aggregate,
                     c(left$refs, right$refs), left$rank || right$rank, left$ordered || right$ordered)
}

# The extremum that `value` is, while it is still that and nothing computed from it.
ibex_infinite_extremum <- function(value) {
    if (!is.null(value$extremum) && identical(value$extremum$of, value$code)) value$extremum
}

# An infinite date is a null here. R passes over it in pmax(), and finds it present.
ibex_refuse_infinite_time <- function(values, expr) {
    for (value in values) {
        if (isTRUE(ibex_infinite_extremum(value)$type %in% c("Date", "Timestamp"))) {
            ibex_unsupported("A min() or max() of dates or times that may have no value is only kept, or compared.", expr)
        }
    }
}

# A date as its number of days, infinite where it is an extremum of no values.
ibex_infinite_days <- function(value, state, expr) {
    extremum <- ibex_infinite_extremum(value)
    if (is.null(extremum)) return(ibex_times_to_numbers(list(value), state, expr)[[1L]])
    days <- ibex_call("Float64", list(ibex_fragment("(", extremum$code, " - date\"1970-01-01\")")))
    value$code <- ibex_fragment("(case { ",
                                if (is.null(extremum$missing)) "" else ibex_fragment(extremum$missing, " => null, "),
                                ibex_call("is_null", list(extremum$code)), " => ",
                                if (extremum$fn == "min") "1.0 / 0.0" else "-1.0 / 0.0", ", else => ", days, " })")
    value$type <- "Float64"
    value$extremum <- NULL
    value
}

# `values`, with dates and timestamps as the numbers R stores: days and seconds.
ibex_times_to_numbers <- function(values, state, expr) {
    types <- vapply(values, `[[`, character(1), "type")
    if (all(c("Date", "Timestamp") %in% types)) {
        ibex_unsupported("ifelse() mixes the days of a date with the seconds of a timestamp.", expr)
    }
    lapply(values, function(value) {
        if (!value$type %in% c("Date", "Timestamp")) return(value)
        if (is.list(value$code) && identical(value$code$kind, "capture")) {
            number <- as.double(unclass(state$scalars[[value$code$id]]))
            state$scalars[[value$code$id]] <- NULL
            return(ibex_capture_scalar(state, number, expr))
        }
        if (value$type == "Date") {
            value$code <- ibex_call("Float64", list(ibex_fragment("(", value$code, " - date\"1970-01-01\")")))
        } else {
            # A double does not hold today's nanoseconds, so the whole seconds go apart.
            nanos <- ibex_fragment("(", value$code, " - timestamp\"1970-01-01T00:00:00\")")
            part <- function(fn) ibex_call("Float64", list(ibex_call(fn, list(nanos, "1000000000"))))
            value$code <- ibex_fragment("(", part("floordiv"), " + ", part("floormod"), " / 1000000000.0)")
        }
        value$type <- "Float64"
        value
    })
}

# The value of an expression that uses no column, such as `as.Date("2026-01-10")`,
# which is the same for every row, so that R can evaluate it here. NULL if it might
# not be: where in doubt, dplyr evaluates it.
ibex_constant_value <- function(expr, env, x, state) {
    if (is.atomic(expr)) return(expr)
    columns <- c(x$schema$names, state$created)
    looks_up <- c(".data", ".env", "do.call", "get", "get0", "mget", "dynGet", "exists", "eval", "evalq", "eval_tidy",
                  "with", "parent.frame", "environment", "sys.function", "sys.call")
    if (any(all.names(expr) %in% looks_up) || any(all.vars(expr) %in% columns)) return(NULL)

    # dplyr draws a random number for every group, and a fallback would draw again.
    global <- globalenv()
    seed <- global[[".Random.seed"]]
    # A warning is for the user to see, which it is when dplyr evaluates the call.
    value <- tryCatch(rlang::eval_bare(expr, env), error = function(e) NULL, warning = function(w) NULL)
    if (!identical(seed, global[[".Random.seed"]])) {
        if (is.null(seed)) rm(".Random.seed", envir = global) else assign(".Random.seed", seed, envir = global)
        return(NULL)
    }
    value
}

ibex_evaluate_constant <- function(expr, env, x, state) {
    value <- ibex_constant_value(expr, env, x, state)
    if (length(value) != 1L || !is.atomic(value)) return(NULL)
    tryCatch(ibex_capture_scalar(state, unname(value), expr), ibex_unsupported = function(e) NULL)
}

# A branch of a conditional, with a missing literal as a null. Only a typed one,
# such as NA_character_, says something about the type of the result.
ibex_translate_branch <- function(arg, translate, state) {
    if (is.null(arg)) return(ibex_expr_result("null"))
    if (is.atomic(arg) && length(arg) == 1L && is.na(arg) && !is.nan(arg)) {
        type <- switch(typeof(arg), integer = "Int64", double = "Float64",
                       character = "String", logical = "Unknown", "Unsupported")
        return(ibex_expr_result("null", type))
    }
    value <- translate(arg)
    if (!isTRUE(value$plain_na)) return(value)
    state$scalars[[value$code$id]] <- NULL
    ibex_expr_result("null")
}

# The type that the branches of the conditional `fn` share, and their code in it.
ibex_type_branches <- function(branches, fn, expr, factors = TRUE) {
    types <- setdiff(unique(vapply(branches, `[[`, character(1), "type")), "Unknown")
    type <- if (length(types) && all(types %in% c("Int64", "Float64"))) {
        if ("Float64" %in% types) "Float64" else "Int64"
    } else if (length(types) == 1L && types %in% c("Bool", "String", "Date", "Timestamp", if (factors) "Categorical")) {
        types
    } else {
        ibex_unsupported(paste0("Native ", fn, "() requires branches of one type, or numeric ones."), expr)
    }
    codes <- lapply(branches, function(value) {
        if (identical(value$code, "null")) return("null")
        if (type == "Float64" && value$type == "Int64") {
            return(ibex_call("Float64", list(value$code)))
        }
        value$code
    })
    if (all(vapply(codes, identical, logical(1), "null"))) {
        ibex_unsupported(paste0("Native ", fn, "() needs a non-null arm to establish its type."), expr)
    }
    # As in dplyr, the result has the levels of all the values.
    factors <- if (type == "Categorical") Filter(function(value) value$type == "Categorical", branches)
    list(type = type, codes = codes, levels = if (length(factors)) ibex_combined_levels(factors, expr))
}

# A case_when() is a case. In both a null condition does not match, and the
# first one that does decides.
ibex_translate_case_when <- function(expr, quo_env, x, context, state, inside_aggregate) {
    args <- as.list(expr)[-1L]
    arg_names <- names(args) %||% rep("", length(args))
    is_default <- arg_names == ".default"
    cases <- args[!is_default]
    if (any(nzchar(arg_names) & !is_default) || sum(is_default) > 1L || !length(cases) ||
        !all(vapply(cases, rlang::is_formula, logical(1), lhs = TRUE))) {
        ibex_unsupported("Native case_when() requires `condition ~ value` cases, with optional .default.", expr)
    }

    # As in if_else(), a comparison with NaN is missing, so that its negation
    # does not match either.
    previous <- state$null_float_comparison
    state$null_float_comparison <- TRUE
    on.exit(state$null_float_comparison <- previous)
    translate <- function(arg) ibex_translate_expr(arg, quo_env, x, context, state)
    always <- vapply(cases, function(case) isTRUE(case[[2L]]), logical(1))
    conditions <- lapply(cases[!always], function(case) translate(case[[2L]]))
    if (!all(vapply(conditions, function(value) value$type == "Bool", logical(1)))) {
        ibex_unsupported("Native case_when() requires logical conditions.", expr)
    }
    # A scalar condition is a size dplyr recycles, or refuses to.
    values <- lapply(c(lapply(cases, `[[`, 3L), list(if (any(is_default)) args[[which(is_default)]])),
                     ibex_translate_branch, translate, state)
    summary <- !inside_aggregate && ibex_all_summaries(c(conditions, values), context)
    windowed <- !inside_aggregate && context %in% c("update", "filter")
    by_row <- function(value, case) {
        if (windowed) ibex_reads_rows(case[[2L]], quo_env, x) else length(value$refs) > 0L || (summary && value$aggregate)
    }
    if (!length(conditions) || !all(unlist(Map(by_row, conditions, cases[!always])))) {
        ibex_unsupported("Native case_when() requires conditions on columns, besides TRUE.", expr)
    }
    if (!summary && !windowed && any(vapply(c(conditions, values), function(value) value$aggregate || value$rank || value$ordered,
                               logical(1)))) {
        ibex_unsupported("Native case_when() requires row-local expressions.", expr)
    }

    values <- ibex_dates_to_times(values, x, state, expr)
    # Every value has a say in the type, also one that no row can reach.
    typed <- ibex_type_branches(values, "case_when", expr)
    last <- if (any(always)) which(always)[[1L]] else length(values)
    reached <- seq_len(last - 1L)
    arms <- unlist(Map(function(condition, code) list(condition$code, " => ", code, ", "),
                       conditions[reached], typed$codes[reached]), recursive = FALSE, use.names = FALSE)
    if (!length(reached) || all(vapply(typed$codes[c(reached, last)], identical, logical(1), "null"))) {
        ibex_unsupported("Native case_when() needs a value that a row can reach.", expr)
    }
    code <- do.call(ibex_fragment, c(list("case { "), arms, list("else => ", typed$codes[[last]], " }")))
    if (typed$type == "Timestamp") {
        # dplyr takes the zone from the values in the order they are written.
        code$zone_arms <- typed$codes
        code$first_zone <- FALSE
    }
    refs <- if (!inside_aggregate) unlist(lapply(c(conditions, values), `[[`, "refs"), use.names = FALSE)
    nullable <- any(vapply(values[c(reached, last)], `[[`, logical(1), "nullable"))
    any_of <- function(what) any(vapply(c(conditions, values), `[[`, logical(1), what))
    result <- ibex_expr_result(code, typed$type, nullable, summary || any_of("aggregate"), refs = refs, any_of("rank"),
                               any_of("ordered"))
    result$levels <- typed$levels
    result
}

# n_distinct() of one row expression. The core counts the values that are not
# null, and to dplyr an NA is one more; NaN is a value to both.
ibex_translate_n_distinct <- function(expr, quo_env, x, context, state) {
    args <- as.list(expr)[-1L]
    is_na_rm <- (names(args) %||% rep("", length(args))) == "na.rm"
    na_rm <- if (any(is_na_rm)) {
        tryCatch(rlang::eval_bare(args[[which(is_na_rm)[[1L]]]], quo_env), error = function(e) NULL)
    } else FALSE
    if (!any(!is_na_rm) || any(nzchar(names(args)[!is_na_rm])) || sum(is_na_rm) > 1L || !(isTRUE(na_rm) || isFALSE(na_rm))) {
        ibex_unsupported("Native n_distinct() takes columns, with optional na.rm.", expr)
    }
    if (sum(!is_na_rm) > 1L) {
        # How many rows are the first with their values.
        values <- lapply(unname(args[!is_na_rm]), function(arg) ibex_translate_reduced(arg, quo_env, x, context, state, expr))
        first <- ibex_fragment(ibex_occurrence(values, x, context, state, expr), " == 1")
        tests <- if (na_rm) Filter(Negate(is.null), lapply(values, ibex_missing_test))
        if (length(tests)) first <- ibex_fragment(first, " && !(", list(kind = "fragment", parts = tests, sep = " || "), ")")
        return(ibex_expr_result(ibex_count_where(first), "Int64", FALSE, TRUE))
    }
    of <- args[[which(!is_na_rm)]]
    value <- ibex_row_value(of, quo_env, x, context, state, expr)
    # A constant is one value to dplyr even where there are no rows.
    if (!isTRUE(value$computed) && (value$aggregate || value$rank || value$ordered || !any(all.vars(of) %in% x$schema$names))) {
        ibex_unsupported("Native n_distinct() requires a row expression on a column.", expr)
    }
    if (na_rm && value$type == "Float64") value$code <- ibex_call("null_if_nan", list(value$code))
    code <- ibex_call("count_distinct", list(value$code))
    if (value$nullable && !na_rm) {
        missing <- ibex_fragment("case { ", ibex_call("is_null", list(value$code)), " => 1, else => 0 }")
        code <- ibex_fragment("(", code, " + (case { ", ibex_call("sum", list(missing)),
                              " > 0 => 1, else => 0 }))")
    }
    ibex_expr_result(code, "Int64", FALSE, TRUE, value$refs)
}

# ifelse() as the if_else() it equals. It differs in keeping no class, so that a
# date comes out as a number, and in mixing any types.
ibex_translate_ifelse <- function(expr, quo_env, x, context, state, inside_aggregate) {
    matched <- tryCatch(as.list(match.call(base::ifelse, expr))[-1L], error = function(e) NULL)
    if (!setequal(names(matched), c("test", "yes", "no"))) {
        ibex_unsupported("Native ifelse() requires test, yes and no.", expr)
    }
    arms <- list(condition = matched$test, true = matched$yes, false = matched$no)
    ibex_translate_if_else(expr, quo_env, x, context, state, inside_aggregate, arms, rules = "ifelse")
}

# data.table's fifelse() as the if_else() it equals. It is stricter with dates
# among timestamps, and an unset time zone counts as one.
ibex_translate_fifelse <- function(expr, quo_env, x, context, state, inside_aggregate) {
    matched <- tryCatch(as.list(match.call(function(test, yes, no, na) NULL, expr))[-1L], error = function(e) NULL)
    if (!setequal(setdiff(names(matched), "na"), c("test", "yes", "no"))) {
        ibex_unsupported("Native fifelse() requires test, yes and no, with optional na.", expr)
    }
    arms <- list(condition = matched$test, true = matched$yes, false = matched$no, missing = matched$na)
    ibex_translate_if_else(expr, quo_env, x, context, state, inside_aggregate, arms, rules = "fifelse")
}

# `matched` holds the arguments by if_else()'s names. `rules` names the
# function whose treatment of dates and times applies.
ibex_translate_if_else <- function(expr, quo_env, x, context, state, inside_aggregate,
                                   matched = tryCatch(as.list(match.call(dplyr::if_else, expr))[-1L],
                                                      error = function(e) NULL),
                                   rules = "if_else") {
    if (!all(c("condition", "true", "false") %in% names(matched)) ||
        any(!names(matched) %in% c("condition", "true", "false", "missing")) ||
        is.null(matched$true) || is.null(matched$false)) {
        ibex_unsupported("Native if_else() requires condition, true and false, with optional missing.", expr)
    }

    # R comparisons with NaN produce NA. An IEEE comparison inside the case
    # would send those rows to the false branch instead of the missing arm.
    previous <- state$null_float_comparison
    state$null_float_comparison <- TRUE
    on.exit(state$null_float_comparison <- previous)
    translate <- function(arg) ibex_translate_expr(arg, quo_env, x, context, state)
    condition <- translate(matched$condition)
    if (!identical(condition$type, "Bool")) {
        ibex_unsupported("Native if_else() requires a logical condition.", expr)
    }
    branch <- function(arg) ibex_translate_branch(arg, translate, state)
    branches <- list(branch(matched$true), branch(matched$false), branch(matched$missing))
    values <- c(list(condition), branches)
    summary <- !inside_aggregate && condition$aggregate && ibex_all_summaries(values, context)
    windowed <- !inside_aggregate && context %in% c("update", "filter")
    if (!summary && !windowed && any(vapply(values, function(value) value$aggregate || value$rank || value$ordered,
                                            logical(1)))) {
        ibex_unsupported("Native if_else() requires row-local expressions.", expr)
    }
    branch_refs <- unlist(lapply(branches, `[[`, "refs"), use.names = FALSE)
    by_row <- if (windowed) {
        reads <- vapply(matched, ibex_reads_rows, logical(1), quo_env, x)
        reads[["condition"]] || !any(reads)
    } else length(condition$refs) || !length(branch_refs)
    if (!by_row) {
        ibex_unsupported("Native if_else() cannot recycle a column against a scalar condition.", expr)
    }

    branches <- switch(rules, if_else = ibex_dates_to_times(branches, x, state, expr),
                       ifelse = ibex_times_to_numbers(branches, state, expr), fifelse = branches)
    typed <- ibex_type_branches(branches, "if_else", expr, factors = rules == "if_else")
    type <- typed$type
    codes <- typed$codes
    code <- ibex_fragment("case { ", ibex_call("is_null", list(condition$code)),
                          " => ", codes[[3L]], ", ", condition$code, " => ", codes[[1L]],
                          ", else => ", codes[[2L]], " }")
    if (type == "Timestamp") {
        # The zone comes from the first arm that has one, and dplyr reads them
        # as true, false, missing. A null condition matches neither test.
        code <- ibex_fragment("case { ", condition$code, " => ", codes[[1L]],
                              ", (!", condition$code, ") => ", codes[[2L]],
                              ", else => ", codes[[3L]], " }")
        code$zone_arms <- codes
        code$first_zone <- rules == "fifelse"
    }
    nullable <- branches[[1L]]$nullable || branches[[2L]]$nullable ||
        (condition$nullable && branches[[3L]]$nullable)
    refs <- if (!inside_aggregate) c(condition$refs, branch_refs)
    any_of <- function(what) any(vapply(values, `[[`, logical(1), what))
    result <- ibex_expr_result(code, type, nullable, summary || any_of("aggregate"), refs = refs, any_of("rank"),
                               any_of("ordered"))
    result$levels <- typed$levels
    result
}

# Whether `values`, the parts of a conditional in summarise(), are single values
# for each group, at least one of them a reduction.
ibex_all_summaries <- function(values, context) {
    is_one <- function(value) !length(value$refs) && !value$rank && !value$ordered
    context == "aggregate" && all(vapply(values, is_one, logical(1))) &&
        any(vapply(values, `[[`, logical(1), "aggregate"))
}

# `code`, a pmin() or pmax() of `values`, with R's answer where some are NA and
# others NaN: the last missing argument decides. The core is null for any null,
# which is wrong only for a NaN with an NA before it and none after.
ibex_propagate_nan <- function(code, values) {
    nullable <- vapply(values, `[[`, logical(1), "nullable")
    # A capture is never NaN.
    may_be_nan <- vapply(values, function(value) {
        value$type == "Float64" && !identical(value$code$kind, "capture")
    }, logical(1)) & cumsum(nullable) - nullable > 0L
    if (!any(may_be_nan)) return(code)
    arms <- list()
    for (i in rev(which(may_be_nan))) {
        # Adding the later arguments that may be null turns the NaN into a null
        # where one of them is; a later NaN has been dealt with by then.
        later <- Filter(function(value) value$nullable, tail(values, -i))
        answer <- do.call(ibex_fragment, c(lapply(c(values[i], later), `[[`, "code"), sep = " + "))
        arms <- c(arms, list(ibex_call("is_nan", list(values[[i]]$code)), " => ", answer, ", "))
    }
    do.call(ibex_fragment, c(list("(case { "), arms, list("else => ", code, " })")))
}

# The instant `date` starts at in `zone`, which is where dplyr puts a date among
# timestamps. NA is UTC, and "" a zone that is not known.
ibex_date_midnight <- function(date, zone, expr) {
    if (identical(zone, "")) {
        ibex_unsupported("A date meets a timestamp whose time zone is only known after collection.", expr)
    }
    if (is.na(zone)) zone <- "UTC"
    if (is.na(date)) return(as.POSIXct(NA, tz = zone))
    if (!is.finite(date) || unclass(date) != trunc(unclass(date))) {
        ibex_unsupported("Only a whole date converts to a timestamp.", expr)
    }
    as.POSIXct(format(date, "%Y-%m-%d"), format = "%Y-%m-%d", tz = zone)
}

# The date `time` starts, in its own zone. As in dplyr, no other instant is one.
ibex_midnight_date <- function(time, expr) {
    if (is.na(time)) return(as.Date(NA))
    zone <- attr(time, "tzone")[1L] %||% ""
    day <- format(time, "%Y-%m-%d", tz = zone)
    if (!isTRUE(as.POSIXct(day, format = "%Y-%m-%d", tz = zone) == time)) {
        ibex_unsupported("A timestamp converts to a date only at midnight.", expr)
    }
    as.Date(day)
}

# R warns and compares the days of a date with the seconds of a timestamp.
ibex_refuse_date_time <- function(values, expr) {
    if (all(c("Date", "Timestamp") %in% vapply(values, `[[`, character(1), "type"))) {
        ibex_unsupported(paste("R compares a date with a timestamp as days with seconds.",
                               "Use between(), or compare with a POSIXct in the zone you mean."), expr)
    }
}

# A captured text compared with a date or a timestamp is read as one, by R's own
# rules: a time is in the session's zone, whatever the zone of the other side.
ibex_text_to_time <- function(value, type, state, expr) {
    if (!type %in% c("Date", "Timestamp") || !value$type %in% c("String", "Categorical")) return(value)
    if (!is.list(value$code) || !identical(value$code$kind, "capture")) {
        ibex_unsupported("Only a single text converts to a date or timestamp.", expr)
    }
    read <- if (type == "Date") base::as.Date else base::as.POSIXct
    time <- tryCatch(read(state$scalars[[value$code$id]]), error = function(e) {
        ibex_unsupported(paste0("The text does not convert: ", conditionMessage(e), "."), expr)
    })
    state$scalars[[value$code$id]] <- NULL
    ibex_capture_scalar(state, time, expr)
}

# The dates or timestamps in `candidates` that `%in%` can find in a column of
# `type`. R matches the text of a date, which ignores a part of a day, and the
# instant of a timestamp. The two never match each other, but an NA matches an NA.
# A NaN or an infinite one is never in a column.
ibex_time_candidates <- function(candidates, type) {
    if (!type %in% c("Date", "Timestamp")) return(candidates)
    number <- as.double(unclass(candidates))
    missing <- is.na(number) & !is.nan(number)
    dates <- inherits(candidates, "Date")
    keep <- missing | (is.finite(number) & dates == (type == "Date"))
    if (dates) .Date(floor(number[keep])) else .POSIXct(number[keep], "UTC")
}

# `values`, with dates turned into timestamps where another value is one.
ibex_dates_to_times <- function(values, x, state, expr) {
    types <- vapply(values, `[[`, character(1), "type")
    if (!all(c("Date", "Timestamp") %in% types)) return(values)
    zone <- ibex_code_zone(ibex_call("coalesce", lapply(values[types == "Timestamp"], `[[`, "code")),
                           x, state$scalars)
    lapply(values, function(value) {
        if (value$type != "Date") return(value)
        if (is.list(value$code) && identical(value$code$kind, "capture")) {
            midnight <- ibex_date_midnight(state$scalars[[value$code$id]], zone, expr)
            state$scalars[[value$code$id]] <- NULL
            return(ibex_capture_scalar(state, midnight, expr))
        }
        if (identical(zone, "")) {
            ibex_unsupported("A date meets a timestamp whose time zone is only known after collection.", expr)
        }
        value$code <- ibex_call("with_timezone", list(value$code, paste0("\"", if (is.na(zone)) "UTC" else zone, "\"")))
        value$type <- "Timestamp"
        value
    })
}

# The arguments of a coalesce(), which the core wants of one type, cast to the
# one R gives the result: a logical is an integer, an integer a double, and a
# factor text, where another argument is.
ibex_common_type <- function(values, expr) {
    rank <- c(Bool = 1L, Int64 = 2L, Float64 = 3L)
    types <- unique(vapply(Filter(function(value) !isTRUE(value$plain_na), values), `[[`, character(1), "type"))
    if (length(types) < 2L) return(values)
    if (!all(types %in% names(rank))) {
        if (setequal(types, c("Categorical", "String"))) {
            return(lapply(values, function(value) {
                if (value$type == "Categorical") {
                    value$code <- ibex_call("String", list(value$code))
                    value$type <- "String"
                }
                value
            }))
        }
        ibex_unsupported(paste0("Native `coalesce()` does not combine ", paste(types, collapse = " and "),
                                " values."), expr)
    }
    type <- names(rank)[[max(rank[types])]]
    lapply(values, function(value) {
        if (isTRUE(value$plain_na) || value$type == type) return(value)
        if (value$type == "Bool") value$code <- ibex_call("Int64", list(value$code))
        if (type == "Float64") value$code <- ibex_call("Float64", list(value$code))
        value$type <- type
        value$negated_code <- NULL
        value
    })
}

ibex_null_nan_operand <- function(value) {
    if (value$type != "Float64") return(value)
    kind <- if (is.list(value$code)) value$code$kind else NULL
    # A capture is never NaN. Use the column kernel for direct
    # references and a scalar case for computed values.
    if (identical(kind, "capture")) return(value)
    if (identical(kind, "column")) {
        value$code <- ibex_call("null_if_nan", list(value$code))
    } else {
        value$code <- ibex_fragment("(case { ", ibex_call("is_nan", list(value$code)),
                                    " => null, else => ", value$code, " })")
    }
    value$nullable <- TRUE
    value
}

# One arithmetic operand as the core takes it: a logical counts as zero or one,
# and text has no arithmetic there.
ibex_arithmetic_operand <- function(value, expr) {
    if (value$type %in% c("String", "Categorical")) {
        ibex_unsupported(paste0("Native arithmetic does not take ", value$type, " values."), expr)
    }
    if (value$type == "Bool") {
        value$code <- ibex_call("Int64", list(value$code))
        value$negated_code <- NULL
        value$type <- "Int64"
    }
    value
}

# `values`, with a logical among numbers as the number it counts for.
ibex_count_logicals <- function(values, expr) {
    types <- vapply(values, `[[`, character(1), "type")
    if (!"Bool" %in% types || !any(types %in% c("Int64", "Float64"))) return(values)
    lapply(values, function(value) {
        if (value$type == "Bool" && !isTRUE(value$plain_na)) ibex_arithmetic_operand(value, expr) else value
    })
}

# `left %% right`. R's remainder takes the divisor's sign, where the core's `%`
# takes the dividend's.
ibex_translate_modulo <- function(left, right, state) {
    result <- function(code, type, nullable) {
        ibex_expr_result(code, type, nullable, left$aggregate || right$aggregate,
                         c(left$refs, right$refs), left$rank || right$rank,
                         left$ordered || right$ordered)
    }
    nullable <- left$nullable || right$nullable
    if (left$type == "Int64" && right$type == "Int64") {
        # A zero divisor gives NA, which only a captured divisor rules out.
        captured <- is.list(right$code) && identical(right$code$kind, "capture")
        total <- captured && isTRUE(state$scalars[[right$code$id]] != 0)
        return(result(ibex_call("floormod", list(left$code, right$code)), "Int64",
                      nullable || !total))
    }
    remainder <- ibex_fragment("(", left$code, " % ", right$code, ")")
    code <- ibex_fragment("(case { (", remainder, " != 0.0) && ((", remainder, " < 0.0) != (",
                          right$code, " < 0)) => ", remainder, " + ", right$code,
                          ", else => ", remainder, " })")
    result(code, "Float64", nullable)
}

# `left %/% right`, rounded toward minus infinity as in R and in the core's
# `floordiv()`, which takes integers only.
ibex_translate_floor_division <- function(left, right, state, expr) {
    result <- function(code, type, nullable = left$nullable || right$nullable) {
        ibex_expr_result(code, type, nullable, left$aggregate || right$aggregate,
                         c(left$refs, right$refs), left$rank || right$rank,
                         left$ordered || right$ordered)
    }
    captured <- if (is.list(right$code) && identical(right$code$kind, "capture")) {
        state$scalars[[right$code$id]]
    }
    if (left$type == "Int64" && right$type == "Int64") {
        # A zero divisor gives NA, which only a captured divisor rules out.
        return(result(ibex_call("floordiv", list(left$code, right$code)), "Int64",
                      left$nullable || right$nullable || !isTRUE(captured != 0)))
    }
    if (left$type == "Int64" && isTRUE(captured != 0) && captured == trunc(captured) &&
        abs(captured) <= .Machine$integer.max) {
        # `minute %/% 30`: whole numbers, which R only happens to write as doubles.
        state$scalars[[right$code$id]] <- NULL
        right <- ibex_capture_scalar(state, as.integer(captured), expr)
        return(result(ibex_call("Float64", list(ibex_call("floordiv", list(left$code, right$code)))),
                      "Float64"))
    }
    # `%` is exact, so what it leaves is a multiple of the divisor. Rounding
    # `left / right` itself would make `1 %/% 0.1` ten, where R gives nine.
    # There is no remainder of an infinite dividend or for a zero divisor, where
    # R gives the plain quotient.
    remainder <- ibex_fragment("(", left$code, " % ", right$code, ")")
    # The core's `round()` gives an integer, which a large quotient does not fit.
    quotient <- ibex_call("floor", list(ibex_fragment("(", left$code, " - ", remainder, ") / ", right$code, " + 0.5")))
    result(ibex_fragment("(case { ", ibex_call("is_nan", list(remainder)), " => ", left$code, " / ", right$code,
                         ", (", remainder, " != 0.0) && ((", remainder, " < 0.0) != (", right$code,
                         " < 0)) => ", quotient, " - 1.0, else => ", quotient, " })"), "Float64")
}

# The number that `operator` makes of captured `operands`, such as the -2 of
# `z < -2`: the core reads a constant once, and an expression for every row.
# NULL where an operand is not a captured number.
ibex_fold_captures <- function(operator, operands, state, expr) {
    ids <- lapply(operands, function(value) {
        if (value$type %in% c("Int64", "Float64") && identical(value$code$kind, "capture")) value$code$id
    })
    if (any(vapply(ids, is.null, logical(1)))) return(NULL)
    # An integer overflow warns, and gives NA where the core's sum is exact.
    number <- tryCatch(do.call(operator, unname(state$scalars[unlist(ids)]), envir = baseenv()),
                       warning = function(w) NaN)
    if (is.nan(number)) return(NULL)
    state$scalars[unlist(ids)] <- NULL
    ibex_capture_scalar(state, number, expr)
}

# The nanoseconds in `timestamp + seconds` or `timestamp - seconds`. A captured
# number may be fractional; a column holds whole seconds.
ibex_second_count <- function(value, state, expr) {
    if (is.list(value$code) && identical(value$code$kind, "capture")) {
        seconds <- as.double(state$scalars[[value$code$id]])
        if (is.na(seconds)) {
            state$scalars[[value$code$id]] <- NULL
            return(ibex_capture_scalar(state, NA_integer_, expr))
        }
        # Within about 30 years, and written as whole seconds and nanoseconds,
        # which a double holds exactly where their total does not fit.
        if (abs(seconds) <= 1e9) {
            state$scalars[[value$code$id]] <- NULL
            whole <- trunc(seconds)
            code <- sprintf("(%.0fs + %.0fns)", abs(whole), round(abs(seconds - whole) * 1e9))
            if (seconds < 0) code <- paste0("(-", code, ")")
            return(ibex_expr_result(code, "Int64", FALSE))
        }
    }
    if (value$type != "Int64") {
        ibex_unsupported("Native timestamp arithmetic requires a captured number or whole seconds.", expr)
    }
    value$code <- ibex_fragment("(", value$code, " * 1s)")
    value
}

# The number of days in `date + days` or `date - days`. R writes `date + 1` with
# a double, so a captured whole number becomes the integer the core requires.
ibex_day_count <- function(value, state, expr) {
    if (value$type == "Float64" && is.list(value$code) && identical(value$code$kind, "capture")) {
        days <- state$scalars[[value$code$id]]
        if (is.na(days) || days == trunc(days) && abs(days) <= .Machine$integer.max) {
            state$scalars[[value$code$id]] <- NULL
            return(ibex_capture_scalar(state, as.integer(days), expr))
        }
    }
    if (value$type != "Int64") {
        ibex_unsupported("Native date arithmetic requires a whole number of days.", expr)
    }
    value
}

# Whether `expr` is a two-operand subtraction, parenthesized or not.
ibex_is_difference <- function(expr) {
    while (rlang::is_call(expr, "(")) expr <- expr[[2]]
    rlang::is_call(expr, "-", n = 2)
}

# An operand of `&`, `|` or `!`. To R a number other than 0 is TRUE, and NaN is NA.
ibex_logical_operand <- function(value, state, expr) {
    if (value$type %in% c("Bool", "Unknown")) return(value)
    if (!value$type %in% c("Int64", "Float64")) {
        ibex_unsupported(paste0("Native logical operators do not take ", value$type, " values."), expr)
    }
    constant <- ibex_captured(value, state)
    if (!is.null(constant)) return(ibex_capture_scalar(state, as.logical(constant), expr))
    ibex_translate_cast("as.logical", value, state, expr)
}

ibex_translate_expr <- function(expr, quo_env, x, context, state, inside_aggregate = FALSE) {
    if (rlang::is_quosure(expr)) {
        return(ibex_translate_expr(rlang::quo_get_expr(expr), rlang::quo_get_env(expr),
                                   x, context, state, inside_aggregate))
    }
    # Whether a missing result here only drops a row, as a false one would. That
    # holds for a predicate and for the operands of its `&` and `|`, no deeper.
    drops_missing <- isTRUE(state$drops_missing)
    state$drops_missing <- FALSE
    if (is.atomic(expr) && length(expr) == 1L) {
        return(ibex_capture_scalar(state, expr, expr))
    }
    if (is.symbol(expr)) {
        name <- as.character(expr)
        if (name %in% c(x$schema$names, state$created)) {
            result <- ibex_column_expr(name, x, state)
            if (inside_aggregate) result$refs <- character()
            return(result)
        }
        value <- tryCatch(rlang::eval_bare(expr, quo_env), error = function(e) e)
        if (inherits(value, "error")) ibex_unsupported(paste0("Unknown R name `", name, "`."), expr)
        return(ibex_capture_scalar(state, value, expr))
    }
    if (!is.call(expr)) ibex_unsupported("Unsupported R expression.", expr)

    head <- expr[[1]]
    operator <- if (is.symbol(head)) as.character(head) else NULL
    if (identical(operator, "(")) {
        state$drops_missing <- drops_missing
        return(ibex_translate_expr(expr[[2]], quo_env, x, context, state, inside_aggregate))
    }

    if (identical(operator, "%in%")) {
        if (length(expr) != 3L) ibex_unsupported("`%in%` requires a value and a vector of candidates.", expr)
        value <- ibex_translate_expr(expr[[2]], quo_env, x, context, state, inside_aggregate)
        ibex_refuse_infinite_time(list(value), expr)
        candidates <- tryCatch(rlang::eval_bare(expr[[3]], quo_env), error = function(e) e)
        is_time <- function(v) identical(class(v), "Date") || identical(class(v), c("POSIXct", "POSIXt"))
        if (inherits(candidates, "error") || (is.object(candidates) && !is_time(candidates)) ||
            !(is.null(candidates) || typeof(candidates) %in% c("logical", "integer", "double", "character")) ||
            !is.null(dim(candidates))) {
            ibex_unsupported("Native `%in%` requires an ordinary atomic candidate vector.", expr)
        }
        if (value$type == "Date" && is.character(candidates)) {
            # R matches the text of a date, so any other spelling matches nothing.
            dates <- as.Date(candidates, format = "%Y-%m-%d")
            same <- is.na(candidates) | (!is.na(dates) & as.character(dates) == candidates)
            candidates <- dates[same]
        }
        if (is_time(candidates)) candidates <- ibex_time_candidates(candidates, value$type)
        nan_candidates <- if (is_time(candidates)) logical(length(candidates)) else is.nan(candidates)
        present <- candidates[!is.na(candidates)]
        numeric_value <- value$type %in% c("Int64", "Float64")
        compatible <- ((numeric_value || value$type == "Bool") &&
                           (is.numeric(candidates) || is.logical(candidates))) ||
            (value$type %in% c("String", "Categorical") && is.character(candidates)) ||
            (value$type %in% c("Date", "Timestamp") && is_time(candidates))
        if ((length(present) || any(nan_candidates)) && !compatible) {
            ibex_unsupported("Native `%in%` requires compatible value and candidate types.", expr)
        }
        if (numeric_value && is.logical(present)) present <- as.integer(present)
        if (value$type == "Bool" && is.numeric(present)) {
            logical_values <- c(FALSE, TRUE)
            present <- logical_values[logical_values %in% present]
        }
        comparisons <- if (length(present)) {
            list(ibex_call("is_in", list(value$code, ibex_capture_series(state, unique(present)))))
        } else {
            list()
        }
        if (value$type == "Float64" && any(nan_candidates)) {
            comparisons <- c(comparisons, list(ibex_call("is_nan", list(value$code))))
        }
        null <- ibex_call("is_null", list(value$code))
        null_matches <- any(is.na(candidates) & !nan_candidates)
        if (!length(comparisons)) {
            return(ibex_expr_result(if (null_matches) null else "false", "Bool", FALSE,
                                    null_matches && value$aggregate, value$refs,
                                    null_matches && value$rank, null_matches && value$ordered))
        }
        matches <- list(kind = "fragment", parts = comparisons, sep = " || ")
        # Either guard makes membership total. The conjunction also lets
        # filter inference prove the tested expression was present.
        code <- if (null_matches) ibex_fragment("(", null, " || ", matches, ")") else
            ibex_fragment("(!", null, " && (", matches, "))")
        return(ibex_expr_result(code, "Bool", FALSE, value$aggregate, value$refs,
                                value$rank, value$ordered))
    }

    if (identical(operator, "^") && length(expr) == 3L) {
        operands <- lapply(as.list(expr)[-1L], function(arg) {
            ibex_translate_expr(arg, quo_env, x, context, state, inside_aggregate)
        })
        return(ibex_translate_power(operands[[1L]], operands[[2L]], state, expr))
    }

    if (!is.null(operator) && operator %in% c("+", "-", "*", "/", "%%", "%/%", "==", "!=", "<", "<=", ">", ">=", "&", "|")) {
        # `date - date` is a difftime in R. Only a comparison, which reads it as
        # a number of days, can take the core's integer instead. The unit of
        # `time - time` depends on the data, so nothing can.
        compared <- isTRUE(state$compared_difference)
        state$compared_difference <- FALSE
        comparison <- operator %in% c("==", "!=", "<", "<=", ">", ">=")
        if (length(expr) == 2L && operator %in% c("+", "-")) {
            value <- ibex_arithmetic_operand(
                ibex_translate_expr(expr[[2]], quo_env, x, context, state, inside_aggregate), expr)
            if (value$type %in% c("Date", "Timestamp")) ibex_unsupported("A date or time has no sign.", expr)
            if (operator == "+") return(value)
            constant <- ibex_fold_captures("-", list(value), state, expr)
            if (!is.null(constant)) return(constant)
            value$code <- ibex_fragment("(-", value$code, ")")
            value$negated_code <- NULL
            return(value)
        }
        if (length(expr) != 3L) ibex_unsupported("Operator has unsupported arity.", expr)
        translate <- function(arg) {
            state$compared_difference <- comparison && ibex_is_difference(arg)
            state$drops_missing <- drops_missing && operator %in% c("&", "|")
            ibex_translate_expr(arg, quo_env, x, context, state, inside_aggregate)
        }
        if (operator %in% c("+", "-")) {
            moved <- ibex_translate_period_arithmetic(operator, expr, quo_env, x, state, translate)
            if (!is.null(moved)) return(moved)
        }
        left <- translate(expr[[2]])
        right <- translate(expr[[3]])
        if (comparison) {
            ibex_refuse_date_time(list(left, right), expr)
            left <- ibex_text_to_time(left, right$type, state, expr)
            right <- ibex_text_to_time(right, left$type, state, expr)
            compared_extrema <- ibex_compare_extrema(left, right, operator)
            if (!is.null(compared_extrema)) return(compared_extrema)
        }
        if (operator %in% c("&", "|")) {
            left <- ibex_logical_operand(left, state, expr)
            right <- ibex_logical_operand(right, state, expr)
        }
        dates <- character()
        arithmetic <- operator %in% c("+", "-", "*", "/", "%%", "%/%")
        # In arithmetic a logical counts, and dates and times move by a count.
        partner <- function(value) {
            if (arithmetic && value$type %in% c("Bool", "Date", "Timestamp")) "Int64" else value$type
        }
        left <- ibex_adapt_na(left, partner(right), state, expr)
        right <- ibex_adapt_na(right, partner(left), state, expr)
        if (arithmetic) {
            if (compared && operator == "-" && left$type == "Date" && right$type == "Date" &&
                !(is.null(ibex_infinite_extremum(left)) && is.null(ibex_infinite_extremum(right)))) {
                left <- ibex_infinite_days(left, state, expr)
                right <- ibex_infinite_days(right, state, expr)
            }
            ibex_refuse_infinite_time(list(left, right), expr)
            left <- ibex_arithmetic_operand(left, expr)
            right <- ibex_arithmetic_operand(right, expr)
            dates <- c("left", "right")[c(left$type, right$type) %in% c("Date", "Timestamp")]
        } else if (comparison) {
            text <- c(left$type, right$type) %in% c("String", "Categorical")
            if (any(text) && !all(text)) {
                ibex_unsupported("Native comparisons do not turn a value into text.", expr)
            }
            compared <- ibex_compare_factors(operator, left, right, state, expr)
            left <- compared[[1L]]
            right <- compared[[2L]]
            timed <- c(left$type, right$type) %in% c("Date", "Timestamp")
            if (any(timed) && any(c(left$type, right$type)[!timed] %in% c("Int64", "Float64", "Bool"))) {
                # R compares the numbers behind them. The core has no such comparison.
                ibex_unsupported("Native comparisons do not take a date or time with a number.", expr)
            }
            compared <- ibex_count_logicals(list(left, right), expr)
            left <- compared[[1L]]
            right <- compared[[2L]]
        }
        if (length(dates)) {
            if (length(dates) == 2L) {
                if ("Timestamp" %in% c(left$type, right$type)) {
                    ibex_unsupported("The unit of a difference of times depends on the data.", expr)
                }
                if (operator != "-" || !compared) {
                    ibex_unsupported("A difference of dates is native only when compared with a number.", expr)
                }
            } else if (operator == "+" || (operator == "-" && dates == "left")) {
                moved <- if (dates == "left") left$type else right$type
                count <- if (moved == "Date") ibex_day_count else ibex_second_count
                if (dates == "left") {
                    right <- count(right, state, expr)
                } else {
                    left <- count(left, state, expr)
                }
            } else {
                ibex_unsupported("Native date and time arithmetic only adds or subtracts.", expr)
            }
        }
        if (arithmetic && !length(dates)) {
            constant <- ibex_fold_captures(operator, list(left, right), state, expr)
            if (!is.null(constant)) return(constant)
        }
        if (operator == "%%") return(ibex_translate_modulo(left, right, state))
        if (operator == "%/%") return(ibex_translate_floor_division(left, right, state, expr))
        # A NaN makes every comparison but `!=` false, which a predicate need not
        # tell from missing. Left plain, a scan can still use it.
        present <- list()
        if (isTRUE(state$null_float_comparison) && comparison && drops_missing) {
            # Tested apart, so that the comparison still proves its columns present.
            if (operator == "!=") {
                present <- lapply(Filter(function(value) {
                    value$type == "Float64" && !identical(value$code$kind, "capture")
                }, list(left, right)), function(value) {
                    ibex_fragment(" && !", ibex_call("is_nan", list(value$code)))
                })
            }
        } else if (isTRUE(state$null_float_comparison) && comparison) {
            left <- ibex_null_nan_operand(left)
            right <- ibex_null_nan_operand(right)
        }
        rendered <- switch(operator, "&" = "&&", "|" = "||", operator)
        type <- if (operator %in% c("==", "!=", "<", "<=", ">", ">=", "&", "|")) "Bool" else if (length(dates) == 2L) "Int64" else if (length(dates)) moved else if (operator == "/" || "Float64" %in% c(left$type, right$type)) "Float64" else left$type
        return(ibex_expr_result(do.call(ibex_fragment, c(list("(", left$code, " ", rendered, " ", right$code), present, list(")"))), type, left$nullable || right$nullable, left$aggregate || right$aggregate, c(left$refs, right$refs), left$rank || right$rank, left$ordered || right$ordered))
    }
    if (identical(operator, "!")) {
        if (length(expr) != 2L) ibex_unsupported("`!` has unsupported arity.", expr)
        value <- ibex_translate_expr(expr[[2]], quo_env, x, context, state, inside_aggregate)
        value <- ibex_logical_operand(value, state, expr)
        value$code <- value$negated_code %||% ibex_fragment("(!", value$code, ")")
        value$negated_code <- NULL
        value$type <- "Bool"
        return(value)
    }
    if (!is.null(operator) && operator %in% c("[[", "$")) {
        root <- expr[[2]]
        if (!is.symbol(root) || !as.character(root) %in% c(".data", ".env")) ibex_unsupported("Only `.data` and `.env` pronouns are translated.", expr)
        key <- if (operator == "$") as.character(expr[[3]]) else tryCatch(rlang::eval_bare(expr[[3]], quo_env), error = function(e) NULL)
        if (!is.character(key) || length(key) != 1L) ibex_unsupported("Pronoun subscripts must resolve to one string.", expr)
        if (as.character(root) == ".data") {
            result <- ibex_column_expr(key, x, state)
            if (inside_aggregate) result$refs <- character()
            return(result)
        }
        value <- tryCatch(rlang::env_get(quo_env, key, inherit = TRUE), error = function(e) e)
        if (inherits(value, "error")) ibex_unsupported(paste0("Unknown `.env` value `", key, "`."), expr)
        return(ibex_capture_scalar(state, value, expr))
    }

    if (identical(operator, "[")) {
        # One element of a vector that is no column, such as `limits[2]`.
        constant <- ibex_evaluate_constant(expr, quo_env, x, state)
        if (!is.null(constant)) return(constant)
        column <- ibex_translate_matrix_column(expr, quo_env, x, context, state, inside_aggregate)
        if (!is.null(column)) return(column)
        return(ibex_translate_element(expr, quo_env, x, context, state, inside_aggregate))
    }
    identity <- ibex_call_identity(head, quo_env)
    number <- !is.null(identity) && identity %in% ibex_number_identities()
    date <- !is.null(identity) && identity %in% ibex_date_identities()
    everyday <- !is.null(identity) && identity %in% ibex_everyday_identities()
    if (is.null(identity) || identity == "base::as.Date" || number || date || everyday) {
        constant <- ibex_evaluate_constant(expr, quo_env, x, state)
        if (!is.null(constant)) return(constant)
    }
    if (is.null(identity)) {
        expanded <- ibex_translate_function(expr, quo_env, x, context, state, inside_aggregate, drops_missing)
        if (!is.null(expanded)) return(expanded)
        ibex_unsupported("Call is not in the Ibex translation registry or its R binding is masked.", expr)
    }
    if (everyday) return(ibex_translate_everyday(identity, expr, quo_env, x, context, state, inside_aggregate))
    if (number || (identity == "base::log" && length(expr) == 3L)) {
        return(ibex_translate_number(identity, expr, quo_env, x, context, state, inside_aggregate, drops_missing))
    }
    args <- as.list(expr)[-1]
    arg_names <- names(args) %||% rep("", length(args))

    if (identity %in% c("dplyr::if_any", "dplyr::if_all")) {
        return(ibex_translate_if_across(expr, identity == "dplyr::if_any", quo_env, x, context, state,
                                        inside_aggregate, drops_missing))
    }
    if (identity == "dplyr::if_else") {
        return(ibex_translate_if_else(expr, quo_env, x, context, state, inside_aggregate))
    }
    if (identity == "dplyr::case_when") {
        return(ibex_translate_case_when(expr, quo_env, x, context, state, inside_aggregate))
    }
    if (identity == "base::ifelse") {
        return(ibex_translate_ifelse(expr, quo_env, x, context, state, inside_aggregate))
    }
    if (identity == "data.table::fifelse") {
        return(ibex_translate_fifelse(expr, quo_env, x, context, state, inside_aggregate))
    }
    if (identity %in% c("dplyr::n")) {
        if (length(args)) ibex_unsupported("`n()` takes no arguments.", expr)
        return(ibex_expr_result(ibex_call("count", list()), "Int64", FALSE, TRUE))
    }
    if (identity %in% c(paste0("base::", ibex_text_calls$base), paste0("stringr::", ibex_text_calls$stringr))) {
        if (identity == "base::sapply") {
            return(ibex_translate_split_piece(expr, quo_env, x, context, state, inside_aggregate))
        }
        return(ibex_translate_text(identity, expr, quo_env, x, context, state, inside_aggregate))
    }
    if (date) {
        return(ibex_translate_date(identity, expr, quo_env, x, context, state, inside_aggregate))
    }
    if (identity == "dplyr::n_distinct") {
        return(ibex_translate_n_distinct(expr, quo_env, x, context, state))
    }
    if (identity %in% c("dplyr::lag", "dplyr::lead")) {
        if (!context %in% c("update", "filter") || inside_aggregate) {
            ibex_unsupported("Native lag() and lead() require a mutate field or a filter.", expr)
        }
        fn <- sub("dplyr::", "", identity, fixed = TRUE)
        matched <- tryCatch(match.call(getExportedValue("dplyr", fn), expr),
                            error = function(e) NULL)
        if (is.null(matched) || is.null(matched$x) ||
            length(matched$...) || any(!arg_names %in% c("", "x", "n", "default", "order_by"))) {
            ibex_unsupported("Native lag() and lead() accept x, n, default and order_by.", expr)
        }
        value <- ibex_translate_expr(matched$x, quo_env, x, context, state)
        offset <- if (is.null(matched$n)) 1L else ibex_constant_argument(matched$n, quo_env, x, state, expr)
        if (!is.numeric(offset) || length(offset) != 1L || is.na(offset) ||
            offset < 0 || offset > .Machine$integer.max || offset != trunc(offset)) {
            ibex_unsupported("Native lag() and lead() require a constant offset that is not negative.", expr)
        }
        value <- ibex_window_operand(value, x, context, state, expr)
        if (!ibex_reads_rows(matched$x, quo_env, x) ||
            !value$type %in% c("Int64", "Float64", "Bool", "String", "Date", "Timestamp", "Categorical") ||
            (value$type == "Categorical" && !is.null(matched$default))) {
            ibex_unsupported("Native lag() and lead() require an atomic row expression.", expr)
        }
        default <- ibex_translate_default(matched$default, value$type, quo_env, state, expr,
                                          ibex_code_zone(value$code, x, state$scalars))
        code <- ibex_call(fn, list(value$code, as.character(as.integer(offset)), default = default))
        if (!is.null(matched$order_by)) {
            if (context != "update" || !is.null(state$positions)) ibex_unsupported("Native shift order_by requires a mutate field.", expr)
            key <- ibex_translate_expr(matched$order_by, quo_env, x, context, state)
            if (!is.list(key$code) || !identical(key$code$kind, "column") ||
                !key$code$name %in% x$schema$names ||
                !key$type %in% c("Int64", "Float64", "Bool", "String", "Date", "Timestamp")) {
                ibex_unsupported("Native shift order_by requires a supported column.", expr)
            }
            if (!is.null(x$time_index) || !is.null(x$pending_window)) {
                ibex_unsupported("Native shift order_by requires a table without a TimeFrame index.", expr)
            }
            occupied <- c(ibex_plan_names(x), state$mutate_name, names(state$ordered_shifts))
            if (any(ibex_code_columns(code) %in% names(state$ordered_shifts))) {
                ibex_unsupported("A shift with `order_by` cannot go inside another.", expr)
            }
            candidates <- sprintf("__ibex_shift_%04d", seq_len(length(occupied) + 1L))
            helper <- setdiff(candidates, occupied)[[1]]
            state$ordered_shifts[[helper]] <- list(code = code, type = value$type, key = key)
            result <- ibex_expr_result(list(kind = "column", name = helper), value$type,
                                       refs = c(value$refs, key$refs))
            result$levels <- value$levels
            return(result)
        }
        result <- ibex_expr_result(code, value$type, refs = value$refs, ordered = TRUE)
        result$levels <- value$levels
        return(result)
    }
    if (startsWith(identity, "ibex::")) {
        fn <- sub(".*::", "", identity)
        paired <- c("rolling_cov", "rolling_corr", "rolling_beta")
        if (fn %in% c("rolling_count", "window_start", "window_end")) {
            if (length(args) || any(nzchar(arg_names))) ibex_unsupported(paste0("`", fn, "()` takes no arguments."), expr)
        } else if (fn %in% c("rolling_ewma", "rolling_quantile")) {
            if (length(args) != 2L || any(nzchar(arg_names))) ibex_unsupported(paste0("`", fn, "()` requires a column and a numeric parameter."), expr)
        } else if (fn %in% paired) {
            if (!length(args) %in% c(2L, 3L) || any(nzchar(arg_names))) ibex_unsupported(paste0("`", fn, "()` requires two columns and an optional count window."), expr)
        } else if (!length(args) %in% c(1L, 2L) || any(nzchar(arg_names))) {
            ibex_unsupported(paste0("`", fn, "()` requires a column and an optional count window."), expr)
        }
        translated <- lapply(args, function(arg) ibex_translate_expr(arg, quo_env, x, context, state, inside_aggregate))
        # Ibex deliberately requires the rolling count, EWMA alpha, and
        # quantile probability to be source literals. Keep those literals in
        # the emitted Ibex rather than turning them into scalar bindings.
        columns <- if (fn %in% paired) 2L else 1L
        literal_pos <- if (length(args) > columns) columns + 1L
        if (!is.null(literal_pos)) {
            literal <- args[[literal_pos]]
            if (!is.atomic(literal) || length(literal) != 1L || !is.numeric(literal) || is.na(literal) || !is.finite(literal)) {
                ibex_unsupported(paste0("`", fn, "()` requires a finite numeric literal for its final argument."), expr)
            }
            translated[[literal_pos]] <- ibex_expr_result(
                format(literal, scientific = FALSE, trim = TRUE),
                if (is.integer(literal)) "Int64" else "Float64", FALSE
            )
        }
        codes <- lapply(translated, `[[`, "code")
        nullable <- any(vapply(translated, `[[`, logical(1), "nullable"))
        refs <- unlist(lapply(translated, `[[`, "refs"), use.names = FALSE)
        type <- if (fn %in% c("rolling_mean", "rolling_median", "rolling_std", "rolling_ewma", "rolling_quantile", "rolling_skew", "rolling_kurtosis", paired)) "Float64" else if (fn == "rolling_count") "Int64" else if (fn %in% c("window_start", "window_end")) "Timestamp" else if (length(translated)) translated[[1]]$type else "Unknown"
        if (fn %in% c("rolling_mean", "rolling_min", "rolling_max", "rolling_median",
                      "rolling_std", "rolling_ewma", "rolling_quantile", "rolling_skew",
                      "rolling_kurtosis", paired)) {
            codes$default <- "null"
            nullable <- TRUE
        }
        return(ibex_expr_result(ibex_call(fn, codes), type, nullable, FALSE, refs, ordered = TRUE))
    }
    if (identity == "base::cut") {
        return(ibex_translate_cut(expr, quo_env, x, context, state, inside_aggregate))
    }
    if (identity %in% c("base::factor", "base::ordered", "base::as.factor")) {
        return(ibex_translate_factor(sub("base::", "", identity, fixed = TRUE), expr, quo_env, x, context, state,
                                     inside_aggregate))
    }
    if (identity %in% ibex_window_identities()) {
        return(ibex_translate_window(identity, expr, quo_env, x, context, state, inside_aggregate))
    }
    if (identity %in% ibex_summary_identities()) {
        return(ibex_translate_summary(identity, expr, quo_env, x, context, state, inside_aggregate))
    }
    if (identity %in% c("dplyr::first", "dplyr::last") && "order_by" %in% arg_names) {
        return(ibex_translate_nth(sub("dplyr::", "", identity, fixed = TRUE), expr, quo_env, x, context, state,
                                  inside_aggregate))
    }
    if (identity == "stats::cor") {
        matched <- tryCatch(as.list(match.call(function(x, y, use = "everything") NULL, expr))[-1L], error = function(e) list())
        use <- if (is.null(matched$use)) "everything" else ibex_constant_argument(matched$use, quo_env, x, state, expr)
        if (context != "aggregate" || is.null(matched$x) || is.null(matched$y) || !rlang::is_string(use) ||
            !use %in% c("everything", "complete.obs", "pairwise.complete.obs")) {
            ibex_unsupported("Native cor() requires two columns in summarise().", expr)
        }
        left <- ibex_row_value(matched$x, quo_env, x, context, state, expr)
        right <- ibex_row_value(matched$y, quo_env, x, context, state, expr)
        if (!all(c(left$type, right$type) %in% c("Int64", "Float64")) ||
            left$ordered || right$ordered || left$aggregate || right$aggregate) {
            ibex_unsupported("Native cor() requires two numeric row columns.", expr)
        }
        if (use != "everything") {
            absent <- Filter(Negate(is.null), lapply(list(left, right), ibex_missing_test))
            left <- ibex_null_nan_operand(left)
            right <- ibex_null_nan_operand(right)
            code <- ibex_call("corr", list(left$code, right$code, default = "null"))
            if (use == "complete.obs") {
                # R stops where no pair is complete.
                pairs <- if (length(absent)) {
                    ibex_count_where(ibex_fragment("!(", list(kind = "fragment", parts = absent, sep = " || "), ")"))
                } else ibex_call("count", list())
                code <- ibex_fragment("(case { ", pairs, " == 0 => panic(\"no complete element pairs\"), else => ", code, " })")
            }
            return(ibex_expr_result(code, "Float64", TRUE, TRUE, c(left$refs, right$refs)))
        }
        code <- ibex_call("corr", list(left$code, right$code, default = "null"))
        # The core skips a pair with a missing value; R's default returns NA.
        nullable <- Filter(function(value) value$nullable, list(left, right))
        if (length(nullable)) {
            tests <- lapply(nullable, function(value) ibex_call("is_null", list(value$code)))
            missing <- if (length(tests) == 2L) {
                ibex_fragment(tests[[1L]], " || ", tests[[2L]])
            } else {
                tests[[1L]]
            }
            count <- ibex_call("sum", list(ibex_fragment("case { ", missing, " => 1, else => 0 }")))
            code <- ibex_fragment("(case { ", count, " > 0 => null, else => ", code, " })")
        }
        return(ibex_expr_result(code, "Float64", TRUE, TRUE, c(left$refs, right$refs)))
    }
    if (identity %in% c("base::sum", "base::mean", "base::min", "base::max",
                        "stats::median", "stats::sd", "stats::var", "dplyr::first", "dplyr::last")) {
        fn <- sub(".*::", "", identity)
        value_args <- args[arg_names == "" | is.na(arg_names)]
        if (fn %in% c("sum", "min", "max") && length(value_args) > 1L) {
            return(ibex_translate_joint_reduction(fn, value_args, args, arg_names, quo_env, x, context, state, inside_aggregate, expr))
        }
        if (length(value_args) != 1L) ibex_unsupported(paste0("`", fn, "()` requires one data argument."), expr)
        subset <- (if (!fn %in% c("first", "last")) ibex_translate_plain_diff(value_args[[1L]], quo_env, x, context, state, expr)) %||%
            ibex_translate_subset(value_args[[1L]], quo_env, x, context, state)
        if (!is.null(subset) && fn %in% c("first", "last")) {
            if (length(args) != 1L) ibex_unsupported(paste0("Unsupported arguments to `", fn, "()`."), expr)
            return(ibex_subset_element(subset, if (fn == "first") 1 else -1, x, context, state, expr))
        }
        value <- subset$value %||% ibex_row_value(value_args[[1]], quo_env, x, context, state, expr)
        if (identical(value$code$kind, "capture") && value$nullable) {
            ibex_unsupported(paste0("Native `", fn, "()` does not reduce a captured NA."), expr)
        }
        if (!isTRUE(value$computed) && !isTRUE(subset$value$computed) &&
            !any(all.vars(value_args[[1L]]) %in% c(x$schema$names, state$created, ".data"))) {
            # R reduces the one value, and the core that value in every row.
            ibex_unsupported(paste0("Native `", fn, "()` requires a column."), expr)
        }
        levels <- value$levels
        if (ibex_is_known_factor(value) && !fn %in% c("first", "last")) {
            ibex_unsupported(paste0("Native `", fn, "()` does not reduce a factor."), expr)
        }
        na_name <- if (fn %in% c("first", "last")) "na_rm" else "na.rm"
        endpoints <- fn %in% c("first", "last")
        default_index <- which(arg_names == "default")
        allowed <- c("", na_name, if (endpoints) "default")
        na_index <- which(arg_names == na_name)
        na_rm <- if (length(na_index)) {
            tryCatch(rlang::eval_bare(args[[na_index[[1]]]], quo_env), error = function(e) NULL)
        } else FALSE
        if (length(na_index) > 1L || length(default_index) > 1L || !is.logical(na_rm) || length(na_rm) != 1L ||
            is.na(na_rm) || any(!arg_names %in% allowed) || value$ordered ||
            value$aggregate) {
            ibex_unsupported(paste0("Unsupported arguments to `", fn, "()`."), expr)
        }
        # Without na.rm a missing value makes the result NA. The core skips it,
        # so the case around the reduction below counts them.
        missing_test <- NULL
        extremum <- NULL
        if (value$nullable && !na_rm &&
            (fn %in% c("sum", "mean", "min", "max") || !is.null(subset) ||
             (fn %in% c("sd", "var") && value$type == "Bool"))) {
            missing_test <- subset$missing %||% ibex_call("is_null", list(value$code))
            if (!is.null(subset) && fn %in% c("sd", "var", "median") && value$type == "Float64") {
                missing_test <- ibex_fragment(missing_test, " || ", ibex_call("is_nan", list(value$code)))
            }
            if (identical(missing_test, "false")) missing_test <- NULL
            value$nullable <- FALSE
        }
        if (value$nullable && !na_rm && !fn %in% c("median", "sd", "var", "first", "last")) ibex_unsupported(paste0("`", fn, "()` on nullable data requires `", na_name, " = TRUE` for native execution."), expr)
        # The core reduces numbers only, and finds out at execution, where no
        # fallback is left. R counts TRUE as one, so a logical casts. Its median
        # stays logical or becomes a double depending on the row count, which a
        # lazy schema cannot express.
        if (value$type == "Bool" && fn %in% c("sum", "mean", "min", "max", "sd", "var")) {
            value$code <- ibex_call("Int64", list(value$code))
            value$type <- "Int64"
        }
        if (fn %in% c("sum", "mean", "median", "sd", "var") &&
            value$type %in% c("Bool", "String", "Categorical", "Date", "Timestamp")) {
            ibex_unsupported(paste0("Native `", fn, "()` does not reduce ", value$type, " values."), expr)
        }
        if (na_rm && value$type == "Float64") {
            value$code <- ibex_call("null_if_nan", list(value$code))
        }
        # The first value is NA when the first row has none.
        if (endpoints && value$nullable && !na_rm) {
            if (length(default_index) && !length(state$groups)) {
                ibex_unsupported(paste0("`", fn, "()` with a default requires `na_rm = TRUE` or groups."), expr)
            }
            result <- ibex_expr_result(ibex_call(paste0(fn, "_null"), list(value$code)), value$type, TRUE, TRUE, value$refs)
            result$levels <- levels
            return(result)
        }
        type <- if (fn %in% c("mean", "sd", "var")) "Float64" else value$type
        fallback <- switch(fn, sum = list(), mean = list(default = "0.0 / 0.0"),
                           median = list(default = "null"), sd = , var = list(default = "null"),
                           min = list(default = if (type == "Float64") "1.0 / 0.0" else "null"),
                           max = list(default = if (type == "Float64") "-1.0 / 0.0" else "null"),
                           list(default = "null"))
        # A group has a row; a whole table may not.
        may_be_empty <- value$nullable || !is.null(subset) || (context == "aggregate" && !length(state$groups) &&
                                               !isTRUE(x$schema$rows > 0))
        # Of text, R gives a missing one there, as the default does.
        if (fn %in% c("min", "max") && !type %in% c("Float64", "String") && may_be_empty) {
            if (!type %in% c("Int64", "Date", "Timestamp")) {
                ibex_unsupported("Native min() and max() of a factor need a value.", expr)
            }
            extremum <- list(fn = fn, type = type, code = ibex_call(fn, list(value$code, default = "null")))
            if (type == "Int64") {
                # R gives an infinity where no value is left, and so a double.
                value$code <- ibex_call("Float64", list(value$code))
                type <- "Float64"
                fallback <- list(default = if (fn == "min") "1.0 / 0.0" else "-1.0 / 0.0")
            }
        }
        if (length(default_index)) {
            fallback$default <- ibex_translate_default(args[[default_index]], type, quo_env, state, expr,
                                                       ibex_code_zone(value$code, x, state$scalars))
        }
        code <- ibex_call(switch(fn, sd = "std", var = "cov", fn),
                          c(rep(list(value$code), if (fn == "var") 2L else 1L), fallback))
        if (fn %in% c("min", "max") && value$type == "Float64" && !na_rm) {
            nan <- ibex_fragment("case { ", ibex_call("is_nan", list(value$code)),
                                 " => 1, else => 0 }")
            code <- ibex_fragment("(case { ", ibex_call("sum", list(nan)),
                                  " > 0 => 0.0 / 0.0, else => ", code, " })")
        }
        if (fn == "median" && !na_rm && value$nullable) {
            missing <- ibex_fragment("case { ", ibex_call("is_null", list(value$code)),
                                     " => 1, else => ",
                                     if (value$type == "Float64") {
                                         ibex_fragment("case { ", ibex_call("is_nan", list(value$code)),
                                                       " => 1, else => 0 }")
                                     } else {
                                         "0"
                                     },
                                     " }")
            missing_count <- ibex_call("sum", list(missing))
            nan_count <- if (value$type == "Float64") {
                ibex_call("sum", list(ibex_fragment("case { ",
                    ibex_call("is_nan", list(value$code)), " => 1, else => 0 }")))
            } else {
                "0"
            }
            code <- ibex_fragment("(case { ", missing_count, " > 0 && ", nan_count,
                                  " == 0 => null, ", nan_count, " > 0 => 0.0 / 0.0, else => ",
                                  code, " })")
        }
        if (fn %in% c("sd", "var") && !na_rm && is.null(missing_test) && (value$nullable || value$type == "Float64")) {
            # The core skips a null, and gives NaN for a NaN where R gives NA.
            tests <- c(if (value$nullable) list(ibex_call("is_null", list(value$code))),
                       if (value$type == "Float64") list(ibex_call("is_nan", list(value$code))))
            missing_test <- list(kind = "fragment", parts = tests, sep = " || ")
        }
        if (!is.null(missing_test)) {
            count <- ibex_call("sum", list(ibex_fragment("case { ", missing_test, " => 1, else => 0 }")))
            missing <- ibex_fragment(count, " > 0")
            gate <- function(code) ibex_fragment("(case { ", missing, " => null, else => ", code, " })")
            code <- gate(code)
            if (!is.null(extremum)) {
                extremum$code <- gate(extremum$code)
                extremum$missing <- missing
            }
        }
        result <- ibex_expr_result(code, type, TRUE, TRUE, value$refs)
        result$levels <- levels
        if (!is.null(extremum)) result$extremum <- c(extremum, list(of = code))
        return(result)
    }

    if (identity %in% c("base::pmin", "base::pmax") && "na.rm" %in% arg_names) {
        removes <- ibex_flag_argument(args[["na.rm"]], quo_env, expr)
        args <- args[arg_names != "na.rm"]
        arg_names <- arg_names[arg_names != "na.rm"]
        if (removes) {
            if (any(nzchar(arg_names))) ibex_unsupported("Unsupported arguments to `pmin()` or `pmax()`.", expr)
            return(ibex_translate_parallel_extreme(sub("base::", "", identity, fixed = TRUE), unname(args), function(arg) {
                ibex_translate_expr(arg, quo_env, x, context, state, inside_aggregate)
            }, expr))
        }
    }
    translated <- lapply(args, function(arg) ibex_translate_expr(arg, quo_env, x, context, state, inside_aggregate))
    ibex_refuse_infinite_time(translated, expr)
    if (identity %in% paste0("base::", c("abs", "log", "sqrt", "exp", "ceiling", "floor", "trunc"))) {
        translated <- lapply(translated, ibex_number_operand, state, expr)
    } else if (identity %in% c("base::pmin", "base::pmax", "dplyr::between")) {
        translated <- ibex_count_logicals(translated, expr)
    }
    if (identity == "dplyr::between" && isTRUE(state$null_float_comparison) && !drops_missing) {
        translated <- lapply(translated, ibex_null_nan_operand)
    }
    # dplyr's coalesce() passes over a NaN as over an NA.
    if (identity == "dplyr::coalesce" && !any(nzchar(arg_names))) {
        translated <- lapply(translated, ibex_null_nan_operand)
        # A plain NA adds nothing beside a value, not even a type.
        plain <- vapply(translated, function(value) isTRUE(value$plain_na), logical(1))
        if (any(plain) && !all(plain)) {
            for (value in translated[plain]) state$scalars[[value$code$id]] <- NULL
            translated <- translated[!plain]
        }
        if (length(translated) == 1L) return(translated[[1L]])
        translated <- ibex_dates_to_times(translated, x, state, expr)
        translated <- ibex_common_type(translated, expr)
    }
    # Unlike `<`, between() casts its arguments to a common type.
    if (identity == "dplyr::between") translated <- ibex_dates_to_times(translated, x, state, expr)
    if (identity %in% c("base::pmin", "base::pmax")) ibex_refuse_date_time(translated, expr)
    if (identity %in% c("dplyr::between", "base::pmin", "base::pmax")) {
        types <- vapply(translated, `[[`, character(1), "type")
        if (any(types %in% c("Date", "Timestamp")) && any(types %in% c("String", "Categorical"))) {
            ibex_unsupported("Text among dates or timestamps is native only beside an operator such as `<`.", expr)
        }
    }
    if (!identity %in% c("base::is.na", "base::is.nan")) {
        known <- vapply(Filter(function(value) !isTRUE(value$plain_na), translated), `[[`, character(1), "type")
        type <- if (length(known)) known[[1L]] else if (identity == "base::as.Date") "Date" else "Float64"
        translated <- lapply(translated, ibex_adapt_na, type, state, expr)
    }
    codes <- lapply(translated, `[[`, "code")
    nullable <- any(vapply(translated, `[[`, logical(1), "nullable"))
    aggregate <- any(vapply(translated, `[[`, logical(1), "aggregate"))
    refs <- unlist(lapply(translated, `[[`, "refs"), use.names = FALSE)
    rank <- any(vapply(translated, `[[`, logical(1), "rank"))
    ordered <- any(vapply(translated, `[[`, logical(1), "ordered"))
    fn <- sub(".*::", "", identity)
    if (identity == "dplyr::between") {
        if (length(codes) != 3L || any(nzchar(arg_names))) ibex_unsupported("`between()` requires three unnamed arguments.", expr)
        return(ibex_expr_result(ibex_fragment("(", codes[[1]], " >= ", codes[[2]], " && ", codes[[1]], " <= ", codes[[3]], ")"), "Bool", nullable, aggregate, refs, rank, ordered))
    }
    if (identity == "base::is.na") {
        if (length(codes) != 1L) ibex_unsupported("`is.na()` requires one argument.", expr)
        null <- ibex_call("is_null", codes)
        result <- ibex_expr_result(null, "Bool", FALSE, aggregate, refs, rank, ordered)
        if (translated[[1]]$type == "Float64") {
            nan <- ibex_call("is_nan", codes)
            result$code <- ibex_fragment("(", null, " || ", nan, ")")
            # Leave the null check as a separate conjunct so schema inference
            # can still prove that filter(!is.na(x)) removes x's nulls.
            result$negated_code <- ibex_fragment("(!", null, " && !", nan, ")")
        }
        return(result)
    }
    if (identity == "base::as.Date" && translated[[1L]]$type %in% c("String", "Categorical")) {
        # Its other arguments are constants, which the call captured above.
        for (value in translated[-1L]) if (identical(value$code$kind, "capture")) state$scalars[[value$code$id]] <- NULL
        return(ibex_translate_time_text("as.Date", translated[[1L]], expr, quo_env, x, state))
    }
    if (identity == "base::as.Date") {
        # The day in UTC whatever the zone of the time, as as.Date() has it, or in
        # the zone that `tz` names.
        zone <- if (identical(arg_names, c("", "tz"))) args[[2L]]
        if (is.null(zone) && (length(codes) != 1L || any(nzchar(arg_names)))) {
            ibex_unsupported("Only `as.Date(x)` and `as.Date(x, tz = )` translate natively.", expr)
        }
        if (!translated[[1]]$type %in% c("Timestamp", "Date")) {
            ibex_unsupported(paste0("`as.Date()` needs a Timestamp or Date column, not ", translated[[1]]$type, "."), expr)
        }
        if (!is.null(zone)) {
            if (!rlang::is_string(zone) || translated[[1]]$type != "Timestamp") {
                ibex_unsupported("The `tz` of a native as.Date() is one name, for a time.", expr)
            }
            state$scalars[[translated[[2L]]$code$id]] <- NULL
            wall <- ibex_wall_clock(translated[[1L]], x, state, expr, if (zone == "UTC") NA_character_ else zone)
            translated[[1L]]$code <- wall$code
        }
        return(ibex_expr_result(ibex_call("Date", list(translated[[1L]]$code)), "Date", nullable, aggregate, refs, rank, ordered))
    }
    if (identity == "base::is.nan") {
        if (length(codes) != 1L) ibex_unsupported("`is.nan()` requires one argument.", expr)
        type <- translated[[1]]$type
        if (!type %in% c("Float64", "Int64", "Bool", "String", "Categorical", "Date", "Timestamp")) {
            ibex_unsupported("`is.nan()` requires a supported input type.", expr)
        }
        code <- if (type == "Float64") {
            ibex_call("coalesce", list(ibex_call("is_nan", codes), "false"))
        } else "false"
        return(ibex_expr_result(code, "Bool", FALSE, aggregate && type == "Float64",
                                refs, rank, ordered))
    }
    fn <- switch(fn, ceiling = "ceil", fn)
    arity <- switch(fn, abs = c(1L), log = c(1L), sqrt = c(1L), exp = c(1L), ceil = c(1L), floor = c(1L), trunc = c(1L), pmin = 2:1000, pmax = 2:1000, coalesce = 2:1000, integer())
    if (!length(arity) || !length(codes) %in% arity || any(nzchar(arg_names))) ibex_unsupported(paste0("Unsupported arguments to `", fn, "()`."), expr)
    out_nullable <- if (fn == "coalesce") all(vapply(translated, `[[`, logical(1), "nullable")) else nullable
    parallel <- fn %in% c("pmin", "pmax")
    out_type <- if (fn %in% c("log", "sqrt", "exp") ||
                    (parallel && "Float64" %in% vapply(translated, `[[`, character(1), "type"))) {
        "Float64"
    } else translated[[1]]$type
    code <- ibex_call(fn, codes)
    if (parallel) code <- ibex_propagate_nan(code, translated)
    result <- ibex_expr_result(code, out_type, out_nullable, aggregate, refs, rank, ordered)
    if (fn == "coalesce" && out_type == "Categorical") result$levels <- ibex_combined_levels(translated, expr)
    result
}

ibex_translate_quosure <- function(quo, x, context, state) {
    value <- ibex_translate_expr(rlang::quo_get_expr(quo), rlang::quo_get_env(quo), x, context, state)
    if (value$type != "Categorical") value$levels <- NULL
    ibex_check_levels(value, x, rlang::quo_get_expr(quo))
    value
}

ibex_state <- function(x) {
    state <- new.env(parent = emptyenv())
    state$scalars <- x$captured_scalars
    state$groups <- x$groups
    state$helpers <- list()
    state$ordered_shifts <- list()
    state
}

ibex_duration <- function(duration, call = rlang::caller_env()) {
    if (!is.character(duration) || length(duration) != 1L || is.na(duration) ||
        !grepl("^[1-9][0-9]*(ns|us|ms|s|m|h|d|w)$", duration)) {
        rlang::abort("`duration` must be one Ibex duration such as \"5m\" or \"250ms\".", call = call)
    }
    duration
}

ibex_require_timeframe <- function(x, verb) {
    if (is.null(x$time_index)) {
        ibex_unsupported(paste0(verb, "() requires as_timeframe() first."))
    }
}

#' Mark an Ibex lazy table as time-indexed
#'
#' @param .data An [ibex_tbl()].
#' @param index A Timestamp, Date, or integer-nanosecond column.
#' @export
as_timeframe <- function(.data, index) UseMethod("as_timeframe")

#' @export
as_timeframe.ibex_tbl <- function(.data, index) {
    ibex_assert_live(.data)
    index_quo <- rlang::enquo(index)
    positions <- tidyselect::eval_select(index_quo, data = ibex_schema_proxy(.data))
    if (length(positions) != 1L || !identical(names(positions), .data$schema$names[unname(positions)])) {
        rlang::abort("`index` must select exactly one existing column.")
    }
    name <- .data$schema$names[[unname(positions)[[1]]]]
    type <- .data$schema$types[[match(name, .data$schema$names)]]
    if (!type %in% c("Timestamp", "Date", "Int64")) {
        rlang::abort("The TimeFrame index must be a Timestamp, Date, or Int64 column.")
    }
    if (.data$schema$nullable[[match(name, .data$schema$names)]]) {
        rlang::abort("The TimeFrame index must not contain missing values.")
    }
    schema <- .data$schema
    out <- ibex_append_step(
        .data, list(kind = "timeframe", index = name), schema = schema,
        ordering = data.frame(name = name, descending = FALSE)
    )
    out$time_index <- name
    out
}

#' Set the window used by the next mutate
#'
#' @param x An [ibex_tbl()]. A window of time needs a TimeFrame, made with
#'   [as_timeframe()].
#' @param duration An Ibex duration string such as `"5m"`, or a number of rows
#'   such as `"20 rows"`: each row and those before it, in the order of the table.
#' @param aligned Reset windows at the start of each bucket that [resample()]
#'   makes of the same duration. For a window of time only.
#' @export
window <- function(x, ...) UseMethod("window")

#' @export
window.ibex_tbl <- function(x, duration, aligned = FALSE, ...) {
    ibex_assert_live(x)
    if (length(list(...))) rlang::abort("window() has no arguments beyond `duration` and `aligned`.")
    in_rows <- is.character(duration) && length(duration) == 1L && grepl("^[1-9][0-9]* rows?$", duration)
    if (!in_rows) ibex_require_timeframe(x, "window")
    if (!is.null(x$pending_window)) rlang::abort("A window is already pending; follow it with mutate().")
    if (!is.logical(aligned) || length(aligned) != 1L || is.na(aligned)) rlang::abort("`aligned` must be TRUE or FALSE.")
    if (in_rows && aligned) rlang::abort("`aligned` needs a window of time, such as \"5m\".")
    x$pending_window <- list(duration = if (in_rows) duration else ibex_duration(duration), aligned = aligned)
    x
}

ibex_take_window <- function(x) x$pending_window

ibex_select_positions <- function(x, quos, strict = TRUE) {
    tidyselect::eval_select(rlang::expr(c(!!!quos)), data = ibex_schema_proxy(x), strict = strict)
}

# Resolve a `.by` argument to column names, or NULL when it was not supplied.
#
# `.by` is per-verb grouping: it names the keys for this one call and leaves the
# result ungrouped, where `group_by()` sets grouping that persists. Ibex has one
# grouping construct -- the `by` clause on the bracket a verb becomes -- so the
# two spellings translate identically and differ only in what the *frontend*
# records afterwards.
#
# The three rejections are dplyr's own, and they are raised rather than routed
# through the fallback: each is a mistake in the call, not a limit of the
# translation, so falling back would collect the whole input only for local
# dplyr to raise the same error against it.
ibex_resolve_by <- function(x, by, arg = ".by") {
    if (rlang::quo_is_null(by)) {
        return(NULL)
    }
    if (length(x$groups)) {
        rlang::abort(paste0("Can't supply `", arg, "` when `.data` is a grouped data frame."))
    }
    ibex_require_type_selection(by)
    positions <- tidyselect::eval_select(by, data = ibex_schema_proxy(x))
    names <- x$schema$names[unname(positions)]
    # `eval_select` accepts `c(new = old)`; dplyr does not allow it here, and a
    # silent rename would put a name in the output that the plan never binds.
    if (!identical(names(positions), names)) {
        rlang::abort("Can't rename variables in this context.")
    }
    unique(names)
}

select.ibex_tbl <- function(.data, ...) {
    quos <- rlang::enquos(...)
    ibex_with_fallback(.data, "select", function() {
        rlang::inject(ibex_require_type_selection(!!!quos))
        ibex_select_impl(.data, ibex_select_positions(.data, quos))
    }, function(local) dplyr::select(local, !!!quos))
}

ibex_select_impl <- function(.data, positions) {
    selected <- names(positions)
    inputs <- .data$schema$names[unname(positions)]
    missing_groups <- setdiff(.data$groups, inputs)
    if (length(missing_groups)) {
        rlang::inform(paste0("Adding missing grouping variables: ", paste(missing_groups, collapse = ", ")))
        selected <- c(missing_groups, selected)
        inputs <- c(missing_groups, inputs)
    }
    source_pos <- match(inputs, .data$schema$names)
    schema <- lapply(.data$schema[ibex_schema_columns], function(v) v[source_pos])
    schema$names <- selected
    schema$rows <- .data$schema$rows
    fields <- Map(function(out, input) list(name = out, code = ibex_quote_identifier(input)), selected, inputs)
    output_name <- function(input) selected[[match(input, inputs)]]
    groups <- unname(vapply(.data$groups, output_name, character(1)))
    ordering <- if (!is.null(.data$ordering) && all(.data$ordering$name %in% inputs)) {
        ordering <- .data$ordering
        ordering$name <- vapply(ordering$name, output_name, character(1))
        ordering
    } else {
        NULL
    }
    out <- ibex_append_step(.data, list(kind = "project", fields = fields), schema = schema,
                            groups = groups, ordering = ordering)
    # The index follows its column to a new name.
    index <- .data$time_index
    if (!is.null(index)) {
        out$time_index <- if (index %in% inputs) output_name(index)
    }
    out
}

rename.ibex_tbl <- function(.data, ...) {
    quos <- rlang::enquos(...)
    ibex_with_fallback(.data, "rename", function() {
        rlang::inject(ibex_require_type_selection(!!!quos))
        positions <- tidyselect::eval_rename(rlang::expr(c(!!!quos)), data = ibex_schema_proxy(.data))
        ibex_rename_positions(.data, positions)
    }, function(local) dplyr::rename(local, !!!quos))
}

rename_with.ibex_tbl <- function(.data, .fn, .cols = tidyselect::everything(), ...) {
    ibex_assert_live(.data)
    cols <- rlang::enquo(.cols)
    rename <- function(data) dplyr::rename_with(data, .fn, !!cols, ...)
    ibex_with_fallback(.data, "rename_with", function() {
        ibex_require_type_selection(cols)
        # dplyr can resolve the selection and run the name function on a zero-row
        # schema proxy. It also checks return length and duplicate names.
        proxy <- tibble::as_tibble(ibex_schema_proxy(.data), .name_repair = "minimal")
        renamed <- rename(proxy)
        changed <- which(names(proxy) != names(renamed))
        ibex_rename_positions(.data, stats::setNames(changed, names(renamed)[changed]))
    }, rename)
}

ibex_rename_positions <- function(.data, positions) {
    if (!length(positions)) return(.data)
    new_names <- .data$schema$names
    new_names[unname(positions)] <- names(positions)
    mappings <- Map(function(new, pos) list(new = new, old = .data$schema$names[[pos]]), names(positions), unname(positions))
    rename_one <- function(values) {
        stats::setNames(vapply(values, function(value) {
            hit <- match(value, vapply(mappings, `[[`, character(1), "old"))
            if (is.na(hit)) value else mappings[[hit]]$new
        }, character(1)), NULL)
    }
    schema <- .data$schema
    schema$names <- new_names
    groups <- rename_one(.data$groups)
    ordering <- .data$ordering
    if (!is.null(ordering)) ordering$name <- rename_one(ordering$name)
    out <- ibex_append_step(.data, list(kind = "rename", mappings = mappings), schema, groups, ordering)
    if (!is.null(.data$time_index)) out$time_index <- rename_one(.data$time_index)[[1]]
    out
}

relocate.ibex_tbl <- function(.data, ..., .before = NULL, .after = NULL) {
    quos <- rlang::enquos(...)
    before <- rlang::enquo(.before)
    after <- rlang::enquo(.after)
    ibex_with_fallback(.data, "relocate", function() {
        rlang::inject(ibex_require_type_selection(!!!quos, before, after))
        ibex_relocate_impl(.data, quos, before, after)
    }, function(local) dplyr::relocate(local, !!!quos, .before = !!before, .after = !!after))
}

ibex_relocate_impl <- function(.data, quos, before_quo, after_quo) {
    moved <- unname(ibex_select_positions(.data, quos))
    if (!length(moved)) return(.data)
    remaining <- setdiff(seq_along(.data$schema$names), moved)
    if (!rlang::quo_is_null(before_quo) && !rlang::quo_is_null(after_quo)) rlang::abort("Only one of `.before` and `.after` may be supplied.")
    insert_at <- 1L
    if (!rlang::quo_is_null(after_quo)) {
        anchor <- tidyselect::eval_select(after_quo, ibex_schema_proxy(.data))
        insert_at <- match(tail(unname(anchor), 1L), remaining) + 1L
        if (is.na(insert_at)) insert_at <- length(remaining) + 1L
    } else if (!rlang::quo_is_null(before_quo)) {
        anchor <- tidyselect::eval_select(before_quo, ibex_schema_proxy(.data))
        insert_at <- match(head(unname(anchor), 1L), remaining)
        if (is.na(insert_at)) insert_at <- 1L
    }
    order <- append(remaining, moved, after = insert_at - 1L)
    fields <- lapply(.data$schema$names[order], function(name) list(name = name, code = ibex_quote_identifier(name)))
    schema <- lapply(.data$schema[ibex_schema_columns], function(v) v[order])
    schema$rows <- .data$schema$rows
    ibex_append_step(.data, list(kind = "project", fields = fields), schema = schema)
}

filter.ibex_tbl <- function(.data, ..., .by = NULL, .preserve = FALSE) {
    ibex_filter(.data, rlang::enquos(...), rlang::enquo(.by), .preserve, "filter")
}

filter_out.ibex_tbl <- function(.data, ..., .by = NULL, .preserve = FALSE) {
    ibex_filter(.data, rlang::enquos(...), rlang::enquo(.by), .preserve, "filter_out")
}

ibex_filter <- function(.data, dots, by, .preserve, verb) {
    replay <- function(local) {
        filter <- getExportedValue("dplyr", verb)
        filter(local, !!!dots, .by = !!by, .preserve = .preserve)
    }
    exclude <- identical(verb, "filter_out")
    native <- function(.data, dots) {
        by_columns <- ibex_resolve_by(.data, by)
        groups <- by_columns %||% .data$groups
        if (isTRUE(.preserve)) ibex_unsupported("`.preserve = TRUE` is not a native filter option.")
        state <- ibex_state(.data)
        state$by <- !is.null(by_columns)
        state$groups <- groups
        translated <- lapply(dots, function(quo) {
            if (exclude && identical(rlang::quo_get_expr(quo), NA)) {
                return(ibex_expr_result("false", "Bool", FALSE))
            }
            state$null_float_comparison <- TRUE
            state$drops_missing <- TRUE
            ibex_translate_quosure(quo, .data, "filter", state)
        })
        if (!length(translated) && !exclude) return(.data)
        has_aggregate <- any(vapply(translated, `[[`, logical(1), "aggregate"))
        has_ordered <- any(vapply(translated, `[[`, logical(1), "ordered"))
        # A shift or a running value reads the rows that another predicate drops.
        reads_others <- any(vapply(translated, function(value) value$ordered && !value$rank, logical(1)))
        predicates <- lapply(translated, `[[`, "code")
        if (exclude) {
            if (!all(vapply(translated, function(x) identical(x$type, "Bool"), logical(1)))) {
                ibex_unsupported("Native filter_out() requires logical predicates.")
            }
            # Drop only a TRUE conjunction. A missing predicate keeps the row.
            if (length(predicates)) {
                combined <- list(kind = "fragment", parts = predicates, sep = " && ")
                predicates <- list(ibex_fragment("!", ibex_call("coalesce", list(combined, "false"))))
            } else {
                predicates <- list("false")
            }
        }
        schema <- .data$schema
        schema$rows <- if (exclude && !length(translated)) 0 else NA_real_
        if (!has_aggregate && !length(state$helpers) && !reads_others && !(has_ordered && length(groups))) {
            return(ibex_append_step(.data, list(kind = "filter", predicates = predicates),
                                    schema = schema, scalars = state$scalars))
        }
        # A filter's predicates all observe the same input. Stage their
        # conjunction together before applying any row selection.
        out <- ibex_add_helpers(.data, state)
        occupied <- ibex_plan_names(out)
        candidates <- sprintf("__ibex_filter_%04d", seq_len(length(occupied) + 1L))
        helper <- setdiff(candidates, occupied)[[1]]
        staged <- list(kind = "fragment", parts = predicates, sep = " && ")
        intermediate <- out$schema
        intermediate$names <- c(intermediate$names, helper)
        intermediate$types <- c(intermediate$types, "Bool")
        intermediate$categorical <- c(intermediate$categorical, FALSE)
        intermediate$timezone <- c(intermediate$timezone, NA_character_)
        intermediate$levels <- c(intermediate$levels, list(NULL))
        out <- ibex_append_step(out, list(kind = "update", groups = groups,
                                           fields = list(list(name = helper, code = staged))),
                                schema = intermediate, scalars = state$scalars)
        out <- ibex_append_step(out, list(kind = "filter", predicates = list(
            list(kind = "column", name = helper)
        )))
        fields <- lapply(schema$names, function(name) list(name = name, code = ibex_quote_identifier(name)))
        ibex_append_step(out, list(kind = "project", fields = fields), schema = schema)
    }
    ibex_with_r_steps(.data, verb, function() native(.data, dots), function(condition) {
        if (isTRUE(.preserve)) return(NULL)
        ibex_filter_in_r(.data, dots, ibex_resolve_by(.data, by), native)
    }, replay)
}

# Materialize each shift in its own order, then evaluate the enclosing
# expression in encounter order, including any ordinary lag or lead calls.
ibex_stage_ordered_shifts <- function(x, shifts, output_name, scalars) {
    occupied <- c(ibex_plan_names(x), names(shifts), output_name)
    candidates <- sprintf("__ibex_shift_order_%04d",
                          seq_len(length(occupied) + 1L + length(shifts)))
    private <- setdiff(candidates, occupied)
    position <- private[[1L]]
    ordering <- x$ordering
    x <- ibex_add_private_field(x, position, ibex_call("cumsum", list("1")),
                                "Int64", scalars = scalars)
    for (i in seq_along(shifts)) {
        shift <- shifts[[i]]
        key <- shift$key$code$name
        if (shift$key$type == "Float64") {
            # dplyr interleaves NA and NaN in original order at the end.
            key <- private[[i + 1L]]
            x <- ibex_add_private_field(x, key, ibex_call("null_if_nan", list(shift$key$code)),
                                        "Float64")
        }
        x <- ibex_append_step(x, list(kind = "order", names = c(key, position),
                                      descending = c(FALSE, FALSE)), ordering = NULL)
        x <- ibex_add_private_field(x, names(shifts)[[i]], shift$code, shift$type, by = x$groups,
                                    zone = if (shift$type == "Timestamp") {
                                        ibex_code_zone(shift$code, x, scalars)
                                    } else NA_character_)
    }
    ibex_append_step(x, list(kind = "order", names = position, descending = FALSE),
                     ordering = ordering)
}

ibex_mutate_columns <- function(x, original, changed, used, keep, before, after) {
    columns <- x$schema$names
    if (!rlang::quo_is_null(before) || !rlang::quo_is_null(after)) {
        ibex_require_type_selection(before, after)
        # Resolve placement against the post-mutation schema, including any
        # columns that retention will subsequently drop.
        proxy <- tibble::as_tibble(ibex_schema_proxy(x), .name_repair = "minimal")
        added <- setdiff(columns, original)
        columns <- names(dplyr::relocate(proxy, tidyselect::all_of(added),
                                         .before = !!before, .after = !!after))
    }
    if (keep == "all") return(columns)
    retained <- switch(keep, used = used, unused = setdiff(original, used), none = character())
    intersect(columns, c(changed, x$groups, retained))
}

# The zones of the timestamps `code` may return, the deciding one first: NA for a
# column, "" for a captured POSIXct without a zone.
ibex_timestamp_zones <- function(code, x, scalars) {
    if (!is.list(code)) return(character())
    if (!is.null(code$known_zone)) return(code$known_zone)
    kind <- code$kind
    if (identical(kind, "column")) {
        type <- x$schema$types[match(code$name, x$schema$names)]
        return(if (isTRUE(type == "Timestamp")) NA_character_ else character())
    }
    if (identical(kind, "capture")) {
        value <- scalars[[code$id]]
        if (!inherits(value, "POSIXct")) return(character())
        tzone <- attr(value, "tzone")
        return(if (is.null(tzone) || !nzchar(tzone[[1L]])) "" else .Call(ibex_c_posixct_zone, value))
    }
    arms <- code$zone_arms %||% if (identical(code$name, "coalesce")) code$args
    if (isTRUE(code$first_zone)) return(unlist(lapply(arms, ibex_timestamp_zones, x, scalars), use.names = FALSE))
    if (!is.null(arms)) {
        # vctrs' common type: a value without a zone gives way to one with.
        zones <- lapply(unname(arms), ibex_timestamp_zones, x, scalars)
        first <- vapply(Filter(length, zones), `[[`, character(1), 1L)
        zoned <- first[is.na(first) | nzchar(first)]
        return(c(head(c(zoned, first), 1L), unlist(zones, use.names = FALSE)))
    }
    parts <- if (is.null(kind)) code else c(code$args, code$parts)
    unlist(lapply(parts, ibex_timestamp_zones, x, scalars), use.names = FALSE)
}

# The zone a computed column of each type starts out with, until it is worked out.
ibex_unknown_zone <- function(types) {
    unname(ifelse(types == "Timestamp", "", NA_character_))
}

# The zone of a timestamp computed by `code`: NA for UTC, "" where it is not known.
ibex_code_zone <- function(code, x, scalars) {
    zones <- ibex_timestamp_zones(code, x, scalars)
    if (!length(zones)) return("")
    zone <- zones[[1L]]
    if (is.na(zone)) {
        # A column decides. Which one does not matter if all have the same zone.
        columns <- ibex_code_columns(code)
        pos <- match(columns, x$schema$names)
        pos <- pos[!is.na(pos) & x$schema$types[pos] == "Timestamp"]
        zone <- unique(x$schema$timezone[pos])
        return(if (length(zone) == 1L) zone else "")
    }
    if (!nzchar(zone)) zone <- .Call(ibex_c_posixct_zone, .POSIXct(0))
    if (identical(zone, "UTC")) NA_character_ else zone
}

ibex_code_columns <- function(code) {
    if (!is.list(code)) return(character())
    if (identical(code$kind, "column")) return(code$name)
    parts <- if (is.null(code$kind)) code else c(code$args, code$parts)
    unlist(lapply(parts, ibex_code_columns), use.names = FALSE)
}

# An Ibex scalar has no zone, so a field that takes its zone from a captured
# POSIXct needs a label. A column brings its own zone. `x` is the plan the fields
# read, `out` the plan that holds them, whose schema records the zones.
ibex_label_zones <- function(out, fields, x, scalars) {
    labels <- list()
    for (field in fields) {
        if (!identical(field$type, "Timestamp")) next
        out$schema$timezone[[match(field$name, out$schema$names)]] <- ibex_code_zone(field$code, x, scalars)
        zones <- ibex_timestamp_zones(field$code, x, scalars)
        if (!length(zones) || is.na(zones[[1L]])) next
        zone <- if (nzchar(zones[[1L]])) zones[[1L]] else .Call(ibex_c_posixct_zone, .POSIXct(0))
        # Without a label the field is UTC, unless a column gave it a zone.
        if (zone == "UTC" && !anyNA(zones)) next
        code <- ibex_call("in_timezone", list(list(kind = "column", name = field$name),
                                              paste0("\"", zone, "\"")))
        labels <- c(labels, list(list(name = field$name, code = code)))
    }
    if (!length(labels)) return(out)
    ibex_append_step(out, list(kind = "update", fields = labels, groups = character()), out$schema,
                     ordering = out$ordering)
}

# Add the fields of `dots`. The result is the table, the names written, and with
# `track_usage` the names read.
ibex_mutate_fields <- function(out, dots, track_usage = FALSE, by = FALSE) {
    used_columns <- character()
    written <- character()
    for (i in seq_along(dots)) {
        quos <- rlang::exprs_auto_name(ibex_expand_dot(dots[i], out))
        targets <- names(quos)
        state <- ibex_state(out)
        state$written <- written
        state$by <- by
        # As in R, a comparison with NaN is NA.
        state$null_float_comparison <- TRUE
        # The fields of an across() all read the columns as they were. Those of
        # one update read each other's.
        private <- FALSE
        fields <- list()
        for (k in seq_along(quos)) {
            name <- targets[[k]]
            state$mutate_name <- targets
            state$used_columns <- character()
            translated <- ibex_translate_quosure(quos[[k]], out, "update", state)
            if (track_usage) used_columns <- union(used_columns, state$used_columns)
            private <- private || any(state$used_columns %in% vapply(fields, `[[`, character(1), "name"))
            if (identical(translated$code, list(kind = "column", name = name))) next
            # The core rejects this too, but only at execution.
            if (identical(name, out$time_index)) {
                ibex_unsupported(paste0("Native updates cannot overwrite the TimeFrame index `", name, "`."),
                                 rlang::quo_get_expr(quos[[k]]))
            }
            fields <- c(fields, list(c(list(name = name), translated)))
        }
        if (length(fields)) {
            changes_groups <- any(written %in% out$groups)
            out <- ibex_append_update(out, fields, state, private, changes_groups)
        }
        written <- union(written, targets)
    }
    out$pending_window <- NULL
    list(table = out, written = written, used = used_columns)
}

# One update of `fields`, translated under `state`. With `private`, no field
# reads what another writes.
ibex_append_update <- function(out, fields, state, private, changes_groups) {
    targets <- vapply(fields, `[[`, character(1), "name")
    output_names <- unique(c(out$schema$names, targets))
    if (private) {
        occupied <- c(ibex_plan_names(out), names(state$ordered_shifts), names(state$helpers), targets)
        candidates <- sprintf("__ibex_across_%04d", seq_len(length(occupied) + length(fields)))
        names <- setdiff(candidates, occupied)[seq_along(fields)]
        for (k in seq_along(fields)) fields[[k]]$name <- names[[k]]
    }
    names <- vapply(fields, `[[`, character(1), "name")
    types <- vapply(fields, `[[`, character(1), "type")
    grouped <- any(vapply(fields, function(field) field$aggregate || field$ordered, logical(1)))
    step_groups <- if (grouped) out$groups else character()
    ordering <- out$ordering
    if (!is.null(ordering) && any(targets %in% ordering$name)) ordering <- NULL
    has_helpers <- length(state$helpers) > 0L
    out <- ibex_add_helpers(out, state)
    has_ordered_shifts <- length(state$ordered_shifts) > 0L
    if (has_ordered_shifts) {
        # dplyr keeps the groups from the start of the verb even if an
        # earlier field has overwritten a grouping column.
        if (changes_groups) ibex_unsupported("Native shift order_by requires unchanged grouping keys.")
        out <- ibex_stage_ordered_shifts(out, state$ordered_shifts, names, state$scalars)
    }
    source <- out
    schema <- out$schema
    added <- setdiff(names, schema$names)
    schema$names <- c(schema$names, added)
    pos <- match(names, schema$names)
    schema$types[pos] <- types
    schema$categorical[pos] <- FALSE
    schema$timezone[pos] <- ibex_unknown_zone(types)
    schema$levels[pos] <- lapply(fields, `[[`, "levels")
    fields <- lapply(fields, `[`, c("name", "code", "type"))
    out <- ibex_append_step(out, list(kind = "update", fields = lapply(fields, `[`, c("name", "code")),
                                      groups = step_groups, window = ibex_take_window(out)),
                            schema, ordering = ordering, scalars = state$scalars)
    out <- ibex_label_zones(out, fields, source, state$scalars)
    if (has_ordered_shifts || has_helpers || private) {
        inputs <- output_names
        if (private) inputs[match(targets, output_names)] <- names
        schema <- out$schema
        positions <- match(inputs, schema$names)
        columns <- ibex_schema_columns
        schema[columns] <- lapply(schema[columns], function(column) column[positions])
        schema$names <- output_names
        out <- ibex_append_step(out, list(kind = "project", fields = Map(function(name, input) {
            list(name = name, code = ibex_quote_identifier(input))
        }, output_names, inputs)), schema = schema)
    }
    out
}

ibex_mutate_impl <- function(.data, dots, keep = "all", before = rlang::quo(NULL),
                             after = rlang::quo(NULL), by = NULL) {
    out <- .data
    if (!is.null(by)) out$groups <- by
    result <- ibex_mutate_fields(out, dots, keep %in% c("used", "unused"), !is.null(by))
    ibex_finish_mutate(.data, result, keep, before, after, by)
}

# The table of a mutate() of `.data`, whose fields `result` holds.
ibex_finish_mutate <- function(.data, result, keep, before, after, by) {
    out <- result$table
    columns <- ibex_mutate_columns(out, .data$schema$names, result$written, result$used,
                                   keep, before, after)
    # Per-call keys participate in retention and disappear from the grouping metadata.
    if (!is.null(by)) out$groups <- character()
    if (!identical(columns, out$schema$names)) {
        if (!length(columns)) ibex_unsupported("Native mutate() requires at least one output column.")
        out <- rlang::inject(select(out, tidyselect::all_of(!!columns)))
    }
    out
}

mutate.ibex_tbl <- function(.data, ..., .by = NULL, .keep = c("all", "used", "unused", "none"), .before = NULL, .after = NULL) {
    dots <- rlang::enquos(...)
    by <- rlang::enquo(.by)
    before <- rlang::enquo(.before)
    after <- rlang::enquo(.after)
    keep <- rlang::arg_match(.keep)
    replay <- function(local) {
        dplyr::mutate(local, !!!dots, .by = !!by, .keep = keep, .before = !!before, .after = !!after)
    }
    ibex_with_r_steps(.data, "mutate", function() {
        ibex_mutate_impl(.data, dots, keep, before, after, by = ibex_resolve_by(.data, by))
    }, function(condition) {
        # Which columns R code used is only known to dplyr.
        if (keep %in% c("used", "unused")) return(NULL)
        by <- ibex_resolve_by(.data, by)
        ibex_finish_mutate(.data, ibex_mutate_in_r(.data, dots, by), keep, before, after, by)
    }, replay)
}

transmute.ibex_tbl <- function(.data, ...) {
    dots <- rlang::enquos(...)
    replay <- function(local) dplyr::transmute(local, !!!dots)
    finish <- function(result) {
        out <- result$table
        keep <- unique(c(out$groups, result$written))
        if (!length(keep)) ibex_unsupported("Native transmute() requires at least one output column.")
        rlang::inject(select(out, tidyselect::all_of(!!keep)))
    }
    ibex_with_r_steps(.data, "transmute", function() finish(ibex_mutate_fields(.data, dots)),
                      function(condition) finish(ibex_mutate_in_r(.data, dots, NULL)), replay)
}

# `compute` adds the computed keys: ibex_mutate_fields(), or ibex_compute_in_r()
# for those that Ibex cannot run.
ibex_group_by_impl <- function(x, dots, add, drop = TRUE, compute = ibex_mutate_fields) {
    if (!isTRUE(drop)) ibex_unsupported("`.drop = FALSE` cannot be represented by native grouping.")
    original_groups <- x$groups
    keys <- names(rlang::exprs_auto_name(dots)) %||% character()
    if (any(nzchar(names(dots))) || !all(vapply(dots, rlang::quo_is_symbol, logical(1)))) {
        # dplyr evaluates computed keys on the whole input, even with .add.
        pending_window <- x$pending_window
        x$groups <- character()
        x$pending_window <- NULL
        result <- compute(x, dots)
        x <- result$table
        keys <- result$written
        x$pending_window <- pending_window
    }
    if (any(!keys %in% x$schema$names)) ibex_unsupported("group_by() references an unknown column.")
    x$groups <- if (isTRUE(add)) union(original_groups, keys) else unique(keys)
    x
}

group_by.ibex_tbl <- function(.data, ..., .add = FALSE, .drop = TRUE) {
    ibex_assert_live(.data)
    dots <- rlang::enquos(..., .ignore_empty = "all")
    replay <- function(local) dplyr::group_by(local, !!!dots, .add = .add, .drop = .drop)
    run <- function(compute) ibex_group_by_impl(.data, dots, .add, .drop, compute)
    ibex_with_r_steps(.data, "group_by", function() run(ibex_mutate_fields), function(condition) run(ibex_compute_in_r), replay)
}

group_vars.ibex_tbl <- function(x) x$groups

ungroup.ibex_tbl <- function(x, ...) {
    ibex_assert_live(x)
    dots <- rlang::enquos(...)
    if (!length(dots)) {
        x$groups <- character()
        return(x)
    }
    remove <- vapply(dots, function(quo) {
        expr <- rlang::quo_get_expr(quo)
        if (!is.symbol(expr)) rlang::abort("ungroup() arguments must be grouping column names.")
        as.character(expr)
    }, character(1))
    x$groups <- setdiff(x$groups, remove)
    x
}

# The fields of a summarise() or a resample(), by name.
ibex_aggregate_fields <- function(x, dots, keys, state, verb) {
    refuse <- function(quo, problem) ibex_unsupported(paste0("Native ", verb, "() ", problem), rlang::quo_get_expr(quo))
    state$groups <- if (verb == "resample") c(keys, x$time_index) else keys
    state$null_float_comparison <- TRUE
    # across() also selects the fields before it.
    current <- x
    translated <- list()
    for (i in seq_along(dots)) {
        quos <- ibex_expand_dot(dots[i], current, state$groups)
        fields <- Map(function(quo, name) {
            if (!nzchar(name)) refuse(quo, "expressions must be named.")
            value <- ibex_translate_quosure(quo, x, "aggregate", state)
            if (!value$aggregate) refuse(quo, "expressions must contain an aggregate.")
            if (!all(value$refs %in% keys)) refuse(quo, "references non-group columns outside aggregate calls.")
            list(name = name, code = value$code, type = value$type, levels = value$levels, value = value)
        }, quos, names(quos) %||% "")
        names(fields) <- names(quos)
        translated <- c(translated, fields)
        if (verb == "summarise") {
            # To dplyr, the name now means this one value per group.
            state$created <- c(state$created, names(fields))
            for (field in fields) state$fields[[field$name]] <- field$value
            schema <- current$schema
            schema$names <- c(schema$names, setdiff(names(fields), schema$names))
            pos <- match(names(fields), schema$names)
            schema$types[pos] <- vapply(fields, `[[`, character(1), "type")
            schema$categorical[pos] <- FALSE
            schema$timezone[pos] <- NA_character_
            schema$levels[pos] <- lapply(fields, function(field) field$value$levels)
            current$schema <- schema
        }
    }
    translated
}

summarise.ibex_tbl <- function(.data, ..., .by = NULL, .groups = NULL) {
    # A window gives every row its own value, so it has no one-row-per-group
    # reading. Collecting would not help: local dplyr has no windows either.
    if (!is.null(.data$pending_window)) {
        rlang::abort(c(
            "window() cannot be followed by summarise(), count() or tally().",
            i = "Use mutate() for a rolling value on each row.",
            i = "Use resample() for one row per time bar."
        ))
    }
    dots <- rlang::enquos(...)
    by <- rlang::enquo(.by)
    replay <- function(local) dplyr::summarise(local, !!!dots, .by = !!by, .groups = .groups)
    ibex_with_r_steps(.data, "summarise", function() {
        by_cols <- ibex_resolve_by(.data, by)
        if (!is.null(by_cols) && !is.null(.groups)) rlang::abort("Can't supply both `.by` and `.groups`.")
        # `.by` groups this call and nothing after it, so the result is always
        # ungrouped -- there is no `.groups` to honour and no last key to drop.
        keys <- by_cols %||% .data$groups
        groups_mode <- if (!is.null(by_cols)) "drop" else .groups %||% if (length(.data$groups)) "drop_last" else "drop"
        if (!groups_mode %in% c("drop", "drop_last", "keep")) ibex_unsupported("Unsupported `.groups` value.")
        state <- ibex_state(.data)
        state$positions <- list()
        state$by <- !is.null(by_cols)
        translated <- ibex_aggregate_fields(.data, dots, keys, state, "summarise")
        translated <- lapply(translated, function(field) field[c("name", "code", "type", "levels")])
        if (is.null(by_cols) && any(names(translated) %in% keys)) {
            ibex_unsupported("The result is sorted by its keys, of which a field takes the name.")
        }
        group_pos <- match(keys, .data$schema$names)
        group_fields <- lapply(keys, function(name) list(name = name, code = ibex_quote_identifier(name)))
        fields <- c(group_fields, translated)
        schema <- list(
            names = c(keys, names(translated)),
            types = c(.data$schema$types[group_pos], vapply(translated, `[[`, character(1), "type")),
            categorical = c(.data$schema$categorical[group_pos], rep(FALSE, length(translated))),
            timezone = c(.data$schema$timezone[group_pos],
                         ibex_unknown_zone(vapply(translated, `[[`, character(1), "type"))),
            levels = c(.data$schema$levels[group_pos], unname(lapply(translated, `[[`, "levels"))),
            rows = NA_real_
        )
        groups <- switch(groups_mode, drop = character(), drop_last = head(keys, -1L), keep = keys)
        input <- .data
        for (name in names(state$positions)) {
            field <- state$positions[[name]]
            input <- ibex_add_private_field(input, name, field$code, field$type, field$groups, state$scalars)
        }
        input <- ibex_apply_row_order(input, state, translated, keys)
        out <- ibex_append_step(input, list(kind = "aggregate", fields = fields, groups = keys),
                                schema, groups, NULL, state$scalars)
        # An aggregate returns a DataFrame, even when the index is a group key.
        out$time_index <- NULL
        out <- ibex_label_zones(out, translated, .data, state$scalars)
        # As dplyr does, sort by the keys of group_by(), and leave the groups of `.by` in
        # the order in which they first appear.
        if (is.null(by_cols) && length(keys)) out <- ibex_sort_groups(out, keys)
        out
    }, function(condition) {
        ibex_summarise_in_r(.data, dots, ibex_resolve_by(.data, by), .groups, condition)
    }, replay)
}

#' Aggregate a TimeFrame into fixed time bars
#'
#' @param .data A TimeFrame created with [as_timeframe()].
#' @param duration An Ibex duration string such as `"1m"`.
#' @param ... Named aggregate expressions, for example `close = last(price)`.
#' @param .by Optional grouping columns for separate bars per group.
#' @param aligned Accepted for symmetry with [window()]; resample buckets are
#'   always aligned: weeks start on Monday, and `"1mo"` and `"1y"` are calendar
#'   months and years.
#' @export
resample <- function(.data, ...) UseMethod("resample")

#' @export
resample.ibex_tbl <- function(.data, duration, ..., .by = NULL, aligned = FALSE) {
    dots <- rlang::enquos(...)
    by <- rlang::enquo(.by)
    ibex_with_fallback(.data, "resample", function() {
        ibex_require_timeframe(.data, "resample")
        if (!is.logical(aligned) || length(aligned) != 1L || is.na(aligned)) rlang::abort("`aligned` must be TRUE or FALSE.")
        keys <- ibex_resolve_by(.data, by) %||% .data$groups
        state <- ibex_state(.data)
        translated <- ibex_aggregate_fields(.data, dots, keys, state, "resample")
        index_pos <- match(.data$time_index, .data$schema$names)
        group_pos <- match(keys, .data$schema$names)
        # The runtime always retains the index as the bar label, even when it
        # was not named in select; include it in the frontend schema too.
        output_keys <- setdiff(keys, .data$time_index)
        output_key_pos <- match(output_keys, .data$schema$names)
        fields <- c(
            lapply(output_keys, function(name) list(name = name, code = ibex_quote_identifier(name))),
            translated
        )
        schema <- list(
            names = c(.data$time_index, output_keys, names(translated)),
            types = c(.data$schema$types[[index_pos]], .data$schema$types[output_key_pos], vapply(translated, `[[`, character(1), "type")),
            categorical = c(.data$schema$categorical[[index_pos]], .data$schema$categorical[output_key_pos], rep(FALSE, length(translated))),
            timezone = c(.data$schema$timezone[[index_pos]], .data$schema$timezone[output_key_pos],
                         ibex_unknown_zone(vapply(translated, `[[`, character(1), "type"))),
            levels = c(list(NULL), .data$schema$levels[output_key_pos], unname(lapply(translated, `[[`, "levels"))),
            rows = NA_real_
        )
        out <- ibex_append_step(.data, list(kind = "resample", duration = ibex_duration(duration),
                                             aligned = aligned, fields = fields, groups = keys), schema,
                                groups = character(),
                                ordering = data.frame(name = .data$time_index, descending = FALSE),
                                scalars = state$scalars)
        out$pending_window <- NULL
        ibex_label_zones(out, translated, .data, state$scalars)
    }, function(local) {
        ibex_unsupported("resample() cannot be replayed with local dplyr; use fallback = \"error\".")
    })
}

arrange.ibex_tbl <- function(.data, ..., .by_group = FALSE) {
    dots <- rlang::enquos(...)
    replay <- function(local) dplyr::arrange(local, !!!dots, .by_group = .by_group)
    run <- function(compute) {
        fields <- do.call(c, lapply(seq_along(dots), function(i) {
            ibex_expand_dot(dots[i], .data, groups = character())
        }))
        computed <- list()
        occupied <- ibex_plan_names(.data)
        private <- setdiff(sprintf("__ibex_sort_%04d", seq_len(length(occupied) + length(fields))), occupied)
        parsed <- lapply(unname(fields), function(quo) {
            expr <- rlang::quo_get_expr(quo)
            env <- rlang::quo_get_env(quo)
            descending <- FALSE
            is_desc <- is.call(expr) && length(expr) == 2L && (
                identical(expr[[1]], as.name("desc")) ||
                    identical(ibex_call_identity(expr[[1]], rlang::quo_get_env(quo)), "dplyr::desc")
            )
            if (is_desc) {
                if (identical(expr[[1]], as.name("desc"))) {
                    resolved <- ibex_called_function("desc", rlang::quo_get_env(quo))
                    if (!identical(resolved, dplyr::desc)) ibex_unsupported("Masked desc() is not translated.", expr)
                }
                expr <- expr[[2]]
                descending <- TRUE
            }
            if (is.symbol(expr) && as.character(expr) %in% .data$schema$names) {
                name <- as.character(expr)
            } else {
                name <- private[[length(computed) + 1L]]
                computed[[name]] <<- rlang::new_quosure(expr, env)
            }
            list(name = name, descending = descending)
        })
        if (isTRUE(.by_group)) {
            parsed <- c(lapply(.data$groups, function(name) list(name = name, descending = FALSE)), parsed)
        }
        if (!length(parsed)) return(.data)
        names <- vapply(parsed, `[[`, character(1), "name")
        descending <- vapply(parsed, `[[`, logical(1), "descending")
        if (!length(computed)) return(ibex_sort_by(.data, names, descending))
        # dplyr computes what it sorts by from all rows, whatever the groups.
        x <- .data
        x$groups <- character()
        x$pending_window <- NULL
        x <- compute(x, computed)$table
        x$groups <- .data$groups
        out <- ibex_sort_by(x, names, descending)
        out <- ibex_append_step(out, list(kind = "project", fields = lapply(.data$schema$names, function(name) {
            list(name = name, code = ibex_quote_identifier(name))
        })), schema = .data$schema, ordering = NULL)
        out$pending_window <- .data$pending_window
        out
    }
    ibex_with_r_steps(.data, "arrange", function() run(ibex_mutate_fields), function(condition) run(ibex_compute_in_r), replay)
}

ibex_slice_ends <- function(.data, dots, n, prop, by, direction) {
    n_missing <- missing(n)
    prop_missing <- missing(prop)
    verb <- paste0("slice_", direction)
    slice <- getExportedValue("dplyr", verb)
    replay <- function(local) {
        args <- dots
        if (!n_missing) args$n <- n
        if (!prop_missing) args$prop <- prop
        if (!rlang::quo_is_null(by)) args$by <- by
        rlang::inject(slice(local, !!!args))
    }
    ibex_with_fallback(.data, verb, function() {
        if (length(dots) || !prop_missing) {
            ibex_unsupported(paste0("Native ", verb, "() requires a constant `n`."))
        }
        local_groups <- ibex_resolve_by(.data, by, arg = "by")
        groups <- local_groups %||% .data$groups
        count <- if (n_missing) 1L else n
        if (!is.numeric(count) || length(count) != 1L || is.na(count) ||
            count < 0 || count > .Machine$integer.max || count != trunc(count)) {
            ibex_unsupported("`n` must be one non-negative integer.")
        }
        schema <- .data$schema
        step <- list(kind = "slice", direction = direction, n = as.integer(count), groups = groups)
        if (!length(groups) || count == 0) {
            schema$rows <- if (count == 0) 0 else min(schema$rows, count)
            return(ibex_append_step(.data, step, schema = schema))
        }
        if (!is.null(.data$time_index)) {
            ibex_unsupported("Native grouped slicing requires a table without a TimeFrame index.")
        }

        # Ibex slices each group in encounter order. dplyr then emits the
        # groups in key order for group_by(), or first-seen order for by.
        if (is.null(local_groups)) {
            # Key order only needs a stable sort on the keys: the slice keeps
            # its rows in encounter order and `order` is stable, so each group's
            # rows stay in encounter order. No per-row position is needed, and
            # computing one cost as much as the slice itself on 1e7 rows.
            schema$rows <- NA_real_
            out <- ibex_append_step(.data, step, schema = schema)
            return(ibex_sort_by(out, groups, rep(FALSE, length(groups)), nan_as_na = FALSE))
        }
        if (count == 1 && direction == "head") {
            # The first rows of the groups are in first-seen order as they come.
            schema$rows <- NA_real_
            return(ibex_append_step(.data, step, schema = schema))
        }
        # First-seen order needs each group's first position, so rows carry one.
        occupied <- ibex_plan_names(.data)
        candidates <- sprintf("__ibex_slice_%04d", seq_len(length(occupied) + 2L))
        private <- head(setdiff(candidates, occupied), 2L)
        position <- private[[1L]]
        out <- ibex_add_private_field(.data, position, ibex_call("cumsum", list("1")), "Int64")
        first_in_group <- ibex_call("min", list(list(kind = "column", name = position),
                                                default = "null"))
        out <- ibex_add_private_field(out, private[[2L]], first_in_group, "Int64", by = groups)
        staged_schema <- out$schema
        staged_schema$rows <- NA_real_
        out <- ibex_append_step(out, step, schema = staged_schema)
        out <- ibex_append_step(out, list(kind = "order", names = c(private[[2L]], position),
                                         descending = c(FALSE, FALSE)),
                                ordering = NULL)
        fields <- lapply(schema$names, function(name) list(name = name, code = ibex_quote_identifier(name)))
        schema$rows <- NA_real_
        ibex_append_step(out, list(kind = "project", fields = fields), schema = schema)
    }, replay)
}

slice_head.ibex_tbl <- function(.data, ..., n, prop, by = NULL) {
    ibex_slice_ends(.data, list(...), n, prop, rlang::enquo(by), "head")
}

slice_tail.ibex_tbl <- function(.data, ..., n, prop, by = NULL) {
    ibex_slice_ends(.data, list(...), n, prop, rlang::enquo(by), "tail")
}

# slice_min() and slice_max() with `with_ties = FALSE` are a stable arrange with
# missing values last, then the first `n` rows of each group -- the two verbs
# that already translate. Ties keep encounter order, as dplyr's sequential
# ranking does. With ties kept, the rows of a rank up to `n` are sorted instead.
ibex_slice_ranked <- function(.data, order_by, dots, n, prop, by, with_ties, na_rm, verb) {
    n_missing <- missing(n)
    prop_missing <- missing(prop)
    slice <- getExportedValue("dplyr", verb)
    replay <- function(local) {
        args <- dots
        if (!n_missing) args$n <- n
        if (!prop_missing) args$prop <- prop
        if (!rlang::quo_is_null(by)) args$by <- by
        rlang::inject(slice(local, order_by = !!order_by, !!!args,
                            with_ties = with_ties, na_rm = na_rm))
    }
    run <- function(in_r) {
        if (length(dots) || !prop_missing) {
            ibex_unsupported(paste0("Native ", verb, "() requires a constant `n`."))
        }
        if (!rlang::quo_is_null(by)) {
            # With `by`, dplyr orders groups by first appearance in the input,
            # not in the ranked rows this composition would see.
            ibex_unsupported(paste0("Native ", verb, "() does not support `by`."))
        }
        if (!isTRUE(with_ties) && !identical(with_ties, FALSE)) {
            ibex_unsupported("`with_ties` must be TRUE or FALSE.")
        }
        if (isTRUE(with_ties) && !n_missing && !(rlang::is_scalar_integerish(n, finite = TRUE) && n >= 0)) {
            ibex_unsupported("`n` must be one non-negative integer.")
        }
        if (!isTRUE(na_rm) && !identical(na_rm, FALSE)) {
            ibex_unsupported("`na_rm` must be TRUE or FALSE.")
        }
        if (rlang::quo_is_missing(order_by)) ibex_unsupported("`order_by` is required.")
        expr <- rlang::quo_get_expr(order_by)
        env <- rlang::quo_get_env(order_by)
        column <- expr
        flipped <- FALSE
        if (is.call(column) && length(column) == 2L &&
            identical(ibex_call_identity(column[[1]], env), "dplyr::desc")) {
            column <- column[[2]]
            flipped <- TRUE
        }
        original <- .data$schema$names
        computed <- !is.symbol(column) || !as.character(column) %in% original
        if (computed) {
            occupied <- ibex_plan_names(.data)
            place <- setdiff(sprintf("__ibex_order_%04d", seq_len(length(occupied) + 1L)), occupied)[[1]]
            .data <- ibex_add_order(.data, place, rlang::new_quosure(column, env), in_r, verb)
            column <- as.name(place)
        }
        name <- as.character(column)
        descending <- xor(identical(verb, "slice_max"), flipped)
        input <- .data
        if (isTRUE(na_rm)) {
            input <- rlang::inject(dplyr::filter(
                input, !!rlang::new_quosure(rlang::expr(!is.na(!!column)), baseenv())))
        }
        # R ranks NaN with NA, after every number, and Ibex as a number above the
        # rest. The ranks for ties therefore come from a copy with NaN turned
        # into null (dropped by `na_rm` instead). arrange() does so itself.
        sort_name <- name
        if (isTRUE(with_ties) && !is.null(ibex_column_levels(input, name))) {
            keyed <- ibex_sort_keys(input, name)
            input <- keyed$table
            sort_name <- keyed$keys
        } else if (isTRUE(with_ties) && !isTRUE(na_rm) && identical(input$schema$types[match(name, input$schema$names)], "Float64")) {
            occupied <- ibex_plan_names(input)
            sort_name <- setdiff(sprintf("__ibex_rank_%04d", seq_len(length(occupied) + 1L)), occupied)[[1]]
            input <- ibex_add_private_field(
                input, sort_name, ibex_call("null_if_nan", list(list(kind = "column", name = name))),
                "Float64")
        }
        key <- rlang::sym(name)
        args <- list()
        if (!n_missing) args$n <- n
        rank_name <- NULL
        if (isTRUE(with_ties)) {
            rank_name <- setdiff(sprintf("__ibex_rank_%04d", seq_along(ibex_plan_names(input)) + 1L),
                                 ibex_plan_names(input))[[1]]
            rank <- ibex_call("rank", list(list(kind = "column", name = sort_name), method = "min",
                                           ascending = if (descending) "false" else "true", na_option = "bottom"))
            input <- ibex_add_private_field(input, rank_name, rank, "Int64", by = input$groups)
            first <- if (n_missing) "1" else format(as.integer(n))
            schema <- input$schema
            schema$rows <- NA_real_
            input <- ibex_append_step(input, list(kind = "filter", predicates = list(ibex_fragment(
                "(", list(kind = "column", name = rank_name), " <= ", first, ")"))), schema = schema)
            # What is left are the rows to keep, which arrive below in the order of the groups.
            args$n <- .Machine$integer.max
        }
        ranked <- rlang::new_quosure(
            if (descending) rlang::call2("desc", key, .ns = "dplyr") else key, env)
        sorted <- rlang::inject(dplyr::arrange(input, !!ranked))
        sliced <- rlang::inject(dplyr::slice_head(sorted, !!!args))
        if (is.null(rank_name) && !computed) return(sliced)
        rlang::inject(dplyr::select(sliced, !!!rlang::syms(original)))
    }
    ibex_with_r_steps(.data, verb, function() run(FALSE), function(condition) run(TRUE), replay)
}

slice_min.ibex_tbl <- function(.data, order_by, ..., n, prop, by = NULL,
                               with_ties = TRUE, na_rm = FALSE) {
    ibex_slice_ranked(.data, rlang::enquo(order_by), list(...), n, prop, rlang::enquo(by),
                      with_ties, na_rm, "slice_min")
}

slice_max.ibex_tbl <- function(.data, order_by, ..., n, prop, by = NULL,
                               with_ties = TRUE, na_rm = FALSE) {
    ibex_slice_ranked(.data, rlang::enquo(order_by), list(...), n, prop, rlang::enquo(by),
                      with_ties, na_rm, "slice_max")
}

# The columns `distinct()` compares, in output order, and the table that has
# them. Its arguments are expressions, not selections: only a bare name or a
# `.data` pronoun names an existing column, and `-g` is computed.
ibex_distinct_names <- function(x, dots, compute = ibex_mutate_fields) {
    if (!length(dots)) return(list(table = x, names = x$schema$names))
    dots <- rlang::as_quosures(do.call(c, lapply(seq_along(dots), function(i) {
        ibex_expand_dot(dots[i], x)
    })), env = baseenv())
    named <- rlang::quos_auto_name(dots)
    state <- ibex_state(x)
    keys <- vapply(seq_along(dots), function(i) {
        name <- names(named)[[i]]
        quo <- dots[[i]]
        expr <- rlang::quo_get_expr(quo)
        if (is.symbol(expr)) {
            key <- as.character(expr)
        } else if (rlang::is_call(expr, c("$", "[["))) {
            code <- ibex_translate_expr(expr, rlang::quo_get_env(quo), x, "mutate", state)$code
            key <- if (is.list(code) && identical(code$kind, "column")) code$name
        } else {
            key <- NULL
        }
        if (identical(key, name)) key else NA_character_
    }, character(1))
    if (anyNA(keys)) {
        # dplyr computes them from all rows, whatever the groups.
        groups <- x$groups
        x$groups <- character()
        x <- compute(x, dots)$table
        x$groups <- groups
        keys <- names(named)
    }
    if (!all(keys %in% x$schema$names)) {
        # A mistake in the call: raise dplyr's error without collecting.
        dplyr::distinct(tibble::as_tibble(ibex_schema_proxy(x)), !!!dots)
    }
    list(table = x, names = c(setdiff(x$groups, keys), unique(keys)))
}

distinct.ibex_tbl <- function(.data, ..., .keep_all = FALSE) {
    dots <- rlang::enquos(...)
    replay <- function(local) dplyr::distinct(local, !!!dots, .keep_all = .keep_all)
    run <- function(compute) {
        prepared <- ibex_distinct_names(.data, dots, compute)
        selected <- prepared$names
        .data <- prepared$table
        if (isTRUE(.keep_all)) {
            if (length(selected) != length(.data$schema$names)) {
                # The first row of each key, in the order of the input.
                out <- .data
                out$groups <- character()
                out <- ibex_compose(out, function(x) {
                    dplyr::slice_head(x, n = 1L, by = tidyselect::all_of(selected))
                })
                out$groups <- .data$groups
                return(out)
            }
            selected <- .data$schema$names
        }
        pos <- match(selected, .data$schema$names)
        schema <- lapply(.data$schema[ibex_schema_columns], function(v) v[pos])
        schema$rows <- NA_real_
        groups <- intersect(.data$groups, selected)
        out <- ibex_append_step(.data, list(kind = "distinct", names = selected), schema, groups, NULL)
        if (!is.null(out$time_index) && !out$time_index %in% selected) out$time_index <- NULL
        out
    }
    ibex_with_r_steps(.data, "distinct", function() run(ibex_mutate_fields), function(condition) run(ibex_compute_in_r), replay)
}

ibex_tally_quosure <- function(wt) {
    if (rlang::quo_is_null(wt)) {
        return(rlang::new_quosure(rlang::expr(dplyr::n()), baseenv()))
    }
    rlang::new_quosure(rlang::expr(base::sum(!!rlang::quo_get_expr(wt), na.rm = TRUE)),
                       rlang::quo_get_env(wt))
}

tally.ibex_tbl <- function(x, wt = NULL, sort = FALSE, name = NULL) {
    wt <- rlang::enquo(wt)
    output <- name
    if (is.null(output)) {
        # Of the columns only the groups stay, so only those can be in the way.
        output <- "n"
        while (output %in% x$groups) output <- paste0(output, "n")
        if (output != "n") {
            rlang::inform(c(sprintf("Storing counts in `%s`, as `n` already present in input", output),
                            i = 'Use `name = "new_name"` to pick a new name.'))
        }
    } else if (!rlang::is_string(output) || !nzchar(output)) {
        rlang::abort("`name` must be a non-empty string.")
    } else if (output %in% x$groups) {
        return(ibex_with_fallback(x, "tally", function() {
            ibex_unsupported("Native tally() cannot overwrite a grouping column.")
        }, function(local) dplyr::tally(local, wt = !!wt, sort = sort, name = output)))
    }
    dots <- stats::setNames(list(ibex_tally_quosure(wt)), output)
    # tally() follows summarise()'s default grouping contract: each tally
    # consumes the last grouping key while retaining any preceding keys.
    result <- rlang::inject(summarise(x, !!!dots, .groups = "drop_last"))
    if (inherits(result, "ibex_tbl") && isTRUE(sort)) {
        order_quo <- rlang::new_quosure(rlang::expr(dplyr::desc(!!as.name(output))), rlang::caller_env())
        result <- rlang::inject(arrange(result, !!order_quo))
    } else if (!inherits(result, "ibex_tbl") && isTRUE(sort)) {
        result <- dplyr::arrange(result, dplyr::desc(.data[[output]]))
    }
    result
}

count.ibex_tbl <- function(x, ..., wt = NULL, sort = FALSE, name = NULL, .drop = TRUE) {
    dots <- rlang::enquos(...)
    original_groups <- x$groups
    grouped <- rlang::inject(group_by(x, !!!dots, .add = TRUE, .drop = .drop))
    result <- tally(grouped, wt = {{ wt }}, sort = sort, name = name)
    if (inherits(result, "ibex_tbl")) {
        result$groups <- original_groups
        return(result)
    }
    dplyr::group_by(result, !!!rlang::syms(original_groups))
}

add_count.ibex_tbl <- function(x, ..., wt = NULL, sort = FALSE, name = NULL,
                               .drop) {
    ibex_assert_live(x)
    dots <- rlang::enquos(...)
    weights <- rlang::enquo(wt)
    if (!missing(.drop)) {
        # Let the installed dplyr version handle the retired argument.
        invisible(dplyr::add_count(tibble::tibble(), .drop = .drop))
    }
    groups <- x$groups
    replay <- function(local) {
        dplyr::add_count(local, !!!dots, wt = !!weights, sort = sort, name = name)
    }
    run <- function(compute) {
        grouped <- ibex_group_by_impl(x, dots, add = TRUE, compute = compute)
        column <- name
        if (is.null(column)) {
            column <- "n"
            while (column %in% names(grouped)) column <- paste0(column, "n")
            if (column != "n") {
                rlang::inform(c(sprintf("Storing counts in `%s`, as `n` already present in input", column),
                                i = 'Use `name = "new_name"` to pick a new name.'))
            }
        } else if (!rlang::is_string(column) || !nzchar(column)) {
            rlang::abort("`name` must be a non-empty string.")
        }
        fields <- stats::setNames(list(ibex_tally_quosure(weights)), column)
        result <- rlang::inject(mutate(grouped, !!!fields))
        if (sort) result <- dplyr::arrange(result, dplyr::desc(!!rlang::sym(column)))
        if (inherits(result, "ibex_tbl")) {
            result$groups <- groups
            return(result)
        }
        dplyr::group_by(result, !!!rlang::syms(groups))
    }
    ibex_with_r_steps(x, "add_count", function() run(ibex_mutate_fields), function(condition) run(ibex_compute_in_r), replay)
}

# dplyr checks for repeated matches only when user code calls the join: from
# the global environment, or from the tests of the package under test. Its
# rule reads the calling environment, so follow it with the same one.
ibex_join_is_direct <- function(user_env) {
    top <- topenv(user_env)
    if (identical(top, globalenv())) return(TRUE)
    tested <- Sys.getenv("TESTTHAT_PKG")
    nzchar(tested) && isNamespace(top) && identical(getNamespaceName(top)[[1L]], tested)
}

# Replay from a child of the caller's environment. Called from this package's
# own frames, dplyr would take the join for package code and stay silent.
ibex_replay_join <- function(verb, user_env, local, y, ..., relationship) {
    right <- if (inherits(y, "ibex_tbl")) collect(y) else y
    args <- rlang::list2(local, right, ...)
    # dplyr 1.1.0 predates relationship and rejects it even when NULL.
    if (!is.null(relationship)) args <- c(args, list(relationship = relationship))
    values <- stats::setNames(args, sprintf(".ibex_join_arg_%d", seq_along(args)))
    symbols <- stats::setNames(rlang::syms(names(values)), names(args))
    rlang::eval_bare(rlang::call2(verb, !!!symbols, .ns = "dplyr"),
                     rlang::new_environment(values, parent = user_env))
}

# Ibex suffixes both sides of a collision and leaves everything else alone,
# which is dplyr's rule too. `suffix` is NULL when the caller has not reached
# the point of supplying one; then no name changes.
ibex_join_output_names <- function(x, y, keys, suffix) {
    right <- setdiff(y$schema$names, keys)
    left <- x$schema$names
    overlap <- intersect(setdiff(left, keys), right)
    if (!length(overlap) || length(suffix) != 2L) {
        return(list(left = left, right = right))
    }
    list(
        left = ifelse(left %in% overlap, paste0(left, suffix[[1]]), left),
        right = ifelse(right %in% overlap, paste0(right, suffix[[2]]), right)
    )
}

# dplyr's verb names and Ibex's operators agree on all but one; dplyr's `full`
# is Ibex's `outer`. A lookup rather than a chain of `if`s so an unmapped kind
# stops here instead of quietly rendering an inner join.
ibex_join_operator <- function(kind) {
    c(inner = " join ", left = " left join ",
      right = " right join ", full = " outer join ",
      semi = " semi join ", anti = " anti join ",
      cross = " cross join ",
      asof = " asof join ", forward_asof = " forward asof join ")[[kind]]
}

# Filtering joins preserve left grouping because their output columns match
# the left input. Mutating joins with explicit many-to-many semantics restore
# dplyr's order and grouping using private row positions.
ibex_join_is_filtering <- function(kind) kind %in% c("semi", "anti")

# Keys that compare as dplyr has them.
#
# An integer key and a decimal one compare as decimals, and so does the key that
# the join gives back.
#
# With `na_matches = "na"`, which is `nulls equal` in Ibex, dplyr also matches
# NaN with NaN, though not with NA. To Ibex a NaN is a value that equals nothing.
# So where both sides may hold one, the join is on the key with null for NaN and,
# as another key, on whether it was NaN. `restore` names that flag by key.
#
# A mutating join returns its keys, so they change in place. A filtering join
# returns the rows of `x` as they are, so there `x` gets keys of its own.
ibex_join_comparable_keys <- function(x, y, left_keys, right_keys, na_matches, filtering, host) {
    out <- list(x = x, y = y, left = left_keys, right = right_keys, restore = character(), drop = character())
    type <- function(tbl, key) tbl$schema$types[[match(key, tbl$schema$names)]]
    decimal <- "Float64"
    fields <- list(x = list(), y = list())
    occupied <- c(ibex_plan_names(x), ibex_plan_names(y))
    new_name <- function() {
        name <- setdiff(sprintf("__ibex_join_key_%04d", seq_len(length(occupied) + 1L)), occupied)[[1L]]
        occupied <<- c(occupied, name)
        name
    }
    for (k in seq_along(left_keys)) {
        types <- c(type(x, left_keys[[k]]), type(y, right_keys[[k]]))
        if (!decimal %in% types || !all(types %in% c(decimal, "Int64"))) next
        flagged <- na_matches == "na" && all(types == decimal) &&
            !ibex_join_without_nan(y, right_keys[[k]], host) && !ibex_join_without_nan(x, left_keys[[k]])
        if (!flagged && all(types == decimal)) next
        flag <- if (flagged) new_name()
        for (side in c("x", "y")) {
            key <- if (side == "x") left_keys[[k]] else right_keys[[k]]
            column <- list(kind = "column", name = key)
            code <- if (flagged) ibex_call("null_if_nan", list(column)) else ibex_call("Float64", list(column))
            changes <- flagged || types[[if (side == "x") 1L else 2L]] != decimal
            if (changes) {
                target <- if (side == "x" && filtering) new_name() else key
                # The flag first: the key it reads may change after it.
                if (flagged) {
                    fields[[side]] <- c(fields[[side]], list(list(
                        name = flag, code = ibex_call("is_nan", list(column)), type = "Bool")))
                }
                fields[[side]] <- c(fields[[side]], list(list(name = target, code = code, type = decimal)))
                if (target != key) {
                    out$left[[k]] <- target
                    out$drop <- c(out$drop, target)
                }
            }
        }
        if (flagged) {
            out$left <- c(out$left, flag)
            out$right <- c(out$right, flag)
            out$drop <- c(out$drop, flag)
            if (!filtering) out$restore[[left_keys[[k]]]] <- flag
        }
    }
    for (side in c("x", "y")) {
        for (field in fields[[side]]) out[[side]] <- ibex_set_private_field(out[[side]], field$name, field$code, field$type)
    }
    out
}

# `x` with the column `name` replaced or, if it is new, added.
ibex_set_private_field <- function(x, name, code, type) {
    at <- match(name, x$schema$names)
    if (is.na(at)) return(ibex_add_private_field(x, name, code, type))
    schema <- x$schema
    schema$types[[at]] <- type
    ibex_append_step(x, list(kind = "update", fields = list(list(name = name, code = code))), schema = schema,
                     ordering = if (!name %in% x$ordering$name) x$ordering)
}

# The result of a join on the keys above, as dplyr returns it.
ibex_join_restore_keys <- function(x, keys) {
    for (key in names(keys$restore)) {
        code <- ibex_fragment("(case { ", ibex_quote_identifier(keys$restore[[key]]), " => (0.0 / 0.0), else => ",
                              ibex_quote_identifier(key), " })")
        x <- ibex_set_private_field(x, key, code, "Float64")
    }
    if (length(keys$drop)) ibex_without_column(x, keys$drop) else x
}

# Every kind emits the left input's columns first and folds a same-named key
# into one column, so the output names do not depend on the kind. Which of
# them can hold a null does, and that answer comes back from Ibex itself --
# see `ibex_infer_plan_schema()`.
#
# `keys` here is the folded set only. A mapped pair (`on { a = b }`) folds
# nothing and keeps both columns, so `b` is an ordinary right column as far as
# these names are concerned; dropping it to match dplyr is a later step.
ibex_join_schema <- function(x, y, keys, suffix) {
    right <- setdiff(y$schema$names, keys)
    names <- ibex_join_output_names(x, y, keys, suffix)
    right_schema <- lapply(y$schema[ibex_schema_columns], function(v) v[match(right, y$schema$names)])
    right_schema$names <- names$right
    schema <- lapply(x$schema[ibex_schema_columns], identity)
    schema$names <- names$left
    # As in dplyr, the key has the levels of both sides.
    for (key in intersect(keys, x$schema$names)) {
        levels <- list(ibex_column_levels(x, key), ibex_column_levels(y, key))
        if (any(vapply(levels, is.null, logical(1))) || identical(levels[[1L]], levels[[2L]])) next
        if (any(vapply(levels, ibex_is_ordered, logical(1)))) {
            ibex_unsupported("Ordered factors join only where they have the same levels.")
        }
        schema$levels[[match(key, x$schema$names)]] <- unique(unlist(levels))
    }
    for (field in names(right_schema)) schema[[field]] <- c(schema[[field]], right_schema[[field]])
    schema$rows <- NA_real_
    schema
}

ibex_add_private_field <- function(x, name, code, type, by = character(),
                                   scalars = x$captured_scalars,
                                   zone = ibex_unknown_zone(type)) {
    schema <- x$schema
    schema$names <- c(schema$names, name)
    schema$types <- c(schema$types, type)
    schema$categorical <- c(schema$categorical, FALSE)
    schema$timezone <- c(schema$timezone, zone)
    schema$levels <- c(schema$levels, list(NULL))
    ibex_append_step(x, list(kind = "update", groups = by,
                             fields = list(list(name = name, code = code))),
                     schema = schema, scalars = scalars)
}

ibex_join_add_int <- function(x, name, code = ibex_call("cumsum", list("1")),
                              by = character()) {
    ibex_add_private_field(x, name, code, "Int64", by = by)
}

# A right tuple may match at most one row when the plan deduplicates a subset
# of its keys. Walk back through steps that preserve those key values.
ibex_join_unique_right <- function(x, keys, host, null_match) {
    if (!is.na(x$schema$rows) && x$schema$rows <= 1) return(TRUE)
    for (step in rev(x$steps)) {
        if (step$kind == "distinct") return(all(step$names %in% keys))
        if (step$kind == "aggregate") {
            outputs <- vapply(step$fields, `[[`, character(1), "name")
            return(!anyDuplicated(outputs) && all(step$groups %in% keys))
        }
        if (step$kind == "rename") {
            new <- vapply(step$mappings, `[[`, character(1), "new")
            old <- vapply(step$mappings, `[[`, character(1), "old")
            matched <- match(keys, new, nomatch = 0L)
            keys[matched > 0L] <- old[matched]
        } else if (step$kind == "project") {
            fields <- vapply(step$fields, `[[`, character(1), "name")
            if (!all(vapply(keys, function(key) {
                identical(step$fields[[match(key, fields)]]$code, ibex_quote_identifier(key))
            }, logical(1)))) return(FALSE)
        } else if (step$kind == "update") {
            if (any(keys %in% vapply(step$fields, `[[`, character(1), "name"))) return(FALSE)
        } else if (!step$kind %in% c("order", "filter", "slice", "timeframe")) {
            return(FALSE)
        }
    }

    # Inspect only a data frame supplied to this join. Its values are the ones
    # just bound into the session, even for an R object mutable by reference.
    if (is.null(host)) return(ibex_source_keys_unique(x, keys, null_match))
    columns <- unclass(host)[keys]
    primitive <- vapply(columns, function(column) {
        is.atomic(column) && !is.object(column) && is.null(dim(column)) &&
            typeof(column) %in% c("character", "integer", "double", "logical")
    }, logical(1))
    if (!all(primitive)) return(ibex_source_keys_unique(x, keys, null_match))
    data <- as.data.frame(columns, optional = TRUE)
    if (null_match == "never") data <- data[stats::complete.cases(data), , drop = FALSE]
    dplyr::n_distinct(data) == nrow(data)
}

# The column of the source that `key` still is, through steps that at most drop
# rows, or NULL. Walks back like the function above.
ibex_source_column <- function(x, key) {
    for (step in rev(x$steps)) {
        fields <- vapply(step$fields, `[[`, character(1), "name")
        if (step$kind == "rename") {
            at <- match(key, vapply(step$mappings, `[[`, character(1), "new"))
            if (!is.na(at)) key <- step$mappings[[at]]$old
        } else if (step$kind == "project") {
            if (!identical(step$fields[[match(key, fields)]]$code, ibex_quote_identifier(key))) return(NULL)
        } else if (step$kind == "update") {
            if (key %in% fields) return(NULL)
        } else if (step$kind == "aggregate") {
            if (!key %in% step$groups) return(NULL)
        } else if (!step$kind %in% c("order", "filter", "slice", "timeframe", "distinct")) {
            return(NULL)
        }
    }
    if (key %in% x$source_names) key
}

# Whether the column `key` holds no NaN, as far as that is cheap to tell.
ibex_join_without_nan <- function(x, key, host = NULL) {
    key <- ibex_source_column(x, key)
    if (is.null(key)) return(FALSE)
    if (!is.null(host)) return(!any(is.nan(host[[key]])))
    cache <- x$unique_cache
    # To look into a file would read it before the plan runs.
    if (is.null(cache) || isTRUE(cache[["file"]])) return(FALSE)
    id <- paste("NaN", key, sep = "\r")
    if (is.null(cache[[id]])) {
        cache[[id]] <- tryCatch({
            count <- session_eval(x$session, paste0(x$source, "[filter is_nan(", ibex_quote_identifier(key),
                                                    ")][select { n = count() }];"))
            as.numeric(count$n[[1L]]) == 0
        }, error = function(e) FALSE)
    }
    cache[[id]]
}

# Whether the keys, named as the bound source names them, hold no repeated
# tuple in the source binding itself. Asked of Ibex once per binding and key
# set: a table bound from R is a snapshot, so the answer cannot go stale, and
# the join that needs it is otherwise forced to rebuild dplyr's match order with
# a second row number and a two-key sort of the whole result.
#
# Under `null_match = "never"` a tuple with a null never matches, so only the
# complete tuples have to be distinct.
ibex_source_keys_unique <- function(x, keys, null_match) {
    cache <- x$unique_cache
    if (is.null(cache) || !length(keys) || !all(keys %in% x$source_names)) return(FALSE)
    id <- paste(c(null_match, keys), collapse = "\r")
    known <- cache[[id]]
    if (!is.null(known)) return(known)
    quoted <- vapply(keys, ibex_quote_identifier, character(1))
    base <- x$source
    if (identical(null_match, "never")) {
        base <- paste0(base, "[filter ", paste0("!is_null(", quoted, ")", collapse = " && "), "]")
    }
    count <- function(code) {
        as.numeric(session_eval(x$session, paste0(code, "[select { n = count() }];"))$n[[1L]])
    }
    answer <- tryCatch(
        count(base) == count(paste0(base, "[distinct { ", paste(quoted, collapse = ", "), " }]")),
        error = function(e) FALSE
    )
    cache[[id]] <- answer
    answer
}

# `warns` asks for dplyr's warning about repeated matches, `promises` are those of
# a validated join, and `present` are the positions a wider join left missing.
ibex_join_diagnostic <- function(positions, both, ordered = TRUE, warns = TRUE, promises = character(),
                                 relationship = NULL, present = character()) {
    ibex_dplyr_state$join_id <- ibex_dplyr_state$join_id + 1
    list(id = as.character(ibex_dplyr_state$join_id), positions = positions, both = both,
         ordered = ordered, warns = warns, promises = promises, relationship = relationship %||% "",
         present = present)
}

# The promises that `relationship` and `unmatched` make about a join.
ibex_join_validation <- function(kind, relationship, unmatched) {
    if (!is.null(relationship) &&
        !(rlang::is_string(relationship) &&
          relationship %in% c("one-to-one", "one-to-many", "many-to-one", "many-to-many"))) {
        ibex_unsupported("Unsupported `relationship`.")
    }
    sides <- switch(kind, inner = c("x", "y"), left = "y", right = "x", character())
    if (!identical(unmatched, "drop") &&
        (!is.character(unmatched) || !all(unmatched %in% c("drop", "error")) ||
         !length(unmatched) %in% unique(c(1L, length(sides))) || !length(sides))) {
        ibex_unsupported("Unsupported `unmatched`.")
    }
    must_match <- sides[rep_len(unmatched, length(sides)) == "error"]
    c(if (isTRUE(relationship %in% c("one-to-one", "many-to-one"))) "x_once",
      if (isTRUE(relationship %in% c("one-to-one", "one-to-many"))) "y_once",
      if (length(must_match)) paste0(must_match, "_matched"))
}

ibex_predicate_join_term <- function(left, right, op, type, match_nulls, mixed = FALSE) {
    l <- ibex_call("left", list(ibex_quote_identifier(left)))
    r <- ibex_call("right", list(ibex_quote_identifier(right)))
    compare <- ibex_fragment("(", l, " ", op, " ", r, ")")
    equal_missing <- match_nulls && op %in% c("==", "<=", ">=")
    if (type == "Float64") {
        if (mixed) {
            l <- ibex_call("Float64", list(l))
            r <- ibex_call("Float64", list(r))
            compare <- ibex_fragment("(", l, " ", op, " ", r, ")")
        }
        l_nan <- ibex_call("is_nan", list(l))
        r_nan <- ibex_call("is_nan", list(r))
        compare <- ibex_fragment("((!", l_nan, " && !", r_nan, ") && ", compare, ")")
        if (equal_missing) {
            compare <- ibex_fragment("(", compare, " || (", l_nan, " && ", r_nan, "))")
        }
    }
    if (equal_missing) {
        compare <- ibex_fragment("(", compare, " || (", ibex_call("is_null", list(l)),
                                 " && ", ibex_call("is_null", list(r)), "))")
    }
    compare
}

# One suffix pass covers ordinary collisions. Reject names needing further
# repair at the verb boundary so local dplyr can allocate those names.
ibex_predicate_join_names <- function(left, right, by, suffix) {
    equi <- by$condition == "=="
    left_eq <- by$x[equi]
    right_eq <- by$y[equi]
    left_collision <- !left %in% left_eq & left %in% setdiff(right, right_eq)
    right_collision <- right %in% left & !right %in% right_eq
    mapped <- left_eq != right_eq
    if (any(left_eq[mapped] %in% right) || any(right_eq[mapped] %in% left)) {
        ibex_unsupported("Native predicate joins require mapped equality keys to have distinct input names.")
    }
    left_out <- left
    right_out <- right
    left_out[left_collision] <- paste0(left[left_collision], suffix[[1L]])
    right_out[right_collision] <- paste0(right[right_collision], suffix[[2L]])
    keep_right <- !right %in% right_eq
    renamed <- c(left_out[left_collision], right_out[right_collision])
    if (any(renamed %in% c(left, right)) ||
        anyDuplicated(c(left_out, right_out[keep_right]))) {
        ibex_unsupported("Native predicate joins cannot resolve collisions between suffixed columns.")
    }
    list(left = left_out, right = right_out[keep_right], keep_right = keep_right)
}

# Use private time columns for promotion, since as_timeframe converts Int64
# indices to timestamps. Its sort is stable, so tied rows stay in order. The
# join leaves out the sort of its right side where each key's rows ascend.
ibex_join_promote_time <- function(x, source, index) {
    schema <- x$schema
    from <- match(source, schema$names)
    schema$names <- c(schema$names, index)
    schema$types <- c(schema$types, schema$types[[from]])
    schema$categorical <- c(schema$categorical, FALSE)
    schema$timezone <- c(schema$timezone, schema$timezone[[from]])
    schema$levels <- c(schema$levels, list(NULL))
    x <- ibex_append_step(x, list(kind = "update", fields = list(
        list(name = index, code = ibex_quote_identifier(source))
    )), schema = schema)
    at <- match(index, schema$names)
    if (schema$types[[at]] == "Int64") schema$types[[at]] <- "Timestamp"
    ibex_append_step(x, list(kind = "timeframe", index = index), schema = schema)
}

ibex_native_predicate_join <- function(x, y, kind, by, suffix, na_matches, scalars,
                                       keep, all_matches, reports_repeats, promises = character(),
                                       relationship = NULL) {
    if (!kind %in% c("inner", "left") || !is.null(keep) || !all_matches) {
        ibex_unsupported("Native inequality and rolling joins support inner and left joins with default keep and all matches.")
    }
    if (!is.character(suffix) || length(suffix) != 2L || anyNA(suffix)) {
        ibex_unsupported("Native joins require two character suffixes.")
    }
    if (any(c("x_matched", "y_matched") %in% promises)) {
        ibex_unsupported("Native inequality and rolling joins do not support `unmatched`.")
    }
    left_names <- x$schema$names
    right_names <- y$schema$names
    left_pos <- match(by$x, left_names)
    right_pos <- match(by$y, right_names)
    equi <- by$condition == "=="
    rolling <- which(by$filter != "none")
    valid_filter <- ifelse(by$condition %in% c(">", ">="), "max", "min")
    if (anyNA(left_pos) || anyNA(right_pos) ||
        !all(by$condition %in% c("==", "<", "<=", ">", ">=")) ||
        length(rolling) > 1L ||
        (length(rolling) && (sum(!equi) != 1L || !all(by$filter[rolling] == valid_filter[rolling]))) ||
        any(by$x[equi] %in% by$x[!equi]) || any(by$y[equi] %in% by$y[!equi]) ||
        anyDuplicated(by$x[equi]) || anyDuplicated(by$y[equi])) {
        ibex_unsupported("Native predicate joins require comparisons between existing columns and at most one closest() comparison alongside equality keys.")
    }
    types <- unname(x$schema$types[left_pos])
    right_types <- unname(y$schema$types[right_pos])
    # An integer compares with a decimal as one.
    mixed <- !equi & types != right_types & types %in% c("Int64", "Float64") & right_types %in% c("Int64", "Float64")
    types[mixed] <- "Float64"
    right_types[mixed] <- "Float64"
    if (!identical(types, right_types) ||
        !all(types[!equi] %in% c("Int64", "Float64", "Date", "Timestamp")) ||
        !all(types[equi] %in% c("Int64", "Float64", "Bool", "String", "Categorical", "Date", "Timestamp"))) {
        ibex_unsupported("Native predicate joins require matching key types and numeric or temporal inequality keys.")
    }

    output <- ibex_predicate_join_names(left_names, right_names, by, suffix)
    groups <- intersect(x$groups, c(output$left, output$right))
    # TimeFrame indices cannot be missing. IEEE as-of grouping also cannot
    # pair NaN equality keys, so retain the predicate path for that case.
    indexed <- length(rolling) && sum(equi) <= 64L &&
        types[rolling] %in% c("Int64", "Date", "Timestamp") &&
        isFALSE(x$schema$nullable[left_pos[rolling]]) && isFALSE(y$schema$nullable[right_pos[rolling]]) &&
        !(na_matches == "na" && "Float64" %in% types[equi])
    occupied <- unique(c(ibex_plan_names(x), ibex_plan_names(y), output$left, output$right))
    candidates <- sprintf("__ibex_join_col_%04d", seq_len(length(occupied) + length(right_names) + 5L))
    reserved <- head(setdiff(candidates, occupied), length(right_names) + 5L)
    positions <- reserved[1:2]
    rank <- reserved[[3L]]
    time <- reserved[4:5]
    aliases <- reserved[-(1:5)]
    y_schema <- y$schema
    y_schema$names <- aliases
    y <- ibex_append_step(y, list(kind = "rename", mappings = Map(
        function(new, old) list(new = new, old = old), aliases, right_names
    )), schema = y_schema, groups = character(), ordering = NULL)
    x <- ibex_join_add_int(x, positions[[1L]])
    y <- ibex_join_add_int(y, positions[[2L]])
    if (indexed) {
        x <- ibex_join_promote_time(x, by$x[[rolling]], time[[1L]])
        y <- ibex_join_promote_time(y, aliases[right_pos[rolling]], time[[2L]])
        step <- list(kind = "join", join_kind = if (by$filter[rolling] == "max") "asof" else "forward_asof",
                     right = y, keys = c(time[[1L]], by$x[equi]),
                     right_keys = c(time[[2L]], aliases[right_pos[equi]]),
                     null_match = if (na_matches == "na") "equal" else "never",
                     strict_asof = by$condition[rolling] %in% c("<", ">"), all_ties = TRUE)
    } else {
        terms <- Map(function(l, r, op, type, mixed) {
            ibex_predicate_join_term(l, r, op, type, identical(na_matches, "na"), mixed)
        }, by$x, aliases[right_pos], by$condition, types, mixed)
        step <- list(kind = "join", join_kind = kind, right = y, keys = character(),
                     predicate = list(kind = "fragment", parts = terms, sep = " && "))
    }
    joined <- ibex_append_step(x, step, schema = ibex_join_schema(x, y, character(), NULL),
                                groups = character(), ordering = NULL, scalars = scalars)
    diagnostic <- NULL
    if (length(rolling)) {
        if (indexed && kind == "inner") {
            # The core's directional join pads left-only rows. The private
            # right position distinguishes padding from a matched null payload.
            test <- ibex_fragment("!is_null(", ibex_quote_identifier(positions[[2L]]), ")")
            joined <- ibex_append_step(joined, list(kind = "filter", predicates = list(test)))
        }
        if (!indexed) {
            # Ties take the same rank. A null rank retains the padded row or a
            # matched missing key.
            key <- ibex_quote_identifier(aliases[right_pos[rolling]])
            direction <- if (by$filter[rolling] == "max") " desc" else ""
            code <- ibex_fragment("rank(", key, direction, ", method = min)")
            joined <- ibex_join_add_int(joined, rank, code, by = positions[[1L]])
            test <- ibex_fragment("(is_null(", ibex_quote_identifier(rank), ") || ",
                                  ibex_quote_identifier(rank), " == 1)")
            joined <- ibex_append_step(joined, list(kind = "filter", predicates = list(test)))
        }
        if (reports_repeats && utils::packageVersion("dplyr") < "1.1.1") {
            diagnostic <- ibex_join_diagnostic(positions, both = FALSE)
        }
    }
    if (length(promises)) {
        diagnostic <- ibex_join_diagnostic(positions, both = FALSE, warns = FALSE, promises = promises,
                                           relationship = relationship)
    }
    joined <- ibex_append_step(joined, list(kind = "order", names = positions,
                                           descending = c(FALSE, FALSE), join_diagnostic = diagnostic))
    joined$time_index <- NULL
    inputs <- c(left_names, aliases[output$keep_right])
    names <- c(output$left, output$right)
    fields <- Map(function(name, input) list(name = name, code = ibex_quote_identifier(input)),
                  names, inputs)
    pos <- match(inputs, joined$schema$names)
    schema <- lapply(joined$schema[setdiff(ibex_schema_columns, "names")], function(v) v[pos])
    schema$names <- names
    schema$rows <- NA_real_
    ibex_append_step(joined, list(kind = "project", fields = fields), schema = schema, groups = groups)
}

# The key columns of each side that `by` names, for tables of these columns.
ibex_join_key_pairs <- function(x_names, y_names, by) {
    if (is.null(by)) by <- intersect(x_names, y_names)
    if (inherits(by, "dplyr_join_by")) {
        if (!length(by$condition) || !all(by$condition == "==" & by$filter == "none")) {
            ibex_unsupported("Native join_by() requires equality conditions and a supported join shape.")
        }
        by <- stats::setNames(by$y, by$x)
    }
    if (!is.character(by) || !length(by)) {
        ibex_unsupported("Native joins currently require character `by` keys.")
    }
    # dplyr writes a mapped pair as `c(left = "right")` and an unmapped one
    # as a bare string, so an entry's name is its left column when it has
    # one. `names()` is NULL when nothing is mapped and "" per unmapped
    # entry otherwise, which is why both forms need handling.
    right_keys <- unname(by)
    left_keys <- if (is.null(names(by))) {
        right_keys
    } else {
        ifelse(nzchar(names(by)), names(by), right_keys)
    }
    if (any(!nzchar(left_keys)) || any(!nzchar(right_keys)) ||
        any(!left_keys %in% x_names) || any(!right_keys %in% y_names)) {
        ibex_unsupported("Native joins require every key column to be present in its own input.")
    }
    if (anyDuplicated(left_keys) || anyDuplicated(right_keys)) {
        ibex_unsupported("Native joins require each key column to be named once per side.")
    }
    list(left = left_keys, right = right_keys)
}

# A join with `keep = TRUE`, which has the keys of both sides. Each side takes a
# copy of its keys along, for the join itself merges them.
ibex_join_keeping <- function(x, y, kind, by, copy, suffix, ...) {
    if (!inherits(y, "ibex_tbl") && !is.data.frame(y)) ibex_unsupported("Native joins require a table on the right.")
    y_names <- if (is.data.frame(y)) names(y) else y$schema$names
    keys <- ibex_join_key_pairs(x$schema$names, y_names, by)
    overlap <- intersect(x$schema$names, y_names)
    if (length(overlap) && (!is.character(suffix) || length(suffix) != 2L || anyNA(suffix) || any(!nzchar(suffix)))) {
        ibex_unsupported("Native joins require two non-empty suffixes.")
    }
    final <- list(x = x$schema$names, y = y_names)
    for (side in 1:2) {
        at <- final[[side]] %in% overlap
        final[[side]][at] <- paste0(final[[side]][at], suffix[[side]])
    }
    if (anyDuplicated(unlist(final))) {
        ibex_unsupported("Native joins cannot resolve collisions between suffixed columns.")
    }
    # Under names of their own, no column of one side is in the way of the other's.
    occupied <- c(ibex_plan_names(x), if (is.data.frame(y)) y_names else ibex_plan_names(y))
    count <- length(unlist(final)) + 2L * length(keys$left)
    private <- setdiff(sprintf("__ibex_keep_%04d", seq_len(length(occupied) + count)), occupied)
    left <- private[seq_along(x$schema$names)]
    right <- private[length(left) + seq_along(y_names)]
    copies <- matrix(private[length(left) + length(right) + seq_len(2L * length(keys$left))], ncol = 2L)
    left_at <- match(keys$left, x$schema$names)
    right_at <- match(keys$right, y_names)
    take_copies <- function(table, names, copies) {
        table$groups <- character()
        fields <- lapply(names, function(name) rlang::new_quosure(rlang::expr(.data[[!!name]]), baseenv()))
        ibex_mutate_fields(table, stats::setNames(fields, copies))$table
    }
    groups <- x$groups
    x <- dplyr::rename(take_copies(x, keys$left, copies[, 1L]), !!!rlang::set_names(x$schema$names, left))
    if (is.data.frame(y)) {
        y <- rlang::set_names(dplyr::ungroup(y), right)
        y[copies[, 2L]] <- unclass(y)[right_at]
    } else {
        y <- dplyr::rename(take_copies(y, keys$right, copies[, 2L]), !!!rlang::set_names(y_names, right))
    }
    joined <- ibex_native_join(x, y, kind, stats::setNames(right[right_at], left[left_at]), copy, suffix, ..., keep = NULL)
    left[left_at] <- copies[, 1L]
    right[right_at] <- copies[, 2L]
    inputs <- c(left, right)
    pos <- match(inputs, joined$schema$names)
    schema <- lapply(joined$schema[ibex_schema_columns], `[`, pos)
    schema$names <- unlist(final, use.names = FALSE)
    schema$rows <- joined$schema$rows
    ibex_append_step(joined, list(kind = "project", fields = Map(function(name, input) {
        list(name = name, code = ibex_quote_identifier(input))
    }, schema$names, inputs)), schema = schema, groups = intersect(groups, schema$names), ordering = NULL)
}

ibex_native_join <- function(x, y, kind, by, copy, suffix, ..., keep,
                             na_matches, multiple, unmatched, relationship, multiple_default = TRUE,
                             user_env = NULL, ordered = FALSE) {
    promises <- ibex_join_validation(kind, relationship, unmatched)
    explicit <- !is.null(relationship) || length(promises) > 0L
    all_matches <- identical(multiple, "all")
    select_match <- kind %in% c("inner", "left") && !is.null(by) &&
        (identical(multiple, "first") || identical(multiple, "last"))
    default_left <- all_matches && identical(kind, "left") &&
        is.null(relationship) && inherits(by, "dplyr_join_by")
    ordered_join <- explicit || default_left || select_match || ordered
    # Every default equality join reports repeated matches. Before 1.1.1 dplyr
    # reported them on the left side alone, and only for an omitted `multiple`.
    modern_warning <- utils::packageVersion("dplyr") >= "1.1.1"
    reports_repeats <- all_matches && is.null(relationship) &&
        kind %in% c("inner", "left", "right", "full") &&
        (modern_warning || multiple_default) && ibex_join_is_direct(user_env)
    if (!is.null(relationship)) {
        local_join <- utils::getS3method("left_join", "data.frame", envir = asNamespace("dplyr"))
        if (!"relationship" %in% names(formals(local_join))) {
            ibex_unsupported("The installed dplyr version does not support relationship.")
        }
    }
    if (isTRUE(keep) && kind != "cross" && !(inherits(by, "dplyr_join_by") && any(by$condition != "=="))) {
        return(ibex_join_keeping(x, y, kind, by, copy, suffix, ..., na_matches = na_matches, multiple = multiple,
                                 unmatched = unmatched, relationship = relationship,
                                 multiple_default = multiple_default, user_env = user_env, ordered = ordered))
    }
    dots <- rlang::list2(...)
    if (length(dots) || isTRUE(copy) || !(is.null(keep) || identical(keep, FALSE)) ||
        !(all_matches || select_match) || (select_match && "y_matched" %in% promises)) {
        ibex_unsupported("Native joins require equality keys and supported join options.")
    }
    # With a right side that holds each key tuple once, a left row has at most
    # one match, so the left row number alone fixes dplyr's output order. That
    # holds for any inner or left join that reconstructs the order (an explicit
    # `relationship` included); right and full joins also emit
    # unmatched right rows and still need the right encounter order.
    # Selecting a match reads the right encounter order whatever the keys.
    unique_right_applies <- kind %in% c("inner", "left") && !select_match && (default_left || explicit || ordered)
    host_right <- if ((unique_right_applies || reports_repeats || length(promises)) && inherits(y, "data.frame")) y else NULL
    host_y <- y
    if (!inherits(y, "ibex_tbl")) y <- ibex_tbl(y, session = x$session, fallback = x$fallback_policy)
    if (!identical(x$session, y$session)) ibex_unsupported("Native joins require both inputs to use the same Ibex session.")
    join_scalars <- c(x$captured_scalars, y$captured_scalars)
    join_scalars <- join_scalars[!duplicated(names(join_scalars))]
    if (inherits(by, "dplyr_join_by") && any(by$condition != "==")) {
        return(ibex_native_predicate_join(x, y, kind, by, suffix, na_matches, join_scalars,
                                          keep, all_matches, reports_repeats, promises, relationship))
    }
    # A cross join pairs every row with every row, so it has no keys to derive
    # and `cross_join()` has no `by` argument to derive them from. Every other
    # kind needs at least one key, which is what the block below insists on.
    cross <- identical(kind, "cross")
    left_keys <- character()
    right_keys <- character()
    if (!cross) {
        pairs <- ibex_join_key_pairs(x$schema$names, y$schema$names, by)
        left_keys <- pairs$left
        right_keys <- pairs$right
    }
    # Whether the keys repeat is a question about the tables as they came.
    x_given <- x
    y_given <- y
    x_given_keys <- left_keys
    y_given_keys <- right_keys
    filtering <- ibex_join_is_filtering(kind)
    keys <- if (cross) list() else {
        ibex_join_comparable_keys(x, y, left_keys, right_keys, na_matches, filtering,
                                  if (inherits(host_y, "data.frame")) host_y)
    }
    if (!cross) {
        x <- keys$x
        y <- keys$y
        left_keys <- keys$left
        right_keys <- keys$right
    }
    # A same-name pair folds into one output column; a mapped pair does not,
    # and Ibex keeps both of its columns. dplyr keeps only the left one, so a
    # mapped join needs a projection afterwards -- see below.
    mapped <- left_keys != right_keys
    folded <- left_keys[!mapped]
    if (any(mapped) && !filtering) {
        # Two shapes where Ibex's suffixing and dplyr's differ, rather than
        # just its column count. Ibex sees a mapped key as an ordinary column
        # and so as a collision; dplyr, which drops the right key outright,
        # sees nothing to resolve and leaves both original names alone. The
        # suffix would land on a column the caller never asked about, so these
        # fall back rather than renaming something dplyr does not.
        if (any(right_keys[mapped] %in% x$schema$names) ||
            any(left_keys[mapped] %in% y$schema$names)) {
            ibex_unsupported(paste(
                "A mapped key whose name also exists in the other input would be",
                "suffixed by Ibex but not by dplyr; this join needs local dplyr."
            ))
        }
    }
    overlap <- if (filtering) character() else {
        intersect(setdiff(x$schema$names, folded), setdiff(y$schema$names, folded))
    }
    if (length(overlap) && (length(suffix) != 2L || anyNA(suffix) || any(!nzchar(suffix)))) {
        ibex_unsupported("Native joins require two non-empty suffixes.")
    }
    # Ibex rejects a `nulls` clause on a join with no equality keys, rather
    # than accepting one that could not do anything. Nothing is lost: with no
    # key to compare, there is no null-matching question to answer.
    null_match <- if (cross) NULL else if (na_matches == "na") "equal" else "never"
    # Only emit the clause when something actually collides: Ibex accepts it
    # either way, but a clause with nothing to rename is noise in the plan.
    step_suffix <- if (length(overlap)) suffix else NULL
    groups <- if (filtering) x$groups else {
        # dplyr reconstructs grouping from the original names still present in
        # the result. A suffix can remove a grouping column from that set.
        output <- ibex_join_output_names(x, y, folded, step_suffix)
        intersect(x$groups, c(output$left, setdiff(output$right, right_keys[mapped])))
    }
    positions <- character()
    diagnostic <- NULL
    observed_kind <- NULL
    if (ordered_join) {
        key_types <- x$schema$types[match(left_keys, x$schema$names)]
        right_types <- y$schema$types[match(right_keys, y$schema$names)]
        if (!identical(unname(key_types), unname(right_types)) ||
            !all(key_types %in% c("Int64", "Float64", "Bool", "String", "Categorical", "Date", "Timestamp"))) {
            ibex_unsupported("Ordered native joins require matching primitive key types.")
        }
        if (!is.character(suffix) || length(suffix) != 2L || anyNA(suffix)) {
            ibex_unsupported("Native joins require two character suffixes.")
        }
        if (anyDuplicated(c(output$left, output$right))) {
            ibex_unsupported("Native joins cannot resolve collisions between suffixed columns.")
        }
        occupied <- unique(c(ibex_plan_names(x), ibex_plan_names(y), output$left, output$right))
        candidates <- sprintf("__ibex_join_row_%04d", seq_len(length(occupied) + 2L))
        unique_right <- unique_right_applies && ibex_join_unique_right(y_given, y_given_keys, host_right, null_match)
        # Keys that cannot repeat keep their promise without a look at the pairs.
        if ("x_once" %in% promises &&
            (select_match || unique_right || ibex_join_unique_right(y_given, y_given_keys, host_right, null_match))) {
            promises <- setdiff(promises, "x_once")
        }
        if ("y_once" %in% promises && ibex_join_unique_right(x_given, x_given_keys, NULL, null_match)) {
            promises <- setdiff(promises, "y_once")
        }
        warns <- !unique_right && reports_repeats
        positions <- head(setdiff(candidates, occupied), if (unique_right && !length(promises)) 1L else 2L)
        x <- ibex_join_add_int(x, positions[[1L]])
        if (length(positions) == 2L) y <- ibex_join_add_int(y, positions[[2L]])
        if (select_match) {
            # take uses the right input's declared order. Recording positions
            # after its existing verbs makes that order the right encounter order.
            y <- ibex_append_step(y, list(kind = "order", names = positions[[2L]],
                                          descending = FALSE))
        }
        if (warns || length(promises)) {
            # To see the rows without a match, the join has to keep them.
            keeps <- c(kind %in% c("left", "full"), kind %in% c("right", "full"))
            wider <- keeps | c("x_matched", "y_matched") %in% promises
            if (!identical(keeps, wider)) {
                observed_kind <- if (all(wider)) "full" else if (wider[[1L]]) "left" else "right"
            }
            diagnostic <- ibex_join_diagnostic(
                positions, both = modern_warning, warns = warns, promises = promises, relationship = relationship,
                present = if (!is.null(observed_kind)) positions[c(!keeps[[2L]], !keeps[[1L]])] else character()
            )
        }
    } else if (reports_repeats && !ibex_join_unique_right(y_given, y_given_keys, host_right, null_match) &&
               # Unique keys on either side rule out a many-to-many match. The
               # older one-to-many warning asks about the right side alone.
               !(modern_warning && ibex_join_unique_right(x_given, x_given_keys, NULL, null_match))) {
        # No row order is promised here, so the row numbers serve the check
        # alone and the join keeps its own output order.
        occupied <- unique(c(ibex_plan_names(x), ibex_plan_names(y),
                             if (length(step_suffix)) c(paste0(overlap, step_suffix[[1L]]),
                                                        paste0(overlap, step_suffix[[2L]]))))
        candidates <- sprintf("__ibex_join_row_%04d", seq_len(length(occupied) + 2L))
        positions <- head(setdiff(candidates, occupied), 2L)
        x <- ibex_join_add_int(x, positions[[1L]])
        y <- ibex_join_add_int(y, positions[[2L]])
        diagnostic <- ibex_join_diagnostic(positions, both = modern_warning, ordered = FALSE)
    }
    schema <- if (filtering) {
        # The left columns, unchanged. Only the row count is unknown, and
        # nullability is re-derived from the plan like every other verb's.
        filtered <- x$schema
        filtered$rows <- NA_real_
        filtered
    } else {
        ibex_join_schema(x, y, folded, step_suffix)
    }
    joined <- ibex_append_step(
        x,
        list(kind = "join", join_kind = kind, observed_kind = observed_kind, right = y, keys = left_keys,
             right_keys = right_keys, suffix = step_suffix, null_match = null_match,
             take = if (select_match) multiple else NULL,
             join_diagnostic = if (!ordered_join) diagnostic),
        schema = schema, groups = groups, ordering = NULL, scalars = join_scalars
    )
    # These joins return a DataFrame in the core even for a TimeFrame input.
    joined$time_index <- NULL
    if (ordered_join) {
        # Null left positions sort last, so unmatched right rows follow all
        # left rows and keep their original right encounter order.
        result_order <- if (select_match) positions[[1L]] else positions
        joined <- ibex_append_step(joined, list(kind = "order", names = result_order,
                                               descending = rep(FALSE, length(result_order)),
                                               join_diagnostic = diagnostic))
    }
    if (length(positions) || (any(mapped) && !filtering)) {
        joined <- ibex_join_merge_mapped_keys(joined, left_keys[mapped], right_keys[mapped],
                                              merge = kind %in% c("right", "full"), drop = positions)
    }
    ibex_join_restore_keys(joined, keys)
}

# A join on equal keys inside another verb: in dplyr's order, and quiet about
# keys that repeat.
ibex_join_within <- function(x, y, kind, by, unmatched = "drop") {
    ibex_native_join(x, y, kind, by, copy = FALSE, suffix = c(".x", ".y"), keep = NULL, na_matches = "na",
                     multiple = "all", unmatched = unmatched, relationship = NULL, user_env = baseenv(), ordered = TRUE)
}

# The projection that turns Ibex's two key columns back into dplyr's one.
#
# `merge` is the whole subtlety. Where every output row has a left side --
# inner and left joins -- the left key is the answer and the right one is
# redundant, so dropping it loses nothing. A right or full join also emits
# rows with no left side, and there the left key is null while the right key
# holds the value dplyr reports. So the merged column is `coalesce(left,
# right)`, which is precisely what the core does for itself when a same-name
# key folds; a mapped pair asks the frontend to do it instead.
ibex_join_merge_mapped_keys <- function(x, left_keys, right_keys, merge, drop = character()) {
    keep <- setdiff(x$schema$names, c(right_keys, drop))
    positions <- match(keep, x$schema$names)
    schema <- lapply(x$schema[ibex_schema_columns],
                     function(values) values[positions])
    schema$names <- keep
    schema$rows <- x$schema$rows
    fields <- lapply(keep, function(name) {
        peer <- if (merge) right_keys[match(name, left_keys)] else NA_character_
        code <- if (!is.na(peer)) {
            paste0("coalesce(", ibex_quote_identifier(name), ", ",
                   ibex_quote_identifier(peer), ")")
        } else {
            ibex_quote_identifier(name)
        }
        list(name = name, code = code)
    })
    ibex_append_step(x, list(kind = "project", fields = fields), schema = schema,
                     groups = x$groups, ordering = x$ordering)
}

inner_join.ibex_tbl <- function(x, y, by = NULL, copy = FALSE, suffix = c(".x", ".y"), ...,
                                keep = NULL, na_matches = c("na", "never"), multiple = "all",
                                unmatched = "drop", relationship = NULL) {
    user_env <- rlang::caller_env()
    na_matches <- match.arg(na_matches)
    replay_multiple <- if (!missing(multiple)) list(multiple = multiple)
    ibex_with_fallback(x, "inner_join", function() {
        ibex_native_join(x, y, "inner", by, copy, suffix, ..., keep = keep,
                         na_matches = na_matches, multiple = multiple,
                         unmatched = unmatched, relationship = relationship,
                         multiple_default = is.null(replay_multiple), user_env = user_env)
    }, function(local) {
        rlang::inject(ibex_replay_join("inner_join", user_env, local, y, by = by, copy = copy,
                                     suffix = suffix, ..., keep = keep, na_matches = na_matches,
                                     !!!replay_multiple, unmatched = unmatched,
                                     relationship = relationship))
    })
}

left_join.ibex_tbl <- function(x, y, by = NULL, copy = FALSE, suffix = c(".x", ".y"), ...,
                               keep = NULL, na_matches = c("na", "never"), multiple = "all",
                               unmatched = "drop", relationship = NULL) {
    user_env <- rlang::caller_env()
    na_matches <- match.arg(na_matches)
    # Let local dplyr supply its own default for multiple. Older releases
    # warned on one-to-many matches when the caller omitted this option.
    replay_multiple <- if (!missing(multiple)) list(multiple = multiple)
    ibex_with_fallback(x, "left_join", function() {
        ibex_native_join(x, y, "left", by, copy, suffix, ..., keep = keep,
                         na_matches = na_matches, multiple = multiple,
                         unmatched = unmatched, relationship = relationship,
                         multiple_default = is.null(replay_multiple), user_env = user_env)
    }, function(local) {
        rlang::inject(ibex_replay_join("left_join", user_env, local, y, by = by, copy = copy,
                                     suffix = suffix, ..., keep = keep, na_matches = na_matches,
                                     !!!replay_multiple, unmatched = unmatched,
                                     relationship = relationship))
    })
}

right_join.ibex_tbl <- function(x, y, by = NULL, copy = FALSE, suffix = c(".x", ".y"), ...,
                                keep = NULL, na_matches = c("na", "never"), multiple = "all",
                                unmatched = "drop", relationship = NULL) {
    user_env <- rlang::caller_env()
    na_matches <- match.arg(na_matches)
    replay_multiple <- if (!missing(multiple)) list(multiple = multiple)
    ibex_with_fallback(x, "right_join", function() {
        ibex_native_join(x, y, "right", by, copy, suffix, ..., keep = keep,
                         na_matches = na_matches, multiple = multiple,
                         unmatched = unmatched, relationship = relationship,
                         multiple_default = is.null(replay_multiple), user_env = user_env)
    }, function(local) {
        rlang::inject(ibex_replay_join("right_join", user_env, local, y, by = by, copy = copy,
                                       suffix = suffix, ..., keep = keep, na_matches = na_matches,
                                       !!!replay_multiple, unmatched = unmatched,
                                       relationship = relationship))
    })
}

# `full_join()` takes no `unmatched`, which is dplyr's signature rather than an
# omission: there is no side whose rows it could drop. `ibex_native_join()`
# still gates on the argument, so pass the value that means "nothing dropped".
full_join.ibex_tbl <- function(x, y, by = NULL, copy = FALSE, suffix = c(".x", ".y"), ...,
                               keep = NULL, na_matches = c("na", "never"), multiple = "all",
                               relationship = NULL) {
    user_env <- rlang::caller_env()
    na_matches <- match.arg(na_matches)
    replay_multiple <- if (!missing(multiple)) list(multiple = multiple)
    ibex_with_fallback(x, "full_join", function() {
        ibex_native_join(x, y, "full", by, copy, suffix, ..., keep = keep,
                         na_matches = na_matches, multiple = multiple,
                         unmatched = "drop", relationship = relationship,
                         multiple_default = is.null(replay_multiple), user_env = user_env)
    }, function(local) {
        rlang::inject(ibex_replay_join("full_join", user_env, local, y, by = by, copy = copy,
                                       suffix = suffix, ..., keep = keep, na_matches = na_matches,
                                       !!!replay_multiple, relationship = relationship))
    })
}

# `cross_join()` takes neither `by` nor `na_matches`: with no keys there is
# nothing to match on and so no null-matching question. It keeps `suffix`,
# though, and needs it more than the others do -- a same-named column is a
# plain collision here, since no key folds the two into one.
cross_join.ibex_tbl <- function(x, y, ..., copy = FALSE, suffix = c(".x", ".y")) {
    ibex_with_fallback(x, "cross_join", function() {
        ibex_native_join(x, y, "cross", by = NULL, copy, suffix, ..., keep = NULL,
                         na_matches = "never", multiple = "all",
                         unmatched = "drop", relationship = NULL)
    }, function(local) {
        right <- if (inherits(y, "ibex_tbl")) collect(y) else y
        dplyr::cross_join(local, right, ..., copy = copy, suffix = suffix)
    })
}

# The filtering joins take a smaller argument list than the mutating ones --
# no `suffix`, `keep`, `multiple`, `unmatched` or `relationship`, because a
# join that adds no columns and duplicates no rows has nothing for them to
# say. `ibex_native_join()` still gates on all of them, so pass the values
# that mean "default" rather than widening the signature past dplyr's.
semi_join.ibex_tbl <- function(x, y, by = NULL, copy = FALSE, ...,
                               na_matches = c("na", "never")) {
    na_matches <- match.arg(na_matches)
    ibex_with_fallback(x, "semi_join", function() {
        ibex_native_join(x, y, "semi", by, copy, suffix = NULL, ..., keep = NULL,
                         na_matches = na_matches, multiple = "all",
                         unmatched = "drop", relationship = NULL)
    }, function(local) {
        right <- if (inherits(y, "ibex_tbl")) collect(y) else y
        dplyr::semi_join(local, right, by = by, copy = copy, ..., na_matches = na_matches)
    })
}

anti_join.ibex_tbl <- function(x, y, by = NULL, copy = FALSE, ...,
                               na_matches = c("na", "never")) {
    na_matches <- match.arg(na_matches)
    ibex_with_fallback(x, "anti_join", function() {
        ibex_native_join(x, y, "anti", by, copy, suffix = NULL, ..., keep = NULL,
                         na_matches = na_matches, multiple = "all",
                         unmatched = "drop", relationship = NULL)
    }, function(local) {
        right <- if (inherits(y, "ibex_tbl")) collect(y) else y
        dplyr::anti_join(local, right, by = by, copy = copy, ..., na_matches = na_matches)
    })
}
