# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Window functions: running reductions, ranks, shifts and group numbers.

ibex_window_calls <- list(
    base = c("cumsum", "cumprod", "cummax", "cummin", "rank", "scale", "findInterval", "as.vector", "rev"),
    dplyr = c("cummean", "cumany", "cumall", "row_number", "min_rank", "dense_rank", "percent_rank", "cume_dist",
              "ntile", "lag", "lead", "consecutive_id", "cur_group_id")
)

ibex_window_identities <- function() {
    paste0(rep(names(ibex_window_calls), lengths(ibex_window_calls)), "::", unlist(ibex_window_calls, use.names = FALSE))
}

# Whether `expr` has a value for each row, rather than one for the group.
ibex_reads_rows <- function(expr, quo_env, x) {
    if (is.symbol(expr)) return(as.character(expr) %in% x$schema$names)
    if (!is.call(expr)) return(FALSE)
    if (rlang::is_call(expr, c("$", "[["))) return(identical(expr[[2L]], quote(.data)))
    identity <- ibex_call_identity(expr[[1L]], quo_env)
    if (!is.null(identity)) {
        if (identity == "dplyr::cur_group_id" || ibex_joins_rows(expr, identity)) return(FALSE)
        if (identity %in% c(ibex_window_identities(), "dplyr::if_any", "dplyr::if_all", "base::c", "base::seq_len", "base:::")) {
            return(TRUE)
        }
        if (identity == "base::diff" && length(expr) == 2L && ibex_is_call_to(expr[[2L]], "base::c", quo_env)) return(TRUE)
        if (identity == "base::anyNA") return(FALSE)
        if (identity %in% c(ibex_summary_identities(), "stats::median", "stats::sd", "stats::var", "stats::cor",
                            paste0("base::", c("sum", "mean", "min", "max")),
                            paste0("dplyr::", c("n", "n_distinct", "first", "last")))) {
            return(FALSE)
        }
    }
    any(vapply(as.list(expr)[-1L], function(arg) !identical(arg, quote(expr = )) && ibex_reads_rows(arg, quo_env, x),
               logical(1)))
}

# A private column that holds `code` before the fields or predicates run, for a
# function of the core that takes a column. `groups` are those `code` reduces over.
ibex_helper_column <- function(code, type, x, context, state, expr, groups = character()) {
    if (is.list(code) && identical(code$kind, "column") && code$name %in% ibex_plan_names(x)) return(code)
    if (!is.null(state$positions) && is.null(x$time_index)) {
        return(ibex_position_column(code, type, x, state, groups))
    }
    if (!context %in% c("update", "filter")) {
        ibex_unsupported("This expression is native only in mutate(), filter() and summarise(), without a time index.",
                         expr)
    }
    if (any(ibex_code_columns(code) %in% names(state$ordered_shifts))) {
        ibex_unsupported("A shift with `order_by` cannot go inside another window function.", expr)
    }
    for (name in names(state$helpers)) {
        if (identical(state$helpers[[name]]$code, code)) return(list(kind = "column", name = name))
    }
    occupied <- c(ibex_plan_names(x), state$mutate_name, names(state$helpers))
    name <- setdiff(sprintf("__ibex_window_%04d", seq_len(length(occupied) + 1L)), occupied)[[1L]]
    state$helpers[[name]] <- list(code = code, type = type, groups = groups)
    list(kind = "column", name = name)
}

# `x` with the helper columns that a translation asked for.
ibex_add_helpers <- function(x, state) {
    for (name in names(state$helpers)) {
        helper <- state$helpers[[name]]
        x <- ibex_add_private_field(x, name, helper$code, helper$type, helper$groups, state$scalars)
    }
    x
}

# How many rows up to this one meet `test`.
ibex_running_count <- function(test) {
    ibex_call("cumsum", list(ibex_fragment("case { ", test, " => 1, else => 0 }")))
}

# A row argument of a window function, computed first if it reduces the group itself.
ibex_window_operand <- function(value, x, context, state, expr) {
    if (value$aggregate || value$ordered) {
        if (value$type %in% c("Timestamp", "Categorical", "Unknown")) {
            ibex_unsupported(paste0("A window function of a grouped ", value$type, " value is not native."), expr)
        }
        value$code <- ibex_helper_column(value$code, value$type, x, context, state, expr, state$groups %||% character())
        value$aggregate <- value$ordered <- value$rank <- FALSE
    }
    value
}

# cumsum() and its kin: missing from the first missing value on, as in R.
ibex_translate_running <- function(fn, value, expr) {
    value <- ibex_arithmetic_operand(value, expr)
    if (!value$type %in% c("Int64", "Float64")) {
        ibex_unsupported(paste0("Native `", fn, "()` does not take ", value$type, " values."), expr)
    }
    # R takes `cumsum(n())` or `cumsum(1)` over one value and repeats that.
    if (!length(value$refs)) ibex_unsupported(paste0("Native `", fn, "()` requires a column."), expr)
    given <- value$code
    if (fn %in% c("cumprod", "cummean")) value <- ibex_as_double(value)
    code <- ibex_call(if (fn == "cummean") "cumsum" else fn, list(value$code))
    if (fn == "cummean") code <- ibex_fragment("(", code, " / ", ibex_call("cumsum", list("1")), ")")
    # The core takes a null as absent, and so does it NaN for an extreme.
    arms <- c(
        if (value$nullable) {
            list(ibex_fragment(ibex_running_count(ibex_call("is_null", list(given))), " > 0 => null, "))
        },
        if (fn %in% c("cummax", "cummin") && value$type == "Float64") {
            list(ibex_fragment(ibex_running_count(ibex_call("is_nan", list(given))), " > 0 => 0.0 / 0.0, "))
        }
    )
    if (length(arms)) code <- do.call(ibex_fragment, c(list("(case { "), arms, list("else => ", code, " })")))
    ibex_expr_result(code, value$type, value$nullable, value$aggregate, value$refs, ordered = TRUE)
}

# cumany() and cumall(): the first TRUE, or FALSE, decides from there on.
ibex_translate_running_flag <- function(fn, value, expr) {
    if (value$type != "Bool" || !length(value$refs)) {
        ibex_unsupported(paste0("Native `", fn, "()` requires a logical column."), expr)
    }
    any <- fn == "cumany"
    decided <- ibex_running_count(if (any) value$code else ibex_fragment("(!", value$code, ")"))
    arms <- list(decided, " > 0 => ", if (any) "true" else "false", ", ")
    if (value$nullable) {
        arms <- c(arms, list(ibex_running_count(ibex_call("is_null", list(value$code))), " > 0 => null, "))
    }
    code <- do.call(ibex_fragment, c(list("(case { "), arms, list("else => ", if (any) "false" else "true", " })")))
    ibex_expr_result(code, "Bool", value$nullable, value$aggregate, value$refs, ordered = TRUE)
}

# The rank of each row by `key`, null where the key is missing, and `present`, the
# key as count() takes it. `method` is one of the core's.
ibex_rank_of <- function(key, method, quo_env, x, context, state, expr) {
    if (is.null(key)) ibex_unsupported("Native rank helpers require a column.", expr)
    while (rlang::is_call(key, "(", n = 1L)) key <- key[[2L]]
    descending <- is.call(key) && length(key) == 2L &&
        identical(ibex_call_identity(key[[1L]], quo_env), "dplyr::desc")
    if (descending) key <- key[[2L]]
    value <- ibex_level_operand(ibex_translate_expr(key, quo_env, x, context, state), state)
    if (!ibex_reads_rows(key, quo_env, x)) ibex_unsupported("Native rank helpers require a column.", expr)
    if (!value$type %in% c("Int64", "Float64", "Bool", "String", "Date", "Timestamp") ||
        (descending && value$type == "String")) {
        # desc() sorts text by the locale.
        ibex_unsupported(paste0("Native ranks do not take ", if (descending) "descending ", value$type, " values."), expr)
    }
    value <- ibex_window_operand(value, x, context, state, expr)
    column <- value$code
    floating <- value$type == "Float64"
    # The core ranks NaN above every number, which is out of the way unless descending.
    if (floating && descending) column <- ibex_null_nan_operand(value)$code
    column <- ibex_helper_column(column, value$type, x, context, state, expr)
    options <- list(column, method = method)
    if (descending) options$ascending <- "false"
    code <- ibex_call("rank", options)
    present <- column
    if (floating && !descending) {
        present <- ibex_call("null_if_nan", list(column))
        code <- ibex_fragment("(case { ", ibex_call("is_nan", list(column)), " => null, else => ", code, " })")
    }
    list(code = code, present = present, nullable = value$nullable || floating, floating = floating, refs = value$refs,
         type = value$type)
}

ibex_translate_rank <- function(fn, expr, quo_env, x, context, state) {
    args <- ibex_match_arguments(expr, if (fn == "ntile") function(x, n) NULL else function(x) NULL)
    rank <- ibex_rank_of(args$x, switch(fn, min_rank = , percent_rank = "min", dense_rank = "dense",
                                        row_number = , ntile = "first", cume_dist = "max"),
                         quo_env, x, context, state, expr)
    count <- ibex_call("count", list(rank$present))
    if (fn == "ntile") {
        # The buckets read the rank several times.
        place <- ibex_helper_column(rank$code, "Int64", x, context, state, expr, state$groups %||% character())
        return(ibex_buckets(place, count, args$n, rank$nullable, rank$refs, quo_env, x, state, expr))
    }
    result <- function(code, type, aggregate) {
        ibex_expr_result(code, type, rank$nullable, aggregate = aggregate, refs = rank$refs, rank = TRUE)
    }
    if (fn == "cume_dist") return(result(ibex_fragment("(", rank$code, " / ", count, ")"), "Float64", TRUE))
    if (fn == "percent_rank") {
        return(result(ibex_fragment("((", rank$code, " - 1) / (", count, " - 1))"), "Float64", TRUE))
    }
    result(rank$code, "Int64", FALSE)
}

# ntile(): `size` rows by `place` in `n` buckets, the first ones a row larger where
# they do not divide evenly.
ibex_buckets <- function(place, size, n, nullable, refs, quo_env, x, state, expr) {
    n <- ibex_constant_argument(n, quo_env, x, state, expr)
    if (!is.numeric(n) || length(n) != 1L || is.na(n) || n < 1 || n != trunc(n) || n > .Machine$integer.max) {
        ibex_unsupported("Native ntile() requires a positive whole number of buckets.", expr)
    }
    n <- format(n, scientific = FALSE)
    larger <- ibex_call("floormod", list(size, n))
    small <- ibex_call("floordiv", list(size, n))
    split <- ibex_fragment("(", larger, " * (", small, " + 1))")
    code <- ibex_fragment(
        "(case { ", place, " <= ", split, " => ",
        ibex_call("floordiv", list(ibex_fragment("(", place, " + ", small, ")"), ibex_fragment("(", small, " + 1)"))),
        ", else => ",
        ibex_call("floordiv", list(ibex_fragment("(", place, " - ", split, " + ", small, " - 1)"), small)),
        " + ", larger, " })")
    ibex_expr_result(code, "Int64", nullable, aggregate = TRUE, refs = refs, rank = TRUE)
}

# base::rank(), which gives tied rows their mean place and missing ones the last places.
ibex_translate_base_rank <- function(expr, quo_env, x, context, state) {
    args <- ibex_match_arguments(expr, function(x, na.last = "keep", ties.method = "average") NULL)
    missing <- if (is.null(args$na.last)) TRUE else ibex_constant_argument(args$na.last, quo_env, x, state, expr)
    ties <- if (is.null(args$ties.method)) "average" else {
        ibex_constant_argument(args$ties.method, quo_env, x, state, expr)
    }
    if (!(isTRUE(missing) || isFALSE(missing) || identical(missing, "keep")) || !rlang::is_string(ties) ||
        !ties %in% c("average", "first", "min", "max")) {
        ibex_unsupported("Native rank() takes na.last = TRUE, FALSE or \"keep\", and the ties average, first, min and max.", expr)
    }
    if (rlang::is_call(args$x, "desc")) ibex_unsupported("Native rank() does not take desc().", expr)
    rank <- ibex_rank_of(args$x, ties, quo_env, x, context, state, expr)
    # rank() orders text by the locale, and dates by their numbers.
    if (rank$type == "String") ibex_unsupported("Native rank() does not take text.", expr)
    code <- rank$code
    if (rank$nullable && !identical(missing, "keep")) {
        absent <- ibex_call("is_null", list(rank$present))
        place <- ibex_running_count(absent)
        if (isTRUE(missing)) {
            place <- ibex_fragment(ibex_call("count", list(rank$present)), " + ", place)
        } else {
            code <- ibex_fragment(code, " + (", ibex_call("count", list()), " - ",
                                  ibex_call("count", list(rank$present)), ")")
        }
        if (ties == "average") place <- ibex_call("Float64", list(ibex_fragment("(", place, ")")))
        code <- ibex_fragment("(case { ", absent, " => ", place, ", else => ", code, " })")
        rank$nullable <- FALSE
        return(ibex_expr_result(code, if (ties == "average") "Float64" else "Int64", FALSE, TRUE, rank$refs, rank = TRUE))
    }
    ibex_expr_result(code, if (ties == "average") "Float64" else "Int64", rank$nullable, FALSE, rank$refs, rank = TRUE)
}

# consecutive_id(): a new number wherever one of the columns changes.
ibex_translate_runs <- function(args, quo_env, x, context, state, expr) {
    if (!length(args) || any(nzchar(names(args) %||% ""))) ibex_unsupported("Native consecutive_id() requires columns.", expr)
    refs <- character()
    same <- list()
    for (arg in args) {
        value <- ibex_level_operand(ibex_translate_expr(arg, quo_env, x, context, state), state)
        if (!value$type %in% c("Int64", "Float64", "Bool", "String", "Date", "Timestamp") || !ibex_reads_rows(arg, quo_env, x)) {
            ibex_unsupported("Native consecutive_id() requires columns.", expr)
        }
        value <- ibex_window_operand(value, x, context, state, expr)
        before <- ibex_call("lag", list(value$code, "1", default = "null"))
        equal <- ibex_fragment(value$code, " == ", before)
        if (value$type == "Float64") {
            equal <- ibex_fragment("(", equal, " || (", ibex_call("is_nan", list(value$code)), " && ",
                                   ibex_call("is_nan", list(before)), "))")
        }
        equal <- ibex_call("coalesce", list(ibex_fragment("(", equal, ")"), "false"))
        if (value$nullable) {
            equal <- ibex_fragment("(", equal, " || (", ibex_call("is_null", list(value$code)), " && ",
                                   ibex_call("is_null", list(before)), "))")
        }
        same <- c(same, list(equal))
        refs <- c(refs, value$refs)
    }
    same <- list(kind = "fragment", parts = same, sep = " && ")
    code <- ibex_call("cumsum", list(ibex_fragment("case { ", ibex_call("cumsum", list("1")), " == 1 => 1, ", same,
                                                   " => 0, else => 1 }")))
    ibex_expr_result(code, "Int64", FALSE, FALSE, refs, ordered = TRUE)
}

# cur_group_id(): the place of the row's group among the sorted keys, or with
# `.by` in the order in which the groups come.
ibex_translate_group_id <- function(x, context, state, expr) {
    groups <- state$groups
    if (!length(groups)) return(ibex_capture_scalar(state, 1L, expr))
    if (length(state$written) && any(state$written %in% groups)) {
        ibex_unsupported("Native cur_group_id() requires unchanged grouping keys.", expr)
    }
    place <- function(columns, bottom) {
        options <- if (bottom) ", method = dense, na_option = bottom)" else ", method = dense)"
        keys <- unlist(lapply(columns, function(column) list(column, " asc, ")), recursive = FALSE)
        do.call(ibex_fragment, c(list("rank(order { "), head(keys, -1L), list(" asc }", options)))
    }
    if (isTRUE(state$by)) {
        row <- ibex_helper_column(ibex_call("cumsum", list("1")), "Int64", x, context, state, expr)
        first <- ibex_helper_column(ibex_call("min", list(row)), "Int64", x, context, state, expr, groups)
        return(ibex_expr_result(ibex_helper_column(place(list(first), FALSE), "Int64", x, context, state, expr),
                                "Int64", FALSE))
    }
    # Sorted keys need an order that is known here. That of `.by` needs none.
    types <- x$schema$types[match(groups, x$schema$names)]
    known <- types %in% c("Int64", "Float64", "Bool", "String", "Date", "Timestamp") |
        !vapply(lapply(groups, ibex_column_levels, x = x), is.null, logical(1))
    if (!all(known)) {
        ibex_unsupported("Native cur_group_id() does not take these keys.", expr)
    }
    columns <- lapply(groups, function(name) {
        # Each key's own place puts its missing value last.
        key <- ibex_level_operand(ibex_column_expr(name, x, state), state)$code
        key <- ibex_helper_column(key, "Int64", x, context, state, expr)
        ibex_helper_column(place(list(key), TRUE), "Int64", x, context, state, expr)
    })
    if (length(columns) > 1L) {
        columns <- list(ibex_helper_column(place(columns, FALSE), "Int64", x, context, state, expr))
    }
    ibex_expr_result(columns[[1L]], "Int64", FALSE)
}

# The one column of scale(x): `scale(x)[, 1]`, or with its matrix dropped.
ibex_translate_scale <- function(call, quo_env, x, context, state, expr) {
    if (!identical(context, "update")) ibex_unsupported("Native scale() requires a mutate field.", expr)
    args <- ibex_match_arguments(call, function(x) NULL)
    value <- ibex_translate_expr(args$x, quo_env, x, context, state)
    if (!value$type %in% c("Int64", "Float64") || !ibex_reads_rows(args$x, quo_env, x)) {
        ibex_unsupported("Native scale() requires a numeric column.", expr)
    }
    value <- ibex_as_double(ibex_window_operand(value, x, context, state, expr))
    present <- ibex_null_nan_operand(value)$code
    # Equal values have no deviation, which a rounded mean would hide.
    code <- ibex_fragment("(case { ", ibex_call("is_null", list(value$code)), " => null, ",
                          ibex_call("max", list(present, default = "null")), " == ",
                          ibex_call("min", list(present, default = "null")), " => 0.0 / 0.0, else => (",
                          value$code, " - ", ibex_call("mean", list(present, default = "null")), ") / ",
                          ibex_call("std", list(present, default = "null")), " })")
    ibex_expr_result(code, "Float64", value$nullable, TRUE, value$refs)
}

ibex_translate_find_interval <- function(expr, quo_env, x, context, state, inside_aggregate) {
    args <- ibex_match_arguments(expr, function(x, vec) NULL)
    breaks <- ibex_constant_argument(args$vec, quo_env, x, state, expr)
    value <- ibex_translate_expr(args$x, quo_env, x, context, state, inside_aggregate)
    if (!is.numeric(breaks) || is.object(breaks) || !length(breaks) || length(breaks) > 1000L || !all(is.finite(breaks)) ||
        is.unsorted(breaks) || !value$type %in% c("Int64", "Float64") || !length(value$refs)) {
        ibex_unsupported("Native findInterval() requires a numeric column and sorted breaks.", expr)
    }
    value <- ibex_as_double(value)
    arms <- c(if (value$nullable) list(ibex_call("is_null", list(value$code)), " => null, "),
              list(ibex_call("is_nan", list(value$code)), " => null, "))
    for (k in rev(seq_along(breaks))) {
        arms <- c(arms, list(value$code, " >= ", ibex_capture_scalar(state, as.double(breaks[[k]]), expr)$code,
                             paste0(" => ", k, ", ")))
    }
    code <- do.call(ibex_fragment, c(list("(case { "), arms, list("else => 0 })")))
    ibex_expr_result(code, "Int64", TRUE, value$aggregate, value$refs, value$rank, value$ordered)
}

ibex_translate_window <- function(identity, expr, quo_env, x, context, state, inside_aggregate) {
    fn <- sub(".*::", "", identity)
    if (fn == "findInterval") {
        return(ibex_translate_find_interval(expr, quo_env, x, context, state, inside_aggregate))
    }
    if (fn == "as.vector") {
        inner <- if (length(expr) == 2L) expr[[2L]]
        if (!is.call(inner) || !identical(ibex_call_identity(inner[[1L]], quo_env), "base::scale")) {
            ibex_unsupported("Native as.vector() takes scale() only.", expr)
        }
        return(ibex_translate_scale(inner, quo_env, x, context, state, expr))
    }
    if (fn == "scale") ibex_unsupported("scale() gives a matrix. Take its column with `scale(x)[, 1]`.", expr)
    if (fn == "cur_group_id" && context == "aggregate" && !inside_aggregate && length(expr) == 1L) {
        value <- ibex_translate_group_id(x, context, state, expr)
        # Without groups there is one, even of no rows.
        value$code <- if (length(state$groups)) ibex_call("first_null", list(value$code)) else {
            ibex_fragment("(", ibex_call("count", list()), " * 0 + 1)")
        }
        value$aggregate <- TRUE
        return(value)
    }
    if (!context %in% c("update", "filter") || inside_aggregate) {
        ibex_unsupported(paste0("Native `", fn, "()` requires a mutate field or a filter."), expr)
    }
    args <- as.list(expr)[-1L]
    if (fn == "row_number" && !length(args)) {
        return(ibex_expr_result(ibex_call("cumsum", list("1")), "Int64", FALSE, rank = TRUE))
    }
    if (fn == "ntile") {
        matched <- ibex_match_arguments(expr, function(x = NULL, n) NULL)
        if (is.null(matched$x)) {
            return(ibex_buckets(ibex_call("cumsum", list("1")), ibex_call("count", list()), matched$n, FALSE, character(),
                                quo_env, x, state, expr))
        }
    }
    if (fn == "rank") return(ibex_translate_base_rank(expr, quo_env, x, context, state))
    if (fn == "consecutive_id") return(ibex_translate_runs(args, quo_env, x, context, state, expr))
    if (fn == "cur_group_id") {
        if (length(args)) ibex_unsupported("`cur_group_id()` takes no arguments.", expr)
        return(ibex_translate_group_id(x, context, state, expr))
    }
    if (fn %in% unlist(ibex_window_calls$dplyr) && !fn %in% c("cummean", "cumany", "cumall")) {
        return(ibex_translate_rank(fn, expr, quo_env, x, context, state))
    }
    args <- ibex_match_arguments(expr, function(x) NULL)
    if (fn == "rev") {
        value <- ibex_window_operand(ibex_translate_expr(args$x, quo_env, x, context, state), x, context, state, expr)
        if (!ibex_reads_rows(args$x, quo_env, x)) ibex_unsupported("Native `rev()` requires a column.", expr)
        result <- ibex_expr_result(ibex_call("reverse", list(value$code)), value$type, value$nullable, FALSE,
                                   value$refs, ordered = TRUE)
        result$levels <- value$levels
        return(result)
    }
    value <- ibex_window_operand(ibex_translate_expr(args$x, quo_env, x, context, state), x, context, state, expr)
    if (!ibex_reads_rows(args$x, quo_env, x)) ibex_unsupported(paste0("Native `", fn, "()` requires a column."), expr)
    if (fn %in% c("cumany", "cumall")) return(ibex_translate_running_flag(fn, value, expr))
    ibex_translate_running(fn, value, expr)
}
