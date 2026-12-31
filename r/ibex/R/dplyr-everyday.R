# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Everyday calls that say in other words what Ibex has, and summaries of a value
# that has to be computed for every row first.

ibex_everyday_calls <- list(
    base = c("duplicated", "seq_along", "seq_len", "rowSums", "rowMeans", "anyNA", "is.element", "match", "proportions",
             "prop.table", "droplevels", "which", "sort", "order", "c", ":"),
    utils = c("head", "tail"),
    stats = "na.omit"
)

ibex_everyday_identities <- function() {
    paste0(rep(names(ibex_everyday_calls), lengths(ibex_everyday_calls)), "::", unlist(ibex_everyday_calls, use.names = FALSE))
}

# Whether `expr` is a call to `identity`, in parentheses or not.
ibex_is_call_to <- function(expr, identity, quo_env) {
    is.call(expr) && isTRUE(ibex_call_identity(expr[[1L]], quo_env) %in% identity)
}

ibex_without_parentheses <- function(expr) {
    while (rlang::is_call(expr, "(", n = 1L)) expr <- expr[[2L]]
    expr
}

# The argument of a reduction, as a value for each row. One that itself reads
# other rows, as in `mean(abs(x - mean(x)))` or `max(cumsum(x))`, is computed
# into a column before the reduction.
ibex_row_value <- function(arg, quo_env, x, context, state, expr) {
    parts <- c("scalars", "positions", "helpers", "ordered_shifts", "used_columns", "row_order", "plain_joins")
    saved <- mget(parts, envir = state, ifnotfound = list(NULL))
    value <- tryCatch(ibex_translate_expr(arg, quo_env, x, context, state, TRUE), ibex_unsupported = identity)
    failed <- inherits(value, "condition")
    if (!failed && !value$aggregate && !value$rank && !value$ordered) return(value)
    give_up <- function() {
        if (failed) stop(value)
        value
    }
    staged <- context %in% c("update", "filter") || (context == "aggregate" && !is.null(state$positions) && is.null(x$time_index))
    # In a window() every reduction is one over the window.
    if (!staged || !is.null(x$pending_window)) return(give_up())
    for (part in parts) assign(part, saved[[part]], envir = state)
    column <- tryCatch({
        row <- ibex_translate_expr(arg, quo_env, x, if (context == "aggregate") "update" else context, state)
        # R reduces a single value once, and not once for each row.
        if (!length(row$refs) && !row$rank && !row$ordered) ibex_unsupported("A native summary requires a row expression on a column.", expr)
        ibex_window_operand(row, x, context, state, expr)
    }, ibex_unsupported = identity)
    if (inherits(column, "condition")) {
        for (part in parts) assign(part, saved[[part]], envir = state)
        if (failed) stop(value)
        stop(column)
    }
    column$refs <- character()
    column$negated_code <- NULL
    column$extremum <- NULL
    column$computed <- TRUE
    column
}

# `expr`, an elementwise expression on diff(x), with `x - lag(x)` for each; NULL if
# it has no diff(), or also reads whole columns, which have one value more.
ibex_expand_diff <- function(expr, quo_env, x, state) {
    found <- FALSE
    walk <- function(expr) {
        if (!is.call(expr)) return(expr)
        if (ibex_is_call_to(expr, "base::diff", quo_env)) {
            of <- tryCatch(ibex_match_arguments(expr, function(x) NULL)$x, ibex_unsupported = function(e) NULL)
            if (is.null(of) || ibex_is_call_to(of, c("base::range", "base::c"), quo_env)) return(expr)
            found <<- TRUE
            return(call("(", call("-", call("(", of), rlang::expr(dplyr::lag(!!of)))))
        }
        if (!is.symbol(expr[[1L]]) || !as.character(expr[[1L]]) %in%
            c("(", "+", "-", "*", "/", "^", "!", "<", "<=", ">", ">=", "==", "!=", "&", "|", "abs", "sqrt", "exp", "log", "sign")) {
            if (ibex_uses_column(expr, x, state)) other <<- TRUE
            return(expr)
        }
        for (i in seq_along(expr)[-1L]) {
            if (is.symbol(expr[[i]]) && ibex_uses_column(expr[[i]], x, state)) other <<- TRUE
            expr[[i]] <- walk(expr[[i]])
        }
        expr
    }
    other <- FALSE
    result <- walk(expr)
    if (found && !other) result
}

# `arg`, some of the rows of a group, as the `value[condition]` it equals; NULL for
# anything else.
ibex_as_subset <- function(arg, quo_env, x, state) {
    arg <- ibex_without_parentheses(arg)
    if (!is.call(arg)) return(NULL)
    if (ibex_is_call_to(arg, "stats::na.omit", quo_env)) {
        of <- ibex_match_arguments(arg, function(object) NULL)$object
        return(list(of, rlang::expr(!base::is.na(!!of))))
    }
    if (ibex_is_call_to(arg, c("utils::head", "utils::tail"), quo_env)) {
        args <- ibex_match_arguments(arg, function(x, n = 6L) NULL)
        n <- if (is.null(args$n)) 6L else ibex_constant_argument(args$n, quo_env, x, state, arg)
        if (!rlang::is_scalar_integerish(n, finite = TRUE) || n < 1) {
            ibex_unsupported("Native head() and tail() take a positive number of rows.", arg)
        }
        place <- if (ibex_is_call_to(arg, "utils::head", quo_env)) {
            rlang::expr(dplyr::row_number() <= !!as.integer(n))
        } else rlang::expr(dplyr::row_number() > dplyr::n() - !!as.integer(n))
        return(list(args$x, place))
    }
    changes <- ibex_expand_diff(arg, quo_env, x, state)
    if (!is.null(changes)) list(changes, quote(dplyr::row_number() > 1L))
}

# first(), last() or an element of `x[condition]`: the value of the `n`th row that
# is kept, counted from the end if negative.
ibex_subset_element <- function(subset, n, x, context, state, expr) {
    if (context != "aggregate" || is.null(state$positions) || !is.null(x$time_index)) {
        ibex_unsupported("An element of a subset is native only in summarise(), without a time index.", expr)
    }
    condition <- subset$condition
    if (subset$value$type == "Timestamp") ibex_unsupported("An element of a subset of times is not native.", expr)
    # A missing condition selects a missing value.
    kept <- if (condition$nullable) {
        ibex_fragment("(", ibex_call("is_null", list(condition$code)), " || ", condition$code, ")")
    } else condition$code
    test <- ibex_position_column(kept, "Bool", x, state)
    count <- ibex_position_column(ibex_running_count(test), "Int64", x, state)
    place <- ibex_position_column(ibex_fragment("case { ", test, " => ", count, ", else => null }"), "Int64", x, state)
    ibex_value_at(subset$value, place, n, x, state)
}

# A column with, for each row, how many rows of the group up to it have the same
# `values`.
ibex_occurrence <- function(values, x, context, state, expr) {
    keys <- vapply(values, function(value) {
        if (!value$type %in% c("Int64", "Float64", "Bool", "String", "Date", "Timestamp", "Categorical") ||
            (value$type %in% c("Timestamp", "Categorical") && !identical(value$code$kind, "column"))) {
            ibex_unsupported(paste0("Finding equal rows natively does not take these ", value$type, " values."), expr)
        }
        ibex_helper_column(value$code, value$type, x, context, state, expr)$name
    }, character(1))
    ibex_helper_column(ibex_call("cumsum", list("1")), "Int64", x, context, state, expr, unique(c(state$groups, keys)))
}

# rowSums() and rowMeans() of an expression on one across() or pick(), or of cbind().
ibex_translate_row_reduction <- function(fn, expr, quo_env, x, context, state, inside_aggregate) {
    args <- ibex_match_arguments(expr, function(x, na.rm = FALSE) NULL)
    na_rm <- ibex_flag_argument(args$na.rm, quo_env, expr)
    refuse <- function() {
        ibex_unsupported(paste0("Native ", fn, "() takes the columns of one across(), pick() or cbind()."), expr)
    }
    of <- ibex_without_parentheses(args$x)
    columns <- if (rlang::is_call(of, "cbind") && identical(ibex_called_function("cbind", quo_env), base::cbind)) {
        if (any(names(of) %in% c("deparse.level", "make.row.names", "stringsAsFactors"))) refuse()
        unname(as.list(of)[-1L])
    } else {
        selected <- list()
        find <- function(expr) {
            if (!is.call(expr)) return()
            if (ibex_is_call_to(expr, c("dplyr::across", "dplyr::pick"), quo_env)) {
                selected <<- c(selected, list(expr))
                return()
            }
            head <- if (is.symbol(expr[[1L]])) as.character(expr[[1L]]) else ""
            if (!head %in% c("(", "is.na", "!", "abs", "+", "-", "*", "/", "^", "<", "<=", ">", ">=", "==", "!=", "&", "|")) refuse()
            for (part in as.list(expr)[-1L]) find(part)
        }
        find(of)
        if (length(selected) != 1L) refuse()
        put <- function(expr, column) {
            if (identical(expr, selected[[1L]])) return(column)
            if (is.call(expr)) expr[-1L] <- lapply(as.list(expr)[-1L], put, column)
            expr
        }
        dot <- stats::setNames(list(rlang::new_quosure(selected[[1L]], quo_env)), "")
        lapply(unname(ibex_expand_dot(dot, x, state$groups %||% character())), function(column) put(of, column))
    }
    if (!length(columns)) refuse()
    values <- lapply(columns, function(column) {
        value <- ibex_translate_expr(column, quo_env, x, context, state, inside_aggregate)
        # One value would make a row of its own.
        if (!inside_aggregate && !length(value$refs)) refuse()
        value <- if (value$type == "Bool") ibex_arithmetic_operand(value, expr) else value
        if (!value$type %in% c("Int64", "Float64")) refuse()
        ibex_as_double(value)
    })
    sum_of <- function(codes) ibex_fragment("(", list(kind = "fragment", parts = codes, sep = " + "), ")")
    tests <- lapply(values, ibex_missing_test)
    if (!na_rm || all(vapply(tests, is.null, logical(1)))) {
        code <- sum_of(lapply(values, `[[`, "code"))
        if (fn == "rowMeans") code <- ibex_fragment("(", code, " / ", paste0(length(values), ".0"), ")")
        return(ibex_result_of(values, code, "Float64"))
    }
    pick <- function(missing, present) {
        Map(function(test, value) {
            if (is.null(test)) return(present(value))
            ibex_fragment("(case { ", test, " => ", missing, ", else => ", present(value), " })")
        }, tests, values)
    }
    code <- sum_of(unname(pick("0.0", function(value) value$code)))
    if (fn == "rowMeans") code <- ibex_fragment("(", code, " / ", sum_of(unname(pick("0.0", function(value) "1.0"))), ")")
    ibex_result_of(values, code, "Float64", FALSE)
}

# pmin() and pmax() with `na.rm = TRUE`, of values of one type.
ibex_translate_parallel_extreme <- function(fn, args, translate, expr) {
    values <- ibex_count_logicals(lapply(args, translate), expr)
    ibex_refuse_infinite_time(values, expr)
    if (any(vapply(values, function(value) isTRUE(value$plain_na), logical(1)))) {
        ibex_unsupported(paste0("Native ", fn, "() does not take a plain NA."), expr)
    }
    types <- unique(vapply(values, `[[`, character(1), "type"))
    if (setequal(types, c("Int64", "Float64"))) {
        values <- lapply(values, ibex_as_double)
        types <- "Float64"
    }
    if (length(values) < 2L || length(values) > 8L || length(types) != 1L || !types %in% c("Int64", "Float64", "Date")) {
        ibex_unsupported(paste0("Native ", fn, "() takes two to eight numbers or dates."), expr)
    }
    last <- values[[length(values)]]
    present <- lapply(lapply(values, ibex_null_nan_operand), `[[`, "code")
    # Where one is missing, another takes its place, which changes no extreme.
    filled <- lapply(seq_along(present), function(i) ibex_call("coalesce", c(present[i], present[-i])))
    code <- ibex_call(fn, filled)
    if (length(values) == 2L) {
        # Of only missing values R gives the last, NA or NaN.
        code <- ibex_fragment("(case { ", ibex_call("is_null", present[1L]), " => ", values[[2L]]$code, ", ",
                              ibex_call("is_null", present[2L]), " => ", values[[1L]]$code, ", else => ",
                              ibex_call(fn, lapply(values, `[[`, "code")), " })")
    } else if (types == "Float64") {
        # Of only missing values R gives the last, NA or NaN.
        code <- ibex_fragment("(case { ", ibex_call("is_null", list(ibex_call("coalesce", present))), " => ", last$code,
                              ", else => ", code, " })")
    }
    ibex_result_of(values, code, types, any(vapply(values, function(value) value$nullable || value$type == "Float64", logical(1))))
}

# match(x, table) against constants: the place in the list, from 1.
ibex_translate_match <- function(expr, quo_env, x, context, state, inside_aggregate) {
    args <- ibex_match_arguments(expr, function(x, table) NULL)
    table <- ibex_constant_value(args$table, quo_env, x, state)
    value <- ibex_translate_expr(args$x, quo_env, x, context, state, inside_aggregate)
    fits <- !is.object(table) && is.null(dim(table)) && length(table) > 0L && !anyNA(table) && switch(value$type,
        String = , Categorical = is.character(table),
        Int64 = , Float64 = is.numeric(table),
        FALSE)
    if (!isTRUE(fits)) ibex_unsupported("Native match() looks up text or numbers in constants without a missing one.", expr)
    # The first of equal ones counts.
    kept <- unique(table)
    if (length(kept) != length(table)) ibex_unsupported("Native match() requires constants that differ.", expr)
    if (value$type == "Categorical") value$code <- ibex_call("String", list(value$code))
    if (value$type == "Int64" && is.double(table)) value <- ibex_as_double(value)
    if (value$type == "Float64") table <- as.double(table)
    code <- ibex_fragment("(", ibex_call("index_in", list(value$code, ibex_capture_series(state, table))), " + 1)")
    ibex_result_of(list(value), code, "Int64", TRUE)
}

# `c(first, diff(x))`, a change for every row but the first; NULL for another c().
ibex_translate_changes <- function(expr, quo_env, x, state, translate) {
    if (length(expr) != 3L || any(nzchar(names(expr) %||% "")) || !ibex_is_call_to(expr[[3L]], "base::diff", quo_env)) return(NULL)
    if (is.call(expr[[2L]]) || ibex_uses_column(expr[[2L]], x, state)) return(NULL)
    first <- ibex_constant_argument(expr[[2L]], quo_env, x, state, expr)
    change <- ibex_expand_diff(expr[[3L]], quo_env, x, state)
    if (is.null(change) || length(first) != 1L || is.object(first) || !(is.numeric(first) || identical(first, NA)) || is.nan(first)) {
        return(NULL)
    }
    if (is.na(first)) return(translate(change))
    if (translate(change)$type == "Float64") first <- as.double(first)
    translate(rlang::expr(dplyr::if_else(dplyr::row_number() == 1L, !!first, !!change)))
}

ibex_translate_everyday <- function(identity, expr, quo_env, x, context, state, inside_aggregate) {
    fn <- sub("^[a-z]+::", "", identity)
    translate <- function(expr) ibex_translate_expr(expr, quo_env, x, context, state, inside_aggregate)
    refuse <- function(where) ibex_unsupported(paste0("Native ", fn, "() ", where), expr)
    is_size <- function(expr) ibex_is_call_to(expr, "dplyr::n", quo_env) && length(expr) == 1L
    is_one <- function(expr) identical(expr, 1) || identical(expr, 1L)

    if (fn == "anyNA") {
        of <- ibex_match_arguments(expr, function(x) NULL)$x
        return(translate(rlang::expr(base::any(base::is.na(!!of)))))
    }
    if (fn == "is.element") {
        args <- ibex_match_arguments(expr, function(el, table) NULL)
        return(translate(call("%in%", args$el, args$table)))
    }
    if (fn %in% c("proportions", "prop.table")) {
        of <- ibex_match_arguments(expr, function(x) NULL)$x
        if (!length(ibex_translate_expr(of, quo_env, x, context, state)$refs)) refuse("requires a column.")
        return(translate(call("/", call("(", of), rlang::expr(base::sum(!!of)))))
    }
    if (fn == "seq_along") {
        of <- ibex_match_arguments(expr, function(along.with) NULL)$along.with
        if (!length(ibex_translate_expr(of, quo_env, x, context, state)$refs)) refuse("requires a column.")
        return(translate(quote(dplyr::row_number())))
    }
    if (fn == "seq_len" && is_size(ibex_match_arguments(expr, function(length.out) NULL)$length.out)) {
        return(translate(quote(dplyr::row_number())))
    }
    # Of no rows, `1:n()` still has two values.
    if (fn == ":" && length(expr) == 3L && (is.null(state$positions) || length(state$groups) || isTRUE(x$schema$rows > 0))) {
        if (is_one(expr[[2L]]) && is_size(expr[[3L]])) return(translate(quote(dplyr::row_number())))
        if (is_size(expr[[2L]]) && is_one(expr[[3L]])) return(translate(quote(dplyr::n() - dplyr::row_number() + 1L)))
    }
    if (fn == "duplicated") {
        value <- ibex_row_value(ibex_match_arguments(expr, function(x) NULL)$x, quo_env, x, context, state, expr)
        if (!isTRUE(value$computed) && !ibex_uses_column(expr, x, state)) refuse("requires a column.")
        seen <- ibex_occurrence(list(value), x, context, state, expr)
        return(ibex_expr_result(ibex_fragment("(", seen, " > 1)"), "Bool", FALSE,
                                refs = if (inside_aggregate) character() else seen$name))
    }
    if (fn == "droplevels") {
        value <- translate(ibex_match_arguments(expr, function(x) NULL)$x)
        if (!ibex_is_known_factor(value)) refuse("requires a factor.")
        return(ibex_factor_of_values(value, NULL, ibex_is_ordered(value$levels), x, context, state, expr))
    }
    if (fn == "match") return(ibex_translate_match(expr, quo_env, x, context, state, inside_aggregate))
    if (fn %in% c("rowSums", "rowMeans")) {
        return(ibex_translate_row_reduction(fn, expr, quo_env, x, context, state, inside_aggregate))
    }
    if (fn == "c") {
        changes <- ibex_translate_changes(expr, quo_env, x, state, translate)
        if (!is.null(changes)) return(changes)
    }
    if (fn %in% c("head", "tail") && !inside_aggregate) {
        args <- ibex_match_arguments(expr, function(x, n) NULL)
        one <- isTRUE(ibex_constant_argument(args$n, quo_env, x, state, expr) == 1)
        # Of no rows, this has no value where first() has NA.
        some <- context != "aggregate" || length(state$groups) || isTRUE(x$schema$rows > 0)
        if (one && some) return(translate(rlang::call2(if (fn == "head") "first" else "last", args$x, .ns = "dplyr")))
    }
    refuse(switch(fn,
        sort = , order = "is for joining text, as in `paste(sort(x), collapse = \",\")`.",
        which = "goes inside length().",
        c = "is for `c(NA, diff(x))`.",
        na.omit = "goes inside a summary.",
        head = , tail = "gives one row, or goes inside a summary.",
        "is not known for these arguments."))
}

# The order that the rows of a group have in `sort(value)` or `value[order(key)]`:
# what is sorted, and a column with the place of each row. NULL for anything else.
ibex_sorted_rows <- function(arg, quo_env, x, context, state, expr) {
    arg <- ibex_without_parentheses(arg)
    descending <- function(value) !is.null(value) && ibex_flag_argument(value, quo_env, expr)
    if (ibex_is_call_to(arg, "base::sort", quo_env)) {
        args <- ibex_match_arguments(arg, function(x, decreasing = FALSE) NULL)
        # sort() leaves out what is missing.
        return(list(of = args$x, key = args$x, descending = descending(args$decreasing), drop = TRUE))
    }
    if (ibex_is_call_to(arg, "base::unique", quo_env)) {
        inner <- ibex_match_arguments(arg, function(x) NULL)$x
        if (!ibex_is_call_to(inner, "base::sort", quo_env)) return(NULL)
        sorted <- ibex_sorted_rows(inner, quo_env, x, context, state, expr)
        sorted$of <- rlang::expr(base::unique(!!sorted$of))
        return(sorted)
    }
    if (rlang::is_call(arg, "[", n = 2L) && ibex_is_call_to(arg[[3L]], "base::order", quo_env) &&
        identical(ibex_called_function("[", quo_env), base::`[`)) {
        args <- ibex_match_arguments(arg[[3L]], function(x, decreasing = FALSE) NULL)
        return(list(of = arg[[2L]], key = args$x, descending = descending(args$decreasing), drop = FALSE))
    }
}

# Puts the rows of each group in the order of `key` before the summary.
ibex_order_rows <- function(key, descending, quo_env, x, context, state, expr) {
    if (context != "aggregate" || is.null(state$positions) || !is.null(x$time_index)) {
        ibex_unsupported("Joining text in sorted order is native only in summarise(), without a time index.", expr)
    }
    key <- ibex_without_parentheses(key)
    if (ibex_is_call_to(key, "base::unique", quo_env)) key <- ibex_match_arguments(key, function(x) NULL)$x
    value <- ibex_translate_subset(key, quo_env, x, context, state)$value %||%
        ibex_row_value(key, quo_env, x, context, state, expr)
    if (!isTRUE(value$computed) && !ibex_uses_column(key, x, state)) ibex_unsupported("A native order requires a column.", expr)
    if (value$type == "String") {
        # The session's language decides, which R knows and Ibex does not.
        texts <- if (is.list(value$code) && identical(value$code$kind, "column")) ibex_known_texts(x, value$code$name)
        if (is.null(texts)) ibex_unsupported("R sorts this text by the rules of a language.", expr)
        value$code <- if (length(texts)) ibex_level_code(state, value$code, sort(texts)) else "0"
        value$type <- "Int64"
    }
    value <- ibex_level_operand(value, state)
    if (value$type == "Bool") value <- ibex_arithmetic_operand(value, expr)
    if (!value$type %in% c("Int64", "Float64", "Date", "Timestamp")) ibex_unsupported("A native order requires a supported column.", expr)
    value <- ibex_null_nan_operand(value)
    column <- value$code
    if (!is.list(column) || !identical(column$kind, "column")) column <- ibex_position_column(column, value$type, x, state)
    place <- ibex_position_column(ibex_call("rank", list(column, method = "first", ascending = if (descending) "false" else "true",
                                                         na_option = "bottom")), "Int64", x, state)$name
    if (!is.null(state$row_order) && !identical(state$row_order, place)) {
        ibex_unsupported("One summarise() joins text natively in one order.", expr)
    }
    state$row_order <- place
}

# The different texts of the column `name`, asked of its source once. NULL if that
# cannot be asked, or there are many. The rows that are left are among those.
ibex_known_texts <- function(x, name) {
    source <- ibex_source_column(x, name)
    cache <- x$unique_cache
    if (is.null(source) || is.null(cache) || isTRUE(cache[["file"]])) return(NULL)
    id <- paste("texts", source, sep = "\r")
    if (is.null(cache[[id]])) {
        column <- ibex_quote_identifier(source)
        query <- paste0(x$source, "[filter !is_null(", column, ")][select { ", column, " }][distinct { ", column, " }][head 10001];")
        cache[[id]] <- tryCatch(list(enc2utf8(as.character(session_eval(x$session, query)[[1L]]))), error = function(e) list(NULL))
    }
    texts <- cache[[id]][[1L]]
    if (length(texts) <= 10000L) texts
}

# `x`, whose helper columns are there, with the rows of each group in the order
# that a joined text asked for. The groups stay in theirs.
ibex_apply_row_order <- function(x, state, translated, keys) {
    if (is.null(state$row_order)) return(x)
    reads_order <- function(code) {
        if (!is.list(code)) return(FALSE)
        if (identical(code$kind, "call") && code$name %in% c("first", "last", "first_null", "last_null")) return(TRUE)
        any(vapply(c(code$args, code$parts), reads_order, logical(1)))
    }
    if (isTRUE(state$plain_joins) || any(vapply(translated, function(field) reads_order(field$code), logical(1)))) {
        ibex_unsupported("Text joined in sorted order is native only without a summary that reads the order of the rows.")
    }
    names <- state$row_order
    if (length(keys)) {
        occupied <- ibex_plan_names(x)
        private <- setdiff(sprintf("__ibex_group_%04d", seq_len(length(occupied) + 2L)), occupied)[1:2]
        x <- ibex_add_private_field(x, private[[1L]], ibex_call("cumsum", list("1")), "Int64", scalars = state$scalars)
        x <- ibex_add_private_field(x, private[[2L]], ibex_call("min", list(list(kind = "column", name = private[[1L]]),
                                                                            default = "null")), "Int64", keys, state$scalars)
        names <- c(private[[2L]], names)
    }
    ibex_append_step(x, list(kind = "order", names = names, descending = logical(length(names))), ordering = NULL)
}

# sum(), min() or max() of several arguments: the reductions of each, together.
ibex_translate_joint_reduction <- function(fn, value_args, args, arg_names, quo_env, x, context, state, inside_aggregate, expr) {
    if (any(!arg_names %in% c("", "na.rm")) || sum(arg_names == "na.rm") > 1L) {
        ibex_unsupported(paste0("Unsupported arguments to `", fn, "()`."), expr)
    }
    na_rm <- ibex_flag_argument(args[["na.rm"]], quo_env, expr)
    parts <- lapply(unname(value_args), function(arg) {
        constant <- ibex_constant_value(arg, quo_env, x, state)
        if (is.null(constant)) return(rlang::call2(fn, arg, na.rm = na_rm, .ns = "base"))
        if (!is.numeric(constant) || is.object(constant) || !length(constant) || anyNA(constant)) {
            ibex_unsupported(paste0("Native ", fn, "() takes numbers beside a column."), expr)
        }
        do.call(fn, list(constant))
    })
    together <- if (fn == "sum") Reduce(function(left, right) call("+", left, right), parts) else {
        rlang::call2(paste0("p", fn), !!!parts, .ns = "base")
    }
    ibex_translate_expr(together, quo_env, x, context, state, inside_aggregate)
}

# A calculation with diff() of columns without missing values, as ibex_translate_subset()
# has a subset. Only the first row has no difference, which a reduction skips, so no
# condition has to keep it out. NULL if `arg` is not that.
ibex_translate_plain_diff <- function(arg, quo_env, x, context, state, expr) {
    if (!is.call(arg)) return(NULL)
    columns <- all.vars(arg)
    calls <- setdiff(all.names(arg), columns)
    # A comparison with NaN is missing too.
    if (!"diff" %in% calls || !all(calls %in% c("diff", "(", "+", "-", "*", "/", "abs", "sqrt", "exp")) ||
        any(columns %in% state$created) || !all(columns %in% x$schema$names) ||
        any(x$schema$nullable[match(columns, x$schema$names)]) || any(grepl("NA", deparse(arg), fixed = TRUE))) return(NULL)
    changes <- ibex_expand_diff(ibex_without_parentheses(arg), quo_env, x, state)
    if (is.null(changes)) return(NULL)
    list(value = ibex_translate_reduced(changes, quo_env, x, context, state, expr), missing = "false")
}
