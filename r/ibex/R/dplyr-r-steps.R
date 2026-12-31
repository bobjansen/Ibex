# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# With `fallback = "r"`, the default, an expression that Ibex cannot run is run by
# dplyr, on the columns it reads, and its result joins the table in Ibex. The rest
# of the data does not pass through R, and the verbs that follow are native again.
# A verb that Ibex does not have takes the whole table to R, and its result back.

# Calls that can read a column without naming it.
ibex_column_readers <- c(
    "across", "pick", "if_any", "if_all", "cur_data", "cur_data_all", "everything", "where",
    "get", "get0", "mget", "dynGet", "exists", "eval", "evalq", "eval.parent", "eval_tidy", "eval_bare", "inject",
    "parent.frame", "parent.env", "sys.function", "sys.frame", "sys.frames", "environment", "as.environment",
    "do.call", "match.fun", "assign", "with", "local", "caller_env", "current_env", "parse", "str2lang", "str2expression"
)

# Packages whose functions read no column behind the back of the caller, but for
# those named above. Any other function is looked into.
ibex_plain_packages <- c(
    "base", "stats", "utils", "methods", "graphics", "grDevices", "tools", "parallel", "splines",
    "dplyr", "tidyr", "purrr", "stringr", "stringi", "lubridate", "forcats", "tibble", "vctrs", "data.table", "ibex"
)

# The columns of `x` that `expr` reads, or all of them where that is not certain.
# A function of the user is looked into, for it can read what its call does not name.
ibex_columns_read <- function(expr, env, x) {
    names <- character()
    seen <- list()
    walk <- function(expr, env) {
        if (rlang::is_missing(expr)) return()
        if (rlang::is_quosure(expr)) return(walk(rlang::quo_get_expr(expr), rlang::quo_get_env(expr)))
        if (is.function(expr)) return(look_into(expr))
        if (is.symbol(expr)) {
            name <- as.character(expr)
            names <<- c(names, name)
            return(look_into(ibex_called_function(name, env)))
        }
        if (is.character(expr)) names <<- c(names, expr)
        if (is.call(expr) || is.pairlist(expr) || is.list(expr)) {
            # `.data[[name]]`
            if (rlang::is_call(expr, "[[") && identical(expr[[2L]], quote(.data)) && !is.character(expr[[3L]])) {
                names <<- c(names, "get")
            }
            for (part in as.list(expr)) walk(part, env)
        }
    }
    look_into <- function(fn) {
        if (!rlang::is_closure(fn) || ibex_is_plain(fn)) return()
        # Too many functions to follow.
        if (length(seen) >= 200L) names <<- union(names, "get")
        if ("get" %in% names || any(vapply(seen, identical, logical(1), fn))) return()
        seen <<- c(seen, list(fn))
        walk(formals(fn), environment(fn))
        walk(body(fn), environment(fn))
    }
    walk(expr, env)
    if (any(names %in% ibex_column_readers)) return(x$schema$names)
    intersect(x$schema$names, names)
}

# Whether `fn` is a function that one of the plain packages itself holds.
ibex_is_plain <- function(fn) {
    home <- environment(fn)
    isNamespace(home) && getNamespaceName(home)[[1L]] %in% ibex_plain_packages
}

# Whether Ibex can hold `column`, and give it back as it is.
ibex_holds_column <- function(column) {
    if (!is.null(dim(column))) return(FALSE)
    if (is.factor(column)) {
        return((identical(class(column), "factor") || is.ordered(column)) && !anyNA(levels(column)))
    }
    if (is.object(column)) {
        date <- identical(class(column), "Date")
        if (!date && !identical(class(column), c("POSIXct", "POSIXt"))) return(FALSE)
        numbers <- as.double(unclass(column))
        # The mean of two dates may lie between days, and Ibex has whole ones.
        return(!any(is.infinite(numbers)) && !(date && any(numbers != floor(numbers), na.rm = TRUE)))
    }
    is.logical(column) || is.integer(column) || is.double(column) || is.character(column)
}

# The rows of `x` in R, with only `columns`, grouped as the verb is: by `by`, or
# by the groups of `x`.
ibex_local_columns <- function(x, columns, by) {
    # No column at all would leave no rows.
    if (!length(columns)) columns <- x$schema$names[[1L]]
    local <- if (!is.null(x$source_frame) && !length(x$steps)) {
        tibble::new_tibble(unclass(x$source_frame)[columns], nrow = nrow(x$source_frame))
    } else {
        plain <- x
        plain$groups <- character()
        collect(rlang::inject(select(plain, tidyselect::all_of(!!columns))))
    }
    if (is.null(by) && length(x$groups)) dplyr::group_by(local, !!!rlang::syms(x$groups)) else local
}

ibex_by_selection <- function(by) if (!is.null(by)) rlang::expr(tidyselect::all_of(!!by))

# Run `code`, which evaluates R code of the user in dplyr. If that fails, so will the
# whole verb in dplyr, which then has the message right.
ibex_try_in_r <- function(code) {
    tryCatch(code, error = function(e) ibex_unsupported(conditionMessage(e)))
}

# `x` with the fields of `dot`, one argument of a mutate(), computed by dplyr.
ibex_attach_from_r <- function(x, dot, by) {
    if (!is.null(x$pending_window)) ibex_unsupported("Local dplyr has no windows.")
    groups <- by %||% x$groups
    # Without steps on a data frame, the table is in Ibex as it is.
    if (is.null(x$source_frame) || length(x$steps)) x <- compute(x)
    x$groups <- if (is.null(by)) groups else character()
    columns <- ibex_columns_read(rlang::quo_get_expr(dot[[1L]]), rlang::quo_get_env(dot[[1L]]), x)
    local <- ibex_local_columns(x, union(groups, columns), by)
    result <- ibex_try_in_r(dplyr::ungroup(
        dplyr::mutate(local, !!!dot, .by = !!ibex_by_selection(by), .keep = "none")
    ))
    result <- as.list(result)[setdiff(names(result), groups)]
    if (!length(result) || !all(vapply(result, ibex_holds_column, logical(1))) || any(names(result) %in% x$time_index)) {
        ibex_unsupported("Ibex cannot hold the result.")
    }
    binding <- ibex_new_binding_name(x$session, "attached")
    ibex_try_in_r(.Call(ibex_c_session_attach_columns, x$session, x$source,
                       tibble::new_tibble(result, nrow = nrow(local)), binding))
    info <- ibex_table_info(x$session, binding)
    levels <- stats::setNames(x$schema$levels, x$schema$names)
    levels[names(result)] <- lapply(result, ibex_factor_levels)
    frame <- x$source_frame
    if (!is.null(frame)) {
        encoded <- attr(frame, "ibex_categorical_strings")
        frame <- tibble::new_tibble(utils::modifyList(unclass(frame)[names(frame)], result), nrow = nrow(frame))
        attr(frame, "ibex_categorical_strings") <- encoded
    }
    list(
        table = new_ibex_tbl(
            session = x$session, source = binding, schema = ibex_schema_from_info(info, levels),
            generation = info$generation, groups = groups,
            ordering = if (!any(names(result) %in% x$ordering$name)) x$ordering,
            fallback_policy = x$fallback_policy, display_name = x$display_name, source_frame = frame,
            time_index = x$time_index
        ),
        written = names(result)
    )
}

# The fields of a mutate(), each in Ibex if it can be, and else in R.
ibex_mutate_in_r <- function(x, dots, by) {
    if (!is.null(by)) x$groups <- by
    written <- character()
    said <- list()
    for (i in seq_along(dots)) {
        result <- tryCatch(ibex_mutate_fields(x, dots[i], by = !is.null(by)), ibex_unsupported = function(e) {
            in_r <- ibex_attach_from_r(x, dots[i], by)
            said <<- c(said, list(e))
            in_r
        })
        x <- result$table
        written <- union(written, result$written)
        # The groups are those from the start of the verb.
        if (any(written %in% x$groups)) ibex_unsupported("The verb writes a grouping column.")
    }
    for (condition in said) ibex_say_in_r(condition, "mutate")
    list(table = x, written = written, used = character())
}

# A filter() with the predicates that Ibex cannot run as columns that R computed.
# `native` filters a table by predicates.
ibex_filter_in_r <- function(x, dots, by, native) {
    columns <- x$schema$names
    groups <- x$groups
    out <- x
    said <- list()
    private <- setdiff(sprintf("__ibex_predicate_%04d", seq_len(length(columns) + length(dots))), columns)
    for (i in seq_along(dots)) {
        condition <- tryCatch({ native(x, dots[i]); NULL }, ibex_unsupported = identity)
        if (is.null(condition)) next
        said <- c(said, list(condition))
        name <- private[[i]]
        # The predicates before this one are in `out`, and it does not see them.
        out <- ibex_attach_from_r(out, stats::setNames(dots[i], name), by)$table
        out$groups <- groups
        if (!identical(out$schema$types[[match(name, out$schema$names)]], "Bool")) {
            ibex_unsupported("A predicate must be logical.")
        }
        dots[[i]] <- rlang::new_quosure(as.name(name), baseenv())
    }
    out <- rlang::inject(select(native(out, dots), tidyselect::all_of(!!columns)))
    for (condition in said) ibex_say_in_r(condition, "filter")
    out
}

# A summarise() by dplyr, whose result goes back to Ibex.
ibex_summarise_in_r <- function(x, dots, by, .groups, condition) {
    if (!is.null(x$pending_window)) ibex_unsupported("Local dplyr has no windows.")
    columns <- unlist(lapply(dots, function(dot) {
        ibex_columns_read(rlang::quo_get_expr(dot), rlang::quo_get_env(dot), x)
    }))
    local <- ibex_local_columns(x, union(by %||% x$groups, columns), by)
    result <- ibex_try_in_r(
        dplyr::summarise(local, !!!dots, .by = !!ibex_by_selection(by), .groups = .groups)
    )
    out <- ibex_table_from_r(x, result)
    if (is.null(out)) ibex_unsupported("Ibex cannot hold the result.")
    ibex_say_in_r(condition, "summarise")
    out
}

# `result`, a data frame that R made of `x`, as a table in Ibex. NULL if it does not fit.
ibex_table_from_r <- function(x, result) {
    if (inherits(result, "rowwise_df")) return(NULL)
    groups <- dplyr::group_vars(result)
    result <- dplyr::ungroup(result)
    names <- names(result)
    if (!length(names) || anyNA(names) || !all(nzchar(names)) || anyDuplicated(names) ||
        !all(vapply(result, ibex_holds_column, logical(1)))) return(NULL)
    out <- tryCatch(ibex_tbl(result, session = x$session, name = x$display_name, fallback = x$fallback_policy),
                    error = function(e) NULL)
    if (!is.null(out)) out$groups <- groups
    out
}

# Say that R runs what `condition` could not translate: once, for it is no problem,
# but it takes R's time and not that of Ibex.
ibex_say_in_r <- function(condition, verb) {
    what <- if (isTRUE(condition$whole_verb)) NULL else condition$expression
    what <- trimws(gsub("\\s+", " ", paste(what, collapse = " ")))
    if (!nzchar(what)) what <- paste0(verb, "()")
    if (nchar(what) > 60L) what <- paste0(substr(what, 1L, 57L), "...")
    rlang::inform(paste0("Ibex cannot run `", what, "`, so R does."), class = "ibex_r_step_message",
                  .frequency = "once", .frequency_id = paste0("ibex_r_step_", rlang::hash(what)))
}

# A verb that dplyr runs on the whole table. If the result is a table that Ibex can
# hold, it goes back.
ibex_replay_in_r <- function(x, verb, condition, replay) {
    result <- replay(collect(x))
    out <- if (is.data.frame(result)) ibex_table_from_r(x, result)
    if (is.data.frame(result) && is.null(out)) {
        rlang::warn(
            paste0("Ibex cannot hold the result of ", verb, "(), so it is now a tibble in R, ",
                   "and the verbs that follow run in dplyr."),
            class = "ibex_fallback_warning"
        )
        return(result)
    }
    ibex_say_in_r(condition, verb)
    out %||% result
}

# `native()`, or under `fallback = "r"`, where that is not possible, `in_r(condition)`. If that
# is not possible either, which a NULL says too, `replay` runs the verb in dplyr.
ibex_with_r_steps <- function(x, verb, native, in_r, replay) {
    if (!identical(x$fallback_policy, "r")) return(ibex_with_fallback(x, verb, native, replay))
    tryCatch(native(), ibex_unsupported = function(condition) {
        global <- globalenv()
        seed <- global[[".Random.seed"]]
        result <- tryCatch(in_r(condition), ibex_unsupported = function(e) NULL)
        if (!is.null(result)) return(result)
        # dplyr draws the random numbers again.
        if (is.null(seed)) suppressWarnings(rm(".Random.seed", envir = global)) else {
            assign(".Random.seed", seed, envir = global)
        }
        ibex_fallback(x, verb, condition, replay)
    })
}
