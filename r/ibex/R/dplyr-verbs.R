# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
#
# Verbs written in terms of others, those of tidyr, and those that only local
# dplyr has.

# Build `x` with other verbs, in one piece: if one of them has no native form,
# neither has the whole.
ibex_compose <- function(x, build) {
    policy <- x$fallback_policy
    x$fallback_policy <- "error"
    out <- tryCatch(build(x), ibex_translation_error = function(e) {
        cause <- e$parent
        rlang::abort(rlang::cnd_message(cause %||% e), class = "ibex_unsupported", expression = cause$expression)
    })
    out$fallback_policy <- policy
    out
}

ibex_refuse_verb <- function(verb, problem) ibex_unsupported(paste0("Native ", verb, "() ", problem))

# The columns of a tidyselect specification, by name. Renaming is for the caller
# to refuse, as tidyr does.
ibex_selected_names <- function(x, quos) {
    rlang::inject(ibex_require_type_selection(!!!quos))
    positions <- ibex_select_positions(x, quos)
    names <- x$schema$names[unname(positions)]
    if (!identical(names(positions), names)) ibex_unsupported("Columns cannot be renamed here.")
    names
}

ibex_column_types <- function(x, names) x$schema$types[match(names, x$schema$names)]

ibex_without_column <- function(x, name) {
    columns <- setdiff(x$schema$names, name)
    rlang::inject(dplyr::select(x, tidyselect::all_of(!!columns)))
}

# A name that `x` uses nowhere.
ibex_private_name <- function(x) {
    occupied <- ibex_plan_names(x)
    setdiff(sprintf("__ibex_verb_%04d", seq_len(length(occupied) + 1L)), occupied)[[1L]]
}

# ---- Rows by position --------------------------------------------------------

# These two count rows of the table, whatever its groups.
ibex_table_end <- function(x, direction, n, ...) {
    groups <- x$groups
    x$groups <- character()
    out <- ibex_slice_ends(x, list(...), n, , rlang::quo(NULL), direction)
    if (!length(groups)) return(out)
    if (inherits(out, "ibex_tbl")) {
        out$groups <- groups
        return(out)
    }
    dplyr::group_by(out, !!!rlang::syms(groups))
}

head.ibex_tbl <- function(x, n = 6L, ...) ibex_table_end(x, "head", n, ...)

tail.ibex_tbl <- function(x, n = 6L, ...) ibex_table_end(x, "tail", n, ...)

slice.ibex_tbl <- function(.data, ..., .by = NULL, .preserve = FALSE) {
    dots <- rlang::enquos(...)
    by <- rlang::enquo(.by)
    replay <- function(local) dplyr::slice(local, !!!dots, .by = !!by, .preserve = .preserve)
    ibex_with_fallback(.data, "slice", function() {
        if (isTRUE(.preserve)) ibex_refuse_verb("slice", "does not support `.preserve = TRUE`.")
        if (!length(dots) || any(nzchar(names(dots)))) ibex_refuse_verb("slice", "requires row numbers.")
        by_cols <- ibex_resolve_by(.data, by)
        ends <- function(x, direction, n) {
            slice <- if (direction == "head") dplyr::slice_head else dplyr::slice_tail
            if (is.null(by_cols)) slice(x, n = n) else slice(x, n = n, by = tidyselect::all_of(by_cols))
        }
        ibex_compose(.data, function(x) {
            if (length(dots) == 1L) {
                expr <- rlang::quo_get_expr(dots[[1L]])
                if (is.call(expr) && length(expr) == 1L &&
                    identical(ibex_call_identity(expr[[1L]], rlang::quo_get_env(dots[[1L]])), "dplyr::n")) {
                    return(ends(x, "tail", 1L))
                }
            }
            state <- ibex_state(x)
            rows <- lapply(dots, function(quo) {
                value <- ibex_constant_value(rlang::quo_get_expr(quo), rlang::quo_get_env(quo), x, state)
                if (!is.numeric(value) || is.object(value) || anyNA(value) || any(value != trunc(value)) ||
                    any(abs(value) > .Machine$integer.max)) {
                    ibex_unsupported("Native slice() requires constant row numbers.", rlang::quo_get_expr(quo))
                }
                as.integer(value)
            })
            rows <- unlist(rows, use.names = FALSE)
            rows <- rows[rows != 0L]
            dropped <- length(rows) && all(rows < 0L)
            if (!dropped && (any(rows < 0L) || is.unsorted(rows, strictly = TRUE))) {
                ibex_refuse_verb("slice", "requires row numbers in increasing order, or negative ones only.")
            }
            if (!length(rows)) {
                # `slice(0)` keeps no row, and `slice(integer())` neither.
                return(ends(x, "head", 0L))
            }
            groups <- by_cols %||% x$groups
            # Slicing each group puts the groups in the order that dplyr does.
            if (!dropped) {
                x <- ends(x, "head", max(rows))
                if (identical(rows, seq_along(rows))) return(x)
            } else if (length(groups)) {
                x <- ends(x, "head", .Machine$integer.max)
            }
            position <- ibex_private_name(x)
            out <- ibex_add_private_field(x, position, ibex_call("cumsum", list("1")), "Int64", by = groups)
            state$scalars <- out$captured_scalars
            kept <- ibex_call("is_in", list(list(kind = "column", name = position),
                                            ibex_capture_series(state, abs(rows))))
            if (dropped) kept <- ibex_fragment("!", kept)
            schema <- out$schema
            schema$rows <- NA_real_
            out <- ibex_append_step(out, list(kind = "filter", predicates = list(kept)), schema = schema,
                                    scalars = state$scalars)
            ibex_without_column(out, position)
        })
    }, replay)
}

reframe.ibex_tbl <- function(.data, ..., .by = NULL) {
    dots <- rlang::enquos(...)
    by <- rlang::enquo(.by)
    # One row per group is what summarise() gives. Whether another expression
    # gives more, only its values tell.
    ibex_with_r_steps(.data, "reframe", function() {
        if (!length(dots)) ibex_refuse_verb("reframe", "requires an expression.")
        ibex_compose(.data, function(x) {
            if (rlang::quo_is_null(by)) dplyr::summarise(x, !!!dots, .groups = "drop")
            else dplyr::summarise(x, !!!dots, .by = !!by)
        })
    }, function(condition) ibex_reframe_in_r(.data, dots, ibex_resolve_by(.data, by), condition),
    function(local) dplyr::reframe(local, !!!dots, .by = !!by))
}

# ---- Set operations ----------------------------------------------------------

# dplyr's set operations are generics whose default methods are the base R
# ones. Without methods here those treat a lazy table as the list it is built
# from, and return a list of plan parts instead of rows.
ibex_set_operation <- function(x, y, verb, build, ...) {
    ibex_assert_live(x)
    ibex_with_fallback(x, verb, function() {
        if (is.null(build)) ibex_unsupported(paste0("`", verb, "()` has no native translation."))
        if (...length()) ibex_refuse_verb(verb, "takes two tables.")
        ibex_compose(x, function(x) build(x, ibex_same_columns(x, y, verb)))
    }, function(local) {
        operation <- getExportedValue("dplyr", verb)
        operation(local, if (inherits(y, "ibex_tbl")) collect(y) else y, ...)
    })
}

# `y` as a table of the session of `x` with the same columns, whatever their order.
ibex_same_columns <- function(x, y, verb) {
    if (!inherits(y, "ibex_tbl")) {
        if (!is.data.frame(y)) ibex_refuse_verb(verb, "requires two tables.")
        y <- ibex_tbl(y, session = x$session)
    }
    ibex_assert_live(y)
    y$fallback_policy <- "error"
    y$groups <- character()
    if (!identical(x$session, y$session)) ibex_refuse_verb(verb, "requires both tables in one Ibex session.")
    if (!is.null(x$time_index) || !is.null(y$time_index)) ibex_refuse_verb(verb, "does not take a TimeFrame.")
    if (!length(x$schema$names) || !setequal(x$schema$names, y$schema$names)) {
        ibex_refuse_verb(verb, "requires the same columns in both tables.")
    }
    position <- match(x$schema$names, y$schema$names)
    if (!identical(unname(x$schema$types), unname(y$schema$types[position]))) {
        ibex_refuse_verb(verb, "requires columns of the same types.")
    }
    ibex_shared_levels(x, y)
    zones <- function(table, at) ifelse(table$schema$types[at] == "Timestamp", table$schema$timezone[at], "")
    if (!identical(unname(zones(x, seq_along(position))), unname(zones(y, position)))) {
        ibex_refuse_verb(verb, "requires timestamps of the same time zones.")
    }
    y
}

# The levels that the columns of `x` have in one table with the rows of `y`: as
# in dplyr those of `x`, then the others of `y`.
ibex_shared_levels <- function(x, y) {
    Map(function(own, name) {
        categorical <- x$schema$categorical[[match(name, x$schema$names)]]
        other <- ibex_column_levels(y, name)
        if (categorical && (is.null(own) || is.null(other))) {
            ibex_unsupported("The levels of a factor are not known.")
        }
        if (identical(own, other)) return(own)
        if (ibex_is_ordered(own) || ibex_is_ordered(other)) {
            ibex_unsupported("Ordered factors combine only where they have the same levels.")
        }
        union(own, other)
    }, unname(x$schema$levels), x$schema$names)
}

ibex_append_rows <- function(x, y) {
    scalars <- c(x$captured_scalars, y$captured_scalars)
    schema <- x$schema
    schema$rows <- x$schema$rows + y$schema$rows
    schema$levels <- unname(ibex_shared_levels(x, y))
    ibex_append_step(x, list(kind = "rbind", right = y), schema = schema, ordering = NULL,
                     scalars = scalars[!duplicated(names(scalars))])
}

ibex_distinct_rows <- function(x) dplyr::distinct(x)

ibex_matching_rows <- function(x, y, join) {
    levels <- unname(ibex_shared_levels(x, y))
    out <- join(x, y, by = x$schema$names, na_matches = "na")
    out$schema$levels <- levels
    ibex_distinct_rows(out)
}

union_all.ibex_tbl <- function(x, y, ...) ibex_set_operation(x, y, "union_all", ibex_append_rows, ...)

union.ibex_tbl <- function(x, y, ...) {
    ibex_set_operation(x, y, "union", function(x, y) ibex_distinct_rows(ibex_append_rows(x, y)), ...)
}

intersect.ibex_tbl <- function(x, y, ...) {
    ibex_set_operation(x, y, "intersect", function(x, y) ibex_matching_rows(x, y, dplyr::semi_join), ...)
}

setdiff.ibex_tbl <- function(x, y, ...) {
    ibex_set_operation(x, y, "setdiff", function(x, y) ibex_matching_rows(x, y, dplyr::anti_join), ...)
}

symdiff.ibex_tbl <- function(x, y, ...) {
    ibex_set_operation(x, y, "symdiff", function(x, y) {
        ibex_append_rows(ibex_matching_rows(x, y, dplyr::anti_join), ibex_matching_rows(y, x, dplyr::anti_join))
    }, ...)
}

setequal.ibex_tbl <- function(x, y, ...) ibex_set_operation(x, y, "setequal", NULL, ...)

# ---- Rows by key -------------------------------------------------------------

# `y` as rows for `x`: a table of its session, without groups, whose columns have
# the types of those of `x`. dplyr casts them; here only integers change.
ibex_rows_table <- function(x, y, verb, columns = y$schema$names) {
    if (!inherits(y, "ibex_tbl")) {
        if (!is.data.frame(y)) ibex_refuse_verb(verb, "requires two tables.")
        y <- ibex_tbl(y, session = x$session)
        columns <- columns %||% y$schema$names
    }
    ibex_assert_live(y)
    y$fallback_policy <- "error"
    y$groups <- character()
    if (!identical(x$session, y$session)) ibex_refuse_verb(verb, "requires both tables in one Ibex session.")
    if (!is.null(x$time_index) || !is.null(y$time_index)) ibex_refuse_verb(verb, "does not take a TimeFrame.")
    if (!all(columns %in% y$schema$names) || !all(columns %in% x$schema$names)) {
        ibex_refuse_verb(verb, "requires that `x` has the columns of `y`.")
    }
    for (name in columns) {
        at <- match(name, x$schema$names)
        from <- match(name, y$schema$names)
        type <- x$schema$types[[at]]
        if (type == "Float64" && y$schema$types[[from]] == "Int64") {
            y <- ibex_set_private_field(y, name, ibex_call("Float64", list(list(kind = "column", name = name))), type)
        } else if (type != y$schema$types[[from]] ||
                   (type == "Timestamp" && !identical(x$schema$timezone[[at]], y$schema$timezone[[from]]))) {
            ibex_refuse_verb(verb, "requires columns of the same types.")
        }
        if (x$schema$categorical[[at]]) {
            own <- ibex_column_levels(x, name)
            other <- ibex_column_levels(y, name)
            if (is.null(own) || is.null(other) ||
                !(identical(own, other) || (!ibex_is_ordered(own) && !ibex_is_ordered(other) && all(other %in% own)))) {
                ibex_refuse_verb(verb, "requires factors in `y` that have no other levels than those in `x`.")
            }
            y$schema$levels[from] <- list(own)
        }
    }
    y
}

# The keys of a rows_*() verb. dplyr takes the first column of `y`, and says so.
ibex_rows_by <- function(by, y) {
    if (!is.null(by) || !length(names(y))) return(by)
    by <- names(y)[[1L]]
    rlang::inform(paste0("Matching, by = \"", by, "\""), class = c("dplyr_message_matching_by", "dplyr_message"))
    by
}

ibex_rows_verb <- function(x, y, by, verb, options, more, build) {
    ibex_assert_live(x)
    by <- ibex_rows_by(by, y)
    ibex_with_fallback(x, verb, function() {
        if (more) ibex_refuse_verb(verb, "supports neither `copy` nor `in_place`.")
        if (!is.character(by) || !length(by) || !is.null(names(by)) || anyDuplicated(by) || !all(by %in% names(x))) {
            ibex_refuse_verb(verb, "requires keys that both tables have.")
        }
        host <- if (is.data.frame(y)) y
        # A group is no more than a column here, and may change.
        groups <- x$groups
        x$groups <- character()
        out <- ibex_compose(x, function(x) build(x, by, host))
        out$groups <- groups
        out
    }, function(local) {
        right <- if (inherits(y, "ibex_tbl")) collect(y) else y
        rlang::inject(getExportedValue("dplyr", verb)(local, right, by = by, !!!options))
    })
}

# `x` with `change(old, new, found)` for each column that `y` holds beside the
# keys. `unmatched = "error"` makes a promise of it, checked by the join.
ibex_rows_changed <- function(x, y, by, host, unmatched, verb, change) {
    y <- ibex_rows_table(x, y, verb)
    if (!all(by %in% y$schema$names)) ibex_refuse_verb(verb, "requires keys that both tables have.")
    if (!ibex_join_unique_right(y, by, if (all(by %in% names(host))) host, "equal")) {
        ibex_refuse_verb(verb, "requires that no key in `y` repeats.")
    }
    columns <- x$schema$names
    values <- setdiff(y$schema$names, by)
    occupied <- c(ibex_plan_names(x), ibex_plan_names(y))
    private <- setdiff(sprintf("__ibex_rows_%04d", seq_len(length(occupied) + length(values) + 1L)), occupied)
    found <- private[[1L]]
    new <- private[seq_along(values) + 1L]
    if (length(values)) y <- dplyr::rename(y, !!!rlang::set_names(values, new))
    y <- ibex_add_private_field(y, found, "true", "Bool")
    x <- ibex_join_within(x, y, "left", by, unmatched)
    fields <- Map(function(name, new) {
        rlang::new_quosure(change(rlang::expr(.data[[!!name]]), rlang::expr(.data[[!!new]]),
                                  rlang::expr(!is.na(.data[[!!found]]))), baseenv())
    }, values, new)
    if (length(fields)) x <- dplyr::mutate(x, !!!fields)
    dplyr::select(x, tidyselect::all_of(columns))
}

ibex_rows_replace <- function(old, new, found) rlang::expr(dplyr::if_else(!!found, !!new, !!old))

# The rows of `y` below those of `x`, with NA in the columns that `y` lacks.
ibex_rows_added <- function(x, y, verb) {
    y <- ibex_rows_table(x, y, verb)
    absent <- setdiff(x$schema$names, y$schema$names)
    for (name in absent) {
        at <- match(name, x$schema$names)
        type <- x$schema$types[[at]]
        state <- ibex_state(y)
        code <- if (type == "Categorical") {
            ibex_call("__ibex_list_get", list(ibex_capture_series(state, as.vector(x$schema$levels[[at]])),
                                              ibex_typed_null("Int64")))
        } else {
            ibex_typed_null(type)
        }
        y <- ibex_add_private_field(y, name, code, type, scalars = state$scalars, zone = x$schema$timezone[[at]])
        if (type == "Categorical") y$schema$levels[[length(y$schema$names)]] <- x$schema$levels[[at]]
    }
    levels <- x$schema$levels
    out <- ibex_append_rows(x, y)
    out$schema$levels <- levels
    out
}

ibex_typed_null <- function(type) {
    value <- switch(type, Int64 = "0", Float64 = "0.0", Bool = "true", String = "\"\"", Date = "date\"1970-01-01\"",
                    Timestamp = "timestamp\"1970-01-01T00:00:00\"",
                    ibex_unsupported(paste("No missing value of type", type)))
    ibex_fragment("(case { (cumsum(1) < 0) => ", value, ", else => null })")
}

rows_update.ibex_tbl <- function(x, y, by = NULL, ..., unmatched = c("error", "ignore"), copy = FALSE, in_place = FALSE) {
    unmatched <- rlang::arg_match(unmatched)
    ibex_rows_verb(x, y, by, "rows_update", list(..., unmatched = unmatched, copy = copy, in_place = in_place),
                   ...length() || !isFALSE(copy) || !isFALSE(in_place), function(x, by, host) {
        ibex_rows_changed(x, y, by, host, if (unmatched == "error") "error" else "drop", "rows_update", ibex_rows_replace)
    })
}

rows_patch.ibex_tbl <- function(x, y, by = NULL, ..., unmatched = c("error", "ignore"), copy = FALSE, in_place = FALSE) {
    unmatched <- rlang::arg_match(unmatched)
    ibex_rows_verb(x, y, by, "rows_patch", list(..., unmatched = unmatched, copy = copy, in_place = in_place),
                   ...length() || !isFALSE(copy) || !isFALSE(in_place), function(x, by, host) {
        ibex_rows_changed(x, y, by, host, if (unmatched == "error") "error" else "drop", "rows_patch",
                          function(old, new, found) rlang::expr(dplyr::if_else(!!found, dplyr::coalesce(!!old, !!new), !!old)))
    })
}

rows_upsert.ibex_tbl <- function(x, y, by = NULL, ..., copy = FALSE, in_place = FALSE) {
    ibex_rows_verb(x, y, by, "rows_upsert", list(..., copy = copy, in_place = in_place),
                   ...length() || !isFALSE(copy) || !isFALSE(in_place), function(x, by, host) {
        added <- dplyr::anti_join(ibex_rows_table(x, y, "rows_upsert"), x, by = by, na_matches = "na")
        ibex_rows_added(ibex_rows_changed(x, y, by, host, "drop", "rows_upsert", ibex_rows_replace), added, "rows_upsert")
    })
}

rows_insert.ibex_tbl <- function(x, y, by = NULL, ..., conflict = c("error", "ignore"), copy = FALSE, in_place = FALSE) {
    conflict <- rlang::arg_match(conflict)
    ibex_rows_verb(x, y, by, "rows_insert", list(..., conflict = conflict, copy = copy, in_place = in_place),
                   ...length() || !isFALSE(copy) || !isFALSE(in_place), function(x, by, host) {
        y <- ibex_rows_table(x, y, "rows_insert")
        if (conflict == "ignore") {
            return(ibex_rows_added(x, dplyr::anti_join(y, x, by = by, na_matches = "na"), "rows_insert"))
        }
        # The keys that `x` has already, of which there should be none: a row that
        # gets as far as the filter stops the query.
        present <- dplyr::semi_join(y, x, by = by, na_matches = "na")
        stop <- "(case { false => true, else => panic(\"`y` can't contain keys that already exist in `x`.\") })"
        present <- ibex_append_step(present, list(kind = "filter", predicates = list(stop)))
        out <- ibex_rows_added(x, y, "rows_insert")
        rows <- out$schema$rows
        out <- ibex_rows_added(out, present, "rows_insert")
        out$schema$rows <- rows
        out
    })
}

rows_append.ibex_tbl <- function(x, y, ..., copy = FALSE, in_place = FALSE) {
    replay <- function(local) {
        dplyr::rows_append(local, if (inherits(y, "ibex_tbl")) collect(y) else y, ..., copy = copy, in_place = in_place)
    }
    ibex_with_fallback(x, "rows_append", function() {
        if (...length() || !isFALSE(copy) || !isFALSE(in_place)) {
            ibex_refuse_verb("rows_append", "supports neither `copy` nor `in_place`.")
        }
        ibex_compose(x, function(x) ibex_rows_added(x, y, "rows_append"))
    }, replay)
}

rows_delete.ibex_tbl <- function(x, y, by = NULL, ..., unmatched = c("error", "ignore"), copy = FALSE, in_place = FALSE) {
    unmatched <- rlang::arg_match(unmatched)
    ibex_rows_verb(x, y, by, "rows_delete", list(..., unmatched = unmatched, copy = copy, in_place = in_place),
                   ...length() || !isFALSE(copy) || !isFALSE(in_place), function(x, by, host) {
        if (!all(by %in% names(y))) ibex_refuse_verb("rows_delete", "requires keys that both tables have.")
        extra <- setdiff(names(y), by)
        keys <- ibex_rows_table(x, y, "rows_delete", by)
        keys <- dplyr::distinct(dplyr::select(keys, tidyselect::all_of(by)))
        if (length(extra)) {
            rlang::inform(paste0("Ignoring extra `y` columns: ", paste(extra, collapse = ", ")),
                          class = c("dplyr_message_delete_extra_cols", "dplyr_message"))
        }
        if (unmatched == "ignore") return(dplyr::anti_join(x, keys, by = by, na_matches = "na"))
        found <- setdiff(sprintf("__ibex_rows_%04d", 1:1000), c(ibex_plan_names(x), ibex_plan_names(keys)))[[1L]]
        keys <- ibex_add_private_field(keys, found, "true", "Bool")
        out <- ibex_join_within(x, keys, "left", by, "error")
        out <- dplyr::filter(out, is.na(.data[[!!found]]))
        ibex_without_column(out, found)
    })
}

# ---- tidyr -------------------------------------------------------------------

# The combinations of the values in `dots`, as tidyr's expand() has them, with
# the first changing slowest. Text is in the order of arrange(), where tidyr
# follows the language of the session.
ibex_expand_values <- function(data, dots, verb) {
    if (length(data$groups)) ibex_refuse_verb(verb, "does not take a grouped table.")
    if (!is.null(data$time_index)) ibex_refuse_verb(verb, "does not take a TimeFrame.")
    if (!length(dots)) ibex_refuse_verb(verb, "requires columns.")
    column <- function(expr) {
        name <- if (is.symbol(expr)) as.character(expr) else {
            if (is.call(expr) && length(expr) == 3L && identical(expr[[2L]], quote(.data)) &&
                (identical(expr[[1L]], quote(`$`)) || identical(expr[[1L]], quote(`[[`)))) as.character(expr[[3L]])
        }
        if (!is.null(name) && name %in% data$schema$names) name
    }
    taken <- character()
    tables <- lapply(seq_along(dots), function(k) {
        expr <- rlang::quo_get_expr(dots[[k]])
        env <- rlang::quo_get_env(dots[[k]])
        given <- names(dots)[[k]]
        name <- column(expr)
        nested <- is.call(expr) && identical(tryCatch(eval(expr[[1L]], env), error = function(e) NULL), tidyr::nesting)
        out <- if (nested) {
            inner <- as.list(expr)[-1L]
            names <- lapply(inner, column)
            if (nzchar(given) || !length(inner) || any(nzchar(names(inner) %||% "")) ||
                any(vapply(names, is.null, logical(1))) || anyDuplicated(names)) {
                ibex_refuse_verb(verb, "supports nesting() of columns only.")
            }
            names <- unlist(names)
            unique <- dplyr::distinct(dplyr::select(data, tidyselect::all_of(names)))
            dplyr::arrange(unique, !!!rlang::syms(names))
        } else if (!is.null(name)) {
            if (name %in% taken) ibex_refuse_verb(verb, "does not support a column that replaces another.")
            ibex_sorted_values(data, name, if (nzchar(given)) given else name)
        } else {
            used <- intersect(all.vars(expr), c(data$schema$names, ".data"))
            value <- if (any(all.vars(expr) %in% taken)) NULL else if (length(used)) {
                ibex_evaluate_columns(data, dots[[k]], used)
            } else {
                ibex_constant_value(expr, env, data, ibex_state(data))
            }
            if (!nzchar(given) || !is.atomic(value) || !length(value) || !is.null(dim(value))) {
                ibex_refuse_verb(verb, "requires columns, or other values with a name.")
            }
            ibex_tbl(tidyr::crossing(!!given := value), session = data$session, fallback = "error")
        }
        new <- out$schema$names
        if (any(new %in% taken)) ibex_refuse_verb(verb, "requires each name once.")
        taken <<- c(taken, new)
        out
    })
    Reduce(function(x, y) dplyr::cross_join(x, y), tables)
}

# The value of `quo` in R, of the columns `used`. How many values there are, only
# the data tells, so this runs the plan for those columns.
ibex_evaluate_columns <- function(data, quo, used) {
    if (".data" %in% used) used <- data$schema$names
    columns <- dplyr::select(data, tidyselect::all_of(used))
    # A range or a sequence is the same without the rows that repeat.
    ranges <- list(`(` = base::`(`, min = base::min, max = base::max, range = base::range, full_seq = tidyr::full_seq)
    plain <- function(expr) {
        if (!is.call(expr)) return(TRUE)
        head <- tryCatch(eval(expr[[1L]], rlang::quo_get_env(quo)), error = function(e) NULL)
        same <- any(vapply(ranges, identical, logical(1), head))
        if (!same && (identical(head, base::seq) || identical(head, base::`:`))) {
            # seq(x) of a column counts its rows.
            same <- !any(vapply(as.list(expr)[-1L], function(arg) is.symbol(arg) && as.character(arg) %in% used, logical(1)))
        }
        same && all(vapply(as.list(expr)[-1L], plain, logical(1)))
    }
    if (plain(rlang::quo_get_expr(quo))) columns <- dplyr::distinct(columns)
    tryCatch(rlang::eval_tidy(quo, collect(columns)), error = function(e) NULL)
}

# The values of a column in order. A factor has all of its levels, used or not.
ibex_sorted_values <- function(data, name, as) {
    x <- dplyr::select(data, !!as := tidyselect::all_of(name))
    levels <- ibex_column_levels(x, as)
    if (x$schema$categorical[[1L]] && is.null(levels)) ibex_unsupported("The levels of a factor are not known.")
    if (is.null(levels)) return(dplyr::arrange(dplyr::distinct(x), !!rlang::sym(as)))
    all <- factor(as.vector(levels), as.vector(levels), ordered = ibex_is_ordered(levels))
    all <- ibex_tbl(tibble::tibble(!!as := all), session = data$session, fallback = "error")
    ibex_append_rows(all, dplyr::distinct(dplyr::filter(x, is.na(.data[[!!as]]))))
}

expand.ibex_tbl <- function(data, ..., .name_repair = "check_unique") {
    dots <- rlang::enquos(...)
    ibex_with_fallback(data, "expand", function() {
        if (!identical(.name_repair, "check_unique")) ibex_refuse_verb("expand", "does not support `.name_repair`.")
        ibex_compose(data, function(x) ibex_expand_values(x, dots, "expand"))
    }, function(local) tidyr::expand(local, !!!dots, .name_repair = .name_repair))
}

complete.ibex_tbl <- function(data, ..., fill = list(), explicit = TRUE) {
    dots <- rlang::enquos(...)
    ibex_with_fallback(data, "complete", function() {
        if (!isTRUE(explicit)) ibex_refuse_verb("complete", "requires `explicit = TRUE`.")
        ibex_compose(data, function(x) {
            all <- ibex_expand_values(x, dots, "complete")
            by <- all$schema$names
            if (!all(by %in% x$schema$names)) ibex_refuse_verb("complete", "requires names of columns.")
            # The combinations are distinct, so this is their order.
            out <- ibex_join_within(all, x, "full", by)
            if (length(fill)) tidyr::replace_na(out, fill) else out
        })
    }, function(local) tidyr::complete(local, !!!dots, fill = fill, explicit = explicit))
}

drop_na.ibex_tbl <- function(data, ...) {
    dots <- rlang::enquos(...)
    ibex_with_fallback(data, "drop_na", function() {
        names <- if (length(dots)) ibex_selected_names(data, dots) else data$schema$names
        if (!length(names)) return(data)
        present <- lapply(names, function(name) rlang::new_quosure(rlang::expr(!is.na(.data[[!!name]])), baseenv()))
        ibex_compose(data, function(x) dplyr::filter(x, !!!present))
    }, function(local) tidyr::drop_na(local, !!!dots))
}

replace_na.ibex_tbl <- function(data, replace = list(), ...) {
    replay <- function(local) tidyr::replace_na(local, replace, ...)
    ibex_with_fallback(data, "replace_na", function() {
        if (!rlang::is_list(replace) || ...length()) ibex_refuse_verb("replace_na", "requires a list of values.")
        names <- intersect(names(replace), data$schema$names)
        if (!length(names)) return(data)
        if (any(data$schema$categorical[match(names, data$schema$names)])) {
            ibex_refuse_verb("replace_na", "does not support factors.")
        }
        # tidyr checks each value, and gives it the type of its column.
        missing <- tibble::as_tibble(lapply(ibex_schema_proxy(data)[names], function(column) column[NA_integer_]))
        values <- tryCatch(tidyr::replace_na(missing, replace[names]), error = function(e) {
            ibex_refuse_verb("replace_na", "requires one value of the type of each column.")
        })
        values <- values[!vapply(values, is.na, logical(1))]
        if (!length(values)) return(data)
        fields <- Map(function(name, value) {
            rlang::new_quosure(rlang::expr(dplyr::coalesce(.data[[!!name]], !!value)), baseenv())
        }, names(values), as.list(values))
        ibex_compose(data, function(x) dplyr::mutate(x, !!!fields))
    }, replay)
}

fill.ibex_tbl <- function(data, ..., .by = NULL, .direction = c("down", "up", "downup", "updown")) {
    dots <- rlang::enquos(...)
    by <- rlang::enquo(.by)
    .direction <- rlang::arg_match(.direction)
    replay <- function(local) {
        if (rlang::quo_is_null(by)) tidyr::fill(local, !!!dots, .direction = .direction)
        else tidyr::fill(local, !!!dots, .by = !!by, .direction = .direction)
    }
    ibex_with_fallback(data, "fill", function() {
        groups <- ibex_resolve_by(data, by) %||% data$groups
        names <- ibex_selected_names(data, dots)
        if (!length(names)) return(data)
        if (any(names %in% c(groups, data$time_index))) {
            ibex_refuse_verb("fill", "cannot fill a grouping column or a time index.")
        }
        steps <- switch(.direction, down = "fill_forward", up = "fill_backward",
                        downup = c("fill_forward", "fill_backward"), updown = c("fill_backward", "fill_forward"))
        fields <- Map(function(name, type) {
            column <- list(kind = "column", name = name)
            # tidyr fills a NaN as well, and leaves it where there is nothing to fill it with.
            source <- if (type == "Float64") ibex_call("null_if_nan", list(column)) else column
            filled <- lapply(steps, function(step) ibex_call(step, list(source)))
            if (type == "Float64") filled <- c(filled, list(column))
            list(name = name, code = if (length(filled) > 1L) ibex_call("coalesce", filled) else filled[[1L]])
        }, names, ibex_column_types(data, names))
        ordering <- if (!any(names %in% data$ordering$name)) data$ordering
        ibex_append_step(data, list(kind = "update", fields = unname(fields), groups = groups), ordering = ordering)
    }, replay)
}

unite.ibex_tbl <- function(data, col, ..., sep = "_", remove = TRUE, na.rm = FALSE) {
    dots <- rlang::enquos(...)
    if (missing(col)) rlang::abort("`col` is absent but must be supplied.")
    col <- rlang::as_string(rlang::ensym(col))
    replay <- function(local) tidyr::unite(local, !!col, !!!dots, sep = sep, remove = remove, na.rm = na.rm)
    ibex_with_fallback(data, "unite", function() {
        if (!identical(na.rm, FALSE) || !(isTRUE(remove) || identical(remove, FALSE)) || !rlang::is_string(sep)) {
            ibex_refuse_verb("unite", "requires one separator and `na.rm = FALSE`.")
        }
        names <- if (length(dots)) ibex_selected_names(data, dots) else data$schema$names
        if (!length(names) || col %in% data$schema$names ||
            (remove && any(names %in% c(data$groups, data$time_index)))) {
            ibex_refuse_verb("unite", "requires a new name, and columns that are not grouped by.")
        }
        columns <- lapply(names, function(name) rlang::expr(.data[[!!name]]))
        # It goes where the first of them is in the table.
        first <- min(match(names, data$schema$names))
        text <- rlang::new_quosure(rlang::expr(base::paste(!!!columns, sep = !!sep)), baseenv())
        ibex_compose(data, function(x) {
            out <- dplyr::mutate(x, !!col := !!text, .before = !!first)
            if (remove) ibex_without_column(out, names) else out
        })
    }, replay)
}

pivot_longer.ibex_tbl <- function(data, cols, ..., names_to = "name", values_to = "value", values_drop_na = FALSE) {
    cols <- rlang::enquo(cols)
    replay <- function(local) {
        tidyr::pivot_longer(local, !!cols, ..., names_to = names_to, values_to = values_to,
                            values_drop_na = values_drop_na)
    }
    ibex_with_fallback(data, "pivot_longer", function() {
        if (...length() || !rlang::is_string(names_to) || !rlang::is_string(values_to) || names_to == ".value" ||
            !(isTRUE(values_drop_na) || identical(values_drop_na, FALSE))) {
            ibex_refuse_verb("pivot_longer", "supports `names_to` and `values_to` of one name, and `values_drop_na`.")
        }
        if (!is.null(data$time_index)) ibex_refuse_verb("pivot_longer", "does not take a TimeFrame.")
        names <- ibex_selected_names(data, list(cols))
        kept <- setdiff(data$schema$names, names)
        # The names that Ibex gives the two columns first.
        melted <- c("variable", "value")
        output <- c(kept, names_to, values_to)
        if (!length(names) || anyDuplicated(output) || any(kept %in% melted)) {
            ibex_refuse_verb("pivot_longer", "requires columns to pivot, and new names for the result.")
        }
        position <- match(names, data$schema$names)
        types <- unique(data$schema$types[position])
        zones <- unique(data$schema$timezone[position])
        numbers <- setequal(types, c("Int64", "Float64"))
        if (any(data$schema$categorical[position]) || !(length(types) == 1L || numbers) ||
            (identical(types, "Timestamp") && length(zones) != 1L)) {
            ibex_refuse_verb("pivot_longer", "requires columns of one type, and no factors.")
        }
        ibex_compose(data, function(x) {
            # Ibex takes them in the order of the table, tidyr in that of `cols`.
            fields <- lapply(c(kept, names), function(name) {
                code <- ibex_quote_identifier(name)
                whole <- numbers && name %in% names && ibex_column_types(x, name) == "Int64"
                list(name = name, code = if (whole) ibex_call("Float64", list(code)) else code)
            })
            order <- match(c(kept, names), x$schema$names)
            schema <- lapply(x$schema[ibex_schema_columns], `[`, order)
            if (numbers) schema$types[-seq_along(kept)] <- "Float64"
            schema$rows <- x$schema$rows
            if (numbers || !identical(schema$names, x$schema$names)) {
                x <- ibex_append_step(x, list(kind = "project", fields = fields), schema = schema,
                                      groups = character(), ordering = NULL)
            }
            first <- seq_along(kept)
            long <- list(
                names = c(kept, melted), types = c(schema$types[first], "String", schema$types[[length(kept) + 1L]]),
                categorical = c(schema$categorical[first], FALSE, FALSE),
                timezone = c(schema$timezone[first], NA_character_, schema$timezone[[length(kept) + 1L]]),
                levels = c(schema$levels[first], list(NULL, NULL)),
                rows = schema$rows * length(names)
            )
            out <- ibex_append_step(x, list(kind = "melt", names = kept), schema = long,
                                    groups = intersect(data$groups, kept), ordering = NULL)
            # Ibex has the names as a categorical column, tidyr as text.
            named <- out$schema
            named$names <- output
            columns <- lapply(c(kept, melted), function(name) list(kind = "column", name = name))
            columns[[length(kept) + 1L]] <- ibex_call("String", list(columns[[length(kept) + 1L]]))
            out <- ibex_append_step(out, list(kind = "project", fields = Map(function(name, code) {
                list(name = name, code = code)
            }, output, columns)), schema = named)
            if (values_drop_na) out <- rlang::inject(drop_na.ibex_tbl(out, tidyselect::all_of(!!values_to)))
            out
        })
    }, replay)
}

# `x` without its groups, and with the number that `keys` gives the names in its
# columns `from`, as text.
ibex_pivot_key <- function(x, keys, from, key) {
    keys[[key]] <- as.character(seq_len(nrow(keys)))
    ibex_join_within(x, keys, "left", from)
}

pivot_wider.ibex_tbl <- function(data, ..., id_cols = NULL, names_from = name, names_prefix = "", names_sep = "_",
                                 names_glue = NULL, names_sort = FALSE, values_from = value, values_fill = NULL) {
    name <- value <- NULL
    id_cols <- rlang::enquo(id_cols)
    names_from <- rlang::enquo(names_from)
    values_from <- rlang::enquo(values_from)
    if (rlang::quo_is_symbol(names_from, "name")) names_from <- rlang::quo(tidyselect::all_of("name"))
    if (rlang::quo_is_symbol(values_from, "value")) values_from <- rlang::quo(tidyselect::all_of("value"))
    naming <- list(names_prefix = names_prefix, names_sep = names_sep, names_glue = names_glue, names_sort = names_sort)
    replay <- function(local) {
        ids <- if (!rlang::quo_is_null(id_cols)) list(id_cols = id_cols)
        rlang::inject(tidyr::pivot_wider(local, ..., !!!ids, names_from = !!names_from, values_from = !!values_from,
                                         values_fill = values_fill, !!!naming))
    }
    ibex_with_fallback(data, "pivot_wider", function() {
        refuse <- function(problem) ibex_refuse_verb("pivot_wider", problem)
        if (...length()) refuse("supports neither `values_fn` nor the arguments that expand or report columns.")
        if (!is.null(data$time_index)) refuse("does not take a TimeFrame.")
        from <- ibex_selected_names(data, list(names_from))
        values <- ibex_selected_names(data, list(values_from))
        rest <- setdiff(data$schema$names, c(from, values))
        ids <- if (rlang::quo_is_null(id_cols)) rest else ibex_selected_names(data, list(id_cols))
        if (!length(from) || !length(values) || !length(ids) || any(ids %in% c(from, values)) || any(from %in% values)) {
            refuse("requires columns for the names, the values and the rows.")
        }
        groups <- data$groups
        data$groups <- character()
        ibex_compose(data, function(x) {
            x <- dplyr::select(x, tidyselect::all_of(c(ids, from, values)))
            # The names are in the data, so this asks for them at once. With them
            # comes whether a cell has several values: tidyr makes a list of those.
            size <- ibex_private_name(x)
            cells <- dplyr::summarise(dplyr::group_by(x, dplyr::pick(tidyselect::all_of(c(ids, from)))),
                                      !!size := dplyr::n(), .groups = "drop")
            if (isTRUE(collect(dplyr::summarise(cells, several = any(.data[[!!size]] > 1L)))$several)) {
                refuse("requires one value for each row and name.")
            }
            keys <- collect(dplyr::distinct(x, dplyr::pick(tidyselect::all_of(from))))
            if (!nrow(keys)) refuse("requires rows.")
            cast <- keys
            cast[values] <- NA
            spec <- rlang::inject(tidyr::build_wider_spec(
                cast, names_from = tidyselect::all_of(!!from), values_from = tidyselect::all_of(!!values), !!!naming
            ))
            if (anyDuplicated(c(ids, spec$.name))) refuse("requires names that differ.")
            key <- ibex_private_name(x)
            x <- ibex_pivot_key(x, keys, from, key)
            # The key of each new column. A join by the names has NA and NaN right.
            number <- keys
            number[[key]] <- as.character(seq_len(nrow(keys)))
            spec[[key]] <- dplyr::left_join(spec[from], number, by = from)[[key]]
            if (any(ids %in% spec[[key]])) refuse("cannot tell the new columns from the others.")
            wide <- NULL
            for (value in values) {
                at <- which(spec$.value == value)
                of <- match(value, x$schema$names)
                schema <- lapply(x$schema[ibex_schema_columns], `[`, c(match(ids, x$schema$names), rep(of, length(at))))
                schema$names <- c(ids, spec[[key]][at])
                schema$rows <- NA_real_
                one <- ibex_append_step(x, list(kind = "dcast", names = ids, key = key, value = value), schema = schema,
                                        ordering = NULL)
                state <- ibex_state(one)
                fill <- if (is.list(values_fill)) values_fill[[value]] else values_fill
                if (!is.null(fill)) {
                    whole <- schema$types[[length(ids) + 1L]] == "Int64" && is.numeric(fill) && isTRUE(fill == trunc(fill))
                    if (whole) fill <- as.integer(fill)
                    decimal <- schema$types[[length(ids) + 1L]] == "Float64" && is.numeric(fill)
                    if (decimal) fill <- as.double(fill)
                    known <- whole || decimal || (rlang::is_string(fill) && schema$types[[length(ids) + 1L]] == "String") ||
                        (rlang::is_bool(fill) && schema$types[[length(ids) + 1L]] == "Bool")
                    if (!known || length(fill) != 1L || is.na(fill)) refuse("fills with one value of the type of the column.")
                    # A cell that holds NA is no empty one.
                    if (isTRUE(collect(dplyr::summarise(x, gap = any(is.na(.data[[!!value]]))))$gap)) {
                        refuse("fills only where no value is NA.")
                    }
                    fill <- ibex_capture_scalar(state, fill, NULL)$code
                }
                name <- c(ids, spec$.name[at])
                fields <- lapply(seq_along(name), function(i) {
                    code <- ibex_quote_identifier(schema$names[[i]])
                    if (i > length(ids) && !is.null(fill)) code <- ibex_call("coalesce", list(code, fill))
                    list(name = name[[i]], code = code)
                })
                schema$names <- name
                one <- ibex_append_step(one, list(kind = "project", fields = fields), schema = schema,
                                        scalars = state$scalars)
                wide <- if (is.null(wide)) one else ibex_join_within(wide, one, "left", ids)
            }
            out <- dplyr::select(wide, tidyselect::all_of(c(ids, spec$.name)))
            out$groups <- intersect(groups, ids)
            out
        })
    }, replay)
}

# The older pair, whose rows come in another order: gather() has one column after the
# other, and spread() sorts them.
gather.ibex_tbl <- function(data, key = "key", value = "value", ..., na.rm = FALSE, convert = FALSE,
                            factor_key = FALSE) {
    key <- rlang::as_string(rlang::ensym(key))
    value <- rlang::as_string(rlang::ensym(value))
    dots <- rlang::enquos(...)
    replay <- function(local) {
        tidyr::gather(local, !!key, !!value, !!!dots, na.rm = na.rm, convert = convert, factor_key = factor_key)
    }
    ibex_with_fallback(data, "gather", function() {
        if (!rlang::is_bool(na.rm) || !identical(convert, FALSE) || !rlang::is_bool(factor_key)) {
            ibex_refuse_verb("gather", "requires `convert = FALSE`.")
        }
        names <- if (length(dots)) ibex_selected_names(data, dots) else setdiff(data$schema$names, c(key, value))
        if (!length(names)) return(data)
        ibex_compose(data, function(x) {
            long <- tidyr::pivot_longer(x, tidyselect::all_of(names), names_to = key, values_to = value,
                                        values_drop_na = na.rm)
            place <- ibex_private_name(long)
            state <- ibex_state(long)
            code <- ibex_call("index_in", list(list(kind = "column", name = key), ibex_capture_series(state, names)))
            long <- ibex_add_private_field(long, place, code, "Int64", scalars = state$scalars)
            out <- ibex_without_column(dplyr::arrange(long, !!rlang::sym(place)), place)
            if (factor_key) out <- dplyr::mutate(out, !!key := factor(.data[[!!key]], levels = !!names))
            out
        })
    }, replay)
}

spread.ibex_tbl <- function(data, key, value, fill = NA, convert = FALSE, drop = TRUE, sep = NULL) {
    key <- rlang::enquo(key)
    value <- rlang::enquo(value)
    replay <- function(local) {
        tidyr::spread(local, !!key, !!value, fill = fill, convert = convert, drop = drop, sep = sep)
    }
    ibex_with_fallback(data, "spread", function() {
        if (!identical(convert, FALSE) || !isTRUE(drop) || length(fill) != 1L || !(is.null(sep) || rlang::is_string(sep))) {
            ibex_refuse_verb("spread", "requires `convert = FALSE`, `drop = TRUE` and one value for `fill`.")
        }
        key <- tidyselect::vars_pull(data$schema$names, !!key)
        value <- tidyselect::vars_pull(data$schema$names, !!value)
        ids <- setdiff(data$schema$names, c(key, value))
        ibex_compose(data, function(x) {
            # The names of the new columns are in the data, so this asks for them at once.
            groups <- x$groups
            x$groups <- character()
            keys <- collect(dplyr::distinct(x, dplyr::pick(tidyselect::all_of(key))))[[key]]
            if (anyNA(keys)) ibex_refuse_verb("spread", "requires a key without missing values.")
            prefix <- if (!is.null(sep)) paste0(key, sep) else ""
            columns <- paste0(prefix, as.character(sort(keys)))
            wide <- tidyr::pivot_wider(x, names_from = tidyselect::all_of(key), values_from = tidyselect::all_of(value),
                                       names_prefix = prefix)
            if (!setequal(wide$schema$names, c(ids, columns))) ibex_refuse_verb("spread", "cannot name the new columns.")
            # Here `fill` also stands in for a value that is missing in the data.
            if (!is.na(fill)) {
                wide <- tidyr::replace_na(wide, stats::setNames(rep(list(fill), length(columns)), columns))
            }
            wide <- dplyr::arrange(wide, dplyr::pick(tidyselect::all_of(ids)))
            out <- dplyr::select(wide, tidyselect::all_of(c(ids, columns)))
            out$groups <- intersect(groups, ids)
            out
        })
    }, replay)
}

# ---- Text into columns -------------------------------------------------------

# `data` with new columns in the place of `col`, or after it. `build(x, text, state)`
# has the code of each, from the name of a column that holds the text of `col`.
ibex_split_column <- function(verb, data, col, into, remove, convert, build) {
    if (!is.character(into) || !identical(convert, FALSE) || !rlang::is_bool(remove)) {
        ibex_refuse_verb(verb, "requires names for the columns, and `convert = FALSE`.")
    }
    others <- if (remove) setdiff(data$schema$names, col) else data$schema$names
    named <- which(!is.na(into))
    if (!length(named) || anyDuplicated(into[named]) || any(into[named] %in% others)) {
        ibex_refuse_verb(verb, "requires new names for the columns.")
    }
    if (remove && col %in% c(data$groups, data$time_index)) {
        ibex_refuse_verb(verb, "cannot remove a grouping column or a time index.")
    }
    ibex_compose(data, function(x) {
        groups <- x$groups
        x$groups <- character()
        text <- ibex_private_name(x)
        x <- dplyr::mutate(x, !!text := as.character(.data[[!!col]]))
        state <- ibex_state(x)
        codes <- build(x, text, state)
        columns <- character()
        for (i in named) {
            columns[[length(columns) + 1L]] <- ibex_private_name(x)
            x <- ibex_add_private_field(x, columns[[length(columns)]], codes[[i]], "String", scalars = state$scalars)
        }
        at <- match(col, data$schema$names)
        before <- data$schema$names[seq_len(at - remove)]
        after <- data$schema$names[-seq_len(at)]
        order <- c(before, columns, after)
        names(order) <- c(before, into[named], after)
        out <- dplyr::select(x, tidyselect::all_of(order))
        out$groups <- groups
        out
    })
}

# Ibex splits at a plain text. The matches of another pattern become this one first,
# which no value may hold.
ibex_split_mark <- "\u001f"

# The regular expression `sep` as Ibex has it, and the `plain` text it stands for, if any.
ibex_split_pattern <- function(verb, sep) {
    found <- ibex_regex_pattern(sep, "perl", "replace")
    if (is.null(found) || !is.null(found$line_end)) {
        ibex_refuse_verb(verb, "cannot be sure that Ibex reads this pattern as R does.")
    }
    list(code = found$code, plain = ibex_regex_plain(sep))
}

ibex_refuse_mark <- function(verb) ibex_refuse_verb(verb, "cannot split text with the character U+001F.")

separate.ibex_tbl <- function(data, col, into, sep = "[^[:alnum:]]+", remove = TRUE, convert = FALSE,
                              extra = "warn", fill = "warn", ...) {
    col <- rlang::enquo(col)
    replay <- function(local) {
        tidyr::separate(local, !!col, into = into, sep = sep, remove = remove, convert = convert, extra = extra,
                        fill = fill, ...)
    }
    ibex_with_fallback(data, "separate", function() {
        refuse <- function(problem) ibex_refuse_verb("separate", problem)
        col <- tidyselect::vars_pull(data$schema$names, !!col)
        if (...length()) refuse("takes no other arguments.")
        n <- length(into)
        if (is.numeric(sep)) {
            # Between characters, counted from the start.
            if (length(sep) != n - 1L || anyNA(sep) || any(sep < 0 | sep != trunc(sep)) || is.unsorted(sep)) {
                refuse("splits at positions from the start, one fewer than the names.")
            }
            return(ibex_split_column("separate", data, col, into, remove, convert, function(x, text, state) {
                from <- c(0, sep)
                size <- c(diff(from), NA)
                lapply(seq_len(n), function(i) {
                    length <- if (i < n) format(size[[i]], scientific = FALSE)
                    ibex_call("substring", c(list(list(kind = "column", name = text), format(from[[i]], scientific = FALSE)), length))
                })
            }))
        }
        if (!rlang::is_string(sep) || is.object(sep) || !nzchar(sep) || !n ||
            !rlang::is_string(extra, c("warn", "merge", "drop")) || !rlang::is_string(fill, c("warn", "left", "right"))) {
            refuse("requires a regular expression or positions, and known values of `extra` and `fill`.")
        }
        found <- ibex_split_pattern("separate", sep)
        plain <- found$plain
        merge <- extra == "merge"
        ibex_split_column("separate", data, col, into, remove, convert, function(x, text, state) {
            capture <- function(value) ibex_capture_scalar(state, enc2utf8(value), NULL)$code
            text <- list(kind = "column", name = text)
            pieces <- ibex_fragment("(", ibex_call("regex_count", list(text, capture(found$code))), " + 1)")
            mark <- ibex_split_mark
            marked <- merge || is.null(plain)
            split <- if (marked) {
                limit <- if (merge) format(n - 1L) else "-1"
                ibex_call("regex_replace", list(text, capture(found$code), capture(mark), limit))
            } else text
            ibex_check_pieces(x, pieces, if (marked) ibex_call("regex_count", list(text, capture(mark))), n,
                              extra == "warn", fill == "warn", state)
            get <- function(i) ibex_call("split_get", list(split, capture(if (marked) mark else plain), i))
            lapply(seq_len(n), function(i) {
                first <- get(format(i - 1L))
                if (fill != "left") return(first)
                last <- get(paste0("(", i - n - 1L, ")"))
                ibex_fragment("(case { ", pieces, " < ", format(n), " => ", last, ", else => ", first, " })")
            })
        })
    }, replay)
}

# Warns as tidyr does of rows with more or fewer than `n` pieces. For that, and to
# see that no value holds the mark, it asks for the data at once.
ibex_check_pieces <- function(x, pieces, marks, n, extra, missing, state) {
    if (!extra && !missing && is.null(marks)) return(invisible())
    count <- ibex_private_name(x)
    x <- ibex_add_private_field(x, count, pieces, "Int64", scalars = state$scalars)
    size <- rlang::expr(.data[[!!count]])
    asked <- list(big = rlang::expr(sum(!!size > !!n, na.rm = TRUE)), small = rlang::expr(sum(!!size < !!n, na.rm = TRUE)))
    if (!is.null(marks)) {
        mark <- ibex_private_name(x)
        x <- ibex_add_private_field(x, mark, marks, "Int64", scalars = state$scalars)
        asked$marked <- rlang::expr(sum(.data[[!!mark]], na.rm = TRUE))
    }
    seen <- collect(dplyr::summarise(x, !!!asked))
    if (!is.null(marks) && isTRUE(seen$marked > 0)) ibex_refuse_mark("separate")
    tell <- function(rows, problem, wrong) {
        row <- ibex_private_name(x)
        x <- ibex_add_private_field(x, row, ibex_call("cumsum", list("1")), "Int64")
        at <- collect(dplyr::select(head(dplyr::filter(x, !!wrong), 21L), tidyselect::all_of(row)))[[1L]]
        if (length(at) > 20L) at <- c(at[1:20], "...")
        rlang::warn(paste0("Expected ", n, " pieces. ", problem, " in ", rows, " rows [", paste(at, collapse = ", "), "]."))
    }
    if (extra && isTRUE(seen$big > 0)) tell(seen$big, "Additional pieces discarded", rlang::expr(!!size > !!n))
    if (missing && isTRUE(seen$small > 0)) tell(seen$small, "Missing pieces filled with `NA`", rlang::expr(!!size < !!n))
}

extract.ibex_tbl <- function(data, col, into, regex = "([[:alnum:]]+)", remove = TRUE, convert = FALSE, ...) {
    col <- rlang::enquo(col)
    replay <- function(local) {
        tidyr::extract(local, !!col, into = into, regex = regex, remove = remove, convert = convert, ...)
    }
    ibex_with_fallback(data, "extract", function() {
        refuse <- function(problem) ibex_refuse_verb("extract", problem)
        col <- tidyselect::vars_pull(data$schema$names, !!col)
        if (...length() || !rlang::is_string(regex) || is.object(regex) || !nzchar(regex)) refuse("requires one regular expression.")
        found <- ibex_regex_pattern(regex, "perl", "extract")
        if (is.null(found)) refuse("cannot be sure that Ibex reads this pattern as R does.")
        if (found$groups - length(found$line_end) != length(into)) refuse("requires a group for each name.")
        ibex_split_column("extract", data, col, into, remove, convert, function(x, text, state) {
            pattern <- ibex_capture_scalar(state, enc2utf8(found$code), NULL)$code
            group <- function(i) ibex_call("regex_extract", list(list(kind = "column", name = text), pattern, format(i)))
            # A group that takes no part in the match is empty in R.
            lapply(seq_along(into), function(i) {
                ibex_fragment("(case { is_null(", group(0L), ") => null, else => ",
                              ibex_call("coalesce", list(group(i), ibex_quote_string(""))), " })")
            })
        })
    }, replay)
}

# ---- Rows several times ------------------------------------------------------

# Each row of `x` as many times as its column `weight` says, in order, with the number
# of the copy in the new column `index`. This asks for the weights that occur, for it
# joins each to that many numbers.
ibex_repeat_rows <- function(verb, x, weight, index) {
    weights <- collect(dplyr::distinct(x, dplyr::pick(tidyselect::all_of(weight))))[[1L]]
    if (anyNA(weights) || any(weights < 0 | weights != trunc(weights))) {
        ibex_refuse_verb(verb, "requires whole weights that are not negative.")
    }
    if (sum(weights) > 1e7) ibex_refuse_verb(verb, "takes weights that add up to at most 10 million.")
    whole <- ibex_private_name(x)
    x <- dplyr::mutate(x, !!whole := as.integer(.data[[!!weight]]))
    weights <- as.integer(weights)
    copies <- stats::setNames(tibble::tibble(rep(weights, weights), sequence(weights)), c(whole, index))
    ibex_join_within(x, ibex_tbl(copies, session = x$session), "inner", whole)
}

uncount.ibex_tbl <- function(data, weights, ..., .remove = TRUE, .id = NULL) {
    weights <- rlang::enquo(weights)
    replay <- function(local) tidyr::uncount(local, !!weights, ..., .remove = .remove, .id = .id)
    ibex_with_fallback(data, "uncount", function() {
        refuse <- function(problem) ibex_refuse_verb("uncount", problem)
        if (...length() || !rlang::is_bool(.remove) || !(is.null(.id) || rlang::is_string(.id))) {
            refuse("requires weights, and one name for `.id`.")
        }
        if (!is.null(data$time_index)) refuse("does not take a TimeFrame.")
        columns <- data$schema$names
        if (.remove && rlang::quo_is_symbol(weights)) columns <- setdiff(columns, rlang::as_name(weights))
        if (any(.id %in% columns) || !all(data$groups %in% columns) || !length(columns)) {
            refuse("requires a new name for `.id`, and keeps the grouping columns.")
        }
        ibex_compose(data, function(x) {
            groups <- x$groups
            weight <- ibex_private_name(x)
            x <- dplyr::mutate(x, !!weight := !!weights)
            x$groups <- character()
            if (!ibex_column_types(x, weight) %in% c("Int64", "Float64")) refuse("requires numbers as weights.")
            copy <- "__ibex_verb_copy"
            out <- ibex_repeat_rows("uncount", x, weight, copy)
            kept <- stats::setNames(c(columns, if (!is.null(.id)) copy), c(columns, .id))
            out <- dplyr::select(out, tidyselect::all_of(kept))
            out$groups <- groups
            out
        })
    }, replay)
}

separate_rows.ibex_tbl <- function(data, ..., sep = "[^[:alnum:].]+", convert = FALSE) {
    dots <- rlang::enquos(...)
    replay <- function(local) tidyr::separate_rows(local, !!!dots, sep = sep, convert = convert)
    ibex_with_fallback(data, "separate_rows", function() {
        refuse <- function(problem) ibex_refuse_verb("separate_rows", problem)
        if (!identical(convert, FALSE) || !rlang::is_string(sep) || is.object(sep) || !nzchar(sep)) {
            refuse("requires a regular expression, and `convert = FALSE`.")
        }
        if (!is.null(data$time_index)) refuse("does not take a TimeFrame.")
        names <- ibex_selected_names(data, dots)
        if (!length(names)) return(data)
        at <- match(names, data$schema$names)
        if (!all(data$schema$types[at] == "String" | data$schema$categorical[at])) refuse("splits text only.")
        found <- ibex_split_pattern("separate_rows", sep)
        ibex_compose(data, function(x) {
            groups <- setdiff(x$groups, names)
            x$groups <- character()
            state <- ibex_state(x)
            capture <- function(value) ibex_capture_scalar(state, enc2utf8(value), NULL)$code
            column <- function(name) list(kind = "column", name = name)
            add <- function(code, type = "Int64") {
                name <- ibex_private_name(x)
                x <<- ibex_add_private_field(x, name, code, type, scalars = state$scalars)
                name
            }
            pattern <- capture(found$code)
            mark <- capture(found$plain %||% ibex_split_mark)
            texts <- counts <- marks <- character()
            for (name in names) {
                text <- ibex_private_name(x)
                x <- dplyr::mutate(x, !!text := as.character(.data[[!!name]]))
                # A missing text is one piece.
                counts[[name]] <- add(ibex_fragment("(", ibex_call("coalesce", list(
                    ibex_call("regex_count", list(column(text), pattern)), "0")), " + 1)"))
                if (is.null(found$plain)) {
                    marks[[name]] <- add(ibex_call("regex_count", list(column(text), mark)))
                    text <- add(ibex_call("regex_replace", list(column(text), pattern, mark, "-1")), "String")
                }
                texts[[name]] <- text
            }
            most <- counts[[1L]]
            if (length(names) > 1L) most <- add(ibex_call("pmax", lapply(unname(counts), column)))
            # Texts of one row have as many pieces, or one that stands beside each.
            wrong <- lapply(if (length(names) > 1L) counts, function(count) {
                rlang::expr(!!rlang::sym(count) != 1L & !!rlang::sym(count) != !!rlang::sym(most))
            })
            wrong <- c(wrong, lapply(marks, function(name) rlang::expr(!!rlang::sym(name) > 0L)))
            for (i in seq_along(wrong)) {
                if (!nrow(collect(head(dplyr::filter(x, !!wrong[[i]]), 1L)))) next
                if (length(wrong) - i < length(marks)) ibex_refuse_mark("separate_rows")
                refuse("requires as many pieces in each text of a row.")
            }
            copy <- "__ibex_verb_copy"
            x <- ibex_repeat_rows("separate_rows", x, most, copy)
            state <- ibex_state(x)
            mark <- capture(found$plain %||% ibex_split_mark)
            pieces <- vapply(names, function(name) {
                piece <- function(i) ibex_call("split_get", list(column(texts[[name]]), mark, i))
                each <- piece(ibex_fragment("(", column(copy), " - 1)"))
                if (length(names) > 1L) {
                    each <- ibex_fragment("(case { ", column(counts[[name]]), " == 1 => ", piece("0"), ", else => ", each, " })")
                }
                add(each, "String")
            }, character(1))
            columns <- data$schema$names
            order <- stats::setNames(columns, columns)
            order[names] <- pieces
            out <- dplyr::select(x, tidyselect::all_of(order))
            out$groups <- groups
            out
        })
    }, replay)
}

# ---- Groups ------------------------------------------------------------------

# The keys of the groups, and how many rows each has.
ibex_count_groups <- function(x, size) {
    if (!length(x$groups)) ibex_refuse_verb("group_keys", "requires groups.")
    counted <- rlang::inject(summarise.ibex_tbl(x, !!size := dplyr::n(), .groups = "drop"))
    counted <- dplyr::group_by(tibble::as_tibble(collect(counted)), dplyr::pick(tidyselect::all_of(x$groups)))
    # In the order of the groups, which dplyr has right for every type.
    dplyr::ungroup(counted)[unlist(dplyr::group_rows(counted)), ]
}

group_keys.ibex_tbl <- function(.tbl, ...) {
    ibex_with_fallback(.tbl, "group_keys", function() {
        if (...length()) ibex_refuse_verb("group_keys", "takes no arguments.")
        size <- ibex_private_name(.tbl)
        counts <- ibex_count_groups(.tbl, size)
        counts[setdiff(names(counts), size)]
    }, function(local) dplyr::group_keys(local, ...))
}

group_size.ibex_tbl <- function(x) {
    ibex_with_fallback(x, "group_size", function() {
        size <- ibex_private_name(x)
        as.integer(ibex_count_groups(x, size)[[size]])
    }, dplyr::group_size)
}

n_groups.ibex_tbl <- function(x) {
    ibex_with_fallback(x, "n_groups", function() nrow(ibex_count_groups(x, ibex_private_name(x))), dplyr::n_groups)
}

# ---- Random rows -------------------------------------------------------------

# Rows drawn at random, `size(n)` of each group of n. R draws their positions, in
# the way and the order that dplyr does, so set.seed() gives the same rows. For
# that the rows are counted at once, and a sample stays the same however often its
# plan runs.
ibex_sample_rows <- function(x, size, replace, weight, by = NULL) {
    original <- x$schema$names
    kept_groups <- x$groups
    ibex_compose(x, function(x) {
        # A name for each helper column, which no other column has.
        occupied <- ibex_plan_names(x)
        private <- setdiff(sprintf("__ibex_sample_%04d", seq_len(length(occupied) + 4L)), occupied)
        group <- private[[1L]]
        position <- private[[2L]]
        draw <- private[[3L]]
        wt <- private[[4L]]
        weighted <- !rlang::quo_is_null(weight)
        if (weighted) {
            x <- if (is.null(by)) rlang::inject(dplyr::mutate(x, !!wt := !!weight))
                 else rlang::inject(dplyr::mutate(x, !!wt := !!weight, .by = tidyselect::all_of(!!by)))
            if (!ibex_column_types(x, wt) %in% c("Int64", "Float64")) {
                ibex_unsupported("Native sampling requires numeric weights.")
            }
        }
        grouped <- length(by %||% x$groups) > 0L
        if (grouped) {
            x <- if (is.null(by)) rlang::inject(dplyr::mutate(x, !!group := dplyr::cur_group_id()))
                 else rlang::inject(dplyr::mutate(x, !!group := dplyr::cur_group_id(), .by = tidyselect::all_of(!!by)))
        }
        x$groups <- character()
        keys <- if (grouped) group
        x <- ibex_add_private_field(x, position, ibex_call("cumsum", list("1")), "Int64", by = keys %||% character())

        weights <- NULL
        if (weighted) {
            columns <- collect(dplyr::select(x, tidyselect::all_of(c(keys, position, wt))))
            columns <- columns[order(if (grouped) columns[[group]] else 0 * columns[[position]], columns[[position]]), ]
            ids <- if (grouped) columns[[group]] else rep(1, nrow(columns))
            weights <- unname(split(columns[[wt]], ids))
            counts <- lengths(weights)
        } else if (grouped) {
            counted <- collect(dplyr::count(x, !!rlang::sym(group), name = position))
            counts <- counted[[position]][order(counted[[group]])]
        } else {
            counts <- collect(dplyr::summarise(x, rows = dplyr::n()))$rows
        }
        drawn <- lapply(seq_along(counts), function(i) {
            wanted <- size(counts[[i]])
            if (wanted == 0) return(integer())
            sample.int(counts[[i]], wanted, replace = replace, prob = weights[[i]])
        })
        # Positions past R's integers are doubles, and those Ibex would not match.
        if (sum(lengths(drawn)) && max(counts) > .Machine$integer.max) {
            ibex_unsupported("Native sampling takes groups of up to 2^31 - 1 rows.")
        }
        picks <- stats::setNames(tibble::tibble(rep(seq_along(drawn), lengths(drawn)),
                                                as.integer(unlist(drawn)), seq_len(sum(lengths(drawn)))),
                                 c(group, position, draw))
        picks <- ibex_tbl(picks[c(keys, position, draw)], session = x$session)
        out <- ibex_join_within(x, picks, "inner", c(keys, position))
        out <- rlang::inject(dplyr::arrange(out, !!rlang::sym(draw)))
        out <- dplyr::select(out, tidyselect::all_of(original))
        out$groups <- kept_groups
        out
    })
}

# A bound for uniform random numbers of `rows` rows, below which at least `wanted`
# of them lie but for a chance of less than 1e-9.
ibex_sample_cutoff <- function(wanted, rows) min(1, (wanted + 8 * sqrt(wanted) + 40) / rows)

# Whether options(ibex.sampling = ) lets Ibex draw the rows, which is faster but
# gives others than dplyr.
ibex_samples_natively <- function() {
    choice <- getOption("ibex.sampling", "dplyr")
    if (!rlang::is_string(choice) || !choice %in% c("dplyr", "ibex")) {
        rlang::abort('The option `ibex.sampling` must be "dplyr" or "ibex".')
    }
    choice == "ibex"
}

# As ibex_sample_rows() without replacement, with the draw in Ibex: each row gets a
# random key, and each group keeps the rows of its lowest keys. With weights the
# key is exponential with the weight as its rate, which gives a row the chance it
# has in sample.int(). `limit(rows)` is the code for the highest place to keep,
# and `size(n)` that number in R.
#
# The sample is made at once, for its plan would draw anew each time it runs. Its
# seed comes from R, so set.seed() repeats it.
ibex_sample_natively <- function(x, size, limit, weight, by = NULL, count = NULL, check = FALSE) {
    original <- x$schema$names
    kept_groups <- x$groups
    ibex_compose(x, function(x) {
        occupied <- ibex_plan_names(x)
        private <- setdiff(sprintf("__ibex_sample_%04d", seq_len(length(occupied) + 5L)), occupied)
        group <- private[[1L]]
        key <- private[[2L]]
        place <- private[[3L]]
        rows <- private[[4L]]
        wt <- private[[5L]]
        column <- function(name) list(kind = "column", name = name)
        add <- function(x, name, value) {
            if (is.null(by)) rlang::inject(dplyr::mutate(x, !!name := !!value))
            else rlang::inject(dplyr::mutate(x, !!name := !!value, .by = tidyselect::all_of(!!by)))
        }
        weighted <- !rlang::quo_is_null(weight)
        if (weighted) {
            x <- add(x, wt, weight)
            if (!ibex_column_types(x, wt) %in% c("Int64", "Float64")) {
                ibex_unsupported("Native sampling requires numeric weights.")
            }
        }
        grouped <- length(by %||% x$groups) > 0L
        if (grouped) x <- add(x, group, quote(dplyr::cur_group_id()))
        x$groups <- character()
        keys <- if (grouped) group else character()

        # Without groups and weights, a cutoff on the key leaves few rows to sort.
        cut <- !grouped && !weighted
        wanted <- NULL
        if (weighted || check || cut) {
            value <- rlang::sym(wt)
            fields <- list(rows = quote(dplyr::n()))
            if (weighted) {
                fields$bad <- rlang::expr(sum(is.na(!!value) | !!value < 0 | !!value == Inf))
                fields$usable <- rlang::expr(sum(!!value > 0, na.rm = TRUE))
            }
            counted <- collect(rlang::inject(dplyr::summarise(x, !!!fields, .by = tidyselect::all_of(!!keys))))
            wanted <- vapply(counted$rows, size, numeric(1))
            if (weighted && any(counted$bad[wanted > 0] > 0)) {
                rlang::abort("Weights must be finite and not negative.", call = NULL)
            }
            if (weighted && any(counted$usable < wanted)) rlang::abort("Too few positive probabilities.", call = NULL)
        }

        random <- ibex_call("rand_uniform", list("0.0", "1.0"))
        if (weighted) random <- ibex_fragment("(0.0 - ", ibex_call("log", list(random)), ") / ", column(wt))
        x <- ibex_add_private_field(x, key, random, "Float64")
        keep <- function(x, ...) {
            schema <- x$schema
            schema$rows <- NA_real_
            ibex_append_step(x, list(kind = "filter", predicates = list(ibex_fragment("(", ..., ")"))), schema = schema)
        }
        number <- function(value) sprintf("%.0f", value)
        draw <- function(cutoff = 1) {
            if (cut) {
                if (cutoff < 1) x <- keep(x, column(key), " < ", sprintf("%.17f", cutoff))
                x <- dplyr::arrange(x, !!rlang::sym(key))
                x <- ibex_add_private_field(x, place, ibex_call("cumsum", list("1")), "Int64")
                x <- keep(x, column(place), " <= ", number(wanted))
            } else if (!grouped && !is.null(count) && count <= 10000) {
                # Ibex keeps the first few rows of an order without sorting the others.
                # For more than about 20,000 of them, ranking all rows is faster.
                x <- dplyr::slice_head(dplyr::arrange(x, !!rlang::sym(key)), n = count)
            } else {
                x <- ibex_add_private_field(x, place, ibex_call("rank", list(column(key), method = "first")), "Int64", by = keys)
                x <- ibex_add_private_field(x, rows, "count()", "Int64", by = keys)
                x <- keep(x, column(place), " <= ", limit(column(rows)))
                x <- dplyr::arrange(x, !!!rlang::syms(c(keys, key)))
            }
            x <- dplyr::select(x, tidyselect::all_of(original))
            session_eval(x$session, sprintf("seed_rng(%d);", sample.int(.Machine$integer.max, 1L)))
            compute(x)
        }
        if (cut) {
            out <- draw(ibex_sample_cutoff(wanted, counted$rows))
            # Too few rows below the cutoff, which says nothing about which: draw anew.
            if (out$schema$rows < wanted) out <- draw()
        } else {
            out <- draw()
        }
        out$groups <- kept_groups
        out
    })
}

ibex_check_replace <- function(verb, replace) {
    if (!isTRUE(replace) && !identical(replace, FALSE)) ibex_refuse_verb(verb, "requires `replace` to be TRUE or FALSE.")
}

slice_sample.ibex_tbl <- function(.data, ..., n, prop, by = NULL, weight_by = NULL, replace = FALSE) {
    by <- rlang::enquo(by)
    weight_by <- rlang::enquo(weight_by)
    n_missing <- missing(n)
    prop_missing <- missing(prop)
    ibex_with_fallback(.data, "slice_sample", function() {
        if (...length()) ibex_refuse_verb("slice_sample", "takes no other arguments.")
        ibex_check_replace("slice_sample", replace)
        if (!n_missing && !prop_missing) ibex_refuse_verb("slice_sample", "takes `n` or `prop`, not both.")
        amount <- if (!prop_missing) prop else if (n_missing) 1L else n
        if (!is.numeric(amount) || is.object(amount) || length(amount) != 1L || !is.finite(amount) ||
            prop_missing && amount != trunc(amount)) {
            ibex_refuse_verb("slice_sample", "requires one number as `n` or `prop`.")
        }
        size <- function(rows) {
            part <- if (prop_missing) amount else amount * rows
            wanted <- if (amount < 0) ceiling(rows + part) else floor(part)
            if (!replace || amount < 0) wanted <- min(wanted, rows)
            max(wanted, 0)
        }
        by_cols <- ibex_resolve_by(.data, by, arg = "by")
        if (replace || !ibex_samples_natively()) return(ibex_sample_rows(.data, size, replace, weight_by, by_cols))
        number <- format(abs(amount), digits = 17, scientific = FALSE)
        if (!grepl(".", number, fixed = TRUE)) number <- paste0(number, ".0")
        limit <- function(rows) {
            part <- if (prop_missing) number else ibex_fragment("floor(", number, " * ", rows, ")")
            # The place is whole, so this rounds as size() does.
            if (amount >= 0) part else if (prop_missing) ibex_fragment(rows, " - ", number)
            else ibex_fragment("ceil(", rows, " - ", number, " * ", rows, ")")
        }
        ibex_sample_natively(.data, size, limit, weight_by, by_cols, count = if (prop_missing && amount >= 0) amount)
    }, function(local) {
        args <- list(...)
        if (!n_missing) args$n <- n
        if (!prop_missing) args$prop <- prop
        rlang::inject(dplyr::slice_sample(local, !!!args, by = !!by, weight_by = !!weight_by, replace = replace))
    })
}

# sample_n() and sample_frac(), whose `size` is one number here.
ibex_sample_size <- function(x, verb, size, replace, ...) {
    if (...length()) ibex_refuse_verb(verb, "takes no other arguments.")
    ibex_check_replace(verb, replace)
    value <- ibex_constant_value(rlang::quo_get_expr(size), rlang::quo_get_env(size), x, ibex_state(x))
    if (!is.numeric(value) || is.object(value) || length(value) != 1L || !is.finite(value) || value < 0) {
        ibex_refuse_verb(verb, "requires one number as `size`.")
    }
    value
}

sample_n.ibex_tbl <- function(tbl, size, replace = FALSE, weight = NULL, .env = NULL, ...) {
    size <- rlang::enquo(size)
    weight <- rlang::enquo(weight)
    run <- function(local) dplyr::sample_n(local, !!size, replace = replace, weight = !!weight, .env = .env, ...)
    ibex_with_fallback(tbl, "sample_n", function() {
        wanted <- ibex_sample_size(tbl, "sample_n", size, replace, ...)
        rows_wanted <- function(rows) {
            if (wanted > rows && !replace) {
                rlang::abort(c(paste0("`size` must be less than or equal to ", rows, " (size of data)."),
                               i = "set `replace = TRUE` to use sampling with replacement."), call = NULL)
            }
            trunc(wanted)
        }
        if (replace || !ibex_samples_natively()) return(ibex_sample_rows(tbl, rows_wanted, replace, weight))
        ibex_sample_natively(tbl, rows_wanted, function(rows) format(trunc(wanted), scientific = FALSE), weight,
                             count = trunc(wanted), check = TRUE)
    }, run)
}

sample_frac.ibex_tbl <- function(tbl, size = 1, replace = FALSE, weight = NULL, .env = NULL, ...) {
    size <- rlang::enquo(size)
    weight <- rlang::enquo(weight)
    run <- function(local) dplyr::sample_frac(local, !!size, replace = replace, weight = !!weight, .env = .env, ...)
    ibex_with_fallback(tbl, "sample_frac", function() {
        part <- ibex_sample_size(tbl, "sample_frac", size, replace, ...)
        # More than all rows is for dplyr to refuse.
        if (part > 1 && !replace) ibex_refuse_verb("sample_frac", "takes at most all rows.")
        if (replace || !ibex_samples_natively()) {
            return(ibex_sample_rows(tbl, function(rows) round(rows * part), replace, weight))
        }
        number <- format(part + 0, digits = 17, scientific = FALSE)
        if (!grepl(".", number, fixed = TRUE)) number <- paste0(number, ".0")
        ibex_sample_natively(tbl, function(rows) round(rows * part), function(rows) {
            ibex_fragment("round(", rows, " * ", number, ", Bankers)")
        }, weight)
    }, run)
}

# ---- Verbs that only local dplyr and tidyr have ------------------------------

ibex_run_locally <- function(x, verb, run) {
    ibex_assert_live(x)
    condition <- list(message = paste0(verb, "()"), whole_verb = TRUE)
    ibex_fallback(x, verb, structure(class = c("ibex_unsupported", "error", "condition"), condition), run)
}

# The method of `package::verb()`, whose first argument is named `data`. It passes
# the others on as they are, for tidy evaluation reads them where they were written.
# (The `...` here is unused; R's compiler wants one around the one in the body.)
ibex_local_verb <- function(package, verb, data, ...) {
    rlang::new_function(
        stats::setNames(rlang::pairlist2(data = , ... = ), c(data, "...")),
        rlang::expr(ibex_run_locally(!!rlang::sym(data), !!verb, function(local) {
            getExportedValue(!!package, !!verb)(local, ...)
        })),
        env = topenv()
    )
}

rowwise.ibex_tbl <- ibex_local_verb("dplyr", "rowwise", "data")
do.ibex_tbl <- ibex_local_verb("dplyr", "do", ".data")
group_split.ibex_tbl <- ibex_local_verb("dplyr", "group_split", ".tbl")
group_map.ibex_tbl <- ibex_local_verb("dplyr", "group_map", ".data")
group_modify.ibex_tbl <- ibex_local_verb("dplyr", "group_modify", ".data")
group_data.ibex_tbl <- ibex_local_verb("dplyr", "group_data", ".data")
group_indices.ibex_tbl <- ibex_local_verb("dplyr", "group_indices", ".data")
