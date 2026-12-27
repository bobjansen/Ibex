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
    ibex_with_fallback(.data, "reframe", function() {
        if (!length(dots)) ibex_refuse_verb("reframe", "requires an expression.")
        ibex_compose(.data, function(x) {
            if (rlang::quo_is_null(by)) dplyr::summarise(x, !!!dots, .groups = "drop")
            else dplyr::summarise(x, !!!dots, .by = !!by)
        })
    }, function(local) dplyr::reframe(local, !!!dots, .by = !!by))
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
    if (!identical(unname(x$schema$types), unname(y$schema$types[position])) ||
        any(x$schema$categorical, y$schema$categorical)) {
        ibex_refuse_verb(verb, "requires columns of the same types, and no factors.")
    }
    zones <- function(table, at) ifelse(table$schema$types[at] == "Timestamp", table$schema$timezone[at], "")
    if (!identical(unname(zones(x, seq_along(position))), unname(zones(y, position)))) {
        ibex_refuse_verb(verb, "requires timestamps of the same time zones.")
    }
    y
}

ibex_append_rows <- function(x, y) {
    scalars <- c(x$captured_scalars, y$captured_scalars)
    schema <- x$schema
    schema$rows <- x$schema$rows + y$schema$rows
    ibex_append_step(x, list(kind = "rbind", right = y), schema = schema, ordering = NULL,
                     scalars = scalars[!duplicated(names(scalars))])
}

ibex_distinct_rows <- function(x) dplyr::distinct(x)

ibex_matching_rows <- function(x, y, join) {
    ibex_distinct_rows(join(x, y, by = x$schema$names, na_matches = "na"))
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

# ---- tidyr -------------------------------------------------------------------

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

ibex_local_rows_verb <- function(verb, ...) {
    rlang::new_function(
        rlang::pairlist2(x = , y = , ... = ),
        rlang::expr(ibex_run_locally(x, !!verb, function(local) {
            getExportedValue("dplyr", !!verb)(local, if (inherits(y, "ibex_tbl")) collect(y) else y, ...)
        })),
        env = topenv()
    )
}

slice_sample.ibex_tbl <- ibex_local_verb("dplyr", "slice_sample", ".data")
sample_n.ibex_tbl <- ibex_local_verb("dplyr", "sample_n", "tbl")
sample_frac.ibex_tbl <- ibex_local_verb("dplyr", "sample_frac", "tbl")
rowwise.ibex_tbl <- ibex_local_verb("dplyr", "rowwise", "data")
do.ibex_tbl <- ibex_local_verb("dplyr", "do", ".data")
group_split.ibex_tbl <- ibex_local_verb("dplyr", "group_split", ".tbl")
group_map.ibex_tbl <- ibex_local_verb("dplyr", "group_map", ".data")
group_modify.ibex_tbl <- ibex_local_verb("dplyr", "group_modify", ".data")
group_keys.ibex_tbl <- ibex_local_verb("dplyr", "group_keys", ".tbl")
group_data.ibex_tbl <- ibex_local_verb("dplyr", "group_data", ".data")
group_indices.ibex_tbl <- ibex_local_verb("dplyr", "group_indices", ".data")
group_size.ibex_tbl <- ibex_local_verb("dplyr", "group_size", "x")
n_groups.ibex_tbl <- ibex_local_verb("dplyr", "n_groups", "x")

rows_insert.ibex_tbl <- ibex_local_rows_verb("rows_insert")
rows_append.ibex_tbl <- ibex_local_rows_verb("rows_append")
rows_update.ibex_tbl <- ibex_local_rows_verb("rows_update")
rows_patch.ibex_tbl <- ibex_local_rows_verb("rows_patch")
rows_upsert.ibex_tbl <- ibex_local_rows_verb("rows_upsert")
rows_delete.ibex_tbl <- ibex_local_rows_verb("rows_delete")

pivot_wider.ibex_tbl <- ibex_local_verb("tidyr", "pivot_wider", "data")
gather.ibex_tbl <- ibex_local_verb("tidyr", "gather", "data")
spread.ibex_tbl <- ibex_local_verb("tidyr", "spread", "data")
separate.ibex_tbl <- ibex_local_verb("tidyr", "separate", "data")
separate_rows.ibex_tbl <- ibex_local_verb("tidyr", "separate_rows", "data")
extract.ibex_tbl <- ibex_local_verb("tidyr", "extract", "data")
complete.ibex_tbl <- ibex_local_verb("tidyr", "complete", "data")
expand.ibex_tbl <- ibex_local_verb("tidyr", "expand", "data")
uncount.ibex_tbl <- ibex_local_verb("tidyr", "uncount", "data")
