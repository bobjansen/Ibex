# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Factors. Ibex holds one as dictionary-encoded text, whose order means nothing
# to it, so the plan records the levels of each factor whose levels are known. A
# text column that Ibex itself encoded has none.

# What a plan knows of its columns, by position.
ibex_schema_columns <- c("names", "types", "categorical", "timezone", "levels")

# The levels of a factor, marked where they are ordered, or NULL.
ibex_factor_levels <- function(column) {
    if (!is.factor(column)) return(NULL)
    ibex_as_levels(levels(column), is.ordered(column))
}

ibex_as_levels <- function(levels, ordered = FALSE) {
    levels <- enc2utf8(as.character(levels))
    if (ordered) structure(levels, ordered = TRUE) else levels
}

ibex_is_ordered <- function(levels) isTRUE(attr(levels, "ordered"))

# Whether a translated value is a factor whose levels are known. A cast to text
# has another type.
ibex_is_known_factor <- function(value) value$type == "Categorical" && !is.null(value$levels)

ibex_column_levels <- function(x, name) x$schema$levels[[match(name, x$schema$names)]]

# `column` as the factor that `levels` describes.
ibex_restore_factor <- function(column, levels) {
    if (is.null(levels) || !(is.factor(column) || is.character(column))) return(column)
    held <- if (is.factor(column)) levels(column)
    plain <- as.vector(levels)
    if (!identical(held, plain)) {
        codes <- if (is.null(held)) match(column, plain) else match(held, plain)[as.integer(column)]
        column <- structure(codes, levels = plain, class = "factor")
    }
    if (ibex_is_ordered(levels)) class(column) <- c("ordered", "factor")
    column
}

ibex_restore_factors <- function(result, schema) {
    # A collect may have asked for some of the columns only.
    for (name in intersect(schema$names[!vapply(schema$levels, is.null, logical(1))], names(result))) {
        result[[name]] <- ibex_restore_factor(result[[name]], schema$levels[[match(name, schema$names)]])
    }
    result
}

# Where each value of a factor is among its levels, from 0.
ibex_level_code <- function(state, code, levels) {
    ibex_call("index_in", list(code, ibex_capture_series(state, as.vector(levels))))
}

# A factor as the place of its value, which sorts and compares as R has it.
ibex_level_operand <- function(value, state) {
    if (!ibex_is_known_factor(value)) return(value)
    value$code <- ibex_level_code(state, value$code, value$levels)
    value$type <- "Int64"
    value$nullable <- TRUE
    value$levels <- NULL
    value
}

# `x` with a private column to sort by for each of `names` that Ibex would order
# otherwise than R, and the names to sort by. R ranks NaN with NA, after every
# number, and Ibex as a number above the rest; it knows no order of levels.
# The groups of group_by() are the exception: there NaN comes before NA, as it
# does in Ibex, so they are sorted with `nan_as_na = FALSE`.
ibex_sort_keys <- function(x, names, nan_as_na = TRUE) {
    keys <- names
    for (name in unique(names)) {
        levels <- ibex_column_levels(x, name)
        column <- list(kind = "column", name = name)
        state <- ibex_state(x)
        if (!is.null(levels)) {
            code <- ibex_level_code(state, column, levels)
            type <- "Int64"
        } else if (nan_as_na && identical(x$schema$types[[match(name, x$schema$names)]], "Float64")) {
            code <- ibex_call("null_if_nan", list(column))
            type <- "Float64"
        } else {
            next
        }
        occupied <- ibex_plan_names(x)
        key <- setdiff(sprintf("__ibex_order_%04d", seq_len(length(occupied) + 1L)), occupied)[[1L]]
        x <- ibex_add_private_field(x, key, code, type, scalars = state$scalars)
        keys[names == name] <- key
    }
    list(table = x, keys = keys)
}

# `x` sorted by `names`, the way arrange() has it.
ibex_sort_by <- function(x, names, descending, nan_as_na = TRUE) {
    ordering <- data.frame(name = names, descending = descending)
    sorted <- ibex_sort_keys(x, names, nan_as_na)
    out <- ibex_append_step(sorted$table, list(kind = "order", names = sorted$keys, descending = descending),
                            ordering = ordering)
    if (identical(sorted$keys, names)) return(out)
    fields <- lapply(x$schema$names, function(name) list(name = name, code = ibex_quote_identifier(name)))
    ibex_append_step(out, list(kind = "project", fields = fields), schema = x$schema, ordering = ordering)
}

# The result `x` of a summary, sorted by its `keys` as dplyr sorts the groups of
# group_by(). NaN and NA, which arrange() leaves as they come, are two groups: NaN is
# the first of them.
ibex_sort_groups <- function(x, keys) {
    sorted <- ibex_sort_keys(x, keys)
    out <- sorted$table
    order <- character()
    for (i in seq_along(keys)) {
        order <- c(order, sorted$keys[[i]])
        if (!identical(x$schema$types[[match(keys[[i]], x$schema$names)]], "Float64")) next
        occupied <- ibex_plan_names(out)
        name <- setdiff(sprintf("__ibex_order_%04d", seq_len(length(occupied) + 1L)), occupied)[[1L]]
        column <- list(kind = "column", name = keys[[i]])
        code <- ibex_fragment("(case { ", ibex_call("is_null", list(column)), " => 1, else => 0 })")
        out <- ibex_add_private_field(out, name, code, "Int64")
        order <- c(order, name)
    }
    ordering <- data.frame(name = keys, descending = FALSE)
    out <- ibex_append_step(out, list(kind = "order", names = order, descending = rep(FALSE, length(order))),
                            ordering = ordering)
    if (identical(order, keys)) return(out)
    fields <- lapply(x$schema$names, function(name) list(name = name, code = ibex_quote_identifier(name)))
    ibex_append_step(out, list(kind = "project", fields = fields), schema = x$schema, ordering = ordering)
}

# The operands of a comparison with a factor, as the core can compare them.
ibex_compare_factors <- function(operator, left, right, state, expr) {
    values <- list(left, right)
    known <- vapply(values, ibex_is_known_factor, logical(1))
    if (!any(known)) return(values)
    if (all(known)) {
        same <- if (operator %in% c("==", "!=")) setequal(left$levels, right$levels) else identical(left$levels, right$levels)
        if (!same) ibex_unsupported("Factors compare only where they have the same levels.", expr)
    }
    if (operator %in% c("==", "!=")) return(values)
    if (!all(vapply(values[known], function(value) ibex_is_ordered(value$levels), logical(1)))) {
        ibex_unsupported("Only an ordered factor has values that are less or greater.", expr)
    }
    if (all(known)) return(lapply(values, ibex_level_operand, state))
    other <- values[[which(!known)]]
    level <- if (identical(other$code$kind, "capture")) state$scalars[[other$code$id]]
    place <- match(level, values[[which(known)]]$levels)
    if (length(place) != 1L || is.na(place)) {
        ibex_unsupported("An ordered factor compares with a constant that is one of its levels.", expr)
    }
    state$scalars[[other$code$id]] <- NULL
    values[[which(!known)]] <- ibex_capture_scalar(state, place - 1L, expr)
    values[[which(known)]] <- ibex_level_operand(values[[which(known)]], state)
    values
}

# The levels of a value put together from `values`, all of them factors.
ibex_combined_levels <- function(values, expr) {
    levels <- lapply(Filter(function(value) !isTRUE(value$plain_na), values), `[[`, "levels")
    if (any(vapply(levels, is.null, logical(1)))) return(NULL)
    if (length(unique(levels)) == 1L) return(levels[[1L]])
    if (any(vapply(levels, ibex_is_ordered, logical(1)))) {
        ibex_unsupported("Ordered factors combine only where they have the same levels.", expr)
    }
    unique(unlist(levels))
}

# Refuses a field whose value is a factor of levels nobody worked out.
ibex_check_levels <- function(value, x, expr) {
    if (value$type != "Categorical" || !is.null(value$levels)) return(invisible(NULL))
    read <- x$schema$levels[match(value$refs, x$schema$names)]
    if (!all(vapply(read, is.null, logical(1)))) {
        ibex_unsupported("The levels of this factor are not known.", expr)
    }
}

# The factor with the value of `labels` at each `place`, which counts from 0.
ibex_new_factor <- function(value, place, labels, ordered, state, levels = unique(labels)) {
    code <- ibex_call("__ibex_list_get", list(ibex_capture_series(state, enc2utf8(labels)), place))
    result <- ibex_expr_result(code, "Categorical", TRUE, value$aggregate, value$refs, value$rank, value$ordered)
    result$levels <- ibex_as_levels(levels, ordered)
    result
}

ibex_constant_flag <- function(arg, default, quo_env, x, state, expr) {
    if (is.null(arg)) return(default)
    flag <- ibex_constant_argument(arg, quo_env, x, state, expr)
    if (!isTRUE(flag) && !isFALSE(flag)) ibex_unsupported("This argument must be TRUE or FALSE.", expr)
    flag
}

# cut() at given breaks. base::cut() itself says how it names the intervals.
ibex_translate_cut <- function(expr, quo_env, x, context, state, inside_aggregate) {
    args <- ibex_match_arguments(expr, function(x, breaks, labels = NULL, include.lowest = FALSE, right = TRUE,
                                                dig.lab = 3L, ordered_result = FALSE) NULL)
    flag <- function(arg, default) ibex_constant_flag(arg, default, quo_env, x, state, expr)
    breaks <- ibex_constant_argument(args$breaks, quo_env, x, state, expr)
    if (is.numeric(breaks) && length(breaks) == 1L) breaks <- ibex_even_breaks(args$x, breaks, quo_env, x, context, state, expr)
    if (!is.numeric(breaks) || is.object(breaks) || length(breaks) < 2L || length(breaks) > 1000L || anyNA(breaks) ||
        anyDuplicated(breaks)) {
        ibex_unsupported("Native cut() requires the breaks themselves, each once.", expr)
    }
    breaks <- sort(as.double(breaks))
    right <- flag(args$right, TRUE)
    lowest <- flag(args$include.lowest, FALSE)
    ordered <- flag(args$ordered_result, FALSE)
    value <- ibex_translate_expr(args$x, quo_env, x, context, state, inside_aggregate)
    if (!value$type %in% c("Int64", "Float64") || !length(value$refs)) {
        ibex_unsupported("Native cut() requires a numeric column.", expr)
    }
    constants <- lapply(args[intersect(names(args), c("labels", "dig.lab"))], ibex_constant_argument,
                        quo_env, x, state, expr)
    # One value in each interval, to see what cut() calls it.
    low <- head(breaks, -1L)
    high <- breaks[-1L]
    inside <- if (right) high else low
    inside[inside == Inf] <- .Machine$double.xmax
    inside[inside == -Inf] <- -.Machine$double.xmax
    named <- tryCatch(
        do.call(base::cut, c(list(inside, breaks, right = right, include.lowest = lowest, ordered_result = ordered),
                             constants)),
        error = function(e) NULL)
    codes <- isFALSE(constants$labels)
    if (is.null(named) || anyNA(named) || !(codes || is.factor(named))) {
        ibex_unsupported("Unsupported arguments to `cut()`.", expr)
    }
    value <- ibex_as_double(value)
    literal <- function(number) ibex_capture_scalar(state, number, expr)$code
    arms <- c(if (value$nullable) list(ibex_call("is_null", list(value$code)), " => null, "),
              list(ibex_call("is_nan", list(value$code)), " => null, "))
    last <- length(low) - 1L
    base <- if (codes) 1L else 0L
    if (lowest) {
        # The outermost break belongs to the interval beside it.
        edge <- if (right) breaks[[1L]] else breaks[[last + 2L]]
        arms <- c(arms, list(value$code, " == ", literal(edge), paste0(" => ", if (right) base else last + base, ", ")))
    }
    above <- if (right) " > " else " >= "
    arms <- c(arms, list(value$code, above, literal(breaks[[last + 2L]]), " => null, "))
    for (k in rev(seq_along(low))) {
        arms <- c(arms, list(value$code, above, literal(low[[k]]), paste0(" => ", k - 1L + base, ", ")))
    }
    place <- do.call(ibex_fragment, c(list("(case { "), arms, list("else => null })")))
    if (codes) {
        return(ibex_expr_result(place, "Int64", TRUE, value$aggregate, value$refs, value$rank, value$ordered))
    }
    ibex_new_factor(value, place, as.character(named), ordered, state)
}

# `levels` as values of `type`, or NULL where the two are no match. R compares
# them as text, which for whole numbers is to compare them.
ibex_level_values <- function(levels, type) {
    if (type %in% c("String", "Categorical")) {
        return(if (is.character(levels)) enc2utf8(levels))
    }
    if (type == "Bool") return(if (is.logical(levels)) levels)
    if (type == "Date") return(if (inherits(levels, "Date")) levels)
    if (!type %in% c("Int64", "Float64") || is.object(levels)) return(NULL)
    numbers <- if (is.character(levels)) suppressWarnings(as.double(levels)) else if (is.numeric(levels)) levels
    if (is.null(numbers) || !all(is.finite(numbers)) || any(numbers != trunc(numbers) | abs(numbers) > 1e15) ||
        (is.character(levels) && !identical(levels, as.character(numbers)))) {
        return(NULL)
    }
    as.double(numbers)
}

# What `summary`, a function of a table with the one column `value`, gives for the
# rows that the verb gets. This runs the plan so far, for that column.
ibex_ask_rows <- function(value, summary, x, context, state, expr) {
    refuse <- function(message) ibex_unsupported(message, expr)
    if (!context %in% c("update", "filter") || !is.null(state$positions) || length(state$groups)) {
        # By group, each has levels of its own.
        refuse("Levels that depend on the data are native only in a mutate() or filter() without groups.")
    }
    if (!is.null(x$pending_window) || length(state$ordered_shifts) || !length(value$refs)) {
        refuse("The levels of this factor depend on the data. Use factor() with `levels`.")
    }
    rows <- ibex_add_helpers(x, state)
    name <- ibex_private_name(rows)
    rows <- ibex_add_private_field(rows, name, value$code, value$type, scalars = state$scalars)
    rows$fallback_policy <- "error"
    column <- rlang::inject(dplyr::select(dplyr::ungroup(rows), value = !!name))
    tryCatch(collect(summary(column)), error = function(e) refuse("The values of this column could not be read."))
}

# factor() without levels: they are the values of the column in R's order. A factor
# keeps those of its levels that are there.
ibex_factor_of_values <- function(value, labels, ordered, x, context, state, expr) {
    if (!value$type %in% c("String", "Categorical", "Int64", "Float64", "Bool", "Date") ||
        (value$type == "Categorical" && is.null(value$levels) && !identical(value$code$kind, "column"))) {
        ibex_unsupported(paste0("Native factor() does not find the levels of ", value$type, " values."), expr)
    }
    present <- ibex_ask_rows(value, function(column) head(dplyr::distinct(column), 10002L), x, context, state, expr)$value
    if (is.factor(present)) present <- as.character(present)
    # R has a level for NaN, which index_in() does not find.
    if (is.double(present) && any(is.nan(present))) ibex_unsupported("Native factor() takes no NaN.", expr)
    present <- present[!is.na(present)]
    if (!length(present) || length(present) > 10000L) {
        ibex_unsupported("Native factor() takes a column with one to 10,000 different values.", expr)
    }
    values <- if (is.null(value$levels)) sort(unique(present)) else {
        value$levels[value$levels %in% enc2utf8(present)]
    }
    if (value$type == "Int64") {
        # Its text is that of an integer.
        if (any(abs(values) > .Machine$integer.max)) ibex_unsupported("Native factor() takes integers of 32 bits.", expr)
        values <- as.integer(values)
    }
    levels <- as.character(values)
    if (anyDuplicated(levels)) ibex_unsupported("Different values have the same text.", expr)
    if (is.null(labels)) labels <- levels
    if (is.atomic(labels) && length(labels) == 1L && length(values) > 1L) labels <- paste0(labels, seq_along(values))
    if (!is.atomic(labels) || length(labels) != length(values) || anyNA(labels)) {
        ibex_unsupported("Native factor() requires a label for each level.", expr)
    }
    if (value$type %in% c("String", "Categorical")) values <- enc2utf8(levels)
    place <- ibex_call("index_in", list(value$code, ibex_capture_series(state, values)))
    ibex_new_factor(value, place, as.character(labels), ordered, state)
}

# The breaks that cut() makes for `count` intervals of one width.
ibex_even_breaks <- function(arg, count, quo_env, x, context, state, expr) {
    if (is.na(count) || count < 2 || count > 1000) ibex_unsupported("Native cut() takes two to 1000 intervals.", expr)
    value <- ibex_translate_expr(arg, quo_env, x, context, state)
    if (!value$type %in% c("Int64", "Float64")) ibex_unsupported("Native cut() requires a numeric column.", expr)
    ends <- ibex_ask_rows(value, function(column) {
        dplyr::summarise(column, low = min(.data$value, na.rm = TRUE), high = max(.data$value, na.rm = TRUE))
    }, x, context, state, expr)
    ends <- as.double(c(ends$low, ends$high))
    if (length(ends) != 2L || !all(is.finite(ends)) || ends[[1L]] == ends[[2L]]) {
        ibex_unsupported("Native cut() requires different finite values.", expr)
    }
    # As cut.default() has it.
    count <- as.integer(count + 1)
    width <- ends[[2L]] - ends[[1L]]
    breaks <- seq.int(ends[[1L]], ends[[2L]], length.out = count)
    breaks[c(1L, count)] <- c(ends[[1L]] - width / 1000, ends[[2L]] + width / 1000)
    breaks
}

# factor() with constant levels, or with those that the values of the column make.
ibex_translate_factor <- function(fn, expr, quo_env, x, context, state, inside_aggregate) {
    if (fn == "as.factor") {
        value <- ibex_translate_expr(ibex_match_arguments(expr, function(x) NULL)$x, quo_env, x, context, state,
                                     inside_aggregate)
        if (ibex_is_known_factor(value)) return(value)
        return(ibex_factor_of_values(value, NULL, FALSE, x, context, state, expr))
    }
    if (!ibex_uses_column(expr, x, state)) {
        # One value, for every row.
        value <- ibex_constant_argument(expr, quo_env, x, state, expr)
        if (!is.factor(value) || length(value) != 1L || is.na(value)) {
            ibex_unsupported("A constant factor() must be one value.", expr)
        }
        one <- ibex_expr_result(NULL, "Int64", FALSE)
        return(ibex_new_factor(one, "0", levels(value)[value], is.ordered(value), state, levels(value)))
    }
    args <- ibex_match_arguments(expr, if (fn == "ordered") function(x, levels = NULL, labels = levels) NULL else
        function(x, levels = NULL, labels = levels, ordered = NULL) NULL)
    value <- ibex_translate_expr(args$x, quo_env, x, context, state, inside_aggregate)
    ordered <- if (fn == "ordered") TRUE else {
        ibex_constant_flag(args$ordered, ibex_is_known_factor(value) && ibex_is_ordered(value$levels), quo_env, x, state, expr)
    }
    if (is.null(args$levels)) {
        labels <- if (!is.null(args$labels)) ibex_constant_argument(args$labels, quo_env, x, state, expr) %||% NA
        return(ibex_factor_of_values(value, labels, ordered, x, context, state, expr))
    }
    levels <- ibex_constant_argument(args$levels, quo_env, x, state, expr)
    if (is.factor(levels)) levels <- as.character(levels)
    if (is.atomic(levels)) levels <- levels[!is.na(levels)]
    values <- ibex_level_values(levels, value$type)
    if (is.null(values) || !length(values) || anyDuplicated(values) || !length(value$refs)) {
        ibex_unsupported("Native factor() requires levels of the type of its column, each once.", expr)
    }
    labels <- if (is.null(args$labels)) levels else ibex_constant_argument(args$labels, quo_env, x, state, expr)
    if (is.atomic(labels) && length(labels) == 1L && length(values) > 1L) labels <- paste0(labels, seq_along(values))
    if (!is.atomic(labels) || length(labels) != length(values) || anyNA(labels)) {
        ibex_unsupported("Native factor() requires a label for each level.", expr)
    }
    place <- ibex_call("index_in", list(value$code, ibex_capture_series(state, values)))
    ibex_new_factor(value, place, as.character(labels), ordered, state)
}
