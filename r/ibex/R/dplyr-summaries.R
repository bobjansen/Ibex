# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Summaries of a group beyond the core's own reductions.

ibex_summary_calls <- list(
    base = c("any", "all", "length", "diff", "range", "unique", "which.max", "which.min", "prod"),
    stats = c("var", "cov", "quantile", "IQR", "weighted.mean", "mad")
)

ibex_summary_identities <- function() {
    # var() of one column goes with sd().
    c(paste0("base::", c("any", "all", "length", "diff", "prod")), paste0("stats::", setdiff(ibex_summary_calls$stats, "var")),
      "dplyr::nth")
}

# How many rows of the group meet `test`.
ibex_count_where <- function(test) {
    ibex_call("sum", list(ibex_fragment("case { ", test, " => 1, else => 0 }")))
}

# TRUE where `value` is missing to R, NaN included; NULL if it never is.
ibex_missing_test <- function(value) {
    tests <- c(if (value$nullable) list(ibex_call("is_null", list(value$code))),
               if (value$type == "Float64") list(ibex_call("is_nan", list(value$code))))
    if (length(tests)) list(kind = "fragment", parts = tests, sep = " || ")
}

ibex_uses_column <- function(expr, x, state) {
    any(all.vars(expr) %in% c(x$schema$names, state$created, ".data"))
}

# A row expression to reduce.
ibex_translate_reduced <- function(arg, quo_env, x, context, state, expr) {
    value <- ibex_row_value(arg, quo_env, x, context, state, expr)
    if (isTRUE(value$computed)) return(value)
    if (value$aggregate || value$rank || value$ordered || !ibex_uses_column(arg, x, state)) {
        ibex_unsupported("A native summary requires a row expression on a column.", expr)
    }
    value
}

ibex_flag_argument <- function(arg, quo_env, expr) {
    if (is.null(arg)) return(FALSE)
    flag <- tryCatch(rlang::eval_bare(arg, quo_env), error = function(e) NULL)
    if (!isTRUE(flag) && !isFALSE(flag)) ibex_unsupported("`na.rm` must be TRUE or FALSE.", expr)
    flag
}

# `x[condition]`, to be reduced: `value` is null in the rows that are left out, and
# `missing` tests for an NA among the others, which a missing condition gives too.
# NULL if `arg` is no such call.
ibex_translate_subset <- function(arg, quo_env, x, context, state) {
    while (rlang::is_call(arg, "(", n = 1L)) arg <- arg[[2L]]
    rows <- ibex_as_subset(arg, quo_env, x, state)
    if (is.null(rows)) {
        if (!rlang::is_call(arg, "[", n = 2L) || any(nzchar(names(arg) %||% "")) ||
            !identical(ibex_called_function("[", quo_env), base::`[`)) {
            return(NULL)
        }
        rows <- as.list(arg)[-1L]
    }
    condition <- ibex_translate_reduced(rows[[2L]], quo_env, x, context, state, arg)
    if (condition$type != "Bool") ibex_unsupported("A native subset requires a logical condition.", arg)
    value <- ibex_translate_reduced(rows[[1L]], quo_env, x, context, state, arg)
    if (value$type == "Categorical") ibex_unsupported("A native subset does not take a factor.", arg)
    tests <- c(if (condition$nullable) list(ibex_call("is_null", list(condition$code))),
               if (value$nullable) list(ibex_fragment("(", condition$code, " && ",
                                                      ibex_call("is_null", list(value$code)), ")")))
    value$code <- ibex_fragment("(case { ", condition$code, " => ", value$code, ", else => null })")
    value$negated_code <- NULL
    value$nullable <- TRUE
    missing <- if (length(tests)) list(kind = "fragment", parts = tests, sep = " || ") else "false"
    list(value = value, missing = missing, condition = condition)
}

ibex_translate_summary <- function(identity, expr, quo_env, x, context, state, inside_aggregate) {
    fn <- sub(".*::", "", identity)
    if (inside_aggregate) ibex_unsupported(paste0("Native ", fn, "() cannot be inside another summary."), expr)
    arguments <- function(signature) ibex_match_arguments(expr, signature)
    reduced <- function(arg) ibex_translate_reduced(arg, quo_env, x, context, state, expr)
    result <- function(code, type, nullable) ibex_expr_result(code, type, nullable, TRUE)
    numbers <- function(values, logicals = FALSE) {
        lapply(values, function(value) {
            if (logicals && value$type == "Bool") value <- ibex_arithmetic_operand(value, expr)
            if (!value$type %in% c("Int64", "Float64")) {
                ibex_unsupported(paste0("Native ", fn, "() does not reduce ", value$type, " values."), expr)
            }
            value
        })
    }

    if (fn == "nth") return(ibex_translate_nth(fn, expr, quo_env, x, context, state, inside_aggregate))

    if (fn %in% c("any", "all")) {
        args <- arguments(function(x, na.rm = FALSE) NULL)
        na_rm <- ibex_flag_argument(args$na.rm, quo_env, expr)
        subset <- ibex_translate_subset(args$x, quo_env, x, context, state)
        value <- subset$value %||% reduced(args$x)
        if (value$type != "Bool") ibex_unsupported(paste0("Native ", fn, "() requires a logical."), expr)
        missing <- if (!is.null(subset)) subset$missing else if (value$nullable) ibex_call("is_null", list(value$code))
        # One value decides, whatever is missing.
        decisive <- if (fn == "any") value$code else ibex_fragment("!", value$code)
        found <- ibex_fragment(ibex_count_where(decisive), " > 0")
        answer <- if (fn == "any") c("true", "false") else c("false", "true")
        unknown <- !is.null(missing) && !identical(missing, "false") && !na_rm
        code <- ibex_fragment(
            "(case { ", found, " => ", answer[[1L]], ", ",
            if (unknown) {
                ibex_fragment(ibex_count_where(missing), " > 0 => null, ")
            } else "",
            "else => ", answer[[2L]], " })")
        return(result(code, "Bool", unknown))
    }

    if (fn == "length") {
        arg <- arguments(function(x) NULL)$x
        if (is.call(arg) && identical(ibex_call_identity(arg[[1L]], quo_env), "base::unique")) {
            of <- ibex_match_arguments(arg, function(x) NULL)$x
            return(ibex_translate_n_distinct(rlang::call2("n_distinct", of), quo_env, x, context, state))
        }
        if (ibex_is_call_to(arg, "base::which", quo_env)) {
            of <- ibex_match_arguments(arg, function(x) NULL)$x
            if (reduced(of)$type != "Bool") ibex_unsupported("which() requires a logical.", expr)
            return(ibex_translate_expr(rlang::expr(base::sum(!!of, na.rm = TRUE)), quo_env, x, context, state))
        }
        subset <- ibex_translate_subset(arg, quo_env, x, context, state)
        if (is.null(subset)) {
            reduced(arg)
            return(result(ibex_call("count", list()), "Int64", FALSE))
        }
        condition <- subset$condition
        kept <- if (condition$nullable) {
            ibex_fragment(ibex_call("is_null", list(condition$code)), " || ", condition$code)
        } else condition$code
        return(result(ibex_count_where(kept), "Int64", FALSE))
    }

    if (fn == "diff") {
        arg <- arguments(function(x) NULL)$x
        if (ibex_is_call_to(arg, "base::c", quo_env) && length(arg) == 3L && identical(arg[[2L]], NA)) {
            # The change from the row before, which the first one does not have.
            of <- arg[[3L]]
            return(ibex_translate_expr(call("-", call("(", of), rlang::expr(dplyr::lag(!!of))), quo_env, x, context, state))
        }
        if (!is.call(arg) || !identical(ibex_call_identity(arg[[1L]], quo_env), "base::range")) {
            ibex_unsupported("diff() is native only of a range().", expr)
        }
        args <- ibex_match_arguments(arg, function(x, na.rm = FALSE) NULL)
        bound <- function(of) rlang::call2(of, args$x, na.rm = args$na.rm %||% FALSE)
        return(ibex_translate_expr(call("-", bound(quote(base::max)), bound(quote(base::min))),
                                   quo_env, x, context, state))
    }

    if (fn == "prod") {
        args <- arguments(function(x, na.rm = FALSE) NULL)
        na_rm <- ibex_flag_argument(args$na.rm, quo_env, expr)
        subset <- ibex_translate_subset(args$x, quo_env, x, context, state)
        value <- ibex_as_double(numbers(list(subset$value %||% reduced(args$x)), logicals = TRUE)[[1L]])
        missing <- if (is.null(subset)) {
            if (value$nullable) ibex_call("is_null", list(value$code))
        } else if (!identical(subset$missing, "false")) subset$missing
        # The last of the running products, over which a missing value is a one.
        skipped <- if (na_rm) ibex_missing_test(value) else if (value$nullable) ibex_call("is_null", list(value$code))
        factor <- if (is.null(skipped)) value$code else {
            ibex_fragment("(case { ", skipped, " => 1.0, else => ", value$code, " })")
        }
        running <- ibex_helper_column(ibex_call("cumprod", list(factor)), "Float64", x, context, state, expr,
                                      state$groups %||% character())
        code <- ibex_call("coalesce", list(ibex_call("last_null", list(running)), "1.0"))
        lost <- !na_rm && !is.null(missing)
        if (lost) code <- ibex_fragment("(case { ", ibex_count_where(missing), " > 0 => null, else => ", code, " })")
        return(result(code, "Float64", lost))
    }

    if (fn == "mad") {
        args <- arguments(function(x, center = NULL, constant = 1.4826, na.rm = FALSE, low = FALSE, high = FALSE) NULL)
        na_rm <- ibex_flag_argument(args$na.rm, quo_env, expr)
        if (!is.null(args$center) || !is.null(args$low) || !is.null(args$high)) {
            ibex_unsupported("Native mad() takes the distance to the median.", expr)
        }
        scale <- ibex_constant_argument(args$constant %||% 1.4826, quo_env, x, state, expr)
        if (!is.numeric(scale) || length(scale) != 1L || !is.finite(scale)) {
            ibex_unsupported("Native mad() requires a number as `constant`.", expr)
        }
        subset <- ibex_translate_subset(args$x, quo_env, x, context, state)
        if (!is.null(subset) && !na_rm) ibex_unsupported("mad() of a subset requires `na.rm = TRUE`.", expr)
        value <- ibex_as_double(numbers(list(subset$value %||% reduced(args$x)))[[1L]])
        missing <- if (!na_rm) ibex_missing_test(value)
        if (na_rm) value$code <- ibex_call("null_if_nan", list(value$code))
        center <- ibex_helper_column(ibex_call("median", list(value$code, default = "null")), "Float64", x, context,
                                     state, expr, state$groups %||% character())
        distance <- ibex_call("abs", list(ibex_fragment("(", value$code, " - ", center, ")")))
        # There is no distance between two equal infinities.
        tests <- c(if (!is.null(missing)) list(missing), list(ibex_call("is_nan", list(distance))))
        code <- ibex_fragment("(case { ", ibex_count_where(list(kind = "fragment", parts = tests, sep = " || ")),
                              " > 0 => null, else => ", ibex_call("median", list(distance, default = "null")), " * ",
                              ibex_capture_scalar(state, as.double(scale), expr)$code, " })")
        return(result(code, "Float64", TRUE))
    }

    if (fn == "cov") {
        args <- arguments(function(x, y) NULL)
        values <- numbers(lapply(unname(args[c("x", "y")]), reduced))
        code <- ibex_call("cov", list(values[[1L]]$code, values[[2L]]$code, default = "null"))
        # The core skips a pair with a missing value. R's default does not.
        tests <- Filter(Negate(is.null), lapply(values, ibex_missing_test))
        if (length(tests)) {
            count <- ibex_count_where(list(kind = "fragment", parts = tests, sep = " || "))
            code <- ibex_fragment("(case { ", count, " > 0 => null, else => ", code, " })")
        }
        return(result(code, "Float64", TRUE))
    }

    if (fn %in% c("quantile", "IQR")) {
        args <- arguments(if (fn == "IQR") function(x, na.rm = FALSE) NULL else
            function(x, probs, na.rm = FALSE, names = TRUE, type = 7) NULL)
        if (!is.null(args$type) && !isTRUE(ibex_constant_argument(args$type, quo_env, x, state, expr) == 7)) {
            ibex_unsupported("Native quantile() has the default `type`, 7.", expr)
        }
        na_rm <- ibex_flag_argument(args$na.rm, quo_env, expr)
        ibex_flag_argument(args$names, quo_env, expr)
        probs <- if (fn == "IQR") c(0.75, 0.25) else {
            if (ibex_uses_column(args$probs, x, state)) ibex_unsupported("`probs` must be a constant.", expr)
            tryCatch(rlang::eval_bare(args$probs, quo_env), error = function(e) NULL)
        }
        if (!is.numeric(probs) || length(probs) != (if (fn == "IQR") 2L else 1L) || anyNA(probs) ||
            any(probs < 0 | probs > 1)) {
            ibex_unsupported("Native quantile() requires one probability.", expr)
        }
        subset <- ibex_translate_subset(args$x, quo_env, x, context, state)
        if (!is.null(subset) && !na_rm) {
            ibex_unsupported(paste0(fn, "() of a subset requires `na.rm = TRUE`."), expr)
        }
        value <- numbers(list(subset$value %||% reduced(args$x)))[[1L]]
        # The core takes the probability as a literal.
        at <- function(p) {
            literal <- sub("^([0-9]+)$", "\\1.0", format(p, digits = 17, scientific = FALSE, decimal.mark = "."))
            of <- if (na_rm && value$type == "Float64") ibex_call("null_if_nan", list(value$code)) else value$code
            ibex_call("quantile", list(of, literal, default = "null"))
        }
        code <- if (fn == "IQR") ibex_fragment("(", at(probs[[1L]]), " - ", at(probs[[2L]]), ")") else at(probs)
        missing <- if (!na_rm) ibex_missing_test(value)
        if (!is.null(missing)) {
            # R stops here too.
            code <- ibex_fragment(
                "(case { ", ibex_count_where(missing), " > 0 => ",
                "panic(\"missing values and NaN's not allowed if 'na.rm' is FALSE\"), else => ", code, " })")
        }
        return(result(code, "Float64", TRUE))
    }

    # weighted.mean(): a weight of zero leaves its value out, even a missing one.
    args <- arguments(function(x, w, na.rm = FALSE) NULL)
    na_rm <- ibex_flag_argument(args$na.rm, quo_env, expr)
    values <- lapply(numbers(list(reduced(args$x), reduced(args$w)), logicals = TRUE), ibex_as_double)
    value <- values[[1L]]
    weight <- values[[2L]]
    skipped <- ibex_missing_test(value)
    of <- function(code) {
        ibex_call("sum", list(if (na_rm && !is.null(skipped)) {
            ibex_fragment("case { ", skipped, " => null, else => ", code, " }")
        } else code))
    }
    product <- ibex_fragment("(case { ", weight$code, " != 0.0 => ", value$code, " * ", weight$code, ", else => 0.0 })")
    code <- ibex_fragment("(", of(product), " / ", of(weight$code), ")")
    lost <- c(
        if (!is.null(unweighted <- ibex_missing_test(weight))) {
            list(if (na_rm && !is.null(skipped)) ibex_fragment("(!(", skipped, ") && (", unweighted, "))") else unweighted)
        },
        if (value$nullable && !na_rm) {
            list(ibex_fragment("(", weight$code, " != 0.0 && ", ibex_call("is_null", list(value$code)), ")"))
        }
    )
    if (length(lost)) {
        code <- ibex_fragment("(case { ", ibex_count_where(list(kind = "fragment", parts = lost, sep = " || ")),
                              " > 0 => null, else => ", code, " })")
    }
    result(code, "Float64", length(lost) > 0L)
}

# A column with a value for every row, computed before the summary: for each group
# of it, or for each of `groups`.
ibex_position_column <- function(code, type, x, state, groups = state$groups) {
    for (name in names(state$positions)) {
        if (identical(state$positions[[name]][c("code", "groups")], list(code = code, groups = groups))) {
            return(list(kind = "column", name = name))
        }
    }
    occupied <- c(ibex_plan_names(x), names(state$positions))
    name <- setdiff(sprintf("__ibex_position_%04d", seq_len(length(occupied) + 1L)), occupied)[[1L]]
    state$positions[[name]] <- list(code = code, type = type, groups = groups)
    list(kind = "column", name = name)
}

# The place of each row in its group, by `order_by` if there is one. As in dplyr,
# a missing key goes last, and equal ones keep the order of the rows.
ibex_row_positions <- function(order_by, quo_env, x, context, state, expr) {
    if (is.null(state$positions) || !is.null(x$time_index)) {
        ibex_unsupported("This position is native only in summarise(), without a time index.", expr)
    }
    if (is.null(order_by)) return(ibex_position_column(ibex_call("cumsum", list("1")), "Int64", x, state))
    descending <- is.call(order_by) && length(order_by) == 2L &&
        identical(ibex_call_identity(order_by[[1L]], quo_env), "dplyr::desc")
    if (descending) order_by <- order_by[[2L]]
    key <- ibex_translate_reduced(order_by, quo_env, x, context, state, expr)
    if (!key$type %in% c("Int64", "Float64", "Bool", "String", "Date", "Timestamp")) {
        ibex_unsupported("A native order requires a supported column.", expr)
    }
    if (key$type == "Bool") key <- ibex_arithmetic_operand(key, expr)
    key <- ibex_null_nan_operand(key)
    column <- key$code
    if (!is.list(column) || !identical(column$kind, "column")) {
        column <- ibex_position_column(column, key$type, x, state)
    }
    ibex_position_column(ibex_call("rank", list(column, method = "first", ascending = if (descending) "false" else "true",
                                                na_option = "bottom")), "Int64", x, state)
}

# `value` in the row of the group whose place is `n`, counted from the end if negative.
ibex_value_at <- function(value, position, n, x, state) {
    place <- if (n > 0) format(n, scientific = FALSE) else {
        last <- ibex_position_column(ibex_call("max", list(position, default = "null")), "Int64", x, state)
        if (n == -1) last else ibex_fragment("(", last, " - ", format(-n - 1, scientific = FALSE), ")")
    }
    of <- ibex_fragment("case { ", position, " == ", place, " => ", value$code, ", else => null }")
    if (value$type == "Timestamp") {
        of$zone_arms <- list(value$code)
        of$first_zone <- FALSE
    }
    ibex_expr_result(ibex_call("first", list(of, default = "null")), value$type, TRUE, TRUE)
}

# first(), last() and nth() with an order, and nth() without.
ibex_translate_nth <- function(fn, expr, quo_env, x, context, state, inside_aggregate) {
    if (inside_aggregate) ibex_unsupported(paste0("Native ", fn, "() cannot be inside another summary."), expr)
    args <- ibex_match_arguments(expr, if (fn == "nth") function(x, n, order_by = NULL) NULL else
        function(x, order_by = NULL) NULL)
    n <- if (fn == "nth") {
        if (ibex_uses_column(args$n, x, state)) ibex_unsupported("`n` must be a constant.", expr)
        tryCatch(rlang::eval_bare(args$n, quo_env), error = function(e) NULL)
    } else if (fn == "first") 1 else -1
    if (!rlang::is_scalar_integerish(n, finite = TRUE) || n == 0) {
        ibex_unsupported("Native nth() requires one whole number other than zero.", expr)
    }
    value <- ibex_translate_reduced(args$x, quo_env, x, context, state, expr)
    if (value$type == "Categorical") ibex_unsupported(paste0("Native ", fn, "() does not take a factor here."), expr)
    if (is.null(args$order_by) && abs(n) == 1) {
        return(ibex_expr_result(ibex_call(if (n > 0) "first_null" else "last_null", list(value$code)),
                                value$type, TRUE, TRUE))
    }
    position <- ibex_row_positions(args$order_by, quo_env, x, context, state, expr)
    ibex_value_at(value, position, n, x, state)
}

# `x[1]`, `x[n()]` and `x[which.max(y)]`: one value of the group.
ibex_translate_element <- function(expr, quo_env, x, context, state, inside_aggregate) {
    if (length(expr) != 3L || any(nzchar(names(expr) %||% "")) || inside_aggregate ||
        !identical(ibex_called_function("[", quo_env), base::`[`)) {
        ibex_unsupported("This subset is not native.", expr)
    }
    at <- expr[[3L]]
    from <- ibex_without_parentheses(expr[[2L]])
    if (ibex_is_call_to(from, "base::range", quo_env) && rlang::is_scalar_integerish(at, finite = TRUE) && at %in% 1:2) {
        within <- ibex_match_arguments(from, function(x, na.rm = FALSE) NULL)
        return(ibex_translate_expr(rlang::call2(if (at == 1) "min" else "max", within$x, na.rm = within$na.rm %||% FALSE, .ns = "base"),
                                   quo_env, x, context, state))
    }
    subset <- if (is.call(from)) ibex_translate_subset(from, quo_env, x, context, state)
    if (!is.null(subset)) {
        if (!rlang::is_scalar_integerish(at, finite = TRUE) || at < 1) ibex_unsupported("A native subset takes one row.", expr)
        return(ibex_subset_element(subset, at, x, context, state, expr))
    }
    value <- ibex_translate_reduced(expr[[2L]], quo_env, x, context, state, expr)
    if (value$type == "Categorical") ibex_unsupported("A native subset does not take a factor.", expr)
    element <- function(fn) ibex_expr_result(ibex_call(fn, list(value$code)), value$type, TRUE, TRUE)
    identity <- if (is.call(at)) ibex_call_identity(at[[1L]], quo_env)
    if (identical(identity, "dplyr::n") && length(at) == 1L) {
        # Of no rows, this has no value where the others have NA.
        if (!length(state$groups)) ibex_unsupported("`x[n()]` is native only in groups.", expr)
        return(element("last_null"))
    }
    if (isTRUE(identity %in% c("base::which.max", "base::which.min"))) {
        of <- ibex_match_arguments(at, function(x) NULL)$x
        key <- ibex_translate_reduced(of, quo_env, x, context, state, expr)
        if (!key$type %in% c("Int64", "Float64", "Bool")) ibex_unsupported("which.max() requires numbers.", expr)
        order <- if (identity == "base::which.max") rlang::call2(quote(dplyr::desc), of) else of
        value <- ibex_value_at(value, ibex_row_positions(order, quo_env, x, context, state, expr), 1, x, state)
        # R finds no row where every key is missing.
        missing <- ibex_missing_test(key)
        present <- if (is.null(missing)) ibex_call("count", list()) else ibex_count_where(ibex_fragment("!(", missing, ")"))
        code <- ibex_fragment("(case { ", present, " == 0 => panic(\"", sub(".*::", "", identity),
                              "() found no value in a group\"), else => ", value$code, " })")
        if (!is.null(value$code$args[[1L]]$zone_arms)) {
            code$zone_arms <- value$code$args[[1L]]$zone_arms
            code$first_zone <- FALSE
        }
        value$code <- code
        return(value)
    }
    if (ibex_uses_column(at, x, state)) ibex_unsupported("This subset is not native.", expr)
    n <- tryCatch(rlang::eval_bare(at, quo_env), error = function(e) NULL)
    if (is.object(n) || !is.numeric(n) || !rlang::is_scalar_integerish(n, finite = TRUE) || n < 1) {
        ibex_unsupported("A native subset takes one row.", expr)
    }
    if (n == 1) return(element("first_null"))
    ibex_value_at(value, ibex_row_positions(NULL, quo_env, x, context, state, expr), n, x, state)
}

# Whether the call `expr` makes one text of those of all rows.
ibex_joins_rows <- function(expr, identity) {
    identity %in% c("base::toString", "stringr::str_flatten") ||
        (identity %in% c("base::paste", "base::paste0", "stringr::str_c") && !is.null(expr[["collapse"]]))
}

# The texts of a group's rows with `separator` between them. `text` gives those of a
# row expression, null where R has none. `empty` is what R makes of no rows, and
# `drop` says to leave out the missing ones, which make the result missing otherwise.
ibex_join_rows <- function(arg, text, separator, empty, drop, quo_env, x, context, state, expr) {
    while (rlang::is_call(arg, "(", n = 1L)) arg <- arg[[2L]]
    sorted <- ibex_sorted_rows(arg, quo_env, x, context, state, expr)
    if (is.null(sorted)) {
        state$plain_joins <- TRUE
    } else {
        ibex_order_rows(sorted$key, sorted$descending, quo_env, x, context, state, expr)
        arg <- ibex_without_parentheses(sorted$of)
    }
    once <- is.call(arg) && identical(ibex_call_identity(arg[[1L]], quo_env), "base::unique")
    if (once) arg <- ibex_match_arguments(arg, function(x) NULL)$x
    subset <- if (is.call(arg) && !once) ibex_translate_subset(arg, quo_env, x, context, state)
    kept <- NULL
    if (!is.null(subset)) {
        # A missing condition selects a missing value.
        condition <- subset$condition
        kept <- if (condition$nullable) {
            ibex_fragment("(", ibex_call("is_null", list(condition$code)), " || ", condition$code, ")")
        } else condition$code
    }
    value <- text(if (is.null(subset)) arg else subset$value)
    if (value$aggregate || value$rank || value$ordered || !ibex_uses_column(expr, x, state)) {
        ibex_unsupported("Joining the text of rows natively requires a row expression on a column.", expr)
    }
    if (once) {
        column <- ibex_helper_column(value$code, "String", x, context, state, expr)
        seen <- ibex_helper_column(ibex_call("cumsum", list("1")), "Int64", x, context, state, expr,
                                   c(state$groups, column$name))
        kept <- ibex_fragment(seen, " == 1")
    }
    if (isTRUE(sorted$drop)) {
        absent <- ibex_missing_test(subset$value %||% ibex_translate_reduced(arg, quo_env, x, context, state, expr))
        if (!is.null(absent)) {
            absent <- ibex_fragment("!(", absent, ")")
            kept <- if (is.null(kept)) absent else ibex_fragment("(", kept, " && ", absent, ")")
        }
    }
    code <- value$code
    if (!is.null(kept)) code <- ibex_fragment("case { ", kept, " => ", code, ", else => null }")
    code <- ibex_call("join_text", list(code, ibex_quote_string(separator), default = ibex_quote_string(empty)))
    lost <- value$nullable && !drop
    if (lost) {
        missing <- ibex_call("is_null", list(value$code))
        if (!is.null(kept)) missing <- ibex_fragment("(", kept, " && ", missing, ")")
        code <- ibex_fragment("(case { ", ibex_count_where(missing), " > 0 => null, else => ", code, " })")
    }
    ibex_expr_result(code, "String", lost, TRUE)
}
