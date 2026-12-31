# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Functions of numbers, casts, and the conditionals that compare with values.

ibex_unary_math <- c("log2", "log10", "log1p", "expm1", "sin", "cos", "tan", "asin", "acos", "atan",
                     "sinh", "cosh", "tanh")

ibex_number_calls <- list(
    base = c(ibex_unary_math, "atan2", "round", "signif", "sign", "xor", "is.finite", "is.infinite",
             "as.integer", "as.numeric", "as.double", "as.logical", "replace"),
    dplyr = c("near", "na_if", "case_match", "recode", "recode_values", "replace_values", "replace_when"),
    tidyr = "replace_na"
)

ibex_number_identities <- function() {
    paste0(rep(names(ibex_number_calls), lengths(ibex_number_calls)), "::",
           unlist(ibex_number_calls, use.names = FALSE))
}

# `code`, computed from `values`.
ibex_result_of <- function(values, code, type, nullable = NULL) {
    any_of <- function(what) any(vapply(values, `[[`, logical(1), what))
    ibex_expr_result(code, type, nullable %||% any_of("nullable"), any_of("aggregate"),
                     unlist(lapply(values, `[[`, "refs"), use.names = FALSE), any_of("rank"), any_of("ordered"))
}

# The captured constant that `value` is, or NULL.
ibex_captured <- function(value, state) {
    if (is.list(value$code) && identical(value$code$kind, "capture")) state$scalars[[value$code$id]]
}

# `value` as an operand of a numeric function, a logical counted as in R.
ibex_number_operand <- function(value, state, expr) {
    value <- ibex_arithmetic_operand(ibex_adapt_na(value, "Float64", state, expr), expr)
    if (!value$type %in% c("Int64", "Float64")) {
        ibex_unsupported(paste0("A numeric function does not take ", value$type, " values."), expr)
    }
    value
}

ibex_as_double <- function(value) {
    if (value$type == "Int64") value$code <- ibex_call("Float64", list(value$code))
    value$type <- "Float64"
    value
}

# `left ^ right`, a double as in R.
ibex_translate_power <- function(left, right, state, expr) {
    left <- ibex_number_operand(left, state, expr)
    right <- ibex_number_operand(right, state, expr)
    constant <- ibex_fold_captures("^", list(left, right), state, expr)
    if (!is.null(constant)) return(constant)
    base <- ibex_captured(left, state)
    exponent <- ibex_captured(right, state)
    if (isTRUE(exponent == 2)) {
        state$scalars[[right$code$id]] <- NULL
        left <- ibex_as_double(left)
        return(ibex_result_of(list(left), ibex_fragment("(", left$code, " * ", left$code, ")"), "Float64"))
    }
    code <- ibex_call("pow", list(left$code, right$code))
    # In R `NA ^ 0` and `1 ^ NA` are one. The core gives null for any null.
    equals <- function(value, number) {
        ibex_fragment(value$code, " == ", number, if (value$type == "Float64") ".0" else "", " => 1.0, ")
    }
    ones <- c(if (left$nullable && (is.null(exponent) || isTRUE(exponent == 0))) list(equals(right, "0")),
              if (right$nullable && (is.null(base) || isTRUE(base == 1))) list(equals(left, "1")))
    if (length(ones)) {
        code <- do.call(ibex_fragment, c(list("(case { "), ones, list("else => ", code, " })")))
    }
    ibex_result_of(list(left, right), code, "Float64")
}

# The arguments of the call `expr` by the names of `signature`, a function.
# Those that `signature` gives a value are optional.
ibex_match_arguments <- function(expr, signature) {
    matched <- tryCatch(as.list(match.call(signature, expr, expand.dots = FALSE))[-1L], error = function(e) NULL)
    required <- names(Filter(function(default) identical(default, quote(expr = )), as.list(formals(signature))))
    if (is.null(matched) || !all(setdiff(required, "...") %in% names(matched))) {
        ibex_unsupported(paste0("Unsupported arguments to `", rlang::as_label(expr[[1L]]), "()`."), expr)
    }
    matched
}

ibex_translate_number <- function(identity, expr, quo_env, x, context, state, inside_aggregate, drops_missing) {
    fn <- sub(".*::", "", identity)
    arguments <- function(signature) ibex_match_arguments(expr, signature)
    translate <- function(arg) ibex_translate_expr(arg, quo_env, x, context, state, inside_aggregate)
    number <- function(arg) ibex_number_operand(translate(arg), state, expr)

    if (fn %in% c("as.numeric", "as.double") && length(expr) == 2L && is.call(expr[[2L]]) &&
        identical(ibex_call_identity(expr[[2L]][[1L]], quo_env), "base::scale")) {
        return(ibex_translate_scale(expr[[2L]], quo_env, x, context, state, expr))
    }
    if (fn %in% ibex_unary_math) {
        value <- number(arguments(function(x) NULL)$x)
        return(ibex_result_of(list(value), ibex_call(fn, list(value$code)), "Float64"))
    }
    if (fn == "log") {
        args <- arguments(function(x, base) NULL)
        value <- number(args$x)
        base <- number(args$base)
        constant <- ibex_captured(base, state)
        if (isTRUE(constant == 2) || isTRUE(constant == 10)) {
            state$scalars[[base$code$id]] <- NULL
            return(ibex_result_of(list(value), ibex_call(paste0("log", constant), list(value$code)), "Float64"))
        }
        code <- ibex_fragment("(", ibex_call("log", list(value$code)), " / ", ibex_call("log", list(base$code)), ")")
        return(ibex_result_of(list(value, base), code, "Float64"))
    }
    if (fn == "atan2") {
        args <- arguments(function(y, x) NULL)
        values <- list(number(args$y), number(args$x))
        return(ibex_result_of(values, ibex_call(fn, lapply(values, `[[`, "code")), "Float64"))
    }
    if (fn %in% c("round", "signif")) {
        args <- arguments(if (fn == "round") function(x, digits = 0) NULL else function(x, digits = 6) NULL)
        values <- list(number(args$x), number(args$digits %||% if (fn == "round") 0L else 6L))
        code <- ibex_call(if (fn == "round") "round_digits" else "round_significant", lapply(values, `[[`, "code"))
        return(ibex_result_of(values, code, "Float64"))
    }
    if (fn == "sign") {
        value <- number(arguments(function(x) NULL)$x)
        code <- ibex_fragment("(case { ", value$code, " > 0 => 1.0, ", value$code, " < 0 => -1.0, else => ",
                              ibex_as_double(value)$code, " + 0.0 })")
        return(ibex_result_of(list(value), code, "Float64"))
    }
    if (fn == "near") {
        args <- arguments(function(x, y, tol = NULL) NULL)
        tol <- args$tol %||% .Machine$double.eps^0.5
        state$drops_missing <- drops_missing
        return(translate(rlang::expr(base::abs((!!args$x) - (!!args$y)) < !!tol)))
    }
    if (fn == "xor") {
        args <- arguments(function(x, y) NULL)
        values <- lapply(list(args$x, args$y), function(arg) {
            ibex_logical_operand(ibex_adapt_na(translate(arg), "Bool", state, expr), state, expr)
        })
        return(ibex_result_of(values, ibex_fragment("(", values[[1L]]$code, " != ", values[[2L]]$code, ")"), "Bool"))
    }
    if (fn %in% c("is.finite", "is.infinite")) {
        value <- translate(arguments(function(x) NULL)$x)
        ibex_refuse_infinite_time(list(value), expr)
        if (value$type == "Float64") {
            # Taken from itself, only a finite number leaves zero.
            test <- if (fn == "is.finite") ibex_fragment(value$code, " - ", value$code, " == 0.0") else
                ibex_fragment(ibex_call("abs", list(value$code)), " == 1.0 / 0.0")
            # False for a missing number too: `null && false` is false.
            present <- if (value$nullable) ibex_fragment(" && !", ibex_call("is_null", list(value$code))) else ""
            return(ibex_result_of(list(value), ibex_fragment("(", test, present, ")"), "Bool", FALSE))
        }
        if (!value$type %in% c("Int64", "Bool")) {
            ibex_unsupported(paste0("Native ", fn, "() does not take ", value$type, " values."), expr)
        }
        if (fn == "is.infinite") return(ibex_expr_result("false", "Bool", FALSE, refs = value$refs))
        return(ibex_result_of(list(value), ibex_fragment("(!", ibex_call("is_null", list(value$code)), ")"),
                              "Bool", FALSE))
    }
    if (fn %in% c("as.numeric", "as.double", "as.integer")) {
        args <- arguments(function(x, units = NULL) NULL)
        difference <- ibex_translate_difference(args$x, args$units, quo_env, x, context, state, inside_aggregate, expr)
        if (!is.null(difference)) return(if (fn == "as.integer") ibex_translate_cast(fn, difference, state, expr) else difference)
        # As a number, a difference of dates has no unit but the day.
        state$compared_difference <- ibex_is_difference(args$x)
    }
    if (startsWith(fn, "as.")) return(ibex_translate_cast(fn, translate(arguments(function(x) NULL)$x), state, expr))
    if (fn == "na_if") return(ibex_translate_na_if(arguments(function(x, y) NULL), translate, state, expr))
    if (fn == "replace_na") {
        args <- arguments(function(data, replace) NULL)
        return(ibex_translate_replace_na(translate(args$data), args$replace, quo_env, state, expr))
    }

    columns <- c(x$schema$names, state$created)
    if (fn == "replace") {
        args <- arguments(function(x, list, values) NULL)
        if (any(all.vars(args$values) %in% columns)) {
            ibex_unsupported("Native replace() puts in one constant.", expr)
        }
        return(translate(rlang::expr(dplyr::if_else(!!args$list, !!args$values, !!args$x, missing = !!args$x))))
    }
    ibex_translate_recode(fn, arguments, translate, columns, quo_env, expr)
}

# as.integer(), as.numeric() and as.logical(). What R gives as NA with a warning
# is missing without one.
ibex_translate_cast <- function(fn, value, state, expr) {
    to_number <- function(value) {
        if (value$type == "String") {
            value$code <- ibex_call("Float64", list(value$code, default = "null"))
            value$type <- "Float64"
            value$nullable <- TRUE
            return(value)
        }
        ibex_refuse_infinite_time(list(value), expr)
        ibex_number_operand(ibex_times_to_numbers(list(value), state, expr)[[1L]], state, expr)
    }
    type <- switch(fn, as.integer = "Int64", as.logical = "Bool", "Float64")
    if (ibex_is_known_factor(value) && fn != "as.logical") {
        # The number of a factor is that of its level, from 1.
        value <- ibex_level_operand(value, state)
        value$code <- ibex_fragment("(", value$code, " + 1)")
    }
    if (isTRUE(value$plain_na)) return(ibex_adapt_na(value, type, state, expr))
    # R casts a constant, unless that comes with a warning for the user to see.
    if (!is.null(ibex_captured(value, state))) ibex_unsupported("The cast of this constant is not native.", expr)
    if (type == "Float64") {
        value <- ibex_as_double(to_number(value))
        return(ibex_result_of(list(value), value$code, type))
    }
    if (type == "Bool") {
        if (value$type == "Bool") return(value)
        if (value$type == "String") {
            is_one_of <- function(texts) ibex_call("is_in", list(value$code, ibex_capture_series(state, texts)))
            code <- ibex_fragment("(case { ", is_one_of(c("T", "TRUE", "true", "True")), " => true, ",
                                  is_one_of(c("F", "FALSE", "false", "False")), " => false, else => null })")
            return(ibex_result_of(list(value), code, type, TRUE))
        }
        value <- ibex_null_nan_operand(ibex_number_operand(value, state, expr))
        return(ibex_result_of(list(value), ibex_fragment("(", value$code, " != 0)"), type))
    }
    if (value$type == "Date") {
        ibex_refuse_infinite_time(list(value), expr)
        return(ibex_result_of(list(value), ibex_fragment("(", value$code, " - date\"1970-01-01\")"), type))
    }
    value <- to_number(value)
    if (value$type == "Int64") return(ibex_result_of(list(value), value$code, type))
    # An R integer has 32 bits, and its lowest value stands for NA.
    whole <- ibex_call("Int64", list(ibex_call("trunc", list(value$code)), default = "null"))
    code <- ibex_fragment("(case { ", ibex_call("abs", list(value$code)), " < 2147483648.0 => ", whole,
                          ", else => null })")
    ibex_result_of(list(value), code, type, TRUE)
}

ibex_translate_na_if <- function(args, translate, state, expr) {
    value <- translate(args$x)
    of <- translate(args$y)
    ibex_refuse_infinite_time(list(value, of), expr)
    if (isTRUE(of$plain_na)) {
        state$scalars[[of$code$id]] <- NULL
        return(value)
    }
    # dplyr gives `y` the type of `x`.
    captured <- ibex_captured(of, state)
    if (value$type == "Int64" && of$type == "Float64" && isTRUE(captured == trunc(captured)) &&
        abs(captured) <= .Machine$integer.max) {
        state$scalars[[of$code$id]] <- NULL
        of <- ibex_capture_scalar(state, as.integer(captured), expr)
    }
    same <- value$type == of$type || (value$type == "Float64" && of$type == "Int64")
    if (!same || !value$type %in% c("Int64", "Float64", "Bool", "String", "Date", "Timestamp")) {
        ibex_unsupported("Native na_if() requires values of one type, and no factors.", expr)
    }
    if (!length(value$refs) && length(of$refs)) {
        ibex_unsupported("Native na_if() cannot recycle its first argument.", expr)
    }
    equal <- ibex_fragment(value$code, " == ", of$code)
    if (value$type == "Float64" && of$type == "Float64" && is.null(captured)) {
        # Two NaN are equal here.
        equal <- ibex_fragment(equal, " || (", ibex_call("is_nan", list(value$code)), " && ",
                               ibex_call("is_nan", list(of$code)), ")")
    }
    code <- ibex_fragment("(case { ", equal, " => null, else => ", value$code, " })")
    if (value$type == "Timestamp") {
        code$zone_arms <- list(value$code)
        code$first_zone <- FALSE
    }
    ibex_result_of(list(value, of), code, value$type, TRUE)
}

ibex_translate_replace_na <- function(value, replace, quo_env, state, expr) {
    if (!value$type %in% c("Int64", "Float64", "Bool", "String")) {
        ibex_unsupported(paste0("Native replace_na() does not take ", value$type, " values."), expr)
    }
    # tidyr checks the replacement, and gives it the type of the column.
    missing <- switch(value$type, Int64 = NA_integer_, Float64 = NA_real_, Bool = NA, String = NA_character_)
    replacement <- tryCatch(tidyr::replace_na(missing, rlang::eval_bare(replace, quo_env)), error = function(e) {
        ibex_unsupported("Native replace_na() requires one constant of the type of the column.", expr)
    })
    if (is.na(replacement)) return(value)
    value <- ibex_null_nan_operand(value)
    ibex_result_of(list(value), ibex_call("coalesce", list(value$code, ibex_capture_scalar(state, replacement, expr)$code)),
                   value$type, FALSE)
}

# The functions that map values to others, as the case_when() they equal.
ibex_translate_recode <- function(fn, arguments, translate, columns, quo_env, expr) {
    formulas <- function(cases) {
        if (!length(cases) || any(nzchar(names(cases) %||% "")) ||
            !all(vapply(cases, rlang::is_formula, logical(1), lhs = TRUE))) {
            ibex_unsupported(paste0("Native ", fn, "() requires `values ~ result` cases."), expr)
        }
        cases
    }
    case_when <- function(cases, default) {
        translate(rlang::call2("case_when", !!!unname(cases), .default = default, .ns = "dplyr"))
    }
    matching <- function(x, cases) {
        type <- translate(x)$type
        lapply(cases, function(case) {
            # `%in%` reads these from the environment, where a column would be another thing.
            if (any(all.vars(case[[2L]]) %in% columns)) {
                ibex_unsupported(paste0("Native ", fn, "() compares with constants."), expr)
            }
            # dplyr turns a NaN into the NA of another type.
            if (type != "Float64" && any(is.nan(tryCatch(rlang::eval_bare(case[[2L]], quo_env), error = function(e) NA)))) {
                ibex_unsupported(paste0("Native ", fn, "() compares only decimals with NaN."), expr)
            }
            call("~", call("%in%", x, case[[2L]]), case[[3L]])
        })
    }
    if (fn == "case_match") {
        args <- arguments(function(.x, ..., .default = NULL, .ptype = NULL) NULL)
        if (!is.null(args$.ptype)) ibex_unsupported("`.ptype` is not native.", expr)
        return(case_when(matching(args$.x, formulas(args$...)), args$.default))
    }
    if (fn == "recode_values") {
        args <- arguments(function(x, ..., from = NULL, to = NULL, default = NULL, unmatched = "default",
                                   ptype = NULL) NULL)
        if (length(setdiff(names(args), c("x", "...", "default")))) {
            ibex_unsupported("Native recode_values() takes formulas and a default.", expr)
        }
        return(case_when(matching(args$x, formulas(args$...)), args$default))
    }
    if (fn %in% c("replace_values", "replace_when")) {
        args <- arguments(function(x, ..., from = NULL, to = NULL) NULL)
        if (length(setdiff(names(args), c("x", "...")))) {
            ibex_unsupported(paste0("Native ", fn, "() takes formulas."), expr)
        }
        cases <- formulas(args$...)
        type <- translate(args$x)$type
        value <- case_when(if (fn == "replace_when") cases else matching(args$x, cases), args$x)
        # The result has the type of `x`.
        if (!identical(value$type, type)) {
            ibex_unsupported(paste0("Native ", fn, "() requires results of the type of its first argument."), expr)
        }
        return(value)
    }

    # recode() of text, where each argument is named after the value it replaces.
    args <- arguments(function(.x, ..., .default = NULL, .missing = NULL) NULL)
    values <- args$...
    if (!length(values) || !all(nzchar(names(values) %||% "")) ||
        any(vapply(values, identical, logical(1), NA))) {
        ibex_unsupported("Native recode() requires named replacements of one type.", expr)
    }
    if (translate(args$.x)$type != "String") ibex_unsupported("Native recode() requires a text column.", expr)
    keeps_others <- is.null(args$.default)
    if (keeps_others && !all(vapply(values, is.character, logical(1)))) {
        ibex_unsupported("Native recode() without `.default` requires text to replace text.", expr)
    }
    cases <- Map(function(name, value) call("~", call("==", args$.x, name), value), names(values), values)
    if (!keeps_others || !is.null(args$.missing)) {
        cases <- c(list(call("~", rlang::expr(base::is.na(!!args$.x)), args$.missing %||% NA)), cases)
    }
    case_when(cases, args$.default %||% args$.x)
}
