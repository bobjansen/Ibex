# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Calls to functions the user wrote. `f(price)`, with
# `f <- function(v) (v - mean(v)) / sd(v)`, becomes the body of `f` with `price`
# for `v`, and that is translated instead of the call. The result has to be what R
# computes, so a name keeps the meaning it has where it was written:
#
# - in the argument of a call, a name is a column first, as anywhere in a verb;
# - in the body, a name is never a column. It is a parameter, a local variable, or
#   a value found from the environment of the function.

# Calls in a body whose value depends on how the function was called, or that do
# not evaluate their arguments as R code normally does.
ibex_opaque_calls <- c(
    "function", "~", "if", "for", "while", "repeat", "<<-", "->>", "<-", "=", "{", "return", "on.exit",
    "substitute", "quote", "bquote", "missing", "match.arg", "match.call", "match.fun", "nargs", "deparse", "deparse1",
    "sys.call", "sys.function", "sys.frame", "parent.frame", "environment", "Recall", "UseMethod", "NextMethod",
    "standardGeneric", "get", "get0", "mget", "dynGet", "exists", "assign", "eval", "evalq", "eval.parent", "local", "with", "within",
    "delayedAssign", "force", "...length", "...elt", "...names", ".Internal", ".Call", ".External", ".External2", ".C", ".Fortran",
    "enquo", "enquos", "enexpr", "enexprs", "ensym", "ensyms", "expr", "exprs", "quo", "quos", "inject", "eval_tidy", "eval_bare",
    "across", "pick", "if_any", "if_all", "cur_column", "cur_data", "cur_data_all", "cur_group"
)

# How deep calls may nest, which a function that calls itself runs into.
ibex_max_function_depth <- 20L

# The closure that `head` calls, or NULL.
ibex_called_closure <- function(head, env) {
    fn <- if (is.symbol(head)) {
        ibex_called_function(as.character(head), env)
    } else {
        while (rlang::is_call(head, "(", n = 1L)) head <- head[[2L]]
        if (rlang::is_call(head, c("function", "::", ":::"))) tryCatch(eval(head, env), error = function(e) NULL)
    }
    if (rlang::is_closure(fn)) fn
}

# Whether `head` is a function written in the verb itself. Its body sees the columns.
ibex_is_lambda <- function(head) {
    while (rlang::is_call(head, "(", n = 1L)) head <- head[[2L]]
    rlang::is_call(head, "function")
}

# The names that `expr` uses for functions and for variables.
ibex_used_names <- function(expr) {
    functions <- variables <- character()
    walk <- function(expr) {
        if (rlang::is_missing(expr)) return()
        if (is.symbol(expr)) {
            variables <<- c(variables, as.character(expr))
        } else if (is.call(expr)) {
            head <- expr[[1L]]
            if (is.symbol(head)) functions <<- c(functions, as.character(head)) else walk(head)
            if (rlang::is_call(expr, c("::", ":::"))) return()
            for (part in as.list(expr)[-1L]) walk(part)
        } else if (is.pairlist(expr)) {
            for (part in as.list(expr)) walk(part)
        }
    }
    walk(expr)
    list(functions = unique(functions), variables = unique(variables))
}

# `call`, a call to the closure `fn`, as an expression without that call, and the
# environment to translate it in. `lambda` says that `fn` was written in the verb.
ibex_expand_call <- function(call, fn, lambda, quo_env, x, state) {
    refuse <- function(message, expr = call) ibex_unsupported(message, expr)
    columns <- c(x$schema$names, state$created)
    fn_env <- environment(fn)
    formals <- as.list(formals(fn))

    # A quosure from the same place says nothing that the bare expression does not.
    call[-1L] <- lapply(as.list(call)[-1L], function(arg) {
        if (!rlang::is_missing(arg) && rlang::is_quosure(arg) && !is.null(rlang::quo_get_expr(arg)) &&
            identical(rlang::quo_get_env(arg), quo_env)) rlang::quo_get_expr(arg) else arg
    })
    if (any(vapply(as.list(call)[-1L], identical, logical(1), quote(...)))) {
        refuse("The `...` of another function is not native.")
    }
    matched <- tryCatch(match.call(fn, call, expand.dots = FALSE),
                        error = function(e) refuse(conditionMessage(e)))
    given <- as.list(matched)[-1L]
    dots <- as.list(given[["..."]])
    given[["..."]] <- NULL
    given <- Filter(function(arg) !rlang::is_missing(arg), given)

    env <- new.env(parent = quo_env)
    # Bind `value` to a name that is nowhere else, and return the name.
    bind <- function(value, label) {
        state$bound <- (state$bound %||% 0) + 1
        name <- paste0(".ibex_", label, "_", state$bound)
        env[[name]] <- value
        as.name(name)
    }
    # R evaluates an argument or a local variable once, however often it is used.
    once <- function(expr, label) {
        if (!is.call(expr) || rlang::is_quosure(expr) || rlang::is_call(expr, c("function", "::", ":::"))) return(expr)
        value <- ibex_constant_value(expr, env, x, state)
        if (is.null(value)) expr else if (length(value) == 1L && !is.object(value)) unname(value) else bind(value, label)
    }

    dots <- lapply(dots, once, "dots")
    argument_names <- ibex_used_names(as.call(c(list(as.name("(")), unname(given), unname(dots))))
    # The expressions that names of the function stand for, filled as they are used.
    values <- new.env(parent = emptyenv())
    locals <- character()
    read <- character()
    pending <- character()

    lookup <- function(name) {
        if (!is.null(values[[name]])) return(values[[name]])
        if (name %in% pending) refuse(paste0("The default of `", name, "` refers to itself."))
        if (name %in% names(given)) {
            values[[name]] <- once(given[[name]], name)
        } else {
            default <- formals[[name]]
            if (rlang::is_missing(default)) refuse(paste0("Argument `", name, "` is missing, with no default."))
            if (is.null(default)) refuse(paste0("Argument `", name, "` is NULL."))
            # R evaluates a default at its first use, when a variable may have changed.
            if (any(all.vars(default) %in% assigned)) {
                refuse(paste0("The default of `", name, "` uses a variable that the function assigns."))
            }
            pending <<- c(pending, name)
            values[[name]] <- once(rewrite(default), name)
            pending <<- setdiff(pending, name)
        }
        values[[name]]
    }
    own <- function(name) name %in% c(setdiff(names(formals), "..."), locals)
    # A variable that is neither: one from the environment of the function.
    free_variable <- function(name) {
        if (lambda) return(as.name(name))
        if (name %in% c(".data", ".env")) refuse("A function does not see the pronouns of the verb.", as.name(name))
        value <- tryCatch(rlang::env_get(fn_env, name, inherit = TRUE),
                          error = function(e) refuse(paste0("Unknown R name `", name, "`."), as.name(name)))
        if (!name %in% columns) {
            here <- tryCatch(rlang::env_get(quo_env, name, inherit = TRUE), error = function(e) NULL)
            if (identical(here, value)) return(as.name(name))
        }
        bind(value, name)
    }
    # A function that the body calls, by a name that has to find it from `env`.
    free_function <- function(name) {
        if (lambda) return()
        value <- ibex_called_function(name, fn_env)
        if (is.null(value)) refuse(paste0("Unknown function `", name, "`."))
        if (identical(ibex_called_function(name, env), value)) return()
        if (name %in% argument_names$functions || !is.null(env[[name]])) {
            refuse(paste0("`", name, "` is one function here and another inside the function."))
        }
        env[[name]] <- value
    }
    # R skips a variable that is not a function when it looks for one to call.
    is_function <- function(expr) {
        if (is.symbol(expr)) {
            name <- as.character(expr)
            return(!name %in% columns && !is.null(ibex_called_function(name, env)))
        }
        rlang::is_call(expr, c("function", "::", ":::"))
    }
    uses_own <- function(expr) any(all.names(expr) %in% c(names(formals), locals))

    rewrite <- function(expr) {
        if (rlang::is_missing(expr)) return(expr)
        if (is.symbol(expr)) {
            name <- as.character(expr)
            if (identical(name, "...") || grepl("^\\.\\.[0-9]+$", name)) refuse("This use of `...` is not native.")
            if (!own(name)) return(free_variable(name))
            read <<- union(read, name)
            return(lookup(name))
        }
        if (!is.call(expr)) return(expr)
        head <- expr[[1L]]
        if (rlang::is_call(expr, c("::", ":::"))) return(expr)
        name <- if (is.symbol(head)) as.character(head)
        if (rlang::is_call(head, "::")) {
            if (as.character(head[[3L]]) %in% ibex_opaque_calls) refuse("Its body is more than an expression.", expr)
        } else if (is.null(name) || (name %in% ibex_opaque_calls && !own(name))) {
            refuse("Its body is more than an expression.", expr)
        } else if (own(name) && is_function(lookup(name))) {
            # A function passed as an argument.
            head <- rewrite(head)
        } else {
            free_function(name)
        }
        if (!is.null(name) && name %in% c("$", "[[", "@")) {
            # An element of a list the function knows, such as `limits$low`.
            if (!lambda && !uses_own(expr)) {
                value <- tryCatch(rlang::eval_bare(expr, fn_env), error = function(e) refuse(conditionMessage(e), expr))
                return(bind(value, "element"))
            }
            if (name != "[[") {
                expr[[2L]] <- rewrite(expr[[2L]])
                return(expr)
            }
        }
        args <- as.list(expr)[-1L]
        rewritten <- list()
        for (i in seq_along(args)) {
            part <- if (identical(args[[i]], quote(...))) dots else {
                stats::setNames(list(rewrite(args[[i]])), names(args)[i])
            }
            rewritten <- c(rewritten, part)
        }
        as.call(c(list(head), rewritten))
    }

    body <- body(fn)
    statements <- if (rlang::is_call(body, "{")) as.list(body)[-1L] else list(body)
    while (length(statements) == 1L && rlang::is_call(statements[[1L]], "{")) statements <- as.list(statements[[1L]])[-1L]
    if (!length(statements)) refuse("The function has no body.")
    assignment <- function(statement) {
        rlang::is_call(statement, c("<-", "="), n = 2L) && is.symbol(statement[[2L]])
    }
    assigned <- unlist(lapply(Filter(assignment, statements), function(statement) as.character(statement[[2L]])))
    last <- length(statements)
    for (statement in statements[-last]) {
        if (!assignment(statement)) refuse("Its body is more than an expression.", statement)
        name <- as.character(statement[[2L]])
        # What is not used may still stop, or warn.
        if (name %in% locals && !name %in% read) refuse(paste0("`", name, "` is assigned but not used."), statement)
        value <- once(rewrite(statement[[3L]]), name)
        if (is.null(value)) refuse(paste0("`", name, "` is NULL."), statement)
        # An argument used for the first time later would still see the old value.
        values[[name]] <- value
        locals <- union(locals, name)
        read <- setdiff(read, name)
    }
    result <- statements[[last]]
    if (rlang::is_call(result, "return", n = 1L)) result <- result[[2L]]
    if (assignment(result)) result <- result[[3L]]
    result <- rewrite(result)
    unused <- setdiff(locals, read)
    if (length(unused)) refuse(paste0("`", unused[[1L]], "` is assigned but not used."))
    if (length(all.names(result)) > 5000L) refuse("Its body is too long once written out.")
    list(expr = result, env = env)
}

# The translation of `call` through the body of the function it calls, or NULL if
# that function is not written in R.
ibex_translate_function <- function(call, quo_env, x, context, state, inside_aggregate, drops_missing) {
    fn <- ibex_called_closure(call[[1L]], quo_env)
    if (is.null(fn)) return(NULL)
    depth <- state$function_depth %||% 0L
    if (depth >= ibex_max_function_depth) ibex_unsupported("Calls of functions nest too deep.", call)
    state$function_depth <- depth + 1L
    on.exit(state$function_depth <- depth)
    tryCatch({
        expanded <- ibex_expand_call(call, fn, ibex_is_lambda(call[[1L]]), quo_env, x, state)
        state$drops_missing <- drops_missing
        ibex_translate_expr(expanded$expr, expanded$env, x, context, state, inside_aggregate)
    }, ibex_unsupported = function(e) {
        # Name the call the user wrote, and what in the function is in the way.
        if (depth > 0L) stop(e)
        reason <- conditionMessage(e)
        label <- rlang::expr_text(call)
        if (!is.null(e$expression) && !identical(e$expression, label)) {
            reason <- paste0("At `", gsub("\\.ibex_(.+?)_[0-9]+", "\\1", e$expression, perl = TRUE), "`: ", reason)
        }
        ibex_unsupported(paste0("The function is not native. ", reason), call)
    })
}
