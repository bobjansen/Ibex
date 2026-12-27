# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Text functions of base R and stringr.

# The characters that mean something in a regular expression.
ibex_regex_special <- c("\\", "^", "$", ".", "|", "?", "*", "+", "(", ")", "[", "]", "{", "}")

ibex_regex_literal <- function(text) {
    characters <- strsplit(text, "", fixed = TRUE)[[1L]]
    special <- characters %in% ibex_regex_special
    characters[special] <- paste0("\\", characters[special])
    paste(characters, collapse = "")
}

# `pattern` as the RE2 pattern that finds the same, or NULL if it is not certain
# to: base R, stringr and RE2 have three dialects. `flavour` is "base" or
# "stringr". To replace what a pattern finds, it also has to find the same extent:
# base R looks for the longest match and RE2 for the first, which agree when there
# is one way at most to match longer, and the three treat empty matches differently.
ibex_regex_pattern <- function(pattern, flavour, replace = FALSE) {
    line_ends <- "\\n\\v\\f\\r\\x{85}\\x{2028}\\x{2029}"
    characters <- strsplit(enc2utf8(pattern), "", fixed = TRUE)[[1L]]
    n <- length(characters)
    out <- character()
    i <- 1L
    depth <- 0L
    quantifiers <- 0L
    mandatory <- FALSE
    # What came before: "start" of an alternative, an "atom", or something that
    # takes no quantifier.
    before <- "start"
    at <- function(position) if (position <= n) characters[[position]] else ""
    while (i <= n) {
        char <- characters[[i]]
        atom <- NULL
        if (char == "\\") {
            escaped <- at(i + 1L)
            atom <- if (escaped == "d") {
                if (flavour == "base") "[0-9]" else "\\p{Nd}"
            } else if (grepl("^[!-&(-/:;=?@\\[-_{-~]$", escaped, perl = TRUE)) {
                ibex_regex_literal(escaped)
            }
            if (is.null(atom)) return(NULL)
            i <- i + 2L
        } else if (char == "[") {
            class <- ibex_regex_class(characters, i, flavour)
            if (is.null(class)) return(NULL)
            atom <- class$code
            i <- class$after
        } else if (char == ".") {
            atom <- if (flavour == "base") "(?s:.)" else paste0("[^", line_ends, "]")
            i <- i + 1L
        } else if (char == "^") {
            if (before != "start") return(NULL)
            out <- c(out, "^")
            before <- "anchor"
            i <- i + 1L
        } else if (char == "$") {
            # In stringr also before a line end that ends the text.
            if (before == "start" || !at(i + 1L) %in% c("", "|", ")") || (replace && flavour != "base")) return(NULL)
            # Base R misses matches of an alternative to an empty text.
            if (before == "anchor" && n > 2L) return(NULL)
            # Nor is it between a \r and a \n, which RE2 cannot ask for.
            if (flavour != "base" && ("\r" %in% characters || grepl("[^", pattern, fixed = TRUE))) return(NULL)
            out <- c(out, if (flavour == "base") "$" else paste0("(?:\\r\\n|[", line_ends, "])?$"))
            before <- "end"
            i <- i + 1L
        } else if (char %in% c("*", "+", "?", "{")) {
            if (before != "atom") return(NULL)
            count <- char
            if (char == "{") {
                rest <- paste(characters[i:n], collapse = "")
                count <- regmatches(rest, regexpr("^\\{[0-9]{1,3}(,([0-9]{1,3})?)?\\}", rest))
                if (!length(count)) return(NULL)
                limits <- as.integer(regmatches(count, gregexpr("[0-9]+", count))[[1L]])
                if (any(limits > 255L) || is.unsorted(limits)) return(NULL)
                mandatory <- mandatory || limits[[1L]] > 0L
            }
            mandatory <- mandatory || char == "+"
            quantifiers <- quantifiers + 1L
            out <- c(out, count)
            before <- "quantifier"
            i <- i + nchar(count)
        } else if (char == "(") {
            if (replace || at(i + 1L) == "?") return(NULL)
            depth <- depth + 1L
            out <- c(out, "(?:")
            before <- "start"
            i <- i + 1L
        } else if (char %in% c("|", ")")) {
            if (replace || before %in% c("start", "anchor") || (char == ")" && depth == 0L)) return(NULL)
            out <- c(out, char)
            if (char == ")") depth <- depth - 1L
            before <- if (char == ")") "atom" else "start"
            i <- i + 1L
        } else if (char %in% c("]", "}")) {
            return(NULL)
        } else {
            atom <- char
            i <- i + 1L
        }
        if (!is.null(atom)) {
            mandatory <- mandatory || !at(i) %in% c("*", "?", "{")
            out <- c(out, atom)
            before <- "atom"
        }
    }
    if (depth != 0L || before %in% c("start", "anchor") && !(before == "anchor" && !replace)) return(NULL)
    if (replace && (!mandatory || (flavour == "base" && quantifiers > 1L))) return(NULL)
    paste(out, collapse = "")
}

# The bracket expression that starts at `from`, and the position after it.
ibex_regex_class <- function(characters, from, flavour) {
    n <- length(characters)
    i <- from + 1L
    code <- "["
    if (i <= n && characters[[i]] == "^") {
        code <- "[^"
        i <- i + 1L
    }
    first <- i
    while (i <= n && !(characters[[i]] == "]" && i > first)) {
        char <- characters[[i]]
        if (char == "[") {
            rest <- paste(characters[i:n], collapse = "")
            if (flavour != "base" || !startsWith(rest, "[:digit:]")) return(NULL)
            code <- paste0(code, "0-9")
            i <- i + 9L
        } else if (i + 2L <= n && characters[[i + 1L]] == "-" && characters[[i + 2L]] != "]") {
            range <- paste0(char, "-", characters[[i + 2L]])
            if (!grepl("^([a-z]-[a-z]|[A-Z]-[A-Z]|[0-9]-[0-9])$", range, perl = TRUE) ||
                utf8ToInt(char) > utf8ToInt(characters[[i + 2L]])) {
                return(NULL)
            }
            code <- paste0(code, range)
            i <- i + 3L
        } else if (char == "-" && i != first && (i == n || characters[[i + 1L]] != "]")) {
            return(NULL)
        } else if (char %in% c("\\", "&", "^", "]")) {
            # The dialects disagree on these.
            return(NULL)
        } else {
            code <- paste0(code, if (char == "-") "\\-" else char)
            i <- i + 1L
        }
    }
    if (i > n || i == first) return(NULL)
    list(code = paste0(code, "]"), after = i + 1L)
}

# The text `values` is to R, as Ibex code: `na` for a missing one, or a null if NULL.
ibex_as_text <- function(value, expr, na = NULL) {
    code <- switch(value$type,
        String = value$code,
        Categorical = , Int64 = , Date = ibex_call("String", list(value$code)),
        Bool = ibex_fragment("(case { ", value$code, " => \"TRUE\", (!", value$code, ") => \"FALSE\", else => null })"),
        ibex_unsupported(paste0("The text of ", value$type, " values depends on R's formatting."), expr)
    )
    if (value$nullable && !is.null(na)) {
        code <- ibex_call("coalesce", list(code, ibex_quote_string(na)))
        value$nullable <- FALSE
    }
    value$code <- code
    value$type <- "String"
    value$negated_code <- NULL
    value$extremum <- NULL
    value
}

ibex_translate_text <- function(identity, expr, quo_env, x, context, state, inside_aggregate) {
    constant <- ibex_evaluate_constant(expr, quo_env, x, state)
    if (!is.null(constant)) return(constant)

    package <- sub("::.*", "", identity)
    fn <- sub(".*::", "", identity)
    base <- package == "base"
    refuse <- function(problem) ibex_unsupported(paste0("Native ", fn, "() ", problem), expr)
    definition <- if (fn == "as.character") function(x, ...) NULL else getExportedValue(package, fn)
    args <- tryCatch(as.list(match.call(definition, expr, expand.dots = FALSE))[-1L],
                     error = function(e) refuse("needs its usual arguments."))
    only <- function(...) {
        if (length(setdiff(names(args), c(...)))) refuse(paste0("takes no ", setdiff(names(args), c(...))[[1L]], "."))
    }
    # An argument that has one value for the whole table, or the default.
    single <- function(name, default = NULL) {
        if (is.null(args[[name]])) return(default)
        value <- ibex_constant_value(args[[name]], quo_env, x, state)
        if (length(value) != 1L || is.na(value)) refuse(paste0("requires one known value for ", name, "."))
        value
    }
    text_value <- function(name) {
        value <- single(name)
        if (!is.character(value)) refuse(paste0("requires a text for ", name, "."))
        value
    }
    position <- function(name, default = NULL) {
        value <- single(name, default)
        if (!is.numeric(value) || !is.finite(value) || abs(value) > .Machine$integer.max) {
            refuse(paste0("requires a number for ", name, "."))
        }
        trunc(value)
    }
    capture <- function(text) ibex_capture_scalar(state, enc2utf8(as.character(text)), expr)$code
    translate <- function(arg) ibex_translate_expr(arg, quo_env, x, context, state, inside_aggregate)
    # `factors` says whether R reads a factor as its text here.
    subject <- function(name, factors = FALSE) {
        if (is.null(args[[name]])) refuse(paste0("requires ", name, "."))
        value <- translate(args[[name]])
        if (value$type != "String" && !(factors && value$type == "Categorical")) {
            refuse(paste0("does not take ", value$type, " values."))
        }
        ibex_as_text(value, expr)
    }
    result <- function(value, code, type = "String") {
        ibex_expr_result(code, type, value$nullable, value$aggregate, value$refs, value$rank, value$ordered)
    }
    # The pattern to search for, with text put before and after it.
    pattern_code <- function(replace = FALSE, prefix = "", suffix = "") {
        pattern <- text_value("pattern")
        fixed <- if (base) isTRUE(single("fixed", FALSE)) else inherits(pattern, "stringr_fixed")
        if (is.object(pattern) && (!fixed || isTRUE(attr(pattern, "options")$case_insensitive))) {
            refuse("takes a plain pattern or fixed().")
        }
        pattern <- as.character(pattern)
        if (!nzchar(pattern)) refuse("requires a pattern that is not empty.")
        code <- if (fixed) ibex_regex_literal(enc2utf8(pattern)) else ibex_regex_pattern(pattern, package, replace)
        if (is.null(code)) refuse("cannot be sure that Ibex reads this pattern as R does.")
        capture(paste0(prefix, code, suffix))
    }
    replaced <- function(value, all, replacement) {
        literal <- base && isTRUE(single("fixed", FALSE))
        if (!literal && grepl("\\", replacement, fixed = TRUE)) refuse("does not take groups in the replacement.")
        # `$` names a group in the core only.
        replacement <- gsub("$", "$$", replacement, fixed = TRUE)
        result(value, ibex_call("regex_replace", list(value$code, pattern_code(TRUE), capture(replacement),
                                                      if (all) "-1" else "1")))
    }
    # From the `start`th character, counted from one, to the `stop`th.
    part <- function(value, start, stop = Inf) {
        start <- max(start, 1)
        length <- max(stop - start + 1, 0)
        number <- function(n) format(n, scientific = FALSE)
        result(value, ibex_call("substring", c(list(value$code, number(start - 1)),
                                               if (is.finite(length)) list(number(length)))))
    }
    joined <- function(sep, na) {
        parts <- args$...
        if (!length(parts) || any(nzchar(names(parts) %||% ""))) refuse("requires unnamed values.")
        values <- lapply(parts, function(arg) {
            value <- ibex_constant_value(arg, quo_env, x, state)
            if (is.null(value)) return(ibex_as_text(translate(arg), expr, na))
            if (length(value) != 1L || !is.atomic(value)) refuse("joins columns and single values.")
            if (is.na(value) && is.null(na)) refuse("of a missing value is missing.")
            ibex_expr_result(capture(if (is.na(value)) na else value), "String", FALSE)
        })
        any_of <- function(field) any(vapply(values, `[[`, logical(1), field))
        codes <- lapply(values, `[[`, "code")
        if (nzchar(sep)) codes <- head(unlist(lapply(codes, function(code) list(code, capture(sep))), recursive = FALSE), -1L)
        # What a `${}` template in the source becomes. A template itself cannot hold
        # a quoted name.
        ibex_expr_result(ibex_call("__interp", codes), "String", any_of("nullable"), any_of("aggregate"),
                         unlist(lapply(values, `[[`, "refs"), use.names = FALSE), any_of("rank"), any_of("ordered"))
    }

    switch(fn,
        grepl = {
            only("pattern", "x", "fixed")
            value <- subject("x", factors = TRUE)
            code <- ibex_call("regex_contains", list(value$code, pattern_code()))
            # A missing text does not match.
            if (value$nullable) code <- ibex_call("coalesce", list(code, "false"))
            value$nullable <- FALSE
            result(value, code, "Bool")
        },
        sub = , gsub = {
            only("pattern", "replacement", "x", "fixed")
            replaced(subject("x", factors = TRUE), fn == "gsub", text_value("replacement"))
        },
        startsWith = , endsWith = {
            name <- if (fn == "startsWith") "prefix" else "suffix"
            literal <- ibex_regex_literal(enc2utf8(text_value(name)))
            value <- subject("x")
            pattern <- if (fn == "startsWith") paste0("^", literal) else paste0(literal, "$")
            result(value, ibex_call("regex_contains", list(value$code, capture(pattern))), "Bool")
        },
        nchar = {
            only("x")
            value <- subject("x")
            result(value, ibex_call("length", list(value$code)), "Int64")
        },
        substr = part(subject("x", factors = TRUE), position("start"), position("stop")),
        substring = part(subject("text", factors = TRUE), position("first"), position("last", 1000000L)),
        trimws = {
            only("x", "which")
            value <- subject("x", factors = TRUE)
            strip <- switch(single("which", "both"), both = "strip_chars", left = "strip_chars_start",
                            right = "strip_chars_end", refuse("requires both, left or right."))
            result(value, ibex_call(strip, list(value$code, capture(" \t\r\n"))))
        },
        as.character = {
            only("x")
            ibex_as_text(translate(args$x), expr)
        },
        paste = , paste0 = {
            only("...", "sep")
            joined(if (fn == "paste0") "" else as.character(single("sep", " ")), "NA")
        },
        str_detect = , str_starts = , str_ends = {
            only("string", "pattern")
            value <- subject("string")
            code <- if (fn == "str_detect") {
                pattern_code()
            } else if (fn == "str_starts") {
                pattern_code(prefix = "^(?:", suffix = ")")
            } else {
                if (!inherits(text_value("pattern"), "stringr_fixed")) refuse("requires a fixed() pattern.")
                pattern_code(suffix = "$")
            }
            result(value, ibex_call("regex_contains", list(value$code, code)), "Bool")
        },
        str_replace = , str_replace_all = {
            only("string", "pattern", "replacement")
            replaced(subject("string"), fn == "str_replace_all", text_value("replacement"))
        },
        str_remove = , str_remove_all = {
            only("string", "pattern")
            replaced(subject("string"), fn == "str_remove_all", "")
        },
        str_length = {
            value <- subject("string")
            result(value, ibex_call("length", list(value$code)), "Int64")
        },
        str_sub = {
            only("string", "start", "end")
            start <- position("start", 1L)
            end <- position("end", -1L)
            if (start < 1 || (end < 1 && end != -1)) refuse("counts from the start of the text only.")
            part(subject("string"), start, if (end == -1) Inf else end)
        },
        str_trim = {
            only("string", "side")
            value <- subject("string")
            strip <- switch(single("side", "both"), both = "strip_chars", left = "strip_chars_start",
                            right = "strip_chars_end", refuse("requires both, left or right."))
            result(value, ibex_call(strip, list(value$code)))
        },
        str_c = {
            only("...", "sep")
            joined(as.character(single("sep", "")), NULL)
        },
        refuse("has no translation.")
    )
}
