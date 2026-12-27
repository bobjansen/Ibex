# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Text functions of base R and stringr.

# The text `values` is to R, as Ibex code: `na` for a missing one, or a null if NULL.
ibex_as_text <- function(value, expr, na = NULL, x = NULL, state = NULL) {
    if (value$type == "Timestamp" && !is.null(state)) value <- ibex_time_as_text(value, x, state, expr)
    code <- switch(value$type,
        String = value$code,
        Categorical = , Int64 = , Date = ibex_call("String", list(value$code)),
        Float64 = ibex_call("__ibex_r_number", list(value$code)),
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

# A time as as.character() writes it: without the clock at midnight, and with a
# fraction of a second where there is one.
ibex_time_as_text <- function(value, x, state, expr) {
    ibex_refuse_infinite_time(list(value), expr)
    wall <- ibex_wall_clock(value, x, state, expr)$code
    nanos <- ibex_since_epoch(wall)
    written <- function(format) ibex_call("strftime", list(wall, ibex_quote_text(format)))
    fraction <- ibex_call("__ibex_r_number", list(ibex_fragment("(", ibex_call("floordiv", list(
        ibex_floormod(ibex_fragment("(", nanos, " + 500)"), 1e9), "1000")), " / 1000000.0)")))
    code <- ibex_fragment(
        "(case { ", ibex_floormod(nanos, 8.64e13), " == 0 => ", written("%Y-%m-%d"), ", ",
        ibex_floormod(nanos, 1e9), " < 500 => ", written("%Y-%m-%d %H:%M:%S"), ", else => ",
        ibex_call("__interp", list(written("%Y-%m-%d %H:%M:%S"), ibex_call("substring", list(fraction, "1")))), " })")
    ibex_result_of(list(value), code, "String")
}

ibex_translate_text <- function(identity, expr, quo_env, x, context, state, inside_aggregate) {
    constant <- ibex_evaluate_constant(expr, quo_env, x, state)
    if (!is.null(constant)) return(constant)

    package <- sub("::.*", "", identity)
    fn <- sub(".*::", "", identity)
    base <- package == "base"
    refuse <- function(problem) ibex_unsupported(paste0("Native ", fn, "() ", problem), expr)
    definition <- switch(fn, as.character = function(x, ...) NULL, str_locate = function(string, pattern, column) NULL,
                         getExportedValue(package, fn))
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
    text_value <- function(name, default = NULL) {
        value <- single(name, default)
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
    if (ibex_joins_rows(expr, identity)) {
        if (inside_aggregate) refuse("cannot be inside another summary.")
        separator <- if (fn == "toString") ", " else text_value("collapse", if (fn == "str_flatten") "")
        na <- if (base) "NA"
        text <- function(arg) {
            value <- if (is.list(arg)) arg else ibex_translate_expr(arg, quo_env, x, context, state, TRUE)
            ibex_as_text(value, expr, na, x, state)
        }
        drop <- FALSE
        empty <- ""
        if (fn == "toString") {
            only("x", "...")
            if (length(args$...)) refuse("takes one column.")
            arg <- args$x
        } else if (fn == "str_flatten") {
            only("string", "collapse", "na.rm")
            drop <- ibex_flag_argument(args$na.rm, quo_env, expr)
            arg <- args$string
        } else if (length(args$...) == 1L) {
            arg <- args$...[[1L]]
        } else {
            # The texts of each row first. Of no rows, paste() still has the constants.
            row <- expr
            row$collapse <- NULL
            arg <- NULL
            text <- function(arg) ibex_translate_text(identity, row, quo_env, x, context, state, TRUE)
            if (base) {
                pieces <- vapply(args$..., function(arg) {
                    value <- ibex_constant_value(arg, quo_env, x, state)
                    if (length(value) == 1L) as.character(value) else NA_character_
                }, character(1))
                if (!all(is.na(pieces))) empty <- paste(ifelse(is.na(pieces), "", pieces), collapse = if (fn == "paste0") "" else as.character(single("sep", " ")))
            }
        }
        return(ibex_join_rows(arg, text, separator, empty, drop, quo_env, x, context, state, expr))
    }
    capture <- function(text) ibex_capture_scalar(state, enc2utf8(as.character(text)), expr)$code
    translate <- function(arg) ibex_translate_expr(arg, quo_env, x, context, state, inside_aggregate)
    # `factors` says whether R reads a factor as its text here.
    subject <- function(name, factors = FALSE) {
        if (is.null(args[[name]])) refuse(paste0("requires ", name, "."))
        value <- translate(args[[name]])
        if (value$type != "String" && !(factors && value$type %in% c("Categorical", "Int64", "Float64"))) {
            refuse(paste0("does not take ", value$type, " values."))
        }
        as_text(value)
    }
    as_text <- function(value, na = NULL) ibex_as_text(value, expr, na, x, state)
    # A number that may differ by row: its code, and its `value` if it does not.
    count_of <- function(arg, name) {
        value <- ibex_constant_value(arg, quo_env, x, state)
        if (!is.null(value)) {
            if (length(value) != 1L || !is.numeric(value) || !is.finite(value) || abs(value) > .Machine$integer.max) {
                refuse(paste0("requires a number for ", name, "."))
            }
            value <- trunc(value)
            code <- format(value, scientific = FALSE)
            known <- ibex_expr_result(if (value < 0) paste0("(", code, ")") else code, "Int64", FALSE)
            known$value <- value
            return(known)
        }
        value <- translate(arg)
        if (value$type == "Float64") value <- ibex_translate_cast("as.integer", value, state, expr)
        if (value$type != "Int64") refuse(paste0("requires a number for ", name, "."))
        value
    }
    result <- function(value, code, type = "String") {
        ibex_expr_result(code, type, value$nullable, value$aggregate, value$refs, value$rank, value$ordered)
    }
    # The pattern to search for, with text put before and after it.
    unsure <- "cannot be sure that Ibex reads this pattern as R does."
    is_fixed <- function(pattern) if (base) isTRUE(single("fixed", FALSE)) else inherits(pattern, "stringr_fixed")
    read_pattern <- function(use = "find", pattern = text_value("pattern"), prefix = "", suffix = "") {
        fixed <- is_fixed(pattern)
        ignore_case <- base && isTRUE(single("ignore.case", FALSE))
        if (is.object(pattern)) {
            options <- attr(pattern, "options")
            plain <- fixed || inherits(pattern, "stringr_regex")
            if (inherits(pattern, "stringr_regex")) {
                ignore_case <- isTRUE(options$case_insensitive)
                options$case_insensitive <- NULL
            }
            if (!plain || any(vapply(options, isTRUE, logical(1)))) refuse("takes a plain pattern, fixed(), or regex() with ignore_case.")
        }
        pattern <- as.character(pattern)
        if (!nzchar(pattern)) refuse("requires a pattern that is not empty.")
        if (fixed) {
            if (ignore_case) refuse("takes ignore.case with a regular expression only.")
            code <- paste0(if (startsWith(prefix, "^")) "^", ibex_regex_literal(enc2utf8(pattern)), if (endsWith(suffix, "$")) "$")
            return(list(code = code, groups = 0L, plain = pattern))
        }
        flavour <- if (!base) "stringr" else if (isTRUE(single("perl", FALSE))) "perl" else "base"
        found <- ibex_regex_pattern(paste0(prefix, pattern, suffix), flavour, use, ignore_case)
        if (is.null(found)) refuse(unsure)
        if (!ignore_case) found$plain <- ibex_regex_plain(pattern)
        found
    }
    pattern_code <- function(...) capture(read_pattern(...)$code)
    # The replacement as the core has it, where `$1` is a group.
    replacement_code <- function(replacement, groups) {
        parts <- regmatches(replacement, gregexpr("\\\\.?", replacement))[[1L]]
        between <- gsub("$", "$$", regmatches(replacement, gregexpr("\\\\.?", replacement), invert = TRUE)[[1L]], fixed = TRUE)
        parts <- vapply(parts, function(part) {
            if (part == "\\\\") return("\\")
            group <- if (grepl("^\\\\[0-9]$", part)) as.integer(substring(part, 2L)) else refuse("does not take this replacement.")
            if (group > groups || (group == 0L && base)) refuse("requires the groups that the replacement names.")
            paste0("${", group, "}")
        }, character(1), USE.NAMES = FALSE)
        paste0(c(rbind(between, c(parts, ""))), collapse = "")
    }
    replaced <- function(value, all, replacement, pattern = text_value("pattern")) {
        found <- read_pattern("replace", pattern)
        if (is_fixed(pattern) && base) {
            replacement <- gsub("$", "$$", replacement, fixed = TRUE)
        } else {
            # Without the line end that `$` may have found.
            if (!is.null(found$line_end) && grepl("\\0", replacement, fixed = TRUE)) refuse(unsure)
            replacement <- replacement_code(replacement, found$groups - !is.null(found$line_end))
        }
        if (!is.null(found$line_end)) {
            if (all && found$lines) refuse(unsure)
            replacement <- paste0(replacement, "${", found$line_end, "}")
        }
        result(value, ibex_call("regex_replace", list(value$code, capture(found$code), capture(replacement),
                                                      if (all) "-1" else "1")))
    }
    # The first match in `value`, or one of its groups.
    extracted <- function(value, pattern = text_value("pattern"), group = 0) {
        found <- read_pattern("extract", pattern)
        if (group > found$groups - !is.null(found$line_end)) refuse("requires a group of the pattern.")
        if (!is.null(found$line_end)) {
            if (group == 0) {
                # The match is what comes before the line end.
                end <- regexpr("\\((\\\\n|\\\\r)[^()]*\\)\\?\\$$", found$code)
                start <- if (startsWith(found$code, "(?i)")) 5L else 1L
                found$code <- paste0(substr(found$code, 1L, start - 1L), "(", substr(found$code, start, end - 1L), ")",
                                     substring(found$code, end))
                group <- 1
            }
        }
        value$nullable <- TRUE
        result(value, ibex_call("regex_extract", list(value$code, capture(found$code), format(group))))
    }
    negated <- function(value) {
        if (!isTRUE(single("negate", FALSE))) return(value)
        result(value, ibex_fragment("(!", value$code, ")"), "Bool")
    }
    length_of <- function(value) ibex_call("length", list(value$code))
    # `text` at least `width` wide; `padding` is what its characters are short of that.
    padded <- function(value, width, side, fill = " ") {
        ibex_call(if (side == "left") "pad_start" else "pad_end", list(value, width, ibex_quote_string(fill)))
    }
    # The piece `index` between plain separators, from 0 or from the end.
    piece <- function(value, separator, index) {
        value$nullable <- TRUE
        result(value, ibex_call("split_get", list(value$code, capture(separator), if (index < 0) paste0("(", index, ")") else format(index))))
    }
    # From the `start`th character, counted from one, to the `stop`th.
    part <- function(value, start, stop = Inf) {
        start <- max(start, 1)
        length <- max(stop - start + 1, 0)
        number <- function(n) format(n, scientific = FALSE)
        result(value, ibex_call("substring", c(list(value$code, number(start - 1)),
                                               if (is.finite(length)) list(number(length)))))
    }
    # The same where either end may differ by row, or count from the end of the text.
    part_between <- function(value, start, stop) {
        values <- list(value, start, stop)
        from <- start$code
        to <- stop$code
        if (is.null(start$value) || start$value < 1) from <- ibex_call("pmax", list(from, "1"))
        size <- ibex_fragment("(", to, " - ", from, " + 1)")
        code <- ibex_call("substring", list(value$code, ibex_fragment("(", from, " - 1)"), ibex_call("pmax", list(size, "0"))))
        nullable <- any(vapply(values, function(value) isTRUE(value$nullable), logical(1)))
        refs <- unlist(lapply(values, `[[`, "refs"), use.names = FALSE)
        # An end that is not known.
        for (end in list(start, stop)) {
            if (isTRUE(end$nullable)) code <- ibex_fragment("(case { is_null(", end$code, ") => null, else => ", code, " })")
        }
        ibex_expr_result(code, "String", nullable, value$aggregate, refs, value$rank, value$ordered)
    }
    between <- function(value, start, stop) {
        if (!is.null(start$value) && !is.null(stop$value)) return(part(value, start$value, stop$value))
        part_between(value, start, stop)
    }
    # The texts of `values` one after the other.
    concatenated <- function(values, sep = "") {
        any_of <- function(field) any(vapply(values, `[[`, logical(1), field))
        codes <- lapply(values, `[[`, "code")
        if (nzchar(sep)) codes <- head(unlist(lapply(codes, function(code) list(code, capture(sep))), recursive = FALSE), -1L)
        # What a template with `${}` in the source becomes. A template itself cannot
        # hold a quoted name.
        ibex_expr_result(ibex_call("__interp", codes), "String", any_of("nullable"), any_of("aggregate"),
                         unlist(lapply(values, `[[`, "refs"), use.names = FALSE), any_of("rank"), any_of("ordered"))
    }
    constant_text <- function(text) ibex_expr_result(capture(text), "String", FALSE)
    # sprintf() with integers, in a field of a fixed width or not, and texts.
    formatted <- function(format, parts) {
        if (any(nzchar(names(parts) %||% ""))) refuse("requires unnamed values.")
        specs <- regmatches(format, gregexpr("%[^a-zA-Z%]*[a-zA-Z%]", format))[[1L]]
        between <- regmatches(format, gregexpr("%[^a-zA-Z%]*[a-zA-Z%]", format), invert = TRUE)[[1L]]
        if (any(grepl("%", between, fixed = TRUE)) || sum(specs != "%%") != length(parts)) {
            refuse("requires one value for each % in the format.")
        }
        values <- if (nzchar(between[[1L]])) list(constant_text(between[[1L]])) else list()
        used <- 0L
        for (i in seq_along(specs)) {
            spec <- specs[[i]]
            value <- if (spec == "%%") {
                constant_text("%")
            } else {
                used <- used + 1L
                field(spec, parts[[used]])
            }
            values <- c(values, list(value), if (nzchar(between[[i + 1L]])) list(constant_text(between[[i + 1L]])))
        }
        if (!length(values)) return(constant_text(""))
        concatenated(values)
    }
    # A number with `digits` decimals in a field of `width`; `flag` is "0" or "-".
    fixed_number <- function(value, digits, width, flag, na) {
        code <- ibex_call("__ibex_r_fixed", list(value$code, digits))
        if (nzchar(width)) {
            plain <- padded(code, width, if (flag == "-") "right" else "left")
            # Zeros do not go before NaN or Inf.
            code <- if (flag != "0") plain else if (value$type == "Int64") ibex_call("zfill", list(code, width)) else {
                ibex_fragment("(case { (", value$code, " - ", value$code, ") == 0.0 => ", ibex_call("zfill", list(code, width)),
                              ", else => ", plain, " })")
            }
        }
        text <- result(value, code)
        if (!text$nullable) return(text)
        na <- formatC(na, width = if (nzchar(width)) as.integer(width) else 0L, flag = if (flag == "-") "-" else "")
        text$code <- ibex_call("coalesce", list(text$code, ibex_quote_string(na)))
        text$nullable <- FALSE
        text
    }
    field <- function(spec, arg) {
        value <- ibex_constant_value(arg, quo_env, x, state)
        if (!is.null(value)) {
            text <- if (length(value) == 1L && is.atomic(value)) tryCatch(sprintf(spec, value), error = function(e) NULL)
            if (is.null(text)) refuse("requires values that fit the format.")
            return(constant_text(text))
        }
        value <- translate(arg)
        if (grepl("^%-?([1-9][0-9]?)?s$", spec) && value$type %in% c("String", "Int64", "Bool", "Date", "Float64")) {
            width <- gsub("[^0-9]", "", spec)
            text <- as_text(value, "NA")
            if (!nzchar(width)) return(text)
            # R counts bytes here.
            more <- ibex_fragment("(", ibex_call("byte_length", list(text$code)), " - ", length_of(text), ")")
            text$code <- padded(text$code, ibex_call("pmax", list(ibex_fragment("(", width, " - ", more, ")"), "0")),
                                if (startsWith(spec, "%-")) "right" else "left")
            return(text)
        }
        if (grepl("^%[-0]?([1-9][0-9]?)?(\\.[0-9]{1,2})?f$", spec) && value$type %in% c("Float64", "Int64")) {
            digits <- if (grepl(".", spec, fixed = TRUE)) sub("^.*\\.([0-9]+)f$", "\\1", spec) else "6"
            return(fixed_number(value, digits, sub("^%[-0]?([0-9]*).*$", "\\1", spec), substr(spec, 2L, 2L), "NA"))
        }
        if (!grepl("^%(-?[1-9][0-9]?|0[1-9][0-9]?)?[di]$", spec) || value$type != "Int64") {
            refuse(paste0("does not format ", value$type, " values with ", spec, "."))
        }
        width <- gsub("[^0-9]", "", spec)
        text <- as_text(value)
        if (nzchar(width)) {
            pad <- if (startsWith(width, "0")) "zfill" else if (startsWith(spec, "%-")) "pad_end" else "pad_start"
            text$code <- ibex_call(pad, list(text$code, sub("^0", "", width)))
        }
        if (text$nullable) {
            text$code <- ibex_call("coalesce", list(text$code, ibex_quote_string(sprintf(spec, NA_integer_))))
            text$nullable <- FALSE
        }
        text
    }
    joined <- function(sep, na) {
        parts <- args$...
        if (!length(parts) || any(nzchar(names(parts) %||% ""))) refuse("requires unnamed values.")
        values <- lapply(parts, function(arg) {
            value <- ibex_constant_value(arg, quo_env, x, state)
            if (is.null(value)) return(as_text(translate(arg), na))
            if (length(value) != 1L || !is.atomic(value)) refuse("joins columns and single values.")
            if (is.na(value) && is.null(na)) refuse("of a missing value is missing.")
            constant_text(if (is.na(value)) na else value)
        })
        concatenated(values, sep)
    }

    switch(fn,
        grepl = {
            only("pattern", "x", "fixed", "perl", "ignore.case")
            value <- subject("x", factors = TRUE)
            code <- ibex_call("regex_contains", list(value$code, pattern_code()))
            # A missing text does not match.
            if (value$nullable) code <- ibex_call("coalesce", list(code, "false"))
            value$nullable <- FALSE
            result(value, code, "Bool")
        },
        sub = , gsub = {
            only("pattern", "replacement", "x", "fixed", "perl", "ignore.case")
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
        substr = between(subject("x", factors = TRUE), count_of(args$start, "start"), count_of(args$stop, "stop")),
        substring = between(subject("text", factors = TRUE), count_of(args$first, "first"), count_of(args$last %||% 1000000L, "last")),
        trimws = {
            only("x", "which")
            value <- subject("x", factors = TRUE)
            strip <- switch(single("which", "both"), both = "strip_chars", left = "strip_chars_start",
                            right = "strip_chars_end", refuse("requires both, left or right."))
            result(value, ibex_call(strip, list(value$code, capture(" \t\r\n"))))
        },
        as.character = {
            only("x")
            as_text(translate(args$x))
        },
        toupper = , tolower = {
            value <- subject("x", factors = TRUE)
            # The core's to_upper() makes "SS" of an eszett, as stringr does.
            result(value, ibex_call(if (fn == "toupper") "__ibex_simple_upper" else "__ibex_simple_lower",
                                    list(value$code)))
        },
        sprintf = {
            only("fmt", "...")
            formatted(text_value("fmt"), args$...)
        },
        paste = , paste0 = {
            only("...", "sep")
            joined(if (fn == "paste0") "" else as.character(single("sep", " ")), "NA")
        },
        str_detect = , str_starts = , str_ends = {
            only("string", "pattern", "negate")
            value <- subject("string", factors = TRUE)
            code <- pattern_code(prefix = switch(fn, str_starts = "^(", str_ends = "(", ""),
                                 suffix = switch(fn, str_starts = ")", str_ends = ")$", ""))
            negated(result(value, ibex_call("regex_contains", list(value$code, code)), "Bool"))
        },
        str_replace = , str_replace_all = {
            only("string", "pattern", "replacement")
            value <- subject("string", factors = TRUE)
            pattern <- ibex_constant_value(args$pattern, quo_env, x, state)
            if (fn == "str_replace_all" && is.null(args$replacement) && is.character(pattern) &&
                !is.null(names(pattern)) && !anyNA(pattern) && !is.object(pattern)) {
                for (k in seq_along(pattern)) value <- replaced(value, TRUE, pattern[[k]], names(pattern)[[k]])
                return(value)
            }
            replaced(value, fn == "str_replace_all", text_value("replacement"))
        },
        str_remove = , str_remove_all = {
            only("string", "pattern")
            replaced(subject("string", factors = TRUE), fn == "str_remove_all", "")
        },
        str_extract = {
            only("string", "pattern", "group")
            extracted(subject("string", factors = TRUE), group = position("group", 0))
        },
        str_to_upper = , str_to_lower = {
            only("string")
            value <- subject("string")
            result(value, ibex_call(sub("str_", "", fn, fixed = TRUE), list(value$code)))
        },
        str_length = {
            value <- subject("string")
            result(value, ibex_call("length", list(value$code)), "Int64")
        },
        str_sub = {
            only("string", "start", "end")
            value <- subject("string", factors = TRUE)
            start <- count_of(args$start %||% 1L, "start")
            end <- count_of(args$end %||% -1L, "end")
            if (identical(end$value, -1) && !is.null(start$value) && start$value >= 0) return(part(value, start$value))
            if (identical(end$value, -1) && !is.null(start$value)) {
                return(result(value, ibex_call("substring", list(value$code, start$code))))
            }
            # From the end, -1 is the last character.
            from_start <- function(position) {
                if (!is.null(position$value) && position$value >= 0) return(position)
                counted <- ibex_fragment("(", length_of(value), " + ", position$code, " + 1)")
                if (is.null(position$value)) {
                    counted <- ibex_fragment("(case { ", position$code, " < 0 => ", counted, ", else => ", position$code, " })")
                }
                position$code <- counted
                position$value <- NULL
                position
            }
            between(value, from_start(start), from_start(end))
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
        str_count = {
            only("string", "pattern")
            value <- subject("string", factors = TRUE)
            found <- read_pattern("replace")
            if (!is.null(found$line_end) && found$lines) refuse(unsure)
            result(value, ibex_call("regex_count", list(value$code, capture(found$code))), "Int64")
        },
        regexpr = {
            only("pattern", "text", "fixed", "perl", "ignore.case")
            value <- subject("text", factors = TRUE)
            found <- ibex_call("coalesce", list(
                ibex_fragment("(", ibex_call("regex_find", list(value$code, pattern_code("locate"))), " + 1)"), "(-1)"))
            if (value$nullable) found <- ibex_fragment("(case { is_null(", value$code, ") => null, else => ", found, " })")
            result(value, found, "Int64")
        },
        str_locate = {
            only("string", "pattern", "column")
            value <- subject("string", factors = TRUE)
            start <- ibex_fragment("(", ibex_call("regex_find", list(value$code, pattern_code("locate"))), " + 1)")
            nullable <- value
            nullable$nullable <- TRUE
            if (args$column == "start") return(result(nullable, start, "Int64"))
            result(nullable, ibex_fragment("(", start, " + ", length_of(extracted(value)), " - 1)"), "Int64")
        },
        strrep = , str_dup = {
            only("x", "string", "times")
            name <- if (fn == "strrep") "x" else "string"
            value <- subject(name, factors = TRUE)
            times <- count_of(args$times, "times")
            if (isTRUE(times$value < 0)) refuse("requires a number of times that is not negative.")
            combined <- ibex_call("repeat", list(value$code, times$code))
            ibex_result_of(list(value, times), combined, "String")
        },
        str_pad = {
            only("string", "width", "side", "pad")
            value <- translate(args$string)
            type <- value$type
            value <- as_text(value)
            width <- count_of(args$width, "width")
            fill <- single("pad", " ")
            side <- single("side", "left")
            if (!is.character(fill) || !grepl("^[ -~]$", fill) || !side %in% c("left", "right", "both")) {
                refuse("pads with one ASCII character on a side.")
            }
            size <- length_of(value)
            to <- ibex_call("pmax", list(width$code, "0"))
            if (!type %in% c("Int64", "Float64", "Date", "Bool")) {
                # stringr counts the columns that a character takes on a screen.
                columns <- function(wide) {
                    ranges <- ibex_character_ranges(paste("width", wide), function(text) {
                        found <- getExportedValue("stringi", "stri_width")(text)
                        if (wide) found == 2L else found == 0L
                    })
                    ibex_call("regex_count", list(value$code, capture(paste0("[", ranges, "]"))))
                }
                extra <- ibex_fragment("(", columns(TRUE), " - ", columns(FALSE), ")")
                size <- ibex_fragment("(", size, " + ", extra, ")")
                to <- ibex_call("pmax", list(ibex_fragment("(", width$code, " - ", extra, ")"), "0"))
            }
            code <- value$code
            if (side == "both") {
                half <- ibex_call("floordiv", list(ibex_call("pmax", list(ibex_fragment("(", width$code, " - ", size, ")"), "0")), "2"))
                code <- padded(code, ibex_fragment("(", length_of(value), " + ", half, ")"), "left", fill)
                side <- "right"
            }
            ibex_result_of(list(value, width), padded(code, to, side, fill), "String")
        },
        str_trunc = {
            only("string", "width", "side", "ellipsis")
            value <- subject("string", factors = TRUE)
            width <- position("width")
            dots <- as.character(single("ellipsis", "..."))
            side <- single("side", "right")
            kept <- width - nchar(dots)
            if (kept < 0 || !side %in% c("right", "left", "center")) refuse("requires a width for the ellipsis and a side.")
            number <- function(n) format(n, scientific = FALSE)
            head <- function(n) ibex_call("substring", list(value$code, "0", number(n)))
            tail <- function(n) {
                ibex_call("substring", list(value$code, ibex_fragment("(", length_of(value), " - ", number(n), ")")))
            }
            pieces <- switch(side, right = list(head(kept), capture(dots)), left = list(capture(dots), tail(kept)),
                             center = list(head(ceiling(kept / 2)), capture(dots), tail(floor(kept / 2))))
            result(value, ibex_fragment("(case { ", length_of(value), " > ", number(width), " => ", ibex_call("__interp", pieces),
                                        ", else => ", value$code, " })"))
        },
        str_squish = {
            only("string")
            value <- subject("string", factors = TRUE)
            spaces <- capture(paste0("[", ibex_class_ranges("\\s", "stringr"), "]+"))
            result(value, ibex_call("regex_replace", list(ibex_call("strip_chars", list(value$code)), spaces, capture(" "), "-1")))
        },
        str_to_title = {
            only("string")
            value <- subject("string", factors = TRUE)
            result(value, ibex_call("to_title", list(value$code)))
        },
        str_split_i = {
            only("string", "pattern", "i")
            index <- position("i")
            value <- subject("string", factors = TRUE)
            plain <- read_pattern("extract")$plain
            if (is.null(plain) || index == 0) refuse("splits at a plain text only.")
            piece(value, plain, if (index > 0) index - 1 else index)
        },
        word = {
            only("string", "start", "sep")
            index <- position("start", 1L)
            separator <- single("sep", " ")
            if (index == 0 || !is.character(separator) || !nzchar(separator) ||
                (is.object(separator) && !inherits(separator, "stringr_fixed")) ||
                (!is.object(separator) && is.null(ibex_regex_plain(separator)))) {
                refuse("takes one word, from a plain separator.")
            }
            if (!is.object(separator)) separator <- ibex_regex_plain(separator)
            piece(subject("string", factors = TRUE), as.character(separator), if (index > 0) index - 1 else index)
        },
        chartr = {
            old <- strsplit(enc2utf8(text_value("old")), "")[[1L]]
            new <- strsplit(enc2utf8(text_value("new")), "")[[1L]]
            if (length(old) > length(new) || !length(old) ||
                "\\" %in% c(old, new) || "-" %in% c(old[-c(1L, length(old))], new[-c(1L, length(new))])) {
                refuse("takes characters without ranges.")
            }
            value <- subject("x", factors = TRUE)
            result(value, ibex_call("replace_chars", list(value$code, capture(paste(old, collapse = "")),
                                                          capture(paste(new[seq_along(old)], collapse = "")))))
        },
        str_glue = {
            if (length(args$...) != 1L || length(args) != 1L || any(nzchar(names(args$...) %||% ""))) refuse("takes one template.")
            template <- ibex_constant_value(args$...[[1L]], quo_env, x, state)
            if (!rlang::is_string(template) || grepl("\n|\\{\\{|\\}\\}|^\\s|\\s$", template)) refuse("takes one template on one line.")
            holes <- gregexpr("\\{[^{}]*\\}", template)
            codes <- regmatches(template, holes)[[1L]]
            rest <- regmatches(template, holes, invert = TRUE)[[1L]]
            if (any(grepl("[{}]", rest))) refuse("takes one template on one line.")
            values <- list()
            for (k in seq_along(rest)) {
                if (nzchar(rest[[k]])) values <- c(values, list(constant_text(rest[[k]])))
                if (k > length(codes)) next
                hole <- tryCatch(str2lang(substr(codes[[k]], 2L, nchar(codes[[k]]) - 1L)), error = function(e) refuse("holds code that R does not read."))
                known <- ibex_constant_value(hole, quo_env, x, state)
                values <- c(values, list(if (is.null(known)) as_text(translate(hole), "NA") else {
                    if (length(known) != 1L || !is.atomic(known)) refuse("joins columns and single values.")
                    constant_text(if (is.na(known)) "NA" else as.character(known))
                }))
            }
            concatenated(values)
        },
        formatC = {
            only("x", "width", "digits", "format", "flag")
            value <- translate(args$x)
            width <- position("width", 0)
            flag <- single("flag", "")
            style <- single("format", if (value$type == "Int64") "d" else "")
            # R pads texts by their bytes, and in some columns by more.
            if (width < 0 || width > 99 || (width == 0 && flag == "0") || !flag %in% c("", "0", "-")) refuse("takes a width and the flags 0 and -.")
            width <- if (width > 0) format(width) else ""
            if (value$type %in% c("Int64", "Float64") && style == "f" && !is.null(args$digits)) {
                return(fixed_number(value, format(position("digits")), width, flag, "NA"))
            }
            if (value$type != "Int64" || style != "d" || !is.null(args$digits)) {
                refuse("writes integers, and numbers with format = \"f\" and digits.")
            }
            text <- as_text(value)
            if (nzchar(width)) {
                text$code <- if (flag == "0") ibex_call("zfill", list(text$code, width)) else {
                    padded(text$code, width, if (flag == "-") "right" else "left")
                }
            }
            if (text$nullable) {
                missing <- formatC("NA", width = if (nzchar(width)) as.integer(width) else 0L, flag = if (flag == "-") "-" else "")
                text$code <- ibex_call("coalesce", list(text$code, ibex_quote_string(missing)))
                text$nullable <- FALSE
            }
            text
        },
        refuse("has no translation.")
    )
}

# One column of the matrix that `str_match()` or `str_locate()` gives, or the n-th
# pieces in `sapply(strsplit(x, "-"), `[`, n)`. NULL if `expr` is something else.
ibex_translate_matrix_column <- function(expr, quo_env, x, context, state, inside_aggregate) {
    if (!rlang::is_call(expr, "[", n = 3L) || !identical(expr[[3L]], quote(expr = )) || !is.call(expr[[2L]])) return(NULL)
    call <- expr[[2L]]
    identity <- ibex_call_identity(call[[1L]], quo_env)
    column <- expr[[4L]]
    if (identical(identity, "base::scale") && is.numeric(column) && column == 1) {
        return(ibex_translate_scale(call, quo_env, x, context, state, expr))
    }
    if (!isTRUE(identity %in% c("stringr::str_match", "stringr::str_locate"))) return(NULL)
    if (identity == "stringr::str_match") {
        if (!is.numeric(column) || column < 1) ibex_unsupported("A native str_match() gives one column by its number.", expr)
        args <- ibex_match_arguments(call, function(string, pattern) NULL)
        call <- rlang::call2("str_extract", args$string, args$pattern, group = column - 1)
        return(ibex_translate_text("stringr::str_extract", call, quo_env, x, context, state, inside_aggregate))
    }
    if (is.numeric(column) && column %in% 1:2) column <- c("start", "end")[[column]]
    if (!identical(column, "start") && !identical(column, "end")) ibex_unsupported("A native str_locate() gives its start or end.", expr)
    call$column <- column
    ibex_translate_text("stringr::str_locate", call, quo_env, x, context, state, inside_aggregate)
}

ibex_translate_split_piece <- function(expr, quo_env, x, context, state, inside_aggregate) {
    refuse <- function() ibex_unsupported("sapply() is native only as sapply(strsplit(x, \"-\"), `[`, 1).", expr)
    parts <- as.list(expr)[-1L]
    if (length(parts) != 3L || any(nzchar(names(parts) %||% "")) || !identical(parts[[2L]], quote(`[`)) ||
        !is.numeric(parts[[3L]]) || parts[[3L]] < 1 || !is.call(parts[[1L]]) ||
        !identical(ibex_call_identity(parts[[1L]][[1L]], quo_env), "base::strsplit")) {
        refuse()
    }
    args <- ibex_match_arguments(parts[[1L]], function(x, split, fixed = FALSE) NULL)
    split <- ibex_constant_argument(args$split, quo_env, x, state, expr)
    fixed <- isTRUE(args$fixed)
    if (!rlang::is_string(split) || !nzchar(split)) refuse()
    if (!fixed) split <- ibex_regex_plain(split)
    if (is.null(split)) refuse()
    value <- ibex_translate_expr(args$x, quo_env, x, context, state, inside_aggregate)
    if (value$type != "String") refuse()
    get <- function(index) ibex_call("split_get", list(value$code, ibex_quote_string(enc2utf8(split)), format(index)))
    index <- trunc(parts[[3L]]) - 1
    # An empty last piece is no piece to strsplit().
    code <- ibex_fragment("(case { ", get(index), " == \"\" && is_null(", get(index + 1), ") => null, else => ", get(index), " })")
    ibex_result_of(list(value), code, "String", TRUE)
}
