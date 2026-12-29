# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Dates and times: their parts, rounding, periods and text.

ibex_date_calls <- list(
    base = c("weekdays", "months", "quarters", "format", "strftime", "difftime", "as.POSIXct"),
    lubridate = ibex_optional_calls$lubridate,
    data.table = setdiff(ibex_optional_calls$data.table, "fifelse")
)

ibex_date_identities <- function() {
    paste0(rep(names(ibex_date_calls), lengths(ibex_date_calls)), "::", unlist(ibex_date_calls, use.names = FALSE))
}

# `zone` as text for Ibex, or a refusal if it is not one Ibex can look up. NULL is UTC.
ibex_zone_literal <- function(zone, expr) {
    if (is.na(zone)) return(NULL)
    if (is.null(ibex_dplyr_state$zones)) ibex_dplyr_state$zones <- OlsonNames()
    if (!zone %in% ibex_dplyr_state$zones) {
        ibex_unsupported("This needs a time zone that is known before collection.", expr)
    }
    ibex_quote_text(zone)
}

ibex_quote_text <- function(text) paste0("\"", gsub("([\\\\\"])", "\\\\\\1", text), "\"")

# What the clock of `value` reads, as code, and how to get back from there. The
# core has the calendar of UTC only, so a time in another zone moves to it first.
ibex_wall_clock <- function(value, x, state, expr, zone = NULL) {
    if (!value$type %in% c("Date", "Timestamp")) {
        ibex_unsupported(paste0("This function needs a date or timestamp, not ", value$type, "."), expr)
    }
    if (value$type == "Date") return(list(code = value$code, back = identity))
    zone <- zone %||% ibex_code_zone(value$code, x, state$scalars)
    literal <- ibex_zone_literal(zone, expr)
    if (is.null(literal)) return(list(code = value$code, back = identity))
    list(code = ibex_call("local_time", list(value$code, literal)), zone = literal,
         back = function(code) {
             code <- ibex_call("with_timezone", list(code, literal))
             code$known_zone <- zone
             code
         })
}

ibex_since_epoch <- function(code) ibex_fragment("(", code, " - timestamp\"1970-01-01T00:00:00\")")

ibex_floormod <- function(code, by) ibex_call("floormod", list(code, format(by, scientific = FALSE)))

ibex_constant_argument <- function(arg, quo_env, x, state, expr) {
    if (ibex_uses_column(arg, x, state)) ibex_unsupported("This argument must be a constant.", expr)
    tryCatch(rlang::eval_bare(arg, quo_env), error = function(e) NULL)
}

ibex_translate_date <- function(identity, expr, quo_env, x, context, state, inside_aggregate) {
    package <- sub("::.*", "", identity)
    fn <- sub(".*::", "", identity)
    arguments <- function(signature) ibex_match_arguments(expr, signature)
    constant <- function(arg) ibex_constant_argument(arg, quo_env, x, state, expr)
    translate <- function(arg) {
        value <- ibex_translate_expr(arg, quo_env, x, context, state, inside_aggregate)
        ibex_refuse_infinite_time(list(value), expr)
        value
    }

    if (fn %in% c("%m+%", "%m-%")) {
        period <- ibex_period(expr[[3L]], quo_env, x, state, translate)
        if (is.null(period) || period$unit != "month") {
            ibex_unsupported("Native %m+% and %m-% add months or years.", expr)
        }
        return(ibex_add_period(translate(expr[[2L]]), period, fn == "%m-%", TRUE, x, state, expr))
    }
    if (fn %in% c("ymd", "mdy", "dmy", "ymd_hms", "ymd_hm", "as.POSIXct")) {
        args <- arguments(function(x, ...) NULL)
        return(ibex_translate_time_text(fn, translate(args$x %||% expr[[2L]]), expr, quo_env, x, state))
    }
    if (fn %in% c("floor_date", "ceiling_date")) {
        args <- arguments(if (fn == "floor_date") function(x, unit = "seconds", week_start = NULL) NULL else
            function(x, unit = "seconds", change_on_boundary = NULL, week_start = NULL) NULL)
        return(ibex_translate_date_rounding(fn, translate(args$x), lapply(args[-1L], constant), x, state, expr))
    }
    if (fn == "make_date") {
        args <- arguments(function(year = 1970L, month = 1L, day = 1L) NULL)
        values <- lapply(list(args$year %||% 1970L, args$month %||% 1L, args$day %||% 1L), function(arg) {
            ibex_whole_number(translate(arg), state, expr)
        })
        return(ibex_result_of(values, ibex_call("make_date", lapply(values, `[[`, "code")), "Date", TRUE))
    }
    if (fn %in% c("format", "strftime")) {
        args <- arguments(function(x, format, tz = "") NULL)
        return(ibex_translate_date_format(fn, translate(args$x), constant(args$format), constant(args$tz %||% ""),
                                          x, state, expr))
    }
    if (fn == "difftime") ibex_unsupported("A native difftime() is inside as.numeric(), with its units.", expr)
    if (package == "lubridate" && fn %in% ibex_period_functions) ibex_unsupported("A native period is added to a date or time.", expr)

    # The rest take one value, and wday() the first day of the week.
    args <- if (fn == "wday" && package == "lubridate") {
        arguments(function(x, label = FALSE, abbr = TRUE, week_start = NULL, locale = NULL) NULL)
    } else if (fn == "month" && package == "lubridate") {
        arguments(function(x, label = FALSE, abbr = TRUE, locale = NULL) NULL)
    } else if (fn == "weekdays" || (fn == "months" && package == "base")) {
        arguments(function(x, abbreviate = FALSE) NULL)
    } else {
        arguments(function(x) NULL)
    }
    value <- translate(args$x)
    if (value$type == "Date" && fn %in% c("hour", "minute", "second", "am", "pm")) {
        ibex_unsupported("A date has no clock.", expr)
    }
    wall <- ibex_wall_clock(value, x, state, expr)$code
    result <- function(code, type = "Int64") ibex_result_of(list(value), code, type)
    of <- function(part) ibex_call(part, list(wall))
    names_of <- function(part, labels, otherwise = "null") {
        arms <- unlist(Map(function(i, label) list(paste0(i, " => ", ibex_quote_text(label), ", ")),
                           seq_along(labels), labels), use.names = FALSE)
        arms <- unlist(lapply(arms, function(arm) list(part, " == ", arm)), recursive = FALSE)
        do.call(ibex_fragment, c(list("(case { "), arms, list("else => ", otherwise, " })")))
    }
    if (fn %in% c("month", "wday") && package == "lubridate") {
        flag <- function(arg, default) ibex_constant_flag(arg, default, quo_env, x, state, expr)
        if (flag(args$label, FALSE)) {
            # lubridate itself says how it names them, and in which order.
            named <- list(label = TRUE, abbr = flag(args$abbr, TRUE))
            if (!is.null(args$locale)) named$locale <- constant(args$locale)
            place <- if (fn == "month") {
                ibex_fragment("(", of("month"), " - 1)")
            } else {
                named$week_start <- ibex_week_start(constant(args$week_start), expr)
                ibex_floormod(ibex_fragment("(", of("weekday"), " - ", format(named$week_start), ")"), 7)
            }
            days <- if (fn == "month") as.Date(sprintf("2026-%02d-01", 1:12)) else as.Date("2026-01-05") + 0:6
            labels <- tryCatch(levels(do.call(getExportedValue("lubridate", fn), c(list(days), named))),
                               error = function(e) NULL)
            if (length(labels) != length(days)) ibex_unsupported(paste0("Unsupported arguments to `", fn, "()`."), expr)
            return(ibex_new_factor(result(NULL), place, labels, TRUE, state))
        }
    }
    switch(fn,
        year = , month = , day = , hour = , minute = , quarter = result(of(fn)),
        mday = result(of("day")),
        second = if (package == "lubridate") {
            # With its fraction, which data.table drops.
            nanos <- ibex_floormod(ibex_since_epoch(wall), 6e10)
            result(ibex_fragment("(", ibex_call("Float64", list(nanos)), " / 1000000000.0)"), "Float64")
        } else result(of("second")),
        wday = {
            start <- if (package == "lubridate") ibex_week_start(constant(args$week_start), expr) else 7
            result(ibex_fragment("(", ibex_floormod(ibex_fragment("(", of("weekday"), " - ", format(start), ")"), 7), " + 1)"))
        },
        yday = result(of("day_of_year")),
        week = result(ibex_fragment("(", ibex_call("floordiv", list(ibex_fragment("(", of("day_of_year"), " - 1)"), "7")), " + 1)")),
        isoweek = result(of("iso_week")),
        isoyear = result(of("iso_year")),
        semester = result(ibex_fragment("(", ibex_call("floordiv", list(ibex_fragment("(", of("month"), " - 1)"), "6")), " + 1)")),
        days_in_month = {
            day <- ibex_call("Date", list(wall))
            result(ibex_call("day", list(ibex_fragment("(", ibex_call("add_months", list(
                ibex_call("date_trunc", list(day, "\"month\"")), "1")), " - 1)"))))
        },
        leap_year = {
            whole <- function(by) ibex_fragment(ibex_floormod(of("year"), by), " == 0")
            result(ibex_fragment("(", whole(4), " && (!(", whole(100), ") || ", whole(400), "))"), "Bool")
        },
        am = result(ibex_fragment("(", of("hour"), " < 12)"), "Bool"),
        pm = result(ibex_fragment("(", of("hour"), " >= 12)"), "Bool"),
        date = , as_date = result(ibex_call("Date", list(wall)), "Date"),
        # In the language of this session.
        weekdays = {
            labels <- base::weekdays(as.Date("2026-01-05") + 0:6, abbreviate = isTRUE(constant(args$abbreviate)))
            result(names_of(of("weekday"), labels), "String")
        },
        months = {
            labels <- base::months(as.Date(sprintf("2026-%02d-01", 1:12)), abbreviate = isTRUE(constant(args$abbreviate)))
            result(names_of(of("month"), labels), "String")
        },
        quarters = ibex_result_of(list(value), names_of(of("quarter"), paste0("Q", 1:4), "\"QNA\""), "String", FALSE),
        ibex_unsupported(paste0("Native ", fn, "() is not supported."), expr)
    )
}

# A whole number, as an Int64.
ibex_whole_number <- function(value, state, expr) {
    number <- ibex_captured(value, state)
    if (is.double(number) && isTRUE(number == trunc(number)) && abs(number) <= .Machine$integer.max) {
        state$scalars[[value$code$id]] <- NULL
        value <- ibex_expr_result(format(number, scientific = FALSE), "Int64", FALSE)
        if (number < 0) value$code <- paste0("(", value$code, ")")
    }
    if (value$type != "Int64") ibex_unsupported("This needs a whole number.", expr)
    value
}

ibex_week_start <- function(start, expr) {
    start <- start %||% getOption("lubridate.week.start", 7)
    if (!is.numeric(start) || length(start) != 1L || !start %in% 1:7) {
        ibex_unsupported("The first day of the week must be a number from 1 to 7.", expr)
    }
    start
}

# The names that lubridate gives a unit, and how many of the core's one it is.
ibex_date_units <- list(
    second = list("second", 1), sec = list("second", 1), minute = list("minute", 1), min = list("minute", 1),
    hour = list("hour", 1), day = list("day", 1), week = list("week", 1), month = list("month", 1),
    bimonth = list("month", 2), quarter = list("month", 3), halfyear = list("month", 6), year = list("year", 1)
)

ibex_translate_date_rounding <- function(fn, value, args, x, state, expr) {
    unit <- args$unit %||% "seconds"
    parts <- if (rlang::is_string(unit)) regmatches(unit, regexec("^([0-9]*) ?([a-z]+?)s?$", unit, perl = TRUE))[[1L]]
    known <- if (length(parts)) ibex_date_units[[parts[[3L]]]]
    count <- if (length(parts) && nzchar(parts[[2L]])) as.numeric(parts[[2L]]) else 1
    if (is.null(known) || count < 1) ibex_unsupported("The unit is not native.", expr)
    unit <- known[[1L]]
    n <- count * known[[2L]]
    # Within the next larger unit, as lubridate has it.
    limit <- switch(unit, second = 60, minute = 60, hour = 24, day = 31, week = 1, month = 12, year = Inf)
    up <- fn == "ceiling_date"
    if (n > limit || (up && (if (unit == "day") n > 1 else unit != "year" && limit %% n != 0))) {
        ibex_unsupported("This multiple of a unit is not native.", expr)
    }
    clock <- unit %in% c("second", "minute", "hour")
    if (clock && value$type == "Date") ibex_unsupported("Rounding a date to less than a day makes it a time.", expr)
    wall <- ibex_wall_clock(value, x, state, expr)
    # The end of a unit is one unit after the start of the one that holds the moment
    # before, or with `change_on_boundary` this one.
    on_boundary <- if (up) args$change_on_boundary %||% (value$type == "Date") else TRUE
    if (!isTRUE(on_boundary) && !isFALSE(on_boundary)) ibex_unsupported("`change_on_boundary` must be TRUE or FALSE.", expr)
    before <- function(code) if (on_boundary) code else ibex_fragment("(", code, " - 1)")
    code <- before(wall$code)
    trunc <- function(to) ibex_call("date_trunc", list(code, paste0("\"", to, "\"")))
    back <- function(from, days) ibex_fragment("(", from, " - ", days, if (value$type == "Timestamp") " * 1d" else "", ")")
    size <- switch(unit, second = 1e9, minute = 6e10, hour = 3.6e12, 0) * n
    floor <- switch(unit,
        year = if (n == 1) trunc("year") else {
            years <- ibex_floormod(ibex_call("year", list(code)), n)
            ibex_call("add_months", list(trunc("year"), ibex_fragment("(", years, " * (-12))")))
        },
        month = if (n == 1) trunc("month") else if (n == 3) trunc("quarter") else {
            months <- ibex_floormod(ibex_fragment("(", ibex_call("month", list(code)), " - 1)"), n)
            ibex_call("add_months", list(trunc("month"), ibex_fragment("(-", months, ")")))
        },
        week = {
            start <- ibex_week_start(args$week_start, expr)
            if (start == 1) trunc("week") else {
                back(trunc("day"), ibex_floormod(ibex_fragment("(", ibex_call("weekday", list(code)), " - ", format(start), ")"), 7))
            }
        },
        day = if (n == 1) trunc("day") else {
            back(trunc("day"), ibex_floormod(ibex_fragment("(", ibex_call("day", list(code)), " - 1)"), n))
        },
        {
            nanos <- ibex_since_epoch(code)
            within <- switch(unit, second = 6e10, minute = 3.6e12, hour = 8.64e13)
            if (within %% size != 0) nanos <- ibex_floormod(nanos, within)
            # Taken from the time itself, whose zone it keeps.
            rest <- ibex_floormod(nanos, size)
            if (unit == "hour" && n > 1 && !is.null(wall$zone)) {
                ibex_unsupported("The clock may skip a start of several hours.", expr)
            }
            # Taken from the time itself, which keeps its zone.
            if (!up) {
                return(ibex_result_of(list(value), ibex_fragment("(", value$code, " - ", rest, ")"), value$type))
            }
            if (!is.null(wall$zone)) {
                # Where the clock skips the end of the hour, the moment it does so.
                to_zone <- wall$back
                next_one <- ibex_fragment("(", before(value$code), " - ", rest, " + ", format(size, scientific = FALSE), ")")
                wall$back <- function(code) {
                    code <- to_zone(code)
                    either <- ibex_call("coalesce", list(code, next_one))
                    either$known_zone <- code$known_zone
                    either
                }
            }
            ibex_fragment("(", code, " - ", rest, ")")
        })
    if (up) {
        floor <- switch(unit, year = , month = {
            ibex_call("add_months", list(floor, format(if (unit == "year") 12 * n else n)))
        }, week = , day = {
            ibex_fragment("(", floor, " + ", if (unit == "week") "7" else "1", if (value$type == "Timestamp") " * 1d" else "", ")")
        }, ibex_fragment("(", floor, " + ", format(size, scientific = FALSE), ")"))
    }
    # The start of a day that the clock enters late is its first moment.
    if (!clock && !is.null(wall$zone)) floor <- ibex_call("Date", list(floor))
    ibex_result_of(list(value), wall$back(floor), value$type, value$nullable || !is.null(wall$zone))
}

ibex_period_functions <- c("years", "months", "weeks", "days", "hours", "minutes", "seconds",
                           "dweeks", "ddays", "dhours", "dminutes", "dseconds")

# `arg` as a period, such as `months(1)`: a number of months, days or nanoseconds.
# NULL if it is something else.
ibex_period <- function(arg, quo_env, x, state, translate) {
    while (rlang::is_call(arg, "(", n = 1L)) arg <- arg[[2L]]
    if (!is.call(arg)) return(NULL)
    identity <- ibex_call_identity(arg[[1L]], quo_env)
    if (is.null(identity)) return(NULL)
    fn <- sub(".*::", "", identity)
    if (!fn %in% ibex_period_functions || !identity %in% c(paste0("lubridate::", fn), "base::months") ||
        !isNamespaceLoaded("lubridate")) {
        return(NULL)
    }
    count <- ibex_match_arguments(arg, function(x = 1) NULL)$x %||% 1
    value <- translate(count)
    # months() of a date is its name.
    if (identity == "base::months" && !value$type %in% c("Int64", "Float64")) return(NULL)
    value <- ibex_whole_number(value, state, arg)
    known <- switch(fn, years = c("month", 12), months = c("month", 1), weeks = c("day", 7), days = c("day", 1),
                    hours = c("clock", 3.6e12), minutes = c("clock", 6e10), seconds = c("clock", 1e9),
                    dweeks = c("exact", 6.048e14), ddays = c("exact", 8.64e13), dhours = c("exact", 3.6e12),
                    dminutes = c("exact", 6e10), dseconds = c("exact", 1e9))
    size <- as.numeric(known[[2L]])
    if (size != 1) value$code <- ibex_fragment("(", value$code, " * ", format(size, scientific = FALSE), ")")
    list(unit = known[[1L]], count = value)
}

# `value` moved by a period. Months that end too early give NA, or with `to_last`
# their last day.
ibex_add_period <- function(value, period, minus, to_last, x, state, expr) {
    if (!value$type %in% c("Date", "Timestamp")) ibex_unsupported("A period moves a date or time.", expr)
    count <- period$count
    by <- if (minus) ibex_fragment("(-", count$code, ")") else count$code
    if (value$type == "Date" && period$unit %in% c("clock", "exact")) {
        ibex_unsupported("A date moved by less than a day is a time.", expr)
    }
    if (period$unit == "exact") {
        return(ibex_result_of(list(value, count), ibex_fragment("(", value$code, " + ", by, ")"), value$type))
    }
    wall <- ibex_wall_clock(value, x, state, expr)
    # Where the clock skips the result, `+` gives NA, and `%m+%` the moment of the skip.
    if (to_last && !is.null(wall$zone)) ibex_unsupported("%m+% on a time is native in UTC only.", expr)
    moved <- switch(period$unit,
        month = ibex_call("add_months", list(wall$code, by)),
        day = ibex_fragment("(", wall$code, " + ", by, if (value$type == "Timestamp") " * 1d" else "", ")"),
        clock = ibex_fragment("(", wall$code, " + ", by, ")"))
    if (period$unit == "month" && !to_last) {
        day <- function(code) ibex_call("day", list(code))
        moved <- ibex_fragment("(case { ", day(moved), " == ", day(wall$code), " => ", moved, ", else => null })")
        if (value$type == "Timestamp") {
            moved$zone_arms <- list(value$code)
            moved$first_zone <- FALSE
        }
    }
    ibex_result_of(list(value, count), wall$back(moved), value$type,
                   if ((period$unit == "month" && !to_last) || !is.null(wall$zone)) TRUE)
}

# `left + right` or `left - right` where one of them is a period; NULL if neither is.
ibex_translate_period_arithmetic <- function(operator, expr, quo_env, x, state, translate) {
    period <- ibex_period(expr[[3L]], quo_env, x, state, translate)
    if (!is.null(period)) {
        return(ibex_add_period(translate(expr[[2L]]), period, operator == "-", FALSE, x, state, expr))
    }
    if (operator == "-") return(NULL)
    period <- ibex_period(expr[[2L]], quo_env, x, state, translate)
    if (!is.null(period)) ibex_add_period(translate(expr[[3L]]), period, FALSE, FALSE, x, state, expr)
}

# Whether the session names months as the core does, in English.
ibex_english_months <- function() {
    first <- as.Date(sprintf("2026-%02d-01", 1:12))
    identical(base::format(first, "%B"), month.name) && identical(base::format(first, "%b"), month.abb)
}

ibex_english_noon <- function() identical(base::format(.POSIXct(c(0, 43200), tz = "UTC"), "%p"), c("AM", "PM"))

# The formats for which as.Date(), as.POSIXct() and the functions of lubridate
# look at the texts themselves: what a text looks like, and how to read it. Only
# texts that leave no doubt are here.
ibex_time_shapes <- function(fn) {
    number <- c(Y = "[0-9]{4}", m = "[0-9]{1,2}", d = "[0-9]{1,2}")
    shape <- function(order, mark, clock = "", after = "") {
        list(pattern = paste0("^", paste(number[order], collapse = if (mark == ".") "[.]" else mark), after),
             format = paste0(paste0("%", order, collapse = mark), clock))
    }
    whole <- function(shapes) lapply(shapes, function(shape) {
        shape$pattern <- paste0(shape$pattern, "$")
        shape
    })
    order <- c("Y", "m", "d")
    if (fn == "as.Date") return(whole(lapply(c("-", "/"), shape, order = order)))
    if (fn %in% c("ymd", "mdy", "dmy")) {
        order <- list(ymd = order, mdy = c("m", "d", "Y"), dmy = c("d", "m", "Y"))[[fn]]
        shapes <- lapply(c("-", "/", "."), shape, order = order)
        return(whole(c(shapes, list(list(pattern = "^[0-9]{8}", format = paste0("%", order, collapse = ""))))))
    }
    minute <- "[0-2][0-9]:[0-5][0-9]"
    second <- paste0(minute, ":[0-5][0-9](?:[.][0-9]+)?")
    with_clock <- function(between, clock, after, end = "") {
        lapply(c("-", "/"), shape, order = order, clock = paste0(between, clock, end), after = paste0(between, after, end))
    }
    whole(switch(fn,
        as.POSIXct = c(with_clock(" ", "%H:%M:%S", second), with_clock(" ", "%H:%M", minute), with_clock("", "", "")),
        ymd_hm = with_clock(" ", "%H:%M", minute),
        ymd_hms = c(with_clock(" ", "%H:%M:%S", second), with_clock("T", "%H:%M:%S", second),
                    with_clock("T", "%H:%M:%S", second, "Z"))
    ))
}

# Which of `shapes` the values of the column `name` have, asked of its source
# once; NULL if one of them has another or is no date. Nulls and empty texts have
# none. The rows that a verb leaves are among those of the source.
ibex_column_shapes <- function(x, name, fn, reader, shapes) {
    source <- ibex_source_column(x, name)
    cache <- x$unique_cache
    if (is.null(source) || is.null(cache) || isTRUE(cache[["file"]])) return(NULL)
    id <- paste(fn, source, sep = "\r")
    if (is.null(cache[[id]])) {
        text <- paste0("String(", ibex_quote_identifier(source), ")")
        arms <- vapply(seq_along(shapes), function(k) {
            paste0("(regex_contains(", text, ", ", ibex_quote_text(shapes[[k]]$pattern), ") && !is_null(", reader, "(", text,
                   ", ", ibex_quote_text(shapes[[k]]$format), "))) => ", k, ", ")
        }, character(1))
        # as.POSIXct() alone stops at an empty text.
        query <- paste0(x$source, "[filter !is_null(", ibex_quote_identifier(source), ")",
                        if (fn != "as.POSIXct") paste0(" && ", text, " != \"\""), "][select { n = count() }, by { shape = (case { ", paste(arms, collapse = ""), "else => 0 }) }];")
        cache[[id]] <- tryCatch(as.integer(session_eval(x$session, query)$shape), error = function(e) 0L)
    }
    if (!0L %in% cache[[id]]) sort(cache[[id]])
}

# The date or time that a text names. With a `format` the text is read by it, as
# R does. Without one, R and lubridate find the format in the texts, so all of
# them have to be of a form that is known beforehand.
ibex_translate_time_text <- function(fn, value, expr, quo_env, x, state) {
    constant <- function(arg) ibex_constant_argument(arg, quo_env, x, state, expr)
    if (!value$type %in% c("String", "Categorical")) {
        ibex_unsupported(paste0("Native ", fn, "() reads text, not ", value$type, "."), expr)
    }
    date <- fn %in% c("as.Date", "ymd", "mdy", "dmy")
    args <- ibex_match_arguments(expr, switch(fn,
        as.Date = function(x, format = NULL, tryFormats = NULL, optional = FALSE) NULL,
        as.POSIXct = function(x, tz = "", format = NULL, tryFormats = NULL, optional = FALSE) NULL,
        function(..., quiet = FALSE, tz = NULL, locale = NULL, truncated = 0) NULL
    ))
    if (fn != "as.Date" && fn != "as.POSIXct" && length(args$...) != 1L ||
        any(c("tryFormats", "locale", "truncated") %in% names(args)) || (date && !is.null(args$tz))) {
        ibex_unsupported(paste0("Unsupported arguments to `", fn, "()`."), expr)
    }
    if (!date && !identical(constant(args$tz) %||% if (fn == "as.POSIXct") "" else "UTC", "UTC")) {
        ibex_unsupported("Text is read as a time in UTC only. Name it with `tz = \"UTC\"`.", expr)
    }
    type <- if (date) "Date" else "Timestamp"
    read <- function(reader, formats) {
        text <- if (value$type == "Categorical") ibex_call("String", list(value$code)) else value$code
        codes <- lapply(formats, function(format) ibex_call(reader, list(text, ibex_quote_text(format))))
        code <- if (length(codes) == 1L) codes[[1L]] else ibex_call("coalesce", codes)
        if (!date) code$known_zone <- "UTC"
        ibex_result_of(list(value), code, type, TRUE)
    }
    if (!is.null(args$format)) {
        format <- constant(args$format)
        directives <- if (rlang::is_string(format)) regmatches(format, gregexpr("%.?", format))[[1L]]
        directives <- substr(directives, 2L, 2L)
        # The core reads names in English. Where a part is missing, R takes today's.
        known <- c("Y", "y", "m", "d", "e", "H", "M", "S", "F", "T", "R", "%",
                   if (ibex_english_months()) c("b", "B", "h"), if (ibex_english_noon()) c("I", "p"))
        times <- function(...) sum(directives %in% c(...))
        if (!length(directives) || !all(directives %in% known) || grepl("[^\x20-\x7e]", format) ||
            times("Y", "y", "F") != 1L || times("m", "b", "B", "h", "F") != 1L || times("d", "e", "F") != 1L ||
            times("H", "I", "T", "R") > 1L || times("I") != times("p")) {
            ibex_unsupported("A native format names the year, month and day once, and holds nothing special.", expr)
        }
        return(read(if (date) "__ibex_r_parse_date" else "__ibex_r_parse_timestamp", format))
    }
    shapes <- ibex_time_shapes(fn)
    reader <- if (date) "parse_date" else "parse_timestamp"
    column <- if (identical(value$code$kind, "column")) value$code$name
    found <- if (!is.null(column)) ibex_column_shapes(x, column, fn, reader, shapes)
    # as.Date() and as.POSIXct() have one format for all.
    if (is.null(found) || (!startsWith(fn, "ymd") && !fn %in% c("mdy", "dmy") && length(found) > 1L)) {
        ibex_unsupported(paste0("Native ", fn, "() needs a `format`, or a column in which all texts have the same usual one."),
                         expr)
    }
    if (!length(found)) found <- 1L
    read(reader, vapply(shapes[found], `[[`, character(1), "format"))
}

ibex_translate_date_format <- function(fn, value, format, zone, x, state, expr) {
    if (!value$type %in% c("Date", "Timestamp") || !rlang::is_string(format) || !rlang::is_string(zone)) {
        ibex_unsupported(paste0("Native ", fn, "() writes a date or time in one format."), expr)
    }
    directives <- gsub("%", "", regmatches(format, gregexpr("%.?", format))[[1L]], fixed = TRUE)
    supported <- strsplit("YymdeHIMSjuwVGFTRD", "")[[1L]]
    # The core writes names in English.
    if (ibex_english_months()) supported <- c(supported, "b", "B", "h")
    week <- c("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
    if (identical(base::format(as.Date("2026-01-05") + 0:6, "%A"), week) &&
        identical(base::format(as.Date("2026-01-05") + 0:6, "%a"), substr(week, 1L, 3L))) {
        supported <- c(supported, "a", "A")
    }
    if (ibex_english_noon()) supported <- c(supported, "p")
    # An empty one is a percent sign.
    if (!nzchar(format) || !all(directives %in% c(supported, "")) || grepl("%$", gsub("%%", "", format, fixed = TRUE)) ||
        grepl("[^\x20-\x7e]", format)) {
        ibex_unsupported("The format holds something that is not native.", expr)
    }
    if (value$type == "Date" && nzchar(zone)) ibex_unsupported("A date has no time zone.", expr)
    if (!nzchar(zone)) {
        # strftime() reads a time on the clock of the session, and format() on its own.
        zone <- if (fn == "strftime" && value$type == "Timestamp") .Call(ibex_c_posixct_zone, .POSIXct(0))
    }
    if (identical(zone, "UTC")) zone <- NA_character_
    wall <- ibex_wall_clock(value, x, state, expr, zone)
    ibex_result_of(list(value), ibex_call("strftime", list(wall$code, ibex_quote_text(format))), "String")
}

# The number that as.numeric() gives a difference of dates or times, for `arg` as
# difftime(a, b, units = "mins"), whose unit `units` may name instead. NULL if it
# is something else.
ibex_translate_difference <- function(arg, units, quo_env, x, context, state, inside_aggregate, expr) {
    while (rlang::is_call(arg, "(", n = 1L)) arg <- arg[[2L]]
    if (!is.call(arg)) return(NULL)
    if (identical(ibex_call_identity(arg[[1L]], quo_env), "base::difftime")) {
        args <- ibex_match_arguments(arg, function(time1, time2, tz = NULL, units = "auto") NULL)
        if (!is.null(args$tz)) ibex_unsupported("difftime() with a `tz` is not native.", expr)
        units <- units %||% args$units
        operands <- args[c("time1", "time2")]
    } else if (rlang::is_call(arg, "-", n = 2L) && !is.null(units)) {
        operands <- as.list(arg)[-1L]
    } else {
        return(NULL)
    }
    unit <- if (!is.null(units)) ibex_constant_argument(units, quo_env, x, state, expr)
    seconds <- if (rlang::is_string(unit)) switch(unit, secs = 1, mins = 60, hours = 3600, days = 86400, weeks = 604800)
    values <- lapply(unname(operands), function(operand) {
        ibex_translate_expr(operand, quo_env, x, context, state, inside_aggregate)
    })
    types <- vapply(values, `[[`, character(1), "type")
    if (is.null(seconds) || !types[[1L]] %in% c("Date", "Timestamp") || types[[1L]] != types[[2L]]) {
        ibex_unsupported("A native difference is of two dates or two times, in given units.", expr)
    }
    ibex_refuse_infinite_time(values, expr)
    count <- ibex_call("Float64", list(ibex_fragment("(", values[[1L]]$code, " - ", values[[2L]]$code, ")")))
    # In days, or in nanoseconds.
    code <- if (types[[1L]] == "Date") {
        ibex_fragment("(", count, " * 86400.0 / ", format(seconds, scientific = FALSE), ".0)")
    } else {
        ibex_fragment("(", count, " / ", format(seconds * 1e9, scientific = FALSE), ".0)")
    }
    ibex_result_of(values, code, "Float64")
}
