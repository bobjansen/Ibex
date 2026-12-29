# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Regular expressions of base R (TRE), of `perl = TRUE` (PCRE) and of stringr (ICU),
# as RE2 patterns that find the same.

# The characters that mean something in a regular expression.
ibex_regex_special <- c("\\", "^", "$", ".", "|", "?", "*", "+", "(", ")", "[", "]", "{", "}")

ibex_regex_literal <- function(text) {
    characters <- strsplit(text, "", fixed = TRUE)[[1L]]
    special <- characters %in% ibex_regex_special
    characters[special] <- paste0("\\", characters[special])
    paste(characters, collapse = "")
}

# Which of the characters `text` match `source`, asked of the engine itself.
ibex_regex_matches <- function(source, text, flavour, ignore_case = FALSE) {
    switch(flavour,
        base = grepl(source, text, ignore.case = ignore_case),
        perl = grepl(source, text, ignore.case = ignore_case, perl = TRUE),
        stringr = getExportedValue("stringr", "str_detect")(
            text, getExportedValue("stringr", "regex")(source, ignore_case = ignore_case))
    )
}

# The characters for which `test` is TRUE, as ranges for a bracket expression. It is
# asked once in a session for each `key`.
ibex_character_ranges <- function(key, test) {
    known <- ibex_dplyr_state$characters[[key]]
    if (!is.null(known)) return(known)
    # Where Unicode has characters, and one of each stretch without.
    codes <- c(1:0xd7ff, 0xe000:0x323af, 0x32400, 0xe0001, 0xe0020:0xe01ef, 0xe0200)
    last <- c(codes[-1L] - 1L, 0x10ffff)
    last[codes == 0xd7ff] <- 0xd7ff
    hit <- which(test(intToUtf8(codes, multiple = TRUE)))
    if (!length(hit)) return(NULL)
    starts <- c(TRUE, diff(hit) != 1L)
    ranges <- paste(sprintf("\\x{%x}-\\x{%x}", as.integer(codes[hit[starts]]),
                            as.integer(last[hit[c(starts[-1L], TRUE)]])), collapse = "")
    ibex_dplyr_state$characters[[key]] <- ranges
    ranges
}

ibex_class_ranges <- function(source, flavour) {
    if (flavour == "perl") {
        # Of ASCII only.
        ranges <- c("\\w" = "0-9A-Za-z_", "\\s" = "\\t-\\r ", "\\d" = "0-9")[source]
        if (!is.na(ranges)) return(unname(ranges))
    }
    if (flavour == "base" && source == "\\d") return("0-9")
    ibex_character_ranges(paste(flavour, source), function(text) ibex_regex_matches(source, text, flavour))
}

ibex_class_names <- c("alnum", "alpha", "blank", "cntrl", "digit", "lower", "punct", "space", "upper")

# `pattern` as a list with the RE2 pattern `code` and the number of its `groups`, or
# NULL if it is not certain to find the same. `use` says what the match is for:
# "find" whether there is one, "locate" where it starts, "extract" and "replace" for
# its extent. A `$` that also matches before a line end makes that line end the last
# group, whose number is `line_end`.
#
# Base R looks for the longest match and the others for the first, as RE2 does. The
# two agree if at every character there is one way to go on.
ibex_regex_pattern <- function(pattern, flavour, use = c("find", "locate", "extract", "replace"), ignore_case = FALSE) {
    use <- match.arg(use)
    extent <- use %in% c("extract", "replace")
    unknown <- function() rlang::abort("unknown pattern", class = "ibex_regex_unknown")
    characters <- strsplit(enc2utf8(pattern), "", fixed = TRUE)[[1L]]
    n <- length(characters)
    line_ends <- if (flavour == "perl") "\n" else c("\n", "\v", "\f", "\r", "\u0085", "\u2028", "\u2029")
    letters_of <- function(text) grepl("^[A-Za-z]$", text)
    if (ignore_case && any(utf8ToInt(paste(characters, collapse = "")) > 127L)) return(NULL)
    at <- function(position) if (position >= 1L && position <= n) characters[[position]] else ""
    i <- 1L
    groups <- 0L
    # What the parts of the pattern can match, in order, for the questions below.
    atoms <- list()
    choices <- FALSE
    line_end <- FALSE
    after_group <- FALSE
    # A class matches what it says, also where the rest ignores case.
    class_code <- function(ranges, negated = FALSE) {
        code <- paste0(if (negated) "[^" else "[", ranges, "]")
        if (ignore_case && flavour != "base") paste0("(?-i:", code, ")") else code
    }
    sample <- NULL
    # Whether each character of a sample matches an atom.
    accepts <- function(atom, text = NULL) {
        if (is.null(text)) {
            if (is.null(sample)) sample <<- unique(c(characters, intToUtf8(1:0x2fff, multiple = TRUE)))
            text <- sample
        }
        ibex_regex_matches(atom$source, text, flavour, ignore_case)
    }

    escape <- function() {
        char <- at(i + 1L)
        source <- paste0("\\", char)
        i <<- i + 2L
        code <- if (char %in% c("w", "s", "d")) {
            if (flavour == "stringr" && char == "d") "\\p{Nd}" else class_code(ibex_class_ranges(source, flavour))
        } else if (char %in% c("W", "S", "D")) {
            if (flavour == "stringr" && char == "D") "\\P{Nd}" else {
                class_code(ibex_class_ranges(tolower(source), flavour), negated = TRUE)
            }
        } else if (char %in% c("t", "n", "r", "f")) {
            source
        } else if (grepl("^[!-&(-/:;=?@\\[-_{-~]$", char, perl = TRUE)) {
            ibex_regex_literal(char)
        } else unknown()
        list(code = code, source = source)
    }

    bracket <- function() {
        from <- i
        i <<- i + 1L
        code <- ""
        negated <- at(i) == "^"
        if (negated) i <<- i + 1L
        first <- i
        add <- function(text) code <<- paste0(code, text)
        single <- function(char) {
            add(if (char %in% c("-", "\\", "]", "[", "^", "&")) paste0("\\", char) else char)
            if (ignore_case && flavour == "base" && letters_of(char)) {
                add(if (char == toupper(char)) tolower(char) else toupper(char))
            }
        }
        while (i <= n && !(at(i) == "]" && i > first)) {
            char <- at(i)
            if (char == "[") {
                rest <- paste(characters[i:min(n, i + 9L)], collapse = "")
                name <- sub("^\\[:([a-z]+):\\].*$", "\\1", rest)
                if (!name %in% ibex_class_names || (ignore_case && (flavour == "perl" || name %in% c("upper", "lower")))) unknown()
                ranges <- if (flavour == "perl") paste0("[:", name, ":]") else ibex_class_ranges(paste0("[[:", name, ":]]"), flavour)
                if (is.null(ranges)) unknown()
                add(ranges)
                i <<- i + nchar(name) + 4L
            } else if (char == "\\") {
                # To base R a backslash in brackets is a character.
                escaped <- at(i + 1L)
                if (flavour == "base") unknown()
                if (escaped %in% c("w", "s", "d")) {
                    if (ignore_case) unknown()
                    add(if (flavour == "stringr" && escaped == "d") "\\p{Nd}" else {
                        ibex_class_ranges(paste0("\\", escaped), flavour)
                    })
                } else if (escaped %in% c("t", "n", "r", "f")) {
                    add(paste0("\\", escaped))
                } else if (grepl("^[!-/:-@\\[-_{-~]$", escaped, perl = TRUE)) {
                    single(escaped)
                } else unknown()
                i <<- i + 2L
                if (at(i) == "-" && at(i + 1L) != "]") unknown()
            } else if (at(i + 1L) == "-" && !at(i + 2L) %in% c("]", "")) {
                range <- paste0(char, "-", at(i + 2L))
                if (!grepl("^([a-z]-[a-z]|[A-Z]-[A-Z]|[0-9]-[0-9])$", range, perl = TRUE) ||
                    utf8ToInt(char) > utf8ToInt(at(i + 2L))) {
                    unknown()
                }
                add(range)
                if (ignore_case && flavour == "base" && letters_of(char)) {
                    add(if (char == toupper(char)) tolower(range) else toupper(range))
                }
                i <<- i + 3L
            } else if (char == "-" && i != first && at(i + 1L) != "]") {
                unknown()
            } else if (char %in% c("&", "^", "]") && !(flavour == "perl" && char == "&")) {
                # The dialects disagree on these.
                unknown()
            } else {
                single(char)
                i <<- i + 1L
            }
        }
        if (i > n || i == first) unknown()
        i <<- i + 1L
        list(code = paste0(if (negated) "[^" else "[", code, "]"), source = paste(characters[from:(i - 1L)], collapse = ""))
    }

    quantifier <- function() {
        count <- at(i)
        if (!count %in% c("*", "+", "?", "{")) return(NULL)
        least <- if (count == "+") 1L else 0L
        most <- if (count == "?") 1 else Inf
        if (count == "{") {
            rest <- paste(characters[i:n], collapse = "")
            count <- regmatches(rest, regexpr("^\\{[0-9]{1,3}(,([0-9]{1,3})?)?\\}", rest))
            if (!length(count)) unknown()
            limits <- as.integer(regmatches(count, gregexpr("[0-9]+", count))[[1L]])
            if (any(limits > 60L) || is.unsorted(limits)) unknown()
            least <- limits[[1L]]
            most <- if (length(limits) == 2L) limits[[2L]] else if (grepl(",", count, fixed = TRUE)) Inf else least
        }
        i <<- i + nchar(count)
        lazy <- at(i) == "?"
        if (lazy) {
            if (flavour == "base") unknown()
            count <- paste0(count, "?")
            i <<- i + 1L
        }
        if (at(i) %in% c("*", "+", "?", "{")) unknown()
        list(code = count, least = least, most = most, lazy = lazy)
    }

    # Letters that ICU also finds as one: the ligatures and the sharp s.
    folded <- function() {
        run <- 0L
        while (letters_of(at(i + run))) run <- run + 1L
        if (at(i + run) %in% c("*", "+", "?", "{")) run <- run - 1L
        if (run < 2L) return(NULL)
        text <- tolower(paste(characters[seq(i, length.out = run)], collapse = ""))
        found <- regmatches(text, regexpr("^(s[st]+|f[fil]+)", text))
        if (!length(found)) return(NULL)
        code <- switch(found, ss = "ss|\u00df|\u1e9e", st = "st|\ufb05|\ufb06", ff = "ff|\ufb00", fi = "fi|\ufb01", fl = "fl|\ufb02",
                       ffi = "ffi|\ufb00i|f\ufb01|\ufb03", ffl = "ffl|\ufb00l|f\ufb02|\ufb04",
                       sst = "sst|\u00dft|\u1e9et|s\ufb05|s\ufb06", unknown())
        i <<- i + nchar(found)
        paste0("(?:", code, ")")
    }

    # The rest of a sequence, up to a `|`, a `)` or the end.
    sequence <- function(depth) {
        code <- ""
        empty <- TRUE
        parts <- 0L
        before <- "start"
        after_group <<- FALSE
        while (i <= n && !at(i) %in% c("|", ")")) {
            char <- at(i)
            if (before == "end") unknown()
            if (char == "^") {
                if (before != "start") unknown()
                code <- "^"
                before <- "anchor"
                i <<- i + 1L
                next
            }
            if (char == "$") {
                if (before == "start" || !at(i + 1L) %in% c("", "|", ")")) unknown()
                # Base R misses matches of an alternative to an empty text.
                if (before == "anchor" && n > 2L) unknown()
                code <- paste0(code, line_end_code(depth, before == "anchor"))
                before <- "end"
                i <<- i + 1L
                next
            }
            if (char == "\\" && at(i + 1L) == "b") {
                code <- paste0(code, word_boundary(before, depth))
                if (before == "start") before <- "boundary" else if (flavour != "perl") before <- "end"
                next
            }
            if (char == "(") {
                capture <- at(i + 1L) != "?"
                if (!capture && (flavour == "base" || at(i + 2L) != ":")) unknown()
                i <<- i + if (capture) 1L else 3L
                if (capture) groups <<- groups + 1L
                inner <- alternatives(depth + 1L)
                if (at(i) != ")") unknown()
                i <<- i + 1L
                count <- quantifier()
                if (!is.null(count)) {
                    if (use != "find" && (flavour == "base" || inner$empty)) unknown()
                    choices <<- TRUE
                }
                code <- paste0(code, if (capture && use != "find") "(" else "(?:", inner$code, ")", count$code)
                after_group <<- TRUE
                empty <- empty && (inner$empty || (!is.null(count) && count$least == 0L))
                before <- "part"
                next
            }
            if (char %in% c("*", "+", "?", "{", "]", "}")) unknown()
            if (ignore_case && flavour == "stringr" && !is.null(run <- folded())) {
                atoms <<- c(atoms, list(list(source = "s|f", least = 1L, most = 3, lazy = FALSE)))
                code <- paste0(code, run)
                empty <- FALSE
                before <- "part"
                next
            }
            atom <- if (char == "\\") escape() else if (char == "[") bracket() else {
                i <<- i + 1L
                list(source = char, code = if (char == ".") {
                    switch(flavour, base = "(?s:.)", perl = "[^\\n]", stringr = "[^\\n\\v\\f\\r\\x{85}\\x{2028}\\x{2029}]")
                } else if (ignore_case && flavour == "base" && letters_of(char)) {
                    paste0("[", toupper(char), tolower(char), "]")
                } else char)
            }
            # Base R miscounts what is not in a named class.
            if (flavour == "base" && at(i) == "{" && grepl("^(\\\\[WSD]|\\[\\^.*\\[:)", atom$source)) unknown()
            count <- quantifier() %||% list(code = "", least = 1L, most = 1, lazy = FALSE)
            atoms <<- c(atoms, list(c(atom["source"], count[c("least", "most", "lazy")])))
            code <- paste0(code, atom$code, count$code)
            after_group <<- FALSE
            empty <- empty && count$least == 0L
            before <- "part"
        }
        if (before == "start" || (before == "anchor" && (extent || n > 1L))) unknown()
        list(code = code, empty = empty)
    }

    alternatives <- function(depth) {
        branches <- list(sequence(depth))
        while (at(i) == "|") {
            if (extent && flavour == "base") unknown()
            choices <<- TRUE
            i <<- i + 1L
            branches <- c(branches, list(sequence(depth)))
        }
        list(code = paste(vapply(branches, `[[`, character(1), "code"), collapse = "|"),
             empty = any(vapply(branches, `[[`, logical(1), "empty")))
    }

    line_end_code <- function(depth, whole) {
        if (flavour == "base") return("$")
        last <- if (length(atoms)) atoms[[length(atoms)]]
        # It takes the line end along itself.
        if (!whole && !after_group && !is.null(last) && last$most == Inf && !last$lazy &&
            all(accepts(last, line_ends))) {
            return("$")
        }
        # It is not between a \r and a \n, which RE2 cannot ask for.
        if (flavour == "stringr" && any(vapply(atoms, function(atom) accepts(atom, "\r"), logical(1)))) unknown()
        ends <- if (flavour == "perl") "\\n" else "\\r\\n|[\\n\\v\\f\\r\\x{85}\\x{2028}\\x{2029}]"
        if (!extent) return(paste0("(?:", ends, ")?$"))
        if (depth > 0L || choices || i != n) unknown()
        line_end <<- TRUE
        paste0("(", ends, ")?$")
    }

    # RE2 knows word boundaries in ASCII only.
    word_boundary <- function(before, depth) {
        i <<- i + 2L
        if (flavour == "perl") return("\\b")
        if (use != "find" || depth > 0L || !before %in% c("start", "part")) unknown()
        word <- function(atom) !is.null(atom) && all(accepts(list(source = "\\w"))[accepts(atom)])
        others <- paste0("[^", ibex_class_ranges("\\w", flavour), if (flavour == "stringr") "\\p{Cf}\\p{M}", "]")
        if (before == "part") {
            if (after_group || atoms[[length(atoms)]]$least == 0L || !word(atoms[[length(atoms)]]) || !at(i) %in% c("", "|")) unknown()
            return(paste0("(?:$|", others, ")"))
        }
        # What follows decides, so look at it and come back.
        saved <- list(i, atoms)
        following <- if (at(i) == "\\") escape() else if (at(i) == "[") bracket() else if (letters_of(at(i)) || grepl("^[0-9_]$", at(i))) {
            i <<- i + 1L
            list(source = at(i - 1L))
        }
        count <- if (!is.null(following)) quantifier()
        i <<- saved[[1L]]
        if (is.null(following) || (!is.null(count) && count$least == 0L) || !word(following)) unknown()
        # ICU looks past marks and invisible characters for the one before.
        paste0("(?:^|", others, ")", if (flavour == "stringr") "[\\p{Cf}\\p{M}]*")
    }

    tryCatch({
        whole <- alternatives(0L)
        if (i <= n) unknown()
        if (use == "replace" && whole$empty) unknown()
        if (extent && flavour == "base" && sum(vapply(atoms, function(atom) atom$least != atom$most, logical(1))) > 1L) {
            # One way to go on: what repeats is never what may come next.
            matched <- lapply(atoms, accepts)
            for (k in seq_along(atoms)) {
                if (atoms[[k]]$least == atoms[[k]]$most) next
                for (later in seq_len(length(atoms) - k) + k) {
                    if (any(matched[[k]] & matched[[later]])) unknown()
                    if (atoms[[later]]$least > 0L) break
                }
            }
        }
        if (line_end) groups <- groups + 1L
        list(code = paste0(if (ignore_case && flavour != "base") "(?i)", whole$code), groups = groups,
             line_end = if (line_end) groups,
             # Whether a match may hold a line end.
             lines = any(vapply(atoms, function(atom) any(accepts(atom, line_ends)), logical(1))))
    }, ibex_regex_unknown = function(e) NULL)
}

# The text that `pattern` stands for if it is a plain one, or NULL.
ibex_regex_plain <- function(pattern) {
    escaped <- "\\\\([!-/:-@\\[-_{-~])"
    rest <- strsplit(gsub(escaped, "", pattern, perl = TRUE), "", fixed = TRUE)[[1L]]
    if (!any(rest %in% ibex_regex_special)) gsub(escaped, "\\1", pattern, perl = TRUE)
}
