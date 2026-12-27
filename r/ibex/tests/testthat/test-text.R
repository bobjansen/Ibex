# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

words <- c("item_1", "a.b", "ab", "aab", "a\nb", "b\n", "b", "", NA, "\u65e5\u672c\u00e9", "  x y\t", "$5 [x]",
           "report.csv", "report.csv\n", "a+b", "back\\slash", "2026-01-05", "ABCabc123", "-", "\u0663",
           "\u00a0nbsp\u00a0", "a\rb", "a\vb", "a\u2028b", "aaa", "xaay", "abab", "{q}", "a^b", "a&b")
input <- tibble::tibble(s = words, `odd name` = rev(words), f = factor(words), i = seq_along(words),
                        num = replace(seq_along(words) * 50000L, 3, NA), b = rep_len(c(TRUE, FALSE, NA), length(words)),
                        d = as.Date("2026-01-01") + seq_along(words), x = seq_along(words) / 3,
                        g = rep_len(c("u", "v"), length(words)))
t <- ibex_tbl(input, fallback = "error")
same <- function(verbs) expect_equal(dplyr::collect(verbs(t)), verbs(input))
refuse <- function(...) expect_error(dplyr::mutate(t, ...), class = "ibex_translation_error")

test_that("paste and paste0 join columns and values", {
    unit <- "EUR"
    same(function(t) dplyr::mutate(t,
        a = paste0(s, "_", `odd name`), c = paste(s, i), e = paste(s, num, b, sep = " $`\"{"),
        h = paste0("d", d), j = paste(f, unit, 1L, TRUE, NA, 2.5), k = paste0(i + 1L, "x"), l = paste(s),
        m = paste0("a", "b"), o = paste(s, i, sep = "")))
    same(function(t) dplyr::filter(t, paste0(g, i) == "u3"))
    same(function(t) dplyr::arrange(dplyr::count(t, k = paste(g, b)), k))
    same(function(t) dplyr::arrange(dplyr::summarise(t, k = paste0(dplyr::n(), " rows"), .by = g), g))
    same(function(t) dplyr::mutate(t, a = paste0(x, "a"), c = paste(x * 1e6, x / 1e6, -x)))
    refuse(a = paste(s, collapse = ","))
    refuse(a = paste0(s, words))
})

test_that("as.character gives R's text", {
    same(function(t) dplyr::mutate(t, a = as.character(i), c = as.character(b), e = as.character(f),
                                   h = as.character(d), j = as.character(s), k = as.character(num)))
    numbers <- tibble::tibble(
        x = c(0.1 + 0.2, 1e5, 123456, 1e15, 2^53, 1 / 3, 1e-4, 0.00012, 1e22, 123456789012345678, -0, -2.5, 100, NaN, Inf, -Inf, NA),
        p = as.POSIXct("2026-01-01", tz = "America/New_York") + c(0, 5.5, 0.25, 3600, 59, 1 / 3, 86400, 7:14, NA, 0))
    texts <- function(t) dplyr::mutate(t, a = as.character(x), b = paste(x), c = as.character(p), e = paste(p))
    expect_equal(dplyr::collect(texts(ibex_tbl(numbers, fallback = "error"))), texts(numbers))
})

test_that("lengths and parts of a text count characters", {
    same(function(t) dplyr::mutate(t, a = nchar(s), c = substr(s, 1, 3), e = substr(s, 0, 2), h = substr(s, 3, 2),
                                   j = substr(s, 2, 100), k = substring(s, 2), l = substring(s, 2, 3),
                                   m = substr(f, -1, 1)))
    same(function(t) dplyr::mutate(t, a = substr(s, i, i + 1L), c = substr(s, nchar(s) - 1, nchar(s)),
                                   e = substring(s, nchar(s)), h = substr(s, num, 3), j = substr(i, 2, 2)))
    refuse(a = nchar(s, "bytes"))
    refuse(a = nchar(f))
})

test_that("trimws trims what R trims", {
    same(function(t) dplyr::mutate(t, a = trimws(s), c = trimws(s, "left"), e = trimws(s, which = "right")))
    refuse(a = trimws(s, whitespace = "x"))
})

patterns <- c("a", "^a", "b$", "^b$", "a.b", ".", "a\\.b", "\\.csv$", "^item_[0-9]+$", "[a-z]+", "[^a-z]", "[-x]", "[x-]",
              "a|b\\+", "^(ab)+$", "(x|y)$", "a{2}", "a{1,2}b", "\\d{4}-\\d{2}", "\\$5", "\\[x\\]", "[[:digit:]]",
              "[$.]", "\\\\", "\u672c", "^$", "x?", "a*b", "\\{q\\}", "\\^", " ")
# The classes of each dialect, and word boundaries at the ends.
classes <- c("\\w", "\\s", "\\W", "\\S+", "\\D", "[[:alpha:]]", "[^[:space:]]", "[[:punct:]]", "[[:digit:]_]", "\\bitem", "\\bb\\b",
             "\\w+$", "a\t")
unsure <- c("(?i)A", "a++", "(a", "a)", "[a", "*a", "a{", "(?=a)", "(a)\\1", "[a-Z]", "|a", "a^b", "a$b", "[&&a]", "",
            "\\1", "\\", "a|", "()", "^*", "[]a]", "[a^]", "a{2,1}", "a{,2}", "\\<a", "^$|a")

test_that("grepl finds what R finds", {
    # Before Ibex translates one, R has to accept it.
    for (pattern in c(patterns, classes)) {
        code <- ibex_regex_pattern(pattern, "base")
        if (pattern != "^$") expect_false(is.null(code), label = pattern)
        if (!is.null(code)) same(function(t) dplyr::mutate(t, a = grepl(!!pattern, s), c = grepl(!!pattern, f)))
    }
    for (pattern in c(words[!is.na(words) & nzchar(words)], ".", "[")) {
        same(function(t) dplyr::mutate(t, a = grepl(!!pattern, s, fixed = TRUE)))
    }
    for (pattern in c(unsure, "a+?", "(?:a)", "[\\d]", "\\W{2}")) refuse(a = grepl(!!pattern, s))
    for (pattern in c("^item", "aB", "[a-c]b", "\\w", "S")) {
        same(function(t) dplyr::mutate(t, a = grepl(!!pattern, s, ignore.case = TRUE),
                                       c = grepl(!!pattern, s, ignore.case = TRUE, perl = TRUE)))
    }
    for (pattern in c(patterns, classes, "(?:a)", "[\\d.]", "a+?b")) {
        if (pattern == "^$") next
        same(function(t) dplyr::mutate(t, a = grepl(!!pattern, s, perl = TRUE)))
    }
    same(function(t) dplyr::mutate(t, a = grepl("1", i), c = as.integer(regexpr("b", s)), e = as.integer(regexpr("[.]", s))))
    refuse(a = grepl("a", s, useBytes = TRUE))
    same(function(t) dplyr::filter(t, grepl("^a", s)))
    same(function(t) dplyr::filter(t, !grepl("^a", s)))
})

test_that("startsWith and endsWith are literal", {
    same(function(t) dplyr::mutate(t, a = startsWith(s, "a."), c = endsWith(s, ".csv"), e = startsWith(s, ""),
                                   h = endsWith(s, "b"), j = startsWith(s, "$5 [")))
    same(function(t) dplyr::filter(t, startsWith(s, "a")))
    refuse(a = startsWith(s, `odd name`))
})

test_that("sub and gsub replace what R replaces", {
    replaceable <- c("a", "^a", "b$", ".", "a\\.b", "[a-z]+", "[^a-z]", "a{2}", "\\d", "[0-9]+", "a*b", "ab?", " +", "\\\\",
                     "a.*b")
    for (pattern in replaceable) {
        expect_false(is.null(ibex_regex_pattern(pattern, "base", "replace")), label = pattern)
        same(function(t) dplyr::mutate(t, a = sub(!!pattern, "<$1>", s), c = gsub(!!pattern, "-", s), e = gsub(!!pattern, "", f)))
    }
    same(function(t) dplyr::mutate(t, a = sub(".", "$", s, fixed = TRUE), c = gsub("a", "\\1", s, fixed = TRUE)))
    # Several repeats where each character leaves one way to go on.
    for (pattern in c("(a)", "(a+)b+", "(\\w+)-(\\w+)", "([0-9]+)-([0-9]+)", "(\\s+)", "(.)b")) {
        same(function(t) dplyr::mutate(t, a = sub(!!pattern, "<\\1>", s), c = gsub(!!pattern, "\\1\\\\", s)))
    }
    same(function(t) dplyr::mutate(t, a = sub("(\\w+?)_(.*)", "\\2 \\1", s, perl = TRUE), c = gsub("a|ab", "-", s, perl = TRUE),
                                   e = sub("b$", "-", s, perl = TRUE)))
    for (pattern in c("a*", "a?", "a|ab", "a?b?ab?", "^", ".*b.*")) refuse(a = gsub(!!pattern, "-", s))
    refuse(a = gsub("a", "\\0", s))
    refuse(a = gsub("a", "\\1", s))
    refuse(a = gsub("(a)", "\\U\\1", s, perl = TRUE))
})

test_that("stringr's functions run natively", {
    skip_if_not_installed("stringr")
    library(stringr, warn.conflicts = FALSE)
    withr <- on.exit(detach("package:stringr"))
    for (pattern in setdiff(c(patterns, classes, "[\\w.]", "(?:a)", "a+?b"), c("^$", "a\t"))) {
        expect_false(is.null(ibex_regex_pattern(pattern, "stringr")), label = pattern)
        same(function(t) dplyr::mutate(t, a = str_detect(s, !!pattern)))
        if (!grepl("\\b", pattern, fixed = TRUE)) same(function(t) dplyr::mutate(t, a = str_starts(s, !!pattern)))
    }
    for (pattern in setdiff(unsure, "")) refuse(a = str_detect(s, !!pattern))
    for (pattern in c("a", "^a", ".", "[a-z]+", "[^a-z]", "a{2}", "\\d", "a*b", "ab?", "a+b+")) {
        same(function(t) dplyr::mutate(t, a = str_replace(s, !!pattern, "<$1>"), c = str_replace_all(s, !!pattern, "-"),
                                       e = str_remove(s, !!pattern), h = str_remove_all(s, !!pattern)))
    }
    same(function(t) dplyr::mutate(t, a = str_detect(s, fixed(".")), c = str_ends(s, fixed("b")),
                                   e = str_replace_all(s, fixed("."), "!"), h = str_length(s),
                                   j = str_sub(s, 1, 4), k = str_sub(s, 2), l = str_sub(s, 3, 2),
                                   m = str_trim(s), n = str_trim(s, "left"), o = str_c(s, "_", i, b),
                                   p = str_c(s, g, sep = "-")))
    same(function(t) dplyr::mutate(t, a = str_starts(s, fixed("a")), c = str_starts(s, fixed("a."), negate = TRUE),
                                   e = str_ends(s, fixed(".csv")), h = str_ends(s, fixed("b"), negate = TRUE)))
    same(function(t) dplyr::filter(t, str_detect(s, "^a")))
    same(function(t) dplyr::mutate(t, a = str_detect(s, regex("AB", ignore_case = TRUE)), c = str_detect(s, "a", negate = TRUE),
                                   e = str_replace(s, "b$", "-"), h = str_replace_all(s, c(a = "b", b = "c", "_" = "")),
                                   j = str_replace(s, "(\\w)_(\\w)", "\\2$\\1\\0"), k = str_ends(s, "[bc]")))
    # Letters that ignoring case also finds as one character.
    odd <- tibble::tibble(s = c("first", "\ufb01rst", "STATUS", "\ufb06atus", "stra\u00dfe", "STRASSE", "o\ufb03ce", "K", "\u212a", NA))
    ligatures <- function(t) dplyr::mutate(t, a = str_detect(s, regex("fir", ignore_case = TRUE)), b = str_detect(s, regex("st", ignore_case = TRUE)),
                                           c = str_detect(s, regex("ss", ignore_case = TRUE)), e = str_detect(s, regex("ffi", ignore_case = TRUE)),
                                           f = str_detect(s, regex("k", ignore_case = TRUE)))
    expect_equal(dplyr::collect(ligatures(ibex_tbl(odd, fallback = "error"))), ligatures(odd))
    refuse(a = str_detect(s, "[^a]$"))
    refuse(a = str_replace_all(s, "(\\s)$", ""))
    refuse(a = str_detect(s, coll("a")))
    refuse(a = str_detect(s, regex("a", multiline = TRUE)))
    refuse(a = str_to_upper(s, "tr"))
    for (pattern in c("a", "[a-z]+", "\\d+", "a|b", "(a|x)b?", "[a-z]*", "^.", "a{2}", "[0-9]{4}-[0-9]{2}")) {
        same(function(t) dplyr::mutate(t, a = str_extract(s, !!pattern)))
    }
    for (pattern in c("a$", "(ab)+", "\\w+", "\\w+$", "[a-z]b$")) same(function(t) dplyr::mutate(t, a = str_extract(s, !!pattern)))
    same(function(t) dplyr::mutate(t, a = str_extract(s, fixed("a.b")), c = str_extract(s, "a(b)", group = 1),
                                   e = str_match(s, "(\\w)_(\\w)?")[, 3], h = str_match(s, "a.")[, 1],
                                   j = str_count(s, "a"), k = str_count(s, fixed(".")), l = str_locate(s, "b")[, 1],
                                   m = str_locate(s, "[a-z]+")[, "end"]))
    refuse(a = str_extract(s, "ab", group = 1))
    refuse(a = str_count(s, "a*"))
})

test_that("texts are cut, padded, repeated and split", {
    skip_if_not_installed("stringr")
    library(stringr, warn.conflicts = FALSE)
    on.exit(detach("package:stringr"))
    n <- 4
    same(function(t) dplyr::mutate(t, a = str_sub(s, -2), c = str_sub(s, -3, -2), e = str_sub(s, 2, -2), h = str_sub(s, -i, 5),
                                   j = str_sub(s, 1, i), k = str_sub(s, end = 0), l = str_sub(s, -100, -1)))
    same(function(t) dplyr::mutate(t, a = str_pad(s, 6), c = str_pad(s, 6, "right", "*"), e = str_pad(s, 7, "both"),
                                   h = str_pad(i, 5, pad = "0"), j = str_pad(s, i), k = str_pad(x, 8)))
    same(function(t) dplyr::mutate(t, a = str_trunc(s, n), c = str_trunc(s, 5, "left"), e = str_trunc(s, 5, "center"),
                                   h = str_trunc(s, 3, ellipsis = "~"), j = str_squish(s), k = str_to_title(s)))
    same(function(t) dplyr::mutate(t, a = str_split_i(s, "-", 2), c = str_split_i(s, "\\.", -1), e = word(s, 1), h = word(s, -1),
                                   j = sapply(strsplit(s, "-"), `[`, 1), k = sapply(strsplit(s, ".", fixed = TRUE), `[`, 2),
                                   l = sapply(strsplit(s, "b"), `[`, 1)))
    same(function(t) dplyr::mutate(t, a = strrep(s, 2), c = strrep("ab", i %% 3L), e = str_dup(s, 3), h = chartr("ab_", "xy-", s)))
    # str_glue() gives a class of its own.
    glued <- dplyr::collect(dplyr::mutate(t, a = str_glue("{s}: {i + 1L} {x}!")))
    expect_identical(glued$a, as.character(str_glue("{input$s}: {input$i + 1L} {input$x}!")))
    refuse(a = str_pad(s, 5, pad = "\u65e5"))
    refuse(a = str_split_i(s, "[-.]", 1))
    refuse(a = word(s, 1, 2))
    refuse(a = chartr("a-c", "x-z", s))
    refuse(a = sapply(s, nchar))
    refuse(a = str_glue("{{s}}"))
})

letters_of <- c("stra\u00dfe", "\u00c9COLE \u00e0", "\u039f\u0394\u039f\u03a3 \u03a3\u0391\u03a3.", "\u0416\u0436", "\ufb01n",
                "\u1f80", "mixed Case 1", "", NA, "\u65e5\u672c")
cases <- tibble::tibble(s = letters_of, f = factor(letters_of))

test_that("toupper and tolower follow R, and stringr's follow stringr", {
    native <- ibex_tbl(cases, fallback = "error")
    expect_equal(dplyr::collect(dplyr::mutate(native, a = toupper(s), b = tolower(s), c = toupper(f))),
                 dplyr::mutate(cases, a = toupper(s), b = tolower(s), c = toupper(f)))
    skip_if_not_installed("stringr")
    expect_equal(dplyr::collect(dplyr::mutate(native, a = stringr::str_to_upper(s), b = stringr::str_to_lower(s))),
                 dplyr::mutate(cases, a = stringr::str_to_upper(s), b = stringr::str_to_lower(s)))
    expect_equal(dplyr::collect(dplyr::filter(native, tolower(s) == "mixed case 1"))$s, "mixed Case 1")
})

test_that("sprintf formats integers and texts", {
    width <- 3L
    same(function(t) dplyr::mutate(t, a = sprintf("%d", i), c = sprintf("%05d", i - 10L), e = sprintf("%5d|%-5d|", num, num),
                                   h = sprintf("%05d", num), j = sprintf("%s-%02d %s", s, i, b), k = sprintf("100%%"),
                                   l = sprintf("%s: %d%% of %i", g, i, width), m = sprintf("%s", d),
                                   n = sprintf("%.2f %s", 1.5, g)))
    same(function(t) dplyr::mutate(t, a = sprintf("%.2f", x), c = sprintf("%8.1f|%-8.3f|%08.2f", x, -x, -x), e = sprintf("%f", num),
                                   h = sprintf("%5s|%-7s|", s, x), j = formatC(i, width = 5, flag = "0"), k = formatC(num, width = 8),
                                   l = formatC(x, format = "f", digits = 1), m = formatC(i, width = 4, flag = "-")))
    odd <- tibble::tibble(x = c(1.005, 2.675, NA, NaN, Inf, -Inf, -0.001))
    formats <- function(t) dplyr::mutate(t, a = sprintf("%.2f", x), b = sprintf("%08.2f", x), c = sprintf("%-8.0f|", x))
    expect_equal(dplyr::collect(formats(ibex_tbl(odd, fallback = "error"))), formats(odd))
    refuse(a = sprintf("%e", x))
    refuse(a = formatC(x))
    refuse(a = formatC(s, width = 5))
    refuse(a = sprintf("%+d", i))
    refuse(a = sprintf("%d", x))
    refuse(a = sprintf("%d %d", i))
    refuse(a = sprintf(s, i))
})
