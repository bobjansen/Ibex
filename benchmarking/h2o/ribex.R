# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Run from the repository root with Ribex installed against build-release.
# Rscript --vanilla benchmarking/h2o/ribex.R groupby 1e7 output.tsv
args <- commandArgs(trailingOnly = TRUE)
fixture_number <- "^[1-9][0-9]*(e[0-9]+)?$"
if (!length(args) %in% 3:4 || !args[[1L]] %in% c("groupby", "join") ||
    !grepl(fixture_number, args[[2L]]) ||
    (length(args) == 4L && (args[[1L]] != "groupby" || !grepl(fixture_number, args[[4L]])))) {
    stop("Usage: ribex.R groupby|join ROWS OUTPUT.tsv [K]")
}
kind <- args[[1L]]
scale <- args[[2L]]
n_rows <- as.numeric(scale)
result_file <- args[[3L]]
if (file.exists(result_file)) stop("Output already exists: ", result_file)
dir.create(dirname(result_file), recursive = TRUE, showWarnings = FALSE)
cores <- as.integer(Sys.getenv("IBEX_CORES", "1"))
stopifnot(is.finite(n_rows), !is.na(cores), cores > 0L)
Sys.setenv(IBEX_CORES = cores)
suppressPackageStartupMessages({library(ibex); library(data.table); library(dplyr)})
data.table::setDTthreads(cores)
stopifnot(data.table::getDTthreads() == cores)

datadir <- normalizePath(Sys.getenv("H2O_DATA_DIR", "benchmarking/data/h2o"), mustWork = TRUE)
if (kind == "groupby") {
    k <- if (length(args) == 4L) args[[4L]] else "1e2"
    inputs <- c(x = sprintf("G1_%s_%s_0_0", scale, k))
} else {
    fixtures <- c(x = "J1_%s_NA_0_0", small = "J1_%s_1e1_0_0",
                  medium = "J1_%s_1e4_0_0", big = "J1_%s_%s_0_0")
    inputs <- setNames(gsub("%s", scale, fixtures, fixed = TRUE), names(fixtures))
}
message("Fixtures: ", paste(inputs, collapse = ", "))
input_paths <- setNames(file.path(datadir, paste0(inputs, ".csv")), names(inputs))
sess <- create_session()
invisible(session_eval(sess, 'import "csv";'))
cats <- if (kind == "groupby") list(x = c("id1", "id2", "id3")) else
    list(x = c("id4", "id5", "id6"), small = "id4", medium = c("id4", "id5"), big = c("id4", "id5", "id6"))
for (nm in names(inputs)) {
    schema <- paste0(cats[[nm]], ":cat", collapse = ",")
    ascription <- if (kind == "groupby")
        " as { id1: String, id2: String, id3: String, id4: Int64, id5: Int64, id6: Int64, v1: Int64, v2: Int64, v3: Float64 }" else ""
    invisible(session_eval(sess, sprintf('let %s = collect(csv::read("%s", nulls = ["<empty>"], schema = "%s")%s);',
                                          nm, input_paths[[nm]], schema, ascription)))
}
tables <- lapply(input_paths, fread)
r_sess <- create_session()
ribex_inputs <- lapply(tables, function(x) ibex_tbl(x, session = r_sess, fallback = "error",
                                                  categorical_strings = kind == "groupby"))
dt <- tables$x
rx <- ribex_inputs$x
dt_group <- list(
  q1 = function() dt[, .(v1=sum(v1)), by=id1],
  q2 = function() dt[, .(v1=sum(v1)), by=.(id1,id2)],
  q3 = function() dt[, .(v1=sum(v1), v3=mean(v3)), by=id3],
  q4 = function() dt[, .(v1=mean(v1), v2=mean(v2), v3=mean(v3)), by=id4],
  q5 = function() dt[, .(v1=sum(v1), v2=sum(v2), v3=sum(v3)), by=id6],
  q6 = function() dt[, .(median_v3=median(v3), sd_v3=sd(v3)), by=.(id4,id5)],
  q7 = function() dt[, .(range_v1_v2=max(v1)-min(v2)), by=id3],
  q8 = function() dt[order(-v3), .(largest2_v3=head(v3, 2L)), by=id6],
  q9 = function() dt[, .(r2=suppressWarnings(cor(v1,v2)^2)), by=.(id2,id4)],
  q10 = function() dt[, .(v3=sum(v3), count=.N), by=.(id1,id2,id3,id4,id5,id6)]
)
rx_group <- list(
  q1 = function() summarise(rx, v1=sum(v1), .by=id1),
  q2 = function() summarise(rx, v1=sum(v1), .by=c(id1,id2)),
  q3 = function() summarise(rx, v1=sum(v1), v3=mean(v3), .by=id3),
  q4 = function() summarise(rx, v1=mean(v1), v2=mean(v2), v3=mean(v3), .by=id4),
  q5 = function() summarise(rx, v1=sum(v1), v2=sum(v2), v3=sum(v3), .by=id6),
  q6 = function() summarise(rx, median_v3=median(v3), sd_v3=sd(v3), .by=c(id4,id5)),
  q7 = function() summarise(rx, range_v1_v2=max(v1)-min(v2), .by=id3),
  q8 = function() group_by(rx, id6) |>
      slice_max(v3, n=2L, with_ties=FALSE, na_rm=TRUE) |>
      ungroup() |> select(id6, largest2_v3=v3),
  q9 = function() summarise(rx, r2=cor(v1,v2)^2, .by=c(id2,id4)),
  q10 = function() summarise(rx, v3=sum(v3), count=n(), .by=c(id1,id2,id3,id4,id5,id6))
)
join_by_question <- list(q1=c("small","id1"), q2=c("medium","id2"), q3=c("medium","id2"),
                         q4=c("medium","id5"), q5=c("big","id3"))
coerce_answer <- function(ans, q) {
  setDT(ans)
  if (kind == "groupby" && q == "q9") ans[is.nan(r2), r2 := NA_real_]
  for (nm in names(ans)) if (is.factor(ans[[nm]])) set(ans, j=nm, value=as.character(ans[[nm]]))
  if (kind == "groupby" && q != "q8") {
    keys <- grep("^id", names(ans), value=TRUE)
  } else if (kind == "groupby") {
    keys <- c("id6", "largest2_v3")
  } else {
    keys <- "id3"
  }
  setorderv(ans, keys)
  ans
}
codes <- if (kind == "groupby") c(
    "x[select { v1 = sum(v1) }, by id1]",
    "x[select { v1 = sum(v1) }, by { id1, id2 }]",
    "x[select { v1 = sum(v1), v3 = mean(v3) }, by id3]",
    "x[select { v1 = mean(v1), v2 = mean(v2), v3 = mean(v3) }, by id4]",
    "x[select { v1 = sum(v1), v2 = sum(v2), v3 = sum(v3) }, by id6]",
    "x[select { median_v3 = median(v3), sd_v3 = std(v3, default = null) }, by { id4, id5 }]",
    "x[select { range_v1_v2 = max(v1) - min(v2) }, by id3]",
    "x[order { v3 desc }, head 2, by id6][select { id6, largest2_v3 = v3 }]",
    "x[select { r2 = corr(v1, v2, default = null) }, by { id2, id4 }][update { r2 = r2 * r2 }]",
    "x[select { v3 = sum(v3), count = count() }, by { id1, id2, id3, id4, id5, id6 }]"
) else c(
    "x join small on id1 suffix { \"\", \"_small\" }",
    "x join medium on id2 suffix { \"\", \"_medium\" }",
    "x left join medium on id2 suffix { \"\", \"_medium\" }",
    "x join medium on id5 suffix { \"\", \"_medium\" }",
    "x join big on id3 suffix { \"\", \"_big\" }"
)
queries <- data.frame(query = paste0("q", seq_along(codes)), code = codes)
stopifnot(nrow(dt) == n_rows)
if (kind == "join") {
    # Unique probe identifiers give one key for canonical output comparison.
    stopifnot(uniqueN(tables$x$id3) == n_rows)
    for (spec in join_by_question) {
        stopifnot(uniqueN(tables[[spec[[1L]]]][[spec[[2L]]]]) == nrow(tables[[spec[[1L]]]]))
    }
}
cat("input_rows\tcores\ttask\tquery\tengine\tmin_ms\tmedian_ms\trows\tstatus\tsamples_ms\n",
    file = result_file)
for (i in seq_len(nrow(queries))) {
  q <- queries$query[[i]]
  message(kind, " ", q)
  code <- queries$code[[i]]
  nb <- function() session_eval(sess, paste0("let ans = collect(", code, ");"))
  if (kind == "groupby") {
    base <- dt_group[[q]]
    lazy <- rx_group[[q]]
  } else {
    spec <- join_by_question[[q]]
    suffix <- c("", paste0("_", spec[[1L]]))
    base <- function() merge(dt, tables[[spec[[1L]]]], by=spec[[2L]], sort=FALSE,
                             suffixes=suffix, all.x=q=="q3", allow.cartesian=TRUE)
    lazy <- function() {
      join <- if (q=="q3") left_join else inner_join
      rhs <- ribex_inputs[[spec[[1L]]]]
      collisions <- setdiff(intersect(names(rhs), names(rx)), spec[[2L]])
      columns <- setNames(rlang::syms(collisions), paste0(collisions, suffix[[2L]]))
      rhs <- dplyr::rename(rhs, !!!columns)
      join(rx, rhs, by=spec[[2L]], na_matches="never", relationship="many-to-many")
    }
  }
  funcs <- list(data.table=base, Ibex=nb, Ribex=function() collect(lazy()))
  reference <- NULL
  for (engine in names(funcs)) {
    message("  ", engine)
    fn <- funcs[[engine]]
    result <- tryCatch({
      samples <- numeric(6L)
      for (iteration in seq_along(samples)) {
        if (engine == "Ibex") invisible(session_eval(sess, "let ans = x[head 0];"))
        ans <- NULL
        invisible(gc())
        start <- proc.time()[["elapsed"]]
        ans <- fn()
        samples[[iteration]] <- (proc.time()[["elapsed"]] - start) * 1000
      }
      if (engine == "Ibex") ans <- session_eval(sess, "ans;")
      ans <- coerce_answer(ans, q)
      if (engine == "data.table") {
        reference <- ans
      } else {
        stopifnot(setequal(names(ans), names(reference)), nrow(ans) == nrow(reference))
        for (nm in names(reference)) {
          actual <- ans[[nm]]
          expected <- reference[[nm]]
          if (is.numeric(actual) && is.numeric(expected)) {
            stopifnot(isTRUE(all.equal(expected, actual, tolerance=1e-8)))
          } else {
            stopifnot(identical(expected, actual))
          }
        }
      }
      timed <- samples[-1L]
      c(min(timed), median(timed), nrow(ans), "ok", paste(timed, collapse = ","))
    }, error=function(e) {
      message("    ", conditionMessage(e))
      c(NA_real_, NA_real_, NA_integer_, gsub("[\t\n]+", " ", conditionMessage(e)), "")
    })
    cat(paste(c(n_rows, cores, kind, q, engine, result), collapse = "\t"), "\n", sep="", append=TRUE, file=result_file)
    ans <- NULL
  }
  invisible(session_eval(sess, "let ans = x[head 0];"))
}
written <- fread(result_file)
if (!all(written$status == "ok") || nrow(written) != length(codes) * 3L) {
    stop("Some benchmark cases failed. See ", result_file)
}
