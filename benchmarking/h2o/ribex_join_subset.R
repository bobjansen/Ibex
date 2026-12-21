# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Derive the smaller Ribex join fixture from the upstream 10M fixture.
# Keep the small and medium lookups fixed. For the large lookup, retain all
# matches to the selected probe rows and fill from nonmatching build rows.
args <- commandArgs(trailingOnly = TRUE)
if (length(args) != 2L) stop("Usage: ribex_join_subset.R INPUT_DIRECTORY OUTPUT_DIRECTORY")
source <- normalizePath(args[[1L]], mustWork = TRUE)
output <- args[[2L]]
dir.create(output, recursive = TRUE, showWarnings = FALSE)
paths <- file.path(output, paste0("J1_1e6_", c("NA", "1e1", "1e4", "1e6"), "_0_0.csv"))
if (any(file.exists(paths))) stop("Output fixture already exists")

suppressPackageStartupMessages(library(data.table))
data.table::setDTthreads(1L)
size <- 1000000L
left <- fread(file.path(source, "J1_1e7_NA_0_0.csv"), nrows = size)
big <- fread(file.path(source, "J1_1e7_1e7_0_0.csv"))
stopifnot(nrow(left) == size)
matches <- big$id3 %in% left$id3
extra <- head(which(!matches), size - sum(matches))
keep <- sort(c(which(matches), extra))
stopifnot(length(keep) == size)
fwrite(left, paths[[1L]])
fwrite(big[keep], paths[[4L]])
lookups <- file.path(source, paste0("J1_1e7_", c("1e1", "1e4"), "_0_0.csv"))
stopifnot(all(file.copy(lookups, paths[2:3])))
