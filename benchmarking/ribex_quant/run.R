# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Multi-step market-data workflows in Ribex and data.table, from tables in
# memory and from Parquet files. See README.md.
# Rscript --vanilla benchmarking/ribex_quant/run.R SYMBOLS DAYS OUTPUT.tsv [WORKFLOW...]
args <- commandArgs(trailingOnly = TRUE)
if (length(args) < 3L || !all(grepl("^[1-9][0-9]*$", args[1:2]))) {
    stop("Usage: run.R SYMBOLS DAYS OUTPUT.tsv [WORKFLOW...]")
}
n_symbols <- as.integer(args[[1L]])
n_days <- as.integer(args[[2L]])
result_file <- args[[3L]]
if (file.exists(result_file)) stop("Output already exists: ", result_file)
dir.create(dirname(result_file), recursive = TRUE, showWarnings = FALSE)
cores <- as.integer(Sys.getenv("IBEX_CORES", "1"))
runs <- as.integer(Sys.getenv("QUANT_RUNS", "3"))
sources <- strsplit(Sys.getenv("QUANT_SOURCES", "memory,disk"), ",", fixed = TRUE)[[1L]]
stopifnot(!is.na(cores), cores > 0L, !is.na(runs), runs > 0L, length(sources) > 0L, sources %in% c("memory", "disk"))
Sys.setenv(IBEX_CORES = cores)
suppressPackageStartupMessages({library(ibex); library(data.table); library(dplyr)})
setDTthreads(cores)
stopifnot(getDTthreads() == cores)

# One-minute bars, 390 a day without gaps, sorted by symbol and time.
set.seed(42)
minutes <- 390L
n_bars <- n_symbols * n_days * minutes
symbols <- sprintf("S%05d", seq_len(n_symbols))
sectors <- sprintf("sector%02d", 1:11)
day <- as.Date("2026-01-05") + seq_len(n_days) - 1L
open_time <- as.numeric(as.POSIXct("2026-01-05 14:30:00", tz = "UTC"))
times <- as.vector(outer(60 * (seq_len(minutes) - 1L), open_time + 86400 * (seq_len(n_days) - 1L), `+`))
market <- rnorm(n_days * minutes, 0, 4e-4)
bars <- data.table(
    symbol = rep(symbols, each = n_days * minutes),
    ts = rep(.POSIXct(times, tz = "UTC"), n_symbols),
    date = rep(rep(day, each = minutes), n_symbols),
    minute = rep(seq_len(minutes) - 1L, n_symbols * n_days)
)
bars[, close := 100 * exp(cumsum(rnorm(.N, 0, 8e-4) + runif(1, 0.5, 1.5) * market)), by = symbol]
bars[, open := close * (1 + rnorm(n_bars, 0, 3e-4))]
bars[, high := pmax(open, close) * (1 + abs(rnorm(n_bars, 0, 2e-4)))]
bars[, low := pmin(open, close) * (1 - abs(rnorm(n_bars, 0, 2e-4)))]
bars[, volume := as.integer(rexp(n_bars, 1 / 5000)) + 1L]
ref <- data.table(symbol = symbols, sector = sample(sectors, n_symbols, TRUE))
picked <- sort(sample.int(n_bars, n_bars %/% 5L))
trades <- bars[picked, .(symbol, trade_ts = ts + sample.int(59L, .N, TRUE), price = close * (1 + rnorm(.N, 0, 5e-4)),
                         size = sample.int(500L, .N, TRUE))]
# ticker_list starts from data that is already split, one table per ticker.
split_symbols <- symbols[seq_len(min(200L, n_symbols))]
per_symbol <- split(bars[symbol %in% split_symbols], by = "symbol")
setkey(bars, symbol, ts)
setkey(trades, symbol, trade_ts)
tables <- list(bars = bars, ref = ref, trades = trades)
if ("disk" %in% sources) {
    # Next to the output, because /tmp may be memory. Removed when R exits.
    data_dir <- tempfile("quant-data-", dirname(normalizePath(result_file, mustWork = FALSE)))
    dir.create(data_dir)
    reg.finalizer(globalenv(), function(e) unlink(data_dir, recursive = TRUE), onexit = TRUE)
    files <- vapply(names(tables), function(name) file.path(data_dir, paste0(name, ".parquet")), character(1))
    for (name in names(tables)) arrow::write_parquet(tables[[name]], files[[name]])
    message("Parquet files: ", round(sum(file.size(files)) / 1e6), " MB")
}
invisible(gc())
message(nrow(bars), " bars, ", n_symbols, " symbols, ", n_days, " days, ", cores, " core(s)")

session <- create_session()
bind <- function(x) ibex_tbl(x, session = session, fallback = "warn", categorical_strings = TRUE)
bound <- if ("memory" %in% sources) lapply(tables, bind)

# The tables of a workflow, as arguments. R evaluates an argument on first use,
# so that a workflow reads the files it needs, and reads them on the clock.
# data.table is told which columns those are. Ibex works it out.
arrow::set_cpu_count(cores)
read_dt <- function(name, columns) as.data.table(arrow::read_parquet(files[[name]], col_select = all_of(columns)))
read_rx <- function(name) ibex::ibex_read_parquet(files[[name]], session = session, fallback = "warn")
call_data_table <- list(
    memory = function(f, columns) f(bars, ref, trades),
    disk = function(f, columns) f(read_dt("bars", columns), read_dt("ref", names(ref)), read_dt("trades", names(trades)))
)
call_ribex <- list(
    memory = function(f) collect(f(bound$bars, bound$ref, bound$trades)),
    disk = function(f) collect(f(read_rx("bars"), read_rx("ref"), read_rx("trades")))
)

# These spell out intermediate columns so that data.table can use its optimised
# grouped aggregates, which an expression such as sum(a) / sum(b) turns off.
data_table <- list(
    daily_vol = function(bars, ref, trades) {
        x <- bars[, .(date, ret = log(close / shift(close))), by = symbol]
        x[, sq := ret^2]
        x[!is.na(ret), .(rv = sum(sq), vol = sd(ret), n = .N), by = .(symbol, date)][, rv := sqrt(rv)][]
    },
    bars_30m = function(bars, ref, trades) {
        x <- bars[, .(symbol, date, bucket = minute %/% 30L, open, high, low, close, volume, notional = close * volume)]
        x <- x[, .(open = open[1L], high = max(high), low = min(low), close = close[.N],
                   vwap = sum(notional), volume = sum(volume)), by = .(symbol, date, bucket)]
        x[, vwap := vwap / volume][]
    },
    mean_reversion = function(bars, ref, trades) {
        x <- bars[, {
            m <- frollmean(close, 20L)
            s <- frollmean(close^2, 20L)
            .(minute, ret = shift(close, type = "lead") / close - 1,
              z = (close - m) / sqrt((s - m^2) * 20 / 19))
        }, by = .(symbol, date)]
        x <- x[minute >= 19L & !is.na(ret)]
        x[, pos := fifelse(z > 2, -1, fifelse(z < -2, 1, 0))]
        x[, `:=`(gain = pos * ret, held = abs(pos))]
        x[, .(pnl = sum(gain), vol = sd(gain), active = sum(held)), by = symbol]
    },
    momentum_rank = function(bars, ref, trades) {
        x <- bars[, .(ts, mom = close / shift(close, 30L) - 1, fwd = shift(close, 30L, type = "lead") / close - 1),
                  by = .(symbol, date)]
        x <- x[!is.na(mom) & !is.na(fwd)]
        x[, pct := frank(mom, ties.method = "min") / .N, by = ts]
        x[, side := fifelse(pct > 0.9, 1, fifelse(pct <= 0.1, -1, 0))]
        x[, ls := side * fwd]
        x[side != 0, .(ret = mean(ls), n = .N), by = ts]
    },
    market_beta = function(bars, ref, trades) {
        x <- bars[, .(ts, ret = close / shift(close) - 1), by = .(symbol, date)][!is.na(ret)]
        x <- merge(x, x[, .(mkt = mean(ret)), by = ts], by = "ts", sort = FALSE)
        x[, .(rho = cor(ret, mkt), vol = sd(ret), beta = cor(ret, mkt) * sd(ret) / sd(mkt)), by = symbol]
    },
    sector_neutral = function(bars, ref, trades) {
        x <- bars[, .(ts, ret = close / shift(close) - 1), by = .(symbol, date)][!is.na(ret)]
        x <- merge(x, ref, by = "symbol", sort = FALSE)
        x[, avg := mean(ret), by = .(sector, ts)]
        x[, resid := ret - avg]
        x[, .(vol = sd(resid), worst = min(resid), best = max(resid)), by = .(symbol, sector)]
    },
    running_vwap = function(bars, ref, trades) {
        x <- bars[, .(minute, close, vwap = cumsum(close * volume) / cumsum(as.numeric(volume))), by = .(symbol, date)]
        x[, `:=`(gap = close / vwap - 1, above = as.integer(close > vwap))]
        x[minute >= 30L, .(gap = mean(gap), above = sum(above)), by = .(symbol, date)]
    },
    asof_slippage = function(bars, ref, trades) {
        x <- bars[trades, .(symbol, price, size, mid = x.close), on = .(symbol, ts = trade_ts), roll = TRUE]
        x[, cost := size * abs(price - mid)]
        x[, .(cost = sum(cost), shares = sum(size), n = .N), by = symbol]
    },
    ticker_list = function(bars, ref, trades) {
        x <- rbindlist(per_symbol)
        x[, `:=`(ret = log(close / shift(close)), traded = close * volume), by = symbol]
        x[!is.na(ret), .(total = sum(ret), vol = sd(ret), turnover = sum(traded)), by = symbol]
    }
)

ribex <- list(
    daily_vol = function(bars, ref, trades) {
        bars |>
            mutate(ret = log(close / lag(close)), .by = symbol) |>
            filter(!is.na(ret)) |>
            summarise(rv = sqrt(sum(ret^2)), vol = sd(ret), n = n(), .by = c(symbol, date))
    },
    bars_30m = function(bars, ref, trades) {
        bars |>
            mutate(bucket = minute %/% 30L, notional = close * volume) |>
            summarise(open = first(open), high = max(high), low = min(low), close = last(close),
                      vwap = sum(notional) / sum(volume), volume = sum(volume), .by = c(symbol, date, bucket))
    },
    mean_reversion = function(bars, ref, trades) {
        bars |>
            mutate(ret = lead(close) / close - 1, .by = c(symbol, date)) |>
            as_timeframe(ts) |>
            window("20m") |>
            mutate(m = rolling_mean(close), s = rolling_std(close), .by = symbol) |>
            filter(minute >= 19L, !is.na(ret)) |>
            mutate(z = (close - m) / s) |>
            mutate(pos = if_else(z > 2, -1, if_else(z < -2, 1, 0))) |>
            mutate(gain = pos * ret, held = abs(pos)) |>
            summarise(pnl = sum(gain), vol = sd(gain), active = sum(held), .by = symbol)
    },
    momentum_rank = function(bars, ref, trades) {
        bars |>
            mutate(mom = close / lag(close, 30L) - 1, fwd = lead(close, 30L) / close - 1, .by = c(symbol, date)) |>
            filter(!is.na(mom), !is.na(fwd)) |>
            mutate(pct = min_rank(mom) / n(), .by = ts) |>
            mutate(side = if_else(pct > 0.9, 1, if_else(pct <= 0.1, -1, 0))) |>
            filter(side != 0) |>
            mutate(ls = side * fwd) |>
            summarise(ret = mean(ls), n = n(), .by = ts)
    },
    market_beta = function(bars, ref, trades) {
        x <- bars |>
            mutate(ret = close / lag(close) - 1, .by = c(symbol, date)) |>
            filter(!is.na(ret)) |>
            select(symbol, ts, ret)
        market <- summarise(x, mkt = mean(ret), .by = ts)
        inner_join(x, market, by = "ts") |>
            summarise(rho = cor(ret, mkt), vol = sd(ret), mkt_vol = sd(mkt), .by = symbol) |>
            mutate(beta = rho * vol / mkt_vol) |>
            select(symbol, rho, vol, beta)
    },
    sector_neutral = function(bars, ref, trades) {
        bars |>
            mutate(ret = close / lag(close) - 1, .by = c(symbol, date)) |>
            filter(!is.na(ret)) |>
            inner_join(ref, by = "symbol") |>
            mutate(resid = ret - mean(ret), .by = c(sector, ts)) |>
            summarise(vol = sd(resid), worst = min(resid), best = max(resid), .by = c(symbol, sector))
    },
    running_vwap = function(bars, ref, trades) {
        bars |>
            mutate(vwap = cumsum(close * volume) / cumsum(volume), .by = c(symbol, date)) |>
            filter(minute >= 30L) |>
            mutate(gap = close / vwap - 1, above = if_else(close > vwap, 1L, 0L)) |>
            summarise(gap = mean(gap), above = sum(above), .by = c(symbol, date))
    },
    asof_slippage = function(bars, ref, trades) {
        quotes <- select(bars, symbol, ts, mid = close)
        trades |>
            left_join(quotes, by = join_by(symbol, closest(trade_ts >= ts))) |>
            mutate(cost = size * abs(price - mid)) |>
            summarise(cost = sum(cost, na.rm = TRUE), shares = sum(size), n = n(), .by = symbol)
    },
    ticker_list = function(bars, ref, trades) {
        # Bind the tickers once and group, rather than run a query for each.
        bind(rbindlist(per_symbol)) |>
            mutate(ret = log(close / lag(close)), traded = close * volume, .by = symbol) |>
            filter(!is.na(ret)) |>
            summarise(total = sum(ret), vol = sd(ret), turnover = sum(traded), .by = symbol)
    }
)

keys <- list(daily_vol = c("symbol", "date"), bars_30m = c("symbol", "date", "bucket"), mean_reversion = "symbol",
             momentum_rank = "ts", market_beta = "symbol", sector_neutral = "symbol",
             running_vwap = c("symbol", "date"), asof_slippage = "symbol", ticker_list = "symbol")
# The columns of `bars` each workflow uses.
columns <- list(daily_vol = c("symbol", "date", "close"),
                bars_30m = c("symbol", "date", "minute", "open", "high", "low", "close", "volume"),
                mean_reversion = c("symbol", "date", "minute", "close"),
                momentum_rank = c("symbol", "date", "ts", "close"), market_beta = c("symbol", "date", "ts", "close"),
                sector_neutral = c("symbol", "date", "ts", "close"),
                running_vwap = c("symbol", "date", "minute", "close", "volume"),
                asof_slippage = c("symbol", "ts", "close"))
stopifnot(identical(names(data_table), names(ribex)), setequal(names(keys), names(ribex)))
chosen <- if (length(args) > 3L) match.arg(args[-(1:3)], names(ribex), several.ok = TRUE) else names(ribex)

canonical <- function(x, key) {
    x <- as.data.table(ungroup(as_tibble(x)))
    for (nm in names(x)) if (is.factor(x[[nm]])) set(x, j = nm, value = as.character(x[[nm]]))
    setorderv(x, key)
    x
}
check <- function(actual, expected) {
    stopifnot(setequal(names(actual), names(expected)), nrow(actual) == nrow(expected))
    for (nm in names(expected)) {
        same <- if (is.numeric(expected[[nm]])) all.equal(as.numeric(expected[[nm]]), as.numeric(actual[[nm]]), tolerance = 1e-6)
            else all.equal(expected[[nm]], actual[[nm]], check.attributes = FALSE)
        if (!isTRUE(same)) stop("column ", nm, ": ", same[[1L]])
    }
}

cat("rows\tsymbols\tdays\tcores\tsource\tworkflow\tengine\tmin_ms\tmedian_ms\tfallbacks\tstatus\tsamples_ms\n", file = result_file)
failed <- FALSE
runs_of <- expand.grid(source = sources, name = chosen, stringsAsFactors = FALSE)
# ticker_list is about tables that are in R already.
runs_of <- runs_of[!(runs_of$source == "disk" & runs_of$name == "ticker_list"), ]
for (run in seq_len(nrow(runs_of))) {
    name <- runs_of$name[[run]]
    source <- runs_of$source[[run]]
    reference <- NULL
    engines <- list(data.table = function() call_data_table[[source]](data_table[[name]], columns[[name]]),
                    Ribex = function() call_ribex[[source]](ribex[[name]]))
    for (engine in names(engines)) {
        fallbacks <- character()
        ans <- NULL
        result <- tryCatch({
            samples <- numeric(runs + 1L)
            for (i in seq_along(samples)) {
                ans <- NULL
                fallbacks <- character()
                invisible(gc())
                start <- proc.time()[["elapsed"]]
                ans <- withCallingHandlers(engines[[engine]](), ibex_fallback_warning = function(w) {
                    fallbacks <<- c(fallbacks, sub(".*translate (.*); collected.*", "\\1", conditionMessage(w)))
                    invokeRestart("muffleWarning")
                })
                samples[[i]] <- round((proc.time()[["elapsed"]] - start) * 1000)
            }
            ans <- canonical(ans, keys[[name]])
            if (is.null(reference)) reference <- ans else check(ans, reference)
            timed <- samples[-1L]
            c(min(timed), median(timed), "ok", paste(timed, collapse = ","))
        }, error = function(e) {
            failed <<- TRUE
            c(NA, NA, gsub("[\t\n]+", " ", conditionMessage(e)), "")
        })
        # The loop repeats the same fallback for every ticker.
        seen <- if (length(fallbacks)) paste(unique(fallbacks), collapse = " | ") else "none"
        seen <- gsub("[\t\n]+", " ", seen)
        cat(paste(c(nrow(bars), n_symbols, n_days, cores, source, name, engine, result[1:2], seen, result[3:4]), collapse = "\t"),
            "\n", sep = "", append = TRUE, file = result_file)
        message(sprintf("%-6s %-15s %-10s %8s ms  fallbacks: %s  %s", source, name, engine, result[[2L]], seen, result[[3L]]))
    }
}
if (failed) stop("Some workflows failed. See ", result_file)
