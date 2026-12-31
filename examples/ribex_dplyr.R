# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Run supported dplyr pipelines with Ibex's native execution backend.
library(dplyr)
library(ibex)

trades <- tibble(
    symbol = c("AAPL", "MSFT", "AAPL", "GOOG", "MSFT"),
    price = c(101.5, 299.0, 102.0, 175.5, 301.0),
    size = c(10L, 5L, 20L, 8L, 4L)
)

# Length-one R values are captured as typed Ibex scalar bindings. They are not
# pasted into the generated source.
minimum_price <- 175

# ibex_tbl() binds the input table once. The dplyr verbs below only extend an
# immutable lazy plan; execution starts when collect() is called.
query <- ibex_tbl(trades, fallback = "error") |>
    filter(price >= minimum_price) |>
    mutate(notional = price * size) |>
    group_by(symbol) |>
    summarise(
        trade_count = n(),
        total_notional = sum(notional),
        average_price = mean(price),
        .groups = "drop"
    ) |>
    arrange(desc(total_notional))

# Inspect the translated Ibex without exposing the captured scalar value.
show_query(query)

# Execute the plan in Ibex and return the result as a tibble.
result <- collect(query)
print(result)

# Use complete groups for reductions and shifts, then keep the last surviving rows.
recent_active <- ibex_tbl(trades, fallback = "error") |>
    mutate(
        centered_price = price - mean(price),
        previous_price = lag(price, default = 0),
        .by = symbol
    ) |>
    filter(size >= mean(size), .by = symbol) |>
    slice_tail(n = 2L)
print(collect(recent_active))

# Each input can capture its own scalar before an equality filtering join.
minimum_size <- 8L
active <- ibex_tbl(trades, fallback = "error") |> filter(size >= minimum_size)
eligible <- ibex_tbl(trades, fallback = "error") |> filter(price >= minimum_price)
print(collect(semi_join(active, eligible, by = join_by(symbol))))

# A unique right lookup stays native with the default relationship.
sectors <- tibble(ticker = c("AAPL", "GOOG", "MSFT"), sector = rep("Technology", 3))
print(collect(left_join(
    ibex_tbl(trades, fallback = "error"), sectors, by = join_by(symbol == ticker)
)))

# Preserve encounter order while keeping every matching pair.
if (utils::packageVersion("dplyr") >= "1.1.4") {
    labels <- tibble(ticker = c("MSFT", "AAPL", "MSFT"), venue = c("X", "Y", "Z"))
    all_matches <- left_join(
        ibex_tbl(trades, fallback = "error"), labels,
        by = join_by(symbol == ticker), relationship = "many-to-many"
    )
    print(collect(all_matches))
}

# Choose the last right-hand row for each matching ticker.
preferred_venue <- tibble(ticker = c("AAPL", "MSFT", "MSFT"), venue = c("Y", "X", "Z"))
print(collect(left_join(
    ibex_tbl(trades, fallback = "error"), preferred_venue,
    by = join_by(symbol == ticker), multiple = "last"
)))

# Match every band containing the price.
bands <- tibble(low = c(0, 100, 200), high = c(100, 200, 400), band = c("low", "mid", "high"))
print(collect(left_join(
    ibex_tbl(trades, fallback = "error"), bands,
    by = join_by(price >= low, price < high)
)))

# Keep all quotes tied at the latest eligible time.
events <- tibble(event = as.Date(c("2026-01-03", "2026-01-01")))
quotes <- tibble(quote = as.Date(c("2026-01-02", "2026-01-02")), venue = c("X", "Y"))
print(collect(left_join(
    ibex_tbl(events, fallback = "error"), quotes,
    by = join_by(closest(event >= quote)), multiple = "all"
)))

# A function of your own runs in Ibex if its body does.
prices <- tibble(
    symbol = rep(c("A", "B"), each = 50),
    day = rep(1:50, 2),
    price = 100 + cumsum(sin(1:100))
)
zscore <- function(x) (x - mean(x)) / sd(x)
scored <- ibex_tbl(prices, fallback = "error") |>
    mutate(z = zscore(price), .by = symbol)
print(collect(scored))

# The last 20 rows of each symbol, in the order of the table.
averages <- ibex_tbl(prices, fallback = "error") |>
    group_by(symbol) |>
    window("20 rows") |>
    mutate(average = mean(price), high = max(price)) |>
    ungroup()
print(collect(averages))

# Ibex cannot fit this model. With fallback = "r", R does, and the table stays in Ibex.
slope <- function(y, x) coef(lm(y ~ x))[[2]]
trends <- ibex_tbl(prices, fallback = "r") |>
    summarise(trend = slope(price, day), .by = symbol) |>
    arrange(desc(trend))
print(collect(trends))
