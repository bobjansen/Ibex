# Ribex quant workflows

H2O measures one operation at a time. These nine workflows chain several, the
way a market-data script does, and run the same pipeline in Ribex (dplyr verbs)
and data.table:

| Workflow | Steps |
|---|---|
| `daily_vol` | returns with `lag()` per symbol, volatility per symbol and day |
| `bars_30m` | one-minute bars to 30-minute OHLCV and VWAP |
| `mean_reversion` | 20-minute rolling z-score, position, P&L per symbol |
| `momentum_rank` | 30-minute momentum, rank across symbols, long/short return |
| `market_beta` | average market return, join back, correlation and beta |
| `sector_neutral` | join sectors, subtract the sector mean, residual risk |
| `running_vwap` | cumulative intraday VWAP and the distance to it |
| `asof_slippage` | join trades to the last bar, cost per symbol |
| `ticker_list` | up to 200 separate ticker tables, bound once and summarised per ticker |

Unlike `h2o/ribex.R`, Ribex runs with fallback allowed. The `fallbacks` column
names every expression that made a pipeline continue in local dplyr, because
that is what a user's script pays for. The pipelines are written as a dplyr
user would write them, not around what Ribex translates. When an expression
gains a translation, its workflow should show `none`.

```sh
cmake --build build-release -j 6
# with Ribex installed against build-release
IBEX_CORES=8 OMP_NUM_THREADS=8 taskset -c 0,2,4,6,8,10,12,14 \
  Rscript --vanilla benchmarking/ribex_quant/run.R 1000 25 \
  benchmarking/results/ribex-quant/1000x25-8.tsv
```

The arguments are symbols, days and output file, optionally followed by
workflow names. The data is synthetic: 390 one-minute bars per symbol and day,
without gaps, sorted by symbol and time. 1000 symbols and 25 days make 9.75M
rows. Few days and many symbols (`13241 2`) stress the number of groups.
`QUANT_RUNS` sets the timed runs after one warmup (default 3).

Generating the data and binding it to Ibex are not timed, except in
`ticker_list`, which starts from R tables. Ribex times include returning the result
to R. data.table has its key set on symbol and time. Every Ribex result is
compared with data.table's outside the timing, at a relative tolerance of 1e-6,
and a mismatch or error fails the run.
