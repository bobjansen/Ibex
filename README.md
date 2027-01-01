# Ibex

A statically typed DSL for columnar DataFrame and time-series manipulation,
with a fast parallel interpreter and transpilation to C++23.

See the [website](https://ibexlang.org/docs.html) for more information.

Ibex is licensed under the Apache License, Version 2.0 (`Apache-2.0`). See
[LICENSE](LICENSE) and [LICENSING.md](LICENSING.md), including the separate MIT
attribution for Poorman-derived Ibex test material. Small pull requests are
welcome under the contribution terms in [CONTRIBUTING.md](CONTRIBUTING.md).

## Install

Linux (x86_64, glibc 2.39+, e.g. Ubuntu 24.04) and macOS (Apple silicon):

```bash
curl -fsSL https://github.com/bobjansen/Ibex/releases/latest/download/install.sh | sh
```

Windows (PowerShell):

```powershell
powershell -ExecutionPolicy Bypass -c "irm https://github.com/bobjansen/Ibex/releases/latest/download/install.ps1 | iex"
```

The installer downloads the release archive for your platform, verifies its
checksum, unpacks it into `~/.ibex` (`%LOCALAPPDATA%\Programs\Ibex` on Windows)
and puts `ibex` on your `PATH`. `IBEX_VERSION=v0.7.5` pins a release and
`IBEX_HOME` picks the directory. On Linux, `ibex` needs the system readline
and curl libraries (`sudo apt install libreadline8t64 libcurl4t64`); the
installer names them if they are missing.

Without the installer: download `ibex-<version>-<platform>.tar.gz` (`.zip` on
Windows) from the [releases page](https://github.com/bobjansen/Ibex/releases),
unpack it anywhere and run `bin/ibex`. The archive is self-contained: `ibex`
finds its plugins (`lib/ibex/`, or beside `ibex.exe` on Windows) and the
browser UI (`bin/ui/`) relative to itself, so no environment variable is needed.

The [R package](#r-and-dplyr) and the [Polars engine](#polars-engine-experimental)
install separately.

## Start the browser UI

```bash
ibex ui --data-dir .
```

To try queries without supplying data, load synthetic `trades`, `reference`
(per-symbol master data), `prices`, and `samples` tables — either with the
**Load sample data** button in the UI, or by adding `--demo` to the command
above to seed them into every session automatically. Both use the bundled
`data_gen` plugin.

Open the printed `http://127.0.0.1:8765` address in a browser. The UI assets
are bundled at `bin/ui`; Node.js is only needed when building Ibex from source.
The `--data-dir` directory is the sandbox the UI can read and write. Press
Ctrl+C in the terminal to stop the server.

Each result can be viewed as a table or a quick chart (line / area / bar /
scatter, axes auto-picked), exported to CSV, or inspected per column (click a
header for min / max / mean / distinct over the loaded rows).

Notable language features:
  - compact bracket syntax for filtering, selecting, updating, grouping, ordering, joining, and reshaping tables
  - excellent columnar execution, with parallelism for eligible large operations
  - static types and runtime-checked DataFrame<{...}> schemas at data boundaries
  - TimeFrames for rolling, aligned, and resampled time-series analysis
  - typed functions, native extensions, and C++23 transpilation for integration and deployment
  - null-aware expressions, joins, and reshape operations
  - an [R package](#r-and-dplyr) for dplyr and an [engine for Polars](#polars-engine-experimental)

```
import "csv";

// Declare the columns this example relies on; the CSV may contain others.
let prices = as_timeframe(
    csv::read("prices.csv") as DataFrame<{
        ts: Timestamp,
        symbol: String,
        price: Float64,
        volume: Int64
    }>,
    "ts"
);

// Filter ticks, then resample them into one-minute OHLC bars per symbol.
let ohlc = prices[
    filter price > 1.0,
    resample 1m,
    select { open = first(price), high = max(price), low = min(price), close = last(price) },
    by symbol,
];

// Add derived columns (all existing columns are preserved)
let annotated = prices[update { price_k = price / 1000.0 }];

// Join two tables
let enriched = prices join ohlc on symbol;
```

## Language at a glance

### Inline table construction

Use `Table { ... }` when a small lookup table, test fixture, or derived table is
clearer inline than in a separate file. Each field defines one output column.
The value can be either an array literal or a table expression to extract a
column from:

```
// Small in-memory data, useful for examples and joins
let prices = Table {
    ts     = [ts "2026-01-02T09:30:00Z", ts "2026-01-02T09:31:00Z", ts "2026-01-02T09:32:00Z"],
    symbol = ["AAPL", "GOOG", "MSFT"],
    price  = [150.0, 140.0, 300.0],
    volume = [1000, 2000, 1500]
};

// Build a new table from columns produced by existing pipelines
let quote_view = Table {
    ts       = prices[select { ts }],
    symbol   = prices[select { symbol }],       // single-column result
    price    = prices[select { price }],
    volume   = prices[select { volume }],
    notional = prices[select { notional = price * volume }]
};

// A multi-column expression is matched by the field name
let copied = Table {
    ts     = prices,
    symbol = prices,
    price  = prices,
    volume = prices
};

// Mix literals and expression-backed columns freely
let enriched = Table {
    ts     = prices[select { ts }],
    symbol = prices[select { symbol }],
    tier   = ["mega", "search", "software"],
    price  = prices[select { price }],
    volume = prices[select { volume }]
};

// Inline tables are ordinary DataFrames
let tf = as_timeframe(
    Table { ts = [1000, 2000, 3000], price = [10, 20, 30] },
    "ts"
);
```

### Aggregation

```
// Mean price per symbol
prices[select { mean_price = mean(price, default = null) }, by symbol];
```

A group whose `price` values are all null has no mean, so the call says what
to give there: a value (`default = 0.0`), `null`, or `panic` to fail.
A call that states nothing, and that the compiler cannot prove has an answer,
is an error. `count` and `sum` always have an
answer (0 for no values) and need no default.

### Update (add / replace columns)

```
// Add derived columns — all existing columns are preserved
prices[update { price_doubled = price * 2.0 }];
```

### Row-wise map

Use `map` for ordered per-row scalar work, including effectful extern calls.
It returns exactly the named fields and runs rows in input order, fields
left-to-right:

```ibex
import "csv";
import "fs";
import "parquet";

fs::list("incoming", "*.csv")[map {
    source = path,
    rows = parquet::write(csv::read(path), `archive/${stem}.parquet`)
}];
```

### Distinct

```
// Unique symbols
prices[distinct symbol];

// Unique (symbol, price) pairs
prices[distinct { symbol, price }];
```

### Order

```
// Order by a single key (ascending by default)
prices[order symbol];

// Order by multiple keys with explicit directions
prices[order { symbol asc, price desc }];

// Order by all columns (schema order)
prices[order];
```

### Head / Tail

```
// First 10 rows in the current order
prices[head 10];

// First n rows using a scalar binding
let n = 10;
prices[head n];

// Top 3 rows per species after sorting
prices[order { price desc }, head 3, by symbol];

// Last 10 rows in the current order
prices[tail 10];

// Bottom 3 rows per species after sorting
prices[order { price desc }, tail 3, by symbol];
```

### Rank

```
// Dense descending rank within each symbol
scores[
    update { dense_rank = rank(score, method = dense, ascending = false) },
    by symbol
];

// Multi-key ranking with an explicit tie-break
scores[
    update { order_rank = rank(order { score desc, ts asc }, method = first) },
    by symbol
];
```

### Filter With Lag / Lead

```
// Numbers that appear at least three times consecutively
let n = 1;
logs[order id][
    filter num == lag(num, n) && num == lag(num, n + 1)
][
    distinct { ConsecutiveNums = num }
];
```

### Scalar extraction

```
let total = scalar(prices[select { total = sum(price) }], total);

// One-argument scalar() returns null for an empty one-column table.
import "args";
let args = args::parse("limit (n) : int?");
let optional = scalar(args[filter name == "limit", select { value }]);
let limit = Int64(coalesce(optional, "100"));
```

A null cell also produces a null scalar. Null propagates through scalar
arithmetic, comparisons, casts, functions, and interpolation; row counts and
non-nullable extern arguments reject it.

### Joins

```
let enriched = prices join ohlc on symbol;
let with_meta = prices left join metadata on symbol;
```

### Rename

```
// Rename columns — schema updated, data unchanged
prices[rename { price -> close, volume -> shares }]
```

### Grouped update (window-function equivalent)

`update + by` evaluates each expression per group and **broadcasts the result
back to every row in the group** — analogous to a SQL window function with
`PARTITION BY` and no `ORDER BY` frame:

```
// Attach group mean to every row (no row reduction)
prices[update { group_mean = mean(price, default = null) }, by symbol]
```

### Tuple assignment

When an extern function returns multiple columns, destructure them with a
parenthesised tuple on the left-hand side of an assignment:

```
extern fn compute_greeks(p: Float64) -> DataFrame from "greeks.hpp";

trades[update { (delta, gamma) = compute_greeks(price) }]
```

### Function table contracts

User-defined functions can already require a minimum input table schema with
`DataFrame<{ ... }>` parameter types. Declared columns must exist with the
right types; extra columns are allowed and pass through, but cannot be named in
the function body unless the parameter schema declares them:

```
fn top_two_salaries(df: DataFrame<{ salary: Int64 }>) -> DataFrame effects {} {
    df[distinct { salary }, order { salary desc }, head 2];
}
```

This is the shape to build reusable dataframe helpers on. See
`examples/function_table_contracts.ibex` for a runnable example.

### Null handling

Ibex uses SQL-style **three-valued logic (3VL)**. Each column carries an
Arrow-style validity bitmap; null propagates through arithmetic, comparisons,
and value functions (*null in → null out*), except the functions built to
handle null (`coalesce`, `fill_null`, `null_if_nan`/`null_if_not_finite`).
Use `is null` / `is not null` to test for nulls explicitly:

```
import "csv";

let emp  = csv::read("employees.csv");
let dept = csv::read("departments.csv");

// Left join — unmatched rows get null dept_name
let enriched = emp left join dept on dept_id;

// Filter using IS NULL / IS NOT NULL
enriched[filter { dept_name is null }]       // employees with no department
enriched[filter { dept_name is not null }]   // employees with a known department

// Arithmetic null propagation — bonus is null when budget is null
enriched[select { name, bonus = salary + budget }]

// 3VL OR: true OR null = true; null OR false = null
enriched[filter { dept_name is not null || salary > 80000 }]
```

### TimeFrame and rolling windows

A `TimeFrame` is a `DataFrame` with a designated `Timestamp` index, always
sorted in ascending order. Its rolling windows are **time-based** and use
duration literals. A window counted in rows, `window 20 rows`, works on any table:

```
import "csv";

let prices = csv::read("prices.csv");
let tf = as_timeframe(prices, timestamp);

// 5-minute rolling mean
tf[window 5m, update { ma5 = rolling_mean(price, default = null) }]

// Mean of the last 20 rows of each symbol; no time index needed
prices[window 20 rows, update { ma20 = mean(price, default = null) }, by symbol]

// Lag / lead (positional shifts, no window clause needed)
tf[update { prev_price = lag(price, 1, default = null) }]

// Resample to 1-minute OHLC bars
tf[resample 1m, select {
    open  = first(price, default = null),
    high  = max(price, default = null),
    low   = min(price, default = null),
    close = last(price, default = null),
}]

// As-of join two TimeFrames on time index
let tf2 = as_timeframe(csv::read("quotes.csv"), timestamp);
tf asof join tf2 on timestamp
```

### Reshape: melt and dcast

`melt` unpivots a wide DataFrame to long format; `dcast` pivots it back:

```
// Wide → long (unpivot): symbol is the id column; open/high/low/close become rows
let long = ohlc[melt symbol]
// Columns: symbol | variable | value

// Restrict which measure columns to unpivot
ohlc[melt symbol, select { open, close }]

// Multiple id columns
ohlc[melt { symbol, date }]

// Long → wide (pivot): variable column becomes new column names
long[dcast variable, select value, by symbol]
// Columns: symbol | open | high | low | close
```

### Matrix Operations

Ibex treats any all-numeric DataFrame as a column-major matrix and provides
four operations for linear-algebra style computation. Non-numeric columns are
silently dropped for `cov`, `corr`, and `matmul`; `transpose` requires
homogeneous column types.

```
// Covariance matrix of numeric columns
let numeric = prices[select { open, high, low, close }]
numeric[cov]
// Result: column: String, open: Float64, high: Float64, low: Float64, close: Float64

// Pearson correlation matrix (diagonal = 1.0)
numeric[corr]

// Transpose — one optional String/Categorical column names the output columns;
// if absent, output columns are r0, r1, …
let labeled = prices[select { symbol, open, close }]
labeled[transpose]
// Result columns: column: String, AAPL: Float64, MSFT: Float64, ...

// Matrix multiply: (m×k) × (k×n) → (m×n)
// Column names of the right-hand table become the output column names
let weights = Table { w = [0.6, 0.4] }
matmul(prices[select { open, close }], weights)
```

### Model Specification

Ibex provides an R-style formula syntax for fitting regression models directly
inside a query bracket. The `model` clause builds a design matrix automatically
— numeric columns pass through, categorical (String) columns are dummy-encoded
using treatment coding, and interaction/crossing operators work as in R.

```
// OLS regression: close ~ open + volume
let m = prices[model { close ~ open + volume }];

// Accessor functions extract detailed results
let coefs = model_coef(m);        // coefficient table
let stats = model_summary(m);     // std errors, t-stats, p-values
let yhat  = model_fitted(m);      // fitted values
let e     = model_residuals(m);   // residuals
let r2    = model_r_squared(m);   // R² as a number

// Dot notation: regress on all other columns
prices[model { close ~ . }]

// No intercept
prices[model { close ~ open - 1 }]

// Interaction (open:volume) and crossing (open * volume ≡ open + volume + open:volume)
prices[model { close ~ open * volume }]

// Filter + model in one bracket
prices[filter volume > 1000000, model { close ~ open + high + low }]

// Ridge regression with L2 penalty
prices[model { close ~ open + volume, method = ridge, lambda = 0.1 }]

// Weighted least squares
prices[model { close ~ open, method = wls, weights = w }]

// One regression per symbol: every accessor's table starts with the key
let per_symbol = prices[model { close ~ open }, by symbol];
model_stats(per_symbol)           // symbol, r_squared, adj_r_squared, n_obs, n_params
```

Built-in methods: `ols` (default), `ridge` (requires `lambda`), `wls` (requires
`weights`). The `method =` parameter duck-types any function with signature
`(X: Table, y: Table) -> Table`, so user-defined estimators work too.

### Scalar functions

```
// Math
df[update { log_ret = log(price / lag(price, 1, default = null)) }]
df[update { vol = sqrt(variance) }]
df[update { notional = abs(pnl) }]

// Date / time extraction
df[update { yr = year(date), mo = month(date), dy = day(date) }]
df[update { hr = hour(timestamp) }]
```

### rep()

Create constant columns or repeat values across all rows:

```
// Boolean mask column
df[update { is_live = rep(true) }]

// Constant tag
df[update { source = rep("backtest") }]

// Repeat column values (R-style)
df[update { rep2 = rep(price, each=2) }]
```

### Writing output

```
import "csv";
import "json";
import "parquet";

let rows_written = csv::write(result, "output.csv");
json::write(result, "output.json");
parquet::write(result, "output.parquet");
```

### Vectorized RNG

Generate columns of random draws in a single pass — one independent value per
row, no row-by-row overhead:

```
// Gaussian noise column
df[update { noise = rand_normal(0.0, 1.0) }]

// Uniform weights, biased coin, die roll
df[update {
    w    = rand_uniform(0.0, 1.0),
    flip = rand_bernoulli(0.7),
    die  = rand_int(1, 6),
}]
```

All eight distributions are supported:

| Function | Distribution | Output |
|---|---|---|
| `rand_uniform(low, high)` | Uniform[low, high) | Float64 |
| `rand_normal(mean, stddev)` | Normal | Float64 |
| `rand_student_t(df)` | Student-t | Float64 |
| `rand_gamma(shape, scale)` | Gamma | Float64 |
| `rand_exponential(lambda)` | Exponential | Float64 |
| `rand_bernoulli(p)` | Bernoulli → 0 or 1 | Int64 |
| `rand_poisson(lambda)` | Poisson | Int64 |
| `rand_int(lo, hi)` | Uniform integer [lo, hi] | Int64 |

Ibex uses a thread-local `xoshiro256++` scheme:

- **4-wide path** (`xoshiro256++ x4`): four independent streams in SoA layout
  (`s[word][lane]`), seeded from one base seed plus fixed offsets. Used by
  `rand_uniform`, `rand_normal` (Marsaglia polar method), `rand_exponential`,
  `rand_bernoulli`, and `rand_int`. Portable — identical output with or without
  AVX2; AVX2 auto-vectorizes the state update loops for extra throughput.
- **Scalar path** (`xoshiro256++`): single stream, satisfies
  `UniformRandomBitGenerator`. Used by `rand_student_t`, `rand_gamma`, and
  `rand_poisson` (fed through `std::distributions`).

This keeps parallel queries lock-free and reproducible when reseeded.

## R and dplyr

The [`ibex` R package](r/ibex/README.md) runs dplyr pipelines in Ibex, on data
frames or straight from Parquet and CSV files:

```r
install.packages("remotes")
remotes::install_github("bobjansen/Ibex", subdir = "r/ibex")
```

This compiles Ibex, so it needs CMake and a C++23 compiler; the [package
README](r/ibex/README.md#install) lists the requirements for each platform.

```r
library(dplyr)
library(ibex)

ibex_read_parquet("trades.parquet") |>
  filter(price > 10) |>
  mutate(notional = price * size) |>
  summarise(total = sum(notional), .by = symbol) |>
  arrange(desc(total)) |>
  collect()
```

`ibex_write_parquet("totals.parquet")` in place of `collect()` writes the result to a
file without bringing it into R.

`ibex_tbl()` does the same for a data frame. A function of your own runs in Ibex if
its body is a formula Ibex can run, such as `function(x) (x - mean(x)) / sd(x)`. What
Ibex cannot run, R runs, and the pipeline goes on in Ibex; `fallback = "error"` stops
instead. The [compatibility matrix](r/ibex/inst/dplyr-compatibility.md) lists what
runs in Ibex. The package also evaluates Ibex source and has an R Markdown engine.

See the [R guide](https://ibexlang.org/r.html) and
[`examples/ribex_dplyr.R`](examples/ribex_dplyr.R), a complete script.

## Polars Engine (experimental)

The `ibex_polars` prototype executes supported real Polars lazy queries in Ibex
and returns Polars DataFrames. Original PDS-H q01/q06 imports and query bodies
remain unchanged:

```python
import polars as pl
from ibex_polars import IbexEngine

engine = IbexEngine()
query = trades.lazy().group_by("symbol", "day").agg(avg_price=pl.mean("price"))
result = query.collect(engine=engine)
```

Reuse the Engine and query to retain prepared resident inputs; every collection
executes again. Unsupported plans fail explicitly. The experiment pins
Polars 2.2.0 and its private plan visitor. Prebuilt `ibex-polars` wheels
(Linux x86_64, Windows x86_64, macOS Apple silicon) install without a compiler:
`pip install ibex-polars --find-links https://github.com/bobjansen/Ibex/releases/expanded_assets/v0.7.5`.
See
[scope and setup](python/ibex_polars/README.md) and
[resident-table measurements](python/performance.md#resident-grouped-mean-through-ibexengine).
The [PDS-H comparison](python/performance.md#pds-h-through-ibexengine-scale-10) runs all 22
upstream queries on SF10 through the engine, with a fix for a bug in upstream
Q16 applied to both engines; every result matches Polars, including row order
and dtypes (Q11 may reorder ties). With the published v0.5.4 Linux wheel
against Polars 2.2.0 streaming (2026-12-04, i7-13700 locked at 3.2 GHz), the
geometric mean of per-query time ratios is **0.95× on eight cores** and
**0.92× on one** (below 1 means Ibex is faster). Ibex is faster on 11/22
queries on eight cores and 14/22 on one; the largest eight-core gaps are Q16
(1.37×), Q09 (1.14×) and Q21 (1.13×). On the h2o db-benchmark's in-memory
10M-row frames, [groupby](python/performance.md#h2o-groupby-through-ibexengine)
is **0.62×** on eight cores and **0.45×** on one, and
[joins](python/performance.md#h2o-joins-through-ibexengine) are **1.13×** and
**0.79×**: the small and medium inner joins lose on eight cores.

## IPython and Jupyter

Ibex now has a Python bridge that returns `pyarrow.Table` objects and an
IPython extension for notebook-style workflows. The intended split is simple:
keep joins, filters, aggregations, and reshaping in Ibex; use Python for plots,
notebooks, and downstream ML.

Build the bridge first:

```bash
cmake --build build-release --parallel --target ibex_pyarrow
uv sync
```

Then start IPython from the repository root and load the extension:

```python
%load_ext ibex_ipython
```

Inline cell example with a pandas table binding and a Python scalar binding:

```python
import pandas as pd

trades = pd.DataFrame({
    "symbol": ["AAPL", "AAPL", "MSFT"],
    "qty": [10, 15, 7],
    "px": [101.2, 101.5, 299.8],
})
offset = 10
```

```python
%%ibex --bind trades=trades --bind offset=offset --as pandas --out grouped
trades[
    select { total_qty = sum(qty + offset), avg_px = mean(px, default = null) },
    by symbol,
    order symbol
];
```

The result is stored in `grouped` as a pandas `DataFrame`. Use `--as pyarrow`
to keep the result as a `pyarrow.Table`, or `%ibexfile` to run a checked-in
`.ibex` script directly:

```python
%ibexfile --as pyarrow --out result python/plot_ibex_pyarrow_demo.ibex
```

Notebook cells are stateful by default. A `%%ibex` cell can define a table once
and later cells can reuse it without rerunning the load:

```python
%%ibex --quiet
import "csv";
let train = csv::read("../../kaggle/data/train.csv", nulls = ["<empty>"]);

%%ibex --as pandas --out bucket_summary
train[select { rows = count() }, by seconds_in_bucket, order seconds_in_bucket];
```

Reset the hidden Ibex session with:

```python
%ibexreset
```

Supported magic options:

- `--bind ibex_name=python_var` to pass pandas/pyarrow tables or Python scalar values into Ibex
- supported scalar bindings currently include `int`, `float`, `bool`, `str`, `datetime.date`, and `datetime.datetime`
- Python `datetime.date` maps to Ibex `Date`, and `datetime.datetime` maps to Ibex `Timestamp`
- `--as pyarrow|pandas` to control the returned result type
- `--out var_name` to choose the output variable name
- `--quiet` to suppress immediate display
- `%ibexreset` to clear persisted Ibex notebook bindings

This is the fastest way to get Ibex into a notebook today without inventing a
separate plotting system or a full standalone kernel.

## Benchmark

**Reproducible and auditable by design.** The interactive results (Ibex vs
Polars, DuckDB, ClickHouse, DataFusion, pandas, data.table and dplyr, 1M–50M
rows, with peak-memory) live on the
[benchmarks page](https://ibexlang.org/benchmarks.html), and the
exact code every engine runs for every query is on the
[methodology page](https://ibexlang.org/methodology.html) —
extracted from the harness source, so what's shown matches what ran.

Every competing engine is a stock install (PyPI / CRAN) and the whole suite is
one script, so anyone can re-run it end-to-end:

```bash
python3 benchmarking/h2o/provenance.py --build-dir build-release --build
benchmarking/run_scale_suite.sh --warmup 1 --iters 3   # -> benchmarking/results/scales.csv
# the published numbers come from a clean AWS r7i.2xlarge box:
./benchmarking/aws/run.sh --on-demand
```

Know a faster way to write one of these queries? **Open a PR against
[`benchmarking/`](benchmarking/) and the numbers get re-run and updated.**
Improvements to any engine's queries are welcome — the aim is an accurate
comparison.

## How to run the benchmarks

`ibex+parse` includes text parsing and IR lowering; the overhead is negligible
so runs are repeated for both.

For scalability runs across dataset sizes (1M, 2M, 4M, 8M, 16M, 32M, 64M rows):

```bash
benchmarking/run_scale_suite.sh --warmup 1 --iters 3
```

For the default Ibex-vs-Polars comparison path, use:

```bash
benchmarking/run_scale_ibex_vs_polars.sh --warmup 1 --iters 3
```

Use this as the primary scale comparison when checking for performance drift.
Run the full `run_scale_suite.sh` matrix when you need the broader framework
picture for release notes or README refreshes.

Results are written per size under `benchmarking/results/scales/<rows>/` and
combined into:
- `benchmarking/results/scales.tsv`
- `benchmarking/results/scales.csv`

Both include a `dataset_rows` column.

The scale runner requires a recorded Release build (the command above), checks
complete bounded outputs against Polars 2 and DuckDB 2, and checks row-count and
numeric-sum digests at each timed scale. These scale digests are screening
checks; full bounded comparisons also verify columns, keys, nulls, duplicates,
and required row order. DuckDB runs every requested scale, including finite-window
EWMA using SQL list reduction. Results are promoted only after selected
engines pass, with executable, package, harness and input fingerprints retained
in the artifacts. Separate AWS workers must pass the same cross-worker gates.
Polars computes finite-window EWMA using a native EWM prefix and a rolling
boundary correction, skipping null observations without advancing their weights.
Valid NaNs propagate only while present in an EWMA window. DuckDB's ordered
first/last aggregates explicitly preserve input order under parallel execution.
Unused suites and optional DataFrame imports
are released or avoided so they do not inflate later process-memory samples.

To skip only specific frameworks:

```bash
benchmarking/run_scale_suite.sh --skip-pandas --skip-dplyr
```

To guard Ibex against regressions relative to the 4M-row README snapshot:

```bash
benchmarking/run_scale_regression.sh
```

This reruns the Ibex-only benchmark suite on 4,000,000 rows and fails if any
query slows down by more than the configured tolerance versus the `ibex`
column in `README.md`. Use `--allowed-regression-pct <X>` to relax or tighten
the threshold.

To analyze where ibex is faster/slower than polars and data.table:

```bash
./build-release/tools/ibex --plugin-path build-release/tools
ibex> :load benchmarking/analyze_scales.ibex
```

## Building

Requirements: CMake 3.26+ and a C++23 compiler such as Clang 17+, GCC 13+,
AppleClang, or MSVC 2022. Ninja is recommended on Linux and macOS; CMake's
Visual Studio generator works on Windows.

```bash
# Debug with Clang or GCC (with sanitizers and Parquet)
cmake -B build -G Ninja \
  -DCMAKE_C_COMPILER=clang \
  -DCMAKE_CXX_COMPILER=clang++ \
  -DCMAKE_BUILD_TYPE=Debug \
  -DIBEX_ENABLE_SANITIZERS=ON \
  -DIBEX_BUILD_PARQUET=ON \
  -DIBEX_BUILD_ADBC=OFF \
  -DIBEX_BUILD_PYTHON_BRIDGE=OFF
cmake --build build
ctest --test-dir build --output-on-failure

# Release with Clang or GCC and Parquet
cmake -B build-release -G Ninja \
  -DCMAKE_C_COMPILER=clang \
  -DCMAKE_CXX_COMPILER=clang++ \
  -DCMAKE_BUILD_TYPE=Release \
  -DIBEX_BUILD_PARQUET=ON \
  -DIBEX_BUILD_ADBC=OFF \
  -DIBEX_BUILD_PYTHON_BRIDGE=OFF
cmake --build build-release

# Windows, from a Developer PowerShell
cmake -B build-release -DCMAKE_BUILD_TYPE=Release -DIBEX_BUILD_PARQUET=ON -DIBEX_BUILD_ADBC=OFF -DIBEX_BUILD_PYTHON_BRIDGE=OFF
cmake --build build-release --config Release
```

The bundled Parquet plugin fetches and builds Apache Arrow automatically. The
ADBC plugin is optional and off by default. With `-DIBEX_BUILD_ADBC=ON` it
likewise fetches and builds the ADBC driver manager from a pinned, hash-checked
Apache release, so no conda environment or system package is needed to build
it. Database drivers are separate and loaded at run time; install one with:

```bash
cmake -B build-release -DIBEX_BUILD_ADBC=ON
scripts/install_adbc_driver.sh sqlite postgresql
```

The script downloads Apache's own driver builds (pinned by version and
SHA-256), needs only `curl`, `unzip` and `sha256sum`, and writes an ADBC driver
manifest to `~/.config/adbc/drivers` so scripts can say `adbc::read("sqlite", ...)`.
On Windows, `scripts\install_adbc_driver.ps1` does the same with only what ships
with Windows PowerShell, registering each driver under `HKCU\SOFTWARE\ADBC\Drivers`:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\install_adbc_driver.ps1 sqlite
```

It installs drivers for the CPU it runs on, x64 or Arm64; pass `-Arch amd64` when
an x64 Ibex runs under emulation on Windows on Arm. DuckDB and MySQL are pinned
for x64 only.

`-ExecutionPolicy Bypass` applies to that one PowerShell process only. Without
it, a copy of the script that came from a download (a zip or a CI artifact, not
a `git clone`) is refused as "not digitally signed"; `Unblock-File` on the
script is the permanent alternative.
Drivers from conda-forge, Apache Arrow's APT repository, or `dbc` work too, by
path or by manifest. To link an installed driver manager instead of the bundled
one, pass `-DIBEX_ADBC_SYSTEM_DRIVER_MANAGER=ON`.
The experimental Python bridge is independent of the native plugins and needs
a working Python interpreter plus development headers. The commands above turn
it off to keep a native build from failing on systems without those headers. To
enable it, pass `-DIBEX_BUILD_PYTHON_BRIDGE=ON` and, if needed,
`-DIBEX_PYTHON_EXECUTABLE=/path/to/python`.

### Build Options

| Option                      | Default | Description                        |
|-----------------------------|---------|------------------------------------|
| `IBEX_WARNINGS_AS_ERRORS`   | `OFF`   | Treat compiler warnings as errors  |
| `IBEX_ENABLE_LTO`           | `OFF`   | Link-time optimization (Release)   |
| `IBEX_ENABLE_SANITIZERS`    | `OFF`   | ASan + UBSan (Debug only)          |
| `IBEX_BUILD_TESTS`          | `ON`    | Build Catch2 test suite            |
| `IBEX_BUILD_TOOLS`          | `ON`    | Build REPL binary                  |
| `IBEX_BUILD_EXAMPLES`       | `ON`    | Build example programs             |
| `IBEX_BUILD_PARQUET`        | `ON`    | Build the bundled Parquet plugin   |
| `IBEX_BUILD_ADBC`           | `OFF`   | Build the ADBC plugin (fetches the ADBC driver manager) |
| `IBEX_ADBC_SYSTEM_DRIVER_MANAGER` | `OFF` | Link an installed ADBC driver manager instead |
| `IBEX_BUILD_PYTHON_BRIDGE`  | `ON`    | Build the experimental pyarrow Python bridge |
| `IBEX_USE_CCACHE`           | `ON`    | Use ccache if found, to speed up rebuilds |

## Architecture

```
ibex/
├── include/ibex/          Public headers
│   ├── core/              Column<T>, DataFrame<Schema>
│   ├── ir/                Typed IR nodes (Scan, Filter, Project, Aggregate)
│   ├── parser/            Lexer, recursive-descent parser
│   ├── runtime/           Extern function registry, execution engine
│   └── repl/              Interactive REPL session
├── src/                   Implementation files (mirrors include/)
├── libs/                  Bundled plugin sources (csv.hpp, csv.cpp -> csv.so)
├── scripts/               Helper shell scripts (build, run, plugin-build)
├── tests/                 Catch2 unit tests
├── tools/                 CLI binaries (REPL, compiler, benchmark)
├── examples/              Usage examples
└── cmake/                 Build system modules
```

### Module Boundaries

| Module    | Responsibility                               | Dependencies        |
|-----------|----------------------------------------------|----------------------|
| `core`    | Columnar storage (`Column<T>`, `DataFrame`)  | None                 |
| `ir`      | Typed intermediate representation nodes       | `core`               |
| `parser`  | Source text → IR tree                         | `ir`                 |
| `runtime` | Extern function registry, execution           | `core`               |
| `repl`    | Interactive read-eval-print loop              | `parser`, `runtime`  |

## Design Goals

- **Static typing**: Schema-level type safety for columns and DataFrames
- **Relational IR**: Clean separation between parsing and execution via a typed IR layer
- **C++ interop**: Register external C++ functions for use within Ibex queries
- **Zero-copy where possible**: `std::span`-based access to columnar data
- **Modern C++23**: Concepts, `std::expected`, `std::variant`, RAII, no raw `new`/`delete`

## Running the REPL

```bash
# With the bundled CSV plugin
IBEX_LIBRARY_PATH=./build-release/tools ./build-release/tools/ibex

# Or pass the plugin directory explicitly
./build-release/tools/ibex --plugin-path ./build-release/tools
```

### Local browser UI

Start the local workbench with:

```bash
./build-release/tools/ibex ui --data-dir ./data
```

It prints a loopback URL (by default `http://127.0.0.1:8765`). The UI keeps one
REPL session per browser session, shows tables and schemas in an Environment
pane, supports `Ctrl/Cmd+Enter` to run the editor, and pages result rows so a
query never sends an unbounded result set to the browser. The bundled UI is
included in release archives; Node.js/npm is only required when building it
from source. On Linux, the UI is
confined with Landlock to `--data-dir`; when that option is omitted, its data
access is confined to the directory from which it was launched. Configured
plugin directories remain readable (but not writable) so bundled imports such
as `import "parquet";` continue to work. Providing `--data-dir` also makes it
the UI process's working directory, so query paths may be relative to that
directory.

### REPL Commands

```
:help                    Show REPL commands
:tables                  List available tables
:scalars                 List scalar bindings and values
:functions               List user and extern function signatures
:imports                 List imported libraries and extern origins
:schema <table>          Show column names and types
:head <table> [n]        Show first n rows (default 10)
:peek <expr>             Evaluate and compactly display an expression
:explain <expr>          Show the physical-plan capability without executing it
:describe <table> [n]    Schema + first n rows
:doc <name>              Show docs/signature for a binding or built-in
?name                    Shorthand for :doc <name>
:source <fn>             Show source for a user-defined function
:load <file>             Load and execute an .ibex script
:comments [on|off]       Toggle/force printing script comments during :load
:timing [on|off]         Toggle/force command timing output
:time <command>          Time exactly one command
```

Tab completion is enabled when Ibex is built with `readline` available on the
system (e.g. `libreadline-dev` on Debian/Ubuntu). It completes REPL commands,
`:load` file paths, table/scalar/function names, and column names inside
`table[...]` expressions.
Readline builds also persist command history to `~/.ibex_history` by default.
Use `IBEX_HISTORY_FILE`, `--history-file <path>`, or `--no-history` to override
that behavior.

## Plugins

Ibex data-source functions (e.g. `csv::read`, `json::read`, `parquet::read`) are
**I/O backends** — host-linked implementations or shared plugins registered
with the runtime when a script imports their library declarations.

When the REPL encounters:

```
extern fn csv::read(path: String) -> DataFrame from "csv.hpp";
```

it looks for `csv.so` in the plugin search path and calls its
`ibex_register(ExternRegistry*)` entry point to register the function.

Parquet is linked directly into the standard CLI, REPL, and Python hosts as a
first-party backend. `import "parquet"` remains the portable activation
boundary; a thin `parquet.so` compatibility shim is also built for embedding
hosts that use dynamic plugins.

**Bundled backends:**

| Backend | Functions | Format |
|--------|-----------|--------|
| `csv`  | `csv::read`, `csv::write` | RFC 4180 CSV with type inference; reads `.csv.gz` and folders of files too |
| `json` | `json::read`, `json::write` | JSON array-of-objects, JSON-Lines, single object |
| `parquet` | `parquet::read`, `parquet::write` | Apache Parquet; reads and writes folders of files, and reads HTTPS and `s3://` |
| `adbc` | `adbc::read`, `adbc::connect`, `adbc::query`, `adbc::execute`, `adbc::write`, `adbc::tables`, `adbc::table_schema`, `adbc::begin`, `adbc::commit`, `adbc::rollback`, `adbc::close` | Optional ADBC/Arrow driver-manager plugin: read, write and run SQL, in transactions; list tables and columns |
| `kafka` | `kafka::recv`, `kafka::recv_avro`, `kafka::send` | Optional Kafka streaming plugin for JSON and Schema-Registry-backed Avro |
| `udp`  | `udp::recv`, `udp::send` | JSON-over-UDP streaming |
| `websocket` | `ws::recv`, `ws::connect`, `ws::send`, `ws::listen` | JSON-over-WebSocket streaming: server source/sink plus client mode for external feeds |

Parquet reads can target public HTTPS URLs, presigned URLs, and S3-compatible
object storage. HTTPS URLs require no client cloud setup. S3 credentials come
from the standard AWS SDK chain, and URI query parameters can set options such
as `region` or `endpoint_override`:

```
import "parquet";
let public_prices = parquet::read("https://data.example.com/prices.parquet");
let prices = parquet::read("s3://market-data/prices.parquet?region=us-east-1");
```

A folder, or a pattern, is read as one table. Folders called `year=2025`,
`year=2026` and so on give the column `year`, and a filter on it reads only the
folders it needs:

```
import "parquet";
let trades = parquet::read("trades/");
trades[filter year == 2026, select { volume = sum(size) }, by symbol];
let one_venue = parquet::read("trades/*/venue=X/*.parquet");

// Write such folders. `existing = "replace"` writes one year again.
parquet::write(trades, "by_year", by = ["year"]);
```

`examples/parquet_folder/run.sh` writes such a folder and queries it. The rules are in
[SPEC.md](SPEC.md) section 12.1.

Use `import` to load a plugin without explicit `extern fn` declarations:

```ibex
import "json";
let df = json::read("data.json");
json::write(df, "output.json");
```

`csv.so` also supports optional null, delimiter, header, and schema
arguments. Use `import "csv"` for the normal case:

```ibex
import "csv";
let df = csv::read("examples/data/null_metrics.txt", nulls = ["<empty>", "NA"]);
```

The equivalent explicit declaration is:

```ibex
extern fn csv::read(
    path: String,
    nulls: Series<String> = [],
    delimiter: String = ",",
    has_header: Bool = true
) -> DataFrame from "csv.hpp";

let df = csv::read("examples/data/null_metrics.txt", nulls = ["<empty>", "NA"]);
```

`nulls` lists the field values read as null, each matched exactly. `"<empty>"`
marks empty fields as null.

`json.so` reads JSON arrays of objects, JSON-Lines (one object per line), or a
single JSON object. Type inference follows the same priority as CSV: Int64,
Float64, Bool, String. Missing keys and JSON `null` values produce null
bitmaps.

`adbc.so` is optional and built with `-DIBEX_BUILD_ADBC=ON`. It exposes:

```ibex
import "adbc";
let df = adbc::read("sqlite", "", "select 1 as x");
```

The first argument is a driver name, resolved through an ADBC driver manifest
(`scripts/install_adbc_driver.sh sqlite` writes one; `ADBC_DRIVER_PATH`,
`$CONDA_PREFIX/etc/adbc/drivers`, `~/.config/adbc/drivers` and
`/etc/adbc/drivers` are searched; on Windows, `scripts\install_adbc_driver.ps1`
registers the name under `HKCU\SOFTWARE\ADBC\Drivers`), or a path to a driver
library.

The 4th optional argument (default `""`) is a `;` or newline-separated
`key=value` string. Prefix keys with `db.`, `conn.`, or `stmt.` to target
database, connection, or statement options; the rest of the key is passed to
the driver unchanged, so use full ADBC names such as
`conn.adbc.connection.autocommit=true`. `conn.post.` sets a connection option
after the connection is opened (e.g. `conn.post.adbc.sqlite.load_extension.enabled=true`).
A backslash escapes `;`, `=` and `\`. Use `entrypoint=...` to override the
driver entrypoint symbol.

`kafka.so` is optional and built with `-DIBEX_BUILD_KAFKA=ON` when
`librdkafka` development files are available. It exposes live Kafka streaming
sources and a JSON sink:

```ibex
import "kafka";

let tick = kafka::recv(
    "localhost:9092",
    "ticks",
    "ibex-demo",
    "ts:timestamp,symbol:str,price:f64,size:i64",
    "poll_timeout_ms=100;consumer.auto.offset.reset=latest;consumer.session.timeout.ms=6000"
);
```

For Redpanda or another Schema Registry-compatible broker, the plugin also
exposes an Avro receive path:

```ibex
import "kafka";

let tick = kafka::recv_avro(
    "localhost:19092",
    "ticks_avro",
    "ibex-demo-avro",
    "ts:timestamp,symbol:str,venue:str,price:f64,size:i64",
    "http://localhost:18081",
    "poll_timeout_ms=100;consumer.auto.offset.reset=latest;consumer.session.timeout.ms=6000"
);
```

The receive schema is explicit and required for both JSON and Avro. Use
`name:type` entries separated by commas, with types from `int`, `f64`, `bool`,
`str`, `cat`, `date`, and `timestamp`. Consumer options use
`poll_timeout_ms=...` plus any `consumer.<key>=<value>` Kafka config.
Producer options use `flush_timeout_ms=...` plus `producer.<key>=<value>`.
`kafka::recv_avro(...)` additionally requires a Schema Registry base URL.

For a streaming pipeline, wrap `kafka::recv(...)` inside `Stream { ... }`. Each
Kafka JSON message becomes a one-row table. Idle polls return `StreamTimeout`,
so the stream stays live rather than terminating on temporary inactivity.
`poll_timeout_ms` is only the consumer wait interval between polls; it is not
an overall runtime limit for the stream.

The current Avro path is intentionally narrow:
- flat records only
- writer schema fetched by schema ID from Schema Registry
- no schema references yet
- no null-valued unions yet

### Kafka demo with Redpanda

The repo includes a small Docker Compose demo under
[`demo/kafka/`](./demo/kafka/) that starts a single-node Redpanda broker, its
Schema Registry, and synthetic tick producers for both JSON and Avro topics.
The JSON producer emits messages of the form:

```json
{"ts":1713474000000000000,"symbol":"AAPL","venue":"XNAS","price":172.53,"size":900}
```

Start the demo stack with:

```bash
demo/kafka/demo-kafka.sh
```

Then, in another terminal, start either the JSON dashboard streams:

```bash
demo/kafka/run-kafka-dashboard.sh
```

or the Avro dashboard streams:

```bash
demo/kafka/run-kafka-avro-dashboard.sh
```

The JSON dashboard consumes two live websocket feeds:
- `ws://127.0.0.1:8765` for grouped trade summaries
- `ws://127.0.0.1:8766` for 5-second OHLC bars

The Avro dashboard uses:
- `ws://127.0.0.1:8775` for grouped trade summaries from `ticks_avro`
- `ws://127.0.0.1:8776` for 5-second OHLC bars from `ticks_avro`

Open either dashboard at
[`demo/kafka/ws_dashboard.html`](./demo/kafka/ws_dashboard.html) or
[`demo/kafka/ws_dashboard_avro.html`](./demo/kafka/ws_dashboard_avro.html), or
watch the same feeds in the terminal with:

```bash
python3 demo/kafka/ws_client.py
python3 demo/kafka/ohlc_ws_client.py
python3 demo/kafka/ws_client.py --port 8775
python3 demo/kafka/ohlc_ws_client.py --port 8776
```

The demo uses `consumer.auto.offset.reset=latest` so it behaves like a live
feed instead of replaying historical ticks, and `consumer.session.timeout.ms=6000`
so restarting the Ibex process does not leave the next run waiting through a
long consumer-group rebalance.

To tail producer activity directly, use:

```bash
docker compose -f demo/kafka/docker-compose.yml logs -f tick-producer
```

### Writing your own plugin

1. Create a header (`my_source.hpp`) that implements your function returning
   `ibex::runtime::Table`.

2. Create a registration file (`my_source.cpp`):

```cpp
#include "my_source.hpp"
#include <ibex/runtime/extern_registry.hpp>

extern "C" void ibex_register(ibex::runtime::ExternRegistry* registry) {
    registry->register_table("my_source", [](const ibex::runtime::ExternArgs& args) {
        // ...
    });
}
```

3. Compile it with the helper script:

```bash
scripts/ibex-plugin-build.sh my_source.cpp
# Produces: my_source.so next to my_source.cpp
```

4. Use it from Ibex:

```
extern fn my_source(path: String) -> DataFrame from "my_source.hpp";
let df = my_source("data/file.bin");
```

### Helper scripts

| Script | Description |
|--------|-------------|
| `scripts/ibex-plugin-build.sh <src.cpp> [-o out.so]` | Compile a plugin `.cpp` into a loadable `.so` |
| `scripts/ibex-build.sh <file.ibex> [-o output]` | Transpile an `.ibex` file and produce a binary |
| `scripts/ibex-run.sh <file.ibex> [-- args...]` | Transpile, compile, and run an `.ibex` file |

All scripts respect `IBEX_ROOT`, `BUILD_DIR`, and `CXX` environment overrides.

### Allocator policy

`IBEX_ALLOCATOR_POLICY=retain` is the default for repeated analytical work.
On glibc, the runtime keeps large allocations in arenas and disables automatic
heap trimming so later queries can reuse resident buffers. The CLI also enables
transparent huge pages when available. Freed buffers can remain resident between
queries.

Use `IBEX_ALLOCATOR_POLICY=system` to leave the host's glibc settings untouched,
including automatic huge-page tuning:

```bash
IBEX_ALLOCATOR_POLICY=system ibex
```

Set the policy before process startup for the CLI, or before the first query
when embedding Ibex. It is read once; changing it later does not undo allocator
settings. An invalid value produces an error. An explicit policy takes priority
over the compatibility opt-out `IBEX_NO_MALLOC_TUNING=1`. With no explicit
policy, that opt-out selects `system`. `IBEX_NO_HUGEPAGES=1` remains available to
disable only automatic huge pages while retaining arena reuse.

This policy controls Ibex's glibc tuning. If the host uses jemalloc, configure its
retention with `MALLOC_CONF` as described below.

### Performance: jemalloc

The ibex runtime allocates and frees large column buffers (often 32–256 MB) on
every query. Without Ibex's retention tuning, glibc can return the
physical pages to the OS via `munmap`; the next allocation re-faults them,
adding 30–100 ms of page-fault overhead per operation at multi-million-row
scale.

`ibex-build.sh` and `ibex-run.sh` automatically detect and link jemalloc
(`libjemalloc.so.2`) when it is installed. jemalloc pools freed extents and
reuses their physical pages, reducing that overhead to near zero after the first
call.  `ibex-run.sh` additionally sets
`MALLOC_CONF=dirty_decay_ms:30000,muzzy_decay_ms:30000` at run time, which
tells jemalloc to retain pages for 30 seconds before returning them to the OS —
long enough for any interactive or pipeline session to benefit, while still
releasing idle memory eventually.

**Installing jemalloc (Debian / Ubuntu):**

```bash
sudo apt install libjemalloc-dev
```

**Manual transpiler pipelines:** if you invoke `ibex_compile` and `clang++`
directly rather than through the helper scripts, add jemalloc to your link
command and set the environment variable before running:

```bash
clang++ -std=c++23 ... my_program.cpp libibex_runtime.a ... \
    /usr/lib/x86_64-linux-gnu/libjemalloc.so.2 -o my_program

MALLOC_CONF=dirty_decay_ms:30000,muzzy_decay_ms:30000 ./my_program
```

Jemalloc is optional. With glibc, the default `retain` policy also enables reuse
of large allocations.

## Editor Support

### VS Code

Syntax highlighting for `.ibex` files is included in `editors/vscode/`.

**Install:**

```bash
# Linux / WSL — copy to the Windows VS Code extensions directory
cp -r editors/vscode /mnt/c/Users/<username>/.vscode/extensions/ibex-language-0.1.0

# macOS / Linux native VS Code
cp -r editors/vscode ~/.vscode/extensions/ibex-language-0.1.0
```

Fully restart VS Code after copying. `.ibex` files will be highlighted automatically.

**Highlights:** keywords (`filter`, `select`, `by`, …), clause operators, type names, built-in functions (`mean`, `rolling_sum`, …), duration literals (`1m`, `5s`), backtick-quoted column names, strings, and comments.
