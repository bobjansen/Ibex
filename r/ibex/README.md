# ibex: Ibex for R

The `ibex` package runs [Ibex](https://ibexlang.org) from R. There are two ways to
use it:

- **dplyr verbs.** `ibex_tbl()`, `ibex_read_parquet()` and `ibex_read_csv()` give a
  lazy table. dplyr and tidyr verbs add to its plan, and `collect()` runs the plan
  in Ibex and returns a tibble.
- **Ibex source.** `eval_ibex()` and sessions run Ibex code and return a
  `data.frame`.

The documentation calls the package Ribex where it needs a name apart from the
language. It is experimental and is not on CRAN.

- [Install](#install)
- [dplyr verbs](#dplyr-verbs)
- [Reading files](#reading-files)
- [Group, don't loop](#group-dont-loop)
- [Time series](#time-series)
- [Running Ibex source](#running-ibex-source)
- [R Markdown](#r-markdown)
- [Data exchange](#data-exchange)

## Install

```r
install.packages("remotes")
remotes::install_github("bobjansen/Ibex", subdir = "r/ibex")
```

This compiles Ibex, and Apache Arrow for Parquet, from source, so the first
installation takes a while. It needs R 4.4 or newer, CMake 3.26 or newer, `curl`,
`tar`, and a C++23 compiler whose standard library has `<format>`:

| Platform | Compiler and tools |
|---|---|
| Linux | GCC 13 or newer. On Debian and Ubuntu: `sudo apt install build-essential cmake curl` |
| macOS | Xcode 15.3 or newer (`xcode-select --install`) and CMake (`brew install cmake`) |
| Windows | The [Rtools](https://cran.r-project.org/bin/windows/Rtools/) that belongs to your version of R |

To check the installation:

```r
ibex::eval_ibex("Table { x = [1, 2, 3] };")
```

Set these environment variables, for example with `Sys.setenv()`, before
installing to change the build:

| Variable | Effect |
|---|---|
| `IBEX_R_BUILD_PARQUET=OFF` | Leaves out Arrow, which is most of the build, and with it `ibex_read_parquet()` |
| `IBEX_R_PARALLEL=8` | Compiler jobs for Arrow. The default of 2 limits memory use |
| `IBEX_R_BUILD_ROOT` | Windows only: the build directory. The default is a short path under `LOCALAPPDATA`, because of the Windows path-length limit |

### From a checkout

To install against an existing build of Ibex, run this from the root of the
repository:

```sh
IBEX_ROOT=$PWD IBEX_BUILD_DIR=$PWD/build-release R CMD build r/ibex
IBEX_ROOT=$PWD IBEX_BUILD_DIR=$PWD/build-release R CMD INSTALL ibex_*.tar.gz
```

Installing the tarball rather than the directory matters after a rebuild of Ibex:
object files left in `r/ibex/src` would keep the old engine in the package.

## dplyr verbs

```r
library(dplyr)
library(ibex)

trades <- tibble(
  symbol = c("AAPL", "MSFT", "AAPL"),
  price = c(101.5, 299.0, 102.0),
  size = c(10L, 5L, 20L)
)

query <- ibex_tbl(trades) |>
  filter(price > 10) |>
  mutate(notional = price * size) |>
  group_by(symbol) |>
  summarise(total = sum(notional), .groups = "drop") |>
  arrange(desc(total))

show_query(query)
result <- collect(query)
```

Nothing runs until `collect()`. `show_query()` prints the generated Ibex, with the
values of captured R variables hidden. `compute()` runs the plan and keeps the
result in Ibex, for a table that several pipelines share.

Most dplyr verbs run in Ibex, and of tidyr among others `pivot_longer()`,
`pivot_wider()`, `fill()` and `complete()`. So do many functions of base R, stringr
and lubridate inside them. The [compatibility
matrix](inst/dplyr-compatibility.md) lists each verb and function with its limits,
and where answers can differ from dplyr's. In R, find it with
`system.file("dplyr-compatibility.md", package = "ibex")`.

`fallback` decides what happens to a call Ibex cannot run:

| `fallback` | Effect |
|---|---|
| `"r"` (default) | Runs it in R and puts the result back in Ibex |
| `"warn"` | Collects the table, warns, and runs the rest of the pipeline in dplyr |
| `"collect"` | The same without the warning |
| `"error"` | Stops |

By default R fills in what Ibex does not have, and the verbs that follow run in Ibex
again. A message names each expression that R runs, once per session:

```r
fit <- function(y, x) coef(lm(y ~ x))[[2]]

ibex_tbl(trades) |>
  mutate(ret = price / lag(price) - 1, .by = symbol) |>
  summarise(slope = fit(ret, size), .by = symbol) |>
  arrange(desc(slope)) |>
  collect()
```

In `mutate()`, `filter()`, `summarise()`, `arrange()`, `group_by()`, `count()`,
`distinct()`, `slice_max()` and `reframe()`, only the columns that the
expression reads go to R. A verb that Ibex does not have, such as `group_modify()`,
takes the whole table there and back. In a `summarise()`, Ibex computes the other fields. R runs its part at once, on one thread, and the
plan so far runs with it. So `select()` the columns you need first, above all from a
wide file. A result that Ibex cannot hold, such as a list column, stays in R as a
tibble, with a warning.

Use `fallback = "error"` to be sure that everything runs in Ibex.

Functions of your own run in Ibex too, if their body is something Ibex can run:

```r
zscore <- function(x) (x - mean(x)) / sd(x)

ibex_tbl(trades) |>
  mutate(z = zscore(price), .by = symbol) |>
  collect()
```

The body is one expression, or a few assignments followed by one. A function with
`if`, a loop, or a call to C code falls back; the [compatibility
matrix](inst/dplyr-compatibility.md#your-own-functions) has the details.

`slice_sample()` takes the rows that dplyr would take after the same `set.seed()`.
`options(ibex.sampling = "ibex")` lets Ibex draw them instead, which is faster but
gives [other rows](inst/dplyr-compatibility.md#sampling).

## Reading files

`ibex_read_parquet()` and `ibex_read_csv()` return a lazy table straight from a
file, so the data never becomes an R object:

```r
library(dplyr)

ibex_read_parquet("trades.parquet") |>
  filter(price > 10) |>
  mutate(notional = price * size) |>
  summarise(vwap = sum(notional) / sum(size), .by = c(symbol, date)) |>
  collect()
```

This is the fastest way to use Ribex. Ibex sees the whole pipeline before it
runs: here it reads five columns, however many the file has. Handing a data
frame to `ibex_tbl()`, collecting halfway, or doing a step on the R side in
between each copies the data once more. So keep one pipeline from the file to
the result, and `collect()` only at the end. Use `compute()` for a table that
several pipelines share; its rows stay in Ibex.

`ibex_read_parquet()` also takes a folder, or a pattern such as
`"trades/*/part-*.parquet"`, and reads its files as one table. Folders called
`year=2025`, `year=2026` and so on give a column `year`, and a filter on it reads only
the folders it needs:

```r
ibex_read_parquet("trades/") |>
  filter(year == 2026, price > 10) |>
  count(symbol) |>
  collect()
```

`ibex_read_csv()` reads the whole file, but the rows stay in Ibex. It
recognises numbers; dates and timestamps need `col_types`, or they are read as text. Text
that serves as a key groups faster as `"cat"`:

```r
ibex_read_csv("trades.csv", col_types = c(symbol = "cat", time = "timestamp"))
```

In a Parquet file a timestamp keeps the time zone the file names. A CSV file has
no place for one, so its timestamps are taken as UTC unless they end in an offset
such as `+01:00`. If they are local times, name the zone with `tz`:

```r
ibex_read_csv("trades.csv", col_types = c(time = "timestamp"), tz = "America/New_York")
```

A CSV file compressed with gzip, such as `trades.csv.gz`, is read as it is. A folder or
a pattern works as for Parquet files, but all of its files are read.

## Writing files

`ibex_write_parquet()` and `ibex_write_csv()` take the place of `collect()`. Ibex
runs the query and writes the result, which never passes through R:

```r
ibex_read_csv("trades.csv.gz", col_types = c(symbol = "cat", time = "timestamp")) |>
  filter(price > 10) |>
  ibex_write_parquet("trades.parquet")
```

Use Parquet to read a table again later: it keeps the types and is smaller and faster.
In a CSV file missing values are empty fields, and times are in UTC.

`by` divides the rows over folders `year=2025`, `year=2026` and so on, of which a later
`filter(year == 2026)` reads only one. To write one year again, replace its folder:

```r
trades |> ibex_write_parquet("trades", by = "year")

trades |>
  filter(year == 2026) |>
  ibex_write_parquet("trades", by = "year", existing = "replace")
```

Without `existing = "replace"`, writing to a folder that has files in it is an error.

## Group, don't loop

Each query costs a few milliseconds to plan, however small its table. A loop over
`split()` data pays that for every piece, and leaves nothing to run in parallel.
Keep the data in one table and name the piece in `.by`:

```r
# One query per symbol
trades |>
  split(~symbol) |>
  lapply(\(x) ibex_tbl(x) |> mutate(ret = price / lag(price) - 1) |>
    summarise(symbol = first(symbol), vol = sd(ret, na.rm = TRUE)) |> collect()) |>
  bind_rows()

# One query for all of them
ibex_tbl(trades) |>
  mutate(ret = price / lag(price) - 1, .by = symbol) |>
  summarise(vol = sd(ret, na.rm = TRUE), .by = symbol) |>
  collect()
```

When the data arrives as a list of tables, bind it once first:
`ibex_tbl(dplyr::bind_rows(tables))`.

## Time series

`as_timeframe()` names the time column: a timestamp, a `Date`, or integer
nanoseconds. After it, `resample()` makes bars of a fixed length, and `window()`
gives the `mutate()` that follows it rolling functions:

```r
bars <- ibex_tbl(ticks) |>
  as_timeframe(timestamp) |>
  resample("1m", open = first(price), close = last(price), .by = symbol) |>
  collect()

rolling <- ibex_tbl(ticks) |>
  as_timeframe(timestamp) |>
  window("5m") |>
  mutate(mean_5m = rolling_mean(price)) |>
  collect()
```

`?rolling_mean` lists the rolling functions. `window_start()` and `window_end()`
give the bounds of each window. `window("20 rows")` counts rows instead, and needs
no time column. `window()` does not combine with `summarise()`.

## Running Ibex source

`eval_ibex()` runs a string and `eval_file()` a file. The whole language works:
`import`, `fn`, `let` and `print()`. R tables and values are passed by name:

```r
base <- data.frame(x = c(10L, 20L))

eval_ibex(
  "base[update { off = offset, when = day }];",
  tables = list(base = base),
  scalars = list(offset = 7L, day = as.Date("2024-02-03"))
)
```

The value of the last statement comes back: a table as a `data.frame`, a scalar as
a vector of length one, and nothing as invisible `NULL`. `format = "nanoarrow"`
returns a table as a nanoarrow array instead.

A session keeps tables, functions and imports between calls. What `tables` and
`scalars` pass lasts for one call:

```r
sess <- create_session()
session_eval(sess, '
  import "csv";
  let iris = csv::read("data/iris.csv");
')

summary <- session_eval(sess, '
  iris[select { avg_sepal = mean(Sepal_Length, default = null) }, by Species];
')
```

`session_eval_file()` runs a file in a session, `session_table_schema()` describes
a table in one, and `reset_session()` empties it.

The CSV and Parquet plugins come with the package. For others, name their directory
in `plugin_paths`, as in `create_session(plugin_paths = c(default_plugin_paths(),
"path/to/plugins"))`, or in the environment variable `IBEX_LIBRARY_PATH`.

## R Markdown

`register_knitr_engines()` adds an `ibex` engine. Chunks with the same `session`
share their tables, and `assign` stores the result in an R variable:

````
```{r}
ibex::register_knitr_engines()
```

```{ibex, session="demo", quiet=TRUE}
import "csv";
let iris = csv::read("data/iris.csv");
```

```{ibex, session="demo", assign="summary"}
iris[select { avg_sepal = mean(Sepal_Length, default = null) }, by Species, order Species];
```

```{r}
library(ggplot2)
ggplot(summary, aes(Species, avg_sepal)) + geom_col()
```
````

`knitr_session("demo")` gives R chunks the same session.

## Data exchange

A `data.frame` is copied into Ibex. A nanoarrow array is shared without a copy where
Ibex stores its type the same way, and other Arrow objects are converted with
nanoarrow.

Nanoarrow inputs use `nanoarrow_pointer_export()` to create an independent,
thread-safe ownership lease. Ibex adopts that lease, not the caller's external
pointer, so the original R object remains valid and an Ibex session may retain
its buffers after the call returns. Results likewise own their buffers
independently of the session that produced them. Primitive Int64/Double, Bool,
Date/Timestamp, UTF-8, and dictionary-encoded UTF-8 categorical columns retain
their payload and validity buffers, including nullable slices; a mutation in
Ibex detaches the affected storage first.

Narrower integers (8/16/32-bit, signed or unsigned) are accepted and widened to
the Int64 Ibex stores, so an ordinary R `integer` column crosses the boundary.
Widening is a conversion, so those columns are copied rather than borrowed.
`uint64` is not accepted: it does not fit in an Int64.

An R `POSIXct` arrives as an Arrow timestamp in microseconds with an IANA zone
(`tsu:America/New_York`). Every Arrow timestamp resolution is accepted and
rescaled to the nanoseconds Ibex stores, and the zone is carried on the column
and re-emitted, so a `POSIXct` comes back in the zone it was handed over in
rather than relabelled UTC. The instant is exact in both directions: an Arrow
timestamp is UTC-relative whenever a zone is present. Only nanosecond input can
be adopted zero-copy — the other resolutions are rescaled into owned storage, so
a `POSIXct` column is copied rather than borrowed.

A `POSIXct` in a plain `data.frame` keeps its zone the same way. One without a
`tzone` takes the session's zone, which is the zone R prints it in.

The zone travels with the column through a query, and `resample` cuts on its
calendar: `resample 1d` over a New York column gives New York days. To cut on
UTC days instead, relabel the column first with `in_timezone(t, "UTC")`, or in R
with `attr(x$t, "tzone") <- "UTC"`.

Arrow C Data buffers are immutable while shared. The lease prevents R garbage
collection from releasing them and Ibex serializes cooperating query access,
but it cannot protect against native code that writes to the same allocation
outside either binding. Copy such writable foreign data to a `data.frame`
before binding it. Descriptor-only nanoarrow operations such as creating a
shallow slice do not mutate the shared buffers.

`NA` and `NaN` stay distinct. Ibex integers have 64 bits and come back as doubles,
which are exact up to 2^53; collecting a larger one warns. The compatibility matrix
has the [rules for types and missing
values](inst/dplyr-compatibility.md#types-and-missing-values).

## More

- [R guide on the website](https://ibexlang.org/r.html)
- [Benchmarks against data.table](https://ibexlang.org/r-benchmarks.html)
- [`examples/ribex_dplyr.R`](../../examples/ribex_dplyr.R), a script of dplyr
  pipelines, and [`examples/nycflights13`](../../examples/nycflights13), a project
  with its queries in an `.ibex` file
