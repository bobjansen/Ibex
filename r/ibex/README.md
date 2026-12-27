# ibex

Experimental pure-R bindings for Ibex.

The package also provides a lazy native dplyr backend:

```r
library(dplyr)
library(ibex)

query <- ibex_tbl(trades) |>
  filter(price > 10) |>
  mutate(notional = price * size) |>
  group_by(symbol) |>
  summarise(total = sum(notional), .groups = "drop") |>
  arrange(desc(total))

show_query(query)
result <- collect(query)
```

`ibex_tbl()` binds an in-memory source once and records supported verbs without
executing them. `show_query()` prints generated Ibex with captured scalar values
redacted, `compute()` materializes to another session binding, and `collect()`
returns a tibble. Unsupported calls follow the constructor's explicit
`fallback = "warn" | "error" | "collect"` policy; after fallback, the result is
an ordinary local tibble and never silently re-enters Ibex. See
`inst/dplyr-compatibility.md` for the exact native surface and semantic notes.

Grouped `mutate()` can combine columns with group reductions, and grouped
`filter()` evaluates aggregate predicates against the input to the whole verb.
Grouped and ungrouped filters also accept supported rank predicates. Native shifts
accept constant offsets and a supported column as `order_by` in `mutate()`.
`across()`, `if_any()` and `if_all()` run natively with function names, lambdas
of one argument and `list()`s of them.
`slice_head()` and `slice_tail()` select rows in encounter order within each
group, with dplyr's group ordering for both existing and per-call groups.
`slice_min()` and `slice_max()` run natively with a constant `n` and a column (or
`desc(column)`) to rank by, for ungrouped and `group_by()` data; `by =` replays locally.
`slice()` takes constant row numbers, and the set operations tables of the same
columns. Of tidyr, `drop_na()`, `replace_na()`, `fill()`, `unite()` and the plain form
of `pivot_longer()` are native.
Filtering joins and default `left_join()` accept equality `join_by()` conditions. If right-key uniqueness is unknown, the left join
checks its matched pairs for dplyr's multiplicity warning during
`collect()` or `compute()`. `relationship` and `unmatched = "error"` are validated
then too, with dplyr's errors. Mutating equality joins with an explicit
`relationship` accept
matching primitive or Categorical keys. Inner and left equality joins also support
`multiple = "first"` and `"last"` in the right input's encounter order.
Inner and left joins also support numeric and temporal inequalities and
directional `closest()` with all best-key ties. Eligible non-null integer,
Date, and timestamp keys use indexed as-of matching.
These native forms preserve encounter order and
grouping columns still present in the result. Each input can carry its own
scalar captures.

### Group, don't loop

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

The R bridge keeps `NA` distinct from `NaN`. Native numeric reductions use R's
zero for an empty sum and NaN for an empty mean. Floating-point minimum and
maximum use positive and negative infinity respectively when no values remain.
See the compatibility matrix for integer endpoints and missing-value rules.

Time-series plans stay lazy too. Promote a timestamp (or Date / integer-nanosecond)
column with `as_timeframe()`, use `window()` immediately before `mutate()` for
rolling values, and use `resample()` for fixed, epoch-aligned bars. `window()`
does not combine with `summarise()`:

```r
bars <- ibex_tbl(ticks, fallback = "error") |>
  as_timeframe(timestamp) |>
  resample("1m", open = dplyr::first(price), close = dplyr::last(price), .by = symbol)

rolling <- ibex_tbl(ticks, fallback = "error") |>
  as_timeframe(timestamp) |>
  window("5m") |>
  dplyr::mutate(mean_5m = rolling_mean(price))
```

The rolling helpers are `rolling_sum`, `rolling_mean`, `rolling_min`,
`rolling_max`, `rolling_count`, `rolling_median`, `rolling_std`, `rolling_ewma`,
`rolling_quantile`, `rolling_skew`, `rolling_kurtosis`, `rolling_first`, and
`rolling_last`; `window_start()` and `window_end()` expose the nominal bounds.

Current shape:
- Evaluation runs on the same engine as the `ibex` REPL, so the whole language
  works from R: `import`, `fn`, scalar and table `let` bindings, `print()`
  (its output goes to the R console), and resources.
- `eval_ibex()` evaluates an inline Ibex query.
- `eval_file()` evaluates a `.ibex` file.
- `create_session()`, `session_eval()`, and `session_eval_file()` keep every
  binding (tables, scalars, functions, imports) alive across calls. Tables and
  scalars passed with `tables =` / `scalars =` last for that one call.
- `plugin_paths` is where both plugins (`csv.so`) and `import` stubs
  (`csv.ibex`) are found.
- `register_knitr_engines()` adds a `{ibex}` knitr engine for R Markdown.
- `knitr_session(name)` returns the named engine-backed session for mixed R / Ibex notebooks.
- `tables = list(name = data.frame(...))` binds R tables into Ibex by copy.
- `tables = list(name = nanoarrow_array)` binds supported Arrow-backed tables
  zero-copy through the Arrow C Data Interface. Other Arrow-ish R objects are
  normalized through `nanoarrow` when possible.
- `scalars = list(x = 1L, flag = TRUE, day = as.Date(...), ts = as.POSIXct(...))`
  binds R scalars into Ibex by copy.
- results return as a `data.frame` by default for immediate `ggplot2` use;
  when the last statement is a scalar, it returns as a length-1 vector of that
  type (`session_eval(s, "1 + 1;")` is `2`, a null scalar is `NA`), and a call
  whose last statement produces no value returns invisible `NULL`
- `format = "nanoarrow"` returns the lower-level Arrow-backed nanoarrow array
- `session_table_schema()` inspects a resident table without evaluating a query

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

Install directly from GitHub (the configure step downloads and builds the
minimal Ibex runtime and bundled Parquet plugin; this needs CMake 3.26+, a
C++23 toolchain with `<format>`, `curl`, and `tar):

```r
remotes::install_github("bobjansen/Ibex", subdir = "r/ibex")
```

For development, an existing build tree can be reused:

```sh
IBEX_ROOT=/path/to/ibex \
IBEX_BUILD_DIR=/path/to/ibex/build-release \
R CMD INSTALL r/ibex
```

Example:

```r
library(ibex)
library(ggplot2)

df <- eval_ibex('Table { x = [1, 2, 3], y = [10.0, 20.0, 30.0] };')
ggplot(df, aes(x, y)) + geom_line()
```

Input binding example:

```r
base <- data.frame(x = c(10L, 20L))

out <- eval_ibex(
  'base[update { off = offset, when = day, tag = label }];',
  tables = list(base = base),
  scalars = list(
    offset = 7L,
    day = as.Date("2024-02-03"),
    label = "demo"
  )
)
```

Session example:

```r
sess <- create_session()
session_eval(sess, '
  import "csv";
  let train = csv::read("data/iris.csv");
')

summary <- session_eval(sess, '
  train[select { avg_sepal = mean(Sepal_Length, default = null) }, by Species];
')

ggplot(summary, aes(Species, avg_sepal)) + geom_col()
```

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

R Markdown engine example:

```r
library(ibex)
ibex::register_knitr_engines()
```

````
```{ibex, session="demo", quiet=TRUE}
import "csv";
let iris = csv::read("data/iris.csv");
```

```{ibex, session="demo", assign="summary"}
iris[select { avg_sepal = mean(Sepal_Length, default = null) }, by Species, order Species];
```

```{r}
ggplot(summary, aes(Species, avg_sepal)) + geom_col()
```
````

The bundled Parquet and CSV plugins are discovered automatically. For development or
custom plugin-backed queries, make sure the plugin path is discoverable:
- set `IBEX_BUILD_DIR`
- or set `IBEX_LIBRARY_PATH`
- or pass `plugin_paths = c(".../build-release/tools")`

Set `IBEX_R_BUILD_PARQUET=OFF` only when installing from source in a constrained
environment that does not need `ibex_read_parquet()`.

The bundled Parquet build uses two compiler jobs by default to avoid
oversubscribing build resources. Set `IBEX_R_PARALLEL` to a higher number when
memory allows.

On Windows, compilation defaults to a short directory under `LOCALAPPDATA` to
avoid the Windows path-length limit in Arrow's dependencies. Set
`IBEX_R_BUILD_ROOT` to override that location.
