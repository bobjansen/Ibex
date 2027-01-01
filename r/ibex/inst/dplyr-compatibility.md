# ibex dplyr compatibility

CI tests dplyr 1.1.0 and 1.2.1. The development lockfile uses 1.2.1.

This table lists what runs in Ibex on an `ibex_tbl`. “Fallback” means that R runs the expression or the verb with dplyr. By default its
result goes back to Ibex, as [described below](#what-r-runs). With `fallback = "warn"` or
`"collect"` it stays in R as a tibble, and dplyr runs the verbs after it too, with
or without a warning. `fallback = "error"` refuses.

| Area | Native contract | Falls back or errors |
|---|---|---|
| Sources | In-memory data frames, tibbles, nanoarrow-compatible tables, and local files via `ibex_read_parquet()` and `ibex_read_csv()`, which also take a folder or a pattern. `ibex_write_parquet()`, which can divide the rows over folders, and `ibex_write_csv()` write a result without collecting it | Other session-resident and plugin sources have no dplyr constructor |
| Time series | `as_timeframe(timestamp)` promotes Timestamp, Date, or Int64-nanosecond data; `window("5m")` applies to the next native `mutate()`; rolling helpers and `window_start()` / `window_end()` translate lazily; `resample("1m", close = last(price), .by = symbol)` produces fixed bars | A missing/nullable index, invalid duration, local evaluation of a rolling marker, resampling without a TimeFrame, or `window()` followed by `summarise()`, `count()` or `tally()` |
| `$`, `[[` | One column as a vector, by name or, with `[[`, by position. Each use runs the plan, so `collect()` first to read several. An unknown name gives `NULL` and a warning | Assigning a column, as in `t$y <- 1`, is an error: use `mutate()`. `[[` takes one column |
| `[` | `t["x"]`, `t[c(1, 3)]` and `t[, "x"]` select columns and stay lazy | Rows, as in `t[1:3, ]`, `drop = TRUE` and a column selected twice are errors |
| `select`, `rename`, `relocate` | tidyselect is resolved against the stored schema in R; non-syntactic names are quoted centrally | `where()` with a predicate that reads values, here and in `.by`, `.before` and `.after`. A column name containing the Ibex template marker `${` is rejected until the lexer can quote it unambiguously |
| `rename_with` | Runs the name function on the tidyselect-selected schema names and applies the rename lazily while preserving column order, grouping, and ordering | Invalid names or callback results are rejected by dplyr |
| `filter` | Arithmetic, comparison, `%in%` with an atomic, `Date` or `POSIXct` candidate vector, `&`, `|`, `!`, also of numbers, registered scalar functions, `between()`, `is.na()`, and `is.nan()`; aggregates and window functions with `.by` or existing groups | `.preserve = TRUE`, unknown/masked calls, R recycling, unsupported rank helpers, and unsupported captures |
| `filter_out` | With dplyr 1.2 or newer, lazily drops rows where all supplied conditions are true. False and missing predicates keep rows. Supports existing groups and `.by` | Same translation limits as `filter()` |
| `mutate`, `transmute` | Sequential fields, row-local registered expressions, captured length-one scalars; grouped aggregates broadcast with Ibex `by`; the window functions below; `lag()` and `lead()` with a constant non-negative offset and a scalar default of the column's type or a number that converts to it exactly, on numeric, logical, character, Date and `POSIXct` values; `order_by` on a numeric, logical, character, Date, or Timestamp column in a regular table. `mutate()` supports `.by`, all four `.keep` modes, and tidyselect placement of new columns with `.before` or `.after`. | Zero-column results, unknown/masked calls, arbitrary R closures, unsupported rank helpers, and ordered shifts with computed keys, TimeFrames, or grouping keys overwritten earlier in the verb |
| Window functions | `row_number()`, `min_rank()`, `dense_rank()`, `percent_rank()`, `cume_dist()` and `ntile()` of a column or an expression, or its `desc()`; base R's `rank()` with `na.last` and the ties `average`, `min`, `max` and `first`; `cumsum()`, `cumprod()`, `cummax()`, `cummin()`, `cummean()`, `cumany()` and `cumall()`; `consecutive_id()`; `cur_group_id()`; `1:n()`, `seq_along(x)` and `seq_len(n())`; `duplicated()`; `c(NA, diff(x))` and `c(0, diff(x))`; `scale(x)[, 1]` and `as.numeric(scale(x))`; `findInterval()` with constant breaks; `rev()`. In `mutate()` and `filter()`, inside other expressions and each other; `scale()` in `mutate()` only | In `summarise()` outside a reduction, except `cur_group_id()`; `desc()` of text, which R sorts by the locale; `rank()` of text; `cumsum()` and its kin and `rank()` of factors; `sort()` and `order()`, except to join text; other arguments of `scale()` and `findInterval()`; `lag()` with `order_by` inside another window function |
| Across columns | `rowSums()` and `rowMeans()` of one `across()`, `pick()` or `cbind()`, also as in `rowSums(is.na(across(x:z)))`; `pmin()` and `pmax()` with `na.rm`, up to eight columns; `max(x, y)`, `min(x, y)` and `sum(x, y)` | Matrices, constants in `cbind()`, and `apply()` |
| Factors | Sorting, ranking and grouping by level; `==` and `%in%` with text or a factor of the same levels, and `<` and its kin for ordered ones; `as.integer()`, `as.numeric()` and `as.character()`; `first()`, `last()`, `lag()`, `lead()`, `rev()`, `coalesce()`, `if_else()` and `case_when()`; `cut()` with the breaks themselves; `factor()` and `ordered()` with constant `levels`; without groups also `factor(x)`, `as.factor(x)`, `droplevels(x)` and `cut(x, 3)`, for which the plan so far runs once, on that column, to find the levels | Levels from the data by group, in a `summarise()`, of a column with NaN, without any value or with over 10,000 different ones, and of timestamps; `exclude`; `min()` and `max()` of factors; `levels()` and forcats |
| Text, base R | `paste()`, `paste0()`, `as.character()`, `nchar()`, `substr()`, `substring()`, `strrep()`, `chartr()`, `trimws()`, `startsWith()`, `endsWith()`, `grepl()`, `sub()`, `gsub()` and `regexpr()` with `fixed`, `perl` and `ignore.case`, `toupper()`, `tolower()`, and `sapply(strsplit(x, "-"), `[`, 1)`. Numbers, dates, timestamps and factors are read as text where R does so. `sprintf()` with one format of `%s`, `%d` and `%.2f`, and widths such as `%05d`; `formatC()` of integers, and of numbers with `format = "f"` and `digits` | `format()` of numbers, `big.mark`, and patterns as below |
| Text, stringr | `str_detect()`, `str_starts()`, `str_ends()`, `str_count()`, `str_locate(x, p)[, 1]`, `str_extract()`, `str_match(x, p)[, 2]`, `str_replace()`, `str_replace_all()`, `str_remove()`, `str_remove_all()` with `fixed()` or `regex(ignore_case = TRUE)`; `str_length()`, `str_sub()`, `str_pad()`, `str_trunc()`, `str_trim()`, `str_squish()`, `str_dup()`, `str_c()`, `str_glue()`, `str_split_i()` and `word()` at a plain separator, `str_to_upper()`, `str_to_lower()` and `str_to_title()` | Every other function, `coll()`, `boundary()`, another locale, functions as replacement, and patterns as below |
| Text as dates | `as.Date()` and `as.POSIXct()` with one `format` that names the year, month and day, and lubridate's `ymd()`, `mdy()`, `dmy()`, `ymd_hms()` and `ymd_hm()`. Without a format, R and lubridate find it in the texts. Ribex then asks once whether all texts of the column in the source have a usual form such as `2026-01-05` or `2026/1/5`, for lubridate also `20260105` and `2026.01.05`. Empty texts do not count, except for `as.POSIXct()`. A time before 1677 or after 2262 is `NA` | Times in another zone than UTC, which `tz = "UTC"` must name for `as.POSIXct()`; without a format, texts of other forms, a computed column, and one of a Parquet file; `tryFormats`, and formats with other directives |
| Parts of dates | `year()`, `month()`, `day()`, `mday()`, `wday()`, `yday()`, `hour()`, `minute()`, `second()`, `isoweek()` and `quarter()` of lubridate or data.table; lubridate's `week()`, `isoyear()`, `semester()`, `days_in_month()`, `leap_year()`, `month()` and `wday()` with `label = TRUE`, `am()`, `pm()`, `date()` and `as_date()`; `weekdays()`, `months()` and `quarters()`. All in the time zone of the column | Fiscal quarters, data.table's `week()`, and the clock of a date |
| `floor_date()`, `ceiling_date()` | Seconds up to years, and several of them, such as `"15 minutes"` or `"2 months"`; `week_start` and `change_on_boundary` | A date rounded to less than a day, seasons, several hours outside UTC, `round_date()`, and a ceiling of several units that do not divide the next larger one, such as `"5 months"` |
| Periods | A date or time plus or minus `years()`, `months()`, `weeks()`, `days()`, `hours()`, `minutes()`, `seconds()`, or a duration such as `dhours()`; `%m+%` and `%m-%` with months or years | A period that is a column of its own, a date moved by less than a day, sums of periods, and `%m+%` on a time outside UTC |
| Dates as text | `format(x, "%Y-%m")` and `strftime(x, "...")` with one format | `format(x)` without a format; week numbers `%U` and `%W`; names of months and days where R's language is not English |
| `make_date()`, `as.numeric(difftime(a, b, units = "mins"))`, and `as.numeric(a - b)` or `as.integer(a - b)` of dates | Whole numbers; two dates or two times | A `difftime` as a column, and one without units |
| Calls that use no column | Any call whose answer is one value, such as `as.Date("2026-01-10")`, `ymd_hms("2026-01-05 09:30:00")` or your own `limit(3)`: R evaluates it once | Calls that draw random numbers, give a warning, or look a name up, as `get("x")` does |
| Numbers | `abs()`, `sqrt()`, `exp()`, `expm1()`, `log()` with any base, `log2()`, `log10()`, `log1p()`, `sin()`, `cos()`, `tan()`, their inverses and hyperbolic forms, `atan2()`, `x^y`, `round()` and `signif()` to a number of digits, `ceiling()`, `floor()`, `trunc()`, `sign()`, `is.finite()`, `is.infinite()`, `near()` and `xor()` | Every other function, such as `bitwAnd()`, and those that draw random numbers |
| Casts | `as.integer()`, `as.numeric()`, `as.double()` and `as.logical()` of numbers, logicals and text, and to a number of dates and timestamps. Text that is not a number gives `NA`, without R's warning | `as.logical()` of factors, `as.character()` of decimals and timestamps |
| `na_if()`, `replace_na()`, `replace()` | `na_if()` with a value or a column of the same type; tidyr's `replace_na()` with one value; `replace(x, condition, value)` with one value | Factors, a value that does not convert to the column's type, and `replace()` by position |
| `case_match()`, `recode_values()`, `replace_values()`, `replace_when()`, `recode()` | Constants on the left of each formula, and on the right what `case_when()` takes. `recode()` of a text column, with `.default` and `.missing` | `.ptype`, `from` and `to`, factors, `recode()` of numbers, and values compared with those of another type |
| `if_else()` | A logical condition for each row, such as `x > mean(x)`, with compatible numeric, logical, character, factor, Date or `POSIXct` branches. Branches may be scalars or row expressions, and an optional `missing` branch handles a missing condition. | Explicit `ptype` or `size`, incompatible or other classed branches, mixed Date and `POSIXct` branches, and column branches with a scalar condition |
| `case_when()` | Conditions on columns, `TRUE` and `.default`, with values that go together as in `if_else()`. A missing condition does not match | `.ptype` and `.size`, a scalar condition other than `TRUE` |
| `ifelse()` | As `if_else()` without `missing`. Date and `POSIXct` branches become numbers, as in R: days and seconds since 1970 | A date beside a timestamp; branches of different types, other than integer with decimal; a condition that is not logical; column branches with a scalar condition |
| `data.table::fifelse()` | As `if_else()`, with `na` for `missing`. A timestamp takes the time zone of the first branch that is not a plain `NA` | As `if_else()`, and a date beside a timestamp, which is an error in data.table |
| `across()`, `pick()` | In `mutate()`, `transmute()`, `summarise()`, `resample()`, `group_by()`, `count()`, `arrange()` and `distinct()`: any selection by name, position or type, `.names`, and as `.fns` nothing, as in `pick()`, a function name, a lambda, or a `list()` of them written in the call. Each column's expression has the limits of the verb. | `where()` with a predicate that reads values (`where(anyNA)`), a list of functions held in a variable, `across()` or `pick()` with a name, `.unpack`, `cur_column()`, and use inside another call |
| `if_any()`, `if_all()` | Wherever a logical expression is native, with the same selections and functions | A selection of no columns, whose result depends on the dplyr version, and predicates that are not logical |
| `group_by`, `ungroup` | Existing columns, `.add`, and `.drop = TRUE`. Supported computed keys are evaluated sequentially on the ungrouped input and added as columns in the lazy plan. | Grouping expressions outside native `mutate()` support and `.drop = FALSE` |
| `summarise` | `sum`, `mean`, `min`, `max`, `median`, `sd`, `var`, `cor`, `cov`, `quantile` with one probability, `IQR`, `weighted.mean`, `any`, `all`, `n`, `n_distinct`, `length(x)`, `length(unique(x))` and `diff(range(x))`, `range(x)[2]` and `anyNA(x)`, where a missing value counts as one unless `na.rm = TRUE`; `first`, `last` and `nth`, also with `order_by`; `x[1]`, `x[n()]` and `x[which.max(y)]`; `prod()` and `mad()`, with its `constant`; `cur_group_id()`; `n_distinct()` of several columns; `cor()` with `use`; `paste()`, `paste0()` and `str_c()` with `collapse`, `toString()` and `str_flatten()`, also of `unique(x)`, `sort(x)`, `sort(unique(x))` and `x[order(y)]`; the reductions of `x[condition]`, `head(x, 3)`, `na.omit(x)` and `diff(x)`; reductions of what is computed for each row first, as in `mean(abs(x - mean(x)))`, `max(cumsum(x))` and `sum(x > lag(x))`; expressions of these, `if_else()` and `case_when()` included, which may read an earlier field; `.groups = "drop"`, `"drop_last"`, or `"keep"`; `.by` | Summaries of more or fewer than one row, `center`, `low` and `high` of `mad()`, `last` of `str_flatten()`, a reduction of an earlier field, joining text in two orders or in sorted order beside `first()`, `last()` or unsorted text, and with a time index `nth`, `order_by`, `prod`, `mad`, `cur_group_id`, joining `unique(x)` or sorted text, and reductions of what is computed first |
| `arrange` | Columns and anything that `mutate()` computes from all rows, each also inside `desc()`; `.by_group`. `NaN` goes last with `NA` | Masked `desc()`, and the limits of `mutate()` |
| `slice` | Constant row numbers in increasing order, negative ones, and `n()`, for each group or with `.by` | Row numbers computed from columns, repeated or in another order, `.preserve = TRUE`, and the limits of `slice_head` for groups |
| `slice_min`, `slice_max` | Constant `n`, a column or anything that `mutate()` computes for each row, also inside `desc()`, with or without ties, and `na_rm` | `prop`, `by`, and the limits of `mutate()` |
| `slice_head`, `slice_tail`, `head`, `tail` | Constant non-negative `n`. `head()` and `tail()` count rows of the whole table, as in dplyr, whatever its groups. The two slice verbs support existing groups in key order and per-call `by` groups in first-seen order | `prop`, negative counts and grouped TimeFrames |
| `slice_sample`, `sample_n`, `sample_frac` | A constant size, with `replace`, weights that `mutate()` can compute, and groups. R draws the row numbers as dplyr does, so `set.seed()` gives the same rows for input in the same order. For that Ibex counts the rows at once, or collects the weights; the sampled rows stay in Ibex, and are the same each time the plan runs. `options(ibex.sampling = "ibex")` lets Ibex draw them, see below | A `size` computed from the group, as `n()`, and `group_by()` with a factor whose levels are not known, as of text in a Parquet file, where `by` is native |
| `distinct` | Columns by name, `.data` pronoun, `across()` or `pick()`, and computed or renamed ones, after any grouping columns; all columns by default; `.keep_all = TRUE` | The limits of `mutate()` |
| `reframe` | Expressions that give one row for each group, as in `summarise()` | Every other expression, such as `range(x)` |
| `count`, `tally` | Lower to native grouping, aggregate, and optional ordering | Same restrictions as `group_by`, `summarise`, and `arrange` |
| `add_count`, `add_tally` | Add row counts or sums of supported numeric weights to each row. `add_count()` supports existing and computed columns for temporary grouping. `sort = TRUE` orders counts descending. Native `add_tally()` requires dplyr 1.2 or newer. | Expressions outside native `group_by()` or `mutate()` support |
| joins | `inner_join`, `left_join`, `right_join` and `full_join` with character `by` keys or equality-only `join_by()`, same-named or mapped (`by = c(a = "b")`), an integer key against a decimal one included, `keep = TRUE`, otherwise-default join options, and either `na_matches`; a local right data frame is bound into the left session; scalar captures on either input survive the join | Multiplicity options, without `keep = TRUE` a mapped key whose name also occurs in the other input, and `nest_join`, which needs a list column Ibex has no representation for |
| default `left_join()` with `join_by()` | Equality keys of matching Int64, Float64, Bool, String, Categorical, Date, or Timestamp types. Duplicate matches are checked at execution. | Other key coercion, unsupported join options, and suffixes that require repeated name repair |
| ordered mutating joins | `inner_join`, `left_join`, `right_join` and `full_join` with an explicit `relationship`, `multiple = "all"`, and equality-only `join_by()` or character keys of matching Int64, Float64, Bool, String, Categorical, Date, or Timestamp types | Pair selection, other key coercion, and suffixes that require repeated name repair |
| validated joins | `relationship = "one-to-one"`, `"one-to-many"` or `"many-to-one"` on every mutating join above and below, and `unmatched = "error"` on equality joins, for either input of an `inner_join()`. A broken promise raises dplyr's error from `collect()` or `compute()`, whatever verbs follow the join | `unmatched` on inequality and rolling joins, and for the right input together with `multiple = "first"` or `"last"` |
| single-match inner and left joins | Explicit equality keys with `multiple = "first"` or `"last"` and any relationship | Match selection in right and full joins, and the same key and suffix restrictions as ordered mutating joins |
| inequality and rolling joins | `inner_join()` and `left_join()` with `join_by()` comparisons on numeric, Date, or Timestamp inequality keys, optional equality terms, and at most one directional `closest()` alongside equality terms | Other join kinds, key coercion, explicit `keep`, single-match options, and suffixes that require repeated name repair |
| `cross_join` | The Cartesian product, with `suffix`; it takes no `by` or `na_matches`, and every name both inputs hold is a collision, since no key folds two columns into one | `copy = TRUE`, and a collision under an empty suffix |
| filtering joins | `semi_join` and `anti_join` with character keys or equality-only `join_by()` and the same `na_matches` rules; they return the left columns unchanged and keep the input's grouping, since no column can be renamed or gain nulls | `copy = TRUE` and the key restrictions above, with mapped keys allowed even when the name occurs in the other input |
| set operations | `union`, `union_all`, `intersect`, `setdiff` and `symdiff` of tables with the same columns, in any order; factors get the levels of both | `setequal`, ordered factors of different levels, columns of different types or time zones, and a TimeFrame |
| tidyr | `drop_na()`; `replace_na()` with a list; `fill()` in every direction, by group; `unite()` of columns that `paste()` joins; `pivot_longer()` of columns of one type, or integers with decimals, with `names_to`, `values_to` and `values_drop_na`; `expand()` and `complete()` of columns, `nesting()` of columns and other values with a name, with `fill`. A value that needs the data, such as `full_seq(day, 1)` or `seq(min(day), max(day), by = "day")`, collects the columns it uses at once. They sort text as `arrange()` does, where tidyr follows the language of the session. `pivot_wider()` where each cell has one value, also with several `names_from` or `values_from`, with `names_prefix`, `names_sep`, `names_glue`, `names_sort`, and `values_fill` where no value is `NA`. The new names are in the data, so it asks for those at once. `gather()` and `spread()` under the same limits. `separate()` at a regular expression or at positions, and `extract()`; for its warnings, and for a pattern that is no plain text, `separate()` asks for the data at once. `uncount()` and `separate_rows()`, which ask at once how often each row comes | `values_fn` and the arguments of `pivot_wider()` that expand or report columns, `explicit = FALSE` and grouped tables in `expand()` and `complete()`, factors in `replace_na()` and `pivot_longer()`, the other arguments of `pivot_longer()`, `convert = TRUE`, `spread(drop = FALSE)` and a missing `key`, `unite(na.rm = TRUE)`, `separate()` at positions from the end, patterns that Ibex may read in another way than R, a TimeFrame in `uncount()` and `separate_rows()`, and columns that are not text in `separate_rows()` |
| `rows_*()` | `rows_update()`, `rows_patch()`, `rows_upsert()`, `rows_delete()`, `rows_append()`, and `rows_insert()`. A key of `y` that `x` lacks, or for `rows_insert()` has already, is an error from `collect()` | Keys that repeat in `y`, columns of other types, `copy` and `in_place` |
| other verbs | `group_keys()`, `group_size()` and `n_groups()` of a grouped table, which ask at once and give their answer in R | `rowwise`, `do`, `group_split`, `group_map`, `group_modify`, `group_data` and `group_indices` |

Some functions of dplyr and tidyr take data frames only, and stop with an error
for an `ibex_tbl`: `bind_rows()`, for which `union_all()` is the native form,
`bind_cols()`, `separate_wider_*()` and `separate_longer_*()`. So do the verbs that
make a list column, such as `nest()` and `nest_by()`. Call `collect()` first.

## Types and missing values

R integer and `bit64::integer64` both map to Ibex `Int64`; double, logical,
character, factor/categorical, `Date`, and `POSIXct` use the existing
ibex/Arrow bridge.

A `factor` binds as Ibex `Categorical` and collects back as a `factor`: the
Arrow bridge carries a dictionary array in both directions, so the codes and
levels survive the round trip rather than being decoded to one R string per
row. A `character` column binds as Ibex `String` and collects back as
`character`.

`ibex_tbl(categorical_strings = TRUE)` binds `character` columns as
`Categorical` instead. Grouping, `distinct()` and sorting then compare dense
integer codes rather than hashing text per row, which on 8M rows over 252
distinct symbols is 3ms against 100ms; the encoding itself is free, because R
interns strings and the codes come from pointer identity. The cost is on the
way back — those columns collect as factors, and a result that returns most of
its rows pays to rebuild them — so it is off by default and worth turning on
for grouping and sorting workloads.

`as.Date(x)` on a `POSIXct` or `Date` column translates to Ibex's `Date()`
cast, which truncates an instant to the calendar day containing it on **UTC** —
the same boundary `as.Date.POSIXct` uses, since its own `tz` default is
`"UTC"`. `as.Date(x, tz = "America/New_York")` cuts days there, as `date(x)`
does in the zone of the column. For columns of text, see “Text as dates” above.

Two answers differ in the hour that a clock repeats in autumn. `ceiling_date()`
of a rounded time in it may give the other of the two moments with the same
reading, and `floor_date()` does so in Lord Howe, where the clock moves by half
an hour. The names of `days_in_month()` are dropped.

A `POSIXct` value comes back as the number it went in as, to the nanosecond.
A `POSIXct` column keeps its `tzone`. One without a zone takes the session's,
which is the zone R prints it in, and a zone name Ibex does not know is read as
UTC. `resample()` cuts on the calendar of the index's zone, so `resample("1d")`
gives local days while `as.Date()` still gives UTC ones. Aggregates that
keep a timestamp, such as `summarise(max(p))` or a rolling `max(p)`, keep its
zone. A captured `POSIXct` value brings its own, by the same rule as a column's.
Where an expression combines several, the first one decides, as in dplyr:
`pmax(start, p)` takes the zone of `start` and `pmax(p, start)` that of `p`.
`if_else()` reads its branches as `true`, `false`, `missing`, and there, as in
`coalesce()`, a captured value without a zone gives way to one that has one. A
date beside a timestamp in either, or as the default of a shift of one, is
midnight in the timestamp's zone, or the first instant of its day where the
clocks skipped midnight. A date column beyond the range of an Ibex timestamp
(1677 to 2262) is an error on collection. A timestamp serves as the default for
a date if it is midnight in its own zone.
`between()` reads dates and timestamps the same way. The operators `<`, `==` and
so on, and `pmin()` and `pmax()`, do not: R warns and compares days with seconds,
so they are left to local dplyr.
A single text beside such an operator is read by R's own rules: as a date next to
a date, and next to a timestamp as a time in the session's zone, not the
column's. A text column uses local dplyr.
`%in%` takes a vector of dates or timestamps. As in R, a date matches by the text
it prints as, so also in `d %in% "2024-03-10"`, a timestamp by its instant in
whatever zone, and a date never matches a timestamp. `%in%` between a timestamp
and text or numbers uses local dplyr.

Int64 comes back to R as a double, because R has no 64-bit integer vector.
That widening is not undone when the values would fit in an `integer()`: a
column's R type is taken from the schema, never from its contents, so
filtering out one large row cannot change it. A double holds every integer up
to 2^53 exactly and only some beyond, so collecting a column with a value at
or past that bound warns and names the column. Values that need to survive
intact should be carried with `bit64::integer64`, which binds as `Int64`
exactly. The schema endpoint
reports nullability, categorical encoding, time zone, ordering, and time-index
metadata. Operator metadata propagation remains the authority after execution.

Ibex null is the native representation of R `NA`. IEEE `NaN` remains a present
floating-point value. Ribex translates `is.na(x)` to match both, and
`is.nan(x)` to match only `NaN` and return false for `NA`. A filter using
`!is.na(x)` still proves that the retained values of `x` are non-null.
A comparison or `between()` with a `NaN` is `NA`, as in R. `pmax()` and `pmin()`
are missing where any argument is, and the last missing argument decides
between `NA` and `NaN`; `na.rm = TRUE` is not native. `coalesce()` passes over a
`NaN`, and is `NA` where nothing is left; integers, doubles and logicals mix, as
in R, and a factor with text gives text.
`cumsum()`, `cumprod()`, `cummax()`, `cummin()` and `cummean()` are `NA` from the
first `NA` on and `NaN` from the first `NaN` on; after both, `NA`.
The integers of `cumsum()` are 64-bit, so a sum past R's integer range is a number and not
`NA`.
`%/%` and `%%` round toward minus infinity, as in R. Of two integers or
logicals they give `NA` for a zero divisor.
Native `%in%` returns only true or false. A candidate `NA` matches a null
cell, and a candidate `NaN` matches a floating-point NaN. Numeric and logical
values can be compared together. Membership requiring coercion between
numeric and text values uses dplyr fallback.

`na_matches = "na"`, dplyr's default, maps to Ibex's `nulls equal`, which
matches null keys to each other. dplyr also matches `NaN` to `NaN`, though not
to `NA`, and to Ibex a `NaN` equals nothing. That matters only where both sides
hold one. Ribex checks this once for each column of a table in the session, not
for a file or a computed key. Where it cannot rule it out, the join is on the
key with null for `NaN` and on whether it was `NaN`, and the key gets its `NaN`
back afterwards.

A mapped key (`by = c(a = "b")`) is where the two column models differ rather
than agree. Ibex keeps both halves of the pair, because for an unmatched row
they hold different things; dplyr reports one column under the left name. The
backend reconciles this by projecting the right key away — and, for the kinds
that emit rows with no left side, by merging with `coalesce()` first, so a
`right_join`'s key carries the right value exactly where dplyr's does. The one
shape that falls back is a mapped key whose name also occurs in the other
input: Ibex reads that as a collision and suffixes it, while dplyr, which
drops the right key outright, has nothing to resolve and leaves both names
alone.

`.by` and `group_by()` lower to the same Ibex `by` clause and differ only in
what survives the call: `.by` leaves the result ungrouped, so there is no
`.groups` to honour and no trailing key to drop. Its three misuses — `.by` on
an already-grouped table, `.by` together with `.groups`, and renaming inside
`.by` — raise dplyr's own errors rather than falling back, since each is a
mistake in the call and not a limit of the translation. On `filter()` the
groups matter only to a predicate with an aggregate or a window function in it;
any other asks the same question of a row whatever group the row is in.

The groups come in the order of dplyr. Under `group_by()`, and so from `count()`,
they are sorted by their keys: text as in the C locale, factors by level, and `NaN`
and then `NA` last. A field with the name of such a key is left to R. Under `.by` they come in order of first appearance.

A captured scalar — an R value that reached the plan through the scalar
registry — is carried across a join, so a `filter(x > threshold)` before an
`inner_join()` stays native. Both inputs are evaluated in one scalar environment.
Independent captures receive distinct rendered names, and a shared capture
keeps one binding when the same plan is reused. Display redacts values only
at scalar references.

Ibex aggregates skip nulls. Without `na.rm = TRUE`, a native `sum()`, `mean()`,
`min()` or `max()` of a nullable input also counts its nulls and is `NA` where
there are any. `NA` wins over `NaN`, where R's `sum()` and `mean()` let their
order decide. `first()` and `last()` need `na_rm = TRUE` for a nullable input.

Whether an input *is* nullable is decided by Ibex, not by the backend: each verb
hands the plan it has built to the core's schema inference and takes the answer
back. So a column the plan proves null-free needs no such count, and the proofs are
the core's — a `filter` proves the columns its predicate had to read (`x > 0`
and `!is.na(x)` alike, since a null predicate drops its row just as a false one
does), an inner join proves its key columns, and a left join withdraws every
proof on its right side. The key column a join folds is the interesting one:
it holds a value from whichever side turned up, so it keeps its proof exactly
when every side whose unmatched rows survive has one — both for `full_join`,
only the right for `right_join`, only the left for `left_join`. The filtering
joins answer the same question from opposite ends: under `na_matches =
"never"` a null key matches nothing, so `semi_join` — which keeps the rows
that matched — proves its key, while `anti_join` keeps exactly the rows that
did not and cannot. A plan the core cannot describe falls back to assuming
every column nullable, which only ever costs native execution.

Base R, `perl = TRUE`, stringr and Ibex each have their own regular expressions.
Ribex rewrites a pattern so that Ibex finds what the dialect at hand finds:
characters, `.`, classes such as `[a-z_]`, `\\w`, `\\s`, `\\d` and
`[[:alpha:]]`, `^`, `$`, `|`, groups and repeats, lazy ones too in stringr and
with `perl = TRUE`. A replacement may refer to a group, as in `"\\2 \\1"`.
Where Ribex cannot be sure of the same matches it uses local dplyr: for look-around
and references inside a pattern, for `\\b` in most places, for a replacement
where the pattern can match nothing, and in base R for a replacement where the
pattern leaves more than one way to match. With `fixed` any text will do.

A number becomes the text R gives it, with up to 15 digits. For fewer than one in a
hundred numbers with 15 digits or more, mostly between 1e-12 and 1e-9, R's own last
digit is one off, and Ibex gives the nearest one.

A comparison of text with a number, for which R turns the number into text, uses
local dplyr. So does a reduction of a constant, as in `sum(1)`.

Arithmetic reads a logical as zero and one. A date plus or minus a whole number
of days is a date; the count may be an integer column or a captured number such
as the `30` in `placed + 30`. A timestamp likewise moves by seconds, as in
`sent + 5 * 60`: an integer column, or a captured number, which may be
fractional. The result keeps the column's time zone. A difference of two dates
is native when it is compared with a number, as in `shipped - placed > 7`, or turned
into one, as in `as.integer(shipped - placed)`. Kept as a column it is a
`difftime` in R, so it uses local dplyr, as does any difference of timestamps,
whose unit R picks from the data.

With `na.rm = TRUE`, floating-point reductions translate NaN to null before
aggregating. An empty or all-missing `sum()` is zero, and `mean()` uses NaN.
`quantile()` drops the names R gives its result, such as `50%`. Between minus
infinity and a number it gives `NaN`, where R gives minus infinity.
`sum()`, `mean()`, `min()`, `max()` and `sd()` read a logical as zero and one,
so `sum(x > 1)` stays native. Without `na.rm = TRUE`, a missing value or a `NaN` makes `sd()` `NA`. `median()` of a logical, and `sum()`, `mean()`,
`median()` and `sd()` of text, dates or timestamps, use local dplyr. `cor()` of
two numeric columns is missing when either has a missing value, as with R's
default `use = "everything"`; its other arguments use local dplyr.
Floating-point `min()` and `max()` return the corresponding infinity when no
values remain. So do those of integers and logicals, which are therefore doubles,
exact to 2^53, unless the input is known to have a value: a column without
missing values has one in every group. Compared with an integer, as in
`filter(id == max(id, na.rm = TRUE))`, they are exact at any size. An
extremum of dates or timestamps with no value left is `NA`; R stores an infinite
date, which it prints as `NA`. Comparisons with one follow R, as in
`day > max(shipped, na.rm = TRUE)`, and arithmetic on one, or passing it to another
function such as `pmax()` or `is.na()`, uses local dplyr. Once stored in a column
it is an ordinary `NA`, and a later comparison with that column is `NA` too.
An extremum of text with no value left is `NA`, as in R; one of a factor that might
have none uses local dplyr. Ibex orders text by its bytes, in `min()`, `max()` and
comparisons, as `arrange()` does and as R does in the C locale: `"B"` comes before
`"a"`, where R in most other locales puts it after. `first()` and `last()` accept a supported scalar `default` and
`na_rm = TRUE`. Without it a missing value at the start or end is the result, and a
`default` beside a column that may have one is native only in groups. Ibex's
rolling helpers use a null default for partial rolling statistics.

Ibex does not implement R vector recycling. Only columns and supported
length-one scalar captures are translated. A captured `NA` is a null of its
type, and a plain `NA`, as in R, takes the type of what it is combined with; a
captured `NaN` is not translated. Captured values cross through the
scalar registry and appear as typed, redacted placeholders in `show_query()`;
their values are never interpolated into source.

## Your own functions

A call to a function written in R runs in Ibex if the body of the function would:
Ibex writes the body out in place of the call. That goes for functions of your
own and of packages, in every verb and in `across()`.

- The body is one expression, or assignments to local variables followed by one.
  Calls to other such functions, defaults, `...`, and functions passed as an
  argument work.
- What the body does has the limits of the verb. `(v - mean(v)) / sd(v)` runs in
  Ibex, and `max(v - min(v))` does not, inside a function or out of it.
- As in R, the body does not see the columns, only its arguments and the
  environment of the function.
- `if`, loops, `stopifnot()`, functions that look at how they were called
  (`substitute()`, `match.arg()`, `missing()`), S3 generics, and code in C such as
  `dnorm()` are left to R, as `fallback` says. So are a variable that is
  assigned but not used, and a default that uses a variable the body assigns.
- `sapply()`, `purrr::map()`, `group_modify()` and `do()` call their function from
  R, and so run there.

With `fallback = "error"` the message names the part of the function that is in
the way.

## What R runs

By default, `fallback = "r"`, the verbs `mutate()`, `transmute()`, `filter()` and
`summarise()` run an expression that is not native in dplyr, on the columns it reads,
and put the result back in the Ibex table. dplyr evaluates it, so groups, recycling and random numbers
are those of dplyr. The other fields of a `mutate()` and the other predicates of a
`filter()` stay native, and so do those of a `summarise()`: Ibex and R each compute
their fields, and the groups are matched. A field goes to R with the earlier fields that
it reads, and a `summarise()` goes to dplyr as a whole if a name is used twice or a key is
overwritten. What `arrange()`, `group_by()`, `count()`, `add_count()`, `distinct()`,
`slice_min()` and `slice_max()` sort or group by comes from R in the same way, and the
verb itself is native. `reframe()` runs in dplyr, on the columns that it reads. A
message names each expression that R runs, once per session.

dplyr runs the whole verb on the whole table, and the result goes back to Ibex, if
the verb is not native, as with `group_modify()`; if a new column does not fit in
Ibex, or replaces a grouping column or a time index; and with `.keep = "used"` or `"unused"`.
A table that Ibex cannot hold stays in R as a tibble, with a warning, and dplyr runs
the verbs after it: one that is rowwise, or has a list, a `difftime`, or a date with a
part of a day. A TimeFrame that dplyr ran a whole verb on is a plain table, which
`as_timeframe()` promotes again. After `window()` R runs nothing, and the verb stops.

An expression that can read columns without naming them, such as one with `pick()`
or `get()`, gets all columns. A function in C code that looks up a column by itself
is not noticed.

## Sampling

With `options(ibex.sampling = "ibex")`, Ibex draws the rows of `slice_sample()`,
`sample_n()` and `sample_frac()` itself. That is faster, most of all with weights. The sizes and the chance of each row are those of dplyr, but the rows are
others than dplyr takes from the same seed. `set.seed()` repeats a sample, for the
same version of Ibex and input in the same order. The verb runs the plan at once
and keeps the sample in Ibex, and it restarts the random numbers of Ibex as
`seed_rng()` does. With `replace = TRUE` R draws the rows either way.

## Ordering, grouping, and lifecycle

Explicit many-to-many equality joins preserve the left input's encounter order
and the right input's encounter order within each left row. Right and full joins
append unmatched right rows in encounter order. In every mutating join,
grouping survives for original left grouping names that still appear after
suffixing and key projection. A join returns a regular table even when its
input is a TimeFrame, so call `as_timeframe()` again before `window()` or
`resample()`. The same goes for `summarise()`, and for projections that leave
out the index. Renaming it with `rename()` or `select()` keeps it under the new
name. A `mutate()` that overwrites the index uses local dplyr.
Default `left_join()` with equality `join_by()` preserves left encounter order
and the right order within each left row. A proof of right-key uniqueness can
use a local data frame supplied directly, at most one right row, or a supported
lazy operation such as `distinct()` on the keys. When a check is needed,
Ribex materializes the ordered join once, reads its matched row positions in
the native session, and reuses the result for downstream verbs. `collect()`
and `compute()` emit the corresponding dplyr warning even if a later verb
discards the matching rows. One execution checks a reused join branch once.
The same check covers `inner_join()`, `left_join()`, `right_join()` and
`full_join()` with character or natural keys. These keep the join's own row
order: only the row positions are sorted for the scan. As in dplyr, a join
called from package code does not warn, and is not checked. An explicit
`relationship = "many-to-many"` skips the check.
Any other `relationship`, and `unmatched = "error"`, are checked the same way,
from wherever the join is called: dplyr raises at the join, and Ribex when the
plan runs. To see the rows that `unmatched` asks about, the join runs as one that
keeps them, and drops them after the check. A key known to be unique needs no
check.
Dplyr 1.1.0 uses its older multiple-match warning. Newer releases warn when
both sides have rows that match multiple rows. For inner and left equality
joins, `multiple = "first"` or `"last"` selects one right row per matching left
row in the right input's current encounter order. Left joins keep unmatched
left rows.

A rolling `closest()` join keeps every eligible right row at the best key,
in right encounter order. The adapter uses `ties all` with the indexed as-of
operator for eligible non-null Int64, Date, and Timestamp keys. It sorts
private time columns and restores encounter order using saved row positions.
Float64 and potentially nullable time keys use the native predicate path
and keep every pair ranked first. That search can be quadratic in the input
sizes.

Factor keys match by their text, whatever the levels of either side. As in dplyr,
the key column has the levels of the left table, then those the right adds.
Ordered factors join natively only where their levels are the same.

An in-memory source starts with observable encounter order. Filters and
row-local updates preserve it, projections retain it only while every ordering
key survives, and aggregation/distinct/grouped update discard it. `arrange()`
establishes an explicit ordering. `slice_head()` without `arrange()` uses the
current encounter order, as it does for an in-memory dplyr input.

`ibex_tbl` plans are immutable R descriptions: branching a source does not
mutate either branch. `compute()` materializes to a fresh binding in the same
session without transferring values to R. `collect()` returns a tibble and
reapplies current grouping metadata. Resetting the owning session changes its
generation and invalidates every dependent lazy table with a dedicated error.

`ibex_tbl()` binds into one shared per-R-session default, `ibex_default_session()`,
because tables can only be combined natively when they live in the same
session: a fresh session per table would make even
`inner_join(ibex_tbl(a), ibex_tbl(b))` fall back to local dplyr. Bindings in
it live as long as the R session, so `ibex_reset_default_session()` discards
them, and an explicit `session =` argument opts out.

Ibex never calls an R function on the rows of a table. A call to one of your own
functions that uses a column falls back to local dplyr.
