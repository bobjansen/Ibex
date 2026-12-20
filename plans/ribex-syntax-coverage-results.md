# Ribex syntax coverage results

Baseline core and package source came from `ce98740d`. The two original
installed-test errors were the rolling mean translation without a default and a
raw test that expected nullable `max()` to work without a default. The baseline
was rebuilt before running either probe. The corresponding tests now exercise
an explicit null default.

## Raw evaluation

The R inputs and exact expected values are in the
[session fixtures](../r/ibex/tests/testthat/test-session-syntax-coverage.R).
The core column uses interpreter/transpiler parity cases where available.
Cross-call execution, effects, and recovery are exercised in the REPL and R
session suites.

| Input and expected result | Core REPL | R session | dplyr equivalent |
|---|---|---|---|
| A host double column satisfies `{ x: Float64? }`. Ascribing `{ x: Float64 }` rejects a null row. Empty and all-null inputs produce zero for `sum`, typed null for `sum_or_null`, and 9 for the stated mean default. `Float64(NULL)` is a length-one R double NA, and a failed string-to-double cast uses its explicit default. | Ascriptions and defaults execute. See `typed_null_literal` and `aggregate_default_empty`. | End to end through data.frame and nanoarrow. File and one-shot smoke tests use the same path. | R sentinel translations cover supported reductions. Ascriptions and typed nulls are raw syntax. |
| A poisoned update cell is filtered or projected away. An undemanded panic default stays dormant. Demanding the poisoned cell errors, after which the binding remains usable. | Works. See `panic_default` and the REPL poison tests. | End to end. | Raw syntax. |
| Sequential fields read their predecessors. A guard-false tuple or merge update keeps the existing value and leaves a new column null. Grouped guarded sum and shifts still read rejected input rows. | Works. See `guarded_tuple_update`, `guarded_merge_update`, and `guarded_update_by`. | End to end for session-resident and R-bound tables. | Grouped staged mutate for reductions and shifts. Guarded tuple and merge updates are raw syntax. |
| Rank ties survive according to the original input, even with an adjacent rejecting predicate. Duration windows and shifts see the prescribed frame. | Works. See `filter_rank`, `lag_default_filter`, and `guarded_window_update`. | End to end, including a shift inside a function defined in a prior call. | Grouped and ungrouped rank filters and shifts with optional column `order_by` in mutate. The existing rolling helpers support TimeFrame windows. |
| Null-equating left join matches the host null key. Ordered `take first` and `take last` select the respective match and retain an unmatched row. `expect n:1` rejects duplicates before take. Correlated `exists` and scalar subqueries resolve session names. | Works. See `join_expect`, `join_take`, and `exists_subquery`. | End to end. | Equality `join_by()` in filtering joins. Mutating join options continue through fallback. |
| An invalid CSV write argument raises a diagnostic before creating its destination. A subsequent valid call writes the file. | Works with the CSV plugin. The core suite separately covers whole-script preflight with a registered effect. | End to end with external CSV. On the separate statement path an earlier CSV write can precede a later failing query. | Raw import and effect. |
| Zero-column frame and `tail 2` preserve logical height. | Works on native `Table(n)`. | Baseline Arrow import lost the count. The bridge now preserves height for data.frame and nanoarrow inputs. | Native ungrouped tail, including zero columns. |
| Write a nullable column through `parquet` and collect a filtered lazy source. | Works with an external Parquet plugin. | End to end with external Parquet. Plugin unavailable in minimal packaged and Parquet-free CI installs unless supplied separately. | `ibex_read_parquet()`. |

R table results cross the Arrow C Data interface. Scalars with a supported
Ibex scalar kind cross as one-cell arrays, and series results cross as
one-column tables. Int64 collection uses doubles and warns about possible loss
of precision. Decimal collection also uses nanoarrow's R representation. A
live resource handle is session state and has no corresponding R table or
scalar result.

Checkout installs discover external `*.ibex` stubs and native plugins from
`IBEX_BUILD_DIR/tools`, `IBEX_PLUGIN_PATHS`, or `IBEX_LIBRARY_PATH`. The CI
matrix requires the CSV module. The package's default configure stages Parquet
and its dependencies. The minimal packaged path with
`IBEX_R_BUILD_PARQUET=OFF` relies on external plugins.

## dplyr pilot

The [pinned 1.1.4 cases](../r/ibex/tests/dplyr-1.1.4.md) start with a local
dplyr oracle. The baseline passed the required row-local filter, sequential
mutate, empty count/sum summary, head, and filtering joins. Ordered shifts
and the missing-value rank case joined required coverage after translation
changes.

| Survey case | Baseline | Current |
|---|---|---|
| Grouped aggregate filter | Translation decline | Native pass |
| Grouped rank filter | Wrong answer from using whole-input rank | Native pass via grouped update and filter |
| Min rank with both NA and NaN | Wrong answer on NaN | Native pass |
| Lag with `order_by` | Translation decline | Native for supported columns via stable sort and encounter-order restoration |
| Grouped tail | Translation decline | Translation decline because dplyr returns groups in group order |
| Constant and zero-column tail | Translation decline | Native pass |
| Empty floating mean | Wrong answer, typed NA instead of NaN | Native pass |
| Filtering equality `join_by()` | Translation decline | Native pass |
| Mutating `multiple = "first"` | Translation decline | Native for inner and left equality joins |

Local dplyr 1.1.4 warns on a many-to-many equality match with default
options and suppresses that warning with an explicit many-to-many
relationship. The fallback tests check both paths against local dplyr,
including output order. Matrix shifts and nested list-column join results are
outside the pilot.

Re-run the survey from an installed package using the pinned source checkout.

```sh
Rscript --vanilla r/ibex/tests/upstream/dplyr-survey.R path/to/dplyr-1.1.4
```

Re-run the installed suite with `IBEX_ROOT` and `IBEX_BUILD_DIR` pointing at
the matching checkout and rebuilt core, and `R_LIBS_USER` at an isolated
library.

```sh
R CMD INSTALL --install-tests r/ibex
Rscript --vanilla -e 'testthat::test_package("ibex", stop_on_failure = TRUE)'
```

The dplyr 1.1.0 lane uses vctrs 0.6.5 because its local dplyr oracle still calls
`vec_is_vector()`. The modern vctrs in the 1.1.4 lane has removed that API.

## Mutating equality join follow-up

With explicit `relationship = "many-to-many"`, mutating equality joins now
execute natively for matching primitive keys. Tests compare all four join kinds
with local dplyr, including duplicate pairs, null keys, renamed groups, empty
inputs, and unmatched rows. Default equality `left_join()` now also executes
natively when the right keys are provably unique. Tests cover local composite
keys, lazy uniqueness from distinct and grouped summaries, and invalidation
when a later mutate overwrites a key. Default joins with unknown right-key
uniqueness now reuse the ordered native pairs to report dplyr match warnings
at execution. Tests cover both warning modes, disconnected duplicate matches,
missing keys, pruned results, branch reuse, and cleanup when warning handling
stops execution. Inner and left equality joins also translate
`multiple = "first"` and `"last"` to ordered `take`. Tests cover right-side
sorts and ties, unmatched left rows, missing keys, and filters after match
selection. Other relationships and right or full join match selection remain
follow-ups.

## Inequality and rolling follow-up

Native inner and left joins cover numeric and temporal inequality predicates,
including comparison conjunctions, and directional `closest()` alongside
optional equality keys. The rolling translation ranks native candidate pairs
per left row and keeps all ties at the best right key. The predicate path can
scan a quadratic number of pairs. The
[indexed as-of mode for all ties](asof-all-ties-plan.md) now handles eligible
non-null integer, Date, and timestamp keys.
