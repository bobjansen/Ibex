# Ribex syntax coverage

Status: implemented for the verified slices in [the results](ribex-syntax-coverage-results.md). Baseline: `ce98740d`. The last R-package change in this
baseline is `069bd661`; subsequent core work includes staged filter predicates,
ordered and grouped update expressions, guarded tuple and merge updates,
nullable `sum`, and the language and grammar clarifications in SPEC.md.

## 1. Establish what works through R today

R has two entry points for this work. The native bridge
[`ribex.cpp`](../r/ibex/src/ribex.cpp) sends raw Ibex from `eval_ibex()`,
`eval_file()`, and persistent sessions to `ReplSession`. The lazy
[`dplyr-backend.R`](../r/ibex/R/dplyr-backend.R) recognizes R calls and emits a
subset of Ibex. A new REPL feature can reach raw R users immediately when they
install against the matching core, even if the dplyr translator has no mapping
or the result cannot cross the R data boundary.

Build an inventory against [SPEC.md](../SPEC.md) and
[`tests/parity/cases/`](../tests/parity/cases/README.md). Record the input,
expected output or diagnostic, core REPL result, R session result, and dplyr
status where there is an equivalent verb. Use four outcomes for raw syntax:
works end to end, core REPL gap, R bridge gap, or plugin unavailable on the
tested installation. A spec production alone is insufficient evidence of
execution support.

| Raw Ibex cases to probe | What to verify through R |
|---|---|
| `T?` schema ascription, typed nulls, casts and aggregate `default =`, `sum` and `sum_or_null` | R-bound inputs with missing cells, zero-row and all-null inputs, scalar length and type, and nullable columns through both data.frame and nanoarrow output |
| `panic` and lazy fallbacks | An unneeded fallback stays dormant; filtering or projecting away poison saves a result where the spec permits it; demanded poison raises one R error and the session remains usable |
| Sequential fields, grouped expressions, and guarded tuple and merge updates | Earlier names resolve left to right, guard-false rows preserve existing values or receive null for new columns, and grouping or window stages read the required input rows |
| `lag`/`lead`, rank in filter, rolling calls, and TimeFrame windows | Explicit defaults, ties, stable order where promised, group and frame boundaries, and ordered calls where a predicate drops some original rows |
| Join forms, `nulls equal`, `expect`, `take`, and `exists`/scalar subqueries | Output names and types, null and duplicate match rules, and lexical resolution against R-bound and session-resident names |
| Functions, imports, and effectful calls | Exercise newer syntax inside a function as well as a plain plan; check cross-call state and existing plugin paths, and verify an invalid statement is rejected before its effect where the core promises that |

Use tiny R-bound fixtures alongside inline tables. Keep most coverage in the
session tests, with a small file-evaluation and one-shot smoke test for shared
entry-point plumbing. Use core parity tests for shared interpreter and
transpiler semantics. Put REPL-specific regressions in the core REPL suite,
including cross-call bindings, recovery after an error, and effect handling.
Fix confirmed R-only failures at the binding, schema or result-conversion
seam, reusing the shared evaluator. Exercise namespace/plugin cases in a job
with the requisite plugin present; document which packaged and external plugins each
installation can load. Inventory result types the bridge cannot represent
before promising wider type support.

Run the baseline and the new fixtures on a freshly rebuilt core from the
checkout. Follow the R matrix in [CI](../.github/workflows/ci.yml) and run
the package tests from an installed package with tests included
(`R CMD INSTALL --install-tests r/ibex` followed by
`Rscript --vanilla -e 'testthat::test_package("ibex", stop_on_failure = TRUE)'`).
Set `IBEX_ROOT` and `IBEX_BUILD_DIR` to the checkout and its matching build
and use an isolated R library. Before recording the baseline, update both
dplyr CI lanes to install with `--install-tests`, fail explicitly if no
installed test files are discovered, and run the suite with
`stop_on_failure = TRUE`. The test runner can return successfully when no
installed tests are found.
Verify the packaged configure path against the same source revision before
making any compatibility claim.

## 2. Use upstream dplyr for new conformance coverage

Keep the existing [Poorman-derived tests](../r/ibex/tests/testthat/test-poorman-conformance.R)
as a fast native regression suite with their
[provenance and attribution](../r/ibex/tests/poorman-c9eb1f1.md).
They already use local dplyr as the oracle, require an `ibex_tbl` before
collection, and exercise declined cases separately. Move new compatibility
coverage to dplyr proper. Its fixtures and assertions can expose combinations
of grouping, ordering, type coercion and missing values that the current
Poorman selection does not exercise.

- Start with the dplyr 1.1.4 source revision and matching package version
  already in the R CI matrix. Pin the source revision, selected cases, and
  expected native passes. Keep the existing 1.1.0 package test lane and add
  a matching upstream selection there only if version differences warrant it.
- Pilot selected filter, mutate, summarise, window, slice and join cases.
  Run the original test with a local tibble first. Reuse its fixtures and
  assertions wherever the input and collection boundaries can be injected.
  Where upstream constructs or inspects local tibbles inside a test, use a
  small explicitly attributed adaptation with the source case ID and
  adaptation recorded. Cover only the public data-frame behavior applicable
  to a lazy backend. There is no need to intercept dplyr globally.
- Run the same verb sequence on an `ibex_tbl` with `fallback = "error"`.
  Check the lazy class before collection and compare results, diagnostics
  and observable order at the appropriate boundary. Record native passes,
  translation declines, wrong answers or wrong errors, and out-of-scope
  cases separately. Keep type and order differences visible. Record any
  intentional bridge type conversion exactly where the case encounters it.
- Promote a small clean selection to required CI coverage. Fail on any
  required case that starts declining, takes fallback, or changes its
  answer. Keep a wider opt-in survey for prioritization and keep its raw
  reports in ignored storage. The first deliverable is the pinned pilot
  and its baseline, before widening translation.

## 3. Introduce structured expressions at the translation boundary

Keep the immutable verb steps and shared REPL. Build structured expressions
inside the R adapter and render them only when handing a query to schema
inference, execution or `show_query()`. Start with column references, typed
capture references, and calls with named arguments. Represent whether an
expression reads one row, a group or the full input, and carry the order
requirements that affect its result. Let core inference supply authoritative
types and nullability where it can describe the plan. Keep function identity
and dplyr argument and fallback rules in the R layer.

Pilot the representation on two concrete changes. A grouped filter needs
the correct input scope for every predicate and may need a temporary column
that is removed after filtering. A join with captures on both sides needs
distinct binding identities and render-time name allocation, including when
both branches came from the same source. Test branch reuse, identifiers
that collide with generated names, and redacted display alongside execution.
Reserve generated names against the plan's columns and other bindings.

Use the same rendering path for execution and display, with redaction at
scalar rendering. Decide whether the whole verb is supported before
executing the native prefix. Migrate other expression shapes as their
features need the structure and avoid a second evaluator or a second schema
checker. Use the pinned cases to demonstrate parity before migrating any
existing translation.

### Missing values and grouping

Ribex now matches R's `is.na()` and `is.nan()` results for supported atomic
columns, including mixed floating-point `NA` and `NaN`. Regression cases cover
filtering before a grouped reduction and using the predicates as grouping keys.
The native nullability proof for `filter(!is.na(x))` still feeds later verbs.

Native `%in%` on supported candidate vectors now returns a non-missing
logical and matches `NA` and `NaN` to separate entries. Tests cover negation
and grouping on the result. Membership that requires coercion between text
and numeric values still uses dplyr fallback. Verify group retention and
ordering on empty results and factor keys as grouped slicing support expands.

## 4. Extend lazy dplyr translation in small slices

At the baseline, the adapter rejected aggregate predicates, limited grouped
mutate expressions that mixed an aggregate with non-key columns, and sent
`slice_tail()` to fallback. The filter path validated `.by` without using it in
the query. Keep the existing function-identity checks, typed scalar captures,
schema inference and verb-boundary fallback as each slice widens.

1. **Defaults and missing values.** Audit existing aggregate and rolling
   translations against empty/all-null inputs, nullable inputs containing both
   NA and NaN, and typed defaults. Generate the right default per function
   where Ibex can match R. For example, test base `sum(..., na.rm = TRUE)`
   against the core's total `sum`; do not substitute `sum_or_null` for
   `sum(..., na.rm = FALSE)` without proving the missing-value rule.
   Check the difference between R's NaN mean and typed NA, the infinities
   for empty min/max, and typed `first()`/`last()` defaults. Retain the
   fallback for cases the core cannot express equivalently.
2. **Expressions that read other rows.** Start with grouped mutate such as
   `mutate(centered = x - mean(x), .by = g)` on a supported input, using
   staged update to lift the adapter's reference restriction where valid.
   Then probe `filter(x > mean(x))` on ungrouped input and
   `filter(min_rank(x) <= 2L)` on ungrouped input. Only enable each shape
   once the exact generated pipeline matches local dplyr. For grouped
   filters, use native grouped predicates when available, or test a grouped
   update into a private column followed by filter and projection. Verify
   the helper does not leak and all predicates in one verb see the original
   rows. Ribex now uses this staged update for grouped rank filters. Track direct
   grouped predicates, explicit order context and clause-based rolling filters
   against [the core follow-ups](non-row-local-filter-plan.md).
3. **Ordered operations.** Add a narrow translation for dplyr `lag()` and
   `lead()` in mutate with a supported constant offset and typed scalar
   default. Test grouping, ties, short groups, offsets outside the group,
   and encounter order. Column `order_by` now uses an input row position to
   break ordering ties and restore encounter order. Ordered-shift follow-ups:
   - Support computed `order_by` keys, including `desc(column)`, by staging
     a row-aligned sort key for each shift.
   - Support TimeFrames while preserving the original index and duration-window
     context after the temporary sort.
   - Snapshot the original grouping keys before a mutate overwrites them so
     later shifts still use the groups defined at verb entry.

   Native `slice_head()` and `slice_tail()` with a constant non-negative
   `n` now cover persistent and per-call groups on supported regular tables.
   Persistent groups emit rows in key order and per-call groups in first-seen
   order, with encounter order inside each group. Proportions, negative counts,
   factor-level ordering for persistent groups, and grouped TimeFrames remain
   slicing follow-ups.
4. **Joins.** Start with equality-only `join_by()` that uses the existing
   key mapping. Then evaluate `relationship` against `expect` and
   `multiple = "first"/"last"` against ordered `take`. Check cardinality
   before pair selection, preserved unmatched rows, and dplyr's input order.
   Use the pinned dplyr release to check that an unexpected many-to-many
   equality match with default options emits a warning and that explicit
   `relationship = "many-to-many"` suppresses it while preserving the rows.
   Compare key coercion, output names and grouping before enabling any new
   shape. Keep inequality and rolling joins as separate follow-ups with
   explicit tie, ordering and null-match fixtures. Use the structured capture
   pilot for two-sided scalar bindings.

SPEC.md sections 2.7, 3.5–3.6, 5.6–5.8, 6.5, 7 and 9 are the core
contracts. Use explicit R helpers only for Ibex-specific behavior that has a
clear R-facing use, such as the existing rolling helpers. Raw evaluation
already exposes native syntax such as guarded tuple/merge updates and
`panic`.

## 5. Reuse the Polars adapter work

- [Python lowering](../python/ibex/_lower.py) already emits explicit null
  defaults for partial reductions and shifts and controls rank ties and
  null placement. Reuse its Ibex call shapes as starting fixtures for the
  defaults and ordered-operation slices. Derive the expected results from
  dplyr for NA, NaN, empty inputs and tie methods.
- [Polars window lowering](../python/ibex_polars/_adapter.py) stages window
  fields and tracks order through grouped operations. Compare the generated
  plan shapes when Ribex needs a temporary update for a filter or needs to
  restore row positions after an ordered operation. Include the Polars
  zero-column slice/row-count regression when checking R tail and projection
  paths that admit zero-column inputs.
- [Native Polars as-of lowering](../python/ibex_polars/_asof.py) covers
  backward, forward and nearest strategies. Use its preconditions and tests
  to scope a later dplyr rolling-join slice. In particular, TimeFrame
  promotion sorts, so validate the dplyr match and tie rules before allowing
  that sort and preserve left row identity where required.
- Follow the [Polars conformance harness](../python/conformance/README.md)
  pattern at R scale. Pin small native-required comparisons against each
  dplyr version in CI, record declines separately from wrong answers, and
  compare row order wherever dplyr promises it. A decline enters the work
  queue by its first blocker. A wrong answer gets a regression test and
  either a semantic fix or a narrower admission rule.

## 6. Acceptance and documentation

- Each raw syntax case in the inventory has a recorded outcome and a
  regression check at the layer that owns its behavior. Session tests cover
  both host-bound inputs and script-created values across calls.
- Each new dplyr mapping has a `fallback = "error"` test proving it stays
  lazy and native until collection, a generated-query assertion, and a
  comparison with local dplyr for values, ordering, column names, supported
  types and grouping. Fixtures cover empty inputs, missing values, ties and
  grouping where they affect the mapping. Check unsupported variants still
  respect all three fallback policies at the current verb.
- Update the R README, [compatibility matrix](../r/ibex/inst/dplyr-compatibility.md)
  and SPEC Appendix E together. Reconcile existing drift around native joins,
  the Parquet constructor and aggregate sentinels. Add working examples to
  [`examples/ribex_dplyr.R`](../examples/ribex_dplyr.R) as slices land.
