# Ribex syntax coverage

Status: proposed. Baseline: `ce98740d`. The last R-package change in this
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
entry-point plumbing. Keep core failures with core parity tests. Fix confirmed
R-only failures at the binding, schema or result-conversion seam, reusing the
shared evaluator. Exercise namespace/plugin cases in a job with the requisite
plugin present; document which packaged plugins and external plugins each
installation can load. Inventory result types the bridge cannot represent
before promising wider type support.

Run the baseline and the new fixtures on a freshly rebuilt core from the
checkout. Follow the R matrix in [CI](../.github/workflows/ci.yml) and run
the package tests from an installed package with tests included
(`R CMD INSTALL --install-tests r/ibex` followed by
`Rscript --vanilla -e 'testthat::test_package("ibex", stop_on_failure = TRUE)'`).
Set `IBEX_ROOT` and `IBEX_BUILD_DIR` to the checkout and its matching build
and use an isolated R library. Check that the CI lane discovers and runs the
R tests, since its installation command currently omits `--install-tests`.
Verify the packaged configure path against the same source revision before
making any compatibility claim.

## 2. Extend lazy dplyr translation in small slices

The adapter currently rejects aggregate predicates, limits grouped mutate
expressions that mix an aggregate with non-key columns, and sends
`slice_tail()` to fallback. The filter path resolves `.by` for validation
and then discards it. Keep the existing function-identity checks, typed scalar
captures, schema inference and verb-boundary fallback as each slice widens.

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
   rows. Track grouped rank in filter, explicit order context and clause-based
   rolling filters against [the core follow-ups](non-row-local-filter-plan.md).
3. **Ordered operations.** Add a narrow translation for dplyr `lag()` and
   `lead()` in mutate with a supported constant offset and typed scalar
   default. Test grouping, ties, short groups, offsets outside the group,
   and encounter order. Treat `order_by` as a separate increment because
   it must restore original row positions. Follow with constant non-negative
   `slice_tail(n = ...)` using Ibex `tail` when order and grouping agree;
   handle `prop`, negative counts and per-call groups separately.
4. **Joins.** Start with equality-only `join_by()` that uses the existing
   key mapping. Then evaluate `relationship` against `expect` and
   `multiple = "first"/"last"` against ordered `take`. Check cardinality
   before pair selection, preserved unmatched rows, and dplyr's input order.
   Compare key coercion, output names and grouping before enabling any new
   shape. Keep inequality and rolling joins as separate follow-ups with
   explicit tie, ordering and null-match fixtures. Resolve two-sided scalar
   name collisions separately if they block those fixtures.

SPEC.md sections 2.7, 3.5–3.6, 5.6–5.8, 6.5, 7 and 9 are the core
contracts. Use explicit R helpers only for Ibex-specific behavior that has a
clear R-facing use, such as the existing rolling helpers. Raw evaluation
already exposes native syntax such as guarded tuple/merge updates and
`panic`.

## 3. Acceptance and documentation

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
