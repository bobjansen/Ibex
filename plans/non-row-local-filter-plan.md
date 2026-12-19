# Non-Row-Local Filter Plan

Context:
- `rank(...)` now exists in `update`, including grouped `by` support and the
  explicit `rank(order { ... })` form.
- A remaining ergonomics gap is that `filter` still effectively prefers
  row-local expressions, so patterns like `num == lag(num, 1)` require a
  preceding `update`.

Target language rule:
- Any pure expression should be allowed in `filter`.
- The final `filter` expression must evaluate to a boolean-shaped result.
- Block context such as `by`, `order`, and later `window` should be visible to
  those expressions.
- Aggregates that change cardinality should still stay out of plain `filter`.

Status:

- Stage 1 (`filter` with non-row-local pure subexpressions via `FilterCall`)
  is shipped: `lag`/`lead` and `is_null`/`is_not_null` work directly inside
  `filter`.
- Arithmetic in `select` is shipped.
- Since 2026-12-18 a filter predicate is placed like an update field
  (`ir::stage_filter_predicate`): ordered calls, rolling calls with their own
  window (`price > rolling_mean(price, 5s)`) and `rank` (ungrouped) run over
  the filter's whole input before it decides any row (SPEC.md 12.6.1).

Remaining:

1. Extend context-sensitive support
- `rank(...)` in `filter` / `select` with surrounding `by` (`filter ..., by`
  is not syntax)
- explicit `order { ... }` context
- a rolling call with no window of its own, which has no clause to take one
  from in a `filter`

Design stance:
- The direct `FilterCall` approach avoids exposing hidden temp columns.
- It gives high language leverage for relatively little code while preserving
  the existing vectorized filter evaluator shape.
- Later optimization can fuse common cases once the semantics are in place.

Good motivating examples:

```ibex
logs[filter num == lag(num, 1) && num == lag(num, 2)]
```

```ibex
employee[
    filter rank(salary, method = dense, ascending = false) <= 3,
    by departmentId
]
```

```ibex
tf[
    window 5m,
    filter price > rolling_mean(price)
]
```
