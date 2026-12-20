# All ties at the chosen as-of key

Status: implemented in the materialized as-of kernel and used by Ribex for
eligible non-null integer, Date, and timestamp keys.

Ribex's `join_by(closest(...))` returns every right row at the best eligible
key. Ibex's `ties all` option lets Ribex use the indexed join while preserving
dplyr's result. The ordinary single-match behavior is the default.

- Keep the existing single-match default. In the proposed mode, choose the
  right time using the existing direction, equality group, and strictness
  rules. Emit every eligible right row in that group at the chosen time.
- For a nearest join, keep the current later-time preference when two
  different times are equally distant. The proposed expansion is for rows
  at the chosen time.
- Keep left encounter order and right encounter order within each left row.
  Emit one padded row for an unmatched left row. Output row counts can
  exceed input row counts, so the planner must withdraw proofs that rely
  on one output row per left row.
- The kernel links equal-time runs within the existing right-side groups,
  uses the same directional search, then expands the chosen run during
  output assembly. Bounded streaming of the expanded output is a follow-up.
- Ribex orders on private time columns and restores original encounter order
  from saved row positions. Nullable and floating-point time keys still use
  predicate matching and rank. Float equality keys with matching missing
  values also stay on the predicate path, which distinguishes NaN from null.
- Core tests cover directional ties, strict matching, equality groups,
  cardinality errors, and serial/parallel results. The parity fixture
  compares runtime and generated C++. Ribex tests cover unpaired rows,
  right-side ties, and preservation of the original key types.
