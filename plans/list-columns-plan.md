# `List<T>` columns — exploration and plan

Status: **proposal, 2026-12-10; on hold** until
`plans/total-functions-plan.md` (branch `claude/total-functions-plan`) is
settled, since it decides how `list_first`, `list_min`, `get` and friends
handle an empty list. Nothing implemented. This note records what
adding a column whose cells are variable-length lists would take, grounded in
the tree at `526a5e9`, and proposes a phased path. Decimal
(`ce228b6d`, `1e1453ed`) is the precedent for adding a column type and is cited
throughout.

## Why

- **Interop refuses lists today.** `describe_arrow_type` already names
  `list<…>` / `large_list<…>` precisely so `unsupported_column_error` can refuse
  them (`src/interop/arrow_c_data.cpp:1040`); Parquet throws
  `nested columns are not supported` (`libs/parquet/parquet.hpp:1873`); the
  Polars engine refuses any frame with a `pl.List` column up front
  (`_UNREADABLE_PARQUET_TYPES`, `python/ibex_polars/_adapter.py:104`). ADBC
  PostgreSQL arrays are told to `array_to_string` themselves.
- **Common query shapes need them:** tags / multi-valued attributes, "all fills
  of this order" (`implode` per group, then per-list reductions), splitting a
  delimited string into rows, and round-tripping Polars frames that carry lists.

## Scope

In (v1): `List<T>` for `T` in Int64, Float64, Bool, String, Date, Timestamp,
Decimal(p, s). Null lists, empty lists and null elements are all distinct and
all representable.

Out (v1), deliberately: nested lists (`List<List<T>>`), structs, fixed-size
arrays (`pl.Array`), `List<Categorical>` as a physical child (dictionary
children are decoded to String on import), lists as join / group / sort /
distinct keys, lists in `window` / rolling kernels. The representation
below leaves room for nesting; nothing else in v1 does.

`ibex_compile` is **in** v1: every list feature lands in the interpreter and
the transpiler together (see *Compiled programs*).

## Representation

Arrow `large_list<T>` (`+L`) layout: the offsets-plus-buffer shape
`Column<std::string>` uses for bytes (`include/ibex/core/column.hpp:1428`),
with 64-bit offsets and a typed child in place of the bytes:

```
Column<List>
  offsets_ : int64[rows + 1]        offsets_[0] = 0, non-decreasing
  child_   : shared_ptr<const ListChild>
ListChild
  values   : FlatColumnValue        variant of the v1 element columns
  validity : optional<ValidityBitmap>   element nulls
```

Row `i` is the half-open slice `child.values[offsets[i], offsets[i+1])`; its
length is `offsets[i+1] - offsets[i]`. A null *list* is a row-level null in the
row's `ColumnEntry::validity`, exactly like every other column; a null *element*
is a bit in `ListChild::validity`. An empty list is a valid row with equal
offsets.

Decisions and their reasons:

- **int64 offsets (`+L`), not int32 (`+l`).** Polars stores lists as
  `large_list`, so the main producer's offsets *and* child are adopted
  zero-copy (an `external_owner_`, as the string column does). A `+l` input is
  widened: one pass over `rows + 1` offsets, the child still adopted, and the
  widening cannot fail; narrowing `+L` would need a range check and an error
  path on the common route. 64-bit offsets also remove the 2^31 − 1
  total-element cap that a large `explode` / `implode` could hit. The cost is 4
  bytes per row in offsets only, small beside the child unless most lists are
  empty. Export is `+L`, which PyArrow, Polars, R arrow and DuckDB accept; a
  checked narrowing to `+l` on export is needed only for a consumer that
  insists; none of the ADBC drivers tested does (see *ADBC binding* below). This
  differs from `Column<std::string>` (uint32, `u` only); the gather/slice
  kernels should be templated on offset width rather than copied.
- **The child is shared and immutable.** A gather (filter, sort, join payload)
  rewrites only offsets when it can: a row-range selection is an offset slice
  with no child copy; an index gather builds new offsets and *compacts* the
  child (gathering element ranges), because sharing a child under scattered
  offsets would hold the whole input's elements alive and break the
  `offsets[0] = 0` / contiguity invariant that Arrow export needs.
- **`FlatColumnValue` lives in core.** `ColumnValue` is defined in
  `include/ibex/runtime/interpreter.hpp:51`, and core cannot name it, while
  `std::variant` needs complete alternatives. v1 sidesteps the recursion with a
  separate, non-recursive variant of the element columns in
  `core/column.hpp`. Nesting later means moving `ColumnValue` itself into core
  and making the child a `shared_ptr<const ColumnValue>` (a pointer member is
  fine with an incomplete type). `ValidityBitmap` must move to core in either
  case; it is self-contained.
- **Element type is column metadata.** Add `ColumnMeta::list_element`
  (element kind plus element `DecimalType` / zone), the same way Decimal put
  `(p, s)` on `ColumnMeta::decimal` so it rides `with_meta_of` through every
  operator. It is redundant with the child's variant index on a non-empty column
  but is what an *empty* `List<Decimal(10,2)>` column needs.
- **Variant index:** `Column<List>` is appended *last* to `ColumnValue`, after
  `Column<Decimal>`, so no existing index moves (the Decimal comment at
  `interpreter.hpp:50` makes the same promise).

### Rejected: encoding lists inside an existing column type

Storing a serialized list in `Column<std::string>` tagged by `ColumnMeta`
would compile on day one, and every operator that does not check the tag would
then sort, hash, compare and print byte blobs silently. That is exactly the
class of bug `with_meta_of` was introduced to stop. A new variant alternative
makes every unhandled site a compile error instead.

## Cost: where it lands

Measured on the current tree:

| | count |
|---|---|
| `std::visit` call sites under `src/` + `include/` | 228 |
| `ColumnValue` mentions | 544 |
| `case ScalarType::` arms | 27 |
| explicit `is_same_v<…, Column<Decimal>>` special cases the Decimal work needed | 13 |
| existing special cases for `Column<std::string>` / `Column<Categorical>` / `Column<bool>` | 44 / 55 / 32 |

Decimal needed only 13 special cases because `Decimal` satisfies
`ColumnElement` (`std::regular && std::totally_ordered`): the generic
`[&](const auto& col)` fallbacks (`get(col, i) < get(col, i - 1)` in
`sort.cpp:651`, hashing, `push_back(value_type)`) just instantiated. A list cell
is a non-owning view with no `<`, no hash and no arithmetic, so **most generic
fallbacks will fail to compile** for `Column<List>`. The volume is closer to
the String + Categorical specializations than to Decimal's. The work is
mechanical but broad (expr, reshape, window, aggregate_chunked, filter, repl,
codegen are the heaviest visit users) and splits into:

1. **Carry** (must work in v1): column copy / slice / gather / concat,
   projection, rename, filter (row selection), join and sort *payload*, `head`,
   chunked/streaming scan buffers, table printing, `:schema`.
2. **Refuse by name** (v1): any kernel that compares, hashes, orders or
   computes on cell values — keys of `by`, `join … on`, `order`, `distinct`,
   `count_distinct`, `min`/`max`, arithmetic, `window`. A shared
   `if constexpr (is_list_column_v<ColT>)` guard that returns
   `"column `x` is List<T>; …"` keeps each site to a few lines.
3. **New list kernels** (below).

A useful first step is to add the alternative with an empty `Column<List>`
skeleton and let the compiler enumerate the sites; the error list is the work
list.

## Language surface

### Types

- `List<T>` in every type position that takes a column type: schema fields
  (`DataFrame<{ id: Int64, tags: List<String> }>`), `Series<List<T>>` /
  `Column<List<T>>` parameters and returns, `as` ascriptions.
- `List` is parsed **contextually** inside type arguments rather than becoming
  a global keyword (`Series` is a keyword, `lexer.cpp:83`); a reserved `List`
  would break any user column or binding named `List`.
- IR: `ColumnType::List` plus `SchemaField::list_element`
  (`std::optional<ListElement>`), mirroring how `ColumnType::Decimal` carries
  `SchemaField::decimal` (`include/ibex/ir/node.hpp:629`) so the enum stays one
  byte. Schema propagation (`src/ir/schema.cpp`) and ascription checks compare
  the element type too.

### Literals

`[1, 2, 3]` is already a `Series<Int64>` (SPEC 3.x, `Table { x = [1, 2, 3] }`),
so a list column is written as nested brackets:

```ibex
let orders = Table {
    id   = [1, 2, 3],
    tags = [["fx", "rates"], [], ["eq"]],   // List<String>, row 2 empty
};
```

A null list is `null` in the outer brackets; the element type is taken from the
elements as for flat literals, and an all-empty/all-null literal needs an
ascription. No list *scalar* exists in v1: a `ScalarValue` stays a scalar, so
`let xs = [1, 2]` keeps meaning a Series. A list cell enters expressions only
through the functions below.

### Constructing and flattening

| Form | Meaning | Polars | Notes |
|---|---|---|---|
| `implode(col)` aggregate | the group's values as one list, in row order | `implode` | nulls kept as null elements. Not `collect`: that name is taken (SPEC 12.5.1, materialize). |
| `explode col` clause | one output row per element; other columns repeat | `explode` | new clause keyword next to `melt`. Empty and null lists produce **no** row by default (SQL `UNNEST`); see *Empty and null lists* below for why, and for the options the Polars engine needs |
| `split(s, sep)` | `String -> List<String>` | `str.split` | the common way lists arise from CSV |

`explode` lowers to a new IR node (`ExplodeNode`) rather than reusing
`MeltNode`: melt widens over *columns*, explode over *cell lengths*, and its
output cardinality is `sum(len)`, which `estimate_cardinality` must treat as
unknown.

#### Empty and null lists

Measured 2026-12-10 on five rows, `1 [1, 2]`, `2 []`, `3 NULL`, `4 [NULL]`,
`5 [3]`. Each cell is the rows an input produces: `-` none, `{NULL}` one row
holding null.

| Engine / form | `[]` | `NULL` | `[NULL]` |
|---|---|---|---|
| PostgreSQL 16 `select id, unnest(xs)`, `cross join lateral unnest(xs)` | - | - | {NULL} |
| DuckDB 2.0.1, same two forms | - | - | {NULL} |
| PostgreSQL / DuckDB `left join lateral unnest(xs) on true` | {NULL} | {NULL} | {NULL} |
| pandas 3.1.2 `explode()` | {NULL} | {NULL} | {NULL} |
| Polars 1.44.2 `explode()` | {NULL} | {NULL} | {NULL} |
| **Polars 2.2.0 `explode()` (default `empty_as_null=False, keep_nulls=True`)** | **-** | **{NULL}** | {NULL} |
| Polars 2.2.0 `empty_as_null=True` | {NULL} | {NULL} | {NULL} |
| Polars 2.2.0 `keep_nulls=False` | - | - | {NULL} |
| Polars 2.2.0 `empty_as_null=True, keep_nulls=False` | {NULL} | - | {NULL} |

What this means for Ibex:

1. **Three families, and one is asymmetric.** SQL's inner forms drop both;
   the outer forms, pandas and Polars 1.x keep one null row for both; Polars
   2.x by default drops `[]` but keeps `NULL`. Polars 1.44.2 warns that the
   default changes in 2.0, so a Polars query's meaning changed between
   versions: the engine must translate the flags it is given, never assume a
   default.
2. **Keeping a row makes three inputs one output.** In every mode that keeps
   a row, `[]`, `NULL` and `[NULL]` all become one row holding null, and
   nothing in that row tells them apart. Explode-then-implode is therefore
   not an inverse: `[]`, `NULL` and `[NULL]` all come back as `[NULL]`
   (Polars 1.x, Polars 2.x with `empty_as_null=True`, SQL `left join` +
   `array_agg`/`list`), and under the Polars 2.x default `[]`'s row is gone
   while `NULL` comes back as `[NULL]`.
3. **A position column separates a null element from padding, but not empty
   from null.** PostgreSQL `with ordinality` gives `[NULL]` position 1 and
   the padded rows of `[]` and `NULL` a null position, so re-aggregating with
   `filter (where n is not null)` restores `[NULL]`, but turns both `[]` and
   `NULL` into `[]`. Filtering on the value instead (`u is not null`) is a
   bug that is easy to write: it also empties `[NULL]` (checked on DuckDB).
   Telling `[]` from `NULL` needs the original's validity, which explode
   throws away.
4. **Even length disagrees within one engine.** PostgreSQL
   `cardinality('{}')` is 0 but `array_length('{}', 1)` is NULL; Polars and
   DuckDB `len` give 0 for `[]` and null for `NULL`. Ibex's `length` takes
   the second rule (0 / null) and has no NULL-for-empty variant.

Decisions:

- `explode xs` drops `[]` and `NULL` alike (SQL inner `UNNEST`). It is the
  only symmetric rule that loses nothing silently: its row count is exactly
  `sum(length(xs))` with a null length counted as 0, and nothing in the
  output stands for something that was not there.
- Two independent options cover every combination, so the Polars engine can
  translate all four flag pairs instead of declining: keep a null row for
  empty lists, and keep a null row for null lists (`empty_as_null` and
  `keep_nulls`). Spelling is open (a parameter list on the clause, say
  `explode xs { empty = row, null = row }`).
- An optional position output (`explode xs at i`, 1-based, null on a padded
  row) is what makes an outer explode reversible for `[NULL]`; the docs show
  the pattern, and that `[]` vs `NULL` must be captured *before* exploding
  (`n = length(xs)`: 0 vs null).
- `implode` of a group of rows that are all padding gives `[NULL]`, as in
  every engine above; the docs say so next to `explode`, with the
  position-filter pattern to undo it.
- Parity cases (interpreter and `ibex_compile`) cover all five shapes under
  every option combination, and the Polars engine's tests cover the four
  flag pairs against Polars itself.

### Element functions (row-wise, `List<T>` in)

| Function | Result | Null list | Notes |
|---|---|---|---|
| `length(xs)` | `Int64` | null | overloads the existing `length(s)` (SPEC 12, String); counts null elements |
| `get(xs, i)` | `T` | null | 0-based; out of range is null, not an error, and negative indexes count from the end, as in Polars. SPEC 4 rule 5 stays true: `[` after an expression is always a clause, so there is no `xs[i]`. |
| `list_first(xs)`, `list_last(xs)` | `T` | null | `get(xs, 0)` / `get(xs, -1)`: the element itself, null when it is null or the list is empty. Prefixed because the aggregates `first` / `last` already exist and skip nulls; an unprefixed overload would be ambiguous under `by`, where `first(xs)` already means "the group's first list". |
| `list_sort(xs)`, `list_sort(xs, desc)` | `List<T>` | null | `order`'s rules inside each list: nulls last in both directions, NaN above every number. Same length as `xs`. |
| `contains(xs, v)` | `Bool` | null | SQL three-valued with null elements |
| `contains_null(xs)` | `Bool` | null | whether any element is null; `false` for `[]`. Mainly the filter that proves `list_elements` (see below). |
| `list_sum`, `list_mean`, `list_min`, `list_max` | as the matching aggregate over the cell | null | reuse the aggregate's type rules (Decimal sum is `Decimal(38, s)`, statistical functions refused for Decimal) |
| `join_str(xs, sep)` | `String` | null | `List<String>` only |

All are offsets-driven loops over the shared child; none materializes
per-row vectors. The element reductions should share code with the grouped
aggregates, since a list column is already a CSR grouping (offsets + values),
the same shape as `GroupedRowPlan`.

#### Proving `list_first(xs)` non-null: length and element facts

`list_first(xs)` is null for three different reasons: `xs` is null, `xs` is
empty, or its first element is null. Ibex has no `T?` type to put in a
signature: a column's type is `T`, and whether it can hold a null is a
*proof* (`ir::Nullability`, `Never` / `Maybe`, rules in
`src/ir/nullability.cpp`) that lets externs skip a runtime null check and
feeds several rewrites (null-flag aggregates, count-distinct and semi-join
reductions, sort-key reduction). So the answer to "the result type is `T?`
although the list is plainly non-empty" is to prove the three facts, not to
add a type. A list column's schema field gains two facts beside its own
`nulls`:

- `list_min_length` (`std::uint32_t`, 0 = no proof): every *valid* list in
  the column has at least this many elements. It says nothing about null
  lists, so empty and null stay separate facts (see *Empty and null lists*).
- `list_elements` (`Nullability`): no element of any valid list is null.

Then `list_first(xs)` / `list_last(xs)` are `Never` null exactly when `xs` is
`Never` null, `list_min_length >= 1` and `list_elements` is `Never`. Likewise
`get(xs, i)` for a literal `i` when `list_min_length > i` (or `>= -i` for a
negative `i`), and `list_min` / `list_max` / `list_sum` when the length is at
least 1 and elements are null-free (a Float64 NaN is a value, not a null).

Each rule carries its argument, as the existing nullability rules do:

| Producer | `list_min_length` | `list_elements` | Argument |
|---|---|---|---|
| `implode(col)` under `by` | 1 | `col`'s nullability | a grouped aggregate emits one row per group that occurred, so each list holds at least one row's value: the same argument `aggregate_nullability` already makes for grouped `min` |
| `implode(col)` without `by` | 0 | `col`'s nullability | the single row is emitted over an empty input too |
| `split(s, sep)` | 1 | `Never` | splitting never yields an empty list: `""` splits to `[""]`, as in Polars, DuckDB and Python (checked 2026-12-10; PostgreSQL's `string_to_array('', ',')` gives `{}` instead, so this is a choice Ibex makes and documents) |
| list literal `[[…], …]` | shortest literal list | `Never` unless an element is `null` | read off the literal |
| `list_sort`, `list_reverse` | input's | input's | a permutation of each list |
| `list_unique` | `min(input's, 1)` | input's | a non-empty list keeps at least one distinct value |
| `filter length(xs) > 0` (or `>= k`) | 1 (or `k`) for the rows kept | — | a row is kept only when the predicate is true; null is not true, so `xs` is also proved non-null, as `filter_nullability` argues for `!is_null(x)` |
| `filter !contains_null(xs)` | — | `Never` | as above |
| join padding (outer side) | unchanged | unchanged | padding adds null *lists*, which the facts do not cover; the column's own `nulls` becomes `Maybe` as for any padded column |
| Arrow / Parquet import, extern returns | 0 | `Maybe` | never from data or a producer's promise: `Never` "means an operator's definition rules nulls out, never that a source promised it" (`ir/node.hpp`) |
| anything unmodelled (element filters, slices) | 0 | `Maybe` | the ⊥ every rule falls back to |

The escape hatch when no rule applies is the same as for nulls: a
`filter length(xs) > 0` costs one pass over the offsets and turns into a proof
for everything downstream.

Rejected: a `NonEmptyList<T>` (or `List1<T>`) type. Nullability is already a
proof rather than part of the type, and users never write it; making
non-emptiness a type would need conversions and ascriptions that the proof
infers for free, and an ascription asserting it would be exactly the
"producer's promise" the proof rules exclude.

## I/O

- **Arrow C Data** (Python, R, ADBC): import `+L` zero-copy and `+l` by
  widening the offsets, with a supported child; decode a dictionary child to
  String; export as `+L`.
  `+vl` (list view) and `+w:n` (fixed-size) stay refused. This is the change
  that lets the Polars engine stop refusing `pl.List` frames, and lets ADBC
  PostgreSQL arrays arrive as lists.
- **ADBC binding** (`adbc_query` / `adbc_execute` parameters and
  `adbc_write` ingest share one path: `export_table_to_arrow` then
  `AdbcStatementBind`, `libs/adbc/adbc_client.cpp` `BoundTable::bind`).
  Tested 2026-12-10 by binding one record batch through the C API, as Ibex
  does, against PostgreSQL 16:

  | Driver | `list` / `large_list` | Element nulls |
  |---|---|---|
  | SQLite 1.12.0 (pinned on `main`) and 1.13.0 (#66) | both refused, `NOT_IMPLEMENTED: Column 0 has unsupported type list` / `large_list`; no array type | n/a |
  | PostgreSQL 1.12.0 (pinned on `main`) | both accepted identically, as parameters and ingest, for Int64, Float64, Bool, String (`utf8` and `large_utf8` children), Date, Timestamp (tz), Decimal | **written as the type's zero** (`0`, `0.0`, `false`, `""`, 1970-01-01), silently, for both widths. Reads are correct: `ARRAY[3, NULL]` reads back with a null element. |
  | PostgreSQL 1.13.0 (pinned by #66) | as 1.12.0 | preserved |
  | DuckDB 1.5.6, MySQL 0.6.1 | not tested: the driver registry host was not reachable from the test sandbox | |

  So the offset width does not matter to any tested driver: there is no case
  for narrowing on export. What does matter: (1) #66 pins the PostgreSQL
  driver to 1.13.0 (`scripts/install_adbc_driver.sh` / `.ps1`); it must
  land before list binding ships; a user
  with 1.12.x installed should still have a list column with element nulls
  refused, since the driver reports the same vendor name; (2) SQLite's refusal reaches the user as the
  driver's message, which should be wrapped to name the Ibex column and
  suggest `join_str`. Reading back, PostgreSQL returns `numeric[]` as a list
  of an `arrow.opaque` string extension (not decimal128) and timestamps at
  microseconds, so a `List<Decimal>` written to PostgreSQL reads back as a
  list of strings (scalar `numeric` has the same shape; `arrow_c_data.cpp`
  has no extension-specific handling for it). DuckDB and MySQL still need
  the same test.
- **Parquet:** reading the 3-level `LIST` annotation with repetition levels is
  its own piece of work in `libs/parquet` (the decoder is flat-only today; four
  throw sites). Phase 3.
- **CSV:** no list syntax. Writing a list column is refused with a pointer to
  `join_str`; reading uses `split`.
- **REPL / table printing:** `[fx, rates]`, `[]`, `null`, with elements
  printed by the existing scalar formatter.

## Compiled programs (`ibex_compile`)

Parity is the rule: `tests/parity/` requires every case to transpile and match
the interpreter, and no case carries an `.unsupported` marker today. A list
feature that worked only in the REPL would add the first ones. So no list
feature lands interpreter-only; each phase ships with parity cases that cover
it, and those cases are its acceptance test.

That costs little, because generated code calls `ibex::ops::*`, which
re-enters the interpreter's kernels (`include/ibex/codegen/emitter.hpp`): the
two can only diverge in plan construction and expression evaluation, never in
a kernel. Per feature:

| Feature | Emitter work |
|---|---|
| element functions (`length`, `get`, `contains`, `list_*`, `split`, `join_str`) | none: `emit_expr` emits every call as `ibex::ops::fn_call("name", …)`, the interpreter's own builtin dispatch |
| `implode` | one `AggFunc` case in `emit_agg_func` |
| `explode` | one `emit_node` case for `ExplodeNode`, plus an `ibex::ops::explode` wrapper |
| nested-bracket literals in `Table { }` | a C++ spelling: `ibex::runtime::list_column<T>(…)` beside `decimal_column`, with outer validity through the existing `emit_validity` and element nulls as `std::optional<T>` |
| `List<T>` in schemas and `as` ascriptions | `ColumnType::List` plus the element type in the schema the program builds (`emitter.cpp:1083–1118`) |
| `Series<List<T>>` extern parameters and returns | new plugin ABI (`ibex::Column<ibex::List>` in plugin headers). **Refused in both paths in v1**, so parity holds by construction. Codegen today refuses a Decimal `Series` argument (`emitter.cpp:2037`) that the interpreter may accept; lists should not add another one-sided refusal. |

`Column<List>` lives in a public header (`core/column.hpp`), so phase 1 also
rebuilds the plugins (`scripts/ibex-plugin-build.sh`, AGENTS.md).

## Phases

1. **Representation, carry and interop.** `Column<List>` + `ListChild` +
   `FlatColumnValue` in core; `ValidityBitmap` moved to core; `ColumnType::List`
   and the parser type; carry/refuse at every visit site; table printing;
   Arrow import/export; nested-bracket literals in `Table { }`, emitted by
   `ibex_compile` as well. Exit tests: a Polars frame with a `List<Int64>` and
   a `List<String>` column round-trips through `IbexEngine` unchanged through
   filter, select, sort-by-other-column and a join on another key; parity
   cases carrying list literals through the same operators (with null lists,
   empty lists and null elements) transpile and match.
2. **Language.** `implode`, `explode`, `split`, the element functions,
   SPEC.md §3 and §12 + `docs/index.html` + an `examples/lists.ibex` (AGENTS.md
   "New syntax" rule), with the emitter cases above and parity cases under
   `tests/parity/cases` for each form.
3. **Parquet nested read/write; streaming.** `LIST` decoding, then lists in the
   chunked/streaming paths (payload only).
4. **Later, each on its own merits:** lists as keys (lexicographic order and
   equality, null elements last), `List<List<T>>` (move `ColumnValue` to core),
   `Series<List<T>>` extern parameters, `List<Categorical>` children. Each
   keeps the parity rule.

## Open questions

- How to spell `explode`'s two keep options and its position output.
- Equality on lists in `filter` (`tags == [["fx"]]`)? Probably wait for the
  keys phase, since it needs the same comparison kernel.
- Should a gather share the child and rewrite offsets (cheaper filters, larger
  retained memory) with compaction deferred to export? Measure on a realistic
  shape before choosing; v1 compacts.

## Not verified

This note was written without a build: the sandbox it was explored in could not
fetch the re2 dependency, so the "let the compiler enumerate the sites" count
above is still to be taken. The counts in the cost table are `grep` counts on
`526a5e9`.
