---
name: extern_series_arguments
description: "Series<T> extern arguments (CSV null lists), then Series-in/Series-out column functions as the basis for UDFs"
metadata:
  node_type: memory
  type: project
---

# `Series<T>` at the Extern Boundary

## Goal

Two slices, in order:

1. **Whole-value `Series<T>` arguments.** An extern parameter can take one
   whole column, for example a typed list of CSV null tokens:

   ```ibex
   import "csv";
   let cars = csv::read("cars.csv", nulls = ["<empty>", "NA", "null"]);
   ```

2. **Column functions.** An extern whose return type is `Series<T>` can be
   called inside `select`, `update` and `filter`. It receives the argument
   columns for a range of rows and returns one column of the same length:

   ```ibex
   extern fn winsorize(x: Series<Float64>, limit: Float64) -> Series<Float64>
       from "stats.hpp";

   trades[update { px = winsorize(price, 3.0) }]
   ```

   This is the native basis for user-defined functions (UDFs), including
   Python UDFs registered through the Python bindings.

Slice 1 builds the ABI slots and lowering that slice 2 reuses. CSV gives it a
real consumer, so it lands first.

There are no Ibex users to preserve. The CSV `nulls: String` mini-language is
replaced outright, without an overload or deprecation path.

## Where things stand (2026-11-30)

- `ExternArgs` (`include/ibex/runtime/extern_registry.hpp`) is a class of
  positional slots. A scalar sits in `slots_`; a resource or table occupies its
  position and is read with `resource(i)` / `table(i)`. A column argument
  follows the same pattern. It does **not** need the
  `std::variant<ScalarValue, ColumnValue>` vector this plan once proposed.
- Built-in enums have shipped (`RoundMode`, `kBuiltinEnums` in
  `src/core/enums.cpp`). The enum phases of the earlier plan are done and have
  been removed from this one.
- Row-local extern calls run row by row: `eval_extern_values`
  (`src/runtime/extern_call.cpp`) evaluates each argument as a column over a
  `RowRange` (`eval_arg_columns`), then calls `fn->func` once per row
  (`row_args`). It is reached from the generic call path in
  `src/runtime/expr.cpp` (`eval_extern_values(call, input, range, ctx)`).
  A column function plugs in at exactly this point: one call per range instead
  of one per row.
- Extern parameter binding happens in `bind_extern_call_args`
  (`src/parser/lower.cpp`). It binds expression positions only and drops the
  parameter types.
- SPEC.md §11.2–11.3 says Series parameters and Series returns are
  unsupported, and that externs are scalar functions applied element-wise.
- CSV: `libs/csv/csv.ibex` declares `nulls: String = ""`, parsed by
  `csv_detail::csv_parse_null_spec` (`libs/csv/csv.hpp`).

## Decisions

### 1. The public type is `Series<T>`

`Column<T>` remains an alias. A typed empty default (`nulls: Series<String> = []`)
takes its element type from the parameter, not from the general
unannotated-empty-list `Int64` default.

### 2. Column arguments are positional `ExternArgs` slots

Add `push_column(std::shared_ptr<const ColumnValue>)` and
`column(i) -> std::shared_ptr<const ColumnValue>`, mirroring `push_table` /
`table(i)`. Reading a column slot as a scalar throws, as it does for a table.
Add one checked helper for plugin authors, such as `column_as<T>(i)`, that
returns the typed column or a readable error. Plugins should not hand-roll
variant checks.

`ColumnValue` carries storage and validity together, so nulls survive the
boundary. Do not expose `std::vector<std::string>` or other erased forms.

### 3. Two kinds of `Series<T>` parameter, chosen by the return type

- **Whole-value (slice 1):** the extern returns a scalar, a table or a
  resource. A `Series<T>` argument is one complete value, such as an array
  literal, a `let`-bound series or a one-column expression. It is evaluated
  once, where top-level extern arguments are evaluated today
  (`eval_extern_args`, table sources, table consumers, the REPL).
- **Column function (slice 2):** the extern returns `Series<T>`. Its
  `Series<T>` arguments are *row expressions* of the surrounding clause. Its
  scalar arguments must be row-invariant (literals, `let` scalars, scalar
  expressions over them), checked at lowering.

The return type alone decides which kind a call is. A whole-value `Series<T>`
argument in a row-local position is a lowering error that names the parameter.

### 4. Column function contract

- **Length-preserving.** The output has exactly as many rows as the input
  range. The runtime checks this after every call; a mismatch is an error, not
  a truncation.
- **Boundary-independent.** The runtime may split rows into ranges however it
  likes: chunks, morsels, parallel workers. A function whose result depends on
  where the ranges split is incorrect by contract. Order-dependent or
  whole-column logic (cumulative sums, ranks, normalization by a global mean)
  is not a column function. It belongs to a future reduction/window UDF, which
  is out of scope here.
- **The function owns nulls.** Unlike scalar externs, which reject a null
  argument before the call, a column function receives validity and decides
  what nulls mean. Its output validity is used as returned.
- **The result type is declared.** The returned column must match the declared
  `Series<T>` element type exactly, or the call fails.

### 5. Registry entry

Column functions do not fit `ExternValue` (`Table | ScalarValue | StreamTimeout |
ResourcePtr`). Widening that variant would touch every caller. Add instead:

```cpp
using ExternColumnFn =
    std::function<std::expected<ColumnValue, std::string>(const ExternArgs&, std::size_t rows)>;
// ExternFunction gains: ExternColumnFn column_func;
// ExternReturnKind gains: Column
void register_column(std::string name, ScalarKind element, ExternColumnFn func);
```

`rows` is passed explicitly, so a function with only scalar arguments still
knows the output length.

### 6. Parallelism follows declared effects

A column function declared `effects {}` (no tracked effects) may run
concurrently on several workers. With the conservative default effects it runs
serially, one range at a time, in row order. Phase 0 checks how row-local
scalar externs are scheduled today and reuses that gate rather than adding a
new one.

### 7. Native codegen

Phase 0 finds out how scalar externs inside expressions reach programs built by
`ibex_compile`. If codegen dispatches through the registry as `interpret()`
does, column functions follow for free. If it emits direct calls, emit a direct
call taking `const ibex::Column<T>&` arguments and returning `ibex::Column<T>`.
In both cases the REPL, whole-script evaluation and `ibex_compile` must accept
the same set of programs.

## Work plan

### Phase 0: map and lock the boundary (shared)

1. Inventory every construction and consumption of `ExternArgs`: 262 uses in
   31 files. The heavy ones are `tests/test_repl.cpp`, `tests/test_interpreter.cpp`,
   `libs/adbc`, `libs/data_gen`, `src/repl/repl.cpp`, `src/runtime/extern_call.cpp`
   and `src/runtime/materialized_node.cpp`. Classify each site as a scalar
   path, a table/resource path or a stream path.
2. Find how row-local externs are scheduled (serial or parallel, and whether
   effects decide it), and how they reach `ibex_compile` output.
3. Baseline tests: scalar extern calls, named/default binding, the current CSV
   string spec, the generated `csv::read` call, and a row-local scalar extern in
   `update` across several chunks.

### Slice 1: whole-value `Series<T>` arguments

**1.1 ABI.** Add `push_column` / `column(i)` / `column_as<T>(i)` to
`ExternArgs`. Pass ownership by `shared_ptr<const ColumnValue>`, so no caller
borrows from a temporary that dies during the call.

**1.2 Lowering.**
- Accept `Series<T>` as an extern parameter type, with a typed `[]` default.
- Keep parameter types through `bind_extern_call_args` (today it returns only
  `const Expr*` positions).
- Lower a whole-value series argument from: a homogeneous array literal; a
  `let`-bound series; an empty literal typed by the parameter; a one-column
  table expression, where the existing series-extraction rules allow it.
- Represent it explicitly in IR, not as a string or a synthetic `Table`: either
  a series-value `ir::Expr` variant or an argument wrapper on
  `ExternCallNode` / `CallExpr`. Pick the smallest form that can also hold a
  non-literal series. Update cloning, printing, schema/source-key logic and
  every visitor.
- Reject a wrong element type and a scalar passed to a `Series<T>` parameter
  before IR is produced.

**1.3 Interpreter and REPL.** `eval_extern_args`, table sources, table
consumers and the REPL extern paths evaluate each argument according to its
declared type: scalars as `ScalarValue`, `Series<T>` as a column slot. Stream
source/sink setup either supports series arguments with the same semantics or
rejects them at lowering with a targeted message. It must never call
`scalar_from_expr` on a column.

**1.4 Codegen.** Materialize a typed column before the direct extern call:
escaped string literals and correct validity, with `const ibex::Column<T>&`
parameters. Let-bound series must not be materialized twice or leave a
dangling reference.

**1.5 CSV.**
- `libs/csv/csv.ibex`: `nulls: Series<String> = []`.
- Replace `csv_parse_null_spec(std::string_view)` with a constructor from
  `Column<std::string>`:
  - `"<empty>"` sets `null_if_empty`;
  - every other string is an exact, case-sensitive token, and commas inside a
    token are literal;
  - duplicates are harmless;
  - a null element is an error.
- Update the C++ overloads, the plugin registration (messages say
  `Series<String> nulls list`) and internal test helpers. Remove the
  comma-splitting parser.
- An empty list keeps the chunked/lazy reader eligible. A non-empty list keeps
  today's eager fallback unless the chunked reader can apply the same options.

**1.6 Docs.** SPEC.md §11.2–11.3 (series parameters), `docs/index.html`,
`docs/io.html`, `docs/reference.html`, `docs/getting-started.html`, the README,
examples, notebooks and `csv.hpp` comments: every `"<empty>,NA"` becomes
`["<empty>", "NA"]`. Explain `"<empty>"` once in the CSV docs, and add a
one-line migration note.

### Slice 2: column functions

**2.1 Declarations.** Allow `-> Series<T>` on an extern. Lowering checks that
at least one parameter is `Series<T>` or that the call sits in a clause with a
row count. It also checks that scalar arguments are row-invariant (decision 3).

**2.2 Registry.** Add `ExternReturnKind::Column`, `ExternColumnFn` and
`register_column` (decision 5). Bind the plugin host state the way the other
`register_*` functions do (interrupt flag, warning sink).

**2.3 Runtime.** In `eval_extern_values`, or a sibling that the generic call
path in `src/runtime/expr.cpp` dispatches to, a `Column` function:
1. evaluates its `Series<T>` arguments with `eval_arg_columns` over the range;
2. passes them as column slots and its scalar arguments as scalars;
3. makes one call per range;
4. checks the output's length and type;
5. returns the column directly, not through `std::vector<ScalarValue>`. The
   current per-row result vector would undo the point of the feature.

Check the other places extern calls are evaluated (`kernel_filter.cpp`,
`kernel_update.cpp`, `filter.cpp`, `update.cpp`, `map_chunked.cpp`) for fast
paths that classify a call as native or row-wise. A column function must never
be mistaken for either.

**2.4 Scheduling.** Apply decision 6 and test both arms: an `effects {}` function across
workers, and a default-effects function serial and in row order.

**2.5 Codegen.** Apply decision 7.

**2.6 Docs.** SPEC.md §11: the column function contract (decision 4), where
calls may appear, null ownership and effects. Add an `.ibex` example and update
`docs/index.html`.

### Slice 3: Python UDFs (sketch, to be planned once slice 2 lands)

- `ibex_pyarrow` gains a way to register a Python callable as a column
  function, with declared argument and return types. Data crosses as Arrow
  arrays through the C data interface, zero-copy where the layout allows. The
  trampoline takes the GIL for each call. Python column functions therefore
  default to serial execution, whatever their declared effects.
- The `ibex` Python package can then offer `ibex.udf(fn, return_dtype=...)` in
  its own expression API, which it fully controls.
- **IbexEngine (Polars) caveat:** visitor 16.2 never exposes the callable of a
  stock `map_batches` / `map_elements` (`NotImplementedError("anonymousfunction")`).
  Those keep the plan-split route: Ibex runs the subtree below the UDF through
  `NodeTraverser.set_udf`, and Polars runs the UDF and everything above it.
  Native execution of Polars-side UDFs would need an Ibex-owned expression
  constructor that the visitor can see, such as a Polars plugin function
  (`ffi_plugin`). Polars loads that library at plan time. Spike this before
  committing to it.

## Test matrix

| Area | Required cases |
| --- | --- |
| Parser/lowering | `Series<String>` parameter with typed `[]` default; literal list; let-bound list; named argument; wrong element type; scalar passed to a series parameter; whole-value series in a row-local position rejected; column function with a non-invariant scalar argument rejected |
| ABI | Scalar externs unchanged; `column(i)` delivers values and validity intact; reading a column slot as a scalar throws |
| CSV | `""`, `NA`, `null`, ordinary strings, a token containing a comma, duplicates, a null element (error); null bitmaps correct for Int64/Float64/Bool/String inference; an empty list keeps the chunked path |
| Column functions | Multi-chunk input matches a single-range reference; length mismatch and wrong output type are errors; nulls in and out; `effects {}` runs in parallel and default effects run serially in order; used inside `select`, `update` and `filter` |
| Paths | REPL, whole-script and `ibex_compile` agree on every case above |
| Docs | Every rendered example parses as shown |

## Acceptance criteria

1. `csv::read("cars.csv", nulls = ["<empty>", "NA", "null"])` gives identical
   typed nulls in the REPL, the interpreter and a transpiled executable, and
   `nulls = "<empty>,NA"` is rejected.
2. A test plugin with an arbitrary `extern fn` receives a `Series<String>`
   without CSV-specific lowering or ABI exceptions.
3. A test plugin column function used in `update` over a multi-chunk table
   produces the same column as a single-range reference, in every execution path.
4. No regression in any scalar extern, table consumer, stream or plugin test.
   Full debug `ctest`, the E2E plugin checks and the relevant release parity
   checks pass. Bundled plugins are rebuilt after the public header change.
5. Row-local scalar externs sit on a hot path. Compare an affected release
   workload with `benchmarking/compare_ibex_git.sh` and report the baseline and
   result even if nothing changed.

## Out of scope

- `List<T>` as a new collection type; this work uses `Series<T>`.
- Reduction and window UDFs (`Series<T> -> T` under `by`, order-dependent
  column logic). Decision 4 excludes them from column functions on purpose.
- Backward-compatible parsing of the old comma-separated `nulls` string.
- `Series<Enum>`.
- Moving other plugins to series arguments speculatively. CSV is the only
  required consumer of slice 1.
