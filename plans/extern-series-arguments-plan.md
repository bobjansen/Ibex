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
- The earlier plan's enum work is dropped. Its first half, `round` taking a
  typed enum member, shipped as the built-in `RoundMode` (SPEC §3.7,
  `kBuiltinEnums` in `src/core/enums.cpp`). Its second half, enum-typed
  *extern* parameters passed as integral discriminants, never shipped. It is
  not needed for Series arguments or UDFs and is now out of scope.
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

Phase 0 findings (2026-11-30):

- **Extern calls in expressions are always serial, over the whole input.**
  Every expression gate refuses an unknown callee: `is_range_native_expr`
  (`src/runtime/filter.cpp`, "an extern, which this evaluator does not run"),
  `is_subset_evaluable_expr` / `no_call_of_kind` (`src/ir/expr_predicates.cpp`)
  and the bucket-local window check. So `evaluate_field_maybe_parallel`
  (`src/runtime/update.cpp`) never splits a field that calls an extern, and a
  row-local chain containing one never streams. The extern sees one
  `eval_extern_values` call over the whole input and is invoked row by row on
  one thread. The `map` clause is serial row by row by design
  (`materialized_node.cpp`, `expr_calls_extern`).
- **Effects play no part at run time.** `ExternFunction` and `ir::CallExpr`
  carry no effects. The serial schedule comes from the refusal above, not from
  declared effects. Removing the refusal in `filter.cpp` alone made an extern
  run on 8 threads (mutation-checked against the new baseline test).
- **Row-local externs were broken in `ibex_compile` output** (fixed in
  Phase 0.5). The emitter turns an expression call into
  `ibex::ops::fn_call("name", ...)`: only the name, no reference to the C++
  function. `ops::update` / `ops::filter` called `interpret()` with a null
  extern registry (`delegate` in `src/runtime/ops.cpp`), so the program
  transpiled, compiled and aborted with `unknown function in expression`.
  Table-valued `ExternCall` nodes are fine: they are emitted as direct C++
  calls, with literal, compile-time or `ops::scalar_arg(...)` arguments
  (`emit_raw_expr`).
- **An extern called directly in a `filter` predicate failed in every path,
  the interpreter included** (`t[filter f(x)]` → `unknown function in
  expression`; fixed in Phase 0.6). The filter evaluator never received the
  extern registry: `filter_table` and `compute_mask` /
  `compute_filter_selection` dropped it, though `eval_value_vec` (in
  `src/runtime/filter.cpp`) accepted one. A theta-join predicate still does not
  get one (`join_predicate_mask` in `join_internal.hpp`).
- **The REPL already binds extern arguments with their types.**
  `bind_call_arguments` keeps each `parser::Param`, and `eval_extern_arg` goes
  through `eval_scalar_for(expr, param.type, ...)`. The REPL also keeps
  let-bound series in a `ColumnRegistry`, and `eval_series_call` already
  returns `ColumnValue`. The lowering path (`bind_extern_call_args`) is the one
  that drops types.

`ExternArgs` construction sites, by kind:

| Kind | Sites |
| --- | --- |
| Scalars with no row | `eval_extern_args` (`extern_call.cpp`: ExternCall nodes, program preamble); chunked source args (`runtime_entry.cpp`, `build_operator`); stream source/sink args (`materialized_node.cpp`); REPL scalar, table, lazy-table and resource-aware calls (`repl.cpp`, `eval_extern_arg` / `push_resource`); `literal_args` (`repl.cpp`) |
| Table consumers | REPL first-argument table call (`repl.cpp`); `interpreter.cpp` table consumer; `call_table_extern` (`extern_call.cpp`) |
| Row by row | `eval_extern_values` / `row_args` (`extern_call.cpp`); the `map` clause's per-row loop (`materialized_node.cpp`) |
| Plugins | `libs/*` read scalars, resources and tables only. `adbc` and `data_gen` are the largest consumers. Nothing reads a column today |
| Codegen | ExternCall nodes: direct C++ calls. Expression calls: `ops::fn_call` by name, broken (above) |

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

Do not expose `std::vector<std::string>` or other erased forms.

A whole-value `Series<T>` argument (slice 1) is **null-free**, like every extern
argument (SPEC.md §11.2): a null element is rejected before the call, so the
slot holds a bare column. Column functions (slice 2) own their nulls (decision
4) and will receive validity with the column.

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

### 6. Serial first; parallel only through an explicit, effect-aware flag

Slice 2 keeps today's schedule. A column function is refused by every
expression gate, as any extern is, so it gets one call over the whole
materialized input on one thread. For a Python UDF that means exactly one call,
which is what we want.

Parallel or streamed column functions are a later step with two
prerequisites:
- **Effects reach the runtime.** Lowering knows the declaration's effects;
  neither `ExternFunction` nor `ir::CallExpr` does. A column function may run
  concurrently only when its declaration is `effects {}` *and* its registration
  says the implementation is thread-safe. Python callables never say so.
- **A dedicated classification**, recognized by the gates by name: for example
  a `FnKind` for column functions consulted by `no_call_of_kind` and
  `evaluate_field_maybe_parallel`. **Do not** widen `is_range_native_expr` or
  `is_chunk_predicate_native` to admit calls: those evaluators cannot run
  externs, and widening them is a known trap (see the comments in
  `kernel_update.cpp` and `filter.cpp`).

The baseline test `E2E: a row-local scalar extern in a parallel update`
(`tests/test_e2e.cpp`) asserts the serial schedule. The change that adds
parallel column functions must update it deliberately.

### 7. Native codegen: give compiled programs an extern registry

Compiled programs evaluate expressions through `interpret()` (the `ops::*`
wrappers), so the fix is the registry, not direct calls. The generated program
builds an `ExternRegistry` holding each scalar extern its expressions call (and,
in slice 2, each column function) as a typed lambda over the header's C++
function, and publishes it with `ops::set_externs`, which every `ops::*` entry
point passes to the interpreter.

This fixed the existing row-local bug on its own, as a separate change before
slice 2 (Phase 0.5). The REPL, whole-script evaluation and
`ibex_compile` must accept the same set of programs.

## Work plan

### Phase 0: map and lock the boundary — DONE 2026-11-30

The inventory and findings are under "Where things stand". Baselines:
- Already covered: scalar extern in `select` (`tests/test_e2e.cpp`), REPL
  named arguments and defaults (`tests/test_repl.cpp`), the CSV string null
  spec (`tests/test_csv.cpp`, `tests/test_csv_parallel.cpp`), and the bound
  `csv::read` call emitted by codegen (`tests/test_codegen.cpp`).
- Added: `E2E: a row-local scalar extern in a parallel update`, which checks
  values, one call per row and the serial schedule over 1000 rows at 8 threads.

### Phase 0.5: row-local externs in `ibex_compile` — DONE 2026-11-30

- `ibex_compile` passes the emitter every extern with a scalar result and
  scalar parameters (`Config::scalar_externs`, with the C++ type of each
  parameter). The emitter records the ones an emitted expression calls
  (`note_call`, from both `emit_expr` and `emit_filter_expr`). It then defines
  `_ibex_register_externs()` after `main`, which registers each as a lambda over
  the header's function, and `main` calls it before the query.
- `ops::set_externs` publishes that registry, and every `ops` entry point
  passes it to `interpret()` / `evaluate_*`.
- `ops::extern_result<Kind>` converts the C++ result to the declared kind: an
  empty `std::optional` is a typed null, and a `std::expected` error fails the
  call. `ops::call_extern` turns a thrown exception, including a wrong argument
  type, into a call error.
- Programs with no scalar externs emit exactly what they did before.
- Tests: `tests/test_codegen.cpp` (`[codegen][extern]`), and the parity effect
  case `row_local_externs`. The latter uses a test-only plugin,
  `tests/parity/plugins/parity_scalar.{hpp,cpp}` (target
  `ibex_parity_scalar_plugin`), so the interpreter and the transpiled program
  call the same C++.

### Phase 0.6: externs in `filter` predicates — DONE 2026-11-30

- `compute_mask` and `compute_filter_selection` take a **required** `externs`
  argument, with no default, so no caller can drop it silently again.
  `filter_table`, `filter_project_table`, `filter_table_limit` and
  `kernel::filter_chunk` / `filter_project_chunk` / `filter_limit_chunk`
  thread it through. The chunked filter, filter-project, filter-head and
  filter-tail operators (`map_chunked.cpp`) keep it, and so does the general
  `where` guard (`apply_guarded_update`).
- Paths behind a gate that refuses extern calls pass `nullptr` explicitly, with
  a comment saying which gate: range-native predicates (`filter_table_range`,
  the two-phase pipeline filter, range-split `where` guards), chunk-native
  predicates (`filter_chunk_range_native`), scan-pushed conjuncts
  (`filter_selection`, subset-evaluable), and the direct update kernels.
  `make_direct_case_plan` falls back to the general path when a condition
  calls an extern.
- Still unthreaded: theta-join predicates (`join_predicate_mask` passes
  `nullptr`).
- Tests: `E2E: an extern in a filter predicate` covers a bare filter,
  filter + select, head, tail, filter→update→select, `where` and `case`; it
  fails with the registry dropped in `filter_chunk` again (mutation-checked).
  The `row_local_externs` parity case now filters on externs too.

### Slice 1: whole-value `Series<T>` arguments — DONE 2026-11-30

- **ABI.** `ExternArgs::push_column` / `column(i)` / `column_as<T>(i)`
  (`extern_registry.hpp`), a `shared_ptr<const ColumnValue>` slot per argument.
- **IR form.** No new `ir::Expr` alternative. A series argument is a call
  `__series(e0, e1, ...)` of literal elements, with a typed null as the named
  argument `__kind`, so `[]` keeps its element type. The helpers
  `ir::make_series_arg` / `as_series_arg` / `series_arg_kind` live in
  `node.hpp`. Because it is an ordinary `CallExpr`, no visitor needed updating.
  The reader-coalescing keys (`extern_sources.cpp`, `schema.cpp`) encode its
  elements, so identical `csv::read(p, nulls = [...])` calls still share one
  source.
- **Lowering.** `lower_extern_arg` / `lower_series_arg` (`lower.cpp`) are used
  at every place extern arguments are lowered: `lower_extern_args`, sinks and
  stream sources. Accepted: a list literal, a `let`-bound list literal
  (`series_lets_`, any element type), or a REPL compile-time string list.
  Elements are checked for type (an integer list widens to `Series<Float64>`)
  and nulls; a scalar for a series, or a list for a scalar, is rejected. A call
  with a series parameter inside a clause is rejected, naming the parameter.
  `Series<Decimal>` is not supported. One-column table expressions are not
  accepted; that is deferred until something needs them.
- **Runtime.** One public `evaluate_extern_args` (`extern_call.cpp`) serves
  ExternCall nodes, chunked sources (`runtime_entry.cpp`), stream source and
  sink arguments (`materialized_node.cpp`) and the REPL's whole-script
  `literal_args`.
- **REPL.** `push_extern_arg` (`repl.cpp`) replaces `eval_extern_arg` at
  every extern call site, including the resource-aware one. It accepts the
  same two forms as lowering: a list literal (via `eval_series_literal`, typed
  by the parameter) or a name bound to a list.
- **Codegen.** `emit_raw_expr` writes a series argument as
  `ibex::Column<T>{T(e0), ...}`. `ibex_compile` skips a list `let` as a scalar
  binding (`scalar_bindings.hpp`).
- **CSV.** `nulls: Series<String> = []`. `csv_null_options(Column<std::string>)`
  replaces the comma-splitting `csv_parse_null_spec`. Elements match exactly
  (no trimming), and `"<empty>"` or `""` means an empty field. The plugin
  parses its arguments once (`csv_read_args`) for the eager, lazy and chunked
  entries. Every `csv::read` in docs, examples, scripts and notebooks now passes
  `nulls` as a list and the other options by name.
- **Fixed on the way:** a list literal passed to a scalar extern parameter sent
  the REPL into unbounded recursion (a segfault). It is now an error.
- **Tests.** `REPL passes a Series extern argument as one column`
  (`test_repl.cpp`), `E2E: a Series extern argument reaches the extern as one
  column` (`test_e2e.cpp`), `lower/codegen: a Series extern argument is emitted
  as one column` (`test_codegen.cpp`), `Read CSV - nulls list elements match
  exactly` (`test_csv.cpp`), and the parity effect case `series_args`.

### Slice 2: column functions — DONE 2026-11-30

- **Declarations.** An extern declared `-> Series<T>` (T not Decimal) is a
  column function. In a clause, `lower_column_function_call` (`lower.cpp`)
  binds its arguments by declaration (names, defaults). Each `Series<T>`
  argument is lowered as a row expression and wrapped as
  `__column(expr, <null of T>)` (`ir::make_column_arg` / `as_column_arg` /
  `column_arg_kind`, `node.hpp`), so the runtime tells column arguments from
  scalar ones and knows the declared element type without the declaration. A
  list where a row expression is expected, and a table or resource parameter,
  are lowering errors. Scalar arguments are checked at run time: each is
  evaluated once with no row, so one that reads a column fails with "must be
  the same for every row". `is_scalar_extern_call` excludes column functions,
  so a statement never runs one as an ExternCall (`invoke_extern_call` refuses
  one too).
- **REPL.** The REPL lowers each statement alone, so `LowerContext` gains
  `series_extern_decls` (externs that take or return a Series), which the
  lowerer adds through `declare_externs`. This also makes the slice-1
  "whole-value Series parameter inside a clause" error name its parameter in
  the REPL.
- **Registry.** `ExternReturnKind::Column`, `ExternColumn` (column plus
  validity), `ExternColumnFn(const ExternArgs&, std::size_t rows)` and
  `register_column(name, element kind, fn)`. Column slots now carry validity
  (`push_column(col, validity)`, `column_validity(i)`), and
  `columns_validity(rows)` gives the null-in/null-out validity.
- **Runtime.** `eval_extern_column` (`extern_call.cpp`) is reached from the
  extern branch of `eval_call_columns` (`expr.cpp`). It evaluates each column
  argument with `evaluate_field` over the range and converts it to the declared
  kind (categorical becomes String, Int widens to Float64). It evaluates scalar
  arguments once, makes one call, and checks the result's length, validity
  length and element kind. `infer_expr_type` gives a column function its
  registered kind. Filters, `where` guards and aggregates reach it through
  `evaluate_field`, with the extern registry threaded through since Phase 0.6.
- **Scheduling.** Serial, unchanged (decision 6): every gate still refuses an
  extern callee, so one call covers all the rows a clause evaluates.
- **Nulls (decision 4, settled).** The registry-level function (a plugin, and
  slice 3's Python UDFs) owns nulls: it receives each argument's validity and
  returns its own. A compiled program's generated wrapper
  (`ops::call_column_extern`) calls a header function taking
  `const ibex::Column<T>&` and returning `ibex::Column<T>`, and applies
  null-in/null-out. A header function that returns `runtime::ExternColumn`
  sets its own validity.
- **Codegen.** `Config::ScalarExtern` gains `column` / `series_params`, and
  `ibex_compile`'s `scalar_extern` admits column functions (Int32/Float32
  series map to the 64-bit column types). The generated registry calls
  `register_column` with `ops::column_arg<T>(args, i)` for column arguments.
- **Docs.** SPEC.md §11.2–11.3 (the column function contract),
  `docs/index.html`, and `examples/column_functions/`: a header, a plugin, a
  script and a README that runs it in the REPL and as a compiled binary.
  `scripts/ibex-build.sh` now also searches the script's own directory for
  headers.
- **Tests.** `E2E: a column function is called once over the rows` (one call
  and one thread over 1000 rows at 8 threads; null in, null out),
  `E2E: column function results and arguments are checked`, `REPL calls a
  column function declared in an earlier statement`, `lower/codegen: a column
  function is registered with a column wrapper`, and the parity effect case
  `column_functions` (update, filter, a grouped aggregate, a categorical
  string column, a null row).

### Slice 3: Python UDFs

Goal: a Python function can be a column function. It works from the `ibex`
Python package, from Polars code collected on `IbexEngine`, and, as a
fallback, for unmodified Polars `map_batches` / `map_elements`. Slice 2
already did the engine work: a Python UDF is a column function registered by
the bridge instead of a plugin.

#### Findings that shape it (2026-11-30)

- **The bridge.** `ibex_pyarrow` runs queries through a fresh
  `ExternRegistry` per call (`execute_pipeline`, `execute_pipeline_stream`,
  `execute_pipeline_parquet`, plus the session functions). The stream and
  Parquet variants release the GIL around the query; **`execute_pipeline` does
  not**. A column function may run on an engine worker thread, so a Python
  trampoline that takes the GIL there would deadlock against a caller that
  still holds it while waiting. Every entry point that can reach a Python UDF
  must release the GIL around the query.
- **Arrow crossing.** `export_result_table_or_none` / `wrap_arrow_export`
  export a `Table` through the C data interface, and
  `try_build_runtime_table_from_arrow` imports one. A UDF argument is a
  `shared_ptr<const ColumnValue>` slot while `ColumnEntry::column` is a
  `shared_ptr<ColumnValue>`: exporting an argument without a copy needs a
  one-column Table that shares the slot's column. Copying is acceptable for the
  first version.
- **The `ibex` package** (`python/ibex/_lower.py`) renders its expressions as
  Ibex source text, binding literals as `^name` scalars. A UDF can render as a
  call of a generated `extern fn __ibex_udf_<n>(...) -> Series<T> from "";`
  declared at the top of the source, registered as a column function in that
  call's registry. A declaration with an empty `from` loads no plugin.
- **Polars' visitor and plugin functions (spike).** Visitor 16.2 does expose
  a Polars plugin-function expression. A minimal C library exporting
  `_polars_plugin_get_version` (Polars 2.2.0 accepts 0 or 1, major version 0;
  `0x10000` is "plugin version 1" and rejected),
  `_polars_plugin_get_last_error_message` (must return "" on success) and
  `_polars_plugin_field_<name>` (fills an ArrowSchema, and **must set
  `private_data` non-null**, or Polars reports "the plugin failed") let
  Polars resolve the schema at plan time. `view_expression` then returns
  `Function` with
  `function_data = ('ffi_plugin', '<library path>', '<name>', <kwargs pickled by Polars>, <is_elementwise>)`
  and `input` = the argument expression nodes. The spike's sources are not
  kept; this paragraph is the record.
- **Stock `map_batches` / `map_elements`** stay invisible
  (`NotImplementedError("anonymousfunction")`). For those, the only route is
  the plan split (3.4).

#### Decisions

- **One bridge primitive.** `ibex_pyarrow` takes `udfs={name: (callable,
  return_type)}` on every execute entry point and registers each with
  `register_column`. Arguments cross as `pyarrow.Array`s of exactly the rows
  passed, with their nulls. The result is anything Arrow can import (a
  `pyarrow.Array` / `ChunkedArray`, or an object with `__arrow_c_array__`),
  checked for length and type by `eval_extern_column`. Each frontend wraps the
  user's function to its own types: `ibex` passes pyarrow arrays, and
  `ibex_polars` passes `pl.Series` (`pl.from_arrow`, no copy).
- **A UDF's name is its process-wide identity.** One table, in a small Python
  module both frontends share (`ibex._udf`), maps `(function, return type)` to
  an id. The id is assigned once and never reused, and the table holds strong
  references, so an id cannot outlive its function. A UDF's Ibex name is
  `__ibex_udf_<id>`. A name is never numbered per query: the session entry
  points keep one registry across calls, and `register_*` overwrites
  (`insert_or_assign`). With per-query numbers, a lazy `let` whose plan calls
  `__ibex_udf_0` would, after a later query reused that number, silently call
  another function. With process-wide ids the same name always means the same
  function, and registering it again is a no-op. The module also draws a
  random **process token** when it is imported; 3.2 uses it to recognize a plan
  that came from another process.
- **The bridge guards the names it registers.** It accepts only names starting
  with `__ibex_udf_`. It refuses one that names a built-in function (the
  evaluator resolves built-ins first, so a UDF named `abs` would never run) or
  one already registered to a different function (a first-party extern such as
  `csv::read`, or another UDF). The same name with the same function is
  accepted as is. Leading underscores are reserved only by convention (SPEC.md
  §2.3), so this check, not the language, keeps generated names apart. A user
  `fn` with a generated name would shadow the extern; Python-generated source
  declares no `fn`s, so the prefix is enough while that holds.
- **Every UDF parameter is a Series.** Polars UDFs take expressions, and
  constants go in through `functools.partial` or a closure. Scalar parameters
  can come later.
- **Nulls** reach the Python function and come back from it (decision 4). A
  Polars user's `map_batches` function already sees nulls.
- **Strings.** The runtime decodes a categorical argument to String before the
  call (slice 2). Passing dictionary arrays is a later optimization.
- **Errors.** An exception from the UDF is caught in the trampoline, the call
  fails, and the bridge re-raises the original exception once the query stops,
  as `execute_pipeline_stream` does for `on_batch`. KeyboardInterrupt during a
  UDF stops the query.
- **Scheduling.** Serial, unchanged, for the first version. The assumption
  that "the GIL makes parallel Python pointless" was **wrong** (measured in 3.5):
  NumPy ufuncs release the GIL, so Polars' per-morsel `map_batches` calls
  overlap. Opt-in parallel calls are follow-up 3.6.
- **No ibex_compile path.** Python UDFs exist only where Python runs the query.

#### Phases

**3.0 Bridge — DONE 2026-11-30.**
- **GIL.** Every query entry point (`eval_table`, `eval_file`,
  `session_eval_table`, `session_eval_file`, `execute_pipeline`,
  `execute_pipeline_stream`, `execute_pipeline_parquet`) runs the query with
  the GIL released. The non-streaming ones go through `run_without_gil`, which
  turns a thrown exception into the error before `Py_END_ALLOW_THREADS`. Today
  a column function always runs on the calling thread (the serial gates keep it
  off the pool), so the deadlock was latent. The test therefore checks the
  release itself: a Python thread keeps about 0.9 of its idle pace during a
  long native query, against under 0.1 with the release removed
  (mutation-checked).
- **`udfs={name: (callable, result type)}`** on every entry point.
  `parse_udfs` takes the result type as an Ibex type name (`Int64`, `Float64`,
  `Bool`, `String`, `Date`, `Timestamp`). `register_udfs` registers each as a
  column function. The trampoline takes the GIL, passes column arguments as
  `pyarrow.Array`s (copied through a one-column Table for now) and scalar
  arguments as int, float, bool or str. It reads the result through
  `pyarrow.table({"v": result})` (any Array, ChunkedArray, list or NumPy
  array), or `pyarrow.array(result)` failing that. Every Python object is
  released before the GIL: an earlier version let `OwnedPyObject`s die after
  `PyGILState_Release` and crashed.
- **Errors.** A UDF's exception is recorded (`UdfErrors`) and re-raised as
  itself once the query stops, ahead of the stream's `on_batch` error.
- **Names** (decision above). `__ibex_udf_` prefix only; built-in names
  refused. In a session, `SessionState::udfs` keeps each name's function: the
  same function again is kept, another is refused. A name an extern already has
  is refused. `reset_session` clears them.
- **Sessions and column functions.** `eval_table_in_session` now keeps every
  extern declaration (`SessionState::extern_decls`) and passes the ones that
  take or return a Series to the lowerer (`series_extern_decls`). Without that,
  a column function declared in a session could not be called there.
- **Tests.** `check_udfs` in `python/test_ibex_pyarrow.py` (the
  `ibex_pyarrow_smoke` ctest) covers: nulls in and out; a categorical column
  passed as strings; a scalar argument; one call over the rows; filter and a
  grouped aggregate; the stream and eval entry points; wrong length, wrong type
  and an exception re-raised as itself; the name checks; the session rules; and
  the GIL rate check.
- **Not yet.** Zero-copy argument export, and passing a categorical as a
  dictionary array.

**3.1 `ibex` package — DONE 2026-11-30.**
- `python/ibex/_udf.py` is the shared process-wide table: `register(function,
  return_type)` gives one `Udf` per (function, Ibex result type), with ids that
  are never reused. It also holds `PROCESS_TOKEN` for 3.2. Result types are
  pyarrow int64, float64, bool_, string / large_string, date32 and
  timestamp("ns").
- `ibex.udf(fn, return_type)` returns a callable that builds
  `Expr("udf", (id, *args))`. Arguments are expressions, column names or
  literals; reductions are refused.
- `_lower.py` renders `__ibex_udf_<id>(args...)`. It declares each UDF once per
  query, as `extern fn ... (a0: Series<T>, ...) -> Series<R> from "";` with
  argument types from the inferred schema. A frame with a UDF is therefore
  typed even when it is not validated. Calling one UDF with different argument
  types in one query is refused. The declarations open the program, prepended
  at the outermost `lower()` only, because joins and caches recurse. `lower()`
  now returns `(source, tables, scalars, udfs)`, and `execute_table` passes
  `udfs` to the bridge.
- Tests: `UdfTests` in `python/test_ibex_lazy.py` cover update, filter (on a
  UDF of an expression) and a grouped aggregate, each one call; nulls; a
  categorical as strings; Bool and Date; a literal argument; process-wide ids
  (same function, same id; a frame keeps its UDF after another ran); and the
  errors.
- Docs: a UDF section in `python/ibex/README.md`.

**3.2 `ibex_polars`: native UDFs on `IbexEngine` — DONE 2026-11-30.**
- `ibex_pyarrow` exports the plugin symbols itself, with explicit default
  visibility: `_polars_plugin_get_version`, `_polars_plugin_get_last_error_message`,
  and a field/exec pair per result type (`ibex_udf_int64`, `float64`, `bool`,
  `string`, `date`, `datetime` (ns)). The field function names its output after
  the first input, owns that name through `private_data` (which Polars requires
  to be non-null), and clears the error. The exec function only sets "runs
  only on IbexEngine". **The version must be 0.1 (`1`)**: with 0.0, Polars
  2.2.0 refuses any String argument ("a different 'binary/string' layout"),
  which the spike, using a Float64 argument, had not shown.
- `ibex_polars.udf(fn, return_dtype)` (`python/ibex_polars/_udf.py`) registers
  in the shared `ibex._udf` table. `register` gained `frontend=` (identity is
  function, type and frontend) and `adapt=` (the stored callable wraps the
  user's function to take `pl.Series` and return Arrow). It then builds
  `register_plugin_function(plugin_path=ibex_pyarrow.__file__, ...)` with
  kwargs `{"id", "process"}`.
- `udf_from_plugin` reads a visitor `ffi_plugin` tuple. Another library or
  name is not ours (None). Kwargs are unpickled with `find_class` refused; a
  foreign token or an unknown id is a ValueError. The adapter turns an Ibex UDF
  into `Expr("udf", ...)` and keeps any other plugin unsupported.
  `Adapter.compile()` returns the UDF table as an eighth value, which
  `collect`, the streamed sink and the native Parquet sink pass to the bridge.
  Benchmark scripts that unpack `_prepare` were updated.
- A plan with the expression serializes: it carries only the id and token,
  not the function. Read back where the token differs, it is refused (tested
  through a real `serialize` / `deserialize`).
- Tests: `UdfTests` in `python/test_ibex_polars.py`. Frames equal Polars'
  `map_batches` / native reference for `with_columns`, a filter on a UDF of an
  expression, and a grouped sum. Also covered: a categorical argument as
  String, nulls, Date and Boolean results, an unsupported dtype, the
  stock-engine error, the exception as itself, and foreign-token, unknown-id,
  hostile-pickle and foreign-library expressions.
- Docs: a UDF section in `python/ibex_polars/README.md`, whose Scope no longer
  lists UDFs.

**3.3 Plugin ABI guard — DONE 2026-11-30.** `plugin_abi_problem()`
(`python/ibex_polars/_udf.py`) builds one probe expression with a Float64 and
a String argument. It checks that Polars resolves its schema (the version
handshake and the field ABI, including the String case 0.0 got wrong). It then
checks that the visitor shows `Function` with
`('ffi_plugin', <this module>, 'ibex_udf_float64', <kwargs>, True)` and two
inputs, and that the kwargs read back through the restricted unpickler.
`check_plugin_abi()` caches a success and otherwise raises a `RuntimeError`
naming the cause and the Polars version the expressions are built against.
`ibex_polars.udf` runs it before building the first UDF, so an engine without
UDFs is unaffected. Tested: passes here; with the plugin path pointed at a
non-library, both the check and `udf()` raise.

**3.4 Unmodified Polars UDFs — DEFERRED 2026-11-30.** Running stock
`map_batches` / `map_elements` code on `IbexEngine` is not needed while
`ibex_polars.udf` covers the native case: rewriting `map_batches(f)` as
`ibex_polars.udf(f, dtype)(...)` keeps the whole query in Ibex. Two routes
exist for later:

- **Upstream visitor change (preferred if it lands).** Polars' visitor refuses
  these functions on purpose. On `main`,
  `crates/polars-python/src/lazyframe/visitor/expr_nodes.rs` has
  `AExpr::AnonymousFunction { .. } => Err(PyNotImplementedError::new_err("anonymousfunction"))`,
  and `nodes.rs` returns "opaque python mapfunction" / "opaque rust
  mapfunction" for `FunctionIR::OpaquePython` / `Opaque`. Polars closed both
  GPU-engine reports and pointed them at cuDF
  ([pola-rs/polars#27338](https://github.com/pola-rs/polars/issues/27338), not
  planned, April 2026;
  [#30189](https://github.com/pola-rs/polars/issues/30189), duplicate, November
  2026). cuDF's open request
  ([NVIDIA/cudf#23190](https://github.com/NVIDIA/cudf/issues/23190), July 2026,
  no PRs) names the same gap ("a small internal polars change, not API. The
  Rust IR visitor won't expose the UDF node to Python"), and its maintainers
  are lukewarm. If the visitor ever returns the Python callable, IbexEngine can
  run stock UDFs natively through the 3.0 bridge, with no split. Ibex could
  propose that change upstream, with cuDF's request as support.
- **The plan split (opt-in fallback).** `IbexEngine(udfs="polars")` would
  collect through Polars with a `post_opt_callback`. The callback marks the
  largest subtrees Ibex can translate (one bottom-up pass, with `Adapter` given
  Polars' visitor) and replaces each with an Ibex-executed scan
  (`NodeTraverser.set_udf`). Polars runs the UDFs and everything above them,
  and `explain()` shows the split. Measured 2026-11-30: `set_udf` replaced an
  interior subtree under both Polars engines, with results equal to Polars'.
  This is a partial fallback, which the README rules out today, and the same
  mechanism could offload any unsupported node. Taking it up is a product
  decision. Strict mode would stay the default.

**3.5 Docs and measurement — DONE 2026-11-30.**
- Docs: UDF sections in `python/ibex/README.md` (3.1) and
  `python/ibex_polars/README.md` (3.2, 3.3), the latter with the benchmark
  commands. `docs/polars-engine.html` lists `ibex_polars.udf` as supported, and
  its "Not yet" names stock `map_batches` / `map_elements` with the reason.
- Benchmark: `python/bench_polars_udf.py`. A NumPy UDF (`log1p(abs(x))`) and
  an identity UDF over 10M Float64 rows, in `with_columns` + sum and in a
  grouped sum. `ibex_polars.udf` on IbexEngine is compared with
  `map_batches(..., is_elementwise=True)` on Polars streaming, results checked
  equal, engines interleaved, medians of 9. The identity rows also time the
  query without the UDF. Release build, quiet box, even-CPU taskset,
  2026-11-30:

  | ms (10M rows) | Ibex UDF | Polars map_batches | Ibex, no UDF |
  | --- | ---: | ---: | ---: |
  | log_abs, with_columns+sum, 1 thread | 207.0 | 152.4 | |
  | log_abs, group_by sum, 1 thread | 224.8 | 217.6 | |
  | identity, with_columns+sum, 1 thread | 61.7 | 5.9 | 7.6 |
  | identity, group_by sum, 1 thread | 78.6 | 68.9 | 25.0 |
  | log_abs, with_columns+sum, 8 threads | 199.6 | 23.3 | |
  | log_abs, group_by sum, 8 threads | 203.9 | 41.5 | |
  | identity, with_columns+sum, 8 threads | 56.1 | 2.6 | 1.7 |
  | identity, group_by sum, 8 threads | 63.5 | 15.2 | 7.8 |

- **Findings.** The native UDF is slower than Polars `map_batches` today:
  - **Crossing cost.** About 54 ms per 10M Float64 rows (about 5 ns per row;
    identity 61.7 against 7.6 ms without the UDF). Timed from inside the UDF:
    50 ms pass before it is entered and 11 ms after it returns. Polars' own
    conversions (`to_arrow`, `pl.Series(arrow)`, `pa.table`) cost nothing. So
    the cost is Ibex's copies: `evaluate_field` materializing the column, the
    bridge copying it into a one-column `Table`, and `combine_chunks`; on the
    way back, `try_build_runtime_table_from_arrow`'s import.
  - **No parallelism.** At 8 threads Polars runs the elementwise UDF per
    morsel, and NumPy releases the GIL, so the calls overlap: 23 ms against
    Ibex's single serial call of about 200 ms.

**3.6 Follow-ups (from 3.5's measurements).**
1. **Zero-copy crossing — DONE 2026-11-30.** Three copies on the way in are
   gone:
   - `eval_extern_column` shares a bare column over every row whose stored
     type is already the declared element type, instead of materializing it
     through `evaluate_field`. Categorical-to-String and Int-to-Float64 still
     convert.
   - The bridge shares the argument into its export `Table`
     (`add_column_shared`, under the copy-on-write invariant).
   - A single exported chunk is passed as `chunk(0)`, not through
     `combine_chunks`.

   The way back was already zero-copy for Float64. A Float64 argument now
   reaches the function as the caller's own buffer (tested by address in
   `check_udfs`). Re-measured with `bench_polars_udf.py`, 10M rows, release
   build, ms:

   | | Ibex UDF | Polars map_batches | Ibex, no UDF |
   | --- | ---: | ---: | ---: |
   | log_abs, with_columns+sum, 1 thread | 152.4 (was 207.0) | 151.9 | |
   | log_abs, group_by sum, 1 thread | 170.0 (was 224.8) | 217.1 | |
   | identity, with_columns+sum, 1 thread | 7.7 (was 61.7) | 5.6 | 7.5 |
   | identity, group_by sum, 1 thread | 25.0 (was 78.6) | 69.7 | 24.8 |
   | log_abs, with_columns+sum, 8 threads | 146.1 (was 199.6) | 23.4 | |
   | log_abs, group_by sum, 8 threads | 150.2 (was 203.9) | 41.4 | |
   | identity, with_columns+sum, 8 threads | 1.6 (was 56.1) | 2.2 | 1.5 |
   | identity, group_by sum, 8 threads | 7.2 (was 63.5) | 14.8 | 7.4 |

   An identity UDF now costs nothing measurable over the query without it. At
   1 thread a NumPy UDF matches Polars, and its grouped form is faster. What
   remains at 8 threads is parallelism (item 2).
2. **Opt-in elementwise calls — DONE 2026-11-30.** `is_elementwise=` on
   `ibex.udf` and `ibex_polars.udf`, default `False`, as Polars'
   `map_batches`:
   - **Default: whole column.** One call over all the rows the clause
     evaluates, so `x - x.mean()` is fine. Polars calls a non-elementwise
     `map_batches` once per group in `group_by().agg()` and `over()` (checked
     on Polars 2.2), so `_lower._check_whole_column_udfs` refuses such a UDF
     there rather than answer differently. The plugin expression carries the
     flag, so Polars does not move filters past a whole-column UDF either.
   - **Elementwise.** `ExternFunction::elementwise`, set by
     `register_column(..., elementwise)`; the bridge takes a third `udfs=`
     tuple item. `is_splittable_column_call` is its own classification;
     `is_range_native_expr` still refuses externs. An `update` field that is
     one such call with an Int64/Float64 result splits through
     `evaluate_field_windows`, at two ranges per worker (a call has a fixed,
     GIL-serialized cost, so cache-sized morsels made about 150 calls on 10M
     rows: identity at 8 threads was 13.5 ms, with two ranges per worker
     7.4).
   - The registry key includes the flag: the same function declared both ways
     gets two ids.
   - Re-measured (10M rows, release, both sides `is_elementwise=True`, ms):

     | | Ibex UDF | Polars map_batches | Ibex, no UDF |
     | --- | ---: | ---: | ---: |
     | log_abs, with_columns+sum, 1 thread | 150.3 | 149.3 | |
     | log_abs, group_by sum, 1 thread | 167.9 | 212.7 | |
     | identity, with_columns+sum, 1 thread | 7.4 | 5.2 | 7.4 |
     | identity, group_by sum, 1 thread | 24.1 | 68.2 | 24.2 |
     | log_abs, with_columns+sum, 8 threads | 27.3 (was 146.1) | 22.5 | |
     | log_abs, group_by sum, 8 threads | 33.7 (was 150.2) | 40.3 | |
     | identity, with_columns+sum, 8 threads | 7.4 (was 1.6) | 2.3 | 1.6 |
     | identity, group_by sum, 8 threads | 13.6 (was 7.2) | 14.3 | 6.9 |

   - **Left open.** Each split call gets a gathered copy of its rows, which
     is the identity rows' remaining ~6 ms at 8 threads; a zero-copy range
     slice would remove it. Filters, Bool and String results, and UDFs nested
     inside larger expressions are still one call. Unrelated, found here: a
     Parquet `filter(...).select(pl.len())` fails with "empty expression
     lists" because the adapter's projection after the scan is empty.

#### Risks

- **Polars plugin ABI changes.** It is pinned with Polars (3.3); a Polars
  bump re-runs the spike's checks.
- **Pickled kwargs come from the plan.** Read them only with the restricted
  unpickler.
- **Process-wide UDF table** lifetimes: an expression may outlive its UDF's
  frame. Strong references avoid dangling ids, at the cost of growth.
- **Name confusion.** It is ruled out by three rules from the decisions above:
  a process-wide id per name, the bridge's name check, and the process token
  for plans from elsewhere. Any later path that registers UDFs must keep all
  three.
- **GIL inversion** (3.0.1) is the one way to hang the process. The test must
  force a worker-thread call.

## Test matrix

| Area | Required cases |
| --- | --- |
| Parser/lowering | `Series<String>` parameter with typed `[]` default; literal list; let-bound list; named argument; wrong element type; scalar passed to a series parameter; whole-value series in a row-local position rejected; column function with a non-invariant scalar argument rejected |
| ABI | Scalar externs unchanged; `column(i)` delivers values and validity intact; reading a column slot as a scalar throws |
| CSV | `""`, `NA`, `null`, ordinary strings, a token containing a comma, duplicates, a null element (error); null bitmaps correct for Int64/Float64/Bool/String inference; an empty list keeps the chunked path |
| Column functions | Multi-chunk input matches a single-range reference; length mismatch and wrong output type are errors; nulls in and out; one call on one thread; used inside `select`, `update` and `filter` |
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
- `Series<Enum>` and enum-typed extern parameters.
- Parallel or streamed column functions (decision 6 lists what they need).
- Decimal column functions (`Series<Decimal(p, s)>` arguments or results).
- Moving other plugins to series arguments speculatively. CSV is the only
  required consumer of slice 1.
