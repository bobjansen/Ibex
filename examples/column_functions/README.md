# Column functions

`column_functions.ibex` calls `stats::clamp`, an extern declared
`-> Series<Float64>`. A column function is called inside a clause with whole
columns of the clause's rows; see SPEC.md Section 11.3.

`clamp.hpp` is the C++ function. A compiled program calls it directly:

```sh
scripts/ibex-build.sh examples/column_functions/column_functions.ibex -o /tmp/column_functions
/tmp/column_functions
```

The REPL calls it through a plugin built from `clamp.cpp`:

```sh
scripts/ibex-plugin-build.sh examples/column_functions/clamp.cpp
build/tools/ibex --plugin-path examples/column_functions \
    < examples/column_functions/column_functions.ibex
```
