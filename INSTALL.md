# Install

| To use | Install |
|---|---|
| The `ibex` program | [A release](README.md#install), with the installer or as an archive |
| Ibex from R | [The R package](r/ibex/README.md#install) |
| Ibex as a Polars engine | [The Python wheel](python/ibex_polars/README.md#install) |
| The latest source | Build it, as below |

## Build from source

This needs CMake 3.26+, Ninja, and a C++23 compiler such as Clang 17+ or GCC 13+.
[Building](README.md#building) in the README covers Windows, the ADBC plugin and
the build options.

```bash
cmake -B build-release -G Ninja \
  -DCMAKE_C_COMPILER=clang \
  -DCMAKE_CXX_COMPILER=clang++ \
  -DCMAKE_BUILD_TYPE=Release \
  -DIBEX_BUILD_PYTHON_BRIDGE=OFF
cmake --build build-release --parallel
```

The CSV, JSON and Parquet plugins are part of this build. The first one also
builds Apache Arrow for Parquet; `-DIBEX_BUILD_PARQUET=OFF` leaves both out. The
Python bridge needs Python's development headers, so it is off here.

Start the REPL:

```bash
./build-release/tools/ibex --plugin-path ./build-release/tools
```

```ibex
import "csv";
import "json";
let df = csv::read("data.csv");
json::write(df, "data.json");
```

## Test

```bash
cmake -B build -G Ninja -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ \
  -DCMAKE_BUILD_TYPE=Debug -DIBEX_BUILD_PYTHON_BRIDGE=OFF
cmake --build build --parallel
ctest --test-dir build --output-on-failure
./scripts/ibex-e2e.sh
```
