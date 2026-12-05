# Ibex for Python

Ibex runs your existing Polars queries. Write ordinary Polars code and pass
`engine=IbexEngine()` when you collect; you get back a normal Polars
DataFrame.

## Install

Prebuilt `ibex-polars` wheels cover Python 3.11–3.14 on Linux x86_64
(glibc 2.28+), Windows x86_64 and macOS 15+ on Apple silicon; no compiler is
needed. Install the v0.6.0 release:

```bash
pip install ibex-polars --find-links https://github.com/bobjansen/Ibex/releases/expanded_assets/v0.6.0
```

For another release, replace `v0.6.0` with its tag. To track the current
`main`, use `wheels-latest` instead and add `--pre`, since its wheels carry
development versions. The wheel pulls in
`polars==2.2.0`, `pyarrow` and `numpy`; the engine only works with that exact
Polars release.

## Use

```python
import polars as pl
from ibex_polars import IbexEngine

engine = IbexEngine()
result = (
    pl.scan_parquet("trades.parquet")
    .filter(pl.col("qty") > 10)
    .group_by("symbol")
    .agg(avg_price=pl.mean("price"))
    .collect(engine=engine)
)
```

Queries the engine cannot run raise an error instead of silently falling back
to Polars. [The engine README](ibex_polars/README.md) covers what is
supported and writing results with `sink_parquet`.

## Performance

With the published v0.5.4 Linux wheel, on 8 cores and on 1, against Polars
2.2.0's streaming engine:

- **PDS-H** (TPC-H style, scale factor 10, 22 queries): slightly faster, at
  0.95× and 0.92× Polars' time. Every result matches Polars. Both engines run
  Q16 with a fix for a bug in the upstream query.
- **h2o group-by** (10M rows): faster, at 0.62× and 0.45×.
- **h2o joins** (10M rows): mixed, at 1.13× and 0.79×.

These are geometric means of per-query time ratios and exclude IbexEngine's
one-off preparation of each query. The [performance summary](performance.md)
has the per-query numbers, other benchmarks, and how to rerun them.

## Building from source

To work on the bridge itself, build the extension with a Python that has
development headers, PyArrow and Polars 2.2.0 installed:

```bash
cmake -S . -B build-release -G Ninja \
  -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_BUILD_TYPE=Release \
  -DIBEX_BUILD_PYTHON_BRIDGE=ON -DIBEX_BUILD_PARQUET=ON \
  -DIBEX_PYTHON_EXECUTABLE="$PWD/.venv/bin/python"
cmake --build build-release --target ibex_pyarrow --parallel 4
PYTHONPATH=build-release/python:python .venv/bin/python python/test_ibex_polars.py
```

If CMake has cached headers from a different interpreter, also set
`Python3_INCLUDE_DIR` to the selected interpreter's include directory.

Python has to find both `build-release/python` (the extension) and `python/`
(the packages) from whatever directory it runs in. Register them with the
venv once, from the repository root:

```bash
.venv/bin/python -c 'import pathlib, site; root = pathlib.Path.cwd(); pathlib.Path(site.getsitepackages()[0], "ibex.pth").write_text(f"{root}/build-release/python\n{root}/python\n")'
```

Alternatively, set `PYTHONPATH="$PWD/build-release/python:$PWD/python"` from
the repository root in every shell.

To build a wheel from a checkout instead (compiles Arrow, so the first build
takes a while), run `pip wheel --no-deps ./python -w dist`.
