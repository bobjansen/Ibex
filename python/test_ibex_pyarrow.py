# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

from __future__ import annotations

import datetime as dt
import os
import sys
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def module_build_root() -> Path | None:
    module_path = getattr(ibex_pyarrow, "__file__", None)
    if not module_path:
        return None
    return Path(module_path).resolve().parents[1]


def add_bridge_module_path() -> None:
    configured_module_dir = os.environ.get("IBEX_PYARROW_MODULE_DIR")
    if configured_module_dir:
        candidate = Path(configured_module_dir)
        if candidate.is_dir():
            sys.path.insert(0, str(candidate))
            return

    root = repo_root()
    for build_dir_name in ("build-release", "build"):
        candidate = root / build_dir_name / "python"
        if candidate.is_dir():
            sys.path.insert(0, str(candidate))
            return
    raise RuntimeError("could not find a built ibex_pyarrow module under build-release/python or build/python")


add_bridge_module_path()

import ibex_pyarrow


def default_plugin_paths() -> list[str]:
    candidate_roots: list[Path] = []
    build_root = module_build_root()
    if build_root is not None:
        candidate_roots.append(build_root)
    candidate_roots.append(repo_root())
    paths: list[str] = []
    seen: set[Path] = set()
    for root in candidate_roots:
        if (root / "python").is_dir():
            for relative in ("tools", "libraries"):
                candidate = root / relative
                if candidate.is_dir() and candidate not in seen:
                    seen.add(candidate)
                    paths.append(str(candidate))
            continue
        for build_dir_name in ("build-release", "build"):
            for relative in ("tools", "libraries"):
                candidate = root / build_dir_name / relative
                if candidate.is_dir() and candidate not in seen:
                    seen.add(candidate)
                    paths.append(str(candidate))
    return paths


def plugin_available(stem: str) -> bool:
    for plugin_dir in default_plugin_paths():
        if (Path(plugin_dir) / f"{stem}.so").is_file():
            return True
    return False


def main() -> int:
    iris_csv = repo_root() / "data" / "iris.csv"
    missing_csv = repo_root() / "data" / "__definitely_missing__.csv"
    missing_json = repo_root() / "data" / "__definitely_missing__.json"
    missing_parquet = repo_root() / "data" / "__definitely_missing__.parquet"
    missing_ibex = repo_root() / "__definitely_missing__.ibex"

    table = ibex_pyarrow.eval_table(
        """
        Table {
            price = [10, 20, 30],
            active = [true, false, true],
            label = ["A", "B", "C"]
        };
        """
    )

    assert isinstance(table, pa.Table)
    print("base table:")
    print(table)
    print(table.to_pydict())
    assert table.column_names == ["price", "active", "label"]
    assert table.to_pydict() == {
        "price": [10, 20, 30],
        "active": [True, False, True],
        "label": ["A", "B", "C"],
    }

    filtered = ibex_pyarrow.eval_table(
        """
        Table { x = [1, 2, 3, 4], flag = [true, false, true, false] }[filter x >= 3];
        """
    )
    print("\nfiltered table:")
    print(filtered)
    print(filtered.to_pydict())
    assert filtered.to_pydict() == {
        "x": [3, 4],
        "flag": [True, False],
    }

    with tempfile.TemporaryDirectory() as tmpdir:
        script_path = Path(tmpdir) / "demo.ibex"
        script_path.write_text(
            """
            Table { symbol = ["A", "B"], qty = [7, 9] };
            """,
            encoding="utf-8",
        )
        from_file = ibex_pyarrow.eval_file(str(script_path))
        print("\nfile table:")
        print(from_file)
        print(from_file.to_pydict())
        assert from_file.to_pydict() == {
            "symbol": ["A", "B"],
            "qty": [7, 9],
        }

    from_dict = ibex_pyarrow.eval_table(
        """
        trades[select { total_qty = sum(qty) }, by symbol, order symbol];
        """,
        tables={
            "trades": {
                "symbol": ["A", "A", "B"],
                "qty": [3, 4, 5],
            }
        },
    )
    print("\ndict-bound table:")
    print(from_dict)
    print(from_dict.to_pydict())
    assert from_dict.to_pydict() == {
        "symbol": ["A", "B"],
        "total_qty": [7, 5],
    }

    scalar_bound = ibex_pyarrow.eval_table(
        """
        trades[update { qty_plus_offset = qty + offset }][select { qty_plus_offset }];
        """,
        tables={
            "trades": {
                "qty": [3, 4, 5],
            }
        },
        scalars={"offset": 10},
    )
    print("\nscalar-bound table:")
    print(scalar_bound)
    print(scalar_bound.to_pydict())
    assert scalar_bound.to_pydict() == {
        "qty_plus_offset": [13, 14, 15],
    }

    temporal_scalars = ibex_pyarrow.eval_table(
        """
        Table { x = [1] }[update {
            keep = enabled,
            d = trade_day,
            ts = cutoff
        }];
        """,
        scalars={
            "enabled": True,
            "trade_day": dt.date(2024, 1, 2),
            "cutoff": dt.datetime(2024, 1, 2, 3, 4, 5, 6000),
        },
    )
    print("\ntemporal-scalar table:")
    print(temporal_scalars)
    print(temporal_scalars.to_pydict())
    assert temporal_scalars.to_pydict() == {
        "x": [1],
        "keep": [True],
        "d": [dt.date(2024, 1, 2)],
        "ts": [dt.datetime(2024, 1, 2, 3, 4, 5, 6000)],
    }

    arrow_orders = pa.table(
        {
            "symbol": pa.array(["A", "B", "B", None]),
            "px": pa.array([10.5, 20.0, 21.5, 99.0]),
        }
    )
    from_arrow = ibex_pyarrow.eval_table(
        """
        (orders as { symbol: String?, px: Float64 })[
            filter symbol is not null, select { avg_px = mean(px) }, by symbol, order symbol
        ];
        """,
        tables={"orders": arrow_orders},
    )
    print("\npyarrow-bound table:")
    print(from_arrow)
    print(from_arrow.to_pydict())
    assert from_arrow.to_pydict() == {
        "symbol": ["A", "B"],
        "avg_px": [10.5, 20.75],
    }

    sliced_px = pa.array([0.0, 10.5, None, 21.5]).slice(1, 3)
    sliced_orders = pa.table({"px": sliced_px})
    projected_slice = ibex_pyarrow.eval_table(
        "orders[select px];",
        tables={"orders": sliced_orders},
    )
    input_buffers = sliced_px.buffers()
    output_buffers = projected_slice.column("px").chunk(0).buffers()
    assert projected_slice.to_pydict() == {"px": [10.5, None, 21.5]}
    assert output_buffers[0].address == input_buffers[0].address
    assert output_buffers[1].address == input_buffers[1].address
    assert projected_slice.column("px").chunk(0).offset == sliced_px.offset

    sliced_flag = pa.array([False, True, None, False, True]).slice(1, 3)
    sliced_day = pa.array(
        [
            dt.date(2024, 1, 1),
            dt.date(2024, 1, 2),
            None,
            dt.date(2024, 1, 4),
            dt.date(2024, 1, 5),
        ],
        type=pa.date32(),
    ).slice(1, 3)
    sliced_ts = pa.array(
        [
            dt.datetime(2024, 1, 1, 1),
            dt.datetime(2024, 1, 2, 2),
            None,
            dt.datetime(2024, 1, 4, 4),
            dt.datetime(2024, 1, 5, 5),
        ],
        type=pa.timestamp("ns"),
    ).slice(1, 3)
    sliced_name = pa.array(["zero", "one", None, "three", "four"]).slice(1, 3)
    symbol_dictionary = pa.array(["A", "B", "C"])
    sliced_symbol = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, None, 2, 0], type=pa.int32()),
        symbol_dictionary,
    ).slice(1, 3)
    sliced_mixed = pa.table(
        {
            "flag": sliced_flag,
            "day": sliced_day,
            "ts": sliced_ts,
            "name": sliced_name,
            "symbol": sliced_symbol,
        }
    )
    projected_mixed = ibex_pyarrow.eval_table(
        "items[select { flag, day, ts, name, symbol }];",
        tables={"items": sliced_mixed},
    )
    assert projected_mixed.to_pydict() == {
        "flag": [True, None, False],
        "day": [dt.date(2024, 1, 2), None, dt.date(2024, 1, 4)],
        "ts": [dt.datetime(2024, 1, 2, 2), None, dt.datetime(2024, 1, 4, 4)],
        "name": ["one", None, "three"],
        "symbol": ["B", None, "C"],
    }

    output_flag = projected_mixed.column("flag").chunk(0)
    output_day = projected_mixed.column("day").chunk(0)
    output_ts = projected_mixed.column("ts").chunk(0)
    output_name = projected_mixed.column("name").chunk(0)
    output_symbol = projected_mixed.column("symbol").chunk(0)
    for input_array, output_array in (
        (sliced_flag, output_flag),
        (sliced_day, output_day),
        (sliced_ts, output_ts),
        (sliced_name, output_name),
        (sliced_symbol, output_symbol),
    ):
        assert output_array.offset == input_array.offset
        for input_buffer, output_buffer in zip(input_array.buffers(), output_array.buffers()):
            if input_buffer is None:
                assert output_buffer is None
            else:
                assert output_buffer.address == input_buffer.address
    for input_buffer, output_buffer in zip(
        sliced_symbol.dictionary.buffers(),
        output_symbol.dictionary.buffers(),
    ):
        if input_buffer is None:
            assert output_buffer is None
        else:
            assert output_buffer.address == input_buffer.address

    filtered_mixed = ibex_pyarrow.eval_table(
        "items[filter flag, select { name, symbol }];",
        tables={"items": sliced_mixed},
    )
    assert filtered_mixed.to_pydict() == {
        "name": ["one"],
        "symbol": ["B"],
    }

    pandas_quotes = pd.DataFrame(
        {
            "venue": ["XNAS", "BATS", "XNAS"],
            "spread_bps": [5.0, 7.5, 6.0],
        }
    )
    from_pandas = ibex_pyarrow.eval_table(
        """
        (quotes as { venue: String, spread_bps: Float64 })[
            select { avg_spread = mean(spread_bps) }, by venue, order venue
        ];
        """,
        tables={"quotes": pandas_quotes},
    )
    print("\npandas-bound table:")
    print(from_pandas)
    print(from_pandas.to_pydict())
    assert from_pandas.to_pydict() == {
        "venue": ["BATS", "XNAS"],
        "avg_spread": [7.5, 5.5],
    }

    from_csv = ibex_pyarrow.eval_table(
        f"""
        extern fn csv::read(path: String) -> DataFrame from "csv.hpp";

        csv::read("{iris_csv}")[select total = count()];
        """,
        plugin_paths=default_plugin_paths(),
    )
    print("\nplugin-backed csv table:")
    print(from_csv)
    print(from_csv.to_pydict())
    assert from_csv.to_pydict() == {"total": [150]}

    session = ibex_pyarrow.create_session(plugin_paths=default_plugin_paths())
    define_result = ibex_pyarrow.session_eval_table(
        session,
        f"""
        extern fn csv::read(path: String) -> DataFrame from "csv.hpp";
        let iris = csv::read("{iris_csv}");
        """,
    )
    assert define_result is None
    session_result = ibex_pyarrow.session_eval_table(
        session,
        """
        iris[select total = count()];
        """,
    )
    print("\nsession-backed table:")
    print(session_result)
    print(session_result.to_pydict())
    assert session_result.to_pydict() == {"total": [150]}
    ibex_pyarrow.reset_session(session)

    # A call with no answer is rejected on every entry point, not only in a
    # whole script: a bare `lag` has no value on the first row.
    series = pa.table({"x": [1, 2, 3]})
    bare = ibex_pyarrow.create_session()
    for call in (lambda src: ibex_pyarrow.eval_table(src, tables={"t": series}),
                 lambda src: ibex_pyarrow.session_eval_table(bare, src, tables={"t": series})):
        try:
            call("t[update { y = lag(x, 1) }];")
        except RuntimeError as exc:
            assert "may have no answer" in str(exc), str(exc)
        else:
            raise AssertionError("expected a call with no answer to be rejected")
        ok = call("t[update { y = lag(x, 1, default = null) }];")
        assert ok is not None and ok.column("y").to_pylist() == [None, 1, 2]
    ibex_pyarrow.reset_session(bare)
    # A fused filter-then-head must not hide the call from the check.
    for tail in ("", "[head 1]", "[tail 1]"):
        try:
            ibex_pyarrow.eval_table("t[filter is_null(lag(x, 1))]" + tail + ";",
                                    tables={"t": series})
        except RuntimeError as exc:
            assert "may have no answer" in str(exc), str(exc)
        else:
            raise AssertionError("expected the filter's lag to be rejected: " + tail)

    try:
        ibex_pyarrow.eval_file(str(missing_ibex))
    except RuntimeError as exc:
        message = str(exc)
        assert "ibex_pyarrow file error:" in message
        assert str(missing_ibex) in message
    else:
        raise AssertionError("expected eval_file() to fail for a missing .ibex file")

    try:
        ibex_pyarrow.eval_table(
            f"""
            extern fn csv::read(path: String) -> DataFrame from "csv.hpp";

            csv::read("{missing_csv}")[select total = count()];
            """,
            plugin_paths=default_plugin_paths(),
        )
    except RuntimeError as exc:
        message = str(exc)
        assert "ibex_pyarrow runtime error:" in message
        assert "csv::read: file not found:" in message
        assert str(missing_csv) in message
    else:
        raise AssertionError("expected plugin-backed csv::read() to fail for a missing CSV path")

    try:
        ibex_pyarrow.eval_table(
            f"""
            extern fn json::read(path: String) -> DataFrame from "json.hpp";

            json::read("{missing_json}")[select total = count()];
            """,
            plugin_paths=default_plugin_paths(),
        )
    except RuntimeError as exc:
        message = str(exc)
        assert "ibex_pyarrow runtime error:" in message
        assert "json::read: file not found:" in message
        assert str(missing_json) in message
    else:
        raise AssertionError("expected plugin-backed json::read() to fail for a missing JSON path")

    if plugin_available("parquet"):
        with tempfile.TemporaryDirectory() as tmpdir:
            parquet_path = Path(tmpdir) / "tiny.parquet"
            pq.write_table(pa.table({"x": [1, 2, 3]}), parquet_path)
            parquet_session = ibex_pyarrow.create_session()
            parquet_result = ibex_pyarrow.session_eval_table(
                parquet_session,
                f"""
                import "parquet";
                parquet::read("{parquet_path}")[select total = count()];
                """,
            )
            assert parquet_result.to_pydict() == {"total": [3]}

        try:
            ibex_pyarrow.eval_table(
                f"""
                import "parquet";

                parquet::read("{missing_parquet}")[select total = count()];
                """
            )
        except RuntimeError as exc:
            message = str(exc)
            assert "ibex_pyarrow runtime error:" in message
            assert "parquet::read: file not found:" in message
            assert str(missing_parquet) in message
        else:
            raise AssertionError(
                "expected built-in parquet::read() to fail for a missing Parquet path"
            )

    check_left_row_mask()
    check_udfs()
    check_arrow_declarations()
    return 0


def check_arrow_declarations() -> None:
    """An Arrow field with nullable=False declares a column that holds no null.

    That declaration, not the data, proves a call has an answer (SPEC.md 7.1),
    on every entry point; and the data is held to it.
    """
    import pyarrow as pa
    import ibex_pyarrow

    query = "t[select { m = mean(px) }, by g, order g];"
    data = {"g": ["a", "a", "b"], "px": [1.0, 2.0, 3.0]}
    strict = pa.schema([pa.field("g", pa.string(), nullable=False),
                        pa.field("px", pa.float64(), nullable=False)])
    loose = pa.schema([pa.field("g", pa.string()), pa.field("px", pa.float64())])
    expected = {"g": ["a", "b"], "m": [1.5, 3.0]}

    def rejected(run) -> str:
        try:
            run()
        except RuntimeError as error:
            return str(error)
        raise AssertionError("expected the query to be rejected")

    # Declared: accepted on every entry point, a bound table included.
    assert ibex_pyarrow.eval_table(
        query, tables={"t": pa.table(data, schema=strict)}).to_pydict() == expected
    assert ibex_pyarrow.execute_pipeline(
        query, tables={"t": pa.table(data, schema=strict)}).to_pydict() == expected
    bound = ibex_pyarrow.bind_table(pa.table(data, schema=strict))
    assert ibex_pyarrow.execute_pipeline(query, tables={"t": bound}).to_pydict() == expected

    # The same data, declared nullable: nothing proves px present.
    assert "may have no answer" in rejected(
        lambda: ibex_pyarrow.eval_table(query, tables={"t": pa.table(data, schema=loose)}))
    assert "may have no answer" in rejected(
        lambda: ibex_pyarrow.execute_pipeline(query, tables={"t": pa.table(data, schema=loose)}))

    # A session's let carries what its plan states from the declaration.
    session = ibex_pyarrow.create_session()
    ibex_pyarrow.session_eval_table(session, "let u = t[filter px > 0];",
                                    tables={"t": pa.table(data, schema=strict)})
    assert ibex_pyarrow.session_eval_table(
        session, "u[select { m = mean(px) }, by g, order g];").to_pydict() == expected

    # Arrow does not enforce nullable=False; the import does, naming the row.
    lying = pa.Table.from_arrays([pa.array(["a", "b"]), pa.array([1.0, None])], schema=strict)
    message = rejected(lambda: ibex_pyarrow.eval_table(query, tables={"t": lying}))
    assert "column 'px' is declared non-null" in message and "row 1" in message, message


def check_left_row_mask() -> None:
    """The bitmap names exactly the rows given; any disorder or bound breach is None."""
    import numpy as np

    def mask(numbers, height):
        bits = ibex_pyarrow.left_row_mask(np.asarray(numbers, dtype=np.int64), height)
        if bits is None:
            return None
        array = pa.Array.from_buffers(pa.bool_(), height, [None, pa.py_buffer(bits)])
        return array.to_numpy(zero_copy_only=False)

    assert mask([], 0).tolist() == []
    assert mask([], 3).tolist() == [False] * 3
    assert mask([63, 64], 65).tolist() == [False] * 63 + [True, True]
    for numbers, height in (([1, 1], 3), ([2, 1], 3), ([-1], 3), ([3], 3)):
        assert mask(numbers, height) is None, (numbers, height)
    # Large enough to split across workers, whose ranges share boundary words.
    rng = np.random.default_rng(7)
    height = 1_000_003
    numbers = np.sort(rng.choice(height, 700_001, replace=False))
    expected = np.zeros(height, dtype=bool)
    expected[numbers] = True
    assert np.array_equal(mask(numbers, height), expected)
    for index in (1, len(numbers) // 2 + 1, len(numbers) - 1):
        repeated = numbers.copy()
        repeated[index] = repeated[index - 1]
        assert mask(repeated, height) is None, index
    try:
        ibex_pyarrow.left_row_mask(np.zeros(2, dtype=np.int32), 3)
    except TypeError:
        pass
    else:
        raise AssertionError("expected an int32 buffer to be rejected")


def check_udfs() -> None:
    """Python column functions through `udfs=` (plans/extern-series-arguments-plan.md, 3.0)."""
    import threading
    import time

    import pyarrow.compute as pc

    decl = (
        'extern fn __ibex_udf_1(x: Series<Float64>) -> Series<Float64> from "";\n'
        'extern fn __ibex_udf_2(s: Series<String>) -> Series<Int> from "";\n'
        'extern fn __ibex_udf_3(x: Series<Float64>, k: Float64) -> Series<Float64> from "";\n'
    )
    calls: list[int] = []

    def positive_or_null(x):
        calls.append(len(x))
        return pc.if_else(pc.greater(x, 0.0), x, pa.scalar(None, pa.float64()))

    def string_length(s):
        assert pa.types.is_string(s.type) or pa.types.is_large_string(s.type), s.type
        return pc.utf8_length(s).cast(pa.int64())

    def scaled(x, k):
        assert isinstance(k, float), k
        return pc.multiply(x, k)

    udfs = {
        "__ibex_udf_1": (positive_or_null, "Float64"),
        "__ibex_udf_2": (string_length, "Int64"),
        "__ibex_udf_3": (scaled, "Float64"),
    }
    table = pa.table({
        "x": [-0.5, 0.25, None, 2.0],
        "s": pa.array(["a", "bb", "ccc", "a"]).dictionary_encode(),
        "g": [1, 1, 2, 2],
    })

    # update: nulls in (row 2) and out (row 0); a categorical column as strings;
    # a scalar argument as a Python float.
    out = ibex_pyarrow.execute_pipeline(
        decl + "t[update { p = __ibex_udf_1(x), n = __ibex_udf_2(s), y = __ibex_udf_3(x, 2.0) }];",
        tables={"t": table}, udfs=udfs).to_pydict()
    assert out["p"] == [None, 0.25, None, 2.0], out["p"]
    assert out["n"] == [1, 2, 3, 1], out["n"]
    assert out["y"] == [-1.0, 0.5, None, 4.0], out["y"]
    # One call over the rows each time.
    assert calls == [4], calls

    out = ibex_pyarrow.execute_pipeline(
        decl + "t[filter __ibex_udf_1(x) > 0.0, select { x }];", tables={"t": table},
        udfs=udfs).to_pydict()
    assert out["x"] == [0.25, 2.0], out
    out = ibex_pyarrow.execute_pipeline(
        decl + "t[select { m = sum(__ibex_udf_1(x)) }, by g, order g];", tables={"t": table},
        udfs=udfs).to_pydict()
    assert out["m"] == [0.25, 2.0], out

    # A bare Float64 column reaches the function without a copy: the array it
    # gets is the caller's own buffer (plans/extern-series-arguments-plan.md, 3.6).
    import numpy as np
    source = pa.table({"v": pa.array(np.arange(100_000, dtype=np.float64))})
    addresses: list[int] = []

    def same_buffer(x):
        addresses.append(x.buffers()[1].address)
        return x

    out = ibex_pyarrow.execute_pipeline(
        'extern fn __ibex_udf_7(x: Series<Float64>) -> Series<Float64> from "";\n'
        "t[update { w = __ibex_udf_7(v) }];", tables={"t": source},
        udfs={"__ibex_udf_7": (same_buffer, "Float64")})
    assert addresses == [source.column("v").chunk(0).buffers()[1].address], "argument was copied"
    assert out.column("w").equals(source.column("v"))

    # Queries from two threads take turns, as they did while the GIL was held:
    # neither fails with "already executing a query". The function sleeps,
    # releasing the GIL, so overlapping queries would show overlapping spans.
    import threading
    import time
    for entry in ("execute_pipeline", "eval_table"):
        spans: list[tuple[float, float]] = []
        failures: list[BaseException] = []

        def slow(x):
            start = time.perf_counter()
            time.sleep(0.1)
            spans.append((start, time.perf_counter()))
            return x

        def run() -> None:
            try:
                getattr(ibex_pyarrow, entry)(
                    'extern fn __ibex_udf_8(x: Series<Float64>) -> Series<Float64> from "";\n'
                    "t[update { w = __ibex_udf_8(v) }];", tables={"t": source},
                    udfs={"__ibex_udf_8": (slow, "Float64")})
            except BaseException as error:  # noqa: BLE001 - reported below
                failures.append(error)

        threads = [threading.Thread(target=run) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert not failures, (entry, failures)
        (_, first_end), (second_start, _) = sorted(spans)
        assert second_start >= first_end, entry

    # Every entry point takes `udfs`: the streamed and the older eval path.
    batches: list[pa.Table] = []
    ibex_pyarrow.execute_pipeline_stream(decl + "t[update { p = __ibex_udf_1(x) }];",
                                         batches.append, tables={"t": table}, udfs=udfs)
    assert pa.concat_tables(batches).column("p").to_pylist() == [None, 0.25, None, 2.0]
    evaluated = ibex_pyarrow.eval_table(decl + "t[update { p = __ibex_udf_1(x) }];",
                                        tables={"t": table}, udfs=udfs)
    assert evaluated.column("p").to_pylist() == [None, 0.25, None, 2.0]

    def expect_error(exc_type, needle, run):
        try:
            run()
        except exc_type as error:
            assert needle in str(error), (needle, str(error))
        else:
            raise AssertionError(f"expected {exc_type.__name__} mentioning {needle!r}")

    # A wrong result is the function's error, checked against the call.
    one = 'extern fn __ibex_udf_9(x: Series<Float64>) -> Series<Float64> from "";\n'
    query = one + "t[update { p = __ibex_udf_9(x) }];"
    expect_error(RuntimeError, "returned 1 rows for 4", lambda: ibex_pyarrow.execute_pipeline(
        query, tables={"t": table}, udfs={"__ibex_udf_9": (lambda x: pa.array([1.0]), "Float64")}))
    expect_error(RuntimeError, "not of Float64", lambda: ibex_pyarrow.execute_pipeline(
        query, tables={"t": table},
        udfs={"__ibex_udf_9": (lambda x: pa.array(["a"] * len(x)), "Float64")}))

    # The function's exception is re-raised as itself.
    def fail(x):
        raise ZeroDivisionError("on purpose")

    expect_error(ZeroDivisionError, "on purpose", lambda: ibex_pyarrow.execute_pipeline(
        query, tables={"t": table}, udfs={"__ibex_udf_9": (fail, "Float64")}))

    # Names: only the generated prefix, never a built-in or another extern.
    expect_error(ValueError, "must start with", lambda: ibex_pyarrow.execute_pipeline(
        query, tables={"t": table}, udfs={"abs": (fail, "Float64")}))
    expect_error(ValueError, "must start with", lambda: ibex_pyarrow.execute_pipeline(
        query, tables={"t": table}, udfs={"csv::read": (fail, "Float64")}))
    expect_error(ValueError, "unsupported result type", lambda: ibex_pyarrow.execute_pipeline(
        query, tables={"t": table}, udfs={"__ibex_udf_9": (fail, "Decimal")}))

    # A session keeps a name's function: the same function again is fine, another
    # one under the same name is refused.
    session = ibex_pyarrow.create_session()
    ibex_pyarrow.session_eval_table(session, one + "let r = t[update { p = __ibex_udf_9(x) }];",
                                    tables={"t": table},
                                    udfs={"__ibex_udf_9": (positive_or_null, "Float64")})
    again = ibex_pyarrow.session_eval_table(
        session, "t[update { p = __ibex_udf_9(x) }];", tables={"t": table},
        udfs={"__ibex_udf_9": (positive_or_null, "Float64")})
    assert again.column("p").to_pylist() == [None, 0.25, None, 2.0]
    expect_error(RuntimeError, "already bound to another function",
                 lambda: ibex_pyarrow.session_eval_table(
                     session, "t[update { p = __ibex_udf_9(x) }];", tables={"t": table},
                     udfs={"__ibex_udf_9": (scaled, "Float64")}))

    # A one-column Arrow table among the scalars is a Series.
    listed = pa.table({"k": [1, 2, 3], "s": ["a", "b", None]})
    for name, keys in (("k", [1, 3, 9]), ("s", ["a", "z"])):
        out = ibex_pyarrow.execute_pipeline(
            f"t[select {{ m = is_in({name}, ^keys) }}];", tables={"t": listed},
            scalars={"keys": pa.table({"value": keys})})
        assert out.to_pydict() == {"m": [None if v is None else v in keys
                                         for v in listed[name].to_pylist()]}
    for keys, message in ((pa.table({"value": [1, None]}), "has a null"),
                          (pa.table({"a": [1], "b": [2]}), "must have one column")):
        expect_error(RuntimeError, message, lambda keys=keys: ibex_pyarrow.execute_pipeline(
            "t[filter is_in(k, ^keys)];", tables={"t": listed}, scalars={"keys": keys}))

    # The query runs with the GIL released: a Python thread keeps its pace
    # while a long native query runs (about 0.9 of its idle rate, 0.36 on a busy
    # machine; held, it managed under 0.1). With the GIL held, a UDF called on
    # an engine worker would deadlock against the caller. The table is bound up
    # front, so the window is the query, not the import.
    big = ibex_pyarrow.bind_table(
        pa.table({"v": pa.array(range(3_000_000), pa.float64())[::-1]}))
    ticks = 0
    stop = threading.Event()

    def spin():
        nonlocal ticks
        while not stop.is_set():
            ticks += 1

    spinner = threading.Thread(target=spin)
    spinner.start()
    try:
        time.sleep(0.05)
        start_ticks, start = ticks, time.perf_counter()
        time.sleep(0.1)
        idle_rate = (ticks - start_ticks) / (time.perf_counter() - start)
        start_ticks, start = ticks, time.perf_counter()
        ibex_pyarrow.execute_pipeline("t[order { v }][select { s = sum(v) }];",
                                      tables={"t": big})
        query_rate = (ticks - start_ticks) / (time.perf_counter() - start)
    finally:
        stop.set()
        spinner.join()
    assert query_rate > 0.2 * idle_rate, (
        f"the GIL was held during the query: {query_rate:.0f} ticks/s vs {idle_rate:.0f} idle")


if __name__ == "__main__":
    raise SystemExit(main())
