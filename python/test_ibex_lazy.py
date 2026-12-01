# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Semantic and execution-boundary checks; no Polars dependency."""

from datetime import date
import math
import operator
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

import ibex as pl
import ibex_pyarrow


def q06(frame):
    return (
        frame.filter(pl.col("l_shipdate").is_between(date(1994, 1, 1), date(1995, 1, 1), closed="left"))
        .filter(pl.col("l_discount").is_between(0.05, 0.07))
        .filter(pl.col("l_quantity") < 24)
        .with_columns((pl.col("l_extendedprice") * pl.col("l_discount")).alias("revenue"))
        .select(pl.sum("revenue"))
    )


class UdfTests(unittest.TestCase):
    """Python functions as column functions (plans/extern-series-arguments-plan.md, 3.1)."""

    def setUp(self):
        import pyarrow.compute as pc
        self.pc = pc
        self.table = pa.table({
            "x": [-0.5, 0.25, None, 2.0],
            "s": pa.array(["a", "bb", "ccc", "a"]).dictionary_encode(),
            "g": [1, 1, 2, 2],
            "d": pa.array([date(2024, 1, 1), date(2024, 2, 1), None, date(2024, 3, 1)]),
        })
        self.frame = pl.DataFrame(self.table).lazy()

    def positive_or_null(self, x):
        return self.pc.if_else(self.pc.greater(x, 0.0), x, pa.scalar(None, pa.float64()))

    def test_update_filter_and_aggregate(self):
        calls = []

        def positive(x):
            calls.append(len(x))
            return self.positive_or_null(x)

        positive_udf = pl.udf(positive, pa.float64())
        length = pl.udf(lambda s: self.pc.utf8_length(s).cast(pa.int64()), pa.int64())
        out = (self.frame.with_columns(positive_udf(pl.col("x")).alias("p"))
               .with_columns(length("s").alias("n")).collect().to_arrow().to_pydict())
        # Nulls in (row 2) and out (row 0); a categorical column arrives as strings.
        self.assertEqual(out["p"], [None, 0.25, None, 2.0])
        self.assertEqual(out["n"], [1, 2, 3, 1])
        out = (self.frame.filter(positive_udf(pl.col("x") * 2.0) > 0.4).select("x")
               .collect().to_arrow().to_pydict())
        self.assertEqual(out["x"], [0.25, 2.0])
        # Not elementwise: Polars would call it per group, so a grouped
        # aggregation or window refuses it rather than call it once.
        with self.assertRaisesRegex(NotImplementedError, "is_elementwise=True"):
            self.frame.group_by("g").agg(positive_udf(pl.col("x")).sum().alias("t")).collect()
        rowwise = pl.udf(positive, pa.float64(), is_elementwise=True)
        out = (self.frame.group_by("g").agg(rowwise(pl.col("x")).sum().alias("t")).sort("g")
               .collect().to_arrow().to_pydict())
        self.assertEqual(out, {"g": [1, 2], "t": [0.25, 2.0]})
        # One call over the rows each time (four rows are too few to split).
        self.assertEqual(calls, [4, 4, 4])
        # Declared elementwise or not, the same function gets its own id.
        self.assertNotEqual(positive_udf(pl.col("x"))._args[0], rowwise(pl.col("x"))._args[0])

    def test_types_and_literals(self):
        is_set = pl.udf(lambda d: self.pc.is_valid(d), pa.bool_())
        shifted = pl.udf(lambda x, k: self.pc.add(x, k), pa.float64())
        out = (self.frame.with_columns(is_set("d").alias("has_d"))
               .with_columns(shifted("x", 1.0).alias("y")).collect().to_arrow().to_pydict())
        self.assertEqual(out["has_d"], [True, True, False, True])
        self.assertEqual(out["y"], [0.5, 1.25, None, 3.0])

    def test_string_results_of_any_arrow_string_type(self):
        for string_type in (pa.string(), pa.large_string(), pa.string_view()):
            lower = pl.udf(lambda s, t=string_type: self.pc.utf8_lower(s).cast(t), pa.string())
            out = self.frame.with_columns(lower("s").alias("l")).collect().to_arrow()
            self.assertEqual(out.column("l").to_pylist(), ["a", "bb", "ccc", "a"], string_type)

    def test_names_are_process_wide(self):
        first = pl.udf(self.positive_or_null, pa.float64())
        again = pl.udf(self.positive_or_null, pa.float64())
        other_type = pl.udf(self.positive_or_null, pa.int64())
        name = lambda call: call(pl.col("x"))._args[0]
        # The same function and type: the same id, so one name means one function.
        self.assertEqual(name(first), name(again))
        self.assertNotEqual(name(first), name(other_type))
        # A frame built over one UDF keeps calling it after another UDF ran.
        uses_first = self.frame.with_columns(first(pl.col("x")).alias("p"))
        negate = pl.udf(lambda x: self.pc.negate(x), pa.float64())
        self.assertEqual(self.frame.with_columns(negate(pl.col("x")).alias("p")).collect()
                         .to_arrow().column("p").to_pylist(), [0.5, -0.25, None, -2.0])
        self.assertEqual(uses_first.collect().to_arrow().column("p").to_pylist(),
                         [None, 0.25, None, 2.0])
        self.assertIn("extern fn __ibex_udf_", uses_first.explain())

    def test_errors(self):
        def fail(x):
            raise ZeroDivisionError("on purpose")

        with self.assertRaises(ZeroDivisionError):
            self.frame.with_columns(pl.udf(fail, pa.float64())(pl.col("x")).alias("p")).collect()
        with self.assertRaises(TypeError):
            pl.udf(fail, pa.uint8())
        with self.assertRaises(NotImplementedError):
            pl.udf(fail, pa.float64())(pl.col("x").sum())
        twice = pl.udf(lambda x: x, pa.float64())
        with self.assertRaises(NotImplementedError):
            self.frame.with_columns(twice(pl.col("x")).alias("a")).with_columns(
                twice(pl.col("g")).alias("b")).collect()
        wrong_length = pl.udf(lambda x: pa.array([1.0]), pa.float64())
        with self.assertRaisesRegex(RuntimeError, "returned 1 rows for 4"):
            self.frame.with_columns(wrong_length(pl.col("x")).alias("p")).collect()


class LazyTests(unittest.TestCase):
    def test_nan_comparisons_follow_polars_total_order(self):
        values = [None, float("nan"), -float("inf"), -1.0, 0.0, 1.0, float("inf")]
        left = [a for a in values for _ in values]
        right = values * len(values)
        root = pl.DataFrame({"x": left, "y": right, "id": list(range(len(left)))}).lazy()

        def key(value):
            return (True, 0.0) if math.isnan(value) else (False, value)

        for compare in (operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge):
            expected = [None if a is None or b is None else compare(key(a), key(b))
                        for a, b in zip(left, right)]
            with self.subTest(operator=compare.__name__):
                predicate = compare(pl.col("x"), pl.col("y"))
                self.assertEqual(root.select(predicate.alias("result")).collect()["result"].to_list(), expected)
                self.assertEqual(root.filter(predicate).select("id").collect()["id"].to_list(),
                                 [i for i, value in enumerate(expected) if value])
                for scalar in (0, float("nan")):
                    self.assertEqual(root.select(compare(pl.col("x"), scalar).alias("result"))
                                     .collect()["result"].to_list(),
                                     [None if a is None else compare(key(a), key(scalar)) for a in left])
                    self.assertEqual(root.select(compare(pl.lit(scalar), pl.col("x")).alias("result"))
                                     .collect()["result"].to_list(),
                                     [None if a is None else compare(key(scalar), key(a)) for a in left])

    def test_independent_import_and_execution(self):
        code = '''
import importlib.abc, sys
class BlockPolars(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] == "polars":
            raise AssertionError("core package tried to import Polars")
sys.meta_path.insert(0, BlockPolars())
import ibex as pl
assert pl.DataFrame({"x": [2, 3]}).lazy().select(pl.sum("x")).collect().item() == 5
assert "polars" not in sys.modules
'''
        subprocess.run([sys.executable, "-c", code], check=True)

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_q06_boundaries_nulls_and_lazy_parquet(self):
        # Include both discount endpoints, excluded upper date/quantity
        # boundaries, a null predicate, and a null value that sum must skip.
        data = pa.table({
            "l_shipdate": pa.array([date(1994, 1, 1), date(1994, 12, 31), date(1995, 1, 1),
                                    date(1994, 5, 1), None, date(1994, 6, 1)], type=pa.date32()),
            "l_discount": [0.05, 0.07, 0.06, 0.06, 0.06, 0.06],
            "l_quantity": [23, 1, 1, 24, 1, 1],
            "l_extendedprice": [100.0, 200.0, 999.0, 999.0, 999.0, None],
        })
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input "quoted".parquet'
            # Even file existence is deferred; construction before the file
            # exists must work, and explain must not invoke native execution.
            with patch.object(ibex_pyarrow, "execute_pipeline_stream", wraps=ibex_pyarrow.execute_pipeline_stream) as execute:
                query = q06(pl.scan_parquet(path))
                source = query.explain()
                self.assertNotIn(str(path), source)
                execute.assert_not_called()
                pq.write_table(data, path)
                result = query.collect()
                self.assertEqual(execute.call_count, 1)
                self.assertEqual(result.columns, ["revenue"])
                self.assertEqual(result.shape, (1, 1))
                self.assertEqual(result.schema["revenue"], pa.float64())
                self.assertAlmostEqual(result.item(), 19.0)
                self.assertEqual(query.collect().item(), result.item())
                self.assertEqual(execute.call_count, 2)

    def test_immutable_branches_and_input_lifetime(self):
        root = pl.DataFrame({"x": [1, 2, 3]}).lazy()
        smaller = root.filter(pl.col("x") < 3).select(pl.sum("x"))
        larger = root.filter(pl.col("x") > 1).select(pl.sum("x"))
        self.assertEqual(smaller.collect().item(), 3)
        self.assertEqual(larger.collect().item(), 5)
        self.assertEqual(root.collect()["x"].to_list(), [1, 2, 3])

    def test_grouped_head_keeps_each_groups_first_rows(self):
        # Keys first, then the other columns in input order. Without
        # maintain_order rows keep their input order; with it each group's
        # rows come together, groups in first-occurrence order. Null keys
        # form one group.
        frame = pl.DataFrame({"x": [5, 4, 3, 2, 1, 9], "g": ["a", "b", "a", "b", "a", None],
                              "y": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]}).lazy()
        self.assertEqual(frame.group_by("g").head(2).collect().to_dict(as_series=False),
                         {"g": ["a", "b", "a", "b", None], "x": [5, 4, 3, 2, 9],
                          "y": [1.0, 2.0, 3.0, 4.0, 6.0]})
        self.assertEqual(frame.group_by("g", maintain_order=True).head(2).collect().to_dict(as_series=False),
                         {"g": ["a", "a", "b", "b", None], "x": [5, 3, 4, 2, 9],
                          "y": [1.0, 3.0, 2.0, 4.0, 6.0]})
        self.assertEqual(frame.group_by("g").head(0).collect().to_dict(as_series=False),
                         {"g": [], "x": [], "y": []})
        self.assertEqual(frame.group_by("g", "x").head(1).collect().shape, (6, 3))
        with self.assertRaises(ValueError):
            frame.group_by("g").head(-1)

    def test_empty_and_all_null_sum(self):
        for dtype in (pa.float64(), pa.int64()):
            for values in ([], [None, None]):
                frame = pl.DataFrame(pa.table({"x": pa.array(values, type=dtype)}))
                result = frame.lazy().select(pl.sum("x")).collect()
                self.assertEqual(result.item(), 0)
                self.assertEqual(result.schema["x"], dtype)

    def test_alias_projection_and_typed_scalar_collision(self):
        frame = pl.DataFrame({"_ibex_scalar_0": [8, 9], "price.usd": [10.0, 20.0]})
        result = frame.lazy().filter(pl.col("_ibex_scalar_0") > 8).select(
            amount=(pl.col("price.usd") * 0.5)
        ).collect()
        self.assertEqual(result.to_dict(as_series=False), {"amount": [10.0]})

    def test_between_all_closed_modes(self):
        root = pl.DataFrame({"x": [0, 1, 2, 3]}).lazy()
        for closed, expected in (("both", [1, 2]), ("left", [1]), ("right", [2]), ("none", [])):
            result = root.filter(pl.col("x").is_between(1, 2, closed=closed)).collect()
            self.assertEqual(result["x"].to_list(), expected)

    def test_select_reads_original_columns_before_assigning_aliases(self):
        root = pl.DataFrame({"x": [1, 2], "y": [10, 20],
                             "_ibex_select_0_0": [100, 200]}).lazy()
        cases = [
            ((pl.col("y").alias("x"), pl.col("x").alias("y")),
             {"x": [10, 20], "y": [1, 2]}),
            (((pl.col("y") + 1).alias("x"), (pl.col("x") + 1).alias("y")),
             {"x": [11, 21], "y": [2, 3]}),
            ((pl.col("y").alias("x"), (pl.col("x") + pl.col("_ibex_select_0_0")).alias("y")),
             {"x": [10, 20], "y": [101, 202]}),
            ((pl.col("y").alias("_ibex_select_0_0"),
              pl.col("_ibex_select_0_0").alias("y")),
             {"_ibex_select_0_0": [10, 20], "y": [100, 200]}),
        ]
        for expressions, expected in cases:
            with self.subTest(expected=expected):
                query = root.select(*expressions)
                self.assertEqual(query.collect().to_dict(as_series=False), expected)
                self.assertEqual(query.select(*expected).collect().to_dict(as_series=False), expected)
        self.assertEqual(root.select(pl.sum("y").alias("x"), pl.sum("x").alias("y"))
                         .collect().to_dict(as_series=False), {"x": [30], "y": [3]})

    def test_constraints_and_expression_logic(self):
        result = pl.DataFrame({"x": [1, 2, 3], "ok": [True, True, False]}).lazy().filter(
            ~(pl.col("x") < 2), ok=True
        ).collect()
        self.assertEqual(result["x"].to_list(), [2])
        with self.assertRaises(TypeError):
            bool(pl.col("x") > 1)

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_collect_keeps_native_chunks_and_casts_each(self):
        # collect streams the native chunks and joins them without a copy;
        # a dictionary column is cast to String chunk by chunk, and a column
        # with nulls in only some chunks still joins (nullability differs).
        rows = 50_000
        symbols = [None if (i // 10_000 == 2 and i % 7 == 0) else f"s{i % 37}" for i in range(rows)]
        data = pa.table({"symbol": pa.array(symbols).dictionary_encode(),
                         "x": pa.array(range(rows), pa.int64())})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "chunks.parquet"
            pq.write_table(data, path, row_group_size=10_000)
            result = pl.scan_parquet(path).filter(pl.col("x") >= 5).collect().to_arrow()
        self.assertGreater(result.column("x").num_chunks, 1)
        self.assertTrue(pa.types.is_large_string(result.schema.field("symbol").type))
        keep = list(range(5, rows))
        self.assertEqual(result.column("x").to_pylist(), keep)
        self.assertEqual(result.column("symbol").to_pylist(), [symbols[i] for i in keep])

    def test_filter_reductions_execute_in_one_native_call(self):
        query = pl.DataFrame({"x": [1, 2, 9]}).lazy().filter(pl.col("x") > pl.mean("x"))
        self.assertIn("scalar(", query.explain())
        with patch.object(ibex_pyarrow, "execute_pipeline_stream", wraps=ibex_pyarrow.execute_pipeline_stream) as execute:
            self.assertEqual(query.collect()["x"].to_list(), [9])
            execute.assert_called_once()

    def test_reject_unsupported_before_execution(self):
        query = pl.DataFrame({"x": [1]}).lazy()
        with patch.object(ibex_pyarrow, "execute_pipeline_stream") as execute:
            with self.assertRaises(NotImplementedError):
                query.with_columns(a=pl.col("x"), b=pl.col("x"))
            with self.assertRaises(NotImplementedError):
                query.select(pl.sum("x"), pl.col("x").alias("y"))
            with self.assertRaises(NotImplementedError):
                query.filter(pl.sum("x").sum() > 0)
            with self.assertRaises(TypeError):
                query.collect(engine="streaming")
            with self.assertRaises(NotImplementedError):
                pl.col('x`; Table(1); `')
            with self.assertRaises(ValueError):
                pl.col("x").is_between(0, 1, closed="invalid")
            execute.assert_not_called()

    def test_native_errors_and_result_ownership(self):
        if os.environ.get("IBEX_TEST_PARQUET") != "0":
            with self.assertRaises(OSError):
                pl.scan_parquet("__definitely_missing__.parquet").collect()
        with self.assertRaises(ValueError):
            pl.DataFrame({"x": [1]}).lazy().select("missing").collect()
        # Native execution session has already been destroyed on return.
        result = pl.DataFrame({"x": [1, 2]}).lazy().collect()
        self.assertEqual(result.to_arrow().to_pydict(), {"x": [1, 2]})

    def test_native_endpoint_propagates_errors(self):
        with self.assertRaises(RuntimeError):
            ibex_pyarrow.execute_pipeline("not valid Ibex;")
        with self.assertRaises(RuntimeError):
            ibex_pyarrow.execute_pipeline("1 + 1;")

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_native_parquet_sink_returns_count_and_keeps_grouped_text_categorical(self):
        symbols = pa.array(["AA", "BB", "AA"]).dictionary_encode()
        table = pa.table({"symbol": symbols, "qty": [10, 20, 30]})
        source = """
extern fn parquet::write(df: DataFrame, path: String) -> Int from "parquet.hpp";
parquet::write(t[select { total = sum(qty) }, by symbol][order { symbol }], path);
"""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "grouped.parquet"
            rows = ibex_pyarrow.execute_pipeline(source, tables={"t": table},
                                                 scalars={"path": str(path)})
            self.assertEqual(rows, 2)
            result = pq.read_table(path)
            # Text held as dictionary codes is written as a dictionary column.
            symbol_type = result.schema.field("symbol").type
            self.assertTrue(pa.types.is_dictionary(symbol_type))
            self.assertTrue(pa.types.is_string(symbol_type.value_type))
            self.assertEqual(result.to_pydict(), {"symbol": ["AA", "BB"], "total": [40, 20]})
            metadata = pq.ParquetFile(path).metadata
            self.assertIn("RLE_DICTIONARY", metadata.row_group(0).column(0).encodings)

    def test_grouped_aggregates_null_keys_and_output_types(self):
        frame = pl.DataFrame(pa.table({
            "g": ["b", None, "a", "b", None],
            "h": [1, 1, 2, 1, 1],
            "x": pa.array([2, None, 7, 4, None], type=pa.int64()),
            "v": [1.0, None, 3.0, 5.0, None],
        }))
        with patch.object(ibex_pyarrow, "execute_pipeline_stream", wraps=ibex_pyarrow.execute_pipeline_stream) as execute:
            grouped = frame.lazy().group_by("g", "h", maintain_order=True)
            query = grouped.agg(
                total=pl.sum("x"), average=pl.mean("x"),
                weighted=(pl.col("v") * 2.0).sum(), rows=pl.len(),
            ).sort("g", "h")
            execute.assert_not_called()
            result = query.collect()
            self.assertEqual(execute.call_count, 1)
        self.assertEqual(result.to_dict(as_series=False), {
            "g": [None, "a", "b"], "h": [1, 2, 1], "total": [0, 7, 6],
            "average": [None, 7.0, 3.0], "weighted": [0.0, 6.0, 12.0], "rows": [2, 1, 2],
        })
        self.assertEqual(result.schema["rows"], pa.uint32())
        self.assertEqual(result.schema["average"], pa.float64())
        # Grouping metadata is reusable, not a mutation of the original query.
        self.assertEqual(grouped.agg(pl.len()).collect()["g"].to_list(), ["b", None, "a"])

    def test_empty_grouped_aggregate_keeps_schema(self):
        query = pl.DataFrame(pa.table({"g": pa.array([], type=pa.string()),
                                      "x": pa.array([], type=pa.float64())})).lazy()
        result = query.group_by("g").agg(total=pl.sum("x"), average=pl.mean("x"), n=pl.len()).sort("g").collect()
        self.assertEqual(result.shape, (0, 4))
        self.assertEqual(result.schema, {"g": pa.large_string(), "total": pa.float64(),
                                         "average": pa.float64(), "n": pa.uint32()})

    def test_sort_directions_null_positions_stability_and_internal_name(self):
        frame = pl.DataFrame({"g": [None, "a", "a", "b", None], "h": [1, 2, 1, 0, 2],
                              "_ibex_sort_null_0_0": [10, 11, 12, 13, 14]})
        result = frame.lazy().sort(["g", "h"], descending=[True, False], nulls_last=[False, True], maintain_order=True).collect()
        self.assertEqual(result["g"].to_list(), [None, None, "b", "a", "a"])
        self.assertEqual(result["h"].to_list(), [1, 2, 0, 1, 2])
        self.assertEqual(result.columns, frame.columns)
        # Nulls first is native (`desc_nulls_first`), so the ordering claim names
        # only public columns and is true of the result.
        self.assertEqual((result.to_arrow().schema.metadata or {}).get(b"ibex.ordering"),
                         b"g:desc_nulls_first,h:asc")
        tied = pl.DataFrame({"g": [1, 1, 1], "id": [3, 2, 1]}).lazy().sort("g", maintain_order=True).collect()
        self.assertEqual(tied["id"].to_list(), [3, 2, 1])

    def test_global_mean_and_row_count(self):
        result = pl.DataFrame({"x": [1, None, 5]}).lazy().select(avg=pl.mean("x"), n=pl.len()).collect()
        self.assertEqual(result.to_dict(as_series=False), {"avg": [3.0], "n": [3]})
        self.assertEqual(result.schema["n"], pa.uint32())

    def test_group_sort_reject_unsupported_shapes(self):
        root = pl.DataFrame({"x": [1]}).lazy()
        with patch.object(ibex_pyarrow, "execute_pipeline_stream") as execute:
            with self.assertRaises(NotImplementedError):
                root.group_by("x").agg(pl.col("x").alias("y"))
            with self.assertRaises(ValueError):
                root.group_by("x").agg(pl.sum("x"))
            with self.assertRaises(ValueError):
                root.sort(["x"], descending=[True, False])
            with self.assertRaises(NotImplementedError):
                pl.mean("x").sum()
            execute.assert_not_called()

    def test_prepared_input_reuses_ownership_and_categorical_codes(self):
        frame = pl.DataFrame({"g": ["a", "b"] * 500, "x": list(range(1000))})
        with patch.object(ibex_pyarrow, "bind_table", wraps=ibex_pyarrow.bind_table) as bind:
            root = frame.lazy()
            again = frame.lazy()
            self.assertEqual(bind.call_count, 1)
        # The native table retains the input after its Python frame is gone.
        del frame
        native = ibex_pyarrow.execute_pipeline("input;", tables={"input": root._source[1].capsule})
        self.assertTrue(pa.types.is_dictionary(native.schema.field("g").type))
        self.assertEqual(native["g"].to_pylist(), ["a", "b"] * 500)
        self.assertEqual(root.group_by("g").agg(n=pl.len()).sort("g").collect()["n"].to_list(), [500, 500])
        self.assertEqual(again.select(pl.sum("x")).collect().item(), 499500)
        changed = root.with_columns((pl.col("x") * 2).alias("x")).select(pl.sum("x"))
        self.assertEqual(changed.collect().item(), 999000)
        self.assertEqual(root.select(pl.sum("x")).collect().item(), 499500)

    def test_categorical_preparation_preserves_null_and_high_cardinality(self):
        root = pl.DataFrame({"g": [None, ""] * 500, "x": [1] * 1000}).lazy()
        result = root.group_by("g").agg(n=pl.len()).sort("g").collect()
        self.assertEqual(result.to_dict(as_series=False), {"g": [None, ""], "n": [500, 500]})
        unique = pl.DataFrame({"g": [f"key{i}" for i in range(1000)]}).lazy()
        native = ibex_pyarrow.execute_pipeline("input;", tables={"input": unique._source[1].capsule})
        self.assertFalse(pa.types.is_dictionary(native.schema.field("g").type))
        self.assertEqual(unique.select(pl.len()).collect().item(), 1000)


if __name__ == "__main__":
    unittest.main()
