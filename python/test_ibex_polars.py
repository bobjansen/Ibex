# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
"""Engine conformance, strict failures, caching and ownership tests."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import gc
import io
import math
import os
from pathlib import Path
import random
import sys
import tempfile
import unittest
from unittest.mock import patch
import weakref

import polars as pl
from polars.testing import assert_frame_equal
import pyarrow as pa
import pyarrow.parquet as pq

import ibex_pyarrow
from ibex_polars import IbexEngine
from ibex_polars._adapter import Adapter
from ibex_polars import _adapter as _adapter_module, _categories, _engine
from ibex_polars._engine import _to_polars


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.engine = IbexEngine()

    def equal(self, query, *, options=None):
        flags = options if options is not None else pl.QueryOptFlags()
        expected = query.collect(engine="streaming", optimizations=flags)
        actual = query.collect(engine=self.engine, optimizations=flags)
        assert_frame_equal(actual, expected, rel_tol=1e-12, abs_tol=1e-9)
        return actual

    def test_partitioned_window_reductions(self):
        data = pl.DataFrame({"g": ["a", None, "a", None, "b"], "h": [1, 2, 1, 1, 2],
                             "x": [2., 5., None, 3., None], "_ibex_window_0": range(5)})
        x = pl.col("x")
        for frame in (data.lazy(), data.clear().lazy()):
            self.equal(frame.select("g", total=x.sum().over("g"), centered=x - x.mean().over("g"),
                                    n=pl.len().over(["g", "h"]), present=x.count().over("h")))
            self.equal(frame.with_columns(g=x.first().over("g"), x=x.last().over("g")))
            self.equal(frame.filter(x == x.max().over("g")))
        source = self.engine.explain(data.lazy().select(a=x.min().over("g"), b=x.max().over("g")))
        self.assertEqual(source.count("by { `g` }"), 1)

    def test_reducing_a_scalar_window_within_an_outer_group(self):
        frame = pl.LazyFrame({"book": ["a", "b", "a", "a", "b", None, None],
                              "symbol": [1, 1, 1, 2, 2, None, None],
                              "price": [2., 90., 4., None, 9., 7., None],
                              "_ibex_window_0": [2, 1, 0, 3, 2, 2, 1]})
        price = pl.col("price")
        peak = price.max().over("symbol")
        last = price.last().over("symbol", order_by="_ibex_window_0")
        for source in (frame, frame.head(0)):
            for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                query = source.group_by("book", maintain_order=True).agg(
                    total=peak.sum(), average=peak.mean(), last_total=last.sum(), rows=pl.len())
                self.equal(query, options=flags)
                self.equal(source.select(
                    total=peak.sum().over("book"), by_symbol=peak.mean().over("symbol"),
                    spread=peak.std().over("book"), twos=pl.lit(2).over("symbol").sum().over("book")),
                    options=flags)
        totals = frame.group_by("book", maintain_order=True).agg(total=peak.sum())
        self.assertEqual(totals.collect(engine=self.engine)["total"].to_list(), [8., 99., 14.])

    def test_second_window_inherits_outer_tie_order(self):
        source = pl.LazyFrame({"book": [0, 1, 0, 0, 1, 0, 0], "symbol": ["a", "a", "a", "b", "a", "a", "b"],
                               "time": [2, None, None, 3, 1, 0, 1], "priority": [1, 1, 1, 2, 1, 1, 0],
                               "price": [8., None, 2., 5., 6., 3., 4.]})
        price = pl.col("price")
        first = price.first().over("symbol")
        last = price.last().over("symbol", order_by="priority")
        for frame in (source, source.head(0)):
            fields = []
            for desc in (False, True):
                ordering = dict(order_by="time", descending=desc, nulls_last=True)
                fields.extend([first.sum().over("book", **ordering).alias(f"sum_{desc}"),
                               last.first().over("book", **ordering).alias(f"first_{desc}")])
            self.equal(frame.select(fields))

    def test_variance_and_expressions_of_grouped_window_results(self):
        source = pl.LazyFrame({"book": [0, 0, 1, 0, 1, 2, 3], "symbol": [1, 2, 1, 2, 2, 3, 4],
                               "x": [1, 3, 100, 5, None, None, 4], "_ibex_window_0": range(7)})
        x = pl.col("x")
        peak = x.max().over("symbol")
        score = peak.cast(pl.Float64) - x
        for frame in (source, source.head(0)):
            fields = [score.var().alias("variance"), (peak > 3).sum().alias("hits"),
                      (peak * x).mean().alias("weighted"), x.var().over("symbol").max().alias("max_var")]
            self.equal(frame.group_by("book", maintain_order=True).agg(fields))
            self.equal(frame.select([field.over("book", order_by="_ibex_window_0") for field in fields]))
        special = pl.LazyFrame({"x": [float("nan"), 2., None, float("inf"), -1e150, 1e150],
                               "g": [1, 1, 2, 2, 3, 3]})
        self.equal(special.group_by("g", maintain_order=True).agg(x.var()))
        with self.assertRaises(NotImplementedError):
            source.select(x.var(ddof=0)).collect(engine=self.engine)

    def test_third_aggregation_respects_enclosing_groups_and_order(self):
        source = pl.LazyFrame({"desk": ["A", "B", "A", "B", "A", "A", "A", None],
                               "book": [1, 1, 1, 1, 2, 2, 2, 2], "symbol": [1, 1, 1, 2, 1, 2, 2, None],
                               "time": [2, 2, 1, 1, 2, 2, 1, None], "_ibex_window_0": range(8),
                               "price": [1, 9, 5, 8, 2, 4, 10, None]})
        price = pl.col("price")
        peak = price.max().over("symbol")
        book_peak = peak.max().over("book")
        total = book_peak.sum().alias("total")
        # Within desk A the two book maxima are 5 and 10. The first
        # contributes twice, the second three times.
        result = source.group_by("desk", maintain_order=True).agg(total).collect(engine=self.engine)
        self.assertEqual(result.rows(), [("A", 40), ("B", 18), (None, 0)])
        first = price.first().over("symbol", order_by="time", nulls_last=True)
        movement = (first - price).sum().over("book", order_by="time", descending=True)
        for frame in (source, source.head(0)):
            for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                self.equal(frame.group_by("desk", maintain_order=True).agg(
                    total, risk=movement.var(), combined=(book_peak + peak).sum()), options=flags)
                self.equal(frame.select(
                    risk=movement.var().over("desk", order_by="_ibex_window_0", descending=True),
                    opening=movement.first().over("desk", order_by="_ibex_window_0"),
                    total=total.over("desk")), options=flags)
                self.equal(frame.select(movement.sum()), options=flags)

    def test_repeated_ordered_window_reductions(self):
        frame = pl.LazyFrame({"book": [1, 0, 1, 0, 0, None, 1], "symbol": [2, 2, 1, 1, 2, 1, 1],
                              "time": [1, 0, 1, 2, 1, 0, 2], "price": [3., 1., 5., 7., None, 2., 8.]})
        price = pl.col("price")
        value = price
        for level in range(1, 16):
            if level % 3 == 0:
                # Polars can push last's slice into either side of the sum.
                value = (price + value if level % 2 else value + price).last()
            else:
                value = value.first() if level % 3 == 1 else value.mean()
            value = value.over("book" if level % 2 else "symbol", order_by="time", descending=level % 2 == 0)
            if level in (3, 7, 15):
                self.equal(frame.group_by("symbol", maintain_order=True).agg(value.mean()))
                self.equal(frame.select(value.mean().over("book")))

    def test_nested_windows_reuse_stable_order(self):
        data = pl.DataFrame({"g": [1, None, 1, None, 1, None, 1, None],
                             "t": [2, None, 2, None, None, 2, 2, 2],
                             "k": [0, 1, 0, 1, 0, None, 0, None],
                             "x": [7, 2, 5, 9, 1, 3, 8, 4],
                             "_ibex_window_0": range(8)})
        x = pl.col("x")
        for descending in (False, True):
            for nulls_last in (False, True):
                order = dict(order_by=["t", "k"], descending=descending, nulls_last=nulls_last)
                inner = x.last().over("g", **order)
                outer = (inner + x).first().over("g", **order)
                for frame in (data.lazy(), data.clear().lazy()):
                    query = frame.with_columns(result=outer)
                    self.equal(query)
                    self.assertEqual(self.engine.explain(query).count("[order {"), 2)
                for other in ({**order, "descending": not descending},
                              {**order, "nulls_last": not nulls_last}):
                    query = data.lazy().select(result=(inner + x).first().over("g", **other))
                    self.equal(query)
                    self.assertEqual(self.engine.explain(query).count("[order {"), 3)

    def test_nested_integer_sums_and_counts(self):
        source = pl.LazyFrame({"book": [0, 0, 1, 0, 1], "symbol": [1, 1, 1, 2, 2],
                               "lots": pl.Series([2**31 - 1, 1, 4, None, 3], dtype=pl.Int32)})
        lots = pl.col("lots")
        for frame in (source, source.head(0)):
            self.equal(frame.group_by("book", maintain_order=True).agg(
                lowest_total=lots.sum().over("symbol").min(), rows=pl.len().over("symbol").sum(),
                first_count=lots.count().over("symbol").first(),
                average_distinct=lots.n_unique().over("symbol").mean()))

    def test_nested_window_requires_float32_intermediate_rounding(self):
        source = pl.LazyFrame({"book": [0] * 4, "symbol": [1, 1, 1, 2],
                               "x": pl.Series([2**24, 1, 0, -3 * 2**24], dtype=pl.Float32)})
        query = source.group_by("book").agg(pl.col("x").sum().over("symbol").sum())
        self.assertEqual(query.collect(engine="streaming")["x"].item(), 0.)
        with self.assertRaisesRegex(NotImplementedError, "Float32"):
            query.collect(engine=self.engine)

    def test_drop_nans_keeps_nulls_in_grouped_reductions(self):
        for dtype in (pl.Float32, pl.Float64):
            nan = float("nan")
            data = pl.DataFrame({"g": [1, 2, 1, 3, 1, 2, 4, 4],
                                 "x": pl.Series([nan, nan, 2., nan, nan, nan, -0., 0.], dtype=dtype),
                                 "y": pl.Series([None, 0., 0., None, 0., 0., -0., 0.], dtype=dtype)})
            x = pl.col("x").drop_nans()
            fields = [getattr(x, op)().alias(op) for op in
                      ("len", "count", "null_count", "first", "last", "n_unique", "min", "max")]
            if dtype == pl.Float64:
                fields += [x.sum().alias("total"), x.mean().alias("average")]
            data = data.with_columns(x=pl.col("x") + pl.col("y"))
            for frame in (data.lazy(), data.clear().lazy()):
                self.equal(frame.select(x.alias("clean")))
                self.equal(frame.group_by("g", maintain_order=True).agg(fields))
                self.equal(frame.select(fields))
                self.equal(frame.select([e.over("g") for e in fields]))

    def test_grouped_float_extrema_skip_initial_nan(self):
        nan = float("nan")
        frame = pl.LazyFrame({"g": [0, 1, 0, 2, 1, 0, 3],
                              "x": [nan, nan, 5., None, None, -2., nan]})
        self.equal(frame.select(lo=pl.col("x").min().over("g"), hi=pl.col("x").max().over("g")))

    def test_grouped_fill_null(self):
        data = pl.DataFrame({"g": [1, 2, 1, 3, 1, 2, None, None],
                             "t": [3, 2, 1, 1, 2, 1, 2, 1],
                             "x": [float("nan"), None, 2., None, None, 3., -0., 0.]})
        x = pl.col("x")
        for frame in (data.lazy(), data.clear().lazy()):
            self.equal(frame.select(x.fill_null(0), row=x.fill_null(pl.col("t").cast(pl.Float64))))
            self.equal(frame.select(global_mean=x.fill_null(x.mean()),
                                    group_mean=x.fill_null(x.mean()).over("g"),
                                    group_max=x.fill_null(x.max().over("g"))))
            self.equal(frame.group_by("g", maintain_order=True).agg(
                total=x.fill_null(x.mean()).sum(), first_filled=x.forward_fill().sum()))
            for direction in ("forward", "backward"):
                filled = x.fill_null(strategy=direction)
                for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                    self.equal(frame.select(filled, by_group=filled.over("g"),
                                            ordered=filled.over("g", order_by="t")), options=flags)
                    self.equal(frame.select((filled + 1).mean().over("g", order_by="t")), options=flags)
            self.equal(frame.select(low=x.fill_null(strategy="min").over("g"),
                                    high=x.fill_null(strategy="max").over("g"),
                                    first=x.fill_null(x.first()).over("g", order_by="t")))

    def test_directional_fill_across_chunks(self):
        data = pl.concat([pl.DataFrame({"g": [1, 2], "x": pl.Series(v, dtype=pl.String)})
                          for v in (["old", None], [None, None], [None, "new"])], rechunk=False)
        x = pl.col("x")
        self.equal(data.lazy().select(x.forward_fill(), back=x.backward_fill(),
                                      grouped=x.forward_fill().over("g"), next=x.backward_fill().over("g")))
        with self.assertRaises(NotImplementedError):
            data.lazy().select(x.forward_fill(limit=1).over("g")).collect(engine=self.engine)

    def test_string_extrema(self):
        data = pl.DataFrame({"g": [2, 1, 2, 1, 3, 2], "s": ["é", "", "z", None, None, "aa"]})
        for frame in (data.lazy(), data.clear().lazy()):
            for expr in (pl.col("s").min(), pl.col("s").max()):
                self.equal(frame.select(expr))
                self.equal(frame.group_by("g", maintain_order=True).agg(expr))
                self.equal(frame.select(expr.over("g")))
                self.equal(frame.select(expr.over("g", mapping_strategy="explode")))

    def test_filtered_sum(self):
        data = pl.DataFrame({"g": [2, 1, 2, 1, 3, 4], "x": [1, 1, None, 0, None, 1],
                             "keep": [True, None, True, True, True, False]})
        for dtype in (pl.Int32, pl.Int64, pl.Float64, pl.Boolean):
            values = data.with_columns(pl.col("x").cast(dtype))
            expr = pl.col("x").filter(pl.col("keep")).sum()
            for frame in (values.lazy(), values.clear().lazy()):
                self.equal(frame.select(expr))
                self.equal(frame.group_by("g", maintain_order=True).agg(expr))
                self.equal(frame.select(expr.over("g")))
                self.equal(frame.select(expr.over("g", mapping_strategy="explode")))
        filtered = pl.col("x").filter(pl.col("keep"))
        nullable = pl.when(filtered.count() > 0).then(filtered.sum())
        self.equal(data.lazy().select(nullable.over("g")))
        with self.assertRaises(NotImplementedError):
            self.engine.explain(data.lazy().select(pl.col("x").filter(pl.col("keep").first()).sum()))

    def test_grouped_literal_outputs(self):
        data = pl.DataFrame({"g": [2, None, 2, 1, None], "h": ["a", "b", "a", "a", "a"],
                             "x": [5, 1, None, 3, 9]})
        for frame in (data.lazy(), data.clear().lazy()):
            groups = frame.group_by("g", "h", maintain_order=True)
            self.equal(groups.agg(x=pl.lit(1).sort(), missing=pl.lit(None, dtype=pl.String)))
            mixed = groups.agg(label=pl.lit("group"), total=pl.col("x").sum(), x=pl.lit(False))
            self.equal(mixed)
            self.equal(mixed.slice(1, 2))

    def test_resident_row_index(self):
        data = pl.DataFrame({"x": [None, 12, 7]})
        for frame in (data.lazy(), data.clear().lazy()):
            self.equal(frame.with_row_index("position", offset=11))
            self.equal(frame.with_row_index("position").select("position"))
        with self.assertRaises(pl.exceptions.ComputeError):
            self.engine.explain(data.lazy().with_row_index("position", offset=2**32 - 2))

    def test_sort_of_scalar_reduction(self):
        data = pl.DataFrame({"g": [2, 1, 2, 3], "x": [4, None, 2, None]})
        total = pl.col("x").sum()
        ordered = total.sort(descending=True, nulls_last=True)
        for frame in (data.lazy(), data.clear().lazy()):
            for opts in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                self.equal(frame.select(ordered), options=opts)
                self.equal(frame.group_by("g", maintain_order=True).agg(ordered), options=opts)
                self.equal(frame.select(ordered.over("g")), options=opts)

    def test_exploded_scalar_window_projection(self):
        data = pl.DataFrame({"g": [2, None, 2, 2, None, 1], "h": [0, 0, 1, 0, 0, 1],
                             "x": [5, 1, None, 3, 9, None], "_ibex_explode_0": range(6)})
        def explode(expr):
            return expr.over(["g", "h"], mapping_strategy="explode")
        for frame in (data.lazy(), data.clear().lazy()):
            for opts in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                self.equal(frame.select(g=explode(pl.col("x").first()), n=explode(pl.len()),
                                        k=explode(pl.lit(7))), options=opts)
                self.equal(frame.select(a=explode(pl.lit("v")), b=explode(pl.lit(4).sort())),
                           options=opts)
        for query in (data.lazy().select(explode(pl.col("x"))),
                      data.lazy().select(explode(pl.len()), pl.col("x")),
                      data.lazy().select(explode(pl.len()), pl.col("x").max().over("g", mapping_strategy="explode")),
                      data.lazy().select(pl.col("x").first().over("g", order_by="h", mapping_strategy="explode"))):
            with self.assertRaises(NotImplementedError):
                self.engine.explain(query)

    def test_window_order_restores_input_positions(self):
        frame = pl.LazyFrame({"g": [1, 2, 1, 1, 2], "k": [2, 3, None, 2, 1], "v": range(5)})
        for descending in (False, True):
            for last in (False, True):
                opts = dict(order_by="k", descending=descending, nulls_last=last)
                self.equal(frame.with_columns(first=pl.col("v").first().over("g", **opts),
                                              last=pl.col("v").last().over("g", **opts)))
        self.equal(frame.select(a=pl.col("v").first().over("g", order_by="k"),
                                b=pl.col("v").first().over("g", order_by="v", descending=True)))

    def test_ordered_first_last(self):
        data = pl.DataFrame({"g": [2, 1, 2, 1, 2, 1], "v": [None, 5, 7, None, 9, 11],
                             "a": [2, None, 2, 3, 1, 3], "b": ["x", "q", "x", "y", "z", "y"]})
        for frame in (data.lazy(), data.clear().lazy()):
            v = pl.col("v")
            e = v.sort_by(["a", "b"], descending=[False, True], nulls_last=[True, False],
                          maintain_order=True)
            f = (v + 1).sort_by(pl.col("a") + 2, maintain_order=True)
            for opts in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                self.equal(frame.select(lo=e.first(), hi=e.last(), other=f.first()), options=opts)
                self.equal(frame.group_by("g", maintain_order=True).agg(
                    lo=e.first(), hi=e.last(), other=f.first(), original=v.first()), options=opts)
                self.equal(frame.select("g", lo=e.first().over("g"), hi=e.last().over("g")), options=opts)

    def test_mixed_order_endpoints_share_groups(self):
        # Explicit min_by/max_by may return either tied payload. Give them
        # equal quotes while the stable sort sees distinguishable rows.
        data = pl.DataFrame({"g": [1, None, 1, 2, None, 1, 1, 2],
                             "k": [2., float("nan"), 2., None, -0., None, -1., None],
                             "t": [2, 0, 1, 0, 1, 3, 0, 0],
                             "x": ["A", "B", "C", "D", None, "F", "G", "H"],
                             "quote": ["A", "B", "A", "D", None, "F", "G", "H"]})
        x = pl.col("x")
        edges = [pl.col("quote").min_by("k").alias("minimum"), pl.col("quote").max_by("k").alias("maximum"),
                 x.sort_by("k", nulls_last=False, maintain_order=True).last().alias("last_tie"),
                 x.sort_by(["k", "t"], descending=[True, False], nulls_last=True, maintain_order=True).first().alias("two_keys")]
        for frame in (data.lazy(), data.clear().lazy()):
            queries = [frame.group_by("g", maintain_order=True).agg(edges), frame.select(edges),
                       frame.with_columns(e.over("g") for e in edges)]
            for query in queries:
                self.equal(query)
                plan = self.engine.explain(query)
                self.assertIn("__ibex_grouped_endpoint(", plan)
                self.assertNotIn("[order {", plan)

    def test_temporal_quantiles(self):
        for dtype, ticks in (
                (pl.Duration("ns"), [2**63 - 1, -2**63, None, 4, 10, None]),
                (pl.Date, [-3, 2, None, 0, 8, None]),
                (pl.Datetime("ns", "Asia/Tokyo"), [1700000000000000001, -5, None, 7, -8, None]),
                (pl.Duration("ms"), [-9, 0, None, 2, 7, None]),
                (pl.Time, [9, 1, None, 3, 5, None])):
            data = pl.DataFrame({"g": [2, 1, 3, 2, 1, 3], "v": pl.Series(ticks, dtype=dtype)})
            for frame in (data.lazy(), data.clear().lazy()):
                for q in (0, 0.25, 0.5, 1, 1e-5):
                    reductions = [pl.col("v").quantile(q, mode).alias(mode)
                                  for mode in ("nearest", "lower", "higher", "linear")]
                    self.equal(frame.group_by("g", maintain_order=True).agg(reductions))
                    self.equal(frame.select([e.over("g") for e in reductions]))
                    self.equal(frame.select([e.over("g", mapping_strategy="explode") for e in reductions]))
                    self.equal(frame.select(reductions))

    def test_decimal_literal_comparisons_and_casts(self):
        high = Decimal("123456789012345678901234567890.12345679")
        low = Decimal("123456789012345678901234567890.12345678")
        data = pl.DataFrame({"d": [low, high, None], "i": [2**63 - 1, -(2**63), None]})
        d, i = pl.col("d"), pl.col("i")
        null = pl.lit(None, pl.Decimal(38, 8))
        for frame in (data.lazy(), data.clear().lazy()):
            self.equal(frame.select(d < high, rev=pl.lit(low) < d, eq=d.eq_missing(high),
                                    missing=d.eq_missing(null), between=d.is_between(low, high)))
            self.equal(frame.with_columns(null=null, bound=pl.lit(high), exact=i.cast(pl.Decimal(38, 19))))

    def test_checked_decimal_casts(self):
        for values, source in (([99, -99, 100, -100, None], pl.Int64),
                               ([Decimal(v) for v in ("99.9", "-99.9", "100.0", "-100.0")] + [None],
                                pl.Decimal(5, 1))):
            frame = pl.LazyFrame({"x": values}, schema={"x": source})
            self.equal(frame.select(pl.col("x").cast(pl.Decimal(4, 2), strict=False)))
            query = frame.select(pl.col("x").cast(pl.Decimal(4, 2)))
            with self.assertRaises(pl.exceptions.InvalidOperationError):
                query.collect(engine=self.engine)
        # Polars rounds ties to even when dropping scale. Native Decimal
        # rounds ties away from zero, so this path must stay unsupported.
        frame = pl.LazyFrame({"x": [Decimal("1.25")]})
        with self.assertRaises(NotImplementedError):
            frame.select(pl.col("x").cast(pl.Decimal(3, 1))).collect(engine=self.engine)

    def test_decimal_sort_keys_and_endpoints(self):
        # Adjacent 38-digit values differ in the last fractional digit.
        high = Decimal("123456789012345678901234567890.12345679")
        low = Decimal("123456789012345678901234567890.12345678")
        minus = Decimal("-123456789012345678901234567890.12345679")
        keys = pl.Series("k", [high, low, None, minus, low, None], dtype=pl.Decimal(38, 8))
        data = pl.DataFrame({"k": keys, "g": [0, 0, 1, 1, 0, 1], "x": range(6)})
        for frame in (data.lazy(), data.clear().lazy()):
            edge = pl.col("k").filter(pl.col("g") == 0).sort(nulls_last=True).first()
            payload = pl.col("x").sort_by("k", maintain_order=True).last()
            self.equal(frame.sort("k", nulls_last=True, maintain_order=True))
            self.equal(frame.select(edge, payload))
            self.equal(frame.select(pl.col("k").min(), maximum=pl.col("k").max()))
            self.equal(frame.group_by("g", maintain_order=True).agg(edge, payload))
            self.equal(frame.select(edge.over("g"), payload.over("g")))
            self.equal(frame.with_row_index("i").rolling("i", period="3i").agg(edge, payload))

    def test_sorted_rolling_group_endpoints(self):
        data = pl.DataFrame({"k": [None, 3., 3., float("nan"), None, -1., -1.],
                             "v": ["p", "q", None, "s", "t", "u", "v"],
                             "keep": [True, None, True, False, False, False, True]})
        for frame in (data.lazy(), data.clear().lazy()):
            indexed = frame.with_row_index("t", offset=9)
            for width in (1, 3, 20):
                ordered = pl.col("v").sort_by("k", maintain_order=True, nulls_last=True)
                filtered = pl.col("k").filter("keep").sort(descending=True)
                query = indexed.rolling("t", period=f"{width}i").agg(
                    lo=ordered.first(), hi=ordered.last(), filtered=filtered.first())
                for opts in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                    self.equal(query, options=opts)
        # Gaps change an index-duration window's membership.
        sparse = data.lazy().with_row_index("t").filter(pl.col("t") != 2)
        with self.assertRaises(NotImplementedError):
            self.engine.explain(sparse.rolling("t", period="3i").agg(pl.col("k").sort().last()))

    def test_ordered_single_endpoint(self):
        frame = pl.LazyFrame({"g": [2, 1, 2, 1, 3, 3], "t": [1, None, 1, 2, None, None],
                              "v": ["a", None, None, "d", "e", "f"], "_ibex_window_0": range(6)})
        e = pl.col("v").sort_by("t", maintain_order=True)
        for edge in (e.first(), e.last()):
            self.equal(frame.select(edge))
            self.equal(frame.head(0).select(edge))
            query = frame.group_by("g", maintain_order=True).agg(edge)
            self.equal(query)
            self.assertIn("[head 1, by", self.engine.explain(query))
        self.equal(frame.group_by("g", maintain_order=True).agg(lo=e.first(), hi=e.last()))

    def test_sorted_slice_projection(self):
        data = pl.DataFrame({"a": [1, None, 1, 2, 1, None], "b": [4, 0, 4, 3, None, 0],
                             "v": ["z", None, "q", "x", "t", "u"], "_ibex_sorted_slice_0": range(6)})
        for frame in (data.lazy(), data.clear().lazy()):
            keys = [pl.col("a") + 1, "b"]
            opts = dict(descending=[True, False], nulls_last=[False, True], maintain_order=True)
            v = pl.col("v").sort_by(keys, **opts)
            b = (pl.col("b") + 3).sort_by(keys, **opts)
            for offset, length in ((0, 0), (0, 2), (2, 3), (9, 2), (1, None),
                                   (-3, 2), (-8, 3), (-8, 1), (-4, None)):
                query = frame.select(v.slice(offset, length), a=b.slice(offset, length))
                for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                    self.equal(query, options=flags)
            self.equal(frame.select(x=v.head(2), y=v.head(2)))
        q = data.lazy().select(pl.col("v").sort_by("b", maintain_order=True).slice(2, 3))
        self.assertIn("[order { `b` asc_nulls_first }][head 5]", self.engine.explain(q))
        q = data.lazy().select(pl.col("b").sort().slice(-3, 2))
        self.assertIn("[order { `b` asc_nulls_first }][tail 3]", self.engine.explain(q))

    def test_reverse_sorted_projection_and_topk(self):
        data = pl.DataFrame({"a": [1, None, 1, 2, 1, None, 1], "b": [4, 1, 4, None, None, 1, 4],
                             "_ibex_sorted_slice_0": range(7), "price": [8, 7, 6, 5, 4, None, 2]})
        opts = dict(descending=[False, True], nulls_last=[False, True], maintain_order=True)
        row = pl.col("_ibex_sorted_slice_0").sort_by(["a", "b"], **opts).reverse()
        price = pl.col("price").sort_by(["a", "b"], **opts).reverse()
        for frame in (data.lazy(), data.clear().lazy()):
            for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                self.equal(frame.select(row, price), options=flags)
                self.equal(frame.select(row.head(3), price.head(3)), options=flags)
                self.equal(frame.select(row.slice(-5, 3)), options=flags)
                self.equal(frame.select(x=row.head(3), y=row.head(3)), options=flags)
        query = data.lazy().select(row.head(3))
        self.assertEqual(query.collect(engine=self.engine).to_series().to_list(), [3, 4, 6])
        self.assertIn("][head 3]", self.engine.explain(query))
        self.assertEqual(self.engine.explain(query).count("[order {"), 1)

    def test_sorted_slice_preserves_independent_projections(self):
        frame = pl.LazyFrame({"a": [3, 4, 2], "b": [7, 0, 1]})
        a = pl.col("a").sort_by("b").head(2)
        for other in (pl.col("b").sort_by("a").head(2), pl.col("b").sort().tail(2), pl.col("b")):
            with self.assertRaises(NotImplementedError):
                self.engine.explain(frame.select(a, other))

    def test_sorted_nonnumeric_endpoints(self):
        for values in (["z", None, "a"], [True, None, False], [date(2000, 1, 1), None, date(2011, 1, 1)]):
            frame = pl.LazyFrame({"v": values})
            for last in (True, False):
                e = pl.col("v").sort(nulls_last=last)
                self.equal(frame.select(e.first()))
                self.equal(frame.select(e.last()))

    def test_ordered_edges_filtered_and_skipping_null_keys(self):
        frame = pl.LazyFrame({"g": [1, 2, 1, 2, 3, 3, 4], "v": [1, 2, None, 4, 5, 6, 7],
                              "k": [None, float("nan"), 1., 4., None, None, float("nan")]})
        k, v = pl.col("k"), pl.col("v")
        filtered = k.filter(pl.col("g") < 3).sort(nulls_last=True)
        for agg in (frame.select, frame.group_by("g", maintain_order=True).agg):
            for opts in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                self.equal(agg(lo=v.min_by(k), hi=v.max_by(k),
                               first=filtered.first(), last=filtered.last()), options=opts)

    def test_window_order_by_multiple_keys(self):
        data = pl.DataFrame({"g": [0, 1, 0, 1, 0, 0, 0, 0],
                             "a": ["x", "y", None, "y", "x", None, "x", "x"],
                             "b": [1, None, 3, 2, None, 1, 2, 2], "v": range(8)})
        v = pl.col("v")
        for frame in (data.lazy(), data.clear().lazy()):
            for descending in (False, True):
                for last in (False, True):
                    keys = ["a", pl.col("b") + 1]
                    opts = dict(order_by=keys, descending=descending, nulls_last=last)
                    self.equal(frame.with_columns(running=v.cum_sum().over("g", **opts),
                                                  prev=v.shift().over("g", **opts),
                                                  first=v.first().over(**opts),
                                                  other=v.shift().over("g", order_by=keys,
                                                                       descending=not descending)))

    def test_window_order_by_selector(self):
        frame = pl.LazyFrame({"g": [0, 1, 0, 0], "a": [1, 0, 1, None], "b": [1, 1, 2, 0], "v": [5, 1, 3, 2]})
        keys = [pl.selectors.by_name("a", "b"), "a"]
        self.equal(frame.select(pl.col("v").shift().over("g", order_by=keys, descending=True)),
                   options=pl.QueryOptFlags.none())

    def test_scalar_only_encoded_window_order(self):
        frame = pl.LazyFrame({"v": [4, 3, 2]})
        query = frame.select(pl.col("v").shift().over(order_by=[pl.lit(1), pl.lit(2)]))
        self.equal(query)
        with self.assertRaises(pl.exceptions.ShapeError):
            query.collect(engine="streaming", optimizations=pl.QueryOptFlags.none())
        with self.assertRaisesRegex(NotImplementedError, "row-sized key"):
            query.collect(engine=self.engine, optimizations=pl.QueryOptFlags.none())

    def test_window_ordered_row_number(self):
        data = pl.DataFrame({"g": [0, 1, 0, 0, 1], "a": [1, 1, 1, None, 1], "b": [2, 0, 1, 2, 1]})
        for frame in (data.lazy(), data.clear().lazy()):
            for keys in (["a", "b"], ["b", pl.lit(None)], ["b", pl.len()]):
                self.equal(frame.select(
                    zero=pl.int_range(pl.len()).over("g", order_by=keys),
                    one=pl.int_range(1, pl.len() + 1).over("g", order_by=keys, descending=True),
                ))
        with self.assertRaises(NotImplementedError):
            self.engine.explain(data.lazy().select(pl.int_range(1, pl.len()).over("g", order_by="a")))

    def test_window_cumulative_sums(self):
        frame = pl.LazyFrame({"g": [0, 1, 0, 1, 0], "k": [2, 3, None, 2, 1],
                              "x": pl.Series([2**31 - 1, None, 1, None, 3], dtype=pl.Int32)})
        x = pl.col("x")
        self.equal(frame.select(x.cum_sum().over("g"), global_sum=x.cum_sum().over(order_by="k"),
                                ordered=x.cum_sum().over(pl.col("g") + 1, order_by="k")))
        self.equal(frame.head(0).with_columns(running=x.cum_sum().over("g")))

    def test_shift_over_a_partition(self):
        frame = pl.LazyFrame({"g": [0, 1, 0, 1, 0], "x": [1., None, None, 2., 3.]})
        for offset in (0, 1, -1, 2, -20):
            shift = pl.col("x").shift(offset)
            self.equal(frame.select(shift.over("g"), ordered=shift.over("g", order_by="x")))
            self.equal(frame.head(0).select(shift.over("g")))

    def test_ordered_price_changes(self):
        prices = [11., 80., None, 85., 10., float("nan"), float("inf"), 10.]
        frame = pl.LazyFrame({"symbol": ["a", "b", "a", "b", "a", "a", None, "a"],
                              "time": [2, None, 2, 1, 1, 3, None, 1],
                              "seq": [2, 0, 1, 0, 0, 4, 0, 0], "price": prices})
        price = pl.col("price")
        for descending in (True, False):
            for n in (1, -1, 0, 2, 20):
                change = price.diff(n).over("symbol", order_by=["time", "seq"],
                                            descending=descending, nulls_last=True)
                self.equal(frame.select("symbol", change=change, positive=change > 0))
                self.equal(frame.head(0).with_columns(change=change))
        self.equal(frame.filter(price.diff().over("symbol", order_by="time") > 0))

    def test_ordered_diff_preserves_rows_and_time_ties(self):
        # Each group crosses the small-sort cutoff, with tied compound keys
        # and nulls in both keys and prices.
        n = 603
        quotes = pl.DataFrame({
            "g": [None if i % 3 == 0 else i % 3 for i in range(n)],
            "t": pl.Series([None if i % 11 == 0 else i % 7 for i in range(n)]).cast(pl.Datetime("ns")),
            "s": [None if i % 17 == 0 else i % 5 for i in range(n)],
            "x": [None if i % 13 == 0 else float(i * i) for i in range(n)],
        })
        for frame in (quotes.lazy(), quotes.clear().lazy()):
            for descending in (False, True):
                for nulls_last in (False, True):
                    delta = pl.col("x").diff().over("g", order_by=["t", "s"],
                                                   descending=descending, nulls_last=nulls_last)
                    query = frame.select(delta.alias("change"))
                    self.equal(query)
                    self.assertIn("__ibex_ordered_diff(", self.engine.explain(query))

    def test_integer_price_changes(self):
        price = pl.col("price")
        for dtype, low, high in ((pl.Int8, -128, 127), (pl.Int16, -(2**15), 2**15 - 1),
                                 (pl.Int32, -(2**31), 2**31 - 1), (pl.UInt8, 0, 255),
                                 (pl.UInt16, 0, 65535), (pl.UInt32, 0, 2**32 - 1)):
            frame = pl.LazyFrame({"price": [high, low, high, None], "time": [0, 1, 2, 3]},
                                 schema_overrides={"price": dtype})
            change = price.diff().over(order_by="time")
            self.equal(frame.select(delta=change, negative=change < 0))
        with self.assertRaises(NotImplementedError):
            frame.select(price.diff(null_behavior="drop").over(order_by="time")).collect(engine=self.engine)

    def test_source_null_counts_apply_only_to_unmodified_window_inputs(self):
        frame = pl.LazyFrame({"g": [1, 1, 1], "x": [2, 3, 4]})
        x = pl.col("x")
        fields = [x.cum_sum().over("g").alias("total"), x.shift().over("g").alias("previous")]
        self.equal(frame.select(fields))
        self.assertNotIn("is_null", self.engine.explain(frame.select(fields)))
        self.equal(frame.with_columns(pl.when(x != 3).then(x).alias("x")).select(fields))

    def test_rank_over_with_ties_nulls_and_nans(self):
        frame = pl.LazyFrame({"g": [1, 2, 1, 1, 2, 1], "x": [2., None, 2., float("nan"), 3., float("nan")]})
        for method in ("average", "min", "max", "dense", "ordinal"):
            for descending in (False, True):
                rank = pl.col("x").rank(method, descending=descending)
                self.equal(frame.select(rank.over("g"), same_group=pl.len().over("g")))
                self.equal(frame.head(0).select(rank.over("g")))

    def test_trailing_integer_windows(self):
        x = pl.col("x")
        data = pl.DataFrame({"g": [1, 2, 1, 2, 1, 1, 2], "x": [None, -4, None, 0, 9, -3, None]})
        for frame in (data.lazy(), data.clear().lazy()):
            for minimum in (1, 2, 3):
                for op in (x.rolling_sum, x.rolling_mean, x.rolling_min, x.rolling_max):
                    rolling = op(3, min_samples=minimum)
                    self.equal(frame.select(rolling, grouped=rolling.over("g"),
                                            ordered=rolling.over("g", order_by="x")))

    def test_rolling_sum_and_mean_precision_and_frame_edges(self):
        values = [None, -1e16, 3., 1e16, 0.25, None, float("inf"), 1., float("-inf"),
                  float("nan"), None, 2., None, None, None, None, None, 7.]
        for dtype in (pl.Float32, pl.Float64, pl.Int64, pl.UInt32):
            data = values if dtype.is_float() else [None, 0, 3, 2**32 - 1, 2**31, None, 7, None]
            series = pl.Series("x", data, dtype=dtype)
            frame = pl.DataFrame({"x": series, "g": [i % 2 for i in range(len(series))]}).lazy()
            for size, minimum in ((0, 0), (1, 0), (2, 1), (3, 0), (4, 4), (63, 3)):
                for centered in (False, True):
                    opts = dict(window_size=size, min_samples=minimum, center=centered)
                    total = pl.col("x").rolling_sum(**opts)
                    mean = pl.col("x").rolling_mean(**opts)
                    query = frame.select(total=total, mean=mean, grouped=total.over("g"),
                                         grouped_mean=mean.over("g"))
                    with self.subTest(dtype=dtype, size=size, minimum=minimum, centered=centered):
                        assert_frame_equal(query.collect(engine=self.engine), query.collect(engine="streaming"),
                                           check_exact=True)

    def test_interleaved_rolling_groups_write_nulls_to_original_rows(self):
        size = 180_000
        frame = pl.DataFrame({"row": range(size)}).with_columns(
            g=pl.col("row") % 97, x=pl.when(pl.col("row") % 11 != 0).then(pl.col("row") * 0.25)).lazy()
        x = pl.col("x")
        query = frame.select(s=x.rolling_sum(9, min_samples=9).over("g"),
                             m=x.rolling_mean(6, min_samples=6, center=True).over("g"))
        assert_frame_equal(query.collect(engine=self.engine), query.collect(engine="streaming"), check_exact=True)

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_computed_rolling_values_across_parquet_row_groups(self):
        data = pl.DataFrame({"x": [1., 3., None, 7., 4., 2.] * 1000, "g": [1, 2] * 3000,
                             "big": [2**60, 2**60 + 1, None, -2**60, -2**60 + 1, 2**60] * 1000})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "rolling.parquet"
            data.write_parquet(path, row_group_size=149)
            value = pl.col("x") * 2 + 3
            query = pl.scan_parquet(path).select(
                total=value.rolling_sum(303, min_samples=128),
                mean=value.rolling_mean(305, min_samples=24, center=True).over("g"),
                rank=value.rolling_rank(303, "min", min_samples=128),
                dense=pl.col("big").rolling_rank(305, "dense", center=True).over("g"))
            self.equal(query)

    def test_indexed_rolling_sums_and_means(self):
        x = pl.col("x")
        data = dict(g=[1, 2, 1, 1, 1, 2, 2, 1, 2],
                    i=[3, 1, 3, None, 1, 4, 1, 8, 9],
                    x=[None, 5., 3., 19., float("inf"), -3., -0., float("nan"), 4.])
        for dtype, span in ((pl.Int64, "3i"), (pl.Date, "3d"), (pl.Datetime("ns"), "3ns"),
                            (pl.Datetime("ms", "Europe/Amsterdam"), "3ms")):
            frame = pl.LazyFrame(data, schema_overrides={"i": dtype})
            for closed in ("none", "both", "left", "right"):
                for minimum in (0, 1, 3):
                    opts = dict(by="i", window_size=span, closed=closed, min_samples=minimum)
                    total, mean = x.rolling_sum_by(**opts), x.rolling_mean_by(**opts)
                    q = frame.select(s=total, m=mean, gs=total.over("g"), gm=mean.over("g"))
                    with self.subTest(dtype=dtype, closed=closed, minimum=minimum):
                        assert_frame_equal(q.collect(engine=self.engine), q.collect(engine="streaming"),
                                           check_exact=True)

    def test_boolean_rolling_sums_and_means(self):
        frame = pl.LazyFrame({"x": [True, None, False, True, True, None],
                              "i": [0, 3, 1, 1, 2, 5], "g": [0, 0, 1, 0, 1, 1]})
        x = pl.col("x")
        for expr in (x.rolling_sum(3, min_samples=1), x.rolling_mean(2, center=True),
                     x.rolling_sum_by("i", "2i"), x.rolling_mean_by("i", "2i")):
            self.equal(frame.select(global_result=expr, grouped_result=expr.over("g")))

    def test_rolling_ranks(self):
        values = [3, 1, 3, None, 2, 1, 3, None, 4, 2, 4, 1]
        for dtype in (pl.Int64, pl.Float32, pl.Float64, pl.UInt8, pl.Boolean,
                      pl.Date, pl.Time, pl.Datetime("ns"), pl.Duration("us")):
            x = pl.Series(values).cast(dtype)
            if dtype.is_float():
                x = pl.Series([0., -0., float("inf"), None, float("nan"), -1.,
                               float("nan"), None, float("-inf"), 0., 9., -9.], dtype=dtype)
            frame = pl.LazyFrame({"x": x, "g": [0, 1, 0] * 4,
                                  "i": [1, 3, None, 1, 3, 5, 1, 2, 6, 5, 6, 1]})
            for method in ("average", "min", "max", "dense"):
                value = pl.col("x")
                expressions = [
                    value.rolling_rank(4, method, min_samples=minimum, center=center)
                    for minimum in (0, 2, 4) for center in (False, True)
                ] + [
                    value.rolling_rank_by("i", "3i", method, min_samples=2, closed=closed)
                    for closed in ("right", "both")
                ]
                for expr in expressions:
                    with self.subTest(dtype=dtype, method=method, expr=expr):
                        self.equal(frame.select(a=expr, b=expr.over("g")))

    def test_boolean_all_over_rolling_rank_bounds(self):
        frame = pl.LazyFrame({"x": [1, 2, None, 1]})
        x = pl.col("x")
        ranked = frame.with_columns(rank=x.rolling_rank(2, min_samples=1))
        predicate = (pl.col("rank") >= 1) & (pl.col("rank") <= 2)
        self.equal(ranked.select(predicate.all()))
        for values in ([], [None], [True, None], [False, None], [True, True]):
            data = pl.LazyFrame({"x": pl.Series(values, dtype=pl.Boolean)})
            self.equal(data.select(default=x.all(), kleene=x.all(ignore_nulls=False)))

    def test_rolling_rank_by_requires_right_endpoint(self):
        frame = pl.LazyFrame({"x": [1, 2], "t": [2, 3]})
        for closed in ("none", "left"):
            query = frame.select(pl.col("x").rolling_rank_by("t", "2i", closed=closed))
            for engine in (self.engine, "streaming"):
                with self.assertRaisesRegex(pl.exceptions.InvalidOperationError, "closed on the right"):
                    query.collect(engine=engine)

    def test_large_rolling_rank_block_boundaries(self):
        n = 131093
        rows = pl.int_range(0, n, eager=True)
        frame = pl.DataFrame({"i": rows}).with_columns(
            x=pl.when(pl.col("i") % 131 != 0).then((pl.col("i") * 107) % 701),
            t=pl.col("i") // 19).lazy()
        for width, center, method in ((128, False, "average"), (129, True, "max"),
                                      (4096, True, "dense")):
            expr = pl.col("x").rolling_rank(width, method, center=center, min_samples=width // 2)
            self.equal(frame.select(expr))
        for interval in ("60i", "10000i"):
            expr = pl.col("x").rolling_rank_by("t", interval, "dense", closed="both")
            self.equal(frame.select(expr))

    def test_rolling_rank_random_ties(self):
        for last in (1, None):
            frame = pl.LazyFrame({"x": [1] * 23 + [last], "g": [1, 2] * 12,
                                  "i": [None, 1, 1, 0, 2, 3] * 4})
            x = pl.col("x")
            for seed in (0, 2**64 - 1):
                for expr in (x.rolling_rank(5, "random", seed=seed, min_samples=3, center=True),
                             x.rolling_rank_by("i", "2i", "random", seed=seed, closed="both")):
                    self.equal(frame.select(a=expr, b=expr.over("g")))
            bounds = frame.select(*[x.rolling_rank(5, m, min_samples=1).alias(m)
                                    for m in ("min", "random", "max")]).collect(engine=self.engine)
            for low, draw, high in bounds.iter_rows():
                if low is None:
                    self.assertIsNone(draw)
                else:
                    self.assertLessEqual(low, draw)
                    self.assertLessEqual(draw, high)

    def test_rolling_float_extrema(self):
        frame = pl.LazyFrame({"x": [1., float("nan"), None, -3., float("inf"), -0., 0.]})
        for op in (pl.col("x").rolling_min, pl.col("x").rolling_max):
            self.equal(frame.select(op(3, min_samples=2)))

    def test_vertical_concat_and_shared_branches(self):
        first = pl.LazyFrame({"x": [1, None], "s": ["a", "b"]})
        second = pl.LazyFrame({"x": [2, 3], "s": ["c", None]})
        union = pl.concat([first, second, first])
        self.equal(union)
        self.equal(union.slice(1, 4))
        self.equal(union.filter(pl.col("x") > 1).select(pl.col("x").sum()))
        self.equal(pl.concat([first.head(0), second]))

    def test_null_aware_equality(self):
        frame = pl.DataFrame({"a": [None, None, 1., 1., float("nan"), -0.],
                              "b": [None, 1., None, 2., float("nan"), 0.]}).lazy()
        a, b = pl.col("a"), pl.col("b")
        self.equal(frame.select(equal=a.eq_missing(b), different=a.ne_missing(b)))
        self.equal(frame.filter(a.eq_missing(b)))

    def test_unary_functions_and_utf8_lengths(self):
        frame = pl.DataFrame({"x": [-1.5, -0.0, None, float("nan"), float("inf")],
                              "s": ["é猫", "", None, "a", "🙂"]}).lazy()
        x, s = pl.col("x"), pl.col("s")
        self.equal(frame.select(x.abs(), root=x.sqrt(), exponential=x.exp(), down=x.floor(),
                                up=x.ceil(), nan=x.is_nan(), valid=x.is_not_nan(),
                                chars=s.str.len_chars(), bytes=s.str.len_bytes()))
        self.equal(frame.select(x.mean().sqrt(), total=x.abs().sum()))

    def test_sum_that_is_null_when_a_group_has_no_values(self):
        # Polars documents `when(x.count() > 0).then(x.sum())` for a sum that
        # is null rather than zero on an empty group, and folds it into one
        # sum aggregate. The h2o harness uses it for SQL sum semantics.
        frame = pl.DataFrame({"g": ["a", "a", "b", "c"], "x": [1, None, None, 2_000_000_000],
                              "y": [1.5, None, None, 2.0], "f": [True, None, None, False]},
                             schema={"g": pl.Categorical, "x": pl.Int32, "y": pl.Float64,
                                     "f": pl.Boolean}).lazy()
        total = lambda name: pl.when(pl.col(name).count() > 0).then(pl.col(name).sum()).otherwise(None)
        actual = self.equal(frame.group_by("g").agg(
            total("x").alias("x"), (total("x") + total("x")).alias("x2"),
            total("y").alias("y"), total("f").alias("f")).sort("g"))
        self.assertEqual(actual["x"].to_list(), [1, None, 2_000_000_000])
        self.assertEqual(actual["y"].to_list(), [1.5, None, 2.0])
        self.assertEqual(actual["f"].to_list(), [1, None, 0])
        self.equal(frame.select(total("x").alias("x"), total("y").alias("y")))
        self.equal(frame.filter(pl.col("x").is_null()).select(total("x").alias("x")))

    def test_grouped_mean_counts_null_keys_and_output_types(self):
        query = pl.DataFrame({"g": ["b", None, "a", "b", None], "h": [1, 1, 2, 1, 1],
                              "x": [2, None, 7, 4, None]}).lazy().group_by("g", "h").agg(
            total=pl.sum("x"), average=pl.mean("x"), n=pl.len()
        ).sort("g", "h")
        self.equal(query)

    def test_q06_shape_dates_nulls_and_boundaries(self):
        query = (
            pl.DataFrame({"day": [date(1994, 1, 1), date(1995, 1, 1), None, date(1994, 6, 1)],
                          "discount": [0.05, 0.06, 0.07, 0.07], "price": [100.0, 999.0, 999.0, 200.0],
                          "qty": [1, 1, 1, 23]}).lazy()
            .filter(pl.col("day").is_between(date(1994, 1, 1), date(1995, 1, 1), closed="left"))
            .filter(pl.col("discount").is_between(0.05, 0.07), pl.col("qty") < 24)
            .with_columns((pl.col("price") * pl.col("discount")).alias("revenue"))
            .select(pl.sum("revenue"))
        )
        self.assertEqual(self.equal(query).item(), 19.0)

    def test_filter_reductions_broadcast_over_the_current_input(self):
        for values in ([1.0, 4.0, 4.0, None], [None, None], [],
                       [float("nan"), 2.0, None], [float("nan"), float("nan")]):
            with self.subTest(values=values):
                frame = pl.DataFrame({"x": values}, schema={"x": pl.Float64}).lazy()
                for predicate in (pl.col("x") == pl.col("x").max(),
                                  pl.col("x") >= pl.col("x").mean(),
                                  pl.col("x").count() == pl.len(),
                                  pl.col("x").max() == pl.col("x").max()):
                    with self.subTest(predicate=str(predicate)):
                        self.equal(frame.filter(predicate))
                self.equal(frame.filter(pl.len() == pl.len()))

    def test_grouped_extrema_skip_nan_like_polars(self):
        # Plain native min/max: a NaN first, in the middle, last, alone, beside
        # -inf and beside a null in each group.
        nan, inf = float("nan"), float("inf")
        frame = pl.DataFrame({"g": [1, 1, 1, 2, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7],
                              "x": [nan, 1., 3., 2., nan, 5., nan, nan, 4., 6., -inf, nan,
                                    None, nan, None]}).lazy()
        self.equal(frame.group_by("g").agg(lo=pl.col("x").min(), hi=pl.col("x").max()).sort("g"))
        self.equal(frame.select(lo=pl.col("x").min(), hi=pl.col("x").max()))

    def test_filter_reductions_share_input_and_preserve_step_boundaries(self):
        frame = pl.DataFrame({"x": [1, 3, 5, 7, None], "y": [9, 8, 7, 6, 5]}).lazy()
        # All predicates in one filter read the original input; a subsequent
        # filter reduces only the survivors of the preceding operation.
        self.equal(frame.filter(pl.col("x") > pl.col("x").mean(),
                                pl.col("y") < pl.col("y").max()))
        self.equal(frame.filter(pl.col("x") > 1)
                   .filter(pl.col("x") >= pl.col("x").mean())
                   .filter(pl.col("x") == pl.col("x").max()))
        self.equal(frame.filter(pl.col("x") > ((pl.col("x").mean() + pl.col("x").min()) / 2)))
        self.equal(frame.filter(pl.col("x") > pl.col("x").first()))

    def test_q15_shape_keeps_all_maximum_revenue_ties(self):
        supplier = pl.DataFrame({"key": [1, 2, 3, 4], "name": ["a", "b", "c", "d"]}).lazy()
        revenue = pl.DataFrame({"key": [1, 1, 2, 3], "v": [4.0, 6.0, 10.0, 2.0]}).lazy()
        revenue = revenue.group_by("key").agg(pl.col("v").sum().alias("total"))
        query = (supplier.join(revenue, on="key")
                 .filter(pl.col("total") == pl.col("total").max())
                 .with_columns(pl.col("total").round(2)).sort("key"))
        with patch.object(ibex_pyarrow, "execute_pipeline_stream", wraps=ibex_pyarrow.execute_pipeline_stream) as execute:
            self.assertEqual(self.equal(query)["key"].to_list(), [1, 2])
            execute.assert_called_once()

    def test_filter_reduction_temporaries_do_not_shadow_input_columns(self):
        frame = pl.DataFrame({"x": [1, 2, 6], "_ibex_filter_value_0_0": [9, 3, 12]}).lazy()
        self.equal(frame.filter((pl.col("x") > pl.col("x").mean()) &
                                (pl.col("_ibex_filter_value_0_0") >
                                 pl.col("_ibex_filter_value_0_0").mean())))

    def test_string_predicates_normalize_arrow_string_width(self):
        frame = pl.DataFrame({"s": ["ASIA", "EUROPE", None, ""]})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "strings.parquet"
            # A utf8 Parquet schema and large_utf8 resident boundary represent
            # the same logical string type.
            pq.write_table(pa.table({"s": pa.array(frame["s"].to_list(), type=pa.string())}), path)
            for source in (frame.lazy(), pl.scan_parquet(path)):
                self.equal(source.filter(pl.col("s") == "ASIA"))
                self.equal(source.select(matched=pl.col("s") != "EUROPE"))

    def test_literal_membership_and_boolean_reductions(self):
        frame = pl.DataFrame({"id": range(7), "s": ["MAIL", "SHIP", None, "", "AIR", "MAIL", None],
                              "x": [float("nan"), 0., None, -0., 1., 2., 3.]})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "membership.parquet"
            frame.write_parquet(path)
            for source in (frame.lazy(), pl.scan_parquet(path)):
                for column, choices in (("s", ["MAIL", "SHIP"]), ("s", [None, "MAIL"]),
                                        ("s", []), ("x", [float("nan"), 0.]), ("x", [None])):
                    for nulls_equal in (False, True):
                        member = pl.col(column).is_in(choices, nulls_equal=nulls_equal)
                        self.equal(source.select(member.alias("member")))
                        self.equal(source.filter(member).select("id"))
                        self.equal(source.group_by("s").agg(member.sum().alias("yes"),
                                                              (~member).sum().alias("no")).sort("s"))
                self.equal(source.head(0).select(pl.col("s").is_in(["MAIL"]).sum()))

    def test_membership_filter_passes_its_list_whole(self):
        query = pl.DataFrame({"s": ["MAIL", "SHIP", None]}).lazy().filter(
            pl.col("s").is_in(["MAIL", "SHIP"]))
        source = self.engine.explain(query)
        self.assertNotIn("case {", source)
        self.assertEqual(source.count("is_in("), 1)
        self.assertEqual(source.count("^_ibex_scalar_"), 1)
        self.equal(query)
        # One value is an equality, which a scan can use.
        query = query.lazy().filter(pl.col("s").is_in(["SHIP"]))
        self.assertEqual(self.engine.explain(query).count("=="), 1)
        self.equal(query)

    def test_decimal_rounding_preserves_ties_special_values_and_zero_signs(self):
        import math
        import random
        rng = random.Random(17)
        values = [None, float("nan"), float("inf"), -float("inf"), 0., -0.,
                  0.5, -0.5, 1.5, -1.5, 2.5, -2.5, 1.25, -1.25,
                  1e308, -1e308, 5e-324, -5e-324, 2.**52, -(2.**52)]
        values += [math.nextafter(x, direction) for x in (0.5, -0.5, 1.25, -1.25)
                   for direction in (-math.inf, math.inf)]
        values += [rng.uniform(-10000, 10000) for _ in range(50)]
        for dtype in (pl.Float32, pl.Float64):
            finite = [v for v in values if v is None or not math.isfinite(v) or abs(v) < 1e38]
            frame = pl.DataFrame({"x": pl.Series(values if dtype == pl.Float64 else finite, dtype=dtype)})
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "round.parquet"
                frame.write_parquet(path, row_group_size=8)
                for source in (frame.lazy(), pl.scan_parquet(path)):
                    for decimals in (0, 1, 2, 15):
                        for mode in ("half_to_even", "half_away_from_zero"):
                            with self.subTest(dtype=dtype, decimals=decimals, mode=mode):
                                query = source.select(pl.col("x").round(decimals, mode=mode))
                                actual = self.equal(query)
                                expected = query.collect(engine="streaming")
                                for a, b in zip(actual["x"], expected["x"]):
                                    if a == 0 and b == 0:
                                        self.assertEqual(math.copysign(1., a), math.copysign(1., b))
                    self.equal(source.head(0).select(pl.col("x").round(2)))
                    self.equal(source.with_columns(pl.col("x").is_null().alias("g")).group_by("g").agg(
                        pl.col("x").sum().round(2)).sort("g"))
        self.equal(pl.DataFrame({"x": [1, None, -2]}).lazy().select(pl.col("x").round(2)))
        with patch.object(ibex_pyarrow, "bind_table") as bind, patch.object(ibex_pyarrow, "execute_pipeline") as execute:
            with self.assertRaisesRegex(NotImplementedError, "decimal places"):
                self.engine.prepare(pl.DataFrame({"x": [1.]}).lazy().select(pl.col("x").round(16)))
            source = pl.DataFrame({"x": [1., 2.], "g": [1, 1]}).lazy()
            for query in (source.select(pl.col("x"), pl.col("x").sum().round(2).alias("rounded")),
                          source.group_by("g").agg(pl.col("x"), pl.col("x").sum().round(2).alias("rounded"))):
                with self.assertRaises(NotImplementedError):
                    self.engine.prepare(query)
            bind.assert_not_called()
            execute.assert_not_called()

    def test_fused_join_predicate_revisits_without_mutating_flags(self):
        left = pl.DataFrame({"k": [1, 1, 2, None], "x": [1., 3., None, float("nan")]})
        right = pl.DataFrame({"k": [1, 2, None], "y": [2., 4., 6.]})
        predicates = [pl.col("x") < pl.col("y"),
                      ((pl.col("x") == 1) & (pl.col("y") == 2)) |
                      ((pl.col("x") == 3) & (pl.col("y") == 4))]
        with tempfile.TemporaryDirectory() as directory:
            lp, rp = Path(directory) / "left.parquet", Path(directory) / "right.parquet"
            left.write_parquet(lp)
            right.write_parquet(rp)
            for l, r in ((left.lazy(), right.lazy()), (pl.scan_parquet(lp), pl.scan_parquet(rp))):
                for predicate in predicates:
                    query = l.join(r, on="k", nulls_equal=True).filter(predicate).sort("k", "x")
                    flags = pl.QueryOptFlags()
                    before = str(flags)
                    with self.assertRaisesRegex(NotImplementedError, "join with a fused predicate"):
                        Adapter(query, flags).compile()
                    self.equal(query, options=flags)
                    self.equal(query, options=flags)  # cached translation
                    self.assertEqual(str(flags), before)
                    self.assertTrue(flags.predicate_pushdown)
        with patch.object(ibex_pyarrow, "bind_table") as bind, patch.object(ibex_pyarrow, "execute_pipeline") as execute:
            with self.assertRaises(NotImplementedError):
                self.engine.prepare(left.lazy().join(right.lazy(), on="k", validate="1:1")
                                    .filter(pl.col("x") < pl.col("y")))
            bind.assert_not_called()
            execute.assert_not_called()

    def test_fused_arithmetic_keeps_operand_order_nulls_and_separate_rounding(self):
        for dtype in (pl.Int8, pl.Int64, pl.Float32, pl.Float64):
            values = {"a": [2, 127, None, 0, -3], "b": [3, 3, 2, 0, 4], "c": [5, 2, 5, None, -1]}
            frame = pl.DataFrame({k: pl.Series(v, dtype=dtype) for k, v in values.items()})
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "fused.parquet"
                frame.write_parquet(path)
                for source in (frame.lazy(), pl.scan_parquet(path)):
                    for expression in (pl.col("a") * pl.col("b") + pl.col("c"),
                                       pl.col("a") * pl.col("b") - pl.col("c"),
                                       pl.col("a") - pl.col("b") * pl.col("c")):
                        self.equal(source.select(expression.alias("v")))
                        self.equal(source.head(0).select(expression.alias("v")))
        frame = pl.DataFrame({"a": [1 + 2**-27, float("inf"), float("nan")],
                              "b": [1 - 2**-27, 0., 1.], "c": [-1., 1., 2.]}).lazy()
        result = self.equal(frame.select((pl.col("a") * pl.col("b") + pl.col("c")).alias("v")))
        self.assertEqual(result["v"][0], 0.)  # a hardware FMA would produce -2**-54

    def test_single_unique_projection_uses_distinct_without_list_values(self):
        for values, dtype in (([2, None, 2, 1, None], pl.Int64),
                              (["b", None, "b", "a", None], pl.String),
                              ([float("nan"), 0., -0., None, float("nan")], pl.Float64)):
            frame = pl.DataFrame({"x": pl.Series(values, dtype=dtype)})
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "unique.parquet"
                frame.write_parquet(path)
                for source in (frame.lazy(), pl.scan_parquet(path)):
                    for stable in (False, True):
                        query = source.select(pl.col("x").unique(maintain_order=stable).alias("v"))
                        self.equal(query if stable else query.sort("v"))
                        self.equal(source.head(0).select(pl.col("x").unique().alias("v")))
        source = pl.DataFrame({"x": [1, 2, 2], "y": [1, 2, 3]}).lazy()
        with patch.object(ibex_pyarrow, "bind_table") as bind, patch.object(ibex_pyarrow, "execute_pipeline") as execute:
            for query in (source.select(pl.col("x").unique(), pl.col("y")),
                          source.group_by("y").agg(pl.col("x").unique())):
                with self.assertRaises(NotImplementedError):
                    self.engine.prepare(query)
            bind.assert_not_called()
            execute.assert_not_called()

    def test_conditional_expressions_preserve_types_and_null_predicates(self):
        frame = pl.DataFrame({"x": [1., None, -2., float("nan")], "p": [True, False, None, True],
                              "s": ["a", "b", None, "d"]}).lazy()
        for query in (
            frame.select(pl.when("p").then(pl.col("x")).otherwise(0).alias("v")),
            frame.select(pl.when("p").then(None).otherwise(pl.col("x")).alias("v")),
            frame.select(pl.when("p").then(pl.col("s")).otherwise(pl.lit("other")).alias("v")),
            frame.select(pl.when("p").then(pl.col("x")).otherwise(0).sum().alias("v")),
            frame.select(pl.when("p").then(True).otherwise(None).alias("v")),
        ):
            self.equal(query)

    def test_literal_string_matching_escapes_like_metacharacters(self):
        frame = pl.DataFrame({"s": ["abc", "a_c", "100%", "a\\b", "αβ", "a\nb", "a.*b", None, ""]})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "patterns.parquet"
            frame.write_parquet(path)
            for source in (frame.lazy(), pl.scan_parquet(path)):
                for pattern in ("a", "_", "%", "\\", "α", "", "a\nb", "a.*b"):
                    for predicate in (pl.col("s").str.contains(pattern, literal=True),
                                      pl.col("s").str.starts_with(pattern),
                                      pl.col("s").str.ends_with(pattern)):
                        self.equal(source.select(predicate.alias("v")))
                        self.equal(source.filter(predicate))
                self.equal(source.select(pl.col("s").str.contains("abc")))
        for pattern in ("a.b", "a*", "^a", "a$", "a.*b+", "(?s)a.*b", "[a-c]+"):
            self.equal(frame.lazy().select(pl.col("s").str.contains(pattern)))
        for pattern in ("[", r"\D", r"\b", "[a-z&&b-d]"):
            with self.assertRaisesRegex(NotImplementedError, "regular-expression"):
                self.engine.prepare(frame.lazy().filter(pl.col("s").str.contains(pattern)))

    def test_case_insensitive_regex(self):
        frame = pl.LazyFrame({"s": ["foo", "FoO", "x\nFOO", "K", "ſ", "ſK", "ſk", "", None]})
        text = pl.col("s").str
        for pattern in ("(?i).*FOO", "(?i)^[ks]$", "(?i:s)K", "(?is)^x.*foo$", "(?si:^x.*foo$)"):
            with self.subTest(pattern=pattern):
                self.equal(frame.select(text.contains(pattern)))
                self.equal(frame.select(text.replace_all(pattern, "<$0>")))
        with self.assertRaisesRegex(NotImplementedError, "must be ASCII"):
            self.engine.prepare(frame.filter(text.contains("(?i)\u1c89")))

    def test_opt_in_re2_casefold(self):
        engine = IbexEngine(allow_re2_casefold=True)
        frame = pl.LazyFrame({"s": ["Σ", "ς", "σ", "\u1c89", "\u1c8a", None]})
        text = pl.col("s").str
        # The pinned RE2 recognizes Greek final sigma, but predates the
        # Unicode case pair U+1C89/U+1C8A.
        query = frame.select(text.contains("(?i)Σ").alias("greek"),
                             text.replace_all("(?i)\u1c89", "!").alias("cyrillic"))
        self.assertEqual(query.collect(engine=engine).rows(), [
            (True, "Σ"), (True, "ς"), (True, "σ"), (False, "!"), (False, "\u1c8a"), (None, None)])
        with self.assertRaisesRegex(NotImplementedError, "allow_re2_casefold=True"):
            self.engine.prepare(query)
        with self.assertRaisesRegex(NotImplementedError, "regular-expression"):
            engine.prepare(frame.filter(text.contains(r"(?i)Σ\b")))

    def test_ordered_literal_patterns(self):
        frame = pl.DataFrame({"s": ["special requests", "requests special", "specialrequests",
                                    "special x special requests", "Customer x Complaints",
                                    "Complaints Customer", "ababc", "abc", "abxxab",
                                    "_%xx100%", "xyxx100z", "αxβ", "", None]})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ordered.parquet"
            frame.write_parquet(path)
            for source in (frame.lazy(), pl.scan_parquet(path)):
                for pattern in ("special.*requests", ".*Customer.*Complaints.*", "ab.*bc",
                                "ab.*ab", "_%.*100%", "α.*β", ".*", "ab.*.*bc"):
                    with self.subTest(source=str(type(source)), pattern=pattern):
                        predicate = pl.col("s").str.contains(pattern)
                        self.equal(source.select(predicate.alias("match")))
                        self.equal(source.filter(~predicate))

    def test_ordered_literal_patterns_respect_line_feeds(self):
        frame = pl.DataFrame({"s": ["foo\nbar", "foo\rbar", "x\nfoo bar", "foo\nfoo bar", "foo bar\nx",
                                    "foo\nbar baz", "", None]})
        expected = [False, True, True, True, True, False, False, None]
        buffer = io.BytesIO()
        frame.write_parquet(buffer)
        buffer.seek(0)
        for source in (frame.lazy(), pl.scan_parquet(buffer, parallel="prefiltered")):
            predicate = pl.col("s").str.contains(".*foo.*bar")
            self.assertEqual(self.equal(source.select(predicate))["s"].to_list(), expected)
            self.equal(source.filter(predicate))
            self.equal(source.filter(~predicate))
            self.equal(source.select(pl.col("s").first().str.contains("foo.*bar")))
            self.equal(source.select(pl.col("s").str.contains("foo\nbar.*baz|bar.*foo")))
            self.equal(source.select(pl.col("s").str.contains("foo\0.*bar")))

    def test_regex_replace_captures(self):
        frame = pl.LazyFrame({"s": ["abc12", "", "é😀", None, "ba", "aa"]})
        for pattern, replacement in [(r"([a-z]+)([0-9]+)", "$2-$1"), (r"(?P<word>[a-z]+)", "${word}$$"),
                                     ("a*", "<$0>"), ("", "_"), ("(x)?a", "$1!"), ("ab", "$unknown")]:
            for method in ("replace", "replace_all"):
                self.equal(frame.select(getattr(pl.col("s").str, method)(pattern, replacement)))

    def test_regex_extract_and_pattern_columns(self):
        frame = pl.LazyFrame({"s": ["ab١٢", "a", "", "é", "a_b", None, "𞗱"],
                              "p": [r"(\d+)", "(a)?", "()", r"(\w)", None, ".", r"(\d)"],
                              "r": ["<$1>", "$0", "_", "?", "!", "", "$0"]})
        for group in (0, 1, 2):
            self.equal(frame.select(pl.col("s").str.extract(pl.col("p"), group)))
            self.equal(frame.select(pl.col("s").str.extract(r"(\w+)?(\d*)", group)))
        for literal in (True, False):
            self.equal(frame.select(pl.col("s").str.contains(pl.col("p"), literal=literal)))
        nonnull_patterns = frame.filter(pl.col("p").is_not_null())
        self.equal(nonnull_patterns.select(pl.col("s").str.replace_all(pl.col("p"), pl.col("r"))))

    def test_string_integer_bases_and_invalid_patterns(self):
        frame = pl.LazyFrame({"s": ["+7f", "128", " 2", "-0", "1", None, "+-1"], "b": [16, 10, 8, 2, None, 1, 16]})
        for dtype in (pl.Int8, pl.Int64, pl.UInt32):
            self.equal(frame.select(pl.col("s").str.to_integer(base="b", dtype=dtype, strict=False)))
        with self.assertRaisesRegex(pl.exceptions.ComputeError, "strict integer parsing failed"):
            frame.select(pl.col("s").str.to_integer(base="b", dtype=pl.Int8)).collect(engine=self.engine)
        patterns = pl.LazyFrame({"s": ["aaa", "A", None], "p": ["[", "A", None]})
        self.equal(patterns.select(pl.col("s").str.contains(pl.col("p"), strict=False)))
        self.equal(patterns.select(pl.col("s").str.replace("[", "x", n=0)))
        self.equal(patterns.select(pl.lit("ABC").str.extract(pl.col("p").str.escape_regex(), 0)))

    def test_scalar_and_null_projection_shapes(self):
        for size in (0, 3):
            frame = pl.LazyFrame({"s": ["s"] * size, "n": [None] * size},
                                 schema={"s": pl.String, "n": pl.Null})
            for query in (
                frame.select(pl.lit(None)),
                frame.select(pl.lit(None, dtype=pl.String).str.contains("x"), pl.lit(7).alias("v")),
                frame.select(pl.lit(1).alias("s"), pl.col("s").alias("original"), pl.lit(None).alias("n")),
                frame.select(pl.len().alias("_ibex_height"), pl.lit(None).alias("n")),
                frame.select(pl.col("n")),
                frame.select(pl.col("n").cast(pl.String).str.extract("x", 0)),
                frame.select(pl.col("n").cast(pl.Datetime("us"))),
                frame.select(pl.col("n").first().is_null().alias("first")),
            ):
                with self.subTest(size=size, schema=query.collect_schema()):
                    self.equal(query, options=pl.QueryOptFlags.none())
                    self.equal(query)

    def test_string_padding(self):
        frame = pl.LazyFrame({"s": ["+42", "-7", "東京", "é", None, ""]})
        text = pl.col("s").str
        self.equal(frame.select(text.zfill(5).alias("z"), text.pad_start(3, "日").alias("left"),
                                text.pad_end(5, "😀").alias("right"), text.pad_end(0).alias("zero")))

    def test_string_from_code_point(self):
        frame = pl.LazyFrame({"n": [0, 127, 128, 0x7ff, 0x800, 0xffff, 0x10000, 0x10ffff, None]})
        self.equal(frame.select(pl.col("n").str.from_code_point()))
        for n in (-1, 0xd800, 0x110000):
            with self.assertRaisesRegex(pl.exceptions.ComputeError, "invalid Unicode code point"):
                pl.LazyFrame({"n": [n]}).select(pl.col("n").str.from_code_point()).collect(engine=self.engine)

    def test_conditional_with_two_null_arms(self):
        frame = pl.LazyFrame({"k": [1, 0, None]})
        value = pl.when(pl.col("k") > 0).then(None).otherwise(None)
        for source in (frame, frame.clear()):
            self.equal(source.select(value.alias("n")))
            self.equal(source.select(value.cast(pl.Boolean).alias("b")))
            self.equal(source.filter(value.cast(pl.Boolean)))

    def test_sum_of_a_null_column_is_null(self):
        frame = pl.LazyFrame({"g": [1, 1, 2], "a": [None] * 3}, schema={"g": pl.Int64, "a": pl.Null})
        for source in (frame, frame.clear()):
            self.equal(source.select(pl.col("a").sum()))
            self.equal(source.group_by("g", maintain_order=True).agg(pl.col("a").sum()))

    def test_string_from_code_point_rejects_non_integers(self):
        frame = pl.LazyFrame({"f": [65.5], "b": [True], "s": ["65"]})
        for name in ("f", "b", "s"):
            for source in (frame, frame.clear()):
                query = source.select(pl.col(name).str.from_code_point())
                for kwargs in ({}, {"engine": self.engine}):
                    with self.subTest(name=name, kwargs=kwargs), self.assertRaisesRegex(
                            pl.exceptions.InvalidOperationError, "expected an integer code point"):
                        query.collect(**kwargs)

    def test_strip_chars(self):
        frame = pl.LazyFrame({"s": ["abbaXbaa", "　é😀é", "\x85x\u2009", " a ", None, "", "\u200bx\u200b"],
                              "chars": ["ab", "　é", None, "", "a", "", None]})
        for method in ("strip_chars", "strip_chars_start", "strip_chars_end"):
            strip = getattr(pl.col("s").str, method)
            for args in ((), ("",), ("ab",), (pl.col("chars"),)):
                self.equal(frame.select(strip(*args)))

    def test_literal_replacements(self):
        frame = pl.DataFrame({"s": ["abcab", "é😀", "", None, ".", "a\0b", "aaaa"],
                              "p": ["ab", "", "", "x", ".", "\0", "aa"],
                              "r": ["$1", "β", "_", "y", "?", "X", "a"]})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "replace.parquet"
            frame.write_parquet(path)
            for source in (frame.lazy(), pl.scan_parquet(path)):
                text = pl.col("s").str
                for count in (0, 1, 2, -1):
                    self.equal(source.select(
                        text.replace(pl.col("p"), pl.col("r"), n=count, literal=True).alias("both"),
                        text.replace("", "é", n=count, literal=True).alias("empty"),
                        pl.lit("abab").str.replace(pl.col("p"), "$1", n=count, literal=True).alias("broadcast")))
                self.equal(source.with_columns(text.replace_all("a", pl.col("r"), literal=True)))
                self.equal(source.filter(text.replace_all(".", "", literal=True) == ""))
                self.equal(source.select(pl.col("s").first().str.replace("ab", "β", literal=True)))
                self.equal(source.head(0).select(text.replace_all("", "!", literal=True)))

    def test_literal_replacement_nulls_and_limits(self):
        frame = pl.LazyFrame({"s": ["aa", None, "ba"], "p": ["a", "b", "a"], "r": [None, "x", "z"]})
        text = pl.col("s").str
        self.equal(frame.select(text.replace(pl.col("p"), pl.col("r"), literal=True)))
        self.equal(frame.select(text.replace("a", pl.lit(None, dtype=pl.String), literal=True)))
        # Polars' in-memory kernel distinguishes one replacement from a column.
        query = frame.select(text.replace_all("a", pl.col("r"), literal=True))
        assert_frame_equal(query.collect(engine=self.engine), query.collect(engine="in-memory"))
        self.assertEqual(query.collect(engine=self.engine)["s"].to_list(), ["aa", None, "bz"])
        for query, message in (
            (frame.select(text.replace_all(pl.col("p"), pl.col("r"), literal=True)), "value cannot be 'null'"),
            (frame.select(text.replace(pl.col("r"), "x", n=0, literal=True)), "pattern cannot be 'null'"),
            (frame.select(text.replace("a", pl.col("r"), n=2, literal=True)), "n > 1"),
        ):
            for engine in ("in-memory", self.engine):
                with self.assertRaisesRegex(pl.exceptions.ComputeError, message):
                    query.collect(engine=engine)

    def test_string_slice_and_literal_alternatives(self):
        frame = pl.DataFrame({"s": ["13-123", "31-456", "99-789", "αβγ", "😀éabc", "", None,
                                    "foo|bar", "_%", "special requests"]}).lazy()
        for offset in (0, 1, -1, -8, 100):
            for length in (0, 1, 2, 20):
                with self.subTest(offset=offset, length=length):
                    self.equal(frame.select(pl.col("s").str.slice(offset, length)))
        for pattern in ("13|31|23|29|30|18|17", "foo|bar", "α|😀", "_|%", "foo|", "",
                        "special.*requests|13"):
            self.equal(frame.select(pl.col("s").str.contains(pattern)))
        self.equal(frame.select(pl.col("s").str.contains("foo|bar", literal=True)))
        with self.assertRaisesRegex(NotImplementedError, "256"):
            self.engine.prepare(frame.filter(pl.col("s").str.contains("|".join(["a"] * 257))))

    def test_inequality_join_against_scalar_aggregate(self):
        frame = pl.DataFrame({"x": [1.0, 2.0, None, float("nan"), 4.0], "id": [1, 2, 3, 4, 5]}).lazy()
        for threshold in (pl.DataFrame({"x": [2.0]}).lazy(),
                          pl.DataFrame({"x": [2.0, 4.0]}).lazy().select(pl.col("x").mean()),
                          pl.DataFrame({"x": []}, schema={"x": pl.Float64}).lazy().select(pl.col("x").mean())):
            for operator in (lambda a,b: a > b, lambda a,b: a >= b,
                             lambda a,b: a < b, lambda a,b: a <= b):
                query = frame.join(threshold, how="cross", suffix="_bound").filter(
                    operator(pl.col("x"), pl.col("x_bound"))).sort("id")
                self.equal(query)
        general = frame.join(pl.DataFrame({"y": [1.0, 2.0]}).lazy(), how="cross").filter(pl.col("x") > pl.col("y"))
        with patch.object(ibex_pyarrow, "bind_table", wraps=ibex_pyarrow.bind_table) as bind:
            with self.assertRaisesRegex(NotImplementedError, "at most one row"):
                self.engine.prepare(general)
            bind.assert_not_called()
        bounds = pl.DataFrame({"lo": [1.5], "hi": [4.0]}).lazy()
        self.equal(frame.join(bounds, how="cross").filter(
            (pl.col("x") > pl.col("lo")) & (pl.col("x") < pl.col("hi"))).sort("id"))
        self.equal(bounds.join(frame, how="cross").filter(pl.col("hi") > pl.col("x")).sort("id"))
        self.equal(frame.join(pl.DataFrame({"bound": []}, schema={"bound": pl.Float64}).lazy(), how="cross")
                   .filter(pl.col("x") > pl.col("bound")).sort("id"))

    def test_filtered_distinct_counts_selected_nulls_only(self):
        for values in ([None, 7, None, 8, 9, 9], [None, "a", None, "b", "c", "c"],
                       [None, True, None, False, True, True]):
            frame = pl.DataFrame({"g": [1, 1, 2, 2, 3, None], "x": values,
                                  "ok": [True, True, False, None, False, True]}).lazy()
            reduction = pl.col("x").filter(pl.col("ok")).n_unique().alias("n")
            self.equal(frame.group_by("g").agg(reduction).sort("g"))
            self.equal(frame.select(reduction))
            self.equal(frame.head(0).select(reduction))
            self.equal(frame.group_by("g").agg(reduction).filter(pl.col("n") > 0).sort("g"))
        frame = pl.DataFrame({"x": [None, 1, 1], "ok": [False, True, True]}).lazy()
        self.assertEqual(self.equal(frame.select(pl.col("x").filter(pl.col("ok")).n_unique())).item(), 1)
        self.assertEqual(self.equal(frame.select(pl.col("x").filter(pl.lit(False)).n_unique())).item(), 0)

    def test_q11_validation_preserves_order_except_equal_value_ties(self):
        from bench_pdsh_engine import assert_query_result
        reference = pl.DataFrame({"ps_partkey": [1, 2, 3], "value": [5.0, 5.0, 1.0]})
        assert_query_result(11, reference[[1, 0, 2]], reference)
        with self.assertRaises(AssertionError):
            assert_query_result(11, reference.reverse(), reference)
        with self.assertRaises(AssertionError):
            assert_query_result(11, reference.with_columns(pl.lit(9, dtype=pl.Int64).alias("ps_partkey")), reference)
        with self.assertRaises(AssertionError):
            assert_query_result(11, reference.head(2), reference)

    def test_zero_width_reduction_filters_preserve_result_height(self):
        frame = pl.DataFrame({"x": [1, 2, 3]}).lazy().drop("x")
        for threshold in (0, 2, 3, 5):
            with self.subTest(threshold=threshold):
                result = self.equal(frame.filter(pl.len() > threshold))
                self.assertEqual(result.width, 0)
                self.assertEqual(result.height, 3 if threshold < 3 else 0)

    def test_cache_markers_retain_subplans_and_date_years(self):
        frame = pl.DataFrame({"key": [1, 2, 3], "day": [date(1969, 12, 31), None, date(2000, 2, 29)]}).lazy()
        cached = frame.select("key", year=pl.col("day").dt.year()).cache()
        self.equal(cached.join(cached, on="key").sort("key"))
        self.equal(cached.filter(pl.col("key") > 1))
        self.equal(frame.head(0).select(pl.col("day").dt.year()))

    def test_shared_cache_lowers_once_and_branches_keep_independent_updates(self):
        frame = pl.LazyFrame({"key": [1, 2, 3], "phone": ["13-abc", None, "日本語"]})
        cached = frame.with_columns(prefix=pl.col("phone").str.slice(0, 2)).cache()
        left = cached.with_columns(pl.col("key") + 10)
        right = cached.with_columns(pl.col("key") + 20)
        query = left.join(right, on="prefix", nulls_equal=True).sort("key")
        self.equal(query)
        source = self.engine.explain(query)
        self.assertEqual(source.count("substring("), 1)
        self.assertEqual(source.count("let _ibex_cache_"), 1)
        self.equal(query)  # bindings hold plans, not results from a prior collection

    def test_prefix_tests_on_a_leading_slice_filter_before_slicing(self):
        phones = ["13-abc", None, "", "1", "13", "x13", "31", "日本語", "日", "1_z", "12z", "%1"]
        frame = pl.LazyFrame({"key": list(range(len(phones))), "phone": phones})
        sliced = frame.with_columns(prefix=pl.col("phone").str.slice(0, 2))
        for predicate in (pl.col("prefix").str.contains("13|31|日本|1_"),
                          pl.col("prefix").str.starts_with("日本"),
                          pl.col("prefix").str.ends_with("31") | (pl.col("key") > 10),
                          ~pl.col("prefix").str.contains("13")):
            with self.subTest(predicate=str(predicate)):
                query = sliced.filter(predicate).select("key", "prefix")
                self.equal(query)
                source = self.engine.explain(query)
                self.assertNotIn("like(`prefix`", source)
                self.assertLess(source.index("like(`phone`"), source.index("substring("))
        # An alternative of another length, any other use of the slice, or a
        # nonzero start keeps the filter above the slice.
        for query in (sliced.filter(pl.col("prefix").str.contains("13|134")),
                      sliced.filter(pl.col("prefix").str.contains("13|x")),
                      sliced.filter(pl.col("prefix").str.contains("13") | (pl.col("prefix") == "31")),
                      frame.with_columns(prefix=pl.col("phone").str.slice(1, 2))
                      .filter(pl.col("prefix").str.contains("3-"))):
            with self.subTest(query=str(query)):
                self.equal(query.select("key", "prefix"))
                self.assertIn("like(`prefix`", self.engine.explain(query))

    def test_identity_select_fields_are_bare_columns(self):
        # `a = a` lowers to a copy update that reads `a` even when a later
        # select drops it, so the scan keeps decoding the column. A bare name
        # is a projection, which column demand sees through.
        frame = pl.LazyFrame({"a": [1, 2], "b": ["x", "y"], "c": [3.0, 4.0]})
        query = frame.select("a", "b").select(pl.col("a"), pl.col("b").alias("d"))
        self.equal(query)
        source = self.engine.explain(query)
        # Polars merges the two selects; the identity field stays bare.
        self.assertIn("[select { `a`, `d` = `b` }]", source)
        self.assertNotIn("`a` = `a`", source)

    def test_joins_without_shared_names_are_emitted_directly(self):
        # Native join passes (semi pushdown, filter pushdown, reordering) look
        # for a Join directly under its parent; the renaming selects hid them.
        import re
        renamed = re.compile(r"_ibex_join_\d+_[lr]_")
        left = pl.LazyFrame({"lk": [1, 2, 2, 3, None], "lv": [10, 20, 21, 30, 40]})
        right = pl.LazyFrame({"rk": [2, 3, 3, 4, None], "rv": ["b", "c", "c2", "d", "n"]})
        same = pl.LazyFrame({"lk": [2, 3, 5], "sv": [7, 8, 9]})
        for query in (left.join(right, left_on="lk", right_on="rk"),
                      left.join(right, left_on="lk", right_on="rk", how="left"),
                      left.join(right, left_on="lk", right_on="rk", how="semi"),
                      left.join(right, left_on="lk", right_on="rk", how="anti"),
                      left.join(same, on="lk"),
                      left.join(same, on="lk", how="left")):
            with self.subTest(query=str(query)):
                self.equal(query.sort(pl.all(), nulls_last=True))
                self.assertIsNone(renamed.search(self.engine.explain(query)))
        # A shared non-key name, an ordered join and a full join keep renaming.
        clash = pl.LazyFrame({"rk": [2, 3], "lv": [1, 2]})
        for query in (left.join(clash, left_on="lk", right_on="rk"),
                      left.join(right, left_on="lk", right_on="rk", maintain_order="left"),
                      left.join(right, left_on="lk", right_on="rk", how="full")):
            with self.subTest(query=str(query)):
                self.equal(query.sort(pl.all(), nulls_last=True))
                self.assertIsNotNone(renamed.search(self.engine.explain(query)))

    def test_nested_caches_and_distinct_cache_identities(self):
        frame = pl.LazyFrame({"key": [1, 2, 3], "phone": ["13-abc", "31-def", None]})
        inner = frame.with_columns(prefix=pl.col("phone").str.slice(0, 2)).cache()
        outer = inner.filter(pl.col("key") > 1).cache()
        query = outer.join(outer, on="key").join(inner.select("key"), on="key").sort("key")
        self.equal(query)
        source = self.engine.explain(query)
        self.assertEqual(source.count("substring("), 1)
        self.assertEqual(source.count("let _ibex_cache_"), 2)
        # Independent explicit caches must not alias, even with the same schema.
        other = frame.filter(pl.col("key") < 3).cache()
        self.equal(outer.join(other, on="key").sort("key"))
        self.equal(outer.head(0).join(inner, on="key"))

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_projection_only_parquet_cache_binds_the_lazy_read(self):
        # Q18's shape: a cached scan with only column selects feeds an
        # aggregate and a join. Binding the selects would materialize the file;
        # the bare read stays lazy, and each consumer selects its own columns.
        import re
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.parquet"
            pq.write_table(pa.table({"key": [1, 1, 2, 3], "value": [3, 4, 5, 6], "other": [0, 0, 0, 0]}), path)
            cached = pl.scan_parquet(path).select("key", "value").cache()
            totals = cached.group_by("key").agg(pl.col("value").sum().alias("total")).filter(pl.col("total") > 4)
            query = cached.join(totals, on="key").sort("key", "value")
            self.equal(query)
            source = self.engine.explain(query)
            self.assertEqual(len(re.findall(r"let _ibex_cache_\d+ = parquet::read\(\^_ibex_scalar_\d+\);", source)), 1)
            self.assertEqual(source.count("= parquet::read("), 1)
            # A cache over a computation still shares the computed table.
            computed = pl.scan_parquet(path).with_columns(twice=pl.col("value") * 2).cache()
            query = computed.join(computed.select("key", "twice"), on="key").sort("key", "value", "twice_right")
            self.equal(query)
            self.assertIn("let _ibex_cache_0 = parquet::read(^_ibex_scalar_0)[", self.engine.explain(query))

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_shared_parquet_cache_is_scoped_to_one_collection(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.parquet"
            pq.write_table(pa.table({"key": [1, 2], "value": [3, 4]}), path)
            cached = pl.scan_parquet(path).cache()
            query = cached.join(cached.select("key"), on="key").sort("key")
            self.equal(query)
            source = self.engine.explain(query)
            self.assertEqual(source.count("= parquet::read("), 1)
            pq.write_table(pa.table({"key": [1, 2], "value": [30, 40]}), path)
            result = self.equal(query)
            self.assertEqual(result["value"].to_list(), [30, 40])

    def test_float_group_keys_canonicalize_nans_and_keep_original_representatives(self):
        import struct
        nan_a = struct.unpack("d", struct.pack("Q", 0x7ff8000000000001))[0]
        nan_b = struct.unpack("d", struct.pack("Q", 0x7ff8000000000002))[0]
        for dtype in (pl.Float32, pl.Float64):
            frame = pl.DataFrame({"x": pl.Series([nan_a, nan_b, None, None, -0., 0., 1., 1.], dtype=dtype),
                                  "y": [0., 0., 1., 1., None, None, float("inf"), float("inf")],
                                  "v": [1, 2, 3, 4, 5, 6, 7, 8],
                                  "_ibex_group_0_nan_0": range(8)})
            for source in (frame.lazy(), frame.head(0).lazy()):
                for keys in (["x"], ["x", "y"]):
                    query = source.group_by(keys, maintain_order=True).agg(pl.sum("v"), pl.len())
                    self.equal(query)

    def test_float_key_representatives_stream_and_preserve_original_bits(self):
        import struct
        nan_a = struct.unpack("d", struct.pack("Q", 0x7ff8000000000001))[0]
        nan_b = struct.unpack("d", struct.pack("Q", 0x7ff8000000000002))[0]
        for dtype in (pl.Float32, pl.Float64):
            for zero in (-0.0, 0.0):
                with self.subTest(dtype=dtype, zero=zero):
                    frame = pl.LazyFrame({"x": pl.Series(
                        [None, None, nan_a, nan_b, zero, -zero, 1.0, 1.0], dtype=dtype),
                        "v": list(range(8))})
                    query = frame.group_by("x", maintain_order=True).agg(
                        pl.len().alias("n"), pl.sum("v"))
                    result = self.equal(query)
                    source = self.engine.explain(query)
                    # Grouped on the column itself: native grouping puts every
                    # NaN in one group and -0.0 with 0.0, so no NaN flag or
                    # normalized key is generated.
                    self.assertIn("by { `x` }", source)
                    self.assertNotIn("is_nan", source)
                    self.assertIsNone(result["x"][0])
                    if dtype == pl.Float64:
                        self.assertEqual(struct.pack("d", result["x"][1]), struct.pack("d", nan_a))
                    self.assertEqual(struct.pack("d", result["x"][2]), struct.pack("d", zero))
                    self.assertEqual(result["n"].to_list(), [2, 2, 2, 2])
                    self.assertEqual(result["v"].to_list(), [1, 5, 9, 13])

    def test_extrema_and_distinct_counts_handle_nan_null_and_empty_groups(self):
        for values in ([], [None, None], [float("nan"), None],
                       [float("nan"), -1., float("inf"), -float("inf"), None, float("nan")]):
            frame = pl.DataFrame({"x": pl.Series(values, dtype=pl.Float64), "g": pl.Series([1] * len(values), dtype=pl.Int64)})
            for source in (frame.lazy(),):
                self.equal(source.select(pl.col("x").min().alias("lo"), pl.col("x").max().alias("hi")))
                self.equal(source.group_by("g").agg(pl.col("x").min().alias("lo"),
                                                     (pl.col("x") * 2).max().alias("hi")))
        frame = pl.DataFrame({"i": [1, 1, None, 2], "s": ["a", None, "a", "b"],
                              "b": [True, None, True, False], "g": [1, 1, 2, 2]}).lazy()
        for source in (frame, frame.head(0)):
            self.equal(source.select(pl.col("i").min().alias("lo"), pl.col("i").max().alias("hi")))
            self.equal(source.select(pl.col("i").n_unique(), pl.col("s").n_unique(), pl.col("b").n_unique()))
            self.equal(source.group_by("g").agg(pl.col("i").n_unique(), pl.col("s").n_unique()).sort("g"))

    def test_empty_and_all_null_reductions(self):
        for values in ([], [None, None]):
            frame = pl.DataFrame({"g": pl.Series([], dtype=pl.String) if not values else ["a", "a"],
                                  "x": pl.Series(values, dtype=pl.Float64)})
            self.equal(frame.lazy().select(total=pl.sum("x"), mean=pl.mean("x"), n=pl.len()))
            self.equal(frame.lazy().group_by("g").agg(total=pl.sum("x"), mean=pl.mean("x"), n=pl.len()))

    def test_simultaneous_updates_and_numeric_coercion(self):
        frame = pl.DataFrame({"x": [1, 2], "y": [10, 20], "price": [0.5, 1.0]}).lazy()
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            self.equal(frame.with_columns(x=pl.col("y"), y=pl.col("x") + 1), options=flags)
            self.equal(frame.select(v=pl.col("x") * pl.col("price")), options=flags)

    def test_int32_uses_int64_storage_with_wrapping_at_expression_boundaries(self):
        frame = pl.DataFrame({
            "x": pl.Series([2**31 - 1, -(2**31), -1, 0, None], dtype=pl.Int32),
            "y": pl.Series([2, -1, -(2**31), 2**31 - 1, 1], dtype=pl.Int32),
            "wide": [1, 2, 3, 4, 5],
        }).lazy()
        queries = [
            frame,
            frame.select(add=pl.col("x") + 1, sub=pl.col("x") - 1, mul=pl.col("x") * 2),
            frame.select(nested=(pl.col("x") + pl.col("y")) * pl.col("y")),
            frame.select(negative=-pl.col("x")),
            frame.select(test=(pl.col("x") + 1) > 0, ratio=(pl.col("x") + 1) / 2),
            frame.filter((pl.col("x") + 1) > 0),
            frame.select(wide=pl.col("x") + pl.col("wide"),
                         converted=(pl.col("x") + 1).cast(pl.Int64)),
            frame.with_columns(x=pl.col("x") + 1).with_columns(x=pl.col("x").cast(pl.Int64))
                 .select(x=pl.col("x") + 1),
            frame.sort("x"),
        ]
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            for query in queries:
                with self.subTest(query=query.explain(), flags=flags):
                    self.equal(query, options=flags)

        self.engine.prepare(frame)
        _, tables, *_ = self.engine._prepare(frame, pl.QueryOptFlags())
        native = ibex_pyarrow.execute_pipeline("input;", tables={"input": tables["_ibex_input"]})
        # Compact storage keeps the physical width through export; the values
        # are the Int64-semantics column checked above.
        self.assertEqual(native.schema.field("x").type, pa.int32())

    def test_compact_int32_resident_inputs_bind_without_widening(self):
        frame = pl.DataFrame({
            "k": pl.Series([3, None, -(2**31), 2**31 - 1, 7], dtype=pl.Int32),
            "v": pl.Series([1.0, 2.0, 3.0, 4.0, None], dtype=pl.Float32),
        }).lazy()
        right = pl.DataFrame({"k": pl.Series([7, -(2**31), 5], dtype=pl.Int32),
                              "w": pl.Series([1, 2, 3], dtype=pl.Int32)}).lazy()
        queries = [
            frame.filter(pl.col("k") != 3),
            frame.select(s=pl.col("k") + 1, wide=pl.col("k").cast(pl.Int64)),
            # Streaming join order is unspecified unless maintained.
            frame.join(right, on="k", how="left", maintain_order="left"),
            frame.join(right, on="k", maintain_order="left"),
            frame.group_by("k", maintain_order=True).agg(pl.col("v").sum()),
        ]
        # A fresh uncached engine: plans bind their inputs.
        self.engine = IbexEngine(cache_size=0)
        _, tables, *_ = self.engine._prepare(frame, pl.QueryOptFlags())
        # Bound inputs are native handles; export shows their storage.
        native = ibex_pyarrow.execute_pipeline("input;", tables={"input": tables["_ibex_input"]})
        self.assertEqual(native.schema.field("k").type, pa.int32())
        # Float32 still widens; only signed Int32 has compact storage.
        self.assertEqual(native.schema.field("v").type, pa.float64())
        self.assertEqual(native.column("k").to_pylist(), [3, None, -(2**31), 2**31 - 1, 7])
        for query in queries:
            for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                with self.subTest(query=query.explain(), flags=flags):
                    self.equal(query, options=flags)

    def test_compact_root_join_carries_right_categoricals_as_ids(self):
        # Root joins of a resident left frame with a Categorical: the right
        # payload Categorical binds as Polars ids, the right key keeps labels.
        left = pl.DataFrame({
            "k": pl.Series([1, 2, 3, 4, 2, None], dtype=pl.Int32),
            "c": ["a", "b", "c", "d", "b", "a"],
        }).with_columns(pl.col("c").cast(pl.Categorical)).lazy()
        # "zz" and "only-right" are categories the left never uses; a null id.
        right = pl.DataFrame({
            "k": pl.Series([2, 3, 9, 4], dtype=pl.Int32),
            "c": ["zz", None, "b", "only-right"],
            "w": [0.5, 0.25, 0.125, 1.0],
        }).with_columns(pl.col("c").cast(pl.Categorical)).lazy()
        # The native result names right columns as the right table does.
        queries = {
            "inner": (left.join(right, on="k", maintain_order="left"), "c"),
            "left": (left.join(right, on="k", how="left", maintain_order="left"), "c"),
            # Keyed on the Categorical, it must keep its labels on both sides.
            "categorical key": (left.join(right, on="c", maintain_order="left"), None),
        }
        self.engine = IbexEngine(cache_size=0)
        for label, (query, column) in queries.items():
            with self.subTest(query=label):
                self.equal(query)
                if column is None:
                    continue
                source, tables, scalars, *_ = self.engine._prepare(query, pl.QueryOptFlags())
                raw = ibex_pyarrow.execute_pipeline(source, tables=tables, scalars=scalars)
                self.assertTrue(pa.types.is_integer(raw.schema.field(column).type), raw.schema)

    def test_int32_grouping_reductions_and_empty_inputs(self):
        for values in ([2**31 - 1, 1, None], [-(2**31), -1, None], [], [None, None]):
            frame = pl.DataFrame({"x": pl.Series(values, dtype=pl.Int32),
                                  "g": pl.Series(["a"] * len(values), dtype=pl.String)}).lazy()
            for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                self.equal(frame.select(total=pl.col("x").sum(), avg=pl.col("x").mean()), options=flags)
                self.equal(frame.select(ratio=pl.col("x").sum() / 2), options=flags)
                self.equal(frame.group_by("g", maintain_order=True).agg(
                    total=pl.col("x").sum(), avg=pl.col("x").mean()), options=flags)
                self.equal(frame.group_by("x", maintain_order=True).agg(pl.len()), options=flags)

    def test_int32_explicit_wrapping_cast(self):
        frame = pl.LazyFrame({"x": [2**63 - 1, -(2**63), 2**31, -(2**31) - 1, None]})
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            self.equal(frame.select(pl.col("x").cast(pl.Int32, wrap_numerical=True)), options=flags)
        # Checked and null-producing narrowing casts are separate semantics.
        with self.assertRaises(NotImplementedError):
            frame.select(pl.col("x").cast(pl.Int32)).collect(engine=self.engine)

    def test_small_integer_arithmetic_wraps_and_reductions_promote(self):
        for dtype, bits, signed in ((pl.Int8, 8, True), (pl.Int16, 16, True),
                                    (pl.UInt8, 8, False), (pl.UInt16, 16, False)):
            high = 2**(bits - int(signed)) - 1
            low = -(2**(bits - 1)) if signed else 0
            frame = pl.LazyFrame({"x": pl.Series([low, high, 1, 0, None], dtype=dtype),
                                  "y": pl.Series([high, high, high, 1, 1], dtype=dtype),
                                  "g": ["a"] * 5})
            queries = [frame, frame.select(add=pl.col("x") + 1, sub=pl.col("x") - 1,
                                           mul=pl.col("x") * pl.col("y")),
                       frame.select(nested=(pl.col("x") + 1) * pl.col("y")),
                       frame.select(test=(pl.col("x") + 1) > 0, ratio=(pl.col("x") + 1) / 2),
                       frame.filter((pl.col("x") + 1) > 0), frame.sort("x"),
                       frame.select(wide=(pl.col("x") + 1).cast(pl.Int64)),
                       frame.group_by("x", maintain_order=True).agg(pl.len()),
                       frame.group_by("g").agg(total=pl.col("x").sum(), avg=pl.col("x").mean())]
            if signed:
                queries.append(frame.select(negative=-pl.col("x")))
            for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                for query in queries:
                    with self.subTest(dtype=dtype, query=query.explain(), flags=flags):
                        self.equal(query, options=flags)
                promoted = pl.LazyFrame({"x": pl.Series([high, high, None], dtype=dtype)})
                result = self.equal(promoted.select(pl.col("x").sum()), options=flags)
                self.assertEqual(result.item(), high * 2)
                self.assertEqual(result.schema, {"x": pl.Int64})
            for values in ([], [None, None]):
                empty = pl.LazyFrame({"x": pl.Series(values, dtype=dtype)})
                self.equal(empty)
                self.equal(empty.select(total=pl.col("x").sum(), avg=pl.col("x").mean()))

    def test_small_integer_wrapping_and_safe_widening_casts(self):
        frame = pl.LazyFrame({"x": [-(2**63), -65537, -129, -1, 0, 128, 65536, 2**63 - 1, None]})
        for dtype in (pl.Int8, pl.Int16, pl.UInt8, pl.UInt16):
            for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                self.equal(frame.select(pl.col("x").cast(dtype, wrap_numerical=True)), options=flags)
            with self.assertRaises(NotImplementedError):
                frame.select(pl.col("x").cast(dtype)).collect(engine=self.engine)
        for source, target in ((pl.Int8, pl.Int16), (pl.UInt8, pl.Int16),
                               (pl.UInt16, pl.Int32), (pl.Int16, pl.Float64)):
            query = pl.LazyFrame({"x": pl.Series([0, 1, None], dtype=source)}).select(pl.col("x").cast(target))
            self.equal(query)
        for dtype in (pl.UInt8, pl.UInt16):
            with self.assertRaises(NotImplementedError):
                pl.LazyFrame({"x": pl.Series([1], dtype=dtype)}).select(-pl.col("x")).collect(engine=self.engine)

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_root_join_takes_left_columns_from_the_left_frame(self):
        # A root equality join over a resident left frame carries only the
        # left keys and a row number natively; the left columns come from the
        # original frame (a filter when each left row appears once, in order,
        # a gather otherwise). Checked against both Polars executors' layout:
        # coalesced or not, suffixes, null keys, duplicate right keys (rows
        # repeat, so the gather), an empty result and narrow input types.
        left = pl.DataFrame({"k": [1, 2, 3, 4, 1, None], "c": ["a", "b", "c", "a", "z", "b"],
                             "v": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0], "i": [9, 8, 7, 6, 5, 4]},
                            schema_overrides={"k": pl.Int32, "v": pl.Float32, "i": pl.Int16}
                            ).with_columns(pl.col("c").cast(pl.Categorical))
        right = pl.DataFrame({"k": [1, 2, 9, None], "c": ["p", "q", "r", None], "w": [10.0, 20.0, 30.0, 40.0]},
                             schema_overrides={"k": pl.Int32}).with_columns(pl.col("c").cast(pl.Categorical))
        repeated = pl.concat([right, right.head(2)])
        def unordered(query):
            expected = query.collect(engine="streaming")
            actual = query.collect(engine=self.engine)
            self.assertIsNotNone(self.engine._prepare(query, pl.QueryOptFlags())[6])
            assert_frame_equal(actual.sort(actual.columns, nulls_last=True),
                               expected.sort(expected.columns, nulls_last=True))
        lazy, other = left.lazy(), right.lazy()
        for query in (lazy.join(other, on="k"), lazy.join(other, on="k", how="left"),
                      lazy.join(other, on="k", how="left", suffix="_s"),
                      lazy.join(other, on="k", coalesce=False), lazy.join(other, on="k", nulls_equal=True),
                      lazy.join(other, on="c"), lazy.join(repeated.lazy(), on="k", how="left"),
                      lazy.join(other.filter(pl.col("w") > 99), on="k")):
            with self.subTest(query=query.explain()):
                unordered(query)

    def test_left_row_identity_preserves_buffers_and_order(self):
        source = pl.DataFrame({"c": ["b", None, "a"], "v": [3, 1, 2]}).with_columns(
            pl.col("c").cast(pl.Categorical))
        self.assertIs(_engine._left_rows(pa.array([0, 1, 2]), source), source)
        for indices in ([2, 0, 1], [0, 0, 2], [0, 2], [], [1]):
            with self.subTest(indices=indices):
                actual = _engine._left_rows(pa.array(indices, type=pa.int64()), source)
                assert_frame_equal(actual, source[pl.Series(indices, dtype=pl.Int64)])
        single = source.head(1)
        self.assertIs(_engine._left_rows(pa.array([0]), single), single)

    def test_categorical_results_keep_their_polars_ids(self):
        # A result column that still carries the dictionary Ibex was given
        # maps its codes back to Polars ids: plus an offset when the ids are
        # consecutive, through a lookup when they are not. Casting `b` after
        # `a` gives `b` an id range that starts above zero, and `c` reuses
        # labels `a` registered, so its ids have gaps. Nulls stay null.
        frame = pl.DataFrame({"a": ["pa1", "pa2", None, "pa1", "pa3", "pa2"],
                              "b": ["pb1", "pb2", "pb1", None, "pb2", "pb3"],
                              "c": ["pa3", "pc1", "pa1", "pc1", None, "pa3"],
                              "x": [1, 2, 3, 4, 5, 6]})
        for name in ("a", "b", "c"):
            frame = frame.with_columns(pl.col(name).cast(pl.Categorical))
        lazy = frame.lazy()
        for query in (lazy.group_by("a", "b", "c").agg(pl.sum("x")).sort("x"),
                      lazy.filter(pl.col("x") > 1).select("c", "a", "x"),
                      lazy.group_by("c", maintain_order=True).agg(pl.len())):
            with self.subTest(query=query.explain()):
                self.equal(query)

    def test_median_std_and_corr_follow_polars_nan_and_null_rules(self):
        # Polars ranks NaN above every number in a median (so [1, NaN, 3]
        # has median 3), and corr is NaN, not SQL's null, for a single complete
        # pair, a constant column or NaN input; null only without any complete
        # pair (Polars 2.2; 2.1 disagreed between paths). std is the sample
        # standard deviation, null for one value. h2o q6 and q9 use these.
        nan, inf = float("nan"), float("inf")
        groups = {"one": ([1.0], [2.0]), "const": ([1.0, 1.0, 1.0], [2.0, 3.0, 4.0]),
                  "nan": ([1.0, nan, 3.0], [1.0, 2.0, 3.0]), "nan_even": ([1.0, nan, 3.0, 2.0], [1.0, 2.0, 3.0, 4.0]),
                  "nan_half": ([nan, nan, 1.0], [1.0, 2.0, 3.0]), "all_nan": ([nan, nan], [1.0, 2.0]),
                  "inf": ([inf, 1.0, nan], [1.0, 2.0, 3.0]), "nulls": ([1.0, None, 3.0, 4.0], [2.0, 5.0, None, 1.0]),
                  "all_null": ([None, None], [1.0, 2.0]), "y_null": ([1.0, 2.0, 3.0], [None, None, 4.0]),
                  "signed_zero": ([-0.0, 0.0, 1.0], [1.0, 2.0, 3.0]), "nan_null": ([nan, None, 2.0, 3.0], [1.0, 2.0, 3.0, 4.0]),
                  "disjoint": ([1.0, None], [None, 2.0])}
        frame = pl.DataFrame({"g": [g for g, (xs, _) in groups.items() for _ in xs],
                              "x": [x for xs, _ in groups.values() for x in xs],
                              "y": [y for _, ys in groups.values() for y in ys]}).lazy()
        actual = self.equal(frame.group_by("g", maintain_order=True).agg(
            pl.median("x").alias("median"), pl.std("x").alias("sd"), pl.corr("x", "y").alias("r"),
            (pl.corr("x", "y") ** 2).alias("r2")))
        self.assertEqual(actual.filter(pl.col("g") == "nan")["median"].item(), 3.0)
        ints = pl.DataFrame({"g": ["a", "a", "a", "b", "c", "c"], "i": [1, 2, 3, 5, None, 4],
                             "j": [2, 4, 7, 1, 3, 3]}, schema_overrides={"i": pl.Int32, "j": pl.Int32}).lazy()
        self.equal(ints.group_by("g", maintain_order=True).agg(
            pl.median("i"), pl.std("i").alias("sd"), (pl.corr("i", "j") ** 2).alias("r2")))
        self.equal(frame.select(pl.median("x").alias("m"), pl.std("y").alias("s"),
                                (pl.corr("x", "y") ** 2).alias("r2")))
        for query in (frame.group_by("g").agg(pl.col("x").std(ddof=0)), frame.select(pl.col("x") ** 3),
                      frame.group_by("g").agg(pl.corr("x", "y", method="spearman")),
                      ints.select(pl.col("i") ** 2)):
            with self.subTest(query=query.explain()), self.assertRaises(NotImplementedError):
                self.engine.prepare(query)

    def test_grouped_head_and_top_k_explode(self):
        # Polars plans both as per-group lists that explode back into rows.
        # Without maintain_order Polars promises no row order, and top_k no
        # order within a group, so those compare sorted.
        frame = pl.DataFrame({"x": [5, 4, 3, None, 1, 9, 7], "g": ["a", "b", "a", "b", "a", None, "c"],
                              "y": [1.0, float("nan"), 3.0, 4.0, 5.0, 6.0, None]},
                             schema_overrides={"g": pl.Categorical}).lazy()
        def unordered(query):
            expected = query.collect(engine="streaming")
            actual = query.collect(engine=self.engine)
            assert_frame_equal(actual.sort(actual.columns, nulls_last=True),
                               expected.sort(expected.columns, nulls_last=True))
        self.equal(frame.group_by("g", maintain_order=True).head(2))
        self.equal(frame.group_by("g", maintain_order=True).head(10))
        unordered(frame.group_by("g").head(1))
        unordered(frame.group_by("g", "x").head(1))
        for column in ("x", "y"):
            unordered(frame.group_by("g").agg(pl.col(column).top_k(2).alias("t")).explode("t"))
        # h2o q8.
        unordered(frame.drop_nulls("y").group_by("g").agg(pl.col("y").top_k(2).alias("largest2_y"))
                  .explode("largest2_y"))
        for query in (frame.group_by("g").head(0),
                      frame.group_by("g", maintain_order=True).agg(pl.col("x").top_k(2)).explode("x"),
                      frame.group_by("x").agg(pl.col("g").top_k(1)).explode("g"),
                      frame.group_by("g").agg(pl.col("x").head(2), pl.col("y").head(1)).explode("x", "y"),
                      frame.group_by("g").agg(pl.col("x").head(2))):
            with self.subTest(query=query.explain()), self.assertRaises(NotImplementedError):
                self.engine.prepare(query)

    def test_row_limits_pushed_into_a_parquet_scan(self):
        # Polars pushes head/slice/tail on a bare scan into the scan itself
        # (`n_rows`, an offset and a length); an explicit n_rows applies
        # before a later filter's pushed-down predicate.
        frame = pl.DataFrame({"g": ["a", "b", "a", "b", "a", "c"], "x": [5, 4, 3, 2, 1, 0]})
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp, "rows.parquet"))
            frame.write_parquet(path)
            scan = pl.scan_parquet(path)
            for query in (scan.head(2), scan.slice(1, 3), scan.tail(2), scan.head(0), scan.head(100),
                          scan.select("x").head(3), scan.head(4).filter(pl.col("x") > 2),
                          pl.scan_parquet(path, n_rows=3).filter(pl.col("x") > 3),
                          scan.head(5).group_by("g").agg(pl.sum("x")).sort("g")):
                self.equal(query)

    def test_multi_file_parquet_scan(self):
        with tempfile.TemporaryDirectory() as directory:
            a, b, empty = [Path(directory, f"{name}.parquet") for name in ("a", "b", "empty")]
            frame = pl.DataFrame({"x": [1, 2, 3], "s": ["a", "b", "c"]})
            frame.write_parquet(a)
            frame.reverse().write_parquet(b)
            frame.clear().write_parquet(empty)
            for paths in ([empty, b, a, b], str(Path(directory, "*.parquet"))):
                scan = pl.scan_parquet(paths)
                for query in (scan, scan.slice(2, 3), scan.tail(4), scan.filter(pl.col("x") > 1).select("s"),
                              pl.scan_parquet(paths, n_rows=4).filter(pl.col("x") == 3)):
                    self.equal(query)
            scan = pl.scan_parquet([a, b])
            self.equal(scan.filter(pl.col("x").is_in(pl.col("x").implode())))
            cached = pl.scan_parquet([a, b])
            self.equal(cached)
            frame.with_columns(pl.col("x").cast(pl.Int32)).write_parquet(b)
            with self.assertRaisesRegex(NotImplementedError, "matching file schemas"):
                cached.collect(engine=self.engine)

    def test_small_integer_parquet_and_wide_unsigned_rejections(self):
        with tempfile.TemporaryDirectory() as directory:
            for dtype, arrow_type in ((pl.Int8, pa.int8()), (pl.Int16, pa.int16()),
                                      (pl.UInt8, pa.uint8()), (pl.UInt16, pa.uint16())):
                path = Path(directory) / f"{dtype}.parquet"
                pq.write_table(pa.table({"x": pa.array([0, 1, None], type=arrow_type)}), path)
                frame = pl.scan_parquet(path)
                self.equal(frame)
                self.equal(frame.select(value=pl.col("x") - 1))
                self.equal(frame.select(total=pl.col("x").sum()))
            data = pl.DataFrame({"u": pl.Series([0, 2**31, 2**32 - 1, None], dtype=pl.UInt32)})
            path = Path(directory) / "u32.parquet"
            data.write_parquet(path)
            u = pl.col("u")
            for frame in (data.lazy(), pl.scan_parquet(path)):
                self.equal(frame)
                self.equal(frame.select(u + 1, product=u * u, difference=u - 1))
                self.equal(frame.select(total=u.sum(), count=u.count()))
            dtype = pl.UInt64
            data = pl.DataFrame({"x": pl.Series([0, 1, None], dtype=dtype)})
            path = Path(directory) / f"{dtype}.parquet"
            data.write_parquet(path)
            for query in (data.lazy(), pl.scan_parquet(path)):
                with patch.object(ibex_pyarrow, "execute_pipeline_stream") as execute:
                    with self.assertRaises(NotImplementedError):
                        query.collect(engine=self.engine)
                    execute.assert_not_called()

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_int32_parquet_predicate_and_output_types(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "int32.parquet"
            pq.write_table(pa.table({"x": pa.array([2**31 - 1, 1, None], type=pa.int32()),
                                     "y": [10, 20, 30]}), path)
            frame = pl.scan_parquet(path)
            self.equal(frame.select("x"))
            # x + 1 wraps to negative for 2^31 - 1, as Polars computes it in
            # memory and without statistics. Polars 2.2.0's row-group pruning
            # evaluates the predicate on the statistics without wrapping and
            # drops the group, so the reference reads without statistics.
            query = frame.filter((pl.col("x") + 1) < 0).select("y")
            reference = pl.scan_parquet(path, use_statistics=False).filter((pl.col("x") + 1) < 0).select("y")
            assert_frame_equal(query.collect(engine=self.engine), reference.collect())
            self.assertEqual(reference.collect()["y"].to_list(), [10])
            self.equal(frame.select(total=pl.col("x").sum()))

    def test_float32_uses_float64_storage_and_preserves_output_types(self):
        frame = pl.DataFrame({"x": pl.Series([1.5, -2.0, None, float("nan"), float("inf")], dtype=pl.Float32),
                              "wide": [1.0, 2.0, 3.0, 4.0, 5.0]}).lazy()
        queries = [frame, frame.select(value=pl.col("x") * 2.0),
                   frame.select(test=pl.col("x") > 0), frame.filter(pl.col("x") > 0),
                   frame.select(value=pl.col("x") + pl.col("wide")),
                   frame.select(pl.col("x").cast(pl.Float64)), frame.sort("x")]
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            for query in queries:
                self.equal(query, options=flags)
        self.engine.prepare(frame)
        _, tables, *_ = self.engine._prepare(frame, pl.QueryOptFlags())
        native = ibex_pyarrow.execute_pipeline("input;", tables={"input": tables["_ibex_input"]})
        self.assertEqual(native.schema.field("x").type, pa.float64())
        self.equal(frame.group_by("x", maintain_order=True).agg(pl.len()))

    def test_float32_rounds_only_at_export(self):
        frame = pl.DataFrame({"x": pl.Series([float(2**24), None], dtype=pl.Float32)}).lazy()
        staged = frame.with_columns(y=pl.col("x") + 1)
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            # Polars rounds y to Float32 inside the pipeline; our agreed mode
            # retains the Float64 intermediate and rounds only public outputs.
            query = staged.select(delta=pl.col("y") - pl.col("x"))
            self.assertEqual(query.collect(optimizations=flags)["delta"].to_list(), [0.0, None])
            result = query.collect(engine=self.engine, optimizations=flags)
            self.assertEqual(result["delta"].to_list(), [1.0, None])
            self.assertEqual(result.schema, {"delta": pl.Float32})
            exported = staged.select("y").collect(engine=self.engine, optimizations=flags)
            self.assertEqual(exported["y"].to_list(), [float(2**24), None])
            selected = staged.filter(pl.col("y") > pl.col("x")).collect(engine=self.engine, optimizations=flags)
            self.assertEqual(selected.height, 1)
            large = pl.LazyFrame({"x": pl.Series([float(2**127)], dtype=pl.Float32)})
            overflow = large.with_columns(y=pl.col("x") * 4).select(value=pl.col("y") / 4)
            self.assertEqual(overflow.collect(optimizations=flags).item(), float("inf"))
            self.assertEqual(overflow.collect(engine=self.engine, optimizations=flags).item(), float(2**127))

    def test_float32_reductions_and_empty_inputs(self):
        for values in ([1.0, 2.0, None], [], [None, None]):
            frame = pl.DataFrame({"x": pl.Series(values, dtype=pl.Float32),
                                  "g": pl.Series(["a"] * len(values), dtype=pl.String)}).lazy()
            self.equal(frame.select(total=pl.col("x").sum(), avg=pl.col("x").mean()))
            self.equal(frame.group_by("g", maintain_order=True).agg(
                total=pl.col("x").sum(), avg=pl.col("x").mean()))
        cancellation = pl.LazyFrame({"x": pl.Series([float(2**24), 1.0, -float(2**24)], dtype=pl.Float32)})
        result = cancellation.select(pl.col("x").sum()).collect(engine=self.engine)
        self.assertEqual(result.item(), 1.0)
        self.assertEqual(result.schema, {"x": pl.Float32})

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_float32_parquet(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "float32.parquet"
            pq.write_table(pa.table({"x": pa.array([1.0, 2.0, None], type=pa.float32())}), path)
            frame = pl.scan_parquet(path)
            self.equal(frame)
            self.equal(frame.select(value=pl.col("x") * 2.0))
            self.equal(frame.select(total=pl.col("x").sum(), avg=pl.col("x").mean()))

    def test_select_reads_original_columns_before_assigning_aliases(self):
        frame = pl.DataFrame({"x": [1, 2], "y": [10, 20],
                              "_ibex_select_0_0": [100, 200]}).lazy()
        projections = [
            [pl.col("y").alias("x"), pl.col("x").alias("y")],
            [(pl.col("y") + 1).alias("x"), (pl.col("x") + 1).alias("y")],
            [pl.col("y").alias("x"), (pl.col("x") + pl.col("_ibex_select_0_0")).alias("y")],
            [pl.col("y").alias("_ibex_select_0_0"), pl.col("_ibex_select_0_0").alias("y")],
            [pl.sum("y").alias("x"), pl.sum("x").alias("y")],
        ]
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            for expressions in projections:
                with self.subTest(expressions=expressions, flags=flags):
                    self.equal(frame.select(expressions), options=flags)

    def test_sort_directions_null_placement_and_stable_ties(self):
        frame = pl.DataFrame({"g": [None, "a", "a", "b", None], "h": [1, 2, 1, 0, 2],
                              "_ibex_sort_null_0_0": [10, 11, 12, 13, 14]}).lazy()
        self.equal(frame.sort(["g", "h"], descending=[True, False], nulls_last=[False, True], maintain_order=True))
        self.equal(frame.sort("g", nulls_last=True))

    def test_categorical_input_codes_are_retained(self):
        frame = pl.DataFrame({"g": ["a", "b"] * 500, "day": ["Mon", "Tue"] * 500,
                              "x": [float(i) for i in range(1000)]}).with_columns(
            pl.col("g", "day").cast(pl.Categorical))
        query = frame.lazy().group_by("g", "day").agg(avg=pl.mean("x"), n=pl.len()).sort("g")
        self.engine.prepare(query)
        _, tables, *_ = self.engine._prepare(query, pl.QueryOptFlags())
        before = ibex_pyarrow.execute_pipeline("input;", tables={"input": tables["_ibex_input"]})
        result = self.equal(query)
        self.assertEqual(result.schema["g"], frame.schema["g"])
        after = ibex_pyarrow.execute_pipeline("input;", tables={"input": tables["_ibex_input"]})
        for name in ("g", "day", "x"):
            self.assertEqual(before[name].chunk(0).buffers()[1].address,
                             after[name].chunk(0).buffers()[1].address)
        self.assertEqual(after["x"].chunk(0).buffers()[1].address,
                         frame.to_arrow()["x"].chunk(0).buffers()[1].address)

    def test_nan_comparisons_and_sort_order(self):
        frame = pl.DataFrame({"x": [float("nan"), None, 1., 2., float("inf"), -float("inf")],
                              "y": [float("nan"), 1., None, float("nan"), float("inf"), -float("inf")]}).lazy()
        for operator in ("__eq__", "__ne__", "__lt__", "__le__", "__gt__", "__ge__"):
            self.equal(frame.select(getattr(pl.col("x"), operator)(pl.col("y")).alias("test")))
        for descending in (False, True):
            for last in (False, True):
                self.equal(frame.sort("x", descending=descending, nulls_last=last, maintain_order=True))

    def test_sort_ties_every_nan_and_both_zeros(self):
        # Native order needs no NaN flag: every NaN, sign or payload, ties and
        # sorts above +inf, and -0.0 ties with 0.0, as in Polars.
        import struct
        negative_nan = struct.unpack("<d", struct.pack("<Q", 0xFFF8000000000000))[0]
        payload_nan = struct.unpack("<d", struct.pack("<Q", 0x7FF8000000000123))[0]
        frame = pl.DataFrame({"x": [0., float("nan"), -0., negative_nan, None, float("inf"), payload_nan, 1.],
                              "g": [1, 0, 1, 0, 1, 0, 1, 0], "id": range(8)}).lazy()
        for descending in (False, True):
            for last in (False, True):
                with self.subTest(descending=descending, nulls_last=last):
                    self.equal(frame.sort("x", descending=descending, nulls_last=last, maintain_order=True))
                    self.equal(frame.sort(["g", "x"], descending=[False, descending], nulls_last=last,
                                          maintain_order=True))
                    self.equal(frame.sort("x", descending=descending, nulls_last=last).head(3).select("x"))
        self.assertNotIn("is_nan", self.engine.explain(frame.sort("x")))

    def test_nan_high_comparison_matrix_resident_and_parquet(self):
        values = [-float("inf"), -1., -0., 0., 1., float("inf"), float("nan"), None]
        frame = pl.DataFrame({"id": range(64), "x": [x for x in values for _ in values],
                              "y": values * len(values)})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "nan-groups.parquet"
            # Includes all-NaN/all-null row groups and mixed NaN/finite groups.
            pq.write_table(frame.to_arrow(), path, row_group_size=8, write_statistics=True)
            for source in (frame.lazy(), pl.scan_parquet(path)):
                for name in ("__eq__", "__ne__", "__lt__", "__le__", "__gt__", "__ge__"):
                    for right in (pl.col("y"), pl.lit(0.), pl.lit(float("nan")),
                                  pl.lit(float("inf")), pl.lit(None, dtype=pl.Float64)):
                        for left, rhs in ((pl.col("x"), right), (right, pl.col("x"))):
                            predicate = getattr(left, name)(rhs)
                            with self.subTest(source=type(source), comparison=name, expression=predicate):
                                self.equal(source.select(predicate.alias("result")))
                                self.equal(source.filter(predicate).select("id"))
                                self.equal(source.filter(predicate | pl.col("x").is_null()).select("id"))
                # Exercise conjunctive scan filtering, not only projected masks.
                query = source.filter((pl.col("x") >= 0.) & (pl.col("x") <= 1.)).select("id")
                self.equal(query)
                native = self.engine.explain(query)
                self.assertIn("__ibex_nan_high_ge", native)
                self.assertNotIn("case {", native)

    def test_filtered_len_counts_nulls_as_failing(self):
        # filter(p).select(pl.len()) lowers to sum(Int64(p)): a null predicate
        # row must count as failing, not as its placeholder's 0 or 1 (it
        # counted `s != "NONE"` nulls as passing), and `true & null` is null.
        frame = pl.DataFrame({"s": ["a", None, "b", None, "NONE", "a"],
                              "i": [1, None, 2, 3, None, 1],
                              "j": [None, 5, None, 1, 1, 9]}).lazy()
        for predicate in (pl.col("s") != "NONE", pl.col("s") == "a", pl.col("i") != 1,
                          (pl.col("i") != 1) & (pl.col("j") > 2), (pl.col("i") > 1) | (pl.col("j") > 2)):
            with self.subTest(predicate=str(predicate)):
                self.equal(frame.filter(predicate).select(pl.len()))
                self.equal(frame.select(predicate.alias("p")))

    def test_dictionary_string_filter_after_join_key_scan(self):
        # Q19's shape: a filtered part side bounds a deferred line-item probe,
        # whose key scan's candidates are then tested on a dictionary-encoded
        # string column, code by code. Polars writes every column nullable, so
        # most batches are nullable with no null in them (the dense path);
        # some row groups carry nulls and one is all null, which must not be
        # read as dense. A part column in the output keeps the join inner: with
        # only line-item columns it is reduced to a semi join, whose streamed
        # right side never takes this scan.
        import random
        rng = random.Random(19)
        words = ["DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN"]
        rows = 200_000
        s = [rng.choice(words) for _ in range(rows)]
        for i in range(40_000, 60_000):
            s[i] = None if i % 3 == 0 else s[i]
        for i in range(120_000, 140_000):
            s[i] = None
        line = pl.DataFrame({"id": range(rows), "l_partkey": [rng.randrange(10_000) for _ in range(rows)],
                             "s": s})
        part = pl.DataFrame({"p_partkey": range(10_000), "p_size": [rng.randrange(1, 51) for _ in range(10_000)]})
        with tempfile.TemporaryDirectory() as directory:
            line_path = Path(directory) / "line.parquet"
            part_path = Path(directory) / "part.parquet"
            pq.write_table(line.to_arrow(), line_path, row_group_size=20_000, use_dictionary=True)
            pq.write_table(part.to_arrow(), part_path, row_group_size=10_000)
            for predicate in (pl.col("s") == "DELIVER IN PERSON",
                              pl.col("s").is_in(["NONE", "COLLECT COD"]),
                              pl.col("s") != "NONE"):
                with self.subTest(predicate=str(predicate)):
                    query = (pl.scan_parquet(part_path).filter(pl.col("p_size") <= 5)
                             .join(pl.scan_parquet(line_path), left_on="p_partkey", right_on="l_partkey")
                             .filter(predicate).select("id", "p_size").sort("id"))
                    self.equal(query)

    def test_categorical_output_preserves_arrow_dictionary(self):
        # Exercise sliced/chunked codes, nulls and a dictionary whose order
        # differs from Polars' global category mapping. No native query is
        # needed to isolate the output boundary's representation contract.
        chunks = [pa.DictionaryArray.from_arrays(pa.array([0, 2, None, 1], type=pa.int32()),
                                                pa.array(["z", "a", "b"])).slice(1),
                  pa.DictionaryArray.from_arrays(pa.array([1, None, 0], type=pa.int32()),
                                                pa.array(["b", "z", "a"]))]
        table = pa.table({"g": pa.chunked_array(chunks), "x": [1., 2., 3., 4., 5., 6.]})
        output = {"g": pa.large_string(), "x": pa.float64()}
        for dtype in (pl.Categorical(), pl.Categorical(pl.Categories("ibex_output_test")),
                      pl.Categorical(pl.Categories("ibex_output_u8", physical=pl.UInt8)),
                      pl.Categorical(pl.Categories("ibex_output_u16", physical=pl.UInt16))):
            expected = pl.Schema({"g": dtype, "x": pl.Float64})
            with patch.object(pl, "from_arrow", wraps=pl.from_arrow) as convert:
                result = _to_polars(table, expected, output)
                # Never send a row-sized dictionary array through Polars'
                # dictionary importer: only labels and integer codes.
                self.assertFalse(any(pa.types.is_dictionary(call.args[0].type)
                                     for call in convert.call_args_list))
            self.assertEqual(result.schema, expected)
            self.assertEqual(result["g"].to_list(), ["b", None, "a", "z", None, "b"])
            self.assertEqual(result["x"].to_list(), table["x"].to_pylist())
        empty = table.slice(0, 0)
        result = _to_polars(empty, expected, output)
        self.assertEqual(result.schema, expected)
        self.assertEqual(result.height, 0)
        string_schema = pl.Schema({"g": pl.String, "x": pl.Float64})
        self.assertEqual(_to_polars(table, string_schema, output).schema, string_schema)

    def test_string_output_gathers_from_the_arrow_dictionary(self):
        # Ibex exports a repetitive String column dictionary-encoded. The
        # boundary gathers the labels by code instead of decoding every row:
        # sliced chunks, nulls, a dictionary per chunk, narrow codes and
        # large_string labels must all come back as the plain strings.
        output = {"g": pa.large_string(), "x": pa.float64()}
        expected = pl.Schema({"g": pl.String, "x": pl.Float64})
        for codes, labels in ((pa.int32(), pa.string()), (pa.int8(), pa.large_string())):
            chunks = [pa.DictionaryArray.from_arrays(pa.array([0, 2, None, 1], type=codes),
                                                    pa.array(["z", "a", "b"], type=labels)).slice(1),
                      pa.DictionaryArray.from_arrays(pa.array([1, None, 0, 0, 2, 1, 1], type=codes),
                                                    pa.array(["b", "z", "a"], type=labels))]
            table = pa.table({"g": pa.chunked_array(chunks), "x": [float(x) for x in range(10)]})
            with patch.object(pl, "from_arrow", wraps=pl.from_arrow) as convert:
                result = _to_polars(table, expected, output)
                # Only labels and codes cross into Polars, never a decoded
                # column: no string array longer than the two dictionaries.
                self.assertFalse(any((pa.types.is_string(call.args[0].type)
                                      or pa.types.is_large_string(call.args[0].type))
                                     and len(call.args[0]) > 6
                                     for call in convert.call_args_list if hasattr(call.args[0], "type")))
            self.assertEqual(result.schema, expected)
            self.assertEqual(result["g"].to_list(), ["b", None, "a", "z", None, "b", "b", "a", "z", "z"])
            self.assertEqual(result["x"].to_list(), table["x"].to_pylist())
        empty = _to_polars(table.slice(0, 0), expected, output)
        self.assertEqual(empty.schema, expected)
        self.assertEqual(empty.height, 0)
        no_chunks = pa.table({"g": pa.chunked_array([], type=pa.dictionary(pa.int32(), pa.string())),
                              "x": pa.chunked_array([], type=pa.float64())})
        self.assertEqual(_to_polars(no_chunks, expected, output).schema, expected)

    def test_wide_string_result_through_the_engine(self):
        # The demo's boundary-heavy shape: a filter keeping most rows of a
        # repetitive, nullable String column next to computed columns.
        rows = 200_000
        frame = pl.DataFrame({
            "s": pl.Series([None if i % 97 == 0 else f"SYM{i % 500:04d}" for i in range(rows)]),
            "q": pl.Series([i % 1000 for i in range(rows)], dtype=pl.Int64),
            "p": pl.Series([float(i % 77) for i in range(rows)]),
        }).lazy()
        self.equal(frame.with_columns(n=pl.col("p") * pl.col("q"), cheap=pl.col("p") < 30)
                   .filter(pl.col("q") > 10))

    @staticmethod
    def _sink_frame(rows=50_000):
        # The types the result boundary converts: narrow ints, Categorical and
        # a repetitive nullable String.
        return pl.DataFrame({
            "id": pl.Series(range(rows), dtype=pl.Int64),
            "day": pl.Series([i % 250 for i in range(rows)], dtype=pl.Int32),
            "venue": pl.Series([("XNAS", "XNYS", "BATS")[i % 3] for i in range(rows)], dtype=pl.Categorical),
            "symbol": pl.Series([None if i % 89 == 0 else f"SYM{i % 300:03d}" for i in range(rows)]),
            "price": pl.Series([float(i % 977) / 7 for i in range(rows)]),
        })

    def _sink_source(self, directory):
        # Read -> transform -> write: a Parquet scan, a filter and computed columns.
        path = Path(directory) / "input.parquet"
        self._sink_frame().write_parquet(path)
        return (pl.scan_parquet(path).filter(pl.col("day") > 20)
                .with_columns(value=pl.col("price") * pl.col("day"), cheap=pl.col("price") < 30))

    def test_sink_parquet_writes_what_polars_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            query = self._sink_source(directory)
            ibex_path = Path(directory) / "ibex.parquet"
            polars_path = Path(directory) / "polars.parquet"
            # Several row groups, so the scan streams in more than one unit.
            many = Path(directory) / "many.parquet"
            self._sink_frame(200_000).write_parquet(many, row_group_size=25_000)
            streamed = (pl.scan_parquet(many).filter(pl.col("day") > 20)
                        .with_columns(value=pl.col("price") * pl.col("day")))
            with patch.object(ibex_pyarrow, "execute_pipeline_parquet",
                              wraps=ibex_pyarrow.execute_pipeline_parquet) as native, \
                    patch.object(ibex_pyarrow, "execute_pipeline_stream") as python_stream, \
                    patch.object(ibex_pyarrow, "execute_pipeline") as whole:
                self.assertIsNone(streamed.sink_parquet(ibex_path, engine=self.engine))
            self.assertEqual(native.call_count, 1)
            python_stream.assert_not_called()
            whole.assert_not_called()
            streamed.sink_parquet(polars_path, engine="streaming")
            assert_frame_equal(pl.read_parquet(ibex_path), pl.read_parquet(polars_path))
            self.assertTrue(pq.read_schema(ibex_path).equals(pq.read_schema(polars_path),
                                                             check_metadata=False))
            self.assertIsNone(query.sink_parquet(ibex_path, engine=self.engine))
            query.sink_parquet(polars_path, engine="streaming")
            assert_frame_equal(pl.read_parquet(ibex_path), pl.read_parquet(polars_path))
            self.assertTrue(pq.read_schema(ibex_path).equals(pq.read_schema(polars_path),
                                                             check_metadata=False))
            # An in-memory source with a Datetime column (temporal Parquet
            # scans are not supported yet).
            frame = self._sink_frame().with_columns(
                at=pl.datetime(2026, 1, 1) + pl.duration(seconds=pl.col("id")))
            timed = frame.lazy().filter(pl.col("day") > 20).with_columns(value=pl.col("price") * pl.col("day"))
            timed.sink_parquet(ibex_path, engine=self.engine)
            timed.sink_parquet(polars_path, engine="streaming")
            assert_frame_equal(pl.read_parquet(ibex_path), pl.read_parquet(polars_path))
            self.assertTrue(pq.read_schema(ibex_path).equals(pq.read_schema(polars_path),
                                                             check_metadata=False))
            # A group by written the same way.
            grouped = query.group_by("venue", "symbol").agg(pl.sum("value"), pl.len()).sort("venue", "symbol")
            grouped.sink_parquet(ibex_path, engine=self.engine)
            assert_frame_equal(pl.read_parquet(ibex_path), grouped.collect(engine="streaming"))

    def test_collect_keeps_the_streamed_chunks(self):
        with tempfile.TemporaryDirectory() as directory:
            many = Path(directory) / "many.parquet"
            self._sink_frame(200_000).write_parquet(many, row_group_size=25_000)
            scan = pl.scan_parquet(many)
            query = scan.filter(pl.col("day") > 20).with_columns(value=pl.col("price") * pl.col("day"))
            label_counts = []
            dictionary_codes = _engine._dictionary_codes

            def counted(column, name):
                labels, codes = dictionary_codes(column, name)
                label_counts.append(labels.len())
                return labels, codes

            with patch.object(ibex_pyarrow, "execute_pipeline_stream",
                              wraps=ibex_pyarrow.execute_pipeline_stream) as run, \
                    patch.object(ibex_pyarrow, "execute_pipeline", wraps=ibex_pyarrow.execute_pipeline) as whole, \
                    patch.object(_engine, "_dictionary_codes", side_effect=counted):
                result = query.collect(engine=self.engine)
                # The query ran once, and its chunks became the frame's
                # chunks without being joined into one table first.
                self.assertEqual(run.call_count, 1)
                self.assertEqual(whole.call_count, 0)
                self.assertGreater(result.n_chunks(), 1)
                # Each row group's dictionary has the same labels: the codes
                # are used as they are, over one copy of the labels.
                self.assertTrue(label_counts)
                self.assertTrue(all(count < 2 * 300 for count in label_counts), label_counts)
                assert_frame_equal(result, query.collect(engine="streaming"))
                # No rows: the first empty chunk carries the schema, so the
                # query is not run again to find it.
                empty = scan.filter(pl.col("day") > 1000).with_columns(value=pl.col("price") * pl.col("day"))
                found = empty.collect(engine=self.engine)
                self.assertEqual(run.call_count, 2)
                self.assertEqual(whole.call_count, 0)
                self.assertEqual(found.height, 0)
                self.assertEqual(found.schema, empty.collect_schema())

    def test_dictionary_codes_shift_only_for_a_new_dictionary(self):
        same = pa.array(["a", "b", "c"])
        other = pa.array(["c", "a"])
        column = pa.chunked_array([
            pa.DictionaryArray.from_arrays(pa.array([2, 0], type=pa.int32()), same),
            # Equal labels in another buffer: the codes need no shift.
            pa.DictionaryArray.from_arrays(pa.array([1, None], type=pa.int32()), pa.array(["a", "b", "c"])),
            pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int32()), other),
            pa.DictionaryArray.from_arrays(pa.array([1], type=pa.int32()), same)])
        labels, codes = _engine._dictionary_codes(column, "g")
        self.assertEqual(labels.to_list(), ["a", "b", "c", "c", "a", "a", "b", "c"])
        self.assertEqual(codes.to_list(), [2, 0, 1, None, 3, 4, 6])
        self.assertEqual(labels.gather(codes).to_list(), ["c", "a", "b", None, "c", "a", "b"])

    @unittest.skipUnless(hasattr(ibex_pyarrow, "execute_pipeline_parquet"),
                         "native Parquet writer is unavailable")
    def test_sink_parquet_native_types_and_row_group_boundaries(self):
        rng = random.Random(913)
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "native.parquet"
            for size in (0, 1, 257, 258, 1_555):
                with self.subTest(rows=size):
                    def array(dtype, value):
                        return pa.array([None if i % 13 == 12 else value(i)
                                         for i in range(size)], type=dtype)

                    ints = array(pa.int32(), lambda i: i * 3 - 10)
                    category = array(pa.string(), lambda i: f"label{i % 5}").dictionary_encode()
                    table = pa.table({
                        "required": pa.array(range(size), type=pa.int64()),
                        "ints": ints,
                        "random": array(pa.float64(), lambda _: rng.random()),
                        "flag": array(pa.bool_(), lambda i: i % 3 == 0),
                        "long_text": array(pa.large_string(), lambda i: "x" * 32_768 if i == 256 else str(i)),
                        "all_null": pa.nulls(size, type=pa.large_string()),
                        "category": category,
                        "date": array(pa.date32(), lambda i: date(2020, 1, 1) + timedelta(days=i)),
                        "stamp": array(pa.timestamp("ns", "Europe/Amsterdam"),
                                       lambda i: datetime(2020, 1, 1, tzinfo=timezone.utc) +
                                       timedelta(microseconds=i)),
                        "small_decimal": array(pa.decimal128(7, 2), lambda i: Decimal(i).scaleb(-2)),
                        "medium_decimal": array(pa.decimal128(15, 3), lambda i: Decimal(i).scaleb(-3)),
                        "large_decimal": array(pa.decimal128(23, 3), lambda i: Decimal(i).scaleb(-3)),
                    })
                    schema = table.schema.set(0, table.schema.field(0).with_nullable(False))
                    batch = pa.record_batch([
                        column.combine_chunks().cast(pa.string())
                        if pa.types.is_large_string(column.type) else column.combine_chunks()
                        for column in table.columns
                    ], names=table.column_names)
                    ibex_pyarrow.execute_pipeline_parquet(
                        "t;", str(target), schema.__arrow_c_schema__(), tables={"t": batch},
                        row_group_size=257, data_page_size=4096,
                    )
                    file = pq.ParquetFile(target)
                    self.assertTrue(schema.equals(file.schema_arrow))
                    self.assertEqual(file.read().to_pydict(), table.to_pydict())
                    self.assertEqual(file.metadata.num_row_groups, (size + 256) // 257)
                    self.assertIn(b"ARROW:schema", file.metadata.metadata)
                    if size:
                        group = file.metadata.row_group(0)
                        self.assertEqual(group.column(0).statistics.min, 0)
                        self.assertEqual(group.column(1).statistics.null_count, min(size, 257) // 13)
                        self.assertEqual(group.column(0).compression, "ZSTD")
                        self.assertEqual(group.column(1).physical_type, "INT32")
                        self.assertEqual(group.column(9).physical_type, "INT32")
                        self.assertEqual(group.column(10).physical_type, "INT64")
                        self.assertEqual(group.column(11).physical_type, "FIXED_LEN_BYTE_ARRAY")
                        self.assertIn("RLE_DICTIONARY", group.column(6).encodings)
                        if size >= 257:
                            self.assertNotIn("RLE_DICTIONARY", group.column(2).encodings)

            preserved = target.read_bytes()
            bad = pa.record_batch([pa.array([0, None])], names=["required"])
            required = pa.schema([pa.field("required", pa.int64(), nullable=False)])
            with self.assertRaisesRegex(RuntimeError, "null in a required column"):
                ibex_pyarrow.execute_pipeline_parquet(
                    "t;", str(target), required.__arrow_c_schema__(), tables={"t": bad},
                    row_group_size=1,
                )
            self.assertEqual(target.read_bytes(), preserved)
            self.assertEqual(list(Path(directory).iterdir()), [target])

            ticks = pa.record_batch([pa.array([-1501, -999, 999, 1501])], names=["stamp"])
            micros = pa.schema([pa.field("stamp", pa.timestamp("us", "UTC"))])
            ibex_pyarrow.execute_pipeline_parquet(
                "t;", str(target), micros.__arrow_c_schema__(), tables={"t": ticks},
            )
            self.assertEqual(pq.read_table(target)["stamp"].cast(pa.int64()).to_pylist(),
                             [-2, -1, 0, 1])

    @unittest.skipUnless(hasattr(ibex_pyarrow, "execute_pipeline_parquet"),
                         "native Parquet writer is unavailable")
    def test_sink_parquet_is_byte_identical_across_scan_batches(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            frame = self._sink_frame(60_321)
            output = []
            for length in (60_321, 7_001):
                source = directory / f"input-{length}.parquet"
                target = directory / f"output-{length}.parquet"
                frame.write_parquet(source, row_group_size=length)
                query = pl.scan_parquet(source).filter(pl.col("day") > 20)
                query.sink_parquet(target, engine=self.engine, row_group_size=11_003)
                output.append(target.read_bytes())
            self.assertEqual(*output)

    def test_sink_parquet_passes_writer_options_and_targets_through(self):
        with tempfile.TemporaryDirectory() as directory:
            query = self._sink_source(directory)
            path = Path(directory) / "nested" / "out.parquet"
            query.sink_parquet(path, engine=self.engine, compression="snappy", row_group_size=5_000,
                               statistics=False, mkdir=True)
            metadata = pq.ParquetFile(path).metadata
            self.assertGreater(metadata.num_row_groups, 1)
            self.assertTrue(all(metadata.row_group(g).num_rows <= 5_000 for g in range(metadata.num_row_groups)))
            self.assertEqual(metadata.row_group(0).column(0).compression, "SNAPPY")
            self.assertFalse(metadata.row_group(0).column(0).is_stats_set)
            buffer = io.BytesIO()
            query.sink_parquet(buffer, engine=self.engine)
            buffer.seek(0)
            expected = query.collect(engine="streaming")
            assert_frame_equal(pl.read_parquet(buffer), expected)
            query.sink_parquet(path, engine=self.engine, compression="lz4")
            self.assertEqual(pq.ParquetFile(path).metadata.row_group(0).column(0).compression, "LZ4")
            assert_frame_equal(pl.read_parquet(path), expected)

    def test_sink_parquet_under_ibex_engine_affinity(self):
        # With IbexEngine as the engine affinity, a bare internal collect is
        # routed back into the engine. The sink once held the engine's lock
        # while Polars ran its batches on a streaming thread, and converting a
        # String batch re-entered the engine there and waited on that lock
        # forever. Run in a thread so a regression fails instead of hanging.
        import threading
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "in.parquet"
            self._sink_frame(200_000).write_parquet(source, row_group_size=25_000)
            target = Path(directory) / "out.parquet"
            query = pl.scan_parquet(source).filter(pl.col("day") > 20)
            engine = IbexEngine()
            errors = []

            def run():
                try:
                    with pl.Config() as config:
                        config.set_engine_affinity(engine)
                        query.sink_parquet(target)
                        # A file object uses the Polars writer and exercises the
                        # dictionary-to-String gather under the same affinity.
                        buffer = io.BytesIO()
                        query.sink_parquet(buffer)
                        buffer.seek(0)
                        assert_frame_equal(pl.read_parquet(buffer), pl.read_parquet(target))
                        # Another collect on the same engine while nothing
                        # holds its lock.
                        errors.append(query.select("id").collect().height)
                except BaseException as error:  # reported below
                    errors.append(error)

            worker = threading.Thread(target=run, daemon=True)
            worker.start()
            worker.join(timeout=60)
            self.assertFalse(worker.is_alive(), "sink_parquet under the IbexEngine affinity hung")
            self.assertEqual(len(errors), 1)
            self.assertNotIsInstance(errors[0], BaseException)
            expected = query.collect(engine="streaming")
            self.assertEqual(errors[0], expected.height)
            assert_frame_equal(pl.read_parquet(target), expected)

    def test_sink_parquet_of_an_empty_result_and_after_a_failed_write(self):
        with tempfile.TemporaryDirectory() as directory:
            query = self._sink_source(directory)
            ibex_path = Path(directory) / "ibex.parquet"
            polars_path = Path(directory) / "polars.parquet"
            empty = query.filter(pl.col("day") > 10_000)
            empty.sink_parquet(ibex_path, engine=self.engine)
            empty.sink_parquet(polars_path, engine="streaming")
            assert_frame_equal(pl.read_parquet(ibex_path), pl.read_parquet(polars_path))
            self.assertTrue(pq.read_schema(ibex_path).equals(pq.read_schema(polars_path),
                                                             check_metadata=False))
            # The writer fails while Ibex is still producing: the error is
            # Polars', the query stops, and the engine runs the next one.
            with self.assertRaises(Exception):
                query.sink_parquet(Path(directory) / "missing" / "out.parquet", engine=self.engine,
                                   mkdir=False)
            query.sink_parquet(ibex_path, engine=self.engine)
            assert_frame_equal(pl.read_parquet(ibex_path), query.collect(engine="streaming"))

    def test_lazy_sink_reports_the_eager_call(self):
        with tempfile.TemporaryDirectory() as directory:
            query = self._sink_source(directory)
            sink = query.sink_parquet(Path(directory) / "lazy.parquet", lazy=True)
            with self.assertRaisesRegex(NotImplementedError, "without lazy=True"):
                sink.collect(engine=self.engine)

    def test_categorical_output_empty_chunks_and_null_dictionary(self):
        dtype = pl.Categorical(pl.Categories("ibex_null_dictionary"))
        expected = pl.Schema({"g": dtype})
        arrays = [pa.chunked_array([], type=pa.dictionary(pa.int32(), pa.string())),
                  pa.chunked_array([pa.DictionaryArray.from_arrays(
                      pa.array([0, None, 1], type=pa.int32()), pa.array([None, "a"]))])]
        for array, values in zip(arrays, ([], [None, None, "a"])):
            result = _to_polars(pa.table({"g": array}), expected, {"g": pa.large_string()})
            self.assertEqual(result.schema, expected)
            self.assertEqual(result["g"].to_list(), values)

    def test_categorical_output_from_native_projection_and_grouping(self):
        for dtype in (pl.Categorical, pl.Categorical(pl.Categories("ibex_pipeline_test"))):
            frame = pl.DataFrame({"g": ["z", None, "a", "z"], "x": [1., 2., 3., 4.]}).with_columns(
                pl.col("g").cast(dtype))
            query = frame.lazy()
            reference = query.collect(engine="streaming")
            with patch.object(pl, "from_arrow", wraps=pl.from_arrow) as convert:
                result = query.collect(engine=self.engine)
                self.assertFalse(any(isinstance(call.args[0], pa.Table) and
                                     pa.types.is_dictionary(call.args[0]["g"].type)
                                     for call in convert.call_args_list))
            assert_frame_equal(result, reference)
            self.equal(frame.lazy().group_by("g").agg(mean=pl.mean("x")).sort("g"))

    def test_categorical_results_reuse_the_ids_polars_assigned(self):
        # Passthrough columns come back through the ids of the dictionary
        # they were handed, not by interning every label again. Two columns of
        # equal dictionary size but different labels, nulls and a multi-chunk
        # input keep each column on its own dictionary.
        first = pl.DataFrame({"a": ["x", "y", None, "z", "x"], "b": ["p", "q", "r", "p", None],
                              "n": [1, 2, 3, 4, 5]}).with_columns(pl.col("a", "b").cast(pl.Categorical))
        second = pl.DataFrame({"a": ["z", "w"], "b": ["s", "t"], "n": [6, 7]}).with_columns(
            pl.col("a", "b").cast(pl.Categorical))
        frame = pl.concat([first, second], rechunk=False)
        self.assertGreater(frame["a"].n_chunks(), 1)
        queries = (frame.lazy(), frame.lazy().filter(pl.col("n") > 2),
                   frame.lazy().filter(pl.col("n") > 99),
                   frame.lazy().select("b", "a"),
                   frame.lazy().join(pl.DataFrame({"n": [1, 3, 6]}).lazy(), on="n"))
        for query in queries:
            with self.subTest(query=query.explain()):
                with patch.object(_engine, "_categorical_from_arrow",
                                  wraps=_engine._categorical_from_arrow) as interned:
                    result = self.equal(query.sort("n") if "n" in query.collect_schema() else query)
                    interned.assert_not_called()
                self.assertEqual(result.schema, query.collect_schema())
        # The ids are the ones Polars uses: a join on the result's column
        # matches exactly the rows an equal-label comparison does.
        result = frame.lazy().filter(pl.col("n") > 2).collect(engine=self.engine)
        joined = result.join(frame.select("a", "n"), on="a", how="inner", nulls_equal=False)
        labels = result["a"].drop_nulls().cast(pl.String)
        expected = sum(frame["a"].cast(pl.String).eq(label).sum() for label in labels)
        self.assertEqual(joined.height, expected)

    def test_categorical_results_with_other_dictionaries_are_interned(self):
        # A Parquet column's dictionary is not one Ibex was given, so its
        # labels are interned as before.
        frame = pl.DataFrame({"g": ["a", "b", "a", "c"], "n": [1, 2, 3, 4]}).with_columns(
            pl.col("g").cast(pl.Categorical))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "categorical.parquet"
            frame.write_parquet(path)
            with patch.object(_engine, "_categorical_from_arrow",
                              wraps=_engine._categorical_from_arrow) as interned:
                self.equal(pl.scan_parquet(path).filter(pl.col("n") > 1))
                self.assertTrue(interned.called)

    def test_categorical_ids_are_not_taken_from_a_look_alike_dictionary(self):
        # Same dictionary length, different labels: only equal contents may use
        # the recorded ids.
        source = pl.Series("g", ["a", "b"]).cast(pl.Categorical)
        array, known = _categories.unify(source)
        result = pa.table({"g": pa.chunked_array([pa.DictionaryArray.from_arrays(
            pa.array([1, 0, None, 1], type=pa.int32()), pa.array(["c", "d"]))])})
        expected = pl.Schema({"g": pl.Categorical()})
        output = {"g": pa.large_string()}
        frame = _to_polars(result, expected, output, [known])
        self.assertEqual(frame["g"].to_list(), ["d", "c", None, "d"])
        same = pa.table({"g": pa.chunked_array([pa.DictionaryArray.from_arrays(
            pa.array([1, 0, None, 1], type=pa.int32()), array.dictionary)])})
        with patch.object(_engine, "_categorical_from_arrow",
                          wraps=_engine._categorical_from_arrow) as interned:
            frame = _to_polars(same, expected, output, [known])
            interned.assert_not_called()
        self.assertEqual(frame["g"].to_list(), [array.dictionary[1].as_py(), array.dictionary[0].as_py(), None,
                                                array.dictionary[1].as_py()])
        self.assertEqual(frame.schema, expected)

    def test_join_validation_is_read_without_decoding_the_resident_data(self):
        # Resident data serializes as one JSON number per byte; decoding the
        # plan to find each join's cardinality check made prepare() cost
        # seconds per hundred megabytes. A column and values that spell the
        # pattern must neither fool the scan nor trip it.
        left = pl.DataFrame({"k": [1, 2, 3], "validation": ['"validation":"OneToOne"', '{"Join":{', "x"]})
        right = pl.DataFrame({"k": [1, 2, 4], "y": [1., 2., 3.]})
        query = left.lazy().join(right.lazy(), on="k").join(right.lazy(), on="k", suffix="_2")
        with patch.object(_adapter_module.json, "loads", side_effect=AssertionError("plan decoded")):
            self.engine.prepare(query)
        self.equal(query.sort("k"))
        with self.assertRaises(NotImplementedError):
            self.engine.prepare(left.lazy().join(right.lazy(), on="k").join(
                right.lazy(), on="k", suffix="_2", validate="m:1"))

    def test_default_join_validation_never_serializes_the_plan(self):
        # Serializing a resident DataFrame costs seconds per hundred
        # megabytes. A plan whose joins keep the default cardinality check is
        # recognised from its streaming plan without it.
        left = pl.DataFrame({"k": [1, 2, 3], "x": [1., 2., 3.]})
        right = pl.DataFrame({"k": [1, 2, 4], "y": [1., 2., 3.]})
        for how in ("inner", "left", "full", "semi", "anti"):
            query = left.lazy().join(right.lazy(), on="k", how=how).join(
                right.lazy(), on="k", how="inner", suffix="_2")
            with self.subTest(how=how):
                with patch.object(pl.LazyFrame, "serialize", side_effect=AssertionError("plan serialized")):
                    self.engine.prepare(query)
                self.equal(query.sort("k"))

    def test_validated_joins_are_refused_whatever_the_join(self):
        left = pl.DataFrame({"k": [1, 2, 3], "x": [1., 2., 3.]}).lazy()
        right = pl.DataFrame({"k": [1, 2, 4], "y": [1., 2., 3.]}).lazy()
        for how in ("inner", "left", "full"):
            for validation in ("1:1", "m:1", "1:m"):
                with self.subTest(how=how, validate=validation):
                    nested = left.join(right, on="k", how=how, validate=validation).group_by("k").len()
                    with self.assertRaises(NotImplementedError):
                        IbexEngine().prepare(nested)

    def test_join_validation_is_still_read_when_the_streaming_plan_cannot_tell(self):
        left = pl.DataFrame({"k": [1, 2], "x": [1., 2.]}).lazy()
        right = pl.DataFrame({"k": [1, 2], "y": [1., 2.]}).lazy()
        _adapter_module._validation_shows_in_streaming_plan.cache_clear()
        try:
            with patch.object(_adapter_module, "_streaming_plan", side_effect=RuntimeError("no plan")):
                with patch.object(pl.LazyFrame, "serialize", autospec=True,
                                  side_effect=pl.LazyFrame.serialize) as serialized:
                    self.engine.prepare(left.join(right, on="k"))
                    serialized.assert_called()
                with self.assertRaises(NotImplementedError):
                    IbexEngine().prepare(left.join(right, on="k", validate="1:1"))
        finally:
            _adapter_module._validation_shows_in_streaming_plan.cache_clear()

    def test_prepare_projects_demanded_columns_without_query_collection(self):
        query = pl.DataFrame({"x": [1, 2], "unused": [[1], [2]]}).lazy().select(pl.sum("x"))
        with patch.object(ibex_pyarrow, "execute_pipeline", wraps=ibex_pyarrow.execute_pipeline) as execute:
            with patch.object(pl.LazyFrame, "collect", side_effect=AssertionError("reference query executed")):
                self.engine.prepare(query)
            execute.assert_not_called()
            with patch.object(pl.LazyFrame, "collect", side_effect=AssertionError("reference query executed")):
                self.assertEqual(self.engine.collect(query, optimizations=pl.QueryOptFlags()).item(), 3)
            source, tables, *_ = self.engine._prepare(query, pl.QueryOptFlags())
            native = ibex_pyarrow.execute_pipeline("input;", tables={"input": tables["_ibex_input"]})
            self.assertEqual(native.column_names, ["x"])
        self.assertEqual(query.collect(engine=self.engine).item(), 3)

    def test_repeated_collection_reuses_input_but_executes_each_time(self):
        query = pl.DataFrame({"x": [1, 2]}).lazy().select(pl.sum("x"))
        with patch.object(ibex_pyarrow, "bind_table", wraps=ibex_pyarrow.bind_table) as bind:
            with patch.object(ibex_pyarrow, "execute_pipeline_stream", wraps=ibex_pyarrow.execute_pipeline_stream) as execute:
                for _ in range(3):
                    self.assertEqual(query.collect(engine=self.engine).item(), 3)
                self.assertEqual(bind.call_count, 1)
                self.assertEqual(execute.call_count, 3)

    def test_cache_flags_eviction_and_weak_lifetime(self):
        query = pl.DataFrame({"x": [1, 2]}).lazy().select(pl.sum("x"))
        self.engine.prepare(query)
        self.engine.prepare(query, optimizations=pl.QueryOptFlags.none())
        self.assertEqual(len(self.engine._cache), 2)
        owner = weakref.ref(query)
        del query
        gc.collect()
        self.assertIsNone(owner())
        self.assertEqual(len(self.engine._cache), 0)
        engine = IbexEngine(cache_size=1)
        a = pl.DataFrame({"x": [1]}).lazy()
        b = pl.DataFrame({"x": [2]}).lazy()
        engine.prepare(a).prepare(b)
        self.assertEqual(len(engine._cache), 1)

    def test_execute_result_and_affinity(self):
        query = pl.DataFrame({"x": [1, 2]}).lazy().select(pl.sum("x"))
        executed = query.execute(engine=self.engine)
        self.assertEqual(executed.n_rows_total, 1)
        self.assertEqual(executed.lazy().collect(engine="streaming").item(), 3)
        try:
            pl.Config.set_engine_affinity(self.engine)
            self.assertEqual(query.collect().item(), 3)
        finally:
            pl.Config.set_engine_affinity(None)

    def test_lazily_resolved_scans_are_refused_instead_of_hanging(self):
        # Polars' plan visitor blocks forever on a source it resolves through
        # Python (Delta, Lance); the engine must refuse it before visiting. A
        # subprocess, so that a regression fails here instead of hanging the suite.
        import importlib.util
        import subprocess
        import sys
        writers = {
            "deltalake": "pl.DataFrame({'a': [1, 2]}).write_delta(path)\nlf = pl.scan_delta(path)",
            "lance": ("import lance\nlance.write_dataset(pl.DataFrame({'a': [1, 2]}).to_arrow(), path)\n"
                      "lf = pl.scan_lance(path)"),
        }
        tried = 0
        for module, make in writers.items():
            if importlib.util.find_spec(module) is None:
                continue
            tried += 1
            script = (
                "import os, tempfile, polars as pl\n"
                "from ibex_polars import IbexEngine\n"
                "path = os.path.join(tempfile.mkdtemp(), 't')\n"
                f"{make}\n"
                "try:\n"
                "    lf.collect(engine=IbexEngine())\n"
                "except NotImplementedError as error:\n"
                "    print('refused:', error)\n"
            )
            result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True,
                                    timeout=120, env=os.environ)
            self.assertIn("refused: Delta, Iceberg and Lance scans", result.stdout,
                          f"{module}: {result.stderr}")
        if not tried:
            self.skipTest("neither deltalake nor lance is installed")

    def test_version_and_unsupported_plans_fail_without_native_execution(self):
        base = pl.DataFrame({"x": [1.0, 2.0]}).lazy()
        with patch.object(ibex_pyarrow, "bind_table") as bind, patch.object(ibex_pyarrow, "execute_pipeline") as execute:
            for query in (base.select(pl.col("x").log1p()),
                          base.join(base, on="x", validate="1:1"),
                          base.with_columns(pl.col("x").mean().alias("average")),
                          base.group_by(pl.col("x") + 1).agg(pl.len()).head(1),
                          pl.LazyFrame({"u8": [1, 2]}, schema={"u8": pl.UInt8}).select(pl.lit(-1) & pl.col("u8"))):
                with self.assertRaises(NotImplementedError):
                    query.collect(engine=self.engine)
            with patch.object(pl, "__version__", "9.0.0"):
                with self.assertRaises(NotImplementedError):
                    base.collect(engine=self.engine)
            with patch("ibex_polars._adapter.VISITOR_VERSION", (-1, -1)):
                with self.assertRaises(NotImplementedError):
                    base.collect(engine=self.engine)
            with self.assertRaises(NotImplementedError):
                base.collect(engine=self.engine, background=True)
            with self.assertRaises(NotImplementedError):
                self.engine.collect(base, optimizations=pl.QueryOptFlags(), post_opt_callback=lambda *a: None)
            bind.assert_not_called()
            execute.assert_not_called()

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_parquet_plan_cache_rereads_data_and_rejects_scan_options(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.parquet"
            pq.write_table(pa.table({"x": [1.0, 2.0]}), path)
            query = pl.scan_parquet(path).select(pl.sum("x"))
            self.assertEqual(query.collect(engine=self.engine).item(), 3.0)
            pq.write_table(pa.table({"x": [3.0, 4.0]}), path)
            self.assertEqual(query.collect(engine=self.engine).item(), 7.0)
            with patch.object(ibex_pyarrow, "execute_pipeline") as execute:
                with self.assertRaises(NotImplementedError):
                    pl.scan_parquet(path, include_file_paths="path").collect(engine=self.engine)
                execute.assert_not_called()

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_buffered_parquet_scans_and_global_indices(self):
        buffers = []
        for values in ([1., math.nan], [], [math.inf, 4., 5.]):
            stream = io.BytesIO()
            pl.DataFrame({"x": values}, schema={"x": pl.Float64}).write_parquet(stream, row_group_size=1)
            stream.seek(0)
            buffers.append(stream)
        scan = pl.scan_parquet(buffers, row_index_name="i", row_index_offset=10)
        for stream in buffers:
            stream.close()
        query = scan.filter(pl.col("x") < math.nan, pl.col("i") >= 11).select("i", "x")
        expected = query.collect(engine="streaming")
        self.assertEqual(expected["i"].to_list(), [12, 13, 14])
        for engine in (self.engine, IbexEngine(cache_size=0)):
            for _ in range(2):
                assert_frame_equal(query.collect(engine=engine), expected)
        self.equal(scan.tail(2).select("i"))
        self.equal(scan.slice(-10, 6))
        self.equal(scan.head(3).filter(pl.col("i") > 10))
        self.equal(scan.select(pl.len()))
        with tempfile.TemporaryDirectory() as directory:
            dest = Path(directory) / "result.parquet"
            query.sink_parquet(dest, engine=IbexEngine(cache_size=0))
            assert_frame_equal(pl.read_parquet(dest), expected)

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_buffered_parquet_cleanup(self):
        with tempfile.TemporaryDirectory() as parent, patch.object(tempfile, "tempdir", parent):
            stream = io.BytesIO()
            pl.DataFrame({"x": [42]}).write_parquet(stream)
            stream.seek(0)
            scan = pl.scan_parquet(stream)
            engine = IbexEngine(cache_size=1)
            engine.prepare(scan)
            self.assertTrue(list(Path(parent).rglob("*.parquet")))
            engine.prepare(pl.LazyFrame({"x": [1]}))
            self.assertFalse(list(Path(parent).iterdir()))
            stream.seek(0)
            with self.assertRaises(NotImplementedError):
                engine.prepare(pl.scan_parquet(stream, include_file_paths="path"))
            self.assertFalse(list(Path(parent).iterdir()))

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_parquet_index_overflow_after_file_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "part.parquet"
            pl.DataFrame({"x": [1]}).write_parquet(path)
            scan = pl.scan_parquet(path, row_index_name="i", row_index_offset=2**32 - 2)
            self.equal(scan)
            pl.DataFrame({"x": [1, 2, 3]}).write_parquet(path)
            with self.assertRaises(pl.exceptions.ComputeError):
                scan.collect(engine=self.engine)
            self.assertEqual(scan.head(1).collect(engine=self.engine).rows(), [(2**32 - 2, 1)])

    def test_non_null_count_preserves_zero_and_uint32_across_types(self):
        for dtype in (pl.Int8, pl.Int16, pl.Int32, pl.Int64, pl.UInt8, pl.UInt16,
                      pl.Float32, pl.Float64, pl.Boolean, pl.String, pl.Categorical,
                      pl.Date, pl.Datetime("ns", "Europe/Amsterdam"), pl.Duration("us")):
            values = [None, 1, 2, None, None]
            if dtype in (pl.String, pl.Categorical):
                values = [None, "a", "b", None, None]
            elif dtype == pl.Boolean:
                values = [None, False, True, None, None]
            elif dtype in (pl.Float32, pl.Float64):
                values = [None, float("nan"), float("inf"), None, None]
            frame = pl.DataFrame({"g": ["a", "a", "a", None, None],
                                  "x": pl.Series(values, dtype=dtype)}).lazy()
            expressions = [pl.col("x").count().alias("present"),
                           pl.col("x").len().alias("length"), pl.len().alias("rows")]
            with self.subTest(dtype=dtype):
                for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                    result = self.equal(frame.select(expressions), options=flags)
                    self.assertEqual(result.to_dict(as_series=False), {"present": [2], "length": [5], "rows": [5]})
                    self.assertEqual(result.schema["present"], pl.UInt32)
                    self.equal(frame.group_by("g", maintain_order=True).agg(expressions), options=flags)
                    empty = frame.filter(pl.lit(False))
                    result = self.equal(empty.select(expressions), options=flags)
                    self.assertEqual(result.to_dict(as_series=False), {"present": [0], "length": [0], "rows": [0]})
                    self.equal(empty.group_by("g").agg(expressions), options=flags)

    def test_non_null_count_computed_inputs_and_shared_native_execution(self):
        import ibex
        frame = pl.LazyFrame({"g": ["a", "a", "b"], "x": [None, 2, 3]})
        expressions = [(pl.col("x") + 1).count().alias("computed"),
                       (pl.col("x") > 2).count().alias("booleans"),
                       pl.col("x").count().alias("x"),
                       (pl.col("x") + 1).len().alias("length")]
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            self.equal(frame.select(expressions), options=flags)
            self.equal(frame.group_by("g", maintain_order=True).agg(expressions), options=flags)
            self.equal(frame.filter(pl.lit(False)).select(expressions), options=flags)
        query = frame.group_by("g", maintain_order=True).agg(expressions)
        with patch.object(ibex_pyarrow, "execute_pipeline_stream", wraps=ibex_pyarrow.execute_pipeline_stream) as execute:
            query.collect(engine=self.engine)
            self.assertEqual(execute.call_count, 1)
        result = ibex.DataFrame({"x": [None, 2, 3]}).lazy().select(
            ibex.col("x").count().alias("present"),
            (ibex.col("x") + 1).count().alias("computed"),
            ibex.col("x").len().alias("length"), ibex.len().alias("rows")).collect()
        self.assertEqual(result.to_dict(as_series=False), {"present": [2], "computed": [2], "length": [3], "rows": [3]})
        self.assertEqual(result.schema["present"], pa.uint32())
        with self.assertRaises(NotImplementedError):
            ibex.col("x").count().count()

    def test_repeat_scalar_and_typed_null_fill_the_current_frame(self):
        cases = [(pl.Int8, -7), (pl.Int16, 1234), (pl.Int32, 70000), (pl.Int64, -(2**63)),
                 (pl.UInt8, 255), (pl.UInt16, 65535), (pl.Float32, 1.25),
                 (pl.Float64, float("nan")), (pl.Float64, float("inf")),
                 (pl.Boolean, False), (pl.Boolean, True),
                 (pl.String, '${untrusted}`"\\\ntext'), (pl.Date, date(2020, 1, 2)),
                 (pl.Datetime("us"), datetime(2020, 1, 2, 3, 4, 5)),
                 (pl.Duration("ns"), timedelta(microseconds=123))]
        cases += [(dtype, None) for dtype in (
            pl.Int8, pl.Int16, pl.Int32, pl.Int64, pl.UInt8, pl.UInt16,
            pl.Float32, pl.Float64, pl.Boolean, pl.String, pl.Categorical,
            pl.Date, pl.Datetime("us", "Europe/Amsterdam"), pl.Duration("ns"))]
        for dtype, value in cases:
            for empty in (False, True):
                source = pl.LazyFrame({"x": pl.Series([None, 1, 2], dtype=pl.Int64)})
                if empty:
                    source = source.filter(pl.lit(False))
                with self.subTest(dtype=dtype, value=value, empty=empty):
                    for length in (pl.len(), pl.col("x").len(), (pl.col("x") + 1).len()):
                        repeated = pl.repeat(pl.lit(value, dtype=dtype), length).alias("r")
                        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                            self.equal(source.select(repeated), options=flags)
                            self.equal(source.with_columns(repeated), options=flags)
        # Length must follow the current filtered frame, not the bound source.
        frame = pl.LazyFrame({"x": [None, 1, 2, 3]}).filter(pl.col("x") > 1)
        self.equal(frame.select(pl.repeat("ok", pl.col("x").len()).alias("r")))
        self.equal(frame.select(pl.repeat(pl.lit(date(2020, 1, 2)), pl.len()).alias("x"),
                               (pl.col("x") + 1).alias("r")))

    def test_repeat_translation_handles_optimizer_generated_constants(self):
        for dtype in (pl.Int8, pl.Int16, pl.UInt8, pl.UInt16):
            frame = pl.LazyFrame({"x": pl.Series([None, 0, 1], dtype=dtype)})
            query = frame.select(pl.col("x").eq_missing(2**32).alias("no"),
                                 pl.col("x").ne_missing(2**32).alias("yes"))
            self.assertIn("repeat", query.explain())
            with patch.object(ibex_pyarrow, "execute_pipeline_stream", wraps=ibex_pyarrow.execute_pipeline_stream) as execute:
                result = self.equal(query)
                self.assertEqual(execute.call_count, 1)
            self.assertEqual(result.to_dict(as_series=False),
                             {"no": [False, False, False], "yes": [True, True, True]})
            self.equal(query.filter(pl.lit(False)))
            self.equal(frame.filter(pl.lit(False)).select(
                pl.col("x").eq_missing(2**32).alias("no"),
                pl.col("x").ne_missing(2**32).alias("yes")))

    def test_repeat_rejects_lengths_that_could_change_height_before_execution(self):
        source = pl.LazyFrame({"x": [None, 1, 2]})
        for length in (pl.lit(2), pl.lit(3), pl.col("x").count(), pl.len() - 1):
            query = source.select(pl.repeat(7, length).alias("r"))
            with self.subTest(length=length), patch.object(ibex_pyarrow, "execute_pipeline") as execute:
                with self.assertRaises(NotImplementedError):
                    query.collect(engine=IbexEngine(), optimizations=pl.QueryOptFlags.none())
                execute.assert_not_called()
        repeated = pl.repeat(7, pl.col("n").first())
        changed_height = (source.with_columns(pl.len().alias("n"))
                          .filter(pl.col("x") > 1).select(repeated.alias("r")))
        with patch.object(ibex_pyarrow, "execute_pipeline") as execute:
            with self.assertRaises(NotImplementedError):
                changed_height.collect(engine=IbexEngine(), optimizations=pl.QueryOptFlags.none())
            execute.assert_not_called()

    def test_zero_column_scan_preserves_height_for_row_counts(self):
        for size in (0, 3):
            frame = pl.LazyFrame({"_ibex_height": pl.Series(range(size), dtype=pl.Int64)})
            self.equal(frame.select(pl.len()))
            self.equal(frame.select(pl.repeat(True, pl.len()).alias("_ibex_height")))

    def test_set_sorted_passes_through_without_reordering_or_extra_sort(self):
        for descending in (False, True):
            for nulls_last in (False, True):
                data = pl.DataFrame({"k": [None, 2, 1, 1], "x": [0, 1, 2, 3]}).sort(
                    "k", descending=descending, nulls_last=nulls_last)
                base = data.lazy()
                hinted = base.set_sorted("k", descending=descending, nulls_last=nulls_last)
                for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                    with self.subTest(descending=descending, nulls_last=nulls_last, flags=flags):
                        self.equal(hinted, options=flags)
                        self.assertEqual(self.engine.explain(hinted, optimizations=flags),
                                         self.engine.explain(base, optimizations=flags))
                        query = hinted.group_by("k", maintain_order=True).agg(
                            first=pl.col("x").first(), last=pl.col("x").last(), n=pl.col("x").count())
                        self.equal(query, options=flags)
        data = pl.DataFrame({"a": [1, 1, 2], "b": [3, 2, 1], "x": [None, 7, 8]})
        self.equal(data.lazy().set_sorted("a", "b", descending=[False, True]))
        empty = data.head(0).lazy().set_sorted("a")
        self.equal(empty)
        self.equal(empty.group_by("a").agg(pl.col("x").first()))
        query = data.lazy().sort("a").set_sorted("a").filter(pl.col("a") > 1).select("a", "x")
        self.equal(query)

    def test_set_sorted_does_not_accept_other_map_functions(self):
        query = pl.LazyFrame({"a": [1, 2], "b": [3, 4]}).unpivot()
        with patch.object(ibex_pyarrow, "execute_pipeline") as execute:
            with self.assertRaisesRegex(NotImplementedError, "MapFunction"):
                query.collect(engine=IbexEngine())
            execute.assert_not_called()

    def test_unique_whole_rows_across_supported_types(self):
        for dtype in (pl.Int8, pl.Int16, pl.Int32, pl.Int64, pl.UInt8, pl.UInt16,
                      pl.Float32, pl.Float64, pl.Boolean, pl.String, pl.Categorical,
                      pl.Date, pl.Datetime("ns", "Europe/Amsterdam"), pl.Duration("us")):
            values = [None, 1, 1, None, 2, 2]
            if dtype in (pl.String, pl.Categorical):
                values = [None, "a", "a", None, "b", "b"]
            elif dtype == pl.Boolean:
                values = [None, False, False, None, True, True]
            source = pl.LazyFrame({"x": pl.Series(values, dtype=dtype)})
            for keep in ("any", "first", "last", "none"):
                with self.subTest(dtype=dtype, keep=keep):
                    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                        self.equal(source.unique(keep=keep, maintain_order=True), options=flags)
                        self.equal(source.filter(pl.lit(False)).unique(keep=keep, maintain_order=True), options=flags)

    def test_unique_float_keys_merge_nan_and_signed_zero(self):
        for dtype in (pl.Float32, pl.Float64):
            source = pl.LazyFrame({"k": pl.Series([float("nan"), float("nan"), 0.0, -0.0,
                                                   1.0, 1.0, None, None, float("inf"), -float("inf")], dtype=dtype)})
            for keep in ("any", "first", "last", "none"):
                self.equal(source.unique(keep=keep, maintain_order=True))
            data = pl.LazyFrame({"k": source.collect()["k"], "id": list(range(10))})
            for keep in ("first", "last", "none"):
                self.equal(data.unique(subset="k", keep=keep, maintain_order=True))
        # The kept row's own key value survives, including the sign of zero,
        # which frame equality does not compare.
        for zeros in ([0.0, -0.0], [-0.0, 0.0]):
            source = pl.LazyFrame({"k": zeros, "id": [0, 1]})
            for query in (source.select("k").unique(keep="first", maintain_order=True),
                          source.unique(subset="k", keep="first", maintain_order=True),
                          source.unique(subset="k", keep="last", maintain_order=True)):
                with self.subTest(zeros=zeros):
                    signs = [math.copysign(1.0, value) for value in query.collect(engine=self.engine)["k"]]
                    expected = [math.copysign(1.0, value) for value in query.collect()["k"]]
                    self.assertEqual(signs, expected)
        frame = pl.LazyFrame({"k": [float("nan"), 1.0]})
        for query in (frame.unique(maintain_order=True), frame.unique(keep="last", maintain_order=True)):
            text = self.engine.explain(query)
            self.assertNotIn("is_nan", text)
        self.assertIn("distinct", self.engine.explain(frame.unique(maintain_order=True)))

    def test_unique_subset_selects_whole_rows_and_preserves_selected_row_order(self):
        data = {"g": ["a", "b", "a", None, None, "c"],
                "v": [None, 20, 30, None, 50, 60], "_ibex_unique_0_row": list(range(6))}
        source = pl.LazyFrame(data)
        for keep in ("first", "last", "none"):
            for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
                self.equal(source.unique(subset="g", keep=keep, maintain_order=True), options=flags)
                query = source.unique(subset="g", keep=keep, maintain_order=False)
                assert_frame_equal(query.collect(engine=self.engine, optimizations=flags),
                                   query.collect(optimizations=flags), check_row_order=False)
        # Polars keep=any permits any representative; Ibex chooses the first.
        result = source.unique(subset="g", keep="any", maintain_order=True).collect(engine=self.engine)
        expected = source.unique(subset="g", keep="first", maintain_order=True).collect()
        assert_frame_equal(result, expected)
        keys = pl.LazyFrame({"a": [None, None, 1, 1, 1], "b": ["x", "x", "y", "y", "z"],
                             "v": [None, 1, 2, 3, 4]})
        self.equal(keys.unique(subset=["b", "a"], keep="last", maintain_order=True))
        self.equal(source.unique(subset="g", keep="last", maintain_order=True)
                   .filter(pl.col("v") > 25).select("g", "v"))

    def test_unique_preserves_row_positions_across_large_inputs(self):
        size = 150_003
        source = pl.LazyFrame({"k": [i % 23 for i in range(size)], "id": list(range(size))})
        for keep in ("first", "last", "none"):
            self.equal(source.unique(subset="k", keep=keep, maintain_order=True))

    def test_unique_shared_api_and_single_native_execution(self):
        import ibex
        data = {"g": [1, 1, 2], "v": [None, 3, 4]}
        query = pl.LazyFrame(data).unique(subset="g", keep="last", maintain_order=True)
        with patch.object(ibex_pyarrow, "execute_pipeline_stream", wraps=ibex_pyarrow.execute_pipeline_stream) as execute:
            self.equal(query)
            self.assertEqual(execute.call_count, 1)
        result = ibex.DataFrame(data).lazy().unique(subset="g", keep="last", maintain_order=True).collect()
        assert_frame_equal(pl.from_arrow(result.to_arrow()), query.collect())
        self.assertIn("distinct {", ibex.DataFrame({"x": [1, 1, 2]}).lazy().unique().explain())
        with self.assertRaises(NotImplementedError):
            ibex.DataFrame(data).lazy().unique(subset=[])
        self.equal(pl.LazyFrame(data).unique(keep="first", maintain_order=True).head(1))



class RowFunctionTests(unittest.TestCase):
    """coalesce, log, clip, horizontal min/max/sum, month/day and frame-wide
    cum_sum/shift/diff/rank, against Polars on nulls, NaN and infinities."""

    def setUp(self):
        self.engine = IbexEngine()
        nan, inf = float("nan"), float("inf")
        self.frame = pl.LazyFrame({
            "x": [1.5, None, -2.0, 0.0, nan, 5.0, None, inf, -inf, nan, 0.25],
            "y": [None, 3.0, -5.0, 1.0, 2.0, nan, None, 1.0, nan, None, 2.0],
            "z": [7.0, None, nan, -1.0, None, nan, None, 0.5, 3.0, nan, None],
            "i": [3, None, -7, 0, 2, 9, None, 1, -1, 4, 6],
            "j": [1, 4, None, 0, 5, 2, None, -3, 8, None, 6],
            "k": pl.Series([3, None, -7, 0, 2, 9, None, 1, -1, 4, 6], dtype=pl.Int32),
            "g": [1, 1, 2, 2, 3, 3, 1, 2, 3, 1, 2],
            "d": [date(2024, 2, 29), None, date(1999, 12, 31), date(1970, 1, 1), date(2000, 3, 1), None,
                  date(2024, 1, 31), date(1960, 7, 4), date(2100, 12, 1), date(2024, 6, 15), date(2024, 11, 30)],
        })

    def check(self, expression, *, grouped=True, exact=True):
        queries = [self.frame.select(expression.alias("r"))]
        if grouped:
            queries.append(self.frame.group_by("g").agg(expression.alias("r").sum()).sort("g"))
        for query in queries:
            # The vectorized native log may differ from Polars' in the last bit.
            assert_frame_equal(query.collect(engine=self.engine), query.collect(),
                               check_exact=exact, rel_tol=1e-15, abs_tol=0)

    def test_coalesce(self):
        self.check(pl.coalesce("x", "y"))
        self.check(pl.coalesce("x", "y", pl.lit(0.0)))
        self.check(pl.coalesce("i", "j"))

    def test_log(self):
        for expression in (pl.col("x").log(), pl.col("i").log(), pl.col("x").log(2),
                           pl.col("x").log10(), pl.col("y").log(3.5)):
            self.check(expression, exact=False)

    def test_clip(self):
        # NaN stays NaN although native comparisons order it above every number.
        self.check(pl.col("x").clip(-1, 1))
        self.check(pl.col("x").clip(lower_bound=0))
        self.check(pl.col("x").clip(upper_bound=0.5))
        self.check(pl.col("i").clip(0, 5))
        self.check(pl.col("i").clip(0.5, 5.5))
        # Column bounds: a null bound does not clip, a NaN bound is ignored,
        # and each bound is tested against the original value, lower first
        # (rows here have a lower bound above the upper).
        self.check(pl.col("x").clip("y", "z"))
        self.check(pl.col("x").clip(lower_bound="y"))
        self.check(pl.col("x").clip(upper_bound="z"))
        self.check(pl.col("x").clip("z", 1.0))
        self.check(pl.col("i").clip("j", 4))

    def test_horizontal(self):
        # min/max skip nulls and NaNs; NaN only when nothing else is left.
        for columns in (("x", "y"), ("x", "y", "z"), ("i", "j"), ("x", "i")):
            self.check(pl.min_horizontal(*columns))
            self.check(pl.max_horizontal(*columns))
        # sum treats null as zero (all-null rows sum to 0) and keeps NaN.
        for columns in (("x", "y"), ("x", "y", "z"), ("i", "j")):
            self.check(pl.sum_horizontal(*columns))
        self.check(pl.sum_horizontal("x", "y", ignore_nulls=False))

    def test_month_and_day(self):
        for expression in (pl.col("d").dt.month(), pl.col("d").dt.day(), pl.col("d").dt.year()):
            self.check(expression)

    def test_window_functions_over_the_whole_frame(self):
        for expression in (pl.col("i").cum_sum(), pl.col("x").cum_sum(), pl.col("x").shift(2),
                           pl.col("i").shift(-1), pl.col("k").diff(), pl.col("k").diff(2),
                           pl.col("y").rank(), pl.col("i").rank("dense", descending=True)):
            self.check(expression, grouped=False)


class FilterThenCountTests(unittest.TestCase):
    """Polars rewrites filter(p).select(len()) into p.sum(); a reduction in p
    then sits inside another reduction and is computed first."""

    def setUp(self):
        self.engine = IbexEngine()
        rng = random.Random(5)
        self.frame = pl.LazyFrame({
            "y": [None if k % 9 == 0 else rng.gauss(0, 1) for k in range(300)],
            "i": [rng.randrange(-9, 9) for _ in range(300)],
            "g": [rng.randrange(5) for _ in range(300)],
        })

    def test_counts_match_polars(self):
        y, i = pl.col("y"), pl.col("i")
        for query in (
            self.frame.filter(y > y.mean()).select(pl.len()),
            self.frame.filter(y >= y.median()).select(pl.len()),
            self.frame.filter(y > y.quantile(0.9)).select(pl.len()),
            self.frame.filter(i == i.min()).select(pl.len()),
            self.frame.filter((y > y.mean()) & (i < i.mean())).select(pl.len()),
            self.frame.filter(y > y.median()).select(pl.len(), i.sum()),
            self.frame.filter(y > y.mean()).group_by("g").agg(pl.len()).sort("g"),
        ):
            assert_frame_equal(query.collect(engine=self.engine), query.collect(), check_exact=True)

    def test_deeper_or_grouped_nesting_is_refused(self):
        # Refused before running, not failed during it.
        y = pl.col("y")
        for query in (self.frame.group_by("g").agg((y > y.mean()).sum()),
                      self.frame.select((y > (y - y.min()).mean()).sum())):
            with self.assertRaises(NotImplementedError):
                query.collect(engine=self.engine)


class EmptyColumnNameTests(unittest.TestCase):
    def test_refused_before_running(self):
        engine = IbexEngine()
        for query in (pl.LazyFrame({"": [1, 2]}).select(pl.col("")),
                      pl.LazyFrame({"a": [1, 2]}).select(pl.col("a").alias("")),
                      pl.LazyFrame({"a": [1, 2]}).with_columns(pl.col("a").alias(""))):
            with self.assertRaisesRegex(NotImplementedError, "empty column names"):
                query.collect(engine=engine)


class OutOfRangeLiteralTests(unittest.TestCase):
    def test_simplified_year_bounds_are_refused_before_running(self):
        # Polars rewrites dt.year() < 2020 to an is_between whose lower bound,
        # year -262143, its visitor cannot convert to a Python datetime.
        engine = IbexEngine()
        frame = pl.DataFrame({"x": [datetime(1970, 1, 1), datetime(2020, 1, 1), None]}).with_columns(
            pl.col("x").cast(pl.Datetime("us"))).lazy()
        for query in (frame.filter(pl.col("x").dt.year() < 2020),
                      frame.filter(pl.col("x").dt.year() >= 2020)):
            with self.assertRaisesRegex(NotImplementedError, "cannot show to other engines"):
                query.collect(engine=engine)


class MembershipAndBooleanTests(unittest.TestCase):
    """is_in with long or imploded haystacks, cast(pl.Boolean), any() and all()."""

    def setUp(self):
        self.engine = IbexEngine()
        rng = random.Random(4)
        nan = float("nan")
        self.frame = pl.DataFrame({
            "x": [None if k % 19 == 0 else rng.randrange(5000) for k in range(3000)],
            "x32": pl.Series([rng.randrange(5000) for _ in range(3000)], dtype=pl.Int32),
            "s": [None if k % 23 == 0 else f"k{rng.randrange(3000)}" for k in range(3000)],
            "c": pl.Series([f"c{k % 300}" for k in range(3000)], dtype=pl.Categorical),
            "f": [nan if k % 17 == 0 else float(rng.randrange(500)) for k in range(3000)],
            "i8": pl.Series([None if k % 7 == 0 else k % 5 - 2 for k in range(3000)], dtype=pl.Int8),
            "b": [None if k % 11 == 0 else k % 3 == 0 for k in range(3000)],
            "g": [k % 4 for k in range(3000)],
        }).lazy()

    def check(self, expression):
        for query in (self.frame.select(expression.alias("r")), self.frame.filter(expression).select(pl.len()),
                      self.frame.group_by("g").agg(expression.alias("r").sum()).sort("g")):
            assert_frame_equal(query.collect(engine=self.engine), query.collect())

    def test_is_in_long_and_imploded_haystacks(self):
        long = list(range(0, 5000, 3))
        self.check(pl.col("x").is_in(long))
        self.check(pl.col("x").is_in(long + [None], nulls_equal=True))
        self.check(pl.col("x").is_in(pl.Series(long).implode()))
        for choices in ([1, None], [1], [], [None]):
            rhs = pl.Series(choices, dtype=pl.Int64).implode()
            self.check(pl.col("x").is_in(rhs, nulls_equal=True))
        self.check(pl.col("x32").is_in(long))
        self.check(pl.col("s").is_in([f"k{i}" for i in range(0, 3000, 5)]))
        self.check(pl.col("c").is_in([f"c{i}" for i in range(0, 300, 4)]))
        self.check(pl.col("f").is_in([float(i) for i in range(200)] + [float("nan")]))
        self.check(~pl.col("x").is_in(long))

    def test_whole_column_membership(self):
        for dtype in (pl.Int64, pl.String, pl.Float64):
            x = pl.Series("x", [2, 1, None, 2, 3]).cast(dtype)
            y = pl.Series("y", [3, None, 2, 2, 3]).cast(dtype)
            if dtype == pl.Float64:
                x[0] = y[0] = float("nan")
            data = pl.DataFrame([x, y]).lazy().with_columns(_ibex_member=pl.col("x"))
            for frame in (data, data.filter(pl.col("x").is_not_null()), data.head(0)):
                for nulls_equal in (True, False):
                    expr = pl.col("x").is_in(pl.col("y").implode(), nulls_equal=nulls_equal)
                    for query in (frame.select(result=expr), frame.filter(expr)):
                        assert_frame_equal(query.collect(engine=self.engine), query.collect())

    def test_exact_temporal_and_decimal_members(self):
        for dtype in (pl.Time, pl.Datetime("ns", "UTC"), pl.Duration("ns"), pl.Decimal(18, 3)):
            values = pl.Series("v", [None, 1, 2, 1001]).cast(dtype)
            frame = values.to_frame().lazy()
            for nulls_equal in (True, False):
                query = frame.select(pl.col("v").is_in(values.gather([0, 2]).implode(), nulls_equal=nulls_equal))
                assert_frame_equal(query.collect(engine=self.engine), query.collect())

    def test_bulk_membership_key_types(self):
        for dtype, keys, needles in (
            (pl.Categorical, [f"k{i}" for i in range(16384)], ["k1", None, "outside"]),
            (pl.String, [f"s{i}" for i in range(16384)], [None, "s4095", "s16384"]),
            (pl.Float64, [float(i) for i in range(16384)] + [float("nan")], [-0., float("nan"), None, -1.]),
            (pl.Date, [date(2000, 1, 1) + timedelta(days=i) for i in range(16384)], [date(2001, 2, 1), None]),
        ):
            frame = pl.Series("v", needles, dtype=dtype).to_frame().lazy()
            for nulls_equal in (True, False):
                query = frame.select(pl.col("v").is_in(keys + [None], nulls_equal=nulls_equal))
                self.assertIn("_in(" if dtype == pl.Float64 else "is_in(", self.engine.explain(query))
                self.assertLess(len(self.engine.explain(query)), 1000)
                assert_frame_equal(query.collect(engine=self.engine), query.collect())

    def test_membership_list_of_every_storage_width(self):
        integers = (pl.Int8, pl.Int16, pl.Int32, pl.Int64, pl.UInt8, pl.UInt16, pl.UInt32)
        for types, values in ((integers, [1, 2, None, 100, 2]),
                              ((pl.Float32, pl.Float64), [0.1, 1.0, None, float("nan")]),
                              ((pl.String, pl.Categorical), ["a", "", None, "b"])):
            for column in types:
                frame = pl.Series("v", values, dtype=column).to_frame().lazy()
                for listed in types:
                    for keys in (pl.Series(values, dtype=listed)[1:], pl.Series(values, dtype=listed)[1:2]):
                        # Polars exposes a Series only of the column's own type.
                        for haystack in ([keys.to_list()] + [keys.implode()] * (listed == column)):
                            query = frame.select(pl.col("v").is_in(haystack))
                            try:
                                expected = query.collect()
                            except pl.exceptions.PolarsError:
                                continue  # Polars does not compare the two types.
                            with self.subTest(column=column, listed=listed):
                                assert_frame_equal(query.collect(engine=self.engine), expected)

    def test_membership_list_has_no_length_limit(self):
        numbers = range(0, 200_000, 2)
        for column, values in (("x", list(numbers)), ("f", [float(v) for v in numbers] + [float("nan")]),
                               ("s", [f"k{v}" for v in numbers])):
            self.check(pl.col(column).is_in(values))
            self.check(pl.col(column).is_in(pl.Series(values + [None], strict=False).implode(), nulls_equal=True))

    def test_bulk_membership_multiple_sets(self):
        values = list(range(0, 40000, 2))
        left = pl.col("x").is_in(values)
        right = pl.col("x").is_in(values[1:])
        query = self.frame.select(left=left, right=right)
        source = self.engine.explain(query)
        self.assertLess(len(source), 1000)
        assert_frame_equal(query.collect(engine=self.engine), query.collect())
        window = self.frame.select(matches=left.sum().over("g"))
        assert_frame_equal(window.collect(engine=self.engine), window.collect())

    def test_cast_to_boolean(self):
        # A number is true when not zero: NaN true, null stays null.
        for column in ("x", "x32", "f", "i8", "b"):
            for strict in (True, False):
                self.check(pl.col(column).cast(pl.Boolean, strict=strict))

    def test_any_and_all(self):
        for expression in (pl.col("b").any(), pl.col("b").all(), pl.col("x").cast(pl.Boolean).any(),
                           pl.col("f").cast(pl.Boolean).all(), (pl.col("x") > 10).all()):
            for query in (self.frame.select(expression), self.frame.group_by("g").agg(expression).sort("g"),
                          self.frame.clear().select(expression)):
                assert_frame_equal(query.collect(engine=self.engine), query.collect())
        for values in ([], [None], [False, None], [True, None], [True, False, None], [False], [True]):
            frame = pl.LazyFrame({"b": pl.Series(values, dtype=pl.Boolean), "g": [1] * len(values)},
                                 schema_overrides={"g": pl.Int64})
            x = pl.col("b")
            reductions = [x.any(ignore_nulls=False).alias("any"), x.all(ignore_nulls=False).alias("all")]
            for query in (frame.select(reductions), frame.group_by("g").agg(reductions),
                          frame.select([expr.over("g") for expr in reductions])):
                assert_frame_equal(query.collect(engine=self.engine), query.collect())


class FloorDivisionTests(unittest.TestCase):
    """Polars' // and %: floor semantics, null for an integer zero divisor."""

    def setUp(self):
        self.engine = IbexEngine()
        low, high = -2**63, 2**63 - 1
        rng = random.Random(9)
        ints = [7, -7, 7, -7, 0, 5, None, low, low, high, 3, -1] + [rng.randrange(-10**12, 10**12) for _ in range(60)]
        divisors = [3, 3, -3, -3, 3, 0, 3, -1, 1, 2, None, 7] + [rng.randrange(-50, 50) for _ in range(60)]
        nan, inf = float("nan"), float("inf")
        floats = [-0.0, 0.0, 5.0, -5.0, inf, nan, 1e300, -7.5, 7.5, 1.0, 2.0, 3.0] + [rng.gauss(0, 1e6) for _ in range(60)]
        float_divisors = [2.0, -2.0, inf, inf, 2.0, 2.0, 3.0, 2.0, -2.0, 0.0, -0.0, 7.0] + [rng.gauss(0, 10) for _ in range(60)]
        self.frame = pl.DataFrame({
            "a": pl.Series(ints, dtype=pl.Int64), "b": pl.Series(divisors, dtype=pl.Int64),
            "x": floats, "y": float_divisors,
            "a32": pl.Series([v if v is None or -2**31 <= v < 2**31 else 0 for v in ints], dtype=pl.Int32),
            "a8": pl.Series([None if v is None else v % 200 - 100 for v in ints], dtype=pl.Int8),
            "g": [k % 4 for k in range(72)],
        }).lazy()

    def test_matches_polars(self):
        a, b, x, y = pl.col("a"), pl.col("b"), pl.col("x"), pl.col("y")
        for expression in (a // b, a % b, a // 7, a % -3, 100 // b, a // 0, a % 0, x // y, x % y,
                           a // 2.5, x % b, pl.col("a32") // b, pl.col("a32") % 5,
                           pl.col("a8") // b, pl.col("a8") % -3, pl.col("a8") // -1,
                           (a * 1000) // 1_000_000_000):
            for query in (self.frame.select(expression.alias("r")),
                          self.frame.filter(expression > 0).select(pl.len())):
                assert_frame_equal(query.collect(engine=self.engine), query.collect(), check_exact=True)
            grouped = self.frame.group_by("g").agg(expression.alias("r").sum()).sort("g")
            # Float sums may differ in the last bit: addition order is not fixed.
            assert_frame_equal(grouped.collect(engine=self.engine), grouped.collect(), rel_tol=1e-15)


class EmptyProjectionTests(unittest.TestCase):
    """Counting rows when projection pushdown leaves no column to read."""

    def setUp(self):
        self.engine = IbexEngine()

    def test_row_counts_over_a_parquet_scan(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "t.parquet")
            pl.DataFrame({"x": [1.0, -2.0, 3.0, None], "g": [1, 1, 2, 2]}).write_parquet(path)
            scan = pl.scan_parquet(path)
            for query in (scan.select(pl.len()), scan.filter(pl.col("x") > 0).select(pl.len()),
                          scan.filter(pl.col("x").is_null()).select(pl.len().alias("n")),
                          scan.filter(pl.col("x") > 100).select(pl.len()), scan.head(2).select(pl.len()),
                          scan.with_row_index().select(pl.len())):
                assert_frame_equal(query.collect(engine=self.engine), query.collect())

    def test_group_by_with_nothing_to_aggregate_is_its_distinct_keys(self):
        frame = pl.LazyFrame({"a": [True, False, True, None], "b": [3, 1, 3, 2]})
        for maintain_order in (False, True):
            for query in (frame.group_by("a", maintain_order=maintain_order).agg(pl.all().exclude("a", "b").any()),
                          frame.group_by("a", "b", maintain_order=maintain_order).agg(pl.all().exclude("a", "b").max())):
                assert_frame_equal(query.collect(engine=self.engine), query.collect(),
                                   check_row_order=maintain_order)

    def test_parquet_file_with_an_unreadable_column_is_refused(self):
        # The reader cannot open such a file even when no query reads that column.
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "nested.parquet")
            pl.DataFrame({"a": [1, 2], "s": [{"x": 1}, None]}).write_parquet(path)
            for query in (pl.scan_parquet(path).select("a"), pl.scan_parquet(path).select(pl.len())):
                with self.assertRaisesRegex(NotImplementedError, "Struct column"):
                    query.collect(engine=self.engine)


class SurveyMidQueryFailureTests(unittest.TestCase):
    """Queries the upstream-suite survey saw fail during execution; each now
    matches Polars or is refused before running."""

    def setUp(self):
        self.engine = IbexEngine()

    def check(self, query, **kwargs):
        assert_frame_equal(query.collect(engine=self.engine), query.collect(), **kwargs)

    def test_join_with_a_promoted_equality_key(self):
        # filter(b == a) on a join output becomes an extra, aliased key pair;
        # the aliased column itself stays in the output.
        left = pl.LazyFrame({"k": [1, 1, 2, 2, 3, 4], "a": [10, 20, 30, 40, 50, 60]})
        right = pl.LazyFrame({"k": [1, 2, 2, 3, 5], "b": [15, 25, 45, 5, 99]})
        self.check(left.join(right, on="k").filter(pl.col("b") == pl.col("a")), check_row_order=False)
        same = pl.LazyFrame({"k": [1, 1, 2], "a": [10, 99, 30]})
        self.check(left.join(same, on="k").filter(pl.col("a") == pl.col("a_right")),
                   check_row_order=False)

    def test_full_join_coalesces_string_keys_of_either_storage(self):
        # The probe's repetitive keys are dictionary encoded on import, the
        # dimension's unique ones are not.
        probe = pl.LazyFrame({"k": [str(i % 20) for i in range(200)], "a": list(range(200))})
        dim = pl.LazyFrame({"k": [str(i) for i in range(25)], "d": [f"d{i}" for i in range(25)]})
        self.check(probe.join(dim, on="k", how="full", coalesce=True), check_row_order=False)

    def test_concat_of_categorical_and_plain_strings(self):
        repetitive = pl.LazyFrame({"s": ["a", "b"] * 500, "v": list(range(1000))})
        unique = pl.LazyFrame({"s": [f"u{i}" for i in range(50)] + [None], "v": list(range(51))})
        self.check(pl.concat([repetitive, unique]))
        self.check(pl.concat([unique, repetitive]))

    def test_sql_filter_clause_windows_and_null_tests(self):
        frame = pl.DataFrame({"grp": [1, 1, 2, 2, 3], "x": [1, None, 3, 4, 7],
                              "y": [True, False, True, True, False]})
        for aggregate in ("COUNT(*)", "COUNT(x)", "MIN(x)", "MAX(x)", "AVG(x)"):
            self.check(frame.lazy().sql(
                f"SELECT {aggregate} FILTER (WHERE y) OVER (PARTITION BY grp) AS a FROM self"))
        self.check(pl.DataFrame({"g": [1, 2, 2]}).lazy().sql(
            "SELECT APPROX_COUNT_DISTINCT(NULL) AS a FROM self"))

    def test_column_names_polars_reads_as_selectors(self):
        # Converting the result must not treat "*" or "^x$" as a selector.
        frame = pl.DataFrame({"x": [2, 1, 3], "g": [1, 1, 2]})
        self.check(pl.SQLContext(t=frame).execute('SELECT DISTINCT g AS "*", 1 AS y FROM t ORDER BY 1'))

    def test_errors_match_polars_or_are_refused_up_front(self):
        frame = pl.LazyFrame({"p": [True, None], "a": [1, 2]})
        with self.assertRaises(pl.exceptions.SchemaError):
            frame.select(pl.when(pl.col("a")).then(pl.col("p")).otherwise(pl.col("p"))).collect(
                engine=self.engine)
        with self.assertRaises(NotImplementedError):
            frame.select(~pl.col("a")).collect(engine=self.engine)
        sink = pl.LazyFrame({"a": [1, 2]}).sink_parquet(io.BytesIO(), lazy=True)
        with self.assertRaises(NotImplementedError):
            sink.collect(engine=self.engine)

    def test_parquet_scan_without_cloud_options(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "d=2026-01-01", "data.parquet")
            os.makedirs(os.path.dirname(path))
            pl.DataFrame({"a": [1]}).write_parquet(path)
            self.check(pl.SQLContext().execute(
                f"SELECT * FROM read_parquet('{path}', hive_partitioning => false)"))

    def test_encrypted_parquet_columns_raise_compute_error(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "secret.parquet")
            pl.DataFrame({"id": [1, 2], "a": [3, 4]}).write_parquet(
                path, encryption=pl.ParquetEncryptionProperties(
                    footer_key=b"0123456789012345", plaintext_footer=True))
            with self.assertRaises(pl.exceptions.ComputeError):
                pl.scan_parquet(path).select("a").collect(engine=self.engine)


class ConditionsOverReductionsTests(unittest.TestCase):
    """when/then/otherwise over reductions, as Polars hands it over with
    expression simplification off (upstream test_count_guarded_sum)."""

    def test_count_guarded_sum_without_simplification(self):
        engine = IbexEngine()
        v = pl.col("v")
        guarded = pl.when(v.count() > 0).then(v.sum()).otherwise(None)
        no_simplify = pl.QueryOptFlags(simplify_expression=False)
        for dtype in (pl.Int64, pl.Float64, pl.Int8):
            frame = pl.DataFrame({"g": [1, 1, 2, 2, 3], "v": [1, None, None, None, 0]}).with_columns(
                v.cast(dtype)).lazy()
            for query in (frame.select(guarded), frame.filter(pl.col("g") == 2).select(guarded),
                          # An empty frame still gives one row, holding null.
                          frame.clear().select(guarded), frame.group_by("g").agg(guarded)):
                assert_frame_equal(query.collect(engine=engine, optimizations=no_simplify),
                                   query.collect(optimizations=no_simplify), check_row_order=False)
            # A null test of a reduction, as in SQL HAVING MAX(v) IS NULL.
            for query in (frame.select(v.max().is_null()), frame.group_by("g").agg(v.max().is_null()),
                          frame.group_by("g").agg(v.max().is_not_null())):
                assert_frame_equal(query.collect(engine=engine), query.collect(), check_row_order=False)
            # Inside over() it is refused before running, not failed during it.
            with self.assertRaises(NotImplementedError):
                frame.select(guarded.over("g")).collect(engine=engine, optimizations=no_simplify)


class NumericQuantileTests(unittest.TestCase):
    """quantile on Int64/Float64 with every Polars interpolation method."""

    def setUp(self):
        self.engine = IbexEngine()
        nan, inf = float("nan"), float("inf")
        rng = random.Random(11)
        x = [rng.gauss(0, 100) for _ in range(400)]
        for i in range(0, 400, 17):
            x[i] = nan
        for i in range(3, 400, 41):
            x[i] = inf if i % 2 else -inf
        for i in range(5, 400, 9):
            x[i] = None
        groups = [rng.randrange(12) for _ in range(400)]
        self.frame = pl.LazyFrame({
            "g": groups,
            # Group 0 is all null; NaN counts as the largest value.
            "x": [None if g == 0 else v for g, v in zip(groups, x)],
            "i": [None if k % 7 == 0 else rng.randrange(-50, 50) for k in range(400)],
            "i32": pl.Series([rng.randrange(-50, 50) for _ in range(400)], dtype=pl.Int32),
        })

    def test_matches_polars(self):
        for method in ("nearest", "lower", "higher", "linear", "midpoint", "equiprobable"):
            for q in (0.0, 0.1, 0.25, 0.3, 0.5, 0.9, 1.0):
                for column in ("x", "i", "i32"):
                    expression = pl.col(column).quantile(q, method)
                    for query in (self.frame.group_by("g").agg(expression.alias("r")).sort("g"),
                                  self.frame.select(expression.alias("r")),
                                  self.frame.select(expression.over("g").alias("r"))):
                        assert_frame_equal(query.collect(engine=self.engine), query.collect(),
                                           check_exact=True)

    def test_linear_between_equal_infinities(self):
        # (-inf) + t * (-inf - -inf) would be NaN; Polars returns -inf.
        frame = pl.LazyFrame({"x": [-float("inf"), -float("inf"), 1.0]})
        for q in (0.1, 0.25):
            query = frame.select(pl.col("x").quantile(q, "linear"))
            self.assertEqual(query.collect(engine=self.engine).item(), query.collect().item())

    def test_float32_is_refused(self):
        frame = pl.LazyFrame({"x": pl.Series([1.0, 2.0], dtype=pl.Float32)})
        with self.assertRaises(NotImplementedError):
            frame.select(pl.col("x").quantile(0.5)).collect(engine=self.engine)


class UdfTests(unittest.TestCase):
    """ibex_polars.udf: Python functions run natively on IbexEngine (plan Slice 3.2)."""

    def setUp(self):
        import ibex_polars
        self.udf = ibex_polars.udf
        self.engine = IbexEngine()
        self.frame = pl.LazyFrame({
            "x": [-0.5, 0.25, None, 2.0],
            "s": pl.Series(["a", "bb", "ccc", "a"], dtype=pl.Categorical),
            "g": [1, 1, 2, 2],
        })

    @staticmethod
    def cap(x):
        return x.clip(0.0, 1.0)

    def test_matches_map_batches(self):
        calls = []

        def cap(x):
            calls.append(type(x))
            return self.cap(x)

        capped = self.udf(cap, pl.Float64, is_elementwise=True)
        length = self.udf(lambda s: s.str.len_chars().cast(pl.Int64), pl.Int64)
        query = self.frame.with_columns(capped(pl.col("x")).alias("c"), length("s").alias("n"))
        reference = self.frame.with_columns(
            pl.col("x").map_batches(self.cap, return_dtype=pl.Float64).alias("c"),
            pl.col("s").cast(pl.String).str.len_chars().cast(pl.Int64).alias("n"))
        assert_frame_equal(query.collect(engine=self.engine), reference.collect())
        # The function saw Polars Series, one call over the rows.
        self.assertEqual(calls, [pl.Series])

        # Inside over(): the grouped update reduces a column, so the UDF's
        # result is computed into one first.
        for reduction in ("sum", "mean", "max"):
            query = self.frame.select(
                getattr(capped("x"), reduction)().over("g").alias("w"), pl.col("g"))
            reference = self.frame.select(
                getattr(pl.col("x").clip(0.0, 1.0), reduction)().over("g").alias("w"), pl.col("g"))
            assert_frame_equal(query.collect(engine=self.engine), reference.collect())

        query = (self.frame.filter(capped(pl.col("x") * 2.0) > 0.4)
                 .group_by("g").agg(capped("x").sum().alias("t")).sort("g"))
        reference = (self.frame.filter(pl.col("x").mul(2.0).clip(0.0, 1.0) > 0.4)
                     .group_by("g").agg(pl.col("x").clip(0.0, 1.0).sum().alias("t")).sort("g"))
        assert_frame_equal(query.collect(engine=self.engine), reference.collect())

    def test_whole_column_by_default(self):
        """Not elementwise: one call over every row, as map_batches; refused per group."""
        calls = []

        def centered(x):
            calls.append(len(x))
            return x - x.mean()

        whole = self.udf(centered, pl.Float64)
        reference = pl.col("x").map_batches(centered, return_dtype=pl.Float64)
        for build in (lambda value: self.frame.with_columns(value.alias("c")),
                      # Polars keeps the filter above the UDF, so it sees every row.
                      lambda value: self.frame.with_columns(value.alias("c")).filter(pl.col("g") == 2)):
            calls.clear()
            assert_frame_equal(build(whole(pl.col("x"))).collect(engine=self.engine),
                               build(reference).collect())
            self.assertEqual(calls[0], 4)
        for query in (self.frame.group_by("g").agg(whole("x").sum()),
                      self.frame.select(whole("x").sum().over("g"))):
            with self.assertRaisesRegex(NotImplementedError, "per group"):
                query.collect(engine=self.engine)
        # The plugin expression carries the flag, so Polars' optimizer agrees.
        rowwise = self.udf(centered, pl.Float64, is_elementwise=True)
        flags = []
        for call in (whole, rowwise):
            visitor = self.frame.select(call("x"))._ldf.visit()
            flags.append(visitor.view_expression(visitor.view_current_node().expr[0].node)
                         .function_data[4])
        self.assertEqual(flags, [False, True])

    @unittest.skipIf((os.cpu_count() or 1) < 2, "needs two cores to split")
    def test_elementwise_calls_split_across_threads(self):
        import threading
        rows = 1_000_000
        frame = pl.LazyFrame({"x": pl.int_range(rows, eager=True).cast(pl.Float64)})
        for elementwise in (False, True):
            calls = []

            def double(x):
                calls.append((len(x), threading.get_ident()))
                return x * 2.0

            udf = self.udf(double, pl.Float64, is_elementwise=elementwise)
            out = frame.with_columns(udf("x").alias("y")).select(pl.col("y").sum())
            self.assertEqual(out.collect(engine=self.engine).item(), float(rows * (rows - 1)))
            self.assertEqual(sum(length for length, _ in calls), rows)
            if elementwise:
                self.assertGreater(len(calls), 1)
                self.assertGreater(len({thread for _, thread in calls}), 1)
            else:
                self.assertEqual(len(calls), 1)

    def test_a_udf_cannot_start_a_query(self):
        inner = self.frame.select(pl.col("x").sum())

        def nested(x):
            inner.collect(engine=self.engine)
            return x

        with self.assertRaisesRegex(RuntimeError, "cannot start inside"):
            self.frame.select(self.udf(nested, pl.Float64)("x")).collect(engine=self.engine)

    def test_result_types(self):
        day = self.udf(lambda x: pl.Series([date(2024, 1, 1)] * len(x)), pl.Date)
        flag = self.udf(lambda x: x.is_null(), pl.Boolean)
        out = self.frame.select(day("x").alias("d"), flag("x").alias("f")).collect(engine=self.engine)
        self.assertEqual(out.schema, pl.Schema({"d": pl.Date, "f": pl.Boolean}))
        self.assertEqual(out["f"].to_list(), [False, False, True, False])
        with self.assertRaises(TypeError):
            self.udf(self.cap, pl.Int8)
        # A Polars String Series converts to Arrow large_string.
        lower = self.udf(lambda s: s.str.to_lowercase(), pl.String)
        upper = pl.LazyFrame({"s": ["A", None, "Bc"]})
        self.assertEqual(upper.select(lower("s")).collect(engine=self.engine)["s"].to_list(),
                         ["a", None, "bc"])

    def test_temporal_arguments_are_refused(self):
        # Kept as Int64 nanoseconds inside the engine: refused, not passed as integers.
        frame = pl.LazyFrame({"t": [datetime(2024, 1, 1)], "d": [timedelta(days=1)]})
        echo = self.udf(lambda x: pl.Series([1.0] * len(x)), pl.Float64)
        for column in ("t", "d"):
            with self.assertRaisesRegex(NotImplementedError, "argument of type"):
                frame.select(echo(column)).collect(engine=self.engine)

    def test_only_on_ibex_engine(self):
        capped = self.udf(self.cap, pl.Float64)
        with self.assertRaisesRegex(pl.exceptions.ComputeError, "run only on IbexEngine"):
            self.frame.select(capped("x")).collect()

    def test_exception_is_raised_as_itself(self):
        def fail(x):
            raise ZeroDivisionError("on purpose")

        with self.assertRaises(ZeroDivisionError):
            self.frame.select(self.udf(fail, pl.Float64)("x")).collect(engine=self.engine)

    def test_plugin_abi_self_test(self):
        from ibex_polars import _udf as polars_udf
        # This Polars carries the expressions as built.
        self.assertIsNone(polars_udf.plugin_abi_problem())
        # A Polars that cannot load or resolve the plugin is caught before any
        # UDF is built, with the cause and the supported version named.
        polars_udf.check_plugin_abi.cache_clear()
        try:
            with patch.object(polars_udf, "plugin_path", lambda: polars_udf.__file__):
                self.assertIn("cannot resolve the plugin expression",
                              polars_udf.plugin_abi_problem())
                with self.assertRaisesRegex(RuntimeError, "built against Polars 2.2.0"):
                    polars_udf.check_plugin_abi()
                with self.assertRaisesRegex(RuntimeError, "cannot work with Polars"):
                    self.udf(self.cap, pl.Float64)
        finally:
            polars_udf.check_plugin_abi.cache_clear()
        polars_udf.check_plugin_abi()

    def test_plans_from_another_process_are_refused(self):
        from ibex import _udf
        from ibex_polars._udf import udf_from_plugin
        capped = self.udf(self.cap, pl.Float64)
        data = self.frame.select(capped("x").alias("c")).serialize()
        # A serialized plan keeps the expression's id and this process's token.
        # Read back where the token differs, the id would name another function.
        with patch.object(_udf, "PROCESS_TOKEN", "another process"):
            restored = pl.LazyFrame.deserialize(io.BytesIO(data))
            with self.assertRaisesRegex(ValueError, "created in another process"):
                restored.collect(engine=IbexEngine())
        # An unknown id, and kwargs that would unpickle a class, are refused too.
        import pickle
        path = ibex_pyarrow.__file__
        unknown = pickle.dumps({"id": 10**9, "process": _udf.PROCESS_TOKEN})
        with self.assertRaisesRegex(ValueError, "unknown"):
            udf_from_plugin(("ffi_plugin", path, "ibex_udf_float64", unknown, True))
        hostile = pickle.dumps({"id": 1, "process": _udf.PROCESS_TOKEN, "x": Path("/")})
        with self.assertRaisesRegex(ValueError, "unreadable"):
            udf_from_plugin(("ffi_plugin", path, "ibex_udf_float64", hostile, True))
        # Another library's plugin is not ours.
        self.assertIsNone(udf_from_plugin(("ffi_plugin", "/elsewhere.so", "ibex_udf_float64",
                                           unknown, True)))

    def test_a_library_inside_the_environment(self):
        # An installed wheel: Polars shortens a plugin path under sys.prefix to
        # a relative one, which resolves against the current directory.
        from ibex_polars import _udf as polars_udf
        inside = os.path.dirname(os.path.realpath(polars_udf.plugin_path()))
        polars_udf.check_plugin_abi.cache_clear()
        try:
            with patch.object(sys, "prefix", inside):
                double = self.udf(lambda x: x * 2, pl.Float64)
                out = pl.LazyFrame({"x": [1.5, None]}).select(double("x")).collect(engine=self.engine)
        finally:
            polars_udf.check_plugin_abi.cache_clear()
        self.assertEqual(out["x"].to_list(), [3.0, None])


if __name__ == "__main__":
    unittest.main()
