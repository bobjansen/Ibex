# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Temporal storage, precision, range and public dtype checks."""

from datetime import datetime, time, timedelta, timezone
import os
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import polars as pl
from polars.testing import assert_frame_equal
import pyarrow as pa
import pyarrow.parquet as pq

import ibex_pyarrow
from ibex_polars import IbexEngine


class TemporalTests(unittest.TestCase):
    def equal(self, query):
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            assert_frame_equal(query.collect(engine=IbexEngine(), optimizations=flags),
                               query.collect(optimizations=flags), rel_tol=1e-12)

    def check_type(self, dtype):
        frame = pl.LazyFrame({"x": pl.Series([-2, -1, 0, 1, 2, None], dtype=dtype),
                              "y": pl.Series([-1, -1, 0, 2, 1, None], dtype=dtype),
                              "g": ["a", "a", "b", "b", "c", "c"]})
        self.equal(frame)
        self.equal(frame.select(pl.col("x").alias("renamed")))
        for operator in ("__eq__", "__ne__", "__lt__", "__le__", "__gt__", "__ge__"):
            self.equal(frame.select(getattr(pl.col("x"), operator)(pl.col("y")).alias("comparison")))
            self.equal(frame.filter(getattr(pl.col("x"), operator)(pl.col("y"))))
        self.equal(frame.filter(pl.col("x").is_null()))
        self.equal(frame.sort("x", nulls_last=True))
        self.equal(frame.sort("x", descending=True, nulls_last=False))
        self.equal(frame.group_by("x", maintain_order=True).agg(pl.len()))
        self.equal(frame.select(lo=pl.col("x").min(), hi=pl.col("x").max()))
        self.equal(frame.group_by("g", maintain_order=True).agg(lo=pl.col("x").min(), hi=pl.col("x").max()))
        engine = IbexEngine().prepare(frame)
        _, bindings, *_ = engine._prepare(frame, pl.QueryOptFlags())
        native = ibex_pyarrow.execute_pipeline("input;", tables={"input": bindings["_ibex_input"]})
        self.assertEqual(native.schema.field("x").type, pa.int64())

    def test_time_of_day(self):
        ticks = [0, 1, 2, 43_200_000_000_001, 86_399_999_999_999, None]
        frame = pl.LazyFrame({"x": pl.Series(ticks, dtype=pl.Time),
                              "y": pl.Series(ticks[::-1], dtype=pl.Time)})
        self.equal(frame)
        self.equal(frame.select(pl.col("x").cast(pl.Int64)))
        self.equal(frame.select((pl.col("x") - pl.col("y")).alias("elapsed")))
        self.equal(frame.select(pl.col("x").max().dt.hour()))
        self.equal(frame.filter(pl.col("x") < pl.col("y")).sort("x", descending=True))
        self.equal(frame.select(lo=pl.col("x").min(), hi=pl.col("x").max()))
        self.equal(frame.group_by("x", maintain_order=True).agg(pl.len()))
        self.equal(frame.with_columns(pl.lit(None).cast(pl.Time).alias("x")))

    def test_clock_filter_with_exact_literal_ticks(self):
        frame = pl.LazyFrame({"x": pl.Series([1, 2, 34_200_000_000_000, None], dtype=pl.Time)})
        for cutoff in (pl.lit(time(9, 30)), pl.lit(2).cast(pl.Time)):
            query = frame.filter(pl.col("x").to_physical() >= cutoff.cast(pl.Int64))
            self.equal(query)
        with self.assertRaisesRegex(NotImplementedError, "Time literal precision"):
            frame.filter(pl.col("x") >= pl.lit(2).cast(pl.Time)).collect(engine=IbexEngine())

    def test_clock_components(self):
        day = 86_400_000_000_000
        values = [0, 1, 3_600_000_000_000 - 1, day - 1, None]
        for dtype in (pl.Time, pl.Datetime("ns"), pl.Datetime("ns", "UTC")):
            ticks = values if dtype == pl.Time else [-day - 1, -1, *values, day + 1]
            x = pl.col("x")
            frame = pl.LazyFrame({"x": pl.Series(ticks, dtype=dtype)})
            self.equal(frame.select(clock=x.dt.time(), hour=x.dt.hour(), minute=x.dt.minute(),
                                   sec=x.dt.second(), ms=x.dt.millisecond(), us=x.dt.microsecond(),
                                   ns=x.dt.nanosecond(), physical=x.dt.time().to_physical()))
            self.equal(frame.filter(x.dt.hour() >= 1))
            self.equal(frame.select(x.cast(pl.Time)))

    def test_timestamps_all_units_and_timezones(self):
        for unit in ("ms", "us", "ns"):
            for zone in (None, "UTC", "Europe/Amsterdam"):
                with self.subTest(unit=unit, zone=zone):
                    self.check_type(pl.Datetime(unit, zone))

    def test_durations_all_units(self):
        for unit in ("ms", "us", "ns"):
            with self.subTest(unit=unit):
                self.check_type(pl.Duration(unit))
                frame = pl.LazyFrame({"d": pl.Series([-2, 1, 3, None], dtype=pl.Duration(unit))})
                self.equal(frame.select(pl.col("d").sum()))
                self.equal(frame.filter(pl.col("d") > timedelta(0)))

    def test_empty_and_all_null_temporals(self):
        for dtype in (pl.Datetime("ns"), pl.Datetime("us", "UTC"), pl.Duration("us")):
            for values in ([], [None, None]):
                frame = pl.LazyFrame({"x": pl.Series(values, dtype=dtype)})
                self.equal(frame)
                self.equal(frame.select(lo=pl.col("x").min(), hi=pl.col("x").max()))

    def test_precise_nanoseconds_and_mixed_units(self):
        for kind in (pl.Datetime, pl.Duration):
            frame = pl.LazyFrame({"n": pl.Series([-1001, -1, 0, 1, 1001, None], dtype=kind("ns")),
                                  "u": pl.Series([-1, -1, 0, 0, 1, None], dtype=kind("us"))})
            n, u = pl.col("n"), pl.col("u")
            self.equal(frame.select(gt=n > u, eq=n == u, reverse=u <= n, missing=n.eq_missing(u)))
            self.equal(frame.select(pl.col("u").cast(kind("ns"))))

    def test_mixed_unit_comparison_at_nanosecond_endpoints(self):
        for kind in (pl.Duration, lambda unit: pl.Datetime(unit, "Europe/Amsterdam")):
            frame = pl.LazyFrame({
                "n": pl.Series([-(2**63), 2**63 - 1, None, 1], dtype=kind("ns")),
                "u": pl.Series([-(2**63 // 1000), (2**63 - 1) // 1000, 0, None], dtype=kind("us")),
            })
            n, u = pl.col("n"), pl.col("u")
            self.equal(frame.select(lt=n < u, reverse=u == n, ne=n.ne_missing(u)))

    def test_elapsed_time_and_timestamp_offsets(self):
        for zone in (None, "America/New_York"):
            # The first two instants straddle the repeated hour at the end of DST.
            base = 1_730_613_600_000_000_000
            f = pl.LazyFrame({
                "t": pl.Series([base - 1, base, -1, None], dtype=pl.Datetime("ns", zone)),
                "s": pl.Series([base // 1000, base // 1000 - 1, 0, 0], dtype=pl.Datetime("us", zone)),
                "d": pl.Series([1001, -1001, -1, None], dtype=pl.Duration("ns")),
                "u": pl.Series([1, 1, -1, 0], dtype=pl.Duration("us")),
            })
            t, s, d, u = (pl.col(k) for k in ("t", "s", "d", "u"))
            self.equal(f.select(elapsed=t - s, offset=s + d, reversed=d + s, prior=t - u,
                                delta=d - u, total=u + d))
            self.equal(f.filter((t - s) < timedelta(0)))
            self.equal(f.select(lag=t - s.cast(pl.Datetime("ns", zone)),
                                milliseconds=t + u.cast(pl.Duration("ms"))))

    def test_duration_scaling_and_ratios(self):
        d, u, i, v = (pl.col(k) for k in ("d", "u", "i", "v"))
        f = pl.LazyFrame({
            "d": pl.Series([-5001, 5, 0, 1, -1, 9, None], dtype=pl.Duration("ns")),
            "u": pl.Series([1, 0, 0, 1, 1, None, 2], dtype=pl.Duration("us")),
            "i": [2, -2, 0, 0, -1, 1, None],
            "v": [2.5, -2.5, 0.0, float("inf"), float("nan"), None, 2.0],
        })
        self.equal(f.select(product=i * d, scaled=d * v, quotient=d / i, fractional=d / v,
                            ratio=d / u, reverse=u / d))

    def test_scalar_duration_division_rounding(self):
        # Direct division and multiplication by the rounded reciprocal can
        # differ by a tick. Polars can take either path depending on batching.
        ticks = -8_972_494_100_769_473
        frame = pl.LazyFrame({"d": pl.Series([ticks, ticks + 1], dtype=pl.Duration("ns")),
                              "factor": [1.1, 1.1]})
        d = pl.col("d")
        self.equal(frame.select(d / pl.col("factor")))
        with self.assertRaisesRegex(NotImplementedError, "batch rounding"):
            frame.select(d / 1.1).collect(engine=IbexEngine())
        self.equal(frame.select(d / pl.lit(2).cast(pl.Duration("ns"))))

    def test_temporal_arithmetic_endpoints(self):
        for unit in ("ns", "us"):
            scale = 1 if unit == "ns" else 1000
            limit = (2**63 - 1) // scale
            f = pl.LazyFrame({"t": pl.Series([limit, -limit], dtype=pl.Datetime(unit)),
                              "d": pl.Series([1, -2], dtype=pl.Duration(unit))})
            q = f.select(pl.col("t") + pl.col("d"))
            if unit == "ns":
                self.equal(q)
            else:
                with self.assertRaisesRegex(NotImplementedError, "Int64 nanosecond range"):
                    q.collect(engine=IbexEngine())

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_minute_bars_from_parquet(self):
        # Distinct instants on either side of the repeated hour in New York.
        transition = 1_730_613_600_000_000_000
        ticks = [transition + n for n in (-1, -1, 0, 0, 1, 180_000_000_000)]
        trades = pl.DataFrame({
            "t": pl.Series(ticks, dtype=pl.Datetime("ns", "America/New_York")),
            "symbol": ["ZZ", "Q", "ZZ", "ZZ", "Q", "ZZ"],
            "price": [4.1, 8.0, None, 4.3, 8.2, 4.4],
        })
        with tempfile.TemporaryDirectory() as directory:
            files = [Path(directory) / f"trades-{n}.parquet" for n in range(2)]
            for path, part in zip(files, (trades.head(3), trades.tail(3))):
                part.write_parquet(path, row_group_size=1)
            p = pl.col("price")
            bars = pl.scan_parquet(files).group_by_dynamic("t", every="1m", group_by="symbol").agg(
                open=p.first(), high=p.max(), low=p.min(), close=p.last(), trades=pl.len())
            self.equal(bars)
            self.equal(bars.slice(1, 3))

    def test_tumbling_window_boundaries_and_labels(self):
        symbols = ["b", "aa", "a" * 256, None, "b" * 254, "b", "aa", "b"]
        for unit in ("ms", "us", "ns"):
            ticks = [-61, -60, -3, -2, -1, 0, 1, 120]
            frame = pl.LazyFrame({"t": pl.Series(ticks, dtype=pl.Datetime(unit)), "s": symbols})
            for closed in ("left", "right"):
                for label in ("left", "right", "datapoint"):
                    bars = frame.group_by_dynamic(
                        "t", every=f"60{unit}", offset=f"-2{unit}", group_by="s",
                        closed=closed, label=label, include_boundaries=True,
                    ).agg(first_trade=pl.col("t").first(), n=pl.len())
                    self.equal(bars)
            self.equal(frame.head(0).group_by_dynamic("t", every="1m", group_by="s",
                                                      include_boundaries=True).agg(pl.len()))

    def test_time_bucket_index_validation(self):
        for ticks, keys, error in (([2, 1], None, pl.exceptions.InvalidOperationError),
                                  ([2, 1], ["a", "a"], pl.exceptions.ComputeError),
                                  ([None, 1], None, pl.exceptions.ComputeError),
                                  ([1, None], None, pl.exceptions.InvalidOperationError)):
            f = pl.LazyFrame({"t": pl.Series(ticks, dtype=pl.Datetime("ms")), "s": keys or ["a", "a"]})
            q = f.group_by_dynamic("t", every="1m", group_by="s" if keys else None).agg(pl.len())
            with self.assertRaises(error):
                q.collect(engine=IbexEngine())
        # Only the rows within a symbol must be sorted.
        f = pl.LazyFrame({"t": pl.Series([3, -2, 4, -1], dtype=pl.Datetime("ns")), "s": ["a", "b"] * 2})
        self.equal(f.group_by_dynamic("t", every="1m", group_by="s").agg(pl.len()))
        for ticks in (-(2**63), 2**63 - 1):
            f = pl.LazyFrame({"t": pl.Series([ticks], dtype=pl.Datetime("ns"))})
            with self.assertRaisesRegex(NotImplementedError, "time bucket boundary"):
                f.group_by_dynamic("t", every="1m").agg(pl.len()).collect(engine=IbexEngine())

    def test_supported_timestamp_literals(self):
        for unit in ("ms", "us"):
            for zone in (None, "UTC"):
                literal = datetime(1970, 1, 1, tzinfo=timezone.utc if zone else None)
                frame = pl.LazyFrame({"t": pl.Series([-1, 0, 1, None], dtype=pl.Datetime(unit, zone))})
                self.equal(frame.filter(pl.col("t") >= pl.lit(literal).cast(pl.Datetime(unit, zone))))

    def test_nanosecond_timestamp_literal_bug_fails_explicitly(self):
        frame = pl.LazyFrame({"t": pl.Series([0, 1, 2], dtype=pl.Datetime("ns"))})
        query = frame.filter(pl.col("t") > pl.lit(1).cast(pl.Datetime("ns")))
        with patch.object(ibex_pyarrow, "execute_pipeline_stream") as execute:
            with self.assertRaisesRegex(NotImplementedError, "exact Polars visitor"):
                query.collect(engine=IbexEngine())
            execute.assert_not_called()

    def test_nanosecond_duration_literal_retains_exact_ticks(self):
        frame = pl.LazyFrame({"d": pl.Series([0, 1, 2, None], dtype=pl.Duration("ns"))})
        self.equal(frame.filter(pl.col("d") > pl.lit(1).cast(pl.Duration("ns"))))

    def test_range_checks_and_int64_nanosecond_endpoints(self):
        for dtype in (pl.Datetime("us"), pl.Duration("ms")):
            for value in (-(2**63), 2**63 - 1):
                frame = pl.LazyFrame({"x": pl.Series([value, None], dtype=dtype)})
                with patch.object(ibex_pyarrow, "execute_pipeline_stream") as execute:
                    with self.assertRaisesRegex(NotImplementedError, "Int64 nanosecond range"):
                        frame.collect(engine=IbexEngine())
                    execute.assert_not_called()
        for dtype in (pl.Datetime("ns"), pl.Duration("ns")):
            self.equal(pl.LazyFrame({"x": pl.Series([-(2**63), 2**63 - 1, None], dtype=dtype)}))

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_parquet_clock_units(self):
        with tempfile.TemporaryDirectory() as directory:
            for unit, day, dtype in (("ms", 86_400_000, pa.time32("ms")),
                                     ("us", 86_400_000_000, pa.time64("us")),
                                     ("ns", 86_400_000_000_000, pa.time64("ns"))):
                path = Path(directory) / f"{unit}.parquet"
                clock = pa.array([0, 1, 2, None, day - 1, day // 2, 1] * 250, type=dtype)
                pq.write_table(pa.table({"clock": clock, "g": [1, 2] * 875}), path,
                               row_group_size=113)
                frame = pl.scan_parquet(path)
                x = pl.col("clock")
                self.equal(frame)
                self.equal(frame.filter(x.to_physical() >= 43_200_000_000_000))
                self.equal(frame.select(hour=x.dt.hour(), rank=x.rolling_rank(23, "dense"),
                                       grouped=x.rolling_rank(24, min_samples=1).over("g")))
                self.equal(frame.group_by("g", maintain_order=True).agg(lo=x.min(), hi=x.max()))

    @unittest.skipUnless(hasattr(ibex_pyarrow, "execute_pipeline_parquet"), "native writer disabled")
    def test_native_clock_sink(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "clock.parquet"
            data = pl.DataFrame({"x": pl.Series([86_399_999_999_999, 1, None, 0], dtype=pl.Time)})
            with patch.object(ibex_pyarrow, "execute_pipeline_parquet",
                              wraps=ibex_pyarrow.execute_pipeline_parquet) as native:
                data.lazy().sink_parquet(path, engine=IbexEngine(), row_group_size=2)
                native.assert_called_once()
            self.assertEqual(pq.read_schema(path).field("x").type, pa.time64("ns"))
            assert_frame_equal(data, pl.read_parquet(path))

    @unittest.skipUnless(hasattr(ibex_pyarrow, "execute_pipeline_parquet"), "native writer disabled")
    def test_clock_sink_rejects_invalid_physical_ticks(self):
        schema = pa.schema([("x", pa.time64("ns"))])
        with tempfile.TemporaryDirectory() as directory:
            for tick in (-1, 86_400_000_000_000):
                with self.assertRaisesRegex(RuntimeError, "acceptable range"):
                    ibex_pyarrow.execute_pipeline_parquet(
                        "t;", str(Path(directory) / "bad.parquet"), schema.__arrow_c_schema__(),
                        tables={"t": pa.table({"x": [tick]})})

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_parquet_timestamps(self):
        with tempfile.TemporaryDirectory() as directory:
            for unit, scale in (("ms", 1_000_000), ("us", 1000), ("ns", 1)):
                for zone in (None, "UTC", "America/New_York"):
                    # Adjacent ticks straddle the repeated hour at the end of DST.
                    transition = 1_730_613_600_000_000_000 // scale
                    dtype = pa.timestamp(unit, tz=zone)
                    path = Path(directory) / "trades.parquet"
                    times = [-1, None, 0, transition - 1, transition, transition + 1]
                    pq.write_table(pa.table({"t": pa.array(times, dtype), "id": range(len(times))}),
                                   path, row_group_size=2)
                    frame = pl.scan_parquet(path)
                    self.equal(frame)
                    self.equal(frame.select(lo=pl.col("t").min(), hi=pl.col("t").max()))
                    if unit != "ns":
                        cutoff = datetime(1970, 1, 1, tzinfo=ZoneInfo(zone) if zone else None)
                        self.equal(frame.filter(pl.col("t") > pl.lit(cutoff, dtype=pl.Datetime(unit, zone))).select("id"))
                    self.equal(frame.filter(pl.col("t") > pl.col("t").min()).select("id"))
                    self.equal(pl.scan_parquet([path, path]).slice(4, 5))
            pq.write_table(pa.table({
                "quote": pa.array([1001, -1, None], pa.timestamp("ns", tz="UTC")),
                "trade": pa.array([1, 0, 9], pa.timestamp("us", tz="UTC")),
            }), path)
            frame = pl.scan_parquet(path)
            self.equal(frame)
            self.equal(frame.filter(pl.col("quote") <= pl.col("trade")))
            for values in ([], [None, None], [-(2**63), 2**63 - 1]):
                pq.write_table(pa.table({"t": pa.array(values, pa.timestamp("ns"))}), path)
                self.equal(pl.scan_parquet(path))

    @unittest.skipIf(os.environ.get("IBEX_TEST_PARQUET") == "0", "Parquet backend disabled")
    def test_parquet_timestamp_range(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "trades.parquet"
            for unit, scale in (("us", 1000), ("ms", 1_000_000)):
                limit = (2**63 - 1) // scale
                dtype = pa.timestamp(unit)
                pq.write_table(pa.table({"t": pa.array([-limit, limit], dtype)}), path)
                self.equal(pl.scan_parquet(path))
                for ticks in (-limit - 1, limit + 1):
                    pq.write_table(pa.table({"t": pa.array([None, ticks], dtype)}), path)
                    with self.assertRaisesRegex(NotImplementedError, "Int64 nanosecond range"):
                        pl.scan_parquet(path).collect(engine=IbexEngine())

    def test_parquet_duration_and_legacy_timestamp(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.parquet"
            for dtype, legacy, reason in ((pa.duration("us"), False, "Duration Parquet"),
                                          (pa.timestamp("us"), True, "INT96")):
                pq.write_table(pa.table({"x": pa.array([0, 1, None], type=dtype)}), path,
                               use_deprecated_int96_timestamps=legacy)
                with self.assertRaisesRegex(NotImplementedError, reason):
                    pl.scan_parquet(path).collect(engine=IbexEngine())


if __name__ == "__main__":
    unittest.main()
