# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Python UDFs: ibex_polars.udf on IbexEngine against map_batches on Polars streaming.

Each query is checked for equal results first, then timed with the two engines
interleaved; the medians are printed as CSV. `identity` rows also time the same
query on IbexEngine without the UDF: the difference is the cost of one call
into Python and back (Arrow export, pl.Series wrapping, import).

Thread counts come from the environment, as for the other Polars benchmarks:

    PYTHONPATH=build-release/python:python IBEX_CORES=1 POLARS_MAX_THREADS=1 \\
        taskset -c 0 .venv/bin/python python/bench_polars_udf.py
    PYTHONPATH=build-release/python:python IBEX_CORES=8 POLARS_MAX_THREADS=8 \\
        taskset -c 0,2,4,6,8,10,12,14 .venv/bin/python python/bench_polars_udf.py
"""

import argparse
import statistics
import time

import numpy as np
import polars as pl
from polars.testing import assert_frame_equal

import ibex_polars
from ibex_polars import IbexEngine


def log_abs(series):
    return pl.Series(np.log1p(np.abs(series.to_numpy())))


def identity(series):
    return series


def time_query(query, engine):
    start = time.perf_counter_ns()
    query.collect(engine=engine)
    return (time.perf_counter_ns() - start) / 1e6


def measure(queries, engines, repeats):
    """Medians per query, the queries timed in rotating order each round."""
    timings = [[] for _ in queries]
    for round_index in range(repeats):
        order = list(range(len(queries)))
        shift = round_index % len(order)
        for index in order[shift:] + order[:shift]:
            timings[index].append(time_query(queries[index], engines[index]))
    return [statistics.median(values) for values in timings]


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, default=10_000_000)
    parser.add_argument("--groups", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=9)
    args = parser.parse_args()
    if min(args.rows, args.groups, args.repeats) < 1:
        parser.error("rows, groups and repeats must be positive")

    rng = np.random.default_rng(31)
    frame = pl.DataFrame({
        "x": rng.normal(size=args.rows),
        "g": rng.integers(0, args.groups, args.rows),
    }).lazy()
    engine = IbexEngine()
    print("udf,shape,ibex_udf_ms,polars_map_batches_ms,ibex_without_udf_ms", flush=True)
    for function in (log_abs, identity):
        # Both sides declare the function elementwise: called per range or batch, in parallel.
        native = ibex_polars.udf(function, pl.Float64, is_elementwise=True)
        polars = pl.col("x").map_batches(function, return_dtype=pl.Float64, is_elementwise=True)
        shapes = {
            "with_columns_sum": lambda value: frame.with_columns(value.alias("y")).select(
                pl.col("y").sum()),
            "group_by_sum": lambda value: frame.group_by("g").agg(value.sum().alias("s")).sort("g"),
        }
        for shape, build in shapes.items():
            ibex_query, polars_query = build(native(pl.col("x"))), build(polars)
            assert_frame_equal(ibex_query.collect(engine=engine),
                               polars_query.collect(engine="streaming"), rel_tol=1e-9)
            queries = [ibex_query, polars_query]
            engines = [engine, "streaming"]
            if function is identity:
                # The same query without the UDF: the crossing cost's baseline.
                queries.append(build(pl.col("x")))
                engines.append(engine)
            medians = measure(queries, engines, args.repeats)
            baseline = f"{medians[2]:.1f}" if len(medians) == 3 else ""
            print(f"{function.__name__},{shape},{medians[0]:.1f},{medians[1]:.1f},{baseline}",
                  flush=True)


if __name__ == "__main__":
    main()
