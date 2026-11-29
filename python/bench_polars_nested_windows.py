# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen

"""Measure ordered windows with a cold Ibex plan and warm, paired collections.

Example from the repository root, with the release extension on the Python path:

    IBEX_CORES=8 POLARS_MAX_THREADS=8 taskset -c 0,2,4,6,8,10,12,14 \
        .venv/bin/python python/bench_polars_nested_windows.py

For the serial run use both thread budgets of 1 and pin to CPU 0.
Preparation uses a fresh engine in the same process for every sample.
Collection uses the same LazyFrame and an already prepared Ibex engine.
The Polars baseline uses its streaming engine. Output is JSON Lines.
"""

import argparse
import json
import os
from statistics import median
from time import perf_counter_ns

import numpy as np
import polars as pl
from polars.testing import assert_frame_equal

from ibex_polars import IbexEngine


def queries(rows):
    rng = np.random.default_rng(42)
    frame = pl.LazyFrame({
        "book": rng.integers(0, 32, rows),
        "symbol": rng.integers(0, 32, rows),
        "time": rng.permutation(rows),
        "seq": rng.permutation(rows),
        "price": rng.integers(1, 100_000, rows).astype("float64"),
    })
    price = pl.col("price")
    yield "price_diff", frame.select(price.diff().over("symbol", order_by=["time", "seq"]))
    for changing in (False, True):
        value = price
        for level in range(1, 9):
            alternate = changing and level % 2 == 0
            value = ((value + price).first() if level % 2 == 0 else value.last()).over(
                "book" if alternate else "symbol", order_by="seq" if alternate else "time"
            )
            if level in (1, 2, 4, 8) and (level > 1 or not changing):
                label = "changing" if changing else "same"
                yield f"{label}_{level}", frame.select(value)


def measure(query, repeats):
    engine = IbexEngine()
    calls = {
        "ibex": lambda: query.collect(engine=engine),
        "polars": lambda: query.collect(engine="streaming"),
    }
    assert_frame_equal(calls["ibex"](), calls["polars"](), check_exact=True)
    samples = {key: [] for key in ("prepare", *calls)}
    for i in range(repeats):
        cold = IbexEngine()
        start = perf_counter_ns()
        cold.prepare(query)
        samples["prepare"].append((perf_counter_ns() - start) / 1e6)
        del cold
        for name in (reversed(calls) if i % 2 else calls):
            start = perf_counter_ns()
            result = calls[name]()
            samples[name].append((perf_counter_ns() - start) / 1e6)
            del result
    return samples


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", nargs="+", type=int, default=[100_000, 1_000_000])
    parser.add_argument("--repeats", type=int, default=8)
    args = parser.parse_args()
    for rows in args.rows:
        for name, query in queries(rows):
            samples = measure(query, args.repeats)
            print(json.dumps({
                "rows": rows, "case": name, "cores": os.environ["IBEX_CORES"],
                "affinity": sorted(os.sched_getaffinity(0)), "polars_threads": pl.thread_pool_size(),
                "median_ms": {key: median(times) for key, times in samples.items()},
                "samples_ms": samples,
            }), flush=True)


if __name__ == "__main__":
    main()
