# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Time warmed collections of the ordered-fragment filter on 250,000 resident strings."""

from statistics import median
from time import perf_counter_ns

import polars as pl
from ibex_polars import IbexEngine


def main():
    rows = 250_000
    frame = pl.LazyFrame({"s": [
        f"record {i} foo {i % 7} " + ("bar" if i % 4 == 0 else "end") for i in range(rows)
    ]})
    query = frame.filter(pl.col("s").str.contains("foo.*bar")).select(pl.len())
    engines = {"ibex": IbexEngine(), "polars": "streaming"}
    samples = {name: [] for name in engines}
    for iteration in range(11):
        for name in (engines if iteration % 2 == 0 else reversed(engines)):
            start = perf_counter_ns()
            result = query.collect(engine=engines[name])
            elapsed = perf_counter_ns() - start
            assert result.item() == rows // 4
            if iteration >= 2:
                samples[name].append(elapsed / 1e6)
    for name, times in samples.items():
        print(f"{name} median {median(times):.2f} ms")


if __name__ == "__main__":
    main()
