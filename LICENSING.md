# Licensing and third-party notices

## Ibex

Unless a file states otherwise, Ibex is Copyright (C) 2026 Bob Jansen and is
licensed under the Apache License, Version 2.0 (`Apache-2.0`).  The complete
license text is in [`LICENSE`](LICENSE).

### Why Apache 2.0

Ibex was previously licensed under `AGPL-3.0-only`.  It moved to Apache 2.0
following [issue #33](https://github.com/bobjansen/Ibex/issues/33).

Apache 2.0 is the natural choice for a query engine.  The engines Ibex is
measured against and meant to sit beside are all permissively licensed:
Polars (MIT), DuckDB (MIT), data.table (MPL-2.0), Apache Arrow, DataFusion
and Spark (Apache-2.0).  An engine is infrastructure that gets embedded in
other products, services and pipelines, and many organisations will not adopt
AGPL software, or only after a lengthy legal review.  A copyleft license
would rule Ibex out for exactly the users an engine is built for.

Among the permissive licenses, Apache 2.0 adds an explicit patent grant from
every contributor, with a defensive termination clause, which matters for
performance-oriented code.  It is also the license of the Arrow ecosystem that
Ibex reads and writes.

All prior Ibex code was written by Bob Jansen, with AI assistance, so the
relicensing applies to the whole history of the project.  Releases published
before the change remain available under the AGPL terms they shipped with.

### Contributions

Contributions are accepted under Apache 2.0 (section 5 of the license) and
under the Contributor License Agreement ([`.github/CLA.md`](.github/CLA.md)).
Contributor material remains owned by its respective authors.  Do not submit
code that is subject to terms that conflict with Apache 2.0 or the CLA; see
[`CONTRIBUTING.md`](CONTRIBUTING.md) for the contribution process.

This is a project licensing notice, not legal advice.

## ibex and Poorman-derived material

The `r/ibex` package is part of Ibex and is Apache-2.0 except for the
Poorman-derived test material described below.  Its package metadata points to
the repository-level [`LICENSE`](LICENSE).

The Poorman-derived conformance-test material under `r/ibex/tests/` is
separately attributed in `r/ibex/tests/poorman-c9eb1f1.md`.  The original
Poorman license is MIT and is preserved at
`r/ibex/inst/third-party/poorman/LICENSE`:

- Copyright (c) 2020 Nathan Eastwood.
- The MIT notice remains applicable to the Poorman-derived material.
- That material is not asserted to be Copyright (C) 2026 Bob Jansen.

The full tracked Poorman snapshot is not vendored; only adapted test cases and
the required MIT attribution are present.
