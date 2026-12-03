# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Count the first reported blocker of each declined upstream comparison."""

import argparse
from collections import Counter
import json
from pathlib import Path
import re


def blocker(reason):
    # Discard the user column name before looking for a dtype.
    reason = re.sub(r"^unsupported resident column .*?: ", "unsupported input ", reason)
    if ("unsupported input List(" in reason or reason.startswith(("list.", "list-valued window"))
            or "reduction implode" in reason or "aggregate implode" in reason):
        return "List storage or list-producing operations"
    if re.search(r"\bFloat32\b", reason):
        return "Float32"
    if re.search(r"\bUInt64\b", reason):
        return "UInt64"
    if "Polars visitor" in reason:
        return "Temporal precision lost in the visitor"
    if re.search(r"\bU?Int128\b", reason):
        return "128-bit integers"
    if reason.startswith(("unsupported input ", "unsupported function ('as_struct'")):
        return "Other input or struct types"
    strategy = re.match(r"unsupported as-of join options \('AsOf', '(forward|nearest)'", reason)
    if strategy:
        return "As-of strategy: " + strategy[1]
    if reason.startswith(("as-of join requires an ordered scan", "as-of join requires ordered union inputs",
                          "as-of join requires ascending keys")):
        return "As-of ordering"
    if reason.startswith("as-of tolerance"):
        return "As-of tolerance"
    if reason.startswith("as-of time keys"):
        return "As-of key type"
    if reason.startswith(("time buckets", "unsupported dynamic window")):
        return "Time-bucket index or window options"
    if re.search(r"unsupported aggregate (mean|median) for (Date|Duration)", reason):
        return "Temporal mean or median"
    if "cast" in reason and "broadcast" not in reason:
        return "Other casts"
    if any(term in reason for term in ("sort", "slice", "Slice", "Gather", "reverse")):
        return "Ordering, gather, or slice"
    if any(term in reason for term in ("group", "Group", "window", "Rolling", "aggregate", "reduction")):
        return "Other grouping, windows, or reductions"
    return "Other expressions and plan operations"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--details", action="store_true", help="also print each recorded reason and count")
    args = parser.parse_args()
    report = json.loads(args.report.read_text())
    reasons = Counter(query["reason"] for test in report["tests"].values() for query in test["queries"]
                      if query["status"] == "unsupported")
    totals = Counter()
    for reason, count in reasons.items():
        totals[blocker(reason)] += count
    for category, count in totals.most_common():
        print(f"{count:5}  {category}")
        if args.details:
            for reason, n in reasons.most_common():
                if blocker(reason) == category:
                    print(f"       {n:5}  {reason}")
    print(f"{sum(totals.values()):5}  Total declined")


if __name__ == "__main__":
    main()
