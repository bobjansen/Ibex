#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
#
# One command: write trades to a folder for each year and venue, read the folder
# back as one table, and check the summary.
#
#   examples/parquet_folder/run.sh [BUILD_DIR]
#
# BUILD_DIR defaults to ./build. Override the tool with $IBEX_BIN and the plugin
# folder with $IBEX_PLUGIN_DIR.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
build="$(cd "${1:-build}" 2>/dev/null && pwd || true)"
ibex="${IBEX_BIN:-$build/tools/ibex}"
plugins="${IBEX_PLUGIN_DIR:-$(dirname "$ibex")}"
if [[ ! -x "$ibex" ]]; then
    echo "missing $ibex -- build Ibex first, or set IBEX_BIN" >&2
    exit 1
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
cd "$work"

# Ibex writes a file into a folder that exists.
mkdir -p trades/year={2024,2025,2026}/venue={X,New%20York}
"$ibex" --plugin-path "$plugins" "$here/write.ibex" > /dev/null
"$ibex" --plugin-path "$plugins" "$here/read.ibex"

if diff -u "$here/expected_summary.csv" summary.csv; then
    echo "summary.csv matches expected_summary.csv"
else
    echo "summary.csv differs from expected_summary.csv" >&2
    exit 1
fi
