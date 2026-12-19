#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
#
# Runs every parity case with IBEX_POISON_STRICT, with and without plan
# rewrites: a deferred panic must be raised by a collector, never by an
# operator that collects it itself (`operator_panic`). Only whether the run
# aborts is checked; the parity test checks the results.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build}"
IBEX_EVAL="$BUILD_DIR/tools/ibex_eval"
if [[ ! -x "$IBEX_EVAL" ]]; then
    echo "error: ibex_eval not found at $IBEX_EVAL" >&2
    exit 1
fi

failed=0
for rewrites in 1 0; do
    for case_file in "$SCRIPT_DIR"/cases/*.ibex; do
        stderr="$(IBEX_POISON_STRICT=1 IBEX_PLAN_REWRITES="$rewrites" \
            "$IBEX_EVAL" "$case_file" 2>&1 >/dev/null || true)"
        if grep -q "IBEX_POISON_STRICT:" <<<"$stderr"; then
            echo "$(basename "$case_file") (IBEX_PLAN_REWRITES=$rewrites):"
            grep "IBEX_POISON_STRICT:" <<<"$stderr"
            failed=1
        fi
    done
done
if [[ "$failed" -ne 0 ]]; then
    echo "an operator raised a deferred panic outside a collector" >&2
    exit 1
fi
echo "every deferred panic was raised by a collector"
