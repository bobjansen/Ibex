#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# ibex-e2e.sh — end-to-end checks for REPL, plugins, and transpilation.
#
# Usage:
#   ibex-e2e.sh [--skip-build] [--skip-tests] [--skip-release] [--skip-parquet] [--skip-repl] [--skip-compile]
#
# Environment:
#   IBEX_ROOT   — repo root (default: directory above this script)
#   BUILD_DIR   — debug build dir (default: $IBEX_ROOT/build)
#   RELEASE_DIR — release build dir (default: $IBEX_ROOT/build-release)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
IBEX_ROOT="${IBEX_ROOT:-$(dirname "$SCRIPT_DIR")}"
BUILD_DIR="${BUILD_DIR:-$IBEX_ROOT/build}"
RELEASE_DIR="${RELEASE_DIR:-$IBEX_ROOT/build-release}"
CXX="${CXX:-clang++}"

SKIP_BUILD=false
SKIP_TESTS=false
SKIP_RELEASE=false
SKIP_PARQUET=false
SKIP_REPL=false
SKIP_COMPILE=false

for arg in "$@"; do
    case "$arg" in
        --skip-build) SKIP_BUILD=true ;;
        --skip-tests) SKIP_TESTS=true ;;
        --skip-release) SKIP_RELEASE=true ;;
        --skip-parquet) SKIP_PARQUET=true ;;
        --skip-repl) SKIP_REPL=true ;;
        --skip-compile) SKIP_COMPILE=true ;;
        *) echo "error: unknown option: $arg" >&2; exit 1 ;;
    esac
done

if [[ "$SKIP_BUILD" == false ]]; then
    echo "▸ configuring debug build"
    cmake -B "$BUILD_DIR" -G Ninja -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_BUILD_TYPE=Debug
    echo "▸ building debug"
    cmake --build "$BUILD_DIR" --parallel
fi

if [[ "$SKIP_TESTS" == false ]]; then
    echo "▸ running tests"
    ctest --test-dir "$BUILD_DIR" --output-on-failure
fi

if [[ "$SKIP_RELEASE" == false ]]; then
    echo "▸ configuring release build"
    cmake -B "$RELEASE_DIR" -G Ninja -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_BUILD_TYPE=Release
    echo "▸ building release"
    cmake --build "$RELEASE_DIR" --parallel
fi

if [[ "$SKIP_PARQUET" == false ]]; then
    echo "▸ building parquet plugin"
    IBEX_ROOT="$IBEX_ROOT" BUILD_DIR="$BUILD_DIR" "$IBEX_ROOT/scripts/ibex-parquet-build.sh"
fi

if [[ "$SKIP_REPL" == false ]]; then
    echo "▸ building csv plugin"
    cmake --build "$BUILD_DIR" --parallel --target ibex_csv_plugin

    echo "▸ REPL smoke (csv plugin)"
    repl_out="$(mktemp)"
    printf ":load tests/data/iris.ibex\n:quit\n" \
        | IBEX_LIBRARY_PATH="$BUILD_DIR/tools" "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
    if rg -n "error:" "$repl_out" >/dev/null; then
        cat "$repl_out" >&2
        rm -f "$repl_out"
        exit 1
    fi
    rm -f "$repl_out"

    echo "▸ REPL smoke (first-party parquet backend)"
    repl_out="$(mktemp)"
    printf ":load tests/data/parquet_builtin_smoke.ibex\n:quit\n" \
        | IBEX_LIBRARY_PATH="$BUILD_DIR/tools" "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
    if rg -n "error:" "$repl_out" >/dev/null; then
        cat "$repl_out" >&2
        rm -f "$repl_out"
        exit 1
    fi
    rm -f "$repl_out"

    echo "▸ REPL smoke (parquet plugin, string chunk-boundary check)"
    repl_out="$(mktemp)"
    # A tiny chunk budget forces hundreds of write-side string chunks on a small
    # column, standing in for the >2 GB column that used to fail outright.
    printf ":load tests/data/parquet_string_chunk_check.ibex\n:quit\n" \
        | IBEX_PARQUET_STRING_CHUNK_BYTES=1024 IBEX_LIBRARY_PATH="$BUILD_DIR/tools" \
          "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
    rm -f "$IBEX_ROOT/tests/data/parquet_string_chunk_check_out.parquet"
    if rg -n "error:" "$repl_out" >/dev/null || ! rg -n "1250025000" "$repl_out" >/dev/null; then
        cat "$repl_out" >&2
        rm -f "$repl_out"
        exit 1
    fi
    rm -f "$repl_out"

    echo "▸ REPL smoke (parquet plugin, chunked read batch-boundary check)"
    repl_out="$(mktemp)"
    printf ":load tests/data/parquet_chunk_check.ibex\n:quit\n" \
        | IBEX_LIBRARY_PATH="$BUILD_DIR/tools" "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
    rm -f "$IBEX_ROOT/tests/data/parquet_chunk_check_out.parquet"
    if rg -n "error:" "$repl_out" >/dev/null || ! rg -n "20000100000" "$repl_out" >/dev/null; then
        cat "$repl_out" >&2
        rm -f "$repl_out"
        exit 1
    fi
    rm -f "$repl_out"

    echo "▸ REPL smoke (:peek reports a table's order-sensitive claims)"
    repl_out="$(mktemp)"
    printf ":load tests/data/table_claims_check.ibex\n:peek quotes\n:peek live\n:peek windowed\n:quit\n" \
        | IBEX_LIBRARY_PATH="$BUILD_DIR/tools" "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
    # `quotes` carries nothing; `live` still carries the ordering its binding
    # was given three statements earlier; `windowed` carries all three. The
    # first assertion is the one that would pass vacuously if :peek printed
    # nothing at all, so the other two have to find their text.
    if rg -n "error:" "$repl_out" >/dev/null \
        || ! rg -n "ordered by: ts asc" "$repl_out" >/dev/null \
        || ! rg -n "time_index: ts.*grouped by: sym" "$repl_out" >/dev/null \
        || [ "$(rg -c "ordered by" "$repl_out")" != "2" ]; then
        cat "$repl_out" >&2
        rm -f "$repl_out"
        exit 1
    fi
    rm -f "$repl_out"

    echo "▸ REPL smoke (null keys: group-by / distinct / order / join)"
    repl_out="$(mktemp)"
    printf ":load tests/data/null_keys_check.ibex\n:quit\n" \
        | IBEX_LIBRARY_PATH="$BUILD_DIR/tools" "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
    # The data pits nulls against a GENUINE 0 throughout, so each assertion below
    # actually discriminates: the broken code merged the two everywhere.
    #   group-by   : null group of 2 (broken: one 0-group of 4)
    #   update+by  : null rows total 30, zero rows total 3 (broken: both 33)
    #   join       : null-filled label on the left join (broken: matched "zero")
    #   dcast      : null row key keeps its null-ness (broken: printed as 0)
    #   asof join  : null equality key unmatched (broken: matched the k=0 right row)
    if rg -n "error:" "$repl_out" >/dev/null \
        || ! rg -n "^\| null \| 2 " "$repl_out" >/dev/null \
        || ! rg -n "^\| 0    \| 2 " "$repl_out" >/dev/null \
        || ! rg -n "^\| null \| 10  \| 30 " "$repl_out" >/dev/null \
        || ! rg -n "^\| 0    \| 1   \| 3 " "$repl_out" >/dev/null \
        || ! rg -n "^\| null \| 10  \| null " "$repl_out" >/dev/null \
        || ! rg -n "^\| null \| 10  \| 20  " "$repl_out" >/dev/null \
        || ! rg -n "\| null \| 20 \| null " "$repl_out" >/dev/null \
        || ! rg -n "^\| null \| null \| 2 " "$repl_out" >/dev/null \
        || ! rg -n "^\| 0    \| null \| 1 " "$repl_out" >/dev/null \
        || ! rg -n "^\| null \| 0    \| 1 " "$repl_out" >/dev/null; then
        cat "$repl_out" >&2
        rm -f "$repl_out"
        exit 1
    fi
    rm -f "$repl_out"

    echo "▸ REPL smoke (parquet plugin, nulls survive a CSV -> parquet -> read round-trip)"
    repl_out="$(mktemp)"
    printf ":load tests/data/parquet_nulls_check.ibex\n:quit\n" \
        | IBEX_LIBRARY_PATH="$BUILD_DIR/tools" "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
    rm -f "$IBEX_ROOT/tests/data/parquet_nulls_check_out.parquet"
    # 26.66667 is mean(i) with the two nulls skipped; reading them back as 0
    # (which parquet::read used to do, silently) gives 16 instead.
    if rg -n "error:" "$repl_out" >/dev/null \
        || ! rg -n "26.66667" "$repl_out" >/dev/null \
        || ! rg -n "\| \"gamma\" \| 1    \| 3.5" "$repl_out" >/dev/null; then
        cat "$repl_out" >&2
        rm -f "$repl_out"
        exit 1
    fi
    rm -f "$repl_out"

    if command -v uv >/dev/null 2>&1; then
        echo "▸ REPL smoke (parquet plugin, sparse plain-string read across a compressed page boundary)"
        # The fixture needs pyarrow to control encoding, compression, and page
        # size (see gen_parquet_plain_page_boundary.py); ibex's parquet::write
        # cannot. Without the emit-per-batch fix, row 1023 silently reads as
        # text-002047 — the reused page decompression buffer's content.
        uv run --project "$IBEX_ROOT" python "$IBEX_ROOT/tests/data/gen_parquet_plain_page_boundary.py" \
            "$IBEX_ROOT/tests/data/parquet_plain_page_boundary_out.parquet"
        repl_out="$(mktemp)"
        printf ":load tests/data/parquet_plain_page_boundary_check.ibex\n:quit\n" \
            | IBEX_LIBRARY_PATH="$BUILD_DIR/tools" "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
        rm -f "$IBEX_ROOT/tests/data/parquet_plain_page_boundary_out.parquet"
        if rg -n "error:" "$repl_out" >/dev/null \
            || ! rg -n '"text-001023"' "$repl_out" >/dev/null \
            || ! rg -n '"text-001024"' "$repl_out" >/dev/null; then
            cat "$repl_out" >&2
            rm -f "$repl_out"
            exit 1
        fi
        rm -f "$repl_out"
    else
        echo "▸ SKIP: sparse plain-string page-boundary check (uv not found; fixture needs pyarrow)"
    fi

    if command -v uv >/dev/null 2>&1; then
        echo "▸ REPL smoke (parquet plugin, sparse read skipping pages by the offset index)"
        # The fixture needs pyarrow to write a page index and small pages (see
        # gen_parquet_sparse_page_index.py). The sparse path filters out every
        # page holding no selected row before decompression; a row found at the
        # wrong position among the kept pages prints another row's values.
        uv run --project "$IBEX_ROOT" python "$IBEX_ROOT/tests/data/gen_parquet_sparse_page_index.py" \
            "$IBEX_ROOT/tests/data/parquet_sparse_page_index_out.parquet"
        repl_out="$(mktemp)"
        printf ":load tests/data/parquet_sparse_page_index_check.ibex\n:quit\n" \
            | IBEX_LIBRARY_PATH="$BUILD_DIR/tools" "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
        rm -f "$IBEX_ROOT/tests/data/parquet_sparse_page_index_out.parquet"
        sparse_ok=1
        for row in '1023 .*"text-001023" .*7161 ' '1024 .*"text-001024" .*7168 ' \
            '150000 .*"text-150000" .*1050000 ' '299999 .*"text-299999" .*2099993 ' \
            '300000 .*"text-300000" .*2100000 ' '310000 .*"text-310000" .*2170000 ' \
            '400000 .*"text-400000" .*2800000 ' '400001 .*"text-400001" .*2800007 ' \
            '512345 .*"text-512345" .*3586415 ' '599999 .*"text-599999" .*4199993 '; do
            rg -n "$row" "$repl_out" >/dev/null || sparse_ok=0
        done
        # The whole decode after it: row-group boundary rows keep their own text,
        # and every row is 11 bytes (600000 rows, 6600000 bytes).
        for row in '^\| 0 +\| "text-000000"' '^\| 299999 +\| "text-299999"' \
            '^\| 300000 +\| "text-300000"' '^\| 599999 +\| "text-599999"' \
            '^\| 600000 +\| 6600000 '; do
            rg -n "$row" "$repl_out" >/dev/null || sparse_ok=0
        done
        if rg -n "error:" "$repl_out" >/dev/null || ! rg -n "rows: 10" "$repl_out" >/dev/null \
            || [ "$sparse_ok" -ne 1 ]; then
            cat "$repl_out" >&2
            rm -f "$repl_out"
            exit 1
        fi
        rm -f "$repl_out"
    else
        echo "▸ SKIP: sparse page-index read check (uv not found; fixture needs pyarrow)"
    fi

    echo "▸ REPL smoke (parquet plugin, categorical cross-row-group dictionary remap)"
    repl_out="$(mktemp)"
    printf ":load tests/data/parquet_categorical_check.ibex\n:quit\n" \
        | IBEX_LIBRARY_PATH="$BUILD_DIR/tools" "$BUILD_DIR/tools/ibex" >"$repl_out" 2>&1
    rm -f "$IBEX_ROOT/tests/data/parquet_categorical_check_out.parquet"
    # 524288 / 624288 / 100000 are the per-category counts; they only come out
    # right if each row group's local dictionary codes were remapped into one
    # unified dictionary (see the .ibex file). A local-code read reports the same
    # row count with the wrong values, so counting rows alone would not catch it.
    if rg -n "error:" "$repl_out" >/dev/null \
        || ! rg -n "524288" "$repl_out" >/dev/null \
        || ! rg -n "624288" "$repl_out" >/dev/null \
        || ! rg -n "100000" "$repl_out" >/dev/null \
        || ! rg -n "3000000" "$repl_out" >/dev/null \
        || ! rg -n "1995-01-01 00:00:00.000000000" "$repl_out" >/dev/null; then
        cat "$repl_out" >&2
        rm -f "$repl_out"
        exit 1
    fi
    rm -f "$repl_out"

    echo "▸ whole-script (parquet plugin, fixed-width decode split across row groups)"
    dec_st="$(mktemp)"
    dec_mt="$(mktemp)"
    IBEX_CORES=1 "$BUILD_DIR/tools/ibex_eval" \
        --plugin-path "$BUILD_DIR/tools" \
        "$IBEX_ROOT/tests/data/parquet_row_group_decode_check.ibex" >"$dec_st" 2>&1
    IBEX_CORES=8 "$BUILD_DIR/tools/ibex_eval" \
        --plugin-path "$BUILD_DIR/tools" \
        "$IBEX_ROOT/tests/data/parquet_row_group_decode_check.ibex" >"$dec_mt" 2>&1
    rm -f "$IBEX_ROOT/tests/data/parquet_row_group_decode_out.parquet"
    # Every value moves if a row-group range writes at the wrong offset — see
    # the .ibex file. The two runs must also be byte-identical.
    if rg -n "error:" "$dec_st" >/dev/null \
        || ! rg -n "\| 1300000 +\| 845000650000 +\| 1 +\| 1300000 +\| 2762500 +\| 433334 +\| 433333 +\| 650000 +\|" "$dec_st" >/dev/null \
        || ! diff -q "$dec_st" "$dec_mt" >/dev/null; then
        echo "--- single-threaded ---" >&2
        cat "$dec_st" >&2
        echo "--- multi-threaded ---" >&2
        cat "$dec_mt" >&2
        rm -f "$dec_st" "$dec_mt"
        exit 1
    fi
    rm -f "$dec_st" "$dec_mt"

    echo "▸ whole-script (parquet plugin, streamed scan across row-group dictionaries)"
    # Streaming makes a lazy source arrive one ROW GROUP at a time instead of as
    # one table (pipelined-execution plan, Phases 1-2). It is the DEFAULT, so
    # the comparison run is the one that opts out with IBEX_STREAM_SCAN=0 —
    # getting that backwards would compare streaming against streaming and pass
    # without testing anything.
    #
    # The Categorical column is the interesting case. Parquet writes one
    # dictionary per row group and the writer above builds these two to
    # DISAGREE — "gamma" sits at the code "alpha" occupies in the other group —
    # so a streamed chunk carries codes that mean nothing outside its own unit.
    # The scan operator remaps them onto a dictionary shared by all its chunks.
    # Without that remap this reports alpha 624288 and no gamma at all, with the
    # row count still right. Nothing in the PDS-H suite is dictionary-encoded,
    # so this is the only coverage that remap has.
    #
    # Written and read by two different scripts on purpose: only a batch-
    # eligible script reaches the streaming path, and one with a parquet::write
    # side effect is not one. The writer runs first for its file.
    "$BUILD_DIR/tools/ibex_eval" --plugin-path "$BUILD_DIR/tools" \
        "$IBEX_ROOT/tests/data/parquet_categorical_check.ibex" >/dev/null 2>&1
    str_off="$(mktemp)"
    str_on="$(mktemp)"
    IBEX_STREAM_SCAN=0 "$BUILD_DIR/tools/ibex_eval" --plugin-path "$BUILD_DIR/tools" \
        "$IBEX_ROOT/tests/data/parquet_stream_categorical_check.ibex" >"$str_off" 2>&1
    IBEX_STREAM_SCAN=1 IBEX_PROFILE_OPERATORS=1 "$BUILD_DIR/tools/ibex_eval" \
        --plugin-path "$BUILD_DIR/tools" \
        "$IBEX_ROOT/tests/data/parquet_stream_categorical_check.ibex" >"$str_on" 2>&1
    # A third run, streaming but NOT parallel. A serial scan decodes one unit
    # per window and never submits to the pool, which is a different control
    # path through the window loop and not a cosmetic difference: it is where
    # every unit after the first was once dropped, silently and with the row
    # count simply coming out short.
    str_serial="$(mktemp)"
    IBEX_STREAM_SCAN=1 IBEX_CORES=1 "$BUILD_DIR/tools/ibex_eval" \
        --plugin-path "$BUILD_DIR/tools" \
        "$IBEX_ROOT/tests/data/parquet_stream_categorical_check.ibex" >"$str_serial" 2>&1
    # An all-rejected streamed scan must still preserve its empty output
    # schema. Otherwise the source emits no chunks and MaterializeOperator
    # returns a column-less Table, unlike the eager path.
    empty_off="$(mktemp)"
    empty_on="$(mktemp)"
    IBEX_STREAM_SCAN=0 "$BUILD_DIR/tools/ibex_eval" --plugin-path "$BUILD_DIR/tools" \
        "$IBEX_ROOT/tests/data/parquet_stream_empty_check.ibex" >"$empty_off" 2>&1
    IBEX_STREAM_SCAN=1 "$BUILD_DIR/tools/ibex_eval" --plugin-path "$BUILD_DIR/tools" \
        "$IBEX_ROOT/tests/data/parquet_stream_empty_check.ibex" >"$empty_on" 2>&1
    rm -f "$IBEX_ROOT/tests/data/parquet_categorical_check_out.parquet"
    # The chunk count is the part that keeps this honest: without it a silently
    # declined stream (one chunk) would pass the comparison by being the same
    # code path. One chunk per row group: 1248576 rows in groups of 122880.
    if rg -n "error:" "$str_on" >/dev/null \
        || ! rg -n 'op="scan [^"]*" .*chunks=11 ' "$str_on" >/dev/null \
        || ! rg -n '"alpha" \| 524288' "$str_on" >/dev/null \
        || ! rg -n '"beta"\s+\| 624288' "$str_on" >/dev/null \
        || ! rg -n '"gamma" \| 100000' "$str_on" >/dev/null \
        || ! diff -q <(rg -v "^(profile |operator profile:)" "$str_off") \
                     <(rg -v "^(profile |operator profile:)" "$str_on") >/dev/null \
        || ! diff -q "$str_off" "$str_serial" >/dev/null \
        || rg -n "error:" "$empty_on" >/dev/null \
        || ! diff -q "$empty_off" "$empty_on" >/dev/null; then
        echo "--- materialized ---" >&2
        cat "$str_off" >&2
        echo "--- streamed ---" >&2
        cat "$str_on" >&2
        echo "--- streamed, serial ---" >&2
        cat "$str_serial" >&2
        echo "--- empty materialized ---" >&2
        cat "$empty_off" >&2
        echo "--- empty streamed ---" >&2
        cat "$empty_on" >&2
        rm -f "$str_off" "$str_on" "$str_serial" "$empty_off" "$empty_on"
        exit 1
    fi
    rm -f "$str_off" "$str_on" "$str_serial" "$empty_off" "$empty_on"

    echo "▸ whole-script (parquet plugin, fused key scan across row groups)"
    # Run through ibex_eval, not the REPL: the fused key scan only exists on the
    # whole-script planner's path (it comes from dynamic filter pushdown, which
    # needs the whole plan), and a `:load` in the REPL never reaches it.
    #
    # Run it twice, single- and multi-threaded, and require the SAME BYTES. The
    # scan hands one row group to each worker, so a merge in completion order
    # rather than file order would permute the selection — which changes the
    # key/payload totals but not the row count.
    scan_st="$(mktemp)"
    scan_mt="$(mktemp)"
    IBEX_CORES=1 "$BUILD_DIR/tools/ibex_eval" \
        --plugin-path "$BUILD_DIR/tools" "$IBEX_ROOT/tests/data/parquet_key_scan_check.ibex" \
        >"$scan_st" 2>&1
    IBEX_CORES=8 "$BUILD_DIR/tools/ibex_eval" \
        --plugin-path "$BUILD_DIR/tools" "$IBEX_ROOT/tests/data/parquet_key_scan_check.ibex" \
        >"$scan_mt" 2>&1
    rm -f "$IBEX_ROOT/tests/data/parquet_key_scan_facts.parquet" \
        "$IBEX_ROOT/tests/data/parquet_key_scan_dims.parquet"
    # 13 rows / key total 9916181 / payload total 44 — see the .ibex file for
    # where each number comes from.
    if rg -n "error:" "$scan_st" >/dev/null \
        || ! rg -n "\| 13 +\| 9916181 +\| 1 +\| 1300000 +\| 44 +\|" "$scan_st" >/dev/null \
        || ! diff -q "$scan_st" "$scan_mt" >/dev/null; then
        echo "--- single-threaded ---" >&2
        cat "$scan_st" >&2
        echo "--- multi-threaded ---" >&2
        cat "$scan_mt" >&2
        rm -f "$scan_st" "$scan_mt"
        exit 1
    fi
    rm -f "$scan_st" "$scan_mt"

    echo "▸ whole-script (parquet plugin, fused string filter across row groups)"
    # Same shape for the `like` a query never reads its column outside the
    # filter: matched inside the decoder, one row group per worker. Run
    # single- and multi-threaded and require the SAME BYTES, because a merge in
    # completion order would permute the selection and move the id total.
    #
    # The profile is checked too, not only the answer: without the fused scan
    # this query still returns exactly these numbers, just by materializing the
    # text column first. "source string filter scan" is what says the
    # optimization ran at all.
    str_st="$(mktemp)"
    str_mt="$(mktemp)"
    IBEX_CORES=1 IBEX_PROFILE_OPERATORS=1 "$BUILD_DIR/tools/ibex_eval" \
        --plugin-path "$BUILD_DIR/tools" "$IBEX_ROOT/tests/data/parquet_string_filter_check.ibex" \
        >"$str_st" 2>&1
    IBEX_CORES=8 "$BUILD_DIR/tools/ibex_eval" \
        --plugin-path "$BUILD_DIR/tools" "$IBEX_ROOT/tests/data/parquet_string_filter_check.ibex" \
        >"$str_mt" 2>&1
    rm -f "$IBEX_ROOT/tests/data/parquet_string_filter.parquet"
    # 1114286 rows / id total 724286828571 — see the .ibex file for the
    # arithmetic behind both.
    if rg -n "error:" "$str_st" >/dev/null \
        || ! rg -n "source string filter scan" "$str_st" >/dev/null \
        || ! rg -n "\| 1114286 +\| 724286828571 +\| 1 +\| 1300000 +\|" "$str_st" >/dev/null \
        || ! diff -q <(rg -v "^(operator )?profile" "$str_st") "$str_mt" >/dev/null; then
        echo "--- single-threaded ---" >&2
        cat "$str_st" >&2
        echo "--- multi-threaded ---" >&2
        cat "$str_mt" >&2
        rm -f "$str_st" "$str_mt"
        exit 1
    fi
    rm -f "$str_st" "$str_mt"

    if command -v uv >/dev/null 2>&1; then
        echo "▸ whole-script (parquet plugin, fused string filter over a nullable column)"
        # The fixture needs pyarrow to write a PLAIN *nullable* string column
        # over several row groups; parquet::write cannot. Nulls send the fused
        # scan down its level-aware branch, where values arrive compacted and
        # definition levels map them back to rows.
        uv run --project "$IBEX_ROOT" python \
            "$IBEX_ROOT/tests/data/gen_parquet_string_filter_nulls.py" \
            "$IBEX_ROOT/tests/data/parquet_string_filter_nulls_out.parquet" >/dev/null
        null_out="$(mktemp)"
        IBEX_PROFILE_OPERATORS=1 "$BUILD_DIR/tools/ibex_eval" \
            --plugin-path "$BUILD_DIR/tools" \
            "$IBEX_ROOT/tests/data/parquet_string_filter_nulls_check.ibex" >"$null_out" 2>&1
        rm -f "$IBEX_ROOT/tests/data/parquet_string_filter_nulls_out.parquet"
        # 400 + 800 = 1200 of 1500 rows; the 300 null rows fail both polarities.
        if rg -n "error:" "$null_out" >/dev/null \
            || ! rg -n "source string filter scan" "$null_out" >/dev/null \
            || ! rg -n "\| 400 +\| 300000 +\| 800 +\| 600000 +\|" "$null_out" >/dev/null; then
            cat "$null_out" >&2
            rm -f "$null_out"
            exit 1
        fi
        rm -f "$null_out"

        echo "▸ whole-script (parquet plugin, join-key filters over Date, Timestamp, Bool and String keys)"
        # A filtered build side publishes its keys into the probe scan as
        # `join_key_domain` integers: Date as days, Timestamp as nanoseconds,
        # Bool as 0/1, a String key as an exact string set (a dictionary-encoded
        # column reads back as Categorical, a PLAIN one as String; both filter
        # after decoding the key). The reader fuses the test into its decoder only where the
        # stored value already is that integer (DATE32, TIMESTAMP(NANO)); a
        # TIMESTAMP(MICRO) key must decline and filter after decoding. A wrong
        # domain drops join rows (letting MICRO fuse returned 98 of 989), so the
        # answers are the check. One join per script: a deferred probe is a
        # whole-script plan decision, and joins inside `rbind` arguments never
        # get one. 1 and 8 cores must print the same bytes.
        uv run --project "$IBEX_ROOT" python \
            "$IBEX_ROOT/tests/data/gen_parquet_join_key_types.py" "$IBEX_ROOT/tests/data" >/dev/null
        # Expected, from the generator: 989 rows, payload 48996275, build keys
        # 22275 for each keyed join; the Bool build row matches every 100th row.
        for case in "date|build|bd = d|989 48996275 22275" \
            "timestamp_ns|build|btsn = tsn|989 48996275 22275" \
            "timestamp_us|build|btsu = tsu|989 48996275 22275" \
            "bool|build[filter bb]|bb = b|1000 49950000 0" \
            "string_dictionary|build|bs = s|989 48996275 22275" \
            "string_plain|build|bs = sp|989 48996275 22275"; do
            IFS='|' read -r kind build_expr keys expected <<<"$case"
            key_script="$(mktemp --suffix=.ibex)"
            cat >"$key_script" <<IBEX
extern fn parquet::read(path: String) -> DataFrame from "parquet.hpp";
let build = parquet::read("$IBEX_ROOT/tests/data/parquet_join_key_build_out.parquet")[filter pick];
let probe = parquet::read("$IBEX_ROOT/tests/data/parquet_join_key_probe_out.parquet");
($build_expr join probe on { $keys })[select { n = count(), total = sum(payload), keys = sum(bk) }];
IBEX
            key_st="$(mktemp)"
            key_mt="$(mktemp)"
            IBEX_CORES=1 "$BUILD_DIR/tools/ibex_eval" --plugin-path "$BUILD_DIR/tools" \
                "$key_script" >"$key_st" 2>&1
            IBEX_CORES=8 "$BUILD_DIR/tools/ibex_eval" --plugin-path "$BUILD_DIR/tools" \
                "$key_script" >"$key_mt" 2>&1
            read -r n total key_sum <<<"$expected"
            if rg -n "error:" "$key_st" >/dev/null \
                || ! rg -n "\| $n +\| $total +\| $key_sum +\|" "$key_st" >/dev/null \
                || ! diff -q "$key_st" "$key_mt" >/dev/null; then
                echo "--- $kind (expected $expected) ---" >&2
                cat "$key_st" "$key_mt" >&2
                rm -f "$key_script" "$key_st" "$key_mt" \
                    "$IBEX_ROOT"/tests/data/parquet_join_key_*_out.parquet
                exit 1
            fi
            rm -f "$key_script" "$key_st" "$key_mt"
        done
        rm -f "$IBEX_ROOT"/tests/data/parquet_join_key_*_out.parquet

        echo "▸ whole-script (parquet plugin, a file written by Polars)"
        # The PDS-H benchmark data is written by Polars, whose files differ
        # from Arrow's: no per-page encoding stats (a dictionary column is
        # still read as Categorical, its pages checked as they decode), a
        # dense read of a dictionary column decoding to more characters than
        # its chunk stores (now covered by the fallback step below), and
        # ZSTD string pages read in stripes. IBEX_CORES=8 so the fused string
        # filter stripes its pages even on a small runner.
        uv run --project "$IBEX_ROOT" python \
            "$IBEX_ROOT/tests/data/gen_parquet_polars_writer.py" \
            "$IBEX_ROOT/tests/data/parquet_polars_writer_out.parquet" >/dev/null
        polars_out="$(mktemp)"
        IBEX_CORES=8 IBEX_DICT_ENTRY_DEBUG=1 "$BUILD_DIR/tools/ibex_eval" \
            --plugin-path "$BUILD_DIR/tools" \
            "$IBEX_ROOT/tests/data/parquet_polars_writer_check.ibex" >"$polars_out" 2>&1
        # Five segments of 40,000 rows, 20,000 past row 100,000, 28,572 needles,
        # with `seg` read as Categorical despite the missing encoding stats.
        if rg -n "error:" "$polars_out" >/dev/null \
            || [[ "$(rg -c '\| 40000 +\| 20000 +\| 28572 +\|' "$polars_out")" != "5" ]] \
            || ! rg -n 'col=seg .*-> categorical' "$polars_out" >/dev/null; then
            cat "$polars_out" >&2
            rm -f "$polars_out" "$IBEX_ROOT/tests/data/parquet_polars_writer_out.parquet"
            exit 1
        fi
        rm -f "$polars_out" "$IBEX_ROOT/tests/data/parquet_polars_writer_out.parquet"

        echo "▸ whole-script (parquet plugin, streaming units spanning several row groups)"
        # Small row groups are coalesced into units of about rows/64, so a unit
        # is a RANGE of row groups. 320 groups of 14,000 rows make 64 units of
        # five groups each: the scan must stream exactly 64 chunks (one per
        # row group would be 320), and the fused `like` must stripe a
        # multi-group unit across the pool (its pool work stays zero when it
        # falls back to the serial per-unit scan). IBEX_CORES=4 on purpose:
        # the stripe target is the core count, and only a target below the
        # unit's five groups leaves one stripe per group — the shape that used
        # to decline. Single- and multi-threaded runs must agree byte for byte.
        uv run --project "$IBEX_ROOT" python \
            "$IBEX_ROOT/tests/data/gen_parquet_coalesced_units.py" \
            "$IBEX_ROOT/tests/data/parquet_coalesced_units_out.parquet" >/dev/null
        cu_st="$(mktemp)"
        cu_mt="$(mktemp)"
        cu_tot="$(mktemp)"
        IBEX_CORES=1 "$BUILD_DIR/tools/ibex_eval" \
            --plugin-path "$BUILD_DIR/tools" \
            "$IBEX_ROOT/tests/data/parquet_coalesced_units_check.ibex" >"$cu_st" 2>&1
        IBEX_CORES=4 IBEX_PROFILE_OPERATORS=1 "$BUILD_DIR/tools/ibex_eval" \
            --plugin-path "$BUILD_DIR/tools" \
            "$IBEX_ROOT/tests/data/parquet_coalesced_units_check.ibex" >"$cu_mt" 2>&1
        IBEX_CORES=8 IBEX_PROFILE_OPERATORS=1 "$BUILD_DIR/tools/ibex_eval" \
            --plugin-path "$BUILD_DIR/tools" \
            "$IBEX_ROOT/tests/data/parquet_coalesced_units_totals.ibex" >"$cu_tot" 2>&1
        rm -f "$IBEX_ROOT/tests/data/parquet_coalesced_units_out.parquet"
        # Constants printed by the generator: k=0 is 212,746 needles past row
        # 12,345 summing to 477,863,789,193; the file sums id to n(n-1)/2.
        if rg -n "error:" "$cu_st" "$cu_mt" "$cu_tot" >/dev/null \
            || ! rg -n "\| 0 +\| 212746 +\| 477863789193 +\|" "$cu_st" >/dev/null \
            || ! rg -n "\| 6 +\| 212746 +\| 477865065669 +\|" "$cu_st" >/dev/null \
            || ! diff -q "$cu_st" <(rg -v "^(operator )?profile" "$cu_mt") >/dev/null \
            || ! rg -n 'op="scan [^"]*".* chunks=64 ' "$cu_mt" >/dev/null \
            || ! rg -n 'op="source string filter scan".* pool_work_ms=[1-9]' "$cu_mt" >/dev/null \
            || ! rg -n "\| 4480000 +\| 10035197760000 +\| 4479999 +\| 1680000 +\|" "$cu_tot" >/dev/null \
            || ! rg -n 'op="scan [^"]*".* chunks=64 ' "$cu_tot" >/dev/null; then
            echo "--- single-threaded ---" >&2
            cat "$cu_st" >&2
            echo "--- multi-threaded ---" >&2
            cat "$cu_mt" >&2
            echo "--- totals ---" >&2
            cat "$cu_tot" >&2
            rm -f "$cu_st" "$cu_mt" "$cu_tot"
            exit 1
        fi
        rm -f "$cu_st" "$cu_mt" "$cu_tot"

        echo "▸ whole-script (parquet plugin, a dictionary chunk that falls back to PLAIN)"
        # A stats-less dictionary column is read as Categorical, and a page
        # that fell back to PLAIN mid-chunk has its values interned. No writer
        # at hand is both stats-less and falls back, so this pyarrow file has
        # the stats and IBEX_PARQUET_IGNORE_ENCODING_STATS hides them. With
        # them honoured `seg` reads dense: the proof that the pages fall back,
        # and the dense decode of a dictionary chunk whose strings (1.4 MB)
        # outgrow its uncompressed bytes (0.95 MB), which the Polars fixture
        # covered while its `seg` still read dense.
        uv run --project "$IBEX_ROOT" python \
            "$IBEX_ROOT/tests/data/gen_parquet_dictionary_fallback.py" \
            "$IBEX_ROOT/tests/data/parquet_dictionary_fallback_out.parquet"
        fallback_out="$(mktemp)"
        for mode in honoured ignored; do
            if [[ "$mode" == ignored ]]; then
                want='col=seg .*-> categorical'
                export IBEX_PARQUET_IGNORE_ENCODING_STATS=1
            else
                want='col=seg .*-> dense'
            fi
            IBEX_CORES=8 IBEX_DICT_ENTRY_DEBUG=1 "$BUILD_DIR/tools/ibex_eval" \
                --plugin-path "$BUILD_DIR/tools" \
                "$IBEX_ROOT/tests/data/parquet_dictionary_fallback_check.ibex" \
                >"$fallback_out" 2>&1
            unset IBEX_PARQUET_IGNORE_ENCODING_STATS
            # 2,000 codes of 25 rows past the selection; 2,000 of 50 and five
            # segments of 20,000 over the whole column.
            if rg -n "error:" "$fallback_out" >/dev/null \
                || ! rg -n "$want" "$fallback_out" >/dev/null \
                || ! rg -n '\| 25 +\| 2000 +\|' "$fallback_out" >/dev/null \
                || ! rg -n '\| 50 +\| 2000 +\|' "$fallback_out" >/dev/null \
                || ! rg -n '\| 20000 +\| 5 +\|' "$fallback_out" >/dev/null; then
                echo "stats $mode:" >&2
                cat "$fallback_out" >&2
                rm -f "$fallback_out" "$IBEX_ROOT/tests/data/parquet_dictionary_fallback_out.parquet"
                exit 1
            fi
        done
        rm -f "$fallback_out" "$IBEX_ROOT/tests/data/parquet_dictionary_fallback_out.parquet"
    fi
fi

if [[ "$SKIP_COMPILE" == false ]]; then
    echo "▸ transpile (csv)"
    out_cpp="$(mktemp --suffix=.cpp)"
    "$BUILD_DIR/tools/ibex_compile" "$IBEX_ROOT/tests/data/compile_csv.ibex" -o "$out_cpp"
    rg -n "csv::read\\(\\\"data/iris.csv\\\"\\)" "$out_cpp" >/dev/null
    rm -f "$out_cpp"

    echo "▸ transpile (parquet)"
    out_cpp="$(mktemp --suffix=.cpp)"
    "$BUILD_DIR/tools/ibex_compile" "$IBEX_ROOT/tests/data/compile_parquet.ibex" -o "$out_cpp"
    rg -n "parquet::read\\(\\\"data/flights-1m.parquet\\\"\\)" "$out_cpp" >/dev/null
    rm -f "$out_cpp"

    echo "▸ transpile (map clause)"
    out_cpp="$(mktemp --suffix=.cpp)"
    "$BUILD_DIR/tools/ibex_compile" "$IBEX_ROOT/tests/data/compile_map.ibex" -o "$out_cpp"
    rg -n "ibex::ops::map\\(" "$out_cpp" >/dev/null
    rm -f "$out_cpp"

    echo "▸ transpile (scalar() extern argument)"
    out_cpp="$(mktemp --suffix=.cpp)"
    "$BUILD_DIR/tools/ibex_compile" "$IBEX_ROOT/tests/data/compile_scalar_arg.ibex" -o "$out_cpp"
    rg -n "csv::read\\(ibex::ops::scalar_arg\\(" "$out_cpp" >/dev/null
    rm -f "$out_cpp"

    echo "▸ transpile + run (args::parse forwards argv)"
    pa_cpp="$(mktemp --suffix=.cpp)"
    pa_bin="$(mktemp -u)"
    "$BUILD_DIR/tools/ibex_compile" "$IBEX_ROOT/tests/data/compile_parse_args.ibex" -o "$pa_cpp"
    rg -n "int main\\(int argc, char\\*\\* argv\\)" "$pa_cpp" >/dev/null
    rg -n "ibex::ops::forward_cli_args\\(argc, argv\\)" "$pa_cpp" >/dev/null
    "$CXX" -std=c++23 \
        -I"$IBEX_ROOT/include" -I"$IBEX_ROOT/libraries" -I"$IBEX_ROOT/libs/args" \
        -isystem "$BUILD_DIR/_deps/robin_hood-src/src/include" \
        "$pa_cpp" \
        "$BUILD_DIR/src/runtime/libibex_runtime.a" "$BUILD_DIR/src/parser/libibex_parser.a" \
        "$BUILD_DIR/src/ir/libibex_ir.a" "$BUILD_DIR/src/core/libibex_core.a" \
        -o "$pa_bin"
    pa_default="$("$pa_bin")"
    pa_cli="$("$pa_bin" --limit 3 --tag hello)"
    if ! grep -q '"base"' <<<"$pa_default" || [[ "$(grep -c '^|' <<<"$pa_default")" -ne 3 ]]; then
        echo "error: args::parse default run wrong:" >&2; echo "$pa_default" >&2; exit 1
    fi
    if ! grep -q '"hello"' <<<"$pa_cli" || [[ "$(grep -c '^|' <<<"$pa_cli")" -ne 4 ]]; then
        echo "error: args::parse argv run wrong:" >&2; echo "$pa_cli" >&2; exit 1
    fi
    rm -f "$pa_cpp" "$pa_bin"

    echo "▸ transpile (parquet https)"
    out_cpp="$(mktemp --suffix=.cpp)"
    "$BUILD_DIR/tools/ibex_compile" "$IBEX_ROOT/tests/data/compile_parquet_https.ibex" -o "$out_cpp"
    rg -n "parquet::read\\(\\\"https://data.example.com/flights-1m.parquet\\\"\\)" "$out_cpp" >/dev/null
    rm -f "$out_cpp"

    # A connection in a compiled program: built with ibex-build.sh, which links the
    # ADBC client library, and run against the SQLite driver the build found.
    sqlite_driver="$(sed -n 's/^ADBC_DRIVER_SQLITE_LIBRARY:FILEPATH=//p' "$BUILD_DIR/CMakeCache.txt")"
    if [[ -n "$sqlite_driver" && -f "$sqlite_driver" && -f "$BUILD_DIR/libs/adbc/libibex_adbc.a" ]]; then
        echo "▸ transpile + run (ADBC connection and function)"
        adbc_ibex="$(mktemp --suffix=.ibex)"
        adbc_bin="$(mktemp -u)"
        sed "s#@SQLITE_DRIVER@#$sqlite_driver#g" "$IBEX_ROOT/tests/data/compile_adbc.ibex" >"$adbc_ibex"
        BUILD_DIR="$BUILD_DIR" "$IBEX_ROOT/scripts/ibex-build.sh" "$adbc_ibex" -o "$adbc_bin" >/dev/null
        adbc_out="$("$adbc_bin")"
        if ! grep -q '| 12' <<<"$adbc_out"; then
            echo "error: ADBC compiled program printed the wrong total:" >&2
            echo "$adbc_out" >&2
            exit 1
        fi
        rm -f "$adbc_ibex" "$adbc_bin"
    else
        echo "▸ skip ADBC transpile (no SQLite driver or ibex_adbc library)"
    fi

    echo "▸ transpile (parquet s3)"
    out_cpp="$(mktemp --suffix=.cpp)"
    "$BUILD_DIR/tools/ibex_compile" "$IBEX_ROOT/tests/data/compile_parquet_s3.ibex" -o "$out_cpp"
    rg -n "parquet::read\\(\\\"s3://market-data/flights-1m.parquet\\?region=us-east-1\\\"\\)" "$out_cpp" >/dev/null
    rm -f "$out_cpp"
fi

echo "✓ e2e checks passed"
