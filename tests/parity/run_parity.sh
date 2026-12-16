#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build}"
CXX="${CXX:-clang++}"
PARITY_CXXFLAGS="${PARITY_CXXFLAGS:-}"
PARITY_LDFLAGS="${PARITY_LDFLAGS:-}"

detect_cxx_std_flag() {
    local candidate
    for candidate in c++23 gnu++23 c++2b gnu++2b; do
        if printf 'int main() { return 0; }\n' | "$CXX" -x c++ -std="$candidate" - -o /dev/null >/dev/null 2>&1; then
            printf '%s' "$candidate"
            return 0
        fi
    done
    echo "error: unable to find a supported C++23-or-newer standard flag for $CXX" >&2
    return 1
}

CXX_STD_FLAG="$(detect_cxx_std_flag)"

cxx_is_clang() {
    "$CXX" --version 2>/dev/null | grep -qi clang
}

# Some upstream Clang + libstdc++ combinations (e.g. clang-18 in the
# clang-werror CI job) reject <expected> unless __cpp_concepts is forced to
# 202002L. CMake's ibex_compiler_options target carries this workaround (see
# cmake/CompilerOptions.cmake), but this script compiles standalone via a raw
# $CXX invocation, so it has to detect and apply it independently.
std_expected_works() {
    printf '#include <expected>\nint main() { std::expected<int, int> x = 1; return *x; }\n' \
        | "$CXX" -x c++ -std="$CXX_STD_FLAG" - -o /dev/null >/dev/null 2>&1
}

CONCEPTS_WORKAROUND=()
if ! std_expected_works; then
    CONCEPTS_WORKAROUND=(-D__cpp_concepts=202002L -Wno-builtin-macro-redefined)
fi

EXTRA_CXXFLAGS=()
if ((${#CONCEPTS_WORKAROUND[@]})); then
    EXTRA_CXXFLAGS+=("${CONCEPTS_WORKAROUND[@]}")
fi
if [[ -n "$PARITY_CXXFLAGS" ]]; then
    # shellcheck disable=SC2206
    EXTRA_CXXFLAGS+=($PARITY_CXXFLAGS)
fi

EXTRA_LDFLAGS=()
if [[ -n "$PARITY_LDFLAGS" ]]; then
    # shellcheck disable=SC2206
    EXTRA_LDFLAGS=($PARITY_LDFLAGS)
fi

IBEX_EVAL="$BUILD_DIR/tools/ibex_eval"
IBEX_COMPILE="$BUILD_DIR/tools/ibex_compile"
STRUCTURED_RUNNER="$SCRIPT_DIR/structured_runner.cpp"
CASES_DIR="$SCRIPT_DIR/cases"

if [[ ! -x "$IBEX_EVAL" ]]; then
    echo "error: ibex_eval not found at $IBEX_EVAL" >&2
    exit 1
fi
if [[ ! -x "$IBEX_COMPILE" ]]; then
    echo "error: ibex_compile not found at $IBEX_COMPILE" >&2
    exit 1
fi

IBEX_INCS=(
    "-I$ROOT_DIR/include"
    "-I$ROOT_DIR/libraries"
    "-isystem"
    "$BUILD_DIR/_deps/robin_hood-src/src/include"
)

if [[ -d "$ROOT_DIR/libs" ]]; then
    while IFS= read -r -d '' lib_dir; do
        IBEX_INCS+=("-I$lib_dir")
    done < <(find "$ROOT_DIR/libs" -mindepth 1 -maxdepth 1 -type d -print0)
fi

IBEX_LIBS=(
    "$BUILD_DIR/src/runtime/libibex_runtime.a"
    "$BUILD_DIR/src/parser/libibex_parser.a"
    "$BUILD_DIR/src/ir/libibex_ir.a"
    "$BUILD_DIR/src/core/libibex_core.a"
)

TMPDIR_WORK="$(mktemp -d)"
# bash 3.2 (macOS) can abort on an error and still exit 0 once an EXIT trap has
# run, so only a script that reached its last line may report success.
completed=0
cleanup() {
    local status=$?
    rm -rf "$TMPDIR_WORK"
    if ((!completed && status == 0)); then
        echo "parity: script stopped before running every case" >&2
        status=1
    fi
    exit "$status"
}
trap cleanup EXIT
# Each case's binary is deleted as soon as it has run. A debug binary statically
# links the runtime (and Arrow, for the ADBC cases), so keeping all ~70 until
# exit outgrew a tmpfs /tmp (7.8G) and failed the suite at link time with
# "No space left on device".

# Conformance gate (see cases/README.md): every `<name>.ibex` the interpreter
# runs must also transpile+match on ibex_compile, OR carry a sibling
# `<name>.unsupported` marker whose first line is a one-line reason. A marked
# case is checked two ways instead — the interpreter must still accept it, and
# ibex_compile must still reject it (a marker that has gone stale fails the
# suite so it gets deleted). An unmarked case that does not transpile fails with
# instructions.
# PARITY_INJECT_SEEDS=N also runs every case with its Table literals
# poisoned (the runner's `@inject`); the cases are then compiled marking their
# literals as possible poison sources, as the interpreter marks them.
# PARITY_COMPILED_REWRITES=0 compiles every case without the plan rewrites
# that move filters, limits and keys (IBEX_PLAN_REWRITES=0, see
# ir/optimizer.hpp); PARITY_INTERPRETER_REWRITES=0 runs the interpreter side
# (the runner, and ibex_eval for effect cases) without them. Both default to 1.
# When the two sides plan differently, a case whose outcome -- its table, or
# whether it fails -- depends on the plan fails as a parity mismatch (which
# panic a failing query reports may differ between plans). With both 0 the
# sides run the same unrewritten plan and are compared as strictly as by
# default. PARITY_NO_REWRITES=1 means PARITY_COMPILED_REWRITES=0. Combine
# with PARITY_INJECT_SEEDS to check poisoned inputs too.
PARITY_COMPILED_REWRITES="${PARITY_COMPILED_REWRITES:-1}"
PARITY_INTERPRETER_REWRITES="${PARITY_INTERPRETER_REWRITES:-1}"
if [[ "${PARITY_NO_REWRITES:-0}" == 1 ]]; then
    PARITY_COMPILED_REWRITES=0
fi
for setting in PARITY_COMPILED_REWRITES PARITY_INTERPRETER_REWRITES; do
    if [[ "${!setting}" != 0 && "${!setting}" != 1 ]]; then
        echo "error: $setting must be 0 or 1, not '${!setting}'" >&2
        exit 1
    fi
done
# An IBEX_PLAN_REWRITES from the caller's environment must not override
# either setting. The transpiled program was planned by ibex_compile, so the
# variable reaches only the interpreter side when the case runs.
COMPILE_ENV=(env -u IBEX_PLAN_REWRITES)
if [[ "$PARITY_COMPILED_REWRITES" == 0 ]]; then
    COMPILE_ENV=(env IBEX_PLAN_REWRITES=0)
fi
INTERPRET_ENV=(env -u IBEX_PLAN_REWRITES)
if [[ "$PARITY_INTERPRETER_REWRITES" == 0 ]]; then
    INTERPRET_ENV=(env IBEX_PLAN_REWRITES=0)
fi
if [[ "$PARITY_COMPILED_REWRITES" != "$PARITY_INTERPRETER_REWRITES" ]]; then
    # Two plans may differ in which columns carry an all-valid bitmap.
    export IBEX_PARITY_VALUES_ONLY=1
    # Two plans may collect different panics of a query that fails either way.
    export IBEX_PARITY_ANY_PANIC=1
fi
INJECT_SPECS=()
INJECT_COMPILE_FLAGS=()
if ((${PARITY_INJECT_SEEDS:-0} > 0)); then
    INJECT_COMPILE_FLAGS=(--poison-literals)
    for ((seed = 1; seed <= PARITY_INJECT_SEEDS; ++seed)); do
        INJECT_SPECS+=("$seed,cells" "$seed,columns")
    done
fi

fail=0

# The structured runner is the same for every case: compile it once.
RUNNER_OBJ="$TMPDIR_WORK/structured_runner.o"
"$CXX" ${EXTRA_CXXFLAGS[@]+"${EXTRA_CXXFLAGS[@]}"} -std="$CXX_STD_FLAG" "${IBEX_INCS[@]}" \
    -c "$STRUCTURED_RUNNER" -o "$RUNNER_OBJ"

# lld when one is installed: every case links the whole runtime statically,
# which lld does about 8x faster than GNU ld (2.3 s -> 0.3 s a case, with
# the sanitizers, measured 2026-12-16). Clang finds a versioned one
# (`ld.lld-23`) only by path; g++ only a plain `ld.lld` on PATH. A probe
# link with this run's flags picks the first that works; otherwise the
# toolchain's own linker. PARITY_LINKER=default skips the search.
LINKER_FLAGS=()
linker_works() {
    printf 'int main() { return 0; }\n' |
        "$CXX" ${EXTRA_CXXFLAGS[@]+"${EXTRA_CXXFLAGS[@]}"} -x c++ - "$@" \
            ${EXTRA_LDFLAGS[@]+"${EXTRA_LDFLAGS[@]}"} -o "$TMPDIR_WORK/linker_probe" >/dev/null 2>&1
}
if [[ "${PARITY_LINKER:-}" != default ]]; then
    if cxx_is_clang; then
        while IFS= read -r lld; do
            lld_path="$(command -v "$lld" || true)"
            if [[ -n "$lld_path" ]] && linker_works --ld-path="$lld_path"; then
                LINKER_FLAGS=(--ld-path="$lld_path")
                break
            fi
        done < <(compgen -c ld.lld | sort -u | sort -rV)
    elif command -v ld.lld >/dev/null 2>&1 && linker_works -fuse-ld=lld; then
        LINKER_FLAGS=(-fuse-ld=lld)
    fi
fi
rm -f "$TMPDIR_WORK/linker_probe"

# A precompiled header of what every transpiled case includes, with clang:
# a case is a few dozen lines, so its compile is almost all header parsing
# (3.9 s -> 1.35 s a case; the header itself is built once, 3.7 s). The list
# follows the emitter's includes; a header it misses is still parsed, only
# slower. A header that fails to build leaves the plain compile.
# PARITY_PCH=0 skips it. The effect cases compile with other include paths
# and plugin headers, so they do not use it.
PCH_FLAGS=()
if [[ "${PARITY_PCH:-1}" != 0 ]] && cxx_is_clang; then
    PCH_HEADER="$TMPDIR_WORK/parity_pch.hpp"
    printf '%s\n' '#include <ibex/runtime/ops.hpp>' '#include <ibex/runtime/env.hpp>' \
        '#include <ibex/runtime/extern_registry.hpp>' >"$PCH_HEADER"
    if "$CXX" ${EXTRA_CXXFLAGS[@]+"${EXTRA_CXXFLAGS[@]}"} -std="$CXX_STD_FLAG" "${IBEX_INCS[@]}" \
        -x c++-header "$PCH_HEADER" -o "$PCH_HEADER.pch" >/dev/null 2>&1; then
        PCH_FLAGS=(-include-pch "$PCH_HEADER.pch")
    fi
fi

# One case: its messages go to $name.out / $name.err and its verdict to
# $name.status (0 or 1), so cases can run side by side and be reported in order.
run_case() {
    local case_file="$1"
    local name
    name="$(basename "${case_file%.ibex}")"
    local cpp_file="$TMPDIR_WORK/$name.cpp"
    local bin_file="$TMPDIR_WORK/$name.bin"
    local marker="$CASES_DIR/$name.unsupported"
    local compile_err="$TMPDIR_WORK/$name.compile.err"
    local status=0
    {
        if [[ -f "$marker" ]]; then
            local reason
            reason="$(head -n 1 "$marker")"
            if ! "$IBEX_EVAL" "$case_file" >/dev/null 2>&1; then
                echo "parity: $name is marked .unsupported but the interpreter rejects it" >&2
                echo "    marker reason: $reason" >&2
                echo "    a parity case must be valid Ibex the interpreter runs" >&2
                status=1
            elif "$IBEX_COMPILE" "$case_file" --table-entry-point -o "$cpp_file" >/dev/null 2>&1; then
                echo "parity: $name.unsupported is STALE — ibex_compile now handles this case" >&2
                echo "    delete tests/parity/cases/$name.unsupported and let the case run for real" >&2
                status=1
            else
                echo "parity skip: $name (unsupported: $reason)"
            fi
        elif ! ${COMPILE_ENV[@]+"${COMPILE_ENV[@]}"} "$IBEX_COMPILE" "$case_file" --table-entry-point \
            ${INJECT_COMPILE_FLAGS[@]+"${INJECT_COMPILE_FLAGS[@]}"} \
            -o "$cpp_file" 2>"$compile_err"; then
            echo "parity: $name does not transpile —" >&2
            sed 's/^/    /' "$compile_err" >&2
            echo "    fix ibex_compile, or add tests/parity/cases/$name.unsupported" >&2
            echo "    with a one-line reason (see cases/README.md)" >&2
            status=1
        elif ! "$CXX" ${EXTRA_CXXFLAGS[@]+"${EXTRA_CXXFLAGS[@]}"} -std="$CXX_STD_FLAG" \
            "${IBEX_INCS[@]}" ${PCH_FLAGS[@]+"${PCH_FLAGS[@]}"} -c "$cpp_file" -o "$TMPDIR_WORK/$name.o" ||
            ! "$CXX" "$TMPDIR_WORK/$name.o" "$RUNNER_OBJ" "${IBEX_LIBS[@]}" \
                ${EXTRA_LDFLAGS[@]+"${EXTRA_LDFLAGS[@]}"} ${LINKER_FLAGS[@]+"${LINKER_FLAGS[@]}"} \
                -o "$bin_file"; then
            echo "parity: $name failed to build" >&2
            status=1
        else
            # A `<name>.fails` marker: the case must fail on both sides, with an
            # error containing the marker's first line.
            # A `<name>.expected` file: the case must give the table it evaluates to.
            local expected_error=()
            local expected_result=()
            if [[ -f "$CASES_DIR/$name.fails" ]]; then
                expected_error=("$(head -n 1 "$CASES_DIR/$name.fails")")
            elif [[ -f "$CASES_DIR/$name.expected" ]]; then
                expected_result=(@expected "$CASES_DIR/$name.expected")
            fi
            if ! "${INTERPRET_ENV[@]}" "$bin_file" "$case_file" ${expected_error[@]+"${expected_error[@]}"} \
                ${expected_result[@]+"${expected_result[@]}"}; then
                echo "parity mismatch: $name" >&2
                status=1
            else
                echo "parity ok: $name"
            fi
            # Poison injection (PARITY_INJECT_SEEDS=N): the case's literals
            # poisoned by seeds 1..N, cell by cell and whole columns. See
            # structured_runner.cpp.
            if ((${#INJECT_SPECS[@]})) && ((${#expected_error[@]} == 0)); then
                if ! "${INTERPRET_ENV[@]}" "$bin_file" "$case_file" @inject "${INJECT_SPECS[@]}"; then
                    echo "parity injection mismatch: $name" >&2
                    status=1
                else
                    echo "parity injection ok: $name"
                fi
            fi
        fi
    } >"$TMPDIR_WORK/$name.out" 2>"$TMPDIR_WORK/$name.err"
    # Each case's binary and object are deleted as soon as it has run.
    rm -f "$bin_file" "$TMPDIR_WORK/$name.o"
    echo "$status" >"$TMPDIR_WORK/$name.status"
}

# Cases run PARITY_JOBS at a time (each is a compile and a link, so it is the
# build that decides the speed); their messages are printed in case order.
# Default: half the CPUs, at least 4 and at most 8. A case peaks under 1 GB
# (0.4 GB compiling, 0.7 GB linking, with the sanitizers), so 8 stay well
# inside a 16 GB box.
cpus="$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 8)"
default_jobs=$((cpus / 2))
if ((default_jobs < 4)); then
    default_jobs=4
elif ((default_jobs > 8)); then
    default_jobs=8
fi
PARITY_JOBS="${PARITY_JOBS:-$default_jobs}"
case_names=()
for case_file in "$CASES_DIR"/*.ibex; do
    name="$(basename "${case_file%.ibex}")"
    if [[ -n "${PARITY_CASE:-}" && "$name" != "$PARITY_CASE" ]]; then
        continue
    fi
    case_names+=("$name")
    while (($(jobs -rp | wc -l) >= PARITY_JOBS)); do
        wait -n || true
    done
    run_case "$case_file" &
done
wait || true
for name in ${case_names[@]+"${case_names[@]}"}; do
    cat "$TMPDIR_WORK/$name.out"
    cat "$TMPDIR_WORK/$name.err" >&2
    if [[ "$(cat "$TMPDIR_WORK/$name.status" 2>/dev/null || echo 1)" != 0 ]]; then
        fail=1
    fi
done

# Effect cases: scripts whose statements have effects (a table sink between two
# reads), where the order the statements run in is the thing under test. The
# table comparison above cannot see it, so run the transpiled program and the
# interpreter and compare what each prints. A case reads back what it writes, so
# a statement that ran out of order changes the printed table.
EFFECT_CASES_DIR="$SCRIPT_DIR/effect_cases"
SQLITE_DRIVER="$(sed -n 's/^ADBC_DRIVER_SQLITE_LIBRARY:FILEPATH=//p' "$BUILD_DIR/CMakeCache.txt" 2>/dev/null)"
FAST_FLOAT_INC="$BUILD_DIR/_deps/fast_float-src/include"
# Test-only plugin headers (parity_scalar.hpp): the interpreter side loads
# their plugins from $BUILD_DIR/tools like any other.
EFFECT_INCS=("${IBEX_INCS[@]}" "-I$SCRIPT_DIR/plugins")
if [[ -d "$FAST_FLOAT_INC" ]]; then
    EFFECT_INCS+=("-isystem" "$FAST_FLOAT_INC")
fi
# The files a case leaves in /tmp, by its name; a case whose name is a longer
# one's prefix (`adbc_read`, `adbc_read_sink`) must not take the longer one's,
# as the cases run side by side.
EFFECT_NAMES=()
if [[ -d "$EFFECT_CASES_DIR" ]]; then
    for case_file in "$EFFECT_CASES_DIR"/*.ibex; do
        [[ -e "$case_file" ]] || break
        EFFECT_NAMES+=("$(basename "${case_file%.ibex}")")
    done
fi
clean_effect_files() {
    local name="$1" file other owned
    for file in /tmp/ibex_parity_"$name"*; do
        [[ -e "$file" ]] || continue
        owned=1
        for other in ${EFFECT_NAMES[@]+"${EFFECT_NAMES[@]}"}; do
            if [[ "$other" != "$name" && "$other" == "$name"* &&
                "$file" == /tmp/ibex_parity_"$other"* ]]; then
                owned=0
                break
            fi
        done
        if ((owned)); then
            rm -f "$file"
        fi
    done
}

# One effect case: its messages go to effect_$name.out / .err and its verdict
# to effect_$name.status, so cases run side by side, reported in order.
run_effect_case() {
    local case_file="$1"
    local name
    name="$(basename "${case_file%.ibex}")"
    local cpp_file="$TMPDIR_WORK/effect_$name.cpp"
    local bin_file="$TMPDIR_WORK/effect_$name.bin"
    local status=0
    {
        # A case that reads a database names the SQLite ADBC driver by placeholder:
        # the driver is wherever this build found it, and a build without it skips
        # the case rather than failing.
        if grep -q '@SQLITE_DRIVER@' "$case_file"; then
            if [[ -z "$SQLITE_DRIVER" || ! -f "$SQLITE_DRIVER" ]]; then
                echo "parity skip: effect case $name (ADBC SQLite driver not found)"
                echo 0 >"$TMPDIR_WORK/effect_$name.status"
                return
            fi
            sed "s#@SQLITE_DRIVER@#$SQLITE_DRIVER#g" "$case_file" >"$TMPDIR_WORK/effect_$name.ibex"
            case_file="$TMPDIR_WORK/effect_$name.ibex"
        fi
        if ! ${COMPILE_ENV[@]+"${COMPILE_ENV[@]}"} "$IBEX_COMPILE" "$case_file" --import-path "$BUILD_DIR/tools" -o "$cpp_file" \
            2>"$TMPDIR_WORK/effect_$name.compile.err"; then
            echo "parity: effect case $name does not transpile —" >&2
            sed 's/^/    /' "$TMPDIR_WORK/effect_$name.compile.err" >&2
            status=1
        else
            # A program that includes adbc.hpp links the ADBC client library, the
            # Arrow bridge and the driver manager (see scripts/ibex-build.sh).
            local effect_libs=("${IBEX_LIBS[@]}")
            if grep -q '#include "adbc.hpp"' "$cpp_file"; then
                effect_libs=("$BUILD_DIR/libs/adbc/libibex_adbc.a" "$BUILD_DIR/src/interop/libibex_interop.a"
                    "$BUILD_DIR/libs/adbc/libibex_adbc_driver_manager.a" "${IBEX_LIBS[@]}" -ldl)
            fi
            if ! "$CXX" ${EXTRA_CXXFLAGS[@]+"${EXTRA_CXXFLAGS[@]}"} -std="$CXX_STD_FLAG" "${EFFECT_INCS[@]}" \
                "$cpp_file" "${effect_libs[@]}" ${EXTRA_LDFLAGS[@]+"${EXTRA_LDFLAGS[@]}"} \
                ${LINKER_FLAGS[@]+"${LINKER_FLAGS[@]}"} -o "$bin_file"; then
                echo "parity: effect case $name failed to build" >&2
                status=1
            else
                clean_effect_files "$name"
                if ! "$bin_file" >"$TMPDIR_WORK/effect_$name.compiled.out" 2>&1; then
                    echo "parity mismatch: effect case $name — the transpiled program failed:" >&2
                    sed 's/^/    /' "$TMPDIR_WORK/effect_$name.compiled.out" >&2
                    status=1
                    clean_effect_files "$name"
                else
                    clean_effect_files "$name"
                    if ! "${INTERPRET_ENV[@]}" "$IBEX_EVAL" "$case_file" --plugin-path "$BUILD_DIR/tools" \
                        >"$TMPDIR_WORK/effect_$name.interp.out" 2>&1; then
                        echo "parity: effect case $name — the interpreter failed:" >&2
                        sed 's/^/    /' "$TMPDIR_WORK/effect_$name.interp.out" >&2
                        status=1
                    else
                        # The interpreter also prints each effect statement's own
                        # value (a sink's row count); the final table, from its
                        # `rows:` line on, is the result. A program whose value
                        # is a scalar prints it as its last line.
                        local side
                        for side in interp compiled; do
                            if grep -q '^rows: ' "$TMPDIR_WORK/effect_$name.compiled.out"; then
                                sed -n '/^rows: /,$p' "$TMPDIR_WORK/effect_$name.$side.out" \
                                    >"$TMPDIR_WORK/effect_$name.$side.table"
                            else
                                tail -n 1 "$TMPDIR_WORK/effect_$name.$side.out" \
                                    >"$TMPDIR_WORK/effect_$name.$side.table"
                            fi
                        done
                        if ! diff -u "$TMPDIR_WORK/effect_$name.interp.table" \
                            "$TMPDIR_WORK/effect_$name.compiled.table"; then
                            echo "parity mismatch: effect case $name (interpreted vs transpiled)" >&2
                            status=1
                        else
                            echo "parity ok: effect case $name"
                        fi
                    fi
                    clean_effect_files "$name"
                fi
            fi
            rm -f "$bin_file"
        fi
    } >"$TMPDIR_WORK/effect_$name.out" 2>"$TMPDIR_WORK/effect_$name.err"
    echo "$status" >"$TMPDIR_WORK/effect_$name.status"
}

effect_names=()
if [[ -d "$EFFECT_CASES_DIR" ]]; then
    for case_file in "$EFFECT_CASES_DIR"/*.ibex; do
        [[ -e "$case_file" ]] || break
        name="$(basename "${case_file%.ibex}")"
        if [[ -n "${PARITY_CASE:-}" && "$name" != "$PARITY_CASE" ]]; then
            continue
        fi
        effect_names+=("$name")
        while (($(jobs -rp | wc -l) >= PARITY_JOBS)); do
            wait -n || true
        done
        run_effect_case "$case_file" &
    done
    wait || true
fi
for name in ${effect_names[@]+"${effect_names[@]}"}; do
    cat "$TMPDIR_WORK/effect_$name.out"
    cat "$TMPDIR_WORK/effect_$name.err" >&2
    if [[ "$(cat "$TMPDIR_WORK/effect_$name.status" 2>/dev/null || echo 1)" != 0 ]]; then
        fail=1
    fi
done

# Orphan markers (no matching case) are almost always a rename left half-done.
for marker in "$CASES_DIR"/*.unsupported "$CASES_DIR"/*.fails "$CASES_DIR"/*.expected; do
    [[ -e "$marker" ]] || continue
    if [[ ! -f "${marker%.*}.ibex" ]]; then
        echo "parity: $(basename "$marker") has no matching .ibex case" >&2
        fail=1
    fi
done
for expected in "$CASES_DIR"/*.expected; do
    [[ -e "$expected" ]] || continue
    if [[ -f "${expected%.*}.fails" ]]; then
        echo "parity: $(basename "$expected") belongs to a case that must fail" >&2
        fail=1
    fi
done

completed=1
exit "$fail"
