#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# bootstrap.sh — runs on the EC2 instance after the repo is cloned/checked out.
# Called from user-data (see lib.sh:bench_user_data); all output goes to
# /var/log/ibex-bench.log and the serial console.
#
# Two modes:
#   • normal (default): provision (if needed) → build ibex → run the suite →
#     upload results → self-terminate.
#   • provision-only (IBEX_PROVISION_ONLY=1): provision + warm caches +
#     (optionally) pre-build, write a status file to S3, then stop the instance
#     so build-ami.sh can snapshot it into a reusable AMI. No benchmark runs.
#
# On a baked AMI the provisioning marker is present, so the expensive apt /
# toolchain / R / uv install is skipped and the run goes straight to an
# incremental build + suite.
#
# Expected env vars (set by the runner via user-data):
#   IBEX_S3_BUCKET    — results destination bucket
#   IBEX_RESULT_KEY   — S3 key for results/scales.csv      (normal mode)
#   IBEX_REGION       — AWS region
#   IBEX_SIZES        — comma-separated sizes e.g. "1M,2M,4M,8M,16M"  (normal)
#   IBEX_WARMUP       — warmup iterations                   (normal mode)
#   IBEX_ITERS        — timed iterations                    (normal mode)
#   IBEX_TF_ROWS      — optional --tf-rows override         (normal mode)
#   IBEX_BOTH_THREADING — include single-thread variants    (normal mode)
#   IBEX_BUILD_REQUIRED — "0" for engine-only workers that do not execute Ibex
#                         (set by run-per-engine.sh; default "1")
#   IBEX_BUILD_TARGETS  — optional whitespace-separated Ninja targets for an
#                         engine worker (run-per-engine.sh uses "ibex_bench")
#   IBEX_SUITE_ARGS   — verbatim extra args for run_scale_suite.sh (overrides
#                       the default arg set; used by run-per-engine.sh)
#   IBEX_PROVISION_ONLY — "1" to provision + image-prep and stop (build-ami.sh)
#   IBEX_PREBUILD     — "1" (default) to build ibex during provisioning so the
#                       baked AMI carries a warm Arrow/FetchContent tree
#   IBEX_AMI_STATUS_KEY — S3 key to write "ok"/"fail" to (provision-only mode)
#   IBEX_R_ONLY_MODE  — "1" to run the R-only suite (run-r-only.sh)
#   IBEX_R_ONLY_CORES — cores the R-only sweep is pinned to (default: nproc)
#   IBEX_POLARS_ENGINES_MODE — "1" for Polars streaming vs IbexEngine
#                       (run-polars-engines.sh), with IBEX_PE_THREADS,
#                       IBEX_PE_H2O_DATA, IBEX_PE_SF and IBEX_PE_PDSH_ITERS

set -euo pipefail

# Retry apt-get on transient dpkg/apt lock contention — e.g. unattended-upgrades
# holding /var/lib/dpkg/lock-frontend at boot, which is exactly what killed the
# 2026-07-18 R run: apt-get exited 100, set -euo pipefail propagated it, and
# the instance self-terminated before ever reaching this script's own work.
apt_get_retry() {
    local attempt=1 max_attempts=36 delay=5
    while ! apt-get "$@"; do
        if (( attempt >= max_attempts )); then
            echo "apt-get $* failed after ${max_attempts} attempts" >&2
            return 1
        fi
        echo "apt-get $* failed (attempt ${attempt}/${max_attempts}, likely a dpkg/apt lock) — retrying in ${delay}s" >&2
        sleep "$delay"
        attempt=$((attempt + 1))
    done
}

# Same retry treatment for add-apt-repository, which also touches apt/dpkg
# locks (and shells out to `apt-get update` internally on some Ubuntu releases).
add_apt_repository_retry() {
    local attempt=1 max_attempts=36 delay=5
    while ! add-apt-repository "$@"; do
        if (( attempt >= max_attempts )); then
            echo "add-apt-repository $* failed after ${max_attempts} attempts" >&2
            return 1
        fi
        echo "add-apt-repository $* failed (attempt ${attempt}/${max_attempts}, likely a dpkg/apt lock) — retrying in ${delay}s" >&2
        sleep "$delay"
        attempt=$((attempt + 1))
    done
}

# Print disk usage at the top so out-of-space failures are obvious from the
# console without having to SSH in.
df -h / || true

# Toolchain versions. Kept here (not inside provision) because the build step
# below references them on a baked AMI too. Bump to re-baseline the bench
# compiler/cmake — must match install-deps.sh.
#   - Noble's apt clang-18 reports __cpp_concepts=201907L (forces the libstdc++
#     <expected> workaround); we want a current stable Clang for credible numbers.
#   - Noble's apt CMake 3.28 mis-resolves Arrow 22's thirdparty versions.txt.
CLANG_VERSION=21
CMAKE_VERSION=3.31.6

MARKER=/opt/ibex/.ami-provisioned
MIN_R_VERSION=4.4.0
R_BENCH_LIB=/opt/ibex-r-packages

r_is_supported() {
    command -v Rscript >/dev/null 2>&1 \
        && Rscript --vanilla -e "quit(status = as.integer(getRversion() < \"${MIN_R_VERSION}\"))"
}

install_current_r() {
    # Ubuntu Noble ships R 4.3, while ibex's R package requires R >= 4.4.
    # Use CRAN's official Ubuntu repository rather than relying on the distro
    # snapshot; `cran40` is the repository ABI name, not an R 4.0 pin.
    apt_get_retry install -y --no-install-recommends dirmngr
    wget -qO /etc/apt/trusted.gpg.d/cran_ubuntu_key.asc \
        https://cloud.r-project.org/bin/linux/ubuntu/marutter_pubkey.asc
    add_apt_repository_retry -y \
        "deb https://cloud.r-project.org/bin/linux/ubuntu $(lsb_release -cs)-cran40/"
    apt_get_retry update -qq
    apt_get_retry install -y --no-install-recommends r-base r-base-dev
    r_is_supported || {
        echo "R ${MIN_R_VERSION} or newer is required, but installation did not provide it" >&2
        return 1
    }
}

install_r_benchmark_packages() {
    # Keep this list in sync with install-deps.sh's. They drifted once: `slider`
    # was added there and not here, and because a baked AMI never re-runs
    # provision(), the R box ran all seven sizes with `library(slider)` failing
    # and uploaded a header-only CSV that read as a clean finish.
    #
    # Do not load Noble's /usr/lib/R/site-library: it contains native packages
    # compiled for R 4.3 (for example rlang), which fail to load in CRAN's newer
    # R. This dedicated library persists in the AMI and precedes the temporary
    # R-only package library used by each benchmark run.
    mkdir -p "$R_BENCH_LIB"
    export R_LIBS_SITE="$R_BENCH_LIB"
    R_LIBS_USER="$R_BENCH_LIB" Rscript --vanilla -e '
        needed <- c("data.table", "dplyr", "tidyr", "optparse", "nanoarrow", "slider",
                   "bit64", "TTR", "lubridate", "tibble")
        missing <- needed[!sapply(needed, requireNamespace, quietly = TRUE)]
        if (length(missing) > 0) {
            install.packages(missing, repos = "https://cloud.r-project.org",
                             dependencies = c("Depends", "Imports", "LinkingTo"))
        }
    '
}

ensure_current_r() {
    if ! r_is_supported; then
        echo "Installing R ${MIN_R_VERSION} or newer from CRAN's Ubuntu repository"
        install_current_r
    fi
    install_r_benchmark_packages
}

# ── Provisioning ──────────────────────────────────────────────────────────────
# Everything an instance needs before it can build + benchmark. Idempotent and
# baked into the AMI by build-ami.sh; guarded by $MARKER so a baked AMI skips it.
provision() {
    export DEBIAN_FRONTEND=noninteractive
    apt_get_retry update -qq
    apt_get_retry install -y \
        git ninja-build \
        libjemalloc-dev \
        libcurl4-openssl-dev libssl-dev zlib1g-dev \
        python3 python3-dev curl unzip \
        time \
        wget gnupg lsb-release software-properties-common ca-certificates

    # jemalloc is ibex's intended allocator: with malloc_conf="dirty_decay_ms:-1"
    # (set in tools/ibex_bench.cpp) it retains freed column buffers so warm
    # iterations reuse already-faulted pages. Without it ibex_bench links glibc
    # malloc, whose 32MB mmap threshold munmaps every column >4M float64 rows on
    # free and re-faults it next iteration — a ~5x cliff at 4M->8M that is a
    # measurement artifact of the box's allocator, not ibex.

    # Modern CMake from Kitware (Noble's 3.28 breaks Arrow 22's from-source build).
    curl -fsSL "https://github.com/Kitware/CMake/releases/download/v${CMAKE_VERSION}/cmake-${CMAKE_VERSION}-linux-x86_64.tar.gz" -o /tmp/cmake.tar.gz
    tar -xzf /tmp/cmake.tar.gz -C /opt
    rm -f /tmp/cmake.tar.gz
    ln -sf "/opt/cmake-${CMAKE_VERSION}-linux-x86_64/bin/cmake" /usr/local/bin/cmake
    ln -sf "/opt/cmake-${CMAKE_VERSION}-linux-x86_64/bin/ctest" /usr/local/bin/ctest

    # Current stable Clang from apt.llvm.org. llvm.sh installs only versioned
    # binaries (clang-21 / clang++-21); the build below passes those explicitly.
    curl -fsSL https://apt.llvm.org/llvm.sh -o /tmp/llvm.sh
    chmod +x /tmp/llvm.sh
    /tmp/llvm.sh "${CLANG_VERSION}"

    # Latest GCC available to this Ubuntu image. The PPA is intentionally used
    # only to widen apt's candidate set; the exact version is resolved at image
    # build/run time so the compiler benchmark tracks the current toolchain.
    add_apt_repository_retry -y ppa:ubuntu-toolchain-r/test || true
    apt_get_retry update -qq
    local gcc_version
    gcc_version="$(apt-cache search --names-only '^g\+\+-[0-9]+$' \
        | awk '{ sub(/^g\+\+-/, "", $1); print $1 }' \
        | sort -n | tail -1)"
    if [[ -n "$gcc_version" ]]; then
        apt_get_retry install -y "gcc-${gcc_version}" "g++-${gcc_version}"
    else
        apt_get_retry install -y gcc g++
    fi

    # Install the R benchmark stack from CRAN so it matches the R runtime and
    # prevents a stock Noble image's R 4.3 reaching the R-only runner.
    ensure_current_r

    # AWS CLI v2 (for s3 cp to upload results / status). --update is a no-op on a
    # fresh box and lets provisioning re-run cleanly on a baked image.
    curl -fsSL https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip -o /tmp/awscliv2.zip
    unzip -q /tmp/awscliv2.zip -d /tmp/awscli-install
    /tmp/awscli-install/aws/install --update
    rm -rf /tmp/awscliv2.zip /tmp/awscli-install

    # uv (Python package manager used by the benchmark suite). Symlink onto the
    # default PATH so baked-AMI runs find it without sourcing a profile.
    curl -LsSf https://astral.sh/uv/install.sh | sh
    ln -sf /root/.local/bin/uv /usr/local/bin/uv
    ln -sf /root/.local/bin/uvx /usr/local/bin/uvx 2>/dev/null || true

    mkdir -p /opt/ibex
    date -u +"provisioned %Y-%m-%dT%H:%M:%SZ clang-${CLANG_VERSION} gcc-${gcc_version:-default} cmake-${CMAKE_VERSION}" > "$MARKER"
}

if [[ -f "$MARKER" ]]; then
    echo "✓ AMI pre-provisioned ($(cat "$MARKER")) — skipping system dep install"
elif [[ "${IBEX_PROVISION_ONLY:-0}" == "1" ]]; then
    : # provision-only handles its own provisioning below
else
    provision
fi

# A pre-existing AMI marker means the base provisioning is skipped. Still
# validate R here because older baked images were made with Noble's R 4.3.
if [[ "${IBEX_PROVISION_ONLY:-0}" != "1" ]]; then
    ensure_current_r
fi

# clang/cmake/uv live on the default PATH after provision (versioned clang +
# /usr/local/bin symlinks), but be defensive for the baked case.
export PATH="/usr/local/bin:/root/.local/bin:$PATH"

find_latest_gxx() {
    local best="" best_ver="" path base ver
    for path in /usr/bin/g++-[0-9]*; do
        [[ -x "$path" ]] || continue
        base="$(basename "$path")"
        ver="${base#g++-}"
        [[ "$ver" =~ ^[0-9]+$ ]] || continue
        if [[ -z "$best_ver" || "$ver" -gt "$best_ver" ]]; then
            best_ver="$ver"
            best="$path"
        fi
    done
    if [[ -n "$best" ]]; then
        echo "$best"
    elif command -v g++ >/dev/null 2>&1; then
        command -v g++
    else
        return 1
    fi
}

find_latest_gcc() {
    local gxx gcc_candidate
    gxx="$(find_latest_gxx)"
    gcc_candidate="${gxx/g++/gcc}"
    if [[ -x "$gcc_candidate" ]]; then
        echo "$gcc_candidate"
    elif command -v gcc >/dev/null 2>&1; then
        command -v gcc
    else
        return 1
    fi
}

find_latest_gxx_version() {
    local gxx
    gxx="$(find_latest_gxx)"
    "$gxx" -dumpfullversion 2>/dev/null || "$gxx" -dumpversion
}

install_latest_gcc() {
    export DEBIAN_FRONTEND=noninteractive
    apt_get_retry update -qq
    apt_get_retry install -y --no-install-recommends \
        ca-certificates gnupg software-properties-common
    add_apt_repository_retry -y ppa:ubuntu-toolchain-r/test || true
    apt_get_retry update -qq

    local gcc_version
    gcc_version="$(apt-cache search --names-only '^g\+\+-[0-9]+$' \
        | awk '{ sub(/^g\+\+-/, "", $1); print $1 }' \
        | sort -n | tail -1)"
    if [[ -n "$gcc_version" ]]; then
        apt_get_retry install -y --no-install-recommends "gcc-${gcc_version}" "g++-${gcc_version}"
    else
        apt_get_retry install -y --no-install-recommends gcc g++
    fi
}

ensure_compiler_compare_toolchain() {
    if ! command -v "clang++-${CLANG_VERSION}" >/dev/null 2>&1; then
        echo "FATAL: clang++-${CLANG_VERSION} is missing; rebuild the AMI or rerun provisioning." >&2
        exit 1
    fi

    # Older baked AMIs predate the GCC install added for compare-compilers.sh.
    # Repair just this missing toolchain slice instead of forcing an AMI rebuild.
    if ! find_latest_gxx >/dev/null 2>&1; then
        echo "No g++ found on this AMI; installing latest available GCC toolchain."
        install_latest_gcc
    fi

    local gxx
    if ! gxx="$(find_latest_gxx)"; then
        echo "FATAL: no g++ found after attempting GCC installation." >&2
        exit 1
    fi
    echo "Compiler comparison toolchain:"
    "clang++-${CLANG_VERSION}" --version | head -1
    "$gxx" --version | head -1
}

# ── Build ibex (release) ──────────────────────────────────────────────────────
# Reuses an existing build-release if the AMI baked one (incremental: ninja
# rebuilds only the ibex objects that changed between the baked commit and this
# run's commit; Arrow and the other FetchContent deps are version-pinned and
# stay built). IBEX_PARQUET_S3=OFF drops the bundled AWS SDK (~64% of targets).
# IBEX_BUILD_UI=OFF is load-bearing, not a build-time saving: src/ui does an
# unconditional find_program(npm REQUIRED), so on a box without Node the whole
# CONFIGURE aborts and every target dies -- including ibex_bench, which never
# touches the UI. The bench AMI has no npm.
# Extra configure arguments for one mode (the Polars-engines mode points the
# Python bridge at the uv venv's interpreter).
IBEX_CMAKE_EXTRA_ARGS=()

build_ibex() {
    cmake -B /ibex/build-release -G Ninja \
        -DCMAKE_C_COMPILER="clang-${CLANG_VERSION}" \
        -DCMAKE_CXX_COMPILER="clang++-${CLANG_VERSION}" \
        -DIBEX_PARQUET_S3=OFF \
        -DIBEX_BUILD_LIGHTGBM=OFF \
        -DIBEX_BUILD_UI=OFF \
        -DIBEX_ENABLE_MARCH_NATIVE=ON \
        -DIBEX_ENABLE_LTO=OFF \
        -DCMAKE_BUILD_TYPE=Release \
        "${IBEX_CMAKE_EXTRA_ARGS[@]}" \
        -S /ibex
    if [[ -n "${IBEX_BUILD_TARGETS:-}" ]]; then
        local targets=()
        read -r -a targets <<< "${IBEX_BUILD_TARGETS}"
        ninja -C /ibex/build-release "${targets[@]}"
    else
        ninja -C /ibex/build-release
    fi
}

# ── Benchmark data shared by several modes ────────────────────────────────────
# PDS-H: upstream pola-rs/polars-benchmark, pinned so an artifact can always be
# reproduced. 401908a (2026-10-01) is the first that runs on Polars 2
# (`engine=` instead of the removed `streaming=`); its data generator is
# unchanged.
PDSH_REPO=https://github.com/pola-rs/polars-benchmark.git
PDSH_COMMIT=401908a307f133a2dffbe3f5e0e0fb2b50ea310b
PDSH_ROOT=/opt/polars-benchmark

pdsh_checkout() {
    if [[ ! -d "$PDSH_ROOT/.git" ]]; then
        git clone "$PDSH_REPO" "$PDSH_ROOT"
    fi
    git -C "$PDSH_ROOT" fetch --quiet origin "$PDSH_COMMIT"
    git -C "$PDSH_ROOT" checkout --force "$PDSH_COMMIT"
    pdsh_apply_patches
    # The data comes from polars-benchmark's own generator (tpchgen-cli, then
    # Polars' parquet writer, pinned by its requirements.txt), never from Ibex,
    # so the layout cannot be said to favour Ibex. Its venv needs CPython 3.12
    # (no `ray` wheel for newer); uv fetches one if the box lacks it. --seed
    # because the Makefile's install-deps bootstraps uv through pip.
    command -v make >/dev/null || apt_get_retry install -y --no-install-recommends make
    if [[ ! -x "$PDSH_ROOT/.venv/bin/tpchgen-cli" ]]; then
        rm -rf "$PDSH_ROOT/.venv"
        uv venv --seed --python 3.12 "$PDSH_ROOT/.venv"
        make -C "$PDSH_ROOT" install-deps
    fi
}

# Fixes for upstream query bugs (benchmarking/pdsh-patches/*.patch), applied by
# pdsh_checkout after it resets the tree, so every engine and every mode runs
# the same fixed queries, as locally. Manifests and versions.txt record them.
pdsh_apply_patches() {
    local patch
    for patch in /ibex/benchmarking/pdsh-patches/*.patch; do
        [[ -e "$patch" ]] || continue
        git -C "$PDSH_ROOT" apply "$patch" || return 1
        echo "applied $(basename "$patch") to $PDSH_ROOT"
    done
}

# Prints upstream's spelling of a scale factor ("10" -> "10.0") after
# generating its tables under $PDSH_ROOT/data/tables/scale-<that>.
pdsh_data_tables() {
    local pdsh_scale
    pdsh_scale="$(python3 -c 'import sys; print(float(sys.argv[1]))' "$1")"
    # Command substitution drops set -e, so a failed make must fail here.
    make -C "$PDSH_ROOT" data-tables SCALE_FACTOR="$pdsh_scale" >&2 || return 1
    echo "$pdsh_scale"
}

# h2o: upstream's own R generators (vendored, seeded), so every engine reads
# the same CSV. Each data name is parsed back into the generator's arguments.
# The generators need R + data.table; a baked AMI may predate either, and this
# also exports the benchmark R library for Rscript.
h2o_gen_data() {
    ensure_current_r
    local data kind n k na sorted
    for data in "$@"; do
        IFS='_' read -r kind n k na sorted <<< "$data"
        if [[ "$kind" == "G1" ]]; then
            bash /ibex/benchmarking/h2o/gen_data.sh groupby "$n" "$k" "$na" "$sorted"
        else
            bash /ibex/benchmarking/h2o/gen_data.sh join "$n" "$na" "$sorted"
        fi
    done
}

# ── Host memory facts + perf counters ─────────────────────────────────────────
# Same-type boxes do not time Ibex the same: on 2026-10-09 every PDS-H query ran
# 12-19% slower than on the 10-08 box while Polars and DuckDB were flat, and a
# same-box A/B showed no code change. The suspect is how the host backs guest
# memory (huge pages, fault cost), which glibc-malloc Ibex feels more than
# jemalloc Polars. These record what is needed to confirm or drop that across
# runs. None of it may abort a run: every probe is best-effort.

# THP policy, hugepage counters and fragmentation, plus the clock at this
# moment. Taken before and after a suite, since fragmentation grows with it.
write_host_memory_facts() {
    local out="$1"
    mkdir -p "$(dirname "$out")"
    {
        echo "# $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        local f
        for f in enabled defrag shmem_enabled khugepaged/defrag; do
            echo "thp_${f//\//_}=$(cat "/sys/kernel/mm/transparent_hugepage/$f" 2>/dev/null || echo unknown)"
        done
        echo "kernel=$(uname -r)"
        echo "## /proc/meminfo (huge pages)"
        grep -E '^(MemTotal|MemFree|MemAvailable|AnonHugePages|ShmemHugePages|HugePages_|Hugepagesize)' /proc/meminfo
        echo "## /proc/vmstat (thp)"
        grep -E '^thp_' /proc/vmstat
        echo "## /proc/buddyinfo (free blocks per order; high orders = room for huge pages)"
        cat /proc/buddyinfo
        echo "## cpu MHz (snapshot, per vCPU)"
        awk -F: '/^cpu MHz/ {gsub(/ /,"",$2); printf "%s ", $2} END {print ""}' /proc/cpuinfo
    } > "$out" 2>&1 || true
}

# perf comes from the kernel-matched linux-tools package, which a baked AMI may
# predate. Hardware counters (cycles, dTLB) may read <not supported> on a
# partial-socket instance; the software ones (page faults, task-clock) do not.
ensure_perf() {
    perf --version >/dev/null 2>&1 && return 0
    apt_get_retry install -y --no-install-recommends linux-tools-common "linux-tools-$(uname -r)" \
        >/dev/null 2>&1 \
        || apt_get_retry install -y --no-install-recommends linux-tools-aws >/dev/null 2>&1 \
        || true
    perf --version >/dev/null 2>&1
}

# perf stat around the PDS-H Ibex timing itself (bench_ibex.py's warm REPL, the
# same warmup/iters) for a few queries, so the counters describe what was timed.
# q01 scan + aggregate, q09 join-heavy, q21 the one query unmoved on 10-09.
PERF_STAT_QUERIES=(q01 q09 q21)
PERF_STAT_EVENTS=task-clock,page-faults,minor-faults,major-faults,context-switches,cpu-migrations,cycles,instructions,dTLB-load-misses,dTLB-store-misses
perf_stat_pdsh_ibex() {
    local cores="$1" out_dir="$2"
    command -v perf >/dev/null 2>&1 || return 0
    mkdir -p "$out_dir"
    local pin=() ibex_cores=auto q
    if [[ -n "$cores" && "$cores" != "0" ]]; then
        pin=(taskset -c "0-$((cores - 1))")
        ibex_cores="$cores"
    fi
    for q in "${PERF_STAT_QUERIES[@]}"; do
        IBEX_CORES="$ibex_cores" perf stat -e "$PERF_STAT_EVENTS" \
            -o "$out_dir/perf_stat_${q}_${cores}c.txt" -- \
            "${pin[@]}" python3 /ibex/benchmarking/tpch/bench_ibex.py \
                --warmup "${IBEX_WARMUP:-1}" --iters "${IBEX_ITERS:-5}" \
                --out "$out_dir/perf_stat_${q}_${cores}c.tsv" "$q" \
            >/dev/null 2>&1 \
            || echo "perf stat ${q} ${cores}c exited $?" >> "$out_dir/failures.txt"
    done
}

# The in-memory counterpart: perf stat around bench_ibex.sh for a few suites on
# the sweep's own 16M-row CSVs, pinned like the sweep (taskset 0..T-1,
# IBEX_CORES=T). ibex_bench loads every CSV per run, so the counts include the
# load; they compare box to box, not to the timed ms.
PERF_STAT_SCALING_SUITES=(groupagg filter join)
perf_stat_scaling_ibex() {
    local threads="$1" rows="$2" out_dir="$3"
    command -v perf >/dev/null 2>&1 || return 0
    # run_scale_suite.sh names the data directory by row count (16M -> 16000000).
    if [[ "$rows" =~ ^([0-9]+)[mM]$ ]]; then rows="${BASH_REMATCH[1]}000000"
    elif [[ "$rows" =~ ^([0-9]+)[kK]$ ]]; then rows="${BASH_REMATCH[1]}000"; fi
    local data="/ibex/benchmarking/data/scales/$rows" suite
    mkdir -p "$out_dir"
    if [[ ! -f "$data/prices.csv" ]]; then
        # Say so: a silent return here once cost a whole run its counters.
        echo "perf stat ${threads}t skipped: no data in $data" >> "$out_dir/failures.txt"
        return 0
    fi
    for suite in "${PERF_STAT_SCALING_SUITES[@]}"; do
        IBEX_CORES="$threads" IBEX_ROOT=/ibex BUILD_DIR=/ibex/build-release \
            perf stat -e "$PERF_STAT_EVENTS" -o "$out_dir/perf_stat_${suite}_${threads}t.txt" -- \
            taskset -c "0-$((threads - 1))" bash /ibex/benchmarking/bench_ibex.sh \
                --csv "$data/prices.csv" --csv-multi "$data/prices_multi.csv" \
                --csv-trades "$data/trades.csv" --csv-events "$data/events.csv" \
                --csv-lookup "$data/lookup.csv" --csv-users "$data/users.csv" \
                --suite "$suite" --warmup "${IBEX_WARMUP:-1}" --iters "${IBEX_ITERS:-5}" \
                --out "$out_dir/perf_stat_${suite}_${threads}t.tsv" \
            >/dev/null 2>&1 \
            || echo "perf stat ${suite} ${threads}t exited $?" >> "$out_dir/failures.txt"
    done
}

build_ibex_with_compiler() {
    local build_dir="$1" cc="$2" cxx="$3"
    cmake -B "$build_dir" -G Ninja \
        -DCMAKE_C_COMPILER="$cc" \
        -DCMAKE_CXX_COMPILER="$cxx" \
        -DIBEX_PARQUET_S3=OFF \
        -DIBEX_BUILD_TESTS=OFF \
        -DIBEX_BUILD_EXAMPLES=OFF \
        -DIBEX_BUILD_PYTHON_BRIDGE=OFF \
        -DIBEX_BUILD_UI=OFF \
        -DIBEX_BUILD_PARQUET=OFF \
        -DIBEX_BUILD_ADBC=OFF \
        -DIBEX_BUILD_KAFKA=OFF \
        -DIBEX_BUILD_LIGHTGBM=OFF \
        -DIBEX_ENABLE_MARCH_NATIVE=ON \
        -DIBEX_ENABLE_LTO=OFF \
        -DCMAKE_BUILD_TYPE=Release \
        -S /ibex
    ninja -C "$build_dir" ibex_compile_bin ibex_runtime
}

# ── Provision-only mode (build-ami.sh) ─────────────────────────────────────────
# Provision, warm the caches a real run will reuse, write a status file to S3,
# then stop the instance (shutdown behaviour is `stop`, set by build-ami.sh) so
# it can be snapshotted into an AMI. The marker is removed first so provisioning
# always runs fresh during an image build.
if [[ "${IBEX_PROVISION_ONLY:-0}" == "1" ]]; then
    STATUS=fail
    report_status() {
        if [[ -n "${IBEX_AMI_STATUS_KEY:-}" && -n "${IBEX_S3_BUCKET:-}" ]]; then
            echo "$STATUS" | aws s3 cp - \
                "s3://${IBEX_S3_BUCKET}/${IBEX_AMI_STATUS_KEY}" \
                --region "${IBEX_REGION:-us-east-1}" || true
        fi
        echo "provision-only finished: ${STATUS}"
        shutdown -h now
    }
    trap report_status EXIT

    rm -f "$MARKER"
    provision
    export PATH="/usr/local/bin:/root/.local/bin:$PATH"

    # Warm the uv environment (numpy/pandas/polars/duckdb/datafusion/chdb) so the
    # heavy first-run downloads are baked into the image.
    ( cd /ibex/benchmarking && uv sync --project /ibex 2>/dev/null \
        || uv run --project /ibex python3 -c "import sys; print('uv warm', sys.version)" ) || true

    # Pre-build ibex so the AMI carries a warm Arrow/FetchContent tree (the
    # biggest single build cost). Default on; set IBEX_PREBUILD=0 for a thin AMI.
    if [[ "${IBEX_PREBUILD:-1}" == "1" ]]; then
        build_ibex
    fi

    STATUS=ok   # trap uploads this and stops the instance
    exit 0
fi

# ── Compare mode (compare-git.sh) ─────────────────────────────────────────────
# A/B two git commits of the SAME ibex code on this clean box, to get low-noise
# perf verdicts that a laptop/WSL2 can't. Delegates to compare_ibex_git.sh,
# which builds both commits in throwaway trees and times ibex_bench on each;
# here we just regenerate the (untracked) benchmark CSVs, run it, upload the
# report and self-terminate. compare_ibex_git.sh does its own build, so this
# path deliberately skips build_ibex.
#
#   IBEX_BASE / IBEX_TARGET — commits to compare (both must be on origin)
#   IBEX_REPEATS, IBEX_ITERS, IBEX_WARMUP — passed through
#   IBEX_SUITE       — optional --ibex-suite selection
#   IBEX_INTERLEAVE  — "1" (default) alternates base/target repeats
#   IBEX_REPLICA_CONTROL — "1" adds the balanced same-source replica
#   IBEX_TASKSET     — optional core pinning (e.g. "2-3")
#   IBEX_DATA_ROWS   — fact-table row count for gen_data.py (default 4000000)
#   IBEX_RESULT_KEY  — S3 key the report text is uploaded to
#   IBEX_ARTIFACT_KEY — optional S3 key for exact binaries + build metadata
if [[ "${IBEX_COMPARE_MODE:-0}" == "1" ]]; then
    REPORT=/ibex/benchmarking/results/compare_report.txt
    ARTIFACT=/ibex/benchmarking/results/compare_artifacts.tar.gz
    mkdir -p /ibex/benchmarking/results

    finish_compare() {
        local code=$?
        if [[ -n "${IBEX_ARTIFACT_KEY:-}" ]]; then
            if [[ -f "$ARTIFACT" ]] && aws s3 cp "$ARTIFACT" \
                "s3://${IBEX_S3_BUCKET}/${IBEX_ARTIFACT_KEY}" --region "${IBEX_REGION}"; then
                echo "Artifacts uploaded to s3://${IBEX_S3_BUCKET}/${IBEX_ARTIFACT_KEY}"
            else
                echo "WARNING: no artifact archive uploaded (exit ${code})"
            fi
        fi
        if [[ -f "$REPORT" ]] && aws s3 cp "$REPORT" \
            "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY}" --region "${IBEX_REGION}"; then
            echo "Report uploaded to s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY} (exit ${code})"
        else
            echo "WARNING: no report uploaded (exit ${code})"
        fi
        shutdown -h now
    }
    trap finish_compare EXIT

    # The fixed benchmark CSVs are not tracked in git — regenerate them at the
    # default 4M so both commits read identical inputs.
    uv run --project /ibex /ibex/benchmarking/data/gen_data.py \
        /ibex/benchmarking/data --rows "${IBEX_DATA_ROWS:-4000000}"

    # compare_ibex_git.sh defaults to the bare clang/clang++ names, which don't
    # exist on this box (llvm.sh installs only versioned binaries) — point it at
    # the same clang-${CLANG_VERSION} the normal build_ibex uses.
    export IBEX_CC="clang-${CLANG_VERSION}"
    export IBEX_CXX="clang++-${CLANG_VERSION}"

    COMPARE_ARGS=(--base "${IBEX_BASE}" --target "${IBEX_TARGET}"
        --repeats "${IBEX_REPEATS:-5}" --iters "${IBEX_ITERS:-7}" --warmup "${IBEX_WARMUP:-1}")
    [[ -n "${IBEX_SUITE:-}" ]] && COMPARE_ARGS+=(--ibex-suite "${IBEX_SUITE}")
    [[ "${IBEX_INTERLEAVE:-1}" == "1" ]] && COMPARE_ARGS+=(--interleave)
    [[ "${IBEX_REPLICA_CONTROL:-0}" == "1" ]] && COMPARE_ARGS+=(--replica-control)
    [[ -n "${IBEX_TASKSET:-}" ]] && COMPARE_ARGS+=(--taskset "${IBEX_TASKSET}")
    if [[ -n "${IBEX_ARTIFACT_KEY:-}" ]]; then
        mkdir -p /ibex/perfcmp
        export IBEX_PERFCMP_TMPDIR=/ibex/perfcmp
        COMPARE_ARGS+=(--keep-temp)
    fi

    # tee: live progress on the serial console AND a captured report to upload.
    env "${COMPARE_ENV[@]}" \
        bash /ibex/benchmarking/compare_ibex_git.sh "${COMPARE_ARGS[@]}" 2>&1 \
        | tee "$REPORT"

    if [[ -n "${IBEX_ARTIFACT_KEY:-}" ]]; then
        shopt -s nullglob
        artifact_roots=(/ibex/perfcmp/ibex-perfcmp.*)
        if [[ "${#artifact_roots[@]}" -ne 1 ]]; then
            echo "ERROR: expected one retained comparison directory, found ${#artifact_roots[@]}" >&2
            exit 1
        fi
        artifact_root="${artifact_roots[0]}"
        artifact_files=(
            build-base/tools/ibex_bench
            build-target/tools/ibex_bench
        )
        if [[ -f "$artifact_root/build-ctrl/tools/ibex_bench" ]]; then
            artifact_files+=(build-ctrl/tools/ibex_bench)
        fi

        {
            echo "base=${IBEX_BASE}"
            echo "target=${IBEX_TARGET}"
            echo "created=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
            uname -a
            lscpu
            "${IBEX_CXX}" --version
            cmake --version
            sha256sum "${artifact_files[@]/#/$artifact_root/}"
            file "${artifact_files[@]/#/$artifact_root/}"
            for binary in "${artifact_files[@]/#/$artifact_root/}"; do
                echo
                echo "ldd $binary"
                ldd "$binary"
            done
        } > "$artifact_root/artifact-manifest.txt" 2>&1

        tar -C "$artifact_root" -czf "$ARTIFACT" \
            artifact-manifest.txt "${artifact_files[@]}"
    fi

    exit 0  # finish_compare (EXIT trap) uploads the report and terminates
fi

# ── Bisect mode (bisect-git.sh) ────────────────────────────────────────────────
# Run a performance git bisect on one clean box. Each candidate is compared
# against the fixed known-good commit via compare_ibex_git.sh; the candidate is
# marked bad when the selected query regresses beyond IBEX_BISECT_THRESHOLD_PCT.
if [[ "${IBEX_BISECT_MODE:-0}" == "1" ]]; then
    REPORT=/ibex/benchmarking/results/bisect_report.txt
    mkdir -p /ibex/benchmarking/results

    finish_bisect() {
        local code=$?
        if [[ ! -f "$REPORT" ]]; then
            {
                echo "bisect-git failed before producing a report"
                echo "exit_status=${code}"
                echo
                echo "Last 200 lines of /var/log/ibex-bench.log:"
                tail -n 200 /var/log/ibex-bench.log 2>/dev/null || true
            } > "$REPORT"
        fi
        if aws s3 cp "$REPORT" \
            "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY}" --region "${IBEX_REGION}"; then
            echo "Bisect report uploaded to s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY} (exit ${code})"
        else
            echo "WARNING: bisect report upload failed (exit ${code})"
        fi
        shutdown -h now
    }
    trap finish_bisect EXIT

    uv run --project /ibex /ibex/benchmarking/data/gen_data.py \
        /ibex/benchmarking/data --rows "${IBEX_DATA_ROWS:-4000000}"

    export IBEX_CC="clang-${CLANG_VERSION}"
    export IBEX_CXX="clang++-${CLANG_VERSION}"

    CHECK=/tmp/ibex-bisect-check.sh
    cat > "$CHECK" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

candidate="$(git -C /ibex rev-parse HEAD)"
short="${candidate:0:8}"
step_dir="/ibex/benchmarking/results/bisect/${short}"
mkdir -p "$step_dir"
report="$step_dir/report.txt"

echo
echo "=== bisect candidate ${candidate} ==="

args=(--base "${IBEX_GOOD}" --target "${candidate}"
    --repeats "${IBEX_REPEATS:-7}"
    --iters "${IBEX_ITERS:-9}"
    --warmup "${IBEX_WARMUP:-1}"
    --csv /ibex/benchmarking/data/prices.csv
    --keep-temp)
[[ -n "${IBEX_SUITE:-}" ]] && args+=(--ibex-suite "${IBEX_SUITE}")
[[ "${IBEX_INTERLEAVE:-1}" == "1" ]] && args+=(--interleave)
[[ -n "${IBEX_TASKSET:-}" ]] && args+=(--taskset "${IBEX_TASKSET}")

bash /ibex/benchmarking/compare_ibex_git.sh "${args[@]}" > "$report" 2>&1
cat "$report"

query="${IBEX_BISECT_QUERY:-fill_forward}"
threshold="${IBEX_BISECT_THRESHOLD_PCT:-10}"
row="$(awk -v q="$query" '$2 == q { line=$0 } END { print line }' "$report")"
if [[ -z "$row" ]]; then
    echo "bisect: query '${query}' not found; skipping ${candidate}" >&2
    exit 125
fi

delta_pct="$(awk -v q="$query" '$2 == q { gsub(/[+%]/, "", $6); print $6 }' "$report" | tail -1)"
if awk -v d="$delta_pct" -v t="$threshold" 'BEGIN { exit (d >= t) ? 0 : 1 }'; then
    echo "bisect decision: BAD (${query} delta_pct=${delta_pct}% >= ${threshold}%)"
    exit 1
fi

echo "bisect decision: GOOD (${query} delta_pct=${delta_pct}% < ${threshold}%)"
exit 0
EOF
    chmod +x "$CHECK"

    {
        echo "Ibex AWS performance bisect"
        echo "good=${IBEX_GOOD}"
        echo "bad=${IBEX_BAD}"
        echo "suite=${IBEX_SUITE:-all}"
        echo "query=${IBEX_BISECT_QUERY:-fill_forward}"
        echo "threshold_pct=${IBEX_BISECT_THRESHOLD_PCT:-10}"
        echo "repeats=${IBEX_REPEATS:-7}"
        echo "iters=${IBEX_ITERS:-9}"
        echo "warmup=${IBEX_WARMUP:-1}"
        echo "interleave=${IBEX_INTERLEAVE:-1}"
        echo "pinning=${IBEX_TASKSET:-<none>}"
        echo

        git -C /ibex bisect reset || true
        git -C /ibex bisect start "${IBEX_BAD}" "${IBEX_GOOD}"
        set +e
        git -C /ibex bisect run "$CHECK"
        bisect_code=$?
        set -e
        echo
        echo "git bisect run exit_status=${bisect_code}"
        echo
        git -C /ibex bisect log || true
        git -C /ibex bisect reset || true
        exit "$bisect_code"
    } 2>&1 | tee "$REPORT"

    exit 0
fi

# ── Compare-plugin mode (compare-plugin-git.sh) ────────────────────────────────
# A/B two git commits for a plugin-backed extern function (parquet::read,
# adbc::read, ...) on this clean box. Delegates to compare_plugin_git.sh, which
# builds both commits (with the given plugin target, e.g. Arrow/Parquet ON —
# unlike IBEX_COMPARE_MODE above, which builds with it OFF) and drives the
# real REPL + --plugin-path, since ibex_bench never loads a plugin. Skips
# build_ibex (compare_plugin_git.sh does its own builds).
#
#   IBEX_BASE / IBEX_TARGET     — commits to compare (both must be on origin)
#   IBEX_QUERY                  — repo-relative query template (__INPUT__ token)
#   IBEX_PLUGIN_TARGETS         — comma-separated cmake target(s) for the plugin .so
#   IBEX_CONFIGURE_ARGS         — space-separated extra `cmake -D...` args
#   IBEX_PARQUET_ROWS           — rows for gen_parquet_data.py (default 8000000)
#   IBEX_REPEATS, IBEX_ITERS, IBEX_WARMUP, IBEX_INNER_RUNS — passed through
#   IBEX_INTERLEAVE              — "1" (default) alternates base/target repeats
#   IBEX_TASKSET                 — optional core pinning (e.g. "2-3")
#   IBEX_RESULT_KEY               — S3 key the report text is uploaded to
if [[ "${IBEX_COMPARE_PLUGIN_MODE:-0}" == "1" ]]; then
    REPORT=/ibex/benchmarking/results/compare_plugin_report.txt
    mkdir -p /ibex/benchmarking/results

    finish_compare_plugin() {
        local code=$?
        if [[ -f "$REPORT" ]] && aws s3 cp "$REPORT" \
            "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY}" --region "${IBEX_REGION}"; then
            echo "Report uploaded to s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY} (exit ${code})"
        else
            echo "WARNING: no report uploaded (exit ${code})"
        fi
        shutdown -h now
    }
    trap finish_compare_plugin EXIT

    # The Parquet fixture is not tracked in git (benchmarking/data/** is
    # gitignored) — regenerate it once so both commits read the identical file.
    uv run --project /ibex /ibex/benchmarking/gen_parquet_data.py \
        /ibex/benchmarking/data --rows "${IBEX_PARQUET_ROWS:-8000000}"

    # compare_plugin_git.sh defaults to the bare clang/clang++ names, which
    # don't exist on this box (llvm.sh installs only versioned binaries).
    COMPARE_ENV=(
        IBEX_CC="clang-${CLANG_VERSION}"
        IBEX_CXX="clang++-${CLANG_VERSION}"
    )

    COMPARE_ARGS=(
        --base "${IBEX_BASE}" --target "${IBEX_TARGET}"
        --query "/ibex/${IBEX_QUERY}"
        --input "/ibex/benchmarking/data/prices.parquet"
        --plugin-target "${IBEX_PLUGIN_TARGETS}"
        --repeats "${IBEX_REPEATS:-3}" --iters "${IBEX_ITERS:-5}"
        --warmup "${IBEX_WARMUP:-1}" --inner-runs "${IBEX_INNER_RUNS:-1}"
    )
    for arg in ${IBEX_CONFIGURE_ARGS:-}; do
        COMPARE_ARGS+=(--configure-arg "$arg")
    done
    [[ "${IBEX_INTERLEAVE:-1}" == "0" ]] && COMPARE_ARGS+=(--serial)
    [[ -n "${IBEX_TASKSET:-}" ]] && COMPARE_ARGS+=(--taskset "${IBEX_TASKSET}")

    # tee: live progress on the serial console AND a captured report to upload.
    env "${COMPARE_ENV[@]}" \
        bash /ibex/benchmarking/compare_plugin_git.sh "${COMPARE_ARGS[@]}" 2>&1 \
        | tee "$REPORT"

    exit 0  # finish_compare_plugin (EXIT trap) uploads the report and terminates
fi

# ── Compare-compiler mode (compare-compilers.sh) ──────────────────────────────
# Compare full Ibex builds compiled with latest Clang vs latest GCC on one
# clean box. Each side gets its own runtime/core/ir archives and generated
# query executable built with the matching compiler.
#
#   IBEX_REPEATS, IBEX_ITERS, IBEX_WARMUP — passed through
#   IBEX_INTERLEAVE  — "1" (default) alternates clang/gcc repeats
#   IBEX_TASKSET     — optional core pinning (e.g. "2-3")
#   IBEX_DATA_ROWS   — fact-table row count for gen_data.py (default 4000000)
#   IBEX_RESULT_KEY  — S3 key the report text is uploaded to
if [[ "${IBEX_COMPARE_COMPILERS_MODE:-0}" == "1" ]]; then
    REPORT=/ibex/benchmarking/results/compare_compilers_report.txt
    mkdir -p /ibex/benchmarking/results

    finish_compare_compilers() {
        local code=$?
        if [[ ! -f "$REPORT" ]]; then
            {
                echo "compare-compilers failed before producing a benchmark report"
                echo "exit_status=${code}"
                echo
                echo "Last 200 lines of /var/log/ibex-bench.log:"
                tail -n 200 /var/log/ibex-bench.log 2>/dev/null || true
            } > "$REPORT"
        fi
        if [[ -f "$REPORT" ]] && aws s3 cp "$REPORT" \
            "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY}" --region "${IBEX_REGION}"; then
            echo "Report uploaded to s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY} (exit ${code})"
        else
            echo "WARNING: no report uploaded (exit ${code})"
        fi
        shutdown -h now
    }
    trap finish_compare_compilers EXIT

    ensure_compiler_compare_toolchain
    GCC_CC="$(find_latest_gcc)"
    GCC_CXX="$(find_latest_gxx)"
    build_ibex_with_compiler /ibex/build-release-clang \
        "clang-${CLANG_VERSION}" "clang++-${CLANG_VERSION}"
    build_ibex_with_compiler /ibex/build-release-gcc "$GCC_CC" "$GCC_CXX"

    uv run --project /ibex /ibex/benchmarking/data/gen_data.py \
        /ibex/benchmarking/data --rows "${IBEX_DATA_ROWS:-4000000}"

    COMPARE_ARGS=(
        --clang-build-dir /ibex/build-release-clang
        --gcc-build-dir /ibex/build-release-gcc
        --clang-cxx "clang++-${CLANG_VERSION}"
        --gcc-cxx "$GCC_CXX"
        --repeats "${IBEX_REPEATS:-3}"
        --iters "${IBEX_ITERS:-7}"
        --warmup "${IBEX_WARMUP:-1}"
        --out "$REPORT"
    )
    [[ "${IBEX_INTERLEAVE:-1}" == "1" ]] && COMPARE_ARGS+=(--interleave)
    [[ -n "${IBEX_TASKSET:-}" ]] && COMPARE_ARGS+=(--taskset "${IBEX_TASKSET}")

    bash /ibex/benchmarking/compare_ibex_compilers.sh "${COMPARE_ARGS[@]}"

    exit 0  # finish_compare_compilers (EXIT trap) uploads the report and terminates
fi

# ── Normal run: build + suite ──────────────────────────────────────────────────
if [[ "${IBEX_TPCH_MODE:-0}" == "1" ]]; then
    # PDS-H is intentionally kept separate from the scale suite: it uses TPC-H
    # data and reports a per-query TSV rather than synthetic scale-query rows.
    # The upstream checkout is pinned (see pdsh_checkout).
    ARTIFACT=/ibex/benchmarking/results/tpch.tar.gz

    finish_tpch() {
        local code=$?
        # Nothing in here may abort the upload. tpch/results does not exist in
        # a fresh clone until run_bench.sh first writes to it, so a failure
        # before that point made the tar below fail, and under set -e the handler
        # died before the upload: no artifact and no log, and the failure's
        # evidence was lost with it (2026-09-24). The bench log and exit code
        # now always ship.
        set +e
        mkdir -p /ibex/benchmarking/results /ibex/benchmarking/tpch/results
        echo "exit_code=$code" > /ibex/benchmarking/tpch/results/exit_code.txt
        cp /var/log/ibex-bench.log /ibex/benchmarking/tpch/results/ibex-bench.log 2>/dev/null
        {
            echo "ibex_commit=$(git -C /ibex rev-parse HEAD)"
            echo "pdsh_commit=$PDSH_COMMIT"
            echo "pdsh_patches=$(cd /ibex/benchmarking/pdsh-patches 2>/dev/null && ls -- *.patch 2>/dev/null | tr '\n' ' ')"
            uv run --project /ibex python3 -c 'import duckdb, polars; print(f"duckdb={duckdb.__version__}"); print(f"polars={polars.__version__}")'
        } > /ibex/benchmarking/tpch/results/versions.txt 2>&1 || true
        tar -C /ibex/benchmarking/tpch -czf "$ARTIFACT" results
        aws s3 cp "$ARTIFACT" "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY}" --region "${IBEX_REGION}" || true
        shutdown -h now
        return "$code"
    }
    trap finish_tpch EXIT

    # A separate key from the final artifact: the launcher's wait loop exits the
    # moment the final key appears, so a partial there would pass for a finished
    # run (the same rule as window-OHLC's partials).
    push_partial_tpch() {
        mkdir -p /ibex/benchmarking/results
        tar -C /ibex/benchmarking/tpch -czf "$ARTIFACT" results 2>/dev/null || return 0
        aws s3 cp "$ARTIFACT" "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY%.tar.gz}.partial.tar.gz" \
            --region "${IBEX_REGION}" >/dev/null 2>&1 || true
    }

    build_ibex
    ensure_perf || echo "perf unavailable; PDS-H runs without perf stat counters" >&2
    pdsh_checkout
    uv sync --project /ibex

    IFS=',' read -r -a TPCH_SCALES <<< "${IBEX_TPCH_SCALES:-1}"
    for scale in "${TPCH_SCALES[@]}"; do
        pdsh_scale="$(pdsh_data_tables "$scale")"
        # --cores is load-bearing on a big box: run_bench.sh pins every engine to
        # the same set, and without it Polars sizes its pool from nproc, thrashes
        # above ~8 threads, and inflates Ibex's lead. run-tpch.sh resolves the
        # physical core count from the instance type; 0 means "deliberately
        # unpinned".
        TPCH_ARGS=(--sf "$scale" --warmup "${IBEX_WARMUP:-1}" --iters "${IBEX_ITERS:-5}"
                   --pdsh-root "$PDSH_ROOT")
        # Polars streaming is the reference (run_bench.sh's default). The
        # in-memory executor is an opt-in extra column: it materialises whole
        # tables and OOMs the box at high scale factors.
        if [[ "${IBEX_TPCH_POLARS_IN_MEMORY:-0}" == "1" ]]; then
            TPCH_ARGS+=(--polars-in-memory)
        fi
        # IBEX_TPCH_CORES may be a list (2,4,8,16): one full run per count on
        # this box -- a scaling curve whose points share the hardware, each with
        # its own 1-core rows. Every finished count is pushed as a partial
        # artifact, so a stall late in the curve loses one point, not all.
        IFS=',' read -r -a TPCH_CORE_LIST <<< "${IBEX_TPCH_CORES:-0}"
        # Profile mode (run-tpch.sh --profile): no timing suite. Run the two
        # attribution tools per core count instead -- breaker_map.py (idle
        # capacity per operator) and profile_suite.py (serial / barrier / ring /
        # pool buckets per query) -- so the serial time is ranked on physical
        # cores rather than on the dev box's hybrid ones. Neither tool pins
        # itself, hence the taskset. The queries read the `parquet` symlink,
        # which run_bench.sh would normally have pointed at this scale.
        if [[ "${IBEX_TPCH_PROFILE:-0}" == "1" ]]; then
            mkdir -p /ibex/benchmarking/data/tpch  # untracked: absent on a fresh clone
            ln -sfn "$PDSH_ROOT/data/tables/scale-${pdsh_scale}" /ibex/benchmarking/data/tpch/parquet
            PROFILE_OUT=/ibex/benchmarking/tpch/results/profile
            mkdir -p "$PROFILE_OUT"
            lscpu > "$PROFILE_OUT/lscpu.txt" 2>&1 || true
            for cores in "${TPCH_CORE_LIST[@]}"; do
                [[ -n "$cores" && "$cores" != "0" ]] || continue
                for tool in breaker_map profile_suite; do
                    echo "=== profile: ${tool} SF-${scale} ${cores}c ==="
                    taskset -c "0-$((cores - 1))" python3 "/ibex/benchmarking/${tool}.py" "$cores" \
                        > "$PROFILE_OUT/${tool}_sf${scale}_${cores}c.txt" 2>&1 \
                        || echo "${tool} ${cores}c exited $?" >> "$PROFILE_OUT/failures.txt"
                    tail -3 "$PROFILE_OUT/${tool}_sf${scale}_${cores}c.txt"
                done
                push_partial_tpch
            done
            continue
        fi
        # Counters mode (run-tpch.sh --counters): no timing suite. perf counters
        # per engine x query x core count from perf_counters.py, which counts the
        # timed iterations only (long-minus-short runs) and probes which events
        # this box exposes. One invocation covers the whole core list, so its
        # report can put each count against the smallest.
        if [[ "${IBEX_TPCH_COUNTERS:-0}" == "1" ]]; then
            if ! command -v perf >/dev/null 2>&1; then
                echo "perf unavailable; --counters has nothing to measure" >&2
                exit 1
            fi
            COUNTERS_OUT="/ibex/benchmarking/tpch/results/counters/sf${scale}"
            mkdir -p "$COUNTERS_OUT"
            read -r -a COUNTER_EXTRA <<< "${IBEX_TPCH_COUNTER_ARGS:-}"
            echo "=== counters: SF-${scale} cores ${IBEX_TPCH_CORES} ==="
            uv run --project /ibex python3 /ibex/benchmarking/tpch/perf_counters.py \
                --sf "$scale" --pdsh-root "$PDSH_ROOT" --cores "$IBEX_TPCH_CORES" \
                --engines "${IBEX_TPCH_COUNTER_ENGINES:-ibex,polars,duckdb}" \
                --queries "${IBEX_TPCH_COUNTER_QUERIES:-q01,q09,q21}" \
                --events "${IBEX_TPCH_COUNTER_EVENTS:-basic,memory,stalls,topdown}" \
                --warmup "${IBEX_WARMUP:-1}" --out "$COUNTERS_OUT" "${COUNTER_EXTRA[@]}" \
                || echo "perf_counters SF-${scale} exited $?" >> "$COUNTERS_OUT/failures.txt"
            push_partial_tpch
            continue
        fi
        HOST_OUT=/ibex/benchmarking/tpch/results/host
        for cores in "${TPCH_CORE_LIST[@]}"; do
            CORE_ARGS=()
            if [[ -n "$cores" && "$cores" != "0" ]]; then
                CORE_ARGS=(--cores "$cores" --label "aws sf${scale} ${cores}c")
            fi
            write_host_memory_facts "$HOST_OUT/memory_sf${scale}_${cores}c_before.txt"
            bash /ibex/benchmarking/tpch/run_bench.sh "${TPCH_ARGS[@]}" "${CORE_ARGS[@]}"
            write_host_memory_facts "$HOST_OUT/memory_sf${scale}_${cores}c_after.txt"
            # After run_bench.sh, which points the parquet symlink at this scale.
            perf_stat_pdsh_ibex "$cores" "$HOST_OUT/sf${scale}"
            push_partial_tpch
        done
    done
    exit 0
fi

# ── h2o db-benchmark mode (run-h2o.sh) ────────────────────────────────────────
# The h2o groupby + join questions on the upstream data (benchmarking/h2o):
# Ibex, Polars 2 streaming and DuckDB, every engine pinned to the same cores by
# run.py. One full run per core count in IBEX_H2O_CORES, on this one box, so a
# 1-core and an 8-core row share the hardware. Each finished count is pushed as
# a partial artifact; the final one ships from the EXIT trap with the bench log,
# so a failure still leaves its evidence.
if [[ "${IBEX_H2O_MODE:-0}" == "1" ]]; then
    H2O_DIR=/ibex/benchmarking/h2o
    H2O_WORK=/ibex/benchmarking/results/h2o-current
    H2O_OUT="$H2O_WORK/results"
    ARTIFACT=/ibex/benchmarking/results/h2o.tar.gz

    finish_h2o() {
        local code=$?
        set +e
        mkdir -p /ibex/benchmarking/results "$H2O_OUT"
        echo "exit_code=$code" > "$H2O_OUT/exit_code.txt"
        cp /var/log/ibex-bench.log "$H2O_OUT/ibex-bench.log" 2>/dev/null
        {
            echo "ibex_commit=$(git -C /ibex rev-parse HEAD)"
            uv run --project /ibex python3 -c 'import duckdb, polars; print(f"duckdb={duckdb.__version__}"); print(f"polars={polars.__version__}")'
            lscpu
        } > "$H2O_OUT/versions.txt" 2>&1 || true
        local key="${IBEX_RESULT_KEY%.tar.gz}.partial.tar.gz"
        [[ "$code" -eq 0 ]] && key="$IBEX_RESULT_KEY"
        tar -C "$H2O_WORK" -czf "$ARTIFACT" results
        aws s3 cp "$ARTIFACT" "s3://${IBEX_S3_BUCKET}/${key}" --region "${IBEX_REGION}" || true
        shutdown -h now
        return "$code"
    }
    trap finish_h2o EXIT

    # Its own key: the launcher's wait loop exits as soon as the final key
    # appears, so a partial there would pass for a finished run.
    push_partial_h2o() {
        mkdir -p /ibex/benchmarking/results
        tar -C "$H2O_WORK" -czf "$ARTIFACT" results 2>/dev/null || return 0
        aws s3 cp "$ARTIFACT" "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY%.tar.gz}.partial.tar.gz" \
            --region "${IBEX_REGION}" >/dev/null 2>&1 || true
    }

    build_ibex
    uv sync --project /ibex
    mkdir -p "$H2O_OUT"
    python3 "$H2O_DIR/provenance.py" --build-dir /ibex/build-release --build
    uv run --project /ibex python3 "$H2O_DIR/check_results.py" "$H2O_OUT" --write-plan \
        --data "$IBEX_H2O_DATA" --cores "${IBEX_H2O_CORES:-1}"
    IFS=',' read -r -a H2O_DATA <<< "${IBEX_H2O_DATA}"
    h2o_gen_data "${H2O_DATA[@]}"

    # A MISMATCH makes run.py exit non-zero after writing its TSV; record that
    # and carry on, so one bad cell does not cost the other core counts.
    IFS=',' read -r -a H2O_CORE_LIST <<< "${IBEX_H2O_CORES:-1}"
    for cores in "${H2O_CORE_LIST[@]}"; do
        echo "=== h2o: ${cores} core(s) ==="
        write_host_memory_facts "$H2O_OUT/host/memory_${cores}c_before.txt"
        uv run --project /ibex "$H2O_DIR/run.py" "${H2O_DATA[@]}" --threads "$cores" \
            --warmup "${IBEX_WARMUP:-1}" --iters "${IBEX_ITERS:-5}" \
            --out "$H2O_OUT/h2o_${cores}c.tsv" \
            > "$H2O_OUT/summary_${cores}c.txt" \
            || echo "run.py ${cores}c exited $?" >> "$H2O_OUT/failures.txt"
        cat "$H2O_OUT/summary_${cores}c.txt"
        write_host_memory_facts "$H2O_OUT/host/memory_${cores}c_after.txt"
        push_partial_h2o
    done
    uv run --project /ibex python3 "$H2O_DIR/check_results.py" "$H2O_OUT"
    exit 0
fi

# ── Polars-engines mode (run-polars-engines.sh) ──────────────────────────────
# The same Polars query code on Polars' streaming engine and on IbexEngine
# (python/ibex_polars), over PDS-H and the h2o db-benchmark, via
# python/bench_polars_engines.sh. One run per thread count in
# IBEX_PE_THREADS, on this one box; each finished count is pushed as a partial
# artifact, and the final one ships from the EXIT trap with the bench log.
if [[ "${IBEX_POLARS_ENGINES_MODE:-0}" == "1" ]]; then
    PE_WORK=/ibex/benchmarking/results/polars-engines-current
    PE_OUT="$PE_WORK/results"
    ARTIFACT=/ibex/benchmarking/results/polars-engines.tar.gz

    finish_polars_engines() {
        local code=$?
        set +e
        mkdir -p /ibex/benchmarking/results "$PE_OUT"
        echo "exit_code=$code" > "$PE_OUT/exit_code.txt"
        cp /var/log/ibex-bench.log "$PE_OUT/ibex-bench.log" 2>/dev/null
        {
            echo "ibex_commit=$(git -C /ibex rev-parse HEAD)"
            echo "pdsh_commit=$PDSH_COMMIT"
            echo "pdsh_patches=$(cd /ibex/benchmarking/pdsh-patches 2>/dev/null && ls -- *.patch 2>/dev/null | tr '\n' ' ')"
            /ibex/.venv/bin/python -c 'import sys, polars, pyarrow; print(f"python={sys.version.split()[0]}"); print(f"polars={polars.__version__}"); print(f"pyarrow={pyarrow.__version__}")'
            lscpu
        } > "$PE_OUT/versions.txt" 2>&1
        # The run's own failed-validation directories hold the evidence.
        /ibex/.venv/bin/python /ibex/python/summarize_polars_engines.py "$PE_OUT" \
            > "$PE_OUT/summary.md" 2>&1
        local key="${IBEX_RESULT_KEY%.tar.gz}.partial.tar.gz"
        [[ "$code" -eq 0 ]] && key="$IBEX_RESULT_KEY"
        tar -C "$PE_WORK" -czf "$ARTIFACT" results
        aws s3 cp "$ARTIFACT" "s3://${IBEX_S3_BUCKET}/${key}" --region "${IBEX_REGION}" || true
        shutdown -h now
        return "$code"
    }
    trap finish_polars_engines EXIT

    # Its own key: the launcher's wait loop exits as soon as the final key
    # appears, so a partial there would pass for a finished run.
    push_partial_polars_engines() {
        mkdir -p /ibex/benchmarking/results
        tar -C "$PE_WORK" -czf "$ARTIFACT" results 2>/dev/null || return 0
        aws s3 cp "$ARTIFACT" "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY%.tar.gz}.partial.tar.gz" \
            --region "${IBEX_REGION}" >/dev/null 2>&1 || true
    }

    # The venv first, so the bridge is built for the interpreter that imports
    # it. Both variables: a fresh configure otherwise keeps whichever Python
    # the vendored AWS SDK found first.
    uv sync --project /ibex
    IBEX_CMAKE_EXTRA_ARGS=(-DIBEX_BUILD_PYTHON_BRIDGE=ON -DIBEX_BUILD_PARQUET=ON
                           -DIBEX_PYTHON_EXECUTABLE=/ibex/.venv/bin/python
                           -DPython3_EXECUTABLE=/ibex/.venv/bin/python)
    build_ibex
    PYTHONSAFEPATH=1 PYTHONPATH=/ibex/build-release/python:/ibex/python \
        /ibex/.venv/bin/python -c 'import ibex_pyarrow; from ibex_polars import IbexEngine'
    mkdir -p "$PE_OUT"
    python3 /ibex/benchmarking/h2o/provenance.py --build-dir /ibex/build-release --build

    IFS=',' read -r -a PE_H2O_DATA <<< "${IBEX_PE_H2O_DATA}"
    h2o_gen_data "${PE_H2O_DATA[@]}"
    pdsh_checkout
    pe_scale="$(pdsh_data_tables "${IBEX_PE_SF:-10}")"
    # A failed validation makes the driver exit non-zero after the other
    # suites ran; record it and carry on, so one bad cell does not cost the
    # other thread counts.
    IFS=',' read -r -a PE_THREAD_LIST <<< "${IBEX_PE_THREADS:-8,1}"
    for threads in "${PE_THREAD_LIST[@]}"; do
        echo "=== Polars engines: ${threads} thread(s) ==="
        write_host_memory_facts "$PE_OUT/host/memory_${threads}t_before.txt"
        bash /ibex/python/bench_polars_engines.sh --threads "$threads" \
            --pdsh-root "$PDSH_ROOT" --pdsh-data "$PDSH_ROOT/data/tables/scale-${pe_scale}" \
            --h2o-data "$IBEX_PE_H2O_DATA" --warmup "${IBEX_WARMUP:-1}" --iters "${IBEX_ITERS:-5}" \
            --pdsh-iters "${IBEX_PE_PDSH_ITERS:-6}" --out-dir "$PE_OUT" \
            || echo "bench_polars_engines.sh ${threads}t exited $?" >> "$PE_OUT/failures.txt"
        write_host_memory_facts "$PE_OUT/host/memory_${threads}t_after.txt"
        push_partial_polars_engines
    done
    # Any failure fails the run, so its artifact lands under the partial key.
    [[ ! -s "$PE_OUT/failures.txt" ]]
    exit 0
fi

# ── Window-OHLC mode (run-window-ohlc.sh) ──────────────────────────────────────
# Rolling open/close bars per time window per symbol, across Ibex, Polars and
# DuckDB on identical Ibex-generated Parquet.
#
# Two sweeps, because the query has two independent scaling axes and they pull
# in opposite directions for different engines: symbol count at a fixed row
# count, and row count at a fixed symbol count.
#
# Every engine is pinned to the same cores and given the same thread budget, so
# a result is "this engine on N cores" rather than "this engine on whatever
# pool it chose". That is the whole reason for running on a clean box.
if [[ "${IBEX_OHLC_MODE:-0}" == "1" ]]; then
    OHLC_DIR=/ibex/benchmarking/window_ohlc
    OHLC_OUT="$OHLC_DIR/results"
    ARTIFACT=/ibex/benchmarking/results/window_ohlc.tar.gz
    # Partial snapshots go to their OWN key. They must not share the final one:
    # the launcher's wait loop exits as soon as that key appears, so a
    # first-sweep snapshot published there would masquerade as a finished run.
    PARTIAL_KEY="${IBEX_RESULT_KEY%.tar.gz}.partial.tar.gz"

    # Ship whatever is finished so far. Called after every sweep, because the
    # EXIT trap being the only uploader once held five hours of completed
    # sweeps hostage to a single slow cell -- any stall lost the entire run.
    push_partial_ohlc() {
        mkdir -p "$OHLC_OUT" /ibex/benchmarking/results
        tar -C "$OHLC_DIR" -czf "$ARTIFACT" results 2>/dev/null || return 0
        aws s3 cp "$ARTIFACT" "s3://${IBEX_S3_BUCKET}/${PARTIAL_KEY}" \
            --region "${IBEX_REGION}" >/dev/null 2>&1 || true
    }

    finish_ohlc() {
        local code=$?
        mkdir -p "$OHLC_OUT" /ibex/benchmarking/results
        {
            echo "ibex_commit=$(git -C /ibex rev-parse HEAD)"
            # IMDSv2 is enforced, so the metadata call needs a token first --
            # a plain GET returns 401 and the type silently reads "unknown".
            imds_token=$(curl -fsS --max-time 5 -X PUT \
                -H "X-aws-ec2-metadata-token-ttl-seconds: 60" \
                http://169.254.169.254/latest/api/token 2>/dev/null || true)
            echo "instance_type=$(curl -fsS --max-time 5 \
                -H "X-aws-ec2-metadata-token: ${imds_token}" \
                http://169.254.169.254/latest/meta-data/instance-type 2>/dev/null || echo unknown)"
            echo "nproc=$(nproc)"
            echo "cores_swept=${IBEX_OHLC_CORES:-}"
            echo "engines=ibex polars duckdb clickhouse"
            # The tick spacing IS part of the result: at gen::ticks' own 1000ms
            # default a 10s bar holds ~1 tick and the bar suites measure
            # group-by cardinality instead of aggregation.
            echo "tick_interval_ms=$(uv run --project /ibex python3 -c \
                'import importlib.util as u; s=u.spec_from_file_location("r","/ibex/benchmarking/window_ohlc/run.py"); m=u.module_from_spec(s); s.loader.exec_module(m); print(m.TICK_INTERVAL_MS)' 2>/dev/null || echo unknown)"
            uv run --project /ibex python3 -c 'import duckdb, polars, chdb; print(f"duckdb={duckdb.__version__}"); print(f"polars={polars.__version__}"); print(f"chdb={chdb.__version__}")'
        } > "$OHLC_OUT/versions.txt" 2>&1 || true
        tar -C "$OHLC_DIR" -czf "$ARTIFACT" results
        aws s3 cp "$ARTIFACT" "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY}" --region "${IBEX_REGION}" || true
        shutdown -h now
        return "$code"
    }
    trap finish_ohlc EXIT

    build_ibex
    uv sync --project /ibex
    mkdir -p "$OHLC_OUT"

    read -r -a OHLC_ROWS <<< "${IBEX_OHLC_ROWS:-5000000 20000000 50000000}"
    read -r -a OHLC_SYMBOLS <<< "${IBEX_OHLC_SYMBOLS:-3 8 20 100}"
    read -r -a OHLC_CORES <<< "${IBEX_OHLC_CORES:-$(nproc)}"
    OHLC_ITERS="${IBEX_OHLC_ITERS:-5}"
    OHLC_SWEEP_ROWS="${IBEX_OHLC_SWEEP_ROWS:-20000000}"
    OHLC_SWEEP_SYMBOLS="${IBEX_OHLC_SWEEP_SYMBOLS:-3}"

    # $1 = cores, $2 = output basename, rest = run.py arguments.
    # `--threads "$n"` gives EVERY engine the same budget (Polars, Ibex, DuckDB
    # and ClickHouse alike) rather than pinning only some of them; the taskset
    # then bounds the whole process. Passing `--threads auto` with
    # `--duckdb-threads` was the shape that once handicapped two engines
    # threefold and reported it as a comparison.
    run_ohlc() {
        local n="$1" name="$2"
        shift 2
        echo "=== window-ohlc: $name on ${n} core(s)"
        taskset -c "0-$((n - 1))" \
            uv run --project /ibex python3 "$OHLC_DIR/run.py" \
                --engines ibex polars duckdb clickhouse \
                --iters "$OHLC_ITERS" --threads "$n" \
                --window aligned sliding \
                --budget-s "${IBEX_OHLC_BUDGET_S:-300}" \
                --out "$OHLC_OUT/${name}.tsv" "$@"
        push_partial_ohlc
    }

    # The finished-bars companion: one row per bucket per symbol, where the
    # competition gets group_by_dynamic / plain GROUP BY instead of per-row
    # window functions. A narrow gap published beside a wide one is what makes
    # the wide one believable.
    run_resample() {
        local n="$1" name="$2"
        shift 2
        echo "=== resample: $name on ${n} core(s)"
        taskset -c "0-$((n - 1))" \
            uv run --project /ibex python3 "$OHLC_DIR/resample_run.py" \
                --engines ibex polars duckdb clickhouse \
                --iters "$OHLC_ITERS" --threads "$n" \
                --budget-s "${IBEX_OHLC_BUDGET_S:-300}" \
                --out "$OHLC_OUT/${name}.tsv" "$@"
        push_partial_ohlc
    }

    # Prove the four engines agree before spending hours timing them. A suite
    # that reports four numbers for four different answers is worth nothing,
    # and this is cheap at 1M rows.
    echo "=== verifying all engines agree (1M rows)"
    taskset -c "0-$((${OHLC_CORES[0]} - 1))" \
        uv run --project /ibex python3 "$OHLC_DIR/run.py" \
            --rows 1000000 --symbols "${OHLC_SYMBOLS[@]}" \
            --window aligned sliding --verify \
        || echo "!!! VERIFY FAILED -- timings below are not a comparison"
    taskset -c "0-$((${OHLC_CORES[0]} - 1))" \
        uv run --project /ibex python3 "$OHLC_DIR/resample_run.py" \
            --rows 1000000 --symbols "${OHLC_SYMBOLS[@]}" --verify \
        || echo "!!! RESAMPLE VERIFY FAILED -- timings below are not a comparison"

    # Generated once per (rows, symbols) pair and reused by every core count,
    # so the sweeps below compare compute rather than data.
    for n in "${OHLC_CORES[@]}"; do
        run_ohlc "$n" "symbols_c${n}" \
            --rows "$OHLC_SWEEP_ROWS" --symbols "${OHLC_SYMBOLS[@]}"
        run_ohlc "$n" "rows_c${n}" \
            --rows "${OHLC_ROWS[@]}" --symbols "$OHLC_SWEEP_SYMBOLS"
        run_resample "$n" "resample_symbols_c${n}" \
            --rows "$OHLC_SWEEP_ROWS" --symbols "${OHLC_SYMBOLS[@]}"
        run_resample "$n" "resample_rows_c${n}" \
            --rows "${OHLC_ROWS[@]}" --symbols "$OHLC_SWEEP_SYMBOLS"
    done
    exit 0
fi

# ── R-only mode (run-r-only.sh) ───────────────────────────────────────────────
# data.table vs in-memory dplyr vs Ibex's lazy dplyr backend, over the website
# suite's fixtures, at one row count after another.
#
# The sweep is driven one size per invocation rather than handing the whole list
# to run_r_only.sh, for two reasons: the artifact can then be refreshed after
# every size, so an interrupted run still yields what finished; and each size's
# generated fixtures are deleted before the next is generated, which is what
# keeps a 32M sweep inside the box's disk.
if [[ "${IBEX_R_ONLY_MODE:-0}" == "1" ]]; then
    R_ONLY_OUT=/ibex/benchmarking/results/r_only
    ARTIFACT=/ibex/benchmarking/results/r_only.tar.gz
    # Partial snapshots need their OWN key: the launcher's wait loop returns as
    # soon as the final key appears, so publishing a first-size snapshot there
    # would masquerade as a finished sweep.
    PARTIAL_KEY="${IBEX_RESULT_KEY%.tar.gz}.partial.tar.gz"
    # The launcher waits for this marker rather than merely for the archive.
    # The EXIT trap can still package a useful partial artifact after a setup
    # failure, but that must never be presented as a completed benchmark.
    COMPLETE_KEY="${IBEX_R_ONLY_COMPLETE_KEY:?IBEX_R_ONLY_COMPLETE_KEY not set}"
    R_ONLY_LIB=/opt/ibex-rlib
    R_ONLY_STAGE=bootstrap
    R_ONLY_FAILED_SIZES=()
    R_ONLY_COMPLETED_SIZES=()

    record_r_only_failure() {
        local code=$?
        trap - ERR
        mkdir -p "$R_ONLY_OUT"
        {
            echo "exit_code=${code}"
            echo "stage=${R_ONLY_STAGE}"
            echo "command=${BASH_COMMAND}"
        } > "$R_ONLY_OUT/failure.txt"
        return "$code"
    }
    trap record_r_only_failure ERR

    # Stitch every size that has finished into one TSV, then tar it. Rebuilt
    # from the per-size files each time rather than appended to, so it is
    # correct whether it runs after size three or after the last one.
    pack_r_only() {
        mkdir -p "$R_ONLY_OUT"
        local combined="$R_ONLY_OUT/combined.tsv" dir rows
        printf 'dataset_rows\tframework\tquery\tavg_ms\tmin_ms\tmax_ms\tstddev_ms\tp95_ms\tp99_ms\trows\tpeak_rss_mb\n' > "$combined"
        for dir in "$R_ONLY_OUT"/*/; do
            [[ -f "$dir/r_only.tsv" ]] || continue
            rows="$(basename "$dir")"
            tail -n +2 "$dir/r_only.tsv" \
                | awk -v n="$rows" 'BEGIN { FS = OFS = "\t" } { print n, $0 }' >> "$combined"
        done
        tar -C /ibex/benchmarking/results -czf "$ARTIFACT" r_only
    }

    push_partial_r_only() {
        pack_r_only 2>/dev/null || return 0
        aws s3 cp "$ARTIFACT" "s3://${IBEX_S3_BUCKET}/${PARTIAL_KEY}" \
            --region "${IBEX_REGION}" >/dev/null 2>&1 || true
    }

    finish_r_only() {
        local code=$?
        mkdir -p "$R_ONLY_OUT"
        if [[ "$code" -ne 0 && -f /var/log/ibex-bench.log ]]; then
            # EC2 console output is finite and often truncates the command that
            # failed. Keep its useful tail inside the recoverable partial tarball.
            tail -n 200 /var/log/ibex-bench.log > "$R_ONLY_OUT/failure.log" || true
        fi
        {
            echo "ibex_commit=$(git -C /ibex rev-parse HEAD)"
            # IMDSv2 is enforced, so the metadata call needs a token first — a
            # plain GET returns 401 and the type silently reads "unknown".
            imds_token=$(curl -fsS --max-time 5 -X PUT \
                -H "X-aws-ec2-metadata-token-ttl-seconds: 60" \
                http://169.254.169.254/latest/api/token 2>/dev/null || true)
            echo "instance_type=$(curl -fsS --max-time 5 \
                -H "X-aws-ec2-metadata-token: ${imds_token}" \
                http://169.254.169.254/latest/meta-data/instance-type 2>/dev/null || echo unknown)"
            echo "nproc=$(nproc)"
            echo "cores_used=${IBEX_R_ONLY_CORES:-$(nproc)}"
            echo "sizes=${IBEX_SIZES:-}"
            echo "warmup=${IBEX_WARMUP:-1} iters=${IBEX_ITERS:-5}"
            echo "runner_exit_code=${code}"
            echo "runner_stage=${R_ONLY_STAGE}"
            echo "completed_sizes=${R_ONLY_COMPLETED_SIZES[*]:-}"
            echo "failed_sizes=${R_ONLY_FAILED_SIZES[*]:-}"
            echo "R=$(Rscript --version 2>&1 | head -1)"
            R_LIBS_USER="$R_ONLY_LIB" Rscript --vanilla -e 'cat(sprintf("data.table=%s\ndplyr=%s\n", packageVersion("data.table"), packageVersion("dplyr")))' 2>/dev/null || true
        } > "$R_ONLY_OUT/versions.txt" 2>&1 || true
        if [[ "$code" -eq 0 ]]; then
            if pack_r_only && aws s3 cp "$ARTIFACT" \
                    "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY}" --region "${IBEX_REGION}"; then
                # This is written last. Its presence proves the archive was
                # produced by a clean runner exit and uploaded successfully.
                printf 'complete\n' | aws s3 cp - "s3://${IBEX_S3_BUCKET}/${COMPLETE_KEY}" \
                    --region "${IBEX_REGION}" || true
            else
                push_partial_r_only
            fi
        else
            # Keep diagnostic state and any already-finished sizes recoverable,
            # but never publish either the final artifact or its completion marker.
            push_partial_r_only
        fi
        shutdown -h now
        return "$code"
    }
    trap finish_r_only EXIT

    R_ONLY_STAGE=build
    build_ibex
    R_ONLY_STAGE=python-environment
    uv sync --project /ibex   # gen_data.py runs under uv

    # Install the R package ONCE, into a lib that outlives each size's run, and
    # from a TARBALL rather than the source directory: `ibex.so` depends on the
    # package's own objects and not on the static libraries it links, so
    # installing the source tree in place can reuse stale objects and silently
    # benchmark a previous engine. `R CMD build` copies to a clean tree, which
    # is what makes the install honest.
    mkdir -p "$R_ONLY_LIB"
    R_ONLY_STAGE=r-package-install
    (
        cd /tmp
        IBEX_ROOT=/ibex IBEX_BUILD_DIR=/ibex/build-release R CMD build /ibex/r/ibex
        IBEX_ROOT=/ibex IBEX_BUILD_DIR=/ibex/build-release \
            R CMD INSTALL --library="$R_ONLY_LIB" ibex_*.tar.gz
    )
    export R_LIBS_USER="$R_ONLY_LIB"

    R_ONLY_CORES="${IBEX_R_ONLY_CORES:-$(nproc)}"
    # Hold every framework to the same budget. `taskset` bounds the process, and
    # the two variables stop Ibex's worker pool and data.table's OpenMP pool
    # from each sizing themselves from nproc and oversubscribing the pinned set.
    export IBEX_CORES="$R_ONLY_CORES"
    export OMP_NUM_THREADS="$R_ONLY_CORES"

    mkdir -p "$R_ONLY_OUT"
    IFS=',' read -r -a R_ONLY_SIZES <<< "${IBEX_SIZES:-1M,2M,4M,8M,16M,32M}"
    for size in "${R_ONLY_SIZES[@]}"; do
        echo "=== r-only suite: ${size} on ${R_ONLY_CORES} core(s)"
        # Non-fatal: one size running out of memory at the top of the sweep must
        # not discard the sizes below it, which are already on disk.
        R_ONLY_STAGE="benchmark-${size}"
        if taskset -c "0-$((R_ONLY_CORES - 1))" \
                bash /ibex/benchmarking/run_r_only.sh \
                    --sizes "$size" \
                    --warmup "${IBEX_WARMUP:-1}" \
                    --iters "${IBEX_ITERS:-5}" \
                    --skip-install; then
            R_ONLY_COMPLETED_SIZES+=("$size")
        else
            R_ONLY_FAILED_SIZES+=("$size")
            echo "WARNING: r-only suite failed at ${size}; keeping earlier sizes" >&2
        fi
        push_partial_r_only
    done
    R_ONLY_STAGE=complete
    exit 0
fi

# ── Thread-scaling mode (run-thread-scaling.sh) ───────────────────────────────
# The same suite at one dataset size, once per thread count, so each engine's
# per-query curve across core counts is measurable rather than inferred from two
# points (`ibex` and `ibex-st`).
#
# The box facts written here are the point of the artifact as much as the
# timings are: a scaling curve without the physical-core count beside it cannot
# be read, because the knee where the sweep starts filling SMT siblings instead
# of cores is otherwise invisible.
if [[ "${IBEX_SCALING_MODE:-0}" == "1" ]]; then
    build_ibex

    SCALING_CSV=/ibex/benchmarking/results/thread_scaling.csv
    PARTIAL_KEY="${IBEX_RESULT_KEY%.csv}.partial.csv"
    BOX_KEY="${IBEX_RESULT_KEY%.csv}.box.txt"
    BOX_FACTS=/ibex/benchmarking/results/thread_scaling.box.txt
    PERF_OUT=/ibex/benchmarking/results/thread_scaling_perf

    write_box_facts() {
        mkdir -p "$(dirname "$BOX_FACTS")"
        {
            echo "ibex_commit=$(git -C /ibex rev-parse HEAD)"
            # IMDSv2 is enforced: a plain GET returns 401 and the type would
            # silently read "unknown".
            imds_token=$(curl -fsS --max-time 5 -X PUT \
                -H "X-aws-ec2-metadata-token-ttl-seconds: 60" \
                http://169.254.169.254/latest/api/token 2>/dev/null || true)
            echo "instance_type=$(curl -fsS --max-time 5 \
                -H "X-aws-ec2-metadata-token: ${imds_token}" \
                http://169.254.169.254/latest/meta-data/instance-type 2>/dev/null || echo unknown)"
            echo "nproc=$(nproc)"
            # lscpu is the authority on the box itself; describe-instance-types
            # is the launcher's view. When CpuOptions disabled SMT they disagree,
            # and the box wins.
            echo "physical_cores=$(lscpu -p=Core,Socket 2>/dev/null | grep -v '^#' | sort -u | wc -l)"
            echo "threads_per_core=$(lscpu 2>/dev/null | awk -F: '/Thread\(s\) per core/ {gsub(/ /,"",$2); print $2}' || echo unknown)"
            echo "model_name=$(lscpu 2>/dev/null | awk -F: '/Model name/ {sub(/^ +/,"",$2); print $2; exit}')"
            echo "mem_total_kb=$(awk '/MemTotal/ {print $2}' /proc/meminfo)"
            echo "thread_sweep=${IBEX_SCALING_THREADS:-}"
            echo "dataset_rows=${IBEX_SCALING_ROWS:-}"
            echo "engines=${IBEX_SCALING_ENGINES:-}"
            echo "warmup=${IBEX_WARMUP:-1} iters=${IBEX_ITERS:-5}"
            echo "clang=$(clang++-${CLANG_VERSION} --version 2>/dev/null | head -1)"
        } > "$BOX_FACTS" 2>/dev/null || true
        # THP and hugepage state before and after the sweep, in the box facts
        # (the only host file this mode uploads).
        write_host_memory_facts "${BOX_FACTS%.txt}.memory_after.txt"
        local when f
        for when in before after; do
            { echo "## host memory, ${when} the sweep"
              cat "${BOX_FACTS%.txt}.memory_${when}.txt"; } >> "$BOX_FACTS" 2>/dev/null || true
        done
        # perf stat output too: box.txt is this mode's only uploaded host file.
        for f in "$PERF_OUT"/perf_stat_*.txt "$PERF_OUT"/failures.txt; do
            [[ -f "$f" ]] || continue
            { echo "## $(basename "$f")"; cat "$f"; } >> "$BOX_FACTS" 2>/dev/null || true
        done
    }

    finish_scaling() {
        local code=$?
        [[ -n "${SCALING_UPLOADER_PID:-}" ]] && kill "${SCALING_UPLOADER_PID}" 2>/dev/null || true
        write_box_facts
        aws s3 cp "$BOX_FACTS" "s3://${IBEX_S3_BUCKET}/${BOX_KEY}" \
            --region "${IBEX_REGION}" --only-show-errors || true
        if [[ -f "$SCALING_CSV" ]]; then
            aws s3 cp "$SCALING_CSV" "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY}" \
                --region "${IBEX_REGION}" \
                && echo "Results uploaded (sweep exit ${code})" \
                || echo "WARNING: result upload failed (sweep exit ${code})"
        else
            echo "No results to upload (sweep exit ${code})"
        fi
        shutdown -h now
    }
    trap finish_scaling EXIT

    ( while sleep 60; do
          [[ -f "$SCALING_CSV" ]] && aws s3 cp "$SCALING_CSV" \
              "s3://${IBEX_S3_BUCKET}/${PARTIAL_KEY}" \
              --region "${IBEX_REGION}" --only-show-errors || true
      done ) &
    SCALING_UPLOADER_PID=$!

    write_host_memory_facts "${BOX_FACTS%.txt}.memory_before.txt"

    # The sweep exits non-zero when any pass is incomplete. That must not skip
    # the upload — a curve with one hole is still the run's whole output — so
    # the EXIT trap above owns the upload and the failure is only reported.
    IBEX_ROOT=/ibex BUILD_DIR=/ibex/build-release IBEX_SCALING_KEEP_DATA=1 \
        bash /ibex/benchmarking/run_thread_scaling.sh \
            --threads "${IBEX_SCALING_THREADS:-1,2,4,8}" \
            --rows "${IBEX_SCALING_ROWS:-16M}" \
            --engines "${IBEX_SCALING_ENGINES:-ibex,python,duckdb}" \
            --warmup "${IBEX_WARMUP:-1}" \
            --iters "${IBEX_ITERS:-5}" \
            --out "$SCALING_CSV" \
        || echo "WARNING: thread sweep reported failures; uploading what completed" >&2

    # After the sweep, so the counters cannot perturb its timings.
    if ensure_perf; then
        IFS=',' read -r -a PERF_THREADS <<< "${IBEX_SCALING_THREADS:-1,2,4,8}"
        for t in "${PERF_THREADS[@]}"; do
            (( t <= $(nproc) )) || continue
            perf_stat_scaling_ibex "$t" "${IBEX_SCALING_ROWS:-16M}" "$PERF_OUT"
        done
    else
        echo "perf unavailable; thread sweep runs without perf stat counters" >&2
        mkdir -p "$PERF_OUT"
        echo "perf unavailable on this box" >> "$PERF_OUT/failures.txt"
    fi
    rm -rf /ibex/benchmarking/data/scales

    exit 0
fi

if [[ "${IBEX_BUILD_REQUIRED:-1}" == "1" ]]; then
    build_ibex
    python3 /ibex/benchmarking/h2o/provenance.py --build-dir /ibex/build-release --build
else
    echo "Skipping Ibex CMake build (selected benchmark engine does not use it)."
fi

# Each launch produces a complete, self-contained CSV. The default arg set runs
# the full multi-threaded engine set + pandas + dplyr and duckdb at every size;
# single-thread variants only when IBEX_BOTH_THREADING=1. IBEX_SUITE_ARGS, when
# set, REPLACES this default set verbatim — run-per-engine.sh uses it to enable
# exactly one engine per instance.
cd /ibex/benchmarking
if [[ -n "${IBEX_SUITE_ARGS:-}" ]]; then
    read -r -a SUITE_ARGS <<< "${IBEX_SUITE_ARGS}"
else
    SUITE_ARGS=(--skip-ibex-compiled --duckdb-all-sizes)
    if [[ "${IBEX_BOTH_THREADING:-0}" != "1" ]]; then
        SUITE_ARGS+=(--skip-duckdb-st --skip-datafusion-st --skip-clickhouse-st)
    fi
fi

TF_ROWS_ARG=()
if [[ -n "${IBEX_TF_ROWS:-}" ]]; then
    TF_ROWS_ARG=(--tf-rows "${IBEX_TF_ROWS}")
fi

# ── Upload results + self-terminate on ANY exit ───────────────────────────────
# Accepted results are promoted only after the suite's correctness gates pass.
# Partial results live under a separate name and are never uploaded as final.
CSV=/ibex/benchmarking/results/scales.csv
PENDING_CSV=/ibex/benchmarking/results/scales.pending.csv
PARTIAL_KEY="${IBEX_RESULT_KEY%scales.csv}scales.partial.csv"
CHECKS_KEY="${IBEX_RESULT_KEY%scales.csv}checks.tar.gz"

finish() {
    local code=$?
    [[ -n "${UPLOADER_PID:-}" ]] && kill "${UPLOADER_PID}" 2>/dev/null || true
    if [[ "$code" -eq 0 && -f "$CSV" ]]; then
        # The fleet merger needs the digests and bounded-check report from the
        # exact workers that ran, before it may accept their combined CSV.
        if python3 /ibex/benchmarking/package_scale_checks.py \
                /ibex/benchmarking/results /tmp/ibex-scale-checks.tar.gz &&
           aws s3 cp /tmp/ibex-scale-checks.tar.gz \
                "s3://${IBEX_S3_BUCKET}/${CHECKS_KEY}" --region "${IBEX_REGION}" &&
           aws s3 cp "$CSV" "s3://${IBEX_S3_BUCKET}/${IBEX_RESULT_KEY}" \
                --region "${IBEX_REGION}"; then
            echo "Validated results and correctness artifacts uploaded"
        else
            echo "WARNING: final result upload failed"
        fi
    elif [[ -f "$PENDING_CSV" ]]; then
        aws s3 cp "$PENDING_CSV" "s3://${IBEX_S3_BUCKET}/${PARTIAL_KEY}" \
            --region "${IBEX_REGION}" || true
        echo "Incomplete run (suite exit ${code}); uploaded partial results only"
    else
        echo "No accepted results to upload (suite exit ${code})"
    fi
    shutdown -h now
}
trap finish EXIT

# Periodic partial-result uploader: sync the in-progress scales.pending.csv every 60s so
# completed sizes are visible long before the whole sweep finishes.
( while sleep 60; do
      [[ -f "$PENDING_CSV" ]] && aws s3 cp "$PENDING_CSV" \
          "s3://${IBEX_S3_BUCKET}/${PARTIAL_KEY}" \
          --region "${IBEX_REGION}" --only-show-errors || true
  done ) &
UPLOADER_PID=$!

# Keep the scaling runner off Ubuntu's system Python. Apt can replace that
# executable in place during a sweep, even when its version number stays the
# same. Resolve the project environment once before recording provenance.
export UV_PYTHON=3.14.8
export UV_MANAGED_PYTHON=1
export UV_PROJECT_ENVIRONMENT=/ibex/.venv-scale
uv sync --locked --project /ibex
export UV_NO_SYNC=1
export PATH="$UV_PROJECT_ENVIRONMENT/bin:$PATH"
python3 -VV

IBEX_ROOT=/ibex BUILD_DIR=/ibex/build-release \
    bash run_scale_suite.sh \
        --sizes "${IBEX_SIZES}" \
        --warmup "${IBEX_WARMUP}" \
        --iters "${IBEX_ITERS}" \
        "${TF_ROWS_ARG[@]}" \
        "${SUITE_ARGS[@]}"

# Result upload and self-termination are handled by the EXIT trap above.
