#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
#
# Install an ADBC driver so `adbc::connect("<name>", ...)` finds it by name.
#
#   scripts/install_adbc_driver.sh [--dest DIR] sqlite|postgresql|duckdb|mysql ...
#
# sqlite and postgresql are Apache Arrow ADBC's own builds, taken from their
# PyPI wheels (a wheel is a zip; the C driver inside needs only
# libc/libstdc++, and Python is not involved). duckdb (DuckDB Foundation, MIT)
# and mysql (ADBC Driver Foundry, Apache-2.0) are the tarballs of Columnar's
# public driver registry, the ones `dbc install` fetches; dbc is not needed.
# Every download is pinned by version and SHA-256 below and verified before
# anything is unpacked. Needs curl (or wget), unzip, tar, and sha256sum (or
# shasum).
#
# Each driver goes to DIR/<name>/ with a manifest DIR/<name>.toml. DIR is, in
# order: --dest, the first entry of $ADBC_DRIVER_PATH, or
# ${XDG_CONFIG_HOME:-~/.config}/adbc/drivers -- all places the ADBC driver
# manager searches. A --dest elsewhere needs ADBC_DRIVER_PATH=DIR at run time.
#
# To bump a wheel driver: change ADBC_VERSION and every hash in wheel_for(),
# taking them from https://pypi.org/pypi/adbc-driver-<name>/<version>/json.
# To bump a registry driver: change its version in registry_driver() and every
# hash in tarball_for(). The registry index
# (https://dbc-cdn.columnar.tech/index.yaml) lists versions but no checksums:
# download each tarball once and record its SHA-256.
set -euo pipefail

# 1.13.0 is the first release whose PostgreSQL driver writes a null element of
# a bound list (array) parameter or ingested list column as NULL; 1.12.0 wrote
# the type's zero (0, "", false), silently.
ADBC_VERSION="1.13.0"

# wheel_for NAME PLATFORM -> "FILENAME SHA256 URL", or nothing if unsupported.
wheel_for() {
    case "$1/$2" in
    sqlite/linux_amd64)
        echo "adbc_driver_sqlite-1.13.0-py3-none-manylinux_2_28_x86_64.whl" \
            "fb51f307cb3c45aa5476c84eae83781079939832f35dd54611dbe6095627ca3d" \
            "https://files.pythonhosted.org/packages/57/57/a4433a1c5e52d52358d390f5c99f5878d3fa1c7a1ff6618a40e13918901f/adbc_driver_sqlite-1.13.0-py3-none-manylinux_2_28_x86_64.whl" ;;
    sqlite/linux_arm64)
        echo "adbc_driver_sqlite-1.13.0-py3-none-manylinux_2_28_aarch64.whl" \
            "9fb6ff7adf05c01a9cd5ef5c62c926f6af6720f774e824829c7f648b801848af" \
            "https://files.pythonhosted.org/packages/8e/eb/974d9af8b401b141f00431bde238a36359d33e706edf8dbcf6b17dbababc/adbc_driver_sqlite-1.13.0-py3-none-manylinux_2_28_aarch64.whl" ;;
    sqlite/macos_arm64)
        echo "adbc_driver_sqlite-1.13.0-py3-none-macosx_11_0_arm64.whl" \
            "e2003654d198b00cf3b9e72f0d7c2414afab2511dd00bbe0ec9a1980bf2ef0eb" \
            "https://files.pythonhosted.org/packages/c9/93/a5ce6d47b993336fde99178f2cb8079e18d0c0edfacf9c68af5c34957643/adbc_driver_sqlite-1.13.0-py3-none-macosx_11_0_arm64.whl" ;;
    sqlite/macos_amd64)
        echo "adbc_driver_sqlite-1.13.0-py3-none-macosx_10_15_x86_64.whl" \
            "7044692c252985411f6ec4bf7947ff4e1b20f77c048f1e15438b2a4455941b79" \
            "https://files.pythonhosted.org/packages/ad/e9/0dcdee1f5438c514cd7846398073e271a008b927f8337e273027482b2225/adbc_driver_sqlite-1.13.0-py3-none-macosx_10_15_x86_64.whl" ;;
    postgresql/linux_amd64)
        echo "adbc_driver_postgresql-1.13.0-py3-none-manylinux_2_26_x86_64.manylinux_2_28_x86_64.whl" \
            "a86819ba7c79b1d067c4a5344358b4d346bab58e888d7879ed2b25d97cc59ba1" \
            "https://files.pythonhosted.org/packages/37/6b/dd22c016305e84b8b9959784e77bbd20c454bd82463dc8de5a839abde206/adbc_driver_postgresql-1.13.0-py3-none-manylinux_2_26_x86_64.manylinux_2_28_x86_64.whl" ;;
    postgresql/linux_arm64)
        echo "adbc_driver_postgresql-1.13.0-py3-none-manylinux_2_26_aarch64.manylinux_2_28_aarch64.whl" \
            "f2f3c51076fc27ba768bad2dc4cc3888655ac719473aa7d933b2813860491014" \
            "https://files.pythonhosted.org/packages/a8/07/3c6c59a60fb423df8e5912f6442c1c2a0a966d5a0b8dc82de0807b8256d2/adbc_driver_postgresql-1.13.0-py3-none-manylinux_2_26_aarch64.manylinux_2_28_aarch64.whl" ;;
    postgresql/macos_arm64)
        echo "adbc_driver_postgresql-1.13.0-py3-none-macosx_11_0_arm64.whl" \
            "7981ae7c5ecd7ba4c649cd00a96e81cf0e39475d3fa472901c5fd19b4e9de4a8" \
            "https://files.pythonhosted.org/packages/04/2f/79e0e9b471293320a79805a6dd77199ceaf8d73789dce35af5959b2db778/adbc_driver_postgresql-1.13.0-py3-none-macosx_11_0_arm64.whl" ;;
    postgresql/macos_amd64)
        echo "adbc_driver_postgresql-1.13.0-py3-none-macosx_10_15_x86_64.whl" \
            "12fd64bf6ec16705d30d26c38ac2cc47fe8c7006ac2902c43234d61cb6ae8a43" \
            "https://files.pythonhosted.org/packages/25/3c/9f62b28e0a61e0af885e5e7271a78fc899dac3e9641c42aab01f7fe716bb/adbc_driver_postgresql-1.13.0-py3-none-macosx_10_15_x86_64.whl" ;;
    esac
}

REGISTRY="https://dbc-cdn.columnar.tech"

# registry_driver NAME -> "VERSION LICENSE ENTRYPOINT PUBLISHER...", or nothing.
# ENTRYPOINT is "-" for the default (AdbcDriverInit).
registry_driver() {
    case "$1" in
    duckdb) echo "v1.5.6 MIT duckdb_adbc_init DuckDB Foundation" ;;
    mysql) echo "v0.6.1 Apache-2.0 - ADBC Driver Foundry" ;;
    esac
}

# tarball_for NAME PLATFORM -> "SHA256 LIBRARY", or nothing if unsupported.
tarball_for() {
    case "$1/$2" in
    duckdb/linux_amd64) echo "bef6e5e5ea2f5a1f0b2a29915a1a614c97d28392590275ed99d67a4bbf4bdd27 libduckdb.so" ;;
    duckdb/linux_arm64) echo "513478625a429b6fabdb4e5d4b807e0b0c5d924360ba49810f02a49bf7bc2e86 libduckdb.so" ;;
    duckdb/macos_amd64) echo "2e7acaf724f1347defbc3ef3cf608ee708e64419a9da01334906fad4c9cb95f8 libduckdb.dylib" ;;
    duckdb/macos_arm64) echo "7544265abbc4615228b83771360c107cdadf12f1d64c0a914f778d2ed66d3c52 libduckdb.dylib" ;;
    mysql/linux_amd64) echo "ae0dbc60fde99528d1823087e7d952177a2841fddc4760634502ad9483895539 libadbc_driver_mysql.so" ;;
    mysql/linux_arm64) echo "bc47b508fbb19df7338624bfca2d1743df01403bf67116bf25f2eba86911456e libadbc_driver_mysql.so" ;;
    mysql/macos_arm64) echo "b9c3b97b7c3274470077666039e15883d9ecaeb4252be00c8e2ddf464df4ae58 libadbc_driver_mysql.dylib" ;;
    esac
}

KNOWN="sqlite, postgresql, duckdb, mysql"

die() { echo "install_adbc_driver: $*" >&2; exit 1; }

usage() {
    sed -n '5,/^set -euo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

platform() {
    local os arch
    case "$(uname -s)" in
    Linux) os=linux ;;
    Darwin) os=macos ;;
    *) die "unsupported OS $(uname -s); install a driver by hand and pass its path" ;;
    esac
    case "$(uname -m)" in
    x86_64 | amd64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) die "unsupported CPU $(uname -m)" ;;
    esac
    echo "${os}_${arch}"
}

fetch() {  # URL OUT
    if command -v curl >/dev/null; then
        curl -fsSL --retry 3 -o "$2" "$1"
    elif command -v wget >/dev/null; then
        wget -q -O "$2" "$1"
    else
        die "need curl or wget"
    fi
}

sha256_of() {
    if command -v sha256sum >/dev/null; then
        sha256sum "$1" | cut -d' ' -f1
    elif command -v shasum >/dev/null; then
        shasum -a 256 "$1" | cut -d' ' -f1
    else
        die "need sha256sum or shasum"
    fi
}

dest=""
drivers=()
while [[ $# -gt 0 ]]; do
    case "$1" in
    --dest) [[ $# -ge 2 ]] || usage 2; dest="$2"; shift 2 ;;
    --dest=*) dest="${1#--dest=}"; shift ;;
    -h | --help) usage 0 ;;
    -*) usage 2 ;;
    *) drivers+=("$1"); shift ;;
    esac
done
[[ ${#drivers[@]} -gt 0 ]] || usage 2

if [[ -z "$dest" ]]; then
    if [[ -n "${ADBC_DRIVER_PATH:-}" ]]; then
        dest="${ADBC_DRIVER_PATH%%:*}"
    else
        dest="${XDG_CONFIG_HOME:-$HOME/.config}/adbc/drivers"
    fi
fi
mkdir -p "$dest"
dest="$(cd "$dest" && pwd)"

plat="$(platform)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# write_manifest NAME VERSION PUBLISHER LICENSE URL LIBRARY ENTRYPOINT
write_manifest() {
    {
        echo "manifest_version = 1"
        echo
        echo "name = 'ADBC $1 driver'"
        echo "version = '$2'"
        echo "publisher = '$3'"
        echo "license = '$4'"
        echo "url = '$5'"
        if [[ "$7" != "-" ]]; then
            echo
            echo "[Driver]"
            echo "entrypoint = '$7'"
        fi
        echo
        echo "[Driver.shared]"
        echo "${plat} = '${dest}/$1/$6'"
    } >"$dest/$1.toml"
    echo "Installed $dest/$1/$6"
    echo "  manifest $dest/$1.toml -> adbc::connect(\"$1\", ...)"
}

for name in "${drivers[@]}"; do
    if spec="$(wheel_for "$name" "$plat")" && [[ -n "$spec" ]]; then
        command -v unzip >/dev/null || die "need unzip"
        read -r file sha url <<<"$spec"
        echo "Downloading $file"
        fetch "$url" "$work/$file"
        actual="$(sha256_of "$work/$file")"
        [[ "$actual" == "$sha" ]] || die "$file: SHA-256 mismatch (expected $sha, got $actual)"

        lib="libadbc_driver_${name}.so"
        unzip -q -o -j "$work/$file" "adbc_driver_${name}/$lib" -d "$work/$name"
        mkdir -p "$dest/$name"
        install -m 0755 "$work/$name/$lib" "$dest/$name/$lib"
        write_manifest "$name" "$ADBC_VERSION" \
            "Apache Arrow ADBC (PyPI wheel ${file}, sha256 ${sha})" \
            Apache-2.0 https://arrow.apache.org/adbc/ "$lib" -
        continue
    fi

    meta="$(registry_driver "$name")"
    [[ -n "$meta" ]] || die "unknown driver '$name' (known: $KNOWN)"
    spec="$(tarball_for "$name" "$plat")"
    [[ -n "$spec" ]] || die "no pinned '$name' driver for $plat"
    command -v tar >/dev/null || die "need tar"
    read -r version license entrypoint publisher <<<"$meta"
    read -r sha lib <<<"$spec"
    file="${name}_${plat}_${version}.tar.gz"
    echo "Downloading $file"
    fetch "$REGISTRY/$name/$version/$file" "$work/$file"
    actual="$(sha256_of "$work/$file")"
    [[ "$actual" == "$sha" ]] || die "$file: SHA-256 mismatch (expected $sha, got $actual)"

    mkdir -p "$work/$name"
    tar -xzf "$work/$file" -C "$work/$name" "$lib"
    mkdir -p "$dest/$name"
    install -m 0755 "$work/$name/$lib" "$dest/$name/$lib"
    write_manifest "$name" "$version" \
        "$publisher (driver registry ${file}, sha256 ${sha})" \
        "$license" "$REGISTRY/$name/$version/$file" "$lib" "$entrypoint"
done

default_dir="${XDG_CONFIG_HOME:-$HOME/.config}/adbc/drivers"
if [[ "$dest" != "$default_dir" && ":${ADBC_DRIVER_PATH:-}:" != *":$dest:"* ]]; then
    echo "Note: $dest is not searched by default; set ADBC_DRIVER_PATH=$dest"
fi
