# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
#
# Install an ADBC driver on Windows so `adbc::connect("<name>", ...)` finds it
# by name. The Windows counterpart of scripts/install_adbc_driver.sh.
#
#   powershell -ExecutionPolicy Bypass -File scripts\install_adbc_driver.ps1 sqlite postgresql duckdb mysql
#   ... [-Dest DIR] [-NoRegistry] [-Arch amd64|arm64] sqlite
#
# sqlite and postgresql are Apache Arrow ADBC's own builds, taken from their
# PyPI wheels (a wheel is a zip; Python is not involved). duckdb (DuckDB
# Foundation, MIT) and mysql (ADBC Driver Foundry, Apache-2.0) are the tarballs
# of Columnar's public driver registry, the ones `dbc install` fetches; dbc is
# not needed. Every download is pinned by version and SHA-256 below and
# verified before anything is unpacked. Uses only what ships with Windows 10
# and later: PowerShell 5.1 and tar.exe.
#
# Each driver goes to DIR\<name>\ (DIR defaults to
# %LOCALAPPDATA%\ADBC\Drivers) and is registered under
# HKCU\SOFTWARE\ADBC\Drivers\<name>, where the ADBC driver manager looks up a
# bare driver name on Windows. With -NoRegistry a manifest DIR\<name>.toml is
# written instead; then set ADBC_DRIVER_PATH=DIR at run time.
#
# -Arch is the CPU of the Ibex build that will load the drivers, which need
# not be the machine's: an x64 Ibex running under emulation on Windows on Arm
# needs amd64 drivers. It defaults to the CPU this PowerShell runs as. sqlite
# and postgresql have arm64 builds; duckdb and mysql are pinned for amd64 only.
#
# To bump a wheel driver: change $AdbcVersion and every File, Sha256 and Url in
# $Wheels, taking them from https://pypi.org/pypi/adbc-driver-<name>/<version>/json.
# To bump a registry driver: change its entry in $RegistryDrivers; the registry
# index (https://dbc-cdn.columnar.tech/index.yaml) has no checksums, so
# download the tarball once and record its SHA-256.

# PositionalBinding off: otherwise a bare driver name binds to -Dest, the first
# declared parameter, and -Drivers is reported missing.
[CmdletBinding(PositionalBinding = $false)]
param(
    [string]$Dest = (Join-Path $env:LOCALAPPDATA 'ADBC\Drivers'),
    [switch]$NoRegistry,
    [ValidateSet('amd64', 'arm64')]
    [string]$Arch,
    [Parameter(Mandatory = $true, Position = 0, ValueFromRemainingArguments = $true)]
    [string[]]$Drivers
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'  # Invoke-WebRequest is very slow with it

# 1.13.0 is the first release with Windows arm64 wheels, and the first whose
# PostgreSQL driver writes a null element of a bound list (array) parameter or
# ingested list column as NULL (1.12.0 wrote the type's zero, silently).
$AdbcVersion = '1.13.0'

# Per driver, one wheel per CPU.
$Wheels = @{
    'sqlite' = @{
        'amd64' = @{
            File   = 'adbc_driver_sqlite-1.13.0-py3-none-win_amd64.whl'
            Sha256 = '87396ae95c1d0a10d95ea644afb6ae9843a64148a09c3e56fa7870ee03944a22'
            Url    = 'https://files.pythonhosted.org/packages/1f/07/4e5551f023ad741cd6ba959bbd51d50dc224936cc1f20ca82560820643ec/adbc_driver_sqlite-1.13.0-py3-none-win_amd64.whl'
        }
        'arm64' = @{
            File   = 'adbc_driver_sqlite-1.13.0-py3-none-win_arm64.whl'
            Sha256 = '94e0348eca2813a866bf553e2fd6121c179145f15817c8d18bff2752307378be'
            Url    = 'https://files.pythonhosted.org/packages/03/ef/cabba36d8cb660689fd1d043258fc8ef9d0e2d73721ebfddbb50b56b9847/adbc_driver_sqlite-1.13.0-py3-none-win_arm64.whl'
        }
    }
    'postgresql' = @{
        'amd64' = @{
            File   = 'adbc_driver_postgresql-1.13.0-py3-none-win_amd64.whl'
            Sha256 = 'c97a0b71e7205b7aac7f8bcd85a41280ef56e2d788110d2572c52ac3d447e25d'
            Url    = 'https://files.pythonhosted.org/packages/82/8f/519def2e78e435139de9de645933cfcfe38ca997193d5d23365406d228b8/adbc_driver_postgresql-1.13.0-py3-none-win_amd64.whl'
        }
        'arm64' = @{
            File   = 'adbc_driver_postgresql-1.13.0-py3-none-win_arm64.whl'
            Sha256 = 'ed770fddf8b5fedf98e36b728224f1a5df3c0e1daaea1abc6feb41a765c7aa79'
            Url    = 'https://files.pythonhosted.org/packages/21/d6/7e0176a984252e22f1428b8e9d5cce9b201ad521f424be40f2ac048fb37c/adbc_driver_postgresql-1.13.0-py3-none-win_arm64.whl'
        }
    }
}

$Registry = 'https://dbc-cdn.columnar.tech'

# Sha256 per CPU: only amd64 tarballs are pinned so far. Entrypoint $null
# means the default (AdbcDriverInit).
$RegistryDrivers = @{
    'duckdb' = @{
        Version    = 'v1.5.6'
        Sha256     = @{ 'amd64' = '58e7cd73ef89b02b609849fc589b6896aa8fd007e5e474944ecd02b3ce809c06' }
        Library    = 'duckdb.dll'
        Entrypoint = 'duckdb_adbc_init'
        License    = 'MIT'
        Publisher  = 'DuckDB Foundation'
    }
    'mysql' = @{
        Version    = 'v0.6.1'
        Sha256     = @{ 'amd64' = '7e6787e048720a5f03c07b47e516e5773fa0e0316b2775f933c51f00148d5087' }
        Library    = 'libadbc_driver_mysql.dll'
        Entrypoint = $null
        License    = 'Apache-2.0'
        Publisher  = 'ADBC Driver Foundry'
    }
}

if (-not $Arch) {
    $Arch = switch ($env:PROCESSOR_ARCHITECTURE) {
        'AMD64' { 'amd64' }
        'ARM64' { 'arm64' }
        default {
            throw "install_adbc_driver: unsupported CPU '$env:PROCESSOR_ARCHITECTURE' (amd64 and arm64 are)"
        }
    }
}
# The platform key the ADBC driver manager compiled into Ibex looks up.
$Platform = "windows_$Arch"

Add-Type -AssemblyName System.IO.Compression.FileSystem

New-Item -ItemType Directory -Force -Path $Dest | Out-Null
$Dest = (Resolve-Path $Dest).Path
$work = Join-Path ([System.IO.Path]::GetTempPath()) ("ibex-adbc-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $work | Out-Null

# Download $Url to $Out and check it against $Sha256.
function Get-PinnedFile([string]$Url, [string]$Out, [string]$Sha256) {
    Write-Host "Downloading $(Split-Path -Leaf $Out)"
    Invoke-WebRequest -UseBasicParsing -Uri $Url -OutFile $Out
    $actual = (Get-FileHash -Algorithm SHA256 -Path $Out).Hash.ToLowerInvariant()
    if ($actual -ne $Sha256) {
        throw "install_adbc_driver: $(Split-Path -Leaf $Out): SHA-256 mismatch (expected $Sha256, got $actual)"
    }
}

# Make driver $name at $Target findable by name: a registry key, or with
# -NoRegistry a manifest DIR\<name>.toml.
function Register-Driver([string]$name, [string]$Target, [string]$Version, [string]$Source,
                         [string]$License, $Entrypoint) {
    if ($NoRegistry) {
        $manifest = Join-Path $Dest "$name.toml"
        $lines = @(
            'manifest_version = 1',
            '',
            "name = 'ADBC $name driver'",
            "version = '$Version'",
            "publisher = '$Source'",
            "license = '$License'",
            ''
        )
        if ($Entrypoint) {
            $lines += @('[Driver]', "entrypoint = '$Entrypoint'", '')
        }
        $lines += @('[Driver.shared]', "$Platform = '$Target'")
        # TOML: no byte-order mark (Windows PowerShell's UTF8 encoding adds one).
        [System.IO.File]::WriteAllLines($manifest, $lines, (New-Object System.Text.UTF8Encoding $false))
        Write-Host "  manifest $manifest -> set ADBC_DRIVER_PATH=$Dest, then adbc::connect(`"$name`", ...)"
    } else {
        $key = "HKCU:\SOFTWARE\ADBC\Drivers\$name"
        New-Item -Path $key -Force | Out-Null
        New-ItemProperty -Path $key -Name 'driver' -Value $Target -PropertyType String -Force | Out-Null
        New-ItemProperty -Path $key -Name 'name' -Value "ADBC $name driver" -PropertyType String -Force | Out-Null
        New-ItemProperty -Path $key -Name 'version' -Value $Version -PropertyType String -Force | Out-Null
        New-ItemProperty -Path $key -Name 'source' -Value $Source -PropertyType String -Force | Out-Null
        New-ItemProperty -Path $key -Name 'manifest_version' -Value 1 -PropertyType DWord -Force | Out-Null
        if ($Entrypoint) {
            New-ItemProperty -Path $key -Name 'entrypoint' -Value $Entrypoint -PropertyType String -Force | Out-Null
        } else {
            Remove-ItemProperty -Path $key -Name 'entrypoint' -ErrorAction SilentlyContinue
        }
        Write-Host "  registered $key -> adbc::connect(`"$name`", ...)"
    }
}

try {
    foreach ($name in $Drivers) {
        $targetDir = Join-Path $Dest $name
        New-Item -ItemType Directory -Force -Path $targetDir | Out-Null

        if ($Wheels.ContainsKey($name)) {
            $wheel = $Wheels[$name][$Arch]
            $download = Join-Path $work $wheel.File
            Get-PinnedFile $wheel.Url $download $wheel.Sha256

            # The wheel names the Windows DLL libadbc_driver_<name>.so; give it a .dll name.
            $entryName = "adbc_driver_$name/libadbc_driver_$name.so"
            $target = Join-Path $targetDir "adbc_driver_$name.dll"
            $zip = [System.IO.Compression.ZipFile]::OpenRead($download)
            try {
                $entry = $zip.GetEntry($entryName)
                if ($null -eq $entry) {
                    throw "install_adbc_driver: $($wheel.File) has no $entryName"
                }
                [System.IO.Compression.ZipFileExtensions]::ExtractToFile($entry, $target, $true)
            } finally {
                $zip.Dispose()
            }
            Write-Host "Installed $target"
            Register-Driver $name $target $AdbcVersion `
                "Apache Arrow ADBC (PyPI wheel $($wheel.File), sha256 $($wheel.Sha256))" `
                'Apache-2.0' $null
        } elseif ($RegistryDrivers.ContainsKey($name)) {
            $d = $RegistryDrivers[$name]
            $sha = $d.Sha256[$Arch]
            if (-not $sha) {
                throw "install_adbc_driver: no pinned $Platform build of '$name' (pinned: $(($d.Sha256.Keys | ForEach-Object { "windows_$_" }) -join ', ')); install it by hand and pass its path to adbc::connect"
            }
            $file = "${name}_${Platform}_$($d.Version).tar.gz"
            $download = Join-Path $work $file
            Get-PinnedFile "$Registry/$name/$($d.Version)/$file" $download $sha

            # tar.exe (bsdtar) ships with Windows 10 1803 and later.
            & tar.exe -xzf $download -C $targetDir $d.Library
            if ($LASTEXITCODE -ne 0) {
                throw "install_adbc_driver: could not unpack $($d.Library) from $file"
            }
            $target = Join-Path $targetDir $d.Library
            Write-Host "Installed $target"
            Register-Driver $name $target $d.Version `
                "$($d.Publisher) (driver registry $file, sha256 $sha)" `
                $d.License $d.Entrypoint
        } else {
            $known = @($Wheels.Keys) + @($RegistryDrivers.Keys)
            throw "install_adbc_driver: no pinned '$name' driver (known: $($known -join ', '))"
        }
    }
} finally {
    Remove-Item -Recurse -Force $work -ErrorAction SilentlyContinue
}
