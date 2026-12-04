# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen

cmake_minimum_required(VERSION 3.26)

if(POLICY CMP0177)
    cmake_policy(SET CMP0177 NEW)
endif()

set(CMAKE_POSITION_INDEPENDENT_CODE ON)

set(IBEX_PARQUET_STANDALONE OFF)
if(CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
    set(IBEX_PARQUET_STANDALONE ON)
    project(ibex_parquet_plugin LANGUAGES CXX)
    set(CMAKE_CXX_STANDARD 23)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)

    if(NOT CMAKE_BUILD_TYPE)
        set(CMAKE_BUILD_TYPE Debug CACHE STRING "" FORCE)
    endif()

    if(NOT CMAKE_INSTALL_PREFIX)
        set(CMAKE_INSTALL_PREFIX "${CMAKE_BINARY_DIR}/_install" CACHE PATH "" FORCE)
    endif()
endif()

include(FetchContent)
include("${CMAKE_CURRENT_LIST_DIR}/../../cmake/QuietThirdParty.cmake")

# Embedders can omit remote transports entirely. The R package uses this mode:
# it needs fast, reliable local-file Parquet support and should not build the
# AWS SDK or depend on a platform-specific libcurl import library.
option(IBEX_PARQUET_LOCAL_ONLY "Build Parquet with local files only" OFF)
if(NOT IBEX_PARQUET_LOCAL_ONLY)
    find_package(CURL REQUIRED)
endif()

if(IBEX_PARQUET_STANDALONE)
    if(NOT DEFINED IBEX_ROOT)
        set(IBEX_ROOT "" CACHE PATH "Ibex repository root")
    endif()
    if(NOT DEFINED IBEX_BUILD_DIR)
        set(IBEX_BUILD_DIR "" CACHE PATH "Ibex build directory (for static libs)")
    endif()

    if(IBEX_ROOT STREQUAL "" AND DEFINED ENV{IBEX_ROOT})
        set(IBEX_ROOT "$ENV{IBEX_ROOT}" CACHE PATH "" FORCE)
    endif()
    if(IBEX_BUILD_DIR STREQUAL "" AND DEFINED ENV{IBEX_BUILD_DIR})
        set(IBEX_BUILD_DIR "$ENV{IBEX_BUILD_DIR}" CACHE PATH "" FORCE)
    endif()

    if(IBEX_ROOT STREQUAL "")
        message(FATAL_ERROR "IBEX_ROOT is required")
    endif()
    if(IBEX_BUILD_DIR STREQUAL "")
        message(FATAL_ERROR "IBEX_BUILD_DIR is required")
    endif()

    set(_ibex_parquet_output_dir "${IBEX_ROOT}/libraries")
else()
    set(IBEX_ROOT "${PROJECT_SOURCE_DIR}")
    set(IBEX_BUILD_DIR "${PROJECT_BINARY_DIR}")
    set(_ibex_parquet_output_dir "${IBEX_PLUGIN_OUTPUT_DIR}")
endif()

set(_ibex_need_matching_clang_c OFF)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|AppleClang")
    if(NOT DEFINED CMAKE_C_COMPILER OR CMAKE_C_COMPILER STREQUAL "")
        set(_ibex_need_matching_clang_c ON)
    elseif(NOT CMAKE_C_COMPILER_ID MATCHES "Clang|AppleClang")
        set(_ibex_need_matching_clang_c ON)
    endif()
endif()

if(_ibex_need_matching_clang_c)
    get_filename_component(_ibex_cxx_compiler_dir "${CMAKE_CXX_COMPILER}" DIRECTORY)
    find_program(_ibex_matching_clang_c
        NAMES clang
        PATHS "${_ibex_cxx_compiler_dir}"
    )
    if(_ibex_matching_clang_c)
        set(CMAKE_C_COMPILER "${_ibex_matching_clang_c}" CACHE FILEPATH
            "C compiler used for parquet dependency builds" FORCE)
    endif()
endif()

FetchContent_Declare(
    arrow
    GIT_REPOSITORY https://github.com/apache/arrow.git
    GIT_TAG        apache-arrow-22.0.0
    GIT_SHALLOW    TRUE
    SOURCE_SUBDIR  cpp
    # With ARROW_S3_MODULE, keep S3 (and the AWS SDK) out of libarrow; upstream
    # builds the module in addition to linking S3 into libarrow.
    PATCH_COMMAND  ${CMAKE_COMMAND}
                   -DPATCH_FILE=${CMAKE_CURRENT_LIST_DIR}/patches/arrow-s3-module-only.patch
                   -P ${CMAKE_CURRENT_LIST_DIR}/../../cmake/ApplyPatchOnce.cmake
)
# Static Arrow is for the macOS Python extension, which shares its process with
# pyarrow's Arrow. Dyld merges exported weak symbols across all loaded images,
# so two shared Arrows end up sharing state (the filesystem registry first:
# "scheme 'file' is already registered"). Linked in statically behind the
# extension's export list (python/ibex_pyarrow.exports), ours stays private.
set(_ibex_arrow_static_default OFF)
if(APPLE AND DEFINED SKBUILD AND IBEX_PARQUET_LOCAL_ONLY)
    set(_ibex_arrow_static_default ON)
endif()
option(IBEX_ARROW_STATIC "Link Arrow and Parquet statically" ${_ibex_arrow_static_default})
if(IBEX_ARROW_STATIC)
    set(ARROW_BUILD_SHARED OFF CACHE BOOL "" FORCE)
    set(ARROW_BUILD_STATIC ON CACHE BOOL "" FORCE)
else()
    set(ARROW_BUILD_SHARED ON CACHE BOOL "" FORCE)
    set(ARROW_BUILD_STATIC OFF CACHE BOOL "" FORCE)
endif()
# Shared libraries require PIC; set it ourselves so Arrow's own CMakeLists
# doesn't have to warn and flip it on for us.
set(ARROW_POSITION_INDEPENDENT_CODE ON CACHE BOOL "" FORCE)
set(ARROW_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(ARROW_BUILD_UTILITIES OFF CACHE BOOL "" FORCE)
set(ARROW_FILESYSTEM ON CACHE BOOL "" FORCE)
set(ARROW_PARQUET ON CACHE BOOL "" FORCE)
set(ARROW_IPC ON CACHE BOOL "" FORCE)
# The plugin uses Arrow's core arrays, file systems, IPC, and Parquet reader /
# writer only.  Pin the unrelated Arrow subsystems off rather than relying on
# their upstream defaults: a parent project or a reused CMake cache must not
# turn a small Parquet install into a Compute/Dataset/Flight build.
set(ARROW_COMPUTE OFF CACHE BOOL "" FORCE)
set(ARROW_ACERO OFF CACHE BOOL "" FORCE)
set(ARROW_DATASET OFF CACHE BOOL "" FORCE)
set(ARROW_CSV OFF CACHE BOOL "" FORCE)
set(ARROW_JSON OFF CACHE BOOL "" FORCE)
set(ARROW_FLIGHT OFF CACHE BOOL "" FORCE)
set(ARROW_FLIGHT_SQL OFF CACHE BOOL "" FORCE)
set(ARROW_FLIGHT_SQL_ODBC OFF CACHE BOOL "" FORCE)
set(ARROW_HDFS OFF CACHE BOOL "" FORCE)
set(ARROW_ORC OFF CACHE BOOL "" FORCE)
set(ARROW_GANDIVA OFF CACHE BOOL "" FORCE)
set(ARROW_SUBSTRAIT OFF CACHE BOOL "" FORCE)
# Installed Arrow libraries find each other relative to themselves: RUNPATH
# $ORIGIN (Linux) / @loader_path (macOS), and on macOS an @rpath install name.
# Without the latter the dylibs were named /usr/local/lib/libarrow.*.dylib and a
# release `ibex` failed to start anywhere they were not installed there.
set(ARROW_RPATH_ORIGIN ON CACHE BOOL "" FORCE)
set(ARROW_INSTALL_NAME_RPATH ON CACHE BOOL "" FORCE)
# S3 filesystem support drags in the entire bundled AWS SDK (aws-lc, aws-c-*).
# The normal plugin keeps it configurable; local-only embedding hosts exclude
# it unconditionally.
option(IBEX_PARQUET_S3 "Build the Parquet/Arrow stack with S3 filesystem support" ON)
if(IBEX_PARQUET_LOCAL_ONLY)
    set(ARROW_S3 OFF CACHE BOOL "" FORCE)
else()
    set(ARROW_S3 ${IBEX_PARQUET_S3} CACHE BOOL "" FORCE)
endif()
# Arrow's S3 filesystem goes in its loadable module (arrow_s3fs) whenever
# libcurl is loaded lazily (cmake/LazyCurl.cmake): built into libarrow, the
# bundled AWS SDK links libcurl, and its dependency chain would load at every
# process start anyway. ensure_s3_filesystem_registered() loads the module on
# the first s3:// open.
include("${CMAKE_CURRENT_LIST_DIR}/../../cmake/LazyCurl.cmake")
if(IBEX_LAZY_CURL AND ARROW_S3)
    set(ARROW_S3_MODULE ON CACHE BOOL "" FORCE)
else()
    set(ARROW_S3_MODULE OFF CACHE BOOL "" FORCE)
endif()
# Arrow's SIMD kernels, selected by runtime CPU detection.
#
# ARROW_SIMD_LEVEL is the *compile-time baseline*, and DEFAULT resolves per
# architecture (SSE4.2 on x86-64, NEON on ARM) — so it stays portable, unlike
# pinning it to AVX2, which would compile those objects -march=haswell and give
# the binary a hardware floor. ARROW_RUNTIME_SIMD_LEVEL=MAX then compiles the
# AVX2/AVX-512 kernels as runtime-dispatched alternatives, picked only on CPUs
# that actually have them.
#
# These were "NONE" from the plugin's first commit, with no recorded reason —
# almost certainly just to sidestep the xsimd dependency below, which Arrow
# needs as soon as SIMD is on and which nothing else fetches. Turning them back
# on is worth ~5-11% end-to-end on PDS-H, since Parquet decode is what dominates
# the scan-bound queries.
set(xsimd_SOURCE "BUNDLED" CACHE STRING "" FORCE)
set(ARROW_SIMD_LEVEL "DEFAULT" CACHE STRING "" FORCE)
set(ARROW_RUNTIME_SIMD_LEVEL "MAX" CACHE STRING "" FORCE)
set(BUILD_WARNING_LEVEL "PRODUCTION" CACHE STRING "" FORCE)
set(BUILD_WARNING_FLAGS "-w" CACHE STRING "" FORCE)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|AppleClang")
    set(ARROW_CXXFLAGS "-Wno-deprecated-literal-operator -Wno-error=deprecated-literal-operator -Wno-documentation -Wno-error=documentation -Wno-deprecated-declarations -Wno-error=deprecated-declarations" CACHE STRING "" FORCE)
else()
    set(ARROW_CXXFLAGS "" CACHE STRING "" FORCE)
endif()
ibex_begin_third_party()
set(ARROW_WITH_THRIFT ON CACHE BOOL "" FORCE)
set(Thrift_SOURCE "BUNDLED" CACHE STRING "" FORCE)
# Arrow uses Thrift only to (de)serialize Parquet metadata in memory; Thrift's
# SSL transport (TSSLSocket) is never linked in. Thrift builds it whenever it
# finds any OpenSSL, and its 0.2x sources use APIs OpenSSL 4 removed
# (TLSv1_method, ASN1_STRING_data, non-const X509 getters) — which breaks the
# macOS build as soon as Homebrew's openssl@4 is on the runner.
set(WITH_OPENSSL OFF CACHE BOOL "" FORCE)
set(ARROW_WITH_ZLIB ON CACHE BOOL "" FORCE)
set(ZLIB_SOURCE "SYSTEM" CACHE STRING "" FORCE)
# See cmake/ThriftZlibFix.cmake: on Windows, under the vcpkg toolchain,
# ZLIB_LIBRARY ends up cached in multi-config list form ("optimized;<path>;
# debug;<path>") by the time bundled Thrift's DefineOptions.cmake reads it,
# which crashes its `file(TO_CMAKE_PATH ...)` call. The hook normalizes that
# value to a single path right as Thrift's own project() call runs, so it's
# immune to exactly when/what populated the cache.
if(WIN32)
    set(CMAKE_PROJECT_thrift_INCLUDE_BEFORE "${IBEX_ROOT}/cmake/ThriftZlibFix.cmake")
endif()
set(ARROW_WITH_ZSTD ON CACHE BOOL "" FORCE)
# Zstandard decompression is most of a Parquet scan's CPU (PDS-H q07: two
# thirds), and GCC compiles zstd's sequence decoder ~16% faster than Clang
# does: 1.5.7 measured 1300 vs 1120 MB/s on one core, -O2 and -O3 alike for
# either compiler (a PDS-H lineitem scan at 8 cores went 315 -> 291 ms). So
# where GCC exists, build the same pinned release Arrow would bundle -- same
# options, static and PIC -- with GCC, once, at configure time, and hand it to
# Arrow as a "system" zstd. Anything else keeps Arrow's own bundled build.
option(IBEX_ZSTD_WITH_GCC "Build Parquet's Zstandard with GCC (faster decompression)" ON)
set(_ibex_zstd_from_gcc FALSE)
if(IBEX_ZSTD_WITH_GCC AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    find_program(IBEX_ZSTD_C_COMPILER NAMES gcc)
    set(_ibex_zstd_is_gcc FALSE)
    if(IBEX_ZSTD_C_COMPILER)
        execute_process(COMMAND "${IBEX_ZSTD_C_COMPILER}" --version
                        OUTPUT_VARIABLE _ibex_zstd_cc_version ERROR_QUIET)
        # A `gcc` that is Clang underneath (as on macOS) has nothing to offer.
        if(_ibex_zstd_cc_version MATCHES "Free Software Foundation")
            set(_ibex_zstd_is_gcc TRUE)
        endif()
    endif()
    if(_ibex_zstd_is_gcc)
        # The release and checksum Arrow 22 pins (cpp/thirdparty/versions.txt).
        FetchContent_Declare(
            ibex_zstd
            URL https://github.com/facebook/zstd/releases/download/v1.5.7/zstd-1.5.7.tar.gz
            URL_HASH SHA256=eb33e51f49a15e023950cd7825ca74a4a2b43db8354825ac24fc1b7ee09e6fa3
            SOURCE_SUBDIR _not_a_subproject)
        FetchContent_MakeAvailable(ibex_zstd)
        set(_ibex_zstd_prefix "${CMAKE_BINARY_DIR}/_deps/ibex_zstd-install")
        set(_ibex_zstd_build "${CMAKE_BINARY_DIR}/_deps/ibex_zstd-gcc-build")
        set(_ibex_zstd_args
            -DCMAKE_C_COMPILER=${IBEX_ZSTD_C_COMPILER}
            -DCMAKE_BUILD_TYPE=Release
            "-DCMAKE_C_FLAGS_RELEASE=-O3 -DNDEBUG"
            -DCMAKE_POSITION_INDEPENDENT_CODE=ON
            -DZSTD_BUILD_PROGRAMS=OFF
            -DZSTD_BUILD_SHARED=OFF
            -DZSTD_BUILD_STATIC=ON
            -DZSTD_MULTITHREAD_SUPPORT=OFF
            -DCMAKE_INSTALL_PREFIX=${_ibex_zstd_prefix}
            -DCMAKE_INSTALL_LIBDIR=lib)
        string(SHA256 _ibex_zstd_key "${ibex_zstd_SOURCE_DIR};${_ibex_zstd_args};${_ibex_zstd_cc_version}")
        set(_ibex_zstd_stamp "${_ibex_zstd_prefix}/ibex-zstd.stamp")
        set(_ibex_zstd_have "")
        if(EXISTS "${_ibex_zstd_stamp}")
            file(READ "${_ibex_zstd_stamp}" _ibex_zstd_have)
        endif()
        if(NOT _ibex_zstd_have STREQUAL _ibex_zstd_key
           OR NOT EXISTS "${_ibex_zstd_prefix}/lib/libzstd.a")
            message(STATUS "Building Zstandard 1.5.7 with ${IBEX_ZSTD_C_COMPILER}")
            execute_process(
                COMMAND "${CMAKE_COMMAND}" -S "${ibex_zstd_SOURCE_DIR}/build/cmake"
                        -B "${_ibex_zstd_build}" -G "${CMAKE_GENERATOR}" ${_ibex_zstd_args}
                RESULT_VARIABLE _ibex_zstd_rc OUTPUT_QUIET)
            if(_ibex_zstd_rc EQUAL 0)
                execute_process(COMMAND "${CMAKE_COMMAND}" --build "${_ibex_zstd_build}"
                                RESULT_VARIABLE _ibex_zstd_rc OUTPUT_QUIET)
            endif()
            if(_ibex_zstd_rc EQUAL 0)
                execute_process(COMMAND "${CMAKE_COMMAND}" --install "${_ibex_zstd_build}"
                                RESULT_VARIABLE _ibex_zstd_rc OUTPUT_QUIET)
            endif()
            if(_ibex_zstd_rc EQUAL 0)
                file(WRITE "${_ibex_zstd_stamp}" "${_ibex_zstd_key}")
            else()
                message(WARNING "Building Zstandard with GCC failed; using Arrow's bundled build")
            endif()
        endif()
        if(EXISTS "${_ibex_zstd_stamp}" AND EXISTS "${_ibex_zstd_prefix}/lib/libzstd.a")
            set(_ibex_zstd_from_gcc TRUE)
        endif()
    endif()
endif()
if(_ibex_zstd_from_gcc)
    # Arrow's FindzstdAlt tries find_package(zstd) first, which honours
    # zstd_ROOT and finds the static target zstd's own install exports.
    set(zstd_SOURCE "SYSTEM" CACHE STRING "" FORCE)
    set(ZSTD_SOURCE "SYSTEM" CACHE STRING "" FORCE)
    set(zstd_ROOT "${_ibex_zstd_prefix}" CACHE PATH "" FORCE)
    set(ZSTD_ROOT "${_ibex_zstd_prefix}" CACHE PATH "" FORCE)
    set(ARROW_ZSTD_USE_SHARED OFF CACHE BOOL "" FORCE)
else()
    set(zstd_SOURCE "BUNDLED" CACHE STRING "" FORCE)
    set(ZSTD_SOURCE "BUNDLED" CACHE STRING "" FORCE)
endif()
set(ARROW_WITH_BROTLI OFF CACHE BOOL "" FORCE)
set(ARROW_WITH_LZ4 OFF CACHE BOOL "" FORCE)
set(ARROW_WITH_SNAPPY ON CACHE BOOL "" FORCE)
set(Snappy_SOURCE "BUNDLED" CACHE STRING "" FORCE)
set(ARROW_WITH_RAPIDJSON ON CACHE BOOL "" FORCE)
set(RapidJSON_SOURCE "BUNDLED" CACHE STRING "" FORCE)
set(Boost_SOURCE "BUNDLED" CACHE STRING "" FORCE)
set(BOOST_SOURCE "BUNDLED" CACHE STRING "" FORCE)
set(AWSSDK_SOURCE "BUNDLED" CACHE STRING "" FORCE)
# Arrow 22 bundles aws-lc v1.52.1, whose OPENSSL_memchr returns memchr()'s
# result as void *. glibc 2.43 makes memchr const-preserving even in C11 mode,
# so that fails under aws-lc's -Werror. v1.68.0 added the cast; FetchContent
# keeps the first declaration, so this one overrides Arrow's.
if(ARROW_S3)
    # As a subproject Arrow skips its own option definitions, so this is unset
    # and FindOpenSSLAlt falls back to static libcrypto.a — whose pkg-config
    # needs libjitterentropy.a on newer distros.
    set(ARROW_OPENSSL_USE_SHARED ON CACHE BOOL "" FORCE)
    FetchContent_Declare(
        aws-lc
        SYSTEM OVERRIDE_FIND_PACKAGE EXCLUDE_FROM_ALL TRUE
        URL      https://github.com/aws/aws-lc/archive/v1.73.0.tar.gz
        URL_HASH SHA256=e33ae89e7d09d7b23a900f68b62088d8813c260ac564b016e543ee3540ebcce3
    )
    # aws-lc warns that ENABLE_PRE_SONAME_BUILD is deprecated whenever it is
    # merely *defined* — and its own option() caches it on the first
    # configure, so every reconfigure warns about a value nobody set. Drop the
    # cache entry while it still holds aws-lc's default (ON) so option()
    # recreates the same value silently; a deliberate OFF is kept.
    if(DEFINED CACHE{ENABLE_PRE_SONAME_BUILD} AND "$CACHE{ENABLE_PRE_SONAME_BUILD}")
        unset(ENABLE_PRE_SONAME_BUILD CACHE)
    endif()
    # Same URL and hash as Arrow 22's bundled aws-sdk-cpp (ARROW_AWSSDK_BUILD_*
    # in arrow's cpp/thirdparty/versions.txt), declared first so this one wins.
    # The patch only deletes the unconditional LEGACY_BUILD=ON warning; bump
    # both together with Arrow.
    FetchContent_Declare(
        aws-sdk-cpp
        SYSTEM OVERRIDE_FIND_PACKAGE EXCLUDE_FROM_ALL TRUE
        URL      https://github.com/aws/aws-sdk-cpp/archive/1.11.587.tar.gz
        URL_HASH SHA256=b9944ba9905a68d6e53abb4f36ab2b3bd18ac88d8571647bb9f2b8026b76f8cd
        PATCH_COMMAND ${CMAKE_COMMAND}
                      -DPATCH_FILE=${CMAKE_CURRENT_LIST_DIR}/patches/aws-sdk-cpp-no-legacy-build-warning.patch
                      -P ${CMAKE_CURRENT_LIST_DIR}/../../cmake/ApplyPatchOnce.cmake
    )
endif()
set(CMAKE_PROJECT_aws-cpp-sdk-all_INCLUDE_BEFORE
    "${IBEX_ROOT}/cmake/AwsSdkCppModulePath.cmake")
set(UNSAFE_TREAT_WARNINGS_AS_ERRORS OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(arrow)
# Boost's locale headers are needed by Arrow's bundled Thrift. On the Rtools
# POSIX toolchain, FetchContent materializes a top-level `cwctype` entry in
# that include directory; it shadows MinGW's standard <cwctype> and the latter
# fails with EINVAL. The real Boost headers live under boost/, so removing only
# the stray top-level entry is safe and leaves Thrift's Boost.Locale interface
# intact.
if(WIN32 AND DEFINED boost_SOURCE_DIR)
    file(REMOVE "${boost_SOURCE_DIR}/libs/locale/include/cwctype")
endif()
ibex_end_third_party()

# Bundled thrift uses deprecated std::iterator; suppress the warning on its
# target. -Wno-deprecated-declarations is a GCC/Clang spelling; cl.exe reads
# the leading -W as its numeric warning-level switch and hard-errors on the
# non-numeric suffix (D8021), so only apply this outside MSVC.
if(TARGET thrift AND NOT MSVC)
    target_compile_options(thrift PRIVATE -Wno-deprecated-declarations)
endif()

# Bind Arrow's references to its own definitions at link time (ELF only). Its
# vtables and typeinfo otherwise leave ~19k symbolic relocations that the
# dynamic loader resolves by global lookup on every process start: ~1.5 ms of
# an empty script's ~7 ms. What it changes is which copy wins when a symbol is
# defined both in Arrow and elsewhere; across ibex, the plugins and both Arrow
# libraries those are code, vtables and typeinfo (libstdc++ compares typeinfo
# by name, so exceptions and dynamic_cast are unaffected) plus two immutable
# constants -- no mutable state is split. Recheck with `LD_DEBUG=bindings`
# when bumping Arrow.
if(UNIX AND NOT APPLE)
    foreach(_ibex_arrow_symbolic arrow_shared parquet_shared arrow_ipc_shared)
        if(TARGET ${_ibex_arrow_symbolic})
            get_target_property(_ibex_arrow_symbolic_type ${_ibex_arrow_symbolic} TYPE)
            if(_ibex_arrow_symbolic_type STREQUAL "SHARED_LIBRARY")
                target_link_options(${_ibex_arrow_symbolic} PRIVATE "-Wl,-Bsymbolic")
            endif()
        endif()
    endforeach()
    unset(_ibex_arrow_symbolic)
    unset(_ibex_arrow_symbolic_type)
endif()

if(WIN32 AND TARGET parquet_shared)
    # Arrow drops the "lib"/SONAME-version naming it uses on Linux/macOS
    # (libparquet.so.2200) on Windows, so parquet_shared's own DLL output is
    # a bare "parquet.dll" -- identical to our own plugin's OUTPUT_NAME below,
    # in the very same output directory. The POST_BUILD step further down
    # that copies parquet_shared's runtime DLL next to the plugin would then
    # silently overwrite our just-linked ibex plugin with Arrow's own
    # library under that shared name, which is exactly what produced
    # "Entry Point Not Found" for ibex_register at runtime (the file on disk
    # was Arrow's Parquet DLL, not ours). Give Arrow's copy a distinct name
    # so the two can never collide.
    set_target_properties(parquet_shared PROPERTIES OUTPUT_NAME arrow_parquet)
endif()
if(WIN32 AND TARGET arrow_shared)
    # The Windows loader reuses an already-loaded DLL of the same base name.
    # In Python, pyarrow (another Arrow release) always loads its arrow.dll
    # before ibex_pyarrow, which would then bind to pyarrow's copy. A distinct
    # name keeps the two Arrows apart.
    set_target_properties(arrow_shared PROPERTIES OUTPUT_NAME ibex_arrow)
endif()

add_library(ibex_parquet STATIC backend.cpp)
add_library(Ibex::parquet ALIAS ibex_parquet)
add_library(ibex_parquet_plugin SHARED parquet.cpp)

# -Wno-missing-designated-field-initializers only exists from Clang 19
# onwards (the release workflow's Linux leg still pins clang-18), so fall
# back to the older, broader -Wno-missing-field-initializers there instead of
# erroring on an unknown flag under -Werror.
if(CMAKE_CXX_COMPILER_ID STREQUAL "Clang" AND CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 19)
    target_compile_options(ibex_parquet PRIVATE -Wno-missing-designated-field-initializers)
elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang|AppleClang")
    target_compile_options(ibex_parquet PRIVATE -Wno-missing-field-initializers)
endif()

if(IBEX_PARQUET_LOCAL_ONLY)
    target_compile_definitions(ibex_parquet PRIVATE IBEX_PARQUET_LOCAL_ONLY=1)
endif()

set_target_properties(ibex_parquet_plugin PROPERTIES
    OUTPUT_NAME parquet
    PREFIX ""
    LIBRARY_OUTPUT_DIRECTORY "${_ibex_parquet_output_dir}"
    RUNTIME_OUTPUT_DIRECTORY "${_ibex_parquet_output_dir}"
)

target_include_directories(ibex_parquet
    PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}"
        "${IBEX_ROOT}/include"
)

target_include_directories(ibex_parquet
    SYSTEM PRIVATE
        "${arrow_SOURCE_DIR}/cpp/src"
        "${arrow_SOURCE_DIR}/cpp/src/generated"
        "${arrow_BINARY_DIR}/src"
)

target_include_directories(ibex_parquet_plugin PRIVATE "${IBEX_ROOT}/include")

if(IBEX_PARQUET_STANDALONE)
    target_include_directories(ibex_parquet
        PRIVATE
            "${IBEX_BUILD_DIR}/_deps/robin_hood-src/src/include"
    )
    target_include_directories(ibex_parquet_plugin
        PRIVATE
            "${IBEX_BUILD_DIR}/_deps/robin_hood-src/src/include"
    )

    target_link_libraries(ibex_parquet
        PRIVATE
            ${IBEX_BUILD_DIR}/src/runtime/libibex_runtime.a
            ${IBEX_BUILD_DIR}/src/ir/libibex_ir.a
            ${IBEX_BUILD_DIR}/src/core/libibex_core.a
    )
else()
    target_link_libraries(ibex_parquet
        PRIVATE
            Ibex::runtime
            Ibex::CompilerOptions
    )
    target_link_libraries(ibex_parquet_plugin PRIVATE Ibex::runtime Ibex::CompilerOptions)

    if(TARGET Ibex::Sanitizers)
        target_link_libraries(ibex_parquet PRIVATE Ibex::Sanitizers)
        target_link_libraries(ibex_parquet_plugin PRIVATE Ibex::Sanitizers)
    endif()
endif()

if(IBEX_ARROW_STATIC AND ARROW_S3)
    message(FATAL_ERROR "IBEX_ARROW_STATIC supports local files only: set IBEX_PARQUET_S3=OFF")
endif()

# The HTTPS reader's libcurl (cmake/LazyCurl.cmake).
function(ibex_parquet_use_curl target)
    if(NOT IBEX_PARQUET_LOCAL_ONLY)
        ibex_link_curl(${target})
    endif()
endfunction()

if(IBEX_ARROW_STATIC)
    if(NOT TARGET arrow_static OR NOT TARGET parquet_static)
        message(FATAL_ERROR "Arrow static targets not found (arrow_static/parquet_static).")
    endif()
    target_link_libraries(ibex_parquet PRIVATE parquet_static arrow_static)
    ibex_parquet_use_curl(ibex_parquet)
elseif(TARGET arrow_shared AND TARGET parquet_shared)
    target_link_libraries(ibex_parquet PRIVATE arrow_shared parquet_shared)
    ibex_parquet_use_curl(ibex_parquet)
    set(_ibex_arrow_shared_targets arrow_shared parquet_shared)
    if(TARGET arrow_s3fs)
        # Found beside libarrow at run time (ensure_s3_filesystem_registered),
        # so it is shipped wherever libarrow is.
        target_compile_definitions(ibex_parquet PRIVATE
            IBEX_ARROW_S3_MODULE_FILE="$<TARGET_FILE_NAME:arrow_s3fs>")
        add_dependencies(ibex_parquet arrow_s3fs)
        list(APPEND _ibex_arrow_shared_targets arrow_s3fs)
    endif()
    if(TARGET arrow_ipc_shared)
        # On some configs (observed on Windows) arrow_ipc_shared exists as a
        # target but isn't actually a shared/module library (e.g. IPC gets
        # folded into arrow_shared directly) -- TARGET_FILE-family generator
        # expressions hard-error on anything else, so only treat it as a
        # runtime dependency to link/copy when it really is one.
        get_target_property(_ibex_arrow_ipc_type arrow_ipc_shared TYPE)
        if(_ibex_arrow_ipc_type MATCHES "^(SHARED|MODULE)_LIBRARY$")
            target_link_libraries(ibex_parquet_plugin PRIVATE arrow_ipc_shared)
            list(APPEND _ibex_arrow_shared_targets arrow_ipc_shared)
        endif()
        unset(_ibex_arrow_ipc_type)
    endif()

    # Ship these plugins next to their arrow/parquet .so/.dylib/.dll: a release
    # bundle is copied wholesale onto another machine (or even just moved out
    # of the build tree), so an absolute BUILD_RPATH pointing at
    # _deps/arrow-build on the CI runner would dangle. $ORIGIN/@loader_path
    # instead resolves relative to wherever ibex_parquet_plugin itself ends up
    # — which works as long as its arrow/parquet deps are copied alongside it
    # (see the POST_BUILD copy below). Windows has no RPATH equivalent, but
    # doesn't need one: the default DLL search order already includes the
    # directory of the DLL being loaded, so copying arrow.dll/parquet.dll next
    # to the plugin is sufficient there.
    if(APPLE)
        set_target_properties(ibex_parquet_plugin PROPERTIES
            BUILD_RPATH "@loader_path"
        )
    elseif(NOT WIN32)
        set_target_properties(ibex_parquet_plugin PROPERTIES
            BUILD_RPATH "$ORIGIN"
        )
    endif()

    foreach(_ibex_arrow_dep IN LISTS _ibex_arrow_shared_targets)
        get_target_property(_ibex_arrow_dep_type ${_ibex_arrow_dep} TYPE)
        if(WIN32 OR _ibex_arrow_dep_type STREQUAL "MODULE_LIBRARY")
            # (A MODULE library -- arrow_s3fs -- has no SONAME either: it is
            # dlopen'ed by file name.)
            # TARGET_SONAME_FILE is rejected outright ("not allowed for DLL
            # target platforms") on Windows -- there's no SONAME concept, so
            # copy the .dll itself via TARGET_FILE instead.
            set(_ibex_arrow_dep_file "$<TARGET_FILE:${_ibex_arrow_dep}>")
        else()
            # Copy the SONAME-named file (e.g. libarrow.so.2200), not
            # TARGET_FILE's fully-versioned real file (libarrow.so.2200.0.0):
            # the dynamic loader resolves ibex_parquet_plugin's DT_NEEDED
            # entries by SONAME, and `cmake -E copy` dereferences that symlink
            # into a real file under the SONAME name at the destination,
            # which is exactly the name the loader looks for.
            set(_ibex_arrow_dep_file "$<TARGET_SONAME_FILE:${_ibex_arrow_dep}>")
        endif()
        add_custom_command(TARGET ibex_parquet_plugin POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
                "${_ibex_arrow_dep_file}"
                "${_ibex_parquet_output_dir}"
            COMMENT "Copying ${_ibex_arrow_dep} runtime library next to ibex_parquet_plugin"
        )
    endforeach()
    unset(_ibex_arrow_dep_file)
    unset(_ibex_arrow_dep_type)
else()
    message(FATAL_ERROR "Arrow shared targets not found (arrow_shared/parquet_shared).")
endif()

# ibex_parquet is a static library. Its PRIVATE link dependencies do not
# propagate to the shared plugin, so the final DLL must also link curl for the
# HTTPS reader (notably required by MinGW, which otherwise leaves
# __imp_curl_* unresolved).
target_link_libraries(ibex_parquet_plugin PRIVATE ibex_parquet)
ibex_parquet_use_curl(ibex_parquet_plugin)

set(_ibex_parquet_stub "${_ibex_parquet_output_dir}/parquet.ibex")
add_custom_command(
    OUTPUT "${_ibex_parquet_stub}"
    COMMAND ${CMAKE_COMMAND} -E copy_if_different
        "${CMAKE_CURRENT_SOURCE_DIR}/parquet.ibex"
        "${_ibex_parquet_stub}"
    DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/parquet.ibex"
    COMMENT "Installing parquet.ibex stub"
)
add_custom_target(ibex_parquet_stub DEPENDS "${_ibex_parquet_stub}")
add_dependencies(ibex_parquet_plugin ibex_parquet_stub)
