# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

add_library(ibex_runtime STATIC
    aggregate.cpp
    aggregate_chunked.cpp
    aggregate_prefilter.cpp
    bound_plan.cpp
    paired_aggregate.cpp
    calendar.cpp
    compression.cpp
    chunk_conversion.cpp
    decimal_aggregate.cpp
    distinct_chunked.cpp
    first_rows.cpp
    join_chunked.cpp
    map_chunked.cpp
    ordered_chunked.cpp
    env.cpp
    execution_profile.cpp
    expr.cpp
    regex.cpp
    text_functions.cpp
    list_functions.cpp
    $<TARGET_OBJECTS:re2>
    $<TARGET_OBJECTS:libdeflate_static>
    extern_call.cpp
    extern_registry.cpp
    filter.cpp
    interpreter.cpp
    poison.cpp
    poison_filter.cpp
    poison_inject.cpp
    poison_aggregate.cpp
    poison_join.cpp
    poison_update.cpp
    row_reads.cpp
    ordered_diff.cpp
    ordered_endpoints.cpp
    materialized_node.cpp
    rank_window.cpp
    runtime_entry.cpp
    join.cpp
    kernel_filter.cpp
    kernel_update.cpp
    numeric_case.cpp
    numeric_math.cpp
    lazy_table.cpp
    sorted_filter_range.cpp
    static_range_filter.cpp
    model.cpp
    ops.cpp
    table_narrow.cpp
    physical_plan.cpp
    pipeline.cpp
    pipeline_executor.cpp
    reshape.cpp
    rng.cpp
    runtime_internal.cpp
    semi_anti_join.cpp
    sort.cpp
    table_format.cpp
    table_compare.cpp
    update.cpp
    polars_quantile.cpp
    polars_rolling.cpp
    window.cpp
    worker_pool.cpp
)

find_package(Threads REQUIRED)
add_library(Ibex::runtime ALIAS ibex_runtime)

target_include_directories(ibex_runtime
    PUBLIC
        $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
)

# Standalone transpiled programs and plugins link libibex_runtime.a directly.
# Including the objects of RE2 and libdeflate keeps that archive self-contained.
target_include_directories(ibex_runtime SYSTEM PRIVATE
    "${ibex_re2_SOURCE_DIR}" "${ibex_libdeflate_SOURCE_DIR}")

target_link_libraries(ibex_runtime
    PUBLIC
        Ibex::core
        Ibex::ir
        Threads::Threads
    PRIVATE
        Ibex::CompilerOptions
        robin_hood::robin_hood
        pdqsort
)

# ── AVX2 / libmvec ────────────────────────────────────────────────────────────
# Enable when the compiler supports -mavx2.  zorro.hpp (included via rng.hpp)
# uses compile-time SIMD dispatch: __AVX512F__ → __AVX2__ → portable.
# IBEX_TARGETS_X86 is detected once at the top-level CMakeLists.txt so that
# tools/ and tests/ apply the same flag (see note there).
include(CheckCXXCompilerFlag)

# Heavily templated kernels (e.g. aggregate_chunked.cpp) exceed MSVC's default
# COFF section limit (C1128).
if(MSVC)
    target_compile_options(ibex_runtime PRIVATE /bigobj)
endif()

if(MSVC)
    check_cxx_compiler_flag(/arch:AVX2 IBEX_HAS_AVX2)
else()
    check_cxx_compiler_flag(-mavx2 IBEX_HAS_AVX2)
endif()
if(IBEX_TARGETS_X86 AND IBEX_HAS_AVX2)
    if(MSVC)
        target_compile_options(ibex_runtime PRIVATE /arch:AVX2)
    else()
        target_compile_options(ibex_runtime PRIVATE -mavx2 -mfma)
    endif()
    # libmvec (glibc ≥ 2.22) provides vectorized transcendentals.
    # ZORRO_USE_LIBMVEC enables zorro's AVX2/512 log/cos/sin kernels.
    find_library(IBEX_LIBMVEC mvec)
    if(IBEX_LIBMVEC)
        target_link_libraries(ibex_runtime PRIVATE "${IBEX_LIBMVEC}")
        target_compile_definitions(ibex_runtime PRIVATE ZORRO_USE_LIBMVEC=1)
        # glibc 2.22 shipped only sin/cos/log/exp/pow; tan, the inverse and
        # hyperbolic functions and log2/log10 arrived in 2.35. A shared module
        # links with undefined symbols, so on an older glibc (the manylinux_2_28
        # wheel image) a missing kernel would only fail when Python loads the
        # extension. Probe one 2.35 kernel and use the extended set only when
        # it links; numeric_math.cpp falls back to scalar libm otherwise.
        include(CheckCXXSourceCompiles)
        set(CMAKE_REQUIRED_FLAGS "-mavx2")
        set(CMAKE_REQUIRED_LIBRARIES "${IBEX_LIBMVEC}")
        check_cxx_source_compiles("
            #include <immintrin.h>
            extern \"C\" __m256d _ZGVdN4v_acos(__m256d) noexcept;
            int main() {
                volatile auto kernel = &_ZGVdN4v_acos;
                return kernel(_mm256_set1_pd(0.5))[0] > 0.0 ? 0 : 1;
            }" IBEX_LIBMVEC_HAS_GLIBC_2_35_KERNELS)
        unset(CMAKE_REQUIRED_FLAGS)
        unset(CMAKE_REQUIRED_LIBRARIES)
        if(IBEX_LIBMVEC_HAS_GLIBC_2_35_KERNELS)
            target_compile_definitions(ibex_runtime PRIVATE IBEX_LIBMVEC_GLIBC_2_35=1)
        endif()
    endif()
endif()

# ── Loop alignment for the semi/anti join ─────────────────────────────────────
# The semi/anti join's dense key-marking loop (scan_kept_right, probe_on_worker)
# runs ~4 instructions per right row. Its speed depends on where the linker
# happens to place the loop head: the same instructions start 16-byte aligned
# after an unrelated edit elsewhere, and PDS-H q22 at 1 core runs 500 -> 560 ms.
# Aligning this file's loop heads to a cache line pins the layout. The flag is
# scoped to one file to keep code-size growth out of the rest of the runtime.
check_cxx_compiler_flag(-falign-loops=64 IBEX_HAS_ALIGN_LOOPS)
if(IBEX_HAS_ALIGN_LOOPS)
    set_source_files_properties(semi_anti_join.cpp PROPERTIES COMPILE_OPTIONS -falign-loops=64)
endif()

if(TARGET Ibex::Sanitizers)
    target_link_libraries(ibex_runtime PRIVATE Ibex::Sanitizers)
endif()

install(TARGETS ibex_runtime
    ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}"
)
