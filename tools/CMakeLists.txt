# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# CURL is optional (see libs/csv/CMakeLists.txt): the bench executables below
# only need it to exercise csv::read's HTTPS path, which is itself optional.
find_package(CURL)

add_executable(ibex_repl_bin ibex_repl.cpp)

set_target_properties(ibex_repl_bin PROPERTIES
    OUTPUT_NAME ibex
)

# `ibex --version`. The release workflow passes the tag (-DIBEX_VERSION=v0.7.5);
# otherwise it is `git describe` of the nearest vX.Y.Z tag (not the moving
# wheels-latest tag) as of the last configure, so a dev build that
# has not re-run CMake since reports an older commit.
set(IBEX_VERSION "" CACHE STRING
    "Version reported by `ibex --version`; empty = git describe at configure time")
set(_ibex_version "${IBEX_VERSION}")
if(_ibex_version STREQUAL "")
    find_package(Git QUIET)
    if(GIT_FOUND)
        execute_process(
            COMMAND "${GIT_EXECUTABLE}" describe --tags --match "v[0-9]*" --always --dirty
            WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}"
            OUTPUT_VARIABLE _ibex_version
            OUTPUT_STRIP_TRAILING_WHITESPACE
            ERROR_QUIET
        )
    endif()
    if(_ibex_version STREQUAL "")
        set(_ibex_version "${PROJECT_VERSION}-dev")
    endif()
endif()
target_compile_definitions(ibex_repl_bin PRIVATE IBEX_VERSION_STRING="${_ibex_version}")
unset(_ibex_version)

target_link_libraries(ibex_repl_bin
    PRIVATE
        Ibex::repl_cli
        Ibex::CompilerOptions
        CLI11::CLI11
)

if(TARGET Ibex::ui)
    target_link_libraries(ibex_repl_bin PRIVATE Ibex::ui)
    target_compile_definitions(ibex_repl_bin PRIVATE IBEX_HAS_UI=1)
endif()

if(TARGET ibex_ui_assets)
    add_dependencies(ibex_repl_bin ibex_ui_assets)
endif()

# Keep the local UI's normal plugin directory complete when building `ibex`.
# The UI itself does not import these libraries: users opt into their exposed
# functions with ordinary Ibex `import` declarations.
foreach(_ibex_ui_plugin_target
        ibex_csv_plugin
        ibex_data_gen_plugin
        ibex_parquet_plugin
        ibex_adbc_plugin)
    if(TARGET ${_ibex_ui_plugin_target})
        add_dependencies(ibex_repl_bin ${_ibex_ui_plugin_target})
    endif()
endforeach()
unset(_ibex_ui_plugin_target)

if(TARGET Ibex::parquet)
    target_link_libraries(ibex_repl_bin PRIVATE Ibex::parquet)
    target_compile_definitions(ibex_repl_bin PRIVATE IBEX_HAS_PARQUET_BACKEND=1)
endif()

if(TARGET Ibex::Sanitizers)
    target_link_libraries(ibex_repl_bin PRIVATE Ibex::Sanitizers)
endif()

# Installed (component `runtime`) by the release-bundle block in the top-level
# CMakeLists.txt, which also sets its relative INSTALL_RPATH.

add_executable(ibex_bench ibex_bench.cpp)

target_include_directories(ibex_bench PRIVATE "${PROJECT_SOURCE_DIR}/libs/csv")
if(MSVC)
    # The CSV and Parquet headers give it more sections than an object file may
    # have in Debug builds (error C1128).
    target_compile_options(ibex_bench PRIVATE /bigobj)
endif()

target_link_libraries(ibex_bench
    PRIVATE
        Ibex::parser
        Ibex::runtime
        Ibex::CompilerOptions
        CLI11::CLI11
        fast_float
)

if(CURL_FOUND)
    target_link_libraries(ibex_bench PRIVATE CURL::libcurl)
    target_compile_definitions(ibex_bench PRIVATE IBEX_CSV_HAVE_CURL)
endif()

# zorro.hpp (included via rng.hpp) uses compile-time SIMD dispatch.
# Mirror the same AVX2 flag used by ibex_runtime so the benchmark
# measures what actually runs in production.
if(IBEX_TARGETS_X86 AND IBEX_HAS_AVX2)
    if(MSVC)
        target_compile_options(ibex_bench PRIVATE /arch:AVX2)
    else()
        target_compile_options(ibex_bench PRIVATE -mavx2 -mfma)
    endif()
endif()

# Link jemalloc when available.  jemalloc pools large freed allocations instead of
# returning them to the OS via munmap.  Without it, glibc mmap-allocates every
# std::vector > 128 KB and immediately munmaps on free, so every benchmark
# iteration pays minor page-fault overhead proportional to its output size
# (≈ 100-150 ms per melt run at 4 M rows).  With jemalloc the warm iterations
# reuse pooled memory — page faults only on the first two warm-up runs.
find_library(JEMALLOC_LIB
    NAMES jemalloc libjemalloc.so.2
    HINTS /usr/lib/x86_64-linux-gnu /lib/x86_64-linux-gnu
)
if(JEMALLOC_LIB)
    target_link_libraries(ibex_bench PRIVATE ${JEMALLOC_LIB})
    message(STATUS "ibex_bench: linking jemalloc (${JEMALLOC_LIB})")
else()
    # Loud in the build log so a benchmark box silently falling back to glibc
    # malloc (and its 32MB mmap-threshold page-fault cliff above 4M rows) is
    # caught — install libjemalloc-dev. The runtime's mallopt() fallback
    # mitigates glibc, but jemalloc is the intended config for credible numbers.
    message(WARNING "ibex_bench: jemalloc NOT found — using glibc malloc; "
                    "benchmark numbers above ~4M rows will show a page-fault cliff. "
                    "Install libjemalloc-dev for the intended allocator.")
endif()

if(TARGET Ibex::Sanitizers)
    target_link_libraries(ibex_bench PRIVATE Ibex::Sanitizers)
endif()

# The `parquet` suite (ibex_bench_parquet.cpp): synthetic Parquet files run
# through the same session path IbexEngine uses. Built only with the bundled
# backend; without it `--suite parquet` reports that it is unavailable.
if(TARGET Ibex::parquet)
    target_sources(ibex_bench PRIVATE ibex_bench_parquet.cpp)
    target_include_directories(ibex_bench SYSTEM PRIVATE
        $<TARGET_PROPERTY:ibex_parquet,INCLUDE_DIRECTORIES>)
    target_link_libraries(ibex_bench PRIVATE Ibex::parquet Ibex::repl parquet_shared arrow_shared)
    target_compile_definitions(ibex_bench PRIVATE IBEX_HAS_PARQUET_BACKEND=1
        $<TARGET_PROPERTY:ibex_parquet,COMPILE_DEFINITIONS>)
endif()

install(TARGETS ibex_bench
    RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}"
)

add_executable(ibex_join_bench ibex_join_bench.cpp)

target_link_libraries(ibex_join_bench
    PRIVATE
        Ibex::parser
        Ibex::runtime
        Ibex::CompilerOptions
        CLI11::CLI11
)

if(IBEX_TARGETS_X86 AND IBEX_HAS_AVX2)
    if(MSVC)
        target_compile_options(ibex_join_bench PRIVATE /arch:AVX2)
    else()
        target_compile_options(ibex_join_bench PRIVATE -mavx2 -mfma)
    endif()
endif()

find_library(JEMALLOC_LIB_JOIN
    NAMES jemalloc libjemalloc.so.2
    HINTS /usr/lib/x86_64-linux-gnu /lib/x86_64-linux-gnu
)
if(JEMALLOC_LIB_JOIN)
    target_link_libraries(ibex_join_bench PRIVATE ${JEMALLOC_LIB_JOIN})
endif()

if(TARGET Ibex::Sanitizers)
    target_link_libraries(ibex_join_bench PRIVATE Ibex::Sanitizers)
endif()

install(TARGETS ibex_join_bench
    RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}"
)

add_executable(ibex_fusion_bench ibex_fusion_bench.cpp)

target_link_libraries(ibex_fusion_bench
    PRIVATE
        Ibex::parser
        Ibex::runtime
        Ibex::CompilerOptions
        CLI11::CLI11
)

if(TARGET Ibex::Sanitizers)
    target_link_libraries(ibex_fusion_bench PRIVATE Ibex::Sanitizers)
endif()

install(TARGETS ibex_fusion_bench
    RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}"
)

add_executable(ibex_bench_csv_read bench_read_csv.cpp)

target_include_directories(ibex_bench_csv_read PRIVATE "${PROJECT_SOURCE_DIR}/libs/csv")

target_link_libraries(ibex_bench_csv_read
    PRIVATE
        Ibex::runtime
        Ibex::CompilerOptions
        CLI11::CLI11
        fast_float
)

if(CURL_FOUND)
    target_link_libraries(ibex_bench_csv_read PRIVATE CURL::libcurl)
    target_compile_definitions(ibex_bench_csv_read PRIVATE IBEX_CSV_HAVE_CURL)
endif()

if(TARGET Ibex::Sanitizers)
    target_link_libraries(ibex_bench_csv_read PRIVATE Ibex::Sanitizers)
endif()

install(TARGETS ibex_bench_csv_read
    RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}"
)

add_executable(ibex_compile_bin ibex_compile.cpp)

set_target_properties(ibex_compile_bin PROPERTIES
    OUTPUT_NAME ibex_compile
)

target_link_libraries(ibex_compile_bin
    PRIVATE
        Ibex::codegen
        Ibex::parser
        Ibex::CompilerOptions
        CLI11::CLI11
)

if(TARGET Ibex::Sanitizers)
    target_link_libraries(ibex_compile_bin PRIVATE Ibex::Sanitizers)
endif()

install(TARGETS ibex_compile_bin
    RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}"
)

add_executable(ibex_eval_bin ibex_eval.cpp)

set_target_properties(ibex_eval_bin PROPERTIES
    OUTPUT_NAME ibex_eval
)

target_link_libraries(ibex_eval_bin
    PRIVATE
        Ibex::repl
        Ibex::parser
        Ibex::runtime
        Ibex::CompilerOptions
        CLI11::CLI11
)

if(TARGET Ibex::parquet)
    target_link_libraries(ibex_eval_bin PRIVATE Ibex::parquet)
    target_compile_definitions(ibex_eval_bin PRIVATE IBEX_HAS_PARQUET_BACKEND=1)
endif()

if(TARGET Ibex::Sanitizers)
    target_link_libraries(ibex_eval_bin PRIVATE Ibex::Sanitizers)
endif()

install(TARGETS ibex_eval_bin
    RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}"
)

# Native compact-storage experiment: actual join operator with fixed Int64 keys.
add_executable(ibex_bench_compact_int32 bench_compact_int32.cpp)
target_link_libraries(ibex_bench_compact_int32 PRIVATE Ibex::parser Ibex::runtime Ibex::CompilerOptions)

# Runtime-configurable aggregate Discovery policy sweep (prepared chunk inputs).
add_executable(ibex_bench_discovery_policy bench_aggregate_discovery.cpp)
target_include_directories(ibex_bench_discovery_policy PRIVATE ${CMAKE_SOURCE_DIR}/src/runtime)
target_link_libraries(ibex_bench_discovery_policy PRIVATE Ibex::parser Ibex::runtime Ibex::CompilerOptions CLI11::CLI11)

# Prepared-input sweeps of filter, update, window, decimal and map grains.
add_executable(ibex_bench_operator_grains bench_operator_grains.cpp)
target_include_directories(ibex_bench_operator_grains PRIVATE ${CMAKE_SOURCE_DIR}/src/runtime)
target_link_libraries(ibex_bench_operator_grains PRIVATE Ibex::parser Ibex::runtime Ibex::CompilerOptions CLI11::CLI11)

# I7: isolate output-copy fan-out across rows and widths.
add_executable(ibex_bench_width bench_width.cpp)
target_include_directories(ibex_bench_width PRIVATE ${CMAKE_SOURCE_DIR}/src/runtime)
target_link_libraries(ibex_bench_width PRIVATE Ibex::parser Ibex::runtime Ibex::CompilerOptions CLI11::CLI11)
