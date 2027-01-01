# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

include(Catch2Testing)

add_library(ibex_test_warning_suppressions INTERFACE)

set(IBEX_TEST_SOURCES
    catch_string_view_apple.cpp
    test_aggregate_regressions.cpp
    test_adbc_objects.cpp
    test_adbc_options.cpp
    test_arrow_c_data.cpp
    test_args.cpp
    test_column.cpp
    test_compact_int32.cpp
    test_compact_filter.cpp
    test_fused_conjunction.cpp
    test_integer_no_cache.cpp
    test_correlation.cpp
    test_csv.cpp
    test_csv_parallel.cpp
    test_csv_lazy.cpp
    test_decimal.cpp
    test_decimal_e2e.cpp
    test_fs.cpp
    test_json.cpp
    test_e2e.cpp
    test_env.cpp
    test_e2e_lazy_queries.cpp
    test_execution_profile.cpp
    test_gather_kernel.cpp
    test_ir_canonicalize.cpp
    test_ir_cardinality.cpp
    test_ir_extern_sources.cpp
    test_ir_expr_predicates.cpp
    test_ir_expression_staging.cpp
    test_ir_poison_carrying.cpp
    test_ir_join_pushdown.cpp
    test_ir_count_distinct_reduction.cpp
    test_ir_join_semi_reduction.cpp
    test_ir_probed_key_restriction.cpp
    test_ir_mapped_join_keys.cpp
    test_ir_join_order.cpp
    test_ir_join_output.cpp
    test_ir_join_reorder.cpp
    test_kernel_types.cpp
    test_physical_plan.cpp
    test_ir_node.cpp
    test_ir_optimizer.cpp
    test_ir_pending_order.cpp
    test_ir_column_origins.cpp
    test_csv_dataset.cpp
    test_dataset_paths.cpp
    test_parquet_dictionary_policy.cpp
    test_hyperloglog.cpp
    test_join_key_bitmap.cpp
    test_parquet_selection_check.cpp
    test_parquet_stats_range.cpp
    test_sorted_filter_range.cpp
    test_static_range_filter.cpp
    test_ir_distinct_key_reduction.cpp
    test_ir_group_key_reduction.cpp
    test_ir_null_flag_aggregates.cpp
    test_ir_sort_key_reduction.cpp
    test_ir_required_columns.cpp
    test_ir_schema.cpp
    test_kafka_common.cpp
    test_kafka_schema_registry.cpp
    test_kafka_schema_registry_client.cpp
    test_lexer.cpp
    test_parser.cpp
    test_names.cpp
    test_repl.cpp
    test_repl_resources.cpp
    test_repl_eager_projection.cpp
    test_repl_lazy_head.cpp
    test_lower.cpp
    test_null_keys.cpp
    test_panic.cpp
    test_zero_divisor.cpp
    test_default.cpp
    test_no_answer.cpp
    test_poison.cpp
    test_poison_flow.cpp
    test_row_reads.cpp
    test_poison_join_cursor.cpp
    test_interpreter.cpp
    test_interrupt.cpp
    test_codegen.cpp
    test_filter_range.cpp
    test_table_properties.cpp
    test_time_grid.cpp
    test_filter_selection.cpp
    test_join.cpp
    test_join_predicate_keys.cpp
    test_lazy_table.cpp
    test_chunked_sources.cpp
    test_chunked_dictionaries.cpp
    test_aggregate_prefilter.cpp
    test_bound_plan.cpp
    test_dictionary_laziness.cpp
    test_operator.cpp
    test_table_compare.cpp
    test_worker_pool.cpp
    test_packed_key_encoder.cpp
)
if(NOT WIN32)
    list(APPEND IBEX_TEST_SOURCES test_websocket.cpp test_udp.cpp)
endif()
if(TARGET avrocpp_s OR TARGET avrocpp)
    list(APPEND IBEX_TEST_SOURCES test_kafka_avro.cpp)
endif()

add_executable(ibex_tests ${IBEX_TEST_SOURCES})

# The largest test files (test_interpreter.cpp first) exceed MSVC's default
# COFF section limit in Release builds (error C1128). /bigobj lifts the limit
# and costs nothing for the files that do not need it.
if(MSVC)
    target_compile_options(ibex_tests PRIVATE /bigobj)
endif()

target_include_directories(ibex_tests PRIVATE
    # test_filter_range.cpp exercises the range-aware evaluators, which are
    # declared in the runtime's internal headers rather than the public API.
    "${PROJECT_SOURCE_DIR}/src/runtime"
    # adbc_options.hpp is header-only and has no ADBC dependency.
    "${PROJECT_SOURCE_DIR}/libs/adbc"
    "${PROJECT_SOURCE_DIR}/libs/args"
    "${PROJECT_SOURCE_DIR}/libs/csv"
    "${PROJECT_SOURCE_DIR}/libs/fs"
    "${PROJECT_SOURCE_DIR}/libs/kafka"
    "${PROJECT_SOURCE_DIR}/libs/json"
)
if(NOT WIN32)
    target_include_directories(ibex_tests PRIVATE
        "${PROJECT_SOURCE_DIR}/libs/websocket"
        "${PROJECT_SOURCE_DIR}/libs/udp"
    )
endif()

# CURL is optional (see libs/csv/CMakeLists.txt): test_csv.cpp only needs it
# to exercise csv::read's HTTPS path, which is itself optional.
find_package(CURL)

target_link_libraries(ibex_tests
    PRIVATE
        Ibex::core
        Ibex::ir
        Ibex::parser
        Ibex::repl
        Ibex::runtime
        Ibex::interop
        Ibex::codegen
        Ibex::CompilerOptions
        Catch2::Catch2WithMain
        ibex_test_warning_suppressions
        nlohmann_json::nlohmann_json
        fast_float
)

if(TARGET ibex_parquet)
    target_sources(ibex_tests PRIVATE test_parquet_bool_decode.cpp
                                      test_parquet_selected_runs.cpp
                                      test_parquet_dictionary_cache.cpp
                                      test_parquet_footer_null_counts.cpp
                                      test_parquet_chunked_source.cpp
                                      test_parquet_int32_ingestion.cpp
                                      test_parquet_key_filter_estimate.cpp
                                      test_parquet_time_zones.cpp
                                      test_parquet_writer_dictionary.cpp
                                      test_parquet_file_ordering.cpp
                                      test_parquet_dataset.cpp
                                      test_parquet_divided.cpp)
    target_include_directories(ibex_tests SYSTEM PRIVATE
        $<TARGET_PROPERTY:ibex_parquet,INCLUDE_DIRECTORIES>)
    target_link_libraries(ibex_tests PRIVATE ibex_parquet parquet_shared arrow_shared)
    target_compile_definitions(ibex_tests PRIVATE
        $<TARGET_PROPERTY:ibex_parquet,COMPILE_DEFINITIONS>)
    foreach(_cores 1 8)
        add_test(NAME ibex_int32_ingestion_${_cores}
            COMMAND ibex_tests "[int32-ingestion]")
        set_tests_properties(ibex_int32_ingestion_${_cores} PROPERTIES
            ENVIRONMENT "IBEX_CORES=${_cores}")
    endforeach()
endif()

if(NOT WIN32)
    add_library(ibex_nested_batch_plugin MODULE plugins/nested_batch.cpp)
    target_link_libraries(ibex_nested_batch_plugin PRIVATE Ibex::runtime Ibex::CompilerOptions)
    if(TARGET Ibex::Sanitizers)
        target_link_libraries(ibex_nested_batch_plugin PRIVATE Ibex::Sanitizers)
    endif()
    target_sources(ibex_tests PRIVATE test_plugin_worker_pool.cpp)
    target_compile_definitions(ibex_tests PRIVATE
        IBEX_NESTED_BATCH_PLUGIN="$<TARGET_FILE:ibex_nested_batch_plugin>")
    target_link_libraries(ibex_tests PRIVATE ${CMAKE_DL_LIBS})
    add_dependencies(ibex_tests ibex_nested_batch_plugin)
endif()

if(CURL_FOUND)
    target_link_libraries(ibex_tests PRIVATE CURL::libcurl)
    target_compile_definitions(ibex_tests PRIVATE IBEX_CSV_HAVE_CURL)
endif()
if(TARGET avrocpp_s)
    target_link_libraries(ibex_tests PRIVATE avrocpp_s)
elseif(TARGET avrocpp)
    target_link_libraries(ibex_tests PRIVATE avrocpp)
endif()

target_compile_definitions(ibex_tests
    PRIVATE
        IBEX_SOURCE_DIR="${PROJECT_SOURCE_DIR}"
)

if(TARGET Ibex::Sanitizers)
    target_link_libraries(ibex_tests PRIVATE Ibex::Sanitizers)
endif()

# Match ibex_runtime's AVX2 flags so that zorro.hpp's SIMD dispatch agrees
# between the test binary and the runtime library.
if(IBEX_TARGETS_X86 AND IBEX_HAS_AVX2 AND NOT MSVC)
    target_compile_options(ibex_tests PRIVATE -mavx2 -mfma)
endif()

# Catch2 uses __COUNTER__ heavily in its test macros, which Clang diagnoses as
# a C extension under -Wpedantic. Keep the shared warnings for project code,
# but suppress this one test-framework-specific diagnostic after those flags.
# The warning's spelling differs by Clang version — `c2x` on Clang <= 18,
# `c2y` on newer — so pass both and tolerate whichever the compiler does not
# recognize via -Wno-unknown-warning-option (otherwise the unknown flag is
# fatal under -Werror, which broke the clang-18 release build).
target_compile_options(ibex_test_warning_suppressions
    INTERFACE
        $<$<CXX_COMPILER_ID:Clang,AppleClang>:-Wno-unknown-warning-option>
        $<$<CXX_COMPILER_ID:Clang,AppleClang>:-Wno-c2y-extensions>
        $<$<CXX_COMPILER_ID:Clang,AppleClang>:-Wno-c2x-extensions>
        $<$<CXX_COMPILER_ID:MSVC>:/wd4459>
)

if(WIN32)
    # Use PRE_TEST discovery on Windows to avoid codepage issues with
    # UTF-8 test names (em-dashes, arrows) during POST_BUILD discovery.
    catch_discover_tests(ibex_tests DISCOVERY_MODE PRE_TEST)
else()
    catch_discover_tests(ibex_tests)
endif()

if(IBEX_COVERAGE)
    ibex_add_coverage_target(ibex_tests)
endif()

# ADBC integration tests: load the built adbc plugin through `import "adbc"` and
# read from a throwaway SQLite database. A separate executable so it exists only
# when the plugin and a SQLite driver do. It deliberately does NOT link the
# driver manager: that would put the driver's environment (e.g. a conda lib/
# with its own libreadline) on this binary's RPATH, ahead of system libraries.
if(TARGET ibex_adbc_plugin AND ADBC_DRIVER_SQLITE_LIBRARY)
    add_executable(ibex_adbc_tests test_adbc.cpp)
    add_dependencies(ibex_adbc_tests ibex_adbc_plugin)
    target_link_libraries(ibex_adbc_tests
        PRIVATE
            Ibex::core
            Ibex::runtime
            Ibex::repl
            Ibex::CompilerOptions
            Catch2::Catch2WithMain
            ibex_test_warning_suppressions
    )
    # Forward slashes: the path becomes a C string literal and, inside the
    # tests, an Ibex string literal -- a Windows backslash is an escape in both.
    file(TO_CMAKE_PATH "${ADBC_DRIVER_SQLITE_LIBRARY}" _ibex_adbc_sqlite_driver)
    target_compile_definitions(ibex_adbc_tests
        PRIVATE
            IBEX_ADBC_PLUGIN_DIR="${IBEX_PLUGIN_OUTPUT_DIR}"
            IBEX_ADBC_SQLITE_DRIVER="${_ibex_adbc_sqlite_driver}"
    )
    unset(_ibex_adbc_sqlite_driver)
    # Both paths above are this build machine's; exe_path.hpp lets the tests
    # also find the plugin next to the binary when it runs elsewhere (the
    # Windows CI artifact).
    target_include_directories(ibex_adbc_tests PRIVATE "${PROJECT_SOURCE_DIR}/tools")
    if(WIN32)
        target_compile_definitions(ibex_adbc_tests PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN)
    endif()
    if(TARGET Ibex::Sanitizers)
        target_link_libraries(ibex_adbc_tests PRIVATE Ibex::Sanitizers)
    endif()
    if(IBEX_TARGETS_X86 AND IBEX_HAS_AVX2 AND NOT MSVC)
        target_compile_options(ibex_adbc_tests PRIVATE -mavx2 -mfma)
    endif()
    # Prefixed so `ctest -R '^adbc:'` selects exactly these, without also
    # matching ibex_tests cases such as the options-grammar tests. (No space
    # after the colon: discovery drops it.)
    catch_discover_tests(ibex_adbc_tests TEST_PREFIX "adbc:")

    # The client as a C++ library, called through adbc.hpp the way a compiled
    # program calls it: no plugin, no REPL. Links the static library (and with it
    # the driver manager); the SQLite driver is still loaded at run time.
    add_executable(ibex_adbc_client_tests test_adbc_client.cpp)
    target_link_libraries(ibex_adbc_client_tests
        PRIVATE
            ibex_adbc
            Ibex::runtime
            Ibex::core
            Ibex::CompilerOptions
            Catch2::Catch2WithMain
            ibex_test_warning_suppressions
    )
    file(TO_CMAKE_PATH "${ADBC_DRIVER_SQLITE_LIBRARY}" _ibex_adbc_client_sqlite_driver)
    target_compile_definitions(ibex_adbc_client_tests
        PRIVATE IBEX_ADBC_SQLITE_DRIVER="${_ibex_adbc_client_sqlite_driver}")
    unset(_ibex_adbc_client_sqlite_driver)
    if(TARGET Ibex::Sanitizers)
        target_link_libraries(ibex_adbc_client_tests PRIVATE Ibex::Sanitizers)
    endif()
    if(IBEX_TARGETS_X86 AND IBEX_HAS_AVX2 AND NOT MSVC)
        target_compile_options(ibex_adbc_client_tests PRIVATE -mavx2 -mfma)
    endif()
    catch_discover_tests(ibex_adbc_client_tests TEST_PREFIX "adbc_client:")

    # The examples/adbc_sqlite walkthrough, run end to end through the ibex CLI
    # and checked against its expected summary, so the demo cannot rot.
    if(TARGET ibex_repl_bin AND TARGET ibex_args_plugin AND TARGET ibex_csv_plugin AND NOT WIN32)
        add_test(NAME adbc:sqlite_demo
            COMMAND bash "${PROJECT_SOURCE_DIR}/examples/adbc_sqlite/run.sh")
        set_tests_properties(adbc:sqlite_demo PROPERTIES
            ENVIRONMENT "IBEX_BIN=$<TARGET_FILE:ibex_repl_bin>;IBEX_PLUGIN_DIR=${IBEX_PLUGIN_OUTPUT_DIR};ADBC_DRIVER_SQLITE=${ADBC_DRIVER_SQLITE_LIBRARY}")
    endif()
endif()

# The examples/parquet_folder walkthrough, checked against its expected summary.
if(TARGET ibex_repl_bin AND TARGET ibex_parquet AND TARGET ibex_csv_plugin AND NOT WIN32)
    add_test(NAME parquet:folder_demo
        COMMAND bash "${PROJECT_SOURCE_DIR}/examples/parquet_folder/run.sh")
    set_tests_properties(parquet:folder_demo PROPERTIES
        ENVIRONMENT "IBEX_BIN=$<TARGET_FILE:ibex_repl_bin>;IBEX_PLUGIN_DIR=${IBEX_PLUGIN_OUTPUT_DIR}")
endif()

if(TARGET ibex_eval_bin AND TARGET ibex_compile_bin AND NOT WIN32)
    # Row-local scalar externs for the parity effect cases: the interpreter loads
    # this plugin, a transpiled program includes the same header.
    add_library(ibex_parity_scalar_plugin MODULE parity/plugins/parity_scalar.cpp)
    set_target_properties(ibex_parity_scalar_plugin PROPERTIES
        OUTPUT_NAME parity_scalar
        PREFIX ""
        LIBRARY_OUTPUT_DIRECTORY "${IBEX_PLUGIN_OUTPUT_DIR}"
    )
    target_include_directories(ibex_parity_scalar_plugin PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/parity/plugins")
    target_link_libraries(ibex_parity_scalar_plugin PRIVATE Ibex::runtime Ibex::CompilerOptions)
    if(TARGET Ibex::Sanitizers)
        target_link_libraries(ibex_parity_scalar_plugin PRIVATE Ibex::Sanitizers)
    endif()

    set(_parity_cxxflags "")
    set(_parity_ldflags "")
    if(CMAKE_BUILD_TYPE STREQUAL "Debug")
        set(_parity_cxxflags
            "-fsanitize=address,undefined -fno-sanitize-recover=undefined -fno-omit-frame-pointer")
        set(_parity_ldflags "-fsanitize=address,undefined")
    endif()
    add_test(
        NAME ibex_parity_interpreter_vs_transpiled
        COMMAND "${CMAKE_COMMAND}" -E env
            "BUILD_DIR=${PROJECT_BINARY_DIR}"
            "CXX=${CMAKE_CXX_COMPILER}"
            "PARITY_CXXFLAGS=${_parity_cxxflags}"
            "PARITY_LDFLAGS=${_parity_ldflags}"
            "${PROJECT_SOURCE_DIR}/tests/parity/run_parity.sh"
    )
    # This test builds and runs both the interpreter and every transpiled case
    # from scratch (~5 min), unlike the Catch2 tests it runs alongside, which
    # finish in seconds. Label it so the fast inner loop can skip it
    # (`ctest -LE slow`) while CI's Release legs and pre-push runs still include
    # it via a plain `ctest`.
    set_tests_properties(ibex_parity_interpreter_vs_transpiled PROPERTIES LABELS "slow")
    # Every deferred panic is raised by a collector, never by an operator that
    # collects it itself (`operator_panic` aborts under IBEX_POISON_STRICT):
    # over the parity corpus with and without plan rewrites (seconds), and
    # over the poison unit tests but those that call the non-carrying
    # evaluator directly ([collects]).
    add_test(
        NAME ibex_poison_strict_parity_cases
        COMMAND "${CMAKE_COMMAND}" -E env
            "BUILD_DIR=${PROJECT_BINARY_DIR}"
            "${PROJECT_SOURCE_DIR}/tests/parity/run_poison_strict.sh"
    )
    add_test(NAME ibex_poison_strict_unit COMMAND ibex_tests "[poison]~[collects]")
    set_tests_properties(ibex_poison_strict_unit PROPERTIES ENVIRONMENT "IBEX_POISON_STRICT=1")
endif()
