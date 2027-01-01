# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# Dependencies.cmake — External dependencies via FetchContent

include(FetchContent)
include(${CMAKE_CURRENT_LIST_DIR}/QuietThirdParty.cmake)

# Every dependency below is pinned to a fixed GIT_TAG, so once it has been
# populated into _deps/ once, there is nothing new to fetch. Without this,
# FetchContent still does a git update check (a network round-trip per
# dependency) on *every* CMake configure/reconfigure — including the
# reconfigure Ninja triggers automatically whenever a CMakeLists.txt changes
# mid-build — which is most of what makes reconfigures feel slow. A user
# override on the command line/cache still wins, since this only seeds the
# cache entry rather than forcing it.
set(FETCHCONTENT_UPDATES_DISCONNECTED ON CACHE BOOL
    "Skip FetchContent update checks for already-populated dependencies")

function(ibex_mark_target_system_headers target_name)
    if(NOT TARGET "${target_name}")
        return()
    endif()

    get_target_property(_ibex_aliased_target "${target_name}" ALIASED_TARGET)
    if(_ibex_aliased_target AND NOT _ibex_aliased_target STREQUAL "_ibex_aliased_target-NOTFOUND")
        set(target_name "${_ibex_aliased_target}")
    endif()

    set_property(TARGET "${target_name}" PROPERTY SYSTEM ON)
endfunction()

function(ibex_silence_external_target target_name)
    if(NOT TARGET "${target_name}")
        return()
    endif()

    get_target_property(_ibex_aliased_target "${target_name}" ALIASED_TARGET)
    if(_ibex_aliased_target AND NOT _ibex_aliased_target STREQUAL "_ibex_aliased_target-NOTFOUND")
        set(target_name "${_ibex_aliased_target}")
    endif()

    ibex_mark_target_system_headers("${target_name}")

    get_target_property(_ibex_target_type "${target_name}" TYPE)
    if(_ibex_target_type AND NOT _ibex_target_type STREQUAL "INTERFACE_LIBRARY")
        target_compile_options("${target_name}" PRIVATE
            $<$<AND:$<COMPILE_LANGUAGE:C>,$<NOT:$<CXX_COMPILER_ID:MSVC>>>:-w>
            $<$<AND:$<COMPILE_LANGUAGE:CXX>,$<NOT:$<CXX_COMPILER_ID:MSVC>>>:-w>
        )
        # On MSVC, don't add /w — the SYSTEM property already suppresses
        # warnings in consuming targets' includes, and silencing the library's
        # own compilation isn't worth fighting the D9025 warning from the VS
        # generator's default WarningLevel.
    endif()
endfunction()

ibex_begin_third_party()

if(NOT IBEX_MINIMAL_RUNTIME)
    # CLI11 — command-line parsing
    FetchContent_Declare(
        CLI11
        GIT_REPOSITORY https://github.com/CLIUtils/CLI11.git
        GIT_TAG        v2.4.2
        GIT_SHALLOW    TRUE
    )
    FetchContent_MakeAvailable(CLI11)
    ibex_silence_external_target(CLI11)
endif()

# Match the RE2 pin in our Arrow release. This standalone version also works
# in the minimal runtime and Emscripten builds, independently of Arrow.
FetchContent_Declare(ibex_re2
    URL https://codeload.github.com/google/re2/tar.gz/refs/tags/2022-06-01
    URL_HASH SHA256=f89c61410a072e5cbcf8c27e3a778da7d6fd2f2b5b1445cd4f4508bee946ab0f)
set(RE2_BUILD_TESTING OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(ibex_re2)
set_target_properties(re2 PROPERTIES POSITION_INDEPENDENT_CODE ON CXX_VISIBILITY_PRESET hidden)
ibex_silence_external_target(re2)
install(FILES "${ibex_re2_SOURCE_DIR}/LICENSE" DESTINATION share/licenses/ibex RENAME RE2-LICENSE)

# libdeflate — reads gzip files (MIT). Its objects go into the runtime library, as
# those of RE2 do, so that compiled scripts, plugins and R need no further library.
FetchContent_Declare(ibex_libdeflate
    URL https://github.com/ebiggers/libdeflate/releases/download/v1.27/libdeflate-1.27.tar.gz
    URL_HASH SHA256=fd87458fadf2cbac51d66762c81f41ed7c7a2bb42047f3c4e6cb74675bae9c72)
set(LIBDEFLATE_BUILD_STATIC_LIB ON CACHE BOOL "" FORCE)
set(LIBDEFLATE_BUILD_SHARED_LIB OFF CACHE BOOL "" FORCE)
set(LIBDEFLATE_BUILD_GZIP OFF CACHE BOOL "" FORCE)
set(LIBDEFLATE_COMPRESSION_SUPPORT OFF CACHE BOOL "" FORCE)
set(LIBDEFLATE_ZLIB_SUPPORT OFF CACHE BOOL "" FORCE)
set(LIBDEFLATE_INSTALL OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(ibex_libdeflate)
set_target_properties(libdeflate_static PROPERTIES POSITION_INDEPENDENT_CODE ON)
ibex_silence_external_target(libdeflate_static)
install(FILES "${ibex_libdeflate_SOURCE_DIR}/COPYING"
    DESTINATION share/licenses/ibex RENAME LIBDEFLATE-LICENSE)

# robin-hood-hashing — fast open-addressing hash map (header-only)
FetchContent_Declare(
    robin_hood
    GIT_REPOSITORY https://github.com/martinus/robin-hood-hashing.git
    GIT_TAG        3.11.5
    GIT_SHALLOW    TRUE
)
FetchContent_MakeAvailable(robin_hood)
ibex_mark_target_system_headers(robin_hood::robin_hood)

# pdqsort — pattern-defeating quicksort, a single-header drop-in for std::sort
# (MIT). Used for comparison-sort fallbacks where our comparators break ties by
# row index, so the unstable order is still total/deterministic. No CMakeLists in
# the upstream repo, so we expose it as an INTERFACE target ourselves.
FetchContent_Declare(
    pdqsort
    GIT_REPOSITORY https://github.com/orlp/pdqsort.git
    GIT_TAG        b1ef26a55cdb60d236a5cb199c4234c704f46726
)
FetchContent_MakeAvailable(pdqsort)
if(NOT TARGET pdqsort)
    add_library(pdqsort INTERFACE)
    target_include_directories(pdqsort SYSTEM INTERFACE ${pdqsort_SOURCE_DIR})
endif()

if(NOT IBEX_MINIMAL_RUNTIME OR IBEX_MINIMAL_WITH_CSV)
    # fast_float — drop-in std::from_chars replacement for floats (Apache 2.0).
    # Much faster than libstdc++'s from_chars<double> on hot CSV ingest paths.
    FetchContent_Declare(
        fast_float
        GIT_REPOSITORY https://github.com/fastfloat/fast_float.git
        GIT_TAG        v6.1.6
        GIT_SHALLOW    TRUE
    )
    set(FASTFLOAT_TEST OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(fast_float)
    ibex_mark_target_system_headers(fast_float)
endif()

if(NOT IBEX_MINIMAL_RUNTIME)
    # nlohmann/json — header-only JSON library (MIT)
    FetchContent_Declare(
        nlohmann_json
        GIT_REPOSITORY https://github.com/nlohmann/json.git
        GIT_TAG        v3.11.3
        GIT_SHALLOW    TRUE
    )
    set(JSON_BuildTests OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(nlohmann_json)
    ibex_mark_target_system_headers(nlohmann_json::nlohmann_json)
endif()

# Catch2 — testing framework (only when tests enabled)
if(IBEX_BUILD_TESTS)
    FetchContent_Declare(
        Catch2
        GIT_REPOSITORY https://github.com/catchorg/Catch2.git
        GIT_TAG        v3.7.1
        GIT_SHALLOW    TRUE
    )
    FetchContent_MakeAvailable(Catch2)
    ibex_silence_external_target(Catch2)
    ibex_silence_external_target(Catch2WithMain)
    list(APPEND CMAKE_MODULE_PATH "${Catch2_SOURCE_DIR}/extras")
endif()

ibex_end_third_party()
