# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

# CompilerOptions.cmake — Shared compiler configuration for Ibex targets

add_library(ibex_compiler_options INTERFACE)
add_library(Ibex::CompilerOptions ALIAS ibex_compiler_options)

target_compile_features(ibex_compiler_options INTERFACE cxx_std_23)

# Older upstream Clang + libstdc++ combinations can reject <expected> unless
# __cpp_concepts is forced to 202002L. AppleClang/libc++ should not use this
# workaround because the builtin macro can remain at 201907L even when
# std::expected is available, which turns the workaround into a hard
# macro-redefinition error under -Werror.
include(CheckCXXSourceCompiles)

if(CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
    set(_ibex_saved_required_flags "${CMAKE_REQUIRED_FLAGS}")
    string(APPEND CMAKE_REQUIRED_FLAGS " -std=c++23")
    check_cxx_source_compiles(
        "
        #include <expected>
        int main() {
            std::expected<int, int> x = 1;
            return *x;
        }
        "
        IBEX_TOOLCHAIN_HAS_WORKING_STD_EXPECTED
    )
    set(CMAKE_REQUIRED_FLAGS "${_ibex_saved_required_flags}")

    if(NOT IBEX_TOOLCHAIN_HAS_WORKING_STD_EXPECTED)
        message(STATUS "Ibex: enabling __cpp_concepts workaround for std::expected")
        # Force-defining __cpp_concepts redefines a compiler builtin, which warns
        # (-Wbuiltin-macro-redefined) and is fatal under -Werror — even when a
        # newer Clang already defines it to the same 202002L value. Suppress just
        # that warning so the workaround can coexist with -Werror.
        target_compile_options(ibex_compiler_options
            INTERFACE
                -D__cpp_concepts=202002L
                -Wno-builtin-macro-redefined
        )
    endif()
endif()

target_compile_options(ibex_compiler_options
    INTERFACE
        $<$<CXX_COMPILER_ID:Clang,AppleClang,GNU>:
            -Wall
            -Wextra
            -Wpedantic
            -Wconversion
            -Wshadow
            -Wnon-virtual-dtor
            -Wold-style-cast
            -Wcast-align
            -Wunused
            -Woverloaded-virtual
            -Wnull-dereference
            -Wformat=2
        >
        $<$<CXX_COMPILER_ID:Clang,AppleClang>:-Wno-deprecated-builtins>
        # GCC 13 at -O3 reports moving a Table into an ExternValue
        # (std::variant<Table, ..., shared_ptr<Resource>>) as a maybe-uninitialized
        # shared_ptr in the variant's destructor: a false positive in the STL, like
        # the null dereference above. Clang's -Wuninitialized and the sanitizer
        # builds still check real uninitialized reads.
        $<$<CXX_COMPILER_ID:GNU>:-Wno-null-dereference>
        $<$<CXX_COMPILER_ID:GNU>:-Wno-maybe-uninitialized>
        $<$<CXX_COMPILER_ID:MSVC>:
            /W4
            /permissive-
            /utf-8
            /Zc:__cplusplus
            /EHsc
            /wd4189
            /wd4324
            /wd4702
            /D_CRT_SECURE_NO_WARNINGS
        >
)

if(IBEX_WARNINGS_AS_ERRORS)
    target_compile_options(ibex_compiler_options
        INTERFACE
            $<$<CXX_COMPILER_ID:Clang,AppleClang,GNU>:-Werror>
            $<$<CXX_COMPILER_ID:MSVC>:/WX>
    )
endif()

# Release optimizations
target_compile_options(ibex_compiler_options
    INTERFACE
        $<$<AND:$<CONFIG:Release>,$<NOT:$<CXX_COMPILER_ID:MSVC>>>:-O3 -DNDEBUG>
        $<$<AND:$<CONFIG:Debug>,$<NOT:$<CXX_COMPILER_ID:MSVC>>>:-O0 -g>
        $<$<AND:$<CONFIG:Release>,$<CXX_COMPILER_ID:MSVC>>:/O2 /DNDEBUG>
        $<$<AND:$<CONFIG:Debug>,$<CXX_COMPILER_ID:MSVC>>:/Od /Zi>
)

# Optional -march=native
if(IBEX_ENABLE_MARCH_NATIVE)
    target_compile_options(ibex_compiler_options
        INTERFACE
            $<$<AND:$<CONFIG:Release>,$<NOT:$<CXX_COMPILER_ID:MSVC>>>:-march=native>
    )
endif()

# Optional LTO
if(IBEX_ENABLE_LTO)
    include(CheckIPOSupported)
    check_ipo_supported(RESULT lto_supported OUTPUT lto_error)
    if(lto_supported)
        set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_RELEASE ON)
        message(STATUS "Ibex: LTO enabled for Release builds")
    else()
        message(WARNING "Ibex: LTO not supported — ${lto_error}")
    endif()
endif()
