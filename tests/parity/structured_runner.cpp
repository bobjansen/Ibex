// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/parser/scalar_bindings.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_compare.hpp>

#include <fstream>
#include <iostream>
#include <exception>
#include <iterator>
#include <string>
#include <utility>

ibex::runtime::Table ibex_generated_execute();

// With a second argument, the case must fail: the interpreter and the
// transpiled program must both report an error containing that text (a
// `<name>.fails` marker, see cases/README.md).
auto main(int argc, char* const* argv) -> int {
    if (argc != 2 && argc != 3)
        return 2;
    const std::string expected_error = argc == 3 ? argv[2] : "";
    std::ifstream input(argv[1]);
    const std::string source{std::istreambuf_iterator<char>{input}, {}};
    auto parsed = ibex::parser::parse(source);
    if (!parsed) {
        std::cerr << parsed.error().message << '\n';
        return 1;
    }
    auto lowered = ibex::parser::lower(*parsed);
    if (!lowered) {
        std::cerr << lowered.error().message << '\n';
        return 1;
    }
    // Scalar `let` bindings are not lowered into IR — reconstruct the registry
    // the same way ibex_compile does so the interpreter reference resolves them.
    auto scalar_bindings = ibex::parser::collect_scalar_binding_set(*parsed);
    if (!scalar_bindings) {
        std::cerr << scalar_bindings.error() << '\n';
        return 1;
    }
    ibex::runtime::ScalarRegistry scalars;
    if (auto ok = ibex::runtime::materialize_deferred_scalar_bindings(scalar_bindings->deferred, {},
                                                                      scalars, nullptr);
        !ok) {
        std::cerr << ok.error() << '\n';
        return 1;
    }
    auto interpreted = ibex::runtime::interpret(**lowered, {}, &scalars);
    if (!expected_error.empty()) {
        if (interpreted) {
            std::cerr << "interpreter: expected an error containing '" << expected_error
                      << "', but the case succeeded\n";
            return 1;
        }
        if (!interpreted.error().contains(expected_error)) {
            std::cerr << "interpreter: expected an error containing '" << expected_error
                      << "', got: " << interpreted.error() << '\n';
            return 1;
        }
        try {
            (void)ibex_generated_execute();
        } catch (const std::exception& error) {
            if (std::string(error.what()).contains(expected_error)) {
                return 0;
            }
            std::cerr << "transpiled: expected an error containing '" << expected_error
                      << "', got: " << error.what() << '\n';
            return 1;
        }
        std::cerr << "transpiled: expected an error containing '" << expected_error
                  << "', but the case succeeded\n";
        return 1;
    }
    if (!interpreted) {
        std::cerr << interpreted.error() << '\n';
        return 1;
    }
    if (auto mismatch = ibex::runtime::compare_tables(*interpreted, ibex_generated_execute())) {
        std::cerr << mismatch->message() << '\n';
        return 1;
    }
    return 0;
}
