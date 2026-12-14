// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/parser/scalar_bindings.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison_inject.hpp>
#include <ibex/runtime/table_compare.hpp>

#include <cstddef>
#include <cstdlib>
#include <exception>
#include <expected>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <optional>
#include <string>
#include <utility>

ibex::runtime::Table ibex_generated_execute();

namespace {

using Run = std::expected<ibex::runtime::Table, std::string>;

auto run_transpiled() -> Run {
    try {
        return ibex_generated_execute();
    } catch (const std::exception& error) {
        return std::unexpected(std::string(error.what()));
    }
}

/// `table` with each all-valid bitmap dropped: a substitution can change
/// which kernel built a column, and so whether it carries a bitmap with no
/// null in it, without changing a value.
auto without_empty_bitmaps(ibex::runtime::Table table) -> ibex::runtime::Table {
    for (auto& entry : table.columns) {
        if (!entry.validity.has_value() || entry.validity.poisoned()) {
            continue;
        }
        const auto& bits = *entry.validity;
        bool any_null = false;
        for (std::size_t i = 0; i < bits.size() && !any_null; ++i) {
            any_null = !bits[i];
        }
        if (!any_null) {
            entry.validity = std::nullopt;
        }
    }
    return table;
}

/// The interpreted and transpiled results compared. They run the same plan,
/// so they must match to the bitmap -- unless the transpiled program was
/// compiled without the plan rewrites (`PARITY_NO_REWRITES=1` sets
/// `IBEX_PARITY_VALUES_ONLY`): another plan may build a column with a kernel
/// that keeps an all-valid bitmap, so then only the values are compared.
auto compare_results(const ibex::runtime::Table& expected, const ibex::runtime::Table& actual)
    -> std::optional<ibex::runtime::TableMismatch> {
    static const bool values_only = std::getenv("IBEX_PARITY_VALUES_ONLY") != nullptr;
    if (values_only) {
        return ibex::runtime::compare_tables(without_empty_bitmaps(expected),
                                             without_empty_bitmaps(actual));
    }
    return ibex::runtime::compare_tables(expected, actual);
}

/// Poison injection (`@inject <seed,scope>...`, SPEC.md 7.1
/// "Testing"): with the case's literals poisoned, the interpreter and the
/// transpiled program must agree, failing on the same injected panic or
/// giving the same table; and a table they give must not depend on the
/// poisoned cells, so it must equal the case's result with those cells
/// left as they were, nulled, or given other values.
auto check_injection(const std::string& spec, const std::function<Run()>& interpret, int& collected)
    -> bool {
    using ibex::runtime::PoisonInjection;
    auto injection = ibex::runtime::parse_poison_injection(spec);
    if (!injection.has_value()) {
        std::cerr << "bad injection '" << spec << "'\n";
        return false;
    }
    const auto with = [&](std::optional<PoisonInjection> active, const auto& run) {
        ibex::runtime::set_poison_injection(active);
        return run();
    };
    injection->mode = PoisonInjection::Mode::Poison;
    const Run poisoned = with(injection, interpret);
    const Run transpiled = with(injection, run_transpiled);
    const std::string where = "[" + spec + "] ";
    if (!poisoned) {
        // The panic itself, without what a caller prefixed it with (a scalar
        // `let` names itself).
        const auto at = poisoned.error().find("panic: injected");
        if (at == std::string::npos) {
            std::cerr << where
                      << "interpreter: failed other than on an injected panic: " << poisoned.error()
                      << '\n';
            return false;
        }
        if (transpiled) {
            std::cerr << where << "transpiled: succeeded where the interpreter collected "
                      << poisoned.error() << '\n';
            return false;
        }
        // Across plans (`IBEX_PARITY_ANY_PANIC`, set by PARITY_NO_REWRITES)
        // only failing matters: when several poisoned values could fail the
        // query, which one is reported may depend on where the plan collects.
        static const bool any_panic = std::getenv("IBEX_PARITY_ANY_PANIC") != nullptr;
        if (any_panic ? !transpiled.error().contains("panic: ")
                      : !transpiled.error().contains(poisoned.error().substr(at))) {
            std::cerr << where << "transpiled: collected '" << transpiled.error()
                      << "', the interpreter '" << poisoned.error() << "'\n";
            return false;
        }
        ++collected;
        return true;
    }
    if (!transpiled) {
        std::cerr << where << "transpiled: failed (" << transpiled.error()
                  << ") where the interpreter succeeded\n";
        return false;
    }
    if (auto mismatch = compare_results(*poisoned, *transpiled)) {
        std::cerr << where << "transpiled differs: " << mismatch->message() << '\n';
        return false;
    }
    const auto substituted = [&](std::optional<PoisonInjection> active, const char* what) {
        const Run run = with(active, interpret);
        if (!run) {
            std::cerr << where << "with the poisoned cells " << what
                      << ", the interpreter failed: " << run.error() << '\n';
            return false;
        }
        if (auto mismatch = ibex::runtime::compare_tables(without_empty_bitmaps(*poisoned),
                                                          without_empty_bitmaps(*run))) {
            std::cerr << where << "the result depends on the poisoned cells (" << what
                      << "): " << mismatch->message() << '\n';
            return false;
        }
        return true;
    };
    auto nulled = *injection;
    nulled.mode = PoisonInjection::Mode::Null;
    auto valued = *injection;
    valued.mode = PoisonInjection::Mode::Value;
    return substituted(std::nullopt, "left as they were") && substituted(nulled, "nulled") &&
           substituted(valued, "given other values");
}

}  // namespace

// With a second argument, the case must fail: the interpreter and the
// transpiled program must both report an error containing that text (a
// `<name>.fails` marker, see cases/README.md). `@inject <seed,scope>...`
// instead runs the poison-injection checks (`check_injection`).
auto main(int argc, char* const* argv) -> int {
    const bool inject = argc >= 4 && std::string(argv[2]) == "@inject";
    if (argc != 2 && argc != 3 && !inject)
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
    // A scalar `let` that fails (`default = panic(..)`) is the run's error,
    // which a `.fails` case expects.
    auto materialized = ibex::runtime::materialize_deferred_scalar_bindings(
        scalar_bindings->deferred, {}, scalars, nullptr);
    if (!materialized && expected_error.empty()) {
        std::cerr << materialized.error() << '\n';
        return 1;
    }
    if (inject) {
        // The scalar `let`s read the literals too: evaluated again under
        // each injection, as the transpiled program evaluates them.
        const auto interpret = [&]() -> Run {
            ibex::runtime::ScalarRegistry injected_scalars;
            if (auto ok = ibex::runtime::materialize_deferred_scalar_bindings(
                    scalar_bindings->deferred, {}, injected_scalars, nullptr);
                !ok) {
                return std::unexpected(ok.error());
            }
            return ibex::runtime::interpret(**lowered, {}, &injected_scalars);
        };
        bool ok = true;
        int collected = 0;
        for (int i = 3; i < argc; ++i) {
            ok = check_injection(argv[i], interpret, collected) && ok;
        }
        // How many runs reached the substitution checks, for the log.
        std::cout << "injected " << (argc - 3) << " ways, " << collected << " collected\n";
        return ok ? 0 : 1;
    }
    auto interpreted = materialized ? ibex::runtime::interpret(**lowered, {}, &scalars)
                                    : Run{std::unexpected(materialized.error())};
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
    const Run transpiled = run_transpiled();
    if (!transpiled) {
        std::cerr << "transpiled: failed (" << transpiled.error()
                  << ") where the interpreter succeeded\n";
        return 1;
    }
    if (auto mismatch = compare_results(*interpreted, *transpiled)) {
        std::cerr << mismatch->message() << '\n';
        return 1;
    }
    return 0;
}
