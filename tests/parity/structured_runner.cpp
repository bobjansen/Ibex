// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/poison_carrying.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/parser/scalar_bindings.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison_inject.hpp>
#include <ibex/runtime/rng.hpp>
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
#include <set>
#include <string>
#include <utility>

ibex::runtime::Table ibex_generated_execute();

namespace {

using Run = std::expected<ibex::runtime::Table, std::string>;

/// Every run of the case, on either side and under any injection or pass,
/// draws the same random numbers: the sides share this thread's stream, so
/// without a reseed the second run would draw after the first, and an
/// injected cell its draws select would differ between them.
void fresh_draws() {
    ibex::runtime::reseed(0x1bec5);
}

auto run_transpiled() -> Run {
    fresh_draws();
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
/// so they must match to the bitmap -- unless one side ran without the plan
/// rewrites (`run_parity.sh` then sets `IBEX_PARITY_VALUES_ONLY`): another
/// plan may build a column with a kernel that keeps an all-valid bitmap, so
/// then only the values are compared.
/// Set when the program computes a table once that this runner's single plan
/// evaluates at each reader: the values must agree, but whether a column without
/// nulls still has a bitmap depends on the operators it went through.
bool plans_differ = false;

auto compare_results(const ibex::runtime::Table& expected, const ibex::runtime::Table& actual)
    -> std::optional<ibex::runtime::TableMismatch> {
    static const bool values_only = std::getenv("IBEX_PARITY_VALUES_ONLY") != nullptr;
    if (values_only || plans_differ) {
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
        fresh_draws();
        return run();
    };
    injection->mode = PoisonInjection::Mode::Poison;
    const Run poisoned = with(injection, interpret);
    const Run transpiled = with(injection, run_transpiled);
    const std::string where = "[" + spec + "] ";
    if (!poisoned) {
        // The panic itself, without what a caller prefixed it with (a scalar
        // `let` names itself). Usually an injected one, but it may be one of
        // the case's own: a poisoned cell can leave undecided a row that
        // carries the case's own poison (a filter on an injected key under a
        // key the case poisons), and either panic may then be collected.
        const auto at = poisoned.error().find("panic: ");
        if (at == std::string::npos) {
            std::cerr << where << "interpreter: failed other than on a panic: " << poisoned.error()
                      << '\n';
            return false;
        }
        if (transpiled) {
            std::cerr << where << "transpiled: succeeded where the interpreter collected "
                      << poisoned.error() << '\n';
            return false;
        }
        // Across plans (`IBEX_PARITY_ANY_PANIC`, set when the sides' rewrites differ)
        // only failing matters: when several poisoned values could fail the
        // query, which one is reported may depend on where the plan collects.
        static const bool any_panic = std::getenv("IBEX_PARITY_ANY_PANIC") != nullptr;
        if (any_panic || plans_differ ? !transpiled.error().contains("panic: ")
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

/// The table an expected-result program (`<name>.expected`) evaluates to:
/// a `Table { }` literal written by hand, so that it does not come from
/// either side under test.
auto evaluate_expected(const char* path) -> Run {
    std::ifstream input(path);
    const std::string source{std::istreambuf_iterator<char>{input}, {}};
    auto parsed = ibex::parser::parse(source);
    if (!parsed) {
        return std::unexpected(parsed.error().message);
    }
    auto lowered = ibex::parser::lower(*parsed);
    if (!lowered) {
        return std::unexpected(lowered.error().message);
    }
    return ibex::runtime::interpret(**lowered, {});
}

}  // namespace

// With a second argument, the case must fail: the interpreter and the
// transpiled program must both report an error containing that text (a
// `<name>.fails` marker, see cases/README.md). `@expected <path>` instead
// names the table the case must give (a `<name>.expected` file).
// `@inject <seed,scope>...` runs the poison-injection checks
// (`check_injection`).
auto main(int argc, char* const* argv) -> int {
    const bool inject = argc >= 4 && std::string(argv[2]) == "@inject";
    const bool expect = argc == 4 && std::string(argv[2]) == "@expected";
    if (argc != 2 && argc != 3 && !inject && !expect)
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
    const std::set<std::string> repeatable;
    if (const auto script = ibex::parser::lower_script(*parsed, {}, {}, false, {}, &repeatable);
        script.has_value()) {
        plans_differ = !script->shared_bindings.empty();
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
    fresh_draws();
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
    if (expect) {
        // The sides agree, so one comparison covers both. A literal and a
        // kernel may differ in keeping an all-valid bitmap.
        const Run expected = evaluate_expected(argv[3]);
        if (!expected) {
            std::cerr << "expected result: " << expected.error() << '\n';
            return 1;
        }
        if (auto mismatch = ibex::runtime::compare_tables(without_empty_bitmaps(*expected),
                                                          without_empty_bitmaps(*interpreted))) {
            std::cerr << "differs from the expected result: " << mismatch->message() << '\n';
            return 1;
        }
    }
    return 0;
}
