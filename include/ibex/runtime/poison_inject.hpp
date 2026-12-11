// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

// Poison injection (plans/total-functions-plan.md, "Testing"): table literals
// poison a seeded sample of their cells, or whole columns, so that every
// parity case exercises the poison paths without a `panic` of its own. The
// same choice of cells can instead be nulled or given other values: a query
// that succeeds with the poison must give the same result under each of
// those substitutions, or a kernel dropped poison it should have collected.

#include <ibex/runtime/interpreter.hpp>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace ibex::runtime {

struct PoisonInjection {
    enum class Scope : std::uint8_t { Cells, Columns };
    /// What a chosen cell becomes: poison (a null and an `injected` panic
    /// site), a plain null, or another value of the column's type.
    enum class Mode : std::uint8_t { Poison, Null, Value };
    std::uint64_t seed = 0;
    Scope scope = Scope::Cells;
    Mode mode = Mode::Poison;
};

/// Parses `<seed>[,cells|columns][,poison|null|value]`.
[[nodiscard]] auto parse_poison_injection(std::string_view text) -> std::optional<PoisonInjection>;

/// The injection in force: set by `set_poison_injection`, else read once
/// from `IBEX_POISON_INJECT`; nullopt when off.
[[nodiscard]] auto poison_injection() -> const std::optional<PoisonInjection>&;
void set_poison_injection(std::optional<PoisonInjection> injection);

/// Applies the injection in force to `column` of a freshly built table
/// literal. Which cells it picks depends only on the seed, the column's name
/// and the row, so the interpreter and a compiled program pick the same.
/// Poison that no consumer carries (`may_carry` false: the literal's
/// `ir::ConstructNode::poison_allowance`) is collected here: the error.
[[nodiscard]] auto inject_source_poison(Table& table, std::string_view column,
                                        bool may_carry) -> std::optional<std::string>;

}  // namespace ibex::runtime
