// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

// Passes over a whole lowered script. Each plan of a `ScriptPlan` runs on its
// own, so what one plan needs from another -- the columns a shared binding's
// readers use, the poison a binding's table may hold -- is only visible here.
// The batch executor and `ibex_compile` run the same ones.

#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/lower.hpp>

#include <span>

namespace ibex::parser {

/// Put a projection to the columns `script`'s other plans read on top of each
/// shared binding, where that set and the binding's schema are both known. Its
/// plan would otherwise be evaluated as if every column were wanted.
///
/// `scalar_reads` are the scalars that read the bindings from outside the
/// script's plans (`ScalarBindingSet`, when its reads scan them). `schemas` describes the
/// sources the bindings read.
void narrow_shared_bindings(ScriptPlan& script, ir::SourceSchemas schemas,
                            std::span<ir::DeferredScalarBinding* const> scalar_reads = {});

/// Mark every plan of `script`, and of `scalar_reads`, for the poison it carries
/// (`ir::mark_poison_carrying`): a binding holds its table's poison, and each
/// plan that scans it collects only what it reaches. `sources` is what the
/// program's own sources may hold.
void mark_script_poison(ScriptPlan& script,
                        std::span<ir::DeferredScalarBinding* const> scalar_reads = {},
                        ir::SourcePoison sources = {});

}  // namespace ibex::parser
