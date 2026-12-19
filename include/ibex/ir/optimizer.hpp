// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <robin_hood.h>
#include <string>
#include <vector>

namespace ibex::ir {

using EffectMask = std::uint32_t;

constexpr EffectMask kEffIoRead = 1U << 0;
constexpr EffectMask kEffIoWrite = 1U << 1;
constexpr EffectMask kEffNondet = 1U << 2;
constexpr EffectMask kEffState = 1U << 3;
constexpr EffectMask kEffBlocking = 1U << 4;
constexpr EffectMask kEffMayFail = 1U << 5;
constexpr EffectMask kEffAllCore =
    kEffIoRead | kEffIoWrite | kEffNondet | kEffState | kEffBlocking | kEffMayFail;

enum class ArgMode : std::uint8_t {
    Const,
    Mutable,
    Consume,
};

struct EffectSummary {
    EffectMask mask = 0;
    bool io_read_unscoped = false;
    bool io_write_unscoped = false;
    robin_hood::unordered_set<std::string> io_read_resources;
    robin_hood::unordered_set<std::string> io_write_resources;

    [[nodiscard]] auto is_pure() const noexcept -> bool { return mask == 0; }
};

struct CallableSummary {
    EffectSummary effects;
    std::vector<ArgMode> arg_modes;
};

struct OptimizationContext {
    robin_hood::unordered_map<std::string, CallableSummary> callee_summaries;
    CallableSummary unknown_callee = {
        .effects =
            EffectSummary{
                .mask = kEffAllCore,
                .io_read_unscoped = true,
                .io_write_unscoped = true,
                .io_read_resources = {},
                .io_write_resources = {},
            },
        .arg_modes = {},
    };
};

struct OptimizationStats {
    std::size_t removed_dead_preamble_calls = 0;
};

[[nodiscard]] auto is_elidable(const EffectSummary& effects) -> bool;
[[nodiscard]] auto can_cse(const CallableSummary& callable) -> bool;
[[nodiscard]] auto is_reorderable(const EffectSummary& lhs, const EffectSummary& rhs) -> bool;

class OptimizationPass {
   public:
    OptimizationPass() = default;
    OptimizationPass(const OptimizationPass&) = delete;
    OptimizationPass& operator=(const OptimizationPass&) = delete;
    OptimizationPass(OptimizationPass&&) = delete;
    OptimizationPass& operator=(OptimizationPass&&) = delete;
    virtual ~OptimizationPass() = default;
    virtual auto run(NodePtr root, const OptimizationContext& context,
                     OptimizationStats& stats) const -> NodePtr = 0;
};

class PassManager {
   public:
    void add_pass(std::unique_ptr<OptimizationPass> pass);
    [[nodiscard]] auto run(NodePtr root, const OptimizationContext& context,
                           OptimizationStats* stats = nullptr) const -> NodePtr;

   private:
    std::vector<std::unique_ptr<OptimizationPass>> passes_;
};

/// False when the environment sets `IBEX_PLAN_REWRITES=0`: then the rewrites
/// that move a filter, limit or key relative to other operators leave the plan
/// as lowered -- `canonicalize`, filter and semi-join pushdown into joins,
/// inner-to-semi join reduction, probed-key restriction, and functionally
/// dependent group-key reduction. They are optimizations, so a query must have
/// the same outcome (its table, or its failure) either way; the parity suite's
/// `PARITY_NO_REWRITES=1` compiles each case without them to check that. Read
/// on every call, so a test may set it.
[[nodiscard]] auto plan_rewrites_enabled() -> bool;

[[nodiscard]] auto make_default_pass_manager() -> PassManager;
[[nodiscard]] auto optimize_plan(NodePtr root, const OptimizationContext& context,
                                 OptimizationStats* stats = nullptr) -> NodePtr;

}  // namespace ibex::ir
