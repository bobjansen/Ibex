// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/canonicalize.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/optimizer.hpp>
#include <ibex/ir/pending_order.hpp>

#include <algorithm>
#include <cstdlib>
#include <memory>
#include <robin_hood.h>
#include <string>
#include <string_view>
#include <utility>

namespace ibex::ir {

namespace {

auto has_effect(EffectMask mask, EffectMask bit) -> bool {
    return (mask & bit) != 0;
}

auto has_non_io_effects(EffectMask mask) -> bool {
    return has_effect(mask, kEffNondet) || has_effect(mask, kEffState) ||
           has_effect(mask, kEffBlocking) || has_effect(mask, kEffMayFail);
}

auto resources_overlap(const robin_hood::unordered_set<std::string>& lhs,
                       const robin_hood::unordered_set<std::string>& rhs) -> bool {
    if (lhs.empty() || rhs.empty()) {
        return false;
    }
    if (lhs.size() < rhs.size()) {
        return std::ranges::any_of(lhs, [&rhs](const auto& value) { return rhs.contains(value); });
    }
    return std::ranges::any_of(rhs, [&lhs](const auto& value) { return lhs.contains(value); });
}

auto io_conflict(const EffectSummary& read_side, const EffectSummary& write_side) -> bool {
    if (!has_effect(read_side.mask, kEffIoRead) || !has_effect(write_side.mask, kEffIoWrite)) {
        return false;
    }
    if (read_side.io_read_unscoped || write_side.io_write_unscoped) {
        return true;
    }
    return resources_overlap(read_side.io_read_resources, write_side.io_write_resources);
}

auto write_conflict(const EffectSummary& lhs, const EffectSummary& rhs) -> bool {
    if (!has_effect(lhs.mask, kEffIoWrite) || !has_effect(rhs.mask, kEffIoWrite)) {
        return false;
    }
    if (lhs.io_write_unscoped || rhs.io_write_unscoped) {
        return true;
    }
    return resources_overlap(lhs.io_write_resources, rhs.io_write_resources);
}

class DeadPurePreamblePass final : public OptimizationPass {
   public:
    auto run(NodePtr root, const OptimizationContext& context, OptimizationStats& stats) const
        -> NodePtr override {
        if (!root || root->kind() != NodeKind::Program) {
            return root;
        }

        auto* program = dynamic_cast<ProgramNode*>(root.get());
        if (program == nullptr) {
            return root;
        }

        auto& preamble = program->mutable_preamble();
        preamble.erase(
            std::ranges::remove_if(preamble,
                                   [&](const NodePtr& node) {
                                       if (!node || node->kind() != NodeKind::ExternCall) {
                                           return false;
                                       }
                                       const auto& call = node_cast<ExternCallNode>(*node);
                                       const auto it = context.callee_summaries.find(call.callee());
                                       const auto& summary = it != context.callee_summaries.end()
                                                                 ? it->second
                                                                 : context.unknown_callee;
                                       if (!is_elidable(summary.effects)) {
                                           return false;
                                       }
                                       ++stats.removed_dead_preamble_calls;
                                       return true;
                                   })
                .begin(),
            preamble.end());

        if (preamble.empty() && program->mutable_main_node()) {
            return std::move(program->mutable_main_node());
        }
        return root;
    }
};

/// Runs last: canonicalize relocates `order` (above a filter, above a
/// key-preserving projection), so the join-under-order shape this looks for is
/// only final once those rewrites have settled.
class PendingOrderPass final : public OptimizationPass {
   public:
    auto run(NodePtr root, const OptimizationContext& /*context*/,
             OptimizationStats& /*stats*/) const -> NodePtr override {
        if (root != nullptr) {
            annotate_pending_orders(*root);
        }
        return root;
    }
};

}  // namespace

auto plan_rewrites_enabled() -> bool {
    const char* value = std::getenv("IBEX_PLAN_REWRITES");
    return value == nullptr || std::string_view(value) != "0";
}

auto is_elidable(const EffectSummary& effects) -> bool {
    return effects.is_pure();
}

auto can_cse(const CallableSummary& callable) -> bool {
    if (!is_elidable(callable.effects)) {
        return false;
    }
    return std::ranges::all_of(callable.arg_modes,
                               [](ArgMode mode) { return mode == ArgMode::Const; });
}

auto is_reorderable(const EffectSummary& lhs, const EffectSummary& rhs) -> bool {
    if (lhs.is_pure() || rhs.is_pure()) {
        // A pure call can be moved around any call that does not depend on
        // temporal effects.
        return !has_non_io_effects(lhs.mask | rhs.mask);
    }
    if (has_non_io_effects(lhs.mask) || has_non_io_effects(rhs.mask)) {
        return false;
    }

    if (write_conflict(lhs, rhs)) {
        return false;
    }
    if (io_conflict(lhs, rhs) || io_conflict(rhs, lhs)) {
        return false;
    }
    return true;
}

void PassManager::add_pass(std::unique_ptr<OptimizationPass> pass) {
    passes_.push_back(std::move(pass));
}

auto PassManager::run(NodePtr root, const OptimizationContext& context,
                      OptimizationStats* stats) const -> NodePtr {
    OptimizationStats local_stats;
    OptimizationStats& active_stats = stats != nullptr ? *stats : local_stats;

    for (const auto& pass : passes_) {
        root = pass->run(std::move(root), context, active_stats);
        if (!root) {
            break;
        }
    }
    return root;
}

auto make_default_pass_manager() -> PassManager {
    PassManager manager;
    manager.add_pass(std::make_unique<DeadPurePreamblePass>());
    manager.add_pass(std::make_unique<CanonicalizePass>());
    // Predicate pushdown: disabled because the implementation doesn't match
    // the actual IR structures generated by the lowerer. Moving it before/after
    // canonicalize doesn't help. The architecture needs rethinking.
    // manager.add_pass(make_predicate_pushdown_pass());
    manager.add_pass(std::make_unique<PendingOrderPass>());
    return manager;
}

auto optimize_plan(NodePtr root, const OptimizationContext& context, OptimizationStats* stats)
    -> NodePtr {
    const auto manager = make_default_pass_manager();
    return manager.run(std::move(root), context, stats);
}

}  // namespace ibex::ir
