// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>

#include <set>
#include <string>
#include <utility>
#include <vector>

namespace ibex::ir {

namespace {

/// The columns of a node's output that may hold poison: those its consumers
/// carry it through without reading. Either every column except `names`, or
/// only `names`, since a node does not know its own column list here.
struct Allowed {
    bool all_except = false;
    std::set<std::string> names;

    [[nodiscard]] static auto everything() -> Allowed { return {.all_except = true, .names = {}}; }
    [[nodiscard]] static auto nothing() -> Allowed { return {.all_except = false, .names = {}}; }

    [[nodiscard]] auto allows(const std::string& name) const -> bool {
        return all_except != names.contains(name);
    }
    /// Remove `name`: a consumer reads it.
    void forbid(const std::string& name) {
        if (all_except) {
            names.insert(name);
        } else {
            names.erase(name);
        }
    }
    /// Add `name`: no consumer reads it (dropped or overwritten).
    void permit(const std::string& name) {
        if (all_except) {
            names.erase(name);
        } else {
            names.insert(name);
        }
    }
};

void forbid_reads(const Expr& expr, Allowed& allowed) {
    std::vector<ColumnRef> refs;
    collect_expr_columns(expr, refs);
    for (const auto& ref : refs) {
        if (!ref.lexical) {
            allowed.forbid(ref.name);
        }
    }
}

void mark(Node& node, const Allowed& allowed) {
    Allowed below = Allowed::nothing();
    switch (node.kind()) {
        case NodeKind::Project: {
            // A dropped column is never read; a kept one is allowed if the
            // consumers above allow it.
            const auto& project = static_cast<const ProjectNode&>(node);
            below = Allowed::everything();
            for (const auto& column : project.columns()) {
                if (!allowed.allows(column.name)) {
                    below.forbid(column.name);
                }
            }
            break;
        }
        case NodeKind::Rename: {
            const auto& rename = static_cast<const RenameNode&>(node);
            below = allowed;
            for (const auto& spec : rename.renames()) {
                below.permit(spec.new_name);  // overwritten by the rename
            }
            for (const auto& spec : rename.renames()) {
                if (allowed.allows(spec.new_name)) {
                    below.permit(spec.old_name);
                } else {
                    below.forbid(spec.old_name);
                }
            }
            break;
        }
        case NodeKind::Filter: {
            below = allowed;
            forbid_reads(static_cast<const FilterNode&>(node).predicate(), below);
            break;
        }
        case NodeKind::Update: {
            auto& update = static_cast<UpdateNode&>(node);
            if (!update.group_by().empty() || !update.tuple_fields().empty()) {
                break;  // grouped and tuple updates do not carry poison yet
            }
            // A field is read by the fields beside it and by the guard; a
            // guarded field's old values are kept where the guard is false.
            Allowed reads = Allowed::everything();
            for (const auto& field : update.fields()) {
                forbid_reads(field.expr, reads);
            }
            if (const auto* guard = update.guard()) {
                forbid_reads(*guard, reads);
            }
            for (auto& field : update.mutable_fields()) {
                field.carry_poison = allowed.allows(field.alias) && reads.allows(field.alias) &&
                                     contains_panic(field.expr);
            }
            below = allowed;
            if (update.guard() == nullptr) {
                for (const auto& field : update.fields()) {
                    below.permit(field.alias);  // overwritten, so never read
                }
            }
            for (const auto& field : update.fields()) {
                forbid_reads(field.expr, below);
            }
            if (const auto* guard = update.guard()) {
                forbid_reads(*guard, below);
            }
            break;
        }
        default:
            // Every other operator reads, moves or regroups rows in ways that
            // do not carry poison yet: nothing below it may hold poison.
            return;
    }
    for (auto& child : node.mutable_children()) {
        if (child != nullptr) {
            mark(*child, below);
        }
    }
}

}  // namespace

void mark_poison_carrying(Node& root) {
    mark(root, Allowed::everything());
}

}  // namespace ibex::ir
