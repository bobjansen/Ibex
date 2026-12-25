// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/replayable.hpp>
#include <ibex/ir/required_columns.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/script_passes.hpp>

#include <cstddef>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::parser {
namespace {

void collect_names(const std::vector<ir::Expr>& args, std::set<std::string>& names) {
    for (const auto& arg : args) {
        if (const auto* ref = std::get_if<ir::ColumnRef>(&arg.node)) {
            names.insert(ref->name);
        }
    }
}

/// The names passed to extern calls in `node`: one of them may be a binding,
/// whose table the call receives whole.
// NOLINTNEXTLINE(misc-no-recursion)
void collect_call_arguments(const ir::Node& node, std::set<std::string>& names) {
    if (node.kind() == ir::NodeKind::ExternCall) {
        collect_names(ir::node_cast<ir::ExternCallNode>(node).args(), names);
    }
    if (node.kind() == ir::NodeKind::Construct) {
        for (const auto& column : ir::node_cast<ir::ConstructNode>(node).columns()) {
            if (column.expr_node != nullptr) {
                collect_call_arguments(*column.expr_node, names);
            }
        }
    }
    if (node.kind() == ir::NodeKind::Update) {
        for (const auto& field : ir::node_cast<ir::UpdateNode>(node).tuple_fields()) {
            if (field.source != nullptr) {
                collect_call_arguments(*field.source, names);
            }
        }
    }
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            collect_call_arguments(*child, names);
        }
    }
}

}  // namespace

void narrow_shared_bindings(ScriptPlan& script, ir::SourceSchemas schemas,
                            std::span<ir::DeferredScalarBinding* const> scalar_reads) {
    std::vector<ir::SchemaInfo> bound;
    bound.reserve(script.shared_bindings.size());
    for (const auto& shared : script.shared_bindings) {
        bound.push_back(ir::infer_schema(*shared.plan, schemas));
        schemas.insert_or_assign(shared.name, bound.back());
    }

    // The plans outside the bindings, then each binding's own once it is
    // narrowed: last first, so that what a later one no longer reads is not
    // asked of an earlier one.
    std::vector<const ir::Node*> readers;
    std::set<std::string> passed_whole;
    const auto add_reader = [&](const ir::NodePtr& plan) {
        if (plan != nullptr) {
            readers.push_back(plan.get());
            collect_call_arguments(*plan, passed_whole);
        }
    };
    add_reader(script.result);
    add_reader(script.return_call);
    for (const auto& call : script.preamble) {
        add_reader(call);
    }
    for (const auto& sink : script.sinks) {
        add_reader(sink.input);
        collect_names(sink.args, passed_whole);
    }
    for (const auto* scalar : scalar_reads) {
        for (const auto& source : scalar->sources) {
            add_reader(source.plan);
        }
    }

    for (std::size_t i = script.shared_bindings.size(); i-- > 0;) {
        auto& shared = script.shared_bindings[i];
        ir::ColumnDemand demand;
        for (const auto* reader : readers) {
            auto wanted = ir::required_columns(*reader);
            if (const auto it = wanted.find(shared.name); it != wanted.end()) {
                demand.merge(it->second);
            }
        }
        // `required_columns` does not trace a bare name past an aggregate or a
        // projection, so a name it cannot place is asked of every source in
        // sight. That is safe for what it serves (a scan decodes one column too
        // many) but not as a projection list, so only names the binding's own
        // schema proves it has are kept; without a closed schema it stays whole.
        const auto& schema = bound[i];
        std::vector<ir::ColumnRef> columns;
        if (shared.plan->kind() != ir::NodeKind::Model && !demand.all && schema.is_known() &&
            !schema.is_open() && !passed_whole.contains(shared.name)) {
            for (const auto& name : demand.names) {
                if (schema.find(name) != nullptr) {
                    columns.push_back(ir::ColumnRef{.name = name});
                }
            }
        }
        if (!columns.empty()) {
            // Read without being named; the empty name keeps it whatever it is
            // called, for a schema that does not say.
            if (demand.time_index) {
                const std::string index = schema.time_index().value_or("");
                if (!demand.names.contains(index)) {
                    columns.push_back(ir::ColumnRef{.name = index});
                }
            }
            auto project = std::make_unique<ir::ProjectNode>(
                ir::NodeId{ir::max_node_id(*shared.plan) + 1}, std::move(columns));
            project->add_child(std::move(shared.plan));
            shared.plan = std::move(project);
        }
        add_reader(shared.plan);
    }
}

void mark_script_poison(ScriptPlan& script,
                        std::span<ir::DeferredScalarBinding* const> scalar_reads,
                        ir::SourcePoison sources) {
    for (auto& shared : script.shared_bindings) {
        const ir::PoisonState holds = ir::mark_poison_carrying(*shared.plan, &sources);
        // Its row state is collected when it is bound (`ops::bound_table`).
        auto& names = sources[shared.name];
        names.clear();
        for (const auto& name : holds.named()) {
            if (!ir::is_optional_hidden_column(name)) {
                names.insert(name);
            }
        }
        if (holds.any_column()) {
            names.insert(ir::kAnyColumn);
        }
    }
    for (auto& sink : script.sinks) {
        if (sink.input != nullptr) {
            ir::mark_poison_carrying(*sink.input, &sources);
        }
    }
    for (auto* scalar : scalar_reads) {
        for (auto& source : scalar->sources) {
            if (source.plan != nullptr) {
                ir::mark_poison_carrying(*source.plan, &sources);
            }
        }
    }
    if (script.result != nullptr) {
        ir::mark_poison_carrying(*script.result, &sources);
    }
}

}  // namespace ibex::parser
