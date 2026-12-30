// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/builder.hpp>
#include <ibex/ir/node.hpp>

#include <optional>
#include <utility>
#include <vector>

namespace ibex::ir {

auto Builder::clone_node(const ir::Node& node) -> ir::NodePtr {
    const auto clone_tuple_fields = [&](const std::vector<ir::TupleFieldSpec>& tuple_fields) {
        std::vector<ir::TupleFieldSpec> cloned;
        cloned.reserve(tuple_fields.size());
        for (const auto& tf : tuple_fields) {
            cloned.push_back(ir::TupleFieldSpec{
                .aliases = tf.aliases,
                .source = tf.source ? clone_node(*tf.source) : nullptr,
                .carry_poison = tf.carry_poison,
            });
        }
        return cloned;
    };
    const auto clone_construct_columns = [&](const std::vector<ir::ConstructColumn>& columns) {
        std::vector<ir::ConstructColumn> cloned;
        cloned.reserve(columns.size());
        for (const auto& col : columns) {
            ir::ConstructColumn cc;
            cc.name = col.name;
            cc.elements = col.elements;
            cc.valid = col.valid;
            if (col.expr_node) {
                cc.expr_node = clone_node(*col.expr_node);
            }
            cloned.push_back(std::move(cc));
        }
        return cloned;
    };

    ir::NodePtr clone;
    switch (node.kind()) {
        case ir::NodeKind::Scan: {
            const auto& scan = ir::node_cast<ir::ScanNode>(node);
            clone = this->scan(scan.source_name());
            if (const auto& asc = scan.ascribed_schema(); asc.has_value()) {
                // Fusion (fuse_checked_ascriptions) folds a proven
                // ascription into the Scan itself; a clone that dropped it
                // would silently regress to the unfused, unproven schema.
                ir::node_cast<ir::ScanNode>(*clone).set_ascribed_schema(asc->fields, asc->open);
            }
            break;
        }
        case ir::NodeKind::Filter: {
            const auto& filter = ir::node_cast<ir::FilterNode>(node);
            clone = this->filter(filter.predicate());
            break;
        }
        case ir::NodeKind::Project: {
            const auto& project = ir::node_cast<ir::ProjectNode>(node);
            clone = this->project(project.columns());
            break;
        }
        case ir::NodeKind::Distinct: {
            clone = this->distinct();
            break;
        }
        case ir::NodeKind::Order: {
            const auto& order = ir::node_cast<ir::OrderNode>(node);
            clone = this->order(order.keys());
            break;
        }
        case ir::NodeKind::Head: {
            const auto& head = ir::node_cast<ir::HeadNode>(node);
            clone = this->head(head.count_expr(), head.group_by());
            break;
        }
        case ir::NodeKind::Tail: {
            const auto& tail = ir::node_cast<ir::TailNode>(node);
            clone = this->tail(tail.count_expr(), tail.group_by());
            break;
        }
        case ir::NodeKind::Aggregate: {
            const auto& agg = ir::node_cast<ir::AggregateNode>(node);
            clone = this->aggregate(agg.group_by(), agg.aggregations());
            break;
        }
        case ir::NodeKind::Update: {
            const auto& update = ir::node_cast<ir::UpdateNode>(node);
            clone = this->update(update.fields(), clone_tuple_fields(update.tuple_fields()),
                                 update.group_by());
            if (update.guard() != nullptr) {
                ir::node_cast<ir::UpdateNode>(*clone).set_guard(*update.guard());
            }
            break;
        }
        case ir::NodeKind::Rename: {
            const auto& rename = ir::node_cast<ir::RenameNode>(node);
            clone = this->rename(rename.renames());
            break;
        }
        case ir::NodeKind::Map: {
            const auto& map_node = ir::node_cast<ir::MapNode>(node);
            clone = this->map(map_node.fields());
            break;
        }
        case ir::NodeKind::Window: {
            const auto& window = ir::node_cast<ir::WindowNode>(node);
            clone = this->window(window.duration(), window.select_only(), window.aligned());
            break;
        }
        case ir::NodeKind::Resample: {
            const auto& rs = ir::node_cast<ir::ResampleNode>(node);
            clone = this->resample(rs.duration(), rs.group_by(), rs.aggregations());
            break;
        }
        case ir::NodeKind::Index: {
            const auto& index = ir::node_cast<ir::IndexNode>(node);
            clone = this->index(index.keys(), index.time_key());
            break;
        }
        case ir::NodeKind::AsTimeframe: {
            const auto& atf = ir::node_cast<ir::AsTimeframeNode>(node);
            clone = this->as_timeframe(atf.column());
            break;
        }
        case ir::NodeKind::Ascribe: {
            const auto& asc = ir::node_cast<ir::AscribeNode>(node);
            clone = this->ascribe(asc.schema(), asc.open(), asc.narrows());
            if (asc.checked()) {
                ir::node_cast<ir::AscribeNode>(*clone).set_checked();
            }
            break;
        }
        case ir::NodeKind::CollectPoison: {
            const auto& collect = ir::node_cast<ir::CollectPoisonNode>(node);
            clone = this->collect_poison(collect.columns(), collect.all(), collect.every_column());
            break;
        }
        case ir::NodeKind::Columns: {
            clone = this->columns();
            break;
        }
        case ir::NodeKind::ExternCall: {
            const auto& ec = ir::node_cast<ir::ExternCallNode>(node);
            clone = this->extern_call(ec.callee(), ec.args());
            break;
        }
        case ir::NodeKind::Join: {
            const auto& join = ir::node_cast<ir::JoinNode>(node);
            std::optional<ir::Expr> pred_clone = join.predicate();
            clone = this->join(join.kind(), join.keys(), std::move(pred_clone), join.suffix(),
                               join.null_match(), join.expect(), join.take(), join.asof());
            ir::node_cast<ir::JoinNode>(*clone).set_pending_order(join.pending_order());
            ir::node_cast<ir::JoinNode>(*clone).set_order_follows(join.order_follows());
            break;
        }
        case ir::NodeKind::Melt: {
            const auto& mn = ir::node_cast<ir::MeltNode>(node);
            clone = this->melt(mn.id_columns(), mn.measure_columns());
            break;
        }
        case ir::NodeKind::Dcast: {
            const auto& dn = ir::node_cast<ir::DcastNode>(node);
            clone = this->dcast(dn.pivot_column(), dn.value_column(), dn.row_keys());
            break;
        }
        case ir::NodeKind::Cov: {
            clone = this->cov();
            break;
        }
        case ir::NodeKind::Corr: {
            clone = this->corr();
            break;
        }
        case ir::NodeKind::Transpose: {
            clone = this->transpose();
            break;
        }
        case ir::NodeKind::Matmul: {
            clone = this->matmul();
            break;
        }
        case ir::NodeKind::Rbind: {
            clone = this->rbind();
            break;
        }
        case ir::NodeKind::Model: {
            const auto& mn = ir::node_cast<ir::ModelNode>(node);
            clone = this->model(mn.formula(), mn.method(),
                                std::vector<ir::ModelParamSpec>(mn.params()),
                                std::vector<ir::ColumnRef>(mn.group_by()));
            break;
        }
        case ir::NodeKind::Construct: {
            // `Table(n)` keeps its count in `row_count` with NO columns, so
            // rebuilding one from its columns alone produces an empty frame
            // rather than an n-row one. A `let` is inlined by cloning, so
            // `let t = Table(3)[update { k = 7 }]` lost its three rows.
            const auto& cn = ir::node_cast<ir::ConstructNode>(node);
            clone = cn.row_count().has_value()
                        ? this->construct_rows(*cn.row_count())
                        : this->construct(clone_construct_columns(cn.columns()));
            break;
        }
        case ir::NodeKind::Stream: {
            const auto& stream = ir::node_cast<ir::StreamNode>(node);
            clone =
                this->stream(stream.source_callee(), stream.source_args(), stream.sink_callee(),
                             stream.sink_args(), stream.stream_kind(), stream.bucket_duration());
            break;
        }
        case ir::NodeKind::Program: {
            const auto& prog = ir::node_cast<ir::ProgramNode>(node);
            std::vector<ir::NodePtr> preamble;
            preamble.reserve(prog.preamble().size());
            for (const auto& preamble_node : prog.preamble()) {
                preamble.push_back(preamble_node ? clone_node(*preamble_node) : nullptr);
            }
            clone = this->program(std::move(preamble), clone_node(prog.main_node()));
            break;
        }
        case ir::NodeKind::FilterHead: {
            const auto& fh = ir::node_cast<ir::FilterHeadNode>(node);
            clone = this->filter_head(fh.predicate(), fh.count());
            break;
        }
        case ir::NodeKind::FilterTail: {
            const auto& ft = ir::node_cast<ir::FilterTailNode>(node);
            clone = this->filter_tail(ft.predicate(), ft.count());
            break;
        }
        case ir::NodeKind::TopK: {
            const auto& topk = ir::node_cast<ir::TopKNode>(node);
            clone = this->top_k(topk.keys(), topk.count(), topk.group_by(), topk.keep_mode());
            break;
        }
    }

    if (!clone) {
        return nullptr;
    }
    for (const auto& child : node.children()) {
        if (!child) {
            clone->add_child(nullptr);
            continue;
        }
        clone->add_child(clone_node(*child));
    }
    return clone;
}

}  // namespace ibex::ir
