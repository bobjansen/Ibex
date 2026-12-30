// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/core/asof.hpp>
#include <ibex/ir/node.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace ibex::ir {

/// Factory for constructing IR nodes with unique IDs.
///
/// Thread-safe ID generation via atomic counter.
class Builder {
   public:
    Builder() = default;

    /// Duplicate a plan with fresh ids. Recompute execution-specific poison
    /// marks on the copy once its sources are known.
    [[nodiscard]] auto clone_node(const Node& node) -> NodePtr;

    [[nodiscard]] auto scan(std::string source_name) -> NodePtr {
        return std::make_unique<ScanNode>(next_id(), std::move(source_name));
    }

    [[nodiscard]] auto collect_poison(std::vector<std::string> columns, bool all,
                                      bool every_column = false) -> NodePtr {
        return std::make_unique<CollectPoisonNode>(next_id(), std::move(columns), all,
                                                   every_column);
    }

    [[nodiscard]] auto filter(Expr predicate) -> NodePtr {
        return std::make_unique<FilterNode>(next_id(), std::move(predicate));
    }

    [[nodiscard]] auto project(std::vector<ColumnRef> columns) -> NodePtr {
        return std::make_unique<ProjectNode>(next_id(), std::move(columns));
    }

    [[nodiscard]] auto distinct() -> NodePtr { return std::make_unique<DistinctNode>(next_id()); }

    [[nodiscard]] auto order(std::vector<OrderKey> keys) -> NodePtr {
        return std::make_unique<OrderNode>(next_id(), std::move(keys));
    }

    [[nodiscard]] auto head(std::size_t count, std::vector<ColumnRef> group_by = {}) -> NodePtr {
        return std::make_unique<HeadNode>(next_id(), count, std::move(group_by));
    }
    [[nodiscard]] auto head(Expr count, std::vector<ColumnRef> group_by = {}) -> NodePtr {
        return std::make_unique<HeadNode>(next_id(), std::move(count), std::move(group_by));
    }

    [[nodiscard]] auto tail(std::size_t count, std::vector<ColumnRef> group_by = {}) -> NodePtr {
        return std::make_unique<TailNode>(next_id(), count, std::move(group_by));
    }
    [[nodiscard]] auto tail(Expr count, std::vector<ColumnRef> group_by = {}) -> NodePtr {
        return std::make_unique<TailNode>(next_id(), std::move(count), std::move(group_by));
    }

    [[nodiscard]] auto top_k(std::vector<OrderKey> keys, std::size_t count,
                             std::vector<ColumnRef> group_by, TopKNode::KeepMode keep_mode)
        -> NodePtr {
        return std::make_unique<TopKNode>(next_id(), std::move(keys), count, std::move(group_by),
                                          keep_mode);
    }

    [[nodiscard]] auto filter_head(Expr predicate, std::size_t count) -> NodePtr {
        return std::make_unique<FilterHeadNode>(next_id(), std::move(predicate), count);
    }

    [[nodiscard]] auto filter_tail(Expr predicate, std::size_t count) -> NodePtr {
        return std::make_unique<FilterTailNode>(next_id(), std::move(predicate), count);
    }

    [[nodiscard]] auto aggregate(std::vector<ColumnRef> group_by, std::vector<AggSpec> aggregations)
        -> NodePtr {
        return std::make_unique<AggregateNode>(next_id(), std::move(group_by),
                                               std::move(aggregations));
    }

    [[nodiscard]] auto update(std::vector<FieldSpec> fields,
                              std::vector<TupleFieldSpec> tuple_fields = {},
                              std::vector<ColumnRef> group_by = {}) -> std::unique_ptr<UpdateNode> {
        return std::make_unique<UpdateNode>(next_id(), std::move(fields), std::move(tuple_fields),
                                            std::move(group_by));
    }

    [[nodiscard]] auto rename(std::vector<RenameSpec> renames) -> NodePtr {
        return std::make_unique<RenameNode>(next_id(), std::move(renames));
    }

    [[nodiscard]] auto map(std::vector<FieldSpec> fields) -> std::unique_ptr<MapNode> {
        return std::make_unique<MapNode>(next_id(), std::move(fields));
    }

    [[nodiscard]] auto window(Duration duration, bool select_only = false, bool aligned = false)
        -> NodePtr {
        auto node = std::make_unique<WindowNode>(next_id(), duration);
        node->set_select_only(select_only);
        node->set_aligned(aligned);
        return node;
    }

    [[nodiscard]] auto resample(Duration duration, std::vector<ColumnRef> group_by,
                                std::vector<AggSpec> aggregations) -> NodePtr {
        return std::make_unique<ResampleNode>(next_id(), duration, std::move(group_by),
                                              std::move(aggregations));
    }

    [[nodiscard]] auto index(std::vector<OrderKey> keys,
                             std::optional<std::string> time_key = std::nullopt) -> NodePtr {
        return std::make_unique<IndexNode>(next_id(), std::move(keys), std::move(time_key));
    }

    [[nodiscard]] auto as_timeframe(std::string column) -> NodePtr {
        return std::make_unique<AsTimeframeNode>(next_id(), std::move(column));
    }

    /// `open` is required rather than defaulted: it is the difference between a
    /// wildcard schema and an exact one, and a caller that forgets it silently
    /// gets the stricter meaning instead of a compile error. The IR clone in
    /// lower.cpp did exactly that, turning `as { a: Int, * }` into `as { a: Int }`
    /// on every cloned reference. `narrows` is required for the same reason: a
    /// clone that dropped it would turn a parameter check into a narrowing.
    [[nodiscard]] auto ascribe(std::vector<SchemaField> schema, bool open, bool narrows)
        -> NodePtr {
        return std::make_unique<AscribeNode>(next_id(), std::move(schema), open, narrows);
    }

    [[nodiscard]] auto columns() -> NodePtr { return std::make_unique<ColumnsNode>(next_id()); }

    [[nodiscard]] auto extern_call(std::string callee, std::vector<Expr> args) -> NodePtr {
        return std::make_unique<ExternCallNode>(next_id(), std::move(callee), std::move(args));
    }

    [[nodiscard]] auto melt(std::vector<std::string> id_columns,
                            std::vector<std::string> measure_columns) -> NodePtr {
        return std::make_unique<MeltNode>(next_id(), std::move(id_columns),
                                          std::move(measure_columns));
    }

    [[nodiscard]] auto cov() -> NodePtr { return std::make_unique<CovNode>(next_id()); }

    [[nodiscard]] auto corr() -> NodePtr { return std::make_unique<CorrNode>(next_id()); }

    [[nodiscard]] auto transpose() -> NodePtr { return std::make_unique<TransposeNode>(next_id()); }

    [[nodiscard]] auto matmul() -> NodePtr { return std::make_unique<MatmulNode>(next_id()); }

    [[nodiscard]] auto rbind() -> NodePtr { return std::make_unique<RbindNode>(next_id()); }

    [[nodiscard]] auto model(ModelFormula formula, std::string method,
                             std::vector<ModelParamSpec> params,
                             std::vector<ColumnRef> group_by = {}) -> NodePtr {
        return std::make_unique<ModelNode>(next_id(), std::move(formula), std::move(method),
                                           std::move(params), std::move(group_by));
    }

    [[nodiscard]] auto dcast(std::string pivot_column, std::string value_column,
                             std::vector<std::string> row_keys) -> NodePtr {
        return std::make_unique<DcastNode>(next_id(), std::move(pivot_column),
                                           std::move(value_column), std::move(row_keys));
    }

    [[nodiscard]] auto join(JoinKind kind, std::vector<JoinKey> keys,
                            std::optional<Expr> predicate = std::nullopt,
                            JoinSuffixPolicy suffix = {}, NullMatch null_match = NullMatch::Never,
                            JoinExpect expect = {}, MatchSelection take = MatchSelection::All,
                            AsofOptions asof = {}) -> NodePtr {
        return std::make_unique<JoinNode>(next_id(), kind, std::move(keys), std::move(predicate),
                                          std::move(suffix), null_match, expect, take, asof);
    }

    [[nodiscard]] auto construct(std::vector<ConstructColumn> columns) -> NodePtr {
        return std::make_unique<ConstructNode>(next_id(), std::move(columns));
    }

    /// `Table(n)` — an empty frame with `n` rows and no columns.
    [[nodiscard]] auto construct_rows(Expr row_count) -> NodePtr {
        return std::make_unique<ConstructNode>(next_id(), std::move(row_count));
    }

    [[nodiscard]] auto program(std::vector<NodePtr> preamble, NodePtr main_node) -> NodePtr {
        return std::make_unique<ProgramNode>(next_id(), std::move(preamble), std::move(main_node));
    }

    [[nodiscard]] auto stream(std::string source_callee, std::vector<Expr> source_args,
                              std::string sink_callee, std::vector<Expr> sink_args, StreamKind kind,
                              Duration bucket_duration) -> NodePtr {
        return std::make_unique<StreamNode>(next_id(), std::move(source_callee),
                                            std::move(source_args), std::move(sink_callee),
                                            std::move(sink_args), kind, bucket_duration);
    }

   private:
    [[nodiscard]] auto next_id() -> NodeId {
        return NodeId{next_id_.fetch_add(1, std::memory_order_relaxed)};
    }

    std::atomic<std::uint64_t> next_id_{1};
};

}  // namespace ibex::ir
