// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/asof.hpp>
#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/builder.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/ops.hpp>
#include <ibex/runtime/table_format.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <ostream>
#include <set>
#include <stdexcept>
#include <stdlib.h>  // NOLINT(modernize-deprecated-headers): declares POSIX setenv.
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "table_narrow.hpp"

namespace ibex::ops {

namespace {

// Scratch table name used when we wrap an in-memory table in a one-node IR plan.
// It is intentionally internal and never exposed to users.
constexpr const char* kSrcKey = "__ibex__";

// Function-local static rather than a namespace-scope global: the pointer set
// by set_scalars() is mutated from this one accessor, with no static-init
// ordering to reason about.
auto scalars_ptr() -> const runtime::ScalarRegistry*& {
    static const runtime::ScalarRegistry* scalars = nullptr;
    return scalars;
}

// The compiled program's extern registry: the externs its expressions call,
// registered by the generated code. Null when it calls none.
auto externs_ptr() -> const runtime::ExternRegistry*& {
    static const runtime::ExternRegistry* externs = nullptr;
    return externs;
}

// Each step's table is passed on to the next, not collected: the program
// collects its result (`collect`), as the interpreter does for the whole plan.
auto step_context() -> runtime::ExecutionContext {
    runtime::ExecutionContext exec;
    runtime::configure_parallel_from_env(exec);
    exec.collect_poison = false;
    exec.mark_scanned_poison = false;
    exec.keep_row_poison = true;
    return exec;
}

/// Whether `predicate` reads a column of `t` that holds poison.
auto predicate_reads_poison(const ir::Expr& predicate, const runtime::Table& t) -> bool {
    std::vector<ir::ColumnRef> refs;
    ir::collect_expr_columns(predicate, refs);
    return std::ranges::any_of(refs, [&](const ir::ColumnRef& ref) {
        const auto* entry = ref.lexical ? nullptr : t.find_entry(ref.name);
        return entry != nullptr && entry->validity.poisoned();
    });
}

auto delegate(ir::NodePtr node, const runtime::Table& src) -> runtime::Table {
    // Route all convenience ops (filter/project/order/...) through the same
    // interpreter entry point so behavior stays aligned with the query engine.
    runtime::TableRegistry reg;
    reg.emplace(kSrcKey, src);
    auto result =
        runtime::interpret(*node, reg, scalars_ptr(), externs_ptr(), nullptr, step_context());
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto delegate_with_registry(ir::NodePtr node, const runtime::TableRegistry& reg) -> runtime::Table {
    auto result =
        runtime::interpret(*node, reg, scalars_ptr(), externs_ptr(), nullptr, step_context());
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto to_col_refs(const std::vector<std::string>& names) -> std::vector<ir::ColumnRef> {
    std::vector<ir::ColumnRef> refs;
    refs.reserve(names.size());
    for (const auto& n : names) {
        refs.push_back(ir::ColumnRef{.name = n});
    }
    return refs;
}

}  // namespace

// ─── Core ops ─────────────────────────────────────────────────────────────────

void set_scalars(const runtime::ScalarRegistry* scalars) {
    scalars_ptr() = scalars;
}

auto current_scalars() -> const runtime::ScalarRegistry* {
    return scalars_ptr();
}

void set_externs(const runtime::ExternRegistry* externs) {
    externs_ptr() = externs;
}

auto current_externs() -> const runtime::ExternRegistry* {
    return externs_ptr();
}

ScalarScope::ScalarScope() : previous_(scalars_ptr()) {
    if (previous_ != nullptr) {
        own_ = *previous_;
    }
    scalars_ptr() = &own_;
}

ScalarScope::~ScalarScope() {
    scalars_ptr() = previous_;
}

void ScalarScope::set(const std::string& name, runtime::ScalarValue value) {
    own_.insert_or_assign(name, std::move(value));
}

auto eval_row_count(const ir::Expr& expr) -> std::size_t {
    auto count = runtime::evaluate_row_count_expr(expr, scalars_ptr(), externs_ptr());
    if (!count) {
        throw std::runtime_error(count.error());
    }
    return *count;
}

namespace {

/// Whether `table` holds no poison: no row state and no poisoned cell.
auto table_is_clean(const runtime::Table& table) -> bool {
    return table.row_state.empty() &&
           std::ranges::none_of(table.columns, [](const runtime::ColumnEntry& entry) {
               return entry.validity.poisoned();
           });
}

}  // namespace

auto scalar_of_table(const runtime::Table& table, const std::string& column, bool zero_rows_is_null)
    -> runtime::ScalarValue {
    // As at a result: the subquery's poison, and its row poison, are collected.
    if (!table_is_clean(table)) {
        return scalar_of_table(checked_result(table), column, zero_rows_is_null);
    }
    std::string col = column;
    if (col.empty()) {
        if (!zero_rows_is_null && table.columns.size() != 1) {
            throw std::runtime_error("scalar(<table>): subquery must have exactly one column");
        }
        if (!table.columns.empty()) {
            col = table.columns.front().name;
        }
    }
    auto value = runtime::extract_scalar(table, col, zero_rows_is_null);
    if (!value) {
        throw std::runtime_error(value.error());
    }
    return std::move(*value);
}

auto scalar_of_table(const runtime::Table& table, const std::string& column, bool zero_rows_is_null,
                     const ir::Expr& fallback) -> runtime::ScalarValue {
    if (!table_is_clean(table)) {
        return scalar_of_table(checked_result(table), column, zero_rows_is_null, fallback);
    }
    if (table.rows() != 0) {
        return scalar_of_table(table, column, zero_rows_is_null);
    }
    std::string col = column;
    if (col.empty() && !table.columns.empty()) {
        col = table.columns.front().name;
    }
    auto value = runtime::extract_scalar_or(table, col, zero_rows_is_null, &fallback, scalars_ptr(),
                                            externs_ptr());
    if (!value) {
        throw std::runtime_error(value.error());
    }
    return std::move(*value);
}

auto eval_scalar(const ir::Expr& expr) -> runtime::ScalarValue {
    auto value = runtime::evaluate_scalar_expr(expr, scalars_ptr(), externs_ptr());
    if (!value) {
        throw std::runtime_error(value.error());
    }
    return std::move(*value);
}

auto eval_scalar_with_sources(const ir::Expr& expr,
                              const std::vector<runtime::LazyScalarSource>& sources)
    -> runtime::ScalarValue {
    auto value = runtime::evaluate_with_scalar_sources(expr, sources, scalars_ptr(), externs_ptr());
    if (!value) {
        throw std::runtime_error(value.error());
    }
    return std::move(*value);
}

auto scalar_arg(const ir::Expr& expr) -> ScalarArg {
    return ScalarArg{eval_scalar(expr)};
}

void forward_cli_args(int argc, char** argv) {  // NOLINT(misc-const-correctness)
    if (argc <= 1 || argv == nullptr) {
        return;
    }
    std::string joined;
    for (int i = 1; i < argc; ++i) {
        if (i > 1) {
            joined += '\n';
        }
        joined += argv[i];
    }
#ifdef _WIN32
    _putenv_s("IBEX_ARGS", joined.c_str());
#else
    ::setenv("IBEX_ARGS", joined.c_str(), /*overwrite=*/1);
#endif
}

auto filter(const runtime::Table& t, ir::Expr pred, bool carry_row_poison) -> runtime::Table {
    ir::Builder b;
    auto filter_node = filter_step(std::move(pred), carry_row_poison).make(b);
    filter_node->add_child(b.scan(kSrcKey));
    return delegate(std::move(filter_node), t);
}

auto collect_poison(runtime::Table t, const std::vector<std::string>& columns, bool all,
                    bool every_column) -> runtime::Table {
    if (auto error = runtime::collect_poison_node(t, columns, all, every_column)) {
        throw std::runtime_error(*error);
    }
    return t;
}

auto filter_head(const runtime::Table& t, ir::Expr pred, std::size_t count) -> runtime::Table {
    ir::Builder b;
    // Whether the predicate reads poison is read off the step's input (the
    // interpreter reads it off the plan's mark).
    const bool reads_poison = predicate_reads_poison(pred, t);
    auto node = b.filter_head(std::move(pred), count);
    ir::node_cast<ir::FilterHeadNode>(*node).set_reads_poison(reads_poison);
    node->add_child(b.scan(kSrcKey));
    return delegate(std::move(node), t);
}

auto filter_tail(const runtime::Table& t, ir::Expr pred, std::size_t count) -> runtime::Table {
    ir::Builder b;
    // Whether the predicate reads poison is read off the step's input (the
    // interpreter reads it off the plan's mark).
    const bool reads_poison = predicate_reads_poison(pred, t);
    auto node = b.filter_tail(std::move(pred), count);
    ir::node_cast<ir::FilterTailNode>(*node).set_reads_poison(reads_poison);
    node->add_child(b.scan(kSrcKey));
    return delegate(std::move(node), t);
}

auto project(const runtime::Table& t, const std::vector<std::string>& col_names,
             const std::vector<ir::RenameSpec>& copies) -> runtime::Table {
    ir::Builder b;
    auto proj_node = project_step(col_names, copies).make(b);
    proj_node->add_child(b.scan(kSrcKey));
    return delegate(std::move(proj_node), t);
}

auto narrow(const runtime::Table& t, const std::vector<std::string>& col_names) -> runtime::Table {
    auto narrowed =
        runtime::narrow_to_columns(t, std::set<std::string>(col_names.begin(), col_names.end()));
    if (narrowed.has_value()) {
        return std::move(*narrowed);
    }
    return t;
}

auto distinct(const runtime::Table& t) -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto distinct_node = b.distinct();
    distinct_node->add_child(std::move(scan_node));
    return delegate(std::move(distinct_node), t);
}

auto order(const runtime::Table& t, const std::vector<ir::OrderKey>& keys, bool unplaces)
    -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto order_node = b.order(keys);
    ir::node_cast<ir::OrderNode>(*order_node).set_unplaces_poisoned_keys(unplaces);
    order_node->add_child(std::move(scan_node));
    return delegate(std::move(order_node), t);
}

auto head(const runtime::Table& t, std::size_t count, const std::vector<std::string>& group_by)
    -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto head_node = b.head(count, to_col_refs(group_by));
    head_node->add_child(std::move(scan_node));
    return delegate(std::move(head_node), t);
}

auto tail(const runtime::Table& t, std::size_t count, const std::vector<std::string>& group_by)
    -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto tail_node = b.tail(count, to_col_refs(group_by));
    tail_node->add_child(std::move(scan_node));
    return delegate(std::move(tail_node), t);
}

auto top_k(const runtime::Table& t, const std::vector<ir::OrderKey>& keys, std::size_t count,
           const std::vector<std::string>& group_by, bool keep_first, bool carry_poison)
    -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    const auto keep = keep_first ? ir::TopKNode::KeepMode::First : ir::TopKNode::KeepMode::Last;
    auto topk_node = b.top_k(keys, count, to_col_refs(group_by), keep);
    ir::node_cast<ir::TopKNode>(*topk_node).set_carry_poison(carry_poison);
    topk_node->add_child(std::move(scan_node));
    return delegate(std::move(topk_node), t);
}

auto aggregate(const runtime::Table& t, const std::vector<std::string>& group_by,
               const std::vector<ir::AggSpec>& aggs, bool carry_poison, bool keys_may_hold_poison)
    -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto agg_node = b.aggregate(to_col_refs(group_by), aggs);
    auto& aggregate = ir::node_cast<ir::AggregateNode>(*agg_node);
    aggregate.set_carry_poison(carry_poison);
    aggregate.set_keys_may_hold_poison(keys_may_hold_poison);
    agg_node->add_child(std::move(scan_node));
    return delegate(std::move(agg_node), t);
}

auto resample(const runtime::Table& t, ir::Duration duration,
              const std::vector<std::string>& group_by, const std::vector<ir::AggSpec>& aggs)
    -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto resample_node = b.resample(duration, to_col_refs(group_by), aggs);
    resample_node->add_child(std::move(scan_node));
    return delegate(std::move(resample_node), t);
}

auto update(const runtime::Table& t, const std::vector<ir::FieldSpec>& fields) -> runtime::Table {
    ir::Builder b;
    auto upd_node = update_step(fields).make(b);
    upd_node->add_child(b.scan(kSrcKey));
    return delegate(std::move(upd_node), t);
}

auto map(const runtime::Table& t, const std::vector<ir::FieldSpec>& fields) -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto map_node = b.map(fields);
    map_node->add_child(std::move(scan_node));
    return delegate(std::move(map_node), t);
}

namespace {

/// An Update node over the scratch source, with its tuple sources registered in
/// `reg` under names of their own. Shared by every form of update that needs a
/// registry rather than one scratch table.
auto make_update_node(ir::Builder& b, const runtime::Table& t,
                      const std::vector<ir::FieldSpec>& fields,
                      const std::vector<TupleSource>& tuple_sources,
                      const std::vector<std::string>& group_by,
                      const std::optional<ir::Expr>& guard, runtime::TableRegistry& reg)
    -> ir::NodePtr {
    reg.emplace(kSrcKey, t);

    std::vector<ir::TupleFieldSpec> tuple_specs;
    tuple_specs.reserve(tuple_sources.size());
    for (std::size_t i = 0; i < tuple_sources.size(); ++i) {
        const auto source_name = "__ibex_tuple_" + std::to_string(i);
        reg.emplace(source_name, tuple_sources[i].table);
        tuple_specs.push_back(ir::TupleFieldSpec{
            .aliases = tuple_sources[i].aliases,
            .source = b.scan(source_name),
            .carry_poison = tuple_sources[i].carry_poison,
        });
    }

    auto upd_node = b.update(fields, std::move(tuple_specs), to_col_refs(group_by));
    if (guard.has_value()) {
        upd_node->set_guard(*guard);
    }
    upd_node->add_child(b.scan(kSrcKey));
    return upd_node;
}

}  // namespace

auto update(const runtime::Table& t, const std::vector<ir::FieldSpec>& fields,
            const std::vector<TupleSource>& tuple_sources, const std::vector<std::string>& group_by,
            bool carry_poison) -> runtime::Table {
    if (tuple_sources.empty() && group_by.empty()) {
        return update(t, fields);
    }
    ir::Builder b;
    runtime::TableRegistry reg;
    auto upd_node = make_update_node(b, t, fields, tuple_sources, group_by, std::nullopt, reg);
    ir::node_cast<ir::UpdateNode>(*upd_node).set_carry_poison(carry_poison);
    return delegate_with_registry(std::move(upd_node), reg);
}

auto update_where(const runtime::Table& t, const std::vector<ir::FieldSpec>& fields,
                  const std::vector<TupleSource>& tuple_sources,
                  const std::vector<std::string>& group_by, ir::Expr guard) -> runtime::Table {
    ir::Builder b;
    runtime::TableRegistry reg;
    auto upd_node = make_update_node(b, t, fields, tuple_sources, group_by, std::move(guard), reg);
    return delegate_with_registry(std::move(upd_node), reg);
}

auto window_update(const runtime::Table& t, ir::Duration duration,
                   const std::vector<ir::FieldSpec>& fields,
                   const std::vector<std::string>& group_by, bool select_only, bool aligned,
                   bool carry_poison) -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto upd_node = b.update(fields, {}, to_col_refs(group_by));
    upd_node->add_child(std::move(scan_node));
    auto win_node = b.window(duration, select_only, aligned);
    ir::node_cast<ir::WindowNode>(*win_node).set_carry_poison(carry_poison);
    win_node->add_child(std::move(upd_node));
    return delegate(std::move(win_node), t);
}

auto guarded_window_update(const runtime::Table& t, ir::Duration duration,
                           const std::vector<ir::FieldSpec>& fields,
                           const std::vector<std::string>& group_by, ir::Expr guard,
                           bool select_only, bool aligned, bool carry_poison) -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto upd_node = b.update(fields, {}, to_col_refs(group_by));
    ir::node_cast<ir::UpdateNode>(*upd_node).set_guard(std::move(guard));
    upd_node->add_child(std::move(scan_node));
    auto win_node = b.window(duration, select_only, aligned);
    ir::node_cast<ir::WindowNode>(*win_node).set_carry_poison(carry_poison);
    win_node->add_child(std::move(upd_node));
    return delegate(std::move(win_node), t);
}

auto rename(const runtime::Table& t, const std::vector<ir::RenameSpec>& renames) -> runtime::Table {
    ir::Builder b;
    auto rename_node = rename_step(renames).make(b);
    rename_node->add_child(b.scan(kSrcKey));
    return delegate(std::move(rename_node), t);
}

auto index(const runtime::Table& t, const std::vector<ir::OrderKey>& keys,
           const std::optional<std::string>& time_key) -> runtime::Table {
    ir::Builder b;
    auto index_node = b.index(keys, time_key);
    index_node->add_child(b.scan(kSrcKey));
    return delegate(std::move(index_node), t);
}

auto as_timeframe(const runtime::Table& t, const std::string& column) -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto atf_node = b.as_timeframe(column);
    atf_node->add_child(std::move(scan_node));
    return delegate(std::move(atf_node), t);
}

auto ascribe(const runtime::Table& t, std::vector<ir::SchemaField> schema, bool open, bool narrows)
    -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto asc_node = b.ascribe(std::move(schema), open, narrows);
    asc_node->add_child(std::move(scan_node));
    return delegate(std::move(asc_node), t);
}

auto columns(const runtime::Table& t) -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto columns_node = b.columns();
    columns_node->add_child(std::move(scan_node));
    return delegate(std::move(columns_node), t);
}

auto windowed_update(const runtime::Table& t, ir::Duration duration,
                     const std::vector<ir::FieldSpec>& fields,
                     const std::vector<std::string>& group_by, bool carry_poison)
    -> runtime::Table {
    ir::Builder b;
    auto scan_node = b.scan(kSrcKey);
    auto upd_node = b.update(fields, {}, to_col_refs(group_by));
    upd_node->add_child(std::move(scan_node));
    auto win_node = b.window(duration);
    ir::node_cast<ir::WindowNode>(*win_node).set_carry_poison(carry_poison);
    win_node->add_child(std::move(upd_node));
    return delegate(std::move(win_node), t);
}

auto melt(const runtime::Table& t, const std::vector<std::string>& id_cols,
          const std::vector<std::string>& measure_cols) -> runtime::Table {
    ir::Builder b;
    auto scan = b.scan(kSrcKey);
    auto melt_node = b.melt(id_cols, measure_cols);
    melt_node->add_child(std::move(scan));
    return delegate(std::move(melt_node), t);
}

auto dcast(const runtime::Table& t, const std::string& pivot_col, const std::string& value_col,
           const std::vector<std::string>& row_keys) -> runtime::Table {
    ir::Builder b;
    auto scan = b.scan(kSrcKey);
    auto dcast_node = b.dcast(pivot_col, value_col, row_keys);
    dcast_node->add_child(std::move(scan));
    return delegate(std::move(dcast_node), t);
}

auto cov(const runtime::Table& t) -> runtime::Table {
    ir::Builder b;
    auto scan = b.scan(kSrcKey);
    auto node = b.cov();
    node->add_child(std::move(scan));
    return delegate(std::move(node), t);
}

auto corr(const runtime::Table& t) -> runtime::Table {
    ir::Builder b;
    auto scan = b.scan(kSrcKey);
    auto node = b.corr();
    node->add_child(std::move(scan));
    return delegate(std::move(node), t);
}

auto transpose(const runtime::Table& t) -> runtime::Table {
    ir::Builder b;
    auto scan = b.scan(kSrcKey);
    auto node = b.transpose();
    node->add_child(std::move(scan));
    return delegate(std::move(node), t);
}

auto matmul(const runtime::Table& left, const runtime::Table& right) -> runtime::Table {
    constexpr const char* kRightKey = "__ibex_right__";
    ir::Builder b;
    auto left_scan = b.scan(kSrcKey);
    auto right_scan = b.scan(kRightKey);
    auto node = b.matmul();
    node->add_child(std::move(left_scan));
    node->add_child(std::move(right_scan));
    runtime::TableRegistry reg;
    reg.emplace(kSrcKey, left);
    reg.emplace(kRightKey, right);
    return delegate_with_registry(std::move(node), reg);
}

auto rbind(const std::vector<runtime::Table>& tables) -> runtime::Table {
    ir::Builder b;
    auto node = b.rbind();
    runtime::TableRegistry reg;
    for (std::size_t i = 0; i < tables.size(); ++i) {
        std::string key = "__ibex_rbind_" + std::to_string(i) + "__";
        node->add_child(b.scan(key));
        reg.emplace(std::move(key), tables[i]);
    }
    return delegate_with_registry(std::move(node), reg);
}

auto fit_model(const runtime::Table& t, ir::ModelFormula formula, std::string method,
               std::vector<ir::ModelParamSpec> params, runtime::ModelResult& out,
               std::vector<ir::ColumnRef> group_by) -> runtime::Table {
    ir::Builder b;
    auto node =
        b.model(std::move(formula), std::move(method), std::move(params), std::move(group_by));
    node->add_child(b.scan(kSrcKey));
    runtime::TableRegistry reg;
    reg.emplace(kSrcKey, t);
    auto result = runtime::interpret(*node, reg, scalars_ptr(), externs_ptr(), &out);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto model_coef(const runtime::ModelResult& m) -> runtime::Table {
    return m.coefficients;
}
auto model_summary(const runtime::ModelResult& m) -> runtime::Table {
    return m.summary;
}
auto model_fitted(const runtime::ModelResult& m) -> runtime::Table {
    return m.fitted_values;
}
auto model_residuals(const runtime::ModelResult& m) -> runtime::Table {
    return m.residuals;
}
auto model_importance(const runtime::ModelResult& m) -> runtime::Table {
    return m.importance;
}
auto model_stats(const runtime::ModelResult& m) -> runtime::Table {
    return m.stats;
}
auto model_r_squared(const runtime::ModelResult& m) -> double {
    auto r_squared = runtime::model_r_squared(m);
    if (!r_squared) {
        throw std::runtime_error(r_squared.error());
    }
    return *r_squared;
}

auto inner_join(const runtime::Table& left, const runtime::Table& right,
                const std::vector<ir::JoinKey>& keys, const ir::JoinSuffixPolicy& suffix,
                ir::NullMatch null_match, const ir::JoinExpect& expect, ir::MatchSelection take)
    -> runtime::Table {
    // Joins already have a dedicated runtime path; call it directly.
    auto result = runtime::join_tables(left, right, ir::JoinKind::Inner, keys, nullptr,
                                       scalars_ptr(), suffix, null_match, expect, take);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto left_join(const runtime::Table& left, const runtime::Table& right,
               const std::vector<ir::JoinKey>& keys, const ir::JoinSuffixPolicy& suffix,
               ir::NullMatch null_match, const ir::JoinExpect& expect, ir::MatchSelection take)
    -> runtime::Table {
    // Joins already have a dedicated runtime path; call it directly.
    auto result = runtime::join_tables(left, right, ir::JoinKind::Left, keys, nullptr,
                                       scalars_ptr(), suffix, null_match, expect, take);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto right_join(const runtime::Table& left, const runtime::Table& right,
                const std::vector<ir::JoinKey>& keys, const ir::JoinSuffixPolicy& suffix,
                ir::NullMatch null_match, const ir::JoinExpect& expect, ir::MatchSelection take)
    -> runtime::Table {
    // Joins already have a dedicated runtime path; call it directly.
    auto result = runtime::join_tables(left, right, ir::JoinKind::Right, keys, nullptr,
                                       scalars_ptr(), suffix, null_match, expect, take);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto outer_join(const runtime::Table& left, const runtime::Table& right,
                const std::vector<ir::JoinKey>& keys, const ir::JoinSuffixPolicy& suffix,
                ir::NullMatch null_match, const ir::JoinExpect& expect, ir::MatchSelection take)
    -> runtime::Table {
    // Joins already have a dedicated runtime path; call it directly.
    auto result = runtime::join_tables(left, right, ir::JoinKind::Outer, keys, nullptr,
                                       scalars_ptr(), suffix, null_match, expect, take);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto semi_join(const runtime::Table& left, const runtime::Table& right,
               const std::vector<ir::JoinKey>& keys, const ir::JoinSuffixPolicy& suffix,
               ir::NullMatch null_match, const ir::JoinExpect& expect, ir::MatchSelection take)
    -> runtime::Table {
    auto result = runtime::join_tables(left, right, ir::JoinKind::Semi, keys, nullptr,
                                       scalars_ptr(), suffix, null_match, expect, take);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto anti_join(const runtime::Table& left, const runtime::Table& right,
               const std::vector<ir::JoinKey>& keys, const ir::JoinSuffixPolicy& suffix,
               ir::NullMatch null_match, const ir::JoinExpect& expect, ir::MatchSelection take)
    -> runtime::Table {
    auto result = runtime::join_tables(left, right, ir::JoinKind::Anti, keys, nullptr,
                                       scalars_ptr(), suffix, null_match, expect, take);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto cross_join(const runtime::Table& left, const runtime::Table& right,
                const ir::JoinSuffixPolicy& suffix) -> runtime::Table {
    auto result =
        runtime::join_tables(left, right, ir::JoinKind::Cross, {}, nullptr, scalars_ptr(), suffix);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto asof_join(const runtime::Table& left, const runtime::Table& right,
               const std::vector<ir::JoinKey>& keys, const ir::JoinSuffixPolicy& suffix,
               ir::NullMatch null_match, const ir::JoinExpect& expect, ir::MatchSelection take,
               AsofOptions asof) -> runtime::Table {
    // Joins already have a dedicated runtime path; call it directly.
    auto result = runtime::join_tables(left, right, ir::JoinKind::Asof, keys, nullptr,
                                       scalars_ptr(), suffix, null_match, expect, take, asof);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto join_with_predicate(const runtime::Table& left, const runtime::Table& right, ir::JoinKind kind,
                         const std::vector<ir::JoinKey>& keys, const ir::Expr& predicate,
                         const ir::JoinSuffixPolicy& suffix, ir::NullMatch null_match,
                         const ir::JoinExpect& expect, ir::MatchSelection take) -> runtime::Table {
    auto result = runtime::join_tables(left, right, kind, keys, &predicate, scalars_ptr(), suffix,
                                       null_match, expect, take);
    if (!result) {
        throw std::runtime_error(result.error());
    }
    return std::move(*result);
}

auto filter_step(ir::Expr pred, bool carry_row_poison) -> ChainStep {
    return {[pred = std::move(pred), carry_row_poison](ir::Builder& b) {
        auto node = b.filter(pred);
        ir::node_cast<ir::FilterNode>(*node).set_carry_row_poison(carry_row_poison);
        return node;
    }};
}

auto project_step(std::vector<std::string> col_names, std::vector<ir::RenameSpec> copies)
    -> ChainStep {
    return {[col_names = std::move(col_names), copies = std::move(copies)](ir::Builder& b) {
        auto columns = to_col_refs(col_names);
        for (const auto& copy : copies) {
            for (auto& column : columns) {
                if (column.name == copy.new_name) {
                    column.copy_of = copy.old_name;
                }
            }
        }
        return b.project(std::move(columns));
    }};
}

auto rename_step(std::vector<ir::RenameSpec> renames) -> ChainStep {
    return {[renames = std::move(renames)](ir::Builder& b) { return b.rename(renames); }};
}

auto update_step(std::vector<ir::FieldSpec> fields) -> ChainStep {
    return {[fields = std::move(fields)](ir::Builder& b) { return b.update(fields); }};
}

auto join_chain(const runtime::Table& left, const runtime::Table& right, ir::JoinKind kind,
                const std::vector<ir::JoinKey>& keys, const std::vector<ChainStep>& steps)
    -> runtime::Table {
    constexpr const char* kLeftKey = "__ibex_left__";
    constexpr const char* kRightKey = "__ibex_right__";
    ir::Builder b;
    runtime::TableRegistry reg;
    reg.emplace(kLeftKey, left);
    reg.emplace(kRightKey, right);
    auto node = b.join(kind, keys);
    // Carrying, whatever the inputs hold: a join that does not carry poison
    // may stream its probe, whose kernels never see a poisoned key.
    auto& join = ir::node_cast<ir::JoinNode>(*node);
    join.set_carry_poison(true);
    node->add_child(b.scan(kLeftKey));
    node->add_child(b.scan(kRightKey));
    for (const auto& step : steps) {
        auto above = step.make(b);
        above->add_child(std::move(node));
        node = std::move(above);
    }
    return delegate_with_registry(std::move(node), reg);
}

void print(const runtime::Table& t, std::ostream& out) {
    // Delegate to the shared formatter so transpiled output is byte-identical
    // to the interpreter REPL / ibex_eval path (capped at 10 rows like there).
    runtime::format_table(t, out);
}

void print(const runtime::ScalarValue& value, std::ostream& out) {
    out << runtime::format_scalar(value) << '\n';
}

// ─── Expression builders ──────────────────────────────────────────────────────

auto col_ref(std::string name) -> ir::Expr {
    return ir::Expr{ir::ColumnRef{.name = std::move(name)}};
}

auto lexical_ref(std::string name) -> ir::Expr {
    return ir::Expr{ir::ColumnRef{.name = std::move(name), .lexical = true}};
}

auto int_lit(std::int64_t v) -> ir::Expr {
    return ir::Expr{ir::Literal{.value = v}};
}

auto duration_lit(std::int64_t nanos) -> ir::Expr {
    return ir::Expr{ir::Literal{.value = nanos, .duration = true}};
}

auto bool_lit(bool v) -> ir::Expr {
    return ir::Expr{ir::Literal{.value = v}};
}

auto dbl_lit(double v) -> ir::Expr {
    return ir::Expr{ir::Literal{.value = v}};
}

auto str_lit(std::string v) -> ir::Expr {
    return ir::Expr{ir::Literal{.value = std::move(v)}};
}

auto date_lit(Date v) -> ir::Expr {
    return ir::Expr{ir::Literal{.value = v}};
}

auto timestamp_lit(Timestamp v) -> ir::Expr {
    return ir::Expr{ir::Literal{.value = v}};
}

auto decimal_lit(DecimalValue v) -> ir::Expr {
    return ir::Expr{ir::Literal{.value = v}};
}

auto null_lit(NullScalar v) -> ir::Expr {
    return ir::Expr{ir::Literal{.value = v}};
}

auto binop(ir::ArithmeticOp op, ir::Expr lhs, ir::Expr rhs) -> ir::Expr {
    return ir::Expr{ir::BinaryExpr{
        .op = op,
        .left = ir::make_expr_ptr(std::move(lhs)),
        .right = ir::make_expr_ptr(std::move(rhs)),
    }};
}

auto fn_call(std::string callee, std::vector<ir::Expr> args, std::vector<NamedArgExpr> named_args)
    -> ir::Expr {
    ir::CallExpr call;
    call.callee = std::move(callee);
    call.args.reserve(args.size());
    for (auto& arg : args) {
        call.args.push_back(ir::make_expr_ptr(std::move(arg)));
    }
    call.named_args.reserve(named_args.size());
    for (auto& narg : named_args) {
        call.named_args.push_back(ir::NamedArg{.name = std::move(narg.name),
                                               .value = ir::make_expr_ptr(std::move(narg.value))});
    }
    return ir::Expr{std::move(call)};
}

auto rank_expr(std::vector<ir::OrderKey> order_keys, ir::RankMethod method,
               ir::RankNaOption na_option, bool pct) -> ir::Expr {
    ir::RankExpr rank;
    rank.order_keys = std::move(order_keys);
    rank.method = method;
    rank.na_option = na_option;
    rank.pct = pct;
    return ir::Expr{std::move(rank)};
}

// ─── Predicate builders ───────────────────────────────────────────────────────

namespace {
auto mk_expr(ir::Expr e) -> ir::ExprPtr {
    return ir::make_expr_ptr(std::move(e));
}
auto lit_expr(decltype(ir::Literal::value) v) -> ir::Expr {
    return ir::Expr{.node = ir::Literal{.value = std::move(v)}};
}
}  // namespace

auto filter_col(std::string name) -> ir::Expr {
    return ir::Expr{.node = ir::ColumnRef{.name = std::move(name)}};
}

auto filter_col_side(std::string name, ir::JoinSide side) -> ir::Expr {
    return ir::Expr{.node = ir::ColumnRef{.name = std::move(name), .side = side}};
}

auto filter_int(std::int64_t v) -> ir::Expr {
    return lit_expr(v);
}
auto filter_dbl(double v) -> ir::Expr {
    return lit_expr(v);
}
auto filter_bool(bool v) -> ir::Expr {
    return lit_expr(v);
}
auto filter_str(std::string v) -> ir::Expr {
    return lit_expr(std::move(v));
}
auto filter_date(Date v) -> ir::Expr {
    return lit_expr(v);
}
auto filter_timestamp(Timestamp v) -> ir::Expr {
    return lit_expr(v);
}
auto filter_decimal(DecimalValue v) -> ir::Expr {
    return lit_expr(v);
}

auto filter_list(ir::ValueList values) -> ir::Expr {
    return ir::Expr{
        .node = ir::Literal{.value = std::make_shared<const ir::ValueList>(std::move(values))}};
}

auto filter_arith(ir::ArithmeticOp op, ir::Expr l, ir::Expr r) -> ir::Expr {
    return ir::Expr{.node = ir::BinaryExpr{
                        .op = op, .left = mk_expr(std::move(l)), .right = mk_expr(std::move(r))}};
}

auto filter_call(std::string callee, std::vector<ir::Expr> args) -> ir::Expr {
    ir::CallExpr call;
    call.callee = std::move(callee);
    call.args.reserve(args.size());
    for (auto& arg : args) {
        call.args.push_back(mk_expr(std::move(arg)));
    }
    return ir::Expr{.node = std::move(call)};
}

auto filter_cmp(ir::CompareOp op, ir::Expr l, ir::Expr r, ir::FloatComparison policy) -> ir::Expr {
    return ir::Expr{.node = ir::CompareExpr{.op = op,
                                            .left = mk_expr(std::move(l)),
                                            .right = mk_expr(std::move(r)),
                                            .float_comparison = policy}};
}

auto filter_and(ir::Expr l, ir::Expr r) -> ir::Expr {
    return ir::Expr{.node = ir::LogicalExpr{.op = ir::LogicalOp::And,
                                            .left = mk_expr(std::move(l)),
                                            .right = mk_expr(std::move(r))}};
}

auto filter_or(ir::Expr l, ir::Expr r) -> ir::Expr {
    return ir::Expr{.node = ir::LogicalExpr{.op = ir::LogicalOp::Or,
                                            .left = mk_expr(std::move(l)),
                                            .right = mk_expr(std::move(r))}};
}

auto filter_not(ir::Expr operand) -> ir::Expr {
    return ir::Expr{.node = ir::LogicalExpr{.op = ir::LogicalOp::Not,
                                            .left = mk_expr(std::move(operand)),
                                            .right = nullptr}};
}

auto filter_is_null(ir::Expr operand) -> ir::Expr {
    return ir::Expr{.node =
                        ir::IsNullExpr{.operand = mk_expr(std::move(operand)), .negated = false}};
}

auto filter_is_not_null(ir::Expr operand) -> ir::Expr {
    return ir::Expr{.node =
                        ir::IsNullExpr{.operand = mk_expr(std::move(operand)), .negated = true}};
}

// ─── Compound builders ────────────────────────────────────────────────────────

auto make_field(std::string alias, ir::Expr expr, bool carry_poison,
                std::vector<std::string> collect_first) -> ir::FieldSpec {
    return ir::FieldSpec{.alias = std::move(alias),
                         .expr = std::move(expr),
                         .carry_poison = carry_poison,
                         .collect_first = std::move(collect_first)};
}

auto checked_result(runtime::Table t) -> runtime::Table {
    if (auto error = runtime::collect_table_poison(t)) {
        throw std::runtime_error(*error);
    }
    runtime::clear_row_state(t);
    return t;
}

auto bound_table(runtime::Table t) -> runtime::Table {
    for (const char* state : {ir::kRowPoisonColumn, ir::kUnplacedColumn}) {
        if (auto error = runtime::collect_columns_poison(t, {state}, false)) {
            throw std::runtime_error(*error);
        }
    }
    runtime::clear_row_state(t);
    return t;
}

auto make_agg(ir::AggFunc func, std::string col_name, std::string alias, double param,
              std::string paired, std::string separator) -> ir::AggSpec {
    return ir::AggSpec{.func = func,
                       .column = ir::ColumnRef{.name = std::move(col_name)},
                       .alias = std::move(alias),
                       .param = param,
                       .paired = ir::ColumnRef{.name = std::move(paired)},
                       .separator = std::move(separator)};
}

// ─── Stream helpers ───────────────────────────────────────────────────────────

void stream_append_row(runtime::Table& dst, const runtime::Table& src, std::size_t row) {
    if (row >= src.rows())
        return;

    // Lazily initialise dst schema on first append.
    if (dst.columns.empty()) {
        for (const auto& entry : src.columns) {
            runtime::ColumnValue empty = std::visit(
                [](const auto& c) -> runtime::ColumnValue { return std::decay_t<decltype(c)>{}; },
                *entry.column);
            dst.add_column(entry.name, std::move(empty));
        }
        dst.set_properties(src.properties());
    }

    for (std::size_t ci = 0; ci < src.columns.size() && ci < dst.columns.size(); ++ci) {
        auto& dst_col = dst.mutable_column(ci);
        const std::size_t prev_size = std::visit([](const auto& c) { return c.size(); }, dst_col);

        std::visit(
            [&](auto& dc) {
                using D = std::decay_t<decltype(dc)>;
                const auto* sc = std::get_if<D>(&*src.columns[ci].column);
                if (sc)
                    dc.push_back((*sc)[row]);
            },
            dst_col);

        src.columns[ci].validity.expect_unpoisoned();
        const bool null = runtime::is_null(src.columns[ci], row);
        auto& validity = dst.columns[ci].validity;
        if (null) {
            if (!validity.has_value()) {
                validity.emplace(prev_size, true);
            }
            validity->push_back(false);
        } else if (validity.has_value()) {
            validity->push_back(true);
        }
    }
}

auto stream_get_ts_ns(const runtime::Table& t, std::size_t row) -> std::optional<std::int64_t> {
    if (!t.time_index().has_value())
        return std::nullopt;
    const auto* col = t.find(*t.time_index());
    if (col == nullptr)
        return std::nullopt;
    return std::visit(
        [row](const auto& c) -> std::optional<std::int64_t> {
            using C = std::decay_t<decltype(c)>;
            if constexpr (std::is_same_v<C, Column<Timestamp>>) {
                if (row < c.size())
                    return static_cast<std::int64_t>(c[row].nanos);
            } else if constexpr (std::is_same_v<C, Column<std::int64_t>>) {
                if (row < c.size())
                    return c[row];
            }
            return std::nullopt;
        },
        *col);
}

}  // namespace ibex::ops
