// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// runtime_entry.cpp — the operator-build entry point: `build_operator` and its
// per-NodeKind dispatch, `build_operator_from_physical_plan`, the construction sites
// (`physical_executor_detail`: join / aggregate / tail), the materialized-call
// fallback adapter for un-migrated kinds, the small streamable-shape predicates,
// and env-driven parallel configuration (`configure_parallel_from_env`,
// `morsel_grain`). Window/rank evaluation is in rank_window.cpp; extern-call
// execution in extern_call.cpp. Split out of interpreter.cpp; shared
// declarations live in interpreter_internal.hpp.

#include <ibex/format.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/interrupt.hpp>
#include <ibex/runtime/morsel.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/pipeline.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <expected>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "aggregate_prefilter.hpp"
#include "chunk_conversion_internal.hpp"
#include "physical_plan.hpp"
#include "runtime_internal.hpp"
#include "scan_worker_sink_internal.hpp"

#if defined(__AVX2__) || defined(__BMI2__)
#include <immintrin.h>
#endif

#include "aggregate_chunked_internal.hpp"
#include "execution_profile_internal.hpp"
#include "interpreter_internal.hpp"
#include "join_chunked_internal.hpp"
#include "join_internal.hpp"
#include "kernel_filter.hpp"
#include "physical_executor_internal.hpp"
#include "pipeline_executor_internal.hpp"
#include "poison_join_cursor.hpp"
#include "reshape_internal.hpp"

namespace ibex::runtime {

auto materialize_operator(OperatorPtr op) -> std::expected<Table, std::string> {
    // A drain takes every chunk, so a streaming pipeline's batching (its units'
    // chunks glued to 1M rows for the per-chunk breakers above it) would only
    // copy each row once more, serially, on the thread that emits them, before
    // this copies it again. Unbatched: PDS-H SF-10 with streamed probes, 8
    // cores, q07 -11%, q09 -8%, q03 -4%, q05 -2%. Appending as chunks arrive
    // stays: it hides the copy behind the producer. Draining first and copying
    // over the pool after the last chunk was measured too, and gained nothing
    // over this while losing that overlap (q19 +1.9%, q14 +0.8%).
    (void)pipeline_executor_detail::unbatch_pipeline_output(*op);
    MaterializeOperator sink{std::move(op)};
    auto table = sink.run();
    if (table.has_value()) {
        check_poison_invariants(*table, "materialize_operator");
    }
    return table;
}

auto drain_operator_chunks(OperatorPtr op, const TableChunkSink& sink)
    -> std::expected<void, std::string> {
    // As for materialize_operator: a consumer takes every chunk, so batching
    // them for a breaker that is not there would only copy each row again.
    (void)pipeline_executor_detail::unbatch_pipeline_output(*op);
    const auto to_table = [](Chunk chunk) {
        Table table;
        table.columns = std::move(chunk.columns);
        for (std::size_t i = 0; i < table.columns.size(); ++i) {
            table.index[table.columns[i].name] = i;
        }
        table.set_properties(chunk.properties());
        table.row_state = std::move(chunk.row_state);
        if (table.columns.empty()) {
            table.logical_rows = chunk.logical_rows;
        }
        return table;
    };
    // Empty chunks are skipped, but the first is kept: if no rows come, it is
    // sent at the end so the consumer still sees the result's columns, as
    // materialize_operator's result keeps its first chunk's.
    std::optional<Chunk> first_empty;
    bool sent_any = false;
    while (true) {
        if (interrupt_requested()) {
            return std::unexpected(interrupt_message());
        }
        auto next = op->next();
        if (!next.has_value()) {
            return std::unexpected(std::move(next.error()));
        }
        if (!next->has_value()) {
            if (!sent_any && first_empty.has_value()) {
                return sink(to_table(std::move(*first_empty)));
            }
            return {};
        }
        Chunk chunk = std::move(**next);
        if (chunk.rows() == 0) {
            if (!sent_any && !first_empty.has_value()) {
                first_empty = std::move(chunk);
            }
            continue;
        }
        sent_any = true;
        first_empty.reset();
        if (auto sent = sink(to_table(std::move(chunk))); !sent.has_value()) {
            return sent;
        }
    }
}

auto materialize_plan(const ir::Node& node, const TableRegistry& registry,
                      const ScalarRegistry* scalars, const ExternRegistry* externs,
                      const ExecutionContext& exec, ModelResult* model_out)
    -> std::expected<Table, std::string> {
    auto op = build_operator(node, registry, scalars, externs, exec, model_out);
    if (!op.has_value()) {
        return std::unexpected(std::move(op.error()));
    }
    return materialize_operator(std::move(op.value()));
}

auto is_streamable_inner_join(const ir::JoinNode& join) -> bool {
    // `nulls equal` goes to the materialized join, which implements the policy.
    // The streaming operators hash and probe on their own and would each need
    // the same null tagging; sending the opt-in case to the one implementation
    // that has it keeps a single definition of the semantics.
    return join.kind() == ir::JoinKind::Inner && !join.predicate().has_value() &&
           join.keys().size() == 1 && join.null_match() == ir::NullMatch::Never &&
           !join.expect().asserts_anything() && join.take() == ir::MatchSelection::All;
}

auto is_streamable_left_join(const ir::JoinNode& join) -> bool {
    // The inner join's structural gate, for a left join: the build indexes the
    // right side and every left chunk streams through it, a miss emitting its
    // row with null right columns. `nulls equal` stays on the materialized
    // join for the reason above.
    return join.kind() == ir::JoinKind::Left && !join.predicate().has_value() &&
           join.keys().size() == 1 && join.null_match() == ir::NullMatch::Never &&
           !join.expect().asserts_anything() && join.take() == ir::MatchSelection::All;
}

/// Two-fixed-width-int-key inner join (TPC-H q09's `lineitem` join is the
/// motivating case). Same structural gate as `is_streamable_inner_join`
/// plus a static schema check -- both keys, on both sides, must be provably
/// `Int64` -- so an ineligible pair (a string key, an unascribed/Unknown
/// schema) falls through to the materialized-call fallback (`run_materialized_node`'s
/// `Join` branch) exactly as it does today, never into a code path that could
/// fail at runtime.
/// `ChunkedInnerJoinOperator::initialize_pair` re-checks the actual runtime
/// column type regardless -- this is a routing optimization, not the sole
/// guarantee of correctness.
/// Whether every aggregation in `agg` can be computed incrementally, and so
/// streamed rather than materialized.
///
/// Named and shared for the same reason the join gates were: the physical
/// planner has to relay this rather than restate it. Reimplementing a
/// multi-clause eligibility test in the planner is what made it wrong about
/// two-key joins within an hour of being written.
auto aggregate_is_streamable(const ir::AggregateNode& agg) -> bool {
    return std::ranges::all_of(agg.aggregations(), [](const ir::AggSpec& spec) {
        switch (spec.func) {
            case ir::AggFunc::Count:
            case ir::AggFunc::Sum:
            case ir::AggFunc::SumOrNull:
            case ir::AggFunc::Min:
            case ir::AggFunc::Max:
            case ir::AggFunc::Mean:
            case ir::AggFunc::Stddev:
            case ir::AggFunc::Skew:
            case ir::AggFunc::Kurtosis:
            case ir::AggFunc::CountDistinct:
            case ir::AggFunc::First:
            case ir::AggFunc::Last:
                // CountDistinct streams as a per-group set of seen values,
                // hash-partitioned across shards so the per-chunk insert fans
                // out lock-free; any scalar column type.
                // First/Last: the operators themselves gate by column type
                // (numeric, string, categorical stream; Date/Timestamp fall to
                // the hash operator's error path -- unreachable in practice
                // since aggregation on those types is rejected upstream of the
                // chunked path entirely, same as every other agg func).
                return true;
            case ir::AggFunc::FirstNull:
            case ir::AggFunc::LastNull:
                // Null-preserving edges currently use the materialized row-wise state.
                return false;
            default:
                // Median/Quantile need all values; Ewma is row-order coupled --
                // these stay on the materializing path.
                return false;
        }
    });
}

auto is_streamable_pair_int_join(const ir::JoinNode& join, const ir::SourceSchemas& sources)
    -> bool {
    if (join.kind() != ir::JoinKind::Inner || join.predicate().has_value() ||
        join.keys().size() != 2 || join.null_match() != ir::NullMatch::Never ||
        join.expect().asserts_anything() || join.take() != ir::MatchSelection::All) {
        return false;
    }
    return join_keys_provably_int64(join, sources);
}

auto join_keys_provably_int64(const ir::JoinNode& join, const ir::SourceSchemas& sources) -> bool {
    if (join.children().size() != 2) {
        return false;
    }
    const ir::SchemaInfo left_schema = ir::infer_schema(*join.children()[0], sources);
    const ir::SchemaInfo right_schema = ir::infer_schema(*join.children()[1], sources);
    if (!left_schema.is_known() || !right_schema.is_known()) {
        return false;
    }
    // NOLINTNEXTLINE(readability-use-anyofallof)
    for (const ir::JoinKey& key : join.keys()) {
        const ir::SchemaField* lf = left_schema.find(key.left);
        const ir::SchemaField* rf = right_schema.find(key.right);
        if (lf == nullptr || rf == nullptr || !lf->type.has_value() || !rf->type.has_value() ||
            *lf->type != ir::ColumnType::Int64 || *rf->type != ir::ColumnType::Int64) {
            return false;
        }
    }
    return true;
}

namespace {

// A materializing binary breaker (non-streamable join, matmul) now resolves in
// `run_materialized_node`, which drains both sides whole-table and serially.
// Overlapping the two materializations on a raw std::thread was tried twice
// (once unbudgeted, once under a since-removed helper-thread budget) and
// regressed the PDS-H suite both times (q09 +57% / +47.5%): the cost is
// structural -- both sides are already-expensive full materializations
// contending for the same cores/bandwidth -- not a concurrency count a budget
// could bound. A future attempt needs a cost-aware gate (skip when both sides
// are large), and belongs wherever that breaker is lifted onto the physical plan.

// The materialized-call fallback for every node kind `plan_physical` does not
// migrate (reshape, stats, window, non-row-local update, materializing join,
// matmul, model, ...). `run_materialized_node` owns the per-kind semantics, and it
// evaluates every relational input back through `build_operator`
// (`materialize_plan`), so a `Filter`/`Project`/join feeding the breaker keeps
// its fused parallel scan or streaming join rather than running whole-table
// and serial beneath it. Recursing instead cost `join_filter_rank` 14.7% (the
// filter between the join and the grouped rank lost its fused scan) and every
// deferred probe beneath a node the plan did not migrate.
auto build_materialized_fallback(const ir::Node& node, const TableRegistry& registry,
                                 const ScalarRegistry* scalars, const ExternRegistry* externs,
                                 const ExecutionContext& exec, ModelResult* model_out)
    -> std::expected<OperatorPtr, std::string> {
    auto table = run_materialized_node(node, registry, scalars, externs, exec, model_out);
    if (!table.has_value()) {
        return std::unexpected(std::move(table.error()));
    }
    return make_table_source(std::move(table.value()));
}

template <typename Fn>

auto build_unary_materializing_operator(const ir::Node& child_node, const TableRegistry& registry,
                                        const ScalarRegistry* scalars,
                                        const ExternRegistry* externs, const ExecutionContext& exec,
                                        ModelResult* model_out, Fn fn)
    -> std::expected<OperatorPtr, std::string> {
    auto materialized = materialize_plan(child_node, registry, scalars, externs, exec, model_out);
    if (!materialized.has_value()) {
        return std::unexpected(std::move(materialized.error()));
    }
    auto result = fn(std::move(materialized.value()));
    if (!result.has_value()) {
        return std::unexpected(std::move(result.error()));
    }
    return make_table_source(std::move(result.value()));
}

}  // namespace

/// Planner seam: returns a pull-based operator that, when drained,
/// produces the logical result of `node`. Chunked operators exist
/// today for node kinds that are safe and useful to stream; any other
/// node kind falls back to the full-table `run_materialized_node` path and
/// is wrapped in a `TableSourceOperator` so downstream chunked
/// operators see a uniform pull-based interface.
// Order-delay past Filter/Project/Rename, and Head/Tail pushdown past
// Project/Rename, are handled by the IR canonicalize pass
// (src/ir/canonicalize.cpp). IR arrives here in canonical form, so
// build_operator only needs one branch per NodeKind and the shapes it
// matches are the post-canonicalization shapes (e.g. Project(Filter(x))
// for the fused operator, not Project(Filter(Order(x)))).

auto morsel_grain(const ExecutionContext& exec, std::size_t rows) -> std::size_t {
    if (exec.parallel_grain != 0) {
        return exec.parallel_grain;  // explicit override, used as given
    }
    // More than one morsel per worker hedges against uneven work. Clamp the
    // computed grain to the context's strategy band; an explicit override above
    // remains authoritative.
    const std::size_t pool_size = process_worker_pool().size();
    const std::size_t budget = exec.compute_budget();
    const std::size_t threads = std::max<std::size_t>(std::min(budget, pool_size), 1);
    const auto& policy = exec.operator_grain_policy;
    // Divide sequentially so even a very large configured target cannot wrap.
    return std::clamp(rows / threads / policy.map_morsels_per_worker, policy.map_min_rows,
                      policy.map_max_rows);
}

auto process_pipeline_stats() -> ParallelPipelineStats* {
    // File-local, like the worker pool and the query lease: a bundled plugin
    // statically links runtime code, so an inline header variable would give
    // each plugin its own counter (the RTLD_LOCAL trap).
    //
    // The reporter is a separate static whose destructor runs at exit. It holds
    // no reference to the counters it prints beyond the function-local statics
    // above it, which outlive it by declaration order.
    static const bool enabled = std::getenv("IBEX_PARALLEL_STATS") != nullptr;
    static ParallelPipelineStats stats;
    // Function-local exit reporter, instantiated once below; never copied or moved.
    // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions)
    struct Reporter {
        ~Reporter() {
            if (!enabled) {
                return;
            }
            // Exit-time diagnostic: a failed stderr write must not turn into a
            // `std::terminate` from a throwing destructor.
            try {
                ibex::formatting::print(
                    stderr,
                    "pipeline stats: parallel={} serial={} morsels={} "
                    "pipelined_scans={} pipelined_stages={} range_heads={} two_phase={} "
                    "parallel_fields={} parallel_direct_numeric_fields={} parallel_probes={} "
                    "parallel_hash_builds={} streamed_probes={} parallel_aggregate_partitions={} "
                    "parallel_aggregate_finalizes={} "
                    "grouped_lifted_group_state={} chunk_direct_updates={} "
                    "untranslated_categorical_columns={} late_topks={} serial_range_runs={} "
                    "dense_distincts={}\n",
                    stats.parallel_pipelines.load(), stats.serial_pipelines.load(),
                    stats.morsels.load(), stats.pipelined_scans.load(),
                    stats.pipelined_stages.load(), stats.range_heads.load(),
                    stats.two_phase_filters.load(), stats.parallel_fields.load(),
                    stats.parallel_direct_numeric_fields.load(), stats.parallel_probes.load(),
                    stats.parallel_hash_builds.load(), stats.streamed_probes.load(),
                    stats.parallel_aggregate_partitions.load(),
                    stats.parallel_aggregate_finalizes.load(),
                    stats.grouped_lifted_group_state.load(), stats.chunk_direct_updates.load(),
                    stats.untranslated_categorical_columns.load(), stats.late_topks.load(),
                    stats.serial_range_runs.load(), stats.dense_distincts.load());
            } catch (...) {  // NOLINT(bugprone-empty-catch)
            }
        }
    };
    static const Reporter reporter;
    return enabled ? &stats : nullptr;
}

void configure_parallel_from_env(ExecutionContext& exec) {
    // The execution switches, applied here for one reason: one authority per
    // setting. They were `getenv` at their use sites until the seams that share
    // them started to outnumber the settings — `stream_scans` is read at three
    // build seams that must agree, and `parallel_join_probe` at three probe
    // gates. An unset variable leaves the caller's choice alone, so a context
    // built by hand still means "ignore the environment".
    if (const auto want = stream_scans_from_env(); want.has_value()) {
        exec.stream_scans = *want;
    }
    if (const auto want = parallel_join_probe_from_env(); want.has_value()) {
        exec.parallel_join_probe = *want;
    }
    if (const auto want = stream_probes_from_env(); want.has_value()) {
        exec.stream_probes = *want;
    }
    // Pin the COMPUTE budget to the core count. Every compute gate sizes itself
    // from `parallel_threads`, falling back to the pool size when it is 0 — and
    // the pool is now sized for decode, which wants more threads than cores
    // (`decode_thread_count`). Without this, growing the pool would
    // oversubscribe the compute paths too, and those measurably do not want it
    // (q01 +4.6%, q17 +3.2%). With a multiplier of 1 this is the same number the
    // fallback produced, so the default configuration is unchanged.
    if (exec.parallel_threads == 0) {
        exec.parallel_threads = compute_thread_count();
    }
    if (exec.parallel_stats == nullptr) {
        exec.parallel_stats = process_pipeline_stats();
    }
    if (exec.execution_profile == nullptr && execution_profile_requested()) {
        // The budget occupancy is measured against. Read from the context or
        // the environment rather than `process_worker_pool().size()`, so that
        // asking for a profile never constructs a pool a serial query would
        // otherwise never have built.
        const std::size_t budget = exec.compute_budget();
        exec.execution_profile = std::make_shared<ExecutionProfileState>(budget);
    }
    if (const std::size_t grain = morsel_rows_from_env(); grain > 0) {
        exec.parallel_grain = grain;
        // An explicit grain is an explicit request to partition at that size,
        // so it also lowers the serial threshold — otherwise the default
        // threshold would silently override the knob it was asked to honor.
        exec.parallel_min_rows = std::min(exec.parallel_min_rows, grain);
    }
    // `parallel_threads` is set above, before the grain is read: it is
    // the COMPUTE budget and must track the core count, because the pool it
    // used to default to is now sized for decode instead.
}
namespace physical_executor_detail {
/// Build a join the plan migrated: `HashBuild` on one side, `HashProbe` on the
/// other. The family-owned join executor implements both phases and exposes a
/// narrow construction boundary here.
///
/// The three branches are the ones that used to sit in `build_operator_impl`'s
/// per-kind switch. Construction lives with the plan, the decisions are the
/// same ones `plan_join` relayed, and execution is now owned by the join
/// family. HashBuild and HashProbe are explicit structural nodes connected by
/// a typed runtime-orientation edge; an eligible probe can also become a step
/// inside a map pipeline.

namespace {

/// Both of a streaming join's fan-out phases, resolved for this query. The
/// capability halves are `physical::join_hash_build_parallelism` /
/// `join_probe_parallelism` (floor + worker ceiling); the resolved half needs
/// the `ExecutionContext` and the pool size, both in hand at build time. One
/// definition, shared by every join construction site, the way `distinct_table`
/// and `build_physical_distinct` share the dedup policy.
auto resolve_join_parallelism(physical::JoinParallelism par, const ExecutionContext& exec)
    -> physical::JoinParallelism {
    if (exec.join_threshold_policy) {
        par.build.row_floor = exec.join_thresholds().build_min_rows;
        par.probe.row_floor = exec.join_thresholds().probe_min_rows;
    }
    // The pool is sized for decode and spawns its threads on first touch, so a
    // serial query must not construct it just to learn it is serial.
    const std::size_t pool_size = exec.can_fan_out() ? process_worker_pool().size() : 0;
    physical::resolve_breaker_parallelism(par.build, exec, pool_size);
    physical::resolve_breaker_parallelism(par.probe, exec, pool_size);
    return par;
}

/// Resolve the policies carried by the explicit HashBuild and HashProbe nodes.
/// Taking copies is intentional: resolution is execution-context state and the
/// data-only physical plan remains reusable and inspectable.
auto resolved_join_parallelism(const physical::StreamingJoinNodes& nodes,
                               const ExecutionContext& exec) -> physical::JoinParallelism {
    return resolve_join_parallelism(
        {.build = nodes.build.parallelism, .probe = nodes.probe.parallelism}, exec);
}

/// As `resolved_join_parallelism`, for the hash aggregate. The capability half
/// (floors, worker ceiling, strategy) comes from the four aggregate node
/// policy factories; the resolved half needs the
/// `ExecutionContext` and pool size, both in hand here at build time. One
/// definition, shared by every aggregate construction site.
auto resolved_aggregate_parallelism(const physical::HashAggregateNodes& nodes,
                                    const ExecutionContext& exec)
    -> std::expected<physical::AggregateParallelism, std::string> {
    physical::AggregateParallelism par{
        .discovery = nodes.discovery.parallelism,
        .accumulation = nodes.accumulation.parallelism,
        .final_ordering = nodes.final_ordering.parallelism,
        .emission = nodes.emission.parallelism,
    };
    if (exec.aggregate_discovery_policy.has_value()) {
        if (!exec.aggregate_discovery_policy->valid()) {
            return std::unexpected(
                "aggregate discovery policy requires positive row thresholds and grains");
        }
        par.discovery_policy = *exec.aggregate_discovery_policy;
        par.discovery.row_floor = par.discovery_policy.admission_floor();
    }
    if (exec.aggregate_phase_policy.has_value()) {
        if (!exec.aggregate_phase_policy->valid()) {
            return std::unexpected(
                "aggregate phase policy requires positive thresholds and grains");
        }
        par.phase_policy = *exec.aggregate_phase_policy;
        par.accumulation.row_floor = par.phase_policy.accumulation_floor();
        par.final_ordering.row_floor = par.phase_policy.final_ordering_floor();
    }
    const std::size_t pool_size = exec.can_fan_out() ? process_worker_pool().size() : 0;
    physical::resolve_breaker_parallelism(par.discovery, exec, pool_size);
    physical::resolve_breaker_parallelism(par.accumulation, exec, pool_size);
    physical::resolve_breaker_parallelism(par.final_ordering, exec, pool_size);
    physical::resolve_breaker_parallelism(par.emission, exec, pool_size);
    return par;
}

}  // namespace

/// Defined below; the semi/anti join site offers its right side a scan sink on
/// the same condition the aggregate does.
auto is_row_local_chain_over_lazy_scan(const ir::Node& node, const TableRegistry& registry) -> bool;
auto is_row_local_chain_over_table_scan(const ir::Node& node, const TableRegistry& registry)
    -> bool;
auto is_row_local_chain_over_scan(const ir::Node& node, const TableRegistry& registry, bool lazy)
    -> bool;

/// The row count of the source under a chain of Filter, Project, Rename and
/// Update nodes -- a deferred lazy source or an in-memory table -- or nullopt
/// when `node` is not such a chain. The source's count, not the chain's
/// output: an upper bound, used only to order two sides' work.
auto chain_source_rows(const ir::Node& node, const TableRegistry& registry,
                       const ExecutionContext& exec) -> std::optional<std::size_t> {
    const ir::Node* cur = &node;
    while (cur->kind() == ir::NodeKind::Filter || cur->kind() == ir::NodeKind::Project ||
           cur->kind() == ir::NodeKind::Rename || cur->kind() == ir::NodeKind::Update) {
        if (cur->children().size() != 1 || cur->children().front() == nullptr) {
            return std::nullopt;
        }
        cur = cur->children().front().get();
    }
    if (cur->kind() != ir::NodeKind::Scan) {
        return std::nullopt;
    }
    const auto& name = ir::node_cast<ir::ScanNode>(*cur).source_name();
    if (const auto it = registry.find(name); it != registry.end()) {
        return it->second.rows();
    }
    const auto* deferred = exec.deferred_scan(name);
    if (deferred == nullptr || deferred->lazy == nullptr) {
        return std::nullopt;
    }
    return deferred->lazy->rows();
}

/// Compatibility construction sites that do not own a physical Plan still use
/// the same policy factories. Migrated joins take the `StreamingJoinNodes`
/// overload above instead. Exported via `physical_executor_internal.hpp` for
/// the pipeline unit's probe-fusion path.
auto resolved_join_parallelism(const ExecutionContext& exec) -> physical::JoinParallelism {
    return resolve_join_parallelism({.build = physical::join_hash_build_parallelism(),
                                     .probe = physical::join_probe_parallelism()},
                                    exec);
}

auto build_physical_join(const physical::Plan& plan, const ir::Node& node,
                         const TableRegistry& registry, const ScalarRegistry* scalars,
                         const ExternRegistry* externs, const ExecutionContext& exec,
                         ModelResult* model_out) -> std::expected<OperatorPtr, std::string> {
    const auto& join = ir::node_cast<ir::JoinNode>(node);
    const physical::JoinPlan& jp = plan.join;
    if (jp.branch == physical::JoinBranch::SemiAnti) {
        const bool stage_probe = pipeline_executor_detail::has_multi_unit_deferred_scan(
            *join.children()[0], registry, exec);
        // Multiple producers: tried the same overlap the inner-join site
        // once had here too, twice. First attempt (unbudgeted): q04
        // regressed +19%. Second attempt, under a since-removed
        // helper-thread budget: q04 and q18 both STILL regressed, and in
        // both cases the overlap is entered exactly once per query (verified with a temporary
        // entry-count trace) -- there is no recursive pile-up here for a
        // budget to bound, so the budget was never going to help. The
        // cost is inherent to overlapping this specific pair of sides,
        // not to how many raw threads accumulate. Reverted a second
        // time; see "Measured and dropped" in src/runtime/PARALLELISM.md
        // before trying again here.
        auto left_op =
            build_operator(*join.children()[0], registry, scalars, externs, exec, model_out);
        if (!left_op.has_value()) {
            return std::unexpected(std::move(left_op.error()));
        }
        // NOT materialized. The operator drains this itself and keeps only the
        // key column, chunk by chunk -- `materialize_row_local` here copied the
        // whole right side into one growing Table on this thread (214ms of
        // q04's 244ms build) to hand the join a contiguity it never used.
        //
        // A right side that is a row-local chain directly over a lazy scan is
        // offered a scan-worker sink, so a swapped build can probe its chunks
        // on the workers that decode them (q04's 37.9M line-item keys).
        //
        // Only when the left side's source is the smaller of the two: the sink
        // makes the operator drain the left first, before the right's pipeline
        // starts (starting it first parks its producers on pool threads while
        // the left decodes -- the overlap the notes above record). q04: orders
        // (15M) before lineitem (60M).
        std::shared_ptr<ScanWorkerSink> scan_sink;
        if (join.keys().size() == 1 && exec.can_fan_out() && exec.stream_scans &&
            is_row_local_chain_over_lazy_scan(*join.children()[1], registry)) {
            // A materialized left (q22's shared customer subtree) drains
            // without decoding anything, which is the cheapest case of all.
            const auto left_rows = chain_source_rows(*join.children()[0], registry, exec);
            const auto right_rows = chain_source_rows(*join.children()[1], registry, exec);
            if (left_rows.has_value() && right_rows.has_value() && *left_rows < *right_rows) {
                scan_sink = make_semi_anti_scan_sink();
            }
        }
        auto right = [&] {
            const ScanWorkerSinkOffer offer(scan_sink);
            return build_operator(*join.children()[1], registry, scalars, externs, exec, model_out);
        }();
        if (!right.has_value()) {
            return std::unexpected(std::move(right.error()));
        }
        return pipeline_executor_detail::make_pipelined_stage_if(
            make_chunked_semi_anti_join_operator(
                std::move(left_op.value()), std::move(right.value()), join.kind(), &join.keys(),
                &exec, scan_sink, streamed_left_scan_of(*join.children()[0], exec),
                streamed_left_scan_of(*join.children()[1], exec)),
            stage_probe, exec, execution_profile_entry(exec.execution_profile, node));
    }
    if (!plan.streaming_join.has_value()) {
        return std::unexpected("physical join: streaming plan has no HashBuild/HashProbe nodes");
    }
    const physical::StreamingJoinNodes& nodes = *plan.streaming_join;
    if (auto edge_error = physical::validate_streaming_join_edge(nodes)) {
        return std::unexpected(std::move(*edge_error));
    }
    // `nulls equal` goes to the materialized join, which implements the
    // policy. These streaming operators hash and probe on their own and
    // would each need the same null tagging; sending the opt-in case to the
    // one implementation that has it keeps a single definition of the
    // semantics -- and leaves this hot path bit-for-bit unchanged for every
    // join that does not ask for it.
    if (jp.branch == physical::JoinBranch::SingleKeyInner) {
        const bool stage_probe = pipeline_executor_detail::has_multi_unit_deferred_scan(
            *join.children()[0], registry, exec);
        // A deferred probe scan must not be interpreted here — the join
        // publishes build-side bounds into its filter slot first, then
        // interprets the right subtree itself (resolve_deferred_probe).
        const auto probe = deferred_probe_scan_of(*join.children()[1], exec);

        // Multiple producers (src/runtime/PARALLELISM.md): the left
        // build and the right materialize were overlapped on a raw
        // std::thread here for a time (q10 ~-3% in-suite), but every
        // widening of the idea measured worse and was reverted, and the
        // site was removed on 2026-08-21 —
        // branch concurrency needs a cost-aware gate, not a thread-count
        // one. Left builds first, then the right materializes.
        auto left_op =
            build_operator(*join.children()[0], registry, scalars, externs, exec, model_out);
        if (!left_op.has_value()) {
            return std::unexpected(std::move(left_op.error()));
        }
        if (probe.scan != nullptr) {
            auto built = make_scheduled_deferred_inner_join_operator(
                std::move(left_op.value()), join.children()[1].get(), &registry, scalars, externs,
                exec, &join.keys(), probe.scan, *probe.name, join.suffix(), &join.pending_order(),
                resolved_join_parallelism(nodes, exec), nodes.columns);
            if (!built.has_value()) {
                return std::unexpected(std::move(built.error()));
            }
            return pipeline_executor_detail::make_pipelined_stage_if(
                std::move(*built), stage_probe, exec,
                execution_profile_entry(exec.execution_profile, node));
        }
        auto right =
            materialize_plan(*join.children()[1], registry, scalars, externs, exec, model_out);
        if (!right.has_value()) {
            return std::unexpected(std::move(right.error()));
        }
        // A streamed left scan with a slot receives the right side's keys
        // before the join pulls a left row (`streamed_left_scan_of`).
        auto built = make_scheduled_chunked_inner_join_operator(
            std::move(left_op.value()), std::move(right.value()), &join.keys(), exec, join.suffix(),
            &join.pending_order(), resolved_join_parallelism(nodes, exec), nodes.columns,
            streamed_left_scan_of(*join.children()[0], exec));
        if (!built.has_value()) {
            return std::unexpected(std::move(built.error()));
        }
        return pipeline_executor_detail::make_pipelined_stage_if(
            std::move(*built), stage_probe, exec,
            execution_profile_entry(exec.execution_profile, node));
    }
    // Streaming single-key left join: the inner join's operator with unmatched
    // left rows kept. Only the plain shape: the right side materializes and is
    // indexed, and the left streams through it. No deferred probe (a right scan
    // pruned by left keys) and no streamed-left filter (a left join keeps the
    // rows such a filter would drop); `ir::is_probe_shaped_join` registers
    // neither for a left join.
    if (jp.branch == physical::JoinBranch::SingleKeyLeft) {
        const bool stage_probe = pipeline_executor_detail::has_multi_unit_deferred_scan(
            *join.children()[0], registry, exec);
        auto left_op =
            build_operator(*join.children()[0], registry, scalars, externs, exec, model_out);
        if (!left_op.has_value()) {
            return std::unexpected(std::move(left_op.error()));
        }
        auto right =
            materialize_plan(*join.children()[1], registry, scalars, externs, exec, model_out);
        if (!right.has_value()) {
            return std::unexpected(std::move(right.error()));
        }
        auto built = make_scheduled_chunked_left_join_operator(
            std::move(left_op.value()), std::move(right.value()), &join.keys(), exec, join.suffix(),
            &join.pending_order(), resolved_join_parallelism(nodes, exec), nodes.columns);
        if (!built.has_value()) {
            return std::unexpected(std::move(built.error()));
        }
        return pipeline_executor_detail::make_pipelined_stage_if(
            std::move(*built), stage_probe, exec,
            execution_profile_entry(exec.execution_profile, node));
    }
    // Streaming two-Int64-key inner join: same shape as the single-key
    // streamable path just above, minus the multiple-producers-overlap
    // machinery -- this builds the hash index on the smaller of the two
    // sides and streams/scans the other through
    // `ChunkedInnerJoinOperator`'s pair-key path, replacing
    // `join_table_impl`'s whole-table hash join for exactly this shape.
    // A deferred-probe right side (e.g. TPC-H q09's lineitem) is honored
    // exactly like the single-key branch above; see
    // `ChunkedInnerJoinOperator::resolve_deferred_probe_pair` for the
    // one-component filter this POC pushes into the scan.
    if (jp.branch == physical::JoinBranch::PairIntInner) {
        const bool stage_probe = pipeline_executor_detail::has_multi_unit_deferred_scan(
            *join.children()[0], registry, exec);
        const auto probe = deferred_probe_scan_of(*join.children()[1], exec);
        auto left_op =
            build_operator(*join.children()[0], registry, scalars, externs, exec, model_out);
        if (!left_op.has_value()) {
            return std::unexpected(std::move(left_op.error()));
        }
        if (probe.scan != nullptr) {
            auto built = make_scheduled_deferred_inner_join_operator(
                std::move(left_op.value()), join.children()[1].get(), &registry, scalars, externs,
                exec, &join.keys(), probe.scan, *probe.name, join.suffix(), &join.pending_order(),
                resolved_join_parallelism(nodes, exec), nodes.columns);
            if (!built.has_value()) {
                return std::unexpected(std::move(built.error()));
            }
            return pipeline_executor_detail::make_pipelined_stage_if(
                std::move(*built), stage_probe, exec,
                execution_profile_entry(exec.execution_profile, node));
        }
        auto right =
            materialize_plan(*join.children()[1], registry, scalars, externs, exec, model_out);
        if (!right.has_value()) {
            return std::unexpected(std::move(right.error()));
        }
        auto built = make_scheduled_chunked_inner_join_operator(
            std::move(left_op.value()), std::move(right.value()), &join.keys(), exec, join.suffix(),
            &join.pending_order(), resolved_join_parallelism(nodes, exec), nodes.columns);
        if (!built.has_value()) {
            return std::unexpected(std::move(built.error()));
        }
        return pipeline_executor_detail::make_pipelined_stage_if(
            std::move(*built), stage_probe, exec,
            execution_profile_entry(exec.execution_profile, node));
    }

    return std::unexpected("physical join: plan named no streaming branch");
}

/// An aggregate with no `by` yields one row even over an empty input (see
/// `global_aggregate_of_empty`). The streaming kernels end such a stream with
/// only zero-row schema chunks; this appends the row, typed from that schema.
/// A sum over no values is 0 (SPEC §3): the streaming and fused aggregate
/// kernels leave such a group null, and this turns it into 0 on the way out.
class ZeroFillSumsOperator final : public Operator {
   public:
    ZeroFillSumsOperator(OperatorPtr child, const std::vector<ir::AggSpec>* aggregations)
        : child_(std::move(child)), aggregations_(aggregations) {}

    auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        auto chunk = child_->next();
        if (chunk.has_value() && chunk->has_value()) {
            zero_fill_sums((*chunk)->columns, *aggregations_);
        }
        return chunk;
    }

   private:
    OperatorPtr child_;
    const std::vector<ir::AggSpec>* aggregations_;
};

auto zero_filling_sums(OperatorPtr op, const std::vector<ir::AggSpec>& aggregations)
    -> OperatorPtr {
    if (std::ranges::none_of(
            aggregations, [](const ir::AggSpec& spec) { return spec.func == ir::AggFunc::Sum; })) {
        return op;
    }
    return std::make_unique<ZeroFillSumsOperator>(std::move(op), &aggregations);
}

class OneGroupIfUngroupedOperator final : public Operator {
   public:
    OneGroupIfUngroupedOperator(OperatorPtr child, const std::vector<ir::AggSpec>* aggregations)
        : child_(std::move(child)), aggregations_(aggregations) {}

    auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (done_) {
            return std::optional<Chunk>{};
        }
        auto chunk = child_->next();
        if (!chunk.has_value()) {
            return chunk;
        }
        if (!chunk->has_value()) {
            done_ = true;
            if (saw_rows_ || schema_.empty()) {
                return chunk;
            }
            Chunk row;
            row.columns = global_aggregate_of_empty(schema_, *aggregations_);
            return std::optional<Chunk>{std::move(row)};
        }
        if ((*chunk)->rows() > 0) {
            saw_rows_ = true;
        } else if (!saw_rows_ && schema_.empty()) {
            schema_ = (*chunk)->columns;
        }
        return chunk;
    }

   private:
    OperatorPtr child_;
    const std::vector<ir::AggSpec>* aggregations_;
    std::vector<ColumnEntry> schema_;
    bool saw_rows_ = false;
    bool done_ = false;
};

/// `node` is a chain of map nodes (possibly empty) ending in a scan of a lazy
/// source, where every node is one a streamed scan run executes inside its
/// workers -- the shape whose input is one streamed scan pipeline and nothing
/// else. A node that would run above the pipeline (a transform update, a
/// filter a morsel cannot evaluate) disqualifies it: its output is not what the
/// pipeline's workers see.
auto is_row_local_chain_over_lazy_scan(const ir::Node& node, const TableRegistry& registry)
    -> bool {
    return is_row_local_chain_over_scan(node, registry, /*lazy=*/true);
}

/// The same chain over a scan of a registered table: the input a
/// `ChunkStreamConsumerOffer` is made for.
auto is_row_local_chain_over_table_scan(const ir::Node& node, const TableRegistry& registry)
    -> bool {
    return is_row_local_chain_over_scan(node, registry, /*lazy=*/false);
}

auto is_row_local_chain_over_scan(const ir::Node& node, const TableRegistry& registry, bool lazy)
    -> bool {
    const ir::Node* cur = &node;
    while (true) {
        bool runs_in_stream = false;
        switch (cur->kind()) {
            case ir::NodeKind::Filter:
            case ir::NodeKind::Project:
            case ir::NodeKind::Rename:
                runs_in_stream = map_step_expressions_are_subset_evaluable(*cur);
                break;
            case ir::NodeKind::Update:
                runs_in_stream = physical::is_stream_admissible_update(*cur);
                break;
            case ir::NodeKind::Scan:
                return registry.contains(ir::node_cast<ir::ScanNode>(*cur).source_name()) != lazy;
            default:
                return false;
        }
        if (!runs_in_stream || cur->children().size() != 1 || cur->children().front() == nullptr) {
            return false;
        }
        cur = cur->children().front().get();
    }
}

/// Build an aggregate the plan migrated: the streaming operator, or the
/// Join+Aggregate fusion. Phase 4 item 2.
///
/// Moved from `build_operator_impl`'s per-kind switch rather than rewritten.
/// `MaterializeAll` never arrives here -- it is not migrated, still falls back,
/// and is still counted in the backlog, which is what keeps that number honest.
auto build_physical_aggregate(const physical::Plan& plan, const ir::Node& node,
                              const TableRegistry& registry, const ScalarRegistry* scalars,
                              const ExternRegistry* externs, const ExecutionContext& exec,
                              ModelResult* model_out, const AggregatePrefilter& prefilter)
    -> std::expected<OperatorPtr, std::string> {
    const auto& agg = ir::node_cast<ir::AggregateNode>(node);
    if (agg.children().empty()) {
        return std::unexpected("aggregate node missing child");
    }
    // The plan decides; this reads its decision. `plan_aggregate` relays the
    // same two predicates this code used to call, so the routing is
    // identical by construction.
    const physical::AggregatePlan& ap = plan.aggregate;
    if (ap.strategy == physical::AggregateStrategy::FusedLeftJoinCount) {
        // Two logical nodes, one physical step: the join named here is
        // consumed, never handed to `build_operator`, so it is neither
        // planned nor counted separately. The skip is a consequence of who
        // calls whom -- the same way a fused `MapStep` partner is skipped
        // by the plan's walk simply never descending to it.
        const auto& join = ir::node_cast<ir::JoinNode>(*ap.fused_join);
        const std::string& counted_column = ap.counted_column;
        auto left =
            materialize_plan(*join.children()[0], registry, scalars, externs, exec, model_out);
        if (!left.has_value()) {
            return std::unexpected(std::move(left.error()));
        }
        auto right_op =
            build_operator(*join.children()[1], registry, scalars, externs, exec, model_out);
        if (!right_op.has_value()) {
            return std::unexpected(std::move(right_op.error()));
        }
        (void)pipeline_executor_detail::unbatch_pipeline_output(**right_op);
        // The right side is counted a chunk at a time as it streams in, never
        // assembled: draining 14.8M rows of q13's `orders` into a table cost
        // ~70 ms over decoding them. One chunk is held back, so a right side
        // that arrives as a single chunk (a table) is counted across workers;
        // a stream's chunks are counted on this thread while the pipeline
        // decodes the next ones. Declined -- by the left side, or by a right
        // key that is not Int64 -- the chunks are kept for the ordinary join.
        auto counter = LeftJoinCounter::prepare(join, agg, *left, counted_column, ap.group_source);
        // Null once counting is declined; non-null only while `counter` holds one.
        LeftJoinCounter* active = counter.has_value() ? &*counter : nullptr;
        std::vector<Chunk> kept;
        std::optional<Chunk> pending;
        std::size_t chunks = 0;
        const auto mid_stream_change = [] {
            return std::unexpected<std::string>(
                "left join count: a right chunk's columns changed mid-stream");
        };
        while (true) {
            auto next = (*right_op)->next();
            if (!next.has_value()) {
                return std::unexpected(std::move(next.error()));
            }
            if (!next->has_value()) {
                break;
            }
            Chunk chunk = std::move(**next);
            if (active != nullptr && chunks == 0 && !active->accepts(chunk)) {
                active = nullptr;
            }
            ++chunks;
            if (active == nullptr) {
                kept.push_back(std::move(chunk));
                continue;
            }
            if (pending.has_value() && !active->count(*pending)) {
                return mid_stream_change();
            }
            pending = std::move(chunk);
        }
        if (active != nullptr) {
            if (pending.has_value() && !(chunks == 1 ? active->count_parallel(*pending, &exec)
                                                     : active->count(*pending))) {
                return mid_stream_change();
            }
            return make_table_source(active->finish());
        }
        struct KeptChunks final : Operator {
            std::vector<Chunk> chunks;
            std::size_t next_chunk = 0;
            auto next() -> std::expected<std::optional<Chunk>, std::string> override {
                if (next_chunk == chunks.size()) {
                    return std::optional<Chunk>{};
                }
                return std::optional<Chunk>{std::move(chunks[next_chunk++])};
            }
        };
        auto kept_source = std::make_unique<KeptChunks>();
        kept_source->chunks = std::move(kept);
        auto right = MaterializeOperator(std::move(kept_source)).run();
        if (!right.has_value()) {
            return std::unexpected(std::move(right.error()));
        }
        auto joined =
            join_table_impl(*left, *right, join.kind(), join.keys(), nullptr, scalars,
                            join_predicate_mask, join.suffix(), join.pending_order(),
                            join.null_match(), join.expect(), join.take(), &exec, join.asof());
        if (!joined.has_value()) {
            return std::unexpected(std::move(joined.error()));
        }
        // The nodes between the aggregate and the join were never built: the
        // fusion reads the join output directly. Not fused after all, they run
        // here, bottom-up -- among them the flag update `count(col)` lowers
        // to, which made the column the aggregate sums. Skipping them failed
        // the query ("aggregate column not found") on any left side with a
        // repeated key or a key that is not a plain Int64.
        std::vector<const ir::Node*> skipped;
        for (const ir::Node* cur = agg.children().front().get(); cur != &join;
             cur = cur->children().front().get()) {
            skipped.push_back(cur);
        }
        for (const ir::Node* skipped_node : std::views::reverse(skipped)) {
            const ir::Node& step = *skipped_node;
            auto applied =
                step.kind() == ir::NodeKind::Update
                    ? update_table(std::move(*joined), ir::node_cast<ir::UpdateNode>(step).fields(),
                                   scalars, externs, exec)
                    : project_table(*joined, ir::node_cast<ir::ProjectNode>(step).columns());
            if (!applied.has_value()) {
                return std::unexpected(std::move(applied.error()));
            }
            joined = std::move(applied);
        }
        auto result = aggregate_table(*joined, agg.group_by(), agg.aggregations(), &exec);
        if (!result.has_value()) {
            return std::unexpected(std::move(result.error()));
        }
        return make_table_source(std::move(*result));
    }
    if (ap.strategy == physical::AggregateStrategy::StreamingSorted) {
        if (!plan.hash_aggregate.has_value()) {
            return std::unexpected(
                "physical aggregate: adaptive strategy has no hash-fallback phase chain");
        }
        if (auto edge_error = physical::validate_hash_aggregate_edges(*plan.hash_aggregate)) {
            return std::unexpected(std::move(*edge_error));
        }
        if (agg.children().empty() ||
            plan.hash_aggregate->discovery.source != agg.children().front().get()) {
            return std::unexpected(
                "physical aggregate: Discovery input does not match the aggregate child");
        }
        auto parallelism = resolved_aggregate_parallelism(*plan.hash_aggregate, exec);
        if (!parallelism.has_value()) {
            return std::unexpected(std::move(parallelism.error()));
        }
        // Offer the aggregate a hook into its input's scan workers, so a dense
        // grouping accumulates on the core that decoded each unit. Only when
        // the input is a row-local chain directly over a lazy scan: the one
        // streamed pipeline built under the offer is then the aggregate's own.
        std::shared_ptr<ScanWorkerSink> scan_sink;
        if (!agg.group_by().empty() && exec.can_fan_out() && exec.stream_scans &&
            is_row_local_chain_over_lazy_scan(*agg.children().front(), registry)) {
            scan_sink = make_aggregate_scan_worker_sink(&agg.group_by(), &agg.aggregations(), exec,
                                                        *parallelism, ap.columns);
        }
        // And over a registered table, tell its filter run that the chunks
        // it makes are taken as they come, so the updates above the filter
        // run on its workers rather than over the materialized result -- or,
        // at a budget of one, that it may run morsel by morsel on this thread.
        const bool streaming_consumer =
            is_row_local_chain_over_table_scan(*agg.children().front(), registry);
        auto child_op = [&] {
            const ScanWorkerSinkOffer offer(scan_sink);
            const ChunkStreamConsumerOffer consumer(streaming_consumer);
            return build_operator(*agg.children().front(), registry, scalars, externs, exec,
                                  model_out);
        }();
        if (!child_op.has_value()) {
            return std::unexpected(std::move(child_op.error()));
        }
        // The sorted operator streams group-at-a-time when the child's
        // chunks arrive sorted on the group keys, and otherwise replays the
        // first chunk into the hash aggregate phase operator — so it is safe
        // to route the whole streamable subset here.
        // Aggregates are often the terminal breaker and hash aggregation
        // emits only after consuming all input. Scheduling one in its own
        // stage in that shape buys no overlap and only creates a thread.
        // A join below it is staged instead: its probe stream can fill the
        // aggregate while it keeps pulling the next probe chunk.
        // Resolve the hash fallback's four structural-node policies here, where
        // the ExecutionContext is in hand, and hand them down. The operator
        // retains only data-dependent gates such as actual row counts and
        // strategy-specific usefulness thresholds.
        return make_chunked_aggregate_operator(std::move(child_op.value()), &agg.group_by(),
                                               &agg.aggregations(), exec, *parallelism, ap.columns,
                                               prefilter, scan_sink);
    }

    return std::unexpected("physical aggregate: plan named no executable strategy");
}

/// Build a `Tail` breaker. Moved verbatim from the per-kind switch: `Tail`
/// needs every row before it can keep the last N, so it materializes the child
/// and calls `tail_table` rather than streaming. Same single-operator shape as
/// Head -- no `Plan` to consult.
auto build_physical_tail(const ir::Node& node, const TableRegistry& registry,
                         const ScalarRegistry* scalars, const ExternRegistry* externs,
                         const ExecutionContext& exec, ModelResult* model_out)
    -> std::expected<OperatorPtr, std::string> {
    const auto& tail = ir::node_cast<ir::TailNode>(node);
    if (tail.children().empty()) {
        return std::unexpected("tail node missing child");
    }
    auto count = evaluate_row_count_expr_impl(tail.count_expr(), scalars, externs);
    if (!count.has_value()) {
        return std::unexpected(count.error());
    }
    return build_unary_materializing_operator(
        *tail.children().front(), registry, scalars, externs, exec, model_out,
        [&](const Table& input) -> std::expected<Table, std::string> {
            return tail_table(input, *count, tail.group_by());
        });
}

}  // namespace physical_executor_detail

auto build_operator_from_physical_plan(const physical::Plan& plan, const ir::Node& node,
                                       const TableRegistry& registry, const ScalarRegistry* scalars,
                                       const ExternRegistry* externs, const ExecutionContext& exec,
                                       ModelResult* model_out)
    -> std::expected<OperatorPtr, std::string> {
    if (!exec.operator_grain_policy.valid()) {
        return std::unexpected(
            "operator grain policy requires positive grains and an ordered map band");
    }
    if ((exec.join_threshold_policy && !exec.join_threshold_policy->valid()) ||
        exec.radix_sort_min_rows == 0) {
        return std::unexpected("join/sort thresholds must be positive");
    }
    if (!plan.migrated) {
        return std::unexpected("physical executor: plan does not migrate its root");
    }
    if (plan.root != &node) {
        return std::unexpected("physical executor: plan root does not match execution root");
    }

    using namespace physical_executor_detail;
    switch (node.kind()) {
        case ir::NodeKind::Head:
            physical::note_map_pipeline_executed();
            return build_physical_head(node, registry, scalars, externs, exec, model_out);
        case ir::NodeKind::Tail:
            physical::note_map_pipeline_executed();
            return build_physical_tail(node, registry, scalars, externs, exec, model_out);
        case ir::NodeKind::TopK:
            physical::note_map_pipeline_executed();
            return build_physical_topk(node, registry, scalars, externs, exec, model_out);
        case ir::NodeKind::FilterHead:
        case ir::NodeKind::FilterTail:
            physical::note_map_pipeline_executed();
            return build_physical_filter_head_tail(node, registry, scalars, externs, exec,
                                                   model_out);
        case ir::NodeKind::Distinct:
            physical::note_map_pipeline_executed();
            return build_physical_distinct(plan, node, registry, scalars, externs, exec, model_out);
        case ir::NodeKind::Order:
            physical::note_map_pipeline_executed();
            return build_physical_order(node, registry, scalars, externs, exec, model_out);
        default:
            break;
    }
    if (plan.aggregate.describes) {
        physical::note_map_pipeline_executed();
        auto op = build_physical_aggregate(plan, node, registry, scalars, externs, exec, model_out);
        const auto& agg = ir::node_cast<ir::AggregateNode>(node);
        if (!op.has_value()) {
            return op;
        }
        auto filled = zero_filling_sums(std::move(*op), agg.aggregations());
        if (!agg.group_by().empty()) {
            return filled;
        }
        return std::make_unique<OneGroupIfUngroupedOperator>(std::move(filled),
                                                             &agg.aggregations());
    }
    if (plan.join.describes) {
        physical::note_map_pipeline_executed();
        return build_physical_join(plan, node, registry, scalars, externs, exec, model_out);
    }
    if (plan.mode != physical::PipelineMode::MorselParallel || !exec.can_fan_out()) {
        physical::note_map_pipeline_executed();
    }
    return build_physical_map_step(plan, 0, registry, scalars, externs, exec, model_out);
}

namespace {

/// A fused filter and `head`/`tail` whose predicate holds a `panic` its rule
/// passes on, or reads a column that may be poisoned
/// (`filter_limit_evaluating_poison`).
auto poison_filter_limit(const ir::Node& node) -> bool {
    if (node.children().size() != 1) {
        return false;
    }
    if (node.kind() == ir::NodeKind::FilterHead) {
        const auto& fused = ir::node_cast<ir::FilterHeadNode>(node);
        return fused.reads_poison() || ir::predicate_evaluates_poison(fused.predicate());
    }
    if (node.kind() == ir::NodeKind::FilterTail) {
        const auto& fused = ir::node_cast<ir::FilterTailNode>(node);
        return fused.reads_poison() || ir::predicate_evaluates_poison(fused.predicate());
    }
    return false;
}

/// True when `node` is an aggregate, join or window marked to carry poison,
/// or a chain of row-local operators over one. Such a plan skips the physical planner,
/// whose fused aggregates do not apply rule P5: the aggregate is built by
/// `build_operator` itself (below), and the operators above it over that.
auto feeds_poison_breaker(const ir::Node& node) -> bool {
    const ir::Node* at = &node;
    while (at != nullptr) {
        if (at->kind() == ir::NodeKind::Aggregate) {
            return ir::node_cast<ir::AggregateNode>(*at).carry_poison();
        }
        if (at->kind() == ir::NodeKind::Join) {
            return ir::node_cast<ir::JoinNode>(*at).carry_poison();
        }
        // A grouped update or a `window` clause that carries poison is not
        // listed: the planner never fuses one, so a map run over it builds it
        // through `build_operator`, which routes it to
        // `build_poison_grouped_update` or `build_poison_window`.
        if (at->kind() == ir::NodeKind::Filter &&
            ir::filter_evaluates_poison(ir::node_cast<ir::FilterNode>(*at))) {
            return true;
        }
        if (poison_filter_limit(*at)) {
            return true;
        }
        const auto kind = at->kind();
        if ((kind != ir::NodeKind::Filter && kind != ir::NodeKind::Project &&
             kind != ir::NodeKind::Rename && kind != ir::NodeKind::Update) ||
            at->children().size() != 1) {
            return false;
        }
        at = at->children().front().get();
    }
    return false;
}

/// A poison filter over a row-local predicate, chunk by chunk: a chunk in
/// which nothing the predicate reads can be poisoned (no row state, no poison
/// in the columns it reads, no `panic` in it) takes the ordinary chunk filter;
/// any other goes through `filter_keeping_row_poison`. Chunks arrive in row
/// order, so the first undecidable row an uncarried filter collects is the one
/// a whole-table filter would.
class ChunkedPoisonFilterOperator final : public Operator {
   public:
    ChunkedPoisonFilterOperator(OperatorPtr child, const ir::FilterNode& filter,
                                const ScalarRegistry* scalars, const ExternRegistry* externs,
                                const ExecutionContext& exec)
        : child_(std::move(child)),
          filter_(filter),
          scalars_(scalars),
          externs_(externs),
          exec_(exec),
          panics_(ir::contains_panic(filter.predicate())) {
        std::vector<ir::ColumnRef> refs;
        ir::collect_expr_columns(filter.predicate(), refs);
        for (const auto& ref : refs) {
            if (!ref.lexical) {
                reads_.push_back(ref.name);
            }
        }
    }

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        while (true) {
            auto chunk_res = child_->next();
            if (!chunk_res.has_value()) {
                return std::unexpected(std::move(chunk_res.error()));
            }
            if (!chunk_res.value().has_value()) {
                return schema_.release();
            }
            Chunk input = std::move(*chunk_res.value());
            const auto identity = chunk_identity_of(input);
            std::expected<Chunk, std::string> filtered;
            if (may_be_poisoned(input)) {
                const Table table = chunk_to_table(std::move(input));
                const ColumnEvalCtx ctx{.scalars = scalars_,
                                        .externs = externs_,
                                        .window = std::nullopt,
                                        .exec = &exec_};
                auto kept = filter_keeping_row_poison(table, filter_.predicate(), ctx,
                                                      filter_.carry_row_poison());
                if (!kept.has_value()) {
                    return std::unexpected(std::move(kept.error()));
                }
                filtered = table_to_chunk(std::move(*kept), identity);
            } else if (input.rows() >= exec_.parallel_min_rows && exec_.can_fan_out()) {
                // A large clean chunk (a breaker below hands over its whole
                // output as one) is filtered across the pool.
                auto kept = pipeline_executor_detail::filter_clean_chunk(
                    chunk_to_table(std::move(input)), filter_.predicate(), scalars_, externs_,
                    exec_);
                if (!kept) {
                    return std::unexpected(std::move(kept.error()));
                }
                filtered = table_to_chunk(std::move(*kept), identity);
            } else {
                filtered = kernel::filter_chunk(std::move(input), filter_.predicate(), scalars_,
                                                externs_, kernel::FilterChunkRoute::Auto);
            }
            if (!filtered.has_value()) {
                return std::unexpected(std::move(filtered.error()));
            }
            if (!filtered->columns.empty() && filtered->rows() == 0) {
                schema_.hold(chunk_to_table(std::move(filtered.value())), identity);
                continue;
            }
            schema_.emitted();
            return std::optional<Chunk>{std::move(filtered.value())};
        }
    }

   private:
    [[nodiscard]] auto may_be_poisoned(const Chunk& chunk) const -> bool {
        if (panics_ || !chunk.row_state.empty()) {
            return true;
        }
        return std::ranges::any_of(chunk.columns, [&](const ColumnEntry& entry) {
            return entry.validity.poisoned() &&
                   std::ranges::find(reads_, entry.name) != reads_.end();
        });
    }

    OperatorPtr child_;
    const ir::FilterNode& filter_;
    const ScalarRegistry* scalars_;
    const ExternRegistry* externs_;
    const ExecutionContext& exec_;
    bool panics_;
    std::vector<std::string> reads_;
    SchemaCarrier schema_;
};

/// A filter that keeps the rows whose predicate is poisoned as row-poisoned
/// rows. A row-local predicate streams (`ChunkedPoisonFilterOperator`); any
/// other needs every row at once: its input materialized, then
/// `filter_keeping_row_poison`.
auto build_poison_filter(const ir::FilterNode& filter, const TableRegistry& registry,
                         const ScalarRegistry* scalars, const ExternRegistry* externs,
                         const ExecutionContext& exec) -> std::expected<OperatorPtr, std::string> {
    // A column extern may need all rows of the clause (SPEC 11.3).
    if (poison_optimizations() && ir::is_chunkwise_step(filter)) {
        auto child =
            build_operator(*filter.children().front(), registry, scalars, externs, exec, nullptr);
        if (!child.has_value()) {
            return std::unexpected(std::move(child.error()));
        }
        return std::make_unique<ChunkedPoisonFilterOperator>(std::move(*child), filter, scalars,
                                                             externs, exec);
    }
    auto input = materialize_plan(*filter.children().front(), registry, scalars, externs, exec);
    if (!input.has_value()) {
        return std::unexpected(std::move(input.error()));
    }
    const ColumnEvalCtx ctx{
        .scalars = scalars, .externs = externs, .window = std::nullopt, .exec = &exec};
    auto kept =
        filter_keeping_row_poison(*input, filter.predicate(), ctx, filter.carry_row_poison());
    if (!kept.has_value()) {
        return std::unexpected(std::move(kept.error()));
    }
    return make_table_source(std::move(*kept));
}

auto build_poison_filter_limit(const ir::Node& node, const TableRegistry& registry,
                               const ScalarRegistry* scalars, const ExternRegistry* externs,
                               const ExecutionContext& exec)
    -> std::expected<OperatorPtr, std::string> {
    auto input = materialize_plan(*node.children().front(), registry, scalars, externs, exec);
    if (!input.has_value()) {
        return std::unexpected(std::move(input.error()));
    }
    const ColumnEvalCtx ctx{
        .scalars = scalars, .externs = externs, .window = std::nullopt, .exec = &exec};
    const bool tail = node.kind() == ir::NodeKind::FilterTail;
    const ir::Expr& predicate = tail ? ir::node_cast<ir::FilterTailNode>(node).predicate()
                                     : ir::node_cast<ir::FilterHeadNode>(node).predicate();
    const std::size_t count = tail ? ir::node_cast<ir::FilterTailNode>(node).count()
                                   : ir::node_cast<ir::FilterHeadNode>(node).count();
    auto kept = filter_limit_evaluating_poison(*input, predicate, count, tail, ctx);
    if (!kept.has_value()) {
        return std::unexpected(std::move(kept.error()));
    }
    return make_table_source(std::move(*kept));
}

/// Passes its child's chunks on with their poison stripped (the poisoned
/// cells stay the nulls they are stored as), recording each poisoned cell of
/// a column an aggregate reads with its row's keys, in row order: the
/// aggregate above runs its ordinary streaming kernels, and rule P5 is
/// applied to its output from the record (`poison_aggregate_recorded`). A
/// row with a poisoned key is taken out of its chunk and kept, whole, in
/// `unknown`, for `expand_poisoned_keys` once the aggregate is done.
class PoisonRecordingOperator final : public Operator {
   public:
    PoisonRecordingOperator(OperatorPtr child, const ir::AggregateNode& agg,
                            std::shared_ptr<std::vector<RecordedAggregatePoison>> recorded,
                            std::shared_ptr<std::vector<Chunk>> unknown)
        : child_(std::move(child)),
          agg_(&agg),
          recorded_(std::move(recorded)),
          unknown_(std::move(unknown)) {
        for (const auto& spec : agg.aggregations()) {
            for (const auto* column : {&spec.column, &spec.paired}) {
                if (!column->name.empty() && !column->lexical) {
                    read_.insert(column->name);
                }
            }
        }
    }

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        auto next = child_->next();
        if (!next.has_value() || !next->has_value()) {
            return next;
        }
        if (std::ranges::none_of((**next).columns, [](const ColumnEntry& entry) {
                return entry.validity.poisoned();
            })) {
            return next;  // the common case: nothing to record or strip
        }
        if (std::ranges::any_of(agg_->group_by(), [&](const ir::ColumnRef& key) {
                const auto* entry = find_chunk_entry(**next, key.name);
                return entry != nullptr && entry->validity.poisoned();
            })) {
            set_aside_unknown_keys(**next);
        }
        Chunk& chunk = **next;
        std::vector<const ColumnEntry*> keys;
        for (const auto& key : agg_->group_by()) {
            const auto* entry = find_chunk_entry(chunk, key.name);
            if (entry == nullptr) {
                return std::unexpected("aggregate: key column '" + key.name + "' not found");
            }
            keys.push_back(entry);
        }
        const auto cell = [](const ColumnEntry& entry, std::size_t row) {
            ColResult column{entry.column.get()};
            column.validity = entry.validity.has_value() ? &*entry.validity : nullptr;
            return cell_value(column, row);
        };
        for (const auto& entry : chunk.columns) {
            if (!entry.validity.poisoned() || !read_.contains(entry.name)) {
                continue;
            }
            const PoisonSet& poison = *entry.validity.poison;
            for (std::size_t i = 0; i < poison.rows.size(); ++i) {
                const auto row = static_cast<std::size_t>(poison.rows[i]);
                RecordedAggregatePoison record{
                    .key = {}, .column = entry.name, .site = poison.sites[i]};
                record.key.reserve(keys.size());
                for (const auto* key : keys) {
                    record.key.push_back(cell(*key, row));
                }
                recorded_->push_back(std::move(record));
            }
        }
        for (auto& entry : chunk.columns) {
            entry.validity.poison = nullptr;
        }
        return next;
    }

   private:
    static auto find_chunk_entry(const Chunk& chunk, const std::string& name)
        -> const ColumnEntry* {
        const auto it = std::ranges::find(chunk.columns, name, &ColumnEntry::name);
        return it == chunk.columns.end() ? nullptr : &*it;
    }

    /// Moves the rows of `chunk` with a poisoned key to `unknown_`, leaving
    /// the others. Rare: only a chunk holding such a row pays for it.
    void set_aside_unknown_keys(Chunk& chunk) {
        const ChunkIdentity identity = chunk_identity_of(chunk);
        const Table table = chunk_to_table(std::move(chunk));
        const std::vector<std::uint64_t> unknown = rows_with_poisoned_keys(table, agg_->group_by());
        std::vector<std::uint64_t> known;
        known.reserve(table.rows() - unknown.size());
        for (std::size_t row = 0, next = 0; row < table.rows(); ++row) {
            if (next < unknown.size() && unknown[next] == row) {
                ++next;
            } else {
                known.push_back(row);
            }
        }
        unknown_->push_back(table_to_chunk(gather_rows(table, unknown), identity));
        chunk = table_to_chunk(gather_rows(table, known), identity);
    }

    OperatorPtr child_;
    const ir::AggregateNode* agg_;
    std::shared_ptr<std::vector<RecordedAggregatePoison>> recorded_;
    std::shared_ptr<std::vector<Chunk>> unknown_;
    std::set<std::string> read_;
};

/// Whether each aggregation reads every row of its group, so that a poisoned
/// row poisons its group's result wherever it is in the stream: not the
/// endpoints, which `poison_aggregate_groups` decides by the rows around a
/// poisoned one, nor `ewma`, which depends on the rows' order.
auto reads_every_row(const std::vector<ir::AggSpec>& aggregations) -> bool {
    return std::ranges::none_of(aggregations, [](const ir::AggSpec& spec) {
        return spec.func == ir::AggFunc::First || spec.func == ir::AggFunc::Last ||
               spec.func == ir::AggFunc::FirstNull || spec.func == ir::AggFunc::LastNull ||
               spec.func == ir::AggFunc::Ewma;
    });
}

/// An aggregate whose inputs may be poisoned, its keys known: the ordinary
/// streaming aggregate over its input with the poison stripped, then rule P5
/// over the poisoned cells the stream held, which are rare (a `panic` that
/// fires). Nullopt when the physical planner would not stream it.
auto build_streaming_poison_aggregate(const ir::AggregateNode& agg, const TableRegistry& registry,
                                      const ScalarRegistry* scalars, const ExternRegistry* externs,
                                      const ExecutionContext& exec)
    -> std::optional<std::expected<OperatorPtr, std::string>> {
    if (!reads_every_row(agg.aggregations()) || agg.children().size() != 1) {
        return std::nullopt;
    }
    const physical::Plan plan = physical::plan_physical(
        agg, registry, externs, physical::deferred_source_schemas(exec.deferred_scans),
        exec.deferred_scans);
    if (!plan.migrated || plan.aggregate.strategy != physical::AggregateStrategy::StreamingSorted ||
        !plan.hash_aggregate.has_value()) {
        return std::nullopt;
    }
    auto parallelism =
        physical_executor_detail::resolved_aggregate_parallelism(*plan.hash_aggregate, exec);
    if (!parallelism.has_value()) {
        return std::unexpected(std::move(parallelism.error()));
    }
    auto child = build_operator(*agg.children().front(), registry, scalars, externs, exec, nullptr);
    if (!child.has_value()) {
        return std::unexpected(std::move(child.error()));
    }
    const auto recorded = std::make_shared<std::vector<RecordedAggregatePoison>>();
    const auto unknown = std::make_shared<std::vector<Chunk>>();
    // As the ordinary aggregate: a sum over no values is 0, and an aggregate
    // with no `by` is one group even over an empty input.
    auto aggregated = physical_executor_detail::zero_filling_sums(
        make_chunked_aggregate_operator(
            std::make_unique<PoisonRecordingOperator>(std::move(*child), agg, recorded, unknown),
            &agg.group_by(), &agg.aggregations(), exec, *parallelism, plan.aggregate.columns,
            AggregatePrefilter{}, nullptr),
        agg.aggregations());
    if (agg.group_by().empty()) {
        aggregated = std::make_unique<physical_executor_detail::OneGroupIfUngroupedOperator>(
            std::move(aggregated), &agg.aggregations());
    }
    auto output = materialize_operator(std::move(aggregated));
    if (!output.has_value()) {
        return std::unexpected(std::move(output.error()));
    }
    if (!recorded->empty()) {
        if (auto ok =
                poison_aggregate_recorded(*recorded, agg.group_by(), agg.aggregations(), *output);
            !ok) {
            return std::unexpected(std::move(ok.error()));
        }
    }
    if (!unknown->empty()) {
        // In input order, whatever order the chunks were pulled in.
        std::ranges::stable_sort(*unknown, [](const Chunk& a, const Chunk& b) {
            return std::pair{a.sequence, a.row_offset} < std::pair{b.sequence, b.row_offset};
        });
        std::vector<Table> parts;
        parts.reserve(unknown->size());
        for (auto& chunk : *unknown) {
            parts.push_back(chunk_to_table(std::move(chunk)));
        }
        std::vector<const Table*> pointers;
        pointers.reserve(parts.size());
        for (const auto& part : parts) {
            pointers.push_back(&part);
        }
        auto rows = parts.size() == 1 ? std::expected<Table, std::string>{std::move(parts.front())}
                                      : rbind_table(pointers);
        if (!rows.has_value()) {
            return std::unexpected(std::move(rows.error()));
        }
        auto expanded = expand_poisoned_keys(std::move(*output), *rows, agg.group_by(),
                                             agg.aggregations(), exec);
        if (!expanded.has_value()) {
            return std::unexpected(std::move(expanded.error()));
        }
        return make_table_source(std::move(*expanded));
    }
    return make_table_source(std::move(*output));
}

/// An aggregate whose inputs may be poisoned: streamed when every
/// aggregation reads every row of its group (`build_streaming_poison_aggregate`);
/// otherwise the whole-table kernel, then rule P5 over the poisoned rows.
auto build_poison_aggregate(const ir::AggregateNode& agg, const TableRegistry& registry,
                            const ScalarRegistry* scalars, const ExternRegistry* externs,
                            const ExecutionContext& exec)
    -> std::expected<OperatorPtr, std::string> {
    if (poison_optimizations()) {
        if (auto streamed =
                build_streaming_poison_aggregate(agg, registry, scalars, externs, exec)) {
            return std::move(*streamed);
        }
    }
    auto input = materialize_plan(*agg.children().front(), registry, scalars, externs, exec);
    if (!input.has_value()) {
        return std::unexpected(std::move(input.error()));
    }
    if (!agg.group_by().empty()) {
        auto keyed = aggregate_with_poisoned_keys(*input, agg.group_by(), agg.aggregations(), exec);
        if (!keyed.has_value()) {
            return std::unexpected(std::move(keyed.error()));
        }
        if (keyed->has_value()) {
            return make_table_source(std::move(**keyed));
        }
    }
    auto output = aggregate_table(*input, agg.group_by(), agg.aggregations(), &exec);
    if (!output.has_value()) {
        return std::unexpected(std::move(output.error()));
    }
    if (agg.group_by().empty() && output->rows() == 0 && !output->columns.empty()) {
        Table row;
        for (auto& entry : global_aggregate_of_empty(output->columns, agg.aggregations())) {
            row.add_column_shared(std::move(entry.name), std::move(entry.column),
                                  std::move(entry.validity));
        }
        output = std::move(row);
    }
    if (auto poisoned =
            poison_aggregate_groups(*input, agg.group_by(), agg.aggregations(), *output);
        !poisoned.has_value()) {
        return std::unexpected(std::move(poisoned.error()));
    }
    return make_table_source(std::move(*output));
}

/// A join's output in chunks: the kernel's result over the rows whose keys
/// are known, then the rows its poisoned keys add, a `PoisonJoinCursor` slice
/// at a time, each made only when the consumer asks for it.
class PoisonJoinOperator final : public Operator {
   public:
    PoisonJoinOperator(Table clean, PoisonJoinCursor rest)
        : clean_(std::move(clean)), rest_(std::move(rest)) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (clean_.has_value()) {
            // One slice ahead: the clean rows keep their ordering claim only
            // when nothing follows them.
            auto first = rest_.next();
            if (!first.has_value()) {
                return std::unexpected(std::move(first.error()));
            }
            ahead_ = std::move(*first);
            Table clean = std::move(*clean_);
            clean_.reset();
            if (ahead_.has_value()) {
                clean.set_properties({});
            }
            return emit(std::move(clean));
        }
        std::optional<Table> slice;
        if (ahead_.has_value()) {
            slice = std::move(ahead_);
            ahead_.reset();
        } else {
            auto made = rest_.next();
            if (!made.has_value()) {
                return std::unexpected(std::move(made.error()));
            }
            slice = std::move(*made);
        }
        if (!slice.has_value()) {
            return std::optional<Chunk>{};
        }
        return emit(std::move(*slice));
    }

   private:
    auto emit(Table table) -> std::expected<std::optional<Chunk>, std::string> {
        Chunk chunk;
        chunk.columns = std::move(table.columns);
        chunk.set_properties(table.properties());
        chunk.row_state = std::move(table.row_state);
        if (chunk.columns.empty()) {
            chunk.logical_rows = table.logical_rows;
        }
        chunk.sequence = sequence_++;
        return std::optional<Chunk>{std::move(chunk)};
    }

    std::optional<Table> clean_;
    PoisonJoinCursor rest_;
    std::optional<Table> ahead_;
    std::uint64_t sequence_ = 0;
};

/// A join whose inputs are materialized and may be poisoned: `join_tables`,
/// which moves each input row's poison to the output rows built from it. A
/// join that carries poisoned keys streams the rows they add
/// (`PoisonJoinOperator`).
auto poison_join_of_tables(const Table& left, const Table& right, const ir::JoinNode& join,
                           const ScalarRegistry* scalars, const ExecutionContext& exec)
    -> std::expected<OperatorPtr, std::string> {
    const ir::Expr* predicate = join.predicate().has_value() ? &*join.predicate() : nullptr;
    const auto run = [&](const Table& l, const Table& r) {
        return join_tables(l, r, join.kind(), join.keys(), predicate, scalars, join.suffix(),
                           join.null_match(), join.expect(), join.take(), join.asof());
    };
    if (ir::join_expands_poisoned_keys(join.kind(), predicate != nullptr, join.keys().size(),
                                       join.null_match(), join.expect(), join.take(),
                                       join.suffix())) {
        if (auto error =
                collect_join_inputs(left, right, join.kind(), join.keys(), predicate,
                                    join.null_match(), join.expect(), join.take(), join.suffix())) {
            return std::unexpected(std::move(*error));
        }
        const auto& grains = exec.operator_grain_policy;
        auto split = split_poisoned_keys(left, right, join.kind(), join.keys(), join.suffix(),
                                         {.rows = grains.poison_join_slice_rows,
                                          .bytes = grains.poison_join_slice_bytes,
                                          .index_bytes = grains.poison_join_index_bytes});
        if (!split.has_value()) {
            return std::unexpected(std::move(split.error()));
        }
        if (split->has_value()) {
            auto& parts = **split;
            auto clean = run(parts.left, parts.right);
            if (!clean.has_value()) {
                return std::unexpected(std::move(clean.error()));
            }
            return std::make_unique<PoisonJoinOperator>(std::move(*clean), std::move(parts.rest));
        }
    }
    auto output = run(left, right);
    if (!output.has_value()) {
        return std::unexpected(std::move(output.error()));
    }
    return make_table_source(std::move(*output));
}

/// Whether `chunk` holds no poison: no row state and no poisoned cell.
auto chunk_is_clean(const Chunk& chunk) -> bool {
    return chunk.row_state.empty() &&
           std::ranges::none_of(chunk.columns,
                                [](const ColumnEntry& entry) { return entry.validity.poisoned(); });
}

/// Whether `table` holds no poison: no row state and no poisoned cell.
auto table_is_clean(const Table& table) -> bool {
    return table.row_state.empty() &&
           std::ranges::none_of(table.columns,
                                [](const ColumnEntry& entry) { return entry.validity.poisoned(); });
}

/// The probe chunks of a poison join that hold poison, kept for
/// `PoisonProbeJoinOperator` while the clean ones stream past.
struct PoisonedProbeChunks {
    std::mutex mutex;
    std::vector<Chunk> chunks;
};

/// A poison join's probe side, as the ordinary streaming join reads it: each
/// chunk that holds no poison, renumbered in arrival order; every other one
/// is kept aside. Claims no order: a kept row comes after the rest.
class CleanProbeSource final : public Operator {
   public:
    CleanProbeSource(Chunk first, OperatorPtr rest, std::shared_ptr<PoisonedProbeChunks> kept)
        : first_(std::move(first)), rest_(std::move(rest)), kept_(std::move(kept)) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        while (true) {
            std::optional<Chunk> chunk;
            if (first_.has_value()) {
                chunk = std::move(first_);
                first_.reset();
            } else {
                auto pulled = rest_->next();
                if (!pulled.has_value()) {
                    return std::unexpected(std::move(pulled.error()));
                }
                chunk = std::move(*pulled);
            }
            if (!chunk.has_value()) {
                return std::optional<Chunk>{};
            }
            if (!chunk_is_clean(*chunk)) {
                // The join still learns the columns, once: it may index this
                // side, and every chunk may be kept.
                std::optional<Chunk> carrier;
                if (!carried_schema_) {
                    carried_schema_ = true;
                    carrier = empty_like(*chunk);
                }
                {
                    const std::scoped_lock lock(kept_->mutex);
                    kept_->chunks.push_back(std::move(*chunk));
                }
                if (!carrier.has_value()) {
                    continue;
                }
                chunk = std::move(carrier);
            } else {
                carried_schema_ = true;
            }
            chunk->set_properties({});
            chunk->sequence = sequence_++;
            chunk->row_offset = 0;
            return chunk;
        }
    }

   private:
    /// `chunk`'s columns with no rows and no poison.
    static auto empty_like(const Chunk& chunk) -> Chunk {
        Chunk out;
        for (const auto& entry : chunk.columns) {
            out.add_column(entry.name, make_gather_column(*entry.column, 0));
        }
        return out;
    }

    std::optional<Chunk> first_;
    OperatorPtr rest_;
    std::shared_ptr<PoisonedProbeChunks> kept_;
    std::uint64_t sequence_ = 0;
    bool carried_schema_ = false;
};

/// A poison join whose build side holds no poison, its probe side streamed
/// (`CleanProbeSource`): the ordinary streaming join's output for the clean
/// probe chunks, then the poison path (`poison_join_of_tables`) over the
/// kept ones, which indexes the build side once however many there are.
class PoisonProbeJoinOperator final : public Operator {
   public:
    PoisonProbeJoinOperator(OperatorPtr clean_join, std::shared_ptr<PoisonedProbeChunks> kept,
                            Table right, const ir::JoinNode& join, const ScalarRegistry* scalars,
                            const ExecutionContext& exec)
        : clean_join_(std::move(clean_join)),
          kept_(std::move(kept)),
          right_(std::move(right)),
          join_(join),
          scalars_(scalars),
          exec_(exec) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        while (clean_join_ != nullptr) {
            auto chunk = clean_join_->next();
            if (!chunk.has_value()) {
                return std::unexpected(std::move(chunk.error()));
            }
            if (chunk->has_value()) {
                // An empty chunk is held back: when every probe row was kept,
                // the output is the whole-table join's, claims included.
                if ((*chunk)->rows() == 0) {
                    if (!carrier_.has_value()) {
                        carrier_ = std::move(**chunk);
                    }
                    continue;
                }
                streamed_rows_ += (*chunk)->rows();
                return emit(std::move(**chunk));
            }
            clean_join_.reset();
            std::vector<Chunk> kept;
            {
                const std::scoped_lock lock(kept_->mutex);
                kept = std::move(kept_->chunks);
            }
            if (kept.empty()) {
                break;
            }
            auto left = materialize_operator(std::make_unique<KeptChunkSource>(std::move(kept)));
            if (!left.has_value()) {
                return std::unexpected(std::move(left.error()));
            }
            auto rest = poison_join_of_tables(*left, right_, join_, scalars_, exec_);
            if (!rest.has_value()) {
                return std::unexpected(std::move(rest.error()));
            }
            rest_ = std::move(*rest);
        }
        if (rest_ != nullptr) {
            auto chunk = rest_->next();
            if (!chunk.has_value()) {
                return std::unexpected(std::move(chunk.error()));
            }
            if (chunk->has_value()) {
                if (streamed_rows_ == 0) {
                    // Every probe row was kept: the whole-table join's output.
                    carrier_.reset();
                    return chunk;
                }
                return emit(std::move(**chunk));
            }
            rest_.reset();
        }
        // Nothing but empty chunks: one of them carries the schema.
        if (streamed_rows_ == 0 && carrier_.has_value()) {
            auto carrier = std::move(*carrier_);
            carrier_.reset();
            return emit(std::move(carrier));
        }
        return std::optional<Chunk>{};
    }

   private:
    /// The kept chunks, in the order they came.
    class KeptChunkSource final : public Operator {
       public:
        explicit KeptChunkSource(std::vector<Chunk> chunks) : chunks_(std::move(chunks)) {}
        [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
            if (next_ == chunks_.size()) {
                return std::optional<Chunk>{};
            }
            return std::optional<Chunk>{std::move(chunks_[next_++])};
        }

       private:
        std::vector<Chunk> chunks_;
        std::size_t next_ = 0;
    };

    auto emit(Chunk chunk) -> std::expected<std::optional<Chunk>, std::string> {
        chunk.set_properties({});
        chunk.sequence = sequence_++;
        chunk.row_offset = 0;
        return std::optional<Chunk>{std::move(chunk)};
    }

    OperatorPtr clean_join_;
    std::shared_ptr<PoisonedProbeChunks> kept_;
    Table right_;
    const ir::JoinNode& join_;
    const ScalarRegistry* scalars_;
    const ExecutionContext& exec_;
    OperatorPtr rest_;
    std::uint64_t sequence_ = 0;
    std::size_t streamed_rows_ = 0;
    std::optional<Chunk> carrier_;
};

/// Whether `props` claims nothing about the rows.
auto claims_nothing(const TableProperties& props) -> bool {
    return !props.ordering().has_value() && !props.time_index().has_value() &&
           props.grouped_by().empty();
}

/// `first`, then the rest of `rest`'s chunks, unchanged.
class PrependedSource final : public Operator {
   public:
    PrependedSource(std::optional<Chunk> first, OperatorPtr rest)
        : first_(std::move(first)), rest_(std::move(rest)) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (first_.has_value()) {
            auto chunk = std::move(first_);
            first_.reset();
            return chunk;
        }
        if (done_) {
            return std::optional<Chunk>{};
        }
        return rest_->next();
    }

    /// Set when `first` was the end of the stream.
    void mark_done() { done_ = true; }

   private:
    std::optional<Chunk> first_;
    OperatorPtr rest_;
    bool done_ = false;
};

/// The ordinary streaming join `plan` describes for `join`, its probe side
/// `left` (`CleanProbeSource`) and its build side `right` materialized.
auto clean_streaming_join(const physical::Plan& plan, const ir::JoinNode& join, OperatorPtr left,
                          Table right, const ExecutionContext& exec)
    -> std::expected<OperatorPtr, std::string> {
    const physical::JoinPlan& jp = plan.join;
    // No streamed-left key filter: a poisoned key's row must reach the join.
    if (jp.branch == physical::JoinBranch::SemiAnti) {
        return make_chunked_semi_anti_join_operator(
            std::move(left), make_table_source(std::move(right)), join.kind(), &join.keys(), &exec);
    }
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): `streams_probe` checked it.
    const physical::StreamingJoinNodes& nodes = *plan.streaming_join;
    // `resolved_join_parallelism(nodes, exec)`, which this namespace cannot name.
    const auto parallelism = physical_executor_detail::resolve_join_parallelism(
        {.build = nodes.build.parallelism, .probe = nodes.probe.parallelism}, exec);
    if (jp.branch == physical::JoinBranch::SingleKeyLeft) {
        return make_scheduled_chunked_left_join_operator(
            std::move(left), std::move(right), &join.keys(), exec, join.suffix(),
            &join.pending_order(), parallelism, nodes.columns);
    }
    return make_scheduled_chunked_inner_join_operator(
        std::move(left), std::move(right), &join.keys(), exec, join.suffix(), &join.pending_order(),
        parallelism, nodes.columns);
}

/// Whether the planner streams `join` (`plan`) through an operator
/// `clean_streaming_join` builds.
auto streams_probe(const physical::Plan& plan) -> bool {
    const physical::JoinPlan& jp = plan.join;
    if (!plan.migrated || jp.strategy != physical::JoinStrategy::StreamingProbe) {
        return false;
    }
    switch (jp.branch) {
        case physical::JoinBranch::SemiAnti:
            return true;
        case physical::JoinBranch::SingleKeyInner:
        case physical::JoinBranch::PairIntInner:
        case physical::JoinBranch::SingleKeyLeft:
            return plan.streaming_join.has_value();
        default:
            return false;
    }
}

/// A join whose inputs may be poisoned. A join that carries poisoned keys
/// and that the planner would stream streams its probe side as the poison
/// filter does: its build side materialized, the probe chunks without poison
/// take the ordinary streaming join, and the rest the poison path after them
/// (`PoisonProbeJoinOperator`). A build side that holds poison, or a probe
/// side that is one table already (its first chunk makes a claim) or empty,
/// is materialized for `poison_join_of_tables`, as is every other join:
/// left first, then right.
auto build_poison_join(const ir::JoinNode& join, const TableRegistry& registry,
                       const ScalarRegistry* scalars, const ExternRegistry* externs,
                       const ExecutionContext& exec) -> std::expected<OperatorPtr, std::string> {
    const auto whole = [&](OperatorPtr left_op,
                           const Table& right) -> std::expected<OperatorPtr, std::string> {
        auto left = materialize_operator(std::move(left_op));
        if (!left.has_value()) {
            return std::unexpected(std::move(left.error()));
        }
        return poison_join_of_tables(*left, right, join, scalars, exec);
    };
    const physical::Plan plan = physical::plan_physical(
        join, registry, externs, physical::deferred_source_schemas(exec.deferred_scans),
        exec.deferred_scans);
    if (!ir::join_expands_poisoned_keys(join.kind(), join.predicate().has_value(),
                                        join.keys().size(), join.null_match(), join.expect(),
                                        join.take(), join.suffix()) ||
        !streams_probe(plan) || !poison_optimizations()) {
        auto left = materialize_plan(*join.children()[0], registry, scalars, externs, exec);
        if (!left.has_value()) {
            return std::unexpected(std::move(left.error()));
        }
        auto right = materialize_plan(*join.children()[1], registry, scalars, externs, exec);
        if (!right.has_value()) {
            return std::unexpected(std::move(right.error()));
        }
        return poison_join_of_tables(*left, *right, join, scalars, exec);
    }
    // The left's first chunk, then the right. Errors are reported as the
    // whole-table path reports them, the left's first: a right that fails
    // drains the left, so a panic the left collects later still wins.
    auto left_op = build_operator(*join.children()[0], registry, scalars, externs, exec, nullptr);
    if (!left_op.has_value()) {
        return std::unexpected(std::move(left_op.error()));
    }
    auto first = (*left_op)->next();
    if (!first.has_value()) {
        return std::unexpected(std::move(first.error()));
    }
    auto right = materialize_plan(*join.children()[1], registry, scalars, externs, exec);
    if (!right.has_value()) {
        if (first->has_value()) {
            auto rest = materialize_operator(std::move(*left_op));
            if (!rest.has_value()) {
                return std::unexpected(std::move(rest.error()));
            }
        }
        return std::unexpected(std::move(right.error()));
    }
    if (!first->has_value() || !claims_nothing((*first)->properties()) || !table_is_clean(*right)) {
        const bool ended = !first->has_value();
        auto source = std::make_unique<PrependedSource>(std::move(*first), std::move(*left_op));
        if (ended) {
            source->mark_done();
        }
        return whole(std::move(source), *right);
    }
    auto kept = std::make_shared<PoisonedProbeChunks>();
    auto source = std::make_unique<CleanProbeSource>(std::move(**first), std::move(*left_op), kept);
    // The streaming join takes a copy; the poison path keeps this one.
    auto clean = clean_streaming_join(plan, join, std::move(source), *right, exec);
    if (!clean.has_value()) {
        return std::unexpected(std::move(clean.error()));
    }
    return std::make_unique<PoisonProbeJoinOperator>(std::move(*clean), std::move(kept),
                                                     std::move(*right), join, scalars, exec);
}

/// A grouped update whose input or fields may hold poison: its input
/// materialized, then `grouped_update_carrying_poison`.
auto build_poison_grouped_update(const ir::UpdateNode& update, const TableRegistry& registry,
                                 const ScalarRegistry* scalars, const ExternRegistry* externs,
                                 const ExecutionContext& exec)
    -> std::expected<OperatorPtr, std::string> {
    auto input = materialize_plan(*update.children().front(), registry, scalars, externs, exec);
    if (!input.has_value()) {
        return std::unexpected(std::move(input.error()));
    }
    if (update.guard() != nullptr && !update.tuple_fields().empty()) {
        // Its tuple fields as the fields they are, before the route.
        auto fielded =
            field_guarded_tuples(std::move(*input), update, registry, scalars, externs, exec);
        if (!fielded) {
            return std::unexpected(std::move(fielded.error()));
        }
        auto output = grouped_update_carrying_poison(std::move(fielded->input), *fielded->update,
                                                     scalars, externs, exec);
        if (!output.has_value()) {
            return std::unexpected(std::move(output.error()));
        }
        auto dropped = drop_hidden_columns(*output, fielded->hidden);
        if (!dropped.has_value()) {
            return std::unexpected(std::move(dropped.error()));
        }
        return make_table_source(std::move(*dropped));
    }
    auto output = grouped_update_carrying_poison(std::move(*input), update, scalars, externs, exec);
    if (!output.has_value()) {
        return std::unexpected(std::move(output.error()));
    }
    return make_table_source(std::move(*output));
}

/// A `window` clause whose update's input or fields may hold poison: its
/// source materialized, then `window_update_carrying_poison`.
auto build_poison_window(const ir::WindowNode& window, const TableRegistry& registry,
                         const ScalarRegistry* scalars, const ExternRegistry* externs,
                         const ExecutionContext& exec) -> std::expected<OperatorPtr, std::string> {
    const auto& update = ir::node_cast<ir::UpdateNode>(*window.children().front());
    auto source = materialize_plan(*update.children().front(), registry, scalars, externs, exec);
    if (!source.has_value()) {
        return std::unexpected(std::move(source.error()));
    }
    auto output = window_update_carrying_poison(*source, window, update, scalars, externs, exec);
    if (!output.has_value()) {
        return std::unexpected(std::move(output.error()));
    }
    return make_table_source(std::move(*output));
}

auto build_operator_impl(const ir::Node& node, const TableRegistry& registry,
                         const ScalarRegistry* scalars, const ExternRegistry* externs,
                         const ExecutionContext& exec, ModelResult* model_out)
    -> std::expected<OperatorPtr, std::string> {
    if (node.kind() == ir::NodeKind::Window && ir::node_cast<ir::WindowNode>(node).carry_poison() &&
        node.children().size() == 1 && node.children().front()->kind() == ir::NodeKind::Update &&
        node.children().front()->children().size() == 1) {
        return build_poison_window(ir::node_cast<ir::WindowNode>(node), registry, scalars, externs,
                                   exec);
    }
    if (node.kind() == ir::NodeKind::Update && ir::node_cast<ir::UpdateNode>(node).carry_poison() &&
        node.children().size() == 1) {
        return build_poison_grouped_update(ir::node_cast<ir::UpdateNode>(node), registry, scalars,
                                           externs, exec);
    }
    if (node.kind() == ir::NodeKind::Join && ir::node_cast<ir::JoinNode>(node).carry_poison() &&
        node.children().size() == 2) {
        return build_poison_join(ir::node_cast<ir::JoinNode>(node), registry, scalars, externs,
                                 exec);
    }
    if (node.kind() == ir::NodeKind::Filter &&
        ir::filter_evaluates_poison(ir::node_cast<ir::FilterNode>(node)) &&
        !node.children().empty()) {
        return build_poison_filter(ir::node_cast<ir::FilterNode>(node), registry, scalars, externs,
                                   exec);
    }
    if (poison_filter_limit(node)) {
        return build_poison_filter_limit(node, registry, scalars, externs, exec);
    }
    if (node.kind() == ir::NodeKind::CollectPoison && node.children().size() == 1) {
        // Collected chunk by chunk, so the operators below still stream.
        const auto& collect = ir::node_cast<ir::CollectPoisonNode>(node);
        if (!poison_optimizations()) {
            auto input =
                materialize_plan(*node.children().front(), registry, scalars, externs, exec);
            if (!input.has_value()) {
                return std::unexpected(std::move(input.error()));
            }
            if (auto error = collect_poison_node(*input, collect.columns(), collect.all(),
                                                 collect.every_column())) {
                return std::unexpected(std::move(*error));
            }
            return make_table_source(std::move(*input));
        }
        auto child =
            build_operator(*node.children().front(), registry, scalars, externs, exec, model_out);
        if (!child.has_value()) {
            return std::unexpected(std::move(child.error()));
        }
        return physical_executor_detail::make_collect_poison_operator(
            std::move(*child), &collect.columns(), collect.all(), collect.every_column());
    }
    if (node.kind() == ir::NodeKind::Order &&
        ir::node_cast<ir::OrderNode>(node).unplaces_poisoned_keys() &&
        node.children().size() == 1) {
        // Rare (a `panic` reaches a sort key), so the whole table.
        auto input = materialize_plan(*node.children().front(), registry, scalars, externs, exec);
        if (!input.has_value()) {
            return std::unexpected(std::move(input.error()));
        }
        auto sorted =
            order_unplacing_poisoned_keys(*input, ir::node_cast<ir::OrderNode>(node).keys(), exec);
        if (!sorted.has_value()) {
            return std::unexpected(std::move(sorted.error()));
        }
        return make_table_source(std::move(*sorted));
    }
    if (node.kind() == ir::NodeKind::Aggregate &&
        ir::node_cast<ir::AggregateNode>(node).carry_poison()) {
        return build_poison_aggregate(ir::node_cast<ir::AggregateNode>(node), registry, scalars,
                                      externs, exec);
    }
    // Not through the physical planner over an aggregate that carries
    // poison: each operator is built over its child's operator, so that
    // aggregate is built by the branch above.
    const bool unplanned = feeds_poison_breaker(node);
    // Physical-plan seam (src/runtime/CONTRACTS.md section 0). One plan
    // per node, and it describes the whole map chain or migrated breaker. The
    // executor below is also callable with an already-built plan, which makes
    // plan-edge mutation tests exercise the same consumer production uses.
    const physical::Plan plan = physical::plan_physical(
        node, registry, externs, physical::deferred_source_schemas(exec.deferred_scans),
        exec.deferred_scans);
    if (plan.migrated && !unplanned) {
        return build_operator_from_physical_plan(plan, node, registry, scalars, externs, exec,
                                                 model_out);
    }
    // Counted in every mode. It used to fire only when the query could not fan
    // out, so at two cores or more the backlog read as empty -- a migration
    // counter that reports nothing on the configuration everything is measured
    // on. The seam visits each node once, so there is nothing to double count;
    // the test asserts the two modes agree.
    physical::note_materialized_call(plan.reason, node.kind());

    // A deferred lazy scan can be streamed instead of materialized. Everything
    // else — a registered table, a source with no unit decomposition — falls
    // through to the whole-table path at the bottom of this function, so
    // declining here costs nothing but the whole-table behaviour.
    if (node.kind() == ir::NodeKind::Scan && exec.stream_scans) {
        const auto& scan = ir::node_cast<ir::ScanNode>(node);
        if (!registry.contains(scan.source_name())) {
            // A null filter slot is what distinguishes a scan registered for
            // streaming from a deferred *probe* scan. A probe's decode belongs
            // to the join above it, which publishes build-side key bounds into
            // that slot first; streaming it here would decode it before those
            // bounds exist. See `deferred_probe_scan_of`, which draws the same
            // line from the other side.
            if (const auto* deferred = exec.deferred_scan(scan.source_name());
                deferred != nullptr && deferred->filter == nullptr) {
                auto units = deferred_scan_units(*deferred);
                if (units.size() > 1) {
                    if (exec.can_fan_out() &&
                        pipeline_executor_detail::scan_pipeline_worker_count(units.size()) > 0) {
                        return pipeline_executor_detail::build_pipelined_scan(
                            {}, false, *deferred, std::move(units), scalars, externs, exec);
                    }
                    return pipeline_executor_detail::make_deferred_scan_source(
                        *deferred, std::move(units), exec);
                }
            }
        }
    }

    if (node.kind() == ir::NodeKind::Filter) {
        const auto& filter = ir::node_cast<ir::FilterNode>(node);
        if (filter.children().empty()) {
            return std::unexpected("filter node missing child");
        }
        // A predicate that reads other rows (`cumsum(x) == 7`) reads them all:
        // the filter runs over its input whole, not a chunk at a time, which
        // would start each chunk afresh (`map_kernel_capability` makes it a
        // breaker).
        if (!map_kernel_capability(node).has_value()) {
            auto input =
                materialize_plan(*filter.children().front(), registry, scalars, externs, exec);
            if (!input.has_value()) {
                return std::unexpected(std::move(input.error()));
            }
            // A `rank` below the predicate's top runs as a stage of its own
            // (`ir::stage_filter_predicate`), which the filter that runs
            // stages does; the expression evaluator runs `rank` only whole.
            auto kept = holds_unplaced_rank(filter.predicate())
                            ? filter_keeping_row_poison(*input, filter.predicate(),
                                                        ColumnEvalCtx{.scalars = scalars,
                                                                      .externs = externs,
                                                                      .window = std::nullopt,
                                                                      .exec = &exec},
                                                        filter.carry_row_poison())
                            : filter_table(*input, filter.predicate(), scalars, externs);
            if (!kept.has_value()) {
                return std::unexpected(std::move(kept.error()));
            }
            return make_table_source(std::move(*kept));
        }
        // Over a poison breaker, whose rows may come a slice at a time, a
        // filter that is not chunkwise (a column extern sees all rows of its
        // clause, SPEC 11.3) runs over its input whole.
        if (unplanned && !ir::is_chunkwise_step(filter)) {
            auto input =
                materialize_plan(*filter.children().front(), registry, scalars, externs, exec);
            if (!input.has_value()) {
                return std::unexpected(std::move(input.error()));
            }
            return pipeline_executor_detail::build_row_local_map_operator(
                node, make_table_source(std::move(*input)), scalars, externs, exec, false);
        }
        auto child_op =
            build_operator(*filter.children().front(), registry, scalars, externs, exec, model_out);
        if (!child_op.has_value()) {
            return std::unexpected(std::move(child_op.error()));
        }
        return pipeline_executor_detail::build_row_local_map_operator(
            node, std::move(child_op.value()), scalars, externs, exec, false);
    }

    if (node.kind() == ir::NodeKind::Project) {
        const auto& project = ir::node_cast<ir::ProjectNode>(node);
        if (project.children().empty()) {
            return std::unexpected("project node missing child");
        }
        auto child_op = build_operator(*project.children().front(), registry, scalars, externs,
                                       exec, model_out);
        if (!child_op.has_value()) {
            return std::unexpected(std::move(child_op.error()));
        }
        return pipeline_executor_detail::build_row_local_map_operator(
            node, std::move(child_op.value()), scalars, externs, exec, false);
    }

    // An update over a poison breaker streams when it is chunkwise; any
    // other is the materialized fallback below.
    if (unplanned && node.kind() == ir::NodeKind::Update && node.children().size() == 1 &&
        ir::is_chunkwise_step(node)) {
        auto child_op =
            build_operator(*node.children().front(), registry, scalars, externs, exec, model_out);
        if (!child_op.has_value()) {
            return std::unexpected(std::move(child_op.error()));
        }
        return pipeline_executor_detail::build_row_local_map_operator(
            node, std::move(child_op.value()), scalars, externs, exec, false);
    }

    // No FilterHead / FilterTail branch: fused Head(Filter(x)) / Tail(Filter(x))
    // (canonicalize R7/R8) is a migrated plan built by
    // `build_physical_filter_head_tail` at the seam above.

    if (node.kind() == ir::NodeKind::Rename) {
        const auto& rename = ir::node_cast<ir::RenameNode>(node);
        if (rename.children().empty()) {
            return std::unexpected("rename node missing child");
        }
        auto child_op =
            build_operator(*rename.children().front(), registry, scalars, externs, exec, model_out);
        if (!child_op.has_value()) {
            return std::unexpected(std::move(child_op.error()));
        }
        return pipeline_executor_detail::build_row_local_map_operator(
            node, std::move(child_op.value()), scalars, externs, exec, false);
    }

    if (node.kind() == ir::NodeKind::ExternCall && externs != nullptr) {
        const auto& ec = ir::node_cast<ir::ExternCallNode>(node);
        const auto* fn = externs->find(ec.callee());
        if (fn != nullptr && fn->chunked_table_func) {
            // Arguments that do not evaluate fall through to the eager call,
            // which reports why.
            if (auto args = evaluate_extern_args(ec.args(), scalars, externs); args.has_value()) {
                auto op = fn->chunked_table_func(*args);
                if (op.has_value()) {
                    // An extern source may build each chunk over its own
                    // Categorical dictionary; the operators above assume one.
                    return std::make_unique<CategoricalUnifyingOperator>(std::move(op.value()));
                }
            }
        }
    }

    // No Distinct branch: every Distinct is a migrated plan, built by
    // `build_physical_distinct` at the seam above.

    // No Order branch: every Order is a migrated plan, built by
    // `build_physical_order` at the seam above. Unlike the join and the
    // aggregate there is no eligibility gate to relay -- one operator handles
    // every Order -- so the plan has nothing to decide and says only that this
    // node is an ordering breaker.

    // No Aggregate branch: `MaterializeAll` (Median, Quantile, Ewma) falls
    // through to the whole-table path below exactly as it always did, and every
    // other aggregate is a migrated plan built by `build_physical_aggregate` at
    // the seam above.

    // No TopK / Head / Tail branch: each is a migrated plan built at the seam
    // above (`build_physical_topk` / `build_physical_head` / `build_physical_tail`).
    // TopK stays a serial bounded-heap select (O(n log k)); Tail materializes
    // and calls `tail_table`; the plan just records that they are breakers.

    // Every other node kind is a materialized-call fallback: not migrated by
    // `plan_physical`, counted just above, and executed by `run_materialized_node`
    // rather than a per-kind branch. `build_materialized_fallback` still builds
    // the breaker's direct children through the physical path (fused parallel
    // scan, streaming join), so the switch's 15 hand-synced branches collapse
    // to one without regressing a filtered/projected input. Construct / Stream /
    // Program (preamble), Model (`model_out`), and the reshape / stat / window /
    // update / matmul / materializing-join kinds all resolve there.
    // `physical_fallbacks_for(kind)` buckets the backlog so a kind can later be
    // lifted to a migrated breaker-over-pipeline the way Join / Aggregate /
    // Order were. Scan is handled as a source by the caller.
    return build_materialized_fallback(node, registry, scalars, externs, exec, model_out);
}

}  // namespace

auto build_pipeline_source(const physical::Plan& pipeline, const TableRegistry& registry,
                           const ScalarRegistry* scalars, const ExternRegistry* externs,
                           const ExecutionContext& exec, ModelResult* model_out,
                           const ir::Node* input_node) -> std::expected<OperatorPtr, std::string> {
    const ir::Node& node = *pipeline.source_node;
    const ir::Node& input = input_node == nullptr ? node : *input_node;
    // A filter over a grouped aggregate hands the aggregate the comparisons it
    // can decide on its own groups (aggregate_prefilter.hpp). The filter step
    // still runs, so this changes which groups are emitted, never which rows
    // the pipeline returns.
    AggregatePrefilter prefilter = aggregate_prefilter_for_source(pipeline, scalars);
    // The steps from the source up to `input`, which a morsel run bounded from
    // below by a bare update (`Filter(Update(Aggregate))`) asks for as its
    // input. They are composed here, over the prefiltered aggregate, exactly
    // as the serial composer would compose them.
    std::size_t input_step = pipeline.steps.size();
    if (&input != &node) {
        const auto found = std::ranges::find(pipeline.steps, &input, &MapStep::node);
        input_step = static_cast<std::size_t>(found - pipeline.steps.begin());
        if (found == pipeline.steps.end()) {
            prefilter.clear();
        }
    }
    if (prefilter.empty()) {
        return build_operator(input, registry, scalars, externs, exec, model_out);
    }
    const physical::Plan plan = physical::plan_physical(
        node, registry, externs, physical::deferred_source_schemas(exec.deferred_scans),
        exec.deferred_scans);
    if (!plan.migrated || plan.root != &node || !plan.aggregate.describes) {
        return build_operator(input, registry, scalars, externs, exec, model_out);
    }
    const auto build = [&] {
        physical::note_map_pipeline_executed();
        auto op = physical_executor_detail::build_physical_aggregate(
            plan, node, registry, scalars, externs, exec, model_out, prefilter);
        if (!op.has_value()) {
            return op;
        }
        return std::expected<OperatorPtr, std::string>(physical_executor_detail::zero_filling_sums(
            std::move(*op), ir::node_cast<ir::AggregateNode>(node).aggregations()));
    };
    std::expected<OperatorPtr, std::string> result;
    if (exec.execution_profile == nullptr) {
        result = build();
    } else {
        auto* entry = execution_profile_entry(exec.execution_profile, node);
        {
            const ExecutionProfileScope scope(entry, ProfilePhase::Build);
            result = build();
        }
        if (result.has_value()) {
            result = profile_operator(std::move(result.value()), exec.execution_profile, node);
        }
    }
    for (std::size_t index = pipeline.steps.size(); index-- > input_step && result.has_value();) {
        const MapStep& step = pipeline.steps[index];
        result = step.factory(step, std::move(result.value()), scalars, externs, exec,
                              &pipeline.source_signature, false);
        if (result.has_value() && exec.execution_profile != nullptr) {
            result =
                profile_operator(std::move(result.value()), exec.execution_profile, *step.node);
        }
    }
    return result;
}

auto build_operator(const ir::Node& node, const TableRegistry& registry,
                    const ScalarRegistry* scalars, const ExternRegistry* externs,
                    const ExecutionContext& exec, ModelResult* model_out)
    -> std::expected<OperatorPtr, std::string> {
    if (!exec.operator_grain_policy.valid()) {
        return std::unexpected(
            "operator grain policy requires positive grains and an ordered map band");
    }
    if ((exec.join_threshold_policy && !exec.join_threshold_policy->valid()) ||
        exec.radix_sort_min_rows == 0) {
        return std::unexpected("join/sort thresholds must be positive");
    }
    if (exec.execution_profile == nullptr) {
        return build_operator_impl(node, registry, scalars, externs, exec, model_out);
    }
    auto* entry = execution_profile_entry(exec.execution_profile, node);
    std::expected<OperatorPtr, std::string> result;
    {
        const ExecutionProfileScope scope(entry, ProfilePhase::Build);
        result = build_operator_impl(node, registry, scalars, externs, exec, model_out);
    }
    if (!result.has_value()) {
        return result;
    }
    return profile_operator(std::move(result.value()), exec.execution_profile, node);
}

}  // namespace ibex::runtime
