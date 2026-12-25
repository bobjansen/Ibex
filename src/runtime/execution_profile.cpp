// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/asof.hpp>
#include <ibex/format.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <expected>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "execution_profile_internal.hpp"

namespace ibex::runtime {

struct ExecutionProfileEntry {
    std::uint64_t node_id = 0;
    std::string label;
    std::atomic<std::uint64_t> build_self_ns{0};
    std::atomic<std::uint64_t> next_self_ns{0};
    std::atomic<std::uint64_t> pool_next_ns{0};
    std::atomic<std::uint64_t> source_self_ns{0};
    std::atomic<std::uint64_t> pool_source_ns{0};
    std::atomic<std::uint64_t> span_ns{0};
    std::atomic<std::uint64_t> pool_work_ns{0};
    std::atomic<std::uint64_t> calls{0};
    std::atomic<std::uint64_t> chunks{0};
    std::atomic<std::uint64_t> rows{0};
    std::atomic<std::uint64_t> pool_thread_calls{0};
    std::atomic<std::uint64_t> pool_tasks{0};
    /// Fork-join round trips this operator issued: one per `WorkerPool::submit`,
    /// since every batch is waited on before its captures die.
    std::atomic<std::uint64_t> barriers{0};
    /// Wall time the SUBMITTING thread spent parked inside `Batch::wait()`.
    ///
    /// This is neither serial work nor parallel work — it is the barrier tax,
    /// and it is the number that says whether a scheduler whose `join`
    /// participates in the queue (instead of blocking a thread) has anything to
    /// reclaim. It is a subset of the enclosing scope's self time, which is why
    /// the summary subtracts it rather than adding it.
    std::atomic<std::uint64_t> barrier_wait_ns{0};
    /// Time that ran on a STAGE thread — `PipelinedStageOperator`'s producer.
    /// Diagnostic only, and excluded from the self/serial totals for the same
    /// reason `pool_next_ns` is: it did not run on the calling thread.
    std::atomic<std::uint64_t> stage_self_ns{0};
    /// Calling-thread time parked on a pipeline ring. See `RingWaitScope`.
    std::atomic<std::uint64_t> ring_wait_ns{0};
    /// STAGE-thread time parked on this operator's child ring — idle inside
    /// `stage_self_ns`, and subtracted from it for the same reason
    /// `ring_wait_ns` is subtracted from `next_self_ns`.
    std::atomic<std::uint64_t> stage_ring_wait_ns{0};
    std::atomic<std::uint64_t> pool_idle_ns{0};
};

struct ExecutionProfileState::Impl {
    Impl(std::size_t budget, bool should_report)
        : worker_budget(budget == 0 ? 1 : budget), report(should_report) {}

    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
    // Baseline for "pool threads parked with nothing queued". Taken at
    // construction so the window is the query's, not the process's — between
    // queries the whole pool is parked, and that idle belongs to nobody.
    IdleSample pool_idle_begin = sample_pool_idle();
    // The stage thread's two intervals. `live` is the denominator: a stage
    // thread's existence is its work plus its backpressure park, so
    // `stage_self_ms + stage_park_ms` should exhaust `stage_live_ms`.
    IdleSample stage_park_begin_sample = sample_stage_park();
    IdleSample stage_live_begin_sample = sample_stage_live();
    std::size_t worker_budget = 1;
    bool report = true;
    mutable std::mutex mutex;
    std::map<std::pair<std::uint64_t, std::string>, std::unique_ptr<ExecutionProfileEntry>> entries;
};

namespace {

thread_local ExecutionProfileScope::Frame* current_frame = nullptr;

// A pool worker's accumulated backpressure park, drained by `run_task`.
thread_local std::uint64_t t_pool_park_ns = 0;

[[nodiscard]] auto ns_since(std::chrono::steady_clock::time_point start) -> std::uint64_t {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                          std::chrono::steady_clock::now() - start)
                                          .count());
}

[[nodiscard]] auto node_kind_name(ir::NodeKind kind) -> std::string_view {
    using enum ir::NodeKind;
    switch (kind) {
        case Scan:
            return "scan";
        case Filter:
            return "filter";
        case Project:
            return "project";
        case Distinct:
            return "distinct";
        case Order:
            return "order";
        case Head:
            return "head";
        case Tail:
            return "tail";
        case Aggregate:
            return "aggregate";
        case Update:
            return "update";
        case Rename:
            return "rename";
        case Window:
            return "window";
        case Resample:
            return "resample";
        case AsTimeframe:
            return "as_timeframe";
        case Index:
            return "index";
        case Ascribe:
            return "ascribe";
        case CollectPoison:
            return "collect_poison";
        case Columns:
            return "columns";
        case ExternCall:
            return "extern";
        case Join:
            return "join";
        case Melt:
            return "melt";
        case Dcast:
            return "dcast";
        case Stream:
            return "stream";
        case Construct:
            return "construct";
        case Program:
            return "program";
        case Cov:
            return "cov";
        case Corr:
            return "corr";
        case Transpose:
            return "transpose";
        case Matmul:
            return "matmul";
        case Rbind:
            return "rbind";
        case Model:
            return "model";
        case FilterHead:
            return "filter_head";
        case FilterTail:
            return "filter_tail";
        case TopK:
            return "topk";
        case Map:
            return "map";
    }
    return "unknown";
}

[[nodiscard]] auto join_kind_name(const ir::JoinNode& join) -> std::string_view {
    using enum ir::JoinKind;
    switch (join.kind()) {
        case Inner:
            return "inner";
        case Left:
            return "left";
        case Right:
            return "right";
        case Outer:
            return "outer";
        case Semi:
            return "semi";
        case Anti:
            return "anti";
        case Cross:
            return "cross";
        case Asof:
            switch (join.asof().direction) {
                case AsofDirection::Backward:
                    return "asof";
                case AsofDirection::Forward:
                    return "forward asof";
                case AsofDirection::Nearest:
                    return "nearest";
            }
            break;
    }
    return "unknown";
}

[[nodiscard]] auto node_label(const ir::Node& node) -> std::string {
    if (node.kind() == ir::NodeKind::Scan) {
        const auto& scan = ir::node_cast<ir::ScanNode>(node);
        return ibex::formatting::format("scan {}", scan.source_name());
    }
    if (node.kind() == ir::NodeKind::ExternCall) {
        const auto& call = ir::node_cast<ir::ExternCallNode>(node);
        return ibex::formatting::format("extern {}", call.callee());
    }
    if (node.kind() == ir::NodeKind::Join) {
        const auto& join = ir::node_cast<ir::JoinNode>(node);
        return ibex::formatting::format("join {} keys={}", join_kind_name(join),
                                        join.keys().size());
    }
    if (node.kind() == ir::NodeKind::Aggregate) {
        const auto& aggregate = ir::node_cast<ir::AggregateNode>(node);
        return ibex::formatting::format("aggregate keys={} aggs={}", aggregate.group_by().size(),
                                        aggregate.aggregations().size());
    }
    return std::string(node_kind_name(node.kind()));
}

class ProfiledOperator final : public Operator {
   public:
    ProfiledOperator(OperatorPtr child, std::shared_ptr<ExecutionProfileState> profile,
                     ExecutionProfileEntry* entry)
        : child_(std::move(child)), profile_(std::move(profile)), entry_(entry) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        entry_->calls.fetch_add(1, std::memory_order_relaxed);
        if (on_worker_pool_thread()) {
            entry_->pool_thread_calls.fetch_add(1, std::memory_order_relaxed);
        }
        const ExecutionProfileScope scope(entry_, ProfilePhase::Next);
        auto result = child_->next();
        if (result.has_value() && result->has_value()) {
            entry_->chunks.fetch_add(1, std::memory_order_relaxed);
            entry_->rows.fetch_add((*result)->rows(), std::memory_order_relaxed);
        }
        return result;
    }

   private:
    OperatorPtr child_;
    // Owns every entry until the wrapped operator is destroyed.
    std::shared_ptr<ExecutionProfileState> profile_;
    ExecutionProfileEntry* entry_;
};

}  // namespace

struct ExecutionProfileScope::Frame {
    ExecutionProfileEntry* entry = nullptr;
    Frame* parent = nullptr;
    std::uint64_t child_ns = 0;
};

ExecutionProfileState::ExecutionProfileState(std::size_t worker_budget, bool report)
    : impl_(std::make_unique<Impl>(worker_budget, report)) {}

ExecutionProfileState::~ExecutionProfileState() noexcept {
    try {
        if (!impl_->report) {
            return;
        }
        const double total_ms = static_cast<double>(ns_since(impl_->start)) / 1.0e6;
        std::vector<ExecutionProfileEntry*> rows;
        {
            const std::scoped_lock lock(impl_->mutex);
            rows.reserve(impl_->entries.size());
            for (const auto& [_, entry] : impl_->entries) {
                rows.push_back(entry.get());
            }
        }
        std::ranges::sort(rows, [](const auto* a, const auto* b) {
            const auto cost = [](const auto* entry) {
                return entry->build_self_ns.load(std::memory_order_relaxed) +
                       entry->next_self_ns.load(std::memory_order_relaxed) +
                       entry->source_self_ns.load(std::memory_order_relaxed);
            };
            return cost(a) > cost(b);
        });
        const std::size_t budget = impl_->worker_budget;
        const auto summary = summarize_execution_profile(snapshot(), total_ms, budget);
        // `existing_worker_pool_size()`, not `process_worker_pool().size()`: the
        // latter constructs the pool as a side effect of asking. For a statement
        // that never otherwise touches the pool (a bare `extern fn` declaration,
        // say), that construction would happen HERE, after `pool_idle_begin` was
        // already sampled empty at construction -- so the new workers' own
        // thread-startup latency reads as idle time against a window whose
        // capacity is computed from that statement's near-zero wall time,
        // producing `pool_unqueued_ms` many multiples of `pool_capacity_ms`.
        // Reading a pool that was never created as zero threads (zero capacity)
        // is correct: the pool played no role in this window.
        const std::size_t pool_threads = existing_worker_pool_size();
        // Measured directly, rather than inferred as capacity-minus-accounted. Those
        // two agreeing is the whole point: `pool_unqueued_ms` is what the pool says
        // about itself, `pool_capacity_ms` is what the clock says was available, and
        // work + backpressure + unqueued should exhaust it. A shortfall means a
        // fourth bucket nothing is measuring — which this profiler has had four
        // times already, so the closure is printed rather than assumed.
        const auto window_ms = [](const IdleSample& begin, const IdleSample& end) {
            return static_cast<double>(idle_between(begin, end).count()) / 1.0e6;
        };
        const double pool_unqueued_ms = window_ms(impl_->pool_idle_begin, sample_pool_idle());
        const double pool_capacity_ms = total_ms * static_cast<double>(pool_threads);
        // The stage thread's own accounting, on the same closure principle: a
        // producer's park had no home at all before this — it sits outside every
        // profile scope, so unlike a worker's park there was nothing to subtract it
        // from. `stage_live_ms` is what makes the other two checkable.
        const double stage_park_ms = window_ms(impl_->stage_park_begin_sample, sample_stage_park());
        const double stage_live_ms = window_ms(impl_->stage_live_begin_sample, sample_stage_live());
        ibex::formatting::print(
            stderr,
            "operator profile: wall_ms={:.3f} entries={} workers={} self_ms={:.3f} "
            "serial_self_ms={:.3f} serial_fraction={:.3f} amdahl_ceiling={:.2f}x "
            "barriers={} barrier_wait_ms={:.3f} ring_wait_ms={:.3f} "
            "pool_work_ms={:.3f} pool_idle_ms={:.3f} pool_unqueued_ms={:.3f} "
            "pool_capacity_ms={:.3f} occupancy={:.3f} "
            "pool_threads={} stage_threads_peak={} stage_self_ms={:.3f} "
            "stage_park_ms={:.3f} stage_ring_wait_ms={:.3f} stage_live_ms={:.3f}\n",
            total_ms, rows.size(), budget, summary.self_ms, summary.serial_self_ms,
            summary.serial_fraction, summary.amdahl_ceiling, summary.barriers,
            summary.barrier_wait_ms, summary.ring_wait_ms, summary.pool_work_ms,
            summary.pool_idle_ms, pool_unqueued_ms, pool_capacity_ms, summary.occupancy,
            pool_threads, stage_thread_peak(), summary.stage_self_ms, stage_park_ms,
            summary.stage_ring_wait_ms, stage_live_ms);
        for (const auto* row : rows) {
            ExecutionProfileSnapshotRow occupancy_row;
            occupancy_row.span_ns = row->span_ns.load(std::memory_order_relaxed);
            occupancy_row.pool_work_ns = row->pool_work_ns.load(std::memory_order_relaxed);
            const double row_occupancy = profile_row_occupancy(occupancy_row, budget);
            ibex::formatting::print(
                stderr,
                "profile node={} op=\"{}\" build_self_ms={:.3f} next_self_ms={:.3f} "
                "source_self_ms={:.3f} span_ms={:.3f} pool_next_ms={:.3f} pool_source_ms={:.3f} "
                "pool_work_ms={:.3f} occupancy={:.3f} calls={} "
                "chunks={} rows={} pool_calls={} pool_tasks={} barriers={} barrier_wait_ms={:.3f} "
                "stage_self_ms={:.3f} ring_wait_ms={:.3f} pool_idle_ms={:.3f}\n",
                row->node_id, row->label,
                static_cast<double>(row->build_self_ns.load(std::memory_order_relaxed)) / 1.0e6,
                static_cast<double>(row->next_self_ns.load(std::memory_order_relaxed)) / 1.0e6,
                static_cast<double>(row->source_self_ns.load(std::memory_order_relaxed)) / 1.0e6,
                static_cast<double>(row->span_ns.load(std::memory_order_relaxed)) / 1.0e6,
                static_cast<double>(row->pool_next_ns.load(std::memory_order_relaxed)) / 1.0e6,
                static_cast<double>(row->pool_source_ns.load(std::memory_order_relaxed)) / 1.0e6,
                static_cast<double>(row->pool_work_ns.load(std::memory_order_relaxed)) / 1.0e6,
                row_occupancy, row->calls.load(std::memory_order_relaxed),
                row->chunks.load(std::memory_order_relaxed),
                row->rows.load(std::memory_order_relaxed),
                row->pool_thread_calls.load(std::memory_order_relaxed),
                row->pool_tasks.load(std::memory_order_relaxed),
                row->barriers.load(std::memory_order_relaxed),
                static_cast<double>(row->barrier_wait_ns.load(std::memory_order_relaxed)) / 1.0e6,
                static_cast<double>(row->stage_self_ns.load(std::memory_order_relaxed)) / 1.0e6,
                static_cast<double>(row->ring_wait_ns.load(std::memory_order_relaxed)) / 1.0e6,
                static_cast<double>(row->pool_idle_ns.load(std::memory_order_relaxed)) / 1.0e6);
        }
    } catch (...) {  // NOLINT(bugprone-empty-catch)
        // Profiling is diagnostic-only; teardown must not terminate a query
        // because formatting or allocating its optional report failed.
    }
}

auto profile_row_occupancy(const ExecutionProfileSnapshotRow& row, std::size_t workers) -> double {
    const std::size_t budget = workers == 0 ? 1 : workers;
    if (row.span_ns == 0) {
        return 0.0;
    }
    return static_cast<double>(row.pool_work_ns) /
           (static_cast<double>(row.span_ns) * static_cast<double>(budget));
}

auto summarize_execution_profile(const std::vector<ExecutionProfileSnapshotRow>& rows,
                                 double wall_ms, std::size_t workers) -> ExecutionProfileSummary {
    const std::size_t budget = workers == 0 ? 1 : workers;
    std::uint64_t self_total_ns = 0;
    std::uint64_t serial_self_ns = 0;
    std::uint64_t pool_total_ns = 0;
    std::uint64_t barrier_wait_total_ns = 0;
    std::uint64_t barrier_total = 0;
    std::uint64_t stage_total_ns = 0;
    std::uint64_t ring_wait_total_ns = 0;
    std::uint64_t stage_ring_wait_total_ns = 0;
    std::uint64_t pool_idle_total_ns = 0;
    for (const auto& row : rows) {
        // `pool_next_ns`/`pool_source_ns` are excluded from `self` on purpose,
        // not by omission: `source_self_ns`/`next_self_ns` already exclude
        // time this scope spent running ON a pool thread (see
        // `ExecutionProfileScope`'s destructor), so `self` here is exactly the
        // work that ran on the calling thread. `pool_work_ns` is a different,
        // coarser signal — how much worker time a `WorkerPool::submit` this
        // operator issued consumed. Folding the two together would count the
        // same parallelism from both axes for an operator that both ran a
        // scope on a pool thread AND submitted its own batch. It no longer
        // decides the serial split: `barrier_wait_ns` does that, per operator
        // and continuously, rather than by asking whether help arrived at all.
        const std::uint64_t self = row.build_self_ns + row.next_self_ns + row.source_self_ns;
        self_total_ns += self;
        pool_total_ns += row.pool_work_ns;
        pool_idle_total_ns += row.pool_idle_ns;
        // Barrier wait is a subset of self time — the submitting thread is
        // inside this scope while it is parked — so it is subtracted, never
        // added. Clamped because the two are sampled by different clocks and a
        // scope that ends mid-wait could otherwise go negative.
        // Both kinds of park are idle inside this scope's self time, so both are
        // subtracted. Clamped TOGETHER against `self`: they are disjoint in time
        // (a thread cannot be parked on both at once) but are sampled by
        // different clocks, and on unsigned arithmetic an overshoot would read
        // as an enormous serial fraction rather than a small error.
        const std::uint64_t parked_barrier = std::min(row.barrier_wait_ns, self);
        const std::uint64_t parked_ring = std::min(row.ring_wait_ns, self - parked_barrier);
        barrier_wait_total_ns += parked_barrier;
        ring_wait_total_ns += parked_ring;
        barrier_total += row.barriers;
        // A stage thread parked on its child's ring is idle INSIDE its own
        // scope, so subtract it here rather than reporting it as producer work.
        const std::uint64_t stage_parked = std::min(row.stage_ring_wait_ns, row.stage_self_ns);
        stage_total_ns += row.stage_self_ns - stage_parked;
        stage_ring_wait_total_ns += stage_parked;
        serial_self_ns += self - parked_barrier - parked_ring;
    }
    ExecutionProfileSummary summary;
    summary.self_ms = static_cast<double>(self_total_ns) / 1.0e6;
    summary.serial_self_ms = static_cast<double>(serial_self_ns) / 1.0e6;
    summary.pool_work_ms = static_cast<double>(pool_total_ns) / 1.0e6;
    summary.barrier_wait_ms = static_cast<double>(barrier_wait_total_ns) / 1.0e6;
    summary.barriers = barrier_total;
    summary.stage_self_ms = static_cast<double>(stage_total_ns) / 1.0e6;
    summary.ring_wait_ms = static_cast<double>(ring_wait_total_ns) / 1.0e6;
    summary.stage_ring_wait_ms = static_cast<double>(stage_ring_wait_total_ns) / 1.0e6;
    summary.pool_idle_ms = static_cast<double>(pool_idle_total_ns) / 1.0e6;
    summary.serial_fraction = self_total_ns == 0 ? 0.0
                                                 : static_cast<double>(serial_self_ns) /
                                                       static_cast<double>(self_total_ns);
    summary.amdahl_ceiling = summary.serial_fraction <= 0.0 ? 0.0 : 1.0 / summary.serial_fraction;
    summary.occupancy =
        wall_ms <= 0.0 ? 0.0 : summary.pool_work_ms / (wall_ms * static_cast<double>(budget));
    return summary;
}

auto ExecutionProfileState::entry(std::uint64_t node_id, std::string label)
    -> ExecutionProfileEntry* {
    const std::scoped_lock lock(impl_->mutex);
    const auto key = std::pair{node_id, label};
    auto [it, inserted] = impl_->entries.try_emplace(key);
    if (inserted) {
        it->second = std::make_unique<ExecutionProfileEntry>();
        it->second->node_id = node_id;
        it->second->label = std::move(label);
    }
    return it->second.get();
}

auto ExecutionProfileState::stage(std::string_view label) -> ExecutionProfileEntry* {
    return entry(0, std::string(label));
}

auto ExecutionProfileState::snapshot() const -> std::vector<ExecutionProfileSnapshotRow> {
    const std::scoped_lock lock(impl_->mutex);
    std::vector<ExecutionProfileSnapshotRow> out;
    out.reserve(impl_->entries.size());
    for (const auto& [_, row] : impl_->entries) {
        out.push_back(ExecutionProfileSnapshotRow{
            .node_id = row->node_id,
            .label = row->label,
            .build_self_ns = row->build_self_ns.load(std::memory_order_relaxed),
            .next_self_ns = row->next_self_ns.load(std::memory_order_relaxed),
            .source_self_ns = row->source_self_ns.load(std::memory_order_relaxed),
            .span_ns = row->span_ns.load(std::memory_order_relaxed),
            .pool_next_ns = row->pool_next_ns.load(std::memory_order_relaxed),
            .pool_source_ns = row->pool_source_ns.load(std::memory_order_relaxed),
            .pool_work_ns = row->pool_work_ns.load(std::memory_order_relaxed),
            .calls = row->calls.load(std::memory_order_relaxed),
            .chunks = row->chunks.load(std::memory_order_relaxed),
            .rows = row->rows.load(std::memory_order_relaxed),
            .pool_thread_calls = row->pool_thread_calls.load(std::memory_order_relaxed),
            .pool_tasks = row->pool_tasks.load(std::memory_order_relaxed),
            .barriers = row->barriers.load(std::memory_order_relaxed),
            .barrier_wait_ns = row->barrier_wait_ns.load(std::memory_order_relaxed),
            .stage_self_ns = row->stage_self_ns.load(std::memory_order_relaxed),
            .ring_wait_ns = row->ring_wait_ns.load(std::memory_order_relaxed),
            .stage_ring_wait_ns = row->stage_ring_wait_ns.load(std::memory_order_relaxed),
            .pool_idle_ns = row->pool_idle_ns.load(std::memory_order_relaxed),
        });
    }
    return out;
}

ExecutionProfileScope::ExecutionProfileScope(ExecutionProfileEntry* entry, ProfilePhase phase)
    : entry_(entry),
      phase_(phase),
      start_(entry == nullptr ? std::chrono::steady_clock::time_point{}
                              : std::chrono::steady_clock::now()) {
    if (entry_ == nullptr) {
        return;
    }
    frame_ = std::make_unique<Frame>();
    frame_->entry = entry_;
    frame_->parent = current_frame;
    current_frame = frame_.get();
}

ExecutionProfileScope::~ExecutionProfileScope() {
    if (entry_ == nullptr) {
        return;
    }
    const std::uint64_t elapsed = ns_since(start_);
    const std::uint64_t self = elapsed >= frame_->child_ns ? elapsed - frame_->child_ns : 0;
    if (phase_ == ProfilePhase::Build) {
        entry_->build_self_ns.fetch_add(self, std::memory_order_relaxed);
    } else if (phase_ == ProfilePhase::Source) {
        // `LazyTable::decode_columns`/`scan_key_filter` run this scope from
        // whichever thread claims a `SourceUnit` — a `PipelinedScanOperator`
        // worker as often as the calling thread — so `source_self_ns` must
        // make the same on/off-pool split `next_self_ns` does below, or every
        // decode a scan pipeline fans out reads as 100% serial regardless of
        // how many threads actually ran it.
        //
        // This was not a theoretical gap: traced live on PDS-H q19, `source
        // decode selected` reported self_ms=137 / pool_work_ms=4 while a
        // per-call thread-id trace showed the SAME decode spread across 8
        // distinct pool threads. `pool_source_ns` is diagnostic-only, the same
        // as `pool_next_ns` — excluded from `summarize_execution_profile`'s
        // self/serial totals on purpose, because `WorkerPool::submit`'s own
        // `pool_work_ns` attribution is a separate, coarser mechanism (one
        // snapshot per `submit()` call) that already answers "how much of this
        // operator's declared work went to a worker"; folding a per-call source
        // signal into the same total would double-book the same parallelism
        // two different ways.
        if (on_worker_pool_thread()) {
            entry_->pool_source_ns.fetch_add(self, std::memory_order_relaxed);
        } else if (on_stage_thread()) {
            entry_->stage_self_ns.fetch_add(self, std::memory_order_relaxed);
        } else {
            entry_->source_self_ns.fetch_add(self, std::memory_order_relaxed);
        }
    } else {
        if (on_worker_pool_thread()) {
            entry_->pool_next_ns.fetch_add(self, std::memory_order_relaxed);
        } else if (on_stage_thread()) {
            // A stage thread is neither a pool worker nor the calling thread. It
            // runs CONCURRENTLY with the calling thread, so charging it to
            // `next_self_ns` made `self_ms` exceed `wall_ms` on every query that
            // stages a breaker, and inflated the serial fraction the scheduler
            // decision is read from. `span_ns` is skipped for the same reason it
            // is skipped on a pool thread: the span belongs to the consumer's
            // pull, not to a producer running beside it.
            entry_->stage_self_ns.fetch_add(self, std::memory_order_relaxed);
        } else {
            entry_->next_self_ns.fetch_add(self, std::memory_order_relaxed);
            entry_->span_ns.fetch_add(elapsed, std::memory_order_relaxed);
        }
    }
    current_frame = frame_->parent;
    if (current_frame != nullptr) {
        current_frame->child_ns += elapsed;
    }
}

auto profile_operator(OperatorPtr op, std::shared_ptr<ExecutionProfileState> profile,
                      const ir::Node& node) -> OperatorPtr {
    if (profile == nullptr) {
        return op;
    }
    auto* entry = profile->entry(node.id().value, node_label(node));
    return std::make_unique<ProfiledOperator>(std::move(op), std::move(profile), entry);
}

auto execution_profile_entry(const std::shared_ptr<ExecutionProfileState>& profile,
                             const ir::Node& node) -> ExecutionProfileEntry* {
    return profile == nullptr ? nullptr : profile->entry(node.id().value, node_label(node));
}

auto current_execution_profile_entry() noexcept -> ExecutionProfileEntry* {
    return current_frame == nullptr ? nullptr : current_frame->entry;
}

void record_execution_profile_worker(ExecutionProfileEntry* entry,
                                     std::chrono::nanoseconds elapsed) noexcept {
    if (entry == nullptr) {
        return;
    }
    entry->pool_work_ns.fetch_add(static_cast<std::uint64_t>(elapsed.count()),
                                  std::memory_order_relaxed);
    entry->pool_tasks.fetch_add(1, std::memory_order_relaxed);
}

void record_execution_profile_pool_idle(ExecutionProfileEntry* entry,
                                        std::chrono::nanoseconds elapsed) noexcept {
    if (entry == nullptr || elapsed.count() <= 0) {
        return;
    }
    entry->pool_idle_ns.fetch_add(static_cast<std::uint64_t>(elapsed.count()),
                                  std::memory_order_relaxed);
}

void record_execution_profile_barrier(ExecutionProfileEntry* entry) noexcept {
    if (entry == nullptr) {
        return;
    }
    entry->barriers.fetch_add(1, std::memory_order_relaxed);
}

RingWaitScope::RingWaitScope() noexcept
    : entry_(current_execution_profile_entry()),
      pool_(on_worker_pool_thread()),
      stage_(on_stage_thread()),
      start_(std::chrono::steady_clock::now()) {
    // A stage thread parks on two different rings, and they need opposite
    // treatment. Which one this is, is decided by whether a profile frame is
    // active:
    //
    //  * No frame — the producer parked on backpressure from its OWN output
    //    ring, between pulls, outside every scope. Nothing contains it, so it
    //    goes to the thread's ledger. This is the case the ledger exists for:
    //    the producer can sit here for an entire query without waking.
    //
    //  * A frame — the producer is inside `child_->next()` and parked on ITS
    //    CHILD's ring. That time is already inside the enclosing scope and so
    //    already in `stage_self_ns`; recording it to the ledger as well counted
    //    it twice, which is exactly how it was found (stage closure read 144%,
    //    with `stage_self_ms` equal to `stage_live_ms` to one decimal). It is a
    //    subset, so like every other park it gets subtracted, not added.
    if (stage_ && entry_ == nullptr) {
        stage_park_begin();
    }
}

RingWaitScope::~RingWaitScope() {
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - start_);
    if (stage_) {
        if (entry_ == nullptr) {
            stage_park_end();
        } else if (elapsed.count() > 0) {
            entry_->stage_ring_wait_ns.fetch_add(static_cast<std::uint64_t>(elapsed.count()),
                                                 std::memory_order_relaxed);
        }
        return;
    }
    if (elapsed.count() <= 0) {
        return;
    }
    if (pool_) {
        // A worker's park is subtracted from the worker time `run_task` records,
        // not from any self time — it was never in one.
        add_pool_park_ns(elapsed);
        return;
    }
    if (entry_ != nullptr) {
        entry_->ring_wait_ns.fetch_add(static_cast<std::uint64_t>(elapsed.count()),
                                       std::memory_order_relaxed);
    }
}

void add_pool_park_ns(std::chrono::nanoseconds elapsed) noexcept {
    if (elapsed.count() > 0) {
        t_pool_park_ns += static_cast<std::uint64_t>(elapsed.count());
    }
}

auto take_pool_park_ns() noexcept -> std::chrono::nanoseconds {
    return std::chrono::nanoseconds(static_cast<std::chrono::nanoseconds::rep>(
        std::exchange(t_pool_park_ns, std::uint64_t{0})));
}

void record_execution_profile_barrier_wait(ExecutionProfileEntry* entry,
                                           std::chrono::nanoseconds elapsed) noexcept {
    if (entry == nullptr || elapsed.count() <= 0) {
        return;
    }
    entry->barrier_wait_ns.fetch_add(static_cast<std::uint64_t>(elapsed.count()),
                                     std::memory_order_relaxed);
}

auto execution_profile_requested() noexcept -> bool {
    static const bool enabled = std::getenv("IBEX_PROFILE_OPERATORS") != nullptr;
    return enabled;
}

}  // namespace ibex::runtime
