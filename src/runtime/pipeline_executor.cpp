// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// pipeline_executor.cpp — the inter-operator parallel executors: Layers A and
// B of src/runtime/PARALLELISM.md (read it before adding fan-out). Everything
// here is a pull-based Operator, so a parallel pipeline plugs into the
// ordinary next() chain. Layer C, the fan-out inside a single operator, lives
// in the operators themselves.
//
// Layer B — morsel pipeline (a physical::Plan's parallel map prefix)
//   build_map_pipeline_parallel (called from map_chunked.cpp) materializes the
//   pipeline's input on the calling thread, then either runs the row-local
//   chain as one whole-table chunk (is_worth_morselizing said no) or splits
//   it into morsels:
//     MorselPipelineOperator  one private MorselWorkerChain per worker, fed by
//                             a MorselSource (GatherMorselSource copies the
//                             morsel's rows, RangeFilterMorselSource evaluates
//                             a range-native head filter in place). Results go
//                             into an OrderedChunkRing and are released in
//                             sequence order.
//     TwoPhaseFilterOperator  a lone range-native filter: count survivors per
//                             morsel, prefix-sum, then write disjoint slices of
//                             one output chunk. No ring, no merge.
//
// Layer A — pipeline overlap across a breaker (called from runtime_entry.cpp)
//   PipelinedScanOperator   workers each claim one source unit (e.g. a
//                           Parquet row group), decode it, run a private
//                           row-local chain over it, and publish into a bounded
//                           OrderedChunkRing. The consumer drains the ring in
//                           unit order. DeferredScanSourceOperator reads the
//                           same sources without a row-local chain: workers
//                           decode a window of units at a time, and the calling
//                           thread serves them in unit order.
//   PipelinedStageOperator  runs a breaker's child on its own scheduler thread
//                           (NOT a pool thread) with a two-chunk buffer, so the
//                           breaker overlaps with its producer. Only inserted
//                           when has_multi_unit_deferred_scan says it can pay.
//
// Invariants every executor here keeps:
//   - Output is byte-identical to the serial chain at any core count. Chunks
//     carry `sequence` / `row_offset` and are released strictly in order, and
//     an empty morsel is still emitted because a skipped sequence is a lost slot.
//   - Errors are deterministic: the lowest-sequence failure wins, regardless
//     of which thread failed first.
//   - A worker never deadlocks the pool it runs on. A scan pipeline's workers
//     never park on their ring at all (`ElasticRingProducers`). A pool
//     worker parked on any other ring runs queued pool tasks while it waits
//     (cooperative_ring_wait), so
//     nested fan-out under it cannot be stranded. Inner parallel paths that
//     check on_worker_pool_thread() run serially inside a task.
//   - Per-worker operators are private copies. IR nodes, registries and the
//     input table are shared and immutable.

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/interrupt.hpp>
#include <ibex/runtime/morsel.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/pipeline.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <exception>
#include <expected>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include "physical_plan.hpp"

#if defined(__AVX2__) || defined(__BMI2__)
#include <immintrin.h>
#endif

#include "chunk_conversion_internal.hpp"
#include "execution_profile_internal.hpp"
#include "interpreter_internal.hpp"
#include "join_chunked_internal.hpp"
#include "kernel_filter.hpp"
#include "pipeline_executor_internal.hpp"
#include "runtime_internal.hpp"
#include "scan_worker_sink_internal.hpp"

namespace ibex::runtime::pipeline_executor_detail {

struct ChunkIdentity {
    std::uint64_t sequence = 0;
    std::size_t row_offset = 0;
};

[[nodiscard]] auto table_to_chunk(Table table, ChunkIdentity identity) -> Chunk {
    auto chunk = runtime::table_to_chunk(std::move(table));
    chunk.sequence = identity.sequence;
    chunk.row_offset = identity.row_offset;
    return chunk;
}

}  // namespace ibex::runtime::pipeline_executor_detail

namespace ibex::runtime {

namespace pipeline_executor_detail {

// Runtime-multithreading Phase 1, serial morsel slice. Owns the materialized
// input `Table` that the pipeline's `PartitionedTableSource` reads by pointer.
// `input_` is declared before `chain_` so the chain — which holds a raw
// pointer into `input_` — is destroyed first.
class OwningMorselPipelineOperator final : public Operator {
   public:
    OwningMorselPipelineOperator(std::unique_ptr<Table> input, OperatorPtr chain)
        : input_(std::move(input)), chain_(std::move(chain)) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        return chain_->next();
    }

   private:
    std::unique_ptr<Table> input_;
    OperatorPtr chain_;
};

/// Serial-slice stand-in for the Phase 1 ordered merger. The current source
/// emits in sequence order, so validating the stream is enough to make a lost,
/// duplicated, or provenance-stripped morsel an immediate error. A later
/// concurrent merger replaces this with sequence-indexed buffering/release.
class SerialMorselOrderValidator final : public Operator {
   public:
    SerialMorselOrderValidator(OperatorPtr child, std::uint64_t expected_morsels, std::size_t grain)
        : child_(std::move(child)),
          expected_morsels_(expected_morsels),
          grain_(grain == 0 ? 1 : grain) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        auto result = child_->next();
        if (!result.has_value()) {
            return std::unexpected(std::move(result.error()));
        }
        if (result->has_value()) {
            const auto& chunk = result->value();
            const auto expected_offset = static_cast<std::size_t>(next_sequence_) * grain_;
            if (chunk.sequence != next_sequence_ || chunk.row_offset != expected_offset) {
                return std::unexpected("morsel pipeline: morsel identity gap or reordering");
            }
            ++next_sequence_;
            return result;
        }
        if (next_sequence_ != expected_morsels_) {
            return std::unexpected("morsel pipeline: missing output morsel");
        }
        return result;
    }

   private:
    OperatorPtr child_;
    std::uint64_t expected_morsels_ = 0;
    std::uint64_t next_sequence_ = 0;
    std::size_t grain_ = 1;
};

}  // namespace pipeline_executor_detail

namespace pipeline_executor_detail {

auto build_row_local_map_operator(const MapStep& step, OperatorPtr child,
                                  const ScalarRegistry* scalars, const ExternRegistry* externs,
                                  const ExecutionContext& exec, bool preserve_empty_morsels)
    -> std::expected<OperatorPtr, std::string> {
    const MapKernelFactory factory =
        step.factory != nullptr ? step.factory : map_kernel_factory(step.capability);
    if (factory == nullptr) {
        return std::unexpected("row-local map factory: unknown kernel capability");
    }
    return factory(step, std::move(child), scalars, externs, exec, nullptr, preserve_empty_morsels);
}

/// One unfused node as a step. The compatibility entry point for callers
/// outside a physical plan, which have a node and no fusion to express.
auto build_row_local_map_operator(const ir::Node& node, OperatorPtr child,
                                  const ScalarRegistry* scalars, const ExternRegistry* externs,
                                  const ExecutionContext& exec, bool preserve_empty_morsels)
    -> std::expected<OperatorPtr, std::string> {
    const auto capability = map_kernel_capability(node);
    if (!capability.has_value()) {
        return std::unexpected("row-local map factory: unsupported kernel capability");
    }
    const MapStep step{
        .node = &node, .capability = *capability, .factory = map_kernel_factory(*capability)};
    return build_row_local_map_operator(step, std::move(child), scalars, externs, exec,
                                        preserve_empty_morsels);
}

// The base of one worker's worker chain: a source the worker points at the
// morsel it just claimed. Two implementations, differing only in whether the
// morsel's rows are copied out of the shared input before the chain sees them.
class MorselSource : public Operator {
   public:
    /// Aim the source at rows [begin, end) of the pipeline's input. The next
    /// `next()` produces exactly that morsel and then reports exhaustion, so
    /// one call feeds one turn of the worker loop.
    virtual void set_morsel(std::size_t begin, std::size_t end, std::uint64_t sequence) = 0;
};

// Gathering source: materializes the morsel, then the chain above runs over it
// exactly as the serial path does. The fallback for any pipeline whose head this
// file cannot evaluate by range.
class GatherMorselSource final : public MorselSource {
   public:
    explicit GatherMorselSource(const Table& input) : input_(&input) {}

    void set_morsel(std::size_t begin, std::size_t end, std::uint64_t sequence) override {
        pending_ = make_morsel_chunk(*input_, begin, end, sequence);
    }

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (!pending_.has_value()) {
            return std::optional<Chunk>{};
        }
        auto chunk = std::move(*pending_);
        pending_.reset();
        return std::optional<Chunk>{std::move(chunk)};
    }

   private:
    const Table* input_;
    std::optional<Chunk> pending_;
};

// Range-filtering source: absorbs the pipeline's head `Filter` and evaluates its
// predicate directly over the input's rows [begin, end), so the morsel is never
// materialized. Only surviving rows are ever copied — the gather the serial
// path pays for every row is gone.
//
// This is one operator doing the work of two, so it owes both their contracts:
// the morsel identity a gathering source would have stamped (`sequence` and
// `row_offset`, which the worker loop re-checks), and the head filter's
// `preserve_empty_morsels` behaviour — an empty result is still emitted,
// because the merger indexes by sequence and a skipped morsel is a lost slot
// rather than a smaller answer.
class RangeFilterMorselSource final : public MorselSource {
   public:
    RangeFilterMorselSource(const Table& input, const ir::Expr* predicate,
                            const std::vector<ir::ColumnRef>* project,
                            const ScalarRegistry* scalars)
        : input_(&input), predicate_(predicate), project_(project), scalars_(scalars) {}

    /// Gathers `owned_project`, a column list the source keeps itself.
    RangeFilterMorselSource(const Table& input, const ir::Expr* predicate,
                            std::vector<ir::ColumnRef> owned_project, const ScalarRegistry* scalars)
        : input_(&input),
          predicate_(predicate),
          owned_project_(std::move(owned_project)),
          project_(&owned_project_),
          scalars_(scalars) {}

    RangeFilterMorselSource(const RangeFilterMorselSource&) = delete;
    RangeFilterMorselSource(RangeFilterMorselSource&&) = delete;
    auto operator=(const RangeFilterMorselSource&) -> RangeFilterMorselSource& = delete;
    auto operator=(RangeFilterMorselSource&&) -> RangeFilterMorselSource& = delete;
    ~RangeFilterMorselSource() override = default;

    void set_morsel(std::size_t begin, std::size_t end, std::uint64_t sequence) override {
        pending_ = ChunkIdentity{.sequence = sequence, .row_offset = begin};
        begin_ = begin;
        end_ = end;
    }

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (!pending_.has_value()) {
            return std::optional<Chunk>{};
        }
        const auto identity = *pending_;
        pending_.reset();
        const RowRange rows{.begin = begin_, .count = end_ - begin_};
        auto filtered =
            project_ == nullptr
                ? filter_table_range(*input_, *predicate_, rows, scalars_)
                : filter_project_table_range(*input_, *predicate_, *project_, rows, scalars_);
        if (!filtered.has_value()) {
            return std::unexpected(std::move(filtered.error()));
        }
        return std::optional<Chunk>{table_to_chunk(std::move(filtered.value()), identity)};
    }

   private:
    const Table* input_;
    const ir::Expr* predicate_;
    std::vector<ir::ColumnRef> owned_project_;
    const std::vector<ir::ColumnRef>* project_ = nullptr;
    const ScalarRegistry* scalars_;
    std::optional<ChunkIdentity> pending_;
    std::size_t begin_ = 0;
    std::size_t end_ = 0;
};

/// The update and projection of a fused filter→update→project step whose
/// filter a `RangeFilterMorselSource` absorbed. One morsel in, one out, an
/// empty one included: the merger indexes by sequence.
class UpdateProjectMorselOperator final : public Operator {
   public:
    UpdateProjectMorselOperator(OperatorPtr child, const MapStep& step,
                                const ScalarRegistry* scalars, const ExternRegistry* externs,
                                const ExecutionContext& exec)
        : child_(std::move(child)),
          fields_(step.update_fields),
          project_columns_(step.project_columns),
          scalars_(scalars),
          externs_(externs),
          exec_(&exec) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        auto chunk = child_->next();
        if (!chunk.has_value() || !chunk->has_value()) {
            return chunk;
        }
        auto projected = kernel::update_project_chunk(
            std::move(**chunk), *fields_, *project_columns_, scalars_, externs_, *exec_);
        if (!projected.has_value()) {
            return std::unexpected(std::move(projected.error()));
        }
        return std::optional<Chunk>{std::move(projected.value())};
    }

   private:
    OperatorPtr child_;
    const std::vector<ir::FieldSpec>* fields_;
    const std::vector<ir::ColumnRef>* project_columns_;
    const ScalarRegistry* scalars_;
    const ExternRegistry* externs_;
    const ExecutionContext* exec_;
};

/// How a head operator is evaluated by range, when it can be. A filter head is
/// where gathering costs most — it copies rows the predicate is about to throw
/// away — and the physically fused filter/project form is included as well.
struct RangeHead {
    const ir::Expr* predicate = nullptr;
    const std::vector<ir::ColumnRef>* project = nullptr;  ///< null when unfused
};

/// The head's range form, or nullopt when it has to be built above a gathered
/// morsel instead.
///
/// Two things disqualify a head:
///
/// - A predicate that is not `is_range_native_expr`. Pipeline eligibility admits
///   Scalar calls, but every call still evaluates whole-table-and-slice, so
///   absorbing `abs(a) > 50` would re-run `abs` over the entire input once per
///   morsel — measured at 10x slower than serial on 20M rows. Gathering is the
///   correct choice there: the morsel is materialized once and the predicate
///   then runs over morsel-sized data.
/// - A column-less table, whose row count lives in the chunk's `logical_rows`
///   rather than in any column; only the gathering source carries that over.
[[nodiscard]] auto range_filter_head(const MapStep& step, const Table& input)
    -> std::optional<RangeHead> {
    if (input.columns.empty()) {
        return std::nullopt;
    }
    if (step.capability == MapKernelCapability::FilterGather) {
        // A head absorbs a filter and, at most, the projection directly above
        // it. A fused step that also carries an Update computes columns between
        // the two, and absorbing the projection here would skip that
        // computation -- the projection would then name a column nothing
        // produced. Such a step keeps its operator chain.
        if (step.fused_update != nullptr) {
            return std::nullopt;
        }
        const auto& predicate = ir::node_cast<ir::FilterNode>(*step.node).predicate();
        if (!is_range_native_expr(predicate)) {
            return std::nullopt;
        }
        // A planner-fused Project rides along exactly as the fused IR kind's
        // column list does below: same head, same absorbed projection.
        const std::vector<ir::ColumnRef>* project =
            step.fused_project != nullptr
                ? &ir::node_cast<ir::ProjectNode>(*step.fused_project).columns()
                : nullptr;
        return RangeHead{.predicate = &predicate, .project = project};
    }
    if (step.capability == MapKernelCapability::FilterProjectGather &&
        step.update_fields == nullptr && step.filter_predicate != nullptr &&
        step.project_columns != nullptr) {
        if (!is_range_native_expr(*step.filter_predicate)) {
            return std::nullopt;
        }
        return RangeHead{.predicate = step.filter_predicate, .project = step.project_columns};
    }
    return std::nullopt;
}

/// For a fused filter→update→project head with a range-native filter, the
/// input columns its update and projection read, which the range source then
/// gathers; nullopt for any other head. The same disqualifiers as
/// `range_filter_head` apply, and a column-less (time index) projection entry
/// keeps the gathering source, whose chunks carry the time index.
[[nodiscard]] auto range_update_filter_columns(const MapStep& step, const Table& input)
    -> std::optional<std::vector<ir::ColumnRef>> {
    if (input.columns.empty() ||
        step.capability != MapKernelCapability::FilterUpdateProjectGather ||
        step.filter_predicate == nullptr || step.update_fields == nullptr ||
        step.project_columns == nullptr || !is_range_native_expr(*step.filter_predicate)) {
        return std::nullopt;
    }
    auto columns = kernel::update_project_input_columns(*step.update_fields, *step.project_columns);
    if (std::ranges::any_of(columns,
                            [](const ir::ColumnRef& column) { return column.name.empty(); })) {
        return std::nullopt;
    }
    return columns;
}

// One worker's private copy of the pipeline's map chain. The operators are
// per-worker (they carry mutable per-chunk state); the IR nodes, registries,
// and the input table they read are shared and immutable for the pipeline's
// lifetime.
struct MorselWorkerChain {
    MorselSource* source = nullptr;  // owned by `chain`, re-aimed per morsel
    OperatorPtr chain;
};

[[nodiscard]] auto build_morsel_worker_chain(const std::vector<MapStep>& operators,
                                             const Table& input, const ScalarRegistry* scalars,
                                             const ExternRegistry* externs,
                                             const ExecutionContext& exec)
    -> std::expected<MorselWorkerChain, std::string> {
    // A qualifying head is absorbed into the source rather than built as an
    // operator above it — same output, without materializing the morsel first.
    std::size_t first_op = 0;
    std::unique_ptr<MorselSource> source;
    bool absorbed_update_filter = false;
    if (!operators.empty()) {
        if (auto head = range_filter_head(operators.front(), input); head.has_value()) {
            source = std::make_unique<RangeFilterMorselSource>(input, head->predicate,
                                                               head->project, scalars);
            first_op = 1;
        } else if (auto columns = range_update_filter_columns(operators.front(), input);
                   columns.has_value()) {
            // A fused filter→update→project head: the source filters in place
            // and gathers only what the update and projection read, which run
            // above it. Gathering the morsel first copied every input column
            // of every row, survivors or not. 10M rows, 24 threads, 20% kept:
            // `filter, update, select { symbol, notional }` 15 -> 9.5 ms, and
            // the same with all 8 columns under a top-k, 29 -> 12 ms.
            source = std::make_unique<RangeFilterMorselSource>(
                input, operators.front().filter_predicate, std::move(*columns), scalars);
            first_op = 1;
            absorbed_update_filter = true;
        }
    }
    if (source == nullptr) {
        source = std::make_unique<GatherMorselSource>(input);
    }

    MorselWorkerChain worker{.source = source.get(), .chain = std::move(source)};
    if (absorbed_update_filter) {
        worker.chain = std::make_unique<UpdateProjectMorselOperator>(
            std::move(worker.chain), operators.front(), scalars, externs, exec);
    }
    for (std::size_t i = first_op; i < operators.size(); ++i) {
        const MapStep& op_node = operators[i];
        // `preserve_empty_morsels` is what makes one input morsel yield exactly
        // one identified output morsel — the merger indexes by sequence, so a
        // silently coalesced empty result would be a lost slot, not a smaller
        // answer.
        auto next = build_row_local_map_operator(op_node, std::move(worker.chain), scalars, externs,
                                                 exec, true);
        if (!next.has_value()) {
            // The plan's step vocabulary only admits row-local map kinds.
            return std::unexpected("morsel pipeline: " + next.error());
        }
        worker.chain = std::move(next.value());
    }
    return worker;
}

/// One worker chain driven on the calling thread, morsel by morsel: a range-
/// headed run at a compute budget of one, for a consumer that takes its chunks
/// as they come (`ChunkStreamConsumerOffer`).
///
/// The whole-table chunk the serial path otherwise runs writes the filter's
/// mask over every row, then gathers the survivors and computes the updates in
/// passes of their own, each re-reading from memory what the filter streamed
/// through cache. Morsel by morsel, the predicate's columns are still in cache
/// when the survivors are gathered and the updates run over them. A q06-shaped
/// global aggregate over 10M in-memory rows on one core: 16.4 -> 14.7 ms.
///
/// The chunks are emitted in sequence order, empty ones included, exactly as the
/// parallel pipeline's ordered merger releases them.
class SerialMorselRunOperator final : public Operator {
   public:
    SerialMorselRunOperator(std::unique_ptr<Table> input, MorselWorkerChain worker,
                            std::size_t grain, std::uint64_t morsels)
        : input_(std::move(input)), worker_(std::move(worker)), grain_(grain), morsels_(morsels) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (next_sequence_ == morsels_) {
            return std::optional<Chunk>{};
        }
        const std::uint64_t sequence = next_sequence_++;
        const auto [begin, end] = morsel_row_range(input_->rows(), grain_, sequence);
        worker_.source->set_morsel(begin, end, sequence);
        auto produced = worker_.chain->next();
        if (!produced.has_value()) {
            return std::unexpected(std::move(produced.error()));
        }
        if (!produced->has_value()) {
            return std::unexpected("morsel pipeline: worker produced no output morsel");
        }
        return produced;
    }

   private:
    std::unique_ptr<Table> input_;
    MorselWorkerChain worker_;
    std::size_t grain_;
    std::uint64_t morsels_;
    std::uint64_t next_sequence_ = 0;
};

auto ring_producer_parks() -> std::atomic<std::uint64_t>& {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

/// Wait on `cv` (holding `lock`) until `pred()`, cooperatively running queued
/// pool tasks while parked when the caller is a pool worker.
///
/// Without this a pool worker blocked on a pipeline ring strands any nested
/// `pool.submit` under it: its child tasks sit in the queue while every other
/// worker is parked in its own ring wait, none in the pool's dispatch loop. That
/// deadlock was real: q19 at SF-8 hung with one scan worker in `Batch::wait()`
/// on its nested decode and the other seven in `OrderedChunkRing::acquire`.
///
/// Assist only when this thread is a pool worker AND a fan-out it started is
/// still running — the sole case with queued work to run. A non-pool caller (the
/// merger thread, a stage producer) owns no pool task to strand; a pipeline
/// worker that has nested nothing has an empty-for-it queue. Both take the plain
/// `cv.wait`, so the common backpressure park costs exactly what it did before
/// this existed, and the stage-ledger accounting in `RingWaitScope` is unchanged.
/// Without that gate the 250µs poll spins on the pool mutex and burns about one
/// extra core on q18 (+3% standalone wall, and more in an interleaved A/B, where
/// the extra CPU biases the paired comparison).
///
/// Other `on_worker_pool_thread()` serial fallbacks (`scan_shard_target`,
/// `DeferredScanSourceOperator::unit_window`, `for_row_ranges`,
/// `evaluate_field_maybe_parallel`) were surveyed 2026-09-01 and left serial on
/// purpose. PDS-H never reaches the first two on its streaming path, and the
/// last two are per-row compute, where Ibex already wins. Lift one only when a
/// profile shows a specific nested serial decode that `parallel_readers` does
/// not reach.
template <typename Pred>
void cooperative_ring_wait(std::condition_variable& cv, std::unique_lock<std::mutex>& lock,
                           Pred pred) {
    if (!on_worker_pool_thread() || !this_thread_has_outstanding_nested_work()) {
        const RingWaitScope ring_wait;
        cv.wait(lock, pred);
        return;
    }
    auto& pool = process_worker_pool();
    while (!pred()) {
        lock.unlock();
        const bool helped = pool.try_run_one_pending();
        lock.lock();
        if (pred()) {
            break;
        }
        if (!helped) {
            // Genuine park — the only interval that is "ring wait". Bounded so a
            // task another worker runs while we sleep cannot leave fresh queue
            // work unnoticed (that wakeup lands on the pool queue, not `cv`).
            const RingWaitScope ring_wait;
            cv.wait_for(lock, kCoopPollInterval, [&pred] { return pred(); });
        }
    }
}

/// A bounded, sequence-ordered handoff between several producers and one
/// consumer — the one implementation of that shape in the runtime.
///
/// Slots are addressed `sequence % window`, so a producer may run at most
/// `window` sequences ahead of the consumer and then parks; the consumer parks
/// on the slot it needs next. Both waits are wrapped in `RingWaitScope`,
/// because produced-ahead and waiting-on-workers are idle rather than work —
/// counting them as work makes a blocked worker read as a busy one and
/// overstates occupancy.
///
/// Failure is ordered by sequence, not by arrival: the lowest-sequence failure
/// is the one reported, so the message a query returns never depends on which
/// thread lost a race. `record_fault` takes a static string and allocates
/// nothing, which is the only reporting path still available when allocation is
/// what failed.
///
/// Producer liveness is tracked so the consumer cannot wait for a sequence that
/// is never coming: a producer that leaves for any reason — exhaustion, error,
/// exception — must call `producer_exited`, which is what turns "a worker died"
/// into an error rather than a hang.
class OrderedChunkRing {
   public:
    OrderedChunkRing(std::size_t window, std::size_t producers)
        : window_(window == 0 ? 1 : window),
          ring_(window == 0 ? 1 : window),
          active_producers_(producers) {}

    OrderedChunkRing(const OrderedChunkRing&) = delete;
    auto operator=(const OrderedChunkRing&) -> OrderedChunkRing& = delete;
    OrderedChunkRing(OrderedChunkRing&&) = delete;
    auto operator=(OrderedChunkRing&&) -> OrderedChunkRing& = delete;
    ~OrderedChunkRing() = default;

    /// What a producer should do with the sequence it just claimed.
    enum class Acquire : std::uint8_t {
        Proceed,  ///< the slot is free; produce into it
        Abandon,  ///< cancelled, or a lower sequence already failed
    };

    /// Park until this sequence's slot is free. Called with no lock held.
    [[nodiscard]] auto acquire(std::uint64_t sequence) -> Acquire {
        std::unique_lock lock(mutex_);
        const auto may_proceed = [&] {
            return cancelled_ || sequence < released_ + window_ ||
                   (has_error_ && error_sequence_ < sequence);
        };
        if (!may_proceed()) {
            ring_producer_parks().fetch_add(1, std::memory_order_relaxed);
        }
        cooperative_ring_wait(space_, lock, may_proceed);
        // Only ever abandons sequences above the reported failure, so the
        // consumer still receives everything below it.
        return (cancelled_ || (has_error_ && error_sequence_ < sequence)) ? Acquire::Abandon
                                                                          : Acquire::Proceed;
    }

    void publish(std::uint64_t sequence, Chunk chunk) {
        {
            const std::scoped_lock lock(mutex_);
            ring_[static_cast<std::size_t>(sequence % window_)] = std::move(chunk);
        }
        ready_.notify_one();
    }

    /// Record an owned message. The caller has already built the string, so
    /// taking it by value and moving it under the lock never allocates here.
    void record_error(std::uint64_t sequence, std::string message) noexcept {
        {
            const std::scoped_lock lock(mutex_);
            if (claim_failure(sequence)) {
                error_owned_ = std::move(message);
                error_fixed_ = nullptr;
            }
        }
        wake_all();
    }

    /// Record a message in static storage. Allocates nothing at all, so it is
    /// the only reporting path available once allocation is what failed.
    void record_fault(std::uint64_t sequence, const char* message) noexcept {
        {
            const std::scoped_lock lock(mutex_);
            if (claim_failure(sequence)) {
                error_owned_.clear();  // frees, never allocates
                error_fixed_ = message;
            }
        }
        wake_all();
    }

    void producer_exited() noexcept {
        {
            const std::scoped_lock lock(mutex_);
            --active_producers_;
        }
        ready_.notify_all();
    }

    /// Whether `take(sequence)` would return without parking.
    [[nodiscard]] auto can_take(std::uint64_t sequence) const -> bool {
        const std::scoped_lock lock(mutex_);
        return ring_[static_cast<std::size_t>(sequence % window_)].has_value() || cancelled_ ||
               active_producers_ == 0 || (has_error_ && error_sequence_ <= sequence);
    }

    /// Take the chunk at `sequence`, or nullopt when the run stopped before
    /// producing it — cancelled, failed, or out of producers. The caller asks
    /// `failure()` for why.
    [[nodiscard]] auto take(std::uint64_t sequence) -> std::optional<Chunk> {
        std::optional<Chunk> chunk;
        {
            std::unique_lock lock(mutex_);
            const auto slot = static_cast<std::size_t>(sequence % window_);
            cooperative_ring_wait(ready_, lock, [&] {
                return ring_[slot].has_value() || cancelled_ || active_producers_ == 0 ||
                       (has_error_ && error_sequence_ <= sequence);
            });
            if (ring_[slot].has_value()) {
                chunk = std::move(ring_[slot]);
                ring_[slot].reset();
                ++released_;
                released_mirror_.store(released_);
            }
        }
        if (chunk.has_value()) {
            space_.notify_all();
        }
        return chunk;
    }

    /// Sequences taken so far, read without the lock: a producer may claim a
    /// sequence below `released() + window()` knowing its slot is free.
    /// Sequentially consistent, for the elastic workers' exit handshake
    /// (`ElasticRingProducers`).
    [[nodiscard]] auto released() const noexcept -> std::uint64_t {
        return released_mirror_.load();
    }
    [[nodiscard]] auto window() const noexcept -> std::size_t { return window_; }

    [[nodiscard]] auto failure() const -> std::optional<std::string> {
        const std::scoped_lock lock(mutex_);
        if (!has_error_) {
            return std::nullopt;
        }
        return error_fixed_ != nullptr ? std::string(error_fixed_) : error_owned_;
    }

    void cancel() noexcept {
        {
            const std::scoped_lock lock(mutex_);
            cancelled_ = true;
        }
        wake_all();
    }

   private:
    /// True if `sequence` becomes the reported failure. Lowest sequence wins,
    /// so the error a query reports never depends on thread timing.
    [[nodiscard]] auto claim_failure(std::uint64_t sequence) noexcept -> bool {
        if (has_error_ && sequence >= error_sequence_) {
            return false;
        }
        has_error_ = true;
        error_sequence_ = sequence;
        return true;
    }

    void wake_all() noexcept {
        ready_.notify_all();
        space_.notify_all();
    }

    std::size_t window_;
    mutable std::mutex mutex_;
    std::condition_variable ready_;  // consumer waits for the next sequence
    std::condition_variable space_;  // producers wait for ring space
    std::vector<std::optional<Chunk>> ring_;
    std::uint64_t released_ = 0;
    std::atomic<std::uint64_t> released_mirror_{0};
    std::size_t active_producers_ = 0;
    bool cancelled_ = false;
    // The failure channel is split so it can be written without allocating.
    // `error_owned_` carries a message moved in from a producer; `error_fixed_`
    // points at static storage.
    bool has_error_ = false;
    std::uint64_t error_sequence_ = 0;
    std::string error_owned_;
    const char* error_fixed_ = nullptr;
};

/// The producers of an `OrderedChunkRing`, run as elastic workers.
///
/// A worker never parks on the ring holding a pool thread: it claims a unit
/// only when the unit's ring slot is already free (below `released() +
/// window()`), and when none is it leaves, giving its thread back to the
/// pool. The consumer calls `top_up` each time a take frees a slot, which
/// submits workers again, up to `workers`. Parked producers used to hold
/// every pool thread but one whenever the consumer was the bottleneck, so the
/// consumer's own fan-outs (an aggregate's discovery and accumulation
/// batches) ran on about two threads.
///
/// No wakeup is lost. A leaving worker decrements `running_` and then
/// re-checks for a claimable unit; the consumer advances the ring's
/// `released()` and then reads `running_`. Both sides are sequentially
/// consistent, so at least one of them sees the other's write: either the
/// worker sees the new space and stays, or the consumer sees it gone and
/// submits another.
///
/// Each running worker holds one of `workers` slots (`run_unit` gets its
/// index), for operators that keep a private chain per worker. The ring must
/// count exactly one producer (`producers_for`): it stands for all of them and
/// exits when every unit is claimed and none runs, so a consumer waiting for a
/// unit nobody produced is told, not parked. Failure, cancellation and
/// interrupt are reported through the ring as before: lowest-sequence error,
/// abandon above it.
class ElasticRingProducers {
   public:
    /// Run unit `sequence` on worker slot `slot` and publish it to the ring.
    /// False when this worker must stop for good, having recorded why.
    using RunUnit = std::function<bool(std::size_t slot, std::uint64_t sequence)>;

    ElasticRingProducers(OrderedChunkRing& ring, std::uint64_t units, std::size_t workers,
                         const char* what, RunUnit run_unit)
        : ring_(&ring),
          units_(units),
          workers_(workers),
          what_(what),
          run_unit_(std::move(run_unit)),
          slot_busy_(workers) {}

    ElasticRingProducers(const ElasticRingProducers&) = delete;
    auto operator=(const ElasticRingProducers&) -> ElasticRingProducers& = delete;
    ElasticRingProducers(ElasticRingProducers&&) = delete;
    auto operator=(ElasticRingProducers&&) -> ElasticRingProducers& = delete;
    ~ElasticRingProducers() { join(); }

    /// The producer count to build the ring with.
    [[nodiscard]] static auto producers_for(std::size_t workers) noexcept -> std::size_t {
        return workers == 0 ? 0 : 1;
    }

    void start(WorkerPool& pool) {
        if (workers_ != 0 && !group_.has_value() && !closed_) {
            group_.emplace(pool.task_group());
            top_up();
        }
    }

    /// Consumer side: submit workers while a unit is claimable and fewer than
    /// `workers` run.
    void top_up() noexcept {
        if (!group_.has_value() || closed_) {
            return;
        }
        // Hysteresis. While the unit the consumer needs next is already
        // claimed, wait for half the window to free before calling workers
        // back, so each one runs half a window. Calling one back per take made
        // a consumer-bound run of many small morsels one submit and one wake
        // per morsel (+10-15% on a filtered in-memory aggregate). Once the
        // consumer has taken every claimed unit (`cursor == released`), it is
        // about to wait for one nobody has, so workers are called back then
        // whatever the space: it cannot stall.
        if (const std::uint64_t cursor = cursor_.load(), released = ring_->released();
            cursor > released && released + ring_->window() - cursor < (ring_->window() + 1) / 2) {
            return;
        }
        while (claimable()) {
            std::size_t running = running_.load();
            if (running >= workers_) {
                return;
            }
            if (!running_.compare_exchange_weak(running, running + 1)) {
                continue;
            }
            try {
                group_->submit([this] { run_elastic(); });
            } catch (...) {
                running_.fetch_sub(1);
                ring_->record_fault(ring_->released(), "pipeline: could not submit a worker");
                return;
            }
        }
    }

    /// Wait for every submitted worker; none is submitted after. Idempotent.
    void join() noexcept {
        closed_ = true;
        if (group_.has_value()) {
            try {
                group_->wait();
            } catch (...) {  // NOLINT(bugprone-empty-catch) -- bodies are noexcept
            }
            group_.reset();
        }
    }

    /// The next unclaimed sequence, shared with a consumer that claims units
    /// itself (`PipelinedScanOperator::run_consumer_unit`).
    [[nodiscard]] auto cursor() noexcept -> std::atomic<std::uint64_t>& { return cursor_; }

   private:
    [[nodiscard]] auto claimable() const noexcept -> bool {
        const std::uint64_t sequence = cursor_.load();
        return sequence < units_ && sequence < ring_->released() + ring_->window();
    }

    [[nodiscard]] auto try_claim() noexcept -> std::optional<std::uint64_t> {
        std::uint64_t sequence = cursor_.load();
        do {
            if (sequence >= units_ || sequence >= ring_->released() + ring_->window()) {
                return std::nullopt;
            }
        } while (!cursor_.compare_exchange_weak(sequence, sequence + 1));
        return sequence;
    }

    /// One elastic worker's task; its `running_` count was taken by the
    /// submitter. Runs claimable units on a free slot until none is left,
    /// then leaves or, if space opened after all, carries on.
    void run_elastic() noexcept {
        for (;;) {
            const std::size_t slot = take_slot();
            const bool stopped = run_slot(slot);
            slot_busy_[slot].store(false);
            const std::size_t left = running_.fetch_sub(1) - 1;
            if (stopped || !claimable()) {
                if (left == 0 && cursor_.load() >= units_) {
                    last_out();
                }
                return;
            }
            std::size_t running = running_.load();
            do {
                if (running >= workers_) {
                    return;  // the consumer already sent one for this space
                }
            } while (!running_.compare_exchange_weak(running, running + 1));
        }
    }

    /// Run claimable units on `slot`. True when this worker must stop for
    /// good (failure, cancellation, interrupt); false when none is claimable.
    [[nodiscard]] auto run_slot(std::size_t slot) noexcept -> bool {
        std::uint64_t claimed = 0;
        try {
            while (true) {
                const auto sequence = try_claim();
                if (!sequence.has_value()) {
                    return false;
                }
                claimed = *sequence;
                // The slot is free (`try_claim`), so this cannot park; it only
                // reports a cancelled run or a lower failure.
                if (ring_->acquire(*sequence) == OrderedChunkRing::Acquire::Abandon) {
                    return true;
                }
                if (interrupt_requested()) {
                    ring_->cancel();
                    return true;
                }
                if (!run_unit_(slot, *sequence)) {
                    return true;
                }
            }
        } catch (const std::exception& error) {
            // Sequence-tagged like any other failure, so the reported message
            // obeys the same lowest-sequence rule. Composing it allocates and
            // the likeliest exception here is bad_alloc, hence the
            // allocation-free fallback underneath.
            try {
                ring_->record_error(claimed, std::string(what_) + ": worker exception: " +
                                                 std::string(error.what()));
            } catch (...) {
                ring_->record_fault(claimed, "pipeline: worker exception (no memory to report it)");
            }
        } catch (...) {
            ring_->record_fault(claimed, "pipeline: worker threw a non-standard exception");
        }
        return true;
    }

    /// Every unit claimed and no worker left: the ring's one producer exits.
    void last_out() noexcept {
        if (!producers_exited_.exchange(true)) {
            ring_->producer_exited();
        }
    }

    /// A free worker slot. `running_` never exceeds `workers_` and each
    /// running task holds one slot, so one is always free.
    [[nodiscard]] auto take_slot() noexcept -> std::size_t {
        for (std::size_t slot = 0; slot < workers_; ++slot) {
            bool busy = false;
            if (slot_busy_[slot].compare_exchange_strong(busy, true)) {
                return slot;
            }
        }
        invariant_violation("pipeline: more elastic workers than worker slots");
    }

    OrderedChunkRing* ring_;
    std::uint64_t units_;
    std::size_t workers_;
    const char* what_;
    RunUnit run_unit_;
    std::atomic<std::uint64_t> cursor_{0};
    std::atomic<std::size_t> running_{0};
    std::vector<std::atomic<bool>> slot_busy_;
    std::atomic<bool> producers_exited_{false};
    std::optional<WorkerPool::TaskGroup> group_;
    /// Set by `join`: no worker may be submitted after it.
    bool closed_ = false;
};

// Runtime-multithreading Phase 1: the morsel pipeline executor.
//
// Workers pull numbered morsels from one shared cursor over the immutable
// materialized input, run their own chain over each, and deposit the result in
// a bounded ring indexed by `sequence`. `next()` is the ordered merger: it
// releases results strictly in sequence order, so the operator's output is
// byte-identical to the serial chain's regardless of completion order. The ring
// is the plan's bounded in-flight queue — a worker that would run ahead of the
// consumer by a full window leaves instead of buffering the whole pipeline
// (`ElasticRingProducers`), and is called back as the consumer takes.
//
// Output ownership (the plan's Phase-1 allocator variable): each task owns the
// chunk it produces, and the merger's consumer moves it straight into the
// downstream `MaterializeOperator` concat. Nothing escapes into task-local
// scratch storage, so no arena ownership has to be transferred. That is the
// simplest of the strategies the plan allows and the one whose allocation
// behavior the acceptance benchmarks measure; a presized query-owned buffer
// pool is the next option if allocation shows up in those numbers.
//
// Error and cancellation determinism: a failing morsel records its error under
// the lock, keeping the *lowest* sequence, and workers abandon only morsels
// above it — so every morsel below the reported failure is still produced, and
// the error a query reports does not depend on thread timing.
class MorselPipelineOperator final : public Operator {
   public:
    MorselPipelineOperator(std::unique_ptr<Table> input, std::vector<MorselWorkerChain> workers,
                           std::size_t grain, std::uint64_t morsel_count, WorkerPool& pool)
        : input_(std::move(input)),
          workers_(std::move(workers)),
          grain_(grain == 0 ? 1 : grain),
          morsel_count_(morsel_count),
          pool_(&pool),
          ring_(std::max<std::size_t>(workers_.size() * 2, 2),
                ElasticRingProducers::producers_for(workers_.size())),
          elastic_(ring_, morsel_count_, workers_.size(), "morsel pipeline",
                   [this](std::size_t slot, std::uint64_t sequence) {
                       return run_morsel(slot, sequence);
                   }) {}

    ~MorselPipelineOperator() override { cancel_and_join(); }

    MorselPipelineOperator(const MorselPipelineOperator&) = delete;
    auto operator=(const MorselPipelineOperator&) -> MorselPipelineOperator& = delete;
    MorselPipelineOperator(MorselPipelineOperator&&) = delete;
    auto operator=(MorselPipelineOperator&&) -> MorselPipelineOperator& = delete;

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (finished_) {
            return std::optional<Chunk>{};
        }
        if (!started_) {
            started_ = true;
            elastic_.start(*pool_);
        }
        if (next_sequence_ >= morsel_count_) {
            return finish();
        }
        if (interrupt_requested()) {
            return fail(interrupt_message());
        }

        std::optional<Chunk> chunk = ring_.take(next_sequence_);
        if (chunk.has_value()) {
            ++next_sequence_;
            // The take freed a slot: bring the workers back up to strength.
            elastic_.top_up();
            return chunk;
        }

        // No chunk: the pipeline stopped early. Report why, deterministically.
        //
        // An interrupt outranks a recorded data error. A worker that fails at
        // the moment the user hits Ctrl+C is a race, and reporting its message
        // would make cancellation surface as an arbitrary query error depending
        // on which thread won. The cancellation contract says such a query
        // reports "interrupted", so the interrupt is checked first.
        if (interrupt_requested()) {
            return fail(interrupt_message());
        }
        if (auto failure = ring_.failure(); failure.has_value()) {
            return fail(std::move(*failure));
        }
        return fail("morsel pipeline: missing output morsel");
    }

   private:
    /// One morsel on worker slot `slot` (`ElasticRingProducers`): run the
    /// slot's private chain over its rows and publish. False, with the failure
    /// recorded, when the worker must stop. An exception is converted to a
    /// sequence-tagged error by the caller.
    [[nodiscard]] auto run_morsel(std::size_t slot, std::uint64_t sequence) -> bool {
        auto& worker = workers_[slot];
        const auto [begin, end] = morsel_row_range(input_->rows(), grain_, sequence);
        worker.source->set_morsel(begin, end, sequence);
        auto produced = worker.chain->next();
        if (!produced.has_value()) {
            ring_.record_error(sequence, std::move(produced.error()));
            return false;
        }
        if (!produced->has_value()) {
            ring_.record_fault(sequence, "morsel pipeline: worker produced no output morsel");
            return false;
        }
        Chunk out = std::move(**produced);
        if (out.sequence != sequence || out.row_offset != begin) {
            ring_.record_fault(sequence, "morsel pipeline: morsel identity gap or reordering");
            return false;
        }
        ring_.publish(sequence, std::move(out));
        return true;
    }

    // Called from the destructor, so nothing here may throw: an escaping
    // exception during destruction terminates the process. Worker bodies are
    // already noexcept and convert failures into pipeline errors, so there is
    // nothing for `wait()` to rethrow — this guards the path regardless.
    void cancel_and_join() noexcept {
        try {
            ring_.cancel();
            elastic_.join();
        } catch (...) {  // NOLINT(bugprone-empty-catch)
            // Nothing left to report: the caller is either unwinding or has
            // already chosen the message it will return.
        }
    }

    // Drain the pipeline cleanly at EOF, then check the per-worker chains really
    // are exhausted: a chain still holding a suppressed schema carrier would
    // mean a morsel was coalesced away rather than emitted.
    [[nodiscard]] auto finish() -> std::expected<std::optional<Chunk>, std::string> {
        finished_ = true;
        elastic_.join();
        // Same precedence as `next()`: a cancelled run reports cancellation
        // even if a worker also failed on its way out.
        if (interrupt_requested()) {
            return std::unexpected(interrupt_message());
        }
        if (auto failure = ring_.failure(); failure.has_value()) {
            return std::unexpected(std::move(*failure));
        }
        for (auto& worker : workers_) {
            auto trailing = worker.chain->next();
            if (!trailing.has_value()) {
                return std::unexpected(std::move(trailing.error()));
            }
            if (trailing->has_value()) {
                return std::unexpected("morsel pipeline: unexpected trailing morsel");
            }
        }
        return std::optional<Chunk>{};
    }

    [[nodiscard]] auto fail(std::string message)
        -> std::expected<std::optional<Chunk>, std::string> {
        finished_ = true;
        cancel_and_join();
        return std::unexpected(std::move(message));
    }

    // `input_` is declared first so it outlives `workers_`: the chains read it
    // through raw pointers, and the batch is joined before any member is
    // destroyed.
    std::unique_ptr<Table> input_;
    std::vector<MorselWorkerChain> workers_;
    std::size_t grain_ = 1;
    std::uint64_t morsel_count_ = 0;
    WorkerPool* pool_;

    // The ordered handoff between the workers and this operator's `next()`.
    OrderedChunkRing ring_;

    std::uint64_t next_sequence_ = 0;
    bool started_ = false;
    bool finished_ = false;
    // Last: its workers use every member above, so it is joined and
    // destroyed before any of them.
    ElasticRingProducers elastic_;
};

// Runtime-multithreading Phase 2: the two-phase parallel filter.
//
// What the ordered merger above cannot remove is the merge itself. Each worker
// materializes its morsel's surviving rows, and `MaterializeOperator` then
// copies all of them again into one table — so a filter pipeline copies its
// output twice where the serial path copies it once. That is why morsel parallelism wins
// track OUTPUT size rather than input size: a selective predicate wins easily,
// and a bulk one loses no matter how much input work is parallelized.
//
// A filter cannot simply presize its output and skip the merge, because its
// cardinality is data-dependent — nobody knows where morsel 7's rows belong
// until morsels 0-6 have been counted. So run the filter in two passes:
//
//   Phase A   every morsel evaluates the predicate and packs its surviving
//             rows into keep words, in parallel. Only the counts matter after.
//   (serial)  an exclusive prefix sum over those counts gives each morsel the
//             row — and, for string columns, the byte — where its output
//             begins. The output is then allocated ONCE, at exactly the
//             final size.
//   Phase B   every morsel gathers its rows straight into that shared output
//             at its own offset, in parallel. The slices are disjoint, so no
//             locking is needed and nothing is copied twice.
//
// The result is emitted as ONE chunk, which `MaterializeOperator` moves instead
// of concatenating. Ordering is structural — a morsel's rows land at its
// prefix-sum offset — so there is no ring, no merger, and the output is
// byte-identical to the serial filter's.
//
// What it costs: phase A's keep words are held for every morsel at once, which
// is one bit per input row (2.5MB for 20M rows), and phase B re-walks them.
// Neither re-evaluates the predicate.
//
// Writing into disjoint output ROWS is only disjoint in MEMORY for columns
// storing at least one addressable unit per row. `Column<bool>` and validity
// bitmaps pack 64 rows to a word, so two morsels meeting mid-word touch the
// same word; `gather_selection_into` resolves that with the shared-word rule
// (see `SharedBitWords` in filter.cpp) rather than excluding those columns.
// `filter_gather_is_thread_safe` remains as the allowlist that keeps a future
// column kind out until someone has checked it.
//
// Note a 64-row-aligned grain would NOT have made those columns safe, which is
// the tempting shortcut: an output offset is the prefix sum of POPCOUNTS, not
// of morsel sizes, so a morsel keeping 37 of its 64 rows already leaves the
// next one starting mid-word. Grain only aligns the SOURCE read, and reads
// never race.
class TwoPhaseFilterOperator final : public Operator {
   public:
    TwoPhaseFilterOperator(std::unique_ptr<Table> input, const ir::Expr& predicate,
                           bool fused_project, std::vector<const ir::Node*> tail,
                           const ScalarRegistry* scalars, FilterOutputLayout layout,
                           std::size_t grain, std::uint64_t morsel_count, std::size_t workers,
                           WorkerPool& pool)
        : input_(std::move(input)),
          predicate_(&predicate),
          fused_project_(fused_project),
          tail_(std::move(tail)),
          scalars_(scalars),
          layout_(std::move(layout)),
          grain_(grain == 0 ? 1 : grain),
          morsel_count_(morsel_count),
          workers_(workers),
          pool_(&pool) {
        selections_.resize(static_cast<std::size_t>(morsel_count_));
        row_at_.assign(static_cast<std::size_t>(morsel_count_), 0);
    }

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (done_) {
            return std::optional<Chunk>{};
        }
        done_ = true;
        auto table = run();
        if (!table.has_value()) {
            return std::unexpected(std::move(table.error()));
        }
        // Sequence 0 / row_offset 0: this operator emits the pipeline's whole
        // output at once, so it is trivially the first and only morsel.
        return std::optional<Chunk>{table_to_chunk(std::move(table.value()), ChunkIdentity{})};
    }

    [[nodiscard]] auto run() -> std::expected<Table, std::string> {
        const std::size_t n_cols = layout_.output.columns.size();
        const bool has_strings = std::ranges::any_of(layout_.src_of_dst, [&](std::size_t src) {
            return std::holds_alternative<Column<std::string>>(*input_->columns[src].column);
        });
        if (has_strings) {
            chars_at_.assign(static_cast<std::size_t>(morsel_count_),
                             std::vector<std::size_t>(n_cols, 0));
        }

        if (auto failure = run_over_morsels([this](std::uint64_t sequence) { phase_a(sequence); });
            failure.has_value()) {
            return std::unexpected(std::move(*failure));
        }

        // Exclusive prefix sums: each morsel's counts become its offsets, and
        // the running totals become the output's exact size. Serial on purpose
        // — it is O(morsels), not O(rows).
        std::size_t rows_total = 0;
        for (std::size_t m = 0; m < selections_.size(); ++m) {
            row_at_[m] = rows_total;
            rows_total += selections_[m].kept;
        }
        std::vector<std::size_t> chars_total(n_cols, 0);
        if (has_strings) {
            for (std::size_t d = 0; d < n_cols; ++d) {
                for (auto& per_morsel : chars_at_) {
                    const std::size_t count = per_morsel[d];
                    per_morsel[d] = chars_total[d];
                    chars_total[d] += count;
                }
            }
        }

        presize_filter_output(layout_.output, *input_, layout_.src_of_dst, rows_total, chars_total);

        if (auto failure = run_over_morsels([this](std::uint64_t sequence) { phase_b(sequence); });
            failure.has_value()) {
            return std::unexpected(std::move(*failure));
        }
        // The rows' own state, kept with them: each morsel's at its offset.
        if (!input_->row_state.empty()) {
            std::vector<row_state::Part> parts;
            parts.reserve(selections_.size());
            for (std::size_t m = 0; m < selections_.size(); ++m) {
                const auto range = morsel_range(m);
                parts.push_back({.offset = 0,
                                 .state = row_state::select_words(
                                     input_->row_state, selections_[m].keep_words.data(),
                                     selections_[m].keep_words.size(), range.begin, row_at_[m])});
            }
            layout_.output.row_state = row_state::concat(parts);
        }

        // Identical rule to the serial filter: a row-local filter preserves
        // order and time index; a fused projection keeps each only when its
        // column survives.
        apply_table_properties(
            layout_.output, TableProperties::derive(
                                table_properties_of(*input_),
                                [&](const std::string& name) -> KeyFate {
                                    return (!fused_project_ || layout_.output.index.contains(name))
                                               ? KeyFate::kept(name)
                                               : KeyFate::dropped();
                                },
                                RowTransform::Subset));

        // Metadata-only operators above the filter run ONCE over the finished
        // output rather than per morsel. `project_table` / `rename_table` build
        // their result with `add_column_shared` — zero rows copied, O(columns)
        // — so running them serially here costs nothing, while routing the
        // chain through the ordered merger to parallelize them costs the whole
        // merge copy. Measured: `filter … rename` at 93% selectivity was 2.3x
        // SLOWER than serial on the merger.
        //
        // Applying them to the concatenated output is equivalent to applying
        // them per morsel because neither reads a row; and because these are
        // the same two functions the serial path calls, the ordering and
        // time-index rules cannot diverge from it either.
        Table result = std::move(layout_.output);
        for (const ir::Node* node : tail_) {
            auto next = apply_metadata_only(*node, result);
            if (!next.has_value()) {
                return std::unexpected(std::move(next.error()));
            }
            result = std::move(next.value());
        }
        return result;
    }

   private:
    [[nodiscard]] static auto apply_metadata_only(const ir::Node& node, const Table& input)
        -> std::expected<Table, std::string> {
        switch (node.kind()) {
            case ir::NodeKind::Project:
                return project_table(input, ir::node_cast<ir::ProjectNode>(node).columns());
            case ir::NodeKind::Rename:
                return rename_table(input, ir::node_cast<ir::RenameNode>(node).renames());
            default:
                // The pipeline builder only admits `is_metadata_only_node` kinds
                // into `tail_`, so reaching this means the two have drifted.
                invariant_violation("two-phase filter: non-metadata operator in the tail");
        }
    }

    void phase_a(std::uint64_t sequence) {
        const auto rows = morsel_range(sequence);
        // A pipeline predicate is range-native, which refuses an extern call.
        auto selection = compute_filter_selection(*input_, *predicate_, scalars_, rows,
                                                  /*row_limit=*/0, nullptr);
        if (!selection.has_value()) {
            record_error(sequence, std::move(selection.error()));
            return;
        }
        auto& slot = selections_[static_cast<std::size_t>(sequence)];
        slot = std::move(selection.value());
        if (!chars_at_.empty()) {
            count_selected_chars(*input_, layout_.src_of_dst, slot, rows,
                                 chars_at_[static_cast<std::size_t>(sequence)]);
        }
    }

    void phase_b(std::uint64_t sequence) {
        const auto index = static_cast<std::size_t>(sequence);
        gather_selection_into(
            layout_.output, *input_, layout_.src_of_dst, selections_[index], morsel_range(sequence),
            GatherDest{.row = row_at_[index],
                       .char_base = chars_at_.empty() ? nullptr : &chars_at_[index]});
    }

    [[nodiscard]] auto morsel_range(std::uint64_t sequence) const -> RowRange {
        const auto [begin, end] = morsel_row_range(input_->rows(), grain_, sequence);
        return RowRange{.begin = begin, .count = end - begin};
    }

    // Run `body` over every morsel across the pool and join. A failure is
    // reported with the LOWEST morsel sequence, the same determinism rule the
    // ordered merger uses, so which morsel's error a query reports never
    // depends on thread timing. Workers abandon only morsels ABOVE a recorded
    // failure, so no morsel below it is skipped.
    template <typename Body>
    [[nodiscard]] auto run_over_morsels(const Body& body) -> std::optional<std::string> {
        reset_failure();
        std::atomic<std::uint64_t> cursor{0};
        {
            auto batch = pool_->submit(workers_, [&](std::size_t) noexcept {
                while (true) {
                    const std::uint64_t sequence = cursor.fetch_add(1, std::memory_order_relaxed);
                    if (sequence >= morsel_count_) {
                        return;
                    }
                    if (failure_below(sequence) || interrupt_requested()) {
                        return;
                    }
                    // A worker may not unwind into the pool, so an unplanned
                    // exception becomes a sequence-tagged error like any other.
                    // The message itself allocates and the exception most
                    // expected here is bad_alloc, so there is an
                    // allocation-free fallback underneath it.
                    try {
                        body(sequence);
                    } catch (const std::exception& error) {
                        try {
                            record_error(sequence, "parallel filter: worker exception: " +
                                                       std::string(error.what()));
                        } catch (...) {
                            record_fault(sequence,
                                         "parallel filter: worker exception (no memory to "
                                         "report it)");
                        }
                    } catch (...) {
                        record_fault(sequence,
                                     "parallel filter: worker threw a non-standard exception");
                    }
                }
            });
            batch.wait();
        }
        // Same precedence as the ordered merger: an interrupt outranks a
        // recorded data error, so a worker failing as Ctrl+C arrives still
        // reports cancellation rather than an arbitrary error.
        if (interrupt_requested()) {
            return interrupt_message();
        }
        const std::scoped_lock lock(mutex_);
        if (!has_error_) {
            return std::nullopt;
        }
        return error_fixed_ != nullptr ? std::string(error_fixed_) : error_owned_;
    }

    void reset_failure() noexcept {
        const std::scoped_lock lock(mutex_);
        has_error_ = false;
        error_fixed_ = nullptr;
        error_owned_.clear();
    }

    [[nodiscard]] auto failure_below(std::uint64_t sequence) noexcept -> bool {
        const std::scoped_lock lock(mutex_);
        return has_error_ && error_sequence_ < sequence;
    }

    void record_error(std::uint64_t sequence, std::string message) {
        const std::scoped_lock lock(mutex_);
        if (claim_failure(sequence)) {
            error_owned_ = std::move(message);
            error_fixed_ = nullptr;
        }
    }

    void record_fault(std::uint64_t sequence, const char* message) noexcept {
        const std::scoped_lock lock(mutex_);
        if (claim_failure(sequence)) {
            error_owned_.clear();  // frees, never allocates
            error_fixed_ = message;
        }
    }

    [[nodiscard]] auto claim_failure(std::uint64_t sequence) noexcept -> bool {
        if (has_error_ && sequence >= error_sequence_) {
            return false;
        }
        has_error_ = true;
        error_sequence_ = sequence;
        return true;
    }

    // `input_` is declared first so it outlives everything reading it.
    std::unique_ptr<Table> input_;
    const ir::Expr* predicate_;
    bool fused_project_ = false;
    /// Metadata-only operators above the filter, source-to-sink, applied once
    /// to the finished output. Every element is `is_metadata_only_node`.
    std::vector<const ir::Node*> tail_;
    const ScalarRegistry* scalars_;
    FilterOutputLayout layout_;
    std::size_t grain_ = 1;
    std::uint64_t morsel_count_ = 0;
    std::size_t workers_ = 0;
    WorkerPool* pool_;

    // Written by phase A, read by phase B. Every element is touched by exactly
    // one worker (indexed by its own morsel sequence), so these need no lock —
    // the join between the phases is the synchronization.
    std::vector<FilterSelection> selections_;
    std::vector<std::size_t> row_at_;
    std::vector<std::vector<std::size_t>> chars_at_;  // empty when no string column

    std::mutex mutex_;
    bool has_error_ = false;
    std::string error_owned_;
    const char* error_fixed_ = nullptr;
    std::uint64_t error_sequence_ = 0;

    bool done_ = false;
};

// How many workers a pipeline of `morsel_count` morsels over `rows` rows should
// run on: 0 means "stay on the serial morsel chain".
//
// This is the plan's grain-size serial threshold. Below it, task dispatch,
// ring synchronization, and the merge cost more than the map they parallelize —
// cache-resident work should not pay for threads. A single morsel is serial by
// definition, and a one-thread budget means the caller asked for serial.
/// Whether this input is worth morselizing at all — a *different* question from
/// how many workers it deserves, and conflating the two is a trap worth naming.
///
/// A "refused" pipeline used to mean a serial sweep of morsels, which still pays
/// per-morsel materialization and the merge concat. So refusing by dropping the
/// worker count made a small query **slower than never forming a pipeline**:
/// measured 100ms against 36ms for the plain serial path, and it got worse once
/// the grain was derived, because that turned 2 morsels into 32. When the
/// answer is no, the input has to run as ONE whole-table chunk.
[[nodiscard]] auto is_worth_morselizing(const ExecutionContext& exec, std::size_t rows) -> bool {
    return rows >= exec.parallel_min_rows;
}

[[nodiscard]] auto morsel_worker_count(const ExecutionContext& exec, std::uint64_t morsel_count)
    -> std::size_t {
    if (morsel_count < 2 || !exec.can_fan_out()) {
        return 0;
    }
    // Past the parallel gate: consulting the pool here is free of the
    // construct-before-declining hazard because a parallel query has already
    // built it (or is about to, on its first fan-out).
    const std::size_t pool_size = process_worker_pool().size();
    const std::size_t budget = exec.compute_budget();
    std::size_t workers = std::min({budget, pool_size, static_cast<std::size_t>(morsel_count)});
    // Keep a worker free for a downstream stage's batch (a join probe), as the
    // streaming scan pipeline does. Once a deadlock guard, for when every
    // worker could sit parked on the ring; elastic workers never park, and the
    // rule stays because dropping it (here and in the scan pipeline) measured
    // worse, 2026-11-15: PDS-H SF-10 8c geomean 1.006, q13 +7%, q15 +11%.
    // Short runs cannot fill the ring (2W slots) anyway.
    if (workers == pool_size && morsel_count > workers * 3) {
        --workers;
    }
    return workers < 2 ? 0 : workers;
}

[[nodiscard]] auto filter_clean_chunk(Table input, const ir::Expr& predicate,
                                      const ScalarRegistry* scalars, const ExternRegistry* externs,
                                      const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    // Reuse the pipeline's two-phase gather without materializing the rest of the stream.
    if (!on_worker_pool_thread() && exec.can_fan_out() &&
        is_worth_morselizing(exec, input.rows()) && is_range_native_expr(predicate)) {
        const auto grain = morsel_grain(exec, input.rows());
        const auto count = partitioned_morsel_count(input, grain);
        const auto workers = morsel_worker_count(exec, count);
        if (workers >= 2) {
            auto layout = build_filter_output_layout(input, nullptr);
            if (layout && filter_gather_is_thread_safe(input, layout->src_of_dst)) {
                if (exec.parallel_stats != nullptr) {
                    exec.parallel_stats->two_phase_filters.fetch_add(1, std::memory_order_relaxed);
                }
                TwoPhaseFilterOperator filter(std::make_unique<Table>(std::move(input)), predicate,
                                              false, {}, scalars, std::move(*layout), grain, count,
                                              workers, process_worker_pool());
                return filter.run();
            }
        }
    }
    return filter_table(input, predicate, scalars, externs);
}

// Build one eligible row-local parallel-map chain as a morsel pipeline: materialize its
// input subtree once, then run the chain over morsels of that table instead of
// one whole-table chunk. The operators are ordered source-to-sink.
//
// Two executors, one morsel model. A large input fans out across the worker
// pool and is reassembled by `MorselPipelineOperator`'s ordered merger; a small
// one (or a single-threaded budget) runs the same morsels serially through a
// `PartitionedTableSource`, where `MaterializeOperator`'s in-order concat is
// the trivially ordered merger. Both stamp and check the same morsel identity,
// so both are byte-identical to the plain serial chain — which is exactly what
// lets the threshold move without changing an answer.
//
// LOAD-BEARING INVARIANT — materialize before fan-out. The input subtree is
// executed to a `Table` here, on this thread, and every morsel source below
// takes that finished table by reference. That is what makes a deferred/lazy
// source safe in a pipeline: its decode runs exactly once, serially, before any
// worker exists, so neither `LazyTable::cache_` nor a plugin's `decode_`
// closure is ever touched concurrently. It is why `build_operator`'s seam no
// longer screens pipelines for deferred sources.
//
// The morsel sources all take `const Table&`, so the invariant is enforced by
// their signatures rather than by a check. Streaming a source's morsels
// directly into workers would mean handing them something other than a
// finished table — at which point the LazyTable synchronization contract
// applies in full and eligibility has to be re-established.
//
// `scan_pipeline_worker_count` and `build_pipelined_scan` are defined below and
// declared in `pipeline_executor_internal.hpp`; both are consulted by the run
// builder, which decides its own source strategy.

}  // namespace pipeline_executor_detail

namespace pipeline_executor_detail {

/// The steps of a plan's parallel prefix, ordered source-to-sink. A plan
/// records steps sink-first; every executor here composes bottom-up.
auto parallel_pipeline_operators(const physical::Plan& plan) -> std::vector<MapStep> {
    std::vector<MapStep> operators;
    operators.reserve(plan.parallel_step_count());
    for (std::size_t i = plan.parallel_end; i > plan.parallel_begin; --i) {
        operators.push_back(plan.steps[i - 1]);
    }
    return operators;
}

/// The morsel run over a MATERIALIZED input: a two-phase filter, morsel
/// workers, or one whole-table chunk when splitting is not worth it. `operators` are the run's
/// steps, source-to-sink.
auto build_materialized_map_run(const physical::Plan& plan, const std::vector<MapStep>& operators,
                                const ir::Node* input_node, const TableRegistry& registry,
                                const ScalarRegistry* scalars, const ExternRegistry* externs,
                                const ExecutionContext& exec, ModelResult* model_out,
                                bool streaming_consumer)
    -> std::expected<OperatorPtr, std::string> {
    // Build the run's input through the pipeline's source, the way the serial
    // composer does, so an aggregate under the run's filter gets its
    // prefilter even when bare updates between them are the input.
    auto input_op =
        build_pipeline_source(plan, registry, scalars, externs, exec, model_out, input_node);
    if (!input_op.has_value()) {
        return std::unexpected(std::move(input_op.error()));
    }
    auto input_tbl = materialize_operator(std::move(input_op.value()));
    if (!input_tbl.has_value()) {
        return std::unexpected(std::move(input_tbl.error()));
    }
    auto owned = std::make_unique<Table>(std::move(input_tbl.value()));
    const std::size_t grain = morsel_grain(exec, owned->rows());
    const auto expected_morsels = partitioned_morsel_count(*owned, grain);
    // Morselize only when the work would actually fan out. Splitting earns its
    // cost by having several workers share it; with fewer than two the split,
    // the per-morsel gather and the merge concat are all paid for parallelism
    // that was already ruled out, so the whole-table chunk below is the right
    // shape.
    //
    // No time claim is attached to this: measured on its own it moved nothing
    // (`morsels` 92 -> 0 on q12/q14, wall time unchanged), because by the time
    // this runs the input has already been materialized. The run's real cost at
    // a budget of one is that materialize, and it is declined at the
    // construction seam in `build_physical_map_step` instead. What this does
    // earn is an honest counter -- see below -- and not doing work whose only
    // consumer is a worker that will not exist.
    const std::size_t worker_count =
        is_worth_morselizing(exec, owned->rows()) ? morsel_worker_count(exec, expected_morsels) : 0;
    const bool morselize = worker_count >= 2;
    if (exec.parallel_stats != nullptr) {
        auto& stats = *exec.parallel_stats;
        (morselize ? stats.parallel_pipelines : stats.serial_pipelines)
            .fetch_add(1, std::memory_order_relaxed);
        if (morselize) {
            // Only count morsels that are actually formed. Reporting the
            // would-be split for a run that takes the whole-table chunk is what
            // made this cost invisible: `morsels=115` on a query with
            // `parallel=0` reads as work done, not as work paid for and thrown
            // away.
            stats.morsels.fetch_add(expected_morsels, std::memory_order_relaxed);
        }
    }

    if (worker_count >= 2) {
        const auto head =
            operators.empty() ? std::nullopt : range_filter_head(operators.front(), *owned);
        if (exec.parallel_stats != nullptr && head.has_value()) {
            exec.parallel_stats->range_heads.fetch_add(1, std::memory_order_relaxed);
        }

        // A range-native filter can skip the merger entirely by presizing its
        // output — see TwoPhaseFilterOperator. Anything above it must be
        // metadata-only: a row-touching operator would need the per-morsel
        // chunks the two-phase form does not produce, but Project and Rename
        // copy no rows and so are simply run once over the finished output.
        const auto tail = std::span{operators}.subspan(head.has_value() ? 1 : 0);
        if (head.has_value() && std::ranges::all_of(tail, [](const MapStep& step) {
                return is_metadata_only_node(step.node->kind());
            })) {
            auto layout = build_filter_output_layout(*owned, head->project);
            // A missing projected column is left to the ordered merger below,
            // which reports it through the normal evaluation path.
            if (layout.has_value() && filter_gather_is_thread_safe(*owned, layout->src_of_dst)) {
                if (exec.parallel_stats != nullptr) {
                    exec.parallel_stats->two_phase_filters.fetch_add(1, std::memory_order_relaxed);
                }
                // The tail is metadata-only by the check above, so no step in
                // it carries a fused partner; its nodes are the whole story.
                std::vector<const ir::Node*> tail_nodes;
                tail_nodes.reserve(tail.size());
                for (const MapStep& step : tail) {
                    tail_nodes.push_back(step.node);
                }
                return std::make_unique<TwoPhaseFilterOperator>(
                    std::move(owned), *head->predicate, head->project != nullptr,
                    std::move(tail_nodes), scalars, std::move(layout.value()), grain,
                    expected_morsels, worker_count, process_worker_pool());
            }
        }

        std::vector<MorselWorkerChain> workers;
        workers.reserve(worker_count);
        for (std::size_t i = 0; i < worker_count; ++i) {
            auto worker = build_morsel_worker_chain(operators, *owned, scalars, externs, exec);
            if (!worker.has_value()) {
                return std::unexpected(std::move(worker.error()));
            }
            workers.push_back(std::move(worker.value()));
        }
        return std::make_unique<MorselPipelineOperator>(std::move(owned), std::move(workers), grain,
                                                        expected_morsels, process_worker_pool());
    }

    // No second worker, but a consumer that streams and a head filter that
    // evaluates by range: run the one worker chain here, morsel by morsel, so
    // each morsel's survivors are gathered and updated while still in cache.
    // A consumer that materializes keeps the whole-table chunk -- per-morsel
    // output would cost it a concat the single chunk does not.
    if (streaming_consumer && !exec.can_fan_out() && expected_morsels >= 2 && !operators.empty() &&
        (range_filter_head(operators.front(), *owned).has_value() ||
         range_update_filter_columns(operators.front(), *owned).has_value())) {
        auto worker = build_morsel_worker_chain(operators, *owned, scalars, externs, exec);
        if (!worker.has_value()) {
            return std::unexpected(std::move(worker.error()));
        }
        if (exec.parallel_stats != nullptr) {
            exec.parallel_stats->serial_range_runs.fetch_add(1, std::memory_order_relaxed);
        }
        return std::make_unique<SerialMorselRunOperator>(std::move(owned), std::move(*worker),
                                                         grain, expected_morsels);
    }

    if (!morselize) {
        // Too little work to be worth splitting: run the chain over one
        // whole-table chunk. This is the plain serial path — same map
        // operators, same `preserve_empty_morsels = false`, one chunk in and
        // one chunk out — so it costs exactly what not forming a pipeline costs.
        // Morselizing here instead would add a per-morsel gather and a merge
        // concat to buy parallelism that was already judged not worth having.
        OperatorPtr serial = make_table_source(std::move(*owned));
        for (const MapStep& op_node : operators) {
            auto next = build_row_local_map_operator(op_node, std::move(serial), scalars, externs,
                                                     exec, false);
            if (!next.has_value()) {
                return std::unexpected("morsel pipeline: " + next.error());
            }
            serial = std::move(next.value());
        }
        return serial;
    }

    OperatorPtr chain = std::make_unique<PartitionedTableSource>(*owned, grain);
    for (const MapStep& op_node : operators) {
        auto next =
            build_row_local_map_operator(op_node, std::move(chain), scalars, externs, exec, true);
        if (!next.has_value()) {
            // The plan's step vocabulary only admits row-local map kinds.
            return std::unexpected("morsel pipeline: " + next.error());
        }
        chain = std::move(next.value());
    }

    chain = std::make_unique<SerialMorselOrderValidator>(std::move(chain), expected_morsels, grain);
    return std::make_unique<OwningMorselPipelineOperator>(std::move(owned), std::move(chain));
}

/// Run a physical map pipeline over morsels. The plan says which steps may run
/// in parallel (`parallel_steps`) and what feeds them (`parallel_input_node`);
/// this builds that input, materializes it, and executes the prefix over its
/// morsels. It is the pipeline's parallel *mode*, not a separate executor with
/// its own idea of what is eligible.
///
/// `steps` inside a plan are sink-first; the operators here run source-to-sink,
/// so the prefix is reversed once, on the build thread.
auto build_map_pipeline_parallel(const physical::Plan& plan, const TableRegistry& registry,
                                 const ScalarRegistry* scalars, const ExternRegistry* externs,
                                 const ExecutionContext& exec, ModelResult* model_out)
    -> std::expected<OperatorPtr, std::string> {
    // Taken first, so no pipeline built under this one (its input's) sees it.
    const bool streaming_consumer = take_chunk_stream_consumer_offer();
    std::vector<MapStep> operators = parallel_pipeline_operators(plan);
    const ir::Node* input_node = physical::parallel_input_node(plan);
    if (input_node == nullptr) {
        return std::unexpected("map pipeline: parallel mode without an input");
    }

    // Source strategy, decided here because it is a property of this run's
    // input rather than of the query's root. A decomposable deferred scan can
    // feed the run one unit at a time -- decode and maps in the same worker
    // task, the ordered ring feeding whatever is above -- instead of being
    // decoded whole and morselized. Probe scans keep their join-owned dynamic
    // filter timing (a null filter slot is what distinguishes them) and so do
    // not stream here.
    if (exec.stream_scans && input_node->kind() == ir::NodeKind::Scan) {
        const auto& scan = ir::node_cast<ir::ScanNode>(*input_node);
        if (!registry.contains(scan.source_name())) {
            if (const auto* deferred = exec.deferred_scan(scan.source_name());
                deferred != nullptr && deferred->filter == nullptr) {
                auto units = deferred_scan_units(*deferred);
                if (units.size() > 1 && scan_pipeline_worker_count(units.size()) >= 2) {
                    return build_pipelined_scan(operators, true, *deferred, std::move(units),
                                                scalars, externs, exec);
                }
            }
        }
    }

    // Not streamed: the run's steps execute over a materialized input, after
    // any scan pipeline beneath has finished with each chunk. A consumer's
    // worker sink offered for this input would see the wrong chunks.
    (void)take_offered_scan_worker_sink();
    if (plan.stream_only_bottom_updates > 0) {
        // The updates the run reached down through to stream its source come
        // back out: the topmost is the run's input again, built on its own (and
        // streamed by its own pipeline when it can be).
        input_node = plan.steps[plan.parallel_end - plan.stream_only_bottom_updates].node;
        operators.erase(
            operators.begin(),
            operators.begin() + static_cast<std::ptrdiff_t>(plan.stream_only_bottom_updates));
    }
    // Over an in-memory table the planner admits the updates above a filter
    // run for a consumer that takes the run's chunks as they come (see
    // `ChunkStreamConsumerOffer`): each worker then computes them over its
    // morsel's survivors while they are in cache, instead of a second pass
    // over the filtered table. On a q06-shaped global aggregate over 10M
    // rows, that pass re-read the gathered columns from memory.
    if (plan.stream_only_updates == 0 ||
        (streaming_consumer && plan.source == physical::SourceKind::TableScan)) {
        return build_materialized_map_run(plan, operators, input_node, registry, scalars, externs,
                                          exec, model_out, streaming_consumer);
    }
    // The plan admitted the run's top updates for a streamed run only (see
    // `Plan::stream_only_updates`). This one materializes its input, so they
    // come back out and run above it, exactly as the serial composer would
    // have placed them -- the whole-table update splits itself across threads.
    const auto split = operators.end() - static_cast<std::ptrdiff_t>(plan.stream_only_updates);
    const std::vector<MapStep> below(operators.begin(), split);
    // `below` is never empty when bottom updates were taken out: the run they
    // bounded had a step of its own.
    auto run = below.empty()
                   ? build_pipeline_source(plan, registry, scalars, externs, exec, model_out)
                   : build_materialized_map_run(plan, below, input_node, registry, scalars, externs,
                                                exec, model_out, false);
    if (!run.has_value()) {
        return run;
    }
    OperatorPtr chain = std::move(run.value());
    for (auto it = split; it != operators.end(); ++it) {
        const MapStep& step = *it;
        auto next = step.factory(step, std::move(chain), scalars, externs, exec,
                                 &plan.source_signature, false);
        if (!next.has_value()) {
            return next;
        }
        chain = exec.execution_profile == nullptr
                    ? std::move(next.value())
                    : profile_operator(std::move(next.value()), exec.execution_profile, *step.node);
    }
    return chain;
}

/// Streams a deferred lazy scan one source unit at a time instead of decoding
/// the whole source and handing it over as a single chunk.
///
/// This is Phase 1 of the retired pipelined-execution plan
/// (`git show ec861712:plans/pipelined-execution-plan.md`). The decode it
/// performs is the same decode `materialize_deferred_scan` performs, with the
/// same pushdowns — projection, static conjuncts, the dynamic key membership
/// filter, and both fused scans, all restricted to the unit rather than
/// declined (see `LazyTable::project_where_unit`). What changes is only that
/// the rows arrive in pieces, which is the precondition for anything above the
/// scan ever running concurrently with it.
///
/// The plan is fixed once, at construction, for the reason `DeferredScanPlan`
/// documents: re-reading the shared filter slot per unit could apply to unit 3
/// a bound that units 0-2 never saw.
///
/// **Phase 2 (concurrent units).** Units are decoded a WINDOW at a time on
/// worker threads rather than one after another, and the window after the one
/// being served is already decoding. Phase 1 measured why: decoding units
/// serially cut total work (pool work on q01 fell 234ms -> 125ms) but raised
/// 8-core wall, because the pool saw one short burst per unit with a serial
/// phase between and occupancy fell to 0.14. Nothing was too small to
/// parallelize — there was just never more than one unit's worth of work
/// available at a time.
///
/// Decoding a unit on a worker is safe, and specifically so:
///
///   * `LazyTable::acquire_reader` hands each concurrent acquisition its OWN
///     reader product, under a mutex, and a product owns all the mutable
///     decoder state. That is exactly what the reader pool was built for.
///   * `project_where_unit` never WRITES `cache_` — a unit holds a fragment of
///     a column, so it must not — and concurrent reads of it are fine. This is
///     load-bearing now, not just a correctness nicety: routing any part of the
///     unit path back through `project()`, which does cache, would turn this
///     into a data race.
///   * Every inner parallel path (`parallel_readers`, `for_row_ranges`,
///     `filter_selection`) checks `on_worker_pool_thread()` and runs serial
///     inside a task, so the outer window is the only level of parallelism and
///     nothing submits from a worker into a saturated pool.
///
/// Ordering is preserved exactly: workers claim units from a shared cursor and
/// write only their own slot, and chunks are served in unit order with
/// `sequence` / `row_offset` assigned on the calling thread. The categorical
/// remap also stays on the calling thread, in unit order, because it folds each
/// chunk into a dictionary shared with every earlier one.
class DeferredScanSourceOperator final : public Operator {
   public:
    DeferredScanSourceOperator(const DeferredScan& scan, std::vector<SourceUnit> units,
                               const ExecutionContext& exec)
        : scan_(&scan), units_(std::move(units)), exec_(&exec), window_(unit_window(exec)) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        while (true) {
            if (served_ < ready_.size()) {
                auto& slot = ready_[served_++];
                if (!slot.has_value()) {
                    return std::unexpected(std::move(slot.error()));
                }
                auto chunk = emit(std::move(*slot));
                if (!chunk.has_value()) {
                    return std::unexpected(std::move(chunk.error()));
                }
                if (!chunk->has_value()) {
                    continue;  // the unit's rows were all filtered out
                }
                return chunk;
            }
            // Out of decoded units: put the next window in flight and wait for
            // it.
            //
            // Dispatching the window AFTER this one here too, so the consumer's
            // work would overlap the next decode, is a MEASURED DEAD END. It
            // doubles how much of the source is decoded at once — peak RSS on a
            // 25-row-group scan went 161MB -> 244MB — and returns nothing,
            // because the consumer is a blocking operator that eats chunks
            // faster than they decode, so there is no consumer work to overlap
            // with. Real overlap needs a pipeline that keeps running while the
            // scan decodes, which is the rest of Phase 2, not a deeper queue.
            //
            // `inflight_pending_`, not `batch_`: a one-unit window decodes on
            // this thread and never submits, so a `batch_`-based test reports
            // "nothing in flight" and drops a window that has already been
            // decoded. That silently lost every unit after the first whenever
            // the query was not parallel, and every trailing single-unit window
            // when it was.
            if (!inflight_pending_) {
                if (dispatched_ >= units_.size()) {
                    // A stream must still carry its schema when every unit was
                    // empty after scan pushdown.  Without this carrier,
                    // MaterializeOperator sees end-of-stream as its first
                    // result and returns a column-less Table, unlike the
                    // equivalent eager scan (and unlike a filter above an
                    // ordinary table source).  Keep the first empty unit out
                    // of the normal pipeline -- several streaming operators
                    // intentionally do not consume empty chunks -- and emit it
                    // only when it is the sole result.
                    if (empty_schema_carrier_.has_value()) {
                        auto carrier = std::move(*empty_schema_carrier_);
                        empty_schema_carrier_.reset();
                        return emit_schema_carrier(std::move(carrier));
                    }
                    return std::optional<Chunk>{};
                }
                dispatch();
            }
            harvest();
        }
    }

   private:
    /// How many units to decode at once. One means serial, which is what a
    /// non-parallel query, a single-thread budget, and a call already running
    /// inside a pool task all get — the last because submitting from a worker
    /// deadlocks against a saturated pool.
    static auto unit_window(const ExecutionContext& exec) -> std::size_t {
        if (!exec.can_fan_out() || on_worker_pool_thread()) {
            return 1;
        }
        const auto& pool = process_worker_pool();
        const std::size_t budget = exec.compute_budget();
        return std::max<std::size_t>(1, std::min(budget, pool.size()));
    }

    /// Put the next window of units in flight. Returns without blocking:
    /// `WorkerPool::submit` is asynchronous, which is what makes the overlap
    /// possible — and which is also why everything the body touches is a
    /// member rather than a local.
    void dispatch() {
        if (!plan_.has_value()) {
            plan_ = plan_deferred_scan(*scan_);
        }
        window_begin_ = dispatched_;
        window_count_ = std::min(window_, units_.size() - dispatched_);
        dispatched_ += window_count_;
        inflight_.clear();
        inflight_.resize(window_count_);
        inflight_pending_ = true;
        if (window_count_ == 1) {
            // Nothing to overlap and no reason to pay for a pool round trip.
            inflight_[0] = decode_unit(0);
            return;
        }
        cursor_.store(0, std::memory_order_relaxed);
        batch_ = process_worker_pool().submit(window_count_, [this](std::size_t /*worker*/) {
            for (std::size_t i = cursor_.fetch_add(1, std::memory_order_relaxed); i < window_count_;
                 i = cursor_.fetch_add(1, std::memory_order_relaxed)) {
                inflight_[i] = decode_unit(i);
            }
        });
    }

    /// One unit's decode, as run by a worker. Never throws out of the body: a
    /// `Batch` rethrows the first escaped exception at `wait()`, which would
    /// lose the other units' errors and unwind through the pool.
    auto decode_unit(std::size_t slot) -> std::expected<Table, std::string> {
        if (!plan_.has_value()) {
            return std::unexpected("streamed scan: unit decoded before the scan was planned");
        }
        try {
            auto table = materialize_deferred_scan_unit(*scan_, *plan_,
                                                        units_[window_begin_ + slot], *exec_);
            if (table.has_value()) {
                normalize_time_index(*table);
            }
            return table;
        } catch (const std::exception& e) {
            return std::unexpected(std::string("streamed scan: ") + e.what());
        }
    }

    void harvest() {
        if (batch_.has_value()) {
            batch_->wait();
            batch_.reset();
        }
        ready_ = std::move(inflight_);
        inflight_.clear();
        inflight_pending_ = false;
        served_ = 0;
    }

    /// Turn a decoded unit into the chunk to hand upward, or nullopt when it
    /// carries no rows.
    ///
    /// A unit whose every row the scan's predicates rejected carries nothing.
    /// Skipping it is not just an optimization: an empty chunk with columns is
    /// a shape some operators would rather not meet, and dropping it changes no
    /// result. A column-less chunk is a different thing — it carries a row
    /// count for `count()` — and is kept.
    auto emit(Table table) -> std::expected<std::optional<Chunk>, std::string> {
        if (!table.columns.empty() && table.rows() == 0) {
            if (!empty_schema_carrier_.has_value()) {
                empty_schema_carrier_ = std::move(table);
            }
            return std::optional<Chunk>{};
        }
        // A non-empty result makes a deferred carrier unnecessary.
        empty_schema_carrier_.reset();
        if (auto unified = dictionaries_.unify(table.columns); !unified.has_value()) {
            return std::unexpected("streamed scan: " + unified.error());
        }
        Chunk chunk;
        const std::size_t rows = table.rows();
        chunk.set_properties(table.properties());
        chunk.columns = std::move(table.columns);
        if (chunk.columns.empty()) {
            chunk.logical_rows = table.logical_rows;
        }
        chunk.sequence = sequence_++;
        chunk.row_offset = emitted_rows_;
        emitted_rows_ += rows;
        return std::optional<Chunk>{std::move(chunk)};
    }

    /// Materialize the one schema carrier retained when scan pushdown rejected
    /// every row.  It follows the ordinary source identity convention: first
    /// chunk, at row zero.  Dictionary unification remains necessary because a
    /// zero-row categorical still carries dictionary identity as part of its
    /// schema.
    auto emit_schema_carrier(Table table) -> std::expected<std::optional<Chunk>, std::string> {
        if (auto unified = dictionaries_.unify(table.columns); !unified.has_value()) {
            return std::unexpected("streamed scan: " + unified.error());
        }
        Chunk chunk;
        chunk.set_properties(table.properties());
        chunk.columns = std::move(table.columns);
        if (chunk.columns.empty()) {
            chunk.logical_rows = table.logical_rows;
        }
        chunk.sequence = sequence_++;
        chunk.row_offset = emitted_rows_;
        return std::optional<Chunk>{std::move(chunk)};
    }

    const DeferredScan* scan_;
    // Planned on first use, not at construction: a scan built as a join's
    // left input is built before the join's right side, and the join fills
    // the scan's `stream_filter` only once it has that side.
    std::optional<DeferredScanPlan> plan_;
    std::vector<SourceUnit> units_;
    const ExecutionContext* exec_;
    /// Every Categorical column, remapped at emission onto a dictionary shared
    /// by all this source's chunks.
    ///
    /// Parquet writes one dictionary PER ROW GROUP, and a unit is one row
    /// group, so without this each chunk's codes would mean something different
    /// from the last one's — and the operators that compare dictionary identity
    /// to take a fast path (grouping, joins, the packed key encoder) would be
    /// comparing codes across dictionaries that disagree. The whole-file decode
    /// never had this problem because it merged the groups' dictionaries
    /// itself. `ChunkedParquetSourceOperator` solves it the same way.
    ///
    /// **One lookup per dictionary ENTRY, never per row.** Interning row by row
    /// is a string hash per row, and it does not announce itself: TPC-H's
    /// `l_returnflag` and `l_linestatus` are plain `string` in the Arrow schema
    /// and only become Categorical because the writer dictionary-encoded them,
    /// so a query that never mentions a categorical type still pays. Measured
    /// on q01, per-row interning cost 114ms of the scan's 160ms — the entire
    /// regression against the materialized path, on the calling thread where
    /// nothing could overlap it. A dictionary has a handful of entries and a
    /// unit has a million rows; the difference is the whole cost.
    CategoricalDictionaryUnifier dictionaries_;

    /// Units decoded and waiting to be served, in unit order, and how many of
    /// them have been.
    std::vector<std::expected<Table, std::string>> ready_;
    std::size_t served_ = 0;
    /// First empty, column-bearing unit.  It becomes a schema carrier only if
    /// every unit was empty; otherwise empty units stay invisible to the
    /// streaming operators above this source.
    std::optional<Table> empty_schema_carrier_;
    /// The window currently being decoded. Workers write disjoint slots of
    /// this, so it must not be resized while `batch_` is live.
    std::vector<std::expected<Table, std::string>> inflight_;
    std::optional<WorkerPool::Batch> batch_;
    /// Whether `inflight_` holds a dispatched window awaiting harvest. Not
    /// derivable from `batch_`: a one-unit window is decoded inline.
    bool inflight_pending_ = false;
    std::atomic<std::size_t> cursor_{0};
    std::size_t window_begin_ = 0;
    std::size_t window_count_ = 0;

    std::size_t dispatched_ = 0;
    std::size_t emitted_rows_ = 0;
    std::uint64_t sequence_ = 0;
    std::size_t window_ = 1;
};

// A one-chunk source owned by one scan-pipeline worker. The worker replaces
// the pending chunk for every source unit it claims, then pulls the private
// row-local chain exactly once. Keeping the chain private is what makes its
// mutable per-operator state safe without locks.
class ScanPipelineSource final : public Operator {
   public:
    void set(Chunk chunk) { pending_ = std::move(chunk); }

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (!pending_.has_value()) {
            return std::optional<Chunk>{};
        }
        auto chunk = std::move(*pending_);
        pending_.reset();
        return std::optional<Chunk>{std::move(chunk)};
    }

   private:
    std::optional<Chunk> pending_;
};

struct ScanPipelineWorker {
    ScanPipelineSource* source = nullptr;
    OperatorPtr chain;
    /// Produces a unit's rows in place of the scan decode (`build_unit_pipeline`);
    /// empty for a scan pipeline. Private to this worker, like `chain`.
    UnitProducer produce;
};

[[nodiscard]] auto build_scan_pipeline_worker(const std::vector<MapStep>& operators,
                                              const ScalarRegistry* scalars,
                                              const ExternRegistry* externs,
                                              const ExecutionContext& exec)
    -> std::expected<ScanPipelineWorker, std::string> {
    auto source = std::make_unique<ScanPipelineSource>();
    ScanPipelineWorker worker{.source = source.get(), .chain = std::move(source), .produce = {}};
    for (const MapStep& op_node : operators) {
        auto next = build_row_local_map_operator(op_node, std::move(worker.chain), scalars, externs,
                                                 exec, true);
        if (!next.has_value()) {
            return std::unexpected("scan pipeline: " + next.error());
        }
        worker.chain = std::move(next.value());
    }
    return worker;
}

/// A bounded source-to-map pipeline.
///
/// Each worker claims one source unit, decodes it with all globally planned
/// pushdowns intact, immediately runs the row-local operator chain, and
/// publishes the result into a bounded ordered ring. The caller drains that
/// ring into the next blocking operator. Thus decode of unit N+1, row-local
/// work on unit N, and consumption of an earlier unit can all be live at once;
/// there is no materialized table or whole-window wait between those stages.
class PipelinedScanOperator final : public Operator {
   public:
    /// `scan` is null when every worker has a `produce` function instead.
    PipelinedScanOperator(const DeferredScan* scan, std::vector<SourceUnit> units,
                          std::vector<ScanPipelineWorker> workers, const ExecutionContext& exec,
                          WorkerPool& pool, std::shared_ptr<ScanWorkerSink> sink = nullptr,
                          std::unique_ptr<ExecutionContext> consumer_exec = nullptr,
                          std::optional<ScanPipelineWorker> consumer_worker = std::nullopt)
        : scan_(scan),
          units_(std::move(units)),
          workers_(std::move(workers)),
          exec_(&exec),
          pool_(&pool),
          sink_(std::move(sink)),
          consumer_exec_(std::move(consumer_exec)),
          consumer_worker_(std::move(consumer_worker)),
          // A helping consumer gets one more round of slack (see
          // `run_consumer_unit`); without it the workers find no free slot
          // behind it.
          window_(std::max<std::size_t>(workers_.size() * 2, 2) +
                  (consumer_worker_.has_value() ? workers_.size() : 0)),
          ring_(window_, ElasticRingProducers::producers_for(workers_.size())),
          elastic_(ring_, units_.size(), workers_.size(), "scan pipeline",
                   [this](std::size_t slot, std::uint64_t sequence) {
                       return run_worker_unit(slot, static_cast<std::size_t>(sequence));
                   }) {}

    ~PipelinedScanOperator() override { cancel_and_join(); }

    PipelinedScanOperator(const PipelinedScanOperator&) = delete;
    auto operator=(const PipelinedScanOperator&) -> PipelinedScanOperator& = delete;
    PipelinedScanOperator(PipelinedScanOperator&&) = delete;
    auto operator=(PipelinedScanOperator&&) -> PipelinedScanOperator& = delete;

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (finished_) {
            return std::optional<Chunk>{};
        }
        start();

        while (next_sequence_ < units_.size()) {
            // With no pool workers (`build_unit_pipeline` on a one-thread pool)
            // the ring has no producer to wait for: the consumer runs every unit.
            while (consumer_worker_.has_value() &&
                   (workers_.empty() || !ring_.can_take(next_sequence_)) && run_consumer_unit()) {
            }
            std::optional<Chunk> produced = ring_.take(next_sequence_);
            if (!produced.has_value()) {
                // Stopped before this unit: cancelled, failed, or out of
                // workers. The ring reports the lowest-sequence failure, so the
                // message does not depend on which worker lost a race.
                if (auto failure = ring_.failure(); failure.has_value()) {
                    return fail(std::move(*failure));
                }
                return fail(interrupt_requested() ? interrupt_message()
                                                  : "scan pipeline: missing output unit");
            }
            ++next_sequence_;
            // The take freed a slot: bring the workers back up to strength.
            elastic_.top_up();
            Chunk chunk = std::move(*produced);
            if (!chunk.columns.empty() && chunk.rows() == 0) {
                if (!empty_schema_carrier_.has_value()) {
                    empty_schema_carrier_ = std::move(chunk);
                }
                continue;
            }

            empty_schema_carrier_.reset();
            const std::size_t unit = next_sequence_ - 1;
            if (emit_batch_rows_ != 0) {
                if (auto unified = normalize_categorical_dictionaries(chunk);
                    !unified.has_value()) {
                    return fail(std::move(unified.error()));
                }
                batch_rows_ += chunk.rows();
                batch_chunks_.push_back(std::move(chunk));
                if (batch_rows_ >= emit_batch_rows_) {
                    return emit_batch();
                }
                continue;
            }
            if (sink_ == nullptr) {
                if (auto unified = normalize_categorical_dictionaries(chunk);
                    !unified.has_value()) {
                    return fail(std::move(unified.error()));
                }
            } else {
                std::vector<DeferredCategoricalRemap> deferred;
                if (auto unified = normalize_categorical_dictionaries(
                        chunk, sink_->untranslated_columns(unit, chunk), &deferred);
                    !unified.has_value()) {
                    return fail(std::move(unified.error()));
                }
                if (!sink_->on_emit(unit, chunk, deferred)) {
                    for (const auto& remap : deferred) {
                        if (auto translated = remap.translate(chunk.columns[remap.column]);
                            !translated.has_value()) {
                            return fail("scan pipeline: " + translated.error());
                        }
                    }
                } else if (!deferred.empty() && exec_->parallel_stats != nullptr) {
                    exec_->parallel_stats->untranslated_categorical_columns.fetch_add(
                        deferred.size(), std::memory_order_relaxed);
                }
            }
            restamp(chunk);
            return std::optional<Chunk>{std::move(chunk)};
        }

        if (!batch_chunks_.empty()) {
            return emit_batch();
        }
        finish_workers();
        finished_ = true;
        if (empty_schema_carrier_.has_value()) {
            auto carrier = std::move(*empty_schema_carrier_);
            empty_schema_carrier_.reset();
            if (auto unified = normalize_categorical_dictionaries(carrier); !unified.has_value()) {
                return fail(std::move(unified.error()));
            }
            restamp(carrier);
            return std::optional<Chunk>{std::move(carrier)};
        }
        return std::optional<Chunk>{};
    }

    /// Append an operator to every worker's private chain (and the helping
    /// consumer's), so it runs on the core that produced the unit. Only before
    /// the first `next()`, and never under a worker sink, which was offered for
    /// the chain as built. `attach` receives the context that chain runs under:
    /// a step that may fan out must use it, because the consumer's is serial.
    [[nodiscard]] auto can_attach_worker_step() const noexcept -> bool {
        return !started_ && sink_ == nullptr;
    }

    [[nodiscard]] auto attach_worker_step(const WorkerStepAttach& attach) -> bool {
        if (!can_attach_worker_step()) {
            return false;
        }
        for (auto& worker : workers_) {
            worker.chain = attach(std::move(worker.chain), *exec_);
        }
        if (consumer_worker_.has_value()) {
            consumer_worker_->chain = attach(std::move(consumer_worker_->chain), *consumer_exec_);
        }
        return true;
    }

    /// Emit consecutive non-empty units together until a chunk holds at least
    /// `rows` rows (0 = one chunk per unit). The boundaries depend only on the
    /// units' row counts, never on worker count or timing.
    void set_emit_batch_rows(std::size_t rows) noexcept { emit_batch_rows_ = rows; }

   private:
    void start() {
        if (started_) {
            return;
        }
        started_ = true;
        if (scan_ != nullptr) {
            plan_ = plan_deferred_scan(*scan_);
        }
        elastic_.start(*pool_);
    }

    /// One unit on worker slot `slot` (`ElasticRingProducers`): decode it,
    /// run the slot's private chain over it, publish. False, with the failure
    /// recorded, when the worker must stop.
    [[nodiscard]] auto run_worker_unit(std::size_t slot, std::size_t sequence) -> bool {
        auto result = run_unit(workers_[slot], sequence, *exec_);
        if (!result.has_value()) {
            ring_.record_error(sequence, std::move(result.error()));
            return false;
        }
        if (sink_ != nullptr && result->rows() != 0) {
            sink_->on_worker_chunk(sequence, *result);
        }
        ring_.publish(sequence, std::move(*result));
        return true;
    }

    /// The consumer, about to park on the next unit, runs one unclaimed unit
    /// itself instead. False when there is none it may take, or the run stopped.
    ///
    /// A long source leaves one pool thread spare (`scan_pipeline_worker_count`),
    /// so without this the consumer and that spare both idle while the workers
    /// decode: q06 at 8 cores kept 7 of 8 cores busy. The spare stays spare --
    /// it is what a downstream batch needs -- and the consumer, which is not a
    /// pool thread, does the eighth core's share.
    ///
    /// While it runs a unit it releases nothing, so it claims one only when a
    /// further round of worker claims still fits in the ring behind it: on q01,
    /// whose units are heavy, a consumer that claimed anywhere in the window
    /// parked the workers for as long as it helped and gained nothing. The
    /// window carries that extra round. A claimed sequence is inside the window
    /// the consumer holds open itself, so its `acquire` cannot park.
    [[nodiscard]] auto run_consumer_unit() -> bool {
        if (!consumer_worker_.has_value()) {
            return false;  // only a pipeline with a consumer worker runs units here
        }
        auto& cursor = elastic_.cursor();
        std::uint64_t sequence = cursor.load(std::memory_order_relaxed);
        do {
            if (sequence >= units_.size() ||
                sequence + workers_.size() >= next_sequence_ + window_) {
                return false;
            }
        } while (!cursor.compare_exchange_weak(sequence, sequence + 1, std::memory_order_relaxed));
        if (ring_.acquire(sequence) == OrderedChunkRing::Acquire::Abandon) {
            return false;
        }
        if (interrupt_requested()) {
            ring_.cancel();
            return false;
        }
        try {
            auto result = run_unit(*consumer_worker_, sequence, *consumer_exec_);
            if (!result.has_value()) {
                ring_.record_error(sequence, std::move(result.error()));
                return false;
            }
            if (sink_ != nullptr && result->rows() != 0) {
                sink_->on_worker_chunk(sequence, *result);
            }
            ring_.publish(sequence, std::move(*result));
        } catch (const std::exception& error) {
            ring_.record_error(sequence,
                               "scan pipeline: worker exception: " + std::string(error.what()));
            return false;
        }
        return true;
    }

    [[nodiscard]] auto run_unit(ScanPipelineWorker& worker, std::size_t sequence,
                                const ExecutionContext& exec) -> std::expected<Chunk, std::string> {
        std::expected<Table, std::string> decoded;
        if (worker.produce) {
            decoded = worker.produce(sequence, exec);
        } else if (!plan_.has_value()) {
            return std::unexpected("scan pipeline: unit run before the scan was planned");
        } else {
            decoded = materialize_deferred_scan_unit(*scan_, *plan_, units_[sequence], exec);
        }
        if (!decoded.has_value()) {
            return std::unexpected(std::move(decoded.error()));
        }
        normalize_time_index(*decoded);
        worker.source->set(table_to_chunk(
            std::move(*decoded),
            ChunkIdentity{.sequence = sequence, .row_offset = units_[sequence].start}));
        auto produced = worker.chain->next();
        if (!produced.has_value()) {
            return std::unexpected(std::move(produced.error()));
        }
        if (!produced->has_value()) {
            return std::unexpected("scan pipeline: row-local chain dropped a source unit");
        }
        Chunk chunk = std::move(**produced);
        if (chunk.sequence != sequence) {
            return std::unexpected("scan pipeline: row-local chain reordered a source unit");
        }
        return chunk;
    }

    [[nodiscard]] auto emit_batch() -> std::expected<std::optional<Chunk>, std::string> {
        Chunk out;
        if (batch_chunks_.size() == 1) {
            out = std::move(batch_chunks_.front());
        } else {
            auto table =
                MaterializeOperator(std::make_unique<ChunkListSource>(std::move(batch_chunks_)))
                    .run();
            if (!table.has_value()) {
                return fail(std::move(table.error()));
            }
            out = table_to_chunk(std::move(*table));
        }
        batch_chunks_.clear();
        batch_rows_ = 0;
        restamp(out);
        return std::optional<Chunk>{std::move(out)};
    }

    void restamp(Chunk& chunk) noexcept {
        chunk.sequence = emitted_sequence_++;
        chunk.row_offset = emitted_rows_;
        emitted_rows_ += chunk.rows();
    }

    // Parquet dictionaries are local to row groups. Ordered publication is the
    // one serial point where chunks are remapped onto one shared dictionary,
    // preserving the existing streamed-source contract for downstream keys.
    //
    // A column listed in `untranslated` (and without validity) still joins the
    // shared dictionary -- the dictionary grows exactly as if it had been
    // remapped -- but keeps its unit-local codes; its remap goes to `deferred`
    // for the sink's consumer, which translates the rows only if it reads them.
    [[nodiscard]] auto normalize_categorical_dictionaries(
        Chunk& chunk, const std::vector<std::size_t>& untranslated = {},
        std::vector<DeferredCategoricalRemap>* deferred = nullptr)
        -> std::expected<void, std::string> {
        for (std::size_t i = 0; i < chunk.columns.size(); ++i) {
            auto& entry = chunk.columns[i];
            const auto* local = std::get_if<Column<Categorical>>(entry.column.get());
            if (local == nullptr || dictionaries_.owns(i, *local)) {
                continue;
            }
            if (deferred != nullptr && !entry.validity.has_value() &&
                std::ranges::find(untranslated, i) != untranslated.end()) {
                const auto& remap = dictionaries_.remap(i, *local);
                deferred->push_back(DeferredCategoricalRemap{
                    .column = i, .shared = dictionaries_.shared(i), .remap = remap});
                continue;
            }
            auto translated = dictionaries_.translate(i, *local, entry.validity);
            if (!translated.has_value()) {
                return std::unexpected("scan pipeline: column '" + entry.name +
                                       "': " + translated.error());
            }
            entry.column = std::make_shared<ColumnValue>(std::move(*translated));
        }
        return {};
    }

    void finish_workers() {
        elastic_.join();
        if (validated_) {
            return;
        }
        validated_ = true;
        const auto validate = [](ScanPipelineWorker& worker) {
            auto trailing = worker.chain->next();
            if (!trailing.has_value()) {
                throw std::runtime_error(trailing.error());
            }
            if (trailing->has_value()) {
                throw std::runtime_error("scan pipeline: unexpected trailing output");
            }
        };
        for (auto& worker : workers_) {
            validate(worker);
        }
        if (consumer_worker_.has_value()) {
            validate(*consumer_worker_);
        }
    }

    void cancel_and_join() noexcept {
        ring_.cancel();
        try {
            finish_workers();
        } catch (...) {  // NOLINT(bugprone-empty-catch)
        }
    }

    [[nodiscard]] auto fail(std::string message)
        -> std::expected<std::optional<Chunk>, std::string> {
        finished_ = true;
        cancel_and_join();
        return std::unexpected(std::move(message));
    }

    const DeferredScan* scan_;
    // Planned on first use, not at construction: a scan built as a join's
    // left input is built before the join's right side, and the join fills
    // the scan's `stream_filter` only once it has that side.
    std::optional<DeferredScanPlan> plan_;
    std::vector<SourceUnit> units_;
    std::vector<ScanPipelineWorker> workers_;
    const ExecutionContext* exec_;
    WorkerPool* pool_;
    std::shared_ptr<ScanWorkerSink> sink_;
    // The consumer's own chain and its serial context, present when a pool
    // thread was left spare (`run_consumer_unit`). Serial because the consumer
    // is not a pool thread, so `on_worker_pool_thread()` would not stop its
    // decode fanning out over a pool the workers already fill.
    std::unique_ptr<ExecutionContext> consumer_exec_;
    std::optional<ScanPipelineWorker> consumer_worker_;
    std::size_t window_ = 2;
    // The same ordered handoff the morsel executor uses: one implementation of
    // the bounded, sequence-ordered producer/consumer shape.
    OrderedChunkRing ring_;
    CategoricalDictionaryUnifier dictionaries_;
    std::optional<Chunk> empty_schema_carrier_;
    std::size_t emit_batch_rows_ = 0;
    std::vector<Chunk> batch_chunks_;
    std::size_t batch_rows_ = 0;
    std::size_t next_sequence_ = 0;
    std::size_t emitted_rows_ = 0;
    std::uint64_t emitted_sequence_ = 0;
    bool started_ = false;
    bool finished_ = false;
    bool validated_ = false;
    // Last: its workers use every member above, so it is joined and
    // destroyed before any of them.
    ElasticRingProducers elastic_;
};

/// A bounded asynchronous boundary between two pipeline segments.
///
/// The existing executor is pull-based, which is ideal for operator-local
/// state but normally means a parent cannot start its work until its child has
/// returned from `next()`. This stage retains that contract at both ends while
/// driving its child on a dedicated scheduler thread and holding at most two
/// ordered chunks between them. A breaker below the stage may therefore build
/// or probe the next chunk while a row-local parent (or the next breaker) is
/// working on the preceding one.
///
/// This deliberately does not borrow a WorkerPool thread. A streamed scan
/// already owns pool tasks, and putting the stage on that same fixed pool
/// reintroduces the saturated-pool deadlock that the scan producer's worker
/// reservation avoids. The query lease limits this to one query, while the
/// builder only inserts stages at breaker boundaries, so this is bounded by
/// plan depth rather than morsel count.
class PipelinedStageOperator final : public Operator {
   public:
    PipelinedStageOperator(OperatorPtr child, ExecutionProfileEntry* entry)
        : child_(std::move(child)), entry_(entry) {}

    ~PipelinedStageOperator() override { cancel_and_join(); }

    PipelinedStageOperator(const PipelinedStageOperator&) = delete;
    auto operator=(const PipelinedStageOperator&) -> PipelinedStageOperator& = delete;
    PipelinedStageOperator(PipelinedStageOperator&&) = delete;
    auto operator=(PipelinedStageOperator&&) -> PipelinedStageOperator& = delete;

    /// The child, while the producer thread has not started and so nothing else
    /// touches it; null after.
    [[nodiscard]] auto unstarted_child() noexcept -> Operator* {
        return started_ ? nullptr : child_.get();
    }

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        start();
        std::expected<std::optional<Chunk>, std::string> result = std::optional<Chunk>{};
        {
            std::unique_lock lock(mutex_);
            // Idle, not serial work: waiting on the stage's producer thread. When
            // this stage is nested under another pipeline, `next()` runs on a
            // pool worker, so the wait must keep the pool moving.
            cooperative_ring_wait(ready_, lock, [this] {
                return !ready_chunks_.empty() || producer_done_ || failure_.has_value();
            });
            if (failure_.has_value()) {
                result = std::unexpected(std::move(*failure_));
                failure_.reset();
            } else if (!ready_chunks_.empty()) {
                result = std::optional<Chunk>{std::move(ready_chunks_.front())};
                ready_chunks_.pop_front();
            } else {
                done_ = true;
            }
        }
        space_.notify_one();
        if (!result.has_value()) {
            cancel_and_join();
            return result;
        }
        if (done_) {
            join();
        }
        return result;
    }

   private:
    static constexpr std::size_t kCapacity = 2;

    void start() {
        if (started_) {
            return;
        }
        started_ = true;
        producer_ = std::thread([this] {
            // Declare what kind of thread this is. It is deliberately NOT a pool
            // worker — it is long-lived and parks on the consumer's ring
            // backpressure, which a fixed-size pool cannot host — but it must
            // still be countable, and the profiler must not charge its work to
            // the calling thread's self time.
            const StageThreadScope stage_thread;
            produce();
        });
    }

    void produce() noexcept {
        try {
            while (true) {
                {
                    std::unique_lock lock(mutex_);
                    // Backpressure: the producer has filled the ring and the
                    // consumer has not drained it. Idle time on a runtime-owned
                    // thread, and the mirror image of the consumer's park at the
                    // other end of the same ring — a large value here means the
                    // CONSUMER is the bottleneck. `RingWaitScope` routes it to
                    // this thread's stage ledger.
                    const RingWaitScope ring_wait;
                    space_.wait(lock,
                                [this] { return cancelled_ || ready_chunks_.size() < kCapacity; });
                    if (cancelled_) {
                        return;
                    }
                }

                auto next = [&] {
                    // Scoped per pull, mirroring ProfiledOperator, so the
                    // backpressure wait above stays outside it.
                    const ExecutionProfileScope scope(entry_, ProfilePhase::Next);
                    return child_->next();
                }();
                if (!next.has_value()) {
                    fail(std::move(next.error()));
                    return;
                }
                if (!next->has_value()) {
                    {
                        const std::scoped_lock lock(mutex_);
                        producer_done_ = true;
                    }
                    ready_.notify_all();
                    return;
                }

                {
                    const std::scoped_lock lock(mutex_);
                    if (cancelled_) {
                        return;
                    }
                    // There is one producer. The capacity check immediately
                    // before `child_->next()` therefore reserves this slot:
                    // only the consumer can change the queue size meanwhile.
                    ready_chunks_.push_back(std::move(**next));
                }
                ready_.notify_one();
            }
        } catch (const std::exception& error) {
            fail("pipeline stage: producer exception: " + std::string(error.what()));
        } catch (...) {
            fail("pipeline stage: producer threw a non-standard exception");
        }
    }

    void fail(std::string message) noexcept {
        {
            const std::scoped_lock lock(mutex_);
            if (!failure_.has_value()) {
                failure_ = std::move(message);
            }
            producer_done_ = true;
        }
        ready_.notify_all();
    }

    void join() noexcept {
        if (producer_.joinable()) {
            producer_.join();
        }
    }

    void cancel_and_join() noexcept {
        {
            const std::scoped_lock lock(mutex_);
            cancelled_ = true;
        }
        ready_.notify_all();
        space_.notify_all();
        join();
    }

    OperatorPtr child_;
    // The operator this stage was built for. `profile_operator` wraps the
    // STAGE, not the child, so the producer thread runs unwrapped code and had
    // no profile frame at all: anything it submitted to the pool was attributed
    // to no operator, and a fully parallel scan read as zero pool work. The
    // producer pushes a scope for this entry so its work has an owner.
    ExecutionProfileEntry* entry_ = nullptr;
    std::thread producer_;
    std::deque<Chunk> ready_chunks_;
    std::mutex mutex_;
    std::condition_variable ready_;
    std::condition_variable space_;
    std::optional<std::string> failure_;
    bool started_ = false;
    bool producer_done_ = false;
    bool cancelled_ = false;
    bool done_ = false;
};

[[nodiscard]] auto make_pipelined_stage(OperatorPtr child, const ExecutionContext& exec,
                                        ExecutionProfileEntry* entry) -> OperatorPtr {
    if (!exec.can_fan_out() || on_worker_pool_thread() || process_worker_pool().size() < 2) {
        return child;
    }
    if (exec.parallel_stats != nullptr) {
        exec.parallel_stats->pipelined_stages.fetch_add(1, std::memory_order_relaxed);
    }
    return std::make_unique<PipelinedStageOperator>(std::move(child), entry);
}

[[nodiscard]] auto make_pipelined_stage_if(OperatorPtr child, bool eligible,
                                           const ExecutionContext& exec,
                                           ExecutionProfileEntry* entry) -> OperatorPtr {
    return eligible ? make_pipelined_stage(std::move(child), exec, entry) : std::move(child);
}

/// Whether a scan of `unit_count` units over `workers` pool threads must leave
/// one spare. The rule began as a deadlock guard for when every pool thread
/// could remain parked behind ring backpressure: the ring holds 2W results and
/// workers had claimed at most another W units, so a source of at most 3W
/// units let one worker exit after the first chunk was released. Elastic
/// workers (`ElasticRingProducers`) never park, so that hazard
/// is gone; the spare remains the thread a downstream batch starts on and the
/// slot the helping consumer fills. Dropping it measured worse (2026-11-15,
/// PDS-H SF-10 8c: geomean 1.006, q13 +7%, q15 +11%), so it stays.
[[nodiscard]] auto scan_pipeline_needs_spare(std::size_t workers, std::size_t pool_size,
                                             std::size_t unit_count) -> bool {
    return workers == pool_size && unit_count > workers * 3;
}

[[nodiscard]] auto scan_pipeline_worker_count(std::size_t unit_count) -> std::size_t {
    const auto& pool = process_worker_pool();
    if (pool.size() < 2) {
        // With one pool thread there is no worker to reserve for a downstream
        // operator batch. Running the producer there can deadlock as soon as a
        // breaker submits work and waits, so keep the serial window source.
        return 0;
    }
    // The decode pipeline is the one consumer sized against the POOL rather
    // than the compute budget: it is what the extra threads were added for.
    // `ExecutionContext::parallel_threads` deliberately does not cap it;
    // configure_parallel_from_env uses that field for compute only.
    const std::size_t budget = pool.size();
    std::size_t workers = std::min({budget, pool.size(), unit_count});
    // Smaller sources keep the full decode budget; longer sources reserve one
    // thread for downstream batches, and the consumer works in its place
    // (`PipelinedScanOperator::run_consumer_unit`).
    if (scan_pipeline_needs_spare(workers, pool.size(), unit_count)) {
        --workers;
    }
    return workers;
}

auto make_deferred_scan_source(const DeferredScan& scan, std::vector<SourceUnit> units,
                               const ExecutionContext& exec) -> OperatorPtr {
    return std::make_unique<DeferredScanSourceOperator>(scan, std::move(units), exec);
}

[[nodiscard]] auto build_pipelined_scan(const std::vector<MapStep>& operators,
                                        bool count_as_pipeline, const DeferredScan& scan,
                                        std::vector<SourceUnit> units,
                                        const ScalarRegistry* scalars,
                                        const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<OperatorPtr, std::string> {
    const std::size_t worker_count = scan_pipeline_worker_count(units.size());
    if (worker_count == 0) {
        return std::unexpected("scan pipeline requires a worker");
    }
    std::vector<ScanPipelineWorker> workers;
    workers.reserve(worker_count);
    for (std::size_t i = 0; i < worker_count; ++i) {
        auto worker = build_scan_pipeline_worker(operators, scalars, externs, exec);
        if (!worker.has_value()) {
            return std::unexpected(std::move(worker.error()));
        }
        workers.push_back(std::move(*worker));
    }
    std::unique_ptr<ExecutionContext> consumer_exec;
    std::optional<ScanPipelineWorker> consumer_worker;
    if (scan_pipeline_needs_spare(worker_count + 1, process_worker_pool().size(), units.size())) {
        consumer_exec = std::make_unique<ExecutionContext>(exec);
        consumer_exec->parallel_threads = 1;
        auto worker = build_scan_pipeline_worker(operators, scalars, externs, *consumer_exec);
        if (!worker.has_value()) {
            return std::unexpected(std::move(worker.error()));
        }
        consumer_worker = std::move(*worker);
    }
    if (exec.parallel_stats != nullptr) {
        if (count_as_pipeline) {
            exec.parallel_stats->parallel_pipelines.fetch_add(1, std::memory_order_relaxed);
        }
        exec.parallel_stats->morsels.fetch_add(units.size(), std::memory_order_relaxed);
        exec.parallel_stats->pipelined_scans.fetch_add(1, std::memory_order_relaxed);
    }
    return std::make_unique<PipelinedScanOperator>(
        &scan, std::move(units), std::move(workers), exec, process_worker_pool(),
        take_offered_scan_worker_sink(), std::move(consumer_exec), std::move(consumer_worker));
}

auto build_unit_pipeline(std::vector<SourceUnit> units, const UnitProducerFactory& make_producer,
                         const ExecutionContext& exec) -> OperatorPtr {
    // The units, and so the chunks downstream sees, never depend on how many
    // workers there are: with none to spare the calling thread runs them all,
    // in the same order and with the same boundaries. Anything downstream that
    // reduces per chunk then reduces identically at every core count.
    const std::size_t worker_count = scan_pipeline_worker_count(units.size());
    const auto make_worker = [&] {
        auto source = std::make_unique<ScanPipelineSource>();
        ScanPipelineWorker worker{
            .source = source.get(), .chain = std::move(source), .produce = {}};
        worker.produce = make_producer();
        return worker;
    };
    std::vector<ScanPipelineWorker> workers;
    workers.reserve(worker_count);
    for (std::size_t i = 0; i < worker_count; ++i) {
        workers.push_back(make_worker());
    }
    std::unique_ptr<ExecutionContext> consumer_exec;
    std::optional<ScanPipelineWorker> consumer_worker;
    if (worker_count == 0 ||
        scan_pipeline_needs_spare(worker_count + 1, process_worker_pool().size(), units.size())) {
        consumer_exec = std::make_unique<ExecutionContext>(exec);
        consumer_exec->parallel_threads = 1;
        consumer_worker = make_worker();
    }
    if (exec.parallel_stats != nullptr) {
        exec.parallel_stats->morsels.fetch_add(units.size(), std::memory_order_relaxed);
        exec.parallel_stats->pipelined_scans.fetch_add(1, std::memory_order_relaxed);
    }
    // No worker sink: one is only ever offered for a row-local chain over a scan.
    auto pipeline = std::make_unique<PipelinedScanOperator>(
        nullptr, std::move(units), std::move(workers), exec, process_worker_pool(), nullptr,
        std::move(consumer_exec), std::move(consumer_worker));
    // Breakers above still fan out per chunk and size that fan-out from the
    // chunk (distinct's floor, the aggregate's morsel cut): per-unit join output
    // starved q16's distinct into a serial run (+95%). Batch to the decode
    // unit's own target until those breakers are per-worker sinks
    // (`plans/streaming-pipelines-plan.md`, slice 2).
    constexpr std::size_t kEmitBatchRows = std::size_t{1} << 20;
    pipeline->set_emit_batch_rows(kEmitBatchRows);
    return pipeline;
}

auto is_attachable_worker_pipeline(const Operator& op) -> bool {
    const auto* pipeline = dynamic_cast<const PipelinedScanOperator*>(&op);
    return pipeline != nullptr && pipeline->can_attach_worker_step();
}

auto unbatch_pipeline_output(Operator& op) -> bool {
    // A stage only moves its child's chunks to another thread: the batching is
    // its child's, and the stage thread is where it would run.
    if (auto* stage = dynamic_cast<PipelinedStageOperator*>(&op)) {
        Operator* child = stage->unstarted_child();
        return child != nullptr && unbatch_pipeline_output(*child);
    }
    auto* pipeline = dynamic_cast<PipelinedScanOperator*>(&op);
    if (pipeline == nullptr) {
        return false;
    }
    pipeline->set_emit_batch_rows(0);
    return true;
}

auto try_attach_worker_step(Operator& op, const WorkerStepAttach& attach) -> bool {
    auto* pipeline = dynamic_cast<PipelinedScanOperator*>(&op);
    return pipeline != nullptr && pipeline->attach_worker_step(attach);
}

/// A breaker only earns a scheduler thread when its probe input can actually
/// publish more than one source unit. Registered tables and one-unit readers
/// return a single chunk, so staging them merely moves the same serial call to
/// another thread. Keep this structural test at build time: it avoids putting
/// a speculative thread on the hot path and makes the queue capacity an
/// overlap buffer rather than an accidental materialization boundary.
[[nodiscard]] auto has_multi_unit_deferred_scan(const ir::Node& node, const TableRegistry& registry,
                                                const ExecutionContext& exec) -> bool {
    if (node.kind() == ir::NodeKind::Scan) {
        const auto& scan = ir::node_cast<ir::ScanNode>(node);
        if (registry.contains(scan.source_name())) {
            return false;
        }
        const auto* deferred = exec.deferred_scan(scan.source_name());
        return deferred != nullptr && deferred->filter == nullptr &&
               deferred_scan_units(*deferred).size() > 1;
    }
    return std::ranges::any_of(node.children(), [&](const ir::NodePtr& child) {
        return has_multi_unit_deferred_scan(*child, registry, exec);
    });
}

}  // namespace pipeline_executor_detail

namespace {
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
thread_local std::shared_ptr<ScanWorkerSink> offered_scan_worker_sink;
}  // namespace

ScanWorkerSinkOffer::ScanWorkerSinkOffer(std::shared_ptr<ScanWorkerSink> sink)
    : previous_(std::exchange(offered_scan_worker_sink, std::move(sink))) {}

ScanWorkerSinkOffer::~ScanWorkerSinkOffer() {
    offered_scan_worker_sink = std::move(previous_);
}

auto take_offered_scan_worker_sink() -> std::shared_ptr<ScanWorkerSink> {
    return std::exchange(offered_scan_worker_sink, nullptr);
}

namespace {
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
thread_local bool offered_chunk_stream_consumer = false;
}  // namespace

ChunkStreamConsumerOffer::ChunkStreamConsumerOffer(bool offered)
    : previous_(std::exchange(offered_chunk_stream_consumer, offered)) {}

ChunkStreamConsumerOffer::~ChunkStreamConsumerOffer() {
    offered_chunk_stream_consumer = previous_;
}

auto take_chunk_stream_consumer_offer() -> bool {
    return std::exchange(offered_chunk_stream_consumer, false);
}

auto chunk_stream_consumer_offered() -> bool {
    return offered_chunk_stream_consumer;
}

}  // namespace ibex::runtime
