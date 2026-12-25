// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "execution_profile_internal.hpp"

#ifdef __linux__
#include <sched.h>
#endif

namespace ibex::runtime {

// A single-threaded WebAssembly build (Emscripten without `-pthread`, i.e. no
// SharedArrayBuffer — the case for GitHub Pages hosting) cannot create a
// `std::thread`: the constructor aborts at runtime. On that target the pool
// spawns no workers and every `submit()` runs its bodies inline on the calling
// thread. Nested fan-out therefore just recurses on the stack, sequentially.
// Every other target keeps the real threaded pool.
#if defined(__EMSCRIPTEN__) && !defined(__EMSCRIPTEN_PTHREADS__)
inline constexpr bool kInlinePool = true;
#else
inline constexpr bool kInlinePool = false;
#endif

struct WorkerPool::Batch::State {
    std::function<void(std::size_t)> body;
    // A batch remembers how to help its owning pool make progress. This is
    // deliberately kept on the state rather than inferred from thread-local
    // state: a pool worker may wait on a batch belonging to any WorkerPool.
    std::function<bool()> assist_one;

    std::mutex mutex;
    std::condition_variable done;
    std::size_t remaining = 0;
    std::exception_ptr error;
    std::size_t error_worker = 0;
    ExecutionProfileEntry* profile_entry = nullptr;
    bool account_wait = true;
    // When this batch was submitted from inside a task body, points at the
    // submitting thread's `outstanding_nested` counter; the last task to
    // finish decrements it. Lets a cooperative waiter tell "I have nested work
    // in flight" (assist) from "I have not fanned out" (park plainly).
    std::atomic<std::int32_t>* nested_debit = nullptr;
};

struct WorkerPool::TaskGroup::State {
    State(WorkerPool* owner, std::size_t active_bound)
        : pool(owner), profile_entry(current_execution_profile_entry()), max_active(active_bound) {}

    WorkerPool* pool = nullptr;
    /// One per pool task: every body when unbounded, every lane when bounded.
    /// Touched only by the submitting thread.
    std::vector<WorkerPool::Batch> batches;
    ExecutionProfileEntry* profile_entry = nullptr;
    bool barrier_recorded = false;
    bool waited = false;

    // Bounded mode (`max_active != 0`). Bodies wait in `pending`, tagged with
    // their submission index, and at most `max_active` lanes drain them. A
    // lane leaves only after seeing `pending` empty under `mutex`, and
    // `submit` pushes and decides whether to start a lane under the same lock,
    // so a body can never be queued with no lane left to run it.
    std::size_t max_active = 0;
    std::mutex mutex;
    std::deque<std::pair<std::size_t, std::function<void()>>> pending;
    std::size_t active = 0;
    std::size_t submitted = 0;
    /// The earliest-submitted body that threw, matching the unbounded mode,
    /// where `wait()` joins batches in submission order.
    std::size_t error_index = 0;
    std::exception_ptr error;

    void run_lane() noexcept {
        for (;;) {
            std::pair<std::size_t, std::function<void()>> item;
            {
                const std::scoped_lock lock(mutex);
                if (pending.empty()) {
                    --active;
                    return;
                }
                item = std::move(pending.front());
                pending.pop_front();
            }
            try {
                item.second();
            } catch (...) {
                const std::scoped_lock lock(mutex);
                if (error == nullptr || item.first < error_index) {
                    error = std::current_exception();
                    error_index = item.first;
                }
            }
        }
    }
};

namespace {

// Monotonic id stamped on every batch at submit. A cooperative waiter only runs
// a queued task whose generation is *newer* than the one its own thread is
// currently executing — i.e. strictly nested work, submitted by this task or a
// descendant. Running an older or equal generation would let a thread parked in
// a ring wait pick up a *sibling* from its own batch, which then parks on the
// same ring and recurses without bound (a `MorselPipelineOperator` worker in
// `OrderedChunkRing::acquire` grabbing another `run_worker` was exactly that).
// The gate covers `wait_for_batch`'s assist too. Left ungated there, a waiter
// picked up an unrelated older scan-worker task that parked on its ring and
// stranded the nested decode the waiter was blocked on (q19 hung about one run
// in three).
std::atomic<std::uint64_t> g_submit_gen{0};

struct Task {
    std::shared_ptr<WorkerPool::Batch::State> state;
    std::size_t worker_id = 0;
    std::uint64_t gen = 0;
};

// Mirrors `ExecutionProfileScope`'s `Frame::child_ns`, but one level up: a
// pool worker that hits ring backpressure inside its own task body can
// cooperatively run a *nested* `run_task` (see `cooperative_ring_wait`). That
// nested call records its own busy time into its own entry's `pool_work_ns`.
// Without this, the outer task's own recording — `elapsed - parked` — still
// includes the nested call's entire wall-clock span (both its busy and its
// parked time; the nested call's own `take_pool_park_ns` drains the shared
// counter before the outer task gets to read it), so that span is credited
// twice: correctly to the nested entry, and again, folded in, to the outer
// entry. `child_ns` here is the total wall time this thread spent inside
// nested `run_task` calls while running the current one; the outer task
// subtracts it before recording its own self time, the same way
// `ExecutionProfileScope` subtracts child scopes.
struct TaskProfileFrame {
    TaskProfileFrame* parent = nullptr;
    std::uint64_t child_ns = 0;
};

struct StageLedger;

/// What the pool knows of a thread.
struct ThreadState {
    /// The generation of the task this thread is running, or 0 on a thread that
    /// is not inside `run_task`. Saved and restored across nested `run_task`
    /// calls.
    std::uint64_t running_gen = 0;
    /// Batches this thread has submitted that have not yet completed. Non-zero
    /// only while a fan-out this thread kicked off is still running, which is
    /// the one situation in which a cooperative ring wait on this thread has
    /// work to do. Atomic because the decrement runs on whichever thread
    /// finishes the batch.
    std::atomic<std::int32_t> outstanding_nested{0};
    /// True on a thread owned by some WorkerPool. Set for the thread's whole
    /// life, not per task, so it is correct anywhere down a task's call stack.
    bool on_pool_thread = false;
    bool on_stage_thread = false;
    TaskProfileFrame* task_frame = nullptr;
    /// This stage thread's slot, or null off a stage thread.
    StageLedger* stage_ledger = nullptr;
};

auto own_thread_state() -> ThreadState& {
    thread_local ThreadState state;
    return state;
}

auto own_process_worker_pool() -> WorkerPool&;

}  // namespace

/// Everything a module that did not start the pool needs to take part in it.
/// The pool alone is not enough. A plugin has its own copy of this file's
/// globals, and a worker that looks itself up in those finds an ordinary thread:
/// it then blocks on a nested batch instead of running it, and once every worker
/// does so the query hangs.
struct WorkerPoolHost {
    WorkerPool& (*pool)();
    ThreadState& (*thread)();
    std::atomic<std::uint64_t>* submit_gen;
};

namespace {

constinit const WorkerPoolHost g_own_host{
    .pool = &own_process_worker_pool, .thread = &own_thread_state, .submit_gen = &g_submit_gen};

/// The host's in a plugin, and otherwise this module's own.
constinit std::atomic<const WorkerPoolHost*> g_host{&g_own_host};

[[nodiscard]] auto thread_state() -> ThreadState& {
    return g_host.load(std::memory_order_acquire)->thread();
}

[[nodiscard]] auto next_submit_gen() -> std::uint64_t {
    return g_host.load(std::memory_order_acquire)
               ->submit_gen->fetch_add(1, std::memory_order_relaxed) +
           1;
}

/// Runs one worker body and settles its slot in the batch. Exceptions are
/// captured rather than propagated: a throw out of a pool thread would
/// terminate the process, and the batch's owner rethrows deterministically
/// (lowest worker id wins) from `wait()`.
void run_task(const Task& task) {
    auto& state = *task.state;
    ThreadState& thread = thread_state();
    TaskProfileFrame frame;
    frame.parent = thread.task_frame;
    thread.task_frame = &frame;
    const auto profile_start = state.profile_entry == nullptr
                                   ? std::chrono::steady_clock::time_point{}
                                   : std::chrono::steady_clock::now();
    // Drop any park this thread accumulated before the body began, so a
    // previous task's leftover cannot be charged to this one.
    if (state.profile_entry != nullptr) {
        (void)take_pool_park_ns();
    }
    std::exception_ptr caught;
    const std::uint64_t outer_gen = thread.running_gen;
    thread.running_gen = task.gen;
    try {
        state.body(task.worker_id);
    } catch (...) {
        caught = std::current_exception();
    }
    thread.running_gen = outer_gen;
    thread.task_frame = frame.parent;
    // Attribute the worker's time BEFORE settling the batch. `profile_entry`
    // points into the query's profile state, and nothing here keeps that alive:
    // the moment `remaining` reaches zero the waiter may return, finish the
    // query, and drop the last reference to it. Recording afterwards leaves a
    // window — narrow, and only when profiling is on — in which this thread
    // writes into freed memory.
    if (state.profile_entry != nullptr) {
        const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - profile_start);
        // A worker that parked on ring backpressure was not working. Counting
        // that park as worker time made a blocked worker read as a busy one and
        // made `occupancy` overstate how much of the machine was in use.
        // Clamped: the two are sampled by the same clock but the subtraction
        // must not underflow on an unsigned duration.
        const auto parked = std::min(take_pool_park_ns(), elapsed);
        const auto own = elapsed - parked;
        // See `TaskProfileFrame`: subtract time this task's body spent inside
        // a nested `run_task`, which already recorded itself.
        const auto nested = std::chrono::nanoseconds{
            std::min<std::uint64_t>(frame.child_ns, static_cast<std::uint64_t>(own.count()))};
        record_execution_profile_worker(state.profile_entry, own - nested);
        record_execution_profile_pool_idle(state.profile_entry, parked);
        if (frame.parent != nullptr) {
            frame.parent->child_ns += static_cast<std::uint64_t>(elapsed.count());
        }
    }
    std::atomic<std::int32_t>* debit_to_settle = nullptr;
    {
        const std::scoped_lock lock(state.mutex);
        if (caught != nullptr && (state.error == nullptr || task.worker_id < state.error_worker)) {
            state.error = caught;
            state.error_worker = task.worker_id;
        }
        --state.remaining;
        if (state.remaining == 0) {
            debit_to_settle = std::exchange(state.nested_debit, nullptr);
        }
    }
    if (debit_to_settle != nullptr) {
        debit_to_settle->fetch_sub(1, std::memory_order_relaxed);
    }
    state.done.notify_all();
}

[[nodiscard]] auto env_value(const char* name) -> std::string_view {
    const char* raw = std::getenv(name);  // NOLINT(concurrency-mt-unsafe)
    return raw == nullptr ? std::string_view{} : std::string_view{raw};
}

}  // namespace

// Apple's libc++ (macOS clang-werror leg) doesn't ship std::jthread yet.
// jthread buys nothing here beyond auto-join on destruction (no stop_token
// use), so std::thread with an explicit join in ~WorkerPool is equivalent.
#ifdef __cpp_lib_jthread
using PoolThread = std::jthread;
#else
using PoolThread = std::thread;
#endif

struct WorkerPool::Impl {
    std::mutex mutex;
    std::condition_variable work;
    std::deque<Task> queue;
    bool stopping = false;
    std::vector<PoolThread> threads;
};

// Declared rather than included: `invariant_violation` lives in the
// interpreter's internal header, and this file is a lower-level primitive that
// should not depend on it. Defined in interpreter.cpp, same library.
[[noreturn]] void invariant_violation(std::string_view detail);

namespace {

std::atomic<std::size_t> g_stage_threads_live{0};
std::atomic<std::size_t> g_stage_threads_peak{0};

[[nodiscard]] auto steady_ns() noexcept -> std::uint64_t {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                          std::chrono::steady_clock::now().time_since_epoch())
                                          .count());
}

/// One thread's time inside one state, in a form a sampler can window.
///
/// Two fields rather than one running total because a total alone cannot answer
/// the question. A thread parked for a whole query never wakes inside it, so it
/// never adds to `closed_ns`; only `open_since_ns` reveals that it was idle the
/// entire time. Both are needed, and `idle_between` combines them.
struct IntervalLedger {
    std::atomic<std::uint64_t> closed_ns{0};
    /// Start of the interval in progress, or 0 when the thread is not in it.
    std::atomic<std::uint64_t> open_since_ns{0};
};

void interval_open(IntervalLedger& ledger) noexcept {
    ledger.open_since_ns.store(steady_ns(), std::memory_order_relaxed);
}

void interval_close(IntervalLedger& ledger) noexcept {
    const auto started = ledger.open_since_ns.exchange(0, std::memory_order_relaxed);
    if (started != 0) {
        ledger.closed_ns.fetch_add(steady_ns() - started, std::memory_order_relaxed);
    }
}

/// A stage thread tracks two intervals: how long it has existed, and how long it
/// has been parked on backpressure. One slot holds both, so the pair cannot
/// drift out of correspondence the way two separate registries could.
struct StageLedger {
    IntervalLedger live;
    IntervalLedger park;
};

template <typename Ledger>
struct LedgerRegistry {
    std::mutex mutex;
    // Deque, not vector: the sampler and the owning thread both hold references
    // into this, and a vector would invalidate them on growth.
    std::deque<Ledger> ledgers;
    // Slots whose thread has exited, available for reuse. Pool threads never
    // retire so their registry never uses this. Stage threads are spawned per
    // staged breaker per query, and without reuse a long REPL session would
    // accumulate one slot per breaker ever executed.
    std::vector<Ledger*> free;
};

/// Never destroyed, for the same reason `process_worker_pool_state` is not: a
/// runtime thread may outlive static destruction on a host that unloads the
/// library, and it writes to its ledger on every park.
template <typename Ledger>
auto ledger_registry() -> LedgerRegistry<Ledger>& {
    static auto* registry = new LedgerRegistry<Ledger>();
    return *registry;
}

template <typename Ledger>
auto acquire_ledger() -> Ledger& {
    auto& registry = ledger_registry<Ledger>();
    const std::lock_guard lock(registry.mutex);
    if (!registry.free.empty()) {
        Ledger* reused = registry.free.back();
        registry.free.pop_back();
        // Deliberately NOT reset. `idle_between` reads a slot's `closed_ns` as a
        // delta across the window, so zeroing it on reuse would make that delta
        // underflow and silently drop the reused slot's time. A slot stands for
        // "some thread of this species", not one particular thread, and for a
        // SUM that is all the identity needed.
        return *reused;
    }
    return registry.ledgers.emplace_back();
}

template <typename Ledger>
void release_ledger(Ledger& ledger) {
    auto& registry = ledger_registry<Ledger>();
    const std::lock_guard lock(registry.mutex);
    registry.free.push_back(&ledger);
}

/// Read every slot's `project(slot)` interval into a sample.
template <typename Ledger, typename Project>
[[nodiscard]] auto sample_ledgers(Project project) -> IdleSample {
    IdleSample sample;
    sample.at_ns = steady_ns();
    auto& registry = ledger_registry<Ledger>();
    const std::lock_guard lock(registry.mutex);
    sample.threads.reserve(registry.ledgers.size());
    for (const auto& slot : registry.ledgers) {
        const IntervalLedger& ledger = project(slot);
        sample.threads.emplace_back(ledger.closed_ns.load(std::memory_order_relaxed),
                                    ledger.open_since_ns.load(std::memory_order_relaxed));
    }
    return sample;
}

}  // namespace

auto sample_pool_idle() -> IdleSample {
    return sample_ledgers<IntervalLedger>(std::identity{});
}

auto sample_stage_park() -> IdleSample {
    return sample_ledgers<StageLedger>(
        [](const StageLedger& slot) -> const IntervalLedger& { return slot.park; });
}

auto sample_stage_live() -> IdleSample {
    return sample_ledgers<StageLedger>(
        [](const StageLedger& slot) -> const IntervalLedger& { return slot.live; });
}

void stage_park_begin() noexcept {
    if (StageLedger* const ledger = thread_state().stage_ledger; ledger != nullptr) {
        interval_open(ledger->park);
    }
}

void stage_park_end() noexcept {
    if (StageLedger* const ledger = thread_state().stage_ledger; ledger != nullptr) {
        interval_close(ledger->park);
    }
}

auto idle_between(const IdleSample& begin, const IdleSample& end) -> std::chrono::nanoseconds {
    std::uint64_t total = 0;
    for (std::size_t i = 0; i < end.threads.size(); ++i) {
        const auto [closed_end, start_end] = end.threads[i];
        const auto [closed_begin, start_begin] =
            i < begin.threads.size() ? begin.threads[i] : std::pair<std::uint64_t, std::uint64_t>{};
        // Parks that CLOSED during the window. A park already running at `begin`
        // closes inside it with its whole length, including the part that
        // happened before the window opened — subtract that prefix, or a pool
        // that idled for an hour would charge the hour to the next query.
        std::uint64_t idle = closed_end >= closed_begin ? closed_end - closed_begin : 0;
        if (start_begin != 0 && start_begin != start_end && begin.at_ns > start_begin) {
            idle -= std::min(idle, begin.at_ns - start_begin);
        }
        // The park still OPEN at `end`, clipped to the window's start. When it is
        // the same park seen at `begin` this is the whole window, which is the
        // never-woke case a pure counter cannot see.
        if (start_end != 0) {
            const std::uint64_t from = std::max(start_end, begin.at_ns);
            if (end.at_ns > from) {
                idle += end.at_ns - from;
            }
        }
        total += idle;
    }
    return std::chrono::nanoseconds(static_cast<std::chrono::nanoseconds::rep>(total));
}

auto on_worker_pool_thread() noexcept -> bool {
    return thread_state().on_pool_thread;
}

auto this_thread_has_outstanding_nested_work() noexcept -> bool {
    return thread_state().outstanding_nested.load(std::memory_order_relaxed) > 0;
}

auto on_stage_thread() noexcept -> bool {
    return thread_state().on_stage_thread;
}

StageThreadScope::StageThreadScope() noexcept {
    ThreadState& thread = thread_state();
    thread.on_stage_thread = true;
    thread.stage_ledger = &acquire_ledger<StageLedger>();
    interval_open(thread.stage_ledger->live);
    const std::size_t live = g_stage_threads_live.fetch_add(1, std::memory_order_relaxed) + 1;
    // Raise the peak monotonically. A plain `store(max)` would race two threads
    // starting at once into losing one of the increments.
    std::size_t peak = g_stage_threads_peak.load(std::memory_order_relaxed);
    while (peak < live &&
           !g_stage_threads_peak.compare_exchange_weak(peak, live, std::memory_order_relaxed)) {
    }
}

StageThreadScope::~StageThreadScope() {
    ThreadState& thread = thread_state();
    if (thread.stage_ledger != nullptr) {
        // Closing the park here is defence, not a live path: every park site
        // opens its interval through a stack-scoped `RingWaitScope`, whose
        // destructor closes it on the cancelled path as well as the normal one.
        // Deleting this line therefore breaks no test, which was verified rather
        // than assumed. It stays because the cost is one relaxed exchange at
        // thread exit and the failure it guards against is silent and
        // cumulative: a slot released with its park still open reads as parked
        // forever, inflating every later query's window with time no thread
        // spent. A future park site that forgets its scope should not be able to
        // corrupt an unrelated measurement.
        interval_close(thread.stage_ledger->park);
        interval_close(thread.stage_ledger->live);
        release_ledger(*thread.stage_ledger);
        thread.stage_ledger = nullptr;
    }
    g_stage_threads_live.fetch_sub(1, std::memory_order_relaxed);
    thread.on_stage_thread = false;
}

auto stage_thread_peak() noexcept -> std::size_t {
    return g_stage_threads_peak.load(std::memory_order_relaxed);
}

WorkerPool::WorkerPool(std::size_t threads)
    : impl_(std::make_unique<Impl>()), threads_(kInlinePool ? 1 : (threads == 0 ? 1 : threads)) {
    if constexpr (kInlinePool) {
        return;  // no worker threads; `submit()` runs bodies inline
    }
    impl_->threads.reserve(threads_);
    for (std::size_t i = 0; i < threads_; ++i) {
        impl_->threads.emplace_back([this, &ledger = acquire_ledger<IntervalLedger>()] {
            thread_state().on_pool_thread = true;
            while (true) {
                Task task;
                {
                    std::unique_lock lock(impl_->mutex);
                    const auto ready = [this] { return impl_->stopping || !impl_->queue.empty(); };
                    // Only clock an actual park. When work is already queued the
                    // predicate is true on entry and this costs one branch, which
                    // matters because taking a task is the pool's hot path.
                    if (!ready()) {
                        interval_open(ledger);
                        impl_->work.wait(lock, ready);
                        interval_close(ledger);
                    }
                    if (impl_->stopping && impl_->queue.empty()) {
                        return;
                    }
                    task = std::move(impl_->queue.front());
                    impl_->queue.pop_front();
                }
                run_task(task);
            }
        });
    }
}

WorkerPool::~WorkerPool() {
    if constexpr (kInlinePool) {
        return;  // no worker threads to stop or join
    }
    {
        const std::scoped_lock lock(impl_->mutex);
        impl_->stopping = true;
    }
    impl_->work.notify_all();
#ifdef __cpp_lib_jthread
    // ~jthread joins; queued work drains first so no batch is left unsettled.
#else
    for (auto& thread : impl_->threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
#endif
}

auto WorkerPool::try_run_one_pending() noexcept -> bool {
    const std::uint64_t running_gen = thread_state().running_gen;
    Task task;
    {
        const std::scoped_lock lock(impl_->mutex);
        // Only run *strictly nested* work — a task submitted after the one this
        // thread is running. An older or same-generation task is a sibling or an
        // unrelated pipeline worker; running one here can park on a resource
        // this thread's own progress depends on (a scan worker on its ring),
        // stranding the nested work the caller is actually waiting for.
        if (impl_->queue.empty() || impl_->queue.front().gen <= running_gen) {
            return false;
        }
        task = std::move(impl_->queue.front());
        impl_->queue.pop_front();
    }
    run_task(task);
    return true;
}

auto WorkerPool::try_run_one_for_batch(const Batch::State* state) noexcept -> bool {
    // A stage can wait behind producers parked on other rings. Assist only
    // this batch: taking an unrelated producer could park the stage itself.
    const std::uint64_t running_gen = thread_state().running_gen;
    Task task;
    {
        const std::scoped_lock lock(impl_->mutex);
        const auto found = std::find_if(
            impl_->queue.begin(), impl_->queue.end(), [state, running_gen](const Task& pending) {
                return pending.state.get() == state && pending.gen > running_gen;
            });
        if (found == impl_->queue.end()) {
            return false;
        }
        task = std::move(*found);
        impl_->queue.erase(found);
    }
    run_task(task);
    return true;
}

auto WorkerPool::submit(std::size_t worker_count, std::function<void(std::size_t)> body) -> Batch {
    const std::size_t count = std::clamp<std::size_t>(worker_count, 1, threads_);
    auto state = std::make_shared<Batch::State>();
    state->body = std::move(body);
    state->remaining = count;
    state->profile_entry = current_execution_profile_entry();
    state->assist_one = [this, waiting = state.get()] {
        return on_stage_thread() ? try_run_one_for_batch(waiting) : try_run_one_pending();
    };
    // A public submit is one fork-join round trip. TaskGroup uses the private
    // unbarriered submission below and accounts its single join at group wait.
    // Counting here needs no matching hook in Batch::wait() (which is
    // idempotent, and which the destructor may call again).
    record_execution_profile_barrier(state->profile_entry);
    const std::uint64_t gen = next_submit_gen();
    if (ThreadState& thread = thread_state(); thread.running_gen != 0) {
        thread.outstanding_nested.fetch_add(1, std::memory_order_relaxed);
        state->nested_debit = &thread.outstanding_nested;
    }
    if constexpr (kInlinePool) {
        for (std::size_t i = 0; i < count; ++i) {
            run_task(Task{.state = state, .worker_id = i, .gen = gen});
        }
        return Batch{std::move(state)};
    }
    {
        const std::scoped_lock lock(impl_->mutex);
        for (std::size_t i = 0; i < count; ++i) {
            impl_->queue.push_back(Task{.state = state, .worker_id = i, .gen = gen});
        }
    }
    impl_->work.notify_all();
    return Batch{std::move(state)};
}

namespace {

/// Block until every worker body of `state` has returned. Pool workers assist
/// nested work, and stage threads assist this batch only. Thus queued scan
/// workers can retire after their input was drained even when other producers
/// have filled the pool and parked on their output rings.
///
/// One helper for all three wait sites (`wait()`, the move-assign, the
/// destructor) so none of them can be the one that forgets to account for
/// itself — a barrier the profile cannot see is exactly the blind spot this
/// measurement exists to remove.
///
/// The clock is read only when profiling installed an entry, so an unprofiled
/// run pays one null check per wait rather than two `steady_clock::now()`.
void wait_for_batch(WorkerPool::Batch::State& state, std::unique_lock<std::mutex>& lock) {
    if (!on_worker_pool_thread() && !on_stage_thread()) {
        if (state.profile_entry == nullptr || !state.account_wait) {
            state.done.wait(lock, [&state] { return state.remaining == 0; });
            return;
        }
        const auto start = std::chrono::steady_clock::now();
        state.done.wait(lock, [&state] { return state.remaining == 0; });
        record_execution_profile_barrier_wait(state.profile_entry,
                                              std::chrono::duration_cast<std::chrono::nanoseconds>(
                                                  std::chrono::steady_clock::now() - start));
        return;
    }

    std::chrono::nanoseconds parked{0};
    while (state.remaining != 0) {
        lock.unlock();
        const bool helped = state.assist_one();
        lock.lock();
        if (helped || state.remaining == 0) {
            continue;
        }
        // Nothing to assist with right now, but this batch is not done — its
        // tasks are running on other threads. Park, but only briefly: a task one
        // of those threads runs may enqueue fresh work this thread could pick
        // up, and a wakeup for that arrives on the pool queue, not `state.done`.
        // The bounded re-check closes that window without spinning.
        if (state.profile_entry == nullptr || !state.account_wait) {
            state.done.wait_for(lock, kCoopPollInterval, [&state] { return state.remaining == 0; });
        } else {
            const auto start = std::chrono::steady_clock::now();
            state.done.wait_for(lock, kCoopPollInterval, [&state] { return state.remaining == 0; });
            parked += std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - start);
        }
    }
    if (state.profile_entry != nullptr && state.account_wait) {
        record_execution_profile_barrier_wait(state.profile_entry, parked);
    }
}

}  // namespace

WorkerPool::Batch::Batch(Batch&&) noexcept = default;

auto WorkerPool::Batch::operator=(Batch&& other) noexcept -> Batch& {
    if (this != &other) {
        // Never abandon a running batch: its bodies still reference whatever
        // the previous owner captured.
        if (state_ != nullptr) {
            std::unique_lock lock(state_->mutex);
            wait_for_batch(*state_, lock);
        }
        state_ = std::move(other.state_);
    }
    return *this;
}

WorkerPool::Batch::~Batch() {
    if (state_ == nullptr) {
        return;
    }
    std::unique_lock lock(state_->mutex);
    wait_for_batch(*state_, lock);
}

void WorkerPool::Batch::wait() {
    if (state_ == nullptr) {
        return;
    }
    std::exception_ptr error;
    {
        std::unique_lock lock(state_->mutex);
        wait_for_batch(*state_, lock);
        error = std::exchange(state_->error, nullptr);
    }
    if (error != nullptr) {
        std::rethrow_exception(error);
    }
}

WorkerPool::TaskGroup::TaskGroup(TaskGroup&&) noexcept = default;

auto WorkerPool::TaskGroup::operator=(TaskGroup&& other) noexcept -> TaskGroup& {
    if (this != &other) {
        if (state_ != nullptr) {
            try {
                wait();
            } catch (...) {  // NOLINT(bugprone-empty-catch) -- see comment
                // Move assignment has the same no-throw ownership contract as
                // Batch: explicit wait() is where task errors are observed.
            }
        }
        state_ = std::move(other.state_);
    }
    return *this;
}

WorkerPool::TaskGroup::~TaskGroup() {
    if (state_ != nullptr) {
        try {
            wait();
        } catch (...) {  // NOLINT(bugprone-empty-catch) -- see comment
            // Destruction is a lifetime join, not an error-observation point.
        }
    }
}

void WorkerPool::TaskGroup::submit(std::function<void()> body) {
    if (state_ == nullptr || state_->waited) {
        invariant_violation("WorkerPool::TaskGroup::submit after wait");
    }
    if (state_->max_active == 0) {
        state_->batches.push_back(state_->pool->submit_unbarriered(std::move(body)));
        return;
    }
    bool start_lane = false;
    {
        const std::scoped_lock lock(state_->mutex);
        state_->pending.emplace_back(state_->submitted++, std::move(body));
        if (state_->active < state_->max_active) {
            ++state_->active;
            start_lane = true;
        }
    }
    if (!start_lane) {
        return;
    }
    // The lane is joined by `wait()`, which runs before `State` can be freed.
    try {
        state_->batches.push_back(
            state_->pool->submit_unbarriered([state = state_.get()] { state->run_lane(); }));
    } catch (...) {
        const std::scoped_lock lock(state_->mutex);
        --state_->active;
        throw;
    }
}

void WorkerPool::TaskGroup::wait() {
    if (state_ == nullptr || state_->waited) {
        return;
    }
    state_->waited = true;
    if (!state_->barrier_recorded && !state_->batches.empty()) {
        record_execution_profile_barrier(state_->profile_entry);
        state_->barrier_recorded = true;
    }
    const auto start = state_->profile_entry == nullptr ? std::chrono::steady_clock::time_point{}
                                                        : std::chrono::steady_clock::now();
    for (auto& batch : state_->batches) {
        batch.wait();
    }
    if (state_->profile_entry != nullptr && !state_->batches.empty()) {
        record_execution_profile_barrier_wait(state_->profile_entry,
                                              std::chrono::duration_cast<std::chrono::nanoseconds>(
                                                  std::chrono::steady_clock::now() - start));
    }
    // Every lane has returned, so nothing else touches `error` now.
    if (state_->error != nullptr) {
        std::rethrow_exception(state_->error);
    }
}

auto WorkerPool::task_group() -> TaskGroup {
    return task_group(0);
}

auto WorkerPool::task_group(std::size_t max_active) -> TaskGroup {
    return TaskGroup{std::make_shared<TaskGroup::State>(this, max_active)};
}

auto WorkerPool::submit_unbarriered(std::function<void()> body) -> Batch {
    const std::size_t count = 1;
    auto state = std::make_shared<Batch::State>();
    state->body = [body = std::move(body)](std::size_t) { body(); };
    state->remaining = count;
    state->profile_entry = current_execution_profile_entry();
    state->account_wait = false;
    state->assist_one = [this, waiting = state.get()] {
        return on_stage_thread() ? try_run_one_for_batch(waiting) : try_run_one_pending();
    };
    const std::uint64_t gen = next_submit_gen();
    if (ThreadState& thread = thread_state(); thread.running_gen != 0) {
        thread.outstanding_nested.fetch_add(1, std::memory_order_relaxed);
        state->nested_debit = &thread.outstanding_nested;
    }
    if constexpr (kInlinePool) {
        run_task(Task{.state = state, .worker_id = 0, .gen = gen});
        return Batch{std::move(state)};
    }
    {
        const std::scoped_lock lock(impl_->mutex);
        impl_->queue.push_back(Task{.state = state, .worker_id = 0, .gen = gen});
    }
    impl_->work.notify_one();
    return Batch{std::move(state)};
}

auto ExecutionContext::can_fan_out() const -> bool {
    return compute_budget() >= 2;
}

auto ExecutionContext::compute_budget() const -> std::size_t {
    // Defined here rather than in the header because this is where the two
    // thread budgets are decided: `compute_thread_count` next to it, and
    // `decode_thread_count` below with the table showing why they differ. One
    // file owning both is what keeps a compute path from quietly acquiring the
    // decode budget, which is exactly what the open-coded fallback did.
    return parallel_threads != 0 ? parallel_threads : compute_thread_count();
}

auto compute_thread_count() -> std::size_t {
    const auto raw = env_value("IBEX_CORES");
    if (!raw.empty() && raw != "auto") {
        std::size_t parsed = 0;
        const char* const end = raw.data() + raw.size();
        // `from_chars` receives the explicit end pointer; raw need not be NUL-terminated.
        // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
        const auto result = std::from_chars(raw.data(), end, parsed);
        if (result.ec == std::errc{} && result.ptr == end && parsed > 0) {
            return parsed;
        }
        return 1;
    }
    return available_cpu_count();
}

auto available_cpu_count() -> std::size_t {
#ifdef __linux__
    // The CPUs this thread may run on, not the machine's: under `taskset`, a
    // cpuset cgroup or a container `--cpuset-cpus`, `hardware_concurrency()`
    // still reports every CPU on the box. Sized from that, an 8-CPU `taskset`
    // on this 24-thread box got a 24-thread compute budget and pool -- q01 ran
    // ~620 ms against ~599 ms with `IBEX_CORES=8` (2026-10-23).
    cpu_set_t set;
    CPU_ZERO(&set);
    if (sched_getaffinity(0, sizeof(set), &set) == 0) {
        if (const int count = CPU_COUNT(&set); count > 0) {
            return static_cast<std::size_t>(count);
        }
    }
#endif
    const unsigned hardware = std::thread::hardware_concurrency();
    return hardware == 0 ? 1 : static_cast<std::size_t>(hardware);
}

namespace {

/// Positive integer from `name`, or `fallback` when unset/unparseable/zero.
/// Every pool-sizing knob goes through this so they all answer the same way.
auto env_size(const char* name, std::size_t fallback) -> std::size_t {
    const auto raw = env_value(name);
    if (raw.empty()) {
        return fallback;
    }
    std::size_t parsed = 0;
    const char* const end = raw.data() + raw.size();
    // `from_chars` receives the explicit end pointer; raw need not be NUL-terminated.
    // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
    const auto result = std::from_chars(raw.data(), end, parsed);
    return (result.ec == std::errc{} && result.ptr == end && parsed > 0) ? parsed : fallback;
}

}  // namespace

auto decode_thread_count() -> std::size_t {
    // How many threads the process pool gets. Sized for DECODE, which is
    // memory-latency bound: below saturation, extra decode threads fill stalls
    // a core-sized budget leaves empty. Compute is not latency bound and does
    // not want them, so compute paths clamp to `ExecutionContext::
    // parallel_threads` (pinned to the core count in
    // `configure_parallel_from_env`) and only the scan pipeline draws on the
    // whole pool.
    //
    // The policy is "oversubscribe until the memory system saturates, then
    // stop", because a flat multiplier is measurably wrong at both ends. Suite
    // totals, pinned, varying only the pool size:
    //
    //     cores   1x      2x      3x
    //       1   3787    3919    3947     <- oversubscribing LOSES
    //       2   3247    2832    2868     <- 2x wins by 12.8%
    //       4   2320    2165    2189     <- 2x wins by 6.7%
    //       8   1809    1971    1959     <- oversubscribing LOSES by 9%
    //
    // At one core there is nothing to overlap with and a second thread only
    // flips the `pool.size() < 2` guards on, buying pipeline machinery for a
    // workload that cannot use it. At eight the memory system is already
    // saturated and the extra threads are pure contention. In between, decode
    // stalls dominate and doubling pays.
    //
    // The saturation point is where THIS box stops improving, so it is a
    // property of the memory system rather than of the code, and it is
    // `IBEX_DECODE_SATURATION` precisely so it can be swept on a new machine
    // instead of guessed. Four points on one box is not a heuristic; it is the
    // first row of the table one would be derived from. Re-derive before
    // trusting any of this on the AWS 4-physical-core box (benchmarking/aws).
    const std::size_t saturation = env_size("IBEX_DECODE_SATURATION", 8);
    const std::size_t cores = compute_thread_count();
    if (const std::size_t forced = env_size("IBEX_DECODE_THREADS", 0); forced != 0) {
        return forced;  // absolute override, for A/B and for other boxes
    }
    if (cores < 2) {
        return cores;
    }
    return std::min(cores * 2, std::max(cores, saturation));
}

namespace {

struct ProcessWorkerPool {
    std::mutex mutex;
    std::unique_ptr<WorkerPool> pool;
};

auto process_worker_pool_state() -> ProcessWorkerPool& {
    // Deliberately never destroy this registry at CRT/process teardown.
    //
    // On Windows, RStudio's R-session shutdown reaches C++ static destruction
    // after its worker-thread bookkeeping has started to disappear. Destroying
    // a pool then attempts to join those threads and can leave rsession.exe
    // stuck in WaitForSingleObject. The operating system owns process teardown
    // and reclaims this tiny registry and any still-live workers atomically.
    //
    // This is not a leak on an ordinary DLL unload: R_unload_ibex() calls
    // shutdown_process_worker_pool() first, which joins and releases `pool`.
    // The heap registry itself must outlive the DLL's static destruction so
    // that process exit does not perform a second, unsafe teardown.
    static auto* state = new ProcessWorkerPool();
    return *state;
}

auto own_process_worker_pool() -> WorkerPool& {
    auto& state = process_worker_pool_state();
    const std::scoped_lock lock(state.mutex);
    if (state.pool == nullptr) {
        state.pool = std::make_unique<WorkerPool>(decode_thread_count());
    }
    return *state.pool;
}

}  // namespace

auto process_worker_pool() -> WorkerPool& {
    return g_host.load(std::memory_order_acquire)->pool();
}

void bind_worker_pool(const WorkerPoolHost* host) noexcept {
    if (host != nullptr) {
        g_host.store(host, std::memory_order_release);
    }
}

auto worker_pool_host() noexcept -> const WorkerPoolHost* {
    return g_host.load(std::memory_order_acquire);
}

auto existing_worker_pool_size() -> std::size_t {
    auto& state = process_worker_pool_state();
    const std::scoped_lock lock(state.mutex);
    return state.pool == nullptr ? 0 : state.pool->size();
}

void shutdown_process_worker_pool() {
    auto& state = process_worker_pool_state();
    std::unique_ptr<WorkerPool> pool;
    {
        const std::scoped_lock lock(state.mutex);
        pool = std::move(state.pool);
    }
    // Destroy outside the singleton mutex: joining a worker can take arbitrary
    // time, and no code needs to hold the registry lock while doing so.
    pool.reset();
}

namespace {

/// The one spelling of an on/off `IBEX_*` switch: `nullopt` when unset or
/// unrecognized, so the caller keeps whatever it already chose.
///
/// Every such switch answers BOTH ways on purpose. All three are on by default,
/// so a variable that could only turn its feature on would leave no way to turn
/// it off — which is exactly what someone hitting a bug in it, or A/B-ing it,
/// needs. Shared so the accepted spellings cannot drift apart between them.
[[nodiscard]] auto env_flag(const char* name) -> std::optional<bool> {
    const auto raw = env_value(name);
    if (raw == "1" || raw == "on" || raw == "true" || raw == "yes") {
        return true;
    }
    if (raw == "0" || raw == "off" || raw == "false" || raw == "no") {
        return false;
    }
    return std::nullopt;
}

}  // namespace

auto stream_scans_from_env() -> std::optional<bool> {
    return env_flag("IBEX_STREAM_SCAN");
}

auto parallel_join_probe_from_env() -> std::optional<bool> {
    return env_flag("IBEX_JOIN_PROBE");
}

auto stream_probes_from_env() -> std::optional<bool> {
    return env_flag("IBEX_STREAM_PROBES");
}

auto source_chunk_rows_from_env() -> std::size_t {
    const auto raw = env_value("IBEX_CHUNK_ROWS");
    if (raw.empty()) {
        return 0;
    }
    std::size_t parsed = 0;
    const char* const end = raw.data() + raw.size();
    // `from_chars` receives the explicit end pointer; raw need not be NUL-terminated.
    // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
    const auto result = std::from_chars(raw.data(), end, parsed);
    if (result.ec == std::errc{} && result.ptr == end) {
        return parsed;
    }
    return 0;
}

auto morsel_rows_from_env() -> std::size_t {
    const auto raw = env_value("IBEX_MORSEL_ROWS");
    if (raw.empty()) {
        return 0;
    }
    std::size_t parsed = 0;
    const char* const end = raw.data() + raw.size();
    // `from_chars` receives the explicit end pointer; raw need not be NUL-terminated.
    // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
    const auto result = std::from_chars(raw.data(), end, parsed);
    if (result.ec == std::errc{} && result.ptr == end) {
        return parsed;
    }
    return 0;
}

}  // namespace ibex::runtime
