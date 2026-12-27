// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Adaptive sorted/hash aggregate execution. The complete aggregate family is
// kept in this translation unit so extraction from the pipeline builder does
// not split hot templates or state across compilation boundaries.

#include <ibex/core/column.hpp>
#include <ibex/core/compiler.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_zone.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <deque>
#include <exception>
#include <expected>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <robin_hood.h>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#ifdef __linux__
#include <sys/mman.h>  // mmap/mremap: SlotArray
#include <unistd.h>    // sysconf
#endif

#include "aggregate_prefilter.hpp"
#include "physical_plan.hpp"

#if defined(__AVX2__) || defined(__BMI2__)
#include <immintrin.h>
#endif

#include "aggregate_chunked_internal.hpp"
#include "chunk_conversion_internal.hpp"
#include "execution_profile_internal.hpp"
#include "interpreter_internal.hpp"
#include "packed_key_encoder_internal.hpp"
#include "runtime_internal.hpp"
#include "scan_worker_sink_internal.hpp"
#include "string_arena_internal.hpp"

namespace ibex::runtime {

namespace {

/// Lower `slot` to `value` if smaller while other workers may do the same.
inline void atomic_store_min(std::uint32_t& slot, std::uint32_t value) noexcept {
#ifdef __cpp_lib_atomic_ref
    const std::atomic_ref<std::uint32_t> ref(slot);
    auto held = ref.load(std::memory_order_relaxed);
    while (value < held && !ref.compare_exchange_weak(held, value, std::memory_order_relaxed)) {
    }
#else
    // Apple's and emscripten's libc++ don't ship std::atomic_ref yet. A
    // 32-bit atomic is lock-free on the supported targets, so this view gives
    // the same relaxed CAS loop without needing atomic_ref.
    static_assert(std::atomic<std::uint32_t>::is_always_lock_free);
    auto* ref = reinterpret_cast<std::atomic<std::uint32_t>*>(&slot);
    auto held = ref->load(std::memory_order_relaxed);
    while (value < held && !ref->compare_exchange_weak(held, value, std::memory_order_relaxed)) {
    }
#endif
}

/// Allocator adaptor that skips value-initialization for `resize()`'s new
/// elements, i.e. `resize()` behaves like `reserve()` + leaving the tail
/// default-initialized rather than zero-filled. Everything else (push_back,
/// emplace_back, indexing, iteration) is unaffected: they still
/// default-construct or copy/move exactly as `std::allocator` would.
///
/// Only safe when every newly-grown element is written before it is read --
/// see the call sites of `int_order_`/`pair_order_` below, which merge-write
/// the full grown range (via `try_discover_partitioned`'s resize_keys/
/// store_key pair, or `finalize_owned_ordered_runs`'s sequential group scan)
/// before any read reaches it. Standard idiom; avoids the same redundant
/// value-init tax `SlotArray::grow_uninitialized` (below) exists to avoid.
template <typename T, typename A = std::allocator<T>>
class default_init_allocator : public A {
    using AT = std::allocator_traits<A>;

   public:
    using A::A;

    template <typename U>
    struct rebind {
        using other = default_init_allocator<U, typename AT::template rebind_alloc<U>>;
    };

    template <typename U>
    void construct(U* ptr) noexcept(std::is_nothrow_default_constructible_v<U>) {
        ::new (static_cast<void*>(ptr)) U;
    }

    template <typename U, typename... Args>
    void construct(U* ptr, Args&&... args) {
        AT::construct(static_cast<A&>(*this), ptr, std::forward<Args>(args)...);
    }
};

// Whether a streamed aggregate slot has enough observations to be non-null.
// Mirrors the materializing aggregate's `agg_result_is_valid`.
auto chunked_agg_valid(ir::AggFunc func, const AggSlotCore& slot) -> bool {
    switch (func) {
        case ir::AggFunc::Mean:
            return slot.count > 0;
        case ir::AggFunc::Sum:
        case ir::AggFunc::SumOrNull:
        case ir::AggFunc::Min:
        case ir::AggFunc::Max:
        case ir::AggFunc::First:
        case ir::AggFunc::Last:
            return slot.present();
        case ir::AggFunc::Stddev:
            return slot.count >= 2;
        case ir::AggFunc::Skew:
            return slot.count >= 3;
        case ir::AggFunc::Kurtosis:
            return slot.count >= 4;
        default:  // Count
            return true;
    }
}

// Whether a streamed aggregate carries a validity bitmap at all (Count never
// produces nulls; the value-bearing aggs may).
auto chunked_agg_tracks_validity(ir::AggFunc func) -> bool {
    switch (func) {
        case ir::AggFunc::Sum:
        case ir::AggFunc::SumOrNull:
        case ir::AggFunc::Mean:
        case ir::AggFunc::Min:
        case ir::AggFunc::Max:
        case ir::AggFunc::First:
        case ir::AggFunc::Last:
        case ir::AggFunc::Stddev:
        case ir::AggFunc::Skew:
        case ir::AggFunc::Kurtosis:
            return true;
        default:
            return false;
    }
}

/// Per-group array that grows without copying what it already holds.
///
/// A group-by grows its per-group arrays (slots, group keys) once per chunk.
/// `std::vector` copies the whole array on every reallocation. `realloc` would
/// extend an mmap-sized block in place with `mremap`, but the runtime tells
/// glibc to serve large blocks from the heap (`M_MMAP_MAX` = 0, see
/// `interpreter.cpp`), where `realloc` copies too. So on Linux a block of
/// `kMapBytes` or more lives in a mapping of its own and grows with
/// `mremap(MREMAP_MAYMOVE)`, which moves page tables, not bytes; elsewhere it
/// stays on `realloc`. Streamed lineitem grouped by its 60M-pair primary key
/// spent ~70% of the consumer thread copying these arrays (q18, 3M groups,
/// once lost 49ms of `size_group_arrays`' 79ms the same way).
///
/// Indexed by group id: `grow_uninitialized`, `fill_default`, `resize` (new
/// elements uninitialized, as `default_init_allocator` leaves them),
/// `push_back`/`emplace_back`, `data`, `[]`, `size`, `begin`/`end`. Elements
/// are moved by their bytes, so they must be trivially copy-constructible and
/// trivially destructible (an `AggSlotCore`, an Int64, a pair of them).
#ifdef __linux__
/// Released `SlotArray` mappings, kept resident for the next large array.
///
/// The runtime keeps freed heap memory resident (`M_TRIM_THRESHOLD` = -1), so a
/// repeated query reuses pages it has already faulted in. A mapping returned to
/// the kernel on release lost that: the second run of an in-memory grouped
/// aggregate in one session took +15% re-faulting its group arrays. Up to
/// `kMaxBlocks` released mappings are kept instead, and a new one reuses one --
/// the smallest that fits, or the largest grown by `mremap`, which keeps the
/// pages it has. Their contents are stale, as recycled heap memory's are; a
/// `SlotArray` never reads an element it has not written.
class MappedBlockCache {
   public:
    struct Block {
        void* data = nullptr;
        std::size_t bytes = 0;
    };

    static auto instance() -> MappedBlockCache& {
        static MappedBlockCache cache;
        return cache;
    }

    /// A mapping of at least `bytes`: a cached one, or none (`data` null).
    [[nodiscard]] auto take(std::size_t bytes) -> Block {
        const std::scoped_lock lock(mutex_);
        if (blocks_.empty()) {
            return {};
        }
        auto best = blocks_.end();
        for (auto it = blocks_.begin(); it != blocks_.end(); ++it) {
            if (it->bytes >= bytes && (best == blocks_.end() || it->bytes < best->bytes)) {
                best = it;
            }
        }
        if (best == blocks_.end()) {  // none fits: grow the largest
            best = std::ranges::max_element(blocks_, {}, &Block::bytes);
        }
        const Block block = *best;
        blocks_.erase(best);
        return block;
    }

    /// Keep `block` for reuse, unmapping the smallest once there are too many.
    void give(Block block) noexcept {
        const std::scoped_lock lock(mutex_);
        blocks_.push_back(block);
        if (blocks_.size() > kMaxBlocks) {
            const auto smallest = std::ranges::min_element(blocks_, {}, &Block::bytes);
            ::munmap(smallest->data, smallest->bytes);
            blocks_.erase(smallest);
        }
    }

   private:
    static constexpr std::size_t kMaxBlocks = 8;
    std::mutex mutex_;
    std::vector<Block> blocks_;
};
#endif

// realloc/free and mmap/munmap are the point of this class, its own RAII wrapper.
// NOLINTBEGIN(cppcoreguidelines-no-malloc)
template <typename T>
class SlotArray {
   public:
    static_assert(std::is_trivially_copy_constructible_v<T>);
    static_assert(std::is_trivially_destructible_v<T>);

    SlotArray() = default;
    SlotArray(const SlotArray&) = delete;
    auto operator=(const SlotArray&) -> SlotArray& = delete;
    SlotArray(SlotArray&& other) noexcept
        : data_(other.data_),
          size_(other.size_),
          capacity_(other.capacity_),
          mapped_bytes_(other.mapped_bytes_),
          mapped_(other.mapped_) {
        other.data_ = nullptr;
        other.size_ = 0;
        other.capacity_ = 0;
        other.mapped_bytes_ = 0;
        other.mapped_ = false;
    }
    auto operator=(SlotArray&& other) noexcept -> SlotArray& {
        if (this != &other) {
            release();
            data_ = other.data_;
            size_ = other.size_;
            capacity_ = other.capacity_;
            mapped_bytes_ = other.mapped_bytes_;
            mapped_ = other.mapped_;
            other.data_ = nullptr;
            other.size_ = 0;
            other.capacity_ = 0;
            other.mapped_bytes_ = 0;
            other.mapped_ = false;
        }
        return *this;
    }
    ~SlotArray() { release(); }

    [[nodiscard]] auto size() const noexcept -> std::size_t { return size_; }
    [[nodiscard]] auto empty() const noexcept -> bool { return size_ == 0; }
    [[nodiscard]] auto data() noexcept -> T* { return data_; }
    [[nodiscard]] auto data() const noexcept -> const T* { return data_; }
    [[nodiscard]] auto begin() noexcept -> T* { return data_; }
    [[nodiscard]] auto end() noexcept -> T* { return data_ + size_; }
    [[nodiscard]] auto begin() const noexcept -> const T* { return data_; }
    [[nodiscard]] auto end() const noexcept -> const T* { return data_ + size_; }
    auto operator[](std::size_t i) noexcept -> T& { return data_[i]; }
    auto operator[](std::size_t i) const noexcept -> const T& { return data_[i]; }

    /// Set the size to `n` and return the new tail UNINITIALIZED for the caller
    /// to fill. Shrinking only moves the size; the allocation is kept.
    ///
    /// The fill is left to the caller because on fresh pages its cost is
    /// first-touch page faults, which parallelize (`fill_slots_parallel`).
    [[nodiscard]] auto grow_uninitialized(std::size_t n) -> std::span<T> {
        if (n <= size_) {
            size_ = n;
            return {};
        }
        if (n > capacity_) {
            // Geometric, so a per-chunk resize does not reallocate once per
            // chunk on a stream of many small chunks.
            reallocate(std::max(n, capacity_ + (capacity_ / 2)));
        }
        const std::size_t old = size_;
        size_ = n;
        return {data_ + old, n - old};
    }

    /// `grow_uninitialized`, discarding the tail: what `default_init_allocator`
    /// does for a trivially constructible element.
    void resize(std::size_t n) { (void)grow_uninitialized(n); }

    void push_back(const T& value) {
        const T copy = value;  // `value` may live in this array
        *grow_uninitialized(size_ + 1).data() = copy;
    }

    template <typename... Args>
    void emplace_back(Args&&... args) {
        push_back(T(std::forward<Args>(args)...));
    }

    /// Value-initialize `tail`: one `memset` when `T{}` is all zero bytes (as
    /// `AggSlotCore` is), else a copy of `T{}` per element. The compiler will
    /// not turn that copy loop into a memset on its own.
    ///
    /// The zero test is a run-time `memcmp` because it is not expressible as a
    /// constant expression in general. It is well defined because
    /// value-initialization also zeroes padding.
    static void fill_default(std::span<T> tail) noexcept {
        if (tail.empty()) {
            return;
        }
        const T prototype{};
        alignas(T) std::array<unsigned char, sizeof(T)> zero{};
        // NOLINTNEXTLINE(cert-exp42-c,cert-flp37-c,bugprone-suspicious-memory-comparison)
        if (std::memcmp(&prototype, zero.data(), sizeof(T)) == 0) {
            // Through `void*`: default member initializers make -Wclass-memaccess
            // object; the memcmp above is what licenses the memset.
            std::memset(static_cast<void*>(tail.data()), 0, tail.size() * sizeof(T));
            return;
        }
        for (auto& slot : tail) {
            std::memcpy(static_cast<void*>(&slot), &prototype, sizeof(T));
        }
    }

   private:
#ifdef __linux__
    /// Blocks this large get a mapping of their own (see the class comment).
    static constexpr std::size_t kMapBytes = std::size_t{64} << 20U;
#endif

    void reallocate(std::size_t want) {
        const std::size_t bytes = want * sizeof(T);
#ifdef __linux__
        if (mapped_ || bytes >= kMapBytes) {
            const auto page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
            std::size_t mapped_bytes = (bytes + page - 1) / page * page;
            void* grown = nullptr;
            if (mapped_) {
                grown = ::mremap(data_, mapped_capacity_bytes(), mapped_bytes, MREMAP_MAYMOVE);
            } else if (const auto cached = MappedBlockCache::instance().take(mapped_bytes);
                       cached.data != nullptr) {
                grown = cached.bytes >= mapped_bytes
                            ? cached.data
                            : ::mremap(cached.data, cached.bytes, mapped_bytes, MREMAP_MAYMOVE);
                if (grown != MAP_FAILED && cached.bytes > mapped_bytes) {
                    mapped_bytes = cached.bytes;  // keep all of it; it is ours now
                }
                if (grown == MAP_FAILED) {
                    ::munmap(cached.data, cached.bytes);
                }
            } else {
                grown = ::mmap(nullptr, mapped_bytes, PROT_READ | PROT_WRITE,
                               MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            }
            if (grown == MAP_FAILED) {
                throw std::bad_alloc();
            }
            // The heap this leaves was tuned for transparent huge pages; ask
            // for them here too. Advice only: failure changes nothing.
            (void)::madvise(grown, mapped_bytes, MADV_HUGEPAGE);
            if (!mapped_) {
                if (size_ != 0) {
                    std::memcpy(grown, static_cast<const void*>(data_), size_ * sizeof(T));
                }
                std::free(data_);
                mapped_ = true;
            }
            data_ = static_cast<T*>(grown);
            capacity_ = mapped_bytes / sizeof(T);
            mapped_bytes_ = mapped_bytes;
            return;
        }
#endif
        auto* grown = static_cast<T*>(std::realloc(static_cast<void*>(data_), bytes));
        if (grown == nullptr) {
            throw std::bad_alloc();
        }
        data_ = grown;
        capacity_ = want;
    }

#ifdef __linux__
    [[nodiscard]] auto mapped_capacity_bytes() const noexcept -> std::size_t {
        return mapped_bytes_;
    }
#endif

    void release() noexcept {
#ifdef __linux__
        if (mapped_) {
            MappedBlockCache::instance().give({.data = data_, .bytes = mapped_bytes_});
            data_ = nullptr;
            mapped_bytes_ = 0;
            mapped_ = false;
            return;
        }
#endif
        std::free(static_cast<void*>(data_));
        data_ = nullptr;
    }

    T* data_ = nullptr;
    std::size_t size_ = 0;
    std::size_t capacity_ = 0;
    /// The mapping's own size, when `mapped_`: whole pages, which need not be a
    /// whole number of elements.
    std::size_t mapped_bytes_ = 0;
    bool mapped_ = false;
};
// NOLINTEND(cppcoreguidelines-no-malloc)

auto bind_aggregate_columns(std::optional<physical::AggregateColumnMapping>& columns, bool& bound,
                            const std::vector<ir::ColumnRef>& group_by,
                            const std::vector<ir::AggSpec>& aggregations, const Chunk& chunk)
    -> std::optional<std::string> {
    if (bound) {
        return std::nullopt;
    }
    std::vector<std::string_view> names;
    names.reserve(chunk.columns.size());
    for (const ColumnEntry& column : chunk.columns) {
        names.push_back(column.name);
    }
    const bool concrete_layout_matches_plan = columns.has_value() &&
                                              columns->input_names.size() == names.size() &&
                                              std::ranges::equal(columns->input_names, names);
    if (!concrete_layout_matches_plan) {
        // Logical schema inference may know every source column while the
        // physical child emits a narrower layout. A pushed-down filter, for
        // example, can consume its predicate-only column inside a lazy scan and
        // omit it from the chunks delivered to this breaker. Bind that actual
        // boundary once; all row loops remain positional.
        auto resolved = physical::resolve_aggregate_columns(group_by, aggregations, names);
        if (!resolved.has_value()) {
            return std::move(resolved.error());
        }
        columns = std::move(*resolved);
    }
    if (columns->group_by.size() != group_by.size() ||
        columns->aggregate_inputs.size() != aggregations.size()) {
        return "aggregate column mapping does not match aggregate shape";
    }
    for (std::size_t i = 0; i < columns->group_by.size(); ++i) {
        const std::size_t index = columns->group_by[i];
        if (index >= chunk.columns.size() || chunk.columns[index].name != group_by[i].name) {
            return "aggregate group-by column mapping does not match concrete input";
        }
    }
    for (std::size_t i = 0; i < columns->aggregate_inputs.size(); ++i) {
        const auto index = columns->aggregate_inputs[i];
        if (aggregations[i].func == ir::AggFunc::Count) {
            if (index.has_value()) {
                return "count aggregate unexpectedly has an input column mapping";
            }
            continue;
        }
        if (!index.has_value() || *index >= chunk.columns.size() ||
            chunk.columns[*index].name != aggregations[i].column.name) {
            std::string detail =
                "aggregate input column mapping does not match concrete input: expected '" +
                aggregations[i].column.name + "'";
            if (index.has_value()) {
                detail += " at position " + std::to_string(*index);
                if (*index < chunk.columns.size()) {
                    detail += ", found '" + chunk.columns[*index].name + "'";
                } else {
                    detail += ", but the input has only " + std::to_string(chunk.columns.size()) +
                              " columns";
                }
            }
            return detail;
        }
    }
    bound = true;
    return std::nullopt;
}

/// Per-morsel private state of one dense fused chunk: an `n_cells x
/// n_aggs` slot array (and its moment scratch) per morsel, plus the cells
/// each morsel met in first-occurrence order. The morsel cut is the row
/// count's alone, so the partials -- and the merge below -- are the same
/// arithmetic whether the morsels ran inline, fanned out, or on the scan
/// pipeline worker that produced the chunk.
struct DensePartials {
    DensePartials(std::size_t morsels_in, std::size_t n_cells_in, std::size_t n_aggs,
                  std::size_t scratch_stride)
        : morsels(morsels_in),
          n_cells(n_cells_in),
          slots(morsels_in * n_cells_in * n_aggs),
          scratch(morsels_in * n_cells_in * scratch_stride, 0.0),
          seen(morsels_in) {}
    std::size_t morsels;
    std::size_t n_cells;
    std::vector<AggSlotCore> slots;
    std::vector<double> scratch;
    std::vector<std::vector<std::uint32_t>> seen;
};

/// One source unit's dense aggregate partials, computed on the scan pipeline
/// worker that produced the unit. Its cells are over the unit's OWN
/// Categorical dictionaries, which the pipeline remaps onto shared ones only
/// when it emits the chunk; `first_rows` (parallel to `partials.seen`) names a
/// row of each cell, where the merge reads the shared codes instead.
struct WorkerDensePartial {
    std::size_t rows = 0;
    DensePartials partials;
    std::vector<std::vector<std::uint32_t>> first_rows;
};

/// What the aggregate takes for one emitted chunk: its worker's partial, and
/// the remaps of the key columns the pipeline left over the unit's own
/// dictionary (`DenseAggregateScanSink::defer_translation`).
struct EmittedWorkerPartial {
    std::unique_ptr<WorkerDensePartial> partial;
    std::vector<DeferredCategoricalRemap> deferred;
};

/// The aggregate's `ScanWorkerSink`: while active, each pipeline worker runs
/// the dense accumulation over the chunk it just produced -- cache-hot, on the
/// core that decoded it -- and the aggregate merges the result instead of
/// accumulating the chunk itself. `HashAggregateState::discover_chunk` turns it
/// on from the first chunk, when `on_worker_partial_path` holds.
class DenseAggregateScanSink final : public ScanWorkerSink {
   public:
    using Producer = std::function<std::unique_ptr<WorkerDensePartial>(const Chunk&)>;

    void activate(Producer producer) {
        const std::unique_lock lock(producer_mutex_);
        producer_ = std::move(producer);
    }

    /// Waits out any worker still inside the producer: after this returns,
    /// nothing will call into the state that installed it.
    void deactivate() {
        {
            const std::unique_lock lock(producer_mutex_);
            producer_ = nullptr;
        }
        defer_translation({});
    }

    void on_worker_chunk(std::size_t unit, const Chunk& chunk) noexcept override {
        std::unique_ptr<WorkerDensePartial> partial;
        {
            const std::shared_lock lock(producer_mutex_);
            if (!producer_) {
                return;
            }
            try {
                partial = producer_(chunk);
            } catch (...) {  // NOLINT(bugprone-empty-catch) -- a hint; the chunk still flows
                return;
            }
        }
        if (partial == nullptr) {
            return;
        }
        const std::scoped_lock lock(pending_mutex_);
        try {
            pending_[unit] = std::move(partial);
        } catch (...) {  // NOLINT(bugprone-empty-catch) -- as above
        }
    }

    /// Consuming thread: from now on, the pipeline may emit `columns` over
    /// each unit's own dictionary whenever that unit carries a partial -- the
    /// aggregate merging it reads those columns' codes at a handful of rows,
    /// and translates the column itself on any other path. Empty stops it.
    void defer_translation(std::vector<std::size_t> columns) {
        const std::scoped_lock lock(pending_mutex_);
        deferred_columns_ = std::move(columns);
    }

    [[nodiscard]] auto untranslated_columns(std::size_t unit, const Chunk& chunk) noexcept
        -> std::vector<std::size_t> override {
        const std::scoped_lock lock(pending_mutex_);
        if (deferred_columns_.empty()) {
            return {};
        }
        const auto it = pending_.find(unit);
        if (it == pending_.end() || it->second->rows != chunk.rows()) {
            return {};
        }
        try {
            return deferred_columns_;
        } catch (...) {  // NOLINT(bugprone-empty-catch) -- nothing deferred then
            return {};
        }
    }

    [[nodiscard]] auto on_emit(std::size_t unit, const Chunk& chunk,
                               std::vector<DeferredCategoricalRemap> deferred) noexcept
        -> bool override {
        const std::scoped_lock lock(pending_mutex_);
        current_ = {};
        const auto it = pending_.find(unit);
        if (it == pending_.end()) {
            return deferred.empty();
        }
        if (it->second->rows == chunk.rows()) {
            current_.partial = std::move(it->second);
            current_.deferred = std::move(deferred);
            pending_.erase(it);
            return true;
        }
        pending_.erase(it);
        return deferred.empty();
    }

    /// The partial for the chunk the pipeline emitted last, if its worker made
    /// one, with the remaps of the columns it emitted untranslated. Consuming
    /// thread only, between that emission and the next.
    [[nodiscard]] auto take_current() -> EmittedWorkerPartial {
        const std::scoped_lock lock(pending_mutex_);
        return std::exchange(current_, {});
    }

   private:
    std::shared_mutex producer_mutex_;
    Producer producer_;
    std::mutex pending_mutex_;
    robin_hood::unordered_map<std::size_t, std::unique_ptr<WorkerDensePartial>> pending_;
    std::vector<std::size_t> deferred_columns_;
    EmittedWorkerPartial current_;
};

/// The generic group-by's keys, stored column by column.
///
/// The generic path used to keep one boxed `Key` per group -- a vector of
/// variants, and a separate heap string for every text value past the small
/// string buffer. At PDS-H q10's shape (seven key columns, four of them wide
/// strings, 381k groups at SF-10) that is about four allocations per group,
/// and the query paid for them three times: building them during discovery,
/// copying them into partitions, and freeing them one by one at teardown,
/// which alone took ~190 ms on the main thread.
///
/// Here each key column is one typed vector, and text lives in one character
/// buffer addressed by offset and length, so a group costs no allocation of
/// its own and the whole store frees in a handful of calls.
///
/// It is a drop-in for the boxed keys, value for value: a group holds exactly
/// what `push_key_value` would have put in its `Key` (the payload under a null
/// too, whatever the column held there), `hash` agrees with `hash_key_value`
/// and so with `hash_key_row`, and `equals_row` with `key_equals_row` -- the
/// invariants the probe, the fast-path migrations and the partitioned
/// discovery all rest on. A group can be written out of order (`resize`, then
/// `set_*`), which is how partitioned discovery hands out ids.
class GroupKeyStore {
   public:
    [[nodiscard]] auto size() const noexcept -> std::size_t { return null_masks_.size(); }
    [[nodiscard]] auto columns() const noexcept -> std::size_t { return cols_.size(); }

    void reserve(std::size_t n) { null_masks_.reserve(n); }

    /// Groups beyond the old size exist but hold nothing until written.
    void resize(std::size_t n, bool zero = true) {
        null_masks_.resize(n, 0);
        for (auto& col : cols_) {
            col.resize(n, zero);
        }
    }

    void push_row(const std::vector<const ColumnEntry*>& entries, std::size_t row) {
        resize(size() + 1);
        set_row(size() - 1, entries, row);
    }

    /// Group `gid`'s key is the row's, as `push_key_value` reads it.
    void set_row(std::size_t gid, const std::vector<const ColumnEntry*>& entries, std::size_t row) {
        ensure_columns(entries.size());
        std::uint64_t mask = 0;
        for (std::size_t i = 0; i < entries.size(); ++i) {
            const ColumnEntry& entry = *entries[i];
            const bool null_value = i < kMaxKeyColumns && runtime::is_null(entry, row);
            if (null_value) {
                mask |= std::uint64_t{1} << i;
            }
            Col& col = cols_[i];
            std::visit(
                [&](const auto& column) {
                    using C = std::decay_t<decltype(column)>;
                    if constexpr (std::is_same_v<C, Column<std::int64_t>>) {
                        col.put_int(Kind::Int64, gid, null_value ? 0 : column[row], size());
                    } else if constexpr (std::is_same_v<C, Column<double>>) {
                        col.put_double(gid, null_value ? 0.0 : column[row], size());
                    } else if constexpr (std::is_same_v<C, Column<bool>>) {
                        col.put_int(Kind::Bool, gid, !null_value && column[row] ? 1 : 0, size());
                    } else if constexpr (std::is_same_v<C, Column<Categorical>>) {
                        col.put_cat(gid,
                                    null_value ? std::string_view{} : std::string_view{column[row]},
                                    null_value ? 0 : column.code_at(row),
                                    column.dictionary_identity(), size());
                    } else if constexpr (std::is_same_v<C, Column<std::string>>) {
                        col.put_text(
                            gid, null_value ? std::string_view{} : std::string_view{column[row]},
                            size());
                    } else if constexpr (std::is_same_v<C, Column<Date>>) {
                        col.put_int(Kind::Date, gid, null_value ? 0 : column[row].days, size());
                    } else if constexpr (std::is_same_v<C, Column<Timestamp>>) {
                        col.put_int(Kind::Ts, gid, null_value ? 0 : column[row].nanos, size());
                    } else if constexpr (std::is_same_v<C, Column<Decimal>>) {
                        col.put_decimal(gid, null_value ? 0 : column[row].units,
                                        decimal_type_of(column), size());
                    } else {
                        invariant_violation("group key store: unsupported key column type");
                    }
                },
                *entry.column);
        }
        null_masks_[gid] = mask;
    }

    void push_key(const Key& key) {
        resize(size() + 1);
        set_key(size() - 1, key);
    }

    /// Group `gid`'s key is `key` (a fast path's migrated group, say).
    void set_key(std::size_t gid, const Key& key) {
        ensure_columns(key.values.size());
        for (std::size_t i = 0; i < key.values.size(); ++i) {
            Col& col = cols_[i];
            std::visit(
                [&](const auto& value) {
                    using V = std::decay_t<decltype(value)>;
                    if constexpr (std::is_same_v<V, std::int64_t>) {
                        col.put_int(Kind::Int64, gid, value, size());
                    } else if constexpr (std::is_same_v<V, double>) {
                        col.put_double(gid, value, size());
                    } else if constexpr (std::is_same_v<V, bool>) {
                        col.put_int(Kind::Bool, gid, value ? 1 : 0, size());
                    } else if constexpr (std::is_same_v<V, std::string>) {
                        col.put_text(gid, value, size());
                    } else if constexpr (std::is_same_v<V, Date>) {
                        col.put_int(Kind::Date, gid, value.days, size());
                    } else if constexpr (std::is_same_v<V, Timestamp>) {
                        col.put_int(Kind::Ts, gid, value.nanos, size());
                    } else if constexpr (std::is_same_v<V, DecimalValue>) {
                        col.put_decimal(gid, value.units, value.type, size());
                    } else {
                        invariant_violation("group key store: a key value has no type");
                    }
                },
                key.values[i]);
        }
        null_masks_[gid] = key.null_mask;
    }

    [[nodiscard]] auto null_mask(std::size_t gid) const noexcept -> std::uint64_t {
        return null_masks_[gid];
    }

    /// How emission may read key column `c` without boxing each group.
    enum class IntCells : std::uint8_t { None, Int64, Date, Ts };
    [[nodiscard]] auto int_cells(std::size_t c) const -> std::pair<IntCells, const std::int64_t*> {
        const Col& col = cols_[c];
        switch (col.kind) {
            case Kind::Int64:
                return {IntCells::Int64, col.ints.data()};
            case Kind::Date:
                return {IntCells::Date, col.ints.data()};
            case Kind::Ts:
                return {IntCells::Ts, col.ints.data()};
            default:
                return {IntCells::None, nullptr};
        }
    }

    /// Every group's code for Categorical key column `c`, or nullptr unless
    /// all of them were recorded against `dict`.
    [[nodiscard]] auto cat_codes_against(std::size_t c, const void* dict) const
        -> const Column<Categorical>::code_type* {
        const Col& col = cols_[c];
        if (col.kind != Kind::Text || !col.codes_usable || col.code_dict == nullptr ||
            col.code_dict != dict || col.cat_codes.size() < size()) {
            return nullptr;
        }
        return col.cat_codes.data();
    }

    /// `hash_key_value` of the group's key, without building it.
    [[nodiscard]] auto hash(std::size_t gid, std::span<const KeyCol> cached = {}) const
        -> std::uint64_t {
        CompositeKeyHash seed;
        const auto mix = [&seed](std::uint64_t value) { key_hash_mix(seed, value); };
        for (std::size_t i = 0; i < cols_.size(); ++i) {
            if (is_null(gid, i)) {
                mix(0xd1b54a32d192ed03ULL + i);
                continue;
            }
            const Col& col = cols_[i];
            switch (col.kind) {
                case Kind::Int64:
                case Kind::Ts:
                    mix(std::hash<std::int64_t>{}(col.ints[gid]));
                    break;
                case Kind::Date:
                    mix(std::hash<std::int32_t>{}(static_cast<std::int32_t>(col.ints[gid])));
                    break;
                case Kind::Bool:
                    mix(std::hash<bool>{}(col.ints[gid] != 0));
                    break;
                case Kind::Double:
                    mix(key_double_hash(col.doubles[gid]));  // as hash_key_row
                    break;
                case Kind::Text:
                    if (!cached.empty() && cached[i].cat_hashes != nullptr &&
                        col.text_dict.get() == cached[i].cat->dictionary_identity()) {
                        mix(cached[i].cat_hashes[static_cast<std::size_t>(col.cat_codes[gid])]);
                        break;
                    }
                    mix(std::hash<std::string_view>{}(col.text(gid)));
                    break;
                case Kind::Dec:
                    mix(decimal::hash_units(col.units[gid]));
                    break;
                case Kind::Unset:
                    invariant_violation("group key store: hashing a group never written");
            }
        }
        return key_hash_finalize(seed);
    }

    /// `key_equals_row` against the group's key: null matches only null, and
    /// doubles compare by key class (every NaN is one key; -0.0 finds 0.0).
    [[nodiscard]] auto equals_row(std::size_t gid, const std::vector<KeyCol>& cols,
                                  std::size_t row) const -> bool {
        for (std::size_t i = 0; i < cols.size(); ++i) {
            const KeyCol& key_col = cols[i];
            const bool row_null = key_col.is_null(row);
            if (row_null != is_null(gid, i)) {
                return false;
            }
            if (row_null) {
                continue;
            }
            const Col& col = cols_[i];
            switch (key_col.kind) {
                case KeyCol::Kind::Int64:
                    if (col.ints[gid] != key_col.i64[row]) {
                        return false;
                    }
                    break;
                case KeyCol::Kind::Double:
                    if (!key_doubles_equal(col.doubles[gid], key_col.f64[row])) {
                        return false;
                    }
                    break;
                case KeyCol::Kind::Bool:
                    if ((col.ints[gid] != 0) != (*key_col.boolean)[row]) {
                        return false;
                    }
                    break;
                case KeyCol::Kind::Date:
                    if (col.ints[gid] != key_col.date[row].days) {
                        return false;
                    }
                    break;
                case KeyCol::Kind::Ts:
                    if (col.ints[gid] != key_col.ts[row].nanos) {
                        return false;
                    }
                    break;
                case KeyCol::Kind::Dec:
                    if (col.units[gid] != key_col.dec[row].units) {
                        return false;
                    }
                    break;
                case KeyCol::Kind::Cat:
                    if (key_col.cat_hashes != nullptr &&
                        col.text_dict.get() == key_col.cat->dictionary_identity() &&
                        col.cat_codes[gid] == key_col.cat->code_at(row)) {
                        break;
                    }
                    [[fallthrough]];
                case KeyCol::Kind::Str:
                    if (col.text(gid) != key_col.text(row)) {
                        return false;
                    }
                    break;
            }
        }
        return true;
    }

    /// `KeyEq` between a group here and one in `other` (a decimal compares its
    /// type too, as `DecimalValue` equality does).
    [[nodiscard]] auto equals(std::size_t gid, const GroupKeyStore& other,
                              std::size_t other_gid) const -> bool {
        if (null_masks_[gid] != other.null_masks_[other_gid] ||
            cols_.size() != other.cols_.size()) {
            return false;
        }
        for (std::size_t i = 0; i < cols_.size(); ++i) {
            if (is_null(gid, i)) {
                continue;
            }
            const Col& a = cols_[i];
            const Col& b = other.cols_[i];
            if (a.kind != b.kind) {
                return false;
            }
            switch (a.kind) {
                case Kind::Int64:
                case Kind::Ts:
                case Kind::Date:
                case Kind::Bool:
                    if (a.ints[gid] != b.ints[other_gid]) {
                        return false;
                    }
                    break;
                case Kind::Double:
                    if (!(a.doubles[gid] == b.doubles[other_gid])) {
                        return false;
                    }
                    break;
                case Kind::Text:
                    if (a.text(gid) != b.text(other_gid)) {
                        return false;
                    }
                    break;
                case Kind::Dec:
                    if (a.units[gid] != b.units[other_gid] ||
                        a.decimal_types[gid] != b.decimal_types[other_gid]) {
                        return false;
                    }
                    break;
                case Kind::Unset:
                    return false;
            }
        }
        return true;
    }

    /// Append key column `ci` of group `gid` to `out`, as `append_scalar` of
    /// the boxed value would -- text straight from the buffer, with no string
    /// built on the way.
    /// Whether key column `c` holds text, which `text` then reads.
    [[nodiscard]] auto is_text(std::size_t c) const -> bool {
        return c < cols_.size() && cols_[c].kind == Kind::Text;
    }
    [[nodiscard]] auto text(std::size_t c, std::size_t gid) const -> std::string_view {
        return cols_[c].text(gid);
    }

    void append_to(ColumnValue& out, std::size_t ci, std::size_t gid) const {
        const Col& col = cols_[ci];
        switch (col.kind) {
            case Kind::Text:
                std::visit(
                    [&](auto& column) {
                        using C = std::decay_t<decltype(column)>;
                        if constexpr (std::is_same_v<C, Column<std::string>> ||
                                      std::is_same_v<C, Column<Categorical>>) {
                            column.push_back(col.text(gid));
                        } else {
                            invariant_violation(
                                "group key store: a text key into a non-text "
                                "output column");
                        }
                    },
                    out);
                return;
            case Kind::Int64:
                append_scalar(out, ScalarValue{col.ints[gid]});
                return;
            case Kind::Double:
                append_scalar(out, ScalarValue{col.doubles[gid]});
                return;
            case Kind::Bool:
                append_scalar(out, ScalarValue{col.ints[gid] != 0});
                return;
            case Kind::Date:
                append_scalar(out, ScalarValue{Date{static_cast<std::int32_t>(col.ints[gid])}});
                return;
            case Kind::Ts:
                append_scalar(out, ScalarValue{Timestamp{col.ints[gid]}});
                return;
            case Kind::Dec:
                append_scalar(out, ScalarValue{DecimalValue{.units = col.units[gid],
                                                            .type = col.decimal_types[gid]}});
                return;
            case Kind::Unset:
                invariant_violation("group key store: emitting a group never written");
        }
    }

    /// Where a group's key is to be copied from: group `index` of `store`.
    /// No default member values, so it is trivially default constructible and
    /// a row-sized buffer of them (`NoInitVector`) is not zero-filled first;
    /// every one is built with both fields.
    struct Source {
        const GroupKeyStore* store;
        std::uint32_t index;
    };

    /// Groups `first .. first + count` take the keys of `Source`s -- the
    /// partitioned discovery's new groups, whose keys already sit in their
    /// partitions' stores. `stores` is every store the sources point into (a
    /// partition's each), so nothing
    /// here walks the sources serially: this sizes the store, then per column
    /// `prepare_column_from` types it and sizes its text, and
    /// `fill_column_range` / `fill_null_masks_range` may run on disjoint
    /// source ranges concurrently.
    void prepare_fill_from(std::size_t first, std::size_t count,
                           std::span<const GroupKeyStore* const> stores) {
        if (size() < first + count) {
            resize(first + count);
        }
        for (const GroupKeyStore* store : stores) {
            ensure_columns(store->cols_.size());
        }
    }

    /// Type column `c` from the first store that has it, keep Categorical
    /// codes only while every store's are usable against one dictionary (as
    /// `copy_from` would decide group by group), and grow `chars` by
    /// `text_bytes`. Returns where the new text starts.
    auto prepare_column_from(std::size_t c, std::span<const GroupKeyStore* const> stores,
                             std::size_t text_bytes) -> std::size_t {
        Col& col = cols_[c];
        for (const GroupKeyStore* store : stores) {
            if (c < store->cols_.size() && store->cols_[c].kind != Kind::Unset) {
                col.claim(store->cols_[c].kind, size());
                break;
            }
        }
        if (col.kind != Kind::Text) {
            return 0;
        }
        for (const GroupKeyStore* store : stores) {
            if (!col.codes_usable) {
                break;
            }
            if (c >= store->cols_.size() || store->cols_[c].kind == Kind::Unset) {
                continue;
            }
            const Col& src = store->cols_[c];
            // Codes stay only while every store's are usable against ONE dictionary.
            if (!src.codes_usable || src.code_dict == nullptr ||
                (col.code_dict != nullptr && col.code_dict != src.code_dict)) {
                col.drop_codes();
            } else if (col.code_dict == nullptr) {
                col.code_dict = src.code_dict;
            }
        }
        col.materialize_text();
        const std::size_t base = col.chars.size();
        col.chars.resize(base + text_bytes);
        return base;
    }

    /// The text bytes sources `[lo, hi)` hold in column `c`; 0 unless text.
    [[nodiscard]] auto text_bytes_of_sources(std::size_t c, std::span<const Source> sources,
                                             std::size_t lo, std::size_t hi) const -> std::size_t {
        if (cols_[c].kind != Kind::Text) {
            return 0;
        }
        std::size_t bytes = 0;
        for (std::size_t n = lo; n < hi; ++n) {
            bytes += sources[n].store->cols_[c].text(sources[n].index).size();
        }
        return bytes;
    }

    void fill_column_range(std::size_t c, std::size_t first, std::span<const Source> sources,
                           std::size_t lo, std::size_t hi, std::size_t text_at) {
        Col& col = cols_[c];
        for (std::size_t n = lo; n < hi; ++n) {
            const Col& src = sources[n].store->cols_[c];
            const std::size_t from = sources[n].index;
            const std::size_t to = first + n;
            switch (col.kind) {
                case Kind::Int64:
                case Kind::Bool:
                case Kind::Date:
                case Kind::Ts:
                    col.ints[to] = src.ints[from];
                    break;
                case Kind::Double:
                    col.doubles[to] = src.doubles[from];
                    break;
                case Kind::Text: {
                    const std::string_view value = src.text(from);
                    col.text_offsets[to] = text_at;
                    col.text_lengths[to] = static_cast<std::uint32_t>(value.size());
                    if (!value.empty()) {
                        std::memcpy(col.chars.data() + text_at, value.data(), value.size());
                    }
                    text_at += value.size();
                    if (col.codes_usable) {
                        col.cat_codes[to] = src.cat_codes[from];
                    }
                    break;
                }
                case Kind::Dec:
                    col.units[to] = src.units[from];
                    col.decimal_types[to] = src.decimal_types[from];
                    break;
                case Kind::Unset:
                    break;
            }
        }
    }

    void fill_null_masks_range(std::size_t first, std::span<const Source> sources, std::size_t lo,
                               std::size_t hi) {
        for (std::size_t n = lo; n < hi; ++n) {
            null_masks_[first + n] = sources[n].store->null_masks_[sources[n].index];
        }
    }

    /// Groups `first .. first + rows.size()` take the keys at `rows` of
    /// `entries` -- the packed discovery's new groups, which it numbers
    /// serially and so must not copy keys for while it does. Split like
    /// `prepare_fill_from`: this (serial) sizes the store, then
    /// `fill_null_masks_rows_range`, `prepare_column_rows` and
    /// `fill_column_rows_range` write the masks and keys.
    void prepare_fill_rows(std::size_t first, const std::vector<const ColumnEntry*>& entries,
                           std::span<const std::size_t> rows) {
        // A codes-only column this chunk cannot extend with codes stores its
        // text from here on; do it while every group it holds is a written one.
        for (std::size_t c = 0; c < entries.size() && c < cols_.size(); ++c) {
            if (cols_[c].text_dict != nullptr && fill_stores_text(c, *entries[c]->column)) {
                cols_[c].materialize_text();
            }
        }
        if (size() < first + rows.size()) {
            // `fill_column_rows_range` writes every new group of every column.
            resize(first + rows.size(), /*zero=*/false);
        }
        ensure_columns(entries.size());
    }

    /// The null masks of groups `first + lo .. first + hi`, from `rows`. At
    /// h2o q10's ~1e7 groups over six nullable keys this was ~80 ms of
    /// random bitmap reads on one thread; ranges write disjoint masks.
    void fill_null_masks_rows_range(std::size_t first,
                                    const std::vector<const ColumnEntry*>& entries,
                                    std::span<const std::size_t> rows, std::size_t lo,
                                    std::size_t hi) {
        for (std::size_t n = lo; n < hi; ++n) {
            null_masks_[first + n] = 0;
        }
        for (std::size_t i = 0; i < entries.size() && i < kMaxKeyColumns; ++i) {
            const std::optional<ValidityBitmap>& bits = entries[i]->validity;
            if (!bits.has_value()) {
                continue;
            }
            const ValidityBitmap& valid = *bits;
            for (std::size_t n = lo; n < hi; ++n) {
                if (!valid[rows[n]]) {
                    null_masks_[first + n] |= std::uint64_t{1} << i;
                }
            }
        }
    }

    /// Make column `c` ready for `fill_column_rows_range` over groups
    /// `prepare_fill_rows` sized: take its type from `column` and, for text,
    /// grow `chars` by `text_bytes` (the rows' total) once. Returns where the
    /// new text starts. Serial; the ranges then run concurrently.
    auto prepare_column_rows(std::size_t c, const ColumnValue& column, std::size_t text_bytes)
        -> std::size_t {
        Col& col = cols_[c];
        const std::size_t groups = size();
        std::visit(
            [&](const auto& typed) {
                using C = std::decay_t<decltype(typed)>;
                if constexpr (std::is_same_v<C, Column<std::int64_t>>) {
                    col.claim(Kind::Int64, groups, /*zero=*/false);
                } else if constexpr (std::is_same_v<C, Column<double>>) {
                    col.claim(Kind::Double, groups, /*zero=*/false);
                } else if constexpr (std::is_same_v<C, Column<bool>>) {
                    col.claim(Kind::Bool, groups, /*zero=*/false);
                } else if constexpr (std::is_same_v<C, Column<std::string>>) {
                    col.claim(Kind::Text, groups, /*zero=*/false);
                    col.drop_codes();
                } else if constexpr (std::is_same_v<C, Column<Categorical>>) {
                    // A column first written here holds codes alone (see
                    // `Col::text_dict`); every one of its groups is.
                    const bool fresh = col.kind == Kind::Unset && col.codes_usable;
                    if (fresh) {
                        col.text_dict = typed.dictionary_ptr();
                        code_only_key_columns().fetch_add(1, std::memory_order_relaxed);
                    }
                    col.claim(Kind::Text, groups, /*zero=*/false);
                    // As `put_cat`: codes stay usable while every group's
                    // code is against one dictionary.
                    const void* dict = typed.dictionary_identity();
                    if (col.codes_usable && col.code_dict == nullptr) {
                        col.code_dict = dict;
                    } else if (col.codes_usable && col.code_dict != dict) {
                        col.drop_codes();
                    }
                } else if constexpr (std::is_same_v<C, Column<Date>>) {
                    col.claim(Kind::Date, groups, /*zero=*/false);
                } else if constexpr (std::is_same_v<C, Column<Timestamp>>) {
                    col.claim(Kind::Ts, groups, /*zero=*/false);
                } else if constexpr (std::is_same_v<C, Column<Decimal>>) {
                    col.claim(Kind::Dec, groups, /*zero=*/false);
                } else {
                    invariant_violation("group key store: unsupported key column type");
                }
            },
            column);
        if (col.kind != Kind::Text || col.text_dict != nullptr) {
            return 0;
        }
        const std::size_t base = col.chars.size();
        col.chars.resize(base + text_bytes);
        return base;
    }

    /// Write column `c` for groups `first + lo .. first + hi` from `rows[lo
    /// .. hi)` of `column`, as `set_row` would one group at a time; text goes
    /// at `text_at` onward. Disjoint ranges may run concurrently once
    /// `prepare_column_rows` has run.
    void fill_column_rows_range(std::size_t c, std::size_t first, const ColumnValue& column,
                                std::span<const std::size_t> rows, std::size_t lo, std::size_t hi,
                                std::size_t text_at) {
        Col& col = cols_[c];
        const auto put_text = [&](std::size_t gid, std::string_view value) {
            col.text_offsets[gid] = text_at;
            col.text_lengths[gid] = static_cast<std::uint32_t>(value.size());
            if (!value.empty()) {
                std::memcpy(col.chars.data() + text_at, value.data(), value.size());
            }
            text_at += value.size();
        };
        std::visit(
            [&](const auto& typed) {
                using C = std::decay_t<decltype(typed)>;
                if constexpr (std::is_same_v<C, Column<std::int64_t>>) {
                    for (std::size_t n = lo; n < hi; ++n) {
                        col.ints[first + n] = typed[rows[n]];
                    }
                } else if constexpr (std::is_same_v<C, Column<double>>) {
                    for (std::size_t n = lo; n < hi; ++n) {
                        col.doubles[first + n] = typed[rows[n]];
                    }
                } else if constexpr (std::is_same_v<C, Column<bool>>) {
                    for (std::size_t n = lo; n < hi; ++n) {
                        col.ints[first + n] = typed[rows[n]] ? 1 : 0;
                    }
                } else if constexpr (std::is_same_v<C, Column<std::string>>) {
                    for (std::size_t n = lo; n < hi; ++n) {
                        put_text(first + n, typed[rows[n]]);
                    }
                } else if constexpr (std::is_same_v<C, Column<Categorical>>) {
                    if (col.text_dict != nullptr) {
                        for (std::size_t n = lo; n < hi; ++n) {
                            col.cat_codes[first + n] = typed.code_at(rows[n]);
                        }
                        return;
                    }
                    const bool codes = col.codes_usable;
                    for (std::size_t n = lo; n < hi; ++n) {
                        put_text(first + n, typed[rows[n]]);
                        if (codes) {
                            col.cat_codes[first + n] = typed.code_at(rows[n]);
                        }
                    }
                } else if constexpr (std::is_same_v<C, Column<Date>>) {
                    for (std::size_t n = lo; n < hi; ++n) {
                        col.ints[first + n] = typed[rows[n]].days;
                    }
                } else if constexpr (std::is_same_v<C, Column<Timestamp>>) {
                    for (std::size_t n = lo; n < hi; ++n) {
                        col.ints[first + n] = typed[rows[n]].nanos;
                    }
                } else if constexpr (std::is_same_v<C, Column<Decimal>>) {
                    const DecimalType type = decimal_type_of(typed);
                    for (std::size_t n = lo; n < hi; ++n) {
                        col.units[first + n] = typed[rows[n]].units;
                        col.decimal_types[first + n] = type;
                    }
                } else {
                    invariant_violation("group key store: unsupported key column type");
                }
            },
            column);
    }

    /// Whether `fill_column_rows_range` will copy `column`'s text into column
    /// `c`: not for a Categorical column that holds codes alone, or is about
    /// to (`prepare_column_rows`), so its bytes need not be counted.
    [[nodiscard]] auto fill_stores_text(std::size_t c, const ColumnValue& column) const -> bool {
        const auto* cat = std::get_if<Column<Categorical>>(&column);
        if (cat == nullptr || c >= cols_.size()) {
            return true;
        }
        const Col& col = cols_[c];
        if (col.kind == Kind::Unset) {
            return !col.codes_usable;
        }
        return col.text_dict == nullptr || col.text_dict.get() != cat->dictionary_identity();
    }

    /// The bytes `rows[lo .. hi)` of a text key column take; 0 otherwise.
    [[nodiscard]] static auto text_bytes_of_rows(const ColumnValue& column,
                                                 std::span<const std::size_t> rows, std::size_t lo,
                                                 std::size_t hi) -> std::size_t {
        std::size_t bytes = 0;
        if (const auto* str = std::get_if<Column<std::string>>(&column)) {
            for (std::size_t n = lo; n < hi; ++n) {
                bytes += (*str)[rows[n]].size();
            }
        } else if (const auto* cat = std::get_if<Column<Categorical>>(&column)) {
            for (std::size_t n = lo; n < hi; ++n) {
                bytes += std::string_view{(*cat)[rows[n]]}.size();
            }
        }
        return bytes;
    }

    /// Keep only the groups in `keep`, in that order (the filter-over-aggregate
    /// compaction; see `compact_by_index`).
    void compact(std::span<const std::uint32_t> keep) {
        GroupKeyStore out;
        out.cols_.resize(cols_.size());
        out.resize(keep.size());
        for (std::size_t n = 0; n < keep.size(); ++n) {
            const std::size_t gid = keep[n];
            out.null_masks_[n] = null_masks_[gid];
            for (std::size_t i = 0; i < cols_.size(); ++i) {
                out.cols_[i].copy_from(cols_[i], gid, n, keep.size());
            }
        }
        *this = std::move(out);
    }

   private:
    enum class Kind : std::uint8_t { Unset, Int64, Double, Bool, Text, Date, Ts, Dec };

    /// One key column. `ints` holds Int64, Bool, Date (days) and Timestamp
    /// (nanos); text is `chars[text_offsets[g] .. + text_lengths[g]]`.
    struct Col {
        Kind kind = Kind::Unset;
        ::ibex::detail::NoInitVector<std::int64_t> ints;
        ::ibex::detail::NoInitVector<double> doubles;
        ::ibex::detail::NoInitVector<std::uint64_t> text_offsets;
        ::ibex::detail::NoInitVector<std::uint32_t> text_lengths;
        ::ibex::detail::NoInitVector<char> chars;
        std::vector<Int128> units;
        std::vector<DecimalType> decimal_types;
        /// A Categorical key's code next to its text, against `code_dict`, so
        /// emission can write codes into the output column (which shares the
        /// input's dictionary) instead of re-interning every group's text --
        /// a string hash per group per key column, serial per column, that
        /// was most of h2o q10's emission at 10M groups. `codes_usable` drops
        /// for good the first time a group's text arrives without a code
        /// against that same dictionary.
        ::ibex::detail::NoInitVector<Column<Categorical>::code_type> cat_codes;
        const void* code_dict = nullptr;
        bool codes_usable = true;
        /// Set when a Categorical column's text is not stored at all: every
        /// group's code is in `cat_codes`, against this dictionary (which is
        /// `code_dict`), and `text` reads the value there. The packed path's
        /// bulk fill starts a column this way (`prepare_column_rows`): at h2o
        /// q10's 1e7 groups, copying three Categorical keys' text next to
        /// their codes was ~35 ms of first-touch writes nothing read.
        /// Anything that would store text for a group materializes it all
        /// first (`materialize_text`), so `codes_usable` holds while it is set.
        std::shared_ptr<const std::vector<std::string>> text_dict;

        [[nodiscard]] auto text(std::size_t gid) const -> std::string_view {
            if (text_dict != nullptr) {
                // A null group's code need not index the dictionary.
                const auto code = static_cast<std::size_t>(cat_codes[gid]);
                return code < text_dict->size() ? std::string_view{(*text_dict)[code]}
                                                : std::string_view{};
            }
            return {chars.data() + text_offsets[gid], text_lengths[gid]};
        }

        /// Store every group's text, as an eagerly filled column would, and
        /// stop reading it through `text_dict`.
        void materialize_text() {
            if (text_dict == nullptr) {
                return;
            }
            const std::size_t groups = cat_codes.size();
            std::size_t bytes = 0;
            for (std::size_t g = 0; g < groups; ++g) {
                bytes += text(g).size();
            }
            text_offsets.resize(groups);
            text_lengths.resize(groups);
            chars.clear();
            chars.reserve(bytes);
            for (std::size_t g = 0; g < groups; ++g) {
                const std::string_view value = text(g);
                text_offsets[g] = chars.size();
                text_lengths[g] = static_cast<std::uint32_t>(value.size());
                chars.insert(chars.end(), value.begin(), value.end());
            }
            text_dict = nullptr;
        }

        /// Grow (or shrink) to `n` groups. New groups' values are zero unless
        /// `zero` is false, for a caller that writes every new group itself
        /// (`prepare_fill_rows`): at 1e7 groups the zero-fill was a serial
        /// first touch of ~100 MB a column, then written over in parallel.
        void resize(std::size_t n, bool zero = true) {
            const auto grow = [&](auto& values) {
                const std::size_t old = values.size();
                values.resize(n);
                if (zero && n > old) {
                    std::fill(values.begin() + static_cast<std::ptrdiff_t>(old), values.end(),
                              typename std::decay_t<decltype(values)>::value_type{});
                }
            };
            switch (kind) {
                case Kind::Int64:
                case Kind::Bool:
                case Kind::Date:
                case Kind::Ts:
                    grow(ints);
                    break;
                case Kind::Double:
                    grow(doubles);
                    break;
                case Kind::Text:
                    if (text_dict == nullptr) {
                        grow(text_offsets);
                        grow(text_lengths);
                    }
                    if (codes_usable) {
                        grow(cat_codes);
                    }
                    break;
                case Kind::Dec:
                    units.resize(n);
                    decimal_types.resize(n);
                    break;
                case Kind::Unset:
                    break;
            }
        }

        /// A column takes its type from its first value; every later one must
        /// match, as every chunk of one key column has one type.
        void claim(Kind wanted, std::size_t groups, bool zero = true) {
            if (kind == wanted) {
                return;
            }
            if (kind != Kind::Unset) {
                invariant_violation("group key store: a key column changed type");
            }
            kind = wanted;
            resize(groups, zero);
        }

        void put_int(Kind wanted, std::size_t gid, std::int64_t value, std::size_t groups) {
            claim(wanted, groups);
            ints[gid] = value;
        }
        void put_double(std::size_t gid, double value, std::size_t groups) {
            claim(Kind::Double, groups);
            doubles[gid] = value;
        }
        void put_text(std::size_t gid, std::string_view value, std::size_t groups) {
            write_text(gid, value, groups);
            drop_codes();
        }
        void put_cat(std::size_t gid, std::string_view value, Column<Categorical>::code_type code,
                     const void* dict, std::size_t groups) {
            if (text_dict != nullptr && text_dict.get() == dict) {
                cat_codes[gid] = code;
                return;
            }
            write_text(gid, value, groups);
            if (!codes_usable) {
                return;
            }
            if (code_dict == nullptr) {
                code_dict = dict;
            }
            if (code_dict != dict) {
                drop_codes();
                return;
            }
            cat_codes[gid] = code;
        }
        void write_text(std::size_t gid, std::string_view value, std::size_t groups) {
            claim(Kind::Text, groups);
            materialize_text();
            text_offsets[gid] = chars.size();
            text_lengths[gid] = static_cast<std::uint32_t>(value.size());
            chars.insert(chars.end(), value.begin(), value.end());
        }
        void drop_codes() {
            materialize_text();
            codes_usable = false;
            cat_codes = {};
        }
        void put_decimal(std::size_t gid, Int128 value, DecimalType type, std::size_t groups) {
            claim(Kind::Dec, groups);
            units[gid] = value;
            decimal_types[gid] = type;
        }

        void copy_from(const Col& src, std::size_t from, std::size_t to, std::size_t groups) {
            switch (src.kind) {
                case Kind::Int64:
                case Kind::Bool:
                case Kind::Date:
                case Kind::Ts:
                    put_int(src.kind, to, src.ints[from], groups);
                    break;
                case Kind::Double:
                    put_double(to, src.doubles[from], groups);
                    break;
                case Kind::Text:
                    if (src.codes_usable && src.code_dict != nullptr) {
                        put_cat(to, src.text(from), src.cat_codes[from], src.code_dict, groups);
                    } else {
                        put_text(to, src.text(from), groups);
                    }
                    break;
                case Kind::Dec:
                    put_decimal(to, src.units[from], src.decimal_types[from], groups);
                    break;
                case Kind::Unset:
                    break;
            }
        }
    };

    [[nodiscard]] auto is_null(std::size_t gid, std::size_t column) const noexcept -> bool {
        return column < kMaxKeyColumns && (null_masks_[gid] & (std::uint64_t{1} << column)) != 0;
    }

    void ensure_columns(std::size_t n) {
        if (cols_.size() < n) {
            cols_.resize(n);
        }
    }

    std::vector<Col> cols_;
    std::vector<std::uint64_t> null_masks_;
};

class HashAggregateState final {
   public:
    /// `Cat` carries a Categorical's *code*, which the pair path may treat as
    /// an integer for the same reason `process_rows_cat` may index an array
    /// with it: within one operator a dictionary only ever grows and never
    /// reorders, so a code identifies the same value in every chunk.
    /// `Bool` is read as 0/1: a Boolean key has at most three cells (false,
    /// true, null), which the dense paths index directly. Before it joined,
    /// `by is_buy` went to the generic hash path and hashed a KeyCol tuple
    /// per row into two groups -- 10M rows, 24 threads: 77 ms against 5 ms
    /// for a Categorical key.
    enum class IntKeyKind : std::uint8_t { Int64, Date, Ts, Cat, Bool };

    /// Streaming `count_distinct` state for one aggregation.
    ///
    /// A `(gid, value)` pair maps to exactly one shard, so the shards never
    /// need cross-merging: the exact per-group distinct count is the sum over
    /// shards of the pairs each holds. That is also what lets the per-chunk
    /// insert fan out -- each worker owns a disjoint slice of the shards and
    /// inserts the rows `partition_by_shard` bucketed into them.
    ///
    /// Fixed-width values are bit-cast into `bits`; text is kept verbatim in
    /// `str` (gid prefixed, 4 bytes little-endian) so equal strings across
    /// chunks collide regardless of the hash.
    static constexpr std::size_t kDistinctShards = 16;
    struct DistinctKey {
        std::uint32_t gid = 0;
        std::uint64_t bits = 0;
        auto operator==(const DistinctKey&) const -> bool = default;
    };
    struct DistinctKeyHash {
        auto operator()(const DistinctKey& k) const -> std::size_t {
            return robin_hood::hash_int(
                (static_cast<std::uint64_t>(k.gid) * 0x9E3779B97F4A7C15ULL) ^
                robin_hood::hash_int(k.bits));
        }
    };
    struct DistinctAgg {
        std::array<robin_hood::unordered_flat_set<DistinctKey, DistinctKeyHash>, kDistinctShards>
            num;
        std::array<robin_hood::unordered_flat_set<std::string>, kDistinctShards> str;
        bool is_string = false;
    };

    HashAggregateState(OperatorPtr child, const std::vector<ir::ColumnRef>* group_by,
                       const std::vector<ir::AggSpec>* aggregations, const ExecutionContext& exec,
                       physical::AggregateParallelism par = {},
                       std::optional<physical::AggregateColumnMapping> columns = std::nullopt,
                       AggregatePrefilter prefilter = {},
                       std::shared_ptr<DenseAggregateScanSink> scan_sink = nullptr)
        : child_(std::move(child)),
          group_by_(group_by),
          aggregations_(aggregations),
          exec_(&exec),
          columns_(std::move(columns)),
          prefilter_terms_(std::move(prefilter)),
          par_(par),
          discovery_profile_(exec.execution_profile == nullptr
                                 ? nullptr
                                 : exec.execution_profile->stage("Aggregate.Discovery")),
          accumulation_profile_(exec.execution_profile == nullptr
                                    ? nullptr
                                    : exec.execution_profile->stage("Aggregate.Accumulation")),
          final_ordering_profile_(exec.execution_profile == nullptr
                                      ? nullptr
                                      : exec.execution_profile->stage("Aggregate.FinalOrdering")),
          emission_profile_(exec.execution_profile == nullptr
                                ? nullptr
                                : exec.execution_profile->stage("Aggregate.Emission")),
          scan_sink_(std::move(scan_sink)) {}

    // Stop the scan workers computing partials nobody will merge.
    ~HashAggregateState() {
        if (scan_sink_ != nullptr) {
            scan_sink_->deactivate();
        }
    }
    HashAggregateState(const HashAggregateState&) = delete;
    HashAggregateState(HashAggregateState&&) = delete;
    auto operator=(const HashAggregateState&) -> HashAggregateState& = delete;
    auto operator=(HashAggregateState&&) -> HashAggregateState& = delete;

    /// Pull and run the structural Discovery node for one chunk. The chunk is
    /// retained until `accumulate_discovery` consumes its transfer, so the
    /// ColumnEntry pointers in that value remain valid without copying data.
    auto next_discovery() -> std::expected<bool, std::string> {
        if (input_consumed_ || input_ends_after_batch_) {
            input_consumed_ = true;
            return false;
        }
        if (active_chunk_.has_value()) {
            return std::unexpected(
                "physical aggregate: Discovery advanced before Accumulation consumed its input");
        }
        auto chunk_res = child_->next();
        if (!chunk_res.has_value()) {
            return std::unexpected(std::move(chunk_res.error()));
        }
        if (!chunk_res.value().has_value()) {
            input_consumed_ = true;
            return false;
        }
        Chunk input = std::move(*chunk_res.value());
        if (batches_small_chunks(input)) {
            auto batch = gather_batch(std::move(input));
            if (!batch.has_value()) {
                return std::unexpected(std::move(batch.error()));
            }
            input = std::move(*batch);
        }
        const Chunk& chunk = active_chunk_.emplace(std::move(input));
        const ExecutionProfileScope scope(discovery_profile_, ProfilePhase::Next);
        if (scan_sink_ != nullptr) {
            worker_emission_ = scan_sink_->take_current();
            if (auto err = settle_deferred_translation(chunk)) {
                return std::unexpected(*err);
            }
        }
        if (auto err = discover_chunk(chunk)) {
            return std::unexpected(*err);
        }
        if (!worker_emission_.deferred.empty()) {
            return std::unexpected(
                "physical aggregate: a key column left untranslated by the scan pipeline was "
                "neither merged nor translated");
        }
        return true;
    }

    /// The rows the dense pair array's density is judged against: the chunk's,
    /// or the whole input's when the plan knows it ahead (a registered table,
    /// or a lazy scan's footer). The pair dense path starts on the first chunk
    /// only, and a streamed scan's first chunk is a few row groups: a 245k-row
    /// unit declined the 1.25M cells of `by { symbol, day }` over a 10M-row
    /// file, for good, where the same rows in memory take them (Discovery 145
    /// -> 72 ms on 8 cores). The single-int dense rule keeps the chunk's rows:
    /// judged on the whole input it pre-empts the async hot path q18's shape
    /// is built around, and that trade is unmeasured.
    [[nodiscard]] auto density_rows(std::size_t rows) const -> std::size_t {
        const auto& estimate = par_.discovery.estimate;
        return estimate.confident() ? std::max(rows, estimate.rows) : rows;
    }

    /// Whether `chunk`, the next streamed input, is joined with the chunks
    /// after it before Discovery sees it.
    ///
    /// Discovery and Accumulation decide their fan-out per chunk, and the
    /// strategies for many groups only start at `owned_range_min_rows`: below
    /// it, every per-worker partial would be larger than the chunk it covers.
    /// A streamed scan hands over units far smaller than that (a Parquet unit
    /// is a few row groups), so each chunk ran alone, Accumulation serially:
    /// `by { symbol, day }` over a 10M-row file in 41 chunks took 395 ms on 8
    /// cores against 67 ms in memory, where the same rows arrive as one chunk.
    /// Held to that floor (`stream_batch_rows`), the batch takes the strategies
    /// the floor admits -- once the groups found so far reach
    /// `owned_range_min_groups`, the other half of the owned-range gate, and
    /// their slots fill an owned range per worker. With fewer, a chunk's
    /// serial reduction is cache-resident and keeps up with the scan; a batch
    /// then only adds its join and a tail after the scan ends (PDS-H q15:
    /// 100k groups, 1.6 MB of slots over a filtered lineitem, +6%). A batch holds its chunks until
    /// it is reduced, so the input in memory is bounded by the batch rather than by one chunk.
    ///
    /// Not the first chunk: it settles whether scan workers build partials
    /// for this operator, and while they do every chunk must arrive with its
    /// own (`scan_sink_active_`). Nor once the first chunk committed to a
    /// partition-owned mode (`owned_mode_`, `owned_async_pair_mode_`): those
    /// reduce a stream chunk by chunk, overlapping each with the next, and
    /// batching them cost PDS-H q18 12% and q15 6% at SF-10 on 8 cores. Nor a
    /// serial run, which a join only copies.
    [[nodiscard]] auto batches_small_chunks(const Chunk& chunk) const -> bool {
        const std::size_t slot_bytes =
            n_groups_ * ((n_aggs_ * sizeof(AggSlotCore)) + (scratch_stride_ * sizeof(double)));
        return initialized_ && !chunk.columns.empty() && !owned_mode_ && !owned_async_pair_mode_ &&
               n_groups_ >= phase_policy().owned_range_min_groups &&
               slot_bytes >= par_.accumulation.worker_cap * kOwnedRangeBytes &&
               chunk.rows() < phase_policy().stream_batch_rows &&
               (scan_sink_ == nullptr || (scan_sink_decided_ && !scan_sink_active_)) &&
               exec_ != nullptr && !on_worker_pool_thread() &&
               par_.accumulation.decline == physical::FanOutDecline::None &&
               par_.accumulation.worker_cap >= 2;
    }

    /// `parts` joined into one chunk on the worker pool; nullopt when they
    /// need what only `MaterializeOperator`'s join does (a Categorical column
    /// over another dictionary than the first part's, which it unifies; a
    /// schema mismatch, which it reports).
    ///
    /// The join ran on the thread driving the query, serially: a many-group
    /// `by { symbol, day }` over a 10M-row Parquet scan spent 61 ms of its
    /// 248 there, against none in memory. A fixed-width column (Categorical
    /// codes included, compact Int32 storage kept compact) is sized once for
    /// the batch without initializing it (`NoInitVector`), and every part is
    /// copied to its offset by a task of its own; a String or Bool column, or
    /// Int64 parts that mix compact and wide storage, is appended by one task.
    [[nodiscard]] static auto join_batch_by_column(std::vector<Chunk>& parts)
        -> std::optional<Chunk> {
        const Chunk& head = parts.front();
        const std::size_t n_cols = head.columns.size();
        if (n_cols == 0) {
            return std::nullopt;
        }
        std::vector<std::size_t> offsets(parts.size() + 1, 0);
        for (std::size_t p = 0; p < parts.size(); ++p) {
            const Chunk& part = parts[p];
            if (part.columns.size() != n_cols) {
                return std::nullopt;
            }
            for (std::size_t c = 0; c < n_cols; ++c) {
                const ColumnEntry& entry = part.columns[c];
                const ColumnEntry& first = head.columns[c];
                if (entry.name != first.name || entry.column->index() != first.column->index()) {
                    return std::nullopt;
                }
                if (const auto* cat = std::get_if<Column<Categorical>>(entry.column.get());
                    cat != nullptr &&
                    cat->dictionary_identity() !=
                        std::get<Column<Categorical>>(*first.column).dictionary_identity()) {
                    return std::nullopt;
                }
            }
            offsets[p + 1] = offsets[p] + part.rows();
        }
        const std::size_t total = offsets.back();

        // Per column: `copy_part(p)` copies part p to its offset in a column
        // sized for the batch (`finish` then hands that column out), or none:
        // the column is appended whole by one task.
        struct Plan {
            std::function<void(std::size_t)> copy_part;
            std::function<ColumnValue()> finish;
        };
        std::vector<Plan> plans(n_cols);
        // Categorical codes, or compact Int32 values.
        std::vector<::ibex::detail::NoInitVector<std::int32_t>> int32_buffers(n_cols);
        std::vector<ColumnValue> wide(n_cols);
        const auto column_of = [&](std::size_t p, std::size_t c) -> const ColumnValue& {
            return *parts[p].columns[c].column;
        };
        const auto rows_of = [&](std::size_t p) { return offsets[p + 1] - offsets[p]; };
        for (std::size_t c = 0; c < n_cols; ++c) {
            Plan& plan = plans[c];
            std::visit(
                [&](const auto& first) {
                    using Col = std::decay_t<decltype(first)>;
                    if constexpr (std::is_same_v<Col, Column<Categorical>>) {
                        int32_buffers[c].resize(total);
                        plan.copy_part = [&, c, dest = int32_buffers[c].data()](std::size_t p) {
                            std::copy_n(std::get<Col>(column_of(p, c)).codes_data(), rows_of(p),
                                        dest + offsets[p]);
                        };
                        plan.finish = [&, c] {
                            return ColumnValue{std::get<Col>(column_of(0, c))
                                                   .with_codes(std::move(int32_buffers[c]))};
                        };
                    } else if constexpr (std::is_same_v<Col, Column<std::int64_t>>) {
                        std::size_t compact = 0;
                        for (std::size_t p = 0; p < parts.size(); ++p) {
                            compact += std::get<Col>(column_of(p, c)).is_compact_int32() ? 1 : 0;
                        }
                        // All compact Int32: the batch stays compact, half the
                        // bytes to copy and to read. All wide: a wide copy.
                        // Mixed parts are appended whole.
                        if (compact == parts.size()) {
                            int32_buffers[c].resize(total);
                            plan.copy_part = [&, c, dest = int32_buffers[c].data()](std::size_t p) {
                                std::copy_n(std::get<Col>(column_of(p, c)).compact_int32_data(),
                                            rows_of(p), dest + offsets[p]);
                            };
                            plan.finish = [&, c] {
                                return ColumnValue{
                                    Col::from_compact_int32(std::move(int32_buffers[c]))};
                            };
                        } else if (compact == 0) {
                            Col out;
                            out.resize_for_overwrite(total);
                            wide[c] = std::move(out);
                            plan.copy_part = [&, c,
                                              dest = std::get<Col>(wide[c]).data()](std::size_t p) {
                                std::copy_n(std::get<Col>(column_of(p, c)).data(), rows_of(p),
                                            dest + offsets[p]);
                            };
                            plan.finish = [&, c] { return std::move(wide[c]); };
                        }
                    } else if constexpr (requires { typename Col::value_type; } &&
                                         !std::is_same_v<Col, Column<std::string>> &&
                                         !std::is_same_v<Col, Column<bool>>) {
                        using T = Col::value_type;
                        if constexpr (::ibex::detail::overwrite_safe_v<T> &&
                                      requires(Col col) { col.resize_for_overwrite(total); }) {
                            Col out;
                            out.resize_for_overwrite(total);
                            wide[c] = std::move(out);
                            plan.copy_part = [&, c,
                                              dest = std::get<Col>(wide[c]).data()](std::size_t p) {
                                std::copy_n(std::get<Col>(column_of(p, c)).data(), rows_of(p),
                                            dest + offsets[p]);
                            };
                            plan.finish = [&, c] { return std::move(wide[c]); };
                        }
                    }
                },
                *head.columns[c].column);
        }

        // Tasks: one per (copied column, part), one per appended column, one per
        // nullable column's validity.
        struct Task {
            std::size_t column;
            std::size_t part;  // SIZE_MAX: append the whole column / validity
            bool validity;
        };
        std::vector<Task> tasks;
        for (std::size_t c = 0; c < n_cols; ++c) {
            if (plans[c].copy_part) {
                for (std::size_t p = 0; p < parts.size(); ++p) {
                    tasks.push_back(Task{.column = c, .part = p, .validity = false});
                }
            } else {
                tasks.push_back(Task{.column = c, .part = SIZE_MAX, .validity = false});
            }
            const bool nullable = std::ranges::any_of(
                parts, [c](const Chunk& part) { return part.columns[c].validity.has_value(); });
            if (nullable) {
                tasks.push_back(Task{.column = c, .part = SIZE_MAX, .validity = true});
            }
        }
        std::vector<ColumnEntry> columns(n_cols);
        const auto run = [&](std::size_t t) {
            const Task& task = tasks[t];
            const std::size_t c = task.column;
            if (task.validity) {
                for (const auto& part : parts) {
                    part.columns[c].validity.expect_unpoisoned();
                }
                std::optional<ValidityBitmap> validity = parts[0].columns[c].validity.validity();
                for (std::size_t p = 1; p < parts.size(); ++p) {
                    materialize_append_validity(validity, offsets[p], parts[p].columns[c].validity,
                                                offsets[p + 1] - offsets[p]);
                }
                columns[c].validity = Nullness::fresh(std::move(validity));
                return;
            }
            if (task.part != SIZE_MAX) {
                plans[c].copy_part(task.part);
                return;
            }
            ColumnValue value = column_of(0, c);
            for (std::size_t p = 1; p < parts.size(); ++p) {
                append_column_values(value, column_of(p, c));
            }
            columns[c].column = std::make_shared<ColumnValue>(std::move(value));
        };
        // `submit` runs one body per worker (clamped to the pool), so the tasks
        // are handed out through a shared cursor.
        auto& pool = process_worker_pool();
        std::atomic<std::size_t> next{0};
        auto batch = pool.submit(std::min(tasks.size(), pool.size()), [&](std::size_t) {
            for (std::size_t t = next.fetch_add(1, std::memory_order_relaxed); t < tasks.size();
                 t = next.fetch_add(1, std::memory_order_relaxed)) {
                run(t);
            }
        });
        batch.wait();
        for (std::size_t c = 0; c < n_cols; ++c) {
            columns[c].name = head.columns[c].name;
            if (plans[c].copy_part) {
                columns[c].column = std::make_shared<ColumnValue>(plans[c].finish());
            }
        }
        Table table;
        table.columns = std::move(columns);
        for (std::size_t c = 0; c < n_cols; ++c) {
            table.index[table.columns[c].name] = c;
        }
        table.set_properties(head.properties());
        return table_to_chunk(std::move(table));
    }

    /// `first` and the chunks after it, joined until the batch reaches
    /// `stream_batch_rows` or the input ends (which the next Discovery then
    /// reports). Joined as `MaterializeOperator` joins a stream: one schema,
    /// dictionaries unified, validity widened where a chunk carries nulls.
    auto gather_batch(Chunk first) -> std::expected<Chunk, std::string> {
        if (scan_sink_ != nullptr) {
            // Decided inactive: no worker builds a partial for this operator,
            // so none is owed per chunk.
            scan_sink_->deactivate();
        }
        std::vector<Chunk> parts;
        std::size_t rows = first.rows();
        parts.push_back(std::move(first));
        while (rows < phase_policy().stream_batch_rows) {
            auto next = child_->next();
            if (!next.has_value()) {
                return std::unexpected(std::move(next.error()));
            }
            if (!next->has_value()) {
                input_ends_after_batch_ = true;
                break;
            }
            rows += (*next)->rows();
            parts.push_back(std::move(**next));
        }
        if (parts.size() == 1) {
            return std::move(parts.front());
        }
        aggregate_stream_batches().fetch_add(1, std::memory_order_relaxed);
        if (auto joined = join_batch_by_column(parts)) {
            return std::move(*joined);
        }
        auto joined =
            MaterializeOperator(std::make_unique<ChunkListSource>(std::move(parts))).run();
        if (!joined.has_value()) {
            return std::unexpected(std::move(joined.error()));
        }
        return table_to_chunk(std::move(*joined));
    }

    /// Consume the current Discovery output at the structural Accumulation
    /// node, then release the input chunk (or batch, `gather_batch`) before
    /// the source advances.
    auto accumulate_discovery() -> std::expected<void, std::string> {
        if (!active_chunk_.has_value()) {
            return std::unexpected("physical aggregate: Accumulation has no discovered chunk");
        }
        const ExecutionProfileScope scope(accumulation_profile_, ProfilePhase::Next);
        if (auto err = accumulate_discovered_chunk()) {
            return std::unexpected(*err);
        }
        active_chunk_.reset();
        worker_emission_ = {};
        return {};
    }

    /// Whether the first chunk put this operator on the path worker partials
    /// are made for: multi-key Categorical, dense cells, slot-combinable
    /// aggregates. The same test a scan worker's shadow applies to its own
    /// first chunk (`prepare_worker_shadow`).
    [[nodiscard]] auto on_worker_partial_path() const -> bool {
        if (!initialized_ || !columns_.has_value() || has_count_distinct_ ||
            !aggs_are_slot_combinable(true)) {
            return false;
        }
        return (cat_fast_path_ && group_by_->size() >= 2 && multi_dense_ &&
                !multi_cat_any_nullable_) ||
               on_pair_worker_path();
    }

    /// The pair path's share of `on_worker_partial_path`: two non-null keys
    /// that each read as a 32-bit integer (a Categorical's code, a Bool, a
    /// Date), as `by { venue, is_buy }` does. Workers number cells over their
    /// unit's own bounds; `try_process_rows_pair_dense` maps each to its own.
    [[nodiscard]] auto on_pair_worker_path() const -> bool {
        return !cat_fast_path_ && pair_int_fast_path_ && pair_packs_u64_ && group_by_->size() == 2;
    }

    /// Prepare this operator as a scan worker's SHADOW: fixed from the first
    /// chunk a worker produced, then only read (`compute_worker_dense_partial`).
    /// It accumulates nothing; its plan and slot layout are what the real
    /// operator derives from the same stream.
    auto prepare_worker_shadow(const Chunk& chunk) -> bool {
        std::vector<const ColumnEntry*> group_entries;
        std::vector<const ColumnEntry*> agg_entries;
        return !prepare_chunk(chunk, group_entries, agg_entries).has_value() &&
               on_worker_partial_path();
    }

    /// A prepared shadow's partial for one chunk; see
    /// `compute_worker_dense_partial`. Safe to call from several workers.
    auto worker_partial(const Chunk& chunk) -> std::unique_ptr<WorkerDensePartial> {
        return compute_worker_dense_partial(chunk);
    }

    /// Structural FinalOrdering entry. Owned-partition strategies transfer
    /// their local group state into deterministic first-occurrence order here;
    /// already-global strategies have no deferred work at this boundary.
    auto finalize_ordering() -> std::optional<std::string> {
        const ExecutionProfileScope scope(final_ordering_profile_, ProfilePhase::Next);
        if (ordering_finalized_) {
            return std::nullopt;
        }
        if (owned_mode_) {
            finalize_owned_active();
            if (owned_async_error_.has_value()) {
                return owned_async_error_;
            }
            if (owned_async_pair_error_.has_value()) {
                return owned_async_pair_error_;
            }
        }
        prefilter_groups();
        ordering_finalized_ = true;
        return std::nullopt;
    }

    /// The filter-over-aggregate terms resolved against `plan_`, or null when
    /// there is nothing to apply (aggregate_prefilter.hpp). Resolved once, after
    /// the input has fixed every aggregate's kind. Only for a grouped aggregate:
    /// an ungrouped one always emits its one row, and dropping its group would
    /// replace the real row with an empty one.
    auto group_prefilter() -> const GroupPrefilter* {
        if (!prefilter_resolved_) {
            prefilter_resolved_ = true;
            if (!prefilter_terms_.empty() && initialized_ && !group_by_->empty() &&
                plan_.size() == n_aggs_) {
                std::vector<ExprType> kinds;
                kinds.reserve(plan_.size());
                for (const auto& p : plan_) {
                    kinds.push_back(p.kind);
                }
                prefilter_ = GroupPrefilter::resolve(prefilter_terms_, *aggregations_, kinds);
            }
        }
        return prefilter_.has_value() ? &*prefilter_ : nullptr;
    }

    /// Drop, from each owned partition, the groups the filter above would
    /// drop, before the first-occurrence merge orders them. One owner per
    /// partition, in place; `first_rows` stays ascending because the kept
    /// groups keep their order.
    template <typename Partitions>
    IBEX_NOINLINE void prefilter_owned_partitions(Partitions& partitions) {
        const GroupPrefilter* prefilter = group_prefilter();
        if (prefilter == nullptr) {
            return;
        }
        const auto one = [&](std::size_t p) {
            auto& partition = partitions[p];
            const std::size_t groups = partition.keys.size();
            const auto keep =
                *prefilter->survivors(partition.slots.data(), groups, n_aggs_, nullptr, 1);
            if (keep.size() == groups) {
                return;
            }
            compact_by_index(partition.keys.data(), keep);
            compact_by_index(partition.first_rows.data(), keep);
            compact_by_index(partition.slots.data(), keep, n_aggs_);
            partition.keys.resize(keep.size());
            partition.first_rows.resize(keep.size());
            partition.slots.resize(keep.size() * n_aggs_);
        };
        const std::size_t parts = partitions.size();
        if (exec_ != nullptr && parts >= 2 && !on_worker_pool_thread() &&
            par_.final_ordering.decline == physical::FanOutDecline::None &&
            par_.final_ordering.worker_cap >= 2) {
            std::atomic<std::size_t> cursor{0};
            auto batch = process_worker_pool().submit(
                std::min(parts, par_.final_ordering.worker_cap), [&](std::size_t) {
                    for (std::size_t p = cursor.fetch_add(1, std::memory_order_relaxed); p < parts;
                         p = cursor.fetch_add(1, std::memory_order_relaxed)) {
                        one(p);
                    }
                });
            batch.wait();
        } else {
            for (std::size_t p = 0; p < parts; ++p) {
                one(p);
            }
        }
        prefiltered_ = true;
    }

    /// The same for every other strategy, on the finished group arrays, so
    /// Emission writes only what may pass. Declined when an aggregate keeps
    /// per-group state beside its slot (text values, moment scratch, distinct
    /// sets), and when more than a quarter of the groups pass: at that point
    /// the filter above does the same work on emitted rows. Both the survivor
    /// scan and the compaction split across the pool when the plan allows it.
    IBEX_NOINLINE void prefilter_groups() {
        if (prefiltered_ || n_groups_ == 0) {
            return;
        }
        const GroupPrefilter* prefilter = group_prefilter();
        if (prefilter == nullptr || !text_store_.empty() || !scratch_.empty() ||
            has_count_distinct_) {
            return;
        }
        const bool fan = exec_ != nullptr && !on_worker_pool_thread() &&
                         par_.final_ordering.decline == physical::FanOutDecline::None &&
                         par_.final_ordering.worker_cap >= 2;
        WorkerPool* const pool = fan ? &process_worker_pool() : nullptr;
        const std::size_t workers = fan ? par_.final_ordering.worker_cap : 1;
        const auto kept =
            prefilter->survivors(flat_slots_.data(), n_groups_, n_aggs_, pool, workers,
                                 /*max_keep=*/n_groups_ / 4);
        if (!kept.has_value()) {
            return;
        }
        const std::vector<std::uint32_t>& keep = *kept;
        compact_by_index(flat_slots_.data(), keep, n_aggs_, pool, workers);
        (void)flat_slots_.grow_uninitialized(keep.size() * n_aggs_);
        // The key array Emission reads, chosen in Emission's own order.
        const std::size_t n_keys = group_by_->size();
        if (cat_fast_path_) {
            if (n_keys == 1) {
                compact_by_index(cat_order_.data(), keep, 1, pool, workers);
                cat_order_.resize(keep.size());
                if (cat_null_gid_ != kNoGid) {
                    const auto it = std::ranges::find(keep, cat_null_gid_);
                    cat_null_gid_ =
                        it == keep.end() ? kNoGid : static_cast<std::uint32_t>(it - keep.begin());
                }
            } else {
                compact_by_index(multi_cat_codes_flat_.data(), keep, n_keys, pool, workers);
                multi_cat_codes_flat_.resize(keep.size() * n_keys);
            }
        } else if (str_fast_path_) {
            compact_by_index(str_order_.data(), keep, 1, pool, workers);
            str_order_.resize(keep.size());
        } else if (int_fast_path_) {
            compact_by_index(int_order_.data(), keep, 1, pool, workers);
            int_order_.resize(keep.size());
            if (int_null_gid_ != kNoGid) {
                const auto it = std::ranges::find(keep, int_null_gid_);
                int_null_gid_ =
                    it == keep.end() ? kNoGid : static_cast<std::uint32_t>(it - keep.begin());
            }
        } else if (pair_int_fast_path_) {
            compact_by_index(pair_order_.data(), keep, 1, pool, workers);
            pair_order_.resize(keep.size());
        } else {
            group_keys_.compact(keep);
        }
        n_groups_ = keep.size();
        prefiltered_ = true;
    }

    /// Structural Emission entry. It consumes only finalized, globally ordered
    /// group state and constructs the result columns.
    auto emit_output() -> std::expected<std::optional<Chunk>, std::string> {
        const ExecutionProfileScope scope(emission_profile_, ProfilePhase::Next);
        if (!input_consumed_) {
            return std::unexpected("physical aggregate: Emission ran before input consumption");
        }
        if (active_chunk_.has_value()) {
            return std::unexpected("physical aggregate: Emission ran with unconsumed discovery");
        }
        if (!ordering_finalized_) {
            return std::unexpected("physical aggregate: Emission ran before FinalOrdering");
        }
        if (emitted_) {
            return std::optional<Chunk>{};
        }
        emitted_ = true;
        return build_output_chunk();
    }

   private:
    /// Telemetry for the breaker-parallelism slice (src/runtime/PARALLELISM.md).
    /// The plan owns each phase's worker cap and fan-out permission now; the
    /// fan-out output is byte-identical to serial, so without a counter a gate
    /// that silently stopped matching would lose the parallelism with every
    /// test green. Counted once per fan-out commit (per chunk for `partition`,
    /// once for `finalize`, which runs once).
    void note_partition_fanout() const {
        if (exec_ != nullptr && exec_->parallel_stats != nullptr) {
            exec_->parallel_stats->parallel_aggregate_partitions.fetch_add(
                1, std::memory_order_relaxed);
        }
    }
    void note_finalize_fanout() const {
        if (exec_ != nullptr && exec_->parallel_stats != nullptr) {
            exec_->parallel_stats->parallel_aggregate_finalizes.fetch_add(
                1, std::memory_order_relaxed);
        }
    }

    enum class DiscoveryTransferKind : std::uint8_t {
        None,
        NeedsAccumulation,
        FusedAccumulation,
    };

    /// Per-chunk ownership transfer from Discovery to Accumulation. Column
    /// pointers remain valid because `next_discovery` keeps the owning Chunk
    /// alive (`active_chunk_`) until `accumulate_discovered_chunk` consumes this value. The gid
    /// buffer is operator-owned and cannot be reused until the transfer resets.
    struct AggregateDiscoveryTransfer {
        DiscoveryTransferKind kind = DiscoveryTransferKind::None;
        std::vector<const ColumnEntry*> aggregate_entries;
        std::vector<std::uint8_t> skip_fields;
        std::size_t rows = 0;
        /// The chunk's gids never decrease (the sorted numbering wrote them),
        /// so a row range cut where the gid changes owns its groups outright.
        bool gids_ascending = false;
    };

    void publish_discovered(const std::vector<const ColumnEntry*>& aggregate_entries,
                            std::size_t rows,
                            const std::vector<std::uint8_t>* skip_fields = nullptr,
                            bool gids_ascending = false) {
        discovery_transfer_.kind = DiscoveryTransferKind::NeedsAccumulation;
        discovery_transfer_.aggregate_entries = aggregate_entries;
        discovery_transfer_.rows = rows;
        discovery_transfer_.gids_ascending = gids_ascending;
        discovery_transfer_.skip_fields =
            skip_fields == nullptr ? std::vector<std::uint8_t>{} : *skip_fields;
    }

    void publish_fused_accumulation() {
        discovery_transfer_ = {};
        discovery_transfer_.kind = DiscoveryTransferKind::FusedAccumulation;
    }

    auto accumulate_discovered_chunk() -> std::optional<std::string> {
        if (discovery_transfer_.kind == DiscoveryTransferKind::None) {
            return "physical aggregate: Discovery produced no accumulation transfer";
        }
        if (discovery_transfer_.kind == DiscoveryTransferKind::FusedAccumulation) {
            discovery_transfer_ = {};
            return std::nullopt;
        }
        if (gids_buf_.size() < discovery_transfer_.rows) {
            return "physical aggregate: Discovery produced a short group-id buffer";
        }
        const auto* skip =
            discovery_transfer_.skip_fields.empty() ? nullptr : &discovery_transfer_.skip_fields;
        accumulate_gids(gids_buf_.data(), discovery_transfer_.aggregate_entries,
                        discovery_transfer_.rows, skip, discovery_transfer_.gids_ascending);
        discovery_transfer_ = {};
        return std::nullopt;
    }

    /// Bind the column mapping, resolve this chunk's key and aggregate entries,
    /// and on the first chunk fix the aggregate plan, slot layout and key path;
    /// on later chunks, check the types still match. Everything a chunk needs
    /// before it can be accumulated, and nothing that accumulates it.
    auto prepare_chunk(const Chunk& chunk, std::vector<const ColumnEntry*>& group_entries,
                       std::vector<const ColumnEntry*>& agg_entries) -> std::optional<std::string> {
        if (auto err = bind_aggregate_columns(columns_, columns_bound_, *group_by_, *aggregations_,
                                              chunk)) {
            return err;
        }
        // `bind_aggregate_columns` only returns nullopt once `columns_` is bound.
        if (!columns_.has_value()) {
            return "HashAggregateState: column mapping not bound";
        }
        const physical::AggregateColumnMapping& cols = *columns_;
        group_entries.clear();
        group_entries.reserve(group_by_->size());
        for (const std::size_t index : cols.group_by) {
            group_entries.push_back(&chunk.columns[index]);
        }

        agg_entries.assign(aggregations_->size(), nullptr);
        for (std::size_t i = 0; i < aggregations_->size(); ++i) {
            const auto& agg = (*aggregations_)[i];
            const std::optional<std::size_t>& input_idx = cols.aggregate_inputs[i];
            if (agg.func == ir::AggFunc::Count || !input_idx.has_value()) {
                continue;
            }
            const ColumnEntry* entry = &chunk.columns[*input_idx];
            const ExprType kind = expr_type_for_column(*entry->column);
            const bool keeps_a_value = agg.func == ir::AggFunc::First ||
                                       agg.func == ir::AggFunc::Last ||
                                       agg.func == ir::AggFunc::Min || agg.func == ir::AggFunc::Max;
            // First/Last/Min/Max also accept String (which covers
            // Column<std::string> and Column<Categorical> — expr_type_for_column
            // collapses both to String); CountDistinct accepts every scalar kind
            // (fixed-width values are bit-cast, text is kept verbatim); every
            // other function stays numeric-only. Boolean First/Last use integer slots.
            const bool supported =
                kind == ExprType::Int || kind == ExprType::Double ||
                agg.func == ir::AggFunc::CountDistinct ||
                (keeps_a_value && kind == ExprType::String) ||
                (keeps_a_value && (kind == ExprType::Date || kind == ExprType::Timestamp)) ||
                ((agg.func == ir::AggFunc::First || agg.func == ir::AggFunc::Last) &&
                 kind == ExprType::Bool);
            if (!supported) {
                return "aggregate of column '" + agg.column.name +
                       "': this function does not support the column's type";
            }
            agg_entries[i] = entry;
        }

        if (!initialized_) {
            n_aggs_ = aggregations_->size();
            plan_.reserve(n_aggs_);
            timestamp_meta_.assign(n_aggs_, ColumnMeta{});
            for (std::size_t i = 0; i < n_aggs_; ++i) {
                SlotPlan p;
                p.func = (*aggregations_)[i].func;
                if (p.func == ir::AggFunc::Count) {
                    p.kind = ExprType::Int;
                } else {
                    p.kind = expr_type_for_column(*agg_entries[i]->column);
                    if (const auto* stamps =
                            std::get_if<Column<Timestamp>>(agg_entries[i]->column.get())) {
                        timestamp_meta_[i] = stamps->meta();
                    }
                    p.categorical =
                        std::holds_alternative<Column<Categorical>>(*agg_entries[i]->column);
                }
                plan_.push_back(p);
            }
            for (std::size_t i = 0; i < n_aggs_; ++i) {
                if (plan_[i].func == ir::AggFunc::CountDistinct) {
                    has_count_distinct_ = true;
                }
            }
            // Grouped only: the global aggregate's one group gains nothing.
            cat_agg_coded_.assign(n_aggs_, 0U);
            cat_agg_template_.assign(n_aggs_, std::nullopt);
            if (!group_by_->empty()) {
                for (std::size_t i = 0; i < n_aggs_; ++i) {
                    cat_agg_coded_[i] =
                        plan_[i].categorical && (plan_[i].func == ir::AggFunc::First ||
                                                 plan_[i].func == ir::AggFunc::Last)
                            ? 1U
                            : 0U;
                }
            }
            if (has_count_distinct_) {
                distinct_.resize(n_aggs_);
                for (std::size_t i = 0; i < n_aggs_; ++i) {
                    distinct_[i].is_string = plan_[i].func == ir::AggFunc::CountDistinct &&
                                             plan_[i].kind == ExprType::String;
                }
            }
            // Lay the scratch out once the plan is known. Skew/Kurtosis share
            // one online recurrence that updates both higher moments, so each
            // asks for the pair.
            scratch_offset_.assign(n_aggs_, 0);
            scratch_stride_ = 0;
            for (std::size_t i = 0; i < n_aggs_; ++i) {
                // Scratch layout is [m2, m3, m4]. Stddev needs only the
                // first; the higher moments imply it, since their recurrence
                // reads m2 on every update.
                if (plan_[i].func == ir::AggFunc::Stddev) {
                    plan_[i].scratch_doubles = 1;
                } else if (plan_[i].func == ir::AggFunc::Skew ||
                           plan_[i].func == ir::AggFunc::Kurtosis) {
                    plan_[i].scratch_doubles = 3;
                }
                scratch_offset_[i] = static_cast<std::uint32_t>(scratch_stride_);
                scratch_stride_ += plan_[i].scratch_doubles;
            }
            group_templates_.reserve(group_entries.size());
            bool all_cat = true;
            for (const auto* e : group_entries) {
                group_templates_.push_back(make_empty_like(*e->column));
                // Nullable Categorical keys keep the code path: a null is one
                // extra dense cell per column (`process_rows_cat_nullable`,
                // `process_rows_cat_multi_nullable`).
                if (!std::holds_alternative<Column<Categorical>>(*e->column)) {
                    all_cat = false;
                }
            }
            all_cat_keys_ = all_cat && !group_entries.empty();
            if (all_cat && group_entries.size() >= 2) {
                // Several Categorical keys keep the code path only while their
                // cells index densely (and in parallel,
                // `try_process_rows_cat_multi_parallel`). Past that the path's
                // fallback is a serial hash index (`multi_cat_find_or_insert`),
                // so they leave it: two non-null keys for the pair path, which
                // packs both codes into one word, three or more for the packed
                // path; both partition their discovery across workers. A
                // nullable pair keeps the code path with an explicit null
                // sentinel. Dictionary growth can move existing groups into
                // the sparse code index (PARALLELISM.md I3).
                std::vector<const Column<Categorical>*> key_cols;
                std::vector<std::uint8_t> nullable;
                for (const auto* e : group_entries) {
                    key_cols.push_back(&std::get<Column<Categorical>>(*e->column));
                    nullable.push_back(e->validity.has_value() ? 1U : 0U);
                }
                const bool nullable_pair =
                    group_entries.size() == 2 &&
                    std::ranges::any_of(nullable, [](std::uint8_t value) { return value != 0; });
                if (!nullable_pair && !cat_cell_plan(key_cols, nullable).dense_possible) {
                    all_cat = false;
                }
            }
            cat_fast_path_ = all_cat && !group_entries.empty();
            // Single-string-key fast path: avoids the generic `Key`/ScalarValue
            // variant path used by `process_rows_generic`. High-cardinality
            // `sum by user_id` (~100K distinct strings in 2M rows) was spending
            // most of its time constructing per-row ScalarValue variants and
            // hashing them; the string path uses a string_view map keyed against
            // an owned char/offset dictionary instead.
            str_fast_path_ =
                group_entries.size() == 1 &&
                std::holds_alternative<Column<std::string>>(*group_entries[0]->column) &&
                !group_entries[0]->validity.has_value();
            // Single fixed-width-integer key: a direct value map, no owned Key.
            const auto int_kind_of = [](const ColumnValue& col) -> std::optional<IntKeyKind> {
                if (std::holds_alternative<Column<std::int64_t>>(col)) {
                    return IntKeyKind::Int64;
                }
                if (std::holds_alternative<Column<Date>>(col)) {
                    return IntKeyKind::Date;
                }
                if (std::holds_alternative<Column<Timestamp>>(col)) {
                    return IntKeyKind::Ts;
                }
                if (std::holds_alternative<Column<bool>>(col)) {
                    return IntKeyKind::Bool;
                }
                return std::nullopt;
            };
            // A nullable key keeps the path too: its dense array has a null
            // cell, and `process_rows_int` migrates whatever else it meets.
            if (group_entries.size() == 1) {
                if (auto kind = int_kind_of(*group_entries[0]->column)) {
                    int_fast_path_ = true;
                    int_key_kind_ = *kind;
                }
            } else if (!cat_fast_path_ && group_entries.size() == 2 &&
                       !group_entries[0]->validity.has_value() &&
                       !group_entries[1]->validity.has_value()) {
                // A Categorical joins the pair path as its code. `cat_fast_path_`
                // already owns the all-Categorical case and is dispatched first,
                // so this is reached only by a *mixed* pair — `by { symbol, day }`
                // over a Categorical and a Date, which otherwise fell to the
                // generic path and hashed the symbol as text once per row.
                const auto pair_kind_of = [&](const ColumnValue& col) -> std::optional<IntKeyKind> {
                    if (std::holds_alternative<Column<Categorical>>(col)) {
                        return IntKeyKind::Cat;
                    }
                    return int_kind_of(col);
                };
                auto ka = pair_kind_of(*group_entries[0]->column);
                auto kb = pair_kind_of(*group_entries[1]->column);
                if (ka.has_value() && kb.has_value()) {
                    pair_int_fast_path_ = true;
                    int_key_kind_ = *ka;
                    int_key_kind_b_ = *kb;
                    const auto is_32_bit = [](IntKeyKind k) {
                        return k == IntKeyKind::Cat || k == IntKeyKind::Date ||
                               k == IntKeyKind::Bool;
                    };
                    pair_packs_u64_ = is_32_bit(*ka) && is_32_bit(*kb);
                }
            } else if (group_entries.size() >= 3) {
                // Three or more keys had no fast path at all: the branches above
                // only recognise one key or two, so everything wider fell to
                // `process_rows_generic`, which hashes a KeyCol tuple per row
                // and hashes a Categorical as TEXT while doing it. If the whole
                // key packs into a flat integer, `process_rows_packed` replaces
                // that with one hash of a POD — and, because a packed key is
                // something `try_discover_partitioned` can carry, threads the
                // discovery too.
                //
                // Only the shape is probed here; the real plan is rebuilt per
                // chunk, since a Categorical's remap is only valid for its own
                // chunk. Cells are sized from the data (the first chunk fixes
                // the layout), which is what lets three Int64 keys plus three
                // Categoricals pack at all; a chunk that outgrows the layout
                // migrates to the generic path below.
                encoder_.size_cells_from_data = true;
                //
                // Not when `cat_fast_path_` already owns the shape (three or
                // more Categoricals). It dispatches first, so the packed flag
                // only mattered once a later chunk's null migrated the
                // Categorical path -- and then, still set, it sent that chunk
                // to the packed path, which cannot hold a null key and failed
                // the query with "gained nulls across chunks".
                packed_fast_path_ =
                    !cat_fast_path_ && (encoder_.size_cells_from_data
                                            ? PackedKeyEncoder::packable_shape(group_entries)
                                            : encoder_.build_packed_key(group_entries).has_value());
            }
            initialized_ = true;
        } else {
            for (std::size_t i = 0; i < n_aggs_; ++i) {
                if (plan_[i].func == ir::AggFunc::Count) {
                    continue;
                }
                const ExprType kind = expr_type_for_column(*agg_entries[i]->column);
                if (kind != plan_[i].kind) {
                    return "HashAggregateState: aggregate column type changed across chunks";
                }
            }
            for (std::size_t i = 0; i < group_entries.size(); ++i) {
                if (group_entries[i]->column->index() != group_templates_[i].index()) {
                    return "HashAggregateState: group-by column type changed across chunks";
                }
            }
        }
        return std::nullopt;
    }

    auto discover_chunk(const Chunk& chunk) -> std::optional<std::string> {
        discovery_transfer_ = {};
        // Counted here, once per chunk, because the partition gate below asks
        // how much input this OPERATOR has — a question the per-call row count
        // stopped answering the moment sources began arriving in pieces.
        rows_offered_ += chunk.rows();
        std::vector<const ColumnEntry*> group_entries;
        std::vector<const ColumnEntry*> agg_entries;
        if (auto err = prepare_chunk(chunk, group_entries, agg_entries)) {
            return err;
        }
        settle_coded_categoricals(agg_entries);
        if (scan_sink_ != nullptr && !scan_sink_decided_) {
            scan_sink_decided_ = true;
            scan_sink_active_ = on_worker_partial_path();
            // The pair path's merge reads its keys from the emitted chunk, so
            // they must arrive over the shared dictionary.
            if (scan_sink_active_ && !on_pair_worker_path()) {
                scan_sink_->defer_translation(untranslatable_key_columns());
            }
        }

        const std::size_t rows = chunk.rows();

        // Global aggregate (`select { … }` with no `by`). Every row belongs to
        // group 0, so the generic path below was running a hash probe per row
        // against an EMPTY key just to rediscover that. Accumulate straight
        // into the single group, and — since the groups are independent of row
        // order — fan the row range out across workers.
        if (group_entries.empty()) {
            auto error = process_rows_ungrouped(agg_entries, rows);
            if (!error.has_value()) {
                publish_fused_accumulation();
            }
            return error;
        }
        // A later chunk can introduce nulls without changing the schema.
        // Categorical and single-int discovery handle this within their own
        // paths; data-sized packed keys check whether the new nulls fit.
        if ((str_fast_path_ || pair_int_fast_path_) &&
            std::ranges::any_of(group_entries, [](const ColumnEntry* entry) {
                return entry->validity.has_value();
            })) {
            if (str_fast_path_) {
                migrate_str_fast_path_to_generic();
            } else if (pair_int_fast_path_ && int_key_kind_ == IntKeyKind::Cat &&
                       int_key_kind_b_ == IntKeyKind::Cat) {
                // A pair can start with bitmap-free chunks and gain nulls
                // after packed-code discovery. Adopt its gids and slots into
                // the nullable code index instead of boxing strings per row.
                if (auto error = translate_deferred_keys(); error.has_value()) {
                    return error;
                }
                multi_cat_codes_flat_.resize(n_groups_ * 2);
                for (std::size_t gid = 0; gid < n_groups_; ++gid) {
                    multi_cat_codes_flat_[gid * 2] =
                        static_cast<Column<Categorical>::code_type>(pair_order_[gid].first);
                    multi_cat_codes_flat_[(gid * 2) + 1] =
                        static_cast<Column<Categorical>::code_type>(pair_order_[gid].second);
                }
                pair_int_fast_path_ = false;
                cat_fast_path_ = true;
                multi_dense_ = false;
                // The new table uses nullable tuples and its own hasher. It
                // must seed all existing gids, even if the old table partitioned.
                partitioned_active_ = false;
                int_partitions_.clear();
            } else if (pair_int_fast_path_) {
                migrate_pair_int_fast_path_to_generic();
            }
        }
        // Only the multi-key Categorical path can merge a partial over
        // untranslated keys; every other one reads the codes.
        if (!cat_fast_path_ || group_entries.size() < 2) {
            if (auto error = translate_deferred_keys(); error.has_value()) {
                return error;
            }
        }
        if (cat_fast_path_) {
            return process_rows_cat(group_entries, agg_entries, rows);
        }
        if (str_fast_path_) {
            return process_rows_str(group_entries, agg_entries, rows);
        }
        if (int_fast_path_) {
            return process_rows_int(group_entries, agg_entries, rows);
        }
        if (pair_int_fast_path_) {
            return process_rows_int_pair(group_entries, agg_entries, rows);
        }
        if (packed_fast_path_ && rows != 0) {
            intern_string_keys(group_entries);
            auto plan = encoder_.build_packed_key(
                group_entries, packed_prep_fans_out() ? par_.discovery.worker_cap : 1,
                [&](std::size_t tasks, const auto& body) { run_packed_prep(tasks, body); });
            if (!plan.has_value() && encoder_.layout_miss()) {
                // Values outside the data-sized layout the first chunk fixed
                // (or, on the first chunk, a key wider than 256 bits even
                // sized from the data). The groups found so far keep their
                // ids; only the lookup moves.
                if (all_cat_keys_ && try_migrate_packed_to_cat_codes(group_entries)) {
                    return process_rows_cat(group_entries, agg_entries, rows);
                }
                return process_rows_generic(group_entries, agg_entries, rows,
                                            /*seed_from_packed=*/true);
            }
            if (!plan.has_value()) {
                // The shape was packable when the first chunk fixed the path,
                // so this is an unsupported mid-stream key-layout transition.
                return "HashAggregateState: group-by key column gained nulls across chunks";
            }
            if (std::ranges::any_of(plan->cols, [](const PackedKeyEncoder::PackCol& col) {
                    return col.valid != nullptr;
                })) {
                packed_nullable_key_chunks().fetch_add(1, std::memory_order_relaxed);
            }
            if (plan->width <= sizeof(std::uint64_t)) {
                return process_rows_packed(group_entries, agg_entries, plan->cols, rows, packed64_);
            }
            if (plan->width <= sizeof(PackedKeyEncoder::Packed128)) {
                return process_rows_packed(group_entries, agg_entries, plan->cols, rows,
                                           packed128_);
            }
            return process_rows_packed(group_entries, agg_entries, plan->cols, rows, packed256_);
        }
        return process_rows_generic(group_entries, agg_entries, rows);
    }

    /// Give the packed path ids for this chunk's String key columns
    /// (`PackedKeyEncoder::StrIntern`), across the Discovery node's workers
    /// when it may fan out.
    /// Whether the packed key's per-chunk preparation (`intern_string_keys`,
    /// `build_packed_key`) may spread over the Discovery node's workers.
    [[nodiscard]] auto packed_prep_fans_out() const -> bool {
        return exec_ != nullptr && !on_worker_pool_thread() &&
               par_.discovery.decline == physical::FanOutDecline::None &&
               par_.discovery.worker_cap >= 2;
    }

    /// `run(tasks, body)` for the packed key's preparation: `body(t)` for
    /// each `t < tasks`, on the workers when `packed_prep_fans_out`.
    void run_packed_prep(std::size_t tasks, const std::function<void(std::size_t)>& body) const {
        if (!packed_prep_fans_out() || tasks < 2) {
            for (std::size_t t = 0; t < tasks; ++t) {
                body(t);
            }
            return;
        }
        auto batch = process_worker_pool().submit(tasks, body);
        batch.wait();
    }

    void intern_string_keys(const std::vector<const ColumnEntry*>& group_entries) {
        const bool fan = packed_prep_fans_out();
        encoder_.intern_strings(
            group_entries, fan ? discovery_partition_count() : 1,
            fan ? par_.discovery.worker_cap : 1,
            [&](std::size_t tasks, const auto& body) { run_packed_prep(tasks, body); });
    }

    /// The group of the empty String key, added if there is none yet.
    auto empty_string_gid() -> std::uint32_t {
        const auto [it, added] = str_index_.emplace(std::string_view{}, n_groups_);
        if (added) {
            str_order_.emplace_back();
            ++n_groups_;
            size_group_arrays();
        }
        return static_cast<std::uint32_t>(it->second);
    }

    auto process_rows_str(const std::vector<const ColumnEntry*>& group_entries,
                          const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows)
        -> std::optional<std::string> {
        const auto& col = std::get<Column<std::string>>(*group_entries[0]->column);
        const char* src_chars = col.chars_data();
        const std::uint32_t* src_off = col.offsets_data();

        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();

        // High-cardinality string keys are where this path pays: discovery is
        // the serial half, and a string group-by has nothing else to hide it
        // behind. Probing with a view keeps the owning copy per GROUP, as the
        // serial loop below does.
        const auto key_at = [&](std::size_t row) -> std::string_view {
            return std::string_view{src_chars + src_off[row], src_off[row + 1] - src_off[row]};
        };
        if (try_discover_partitioned<std::string_view, StrViewHash, StrViewEq>(
                key_at, rows, gids, str_partitions_, [&](std::size_t n) { str_order_.resize(n); },
                [&](std::string_view key, std::uint32_t gid, std::size_t) {
                    // A view of the partition's arena, which lives as long as
                    // this operator.
                    str_order_[gid] = key;
                },
                discovery_policy().radix_min_rows,
                [&](std::uint32_t gid) -> std::string_view { return str_order_[gid]; })) {
            publish_discovered(agg_entries, rows);
            return std::nullopt;
        }

        // Run-length shortcut: sorted or chunked CSV often has adjacent
        // repeats; skip the hash lookup when the key matches the previous row.
        std::string_view prev_key;
        std::uint32_t prev_gid = std::numeric_limits<std::uint32_t>::max();
        if (rows != 0 && key_at(0).empty()) {
            // An empty first key equals the initial `prev_key`, so its group has to
            // be there. Done here, as a check in the loop costs 25% on short keys.
            prev_gid = empty_string_gid();
        }
        for (std::size_t row = 0; row < rows; ++row) {
            const std::string_view key{src_chars + src_off[row], src_off[row + 1] - src_off[row]};
            std::uint32_t gid{};
            if (key == prev_key) {
                gid = prev_gid;
            } else {
                // Probed with a view of the row; a novel key's bytes are
                // copied once, into `str_arena_`.
                const auto it = str_index_.find(key);
                if (it == str_index_.end()) {
                    gid = static_cast<std::uint32_t>(n_groups_);
                    const std::string_view owned = str_arena_.intern(key);
                    str_index_.emplace(owned, gid);
                    str_order_.push_back(owned);
                    ++n_groups_;
                    size_group_arrays();
                } else {
                    gid = static_cast<std::uint32_t>(it->second);
                }
                prev_key = key;
                prev_gid = gid;
            }
            gids[row] = gid;
        }

        publish_discovered(agg_entries, rows);
        return std::nullopt;
    }

    // Single fixed-width-integer key: probe a value -> gid map directly, the way
    // process_rows_str does for strings. Date/Timestamp are read as their raw
    // integer (days / nanos), which is order- and equality-faithful.
    auto process_rows_int(const std::vector<const ColumnEntry*>& group_entries,
                          const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows)
        -> std::optional<std::string> {
        const ColumnValue& key_col = *group_entries[0]->column;
        // The key's reader is chosen once, so each path below is compiled for
        // one reader: a per-row switch on the key kind plus IntegerView's
        // per-row width test cost h2o's one-core `by id4` ~4%.
        const auto run = [&](const auto& key_at) -> std::optional<std::string> {
            // A key whose values span few cells next to the rows (`by id4` over
            // 100 ids) is indexed like a Categorical code, `key - min`: no hash,
            // and the morsel partials fan out even when the input is one chunk.
            const std::optional<ValidityBitmap>& key_validity = group_entries[0]->validity;
            const ValidityBitmap* key_valid = key_validity.has_value() ? &*key_validity : nullptr;
            if (try_process_rows_int_dense(key_at, key_valid, agg_entries, rows)) {
                return std::nullopt;
            }
            // Every path below reads raw values, so a null row -- or a null group
            // the dense path already made -- moves the groups to the generic path.
            if (key_valid != nullptr || int_null_gid_ != kNoGid) {
                migrate_int_fast_path_to_generic();
                return process_rows_generic(group_entries, agg_entries, rows);
            }

            // The q18 shape (one Int64 key and one Int64 or Double sum) is a streaming sink,
            // not a sequence of per-chunk fork/join pipelines. Each chunk becomes
            // one independent hot-table task; the caller immediately pulls the
            // next chunk, and all tasks join once at end-of-stream. Besides removing
            // the three barriers per chunk, this keeps the common clustered key in
            // a 4096-slot cache-resident reduction and sends only cold/pre-aggregated
            // records to the persistent partition maps.
            if (try_async_hot_int_sum(group_entries[0]->column, agg_entries, rows)) {
                publish_fused_accumulation();
                return std::nullopt;
            }

            gids_buf_.resize(rows);
            auto* gids = gids_buf_.data();

            // A non-null First value is fixed at the same row that creates its
            // group. Record it during discovery and omit the later all-row scan.
            // Group-key reduction turns q10's six descriptive keys into exactly
            // this shape; scanning 229k rows once per carried field was redundant.
            if (discovery_first_eligible_.empty()) {
                discovery_first_eligible_.resize(n_aggs_, 0U);
                for (std::size_t a = 0; a < n_aggs_; ++a) {
                    discovery_first_eligible_[a] = plan_[a].func == ir::AggFunc::First ? 1U : 0U;
                }
            }
            std::vector<std::uint8_t> discovery_first(n_aggs_, 0U);
            bool has_discovery_first = false;
            for (std::size_t a = 0; a < n_aggs_; ++a) {
                if (discovery_first_eligible_[a] == 0U) {
                    continue;
                }
                if (agg_entries[a]->validity.has_value()) {
                    // A group may still be waiting for its first non-null value.
                    // Keep this field on the ordinary scan for every later chunk
                    // too, even if that later chunk has no nulls.
                    discovery_first_eligible_[a] = 0U;
                    continue;
                }
                discovery_first[a] = 1U;
                has_discovery_first = true;
            }
            const std::size_t groups_before = n_groups_;
            std::vector<std::size_t> first_rows;

            // Partition-owned accumulation, the same shape the PairIntKey path
            // above takes. It fuses discovery and the sum/count into one pass over
            // partition-local state, so the global first-occurrence numbering --
            // and with it the whole second `accumulate_gids` scan of every row --
            // is deferred to a single merge over GROUPS at emission.
            //
            // `int_order_` holds the raw key whatever `int_key_kind_` is; the emit
            // side reconstructs Date/Timestamp/Categorical from it exactly as it
            // does for the ordinary int path, so this needs no kind-specific arm.
            // A sorted chunk (TPC-H's l_orderkey) needs no hash at all: the
            // serial loop below numbers it by comparison alone, and every
            // hashed fan-out (owned, partitioned) would only add work. Numbered
            // in parallel here when it is big enough to split.
            if (try_discover_sorted<std::int64_t>(
                    key_at, rows, gids, has_discovery_first ? &first_rows : nullptr,
                    sorted_int_declined_, int_index_deferred_, int_serial_groups_, int_max_key_,
                    [&](std::size_t n) { int_order_.resize(n); },
                    [&](std::uint32_t gid, std::int64_t key) { int_order_[gid] = key; })) {
                if (has_discovery_first) {
                    seed_discovery_first(groups_before, first_rows, agg_entries, discovery_first);
                }
                publish_discovered(agg_entries, rows,
                                   has_discovery_first ? &discovery_first : nullptr,
                                   /*gids_ascending=*/true);
                return std::nullopt;
            }

            if (try_owned<std::int64_t, robin_hood::hash<std::int64_t>>(
                    key_at, rows, gids, agg_entries, owned_int_partitions_,
                    discovery_policy().int_owned_min_rows)) {
                publish_fused_accumulation();
                return std::nullopt;
            }

            // While every group so far was numbered in increasing key order
            // (the deferred index still holds), a chunk too small for the
            // sorted numbering goes to the serial loop, which continues it by
            // comparison. Starting the radix path late would first seed every
            // group so far into its partitions, on this thread: lineitem's
            // 20k-row last chunk after 15M sorted l_orderkey groups took 1.4 s.
            const bool sorted_so_far = int_index_deferred_ && n_groups_ > 0 &&
                                       n_groups_ == int_serial_groups_ && !sorted_int_declined_;
            if (!sorted_so_far &&
                try_discover_partitioned<std::int64_t, robin_hood::hash<std::int64_t>>(
                    key_at, rows, gids, int_partitions_,
                    [&](std::size_t n) {
                        int_order_.resize(n);
                        if (has_discovery_first) {
                            first_rows.resize(n - groups_before);
                        }
                    },
                    [&](std::int64_t key, std::uint32_t gid, std::size_t row) {
                        int_order_[gid] = key;
                        if (has_discovery_first) {
                            first_rows[gid - groups_before] = row;
                        }
                    },
                    discovery_policy().radix_min_rows,
                    [&](std::uint32_t gid) { return int_order_[gid]; })) {
                if (has_discovery_first) {
                    seed_discovery_first(groups_before, first_rows, agg_entries, discovery_first);
                }
                publish_discovered(agg_entries, rows,
                                   has_discovery_first ? &discovery_first : nullptr);
                return std::nullopt;
            }

            // Build the deferred index from the groups numbered so far: the serial
            // loop is about to probe it.
            const auto materialize_int_index = [&] {
                deferred_int_index_builds().fetch_add(1, std::memory_order_relaxed);
                int_index_.reserve(n_groups_);
                for (std::size_t g = 0; g < n_groups_; ++g) {
                    int_index_.emplace(int_order_[g], static_cast<std::uint32_t>(g));
                }
                int_index_deferred_ = false;
            };
            if (int_index_deferred_ && n_groups_ != int_serial_groups_) {
                materialize_int_index();
            }

            // Run-length shortcut, as in the string path: sorted/chunked input often
            // repeats the key, so skip the map lookup when it matches the last row.
            std::int64_t prev_key = 0;
            std::uint32_t prev_gid = std::numeric_limits<std::uint32_t>::max();
            bool have_prev = false;
            for (std::size_t row = 0; row < rows; ++row) {
                const std::int64_t key = key_at(row);
                std::uint32_t gid{};
                if (have_prev && key == prev_key) {
                    gid = prev_gid;
                } else if (int_index_deferred_ && n_groups_ != 0 && key == int_max_key_) {
                    // The previous CHUNK's last group, continued across the
                    // boundary: `prev_key` starts over with each chunk, but while
                    // deferred every group was numbered in increasing key order,
                    // so the largest key is the newest group. Without this, one
                    // l_orderkey split between two streamed chunks built the
                    // whole index and hashed every later row (q18 at one core:
                    // discovery 1.85 s streamed vs 0.44 s materialized).
                    gid = static_cast<std::uint32_t>(n_groups_ - 1);
                    prev_key = key;
                    prev_gid = gid;
                    have_prev = true;
                } else if (int_index_deferred_ && (n_groups_ == 0 || key > int_max_key_)) {
                    // Above every key seen, so new; see `int_index_deferred_`.
                    gid = static_cast<std::uint32_t>(n_groups_);
                    int_order_.push_back(key);
                    int_max_key_ = key;
                    ++n_groups_;
                    ++int_serial_groups_;
                    size_group_arrays();
                    if (has_discovery_first) {
                        first_rows.push_back(row);
                    }
                    prev_key = key;
                    prev_gid = gid;
                    have_prev = true;
                } else {
                    if (int_index_deferred_) {
                        materialize_int_index();
                    }
                    const auto it = int_index_.find(key);
                    if (it == int_index_.end()) {
                        gid = static_cast<std::uint32_t>(n_groups_);
                        int_index_.emplace(key, gid);
                        int_order_.push_back(key);
                        ++n_groups_;
                        ++int_serial_groups_;
                        size_group_arrays();
                        if (has_discovery_first) {
                            first_rows.push_back(row);
                        }
                    } else {
                        gid = it->second;
                    }
                    prev_key = key;
                    prev_gid = gid;
                    have_prev = true;
                }
                gids[row] = gid;
            }

            if (has_discovery_first) {
                seed_discovery_first(groups_before, first_rows, agg_entries, discovery_first);
            }
            publish_discovered(agg_entries, rows, has_discovery_first ? &discovery_first : nullptr);
            return std::nullopt;
        };
        switch (int_key_kind_) {
            case IntKeyKind::Int64: {
                // Not with_physical_values: Clang 18 drops the member-template
                // instantiations `run` needs when reached through a second
                // generic lambda (-Wundefined-internal).
                const auto& keys = std::get<Column<std::int64_t>>(key_col);
                if (keys.is_compact_int32()) {
                    const std::int32_t* narrow = keys.compact_int32_data();
                    return run([narrow](std::size_t row) -> std::int64_t { return narrow[row]; });
                }
                const std::int64_t* wide = keys.data();
                return run([wide](std::size_t row) -> std::int64_t { return wide[row]; });
            }
            case IntKeyKind::Date: {
                const Date* dates = std::get<Column<Date>>(key_col).data();
                return run([dates](std::size_t row) -> std::int64_t { return dates[row].days; });
            }
            case IntKeyKind::Ts: {
                const Timestamp* stamps = std::get<Column<Timestamp>>(key_col).data();
                return run([stamps](std::size_t row) -> std::int64_t { return stamps[row].nanos; });
            }
            case IntKeyKind::Bool: {
                const auto* bools = &std::get<Column<bool>>(key_col);
                return run(
                    [bools](std::size_t row) -> std::int64_t { return (*bools)[row] ? 1 : 0; });
            }
            case IntKeyKind::Cat:
                break;
        }
        // A lone Categorical key never selects this path: it is
        // all-Categorical by definition, so `cat_fast_path_` claims it
        // and dispatches first. Only the pair path admits `Cat`.
        return "HashAggregateState: categorical key on the single-int path";
    }

    static constexpr std::size_t kOwnedHotSlots = 4096;
    /// Slots one owner holds in `try_accumulate_owned_ranges`, sized to sit in
    /// a core's L2.
    static constexpr std::size_t kOwnedRangeBytes = std::size_t{1} << 20;
    // Async hot-job grain and the pair first-chunk cutoff are supplied by
    // AggregateDiscoveryPolicy. The cutoff keeps large one-chunk pair inputs
    // on the radix strategy; streamed chunks can overlap owned work with input.

    struct OwnedHotRecord {
        std::int64_t key = 0;
        std::uint64_t first_row = 0;
        AggSlotCore slot;
    };

    struct OwnedHotChunk {
        std::shared_ptr<ColumnValue> key_column;
        std::shared_ptr<ColumnValue> sum_column;
        /// Shared by every job cut from the same chunk.
        std::shared_ptr<const ValidityBitmap> sum_validity;
        /// The sum's `plan_` kind: Int64 accumulates in `slot.int_value`,
        /// Double in `slot.double_value` (they share storage).
        bool sum_is_int = false;
        /// The chunk's first source row; a record's first row is
        /// `row_base + row`, with `row` indexing the chunk's columns.
        std::uint64_t row_base = 0;
        /// This job's rows of the chunk: `[begin, begin + rows)`.
        std::size_t begin = 0;
        std::size_t rows = 0;
        std::size_t part_count = 0;
        std::vector<std::vector<OwnedHotRecord>> records_by_partition;
        std::optional<std::string> error;
    };

    struct OwnedHotSlot {
        std::uint32_t tag = std::numeric_limits<std::uint32_t>::max();
        std::uint32_t last_access_tag = std::numeric_limits<std::uint32_t>::max();
        std::uint32_t record = std::numeric_limits<std::uint32_t>::max();
    };

    /// Whether a key, by its hash, is in the sample that sizes a group table:
    /// about one key in 512. Every row of a sampled key is sampled, so over a
    /// set of rows the distinct sampled hashes per sampled row estimate the
    /// share of rows that start a group (`estimate_groups`), wherever the
    /// repeats fall -- a set's first rows cannot tell that, since a key that
    /// repeats only far apart looks new in all of them. The hash is mixed
    /// first (one multiply), so a hash whose top bits carry little (an
    /// identity int hash) does not sample everything.
    [[nodiscard]] static auto group_sampled(std::uint64_t hash) noexcept -> bool {
        constexpr unsigned kGroupSampleShift = 55;
        return ((hash * 0x9e3779b97f4a7c15ULL) >> kGroupSampleShift) == 0;
    }

    /// The groups among `rows` rows, from the hashes `group_sampled` kept of
    /// them (sorted in place): distinct over sampled, times `rows`, an eighth
    /// over for the estimate's noise. Unbounded when fewer than 32 were kept.
    [[nodiscard]] static auto estimate_groups(std::vector<std::uint64_t>& sampled, std::size_t rows)
        -> std::size_t {
        constexpr std::size_t kMinGroupSamples = 32;
        if (sampled.size() < kMinGroupSamples) {
            return std::numeric_limits<std::size_t>::max();
        }
        std::ranges::sort(sampled);
        const auto distinct =
            static_cast<std::size_t>(std::ranges::unique(sampled).begin() - sampled.begin());
        const std::size_t estimate = rows * distinct / sampled.size();
        return estimate + (estimate / 8);
    }

    [[nodiscard]] static auto owned_hot_hash(std::int64_t key) noexcept -> std::uint64_t {
        // robin_hood's Int64 hash preserves too much of a sequential key's bit
        // pattern for a high-bit fixed table. SplitMix's finalizer gives both
        // candidate slots and the tag independent-looking bits at tiny cost.
        auto x = static_cast<std::uint64_t>(key);
        x ^= x >> 30U;
        x *= 0xbf58476d1ce4e5b9ULL;
        x ^= x >> 27U;
        x *= 0x94d049bb133111ebULL;
        x ^= x >> 31U;
        return x;
    }

    /// The slot accumulator a `ValueT` sum lives in.
    template <typename ValueT>
    [[nodiscard]] static auto hot_sum_value(AggSlotCore& slot) noexcept -> ValueT& {
        if constexpr (std::is_same_v<ValueT, std::int64_t>) {
            return slot.int_value;
        } else {
            return slot.double_value;
        }
    }

    static void process_owned_hot_chunk(OwnedHotChunk& job) noexcept {
        if (job.sum_is_int) {
            process_owned_hot_chunk_typed<std::int64_t>(job);
        } else {
            process_owned_hot_chunk_typed<double>(job);
        }
    }

    template <typename ValueT>
    static void process_owned_hot_chunk_typed(OwnedHotChunk& job) noexcept {
        try {
            const auto keys = std::get<Column<std::int64_t>>(*job.key_column).integer_view();
            const auto values = value_reader(std::get<Column<ValueT>>(*job.sum_column));
            const ValidityBitmap* validity = job.sum_validity.get();
            constexpr std::uint32_t kEmpty = std::numeric_limits<std::uint32_t>::max();
            constexpr unsigned kShift = 64U - 12U;
            constexpr std::uint64_t kH2Mult = 0xf1357aea2e62a9c5ULL;

            std::array<OwnedHotSlot, kOwnedHotSlots> table{};
            std::vector<OwnedHotRecord> records;
            records.reserve(std::max<std::size_t>(kOwnedHotSlots, job.rows / 3));
            std::size_t filled = 0;
            std::uint64_t prng = 0;
            std::int64_t last_key = 0;
            std::uint32_t last_record = kEmpty;
            bool have_last = false;

            const auto append_record = [&](std::size_t row) -> std::uint32_t {
                const auto index = static_cast<std::uint32_t>(records.size());
                OwnedHotRecord record;
                record.key = keys[row];
                record.first_row = job.row_base + row;
                if (validity == nullptr || (*validity)[row]) {
                    hot_sum_value<ValueT>(record.slot) = values[row];
                    record.slot.mark_present();
                }
                records.push_back(record);
                return index;
            };
            const auto update_record = [&](std::uint32_t record, std::size_t row) {
                if (validity == nullptr || (*validity)[row]) {
                    auto& slot = records[record].slot;
                    hot_sum_value<ValueT>(slot) += values[row];
                    slot.mark_present();
                }
            };

            for (std::size_t row = job.begin; row < job.begin + job.rows; ++row) {
                const std::int64_t key = keys[row];
                // HashKeys in Polars computes hashes as a column kernel before
                // probing. Here keys arrive as raw Int64s, and q18's useful
                // locality is specifically runs of the same key. Retain the
                // most recent hot/cold record so the other rows in a run avoid
                // both the SplitMix hash and the two fixed-table probes.
                if (have_last && key == last_key) {
                    update_record(last_record, row);
                    continue;
                }
                const std::uint64_t hash = owned_hot_hash(key);
                const auto tag = static_cast<std::uint32_t>(hash);
                const auto h1 = static_cast<std::size_t>(hash >> kShift);
                const auto h2 = static_cast<std::size_t>((hash * kH2Mult) >> kShift);
                auto& s1 = table[h1];
                auto& s2 = table[h2];

                if (s1.tag == tag && s1.record != kEmpty && records[s1.record].key == key) {
                    s1.last_access_tag = tag;
                    update_record(s1.record, row);
                    last_key = key;
                    last_record = s1.record;
                    have_last = true;
                    continue;
                }
                if (s2.tag == tag && s2.record != kEmpty && records[s2.record].key == key) {
                    s2.last_access_tag = tag;
                    update_record(s2.record, row);
                    last_key = key;
                    last_record = s2.record;
                    have_last = true;
                    continue;
                }

                if (filled < kOwnedHotSlots) {
                    OwnedHotSlot* empty = s1.record == kEmpty ? &s1 : nullptr;
                    if (empty == nullptr && s2.record == kEmpty) {
                        empty = &s2;
                    }
                    if (empty != nullptr) {
                        empty->tag = tag;
                        empty->last_access_tag = tag;
                        empty->record = append_record(row);
                        last_key = key;
                        last_record = empty->record;
                        have_last = true;
                        ++filled;
                        continue;
                    }
                }

                // Polars' second chance: a miss first marks one candidate as
                // recently considered and stays cold. Seeing the same tag
                // again earns admission, evicting that candidate's mapping;
                // its record already contains the complete pre-aggregate.
                OwnedHotSlot& chosen = (prng >> 63U) != 0 ? s1 : s2;
                prng += hash;
                if (chosen.last_access_tag == tag) {
                    chosen.tag = tag;
                    chosen.last_access_tag = tag;
                    chosen.record = append_record(row);
                    last_record = chosen.record;
                } else {
                    chosen.last_access_tag = tag;
                    last_record = append_record(row);
                }
                last_key = key;
                have_last = true;
            }

            // Records were appended at their first source row and only updated
            // in place, so this stable routing preserves global first-seen
            // order without a histogram/scatter phase or a sort.
            job.records_by_partition.resize(job.part_count);
            std::vector<std::size_t> counts(job.part_count, 0);
            const robin_hood::hash<std::int64_t> partition_hash;
            const std::size_t mask = job.part_count - 1;
            for (const auto& record : records) {
                ++counts[partition_hash(record.key) & mask];
            }
            for (std::size_t p = 0; p < job.part_count; ++p) {
                job.records_by_partition[p].reserve(counts[p]);
            }
            for (const auto& record : records) {
                const std::size_t p = partition_hash(record.key) & mask;
                job.records_by_partition[p].push_back(record);
            }

            // Release decoded buffers as soon as this task is done. The job's
            // compact pre-aggregates remain until the one final cold merge.
            job.key_column.reset();
            job.sum_column.reset();
            job.sum_validity.reset();
        } catch (const std::exception& error) {
            job.error = "async hot aggregate: " + std::string(error.what());
        } catch (...) {
            job.error = "async hot aggregate: non-standard worker exception";
        }
    }

    auto try_async_hot_int_sum(const std::shared_ptr<ColumnValue>& key_column,
                               const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows)
        -> bool {
        if (!owned_async_hot_mode_) {
            if (n_groups_ > 0 || partitioned_active_ || owned_mode_ || n_aggs_ != 1 ||
                plan_[0].func != ir::AggFunc::Sum ||
                (plan_[0].kind != ExprType::Double && plan_[0].kind != ExprType::Int) ||
                int_key_kind_ != IntKeyKind::Int64 || scratch_stride_ != 0 || exec_ == nullptr ||
                on_worker_pool_thread() ||
                std::max(rows_offered_, rows) < discovery_policy().int_owned_min_rows) {
                return false;
            }
            // As `try_owned`: fan-out permission and the worker cap are the
            // plan's Discovery node (src/runtime/PARALLELISM.md);
            // The integer-owned floor remains this specialization's admission gate.
            if (par_.discovery.decline != physical::FanOutDecline::None ||
                par_.discovery.worker_cap < 2) {
                return false;
            }
            auto& pool = process_worker_pool();
            const std::size_t workers = par_.discovery.worker_cap;
            owned_async_part_count_ = 1;
            while (owned_async_part_count_ * 2 <= workers) {
                owned_async_part_count_ *= 2;
            }
            owned_int_partitions_.resize(owned_async_part_count_);
            // Jobs are submitted one per chunk (or hot-job grain) with no
            // barrier, so the cap must bound active jobs too, not only the
            // partition count: the pool is sized for decode and can be larger
            // than this query's compute budget (PARALLELISM.md I9).
            owned_async_group_.emplace(pool.task_group(workers));
            owned_async_hot_mode_ = true;
            owned_mode_ = true;
            note_partition_fanout();
        }

        const ColumnEntry& agg0 = *agg_entries[0];
        std::shared_ptr<const ValidityBitmap> sum_validity;
        if (agg0.validity.has_value()) {
            sum_validity = std::make_shared<const ValidityBitmap>(*agg0.validity);
        }
        // Engaged since the block above either emplaced it or `owned_async_hot_mode_`
        // was already set (the two only ever change together).
        if (!owned_async_group_.has_value()) {
            invariant_violation("async hot aggregate: task group missing while accepting chunks");
        }
        // Split the chunk by the policy's async hot-job grain, in row order. Jobs
        // run concurrently, so a source that arrives as ONE big chunk (a whole decode: the REPL's
        // statement path, an in-memory table, a single-row-group file) spreads over the pool the
        // way a streamed scan's per-row-group chunks do, instead of running on one worker while the
        // rest wait. Each job keeps its own run shortcut, and the cold merge already joins a run
        // split across consecutive jobs. A streamed chunk (about one row group) stays one job.
        const std::size_t jobs = rows / discovery_policy().async_hot_job_rows >= 2
                                     ? rows / discovery_policy().async_hot_job_rows
                                     : 1;
        for (std::size_t j = 0; j < jobs; ++j) {
            const std::size_t begin = rows * j / jobs;
            const std::size_t end = rows * (j + 1) / jobs;
            auto job = std::make_unique<OwnedHotChunk>();
            job->key_column = key_column;
            job->sum_column = agg0.column;
            job->sum_validity = sum_validity;
            job->sum_is_int = plan_[0].kind == ExprType::Int;
            job->row_base = owned_rows_seen_;
            job->begin = begin;
            job->rows = end - begin;
            job->part_count = owned_async_part_count_;
            auto* const raw_job = job.get();
            owned_async_jobs_.push_back(std::move(job));
            owned_async_group_->submit([raw_job] { process_owned_hot_chunk(*raw_job); });
        }
        owned_rows_seen_ += rows;
        return true;
    }

    struct PairIntKey {
        std::uint64_t first = 0;
        std::uint64_t second = 0;

        [[nodiscard]] friend auto operator==(const PairIntKey&, const PairIntKey&)
            -> bool = default;
    };
    struct PairIntKeyHash {
        auto operator()(const PairIntKey& key) const noexcept -> std::size_t {
            std::uint64_t h = key.first * 0x9e3779b97f4a7c15ULL;
            h ^= key.second + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
            return static_cast<std::size_t>(h);
        }
    };

    // q20's composite key has essentially no short-range reuse, so the Int64
    // hot table above only adds probes.  Keep its records directly instead:
    // one task per input chunk routes compact (key, value, first-row) records
    // to their final owner.  At end-of-stream every owner knows its complete
    // input cardinality upper bound and can build its map once, rather than
    // repeatedly growing it behind each chunk-local histogram/scatter barrier.
    struct OwnedPairRecord {
        PairIntKey key;
        std::uint64_t first_row = 0;
        AggSlotCore slot;
    };

    struct OwnedPairChunk {
        std::shared_ptr<ColumnValue> first_column;
        std::shared_ptr<ColumnValue> second_column;
        std::shared_ptr<ColumnValue> sum_column;
        std::optional<ValidityBitmap> sum_validity;
        /// As `OwnedHotChunk::sum_is_int`.
        bool sum_is_int = false;
        std::uint64_t row_base = 0;
        std::size_t rows = 0;
        std::size_t part_count = 0;
        std::vector<std::vector<OwnedPairRecord>> records_by_partition;
        /// Per partition, the hashes of the records of sampled keys
        /// (`group_sampled`), which size the final tables.
        std::vector<std::vector<std::uint64_t>> sampled_by_partition;
        std::optional<std::string> error;
    };

    static void process_owned_pair_chunk(OwnedPairChunk& job) noexcept {
        if (job.sum_is_int) {
            process_owned_pair_chunk_typed<std::int64_t>(job);
        } else {
            process_owned_pair_chunk_typed<double>(job);
        }
    }

    template <typename ValueT>
    static void process_owned_pair_chunk_typed(OwnedPairChunk& job) noexcept {
        try {
            const auto first = std::get<Column<std::int64_t>>(*job.first_column).integer_view();
            const auto second = std::get<Column<std::int64_t>>(*job.second_column).integer_view();
            const auto values = value_reader(std::get<Column<ValueT>>(*job.sum_column));
            const ValidityBitmap* validity =
                job.sum_validity.has_value() ? &*job.sum_validity : nullptr;
            const PairIntKeyHash hasher;
            const std::size_t mask = job.part_count - 1;

            job.records_by_partition.resize(job.part_count);
            job.sampled_by_partition.resize(job.part_count);
            // The first pass is deliberately only a count.  It lets each
            // vector make one allocation, while the following source-order
            // append preserves per-partition first-occurrence order.
            std::vector<std::size_t> counts(job.part_count, 0);
            for (std::size_t row = 0; row < job.rows; ++row) {
                const PairIntKey key{.first = static_cast<std::uint64_t>(first[row]),
                                     .second = static_cast<std::uint64_t>(second[row])};
                ++counts[hasher(key) & mask];
            }
            for (std::size_t p = 0; p < job.part_count; ++p) {
                job.records_by_partition[p].reserve(counts[p]);
            }
            for (std::size_t row = 0; row < job.rows; ++row) {
                OwnedPairRecord record;
                record.key = {.first = static_cast<std::uint64_t>(first[row]),
                              .second = static_cast<std::uint64_t>(second[row])};
                record.first_row = job.row_base + row;
                if (validity == nullptr || (*validity)[row]) {
                    hot_sum_value<ValueT>(record.slot) = values[row];
                    record.slot.mark_present();
                }
                const auto hash = static_cast<std::uint64_t>(hasher(record.key));
                job.records_by_partition[hash & mask].push_back(record);
                if (group_sampled(hash)) [[unlikely]] {
                    job.sampled_by_partition[hash & mask].push_back(hash);
                }
            }
            job.first_column.reset();
            job.second_column.reset();
            job.sum_column.reset();
            job.sum_validity.reset();
        } catch (const std::exception& error) {
            job.error = "async pair aggregate: " + std::string(error.what());
        } catch (...) {
            job.error = "async pair aggregate: non-standard worker exception";
        }
    }

    auto try_async_pair_sum(const std::vector<const ColumnEntry*>& group_entries,
                            const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows)
        -> bool {
        if (!owned_async_pair_mode_) {
            if (n_groups_ > 0 || partitioned_active_ || owned_mode_ || n_aggs_ != 1 ||
                plan_[0].func != ir::AggFunc::Sum ||
                (plan_[0].kind != ExprType::Double && plan_[0].kind != ExprType::Int) ||
                pair_packs_u64_ || scratch_stride_ != 0 || exec_ == nullptr ||
                on_worker_pool_thread() ||
                std::max(rows_offered_, rows) < discovery_policy().pair_owned_min_rows ||
                rows >= discovery_policy().pair_owned_max_first_chunk_rows ||
                group_entries.size() != 2 ||
                !std::holds_alternative<Column<std::int64_t>>(*group_entries[0]->column) ||
                !std::holds_alternative<Column<std::int64_t>>(*group_entries[1]->column) ||
                par_.discovery.decline != physical::FanOutDecline::None ||
                par_.discovery.worker_cap < 2) {
                return false;
            }
            auto& pool = process_worker_pool();
            const std::size_t workers = par_.discovery.worker_cap;
            owned_async_pair_part_count_ = 1;
            while (owned_async_pair_part_count_ * 2 <= workers) {
                owned_async_pair_part_count_ *= 2;
            }
            owned_pair_partitions_.resize(owned_async_pair_part_count_);
            // As the async hot sum: bound active jobs by the cap (I9).
            owned_async_pair_group_.emplace(pool.task_group(workers));
            owned_async_pair_mode_ = true;
            owned_mode_ = true;
            note_partition_fanout();
        }

        const ColumnEntry& agg0 = *agg_entries[0];
        auto job = std::make_unique<OwnedPairChunk>();
        job->first_column = group_entries[0]->column;
        job->second_column = group_entries[1]->column;
        job->sum_column = agg0.column;
        if (agg0.validity.has_value()) {
            job->sum_validity = *agg0.validity;
        }
        job->sum_is_int = plan_[0].kind == ExprType::Int;
        job->row_base = owned_rows_seen_;
        job->rows = rows;
        job->part_count = owned_async_pair_part_count_;
        auto* const raw_job = job.get();
        owned_async_pair_jobs_.push_back(std::move(job));
        if (!owned_async_pair_group_.has_value()) {
            invariant_violation("async pair aggregate: task group missing while accepting chunks");
        }
        owned_async_pair_group_->submit([raw_job] { process_owned_pair_chunk(*raw_job); });
        owned_rows_seen_ += rows;
        return true;
    }

    // Owned integer and pair floors remain separate policy entries even though
    // their current defaults match: their break-even workloads differ.

    /// Production PairIntKey ownership path (TPC-H q20's
    /// `by { l_partkey, l_suppkey }` is the motivating shape; validated
    /// there at -16.5%, 8/8 paired wins, 8 cores, vs. a q18/Int64 prototype
    /// that measured only -7.6%, was never promoted, and has since been
    /// removed). Deliberately narrow:
    ///
    /// - Exactly one aggregate, Sum(Double) or Count. q18 and q20 both only
    ///   ever exercise one, so nothing measures whether row-wise fusion beats
    ///   partition-outer/aggregate-outer accumulation once a query carries
    ///   several -- widen only after that shape is actually benchmarked.
    /// - Row-wise fusion only: with exactly one aggregate a second full row
    ///   scan can only add cost, never locality it does not already have.
    /// - No env-var mode selector or kill switch: this runs whenever
    ///   eligible, the same way `try_discover_partitioned` does.
    template <typename Key, typename Hash, typename KeyAt, typename Partitions>
    auto try_owned(const KeyAt& key_at, std::size_t rows, std::uint32_t* gids,
                   const std::vector<const ColumnEntry*>& agg_entries, Partitions& partitions,
                   std::size_t min_rows) -> bool {
        if (!owned_mode_) {
            if (n_groups_ > 0 || partitioned_active_) {
                return false;
            }
            if (n_aggs_ != 1) {
                return false;
            }
            if (plan_[0].func != ir::AggFunc::Sum && plan_[0].func != ir::AggFunc::Count) {
                return false;
            }
            if (plan_[0].func == ir::AggFunc::Sum && plan_[0].kind != ExprType::Double) {
                return false;
            }
            if (scratch_stride_ != 0) {
                return false;
            }
            if (exec_ == nullptr || on_worker_pool_thread()) {
                return false;
            }
            // Fan-out permission and the worker cap are the plan's
            // (src/runtime/PARALLELISM.md); `decline != None` folds in
            // `!exec_->can_fan_out()`. `min_rows` stays here: it is the owned
            // strategy's own "is the specialization worth it" gate, lower than
            // Discovery's radix floor, and an operator-resolved choice like
            // the join's build orientation.
            if (par_.discovery.decline != physical::FanOutDecline::None ||
                par_.discovery.worker_cap < 2) {
                return false;
            }
            if (std::max(rows_offered_, rows) < min_rows) {
                return false;
            }
        }

        auto& pool = process_worker_pool();
        const std::size_t workers = par_.discovery.worker_cap;
        std::size_t part_count = 1;
        while (part_count * 2 <= workers) {
            part_count *= 2;
        }
        const std::uint64_t part_mask = part_count - 1;
        if (partitions.size() < part_count) {
            partitions.resize(part_count);
        }
        note_partition_fanout();

        // A clustered count key should not pay the partition/scatter/hash
        // pipeline once per ROW. Compress contiguous equal-key runs first and
        // carry their lengths as count weights. This is exact for arbitrary
        // input order: non-contiguous runs still meet in the exact hash
        // fallback, while sorted inputs such as TPC-H lineitem reduce the
        // expensive part of the pipeline by roughly their mean run length.
        // Sample before committing because all-unique keys would only add two
        // equality passes and retain the original item count.
        // NOLINTNEXTLINE(misc-const-correctness) -- mutated in the int64 instantiation below
        [[maybe_unused]] bool compress_runs = false;
        if constexpr (std::is_same_v<Key, std::int64_t>) {
            compress_runs = owned_ordered_run_mode_;
            if (!compress_runs && !owned_mode_ && plan_[0].func == ir::AggFunc::Count &&
                rows >= 64) {
                const std::size_t sampled = std::min<std::size_t>(rows, 8192);
                std::size_t repeats = 0;
                Key previous = key_at(0);
                for (std::size_t row = 1; row < sampled; ++row) {
                    const Key key = key_at(row);
                    repeats += key == previous ? 1 : 0;
                    previous = key;
                }
                compress_runs = repeats * 2 >= sampled - 1;
            }
        }

        const std::size_t source_ranges = workers;
        const std::size_t source_grain = (rows + source_ranges - 1) / source_ranges;

        // Run compression only ever engages for a clustered single-Int64 Count
        // (the `if constexpr` above is the only writer of `compress_runs`).
        // Two parallel passes, no scratch: pass 1 counts runs per range so the
        // per-range output offsets are contiguous, pass 2 emits (key, length)
        // straight into `owned_ordered_run_{keys,counts}_`. A third pass to
        // dereference anchor rows -- and the `owned_run_rows_/_lengths_` arrays
        // it read -- used to sit between them; folding it into pass 2 drops one
        // pool barrier per chunk, which is q21's `count() by l_orderkey` hot
        // path (~23 chunks, this was 3 barriers each).
        if constexpr (std::is_same_v<Key, std::int64_t>) {
            if (compress_runs) {
                std::vector<std::size_t> run_offsets(source_ranges + 1, 0);
                {
                    auto batch = pool.submit(source_ranges, [&](std::size_t r) {
                        const std::size_t begin = r * source_grain;
                        const std::size_t end = std::min(rows, begin + source_grain);
                        if (begin >= end) {
                            return;
                        }
                        std::size_t runs = 1;
                        Key previous = key_at(begin);
                        for (std::size_t row = begin + 1; row < end; ++row) {
                            const Key key = key_at(row);
                            runs += key == previous ? 0 : 1;
                            previous = key;
                        }
                        run_offsets[r + 1] = runs;
                    });
                    batch.wait();
                }
                for (std::size_t r = 0; r < source_ranges; ++r) {
                    run_offsets[r + 1] += run_offsets[r];
                }
                const std::size_t items = run_offsets.back();
                const std::size_t old_runs = owned_ordered_run_keys_.size();
                owned_ordered_run_keys_.resize(old_runs + items);
                owned_ordered_run_counts_.resize(old_runs + items);
                {
                    auto batch = pool.submit(source_ranges, [&](std::size_t r) {
                        const std::size_t begin = r * source_grain;
                        const std::size_t end = std::min(rows, begin + source_grain);
                        if (begin >= end) {
                            return;
                        }
                        std::size_t out = old_runs + run_offsets[r];
                        std::size_t anchor = begin;
                        Key previous = key_at(begin);
                        for (std::size_t row = begin + 1; row < end; ++row) {
                            const Key key = key_at(row);
                            if (key != previous) {
                                owned_ordered_run_keys_[out] = previous;
                                owned_ordered_run_counts_[out] = row - anchor;
                                ++out;
                                anchor = row;
                                previous = key;
                            }
                        }
                        owned_ordered_run_keys_[out] = previous;
                        owned_ordered_run_counts_[out] = end - anchor;
                    });
                    batch.wait();
                }
                if (owned_ordered_runs_nondecreasing_) {
                    const std::size_t from = old_runs == 0 ? 1 : old_runs;
                    for (std::size_t i = from; i < old_runs + items; ++i) {
                        if (owned_ordered_run_keys_[i] < owned_ordered_run_keys_[i - 1]) {
                            owned_ordered_runs_nondecreasing_ = false;
                            break;
                        }
                    }
                }
                owned_rows_seen_ += rows;
                owned_mode_ = true;
                owned_ordered_run_mode_ = true;
                return true;
            }
        }

        const std::size_t ranges = workers;
        const std::size_t grain = (rows + ranges - 1) / ranges;
        part_of_row_.resize(rows);
        std::vector<std::size_t> counts(ranges * part_count, 0);
        {
            auto batch = pool.submit(ranges, [&](std::size_t r) {
                const std::size_t begin = r * grain;
                const std::size_t end = std::min(rows, begin + grain);
                std::size_t* row_counts = counts.data() + (r * part_count);
                Hash hasher;
                for (std::size_t row = begin; row < end; ++row) {
                    const auto part = static_cast<std::uint8_t>(hasher(key_at(row)) & part_mask);
                    part_of_row_[row] = part;
                    ++row_counts[part];
                }
            });
            batch.wait();
        }
        std::vector<std::size_t> offsets(ranges * part_count, 0);
        std::vector<std::size_t> part_begin(part_count + 1, 0);
        {
            std::size_t running = 0;
            for (std::size_t p = 0; p < part_count; ++p) {
                part_begin[p] = running;
                for (std::size_t r = 0; r < ranges; ++r) {
                    offsets[(r * part_count) + p] = running;
                    running += counts[(r * part_count) + p];
                }
            }
            part_begin[part_count] = running;
        }
        scatter_rows_.resize(rows);
        {
            auto batch = pool.submit(ranges, [&](std::size_t r) {
                const std::size_t begin = r * grain;
                const std::size_t end = std::min(rows, begin + grain);
                std::size_t* cursor = offsets.data() + (r * part_count);
                for (std::size_t row = begin; row < end; ++row) {
                    scatter_rows_[cursor[part_of_row_[row]]++] = row;
                }
            });
            batch.wait();
        }

        std::vector<const double*> sum_cols(n_aggs_, nullptr);
        std::vector<const ValidityBitmap*> sum_validity(n_aggs_, nullptr);
        std::vector<std::uint8_t> is_count(n_aggs_, 0);
        for (std::size_t a = 0; a < n_aggs_; ++a) {
            if (plan_[a].func == ir::AggFunc::Count) {
                is_count[a] = 1;
                continue;
            }
            const ColumnEntry& entry = *agg_entries[a];
            sum_cols[a] = std::get<Column<double>>(std::as_const(*entry.column)).data();
            sum_validity[a] = entry.validity.has_value() ? &*entry.validity : nullptr;
        }

        const std::uint64_t row_base = owned_rows_seen_;
        {
            std::atomic<std::size_t> cursor{0};
            auto batch = pool.submit(std::min(workers, part_count), [&](std::size_t) {
                for (std::size_t p = cursor.fetch_add(1, std::memory_order_relaxed); p < part_count;
                     p = cursor.fetch_add(1, std::memory_order_relaxed)) {
                    auto& partition = partitions[p];
                    for (std::size_t i = part_begin[p]; i < part_begin[p + 1]; ++i) {
                        const std::size_t row = scatter_rows_[i];
                        const Key key = key_at(row);
                        const auto it = partition.index.find(key);
                        std::uint32_t local{};
                        if (it == partition.index.end()) {
                            local = static_cast<std::uint32_t>(partition.keys.size());
                            partition.index.emplace(key, local);
                            partition.keys.push_back(key);
                            partition.first_rows.push_back(row_base + row);
                            partition.slots.resize((local + 1) * n_aggs_);
                        } else {
                            local = it->second;
                        }
                        gids[row] = local;
                        // n_aggs_ == 1 is enforced above -- this is a single
                        // slot update, not a loop over aggregates. Written as
                        // one, not unrolled, so a future widening to >1
                        // aggregate (once actually measured, per the
                        // class-level comment) is a small diff here.
                        AggSlotCore& slot = partition.slots[local];
                        if (is_count[0] != 0) {
                            ++slot.count;
                        } else if (sum_validity[0] == nullptr || (*sum_validity[0])[row]) {
                            slot.double_value += sum_cols[0][row];
                            slot.mark_present();
                        }
                    }
                }
            });
            batch.wait();
        }

        owned_rows_seen_ += rows;
        owned_mode_ = true;
        return true;
    }

    /// Walk every `owned_pair_partitions_` entry once, in first-occurrence
    /// order (a P-way merge over `first_rows`, run once at final emission),
    /// and populate `pair_order_`/`flat_slots_` -- the arrays
    /// `build_output_chunk`'s `pair_int_fast_path_` branch already reads.
    template <typename Partitions, typename ResizeOrder, typename StoreKey>
    void finalize_owned(Partitions& partitions, const ResizeOrder& resize_order,
                        const StoreKey& store_key) {
        if (owned_finalized_) {
            return;
        }
        owned_finalized_ = true;
        prefilter_owned_partitions(partitions);
        const std::size_t part_count = partitions.size();
        std::size_t total = 0;
        for (const auto& partition : partitions) {
            total += partition.keys.size();
        }
        n_groups_ = total;
        resize_order(total);
        AggSlotCore* fs = flat_slots_.grow_uninitialized(total * n_aggs_).data();
        if (total == 0) {
            return;
        }

        // K-way merge of the `part_count` partition group-lists by `first_rows`
        // into the output at ascending `g`. Every partition's `first_rows` is
        // strictly ascending and the values are globally unique (they are row
        // indices, and each row belongs to one partition), so this is a stable
        // merge over a total order -- byte-identical however the segments below
        // are split.
        const auto merge_segment = [&](std::vector<std::size_t> cur,
                                       const std::vector<std::size_t>& stop, std::size_t g) {
            for (;;) {
                std::size_t best = part_count;
                std::uint64_t best_row = std::numeric_limits<std::uint64_t>::max();
                for (std::size_t p = 0; p < part_count; ++p) {
                    if (cur[p] >= stop[p]) {
                        continue;
                    }
                    const std::uint64_t fr = partitions[p].first_rows[cur[p]];
                    if (fr < best_row) {
                        best_row = fr;
                        best = p;
                    }
                }
                if (best == part_count) {
                    break;
                }
                const auto& partition = partitions[best];
                const std::size_t local = cur[best];
                store_key(g, partition.keys[local]);
                for (std::size_t a = 0; a < n_aggs_; ++a) {
                    fs[(g * n_aggs_) + a] = partition.slots[(local * n_aggs_) + a];
                }
                ++cur[best];
                ++g;
            }
        };

        std::vector<std::size_t> part_end(part_count);
        for (std::size_t p = 0; p < part_count; ++p) {
            part_end[p] = partitions[p].keys.size();
        }

        // For q18's 3M groups the serial merge is ~24M comparisons plus 3M
        // slot copies -- tens of ms on the calling thread. Split the OUTPUT
        // into per-worker rank ranges via merge-path co-ranking: since every
        // `first_rows` value is unique, `sum_p lower_bound(first_rows_p, v)`
        // steps by exactly one at each value and so equals any target rank at
        // exactly one `v`. Each worker then merges the disjoint input slices
        // between two frontiers into its disjoint output slice.
        // The plan owns permission and the worker ceiling. The resolved policy
        // supplies the group floor and per-worker grain; only the observed
        // partition and group counts are derived here.
        std::size_t workers = 1;
        if (exec_ != nullptr && par_.final_ordering.decline == physical::FanOutDecline::None &&
            !on_worker_pool_thread() && part_count >= 2 &&
            total >= phase_policy().merge_min_groups) {
            workers = std::min({par_.final_ordering.worker_cap, part_count,
                                total / phase_policy().merge_groups_per_worker});
        }

        if (workers < 2) {
            merge_segment(std::vector<std::size_t>(part_count, 0), part_end, 0);
            return;
        }
        note_finalize_fanout();

        const std::uint64_t hi = owned_rows_seen_ + 1;
        const auto frontier = [&](std::size_t rank) {
            std::uint64_t lo = 0;
            std::uint64_t high = hi;
            while (lo < high) {
                const std::uint64_t mid = lo + ((high - lo) / 2);
                std::size_t sum = 0;
                for (std::size_t p = 0; p < part_count; ++p) {
                    const auto& fr = partitions[p].first_rows;
                    sum += static_cast<std::size_t>(std::lower_bound(fr.begin(), fr.end(), mid) -
                                                    fr.begin());
                }
                if (sum < rank) {
                    lo = mid + 1;
                } else {
                    high = mid;
                }
            }
            std::vector<std::size_t> off(part_count);
            for (std::size_t p = 0; p < part_count; ++p) {
                const auto& fr = partitions[p].first_rows;
                off[p] = static_cast<std::size_t>(std::lower_bound(fr.begin(), fr.end(), lo) -
                                                  fr.begin());
            }
            return off;
        };

        std::vector<std::vector<std::size_t>> bounds(workers + 1);
        bounds.front().assign(part_count, 0);
        bounds.back() = part_end;
        for (std::size_t w = 1; w < workers; ++w) {
            bounds[w] = frontier(w * total / workers);
        }

        auto batch = process_worker_pool().submit(workers, [&](std::size_t w) {
            std::size_t g = 0;
            for (std::size_t p = 0; p < part_count; ++p) {
                g += bounds[w][p];
            }
            merge_segment(bounds[w], bounds[w + 1], g);
        });
        batch.wait();
    }

    /// Dispatch the deferred merge to whichever key the owned run filled. Only
    /// one can be non-empty: the gate admits an owned run only before any group
    /// exists, so a single operator commits to one key and keeps it.
    void finalize_owned_active() {
        if (owned_async_hot_mode_) {
            finalize_owned_async_hot();
        } else if (owned_async_pair_mode_) {
            finalize_owned_async_pair();
        } else if (owned_ordered_run_mode_) {
            finalize_owned_ordered_runs();
        } else if (!owned_pair_partitions_.empty()) {
            finalize_owned(
                owned_pair_partitions_, [&](std::size_t n) { pair_order_.resize(n); },
                [&](std::size_t g, const PairIntKey& key) {
                    pair_order_[g] = {static_cast<std::int64_t>(key.first),
                                      static_cast<std::int64_t>(key.second)};
                });
        } else if (!owned_int_partitions_.empty()) {
            finalize_owned(
                owned_int_partitions_, [&](std::size_t n) { int_order_.resize(n); },
                [&](std::size_t g, std::int64_t key) { int_order_[g] = key; });
        }
    }

    /// Join the streaming hot-table tasks once, then let one worker own each
    /// cold partition for its complete lifetime. There is no chunk-local
    /// histogram, scatter, or accumulate barrier: chunks only publish tasks;
    /// the two synchronization points here are whole-stream hot completion and
    /// whole-stream cold completion.
    void finalize_owned_async_hot() {
        if (owned_finalized_) {
            return;
        }
        owned_finalized_ = true;
        if (!owned_async_group_.has_value()) {
            invariant_violation("async hot aggregate join: task group already released");
        }
        try {
            owned_async_group_->wait();
        } catch (const std::exception& error) {
            owned_async_error_ = "async hot aggregate join: " + std::string(error.what());
            return;
        } catch (...) {
            owned_async_error_ = "async hot aggregate join: non-standard worker exception";
            return;
        }
        for (const auto& job : owned_async_jobs_) {
            if (job->error.has_value()) {
                owned_async_error_ = *job->error;
                return;
            }
        }

        auto& partitions = owned_int_partitions_;
        const std::size_t part_count = owned_async_part_count_;
        if (part_count >= 2) {
            note_finalize_fanout();
        }
        try {
            auto batch = process_worker_pool().submit(part_count, [&](std::size_t p) {
                auto& partition = partitions[p];
                std::size_t records = 0;
                for (const auto& job : owned_async_jobs_) {
                    records += job->records_by_partition[p].size();
                }

                // This reserve runs concurrently per owner. Unlike the failed
                // calling-thread reserve experiment, it neither serializes the
                // partitions nor guesses from total input rows; the exact
                // pre-aggregate count is a safe upper bound on distinct keys.
                partition.keys.reserve(records);
                partition.first_rows.reserve(records);
                partition.slots.reserve(records);

                const bool sum_is_int = plan_[0].kind == ExprType::Int;
                const auto add_into = [sum_is_int](AggSlotCore& slot, const AggSlotCore& from) {
                    if (from.present()) {
                        if (sum_is_int) {
                            slot.int_value += from.int_value;
                        } else {
                            slot.double_value += from.double_value;
                        }
                        slot.mark_present();
                    }
                };

                // Clustered keys (q18's l_orderkey): records reach this owner
                // in first-row order, so while their keys never decrease, a
                // key is either the newest group's (a run split across chunk
                // jobs) or a new group, and no map is needed. That map was the
                // whole cost here: ~1.5M random inserts per owner, bound on
                // memory latency. The first key that goes backwards indexes
                // the groups so far and hands the rest to the map below, which
                // puts every record in the same group, in the same order.
                bool in_order = true;
                for (const auto& job : owned_async_jobs_) {
                    for (const auto& record : job->records_by_partition[p]) {
                        if (in_order) {
                            if (!partition.keys.empty() && record.key == partition.keys.back()) {
                                add_into(partition.slots.back(), record.slot);
                                continue;
                            }
                            if (partition.keys.empty() || record.key > partition.keys.back()) {
                                partition.keys.push_back(record.key);
                                partition.first_rows.push_back(record.first_row);
                                partition.slots.push_back(record.slot);
                                continue;
                            }
                            in_order = false;
                            partition.index.reserve(records);
                            for (std::size_t g = 0; g < partition.keys.size(); ++g) {
                                partition.index.emplace(partition.keys[g],
                                                        static_cast<std::uint32_t>(g));
                            }
                        }
                        const auto it = partition.index.find(record.key);
                        std::uint32_t local{};
                        if (it == partition.index.end()) {
                            local = static_cast<std::uint32_t>(partition.keys.size());
                            partition.index.emplace(record.key, local);
                            partition.keys.push_back(record.key);
                            partition.first_rows.push_back(record.first_row);
                            partition.slots.push_back(record.slot);
                        } else {
                            local = it->second;
                            add_into(partition.slots[local], record.slot);
                        }
                    }
                }
            });
            batch.wait();
        } catch (const std::exception& error) {
            owned_async_error_ = "async cold aggregate: " + std::string(error.what());
            return;
        } catch (...) {
            owned_async_error_ = "async cold aggregate: non-standard worker exception";
            return;
        }

        // Pre-aggregate payloads are no longer needed. Release them before the
        // output arrays are allocated so peak memory is cold state + output,
        // rather than cold state + every streamed record + output.
        owned_async_jobs_.clear();
        owned_async_group_.reset();

        // Reuse the already-parallel first-occurrence merge. `first_rows` in
        // every cold partition is ascending because hot records are created at
        // their first source row and jobs are consumed in input order.
        owned_finalized_ = false;
        finalize_owned(
            partitions, [&](std::size_t n) { int_order_.resize(n); },
            [&](std::size_t g, std::int64_t key) { int_order_[g] = key; });
    }

    /// Build q20's final PairInt maps after every streamed chunk has supplied
    /// its compact records. Each partition's index is reserved for its groups
    /// as the jobs' key sample estimates them, capped at its record count (an
    /// upper bound), with no extra sketch pass or calling-thread reserve.
    void finalize_owned_async_pair() {
        if (owned_finalized_) {
            return;
        }
        owned_finalized_ = true;
        if (!owned_async_pair_group_.has_value()) {
            invariant_violation("async pair aggregate join: task group already released");
        }
        try {
            owned_async_pair_group_->wait();
        } catch (const std::exception& error) {
            owned_async_pair_error_ = "async pair aggregate join: " + std::string(error.what());
            return;
        } catch (...) {
            owned_async_pair_error_ = "async pair aggregate join: non-standard worker exception";
            return;
        }
        for (const auto& job : owned_async_pair_jobs_) {
            if (job->error.has_value()) {
                owned_async_pair_error_ = *job->error;
                return;
            }
        }

        try {
            auto batch =
                process_worker_pool().submit(owned_async_pair_part_count_, [&](std::size_t p) {
                    auto& partition = owned_pair_partitions_[p];
                    const bool sum_is_int = plan_[0].kind == ExprType::Int;
                    std::size_t records = 0;
                    std::vector<std::uint64_t> sampled;
                    for (const auto& job : owned_async_pair_jobs_) {
                        records += job->records_by_partition[p].size();
                        sampled.insert(sampled.end(), job->sampled_by_partition[p].begin(),
                                       job->sampled_by_partition[p].end());
                    }
                    // Records bound the groups from above, and are ~7.5x
                    // them for lineitem's {l_partkey, l_suppkey}: reserving
                    // that put a 60M-row stream's final build at 1.5 s
                    // against 1.1 s with no reserve. The key sample caps it.
                    partition.index.reserve(std::min(records, estimate_groups(sampled, records)));
                    partition.keys.reserve(records);
                    partition.first_rows.reserve(records);
                    partition.slots.reserve(records);
                    for (const auto& job : owned_async_pair_jobs_) {
                        for (const auto& record : job->records_by_partition[p]) {
                            const auto it = partition.index.find(record.key);
                            if (it == partition.index.end()) {
                                const auto local =
                                    static_cast<std::uint32_t>(partition.keys.size());
                                partition.index.emplace(record.key, local);
                                partition.keys.push_back(record.key);
                                partition.first_rows.push_back(record.first_row);
                                partition.slots.push_back(record.slot);
                            } else if (record.slot.present()) {
                                auto& slot = partition.slots[it->second];
                                if (sum_is_int) {
                                    slot.int_value += record.slot.int_value;
                                } else {
                                    slot.double_value += record.slot.double_value;
                                }
                                slot.mark_present();
                            }
                        }
                    }
                });
            batch.wait();
        } catch (const std::exception& error) {
            owned_async_pair_error_ = "async pair cold aggregate: " + std::string(error.what());
            return;
        } catch (...) {
            owned_async_pair_error_ = "async pair cold aggregate: non-standard worker exception";
            return;
        }

        owned_async_pair_jobs_.clear();
        owned_async_pair_group_.reset();
        owned_finalized_ = false;
        finalize_owned(
            owned_pair_partitions_, [&](std::size_t n) { pair_order_.resize(n); },
            [&](std::size_t g, const PairIntKey& key) {
                pair_order_[g] = {static_cast<std::int64_t>(key.first),
                                  static_cast<std::int64_t>(key.second)};
            });
    }

    /// A clustered single-Int64 Count is summarized as contiguous runs while
    /// chunks arrive. If the complete stream is nondecreasing, adjacent runs
    /// are the final groups and no hash table is needed at all. If a later
    /// chunk disproves ordering, merge the run summaries through a hash map at
    /// emission; this preserves exact first-occurrence semantics without
    /// retaining or replaying the input rows.
    void finalize_owned_ordered_runs() {
        if (owned_finalized_) {
            return;
        }
        owned_finalized_ = true;
        if (owned_ordered_run_keys_.empty()) {
            n_groups_ = 0;
            return;
        }

        if (owned_ordered_runs_nondecreasing_) {
            const std::size_t run_count = owned_ordered_run_keys_.size();
            const std::int64_t* const rk = owned_ordered_run_keys_.data();
            const std::size_t* const rc = owned_ordered_run_counts_.data();

            // How many workers can help. The build loop below is a segmented
            // reduction over `run_count` sorted (key, count) runs: keys are
            // nondecreasing so a group boundary is just `rk[i] != rk[i-1]`.
            // Each worker owns a contiguous run slice; a key straddling a slice
            // boundary has its leading partial count carried back to the group
            // the previous worker finished (at most `workers - 1` fixups).
            // The plan owns permission and the ceiling; the policy supplies
            // this strategy's run floor and per-worker grain.
            std::size_t workers = 1;
            if (exec_ != nullptr && par_.final_ordering.decline == physical::FanOutDecline::None &&
                !on_worker_pool_thread() && run_count >= phase_policy().ordered_min_runs) {
                workers = std::min({par_.final_ordering.worker_cap,
                                    run_count / phase_policy().ordered_runs_per_worker});
            }

            std::size_t total = 0;
            if (workers < 2) {
                total = run_count == 0 ? 0 : 1;
                for (std::size_t i = 1; i < run_count; ++i) {
                    total += rk[i] == rk[i - 1] ? 0 : 1;
                }
                n_groups_ = total;
                int_order_.resize(total);
                AggSlotCore* slots = flat_slots_.grow_uninitialized(total).data();
                if (total != 0) {
                    std::size_t group = 0;
                    int_order_[0] = rk[0];
                    slots[0] = AggSlotCore{};
                    slots[0].count = static_cast<std::int64_t>(rc[0]);
                    for (std::size_t i = 1; i < run_count; ++i) {
                        if (rk[i] != int_order_[group]) {
                            ++group;
                            int_order_[group] = rk[i];
                            slots[group] = AggSlotCore{};
                        }
                        slots[group].count += static_cast<std::int64_t>(rc[i]);
                    }
                }
            } else {
                note_finalize_fanout();
                auto& pool = process_worker_pool();
                const std::size_t grain = (run_count + workers - 1) / workers;
                std::vector<std::size_t> local_groups(workers, 0);
                std::vector<char> boundary_open(workers, 0);
                {
                    auto batch = pool.submit(workers, [&](std::size_t w) {
                        const std::size_t begin = w * grain;
                        const std::size_t end = std::min(run_count, begin + grain);
                        if (begin >= end) {
                            return;
                        }
                        std::size_t g = 0;
                        for (std::size_t i = begin; i < end; ++i) {
                            if (i == 0 || rk[i] != rk[i - 1]) {
                                ++g;
                            }
                        }
                        local_groups[w] = g;
                        boundary_open[w] = (begin > 0 && rk[begin] == rk[begin - 1]) ? 1 : 0;
                    });
                    batch.wait();
                }
                std::vector<std::size_t> group_base(workers + 1, 0);
                for (std::size_t w = 0; w < workers; ++w) {
                    group_base[w + 1] = group_base[w] + local_groups[w];
                }
                total = group_base[workers];
                n_groups_ = total;
                int_order_.resize(total);
                AggSlotCore* slots = flat_slots_.grow_uninitialized(total).data();
                std::vector<std::int64_t> carry(workers, 0);
                {
                    auto batch = pool.submit(workers, [&](std::size_t w) {
                        const std::size_t begin = w * grain;
                        const std::size_t end = std::min(run_count, begin + grain);
                        if (begin >= end) {
                            return;
                        }
                        std::size_t i = begin;
                        if (boundary_open[w] != 0) {
                            const std::int64_t k0 = rk[begin];
                            std::int64_t c = 0;
                            while (i < end && rk[i] == k0) {
                                c += static_cast<std::int64_t>(rc[i]);
                                ++i;
                            }
                            carry[w] = c;
                        }
                        std::size_t g = group_base[w];
                        while (i < end) {
                            const std::int64_t k = rk[i];
                            std::int64_t c = 0;
                            while (i < end && rk[i] == k) {
                                c += static_cast<std::int64_t>(rc[i]);
                                ++i;
                            }
                            int_order_[g] = k;
                            slots[g] = AggSlotCore{};
                            slots[g].count = c;
                            ++g;
                        }
                    });
                    batch.wait();
                }
                for (std::size_t w = 0; w < workers; ++w) {
                    if (boundary_open[w] != 0) {
                        slots[group_base[w] - 1].count += carry[w];
                    }
                }
            }
            return;
        }

        robin_hood::unordered_flat_map<std::int64_t, std::uint32_t> index;
        std::vector<std::int64_t> counts;
        for (std::size_t i = 0; i < owned_ordered_run_keys_.size(); ++i) {
            const std::int64_t key = owned_ordered_run_keys_[i];
            const auto it = index.find(key);
            std::uint32_t group{};
            if (it == index.end()) {
                group = static_cast<std::uint32_t>(int_order_.size());
                index.emplace(key, group);
                int_order_.push_back(key);
                counts.push_back(0);
            } else {
                group = it->second;
            }
            counts[group] += static_cast<std::int64_t>(owned_ordered_run_counts_[i]);
        }
        n_groups_ = int_order_.size();
        AggSlotCore* slots = flat_slots_.grow_uninitialized(n_groups_).data();
        for (std::size_t group = 0; group < n_groups_; ++group) {
            slots[group] = AggSlotCore{};
            slots[group].count = counts[group];
        }
    }

    // Bind the key column's buffer once, the way `process_rows_int` does.
    // Reading it through `std::get` per row costs a variant index check per
    // key per row and re-derives the pointer every time, which on 8M rows
    // over two keys was most of this loop.
    struct RawKeyReader {
        IntegerView i64 = nullptr;
        const Date* dates = nullptr;
        const Timestamp* stamps = nullptr;
        const Column<Categorical>::code_type* codes = nullptr;
        const Column<bool>* bools = nullptr;
        IntKeyKind kind = IntKeyKind::Int64;

        [[nodiscard]] auto operator()(std::size_t row) const -> std::int64_t {
            switch (kind) {
                case IntKeyKind::Int64:
                    return i64[row];
                case IntKeyKind::Date:
                    return dates[row].days;
                case IntKeyKind::Ts:
                    return stamps[row].nanos;
                case IntKeyKind::Cat:
                    return codes[row];
                case IntKeyKind::Bool:
                    return (*bools)[row] ? 1 : 0;
            }
            return 0;
        }
    };
    static auto bind_reader(const ColumnValue& col, IntKeyKind kind) -> RawKeyReader {
        RawKeyReader reader;
        reader.kind = kind;
        switch (kind) {
            case IntKeyKind::Int64:
                reader.i64 = std::get<Column<std::int64_t>>(col).integer_view();
                break;
            case IntKeyKind::Date:
                reader.dates = std::get<Column<Date>>(col).data();
                break;
            case IntKeyKind::Ts:
                reader.stamps = std::get<Column<Timestamp>>(col).data();
                break;
            case IntKeyKind::Cat:
                reader.codes = std::get<Column<Categorical>>(col).codes_data();
                break;
            case IntKeyKind::Bool:
                reader.bools = &std::get<Column<bool>>(col);
                break;
        }
        return reader;
    }

    // Two fixed-width-integer keys, grouped as one composite. Mirrors
    // process_rows_int exactly, packing (key_a, key_b) into a two-word key so
    // a single hash probe replaces the generic path's per-key Key comparison.
    auto process_rows_int_pair(const std::vector<const ColumnEntry*>& group_entries,
                               const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows)
        -> std::optional<std::string> {
        const auto key_a_at = bind_reader(*group_entries[0]->column, int_key_kind_);
        const auto key_b_at = bind_reader(*group_entries[1]->column, int_key_kind_b_);
        const auto pack = [](std::int64_t a, std::int64_t b) -> PairIntKey {
            return {.first = static_cast<std::uint64_t>(a),
                    .second = static_cast<std::uint64_t>(b)};
        };

        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();

        // A Categorical code and a Date are both 32 bits wide, so when both
        // keys are one of those the composite fits in 64 bits exactly and can
        // be probed in the same flat int map the single-int path uses. That is
        // the common shape of `by { symbol, day }`, and it halves the key
        // width, the hash and the stored entry against the 128-bit form.
        // Both key domains are 32 bits wide here, so the composite is exact.
        const auto pack_u64 = [](std::int64_t a, std::int64_t b) -> std::int64_t {
            return static_cast<std::int64_t>(
                (static_cast<std::uint64_t>(static_cast<std::uint32_t>(a)) << 32U) |
                static_cast<std::uint64_t>(static_cast<std::uint32_t>(b)));
        };
        if (pair_packs_u64_) {
            // Both key domains are narrow enough to enumerate: a Categorical
            // spans its dictionary, and a Date column's span is measured. When
            // the product fits, index a flat cell -> gid array and the per-row
            // hash disappears entirely -- the same trick, and the same reason,
            // as the all-Categorical Cartesian path. `by { day }` over 4
            // distinct days was costing 34ms on 8M rows purely in hash probes.
            if (try_process_rows_pair_dense(key_a_at, key_b_at, group_entries, agg_entries, rows,
                                            /*require_density=*/false)) {
                return std::nullopt;
            }
            // Discovery across workers, for the case the dense array cannot
            // hold: the cell budget is a product, so a wide symbol domain times
            // a wide day domain overflows it long before either alone is
            // remarkable, and the u64 key that falls out is the CHEAPEST key in
            // this file to partition. Until now this branch returned before ever
            // reaching `try_discover_partitioned` — a `by { symbol, day }` over
            // 5000 symbols and 1000 days ran wholly serially.
            //
            // Only while the dense path has never run. Dense numbers groups in
            // its own array and rebuilds that array from `pair_order_`, so it
            // can safely take over from partitioned discovery; the reverse is
            // not true, because the partitions would not know the groups dense
            // had already numbered and would issue second ids for them.
            if (!pair_dense_active_ &&
                try_discover_partitioned<std::int64_t, robin_hood::hash<std::int64_t>>(
                    [&](std::size_t row) { return pack_u64(key_a_at(row), key_b_at(row)); }, rows,
                    gids, int_partitions_, [&](std::size_t n) { pair_order_.resize(n); },
                    [&](std::int64_t, std::uint32_t gid, std::size_t row) {
                        // From the row, not by unpacking: `pair_order_` holds the
                        // reader's own values, and the pack truncates to 32 bits.
                        pair_order_[gid] = {key_a_at(row), key_b_at(row)};
                    },
                    discovery_policy().radix_min_rows,
                    [&](std::uint32_t gid) {
                        // The pack is a pure function of the pair, so a group's
                        // key is recoverable even though the pack is lossy.
                        return pack_u64(pair_order_[gid].first, pair_order_[gid].second);
                    })) {
                publish_discovered(agg_entries, rows);
                return std::nullopt;
            }

            // Falling here with groups already numbered means the dense path ran
            // on an earlier chunk and this chunk's domains overflowed its budget.
            // `int_index_` has no record of those groups, so without this it
            // would issue a second id for each and the output would carry two
            // rows per key. `pair_order_` is the pair path's source of truth —
            // this is the same rebuild dense itself does when its bounds move.
            if (int_index_.size() < pair_order_.size()) {
                int_index_.reserve(pair_order_.size());
                for (std::size_t g = 0; g < pair_order_.size(); ++g) {
                    int_index_.emplace(pack_u64(pair_order_[g].first, pair_order_[g].second),
                                       static_cast<std::uint32_t>(g));
                }
            }

            std::int64_t prev_packed = 0;
            std::uint32_t prev_gid_u64 = std::numeric_limits<std::uint32_t>::max();
            bool have_prev_u64 = false;
            for (std::size_t row = 0; row < rows; ++row) {
                const std::int64_t a = key_a_at(row);
                const std::int64_t b = key_b_at(row);
                const std::int64_t key = pack_u64(a, b);
                std::uint32_t gid{};
                if (have_prev_u64 && key == prev_packed) {
                    gid = prev_gid_u64;
                } else {
                    const auto it = int_index_.find(key);
                    if (it == int_index_.end()) {
                        gid = static_cast<std::uint32_t>(n_groups_);
                        int_index_.emplace(key, gid);
                        pair_order_.emplace_back(a, b);
                        ++n_groups_;
                        size_group_arrays();
                    } else {
                        gid = it->second;
                    }
                    prev_packed = key;
                    prev_gid_u64 = gid;
                    have_prev_u64 = true;
                }
                gids[row] = gid;
            }
            publish_discovered(agg_entries, rows);
            return std::nullopt;
        }

        // Two 64-bit keys with a small Cartesian span (h2o's `by { id4, id5 }`,
        // 100 x 100) number their groups through the same flat cell array as
        // the packed pair above; through the hashed paths below, discovery of
        // 10M rows ran on one core. Like the single-int dense path it starts
        // only on the first chunk and only where the array is denser than the
        // rows. Once it declines it never runs again: the hashed paths do not
        // feed its array. If it had numbered groups, the serial loop below
        // takes over from `pair_index_`, rebuilt from `pair_order_`.
        if (!pair_dense_retired_ && (pair_dense_active_ || n_groups_ == 0)) {
            if (try_process_rows_pair_dense(key_a_at, key_b_at, group_entries, agg_entries, rows,
                                            /*require_density=*/true)) {
                return std::nullopt;
            }
            pair_dense_retired_ = true;
            if (pair_dense_active_) {
                pair_index_.reserve(pair_order_.size());
                for (std::size_t g = 0; g < pair_order_.size(); ++g) {
                    pair_index_.emplace(pack(pair_order_[g].first, pair_order_[g].second),
                                        static_cast<std::uint32_t>(g));
                }
                pair_index_deferred_ = false;
            }
        }

        // A pair sorted lexicographically (lineitem's {l_orderkey,
        // l_linenumber}, its primary key) is numbered by comparison, as the
        // single-int path does: no 128-bit hash, no partitions. Ahead of the
        // async pair sum, whose per-row records and ordered merge cost
        // seconds at that key's 60M groups.
        if (!pair_dense_active_ &&
            try_discover_sorted<std::pair<std::int64_t, std::int64_t>>(
                [&](std::size_t row) { return std::pair{key_a_at(row), key_b_at(row)}; }, rows,
                gids, nullptr, sorted_pair_declined_, pair_index_deferred_, pair_serial_groups_,
                pair_max_key_, [&](std::size_t n) { pair_order_.resize(n); },
                [&](std::uint32_t gid, const std::pair<std::int64_t, std::int64_t>& key) {
                    pair_order_[gid] = key;
                })) {
            publish_discovered(agg_entries, rows, nullptr, /*gids_ascending=*/true);
            return std::nullopt;
        }

        if (!pair_dense_active_ && try_async_pair_sum(group_entries, agg_entries, rows)) {
            publish_fused_accumulation();
            return std::nullopt;
        }

        // A whole table in one first chunk goes to the radix path below
        // at the policy's pair-owned cutoff; later chunks follow the first.
        if (!pair_dense_active_ &&
            (owned_mode_ || rows < discovery_policy().pair_owned_max_first_chunk_rows) &&
            try_owned<PairIntKey, PairIntKeyHash>(
                [&](std::size_t row) { return pack(key_a_at(row), key_b_at(row)); }, rows, gids,
                agg_entries, owned_pair_partitions_, discovery_policy().pair_owned_min_rows)) {
            publish_fused_accumulation();
            return std::nullopt;
        }

        // As on the Int64 path: a small chunk continuing pairs numbered in
        // increasing order stays on the serial loop rather than seeding every
        // pair so far into the radix partitions.
        const bool pairs_sorted_so_far = pair_index_deferred_ && n_groups_ > 0 &&
                                         n_groups_ == pair_serial_groups_ && !sorted_pair_declined_;
        if (!pair_dense_active_ && !pairs_sorted_so_far &&
            try_discover_partitioned<PairIntKey, PairIntKeyHash>(
                [&](std::size_t row) { return pack(key_a_at(row), key_b_at(row)); }, rows, gids,
                pair_partitions_, [&](std::size_t n) { pair_order_.resize(n); },
                [&](const PairIntKey& key, std::uint32_t gid, std::size_t) {
                    pair_order_[gid] = {static_cast<std::int64_t>(key.first),
                                        static_cast<std::int64_t>(key.second)};
                },
                discovery_policy().radix_min_rows,
                [&](std::uint32_t gid) {
                    return pack(pair_order_[gid].first, pair_order_[gid].second);
                })) {
            publish_discovered(agg_entries, rows);
            return std::nullopt;
        }

        // Deferred index, as `int_index_deferred_`: while every new pair is
        // above all pairs seen (lexicographically), it is necessarily new and
        // no lookup is needed, so a sorted pair key never builds the map. The
        // first pair that goes backwards builds `pair_index_` from
        // `pair_order_` once.
        const auto materialize_pair_index = [&] {
            pair_index_.reserve(n_groups_);
            for (std::size_t g = 0; g < n_groups_; ++g) {
                pair_index_.emplace(pack(pair_order_[g].first, pair_order_[g].second),
                                    static_cast<std::uint32_t>(g));
            }
            pair_index_deferred_ = false;
        };
        if (pair_index_deferred_ && n_groups_ != pair_serial_groups_) {
            materialize_pair_index();
        }
        PairIntKey prev_key{};
        std::uint32_t prev_gid = std::numeric_limits<std::uint32_t>::max();
        bool have_prev = false;
        for (std::size_t row = 0; row < rows; ++row) {
            const std::int64_t a = key_a_at(row);
            const std::int64_t b = key_b_at(row);
            const PairIntKey key = pack(a, b);
            std::uint32_t gid{};
            if (have_prev && key == prev_key) {
                gid = prev_gid;
            } else if (pair_index_deferred_ && n_groups_ != 0 && std::pair{a, b} == pair_max_key_) {
                // The previous chunk's last group, continued across the boundary.
                gid = static_cast<std::uint32_t>(n_groups_ - 1);
                prev_key = key;
                prev_gid = gid;
                have_prev = true;
            } else if (pair_index_deferred_ &&
                       (n_groups_ == 0 || std::pair{a, b} > pair_max_key_)) {
                gid = static_cast<std::uint32_t>(n_groups_);
                pair_order_.emplace_back(a, b);
                pair_max_key_ = {a, b};
                ++n_groups_;
                ++pair_serial_groups_;
                size_group_arrays();
                prev_key = key;
                prev_gid = gid;
                have_prev = true;
            } else {
                if (pair_index_deferred_) {
                    materialize_pair_index();
                }
                const auto it = pair_index_.find(key);
                if (it == pair_index_.end()) {
                    gid = static_cast<std::uint32_t>(n_groups_);
                    pair_index_.emplace(key, gid);
                    pair_order_.emplace_back(a, b);
                    ++n_groups_;
                    size_group_arrays();
                } else {
                    gid = it->second;
                }
                prev_key = key;
                prev_gid = gid;
                have_prev = true;
            }
            gids[row] = gid;
        }

        publish_discovered(agg_entries, rows);
        return std::nullopt;
    }

    /// Bounds of one key column over a chunk, as the dense cell numbering needs
    /// them. A Categorical answers from its dictionary without reading a row;
    /// anything else is measured.
    template <typename Reader>
    auto key_bounds(const Reader& read, const ColumnValue& col, IntKeyKind kind, std::size_t rows)
        -> std::pair<std::int64_t, std::int64_t> {
        if (kind == IntKeyKind::Cat) {
            const auto size = std::get<Column<Categorical>>(col).dictionary_size();
            return {0, size == 0 ? 0 : static_cast<std::int64_t>(size) - 1};
        }
        if (kind == IntKeyKind::Bool) {
            return {0, 1};
        }
        // Pair keys are never null here. In pieces on the pool when it may
        // fan out: serially, two keys over h2o's 10M rows were most of what
        // was left of Discovery once the pair cells were numbered in parallel.
        return int_key_bounds(read, nullptr, rows);
    }

    /// Group a packed 32-bit key pair through a flat cell array. Returns false
    /// when the key domains are too large to enumerate, leaving the caller on
    /// the hash path.
    ///
    /// The cell numbering is a function of the bounds, so a later chunk that
    /// widens them invalidates every cell already handed out. That is handled
    /// the way the multi-key Categorical path handles a stride change: widen to
    /// the union and rebuild the array from `pair_order_`, which holds each
    /// group's key pair. Group ids themselves never move.
    template <typename ReaderA, typename ReaderB>
    auto try_process_rows_pair_dense(const ReaderA& key_a_at, const ReaderB& key_b_at,
                                     // One caller
                                     const std::vector<const ColumnEntry*>& group_entries,
                                     const std::vector<const ColumnEntry*>& agg_entries,
                                     std::size_t rows, bool require_density) -> bool {
        if (rows == 0) {
            return false;
        }
        const auto [a_lo, a_hi] =
            key_bounds(key_a_at, *group_entries[0]->column, int_key_kind_, rows);
        const auto [b_lo, b_hi] =
            key_bounds(key_b_at, *group_entries[1]->column, int_key_kind_b_, rows);

        std::int64_t a_min = a_lo;
        std::int64_t b_min = b_lo;
        std::int64_t a_max = a_hi;
        std::int64_t b_max = b_hi;
        if (pair_dense_active_) {
            a_min = std::min(a_min, pair_dense_a_min_);
            b_min = std::min(b_min, pair_dense_b_min_);
            a_max = std::max(a_max, pair_dense_a_max_);
            b_max = std::max(b_max, pair_dense_b_max_);
        }

        // Spans are computed in unsigned arithmetic so a domain that legitimately
        // straddles zero cannot overflow the subtraction.
        // A span of the whole 64-bit range wraps to 0 and declines.
        const auto a_span =
            static_cast<std::uint64_t>(a_max) - static_cast<std::uint64_t>(a_min) + 1;
        const auto b_span =
            static_cast<std::uint64_t>(b_max) - static_cast<std::uint64_t>(b_min) + 1;
        if (a_span == 0 || b_span == 0 || a_span > kDenseCellLimit / b_span) {
            return false;  // product overflows the dense budget
        }
        const std::uint64_t cells = a_span * b_span;
        if (cells > kDenseCellLimit) {
            return false;
        }
        // 64-bit keys measure their domain, so the array must also be denser
        // than the data (the single-int path's rule).
        const std::uint64_t rows_per_cell =
            rows >= phase_policy().dense_gid_min_rows ? kIntDenseRowsPerCell : 4;
        if (require_density && !pair_dense_active_ && cells * rows_per_cell > density_rows(rows)) {
            return false;
        }

        const bool bounds_changed = !pair_dense_active_ || a_min != pair_dense_a_min_ ||
                                    b_min != pair_dense_b_min_ || b_span != pair_dense_b_span_;
        if (bounds_changed) {
            pair_dense_gid_.assign(static_cast<std::size_t>(cells), kNoGid);
            for (std::size_t g = 0; g < pair_order_.size(); ++g) {
                const auto cell =
                    (static_cast<std::uint64_t>(pair_order_[g].first - a_min) * b_span) +
                    static_cast<std::uint64_t>(pair_order_[g].second - b_min);
                pair_dense_gid_[static_cast<std::size_t>(cell)] = static_cast<std::uint32_t>(g);
            }
            pair_dense_a_min_ = a_min;
            pair_dense_b_min_ = b_min;
            pair_dense_a_max_ = a_max;
            pair_dense_b_max_ = b_max;
            pair_dense_b_span_ = b_span;
            pair_dense_active_ = true;
        } else if (pair_dense_gid_.size() < cells) {
            pair_dense_gid_.resize(static_cast<std::size_t>(cells), kNoGid);
            pair_dense_a_max_ = a_max;
        }

        // As the single-key path: fused per-morsel partials when the
        // aggregates combine slot by slot, else gids numbered across workers,
        // else one serial pass. Serially, numbering h2o's 10M rows by
        // `{ id4, id5 }` was 80% of `sum(v3)` at eight cores.
        const auto n_cells = static_cast<std::size_t>(cells);
        const auto cell_of = [&](std::size_t row) -> std::size_t {
            return static_cast<std::size_t>(
                (static_cast<std::uint64_t>(key_a_at(row) - a_min) * b_span) +
                static_cast<std::uint64_t>(key_b_at(row) - b_min));
        };
        const auto key_of_cell = [&](std::size_t cell) -> std::pair<std::int64_t, std::int64_t> {
            return {a_min + static_cast<std::int64_t>(cell / b_span),
                    b_min + static_cast<std::int64_t>(cell % b_span)};
        };
        const std::size_t morsels = dense_morsel_count(n_cells, rows);
        if (morsels != 0 && scan_sink_active_ && on_pair_worker_path()) {
            // The scan worker accumulated this chunk while decoding it. Its
            // cells are its own; each maps to ours through its first row, read
            // in the chunk as emitted. Same morsel cuts, so the same
            // first-occurrence order and combine order as accumulating here.
            if (auto partial = std::move(worker_emission_.partial);
                partial != nullptr && partial->rows == rows &&
                partial->partials.morsels == morsels) {
                auto new_group = [&](std::size_t cell) {
                    const std::uint32_t gid = alloc_group();
                    pair_order_.push_back(key_of_cell(cell));
                    return gid;
                };
                merge_dense_partials(partial->partials, pair_dense_gid_, new_group, agg_entries,
                                     [&](std::size_t m, std::size_t k, std::size_t /*local*/) {
                                         return cell_of(partial->first_rows[m][k]);
                                     });
                publish_fused_accumulation();
                return true;
            }
        }
        if (morsels != 0 && aggs_are_slot_combinable(accumulation_can_fan_out())) {
            pair_dense_cells_.resize(rows);
            auto* cell_buf = pair_dense_cells_.data();
            run_dense_fused(
                cell_buf, n_cells, agg_entries, rows, pair_dense_gid_, morsels,
                [&](std::size_t begin, std::size_t end) {
                    // On the morsel's own worker, into its own slice.
                    for (std::size_t row = begin; row < end; ++row) {
                        cell_buf[row] = static_cast<std::uint32_t>(cell_of(row));
                    }
                },
                [&](std::size_t cell) {
                    const std::uint32_t gid = alloc_group();
                    pair_order_.push_back(key_of_cell(cell));
                    return gid;
                });
            publish_fused_accumulation();
            return true;
        }

        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();
        if (try_assign_dense_gids_parallel(
                rows, n_cells, pair_dense_gid_.data(), cell_of,
                [&](std::size_t k) { pair_order_.resize(pair_order_.size() + k); },
                [&](std::size_t cell, std::uint32_t gid) { pair_order_[gid] = key_of_cell(cell); },
                gids)) {
            publish_discovered(agg_entries, rows);
            return true;
        }
        std::uint32_t* dense = pair_dense_gid_.data();
        for (std::size_t row = 0; row < rows; ++row) {
            const std::int64_t a = key_a_at(row);
            const std::int64_t b = key_b_at(row);
            const auto cell = (static_cast<std::uint64_t>(a - a_min) * b_span) +
                              static_cast<std::uint64_t>(b - b_min);
            std::uint32_t gid = dense[cell];
            if (gid == kNoGid) {
                gid = static_cast<std::uint32_t>(n_groups_);
                dense[cell] = gid;
                pair_order_.emplace_back(a, b);
                ++n_groups_;
                size_group_arrays();
                dense = pair_dense_gid_.data();
            }
            gids[row] = gid;
        }

        publish_discovered(agg_entries, rows);
        return true;
    }

    /// Group a single integer key through a flat `key - min` -> gid array.
    /// Returns false when the key's span is too wide, leaving the caller on
    /// its hash paths.
    ///
    /// It starts only on the first chunk, and only when the span is at most
    /// a quarter of the rows -- half (`kIntDenseRowsPerCell`) in a chunk big
    /// enough to number its gids across workers: the array is then denser
    /// than the data, and the
    /// hash paths it displaces (async hot sum, owned and partitioned
    /// discovery) all assume they start from no groups. Later chunks widen
    /// the bounds the way the pair path does -- rebuild from `int_order_`,
    /// gids unchanged -- up to `kIntDenseCellLimit`. Past that it retires for
    /// good: partitioned discovery seeds from `int_order_` and the serial loop
    /// rebuilds `int_index_` from it (`int_serial_groups_` no longer matches),
    /// and neither may be followed by this path again, since it would not see
    /// the groups they add.
    /// Min and max of an integer key over `rows`, in pieces on the pool when
    /// the dense fan-out may run: over one 10M-row chunk the serial scan was
    /// a third of the whole aggregate.
    /// Null rows are skipped; with none valid, `lo > hi`.
    template <typename KeyAt>
    auto int_key_bounds(const KeyAt& key_at, const ValidityBitmap* valid, std::size_t rows)
        -> std::pair<std::int64_t, std::int64_t> {
        const auto scan = [&](std::size_t begin, std::size_t end) {
            std::int64_t lo = std::numeric_limits<std::int64_t>::max();
            std::int64_t hi = std::numeric_limits<std::int64_t>::min();
            if (valid == nullptr) {
                for (std::size_t row = begin; row < end; ++row) {
                    const std::int64_t v = key_at(row);
                    lo = std::min(lo, v);
                    hi = std::max(hi, v);
                }
            } else {
                for (std::size_t row = begin; row < end; ++row) {
                    if ((*valid)[row]) {
                        const std::int64_t v = key_at(row);
                        lo = std::min(lo, v);
                        hi = std::max(hi, v);
                    }
                }
            }
            return std::pair{lo, hi};
        };
        const std::size_t pieces = morsel_cut_from_rows(rows);
        const std::size_t threads =
            exec_ != nullptr && par_.accumulation.decline == physical::FanOutDecline::None
                ? std::min(pieces, par_.accumulation.worker_cap)
                : std::size_t{1};
        if (threads < 2 || on_worker_pool_thread()) {
            return scan(0, rows);
        }
        const std::size_t grain = (rows + pieces - 1) / pieces;
        std::vector<std::pair<std::int64_t, std::int64_t>> parts(pieces, scan(0, 0));
        std::atomic<std::size_t> cursor{0};
        auto batch = process_worker_pool().submit(threads, [&](std::size_t) {
            for (std::size_t m = cursor.fetch_add(1, std::memory_order_relaxed); m < pieces;
                 m = cursor.fetch_add(1, std::memory_order_relaxed)) {
                const std::size_t begin = m * grain;
                const std::size_t end = std::min(rows, begin + grain);
                if (begin < end) {
                    parts[m] = scan(begin, end);
                }
            }
        });
        batch.wait();
        auto bounds = parts[0];
        for (const auto& [lo, hi] : parts) {
            bounds.first = std::min(bounds.first, lo);
            bounds.second = std::max(bounds.second, hi);
        }
        return bounds;
    }

    ///
    /// A null key is one more cell past the span (`int_dense_gid_.back()`),
    /// remembered as `int_null_gid_` so a rebuild can put it back; its
    /// `int_order_` entry is a placeholder 0.
    template <typename KeyAt>
    auto try_process_rows_int_dense(const KeyAt& key_at, const ValidityBitmap* valid,
                                    const std::vector<const ColumnEntry*>& agg_entries,
                                    std::size_t rows) -> bool {
        if (int_dense_retired_ || rows == 0) {
            return false;
        }
        if (!int_dense_active_ && (n_groups_ > 0 || partitioned_active_ || owned_mode_)) {
            int_dense_retired_ = true;
            return false;
        }
        auto [lo, hi] = int_key_bounds(key_at, valid, rows);
        if (int_dense_active_) {
            lo = std::min(lo, int_dense_min_);
            hi = std::max(hi, int_dense_max_);
        } else if (lo > hi) {
            // Every row null: one null cell, nothing else yet.
            lo = 0;
            hi = 0;
        }
        // Unsigned, so a span straddling zero cannot overflow; a span of the
        // whole int64 range wraps to 0 and is rejected with the rest.
        const std::uint64_t span =
            static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo) + 1;
        // Two rows a cell only where the gids are numbered across workers
        // (`try_assign_dense_gids_parallel`'s 2^20 rows): smaller chunks keep
        // four, and the streamed and partitioned paths built for them.
        const std::uint64_t rows_per_cell =
            rows >= phase_policy().dense_gid_min_rows ? kIntDenseRowsPerCell : 4;
        const bool fits = span != 0 && span <= kIntDenseCellLimit &&
                          (int_dense_active_ || span * rows_per_cell <= rows);
        if (!fits) {
            int_dense_retired_ = true;
            return false;
        }
        const auto n_cells = static_cast<std::size_t>(span);
        const std::size_t null_cell = n_cells;
        if (!int_dense_active_ || lo != int_dense_min_) {
            int_dense_gid_.assign(n_cells + 1, kNoGid);
            for (std::size_t g = 0; g < int_order_.size(); ++g) {
                if (g != int_null_gid_) {
                    int_dense_gid_[static_cast<std::size_t>(int_order_[g] - lo)] =
                        static_cast<std::uint32_t>(g);
                }
            }
            int_dense_active_ = true;
        } else if (int_dense_gid_.size() < n_cells + 1) {
            // The old null cell becomes a value cell.
            int_dense_gid_.back() = kNoGid;
            int_dense_gid_.resize(n_cells + 1, kNoGid);
        }
        int_dense_gid_[null_cell] = int_null_gid_;
        int_dense_min_ = lo;
        int_dense_max_ = hi;

        const auto new_group = [&](std::size_t cell) {
            const std::uint32_t gid = alloc_group();
            if (cell == null_cell) {
                int_null_gid_ = gid;
                int_order_.push_back(0);
            } else {
                int_order_.push_back(lo + static_cast<std::int64_t>(cell));
            }
            return gid;
        };
        const auto cell_of = [&](std::size_t row) -> std::size_t {
            if (valid != nullptr && !(*valid)[row]) {
                return null_cell;
            }
            return static_cast<std::size_t>(key_at(row) - lo);
        };
        const std::size_t morsels = dense_morsel_count(n_cells + 1, rows);
        if (morsels != 0 && aggs_are_slot_combinable(accumulation_can_fan_out())) {
            int_dense_cells_.resize(rows);
            auto* cells = int_dense_cells_.data();
            run_dense_fused(
                cells, n_cells + 1, agg_entries, rows, int_dense_gid_, morsels,
                [&](std::size_t begin, std::size_t end) {
                    // On the morsel's own worker, into its own slice.
                    if (valid == nullptr) {
                        for (std::size_t row = begin; row < end; ++row) {
                            cells[row] = static_cast<std::uint32_t>(key_at(row) - lo);
                        }
                    } else {
                        for (std::size_t row = begin; row < end; ++row) {
                            cells[row] = static_cast<std::uint32_t>(cell_of(row));
                        }
                    }
                },
                new_group);
            publish_fused_accumulation();
            return true;
        }

        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();
        const auto grow = [&](std::size_t k) { int_order_.resize(int_order_.size() + k); };
        const auto record_at = [&](std::size_t cell, std::uint32_t gid) {
            if (cell == null_cell) {
                int_null_gid_ = gid;  // one cell, so one writer
                int_order_[gid] = 0;
            } else {
                int_order_[gid] = lo + static_cast<std::int64_t>(cell);
            }
        };
        if (try_assign_dense_gids_parallel(rows, n_cells + 1, int_dense_gid_.data(), cell_of, grow,
                                           record_at, gids)) {
            publish_discovered(agg_entries, rows);
            return true;
        }
        for (std::size_t row = 0; row < rows; ++row) {
            const std::size_t cell = cell_of(row);
            std::uint32_t gid = int_dense_gid_[cell];
            if (gid == kNoGid) {
                gid = new_group(cell);
                int_dense_gid_[cell] = gid;
            }
            gids[row] = gid;
        }
        publish_discovered(agg_entries, rows);
        return true;
    }

    /// Number a chunk's rows through a dense cell -> gid array across workers,
    /// for when there are too many cells for the fused per-morsel partials
    /// (h2o q5's ~1e6 int ids, q3's ~1e6 Categorical codes): serially that
    /// probe was the whole of Discovery, on one core. `cell_at(row)` is the
    /// row's cell in [0, n_cells); a new cell becomes the next gid.
    /// `grow(k)` sizes the caller's per-group key store for `k` more groups,
    /// then `record(cell, gid)` stores each new group's key at `gid` --
    /// concurrently, from several workers, each with distinct gids.
    ///
    /// Groups are still created in first-row order, so the gids are the
    /// serial loop's. Workers first record each new cell's first row (an
    /// atomic minimum; the cells are parked in `gids`), then each row range
    /// lists, in row order, the cells whose first row it holds. The ranges'
    /// counts give each its first gid, so the ranges number their own cells
    /// at once -- serially, numbering h2o q5's 5e6 ids was most of Discovery;
    /// then the workers fill `gids`.
    template <typename CellAt, typename Grow, typename Record>
    auto try_assign_dense_gids_parallel(std::size_t rows, std::size_t n_cells, std::uint32_t* dense,
                                        const CellAt& cell_at, const Grow& grow,
                                        const Record& record, std::uint32_t* gids) -> bool {
        constexpr std::uint32_t kUnseen = std::numeric_limits<std::uint32_t>::max();
        if (rows < phase_policy().dense_gid_min_rows || rows >= kUnseen || exec_ == nullptr ||
            par_.accumulation.decline != physical::FanOutDecline::None ||
            par_.accumulation.worker_cap < 2 || on_worker_pool_thread()) {
            return false;
        }
        const std::size_t threads = par_.accumulation.worker_cap;
        const std::size_t n_ranges = threads * 4;
        const std::size_t grain = (rows + n_ranges - 1) / n_ranges;
        auto& pool = process_worker_pool();
        const auto fan = [&](const auto& body) {
            std::atomic<std::size_t> cursor{0};
            auto batch = pool.submit(threads, [&](std::size_t) {
                for (std::size_t r = cursor.fetch_add(1, std::memory_order_relaxed); r < n_ranges;
                     r = cursor.fetch_add(1, std::memory_order_relaxed)) {
                    const std::size_t begin = std::min(rows, r * grain);
                    body(r, begin, std::min(rows, begin + grain));
                }
            });
            batch.wait();
        };

        // With no group yet every cell is new, so neither pass reads `dense`:
        // at h2o q5's 5e6 ids it and `first` are 20 MB each, past L3 together.
        const bool all_new = n_groups_ == 0;
        std::vector<std::uint32_t> first(n_cells, kUnseen);
        fan([&](std::size_t, std::size_t begin, std::size_t end) {
            for (std::size_t row = begin; row < end; ++row) {
                const auto cell = static_cast<std::uint32_t>(cell_at(row));
                gids[row] = cell;
                if (!all_new && dense[cell] != kNoGid) {
                    continue;
                }
                atomic_store_min(first[cell], static_cast<std::uint32_t>(row));
            }
        });
        std::vector<std::vector<std::uint32_t>> fresh(n_ranges);
        fan([&](std::size_t r, std::size_t begin, std::size_t end) {
            for (std::size_t row = begin; row < end; ++row) {
                const std::uint32_t cell = gids[row];
                if (first[cell] == row && (all_new || dense[cell] == kNoGid)) {
                    fresh[r].push_back(cell);
                }
            }
        });
        std::vector<std::size_t> first_gid(n_ranges + 1, n_groups_);
        for (std::size_t r = 0; r < n_ranges; ++r) {
            first_gid[r + 1] = first_gid[r] + fresh[r].size();
        }
        const std::size_t added = first_gid[n_ranges] - n_groups_;
        if (added != 0) {
            grow(added);
            fan([&](std::size_t r, std::size_t, std::size_t) {
                auto gid = static_cast<std::uint32_t>(first_gid[r]);
                for (const std::uint32_t cell : fresh[r]) {
                    dense[cell] = gid;
                    record(cell, gid);
                    ++gid;
                }
            });
            n_groups_ = first_gid[n_ranges];
            size_group_arrays();
        }
        fan([&](std::size_t, std::size_t begin, std::size_t end) {
            for (std::size_t row = begin; row < end; ++row) {
                gids[row] = dense[gids[row]];
            }
        });
        return true;
    }

    /// Slot-indexed boxed value, grown on first use. `slot_index` is the same
    /// `gid * n_aggs_ + agg_i` that indexes `flat_slots_`.
    auto text_at(std::size_t slot_index) -> ScalarValue& {
        if (text_store_.size() < flat_slots_.size()) {
            text_store_.resize(flat_slots_.size(), ScalarValue{std::string{}});
        }
        return text_store_[slot_index];
    }

    /// Scratch for one (group, aggregate). Only valid when that aggregate
    /// declared scratch_doubles > 0.
    [[nodiscard]] auto scratch_for(std::size_t gid, std::size_t agg_i) -> double* {
        return scratch_.data() + (gid * scratch_stride_) + scratch_offset_[agg_i];
    }

    /// One hash partition's share of the group index. Partitions are disjoint by
    /// construction — a key's partition is a function of its hash — so a worker
    /// owning a partition owns every row and every group in it, and needs no
    /// lock and no merge against the others.
    /// `Eq` is spelled out so a transparent hash/equal pair can be used. The
    /// string path's `Key` is a `std::string_view`: a new group's bytes are
    /// copied once into `arena`, and the index, `keys` and the caller all
    /// hold views of that copy.
    template <typename Key, typename Hash, typename Eq = std::equal_to<Key>>
    struct KeyPartition {
        robin_hood::unordered_flat_map<Key, std::uint32_t, Hash, Eq> index;
        /// Owns a string key's bytes; unused by every other key type.
        StringArena arena;
        /// This partition's groups, in the order they were first seen — which,
        /// because rows are scattered in row order, is ascending by first row.
        /// That is what makes the final ordering a merge of already-sorted
        /// lists rather than a sort.
        std::vector<std::uint32_t> gids;
        std::vector<std::uint64_t> first_rows;
        std::vector<Key> keys;
        /// How many of `keys` have already been written back to the caller's
        /// gid-indexed key vector; the rest were added by the current chunk.
        std::size_t stored = 0;
    };

    /// Discover groups across workers by hash-partitioning the rows.
    ///
    /// **Group DISCOVERY is the serial half of a high-cardinality group-by, and
    /// it is the half that could not be threaded before.** `accumulate_gids`
    /// already fans out the summing, but only once gids exist, and its gate
    /// declines exactly when groups are numerous — `morsels * n_groups > rows/4`
    /// — because merging per-morsel partial tables then costs more than the scan
    /// it saved. PDS-H q20 (543k groups) and q13 (150k) both land there and run
    /// wholly serially.
    ///
    /// Partitioning removes the merge instead of paying it. Each key belongs to
    /// exactly one partition, so per-partition tables never have to be
    /// reconciled: there is no partial to combine, only a concatenation. It also
    /// shrinks each table to a P-th of the rows, which is most of the win at
    /// this cardinality — the serial probe is cache-miss bound on a table far
    /// larger than L2.
    ///
    /// Returns false when the shape does not justify it and the caller should
    /// run its own serial loop.
    ///
    /// **Ordering.** Ibex reports groups in first-occurrence order, and gids
    /// here are handed out by an atomic, so gid order is a race. The order is
    /// recovered from data instead: every group records the row it was first
    /// seen at, and `build_output_chunk` walks the groups by that. Rows scatter
    /// into partitions in row order, so each partition's list is already
    /// ascending and the global order is a P-way merge, not a sort.
    ///
    /// **Determinism.** A group's rows all live in one partition and are visited
    /// in row order, so each group's values accumulate in exactly the order the
    /// serial path would use. The output is byte-identical, not merely
    /// equivalent — including the float sums.
    /// Passed as `key_of_group` by a caller that cannot reconstruct a
    /// partition key from a group id, which is what decides whether this path
    /// may start part-way through a stream. Only the packed path is in that
    /// position: its key is built from a ROW and is not invertible.
    struct NoGroupKeys {};

    /// Passed as `store_key` by a caller that wants only each new group's
    /// first row within the chunk (the packed path, which rebuilds keys from
    /// rows). Groups are numbered in row order, so the numbering pass writes
    /// those rows sequentially, `(*rows)[gid - first_gid]`, and the partitions
    /// keep no keys or first rows at all. `rows` is sized by `resize_keys`,
    /// which runs before numbering.
    struct StoreFirstRows {
        ::ibex::detail::NoInitVector<std::size_t>* rows = nullptr;
        std::size_t first_gid = 0;
    };

    /// How many partitions `try_discover_partitioned` splits rows into: a
    /// power of two, so a partition is `hash & (count - 1)`, and a fixed
    /// function of the Discovery node's workers, so every chunk of a stream
    /// agrees on it.
    ///
    /// Several per worker, not one: at h2o's 5M string groups one partition
    /// per worker held ~625k keys, ~40 MB of table, and every probe missed
    /// cache. Sixteen per worker keeps a partition's table near L2 at that
    /// size and lets the workers balance over them. It was capped at the
    /// worker count while numbering was a P-way merge; numbering is now a
    /// row scan, which does not care how many partitions there are.
    /// `part_of_row_` is one byte, hence the 256.
    [[nodiscard]] auto discovery_partition_count() const -> std::size_t {
        constexpr std::size_t kPerWorker = 16;
        constexpr std::size_t kMax = 256;
        std::size_t workers = 1;
        while (workers * 2 <= par_.discovery.worker_cap) {
            workers *= 2;
        }
        return std::min(kMax, workers * kPerWorker);
    }

    /// `WorkerPool::submit`'s shape, run inline when there is no pool.
    struct DiscoveryRunner {
        WorkerPool* pool = nullptr;
        [[nodiscard]] auto submit(std::size_t tasks,
                                  const std::function<void(std::size_t)>& body) const
            -> WorkerPool::Batch {
            if (pool == nullptr) {
                for (std::size_t t = 0; t < tasks; ++t) {
                    body(t);
                }
                return {};
            }
            return pool->submit(tasks, body);
        }
    };

    /// Set once the one-core sample (`sample_mostly_distinct`) said no.
    mutable bool single_core_sample_declined_ = false;

    /// Set once a chunk was found not sorted, so later chunks skip the check.
    bool sorted_int_declined_ = false;
    bool sorted_pair_declined_ = false;

    /// Number a chunk whose keys never decrease, in parallel, exactly as
    /// the serial loop's deferred-index branch would: a group per run, ids in
    /// row order, continuing the previous chunk's last group when the chunk
    /// starts on its key. No hash is computed. Pass 1 checks each range is
    /// non-decreasing and counts its runs (stopping at the first decrease);
    /// the ranges' first and last keys must join up and the chunk must start
    /// at or above `int_max_key_`. Pass 2 hands each range its first id from
    /// a prefix over the ranges and writes gids, `int_order_` and (when
    /// `first_rows` is given) each new group's first row. False, with nothing
    /// written, when the chunk is not sorted, too small, the deferred index is
    /// no longer valid, or Discovery may not fan out -- the serial loop and
    /// the hashed paths then run as before.
    ///
    /// Generic over the key: `Key` is any strictly ordered value `key_at`
    /// returns (an Int64, or a lexicographic pair), and the state passed in is
    /// that key path's deferred-index state. `resize_order(n)` sizes the
    /// path's group-key vector for `n` groups and `store(gid, key)` fills it.
    template <typename Key, typename KeyAt, typename ResizeOrder, typename StoreOrder>
    auto try_discover_sorted(const KeyAt& key_at, std::size_t rows, std::uint32_t* gids,
                             std::vector<std::size_t>* first_rows, bool& declined,
                             bool index_deferred, std::size_t& serial_groups, Key& max_key,
                             const ResizeOrder& resize_order, const StoreOrder& store) -> bool {
        if (declined || rows < discovery_policy().sorted_min_rows || exec_ == nullptr ||
            on_worker_pool_thread() || !index_deferred || n_groups_ != serial_groups ||
            partitioned_active_ || owned_mode_ ||
            (par_.discovery.decline != physical::FanOutDecline::None && !discovery_single_core())) {
            return false;
        }
        // On one core the passes run here, inline: the sorted check still
        // pays there, because it keeps a distinct-keyed sorted chunk off the
        // single-core locality partitioning, which hashes every row.
        const std::size_t ranges = std::clamp<std::size_t>(
            rows / discovery_policy().sorted_range_rows, 1, par_.discovery.worker_cap * 4);
        const auto range_begin = [&](std::size_t r) { return rows * r / ranges; };
        struct RangeInfo {
            Key first{};
            Key last{};
            std::size_t runs = 0;
        };
        std::vector<RangeInfo> info(ranges);
        std::atomic<bool> unsorted{false};
        const std::size_t workers = std::min(ranges, discovery_workers());
        const auto run = [&](const auto& body) {
            if (workers < 2) {
                body(std::size_t{0});
                return;
            }
            auto batch = process_worker_pool().submit(workers, body);
            batch.wait();
        };
        {
            std::atomic<std::size_t> cursor{0};
            run([&](std::size_t) {
                for (std::size_t r = cursor.fetch_add(1, std::memory_order_relaxed); r < ranges;
                     r = cursor.fetch_add(1, std::memory_order_relaxed)) {
                    const std::size_t begin = range_begin(r);
                    const std::size_t end = range_begin(r + 1);
                    Key prev = key_at(begin);
                    std::size_t runs = 1;
                    for (std::size_t row = begin + 1; row < end; ++row) {
                        const Key key = key_at(row);
                        if (key < prev) {
                            unsorted.store(true, std::memory_order_relaxed);
                            return;
                        }
                        runs += key != prev ? 1 : 0;
                        prev = key;
                        if ((row & 4095U) == 0 && unsorted.load(std::memory_order_relaxed)) {
                            return;
                        }
                    }
                    info[r] = {.first = key_at(begin), .last = prev, .runs = runs};
                }
            });
        }
        if (unsorted.load(std::memory_order_relaxed)) {
            declined = true;
            return false;
        }
        // Join the ranges: each must start at or above where the last ended,
        // and the chunk at or above every key already numbered. A range that
        // starts on the previous range's (or chunk's) last key continues that
        // group rather than opening one.
        const std::size_t groups_before = n_groups_;
        std::vector<std::size_t> first_gid(ranges + 1, groups_before);
        bool continues_prior = false;
        for (std::size_t r = 0; r < ranges; ++r) {
            bool continues = false;
            if (r == 0) {
                if (groups_before != 0) {
                    if (info[0].first < max_key) {
                        declined = true;
                        return false;
                    }
                    continues = info[0].first == max_key;
                    continues_prior = continues;
                }
            } else {
                if (info[r].first < info[r - 1].last) {
                    declined = true;
                    return false;
                }
                continues = info[r].first == info[r - 1].last;
            }
            first_gid[r + 1] = first_gid[r] + info[r].runs - (continues ? 1 : 0);
        }
        const std::size_t total = first_gid[ranges];
        n_groups_ = total;
        serial_groups = total;
        max_key = info[ranges - 1].last;
        resize_order(total);
        size_group_arrays();
        if (first_rows != nullptr) {
            first_rows->resize(total - groups_before);
        }
        {
            std::atomic<std::size_t> cursor{0};
            run([&](std::size_t) {
                for (std::size_t r = cursor.fetch_add(1, std::memory_order_relaxed); r < ranges;
                     r = cursor.fetch_add(1, std::memory_order_relaxed)) {
                    const std::size_t begin = range_begin(r);
                    const std::size_t end = range_begin(r + 1);
                    // The id the range's first run continues, or one before
                    // its first new id; either way `next` is the next new id.
                    const bool continues =
                        r == 0 ? continues_prior : info[r].first == info[r - 1].last;
                    auto gid = static_cast<std::uint32_t>(first_gid[r] - (continues ? 1 : 0));
                    std::size_t next = first_gid[r];
                    // Settle the range boundary once. Keeping row == begin in
                    // the all-row loop inhibited unrolling after unrelated
                    // composite-hash changes (Q18 SF-10, +2.1% at one core).
                    Key prev = key_at(begin);
                    if (!continues) {
                        gid = static_cast<std::uint32_t>(next++);
                        store(gid, prev);
                        if (first_rows != nullptr) {
                            (*first_rows)[gid - groups_before] = begin;
                        }
                    }
                    gids[begin] = gid;
#ifdef __clang__
#pragma clang loop unroll_count(4)
#endif
                    for (std::size_t row = begin + 1; row < end; ++row) {
                        const Key key = key_at(row);
                        if (key != prev) {
                            gid = static_cast<std::uint32_t>(next++);
                            store(gid, key);
                            if (first_rows != nullptr) {
                                (*first_rows)[gid - groups_before] = row;
                            }
                        }
                        gids[row] = gid;
                        prev = key;
                    }
                }
            });
        }
        if (workers >= 2) {
            note_partition_fanout();
        }
        return true;
    }

    /// Discovery runs on the calling core alone: the plan declined fan-out
    /// for want of cores (not for want of rows), or left one worker.
    [[nodiscard]] auto discovery_single_core() const -> bool {
        return par_.discovery.decline == physical::FanOutDecline::SingleCore ||
               (par_.discovery.decline == physical::FanOutDecline::None &&
                par_.discovery.worker_cap < 2);
    }

    /// Workers partitioned discovery splits its passes over.
    [[nodiscard]] auto discovery_workers() const -> std::size_t {
        return discovery_single_core() ? 1 : par_.discovery.worker_cap;
    }

    /// Whether a strided sample of the chunk's keys is mostly distinct, by
    /// their hashes: the high-cardinality signal that makes partitioning pay
    /// on ONE core.
    ///
    /// There it is not parallelism but locality. One table of h2o q10's ~1e7
    /// groups misses cache on nearly every probe (2.3 s of its 2.6 s at one
    /// core); split 16 ways, each partition's table is a 16th of that, and
    /// q10 runs in 0.9 s. Few groups invert it: the one table already sits
    /// in cache, the partition passes are pure overhead, and 1000 groups ran
    /// 120 -> 200 ms. Measured crossover: serial won at ~1e4 groups,
    /// partitioning at ~6e5. Sampled 64k rows at least 80% distinct means
    /// roughly 1.5e5 groups or more. Strided, so sorted input does not
    /// sample one run.
    ///
    /// Distinct is not enough: the serial loop skips the lookup for a row
    /// whose key repeats the row before it, so clustered keys are cheap there
    /// however many groups they make. PDS-H lineitem is stored by
    /// `l_orderkey`, ~4 rows an order: partitioned, q21 at one core ran
    /// 2.8 -> 4.7 s. So each sampled row is also compared with its
    /// predecessor, and more than a quarter repeating keeps the serial loop.
    template <typename HashAt>
    [[nodiscard]] static auto sample_mostly_distinct(std::size_t rows, const HashAt& hash_at)
        -> bool {
        constexpr std::size_t kSample = std::size_t{1} << 16;
        const std::size_t n = std::min(rows, kSample);
        if (n == 0) {
            return false;
        }
        const std::size_t stride = rows / n;  // at least 1
        robin_hood::unordered_flat_set<std::uint64_t> seen;
        seen.reserve(n);
        std::size_t repeats = 0;
        for (std::size_t i = 0; i < n; ++i) {
            // Jittered within the stride: at a fixed offset, runs as long as
            // the stride would always be sampled at their first row and never
            // look like repeats.
            const std::size_t row =
                (i * stride) + (static_cast<std::size_t>((i * 2'654'435'761ULL) >> 7U) % stride);
            const auto hash = static_cast<std::uint64_t>(hash_at(row));
            seen.insert(hash);
            if (row != 0 && static_cast<std::uint64_t>(hash_at(row - 1)) == hash) {
                ++repeats;
            }
        }
        return seen.size() * 5 >= n * 4 && repeats * 4 <= n;
    }

    /// Whether `try_discover_partitioned` would run for a chunk of `rows`, so a
    /// caller with per-row preparation of its own (the generic path hashes
    /// every row first) can skip it when the answer is no. `hash_at(row)` is
    /// the row's key hash, sampled only on one core (`sample_mostly_distinct`).
    template <typename HashAt>
    [[nodiscard]] auto may_discover_partitioned(std::size_t rows, std::size_t min_rows,
                                                bool can_seed, const HashAt& hash_at) const
        -> bool {
        // The Discovery node's worker cap and fan-out permission come from
        // the plan (src/runtime/PARALLELISM.md); the operator keeps only the two
        // checks it alone can make -- is it nested, did this operator's input so
        // far clear the floor. `decline != None` folds in `!exec_->can_fan_out()`
        // (the plan resolves `SingleCore` from it). `min_rows` is still the
        // strategy's: it comes from the resolved Discovery policy, and can be
        // stricter than the phase's minimum across all strategies.
        if (exec_ == nullptr || on_worker_pool_thread()) {
            return false;
        }
        const bool single_core = discovery_single_core();
        if (!single_core && (par_.discovery.decline != physical::FanOutDecline::None ||
                             par_.discovery.worker_cap < 2)) {
            return false;
        }
        if (!partitioned_active_) {
            if (std::max(rows_offered_, rows) < min_rows) {
                return false;
            }
            // Sampled once: a declined stream stays declined, or every chunk
            // of a clustered parquet scan (PDS-H q18) paid for a fresh sample.
            if (single_core &&
                (single_core_sample_declined_ || !sample_mostly_distinct(rows, hash_at))) {
                single_core_sample_declined_ = true;
                return false;
            }
            // Starting part-way through means groups already exist, and they
            // live in the serial index this path neither reads nor writes.
            // They have to be moved across (below) or they would be issued
            // second ids; a caller that cannot hand back their keys cannot
            // start late at all.
            if (n_groups_ > 0 && !can_seed) {
                return false;
            }
        }
        return true;
    }

    template <typename Key, typename Hash, typename Eq = std::equal_to<Key>, typename KeyAt,
              typename ResizeKeys, typename StoreKey, typename KeyOfGroup = NoGroupKeys>
    auto try_discover_partitioned(const KeyAt& key_at, std::size_t rows, std::uint32_t* gids,
                                  std::vector<KeyPartition<Key, Hash, Eq>>& partitions,
                                  const ResizeKeys& resize_keys, const StoreKey& store_key,
                                  std::size_t min_rows, const KeyOfGroup& key_of_group = {})
        -> bool {
        // Below `min_rows` the partition and scatter passes cost more than the
        // serial probe they replace. High cardinality is not checkable up front
        // — it is what discovery is about to find out — so row count is the only
        // gate available, and a low-cardinality run of this size still wins from
        // the smaller per-partition tables.
        //
        // It is a parameter because the break-even is a property of the KEY, not
        // of partitioning: the serial probe a packed key replaces is far more
        // expensive per row than the one an int key replaces, so it pays off
        // sooner. Callers that do not pass it keep the original threshold.
        //
        // Once this path HAS run, every later chunk must take it too, however
        // small. The groups it discovered live in `partitions`, and the serial
        // loops probe `int_index_` / `str_index_`, which this path never
        // populates — so a small trailing chunk falling back would not find the
        // existing groups and would allocate second ids for them. The row gate
        // therefore only guards the first use.
        //
        // The gate counts every row this operator has been OFFERED, not the
        // rows in this call. They were the same number while a source produced
        // one chunk; once it produces six, a per-call gate sees a sixth of the
        // input and declines on a query that plainly qualifies. PDS-H q20 is
        // exactly that: 909k rows over 543k groups, which activated this path
        // as one chunk and lost it entirely as six, taking the aggregate from
        // 50ms to 79ms and the query +23%. The threshold itself is unchanged —
        // lowering it is a measured dead end, because the break-even is set by
        // group CARDINALITY and a low-cardinality run of this size loses.
        constexpr bool can_seed = !std::is_same_v<KeyOfGroup, NoGroupKeys>;
        constexpr bool kRowsOnly = std::is_same_v<StoreKey, StoreFirstRows>;
        static_assert(!(kRowsOnly && can_seed),
                      "seeded groups need their keys kept in the partitions");
        if (!may_discover_partitioned(rows, min_rows, can_seed,
                                      [&](std::size_t row) { return Hash{}(key_at(row)); })) {
            return false;
        }
        // On one core the passes run here, inline: partitioning is then for
        // the cache, not a fan-out, and is counted apart from one.
        const bool single_core = discovery_single_core();
        const DiscoveryRunner pool{single_core ? nullptr : &process_worker_pool()};
        const std::size_t workers = discovery_workers();
        const std::size_t part_count = discovery_partition_count();
        if (single_core) {
            single_core_partitioned_discoveries().fetch_add(1, std::memory_order_relaxed);
        } else {
            note_partition_fanout();
        }
        const std::uint64_t part_mask = part_count - 1;
        if (partitions.size() < part_count) {
            partitions.resize(part_count);
        }

        // Adopt the groups the serial path already discovered, so this path can
        // start on any chunk rather than only the first. Each keeps its
        // existing global id, and `stored` is set past them all: the ordering
        // merge below only visits entries added by the current chunk, so their
        // `first_rows` are never read and the ids handed out here continue
        // after them — which is the same invariant that lets one partitioned
        // chunk follow another.
        if constexpr (can_seed) {
            if (!partitioned_active_ && n_groups_ > 0) {
                late_partitioned_seeds().fetch_add(1, std::memory_order_relaxed);
                Hash hasher;
                for (std::uint32_t gid = 0; gid < static_cast<std::uint32_t>(n_groups_); ++gid) {
                    const auto key = key_of_group(gid);
                    auto& partition = partitions[static_cast<std::size_t>(hasher(key) & part_mask)];
                    partition.index.emplace(Key(key),
                                            static_cast<std::uint32_t>(partition.gids.size()));
                    partition.gids.push_back(gid);
                    partition.first_rows.push_back(0);
                    partition.keys.emplace_back(key);
                }
                for (auto& partition : partitions) {
                    partition.stored = partition.gids.size();
                }
            }
        }

        // Pass 1: partition of every row, and a per-range histogram. Ranges are
        // contiguous so that the scatter below keeps rows in row order within a
        // partition, which is what the ordering argument above depends on.
        const std::size_t ranges = workers;
        const std::size_t grain = (rows + ranges - 1) / ranges;
        part_of_row_.resize(rows);
        std::vector<std::size_t> counts(ranges * part_count, 0);
        using Probe = std::decay_t<decltype(key_at(std::size_t{0}))>;
        constexpr bool kScatterViews = std::is_same_v<Probe, std::string_view>;
        // Any small plain probe key travels the same way: a packed key built
        // from six columns at a sparse row was six cache misses per probe
        // (h2o q10). The generic path's probe is a fat handle; it does not.
        constexpr bool kScatterKeys = std::is_trivially_copyable_v<Probe> && sizeof(Probe) <= 32;
        // Such a key is built once, here, and kept in row order for the
        // scatter: building it again there re-read every key column -- six at
        // h2o q10, ~360 MB a pass over 1e7 rows -- where this reads 8 bytes a
        // row.
        constexpr bool kKeepKeys = kScatterKeys && sizeof(Probe) <= 8;
        // NOLINTNEXTLINE(misc-const-correctness) -- written when kKeepKeys, below
        ::ibex::detail::NoInitVector<Probe> row_keys;
        if constexpr (kKeepKeys) {
            row_keys.resize(rows);
        }
        // Run heads: with the keys kept, only a row whose key differs from the
        // previous row's (or that starts its range) is hashed, scattered and
        // probed; the rest of its run copies its gid in pass 4. That is the
        // serial path's run shortcut, kept across the fan-out. Clustered keys
        // (sorted l_orderkey: four rows a run) otherwise cost this path ~10x
        // the serial path's work, which hashes once per run; on unclustered
        // keys every row is a head and nothing changes. A row that is not a
        // head has no partition written in `part_of_row_`: nothing reads it.
        constexpr bool kRunHeads = kKeepKeys && std::equality_comparable<Probe>;
        // The hashes of the rows of sampled keys (`group_sampled`), per range;
        // pass 3 caps its table reserve by the estimate they give.
        std::vector<std::vector<std::uint64_t>> group_samples(ranges);
        const auto is_head = [&]([[maybe_unused]] std::size_t row,
                                 [[maybe_unused]] std::size_t range_begin) {
            if constexpr (kRunHeads) {
                return row == range_begin || !(row_keys[row] == row_keys[row - 1]);
            } else {
                return true;
            }
        };
        {
            auto batch = pool.submit(ranges, [&](std::size_t r) {
                const std::size_t begin = r * grain;
                const std::size_t end = std::min(rows, begin + grain);
                std::size_t* row_counts = counts.data() + (r * part_count);
                auto& samples = group_samples[r];
                Hash hasher;
                for (std::size_t row = begin; row < end; ++row) {
                    const auto key = key_at(row);
                    if constexpr (kKeepKeys) {
                        row_keys[row] = key;
                    }
                    if constexpr (kRunHeads) {
                        if (row != begin && key == row_keys[row - 1]) {
                            continue;
                        }
                    }
                    const auto hash = static_cast<std::uint64_t>(hasher(key));
                    const auto part = static_cast<std::uint8_t>(hash & part_mask);
                    part_of_row_[row] = part;
                    ++row_counts[part];
                    if (group_sampled(hash)) [[unlikely]] {
                        samples.push_back(hash);
                    }
                }
            });
            batch.wait();
        }

        // Exclusive prefix sum, partition-major then range-major, so each range
        // writes its own slice of each partition without touching a shared
        // cursor.
        std::vector<std::size_t> offsets(ranges * part_count, 0);
        std::vector<std::size_t> part_begin(part_count + 1, 0);
        {
            std::size_t running = 0;
            for (std::size_t p = 0; p < part_count; ++p) {
                part_begin[p] = running;
                for (std::size_t r = 0; r < ranges; ++r) {
                    offsets[(r * part_count) + p] = running;
                    running += counts[(r * part_count) + p];
                }
            }
            part_begin[part_count] = running;
        }

        // Pass 2: scatter row indices into their partition's slice.
        // A string key's view goes along with its row: read here in row
        // order, it costs a sequential pass, where the probe below would
        // otherwise miss on the offsets before it could even prefetch the
        // bytes.
        // NOLINTNEXTLINE(misc-const-correctness) -- written when kScatterKeys, below
        ::ibex::detail::NoInitVector<Probe> scattered_keys;
        // Sized by the heads, which is every row unless kRunHeads found runs.
        const std::size_t scattered = part_begin[part_count];
        scatter_rows_.resize(scattered);
        if constexpr (kScatterKeys) {
            scattered_keys.resize(scattered);
        }
        {
            auto batch = pool.submit(ranges, [&](std::size_t r) {
                const std::size_t begin = r * grain;
                const std::size_t end = std::min(rows, begin + grain);
                std::size_t* cursor = offsets.data() + (r * part_count);
                for (std::size_t row = begin; row < end; ++row) {
                    if (!is_head(row, begin)) {
                        continue;
                    }
                    const std::size_t at = cursor[part_of_row_[row]]++;
                    scatter_rows_[at] = row;
                    if constexpr (kKeepKeys) {
                        scattered_keys[at] = row_keys[row];
                    } else if constexpr (kScatterKeys) {
                        scattered_keys[at] = key_at(row);
                    }
                }
            });
            batch.wait();
        }

        // Which rows start a group, marked by the probe; one byte each, so
        // workers on different partitions never share a write.
        starts_group_.assign(rows, 0);
        // Pass 3: each worker owns whole partitions. Ids assigned here are
        // partition-LOCAL — a plain counter, no atomic — because a global id
        // cannot be handed out in first-occurrence order until every partition
        // has been seen. `gids[row]` therefore holds a local id until pass 4.
        const std::uint64_t row_base = rows_seen_;
        // Each partition's group estimate from pass 1's key sample. A few
        // hundred hashes per million rows, so this stays on the calling
        // thread.
        std::vector<std::size_t> group_estimate(part_count);
        {
            std::vector<std::vector<std::uint64_t>> by_part(part_count);
            for (const auto& samples : group_samples) {
                for (const std::uint64_t hash : samples) {
                    by_part[hash & part_mask].push_back(hash);
                }
            }
            for (std::size_t p = 0; p < part_count; ++p) {
                group_estimate[p] = estimate_groups(by_part[p], part_begin[p + 1] - part_begin[p]);
            }
        }
        {
            std::atomic<std::size_t> cursor{0};
            auto batch = pool.submit(std::min(workers, part_count), [&](std::size_t) {
                for (std::size_t p = cursor.fetch_add(1, std::memory_order_relaxed); p < part_count;
                     p = cursor.fetch_add(1, std::memory_order_relaxed)) {
                    auto& partition = partitions[p];
                    const std::size_t part_end = part_begin[p + 1];
                    // Once a sample of this partition's rows shows most of
                    // them start groups (h2o q10: nearly all ~1e7 rows do),
                    // size its tables for the rest at that rate, so they do
                    // not regrow and rehash on the way there. A
                    // low-cardinality partition never trips it, so nothing is
                    // reserved per row there.
                    //
                    // That rate can be far too high: {l_partkey, l_suppkey}
                    // repeats ~7.5 times, but far apart, so nearly every one
                    // of a partition's first rows is new and the old
                    // extrapolation reserved ~7.5x the groups (lineitem SF-10,
                    // 2 cores: 3.3 s, against 2.0 s with no reserve at all).
                    // The key sample from pass 1 sees the whole partition;
                    // with enough of it, it caps the reserve.
                    constexpr std::size_t kReserveSample = 1024;
                    const std::size_t sample_end = part_begin[p] + kReserveSample;
                    const std::size_t held_at_start = partition.gids.size();
                    for (std::size_t i = part_begin[p]; i < part_end; ++i) {
                        if (i == sample_end && part_end - i > 4 * kReserveSample) {
                            const std::size_t fresh = partition.gids.size() - held_at_start;
                            if (fresh * 2 > kReserveSample) {
                                const std::size_t estimate = group_estimate[p];
                                const std::size_t more =
                                    std::min((part_end - i) * fresh / kReserveSample,
                                             estimate > fresh ? estimate - fresh : 0);
                                const std::size_t total = partition.gids.size() + more;
                                partition.index.reserve(total);
                                partition.gids.reserve(total);
                                if constexpr (!kRowsOnly) {
                                    partition.first_rows.reserve(total);
                                    partition.keys.reserve(total);
                                }
                            }
                        }
                        // The generic key reads every key column at its row
                        // (and the row's hash) to probe and again to store a
                        // new group: several misses per row. Fetch the columns
                        // 32 rows ahead, and 16 ahead the text their offsets
                        // point at, by then in cache.
                        if constexpr (std::is_same_v<Probe, GenericRowProbe>) {
                            if (i + 32 < part_end) {
                                const std::size_t ahead = scatter_rows_[i + 32];
                                ::ibex::detail::prefetch(row_hashes_.data() + ahead);
                                prefetch_key_row(*key_at(ahead).cols, ahead, false);
                            }
                            if (i + 16 < part_end) {
                                const std::size_t ahead = scatter_rows_[i + 16];
                                prefetch_key_row(*key_at(ahead).cols, ahead, true);
                            }
                        }
                        // A partition's rows are ascending but sparse, so a
                        // string key's bytes are a cache miss per row: fetch
                        // the key a few rows ahead while probing this one.
                        if constexpr (kScatterViews) {
                            constexpr std::size_t kAhead = 16;
                            if (i + kAhead < part_end) {
                                ::ibex::detail::prefetch(scattered_keys[i + kAhead].data());
                            }
                        }
                        const std::size_t row = scatter_rows_[i];
                        // `auto`, not `Key`: the probe type may be a view onto
                        // the key column (strings), and materializing an owning
                        // key per ROW rather than per GROUP is the whole cost
                        // this path exists to avoid.
                        const auto key = [&] {
                            if constexpr (kScatterKeys) {
                                return scattered_keys[i];
                            } else {
                                return key_at(row);
                            }
                        }();
                        const auto it = partition.index.find(key);
                        std::uint32_t local{};
                        if (it == partition.index.end()) {
                            local = static_cast<std::uint32_t>(partition.gids.size());
                            // The kept key is copied from the one just
                            // inserted rather than built from the probe a
                            // second time: for a key that owns a heap
                            // allocation (the generic path's), that is one
                            // build per group instead of two.
                            Key owned = [&] {
                                if constexpr (std::is_same_v<Key, std::string_view>) {
                                    return partition.arena.intern(key);
                                } else {
                                    return Key(key);
                                }
                            }();
                            [[maybe_unused]] const auto inserted =
                                partition.index.emplace(std::move(owned), local).first;
                            partition.gids.push_back(0);  // filled below, in order
                            starts_group_[row] = 1;
                            if constexpr (!kRowsOnly) {
                                partition.first_rows.push_back(row_base + row);
                                partition.keys.emplace_back(inserted->first);
                            }
                        } else {
                            local = it->second;
                        }
                        gids[row] = local;
                    }
                }
            });
            batch.wait();
        }

        // Number this chunk's new groups in first-occurrence order, so that gid
        // order IS that order and nothing downstream has to compensate.
        //
        // Emitting in discovery order and permuting at the end was tried first
        // and is a trap: the permutation turns the emit's sequential walk of the
        // slot array into a random gather, which on q18's 1.5m-group aggregate
        // cost more than the parallel discovery saved (+25% median). Paying one
        // ordered pass here instead keeps every later pass sequential.
        //
        // The order is read off the rows: the probe marked every row that
        // started a group (`starts_group_`). Each range counts its starters, a prefix
        // over ranges gives each range its first id, and a second scan hands
        // the ids out in row order -- every new group is numbered by the one
        // range holding its first row, so nothing is shared. This replaced a
        // P-way merge over the partitions' first rows, which cost O(groups x
        // partitions) on one thread and was why the partitions were capped at
        // the worker count. Groups carried over from earlier chunks keep their
        // ids: a group first seen in a later chunk necessarily has a later
        // first row, so appending after them preserves the global order.
        const std::size_t base = n_groups_;
        {
            const std::uint8_t* starts = starts_group_.data();
            const auto starts_group = [&](std::size_t row) { return starts[row] != 0; };
            std::vector<std::size_t> starters(ranges + 1, 0);
            auto count = pool.submit(ranges, [&](std::size_t r) {
                const std::size_t begin = r * grain;
                const std::size_t end = std::min(rows, begin + grain);
                std::size_t n = 0;
                for (std::size_t row = begin; row < end; ++row) {
                    n += starts_group(row) ? 1 : 0;
                }
                starters[r + 1] = n;
            });
            count.wait();
            for (std::size_t r = 0; r < ranges; ++r) {
                starters[r + 1] += starters[r];
            }
            n_groups_ = base + starters[ranges];
            size_group_arrays();
            // The caller's gid-indexed key vector has to cover the ids about
            // to be handed out before any of them is written back.
            resize_keys(n_groups_);
            auto number = pool.submit(ranges, [&](std::size_t r) {
                const std::size_t begin = r * grain;
                const std::size_t end = std::min(rows, begin + grain);
                auto next = static_cast<std::uint32_t>(base + starters[r]);
                for (std::size_t row = begin; row < end; ++row) {
                    if (starts_group(row)) {
                        if constexpr (kRowsOnly) {
                            (*store_key.rows)[next - store_key.first_gid] = row;
                        }
                        partitions[part_of_row_[row]].gids[gids[row]] = next++;
                    }
                }
            });
            number.wait();
        }
        if constexpr (kRowsOnly) {
            for (auto& partition : partitions) {
                partition.stored = partition.gids.size();
            }
        } else {
            // Every `store_key` writes only its own gid's entries, so
            // partitions are written back in parallel: at 5M string groups
            // this copy alone was ~50 ms serial.
            std::atomic<std::size_t> cursor{0};
            auto batch = pool.submit(std::min(workers, part_count), [&](std::size_t) {
                for (std::size_t p = cursor.fetch_add(1, std::memory_order_relaxed); p < part_count;
                     p = cursor.fetch_add(1, std::memory_order_relaxed)) {
                    auto& partition = partitions[p];
                    for (std::size_t i = partition.stored; i < partition.gids.size(); ++i) {
                        // The third argument is the group's first row WITHIN
                        // THIS CHUNK. Only entries from `stored` on are
                        // visited, and those are exactly the groups this call
                        // discovered, so their first row is always local and
                        // `row_base` recovers it. A packed key is not
                        // invertible on its own -- the packed path uses this
                        // row to read the original column values back.
                        store_key(partition.keys[i], partition.gids[i],
                                  static_cast<std::size_t>(partition.first_rows[i] - row_base));
                    }
                    partition.stored = partition.gids.size();
                }
            });
            batch.wait();
        }

        // Pass 4: local id -> global gid. The partition a row belongs to is
        // already recorded, so this is a lookup, not a re-probe.
        {
            auto batch = pool.submit(ranges, [&](std::size_t r) {
                const std::size_t begin = r * grain;
                const std::size_t end = std::min(rows, begin + grain);
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (kRunHeads) {
                        if (!is_head(row, begin)) {
                            gids[row] = gids[row - 1];  // global already: row - 1 is earlier
                            continue;
                        }
                    }
                    gids[row] = partitions[part_of_row_[row]].gids[gids[row]];
                }
            });
            batch.wait();
        }
        rows_seen_ += rows;
        partitioned_active_ = true;
        return true;
    }

    /// Date and Timestamp keep their first/last/min/max in the integer slot,
    /// as days and nanoseconds: both order exactly as those integers do.
    [[nodiscard]] static auto is_temporal(ExprType kind) noexcept -> bool {
        return kind == ExprType::Date || kind == ExprType::Timestamp;
    }
    [[nodiscard]] static auto temporal_raw(const ColumnValue& column, std::size_t row)
        -> std::int64_t {
        if (const auto* dates = std::get_if<Column<Date>>(&column)) {
            return (*dates)[row].days;
        }
        return std::get<Column<Timestamp>>(column)[row].nanos;
    }
    static void keep_temporal(AggSlotCore& slot, ir::AggFunc func, std::int64_t value) {
        switch (func) {
            case ir::AggFunc::First:
                if (!slot.present()) {
                    slot.int_value = value;
                }
                break;
            case ir::AggFunc::Last:
                slot.int_value = value;
                break;
            case ir::AggFunc::Min:
                slot.int_value = slot.present() ? std::min(slot.int_value, value) : value;
                break;
            case ir::AggFunc::Max:
                slot.int_value = slot.present() ? std::max(slot.int_value, value) : value;
                break;
            default:
                return;
        }
        slot.mark_present();
    }

    /// Grow every per-group array (slots and scratch) to `n_groups_`.
    void size_group_arrays() {
        const auto tail = flat_slots_.grow_uninitialized(n_groups_ * n_aggs_);
        if (!fill_slots_parallel(tail)) {
            SlotArray<AggSlotCore>::fill_default(tail);
        }
        if (scratch_stride_ != 0) {
            scratch_.resize(n_groups_ * scratch_stride_, 0.0);
        }
    }

    /// Zero a freshly grown slot tail across workers. Returns false when the
    /// tail is too small to be worth a batch — which is every call from
    /// `alloc_group`, where the tail is one slot — and the caller fills it
    /// serially.
    ///
    /// Worth threading only because on fresh pages the cost is first-touch page
    /// faults, not bytes. The kernel's fault path serializes, so eight threads
    /// buy about 1.3x: a small win, not a lever.
    auto fill_slots_parallel(std::span<AggSlotCore> tail) -> bool {
        // Sized so the batch (a submit plus a join) stays small against the
        // work. Below a few megabytes the serial memset is already
        // bandwidth-bound and has no faults left to hide.
        if (tail.size() * sizeof(AggSlotCore) < phase_policy().slot_init_min_bytes) {
            return false;
        }
        if (exec_ == nullptr || par_.accumulation.decline != physical::FanOutDecline::None ||
            on_worker_pool_thread()) {
            return false;
        }
        auto& pool = process_worker_pool();
        const std::size_t threads = std::min(std::size_t{16}, par_.accumulation.worker_cap);
        if (threads < 2) {
            return false;
        }
        const std::size_t grain = (tail.size() + threads - 1) / threads;
        auto batch = pool.submit(threads, [&](std::size_t t) {
            const std::size_t begin = t * grain;
            if (begin >= tail.size()) {
                return;
            }
            const std::size_t end = std::min(tail.size(), begin + grain);
            SlotArray<AggSlotCore>::fill_default(tail.subspan(begin, end - begin));
        });
        batch.wait();
        return true;
    }

    auto alloc_group() -> std::uint32_t {
        auto gid = static_cast<std::uint32_t>(n_groups_);
        ++n_groups_;
        size_group_arrays();
        return gid;
    }

    /// Seed `group_keys_`/`key_index_` (the generic path's state) with `n`
    /// groups a fast path already discovered, in the same first-seen order
    /// the fast path used -- so gid `i` here matches the gid `flat_slots_`/
    /// `scratch_` already hold data for at index `i`. `key_at` builds the
    /// full `Key` (every fast path here stores raw values only, never a
    /// null, so every migrated `Key` has an empty null mask).
    ///
    /// Hashing goes through `hash_key_value`, which is defined to agree with
    /// `hash_key_row` on every value both can express -- the invariant this
    /// whole migration rests on: a later chunk's row-based probe and a
    /// migrated group's stored hash must land the same value in the same
    /// slot. `KeyRowIndex::rehash` reproduces the exact open-address
    /// placement `find_or_insert` would have made one row at a time, so a
    /// batch reseed and an incremental build agree on where every group ends
    /// up.
    template <typename KeyAt>
    void seed_generic_index_from_keys(std::size_t n, const KeyAt& key_at) {
        group_keys_.reserve(group_keys_.size() + n);
        key_index_.hashes.reserve(key_index_.hashes.size() + n);
        for (std::size_t i = 0; i < n; ++i) {
            const Key key = key_at(i);
            key_index_.hashes.push_back(hash_key_value(key));
            group_keys_.push_key(key);
        }
        std::size_t capacity = 1024;
        while (capacity * 7 < key_index_.hashes.size() * 10) {
            capacity *= 2;
        }
        key_index_.rehash(capacity);
    }

    /// A single `int_key_kind_`-typed raw value, as a `ScalarValue` matching
    /// what `push_key_value` would have built for the equivalent column.
    static auto scalar_of_int_key(IntKeyKind kind, std::int64_t raw) -> ScalarValue {
        switch (kind) {
            case IntKeyKind::Date:
                return Date{.days = static_cast<std::int32_t>(raw)};
            case IntKeyKind::Ts:
                return Timestamp{.nanos = raw};
            case IntKeyKind::Bool:
                return raw != 0;
            case IntKeyKind::Int64:
            case IntKeyKind::Cat:
                break;
        }
        return raw;
    }

    /// Fold the single-int fast path's raw values (int64 / Date / Timestamp,
    /// as `process_rows_int` stores them) into the generic grouping path when
    /// a later chunk brings a validity bitmap the fast path cannot express.
    /// The accumulated slots stay put -- only the key->gid lookup is rebuilt.
    void migrate_int_fast_path_to_generic() {
        seed_generic_index_from_keys(n_groups_, [&](std::size_t i) {
            Key key;
            key.values.push_back(scalar_of_int_key(int_key_kind_, int_order_[i]));
            if (i == int_null_gid_) {
                key.set_null(0);
            }
            return key;
        });
        int_fast_path_ = false;
    }

    /// Same migration as `migrate_int_fast_path_to_generic`, for the
    /// single-string fast path's `str_order_`.
    void migrate_str_fast_path_to_generic() {
        seed_generic_index_from_keys(n_groups_, [&](std::size_t i) {
            Key key;
            key.values.emplace_back(std::string(str_order_[i]));
            return key;
        });
        str_fast_path_ = false;
    }

    /// A packed all-Categorical layout can outgrow its reserved bits.
    /// Recover the original codes in gid order, then seed the sparse index
    /// from those codes. The old packed partitions cannot be probed with the
    /// new key representation.
    auto try_migrate_packed_to_cat_codes(const std::vector<const ColumnEntry*>& entries) -> bool {
        const std::size_t arity = entries.size();
        std::vector<const Column<Categorical>::code_type*> key_codes(arity);
        for (std::size_t c = 0; c < arity; ++c) {
            const auto& cat = std::get<Column<Categorical>>(group_templates_[c]);
            if (std::get<Column<Categorical>>(*entries[c]->column).dictionary_identity() !=
                cat.dictionary_identity()) {
                return false;
            }
            if (n_groups_ != 0) {
                key_codes[c] = group_keys_.cat_codes_against(c, cat.dictionary_identity());
                if (key_codes[c] == nullptr) {
                    return false;
                }
            }
        }
        multi_cat_codes_flat_.resize(n_groups_ * arity);
        multi_cat_nullable_.resize(arity, 0U);
        for (std::size_t gid = 0; gid < n_groups_; ++gid) {
            const auto mask = group_keys_.null_mask(gid);
            for (std::size_t c = 0; c < arity; ++c) {
                const bool is_null = c < kMaxKeyColumns && (mask & (std::uint64_t{1} << c)) != 0;
                multi_cat_codes_flat_[(gid * arity) + c] = is_null ? -1 : key_codes[c][gid];
                multi_cat_nullable_[c] |= static_cast<std::uint8_t>(is_null);
            }
            multi_cat_any_nullable_ = multi_cat_any_nullable_ || mask != 0;
        }
        group_keys_ = {};
        reset_packed_discovery();
        cat_fast_path_ = true;
        multi_dense_ = false;
        return true;
    }

    void reset_packed_discovery() {
        packed64_ = {};
        packed128_ = {};
        packed256_ = {};
        encoder_ = {};
        packed_fast_path_ = false;
        partitioned_active_ = false;
    }

    /// Fold the paired-int fast path's raw values (`pair_order_`, one
    /// `int64`/`Date`/`Timestamp`/categorical-code pair per group) into the
    /// generic grouping path. `int_key_kind_`/`int_key_kind_b_` name each
    /// column's type; a `Cat` column's code decodes through the matching
    /// `group_templates_` entry exactly as the single/multi categorical
    /// migration does.
    void migrate_pair_int_fast_path_to_generic() {
        const auto scalar_at = [&](IntKeyKind kind, std::size_t col_index,
                                   std::int64_t raw) -> ScalarValue {
            if (kind == IntKeyKind::Cat) {
                const auto& dict =
                    std::get<Column<Categorical>>(group_templates_[col_index]).dictionary();
                return std::string(dict[static_cast<std::size_t>(raw)]);
            }
            return scalar_of_int_key(kind, raw);
        };
        seed_generic_index_from_keys(n_groups_, [&](std::size_t i) {
            Key key;
            key.values.reserve(2);
            key.values.push_back(scalar_at(int_key_kind_, 0, pair_order_[i].first));
            key.values.push_back(scalar_at(int_key_kind_b_, 1, pair_order_[i].second));
            return key;
        });
        pair_int_fast_path_ = false;
    }

    /// Fold the packed (3+ key) fast path into the generic grouping path.
    ///
    /// Unlike every other fast path here, this one needs no decode at all:
    /// `process_rows_packed` already writes each group's full key into
    /// `group_keys_` from the ROW (see its comment -- the packed word is
    /// used only for the FAST lookup, never as the group's stored identity),
    /// so `group_keys_` is already exactly what the generic path expects.
    /// Only `key_index_`, which hashes packed words rather than keys, needs
    /// rebuilding from what is already there.
    void migrate_packed_fast_path_to_generic(const std::vector<KeyCol>& cols) {
        key_index_.hashes.clear();
        key_index_.hashes.reserve(group_keys_.size());
        for (std::size_t gid = 0; gid < group_keys_.size(); ++gid) {
            key_index_.hashes.push_back(group_keys_.hash(gid, cols));
        }
        std::size_t capacity = 1024;
        while (capacity * 7 < key_index_.hashes.size() * 10) {
            capacity *= 2;
        }
        key_index_.rehash(capacity);
        packed_layout_missed_ = true;
        packed_fast_path_ = false;
    }

    // ── Multi-key categorical index, keyed on the code tuple ──────────────────
    //
    // Groups are identified by the codes themselves (stored in
    // multi_cat_codes_flat_), verified on every hit. The Cartesian cell is only
    // a usable identity while the stride product fits in 64 bits; this does not
    // care, and it survives dictionary growth without a rebuild.
    static auto hash_codes(const Column<Categorical>::code_type* codes, std::size_t n)
        -> std::uint64_t {
        // Each code is folded in by a multiply, not boost's `hash_combine`
        // (`key_hash_mix`) over the code itself: over small dense integers that
        // combine collides EXACTLY, not just in the low bits, so no finalizer
        // can separate the keys. h2o's {id1, id3} (100 x 100k codes) gave
        // 106k distinct hashes for 6.3M groups -- ~90 probes a row, 10.6 s for
        // 10M rows, 60% of it comparing codes. The multiply keeps every key
        // distinct (6.3M hashes, 2.5 probes a row). Finalized because this
        // index masks the LOW bits to pick a slot and probes linearly. Nothing
        // outside this index consumes the value, so unlike the three in
        // `interpreter_internal.hpp` it has no agreement to maintain.
        std::uint64_t seed = 0;
        for (std::size_t i = 0; i < n; ++i) {
            seed = ((seed ^ static_cast<std::uint64_t>(static_cast<std::uint32_t>(codes[i]))) *
                    0x9e3779b97f4a7c15ULL) +
                   0x632be59bd9b4e019ULL;
        }
        return key_hash_finalize(seed);
    }

    [[nodiscard]] auto codes_of_group(std::size_t group, std::size_t n_keys) const
        -> const Column<Categorical>::code_type* {
        return multi_cat_codes_flat_.data() + (group * n_keys);
    }

    void multi_cat_rehash_slots(std::size_t capacity, std::size_t n_keys) {
        multi_cat_slots_.assign(capacity, 0U);
        const std::size_t mask = capacity - 1;
        for (std::size_t group = 0; group < n_groups_; ++group) {
            std::size_t probe =
                static_cast<std::size_t>(hash_codes(codes_of_group(group, n_keys), n_keys)) & mask;
            while (multi_cat_slots_[probe] != 0) {
                probe = (probe + 1) & mask;
            }
            multi_cat_slots_[probe] = static_cast<std::uint32_t>(group) + 1;
        }
    }

    /// Rebuild the index from the groups already collected — used when the
    /// dense array gives up, and to seed the table on first use.
    void multi_cat_rehash_groups() {
        const std::size_t n_keys = n_groups_ == 0 ? 0 : multi_cat_codes_flat_.size() / n_groups_;
        std::size_t capacity = 1024;
        while ((n_groups_ * 10) > (capacity * 7)) {
            capacity *= 2;
        }
        multi_cat_rehash_slots(capacity, n_keys);
    }

    template <typename NewGroup>
    auto multi_cat_find_or_insert(const Column<Categorical>::code_type* codes, std::size_t n_keys,
                                  NewGroup&& new_group) -> std::uint32_t {
        const std::uint64_t hash = hash_codes(codes, n_keys);
        const std::size_t mask = multi_cat_slots_.size() - 1;
        std::size_t probe = static_cast<std::size_t>(hash) & mask;
        while (true) {
            const std::uint32_t slot = multi_cat_slots_[probe];
            if (slot == 0) {
                const std::uint32_t gid = std::forward<NewGroup>(new_group)();
                multi_cat_slots_[probe] = gid + 1;
                if ((n_groups_ * 10) > (multi_cat_slots_.size() * 7)) {
                    multi_cat_rehash_slots(multi_cat_slots_.size() * 2, n_keys);
                }
                return gid;
            }
            const std::uint32_t gid = slot - 1;
            if (std::equal(codes, codes + n_keys, codes_of_group(gid, n_keys))) {
                return gid;
            }
            probe = (probe + 1) & mask;
        }
    }

    /// The Cartesian-cell layout for a multi-key Categorical group-by.
    ///
    /// cell = c0*s0 + c1*s1 + ... with s_{n-1} = 1, so a tuple of codes is one
    /// dense number. It only identifies a tuple while the stride product fits
    /// in 64 bits: past that the multiply wraps, distinct tuples collide, and
    /// `total_cells` itself wraps -- a product of exactly 2^64 (16 keys of 16
    /// values, say) lands on 0, which would pass a dense-array bound and index
    /// a zero-length array. `dense_possible` is false when that happens, and
    /// the hash path, which identifies a group by its codes rather than by a
    /// cell, takes over.
    ///
    /// Computed once per chunk and shared by the fused parallel path and the
    /// serial loops, so the two cannot disagree about what a cell is.
    ///
    /// A `nullable` column has one more cell than codes, the last, for its
    /// null rows; a group's stored code for it is -1. Empty means none is.
    struct CatCellPlan {
        std::vector<std::uint64_t> dict_sizes;
        std::vector<std::uint64_t> strides;
        std::vector<std::uint8_t> nullable;
        std::uint64_t total_cells = 1;
        bool dense_possible = false;
    };

    [[nodiscard]] static auto cat_cell_plan(const std::vector<const Column<Categorical>*>& cols,
                                            const std::vector<std::uint8_t>& nullable = {})
        -> CatCellPlan {
        CatCellPlan plan;
        const std::size_t n_keys = cols.size();
        plan.dict_sizes.resize(n_keys);
        plan.strides.resize(n_keys);
        plan.nullable = nullable;
        for (std::size_t c = 0; c < n_keys; ++c) {
            plan.dict_sizes[c] = static_cast<std::uint64_t>(cols[c]->dictionary_size());
            if (!nullable.empty() && nullable[c] != 0U) {
                plan.dict_sizes[c] += 1;  // the null cell, last
            } else if (plan.dict_sizes[c] == 0) {
                plan.dict_sizes[c] = 1;  // avoid stride collapse
            }
        }
        std::uint64_t stride = 1;
        bool overflow = false;
        for (int ci = static_cast<int>(n_keys) - 1; ci >= 0; --ci) {
            plan.strides[static_cast<std::size_t>(ci)] = stride;
            const std::uint64_t size = plan.dict_sizes[static_cast<std::size_t>(ci)];
            if (stride > std::numeric_limits<std::uint64_t>::max() / size) {
                overflow = true;
                break;
            }
            stride *= size;
        }
        plan.total_cells = stride;
        plan.dense_possible = !overflow && plan.total_cells <= kDenseCellLimit;
        return plan;
    }

    /// The cell of group `g`, from the codes it was created with.
    [[nodiscard]] auto cat_cell_of_group(const CatCellPlan& plan, std::size_t g) const
        -> std::uint64_t {
        const std::size_t n_keys = plan.strides.size();
        std::uint64_t cell = 0;
        for (std::size_t c = 0; c < n_keys; ++c) {
            const auto code = multi_cat_codes_flat_[(g * n_keys) + c];
            const std::uint64_t index =
                code < 0 ? plan.dict_sizes[c] - 1 : static_cast<std::uint64_t>(code);
            cell += index * plan.strides[c];
        }
        return cell;
    }

    /// Rebuild the cell -> gid array when a chunk introduced new dictionary
    /// entries. Rare: Categorical dicts are usually stable.
    ///
    /// The strides alone do not tell. A key's stride is the product of the
    /// dictionary sizes AFTER it, so growing the FIRST key's dictionary adds
    /// cells without moving any stride: `{f, s}` with |f| 3 -> 4 and |s| = 2
    /// keeps strides {2, 1} while the cells go 6 -> 8. Checking only the
    /// strides left the array at 6 and indexed the new value's cells past its
    /// end -- the rows of a key value first seen in a later chunk landed in
    /// another group or vanished.
    void ensure_multi_cat_dense(const CatCellPlan& plan) {
        if (multi_cat_strides_ == plan.strides &&
            multi_cat_cell_dense_.size() >= static_cast<std::size_t>(plan.total_cells)) {
            return;
        }
        multi_cat_cell_dense_.assign(static_cast<std::size_t>(plan.total_cells), kNoGid);
        for (std::size_t g = 0; g < n_groups_; ++g) {
            // The dense plan is bounded by kDenseCellLimit, including on wasm32.
            multi_cat_cell_dense_[static_cast<std::size_t>(cat_cell_of_group(plan, g))] =
                static_cast<std::uint32_t>(g);
        }
        multi_cat_strides_ = plan.strides;
    }

    /// Cells of rows [begin, end) from their key codes: `sum_i code_i * s_i`.
    static void fill_multi_cat_cells(const std::vector<const Column<Categorical>::code_type*>& raws,
                                     const std::vector<std::uint64_t>& strides,
                                     std::uint32_t* cells, std::size_t begin, std::size_t end) {
        const std::size_t n_keys = raws.size();
        if (n_keys == 2) {
            const auto* k0 = raws[0];
            const auto* k1 = raws[1];
            const std::uint64_t s0 = strides[0];
            const std::uint64_t s1 = strides[1];
            for (std::size_t row = begin; row < end; ++row) {
                cells[row] = static_cast<std::uint32_t>((static_cast<std::uint64_t>(k0[row]) * s0) +
                                                        (static_cast<std::uint64_t>(k1[row]) * s1));
            }
            return;
        }
        for (std::size_t row = begin; row < end; ++row) {
            std::uint64_t cell = 0;
            for (std::size_t c = 0; c < n_keys; ++c) {
                cell += static_cast<std::uint64_t>(raws[c][row]) * strides[c];
            }
            cells[row] = static_cast<std::uint32_t>(cell);
        }
    }

    /// Allocate the group for `cell` under `plan`. The cell is invertible:
    /// c_i = (cell / s_i) % dict_size_i.
    auto new_multi_cat_group(const CatCellPlan& plan, std::size_t cell) -> std::uint32_t {
        for (std::size_t c = 0; c < plan.strides.size(); ++c) {
            const std::uint64_t code =
                (static_cast<std::uint64_t>(cell) / plan.strides[c]) % plan.dict_sizes[c];
            const bool null =
                !plan.nullable.empty() && plan.nullable[c] != 0U && code == plan.dict_sizes[c] - 1;
            multi_cat_codes_flat_.push_back(
                null ? Column<Categorical>::code_type{-1}
                     : static_cast<Column<Categorical>::code_type>(code));
        }
        return alloc_group();
    }

    /// Multi-key Categorical, fused and parallel -- the same private-slot pass
    /// the single-key path uses, over the Cartesian cell instead of the code.
    ///
    /// Without it a multi-key Categorical group-by ran a SERIAL discovery pass
    /// that wrote a gid per row, and then a second parallel pass that read it
    /// back: two passes and two pool barriers per chunk over the same rows, on
    /// top of materializing a gid array nothing else wanted. PDS-H q01 is 47M
    /// rows by `{l_returnflag, l_linestatus}` -- 6 cells -- and spent every one
    /// of its chunks that way.
    auto try_process_rows_cat_multi_parallel(
        const std::vector<const Column<Categorical>*>& cat_cols,
        const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows,
        const CatCellPlan& plan) -> bool {
        if (rows == 0 || !aggs_are_slot_combinable(accumulation_can_fan_out() ||
                                                   worker_emission_.partial != nullptr)) {
            return false;
        }
        const auto n_cells = static_cast<std::size_t>(plan.total_cells);
        const std::size_t morsels = dense_morsel_count(n_cells, rows);
        if (morsels == 0) {
            return false;
        }
        ensure_multi_cat_dense(plan);
        if (scan_sink_active_) {
            // The worker cut its morsels from the same row count, but sized them
            // against its unit-local cell count; the merge is only the same
            // arithmetic as accumulating here if both cuts agree.
            if (auto partial = std::move(worker_emission_.partial);
                partial != nullptr && partial->rows == rows &&
                partial->partials.morsels == morsels) {
                std::vector<const Column<Categorical>::code_type*> raws(cat_cols.size());
                for (std::size_t c = 0; c < cat_cols.size(); ++c) {
                    raws[c] = cat_cols[c]->codes_data();
                }
                merge_worker_dense_partial(
                    *partial, plan, agg_entries,
                    [&](std::size_t c, std::size_t row) { return raws[c][row]; });
                return true;
            }
        }

        std::vector<const Column<Categorical>::code_type*> raws(cat_cols.size());
        for (std::size_t c = 0; c < cat_cols.size(); ++c) {
            raws[c] = cat_cols[c]->codes_data();
        }
        multi_cat_cells_.resize(rows);
        auto* cells = multi_cat_cells_.data();
        run_dense_fused(
            cells, n_cells, agg_entries, rows, multi_cat_cell_dense_, morsels,
            [&](std::size_t begin, std::size_t end) {
                // Computed on the morsel's own worker, into its own slice.
                fill_multi_cat_cells(raws, plan.strides, cells, begin, end);
            },
            [&](std::size_t cell) { return new_multi_cat_group(plan, cell); });
        return true;
    }

    /// Fold a worker's partial for this chunk into the groups. Its slots are
    /// indexed by unit-local cells; each cell's shared codes -- `code_at(key,
    /// row)` -- are read at the row where the worker first saw it, which gives
    /// the cell the synchronous path would have used. Same morsels, same
    /// first-occurrence order, same combine order: the same answer.
    template <typename CodeAt>
    void merge_worker_dense_partial(const WorkerDensePartial& worker, const CatCellPlan& plan,
                                    const std::vector<const ColumnEntry*>& agg_entries,
                                    const CodeAt& code_at) {
        const std::size_t n_keys = plan.strides.size();
        auto new_group = [&](std::size_t cell) { return new_multi_cat_group(plan, cell); };
        merge_dense_partials(worker.partials, multi_cat_cell_dense_, new_group, agg_entries,
                             [&](std::size_t m, std::size_t k, std::size_t /*local*/) {
                                 const std::size_t row = worker.first_rows[m][k];
                                 std::uint64_t cell = 0;
                                 for (std::size_t c = 0; c < n_keys; ++c) {
                                     cell += static_cast<std::uint64_t>(code_at(c, row)) *
                                             plan.strides[c];
                                 }
                                 return static_cast<std::size_t>(cell);
                             });
    }

    /// The key columns the scan pipeline may leave over each unit's own
    /// dictionary once this operator merges worker partials: every group key
    /// that is not also an aggregate's input, which would read all its rows.
    [[nodiscard]] auto untranslatable_key_columns() const -> std::vector<std::size_t> {
        if (!columns_.has_value()) {
            return {};
        }
        const physical::AggregateColumnMapping& cols = *columns_;
        std::vector<std::size_t> keys;
        keys.reserve(cols.group_by.size());
        for (const std::size_t index : cols.group_by) {
            if (std::ranges::find(cols.aggregate_inputs, std::optional<std::size_t>{index}) ==
                cols.aggregate_inputs.end()) {
                keys.push_back(index);
            }
        }
        return keys;
    }

    /// Check the untranslated key columns the pipeline emitted with this
    /// chunk, and translate them now unless this chunk is headed for the one
    /// path that does not read them (`try_merge_untranslated_keys`).
    auto settle_deferred_translation(const Chunk& chunk) -> std::optional<std::string> {
        if (worker_emission_.deferred.empty()) {
            return std::nullopt;
        }
        bool keys_valid = true;
        for (const auto& deferred : worker_emission_.deferred) {
            const Column<Categorical>* local =
                deferred.column < chunk.columns.size()
                    ? std::get_if<Column<Categorical>>(chunk.columns[deferred.column].column.get())
                    : nullptr;
            if (local == nullptr || local->dictionary_size() != deferred.remap.size()) {
                return "physical aggregate: an untranslated key column does not match its remap";
            }
        }
        if (!columns_.has_value()) {
            keys_valid = false;
        } else {
            for (const std::size_t index : columns_->group_by) {
                keys_valid = keys_valid && index < chunk.columns.size() &&
                             !chunk.columns[index].validity.has_value();
            }
        }
        if (!scan_sink_active_ || !on_worker_partial_path() || !keys_valid ||
            worker_emission_.partial == nullptr || worker_emission_.partial->rows != chunk.rows()) {
            if (auto error = translate_deferred_keys(); error.has_value()) {
                return error;
            }
        }
        return std::nullopt;
    }

    /// The per-row translation the pipeline skipped. The ColumnEntry objects
    /// stay put, so pointers taken to them remain valid.
    [[nodiscard]] auto translate_deferred_keys() -> std::optional<std::string> {
        const std::vector<DeferredCategoricalRemap> pending =
            std::exchange(worker_emission_.deferred, {});
        if (!active_chunk_.has_value()) {
            return std::nullopt;
        }
        Chunk& chunk = *active_chunk_;
        for (const auto& deferred : pending) {
            if (auto translated = deferred.translate(chunk.columns[deferred.column]);
                !translated.has_value()) {
                return "aggregate: " + translated.error();
            }
        }
        return std::nullopt;
    }

    /// `try_process_rows_cat_multi_parallel`'s merge, over keys the pipeline
    /// left untranslated: the cell plan is the shared dictionaries', and a
    /// first row's shared code is its local code remapped. False, touching
    /// nothing, when the synchronous path would not have merged this partial.
    auto try_merge_untranslated_keys(const std::vector<const Column<Categorical>*>& cat_cols,
                                     const std::vector<const ColumnEntry*>& agg_entries,
                                     std::size_t rows) -> bool {
        const auto& partial = worker_emission_.partial;
        if (!columns_.has_value() || !multi_dense_ || rows == 0 ||
            !aggs_are_slot_combinable(true) || partial == nullptr || partial->rows != rows) {
            return false;
        }
        const physical::AggregateColumnMapping& cols = *columns_;
        std::vector<const Column<Categorical>*> shared_cols = cat_cols;
        std::vector<const std::vector<Column<Categorical>::code_type>*> remaps(cat_cols.size(),
                                                                               nullptr);
        for (const auto& deferred : worker_emission_.deferred) {
            for (std::size_t g = 0; g < cols.group_by.size(); ++g) {
                if (cols.group_by[g] == deferred.column) {
                    shared_cols[g] = &deferred.shared;
                    remaps[g] = &deferred.remap;
                }
            }
        }
        const CatCellPlan plan = cat_cell_plan(shared_cols);
        if (!plan.dense_possible) {
            return false;
        }
        const auto n_cells = static_cast<std::size_t>(plan.total_cells);
        const std::size_t morsels = dense_morsel_count(n_cells, rows);
        if (morsels == 0 || partial->partials.morsels != morsels) {
            return false;
        }
        ensure_multi_cat_dense(plan);
        std::vector<const Column<Categorical>::code_type*> raws(cat_cols.size());
        for (std::size_t c = 0; c < cat_cols.size(); ++c) {
            raws[c] = cat_cols[c]->codes_data();
        }
        merge_worker_dense_partial(
            *partial, plan, agg_entries, [&](std::size_t c, std::size_t row) {
                const auto code = raws[c][row];
                return remaps[c] == nullptr ? code : (*remaps[c])[static_cast<std::size_t>(code)];
            });
        worker_emission_ = {};
        return true;
    }

    /// The dense accumulation of one chunk, on the scan pipeline worker that
    /// produced it (`DenseAggregateScanSink`). Called on a worker SHADOW, which
    /// every worker shares once prepared, so it reads only what preparation
    /// fixed -- the column mapping, `plan_`, the slot layout -- and writes only
    /// the partial it returns. Null when the chunk does not fit that shape; the
    /// chunk then takes the ordinary path.
    auto compute_worker_dense_partial(const Chunk& chunk) -> std::unique_ptr<WorkerDensePartial> {
        const std::size_t rows = chunk.rows();
        if (rows == 0 || rows > std::numeric_limits<std::uint32_t>::max()) {
            return nullptr;
        }
        // The mapping's indices name the aggregate's input columns; a worker
        // chunk laid out differently is not that input, whatever it holds.
        if (!columns_.has_value()) {
            return nullptr;
        }
        const physical::AggregateColumnMapping& cols = *columns_;
        if (on_pair_worker_path()) {
            return compute_worker_pair_partial(chunk, cols);
        }
        std::vector<const Column<Categorical>*> cat_cols;
        cat_cols.reserve(cols.group_by.size());
        for (std::size_t g = 0; g < cols.group_by.size(); ++g) {
            const std::size_t index = cols.group_by[g];
            if (index >= chunk.columns.size() ||
                chunk.columns[index].name != (*group_by_)[g].name ||
                chunk.columns[index].validity.has_value()) {
                return nullptr;
            }
            const auto* cat = std::get_if<Column<Categorical>>(chunk.columns[index].column.get());
            if (cat == nullptr) {
                return nullptr;
            }
            cat_cols.push_back(cat);
        }
        auto found_aggs = worker_agg_entries(chunk, cols);
        if (!found_aggs.has_value()) {
            return nullptr;
        }
        const std::vector<const ColumnEntry*>& agg_entries = *found_aggs;
        const CatCellPlan plan = cat_cell_plan(cat_cols);
        if (!plan.dense_possible) {
            return nullptr;
        }
        const auto n_cells = static_cast<std::size_t>(plan.total_cells);
        const std::size_t morsels = dense_morsel_count(n_cells, rows);
        if (morsels == 0) {
            return nullptr;
        }
        auto worker = std::make_unique<WorkerDensePartial>(WorkerDensePartial{
            .rows = rows,
            .partials = DensePartials(morsels, n_cells, n_aggs_, scratch_stride_),
            .first_rows = std::vector<std::vector<std::uint32_t>>(morsels)});
        std::vector<const Column<Categorical>::code_type*> raws(cat_cols.size());
        for (std::size_t c = 0; c < cat_cols.size(); ++c) {
            raws[c] = cat_cols[c]->codes_data();
        }
        std::vector<std::uint32_t> cells(rows);
        auto prepare = [&](std::size_t begin, std::size_t end) {
            fill_multi_cat_cells(raws, plan.strides, cells.data(), begin, end);
        };
        std::vector<std::uint8_t> local_seen(n_cells, 0);
        for (std::size_t m = 0; m < morsels; ++m) {
            run_dense_morsel(cells.data(), agg_entries, rows, m, prepare, worker->partials,
                             local_seen, &worker->first_rows[m]);
        }
        return worker;
    }

    /// A worker chunk's aggregate inputs, by the mapping's indices; nullopt
    /// when the chunk is not laid out as the aggregate's input.
    [[nodiscard]] auto worker_agg_entries(const Chunk& chunk,
                                          const physical::AggregateColumnMapping& cols) const
        -> std::optional<std::vector<const ColumnEntry*>> {
        std::vector<const ColumnEntry*> agg_entries(n_aggs_, nullptr);
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            if (plan_[i].func == ir::AggFunc::Count) {
                continue;
            }
            const std::optional<std::size_t>& input = cols.aggregate_inputs[i];
            if (!input.has_value() || *input >= chunk.columns.size() ||
                chunk.columns[*input].name != (*aggregations_)[i].column.name) {
                return std::nullopt;
            }
            const ColumnEntry* entry = &chunk.columns[*input];
            if (expr_type_for_column(*entry->column) != plan_[i].kind) {
                return std::nullopt;
            }
            agg_entries[i] = entry;
        }
        return agg_entries;
    }

    /// `compute_worker_dense_partial` for the pair path. Cells are numbered
    /// over this chunk's own key bounds (a Categorical over its unit's own
    /// dictionary); the merge reads each cell's keys at its first row, in the
    /// chunk as emitted, so the numbering never has to agree with the
    /// operator's.
    auto compute_worker_pair_partial(const Chunk& chunk,
                                     const physical::AggregateColumnMapping& cols)
        -> std::unique_ptr<WorkerDensePartial> {
        const std::size_t rows = chunk.rows();
        if (cols.group_by.size() != 2) {
            return nullptr;
        }
        const std::array<IntKeyKind, 2> kinds{int_key_kind_, int_key_kind_b_};
        std::array<const ColumnValue*, 2> keys{};
        for (std::size_t g = 0; g < 2; ++g) {
            const std::size_t index = cols.group_by[g];
            if (index >= chunk.columns.size() ||
                chunk.columns[index].name != (*group_by_)[g].name ||
                chunk.columns[index].validity.has_value()) {
                return nullptr;
            }
            const ColumnValue& column = *chunk.columns[index].column;
            const bool matches =
                (kinds[g] == IntKeyKind::Cat &&
                 std::holds_alternative<Column<Categorical>>(column)) ||
                (kinds[g] == IntKeyKind::Bool && std::holds_alternative<Column<bool>>(column)) ||
                (kinds[g] == IntKeyKind::Date && std::holds_alternative<Column<Date>>(column));
            if (!matches) {
                return nullptr;
            }
            keys[g] = &column;
        }
        auto agg_entries = worker_agg_entries(chunk, cols);
        if (!agg_entries.has_value()) {
            return nullptr;
        }
        const RawKeyReader key_a = bind_reader(*keys[0], kinds[0]);
        const RawKeyReader key_b = bind_reader(*keys[1], kinds[1]);
        const auto [a_min, a_max] = key_bounds(key_a, *keys[0], kinds[0], rows);
        const auto [b_min, b_max] = key_bounds(key_b, *keys[1], kinds[1], rows);
        const auto a_span =
            static_cast<std::uint64_t>(a_max) - static_cast<std::uint64_t>(a_min) + 1;
        const auto b_span =
            static_cast<std::uint64_t>(b_max) - static_cast<std::uint64_t>(b_min) + 1;
        if (a_span == 0 || b_span == 0 || a_span > kDenseCellLimit / b_span) {
            return nullptr;
        }
        const auto n_cells = static_cast<std::size_t>(a_span * b_span);
        const std::size_t morsels = dense_morsel_count(n_cells, rows);
        if (morsels == 0) {
            return nullptr;
        }
        auto worker = std::make_unique<WorkerDensePartial>(WorkerDensePartial{
            .rows = rows,
            .partials = DensePartials(morsels, n_cells, n_aggs_, scratch_stride_),
            .first_rows = std::vector<std::vector<std::uint32_t>>(morsels)});
        std::vector<std::uint32_t> cells(rows);
        auto prepare = [&](std::size_t begin, std::size_t end) {
            for (std::size_t row = begin; row < end; ++row) {
                cells[row] = static_cast<std::uint32_t>(
                    (static_cast<std::uint64_t>(key_a(row) - a_min) * b_span) +
                    static_cast<std::uint64_t>(key_b(row) - b_min));
            }
        };
        std::vector<std::uint8_t> local_seen(n_cells, 0);
        for (std::size_t m = 0; m < morsels; ++m) {
            run_dense_morsel(cells.data(), *agg_entries, rows, m, prepare, worker->partials,
                             local_seen, &worker->first_rows[m]);
        }
        return worker;
    }

    auto process_rows_cat(const std::vector<const ColumnEntry*>& group_entries,
                          const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows)
        -> std::optional<std::string> {
        std::vector<const Column<Categorical>*> cat_cols;
        cat_cols.reserve(group_entries.size());
        for (const auto* e : group_entries) {
            cat_cols.push_back(&std::get<Column<Categorical>>(*e->column));
        }
        const std::size_t n_keys = cat_cols.size();
        const bool single_key = n_keys == 1;

        if (!single_key && (multi_cat_any_nullable_ ||
                            std::ranges::any_of(group_entries, [](const ColumnEntry* e) {
                                return e->validity.has_value();
                            }))) {
            return process_rows_cat_multi_nullable(group_entries, agg_entries, rows);
        }
        if (single_key) {
            if (const std::optional<ValidityBitmap>& key_bits = group_entries[0]->validity;
                key_bits.has_value()) {
                process_rows_cat_nullable(*cat_cols[0], *key_bits, agg_entries, rows);
                return std::nullopt;
            }
        }
        if (single_key && rows > 0 &&
            try_process_rows_cat_parallel(*cat_cols[0], agg_entries, rows)) {
            publish_fused_accumulation();
            return std::nullopt;
        }
        if (!single_key && !worker_emission_.deferred.empty()) {
            if (try_merge_untranslated_keys(cat_cols, agg_entries, rows)) {
                publish_fused_accumulation();
                return std::nullopt;
            }
            if (auto error = translate_deferred_keys(); error.has_value()) {
                return error;
            }
            for (std::size_t c = 0; c < n_keys; ++c) {
                cat_cols[c] = &std::get<Column<Categorical>>(*group_entries[c]->column);
            }
        }
        const CatCellPlan plan =
            !single_key && multi_dense_ ? cat_cell_plan(cat_cols) : CatCellPlan{};
        if (!single_key && !plan.dense_possible) {
            // Preserve the packed pair path on workers. Once sparse-code
            // partitions have been selected, all later chunks keep using them.
            if (multi_dense_ && n_keys == 2 && packed_prep_fans_out()) {
                pair_order_.resize(n_groups_);
                for (std::size_t gid = 0; gid < n_groups_; ++gid) {
                    pair_order_[gid] = {multi_cat_codes_flat_[gid * 2],
                                        multi_cat_codes_flat_[(gid * 2) + 1]};
                }
                cat_fast_path_ = false;
                pair_int_fast_path_ = true;
                int_key_kind_ = IntKeyKind::Cat;
                int_key_kind_b_ = IntKeyKind::Cat;
                pair_packs_u64_ = true;
                std::vector<std::uint32_t>().swap(multi_cat_cell_dense_);
                decltype(multi_cat_codes_flat_)().swap(multi_cat_codes_flat_);
                return process_rows_int_pair(group_entries, agg_entries, rows);
            }
            return process_sparse_cat_codes(cat_cols, agg_entries, rows);
        }
        if (!single_key && try_process_rows_cat_multi_parallel(cat_cols, agg_entries, rows, plan)) {
            publish_fused_accumulation();
            return std::nullopt;
        }

        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();
        if (single_key) {
            // A Categorical code is already a dense index into [0, dict_size),
            // so map code → gid with a direct array instead of hashing. Dicts
            // only grow and never reorder across chunks, so existing gids stay
            // valid and new dict entries just extend the array with sentinels.
            const auto* codes = cat_cols[0]->codes_data();
            const std::size_t dict_size = cat_cols[0]->dictionary_size();
            if (cat_dense_gid_.size() < dict_size) {
                cat_dense_gid_.resize(dict_size, kNoGid);
            }
            std::uint32_t* dense = cat_dense_gid_.data();
            const bool parallel = try_assign_dense_gids_parallel(
                rows, dict_size, dense,
                [codes](std::size_t row) { return static_cast<std::size_t>(codes[row]); },
                [&](std::size_t k) { cat_order_.resize(cat_order_.size() + k); },
                [&](std::size_t code, std::uint32_t gid) {
                    cat_order_[gid] = static_cast<Column<Categorical>::code_type>(code);
                },
                gids);
            for (std::size_t row = 0; !parallel && row < rows; ++row) {
                const auto code = codes[row];
                std::uint32_t gid = dense[code];
                if (gid == kNoGid) {
                    gid = alloc_group();
                    dense[code] = gid;
                    cat_order_.push_back(code);
                }
                gids[row] = gid;
            }
        } else {
            ensure_multi_cat_dense(plan);
            const auto& strides = plan.strides;
            auto* dense = multi_cat_cell_dense_.data();
            std::vector<const Column<Categorical>::code_type*> raws(n_keys);
            for (std::size_t c = 0; c < n_keys; ++c) {
                raws[c] = cat_cols[c]->codes_data();
            }
            const auto new_group = [&](std::size_t row) {
                for (std::size_t c = 0; c < n_keys; ++c) {
                    multi_cat_codes_flat_.push_back(raws[c][row]);
                }
                return alloc_group();
            };
            if (n_keys == 2) {
                const auto* k0 = raws[0];
                const auto* k1 = raws[1];
                const std::uint64_t s0 = strides[0];
                const std::uint64_t s1 = strides[1];
                for (std::size_t row = 0; row < rows; ++row) {
                    const std::uint64_t cell = (static_cast<std::uint64_t>(k0[row]) * s0) +
                                               (static_cast<std::uint64_t>(k1[row]) * s1);
                    std::uint32_t gid = dense[cell];
                    if (gid == kNoGid) {
                        gid = new_group(row);
                        dense[cell] = gid;
                    }
                    gids[row] = gid;
                }
            } else {
                for (std::size_t row = 0; row < rows; ++row) {
                    std::uint64_t cell = 0;
                    for (std::size_t c = 0; c < n_keys; ++c)
                        cell += static_cast<std::uint64_t>(raws[c][row]) * strides[c];
                    std::uint32_t gid = dense[cell];
                    if (gid == kNoGid) {
                        gid = new_group(row);
                        dense[cell] = gid;
                    }
                    gids[row] = gid;
                }
            }
        }

        publish_discovered(agg_entries, rows);
        return std::nullopt;
    }

    template <std::size_t Words>
    struct CatCodeHash {
        auto operator()(const PackedKeyEncoder::PackedWords<Words>& key) const noexcept
            -> std::size_t {
            CompositeKeyHash hash;
            for (const auto word : key.w)
                key_hash_mix(hash, word);
            return static_cast<std::size_t>(key_hash_finalize(hash));
        }
    };

    void assign_cat_cell_gids(const CatCellPlan& plan, std::size_t rows, const std::uint32_t* cells,
                              std::uint32_t* gids) {
        auto* dense = multi_cat_cell_dense_.data();
        for (std::size_t row = 0; row < rows; ++row) {
            auto& gid = dense[cells[row]];
            if (gid == kNoGid) {
                gid = new_multi_cat_group(plan, cells[row]);
            }
            gids[row] = gid;
        }
    }

    using CatCode = Column<Categorical>::code_type;

    struct CatCodeColumns {
        std::vector<const CatCode*> raw;
        const std::vector<const ValidityBitmap*>* validity;

        [[nodiscard]] auto code(std::size_t column, std::size_t row) const -> CatCode {
            const auto* bits = validity == nullptr ? nullptr : (*validity)[column];
            return bits != nullptr && !(*bits)[row] ? CatCode{-1} : raw[column][row];
        }
    };

    auto process_sparse_cat_codes(const std::vector<const Column<Categorical>*>& cols,
                                  const std::vector<const ColumnEntry*>& agg_entries,
                                  std::size_t rows,
                                  const std::vector<const ValidityBitmap*>* validity = nullptr)
        -> std::optional<std::string> {
        if (multi_dense_) {
            std::vector<std::uint32_t>().swap(multi_cat_cell_dense_);
            multi_dense_ = false;
        }
        CatCodeColumns keys{.raw = {}, .validity = validity};
        keys.raw.reserve(cols.size());
        for (const auto* col : cols) {
            keys.raw.push_back(col->codes_data());
        }
        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();
        const std::size_t arity = cols.size();
        // Seeding copies every existing gid into the partitions. Keep probing
        // serially when a large prior chunk leaves too little new input to
        // amortize that copy. The row threshold still controls first admission.
        const bool can_fan_out = packed_prep_fans_out() && (arity == 2 || n_groups_ <= rows / 2);
        const bool can_partition =
            can_fan_out || partitioned_active_ || (arity == 2 && validity != nullptr);
        bool partitioned = false;
        if (can_partition) {
            if (arity == 2) {
                partitioned = discover_fixed_cat_codes(keys, rows, gids, nullable_cat64_);
            } else if (arity <= 4) {
                partitioned = discover_fixed_cat_codes(keys, rows, gids, grown_cat128_);
            } else if (arity <= 8) {
                partitioned = discover_fixed_cat_codes(keys, rows, gids, grown_cat256_);
            } else {
                partitioned = discover_wide_cat_codes(keys, rows, gids);
            }
        }
        if (!partitioned) {
            if (multi_cat_slots_.empty()) {
                multi_cat_rehash_groups();
            }
            Column<Categorical>::codes_storage codes(arity);
            if (validity == nullptr) {
                const auto& raw = keys.raw;
                for (std::size_t row = 0; row < rows; ++row) {
                    for (std::size_t c = 0; c < arity; ++c) {
                        codes[c] = raw[c][row];
                    }
                    gids[row] = multi_cat_find_or_insert(codes.data(), arity, [&] {
                        for (std::size_t c = 0; c < arity; ++c) {
                            multi_cat_codes_flat_.push_back(raw[c][row]);
                        }
                        return alloc_group();
                    });
                }
            } else {
                for (std::size_t row = 0; row < rows; ++row) {
                    for (std::size_t c = 0; c < arity; ++c) {
                        codes[c] = keys.code(c, row);
                    }
                    gids[row] = multi_cat_find_or_insert(codes.data(), arity, [&] {
                        multi_cat_codes_flat_.insert(multi_cat_codes_flat_.end(), codes.begin(),
                                                     codes.end());
                        return alloc_group();
                    });
                }
            }
        }
        publish_discovered(agg_entries, rows);
        return std::nullopt;
    }

    // Unlike data-sized packing, fixed 32-bit code cells do not change their
    // identity as dictionaries grow. The global code vector remains the output
    // key store; partition tables hold only packed codes and global gids.
    template <std::size_t Words>
    auto discover_fixed_cat_codes(
        const CatCodeColumns& cols, std::size_t rows, std::uint32_t* gids,
        std::vector<KeyPartition<PackedKeyEncoder::PackedWords<Words>, CatCodeHash<Words>>>& parts)
        -> bool {
        using PackedCode = PackedKeyEncoder::PackedWords<Words>;
        const std::size_t arity = cols.raw.size();
        const auto pack = [&](const auto& code_at) {
            PackedCode key;
            for (std::size_t c = 0; c < arity; ++c) {
                key.w[c / 2] |= static_cast<std::uint64_t>(static_cast<std::uint32_t>(code_at(c)))
                                << ((c % 2) * 32);
            }
            return key;
        };
        const auto key_at = [&](std::size_t row) {
            return pack([&](std::size_t c) { return cols.code(c, row); });
        };
        return try_discover_partitioned<PackedCode, CatCodeHash<Words>>(
            key_at, rows, gids, parts,
            [&](std::size_t n) { multi_cat_codes_flat_.resize(n * arity); },
            [&](const PackedCode& key, std::uint32_t gid, std::size_t) {
                for (std::size_t c = 0; c < arity; ++c) {
                    multi_cat_codes_flat_[(static_cast<std::size_t>(gid) * arity) + c] =
                        static_cast<CatCode>(
                            static_cast<std::uint32_t>(key.w[c / 2] >> ((c % 2) * 32)));
                }
            },
            discovery_policy().packed_min_rows,
            [&](std::uint32_t gid) {
                return pack([&](std::size_t c) { return codes_of_group(gid, arity)[c]; });
            });
    }

    // Wide keys use exact byte views of the code tuples. The partition arenas
    // own a group's bytes across chunks; row views are only used during probing.
    auto discover_wide_cat_codes(const CatCodeColumns& cols, std::size_t rows, std::uint32_t* gids)
        -> bool {
        const std::size_t arity = cols.raw.size();
        const auto bytes = [arity](const CatCode* codes) {
            // The key is the tuple's bytes; a char view of an object is defined.
            return std::string_view{
                reinterpret_cast<const char*>(codes),  // NOLINT(*-reinterpret-cast)
                arity * sizeof(CatCode)};
        };
        const auto fill_row = [&](CatCode* codes, std::size_t row) {
            for (std::size_t c = 0; c < arity; ++c) {
                codes[c] = cols.code(c, row);
            }
        };
        const std::size_t min_rows = discovery_policy().packed_min_rows;
        Column<Categorical>::codes_storage sample(arity);
        if (!may_discover_partitioned(rows, min_rows, true, [&](std::size_t row) {
                fill_row(sample.data(), row);
                return StrViewHash{}(bytes(sample.data()));
            })) {
            return false;
        }
        ::ibex::detail::NoInitVector<CatCode> row_codes(rows * arity);
        const std::size_t workers = discovery_workers();
        const DiscoveryRunner runner{discovery_single_core() ? nullptr : &process_worker_pool()};
        const std::size_t grain = (rows + workers - 1) / workers;
        auto batch = runner.submit(workers, [&](std::size_t worker) {
            const std::size_t end = std::min(rows, (worker + 1) * grain);
            for (std::size_t row = worker * grain; row < end; ++row) {
                fill_row(row_codes.data() + (row * arity), row);
            }
        });
        batch.wait();
        return try_discover_partitioned<std::string_view, StrViewHash, StrViewEq>(
            [&](std::size_t row) { return bytes(row_codes.data() + (row * arity)); }, rows, gids,
            wide_cat_partitions_, [&](std::size_t n) { multi_cat_codes_flat_.resize(n * arity); },
            [&](std::string_view key, std::uint32_t gid, std::size_t) {
                std::memcpy(multi_cat_codes_flat_.data() + (static_cast<std::size_t>(gid) * arity),
                            key.data(), key.size());
            },
            min_rows,
            [&](std::uint32_t gid) {
                // The gid-indexed output buffer can grow during discovery.
                return wide_cat_seed_keys_.intern(bytes(codes_of_group(gid, arity)));
            });
    }

    /// Everything one packed width needs on the group-by side.
    template <typename Packed, typename Hash>
    struct PackedGroups {
        robin_hood::unordered_flat_map<Packed, std::uint32_t, Hash> index;
        std::vector<KeyPartition<Packed, Hash>> partitions;
    };

    /// Three or more fixed-width key columns, grouped through one packed key.
    ///
    /// **The output key store is deliberately unchanged.** `group_keys_` still
    /// holds each group's key, written once per GROUP from its first row, so
    /// `build_output_chunk` needs no packed case: this path sets none of the
    /// `*_fast_path_` flags and lands in the same branch the generic path uses.
    /// That is also why the key is rebuilt from the ROW rather than unpacked —
    /// a packed key is not invertible on its own, since a Categorical cell
    /// holds an operator-global interned id rather than the column's own code.
    template <typename Packed, typename Hash>
    auto process_rows_packed(const std::vector<const ColumnEntry*>& group_entries,
                             const std::vector<const ColumnEntry*>& agg_entries,
                             const std::vector<PackedKeyEncoder::PackCol>& cols, std::size_t rows,
                             PackedGroups<Packed, Hash>& state) -> std::optional<std::string> {
        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();

        const auto key_at = [&](std::size_t row) {
            return PackedKeyEncoder::pack_row<Packed>(cols, row);
        };

        // The key is written once per group, never per row -- and not inside
        // the numbering loop either, which is serial: at h2o q10's 10M groups
        // writing six key columns there was ~750 ms with every worker idle.
        // The loop records each new group's row; the keys are copied after,
        // a column per worker, as `fill_new_generic_keys` does.
        const std::size_t groups_before = n_groups_;
        // Every entry is written by `store_key`, so it is not zero-filled
        // first (80 MB at 1e7 groups, on one thread).
        ::ibex::detail::NoInitVector<std::size_t> new_group_rows;
        if (try_discover_partitioned<Packed, Hash>(
                key_at, rows, gids, state.partitions,
                [&](std::size_t n) {
                    group_keys_.resize(n);
                    new_group_rows.resize(n - groups_before);
                },
                StoreFirstRows{.rows = &new_group_rows, .first_gid = groups_before},
                discovery_policy().packed_min_rows)) {
            fill_new_keys_from_rows(groups_before, group_entries, new_group_rows);
            publish_discovered(agg_entries, rows);
            return std::nullopt;
        }

        // Run-length shortcut, as in the string and int paths: sorted or chunked
        // input often repeats the key, so skip the map lookup when it matches
        // the previous row.
        Packed prev_key{};
        std::uint32_t prev_gid = std::numeric_limits<std::uint32_t>::max();
        bool have_prev = false;
        for (std::size_t row = 0; row < rows; ++row) {
            const Packed key = key_at(row);
            std::uint32_t gid{};
            if (have_prev && key == prev_key) {
                gid = prev_gid;
            } else {
                const auto it = state.index.find(key);
                if (it == state.index.end()) {
                    group_keys_.push_row(group_entries, row);
                    gid = alloc_group();
                    state.index.emplace(key, gid);
                } else {
                    gid = it->second;
                }
                prev_key = key;
                prev_gid = gid;
                have_prev = true;
            }
            gids[row] = gid;
        }

        publish_discovered(agg_entries, rows);
        return std::nullopt;
    }

    auto process_rows_generic(const std::vector<const ColumnEntry*>& group_entries,
                              const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows,
                              bool seed_from_packed = false) -> std::optional<std::string> {
        std::vector<KeyCol> cols;
        cols.reserve(group_entries.size());
        for (const auto* entry : group_entries) {
            auto col = make_key_col(*entry);
            if (!col.has_value()) {
                return "group-by: unsupported key column type";
            }
            cols.push_back(*col);
        }

        // A layout miss does not change key equality. Cache the same text
        // hash by code for this chunk, so migrated and live keys still hash
        // identically even if a reader supplies a reordered dictionary.
        std::vector<std::vector<std::size_t>> dict_hashes;
        if (seed_from_packed || packed_layout_missed_) {
            dict_hashes.resize(cols.size());
            for (std::size_t c = 0; c < cols.size(); ++c) {
                auto& col = cols[c];
                if (col.cat == nullptr || col.cat->dictionary_size() > rows) {
                    continue;
                }
                auto& hashes = dict_hashes[c];
                const auto& dictionary = col.cat->dictionary();
                hashes.reserve(dictionary.size());
                for (const auto& label : dictionary) {
                    hashes.push_back(std::hash<std::string_view>{}(label));
                }
                col.cat_hashes = hashes.data();
            }
        }

        if (seed_from_packed) {
            migrate_packed_fast_path_to_generic(cols);
        }

        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();
        if (try_discover_generic_partitioned(cols, group_entries, rows, gids)) {
            publish_discovered(agg_entries, rows);
            return std::nullopt;
        }
        for (std::size_t row = 0; row < rows; ++row) {
            gids[row] = key_index_.find_or_insert_hashed(
                hash_key_row(cols, row),
                [&](std::uint32_t gid) { return group_keys_.equals_row(gid, cols, row); },
                [&] {
                    // The one place a key is written: once per group, not per row.
                    group_keys_.push_row(group_entries, row);
                    return alloc_group();
                });
        }

        publish_discovered(agg_entries, rows);
        return std::nullopt;
    }

    /// `try_discover_partitioned` for the generic key: several key columns, or
    /// ones no fast path packs -- PDS-H q10's seven, with four wide strings,
    /// whenever the planner cannot prove `c_custkey` unique and reduce them.
    /// This was the one key shape whose discovery stayed wholly serial: q10 at
    /// SF-10 spent 267 ms of its ~1 s there, on the main thread.
    ///
    /// Every row is hashed once, across workers, before the partitioning
    /// passes; both the partition choice and the probe then read that hash, so
    /// the expensive part -- hashing the string columns -- is parallel and not
    /// repeated. The probe compares a group's stored key against the row where
    /// it sits, and writes a key only per group, exactly as the serial
    /// `KeyRowIndex` loop does -- into the partition's own `GroupKeyStore`, so
    /// a new group allocates nothing of its own.
    ///
    /// Groups the serial loop already found are handed over by hash
    /// (`GroupKeyStore::hash` agrees with `hash_key_row`). Declined when another key shape switched
    /// partitioning on: those groups live in that shape's partitions, not these.
    auto try_discover_generic_partitioned(const std::vector<KeyCol>& cols,
                                          const std::vector<const ColumnEntry*>& group_entries,
                                          std::size_t rows, std::uint32_t* gids) -> bool {
        if (partitioned_active_ && !generic_partitioned_) {
            return false;
        }
        // As for the packed key: probing this key costs far more per row than
        // an int or a string probe, so partitioning pays off at the lower
        // threshold.
        if (!may_discover_partitioned(rows, discovery_policy().packed_min_rows, true,
                                      [&](std::size_t row) { return hash_key_row(cols, row); })) {
            return false;
        }
        row_hashes_.resize(rows);
        {
            const std::size_t workers = discovery_workers();
            const std::size_t grain = (rows + workers - 1) / workers;
            const DiscoveryRunner runner{discovery_single_core() ? nullptr
                                                                 : &process_worker_pool()};
            auto batch = runner.submit(workers, [&](std::size_t w) {
                const std::size_t end = std::min(rows, (w + 1) * grain);
                for (std::size_t row = w * grain; row < end; ++row) {
                    row_hashes_[row] = hash_key_row(cols, row);
                }
            });
            batch.wait();
        }
        // One key store per partition, appended to only by the worker that
        // owns the partition. Sized once: a partition's groups point into it.
        const std::size_t part_count = discovery_partition_count();
        if (generic_partition_keys_.size() < part_count) {
            generic_partition_keys_.resize(part_count);
        }
        const auto key_at = [&](std::size_t row) {
            return GenericRowProbe{.hash = row_hashes_[row],
                                   .cols = &cols,
                                   .entries = &group_entries,
                                   .row = row,
                                   .stores = generic_partition_keys_.data(),
                                   .part_mask = part_count - 1};
        };
        // Groups the serial loop found stay where they are: their slot points
        // into `group_keys_`, which nothing writes while the partitions probe.
        const auto key_of_group = [&](std::uint32_t gid) {
            return GenericGroupSlot{
                .hash = group_keys_.hash(gid), .index = gid, .store = &group_keys_};
        };
        // New groups' keys are copied into `group_keys_` after the call, in
        // bulk, not one per group inside its numbering loop: that loop is
        // serial, and at q10's 381k groups the per-group copy was ~60-80 ms of
        // main-thread time with every worker idle. Each partition's new groups
        // are the entries past what it held before.
        const std::size_t groups_before = n_groups_;
        std::vector<std::size_t> held_before(generic_partitions_.size());
        for (std::size_t p = 0; p < generic_partitions_.size(); ++p) {
            held_before[p] = generic_partitions_[p].keys.size();
        }
        const bool ran = try_discover_partitioned<GenericGroupSlot, GenericKeyHash, GenericKeyEq>(
            key_at, rows, gids, generic_partitions_, [&](std::size_t n) { group_keys_.resize(n); },
            [](const GenericGroupSlot&, std::uint32_t, std::size_t) {},
            discovery_policy().packed_min_rows, key_of_group);
        if (ran) {
            fill_new_generic_keys(groups_before, held_before);
        }
        generic_partitioned_ = generic_partitioned_ || ran;
        return ran;
    }

    /// Copy the groups a partitioned call just numbered, `first ..
    /// n_groups_`, from their partitions' stores into `group_keys_`. Their
    /// ids are consecutive, so each key column is written front to back, and
    /// the columns go to separate workers.
    void fill_new_generic_keys(std::size_t first, const std::vector<std::size_t>& held_before) {
        if (n_groups_ <= first) {
            return;
        }
        // Every phase runs across workers: at h2o q10's ~1e7 groups a serial
        // source list plus a column per worker (text appended serially) was
        // several hundred ms.
        const std::size_t count = n_groups_ - first;
        const std::size_t workers =
            on_worker_pool_thread() ? std::size_t{1} : par_.discovery.worker_cap;
        const auto fan = [&](std::size_t tasks, const auto& body) {
            if (workers < 2 || tasks < 2) {
                for (std::size_t t = 0; t < tasks; ++t) {
                    body(t);
                }
                return;
            }
            std::atomic<std::size_t> next{0};
            auto batch = process_worker_pool().submit(std::min(workers, tasks), [&](std::size_t) {
                for (std::size_t t = next.fetch_add(1, std::memory_order_relaxed); t < tasks;
                     t = next.fetch_add(1, std::memory_order_relaxed)) {
                    body(t);
                }
            });
            batch.wait();
        };

        // Each new group's id is unique, so partitions write their own slots.
        ::ibex::detail::NoInitVector<GroupKeyStore::Source> sources(count);
        fan(generic_partitions_.size(), [&](std::size_t p) {
            const auto& partition = generic_partitions_[p];
            const std::size_t from = p < held_before.size() ? held_before[p] : 0;
            for (std::size_t i = from; i < partition.keys.size(); ++i) {
                // Groups carried over from the serial loop are added to the
                // partitions by the same call, under their old ids; their keys
                // are already in `group_keys_`.
                if (partition.gids[i] < first) {
                    continue;
                }
                const GenericGroupSlot& slot = partition.keys[i];
                sources[partition.gids[i] - first] =
                    GroupKeyStore::Source{.store = slot.store, .index = slot.index};
            }
        });
        const std::span<const GroupKeyStore::Source> view{sources.data(), count};
        std::vector<const GroupKeyStore*> stores;
        stores.reserve(generic_partition_keys_.size());
        for (const auto& store : generic_partition_keys_) {
            stores.push_back(&store);
        }
        group_keys_.prepare_fill_from(first, count, stores);

        const std::size_t columns = group_keys_.columns();
        const std::size_t ranges =
            std::clamp<std::size_t>(count / discovery_policy().key_fill_range_groups, 1,
                                    std::max<std::size_t>(1, workers * 4));
        const std::size_t grain = (count + ranges - 1) / ranges;
        const auto range_of = [&](std::size_t r) {
            const std::size_t lo = std::min(count, r * grain);
            return std::pair{lo, std::min(count, lo + grain)};
        };
        // Columns are typed first (a column per task: claiming sizes its
        // arrays), then text sized per range, then everything written.
        std::vector<std::size_t> text_at(columns * (ranges + 1), 0);
        fan(columns, [&](std::size_t c) { (void)group_keys_.prepare_column_from(c, stores, 0); });
        fan(columns * ranges, [&](std::size_t t) {
            const std::size_t c = t / ranges;
            const std::size_t r = t % ranges;
            const auto [lo, hi] = range_of(r);
            text_at[(c * (ranges + 1)) + r + 1] =
                group_keys_.text_bytes_of_sources(c, view, lo, hi);
        });
        fan(columns, [&](std::size_t c) {
            std::size_t* at = text_at.data() + (c * (ranges + 1));
            for (std::size_t r = 0; r < ranges; ++r) {
                at[r + 1] += at[r];
            }
            const std::size_t base = group_keys_.prepare_column_from(c, stores, at[ranges]);
            for (std::size_t r = 0; r <= ranges; ++r) {
                at[r] += base;
            }
        });
        fan((columns + 1) * ranges, [&](std::size_t t) {
            const std::size_t c = t / ranges;
            const auto [lo, hi] = range_of(t % ranges);
            if (c == columns) {
                group_keys_.fill_null_masks_range(first, view, lo, hi);
            } else {
                group_keys_.fill_column_range(c, first, view, lo, hi,
                                              text_at[(c * (ranges + 1)) + (t % ranges)]);
            }
        });
    }

    /// Write the keys of groups `first ..` from the chunk rows that created
    /// them (see `GroupKeyStore::prepare_fill_rows`). Each column is cut into
    /// row ranges, so a 6-column key is not a 6-worker copy: at h2o q10's
    /// ~1e7 groups a column per worker was ~200 ms, three of them writing
    /// Categorical text through a serial append. A text column's ranges are
    /// sized first, so each knows where its bytes go.
    void fill_new_keys_from_rows(std::size_t first,
                                 const std::vector<const ColumnEntry*>& group_entries,
                                 std::span<const std::size_t> rows) {
        if (rows.empty()) {
            return;
        }
        group_keys_.prepare_fill_rows(first, group_entries, rows);
        const std::size_t columns = group_entries.size();
        const std::size_t workers =
            on_worker_pool_thread() ? std::size_t{1} : par_.discovery.worker_cap;
        const std::size_t ranges =
            std::clamp<std::size_t>(rows.size() / discovery_policy().key_fill_range_groups, 1,
                                    std::max<std::size_t>(1, workers * 4));
        const std::size_t grain = (rows.size() + ranges - 1) / ranges;
        const auto fan = [&](const auto& body, std::size_t task_columns = 0) {
            const std::size_t tasks = (task_columns == 0 ? columns : task_columns) * ranges;
            if (workers < 2 || tasks < 2) {
                for (std::size_t t = 0; t < tasks; ++t) {
                    body(t / ranges, t % ranges);
                }
                return;
            }
            std::atomic<std::size_t> next{0};
            auto batch = process_worker_pool().submit(std::min(workers, tasks), [&](std::size_t) {
                for (std::size_t t = next.fetch_add(1, std::memory_order_relaxed); t < tasks;
                     t = next.fetch_add(1, std::memory_order_relaxed)) {
                    body(t / ranges, t % ranges);
                }
            });
            batch.wait();
        };
        const auto range_of = [&](std::size_t r) {
            const std::size_t lo = std::min(rows.size(), r * grain);
            return std::pair{lo, std::min(rows.size(), lo + grain)};
        };
        // Text bytes per (column, range), then each range's starting byte.
        std::vector<std::size_t> text_at(columns * (ranges + 1), 0);
        std::vector<std::uint8_t> counts_text(columns);
        for (std::size_t c = 0; c < columns; ++c) {
            counts_text[c] = group_keys_.fill_stores_text(c, *group_entries[c]->column) ? 1 : 0;
        }
        fan([&](std::size_t c, std::size_t r) {
            if (counts_text[c] == 0) {
                return;
            }
            const auto [lo, hi] = range_of(r);
            text_at[(c * (ranges + 1)) + r + 1] =
                GroupKeyStore::text_bytes_of_rows(*group_entries[c]->column, rows, lo, hi);
        });
        // A column per task: claiming a column sizes (and zero-fills) its
        // arrays, ~80-160 MB each at 1e7 groups, and each touches only its own.
        const auto prepare = [&](std::size_t c) {
            std::size_t* at = text_at.data() + (c * (ranges + 1));
            for (std::size_t r = 0; r < ranges; ++r) {
                at[r + 1] += at[r];
            }
            const std::size_t base =
                group_keys_.prepare_column_rows(c, *group_entries[c]->column, at[ranges]);
            for (std::size_t r = 0; r <= ranges; ++r) {
                at[r] += base;
            }
        };
        if (workers >= 2 && columns >= 2) {
            std::atomic<std::size_t> next{0};
            auto batch = process_worker_pool().submit(std::min(workers, columns), [&](std::size_t) {
                for (std::size_t c = next.fetch_add(1, std::memory_order_relaxed); c < columns;
                     c = next.fetch_add(1, std::memory_order_relaxed)) {
                    prepare(c);
                }
            });
            batch.wait();
        } else {
            for (std::size_t c = 0; c < columns; ++c) {
                prepare(c);
            }
        }
        fan(
            [&](std::size_t c, std::size_t r) {
                const auto [lo, hi] = range_of(r);
                if (c == columns) {
                    group_keys_.fill_null_masks_rows_range(first, group_entries, rows, lo, hi);
                    return;
                }
                group_keys_.fill_column_rows_range(c, first, *group_entries[c]->column, rows, lo,
                                                   hi, text_at[(c * (ranges + 1)) + r]);
            },
            columns + 1);
    }

    /// Store non-null First aggregates at the row that creates each new group.
    /// `seeded[a]` is set only when the input column has no validity bitmap,
    /// so the discovery row is necessarily the first value under First's
    /// null-skipping semantics. The later accumulation pass may skip exactly
    /// these fields; nullable First and every Last still scan normally.
    void seed_discovery_first(std::size_t first_gid, const std::vector<std::size_t>& first_rows,
                              const std::vector<const ColumnEntry*>& agg_entries,
                              const std::vector<std::uint8_t>& seeded) {
        bool has_text = false;
        for (std::size_t a = 0; a < n_aggs_; ++a) {
            has_text = has_text ||
                       (seeded[a] != 0U && plan_[a].kind == ExprType::String && !cat_agg_coded(a));
        }
        if (has_text && text_store_.size() < flat_slots_.size()) {
            text_store_.resize(flat_slots_.size(), ScalarValue{std::string{}});
        }
        const auto seed_one = [&](std::size_t gid, std::size_t row, std::size_t a) {
            const auto& entry = *agg_entries[a];
            auto& slot = flat_slots_[(gid * n_aggs_) + a];
            if (plan_[a].kind == ExprType::Double) {
                slot.double_value = std::get<Column<double>>(*entry.column)[row];
            } else if (plan_[a].kind == ExprType::Int) {
                slot.int_value = std::get<Column<std::int64_t>>(*entry.column)[row];
            } else if (plan_[a].kind == ExprType::Bool) {
                slot.int_value = std::get<Column<bool>>(*entry.column)[row] ? 1 : 0;
            } else if (is_temporal(plan_[a].kind)) {
                slot.int_value = temporal_raw(*entry.column, row);
            } else if (cat_agg_coded(a)) {
                slot.int_value = std::get<Column<Categorical>>(*entry.column).code_at(row);
            } else {
                std::string value;
                if (plan_[a].categorical) {
                    value = std::string(std::get<Column<Categorical>>(*entry.column)[row]);
                } else {
                    value = std::string(std::get<Column<std::string>>(*entry.column)[row]);
                }
                text_store_[(gid * n_aggs_) + a] = std::move(value);
            }
            slot.mark_present();
        };

        // Ceiling and permission from the plan; the `parallel_min_rows` floor on
        // the first-occurrence count stays here (the shared knob, not a phase
        // constant).
        std::size_t threads = 1;
        if (exec_ != nullptr && par_.final_ordering.decline == physical::FanOutDecline::None &&
            !on_worker_pool_thread() && first_rows.size() >= exec_->parallel_min_rows) {
            threads = par_.final_ordering.worker_cap;
        }
        if (threads >= 2) {
            note_finalize_fanout();
            const std::size_t grain = (first_rows.size() + threads - 1) / threads;
            auto batch = process_worker_pool().submit(threads, [&](std::size_t worker) {
                const std::size_t begin = worker * grain;
                const std::size_t end = std::min(first_rows.size(), begin + grain);
                for (std::size_t local = begin; local < end; ++local) {
                    for (std::size_t a = 0; a < n_aggs_; ++a) {
                        if (seeded[a] != 0U) {
                            seed_one(first_gid + local, first_rows[local], a);
                        }
                    }
                }
            });
            batch.wait();
            if (exec_->parallel_stats != nullptr) {
                exec_->parallel_stats->parallel_fields.fetch_add(1, std::memory_order_relaxed);
            }
            return;
        }

        // Field-major serial order keeps each source column's reads together.
        for (std::size_t a = 0; a < n_aggs_; ++a) {
            if (seeded[a] == 0U) {
                continue;
            }
            for (std::size_t local = 0; local < first_rows.size(); ++local) {
                seed_one(first_gid + local, first_rows[local], a);
            }
        }
    }

    /// Parallel scatter-accumulate of an already-assigned gid array — the
    /// shared back half of every hash group-by fast path (string, int,
    /// int-pair, generic). Returns false when the shape is not worth it and
    /// the caller should accumulate serially into `flat_slots_`.
    ///
    /// **The gid pass stays serial on purpose.** It mutates the group index
    /// and it is what defines group ORDER — Ibex reports groups in observed
    /// first-occurrence order, so assigning gids concurrently would either
    /// change the answer or need a reconciliation pass costing more than the
    /// scan. Once every row carries a gid the rest is a pure scatter-reduce,
    /// which is the part worth threading: for an 8-aggregate query like q01 it
    /// is the dominant cost (24% of the whole query by profile), while the gid
    /// probe is a single packed-integer lookup per row.
    ///
    /// Reproducibility, stated exactly, because the two halves get confused:
    /// the partition is derived from row count and group count alone — both
    /// properties of the DATA — and morsels merge in ascending order, so the
    /// result does not depend on the machine, the thread count, or the
    /// schedule (verified byte-identical across 2/3/5/8/16 threads). It DOES
    /// differ from the serial path in the last ulp, because summing per morsel
    /// and merging is not the same order as summing down the rows — q01's
    /// sum_disc_price moves at the 11th significant digit. That is inherent to
    /// any partitioned float reduction, it matches what
    /// `try_process_rows_cat_parallel` has always done, and if anything the
    /// partitioned sum is the more accurate of the two.
    ///
    /// This mirrors `try_process_rows_cat_parallel`, which can skip the gid
    /// pass entirely because a Categorical code is already a dense index.
    /// Whether aggregate `a` keeps Categorical codes in its slots
    /// (`cat_agg_coded_`).
    [[nodiscard]] auto cat_agg_coded(std::size_t a) const -> bool {
        return a < cat_agg_coded_.size() && cat_agg_coded_[a] != 0U;
    }

    /// Keep each coded aggregate's codes meaningful for the chunk about to be
    /// accumulated. The first chunk fixes the dictionary; a later chunk over
    /// the same one changes nothing. A chunk over a DIFFERENT dictionary would
    /// make its codes mean other strings, so that aggregate goes back to the
    /// boxed path for good: every group it holds is decoded into
    /// `text_store_` first, as if it had been boxed all along. The same rule
    /// the group key store applies to a Categorical key (`Col::code_dict`).
    void settle_coded_categoricals(const std::vector<const ColumnEntry*>& agg_entries) {
        for (std::size_t a = 0; a < cat_agg_coded_.size(); ++a) {
            if (cat_agg_coded_[a] == 0U) {
                continue;
            }
            const auto& column = std::get<Column<Categorical>>(*agg_entries[a]->column);
            auto& held = cat_agg_template_[a];
            if (!held.has_value()) {
                held = std::get<Column<Categorical>>(make_empty_like(*agg_entries[a]->column));
                continue;
            }
            if (held->dictionary_identity() == column.dictionary_identity()) {
                continue;
            }
            const auto& dict = held->dictionary();
            for (std::size_t g = 0; g < n_groups_; ++g) {
                const std::size_t at = (g * n_aggs_) + a;
                if (flat_slots_[at].present()) {
                    text_at(at) =
                        ScalarValue{dict[static_cast<std::size_t>(flat_slots_[at].int_value)]};
                }
            }
            cat_agg_coded_[a] = 0U;
            held.reset();
        }
    }

    [[nodiscard]] auto accumulation_can_fan_out() const -> bool {
        return exec_ != nullptr && par_.accumulation.decline == physical::FanOutDecline::None &&
               par_.accumulation.worker_cap >= 2 && !on_worker_pool_thread();
    }

    /// Text partials carry a winning row index into the current chunk. Enable
    /// them only when workers can do the accumulation, including scan workers.
    /// Numeric partials can still run inline to keep their reduction order.
    [[nodiscard]] auto aggs_are_slot_combinable(
        bool text_rows, const std::vector<std::uint8_t>* skip = nullptr) const -> bool {
        for (std::size_t a = 0; a < n_aggs_; ++a) {
            if (skip != nullptr && (*skip)[a] != 0U) {
                continue;
            }
            const auto& agg = plan_[a];
            if (!agg_is_combinable(agg.func) ||
                (agg.kind != ExprType::Int && agg.kind != ExprType::Double &&
                 (!text_rows || agg.kind != ExprType::String))) {
                return false;
            }
        }
        return true;
    }

    /// Accumulate a row number into a private text slot. First/Last use row
    /// order, while extrema compare text even when the input is dictionary coded.
    static void accumulate_text_row(AggSlotCore& slot, const ColumnValue& column, ir::AggFunc func,
                                    std::size_t row) {
        if (!slot.present() || func == ir::AggFunc::Last ||
            (func != ir::AggFunc::First &&
             text_extreme_replaces(func, text_cell(column, row),
                                   text_cell(column, static_cast<std::size_t>(slot.int_value))))) {
            slot.int_value = static_cast<std::int64_t>(row);
            slot.mark_present();
        }
    }

    /// Resolve a winning row while its chunk is alive. Worker partials refer
    /// to row positions, so dictionary remapping between scan and merge is safe.
    void merge_partial_slot(AggSlotCore& dst, const AggSlotCore& src, std::size_t gid,
                            std::size_t a, const std::vector<const ColumnEntry*>& agg_entries,
                            const double* src_scratch) {
        const auto& agg = plan_[a];
        if (agg.kind != ExprType::String) {
            agg_combine(dst, src, agg.func, agg.kind,
                        scratch_stride_ == 0 ? nullptr : scratch_for(gid, a),
                        scratch_stride_ == 0 ? nullptr : src_scratch + scratch_offset_[a]);
            return;
        }
        if (!src.present() || (agg.func == ir::AggFunc::First && dst.present())) {
            return;
        }
        const auto row = static_cast<std::size_t>(src.int_value);
        const auto& column = *agg_entries[a]->column;
        if (cat_agg_coded(a)) {
            dst.int_value = std::get<Column<Categorical>>(column).code_at(row);
        } else {
            auto& held = text_at((gid * n_aggs_) + a);
            const auto value = text_cell(column, row);
            if ((agg.func == ir::AggFunc::Min || agg.func == ir::AggFunc::Max) && dst.present() &&
                !text_extreme_replaces(agg.func, value, std::get<std::string>(held))) {
                return;
            }
            held = std::string(value);
        }
        dst.mark_present();
    }

    /// How many morsels to cut `rows` into for a private-slot aggregation over
    /// `n_cells` dense group indices, or 0 to decline.
    ///
    /// Partition on the DATA alone -- not `exec_->can_fan_out()`, the thread
    /// budget, or whether this runs on a pool thread. Those choose who executes
    /// the morsels; the cut decides the arithmetic, and a cut that varied with
    /// the schedule would let the same query answer differently on two
    /// machines.
    ///
    /// Partial state is bounded by CELL COUNT, and the merge costs one
    /// agg_combine per (morsel, cell) while the scan it replaces costs one
    /// update per row. Fanning out only pays when the merge stays small against
    /// the scan: `by symbol` (252 groups) merges ~4k slots against 1M rows, but
    /// `by user_id` (100k groups) would merge ~1M -- more work than it saves,
    /// and measured as a 17% REGRESSION when a smaller slot let it through the
    /// memory gate.
    ///
    /// One definition, because three callers share it: the accumulation of
    /// already-discovered gids, the single-key Categorical fused path (cell =
    /// dictionary code), and the multi-key one (cell = Cartesian product).
    /// The row-derived morsel cut, shared by every private-slot aggregation.
    ///
    /// A function of the ROW COUNT ALONE -- deliberately not of the thread
    /// count. A float reduction's result depends on where the range is cut, so
    /// deriving morsels from the pool size would make `sum`/`std` answers
    /// differ between a 4-core box and a 24-core one, and differ again under
    /// `IBEX_CORES`. Keyed on rows, the answer depends only on the data: same
    /// input, same result, any machine, any schedule.
    ///
    /// Morsels are large because a reduction's per-row cost is constant --
    /// equal ranges finish together, so unlike a filter there is no imbalance
    /// to hedge against and every extra morsel is pure dispatch and merge
    /// overhead. The cap bounds the partial array.
    [[nodiscard]] auto morsel_cut_from_rows(std::size_t rows) const -> std::size_t {
        constexpr std::size_t kMaxMorsels = 64;
        return std::clamp<std::size_t>(rows / phase_policy().accumulation_morsel_rows, 1,
                                       kMaxMorsels);
    }

    [[nodiscard]] auto dense_morsel_count(std::size_t n_cells, std::size_t rows) const
        -> std::size_t {
        constexpr std::size_t kPartialBudgetBytes = 32UL << 20;
        constexpr std::size_t kMergeToScanRatio = 4;
        if (n_cells == 0 || n_aggs_ == 0) {
            return 0;
        }
        const std::size_t per_morsel_bytes =
            n_cells * ((n_aggs_ * sizeof(AggSlotCore)) + (scratch_stride_ * sizeof(double)));
        if (per_morsel_bytes == 0 || per_morsel_bytes > kPartialBudgetBytes) {
            return 0;  // one worker's state alone blows the budget
        }
        const std::size_t morsels =
            std::min(morsel_cut_from_rows(rows), kPartialBudgetBytes / per_morsel_bytes);
        if (morsels < 2 || morsels * n_cells > rows / kMergeToScanRatio) {
            return 0;
        }
        return morsels;
    }

    auto try_accumulate_parallel(const std::uint32_t* gids,
                                 const std::vector<const ColumnEntry*>& agg_entries,
                                 std::size_t rows, const std::vector<std::uint8_t>* skip = nullptr)
        -> bool {
        const bool can_fan_out = accumulation_can_fan_out();
        if (!aggs_are_slot_combinable(can_fan_out, skip)) {
            return false;
        }
        const std::size_t morsels = dense_morsel_count(n_groups_, rows);
        if (morsels == 0) {
            return false;
        }

        const std::size_t stride = n_groups_ * n_aggs_;
        const std::size_t scratch_span = n_groups_ * scratch_stride_;
        const std::size_t grain = (rows + morsels - 1) / morsels;
        std::vector<AggSlotCore> partials(morsels * stride);
        std::vector<double> partial_scratch(morsels * scratch_span, 0.0);

        const auto run_morsel = [&](std::size_t m) {
            const std::size_t begin = m * grain;
            const std::size_t end = std::min(rows, begin + grain);
            if (begin < end) {
                accumulate_columns_into(gids, agg_entries, begin, end, &partials[m * stride],
                                        partial_scratch.data() + (m * scratch_span), skip, true);
            }
        };
        if (can_fan_out) {
            auto& pool = process_worker_pool();
            std::atomic<std::size_t> cursor{0};
            const std::size_t threads = std::min(morsels, par_.accumulation.worker_cap);
            auto batch = pool.submit(threads, [&](std::size_t) {
                while (true) {
                    const std::size_t m = cursor.fetch_add(1, std::memory_order_relaxed);
                    if (m >= morsels) {
                        return;
                    }
                    run_morsel(m);
                }
            });
            batch.wait();
        } else {
            for (std::size_t m = 0; m < morsels; ++m) {
                run_morsel(m);
            }
        }

        for (std::size_t m = 0; m < morsels; ++m) {
            const AggSlotCore* src = &partials[m * stride];
            const double* src_scratch = partial_scratch.data() + (m * scratch_span);
            for (std::size_t g = 0; g < n_groups_; ++g) {
                AggSlotCore* dst = &flat_slots_[g * n_aggs_];
                for (std::size_t a = 0; a < n_aggs_; ++a) {
                    if (skip != nullptr && (*skip)[a] != 0U) {
                        continue;
                    }
                    merge_partial_slot(
                        dst[a], src[(g * n_aggs_) + a], g, a, agg_entries,
                        scratch_stride_ == 0 ? nullptr : src_scratch + (g * scratch_stride_));
                }
            }
        }
        if (can_fan_out && exec_->parallel_stats != nullptr) {
            // Counts a fan-out, not a partition. The morsels are cut the same
            // way either way, so counting them when they ran inline would
            // report parallelism that never happened.
            exec_->parallel_stats->parallel_fields.fetch_add(1, std::memory_order_relaxed);
        }
        return true;
    }

    /// Accumulate many groups across workers by giving each worker whole
    /// ranges of group ids, for when per-morsel partials do not fit
    /// (`dense_morsel_count` declines: h2o q3/q5 at ~1e6 groups, where every
    /// partial would be 48 MB). Serially those rows were 30M random updates
    /// over the whole slot array, one core, cache-missing on each.
    ///
    /// Each window of rows is cut into morsels small enough to stay in cache.
    /// A morsel buckets its rows by gid range and gathers each bucket's gids
    /// and aggregate values into a block, reading every value once. Then each
    /// range's owner runs `accumulate_columns_into` over its blocks in morsel
    /// order. A group's rows therefore still meet its slot in row order, on one
    /// thread, so the result is the serial one bit for bit (First/Last and
    /// floating-point sums included), whatever the schedule, and nothing is
    /// merged. Slots and scratch are only touched through gids, which the
    /// ranges keep disjoint; the text aggregates' shared boxed store is not, so
    /// they decline.
    auto try_accumulate_owned_ranges(const std::uint32_t* gids,
                                     const std::vector<const ColumnEntry*>& agg_entries,
                                     std::size_t rows,
                                     const std::vector<std::uint8_t>* skip = nullptr) -> bool {
        if (rows < phase_policy().owned_range_min_rows ||
            n_groups_ < phase_policy().owned_range_min_groups || exec_ == nullptr ||
            par_.accumulation.decline != physical::FanOutDecline::None ||
            par_.accumulation.worker_cap < 2 || on_worker_pool_thread()) {
            return false;
        }
        for (std::size_t a = 0; a < n_aggs_; ++a) {
            if ((skip != nullptr && (*skip)[a] != 0U) || plan_[a].func == ir::AggFunc::Count ||
                plan_[a].func == ir::AggFunc::CountDistinct) {
                continue;
            }
            if (plan_[a].kind != ExprType::Int && plan_[a].kind != ExprType::Double) {
                return false;
            }
        }
        const std::size_t group_bytes =
            (n_aggs_ * sizeof(AggSlotCore)) + (scratch_stride_ * sizeof(double));
        // A power-of-two range, so a row's owner is a shift.
        const unsigned shift = static_cast<unsigned>(std::countr_zero(
            std::bit_floor(std::max<std::size_t>(1, kOwnedRangeBytes / group_bytes))));
        const std::size_t n_ranges = ((n_groups_ - 1) >> shift) + 1;
        if (n_ranges < 2) {
            return false;
        }
        const std::size_t threads = std::min(par_.accumulation.worker_cap, n_ranges);
        auto& pool = process_worker_pool();
        const auto fan = [&](std::size_t tasks, const auto& body) {
            std::atomic<std::size_t> cursor{0};
            auto batch = pool.submit(std::min(threads, tasks), [&](std::size_t) {
                for (std::size_t t = cursor.fetch_add(1, std::memory_order_relaxed); t < tasks;
                     t = cursor.fetch_add(1, std::memory_order_relaxed)) {
                    body(t);
                }
            });
            batch.wait();
        };
        const auto gathers = [&](std::size_t a) {
            return (skip == nullptr || (*skip)[a] == 0U) && plan_[a].func != ir::AggFunc::Count &&
                   plan_[a].func != ir::AggFunc::CountDistinct;
        };

        // One block per morsel: its rows' gids and aggregate values gathered
        // once, grouped by owning range (`start`), so the owner of range r
        // accumulates [start[r], start[r+1]) of every block. One gather per
        // aggregate per morsel: at 5e6 groups a block per (morsel, range) was
        // ~1000 allocations of ~270 rows for every 64k-row morsel.
        struct Block {
            std::vector<std::size_t> start;
            std::vector<std::uint32_t> gids;
            std::vector<ColumnEntry> values;  // per aggregate; unset when not gathered
        };
        for (std::size_t w0 = 0; w0 < rows;) {
            const std::size_t w1 = w0 + std::min(rows - w0, phase_policy().owned_range_window_rows);
            const std::size_t n_morsels =
                1 + ((w1 - w0 - 1) / phase_policy().owned_range_morsel_rows);
            std::vector<Block> blocks(n_morsels);
            fan(n_morsels, [&](std::size_t m) {
                const std::size_t begin = w0 + (m * phase_policy().owned_range_morsel_rows);
                const std::size_t end =
                    begin + std::min(w1 - begin, phase_policy().owned_range_morsel_rows);
                Block& block = blocks[m];
                std::vector<std::size_t>& start = block.start;
                start.assign(n_ranges + 1, 0);
                for (std::size_t row = begin; row < end; ++row) {
                    ++start[(gids[row] >> shift) + 1];
                }
                for (std::size_t r = 0; r < n_ranges; ++r) {
                    start[r + 1] += start[r];
                }
                const std::size_t n = end - begin;
                std::vector<std::size_t> idx(n);
                std::vector<std::size_t> fill(start.begin(), start.end() - 1);
                for (std::size_t row = begin; row < end; ++row) {
                    idx[fill[gids[row] >> shift]++] = row;
                }
                block.gids.resize(n);
                for (std::size_t i = 0; i < n; ++i) {
                    block.gids[i] = gids[idx[i]];
                }
                block.values.resize(n_aggs_);
                for (std::size_t a = 0; a < n_aggs_; ++a) {
                    if (!gathers(a)) {
                        continue;
                    }
                    // `idx` holds real rows only: no sentinel to scan for.
                    auto [column, validity] =
                        gather_entry_with_nulls(*agg_entries[a], idx.data(), n, std::nullopt);
                    block.values[a].column = std::make_shared<ColumnValue>(std::move(column));
                    block.values[a].validity =
                        Nullness::rebuilt_from(agg_entries[a]->validity, std::move(validity));
                }
            });
            fan(n_ranges, [&](std::size_t r) {
                std::vector<const ColumnEntry*> entries(agg_entries);
                for (std::size_t m = 0; m < n_morsels; ++m) {
                    const Block& block = blocks[m];
                    if (block.start[r] == block.start[r + 1]) {
                        continue;
                    }
                    for (std::size_t a = 0; a < n_aggs_; ++a) {
                        if (gathers(a)) {
                            entries[a] = &block.values[a];
                        }
                    }
                    accumulate_columns_into(block.gids.data(), entries, block.start[r],
                                            block.start[r + 1], flat_slots_.data(), scratch_.data(),
                                            skip);
                }
            });
            w0 = w1;
        }
        if (exec_->parallel_stats != nullptr) {
            exec_->parallel_stats->parallel_fields.fetch_add(1, std::memory_order_relaxed);
        }
        return true;
    }

    /// Accumulate a chunk whose gids never decrease across workers, each over
    /// a row range whose ends are moved forward to where the gid changes: a
    /// group's rows then all fall in one range, on one thread, in row order,
    /// so the result is the serial one bit for bit, nothing is merged, and no
    /// partial is allocated. The other two parallel paths size their state by
    /// EVERY group so far or need a 1M-row chunk, so a streamed sorted key
    /// (lineitem's l_orderkey, 983k-row row groups, 15M groups by the end)
    /// accumulated every chunk on one thread. Text aggregates share a boxed
    /// store and decline, as in `try_accumulate_owned_ranges`.
    auto try_accumulate_ascending(const std::uint32_t* gids,
                                  const std::vector<const ColumnEntry*>& agg_entries,
                                  std::size_t rows, const std::vector<std::uint8_t>* skip) -> bool {
        if (rows < phase_policy().sorted_min_rows || exec_ == nullptr ||
            par_.accumulation.decline != physical::FanOutDecline::None ||
            par_.accumulation.worker_cap < 2 || on_worker_pool_thread()) {
            return false;
        }
        for (std::size_t a = 0; a < n_aggs_; ++a) {
            if ((skip != nullptr && (*skip)[a] != 0U) || plan_[a].func == ir::AggFunc::Count ||
                plan_[a].func == ir::AggFunc::CountDistinct) {
                continue;
            }
            if (plan_[a].kind != ExprType::Int && plan_[a].kind != ExprType::Double) {
                return false;
            }
        }
        const std::size_t workers = par_.accumulation.worker_cap;
        const std::size_t ranges = std::min(workers * 4, rows / phase_policy().sorted_range_rows);
        if (ranges < 2) {
            return false;
        }
        std::vector<std::size_t> cut(ranges + 1, rows);
        cut[0] = 0;
        for (std::size_t r = 1; r < ranges; ++r) {
            std::size_t at = std::max(cut[r - 1], rows * r / ranges);
            while (at > 0 && at < rows && gids[at] == gids[at - 1]) {
                ++at;
            }
            cut[r] = at;
        }
        std::atomic<std::size_t> cursor{0};
        auto batch = process_worker_pool().submit(std::min(workers, ranges), [&](std::size_t) {
            for (std::size_t r = cursor.fetch_add(1, std::memory_order_relaxed); r < ranges;
                 r = cursor.fetch_add(1, std::memory_order_relaxed)) {
                if (cut[r] < cut[r + 1]) {
                    accumulate_columns_into(gids, agg_entries, cut[r], cut[r + 1],
                                            flat_slots_.data(), scratch_.data(), skip);
                }
            }
        });
        batch.wait();
        ascending_gid_accumulations().fetch_add(1, std::memory_order_relaxed);
        if (exec_->parallel_stats != nullptr) {
            exec_->parallel_stats->parallel_fields.fetch_add(1, std::memory_order_relaxed);
        }
        return true;
    }

    /// Accumulate `gids` either across workers or, when that is not worth it,
    /// serially — the one call every gid-assigning fast path ends with.
    void accumulate_gids(const std::uint32_t* gids,
                         const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows,
                         const std::vector<std::uint8_t>* skip = nullptr,
                         bool gids_ascending = false) {
        if (!(gids_ascending && try_accumulate_ascending(gids, agg_entries, rows, skip)) &&
            !try_accumulate_parallel(gids, agg_entries, rows, skip) &&
            !try_accumulate_owned_ranges(gids, agg_entries, rows, skip)) {
            accumulate_columns_into(gids, agg_entries, 0, rows, flat_slots_.data(), scratch_.data(),
                                    skip);
        }
        // Guarded here, not just inside `accumulate_distinct`, so this function
        // -- which every gid-assigning fast path ends with -- stays small enough
        // to inline when there is no distinct aggregate, which is the norm.
        if (has_count_distinct_) {
            accumulate_distinct(gids, agg_entries, rows, skip);
        }
    }

    /// Run `fn(lo, hi)` over `workers` contiguous shard ranges covering
    /// [0, kDistinctShards), each on its own pool thread when `workers >= 2`.
    /// A `(gid, value)` pair maps to one shard, so disjoint ranges never touch
    /// the same set and no locking is needed.
    template <typename Fn>
    void run_shard_ranges(std::size_t workers, const Fn& fn) {
        if (workers < 2) {
            fn(std::size_t{0}, kDistinctShards);
            return;
        }
        auto& pool = process_worker_pool();
        const std::size_t grain = (kDistinctShards + workers - 1) / workers;
        std::atomic<std::size_t> cursor{0};
        auto batch = pool.submit(workers, [&](std::size_t) {
            while (true) {
                const std::size_t w = cursor.fetch_add(1, std::memory_order_relaxed);
                const std::size_t lo = w * grain;
                if (lo >= kDistinctShards) {
                    return;
                }
                fn(lo, std::min(kDistinctShards, lo + grain));
            }
        });
        batch.wait();
        if (exec_ != nullptr && exec_->parallel_stats != nullptr) {
            exec_->parallel_stats->parallel_fields.fetch_add(1, std::memory_order_relaxed);
        }
    }

    /// The non-null rows of [0, rows), bucketed by the shard their
    /// `(gid, value)` pair hashes to: shard `s` owns
    /// `rows[offset[s] .. offset[s + 1])`, in ascending row order.
    struct ShardRows {
        std::vector<std::uint32_t> rows;
        std::array<std::size_t, kDistinctShards + 1> offset{};
    };

    /// Hash every row ONCE, in parallel, and bucket it by shard. The shard
    /// workers then visit only their own rows: scanning the whole column per
    /// worker hashed each row once per worker, which at 8 workers was most
    /// of the accumulation (PDS-H q21's two `n_unique`s over 3.5M rows).
    template <typename ShardOf>
    [[nodiscard]] auto partition_by_shard(std::size_t workers, std::size_t rows,
                                          const ValidityBitmap* validity,
                                          const ShardOf& shard_of) const -> ShardRows {
        constexpr std::uint8_t kNull = 0xFF;
        static_assert(kDistinctShards < kNull);
        std::vector<std::uint8_t> shard(rows);
        std::vector<std::array<std::size_t, kDistinctShards>> counts(workers);
        const std::size_t span = (rows + workers - 1) / workers;
        const auto for_each_range = [&](const auto& fn) {
            auto& pool = process_worker_pool();
            std::atomic<std::size_t> cursor{0};
            auto batch = pool.submit(workers, [&](std::size_t) {
                while (true) {
                    const std::size_t w = cursor.fetch_add(1, std::memory_order_relaxed);
                    if (w >= workers) {
                        return;
                    }
                    const std::size_t lo = std::min(rows, w * span);
                    fn(w, lo, std::min(rows, lo + span));
                }
            });
            batch.wait();
        };
        for_each_range([&](std::size_t w, std::size_t lo, std::size_t hi) {
            auto& count = counts[w];
            count.fill(0);
            for (std::size_t row = lo; row < hi; ++row) {
                if (validity != nullptr && !(*validity)[row]) {
                    shard[row] = kNull;
                    continue;
                }
                const auto s = static_cast<std::uint8_t>(shard_of(row));
                shard[row] = s;
                ++count[s];
            }
        });
        ShardRows out;
        // starts[w][s]: where range w writes its first shard-s row.
        std::vector<std::array<std::size_t, kDistinctShards>> starts(workers);
        std::size_t at = 0;
        for (std::size_t s = 0; s < kDistinctShards; ++s) {
            out.offset[s] = at;
            for (std::size_t w = 0; w < workers; ++w) {
                starts[w][s] = at;
                at += counts[w][s];
            }
        }
        out.offset[kDistinctShards] = at;
        out.rows.resize(at);
        for_each_range([&](std::size_t w, std::size_t lo, std::size_t hi) {
            auto& next = starts[w];
            for (std::size_t row = lo; row < hi; ++row) {
                const std::uint8_t s = shard[row];
                if (s != kNull) {
                    out.rows[next[s]++] = static_cast<std::uint32_t>(row);
                }
            }
        });
        return out;
    }

    /// Fold rows [0, rows) of every CountDistinct aggregation's input column
    /// into its shards. `gids == nullptr` means the ungrouped single group 0.
    void accumulate_distinct(const std::uint32_t* gids,
                             const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows,
                             const std::vector<std::uint8_t>* skip = nullptr) {
        if (!has_count_distinct_ || rows == 0) {
            return;
        }
        for (std::size_t a = 0; a < n_aggs_; ++a) {
            if (plan_[a].func != ir::AggFunc::CountDistinct) {
                continue;
            }
            if (skip != nullptr && (*skip)[a] != 0U) {
                continue;
            }
            const ColumnEntry& entry = *agg_entries[a];
            const ValidityBitmap* validity =
                entry.validity.has_value() ? &*entry.validity : nullptr;
            DistinctAgg& da = distinct_[a];

            const std::size_t shard_workers =
                (exec_ != nullptr && par_.accumulation.decline == physical::FanOutDecline::None &&
                 !on_worker_pool_thread() && rows >= (std::size_t{1} << 16U))
                    ? std::min<std::size_t>(kDistinctShards, par_.accumulation.worker_cap)
                    : std::size_t{1};

            const auto gid_at = [&](std::size_t row) -> std::uint32_t {
                return gids == nullptr ? 0U : gids[row];
            };

            if (da.is_string) {
                const bool categorical = plan_[a].categorical;
                const Column<std::string>* scol =
                    categorical ? nullptr : &std::get<Column<std::string>>(*entry.column);
                const Column<Categorical>* ccol =
                    categorical ? &std::get<Column<Categorical>>(*entry.column) : nullptr;
                const auto view_at = [&](std::size_t row) -> std::string_view {
                    return categorical ? std::string_view{(*ccol)[row]}
                                       : std::string_view{(*scol)[row]};
                };
                const auto shard_of = [&](std::size_t row) -> std::size_t {
                    const std::string_view sv = view_at(row);
                    return (robin_hood::hash_bytes(sv.data(), sv.size()) ^
                            robin_hood::hash_int(gid_at(row))) &
                           (kDistinctShards - 1);
                };
                const auto insert = [&](std::string& key, std::size_t row, std::size_t shard) {
                    const std::uint32_t gid = gid_at(row);
                    key.resize(sizeof(gid));
                    std::memcpy(key.data(), &gid, sizeof(gid));
                    key.append(view_at(row));
                    da.str[shard].insert(key);
                };
                if (shard_workers < 2) {
                    std::string key;
                    for (std::size_t row = 0; row < rows; ++row) {
                        if (validity == nullptr || (*validity)[row]) {
                            insert(key, row, shard_of(row));
                        }
                    }
                    continue;
                }
                const ShardRows parts = partition_by_shard(shard_workers, rows, validity, shard_of);
                run_shard_ranges(shard_workers, [&](std::size_t lo, std::size_t hi) {
                    std::string key;
                    for (std::size_t shard = lo; shard < hi; ++shard) {
                        for (std::size_t i = parts.offset[shard]; i < parts.offset[shard + 1];
                             ++i) {
                            insert(key, parts.rows[i], shard);
                        }
                    }
                });
                continue;
            }

            const ExprType kind = plan_[a].kind;
            // An Int column's values, resolved once: data() throws for compact
            // Int32 storage. The width test is loop-invariant beside the hash
            // insert, and both widths give the same sign-extended key bits.
            const std::int64_t* wide_ints = nullptr;
            const std::int32_t* narrow_ints = nullptr;
            if (const auto* ints = std::get_if<Column<std::int64_t>>(entry.column.get())) {
                if (ints->is_compact_int32()) {
                    narrow_ints = ints->compact_int32_data();
                } else {
                    wide_ints = std::as_const(*ints).data();
                }
            }
            const auto bits_at = [&](std::size_t row) -> std::uint64_t {
                switch (kind) {
                    case ExprType::Double:
                        return key_double_bits(
                            std::get<Column<double>>(std::as_const(*entry.column)).data()[row]);
                    case ExprType::Date:
                        return static_cast<std::uint32_t>(
                            std::get<Column<Date>>(*entry.column)[row].days);
                    case ExprType::Timestamp:
                        return static_cast<std::uint64_t>(
                            std::get<Column<Timestamp>>(*entry.column)[row].nanos);
                    case ExprType::Bool:
                        return std::get<Column<bool>>(*entry.column)[row] ? 1U : 0U;
                    default:  // Int
                        return static_cast<std::uint64_t>(narrow_ints != nullptr
                                                              ? std::int64_t{narrow_ints[row]}
                                                              : wide_ints[row]);
                }
            };
            const auto key_at = [&](std::size_t row) -> DistinctKey {
                return DistinctKey{.gid = gid_at(row), .bits = bits_at(row)};
            };
            const auto shard_of = [&](std::size_t row) -> std::size_t {
                return DistinctKeyHash{}(key_at(row)) & (kDistinctShards - 1);
            };
            if (shard_workers < 2) {
                for (std::size_t row = 0; row < rows; ++row) {
                    if (validity == nullptr || (*validity)[row]) {
                        const DistinctKey k = key_at(row);
                        da.num[DistinctKeyHash{}(k) & (kDistinctShards - 1)].insert(k);
                    }
                }
                continue;
            }
            const ShardRows parts = partition_by_shard(shard_workers, rows, validity, shard_of);
            run_shard_ranges(shard_workers, [&](std::size_t lo, std::size_t hi) {
                for (std::size_t shard = lo; shard < hi; ++shard) {
                    for (std::size_t i = parts.offset[shard]; i < parts.offset[shard + 1]; ++i) {
                        da.num[shard].insert(key_at(parts.rows[i]));
                    }
                }
            });
        }
    }

    /// The distinct count per group for aggregation `a`, in gid order.
    [[nodiscard]] auto distinct_counts_for(std::size_t a) const -> std::vector<std::int64_t> {
        std::vector<std::int64_t> out(n_groups_, 0);
        const DistinctAgg& da = distinct_[a];
        if (da.is_string) {
            for (const auto& shard : da.str) {
                for (const std::string& key : shard) {
                    std::uint32_t gid = 0;
                    std::memcpy(&gid, key.data(), sizeof(gid));
                    if (gid < out.size()) {
                        ++out[gid];
                    }
                }
            }
        } else {
            for (const auto& shard : da.num) {
                for (const DistinctKey& k : shard) {
                    if (k.gid < out.size()) {
                        ++out[k.gid];
                    }
                }
            }
        }
        return out;
    }

    // A physical Float64 column has no integer-reader metadata. Bind shape,
    // validity and slot strides once, so unused integer paths cannot inflate
    // its row-loop register state.
    /// The Int64 twin of `accumulate_double_column`, for either physical
    /// width (`Value` is `std::int64_t` or a compact `std::int32_t`).
    template <typename GidT, bool HasNulls, typename Value>
    IBEX_NOINLINE static void accumulate_int_column(const GidT* gids, const Value* data,
                                                    const ValidityBitmap* validity,
                                                    std::size_t begin, std::size_t end,
                                                    AggSlotCore* base, std::size_t n_aggs,
                                                    std::size_t agg_i, double* scratch_base,
                                                    std::size_t scratch_stride,
                                                    std::size_t scratch_offset, ir::AggFunc func) {
        const auto slot_for = [=](GidT g) -> AggSlotCore& {
            return base[(static_cast<std::size_t>(g) * n_aggs) + agg_i];
        };
        const auto scratch_at = [=](GidT g) -> double* {
            return scratch_base + (static_cast<std::size_t>(g) * scratch_stride) + scratch_offset;
        };
        switch (func) {
            case ir::AggFunc::Sum:
            case ir::AggFunc::SumOrNull:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    slot.int_value += data[row];
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Mean:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    slot.double_value += static_cast<double>(data[row]);
                    slot.count++;
                }
                break;
            case ir::AggFunc::Min:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    const std::int64_t v = data[row];
                    slot.int_value = slot.present() ? std::min(slot.int_value, v) : v;
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Max:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    const std::int64_t v = data[row];
                    slot.int_value = slot.present() ? std::max(slot.int_value, v) : v;
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Stddev:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    agg_update_stddev(slot_for(gids[row]), scratch_at(gids[row])[0],
                                      static_cast<double>(data[row]));
                }
                break;
            case ir::AggFunc::Skew:
            case ir::AggFunc::Kurtosis:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    double* scr = scratch_at(gids[row]);
                    agg_update_moments(slot_for(gids[row]), scr[0], scr[1], scr[2],
                                       static_cast<double>(data[row]));
                }
                break;
            case ir::AggFunc::First:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    if (!slot.present()) {
                        slot.int_value = data[row];
                        slot.mark_present();
                    }
                }
                break;
            case ir::AggFunc::Last:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    slot.int_value = data[row];
                    slot.mark_present();
                }
                break;
            default:
                break;
        }
    }

    template <typename GidT, bool HasNulls>
    IBEX_NOINLINE static void accumulate_double_column(
        const GidT* gids, const double* data, const ValidityBitmap* validity, std::size_t begin,
        std::size_t end, AggSlotCore* base, std::size_t n_aggs, std::size_t agg_i,
        double* scratch_base, std::size_t scratch_stride, std::size_t scratch_offset,
        ir::AggFunc func) {
        const auto slot_for = [=](GidT g) -> AggSlotCore& {
            return base[(static_cast<std::size_t>(g) * n_aggs) + agg_i];
        };
        const auto scratch_at = [=](GidT g) -> double* {
            return scratch_base + (static_cast<std::size_t>(g) * scratch_stride) + scratch_offset;
        };
        switch (func) {
            case ir::AggFunc::Sum:
            case ir::AggFunc::SumOrNull:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    slot.double_value += data[row];
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Mean:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    slot.double_value += data[row];
                    slot.count++;
                }
                break;
            case ir::AggFunc::Min:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    const double v = data[row];
                    slot.double_value = slot.present() ? float_min(slot.double_value, v) : v;
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Max:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    const double v = data[row];
                    slot.double_value = slot.present() ? float_max(slot.double_value, v) : v;
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Stddev:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    agg_update_stddev(slot_for(gids[row]), scratch_at(gids[row])[0], data[row]);
                }
                break;
            case ir::AggFunc::Skew:
            case ir::AggFunc::Kurtosis:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    double* scr = scratch_at(gids[row]);
                    agg_update_moments(slot_for(gids[row]), scr[0], scr[1], scr[2], data[row]);
                }
                break;
            case ir::AggFunc::First:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    if (!slot.present()) {
                        slot.double_value = data[row];
                        slot.mark_present();
                    }
                }
                break;
            case ir::AggFunc::Last:
                for (std::size_t row = begin; row < end; ++row) {
                    if constexpr (HasNulls) {
                        if (!(*validity)[row])
                            continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    slot.double_value = data[row];
                    slot.mark_present();
                }
                break;
            default:
                break;
        }
    }

    /// Scatter-accumulate rows [begin, end) into `base`, indexed by
    /// `gids[row] * n_aggs_ + agg_i`. `base` is the caller's slot array —
    /// `flat_slots_` for the serial path, a worker-private array for the
    /// parallel one — and `GidT` covers both assigned gids (uint32_t) and raw
    /// Categorical codes (int32_t), which are already dense indices.
    ///
    template <typename GidT>
    void accumulate_columns_into(const GidT* gids,
                                 const std::vector<const ColumnEntry*>& agg_entries,
                                 std::size_t begin, std::size_t end, AggSlotCore* base,
                                 double* scratch_base,
                                 const std::vector<std::uint8_t>* skip = nullptr,
                                 bool partial = false) {
        AggSlotCore* fs = base;
        const std::size_t rows = end;
        for (std::size_t agg_i = 0; agg_i < n_aggs_; ++agg_i) {
            if (skip != nullptr && (*skip)[agg_i] != 0U) {
                continue;
            }
            // Takes GidT so a signed Categorical code indexes without an
            // implicit narrowing conversion at each of the ~19 call sites.
            const auto slot_for = [&](GidT g) -> AggSlotCore& {
                return fs[(static_cast<std::size_t>(g) * n_aggs_) + agg_i];
            };
            if (plan_[agg_i].func == ir::AggFunc::Count) {
                for (std::size_t row = begin; row < rows; ++row) {
                    slot_for(gids[row]).count++;
                }
                continue;
            }
            if (plan_[agg_i].func == ir::AggFunc::CountDistinct) {
                continue;  // streamed into `distinct_` shards, not the slot
            }

            const auto& entry = *agg_entries[agg_i];
            const ValidityBitmap* validity =
                entry.validity.has_value() ? &*entry.validity : nullptr;
            const bool has_nulls = validity != nullptr;

            if (plan_[agg_i].kind == ExprType::Bool) {
                const auto& values = std::get<Column<bool>>(*entry.column);
                for (std::size_t row = begin; row < rows; ++row) {
                    if (has_nulls && !(*validity)[row]) {
                        continue;
                    }
                    auto& slot = slot_for(gids[row]);
                    if (plan_[agg_i].func == ir::AggFunc::Last || !slot.present()) {
                        slot.int_value = values[row] ? 1 : 0;
                        slot.mark_present();
                    }
                }
            } else if (is_temporal(plan_[agg_i].kind)) {
                const ir::AggFunc func = plan_[agg_i].func;
                for (std::size_t row = begin; row < rows; ++row) {
                    if (has_nulls && !(*validity)[row]) {
                        continue;
                    }
                    keep_temporal(slot_for(gids[row]), func, temporal_raw(*entry.column, row));
                }
            } else if (plan_[agg_i].kind == ExprType::Double) {
                // The shared_ptr remains mutable through a const ColumnEntry.
                // Read through a const variant so parallel workers cannot
                // detach (and race on) borrowed Arrow storage.
                const double* data = std::get<Column<double>>(std::as_const(*entry.column)).data();
                if (has_nulls) {
                    accumulate_double_column<GidT, true>(
                        gids, data, validity, begin, rows, fs, n_aggs_, agg_i, scratch_base,
                        scratch_stride_, scratch_offset_[agg_i], plan_[agg_i].func);
                } else {
                    accumulate_double_column<GidT, false>(
                        gids, data, validity, begin, rows, fs, n_aggs_, agg_i, scratch_base,
                        scratch_stride_, scratch_offset_[agg_i], plan_[agg_i].func);
                }
                continue;
            } else if (plan_[agg_i].kind == ExprType::Int) {
                // As the Double path: one width test, then an out-of-line
                // loop over a raw pointer. Inlined here as a generic lambda,
                // the doubled switch cost q7 (max - min by id3) 60%.
                with_physical_values(
                    std::get<Column<std::int64_t>>(std::as_const(*entry.column)),
                    [&](const auto* data) {
                        if (has_nulls) {
                            accumulate_int_column<GidT, true>(
                                gids, data, validity, begin, rows, fs, n_aggs_, agg_i, scratch_base,
                                scratch_stride_, scratch_offset_[agg_i], plan_[agg_i].func);
                        } else {
                            accumulate_int_column<GidT, false>(
                                gids, data, validity, begin, rows, fs, n_aggs_, agg_i, scratch_base,
                                scratch_stride_, scratch_offset_[agg_i], plan_[agg_i].func);
                        }
                    });
            } else {
                if (partial) {
                    const auto func = plan_[agg_i].func;
                    for (std::size_t row = begin; row < rows; ++row) {
                        if (!has_nulls || (*validity)[row]) {
                            accumulate_text_row(slot_for(gids[row]), *entry.column, func, row);
                        }
                    }
                    continue;
                }
                if (cat_agg_coded(agg_i)) {
                    const auto& cats = std::get<Column<Categorical>>(*entry.column);
                    const bool last = plan_[agg_i].func == ir::AggFunc::Last;
                    for (std::size_t row = begin; row < rows; ++row) {
                        if (has_nulls && !(*validity)[row]) {
                            continue;
                        }
                        auto& slot = slot_for(gids[row]);
                        if (last || !slot.present()) {
                            slot.int_value = cats.code_at(row);
                            slot.mark_present();
                        }
                    }
                    continue;
                }
                const bool categorical = plan_[agg_i].categorical;
                const auto value_at = [&](std::size_t row) -> std::string {
                    if (categorical) {
                        return std::string(std::get<Column<Categorical>>(*entry.column)[row]);
                    }
                    return std::string(std::get<Column<std::string>>(*entry.column)[row]);
                };
                const ir::AggFunc text_func = plan_[agg_i].func;
                if (text_func == ir::AggFunc::Min || text_func == ir::AggFunc::Max) {
                    for (std::size_t row = begin; row < rows; ++row) {
                        if (has_nulls && !(*validity)[row])
                            continue;
                        auto& slot = slot_for(gids[row]);
                        auto& held =
                            text_at((static_cast<std::size_t>(gids[row]) * n_aggs_) + agg_i);
                        const std::string_view value = text_cell(*entry.column, row);
                        if (!slot.present() ||
                            text_extreme_replaces(text_func, value, std::get<std::string>(held))) {
                            held = std::string(value);
                            slot.mark_present();
                        }
                    }
                } else if (text_func == ir::AggFunc::First) {
                    for (std::size_t row = begin; row < rows; ++row) {
                        if (has_nulls && !(*validity)[row])
                            continue;
                        auto& slot = slot_for(gids[row]);
                        if (!slot.present()) {
                            text_at((static_cast<std::size_t>(gids[row]) * n_aggs_) + agg_i) =
                                value_at(row);
                            slot.mark_present();
                        }
                    }
                } else {
                    for (std::size_t row = begin; row < rows; ++row) {
                        if (has_nulls && !(*validity)[row])
                            continue;
                        auto& slot = slot_for(gids[row]);
                        text_at((static_cast<std::size_t>(gids[row]) * n_aggs_) + agg_i) =
                            value_at(row);
                        slot.mark_present();
                    }
                }
            }
        }
    }

    /// Accumulate rows [begin, end) of a global aggregate into `slots`
    /// (n_aggs_ entries, caller-owned). No gid indirection: the compiler sees
    /// a plain reduction over a contiguous range, which is also what lets a
    /// worker own a private copy.
    /// Parallel single-key Categorical group-by. Returns false when the shape
    /// is not eligible and the caller should run the serial path.
    ///
    /// A Categorical code is already a dense index into the dictionary, so a
    /// worker needs no hash table at all: it accumulates into a private slot
    /// array indexed by code. That bounds the partial state by DICTIONARY
    /// SIZE, which is what makes per-worker group state affordable here and
    /// keeps `by symbol` (a few hundred groups) cheap.
    ///
    /// Group order is Ibex's observed first-occurrence order, and the merge
    /// preserves it exactly: morsels are contiguous ascending row ranges, and
    /// merging them in ascending order while walking each morsel's own
    /// first-seen code list visits codes in precisely the order a serial scan
    /// would have met them.

    /// Accumulate morsel `m` of `rows` into its private slice of `partials`.
    /// Reads only state fixed by the first chunk (`plan_`, the slot layout),
    /// so it may run on any worker while the operator keeps pulling input.
    ///
    /// `first_rows`, when given, records the row where each cell in
    /// `partials.seen[m]` first appeared: a worker computing partials over
    /// unit-local dictionary codes hands those rows to the merge, which reads
    /// the shared codes there instead of remapping every row.
    template <typename IndexT, typename Prepare>
    void run_dense_morsel(const IndexT* index_of_row,
                          const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows,
                          std::size_t m, Prepare& prepare_range, DensePartials& partials,
                          std::vector<std::uint8_t>& local_seen,
                          std::vector<std::uint32_t>* first_rows = nullptr) {
        const std::size_t grain = (rows + partials.morsels - 1) / partials.morsels;
        const std::size_t begin = m * grain;
        const std::size_t end = std::min(rows, begin + grain);
        if (begin >= end) {
            return;
        }
        std::ranges::fill(local_seen, std::uint8_t{0});
        auto& order = partials.seen[m];
        AggSlotCore* slots = &partials.slots[m * partials.n_cells * n_aggs_];
        double* scratch = partials.scratch.data() + (m * partials.n_cells * scratch_stride_);
        // A block at a time: its cells are computed, then every aggregate
        // reads them while they are still in L1. Over the whole morsel at once
        // (1.25M rows on 8 cores over 10M), each aggregate re-read the morsel's
        // 5 MB of cells from memory. Rows still reach each slot in row order,
        // so the partials are the same bits.
        constexpr std::size_t kBlockRows = 4096;
        for (std::size_t block = begin; block < end; block += kBlockRows) {
            const std::size_t block_end = std::min(end, block + kBlockRows);
            prepare_range(block, block_end);
            for (std::size_t row = block; row < block_end; ++row) {
                const auto cell = static_cast<std::size_t>(index_of_row[row]);
                if (local_seen[cell] == 0) {
                    local_seen[cell] = 1;
                    order.push_back(static_cast<std::uint32_t>(cell));
                    if (first_rows != nullptr) {
                        first_rows->push_back(static_cast<std::uint32_t>(row));
                    }
                }
            }
            accumulate_columns_into(index_of_row, agg_entries, block, block_end, slots, scratch,
                                    nullptr, true);
        }
    }

    /// Fold one chunk's morsel partials into `flat_slots_`, morsels in
    /// ascending order, assigning a gid the first time a cell is seen. Serial,
    /// and the only step that touches group state.
    template <typename NewGroup>
    void merge_dense_partials(const DensePartials& partials, std::vector<std::uint32_t>& dense_gid,
                              NewGroup& new_group,
                              const std::vector<const ColumnEntry*>& agg_entries) {
        merge_dense_partials(
            partials, dense_gid, new_group, agg_entries,
            [](std::size_t /*m*/, std::size_t /*k*/, std::size_t cell) { return cell; });
    }

    /// As above, where a partial's cell (which indexes its slots) and the cell
    /// the operator's dense index knows the group by can differ:
    /// `dense_cell_of(m, k, cell)` maps the k-th cell morsel m saw to the latter.
    template <typename NewGroup, typename DenseCellOf>
    void merge_dense_partials(const DensePartials& partials, std::vector<std::uint32_t>& dense_gid,
                              NewGroup& new_group,
                              const std::vector<const ColumnEntry*>& agg_entries,
                              const DenseCellOf& dense_cell_of) {
        const std::size_t n_cells = partials.n_cells;
        for (std::size_t m = 0; m < partials.morsels; ++m) {
            const AggSlotCore* src = &partials.slots[m * n_cells * n_aggs_];
            const double* src_scratch = partials.scratch.data() + (m * n_cells * scratch_stride_);
            for (std::size_t k = 0; k < partials.seen[m].size(); ++k) {
                const auto idx = static_cast<std::size_t>(partials.seen[m][k]);
                const std::size_t dense = dense_cell_of(m, k, idx);
                std::uint32_t gid = dense_gid[dense];
                if (gid == kNoGid) {
                    gid = new_group(dense);
                    dense_gid[dense] = gid;
                }
                AggSlotCore* dst = &flat_slots_[(static_cast<std::size_t>(gid) * n_aggs_)];
                for (std::size_t a = 0; a < n_aggs_; ++a) {
                    merge_partial_slot(
                        dst[a], src[(idx * n_aggs_) + a], gid, a, agg_entries,
                        scratch_stride_ == 0 ? nullptr : src_scratch + (idx * scratch_stride_));
                }
            }
        }
    }

    /// Fused discovery + accumulation over a DENSE per-row group index.
    ///
    /// A Categorical code is a dense index into its dictionary; a tuple of
    /// Categorical codes is a dense index into their Cartesian product, when
    /// that product is bounded. Both are the same algorithm, and it is the one
    /// that removes a whole pass: each morsel accumulates into a private
    /// `n_cells x n_aggs` slot array indexed directly by that number, so there
    /// is no hash probe, no gid array to materialize, and no separate Discovery
    /// pass to write one. The merge walks morsels in ascending order and
    /// assigns a gid the first time a cell is seen, which is what makes the
    /// group order first-occurrence order.
    ///
    /// `index_of_row` is read for rows [0, rows). `prepare_range(begin, end)`
    /// fills it for one morsel and runs on that morsel's worker -- a no-op for
    /// the single-key path, whose codes already exist as an array. Ranges are
    /// disjoint, so filling a shared buffer from it is safe.
    /// `new_group(cell)` allocates the gid and records the group's key; it runs
    /// serially, in the merge.
    template <typename IndexT, typename Prepare, typename NewGroup>
    void run_dense_fused(const IndexT* index_of_row, std::size_t n_cells,
                         const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows,
                         std::vector<std::uint32_t>& dense_gid, std::size_t morsels,
                         Prepare prepare_range, NewGroup new_group) {
        DensePartials partials(morsels, n_cells, n_aggs_, scratch_stride_);
        const auto run_morsel = [&](std::size_t m, std::vector<std::uint8_t>& local_seen) {
            run_dense_morsel(index_of_row, agg_entries, rows, m, prepare_range, partials,
                             local_seen);
        };
        const std::size_t threads =
            exec_ != nullptr && par_.accumulation.decline == physical::FanOutDecline::None
                ? std::min(morsels, par_.accumulation.worker_cap)
                : std::size_t{1};
        const bool fanned_out = threads >= 2 && !on_worker_pool_thread();
        if (fanned_out) {
            auto& pool = process_worker_pool();
            std::atomic<std::size_t> cursor{0};
            auto batch = pool.submit(threads, [&](std::size_t) {
                std::vector<std::uint8_t> local_seen(n_cells, 0);
                while (true) {
                    const std::size_t m = cursor.fetch_add(1, std::memory_order_relaxed);
                    if (m >= morsels) {
                        return;
                    }
                    run_morsel(m, local_seen);
                }
            });
            batch.wait();
        } else {
            std::vector<std::uint8_t> local_seen(n_cells, 0);
            for (std::size_t m = 0; m < morsels; ++m) {
                run_morsel(m, local_seen);
            }
        }

        merge_dense_partials(partials, dense_gid, new_group, agg_entries);
        if (fanned_out && exec_ != nullptr && exec_->parallel_stats != nullptr) {
            // Counts a fan-out, not a partition. The morsels are cut the same
            // way either way, so counting them when they ran inline would
            // report parallelism that never happened.
            exec_->parallel_stats->parallel_fields.fetch_add(1, std::memory_order_relaxed);
        }
    }

    /// Each nullable categorical column gets one extra dense cell. Sparse
    /// discovery stores -1 for null, even if a later chunk has no bitmap.
    auto process_rows_cat_multi_nullable(const std::vector<const ColumnEntry*>& group_entries,
                                         const std::vector<const ColumnEntry*>& agg_entries,
                                         std::size_t rows) -> std::optional<std::string> {
        nullable_cat_key_chunks().fetch_add(1, std::memory_order_relaxed);
        if (auto error = translate_deferred_keys(); error.has_value()) {
            return error;
        }
        const std::size_t n_keys = group_entries.size();
        multi_cat_nullable_.resize(n_keys, 0U);
        std::vector<const Column<Categorical>*> cat_cols(n_keys);
        std::vector<const ValidityBitmap*> valid(n_keys, nullptr);
        for (std::size_t c = 0; c < n_keys; ++c) {
            cat_cols[c] = &std::get<Column<Categorical>>(*group_entries[c]->column);
            if (const std::optional<ValidityBitmap>& bits = group_entries[c]->validity;
                bits.has_value()) {
                valid[c] = &*bits;
                multi_cat_nullable_[c] = 1U;
                multi_cat_any_nullable_ = true;
            }
        }
        const CatCellPlan plan = cat_cell_plan(cat_cols, multi_cat_nullable_);
        if (!multi_dense_ || !plan.dense_possible) {
            return process_sparse_cat_codes(cat_cols, agg_entries, rows, &valid);
        }
        ensure_multi_cat_dense(plan);
        std::vector<const Column<Categorical>::code_type*> raws(n_keys);
        for (std::size_t c = 0; c < n_keys; ++c) {
            raws[c] = cat_cols[c]->codes_data();
        }
        multi_cat_cells_.resize(rows);
        auto* cells = multi_cat_cells_.data();
        const auto fill = [&](std::size_t begin, std::size_t end) {
            for (std::size_t row = begin; row < end; ++row) {
                std::uint64_t cell = 0;
                for (std::size_t c = 0; c < n_keys; ++c) {
                    const std::uint64_t index = valid[c] != nullptr && !(*valid[c])[row]
                                                    ? plan.dict_sizes[c] - 1
                                                    : static_cast<std::uint64_t>(raws[c][row]);
                    cell += index * plan.strides[c];
                }
                cells[row] = static_cast<std::uint32_t>(cell);
            }
        };
        const auto n_cells = static_cast<std::size_t>(plan.total_cells);
        const std::size_t morsels = aggs_are_slot_combinable(accumulation_can_fan_out())
                                        ? dense_morsel_count(n_cells, rows)
                                        : 0;
        if (morsels != 0) {
            run_dense_fused(cells, n_cells, agg_entries, rows, multi_cat_cell_dense_, morsels, fill,
                            [&](std::size_t cell) { return new_multi_cat_group(plan, cell); });
            publish_fused_accumulation();
            return std::nullopt;
        }
        fill(0, rows);
        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();
        assign_cat_cell_gids(plan, rows, cells, gids);
        publish_discovered(agg_entries, rows);
        return std::nullopt;
    }

    /// One Categorical key with a validity bitmap: a null row is cell
    /// `n_codes`, one past every code, so it groups through the same dense
    /// array as the codes and never reads the code stored under it. The
    /// null cell lives at the end of `cat_dense_gid_` only for this chunk;
    /// its gid is kept in `cat_null_gid_`, so a later chunk -- with nulls or
    /// without, with a grown dictionary or not -- indexes codes as before.
    void process_rows_cat_nullable(const Column<Categorical>& cat, const ValidityBitmap& valid,
                                   const std::vector<const ColumnEntry*>& agg_entries,
                                   std::size_t rows) {
        nullable_cat_key_chunks().fetch_add(1, std::memory_order_relaxed);
        const std::size_t n_codes = std::max(cat_dense_gid_.size(), cat.dictionary_size());
        cat_dense_gid_.resize(n_codes, kNoGid);
        const std::size_t null_cell = n_codes;
        const std::size_t n_cells = n_codes + 1;
        cat_dense_gid_.push_back(cat_null_gid_);
        const auto* codes = cat.codes_data();
        const auto cell_of = [&](std::size_t row) -> std::size_t {
            return valid[row] ? static_cast<std::size_t>(codes[row]) : null_cell;
        };
        const auto record = [&](std::size_t cell, std::uint32_t gid) {
            if (cell == null_cell) {
                cat_null_gid_ = gid;
                cat_order_.push_back(0);
            } else {
                cat_order_.push_back(static_cast<Column<Categorical>::code_type>(cell));
            }
        };
        const std::size_t morsels = aggs_are_slot_combinable(accumulation_can_fan_out())
                                        ? dense_morsel_count(n_cells, rows)
                                        : 0;
        if (morsels != 0) {
            cat_null_cells_.resize(rows);
            auto* cells = cat_null_cells_.data();
            run_dense_fused(
                cells, n_cells, agg_entries, rows, cat_dense_gid_, morsels,
                [&](std::size_t begin, std::size_t end) {
                    for (std::size_t row = begin; row < end; ++row) {
                        cells[row] = static_cast<std::uint32_t>(cell_of(row));
                    }
                },
                [&](std::size_t cell) {
                    const std::uint32_t gid = alloc_group();
                    record(cell, gid);
                    return gid;
                });
            cat_dense_gid_.pop_back();
            publish_fused_accumulation();
            return;
        }
        gids_buf_.resize(rows);
        auto* gids = gids_buf_.data();
        const auto grow = [&](std::size_t k) { cat_order_.resize(cat_order_.size() + k); };
        const auto record_at = [&](std::size_t cell, std::uint32_t gid) {
            if (cell == null_cell) {
                cat_null_gid_ = gid;  // one cell, so one writer
                cat_order_[gid] = 0;
            } else {
                cat_order_[gid] = static_cast<Column<Categorical>::code_type>(cell);
            }
        };
        if (!try_assign_dense_gids_parallel(rows, n_cells, cat_dense_gid_.data(), cell_of, grow,
                                            record_at, gids)) {
            std::uint32_t* dense = cat_dense_gid_.data();
            for (std::size_t row = 0; row < rows; ++row) {
                const std::size_t cell = cell_of(row);
                std::uint32_t gid = dense[cell];
                if (gid == kNoGid) {
                    gid = alloc_group();
                    dense[cell] = gid;
                    record(cell, gid);
                }
                gids[row] = gid;
            }
        }
        cat_dense_gid_.pop_back();
        publish_discovered(agg_entries, rows);
    }

    auto try_process_rows_cat_parallel(const Column<Categorical>& cat,
                                       const std::vector<const ColumnEntry*>& agg_entries,
                                       std::size_t rows) -> bool {
        if (!aggs_are_slot_combinable(accumulation_can_fan_out())) {
            return false;
        }
        const std::size_t dict_size = cat.dictionary_size();
        const std::size_t morsels = dense_morsel_count(dict_size, rows);
        if (morsels == 0) {
            return false;
        }
        // A Categorical code is already a dense index into [0, dict_size), and
        // dicts only grow and never reorder, so existing gids stay valid and
        // new entries just extend the array with sentinels.
        if (cat_dense_gid_.size() < dict_size) {
            cat_dense_gid_.resize(dict_size, kNoGid);
        }
        run_dense_fused(
            cat.codes_data(), dict_size, agg_entries, rows, cat_dense_gid_, morsels,
            [](std::size_t, std::size_t) {},
            [&](std::size_t cell) {
                const std::uint32_t gid = alloc_group();
                cat_order_.push_back(static_cast<Column<Categorical>::code_type>(cell));
                return gid;
            });
        return true;
    }

    /// `scratch_base` is this caller's moment region for the single group —
    /// `scratch_` serially, a worker-private slice per morsel in parallel.
    void accumulate_ungrouped_range_impl(const std::vector<const ColumnEntry*>& agg_entries,
                                         std::size_t begin, std::size_t end, AggSlotCore* slots,
                                         double* scratch_base, bool partial = false) {
        for (std::size_t agg_i = 0; agg_i < n_aggs_; ++agg_i) {
            AggSlotCore& slot = slots[agg_i];
            const auto func = plan_[agg_i].func;
            if (func == ir::AggFunc::Count) {
                slot.count += static_cast<std::int64_t>(end - begin);
                continue;
            }
            if (func == ir::AggFunc::CountDistinct) {
                continue;  // streamed into `distinct_` shards, not the slot
            }
            const auto& entry = *agg_entries[agg_i];
            const ValidityBitmap* validity =
                entry.validity.has_value() ? &*entry.validity : nullptr;
            const bool has_nulls = validity != nullptr;

            // One generic driver per storage kind; `step` is the per-row body.
            const auto each = [&](auto&& step) {
                if (has_nulls) {
                    for (std::size_t row = begin; row < end; ++row) {
                        if (!(*validity)[row]) {
                            continue;
                        }
                        step(row);
                    }
                } else {
                    for (std::size_t row = begin; row < end; ++row) {
                        step(row);
                    }
                }
            };

            if (plan_[agg_i].kind == ExprType::Bool) {
                const auto& values = std::get<Column<bool>>(*entry.column);
                each([&](std::size_t row) {
                    if (func == ir::AggFunc::Last || !slot.present()) {
                        slot.int_value = values[row] ? 1 : 0;
                        slot.mark_present();
                    }
                });
            } else if (is_temporal(plan_[agg_i].kind)) {
                each([&](std::size_t row) {
                    keep_temporal(slot, func, temporal_raw(*entry.column, row));
                });
            } else if (plan_[agg_i].kind == ExprType::Double) {
                const double* data = std::get<Column<double>>(std::as_const(*entry.column)).data();
                switch (func) {
                    case ir::AggFunc::Sum:
                    case ir::AggFunc::SumOrNull:
                        // has_value must track "saw a non-null value", not
                        // "the range was non-empty": sum over an all-null
                        // column is NULL, not 0.
                        each([&](std::size_t r) {
                            slot.double_value += data[r];
                            slot.mark_present();
                        });
                        break;
                    case ir::AggFunc::Mean:
                        each([&](std::size_t r) {
                            slot.double_value += data[r];
                            slot.count++;
                        });
                        break;
                    case ir::AggFunc::Min:
                        each([&](std::size_t r) {
                            slot.double_value =
                                slot.present() ? float_min(slot.double_value, data[r]) : data[r];
                            slot.mark_present();
                        });
                        break;
                    case ir::AggFunc::Max:
                        each([&](std::size_t r) {
                            slot.double_value =
                                slot.present() ? float_max(slot.double_value, data[r]) : data[r];
                            slot.mark_present();
                        });
                        break;
                    case ir::AggFunc::Stddev:
                        each([&](std::size_t r) {
                            agg_update_stddev(slot, scratch_base[scratch_offset_[agg_i]], data[r]);
                        });
                        break;
                    case ir::AggFunc::Skew:
                    case ir::AggFunc::Kurtosis:
                        each([&](std::size_t r) {
                            double* scr = scratch_base + scratch_offset_[agg_i];
                            agg_update_moments(slot, scr[0], scr[1], scr[2], data[r]);
                        });
                        break;
                    case ir::AggFunc::First:
                        each([&](std::size_t r) {
                            if (!slot.present()) {
                                slot.double_value = data[r];
                                slot.mark_present();
                            }
                        });
                        break;
                    case ir::AggFunc::Last:
                        each([&](std::size_t r) {
                            slot.double_value = data[r];
                            slot.mark_present();
                        });
                        break;
                    default:
                        break;
                }
            } else if (plan_[agg_i].kind == ExprType::Int) {
                // One width test, then a raw-pointer loop per width.
                with_physical_values(
                    std::get<Column<std::int64_t>>(std::as_const(*entry.column)),
                    [&](const auto* data) {
                        switch (func) {
                            case ir::AggFunc::Sum:
                            case ir::AggFunc::SumOrNull:
                                each([&](std::size_t r) {
                                    slot.int_value += data[r];
                                    slot.mark_present();
                                });
                                break;
                            case ir::AggFunc::Mean:
                                each([&](std::size_t r) {
                                    slot.double_value += static_cast<double>(data[r]);
                                    slot.count++;
                                });
                                break;
                            case ir::AggFunc::Min:
                                each([&](std::size_t r) {
                                    const std::int64_t v = data[r];
                                    slot.int_value =
                                        slot.present() ? std::min(slot.int_value, v) : v;
                                    slot.mark_present();
                                });
                                break;
                            case ir::AggFunc::Max:
                                each([&](std::size_t r) {
                                    const std::int64_t v = data[r];
                                    slot.int_value =
                                        slot.present() ? std::max(slot.int_value, v) : v;
                                    slot.mark_present();
                                });
                                break;
                            case ir::AggFunc::Stddev:
                                each([&](std::size_t r) {
                                    agg_update_stddev(slot, scratch_base[scratch_offset_[agg_i]],
                                                      static_cast<double>(data[r]));
                                });
                                break;
                            case ir::AggFunc::Skew:
                            case ir::AggFunc::Kurtosis:
                                each([&](std::size_t r) {
                                    double* scr = scratch_base + scratch_offset_[agg_i];
                                    agg_update_moments(slot, scr[0], scr[1], scr[2],
                                                       static_cast<double>(data[r]));
                                });
                                break;
                            case ir::AggFunc::First:
                                each([&](std::size_t r) {
                                    if (!slot.present()) {
                                        slot.int_value = data[r];
                                        slot.mark_present();
                                    }
                                });
                                break;
                            case ir::AggFunc::Last:
                                each([&](std::size_t r) {
                                    slot.int_value = data[r];
                                    slot.mark_present();
                                });
                                break;
                            default:
                                break;
                        }
                    });
            } else {
                const auto keep_row = [&](std::size_t row) {
                    if (partial) {
                        slot.int_value = static_cast<std::int64_t>(row);
                    } else {
                        text_at(agg_i) = std::string(text_cell(*entry.column, row));
                    }
                    slot.mark_present();
                };
                if (func == ir::AggFunc::Min || func == ir::AggFunc::Max) {
                    each([&](std::size_t r) {
                        if (partial) {
                            accumulate_text_row(slot, *entry.column, func, r);
                            return;
                        }
                        auto& held = text_at(agg_i);
                        const std::string_view value = text_cell(*entry.column, r);
                        if (!slot.present() ||
                            text_extreme_replaces(func, value, std::get<std::string>(held))) {
                            held = std::string(value);
                            slot.mark_present();
                        }
                    });
                } else if (func == ir::AggFunc::First || func == ir::AggFunc::Last) {
                    // The range's first non-null value, unless an earlier range
                    // already gave one; or its last non-null value. One string
                    // copied either way. (This used to overwrite on every row,
                    // which made First answer Last, and had no Last at all.)
                    const auto valid = [&](std::size_t row) {
                        return !has_nulls || (*validity)[row];
                    };
                    std::optional<std::size_t> pick;
                    if (func == ir::AggFunc::First) {
                        for (std::size_t row = begin; row < end && !slot.present(); ++row) {
                            if (valid(row)) {
                                pick = row;
                                break;
                            }
                        }
                    } else {
                        for (std::size_t row = end; row > begin; --row) {
                            if (valid(row - 1)) {
                                pick = row - 1;
                                break;
                            }
                        }
                    }
                    if (pick.has_value()) {
                        keep_row(*pick);
                    }
                }
            }
        }
    }

    /// Global aggregate over `rows`, optionally fanned out across workers.
    auto process_rows_ungrouped(const std::vector<const ColumnEntry*>& agg_entries,
                                std::size_t rows) -> std::optional<std::string> {
        // An empty input produces NO group here, hence no output row, like the
        // generic path, which only creates a group when a row arrives. The
        // one row SQL requires for an empty global aggregate (count 0, other
        // aggregates null) is added once, at the node level
        // (`global_aggregate_of_empty`), rather than by every kernel.
        if (rows == 0) {
            return std::nullopt;
        }
        if (n_groups_ == 0) {
            // build_output_chunk() reads group_keys_ for the generic key
            // layout, so the single group still needs its (empty) Key — the
            // generic path used to push one from its make_group lambda.
            group_keys_.push_key(Key{});
            alloc_group();
        }
        if (has_count_distinct_) {
            accumulate_distinct(nullptr, agg_entries, rows, nullptr);
        }
        AggSlotCore* dst = flat_slots_.data();

        const std::size_t morsels = ungrouped_morsels(rows);
        if (morsels < 2) {
            accumulate_ungrouped_range_impl(agg_entries, 0, rows, dst, scratch_.data());
            return std::nullopt;
        }

        // One private slot array per morsel, each written by exactly one
        // worker. Merging them in ascending morsel order — never completion
        // order — is what keeps First/Last correct and the float reduction
        // reproducible run to run.
        const std::size_t grain = (rows + morsels - 1) / morsels;
        std::vector<AggSlotCore> partials(morsels * n_aggs_);
        std::vector<double> ung_scratch(morsels * scratch_stride_, 0.0);

        // One morsel's work, identical whoever runs it -- which is the point:
        // the partial it writes and the slot it lands in depend on `m` alone.
        const auto run_morsel = [&](std::size_t m) {
            const std::size_t begin = m * grain;
            const std::size_t end = std::min(rows, begin + grain);
            if (begin < end) {
                accumulate_ungrouped_range_impl(agg_entries, begin, end, &partials[(m * n_aggs_)],
                                                ung_scratch.data() + (m * scratch_stride_), true);
            }
        };
        const std::size_t threads =
            exec_ != nullptr && par_.accumulation.decline == physical::FanOutDecline::None
                ? std::min(morsels, par_.accumulation.worker_cap)
                : std::size_t{1};
        // On a pool thread an outer fan-out already owns the pool (a nested
        // submit is safe, but would only re-divide it), and one worker gains
        // nothing from a round trip, so both run the morsels here. The
        // arithmetic is unchanged either way.
        if (threads >= 2 && !on_worker_pool_thread()) {
            auto& pool = process_worker_pool();
            std::atomic<std::size_t> cursor{0};
            auto batch = pool.submit(threads, [&](std::size_t) {
                while (true) {
                    const std::size_t m = cursor.fetch_add(1, std::memory_order_relaxed);
                    if (m >= morsels) {
                        return;
                    }
                    run_morsel(m);
                }
            });
            batch.wait();
            if (exec_ != nullptr && exec_->parallel_stats != nullptr) {
                exec_->parallel_stats->parallel_fields.fetch_add(1, std::memory_order_relaxed);
            }
        } else {
            for (std::size_t m = 0; m < morsels; ++m) {
                run_morsel(m);
            }
        }
        for (std::size_t m = 0; m < morsels; ++m) {
            for (std::size_t a = 0; a < n_aggs_; ++a) {
                merge_partial_slot(
                    dst[a], partials[(m * n_aggs_) + a], 0, a, agg_entries,
                    scratch_stride_ == 0 ? nullptr : ung_scratch.data() + (m * scratch_stride_));
            }
        }
        return std::nullopt;
    }

    /// How many row-morsels to split a global aggregate into; 1 = stay serial.
    ///
    /// A global aggregate has one group, so it has no per-group state to
    /// budget and nothing to merge but `n_aggs_` slots per morsel -- which is
    /// why it takes the shared row cut without the grouped paths' byte and
    /// merge-ratio gates.
    [[nodiscard]] auto ungrouped_morsels(std::size_t rows) const -> std::size_t {
        // A global text First/Last already finds its endpoint without scanning
        // all rows. Only split when another field has a reduction to do.
        const bool can_split_text =
            accumulation_can_fan_out() && std::ranges::any_of(plan_, [](const SlotPlan& agg) {
                return agg.func != ir::AggFunc::Count &&
                       (agg.kind != ExprType::String ||
                        (agg.func != ir::AggFunc::First && agg.func != ir::AggFunc::Last));
            });
        if (!aggs_are_slot_combinable(can_split_text)) {
            return 1;
        }
        return morsel_cut_from_rows(rows);
    }

    /// How one output column of the emitted chunk is written.
    ///
    /// `Whole` is the append path: variable-width output, the generic `Key`
    /// path, `CountDistinct`. Everything else is a fixed-width buffer that can
    /// be pre-sized once and then written by group index, which is what lets a
    /// narrow output still use the whole pool.
    /// `Str` is a String key column -- the single-string path's, or a text
    /// column of `group_keys_` -- laid out up front (offsets from per-block
    /// lengths) so its spans copy bytes in parallel.
    enum class EmitSlot : std::uint8_t { Whole, I64, F64, DateKey, TsKey, Cat, Str };

    /// One emission task: a column, and the half-open group range of it to
    /// write. `Whole` columns get exactly one task covering every group.
    struct EmitTask {
        std::size_t column = 0;
        std::size_t lo = 0;
        std::size_t hi = 0;
    };

    /// Group-range granularity. A `ValidityBitmap` word is 64 bits, so ranges
    /// aligned to 64 groups guarantee no two tasks write the same word --
    /// the same device `gather_columns_batched` uses for bit-packed columns.
    static constexpr std::size_t kEmitAlign = 64;

    static auto emit_slot_for_int_key(IntKeyKind kind) -> EmitSlot {
        switch (kind) {
            case IntKeyKind::Int64:
                return EmitSlot::I64;
            case IntKeyKind::Date:
                return EmitSlot::DateKey;
            case IntKeyKind::Ts:
                return EmitSlot::TsKey;
            case IntKeyKind::Cat:
                return EmitSlot::Cat;
            case IntKeyKind::Bool:
                // Bit-packed: no buffer to index, so appended in group order
                // by one task (`put_int_key`).
                return EmitSlot::Whole;
        }
        return EmitSlot::Whole;
    }

    /// Mirrors the output-column construction above: an aggregate is
    /// range-writable exactly when that switch gives it a fixed-width column.
    /// Written next to it deliberately -- the two disagreeing would size a
    /// column as one type and index it as another.
    static auto emit_slot_for_agg(ir::AggFunc func, ExprType kind) -> EmitSlot {
        switch (func) {
            case ir::AggFunc::Count:
                return EmitSlot::I64;
            case ir::AggFunc::Mean:
            case ir::AggFunc::Stddev:
            case ir::AggFunc::Skew:
            case ir::AggFunc::Kurtosis:
                return EmitSlot::F64;
            case ir::AggFunc::Sum:
            case ir::AggFunc::SumOrNull:
                return kind == ExprType::Double ? EmitSlot::F64 : EmitSlot::I64;
            case ir::AggFunc::Min:
            case ir::AggFunc::Max:
            case ir::AggFunc::First:
            case ir::AggFunc::Last:
                if (kind == ExprType::Double) {
                    return EmitSlot::F64;
                }
                return kind == ExprType::Int ? EmitSlot::I64 : EmitSlot::Whole;
            default:
                // CountDistinct builds one per-group vector for the column, so
                // splitting it would rebuild that vector per range.
                return EmitSlot::Whole;
        }
    }

    /// Size a range-writable column and return its buffer. Called on the
    /// building thread only: `data()` and `codes_data()` detach a shared
    /// buffer, so resolving the address once here is what makes the indexed
    /// writes below safe from workers. Left uninitialized: the task grid
    /// writes every group of every range-writable column, and zeroing here
    /// was a serial memset (~0.5 GB at h2o q10's 10M groups) ahead of it.
    static auto size_and_address(ColumnValue& col, EmitSlot kind, std::size_t n) -> void* {
        switch (kind) {
            case EmitSlot::I64: {
                auto& c = std::get<Column<std::int64_t>>(col);
                c.resize_for_overwrite(n);
                return c.data();
            }
            case EmitSlot::F64: {
                auto& c = std::get<Column<double>>(col);
                c.resize_for_overwrite(n);
                return c.data();
            }
            case EmitSlot::DateKey: {
                auto& c = std::get<Column<Date>>(col);
                c.resize_for_overwrite(n);
                return c.data();
            }
            case EmitSlot::TsKey: {
                auto& c = std::get<Column<Timestamp>>(col);
                c.resize_for_overwrite(n);
                return c.data();
            }
            case EmitSlot::Cat: {
                auto& c = std::get<Column<Categorical>>(col);
                c.resize_for_overwrite(n);
                return c.codes_data();
            }
            case EmitSlot::Str:
            case EmitSlot::Whole:
                break;
        }
        return nullptr;
    }

    static void store_int_key(EmitSlot kind, void* base, std::size_t g, std::int64_t raw) {
        switch (kind) {
            case EmitSlot::I64:
                static_cast<std::int64_t*>(base)[g] = raw;
                return;
            case EmitSlot::DateKey:
                static_cast<Date*>(base)[g] = Date{static_cast<std::int32_t>(raw)};
                return;
            case EmitSlot::TsKey:
                static_cast<Timestamp*>(base)[g] = Timestamp{raw};
                return;
            case EmitSlot::Cat:
                // The output column is `make_empty_like` of the input, so it
                // shares the input's dictionary and the stored code resolves
                // against it.
                static_cast<Column<Categorical>::code_type*>(base)[g] =
                    static_cast<Column<Categorical>::code_type>(raw);
                return;
            case EmitSlot::F64:
            case EmitSlot::Str:
            case EmitSlot::Whole:
                // No key kind produces either: `emit_slot_for_int_key` never
                // returns them, and only it feeds this.
                return;
        }
    }

    auto build_output_chunk() -> std::expected<std::optional<Chunk>, std::string> {
        Chunk out;
        out.columns.reserve(group_by_->size() + aggregations_->size());

        if (!initialized_) {
            // No input rows at all — emit a chunk with empty columns of
            // the expected schema where possible. Without any chunk we
            // have no types to build group columns; return an empty
            // optional so the sink finalizes an empty table.
            return std::optional<Chunk>{};
        }

        for (std::size_t i = 0; i < group_by_->size(); ++i) {
            out.add_column((*group_by_)[i].name, make_empty_like(group_templates_[i]));
        }
        for (std::size_t i = 0; i < aggregations_->size(); ++i) {
            const auto& agg = (*aggregations_)[i];
            ColumnValue column;
            switch (agg.func) {
                case ir::AggFunc::Count:
                case ir::AggFunc::CountDistinct:
                    column = Column<std::int64_t>{};
                    break;
                case ir::AggFunc::Mean:
                case ir::AggFunc::Stddev:
                case ir::AggFunc::Skew:
                case ir::AggFunc::Kurtosis:
                    column = Column<double>{};
                    break;
                case ir::AggFunc::Sum:
                case ir::AggFunc::SumOrNull:
                    if (plan_[i].kind == ExprType::Double) {
                        column = Column<double>{};
                    } else {
                        column = Column<std::int64_t>{};
                    }
                    break;
                case ir::AggFunc::Min:
                case ir::AggFunc::Max:
                case ir::AggFunc::First:
                case ir::AggFunc::Last:
                    if (plan_[i].kind == ExprType::Double) {
                        column = Column<double>{};
                    } else if (plan_[i].kind == ExprType::Int) {
                        column = Column<std::int64_t>{};
                    } else if (plan_[i].kind == ExprType::Bool) {
                        column = Column<bool>{};
                    } else if (plan_[i].kind == ExprType::Date) {
                        column = Column<Date>{};
                    } else if (plan_[i].kind == ExprType::Timestamp) {
                        Column<Timestamp> stamps;
                        stamps.set_meta(timestamp_meta_[i]);
                        column = std::move(stamps);
                    } else if (plan_[i].categorical) {
                        // A coded aggregate's codes resolve against the input's
                        // dictionary, which the template shares.
                        const auto& coded_template = cat_agg_template_[i];
                        column = cat_agg_coded(i) && coded_template.has_value()
                                     ? ColumnValue{*coded_template}
                                     : ColumnValue{Column<Categorical>{}};
                    } else {
                        column = Column<std::string>{};
                    }
                    break;
                default:
                    return std::unexpected("HashAggregateState: unsupported agg in build_output");
            }
            out.add_column(agg.alias, std::move(column));
        }

        // Which output columns can be written by GROUP RANGE rather than only
        // as a whole. One task per column caps the fan-out at the output's
        // width, and the shapes this phase is slowest on are the narrowest:
        // an Int64 key plus one aggregate is two columns, so two workers, on
        // millions of groups (q18, q21). A range-writable column is pre-sized
        // here, on the calling thread, and its destination pointer resolved
        // once -- `Column::data()` and `codes_data()` detach a shared buffer,
        // which is not a thing to do from a worker.
        //
        // Everything else keeps the append path and stays one whole-column
        // task: variable-width output (strings), the generic `Key` path, and
        // `CountDistinct` (whose per-group counts are one vector built per
        // column). Same split, and for the same reason, as
        // `gather_columns_batched`.
        std::vector<EmitSlot> slot_kind(out.columns.size(), EmitSlot::Whole);
        std::vector<void*> slot_data(out.columns.size(), nullptr);
        // The generic and packed paths keep keys in `group_keys_`. Integer
        // keys and Categorical codes there can be range-written as well; the
        // rest (text with no usable code, doubles, bools, decimals) appends.
        const bool keys_in_store =
            !cat_fast_path_ && !str_fast_path_ && !int_fast_path_ && !pair_int_fast_path_;
        std::vector<const std::int64_t*> store_ints(group_by_->size(), nullptr);
        std::vector<const Column<Categorical>::code_type*> store_codes(group_by_->size(), nullptr);
        for (std::size_t ci = 0; ci < group_by_->size(); ++ci) {
            if (cat_fast_path_) {
                slot_kind[ci] = EmitSlot::Cat;
            } else if (str_fast_path_) {
                slot_kind[ci] = EmitSlot::Str;
            } else if (int_fast_path_) {
                slot_kind[ci] = emit_slot_for_int_key(int_key_kind_);
            } else if (pair_int_fast_path_) {
                slot_kind[ci] = emit_slot_for_int_key(ci == 0 ? int_key_kind_ : int_key_kind_b_);
            } else if (keys_in_store && ci < group_keys_.columns() &&
                       group_keys_.size() >= n_groups_) {
                const ColumnValue& col = *out.columns[ci].column;
                const auto [cells, ints] = group_keys_.int_cells(ci);
                using IC = GroupKeyStore::IntCells;
                if ((cells == IC::Int64 && std::holds_alternative<Column<std::int64_t>>(col)) ||
                    (cells == IC::Date && std::holds_alternative<Column<Date>>(col)) ||
                    (cells == IC::Ts && std::holds_alternative<Column<Timestamp>>(col))) {
                    slot_kind[ci] = cells == IC::Int64  ? EmitSlot::I64
                                    : cells == IC::Date ? EmitSlot::DateKey
                                                        : EmitSlot::TsKey;
                    store_ints[ci] = ints;
                } else if (const auto* cat = std::get_if<Column<Categorical>>(&col)) {
                    if (const auto* codes =
                            group_keys_.cat_codes_against(ci, cat->dictionary_identity())) {
                        slot_kind[ci] = EmitSlot::Cat;
                        store_codes[ci] = codes;
                    }
                } else if (std::holds_alternative<Column<std::string>>(col) &&
                           group_keys_.is_text(ci)) {
                    slot_kind[ci] = EmitSlot::Str;
                }
            }
        }
        for (std::size_t i = 0; i < aggregations_->size(); ++i) {
            slot_kind[group_by_->size() + i] = emit_slot_for_agg(plan_[i].func, plan_[i].kind);
            if (cat_agg_coded(i) && cat_agg_template_[i].has_value()) {
                slot_kind[group_by_->size() + i] = EmitSlot::Cat;
            }
        }
        // A String key column's bytes before each `kEmitAlign` block of
        // groups, so a span knows where its bytes go. At 5M groups the one
        // serial push_back task per such column was most of Emission, with
        // the other workers idle.
        const auto key_text = [&](std::size_t ci, std::size_t g) -> std::string_view {
            return str_fast_path_ ? str_order_[g] : group_keys_.text(ci, g);
        };
        std::vector<std::vector<std::size_t>> str_block_base(group_by_->size());
        for (std::size_t ci = 0; ci < group_by_->size(); ++ci) {
            if (slot_kind[ci] != EmitSlot::Str) {
                continue;
            }
            auto& base = str_block_base[ci];
            const std::size_t blocks = (n_groups_ + kEmitAlign - 1) / kEmitAlign;
            base.assign(blocks + 1, 0);
            const auto sum_blocks = [&](std::size_t b_lo, std::size_t b_hi) {
                for (std::size_t b = b_lo; b < b_hi; ++b) {
                    std::size_t bytes = 0;
                    const std::size_t end = std::min(n_groups_, (b + 1) * kEmitAlign);
                    for (std::size_t g = b * kEmitAlign; g < end; ++g) {
                        bytes += key_text(ci, g).size();
                    }
                    base[b + 1] = bytes;
                }
            };
            const std::size_t workers =
                exec_ != nullptr && par_.emission.decline == physical::FanOutDecline::None &&
                        !on_worker_pool_thread() && n_groups_ >= par_.emission.row_floor
                    ? std::min(par_.emission.worker_cap, blocks)
                    : std::size_t{1};
            if (workers > 1) {
                const std::size_t grain = (blocks + workers - 1) / workers;
                auto batch = process_worker_pool().submit(workers, [&](std::size_t w) {
                    sum_blocks(std::min(blocks, w * grain), std::min(blocks, (w + 1) * grain));
                });
                batch.wait();
            } else {
                sum_blocks(0, blocks);
            }
            for (std::size_t b = 0; b < blocks; ++b) {
                base[b + 1] += base[b];
            }
            if (base[blocks] <= std::numeric_limits<std::uint32_t>::max()) {
                auto& str_col = std::get<Column<std::string>>(out.mutable_column(ci));
                str_col.resize_for_gather(n_groups_, base[blocks]);
                str_col.offsets_data()[0] = 0;
            } else {
                // Past the 32-bit offsets: append, and let the column refuse.
                slot_kind[ci] = EmitSlot::Whole;
                base.clear();
            }
        }
        for (std::size_t c = 0; c < out.columns.size(); ++c) {
            ColumnValue& col = out.mutable_column(c);
            if (slot_kind[c] == EmitSlot::Str) {
                continue;
            }
            if (slot_kind[c] == EmitSlot::Whole) {
                std::visit([&](auto& x) { x.reserve(n_groups_); }, col);
                continue;
            }
            slot_data[c] = size_and_address(col, slot_kind[c], n_groups_);
        }

        // Pre-assigned rather than pushed, so a range task can clear the bit
        // for its own group without knowing what came before it. Ranges are
        // whole 64-group words (`kEmitAlign`), so no two tasks share a word.
        std::vector<ValidityBitmap> agg_validity(aggregations_->size());
        std::vector<std::uint8_t> track_validity(aggregations_->size(), 0U);
        for (std::size_t i = 0; i < aggregations_->size(); ++i) {
            if (chunked_agg_tracks_validity(plan_[i].func)) {
                track_validity[i] = 1U;
                agg_validity[i].assign(n_groups_, true);
            }
        }

        // The null group's key cell is marked by a clear validity bit; its
        // payload is unspecified, as for any null in a Table. Only the generic
        // Key path can produce one — the cat/str fast paths above are only
        // taken for key columns with no nulls.
        std::vector<ValidityBitmap> key_validity(group_by_->size());
        std::uint64_t any_null_keys = 0;
        if (!cat_fast_path_ && !str_fast_path_ && !int_fast_path_ && !pair_int_fast_path_) {
            for (std::size_t g = 0; g < group_keys_.size(); ++g) {
                any_null_keys |= group_keys_.null_mask(g);
            }
            if (any_null_keys != 0) {
                for (auto& bitmap : key_validity) {
                    bitmap.assign(n_groups_, true);
                }
            }
        }

        if (int_fast_path_ && int_null_gid_ != kNoGid) {
            any_null_keys = 1;
            key_validity[0].assign(n_groups_, true);
            key_validity[0].set(int_null_gid_, false);
        }
        if (cat_fast_path_ && cat_null_gid_ != kNoGid) {
            any_null_keys = 1;
            key_validity[0].assign(n_groups_, true);
            key_validity[0].set(cat_null_gid_, false);
        }
        if (cat_fast_path_ && multi_cat_any_nullable_) {
            const std::size_t n_keys = group_by_->size();
            for (std::size_t c = 0; c < n_keys && c < kMaxKeyColumns; ++c) {
                if (multi_cat_nullable_[c] == 0U) {
                    continue;
                }
                for (std::size_t g = 0; g < n_groups_; ++g) {
                    if (multi_cat_codes_flat_[(g * n_keys) + c] < 0) {
                        if ((any_null_keys & (std::uint64_t{1} << c)) == 0) {
                            any_null_keys |= std::uint64_t{1} << c;
                            key_validity[c].assign(n_groups_, true);
                        }
                        key_validity[c].set(g, false);
                    }
                }
            }
        }

        // One definition of "store this raw integer key at group g". The
        // destination was pre-sized above, so this is an indexed write; the
        // Cat case stores a code, which resolves against the shared dictionary
        // the output column inherited from `make_empty_like`.
        const auto put_int_key = [&](std::size_t ci, std::size_t g, std::int64_t raw) {
            if (slot_kind[ci] == EmitSlot::Whole) {
                // A Bool key, the one int key kind with no indexable buffer. A
                // Whole column is one task over every group, so appending
                // keeps group order.
                std::get<Column<bool>>(out.mutable_column(ci)).push_back(raw != 0);
                return;
            }
            store_int_key(slot_kind[ci], slot_data[ci], g, raw);
        };

        const AggSlotCore* fs = flat_slots_.data();

        // Emission is column-major, one output column per task: every column is
        // a separate buffer written by exactly one worker, so no two tasks touch
        // the same bytes and the emitted order is the group order regardless of
        // which worker got which column.
        const auto emit_key_range = [&](std::size_t ci, std::size_t lo, std::size_t hi) {
            ColumnValue& col = out.mutable_column(ci);
            if (slot_kind[ci] == EmitSlot::Str) {
                // Spans start on a `kEmitAlign` boundary (or at 0), so no two
                // share a validity word.
                auto& str_col = std::get<Column<std::string>>(col);
                std::uint32_t* offsets = str_col.offsets_data();
                char* chars = str_col.chars_data();
                std::size_t at = str_block_base[ci][lo / kEmitAlign];
                const std::uint64_t null_bit =
                    ci < kMaxKeyColumns ? std::uint64_t{1} << ci : std::uint64_t{0};
                const bool nulls = !str_fast_path_ && any_null_keys != 0 && null_bit != 0;
                for (std::size_t g = lo; g < hi; ++g) {
                    const std::string_view key = key_text(ci, g);
                    if (!key.empty()) {
                        std::memcpy(chars + at, key.data(), key.size());
                    }
                    at += key.size();
                    offsets[g + 1] = static_cast<std::uint32_t>(at);
                    if (nulls && (group_keys_.null_mask(g) & null_bit) != 0) {
                        key_validity[ci].set(g, false);
                    }
                }
                return;
            }
            if (cat_fast_path_) {
                auto* codes = static_cast<Column<Categorical>::code_type*>(slot_data[ci]);
                const std::size_t n_keys = group_by_->size();
                if (n_keys == 1) {
                    for (std::size_t g = lo; g < hi; ++g) {
                        codes[g] = cat_order_[g];
                    }
                } else if (multi_cat_any_nullable_) {
                    for (std::size_t g = lo; g < hi; ++g) {
                        const auto code = multi_cat_codes_flat_[(g * n_keys) + ci];
                        codes[g] = code < 0 ? 0 : code;  // null: placeholder, bit clear
                    }
                } else {
                    for (std::size_t g = lo; g < hi; ++g) {
                        codes[g] = multi_cat_codes_flat_[(g * n_keys) + ci];
                    }
                }
            } else if (str_fast_path_) {
                auto& str_col = std::get<Column<std::string>>(col);
                for (std::size_t g = lo; g < hi; ++g) {
                    str_col.push_back(str_order_[g]);
                }
            } else if (int_fast_path_) {
                for (std::size_t g = lo; g < hi; ++g) {
                    put_int_key(ci, g, int_order_[g]);
                }
            } else if (pair_int_fast_path_) {
                for (std::size_t g = lo; g < hi; ++g) {
                    put_int_key(ci, g, ci == 0 ? pair_order_[g].first : pair_order_[g].second);
                }
            } else {
                if (ci >= group_keys_.columns()) {
                    return;
                }
                const auto* ints = store_ints[ci];
                const auto* src_codes = store_codes[ci];
                auto* dst_codes = src_codes != nullptr
                                      ? static_cast<Column<Categorical>::code_type*>(slot_data[ci])
                                      : nullptr;
                for (std::size_t g = lo; g < hi; ++g) {
                    if (ints != nullptr) {
                        put_int_key(ci, g, ints[g]);
                    } else if (dst_codes != nullptr) {
                        dst_codes[g] = src_codes[g];
                    } else {
                        group_keys_.append_to(col, ci, g);
                    }
                    if (any_null_keys != 0 && ci < kMaxKeyColumns &&
                        (group_keys_.null_mask(g) & (std::uint64_t{1} << ci)) != 0) {
                        key_validity[ci].set(g, false);
                    }
                }
            }
        };

        const auto emit_agg_range = [&](std::size_t i, std::size_t lo, std::size_t hi) {
            const std::size_t ci = group_by_->size() + i;
            ColumnValue& column = out.mutable_column(ci);
            const bool tracks_validity = track_validity[i] != 0U;
            const std::vector<std::int64_t> distinct_counts =
                plan_[i].func == ir::AggFunc::CountDistinct ? distinct_counts_for(i)
                                                            : std::vector<std::int64_t>{};
            // Resolved once per task, not per row: a range-writable column
            // indexes its pre-sized buffer, a whole-column one appends. One
            // body either way, so no finalize formula is written twice.
            auto* ints = slot_kind[ci] == EmitSlot::I64 ? static_cast<std::int64_t*>(slot_data[ci])
                                                        : nullptr;
            auto* doubles =
                slot_kind[ci] == EmitSlot::F64 ? static_cast<double*>(slot_data[ci]) : nullptr;
            // A coded Categorical First/Last: an absent group (its validity bit
            // cleared above) takes code 0, which a present one proves exists.
            auto* codes = slot_kind[ci] == EmitSlot::Cat
                              ? static_cast<Column<Categorical>::code_type*>(slot_data[ci])
                              : nullptr;
            const auto put_i = [&](std::size_t g, std::int64_t v) {
                if (ints != nullptr) {
                    ints[g] = v;
                } else {
                    append_scalar(column, v);
                }
            };
            const auto put_d = [&](std::size_t g, double v) {
                if (doubles != nullptr) {
                    doubles[g] = v;
                } else {
                    append_scalar(column, v);
                }
            };
            for (std::size_t g = lo; g < hi; ++g) {
                const AggSlotCore& slot = fs[(g * n_aggs_) + i];
                if (tracks_validity && !chunked_agg_valid(plan_[i].func, slot)) {
                    agg_validity[i].set(g, false);
                }
                switch (plan_[i].func) {
                    case ir::AggFunc::Count:
                        put_i(g, slot.count);
                        break;
                    case ir::AggFunc::CountDistinct:
                        put_i(g, distinct_counts[g]);
                        break;
                    case ir::AggFunc::Mean:
                        put_d(g, slot.count == 0
                                     ? 0.0
                                     : slot.double_value / static_cast<double>(slot.count));
                        break;
                    case ir::AggFunc::Sum:
                    case ir::AggFunc::SumOrNull:
                        if (plan_[i].kind == ExprType::Double) {
                            put_d(g, slot.double_value);
                        } else {
                            put_i(g, slot.int_value);
                        }
                        break;
                    case ir::AggFunc::Stddev:
                        put_d(g, agg_finalize_stddev(slot, scratch_for(g, i)[0]));
                        break;
                    case ir::AggFunc::Skew:
                        put_d(g,
                              agg_finalize_skew(slot, scratch_for(g, i)[0], scratch_for(g, i)[1]));
                        break;
                    case ir::AggFunc::Kurtosis:
                        put_d(g, agg_finalize_kurtosis(slot, scratch_for(g, i)[0],
                                                       scratch_for(g, i)[2]));
                        break;
                    case ir::AggFunc::Min:
                    case ir::AggFunc::Max:
                    case ir::AggFunc::First:
                    case ir::AggFunc::Last:
                        if (plan_[i].kind == ExprType::Double) {
                            put_d(g, slot.double_value);
                        } else if (plan_[i].kind == ExprType::Int) {
                            put_i(g, slot.int_value);
                        } else if (plan_[i].kind == ExprType::Bool) {
                            std::get<Column<bool>>(column).push_back(slot.int_value != 0);
                        } else if (plan_[i].kind == ExprType::Date) {
                            std::get<Column<Date>>(column).push_back(
                                Date{static_cast<std::int32_t>(slot.int_value)});
                        } else if (plan_[i].kind == ExprType::Timestamp) {
                            std::get<Column<Timestamp>>(column).push_back(
                                Timestamp{slot.int_value});
                        } else if (codes != nullptr) {
                            codes[g] =
                                slot.present()
                                    ? static_cast<Column<Categorical>::code_type>(slot.int_value)
                                    : 0;
                        } else {
                            // No valid row may have initialized the text side array.
                            if (slot.present()) {
                                append_text_cell(column, text_store_[(g * n_aggs_) + i]);
                            } else {
                                append_text_cell(column, ScalarValue{std::string{}});
                            }
                        }
                        break;
                    default:
                        break;
                }
            }
        };

        const std::size_t n_out_columns = out.columns.size();
        const auto emit_range = [&](std::size_t c, std::size_t lo, std::size_t hi) {
            if (c < group_by_->size()) {
                emit_key_range(c, lo, hi);
            } else {
                emit_agg_range(c - group_by_->size(), lo, hi);
            }
        };

        // A one-task budget would pay the pool round trip for work the calling
        // thread is about to do anyway, so it stays serial.
        auto& pool = process_worker_pool();
        const std::size_t budget =
            exec_ != nullptr && par_.emission.decline == physical::FanOutDecline::None
                ? par_.emission.worker_cap
                : std::size_t{1};

        // The task grid. A range-writable column splits into whole-word spans
        // so one wide column cannot strand the rest -- and, more to the point,
        // so a two-column output is not a two-worker output. Enough spans for
        // ~4 per thread, the same derivation the morsel grain uses.
        std::vector<EmitTask> tasks;
        std::size_t span = n_groups_;
        if (budget > 1) {
            span = (n_groups_ + (budget * 4) - 1) / (budget * 4);
            span = ((span + kEmitAlign - 1) / kEmitAlign) * kEmitAlign;
            span = std::max(span, kEmitAlign);
        }
        tasks.reserve(n_out_columns + (span == 0 ? 0 : (n_groups_ / span) + 1));
        for (std::size_t c = 0; c < n_out_columns; ++c) {
            if (slot_kind[c] == EmitSlot::Whole || span >= n_groups_) {
                tasks.push_back({.column = c, .lo = 0, .hi = n_groups_});
                continue;
            }
            for (std::size_t lo = 0; lo < n_groups_; lo += span) {
                tasks.push_back({.column = c, .lo = lo, .hi = std::min(lo + span, n_groups_)});
            }
        }

        const std::size_t threads = std::min(tasks.size(), budget);
        if (exec_ != nullptr && !on_worker_pool_thread() && threads > 1 &&
            n_groups_ >= par_.emission.row_floor) {
            std::atomic<std::size_t> cursor{0};
            auto batch = pool.submit(threads, [&](std::size_t) {
                while (true) {
                    const std::size_t task = cursor.fetch_add(1, std::memory_order_relaxed);
                    if (task >= tasks.size()) {
                        return;
                    }
                    emit_range(tasks[task].column, tasks[task].lo, tasks[task].hi);
                }
            });
            batch.wait();
            if (exec_->parallel_stats != nullptr) {
                exec_->parallel_stats->parallel_fields.fetch_add(1, std::memory_order_relaxed);
            }
        } else {
            for (const auto& task : tasks) {
                emit_range(task.column, task.lo, task.hi);
            }
        }

        for (std::size_t i = 0; i < aggregations_->size(); ++i) {
            if (track_validity[i] == 0U || agg_validity[i].empty()) {
                continue;
            }
            // Word-wise: this runs once per aggregate over every group, and
            // bit-at-a-time it was a serial O(groups) tail on a phase whose
            // parallel part is now the cheap half. The final partial word is
            // read bit-wise because `assign` clears its unused tail bits, so
            // it does not compare equal to an all-ones word.
            bool has_null = false;
            const ValidityBitmap& bits = agg_validity[i];
            const std::size_t whole_words = bits.size() / 64;
            const auto* words = bits.words_data();
            for (std::size_t w = 0; w < whole_words; ++w) {
                if (words[w] != ~std::uint64_t{0}) {
                    has_null = true;
                    break;
                }
            }
            for (std::size_t r = whole_words * 64; !has_null && r < bits.size(); ++r) {
                has_null = !bits[r];
            }
            if (has_null) {
                out.columns[group_by_->size() + i].validity =
                    Nullness::fresh(std::move(agg_validity[i]));
            }
        }

        for (std::size_t ci = 0; ci < group_by_->size() && ci < kMaxKeyColumns; ++ci) {
            if ((any_null_keys & (std::uint64_t{1} << ci)) != 0) {
                out.columns[ci].validity = Nullness::fresh(std::move(key_validity[ci]));
            }
        }

        return std::optional<Chunk>{std::move(out)};
    }

    struct SlotPlan {
        ir::AggFunc func = ir::AggFunc::Sum;
        ExprType kind = ExprType::Int;
        // Only meaningful when kind == String: disambiguates Column<Categorical>
        // from Column<std::string> for First/Last output construction, since
        // expr_type_for_column collapses both to ExprType::String.
        bool categorical = false;
        /// Extra per-GROUP state this aggregate needs, in doubles. Zero for
        /// almost everything, which is the point: state that only one
        /// aggregate wants must not sit in AggSlotCore, where it would cost
        /// every group of every query. Skew/Kurtosis declare 2 (the third and
        /// fourth central moments); a future aggregate declares whatever it
        /// needs without touching the slot.
        std::uint32_t scratch_doubles = 0;
    };

    struct CatKey {
        Column<Categorical>::codes_storage codes;
        auto operator==(const CatKey& o) const noexcept -> bool { return codes == o.codes; }
    };

    // Transparent hash/eq: lets `str_index_.find(string_view)` skip the
    // allocation of a temporary std::string on every probe.
    struct StrViewHash {
        auto operator()(std::string_view s) const noexcept -> std::size_t {
            return robin_hood::hash_bytes(s.data(), s.size());
        }
    };
    struct StrViewEq {
        auto operator()(std::string_view a, std::string_view b) const noexcept -> bool {
            return a == b;
        }
    };
    struct CatKeyHash {
        auto operator()(const CatKey& k) const noexcept -> std::size_t {
            std::size_t h = 0;
            for (const auto c : k.codes) {
                h ^= robin_hood::hash<Column<Categorical>::code_type>{}(c) + 0x9e3779b9 +
                     (h << 6U) + (h >> 2U);
            }
            return h;
        }
    };

    /// The generic path's partition key: where a group's key is stored (its
    /// partition's `GroupKeyStore`, or `group_keys_` for a group carried over
    /// from the serial loop) and its `hash_key_row` hash, so neither a probe
    /// nor a rehash recomputes it. Carrying the store makes equality stateless,
    /// which the partition's map needs.
    struct GenericGroupSlot {
        std::uint64_t hash = 0;
        std::uint32_t index = 0;
        const GroupKeyStore* store = nullptr;
    };
    /// A row probing for its group: its columns, where it sits, and its hash,
    /// computed once per row before the partitioning passes. Converting it to
    /// a slot -- which happens only when the row starts a new group, on the
    /// worker that owns its partition -- writes its key into that partition's
    /// store. `part_mask` must be the mask `try_discover_partitioned` uses
    /// (`discovery_partition_count() - 1`).
    /// Prefetch key columns' cells at `row` -- or, with `text`, the bytes of
    /// its String keys, whose offsets an earlier call fetched.
    static void prefetch_key_row(const std::vector<KeyCol>& cols, std::size_t row, bool text) {
        for (const KeyCol& col : cols) {
            if (text) {
                if (col.kind == KeyCol::Kind::Str) {
                    ::ibex::detail::prefetch(col.str->chars_data() + col.str->offsets_data()[row]);
                }
                continue;
            }
            switch (col.kind) {
                case KeyCol::Kind::Int64:
                    ::ibex::detail::prefetch((col.i64 + row).physical_data());
                    break;
                case KeyCol::Kind::Double:
                    ::ibex::detail::prefetch(col.f64 + row);
                    break;
                case KeyCol::Kind::Cat:
                    ::ibex::detail::prefetch(col.cat->codes_data() + row);
                    break;
                case KeyCol::Kind::Str:
                    ::ibex::detail::prefetch(col.str->offsets_data() + row);
                    break;
                case KeyCol::Kind::Date:
                    ::ibex::detail::prefetch(col.date + row);
                    break;
                case KeyCol::Kind::Ts:
                    ::ibex::detail::prefetch(col.ts + row);
                    break;
                case KeyCol::Kind::Dec:
                    ::ibex::detail::prefetch(col.dec + row);
                    break;
                case KeyCol::Kind::Bool:
                    break;
            }
        }
    }

    struct GenericRowProbe {
        std::uint64_t hash = 0;
        const std::vector<KeyCol>* cols = nullptr;
        const std::vector<const ColumnEntry*>* entries = nullptr;
        std::size_t row = 0;
        GroupKeyStore* stores = nullptr;
        std::uint64_t part_mask = 0;

        explicit operator GenericGroupSlot() const {
            GroupKeyStore& store = stores[hash & part_mask];
            store.push_row(*entries, row);
            return GenericGroupSlot{.hash = hash,
                                    .index = static_cast<std::uint32_t>(store.size() - 1),
                                    .store = &store};
        }
    };
    struct GenericKeyHash {
        using is_transparent = void;
        auto operator()(const GenericGroupSlot& k) const noexcept -> std::size_t {
            return static_cast<std::size_t>(k.hash);
        }
        auto operator()(const GenericRowProbe& p) const noexcept -> std::size_t {
            return static_cast<std::size_t>(p.hash);
        }
    };
    struct GenericKeyEq {
        using is_transparent = void;
        auto operator()(const GenericGroupSlot& a, const GenericGroupSlot& b) const -> bool {
            return a.hash == b.hash && a.store->equals(a.index, *b.store, b.index);
        }
        auto operator()(const GenericGroupSlot& a, const GenericRowProbe& b) const -> bool {
            return a.hash == b.hash && a.store->equals_row(a.index, *b.cols, b.row);
        }
        auto operator()(const GenericRowProbe& a, const GenericGroupSlot& b) const -> bool {
            return (*this)(b, a);
        }
    };

    OperatorPtr child_;
    const std::vector<ir::ColumnRef>* group_by_;
    const std::vector<ir::AggSpec>* aggregations_;
    const ExecutionContext* exec_;
    std::optional<physical::AggregateColumnMapping> columns_;
    /// The filter-over-aggregate terms (aggregate_prefilter.hpp), resolved
    /// against `plan_` once the groups are complete. `prefiltered_` records
    /// that the owned-partition merge already applied them.
    AggregatePrefilter prefilter_terms_;
    std::optional<GroupPrefilter> prefilter_;
    bool prefilter_resolved_ = false;
    bool prefiltered_ = false;
    bool columns_bound_ = false;
    bool input_consumed_ = false;
    /// `gather_batch` met the end of the input; the next Discovery reports it.
    bool input_ends_after_batch_ = false;
    bool ordering_finalized_ = false;
    bool emitted_ = false;
    std::optional<Chunk> active_chunk_;

    bool initialized_ = false;
    bool cat_fast_path_ = false;
    bool str_fast_path_ = false;
    std::size_t n_aggs_ = 0;
    std::size_t n_groups_ = 0;
    std::vector<SlotPlan> plan_;
    std::vector<ColumnValue> group_templates_;
    std::vector<std::uint8_t> discovery_first_eligible_;

    /// Per-group scratch for aggregates that declared `scratch_doubles`,
    /// laid out group-major: `scratch_[gid * scratch_stride_ + offset[agg]]`.
    /// Group-major so several small consumers in one group share a cache line.
    /// Stays EMPTY when no aggregate asks for any — the same "pay only if used"
    /// rule as text_store_, and `double` keeps it trivially copyable so growth
    /// is a memcpy.
    std::vector<double> scratch_;
    std::size_t scratch_stride_ = 0;
    std::vector<std::uint32_t> scratch_offset_;

    /// Boxed First/Last values for non-numeric columns, parallel to
    /// `flat_slots_` and indexed identically. Stays EMPTY — no allocation, no
    /// ScalarValue construction — for an all-numeric query, which is why the
    /// slot itself can be a POD. The slot's `present()` says whether a group
    /// has a value; an entry without one holds an empty string, a placeholder
    /// that costs no optional discriminator and is never read as a null.
    std::vector<ScalarValue> text_store_;
    /// Per aggregate: a grouped First/Last over a Categorical input that keeps
    /// the input's CODE in the slot's `int_value` instead of a boxed string in
    /// `text_store_`. q10's carried `n_name` paid for the boxing three times
    /// over: a serial fill of `text_store_` with string variants, a string per
    /// group at seeding, and an Emission that re-hashed every group's string
    /// into a fresh dictionary on one worker. Valid while every chunk's column
    /// shares one dictionary (`settle_coded_categoricals`); the template is an
    /// empty column over it, which the output column copies.
    std::vector<std::uint8_t> cat_agg_coded_;
    std::vector<std::optional<Column<Categorical>>> cat_agg_template_;
    /// Per aggregate: the input's time zone, which a kept timestamp carries on.
    /// Empty for every other input.
    std::vector<ColumnMeta> timestamp_meta_;

    // Flat accumulator storage: n_groups_ × n_aggs_ contiguous AggSlotCores.
    SlotArray<AggSlotCore> flat_slots_;

    // Reusable per-chunk gids buffer to avoid repeated heap allocations. Not
    // zero-filled on growth: every discovery path writes a gid for each row it
    // is handed before anything reads one (a later chunk already reuses the
    // previous chunk's stale gids). Checked by poisoning every row with an
    // out-of-range gid: full ctest, parity and PDS-H at 1 and 8 cores unchanged.
    // Zeroing cost q21 ~60 ms of one busy core: its one 60M-row chunk faulted
    // a 240 MB buffer in serially for a run-compressed path that never reads it.
    ::ibex::detail::NoInitVector<std::uint32_t> gids_buf_;
    AggregateDiscoveryTransfer discovery_transfer_;

    // Generic path (non-Categorical group keys).
    KeyRowIndex key_index_;
    GroupKeyStore group_keys_;

    // Sentinel for "no group assigned yet" in the dense index arrays.
    static constexpr std::uint32_t kNoGid = std::numeric_limits<std::uint32_t>::max();
    // Cartesian cell-space size below which multi-key grouping uses a dense
    // array (one load per row) instead of hashing. 4M cells = 16 MB of u32.
    static constexpr std::uint64_t kDenseCellLimit = 4'000'000ULL;

    // Single-integer dense path (`try_process_rows_int_dense`): `key - min`
    // indexes `int_dense_gid_`; `int_order_` stays the key of each group.
    static constexpr std::uint64_t kIntDenseRowsPerCell = 2;
    /// The single-int dense path's own bound. Its cells are a u32 gid each
    /// (plus a u32 first row while numbering), and at two rows a cell that is
    /// at most 4 bytes per row; h2o q5 at K=2 is 5e6 ids over 1e7 rows, and
    /// numbered densely across workers it beat the hash discovery 58 -> 104
    /// ms. The Categorical paths keep `kDenseCellLimit`.
    static constexpr std::uint64_t kIntDenseCellLimit = 16'000'000ULL;
    bool int_dense_active_ = false;
    bool int_dense_retired_ = false;
    std::int64_t int_dense_min_ = 0;
    std::int64_t int_dense_max_ = 0;
    std::vector<std::uint32_t> int_dense_gid_;
    std::vector<std::uint32_t> int_dense_cells_;
    /// The null key's group, made only by the dense path; kNoGid if none.
    std::uint32_t int_null_gid_ = kNoGid;
    /// The single-Categorical path's null group (`process_rows_cat_nullable`);
    /// its `cat_order_` entry is a placeholder code.
    std::uint32_t cat_null_gid_ = kNoGid;
    std::vector<std::uint32_t> cat_null_cells_;
    /// Per multi-key column: has any chunk carried a bitmap for it? Sticky,
    /// so its null cell -- and every group's -1 code -- keeps a place.
    std::vector<std::uint8_t> multi_cat_nullable_;
    bool multi_cat_any_nullable_ = false;

    // Single-Categorical fast path: code → gid via direct array (codes are a
    // dense [0, dict_size) index, so no hashing is needed).
    using cat_code = Column<Categorical>::code_type;
    std::vector<std::uint32_t> cat_dense_gid_;
    std::vector<cat_code> cat_order_;

    // Multi-Categorical fast path: cell-encoded. Dense array while the cell
    // space stays under kDenseCellLimit; spills to the hash map otherwise.
    bool multi_dense_ = true;
    std::vector<std::uint32_t> multi_cat_cell_dense_;
    std::vector<std::uint32_t> multi_cat_slots_;  // open addressing on the code tuple: gid + 1
    std::vector<Column<Categorical>::code_type> multi_cat_codes_flat_;  // n_groups_ × n_keys
    /// Per-row Cartesian cell for the fused multi-key Categorical path. Filled
    /// by each morsel over its own disjoint slice, never read across morsels.
    std::vector<std::uint32_t> multi_cat_cells_;
    std::vector<std::uint64_t> multi_cat_strides_;  // last-seen strides for rebuild detection

    // Single-string-key fast path.
    /// Views of `str_arena_` (serial path) or of `str_partitions_`' arenas
    /// (partitioned path); see `StringArena`.
    robin_hood::unordered_flat_map<std::string_view, std::size_t, StrViewHash, StrViewEq>
        str_index_;
    std::vector<std::string_view> str_order_;
    StringArena str_arena_;

    // Single fixed-width-integer-key fast path (int64 / Date / Timestamp, no
    // nulls): a direct value -> gid map, no owned Key per group. `group by <int
    // id>` is one of the most common shapes, and the generic path was building a
    // heap-allocated Key per group for it (117k allocations on TPC-H q02's
    // 117k-group min).
    bool int_fast_path_ = false;
    IntKeyKind int_key_kind_ = IntKeyKind::Int64;
    robin_hood::unordered_flat_map<std::int64_t, std::uint32_t> int_index_;
    /// While the serial loop has only ever met keys in strictly increasing
    /// order of first appearance, `int_index_` is left empty: a key equal to
    /// the previous row's -- or, across a chunk boundary, to `int_max_key_` --
    /// is that row's group, and a key above every key seen is necessarily
    /// new, so no lookup is needed. Sorted input (TPC-H's
    /// l_orderkey) then never builds the map at all. The first key that goes
    /// backwards builds `int_index_` once from `int_order_` and clears this.
    bool int_index_deferred_ = true;
    std::int64_t int_max_key_ = 0;
    /// Groups the serial loop has numbered; any other group means another
    /// path ran, and the deferral is given up before probing.
    std::size_t int_serial_groups_ = 0;
    /// Group keys, as raw integers, in first-seen order. `resize()` leaves
    /// new elements uninitialized: the caller always overwrites them before
    /// they are read (see the class docstring above).
    SlotArray<std::int64_t> int_order_;

    // Two fixed-width-integer keys are packed into a two-word composite key
    // and grouped exactly as one integer key: `(l_partkey, l_suppkey)` on
    // TPC-H q20's ~800k groups otherwise falls to the generic `Key` path, which
    // boxes a ScalarValue-vector Key per group and compares it field-by-field on
    // every probe. Keeping two 64-bit values is injective with no knowledge of
    // their domains, so this is always exact and portable to MSVC.
    bool pair_int_fast_path_ = false;
    /// Three or more key columns, all fixed-width and packable. Sets no other
    /// fast-path flag, so the output path treats it as the generic key case.
    bool all_cat_keys_ = false;
    bool packed_fast_path_ = false;
    bool packed_layout_missed_ = false;
    PackedKeyEncoder encoder_;
    PackedGroups<std::uint64_t, robin_hood::hash<std::uint64_t>> packed64_;
    PackedGroups<PackedKeyEncoder::Packed128, PackedKeyEncoder::PackedWordsHash<2>> packed128_;
    PackedGroups<PackedKeyEncoder::Packed256, PackedKeyEncoder::PackedWordsHash<4>> packed256_;
    std::vector<KeyPartition<PackedKeyEncoder::PackedWords<1>, CatCodeHash<1>>> nullable_cat64_;
    std::vector<KeyPartition<PackedKeyEncoder::Packed128, CatCodeHash<2>>> grown_cat128_;
    std::vector<KeyPartition<PackedKeyEncoder::Packed256, CatCodeHash<4>>> grown_cat256_;
    std::vector<KeyPartition<std::string_view, StrViewHash, StrViewEq>> wide_cat_partitions_;
    StringArena wide_cat_seed_keys_;
    IntKeyKind int_key_kind_b_ = IntKeyKind::Int64;
    robin_hood::unordered_flat_map<PairIntKey, std::uint32_t, PairIntKeyHash> pair_index_;
    /// As `int_index_deferred_`, for the pair path: while every new pair has
    /// been above all pairs seen, `pair_index_` stays empty.
    bool pair_index_deferred_ = true;
    std::pair<std::int64_t, std::int64_t> pair_max_key_;
    /// Groups the serial pair loop (or the sorted numbering) has numbered.
    std::size_t pair_serial_groups_ = 0;
    /// Same uninitialized-growth invariant as `int_order_` above.
    SlotArray<std::pair<std::int64_t, std::int64_t>> pair_order_;
    /// Parallel group discovery (see `try_discover_partitioned`). `rows_seen_`
    /// makes a group's first-row index global across chunks, which is what the
    /// first-occurrence numbering is merged on.
    std::vector<KeyPartition<PairIntKey, PairIntKeyHash>> pair_partitions_;
    std::vector<KeyPartition<std::int64_t, robin_hood::hash<std::int64_t>>> int_partitions_;
    std::vector<KeyPartition<std::string_view, StrViewHash, StrViewEq>> str_partitions_;
    std::vector<KeyPartition<GenericGroupSlot, GenericKeyHash, GenericKeyEq>> generic_partitions_;
    std::vector<GroupKeyStore> generic_partition_keys_;
    /// `partitioned_active_` is one flag for every key shape; this says the
    /// generic path is the one that set it, so its partitions hold every group.
    bool generic_partitioned_ = false;
    std::vector<std::uint64_t> row_hashes_;
    std::vector<std::uint8_t> part_of_row_;
    std::vector<std::size_t> scatter_rows_;
    std::vector<std::uint8_t> starts_group_;
    std::uint64_t rows_seen_ = 0;

    // --- Partition-owned aggregation (step 2 of the partition-owned
    // aggregate API): the PairIntKey and single Int64 key paths, admitted
    // by `try_owned`'s gates.

    /// A partition's group discovery AND its own final aggregate state --
    /// no global gid, no global `flat_slots_` entry, until
    /// `finalize_owned` walks every partition once at
    /// final emission to restore first-occurrence order (plans doc: "moves
    /// that merge... does not eliminate the ordered merge itself").
    template <typename Key, typename Hash, typename Eq = std::equal_to<Key>>
    struct OwnedPartition {
        robin_hood::unordered_flat_map<Key, std::uint32_t, Hash, Eq> index;
        std::vector<Key> keys;
        std::vector<std::uint64_t> first_rows;
        std::vector<AggSlotCore> slots;  ///< n_local_groups * n_aggs_
    };
    std::vector<OwnedPartition<PairIntKey, PairIntKeyHash>> owned_pair_partitions_;
    std::vector<OwnedPartition<std::int64_t, robin_hood::hash<std::int64_t>>> owned_int_partitions_;
    // q18's Polars-style sink: per-chunk 4096-slot hot reducers publish compact
    // pre-aggregates asynchronously; one final owner task per cold partition
    // builds the persistent maps. Jobs are declared before the task group so
    // reverse destruction joins every capture before releasing its storage.
    std::vector<std::unique_ptr<OwnedHotChunk>> owned_async_jobs_;
    std::optional<WorkerPool::TaskGroup> owned_async_group_;
    std::optional<std::string> owned_async_error_;
    std::size_t owned_async_part_count_ = 0;
    bool owned_async_hot_mode_ = false;
    std::vector<std::unique_ptr<OwnedPairChunk>> owned_async_pair_jobs_;
    std::optional<WorkerPool::TaskGroup> owned_async_pair_group_;
    std::optional<std::string> owned_async_pair_error_;
    std::size_t owned_async_pair_part_count_ = 0;
    bool owned_async_pair_mode_ = false;
    /// Run-compressed (key, length) pairs. Not zero-filled on growth: the
    /// parallel emit pass writes every slot a chunk adds, and a zeroing
    /// `resize` faulted q21's ~15M runs in serially on the calling thread
    /// (~160 ms of one busy core at 8 cores).
    ::ibex::detail::NoInitVector<std::int64_t> owned_ordered_run_keys_;
    ::ibex::detail::NoInitVector<std::size_t> owned_ordered_run_counts_;
    bool owned_ordered_run_mode_ = false;
    bool owned_ordered_runs_nondecreasing_ = true;
    /// Set once this operator has committed to owned-partition mode. Per the
    /// plan's safety note, only ever ADMITTED before any other discovery path
    /// (serial or `try_discover_partitioned`) has created a group -- widening
    /// to seed/migrate an in-progress run is out of scope for this prototype.
    bool owned_mode_ = false;
    bool owned_finalized_ = false;
    std::uint64_t owned_rows_seen_ = 0;
    /// Set once `try_discover_partitioned` has run; see the gate there for why
    /// a later chunk may then never fall back to the serial loop.
    bool partitioned_active_ = false;
    /// Input rows this operator has been offered across every chunk, which is
    /// what the partition gate measures. Distinct from `rows_seen_`, which
    /// counts only rows the partitioned path itself consumed and exists to give
    /// group first-rows a global base.
    std::size_t rows_offered_ = 0;
    /// The four structural nodes' fan-out policies, resolved by
    /// `build_physical_aggregate` (src/runtime/PARALLELISM.md). The operator
    /// reads `par_.<phase>.{decline, worker_cap}` for fan-out permission and the
    /// worker ceiling; it keeps only what the plan cannot know -- nesting
    /// (`on_worker_pool_thread`), the data-derived partition/run terms of each
    /// cap, and the strategy-specific admission floors from the resolved policy.
    /// Accumulation retains its ordered-run and dense-GID thresholds.
    [[nodiscard]] auto discovery_policy() const noexcept -> const AggregateDiscoveryPolicy& {
        return par_.discovery_policy;
    }
    [[nodiscard]] auto phase_policy() const noexcept -> const AggregatePhasePolicy& {
        return par_.phase_policy;
    }
    physical::AggregateParallelism par_{};
    ExecutionProfileEntry* discovery_profile_ = nullptr;
    ExecutionProfileEntry* accumulation_profile_ = nullptr;
    ExecutionProfileEntry* final_ordering_profile_ = nullptr;
    ExecutionProfileEntry* emission_profile_ = nullptr;
    /// Both keys are 32 bits wide (Categorical code / Date), so the composite
    /// packs into 64 bits and probes `int_index_` instead of `pair_index_`.
    /// The two paths are mutually exclusive, so sharing that map is safe.
    bool pair_packs_u64_ = false;
    /// Flat cell -> gid for a packed pair whose domains are small enough to
    /// enumerate. Cells are numbered from the mins below, so widening them
    /// rebuilds the array.
    std::vector<std::uint32_t> pair_dense_gid_;
    /// Per-row cells for the fused pair path (`run_dense_fused`).
    std::vector<std::uint32_t> pair_dense_cells_;
    std::int64_t pair_dense_a_min_ = 0;
    std::int64_t pair_dense_a_max_ = 0;
    std::int64_t pair_dense_b_min_ = 0;
    std::int64_t pair_dense_b_max_ = 0;
    std::uint64_t pair_dense_b_span_ = 0;
    bool pair_dense_active_ = false;
    /// The Int64 pair's dense path declined once; it never runs again.
    bool pair_dense_retired_ = false;

    /// Per-aggregation streaming `count_distinct` state, populated in `plan_`
    /// order only for the `CountDistinct` aggs. Empty when the node has none.
    std::vector<DistinctAgg> distinct_;
    bool has_count_distinct_ = false;
    std::shared_ptr<DenseAggregateScanSink> scan_sink_;
    bool scan_sink_decided_ = false;
    bool scan_sink_active_ = false;
    /// What the scan pipeline handed over with the active chunk.
    EmittedWorkerPartial worker_emission_;
};

/// Serial executor for the hash fallback's typed structural chain. Discovery
/// and Accumulation exchange a bounded per-chunk transfer (or an explicit fused
/// marker); FinalOrdering and Emission are separate calls with enforceable
/// preconditions. Keeping this coordinator outside the state object prevents
/// output construction from silently triggering the ordering merge again.
class HashAggregatePhaseOperator final : public Operator {
   public:
    explicit HashAggregatePhaseOperator(std::unique_ptr<HashAggregateState> state)
        : state_(std::move(state)) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (emitted_) {
            return std::optional<Chunk>{};
        }
        while (true) {
            auto discovered = state_->next_discovery();
            if (!discovered.has_value()) {
                return std::unexpected(std::move(discovered.error()));
            }
            if (!*discovered) {
                break;
            }
            if (auto accumulated = state_->accumulate_discovery(); !accumulated.has_value()) {
                return std::unexpected(std::move(accumulated.error()));
            }
        }
        if (auto error = state_->finalize_ordering()) {
            return std::unexpected(std::move(*error));
        }
        emitted_ = true;
        return state_->emit_output();
    }

   private:
    std::unique_ptr<HashAggregateState> state_;
    bool emitted_ = false;
};

/// Replays one buffered chunk ahead of the rest of a child stream. Used by
/// ChunkedSortedAggregateOperator to hand the already-pulled first chunk back
/// to a fallback operator without losing it.
class PrependChunkOperator final : public Operator {
   public:
    PrependChunkOperator(Chunk first, OperatorPtr rest)
        : first_(std::move(first)), rest_(std::move(rest)) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (!emitted_first_) {
            emitted_first_ = true;
            return std::optional<Chunk>{std::move(first_)};
        }
        return rest_->next();
    }

   private:
    Chunk first_;
    OperatorPtr rest_;
    bool emitted_first_ = false;
};

/// A child that has already ended, for handing an empty input to an operator.
class ExhaustedOperator final : public Operator {
   public:
    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        return std::optional<Chunk>{};
    }
};

/// Routes an aggregate with a Decimal input to the materialized path.
///
/// The streaming state keeps fixed-width numeric slots; a Decimal sum needs an
/// int128 accumulator checked against 38 digits on every add. So the first
/// chunk decides, as for the sorted operator's fallback: a Decimal aggregate
/// input materializes the stream and runs `aggregate_table`, which takes the
/// decimal path; anything else streams through the hash state unchanged.
class DecimalAwareAggregateOperator final : public Operator {
   public:
    DecimalAwareAggregateOperator(OperatorPtr child, const std::vector<ir::ColumnRef>* group_by,
                                  const std::vector<ir::AggSpec>* aggregations,
                                  const ExecutionContext& exec, physical::AggregateParallelism par,
                                  std::optional<physical::AggregateColumnMapping> columns,
                                  AggregatePrefilter prefilter,
                                  std::shared_ptr<DenseAggregateScanSink> scan_sink)
        : child_(std::move(child)),
          group_by_(group_by),
          aggregations_(aggregations),
          exec_(&exec),
          par_(par),
          columns_(std::move(columns)),
          prefilter_(std::move(prefilter)),
          scan_sink_(std::move(scan_sink)) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (delegate_) {
            return delegate_->next();
        }
        if (done_) {
            return std::optional<Chunk>{};
        }
        auto first = child_->next();
        if (!first.has_value()) {
            return std::unexpected(std::move(first.error()));
        }
        OperatorPtr rest;
        if (!first->has_value()) {
            rest = std::make_unique<ExhaustedOperator>();
        } else if (has_decimal_input(**first)) {
            if (can_stream_decimal_sum(**first)) {
                auto result = stream_decimal_sum(**first);
                if (!result) {
                    return std::unexpected(result.error());
                }
                done_ = true;
                return std::optional<Chunk>{std::move(*result)};
            }
            auto table = materialize_operator(
                std::make_unique<PrependChunkOperator>(std::move(**first), std::move(child_)));
            if (!table.has_value()) {
                return std::unexpected(std::move(table.error()));
            }
            auto result = aggregate_table(*table, *group_by_, *aggregations_, exec_);
            if (!result.has_value()) {
                return std::unexpected(std::move(result.error()));
            }
            done_ = true;
            return std::optional<Chunk>{table_to_chunk(std::move(*result))};
        } else {
            rest = std::make_unique<PrependChunkOperator>(std::move(**first), std::move(child_));
        }
        auto state = std::make_unique<HashAggregateState>(
            std::move(rest), group_by_, aggregations_, *exec_, par_, std::move(columns_),
            std::move(prefilter_), std::move(scan_sink_));
        delegate_ = std::make_unique<HashAggregatePhaseOperator>(std::move(state));
        return delegate_->next();
    }

   private:
    [[nodiscard]] auto can_stream_decimal_sum(const Chunk& chunk) const -> bool {
        if (!group_by_->empty() || aggregations_->size() != 1) {
            return false;
        }
        const auto& agg = aggregations_->front();
        if (agg.func != ir::AggFunc::Sum && agg.func != ir::AggFunc::SumOrNull &&
            agg.func != ir::AggFunc::Mean) {
            return false;
        }
        return std::ranges::any_of(chunk.columns, [&](const ColumnEntry& column) {
            return column.name == agg.column.name &&
                   std::holds_alternative<Column<Decimal>>(*column.column);
        });
    }

    [[nodiscard]] auto stream_decimal_sum(const Chunk& first) -> std::expected<Chunk, std::string> {
        const auto& agg = aggregations_->front();
        std::optional<DecimalType> input_type;
        Int128 sum = 0;
        std::int64_t valid_count = 0;
        const auto consume = [&](const Chunk& chunk) -> std::expected<void, std::string> {
            const auto it = std::ranges::find(chunk.columns, agg.column.name, &ColumnEntry::name);
            if (it == chunk.columns.end() || it->column == nullptr) {
                return std::unexpected("aggregate column not found: " + agg.column.name);
            }
            const auto* decimal_col = std::get_if<Column<Decimal>>(it->column.get());
            if (decimal_col == nullptr) {
                return std::unexpected("Decimal aggregate input changed type between chunks");
            }
            const DecimalType current_type = decimal_type_of(*decimal_col);
            if (input_type.has_value() && *input_type != current_type) {
                return std::unexpected("Decimal aggregate type changed between chunks");
            }
            input_type = current_type;
            const Decimal* values = decimal_col->data();
            for (std::size_t row = 0; row < decimal_col->size(); ++row) {
                if (it->validity.has_value() && !(*it->validity)[row]) {
                    continue;
                }
                if (!decimal::checked_add(sum, values[row].units, sum)) {
                    return std::unexpected("decimal overflow: aggregate sum exceeds Decimal(38)");
                }
                ++valid_count;
            }
            return {};
        };
        if (auto consumed = consume(first); !consumed) {
            return std::unexpected(consumed.error());
        }
        while (true) {
            auto next = child_->next();
            if (!next) {
                return std::unexpected(next.error());
            }
            if (!next->has_value()) {
                break;
            }
            if (auto consumed = consume(**next); !consumed) {
                return std::unexpected(consumed.error());
            }
        }
        const DecimalType type = input_type.value_or(DecimalType{});
        Table output;
        if (agg.func == ir::AggFunc::Sum || agg.func == ir::AggFunc::SumOrNull) {
            Column<Decimal> result = make_decimal_column(decimal::sum_result_type(type));
            result.push_back(Decimal{sum});
            std::optional<ValidityBitmap> validity;
            if (valid_count == 0) {
                validity.emplace(1, false);
            }
            output.add_column(agg.alias, ColumnValue{std::move(result)});
            output.columns.back().validity = Nullness::fresh(std::move(validity));
        } else {
            Column<double> result;
            result.push_back(
                valid_count > 0 ? decimal::divide_to_double(sum, type.scale, valid_count) : 0.0);
            std::optional<ValidityBitmap> validity;
            if (valid_count == 0) {
                validity.emplace(1, false);
            }
            output.add_column(agg.alias, ColumnValue{std::move(result)});
            output.columns.back().validity = Nullness::fresh(std::move(validity));
        }
        return table_to_chunk(std::move(output));
    }

    [[nodiscard]] auto has_decimal_input(const Chunk& chunk) const -> bool {
        for (const auto& agg : *aggregations_) {
            if (agg.func == ir::AggFunc::Count) {
                continue;
            }
            for (const auto& column : chunk.columns) {
                if (column.name == agg.column.name &&
                    std::holds_alternative<Column<Decimal>>(*column.column)) {
                    return true;
                }
            }
        }
        return false;
    }

    OperatorPtr child_;
    const std::vector<ir::ColumnRef>* group_by_;
    const std::vector<ir::AggSpec>* aggregations_;
    const ExecutionContext* exec_;
    physical::AggregateParallelism par_;
    std::optional<physical::AggregateColumnMapping> columns_;
    AggregatePrefilter prefilter_;
    std::shared_ptr<DenseAggregateScanSink> scan_sink_;
    OperatorPtr delegate_;
    bool done_ = false;
};

auto make_hash_aggregate_operator(OperatorPtr child, const std::vector<ir::ColumnRef>* group_by,
                                  const std::vector<ir::AggSpec>* aggregations,
                                  const ExecutionContext& exec, physical::AggregateParallelism par,
                                  std::optional<physical::AggregateColumnMapping> columns,
                                  AggregatePrefilter prefilter,
                                  std::shared_ptr<DenseAggregateScanSink> scan_sink = nullptr)
    -> OperatorPtr {
    return std::make_unique<DecimalAwareAggregateOperator>(
        std::move(child), group_by, aggregations, exec, par, std::move(columns),
        std::move(prefilter), std::move(scan_sink));
}

/// Streaming aggregate for input already sorted on the group-by keys.
///
/// When the child's chunks declare an `ordering` whose leading keys cover the
/// group_by columns, every group's rows are contiguous in the stream. We then
/// keep accumulators for only the *current* group, emit each group as soon as
/// its run ends, and produce output already sorted by the group keys. Peak
/// memory is O(one group + one output chunk) instead of O(all groups), and
/// there is no hashing — group changes are detected by a typed equality scan.
///
/// A chunk of `kEmitThreshold` rows or more is folded by `consume_batch`: its
/// rows are cut into fixed-size morsels, the groups that begin and end inside
/// one are written straight to the output by the worker that read them, and a
/// group cut by a morsel edge is merged from its parts in row order — the same
/// carry that joins a group spanning two chunks. Smaller chunks take the
/// group-at-a-time path in `consume`.
///
/// Eligibility is decided from the first non-empty chunk. If the input is not
/// sorted on the group_by keys (no `ordering`, or it doesn't cover them, or a
/// group key is nullable), the operator transparently falls back to the
/// hash aggregate phase operator by replaying the already-pulled chunk
/// ahead of the remaining child. The supported agg subset matches
/// HashAggregateState (Count/Sum/Min/Max/Mean on numeric columns);
/// build_operator only routes that subset here.
class ChunkedSortedAggregateOperator final : public Operator {
   public:
    ChunkedSortedAggregateOperator(
        OperatorPtr child, const std::vector<ir::ColumnRef>* group_by,
        const std::vector<ir::AggSpec>* aggregations, const ExecutionContext& exec,
        physical::AggregateParallelism par = {},
        std::optional<physical::AggregateColumnMapping> columns = std::nullopt,
        AggregatePrefilter prefilter = {},
        std::shared_ptr<DenseAggregateScanSink> scan_sink = nullptr)
        : child_(std::move(child)),
          group_by_(group_by),
          aggregations_(aggregations),
          exec_(&exec),
          par_(par),
          columns_(std::move(columns)),
          prefilter_(std::move(prefilter)),
          scan_sink_(std::move(scan_sink)) {}

    [[nodiscard]] auto next() -> std::expected<std::optional<Chunk>, std::string> override {
        if (fallback_) {
            return fallback_->next();
        }
        if (!decided_) {
            auto decided = decide_strategy();
            if (!decided.has_value()) {
                return std::unexpected(std::move(decided.error()));
            }
            if (fallback_) {
                return fallback_->next();
            }
        }
        return next_sorted();
    }

   private:
    struct SlotPlan {
        ir::AggFunc func = ir::AggFunc::Sum;
        ExprType kind = ExprType::Int;
    };
    static constexpr std::size_t kMomentScratch = 3;

    // Pull chunks until the first non-empty one, then choose sorted vs fallback.
    auto decide_strategy() -> std::expected<void, std::string> {
        decided_ = true;
        Chunk first;
        bool have = false;
        std::optional<Chunk> schema_only;
        while (true) {
            auto chunk_res = child_->next();
            if (!chunk_res.has_value()) {
                return std::unexpected(std::move(chunk_res.error()));
            }
            if (!chunk_res.value().has_value()) {
                break;  // EOF before any rows
            }
            if (chunk_res.value()->rows() == 0) {
                // Empty, but it still carries the input's columns and their
                // types. Keep the first one in case no chunk ever has rows.
                if (!schema_only.has_value()) {
                    schema_only = std::move(*chunk_res.value());
                }
                continue;
            }
            first = std::move(*chunk_res.value());
            have = true;
            break;
        }
        if (!have) {
            // Every row was filtered away upstream. Emitting nothing would emit
            // no schema either, and the result would materialize with no columns
            // at all — so a downstream join looking for its key, or a filter for
            // the value it compares, would fail with "unknown column" on what is
            // really just an empty input. The hash operator derives its output
            // columns from the input's types, so hand it the empty chunk and let
            // it produce a properly-shaped empty result.
            if (schema_only.has_value()) {
                fallback_ = make_hash_aggregate_operator(
                    std::make_unique<PrependChunkOperator>(std::move(*schema_only),
                                                           std::move(child_)),
                    group_by_, aggregations_, *exec_, par_, columns_, prefilter_, scan_sink_);
                return {};
            }
            done_ = true;
            input_eof_ = true;
            return {};
        }
        if (auto err = bind_aggregate_columns(columns_, columns_bound_, *group_by_, *aggregations_,
                                              first)) {
            return std::unexpected(std::move(*err));
        }
        if (!sorted_on_group_by(first) || needs_hash_fallback(first)) {
            fallback_ = make_hash_aggregate_operator(
                std::make_unique<PrependChunkOperator>(std::move(first), std::move(child_)),
                group_by_, aggregations_, *exec_, par_, columns_, prefilter_, scan_sink_);
            return {};
        }
        if (auto err = init_plan(first)) {
            return std::unexpected(*err);
        }
        if (auto err = consume(first)) {
            return std::unexpected(*err);
        }
        return {};
    }

    // The input is grouped-contiguous iff the first |group_by| ordering keys
    // are exactly the group_by columns (as a set; direction and intra-prefix
    // order don't matter for contiguity). Initially nullable keys use the hash
    // path; sorted comparisons also handle validity introduced in later chunks.
    [[nodiscard]] auto sorted_on_group_by(const Chunk& chunk) const -> bool {
        if (!columns_.has_value() || group_by_->empty()) {
            return false;  // unbound, or a global aggregate: let the hash path handle it
        }
        if (!chunk.ordering().has_value() || chunk.ordering()->size() < group_by_->size()) {
            return false;
        }
        const auto& ordering = *chunk.ordering();
        std::vector<bool> matched(group_by_->size(), false);
        for (const auto& g : *group_by_) {
            bool in_group = false;
            for (std::size_t i = 0; i < group_by_->size(); ++i) {
                if (!matched[i] && g.name == ordering[i].name) {
                    matched[i] = true;
                    in_group = true;
                    break;
                }
            }
            if (!in_group) {
                return false;
            }
        }
        return std::ranges::all_of(columns_->group_by, [&chunk](const std::size_t index) {
            return !chunk.columns[index].validity.has_value();
        });
    }

    // Non-numeric First/Last/Min/Max has no group-at-a-time
    // implementation here — route it to the hash operator, which handles any
    // type. Numeric First/Last streams natively (see accumulate_typed).
    [[nodiscard]] auto needs_hash_fallback(const Chunk& first) const -> bool {
        if (!columns_.has_value()) {
            return true;  // unbound: route to the hash operator, which rebinds
        }
        for (std::size_t i = 0; i < aggregations_->size(); ++i) {
            const ir::AggSpec& agg = (*aggregations_)[i];
            const std::optional<std::size_t>& input_idx = columns_->aggregate_inputs[i];
            // CountDistinct keeps per-group value sets; only the hash operator
            // streams it. The sorted path has no incremental form for it.
            if (agg.func == ir::AggFunc::CountDistinct) {
                return true;
            }
            // Decimal accumulates in int128 with checked overflow; only the
            // hash operator's materialized decimal path does that.
            if (input_idx.has_value() &&
                std::holds_alternative<Column<Decimal>>(*first.columns[*input_idx].column)) {
                return true;
            }
            if ((agg.func != ir::AggFunc::First && agg.func != ir::AggFunc::Last &&
                 agg.func != ir::AggFunc::Min && agg.func != ir::AggFunc::Max) ||
                !input_idx.has_value()) {
                continue;
            }
            const ColumnEntry* entry = &first.columns[*input_idx];
            const ExprType kind = expr_type_for_column(*entry->column);
            if (kind != ExprType::Int && kind != ExprType::Double) {
                return true;
            }
        }
        return false;
    }

    auto init_plan(const Chunk& first) -> std::optional<std::string> {
        if (!columns_.has_value()) {
            return "ChunkedSortedAggregateOperator: column mapping not bound";
        }
        n_aggs_ = aggregations_->size();
        plan_.resize(n_aggs_);
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            const auto& agg = (*aggregations_)[i];
            plan_[i].func = agg.func;
            if (agg.func == ir::AggFunc::Count) {
                plan_[i].kind = ExprType::Int;
                continue;
            }
            const std::optional<std::size_t>& input_idx = columns_->aggregate_inputs[i];
            if (!input_idx.has_value()) {
                continue;
            }
            const ColumnEntry* entry = &first.columns[*input_idx];
            const ExprType kind = expr_type_for_column(*entry->column);
            if (kind != ExprType::Int && kind != ExprType::Double) {
                return "ChunkedSortedAggregateOperator: non-numeric aggregation not supported";
            }
            plan_[i].kind = kind;
        }
        key_templates_.clear();
        key_templates_.reserve(group_by_->size());
        for (const std::size_t index : columns_->group_by) {
            key_templates_.push_back(make_empty_like(*first.columns[index].column));
        }
        track_validity_.assign(n_aggs_, 0U);
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            track_validity_[i] = chunked_agg_tracks_validity(plan_[i].func) ? 1U : 0U;
        }
        // Capture the leading ordering keys so emitted chunks can advertise the
        // group-sorted order they preserve (lets a downstream `order` skip work).
        if (first.ordering().has_value()) {
            out_ordering_.assign(
                first.ordering()->begin(),
                first.ordering()->begin() + static_cast<std::ptrdiff_t>(group_by_->size()));
            // One row per group is in no longer order than this, so only a
            // source's claim stays less than a stated one.
            if (first.properties().ordering_basis() == OrderingBasis::Source) {
                out_basis_ = OrderingBasis::Source;
            }
        }
        cur_slots_.assign(n_aggs_, AggSlotCore{});
        cur_scratch_.assign(n_aggs_ * kMomentScratch, 0.0);
        reset_output();
        return std::nullopt;
    }

    /// An empty column of aggregate `i`'s result type.
    [[nodiscard]] auto make_output_column(std::size_t i) const -> ColumnValue {
        switch (plan_[i].func) {
            case ir::AggFunc::Count:
                return Column<std::int64_t>{};
            case ir::AggFunc::Mean:
            case ir::AggFunc::Stddev:
            case ir::AggFunc::Skew:
            case ir::AggFunc::Kurtosis:
                return Column<double>{};
            default:  // Sum / Min / Max / First / Last
                return plan_[i].kind == ExprType::Double ? ColumnValue{Column<double>{}}
                                                         : ColumnValue{Column<std::int64_t>{}};
        }
    }

    void reset_output() {
        out_columns_.clear();
        out_columns_.reserve(group_by_->size() + n_aggs_);
        for (std::size_t i = 0; i < group_by_->size(); ++i) {
            ColumnEntry entry;
            entry.name = (*group_by_)[i].name;
            entry.column = std::make_shared<ColumnValue>(make_empty_like(key_templates_[i]));
            std::visit([&](auto& c) { c.reserve(kEmitThreshold); }, *entry.column);
            out_columns_.push_back(std::move(entry));
        }
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            ColumnValue column = make_output_column(i);
            std::visit([&](auto& c) { c.reserve(kEmitThreshold); }, column);
            ColumnEntry entry;
            entry.name = (*aggregations_)[i].alias;
            entry.column = std::make_shared<ColumnValue>(std::move(column));
            out_columns_.push_back(std::move(entry));
        }
        out_validity_.assign(n_aggs_, ValidityBitmap{});
        out_has_null_.assign(n_aggs_, 0U);
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            if (track_validity_[i] != 0U) {
                out_validity_[i].reserve(kEmitThreshold);
            }
        }
        pending_rows_ = 0;
    }

    // Drive input until we have a full output batch or hit EOF, then emit.
    //
    // A full batch is held until the next chunk arrives, so that at the end of
    // the input the last open group joins it: one chunk in gives one chunk out,
    // and a materializing consumer adopts it instead of concatenating.
    auto next_sorted() -> std::expected<std::optional<Chunk>, std::string> {
        while (!input_eof_ && ready_.empty()) {
            auto chunk_res = child_->next();
            if (!chunk_res.has_value()) {
                return std::unexpected(std::move(chunk_res.error()));
            }
            if (!chunk_res.value().has_value()) {
                input_eof_ = true;
                break;
            }
            if (chunk_res.value()->rows() == 0) {
                continue;
            }
            if (pending_rows_ >= kEmitThreshold) {
                flush_pending();
            }
            if (auto err = consume(*chunk_res.value())) {
                return std::unexpected(*err);
            }
        }
        if (input_eof_ && !done_) {
            done_ = true;
            if (open_) {
                close_group();
                open_ = false;
            }
            flush_pending();
        }
        if (ready_.empty()) {
            return std::optional<Chunk>{};
        }
        Chunk out = std::move(ready_.front());
        ready_.pop_front();
        return std::optional<Chunk>{std::move(out)};
    }

    void flush_pending() {
        if (pending_rows_ != 0) {
            ready_.push_back(take_pending());
        }
    }

    // Fold one chunk into the streaming state. Rows are scanned as runs of
    // equal group keys; each run is accumulated columnwise into the open
    // group's slots, and a group-key change closes the open group.
    auto consume(const Chunk& chunk) -> std::optional<std::string> {
        if (!columns_.has_value()) {
            return "ChunkedSortedAggregateOperator: column mapping not bound";
        }
        std::vector<const ColumnEntry*> key_cols;
        key_cols.reserve(group_by_->size());
        for (const std::size_t index : columns_->group_by) {
            key_cols.push_back(&chunk.columns[index]);
        }
        std::vector<const ColumnEntry*> agg_entries(n_aggs_, nullptr);
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            const std::optional<std::size_t>& input_idx = columns_->aggregate_inputs[i];
            if (plan_[i].func == ir::AggFunc::Count || !input_idx.has_value()) {
                continue;
            }
            const ColumnEntry* entry = &chunk.columns[*input_idx];
            if (expr_type_for_column(*entry->column) != plan_[i].kind) {
                return "ChunkedSortedAggregateOperator: aggregate column type changed across "
                       "chunks";
            }
            agg_entries[i] = entry;
        }

        const std::size_t rows = chunk.rows();
        if (rows >= kEmitThreshold && batch_supported()) {
            consume_batch(key_cols, agg_entries, rows);
            return std::nullopt;
        }
        std::size_t r = 0;
        while (r < rows) {
            if (!open_) {
                start_group(key_cols, r);
            } else if (!row_matches_open(key_cols, r)) {
                close_group();
                start_group(key_cols, r);
            }
            std::size_t e = r + 1;
            while (e < rows && cells_equal(key_cols, r, e)) {
                ++e;
            }
            accumulate_range(agg_entries, r, e);
            r = e;
        }
        return std::nullopt;
    }

    /// The aggregates `fold_morsel` has a kernel for.
    [[nodiscard]] auto batch_supported() const -> bool {
        return std::ranges::all_of(plan_,
                                   [](const SlotPlan& plan) { return has_run_kernel(plan.func); });
    }

    [[nodiscard]] static constexpr auto has_run_kernel(ir::AggFunc func) -> bool {
        return agg_is_combinable(func) || func == ir::AggFunc::Skew ||
               func == ir::AggFunc::Kurtosis;
    }

    /// One aggregate's partial state for a group cut by a morsel edge.
    struct PartialSlot {
        AggSlotCore slot{};
        std::array<double, kMomentScratch> scratch{};
    };

    /// A fixed row range of a batch.
    struct RunMorsel {
        std::size_t begin = 0;
        std::size_t end = 0;
        /// Where each group that begins in the range begins, from `begin`.
        ::ibex::detail::NoInitVector<std::uint32_t> starts;
        /// Groups of the batch that begin before the range.
        std::size_t first_group = 0;
        /// Per aggregate: the rows before `starts[0]`, which continue an
        /// earlier group, and the rows of the last group begun here, which a
        /// later range may continue.
        std::vector<PartialSlot> head;
        std::vector<PartialSlot> tail;

        [[nodiscard]] auto head_rows() const -> std::size_t {
            return starts.empty() ? end - begin : starts.front();
        }
    };

    /// Where one aggregate's finished groups are written.
    struct RunOutput {
        std::int64_t* ints = nullptr;
        double* doubles = nullptr;
        /// One byte per group rather than a bit, so that neighbouring morsels
        /// never share a word; null when every group must have a value.
        std::uint8_t* valid = nullptr;
    };

    /// Run `body(m)` for every m in [0, tasks), on the pool when the planned
    /// accumulation phase may fan out.
    template <typename Body>
    void for_each_task(std::size_t tasks, const Body& body) const {
        const std::size_t workers =
            exec_->can_fan_out() && par_.accumulation.decline == physical::FanOutDecline::None
                ? std::min(tasks, par_.accumulation.worker_cap)
                : std::size_t{1};
        if (workers < 2 || on_worker_pool_thread()) {
            for (std::size_t m = 0; m < tasks; ++m) {
                body(m);
            }
            return;
        }
        std::atomic<std::size_t> cursor{0};
        auto batch = process_worker_pool().submit(workers, [&](std::size_t) {
            for (std::size_t m = cursor.fetch_add(1, std::memory_order_relaxed); m < tasks;
                 m = cursor.fetch_add(1, std::memory_order_relaxed)) {
                body(m);
            }
        });
        batch.wait();
    }

    /// Set `changed[r - begin]` for each row in [begin, end) whose key cell
    /// differs from the row before it. `begin` must not be 0.
    static void mark_key_changes(const ColumnEntry& key, std::size_t begin, std::size_t end,
                                 std::uint8_t* changed) {
        const auto mark = [&](const auto& differs) {
            if (!key.validity.has_value()) {
                for (std::size_t r = begin; r < end; ++r) {
                    changed[r - begin] |= static_cast<std::uint8_t>(differs(r));
                }
                return;
            }
            for (std::size_t r = begin; r < end; ++r) {
                const bool null = is_null(key, r);
                const bool other = null != is_null(key, r - 1) || (!null && differs(r));
                changed[r - begin] |= static_cast<std::uint8_t>(other);
            }
        };
        std::visit(
            [&](const auto& col) {
                using ColT = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                    with_physical_values(col, [&](const auto* data) {
                        mark([data](std::size_t r) { return data[r] != data[r - 1]; });
                    });
                } else if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                    mark([&col](std::size_t r) { return col.code_at(r) != col.code_at(r - 1); });
                } else if constexpr (std::is_same_v<ColT, Column<Date>>) {
                    mark([&col](std::size_t r) { return col[r].days != col[r - 1].days; });
                } else if constexpr (std::is_same_v<ColT, Column<Timestamp>>) {
                    mark([&col](std::size_t r) { return col[r].nanos != col[r - 1].nanos; });
                } else {
                    mark([&col](std::size_t r) { return !(col[r] == col[r - 1]); });
                }
            },
            std::as_const(*key.column));
    }

    /// Fill `morsel.starts`. The batch's row 0 has no row before it here, so
    /// `first_row_starts` says whether it begins a group.
    static void find_run_starts(const std::vector<const ColumnEntry*>& key_cols,
                                bool first_row_starts, RunMorsel& morsel) {
        const std::size_t rows = morsel.end - morsel.begin;
        std::vector<std::uint8_t> changed(rows, 0);
        const std::size_t skip = morsel.begin == 0 ? 1 : 0;
        for (const auto* key : key_cols) {
            mark_key_changes(*key, morsel.begin + skip, morsel.end, changed.data() + skip);
        }
        if (skip != 0) {
            changed[0] = first_row_starts ? 1 : 0;
        }
        std::size_t count = 0;
        for (const std::uint8_t flag : changed) {
            count += flag;
        }
        // One spare slot: the write below is unconditional.
        morsel.starts.resize(count + 1);
        std::size_t out = 0;
        for (std::size_t r = 0; r < rows; ++r) {
            morsel.starts[out] = static_cast<std::uint32_t>(r);
            out += changed[r];
        }
        morsel.starts.resize(count);
    }

    /// Write a finished group's value as row `row` of the aggregate's output.
    static void store_group(const RunOutput& out, std::size_t row, ir::AggFunc func,
                            const AggSlotCore& slot, const double* scratch) {
        if (out.valid != nullptr) {
            out.valid[row] = chunked_agg_valid(func, slot) ? 1 : 0;
        }
        if (func == ir::AggFunc::Count) {
            out.ints[row] = slot.count;
        } else if (out.doubles != nullptr) {
            out.doubles[row] = finalize_double(func, slot, scratch);
        } else {
            out.ints[row] = slot.int_value;
        }
    }

    /// One aggregate over one morsel. `Func` and `HasNulls` are constants so
    /// that the per-group switch and the per-row null test fold away: with
    /// near-unique keys a group is one row, and they would be the whole cost.
    template <ir::AggFunc Func, bool HasNulls, typename T>
    static void fold_runs(const RunMorsel& morsel, const ColumnEntry& entry, const T* data,
                          const RunOutput& out, PartialSlot& head, PartialSlot& tail) {
        const auto fold = [&](PartialSlot& into, std::size_t begin, std::size_t end) {
            accumulate_typed(into.slot, into.scratch.data(), Func, data, entry, HasNulls,
                             morsel.begin + begin, morsel.begin + end);
        };
        const std::size_t rows = morsel.end - morsel.begin;
        fold(head, 0, morsel.head_rows());
        if (morsel.starts.empty()) {
            return;
        }
        const std::size_t last = morsel.starts.size() - 1;
        for (std::size_t g = 0; g < last; ++g) {
            PartialSlot group;
            fold(group, morsel.starts[g], morsel.starts[g + 1]);
            store_group(out, morsel.first_group + g, Func, group.slot, group.scratch.data());
        }
        fold(tail, morsel.starts[last], rows);
    }

    template <ir::AggFunc Func>
    static void fold_column(const RunMorsel& morsel, const ColumnEntry& entry, ExprType kind,
                            const RunOutput& out, PartialSlot& head, PartialSlot& tail) {
        const auto run = [&](const auto* data) {
            if (entry.validity.has_value()) {
                fold_runs<Func, true>(morsel, entry, data, out, head, tail);
            } else {
                fold_runs<Func, false>(morsel, entry, data, out, head, tail);
            }
        };
        if (kind == ExprType::Double) {
            run(std::get<Column<double>>(std::as_const(*entry.column)).data());
        } else {
            with_physical_values(std::get<Column<std::int64_t>>(std::as_const(*entry.column)), run);
        }
    }

    /// Fold every aggregate over one morsel: groups that begin and end inside
    /// it go to the output, the two cut by its edges to `head` and `tail`.
    void fold_morsel(const std::vector<const ColumnEntry*>& agg_entries,
                     const std::vector<RunOutput>& outputs, RunMorsel& morsel) const {
        morsel.head.assign(n_aggs_, PartialSlot{});
        morsel.tail.assign(n_aggs_, PartialSlot{});
        if (morsel.begin == 0 && open_) {
            // The rows that continue the group the last chunk left open are
            // folded into its state directly, so nothing has to be merged
            // across chunks -- which the higher moments could not do.
            for (std::size_t i = 0; i < n_aggs_; ++i) {
                morsel.head[i].slot = cur_slots_[i];
                std::copy_n(&cur_scratch_[i * kMomentScratch], kMomentScratch,
                            morsel.head[i].scratch.begin());
            }
        }
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            PartialSlot& head = morsel.head[i];
            PartialSlot& tail = morsel.tail[i];
            const auto fold = [&]<ir::AggFunc Func> {
                fold_column<Func>(morsel, *agg_entries[i], plan_[i].kind, outputs[i], head, tail);
            };
            switch (plan_[i].func) {
                case ir::AggFunc::Count:
                    head.slot.count += static_cast<std::int64_t>(morsel.head_rows());
                    for (std::size_t g = 0; g + 1 < morsel.starts.size(); ++g) {
                        outputs[i].ints[morsel.first_group + g] =
                            morsel.starts[g + 1] - morsel.starts[g];
                    }
                    if (!morsel.starts.empty()) {
                        tail.slot.count = static_cast<std::int64_t>(morsel.end - morsel.begin -
                                                                    morsel.starts.back());
                    }
                    break;
                case ir::AggFunc::Sum:
                case ir::AggFunc::SumOrNull:
                    fold.template operator()<ir::AggFunc::Sum>();
                    break;
                case ir::AggFunc::Mean:
                    fold.template operator()<ir::AggFunc::Mean>();
                    break;
                case ir::AggFunc::Min:
                    fold.template operator()<ir::AggFunc::Min>();
                    break;
                case ir::AggFunc::Max:
                    fold.template operator()<ir::AggFunc::Max>();
                    break;
                case ir::AggFunc::Stddev:
                    fold.template operator()<ir::AggFunc::Stddev>();
                    break;
                case ir::AggFunc::Skew:
                    fold.template operator()<ir::AggFunc::Skew>();
                    break;
                case ir::AggFunc::Kurtosis:
                    fold.template operator()<ir::AggFunc::Kurtosis>();
                    break;
                case ir::AggFunc::First:
                    fold.template operator()<ir::AggFunc::First>();
                    break;
                case ir::AggFunc::Last:
                    fold.template operator()<ir::AggFunc::Last>();
                    break;
                default:
                    invariant_violation("sorted aggregate: no run kernel for the aggregate");
            }
        }
    }

    /// Fold a large chunk. Every group that begins in it, but the last, ends in
    /// it too; those become `pending`, and the last is left open.
    void consume_batch(const std::vector<const ColumnEntry*>& key_cols,
                       const std::vector<const ColumnEntry*>& agg_entries, std::size_t rows) {
        // The cut depends on the rows and the policy, never on the worker
        // count, so a float sum merged from parts is the same at any width.
        // The higher moments have no merge: their groups are never cut.
        const bool combinable = std::ranges::all_of(
            plan_, [](const SlotPlan& plan) { return agg_is_combinable(plan.func); });
        const std::size_t grain =
            combinable ? std::min(rows, par_.phase_policy.accumulation_morsel_rows) : rows;
        std::vector<RunMorsel> morsels((rows + grain - 1) / grain);
        const bool first_row_starts = !open_ || !row_matches_open(key_cols, 0);
        for_each_task(morsels.size(), [&](std::size_t m) {
            morsels[m].begin = m * grain;
            morsels[m].end = std::min(rows, (m + 1) * grain);
            find_run_starts(key_cols, first_row_starts, morsels[m]);
        });
        std::size_t groups = 0;
        for (auto& morsel : morsels) {
            morsel.first_group = groups;
            groups += morsel.starts.size();
        }
        const std::size_t closed = groups == 0 ? 0 : groups - 1;

        // Room for the last group as well, so that closing it at the end of
        // the input appends in place instead of copying the batch.
        std::vector<ColumnValue> values(n_aggs_);
        std::vector<std::vector<std::uint8_t>> valid(n_aggs_);
        std::vector<RunOutput> outputs(n_aggs_);
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            values[i] = make_output_column(i);
            std::visit(
                [&](auto& col) {
                    using ColT = std::decay_t<decltype(col)>;
                    if constexpr (std::is_same_v<ColT, Column<double>>) {
                        col.resize_for_overwrite(groups);
                        outputs[i].doubles = col.data();
                    } else if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                        col.resize_for_overwrite(groups);
                        outputs[i].ints = col.data();
                    }
                },
                values[i]);
            if (track_validity_[i] != 0U &&
                (agg_entries[i]->validity.has_value() || needs_several_values(plan_[i].func))) {
                valid[i].resize(groups);
                outputs[i].valid = valid[i].data();
            }
        }
        Selection key_rows(groups);
        for_each_task(morsels.size(), [&](std::size_t m) {
            const RunMorsel& morsel = morsels[m];
            for (std::size_t g = 0; g < morsel.starts.size(); ++g) {
                key_rows[morsel.first_group + g] = morsel.begin + morsel.starts[g];
            }
            fold_morsel(agg_entries, outputs, morsels[m]);
        });

        // Join the groups the morsel edges cut, in row order. `cur_slots_` is
        // the carry; the first morsel's head already holds what it held.
        const auto carry = [&](const std::vector<PartialSlot>& part) {
            for (std::size_t i = 0; i < n_aggs_; ++i) {
                cur_slots_[i] = part[i].slot;
                std::ranges::copy(part[i].scratch, &cur_scratch_[i * kMomentScratch]);
            }
        };
        for (const auto& morsel : morsels) {
            if (open_ && morsel.begin == 0) {
                carry(morsel.head);
            } else if (open_ && morsel.head_rows() != 0) {
                for (std::size_t i = 0; i < n_aggs_; ++i) {
                    agg_combine(cur_slots_[i], morsel.head[i].slot, plan_[i].func, plan_[i].kind,
                                &cur_scratch_[i * kMomentScratch], morsel.head[i].scratch.data());
                }
            }
            if (morsel.starts.empty()) {
                continue;
            }
            if (open_) {
                if (morsel.first_group == 0) {
                    close_group();  // began in an earlier chunk
                } else {
                    for (std::size_t i = 0; i < n_aggs_; ++i) {
                        store_group(outputs[i], morsel.first_group - 1, plan_[i].func,
                                    cur_slots_[i], &cur_scratch_[i * kMomentScratch]);
                    }
                }
            }
            open_ = true;
            carry(morsel.tail);
        }
        if (groups == 0) {
            return;
        }
        set_open_key(key_cols, key_rows[closed]);
        if (closed == 0) {
            return;
        }
        flush_pending();
        for (std::size_t k = 0; k < key_cols.size(); ++k) {
            // A string column cannot be shortened in place, so it is gathered
            // without the spare row.
            const ColumnValue& key = *key_cols[k]->column;
            const bool text = std::holds_alternative<Column<std::string>>(key);
            ColumnValue gathered =
                gather_column(key, key_rows.data(), text ? closed : groups, exec_);
            if (!text) {
                std::visit([&](auto& col) { col.resize(closed); }, gathered);
            }
            out_columns_[k].column = std::make_shared<ColumnValue>(std::move(gathered));
            if (key_cols[k]->validity.has_value()) {
                ValidityBitmap bits(closed, true);
                for (std::size_t g = 0; g < closed; ++g) {
                    if (is_null(*key_cols[k], key_rows[g])) {
                        bits.set(g, false);
                    }
                }
                out_columns_[k].validity = Nullness::fresh(std::move(bits));
            }
        }
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            std::visit([&](auto& col) { col.resize(closed); }, values[i]);
            out_columns_[group_by_->size() + i].column =
                std::make_shared<ColumnValue>(std::move(values[i]));
            if (track_validity_[i] == 0U) {
                continue;
            }
            out_validity_[i].assign(closed, true);
            for (std::size_t g = 0; g < closed && !valid[i].empty(); ++g) {
                if (valid[i][g] == 0) {
                    out_validity_[i].set(g, false);
                    out_has_null_[i] = 1;
                }
            }
        }
        pending_rows_ = closed;
    }

    /// Aggregates that a group with values can still leave null.
    [[nodiscard]] static constexpr auto needs_several_values(ir::AggFunc func) -> bool {
        return func == ir::AggFunc::Stddev || func == ir::AggFunc::Skew ||
               func == ir::AggFunc::Kurtosis;
    }

    void start_group(const std::vector<const ColumnEntry*>& key_cols, std::size_t row) {
        set_open_key(key_cols, row);
        std::ranges::fill(cur_slots_, AggSlotCore{});
        std::ranges::fill(cur_scratch_, 0.0);
        open_ = true;
    }

    void set_open_key(const std::vector<const ColumnEntry*>& key_cols, std::size_t row) {
        open_key_.clear();
        open_key_.reserve(key_cols.size());
        open_key_null_.clear();
        for (const auto* col : key_cols) {
            open_key_.push_back(scalar_from_column(*col->column, row));
            open_key_null_.push_back(is_null(*col, row));
        }
    }

    // Whether `row` continues the currently open group. Only called at run
    // anchors (group boundaries and chunk starts), so the scalar build is
    // paid per group, not per row.
    [[nodiscard]] auto row_matches_open(const std::vector<const ColumnEntry*>& key_cols,
                                        std::size_t row) const -> bool {
        for (std::size_t i = 0; i < key_cols.size(); ++i) {
            const bool null = is_null(*key_cols[i], row);
            if (null != open_key_null_[i] ||
                (!null && scalar_from_column(*key_cols[i]->column, row) != open_key_[i])) {
                return false;
            }
        }
        return true;
    }

    static auto cell_equal(const ColumnValue& col, std::size_t a, std::size_t b) -> bool {
        return std::visit(
            [&](const auto& c) -> bool {
                using ColT = std::decay_t<decltype(c)>;
                if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                    return c.code_at(a) == c.code_at(b);
                } else if constexpr (std::is_same_v<ColT, Column<Date>>) {
                    return c[a].days == c[b].days;
                } else if constexpr (std::is_same_v<ColT, Column<Timestamp>>) {
                    return c[a].nanos == c[b].nanos;
                } else {
                    return c[a] == c[b];
                }
            },
            col);
    }

    [[nodiscard]] static auto cells_equal(const std::vector<const ColumnEntry*>& key_cols,
                                          std::size_t a, std::size_t b) -> bool {
        return std::ranges::all_of(key_cols, [a, b](const auto* col) {
            const bool a_null = is_null(*col, a);
            const bool b_null = is_null(*col, b);
            return a_null == b_null && (a_null || cell_equal(*col->column, a, b));
        });
    }

    // Accumulate the contiguous row range [start, end) — all one group — into
    // the open group's slots, branch-hoisted per aggregation.
    void accumulate_range(const std::vector<const ColumnEntry*>& agg_entries, std::size_t start,
                          std::size_t end) {
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            AggSlotCore& slot = cur_slots_[i];
            if (plan_[i].func == ir::AggFunc::Count) {
                slot.count += static_cast<std::int64_t>(end - start);
                continue;
            }
            const auto& entry = *agg_entries[i];
            const bool has_nulls = entry.validity.has_value();
            if (plan_[i].kind == ExprType::Double) {
                const double* data = std::get<Column<double>>(std::as_const(*entry.column)).data();
                accumulate_typed(slot, &cur_scratch_[i * kMomentScratch], plan_[i].func, data,
                                 entry, has_nulls, start, end);
            } else {
                // One width test, then a raw-pointer loop per width.
                with_physical_values(std::get<Column<std::int64_t>>(std::as_const(*entry.column)),
                                     [&](const auto* data) {
                                         accumulate_typed(slot, &cur_scratch_[i * kMomentScratch],
                                                          plan_[i].func, data, entry, has_nulls,
                                                          start, end);
                                     });
            }
        }
    }

    template <typename T>
    /// `scratch` is this aggregate's per-group scratch (2 doubles for the
    /// higher moments); it stays a parameter so this helper remains static and
    /// has no reach into operator state.
    IBEX_ALWAYS_INLINE static void accumulate_typed(AggSlotCore& slot, double* scratch,
                                                    ir::AggFunc func, T data,
                                                    const ColumnEntry& entry, bool has_nulls,
                                                    std::size_t start, std::size_t end) {
        const auto valid = [&](std::size_t row) { return !has_nulls || (*entry.validity)[row]; };
        switch (func) {
            case ir::AggFunc::Sum:
            case ir::AggFunc::SumOrNull:
                for (std::size_t row = start; row < end; ++row) {
                    if (!valid(row)) {
                        continue;
                    }
                    if constexpr (std::is_same_v<T, const double*>) {
                        slot.double_value += data[row];
                    } else {
                        slot.int_value += data[row];
                    }
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Mean:
                for (std::size_t row = start; row < end; ++row) {
                    if (!valid(row)) {
                        continue;
                    }
                    slot.double_value += static_cast<double>(data[row]);
                    slot.count++;
                }
                break;
            case ir::AggFunc::Min:
                for (std::size_t row = start; row < end; ++row) {
                    if (!valid(row)) {
                        continue;
                    }
                    if constexpr (std::is_same_v<T, const double*>) {
                        slot.double_value =
                            slot.present() ? float_min(slot.double_value, data[row]) : data[row];
                    } else {
                        const std::int64_t v = data[row];
                        slot.int_value = slot.present() ? std::min(slot.int_value, v) : v;
                    }
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Max:
                for (std::size_t row = start; row < end; ++row) {
                    if (!valid(row)) {
                        continue;
                    }
                    if constexpr (std::is_same_v<T, const double*>) {
                        slot.double_value =
                            slot.present() ? float_max(slot.double_value, data[row]) : data[row];
                    } else {
                        const std::int64_t v = data[row];
                        slot.int_value = slot.present() ? std::max(slot.int_value, v) : v;
                    }
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Stddev:
                for (std::size_t row = start; row < end; ++row) {
                    if (!valid(row)) {
                        continue;
                    }
                    agg_update_stddev(slot, scratch[0], static_cast<double>(data[row]));
                }
                break;
            case ir::AggFunc::Skew:
            case ir::AggFunc::Kurtosis:
                for (std::size_t row = start; row < end; ++row) {
                    if (!valid(row)) {
                        continue;
                    }
                    agg_update_moments(slot, scratch[0], scratch[1], scratch[2],
                                       static_cast<double>(data[row]));
                }
                break;
            case ir::AggFunc::First:
                for (std::size_t row = start; row < end; ++row) {
                    if (!valid(row) || slot.present()) {
                        continue;
                    }
                    if constexpr (std::is_same_v<T, const double*>) {
                        slot.double_value = data[row];
                    } else {
                        slot.int_value = data[row];
                    }
                    slot.mark_present();
                }
                break;
            case ir::AggFunc::Last:
                for (std::size_t row = start; row < end; ++row) {
                    if (!valid(row)) {
                        continue;
                    }
                    if constexpr (std::is_same_v<T, const double*>) {
                        slot.double_value = data[row];
                    } else {
                        slot.int_value = data[row];
                    }
                    slot.mark_present();
                }
                break;
            default:
                break;
        }
    }

    /// The value of an aggregate whose result column is Float64.
    [[nodiscard]] static auto finalize_double(ir::AggFunc func, const AggSlotCore& slot,
                                              const double* scratch) -> double {
        switch (func) {
            case ir::AggFunc::Mean:
                return slot.count == 0 ? 0.0 : slot.double_value / static_cast<double>(slot.count);
            case ir::AggFunc::Stddev:
                return agg_finalize_stddev(slot, scratch[0]);
            case ir::AggFunc::Skew:
                return agg_finalize_skew(slot, scratch[0], scratch[1]);
            case ir::AggFunc::Kurtosis:
                return agg_finalize_kurtosis(slot, scratch[0], scratch[2]);
            default:  // Sum / Min / Max / First / Last
                return slot.double_value;
        }
    }

    // Flush the open group's key + aggregate values into the output buffers.
    void close_group() {
        for (std::size_t i = 0; i < group_by_->size(); ++i) {
            append_scalar(*out_columns_[i].column, open_key_[i]);
            auto& validity = out_columns_[i].validity;
            if (open_key_null_[i] && !validity.has_value()) {
                validity = Nullness::fresh(ValidityBitmap(pending_rows_, true));
            }
            if (validity.has_value()) {
                validity->push_back(!open_key_null_[i]);
            }
        }
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            ColumnValue& column = *out_columns_[group_by_->size() + i].column;
            const AggSlotCore& slot = cur_slots_[i];
            if (track_validity_[i] != 0U) {
                const bool valid = chunked_agg_valid(plan_[i].func, slot);
                out_validity_[i].push_back(valid);
                if (!valid) {
                    out_has_null_[i] = 1;
                }
            }
            if (plan_[i].func == ir::AggFunc::Count) {
                append_scalar(column, ScalarValue{slot.count});
            } else if (std::holds_alternative<Column<double>>(column)) {
                append_scalar(column, ScalarValue{finalize_double(
                                          plan_[i].func, slot, &cur_scratch_[i * kMomentScratch])});
            } else {
                append_scalar(column, ScalarValue{slot.int_value});
            }
        }
        ++pending_rows_;
    }

    auto take_pending() -> Chunk {
        for (std::size_t i = 0; i < n_aggs_; ++i) {
            if (track_validity_[i] == 0U || out_validity_[i].empty()) {
                continue;
            }
            if (out_has_null_[i] != 0U) {
                out_columns_[group_by_->size() + i].validity =
                    Nullness::fresh(std::move(out_validity_[i]));
            }
        }
        Chunk out;
        out.columns = std::move(out_columns_);
        if (!out_ordering_.empty()) {
            out.set_properties(
                TableProperties::recovered(out_ordering_, std::nullopt, {}, out_basis_));
        }
        reset_output();
        return out;
    }

    OperatorPtr child_;
    const std::vector<ir::ColumnRef>* group_by_;
    const std::vector<ir::AggSpec>* aggregations_;
    const ExecutionContext* exec_;
    /// Forwarded verbatim to the hash aggregate fallback. The sorted stream
    /// itself fans out under the `accumulation` phase (`consume_batch`).
    physical::AggregateParallelism par_{};
    std::optional<physical::AggregateColumnMapping> columns_;
    /// Also forwarded to the fallback only: the sorted stream emits each group
    /// as its run ends, and the filter above it sees every group anyway.
    AggregatePrefilter prefilter_;
    std::shared_ptr<DenseAggregateScanSink> scan_sink_;
    bool columns_bound_ = false;

    bool decided_ = false;
    bool done_ = false;
    bool input_eof_ = false;
    bool open_ = false;
    OperatorPtr fallback_;

    static constexpr std::size_t kEmitThreshold = 8192;

    std::size_t n_aggs_ = 0;
    std::vector<SlotPlan> plan_;
    std::vector<ColumnValue> key_templates_;
    std::vector<std::uint8_t> track_validity_;
    std::vector<ir::OrderKey> out_ordering_;
    OrderingBasis out_basis_ = OrderingBasis::Stated;

    // Open-group state.
    std::vector<AggSlotCore> cur_slots_;
    /// Scratch for the group currently being streamed — 2 doubles per
    /// aggregate that declared any (see SlotPlan::scratch_doubles). This
    /// operator holds one group at a time, so it needs one group's worth.
    /// [m2, m3, m4] per aggregate. Every moment aggregate needs m2 -- the
    /// higher ones read it on each update -- so the stride is uniform rather
    /// than per-function; this operator keeps one group's worth, not millions.
    std::vector<double> cur_scratch_;
    std::vector<ScalarValue> open_key_;
    std::vector<bool> open_key_null_;

    // Output buffers for closed groups awaiting emission.
    std::vector<ColumnEntry> out_columns_;
    std::vector<ValidityBitmap> out_validity_;
    std::vector<std::uint8_t> out_has_null_;
    std::size_t pending_rows_ = 0;
    /// Finished output chunks, in order.
    std::deque<Chunk> ready_;
};

}  // namespace

auto deferred_int_index_builds() -> std::atomic<std::uint64_t>& {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

auto nullable_cat_key_chunks() -> std::atomic<std::uint64_t>& {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

auto aggregate_stream_batches() -> std::atomic<std::uint64_t>& {
    static std::atomic<std::uint64_t> batches{0};
    return batches;
}

auto packed_nullable_key_chunks() -> std::atomic<std::uint64_t>& {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

auto single_core_partitioned_discoveries() -> std::atomic<std::uint64_t>& {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

auto ascending_gid_accumulations() -> std::atomic<std::uint64_t>& {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

auto late_partitioned_seeds() -> std::atomic<std::uint64_t>& {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

auto code_only_key_columns() -> std::atomic<std::uint64_t>& {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

auto make_chunked_aggregate_operator(OperatorPtr child, const std::vector<ir::ColumnRef>* group_by,
                                     const std::vector<ir::AggSpec>* aggregations,
                                     const ExecutionContext& exec,
                                     physical::AggregateParallelism parallelism,
                                     std::optional<physical::AggregateColumnMapping> columns,
                                     AggregatePrefilter prefilter,
                                     const std::shared_ptr<ScanWorkerSink>& scan_sink)
    -> OperatorPtr {
    // Only a sink this TU made is ever offered to it; anything else is ignored.
    return std::make_unique<ChunkedSortedAggregateOperator>(
        std::move(child), group_by, aggregations, exec, parallelism, std::move(columns),
        std::move(prefilter), std::dynamic_pointer_cast<DenseAggregateScanSink>(scan_sink));
}

auto make_aggregate_scan_worker_sink(const std::vector<ir::ColumnRef>* group_by,
                                     const std::vector<ir::AggSpec>* aggregations,
                                     const ExecutionContext& exec,
                                     physical::AggregateParallelism parallelism,
                                     std::optional<physical::AggregateColumnMapping> columns)
    -> std::shared_ptr<ScanWorkerSink> {
    // The workers share one shadow of the aggregate, prepared from whichever
    // unit a worker finishes first. It exists before the pipeline starts, so
    // every unit -- the first ones included -- can carry a partial.
    struct Shadow {
        Shadow(const std::vector<ir::ColumnRef>* group_by,
               const std::vector<ir::AggSpec>* aggregations, const ExecutionContext& exec,
               physical::AggregateParallelism parallelism,
               std::optional<physical::AggregateColumnMapping> columns)
            : state(nullptr, group_by, aggregations, exec, parallelism, std::move(columns)) {}
        HashAggregateState state;
        std::once_flag prepared;
        bool ready = false;
    };
    auto shadow =
        std::make_shared<Shadow>(group_by, aggregations, exec, parallelism, std::move(columns));
    auto sink = std::make_shared<DenseAggregateScanSink>();
    sink->activate([shadow](const Chunk& chunk) -> std::unique_ptr<WorkerDensePartial> {
        std::call_once(shadow->prepared,
                       [&] { shadow->ready = shadow->state.prepare_worker_shadow(chunk); });
        if (!shadow->ready) {
            return nullptr;
        }
        return shadow->state.worker_partial(chunk);
    });
    return sink;
}

}  // namespace ibex::runtime
