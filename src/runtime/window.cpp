// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// window.cpp — time-window operators: rolling aggregates over duration
// windows (apply_rolling_func) and timeframe resampling (resample_table).
// Split out of interpreter.cpp; shared declarations live in interpreter_internal.hpp.

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/time.hpp>
#include <ibex/core/time_grid.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/worker_pool.hpp>

// `std::chrono::time_zone` is used under `IBEX_HAS_STD_CHRONO_TIME_ZONES`, which
// an include-what-you-use pass run with that macro off cannot see.
#include <ibex/core/time_zone.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <expected>
#include <functional>
#include <limits>
#include <optional>
#include <robin_hood.h>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "runtime_internal.hpp"

#if defined(__AVX2__) || defined(__BMI2__)
#include <immintrin.h>
#endif

#include "float_extrema.hpp"
#include "interpreter_internal.hpp"
#include "welford.hpp"

namespace ibex::runtime {

namespace {

/// A deque specialised for indices. Its power-of-two capacity turns wraparound
/// into a mask, and its contiguous storage avoids the node allocations a
/// `std::deque` of candidates would pay.
///
/// The mask is cached rather than derived from `buf_.size()` on each use. That
/// matters because the rolling extrema loop below touches `back()`,
/// `push_back()` and `pop_front()` per row, and `buf_.size()` is a pointer
/// subtraction the compiler has to redo after any write it cannot prove leaves
/// the vector alone.
///
/// NOT measurably faster than deriving the mask each time, on any shape tried:
/// Int64 and Double, ascending and descending input, widths 256 and 1024, up to
/// 10M rows. An interleaved run once showed 1.32x for Int64, but building each
/// side TWICE put two builds of identical source 66ms and 61ms apart — the same
/// spread as the change itself, so that reading was code layout, not the mask.
/// Kept for parity with the standalone index_ring_deque library and because it
/// is strictly less work, not for a speedup.
///
/// Removing the per-row `isnan` check entirely (the obvious next suspect) made
/// the Double case slightly SLOWER, so it is not the cost either. Whatever
/// dominates this loop, it is not the deque arithmetic.
class IndexRingDeque {
   public:
    explicit IndexRingDeque(std::size_t initial_capacity = 0) {
        if (initial_capacity > 0) {
            auto cap = next_power_of_two(initial_capacity);
            if (!cap.has_value())
                throw std::length_error("rolling_min/max deque capacity overflow");
            buf_.resize(*cap);
            mask_ = buf_.size() - 1;
        }
    }

    [[nodiscard]] auto empty() const noexcept -> bool { return size_ == 0; }
    [[nodiscard]] auto size() const noexcept -> std::size_t { return size_; }
    [[nodiscard]] auto capacity() const noexcept -> std::size_t { return buf_.size(); }
    [[nodiscard]] auto front() const noexcept -> std::size_t { return buf_[head_]; }
    [[nodiscard]] auto back() const noexcept -> std::size_t {
        return buf_[(head_ + size_ - 1) & mask_];
    }

    // `head_` is deliberately left where it is when the deque empties: the ring
    // is valid from any head position, so resetting it would be a branch per
    // pop for no benefit.
    void pop_front() noexcept {
        head_ = (head_ + 1) & mask_;
        --size_;
    }

    void pop_back() noexcept { --size_; }

    void push_back(std::size_t value) {
        if (size_ == buf_.size())
            grow_and_linearize();
        buf_[(head_ + size_) & mask_] = value;
        ++size_;
    }

   private:
    [[nodiscard]] static constexpr auto next_power_of_two(std::size_t n)
        -> std::optional<std::size_t> {
        constexpr auto max_power = std::size_t{1} << (std::numeric_limits<std::size_t>::digits - 1);
        if (n > max_power)
            return std::nullopt;
        return std::bit_ceil(n);
    }

    void grow_and_linearize() {
        const std::size_t old_cap = buf_.size();
        if (old_cap == 0) {
            buf_.resize(16);
            mask_ = buf_.size() - 1;
            return;
        }
        if (old_cap > (std::numeric_limits<std::size_t>::max() / 2)) {
            throw std::length_error("rolling_min/max deque capacity overflow");
        }
        const std::size_t new_cap = old_cap * 2;
        std::vector<std::size_t> next(new_cap);
        const std::size_t first_count = std::min(size_, old_cap - head_);
        std::copy_n(buf_.begin() + static_cast<std::ptrdiff_t>(head_), first_count, next.begin());
        std::copy_n(buf_.begin(), size_ - first_count,
                    next.begin() + static_cast<std::ptrdiff_t>(first_count));
        buf_ = std::move(next);
        head_ = 0;
        mask_ = buf_.size() - 1;
    }

    std::vector<std::size_t> buf_;
    std::size_t head_ = 0;
    std::size_t size_ = 0;
    std::size_t mask_ = 0;
};

/// Sliding-window quantile held in flat arrays: `lo` is a max-heap of the
/// values below the split, `hi` a min-heap of those above, and the answer is
/// read off the two roots.
///
/// The split is what the quantile chooses. Linear-interpolated quantiles want
/// two ADJACENT order statistics, ranks `floor(p*(n-1))` and one above it, so
/// sizing `lo` to exactly `floor(p*(n-1)) + 1` elements puts `max(lo)` and
/// `min(hi)` on precisely that pair — already at the roots, already O(1) to
/// read. The median is p = 0.5 of this, not a separate algorithm; kMedian
/// selects it as its own instantiation only so its two arithmetic expressions
/// stay bit-for-bit what they were, not because it works differently.
///
/// The point of the design is that the window is FIFO — values enter in row
/// order and leave in row order — so the departing element's location is
/// already known. `pos_` maps a FIFO slot to where that element currently sits,
/// making an eviction one lookup plus a sift, with no search and not even a
/// value argument.
///
/// This replaced a pair of std::multisets. Those cost on two counts: every
/// descent chased red-black nodes scattered across the allocator, and every
/// eviction searched by value for a position the window already knew. Both go
/// away here — a sift is index arithmetic over two contiguous arrays.
/// Measured 3.3x-4.4x faster across 60/600/6000-point windows on ~1M rows,
/// bit-identical output, and the absolutes land on R's Turlach implementation
/// (the same algorithm) rather than 4x behind it.
template <bool kMedian>
class SlidingQuantile {
   public:
    /// `p` is the quantile in [0, 1]; it is ignored when kMedian is set.
    ///
    /// `initial_capacity` is a hint, not a bound: the slot ring grows on demand
    /// like IndexRingDeque's. Pass the widest row span when it is known cheaply
    /// (a count window knows it) to skip the growth entirely, and 0 when it is
    /// not — a duration window cannot know how many rows will fall inside its
    /// span, and a streaming one cannot know even in principle. Sizing a count
    /// window, note that the caller pushes row i BEFORE trimming the trailing
    /// edge, so the structure transiently holds one more element than the
    /// window does; pass span + 1 to stay off the growth path.
    explicit SlidingQuantile(double p = 0.5, std::size_t initial_capacity = 0)
        : lo_(pos_, 0), hi_(pos_, 1), p_(p) {
        if (initial_capacity > 0)
            set_capacity(initial_capacity);
    }

    // Heap keeps a reference to this object's position table. Copying or
    // moving would leave those references bound to the source object.
    SlidingQuantile(const SlidingQuantile&) = delete;
    auto operator=(const SlidingQuantile&) -> SlidingQuantile& = delete;
    SlidingQuantile(SlidingQuantile&&) = delete;
    auto operator=(SlidingQuantile&&) -> SlidingQuantile& = delete;
    ~SlidingQuantile() = default;

    [[nodiscard]] auto empty() const noexcept -> bool { return lo_.empty() && hi_.empty(); }

    void push(double x) {
        // The ring holds exactly the live elements, so it is full precisely
        // when the halves account for every slot.
        if (lo_.size() + hi_.size() == cap_)
            grow();
        const std::uint32_t slot = tail_;
        tail_ = (tail_ + 1) & mask_;
        // Invariant (2), max(lo) <= min(hi), picks the half in O(1). With
        // rebalancing deferred (see rebalance), lo can be transiently empty
        // while hi is not, so an empty lo is not on its own a reason to take x
        // — it has to still sit below min(hi).
        if (!lo_.empty()) {
            if (x <= lo_.top())
                lo_.push(x, slot);
            else
                hi_.push(x, slot);
        } else if (!hi_.empty() && x > hi_.top()) {
            hi_.push(x, slot);
        } else {
            lo_.push(x, slot);
        }
    }

    /// Evict the oldest live value. Takes no value: FIFO order names the slot
    /// and pos_ locates it.
    void pop() {
        const std::uint32_t slot = head_;
        head_ = (head_ + 1) & mask_;
        const std::size_t p = pos_[slot];
        if ((p & 1U) == 0U)
            lo_.remove(p >> 1U);
        else
            hi_.remove(p >> 1U);
    }

    /// Restore the size balance between the halves. Call ONCE per output row,
    /// after that row's push and all its pops. push and pop each preserve
    /// invariant (2) on their own and the balance is only read by median(), so
    /// deferring is sound — and it cancels the moves a per-mutation rebalance
    /// would make and immediately undo when the push and the eviction land in
    /// the same half. The loops (rather than a single `if` each) are what the
    /// deferral costs: several pops can leave the halves more than one apart.
    void rebalance() {
        // Both loops move a root to the other heap, so invariant (2) survives:
        // max(lo) is the smallest thing hi can receive and min(hi) the largest
        // thing lo can. A general p can be far off centre (p = 0.99 leaves lo
        // holding almost everything), which costs nothing — both sides are
        // heaps, and neither cares how big it is relative to the other.
        const std::size_t want = target_lo(lo_.size() + hi_.size());
        while (lo_.size() > want) {
            hi_.push(lo_.top(), lo_.top_slot());
            lo_.remove(0);
        }
        while (lo_.size() < want) {
            lo_.push(hi_.top(), hi_.top_slot());
            hi_.remove(0);
        }
    }

    /// Only valid on a non-empty structure that has been rebalanced.
    [[nodiscard]] auto value() const noexcept -> double {
        if constexpr (kMedian) {
            return lo_.size() > hi_.size() ? lo_.top() : (lo_.top() + hi_.top()) / 2.0;
        } else {
            // rebalance() has put rank floor(p*(n-1)) at lo's root and the next
            // rank at hi's. A zero fraction wants only the lower of the two,
            // which is the p = 1 case as well — there `want` is the whole
            // window and hi is empty, so the test is load-bearing, not tidiness.
            const double frac = interp_frac(lo_.size() + hi_.size());
            if (frac == 0.0 || hi_.empty())
                return lo_.top();
            // Equal neighbours may be infinite, with no difference between them.
            if (lo_.top() == hi_.top())
                return lo_.top();
            return lo_.top() + (frac * (hi_.top() - lo_.top()));
        }
    }

   private:
    /// One half. kMin picks a min-heap (the upper half) or a max-heap (the
    /// lower half); `bit` is what this heap stores in pos_'s low bit to
    /// identify itself, the rest of the word being the element's array index.
    template <bool kMin>
    class Heap {
       public:
        Heap(std::vector<std::size_t>& pos, std::size_t bit) : pos_(pos), bit_(bit) {}

        void reserve(std::size_t n) {
            val_.reserve(n);
            slot_.reserve(n);
        }
        [[nodiscard]] auto size() const noexcept -> std::size_t { return val_.size(); }
        [[nodiscard]] auto empty() const noexcept -> bool { return val_.empty(); }
        [[nodiscard]] auto top() const noexcept -> double { return val_[0]; }
        [[nodiscard]] auto top_slot() const noexcept -> std::uint32_t { return slot_[0]; }

        void push(double x, std::uint32_t slot) {
            val_.push_back(x);
            slot_.push_back(slot);
            sift_up(val_.size() - 1);
        }

        /// Remove the element at `i`. The last element takes its place and then
        /// sifts to wherever it belongs — which can be either direction, hence
        /// both calls; at most one of them moves anything.
        void remove(std::size_t i) {
            const std::size_t last = val_.size() - 1;
            if (i != last) {
                val_[i] = val_[last];
                slot_[i] = slot_[last];
            }
            val_.pop_back();
            slot_.pop_back();
            if (i < val_.size()) {
                sift_down(i);
                sift_up(i);
            }
        }

        /// Renumber every slot this heap holds against a ring that has just
        /// been widened and rewound to head 0. A slot's new name is its FIFO
        /// distance from the old head, which the old mask recovers. Heap order
        /// is untouched — only the names of the slots change, so no sifting.
        void relinearize(std::uint32_t old_head, std::uint32_t old_mask) {
            for (std::size_t i = 0; i < slot_.size(); ++i) {
                const auto s = static_cast<std::uint32_t>((slot_[i] - old_head) & old_mask);
                slot_[i] = s;
                pos_[s] = (i << 1U) | bit_;
            }
        }

       private:
        /// "belongs closer to the root than".
        [[nodiscard]] static auto higher(double a, double b) noexcept -> bool {
            if constexpr (kMin) {
                return a < b;
            } else {
                return a > b;
            }
        }

        /// Write an element into slot `i` and keep its pos_ entry in step. The
        /// sifts move elements with this rather than swapping, so a descent of
        /// depth d costs d writes, not 3d.
        void place(std::size_t i, double v, std::uint32_t s) {
            val_[i] = v;
            slot_[i] = s;
            pos_[s] = (i << 1U) | bit_;
        }

        void sift_up(std::size_t i) {
            const double v = val_[i];
            const std::uint32_t s = slot_[i];
            while (i > 0) {
                const std::size_t p = (i - 1) / 2;
                if (!higher(v, val_[p]))
                    break;
                place(i, val_[p], slot_[p]);
                i = p;
            }
            place(i, v, s);
        }

        void sift_down(std::size_t i) {
            const std::size_t n = val_.size();
            const double v = val_[i];
            const std::uint32_t s = slot_[i];
            for (;;) {
                std::size_t c = (2 * i) + 1;
                if (c >= n)
                    break;
                if (c + 1 < n && higher(val_[c + 1], val_[c]))
                    ++c;
                if (!higher(val_[c], v))
                    break;
                place(i, val_[c], slot_[c]);
                i = c;
            }
            place(i, v, s);
        }

        std::vector<double> val_;
        std::vector<std::uint32_t> slot_;
        // Aliases the owning SlidingQuantile's slot table.
        // NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members)
        std::vector<std::size_t>& pos_;
        std::size_t bit_;
    };

    /// How many elements `lo` should hold for a window of `n`. The median's
    /// ceil(n/2) is what its two-sided `if` amounted to; the general form is
    /// rank floor(p*(n-1)) plus one, so that rank sits at lo's root.
    [[nodiscard]] auto target_lo(std::size_t n) const noexcept -> std::size_t {
        if constexpr (kMedian) {
            return (n + 1) / 2;
        } else {
            if (n == 0)
                return 0;
            return static_cast<std::size_t>(p_ * static_cast<double>(n - 1)) + 1;
        }
    }

    /// The weight on the upper of the two order statistics. Computed exactly as
    /// the sort-the-window implementation did, so results carry over unchanged.
    [[nodiscard]] auto interp_frac(std::size_t n) const noexcept -> double {
        const double idx = p_ * static_cast<double>(n - 1);
        return idx - static_cast<double>(static_cast<std::size_t>(idx));
    }

    /// Round up to a power of two so slot arithmetic is a mask rather than a
    /// compare-and-wrap. Only ever called on an empty structure.
    void set_capacity(std::size_t n) {
        constexpr std::size_t kMaxCap = std::size_t{1} << 31U;
        if (n > kMaxCap)
            throw std::length_error("rolling_median window capacity overflow");
        const std::size_t cap = std::bit_ceil(n);
        pos_.assign(cap, 0);
        cap_ = static_cast<std::uint32_t>(cap);
        mask_ = cap_ - 1;
        lo_.reserve(cap);
        hi_.reserve(cap);
    }

    /// Double the slot ring. The heaps themselves need nothing — they are
    /// vectors and grow on their own; it is only `pos_`, the slot index, that
    /// is sized. Widening it renames every live slot, so both halves get a
    /// renumbering pass: O(w) work per doubling, hence O(1) amortized per
    /// element, and it never runs at all for a window sized up front.
    void grow() {
        if (cap_ == 0) {
            set_capacity(16);
            return;
        }
        const std::uint32_t old_cap = cap_;
        const std::uint32_t old_head = head_;
        const std::uint32_t old_mask = mask_;
        if (old_cap > (std::uint32_t{1} << 30U))
            throw std::length_error("rolling_median window capacity overflow");
        const std::size_t new_cap = std::size_t{old_cap} * 2;
        pos_.assign(new_cap, 0);
        cap_ = static_cast<std::uint32_t>(new_cap);
        mask_ = cap_ - 1;
        lo_.reserve(new_cap);
        hi_.reserve(new_cap);
        lo_.relinearize(old_head, old_mask);
        hi_.relinearize(old_head, old_mask);
        // The ring was full, so the renumbered slots are exactly [0, old_cap)
        // and the new free space sits above them — no wrap to account for.
        head_ = 0;
        tail_ = old_cap;
    }

    std::vector<std::size_t> pos_;  // FIFO slot -> (heap index << 1) | heap bit
    Heap<false> lo_;                // lower half, max-heap: root is max(lo)
    Heap<true> hi_;                 // upper half, min-heap: root is min(hi)
    std::uint32_t cap_ = 0;         // slot ring size, a power of two
    std::uint32_t mask_ = 0;        // cap_ - 1
    std::uint32_t head_ = 0;        // slot of the oldest live value
    std::uint32_t tail_ = 0;        // next free slot
    double p_;                      // quantile in [0, 1]
};

using SlidingMedian = SlidingQuantile<true>;

/// Compensated running sum over a sliding window, for kernels that need the
/// window's mean but compute their centered moments from the raw values.
///
/// Carrying the higher moments across rows instead is the obvious idea and it
/// does not work: the removal step of an incremental m3/m4 cancels
/// catastrophically. Measured against a long-double reference, incremental
/// kurtosis was 47% wrong on a plain random walk at w=8 and had no correct
/// digits at all on prices around 1e9, where this is 6.1e-05. The moments have
/// to be recomputed per row; only the SUM is safe to carry.
///
/// Neumaier rather than a bare double because a bare running sum drifts over a
/// long run — enough to cost an order of magnitude of accuracy — while the
/// compensation is a few flops per row and makes the mean BETTER than summing
/// the window afresh, which is what the two-pass form used to do.
class WindowSum {
   public:
    void add(double x) {
        accumulate(x);
        ++n_;
    }
    void remove(double y) {
        accumulate(-y);
        --n_;
    }
    [[nodiscard]] auto count() const noexcept -> std::size_t { return n_; }
    [[nodiscard]] auto mean() const noexcept -> double {
        return (sum_ + comp_) / static_cast<double>(n_);
    }

   private:
    void accumulate(double x) {
        const double t = sum_ + x;
        comp_ += (std::fabs(sum_) >= std::fabs(x)) ? ((sum_ - t) + x) : ((x - t) + sum_);
        sum_ = t;
    }
    double sum_ = 0.0;
    double comp_ = 0.0;
    std::size_t n_ = 0;
};

}  // namespace

// Compute a rolling aggregate column over a time-indexed window.
// The table must be a TimeFrame (time_index set, sorted ascending).
//
// Null/NaN semantics (three states per input element, matching polars/Arrow):
//   • NULL    (validity=false): a missing observation — skipped entirely; its
//     payload is undefined and never read. A window of only nulls yields null.
//   • NaN     (validity=true, value is NaN): a present-but-undefined value —
//     propagated, so any window overlapping it yields NaN. NaNs are tracked in a
//     separate counter rather than fed into the running accumulator, because a
//     later subtraction cannot undo a NaN (NaN−NaN=NaN) — so a NaN poisons only
//     the windows it actually overlaps and clears once it ages out.
//   • finite: fed into the accumulator as usual.
// When no input element is null the result carries no validity bitmap (nullopt)
// and the numbers are bit-identical to the null-unaware path.
auto rolling_window_spec(const ir::CallExpr& call, std::optional<ir::Duration> block_default)
    -> std::expected<WindowSpec, std::string> {
    // Lowering attaches the per-call window as a sentinel named arg (mirroring
    // rep's __array_len): __window_n for a row count, __window_ns for a duration
    // already normalised to nanoseconds. A per-call window overrides the block.
    for (const auto& na : call.named_args) {
        const bool is_n = na.name == "__window_n";
        const bool is_ns = na.name == "__window_ns";
        if (!is_n && !is_ns)
            continue;
        const auto* lit = na.value ? std::get_if<ir::Literal>(&na.value->node) : nullptr;
        const auto* iv = lit ? std::get_if<std::int64_t>(&lit->value) : nullptr;
        if (iv == nullptr) {
            return std::unexpected(call.callee + ": malformed window argument");
        }
        if (is_n) {
            if (*iv <= 0)
                return std::unexpected(call.callee + ": count window must be a positive integer");
            return WindowSpec{CountWindow{*iv}};
        }
        return WindowSpec{ir::Duration{*iv}};
    }
    if (block_default.has_value())
        return WindowSpec{*block_default};
    return std::unexpected(
        call.callee + ": requires a window clause or an explicit window argument, e.g. " +
        call.callee + "(col, 20) for 20 rows or " + call.callee + "(col, 5s) for a time window");
}

auto window_bound_column(const Table& table, ir::Duration duration, bool aligned, bool want_end)
    -> std::expected<ComputedColumn, std::string> {
    const char* fn = want_end ? "window_end" : "window_start";
    if (!table.time_index().has_value()) {
        return std::unexpected(std::string(fn) + ": requires a TimeFrame");
    }
    const std::int64_t dur = duration.count();
    if (dur == 0) {
        return std::unexpected(std::string(fn) + ": window duration must be positive");
    }
    const std::size_t rows = table.rows();
    const auto* tcv = table.find(*table.time_index());

    // Nominal bound of the window containing time `t`. aligned: the bounds of its
    // bucket. trailing: start = t - duration, end = t (the row's own timestamp).
    const auto bounds_of = [&](std::int64_t width, std::int64_t ticks_per_day) {
        return [=, grid = TimeGrid(width, ticks_per_day)](std::int64_t t) -> std::int64_t {
            if (aligned) {
                return want_end ? grid.end(t) : grid.start(t);
            }
            if (want_end) {
                return t;
            }
            return is_calendar_width(width) ? trailing_month_edge(t, width, ticks_per_day)
                                            : t - width;
        };
    };

    if (const auto* ts = std::get_if<Column<Timestamp>>(tcv)) {
        Column<Timestamp> out;
        out.set_meta(ts->meta());  // a bound is an instant in the index's zone
        out.resize(rows);
        const auto bound = bounds_of(dur, kTimestampTicksPerDay);
        for (std::size_t i = 0; i < rows; ++i) {
            out[i] = Timestamp{bound((*ts)[i].nanos)};
        }
        return ComputedColumn{.column = std::move(out), .validity = std::nullopt};
    }
    if (const auto* dt = std::get_if<Column<Date>>(tcv)) {
        // Date time index: the duration is expressed in days.
        const std::int64_t dur_days = width_in_ticks(dur, kDateTicksPerDay);
        if (dur_days == 0) {
            return std::unexpected(std::string(fn) +
                                   ": duration must be at least one day for a Date time index");
        }
        Column<Date> out;
        out.resize(rows);
        const auto bound = bounds_of(dur_days, kDateTicksPerDay);
        for (std::size_t i = 0; i < rows; ++i) {
            out[i] = Date{static_cast<std::int32_t>(bound((*dt)[i].days))};
        }
        return ComputedColumn{.column = std::move(out), .validity = std::nullopt};
    }
    return std::unexpected(std::string(fn) + ": time index must be a Timestamp or Date column");
}

// A null-free Float64 time window can skip NaN bookkeeping after a contiguous
// precheck. Preserve the native accumulator's add-before-remove order.
template <bool Mean>
bool clean_trailing_total(const double* values, const std::int64_t* times, std::size_t rows,
                          std::int64_t duration, double* output) {
    if (std::any_of(values, values + rows, [](double x) { return std::isnan(x); }))
        return false;
    double total = 0.0;
    std::size_t first = 0;
    for (std::size_t i = 0; i < rows; ++i) {
        total += values[i];
        while (first < i && RollingBounds::trailing_expired(times[first], times[i], duration))
            total -= values[first++];
        if constexpr (Mean)
            output[i] = total / static_cast<double>(i - first + 1);
        else
            output[i] = total;
    }
    return true;
}

auto rolling_bounds(const ir::CallExpr& call, const Table& table, WindowSpec spec, bool aligned)
    -> std::expected<RollingBounds, std::string> {
    const std::size_t rows = table.rows();

    // A count window spans the last `count_n` rows and needs no time index.
    // A duration window spans (t - dur, t] and requires a TimeFrame.
    const bool is_count = std::holds_alternative<CountWindow>(spec);
    RollingBounds bounds;
    bounds.count = is_count ? static_cast<std::size_t>(std::get<CountWindow>(spec).n) : 0;

    // Duration-window setup — skipped entirely for count windows. Maps the time
    // column to a contiguous int64 array and expresses the duration in the same
    // unit. Timestamp: nanoseconds (layout-compatible with int64, no copy).
    // Date: days (int32, widened into a temporary buffer).
    const ColumnValue* time_col_ptr = nullptr;
    ir::Duration duration{0};
    std::int64_t ticks_per_day = kTimestampTicksPerDay;
    if (!is_count) {
        if (!table.time_index().has_value()) {
            return std::unexpected(call.callee +
                                   ": duration window requires a TimeFrame — use a count window "
                                   "(e.g. " +
                                   call.callee + "(col, 20)) or as_timeframe()");
        }
        duration = std::get<ir::Duration>(spec);
        time_col_ptr = &*table.find(*table.time_index());
        if (const auto* ts_col = std::get_if<Column<Timestamp>>(time_col_ptr)) {
            // Timestamp is {int64_t nanos} — pointer-cast avoids an 8 MB copy.
            static_assert(sizeof(Timestamp) == sizeof(std::int64_t) &&
                          alignof(Timestamp) == alignof(std::int64_t));
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
            bounds.timestamps = reinterpret_cast<const std::int64_t*>(ts_col->data());
            bounds.duration = duration.count();
        } else {
            const auto& date_col = std::get<Column<Date>>(*time_col_ptr);
            bounds.days.resize(rows);
            for (std::size_t i = 0; i < rows; ++i)
                bounds.days[i] = date_col[i].days;
            ticks_per_day = kDateTicksPerDay;
            bounds.duration = width_in_ticks(duration.count(), ticks_per_day);
        }
    }

    if (!is_count && bounds.duration == 0) {
        return std::unexpected(call.callee + ": duration must span at least one time index unit");
    }
    if (is_count) {
        return bounds;
    }
    bounds.aligned = aligned;
    bounds.grid = TimeGrid(bounds.duration, ticks_per_day);
    if (is_calendar_width(bounds.duration)) {
        const std::int64_t* times = bounds.times();
        bounds.month_edges.resize(rows);
        if (aligned) {
            std::int64_t begin = 0;
            std::int64_t end = 0;
            for (std::size_t i = 0; i < rows; ++i) {
                if (times[i] < begin || times[i] >= end) {
                    begin = bounds.grid.start(times[i]);
                    end = bounds.grid.end(times[i]);
                }
                // The start of a bucket belongs to it, so the last tick before is out.
                bounds.month_edges[i] =
                    std::max(begin, std::numeric_limits<std::int64_t>::min() + 1) - 1;
            }
        } else {
            TrailingMonths months(bounds.duration, ticks_per_day);
            for (std::size_t i = 0; i < rows; ++i) {
                bounds.month_edges[i] = months.edge(times[i]);
            }
        }
    }
    return bounds;
}

namespace {

/// The error for a duration window over rows that are not in time order, or
/// nullopt. The kernels move both ends of the window forward only, so they would
/// read a later row into an earlier row's window and miss one that belongs there.
/// A TimeFrame may be in such an order: `order { symbol, ts }` keeps its index.
auto rows_out_of_time_order(const ir::CallExpr& call, const Table& table, const std::int64_t* times)
    -> std::optional<std::string> {
    const auto& index = table.time_index();
    if (!index.has_value()) {
        return std::nullopt;
    }
    const std::string& name = *index;
    if (table.properties().satisfies({{.name = name, .ascending = true}})) {
        return std::nullopt;
    }
    const auto* const end = times + table.rows();
    const auto* const later = std::adjacent_find(times, end, std::greater<>{});
    if (later == end) {
        return std::nullopt;
    }
    const auto row = static_cast<std::size_t>(later - times);
    // The keys sorted on before the time index, when the table still knows them.
    std::string before;
    std::size_t keys_before = 0;
    bool index_is_key = false;
    if (const auto& ordering = table.ordering(); ordering.has_value()) {
        for (const auto& key : *ordering) {
            if (key.name == name) {
                index_is_key = key.ascending;
                break;
            }
            before.append(keys_before == 0 ? "" : ", ").append(key.name);
            ++keys_before;
        }
    }
    std::string hint = "add `by` with the keys the rows are sorted on before '" + name + "'";
    if (index_is_key && keys_before > 0) {
        const std::string by = keys_before == 1 ? before : "{ " + before + " }";
        hint = "the rows are in time order only within each " + before + "; add `by " + by + "`";
    }
    return call.callee + ": a duration window needs its rows in time order, and row " +
           std::to_string(row + 1) + " is earlier in '" + name + "' than row " +
           std::to_string(row) + "\n  hint: " + hint + ", or `order " + name + "` first";
}

/// `rolling_cov`, `rolling_corr` and `rolling_beta`, over the rows of each
/// window where both columns are present. `expired(lo, i)`: row `lo` has left
/// the window of row `i`.
///
/// Rows are never subtracted out of the moments. What that leaves behind makes
/// a window where a column is constant look as if it varied a little, and its
/// correlation, which is null, some number. Instead a window is two parts:
/// `suffix[lo]`, the moments of rows [lo, middle) for every `lo` at once, and
/// `tail`, those of [middle, i]. When the window leaves the first part, the
/// rows of the second become it. Each row is added twice, whatever the width.
template <typename Expired>
auto rolling_pair(const ir::CallExpr& call, const Table& table, const Expired& expired)
    -> std::expected<ComputedColumn, std::string> {
    if (call.args.size() != 2) {
        return std::unexpected(call.callee + ": expected two columns");
    }
    std::array<const ColumnEntry*, 2> sides{};
    for (std::size_t s = 0; s < sides.size(); ++s) {
        const auto* ref = ir::as_column_ref(*call.args[s]);
        if (ref == nullptr) {
            return std::unexpected(call.callee + ": argument must be a column name");
        }
        sides[s] = table.find_entry(ref->name);
        if (sides[s] == nullptr) {
            return std::unexpected(call.callee + ": unknown column '" + ref->name + "'");
        }
    }
    auto* const answer = call.callee == "rolling_cov"    ? &co_moment_cov
                         : call.callee == "rolling_corr" ? &co_moment_corr
                                                         : &co_moment_beta;
    const auto present = [&](std::size_t row) {
        return std::ranges::all_of(sides, [row](const ColumnEntry* side) {
            return !side->validity.has_value() || (*side->validity)[row];
        });
    };
    const bool has_nulls = std::ranges::any_of(
        sides, [](const ColumnEntry* side) { return side->validity.has_value(); });

    return std::visit(
        [&](const auto& x, const auto& y) -> std::expected<ComputedColumn, std::string> {
            using X = std::decay_t<decltype(x)>::value_type;
            using Y = std::decay_t<decltype(y)>::value_type;
            constexpr auto kNumeric = []<typename T>(std::type_identity<T>) {
                return std::is_same_v<T, std::int64_t> || std::is_same_v<T, double>;
            };
            if constexpr (!kNumeric(std::type_identity<X>{}) ||
                          !kNumeric(std::type_identity<Y>{})) {
                return std::unexpected(call.callee + ": columns must be numeric (Int or Float)");
            } else {
                const std::size_t rows = table.rows();
                const auto xs = value_reader(x);
                const auto ys = value_reader(y);
                const auto add = [&](CoMoment& moments, std::size_t row) {
                    if (!has_nulls || present(row)) {
                        co_moment_add(moments, static_cast<double>(xs[row]),
                                      static_cast<double>(ys[row]));
                    }
                };
                Column<double> result;
                result.resize_for_overwrite(rows);
                auto* out = result.data();
                std::optional<ValidityBitmap> validity;
                std::vector<CoMoment> suffix;  // suffix[k]: rows [middle - 1 - k, middle)
                std::size_t middle = 0;
                CoMoment tail;
                std::size_t lo = 0;
                for (std::size_t i = 0; i < rows; ++i) {
                    add(tail, i);
                    while (lo < i && expired(lo, i)) {
                        ++lo;
                    }
                    if (lo >= middle) {
                        suffix.clear();
                        CoMoment moments;
                        for (std::size_t row = i + 1; row-- > lo;) {
                            add(moments, row);
                            suffix.push_back(moments);
                        }
                        middle = i + 1;
                        tail = {};
                    }
                    CoMoment window = suffix[middle - 1 - lo];
                    co_moment_merge(window, tail);
                    const auto value = answer(window);
                    out[i] = value.value_or(0.0);
                    if (!value) {
                        if (!validity) {
                            validity.emplace(rows, true);
                        }
                        validity->set(i, false);
                    }
                }
                return ComputedColumn{.column = std::move(result),
                                      .validity = Nullness::fresh(std::move(validity))};
            }
        },
        *sides[0]->column, *sides[1]->column);
}

}  // namespace

// RESOLVED for `rolling_sum`, OPEN for `rolling_std` (2026-08-02).
//
// Both were ~20% slower than before Arrow buffer adoption with unchanged kernel
// source. The cause for sum was register allocation -- the running accumulator
// spilled to the stack inside the row loop -- driven by `Column<T>` growing an
// adopted-buffer mode (a12bf0f) and inflating this function. Instantiating the
// row loop per (window kind x has-nulls), giving it its own accumulator state
// instead of by-reference captures, and dropping the validity test and running
// count from the null-free case removed the spill: sum is now ~2x FASTER than
// pre-adoption, not merely recovered.
//
// `rolling_std` did NOT respond to the same treatment (neutral, still ~1.2x).
// Ruled out for it: register pressure (no spill dominates its profile), the
// division (no `vdivsd` in the top samples), and `sqrt`'s errno guard
// (replacing it changed nothing). Its profile concentrates on a `vucomisd`/`jb`
// pair in the output expression, which may be sampling skid -- the next step is
// a cycle-accurate profile, which this box cannot give (WSL2 has no hardware
// counters).
// NOLINTNEXTLINE(readability-function-size)
auto apply_rolling_func(const ir::CallExpr& call, const Table& table, WindowSpec spec, bool aligned)
    -> std::expected<ComputedColumn, std::string> {
    std::size_t rows = table.rows();

    auto bounds = rolling_bounds(call, table, spec, aligned);
    if (!bounds) {
        return std::unexpected(std::move(bounds.error()));
    }
    const auto count_n = bounds->count;
    const bool is_count = count_n != 0;
    if (!is_count) {
        if (auto error = rows_out_of_time_order(call, table, bounds->times())) {
            return std::unexpected(std::move(*error));
        }
    }
    const bool fixed_trailing = bounds->fixed_trailing();
    const auto* time_vals = bounds->times();
    const auto dur_val = bounds->duration;
    const auto should_drop = [&](std::size_t lo, std::size_t i) {
        return bounds->expired(lo, i, i - lo);
    };

    if (call.callee == "rolling_count") {
        Column<std::int64_t> result;
        result.resize_for_overwrite(rows);
        // Write through a hoisted pointer, not `result[i]`. The mutable
        // `operator[]` calls `detach_external()` on every element — a check the
        // optimizer cannot hoist out, because the call it guards may change the
        // very state it tests. Taking `data()` once pays that check once, and
        // is what the other rolling kernels already do.
        auto* result_values = result.data();
        std::size_t lo = 0;
        for (std::size_t i = 0; i < rows; ++i) {
            while (lo < i && should_drop(lo, i))
                ++lo;
            result_values[i] = static_cast<std::int64_t>(i - lo + 1);
        }
        return ComputedColumn{.column = std::move(result), .validity = std::nullopt};
    }

    if (ir::rolling_column_count(call.callee) == 2) {
        return rolling_pair(call, table, should_drop);
    }

    if (call.args.empty()) {
        return std::unexpected(call.callee + ": expected column argument");
    }
    const auto* col_ref = ir::as_column_ref(*call.args[0]);
    if (!col_ref) {
        return std::unexpected(call.callee + ": argument must be a column name");
    }
    const auto* src = table.find(col_ref->name);
    if (!src) {
        return std::unexpected(call.callee + ": unknown column '" + col_ref->name + "'");
    }
    // Source validity: nullptr means every element is valid (the common case).
    // valid_at(j) is false only for true NULLs — never read the value when false.
    const auto* src_entry = table.find_entry(col_ref->name);
    const ValidityBitmap* sv =
        (src_entry != nullptr && src_entry->validity.has_value()) ? &*src_entry->validity : nullptr;
    const auto* validity_bytes = sv == nullptr ? nullptr : sv->buffer_data();
    const std::size_t validity_offset = sv == nullptr ? 0 : sv->buffer_offset();
    auto valid_at = [validity_bytes, validity_offset](std::size_t j) noexcept -> bool {
        if (validity_bytes == nullptr) {
            return true;
        }
        const std::size_t bit = validity_offset + j;
        return ((validity_bytes[bit / 8] >> (bit % 8)) & 0x01U) != 0U;
    };

    if (call.callee == "rolling_mean") {
        return std::visit(
            [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
                using T = std::decay_t<decltype(col)>::value_type;
                if constexpr (!std::is_same_v<T, std::int64_t> && !std::is_same_v<T, double>) {
                    return std::unexpected("rolling_mean: column must be numeric (Int or Float)");
                } else {
                    const auto values = value_reader(col);
                    Column<double> result;
                    result.resize_for_overwrite(rows);
                    auto* result_values = result.data();
                    if (sv == nullptr) {
                        if constexpr (std::is_same_v<T, double>) {
                            if (fixed_trailing &&
                                clean_trailing_total<true>(values, time_vals, rows, dur_val,
                                                           result_values))
                                return ComputedColumn{.column = std::move(result),
                                                      .validity = std::nullopt};
                        }
                        double sum = 0.0;
                        std::size_t val_cnt = 0;
                        std::size_t nan_cnt = 0;
                        const auto add = [&](std::size_t j) {
                            const auto v = static_cast<double>(values[j]);
                            if (std::isnan(v)) {
                                ++nan_cnt;
                            } else {
                                sum += v;
                                ++val_cnt;
                            }
                        };
                        const auto drop = [&](std::size_t j) {
                            const auto v = static_cast<double>(values[j]);
                            if (std::isnan(v)) {
                                --nan_cnt;
                            } else {
                                sum -= v;
                                --val_cnt;
                            }
                        };
                        std::size_t lo = 0;
                        for (std::size_t i = 0; i < rows; ++i) {
                            add(i);
                            while (lo < i && should_drop(lo, i)) {
                                drop(lo);
                                ++lo;
                            }
                            result_values[i] = nan_cnt > 0
                                                   ? std::numeric_limits<double>::quiet_NaN()
                                                   : sum / static_cast<double>(val_cnt);
                        }
                        return ComputedColumn{.column = std::move(result),
                                              .validity = std::nullopt};
                    }

                    std::optional<ValidityBitmap> out_valid;  // built lazily on first null result
                    double sum = 0.0;
                    std::size_t val_cnt = 0;  // finite, non-null elements in the window
                    std::size_t nan_cnt = 0;  // valid-but-NaN elements in the window
                    const auto add = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;  // NULL: skip, payload undefined
                        const auto v = static_cast<double>(values[j]);
                        if (std::isnan(v)) {
                            ++nan_cnt;
                        } else {
                            sum += v;
                            ++val_cnt;
                        }
                    };
                    const auto drop = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;
                        const auto v = static_cast<double>(values[j]);
                        if (std::isnan(v)) {
                            --nan_cnt;
                        } else {
                            sum -= v;
                            --val_cnt;
                        }
                    };
                    std::size_t lo = 0;
                    for (std::size_t i = 0; i < rows; ++i) {
                        add(i);
                        while (lo < i && should_drop(lo, i)) {
                            drop(lo);
                            ++lo;
                        }
                        if (nan_cnt > 0) {
                            result_values[i] = std::numeric_limits<double>::quiet_NaN();
                        } else if (val_cnt > 0) {
                            result_values[i] = sum / static_cast<double>(val_cnt);
                        } else {
                            result_values[i] = 0.0;  // window of only nulls -> null
                            if (!out_valid)
                                out_valid.emplace(rows, true);
                            out_valid->set(i, false);
                        }
                    }
                    return ComputedColumn{.column = std::move(result),
                                          .validity = Nullness::fresh(std::move(out_valid))};
                }
            },
            *src);
    }

    if (call.callee == "rolling_sum") {
        return std::visit(
            [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
                using ColT = std::decay_t<decltype(col)>;
                using T = ColT::value_type;
                if constexpr (std::is_same_v<T, Decimal>) {
                    const DecimalType input_type = decimal_type_of(col);
                    const DecimalType result_type = decimal::sum_result_type(input_type);
                    Column<Decimal> result = make_decimal_column(result_type);
                    result.resize(rows);
                    Decimal* output = result.data();
                    const Decimal* values = col.data();
                    std::optional<ValidityBitmap> out_valid;
                    Int128 sum = 0;
                    std::size_t valid_count = 0;
                    std::size_t lo = 0;
                    for (std::size_t i = 0; i < rows; ++i) {
                        while (lo < i && should_drop(lo, i)) {
                            if (valid_at(lo)) {
                                Int128 next = 0;
                                if (!decimal::checked_sub(sum, values[lo].units, next)) {
                                    return std::unexpected(
                                        call.callee + ": decimal overflow: result does not fit " +
                                        decimal::type_name(result_type));
                                }
                                sum = next;
                                --valid_count;
                            }
                            ++lo;
                        }
                        if (valid_at(i)) {
                            Int128 next = 0;
                            if (!decimal::checked_add(sum, values[i].units, next) ||
                                !decimal::fits(next, result_type.precision)) {
                                return std::unexpected(call.callee +
                                                       ": decimal overflow: result "
                                                       "does not fit " +
                                                       decimal::type_name(result_type));
                            }
                            sum = next;
                            ++valid_count;
                        }
                        // A window of only nulls sums to 0 (SPEC §3).
                        output[i] = valid_count == 0 ? Decimal{} : Decimal{sum};
                    }
                    return ComputedColumn{.column = std::move(result),
                                          .validity = Nullness::fresh(std::move(out_valid))};
                } else if constexpr (!std::is_same_v<T, std::int64_t> &&
                                     !std::is_same_v<T, double>) {
                    return std::unexpected("rolling_sum: column must be numeric (Int or Float)");
                } else {
                    ColT result;
                    result.resize_for_overwrite(rows);
                    auto* result_values = result.data();
                    const auto col_values = value_reader(col);
                    std::optional<ValidityBitmap> out_valid;
                    // One instantiation per (window kind x has-nulls).
                    //
                    // The accumulator state lives INSIDE this function rather
                    // than being captured by reference from the enclosing
                    // scope, and the null-free instantiation drops both the
                    // validity test and the running `val_cnt`: with no nulls
                    // the window is never empty, so the count is not needed at
                    // all. Fewer values have to survive the row loop, which is
                    // what was spilling the running sum to the stack.
                    const auto run_rows = [&](auto drop_pred, auto has_nulls_tag) {
                        constexpr bool kHasNulls = decltype(has_nulls_tag)::value;
                        T sum{};
                        // NOLINTNEXTLINE(misc-const-correctness) // constexpr lint bug
                        std::size_t val_cnt = 0;  // non-null, non-NaN in window
                        std::size_t nan_cnt = 0;  // valid-but-NaN (Float only)
                        std::size_t lo = 0;
                        for (std::size_t i = 0; i < rows; ++i) {
                            if (!kHasNulls || valid_at(i)) {
                                const T v = col_values[i];
                                // NOLINTNEXTLINE(misc-const-correctness) // constexpr lint bug
                                bool is_nan = false;
                                if constexpr (std::is_floating_point_v<T>) {
                                    is_nan = std::isnan(v);
                                }
                                if (is_nan) {
                                    ++nan_cnt;
                                } else {
                                    sum += v;
                                    if constexpr (kHasNulls) {
                                        ++val_cnt;
                                    }
                                }
                            }
                            while (lo < i && drop_pred(lo, i)) {
                                if (!kHasNulls || valid_at(lo)) {
                                    const T w = col_values[lo];
                                    // NOLINTNEXTLINE(misc-const-correctness) // constexpr lint bug
                                    bool is_nan = false;
                                    if constexpr (std::is_floating_point_v<T>) {
                                        is_nan = std::isnan(w);
                                    }
                                    if (is_nan) {
                                        --nan_cnt;
                                    } else {
                                        sum -= w;
                                        if constexpr (kHasNulls) {
                                            --val_cnt;
                                        }
                                    }
                                }
                                ++lo;
                            }
                            if (nan_cnt > 0) {
                                // Only reachable for Float columns (Int has no
                                // NaN) -- but every arm must still write, since
                                // the output is resized without initialisation.
                                if constexpr (std::is_floating_point_v<T>) {
                                    result_values[i] = std::numeric_limits<T>::quiet_NaN();
                                } else {
                                    result_values[i] = T{};
                                }
                            } else if constexpr (!kHasNulls) {
                                // `lo <= i` always, so the window holds at least
                                // row i: there is no empty-window case here.
                                result_values[i] = sum;
                            } else {
                                // A window of only nulls sums to 0 (SPEC §3);
                                // `T{}`, not `sum`, so float residue from
                                // values that left the window is dropped.
                                result_values[i] = val_cnt > 0 ? sum : T{};
                            }
                        }
                    };
                    // The window kind is resolved here too, rather than calling
                    // the general `should_drop`, which branches on
                    // the kind of window and keeps their captures live.
                    const bool has_nulls = sv != nullptr;
                    if (fixed_trailing) {
                        const std::int64_t dur = dur_val;
                        const std::int64_t* times = time_vals;
                        const auto pred = [times, dur](std::size_t l, std::size_t r) {
                            return RollingBounds::trailing_expired(times[l], times[r], dur);
                        };
                        if constexpr (std::is_same_v<T, double>) {
                            if (!has_nulls && clean_trailing_total<false>(col_values, times, rows,
                                                                          dur, result_values))
                                return ComputedColumn{.column = std::move(result),
                                                      .validity = std::nullopt};
                        }
                        if (has_nulls) {
                            run_rows(pred, std::true_type{});
                        } else {
                            run_rows(pred, std::false_type{});
                        }
                    } else if (has_nulls) {
                        run_rows(should_drop, std::true_type{});
                    } else {
                        run_rows(should_drop, std::false_type{});
                    }
                    return ComputedColumn{std::move(result), Nullness::fresh(std::move(out_valid))};
                }
            },
            *src);
    }

    if (call.callee == "rolling_median") {
        return std::visit(
            [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
                using T = std::decay_t<decltype(col)>::value_type;
                if constexpr (!std::is_same_v<T, std::int64_t> && !std::is_same_v<T, double>) {
                    return std::unexpected("rolling_median: column must be numeric (Int or Float)");
                } else {
                    // Sliding-window median in flat heaps — O(n log w).
                    // See SlidingMedian for the structure and why it is not a
                    // pair of ordered trees.
                    //
                    // A count window knows its widest span, so it can size the
                    // structure once and never grow (plus one: row i is pushed
                    // before the trailing edge is trimmed). A duration window
                    // does not — how many rows land inside the span is a
                    // property of the data — so it starts empty and grows,
                    // which costs O(1) amortized per row and, unlike measuring
                    // the span first, asks nothing of rows not yet seen.
                    SlidingMedian med(0.5, is_count ? std::min(count_n, rows) + 1 : 0);

                    Column<double> result;
                    result.resize_for_overwrite(rows);
                    auto* result_values = result.data();
                    const auto col_values = value_reader(col);
                    std::optional<ValidityBitmap> out_valid;
                    std::size_t nan_cnt = 0;  // valid-but-NaN values in window
                    // Only finite, non-null values enter the heaps; NULLs are
                    // skipped and NaNs counted (NaN can't participate in an ordered
                    // structure and would corrupt the median). add and drop skip
                    // the same rows, so the values that do enter still leave in
                    // the order they arrived — which is what lets pop() work
                    // without being told what it is evicting.
                    const auto add = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;
                        const auto v = static_cast<double>(col_values[j]);
                        if (std::isnan(v))
                            ++nan_cnt;
                        else
                            med.push(v);
                    };
                    const auto drop = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;
                        const auto v = static_cast<double>(col_values[j]);
                        if (std::isnan(v))
                            --nan_cnt;
                        else
                            med.pop();
                    };
                    std::size_t lo_ptr = 0;
                    for (std::size_t i = 0; i < rows; ++i) {
                        add(i);
                        while (lo_ptr < i && should_drop(lo_ptr, i)) {
                            drop(lo_ptr);
                            ++lo_ptr;
                        }
                        med.rebalance();  // once per row, after every mutation
                        if (nan_cnt > 0) {
                            result_values[i] = std::numeric_limits<double>::quiet_NaN();
                        } else if (med.empty()) {
                            result_values[i] = 0.0;  // window of only nulls -> null
                            if (!out_valid)
                                out_valid.emplace(rows, true);
                            out_valid->set(i, false);
                        } else {
                            result_values[i] = med.value();
                        }
                    }
                    return ComputedColumn{.column = std::move(result),
                                          .validity = Nullness::fresh(std::move(out_valid))};
                }
            },
            *src);
    }

    if (call.callee == "rolling_std") {
        return std::visit(
            [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
                using T = std::decay_t<decltype(col)>::value_type;
                if constexpr (!std::is_same_v<T, std::int64_t> && !std::is_same_v<T, double>) {
                    return std::unexpected("rolling_std: column must be numeric (Int or Float)");
                } else {
                    // O(n) sliding window. The TimeFrame is sorted ascending, so
                    // `lo` is monotonic: each row is added once on the right and
                    // dropped once on the left. We maintain running (mean, m2)
                    // with Welford add and its exact inverse for removal. Only
                    // finite, non-null values enter Welford; NULLs are skipped and
                    // NaNs counted separately (a NaN can't be inverse-Welford'd out,
                    // so keeping it out of the recurrence lets it clear on exit).
                    Column<double> result;
                    result.resize_for_overwrite(rows);
                    auto* result_values = result.data();
                    const auto col_values = value_reader(col);
                    std::optional<ValidityBitmap> out_valid;
                    // Specialised per (window kind x has-nulls), as in
                    // `rolling_sum`. Welford carries two doubles across the row
                    // loop, so keeping the validity test and its two captures
                    // out of the null-free instantiation matters more here, not
                    // less.
                    const auto run_rows = [&](auto drop_pred, auto has_nulls_tag) {
                        constexpr bool kHasNulls = decltype(has_nulls_tag)::value;
                        double mean = 0.0;
                        double m2 = 0.0;
                        std::size_t cnt = 0;      // finite, non-null in window
                        std::size_t nan_cnt = 0;  // valid-but-NaN in window
                        std::size_t lo = 0;
                        for (std::size_t i = 0; i < rows; ++i) {
                            if (!kHasNulls || valid_at(i)) {
                                const auto x = static_cast<double>(col_values[i]);
                                if (std::isnan(x)) {
                                    ++nan_cnt;
                                } else {
                                    ++cnt;
                                    const double delta = x - mean;
                                    mean += delta / static_cast<double>(cnt);
                                    m2 += delta * (x - mean);
                                }
                            }
                            while (lo < i && drop_pred(lo, i)) {
                                if (!kHasNulls || valid_at(lo)) {
                                    const auto y = static_cast<double>(col_values[lo]);
                                    if (std::isnan(y)) {
                                        --nan_cnt;
                                    } else {
                                        const double mean_old = mean;
                                        --cnt;
                                        mean =
                                            cnt == 0
                                                ? 0.0
                                                : (((static_cast<double>(cnt) + 1.0) * mean_old) -
                                                   y) /
                                                      static_cast<double>(cnt);
                                        m2 -= (y - mean_old) * (y - mean);
                                    }
                                }
                                ++lo;
                            }
                            if (nan_cnt > 0) {
                                result_values[i] = std::numeric_limits<double>::quiet_NaN();
                            } else if (cnt < 2) {
                                // Fewer than two values: no sample standard
                                // deviation, so null (as `std`), not 0.0.
                                result_values[i] = 0.0;
                                if (!out_valid) {
                                    out_valid.emplace(rows, true);
                                }
                                out_valid->set(i, false);
                            } else {
                                // Clamp away tiny negative m2 from floating-point drift.
                                result_values[i] =
                                    std::sqrt(std::max(0.0, m2) / static_cast<double>(cnt - 1));
                            }
                        }
                    };
                    const bool has_nulls = sv != nullptr;
                    if (fixed_trailing) {
                        const std::int64_t dur = dur_val;
                        const std::int64_t* times = time_vals;
                        const auto pred = [times, dur](std::size_t l, std::size_t r) {
                            return RollingBounds::trailing_expired(times[l], times[r], dur);
                        };
                        if (has_nulls) {
                            run_rows(pred, std::true_type{});
                        } else {
                            run_rows(pred, std::false_type{});
                        }
                    } else if (has_nulls) {
                        run_rows(should_drop, std::true_type{});
                    } else {
                        run_rows(should_drop, std::false_type{});
                    }
                    return ComputedColumn{.column = std::move(result),
                                          .validity = Nullness::fresh(std::move(out_valid))};
                }
            },
            *src);
    }

    if (call.callee == "rolling_ewma") {
        // Parse alpha from the second argument (a numeric literal).
        double alpha = 0.0;
        if (call.args.size() < 2) {
            return std::unexpected(
                "rolling_ewma: expected two arguments: rolling_ewma(col, alpha)");
        }
        if (const auto* lit = std::get_if<ir::Literal>(&call.args[1]->node)) {
            if (const auto* dv = std::get_if<double>(&lit->value)) {
                alpha = *dv;
            } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                alpha = static_cast<double>(*iv);
            } else {
                return std::unexpected("rolling_ewma: alpha must be a numeric literal");
            }
        } else {
            return std::unexpected("rolling_ewma: alpha must be a numeric literal");
        }
        return std::visit(
            [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
                using T = std::decay_t<decltype(col)>::value_type;
                if constexpr (!std::is_same_v<T, std::int64_t> && !std::is_same_v<T, double>) {
                    return std::unexpected("rolling_ewma: column must be numeric (Int or Float)");
                } else {
                    // O(n) sliding window. The TimeFrame is sorted ascending, so
                    // `lo` is monotonic: each row enters once on the right and is
                    // dropped once on the left. The windowed EWMA restarts at each
                    // window's first element (the seed), which expands to
                    //   result_values[i] = alpha*R_i + (1-alpha)*beta^(i-lo)*col_values[lo]
                    // with R_i = sum_{j=lo..i} beta^(i-j)*col_values[j], maintained as
                    //   add right:  R = beta*R + col_values[i]
                    //   drop left:  R -= beta^(i-lo)*col_values[lo]
                    // reproducing the from-scratch O(n*w) recurrence in one pass.
                    // beta_pow caches beta^k (k bounded by the window width).
                    const double beta = 1.0 - alpha;
                    const auto col_values = value_reader(col);
                    const auto val = [&](std::size_t j) -> double {
                        return valid_at(j) ? static_cast<double>(col_values[j]) : 0.0;
                    };
                    Column<double> result;
                    result.resize_for_overwrite(rows);
                    auto* result_values = result.data();
                    std::vector<double> beta_pow{1.0};  // beta_pow[k] == beta^k
                    beta_pow.reserve(64);
                    const auto bpow = [&](std::size_t k) -> double {
                        while (beta_pow.size() <= k)
                            beta_pow.push_back(beta_pow.back() * beta);
                        return beta_pow[k];
                    };
                    const bool has_nan = [&] {
                        if constexpr (std::is_same_v<T, double>) {
                            if (sv == nullptr && rows > 0) {
#ifdef __AVX2__
                                std::size_t i = 0;
                                for (; i + 4 <= rows; i += 4) {
                                    const __m256d block = _mm256_loadu_pd(col_values + i);
                                    const __m256d unordered =
                                        _mm256_cmp_pd(block, block, _CMP_UNORD_Q);
                                    if (_mm256_movemask_pd(unordered) != 0) {
                                        return true;
                                    }
                                }
                                for (; i < rows; ++i) {
                                    if (std::isnan(col_values[i])) {
                                        return true;
                                    }
                                }
                                return false;
#else
                                return std::any_of(col_values, col_values + rows,
                                                   [](double value) { return std::isnan(value); });
#endif
                            }
                        }
                        return false;
                    }();
                    if (sv != nullptr || has_nan) {
                        // Apply the same recurrence in non-null observation
                        // coordinates. Null rows still define window bounds,
                        // but neither decay R nor advance the weight exponent.
                        // All cursors move forward, retaining O(n) work.
                        std::optional<ValidityBitmap> out_valid;
                        double r = 0.0;
                        std::size_t lo = 0;
                        std::size_t seed = 0;
                        std::size_t count = 0;
                        std::size_t nan_count = 0;
                        for (std::size_t i = 0; i < rows; ++i) {
                            if (valid_at(i)) {
                                const auto value = static_cast<double>(col_values[i]);
                                const bool is_nan = std::isnan(value);
                                // A NaN advances observation weights, but its
                                // payload must not poison the removable sum.
                                r = (beta * r) + (is_nan ? 0.0 : value);
                                nan_count += is_nan ? 1 : 0;
                                ++count;
                            }
                            while (lo < i && should_drop(lo, i)) {
                                if (valid_at(lo)) {
                                    const auto value = static_cast<double>(col_values[lo]);
                                    if (std::isnan(value))
                                        --nan_count;
                                    else
                                        r -= bpow(count - 1) * value;
                                    --count;
                                }
                                ++lo;
                            }
                            if (count == 0) {
                                r = 0.0;
                                result_values[i] = 0.0;  // null payload
                                if (!out_valid)
                                    out_valid.emplace(rows, true);
                                out_valid->set(i, false);
                                continue;
                            }
                            if (nan_count > 0) {
                                result_values[i] = std::numeric_limits<double>::quiet_NaN();
                                continue;
                            }
                            seed = std::max(seed, lo);
                            while (!valid_at(seed))
                                ++seed;
                            const auto first = static_cast<double>(col_values[seed]);
                            if (count == 1)
                                r = first;  // discard subtraction error on restart
                            result_values[i] = (alpha * r) + (beta * bpow(count - 1) * first);
                        }
                        return ComputedColumn{.column = std::move(result),
                                              .validity = Nullness::fresh(std::move(out_valid))};
                    }
                    double r = 0.0;
                    std::size_t lo = 0;
                    for (std::size_t i = 0; i < rows; ++i) {
                        r = (beta * r) + val(i);  // add col_values[i] at weight 1
                        while (lo < i && should_drop(lo, i)) {
                            r -= bpow(i - lo) * val(lo);
                            ++lo;
                        }
                        result_values[i] = (alpha * r) + ((1.0 - alpha) * bpow(i - lo) * val(lo));
                    }
                    return ComputedColumn{.column = std::move(result), .validity = std::nullopt};
                }
            },
            *src);
    }

    if (call.callee == "rolling_quantile") {
        // Parse p from the second argument (a numeric literal).
        double p = 0.5;
        if (call.args.size() < 2) {
            return std::unexpected(
                "rolling_quantile: expected two arguments: rolling_quantile(col, p)");
        }
        if (const auto* lit = std::get_if<ir::Literal>(&call.args[1]->node)) {
            if (const auto* dv = std::get_if<double>(&lit->value)) {
                p = *dv;
            } else if (const auto* iv = std::get_if<std::int64_t>(&lit->value)) {
                p = static_cast<double>(*iv);
            } else {
                return std::unexpected("rolling_quantile: p must be a numeric literal");
            }
        } else {
            return std::unexpected("rolling_quantile: p must be a numeric literal");
        }
        // Written as a negated range so NaN is rejected too. This is a new
        // error: the sort-the-window version computed an index from p without
        // checking it, so p > 1 read off the end of the window buffer and p < 0
        // wrapped the unsigned cast. Both were out-of-bounds reads, silent
        // whenever the memory happened to be mapped.
        // NOLINTNEXTLINE(readability-simplify-boolean-expr) — DeMorgan admits NaN.
        if (!(p >= 0.0 && p <= 1.0)) {
            return std::unexpected("rolling_quantile: p must be between 0 and 1");
        }
        return std::visit(
            [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
                using T = std::decay_t<decltype(col)>::value_type;
                if constexpr (!std::is_same_v<T, std::int64_t> && !std::is_same_v<T, double>) {
                    return std::unexpected(
                        "rolling_quantile: column must be numeric (Int or Float)");
                } else {
                    // The same flat heaps rolling_median uses, split at p
                    // instead of at the middle: rebalance() leaves rank
                    // floor(p*(n-1)) at lo's root and the next rank at hi's, so
                    // the interpolation reads two roots rather than sorting the
                    // window. O(n log w) instead of O(n*w log w), and it drops
                    // the per-row re-collection of the whole window with it.
                    SlidingQuantile<false> q(p, is_count ? std::min(count_n, rows) + 1 : 0);

                    Column<double> result;
                    result.resize_for_overwrite(rows);
                    auto* result_values = result.data();
                    const auto col_values = value_reader(col);
                    std::optional<ValidityBitmap> out_valid;
                    std::size_t nan_cnt = 0;  // valid-but-NaN values in window
                    // As in rolling_median: only finite, non-null values enter
                    // the heaps, and add/drop skip the same rows so what does
                    // enter still leaves in arrival order.
                    const auto add = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;
                        const auto v = static_cast<double>(col_values[j]);
                        if (std::isnan(v))
                            ++nan_cnt;
                        else
                            q.push(v);
                    };
                    const auto drop = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;
                        const auto v = static_cast<double>(col_values[j]);
                        if (std::isnan(v))
                            --nan_cnt;
                        else
                            q.pop();
                    };
                    std::size_t lo_ptr = 0;
                    for (std::size_t i = 0; i < rows; ++i) {
                        add(i);
                        while (lo_ptr < i && should_drop(lo_ptr, i)) {
                            drop(lo_ptr);
                            ++lo_ptr;
                        }
                        q.rebalance();  // once per row, after every mutation
                        if (nan_cnt > 0) {
                            result_values[i] = std::numeric_limits<double>::quiet_NaN();
                        } else if (q.empty()) {
                            result_values[i] = 0.0;  // window of only nulls -> null
                            if (!out_valid)
                                out_valid.emplace(rows, true);
                            out_valid->set(i, false);
                        } else {
                            result_values[i] = q.value();
                        }
                    }
                    return ComputedColumn{.column = std::move(result),
                                          .validity = Nullness::fresh(std::move(out_valid))};
                }
            },
            *src);
    }

    if (call.callee == "rolling_skew") {
        return std::visit(
            [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
                using T = std::decay_t<decltype(col)>::value_type;
                if constexpr (!std::is_same_v<T, std::int64_t> && !std::is_same_v<T, double>) {
                    return std::unexpected("rolling_skew: column must be numeric (Int or Float)");
                } else {
                    Column<double> result;
                    result.resize_for_overwrite(rows);
                    auto* result_values = result.data();
                    const auto col_values = value_reader(col);
                    std::optional<ValidityBitmap> out_valid;
                    // The mean comes from a running sum (O(1) per row); the
                    // centered moments are still computed from the raw values,
                    // because carrying m2/m3 across rows does not survive the
                    // removal step. See WindowSum. This drops one of the two
                    // passes over the window and the per-row re-collection into
                    // a temporary with it.
                    WindowSum ws;
                    std::size_t nan_cnt = 0;
                    std::size_t lo_ptr = 0;
                    const auto add = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;
                        const auto v = static_cast<double>(col_values[j]);
                        if (std::isnan(v))
                            ++nan_cnt;
                        else
                            ws.add(v);
                    };
                    const auto drop = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;
                        const auto v = static_cast<double>(col_values[j]);
                        if (std::isnan(v))
                            --nan_cnt;
                        else
                            ws.remove(v);
                    };
                    for (std::size_t i = 0; i < rows; ++i) {
                        add(i);
                        while (lo_ptr < i && should_drop(lo_ptr, i)) {
                            drop(lo_ptr);
                            ++lo_ptr;
                        }
                        if (nan_cnt > 0) {
                            result_values[i] = std::numeric_limits<double>::quiet_NaN();
                            continue;
                        }
                        const std::size_t n = ws.count();
                        if (n == 0) {
                            result_values[i] = 0.0;  // window of only nulls -> null
                            if (!out_valid)
                                out_valid.emplace(rows, true);
                            out_valid->set(i, false);
                            continue;
                        }
                        if (n < 3) {
                            result_values[i] = 0.0;
                            continue;
                        }
                        const double mean = ws.mean();
                        double m2 = 0.0;
                        double m3 = 0.0;
                        for (std::size_t j = lo_ptr; j <= i; ++j) {
                            if (!valid_at(j))
                                continue;
                            const double d = static_cast<double>(col_values[j]) - mean;
                            m2 += d * d;
                            m3 += d * d * d;
                        }
                        if (m2 == 0.0) {
                            result_values[i] = 0.0;
                        } else {
                            const auto dn = static_cast<double>(n);
                            result_values[i] =
                                (dn * std::sqrt(dn - 1.0) / (dn - 2.0)) * (m3 / std::pow(m2, 1.5));
                        }
                    }
                    return ComputedColumn{.column = std::move(result),
                                          .validity = Nullness::fresh(std::move(out_valid))};
                }
            },
            *src);
    }

    if (call.callee == "rolling_kurtosis") {
        return std::visit(
            [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
                using T = std::decay_t<decltype(col)>::value_type;
                if constexpr (!std::is_same_v<T, std::int64_t> && !std::is_same_v<T, double>) {
                    return std::unexpected(
                        "rolling_kurtosis: column must be numeric (Int or Float)");
                } else {
                    Column<double> result;
                    result.resize_for_overwrite(rows);
                    auto* result_values = result.data();
                    const auto col_values = value_reader(col);
                    std::optional<ValidityBitmap> out_valid;
                    // As rolling_skew: running mean, moments recomputed per row.
                    // Kurtosis is the one that punishes an incremental m4 hardest
                    // — the excess form subtracts 3(n-1) from a quantity that is
                    // very nearly 3(n-1) for near-normal data, so any error in
                    // m4/m2^2 is amplified by that cancellation.
                    WindowSum ws;
                    std::size_t nan_cnt = 0;
                    std::size_t lo_ptr = 0;
                    const auto add = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;
                        const auto v = static_cast<double>(col_values[j]);
                        if (std::isnan(v))
                            ++nan_cnt;
                        else
                            ws.add(v);
                    };
                    const auto drop = [&](std::size_t j) {
                        if (!valid_at(j))
                            return;
                        const auto v = static_cast<double>(col_values[j]);
                        if (std::isnan(v))
                            --nan_cnt;
                        else
                            ws.remove(v);
                    };
                    for (std::size_t i = 0; i < rows; ++i) {
                        add(i);
                        while (lo_ptr < i && should_drop(lo_ptr, i)) {
                            drop(lo_ptr);
                            ++lo_ptr;
                        }
                        if (nan_cnt > 0) {
                            result_values[i] = std::numeric_limits<double>::quiet_NaN();
                            continue;
                        }
                        const std::size_t n = ws.count();
                        if (n == 0) {
                            result_values[i] = 0.0;  // window of only nulls -> null
                            if (!out_valid)
                                out_valid.emplace(rows, true);
                            out_valid->set(i, false);
                            continue;
                        }
                        if (n < 4) {
                            result_values[i] = 0.0;
                            continue;
                        }
                        const double mean = ws.mean();
                        double m2 = 0.0;
                        double m4 = 0.0;
                        for (std::size_t j = lo_ptr; j <= i; ++j) {
                            if (!valid_at(j))
                                continue;
                            const double d = static_cast<double>(col_values[j]) - mean;
                            const double d2 = d * d;
                            m2 += d2;
                            m4 += d2 * d2;
                        }
                        if (m2 == 0.0) {
                            result_values[i] = 0.0;
                        } else {
                            const auto dn = static_cast<double>(n);
                            // Fisher excess kurtosis (unbiased, matches scipy/pandas):
                            result_values[i] =
                                (dn - 1.0) / ((dn - 2.0) * (dn - 3.0)) *
                                (((dn + 1.0) * dn * m4 / (m2 * m2)) - (3.0 * (dn - 1.0)));
                        }
                    }
                    return ComputedColumn{.column = std::move(result),
                                          .validity = Nullness::fresh(std::move(out_valid))};
                }
            },
            *src);
    }

    // rolling_first / rolling_last — the value at the window's leading edge
    // (win_lo, the first in-window row) or trailing edge (i, the current row).
    // Null-ness of the picked row carries through. Works for any non-categorical
    // column type (OHLC's open/close are the motivating case).
    if (call.callee == "rolling_first" || call.callee == "rolling_last") {
        const bool is_last = call.callee == "rolling_last";
        return std::visit(
            [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
                using ColT = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                    return std::unexpected(call.callee + ": categorical columns are not supported");
                } else {
                    ColT result;
                    result.set_meta(col.meta());  // a Decimal's scale, a Timestamp's zone
                    std::optional<ValidityBitmap> out_valid;
                    if constexpr (!std::is_same_v<ColT, Column<std::string>>) {
                        result.resize(rows);
                    }
                    std::size_t lo = 0;
                    for (std::size_t i = 0; i < rows; ++i) {
                        while (lo < i && should_drop(lo, i))
                            ++lo;
                        const std::size_t pick = is_last ? i : lo;
                        if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                            result.push_back(col[pick]);
                        } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                            result.set(i, col[pick]);
                        } else {
                            result[i] = col[pick];
                        }
                        if (!valid_at(pick)) {
                            if (!out_valid) {
                                out_valid.emplace(rows, true);
                            }
                            out_valid->set(i, false);
                        }
                    }
                    return ComputedColumn{std::move(result), Nullness::fresh(std::move(out_valid))};
                }
            },
            *src);
    }

    // rolling_min / rolling_max — monotonic deque, O(n) amortised.
    const bool is_min = call.callee == "rolling_min";
    return std::visit(
        [&](const auto& col) -> std::expected<ComputedColumn, std::string> {
            using ColT = std::decay_t<decltype(col)>;
            if constexpr (std::is_same_v<ColT, Column<Categorical>> ||
                          std::is_same_v<ColT, Column<std::string>>) {
                return std::unexpected(call.callee + ": string columns not supported");
            } else {
                using T = ColT::value_type;
                ColT result;
                result.set_meta(col.meta());  // a Decimal's scale, a Timestamp's zone
                // Unlike the other rolling kernels this one also instantiates for
                // Date/Timestamp/bool, which have no uninitialised resize.
                if constexpr (requires { result.resize_for_overwrite(rows); }) {
                    result.resize_for_overwrite(rows);
                } else {
                    result.resize(rows);
                }
                std::optional<ValidityBitmap> out_valid;
                // Unlike the other rolling kernels this one also instantiates
                // for `Column<bool>`, which is bit-packed and has no dense
                // `data()`. The numeric instantiations still get the hoisted
                // pointer; bool keeps the per-element path it has to use.
                // Only dense-column instantiations assign through this pointer.
                // NOLINTNEXTLINE(misc-const-correctness)
                T* result_values = nullptr;
                if constexpr (is_dense_column_v<ColT>) {
                    result_values = result.data();
                }
                const auto set_at = [&](std::size_t idx, T value) {
                    if constexpr (is_dense_column_v<ColT>) {
                        result_values[idx] = value;
                    } else {
                        result[idx] = value;
                    }
                };
                // Array-backed monotonic deque of candidate-extremum row indices.
                // It reuses expired front slots, so memory tracks the live window
                // width instead of total input rows.
                try {
                    // `count_n + 1`, not `count_n`: row `i` is pushed BEFORE the
                    // window is trimmed below, so the deque transiently holds
                    // the previous window's candidates plus one. Reserving only
                    // the window width guarantees one reallocation on a
                    // power-of-two width, and is the bound an unchecked push
                    // would silently overrun — see the regression test.
                    IndexRingDeque dq(is_count ? std::min(count_n, rows) + 1 : 0);
                    std::size_t nan_cnt = 0;  // valid-but-NaN elements currently in window
                    std::size_t lo = 0;
                    for (std::size_t i = 0; i < rows; ++i) {
                        if (valid_at(i)) {
                            // Mutated below inside the `if constexpr (is_floating_point_v<T>)`
                            // branch; the checker misses mutations that only occur there.
                            // NOLINTNEXTLINE(misc-const-correctness)
                            bool is_nan_i = false;
                            if constexpr (std::is_floating_point_v<T>) {
                                is_nan_i = std::isnan(col[i]);
                            }
                            if (is_nan_i) {
                                ++nan_cnt;
                            } else {
                                while (!dq.empty() && (is_min ? (col[dq.back()] >= col[i])
                                                              : (col[dq.back()] <= col[i])))
                                    dq.pop_back();
                                dq.push_back(i);
                            }
                        }
                        while (lo < i && should_drop(lo, i)) {
                            if (valid_at(lo)) {
                                if constexpr (std::is_floating_point_v<T>) {
                                    if (std::isnan(col[lo]))
                                        --nan_cnt;
                                }
                            }
                            if (!dq.empty() && dq.front() == lo)
                                dq.pop_front();
                            ++lo;
                        }
                        if (nan_cnt > 0) {
                            // See rolling_sum: unreachable for Int, but the arm
                            // must write since the output is resized without
                            // initialisation.
                            if constexpr (std::is_floating_point_v<T>) {
                                set_at(i, std::numeric_limits<T>::quiet_NaN());
                            } else {
                                set_at(i, T{});
                            }
                        } else if (!dq.empty()) {
                            set_at(i, col[dq.front()]);
                        } else {
                            set_at(i, T{});  // window of only nulls -> null
                            if (!out_valid)
                                out_valid.emplace(rows, true);
                            out_valid->set(i, false);
                        }
                    }
                } catch (const std::length_error& e) {
                    return std::unexpected(std::string(e.what()));
                }
                return ComputedColumn{std::move(result), Nullness::fresh(std::move(out_valid))};
            }
        },
        *src);
}

/// Start of the `dur_ns` bucket containing `nanos`, cut on LOCAL boundaries in
/// `zone`.
///
/// A day is not 86400 seconds everywhere: the two DST days are 23 and 25 hours
/// long, and several zones sit at :30 or :45 offsets, so even an hourly grid
/// differs from the UTC one. Bucketing on the UTC grid over zoned data
/// therefore answers a different question than the one asked -- for nycflights13
/// it moves 11% of departures into a different calendar day.
///
/// Converting the local boundary back uses `choose::earliest`, which resolves
/// the case where local midnight does not exist (Brazil used to start DST at
/// midnight, so the day began at 01:00) to the transition instant -- the moment
/// the day actually started.
///
/// The caches are `thread_local` rather than captured state because the
/// resample paths are threaded. Offsets change twice a year and consecutive
/// rows share a bucket, so both hit on nearly every row of sorted input.
#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
[[nodiscard]] auto zoned_bucket_start(const std::chrono::time_zone* zone, std::int64_t nanos,
                                      const TimeGrid& grid) -> std::int64_t {
    thread_local const std::chrono::time_zone* cached_zone = nullptr;
    thread_local std::int64_t cached_begin = 0;
    thread_local std::int64_t cached_end = 0;
    thread_local std::int64_t cached_offset = 0;

    if (zone != cached_zone || nanos < cached_begin || nanos >= cached_end) {
        const std::chrono::sys_time<std::chrono::nanoseconds> instant{
            std::chrono::nanoseconds{nanos}};
        const std::chrono::sys_info info = zone->get_info(instant);
        cached_zone = zone;
        cached_offset = std::chrono::duration_cast<std::chrono::nanoseconds>(info.offset).count();
        cached_begin = zone_change_nanos(info.begin);
        cached_end = zone_change_nanos(info.end);
    }

    const std::int64_t local = nanos + cached_offset;
    const std::chrono::local_time<std::chrono::nanoseconds> boundary{
        std::chrono::nanoseconds{grid.start(local)}};
    return zone->to_sys(boundary, std::chrono::choose::earliest).time_since_epoch().count();
}
#endif

namespace {

/// A resample's bucket grid: a zoned time index buckets on LOCAL boundaries;
/// an unzoned one is an instant with no wall clock attached, so it keeps the
/// UTC grid (SPEC 2.4).
struct BucketGrid {
#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
    const std::chrono::time_zone* zone = nullptr;
#else
    std::optional<std::string_view> zone;
#endif
    TimeGrid grid;

    /// The start of the bucket holding `nanos`.
    [[nodiscard]] auto start(std::int64_t nanos) const -> std::int64_t {
#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
        if (zone != nullptr) {
            return zoned_bucket_start(zone, nanos, grid);
        }
#else
        if (zone.has_value()) {
            return local_bucket_start(*zone, nanos, grid);
        }
#endif
        return grid.start(nanos);
    }
};

auto bucket_grid(const Column<Timestamp>& ts_col, const std::string& ts_name, std::int64_t dur_ns)
    -> std::expected<BucketGrid, std::string> {
    BucketGrid grid;
    grid.grid = TimeGrid(dur_ns, kTimestampTicksPerDay);
    if (const auto& zone_id = ts_col.meta().zone; zone_id.has_value()) {
        const std::string& name = zone_name(*zone_id);
        if (!is_known_zone(name)) {
            return std::unexpected("resample: unknown time zone '" + name + "' on time index '" +
                                   ts_name + "'");
        }
#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
        grid.zone = std::chrono::locate_zone(name);
#else
        grid.zone = name;
#endif
    }
    return grid;
}

}  // namespace

auto resample_table_impl(const Table& input, ir::Duration bucket_dur,
                         const std::vector<ir::ColumnRef>& extra_group_by,
                         const std::vector<ir::AggSpec>& aggregations, const ExecutionContext* exec)
    -> std::expected<Table, std::string> {
    if (!input.time_index().has_value())
        return std::unexpected("resample requires a TimeFrame — use as_timeframe() first");

    const std::string& ts_name = *input.time_index();
    const auto* ts_cv = input.find(ts_name);
    if (ts_cv == nullptr)
        return std::unexpected("resample: time index column '" + ts_name + "' not found");
    const auto* ts_col = std::get_if<Column<Timestamp>>(ts_cv);
    if (ts_col == nullptr)
        return std::unexpected("resample: time index must be a Timestamp column");

    const std::int64_t dur_ns = bucket_dur.count();
    if (dur_ns == 0)
        return std::unexpected("resample: duration must be positive");

    auto grid = bucket_grid(*ts_col, ts_name, dur_ns);
    if (!grid.has_value()) {
        return std::unexpected(std::move(grid.error()));
    }
    const auto& zone = grid->zone;

    const bool zoned =
#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
        zone != nullptr;
#else
        zone.has_value();
#endif

    const auto rows = input.rows();
    const auto bucket_of = [&](std::size_t i) -> std::int64_t {
        return grid->start((*ts_col)[i].nanos);
    };

    // Fast vectorised path: bucket-only grouping with simple numeric reducers
    // over non-null Int/Float columns. The time index is sorted, so each bucket
    // is a contiguous slice and per-bucket first/last/min/max/sum/mean/count
    // reduce with tight (auto-vectorising) loops — far cheaper than the generic
    // row-wise aggregate. Falls through for extra group-by, complex aggregates
    // (median/stddev/...), nullable inputs, or non-numeric columns.
    const auto simple_resample = [&] -> std::optional<std::expected<Table, std::string>> {
        if (!extra_group_by.empty() || rows == 0) {
            return std::nullopt;
        }
        for (const auto& agg : aggregations) {
            switch (agg.func) {
                case ir::AggFunc::Sum:
                case ir::AggFunc::SumOrNull:
                case ir::AggFunc::Mean:
                case ir::AggFunc::Min:
                case ir::AggFunc::Max:
                case ir::AggFunc::Count:
                case ir::AggFunc::First:
                case ir::AggFunc::Last:
                    break;
                default:
                    return std::nullopt;  // complex aggregate -> generic path
            }
            if (agg.func == ir::AggFunc::Count) {
                continue;
            }
            const auto* entry = input.find_entry(agg.column.name);
            if (entry == nullptr || entry->validity.has_value()) {
                return std::nullopt;  // missing or nullable -> generic path
            }
            const ColumnValue& cv = *entry->column;
            if (!std::holds_alternative<Column<std::int64_t>>(cv) &&
                !std::holds_alternative<Column<double>>(cv)) {
                return std::nullopt;  // non-numeric -> generic path
            }
        }

        // Fixed contiguous ranges, one per worker, run in parallel when there
        // are several; `body(range, begin, end)`.
        const std::size_t workers =
            exec != nullptr ? std::max<std::size_t>(1, group_barrier_worker_count(*exec, rows)) : 1;
        const auto for_blocks = [&](std::size_t n, const auto& body) {
            const std::size_t blocks = std::min(workers, std::max<std::size_t>(n, 1));
            const std::size_t grain = (n + blocks - 1) / blocks;
            if (blocks < 2) {
                body(std::size_t{0}, std::size_t{0}, n);
                return;
            }
            auto batch = process_worker_pool().submit(blocks, [&](std::size_t r) {
                const std::size_t begin = std::min(n, r * grain);
                body(r, begin, std::min(n, begin + grain));
            });
            batch.wait();
        };

        // Bucket boundaries: starts[g] is the first row of bucket g; the trailing
        // sentinel `rows` closes the last bucket. Each range starts from the
        // bucket of the row before it, and on the plain UTC grid a row still
        // inside the current bucket needs no division to say so.
        std::vector<std::vector<std::size_t>> range_starts(workers);
        std::vector<std::vector<std::int64_t>> range_bvals(workers);
        for_blocks(rows, [&](std::size_t r, std::size_t begin, std::size_t end) {
            if (begin >= end) {
                return;
            }
            auto& st = range_starts[r];
            auto& bv = range_bvals[r];
            const std::size_t before = begin == 0 ? 0 : begin - 1;
            std::int64_t cur = bucket_of(before);
            std::int64_t cur_end = zoned ? 0 : grid->grid.end((*ts_col)[before].nanos);
            if (begin == 0) {
                st.push_back(0);
                bv.push_back(cur);
            }
            for (std::size_t i = begin; i < end; ++i) {
                if (!zoned) {
                    const std::int64_t nanos = (*ts_col)[i].nanos;
                    if (nanos >= cur && nanos < cur_end) {
                        continue;
                    }
                }
                const std::int64_t b = bucket_of(i);
                if (b != cur) {
                    st.push_back(i);
                    bv.push_back(b);
                    cur = b;
                    cur_end = zoned ? 0 : grid->grid.end((*ts_col)[i].nanos);
                }
            }
        });
        std::vector<std::size_t> starts;
        std::vector<std::int64_t> bvals;
        for (std::size_t r = 0; r < workers; ++r) {
            starts.insert(starts.end(), range_starts[r].begin(), range_starts[r].end());
            bvals.insert(bvals.end(), range_bvals[r].begin(), range_bvals[r].end());
        }
        const std::size_t ng = bvals.size();
        starts.push_back(rows);

        Table out;
        Column<Timestamp> ts_out;
        ts_out.reserve(ng);
        for (const std::int64_t b : bvals)
            ts_out.push_back(Timestamp{b});
        // Bucket starts are instants in the same zone as the index they came from.
        ts_out.set_meta(ts_col->meta());
        out.add_column(ts_name, std::move(ts_out));

        // Every output is one value per bucket, so blocks of buckets reduce
        // independently into a presized column.
        for (const auto& agg : aggregations) {
            if (agg.func == ir::AggFunc::Count) {
                Column<std::int64_t> c;
                c.resize_for_overwrite(ng);
                std::int64_t* dst = c.data();
                for_blocks(ng, [&](std::size_t, std::size_t g0, std::size_t g1) {
                    for (std::size_t g = g0; g < g1; ++g)
                        dst[g] = static_cast<std::int64_t>(starts[g + 1] - starts[g]);
                });
                out.add_column(agg.alias, std::move(c));
                continue;
            }
            const ColumnValue& cv = *input.find_entry(agg.column.name)->column;
            std::visit(
                [&](const auto& src) {
                    using T = std::decay_t<decltype(src)>::value_type;
                    if constexpr (std::is_same_v<T, std::int64_t> || std::is_same_v<T, double>) {
                        const bool to_double = (agg.func == ir::AggFunc::Mean);
                        if (to_double) {
                            Column<double> c;
                            c.resize_for_overwrite(ng);
                            double* dst = c.data();
                            for_blocks(ng, [&](std::size_t, std::size_t g0, std::size_t g1) {
                                for (std::size_t g = g0; g < g1; ++g) {
                                    const std::size_t lo = starts[g];
                                    const std::size_t hi = starts[g + 1];
                                    double acc = 0.0;
                                    for (std::size_t j = lo; j < hi; ++j)
                                        acc += static_cast<double>(src[j]);
                                    dst[g] = acc / static_cast<double>(hi - lo);
                                }
                            });
                            out.add_column(agg.alias, std::move(c));
                        } else {
                            Column<T> c;
                            c.resize_for_overwrite(ng);
                            T* dst = c.data();
                            for_blocks(ng, [&](std::size_t, std::size_t g0, std::size_t g1) {
                                for (std::size_t g = g0; g < g1; ++g) {
                                    const std::size_t lo = starts[g];
                                    const std::size_t hi = starts[g + 1];
                                    T v = src[lo];
                                    switch (agg.func) {
                                        case ir::AggFunc::First:
                                            break;
                                        case ir::AggFunc::Last:
                                            v = src[hi - 1];
                                            break;
                                        case ir::AggFunc::Min:
                                            for (std::size_t j = lo + 1; j < hi; ++j)
                                                v = fold_min(v, src[j]);
                                            break;
                                        case ir::AggFunc::Max:
                                            for (std::size_t j = lo + 1; j < hi; ++j)
                                                v = fold_max(v, src[j]);
                                            break;
                                        case ir::AggFunc::Sum:
                                        case ir::AggFunc::SumOrNull: {
                                            T sum = T{};
                                            for (std::size_t j = lo; j < hi; ++j)
                                                sum += src[j];
                                            v = sum;
                                            break;
                                        }
                                        default:
                                            break;
                                    }
                                    dst[g] = v;
                                }
                            });
                            out.add_column(agg.alias, std::move(c));
                        }
                    }
                },
                cv);
        }
        // Resample establishes the time index, and its bars come out in time
        // order -- `time_frame` states both, so neither can be set without the
        // other.
        apply_table_properties(out, TableProperties::time_frame(ts_name));
        return std::expected<Table, std::string>{std::move(out)};
    };
    if (auto fast = simple_resample(); fast.has_value()) {
        return std::move(*fast);
    }

    // Grouped vectorised path: the same trick as `simple_resample`, extended to
    // ONE extra group key -- which is the shape every market-data resample has
    // (`by symbol`).
    //
    // The generic path below builds a 5M-element `_bucket` column, hashes every
    // row on the composite `(_bucket, symbol)`, and drives a `std::vector<
    // AggSlot>` whose element carries two ScalarValues and a std::vector<double>
    // for median -- allocated per group per aggregate whether or not the
    // aggregate is `max`. Measured at 5M rows / 100 symbols / ~100 ticks per
    // bar: 58.9ms, against 19.9ms for the ungrouped fast path on the same data,
    // with AggSlot move/copy/growth alone ~15% of profile.
    //
    // This exploits the two facts the generic path throws away:
    //   * the time index is sorted, so a bucket is a CONTIGUOUS row range -- no
    //     bucket column and no hashing of it; and
    //   * the group key has few distinct values, so a bucket's accumulators are
    //     a dense array indexed by a factorized code, not a hash table.
    //
    // NOTE this is density-sensitive in a way worth stating: it wins because a
    // bar holds many rows. On a degenerate feed (~1 row per bar) there is
    // nothing to vectorise over and this saves nothing -- see
    // benchmarking/window_ohlc/README.md on tick density.
    const auto grouped_simple_resample = [&] -> std::optional<std::expected<Table, std::string>> {
        // One key only. Multi-key is not the common shape and a composite code
        // would reintroduce exactly the per-row hashing this exists to avoid.
        if (extra_group_by.size() != 1 || rows == 0) {
            return std::nullopt;
        }
        const auto* key_entry = input.find_entry(extra_group_by[0].name);
        if (key_entry == nullptr || key_entry->validity.has_value()) {
            return std::nullopt;  // missing or nullable key -> generic path
        }
        for (const auto& agg : aggregations) {
            switch (agg.func) {
                case ir::AggFunc::Sum:
                case ir::AggFunc::SumOrNull:
                case ir::AggFunc::Mean:
                case ir::AggFunc::Min:
                case ir::AggFunc::Max:
                case ir::AggFunc::Count:
                case ir::AggFunc::First:
                case ir::AggFunc::Last:
                    break;
                default:
                    return std::nullopt;
            }
            if (agg.func == ir::AggFunc::Count) {
                continue;
            }
            const auto* entry = input.find_entry(agg.column.name);
            if (entry == nullptr || entry->validity.has_value()) {
                return std::nullopt;
            }
            const ColumnValue& cv = *entry->column;
            if (!std::holds_alternative<Column<std::int64_t>>(cv) &&
                !std::holds_alternative<Column<double>>(cv)) {
                return std::nullopt;
            }
        }

        // Factorize the key. A Categorical arrives pre-factorized; a string or
        // integer key costs one dictionary pass. Above `kMaxCodes` a dense
        // per-bucket accumulator array stops being cache-resident and hashing
        // is the right structure again -- that case is the standing
        // high-cardinality group-by gap, not this path's business.
        constexpr std::size_t kMaxCodes = 4096;
        std::vector<std::int32_t> codes(rows);
        std::size_t ncodes = 0;
        const ColumnValue& key_cv = *key_entry->column;
        std::vector<std::string> str_dict;   // for String reconstruction
        std::vector<std::int64_t> int_dict;  // for Int64 reconstruction
        const Column<Categorical>* cat = std::get_if<Column<Categorical>>(&key_cv);
        if (cat != nullptr) {
            ncodes = cat->dictionary_size();
            if (ncodes > kMaxCodes) {
                return std::nullopt;
            }
            for (std::size_t i = 0; i < rows; ++i) {
                codes[i] = cat->code_at(i);
            }
        } else if (const auto* s = std::get_if<Column<std::string>>(&key_cv)) {
            robin_hood::unordered_map<std::string, std::int32_t> idx;
            for (std::size_t i = 0; i < rows; ++i) {
                auto [it, inserted] = idx.emplace((*s)[i], static_cast<std::int32_t>(ncodes));
                if (inserted) {
                    str_dict.emplace_back((*s)[i]);  // string_view -> string: direct-init
                    if (++ncodes > kMaxCodes) {
                        return std::nullopt;
                    }
                }
                codes[i] = it->second;
            }
        } else if (const auto* n = std::get_if<Column<std::int64_t>>(&key_cv)) {
            robin_hood::unordered_map<std::int64_t, std::int32_t> idx;
            for (std::size_t i = 0; i < rows; ++i) {
                auto [it, inserted] = idx.emplace((*n)[i], static_cast<std::int32_t>(ncodes));
                if (inserted) {
                    int_dict.push_back((*n)[i]);
                    if (++ncodes > kMaxCodes) {
                        return std::nullopt;
                    }
                }
                codes[i] = it->second;
            }
        } else {
            return std::nullopt;  // key type this path cannot factorize
        }

        // Bucket boundaries: contiguous because the time index is sorted.
        std::vector<std::size_t> starts;
        std::vector<std::int64_t> bvals;
        starts.reserve(1024);
        bvals.reserve(1024);
        std::int64_t prev = 0;
        std::int64_t prev_end = 0;
        for (std::size_t i = 0; i < rows; ++i) {
            const std::int64_t nanos = (*ts_col)[i].nanos;
            if (nanos >= prev && nanos < prev_end) {
                continue;  // still inside the bucket of the row before
            }
            const std::int64_t b = bucket_of(i);
            if (i == 0 || b != prev) {
                starts.push_back(i);
                bvals.push_back(b);
                prev = b;
                prev_end = zoned ? b : grid->grid.end(nanos);
            }
        }
        const std::size_t nb = bvals.size();
        starts.push_back(rows);

        // One pass to lay out the output: which (bucket, code) pairs exist, in
        // (bucket asc, first appearance within the bucket) order, and which
        // output row each input row feeds. `first_row`/`last_row` make First
        // and Last pure gathers over the OUTPUT -- no pass over the input at
        // all -- which for an OHLC query removes two of the five scans.
        std::vector<std::uint32_t> row_out(rows);
        std::vector<std::int64_t> out_ts;
        std::vector<std::int32_t> out_code;
        std::vector<std::size_t> first_row;
        std::vector<std::size_t> last_row;
        std::vector<std::int64_t> out_count;
        std::vector<std::int32_t> slot_of(ncodes, -1);
        std::vector<std::int32_t> touched;
        touched.reserve(std::min<std::size_t>(ncodes, 256));
        for (std::size_t g = 0; g < nb; ++g) {
            const std::size_t lo = starts[g];
            const std::size_t hi = starts[g + 1];
            for (std::size_t i = lo; i < hi; ++i) {
                const std::int32_t c = codes[i];
                std::int32_t slot = slot_of[static_cast<std::size_t>(c)];
                if (slot < 0) {
                    slot = static_cast<std::int32_t>(out_ts.size());
                    slot_of[static_cast<std::size_t>(c)] = slot;
                    touched.push_back(c);
                    out_ts.push_back(bvals[g]);
                    out_code.push_back(c);
                    first_row.push_back(i);
                    last_row.push_back(i);
                    out_count.push_back(0);
                }
                row_out[i] = static_cast<std::uint32_t>(slot);
                last_row[static_cast<std::size_t>(slot)] = i;
                ++out_count[static_cast<std::size_t>(slot)];
            }
            for (const std::int32_t c : touched) {
                slot_of[static_cast<std::size_t>(c)] = -1;
            }
            touched.clear();
        }
        const std::size_t n_out = out_ts.size();

        Table out;
        Column<Timestamp> ts_out;
        ts_out.reserve(n_out);
        for (const std::int64_t b : out_ts) {
            ts_out.push_back(Timestamp{b});
        }
        // Bucket starts are instants in the same zone as the index they came from.
        ts_out.set_meta(ts_col->meta());
        out.add_column(ts_name, std::move(ts_out));

        // Rebuild the key column in its ORIGINAL type -- the generic path emits
        // the key as it found it, and a resample that silently changed a
        // Categorical into a String would be a schema change, not a speedup.
        if (cat != nullptr) {
            Column<Categorical>::codes_storage out_codes(out_code.begin(), out_code.end());
            out.add_column(extra_group_by[0].name, cat->with_codes(std::move(out_codes)));
        } else if (!str_dict.empty()) {
            Column<std::string> key_out;
            key_out.reserve(n_out);
            for (const std::int32_t c : out_code) {
                key_out.push_back(str_dict[static_cast<std::size_t>(c)]);
            }
            out.add_column(extra_group_by[0].name, std::move(key_out));
        } else {
            Column<std::int64_t> key_out;
            key_out.reserve(n_out);
            for (const std::int32_t c : out_code) {
                key_out.push_back(int_dict[static_cast<std::size_t>(c)]);
            }
            out.add_column(extra_group_by[0].name, std::move(key_out));
        }

        for (const auto& agg : aggregations) {
            if (agg.func == ir::AggFunc::Count) {
                Column<std::int64_t> c;
                c.reserve(n_out);
                for (const std::int64_t v : out_count) {
                    c.push_back(v);
                }
                out.add_column(agg.alias, std::move(c));
                continue;
            }
            const ColumnValue& cv = *input.find_entry(agg.column.name)->column;
            std::visit(
                [&](const auto& src) {
                    using T = std::decay_t<decltype(src)>::value_type;
                    if constexpr (std::is_same_v<T, std::int64_t> || std::is_same_v<T, double>) {
                        if (agg.func == ir::AggFunc::First || agg.func == ir::AggFunc::Last) {
                            const auto& pick =
                                agg.func == ir::AggFunc::First ? first_row : last_row;
                            Column<T> c;
                            c.reserve(n_out);
                            for (std::size_t o = 0; o < n_out; ++o) {
                                c.push_back(src[pick[o]]);
                            }
                            out.add_column(agg.alias, std::move(c));
                            return;
                        }
                        if (agg.func == ir::AggFunc::Mean) {
                            std::vector<double> acc(n_out, 0.0);
                            for (std::size_t i = 0; i < rows; ++i) {
                                acc[row_out[i]] += static_cast<double>(src[i]);
                            }
                            Column<double> c;
                            c.reserve(n_out);
                            for (std::size_t o = 0; o < n_out; ++o) {
                                c.push_back(acc[o] / static_cast<double>(out_count[o]));
                            }
                            out.add_column(agg.alias, std::move(c));
                            return;
                        }
                        // A floating-point extremum starts at NaN, "no number
                        // yet", so an all-NaN bucket stays NaN (float_extrema.hpp).
                        const T init =
                            agg.func != ir::AggFunc::Min && agg.func != ir::AggFunc::Max ? T{}
                            : std::is_floating_point_v<T>  ? std::numeric_limits<T>::quiet_NaN()
                            : agg.func == ir::AggFunc::Min ? std::numeric_limits<T>::max()
                                                           : std::numeric_limits<T>::lowest();
                        std::vector<T> acc(n_out, init);
                        switch (agg.func) {
                            case ir::AggFunc::Min:
                                for (std::size_t i = 0; i < rows; ++i) {
                                    T& a = acc[row_out[i]];
                                    a = fold_min(a, src[i]);
                                }
                                break;
                            case ir::AggFunc::Max:
                                for (std::size_t i = 0; i < rows; ++i) {
                                    T& a = acc[row_out[i]];
                                    a = fold_max(a, src[i]);
                                }
                                break;
                            default:  // Sum
                                for (std::size_t i = 0; i < rows; ++i) {
                                    acc[row_out[i]] += src[i];
                                }
                                break;
                        }
                        Column<T> c;
                        c.reserve(n_out);
                        for (std::size_t o = 0; o < n_out; ++o) {
                            c.push_back(acc[o]);
                        }
                        out.add_column(agg.alias, std::move(c));
                    }
                },
                cv);
        }
        // Resample establishes the time index, and its bars come out in time
        // order -- `time_frame` states both, so neither can be set without the
        // other.
        apply_table_properties(out, TableProperties::time_frame(ts_name));
        return std::expected<Table, std::string>{std::move(out)};
    };
    if (auto fast = grouped_simple_resample(); fast.has_value()) {
        return std::move(*fast);
    }

    // Build bucket column: each row's bucket start on the grid above.
    Column<std::int64_t> bucket_col;
    bucket_col.reserve(rows);
    std::int64_t bucket = 0;
    std::int64_t bucket_end = 0;
    for (std::size_t i = 0; i < rows; ++i) {
        const std::int64_t nanos = (*ts_col)[i].nanos;
        if (nanos < bucket || nanos >= bucket_end) {
            bucket = bucket_of(i);
            bucket_end = zoned ? bucket : grid->grid.end(nanos);
        }
        bucket_col.push_back(bucket);
    }

    // Clone input, add _bucket column
    Table temp = input;
    temp.add_column("_bucket", std::move(bucket_col));

    // Prepend _bucket to the group-by list
    std::vector<ir::ColumnRef> full_group_by;
    full_group_by.push_back(ir::ColumnRef{.name = "_bucket"});
    full_group_by.insert(full_group_by.end(), extra_group_by.begin(), extra_group_by.end());

    // Run standard aggregation
    auto result = aggregate_table(temp, full_group_by, aggregations);
    if (!result.has_value())
        return result;

    // Convert _bucket (int64) → Timestamp, rename to ts_name
    Table& out = result.value();
    const auto it = out.index.find("_bucket");
    if (it == out.index.end())
        return std::unexpected("resample: internal error — _bucket missing from output");
    const std::size_t pos = it->second;

    const auto& i64_col = std::get<Column<std::int64_t>>(*out.columns[pos].column);
    Column<Timestamp> ts_out;
    ts_out.reserve(i64_col.size());
    for (const auto v : i64_col)
        ts_out.push_back(Timestamp{v});
    // Bucket starts are instants in the same zone as the index they came from.
    ts_out.set_meta(ts_col->meta());

    out.rename_column(pos, ts_name);
    out.replace_column(pos, ColumnValue{std::move(ts_out)});
    apply_table_properties(out, TableProperties::time_frame(ts_name));

    return out;
}

/// Rule P5 for a resample: a poisoned row poisons its bucket's (and group's)
/// result of each aggregation that reads it, as `aggregate` does with the
/// bucket start as one more key. Poison reaches a resample only when the
/// plan's marks let it (otherwise it is collected before), so there is no
/// flag to check: a table with no poison costs one scan of its columns.
auto poison_resample_buckets(const Table& input, ir::Duration bucket_dur,
                             const std::vector<ir::ColumnRef>& extra_group_by,
                             const std::vector<ir::AggSpec>& aggregations, Table& output)
    -> std::expected<void, std::string> {
    const bool poisoned = std::ranges::any_of(
        input.columns, [](const ColumnEntry& entry) { return entry.validity.poisoned(); });
    if (!poisoned || !input.time_index().has_value()) {
        return {};
    }
    const std::string& ts_name = *input.time_index();
    const auto* ts_entry = input.find_entry(ts_name);
    const auto* ts_col =
        ts_entry != nullptr ? std::get_if<Column<Timestamp>>(ts_entry->column.get()) : nullptr;
    if (ts_col == nullptr) {
        return std::unexpected("resample: time index must be a Timestamp column");
    }
    if (auto panic = collect_poison(ts_entry->validity); panic.has_value()) {
        return std::unexpected(std::move(*panic));  // it decides the buckets
    }
    auto grid = bucket_grid(*ts_col, ts_name, bucket_dur.count());
    if (!grid.has_value()) {
        return std::unexpected(std::move(grid.error()));
    }
    // The input with its time index replaced by each row's bucket start: the
    // output's time index holds those, so it matches like a key.
    Column<Timestamp> starts;
    starts.reserve(ts_col->size());
    for (const Timestamp stamp : *ts_col) {
        starts.push_back(Timestamp{grid->start(stamp.nanos)});
    }
    starts.set_meta(ts_col->meta());
    std::optional<Column<Timestamp>> pending{std::move(starts)};
    Table keyed;
    for (const auto& entry : input.columns) {
        if (entry.name == ts_name && pending.has_value()) {
            keyed.add_column(ts_name, std::move(*pending));
            pending.reset();
        } else {
            keyed.add_column_shared(entry.name, entry.column, entry.validity);
        }
    }
    std::vector<ir::ColumnRef> keys;
    keys.push_back(ir::ColumnRef{.name = ts_name});
    keys.insert(keys.end(), extra_group_by.begin(), extra_group_by.end());
    return poison_aggregate_groups(keyed, keys, aggregations, output);
}

/// Public entry: run the resample, then tag the result with the grouping.
///
/// The tag lives here rather than inside the implementation because that
/// function has three separate table-returning exits (an ungrouped fast path, a
/// grouped fast path, and the generic aggregate). Tagging at each is one `return`
/// away from a silent gap -- which is exactly how the first attempt at this
/// missed the grouped fast path.
///
/// The kernels take each bucket's rows to be adjacent and the bars to come out in
/// time order, so rows clustered some other way (`order { symbol, ts }` keeps the
/// time index) are put in time order first.
auto resample_table(const Table& input, ir::Duration bucket_dur,
                    const std::vector<ir::ColumnRef>& extra_group_by,
                    const std::vector<ir::AggSpec>& aggregations, const ExecutionContext* exec)
    -> std::expected<Table, std::string> {
    if (const auto& index = input.time_index(); index.has_value()) {
        const std::vector<ir::OrderKey> by_time{{.name = *index, .ascending = true}};
        if (input.find(*index) != nullptr && !input.properties().satisfies(by_time)) {
            auto sorted = order_table(input, by_time, exec != nullptr ? *exec : ExecutionContext{});
            if (!sorted.has_value()) {
                return sorted;
            }
            // In time order now, so this goes no deeper.
            return resample_table(*sorted, bucket_dur, extra_group_by, aggregations, exec);
        }
    }
    auto result = resample_table_impl(input, bucket_dur, extra_group_by, aggregations, exec);
    if (!result.has_value()) {
        return result;
    }
    if (auto poisoned =
            poison_resample_buckets(input, bucket_dur, extra_group_by, aggregations, *result);
        !poisoned.has_value()) {
        return std::unexpected(std::move(poisoned.error()));
    }
    if (extra_group_by.empty()) {
        return result;
    }
    Table& out = result.value();
    // Record that `extra_group_by` partitions these rows. Unlike a grouped
    // window this output is time-major with the groups INTERLEAVED, so an
    // unpartitioned lag/lead downstream reads into another group on every row
    // rather than only at a run boundary -- the more destructive of the two
    // shapes, and the easier to reach by accident since resampling is usually
    // the first thing a pipeline does.
    //
    // Only claim it when two rows actually share a bucket timestamp. With a
    // single group the output is one row per bucket, nothing interleaves, and
    // an unpartitioned lead over it is correct.
    if (!out.time_index().has_value() || out.rows() < 2) {
        return result;
    }
    const auto* ts = out.find(*out.time_index());
    const auto* stamps = ts != nullptr ? std::get_if<Column<Timestamp>>(ts) : nullptr;
    if (stamps == nullptr) {
        return result;
    }
    for (std::size_t i = 1; i < stamps->size(); ++i) {
        if ((*stamps)[i].nanos == (*stamps)[i - 1].nanos) {
            std::vector<std::string> keys;
            keys.reserve(extra_group_by.size());
            for (const auto& key : extra_group_by) {
                keys.push_back(key.name);
            }
            out.set_properties(out.properties().with_grouping(std::move(keys)));
            break;
        }
    }
    return result;
}

}  // namespace ibex::runtime
