// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#pragma once

#include <ibex/ir/join_output.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <optional>
#include <robin_hood.h>
#include <string>
#include <utility>
#include <vector>

namespace ibex::runtime {

/// The most rows and bytes in one slice of a `PoisonJoinCursor`, and the most
/// bytes its indexes on known key components may take.
struct PoisonJoinLimits {
    std::size_t rows = 65536;
    std::size_t bytes = std::size_t{16} << 20U;
    std::size_t index_bytes = std::size_t{64} << 20U;
};

struct PoisonKeySplit;

/// The rows a join adds for its poisoned keys (SPEC.md 2.7, *Joins*), made a
/// slice at a time. With P_L and P_R the rows whose keys are poisoned on each
/// side, the ordinary kernel joins the rest (`split_poisoned_keys`); this adds
///   - each row of P_L with each clean row of R that agrees with it on its
///     known keys, given that row's key, may not exist; a left join also the
///     row unmatched, a semi join the row once if anything agrees, an anti
///     join the row always, each with its key poisoned and may not exist when
///     anything agrees;
///   - an inner join only: each clean row of L with each row of P_R that
///     agrees, the same way round;
///   - an inner join only: each pair from P_L x P_R that agrees where both
///     keys are known, may not exist and unplaced, a key poisoned on both
///     sides poisoned.
/// Rows are found by a scan of the other side per poisoned row, so memory is
/// one slice however many rows a poisoned key matches; time is O(P x N).
/// When poisoned rows of one side repeat a pattern of known key components
/// (the same keys known, at least two rows), the second builds an index of
/// the other side on those components, and each row after reads only the
/// rows whose hash matches, still in row order and still checked by the
/// scan's own comparison. An index takes at most `PoisonJoinLimits::
/// index_bytes` between them; past that, the scan. Agreement uses the
/// kernel's rules: a null key matches nothing.
class PoisonJoinCursor {
   public:
    /// The next slice, at most `limits.rows` rows and `limits.bytes` bytes (a
    /// single larger row is one slice); nullopt when none is left. A slice
    /// has the columns of the join's output (`ir::plan_join_output`), in its
    /// order, and no ordering claim.
    [[nodiscard]] auto next() -> std::expected<std::optional<Table>, std::string>;

    /// Rows produced so far, emitted or waiting for the next slice: what a
    /// test reads to see that rows nobody asked for were never made.
    [[nodiscard]] auto rows_generated() const noexcept -> std::size_t { return generated_; }

    /// Rows of the other side compared with a poisoned row so far: what a
    /// test reads to see that an index replaced the scan.
    [[nodiscard]] auto rows_tried() const noexcept -> std::size_t { return tried_; }

   private:
    friend auto split_poisoned_keys(const Table& left, const Table& right, ir::JoinKind kind,
                                    const std::vector<ir::JoinKey>& keys,
                                    const ir::JoinSuffixPolicy& suffix, PoisonJoinLimits limits)
        -> std::expected<std::optional<PoisonKeySplit>, std::string>;

    static constexpr std::size_t kNone = static_cast<std::size_t>(-1);

    /// One output row: its left and right input rows (`kNone`: no right row).
    struct Emission {
        std::size_t left = 0;
        std::size_t right = kNone;
        PanicSiteId site{};
        bool may_not_exist = false;
        bool unplaced = false;
    };
    /// A poisoned row being scanned, by side: which of its keys are known.
    struct Probe {
        std::vector<bool> known;
        bool known_null = false;  ///< a known key is null: it matches nothing
        PanicSiteId site{};       ///< its first poisoned key's
        /// The rows to try come from an index (`KnownKeyIndex::next`), not
        /// every row of the other side in turn.
        const std::vector<std::uint32_t>* chain = nullptr;
    };
    /// The rows of one side, by the hash of the key components a pattern
    /// knows: `first` holds each hash's lowest row, `next` each row's next
    /// with the same hash (`kEndOfChain` at the last). Rows that cannot agree
    /// with anything (poisoned, or null or NaN in such a component) are left
    /// out. Empty and not `usable` when it would exceed the budget.
    struct KnownKeyIndex {
        robin_hood::unordered_flat_map<std::uint64_t, std::uint32_t> first;
        std::vector<std::uint32_t> next;
        bool usable = false;
    };
    static constexpr std::uint32_t kEndOfChain = static_cast<std::uint32_t>(-1);
    enum class Phase : std::uint8_t { LeftPoisoned, RightPoisoned, Pairs, Done };

    /// Key `k`'s column on `side` (0 left, 1 right).
    [[nodiscard]] auto key(std::size_t side, std::size_t k) const -> const ColumnEntry&;
    [[nodiscard]] auto probe(std::size_t side, std::size_t row) const -> Probe;
    /// Whether poisoned row `row` of `side` (its `probe`) agrees with row
    /// `other` of the other side, whose own keys `other_known` says are known.
    [[nodiscard]] auto agrees(std::size_t side, std::size_t row, const Probe& probe,
                              std::size_t other, const std::vector<bool>& other_known) const
        -> bool;
    /// The pattern of `probe`'s known components an index can hash, one bit
    /// a key; 0 when none can.
    [[nodiscard]] auto pattern(const Probe& probe) const -> std::uint64_t;
    /// The hash of `row` of `side` over the components in `pattern`, or
    /// nullopt when one is null or NaN, which matches nothing.
    [[nodiscard]] auto pattern_hash(std::size_t side, std::size_t row, std::uint64_t pattern) const
        -> std::optional<std::uint64_t>;
    /// Point `probe` (row `row` of `side`) at its candidates when an index
    /// applies, and set `inner_` to the first row to try.
    void start_probe(std::size_t side, std::size_t row, Probe& probe);
    [[nodiscard]] auto build_index(std::size_t side, std::uint64_t pattern) -> KnownKeyIndex;
    [[nodiscard]] auto advance() -> std::optional<Emission>;
    [[nodiscard]] auto row_bytes(const Emission& emission) const -> std::size_t;
    [[nodiscard]] auto gather(const std::vector<Emission>& rows) const -> Table;

    Table left_;
    Table right_;
    ir::JoinKind kind_ = ir::JoinKind::Inner;
    std::vector<ir::JoinOutputColumn> output_;
    /// Per output column: its key, when it is one.
    std::vector<std::optional<std::size_t>> output_key_;
    /// Per key, its column's position on each side.
    std::vector<std::size_t> left_keys_;
    std::vector<std::size_t> right_keys_;
    std::vector<bool> all_known_;  ///< a clean row's keys: every one known
    /// Per key, whether a left row's value equals a right row's.
    std::vector<std::function<bool(std::size_t, std::size_t)>> equal_;
    /// Per key, whether both sides' columns hash so that equal values hash
    /// alike (`pattern`).
    std::vector<bool> hashable_;
    std::vector<std::size_t> left_poisoned_;  ///< P_L, ascending
    std::vector<std::size_t> right_poisoned_;
    std::vector<bool> left_is_poisoned_;
    std::vector<bool> right_is_poisoned_;
    PoisonJoinLimits limits_;

    Phase phase_ = Phase::LeftPoisoned;
    std::size_t outer_ = 0;  ///< the poisoned row being scanned, by its index in P
    std::size_t inner_ = 0;  ///< the next row of the other side to try
    bool found_ = false;     ///< the scanned row agreed with a row already
    std::optional<Probe> current_;
    std::optional<Emission> pending_;  ///< made, but did not fit the last slice
    std::size_t generated_ = 0;
    std::size_t tried_ = 0;
    /// By (side probed, pattern): poisoned rows seen, and the index once
    /// built.
    std::map<std::pair<std::size_t, std::uint64_t>, std::size_t> seen_;
    std::map<std::pair<std::size_t, std::uint64_t>, KnownKeyIndex> indexes_;
    std::size_t index_bytes_used_ = 0;
};

/// A join split around its poisoned keys: the ordinary kernel joins `left`
/// and `right` (P_L and P_R removed); `rest` makes the rows they add.
struct PoisonKeySplit {
    Table left;
    Table right;
    PoisonJoinCursor rest;
};

/// `left` and `right` split for a join that carries poisoned keys
/// (`ir::join_expands_poisoned_keys`), or nullopt when no key it carries is
/// poisoned. A left, semi or anti join's right keys are collected below it
/// (`ir::join_uncarried_keys`): one poisoned here is an invariant violation.
[[nodiscard]] auto split_poisoned_keys(const Table& left, const Table& right, ir::JoinKind kind,
                                       const std::vector<ir::JoinKey>& keys,
                                       const ir::JoinSuffixPolicy& suffix, PoisonJoinLimits limits)
    -> std::expected<std::optional<PoisonKeySplit>, std::string>;

/// How many times a join's uncertain rows have been gathered into one table
/// with its clean result, for a caller that wants the whole join
/// (`join_carrying_poison`). A testing hook: a plan that streams them through
/// `PoisonJoinOperator` leaves it unchanged.
[[nodiscard]] auto poison_join_drains() noexcept -> std::uint64_t;

/// The bytes of uncertain join rows still held anywhere, as the cursor
/// charges them against `PoisonJoinLimits::bytes`: a slice counts from when
/// it is made until the last of its columns is freed. `peak` is the most
/// held at once since `reset_poison_join_storage_peak`. A testing hook, so a
/// test can tell that a plan keeps a bounded number of slices alive however
/// many rows the poisoned keys add.
struct PoisonJoinStorage {
    std::uint64_t live = 0;
    std::uint64_t peak = 0;
};
[[nodiscard]] auto poison_join_storage() noexcept -> PoisonJoinStorage;
/// Restart `PoisonJoinStorage::peak` from what is live now.
void reset_poison_join_storage_peak() noexcept;

}  // namespace ibex::runtime
