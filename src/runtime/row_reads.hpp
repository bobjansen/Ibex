// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/runtime/poison.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <span>

namespace ibex::runtime {

class ExecutionScope;

struct RollingBounds;

/// What one output row of a call that reads other rows reads, among the rows
/// of its partition (a group, or the whole input) in their order: the one
/// description every rule that carries uncertainty from the rows read to the
/// rows reading them (SPEC.md 2.7) is written against, whichever operator
/// runs the call.
struct RowReads {
    enum class Kind : std::uint8_t {
        Group,     ///< every row of the partition (an aggregate)
        Frame,     ///< the rows of its frame, ending at itself (a rolling call)
        Endpoint,  ///< the rows from an end up to the one returned (first/last)
        Offset,    ///< the row `offset` before it (lag) or after it (lead)
        Prefix,    ///< every row up to itself (cumsum, cumprod)
        Fill,      ///< the last row with a value before it, or after (fill)
    };
    Kind kind = Kind::Group;
    /// Frame: the rolling bounds, in table rows.
    const RollingBounds* frame = nullptr;
    /// Offset: how far, and whether back (lag) or on (lead).
    std::size_t offset = 1;
    bool backward = true;
    /// Endpoint: from which end, and whether nulls are passed over (`first`
    /// and `last`, not `first_null`/`last_null`). Fill: its direction.
    bool from_front = true;
    bool skips_nulls = false;
};

/// The uncertainty a call reads, by table row: a poisoned argument cell, a
/// row that may not exist (`RowState::poisoned`), and, for Endpoint and Fill,
/// whether the argument is null there. Either set may be null.
struct ReadUncertainty {
    const PoisonSet* cells = nullptr;
    const PoisonSet* maybe = nullptr;
    std::function<bool(std::size_t)> null;
};

/// Adds to `out` each row of `partition` (table rows, in order) whose value
/// is unknown, with the panic that would decide it: one that reads a
/// poisoned cell, or whose rows read would change without a row that may not
/// exist (that row itself excepted where its own value does not). A row
/// already in `out` keeps its site. Where both kinds decide a row, the site
/// it takes is each rule's own: rows that may not exist first for Group and
/// Frame, cells first for Offset, the earlier of the two for Prefix and
/// Endpoint.
void propagate_reads(const RowReads& reads, std::span<const std::size_t> partition,
                     const ReadUncertainty& uncertainty, std::map<PoisonRow, PanicSiteId>& out);

/// `propagate_reads` over each partition of `scope` that holds an uncertain
/// row (a cell of `uncertainty.cells` or a row of `uncertainty.maybe`): a
/// partition holding none marks nothing, so it is not visited, and a rare
/// panic among many partitions costs what its own partitions cost.
void propagate_reads(const RowReads& reads, const ExecutionScope& scope,
                     const ReadUncertainty& uncertainty, std::map<PoisonRow, PanicSiteId>& out);

}  // namespace ibex::runtime
