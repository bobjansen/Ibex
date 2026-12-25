// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>

#include <map>
#include <set>
#include <string>
#include <utility>

namespace ibex::ir {

/// The set of columns a plan reads from one scanned source.
///
/// `all` means the set could not be bounded: either the plan genuinely reads
/// every column (a bare `t`, a `distinct`, a `cov`) or it contains a node this
/// pass does not model. Both must materialize the source in full.
///
/// The asymmetry is deliberate. Over-approximating costs a wider read;
/// under-approximating drops a column the plan needs and yields an error or a
/// wrong answer. So every case this pass cannot prove widens to `all`.
///
/// `time_index` means the plan also reads the source's time index, which a
/// `window`, `resample`, asof join or duration window does without naming it.
/// Whoever narrows a source to `names` must then keep that column too.
struct ColumnDemand {
    bool all = false;
    bool time_index = false;
    std::set<std::string> names;

    void add(std::string name) {
        if (!all) {
            names.insert(std::move(name));
        }
    }
    /// Widen to "every column" — the irreversible direction.
    void widen() {
        all = true;
        names.clear();
    }
    void merge(const ColumnDemand& other) {
        time_index = time_index || other.time_index;
        if (all) {
            return;
        }
        if (other.all) {
            widen();
            return;
        }
        names.insert(other.names.begin(), other.names.end());
    }
};

/// Columns demanded from each source named by a `Scan` under `root`.
/// A source absent from the map is never scanned by this plan.
///
/// This is what makes projection pushdown possible: a source that can read
/// columns selectively (Parquet) need only decode the columns the plan above
/// the scan actually references.
[[nodiscard]] auto required_columns(const Node& root) -> std::map<std::string, ColumnDemand>;

/// What the plan reads from each `Join` node's own output, keyed by node
/// address in `root`. Same walk, same demand model, same asymmetry as
/// `required_columns`: a join this pass could not reach or model is absent from
/// the map, and an absent join must be read as "nothing is proven", never as
/// "nothing is read".
///
/// This exists so `normalize_mapped_join_keys` can ask whether a mapped key's
/// right-hand column is read above its join. The pointers are only valid while
/// `root` is unmodified, so compute the map, then rewrite.
[[nodiscard]] auto join_output_demand(const Node& root) -> std::map<const Node*, ColumnDemand>;

/// What each `Filter`'s parent reads from the filter output, before the
/// filter's own predicate columns are added to its input demand.  This is the
/// distinction a shape-changing rewrite needs: a predicate may consume a
/// right-join marker solely to decide which LEFT rows survive, while no caller
/// observes that marker as an output column.
///
/// Pointers have the same lifetime rule as `join_output_demand`.
[[nodiscard]] auto filter_output_demand(const Node& root) -> std::map<const Node*, ColumnDemand>;

/// What the plan reads from each source node's own output -- every `Scan`,
/// `ExternCall` and `Construct` -- keyed by node address in `root`. Same walk, same
/// demand model and asymmetry as `required_columns`, but per node rather than
/// per source name, for a consumer (`ibex_compile`'s emitter) whose sources
/// are call and literal nodes in the tree rather than named scans. A node absent from the
/// map must be read as "nothing is proven". Pointers have the same lifetime
/// rule as `join_output_demand`.
[[nodiscard]] auto source_output_demand(const Node& root) -> std::map<const Node*, ColumnDemand>;

}  // namespace ibex::ir
