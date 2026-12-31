// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/cardinality.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>

#include <map>
#include <memory>
#include <robin_hood.h>
#include <set>
#include <string>
#include <vector>

namespace ibex::ir {

using ScanPredicateMap = std::map<std::string, std::vector<Expr>>;

/// Collect row-local filter conjuncts that can be evaluated over a named Scan,
/// optionally through column-only Project nodes. A source is returned only when
/// it occurs exactly once in the plan: the materialized table registry is keyed
/// by source name, so applying one occurrence's selection to a repeated /
/// self-join scan would be unsound. A repeated scan therefore keeps its
/// use-site `Filter` nodes and shares one whole-table decode.
///
[[nodiscard]] auto scan_predicates(const Node& root) -> ScanPredicateMap;

/// One `Scan` node's own pushable conjuncts.
///
/// `ScanPredicateMap` above is keyed by SOURCE NAME, which cannot tell two occurrences of one
/// source apart, so it must drop every predicate of a repeated source: pushing
/// one occurrence's filter would wrongly filter the other. This keys on the
/// scan node instead, the same identity `ColumnOrigin::scan` uses to tell a
/// self-join's two sides apart for FD reduction.
///
/// `scan_predicates` is derived from this and still declines a repeated
/// source; `isolate_filtered_scan_instances` is what uses the per-occurrence
/// resolution, to give a repeated source "same decode, different rows".
struct ScanOccurrence {
    NodeId scan;                  ///< identity of the `ScanNode` itself
    std::string source;           ///< the source it reads
    std::vector<Expr> conjuncts;  ///< pushable conjuncts of THIS occurrence
};

/// Every scan occurrence in `root`, including unfiltered ones (empty
/// `conjuncts`) -- an occurrence that wants the whole table is exactly the one
/// a pushed filter would corrupt, so it has to be visible. Ordered by scan id
/// for determinism.
[[nodiscard]] auto scan_predicates_by_occurrence(const Node& root) -> std::vector<ScanOccurrence>;

/// How many `Scan` nodes name each source. A count above one means a self-join
/// or repeated binding: the source keeps its use-site filters and is decoded
/// once, shared, rather than streamed per occurrence.
[[nodiscard]] auto scan_source_counts(const Node& root) -> std::map<std::string, std::size_t>;

/// How many leading rows each source's consumers can ever read: a source is
/// listed only when EVERY scan of it sits under an ungrouped `head n` with a
/// literal `n`, through nothing but column-only Project, Rename and checked
/// Ascribe nodes, and its limit is the largest such `n`. A caller may then
/// decode just the source's first `n` rows instead of the whole source.
///
/// Structural only: a caller that has already absorbed a scan filter into its
/// decode (`remove_applied_scan_filters` leaves `Head(Scan)` behind for
/// `Head(Filter(Scan))`) must not apply a limit to that source, because the
/// first `n` rows of the file are not the first `n` that pass.
[[nodiscard]] auto scan_row_limits(const Node& root) -> std::map<std::string, std::size_t>;

struct ScanInstanceSplit {
    NodePtr plan;
    /// Renamed probe-scan instance name -> the source it reads.
    std::map<std::string, std::string> instances;
};

/// Give a *deferrable probe* scan its own name (`source#k`) when its source is
/// also scanned elsewhere. The probe side of an eligible inner join can then be
/// deferred and bounded by its build side (`deferrable_probe_scans`) without the
/// self-join's other occurrence — which needs a full decode — being confused
/// for it. Every other repeated scan is left shared: it is decoded once, and
/// occurrence identity for FD reduction comes from `ColumnOrigin::scan`, not a
/// rename.
///
/// Without this pass TPC-H q18 regresses 83%: its main `lineitem` join is a
/// deferrable probe, and `collect_deferrable` requires the probe source to be
/// scanned exactly once, which a self-referenced `lineitem` is not.
///
/// The `source#k` name does more than carry identity, which makes the pass hard
/// to delete. Keying deferred probes by `Scan` node id and dropping the
/// `count == 1` guard (tried 2026-08-31) passed the fast tests but broke 6-10
/// TPC-H answers, for three reasons. `run_materialized_node`'s Scan handler resolves
/// `registry.find(name)` before any node-keyed probe, so the probe read the eager
/// full decode. `interpret_wrapped_right`'s `local[name] = probe_table` shadow
/// collides with the source's other uses once the name is the real one. And
/// without the guard `collect_deferrable` fired on ineligible scans. Removing
/// the rename means making `run_materialized_node`, `build_operator` and the repl demand
/// loop node-aware together.
[[nodiscard]] auto isolate_deferrable_probe_scans(NodePtr root,
                                                  const std::set<std::string>& sources)
    -> ScanInstanceSplit;

/// Give each occurrence of `sources` its own name, for a caller that also gives each
/// name a source of its own: the parts of a folder of files that its filter keeps.
/// Such instances share no decode, so they need none of the care described below.
[[nodiscard]] auto isolate_scan_instances(NodePtr root, const std::set<std::string>& sources)
    -> ScanInstanceSplit;

/// Give each occurrence of a repeatedly-scanned, FILTERED source its own name.
///
/// `scan_predicates` can only push a source's predicates when the source has
/// ONE occurrence: the registry is keyed by name, so two occurrences of one name
/// cannot be given different rows. Naming them apart lifts that, and each keeps
/// its own predicate.
///
/// **Only sound with a caller that shares the decode AND keeps these instances
/// eager.** They map back to one `LazyTable`, and
/// `decode_demanded_lazy_sources` decodes the union of their output columns once
/// and gathers each occurrence from it. Two things break that:
///   * renaming without the shared decode gives every occurrence its own full
///     decode, strictly worse than the pooled decode it replaced;
///   * letting an instance be taken as a deferred-probe or streaming scan moves
///     its decode to a path that does not share (`project_where_unit` never
///     writes `cache_` at all). The split CREATES that eligibility -- before it,
///     a repeated source was ineligible precisely because it occurred twice --
///     so the caller must exclude these names from both registrations.
[[nodiscard]] auto isolate_filtered_scan_instances(NodePtr root,
                                                   const std::set<std::string>& sources)
    -> ScanInstanceSplit;

/// A lazy scan eligible for deferred decode: it feeds — through nothing but
/// column-only Project and Rename nodes — the RIGHT side of an inner
/// single-key no-predicate join, and occurs nowhere else in the plan.
/// Deferring its decode lets the join derive bounds from its build side and
/// hand them to the scan before any probe column is materialized.
struct DeferrableProbeScan {
    /// The join key translated back through the rename chain to the scan's
    /// own column name.
    std::string key_column;
};

/// Scan (instance) name -> eligibility info. `sources` is the set of lazy
/// scan names the caller can actually defer; anything else is ignored.
/// For each source, its own names for the columns joined on anywhere in `root`.
///
/// Uniqueness of a base column is only worth proving where a pass can consume
/// it, and the consumer is `estimate_cardinality`'s `|PK join FK| <= |FK|`
/// bound, which reads join keys. Proving it costs a full column decode, so this
/// is what keeps that cost proportional to the plan rather than to the file.
///
/// Resolved through `column_origins`, not by matching names. A join key names a
/// column of the JOIN'S INPUT, which may be several renames removed from the
/// source column it came from -- `select { c_nationkey = n_nationkey }` is the
/// PDS-H idiom and defeats a name comparison outright.
[[nodiscard]] auto plan_join_key_origins(const Node& root, const SourceSchemas& sources)
    -> robin_hood::unordered_map<std::string, std::set<std::string>>;

/// `row_counts`/`schemas`, when supplied, gate eligibility on estimated size:
/// a source is only returned when the join's BUILD side (the side that will
/// publish key bounds into this scan's filter slot) is estimated to be
/// smaller than this scan's own (exact, footer-known) row count. An unfiltered
/// or otherwise unestimable build side means the published bound would span
/// the scan's whole key domain -- pruning nothing while still paying full
/// eager materialization of the build side, a pure loss (see
/// project_deferred_probe_no_cost_model.md / TPC-H q12). Omitting both
/// (leaving them default-empty) disables the gate entirely and keeps the
/// original, purely structural eligibility -- every existing caller does this
/// today, including every unit test below.
/// `absorbed_scan_selectivity` carries the selectivity of filters already fused
/// into a scan's decode, keyed by source. Callers that run AFTER
/// `remove_applied_scan_filters` must supply it: the gate below weighs a build
/// side's filtered row estimate against its own table's size, and without this
/// every build side reads back its full table, making a genuinely reduced one
/// indistinguishable from an unfiltered one.
[[nodiscard]] auto deferrable_probe_scans(
    const Node& root, const std::set<std::string>& sources, const SourceRowCounts& row_counts = {},
    const SourceSchemas& schemas = {},
    const std::map<std::string, double>& absorbed_scan_selectivity = {})
    -> std::map<std::string, DeferrableProbeScan>;

/// Streamed scans that are the LEFT input of an inner single-key join, through
/// Project / Rename / row-local Update only, and occur once in `root`: source
/// name -> the join key in the scan's own column names.
///
/// A single-key semi join qualifies too: its left keeps only rows whose key
/// the right holds, so the same filter is sound for it.
///
/// The join builds on its right side when that side is small, then streams the
/// left through it; the scan named here gets a filter slot
/// (`runtime::DeferredScan::stream_filter`) the join fills with the built
/// side's keys before pulling a left row. Eligibility here is structural only;
/// the join decides at run time, from both sides' row counts, whether to fill
/// it. The mirror of `deferrable_probe_scans`, which serves a join that builds
/// on its left.
[[nodiscard]] auto streamed_join_left_scans(const Node& root, const std::set<std::string>& sources)
    -> std::map<std::string, std::string>;

/// Streamed scans that are the RIGHT input of a single-key semi join, through
/// Project / Rename / row-local Update only, and occur once in `root`: source
/// name -> the join key in the scan's own column names.
///
/// A right row whose key no left row holds cannot make any left row match, so
/// the join may fill this scan's `stream_filter` slot with the LEFT side's
/// keys before pulling a right row; the scan then decodes its other columns
/// only for rows that can matter (q04: lineitem's two dates for the ~4% of
/// rows whose order passed the date filter). The join decides at run time,
/// from both sides' row counts, whether to fill it.
[[nodiscard]] auto streamed_semi_join_right_scans(const Node& root,
                                                  const std::set<std::string>& sources)
    -> std::map<std::string, std::string>;

/// Remove row-local filters which have already been applied by a lazy source.
/// `applied_sources` must contain only sources for which the caller actually
/// materialized the selection. The implementation repeats the scan-predicate
/// proof, so a repeated source or a partial/non-local predicate remains in the
/// plan even if it is named in `applied_sources`.
///
/// Fused filter nodes are de-fused while retaining their project, update, or
/// limit operation.
[[nodiscard]] auto remove_applied_scan_filters(NodePtr root,
                                               const std::set<std::string>& applied_sources)
    -> NodePtr;

}  // namespace ibex::ir
