// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>

#include <cstddef>
#include <expected>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace ibex::ir {

// `ColumnType` and `SchemaField` are defined in node.hpp so that IR nodes
// (e.g. AscribeNode) can carry a schema without depending on this header.

/// A set of columns whose value tuples are distinct across a result's rows: at
/// most one row per tuple. The empty set is the strongest form — the result has
/// at most one row.
///
/// Every constraint carried in a `SchemaInfo` is **proved by construction**: it
/// follows from what an operator does (`by {a, b}` emits one row per distinct
/// group), never from inspecting data or from a statistic that could be wrong.
/// That is what lets `estimate_cardinality` bound an inner join from one
/// (`|PK ⋈ FK| <= |FK|`) rather than guess. A heuristic source — say, detecting
/// a dense integer key from Parquet footer min/max, where `1,1,3` spans 3 over
/// 3 rows — must carry its evidence alongside rather than join this set
/// silently: the point of the set is that a wrong answer is impossible.
using UniqueKey = std::vector<std::string>;

/// What the program says about a result's rows that lets a duration window over
/// them be judged before the program runs (`check_column_refs`). It only ever
/// refuses a program, so each fact is dropped wherever it might not hold.
struct RowFacts {
    /// Columns that may hold one value in every row, because a filter or an
    /// update fixed them (`filter symbol == "AAPL"`). In doubt a column is
    /// listed: being listed only withholds an error.
    std::vector<std::string> single_valued;
    /// The keys an `index` below sorts on before its time index, other than
    /// Date and Timestamp keys: the rows are in time order within each
    /// combination of them. Empty when nothing is known.
    std::vector<std::string> time_within;
    /// The rows have a time index whose name is not known: `resample` gives its
    /// bars the time index of its input, which may be a table of unknown schema.
    /// The one column that a program names and the schema lacks may be that index.
    bool unnamed_time_index = false;
};

/// Result of schema propagation for a node: either a `Known` ordered list of
/// columns, or `Unknown` (⊥) — the sound default that defeats static checking
/// downstream and falls back to runtime validation.
class SchemaInfo {
   public:
    SchemaInfo() = default;  ///< Unknown.

    [[nodiscard]] static auto unknown() -> SchemaInfo { return SchemaInfo{}; }
    [[nodiscard]] static auto known(std::vector<SchemaField> fields, bool open = false,
                                    std::optional<std::string> time_index = std::nullopt)
        -> SchemaInfo {
        SchemaInfo info;
        info.known_ = true;
        info.open_ = open;
        info.fields_ = std::move(fields);
        info.time_index_ = std::move(time_index);
        return info;
    }

    [[nodiscard]] auto is_known() const noexcept -> bool { return known_; }
    /// True for an "open" schema — the listed columns are present, but extra
    /// columns may also exist (a `*` wildcard). Missing-column checks are only
    /// sound on a closed (non-open) Known schema.
    [[nodiscard]] auto is_open() const noexcept -> bool { return open_; }
    [[nodiscard]] auto fields() const noexcept -> const std::vector<SchemaField>& {
        return fields_;
    }
    /// Name of the designated time-index column for a TimeFrame, if any. A
    /// `DataFrame` has none; `as_timeframe` and `resample` set it.
    [[nodiscard]] auto time_index() const noexcept -> const std::optional<std::string>& {
        return time_index_;
    }

    /// Returns the field named `name`, or nullptr if absent (or schema Unknown).
    [[nodiscard]] auto find(std::string_view name) const -> const SchemaField*;

    /// Column-sets proved unique across this result's rows. May be non-empty
    /// even on an Unknown schema — an `Aggregate` fixes its group keys whatever
    /// it reads — and on an open one, since extra columns cannot make a unique
    /// tuple repeat.
    [[nodiscard]] auto unique_keys() const noexcept -> const std::vector<UniqueKey>& {
        return unique_keys_;
    }
    /// Records `key` as unique, ignoring a duplicate or a superset of one
    /// already held (a superset of a unique key is trivially unique and only
    /// makes later subset tests slower).
    void add_unique_key(UniqueKey key);

    /// Rows the result is known to have at least: the row count of a
    /// materialized table. 0 says nothing.
    [[nodiscard]] auto min_rows() const noexcept -> std::size_t { return min_rows_; }
    void set_min_rows(std::size_t rows) noexcept { min_rows_ = rows; }

    /// True when the fields' nullability and `min_rows` were read off data
    /// (a Parquet footer's null counts, a materialized table's validity and
    /// length) rather than declared or proved by the program. Such a fact
    /// holds for this file today and may not for the next one, so the
    /// optimizer may use it and acceptance may not: the no-answer check
    /// erases it first (`ir::declared_facts`).
    [[nodiscard]] auto observed() const noexcept -> bool { return observed_; }
    void set_observed(bool observed) noexcept { observed_ = observed; }

    /// For an observed schema: what the program states about the same
    /// result -- a typed `let`, an `as`, or the schema inferred from the plan
    /// that made it, with that plan's row floor -- or nullptr when it states
    /// nothing. The no-answer check takes a column as never null (or the rows
    /// as many) only where this statement and the observation agree: a
    /// truthful statement always agrees, so acceptance does not move with the
    /// data, and a stale one cannot prove what the data contradicts.
    [[nodiscard]] auto declared() const noexcept -> const std::shared_ptr<const SchemaInfo>& {
        return declared_;
    }
    /// Takes the statement's row facts too: data never supplies any.
    void set_declared(std::shared_ptr<const SchemaInfo> declared) {
        declared_ = std::move(declared);
        if (declared_ != nullptr) {
            row_facts_ = declared_->row_facts_;
        }
    }

    [[nodiscard]] auto row_facts() const noexcept -> const RowFacts& { return row_facts_; }
    void set_row_facts(RowFacts facts) { row_facts_ = std::move(facts); }

    /// True when some unique key is a *subset* of `columns` — i.e. `columns`
    /// determines at most one row. The subset direction is the useful one: an
    /// inner join on keys {a, b} is bounded by uniqueness on {a} alone.
    [[nodiscard]] auto is_unique_within(const std::vector<std::string>& columns) const -> bool;

   private:
    bool known_ = false;
    bool open_ = false;
    std::vector<SchemaField> fields_;
    std::optional<std::string> time_index_;
    std::vector<UniqueKey> unique_keys_;
    std::size_t min_rows_ = 0;
    bool observed_ = false;
    std::shared_ptr<const SchemaInfo> declared_;
    RowFacts row_facts_;
};

/// Maps a source/extern table name to its declared schema. An entry that is
/// absent (or maps to Unknown) leaves the corresponding `ScanNode` /
/// `ExternCallNode` Unknown. Empty by default — every source is Unknown.
using SourceSchemas = robin_hood::unordered_map<std::string, SchemaInfo>;

/// Propagate column schemas bottom-up through the IR and return the schema of
/// `node`'s result. Operators not yet modelled return `Unknown`, which is
/// always sound.
[[nodiscard]] auto infer_schema(const Node& node, const SourceSchemas& sources = {}) -> SchemaInfo;

/// Key identifying one reader *call site* in a `SourceSchemas`, e.g.
/// `parquet::read("data/lineitem.parquet")`.
///
/// A declared reader return schema is keyed by the bare callee, which assumes
/// one schema per function. That is false for a generic reader: `parquet::read`
/// yields a different schema for every path. So a caller that knows what a
/// specific call site returns -- the driver, which can read the footer -- keys
/// it by this instead, and `infer_schema` prefers it over the bare callee.
///
/// Returns nullopt when any argument is not a literal, since then the call site
/// is not identifiable without evaluating it.
[[nodiscard]] auto extern_call_site_key(const std::string& callee, const std::vector<Expr>& args)
    -> std::optional<std::string>;

/// Whether a schema-inferred physical column type satisfies a written
/// ascription type. Not plain equality: `parser::ScalarType` has no
/// `Categorical` spelling, so a user ascribing a dictionary-encoded column
/// always writes `String` -- `have` may be `Categorical` where `field` is
/// `String`, and that must pass. Shared between the lowerer's static check
/// (before any source schema is known to be safe to trust) and
/// `check_ascriptions`' proof (once it is) so the two can't silently diverge
/// on this again.
[[nodiscard]] auto ascription_type_satisfies(ColumnType have, ColumnType field) noexcept -> bool;

/// Prove every ascription in `root` that sits over a statically known input
/// schema, marking it checked (see `AscribeNode::checked`). Returns the first
/// ascription that provably fails -- a fatal user error, and one worth raising
/// before a single page is decoded.
///
/// Ascriptions over an input whose schema is unknown or open are left alone for
/// the interpreter to check against real data. Extra input columns never make
/// an ascription fail.
[[nodiscard]] auto check_ascriptions(Node& root, const SourceSchemas& sources)
    -> std::expected<void, std::string>;

/// Bottom-up rewrite: replace every `Ascribe(Scan)` pair where the `Ascribe`
/// is `checked()` with a single `Scan` carrying the ascription as its
/// `ScanNode::ascribed_schema()`. Call this immediately after
/// `check_ascriptions` succeeds -- fusion is what keeps a proven ascription
/// from ever being a distinct node every later pass has to special-case (see
/// `[[project_ascribe_as_scan_metadata]]`).
///
/// Deliberately narrow: only the direct `Ascribe(Scan)` shape fires. An
/// unchecked `Ascribe`, or a checked `Ascribe` over anything other than a bare
/// `Scan` (a join, a filtered subquery -- the grammar allows `base as
/// DataFrame<{...}>` for any `base`), is left exactly as it was, still
/// carried by the existing `Ascribe`-aware code paths.
[[nodiscard]] auto fuse_checked_ascriptions(NodePtr root) -> NodePtr;

/// Validate every join in `node`'s subtree against the statically inferred
/// schemas of its two inputs: each `on` key names a column of its own side, the
/// two sides of a key agree on type, and the output names resolve.
///
/// This is the static half of checks the runtime otherwise makes on first
/// contact with data, and it can say more: it names the side, the key and the
/// type instead of failing opaquely part-way through a query, and it fires
/// before a single page is decoded.
///
/// Every check is conditional on evidence, so an unknown schema costs nothing
/// but the runtime check that was already there:
///
///   - a missing key is only provable against a closed Known schema, since an
///     open one may carry the column anonymously;
///   - Ibex stays strict and never picks a common type (SPEC 5.6). A frontend
///     with its own coercion rules (vctrs for R, NumPy-style promotion for
///     Python) lowers the cases it supports to explicit casts and rejects the
///     rest before submitting;
///   - types are compared at the *runtime's* granularity, not the IR's: the
///     runtime carries one integer and one float width, so a declared Int32
///     joins a declared Int64 and only a genuinely different kind is rejected.
///     Erring toward acceptance keeps this pass from rejecting what the
///     executor would have run;
///   - an unresolved collision is reported here because `infer_schema` cannot:
///     inference is total, so it falls to Unknown and leaves the join with no
///     schema at all.
///
/// Returns the first provable failure, or `nullopt`.
[[nodiscard]] auto check_joins(const Node& node, const SourceSchemas& sources = {})
    -> std::optional<std::string>;

/// Validate the column references in `node` (and its subtree) against the
/// statically inferred input schemas, where the input schema is `Known`.
///
/// The unambiguously column-only positions — `select`/`order`/`rename` targets,
/// `by` group keys, and aggregate source columns — are always checked: a name
/// there can only be a column.
///
/// When `check_expressions` is true, `filter` predicates and computed
/// `select`/`update` expressions are also checked. A bare name in those
/// positions resolves to a column *or* a lexical binding, so `lexical_names`
/// must list every in-scope binding name; a reference is only flagged when it is
/// in neither the input schema nor `lexical_names`. Pass `check_expressions`
/// only when `lexical_names` is complete (e.g. the REPL's bindings); a superset
/// is safe (it can only under-report), an incomplete set is not.
///
/// Returns an error message for the first provably-absent reference, or
/// `nullopt`.
[[nodiscard]] auto check_column_refs(
    const Node& node, const SourceSchemas& sources = {},
    const robin_hood::unordered_set<std::string>& lexical_names = {},
    bool check_expressions = false) -> std::optional<std::string>;

/// Append every column reference in `expr` (value or predicate) to `out`,
/// lexical `^name` references included; the caller filters against its schema
/// and bindings.
void collect_expr_columns(const Expr& expr, std::vector<ColumnRef>& out);

}  // namespace ibex::ir
