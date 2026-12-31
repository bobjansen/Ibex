// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/lazy_table.hpp>
#include <ibex/runtime/like.hpp>
#include <ibex/runtime/regex.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <iterator>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <robin_hood.h>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "bound_filter.hpp"
#include "execution_profile_internal.hpp"
#include "runtime_internal.hpp"
#include "static_range_filter.hpp"

namespace ibex::runtime {

class LazyTable::ReaderPool {
   public:
    std::mutex mutex;
    std::vector<LazySourceReaderPtr> available;
};

LazyTable::LazyTable(Table schema, std::size_t rows, ColumnDecodeFn decode, SourceColumnStats stats,
                     KeyFilterScanFn key_filter_scan)
    : schema_(std::move(schema)),
      rows_(rows),
      decode_(std::move(decode)),
      stats_(std::move(stats)),
      key_filter_scan_(std::move(key_filter_scan)) {}

LazyTable::LazyTable(Table schema, std::size_t rows, LazySourceReaderFactory reader_factory,
                     SourceColumnStats stats)
    : schema_(std::move(schema)),
      rows_(rows),
      reader_factory_(std::move(reader_factory)),
      reader_pool_(std::make_shared<ReaderPool>()),
      stats_(std::move(stats)) {}

auto LazyTable::decode_columns(const std::vector<std::string>& names, const Selection* selection,
                               const SourceUnit* unit, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    auto* profile_entry =
        exec.execution_profile == nullptr
            ? nullptr
            : exec.execution_profile->stage(selection == nullptr ? "source decode whole"
                                                                 : "source decode selected");
    const ExecutionProfileScope profile_scope(profile_entry, ProfilePhase::Source);
    if (reader_factory_) {
        auto reader = acquire_reader();
        if (!reader) {
            return std::unexpected(reader.error());
        }
        auto result = (*reader)->decode(names, selection, unit, exec);
        if (result) {
            release_reader(std::move(*reader));
        }
        return result;
    }
    // Only a factory-backed source can report units, so a decode function
    // source is never asked for one.
    return decode_(names, selection);
}

auto LazyTable::scan_units() -> std::vector<SourceUnit> {
    if (!reader_factory_) {
        return {};
    }
    auto reader = acquire_reader();
    if (!reader) {
        return {};  // the failure resurfaces at the first real decode
    }
    auto units = (*reader)->decode_units();
    release_reader(std::move(*reader));
    return units;
}

auto LazyTable::scan_key_filter(const std::string& key, const DynamicScanFilter& filter,
                                const SourceUnit* unit, const ExecutionContext& exec,
                                Column<std::int64_t>* values)
    -> std::expected<std::optional<Selection>, std::string> {
    auto* profile_entry = exec.execution_profile == nullptr
                              ? nullptr
                              : exec.execution_profile->stage("source dynamic key scan");
    const ExecutionProfileScope profile_scope(profile_entry, ProfilePhase::Source);
    if (reader_factory_) {
        auto reader = acquire_reader();
        if (!reader) {
            return std::unexpected(reader.error());
        }
        auto result = (*reader)->key_filter_scan(key, filter, unit, exec, values);
        if (result) {
            release_reader(std::move(*reader));
        }
        return result;
    }
    return key_filter_scan_(key, filter, exec);
}

auto LazyTable::acquire_reader() -> std::expected<LazySourceReaderPtr, std::string> {
    {
        const std::scoped_lock lock(reader_pool_->mutex);
        if (!reader_pool_->available.empty()) {
            auto reader = std::move(reader_pool_->available.back());
            reader_pool_->available.pop_back();
            return reader;
        }
    }
    auto reader = reader_factory_();
    if (!reader) {
        return std::unexpected(reader.error());
    }
    if (*reader == nullptr) {
        return std::unexpected("lazy source reader factory returned null");
    }
    return reader;
}

void LazyTable::release_reader(LazySourceReaderPtr reader) {
    const std::scoped_lock lock(reader_pool_->mutex);
    reader_pool_->available.push_back(std::move(reader));
}

auto LazyTable::project_uncached(const std::set<std::string>& names, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    std::vector<std::string> wanted;
    for (const auto& entry : schema_.columns) {
        if (names.contains(entry.name)) {
            wanted.push_back(entry.name);
        }
    }
    if (wanted.empty()) {
        Table empty;
        empty.logical_rows = rows_;
        return empty;
    }
    // Reuse anything already cached — reading it costs nothing and does not
    // make the cache any more poisoned than it already is — but never insert.
    std::vector<std::string> missing;
    for (const auto& name : wanted) {
        if (!cache_.contains(name)) {
            missing.push_back(name);
        }
    }
    Table out;
    if (!missing.empty()) {
        auto decoded = decode_columns(missing, nullptr, nullptr, exec);
        if (!decoded) {
            return std::unexpected(decoded.error());
        }
        for (const auto& entry : decoded->columns) {
            out.add_column_from(entry.name, entry);
        }
    }
    for (const auto& name : wanted) {
        if (out.find(name) != nullptr) {
            continue;
        }
        const auto it = cache_.find(name);
        if (it == cache_.end()) {
            return std::unexpected("lazy source did not produce requested column '" + name + "'");
        }
        out.add_column_from(it->second.name, it->second);
    }
    out.logical_rows = rows_;
    return out;
}

void LazyTable::set_ordering(std::vector<ir::OrderKey> keys) {
    properties_ =
        TableProperties::recovered(std::move(keys), std::nullopt, {}, OrderingBasis::Source);
}

void LazyTable::claim_ordering(Table& out) const {
    if (!properties_.ordering().has_value()) {
        return;
    }
    out.set_properties(TableProperties::derive(
        properties_,
        [&](const std::string& name) {
            return out.find_entry(name) != nullptr ? KeyFate::kept(name) : KeyFate::dropped();
        },
        RowTransform::Subset));
}

auto LazyTable::narrowed(const std::set<std::string>& names) const -> std::shared_ptr<LazyTable> {
    auto view = std::make_shared<LazyTable>(*this);
    Table schema;
    for (const auto& entry : schema_.columns) {
        if (names.contains(entry.name)) {
            schema.add_column_from(entry.name, entry);
        }
    }
    view->schema_ = std::move(schema);
    for (auto it = view->cache_.begin(); it != view->cache_.end();) {
        it = names.contains(it->first) ? std::next(it) : view->cache_.erase(it);
    }
    return view;
}

auto LazyTable::pruned(const std::vector<ir::Expr>& conjuncts, const ScalarRegistry* scalars) const
    -> std::optional<Pruned> {
    // Columns that are all in memory are filtered there.
    if (parts_ == nullptr || cache_.size() >= schema_.columns.size()) {
        return std::nullopt;
    }
    std::vector<ir::Expr> decided;
    Pruned out;
    for (const auto& conjunct : conjuncts) {
        robin_hood::unordered_set<std::string> names;
        ir::collect_expr_column_refs(conjunct, names);
        std::size_t of_part = 0;
        std::size_t of_row = 0;
        for (const auto& name : names) {
            // A name that is no column is a bound scalar.
            if (schema_.find(name) != nullptr) {
                ++(parts_->values.find(name) != nullptr ? of_part : of_row);
            }
        }
        const bool by_part = of_part > 0 && of_row == 0;
        (by_part ? decided : out.conjuncts).push_back(conjunct);
    }
    if (decided.empty()) {
        return std::nullopt;
    }
    // An error is for the scan to report, as it would for any other column.
    const auto kept = filter_selection(parts_->values, decided, ExecutionContext{}, scalars);
    if (!kept.has_value()) {
        return std::nullopt;
    }
    if (kept->size() == parts_->values.rows()) {
        out.source = std::make_shared<LazyTable>(*this);
        return out;
    }
    out.source = parts_->keep(*kept);
    if (out.source->schema_.columns.size() != schema_.columns.size()) {
        std::set<std::string> shown;
        for (const auto& entry : schema_.columns) {
            shown.insert(entry.name);
        }
        out.source = out.source->narrowed(shown);
    }
    return out;
}

auto LazyTable::project(const std::set<std::string>& names, const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    std::vector<std::string> missing;
    for (const auto& entry : schema_.columns) {
        if (names.contains(entry.name) && !cache_.contains(entry.name)) {
            missing.push_back(entry.name);
        }
    }

    if (!missing.empty()) {
        auto decoded = decode_columns(missing, nullptr, nullptr, exec);
        if (!decoded) {
            return std::unexpected(decoded.error());
        }
        for (auto& entry : decoded->columns) {
            auto name = entry.name;
            cache_.insert_or_assign(std::move(name), std::move(entry));
        }
        for (const auto& name : missing) {
            if (!cache_.contains(name)) {
                return std::unexpected("lazy source did not produce requested column '" + name +
                                       "'");
            }
        }
    }

    // Emit in schema order, so a projected table's column order matches the
    // source's regardless of the order columns happened to be decoded in.
    Table out;
    for (const auto& field : schema_.columns) {
        if (!names.contains(field.name)) {
            continue;
        }
        const auto& entry = cache_.at(field.name);
        out.add_column_from(entry.name, entry);
    }
    // A plan may need the row count without needing any column — `count()` over
    // an unfiltered scan, say. Carry it so such a projection stays empty rather
    // than forcing a column to be decoded for its length alone.
    out.logical_rows = rows_;
    claim_ordering(out);
    return out;
}

namespace {

/// Sampled pass rate above which a membership filter is not worth applying:
/// a near-full selection pushes every non-predicate column onto the
/// gather-decode path, slower than the dense decode it replaces (the same
/// lesson as the build-bounds selectivity gate).
constexpr double kMembershipPassRateCutoff = 0.75;
constexpr std::size_t kMembershipSampleMax = 65536;

/// A key column read as `join_key_domain` integers, one accessor per column
/// type so the per-row filter loops carry no type dispatch.
template <typename T>
struct ElementKeyAt {
    std::conditional_t<std::is_same_v<T, std::int64_t>, IntegerView, const T*> data = nullptr;
    [[nodiscard]] auto operator()(std::size_t row) const -> std::int64_t {
        return join_key_domain(data[row]);
    }
};

/// `Column<bool>` is bit-packed, so it has no element pointer to read through.
struct BoolKeyAt {
    const Column<bool>* column = nullptr;
    [[nodiscard]] auto operator()(std::size_t row) const -> std::int64_t {
        return join_key_domain((*column)[row]);
    }
};

/// A String key, tested against the filter's string set.
struct StringKeyAt {
    const Column<std::string>* column = nullptr;
    [[nodiscard]] auto operator()(std::size_t row) const -> std::string_view {
        return (*column)[row];
    }
};

/// A Categorical key: each dictionary entry is tested once, then a row is one
/// lookup by its code -- the same trick an `in` list uses (`apply_set_spec`).
struct CategoricalKeyAt {
    const Column<Categorical>::code_type* codes = nullptr;
    std::vector<std::uint8_t> keep_code;
    [[nodiscard]] auto keep(std::size_t row) const -> bool {
        return keep_code[static_cast<std::size_t>(codes[row])] != 0U;
    }
};

template <typename KeyAt>
struct KeyColumn {
    KeyAt at;
    const ValidityBitmap* validity = nullptr;
};

using AnyKeyColumn =
    std::variant<KeyColumn<ElementKeyAt<std::int64_t>>, KeyColumn<ElementKeyAt<Date>>,
                 KeyColumn<ElementKeyAt<Timestamp>>, KeyColumn<BoolKeyAt>, KeyColumn<StringKeyAt>,
                 KeyColumn<CategoricalKeyAt>>;

/// The membership filter tests keys with a `join_key_domain`, or as strings;
/// any other type means "no filter", which is always sound. `filter` is read
/// only to test a Categorical key's dictionary up front.
auto membership_key_column(const Table& predicates, const std::string& key_name,
                           const DynamicScanFilter& filter) -> std::optional<AnyKeyColumn> {
    const auto* entry = predicates.find_entry(key_name);
    if (entry == nullptr) {
        return std::nullopt;
    }
    const ValidityBitmap* validity = entry->validity.has_value() ? &*entry->validity : nullptr;
    return std::visit(
        [&](const auto& col) -> std::optional<AnyKeyColumn> {
            using C = std::remove_cvref_t<decltype(col)>;
            if constexpr (std::is_same_v<C, Column<bool>>) {
                return KeyColumn<BoolKeyAt>{.at = {.column = &col}, .validity = validity};
            } else if constexpr (std::is_same_v<C, Column<std::string>>) {
                return KeyColumn<StringKeyAt>{.at = {.column = &col}, .validity = validity};
            } else if constexpr (std::is_same_v<C, Column<Categorical>>) {
                const auto& dictionary = col.dictionary();
                std::vector<std::uint8_t> keep(dictionary.size(), 0U);
                for (std::size_t code = 0; code < dictionary.size(); ++code) {
                    keep[code] = static_cast<std::uint8_t>(filter.passes(dictionary[code]));
                }
                return KeyColumn<CategoricalKeyAt>{
                    .at = {.codes = col.codes_data(), .keep_code = std::move(keep)},
                    .validity = validity};
            } else if constexpr (std::is_same_v<C, Column<std::int64_t>> ||
                                 std::is_same_v<C, Column<Date>> ||
                                 std::is_same_v<C, Column<Timestamp>>) {
                using T = C::value_type;
                if constexpr (std::is_same_v<T, std::int64_t>)
                    return KeyColumn<ElementKeyAt<T>>{.at = {.data = col.integer_view()},
                                                      .validity = validity};
                else
                    return KeyColumn<ElementKeyAt<T>>{.at = {.data = col.data()},
                                                      .validity = validity};
            } else {
                return std::nullopt;
            }
        },
        *entry->column);
}

/// Rows with a null key are rejected too: a deferred scan feeds exactly one
/// inner join (eligibility proof), and null keys never match.
template <typename KeyAt>
auto key_passes(const KeyColumn<KeyAt>& key, const DynamicScanFilter& filter, std::size_t row)
    -> bool {
    if (key.validity != nullptr && !(*key.validity)[row]) {
        return false;
    }
    if constexpr (requires { key.at.keep(row); }) {
        return key.at.keep(row);  // decided per dictionary entry up front
    } else {
        return filter.passes(key.at(row));
    }
}

/// Estimate the filter's pass rate over the candidate rows `rows(i)`,
/// i < n. Strided, not a prefix: fact tables are often ordered by the join
/// key, so a prefix sample would see one narrow key range and lie. Returns
/// 0.0 for small n — a useless pass over few rows costs nothing, so it never
/// needs vetoing.
template <typename KeyAt, typename RowAt>
auto membership_pass_rate(const KeyColumn<KeyAt>& key, const DynamicScanFilter& filter,
                          std::size_t n, RowAt rows) -> double {
    if (n <= kMembershipSampleMax) {
        return 0.0;
    }
    const std::size_t stride = n / kMembershipSampleMax;
    std::size_t sampled = 0;
    std::size_t passed = 0;
    for (std::size_t i = 0; i < n; i += stride) {
        ++sampled;
        passed += key_passes(key, filter, rows(i)) ? 1 : 0;
    }
    return static_cast<double>(passed) / static_cast<double>(sampled);
}

/// How many ranges a membership pass over `n` candidates may fan out to (1 =
/// run serial). The filter is a read-only Bloom/IN-list probe per row, so
/// ranges share nothing; each builds its own kept list and the lists are
/// concatenated in range order, which is exactly the serial order. Gated the
/// same way as `for_row_ranges` — that helper itself wants a pre-sized
/// output, which a filtered selection cannot supply.
auto membership_ranges(const ExecutionContext& exec, std::size_t n) -> std::size_t {
    constexpr std::size_t kMaxRanges = 64;
    if (!exec.can_fan_out() || !exec.parallel_join_probe || n < exec.parallel_min_rows ||
        on_worker_pool_thread()) {
        return 1;
    }
    const std::size_t min_rows = std::max<std::size_t>(exec.parallel_min_rows, 1);
    const auto& pool = process_worker_pool();
    const std::size_t budget = exec.compute_budget();
    return std::min({std::clamp<std::size_t>(n / min_rows, 1, kMaxRanges), budget, pool.size()});
}

/// Fan the row-keep predicate out over `ranges` contiguous ranges of
/// `[0, n)`, appending each range's surviving `row_at(i)` values, then stitch
/// the per-range lists back in order.
template <typename KeyAt, typename RowAt>
auto keep_rows_parallel(std::size_t n, std::size_t ranges, const KeyColumn<KeyAt>& key,
                        const DynamicScanFilter& filter, const RowAt& row_at) -> Selection {
    std::vector<Selection> parts(ranges);
    const std::size_t grain = (n + ranges - 1) / ranges;
    auto batch = process_worker_pool().submit(ranges, [&](std::size_t r) {
        const std::size_t begin = r * grain;
        const std::size_t end = std::min(n, begin + grain);
        if (begin >= end) {
            return;
        }
        auto& part = parts[r];
        part.reserve(end - begin);
        for (std::size_t i = begin; i < end; ++i) {
            const std::size_t row = row_at(i);
            if (key_passes(key, filter, row)) {
                part.push_back(row);
            }
        }
    });
    batch.wait();
    std::size_t total = 0;
    for (const auto& part : parts) {
        total += part.size();
    }
    Selection kept;
    kept.reserve(total);
    for (const auto& part : parts) {
        kept.insert(kept.end(), part.begin(), part.end());
    }
    return kept;
}

/// AND the membership filter into an existing selection, in place. Skipped
/// (selection untouched) when the sample says it barely rejects.
template <typename KeyAt>
void apply_membership_filter(const KeyColumn<KeyAt>& key, const DynamicScanFilter& filter,
                             Selection& selected, const ExecutionContext& exec) {
    if (membership_pass_rate(key, filter, selected.size(), [&](std::size_t i) {
            return selected[i];
        }) > kMembershipPassRateCutoff) {
        return;
    }
    if (const std::size_t ranges = membership_ranges(exec, selected.size()); ranges >= 2) {
        selected = keep_rows_parallel(selected.size(), ranges, key, filter,
                                      [&](std::size_t i) { return selected[i]; });
        return;
    }
    const auto end = std::ranges::remove_if(selected, [&](std::size_t row) {
                         return !key_passes(key, filter, row);
                     }).begin();
    selected.erase(end, selected.end());
}

/// Build a selection straight from the membership filter (no static
/// conjuncts). nullopt = the filter barely rejects; caller should decode
/// densely instead.
template <typename KeyAt>
auto membership_selection(const KeyColumn<KeyAt>& key, const DynamicScanFilter& filter,
                          std::size_t rows, const ExecutionContext& exec)
    -> std::optional<Selection> {
    const auto sampled_rate =
        membership_pass_rate(key, filter, rows, [](std::size_t i) { return i; });
    if (sampled_rate > kMembershipPassRateCutoff) {
        return std::nullopt;
    }
    if (const std::size_t ranges = membership_ranges(exec, rows); ranges >= 2) {
        return keep_rows_parallel(rows, ranges, key, filter, [](std::size_t i) { return i; });
    }
    // One filter pass, not count-then-fill: a Bloom probe per key is the
    // expensive part here, and the sampled rate gives a good enough reserve
    // that push_back growth is rare.
    Selection selected;
    selected.reserve(
        std::min(rows, static_cast<std::size_t>(sampled_rate * 1.2 * static_cast<double>(rows)) +
                           kMembershipSampleMax));
    for (std::size_t row = 0; row < rows; ++row) {
        if (key_passes(key, filter, row)) {
            selected.push_back(row);
        }
    }
    return selected;
}

/// A literal string comparison or LIKE, possibly under `not`. An invalid
/// LIKE pattern takes the ordinary path so it reports the usual error.
auto as_string_predicate(const ir::Expr& expr, bool negated)
    -> std::optional<std::pair<std::string, StringScanFilter>> {
    if (const auto* logical = std::get_if<ir::LogicalExpr>(&expr.node)) {
        if (logical->op != ir::LogicalOp::Not || logical->left == nullptr) {
            return std::nullopt;
        }
        return as_string_predicate(*logical->left, !negated);
    }
    if (const auto* cmp = std::get_if<ir::CompareExpr>(&expr.node);
        cmp != nullptr && cmp->left != nullptr && cmp->right != nullptr &&
        cmp->float_comparison == ir::FloatComparison::IEEE &&
        (cmp->op == ir::CompareOp::Eq || cmp->op == ir::CompareOp::Ne)) {
        const auto* column = ir::as_column_ref(*cmp->left);
        const auto* literal = std::get_if<ir::Literal>(&cmp->right->node);
        if (column == nullptr) {
            column = ir::as_column_ref(*cmp->right);
            literal = std::get_if<ir::Literal>(&cmp->left->node);
        }
        const auto* value =
            literal == nullptr ? nullptr : std::get_if<std::string>(&literal->value);
        if (column == nullptr || column->lexical || value == nullptr) {
            return std::nullopt;
        }
        // Construct an exact matcher directly: %, _ and escapes are data in
        // a comparison literal.
        LikePattern exact;
        exact.text = *value;
        return std::pair{column->name,
                         StringScanFilter{.pattern = std::move(exact),
                                          .negated = negated != (cmp->op == ir::CompareOp::Ne)}};
    }
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr ||
        (call->callee != "like" && call->callee != "contains_fragments" &&
         call->callee != "regex_contains") ||
        call->args.size() != 2 || !call->named_args.empty()) {
        return std::nullopt;
    }
    const auto* column = call->args[0] == nullptr ? nullptr : ir::as_column_ref(*call->args[0]);
    const auto* pattern_expr =
        call->args[1] == nullptr ? nullptr : std::get_if<ir::Literal>(&call->args[1]->node);
    if (column == nullptr || pattern_expr == nullptr) {
        return std::nullopt;
    }
    const auto* pattern = std::get_if<std::string>(&pattern_expr->value);
    if (pattern == nullptr || (call->callee == "regex_contains" && !is_fragment_regex(*pattern))) {
        return std::nullopt;
    }
    auto compiled = compile_string_pattern(call->callee, *pattern);
    if (!compiled) {
        return std::nullopt;
    }
    return std::pair{column->name,
                     StringScanFilter{.pattern = std::move(*compiled), .negated = negated}};
}

}  // namespace

namespace {

/// The conjuncts with this execution's bound scalars resolved to literals, or
/// nullopt when none refers to one. The fused page-decoder filter takes only
/// literals, and the Polars adapter binds every pattern as a scalar
/// (Q13's `o_comment` filter decoded the column whole). A column of the same
/// name shadows a non-lexical reference, as in `bind_filter_constants`.
auto bind_scan_conjuncts(const std::vector<ir::Expr>& conjuncts, const ScalarRegistry* scalars,
                         const Table& schema) -> std::optional<std::vector<ir::Expr>> {
    const auto has_column = [&](const std::string& name) { return schema.find(name) != nullptr; };
    std::optional<std::vector<ir::Expr>> bound;
    for (std::size_t i = 0; i < conjuncts.size(); ++i) {
        auto one = bind_filter_constants(conjuncts[i], scalars, has_column);
        if (!one.has_value()) {
            continue;
        }
        if (!bound.has_value()) {
            bound = conjuncts;
        }
        (*bound)[i] = std::move(*one);
    }
    return bound;
}

}  // namespace

auto LazyTable::fusable_string_conjuncts(const std::vector<ir::Expr>& conjuncts,
                                         const std::set<std::string>& names,
                                         std::vector<FusedStringConjunct>& fused,
                                         std::vector<ir::Expr>& remaining) const -> bool {
    // Only the reader-backed sources implement the fused scan; the plain
    // `ColumnDecodeFn` constructor has no seam to offer it through.
    if (!reader_factory_) {
        return false;
    }

    // How many conjuncts read each column, so "read by nothing else" is a
    // lookup rather than a rescan per candidate.
    robin_hood::unordered_map<std::string, std::size_t> readers;
    std::vector<robin_hood::unordered_set<std::string>> refs(conjuncts.size());
    for (std::size_t i = 0; i < conjuncts.size(); ++i) {
        ir::collect_expr_column_refs(conjuncts[i], refs[i]);
        for (const auto& name : refs[i]) {
            ++readers[name];
        }
    }

    for (std::size_t i = 0; i < conjuncts.size(); ++i) {
        auto predicate = as_string_predicate(conjuncts[i], false);
        // The conjunct must read its column and nothing else, that column must
        // be a plain String in the source (a dictionary column decodes to
        // codes, which is already cheap and would be *slower* value by value),
        // and no one else may want it: not the projection, not another
        // conjunct, and not a past query that left it in the cache.
        if (predicate.has_value() && refs[i].size() == 1 && refs[i].contains(predicate->first) &&
            readers[predicate->first] == 1 && !names.contains(predicate->first) &&
            !cache_.contains(predicate->first)) {
            const auto* entry = schema_.find_entry(predicate->first);
            if (entry != nullptr && entry->column != nullptr &&
                std::holds_alternative<Column<std::string>>(*entry->column)) {
                fused.push_back(FusedStringConjunct{.column = std::move(predicate->first),
                                                    .filter = std::move(predicate->second)});
                continue;
            }
        }
        remaining.push_back(conjuncts[i]);
    }
    return !fused.empty();
}

auto LazyTable::scan_string_filters(const std::vector<FusedStringConjunct>& fused,
                                    const SourceUnit* unit, const ExecutionContext& exec,
                                    const Selection* within)
    -> std::expected<std::optional<Selection>, std::string> {
    auto* profile_entry = exec.execution_profile == nullptr
                              ? nullptr
                              : exec.execution_profile->stage("source string filter scan");
    const ExecutionProfileScope profile_scope(profile_entry, ProfilePhase::Source);

    auto reader = acquire_reader();
    if (!reader) {
        return std::unexpected(reader.error());
    }
    std::optional<Selection> selected;
    for (const auto& conjunct : fused) {
        const Selection* candidates =
            within != nullptr && selected.has_value() ? &*selected : within;
        auto part =
            (*reader)->string_filter_scan(conjunct.column, conjunct.filter, candidates, unit, exec);
        if (!part) {
            return std::unexpected(part.error());
        }
        if (!part->has_value()) {
            // No fused answer: all or nothing, since a partial one would drop
            // the conjuncts already consumed. The reader goes back to the pool
            // because the fallback is about to decode through it.
            release_reader(std::move(*reader));
            return std::optional<Selection>{};
        }
        if (within != nullptr || !selected.has_value()) {
            selected = std::move(**part);
            continue;
        }
        // Both are ascending source-row indices, so ANDing them is a merge.
        Selection both;
        both.reserve(std::min(selected->size(), (*part)->size()));
        std::ranges::set_intersection(*selected, **part, std::back_inserter(both));
        selected = std::move(both);
    }
    release_reader(std::move(*reader));
    return selected;
}

namespace {

/// The one-column table a dictionary predicate is evaluated on: the column's
/// name, its dictionary values as plain strings, and optionally a trailing null.
auto dictionary_table(const std::string& column, std::span<const std::string_view> values,
                      bool trailing_null) -> Table {
    const std::size_t rows = values.size() + (trailing_null ? 1 : 0);
    Column<std::string> strings;
    strings.reserve(rows);
    for (const std::string_view value : values) {
        strings.push_back(value);
    }
    if (trailing_null) {
        strings.push_back(std::string_view{});
    }
    Table table;
    if (trailing_null) {
        ValidityBitmap validity(rows, true);
        validity.set(rows - 1, false);
        table.add_column(column, std::move(strings), std::move(validity));
    } else {
        table.add_column(column, std::move(strings));
    }
    return table;
}

}  // namespace

void LazyTable::split_dictionary_conjuncts(const std::vector<ir::Expr>& conjuncts,
                                           const ScalarRegistry* scalars,
                                           std::vector<ir::Expr>& dictionary,
                                           std::vector<ir::Expr>& rest) const {
    const ExecutionContext serial{};
    for (const auto& conjunct : conjuncts) {
        robin_hood::unordered_set<std::string> refs;
        ir::collect_expr_column_refs(conjunct, refs);
        const auto* entry = refs.size() == 1 ? schema_.find_entry(*refs.begin()) : nullptr;
        bool fusable = entry != nullptr && entry->column != nullptr &&
                       std::holds_alternative<Column<Categorical>>(*entry->column) &&
                       !cache_.contains(*refs.begin()) && ir::is_subset_evaluable_expr(conjunct);
        if (fusable) {
            // Probe once before any scan: a type error must surface the way the
            // ordinary path reports it (so decline here, don't swallow it), and
            // rows that are null in the file are dropped by the scan, which is
            // only right when the predicate is not TRUE on null.
            const std::array<std::string_view, 1> probe_values{};
            const auto probe = filter_selection(dictionary_table(*refs.begin(), probe_values, true),
                                                {conjunct}, serial, scalars);
            fusable = probe.has_value() &&
                      std::ranges::find(*probe, std::size_t{1}) == probe->end();  // row 1 = null
        }
        (fusable ? dictionary : rest).push_back(conjunct);
    }
}

auto LazyTable::scan_dictionary_filters(const std::vector<ir::Expr>& conjuncts,
                                        const Selection* within, const ScalarRegistry* scalars,
                                        const ExecutionContext& exec, const SourceUnit* unit)
    -> std::expected<std::optional<Selection>, std::string> {
    auto* profile_entry = exec.execution_profile == nullptr
                              ? nullptr
                              : exec.execution_profile->stage("source dictionary filter scan");
    const ExecutionProfileScope profile_scope(profile_entry, ProfilePhase::Source);

    auto reader = acquire_reader();
    if (!reader) {
        return std::unexpected(reader.error());
    }
    std::optional<Selection> selected;
    for (const auto& conjunct : conjuncts) {
        robin_hood::unordered_set<std::string> refs;
        ir::collect_expr_column_refs(conjunct, refs);
        const std::string column = *refs.begin();
        // Evaluated on a dictionary or a batch of plain candidate values,
        // possibly from several workers at once: a serial context
        // keeps it off the pool. An error here (the probe in
        // split_dictionary_conjuncts makes one unlikely) cannot cross the pool,
        // so it is flagged and the whole answer discarded.
        std::atomic<bool> failed{false};
        const DictionaryPredicate keep = [&](std::span<const std::string_view> values) {
            std::vector<char> flags(values.size(), 0);
            const ExecutionContext serial{};
            auto passing = filter_selection(dictionary_table(column, values, false), {conjunct},
                                            serial, scalars);
            if (!passing) {
                failed.store(true, std::memory_order_relaxed);
                return flags;
            }
            for (const std::size_t i : *passing) {
                flags[i] = 1;
            }
            return flags;
        };
        // Each conjunct narrows the previous one's answer rather than building
        // its own and intersecting: candidates first, then this column's test.
        const Selection* candidates = selected.has_value() ? &*selected : within;
        auto part = (*reader)->dictionary_filter_scan(column, keep, candidates, unit, exec);
        if (!part) {
            return std::unexpected(part.error());
        }
        if (!part->has_value() || failed.load(std::memory_order_relaxed)) {
            release_reader(std::move(*reader));
            return std::optional<Selection>{};
        }
        selected = std::move(**part);
    }
    release_reader(std::move(*reader));
    return selected;
}

auto LazyTable::selection_for(const std::set<std::string>& output_names,
                              const std::vector<ir::Expr>& conjuncts, const ExecutionContext& exec,
                              const ScalarRegistry* scalars)
    -> std::expected<std::optional<Selection>, std::string> {
    if (conjuncts.empty()) {
        return std::optional<Selection>{};  // every row
    }

    // Conjuncts over a column nothing else reads are answered inside the page
    // decoder, so that column is never built. This is the mechanism a repeated
    // source currently loses entirely.
    std::vector<FusedStringConjunct> fused;
    std::vector<ir::Expr> unfused;
    std::optional<Selection> fused_selection;
    const auto bound_conjuncts = bind_scan_conjuncts(conjuncts, scalars, schema_);
    if (fusable_string_conjuncts(bound_conjuncts.has_value() ? *bound_conjuncts : conjuncts,
                                 output_names, fused, unfused)) {
        auto scan = scan_string_filters(fused, nullptr, exec);
        if (!scan) {
            return std::unexpected(scan.error());
        }
        fused_selection = std::move(*scan);
    }
    // A source that declined the fused scan answered nothing, so every conjunct
    // takes the ordinary path -- matching `project_where`.
    const std::vector<ir::Expr>& applied = fused_selection.has_value() ? unfused : conjuncts;

    std::optional<Selection> selected;
    if (!applied.empty()) {
        robin_hood::unordered_set<std::string> referenced;
        for (const auto& conjunct : applied) {
            ir::collect_expr_column_refs(conjunct, referenced);
        }
        auto predicates = decode_whole_columns(referenced, exec);
        if (!predicates) {
            return std::unexpected(predicates.error());
        }
        auto from_conjuncts = filter_selection(*predicates, applied, exec, scalars);
        if (!from_conjuncts) {
            return std::unexpected(from_conjuncts.error());
        }
        selected = std::move(*from_conjuncts);
    }

    if (fused_selection.has_value()) {
        if (!selected.has_value()) {
            selected = std::move(*fused_selection);
        } else {
            // Both are ascending source-row indices, so ANDing them is a merge.
            Selection both;
            both.reserve(std::min(selected->size(), fused_selection->size()));
            std::ranges::set_intersection(*selected, *fused_selection, std::back_inserter(both));
            selected = std::move(both);
        }
    }
    return selected;
}

auto LazyTable::project_where(const std::set<std::string>& names,
                              const std::vector<ir::Expr>& conjuncts, const ExecutionContext& exec,
                              const ScalarRegistry* scalars, const DynamicScanFilter* dynamic,
                              const std::string* dynamic_key) -> std::expected<Table, std::string> {
    auto out = decode_where(names, conjuncts, exec, scalars, dynamic, dynamic_key);
    if (out.has_value()) {
        claim_ordering(*out);
    }
    return out;
}

auto LazyTable::decode_where(const std::set<std::string>& names,
                             const std::vector<ir::Expr>& conjuncts, const ExecutionContext& exec,
                             const ScalarRegistry* scalars, const DynamicScanFilter* dynamic,
                             const std::string* dynamic_key) -> std::expected<Table, std::string> {
    const bool membership =
        dynamic != nullptr && dynamic_key != nullptr && dynamic->has_membership();
    if (conjuncts.empty() && !membership) {
        return project(names, exec);
    }

    // A literal range on one integer column can be decided by the reader while
    // it decodes that key, and its footer statistics skip whole row groups; what
    // the range does not express narrows the result afterwards. A source that
    // declines falls through to the established decode-and-filter path.
    if (reader_factory_ && !conjuncts.empty()) {
        StagedRows staged;
        auto answered =
            static_range_selection(conjuncts, names, membership, nullptr, exec, scalars, &staged);
        if (!answered) {
            return std::unexpected(answered.error());
        }
        if (answered->has_value()) {
            std::vector<std::string> wanted;
            for (const auto& field : schema_.columns) {
                if (names.contains(field.name)) {
                    wanted.push_back(field.name);
                }
            }
            return decode_answered(wanted, **answered, rows_, staged, nullptr, exec);
        }
    }

    // Fused path: the source evaluates the key filter inside its own decoder,
    // so the key column is never materialized whole-file. Only worth taking
    // when nothing else needs that column densely — a cached key means the
    // in-memory filter pass below is cheaper than re-reading pages.
    if (membership && conjuncts.empty() && (key_filter_scan_ != nullptr || reader_factory_) &&
        !cache_.contains(*dynamic_key)) {
        // When the key is itself an output, take its passing values from the
        // scan, which decoded them to test them, exactly as `project_where_unit`
        // does: decoding the key again for the selected rows decompressed its
        // pages a second time (unstreamed PDS-H q09's `l_partkey`: 22% more zstd
        // work than reading the query's columns once). Sources fill `values`
        // only for an Int64 key.
        const auto* key_schema = schema_.find(*dynamic_key);
        const bool reuse_key = names.contains(*dynamic_key) && key_schema != nullptr &&
                               std::holds_alternative<Column<std::int64_t>>(*key_schema);
        Column<std::int64_t> key_values;
        auto scan = scan_key_filter(*dynamic_key, *dynamic, nullptr, exec,
                                    reuse_key ? &key_values : nullptr);
        if (!scan) {
            return std::unexpected(scan.error());
        }
        if (scan->has_value()) {
            Selection selected = std::move(**scan);
            const bool all_rows = selected.size() == rows_;
            const bool have_keys =
                reuse_key && !selected.empty() && key_values.size() == selected.size();
            std::vector<std::string> wanted;
            for (const auto& field : schema_.columns) {
                if (names.contains(field.name) && !(have_keys && field.name == *dynamic_key)) {
                    wanted.push_back(field.name);
                }
            }
            if (!wanted.empty() || have_keys) {
                Table decoded;
                if (!wanted.empty()) {
                    auto columns =
                        decode_columns(wanted, all_rows ? nullptr : &selected, nullptr, exec);
                    if (!columns) {
                        return std::unexpected(columns.error());
                    }
                    if (columns->rows() != selected.size()) {
                        return std::unexpected(
                            "lazy source produced selected columns with the wrong row count");
                    }
                    decoded = std::move(*columns);
                }
                Table out;
                for (const auto& field : schema_.columns) {
                    if (!names.contains(field.name)) {
                        continue;
                    }
                    if (have_keys && field.name == *dynamic_key) {
                        // A null key fails the filter, so every value is valid.
                        out.add_column(field.name, std::exchange(key_values, {}));
                        continue;
                    }
                    const auto* entry = decoded.find_entry(field.name);
                    if (entry == nullptr) {
                        return std::unexpected("lazy source did not produce requested column '" +
                                               field.name + "'");
                    }
                    out.add_column_from(entry->name, *entry);
                }
                out.logical_rows = selected.size();
                return out;
            }
        }
        // No fused answer (unsupported type, or the filter stopped
        // rejecting): the ordinary decode-then-filter path below stands.
    }

    // A conjunct whose column the rest of the query never looks at does not
    // need that column at all — only its answer. Hand those to the source to
    // evaluate inside its decoder, and let the conjuncts they did not claim go
    // on being evaluated the ordinary way below. A source that declines gives
    // back no selection at all, and then every conjunct takes that path.
    std::vector<FusedStringConjunct> fused;
    std::vector<ir::Expr> unfused;
    std::optional<Selection> fused_selection;
    const auto bound_conjuncts = bind_scan_conjuncts(conjuncts, scalars, schema_);
    if (fusable_string_conjuncts(bound_conjuncts.has_value() ? *bound_conjuncts : conjuncts, names,
                                 fused, unfused)) {
        auto scan = scan_string_filters(fused, nullptr, exec);
        if (!scan) {
            return std::unexpected(scan.error());
        }
        fused_selection = std::move(*scan);
    }
    const std::vector<ir::Expr>& applied = fused_selection.has_value() ? unfused : conjuncts;

    robin_hood::unordered_set<std::string> referenced;
    for (const auto& conjunct : applied) {
        ir::collect_expr_column_refs(conjunct, referenced);
    }
    if (membership) {
        referenced.insert(*dynamic_key);
    }

    auto predicates_res = decode_whole_columns(referenced, exec);
    if (!predicates_res) {
        return std::unexpected(predicates_res.error());
    }
    const Table& predicates = *predicates_res;

    const auto key = membership ? membership_key_column(predicates, *dynamic_key, *dynamic)
                                : std::optional<AnyKeyColumn>{};

    std::optional<Selection> selected;
    if (!applied.empty()) {
        auto from_conjuncts = filter_selection(predicates, applied, exec, scalars);
        if (!from_conjuncts) {
            return std::unexpected(from_conjuncts.error());
        }
        selected = std::move(*from_conjuncts);
        if (key.has_value()) {
            std::visit(
                [&](const auto& k) { apply_membership_filter(k, *dynamic, *selected, exec); },
                *key);
        }
    } else if (membership && key.has_value()) {
        // nullopt here is the escape hatch (the filter barely rejects) or a
        // key with no `join_key_domain`; either way membership contributes
        // nothing and `selected` stays empty.
        selected = std::visit(
            [&](const auto& k) { return membership_selection(k, *dynamic, rows_, exec); }, *key);
    }

    if (fused_selection.has_value()) {
        if (!selected.has_value()) {
            selected = std::move(*fused_selection);
        } else {
            // Both are ascending source-row indices, so ANDing them is a merge.
            Selection both;
            both.reserve(std::min(selected->size(), fused_selection->size()));
            std::ranges::set_intersection(*selected, *fused_selection, std::back_inserter(both));
            selected = std::move(both);
        }
    }
    if (!selected.has_value()) {
        return project(names, exec);  // nothing left to filter by
    }
    const bool all_rows = selected->size() == rows_;

    std::vector<std::string> remaining;
    for (const auto& field : schema_.columns) {
        if (names.contains(field.name) && !referenced.contains(field.name)) {
            remaining.push_back(field.name);
        }
    }

    Table decoded_remaining;
    if (!remaining.empty()) {
        auto decoded = decode_columns(remaining, all_rows ? nullptr : &*selected, nullptr, exec);
        if (!decoded) {
            return std::unexpected(decoded.error());
        }
        decoded_remaining = std::move(*decoded);
        for (const auto& name : remaining) {
            if (decoded_remaining.find_entry(name) == nullptr) {
                return std::unexpected("lazy source did not produce requested column '" + name +
                                       "'");
            }
        }
        if (decoded_remaining.rows() != selected->size()) {
            return std::unexpected(
                "lazy source produced selected columns with the wrong row count");
        }
    }

    robin_hood::unordered_map<std::string, ColumnEntry> selected_columns;
    selected_columns.reserve(names.size());
    for (const auto& entry : predicates.columns) {
        if (!names.contains(entry.name)) {
            continue;
        }
        ColumnEntry gathered;
        gathered.name = entry.name;
        if (all_rows) {
            gathered.column = entry.column;
            gathered.validity = entry.validity;
        } else {
            gathered.column = std::make_shared<ColumnValue>(
                gather_column(*entry.column, selected->data(), selected->size(), &exec));
            if (entry.validity.has_value()) {
                const auto& source_validity = entry.validity.value();
                ValidityBitmap validity(selected->size(), true);
                for (std::size_t row = 0; row < selected->size(); ++row) {
                    validity.set(row, source_validity[(*selected)[row]]);
                }
                gathered.validity = Nullness::fresh(std::move(validity));
            }
        }
        selected_columns.insert_or_assign(gathered.name, std::move(gathered));
    }
    for (auto& entry : decoded_remaining.columns) {
        auto name = entry.name;
        selected_columns.insert_or_assign(std::move(name), std::move(entry));
    }

    Table out;
    for (const auto& field : schema_.columns) {
        if (!names.contains(field.name)) {
            continue;
        }
        const auto it = selected_columns.find(field.name);
        if (it == selected_columns.end()) {
            return std::unexpected("lazy source did not produce requested column '" + field.name +
                                   "'");
        }
        out.add_column_shared(it->second.name, it->second.column, it->second.validity);
    }
    out.logical_rows = selected->size();
    return out;
}

namespace {

/// Rows `[start, start + rows)` of `src` as a new column. Contiguous storage
/// (numbers, dates, decimals, categorical codes) is copied straight across;
/// the bit-packed Bool and the offset-based String take the gather kernel over
/// an index range instead. Either way `exec` splits the work as a gather would.
auto copy_row_range(const ColumnValue& src, std::size_t start, std::size_t rows,
                    const ExecutionContext* exec) -> ColumnValue {
    ColumnValue out = make_gather_column(src, rows);
    const bool copied = std::visit(
        [&](auto& dst) -> bool {
            using ColT = std::decay_t<decltype(dst)>;
            const auto& col = std::get<ColT>(src);
            if constexpr (std::is_same_v<ColT, Column<std::string>> ||
                          std::is_same_v<ColT, Column<bool>>) {
                return false;
            } else {
                if constexpr (std::is_same_v<ColT, Column<std::int64_t>>) {
                    if (col.is_compact_int32())
                        return false;
                }
                // Mutable access detaches, so take both pointers once, before
                // the ranges run.
                const auto* from = [&] {
                    if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                        return col.codes_data() + start;
                    } else {
                        return col.data() + start;
                    }
                }();
                auto* to = [&] {
                    if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                        return dst.codes_data();
                    } else {
                        return dst.data();
                    }
                }();
                for_row_ranges(exec, rows, [&](std::size_t lo, std::size_t hi) {
                    std::copy(from + lo, from + hi, to + lo);
                });
                return true;
            }
        },
        out);
    if (copied) {
        return out;
    }
    Selection idx(rows);
    // NOLINTNEXTLINE(modernize-use-ranges): Apple libc++ does not provide ranges::iota.
    std::iota(idx.begin(), idx.end(), start);
    return gather_column(src, idx.data(), rows, exec);
}

}  // namespace

auto LazyTable::project_unit(const std::set<std::string>& names, const SourceUnit& unit,
                             const ExecutionContext& exec) -> std::expected<Table, std::string> {
    std::vector<std::string> missing;
    for (const auto& field : schema_.columns) {
        if (names.contains(field.name) && !cache_.contains(field.name)) {
            missing.push_back(field.name);
        }
    }

    Table decoded;
    if (!missing.empty()) {
        auto res = decode_columns(missing, nullptr, &unit, exec);
        if (!res) {
            return std::unexpected(res.error());
        }
        decoded = std::move(*res);
        if (decoded.rows() != unit.rows) {
            return std::unexpected("lazy source produced a unit with the wrong row count");
        }
    }

    // A column another query already decoded whole is sliced rather than
    // re-read: the pages are gone from the equation, and the copy is exactly
    // this unit's rows.
    const auto slice_of = [&](const ColumnEntry& entry) -> ColumnEntry {
        ColumnEntry sliced;
        sliced.name = entry.name;
        sliced.column = std::make_shared<ColumnValue>(
            copy_row_range(*entry.column, unit.start, unit.rows, &exec));
        if (entry.validity.has_value()) {
            sliced.validity =
                Nullness::fresh(slice_validity_bits(*entry.validity, unit.start, unit.rows));
        }
        return sliced;
    };

    Table out;
    for (const auto& field : schema_.columns) {
        if (!names.contains(field.name)) {
            continue;
        }
        if (const auto cached = cache_.find(field.name); cached != cache_.end()) {
            auto sliced = slice_of(cached->second);
            out.add_column_shared(sliced.name, std::move(sliced.column),
                                  std::move(sliced.validity));
            continue;
        }
        const auto* entry = decoded.find_entry(field.name);
        if (entry == nullptr) {
            return std::unexpected("lazy source did not produce requested column '" + field.name +
                                   "'");
        }
        out.add_column_from(entry->name, *entry);
    }
    out.logical_rows = unit.rows;
    return out;
}

auto LazyTable::decode_unit_predicate_columns(
    const robin_hood::unordered_set<std::string>& referenced, const SourceUnit& unit,
    const ExecutionContext& exec) -> std::expected<Table, std::string> {
    // Deliberately NOT `decode_whole_columns`. That one caches what it decodes,
    // which is correct for a whole-file predicate column and wrong here: this
    // holds one unit's rows, and a fragment sitting in `cache_` would be
    // indistinguishable from a whole column to every later reader of it.
    std::set<std::string> names;
    for (const auto& name : referenced) {
        names.insert(name);
    }
    return project_unit(names, unit, exec);
}

auto LazyTable::project_where_unit(const std::set<std::string>& names,
                                   const std::vector<ir::Expr>& conjuncts, const SourceUnit& unit,
                                   const ExecutionContext& exec, const ScalarRegistry* scalars,
                                   const DynamicScanFilter* dynamic, const std::string* dynamic_key)
    -> std::expected<Table, std::string> {
    auto out = decode_where_unit(names, conjuncts, unit, exec, scalars, dynamic, dynamic_key);
    if (out.has_value()) {
        claim_ordering(*out);
    }
    return out;
}

auto LazyTable::decode_where_unit(const std::set<std::string>& names,
                                  const std::vector<ir::Expr>& conjuncts, const SourceUnit& unit,
                                  const ExecutionContext& exec, const ScalarRegistry* scalars,
                                  const DynamicScanFilter* dynamic, const std::string* dynamic_key)
    -> std::expected<Table, std::string> {
    const bool membership =
        dynamic != nullptr && dynamic_key != nullptr && dynamic->has_membership();
    if (conjuncts.empty() && !membership) {
        return project_unit(names, unit, exec);
    }

    if (reader_factory_ && !conjuncts.empty()) {
        StagedRows staged;
        auto answered =
            static_range_selection(conjuncts, names, membership, &unit, exec, scalars, &staged);
        if (!answered) {
            return std::unexpected(answered.error());
        }
        if (answered->has_value()) {
            std::vector<std::string> wanted;
            for (const auto& field : schema_.columns) {
                if (names.contains(field.name)) {
                    wanted.push_back(field.name);
                }
            }
            return decode_answered(wanted, **answered, unit.rows, staged, &unit, exec);
        }
    }

    // Everything below mirrors `project_where` step for step, with two
    // differences and no third: decodes carry `&unit`, and the selections the
    // source hands back (which are source-global) are rebased to unit-local
    // indices so the in-memory filtering and gathering code is untouched.
    const auto to_local = [&](Selection& selection) {
        if (unit.start == 0) {
            return;
        }
        for (auto& row : selection) {
            row -= unit.start;
        }
    };

    // Fused path: the source evaluates the key filter inside its own decoder,
    // for this unit's row groups only.
    if (membership && conjuncts.empty() && (key_filter_scan_ != nullptr || reader_factory_) &&
        !cache_.contains(*dynamic_key)) {
        // When the key is itself an output, take its passing values from the
        // scan, which decoded them to test them: decoding the key again for
        // the selected rows would decompress its pages a second time (a
        // streamed join input's key is always an output -- the join reads it).
        // Sources fill `values` only for an Int64 key.
        const auto* key_schema = schema_.find(*dynamic_key);
        const bool reuse_key = names.contains(*dynamic_key) && key_schema != nullptr &&
                               std::holds_alternative<Column<std::int64_t>>(*key_schema);
        Column<std::int64_t> key_values;
        auto scan =
            scan_key_filter(*dynamic_key, *dynamic, &unit, exec, reuse_key ? &key_values : nullptr);
        if (!scan) {
            return std::unexpected(scan.error());
        }
        if (scan->has_value()) {
            const Selection selected = std::move(**scan);  // source-global
            const bool all_rows = selected.size() == unit.rows;
            const bool have_keys =
                reuse_key && !selected.empty() && key_values.size() == selected.size();
            std::vector<std::string> wanted;
            for (const auto& field : schema_.columns) {
                if (names.contains(field.name) && !(have_keys && field.name == *dynamic_key)) {
                    wanted.push_back(field.name);
                }
            }
            if (!wanted.empty() || have_keys) {
                Table decoded;
                if (!wanted.empty()) {
                    auto columns =
                        decode_columns(wanted, all_rows ? nullptr : &selected, &unit, exec);
                    if (!columns) {
                        return std::unexpected(columns.error());
                    }
                    if (columns->rows() != selected.size()) {
                        return std::unexpected(
                            "lazy source produced selected columns with the wrong row count");
                    }
                    decoded = std::move(*columns);
                }
                Table out;
                for (const auto& field : schema_.columns) {
                    if (!names.contains(field.name)) {
                        continue;
                    }
                    if (have_keys && field.name == *dynamic_key) {
                        // A null key fails the filter, so every value is valid.
                        out.add_column(field.name, std::exchange(key_values, {}));
                        continue;
                    }
                    const auto* entry = decoded.find_entry(field.name);
                    if (entry == nullptr) {
                        return std::unexpected("lazy source did not produce requested column '" +
                                               field.name + "'");
                    }
                    out.add_column_from(entry->name, *entry);
                }
                out.logical_rows = selected.size();
                return out;
            }
        }
    }

    std::vector<FusedStringConjunct> fused;
    std::vector<ir::Expr> unfused;
    std::optional<Selection> fused_selection;
    const auto bound_conjuncts = bind_scan_conjuncts(conjuncts, scalars, schema_);
    if (fusable_string_conjuncts(bound_conjuncts.has_value() ? *bound_conjuncts : conjuncts, names,
                                 fused, unfused)) {
        auto scan = scan_string_filters(fused, &unit, exec);
        if (!scan) {
            return std::unexpected(scan.error());
        }
        fused_selection = std::move(*scan);
        if (fused_selection.has_value()) {
            to_local(*fused_selection);
        }
    }
    const std::vector<ir::Expr>& applied = fused_selection.has_value() ? unfused : conjuncts;

    robin_hood::unordered_set<std::string> referenced;
    for (const auto& conjunct : applied) {
        ir::collect_expr_column_refs(conjunct, referenced);
    }
    if (membership) {
        referenced.insert(*dynamic_key);
    }

    auto predicates_res = decode_unit_predicate_columns(referenced, unit, exec);
    if (!predicates_res) {
        return std::unexpected(predicates_res.error());
    }
    const Table& predicates = *predicates_res;

    const auto key = membership ? membership_key_column(predicates, *dynamic_key, *dynamic)
                                : std::optional<AnyKeyColumn>{};

    std::optional<Selection> selected;
    if (!applied.empty()) {
        auto from_conjuncts = filter_selection(predicates, applied, exec, scalars);
        if (!from_conjuncts) {
            return std::unexpected(from_conjuncts.error());
        }
        selected = std::move(*from_conjuncts);
        if (key.has_value()) {
            std::visit(
                [&](const auto& k) { apply_membership_filter(k, *dynamic, *selected, exec); },
                *key);
        }
    } else if (membership && key.has_value()) {
        selected = std::visit(
            [&](const auto& k) { return membership_selection(k, *dynamic, unit.rows, exec); },
            *key);
    }

    if (fused_selection.has_value()) {
        if (!selected.has_value()) {
            selected = std::move(*fused_selection);
        } else {
            Selection both;
            both.reserve(std::min(selected->size(), fused_selection->size()));
            std::ranges::set_intersection(*selected, *fused_selection, std::back_inserter(both));
            selected = std::move(both);
        }
    }
    if (!selected.has_value()) {
        return project_unit(names, unit, exec);  // nothing left to filter by
    }
    const bool all_rows = selected->size() == unit.rows;

    std::vector<std::string> remaining;
    for (const auto& field : schema_.columns) {
        if (names.contains(field.name) && !referenced.contains(field.name)) {
            remaining.push_back(field.name);
        }
    }

    Table decoded_remaining;
    if (!remaining.empty()) {
        // The source indexes rows file-globally, so hand it the selection
        // rebased back out of unit-local space.
        Selection global;
        if (!all_rows && unit.start != 0) {
            global.reserve(selected->size());
            for (const auto row : *selected) {
                global.push_back(row + unit.start);
            }
        }
        const Selection* pass = all_rows ? nullptr : (unit.start == 0 ? &*selected : &global);
        auto decoded = decode_columns(remaining, pass, &unit, exec);
        if (!decoded) {
            return std::unexpected(decoded.error());
        }
        decoded_remaining = std::move(*decoded);
        for (const auto& name : remaining) {
            if (decoded_remaining.find_entry(name) == nullptr) {
                return std::unexpected("lazy source did not produce requested column '" + name +
                                       "'");
            }
        }
        if (decoded_remaining.rows() != selected->size()) {
            return std::unexpected(
                "lazy source produced selected columns with the wrong row count");
        }
    }

    robin_hood::unordered_map<std::string, ColumnEntry> selected_columns;
    selected_columns.reserve(names.size());
    for (const auto& entry : predicates.columns) {
        if (!names.contains(entry.name)) {
            continue;
        }
        ColumnEntry gathered;
        gathered.name = entry.name;
        if (all_rows) {
            gathered.column = entry.column;
            gathered.validity = entry.validity;
        } else {
            gathered.column = std::make_shared<ColumnValue>(
                gather_column(*entry.column, selected->data(), selected->size(), &exec));
            if (entry.validity.has_value()) {
                const auto& source_validity = entry.validity.value();
                ValidityBitmap validity(selected->size(), true);
                for (std::size_t row = 0; row < selected->size(); ++row) {
                    validity.set(row, source_validity[(*selected)[row]]);
                }
                gathered.validity = Nullness::fresh(std::move(validity));
            }
        }
        selected_columns.insert_or_assign(gathered.name, std::move(gathered));
    }
    for (auto& entry : decoded_remaining.columns) {
        auto name = entry.name;
        selected_columns.insert_or_assign(std::move(name), std::move(entry));
    }

    Table out;
    for (const auto& field : schema_.columns) {
        if (!names.contains(field.name)) {
            continue;
        }
        const auto it = selected_columns.find(field.name);
        if (it == selected_columns.end()) {
            return std::unexpected("lazy source did not produce requested column '" + field.name +
                                   "'");
        }
        out.add_column_shared(it->second.name, it->second.column, it->second.validity);
    }
    out.logical_rows = selected->size();
    return out;
}

auto LazyTable::decode_whole_columns(const robin_hood::unordered_set<std::string>& referenced,
                                     const ExecutionContext& exec)
    -> std::expected<Table, std::string> {
    // Predicate columns are decoded whole-file (the selection needs every
    // row), so they are legitimate cache entries: reuse any already cached,
    // and cache the ones decoded here for later projections.
    std::vector<std::string> missing;
    missing.reserve(referenced.size());
    for (const auto& field : schema_.columns) {
        if (referenced.contains(field.name) && !cache_.contains(field.name)) {
            missing.push_back(field.name);
        }
    }
    if (!missing.empty()) {
        auto decoded = decode_columns(missing, nullptr, nullptr, exec);
        if (!decoded) {
            return std::unexpected(decoded.error());
        }
        for (auto& entry : decoded->columns) {
            auto name = entry.name;
            cache_.insert_or_assign(std::move(name), std::move(entry));
        }
        for (const auto& name : missing) {
            if (!cache_.contains(name)) {
                return std::unexpected("lazy source did not produce predicate column '" + name +
                                       "'");
            }
        }
    }

    Table out;
    for (const auto& field : schema_.columns) {
        if (!referenced.contains(field.name)) {
            continue;
        }
        const auto& entry = cache_.at(field.name);
        out.add_column_from(entry.name, entry);
    }
    out.logical_rows = rows_;
    if (!out.columns.empty() && out.rows() != rows_) {
        return std::unexpected("lazy source produced predicate columns with the wrong row count");
    }
    return out;
}

auto LazyTable::unit_selection_ready(const std::string& key_name) const -> bool {
    if (!reader_factory_ || cache_.contains(key_name)) {
        return false;
    }
    const auto* field = schema_.find_entry(key_name);
    return field != nullptr && std::holds_alternative<Column<std::int64_t>>(*field->column);
}

auto LazyTable::unit_key_selection_fallback(const std::vector<ir::Expr>& conjuncts,
                                            const ExecutionContext& exec,
                                            const ScalarRegistry* scalars,
                                            const std::string& key_name, const SourceUnit& unit)
    -> std::expected<std::optional<JoinKeySelection>, std::string> {
    robin_hood::unordered_set<std::string> referenced;
    for (const auto& conjunct : conjuncts) {
        ir::collect_expr_column_refs(conjunct, referenced);
    }
    referenced.insert(key_name);
    std::vector<std::string> names;
    for (const auto& field : schema_.columns) {
        if (referenced.contains(field.name)) {
            names.push_back(field.name);
        }
    }
    auto decoded = decode_columns(names, nullptr, &unit, exec);
    if (!decoded) {
        return std::unexpected(decoded.error());
    }
    const auto* entry = decoded->find_entry(key_name);
    if (entry == nullptr || !std::holds_alternative<Column<std::int64_t>>(*entry->column)) {
        return std::unexpected("lazy source: unit key column '" + key_name + "' is not Int64");
    }
    // Unit-local rows: every row, or the conjuncts' answer. No membership
    // filter -- the probe that consumes this is exact.
    Selection local;
    if (!conjuncts.empty()) {
        auto selected = filter_selection(*decoded, conjuncts, exec, scalars);
        if (!selected) {
            return std::unexpected(selected.error());
        }
        local = std::move(*selected);
    } else {
        local.resize(unit.rows);
        for (std::size_t row = 0; row < unit.rows; ++row) {
            local[row] = row;
        }
    }
    JoinKeySelection out;
    out.keys.name = key_name;
    if (local.size() == unit.rows) {
        out.keys.column = entry->column;
        out.keys.validity = entry->validity;
    } else {
        out.keys.column = std::make_shared<ColumnValue>(
            gather_column(*entry->column, local.data(), local.size(), &exec));
        if (entry->validity.has_value()) {
            ValidityBitmap validity(local.size(), true);
            gather_validity_range(validity, *entry->validity,
                                  std::span<const std::size_t>{local.data(), local.size()}, 0,
                                  local.size());
            out.keys.validity = Nullness::fresh(std::move(validity));
        }
    }
    out.selected.resize(local.size());
    for (std::size_t i = 0; i < local.size(); ++i) {
        out.selected[i] = unit.start + local[i];
    }
    return std::optional{std::move(out)};
}

auto LazyTable::project_rows(const std::set<std::string>& names, const Selection& selected,
                             const ExecutionContext& exec, const SourceUnit* unit)
    -> std::expected<Table, std::string> {
    // Every row of the decoded range: the whole source, or the whole unit.
    const bool all_rows = selected.size() == (unit != nullptr ? unit->rows : rows_);
    // Columns already cached whole-file (predicate columns, or another scan
    // instance's decode) are gathered in memory — re-reading their pages
    // through the selection would repeat work already paid for.
    std::vector<std::string> missing;
    for (const auto& field : schema_.columns) {
        if (names.contains(field.name) && !cache_.contains(field.name)) {
            missing.push_back(field.name);
        }
    }
    Table decoded;
    if (!missing.empty()) {
        auto res = decode_columns(missing, all_rows ? nullptr : &selected, unit, exec);
        if (!res) {
            return std::unexpected(res.error());
        }
        decoded = std::move(*res);
        if (decoded.rows() != selected.size()) {
            return std::unexpected(
                "lazy source produced selected columns with the wrong row count");
        }
    }
    Table out;
    for (const auto& field : schema_.columns) {
        if (!names.contains(field.name)) {
            continue;
        }
        if (const auto cached = cache_.find(field.name); cached != cache_.end()) {
            const auto& entry = cached->second;
            if (all_rows && unit == nullptr) {
                out.add_column_from(entry.name, entry);
            } else {
                auto column = std::make_shared<ColumnValue>(
                    gather_column(*entry.column, selected.data(), selected.size(), &exec));
                std::optional<ValidityBitmap> validity;
                if (entry.validity.has_value()) {
                    const auto& source_validity = entry.validity.value();
                    ValidityBitmap bits(selected.size(), true);
                    for (std::size_t row = 0; row < selected.size(); ++row) {
                        bits.set(row, source_validity[selected[row]]);
                    }
                    validity = std::move(bits);
                }
                out.add_column_shared(entry.name, std::move(column), std::move(validity));
            }
            continue;
        }
        const auto* entry = decoded.find_entry(field.name);
        if (entry == nullptr) {
            return std::unexpected("lazy source did not produce requested column '" + field.name +
                                   "'");
        }
        out.add_column_from(entry->name, *entry);
    }
    out.logical_rows = selected.size();
    claim_ordering(out);
    return out;
}

/// The columns `conjuncts` read from this source, when every one of them can be
/// staged through a selection cheaply -- nullopt when any cannot, and the
/// caller must not take the staged path at all.
///
/// The test is the column's WIDTH, not its selectivity. Reading a variable-width
/// column through a sparse selection is not proportionally cheaper: the reader
/// still walks the pages the selection skips through, and a dictionary-encoded
/// string still builds its dictionary per row group. So a staged read of one
/// costs about what the whole-file read costs, and the membership scan that
/// bought the selection goes unrepaid. q10 (`l_returnflag == "R"`) is exactly
/// that shape and measured +9.7% before this declined it.
///
/// Checked BEFORE the fused key scan runs, never after: deciding late would
/// mean paying for the scan and then falling back to the path that does not use
/// its answer.
auto LazyTable::stageable_conjunct_columns(const std::vector<ir::Expr>& conjuncts) const
    -> std::optional<std::set<std::string>> {
    robin_hood::unordered_set<std::string> named;
    for (const auto& conjunct : conjuncts) {
        ir::collect_expr_column_refs(conjunct, named);
    }
    std::set<std::string> names;
    for (const auto& field : schema_.columns) {
        if (!named.contains(field.name)) {
            continue;
        }
        if (std::holds_alternative<Column<std::string>>(*field.column) ||
            std::holds_alternative<Column<Categorical>>(*field.column)) {
            return std::nullopt;
        }
        names.insert(field.name);
    }
    if (names.empty()) {
        return std::nullopt;
    }
    return names;
}

/// AND `conjuncts` into a selection the fused key scan already produced,
/// decoding their columns THROUGH it rather than whole-file.
///
/// Late materialization applied to the predicate columns themselves: the
/// selection handed in came from a scan that abandons itself when it stops
/// rejecting, so it is already small, and reading a predicate column for those
/// rows beats reading it for the whole file to throw most of it away.
///
/// `filter_selection` answers in the staged table's own row numbers, so the
/// survivors are mapped back through `selected`. Both are ascending and the map
/// is monotone, so the result is ascending too -- which every consumer of a
/// Selection requires.
///
/// nullopt = the conjuncts reference no column of this source, which this shape
/// cannot stage; the caller keeps its whole-column path.
auto LazyTable::static_range_selection(const std::vector<ir::Expr>& conjuncts,
                                       const std::set<std::string>& names, bool exact_shape_only,
                                       const SourceUnit* unit, const ExecutionContext& exec,
                                       const ScalarRegistry* scalars, StagedRows* staged)
    -> std::expected<std::optional<Selection>, std::string> {
    auto range = split_static_range(conjuncts, schema_, scalars, &stats_);
    if (!range.has_value() || cache_.contains(range->column)) {
        return std::optional<Selection>{};  // a cached key is cheaper tested in memory
    }
    if (exact_shape_only && (!range->rest.empty() || names.contains(range->column))) {
        return std::optional<Selection>{};
    }
    std::vector<ir::Expr> dictionary_conjuncts;
    std::vector<ir::Expr> staged_conjuncts;
    std::vector<FusedStringConjunct> string_conjuncts;
    if (!range->rest.empty() && !stageable_conjunct_columns(range->rest).has_value()) {
        // A predicate-only Categorical can be tested on its dictionary and
        // codes. If the output also needs it, defer to the ordinary path so
        // the same column is read only once.
        split_dictionary_conjuncts(range->rest, scalars, dictionary_conjuncts, staged_conjuncts);
        for (const auto& conjunct : dictionary_conjuncts) {
            robin_hood::unordered_set<std::string> refs;
            ir::collect_expr_column_refs(conjunct, refs);
            if (names.contains(*refs.begin())) {
                return std::optional<Selection>{};
            }
        }
        std::vector<ir::Expr> unfused;
        const auto bound = bind_scan_conjuncts(staged_conjuncts, scalars, schema_);
        if (fusable_string_conjuncts(bound.has_value() ? *bound : staged_conjuncts, names,
                                     string_conjuncts, unfused)) {
            staged_conjuncts = std::move(unfused);
        }
        if ((dictionary_conjuncts.empty() && string_conjuncts.empty()) ||
            (!staged_conjuncts.empty() && !stageable_conjunct_columns(staged_conjuncts))) {
            return std::optional<Selection>{};
        }
    }
    // When the key is also an output column it is decoded a second time for the
    // rows that pass, so the scan has to reject more to pay for itself.
    if (names.contains(range->column)) {
        range->filter.footer_pass_rate_limit = 0.5;
    }
    auto scan = scan_key_filter(range->column, range->filter, unit, exec);
    if (!scan) {
        return std::unexpected(scan.error());
    }
    if (!scan->has_value()) {
        return std::optional<Selection>{};  // unsupported type, or nothing rejected
    }
    Selection selected = std::move(**scan);
    const auto* remainder = &range->rest;
    if (!selected.empty() && (!dictionary_conjuncts.empty() || !string_conjuncts.empty())) {
        if (!dictionary_conjuncts.empty()) {
            auto dictionary =
                scan_dictionary_filters(dictionary_conjuncts, &selected, scalars, exec, unit);
            if (!dictionary) {
                return std::unexpected(dictionary.error());
            }
            if (!dictionary->has_value()) {
                return std::optional<Selection>{};
            }
            selected = std::move(**dictionary);
        }
        if (!selected.empty() && !string_conjuncts.empty()) {
            auto strings = scan_string_filters(string_conjuncts, unit, exec, &selected);
            if (!strings) {
                return std::unexpected(strings.error());
            }
            if (!strings->has_value()) {
                return std::optional<Selection>{};
            }
            selected = std::move(**strings);
        }
        remainder = &staged_conjuncts;
    }
    if (remainder->empty()) {
        return std::optional{std::move(selected)};
    }
    // The ordinary filter still reports a type error in a remaining conjunct
    // when no rows pass the range or dictionary. Check the zero-row schema
    // here so the error still surfaces without decoding any columns.
    if (selected.empty()) {
        auto checked = filter_selection(schema_, *remainder, exec, scalars);
        if (!checked) {
            return std::unexpected(checked.error());
        }
        return std::optional{std::move(selected)};
    }
    return narrow_selection(selected, *remainder, exec, scalars, unit, staged);
}

auto LazyTable::narrow_selection(const Selection& selected, const std::vector<ir::Expr>& conjuncts,
                                 const ExecutionContext& exec, const ScalarRegistry* scalars,
                                 const SourceUnit* unit, StagedRows* staged)
    -> std::expected<std::optional<Selection>, std::string> {
    const auto names = stageable_conjunct_columns(conjuncts);
    if (!names.has_value()) {
        return std::optional<Selection>{};
    }
    if (selected.empty()) {
        return std::optional{Selection{}};
    }

    auto stage = project_rows(*names, selected, exec, unit);
    if (!stage) {
        return std::unexpected(stage.error());
    }
    auto local = filter_selection(*stage, conjuncts, exec, scalars);
    if (!local) {
        return std::unexpected(local.error());
    }
    Selection out;
    out.resize(local->size());
    for_row_ranges(&exec, local->size(), [&](std::size_t begin, std::size_t end) {
        for (std::size_t i = begin; i < end; ++i) {
            out[i] = selected[(*local)[i]];
        }
    });
    if (staged != nullptr) {
        staged->columns = std::move(*stage);
        staged->passed = std::move(*local);
    }
    return std::optional{std::move(out)};
}

auto LazyTable::decode_answered(const std::vector<std::string>& wanted, const Selection& selected,
                                std::size_t unit_rows, StagedRows& staged, const SourceUnit* unit,
                                const ExecutionContext& exec) -> std::expected<Table, std::string> {
    const bool all_rows = selected.size() == unit_rows;
    std::vector<std::string> decode;
    for (const auto& name : wanted) {
        if (staged.columns.find_entry(name) == nullptr) {
            decode.push_back(name);
        }
    }
    Table decoded;
    if (!decode.empty() || decode.size() == wanted.size()) {
        auto columns = decode_columns(decode, all_rows ? nullptr : &selected, unit, exec);
        if (!columns) {
            return std::unexpected(columns.error());
        }
        if (decode.size() == wanted.size()) {
            return std::move(*columns);
        }
        decoded = std::move(*columns);
    }
    Table out;
    for (const auto& name : wanted) {
        if (const auto* entry = decoded.find_entry(name); entry != nullptr) {
            out.add_column_from(entry->name, *entry);
            continue;
        }
        const auto* entry = staged.columns.find_entry(name);
        if (entry == nullptr) {
            return std::unexpected("lazy source did not produce requested column '" + name + "'");
        }
        ColumnEntry gathered;
        gathered.name = entry->name;
        gathered.column = std::make_shared<ColumnValue>(
            gather_column(*entry->column, staged.passed.data(), staged.passed.size(), &exec));
        if (entry->validity.has_value()) {
            const ValidityBitmap& source = entry->validity.value();
            ValidityBitmap validity(staged.passed.size(), true);
            for (std::size_t row = 0; row < staged.passed.size(); ++row) {
                validity.set(row, source[staged.passed[row]]);
            }
            gathered.validity = Nullness::fresh(std::move(validity));
        }
        out.add_column_from(gathered.name, gathered);
    }
    out.logical_rows = selected.size();
    return out;
}

auto LazyTable::join_key_selection(const std::vector<ir::Expr>& conjuncts,
                                   const ExecutionContext& exec, const ScalarRegistry* scalars,
                                   const DynamicScanFilter& dynamic, const std::string& key_name,
                                   const SourceUnit* unit)
    -> std::expected<std::optional<JoinKeySelection>, std::string> {
    if (!dynamic.has_membership()) {
        if (unit != nullptr) {
            return unit_key_selection_fallback(conjuncts, exec, scalars, key_name, *unit);
        }
        return std::optional<JoinKeySelection>{};
    }

    // Fused path: the source evaluates the key filter inside its own decoder,
    // one row group per worker, and the key column is never materialized
    // whole-file. Only the surviving key values are decoded at all.
    //
    // Static conjuncts do NOT disqualify this. They used to -- the condition
    // read `conjuncts.empty()`, copied from `project_where`, where a conjunct
    // really does need a different shape -- and the cost of that copy was paid
    // by exactly the queries whose probe scan is most selective. q03
    // (`l_shipdate > ...`) and q10 (`l_returnflag == "R"`) fell to the path
    // below, which decodes the whole 12M-row key column AND the whole predicate
    // column and then walks all 12M rows twice, serially, to reject most of
    // them. Here the fused scan answers membership first and the conjuncts are
    // evaluated through its selection, so every later step is sized by what
    // survived rather than by the file.
    //
    // A conjunct over a dictionary-encoded string column (q10's
    // `l_returnflag == "R"`, q19's `l_shipmode` list) used to send this whole
    // phase to the whole-column path below: strings are not stageable (see
    // `stageable_conjunct_columns`), and the alternative decoded the key and
    // the string column for every row. Instead it is decided on the column's
    // DICTIONARY, a handful of values per row group, and the source scans only
    // the codes (`scan_dictionary_filters`), testing only the rows the key scan
    // kept. Only the remaining conjuncts are staged.
    std::vector<ir::Expr> dictionary_conjuncts;
    std::vector<ir::Expr> staged_conjuncts;
    if (reader_factory_) {
        split_dictionary_conjuncts(conjuncts, scalars, dictionary_conjuncts, staged_conjuncts);
    } else {
        staged_conjuncts = conjuncts;
    }
    const std::vector<ir::Expr>& staged =
        dictionary_conjuncts.empty() ? conjuncts : staged_conjuncts;
    if ((key_filter_scan_ != nullptr || reader_factory_) && !cache_.contains(key_name) &&
        (staged.empty() || stageable_conjunct_columns(staged).has_value())) {
        // The scan decodes every passing key to test it; asking for those
        // values spares a second decode of the key column for the same rows
        // (q17 re-read l_partkey, 40% of its compressed bytes). Asked even
        // when a conjunct narrows the rows afterwards: the survivors' keys are
        // picked out of the scan's in memory, and that beat decoding them
        // again even on q03, whose conjunct keeps 1 in 20 key-scan rows (a
        // gate on "no conjunct follows" left q03/q07/q10/q21 2-7% slower).
        Column<std::int64_t> scanned_keys;
        auto scan = scan_key_filter(key_name, dynamic, unit, exec, &scanned_keys);
        if (!scan) {
            return std::unexpected(scan.error());
        }
        const bool have_keys = scan->has_value() && !scanned_keys.empty();
        // The key scan's own rows stay whole: `scanned_keys` is indexed by
        // them, and each narrowing step below builds a new selection anyway.
        Selection scan_rows;
        std::optional<Selection> narrowed_rows;
        bool fused = scan->has_value();
        if (fused) {
            scan_rows = std::move(**scan);
            if (!dictionary_conjuncts.empty()) {
                // The key scan's answer is the candidate list: the dictionary
                // test only looks at those rows, and its answer is the
                // intersection already.
                auto dict =
                    scan_dictionary_filters(dictionary_conjuncts, &scan_rows, scalars, exec, unit);
                if (!dict) {
                    return std::unexpected(dict.error());
                }
                if (dict->has_value()) {
                    narrowed_rows = std::move(**dict);
                } else {
                    fused = false;  // no fused answer: the old path below
                }
            }
        }
        if (fused && !staged.empty()) {
            auto rest = narrow_selection(narrowed_rows.has_value() ? *narrowed_rows : scan_rows,
                                         staged, exec, scalars, unit);
            if (!rest) {
                return std::unexpected(rest.error());
            }
            if (rest->has_value()) {
                narrowed_rows = std::move(**rest);
            } else {
                fused = false;  // conjuncts not evaluable here
            }
        }
        if (fused) {
            JoinKeySelection out;
            ColumnValue keys_value;
            if (have_keys) {
                if (scanned_keys.size() != scan_rows.size()) {
                    return std::unexpected(
                        "lazy source produced a key value count that differs from its rows");
                }
                keys_value = std::move(scanned_keys);
                if (narrowed_rows.has_value()) {
                    // Keep the survivors' keys: both lists ascend, and every
                    // survivor is one of the scan's rows. Each range of
                    // survivors finds where it starts in the scan's rows and
                    // walks forward from there, so the ranges run
                    // concurrently; a serial walk over all scan rows held 7
                    // cores idle on q03 (~25 ms).
                    const Selection& survivors = *narrowed_rows;
                    Selection positions;
                    positions.resize(survivors.size());
                    std::atomic<bool> missing{false};
                    for_row_ranges(
                        &exec, survivors.size(), [&](std::size_t begin, std::size_t end) {
                            if (begin >= end) {
                                return;
                            }
                            std::size_t j = static_cast<std::size_t>(
                                std::ranges::lower_bound(scan_rows, survivors[begin]) -
                                scan_rows.begin());
                            for (std::size_t i = begin; i < end; ++i) {
                                while (j < scan_rows.size() && scan_rows[j] != survivors[i]) {
                                    ++j;
                                }
                                if (j == scan_rows.size()) {
                                    missing.store(true, std::memory_order_relaxed);
                                    return;
                                }
                                positions[i] = j++;
                            }
                        });
                    if (missing.load(std::memory_order_relaxed)) {
                        return std::unexpected(
                            "lazy source narrowed to a row its key scan did not pass");
                    }
                    keys_value =
                        gather_column(keys_value, positions.data(), positions.size(), &exec);
                }
            }
            out.selected =
                narrowed_rows.has_value() ? std::move(*narrowed_rows) : std::move(scan_rows);
            if (have_keys) {
                out.keys.name = key_name;
                out.keys.column = std::make_shared<ColumnValue>(std::move(keys_value));
                return std::optional{std::move(out)};
            }
            auto keys = project_rows({key_name}, out.selected, exec, unit);
            if (!keys) {
                return std::unexpected(keys.error());
            }
            const auto* entry = keys->find_entry(key_name);
            if (entry == nullptr || !std::holds_alternative<Column<std::int64_t>>(*entry->column)) {
                return std::optional<JoinKeySelection>{};
            }
            out.keys = *entry;
            return std::optional{std::move(out)};
        }
        // No fused answer (unsupported key type, or the filter stopped
        // rejecting and the scan abandoned): the whole-column path stands.
    }
    if (unit != nullptr) {
        return unit_key_selection_fallback(conjuncts, exec, scalars, key_name, *unit);
    }

    robin_hood::unordered_set<std::string> referenced;
    for (const auto& conjunct : conjuncts) {
        ir::collect_expr_column_refs(conjunct, referenced);
    }
    referenced.insert(key_name);

    auto predicates_res = decode_whole_columns(referenced, exec);
    if (!predicates_res) {
        return std::unexpected(predicates_res.error());
    }
    const Table& predicates = *predicates_res;

    // Int64 keys only, as on the fused path above: the two-phase probe this
    // feeds has not been widened to the other `join_key_domain` types, which
    // still get their membership filter through `project_where`.
    const auto any_key = membership_key_column(predicates, key_name, dynamic);
    const auto* key = any_key.has_value()
                          ? std::get_if<KeyColumn<ElementKeyAt<std::int64_t>>>(&*any_key)
                          : nullptr;
    if (key == nullptr) {
        return std::optional<JoinKeySelection>{};
    }

    JoinKeySelection out;
    if (!conjuncts.empty()) {
        auto selected = filter_selection(predicates, conjuncts, exec, scalars);
        if (!selected) {
            return std::unexpected(selected.error());
        }
        apply_membership_filter(*key, dynamic, *selected, exec);
        out.selected = std::move(*selected);
    } else {
        auto from_membership = membership_selection(*key, dynamic, rows_, exec);
        if (!from_membership.has_value()) {
            return std::optional<JoinKeySelection>{};  // escape hatch
        }
        out.selected = std::move(*from_membership);
    }

    // Gather the key values for the selected rows from the cached whole
    // column.
    const auto* entry = predicates.find_entry(key_name);
    out.keys.name = key_name;
    if (out.selected.size() == rows_) {
        out.keys.column = entry->column;
        out.keys.validity = entry->validity;
    } else {
        out.keys.column = std::make_shared<ColumnValue>(
            gather_column(*entry->column, out.selected.data(), out.selected.size(), &exec));
        if (entry->validity.has_value()) {
            ValidityBitmap validity(out.selected.size(), true);
            for (std::size_t row = 0; row < out.selected.size(); ++row) {
                validity.set(row, (*entry->validity)[out.selected[row]]);
            }
            out.keys.validity = Nullness::fresh(std::move(validity));
        }
    }
    return std::optional{std::move(out)};
}

auto LazyTable::materialize(const ExecutionContext& exec) -> std::expected<Table, std::string> {
    std::set<std::string> names;
    for (const auto& entry : schema_.columns) {
        names.insert(entry.name);
    }
    return project(names, exec);
}

}  // namespace ibex::runtime
