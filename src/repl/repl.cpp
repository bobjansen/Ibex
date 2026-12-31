// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/text.hpp>
#include <ibex/core/time.hpp>
#include <ibex/format.hpp>
#include <ibex/ir/builder.hpp>
#include <ibex/ir/canonicalize.hpp>
#include <ibex/ir/cardinality.hpp>
#include <ibex/ir/distinct_key_reduction.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/extern_sources.hpp>
#include <ibex/ir/group_key_reduction.hpp>
#include <ibex/ir/join_predicate_keys.hpp>
#include <ibex/ir/join_pushdown.hpp>
#include <ibex/ir/join_reorder.hpp>
#include <ibex/ir/join_semi_reduction.hpp>
#include <ibex/ir/model_accessors.hpp>
#include <ibex/ir/no_answer.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/null_flag_aggregates.hpp>
#include <ibex/ir/optimizer.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/ir/probed_key_restriction.hpp>
#include <ibex/ir/replayable.hpp>
#include <ibex/ir/required_columns.hpp>
#include <ibex/ir/scan_predicates.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/ir/sort_key_reduction.hpp>
#include <ibex/parser/ast.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/names.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/parser/resource_functions.hpp>
#include <ibex/parser/scalar_bindings.hpp>
#include <ibex/parser/script_passes.hpp>
#include <ibex/repl/plugin_loader.hpp>
#include <ibex/repl/repl.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/interrupt.hpp>
#include <ibex/runtime/lazy_table.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/poison_inject.hpp>
#include <ibex/runtime/rng.hpp>
#include <ibex/runtime/table_format.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/warnings.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <expected>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <ranges>

// NOLINTNEXTLINE(modernize-deprecated-headers) // Required for sigaction, sigemptyset, etc
#include <signal.h>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "runtime/physical_plan.hpp"
#ifdef _WIN32
#define NOMINMAX
#include <io.h>
#include <windows.h>
#else
#include <dlfcn.h>
// NOLINTNEXTLINE(modernize-deprecated-headers, misc-include-cleaner) // Required for strdup.
#include <string.h>
#endif
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <optional>
#include <robin_hood.h>
#include <set>
#include <span>
#include <streambuf>
#include <string>
#include <system_error>
#include <variant>

#include "eager_projection.hpp"
#include "lazy_head.hpp"
#include "line_editing.hpp"

namespace ibex::repl {

namespace {

using line_editing::CompletionContext;
using line_editing::configure_line_editing;
using line_editing::load_history_file;
using line_editing::read_repl_line;
using line_editing::ReadLineStatus;
using line_editing::resolve_history_path;
using line_editing::save_history_file;
using line_editing::set_completion_context;

/// `on a == b` as a hash join where it means the same thing
/// (`ir::equality_predicates_to_join_keys`), warning about each equality join
/// it has to leave as a nested loop. First of the schema-aware join rewrites:
/// the ones after it act only on keyed joins.
auto equality_joins_as_keys(ir::NodePtr plan, const ir::SourceSchemas& schemas) -> ir::NodePtr {
    auto rewritten = ir::equality_predicates_to_join_keys(std::move(plan), schemas);
    for (const auto& warning : rewritten.warnings) {
        runtime::warn(warning);
    }
    return std::move(rewritten.plan);
}

/// The partial calls in a statement's plan, as lowered, that state no
/// fallback and are not proved to have an answer (SPEC.md 7.1,
/// migration step 3), as one error message (empty when there are none).
auto calls_without_answer_error(const ir::Node& plan, const ir::SourceSchemas& schemas)
    -> std::string {
    std::string message;
    for (const auto& found : ir::calls_without_answer(plan, schemas)) {
        message += (message.empty() ? "" : "\n") + found;
    }
    return message;
}

/// A `let` of a table expression held as its plan rather than its value
/// (SPEC.md 1.5): each statement that reads the name has the plan inlined, so
/// the whole query is planned and streamed as one, and nothing runs until
/// something reads it. The plan scans only `__let` aliases, captured when the
/// `let` ran, so rebinding a name it read leaves it alone. See
/// `try_bind_plan_let`.
struct PlanBinding {
    std::shared_ptr<const ir::Node> plan;
    ir::SchemaInfo schema;
};

/// Table bindings held unread: sources that decode columns selectively (the
/// map itself), and plan bindings (`plans`), which ride in the same registry
/// because every evaluator already threads it.
///
/// Kept beside `TableRegistry` rather than inside it: a lookup site that has
/// not been taught about laziness then fails loudly with "unknown table"
/// instead of quietly receiving a table missing the columns nobody asked for.
/// A binding lives in exactly one registry; `erase` drops a name from both
/// halves of this one.
class LazyTableRegistry : public robin_hood::unordered_map<std::string, runtime::LazyTablePtr> {
   public:
    using Sources = robin_hood::unordered_map<std::string, runtime::LazyTablePtr>;
    using Sources::erase;
    using Sources::Sources;
    // Deliberately hides the map's own: a name must leave both halves.
    // NOLINTNEXTLINE(bugprone-derived-method-shadowing-base-method)
    auto erase(const std::string& name) -> std::size_t {
        declared.erase(name);
        return plans.erase(name) + Sources::erase(name);
    }

    robin_hood::unordered_map<std::string, PlanBinding> plans;
    /// What the program states about a table or source bound by name (its
    /// typed `let`, or the schema of the plan that made it): attached to the
    /// observed schema so that the no-answer check rests on it and not on the
    /// data (`ir::SchemaInfo::declared`).
    robin_hood::unordered_map<std::string, std::shared_ptr<const ir::SchemaInfo>> declared;
    /// The `__let` aliases bound, in whichever registry, so that ending a
    /// statement need not look through every table for them.
    std::vector<std::string> aliases;
};

/// Hidden names a plan binding's captured tables and sources live under.
constexpr std::string_view kPlanAliasPrefix = "__let";

[[nodiscard]] auto is_plan_alias(std::string_view name) -> bool {
    return name.starts_with(kPlanAliasPrefix);
}

/// Every source name `node` scans, nested plans included (a Construct column,
/// an Update tuple field: the set `splice_shared_plan` walks).
// NOLINTNEXTLINE(misc-no-recursion)
void collect_scan_names(const ir::Node& node, std::set<std::string>& out) {
    if (node.kind() == ir::NodeKind::Scan) {
        out.insert(ir::node_cast<ir::ScanNode>(node).source_name());
    }
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            collect_scan_names(*child, out);
        }
    }
    if (node.kind() == ir::NodeKind::Construct) {
        for (const auto& column : ir::node_cast<ir::ConstructNode>(node).columns()) {
            if (column.expr_node != nullptr) {
                collect_scan_names(*column.expr_node, out);
            }
        }
    }
    if (node.kind() == ir::NodeKind::Update) {
        for (const auto& field : ir::node_cast<ir::UpdateNode>(node).tuple_fields()) {
            if (field.source != nullptr) {
                collect_scan_names(*field.source, out);
            }
        }
    }
}

/// The poisoned columns of each bound table `plan` scans, for
/// `ir::mark_poison_carrying`.
auto source_poison(const ir::Node& plan, const runtime::TableRegistry& tables) -> ir::SourcePoison {
    ir::SourcePoison found;
    std::set<std::string> scanned;
    collect_scan_names(plan, scanned);
    for (const auto& name : scanned) {
        const auto it = tables.find(name);
        if (it == tables.end()) {
            continue;
        }
        for (const auto& entry : it->second.columns) {
            if (entry.validity.poisoned()) {
                found[name].insert(entry.name);
            }
        }
    }
    return found;
}

/// Point every scan of a key of `to` at its value.
// NOLINTNEXTLINE(misc-no-recursion)
void rename_scans(ir::NodePtr& node, const std::map<std::string, std::string>& to) {
    if (node == nullptr) {
        return;
    }
    if (node->kind() == ir::NodeKind::Scan) {
        if (const auto it = to.find(ir::node_cast<ir::ScanNode>(*node).source_name());
            it != to.end()) {
            node = std::make_unique<ir::ScanNode>(node->id(), it->second);
        }
        return;
    }
    for (auto& child : node->mutable_children()) {
        rename_scans(child, to);
    }
    if (node->kind() == ir::NodeKind::Construct) {
        for (auto& column : ir::node_cast<ir::ConstructNode>(*node).mutable_columns()) {
            rename_scans(column.expr_node, to);
        }
    }
    if (node->kind() == ir::NodeKind::Update) {
        for (auto& field : ir::node_cast<ir::UpdateNode>(*node).mutable_tuple_fields()) {
            rename_scans(field.source, to);
        }
    }
}

/// Drop unused plan aliases and decoded columns. A newly bound source may
/// already have decoded columns to validate its schema. Let the following
/// statement reuse those columns, then release them like any other scan.
void end_statement(runtime::TableRegistry& tables, LazyTableRegistry& lazy_tables,
                   const runtime::LazyTablePtr& newly_bound = {}) {
    if (!lazy_tables.aliases.empty()) {
        std::set<std::string> scanned;
        for (const auto& [name, binding] : lazy_tables.plans) {
            collect_scan_names(*binding.plan, scanned);
        }
        std::erase_if(lazy_tables.aliases, [&](const std::string& alias) {
            if (scanned.contains(alias)) {
                return false;
            }
            tables.erase(alias);
            lazy_tables.erase(alias);
            return true;
        });
    }
    for (const auto& [name, lazy] : lazy_tables) {
        if (lazy != newly_bound) {
            lazy->clear_cache();
        }
    }
}
/// Resource bindings (`let db = adbc::connect(...)`). Only statement-level code
/// in `execute_statements` sees this registry, never the expression
/// evaluators, which is what keeps resources out of query expressions and
/// function bodies. A binding lives in exactly one registry.
using ResourceRegistry = robin_hood::unordered_map<std::string, runtime::ResourcePtr>;

/// Decode exactly the columns `needed` from one lazy source, applying its
/// pushable scan predicate when `filter_applied`. The single place both
/// execution paths (a REPL statement and the whole-script driver) turn a lazy
/// binding into a Table, so a filtered decode cannot silently diverge between
/// them. `scalars` is non-null only on the statement path, where a pushed
/// conjunct may reference a bound scalar.
[[nodiscard]] auto decode_demanded_lazy_source(runtime::LazyTable& lazy,
                                               const ir::ColumnDemand& needed, bool filter_applied,
                                               const std::vector<ir::Expr>& conjuncts,
                                               const runtime::ExecutionContext& exec,
                                               const runtime::ScalarRegistry* scalars = nullptr)
    -> std::expected<runtime::Table, std::string> {
    if (filter_applied) {
        std::set<std::string> names = needed.names;
        if (needed.all) {
            for (const auto& field : lazy.schema().columns) {
                names.insert(field.name);
            }
        }
        return lazy.project_where(names, conjuncts, exec, scalars);
    }
    return needed.all ? lazy.materialize(exec) : lazy.project(needed.names, exec);
}

/// Decode only the first `limit` rows of `needed` from an unfiltered lazy
/// source (see `ir::scan_row_limits`). A selected decode touches only the
/// units those rows lie in, so `t[head 5]` over PDS-H lineitem reads one row
/// group rather than the whole 60M-row file, and leaves the source's column
/// cache alone -- a fragment must not answer a later whole-column read.
[[nodiscard]] auto decode_leading_lazy_rows(runtime::LazyTable& lazy,
                                            const ir::ColumnDemand& needed, std::size_t limit,
                                            const runtime::ExecutionContext& exec)
    -> std::expected<runtime::Table, std::string> {
    std::set<std::string> names = needed.names;
    if (needed.all) {
        for (const auto& field : lazy.schema().columns) {
            names.insert(field.name);
        }
    }
    runtime::Selection leading(std::min(limit, lazy.rows()));
    // NOLINTNEXTLINE(modernize-use-ranges): Because Apple libc++
    std::iota(leading.begin(), leading.end(), std::size_t{0});
    return lazy.project_rows(names, leading, exec);
}

/// The pushable scan predicates of a plan, and which of them belong to a lazy
/// source and so have been absorbed out of the tree.
struct AbsorbedScanFilters {
    ir::ScanPredicateMap predicates;  ///< every source's pushable conjuncts
    std::set<std::string> applied;    ///< the subset that is a lazy source
};

/// Compute `plan`'s pushable scan predicates, mark the ones that name a lazy
/// source as absorbed, and rewrite `plan` to drop exactly those Filter nodes so
/// column demand is computed on the reduced tree. The shared front half of both
/// REPL execution paths' projection pushdown.
[[nodiscard]] auto absorb_lazy_scan_filters(ir::NodePtr& plan,
                                            const std::function<bool(const std::string&)>& is_lazy)
    -> AbsorbedScanFilters {
    AbsorbedScanFilters out{.predicates = ir::scan_predicates(*plan), .applied = {}};
    for (const auto& [name, conjuncts] : out.predicates) {
        if (is_lazy(name)) {
            out.applied.insert(name);
        }
    }
    if (!out.applied.empty()) {
        plan = ir::remove_applied_scan_filters(std::move(plan), out.applied);
    }
    return out;
}

/// Decode every lazy source named in `demand` into `registry`, each narrowed to
/// its demanded columns with its absorbed scan filter applied. `skip` lets the
/// whole-script driver exclude the scans it has already registered as
/// deferred-probe or streaming; the statement path passes none. The shared back
/// half of both REPL execution paths' projection pushdown.
[[nodiscard]] auto decode_demanded_lazy_sources(
    const std::map<std::string, ir::ColumnDemand>& demand, const AbsorbedScanFilters& absorbed,
    const std::function<runtime::LazyTable*(const std::string&)>& resolve_lazy,
    const runtime::ExecutionContext& exec, const runtime::ScalarRegistry* scalars,
    runtime::TableRegistry& registry, const std::map<std::string, std::size_t>& row_limits,
    const std::function<bool(const std::string&)>& skip = {}) -> std::expected<void, std::string> {
    // Group by the binding each name resolves to, not by the name itself.
    // `isolate_filtered_scan_instances` gives the occurrences of one repeatedly
    // scanned source separate names so each can keep its own predicate; they all
    // resolve to the same `LazyTable`, and decoding them independently would
    // read the file once per occurrence -- worse than the pooled decode the
    // split replaced.
    std::map<runtime::LazyTable*, std::vector<const std::string*>> by_binding;
    for (const auto& [name, needed] : demand) {
        if (skip && skip(name)) {
            continue;
        }
        auto* lazy = resolve_lazy(name);
        if (lazy == nullptr) {
            continue;  // an ordinary table, not a deferred one
        }
        by_binding[lazy].push_back(&name);
    }

    for (const auto& [lazy, names] : by_binding) {
        const auto conjuncts_of = [&](const std::string& name) -> std::vector<ir::Expr> {
            return absorbed.applied.contains(name) ? absorbed.predicates.at(name)
                                                   : std::vector<ir::Expr>{};
        };

        if (names.size() == 1) {
            const auto& name = *names.front();
            auto conjuncts = conjuncts_of(name);
            auto* source = lazy;
            auto pruned = lazy->pruned(conjuncts, scalars);
            if (pruned.has_value()) {
                source = pruned->source.get();
                conjuncts = std::move(pruned->conjuncts);
            }
            const auto limit = row_limits.find(name);
            auto table =
                conjuncts.empty() && limit != row_limits.end()
                    ? decode_leading_lazy_rows(*source, demand.at(name), limit->second, exec)
                    : decode_demanded_lazy_source(*source, demand.at(name), !conjuncts.empty(),
                                                  conjuncts, exec, scalars);
            if (!table.has_value()) {
                return std::unexpected(table.error());
            }
            registry.insert_or_assign(name, std::move(table.value()));
            continue;
        }

        // Several occurrences of one binding. Decode the union of what they
        // OUTPUT exactly once -- `project` caches, so the per-occurrence
        // `project_rows` below gathers those columns in memory rather than
        // re-reading their pages. A column only a filter reads stays out of the
        // union, so it is never materialized and `selection_for` can answer it
        // inside the page decoder, which is the whole point.
        std::set<std::string> union_names;
        bool union_all = false;
        for (const auto* name : names) {
            const auto& needed = demand.at(*name);
            union_all = union_all || needed.all;
            union_names.insert(needed.names.begin(), needed.names.end());
        }
        if (union_all) {
            for (const auto& field : lazy->schema().columns) {
                union_names.insert(field.name);
            }
        }
        if (auto shared = lazy->project(union_names, exec); !shared.has_value()) {
            return std::unexpected(shared.error());
        }

        for (const auto* name : names) {
            const auto& needed = demand.at(*name);
            const std::set<std::string> wanted = needed.all ? union_names : needed.names;
            auto selected = lazy->selection_for(wanted, conjuncts_of(*name), exec, scalars);
            if (!selected.has_value()) {
                return std::unexpected(selected.error());
            }
            auto table = selected->has_value() ? lazy->project_rows(wanted, **selected, exec)
                                               : lazy->project(wanted, exec);
            if (!table.has_value()) {
                return std::unexpected(table.error());
            }
            registry.insert_or_assign(*name, std::move(table.value()));
        }
    }
    return {};
}

/// Prove a plan's ascriptions and join keys against `schemas`, then fold every
/// proven ascription into its Scan so no later pass has to special-case an
/// `Ascribe` node. Both REPL execution paths run exactly this before their
/// schema-aware rewrites and column-demand computation.
[[nodiscard]] auto check_and_fuse_ascriptions(ir::NodePtr& plan, const ir::SourceSchemas& schemas)
    -> std::expected<void, std::string> {
    if (auto ok = ir::check_ascriptions(*plan, schemas); !ok.has_value()) {
        return std::unexpected(ok.error());
    }
    plan = ir::fuse_checked_ascriptions(std::move(plan));
    if (auto err = ir::check_joins(*plan, schemas)) {
        return std::unexpected(*err);
    }
    return {};
}

std::atomic_bool verbose_logging{false};

template <typename... Args>
void debug_log(ibex::formatting::format_string<Args...> format, Args&&... args) {
    if (verbose_logging.load(std::memory_order_relaxed)) {
        std::clog << ibex::formatting::format(format, std::forward<Args>(args)...) << '\n';
    }
}
using FunctionSourceRegistry = robin_hood::unordered_map<std::string, std::string>;
using DeclarationDocRegistry = robin_hood::unordered_map<std::string, std::string>;
using EvalValue = std::variant<runtime::Table, runtime::ScalarValue, runtime::ColumnValue>;

// Programmatic users can observe the value which the terminal REPL would
// render. It is thread-local so a future server with worker threads does not
// accidentally hand a result to another request.
auto active_execution_result() -> ExecutionResult*& {
    static thread_local ExecutionResult* result = nullptr;
    return result;
}

// Whether values are formatted to text. Off for a programmatic caller that
// reads ExecutionResult itself (ReplSession::ExecuteOptions::render).
auto render_results() -> bool& {
    static thread_local bool render = true;
    return render;
}

// Statements stream by default: a table expression runs through the script
// planner's deferred and streaming scans, as a script does, rather than
// decoding each lazy source whole into one chunk. `ExecuteOptions` can opt out.
auto plan_table_expressions() -> bool& {
    static thread_local bool enabled = true;
    return enabled;
}

// `ExecuteOptions::chunk_sink`. Armed while the session's own batch runs its
// last statement, so an import's last statement or an earlier `let` never
// reaches it, and taken only by the plan of that statement's own expression
// (`target`): one evaluated for it, such as a function's table argument, is
// another expression and materializes.
struct ResultChunkSink {
    const runtime::TableChunkSink* sink = nullptr;
    const std::vector<parser::Stmt>* batch = nullptr;  // the session's batch
    const parser::Expr* target = nullptr;              // while armed
    bool used = false;
};
auto result_chunk_sink() -> ResultChunkSink& {
    static thread_local ResultChunkSink state;
    return state;
}

// The value of the `let` being bound, while it is evaluated: its table keeps
// its poison (SPEC.md 7.1, step 1b.3), which the binding
// then holds for each read to collect what it reaches (`bind_table_let`).
// Only the plan of that expression itself keeps it; one evaluated for it,
// such as a function's table argument, is another expression and collects.
auto let_value_keeping_poison() -> const parser::Expr*& {
    static thread_local const parser::Expr* target = nullptr;
    return target;
}

class KeepPoisonOf {
   public:
    explicit KeepPoisonOf(const parser::Expr& value) : previous_(let_value_keeping_poison()) {
        let_value_keeping_poison() = &value;
    }
    ~KeepPoisonOf() { let_value_keeping_poison() = previous_; }
    KeepPoisonOf(const KeepPoisonOf&) = delete;
    auto operator=(const KeepPoisonOf&) -> KeepPoisonOf& = delete;
    KeepPoisonOf(KeepPoisonOf&&) = delete;
    auto operator=(KeepPoisonOf&&) -> KeepPoisonOf& = delete;

   private:
    const parser::Expr* previous_;
};

[[nodiscard]] auto optimize_and_execute_plan(
    ir::NodePtr plan, const runtime::TableRegistry& base_tables,
    const std::set<std::string>& lazy_callees, const runtime::ExternRegistry& externs,
    const runtime::ScalarRegistry& scalars, bool root_order_insensitive = false,
    const LazyTableRegistry& bound_lazy_sources = {},
    const runtime::TableChunkSink* chunk_sink = nullptr, bool keep_poison = false)
    -> std::expected<runtime::Table, std::string>;

struct BoundCallArg {
    const parser::Param* param = nullptr;
    parser::Expr* expr = nullptr;
    bool is_default = false;
};

#ifndef _WIN32
/// Only sets the atomic flag; everything else is polled cooperatively at
/// evaluation boundaries (see ibex/runtime/interrupt.hpp).
void handle_sigint(int /*signum*/) {
    runtime::request_interrupt();
}

void install_interrupt_handler() {
    struct sigaction action{};
    action.sa_handler = handle_sigint;
    sigemptyset(&action.sa_mask);
    // No SA_RESTART: blocking reads (the prompt, blocking externs) must
    // return EINTR so a Ctrl+C is noticed promptly.
    action.sa_flags = 0;
    sigaction(SIGINT, &action, nullptr);
}
#else
// Windows keeps default Ctrl+C behavior for now (process exit).
void install_interrupt_handler() {}
#endif

struct ScriptCommentLine {
    std::size_t line = 0;
    std::string text;
};

void append_comment_line(std::vector<ScriptCommentLine>& comments, std::size_t line,
                         std::string_view raw_text) {
    auto text = trim(raw_text);
    if (!text.empty() && text.front() == '*') {
        text = trim(text.substr(1));
    }
    if (text.empty()) {
        return;
    }
    comments.push_back(ScriptCommentLine{
        .line = line,
        .text = std::string(text),
    });
}

auto collect_script_comment_lines(std::string_view source) -> std::vector<ScriptCommentLine> {
    std::vector<ScriptCommentLine> comments;
    std::size_t i = 0;
    std::size_t line = 1;
    while (i < source.size()) {
        if (source[i] == '\n') {
            ++line;
            ++i;
            continue;
        }
        if (source[i] == '"' || source[i] == '\'') {
            const char quote = source[i];
            ++i;
            while (i < source.size()) {
                if (source[i] == '\\' && (i + 1) < source.size()) {
                    if (source[i + 1] == '\n') {
                        ++line;
                    }
                    i += 2;
                    continue;
                }
                if (source[i] == '\n') {
                    ++line;
                }
                if (source[i] == quote) {
                    ++i;
                    break;
                }
                ++i;
            }
            continue;
        }
        if (source[i] == '/' && (i + 1) < source.size() && source[i + 1] == '/') {
            const std::size_t start = i + 2;
            std::size_t end = source.find('\n', start);
            if (end == std::string_view::npos) {
                end = source.size();
            }
            append_comment_line(comments, line, source.substr(start, end - start));
            i = end;
            continue;
        }
        if (source[i] == '/' && (i + 1) < source.size() && source[i + 1] == '*') {
            i += 2;
            std::size_t comment_line = line;
            std::size_t segment_start = i;
            bool closed = false;
            while (i < source.size()) {
                if (source[i] == '*' && (i + 1) < source.size() && source[i + 1] == '/') {
                    append_comment_line(comments, comment_line,
                                        source.substr(segment_start, i - segment_start));
                    i += 2;
                    closed = true;
                    break;
                }
                if (source[i] == '\n') {
                    append_comment_line(comments, comment_line,
                                        source.substr(segment_start, i - segment_start));
                    ++line;
                    ++i;
                    comment_line = line;
                    segment_start = i;
                    continue;
                }
                ++i;
            }
            if (!closed) {
                append_comment_line(comments, comment_line, source.substr(segment_start));
            }
            continue;
        }
        ++i;
    }
    return comments;
}

auto statement_start_line(const parser::Stmt& stmt) -> std::size_t {
    return std::visit([](const auto& s) { return s.start_line; }, stmt);
}

auto statement_end_line(const parser::Stmt& stmt) -> std::size_t {
    return std::visit([](const auto& s) { return s.end_line; }, stmt);
}

auto source_for_lines(std::string_view source, std::size_t start_line, std::size_t end_line)
    -> std::string {
    if (source.empty() || start_line == 0 || end_line < start_line) {
        return {};
    }
    std::size_t line = 1;
    std::size_t start = std::string_view::npos;
    std::size_t end = source.size();
    for (std::size_t i = 0; i <= source.size(); ++i) {
        if (line == start_line && start == std::string_view::npos) {
            start = i;
        }
        if (i == source.size()) {
            break;
        }
        if (source[i] == '\n') {
            if (line == end_line) {
                end = i;
                break;
            }
            ++line;
        }
    }
    if (start == std::string_view::npos) {
        return {};
    }
    return std::string(source.substr(start, end - start));
}

auto build_statement_comment_groups(const std::vector<parser::Stmt>& statements,
                                    const std::vector<ScriptCommentLine>& comments)
    -> std::vector<std::vector<std::string>> {
    std::vector<std::vector<std::string>> groups(statements.size());
    std::size_t comment_index = 0;
    std::size_t prev_end_line = 0;
    for (std::size_t i = 0; i < statements.size(); ++i) {
        const std::size_t start_line = statement_start_line(statements[i]);
        const std::size_t end_line = std::max(statement_end_line(statements[i]), start_line);

        while (comment_index < comments.size() && comments[comment_index].line < start_line) {
            if (comments[comment_index].line > prev_end_line) {
                groups[i].push_back(comments[comment_index].text);
            }
            ++comment_index;
        }
        while (comment_index < comments.size() && comments[comment_index].line <= end_line) {
            if (comments[comment_index].line >= start_line) {
                groups[i].push_back(comments[comment_index].text);
            }
            ++comment_index;
        }
        prev_end_line = end_line;
    }
    return groups;
}

void print_comment_group(const std::vector<std::string>& comments) {
    if (comments.empty()) {
        return;
    }
    ibex::formatting::print("script comments:\n");
    for (const auto& line : comments) {
        ibex::formatting::print("  {}\n", line);
    }
    ibex::formatting::print("\n");
}

auto doc_from_comment_group(const std::vector<std::string>& comments) -> std::string {
    std::string doc;
    for (const auto& line : comments) {
        if (line.empty()) {
            continue;
        }
        if (!doc.empty()) {
            doc.push_back('\n');
        }
        doc += line;
    }
    return doc;
}

auto bind_call_arguments(const std::string& callee, parser::CallExpr& call,
                         const std::vector<parser::Param>& params)
    -> std::expected<std::vector<BoundCallArg>, std::string> {
    std::vector<BoundCallArg> bound(params.size());
    robin_hood::unordered_map<std::string, std::size_t> param_index;
    param_index.reserve(params.size());
    for (std::size_t i = 0; i < params.size(); ++i) {
        param_index.emplace(params[i].name, i);
        bound[i].param = &params[i];
    }

    if (call.args.size() > params.size()) {
        return std::unexpected(callee + ": too many positional arguments");
    }

    for (std::size_t i = 0; i < call.args.size(); ++i) {
        bound[i].expr = call.args[i].get();
    }

    for (const auto& named_arg : call.named_args) {
        const auto it = param_index.find(named_arg.name);
        if (it == param_index.end()) {
            return std::unexpected(callee + ": unknown named argument '" + named_arg.name + "'");
        }
        auto& slot = bound[it->second];
        if (slot.expr != nullptr) {
            return std::unexpected(callee + ": duplicate argument for parameter '" +
                                   slot.param->name + "'");
        }
        slot.expr = named_arg.value.get();
    }

    for (auto& slot : bound) {
        if (slot.expr != nullptr) {
            continue;
        }
        if (slot.param->default_value != nullptr) {
            slot.expr = slot.param->default_value.get();
            slot.is_default = true;
            continue;
        }
        return std::unexpected(callee + ": missing required argument '" + slot.param->name + "'");
    }

    return bound;
}

auto format_scalar(const runtime::ScalarValue& value) -> std::string {
    return runtime::format_scalar(value);
}

auto build_builtin_tables() -> runtime::TableRegistry {
    runtime::TableRegistry registry;
    runtime::Table trades;
    trades.add_column("price", Column<std::int64_t>{10, 20, 30, 25});
    trades.add_column("symbol", Column<std::string>{"A", "B", "A", "C"});
    registry.emplace("trades", std::move(trades));
    return registry;
}

// Row cap for rendered tables. `IBEX_MAX_ROWS` overrides the default of 10
// (`IBEX_MAX_ROWS=0` or "all" prints every row) — handy for scripts that dump a
// full results table. Explicit callers (`:head <table> n`) pass their own count.
std::size_t default_max_rows() {
    const char* env = std::getenv("IBEX_MAX_ROWS");
    if (env == nullptr || env[0] == '\0') {
        return 10;
    }
    if (std::string_view{env} == "all") {
        return std::numeric_limits<std::size_t>::max();
    }
    char* end = nullptr;
    const unsigned long long parsed = std::strtoull(env, &end, 10);
    if (end == env || *end != '\0') {
        return 10;
    }
    return parsed == 0 ? std::numeric_limits<std::size_t>::max() : static_cast<std::size_t>(parsed);
}

void print_table(const runtime::Table& table) {
    runtime::format_table(table, std::cout, default_max_rows());
}

void print_table(const runtime::Table& table, std::size_t max_rows) {
    runtime::format_table(table, std::cout, max_rows);
}

// Render any evaluated value (table, scalar, or column) to stdout using the
// same formatting the REPL applies to a bare expression statement. Shared by
// the top-level statement printer and the `print(...)` builtin; `requested` is
// the builtin, whose output is the point and is formatted even when the
// session does not render results.
void render_eval_value(const EvalValue& value, bool requested = false, bool table_sink = false) {
    // `table` and `scalar` describe the LAST value only, so recording one
    // clears the other: after `t; 1 + 1;` a caller reading them sees the
    // scalar, not a table from an earlier statement. `tables` keeps them all.
    if (auto* result = active_execution_result(); result != nullptr) {
        result->table_sink_result = table_sink;
        if (const auto* scalar = std::get_if<runtime::ScalarValue>(&value)) {
            result->scalar = *scalar;
            result->table.reset();
        } else if (const auto* col = std::get_if<runtime::ColumnValue>(&value)) {
            runtime::Table temp;
            temp.add_column("column", *col);
            result->table = temp;
            result->scalar.reset();
            result->tables.push_back(std::move(temp));
        } else {
            const auto& table = std::get<runtime::Table>(value);
            result->table = table;
            result->scalar.reset();
            result->tables.push_back(table);
        }
    }
    if (!render_results() && !requested) {
        return;
    }
    if (const auto* scalar = std::get_if<runtime::ScalarValue>(&value)) {
        ibex::formatting::print("{}\n", format_scalar(*scalar));
    } else if (const auto* col = std::get_if<runtime::ColumnValue>(&value)) {
        runtime::Table temp;
        temp.add_column("column", *col);
        print_table(temp);
    } else {
        print_table(std::get<runtime::Table>(value));
    }
}

/// Every table binding's name, sorted: materialized, lazy sources and plans,
/// but not the hidden `__let` aliases plans read.
auto visible_table_names(const runtime::TableRegistry& tables, const LazyTableRegistry& lazy_tables)
    -> std::vector<std::string> {
    std::vector<std::string> names;
    names.reserve(tables.size() + lazy_tables.size() + lazy_tables.plans.size());
    for (const auto& entry : tables) {
        if (!is_plan_alias(entry.first)) {
            names.push_back(entry.first);
        }
    }
    for (const auto& entry : lazy_tables) {
        if (!is_plan_alias(entry.first)) {
            names.push_back(entry.first);
        }
    }
    for (const auto& entry : lazy_tables.plans) {
        names.push_back(entry.first);
    }
    std::ranges::sort(names);
    return names;
}

void print_tables(const runtime::TableRegistry& tables, const LazyTableRegistry& lazy_tables) {
    const auto names = visible_table_names(tables, lazy_tables);
    if (names.empty()) {
        ibex::formatting::print("tables: <none>\n");
        return;
    }
    ibex::formatting::print("tables:");
    for (const auto& name : names) {
        ibex::formatting::print(" {}", name);
    }
    ibex::formatting::print("\n");
}

/// Resolve a table name for a caller that needs the rows, not just the schema.
/// A lazy binding is materialized in full: nothing about the caller bounds which
/// columns it will look at.
/// Execution settings for work that is not running inside a query plan — a
/// REPL command that materializes a lazy binding whole, for instance. Built
/// through `configure_parallel_from_env` like every other context, so the
/// parallel switch still has exactly one source; the alternative (each such
/// site reading the environment itself) is what the exec parameter exists to
/// prevent.
auto command_exec() -> runtime::ExecutionContext {
    runtime::ExecutionContext exec;
    runtime::configure_parallel_from_env(exec);
    return exec;
}

auto resolve_table(const std::string& name, const runtime::TableRegistry& tables,
                   const LazyTableRegistry& lazy_tables)
    -> std::expected<runtime::Table, std::string> {
    if (const auto it = tables.find(name); it != tables.end()) {
        return it->second;
    }
    if (const auto it = lazy_tables.find(name); it != lazy_tables.end()) {
        return it->second->materialize(command_exec());
    }
    return std::unexpected("unknown table '" + name + "'");
}

std::string format_scalar_names(const runtime::ScalarRegistry& scalars) {
    if (scalars.empty()) {
        return "<none>";
    }
    std::vector<std::string> names;
    names.reserve(scalars.size());
    for (const auto& entry : scalars) {
        names.push_back(entry.first);
    }
    std::ranges::sort(names);
    std::string out;
    for (std::size_t i = 0; i < names.size(); ++i) {
        if (i > 0) {
            out.append(", ");
        }
        out.append(names[i]);
    }
    return out;
}

std::string format_table_names(const runtime::TableRegistry& tables,
                               const LazyTableRegistry& lazy_tables) {
    const auto names = visible_table_names(tables, lazy_tables);
    if (names.empty()) {
        return "<none>";
    }
    std::string out;
    for (std::size_t i = 0; i < names.size(); ++i) {
        if (i > 0) {
            out.append(", ");
        }
        out.append(names[i]);
    }
    return out;
}

std::string format_function_names(const FunctionRegistry& functions,
                                  const ExternDeclRegistry& extern_decls) {
    std::vector<std::string> names;
    names.reserve(functions.size() + extern_decls.size());
    for (const auto& entry : functions) {
        names.push_back(entry.first);
    }
    for (const auto& entry : extern_decls) {
        names.push_back(entry.first);
    }
    if (names.empty()) {
        return "<none>";
    }
    std::ranges::sort(names);
    names.erase(std::ranges::unique(names).begin(), names.end());
    std::string out;
    for (std::size_t i = 0; i < names.size(); ++i) {
        if (i > 0) {
            out.append(", ");
        }
        out.append(names[i]);
    }
    return out;
}

std::string column_type_name(const runtime::ColumnValue& column) {
    if (std::holds_alternative<Column<std::int64_t>>(column)) {
        return "Int64";
    }
    if (std::holds_alternative<Column<double>>(column)) {
        return "Float64";
    }
    if (std::holds_alternative<Column<std::string>>(column)) {
        return "String";
    }
    if (std::holds_alternative<Column<Categorical>>(column)) {
        return "Categorical";
    }
    if (std::holds_alternative<Column<Date>>(column)) {
        return "Date";
    }
    if (std::holds_alternative<Column<Timestamp>>(column)) {
        return "Timestamp";
    }
    if (std::holds_alternative<Column<Decimal>>(column)) {
        return "Decimal";
    }
    if (std::holds_alternative<Column<bool>>(column)) {
        return "Bool";
    }
    return "Unknown";
}

auto scalar_type_name(parser::ScalarType st) -> std::string_view {
    switch (st) {
        case parser::ScalarType::Decimal:
            return "Decimal";
        case parser::ScalarType::Int32:
            return "Int32";
        case parser::ScalarType::Int64:
            return "Int64";
        case parser::ScalarType::Float32:
            return "Float32";
        case parser::ScalarType::Float64:
            return "Float64";
        case parser::ScalarType::Bool:
            return "Bool";
        case parser::ScalarType::String:
            return "String";
        case parser::ScalarType::Date:
            return "Date";
        case parser::ScalarType::Timestamp:
            return "Timestamp";
    }
    return "Unknown";
}

auto scalar_kind_name(runtime::ScalarKind kind) -> std::string_view {
    switch (kind) {
        case runtime::ScalarKind::Int:
            return "Int64";
        case runtime::ScalarKind::Double:
            return "Float64";
        case runtime::ScalarKind::Bool:
            return "Bool";
        case runtime::ScalarKind::String:
            return "String";
        case runtime::ScalarKind::Date:
            return "Date";
        case runtime::ScalarKind::Timestamp:
            return "Timestamp";
        case runtime::ScalarKind::Decimal:
            return "Decimal";
    }
    return "Unknown";
}

auto scalar_value_type_name(const runtime::ScalarValue& val) -> std::string_view {
    return scalar_kind_name(runtime::scalar_kind(val));
}

void print_scalars(const runtime::ScalarRegistry& scalars) {
    if (scalars.empty()) {
        ibex::formatting::print("scalars: <none>\n");
        return;
    }
    std::vector<std::string> names;
    names.reserve(scalars.size());
    for (const auto& entry : scalars) {
        names.push_back(entry.first);
    }
    std::ranges::sort(names);
    ibex::formatting::print("scalars:\n");
    for (const auto& name : names) {
        // The type too: a null binding still has one.
        const auto& value = scalars.at(name);
        ibex::formatting::print("  {}: {} = {}\n", name, scalar_value_type_name(value),
                                format_scalar(value));
    }
}

auto type_to_string(const parser::Type& type) -> std::string {
    const auto schema_to_string = [](const parser::SchemaType& schema) {
        if (schema.fields.empty()) {
            return std::string{};
        }
        std::string out = "<{ ";
        for (std::size_t i = 0; i < schema.fields.size(); ++i) {
            if (i > 0) {
                out += ", ";
            }
            out += schema.fields[i].name;
            out += ": ";
            out += scalar_type_name(schema.fields[i].type);
            if (schema.fields[i].nullable) {
                out += '?';
            }
        }
        out += " }>";
        return out;
    };

    if (type.kind == parser::Type::Kind::Scalar) {
        if (const auto* scalar = std::get_if<parser::ScalarType>(&type.arg)) {
            return std::string(scalar_type_name(*scalar));
        }
        return "Unknown";
    }
    if (type.kind == parser::Type::Kind::Resource) {
        return type.resource;
    }
    if (type.kind == parser::Type::Kind::Series) {
        std::string out = "Series";
        if (const auto* scalar = std::get_if<parser::ScalarType>(&type.arg)) {
            out += '<';
            out += scalar_type_name(*scalar);
            out += '>';
        }
        return out;
    }
    const char* base = type.kind == parser::Type::Kind::TimeFrame ? "TimeFrame" : "DataFrame";
    if (const auto* schema = std::get_if<parser::SchemaType>(&type.arg)) {
        return std::string(base) + schema_to_string(*schema);
    }
    return base;
}

auto param_to_string(const parser::Param& param) -> std::string {
    std::string out;
    if (param.effect == parser::Param::Effect::Mutable) {
        out += "mutable ";
    } else if (param.effect == parser::Param::Effect::Consume) {
        out += "consume ";
    }
    out += param.name;
    out += ": ";
    out += type_to_string(param.type);
    if (param.default_value != nullptr) {
        out += " = <default>";
    }
    return out;
}

auto effects_to_string(const std::optional<std::vector<parser::EffectSpec>>& effects)
    -> std::string {
    if (!effects.has_value()) {
        return {};
    }
    std::string out = " effects {";
    bool first = true;
    for (const auto& effect : *effects) {
        if (!std::exchange(first, false)) {
            out += ", ";
        }
        switch (effect.kind) {
            case parser::EffectKind::IoRead:
                out += "io_read";
                break;
            case parser::EffectKind::IoWrite:
                out += "io_write";
                break;
            case parser::EffectKind::Nondet:
                out += "nondet";
                break;
            case parser::EffectKind::State:
                out += "state";
                break;
            case parser::EffectKind::Blocking:
                out += "blocking";
                break;
            case parser::EffectKind::MayFail:
                out += "may_fail";
                break;
        }
        if (const auto& resource = effect.resource; resource.has_value()) {
            out += "(\"";
            out += *resource;
            out += "\")";
        }
    }
    out += '}';
    return out;
}

auto function_signature(const parser::FunctionDecl& fn) -> std::string {
    std::string out = "fn " + fn.name + "(";
    for (std::size_t i = 0; i < fn.params.size(); ++i) {
        if (i > 0) {
            out += ", ";
        }
        out += param_to_string(fn.params[i]);
    }
    out += ") -> ";
    out += type_to_string(fn.return_type);
    out += effects_to_string(fn.effects);
    return out;
}

auto extern_signature(const parser::ExternDecl& decl) -> std::string {
    std::string out = "extern fn " + decl.name + "(";
    for (std::size_t i = 0; i < decl.params.size(); ++i) {
        if (i > 0) {
            out += ", ";
        }
        out += param_to_string(decl.params[i]);
    }
    out += ") -> ";
    out += type_to_string(decl.return_type);
    out += effects_to_string(decl.effects);
    if (!decl.source_path.empty()) {
        out += " from \"";
        out += decl.source_path;
        out += '\"';
    }
    return out;
}

/// The null a declared scalar type stands for: what an untyped NULL becomes
/// when an annotation (`let x: Int64 = NULL;`) or a declaration names the type.
/// The null a declared scalar type stands for: what a bare NULL is where a
/// declaration (`let x: Int64 = NULL;`, a parameter, a return type) types it.
auto null_of_scalar_type(parser::ScalarType type, std::optional<DecimalType> decimal)
    -> NullScalar {
    return NullScalar{parser::scalar_kind_of(type), decimal.value_or(DecimalType{})};
}

auto scalar_type_matches(const runtime::ScalarValue& val, parser::ScalarType expected) -> bool {
    // A null matches its own type, as a value does.
    return runtime::scalar_kind(val) == parser::scalar_kind_of(expected);
}

/// Widen an integer scalar to Float when a let binding (or function argument)
/// declares a Float type. Avoids the `let x: Float64 = Float64(42)` ceremony
/// that nothing in the language gains from. This is the only implicit
/// conversion accepted; other type mismatches still error.
auto try_widen_int_to_float(runtime::ScalarValue& val, parser::ScalarType expected) -> bool {
    if (expected != parser::ScalarType::Float32 && expected != parser::ScalarType::Float64) {
        return false;
    }
    if (auto* null = std::get_if<NullScalar>(&val);
        null != nullptr && null->kind == runtime::ScalarKind::Int) {
        null->kind = runtime::ScalarKind::Double;
        return true;
    }
    const auto* iv = std::get_if<std::int64_t>(&val);
    if (iv == nullptr) {
        return false;
    }
    val = static_cast<double>(*iv);
    return true;
}

auto column_type_matches(const runtime::ColumnValue& col, parser::ScalarType expected) -> bool {
    switch (expected) {
        case parser::ScalarType::Int32:
        case parser::ScalarType::Int64:
            return std::holds_alternative<Column<std::int64_t>>(col);
        case parser::ScalarType::Float32:
        case parser::ScalarType::Float64:
            return std::holds_alternative<Column<double>>(col);
        case parser::ScalarType::Bool:
            return std::holds_alternative<Column<bool>>(col);
        case parser::ScalarType::String:
            // A dictionary-encoded column is a String to the language; the
            // encoding is a storage choice (readers pick it per column). The
            // IR's ascription check agrees (`ir::ascription_type_satisfies`).
            // Rejecting it failed every typed `let` naming a Parquet string
            // column: `let n: DataFrame<{n_name: String}> = parquet::read(p)`.
            return std::holds_alternative<Column<std::string>>(col) ||
                   std::holds_alternative<Column<Categorical>>(col);
        case parser::ScalarType::Date:
            return std::holds_alternative<Column<Date>>(col);
        case parser::ScalarType::Timestamp:
            return std::holds_alternative<Column<Timestamp>>(col);
        case parser::ScalarType::Decimal:
            return std::holds_alternative<Column<Decimal>>(col);
    }
    return false;
}

/// IR column type of a runtime column, for building static schemas from
/// concrete tables. Categorical is reported distinctly from String -- see
/// `ir::ColumnType::Categorical` -- so anything costing a fusion decision on
/// column type can tell a dictionary-coded column from a decoded string one.
/// Anything unrecognised is left untyped (nullopt) — the column is still
/// known to exist.
auto column_ir_type(const runtime::ColumnValue& col) -> std::optional<ir::ColumnType> {
    if (std::holds_alternative<Column<std::int64_t>>(col)) {
        return ir::ColumnType::Int64;
    }
    if (std::holds_alternative<Column<double>>(col)) {
        return ir::ColumnType::Float64;
    }
    if (std::holds_alternative<Column<bool>>(col)) {
        return ir::ColumnType::Bool;
    }
    if (std::holds_alternative<Column<std::string>>(col)) {
        return ir::ColumnType::String;
    }
    if (std::holds_alternative<Column<Categorical>>(col)) {
        return ir::ColumnType::Categorical;
    }
    if (std::holds_alternative<Column<Date>>(col)) {
        return ir::ColumnType::Date;
    }
    if (std::holds_alternative<Column<Timestamp>>(col)) {
        return ir::ColumnType::Timestamp;
    }
    return std::nullopt;
}

/// Exact (closed) schema of a concrete table — used to carry let-bound table
/// schemas into the static checks of later statements.
/// The time index comes along: `resample` names its bucket column after it.
auto table_schema_info(const runtime::Table& table) -> ir::SchemaInfo {
    std::vector<ir::SchemaField> fields;
    fields.reserve(table.columns.size());
    for (const auto& entry : table.columns) {
        fields.push_back(
            ir::SchemaField{.name = entry.name, .type = column_ir_type(*entry.column)});
    }
    return ir::SchemaInfo::known(std::move(fields), /*open=*/false, table.time_index());
}

/// `table_schema_info` for a materialized table, with the one nullability proof
/// it carries: a column with no validity bitmap holds no nulls. Not for a lazy
/// source's schema, whose columns hold no rows and so no bitmap either.
auto materialized_schema_info(const runtime::Table& table) -> ir::SchemaInfo {
    std::vector<ir::SchemaField> fields;
    fields.reserve(table.columns.size());
    for (const auto& entry : table.columns) {
        fields.push_back(ir::SchemaField{
            .name = entry.name,
            .type = column_ir_type(*entry.column),
            .nulls = entry.validity.has_value() ? ir::Nullability::Maybe : ir::Nullability::Never});
    }
    auto info = ir::SchemaInfo::known(std::move(fields), /*open=*/false, table.time_index());
    info.set_min_rows(table.rows());
    info.set_observed(true);  // this table's contents, not a declaration
    return info;
}

/// `table_schema_info` for a lazy source, with the nullability proof its
/// metadata carries: a column whose footer counts no nulls in any chunk holds
/// none. A column the metadata says nothing about stays `Maybe`. Polars
/// writes every Parquet column as nullable, so without this no adapter source
/// column was ever proved null-free. The proof is the footer's, so the schema
/// is `observed`: the optimizer uses it, the no-answer check does not.
auto lazy_schema_info(const runtime::LazyTable& lazy) -> ir::SchemaInfo {
    const auto& stats = lazy.column_stats();
    std::vector<ir::SchemaField> fields;
    fields.reserve(lazy.schema().columns.size());
    for (const auto& entry : lazy.schema().columns) {
        const auto found = stats.find(entry.name);
        const bool null_free = found != stats.end() && found->second.null_count == std::size_t{0};
        fields.push_back(
            ir::SchemaField{.name = entry.name,
                            .type = column_ir_type(*entry.column),
                            .nulls = null_free ? ir::Nullability::Never : ir::Nullability::Maybe});
    }
    auto info = ir::SchemaInfo::known(std::move(fields), /*open=*/false);
    info.set_observed(true);  // the footer of this file, not a declaration
    return info;
}

/// Turn a source's raw footer statistics into the per-column distinct-value
/// ESTIMATES the join-order cost model ranks with. This is where the estimation
/// policy lives -- the plugin reports only what the file says.
///
/// For an integer column, distinct values <= the value span (`max - min + 1`)
/// and <= the row count, so `min(rows, span)` is a real upper bound. It is exact
/// for a dense key (a TPC-H PK: span == rows) and reads high for a sparse one
/// (`l_orderkey`: 6M span over 1.5M actual). That asymmetry is deliberate and
/// safe for ranking: overestimating a fact table's key distinctness makes its
/// joins look larger, never smaller, so the planner errs toward NOT trusting it
/// to shrink a join -- the conservative direction.
/// Columns of `lazy` PROVED to hold no duplicate value.
///
/// The footer cannot settle this on its own. `min`/`max` bound the value SPAN,
/// and a span equal to the row count is necessary but not sufficient — `1,1,3`
/// spans 3 over 3 rows, the counterexample `UniqueKey`'s own documentation
/// names. Parquet has an optional `distinct_count` that would settle it, but no
/// mainstream writer emits one: parquet-cpp-arrow leaves it unset at format
/// version 1.0 and 2.6 alike, and so do the engines built on it, so there is
/// nothing to read.
///
/// So the footer is used only as a SCREEN and the answer is then proved
/// exhaustively against the data. A bounded integer span admits a bitset — one
/// bit per possible value, one pass, no hashing — and the screen is what makes
/// that affordable: `span < rows` means duplicates are certain (pigeonhole) and
/// is rejected without decoding anything, which is every column of a fact table
/// including `l_orderkey`. What survives is a candidate key, and a query that
/// cares about a candidate key almost always joins on it, so the decode is one
/// the executor pays anyway and `LazyTable` caches.
///
/// **This is the one place a `SchemaInfo` constraint is drawn from data rather
/// than from an operator's construction.** It keeps the invariant that a wrong
/// answer is impossible, because what enters the schema is the verdict of an
/// exhaustive check and never a statistic — the footer only decides whether the
/// check is worth running.
///
/// The full signed range contains 2^64 values, one more than a uint64_t can
/// represent. Saturating it to uint64_t's maximum is sufficient here: every
/// caller compares the span to a much smaller resource cap before allocating.
[[nodiscard]] auto inclusive_int64_span(std::int64_t min, std::int64_t max) -> std::uint64_t {
    if (max < min) {
        return 0;
    }
    // Conversion to unsigned is defined modulo 2^64, so this computes the
    // distance without evaluating the potentially overflowing signed `max - min`.
    const std::uint64_t distance =
        static_cast<std::uint64_t>(max) - static_cast<std::uint64_t>(min);
    return distance == std::numeric_limits<std::uint64_t>::max() ? distance : distance + 1;
}

/// `value - base`, expressed without signed-overflow UB. Callers first verify
/// that the result is inside an inclusive span, so values outside the range are
/// rejected rather than used as bitset indices.
[[nodiscard]] auto int64_offset(std::int64_t value, std::int64_t base) -> std::uint64_t {
    return static_cast<std::uint64_t>(value) - static_cast<std::uint64_t>(base);
}

/// Every column name an expression reads.
// NOLINTNEXTLINE(misc-no-recursion)
void collect_expr_columns(const ir::Expr& expr, std::set<std::string>& out) {
    const auto sub = [&](const ir::ExprPtr& e) {
        if (e != nullptr) {
            collect_expr_columns(*e, out);
        }
    };
    std::visit(
        [&](const auto& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                out.insert(n.name);
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr> ||
                                 std::is_same_v<T, ir::LogicalExpr>) {
                sub(n.left);
                sub(n.right);
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                sub(n.operand);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                for (const auto& arg : n.args) {
                    sub(arg);
                }
                for (const auto& named : n.named_args) {
                    sub(named.value);
                }
            } else if constexpr (std::is_same_v<T, ir::RankExpr>) {
                for (const auto& key : n.order_keys) {
                    out.insert(key.name);
                }
            }
        },
        expr.node);
}

/// Every column name a filter or join predicate anywhere under `node` reads.
// NOLINTNEXTLINE(misc-no-recursion)
void collect_predicate_columns(const ir::Node& node, std::set<std::string>& out) {
    switch (node.kind()) {
        case ir::NodeKind::Filter:
            collect_expr_columns(ir::node_cast<ir::FilterNode>(node).predicate(), out);
            break;
        case ir::NodeKind::FilterHead:
            collect_expr_columns(ir::node_cast<ir::FilterHeadNode>(node).predicate(), out);
            break;
        case ir::NodeKind::FilterTail:
            collect_expr_columns(ir::node_cast<ir::FilterTailNode>(node).predicate(), out);
            break;
        case ir::NodeKind::Join:
            if (const auto& predicate = ir::node_cast<ir::JoinNode>(node).predicate();
                predicate.has_value()) {
                collect_expr_columns(*predicate, out);
            }
            break;
        default:
            break;
    }
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            collect_predicate_columns(*child, out);
        }
    }
    if (node.kind() == ir::NodeKind::Program) {
        const auto& program = ir::node_cast<ir::ProgramNode>(node);
        collect_predicate_columns(program.main_node(), out);
        for (const auto& pre : program.preamble()) {
            if (pre != nullptr) {
                collect_predicate_columns(*pre, out);
            }
        }
    }
}

auto prove_unique_columns(runtime::LazyTable& lazy, const std::set<std::string>& wanted,
                          const runtime::ExecutionContext& exec,
                          const std::string* deferred_probe_key = nullptr,
                          bool expanded_group_key_proof = false, bool read_in_full = false)
    -> std::vector<std::string> {
    /// Cap on the bitset, in values. A candidate wider than this is left
    /// unproven rather than allocating without bound for a plan-time fact.
    constexpr std::uint64_t kMaxSpanValues = 1ULL << 28U;  // 32 MiB of bits
    /// Rows above which a source is not worth proving anything about.
    ///
    /// The proof costs a whole-column decode, and measured across PDS-H that
    /// came to +5.5% geomean when spent on every join key in the plan --
    /// `o_orderkey` alone is 3M rows at SF-2. What uniqueness is FOR is the
    /// dimension side of a join: a fact table's key is not unique, and a fact
    /// table proved unique (a 1:1 relationship) is not a shape any pass here
    /// exploits. Dimensions are small by definition, so a row cap buys back
    /// nearly all of that cost without giving up a fact anything would read.
    constexpr std::size_t kMaxProofRows = 1U << 20U;  // 8 MiB of int64
    /// A wider validation window is justified when the column is itself a key
    /// of a multi-key aggregate: proving it unique can remove expensive group
    /// keys. Keep the ordinary join-planning budget above unchanged, so merely
    /// joining a larger source never buys an otherwise unused full decode.
    constexpr std::size_t kMaxGroupKeyProofRows = 5U << 18U;  // 10 MiB of int64
    /// ...and no row cap at all when the plan reads the column in full anyway
    /// (`read_in_full`: every scan of the source unfiltered, none a deferred
    /// probe). Then the proof's decode is the scan's own, done early and
    /// cached for it, and all the proof adds is one bitset pass -- a cost that
    /// grows with the data exactly as the scan does. A fixed row count cannot
    /// say that: PDS-H q10's customer is 150k rows per scale factor, so from
    /// SF-8.7 up it missed the cap and q10 aggregated seven keys (four wide
    /// strings) instead of one, 2x slower at SF-10. The span cap above still
    /// bounds the bitset's memory.
    std::vector<std::string> proved;
    const auto rows = lazy.rows();
    const std::size_t max_rows = !expanded_group_key_proof ? kMaxProofRows
                                 : read_in_full            ? std::numeric_limits<std::size_t>::max()
                                                           : kMaxGroupKeyProofRows;
    if (rows == 0 || rows > max_rows || (expanded_group_key_proof && rows <= kMaxProofRows)) {
        return proved;
    }
    for (const auto& [name, stats] : lazy.column_stats()) {
        // Only columns a consumer can actually use. Uniqueness earns its keep
        // on a join key and nowhere else, and the proof costs a full column
        // decode -- so proving it for every integer column in the file would
        // spend the decode budget on facts no pass would ever read.
        if (!wanted.contains(name)) {
            continue;
        }
        if (!stats.min.has_value() || !stats.max.has_value() || *stats.max < *stats.min) {
            continue;  // no integer range -> nothing to screen with
        }
        // A column with nulls is not a key, and nulls sit outside the integer
        // range anyway, so the span would not describe them.
        if (stats.null_count.value_or(1) != 0) {
            continue;
        }
        const auto span = inclusive_int64_span(*stats.min, *stats.max);
        if (span < rows || span > kMaxSpanValues) {
            continue;
        }
        // The proof is a full-column decode, so retain it for the actual scan
        // whenever that is safe.  A deferred probe is the exception: caching
        // its key disables the fused dynamic-key scan that is the reason the
        // probe was deferred, and is worse than reading this small key twice.
        // Every other source, including a streamed one, can slice this cached
        // column and avoids immediately decoding the same join key again.
        auto decoded = deferred_probe_key != nullptr && *deferred_probe_key == name
                           ? lazy.project_uncached({name}, exec)
                           : lazy.project({name}, exec);
        if (!decoded.has_value()) {
            continue;  // the executor will report its own error
        }
        const auto* column = decoded->find(name);
        if (column == nullptr) {
            continue;
        }
        const auto* values = std::get_if<Column<std::int64_t>>(column);
        if (values == nullptr || values->size() != rows) {
            continue;
        }
        std::vector<bool> seen(static_cast<std::size_t>(span), false);
        const std::int64_t base = *stats.min;
        // A Parquet Int32 key decodes as compact storage, whose data() throws;
        // read the values at their physical width.
        const auto all_distinct = [&](const auto* data) {
            for (std::size_t i = 0; i < rows; ++i) {
                const auto offset = int64_offset(data[i], base);
                if (offset >= span) {
                    return false;  // outside the footer's own range: trust nothing
                }
                const auto slot = static_cast<std::size_t>(offset);
                if (seen[slot]) {
                    return false;
                }
                seen[slot] = true;
            }
            return true;
        };
        const bool unique = values->is_compact_int32() ? all_distinct(values->compact_int32_data())
                                                       : all_distinct(values->data());
        if (unique) {
            if (std::getenv("IBEX_UNIQUE_KEY_STATS") != nullptr) {
                (void)std::fprintf(stderr, "[unique] %s rows=%zu span=%llu\n", name.c_str(), rows,
                                   static_cast<unsigned long long>(span));
            }
            proved.push_back(name);
        }
    }
    return proved;
}

auto derive_column_distinct(const runtime::LazyTable& lazy) -> ir::ColumnDistinct {
    ir::ColumnDistinct out;
    const auto rows = lazy.rows();
    for (const auto& [name, stats] : lazy.column_stats()) {
        if (!stats.min.has_value() || !stats.max.has_value()) {
            continue;  // no integer range -> no estimate for this column
        }
        const auto span = inclusive_int64_span(*stats.min, *stats.max);
        // The minimum fits in size_t because `rows` does. Convert only after
        // bounding the footer's uint64_t estimate by that row count.
        const auto bounded = std::min(static_cast<std::uint64_t>(rows), span);
        out.emplace(name, static_cast<std::size_t>(bounded));
    }
    return out;
}

/// Validates that `column` satisfies the scalar element type declared in `type`.
/// Returns nullopt on success, or an error message on failure.
auto validate_column_type(const runtime::ColumnValue& column, const parser::Type& type)
    -> std::optional<std::string> {
    const auto* scalar = std::get_if<parser::ScalarType>(&type.arg);
    if (scalar == nullptr) {
        return std::nullopt;
    }
    if (!column_type_matches(column, *scalar)) {
        return "column has wrong type (expected " + std::string(scalar_type_name(*scalar)) + ")";
    }
    return std::nullopt;
}

auto empty_series_for_type(parser::ScalarType type) -> runtime::ColumnValue {
    switch (type) {
        case parser::ScalarType::Decimal:
            // Empty, so no value depends on the type; callers that know the
            // declared Decimal(p, s) restamp it.
            return runtime::make_decimal_column(DecimalType{});
        case parser::ScalarType::Int32:
        case parser::ScalarType::Int64:
            return Column<std::int64_t>{};
        case parser::ScalarType::Float32:
        case parser::ScalarType::Float64:
            return Column<double>{};
        case parser::ScalarType::Bool:
            return Column<bool>{};
        case parser::ScalarType::String:
            return Column<std::string>{};
        case parser::ScalarType::Date:
            return Column<Date>{};
        case parser::ScalarType::Timestamp:
            return Column<Timestamp>{};
    }
    return Column<std::int64_t>{};
}

/// A series literal evaluated to a column, plus its validity when the literal
/// contained `null` elements (nullopt means every element is valid).
struct SeriesLiteral {
    runtime::ColumnValue column;
    std::optional<runtime::ValidityBitmap> validity;
};

/// A standalone Series binding is a bare column with no validity bitmap, so a
/// `null` element has nowhere to live; only a `Table { }` column can hold one.
constexpr std::string_view kNullSeriesBindingError =
    "null is only allowed in a Table { } column literal, not a standalone series";

/// True if `expr` is the `null` keyword, which the parser lowers to `__null()`.
auto is_null_literal_expr(const parser::Expr& expr) -> bool {
    const auto* call = std::get_if<parser::CallExpr>(&expr.node);
    return call != nullptr && call->callee == "__null" && call->args.empty() &&
           call->named_args.empty();
}

/// The message of `panic("message")`, or nullopt when `expr` is not one.
auto panic_literal_message(const parser::Expr& expr) -> std::optional<std::string> {
    const auto* call = std::get_if<parser::CallExpr>(&expr.node);
    if (call == nullptr || call->callee != "panic" || call->args.size() != 1) {
        return std::nullopt;
    }
    const auto* literal = std::get_if<parser::LiteralExpr>(&call->args.front()->node);
    const auto* text = literal != nullptr ? std::get_if<std::string>(&literal->value) : nullptr;
    return text != nullptr ? std::optional<std::string>{*text} : std::nullopt;
}

auto eval_series_literal(const parser::ArrayLiteralExpr& array,
                         std::optional<parser::ScalarType> expected = std::nullopt)
    -> std::expected<SeriesLiteral, std::string> {
    if (array.elements.empty()) {
        if (!expected.has_value()) {
            return std::unexpected("empty series literal requires a Series<T> annotation");
        }
        return SeriesLiteral{.column = empty_series_for_type(*expected), .validity = std::nullopt};
    }

    // `null` elements have no type of their own: the column's type comes from
    // the first non-null element, and each null is stored as a zero of that
    // type which the validity bitmap masks out. An all-null literal has no type
    // to take, so it falls back to Int64 — the `[]` rule.
    using LiteralValue = decltype(parser::LiteralExpr::value);
    std::vector<LiteralValue> values;
    values.reserve(array.elements.size());
    std::vector<bool> valid;
    bool any_null = false;
    std::optional<std::size_t> type_index;
    // A typed NULL element (`Int64(NULL)`) is a hole like `null`, and gives an
    // all-null literal its type.
    std::optional<NullScalar> null_type;

    for (const auto& element : array.elements) {
        const auto* typed_null = [&] -> const NullScalar* {
            const auto* lit = std::get_if<parser::LiteralExpr>(&element->node);
            return lit != nullptr ? std::get_if<NullScalar>(&lit->value) : nullptr;
        }();
        if (typed_null != nullptr && !null_type.has_value()) {
            null_type = *typed_null;
        }
        if (typed_null != nullptr || is_null_literal_expr(*element)) {
            any_null = true;
            valid.resize(values.size(), true);
            valid.push_back(false);
            values.emplace_back();
            continue;
        }
        const auto* lit = std::get_if<parser::LiteralExpr>(&element->node);
        if (lit == nullptr) {
            return std::unexpected("series literal elements must be literals");
        }
        if (lit->value.index() == 4) {
            return std::unexpected("duration literals are not valid series elements");
        }
        if (!type_index.has_value()) {
            type_index = lit->value.index();
        } else if (lit->value.index() != *type_index) {
            return std::unexpected("series literal has mixed element types");
        }
        values.push_back(lit->value);
        if (any_null) {
            valid.push_back(true);
        }
    }

    std::optional<runtime::ValidityBitmap> validity;
    if (any_null) {
        // Give every hole a value of the column's type, so the builders below
        // can read `values` without a per-element null check.
        LiteralValue placeholder{std::int64_t{0}};
        if (!type_index.has_value() && null_type.has_value()) {
            placeholder = [&] -> LiteralValue {
                switch (null_type->kind) {
                    case runtime::ScalarKind::Int:
                        return std::int64_t{0};
                    case runtime::ScalarKind::Double:
                        return 0.0;
                    case runtime::ScalarKind::Bool:
                        return false;
                    case runtime::ScalarKind::String:
                        return std::string{};
                    case runtime::ScalarKind::Date:
                        return Date{};
                    case runtime::ScalarKind::Timestamp:
                        return Timestamp{};
                    case runtime::ScalarKind::Decimal:
                        return DecimalValue{.units = 0, .type = null_type->decimal};
                }
                return std::int64_t{0};
            }();
        }
        if (type_index.has_value()) {
            std::size_t first_valid = 0;
            while (!valid[first_valid]) {
                ++first_valid;
            }
            placeholder = std::visit(
                [](const auto& v) -> LiteralValue {
                    using T = std::decay_t<decltype(v)>;
                    if constexpr (std::is_same_v<T, DecimalValue>) {
                        return DecimalValue{.units = 0, .type = v.type};
                    } else if constexpr (std::is_same_v<T, NullScalar>) {
                        return std::int64_t{0};  // a typed NULL is a hole, never a value
                    } else {
                        return T{};
                    }
                },
                values[first_valid]);
        }
        for (std::size_t i = 0; i < values.size(); ++i) {
            if (!valid[i]) {
                values[i] = placeholder;
            }
        }
        validity = runtime::ValidityBitmap{valid};
    }
    // An all-null list left every value at the Int64 placeholder, so the visit
    // below builds the Int64 column the fallback calls for.
    runtime::ColumnValue out = std::visit(
        [&](const auto& first_val) -> runtime::ColumnValue {
            using T = std::decay_t<decltype(first_val)>;
            if constexpr (std::is_same_v<T, parser::DurationLiteral> ||
                          std::is_same_v<T, NullScalar>) {
                return Column<std::int64_t>{};  // excluded above; NULLs are holes
            } else if constexpr (std::is_same_v<T, DecimalValue>) {
                // Decimal: one column type for the list, the narrowest holding
                // every element exactly.
                DecimalType unified = first_val.type;
                for (const auto& value : values) {
                    unified = decimal::union_type(unified, std::get<DecimalValue>(value).type);
                }
                auto col = runtime::make_decimal_column(unified);
                col.reserve(values.size());
                for (const auto& value : values) {
                    col.push_back(Decimal{
                        runtime::decimal_units_for(std::get<DecimalValue>(value), unified)});
                }
                return col;
            } else {
                Column<T> col;
                col.reserve(values.size());
                for (const auto& value : values) {
                    col.push_back(std::get<T>(value));
                }
                return col;
            }
        },
        values.front());

    if (expected.has_value() && !column_type_matches(out, *expected)) {
        return std::unexpected("series literal has wrong type (expected " +
                               std::string(scalar_type_name(*expected)) + ")");
    }
    return SeriesLiteral{.column = std::move(out), .validity = std::move(validity)};
}

/// Reader declarations trust names and types, but must check non-null assertions.
auto validate_non_null(const runtime::Table& table, const parser::Type& type)
    -> std::optional<std::string> {
    if (const auto* schema = std::get_if<parser::SchemaType>(&type.arg)) {
        for (const auto& field : schema->fields) {
            if (!field.nullable) {
                if (const auto* entry = table.find_entry(field.name)) {
                    if (auto error = runtime::non_null_error(*entry)) {
                        return error;
                    }
                }
            }
        }
    }
    return std::nullopt;
}

/// The empty schema table carries no proof. Read only the asserted columns
/// whose metadata cannot settle the check, caching them for subsequent use.
auto validate_lazy_non_null(runtime::LazyTable& lazy, const parser::Type& type)
    -> std::optional<std::string> {
    std::set<std::string> pending;
    if (const auto* schema = std::get_if<parser::SchemaType>(&type.arg)) {
        const auto& stats = lazy.column_stats();
        for (const auto& field : schema->fields) {
            const auto found = stats.find(field.name);
            if (!field.nullable &&
                (found == stats.end() || found->second.null_count != std::size_t{0})) {
                pending.insert(field.name);
            }
        }
    }
    if (pending.empty()) {
        return std::nullopt;
    }
    auto data = lazy.project(pending, command_exec());
    if (!data) {
        return std::move(data.error());
    }
    return validate_non_null(*data, type);
}

/// Validates that `table` satisfies the schema declared in `type`.
/// All declared fields must be present with the correct type; extra columns are allowed.
/// Returns nullopt on success, or an error message on failure.
/// Skips validation if no schema fields are declared (bare DataFrame / DataFrame<{}>).
auto validate_table_type(const runtime::Table& table, const parser::Type& type)
    -> std::optional<std::string> {
    const auto* schema = std::get_if<parser::SchemaType>(&type.arg);
    if (schema == nullptr || schema->fields.empty()) {
        return std::nullopt;
    }
    for (const auto& field : schema->fields) {
        const auto* col = table.find(field.name);
        if (col == nullptr) {
            return "schema mismatch: missing column '" + field.name + "'";
        }
        if (!column_type_matches(*col, field.type)) {
            return "schema mismatch: column '" + field.name + "' has wrong type (expected " +
                   std::string(scalar_type_name(field.type)) + ")";
        }
    }
    return validate_non_null(table, type);
}

/// The columns a declared table type lists: what an ascription, a typed `let`
/// or a function's return type narrows a table to (SPEC.md 3.6). Empty for a
/// type that lists none -- a bare `DataFrame` asserts nothing and narrows
/// nothing.
auto declared_columns(const parser::Type& type) -> std::set<std::string> {
    std::set<std::string> names;
    if (const auto* schema = std::get_if<parser::SchemaType>(&type.arg)) {
        for (const auto& field : schema->fields) {
            names.insert(field.name);
        }
    }
    return names;
}

/// `table` narrowed to what `type` declares (see `declared_columns`).
auto narrow_to_declared(runtime::Table table, const parser::Type& type) -> runtime::Table {
    const auto names = declared_columns(type);
    if (names.empty()) {
        return table;
    }
    return runtime::keep_columns(table, names);
}

/// A lazy source narrowed to what `type` declares, still undecoded.
auto narrow_to_declared(runtime::LazyTablePtr lazy, const parser::Type& type)
    -> runtime::LazyTablePtr {
    const auto names = declared_columns(type);
    if (names.empty()) {
        return lazy;
    }
    return lazy->narrowed(names);
}

/// Returns true if `callee` is one of the type-name cast functions.
auto is_cast_callee(std::string_view callee) -> bool {
    return callee == "Int64" || callee == "Int32" || callee == "Int" || callee == "Float64" ||
           callee == "Float32" || callee == "Date";
}

/// True when some row of `entry` is null: a column that needs `T?` to be
/// declared as it is.
auto holds_null(const runtime::ColumnEntry& entry) -> bool {
    if (!entry.validity.has_value()) {
        return false;
    }
    const auto rows = runtime::column_size(*entry.column);
    for (std::size_t row = 0; row < rows; ++row) {
        if (runtime::is_null(entry, row)) {
            return true;
        }
    }
    return false;
}

/// A column's type as a schema writes it: `T?` where it may hold a null.
void print_schema(const runtime::Table& table) {
    ibex::formatting::print("columns:\n");
    for (const auto& entry : table.columns) {
        const auto note = detail::poison_note(entry);
        ibex::formatting::print("  {}: {}{}{}\n", entry.name, column_type_name(*entry.column),
                                holds_null(entry) ? "?" : "",
                                note.empty() ? std::string{} : "  [" + note + "]");
    }
}

/// A plan binding's column type as `column_type_name` spells a materialized
/// one; "Unknown" when the plan does not fix it.
auto schema_field_type_name(const ir::SchemaField& field) -> std::string {
    if (!field.type.has_value()) {
        return "Unknown";
    }
    switch (*field.type) {
        case ir::ColumnType::Int32:
        case ir::ColumnType::Int64:
            return "Int64";
        case ir::ColumnType::Float32:
        case ir::ColumnType::Float64:
            return "Float64";
        case ir::ColumnType::Bool:
            return "Bool";
        case ir::ColumnType::String:
            return "String";
        case ir::ColumnType::Categorical:
            return "Categorical";
        case ir::ColumnType::Date:
            return "Date";
        case ir::ColumnType::Timestamp:
            return "Timestamp";
        case ir::ColumnType::Decimal:
            return "Decimal";
    }
    return "Unknown";
}

void print_schema(const ir::SchemaInfo& schema) {
    ibex::formatting::print("columns:\n");
    for (const auto& field : schema.fields()) {
        // `?` where the plan does not prove the column free of nulls.
        ibex::formatting::print("  {}: {}{}\n", field.name, schema_field_type_name(field),
                                field.nulls == ir::Nullability::Never ? "" : "?");
    }
}

/// The poisoned columns of a `let` that bound a poisoned table, which is held
/// as a plan scanning a hidden alias (`bind_table_let`): one line per column,
/// for `:schema` and `:head`, which would otherwise show a plain table.
void print_binding_poison(const PlanBinding& binding, const runtime::TableRegistry& tables) {
    if (binding.plan == nullptr || binding.plan->kind() != ir::NodeKind::Scan) {
        return;
    }
    const auto it = tables.find(ir::node_cast<ir::ScanNode>(*binding.plan).source_name());
    if (it == tables.end()) {
        return;
    }
    for (const auto& entry : it->second.columns) {
        if (const auto note = detail::poison_note(entry); !note.empty()) {
            ibex::formatting::print("  {} holds {}\n", entry.name, note);
        }
    }
}

void describe_table(const runtime::Table& table, std::size_t max_rows = 10) {
    print_schema(table);
    print_table(table, max_rows);
}

struct BuiltinDoc {
    std::string_view name;
    std::string_view signature;
    std::string_view summary;
    std::string_view example;
};

constexpr auto kBuiltinDocs = std::to_array<BuiltinDoc>({
    {.name = "mean",
     .signature = "mean(col) -> Float64",
     .summary = "Aggregate mean over each group.",
     .example = "trades[select { avg = mean(price) }, by symbol]"},
    {.name = "sum",
     .signature = "sum(col) -> same numeric type",
     .summary = "Aggregate sum over each group.",
     .example = "trades[select { total = sum(price) }, by symbol]"},
    {.name = "sum_or_null",
     .signature = "sum_or_null(col) -> same numeric type, nullable",
     .summary = "Aggregate sum over non-null values; null when there are none.",
     .example = "trades[select { total = sum_or_null(price) }, by symbol]"},
    {.name = "count",
     .signature = "count() -> Int64  |  count(col) -> Int64",
     .summary = "count() counts rows in the group; count(col) counts its non-null values "
                "(0, not null, when there are none).",
     .example = "orders[select { n = count(), filled = count(fill_px) }, by symbol]"},
    {.name = "min",
     .signature = "min(col) -> same type",
     .summary = "Aggregate minimum. NaN is skipped unless every value is NaN.",
     .example = "trades[select { lo = min(price) }]"},
    {.name = "max",
     .signature = "max(col) -> same type",
     .summary = "Aggregate maximum. NaN is skipped unless every value is NaN.",
     .example = "trades[select { hi = max(price) }]"},
    {.name = "sql_min",
     .signature = "sql_min(col) -> same type",
     .summary = "Aggregate minimum with NaN ranked above every number, as in SQL; "
                "the same result as min.",
     .example = "trades[select { lo = sql_min(price) }]"},
    {.name = "sql_max",
     .signature = "sql_max(col) -> same type",
     .summary = "Aggregate maximum with NaN ranked above every number, as in SQL: "
                "NaN if any value is NaN.",
     .example = "trades[select { hi = sql_max(price) }]"},
    {.name = "first",
     .signature = "first(col) -> same type",
     .summary = "First value in group encounter order.",
     .example = "trades[select { first_px = first(price) }, by symbol]"},
    {.name = "last",
     .signature = "last(col) -> same type",
     .summary = "Last value in group encounter order.",
     .example = "trades[select { last_px = last(price) }, by symbol]"},
    {.name = "median",
     .signature = "median(col) -> Float64",
     .summary = "Aggregate median.",
     .example = "trades[select { med = median(price) }, by symbol]"},
    {.name = "std",
     .signature = "std(col) -> Float64",
     .summary = "Sample standard deviation.",
     .example = "trades[select { vol = std(price) }, by symbol]"},
    {.name = "quantile",
     .signature = "quantile(col, p) -> Float64",
     .summary = "Linear interpolated aggregate quantile.",
     .example = "trades[select { p95 = quantile(price, 0.95) }, by symbol]"},
    {.name = "join_text",
     .signature = "join_text(col, separator) -> String",
     .summary = "Join the texts of the rows in order, with a separator between them.",
     .example = R"(trades[select { venues = join_text(venue, ", ") }, by symbol])"},
    {.name = "scalar",
     .signature = "scalar(table, column) -> scalar",
     .summary = "Extract a scalar value from a one-row table.",
     .example = "scalar(summary, \"avg\")"},
    {.name = "exists",
     .signature = "exists(table[filter k == outer(j)]) -> Bool",
     .summary = "In a filter: true when an inner row matches the outer(...) captures; "
                "composes with ||, &&, and !.",
     .example = "orders[filter exists(items[filter i_order == outer(o_key)])]"},
    {.name = "seq",
     .signature = "seq(from, by) -> Series<Int64|Float64>",
     .summary = "Arithmetic ramp the length of the frame; positional args default to 0 and 1, "
                "and the column is Float64 if either is.",
     .example = "Table(1000)[update { i = seq(), t = seq(0.0, 0.5) }]"},
    {.name = "columns",
     .signature = "columns(table) -> DataFrame",
     .summary = "Return a metadata table of column names.",
     .example = "let cols = columns(trades);"},
    {.name = "as_timeframe",
     .signature = "as_timeframe(table, timestamp_col) -> TimeFrame",
     .summary = "Mark a table as time-indexed and sorted by its timestamp/date column.",
     .example = "let tf = as_timeframe(trades, ts);"},
    {.name = "lag",
     .signature = "lag(col, n) -> Series<T>",
     .summary = "Value n rows before the current row.",
     .example = "trades[update { prev = lag(price, 1) }, by symbol]"},
    {.name = "reverse",
     .signature = "reverse(col) -> Series<T>",
     .summary = "The values in opposite order, within each group under by.",
     .example = "trades[update { left = reverse(cumsum(reverse(qty))) }, by symbol]"},
    {.name = "lead",
     .signature = "lead(col, n) -> Series<T>",
     .summary = "Value n rows after the current row.",
     .example = "trades[update { next = lead(price, 1) }, by symbol]"},
    {.name = "rank",
     .signature = "rank(expr, method = dense, ascending = true) -> Series<Int64>",
     .summary = "Row rank, optionally partitioned by surrounding by clause.",
     .example = "scores[update { r = rank(score, method = dense, ascending = false) }, by dept]"},
    {.name = "round",
     .signature = "round(value, mode) -> Int64",
     .summary = "Round Float64 using nearest/bankers/floor/ceil/trunc.",
     .example = "round(2.5, Bankers)"},
    {.name = "date_trunc",
     .signature = "date_trunc(t, unit) -> Date|Timestamp",
     .summary = "Start of the second, minute, hour, day, week, month, quarter or year.",
     .example = "date_trunc(ts, \"month\")"},
    {.name = "add_months",
     .signature = "add_months(t, n) -> Date|Timestamp",
     .summary = "Move by whole months, to the last day of a shorter one.",
     .example = "add_months(due, 3)"},
    {.name = "make_date",
     .signature = "make_date(year, month, day) -> Date",
     .summary = "The date of a year, month and day, or null if there is none.",
     .example = "make_date(2026, m, 1)"},
    {.name = "parse_date",
     .signature = "parse_date(s, format) -> Date",
     .summary = "The date a text names in a format, or null if it does not match.",
     .example = "parse_date(s, \"%d.%m.%Y\")"},
    {.name = "parse_timestamp",
     .signature = "parse_timestamp(s, format) -> Timestamp",
     .summary = "The time a text names in a format, in UTC, or null if it does not match.",
     .example = "parse_timestamp(s, \"%Y-%m-%d %H:%M:%S\")"},
    {.name = "local_time",
     .signature = "local_time(ts, zone) -> Timestamp",
     .summary = "What the clock in a time zone reads at each instant.",
     .example = "hour(local_time(ts, \"America/New_York\"))"},
    {.name = "strftime",
     .signature = "strftime(t, format) -> String",
     .summary = "Write a date or timestamp in a format.",
     .example = "strftime(ts, \"%Y-%m-%d %H:%M\")"},
    {.name = "round_digits",
     .signature = "round_digits(value, digits) -> Float64",
     .summary = "Round to a number of decimals, or with a negative number to tens and up.",
     .example = "round_digits(price, 2)"},
    {.name = "round_significant",
     .signature = "round_significant(value, digits) -> Float64",
     .summary = "Round to a number of significant digits.",
     .example = "round_significant(price, 3)"},
    {.name = "pow",
     .signature = "pow(base, exponent) -> Float64",
     .summary = "Raise a number to a power.",
     .example = "pow(1.0 + rate, years)"},
    {.name = "pad_start",
     .signature = "pad_start(value, width[, fill])",
     .summary = "Pad the beginning of a string to a Unicode character width.",
     .example = "pad_start(name, 12)"},
    {.name = "pad_end",
     .signature = "pad_end(value, width[, fill])",
     .summary = "Pad the end of a string to a Unicode character width.",
     .example = "pad_end(name, 12)"},
    {.name = "zfill",
     .signature = "zfill(value, width)",
     .summary = "Pad with zeros after an optional sign.",
     .example = "zfill(code, 5)"},
    {.name = "regex_escape",
     .signature = "regex_escape(value)",
     .summary = "Quote regex metacharacters.",
     .example = "regex_escape(name)"},
    {.name = "regex_extract",
     .signature = "regex_extract(value, pattern, group)",
     .summary = "Extract a numbered regex capture or the whole match with group zero.",
     .example = "regex_extract(name, \"[0-9]+\", 0)"},
    {.name = "from_code_point",
     .signature = "from_code_point(n)",
     .summary = "Encode a Unicode scalar value as a string.",
     .example = "from_code_point(9733)"},
    {.name = "regex_contains",
     .signature = "regex_contains(value, pattern)",
     .summary = "Find a RE2 pattern anywhere in a string.",
     .example = "parts[filter regex_contains(p_name, \"green$\")]"},
    {.name = "regex_replace",
     .signature = "regex_replace(value, pattern, replacement[, limit])",
     .summary = "Replace RE2 matches and expand capture references.",
     .example = "regex_replace(name, \"(green)\", \"<$1>\")"},
    {.name = "strip_chars",
     .signature = "strip_chars(value[, chars])",
     .summary = "Trim Unicode whitespace or a supplied character set.",
     .example = "strip_chars(name)"},
    {.name = "strip_chars_start",
     .signature = "strip_chars_start(value[, chars])",
     .summary = "Trim Unicode whitespace or a supplied character set.",
     .example = "strip_chars_start(name)"},
    {.name = "strip_chars_end",
     .signature = "strip_chars_end(value[, chars])",
     .summary = "Trim Unicode whitespace or a supplied character set.",
     .example = "strip_chars_end(name)"},
    {.name = "to_upper",
     .signature = "to_upper(value)",
     .summary = "Convert a string to upper case by the rules of Unicode.",
     .example = "to_upper(name)"},
    {.name = "to_lower",
     .signature = "to_lower(value)",
     .summary = "Convert a string to lower case by the rules of Unicode.",
     .example = "to_lower(name)"},
    {.name = "to_title",
     .signature = "to_title(value)",
     .summary = "Upper case for the first letter of each word and lower case for the rest.",
     .example = "to_title(name)"},
    {.name = "replace_chars",
     .signature = "replace_chars(value, from, to)",
     .summary = "Replace each character of from by the one at the same place in to.",
     .example = R"(replace_chars(code, "-/", "__"))"},
    {.name = "split_get",
     .signature = "split_get(value, separator, index)",
     .summary = "One piece of a text between separators, from 0 or from the end with -1; null if "
                "there is none.",
     .example = "split_get(path, \"/\", -1)"},
    {.name = "repeat",
     .signature = "repeat(value, times)",
     .summary = "The text a number of times in a row.",
     .example = "repeat(\"-\", 10)"},
    {.name = "regex_count",
     .signature = "regex_count(value, pattern) -> Int",
     .summary = "Number of matches that do not overlap.",
     .example = "regex_count(text, \"[aeiou]\")"},
    {.name = "regex_find",
     .signature = "regex_find(value, pattern) -> Int",
     .summary = "Characters before the first match; null if there is none.",
     .example = "regex_find(name, \"[0-9]\")"},
    {.name = "format_fixed",
     .signature = "format_fixed(x, digits)",
     .summary = "Write a number with a fixed number of decimals.",
     .example = "format_fixed(price, 2)"},
    {.name = "contains_fragments",
     .signature = "contains_fragments(value, pattern) -> Bool",
     .summary =
         "Find literal fragments in order. A .* gap can span any characters except a line feed.",
     .example = "parts[filter contains_fragments(p_name, \"forest.*green\")]"},
    {.name = "is_in",
     .signature = "is_in(value, list) -> Bool",
     .summary = "Whether the value equals one in a list literal or a Series. Null for a null.",
     .example = R"(trades[filter is_in(symbol, ["AAPL", "MSFT"])])"},
    {.name = "index_in",
     .signature = "index_in(value, list) -> Int",
     .summary =
         "Where the value is in a list literal or a Series, from 0; null if it is not there.",
     .example = R"(index_in(size, ["S", "M", "L"]))"},
    {.name = "like",
     .signature = "like(value, pattern) -> Bool",
     .summary = "SQL-LIKE match over the whole string: % is any run of characters, _ is one, "
                "\\ escapes. Case-sensitive; negate with !like(...).",
     .example = "parts[filter like(p_name, \"%green%\")]"},
    {.name = "print",
     .signature = "print(value) -> value",
     .summary = "Print a human-readable value in scripts and REPL sessions.",
     .example = "print(trades[select { n = count() }])"},
});

auto find_builtin_doc(std::string_view name) -> const BuiltinDoc* {
    for (const auto& doc : kBuiltinDocs) {
        if (doc.name == name) {
            return &doc;
        }
    }
    return nullptr;
}

void print_help() {
    ibex::formatting::print("Ibex REPL help\n");
    ibex::formatting::print("  :help                 Show this help\n");
    ibex::formatting::print("  :tables               List table bindings\n");
    ibex::formatting::print("  :scalars              List scalar bindings\n");
    ibex::formatting::print("  :functions            List user and extern functions\n");
    ibex::formatting::print("  :imports              List imported libraries and extern origins\n");
    ibex::formatting::print("  :schema <table>       Show column names and types\n");
    ibex::formatting::print("  :head <table> [n]     Show first n rows\n");
    ibex::formatting::print(
        "  :peek <expr>          Evaluate and compactly display an expression, with any\n"
        "                        order-sensitive claims it carries (time index, ordering,\n"
        "                        grouping)\n");
    ibex::formatting::print(
        "  :explain <expr>       Show the read-only physical-plan capability for one expression\n");
    ibex::formatting::print("  :describe <table>     Schema + first rows\n");
    ibex::formatting::print(
        "  :doc <name>           Show docs/signature for a binding or built-in\n");
    ibex::formatting::print("  ?name                 Shorthand for :doc name\n");
    ibex::formatting::print("  :source <fn>          Show source for a user-defined function\n");
    ibex::formatting::print("  :load <file>          Load and execute an .ibex script\n");
    ibex::formatting::print(
        "  :run <file>           Execute a script whole (batch-planned), in a fresh scope\n");
    ibex::formatting::print("  :time <command>       Time exactly one command\n");
    ibex::formatting::print("  :timing [on|off]      Toggle command timing\n");
    ibex::formatting::print("  :comments [on|off]    Toggle script comment echo during :load\n");
    ibex::formatting::print("  :quit                 Exit\n");
}

void print_functions(const FunctionRegistry& functions, const ExternDeclRegistry& extern_decls) {
    if (functions.empty() && extern_decls.empty()) {
        ibex::formatting::print("functions: <none>\n");
        return;
    }
    std::vector<std::string> names;
    names.reserve(functions.size());
    for (const auto& entry : functions) {
        names.push_back(entry.first);
    }
    std::ranges::sort(names);
    if (!names.empty()) {
        ibex::formatting::print("user functions:\n");
        for (const auto& name : names) {
            ibex::formatting::print("  {}\n", function_signature(functions.at(name)));
        }
    }
    names.clear();
    names.reserve(extern_decls.size());
    for (const auto& entry : extern_decls) {
        names.push_back(entry.first);
    }
    std::ranges::sort(names);
    if (!names.empty()) {
        ibex::formatting::print("extern functions:\n");
        for (const auto& name : names) {
            ibex::formatting::print("  {}\n", extern_signature(extern_decls.at(name)));
        }
    }
}

void print_imports(const ImportRegistry& imports, const ExternDeclRegistry& extern_decls) {
    if (imports.empty()) {
        ibex::formatting::print("imports: <none>\n");
    } else {
        std::vector<std::string> names(imports.begin(), imports.end());
        std::ranges::sort(names);
        ibex::formatting::print("imports:");
        for (const auto& name : names) {
            ibex::formatting::print(" {}", name);
        }
        ibex::formatting::print("\n");
    }

    robin_hood::unordered_map<std::string, std::vector<std::string>> by_source;
    for (const auto& [name, decl] : extern_decls) {
        if (!decl.source_path.empty()) {
            by_source[decl.source_path].push_back(name);
        }
    }
    if (by_source.empty()) {
        return;
    }
    std::vector<std::string> sources;
    sources.reserve(by_source.size());
    for (const auto& [source, _] : by_source) {
        sources.push_back(source);
    }
    std::ranges::sort(sources);
    ibex::formatting::print("extern origins:\n");
    for (const auto& source : sources) {
        auto& names = by_source[source];
        std::ranges::sort(names);
        // The namespaces a source declares into, which need not match its name.
        std::vector<std::string> namespaces;
        for (const auto& name : names) {
            const auto ns = std::string(parser::namespace_of(name));
            if (!ns.empty() && std::ranges::find(namespaces, ns) == namespaces.end()) {
                namespaces.push_back(ns);
            }
        }
        std::string label = source;
        if (!namespaces.empty()) {
            label += " [namespace";
            for (const auto& ns : namespaces) {
                label += " " + ns;
            }
            label += ']';
        }
        ibex::formatting::print("  {}:", label);
        for (const auto& name : names) {
            ibex::formatting::print(" {}", name);
        }
        ibex::formatting::print("\n");
    }
}

void print_doc_text(const DeclarationDocRegistry& declaration_docs, const std::string& key) {
    const auto doc_it = declaration_docs.find(key);
    if (doc_it == declaration_docs.end() || doc_it->second.empty()) {
        return;
    }
    ibex::formatting::print("doc:\n");
    std::string_view text = doc_it->second;
    while (!text.empty()) {
        const auto newline = text.find('\n');
        auto line = newline == std::string_view::npos ? text : text.substr(0, newline);
        ibex::formatting::print("  {}\n", line);
        if (newline == std::string_view::npos) {
            break;
        }
        text.remove_prefix(newline + 1);
    }
}

void print_doc(std::string_view name, const runtime::TableRegistry& tables,
               const LazyTableRegistry& lazy_tables, const runtime::ScalarRegistry& scalars,
               const ColumnRegistry& columns, const ModelRegistry& models,
               const FunctionRegistry& functions, const ExternDeclRegistry& extern_decls,
               const DeclarationDocRegistry& declaration_docs, const ImportRegistry& imports) {
    if (name.empty()) {
        ibex::formatting::print("usage: :doc <name>\n");
        return;
    }
    const std::string key{name};
    if (const auto it = tables.find(key); it != tables.end()) {
        ibex::formatting::print("table {}\n", key);
        print_schema(it->second);
        ibex::formatting::print("rows: {}\n", it->second.rows());
        return;
    }
    if (const auto it = lazy_tables.find(key); it != lazy_tables.end()) {
        ibex::formatting::print("table {}\n", key);
        print_schema(lazy_schema_info(*it->second));
        ibex::formatting::print("rows: {}\n", it->second->rows());
        return;
    }
    if (const auto it = lazy_tables.plans.find(key); it != lazy_tables.plans.end()) {
        ibex::formatting::print("table {} (a plan: runs where it is read)\n", key);
        print_schema(it->second.schema);
        return;
    }
    if (const auto it = scalars.find(key); it != scalars.end()) {
        ibex::formatting::print("scalar {}: {} = {}\n", key, scalar_value_type_name(it->second),
                                format_scalar(it->second));
        return;
    }
    if (const auto it = columns.find(key); it != columns.end()) {
        ibex::formatting::print("column {}: {}\n", key, column_type_name(it->second));
        return;
    }
    if (const auto it = models.find(key); it != models.end()) {
        ibex::formatting::print("model {}\n", key);
        ibex::formatting::print("  method: {}\n", it->second.method);
        ibex::formatting::print("  observations: {}\n", it->second.n_obs);
        ibex::formatting::print("  r_squared: {}\n",
                                runtime::format_float_mixed(it->second.r_squared));
        return;
    }
    if (const auto it = functions.find(key); it != functions.end()) {
        ibex::formatting::print("{}\n", function_signature(it->second));
        print_doc_text(declaration_docs, key);
        ibex::formatting::print("source: use :source {}\n", key);
        return;
    }
    if (const auto it = extern_decls.find(key); it != extern_decls.end()) {
        ibex::formatting::print("{}\n", extern_signature(it->second));
        print_doc_text(declaration_docs, key);
        if (!it->second.source_path.empty()) {
            ibex::formatting::print("origin: {}\n", it->second.source_path);
        }
        return;
    }
    if (imports.contains(key)) {
        ibex::formatting::print("import \"{}\"\n", key);
        return;
    }
    if (const auto* doc = find_builtin_doc(name); doc != nullptr) {
        ibex::formatting::print("{}\n", doc->signature);
        ibex::formatting::print("{}\n", doc->summary);
        if (!doc->example.empty()) {
            ibex::formatting::print("example: {}\n", doc->example);
        }
        return;
    }
    ibex::formatting::print("no documentation for '{}'\n", name);
}

void print_source(std::string_view name, const FunctionRegistry& functions,
                  const FunctionSourceRegistry& sources) {
    if (name.empty()) {
        ibex::formatting::print("usage: :source <function>\n");
        return;
    }
    const std::string key{name};
    const auto fn_it = functions.find(key);
    if (fn_it == functions.end()) {
        ibex::formatting::print("error: unknown user function '{}'\n", name);
        return;
    }
    const auto source_it = sources.find(key);
    if (source_it != sources.end() && !source_it->second.empty()) {
        ibex::formatting::print("{}\n", source_it->second);
        return;
    }
    ibex::formatting::print("{} {{\n", function_signature(fn_it->second));
    ibex::formatting::print("  <source unavailable>\n");
    ibex::formatting::print("}}\n");
}

auto column_bytes(const runtime::ColumnEntry& entry) -> std::size_t {
    std::size_t bytes = std::visit(
        [](const auto& col) -> std::size_t {
            using ColType = std::decay_t<decltype(col)>;
            if constexpr (std::is_same_v<ColType, Column<std::string>>) {
                return (col.size() * sizeof(std::uint32_t))  // offsets
                       + (col.size() == 0 ? 0 : col.offsets_data()[col.size()]);
            } else if constexpr (std::is_same_v<ColType, Column<Categorical>>) {
                std::size_t dict_chars = 0;
                for (const auto& s : col.dictionary()) {
                    dict_chars += s.size();
                }
                return (col.size() * sizeof(Column<Categorical>::code_type)) + dict_chars;
            } else if constexpr (std::is_same_v<ColType, Column<bool>>) {
                return (col.size() + 7) / 8;
            } else {
                using V = ColType::value_type;
                return col.size() * sizeof(V);
            }
        },
        *entry.column);
    if (entry.validity.has_value()) {
        bytes += (entry.validity->size() + 7) / 8;
    }
    return bytes;
}

auto format_bytes(std::size_t bytes) -> std::string {
    constexpr double kKiB = 1024.0;
    constexpr double kMiB = kKiB * 1024.0;
    constexpr double kGiB = kMiB * 1024.0;
    const auto b = static_cast<double>(bytes);
    if (b >= kGiB) {
        return ibex::formatting::format("{:.2f} GiB", b / kGiB);
    }
    if (b >= kMiB) {
        return ibex::formatting::format("{:.1f} MiB", b / kMiB);
    }
    if (b >= kKiB) {
        return ibex::formatting::format("{:.1f} KiB", b / kKiB);
    }
    return ibex::formatting::format("{} B", bytes);
}

/// Compact one-shot inspection: types + first rows + total row count + an
/// estimated in-memory footprint. Replaces the `:schema` / `:head` /
/// length-query loop a typical exploratory session leans on.
void peek_table(const runtime::Table& table, std::size_t max_rows = 5) {
    ibex::formatting::print("rows: {}", table.rows());
    if (!table.columns.empty()) {
        std::size_t total = 0;
        for (const auto& entry : table.columns) {
            total += column_bytes(entry);
        }
        ibex::formatting::print("  cols: {}  ~{}", table.columns.size(), format_bytes(total));
        // The order-sensitive claims a table carries. They decide real
        // behaviour -- `order` skips its work when the ordering already
        // satisfies it, `take first` reads the ordering and refuses a value
        // without one, and the grouping arms the row-order guard on lag/
        // rolling -- so a session needs a way to see them rather than
        // inferring them from how a binding was built.
        if (table.time_index().has_value()) {
            ibex::formatting::print("  time_index: {}", *table.time_index());
        }
        if (table.ordering().has_value() && !table.ordering()->empty()) {
            std::string keys;
            for (const auto& key : *table.ordering()) {
                if (!keys.empty()) {
                    keys += ", ";
                }
                keys += key.name;
                keys += key.ascending ? " asc" : " desc";
                if (key.nulls_first) {
                    keys += "_nulls_first";
                }
            }
            const auto basis = table.properties().ordering_basis();
            ibex::formatting::print("  ordered by: {}{}", keys,
                                    basis == runtime::OrderingBasis::Shortened
                                        ? " (later keys dropped)"
                                    : basis == runtime::OrderingBasis::Source ? " (says the source)"
                                                                              : "");
        }
        if (!table.grouped_by().empty()) {
            std::string keys;
            for (const auto& key : table.grouped_by()) {
                if (!keys.empty()) {
                    keys += ", ";
                }
                keys += key;
            }
            ibex::formatting::print("  grouped by: {}", keys);
        }
    }
    ibex::formatting::print("\n");
    if (table.columns.empty()) {
        ibex::formatting::print("<empty>\n");
        return;
    }

    const std::size_t shown_rows = std::min(table.rows(), max_rows);
    const std::size_t col_count = table.columns.size();

    std::vector<std::string> type_row(col_count);
    std::vector<std::size_t> widths(col_count);
    std::vector<std::vector<std::string>> cells(col_count);
    for (std::size_t c = 0; c < col_count; ++c) {
        type_row[c] = std::string("<") + column_type_name(*table.columns[c].column) + ">";
        widths[c] = std::max(table.columns[c].name.size(), type_row[c].size());
        cells[c].reserve(shown_rows);
        for (std::size_t r = 0; r < shown_rows; ++r) {
            auto cell = runtime::format_cell(table.columns[c], r);
            widths[c] = std::max(widths[c], cell.size());
            cells[c].push_back(std::move(cell));
        }
    }

    const auto print_sep = [&] {
        ibex::formatting::print("+");
        for (std::size_t c = 0; c < col_count; ++c) {
            ibex::formatting::print("{:-<{}}+", "", widths[c] + 2);
        }
        ibex::formatting::print("\n");
    };

    print_sep();
    ibex::formatting::print("|");
    for (std::size_t c = 0; c < col_count; ++c) {
        ibex::formatting::print(" {:<{}} |", table.columns[c].name, widths[c]);
    }
    ibex::formatting::print("\n|");
    for (std::size_t c = 0; c < col_count; ++c) {
        ibex::formatting::print(" {:<{}} |", type_row[c], widths[c]);
    }
    ibex::formatting::print("\n");
    print_sep();
    for (std::size_t r = 0; r < shown_rows; ++r) {
        ibex::formatting::print("|");
        for (std::size_t c = 0; c < col_count; ++c) {
            ibex::formatting::print(" {:<{}} |", cells[c][r], widths[c]);
        }
        ibex::formatting::print("\n");
    }
    print_sep();
    if (table.rows() > shown_rows) {
        ibex::formatting::print("... ({} more rows)\n", table.rows() - shown_rows);
    }
}

bool starts_with_command(std::string_view text, std::string_view command) {
    if (!text.starts_with(command)) {
        return false;
    }
    if (text.size() == command.size()) {
        return true;
    }
    const auto next = static_cast<unsigned char>(text[command.size()]);
    return std::isspace(next) != 0;
}

std::string parse_load_path(std::string_view text) {
    const std::string_view view = trim(text);
    if (view.empty()) {
        return {};
    }
    if (view.front() == '"' || view.front() == '\'') {
        const char quote = view.front();
        const auto end = view.find(quote, 1);
        if (end != std::string_view::npos) {
            return std::string(view.substr(1, end - 1));
        }
    }
    return std::string(view);
}

std::size_t parse_optional_size(std::string_view text, std::size_t default_value) {
    text = trim(text);
    if (text.empty()) {
        return default_value;
    }
    std::size_t value = 0;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
    if (result.ec != std::errc()) {
        return default_value;
    }
    return value;
}

void print_elapsed(std::chrono::steady_clock::duration elapsed) {
    using namespace std::chrono;
    auto micros = duration_cast<microseconds>(elapsed).count();
    if (micros < 1000) {
        ibex::formatting::print("time: {} us\n", micros);
        return;
    }
    if (micros < 1000L * 1000L) {
        ibex::formatting::print("time: {:.3f} ms\n", static_cast<double>(micros) / 1000.0);
        return;
    }
    ibex::formatting::print("time: {:.3f} s\n", static_cast<double>(micros) / 1'000'000.0);
}

auto make_temp_table_name() -> std::string {
    static std::size_t counter = 0;
    return "_fn_tmp" + std::to_string(counter++);
}

auto has_model_result(const runtime::ModelResult& model) -> bool {
    return !model.method.empty();
}

auto extract_compile_time_string_list(const parser::Expr& expr)
    -> std::optional<std::vector<std::string>> {
    const auto* array = std::get_if<parser::ArrayLiteralExpr>(&expr.node);
    if (array == nullptr) {
        return std::nullopt;
    }
    std::vector<std::string> values;
    values.reserve(array->elements.size());
    for (const auto& element : array->elements) {
        const auto* literal = std::get_if<parser::LiteralExpr>(&element->node);
        if (literal == nullptr || !std::holds_alternative<std::string>(literal->value)) {
            return std::nullopt;
        }
        values.push_back(std::get<std::string>(literal->value));
    }
    return values;
}

auto extract_compile_time_string_list(const runtime::Table& table)
    -> std::optional<std::vector<std::string>> {
    if (table.columns.size() != 1 || table.columns.front().name != "name") {
        return std::nullopt;
    }
    const auto& entry = table.columns.front();
    const auto* names = std::get_if<ibex::Column<std::string>>(entry.column.get());
    if (names == nullptr) {
        return std::nullopt;
    }
    if (entry.validity.has_value()) {
        for (std::size_t row = 0; row < names->size(); ++row) {
            if (!(*entry.validity)[row]) {
                return std::nullopt;
            }
        }
    }
    std::vector<std::string> values;
    values.reserve(names->size());
    for (const auto& value : *names) {
        values.emplace_back(value);
    }
    return values;
}

auto lookup_model_binding(const parser::CallExpr& call, const ModelRegistry& models)
    -> std::expected<const runtime::ModelResult*, std::string> {
    if (call.args.size() != 1 || !call.named_args.empty()) {
        return std::unexpected(call.callee + ": expected exactly one model binding argument");
    }
    const auto* ident = std::get_if<parser::IdentifierExpr>(&call.args[0]->node);
    if (ident == nullptr) {
        return std::unexpected(call.callee + ": argument must be a model binding name");
    }
    const auto it = models.find(ident->name);
    if (it == models.end()) {
        return std::unexpected(call.callee + ": unknown model binding '" + ident->name + "'");
    }
    return &it->second;
}

auto eval_model_table_accessor(const parser::CallExpr& call, const ModelRegistry& models)
    -> std::expected<runtime::Table, std::string> {
    auto model = lookup_model_binding(call, models);
    if (!model) {
        return std::unexpected(model.error());
    }
    if (call.callee == "coef" || call.callee == "model_coef") {
        return model.value()->coefficients;
    }
    if (call.callee == "summary" || call.callee == "model_summary") {
        return model.value()->summary;
    }
    if (call.callee == "fitted" || call.callee == "model_fitted") {
        return model.value()->fitted_values;
    }
    if (call.callee == "importance" || call.callee == "model_importance") {
        return model.value()->importance;
    }
    if (call.callee == "model_stats") {
        return model.value()->stats;
    }
    return model.value()->residuals;
}

auto eval_model_scalar_accessor(const parser::CallExpr& call, const ModelRegistry& models)
    -> std::expected<runtime::ScalarValue, std::string> {
    auto model = lookup_model_binding(call, models);
    if (!model) {
        return std::unexpected(model.error());
    }
    auto r_squared = runtime::model_r_squared(*model.value());
    if (!r_squared) {
        return std::unexpected(std::move(r_squared.error()));
    }
    return runtime::ScalarValue{*r_squared};
}

/// Which functions touch resources, as the registries declare them now (see
/// `parser::ResourceFunctions`); build a new one after declarations change.
auto resource_functions(const FunctionRegistry& functions, const ExternDeclRegistry& extern_decls)
    -> parser::ResourceFunctions {
    return {[&extern_decls](std::string_view name) -> const parser::ExternDecl* {
                const auto it = extern_decls.find(std::string(name));
                return it == extern_decls.end() ? nullptr : &it->second;
            },
            [&functions](std::string_view name) -> const parser::FunctionDecl* {
                const auto it = functions.find(std::string(name));
                return it == functions.end() ? nullptr : &it->second;
            }};
}

constexpr std::string_view kResourcePlacementError = parser::ResourceFunctions::kPlacementError;

auto eval_table_expr(parser::Expr& expr, runtime::TableRegistry& tables,
                     LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                     ColumnRegistry& columns, ModelRegistry& models,
                     const FunctionRegistry& functions, CompileTimeListRegistry& compile_time_lists,
                     const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs,
                     runtime::ModelResult* model_out = nullptr,
                     const runtime::TableChunkSink* explicit_sink = nullptr)
    -> std::expected<runtime::Table, std::string>;

auto eval_scalar_expr(parser::Expr& expr, runtime::TableRegistry& tables,
                      LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                      ColumnRegistry& columns, ModelRegistry& models,
                      const FunctionRegistry& functions,
                      CompileTimeListRegistry& compile_time_lists,
                      const ExternDeclRegistry& extern_decls,
                      const runtime::ExternRegistry& externs)
    -> std::expected<runtime::ScalarValue, std::string>;

/// A bare NULL has no type of its own; where a declaration names one -- an
/// annotated `let`, a parameter, a return type -- it is a null of that type.
/// Anything else is evaluated as usual.
auto eval_scalar_for(parser::Expr& expr, const parser::Type& declared,
                     runtime::TableRegistry& tables, LazyTableRegistry& lazy_tables,
                     runtime::ScalarRegistry& scalars, ColumnRegistry& columns,
                     ModelRegistry& models, const FunctionRegistry& functions,
                     CompileTimeListRegistry& compile_time_lists,
                     const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs)
    -> std::expected<runtime::ScalarValue, std::string> {
    const auto* st = std::get_if<parser::ScalarType>(&declared.arg);
    if (declared.kind == parser::Type::Kind::Scalar && st != nullptr &&
        is_null_literal_expr(expr)) {
        return runtime::ScalarValue{null_of_scalar_type(*st, declared.decimal)};
    }
    return eval_scalar_expr(expr, tables, lazy_tables, scalars, columns, models, functions,
                            compile_time_lists, extern_decls, externs);
}

/// One argument of an extern call. Externs take null-free arguments (SPEC.md
/// Section 6.7): a null -- a NULL typed by the parameter included -- is
/// rejected here, in front of the call, as the runtime's extern path does.
auto eval_extern_arg(const BoundCallArg& arg, std::string_view callee,
                     runtime::TableRegistry& tables, LazyTableRegistry& lazy_tables,
                     runtime::ScalarRegistry& scalars, ColumnRegistry& columns,
                     ModelRegistry& models, const FunctionRegistry& functions,
                     CompileTimeListRegistry& compile_time_lists,
                     const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs)
    -> std::expected<runtime::ScalarValue, std::string> {
    if (std::holds_alternative<parser::ArrayLiteralExpr>(arg.expr->node)) {
        return std::unexpected(std::string(callee) + ": argument '" + arg.param->name +
                               "' expects a scalar, not a list");
    }
    auto value = eval_scalar_for(*arg.expr, arg.param->type, tables, lazy_tables, scalars, columns,
                                 models, functions, compile_time_lists, extern_decls, externs);
    if (value && runtime::is_null_scalar(*value)) {
        return std::unexpected(std::string(callee) + ": null argument '" + arg.param->name +
                               "' in extern function call");
    }
    return value;
}

// Evaluate a call to a "series function": an aggregate (max/sum/mean/… reducing a
// series to a scalar) or a row-wise scalar builtin (abs/sqrt/pmax/… applied
// element-wise when any argument is a series, else to scalars). Returns a
// ScalarValue or, for an element-wise result, a ColumnValue. Precondition:
// ir::is_aggregate_func(callee) || runtime::is_scalar_builtin(callee).
auto eval_series_call(parser::CallExpr& call, runtime::TableRegistry& tables,
                      LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                      ColumnRegistry& columns, ModelRegistry& models,
                      const FunctionRegistry& functions,
                      CompileTimeListRegistry& compile_time_lists,
                      const ExternDeclRegistry& extern_decls,
                      const runtime::ExternRegistry& externs)
    -> std::expected<EvalValue, std::string>;

auto eval_function_call(parser::CallExpr& call, runtime::TableRegistry& tables,
                        LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                        ColumnRegistry& columns, ModelRegistry& models,
                        const FunctionRegistry& functions,
                        CompileTimeListRegistry& compile_time_lists,
                        const ExternDeclRegistry& extern_decls,
                        const runtime::ExternRegistry& externs)
    -> std::expected<EvalValue, std::string>;

/// The value of a resource-function call: an evaluator value, or a resource.
using ResourceCallValue = std::variant<EvalValue, runtime::ResourcePtr>;
class ResourceCalls;
auto run_function(parser::CallExpr& call, const parser::FunctionDecl& fn,
                  runtime::TableRegistry& tables, LazyTableRegistry& lazy_tables,
                  runtime::ScalarRegistry& scalars, ColumnRegistry& columns, ModelRegistry& models,
                  const FunctionRegistry& functions, CompileTimeListRegistry& compile_time_lists,
                  const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs,
                  ResourceCalls* resource_calls) -> std::expected<ResourceCallValue, std::string>;

auto try_bind_lazy_source(parser::Expr& expr, runtime::TableRegistry& tables,
                          LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                          ColumnRegistry& columns, ModelRegistry& models,
                          const FunctionRegistry& functions,
                          CompileTimeListRegistry& compile_time_lists,
                          const ExternDeclRegistry& extern_decls,
                          const runtime::ExternRegistry& externs)
    -> std::optional<std::expected<runtime::LazyTablePtr, std::string>>;

/// Undoes the inline-source rewrites made while evaluating one expression:
/// restores the replaced sub-expressions and retires the temp lazy bindings.
/// The AST must come back unchanged because the same Expr can be evaluated again
/// (a user function called twice), and the second evaluation must not reference a
/// temp name the first one dropped.
struct InlineSourceRewrites {
    LazyTableRegistry* lazy_tables = nullptr;
    std::vector<std::pair<parser::ExprPtr*, parser::ExprPtr>> replaced;
    std::vector<std::string> temp_names;

    explicit InlineSourceRewrites(LazyTableRegistry* registry) : lazy_tables(registry) {}
    InlineSourceRewrites(const InlineSourceRewrites&) = delete;
    auto operator=(const InlineSourceRewrites&) -> InlineSourceRewrites& = delete;
    InlineSourceRewrites(InlineSourceRewrites&&) = delete;
    auto operator=(InlineSourceRewrites&&) -> InlineSourceRewrites& = delete;

    ~InlineSourceRewrites() {
        for (auto& [slot, original] : replaced) {
            *slot = std::move(original);
        }
        if (lazy_tables != nullptr) {
            for (const auto& name : temp_names) {
                lazy_tables->erase(name);
            }
        }
    }
};

auto rewrite_inline_sources(parser::Expr& expr, InlineSourceRewrites& rewrites,
                            runtime::TableRegistry& tables, LazyTableRegistry& lazy_tables,
                            runtime::ScalarRegistry& scalars, ColumnRegistry& columns,
                            ModelRegistry& models, const FunctionRegistry& functions,
                            CompileTimeListRegistry& compile_time_lists,
                            const ExternDeclRegistry& extern_decls,
                            const runtime::ExternRegistry& externs) -> std::optional<std::string>;

// model_predict(m, newdata): look up the model binding `m`, evaluate `newdata`
// as a table, and predict by reusing the model's native handle.
auto eval_model_predict(parser::CallExpr& call, runtime::TableRegistry& tables,
                        LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                        ColumnRegistry& columns, ModelRegistry& models,
                        const FunctionRegistry& functions,
                        CompileTimeListRegistry& compile_time_lists,
                        const ExternDeclRegistry& extern_decls,
                        const runtime::ExternRegistry& externs)
    -> std::expected<runtime::Table, std::string> {
    if (call.args.size() != 2 || !call.named_args.empty()) {
        return std::unexpected(call.callee + ": expected (model, newdata)");
    }
    const auto* ident = std::get_if<parser::IdentifierExpr>(&call.args[0]->node);
    if (ident == nullptr) {
        return std::unexpected(call.callee + ": first argument must be a model binding name");
    }
    const auto it = models.find(ident->name);
    if (it == models.end()) {
        return std::unexpected(call.callee + ": unknown model binding '" + ident->name + "'");
    }
    auto newdata = eval_table_expr(*call.args[1], tables, lazy_tables, scalars, columns, models,
                                   functions, compile_time_lists, extern_decls, externs);
    if (!newdata) {
        return std::unexpected(newdata.error());
    }
    return runtime::predict_model(it->second, newdata.value(), externs);
}

/// A call only the REPL can evaluate: it reads a table (`scalar`), calls a
/// user `fn` or an extern, reads a model, or aggregates a series. Unknown
/// names stay here too, for the REPL's list of what is available. Everything
/// else in a scalar expression -- operators, `case`, casts, `round`, string
/// interpolation, NULL, the row-local builtins -- is the runtime's.
auto is_repl_call(const parser::CallExpr& call, const FunctionRegistry& functions,
                  const ExternDeclRegistry& extern_decls) -> bool {
    if (call.callee == "scalar" || functions.contains(call.callee) ||
        extern_decls.contains(call.callee) || ir::is_model_scalar_accessor(call.callee) ||
        ir::is_aggregate_func(call.callee)) {
        return true;
    }
    return !(call.callee == "__null" || call.callee == "panic" || call.callee == "__interp" ||
             call.callee == "round" || is_cast_callee(call.callee) ||
             runtime::is_scalar_builtin(call.callee));
}

/// True when `expr` holds a call only the REPL can evaluate.
auto contains_repl_call(const parser::Expr& expr, const FunctionRegistry& functions,
                        const ExternDeclRegistry& extern_decls) -> bool {
    const auto holds = [&](const parser::ExprPtr& e) {
        return e != nullptr && contains_repl_call(*e, functions, extern_decls);
    };
    return std::visit(
        [&](const auto& node) -> bool {
            using N = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<N, parser::CallExpr>) {
                return is_repl_call(node, functions, extern_decls) ||
                       std::ranges::any_of(node.args, holds) ||
                       std::ranges::any_of(node.named_args, [&](const parser::NamedArg& arg) {
                           return holds(arg.value);
                       });
            } else if constexpr (std::is_same_v<N, parser::CaseExpr>) {
                return holds(node.selector) || holds(node.else_value) ||
                       std::ranges::any_of(node.arms, [&](const parser::CaseArm& arm) {
                           return holds(arm.condition) || holds(arm.value);
                       });
            } else if constexpr (std::is_same_v<N, parser::UnaryExpr> ||
                                 std::is_same_v<N, parser::GroupExpr>) {
                return holds(node.expr);
            } else if constexpr (std::is_same_v<N, parser::BinaryExpr>) {
                return holds(node.left) || holds(node.right);
            } else {
                return false;
            }
        },
        expr.node);
}

auto eval_on_runtime(parser::Expr& expr, bool allow_series, runtime::TableRegistry& tables,
                     LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                     ColumnRegistry& columns, ModelRegistry& models,
                     const FunctionRegistry& functions, CompileTimeListRegistry& compile_time_lists,
                     const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs)
    -> std::expected<EvalValue, std::string>;

auto eval_expr_value(parser::Expr& expr, runtime::TableRegistry& tables,
                     LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                     ColumnRegistry& columns, ModelRegistry& models,
                     const FunctionRegistry& functions, CompileTimeListRegistry& compile_time_lists,
                     const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs,
                     runtime::ModelResult* model_out = nullptr)
    -> std::expected<EvalValue, std::string> {
    if (const auto* group = std::get_if<parser::GroupExpr>(&expr.node)) {
        return eval_expr_value(*group->expr, tables, lazy_tables, scalars, columns, models,
                               functions, compile_time_lists, extern_decls, externs, model_out);
    }
    if (const auto* array = std::get_if<parser::ArrayLiteralExpr>(&expr.node)) {
        auto series = eval_series_literal(*array);
        if (!series) {
            return std::unexpected(series.error());
        }
        if (series->validity.has_value()) {
            return std::unexpected(std::string{kNullSeriesBindingError});
        }
        return EvalValue{std::move(series->column)};
    }
    // Operators, literals, `case`, casts, round, templates, NULL and the
    // row-local builtins run on the runtime's engine: over a series, as a
    // column. The calls only the REPL can evaluate are handled below.
    if (const auto* call = std::get_if<parser::CallExpr>(&expr.node);
        std::holds_alternative<parser::LiteralExpr>(expr.node) ||
        std::holds_alternative<parser::BinaryExpr>(expr.node) ||
        std::holds_alternative<parser::UnaryExpr>(expr.node) ||
        std::holds_alternative<parser::CaseExpr>(expr.node) ||
        (call != nullptr && !is_repl_call(*call, functions, extern_decls))) {
        return eval_on_runtime(expr, /*allow_series=*/true, tables, lazy_tables, scalars, columns,
                               models, functions, compile_time_lists, extern_decls, externs);
    }
    if (const auto* ident = std::get_if<parser::IdentifierExpr>(&expr.node)) {
        if (const auto it = scalars.find(ident->name); it != scalars.end()) {
            return EvalValue{it->second};
        }
        if (const auto it = columns.find(ident->name); it != columns.end()) {
            return EvalValue{it->second};
        }
    }
    if (auto* call = std::get_if<parser::CallExpr>(&expr.node)) {
        if (ir::is_model_table_accessor(call->callee)) {
            auto table = eval_model_table_accessor(*call, models);
            if (!table) {
                return std::unexpected(table.error());
            }
            return EvalValue{std::move(table.value())};
        }
        if (ir::is_model_predict(call->callee)) {
            auto table = eval_model_predict(*call, tables, lazy_tables, scalars, columns, models,
                                            functions, compile_time_lists, extern_decls, externs);
            if (!table) {
                return std::unexpected(table.error());
            }
            return EvalValue{std::move(table.value())};
        }
        if (ir::is_model_scalar_accessor(call->callee)) {
            auto scalar = eval_model_scalar_accessor(*call, models);
            if (!scalar) {
                return std::unexpected(scalar.error());
            }
            return EvalValue{std::move(scalar.value())};
        }
        if (call->callee == "print") {
            if (call->args.size() != 1 || !call->named_args.empty()) {
                return std::unexpected("print: expected exactly one argument");
            }
            auto inner =
                eval_expr_value(*call->args[0], tables, lazy_tables, scalars, columns, models,
                                functions, compile_time_lists, extern_decls, externs);
            if (!inner) {
                return std::unexpected(inner.error());
            }
            // Display as a side effect and pass the value through unchanged, so
            // `print(x)` composes (e.g. `let y = print(x);` shows and binds).
            render_eval_value(inner.value(), /*requested=*/true);
            return inner;
        }
        if (call->callee == "seed_rng") {
            if (call->args.size() != 1 || !call->named_args.empty()) {
                return std::unexpected("seed_rng: expected exactly one argument (seed: Int)");
            }
            auto seed_val =
                eval_scalar_expr(*call->args[0], tables, lazy_tables, scalars, columns, models,
                                 functions, compile_time_lists, extern_decls, externs);
            if (!seed_val) {
                return std::unexpected(seed_val.error());
            }
            if (!std::holds_alternative<std::int64_t>(*seed_val)) {
                return std::unexpected("seed_rng: argument must be an integer");
            }
            const auto seed = static_cast<std::uint64_t>(std::get<std::int64_t>(*seed_val));
            runtime::reseed(seed);
            // Return the seed so the REPL can confirm what was set.
            return EvalValue{static_cast<std::int64_t>(seed)};
        }
        if (call->callee == "scalar") {
            auto scalar = eval_scalar_expr(expr, tables, lazy_tables, scalars, columns, models,
                                           functions, compile_time_lists, extern_decls, externs);
            if (!scalar) {
                return std::unexpected(scalar.error());
            }
            return EvalValue{std::move(scalar.value())};
        }
        if (functions.contains(call->callee)) {
            return eval_function_call(*call, tables, lazy_tables, scalars, columns, models,
                                      functions, compile_time_lists, extern_decls, externs);
        }
        if (extern_decls.contains(call->callee)) {
            const auto& decl = extern_decls.at(call->callee);
            if (decl.return_type.kind == parser::Type::Kind::Scalar) {
                auto scalar =
                    eval_scalar_expr(expr, tables, lazy_tables, scalars, columns, models, functions,
                                     compile_time_lists, extern_decls, externs);
                if (!scalar) {
                    return std::unexpected(scalar.error());
                }
                return EvalValue{std::move(scalar.value())};
            }
            auto table =
                eval_table_expr(expr, tables, lazy_tables, scalars, columns, models, functions,
                                compile_time_lists, extern_decls, externs, model_out);
            if (!table) {
                return std::unexpected(table.error());
            }
            return EvalValue{std::move(table.value())};
        }
        // Aggregates over a series (max/sum/mean/… -> scalar), routed here
        // rather than treated as a table function.
        if (ir::is_aggregate_func(call->callee)) {
            return eval_series_call(*call, tables, lazy_tables, scalars, columns, models, functions,
                                    compile_time_lists, extern_decls, externs);
        }
    }
    auto table = eval_table_expr(expr, tables, lazy_tables, scalars, columns, models, functions,
                                 compile_time_lists, extern_decls, externs, model_out);
    if (!table) {
        return std::unexpected(table.error());
    }
    return EvalValue{std::move(table.value())};
}

/// Push one extern argument onto `args`. A `Series<T>` parameter takes one whole
/// column -- a list literal (an empty `[]` typed by the parameter) or a
/// let-bound series -- of exactly its element type; any other parameter a
/// scalar (`eval_extern_arg`). Externs take null-free arguments, so a null
/// element is rejected too (SPEC.md Section 11.2).
auto push_extern_arg(runtime::ExternArgs& args, const BoundCallArg& arg, std::string_view callee,
                     runtime::TableRegistry& tables, LazyTableRegistry& lazy_tables,
                     runtime::ScalarRegistry& scalars, ColumnRegistry& columns,
                     ModelRegistry& models, const FunctionRegistry& functions,
                     CompileTimeListRegistry& compile_time_lists,
                     const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs)
    -> std::expected<void, std::string> {
    if (arg.param->type.kind != parser::Type::Kind::Series) {
        auto value = eval_extern_arg(arg, callee, tables, lazy_tables, scalars, columns, models,
                                     functions, compile_time_lists, extern_decls, externs);
        if (!value) {
            return std::unexpected(std::move(value.error()));
        }
        args.push_back(std::move(*value));
        return {};
    }
    const auto fail = [&](const std::string& why) {
        return std::unexpected(std::string(callee) + ": argument '" + arg.param->name +
                               "': " + why);
    };
    const auto* element_type = std::get_if<parser::ScalarType>(&arg.param->type.arg);
    if (element_type == nullptr || *element_type == parser::ScalarType::Decimal) {
        return fail("this Series element type is not supported for an extern parameter");
    }
    const auto any_null = [](const runtime::ValidityBitmap& validity) {
        for (std::size_t row = 0; row < validity.size(); ++row) {
            if (!validity[row]) {
                return true;
            }
        }
        return false;
    };
    runtime::ColumnValue column = empty_series_for_type(*element_type);
    bool has_null = false;
    if (const auto* array = std::get_if<parser::ArrayLiteralExpr>(&arg.expr->node)) {
        auto series = eval_series_literal(*array, *element_type);
        if (!series) {
            return fail(series.error());
        }
        column = std::move(series->column);
        has_null = series->validity.has_value() && any_null(*series->validity);
    } else {
        // A let-bound list, as lowering accepts: the REPL and a compiled program
        // take the same arguments.
        if (!std::holds_alternative<parser::IdentifierExpr>(arg.expr->node)) {
            return fail(
                "expects a Series argument: a list literal such as [\"a\", \"b\"], "
                "or a let-bound list");
        }
        auto value = eval_expr_value(*arg.expr, tables, lazy_tables, scalars, columns, models,
                                     functions, compile_time_lists, extern_decls, externs);
        if (!value) {
            return std::unexpected(std::move(value.error()));
        }
        auto* col = std::get_if<runtime::ColumnValue>(&*value);
        if (col == nullptr) {
            return fail(
                "expects a Series argument: a list literal such as [\"a\", \"b\"], "
                "or a let-bound list");
        }
        column = std::move(*col);
    }
    // An integer list for a Float64 parameter widens, as a literal argument does.
    if (*element_type == parser::ScalarType::Float64 ||
        *element_type == parser::ScalarType::Float32) {
        if (const auto* ints = std::get_if<Column<std::int64_t>>(&column)) {
            Column<double> widened;
            widened.reserve(ints->size());
            for (const auto value : *ints) {
                widened.push_back(static_cast<double>(value));
            }
            column = std::move(widened);
        }
    }
    if (auto err = validate_column_type(column, arg.param->type)) {
        return fail(*err);
    }
    if (has_null) {
        return fail("a Series argument cannot hold a null");
    }
    args.push_column(std::make_shared<const runtime::ColumnValue>(std::move(column)));
    return {};
}

// A name standing for an already-evaluated operand of a scalar operator.
auto operand_ref(std::string name) -> parser::ExprPtr {
    auto ref = std::make_unique<parser::Expr>();
    ref->node = parser::IdentifierExpr{.name = std::move(name), .lexical = false};
    return ref;
}

// Operators on scalars run on the runtime's expression engine, the one that
// evaluates columns and filters, so a scalar statement means what the same
// expression means in a cell: comparisons, logic, `is null`, null
// propagation, `/` as Float64, every type. `node` is one operator over the
// names bound in `operands`; the REPL evaluates the operands itself, since
// they may be things only it knows (subqueries, models, user functions).
auto eval_scalar_operator(const parser::Expr& node, const runtime::ScalarRegistry& operands,
                          const runtime::ExternRegistry& externs)
    -> std::expected<runtime::ScalarValue, std::string> {
    parser::LowerContext context;
    auto lowered = parser::lower_value_expr(node, context);
    if (!lowered) {
        return std::unexpected(lowered.error().message);
    }
    return runtime::evaluate_scalar_expr(*lowered, &operands, &externs);
}

/// Whether `expr` reads tables with `scalar(...)` and holds nothing else only
/// the REPL can evaluate (a user function, an extern, a model accessor, a
/// series): it is then lowered and run as a scalar `let`'s value is, with each
/// read evaluated only where the expression reaches it
/// (`eval_scalar_reads`). A read's table is the read's own business.
auto is_shared_scalar_read_expr(const parser::Expr& expr, const FunctionRegistry& functions,
                                const ExternDeclRegistry& extern_decls,
                                const ColumnRegistry& columns) -> bool {
    bool reads = false;
    const auto eligible = [&](const auto& self, const parser::Expr& e) -> bool {
        const auto child = [&](const parser::ExprPtr& c) { return c == nullptr || self(self, *c); };
        return std::visit(
            [&](const auto& node) -> bool {
                using N = std::decay_t<decltype(node)>;
                if constexpr (std::is_same_v<N, parser::LiteralExpr>) {
                    return true;
                } else if constexpr (std::is_same_v<N, parser::IdentifierExpr>) {
                    return !columns.contains(node.name);
                } else if constexpr (std::is_same_v<N, parser::CallExpr>) {
                    if (node.callee == "scalar") {
                        reads = true;
                        return true;
                    }
                    return !is_repl_call(node, functions, extern_decls) &&
                           std::ranges::all_of(node.args, child) &&
                           std::ranges::all_of(node.named_args, [&](const parser::NamedArg& arg) {
                               return child(arg.value);
                           });
                } else if constexpr (std::is_same_v<N, parser::CaseExpr>) {
                    return child(node.selector) && child(node.else_value) &&
                           std::ranges::all_of(node.arms, [&](const parser::CaseArm& arm) {
                               return child(arm.condition) && child(arm.value);
                           });
                } else if constexpr (std::is_same_v<N, parser::UnaryExpr> ||
                                     std::is_same_v<N, parser::GroupExpr>) {
                    return child(node.expr);
                } else if constexpr (std::is_same_v<N, parser::BinaryExpr>) {
                    return child(node.left) && child(node.right);
                } else {
                    return false;
                }
            },
            e.node);
    };
    return eligible(eligible, expr) && reads;
}

/// An expression on the runtime's engine, the one that evaluates cells and
/// columns, so a statement means what the same expression means in a table.
/// The parts only the REPL can evaluate (`is_repl_call`, or a `case` holding
/// one) are evaluated first and stand in as operands; a bound scalar is passed
/// as itself. With `allow_series`, a series binding (or a REPL part that yields
/// a series) becomes a column of a one-off frame, and the expression is
/// evaluated over it as a column; otherwise a series is an error.
auto eval_on_runtime(parser::Expr& expr, bool allow_series, runtime::TableRegistry& tables,
                     LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                     ColumnRegistry& columns, ModelRegistry& models,
                     const FunctionRegistry& functions, CompileTimeListRegistry& compile_time_lists,
                     const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs)
    -> std::expected<EvalValue, std::string> {
    runtime::ScalarRegistry operands;
    runtime::Table frame;
    std::string error;
    const auto add_series = [&](const std::string& name, const runtime::ColumnValue& column) {
        if (!allow_series) {
            error = "expected scalar expression";
            return false;
        }
        if (!frame.columns.empty() && runtime::column_size(column) != frame.rows()) {
            error = "series arguments have different lengths";
            return false;
        }
        if (frame.find(name) == nullptr) {
            frame.add_column(name, column);
        }
        return true;
    };
    // The subtrees the REPL evaluated, swapped for their operand's name while
    // the runtime reads the expression, and swapped back on the way out.
    std::vector<std::pair<parser::Expr*, decltype(parser::Expr::node)>> swapped;
    const auto restore = [&swapped] {
        for (auto& [at, node] : swapped | std::views::reverse) {
            at->node = std::move(node);
        }
    };
    std::function<bool(parser::Expr&)> bind;
    const auto bind_ptr = [&bind](const parser::ExprPtr& e) { return e == nullptr || bind(*e); };
    bind = [&](parser::Expr& e) -> bool {
        if (const auto* ident = std::get_if<parser::IdentifierExpr>(&e.node)) {
            if (const auto it = scalars.find(ident->name); it != scalars.end()) {
                operands.insert_or_assign(ident->name, it->second);
                return true;
            }
            if (const auto it = columns.find(ident->name); it != columns.end()) {
                return add_series(ident->name, it->second);
            }
            error = "unknown scalar: " + ident->name;
            return false;
        }
        // A series literal (`[1, 2, 3]`) is the REPL's to build, like a call
        // only it can evaluate.
        const auto* call = std::get_if<parser::CallExpr>(&e.node);
        const bool series_literal = std::holds_alternative<parser::ArrayLiteralExpr>(e.node);
        // Reads of tables, with nothing else the REPL alone evaluates, are
        // one operand: its reads run only where it reaches them.
        const bool shared = is_shared_scalar_read_expr(e, functions, extern_decls, columns);
        if (shared || series_literal ||
            (call != nullptr && is_repl_call(*call, functions, extern_decls)) ||
            (std::holds_alternative<parser::CaseExpr>(e.node) &&
             contains_repl_call(e, functions, extern_decls))) {
            std::string name = "__repl_operand_" + std::to_string(swapped.size());
            if (allow_series && !shared && (call != nullptr || series_literal)) {
                auto value = eval_expr_value(e, tables, lazy_tables, scalars, columns, models,
                                             functions, compile_time_lists, extern_decls, externs);
                if (!value) {
                    error = value.error();
                    return false;
                }
                if (const auto* column = std::get_if<runtime::ColumnValue>(&*value)) {
                    if (!add_series(name, *column)) {
                        return false;
                    }
                } else if (auto* scalar = std::get_if<runtime::ScalarValue>(&*value)) {
                    operands.insert_or_assign(name, std::move(*scalar));
                } else {
                    error = "a table where a value was expected";
                    return false;
                }
            } else {
                auto value = eval_scalar_expr(e, tables, lazy_tables, scalars, columns, models,
                                              functions, compile_time_lists, extern_decls, externs);
                if (!value) {
                    error = value.error();
                    return false;
                }
                operands.insert_or_assign(name, std::move(*value));
            }
            auto saved = std::move(e.node);
            e.node = parser::IdentifierExpr{.name = std::move(name), .lexical = false};
            swapped.emplace_back(&e, std::move(saved));
            return true;
        }
        return std::visit(
            [&](auto& node) -> bool {
                using N = std::decay_t<decltype(node)>;
                if constexpr (std::is_same_v<N, parser::LiteralExpr>) {
                    return true;
                } else if constexpr (std::is_same_v<N, parser::UnaryExpr> ||
                                     std::is_same_v<N, parser::GroupExpr>) {
                    return bind_ptr(node.expr);
                } else if constexpr (std::is_same_v<N, parser::BinaryExpr>) {
                    return bind_ptr(node.left) && bind_ptr(node.right);
                } else if constexpr (std::is_same_v<N, parser::CaseExpr>) {
                    return bind_ptr(node.selector) &&
                           std::ranges::all_of(node.arms,
                                               [&](const parser::CaseArm& arm) {
                                                   return bind_ptr(arm.condition) &&
                                                          bind_ptr(arm.value);
                                               }) &&
                           bind_ptr(node.else_value);
                } else if constexpr (std::is_same_v<N, parser::CallExpr>) {
                    for (std::size_t i = 0; i < node.args.size(); ++i) {
                        // `round(x, Nearest)`: an enum member, which lowering resolves.
                        if (!parser::is_builtin_enum_parameter(node.callee, i) &&
                            !bind_ptr(node.args[i])) {
                            return false;
                        }
                    }
                    return std::ranges::all_of(node.named_args, [&](const parser::NamedArg& arg) {
                        return bind_ptr(arg.value);
                    });
                } else {
                    error = "expected scalar expression";
                    return false;
                }
            },
            e.node);
    };
    const auto evaluate = [&] -> std::expected<EvalValue, std::string> {
        if (!bind(expr)) {
            return std::unexpected(error);
        }
        parser::LowerContext context;
        auto lowered = parser::lower_value_expr(expr, context);
        if (!lowered) {
            return std::unexpected(lowered.error().message);
        }
        if (frame.columns.empty()) {
            auto scalar = runtime::evaluate_scalar_expr(*lowered, &operands, &externs);
            if (!scalar) {
                return std::unexpected(scalar.error());
            }
            return EvalValue{std::move(*scalar)};
        }
        // Over a series: the expression is a field of an update on the frame,
        // the same plan a `select { v = ... }` runs.
        constexpr std::string_view kFrame = "__series";
        constexpr std::string_view kValue = "__value";
        ir::Builder builder;
        auto update = builder.update(
            {ir::FieldSpec{.alias = std::string(kValue), .expr = std::move(*lowered)}});
        update->add_child(builder.scan(std::string(kFrame)));
        auto project = builder.project({ir::ColumnRef{.name = std::string(kValue)}});
        project->add_child(std::move(update));
        runtime::TableRegistry registry;
        registry.emplace(std::string(kFrame), std::move(frame));
        auto result = runtime::interpret(*project, registry, &operands, &externs);
        if (!result) {
            return std::unexpected(result.error());
        }
        const auto* entry = result->find_entry(std::string(kValue));
        if (entry == nullptr) {
            return std::unexpected("internal: series expression produced no column");
        }
        if (entry->validity.has_value()) {
            const auto& validity = *entry->validity;
            for (std::size_t row = 0; row < validity.size(); ++row) {
                if (!validity[row]) {
                    return std::unexpected(std::string{kNullSeriesBindingError});
                }
            }
        }
        return EvalValue{*entry->column};
    };
    auto result = evaluate();
    restore();
    return result;
}

/// A scalar expression on the runtime's engine; a series in it is an error.
auto eval_scalar_on_runtime(parser::Expr& expr, runtime::TableRegistry& tables,
                            LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                            ColumnRegistry& columns, ModelRegistry& models,
                            const FunctionRegistry& functions,
                            CompileTimeListRegistry& compile_time_lists,
                            const ExternDeclRegistry& extern_decls,
                            const runtime::ExternRegistry& externs)
    -> std::expected<runtime::ScalarValue, std::string> {
    auto value =
        eval_on_runtime(expr, /*allow_series=*/false, tables, lazy_tables, scalars, columns, models,
                        functions, compile_time_lists, extern_decls, externs);
    if (!value) {
        return std::unexpected(value.error());
    }
    return std::get<runtime::ScalarValue>(std::move(*value));
}

/// The tables, sources and plans that evaluating one expression can read.
struct BindingsInReach {
    runtime::TableRegistry tables;
    LazyTableRegistry lazy_tables;
};

/// The bindings `expr` mentions, and what the plans among them scan. A session
/// can hold thousands of tables, and describing or copying them all would make
/// every statement cost more the more it holds.
///
/// Every binding, when `expr` calls a function of the user's: its body may name
/// any of them.
auto bindings_in_reach(const parser::Expr& expr, const runtime::TableRegistry& tables,
                       const LazyTableRegistry& lazy_tables, const FunctionRegistry& functions)
    -> BindingsInReach {
    const auto names = parser::mentioned_names(expr);
    if (std::ranges::any_of(names,
                            [&](const std::string& name) { return functions.contains(name); })) {
        return {.tables = tables, .lazy_tables = lazy_tables};
    }
    BindingsInReach reach;
    const auto add = [&](const std::string& name) {
        if (const auto it = tables.find(name); it != tables.end()) {
            reach.tables.insert_or_assign(name, it->second);
        }
        if (const auto it = lazy_tables.find(name); it != lazy_tables.end()) {
            reach.lazy_tables.insert_or_assign(name, it->second);
        }
        if (const auto it = lazy_tables.declared.find(name); it != lazy_tables.declared.end()) {
            reach.lazy_tables.declared.insert_or_assign(name, it->second);
        }
    };
    for (const auto& name : names) {
        add(name);
        if (const auto it = lazy_tables.plans.find(name); it != lazy_tables.plans.end()) {
            reach.lazy_tables.plans.insert_or_assign(name, it->second);
            std::set<std::string> scanned;
            collect_scan_names(*it->second.plan, scanned);
            std::ranges::for_each(scanned, add);
        }
    }
    return reach;
}

auto build_lower_context(const runtime::TableRegistry& tables, const LazyTableRegistry& lazy_tables,
                         const runtime::ScalarRegistry& scalars, const ColumnRegistry& columns,
                         const ModelRegistry& models, const FunctionRegistry& functions,
                         const CompileTimeListRegistry& compile_time_lists,
                         const ExternDeclRegistry& extern_decls) -> parser::LowerContext;

/// A scalar expression over `scalar(...)` reads (`is_shared_scalar_read_expr`),
/// lowered as a scalar `let`'s value is (`parser::lower_scalar_reads`) and run
/// by the runtime (`runtime::evaluate_with_scalar_sources`): a read is
/// evaluated only where the expression reaches it. Its table is the REPL's to
/// evaluate, lazy bindings and all, and keeps its poison: the extraction
/// collects only what it reads (SPEC.md 7.1, "Bindings").
auto eval_scalar_reads(parser::Expr& expr, runtime::TableRegistry& tables,
                       LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                       ColumnRegistry& columns, ModelRegistry& models,
                       const FunctionRegistry& functions,
                       CompileTimeListRegistry& compile_time_lists,
                       const ExternDeclRegistry& extern_decls,
                       const runtime::ExternRegistry& externs)
    -> std::expected<runtime::ScalarValue, std::string> {
    const auto reach = bindings_in_reach(expr, tables, lazy_tables, functions);
    parser::LowerContext context =
        build_lower_context(reach.tables, reach.lazy_tables, scalars, columns, models, functions,
                            compile_time_lists, extern_decls);
    int counter = 0;
    auto lowered = parser::lower_scalar_reads(expr, context, counter);
    if (!lowered.has_value()) {
        return std::unexpected("internal: no scalar() read to lower");
    }
    if (!*lowered) {
        return std::unexpected(std::move(lowered->error()));
    }
    const ir::DeferredScalarBinding& binding = **lowered;
    // The tables read, in the order lowering made the sources, each
    // evaluated in place.
    const auto read_tables = parser::scalar_read_tables(expr);
    std::vector<runtime::LazyScalarSource> sources;
    sources.reserve(read_tables.size());
    for (std::size_t i = 0; i < read_tables.size(); ++i) {
        const auto& source = binding.sources[i];
        parser::Expr& table_expr = *read_tables[i];
        sources.push_back(runtime::LazyScalarSource{
            .name = source.tmp_name,
            .null = source.null,
            .evaluate = [&] -> std::expected<runtime::ScalarValue, std::string> {
                auto table = [&] {
                    const KeepPoisonOf keep_poison(table_expr);
                    return eval_table_expr(table_expr, tables, lazy_tables, scalars, columns,
                                           models, functions, compile_time_lists, extern_decls,
                                           externs);
                }();
                if (!table) {
                    return std::unexpected(table.error());
                }
                // A row that may not exist, or whose place is unknown, decides
                // which row is read.
                if (auto error = runtime::collect_columns_poison(
                        *table, {ir::kRowPoisonColumn, ir::kUnplacedColumn}, false)) {
                    return std::unexpected(std::move(*error));
                }
                runtime::clear_row_state(*table);
                // One-argument form: the table has exactly one column, and an
                // empty one is null (SPEC 5.7 / 12.2).
                if (!source.column.has_value() && table->columns.size() != 1) {
                    return std::unexpected("scalar(<table>): table must have exactly one column");
                }
                const std::string column =
                    source.column.value_or(source.column ? "" : table->columns.front().name);
                if (auto error = runtime::collect_columns_poison(*table, {column}, false)) {
                    return std::unexpected(std::move(*error));
                }
                return runtime::extract_scalar_or(
                    *table, column, /*zero_rows_is_null=*/!source.column.has_value(),
                    source.fallback ? &*source.fallback : nullptr, &scalars, &externs);
            }});
    }
    return runtime::evaluate_with_scalar_sources(binding.value, sources, &scalars, &externs);
}

auto eval_scalar_expr(parser::Expr& expr, runtime::TableRegistry& tables,
                      LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                      ColumnRegistry& columns, ModelRegistry& models,
                      const FunctionRegistry& functions,
                      CompileTimeListRegistry& compile_time_lists,
                      const ExternDeclRegistry& extern_decls,
                      const runtime::ExternRegistry& externs)
    -> std::expected<runtime::ScalarValue, std::string> {
    // Reads of tables go where a scalar `let`'s go: lowered as one, run on
    // the runtime, each read only where the expression reaches it.
    if (is_shared_scalar_read_expr(expr, functions, extern_decls, columns)) {
        return eval_scalar_reads(expr, tables, lazy_tables, scalars, columns, models, functions,
                                 compile_time_lists, extern_decls, externs);
    }
    // Only a call that needs the REPL, or a `case` holding one (its arms stay
    // lazy, so an extern in an arm not taken never runs), is evaluated here;
    // anything else goes to the runtime whole.
    if (auto* case_expr = std::get_if<parser::CaseExpr>(&expr.node);
        case_expr != nullptr && contains_repl_call(expr, functions, extern_decls)) {
        // A NULL arm has no type of its own; the case's type is its other
        // arms' (`case { c => 1, else => NULL }` is an Int64 null, and so is
        // `Int64(NULL)`, which the parser spells that way).
        auto case_null = [&] -> std::expected<runtime::ScalarValue, std::string> {
            parser::LowerContext context;
            auto lowered = parser::lower_value_expr(expr, context);
            if (!lowered) {
                return std::unexpected(lowered.error().message);
            }
            auto null = runtime::infer_scalar_null(*lowered, &scalars, &externs);
            if (!null) {
                return std::unexpected("case: its NULL arm has no type: " + null.error());
            }
            return runtime::ScalarValue{*null};
        };
        auto chosen = [&] -> std::expected<runtime::ScalarValue, std::string> {
            // Arms are tried in order and only the chosen value is evaluated, as in
            // a cell; a null condition does not match.
            std::optional<runtime::ScalarValue> selector;
            if (case_expr->selector) {
                auto value =
                    eval_scalar_expr(*case_expr->selector, tables, lazy_tables, scalars, columns,
                                     models, functions, compile_time_lists, extern_decls, externs);
                if (!value) {
                    return std::unexpected(value.error());
                }
                selector = std::move(*value);
            }
            for (auto& arm : case_expr->arms) {
                auto condition =
                    eval_scalar_expr(*arm.condition, tables, lazy_tables, scalars, columns, models,
                                     functions, compile_time_lists, extern_decls, externs);
                if (!condition) {
                    return std::unexpected(condition.error());
                }
                if (selector.has_value()) {
                    parser::Expr eq;
                    eq.node = parser::BinaryExpr{.op = parser::BinaryOp::Eq,
                                                 .left = operand_ref("__lhs"),
                                                 .right = operand_ref("__rhs")};
                    runtime::ScalarRegistry operands;
                    operands.insert_or_assign("__lhs", *selector);
                    operands.insert_or_assign("__rhs", std::move(*condition));
                    condition = eval_scalar_operator(eq, operands, externs);
                    if (!condition) {
                        return std::unexpected(condition.error());
                    }
                }
                if (std::holds_alternative<ibex::NullScalar>(*condition)) {
                    continue;
                }
                const auto* matched = std::get_if<bool>(&*condition);
                if (matched == nullptr) {
                    return std::unexpected("case: an arm condition must be Bool");
                }
                if (*matched) {
                    if (is_null_literal_expr(*arm.value)) {
                        return case_null();
                    }
                    if (auto message = panic_literal_message(*arm.value)) {
                        return std::unexpected(runtime::panic_error(*message));
                    }
                    return eval_scalar_expr(*arm.value, tables, lazy_tables, scalars, columns,
                                            models, functions, compile_time_lists, extern_decls,
                                            externs);
                }
            }
            if (is_null_literal_expr(*case_expr->else_value)) {
                return case_null();
            }
            if (auto message = panic_literal_message(*case_expr->else_value)) {
                return std::unexpected(runtime::panic_error(*message));
            }
            return eval_scalar_expr(*case_expr->else_value, tables, lazy_tables, scalars, columns,
                                    models, functions, compile_time_lists, extern_decls, externs);
        }();
        return chosen;
    }
    if (auto* call = std::get_if<parser::CallExpr>(&expr.node);
        call != nullptr && is_repl_call(*call, functions, extern_decls)) {
        if (ir::is_model_scalar_accessor(call->callee)) {
            return eval_model_scalar_accessor(*call, models);
        }
        if (functions.contains(call->callee)) {
            auto value = eval_function_call(*call, tables, lazy_tables, scalars, columns, models,
                                            functions, compile_time_lists, extern_decls, externs);
            if (!value) {
                return std::unexpected(value.error());
            }
            if (const auto* scalar = std::get_if<runtime::ScalarValue>(&value.value())) {
                return *scalar;
            }
            return std::unexpected("function returned table where scalar expected");
        }
        if (extern_decls.contains(call->callee)) {
            const auto& decl = extern_decls.at(call->callee);
            if (decl.return_type.kind != parser::Type::Kind::Scalar) {
                return std::unexpected("extern function returns table: " + call->callee);
            }
            const auto* fn = externs.find(call->callee);
            if (fn == nullptr) {
                return std::unexpected("extern function not registered: " + call->callee);
            }
            if (fn->kind != runtime::ExternReturnKind::Scalar) {
                return std::unexpected("extern function returns table: " + call->callee);
            }
            auto bound_args = bind_call_arguments(call->callee, *call, decl.params);
            if (!bound_args) {
                return std::unexpected(bound_args.error());
            }
            if (fn->first_arg_is_table) {
                // First argument is a DataFrame; remaining arguments are scalars.
                if (bound_args->empty()) {
                    return std::unexpected(call->callee + "() requires a DataFrame first argument");
                }
                auto& input = *(*bound_args)[0].expr;
                std::optional<runtime::Table> table;
                // Resolve effectful scalar arguments after the table, as the
                // eager call does. Opening a streaming sink needs its options first.
                const bool can_stream =
                    fn->chunk_consumer_func &&
                    std::ranges::none_of(
                        std::span{*bound_args}.subspan(1), [&](const BoundCallArg& arg) {
                            return contains_repl_call(*arg.expr, functions, extern_decls);
                        });
                if (!can_stream) {
                    auto evaluated =
                        eval_table_expr(input, tables, lazy_tables, scalars, columns, models,
                                        functions, compile_time_lists, extern_decls, externs);
                    if (!evaluated) {
                        return std::unexpected(std::move(evaluated.error()));
                    }
                    table = std::move(*evaluated);
                }
                runtime::ExternArgs scalar_args;
                scalar_args.reserve(bound_args->size() - 1);
                for (std::size_t i = 1; i < bound_args->size(); ++i) {
                    if (auto pushed =
                            push_extern_arg(scalar_args, (*bound_args)[i], call->callee, tables,
                                            lazy_tables, scalars, columns, models, functions,
                                            compile_time_lists, extern_decls, externs);
                        !pushed) {
                        return std::unexpected(std::move(pushed.error()));
                    }
                }
                auto result =
                    table ? fn->table_consumer_func(*table, scalar_args)
                          : fn->chunk_consumer_func(
                                [&](const runtime::TableChunkSink& sink)
                                    -> std::expected<void, std::string> {
                                    auto evaluated = eval_table_expr(
                                        input, tables, lazy_tables, scalars, columns, models,
                                        functions, compile_time_lists, extern_decls, externs,
                                        nullptr, &sink);
                                    if (!evaluated) {
                                        return std::unexpected(std::move(evaluated.error()));
                                    }
                                    if (!evaluated->columns.empty() || evaluated->rows() != 0) {
                                        return sink(std::move(*evaluated));
                                    }
                                    return {};
                                },
                                scalar_args);
                if (!result) {
                    return std::unexpected(result.error());
                }
                if (const auto* scalar = std::get_if<runtime::ScalarValue>(&result.value())) {
                    return *scalar;
                }
                return std::unexpected("extern function returned table: " + call->callee);
            }
            runtime::ExternArgs args;
            args.reserve(bound_args->size());
            for (const auto& arg : *bound_args) {
                if (auto pushed = push_extern_arg(args, arg, call->callee, tables, lazy_tables,
                                                  scalars, columns, models, functions,
                                                  compile_time_lists, extern_decls, externs);
                    !pushed) {
                    return std::unexpected(std::move(pushed.error()));
                }
            }
            auto result = fn->func(args);
            if (!result) {
                return std::unexpected(result.error());
            }
            if (const auto* scalar = std::get_if<runtime::ScalarValue>(&result.value())) {
                return *scalar;
            }
            return std::unexpected("extern function returned table: " + call->callee);
        }
        // Aggregates over a series (max/sum/mean/…) flow through
        // eval_series_call. In scalar position the result must be a scalar.
        if (ir::is_aggregate_func(call->callee)) {
            auto value = eval_series_call(*call, tables, lazy_tables, scalars, columns, models,
                                          functions, compile_time_lists, extern_decls, externs);
            if (!value) {
                return std::unexpected(value.error());
            }
            if (const auto* s = std::get_if<runtime::ScalarValue>(&value.value())) {
                return *s;
            }
            return std::unexpected(call->callee +
                                   "(): produced a series where a scalar was expected");
        }
        return std::unexpected("unknown function: " + call->callee + " (available: " +
                               format_function_names(functions, extern_decls) + ")");
    }
    return eval_scalar_on_runtime(expr, tables, lazy_tables, scalars, columns, models, functions,
                                  compile_time_lists, extern_decls, externs);
}

auto eval_series_call(parser::CallExpr& call, runtime::TableRegistry& tables,
                      LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                      ColumnRegistry& columns, ModelRegistry& models,
                      const FunctionRegistry& functions,
                      CompileTimeListRegistry& compile_time_lists,
                      const ExternDeclRegistry& extern_decls,
                      const runtime::ExternRegistry& externs)
    -> std::expected<EvalValue, std::string> {
    // Evaluate every positional argument as a value (scalar or series).
    std::vector<EvalValue> arg_values;
    arg_values.reserve(call.args.size());
    for (auto& arg : call.args) {
        auto v = eval_expr_value(*arg, tables, lazy_tables, scalars, columns, models, functions,
                                 compile_time_lists, extern_decls, externs);
        if (!v) {
            return std::unexpected(v.error());
        }
        if (std::holds_alternative<runtime::Table>(v.value())) {
            return std::unexpected(call.callee + "(): argument must be a scalar or a series");
        }
        arg_values.push_back(std::move(v.value()));
    }

    // Aggregate: reduce a single series to a scalar (max/sum/mean/...).
    if (ir::is_aggregate_func(call.callee)) {
        if (arg_values.empty()) {
            return std::unexpected(call.callee + "(): expected a series argument");
        }
        const auto* col = std::get_if<runtime::ColumnValue>(arg_values.data());
        if (col == nullptr) {
            return std::unexpected(call.callee + "(): argument must be a series (column)");
        }
        double param = 0.0;
        if (call.callee == "ewma" || call.callee == "quantile") {
            if (arg_values.size() != 2) {
                return std::unexpected(call.callee + "(): expected (series, number)");
            }
            const auto* p = std::get_if<runtime::ScalarValue>(&arg_values[1]);
            if (p == nullptr) {
                return std::unexpected(call.callee + "(): second argument must be a number");
            }
            if (const auto* d = std::get_if<double>(p)) {
                param = *d;
            } else if (const auto* iv = std::get_if<std::int64_t>(p)) {
                param = static_cast<double>(*iv);
            } else {
                return std::unexpected(call.callee + "(): second argument must be a number");
            }
        }
        std::string separator;
        if (call.callee == "join_text") {
            const auto* value = arg_values.size() == 2
                                    ? std::get_if<runtime::ScalarValue>(&arg_values[1])
                                    : nullptr;
            const auto* text = value != nullptr ? std::get_if<std::string>(value) : nullptr;
            if (text == nullptr) {
                return std::unexpected("join_text(): expected (series, text)");
            }
            separator = *text;
        }
        auto result = runtime::aggregate_series(call.callee, *col, param, std::move(separator));
        if (!result) {
            return std::unexpected(result.error());
        }
        return EvalValue{std::move(result.value())};
    }

    return std::unexpected(call.callee + "(): not an aggregate");
}

/// The values of a Series binding, as `is_in` takes them.
auto value_list_of(const runtime::ColumnValue& column) -> ir::ValueListPtr {
    return std::visit(
        []<typename Col>(const Col& values) {
            ir::ValueList list;
            const auto copy = [&]<typename T>(std::vector<T> held, const auto& value_at) {
                held.reserve(values.size());
                for (std::size_t i = 0; i < values.size(); ++i) {
                    held.push_back(value_at(i));
                }
                list.values = std::move(held);
            };
            if constexpr (std::is_same_v<Col, Column<Categorical>> ||
                          std::is_same_v<Col, Column<std::string>>) {
                copy(std::vector<std::string>{},
                     [&](std::size_t i) { return std::string(std::string_view{values[i]}); });
            } else if constexpr (std::is_same_v<Col, Column<Decimal>>) {
                copy(std::vector<DecimalValue>{}, [&](std::size_t i) {
                    return DecimalValue{.units = values[i].units,
                                        .type = runtime::decimal_type_of(values)};
                });
            } else {
                copy(std::vector<typename Col::value_type>{},
                     [&](std::size_t i) { return values[i]; });
            }
            return std::make_shared<const ir::ValueList>(std::move(list));
        },
        column);
}

/// What the lowerer needs to know about a session's bindings to lower one
/// expression the way the REPL does: table externs and sinks, every in-scope
/// name (so a bare name in a clause is not taken for a missing column), the
/// schema of each table binding, and the user functions it inlines.
auto build_lower_context(const runtime::TableRegistry& tables, const LazyTableRegistry& lazy_tables,
                         const runtime::ScalarRegistry& scalars, const ColumnRegistry& columns,
                         const ModelRegistry& models, const FunctionRegistry& functions,
                         const CompileTimeListRegistry& compile_time_lists,
                         const ExternDeclRegistry& extern_decls) -> parser::LowerContext {
    parser::LowerContext context;
    context.compile_time_lists = compile_time_lists;
    context.series_values = [&columns](const std::string& name) -> ir::ValueListPtr {
        const auto it = columns.find(name);
        return it != columns.end() ? value_list_of(it->second) : nullptr;
    };
    for (const auto& [name, decl] : extern_decls) {
        if (decl.return_type.kind == parser::Type::Kind::DataFrame ||
            decl.return_type.kind == parser::Type::Kind::TimeFrame) {
            context.table_externs.insert(name);
            context.table_extern_decls.insert_or_assign(name, &decl);
        }
        if (!decl.params.empty() && decl.params[0].type.kind == parser::Type::Kind::DataFrame) {
            context.sink_externs.insert(name);
        }
        if (decl.return_type.kind == parser::Type::Kind::Series ||
            std::ranges::any_of(decl.params, [](const parser::Param& param) {
                return param.type.kind == parser::Type::Kind::Series;
            })) {
            context.series_extern_decls.insert_or_assign(name, &decl);
        }
    }
    // Supply every in-scope binding name so the lowerer can statically validate
    // column references in filter/computed expressions without false positives.
    // A superset is safe; under-inclusion is not, so include all registries.
    for (const auto& entry : scalars) {
        context.lexical_names.insert(entry.first);
    }
    for (const auto& entry : columns) {
        context.lexical_names.insert(entry.first);
    }
    for (const auto& entry : models) {
        context.lexical_names.insert(entry.first);
    }
    for (const auto& entry : functions) {
        context.lexical_names.insert(entry.first);
    }
    for (const auto& entry : compile_time_lists) {
        context.lexical_names.insert(entry.first);
    }
    for (const auto& entry : tables) {
        context.lexical_names.insert(entry.first);
    }
    for (const auto& entry : lazy_tables) {
        context.lexical_names.insert(entry.first);
    }
    // Carry the exact schema of each in-scope table binding into the lowerer so
    // references to a let-bound table are checked statically in this expression.
    // A lazy binding knows its schema without having decoded anything, so it is
    // checked just as strictly as a materialized one.
    const auto stated = [&](ir::SchemaInfo info, const std::string& name) {
        if (const auto it = lazy_tables.declared.find(name); it != lazy_tables.declared.end()) {
            info.set_declared(it->second);
        }
        return info;
    };
    for (const auto& [name, table] : tables) {
        context.source_schemas.insert_or_assign(name,
                                                stated(materialized_schema_info(table), name));
    }
    for (const auto& [name, lazy] : lazy_tables) {
        context.source_schemas.insert_or_assign(name, stated(lazy_schema_info(*lazy), name));
    }
    // A plan binding is inlined where it is read: the lowerer clones it at each
    // reference, so the whole query is planned as one.
    for (const auto& [name, binding] : lazy_tables.plans) {
        context.lexical_names.insert(name);
        std::uint64_t next = ir::max_node_id(*binding.plan) + 1;
        if (auto clone = ir::clone_replayable_subplan(*binding.plan, next)) {
            context.bindings.insert_or_assign(name, std::move(clone));
        }
        context.source_schemas.insert_or_assign(name, binding.schema);
    }
    // Scalar user functions are inlined when called inside clause expressions.
    for (const auto& [name, decl] : functions) {
        context.functions.insert_or_assign(name, &decl);
    }
    return context;
}

/// Whether `node` fits a model anywhere. Only the unplanned path captures a
/// fitted model for the caller, so a `let` asking for one must stay there.
// NOLINTNEXTLINE(misc-no-recursion)
auto plan_fits_model(const ir::Node& node) -> bool {
    if (node.kind() == ir::NodeKind::Model) {
        return true;
    }
    if (node.kind() == ir::NodeKind::Program) {
        const auto& program = ir::node_cast<ir::ProgramNode>(node);
        for (const auto& preamble : program.preamble()) {
            if (preamble != nullptr && plan_fits_model(*preamble)) {
                return true;
            }
        }
        if (plan_fits_model(program.main_node())) {
            return true;
        }
    }
    return std::ranges::any_of(node.children(), [](const ir::NodePtr& child) {
        return child != nullptr && plan_fits_model(*child);
    });
}

auto eval_table_expr(parser::Expr& expr, runtime::TableRegistry& tables,
                     LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                     ColumnRegistry& columns, ModelRegistry& models,
                     const FunctionRegistry& functions, CompileTimeListRegistry& compile_time_lists,
                     const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs,
                     runtime::ModelResult* model_out, const runtime::TableChunkSink* explicit_sink)
    -> std::expected<runtime::Table, std::string> {
    if (const auto* table_expr = std::get_if<parser::TableExpr>(&expr.node);
        table_expr != nullptr && table_expr->row_count == nullptr) {
        runtime::Table out;
        for (const auto& col_def : table_expr->columns) {
            runtime::ColumnValue column;
            std::optional<runtime::ValidityBitmap> validity;
            // A series literal is evaluated here rather than through
            // eval_expr_value, which yields a bare column: only this path can
            // carry the validity a `null` element produces. An empty literal
            // takes the Int64 default the table constructor promises.
            if (const auto* array = std::get_if<parser::ArrayLiteralExpr>(&col_def.expr->node)) {
                auto series = eval_series_literal(
                    *array, array->elements.empty() ? std::optional{parser::ScalarType::Int64}
                                                    : std::nullopt);
                if (!series) {
                    return std::unexpected(series.error());
                }
                column = std::move(series->column);
                validity = std::move(series->validity);
            } else {
                auto value =
                    eval_expr_value(*col_def.expr, tables, lazy_tables, scalars, columns, models,
                                    functions, compile_time_lists, extern_decls, externs);
                if (!value) {
                    return std::unexpected(value.error());
                }
                if (auto* col = std::get_if<runtime::ColumnValue>(&value.value())) {
                    column = std::move(*col);
                } else if (auto* table = std::get_if<runtime::Table>(&value.value())) {
                    const runtime::ColumnEntry* entry = nullptr;
                    if (table->columns.size() == 1) {
                        entry = &table->columns.front();
                    } else if (const auto it = table->index.find(col_def.name);
                               it != table->index.end()) {
                        entry = &table->columns[it->second];
                    } else {
                        return std::unexpected("Table constructor: expression for column '" +
                                               col_def.name +
                                               "' produced a table with no matching column");
                    }
                    column = *entry->column;
                    entry->validity.expect_unpoisoned();
                    validity = entry->validity.validity();
                } else {
                    return std::unexpected("Table constructor: expression for column '" +
                                           col_def.name +
                                           "' must evaluate to a Series or DataFrame");
                }
            }

            if (!out.columns.empty() && runtime::column_size(column) != out.rows()) {
                return std::unexpected("Table constructor: column '" + col_def.name +
                                       "' length does not match previous columns");
            }
            if (validity.has_value()) {
                out.add_column(col_def.name, std::move(column), std::move(*validity));
            } else {
                out.add_column(col_def.name, std::move(column));
            }
            if (std::holds_alternative<parser::ArrayLiteralExpr>(col_def.expr->node)) {
                // A literal is a source: the testing hook poisons (or
                // substitutes) its cells when an injection is set. The
                // table is bound or returned whole, so its poison is carried
                // to whichever read collects it.
                (void)runtime::inject_source_poison(out, col_def.name, true);
            }
        }
        return out;
    }

    const auto eval_extern_table_call =
        [&](parser::CallExpr& call) -> std::expected<runtime::Table, std::string> {
        const auto& decl = extern_decls.at(call.callee);
        if (decl.return_type.kind == parser::Type::Kind::Scalar) {
            return std::unexpected("extern function returns scalar: " + call.callee);
        }
        if (decl.return_type.kind == parser::Type::Kind::Series) {
            return std::unexpected("extern function returns column: " + call.callee);
        }
        const auto* fn = externs.find(call.callee);
        if (fn == nullptr) {
            return std::unexpected("extern function not registered: " + call.callee);
        }
        if (fn->kind != runtime::ExternReturnKind::Table) {
            return std::unexpected("extern function returns scalar: " + call.callee);
        }
        auto bound_args = bind_call_arguments(call.callee, call, decl.params);
        if (!bound_args) {
            return std::unexpected(bound_args.error());
        }
        runtime::ExternArgs args;
        args.reserve(bound_args->size());
        for (const auto& arg : *bound_args) {
            if (auto pushed =
                    push_extern_arg(args, arg, call.callee, tables, lazy_tables, scalars, columns,
                                    models, functions, compile_time_lists, extern_decls, externs);
                !pushed) {
                return std::unexpected(std::move(pushed.error()));
            }
        }
        if (!fn->func) {
            // A lazy-only source consumed whole here (an inline table argument,
            // say): read it through its lazy reader. Calling the empty eager
            // function threw bad_function_call.
            if (!fn->lazy_table_func) {
                return std::unexpected("extern function has no reader: " + call.callee);
            }
            auto lazy = fn->lazy_table_func(args);
            if (!lazy) {
                return std::unexpected(lazy.error());
            }
            if (lazy.value() == nullptr) {
                return std::unexpected("lazy source declined and has no eager reader: " +
                                       call.callee);
            }
            auto data = narrow_to_declared(std::move(lazy.value()), decl.return_type)
                            ->materialize(command_exec());
            if (data) {
                if (auto error = validate_non_null(*data, decl.return_type)) {
                    return std::unexpected(std::move(*error));
                }
            }
            return data;
        }
        auto result = fn->func(args);
        if (!result) {
            return std::unexpected(result.error());
        }
        if (auto* table = std::get_if<runtime::Table>(&result.value())) {
            if (auto error = validate_non_null(*table, decl.return_type)) {
                return std::unexpected(std::move(*error));
            }
            // A declared return schema narrows the result to its listed columns.
            return narrow_to_declared(std::move(*table), decl.return_type);
        }
        return std::unexpected("extern function returned scalar: " + call.callee);
    };

    if (auto* block = std::get_if<parser::BlockExpr>(&expr.node)) {
        if (block->base && std::holds_alternative<parser::CallExpr>(block->base->node)) {
            auto* call = std::get_if<parser::CallExpr>(&block->base->node);
            if (call != nullptr && functions.contains(call->callee)) {
                auto value =
                    eval_function_call(*call, tables, lazy_tables, scalars, columns, models,
                                       functions, compile_time_lists, extern_decls, externs);
                if (!value) {
                    return std::unexpected(value.error());
                }
                if (!std::holds_alternative<runtime::Table>(*value)) {
                    return std::unexpected("function returned scalar where table expected");
                }
                const auto temp_name = make_temp_table_name();
                tables.insert_or_assign(temp_name,
                                        std::get<runtime::Table>(std::move(value.value())));
                block->base = std::make_unique<parser::Expr>(
                    parser::Expr{parser::IdentifierExpr{.name = temp_name}});
            }
        }
    }

    // Every inline source in this expression — `parquet::read(p)` wherever it
    // appears, not merely as the outermost base — is bound to a temp lazy binding
    // and replaced by that name, so it reaches `interpret` as an ordinary Scan and
    // picks up the same projection pushdown a `let`-bound source gets.
    //
    // Walking the whole tree is the point. A query written as one expression puts
    // its sources inside join operands:
    //
    //     (parquet::read(a)[select …] join parquet::read(b)[select …] on k)[filter …]
    //
    // Rewriting only the outermost base would leave those two reads eager, and the
    // single-expression form — the one the optimizer can actually see through —
    // would read every column of both tables and end up SLOWER than the same query
    // split across `let`s.
    //
    // Every rewrite is undone on the way out: this Expr may be evaluated more than
    // once (a function body called twice), and the second evaluation must not find
    // a name the first one retired.
    InlineSourceRewrites inline_sources{&lazy_tables};
    if (auto err =
            rewrite_inline_sources(expr, inline_sources, tables, lazy_tables, scalars, columns,
                                   models, functions, compile_time_lists, extern_decls, externs)) {
        return std::unexpected(*err);
    }
    if (auto* call = std::get_if<parser::CallExpr>(&expr.node)) {
        if (ir::is_model_table_accessor(call->callee)) {
            return eval_model_table_accessor(*call, models);
        }
        if (ir::is_model_predict(call->callee)) {
            return eval_model_predict(*call, tables, lazy_tables, scalars, columns, models,
                                      functions, compile_time_lists, extern_decls, externs);
        }
        if (call->callee == "print") {
            if (call->args.size() != 1 || !call->named_args.empty()) {
                return std::unexpected("print: expected exactly one argument");
            }
            auto inner =
                eval_table_expr(*call->args[0], tables, lazy_tables, scalars, columns, models,
                                functions, compile_time_lists, extern_decls, externs, model_out);
            if (!inner) {
                return std::unexpected(inner.error());
            }
            print_table(inner.value());
            return inner;
        }
        if (functions.contains(call->callee)) {
            auto value = eval_function_call(*call, tables, lazy_tables, scalars, columns, models,
                                            functions, compile_time_lists, extern_decls, externs);
            if (!value) {
                return std::unexpected(value.error());
            }
            if (auto* table = std::get_if<runtime::Table>(&value.value())) {
                return std::move(*table);
            }
            return std::unexpected("function returned scalar where table expected");
        }
        if (extern_decls.contains(call->callee)) {
            // A reader with a lazy form runs through its scan plan, sink or
            // not: the eager reader decodes the whole file nearly serially.
            // `parquet::write(parquet::read(p), q)` ran on ~2.6 of 8 cores, and
            // a bare `parquet::read(p)` on one (409 ms, against 141 with a
            // filter after it).
            const auto* fn = externs.find(call->callee);
            if (fn == nullptr || !fn->lazy_table_func) {
                return eval_extern_table_call(*call);
            }
        }
    }
    if (const auto* ident = std::get_if<parser::IdentifierExpr>(&expr.node)) {
        if (scalars.contains(ident->name)) {
            return std::unexpected(
                "expected table expression (known scalars: " + format_scalar_names(scalars) + ")");
        }
        if (columns.contains(ident->name)) {
            return std::unexpected("expected table expression (name refers to column)");
        }
        if (const auto it = tables.find(ident->name); it != tables.end()) {
            return it->second;
        }
        // A caller with a chunk sink can drain a bare lazy binding through
        // its scan plan. An eager consumer still needs the full table.
        if (const auto it = lazy_tables.find(ident->name); it != lazy_tables.end()) {
            if (explicit_sink == nullptr) {
                return it->second->materialize(command_exec());
            }
        } else if (!lazy_tables.plans.contains(ident->name)) {
            return std::unexpected("unknown table: " + ident->name +
                                   " (available: " + format_table_names(tables, lazy_tables) + ")");
        }
    }
    const auto reach = bindings_in_reach(expr, tables, lazy_tables, functions);
    parser::LowerContext context =
        build_lower_context(reach.tables, reach.lazy_tables, scalars, columns, models, functions,
                            compile_time_lists, extern_decls);
    auto lowered = parser::lower_expr(expr, context);
    if (!lowered) {
        return std::unexpected(lowered.error().message);
    }
    // A name that is no table binding lowers to a scan the runtime would
    // report against its own registry, which holds plan aliases and knows no
    // plans. Report it here, with the names a user can type.
    {
        std::set<std::string> scanned;
        collect_scan_names(*lowered.value(), scanned);
        for (const auto& name : scanned) {
            if (!tables.contains(name) && !lazy_tables.contains(name)) {
                return std::unexpected("unknown table: " + name + " (available: " +
                                       format_table_names(tables, lazy_tables) + ")");
            }
        }
    }
    // Every earlier statement has run, so each `^name` holds its final value
    // here. Bound first, so the rewrites below see the literals too.
    lowered.value() = runtime::bind_plan_constants(std::move(lowered.value()), scalars);

    // Everything `parser::lower()` does after lowering a whole program, which
    // `lower_expr` does not do for a single statement. Without it a REPL
    // statement — and every query the R session runs, which lowers the same way
    // — reached the runtime un-canonicalized: `[order …][head n]` stayed an
    // Order feeding a Head and ran a full sort where R16's fused TopK does an
    // O(n log k) heap-select, and a semi/anti join never moved below an inner
    // join it could have filtered first.
    //
    // Order matters and follows the whole-script driver. The join rewrites are
    // schema-aware and expect the un-fused `Filter(Join(...))` shape, so they
    // must precede canonicalize; `push_semi_joins_down` reads what
    // `push_filters_into_joins` leaves behind, and both must land before
    // `required_columns` computes column demand below.
    if (auto message = calls_without_answer_error(*lowered.value(), context.source_schemas);
        !message.empty()) {
        return std::unexpected(std::move(message));
    }
    lowered.value() = equality_joins_as_keys(std::move(lowered.value()), context.source_schemas);
    lowered.value() =
        ir::push_filters_into_joins(std::move(lowered.value()), context.source_schemas);
    lowered.value() = ir::push_semi_joins_down(std::move(lowered.value()), context.source_schemas);
    lowered.value() =
        ir::reduce_inner_joins_to_semi(std::move(lowered.value()), context.source_schemas);
    {
        // Default-constructed on purpose: `unknown_callee` claims every effect,
        // so the effect-sensitive passes stay conservative about the externs a
        // session may have registered.
        const ir::OptimizationContext optimization_context;
        lowered.value() = ir::optimize_plan(std::move(lowered.value()), optimization_context);
    }
    // `runtime::interpret` collects the table this returns, so its fields may
    // keep their poison up to there when nothing between reads it.
    // A `let` may have bound a poisoned table: the scans of it pass its
    // poison on to the fields and operators that carry it.
    const ir::SourcePoison poisoned_sources = source_poison(*lowered.value(), reach.tables);
    ir::mark_poison_carrying(*lowered.value(), &poisoned_sources);
    const bool keep_poison = let_value_keeping_poison() == &expr;

    // A `let` passes `model_out` in case its value fits a model; any other
    // table it binds (the Polars adapter's shared caches) is planned like an
    // expression, with streaming and deferred-probe scans. It used to take the
    // eager path whenever `model_out` was set: Q21's cached `l1` decoded
    // lineitem whole instead of streaming it.
    if (explicit_sink != nullptr ||
        (plan_table_expressions() && (model_out == nullptr || !plan_fits_model(**lowered)))) {
        std::set<std::string> lazy_callees;
        for (const auto& [name, _] : extern_decls) {
            if (const auto* function = externs.find(name);
                function != nullptr && function->lazy_table_func) {
                lazy_callees.insert(name);
            }
        }
        // The statement's own expression, not one evaluated for it, streams.
        const runtime::TableChunkSink* chunk_sink = explicit_sink;
        if (auto& sink = result_chunk_sink();
            chunk_sink == nullptr && sink.target == &expr && !sink.used) {
            sink.used = true;
            chunk_sink = sink.sink;
        }
        return optimize_and_execute_plan(std::move(*lowered), reach.tables, lazy_callees, externs,
                                         scalars, false, reach.lazy_tables, chunk_sink,
                                         keep_poison);
    }

    // Projection pushdown. Ask the plan which columns it actually reads from
    // each source, and materialize only those from any lazy binding it scans.
    // `interpret` then runs against a registry in which every scanned source is
    // an ordinary Table — it never learns that a read was deferred.
    //
    // Selection pushdown happens first: a filter fully absorbed by a scan is
    // removed from the plan BEFORE column demand is computed, so a column
    // referenced only by that filter is decoded to compute the selection but
    // never gathered into the scan's output.
    // Built before the lazy-source projection below, not just before
    // `interpret`, because that projection runs a scan's filter — part of the
    // query, not a prelude to it — and it should be parallel on the same terms.
    runtime::ExecutionContext exec;
    runtime::configure_parallel_from_env(exec);
    exec.collect_poison = !keep_poison;

    const runtime::TableRegistry* eval_tables = &reach.tables;
    runtime::TableRegistry projected;
    auto narrowed =
        detail::narrow_demanded_tables(ir::required_columns(*lowered.value()), reach.tables);
    if (!narrowed.empty()) {
        projected = reach.tables;
        for (auto& [name, table] : narrowed) {
            projected.insert_or_assign(name, std::move(table));
        }
        eval_tables = &projected;
    }
    if (!reach.lazy_tables.empty()) {
        const auto resolve_lazy = [&](const std::string& name) -> runtime::LazyTable* {
            const auto it = reach.lazy_tables.find(name);
            return it == reach.lazy_tables.end() ? nullptr : it->second.get();
        };

        // Same as the whole-script driver: prove the ascriptions and joins
        // against the source schemas and fuse the proven ascriptions before
        // demand is computed, so they stop demanding the columns they only
        // assert.
        if (auto ok = check_and_fuse_ascriptions(lowered.value(), context.source_schemas);
            !ok.has_value()) {
            return std::unexpected(ok.error());
        }
        const auto absorbed = absorb_lazy_scan_filters(
            lowered.value(),
            [&](const std::string& name) { return resolve_lazy(name) != nullptr; });
        if (eval_tables != &projected) {
            projected = reach.tables;
        }
        if (auto ok = decode_demanded_lazy_sources(ir::required_columns(*lowered.value()), absorbed,
                                                   resolve_lazy, exec, &scalars, projected,
                                                   ir::scan_row_limits(*lowered.value()));
            !ok.has_value()) {
            return std::unexpected(ok.error());
        }
        eval_tables = &projected;
    }

    runtime::ModelResult captured_model;
    auto evaluated = runtime::interpret(*lowered.value(), *eval_tables, &scalars, &externs,
                                        model_out != nullptr ? &captured_model : nullptr, exec);
    if (!evaluated) {
        return std::unexpected(evaluated.error());
    }
    if (model_out != nullptr) {
        *model_out = std::move(captured_model);
    }
    return std::move(evaluated.value());
}

/// Whether every table position in `expr` (block bases, join operands, the
/// operands of the pure table built-ins) is a name or a pure table built-in.
/// A call left there after `rewrite_inline_sources` -- a user `fn`, an
/// extern, `collect`, `print` -- is something the REPL evaluates eagerly, so
/// such a `let` is too.
// NOLINTNEXTLINE(misc-no-recursion)
auto table_positions_are_plans(const parser::Expr& expr) -> bool {
    const auto slot = [](const parser::ExprPtr& e) {
        return e != nullptr && table_positions_are_plans(*e);
    };
    if (std::holds_alternative<parser::IdentifierExpr>(expr.node)) {
        return true;
    }
    if (const auto* block = std::get_if<parser::BlockExpr>(&expr.node)) {
        return slot(block->base);
    }
    if (const auto* join = std::get_if<parser::JoinExpr>(&expr.node)) {
        return slot(join->left) && slot(join->right);
    }
    if (const auto* group = std::get_if<parser::GroupExpr>(&expr.node)) {
        return slot(group->expr);
    }
    if (const auto* ascribe = std::get_if<parser::AscribeExpr>(&expr.node)) {
        return slot(ascribe->base);
    }
    if (const auto* call = std::get_if<parser::CallExpr>(&expr.node)) {
        if (call->callee == "rbind") {
            return call->named_args.empty() && std::ranges::all_of(call->args, slot);
        }
        if (call->callee == "as_timeframe" || call->callee == "columns") {
            return !call->args.empty() && slot(call->args.front());
        }
    }
    return false;
}

/// Whether an expression in `node`'s plan reads a bound scalar or Series by
/// its bare name -- a reference that is not `^name` and not a column of the
/// node's input. The runtime resolves such a name when the plan runs, so a
/// plan holding one would read whatever the name is bound to then. Looks
/// where `ir::check_column_refs` looks for expression references (filter,
/// update -- which computed `select` fields and `by` keys lower to -- and
/// map), and at join predicates. An input of unknown schema counts as not
/// having the column.
// NOLINTNEXTLINE(misc-no-recursion)
auto reads_bare_binding(const ir::Node& node, const ir::SourceSchemas& sources,
                        const runtime::ScalarRegistry& scalars, const ColumnRegistry& columns)
    -> bool {
    for (const auto& child : node.children()) {
        if (child != nullptr && reads_bare_binding(*child, sources, scalars, columns)) {
            return true;
        }
    }
    if (node.kind() == ir::NodeKind::Update) {
        for (const auto& field : ir::node_cast<ir::UpdateNode>(node).tuple_fields()) {
            if (field.source != nullptr &&
                reads_bare_binding(*field.source, sources, scalars, columns)) {
                return true;
            }
        }
    }
    std::vector<ir::ColumnRef> refs;
    switch (node.kind()) {
        case ir::NodeKind::Filter:
            ir::collect_expr_columns(ir::node_cast<ir::FilterNode>(node).predicate(), refs);
            break;
        case ir::NodeKind::Update:
            for (const auto& field : ir::node_cast<ir::UpdateNode>(node).fields()) {
                ir::collect_expr_columns(field.expr, refs);
            }
            if (const auto* guard = ir::node_cast<ir::UpdateNode>(node).guard()) {
                ir::collect_expr_columns(*guard, refs);
            }
            break;
        case ir::NodeKind::Map:
            for (const auto& field : ir::node_cast<ir::MapNode>(node).fields()) {
                ir::collect_expr_columns(field.expr, refs);
            }
            break;
        case ir::NodeKind::Join:
            if (const auto& predicate = ir::node_cast<ir::JoinNode>(node).predicate();
                predicate.has_value()) {
                ir::collect_expr_columns(*predicate, refs);
            }
            break;
        default:
            break;
    }
    if (refs.empty()) {
        return false;
    }
    std::vector<ir::SchemaInfo> inputs;
    for (const auto& child : node.children()) {
        if (child != nullptr) {
            inputs.push_back(ir::infer_schema(*child, sources));
        }
    }
    const auto is_column = [&](const std::string& name) {
        return std::ranges::any_of(inputs, [&](const ir::SchemaInfo& input) {
            return input.is_known() && (input.is_open() || input.find(name) != nullptr);
        });
    };
    return std::ranges::any_of(refs, [&](const ir::ColumnRef& ref) {
        return !ref.lexical && (scalars.contains(ref.name) || columns.contains(ref.name)) &&
               !is_column(ref.name);
    });
}

/// What a plan states about its result, from declarations alone: its schema
/// and row floor inferred over `sources` with every observed fact erased.
auto stated_plan_schema(const ir::Node& plan, const ir::SourceSchemas& sources)
    -> std::shared_ptr<const ir::SchemaInfo> {
    const auto declared = ir::declared_facts(sources);
    auto schema = ir::infer_schema(plan, declared);
    if (!schema.is_known()) {
        return nullptr;
    }
    schema.set_min_rows(ir::min_row_count(plan, declared));
    return std::make_shared<const ir::SchemaInfo>(std::move(schema));
}

/// What the program states about `let name[: type] = value` (a table bound by
/// value): the schema of `value` lowered and inferred from declarations, with
/// the columns `type` lists taking its nullability (an unmarked column is
/// checked non-null when bound). nullptr when it states nothing: the binding's
/// data then proves nothing to the no-answer check.
auto stated_let_schema(const parser::Expr& value, const std::optional<parser::Type>& type,
                       const runtime::TableRegistry& tables, const LazyTableRegistry& lazy_tables,
                       const runtime::ScalarRegistry& scalars, const ColumnRegistry& columns,
                       const ModelRegistry& models, const FunctionRegistry& functions,
                       const CompileTimeListRegistry& compile_time_lists,
                       const ExternDeclRegistry& extern_decls)
    -> std::shared_ptr<const ir::SchemaInfo> {
    const auto reach = bindings_in_reach(value, tables, lazy_tables, functions);
    auto context = build_lower_context(reach.tables, reach.lazy_tables, scalars, columns, models,
                                       functions, compile_time_lists, extern_decls);
    std::shared_ptr<const ir::SchemaInfo> stated;
    if (auto lowered = parser::lower_expr(value, context); lowered.has_value()) {
        stated = stated_plan_schema(*lowered.value(), context.source_schemas);
    }
    const auto* declared = type.has_value() ? std::get_if<parser::SchemaType>(&type->arg) : nullptr;
    if (declared == nullptr || declared->fields.empty()) {
        return stated;
    }
    // The bound table holds exactly the listed columns, each checked against
    // its marker; the plan says only how many rows there are.
    std::vector<ir::SchemaField> fields;
    fields.reserve(declared->fields.size());
    for (const auto& field : declared->fields) {
        const auto* inferred = stated != nullptr ? stated->find(field.name) : nullptr;
        fields.push_back(ir::SchemaField{
            .name = field.name,
            .type = inferred != nullptr ? inferred->type : std::nullopt,
            .nulls = field.nullable ? ir::Nullability::Maybe : ir::Nullability::Never});
    }
    auto schema = ir::SchemaInfo::known(std::move(fields), declared->open);
    if (stated != nullptr) {
        schema.set_min_rows(stated->min_rows());
        // As after an `as` with this type.
        schema.set_row_facts({.single_valued = stated->row_facts().single_valued,
                              .time_within = {},
                              .unnamed_time_index = false});
    }
    return std::make_shared<const ir::SchemaInfo>(std::move(schema));
}

/// Bind `let name = <table>`. A table that holds poison is bound as a plan
/// scanning it under a hidden alias instead, so that every read of it is a
/// plan: the scan passes on the poison that read carries and collects the
/// rest, and a reader that is not a plan (a function argument, `scalar`, an
/// extern) evaluates it, which collects (SPEC.md 7.1,
/// step 1b.3).
void bind_table_let(const std::string& name, runtime::Table table, runtime::TableRegistry& tables,
                    LazyTableRegistry& lazy_tables,
                    std::shared_ptr<const ir::SchemaInfo> declared = nullptr) {
    const bool poisoned = std::ranges::any_of(
        table.columns, [](const runtime::ColumnEntry& entry) { return entry.validity.poisoned(); });
    lazy_tables.erase(name);
    if (declared != nullptr) {
        lazy_tables.declared.insert_or_assign(name, declared);
    }
    if (!poisoned) {
        tables.insert_or_assign(name, std::move(table));
        return;
    }
    static std::uint64_t poisoned_counter = 0;
    const auto alias = std::string(kPlanAliasPrefix) + "_poisoned" +
                       std::to_string(poisoned_counter++) + "_" + name;
    auto schema = materialized_schema_info(table);
    schema.set_declared(declared);
    tables.erase(name);
    if (declared != nullptr) {
        lazy_tables.declared.insert_or_assign(alias, std::move(declared));
    }
    tables.insert_or_assign(alias, std::move(table));
    lazy_tables.aliases.push_back(alias);
    lazy_tables.plans.insert_or_assign(
        name, PlanBinding{.plan = std::make_shared<const ir::ScanNode>(ir::NodeId{0}, alias),
                          .schema = std::move(schema)});
}

/// Bind `let name = value` as a plan (`PlanBinding`) when its value is a
/// table expression that may run later, and any number of times, with the
/// same answer. Nullopt when it may not -- the caller then evaluates it now,
/// as before -- and an error only for a failure the eager path would also
/// report.
///
/// Evaluated now instead: a value whose table positions hold a call the REPL
/// runs eagerly (`table_positions_are_plans`), `collect(...)`, a model fit, a
/// plan that is not replayable (`rand_*`, an extern call: its effect may be
/// the point), one whose schema is not fully known, and one that reads a
/// bound scalar or Series by its bare name: a bare name is resolved when the
/// plan runs, so a later `let x = ...` would change the plan. Such a name is
/// one a source is asked for (`ir::required_columns`) but does not have.
/// `^name` is bound now, as a literal.
///
/// Also evaluated now: a plan its batch reads at least twice more
/// (`later_reads`) that is expensive to re-run (`parser::plan_is_expensive`),
/// as a script shares it. Each read of a plan binding runs it again, so a
/// batch that joins a shared join back onto itself -- PDS-H q17's
/// `_ibex_cache_0`, as IbexEngine emits it -- ran that join twice.
///
/// The tables and sources the plan scans are captured under `__let` aliases,
/// so rebinding their names later leaves the plan reading what it read here.
auto try_bind_plan_let(const parser::LetStmt& let, runtime::TableRegistry& tables,
                       LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                       ColumnRegistry& columns, ModelRegistry& models,
                       const FunctionRegistry& functions,
                       CompileTimeListRegistry& compile_time_lists,
                       const ExternDeclRegistry& extern_decls,
                       const runtime::ExternRegistry& externs, std::size_t later_reads)
    -> std::optional<std::expected<void, std::string>> {
    parser::Expr& value = *let.value;
    if (!std::holds_alternative<parser::BlockExpr>(value.node) &&
        !std::holds_alternative<parser::JoinExpr>(value.node) &&
        !std::holds_alternative<parser::GroupExpr>(value.node) &&
        !std::holds_alternative<parser::IdentifierExpr>(value.node)) {
        return std::nullopt;
    }
    if (const auto* ident = std::get_if<parser::IdentifierExpr>(&value.node);
        ident != nullptr && !tables.contains(ident->name) && !lazy_tables.contains(ident->name) &&
        !lazy_tables.plans.contains(ident->name)) {
        return std::nullopt;  // a scalar, a Series, a model, ...: not a table
    }
    InlineSourceRewrites inline_sources{&lazy_tables};
    if (rewrite_inline_sources(value, inline_sources, tables, lazy_tables, scalars, columns, models,
                               functions, compile_time_lists, extern_decls, externs)
            .has_value()) {
        return std::nullopt;  // the eager path reports it
    }
    if (!table_positions_are_plans(value)) {
        return std::nullopt;
    }
    const auto reach = bindings_in_reach(value, tables, lazy_tables, functions);
    parser::LowerContext context =
        build_lower_context(reach.tables, reach.lazy_tables, scalars, columns, models, functions,
                            compile_time_lists, extern_decls);
    auto lowered = parser::lower_expr(value, context);
    if (!lowered.has_value()) {
        return std::nullopt;
    }
    ir::NodePtr plan = runtime::bind_plan_constants(std::move(lowered.value()), scalars);
    if (reads_bare_binding(*plan, context.source_schemas, scalars, columns)) {
        return std::nullopt;
    }
    if (plan_fits_model(*plan)) {
        return std::nullopt;
    }
    if (std::uint64_t next = ir::max_node_id(*plan) + 1;
        ir::clone_replayable_subplan(*plan, next) == nullptr) {
        return std::nullopt;
    }
    auto schema = ir::infer_schema(*plan, context.source_schemas);
    if (!schema.is_known()) {
        return std::nullopt;
    }
    // Not for a plan that may panic: its table could hold poison, which a
    // binding would have to collect when bound. Bound as a plan, each read
    // collects only the poison it reaches -- at the cost of re-running it.
    if (later_reads >= 2 && parser::plan_is_expensive(*plan) && !ir::plan_contains_panic(*plan)) {
        return std::nullopt;
    }

    std::set<std::string> scanned;
    collect_scan_names(*plan, scanned);
    static std::uint64_t alias_counter = 0;
    std::map<std::string, std::string> aliases;
    std::vector<std::pair<std::string, runtime::Table>> captured_tables;
    std::vector<std::pair<std::string, runtime::LazyTablePtr>> captured_sources;
    std::vector<std::pair<std::string, std::shared_ptr<const ir::SchemaInfo>>> captured_declared;
    for (const auto& name : scanned) {
        if (is_plan_alias(name)) {
            continue;  // captured already, by the plan binding this one inlined
        }
        auto alias = std::string(kPlanAliasPrefix) + std::to_string(alias_counter++) + "_" + name;
        if (const auto it = lazy_tables.declared.find(name); it != lazy_tables.declared.end()) {
            captured_declared.emplace_back(alias, it->second);
        }
        if (const auto it = tables.find(name); it != tables.end()) {
            captured_tables.emplace_back(alias, it->second);  // shares the column storage
        } else if (const auto source = lazy_tables.find(name); source != lazy_tables.end()) {
            captured_sources.emplace_back(alias, source->second);
        } else {
            return std::nullopt;
        }
        aliases.emplace(name, std::move(alias));
    }
    // Derived from the captured tables' contents: what it says about nulls
    // and rows was observed, not declared. What the plan states is inferred
    // from the declared facts alone, before its scans are renamed.
    if (!aliases.empty()) {
        schema.set_observed(true);
        schema.set_declared(stated_plan_schema(*plan, context.source_schemas));
    }
    rename_scans(plan, aliases);
    for (const auto& [name, alias] : aliases) {
        lazy_tables.aliases.push_back(alias);
    }
    for (auto& [alias, table] : captured_tables) {
        tables.insert_or_assign(alias, std::move(table));
    }
    for (auto& [alias, source] : captured_sources) {
        lazy_tables.insert_or_assign(alias, std::move(source));
    }
    for (auto& [alias, declared] : captured_declared) {
        lazy_tables.declared.insert_or_assign(alias, std::move(declared));
    }
    tables.erase(let.name);
    lazy_tables.erase(let.name);
    scalars.erase(let.name);
    columns.erase(let.name);
    models.erase(let.name);
    compile_time_lists.erase(let.name);
    lazy_tables.plans.insert_or_assign(
        let.name, PlanBinding{.plan = std::shared_ptr<const ir::Node>(std::move(plan)),
                              .schema = std::move(schema)});
    return std::expected<void, std::string>{};
}

auto eval_function_call(parser::CallExpr& call, runtime::TableRegistry& tables,
                        LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                        ColumnRegistry& columns, ModelRegistry& models,
                        const FunctionRegistry& functions,
                        CompileTimeListRegistry& compile_time_lists,
                        const ExternDeclRegistry& extern_decls,
                        const runtime::ExternRegistry& externs)
    -> std::expected<EvalValue, std::string> {
    const auto it = functions.find(call.callee);
    if (it == functions.end()) {
        return std::unexpected("unknown function: " + call.callee + " (available: " +
                               format_function_names(functions, extern_decls) + ")");
    }
    // Resource functions run only on the statement coordinator
    // (execute_statements), which takes them out of a statement before any
    // evaluator sees it.
    if (resource_functions(functions, extern_decls).contains(call.callee)) {
        return std::unexpected("function '" + call.callee + "' uses a resource, so it " +
                               std::string(kResourcePlacementError));
    }
    auto result = run_function(call, it->second, tables, lazy_tables, scalars, columns, models,
                               functions, compile_time_lists, extern_decls, externs, nullptr);
    if (!result) {
        return std::unexpected(std::move(result.error()));
    }
    return std::get<EvalValue>(std::move(*result));
}

/// Derive the plugin filename stem from a source_path like "csv.hpp" -> "csv".
auto plugin_stem(const std::string& source_path) -> std::string {
    const std::filesystem::path p(source_path);
    return p.stem().string();
}

}  // namespace

// Declared in <ibex/repl/plugin_loader.hpp>: the Python bridge loads plugins
// through it too.
auto try_load_plugin(const std::string& stem, const std::vector<std::string>& search_paths,
                     robin_hood::unordered_set<std::string>& loaded_plugins,
                     runtime::ExternRegistry& externs) -> PluginLoadResult {
    if (loaded_plugins.contains(stem) || externs.contains_library(stem)) {
        loaded_plugins.insert(stem);
        return {.status = PluginLoadStatus::Loaded, .message = ""};
    }
#ifdef _WIN32
    std::string filename = stem + ".dll";
#else
    const std::string filename = stem + ".so";
#endif
#ifdef __APPLE__
    // CMake-built plugins are .dylib on macOS; scripts/ibex-plugin-build.sh still emits .so.
    const std::string dylib_filename = stem + ".dylib";
#endif
    std::string last_error;
    std::string last_candidate;
    for (const auto& dir : search_paths) {
        // Reassigned on macOS below, which a Linux clang-tidy run cannot see.
        // NOLINTNEXTLINE(misc-const-correctness)
        auto full_path = std::filesystem::path(dir) / filename;
#ifdef __APPLE__
        if (const auto dylib_path = std::filesystem::path(dir) / dylib_filename;
            std::filesystem::exists(dylib_path)) {
            full_path = dylib_path;
        }
#endif
#ifdef _WIN32
        HMODULE handle = LoadLibraryA(full_path.string().c_str());
        if (handle == nullptr) {
            if (std::filesystem::exists(full_path)) {
                last_error = ibex::formatting::format("error code {}", GetLastError());
                last_candidate = full_path.string();
            }
            continue;
        }
        using RegisterFn = void (*)(runtime::ExternRegistry*);
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        auto* fn = reinterpret_cast<RegisterFn>(
            reinterpret_cast<void*>(GetProcAddress(handle, "ibex_register")));
        if (fn == nullptr) {
            FreeLibrary(handle);
            last_error = "has no ibex_register symbol";
            last_candidate = full_path.string();
            continue;
        }
#else
        void* handle = dlopen(full_path.c_str(), RTLD_NOW | RTLD_LOCAL);
        if (handle == nullptr) {
            if (std::filesystem::exists(full_path)) {
                if (const char* err = dlerror()) {
                    last_error = err;
                }
                last_candidate = full_path.string();
            }
            continue;
        }
        using RegisterFn = void (*)(runtime::ExternRegistry*);
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        auto* fn = reinterpret_cast<RegisterFn>(dlsym(handle, "ibex_register"));
        if (fn == nullptr) {
            dlclose(handle);
            last_error = "has no ibex_register symbol";
            last_candidate = full_path.string();
            continue;
        }
#endif
        fn(&externs);
        loaded_plugins.insert(stem);
        debug_log("loaded plugin: {}", full_path.string());
        return {.status = PluginLoadStatus::Loaded, .message = ""};
    }
    if (!last_candidate.empty()) {
        return {
            .status = PluginLoadStatus::LoadError,
            .message = ibex::formatting::format("failed to load '{}': {}", last_candidate,
                                                last_error.empty() ? "unknown error" : last_error)};
    }
    return {.status = PluginLoadStatus::NotFound, .message = ""};
}

namespace {

/// Locate <name>.ibex in the plugin search paths and return its contents.
/// Returns std::nullopt when the file is not found in any search path.
auto find_library_source(const std::string& name, const std::vector<std::string>& search_paths)
    -> std::optional<std::string> {
    const std::string filename = name + ".ibex";
    for (const auto& dir : search_paths) {
        const auto full_path = std::filesystem::path(dir) / filename;
        std::ifstream in{full_path};
        if (!in) {
            continue;
        }
        std::string source((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
        debug_log("import: found library '{}' at {}", name, full_path.string());
        return source;
    }
    return std::nullopt;
}

/// Bind `expr` lazily if it is a bare call to an extern table source that can
/// decode its columns selectively (`parquet::read`). Reads the source's schema
/// and nothing else; the columns are decoded later, per query, by whatever
/// subset that query references.
///
/// Returns nullopt when `expr` is not such a call — the caller then evaluates it
/// eagerly, exactly as before. A `let t: DataFrame<{...}> = ...` takes it too,
/// with the declared columns checked against the lazy schema first.
auto try_bind_lazy_source(parser::Expr& expr, runtime::TableRegistry& tables,
                          LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                          ColumnRegistry& columns, ModelRegistry& models,
                          const FunctionRegistry& functions,
                          CompileTimeListRegistry& compile_time_lists,
                          const ExternDeclRegistry& extern_decls,
                          const runtime::ExternRegistry& externs)
    -> std::optional<std::expected<runtime::LazyTablePtr, std::string>> {
    auto* call = std::get_if<parser::CallExpr>(&expr.node);
    if (call == nullptr) {
        return std::nullopt;
    }
    const auto* fn = externs.find(call->callee);
    if (fn == nullptr || !fn->lazy_table_func) {
        return std::nullopt;
    }
    const auto decl = extern_decls.find(call->callee);
    if (decl == extern_decls.end()) {
        return std::nullopt;
    }

    auto bound_args = bind_call_arguments(call->callee, *call, decl->second.params);
    if (!bound_args) {
        return std::unexpected(bound_args.error());
    }
    runtime::ExternArgs args;
    args.reserve(bound_args->size());
    for (const auto& arg : *bound_args) {
        if (auto pushed =
                push_extern_arg(args, arg, call->callee, tables, lazy_tables, scalars, columns,
                                models, functions, compile_time_lists, extern_decls, externs);
            !pushed) {
            return std::unexpected(std::move(pushed.error()));
        }
    }
    auto lazy = fn->lazy_table_func(args);
    if (lazy.has_value() && lazy.value() == nullptr) {
        return std::nullopt;  // declined: the eager path evaluates the call
    }
    if (!lazy.has_value()) {
        return lazy;
    }
    // A declared return schema narrows the source to its listed columns.
    if (auto error = validate_lazy_non_null(**lazy, decl->second.return_type)) {
        return std::unexpected(std::move(*error));
    }
    return narrow_to_declared(std::move(lazy.value()), decl->second.return_type);
}

/// `let t = parquet::read(p) as DataFrame<{...}>;` -- the same lazy binding as
/// a bare call, once the ascription is proven against the source's schema.
///
/// The ascription is a runtime-checked identity (SPEC.md 3.6): it asserts
/// columns and types and lets extras through, so nothing about it needs the
/// data. Without this, the ascribed form -- how every PDS-H query declares its
/// sources -- fell through to the eager path, which decoded every column of
/// the file at the `let`: `:load q21.ibex` spent 4.5 of its 7 s decoding
/// orders and lineitem in full before the first query ran.
///
/// The check is the eager path's own: the call is bound to a temp lazy name,
/// the expression lowered, and `check_and_fuse_ascriptions` run against the
/// source schemas, so a missing or mistyped column reports the same error.
/// Returns nullopt -- the eager path then runs as before -- when `expr` is not
/// an ascribed lazy-source call, or when the schema cannot prove the
/// ascription (the eager path checks it against the data).
auto try_bind_ascribed_lazy_source(parser::Expr& expr, runtime::TableRegistry& tables,
                                   LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                                   ColumnRegistry& columns, ModelRegistry& models,
                                   const FunctionRegistry& functions,
                                   CompileTimeListRegistry& compile_time_lists,
                                   const ExternDeclRegistry& extern_decls,
                                   const runtime::ExternRegistry& externs)
    -> std::optional<std::expected<runtime::LazyTablePtr, std::string>> {
    auto* ascribe = std::get_if<parser::AscribeExpr>(&expr.node);
    if (ascribe == nullptr || !ascribe->base ||
        !std::holds_alternative<parser::CallExpr>(ascribe->base->node)) {
        return std::nullopt;
    }
    InlineSourceRewrites rewrites(&lazy_tables);
    if (auto err =
            rewrite_inline_sources(expr, rewrites, tables, lazy_tables, scalars, columns, models,
                                   functions, compile_time_lists, extern_decls, externs)) {
        return std::unexpected(*err);
    }
    if (rewrites.temp_names.size() != 1) {
        return std::nullopt;  // not a lazy source
    }
    const std::string& temp = rewrites.temp_names.front();
    const auto reach = bindings_in_reach(expr, tables, lazy_tables, functions);
    parser::LowerContext context =
        build_lower_context(reach.tables, reach.lazy_tables, scalars, columns, models, functions,
                            compile_time_lists, extern_decls);
    auto lowered = parser::lower_expr(expr, context);
    if (!lowered) {
        return std::nullopt;  // the eager path reports it
    }
    lowered.value() = runtime::bind_plan_constants(std::move(lowered.value()), scalars);
    if (auto ok = check_and_fuse_ascriptions(lowered.value(), context.source_schemas);
        !ok.has_value()) {
        return std::unexpected(ok.error());
    }
    // Fused into the scan means proven; anything else is left to the eager
    // path's data check.
    const ir::Node& plan = *lowered.value();
    if (plan.kind() != ir::NodeKind::Scan) {
        return std::nullopt;
    }
    const auto& scan = ir::node_cast<ir::ScanNode>(plan);
    if (scan.source_name() != temp || !scan.ascribed_schema().has_value()) {
        return std::nullopt;
    }
    // Copied out before `rewrites` retires the temp name, and narrowed to the
    // ascribed columns: an unlisted one cannot be named, so it is not shown.
    return narrow_to_declared(lazy_tables.at(temp), ascribe->type);
}

/// Replace every inline lazy source in `expr` — `parquet::read(p)` in any table
/// position — with a temp lazy binding, so the whole expression lowers to Scans
/// and projection pushdown reaches all of them.
///
/// Recursion is over the positions where a *table* can appear: a block's base, a
/// join's operands, a parenthesised group, an ascription, and a call's arguments
/// (`csv::write(parquet::read(p)[…], out)`). A source nested in a join operand is
/// the case that matters — see the caller.
///
/// Returns an error message on failure; nullopt on success. Every replacement is
/// recorded in `rewrites`, which restores the AST when it goes out of scope.
auto rewrite_inline_sources(parser::Expr& expr, InlineSourceRewrites& rewrites,
                            runtime::TableRegistry& tables, LazyTableRegistry& lazy_tables,
                            runtime::ScalarRegistry& scalars, ColumnRegistry& columns,
                            ModelRegistry& models, const FunctionRegistry& functions,
                            CompileTimeListRegistry& compile_time_lists,
                            const ExternDeclRegistry& extern_decls,
                            const runtime::ExternRegistry& externs) -> std::optional<std::string> {
    // Rewrite the expression `slot` points at, if it is a bare call to a lazy
    // source; otherwise recurse into it.
    const auto visit_slot = [&](parser::ExprPtr& slot) -> std::optional<std::string> {
        if (!slot) {
            return std::nullopt;
        }
        if (std::holds_alternative<parser::CallExpr>(slot->node)) {
            auto lazy = try_bind_lazy_source(*slot, tables, lazy_tables, scalars, columns, models,
                                             functions, compile_time_lists, extern_decls, externs);
            if (lazy.has_value()) {
                if (!*lazy) {
                    return lazy->error();
                }
                auto temp_name = make_temp_table_name();
                lazy_tables.insert_or_assign(temp_name, std::move(lazy->value()));
                rewrites.temp_names.push_back(temp_name);
                rewrites.replaced.emplace_back(&slot, std::move(slot));
                slot = std::make_unique<parser::Expr>(
                    parser::Expr{parser::IdentifierExpr{.name = std::move(temp_name)}});
                return std::nullopt;
            }
        }
        return rewrite_inline_sources(*slot, rewrites, tables, lazy_tables, scalars, columns,
                                      models, functions, compile_time_lists, extern_decls, externs);
    };

    if (auto* block = std::get_if<parser::BlockExpr>(&expr.node)) {
        return visit_slot(block->base);
    }
    if (auto* join = std::get_if<parser::JoinExpr>(&expr.node)) {
        if (auto err = visit_slot(join->left)) {
            return err;
        }
        return visit_slot(join->right);
    }
    if (auto* group = std::get_if<parser::GroupExpr>(&expr.node)) {
        return visit_slot(group->expr);
    }
    if (auto* ascribe = std::get_if<parser::AscribeExpr>(&expr.node)) {
        return visit_slot(ascribe->base);
    }
    if (auto* call = std::get_if<parser::CallExpr>(&expr.node)) {
        for (auto& arg : call->args) {
            if (auto err = visit_slot(arg)) {
                return err;
            }
        }
        for (auto& named : call->named_args) {
            if (auto err = visit_slot(named.value)) {
                return err;
            }
        }
    }
    return std::nullopt;
}

/// Undoes the rewrites `ResourceCalls::hoist` made to one statement: restores
/// the replaced calls and drops their temporary bindings, so the statement's
/// AST comes back unchanged.
struct HoistedResourceCalls {
    runtime::TableRegistry* tables;
    runtime::ScalarRegistry* scalars;
    ColumnRegistry* columns;
    std::vector<std::pair<parser::ExprPtr*, parser::ExprPtr>> replaced;
    std::vector<std::string> temp_names;

    HoistedResourceCalls(runtime::TableRegistry* table_registry,
                         runtime::ScalarRegistry* scalar_registry, ColumnRegistry* column_registry)
        : tables(table_registry), scalars(scalar_registry), columns(column_registry) {}
    HoistedResourceCalls(const HoistedResourceCalls&) = delete;
    auto operator=(const HoistedResourceCalls&) -> HoistedResourceCalls& = delete;
    HoistedResourceCalls(HoistedResourceCalls&&) = delete;
    auto operator=(HoistedResourceCalls&&) -> HoistedResourceCalls& = delete;

    ~HoistedResourceCalls() {
        for (auto& [slot, original] : replaced) {
            *slot = std::move(original);
        }
        for (const auto& name : temp_names) {
            tables->erase(name);
            scalars->erase(name);
            columns->erase(name);
        }
    }
};

/// Resources bound in one resource-function call: its resource parameters
/// and the resources its body binds. Released in reverse binding order when
/// the call ends, however it ends; a returned resource is shared first.
struct ResourceFrame {
    ResourceRegistry resources;
    std::vector<std::string> order;

    ResourceFrame() = default;
    ResourceFrame(const ResourceFrame&) = delete;
    auto operator=(const ResourceFrame&) -> ResourceFrame& = delete;
    ResourceFrame(ResourceFrame&&) = delete;
    auto operator=(ResourceFrame&&) -> ResourceFrame& = delete;

    ~ResourceFrame() {
        // A rebound name appears twice; its later binding is released first.
        for (const auto& name : std::ranges::reverse_view(order)) {
            resources.erase(name);
        }
    }
};

/// Runs resource functions: extern functions whose signature has a resource
/// type, and user functions that take, return or call one. They run here, on
/// the statement coordinator, one statement at a time and in source order,
/// never inside query execution: a resource call in a table operand is
/// evaluated first and its result bound as a materialized temporary, so the
/// query that follows sees an ordinary table.
///
/// The session has one of these per statement; a resource-function call gets
/// one over its own frame (`frame`), which sees only the resources bound there.
class ResourceCalls {
   public:
    ResourceCalls(ResourceRegistry& resources, runtime::TableRegistry& tables,
                  LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                  ColumnRegistry& columns, ModelRegistry& models, const FunctionRegistry& functions,
                  CompileTimeListRegistry& compile_time_lists,
                  const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs,
                  ResourceFrame* frame = nullptr, std::string function = {},
                  const ResourceRegistry* session_resources = nullptr)
        : resources_(&resources),
          tables_(&tables),
          lazy_tables_(&lazy_tables),
          scalars_(&scalars),
          columns_(&columns),
          models_(&models),
          functions_(&functions),
          compile_time_lists_(&compile_time_lists),
          extern_decls_(&extern_decls),
          externs_(&externs),
          resource_functions_(resource_functions(functions, extern_decls)),
          frame_(frame),
          function_(std::move(function)),
          session_resources_(session_resources != nullptr ? session_resources : &resources) {}

    /// The session's top-level resource bindings.
    [[nodiscard]] auto session_resources() const -> const ResourceRegistry& {
        return *session_resources_;
    }

    /// The call `expr` is, when it calls a resource function.
    [[nodiscard]] auto as_resource_call(parser::Expr& expr) const -> parser::CallExpr* {
        auto* call = std::get_if<parser::CallExpr>(&expr.node);
        if (call == nullptr || !resource_functions_.contains(call->callee)) {
            return nullptr;
        }
        return call;
    }

    /// The first resource function `expr` calls anywhere.
    [[nodiscard]] auto first_resource_call(const parser::Expr& expr) const
        -> std::optional<std::string> {
        return resource_functions_.first_call(expr);
    }

    /// The first resource call in `expr` that `hoist` (or, for `expr` itself,
    /// the statement) would not run, checked before any of them runs so that
    /// a misplaced call makes no plugin call at all.
    [[nodiscard]] auto misplaced_call(const parser::Expr& expr) const
        -> std::optional<std::string> {
        return resource_functions_.first_misplaced(expr);
    }

    /// Binds a resource. A name lives in exactly one registry.
    void bind(const std::string& name, runtime::ResourcePtr value) {
        resources_->insert_or_assign(name, std::move(value));
        tables_->erase(name);
        lazy_tables_->erase(name);
        scalars_->erase(name);
        columns_->erase(name);
        models_->erase(name);
        compile_time_lists_->erase(name);
        if (frame_ != nullptr) {
            frame_->order.push_back(name);
        }
    }

    struct Handled {
        /// The statement is complete; the caller evaluates nothing more.
        bool done = false;
        /// The value of a completed expression statement.
        std::optional<ResourceCallValue> value;
    };

    /// The resource part of one statement whose value is `value` (`let` when
    /// it is a `let` statement): an alias or a direct resource call completes
    /// the statement; otherwise every resource call in a table-operand or
    /// call-argument position runs and is replaced by a temporary, recorded
    /// in `hoisted`, and the caller evaluates the rest.
    auto run_statement(parser::Expr& value, const parser::LetStmt* let, bool tuple_let,
                       HoistedResourceCalls& hoisted) -> std::expected<Handled, std::string> {
        if (const auto* ident = std::get_if<parser::IdentifierExpr>(&value.node)) {
            if (const auto it = resources_->find(ident->name); it != resources_->end()) {
                if (tuple_let) {
                    return std::unexpected("'" + ident->name +
                                           "' is a resource and cannot be destructured");
                }
                if (let == nullptr) {
                    return Handled{.done = true, .value = ResourceCallValue{it->second}};
                }
                if (let->type.has_value()) {
                    return std::unexpected("'" + let->name +
                                           "': a resource binding takes no type annotation");
                }
                bind(let->name, it->second);
                return Handled{.done = true, .value = std::nullopt};
            }
            if (auto err = outside_frame(ident->name)) {
                return std::unexpected(std::move(*err));
            }
        }
        if (auto callee = misplaced_call(value)) {
            return std::unexpected(*callee + " " + std::string(kResourcePlacementError));
        }
        auto* direct = as_resource_call(value);
        if (direct == nullptr) {
            if (auto err = hoist(value, hoisted)) {
                return std::unexpected(std::move(*err));
            }
            return Handled{};
        }
        if (tuple_let) {
            return std::unexpected("bind the result of " + direct->callee +
                                   " with `let` before destructuring it");
        }
        if (let != nullptr && let->type.has_value()) {
            return std::unexpected("'" + let->name + "': the result of " + direct->callee +
                                   " takes no type annotation; its type is the declaration's");
        }
        auto result = call(*direct);
        if (!result) {
            return std::unexpected(std::move(result.error()));
        }
        if (let == nullptr) {
            return Handled{.done = true, .value = std::move(*result)};
        }
        const auto& name = let->name;
        if (auto* resource = std::get_if<runtime::ResourcePtr>(&*result)) {
            bind(name, std::move(*resource));
            return Handled{.done = true, .value = std::nullopt};
        }
        lazy_tables_->erase(name);
        tables_->erase(name);
        scalars_->erase(name);
        columns_->erase(name);
        models_->erase(name);
        compile_time_lists_->erase(name);
        auto& evaluated = std::get<EvalValue>(*result);
        if (auto* table = std::get_if<runtime::Table>(&evaluated)) {
            tables_->insert_or_assign(name, std::move(*table));
        } else if (auto* scalar = std::get_if<runtime::ScalarValue>(&evaluated)) {
            scalars_->insert_or_assign(name, std::move(*scalar));
        } else if (auto* column = std::get_if<runtime::ColumnValue>(&evaluated)) {
            columns_->insert_or_assign(name, std::move(*column));
        }
        return Handled{.done = true, .value = std::nullopt};
    }

    auto call(parser::CallExpr& call) -> std::expected<ResourceCallValue, std::string> {
        if (const auto fn = functions_->find(call.callee); fn != functions_->end()) {
            return run_function(call, fn->second, *tables_, *lazy_tables_, *scalars_, *columns_,
                                *models_, *functions_, *compile_time_lists_, *extern_decls_,
                                *externs_, this);
        }
        const auto decl_it = extern_decls_->find(call.callee);
        const auto* fn = externs_->find(call.callee);
        if (decl_it == extern_decls_->end() || fn == nullptr) {
            return std::unexpected("extern function not registered: " + call.callee);
        }
        const auto& decl = decl_it->second;
        if (fn->first_arg_is_table || !fn->func) {
            return std::unexpected(call.callee +
                                   ": a resource function must be registered as a plain extern");
        }
        auto bound_args = bind_call_arguments(call.callee, call, decl.params);
        if (!bound_args) {
            return std::unexpected(bound_args.error());
        }
        // Resource calls inside a table argument run first, in argument order,
        // and the argument reads their results; the AST is restored on return.
        HoistedResourceCalls nested(tables_, scalars_, columns_);
        runtime::ExternArgs args;
        args.reserve(bound_args->size());
        for (const auto& arg : *bound_args) {
            if (arg.param->type.kind == parser::Type::Kind::Resource) {
                auto resource = resource_argument(*arg.expr, *arg.param, call.callee);
                if (!resource) {
                    return std::unexpected(std::move(resource.error()));
                }
                args.push_resource(std::move(*resource));
                continue;
            }
            const bool is_table_param = arg.param->type.kind == parser::Type::Kind::DataFrame ||
                                        arg.param->type.kind == parser::Type::Kind::TimeFrame;
            parser::Expr* expr = arg.expr;
            if (auto callee = first_resource_call(*expr)) {
                // A table argument runs its resource calls first, as a `let`
                // would (and as a compiled program does); a scalar one does not.
                if (!is_table_param || arg.is_default) {
                    return std::unexpected(call.callee + ": argument '" + arg.param->name +
                                           "' calls " + *callee + "; bind its result with `let` " +
                                           "first");
                }
                // Hoisting may replace the slot itself, so read it again.
                auto& slot = argument_slot(call, *expr);
                if (auto err = hoist_slot(slot, nested)) {
                    return std::unexpected(std::move(*err));
                }
                expr = slot.get();
            }
            if (is_table_param) {
                auto table =
                    eval_table_expr(*expr, *tables_, *lazy_tables_, *scalars_, *columns_, *models_,
                                    *functions_, *compile_time_lists_, *extern_decls_, *externs_);
                if (!table) {
                    return std::unexpected(std::move(table.error()));
                }
                args.push_table(std::make_shared<const runtime::Table>(std::move(*table)));
                continue;
            }
            if (arg.param->type.kind == parser::Type::Kind::Series) {
                if (auto pushed = push_extern_arg(args, arg, call.callee, *tables_, *lazy_tables_,
                                                  *scalars_, *columns_, *models_, *functions_,
                                                  *compile_time_lists_, *extern_decls_, *externs_);
                    !pushed) {
                    return std::unexpected(std::move(pushed.error()));
                }
                continue;
            }
            auto value =
                eval_scalar_expr(*expr, *tables_, *lazy_tables_, *scalars_, *columns_, *models_,
                                 *functions_, *compile_time_lists_, *extern_decls_, *externs_);
            if (!value) {
                return std::unexpected(std::move(value.error()));
            }
            if (runtime::is_null_scalar(*value)) {
                return std::unexpected(call.callee + ": null argument in extern function call");
            }
            args.push_back(std::move(*value));
        }
        auto result = fn->func(args);
        if (!result) {
            return std::unexpected(std::move(result.error()));
        }
        const bool returns_resource = decl.return_type.kind == parser::Type::Kind::Resource;
        if (auto* resource = std::get_if<runtime::ResourcePtr>(&*result)) {
            if (!returns_resource) {
                return std::unexpected(call.callee + ": the plugin returned a resource, but the " +
                                       "declaration says " + type_to_string(decl.return_type));
            }
            if (*resource == nullptr || (*resource)->type_name() != decl.return_type.resource) {
                return std::unexpected(call.callee + ": the plugin did not return a " +
                                       decl.return_type.resource);
            }
            return ResourceCallValue{std::move(*resource)};
        }
        if (returns_resource) {
            return std::unexpected(call.callee + ": the plugin did not return a " +
                                   decl.return_type.resource);
        }
        if (auto* table = std::get_if<runtime::Table>(&*result)) {
            return ResourceCallValue{EvalValue{std::move(*table)}};
        }
        if (auto* scalar = std::get_if<runtime::ScalarValue>(&*result)) {
            return ResourceCallValue{EvalValue{std::move(*scalar)}};
        }
        return std::unexpected(call.callee + ": unsupported extern result");
    }

    /// Evaluates every resource call in a table-operand or call-argument
    /// position of `expr`, in source order, and replaces it with a temporary
    /// binding of its result. `expr` itself is the caller's to handle.
    auto hoist(parser::Expr& expr, HoistedResourceCalls& rewrites) -> std::optional<std::string> {
        const auto visit_slot = [&](parser::ExprPtr& slot) { return hoist_slot(slot, rewrites); };
        if (auto* block = std::get_if<parser::BlockExpr>(&expr.node)) {
            return visit_slot(block->base);
        }
        if (auto* join = std::get_if<parser::JoinExpr>(&expr.node)) {
            if (auto err = visit_slot(join->left)) {
                return err;
            }
            return visit_slot(join->right);
        }
        if (auto* group = std::get_if<parser::GroupExpr>(&expr.node)) {
            return visit_slot(group->expr);
        }
        if (auto* ascribe = std::get_if<parser::AscribeExpr>(&expr.node)) {
            return visit_slot(ascribe->base);
        }
        if (auto* call = std::get_if<parser::CallExpr>(&expr.node)) {
            for (auto& arg : call->args) {
                if (auto err = visit_slot(arg)) {
                    return err;
                }
            }
            for (auto& named : call->named_args) {
                if (auto err = visit_slot(named.value)) {
                    return err;
                }
            }
        }
        return std::nullopt;
    }

    /// `hoist` for one slot: a resource call there runs and the slot names a
    /// temporary holding its result; anything else is hoisted below.
    auto hoist_slot(parser::ExprPtr& slot, HoistedResourceCalls& rewrites)
        -> std::optional<std::string> {
        if (!slot) {
            return std::nullopt;
        }
        auto* resource_call = as_resource_call(*slot);
        if (resource_call == nullptr) {
            if (auto* statement_call = as_statement_table_call(*slot)) {
                return hoist_statement_table_call(*statement_call, slot, rewrites);
            }
            return hoist(*slot, rewrites);
        }
        const auto returns_resource_error = [&] {
            return resource_call->callee +
                   " returns a resource, which can only be bound with `let` or passed "
                   "to a resource parameter";
        };
        // Known from the declaration: refuse before the call opens anything.
        if (returns_resource(resource_call->callee)) {
            return returns_resource_error();
        }
        auto value = call(*resource_call);
        if (!value) {
            return value.error();
        }
        auto* evaluated = std::get_if<EvalValue>(&*value);
        if (evaluated == nullptr) {
            return returns_resource_error();
        }
        auto temp_name = make_temp_table_name();
        if (auto* table = std::get_if<runtime::Table>(evaluated)) {
            tables_->insert_or_assign(temp_name, std::move(*table));
        } else if (auto* scalar = std::get_if<runtime::ScalarValue>(evaluated)) {
            scalars_->insert_or_assign(temp_name, std::move(*scalar));
        } else if (auto* column = std::get_if<runtime::ColumnValue>(evaluated)) {
            columns_->insert_or_assign(temp_name, std::move(*column));
        }
        rewrites.temp_names.push_back(temp_name);
        rewrites.replaced.emplace_back(&slot, std::move(slot));
        slot = std::make_unique<parser::Expr>(
            parser::Expr{parser::IdentifierExpr{.name = std::move(temp_name)}});
        return std::nullopt;
    }

    /// The call `expr` is, when it calls a table function that must run
    /// statement by statement: one whose body reads a `let` out of a table with
    /// `scalar(...)` (`parser::table_function_needs_statements`), or that holds a
    /// table that must be evaluated once.
    [[nodiscard]] auto as_statement_table_call(parser::Expr& expr) const -> parser::CallExpr* {
        // Returned as a mutable pointer below; misc-const-correctness misses
        // that the conditional return needs a non-const pointee.
        // NOLINTNEXTLINE(misc-const-correctness)
        auto* call = std::get_if<parser::CallExpr>(&expr.node);
        if (call == nullptr) {
            return nullptr;
        }
        const auto fn = functions_->find(call->callee);
        if (fn == functions_->end()) {
            return nullptr;
        }
        const auto lookup = [&](std::string_view name) -> const parser::FunctionDecl* {
            const auto it = functions_->find(std::string(name));
            return it == functions_->end() ? nullptr : &it->second;
        };
        if (parser::table_function_needs_statements(fn->second, lookup)) {
            return call;
        }
        // Inlined, a table the call draws or gets from an extern would be
        // evaluated again at each place the function reads it. A lazy reader
        // gives the same table, and each place its own columns and filters.
        const bool gives_table = fn->second.return_type.kind == parser::Type::Kind::DataFrame ||
                                 fn->second.return_type.kind == parser::Type::Kind::TimeFrame;
        const bool once =
            gives_table && parser::evaluated_once(expr, lookup, [&](std::string_view name) {
                const auto* function = externs_->find(std::string(name));
                return function != nullptr && !function->lazy_table_func;
            });
        return once ? call : nullptr;
    }

    /// Runs such a call where it stands, as a statement would, and makes the
    /// slot name a temporary holding its table. Inlined into the plan instead,
    /// its `scalar(...)` binding would have no value.
    auto hoist_statement_table_call(parser::CallExpr& call, parser::ExprPtr& slot,
                                    HoistedResourceCalls& rewrites) -> std::optional<std::string> {
        auto result = run_function(call, functions_->find(call.callee)->second, *tables_,
                                   *lazy_tables_, *scalars_, *columns_, *models_, *functions_,
                                   *compile_time_lists_, *extern_decls_, *externs_, nullptr);
        if (!result) {
            return result.error();
        }
        auto* evaluated = std::get_if<EvalValue>(&*result);
        auto* table = evaluated != nullptr ? std::get_if<runtime::Table>(evaluated) : nullptr;
        if (table == nullptr) {
            return "function '" + call.callee + "' did not return a table";
        }
        auto temp_name = make_temp_table_name();
        tables_->insert_or_assign(temp_name, std::move(*table));
        rewrites.temp_names.push_back(temp_name);
        rewrites.replaced.emplace_back(&slot, std::move(slot));
        slot = std::make_unique<parser::Expr>(
            parser::Expr{parser::IdentifierExpr{.name = std::move(temp_name)}});
        return std::nullopt;
    }

    /// The owning slot of `call`'s positional or named argument `arg`.
    static auto argument_slot(parser::CallExpr& call, const parser::Expr& arg) -> parser::ExprPtr& {
        for (auto& slot : call.args) {
            if (slot.get() == &arg) {
                return slot;
            }
        }
        for (auto& named : call.named_args) {
            if (named.value.get() == &arg) {
                return named.value;
            }
        }
        std::unreachable();
    }

    /// The resource `expr` passes to resource parameter `param`: a binding
    /// in this frame, or a call returning one.
    auto resource_argument(parser::Expr& expr, const parser::Param& param,
                           const std::string& callee)
        -> std::expected<runtime::ResourcePtr, std::string> {
        const auto& expected_type = param.type.resource;
        const auto mismatch = [&](std::string_view what, std::string_view actual) {
            return std::unexpected(
                ibex::formatting::format("{}: argument '{}' expects {}, but {} is {}", callee,
                                         param.name, expected_type, what, actual));
        };
        if (const auto* ident = std::get_if<parser::IdentifierExpr>(&expr.node)) {
            const auto it = resources_->find(ident->name);
            if (it == resources_->end()) {
                if (auto err = outside_frame(ident->name)) {
                    return std::unexpected(std::move(*err));
                }
                return mismatch("'" + ident->name + "'", "not a resource binding");
            }
            if (it->second->type_name() != expected_type) {
                return mismatch("'" + ident->name + "'", it->second->type_name());
            }
            return it->second;
        }
        if (auto* resource_call = as_resource_call(expr)) {
            if (!returns_resource(resource_call->callee)) {
                return mismatch(resource_call->callee + "(...)", "not a resource");
            }
            auto value = call(*resource_call);
            if (!value) {
                return std::unexpected(std::move(value.error()));
            }
            auto resource = std::get<runtime::ResourcePtr>(std::move(*value));
            if (resource->type_name() != expected_type) {
                return mismatch(resource_call->callee + "(...)", resource->type_name());
            }
            return resource;
        }
        return std::unexpected(callee + ": argument '" + param.name +
                               "' expects a binding of type " + expected_type);
    }

   private:
    [[nodiscard]] auto returns_resource(const std::string& callee) const -> bool {
        if (const auto fn = functions_->find(callee); fn != functions_->end()) {
            return fn->second.return_type.kind == parser::Type::Kind::Resource;
        }
        const auto decl = extern_decls_->find(callee);
        return decl != extern_decls_->end() &&
               decl->second.return_type.kind == parser::Type::Kind::Resource;
    }

    // Inside a function, a resource the session binds is out of reach unless
    // it is passed in: the error for naming one anyway.
    [[nodiscard]] auto outside_frame(const std::string& name) const -> std::optional<std::string> {
        if (frame_ == nullptr || !session_resources_->contains(name) || tables_->contains(name) ||
            lazy_tables_->contains(name) || scalars_->contains(name) || columns_->contains(name)) {
            return std::nullopt;
        }
        return "function '" + function_ + "' uses resource '" + name +
               "', which is bound outside it; pass it as a parameter";
    }

    ResourceRegistry* resources_;
    runtime::TableRegistry* tables_;
    LazyTableRegistry* lazy_tables_;
    runtime::ScalarRegistry* scalars_;
    ColumnRegistry* columns_;
    ModelRegistry* models_;
    const FunctionRegistry* functions_;
    CompileTimeListRegistry* compile_time_lists_;
    const ExternDeclRegistry* extern_decls_;
    const runtime::ExternRegistry* externs_;
    parser::ResourceFunctions resource_functions_;
    ResourceFrame* frame_;
    std::string function_;
    const ResourceRegistry* session_resources_;
};

/// A name lives in exactly one registry. When a `let` that did not bind a
/// resource succeeds, this drops the resource binding it shadows; a `let` that
/// fails leaves it in place.
struct ResourceShadowing {
    ResourceRegistry& resources;
    const runtime::TableRegistry& tables;
    const LazyTableRegistry& lazy_tables;
    const runtime::ScalarRegistry& scalars;
    const ColumnRegistry& columns;
    std::string name;

    ResourceShadowing(ResourceRegistry& resource_registry,
                      const runtime::TableRegistry& table_registry,
                      const LazyTableRegistry& lazy_table_registry,
                      const runtime::ScalarRegistry& scalar_registry,
                      const ColumnRegistry& column_registry, std::string bound_name)
        : resources(resource_registry),
          tables(table_registry),
          lazy_tables(lazy_table_registry),
          scalars(scalar_registry),
          columns(column_registry),
          name(std::move(bound_name)) {}
    ResourceShadowing(const ResourceShadowing&) = delete;
    auto operator=(const ResourceShadowing&) -> ResourceShadowing& = delete;
    ResourceShadowing(ResourceShadowing&&) = delete;
    auto operator=(ResourceShadowing&&) -> ResourceShadowing& = delete;
    ~ResourceShadowing() {
        if (!name.empty() && (tables.contains(name) || lazy_tables.contains(name) ||
                              scalars.contains(name) || columns.contains(name))) {
            resources.erase(name);
        }
    }
};

/// Runs user function `fn`. `resource_calls` is the caller's statement
/// coordinator when `fn` is a resource function, and null otherwise: the
/// function then gets a frame of its own for resources, released in reverse
/// binding order when the call ends, however it ends.
auto run_function(parser::CallExpr& call, const parser::FunctionDecl& fn,
                  runtime::TableRegistry& tables, LazyTableRegistry& lazy_tables,
                  runtime::ScalarRegistry& scalars, ColumnRegistry& columns, ModelRegistry& models,
                  const FunctionRegistry& functions, CompileTimeListRegistry& compile_time_lists,
                  const ExternDeclRegistry& extern_decls, const runtime::ExternRegistry& externs,
                  ResourceCalls* resource_calls) -> std::expected<ResourceCallValue, std::string> {
    auto bound_args = bind_call_arguments(call.callee, call, fn.params);
    if (!bound_args) {
        return std::unexpected(bound_args.error());
    }

    runtime::TableRegistry local_tables = tables;
    // Lazy bindings are visible inside a function body too; the handles are
    // shared, so a column the caller already decoded is not decoded again.
    LazyTableRegistry local_lazy_tables = lazy_tables;
    runtime::ScalarRegistry local_scalars = scalars;
    ColumnRegistry local_columns = columns;
    ModelRegistry local_models = models;
    CompileTimeListRegistry local_compile_time_lists = compile_time_lists;
    // A resource function's own resources: its resource parameters and the
    // resources its body binds, never the caller's other bindings. Declared
    // after the other locals so they are released first.
    ResourceFrame frame;
    std::optional<ResourceCalls> frame_calls;
    if (resource_calls != nullptr) {
        frame_calls.emplace(frame.resources, local_tables, local_lazy_tables, local_scalars,
                            local_columns, local_models, functions, local_compile_time_lists,
                            extern_decls, externs, &frame, fn.name,
                            &resource_calls->session_resources());
    }

    for (std::size_t i = 0; i < fn.params.size(); ++i) {
        const auto& param = fn.params[i];
        auto& arg = *(*bound_args)[i].expr;
        if (param.type.kind == parser::Type::Kind::Resource) {
            // Only a resource function takes a resource parameter.
            if (!frame_calls.has_value()) {
                return std::unexpected(call.callee + ": parameter '" + param.name +
                                       "' has resource type " + param.type.resource +
                                       ", so the function can run only at statement level");
            }
            auto resource = resource_calls->resource_argument(arg, param, call.callee);
            if (!resource) {
                return std::unexpected(std::move(resource.error()));
            }
            frame_calls->bind(param.name, std::move(*resource));
            continue;
        }
        if (resource_calls != nullptr) {
            if (auto callee = resource_calls->first_resource_call(arg)) {
                return std::unexpected(call.callee + ": argument '" + param.name + "' calls " +
                                       *callee + "; bind its result with `let` first");
            }
        }
        switch (param.type.kind) {
            case parser::Type::Kind::Scalar: {
                // A NULL argument takes the declared parameter type.
                auto value =
                    eval_scalar_for(arg, param.type, tables, lazy_tables, scalars, columns, models,
                                    functions, compile_time_lists, extern_decls, externs);
                if (!value) {
                    return std::unexpected(value.error());
                }
                const auto* st = std::get_if<parser::ScalarType>(&param.type.arg);
                if (st != nullptr) {
                    try_widen_int_to_float(value.value(), *st);
                }
                if (st != nullptr && !scalar_type_matches(value.value(), *st)) {
                    return std::unexpected(call.callee + ": type mismatch for parameter '" +
                                           param.name + "': expected " +
                                           std::string(scalar_type_name(*st)) + " but got " +
                                           std::string(scalar_value_type_name(value.value())));
                }
                local_scalars.insert_or_assign(param.name, std::move(value.value()));
                break;
            }
            case parser::Type::Kind::DataFrame:
            case parser::Type::Kind::TimeFrame: {
                // Bound like a `let`: the body's reads collect the poison
                // they reach.
                const KeepPoisonOf keep_poison(arg);
                auto value = eval_table_expr(arg, tables, lazy_tables, scalars, columns, models,
                                             functions, compile_time_lists, extern_decls, externs);
                if (!value) {
                    return std::unexpected(value.error());
                }
                if (auto err = validate_table_type(value.value(), param.type)) {
                    return std::unexpected(call.callee + ": type mismatch for parameter '" +
                                           param.name + "': " + *err);
                }
                bind_table_let(param.name, std::move(value.value()), local_tables,
                               local_lazy_tables);
                break;
            }
            case parser::Type::Kind::Resource:
                break;  // bound above
            case parser::Type::Kind::Series:
                auto value = eval_expr_value(arg, tables, lazy_tables, scalars, columns, models,
                                             functions, compile_time_lists, extern_decls, externs);
                if (value) {
                    if (auto* col = std::get_if<runtime::ColumnValue>(&value.value())) {
                        if (auto err = validate_column_type(*col, param.type)) {
                            return std::unexpected(call.callee + ": type mismatch for parameter '" +
                                                   param.name + "': " + *err);
                        }
                        local_columns.insert_or_assign(param.name, std::move(*col));
                        break;
                    }
                    if (auto* table = std::get_if<runtime::Table>(&value.value())) {
                        if (table->columns.size() != 1) {
                            return std::unexpected("Column argument must have exactly one column");
                        }
                        if (auto err =
                                validate_column_type(*table->columns.front().column, param.type)) {
                            return std::unexpected(call.callee + ": type mismatch for parameter '" +
                                                   param.name + "': " + *err);
                        }
                        local_columns.insert_or_assign(param.name, *table->columns.front().column);
                        break;
                    }
                    return std::unexpected("Column argument must be a column or table");
                }
                return std::unexpected(value.error());
        }
    }

    std::optional<ResourceCallValue> last_value;
    for (const auto& stmt : fn.body) {
        // In a resource function each body statement goes through the frame's
        // coordinator first, as a top-level statement does in execute_statements.
        std::optional<HoistedResourceCalls> hoisted;
        std::optional<ResourceShadowing> shadowing;
        if (frame_calls.has_value()) {
            const auto* let = std::get_if<parser::LetStmt>(&stmt);
            const bool tuple_let = std::holds_alternative<parser::TupleLetStmt>(stmt);
            parser::Expr* value = std::visit(
                [](const auto& s) -> parser::Expr* {
                    using T = std::decay_t<decltype(s)>;
                    if constexpr (std::is_same_v<T, parser::ExprStmt>) {
                        return s.expr.get();
                    } else {
                        return s.value.get();
                    }
                },
                stmt);
            hoisted.emplace(&local_tables, &local_scalars, &local_columns);
            shadowing.emplace(frame.resources, local_tables, local_lazy_tables, local_scalars,
                              local_columns, let != nullptr ? let->name : "");
            auto handled = frame_calls->run_statement(*value, let, tuple_let, *hoisted);
            if (!handled) {
                return std::unexpected(std::move(handled.error()));
            }
            if (handled->done) {
                if (handled->value.has_value()) {
                    last_value = std::move(*handled->value);
                }
                continue;
            }
        }
        if (std::holds_alternative<parser::LetStmt>(stmt)) {
            const auto& let_stmt = std::get<parser::LetStmt>(stmt);
            const bool type_is_scalar =
                let_stmt.type.has_value() && let_stmt.type->kind == parser::Type::Kind::Scalar;
            const bool type_is_table = let_stmt.type.has_value() &&
                                       (let_stmt.type->kind == parser::Type::Kind::DataFrame ||
                                        let_stmt.type->kind == parser::Type::Kind::TimeFrame);
            if (type_is_scalar) {
                // `let x: Int64 = NULL;`: the annotation types the NULL.
                auto value =
                    eval_scalar_for(*let_stmt.value, *let_stmt.type, local_tables,
                                    local_lazy_tables, local_scalars, local_columns, local_models,
                                    functions, local_compile_time_lists, extern_decls, externs);
                if (!value) {
                    return std::unexpected(value.error());
                }
                const auto* st = std::get_if<parser::ScalarType>(&let_stmt.type->arg);
                if (st != nullptr) {
                    try_widen_int_to_float(value.value(), *st);
                }
                if (st != nullptr && !scalar_type_matches(value.value(), *st)) {
                    return std::unexpected("type error: '" + let_stmt.name + "' declared as " +
                                           std::string(scalar_type_name(*st)) + " but value is " +
                                           std::string(scalar_value_type_name(value.value())));
                }
                local_scalars.insert_or_assign(let_stmt.name, std::move(value.value()));
                local_compile_time_lists.erase(let_stmt.name);
                local_models.erase(let_stmt.name);
            } else if (type_is_table) {
                runtime::ModelResult model_value;
                const KeepPoisonOf keep_poison(*let_stmt.value);
                auto value =
                    eval_table_expr(*let_stmt.value, local_tables, local_lazy_tables, local_scalars,
                                    local_columns, local_models, functions,
                                    local_compile_time_lists, extern_decls, externs, &model_value);
                if (!value) {
                    return std::unexpected(value.error());
                }
                if (auto err = validate_table_type(value.value(), *let_stmt.type)) {
                    return std::unexpected("type error: '" + let_stmt.name + "': " + *err);
                }
                auto table_value = narrow_to_declared(std::move(value.value()), *let_stmt.type);
                auto compile_time_list = extract_compile_time_string_list(table_value);
                auto stated = stated_let_schema(
                    *let_stmt.value, let_stmt.type, local_tables, local_lazy_tables, local_scalars,
                    local_columns, local_models, functions, local_compile_time_lists, extern_decls);
                bind_table_let(let_stmt.name, std::move(table_value), local_tables,
                               local_lazy_tables, std::move(stated));
                if (compile_time_list.has_value()) {
                    local_compile_time_lists.insert_or_assign(let_stmt.name,
                                                              std::move(*compile_time_list));
                } else {
                    local_compile_time_lists.erase(let_stmt.name);
                }
                if (has_model_result(model_value)) {
                    local_models.insert_or_assign(let_stmt.name, std::move(model_value));
                } else {
                    local_models.erase(let_stmt.name);
                }
            } else if (let_stmt.type.has_value() &&
                       let_stmt.type->kind == parser::Type::Kind::Series) {
                std::expected<EvalValue, std::string> value = std::unexpected("");
                if (const auto* array =
                        std::get_if<parser::ArrayLiteralExpr>(&let_stmt.value->node)) {
                    const auto* st = std::get_if<parser::ScalarType>(&let_stmt.type->arg);
                    auto series = eval_series_literal(
                        *array, st != nullptr ? std::optional{*st} : std::nullopt);
                    if (!series) {
                        return std::unexpected(series.error());
                    }
                    if (series->validity.has_value()) {
                        return std::unexpected(std::string{kNullSeriesBindingError});
                    }
                    value = EvalValue{std::move(series->column)};
                } else {
                    value = eval_expr_value(*let_stmt.value, local_tables, local_lazy_tables,
                                            local_scalars, local_columns, local_models, functions,
                                            local_compile_time_lists, extern_decls, externs);
                }
                if (!value) {
                    return std::unexpected(value.error());
                }
                if (auto* col = std::get_if<runtime::ColumnValue>(&value.value())) {
                    if (auto err = validate_column_type(*col, *let_stmt.type)) {
                        return std::unexpected("type error: '" + let_stmt.name + "': " + *err);
                    }
                    local_columns.insert_or_assign(let_stmt.name, std::move(*col));
                } else if (auto* table = std::get_if<runtime::Table>(&value.value())) {
                    if (table->columns.size() != 1) {
                        return std::unexpected("Series binding must have exactly one column");
                    }
                    if (auto err =
                            validate_column_type(*table->columns.front().column, *let_stmt.type)) {
                        return std::unexpected("type error: '" + let_stmt.name + "': " + *err);
                    }
                    local_columns.insert_or_assign(let_stmt.name, *table->columns.front().column);
                } else {
                    return std::unexpected("Series binding must be a Series or DataFrame");
                }
                local_compile_time_lists.erase(let_stmt.name);
                local_models.erase(let_stmt.name);
            } else {
                runtime::ModelResult model_value;
                const KeepPoisonOf keep_poison(*let_stmt.value);
                auto value =
                    eval_expr_value(*let_stmt.value, local_tables, local_lazy_tables, local_scalars,
                                    local_columns, local_models, functions,
                                    local_compile_time_lists, extern_decls, externs, &model_value);
                if (!value) {
                    return std::unexpected(value.error());
                }
                if (auto* scalar = std::get_if<runtime::ScalarValue>(&value.value())) {
                    local_scalars.insert_or_assign(let_stmt.name, std::move(*scalar));
                    local_compile_time_lists.erase(let_stmt.name);
                    local_models.erase(let_stmt.name);
                } else if (auto* col = std::get_if<runtime::ColumnValue>(&value.value())) {
                    local_columns.insert_or_assign(let_stmt.name, std::move(*col));
                    if (auto string_list = extract_compile_time_string_list(*let_stmt.value);
                        string_list.has_value()) {
                        local_compile_time_lists.insert_or_assign(let_stmt.name,
                                                                  std::move(*string_list));
                    } else {
                        local_compile_time_lists.erase(let_stmt.name);
                    }
                    local_models.erase(let_stmt.name);
                } else {
                    auto table_value = std::get<runtime::Table>(std::move(value.value()));
                    auto compile_time_list = extract_compile_time_string_list(table_value);
                    auto stated = stated_let_schema(*let_stmt.value, let_stmt.type, local_tables,
                                                    local_lazy_tables, local_scalars, local_columns,
                                                    local_models, functions,
                                                    local_compile_time_lists, extern_decls);
                    bind_table_let(let_stmt.name, std::move(table_value), local_tables,
                                   local_lazy_tables, std::move(stated));
                    if (compile_time_list.has_value()) {
                        local_compile_time_lists.insert_or_assign(let_stmt.name,
                                                                  std::move(*compile_time_list));
                    } else {
                        local_compile_time_lists.erase(let_stmt.name);
                    }
                    if (has_model_result(model_value)) {
                        local_models.insert_or_assign(let_stmt.name, std::move(model_value));
                    } else {
                        local_models.erase(let_stmt.name);
                    }
                }
            }
            continue;
        }
        if (std::holds_alternative<parser::TupleLetStmt>(stmt)) {
            const auto& tlet = std::get<parser::TupleLetStmt>(stmt);
            auto value = eval_expr_value(*tlet.value, local_tables, local_lazy_tables,
                                         local_scalars, local_columns, local_models, functions,
                                         local_compile_time_lists, extern_decls, externs);
            if (!value) {
                return std::unexpected(value.error());
            }
            auto* table = std::get_if<runtime::Table>(&value.value());
            if (table == nullptr) {
                return std::unexpected("tuple binding requires a DataFrame on the right-hand side");
            }
            if (table->columns.size() != tlet.names.size()) {
                return std::unexpected(
                    ibex::formatting::format("tuple binding expects {} column(s), got {}",
                                             tlet.names.size(), table->columns.size()));
            }
            for (std::size_t i = 0; i < tlet.names.size(); ++i) {
                local_columns.insert_or_assign(tlet.names[i], *table->columns[i].column);
                local_compile_time_lists.erase(tlet.names[i]);
            }
            continue;
        }
        const auto& expr_stmt = std::get<parser::ExprStmt>(stmt);
        // A returned bare NULL is of the declared return type.
        if (const auto* st = std::get_if<parser::ScalarType>(&fn.return_type.arg);
            fn.return_type.kind == parser::Type::Kind::Scalar && st != nullptr &&
            is_null_literal_expr(*expr_stmt.expr)) {
            last_value = ResourceCallValue{
                EvalValue{runtime::ScalarValue{null_of_scalar_type(*st, fn.return_type.decimal)}}};
            continue;
        }
        auto value = eval_expr_value(*expr_stmt.expr, local_tables, local_lazy_tables,
                                     local_scalars, local_columns, local_models, functions,
                                     local_compile_time_lists, extern_decls, externs);
        if (!value) {
            return std::unexpected(value.error());
        }
        last_value = ResourceCallValue{std::move(value.value())};
    }

    if (!last_value.has_value()) {
        return std::unexpected("function has no return expression");
    }
    if (fn.return_type.kind == parser::Type::Kind::Resource) {
        auto* resource = std::get_if<runtime::ResourcePtr>(&*last_value);
        if (resource == nullptr) {
            return std::unexpected(call.callee + ": return type mismatch (expected " +
                                   fn.return_type.resource + ")");
        }
        if ((*resource)->type_name() != fn.return_type.resource) {
            return std::unexpected(ibex::formatting::format(
                "{}: return type mismatch: expected {} but got {}", call.callee,
                fn.return_type.resource, (*resource)->type_name()));
        }
        // The result shares ownership before the frame releases its bindings.
        return ResourceCallValue{std::move(*resource)};
    }
    if (std::holds_alternative<runtime::ResourcePtr>(*last_value)) {
        return std::unexpected(call.callee + ": return type mismatch: the function returns a " +
                               "resource, but its declared type is " +
                               type_to_string(fn.return_type));
    }
    auto result = std::get<EvalValue>(std::move(*last_value));

    if (fn.return_type.kind == parser::Type::Kind::Scalar) {
        if (!std::holds_alternative<runtime::ScalarValue>(result)) {
            return std::unexpected(call.callee + ": return type mismatch (expected scalar)");
        }
        return EvalValue{std::get<runtime::ScalarValue>(std::move(result))};
    }
    if (fn.return_type.kind == parser::Type::Kind::DataFrame ||
        fn.return_type.kind == parser::Type::Kind::TimeFrame) {
        if (!std::holds_alternative<runtime::Table>(result)) {
            return std::unexpected(call.callee + ": return type mismatch (expected table)");
        }
        auto table = std::get<runtime::Table>(std::move(result));
        if (auto err = validate_table_type(table, fn.return_type)) {
            return std::unexpected(call.callee + ": return type mismatch: " + *err);
        }
        return EvalValue{narrow_to_declared(std::move(table), fn.return_type)};
    }

    if (fn.return_type.kind == parser::Type::Kind::Series) {
        if (auto* col = std::get_if<runtime::ColumnValue>(&result)) {
            if (auto err = validate_column_type(*col, fn.return_type)) {
                return std::unexpected(call.callee + ": return type mismatch: " + *err);
            }
            return EvalValue{std::move(*col)};
        }
        if (auto* table = std::get_if<runtime::Table>(&result)) {
            if (table->columns.size() != 1) {
                return std::unexpected("Column return must have exactly one column");
            }
            if (auto err = validate_column_type(*table->columns.front().column, fn.return_type)) {
                return std::unexpected(call.callee + ": return type mismatch: " + *err);
            }
            return EvalValue{*table->columns.front().column};
        }
        return std::unexpected(call.callee + ": return type mismatch (expected column)");
    }

    return std::unexpected("unsupported return type");
}

/// What a name resolution in the REPL can see: the user functions and extern
/// declarations registered so far, whatever plugins registered, and `pending`
/// (declarations of the batch being run that are not registered yet).
auto repl_declared_names(const FunctionRegistry& functions, const ExternDeclRegistry& extern_decls,
                         const runtime::ExternRegistry& externs,
                         const robin_hood::unordered_set<std::string>& pending)
    -> parser::DeclaredNames {
    return parser::DeclaredNames{
        .contains =
            [&](std::string_view name) {
                const std::string key(name);
                return functions.contains(key) || extern_decls.contains(key) ||
                       pending.contains(key) || externs.contains(key);
            },
        .list =
            [&] {
                std::vector<std::string> names;
                names.reserve(functions.size() + extern_decls.size() + pending.size());
                for (const auto& [name, _] : functions) {
                    names.push_back(name);
                }
                for (const auto& [name, _] : extern_decls) {
                    names.push_back(name);
                }
                names.insert(names.end(), pending.begin(), pending.end());
                return names;
            },
    };
}

/// Resolve the names in one expression the REPL evaluates outside a statement
/// batch (`:explain`, `:peek`), with the session's `using` declarations.
auto resolve_repl_expression(parser::Expr& expr, const parser::UsingScope& usings,
                             const FunctionRegistry& functions,
                             const ExternDeclRegistry& extern_decls,
                             const runtime::ExternRegistry& externs)
    -> std::expected<void, std::string> {
    const robin_hood::unordered_set<std::string> none;
    return parser::resolve_names(expr, {}, usings,
                                 repl_declared_names(functions, extern_decls, externs, none));
}

auto execute_statements(std::vector<parser::Stmt>& statements, runtime::TableRegistry& tables,
                        LazyTableRegistry& lazy_tables, runtime::ScalarRegistry& scalars,
                        ColumnRegistry& columns, ModelRegistry& models, FunctionRegistry& functions,
                        CompileTimeListRegistry& compile_time_lists,
                        ExternDeclRegistry& extern_decls, runtime::ExternRegistry& externs,
                        ResourceRegistry& resources,
                        const std::vector<std::string>& plugin_search_paths,
                        robin_hood::unordered_set<std::string>& loaded_plugins,
                        const std::vector<std::string>& import_search_paths = {},
                        const std::vector<std::vector<std::string>>* print_comment_groups = nullptr,
                        const std::vector<std::vector<std::string>>* doc_comment_groups = nullptr,
                        FunctionSourceRegistry* function_sources = nullptr,
                        DeclarationDocRegistry* declaration_docs = nullptr,
                        ImportRegistry* imports = nullptr, std::string_view source_text = {},
                        parser::UsingScope* usings = nullptr) -> bool {
    // A `using` applies to the end of its source: the caller passes the
    // session's scope for an interactive REPL, and each script, `:load`ed file
    // and imported library starts its own.
    parser::UsingScope local_usings;
    parser::UsingScope& using_scope = usings != nullptr ? *usings : local_usings;
    // Names this batch declares, visible to resolution before the main loop
    // registers them (a function may call an extern declared after it).
    robin_hood::unordered_set<std::string> batch_names;
    for (const auto& stmt : statements) {
        if (const auto* decl = std::get_if<parser::ExternDecl>(&stmt)) {
            batch_names.insert(decl->name);
        }
    }
    const auto declared = repl_declared_names(functions, extern_decls, externs, batch_names);
    // The name of the `fn` declared at each position, which the pre-pass moves
    // into the registry; its body is resolved when the main loop reaches it.
    std::vector<std::string> fn_names(statements.size());

    // Pre-pass: register every top-level `fn` declaration in this batch so that
    // function bodies can reference functions declared later in the same script
    // or REPL submission. We move the decls into the registry; the main loop
    // below treats FunctionDecl as a no-op since the pre-pass owns it.
    for (std::size_t stmt_index = 0; stmt_index < statements.size(); ++stmt_index) {
        auto& stmt = statements[stmt_index];
        if (std::holds_alternative<parser::FunctionDecl>(stmt)) {
            auto fn = std::get<parser::FunctionDecl>(std::move(stmt));
            // A qualified name has one declaration (no overloads): declaring it
            // again is only allowed with the same signature, which is what
            // importing a library twice does.
            if (parser::is_qualified(fn.name)) {
                if (const auto it = functions.find(fn.name);
                    it != functions.end() &&
                    function_signature(it->second) != function_signature(fn)) {
                    ibex::formatting::print(
                        "error: '{}' is already declared with a different signature\n", fn.name);
                    return false;
                }
            }
            fn_names[stmt_index] = fn.name;
            if (function_sources != nullptr) {
                auto source = source_for_lines(source_text, fn.start_line, fn.end_line);
                if (!source.empty()) {
                    function_sources->insert_or_assign(fn.name, std::move(source));
                }
            }
            if (declaration_docs != nullptr && doc_comment_groups != nullptr &&
                stmt_index < doc_comment_groups->size()) {
                auto doc = doc_from_comment_group((*doc_comment_groups)[stmt_index]);
                if (!doc.empty()) {
                    declaration_docs->insert_or_assign(fn.name, std::move(doc));
                }
            }
            functions.insert_or_assign(fn.name, std::move(fn));
        }
    }
    // Between statements, and once the batch ends however it ends: release
    // plan aliases nothing reads and the sources' decoded columns.
    // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions)
    struct EndOfBatch {
        runtime::TableRegistry* tables;
        LazyTableRegistry* lazy_tables;
        ~EndOfBatch() { end_statement(*tables, *lazy_tables); }
    } const end_of_batch{.tables = &tables, .lazy_tables = &lazy_tables};
    // Never carry a binding's validation cache across batches.
    runtime::LazyTablePtr newly_bound;
    for (std::size_t stmt_index = 0; stmt_index < statements.size(); ++stmt_index) {
        auto& stmt = statements[stmt_index];
        end_statement(tables, lazy_tables, std::exchange(newly_bound, {}));
        // Statement-level interruption boundary: a Ctrl+C during a multi
        // statement batch (:load, script) stops before the next statement.
        if (runtime::interrupt_requested()) {
            ibex::formatting::print("error: interrupted\n");
            return false;
        }
        // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions)
        struct ArmChunkSink {
            bool armed = false;
            ~ArmChunkSink() {
                if (armed) {
                    result_chunk_sink().target = nullptr;
                }
            }
        } arm_chunk_sink;
        if (auto& sink = result_chunk_sink(); sink.sink != nullptr && sink.batch == &statements &&
                                              stmt_index + 1 == statements.size()) {
            if (const auto* expr_stmt = std::get_if<parser::ExprStmt>(&stmt)) {
                // Parentheses evaluate the expression inside them.
                const parser::Expr* target = expr_stmt->expr.get();
                while (const auto* group = std::get_if<parser::GroupExpr>(&target->node)) {
                    target = group->expr.get();
                }
                sink.target = target;
                arm_chunk_sink.armed = true;
            }
        }
        if (print_comment_groups != nullptr && stmt_index < print_comment_groups->size()) {
            print_comment_group((*print_comment_groups)[stmt_index]);
        }
        if (const auto* using_decl = std::get_if<parser::UsingDecl>(&stmt)) {
            if (auto applied = parser::apply_using(using_decl->target, using_scope, declared);
                !applied) {
                ibex::formatting::print("error: {}\n", applied.error());
                return false;
            }
            continue;
        }
        if (std::holds_alternative<parser::FunctionDecl>(stmt)) {
            // Registered by the pre-pass; its body sees the `using`s in effect here.
            if (const auto it = functions.find(fn_names[stmt_index]); it != functions.end()) {
                if (auto resolved = parser::resolve_names(it->second, using_scope, declared);
                    !resolved) {
                    ibex::formatting::print("error: {}\n", resolved.error());
                    return false;
                }
            }
            continue;
        }
        if (!std::holds_alternative<parser::ImportDecl>(stmt)) {
            if (auto resolved = parser::resolve_names(stmt, using_scope, declared); !resolved) {
                ibex::formatting::print("error: {}\n", resolved.error());
                return false;
            }
        }
        if (std::holds_alternative<parser::ExternDecl>(stmt)) {
            auto decl = std::get<parser::ExternDecl>(std::move(stmt));
            auto decl_name = decl.name;
            if (parser::is_qualified(decl_name)) {
                if (const auto it = extern_decls.find(decl_name);
                    it != extern_decls.end() &&
                    extern_signature(it->second) != extern_signature(decl)) {
                    ibex::formatting::print(
                        "error: '{}' is already declared with a different signature\n", decl_name);
                    return false;
                }
            }
            if (declaration_docs != nullptr && doc_comment_groups != nullptr &&
                stmt_index < doc_comment_groups->size()) {
                auto doc = doc_from_comment_group((*doc_comment_groups)[stmt_index]);
                if (!doc.empty()) {
                    declaration_docs->insert_or_assign(decl_name, std::move(doc));
                }
            }
            extern_decls.insert_or_assign(decl_name, std::move(decl));
            const auto& stored_decl = extern_decls.at(decl_name);
            if (!stored_decl.source_path.empty()) {
                auto stem = plugin_stem(stored_decl.source_path);
                auto result = try_load_plugin(stem, plugin_search_paths, loaded_plugins, externs);
                if (result.status == PluginLoadStatus::NotFound) {
#ifdef _WIN32
                    ibex::formatting::print(
                        "warning: could not find plugin '{}.dll' in search path\n", stem);
#else
                    ibex::formatting::print(
                        "warning: could not find plugin '{}.so' in search path\n", stem);
#endif
                } else if (result.status == PluginLoadStatus::LoadError) {
                    ibex::formatting::print("warning: {}\n", result.message);
                }
            }
            continue;
        }
        if (const auto* type_decl = std::get_if<parser::ExternTypeDecl>(&stmt)) {
            // The plugin that provides the type is loaded as for an `extern
            // fn`; the name itself only matters to `extern fn` signatures.
            if (!type_decl->source_path.empty()) {
                auto result = try_load_plugin(plugin_stem(type_decl->source_path),
                                              plugin_search_paths, loaded_plugins, externs);
                if (result.status == PluginLoadStatus::LoadError) {
                    ibex::formatting::print("warning: {}\n", result.message);
                }
            }
            continue;
        }
        if (std::holds_alternative<parser::ImportDecl>(stmt)) {
            const auto& imp = std::get<parser::ImportDecl>(stmt);
            auto plugin_result =
                try_load_plugin(imp.name, plugin_search_paths, loaded_plugins, externs);
            if (plugin_result.status == PluginLoadStatus::LoadError) {
                ibex::formatting::print("warning: {}\n", plugin_result.message);
            }
            // Prefer explicit import_search_paths; fall back to plugin_search_paths so
            // that .ibex stubs can live alongside their .so files in the same directory.
            const auto& primary_paths =
                import_search_paths.empty() ? plugin_search_paths : import_search_paths;
            auto source = find_library_source(imp.name, primary_paths);
            // If not found in primary, also check plugin_search_paths when import_search_paths
            // were explicitly provided.
            if (!source.has_value() && !import_search_paths.empty()) {
                source = find_library_source(imp.name, plugin_search_paths);
            }
            if (!source.has_value()) {
                ibex::formatting::print(
                    "error: import '{}': could not find '{}.ibex' in search path\n", imp.name,
                    imp.name);
                return false;
            }
            if (imports != nullptr) {
                imports->insert(imp.name);
            }
            auto parsed = parser::parse(*source);
            if (!parsed) {
                ibex::formatting::print("error: import '{}': {}\n", imp.name,
                                        parsed.error().format());
                return false;
            }
            const auto import_comments = collect_script_comment_lines(*source);
            const auto import_doc_groups =
                build_statement_comment_groups(parsed->statements, import_comments);
            // Recursively execute the imported file's statements (which will typically
            // only contain extern fn and fn declarations).
            if (!execute_statements(parsed->statements, tables, lazy_tables, scalars, columns,
                                    models, functions, compile_time_lists, extern_decls, externs,
                                    resources, plugin_search_paths, loaded_plugins,
                                    import_search_paths, nullptr, &import_doc_groups,
                                    function_sources, declaration_docs, imports, *source)) {
                return false;
            }
            continue;
        }

        // Resource functions run here, before anything else sees the
        // statement: a direct call is the whole statement, and a call in a
        // table operand is replaced by its materialized result for the rest of
        // the statement (restored when `hoisted` goes out of scope).
        HoistedResourceCalls hoisted(&tables, &scalars, &columns);
        const auto* let_stmt_ptr = std::get_if<parser::LetStmt>(&stmt);
        const auto* tuple_let_ptr = std::get_if<parser::TupleLetStmt>(&stmt);
        const auto* expr_stmt_ptr = std::get_if<parser::ExprStmt>(&stmt);
        parser::Expr* statement_value = let_stmt_ptr != nullptr    ? let_stmt_ptr->value.get()
                                        : tuple_let_ptr != nullptr ? tuple_let_ptr->value.get()
                                        : expr_stmt_ptr != nullptr ? expr_stmt_ptr->expr.get()
                                                                   : nullptr;
        const ResourceShadowing shadowing(resources, tables, lazy_tables, scalars, columns,
                                          let_stmt_ptr != nullptr ? let_stmt_ptr->name : "");
        if (statement_value != nullptr) {
            ResourceCalls resource_calls(resources, tables, lazy_tables, scalars, columns, models,
                                         functions, compile_time_lists, extern_decls, externs);
            auto handled = resource_calls.run_statement(*statement_value, let_stmt_ptr,
                                                        tuple_let_ptr != nullptr, hoisted);
            if (!handled) {
                ibex::formatting::print("error: {}\n", handled.error());
                return false;
            }
            if (handled->done) {
                if (handled->value.has_value()) {
                    if (const auto* resource =
                            std::get_if<runtime::ResourcePtr>(&*handled->value)) {
                        ibex::formatting::print("<{}>\n", (*resource)->type_name());
                    } else {
                        render_eval_value(std::get<EvalValue>(std::move(*handled->value)));
                    }
                }
                continue;
            }
        }

        if (std::holds_alternative<parser::LetStmt>(stmt)) {
            const auto& let_stmt = std::get<parser::LetStmt>(stmt);
            if (!let_stmt.type.has_value()) {
                auto lazy = try_bind_lazy_source(*let_stmt.value, tables, lazy_tables, scalars,
                                                 columns, models, functions, compile_time_lists,
                                                 extern_decls, externs);
                if (!lazy) {
                    lazy = try_bind_ascribed_lazy_source(*let_stmt.value, tables, lazy_tables,
                                                         scalars, columns, models, functions,
                                                         compile_time_lists, extern_decls, externs);
                }
                if (lazy) {
                    if (!*lazy) {
                        ibex::formatting::print("error: {}\n", lazy->error());
                        return false;
                    }
                    auto stated = stated_let_schema(*let_stmt.value, let_stmt.type, tables,
                                                    lazy_tables, scalars, columns, models,
                                                    functions, compile_time_lists, extern_decls);
                    lazy_tables.erase(let_stmt.name);
                    newly_bound = std::move(lazy->value());
                    lazy_tables.insert_or_assign(let_stmt.name, newly_bound);
                    if (stated != nullptr) {
                        lazy_tables.declared.insert_or_assign(let_stmt.name, std::move(stated));
                    }
                    // A name lives in exactly one registry, so drop any binding
                    // this one shadows.
                    tables.erase(let_stmt.name);
                    scalars.erase(let_stmt.name);
                    columns.erase(let_stmt.name);
                    models.erase(let_stmt.name);
                    compile_time_lists.erase(let_stmt.name);
                    continue;
                }
                // A table expression binds its plan; it runs where it is read.
                if (auto planned = try_bind_plan_let(
                        let_stmt, tables, lazy_tables, scalars, columns, models, functions,
                        compile_time_lists, extern_decls, externs,
                        parser::table_reference_count(
                            std::span<const parser::Stmt>(statements).subspan(stmt_index + 1),
                            let_stmt.name))) {
                    if (!*planned) {
                        ibex::formatting::print("error: {}\n", planned->error());
                        return false;
                    }
                    continue;
                }
            }
            if (let_stmt.type.has_value()) {
                const bool expect_scalar = let_stmt.type->kind == parser::Type::Kind::Scalar;
                const bool expect_table = let_stmt.type->kind == parser::Type::Kind::DataFrame ||
                                          let_stmt.type->kind == parser::Type::Kind::TimeFrame;
                const bool expect_column = let_stmt.type->kind == parser::Type::Kind::Series;
                if (expect_scalar) {
                    // `let x: Int64 = NULL;`: the annotation types the NULL.
                    auto value = eval_scalar_for(*let_stmt.value, *let_stmt.type, tables,
                                                 lazy_tables, scalars, columns, models, functions,
                                                 compile_time_lists, extern_decls, externs);
                    if (!value) {
                        ibex::formatting::print("error: {}\n", value.error());
                        return false;
                    }
                    const auto* st = std::get_if<parser::ScalarType>(&let_stmt.type->arg);
                    if (st != nullptr) {
                        try_widen_int_to_float(value.value(), *st);
                    }
                    if (st != nullptr && !scalar_type_matches(value.value(), *st)) {
                        ibex::formatting::print("error: '{}' declared as {} but value is {}\n",
                                                let_stmt.name, scalar_type_name(*st),
                                                scalar_value_type_name(value.value()));
                        return false;
                    }
                    lazy_tables.erase(let_stmt.name);
                    scalars.insert_or_assign(let_stmt.name, std::move(value.value()));
                    compile_time_lists.erase(let_stmt.name);
                    models.erase(let_stmt.name);
                    continue;
                }
                if (expect_table) {
                    // Check names and types before decoding any column for nulls.
                    if (auto lazy = try_bind_lazy_source(
                            *let_stmt.value, tables, lazy_tables, scalars, columns, models,
                            functions, compile_time_lists, extern_decls, externs)) {
                        if (!*lazy) {
                            ibex::formatting::print("error: {}\n", lazy->error());
                            return false;
                        }
                        if (auto err =
                                validate_table_type(lazy->value()->schema(), *let_stmt.type)) {
                            ibex::formatting::print("error: '{}': {}\n", let_stmt.name, *err);
                            return false;
                        }
                        if (auto err = validate_lazy_non_null(*lazy->value(), *let_stmt.type)) {
                            ibex::formatting::print("error: '{}': {}\n", let_stmt.name, *err);
                            return false;
                        }
                        auto stated = stated_let_schema(
                            *let_stmt.value, let_stmt.type, tables, lazy_tables, scalars, columns,
                            models, functions, compile_time_lists, extern_decls);
                        lazy_tables.erase(let_stmt.name);
                        newly_bound = narrow_to_declared(std::move(lazy->value()), *let_stmt.type);
                        lazy_tables.insert_or_assign(let_stmt.name, newly_bound);
                        if (stated != nullptr) {
                            lazy_tables.declared.insert_or_assign(let_stmt.name, std::move(stated));
                        }
                        tables.erase(let_stmt.name);
                        scalars.erase(let_stmt.name);
                        columns.erase(let_stmt.name);
                        models.erase(let_stmt.name);
                        compile_time_lists.erase(let_stmt.name);
                        continue;
                    }
                    runtime::ModelResult model_value;
                    const KeepPoisonOf keep_poison(*let_stmt.value);
                    auto value = eval_table_expr(*let_stmt.value, tables, lazy_tables, scalars,
                                                 columns, models, functions, compile_time_lists,
                                                 extern_decls, externs, &model_value);
                    if (!value) {
                        ibex::formatting::print("error: {}\n", value.error());
                        return false;
                    }
                    if (auto err = validate_table_type(value.value(), *let_stmt.type)) {
                        ibex::formatting::print("error: '{}': {}\n", let_stmt.name, *err);
                        return false;
                    }
                    auto table_value = narrow_to_declared(std::move(value.value()), *let_stmt.type);
                    auto compile_time_list = extract_compile_time_string_list(table_value);
                    auto stated = stated_let_schema(*let_stmt.value, let_stmt.type, tables,
                                                    lazy_tables, scalars, columns, models,
                                                    functions, compile_time_lists, extern_decls);
                    bind_table_let(let_stmt.name, std::move(table_value), tables, lazy_tables,
                                   std::move(stated));
                    if (compile_time_list.has_value()) {
                        compile_time_lists.insert_or_assign(let_stmt.name,
                                                            std::move(*compile_time_list));
                    } else {
                        compile_time_lists.erase(let_stmt.name);
                    }
                    if (has_model_result(model_value)) {
                        models.insert_or_assign(let_stmt.name, std::move(model_value));
                    } else {
                        models.erase(let_stmt.name);
                    }
                    continue;
                }
                if (expect_column) {
                    std::expected<EvalValue, std::string> value = std::unexpected("");
                    if (const auto* array =
                            std::get_if<parser::ArrayLiteralExpr>(&let_stmt.value->node)) {
                        const auto* st = std::get_if<parser::ScalarType>(&let_stmt.type->arg);
                        auto series = eval_series_literal(
                            *array, st != nullptr ? std::optional{*st} : std::nullopt);
                        if (!series) {
                            ibex::formatting::print("error: {}\n", series.error());
                            return false;
                        }
                        if (series->validity.has_value()) {
                            ibex::formatting::print("error: {}\n", kNullSeriesBindingError);
                            return false;
                        }
                        value = EvalValue{std::move(series->column)};
                    } else {
                        value = eval_expr_value(*let_stmt.value, tables, lazy_tables, scalars,
                                                columns, models, functions, compile_time_lists,
                                                extern_decls, externs);
                    }
                    if (!value) {
                        ibex::formatting::print("error: {}\n", value.error());
                        return false;
                    }
                    if (auto* col = std::get_if<runtime::ColumnValue>(&value.value())) {
                        if (auto err = validate_column_type(*col, *let_stmt.type)) {
                            ibex::formatting::print("error: '{}': {}\n", let_stmt.name, *err);
                            return false;
                        }
                        lazy_tables.erase(let_stmt.name);
                        columns.insert_or_assign(let_stmt.name, std::move(*col));
                        compile_time_lists.erase(let_stmt.name);
                        models.erase(let_stmt.name);
                        continue;
                    }
                    if (auto* table = std::get_if<runtime::Table>(&value.value())) {
                        if (table->columns.size() != 1) {
                            ibex::formatting::print(
                                "error: Series return must have exactly one column\n");
                            return false;
                        }
                        if (auto err = validate_column_type(*table->columns.front().column,
                                                            *let_stmt.type)) {
                            ibex::formatting::print("error: '{}': {}\n", let_stmt.name, *err);
                            return false;
                        }
                        lazy_tables.erase(let_stmt.name);
                        columns.insert_or_assign(let_stmt.name, *table->columns.front().column);
                        compile_time_lists.erase(let_stmt.name);
                        models.erase(let_stmt.name);
                        continue;
                    }
                    ibex::formatting::print("error: expected Series return for {}\n",
                                            let_stmt.name);
                    return false;
                }
            }

            runtime::ModelResult model_value;
            const KeepPoisonOf keep_poison(*let_stmt.value);
            auto value =
                eval_expr_value(*let_stmt.value, tables, lazy_tables, scalars, columns, models,
                                functions, compile_time_lists, extern_decls, externs, &model_value);
            if (!value) {
                ibex::formatting::print("error: {}\n", value.error());
                return false;
            }
            if (auto* scalar = std::get_if<runtime::ScalarValue>(&value.value())) {
                lazy_tables.erase(let_stmt.name);
                scalars.insert_or_assign(let_stmt.name, std::move(*scalar));
                compile_time_lists.erase(let_stmt.name);
                models.erase(let_stmt.name);
            } else if (auto* col = std::get_if<runtime::ColumnValue>(&value.value())) {
                lazy_tables.erase(let_stmt.name);
                columns.insert_or_assign(let_stmt.name, std::move(*col));
                if (auto string_list = extract_compile_time_string_list(*let_stmt.value);
                    string_list.has_value()) {
                    compile_time_lists.insert_or_assign(let_stmt.name, std::move(*string_list));
                } else {
                    compile_time_lists.erase(let_stmt.name);
                }
                models.erase(let_stmt.name);
            } else {
                auto table_value = std::get<runtime::Table>(std::move(value.value()));
                auto compile_time_list = extract_compile_time_string_list(table_value);
                auto stated =
                    stated_let_schema(*let_stmt.value, let_stmt.type, tables, lazy_tables, scalars,
                                      columns, models, functions, compile_time_lists, extern_decls);
                bind_table_let(let_stmt.name, std::move(table_value), tables, lazy_tables,
                               std::move(stated));
                if (compile_time_list.has_value()) {
                    compile_time_lists.insert_or_assign(let_stmt.name,
                                                        std::move(*compile_time_list));
                } else {
                    compile_time_lists.erase(let_stmt.name);
                }
                if (has_model_result(model_value)) {
                    models.insert_or_assign(let_stmt.name, std::move(model_value));
                } else {
                    models.erase(let_stmt.name);
                }
            }
            continue;
        }
        if (std::holds_alternative<parser::TupleLetStmt>(stmt)) {
            const auto& tlet = std::get<parser::TupleLetStmt>(stmt);
            auto value = eval_expr_value(*tlet.value, tables, lazy_tables, scalars, columns, models,
                                         functions, compile_time_lists, extern_decls, externs);
            if (!value) {
                ibex::formatting::print("error: {}\n", value.error());
                return false;
            }
            auto* table = std::get_if<runtime::Table>(&value.value());
            if (table == nullptr) {
                ibex::formatting::print(
                    "error: tuple binding requires a DataFrame on the right-hand side\n");
                return false;
            }
            if (table->columns.size() != tlet.names.size()) {
                ibex::formatting::print("error: tuple binding expects {} column(s), got {}\n",
                                        tlet.names.size(), table->columns.size());
                return false;
            }
            for (std::size_t i = 0; i < tlet.names.size(); ++i) {
                columns.insert_or_assign(tlet.names[i], *table->columns[i].column);
                compile_time_lists.erase(tlet.names[i]);
            }
            continue;
        }
        if (std::holds_alternative<parser::ExprStmt>(stmt)) {
            const auto& expr_stmt = std::get<parser::ExprStmt>(stmt);
            auto value =
                eval_expr_value(*expr_stmt.expr, tables, lazy_tables, scalars, columns, models,
                                functions, compile_time_lists, extern_decls, externs);
            if (!value) {
                ibex::formatting::print("error: {}\n", value.error());
                return false;
            }
            // A top-level `print(...)` already rendered its argument; rendering
            // the passed-through return value here too would print it twice.
            const auto* expression = expr_stmt.expr.get();
            while (const auto* group = std::get_if<parser::GroupExpr>(&expression->node)) {
                expression = group->expr.get();
            }
            const auto* call = std::get_if<parser::CallExpr>(&expression->node);
            const bool already_printed = call != nullptr && call->callee == "print";
            if (!already_printed) {
                const auto* function = call != nullptr && !functions.contains(call->callee)
                                           ? externs.find(call->callee)
                                           : nullptr;
                render_eval_value(*value, false,
                                  function != nullptr && function->chunk_consumer_func);
            }
        }
    }
    return true;
}

auto literal_args(const std::vector<ir::Expr>& exprs, const runtime::ScalarRegistry& scalars,
                  const runtime::ExternRegistry& externs)
    -> std::expected<runtime::ExternArgs, std::string> {
    auto args = runtime::evaluate_extern_args(exprs, &scalars, &externs);
    if (!args.has_value()) {
        return std::unexpected("whole-script extern argument: " + args.error());
    }
    return args;
}

auto plan_calls_any_extern(const ir::Node& node, const std::set<std::string>& callees) -> bool {
    if (node.kind() == ir::NodeKind::ExternCall &&
        callees.contains(ir::node_cast<ir::ExternCallNode>(node).callee())) {
        return true;
    }
    if (node.kind() == ir::NodeKind::Program) {
        const auto& program = ir::node_cast<ir::ProgramNode>(node);
        for (const auto& preamble : program.preamble()) {
            if (preamble != nullptr && plan_calls_any_extern(*preamble, callees)) {
                return true;
            }
        }
        if (plan_calls_any_extern(program.main_node(), callees)) {
            return true;
        }
    }
    return std::ranges::any_of(node.children(), [&callees](const auto& child) {
        return child != nullptr && plan_calls_any_extern(*child, callees);
    });
}

/// The sources that `plan` scans more than once, where the filter of every scan
/// keeps only some parts of the source (`runtime::SourceParts`), and all scans
/// together read no more rows than the source has.
[[nodiscard]] auto sources_read_in_parts(const ir::Node& plan, const LazyTableRegistry& sources,
                                         const runtime::ScalarRegistry& scalars)
    -> std::set<std::string> {
    struct Scans {
        std::size_t count = 0;
        std::size_t rows = 0;
        bool all_in_parts = true;
    };
    std::map<std::string, Scans> by_source;
    for (const auto& scan : ir::scan_predicates_by_occurrence(plan)) {
        const auto source = sources.find(scan.source);
        if (source == sources.end()) {
            continue;
        }
        auto& scans = by_source[scan.source];
        ++scans.count;
        const auto pruned = source->second->pruned(scan.conjuncts, &scalars);
        scans.all_in_parts = scans.all_in_parts && pruned.has_value();
        scans.rows += pruned.has_value() ? pruned->source->rows() : 0;
    }
    std::set<std::string> out;
    for (const auto& [name, scans] : by_source) {
        if (scans.count > 1 && scans.all_in_parts && scans.rows <= sources.at(name)->rows()) {
            out.insert(name);
        }
    }
    return out;
}

/// Run the whole-script optimizer pipeline over one plan and execute it,
/// returning the materialized result. Called once per shared binding, once per
/// sink input, and once for the result plan by `try_execute_whole_script` --
/// each over a distinct (already name-decomposed) plan. `base_tables` holds the
/// builtins plus every shared binding materialized so far; `lazy_callees` names
/// the extern readers to hoist into Scan nodes.
[[nodiscard]] auto optimize_and_execute_plan(
    ir::NodePtr plan, const runtime::TableRegistry& base_tables,
    const std::set<std::string>& lazy_callees, const runtime::ExternRegistry& externs,
    const runtime::ScalarRegistry& scalars, bool root_order_insensitive,
    const LazyTableRegistry& bound_lazy_sources, const runtime::TableChunkSink* chunk_sink,
    bool keep_poison) -> std::expected<runtime::Table, std::string> {
    auto [rewritten, sources] = ir::hoist_extern_sources(std::move(plan), lazy_callees);
    runtime::TableRegistry tables = base_tables;
    LazyTableRegistry lazy_sources = bound_lazy_sources;
    ir::SourceStats source_stats;
    ir::SourceSchemas& schemas = source_stats.schemas;
    ir::SourceRowCounts& row_counts = source_stats.rows;
    for (const auto& [name, lazy] : lazy_sources) {
        schemas.insert_or_assign(name, lazy_schema_info(*lazy));
        row_counts.insert_or_assign(name, lazy->rows());
        source_stats.distinct.insert_or_assign(name, derive_column_distinct(*lazy));
    }
    // Materialized shared bindings participate in schema-aware rewrites
    // (and cardinality estimates) with their exact schemas and sizes. A
    // materialized table carries no footer stats, so no distinct estimates.
    for (const auto& [name, table] : base_tables) {
        schemas.insert_or_assign(name, table_schema_info(table));
        row_counts.insert_or_assign(name, table.rows());
        if (std::ranges::any_of(table.columns, [](const runtime::ColumnEntry& entry) {
                return entry.validity.poisoned();
            })) {
            source_stats.poisoned.insert(name);
        }
    }
    source_stats.literals_poisoned = runtime::poison_injection().has_value();
    for (const auto& source : sources) {
        const auto* function = externs.find(source.callee);
        auto args = literal_args(source.args, scalars, externs);
        if (function == nullptr || !function->lazy_table_func) {
            return std::unexpected("lazy source unavailable: " + source.callee);
        }
        if (!args.has_value()) {
            return std::unexpected(args.error());
        }
        auto lazy = function->lazy_table_func(*args);
        if (!lazy.has_value()) {
            return std::unexpected(lazy.error());
        }
        if (lazy.value() == nullptr) {
            // Declined for these arguments: read it eagerly and scan the
            // materialized table under the source's name, like any binding.
            if (!function->func) {
                return std::unexpected("lazy source declined and has no eager reader: " +
                                       source.callee);
            }
            auto eager = function->func(*args);
            if (!eager.has_value()) {
                return std::unexpected(eager.error());
            }
            auto* table = std::get_if<runtime::Table>(&eager.value());
            if (table == nullptr) {
                return std::unexpected(source.callee + " did not return a table");
            }
            schemas.insert_or_assign(source.source_name, table_schema_info(*table));
            row_counts.insert_or_assign(source.source_name, table->rows());
            tables.insert_or_assign(source.source_name, std::move(*table));
            continue;
        }
        // Uniqueness is the one thing the planner cannot infer about a base
        // table from its own construction, and without it the `|PK ⋈ FK| <=
        // |FK|` bound in `estimate_cardinality` never applies to a scan —
        // every base source reached the cost model with no unique key at
        // all. Proving it here is what puts a real bound under join
        // ordering rather than an estimate.
        schemas.insert_or_assign(source.source_name, lazy_schema_info(*lazy.value()));
        row_counts.insert_or_assign(source.source_name, lazy.value()->rows());
        source_stats.distinct.insert_or_assign(source.source_name,
                                               derive_column_distinct(*lazy.value()));
        lazy_sources.insert_or_assign(source.source_name, std::move(lazy.value()));
    }
    // Uniqueness is the one thing the planner cannot infer about a base
    // table from its own construction, and without it the `|PK join FK| <=
    // |FK|` bound in `estimate_cardinality` never applies to a scan. It runs
    // as a second pass because resolving a join key back to the source
    // column it came from needs every source's schema already in place.
    {
        const runtime::ExecutionContext proof_exec = command_exec();
        std::set<std::string> lazy_names;
        for (const auto& [name, lazy] : lazy_sources) {
            lazy_names.insert(name);
        }
        // Only an actual deferred-probe key must stay uncached; all other
        // proof reads are reusable execution work.
        //
        // KNOWN GAP: this call runs on the PRE-reorder plan with
        // absorbed={}, while the DeferredScan registration below runs
        // post-reorder with the real absorbed-selectivity map. They can
        // disagree in the unsafe direction -- a small source that only
        // clears the deferred-probe gate once its build side's filter is
        // absorbed is declined here, so `prove_unique_columns` caches its
        // key, and the post-reorder probe then silently loses its fused
        // dynamic-key scan (the cache disables it). Bounded to sources
        // under `prove_unique_columns`'s ~1M-row cap -- PDS-H's real probes
        // (lineitem/orders) are far over it and never proven. Widening that
        // cap, caching probe keys, or sharing a LazyTable across plans
        // widens the gap; `test_ir_required_columns.cpp`'s "the no-absorbed
        // and with-absorbed calls can disagree on a small probe" pins it.
        const auto deferred_probes =
            ir::deferrable_probe_scans(*rewritten, lazy_names, row_counts, schemas);
        for (const auto& [source_name, columns] : ir::plan_join_key_origins(*rewritten, schemas)) {
            const auto lazy = lazy_sources.find(source_name);
            const auto schema = schemas.find(source_name);
            if (lazy == lazy_sources.end() || schema == schemas.end()) {
                continue;
            }
            const auto probe = deferred_probes.find(source_name);
            const std::string* probe_key =
                probe == deferred_probes.end() ? nullptr : &probe->second.key_column;
            for (auto& column :
                 prove_unique_columns(*lazy->second, columns, proof_exec, probe_key)) {
                schema->second.add_unique_key(ir::UniqueKey{std::move(column)});
            }
        }
        // Re-evaluate after the bounded pass: small dimension-key proofs
        // may be the transitive link that makes a larger determinant useful.
        // Spend the wider budget only where assuming that determinant
        // unique would collapse the complete multi-column group key -- and no
        // row cap where the plan reads the source in full anyway: any scan
        // with a pushable filter decodes selectively, so a whole-column proof
        // there would be real extra work.
        //
        // "Filtered" is decided by column NAME, conservatively: a source is
        // filtered if any filter or join predicate anywhere in the plan reads a
        // column it has. Its scans cannot be asked instead: this runs before
        // the ascriptions are checked, and an unchecked ascription hides the
        // filters beneath it (PDS-H q03's `orders` looked unfiltered and paid
        // a 12M-row proof decode). A false "filtered" only keeps the old cap.
        std::set<std::string> predicate_columns;
        collect_predicate_columns(*rewritten, predicate_columns);
        std::set<std::string> filtered_sources;
        for (const auto& [source_name, schema] : schemas) {
            if (!schema.is_known() ||
                std::ranges::any_of(schema.fields(), [&](const ir::SchemaField& field) {
                    return predicate_columns.contains(field.name);
                })) {
                filtered_sources.insert(source_name);
            }
        }
        for (const auto& [source_name, columns] :
             ir::group_key_proof_candidates(*rewritten, schemas)) {
            const auto lazy = lazy_sources.find(source_name);
            const auto schema = schemas.find(source_name);
            if (lazy == lazy_sources.end() || schema == schemas.end()) {
                continue;
            }
            const auto probe = deferred_probes.find(source_name);
            const std::string* probe_key =
                probe == deferred_probes.end() ? nullptr : &probe->second.key_column;
            const bool read_in_full =
                probe_key == nullptr && !filtered_sources.contains(source_name);
            for (auto& column : prove_unique_columns(*lazy->second, columns, proof_exec, probe_key,
                                                     true, read_in_full)) {
                schema->second.add_unique_key(ir::UniqueKey{std::move(column)});
            }
        }
    }

    // Prove what the ascriptions and joins assert before anything is
    // decoded: the assertion is about shape, and `schemas` already holds
    // every source's names and types straight from its footer. Proving them
    // here is also what stops the ascriptions demanding the data they only
    // assert. This is the first point the join keys can be checked at all:
    // at lowering a reader call site had no schema.
    if (auto ok = check_and_fuse_ascriptions(rewritten, schemas); !ok.has_value()) {
        return std::unexpected(ok.error());
    }
    rewritten = equality_joins_as_keys(std::move(rewritten), schemas);
    rewritten = ir::push_filters_into_joins(std::move(rewritten), schemas);
    rewritten = ir::push_semi_joins_down(std::move(rewritten), schemas);
    rewritten = ir::reduce_inner_joins_to_semi(std::move(rewritten), schemas);
    rewritten = ir::reorder_inner_joins_for_aggregates(std::move(rewritten), source_stats);
    if (root_order_insensitive) {
        rewritten =
            ir::reorder_inner_joins_for_order_insensitive_root(std::move(rewritten), source_stats);
    }
    // After the reorder, so it sees which side of each join actually probes,
    // and after hoisting, which is what turns a reader into the Scan this can
    // recognise as replayable. It re-evaluates the probe side to collect keys,
    // so it is costed against `source_stats` and declines without an estimate.
    rewritten = ir::restrict_aggregates_to_probed_keys(std::move(rewritten), source_stats);
    std::set<std::string> lazy_names;
    for (const auto& [name, lazy] : lazy_sources) {
        lazy_names.insert(name);
    }
    // After the reorder, so it sees the join shape that will actually run,
    // and after the uniqueness proofs above, which are its whole premise.
    // Two occurrences of one source in a self-join are kept apart by the
    // scan-node identity carried in `ColumnOrigin`, not by a rewrite.
    rewritten = ir::reduce_functionally_dependent_group_keys(std::move(rewritten), schemas);
    // Schema-aware like the reduction above: a null flag a frontend sorts on
    // is constant once its operand is proved null-free, so drop the key.
    rewritten = ir::drop_constant_null_flag_sort_keys(std::move(rewritten), schemas);
    // The same proof for the null term an `n_unique` lowering adds:
    // `max(Int64(is_null(x)))` per group is 0 once `x` is null-free.
    rewritten = ir::fold_constant_null_flag_aggregates(std::move(rewritten), schemas);
    // Needs no schema or uniqueness proof of its own -- it decides by
    // walking the plan -- but it runs here so it sees the shape the joins
    // and the FD reduction leave behind.
    rewritten = ir::reduce_duplicate_distinct_columns(std::move(rewritten));
    // Join pushdown introduces new filters above each input's projection and
    // column aliases. Normalize those wrappers again so scan planning sees
    // predicates on the source's own columns, before decoding any payload.
    rewritten = ir::canonicalize(std::move(rewritten));
    // One year of a folder of files joined to another: each occurrence becomes a
    // source of its own, with only the parts that its filter keeps.
    const auto read_in_parts = sources_read_in_parts(*rewritten, lazy_sources, scalars);
    auto part_split = ir::isolate_scan_instances(std::move(rewritten), read_in_parts);
    rewritten = std::move(part_split.plan);
    // Give the probe side of a self-referenced source its own name so its
    // decode can be deferred and bounded by the build side while the other
    // occurrence still reads the whole table (TPC-H q18).
    auto probe_split = ir::isolate_deferrable_probe_scans(std::move(rewritten), lazy_names);
    rewritten = std::move(probe_split.plan);
    // The same rename, for a different reason: a source bound once and
    // filtered more than once loses ALL its pushdown, because
    // `scan_predicates` keys on the source name and cannot give two
    // occurrences different rows. Naming them apart lets each keep its own
    // predicate; `decode_demanded_lazy_sources` then decodes the union of
    // their output columns ONCE and gathers each occurrence from it, so the
    // file is still read once.
    //
    // These instances stay EAGER. The split creates deferred-probe and
    // streaming eligibility that the repeated source did not have -- it was
    // ineligible precisely because it occurred twice -- and both of those
    // paths own their own decode, which is how the shared one gets lost.
    auto filter_split = ir::isolate_filtered_scan_instances(std::move(rewritten), lazy_names);
    rewritten = std::move(filter_split.plan);
    std::set<std::string> eager_only;
    for (const auto& [instance, source] : filter_split.instances) {
        eager_only.insert(instance);
    }
    auto instances = std::move(probe_split.instances);
    instances.merge(std::move(part_split.instances));
    instances.merge(std::move(filter_split.instances));
    // Sources without the parts that their absorbed filters rule out.
    std::map<std::string, runtime::LazyTablePtr> pruned_sources;
    const auto resolve_lazy_ptr = [&](const std::string& name) -> runtime::LazyTablePtr {
        if (const auto pruned = pruned_sources.find(name); pruned != pruned_sources.end()) {
            return pruned->second;
        }
        auto it = lazy_sources.find(name);
        if (it == lazy_sources.end()) {
            if (const auto inst = instances.find(name); inst != instances.end()) {
                it = lazy_sources.find(inst->second);
            }
        }
        return it == lazy_sources.end() ? nullptr : it->second;
    };
    const auto resolve_lazy = [&](const std::string& name) -> runtime::LazyTable* {
        return resolve_lazy_ptr(name).get();
    };
    // Absorb scan filters before computing demand, so a column referenced
    // only by a pushed filter is decoded for the selection but never
    // gathered into the scan's output. Scalar lets are resolved before this
    // plan is built, so pushed predicates can evaluate lexical scalar refs.
    auto absorbed = absorb_lazy_scan_filters(
        rewritten, [&](const std::string& name) { return resolve_lazy(name) != nullptr; });
    // The part of each source's rows that is left after leaving out whole parts.
    std::map<std::string, double> kept_of_source;
    for (const auto& name : absorbed.applied) {
        if (eager_only.contains(name)) {
            continue;  // `decode_demanded_lazy_sources` weighs its occurrences together
        }
        auto& conjuncts = absorbed.predicates.at(name);
        const auto whole = resolve_lazy_ptr(name);
        if (auto pruned = whole->pruned(conjuncts, &scalars); pruned.has_value()) {
            kept_of_source.emplace(name, whole->rows() == 0
                                             ? 1.0
                                             : static_cast<double>(pruned->source->rows()) /
                                                   static_cast<double>(whole->rows()));
            conjuncts = std::move(pruned->conjuncts);
            pruned_sources.emplace(name, std::move(pruned->source));
        }
    }
    // What absorption just took out of the tree. The deferred-probe gate
    // weighs a build side's filtered row estimate against its own table's
    // size, and `remove_applied_scan_filters` deleted exactly the Filter
    // nodes that estimate is made of -- without this every build side reads
    // back its full table, and q03's filtered customer becomes
    // indistinguishable from q12's unfiltered orders.
    std::map<std::string, double> absorbed_scan_selectivity;
    for (const auto& name : absorbed.applied) {
        const auto conjuncts = absorbed.predicates.find(name);
        if (conjuncts == absorbed.predicates.end()) {
            continue;
        }
        const auto kept = kept_of_source.find(name);
        double selectivity = kept == kept_of_source.end() ? 1.0 : kept->second;
        for (const auto& conjunct : conjuncts->second) {
            selectivity *= ir::compound_selectivity(conjunct);
        }
        absorbed_scan_selectivity.emplace(name, selectivity);
    }
    const auto demand = ir::required_columns(*rewritten);
    // Sources read only through `head n`: decoded eagerly, first `n` rows only,
    // rather than streamed -- a stream decodes a whole window of units before
    // the head can stop it (8 units, ~8M rows, for one row of PDS-H lineitem).
    const auto row_limits = ir::scan_row_limits(*rewritten);
    // Deferred probe scans: an eligible scan (sole feed of an inner
    // single-key join's right side, through projects/renames only) is not
    // decoded here. The join decodes it during execution, after
    // publishing build-side key bounds into its filter slot — see
    // `git show 10b26c19:plans/dynamic-filter-pushdown-plan.md`. The shared LazyTable is what
    // makes this safe: project_where bypasses its whole-column cache.
    std::set<std::string> deferrable_names = lazy_names;
    for (const auto& [instance_name, source] : instances) {
        deferrable_names.insert(instance_name);
    }
    runtime::DeferredScanRegistry deferred_scans;
    // Declared here, before the lazy-source projection below, because that
    // projection runs a scan's filter under it — not only `interpret` at
    // the end of this function.
    runtime::ExecutionContext exec{.deferred_scans = &deferred_scans, .execution_profile = nullptr};
    runtime::configure_parallel_from_env(exec);
    exec.collect_poison = !keep_poison;
    for (auto& [name, info] : ir::deferrable_probe_scans(*rewritten, deferrable_names, row_counts,
                                                         schemas, absorbed_scan_selectivity)) {
        const auto needed = demand.find(name);
        auto lazy = resolve_lazy_ptr(name);
        if (needed == demand.end() || lazy == nullptr || eager_only.contains(name)) {
            continue;
        }
        deferred_scans.emplace(
            name, runtime::DeferredScan{
                      .lazy = std::move(lazy),
                      .conjuncts = absorbed.applied.contains(name) ? absorbed.predicates.at(name)
                                                                   : std::vector<ir::Expr>{},
                      .demand = needed->second.names,
                      .demand_all = needed->second.all,
                      .key_column = std::move(info.key_column),
                      .filter = std::make_shared<runtime::DynamicScanFilter>(),
                      .scalars = &scalars,
                  });
    }
    // Streaming scan registration: hand a multi-unit source to the plan
    // still undecoded (Phase 1 of the retired pipelined-execution plan) so its
    // scan operator can emit it a unit at a time instead of the whole file
    // arriving as one chunk. The pushdowns are the same ones the eager
    // decode applies -- they travel in the registration rather than being
    // spent here. A null `filter` marks this as streaming rather than a
    // deferred *probe* scan, whose decode is the join's to schedule; the
    // probe loop above already populated `deferred_scans`, so the two never
    // overlap.
    //
    // A source scanned more than once (a self-join) is excluded: streaming
    // it would give each occurrence its own per-unit decode of the same
    // file. `scan_predicates` already declined to push a per-occurrence
    // filter for it, so the eager decode below reads the whole demanded
    // union once into the registry.
    const auto scan_counts = ir::scan_source_counts(*rewritten);
    const auto streamed_left = ir::streamed_join_left_scans(*rewritten, deferrable_names);
    const auto semi_right = ir::streamed_semi_join_right_scans(*rewritten, deferrable_names);
    const auto repeated_scan = [&](const std::string& name) {
        const auto it = scan_counts.find(name);
        return it != scan_counts.end() && it->second > 1;
    };
    const auto has_filter = [&](const std::string& name) {
        return absorbed.applied.contains(name) && !absorbed.predicates.at(name).empty();
    };
    if (exec.stream_scans) {
        for (const auto& [name, needed] : demand) {
            if (deferred_scans.contains(name)) {
                continue;
            }
            auto* lazy = resolve_lazy(name);
            if (lazy == nullptr || lazy->scan_units().size() <= 1 || repeated_scan(name) ||
                eager_only.contains(name) || (row_limits.contains(name) && !has_filter(name))) {
                continue;
            }
            // The left input of an inner join gets a slot for the join's built
            // right-side keys -- only without an absorbed filter of its own, so
            // the join knows the scan's row count exactly and its choice of
            // build side (hence its output order) cannot change.
            const bool absorbed_filter = has_filter(name);
            const auto left_of_join = streamed_left.find(name);
            // A semi join's right input may carry its own absorbed filter:
            // the join's swap choice reads source row counts, which the
            // filter does not change, and the slot only narrows further.
            const auto right_of_semi = semi_right.find(name);
            const bool left_slot = left_of_join != streamed_left.end() && !absorbed_filter;
            const bool right_slot = !left_slot && right_of_semi != semi_right.end();
            const bool slot = left_slot || right_slot;
            deferred_scans.emplace(
                name, runtime::DeferredScan{
                          .lazy = resolve_lazy_ptr(name),
                          .conjuncts = absorbed_filter ? absorbed.predicates.at(name)
                                                       : std::vector<ir::Expr>{},
                          .demand = needed.names,
                          .demand_all = needed.all,
                          .key_column = left_slot    ? left_of_join->second
                                        : right_slot ? right_of_semi->second
                                                     : std::string{},
                          .filter = nullptr,
                          .stream_filter =
                              slot ? std::make_shared<runtime::DynamicScanFilter>() : nullptr,
                          .scalars = &scalars,
                      });
        }
    }
    // Everything not deferred or streamed is decoded eagerly into the
    // registry now, narrowed to its demand with its absorbed filter applied.
    if (auto ok = decode_demanded_lazy_sources(
            demand, absorbed, resolve_lazy, exec, &scalars, tables, row_limits,
            [&](const std::string& name) { return deferred_scans.contains(name); });
        !ok.has_value()) {
        return std::unexpected(ok.error());
    }
    // The in-memory tables -- materialized shared bindings and sources read
    // eagerly -- narrowed the same way the statement path narrows them.
    for (auto& [name, table] : detail::narrow_demanded_tables(demand, tables)) {
        tables.insert_or_assign(name, std::move(table));
    }
    // Marked on the plan as it runs, after the passes above rewrote it: the
    // fields and operators that carry poison, and what each scan of a bound
    // poisoned table passes on to them (a statement's caller marked the plan
    // before those passes; marking again is idempotent).
    const ir::SourcePoison poisoned_sources = source_poison(*rewritten, tables);
    ir::mark_poison_carrying(*rewritten, &poisoned_sources);
    if (chunk_sink != nullptr) {
        if (auto streamed = runtime::interpret_chunks(*rewritten, tables, &scalars, &externs, exec,
                                                      *chunk_sink);
            !streamed.has_value()) {
            return std::unexpected(std::move(streamed.error()));
        }
        return runtime::Table{};  // its rows went to the sink
    }
    return runtime::interpret(*rewritten, tables, &scalars, &externs, nullptr, exec);
}

/// Executes relational batch scripts whose top-level effects are represented
/// by ScriptPlan. Tuple destructuring and expression-level effects that cannot
/// be represented in the plan remain on the mature statement-at-a-time path.
/// Returns nullopt when the script is not eligible for whole-script planning
/// and the caller must fall back to statement-at-a-time execution. Declining is
/// silent and the two paths differ in speed, so `decline_reason` (when non-null)
/// receives a short explanation: a benchmark that cannot see which path it
/// measured cannot tell a regression from a gate change.
auto try_execute_whole_script(parser::Program& program, runtime::ExternRegistry& externs,
                              const ReplConfig& config, std::string* decline_reason = nullptr)
    -> std::optional<bool> {
    const auto decline = [&](std::string_view reason) -> std::optional<bool> {
        if (decline_reason != nullptr) {
            *decline_reason = reason;
        }
        return std::nullopt;
    };

    for (const auto& stmt : program.statements) {
        // A `fn` declaration is no longer a blanket decline: `lower_script`
        // registers it (`collect_declaration`) and inlines scalar, aggregate,
        // and table-returning UDF calls. A shape it still cannot lower falls
        // back to the statement path with its own "did not lower" reason.
        if (std::holds_alternative<parser::TupleLetStmt>(stmt)) {
            return decline("script uses a tuple `let`");
        }
        if (const auto* let = std::get_if<parser::LetStmt>(&stmt);
            let != nullptr && let->type.has_value() &&
            let->type->kind != parser::Type::Kind::DataFrame &&
            let->type->kind != parser::Type::Kind::TimeFrame) {
            return decline(ibex::formatting::format("`let {}` has a non-DataFrame type annotation",
                                                    let->name));
        }
    }

    robin_hood::unordered_set<std::string> loaded_plugins;

    // An `import` names a stub of declarations. Resolving it here rather than
    // declining is what lets a script that reads a CSV be planned as one block:
    // the statement-at-a-time path it used to fall back to runs no optimizer at
    // all, so `import "csv"` quietly cost the whole script canonicalize and
    // every pass after it.
    //
    // The stubs stay owned here and are handed to lowering as a prelude. A
    // `Stmt` owns move-only expressions, so they cannot be copied into one
    // combined program, and moving them would take them out of a `const`
    // program that is not ours.
    std::vector<parser::Program> imported_units;
    std::vector<const parser::Program*> prelude;
    for (const auto& stmt : program.statements) {
        const auto* imp = std::get_if<parser::ImportDecl>(&stmt);
        if (imp == nullptr) {
            continue;
        }
        const auto loaded =
            try_load_plugin(imp->name, config.plugin_search_paths, loaded_plugins, externs);
        if (loaded.status == PluginLoadStatus::LoadError) {
            ibex::formatting::print("warning: {}\n", loaded.message);
        }
        const auto& primary_paths = config.import_search_paths.empty() ? config.plugin_search_paths
                                                                       : config.import_search_paths;
        auto source = find_library_source(imp->name, primary_paths);
        if (!source.has_value() && !config.import_search_paths.empty()) {
            source = find_library_source(imp->name, config.plugin_search_paths);
        }
        if (!source.has_value()) {
            // Let the statement path report it, so the diagnostic is written
            // once and says the same thing whichever planner ran.
            return decline("import could not be resolved");
        }
        auto parsed = parser::parse(*source);
        if (!parsed) {
            return decline("import stub failed to parse");
        }
        // Only declarations are read from a prelude, so a stub that does
        // anything else would silently lose it.
        for (const auto& imported : parsed->statements) {
            if (!std::holds_alternative<parser::ExternDecl>(imported) &&
                !std::holds_alternative<parser::ExternTypeDecl>(imported) &&
                !std::holds_alternative<parser::FunctionDecl>(imported)) {
                return decline("import stub has statements beyond declarations");
            }
        }
        imported_units.push_back(std::move(*parsed));
        prelude.push_back(&imported_units.back());
    }
    // Resolve names before anything reads a callee. Each library and the script
    // has its own `using` scope; all of them see every declaration. A failure
    // is left to the statement path, which reports it at its statement.
    {
        robin_hood::unordered_set<std::string> names;
        for (const auto& unit : imported_units) {
            parser::collect_declared_names(unit, names);
        }
        parser::collect_declared_names(program, names);
        auto declared = parser::declared_names_of(names);
        declared.contains = [&names, &externs](std::string_view name) {
            const std::string key(name);
            return names.contains(key) || externs.contains(key);
        };
        for (auto& unit : imported_units) {
            parser::UsingScope usings;
            if (!parser::resolve_names(unit, usings, declared)) {
                return decline("an import stub's names did not resolve");
            }
        }
        parser::UsingScope usings;
        if (!parser::resolve_names(program, usings, declared)) {
            return decline("names did not resolve");
        }
    }
    // Resource functions run one statement at a time on the statement path,
    // in source order; the whole-script planner would reorder or fuse them.
    {
        robin_hood::unordered_map<std::string, const parser::ExternDecl*> extern_decls;
        robin_hood::unordered_map<std::string, const parser::FunctionDecl*> fn_decls;
        const auto collect_decls = [&](const parser::Program& unit) {
            for (const auto& stmt : unit.statements) {
                if (const auto* decl = std::get_if<parser::ExternDecl>(&stmt)) {
                    extern_decls.insert_or_assign(decl->name, decl);
                } else if (const auto* fn = std::get_if<parser::FunctionDecl>(&stmt)) {
                    fn_decls.insert_or_assign(fn->name, fn);
                }
            }
        };
        for (const auto& unit : imported_units) {
            collect_decls(unit);
        }
        collect_decls(program);
        const parser::ResourceFunctions resource_calls(
            [&](std::string_view name) -> const parser::ExternDecl* {
                const auto it = extern_decls.find(std::string(name));
                return it == extern_decls.end() ? nullptr : it->second;
            },
            [&](std::string_view name) -> const parser::FunctionDecl* {
                const auto it = fn_decls.find(std::string(name));
                return it == fn_decls.end() ? nullptr : it->second;
            });
        for (const auto& stmt : program.statements) {
            const parser::Expr* value = nullptr;
            if (const auto* let = std::get_if<parser::LetStmt>(&stmt)) {
                value = let->value.get();
            } else if (const auto* tuple = std::get_if<parser::TupleLetStmt>(&stmt)) {
                value = tuple->value.get();
            } else if (const auto* expr_stmt = std::get_if<parser::ExprStmt>(&stmt)) {
                value = expr_stmt->expr.get();
            }
            if (value != nullptr && resource_calls.first_call(*value).has_value()) {
                return decline("script calls a resource function");
            }
            // A fitted model is no table, so a plan has no node that reads one.
            if (value != nullptr && parser::contains_call_if(*value, ir::is_model_call)) {
                return decline("script reads a fitted model");
            }
        }
    }
    // `imported_units` must not reallocate after `prelude` points into it.
    prelude.clear();
    prelude.reserve(imported_units.size());
    for (const auto& unit : imported_units) {
        prelude.push_back(&unit);
    }

    std::set<std::string> lazy_callees;
    const auto scan_externs = [&](const parser::Program& unit) -> bool {
        for (const auto& stmt : unit.statements) {
            const auto* decl = std::get_if<parser::ExternDecl>(&stmt);
            if (decl == nullptr) {
                continue;
            }
            if (!decl->source_path.empty()) {
                const auto loaded =
                    try_load_plugin(plugin_stem(decl->source_path), config.plugin_search_paths,
                                    loaded_plugins, externs);
                if (loaded.status == PluginLoadStatus::LoadError) {
                    ibex::formatting::print("error: {}\n", loaded.message);
                    return false;
                }
            }
            if (const auto* function = externs.find(decl->name);
                function != nullptr && function->lazy_table_func) {
                lazy_callees.insert(decl->name);
            }
        }
        return true;
    };
    for (const auto* unit : prelude) {
        if (!scan_externs(*unit)) {
            return false;
        }
    }
    if (!scan_externs(program)) {
        return false;
    }
    if (lazy_callees.empty()) {
        return decline("script has no lazy table sources to plan against");
    }

    auto scalar_bindings = parser::collect_scalar_binding_set(program, prelude);
    if (!scalar_bindings.has_value()) {
        return decline(
            ibex::formatting::format("scalar bindings did not lower: {}", scalar_bindings.error()));
    }

    // `let n = f(...)` calls an extern for its result at its statement, in order
    // with the sinks; the plan has no step for it, and skipping it would never
    // call `f` and leave `n` unbound.
    if (!scalar_bindings->extern_calls.empty()) {
        return decline(ibex::formatting::format("`let {}` binds the result of an extern call",
                                                scalar_bindings->extern_calls.front()));
    }

    // A deferred scalar whose own subquery opens a lazy reader would have to
    // instantiate that reader before the whole-script planner has resolved its
    // sources. Keep this circular shape on the statement path until source
    // planning can resolve that dependency graph without eager duplicate I/O.
    for (const auto& binding : scalar_bindings->deferred) {
        for (const auto& source : binding.sources) {
            if (source.plan != nullptr && plan_calls_any_extern(*source.plan, lazy_callees)) {
                return decline("a deferred scalar depends on a lazy table source");
            }
        }
    }

    // The scalar bindings are evaluated next, apart from the script. One that
    // shares a table that is evaluated once with another reader would read an
    // evaluation of its own, so such a script runs its statements in order.
    if (!scalar_bindings->deferred.empty()) {
        if (const auto probe = parser::lower_script(program, {}, prelude,
                                                    /*assume_unknown_present=*/true,
                                                    /*scalar_statements=*/{}, &lazy_callees);
            probe.has_value() &&
            std::ranges::any_of(probe->shared_bindings, [](const parser::SharedBinding& shared) {
                return shared.once && shared.scalar_readers != 0 && shared.readers > 1;
            })) {
            return decline("a deferred scalar reads a table that is evaluated once");
        }
    }

    runtime::TableRegistry base_tables = build_builtin_tables();
    runtime::ScalarRegistry scalars;
    if (auto materialized = runtime::materialize_deferred_scalar_bindings(
            scalar_bindings->deferred, base_tables, scalars, &externs);
        !materialized.has_value()) {
        ibex::formatting::print("error: {}\n", materialized.error());
        return false;
    }

    // Resolve the readers BEFORE lowering, so lowering knows what they return.
    //
    // Join filter pushdown runs inside lower_script -- it has to, because it
    // must precede canonicalize, which fuses Filter(Join(...)) and cannot tell
    // which side of a join owns a column. Without reader schemas that pass is
    // blind: it pushes a conjunct only when the owning join side happens to be a
    // Project, which describes itself regardless of what it reads. So a query
    // that renames a join key with `update` (the natural way to write it, since
    // TPC-H-style keys do not match by name) loses filter pushdown entirely and
    // joins unfiltered inputs.
    //
    // A reader's schema costs a footer read, which the executor pays anyway.
    // Lower once to discover which readers are called with which arguments, ask
    // each for its schema, then lower for real with the answers.
    ir::SourceSchemas reader_schemas;
    // The probe only finds the readers; with no schemas yet it must not fail on
    // a check that those schemas decide.
    if (auto probe = parser::lower_script(program, {}, prelude, true, {}, &lazy_callees);
        probe.has_value()) {
        std::vector<ir::NodePtr> probe_plans;
        probe_plans.push_back(std::move(probe->result));
        for (auto& shared : probe->shared_bindings) {
            probe_plans.push_back(std::move(shared.plan));
        }
        for (auto& sink : probe->sinks) {
            probe_plans.push_back(std::move(sink.input));
        }
        for (auto& plan : probe_plans) {
            if (plan == nullptr) {
                continue;
            }
            auto [_, hoisted] = ir::hoist_extern_sources(std::move(plan), lazy_callees);
            for (const auto& source : hoisted) {
                const auto key = ir::extern_call_site_key(source.callee, source.args);
                if (!key.has_value() || reader_schemas.contains(*key)) {
                    continue;
                }
                const auto* function = externs.find(source.callee);
                auto args = literal_args(source.args, scalars, externs);
                if (function == nullptr || !function->lazy_table_func || !args.has_value()) {
                    continue;
                }
                auto lazy = function->lazy_table_func(*args);
                if (!lazy.has_value() || lazy.value() == nullptr) {
                    // A reader that cannot even be opened is the executor's
                    // error to report, with its own message. Leave the schema
                    // unknown and let lowering proceed as it did before.
                    continue;
                }
                reader_schemas.insert_or_assign(*key, lazy_schema_info(*lazy.value()));
            }
        }
    }

    // The lazy readers may be read once per reader of their `let`, each with its
    // own columns and filters; any other extern is called once.
    auto script = parser::lower_script(program, reader_schemas, prelude,
                                       /*assume_unknown_present=*/false,
                                       /*scalar_statements=*/{}, &lazy_callees);
    if (!script.has_value() && script.error().no_answer) {
        // With the readers' schemas this is the exact check: a program error,
        // reported before the first statement runs rather than a shape for the
        // statement path to take over (which would run the effects first).
        ibex::formatting::print("error: {}\n", script.error().message);
        return std::optional<bool>{false};
    }
    if (!script.has_value()) {
        return decline(
            ibex::formatting::format("script did not lower: {}", script.error().message));
    }
    if (!script->preamble.empty()) {
        return decline("script has statements that must run before the plan");
    }
    if (script->result == nullptr) {
        return decline("script ends in an effect, with no result plan");
    }
    // Every scalar binding was materialized above, before lowering, so each
    // `^name` the plans read already holds its value for this run.
    script->result = runtime::bind_plan_constants(std::move(script->result), scalars);
    for (auto& shared : script->shared_bindings) {
        shared.plan = runtime::bind_plan_constants(std::move(shared.plan), scalars);
    }
    for (auto& sink : script->sinks) {
        sink.input = runtime::bind_plan_constants(std::move(sink.input), scalars);
    }

    // A table that is evaluated once and has a scalar binding as its one reader
    // was evaluated for it above.
    std::erase_if(script->shared_bindings, [](const parser::SharedBinding& shared) {
        return shared.once && shared.scalar_readers != 0;
    });

    // Each shared binding keeps only the columns the rest of the script reads,
    // so its materialization decodes no others.
    parser::narrow_shared_bindings(*script, reader_schemas);

    // Bindings the lowerer marked as shared are evaluated exactly once, in
    // declaration order (a later one may scan an earlier one), each at its
    // `let`'s place among the sinks. The lowerer also marks a binding that
    // reads an external source when a conflicting sink sits between it and
    // its first reader, so inlining it cannot move the read past the write.
    std::map<std::string, bool> shared_order_insensitive;
    for (const auto& shared : script->shared_bindings) {
        ir::BindingOrderUses uses;
        const auto absorb_uses = [&](const ir::NodePtr& plan) {
            if (plan == nullptr) {
                return;
            }
            const auto found = ir::binding_order_uses(*plan, shared.name);
            uses.count += found.count;
            uses.all_order_insensitive = uses.all_order_insensitive && found.all_order_insensitive;
        };
        absorb_uses(script->result);
        for (const auto& sink : script->sinks) {
            absorb_uses(sink.input);
        }
        for (const auto& consumer : script->shared_bindings) {
            if (consumer.name != shared.name) {
                absorb_uses(consumer.plan);
            }
        }
        shared_order_insensitive.emplace(shared.name, uses.count > 0 && uses.all_order_insensitive);
    }
    // Shared bindings and sinks run in statement order. A binding reads its
    // sources when its `let` runs, so it sees the files written by the sinks
    // before it and none written by the sinks after it. Bindings after the last
    // sink run before the result plan.
    std::size_t next_shared = 0;
    const auto materialize_shared_before = [&](std::size_t position) -> bool {
        while (next_shared < script->shared_bindings.size() &&
               script->shared_bindings[next_shared].position < position) {
            auto& shared = script->shared_bindings[next_shared++];
            const bool root_order_insensitive = shared_order_insensitive.at(shared.name);
            // A binding holds its table's poison: each later read collects
            // only the poison it reaches, as on the statement path.
            auto table = optimize_and_execute_plan(std::move(shared.plan), base_tables,
                                                   lazy_callees, externs, scalars,
                                                   root_order_insensitive, {}, nullptr, true);
            if (!table.has_value()) {
                ibex::formatting::print("error: {}\n", table.error());
                return false;
            }
            base_tables.insert_or_assign(shared.name, std::move(table.value()));
        }
        return true;
    };

    runtime::TableRegistry cached_bindings;
    for (auto& sink : script->sinks) {
        if (!materialize_shared_before(sink.position)) {
            return false;
        }
        const auto* function = externs.find(sink.callee);
        const bool reuses_input =
            sink.input_binding && (script->result_binding == sink.input_binding ||
                                   std::ranges::count(script->sinks, sink.input_binding,
                                                      &parser::ScriptSink::input_binding) > 1);
        const bool can_stream = function != nullptr && function->chunk_consumer_func &&
                                !reuses_input &&
                                std::ranges::all_of(sink.args, [](const ir::Expr& arg) {
                                    return std::holds_alternative<ir::Literal>(arg.node) ||
                                           std::holds_alternative<ir::ColumnRef>(arg.node);
                                });
        if (can_stream) {
            auto args = literal_args(sink.args, scalars, externs);
            if (!args) {
                ibex::formatting::print("error: {}\n", args.error());
                return false;
            }
            auto invoked = function->chunk_consumer_func(
                [&](const runtime::TableChunkSink& chunk_sink) -> std::expected<void, std::string> {
                    auto result =
                        optimize_and_execute_plan(std::move(sink.input), base_tables, lazy_callees,
                                                  externs, scalars, false, {}, &chunk_sink);
                    if (!result) {
                        return std::unexpected(std::move(result.error()));
                    }
                    return {};
                },
                *args);
            if (!invoked) {
                ibex::formatting::print("error: {}\n", invoked.error());
                return false;
            }
            continue;
        }
        std::expected<runtime::Table, std::string> input = std::unexpected("");
        if (sink.input_binding.has_value()) {
            if (const auto cached = cached_bindings.find(*sink.input_binding);
                cached != cached_bindings.end()) {
                input = cached->second;
            }
        }
        if (!input.has_value()) {
            input = optimize_and_execute_plan(std::move(sink.input), base_tables, lazy_callees,
                                              externs, scalars);
            if (input.has_value() && sink.input_binding.has_value()) {
                cached_bindings.insert_or_assign(*sink.input_binding, input.value());
            }
        }
        if (!input.has_value()) {
            ibex::formatting::print("error: {}\n", input.error());
            return false;
        }
        auto args = literal_args(sink.args, scalars, externs);
        if (!args.has_value()) {
            ibex::formatting::print("error: {}\n", args.error());
            return false;
        }
        auto invoked = runtime::invoke_table_consumer(externs, sink.callee, *input, *args);
        if (!invoked.has_value()) {
            ibex::formatting::print("error: {}\n", invoked.error());
            return false;
        }
    }
    if (!materialize_shared_before(std::numeric_limits<std::size_t>::max())) {
        return false;
    }
    std::expected<runtime::Table, std::string> result = std::unexpected("");
    if (script->result_binding.has_value()) {
        if (const auto cached = cached_bindings.find(*script->result_binding);
            cached != cached_bindings.end()) {
            result = cached->second;
        }
    }
    if (!result.has_value()) {
        result = optimize_and_execute_plan(std::move(script->result), base_tables, lazy_callees,
                                           externs, scalars);
    }
    if (!result.has_value()) {
        ibex::formatting::print("error: {}\n", result.error());
        return false;
    }
    render_eval_value(EvalValue{std::move(result.value())});
    return true;
}

/// Lower one REPL expression exactly as the evaluator would, then render the
/// physical planning capability without materializing a source or executing it.
void print_physical_explain(const parser::Expr& expr, const runtime::TableRegistry& tables,
                            const LazyTableRegistry& lazy_tables,
                            const runtime::ScalarRegistry& scalars, const ColumnRegistry& columns,
                            const ModelRegistry& models, const FunctionRegistry& functions,
                            const CompileTimeListRegistry& compile_time_lists,
                            const ExternDeclRegistry& extern_decls,
                            const runtime::ExternRegistry& externs) {
    const auto reach = bindings_in_reach(expr, tables, lazy_tables, functions);
    parser::LowerContext context =
        build_lower_context(reach.tables, reach.lazy_tables, scalars, columns, models, functions,
                            compile_time_lists, extern_decls);

    auto lowered = parser::lower_expr(expr, context);
    if (!lowered.has_value()) {
        ibex::formatting::print("error: {}\n", lowered.error().message);
        return;
    }
    lowered.value() = runtime::bind_plan_constants(std::move(lowered.value()), scalars);
    if (auto message = calls_without_answer_error(*lowered.value(), context.source_schemas);
        !message.empty()) {
        ibex::formatting::print("error: {}\n", message);
        return;
    }
    lowered.value() = equality_joins_as_keys(std::move(lowered.value()), context.source_schemas);
    lowered.value() =
        ir::push_filters_into_joins(std::move(lowered.value()), context.source_schemas);
    lowered.value() = ir::push_semi_joins_down(std::move(lowered.value()), context.source_schemas);
    lowered.value() =
        ir::reduce_inner_joins_to_semi(std::move(lowered.value()), context.source_schemas);
    const ir::OptimizationContext optimization_context;
    lowered.value() = ir::optimize_plan(std::move(lowered.value()), optimization_context);

    const auto plan = runtime::physical::plan_physical(*lowered.value(), tables, &externs,
                                                       context.source_schemas);
    ibex::formatting::print("Physical plan (capability; runtime fan-out may differ):\n{}",
                            runtime::physical::explain_physical(plan));
}

}  // namespace

namespace {

/// The schemas of a host's `tables`, each observed from its data and carrying
/// what `declared` states about it.
auto host_table_schemas(const runtime::TableRegistry& tables, const DeclaredSchemas& declared)
    -> ir::SourceSchemas {
    ir::SourceSchemas schemas;
    for (const auto& [name, table] : tables) {
        auto info = materialized_schema_info(table);
        if (const auto it = declared.find(name); it != declared.end()) {
            info.set_declared(it->second);
        }
        schemas.insert_or_assign(name, std::move(info));
    }
    return schemas;
}

}  // namespace

auto no_answer_error(const ir::Node& plan, const runtime::TableRegistry& tables,
                     const DeclaredSchemas& declared) -> std::string {
    return calls_without_answer_error(plan, host_table_schemas(tables, declared));
}

auto stated_table_schema(const ir::Node& plan, const runtime::TableRegistry& tables,
                         const DeclaredSchemas& declared) -> std::shared_ptr<const ir::SchemaInfo> {
    return stated_plan_schema(plan, host_table_schemas(tables, declared));
}

auto script_no_answer_error(const parser::Program& program, const runtime::TableRegistry& tables,
                            const DeclaredSchemas& declared) -> std::string {
    const auto schemas = host_table_schemas(tables, declared);
    const auto lowered = parser::lower_script(program, schemas);
    return !lowered.has_value() && lowered.error().no_answer ? lowered.error().message
                                                             : std::string{};
}

auto normalize_input(std::string_view input) -> std::string {
    auto normalized = std::string(ibex::trim(input));
    // A missing final `;` is supplied for an expression typed without one,
    // but only when the input does not already parse: a declaration that ends
    // in `}` (`fn f() -> Int { 1; }`) is complete, and a `;` after it would be
    // an empty statement, which is a parse error.
    if (!normalized.empty() && normalized.back() != ';' && !parser::parse(normalized)) {
        normalized.push_back(';');
    }
    return normalized;
}

auto execute_script(std::string_view source, runtime::ExternRegistry& registry,
                    const ReplConfig& config) -> bool {
    verbose_logging.store(config.verbose, std::memory_order_relaxed);
    auto parsed = parser::parse(source);
    if (!parsed) {
        ibex::formatting::print("error: {}\n", parsed.error().format());
        return false;
    }
    // A call with no answer is a program error, and a program error stops the
    // script before its first effect: lowering the whole script reports it
    // before any statement writes a file or sends a message.
    // Before any source is opened its columns are unknown, so the check takes
    // them to be never null and reports only what cannot depend on the data;
    // each statement is checked again with what it reads.
    if (const auto checked = parser::lower_script(*parsed, {}, {}, true);
        !checked.has_value() && checked.error().no_answer) {
        ibex::formatting::print("error: {}\n", checked.error().message);
        return false;
    }
    std::string decline_reason;
    if (auto planned = try_execute_whole_script(*parsed, registry, config, &decline_reason);
        planned.has_value()) {
        if (config.report_planner) {
            ibex::formatting::print(stderr, "planner: whole-script\n");
        }
        return *planned;
    }
    if (config.report_planner) {
        ibex::formatting::print(stderr, "planner: statements ({})\n", decline_reason);
    }
    auto tables = build_builtin_tables();
    LazyTableRegistry lazy_tables;
    runtime::ScalarRegistry scalars;
    ColumnRegistry columns;
    ModelRegistry models;
    FunctionRegistry functions;
    CompileTimeListRegistry compile_time_lists;
    ExternDeclRegistry extern_decls;
    FunctionSourceRegistry function_sources;
    DeclarationDocRegistry declaration_docs;
    ImportRegistry imports;
    const auto comments = collect_script_comment_lines(source);
    const auto doc_comment_groups = build_statement_comment_groups(parsed->statements, comments);
    robin_hood::unordered_set<std::string> loaded_plugins;
    // Declared last so resources close before the bindings that may hold
    // their results.
    ResourceRegistry resources;
    return execute_statements(parsed->statements, tables, lazy_tables, scalars, columns, models,
                              functions, compile_time_lists, extern_decls, registry, resources,
                              config.plugin_search_paths, loaded_plugins,
                              config.import_search_paths, nullptr, &doc_comment_groups,
                              &function_sources, &declaration_docs, &imports, source);
}

auto execute_script(std::string_view source, runtime::ExternRegistry& registry) -> bool {
    return execute_script(source, registry, ReplConfig{});
}

auto run_file(const std::string& path, const ReplConfig& config, runtime::ExternRegistry& registry)
    -> bool {
    std::ifstream input{path};
    if (!input) {
        ibex::formatting::print("error: failed to open '{}'\n", path);
        return false;
    }
    const std::string source((std::istreambuf_iterator<char>(input)),
                             std::istreambuf_iterator<char>());
    return execute_script(source, registry, config);
}

namespace {

/// Net open-delimiter depth of `src`, counting `()[]{}` while skipping anything
/// inside string literals and `//` / `/* */` comments. Used by the interactive
/// loop to decide whether an input is a complete statement (depth <= 0) or
/// whether it should keep reading continuation lines (depth > 0). An unclosed
/// block comment is treated as incomplete.
auto delimiter_depth(std::string_view src) -> int {
    int depth = 0;
    std::size_t i = 0;
    while (i < src.size()) {
        const char c = src[i];
        if (c == '"' || c == '\'') {
            const char quote = c;
            ++i;
            while (i < src.size()) {
                if (src[i] == '\\' && i + 1 < src.size()) {
                    i += 2;
                    continue;
                }
                if (src[i] == quote) {
                    ++i;
                    break;
                }
                ++i;
            }
            continue;
        }
        if (c == '/' && i + 1 < src.size() && src[i + 1] == '/') {
            const std::size_t nl = src.find('\n', i + 2);
            if (nl == std::string_view::npos) {
                return depth;  // line comment runs to end of buffer
            }
            i = nl;
            continue;
        }
        if (c == '/' && i + 1 < src.size() && src[i + 1] == '*') {
            const std::size_t close = src.find("*/", i + 2);
            if (close == std::string_view::npos) {
                return depth + 1;  // unterminated block comment: incomplete
            }
            i = close + 2;
            continue;
        }
        if (c == '(' || c == '[' || c == '{') {
            ++depth;
        } else if (c == ')' || c == ']' || c == '}') {
            --depth;
        }
        ++i;
    }
    return depth;
}

}  // namespace

void run(const ReplConfig& config, runtime::ExternRegistry& registry) {
    verbose_logging.store(config.verbose, std::memory_order_relaxed);
    if (config.verbose) {
        std::clog << "Ibex REPL started (verbose=true)\n";
    }

    auto tables = build_builtin_tables();
    LazyTableRegistry lazy_tables;
    runtime::ScalarRegistry scalars;
    ColumnRegistry columns;
    ModelRegistry models;
    FunctionRegistry functions;
    CompileTimeListRegistry compile_time_lists;
    ExternDeclRegistry extern_decls;
    FunctionSourceRegistry function_sources;
    DeclarationDocRegistry declaration_docs;
    ImportRegistry imports;
    // The session is one script: a `using` typed at the prompt holds until exit.
    parser::UsingScope usings;
    robin_hood::unordered_set<std::string> loaded_plugins;
    // Declared after the other bindings so resources close first.
    ResourceRegistry resources;
    bool timing_enabled = false;
    bool load_comments_enabled = false;
    configure_line_editing();
    // Interactive sessions own SIGINT: Ctrl+C interrupts the running
    // evaluation (or clears the prompt) instead of killing the process.
    // Scripts (run_file) keep the default disposition.
    install_interrupt_handler();
    const std::string history_path = resolve_history_path(config);
    load_history_file(history_path, config.history_limit);

    // Parse and execute one complete statement buffer (possibly spanning
    // several physical lines). Shared by the normal path and the multi-line
    // continuation path.
    const auto submit_buffer = [&](const std::string& buffer) {
        const auto normalized = normalize_input(buffer);
        auto parsed = parser::parse(normalized);
        if (!parsed) {
            ibex::formatting::print("error: {}\n", parsed.error().format());
            return;
        }
        execute_statements(parsed->statements, tables, lazy_tables, scalars, columns, models,
                           functions, compile_time_lists, extern_decls, registry, resources,
                           config.plugin_search_paths, loaded_plugins, config.import_search_paths,
                           nullptr, nullptr, &function_sources, &declaration_docs, &imports,
                           normalized, &usings);
    };

    // Accumulates a statement whose delimiters span multiple input lines. Empty
    // while at a statement boundary; non-empty while awaiting continuation lines.
    std::string pending;
    const std::string continuation_prompt =
        config.prompt.empty() ? std::string{} : std::string(config.prompt.size() - 1, '.') + " ";

    std::string line;
    while (true) {
        set_completion_context(CompletionContext{
            .tables = &tables,
            .scalars = &scalars,
            .columns = &columns,
            .models = &models,
            .functions = &functions,
            .compile_time_lists = &compile_time_lists,
            .extern_decls = &extern_decls,
            .imports = &imports,
        });
        const auto status =
            read_repl_line(pending.empty() ? config.prompt : continuation_prompt, line);
        if (status == ReadLineStatus::Interrupted) {
            // Ctrl+C at the prompt: discard the line and any multi-line
            // continuation in progress, then show a fresh prompt.
            pending.clear();
            continue;
        }
        if (status == ReadLineStatus::Eof) {
            ibex::formatting::print("\n");
            if (!pending.empty()) {
                submit_buffer(pending);  // surface the error in the unterminated buffer
            }
            break;
        }

        // Mid statement: keep accumulating continuation lines (including blank
        // ones) until the open delimiters balance, then execute. Colon commands
        // are recognised only at a statement boundary, so they pass through here.
        if (!pending.empty()) {
            pending.push_back('\n');
            pending += line;
            if (delimiter_depth(pending) > 0) {
                continue;
            }
            submit_buffer(pending);
            pending.clear();
            continue;
        }

        if (line.empty()) {
            continue;
        }

        std::string_view line_view(line);

        if (starts_with_command(line_view, ":help")) {
            const auto arg = trim(line_view.substr(std::string_view(":help").size()));
            if (arg.empty()) {
                print_help();
            } else {
                print_doc(arg, tables, lazy_tables, scalars, columns, models, functions,
                          extern_decls, declaration_docs, imports);
            }
            continue;
        }
        if (line_view.size() > 1 && line_view.front() == '?') {
            const auto arg = trim(line_view.substr(1));
            print_doc(arg, tables, lazy_tables, scalars, columns, models, functions, extern_decls,
                      declaration_docs, imports);
            continue;
        }
        if (starts_with_command(line_view, ":functions")) {
            const auto arg = trim(line_view.substr(std::string_view(":functions").size()));
            if (!arg.empty()) {
                ibex::formatting::print("usage: :functions\n");
                continue;
            }
            print_functions(functions, extern_decls);
            continue;
        }
        if (starts_with_command(line_view, ":imports")) {
            const auto arg = trim(line_view.substr(std::string_view(":imports").size()));
            if (!arg.empty()) {
                ibex::formatting::print("usage: :imports\n");
                continue;
            }
            print_imports(imports, extern_decls);
            continue;
        }
        if (starts_with_command(line_view, ":doc")) {
            const auto arg = trim(line_view.substr(std::string_view(":doc").size()));
            print_doc(arg, tables, lazy_tables, scalars, columns, models, functions, extern_decls,
                      declaration_docs, imports);
            continue;
        }
        if (starts_with_command(line_view, ":source")) {
            const auto arg = trim(line_view.substr(std::string_view(":source").size()));
            print_source(arg, functions, function_sources);
            continue;
        }
        if (starts_with_command(line_view, ":timing")) {
            const auto arg = trim(line_view.substr(std::string_view(":timing").size()));
            if (arg.empty()) {
                timing_enabled = !timing_enabled;
            } else if (arg == "on") {
                timing_enabled = true;
            } else if (arg == "off") {
                timing_enabled = false;
            } else {
                ibex::formatting::print("usage: :timing [on|off]\n");
                continue;
            }
            ibex::formatting::print("timing: {}\n", timing_enabled ? "on" : "off");
            continue;
        }
        if (starts_with_command(line_view, ":comments")) {
            const auto arg = trim(line_view.substr(std::string_view(":comments").size()));
            if (arg.empty()) {
                load_comments_enabled = !load_comments_enabled;
            } else if (arg == "on") {
                load_comments_enabled = true;
            } else if (arg == "off") {
                load_comments_enabled = false;
            } else {
                ibex::formatting::print("usage: :comments [on|off]\n");
                continue;
            }
            ibex::formatting::print("load comments: {}\n", load_comments_enabled ? "on" : "off");
            continue;
        }

        bool one_shot_timing = false;
        if (starts_with_command(line_view, ":time")) {
            const auto timed_input = trim(line_view.substr(std::string_view(":time").size()));
            if (timed_input.empty()) {
                ibex::formatting::print("usage: :time <command>\n");
                continue;
            }
            line = std::string(timed_input);
            line_view = std::string_view(line);
            one_shot_timing = true;
        }

        const bool should_time = timing_enabled || one_shot_timing;
        std::optional<std::chrono::steady_clock::time_point> timing_start;
        if (should_time) {
            timing_start = std::chrono::steady_clock::now();
        }
        const auto report_timing = [&] {
            if (timing_start.has_value()) {
                print_elapsed(std::chrono::steady_clock::now() - *timing_start);
            }
        };

        if (starts_with_command(line_view, ":q") || starts_with_command(line_view, ":quit") ||
            starts_with_command(line_view, ":exit")) {
            break;
        }
        if (starts_with_command(line_view, ":tables")) {
            const auto arg = trim(line_view.substr(std::string_view(":tables").size()));
            if (!arg.empty()) {
                ibex::formatting::print("usage: :tables\n");
                continue;
            }
            print_tables(tables, lazy_tables);
            continue;
        }
        if (starts_with_command(line_view, ":scalars")) {
            const auto arg = trim(line_view.substr(std::string_view(":scalars").size()));
            if (!arg.empty()) {
                ibex::formatting::print("usage: :scalars\n");
                continue;
            }
            print_scalars(scalars);
            continue;
        }
        if (line_view.starts_with(":schema")) {
            auto arg = trim(line_view.substr(std::string_view(":schema").size()));
            if (arg.empty()) {
                ibex::formatting::print("usage: :schema <table>\n");
                continue;
            }
            if (const auto lazy = lazy_tables.find(std::string(arg)); lazy != lazy_tables.end()) {
                // Known from the source's metadata — no column is decoded to answer this.
                print_schema(lazy_schema_info(*lazy->second));
                continue;
            }
            if (const auto plan = lazy_tables.plans.find(std::string(arg));
                plan != lazy_tables.plans.end()) {
                print_schema(plan->second.schema);  // inferred at the `let`; nothing runs
                print_binding_poison(plan->second, tables);
                continue;
            }
            const auto it = tables.find(std::string(arg));
            if (it == tables.end()) {
                ibex::formatting::print("error: unknown table '{}'\n", arg);
                continue;
            }
            print_schema(it->second);
            continue;
        }
        if (line_view.starts_with(":head")) {
            const auto rest = trim(line_view.substr(std::string_view(":head").size()));
            const auto space = rest.find(' ');
            std::string_view name = rest;
            std::string_view count_text;
            if (space != std::string_view::npos) {
                name = trim(rest.substr(0, space));
                count_text = trim(rest.substr(space + 1));
            }
            if (name.empty()) {
                ibex::formatting::print("usage: :head <table> [n]\n");
                continue;
            }
            const std::size_t count = parse_optional_size(count_text, 10);
            // A plan binding runs with the row limit on top of it, so a
            // streamed plan stops reading once it has the rows.
            if (const auto bound = lazy_tables.plans.find(std::string(name));
                bound != lazy_tables.plans.end()) {
                // Reading a poisoned row fails the query; say which columns
                // hold them before the read does.
                print_binding_poison(bound->second, tables);
                auto parsed = parser::parse(ibex::formatting::format("{}[head {}];", name, count));
                auto* stmt = parsed.has_value() && parsed->statements.size() == 1
                                 ? std::get_if<parser::ExprStmt>(&parsed->statements.front())
                                 : nullptr;
                if (stmt == nullptr) {
                    ibex::formatting::print("error: :head could not read '{}'\n", name);
                    continue;
                }
                auto head =
                    eval_table_expr(*stmt->expr, tables, lazy_tables, scalars, columns, models,
                                    functions, compile_time_lists, extern_decls, registry, nullptr);
                if (!head) {
                    ibex::formatting::print("error: {}\n", head.error());
                    continue;
                }
                print_table(head.value(), count);
                continue;
            }
            // A lazy binding shows its leading rows without decoding the rest.
            if (const auto lazy = lazy_tables.find(std::string(name)); lazy != lazy_tables.end()) {
                auto head = detail::format_lazy_head(*lazy->second, count, command_exec());
                if (!head) {
                    ibex::formatting::print("error: {}\n", head.error());
                    continue;
                }
                std::cout << *head;
                continue;
            }
            auto table = resolve_table(std::string(name), tables, lazy_tables);
            if (!table) {
                ibex::formatting::print("error: {}\n", table.error());
                continue;
            }
            print_table(table.value(), count);
            continue;
        }
        if (starts_with_command(line_view, ":explain")) {
            const auto source = trim(line_view.substr(std::string_view(":explain").size()));
            if (source.empty()) {
                ibex::formatting::print("usage: :explain <expr>\n");
                continue;
            }
            auto parsed = parser::parse(normalize_input(source));
            if (!parsed.has_value()) {
                ibex::formatting::print("error: {}\n", parsed.error().format());
                continue;
            }
            if (parsed->statements.size() != 1 ||
                !std::holds_alternative<parser::ExprStmt>(parsed->statements.front())) {
                ibex::formatting::print("error: :explain expects a single expression\n");
                continue;
            }
            auto& expr = std::get<parser::ExprStmt>(parsed->statements.front()).expr;
            if (auto resolved =
                    resolve_repl_expression(*expr, usings, functions, extern_decls, registry);
                !resolved) {
                ibex::formatting::print("error: {}\n", resolved.error());
                continue;
            }
            print_physical_explain(*expr, tables, lazy_tables, scalars, columns, models, functions,
                                   compile_time_lists, extern_decls, registry);
            continue;
        }
        // Accept the obvious typo `:peak` as an alias for `:peek`.
        const bool is_peek = line_view.starts_with(":peek") &&
                             (line_view.size() == 5 || line_view[5] == ' ' || line_view[5] == '\t');
        const bool is_peak = line_view.starts_with(":peak") &&
                             (line_view.size() == 5 || line_view[5] == ' ' || line_view[5] == '\t');
        if (is_peek || is_peak) {
            const auto rest = std::string(trim(line_view.substr(5)));
            if (rest.empty()) {
                ibex::formatting::print("usage: :peek <expr>\n");
                continue;
            }
            if (tables.contains(rest) || lazy_tables.contains(rest)) {
                auto table = resolve_table(rest, tables, lazy_tables);
                if (!table) {
                    ibex::formatting::print("error: {}\n", table.error());
                    continue;
                }
                peek_table(table.value());
                continue;
            }
            const auto normalized = normalize_input(rest);
            auto parsed = parser::parse(normalized);
            if (!parsed) {
                ibex::formatting::print("error: {}\n", parsed.error().format());
                continue;
            }
            if (parsed->statements.size() != 1 ||
                !std::holds_alternative<parser::ExprStmt>(parsed->statements.front())) {
                ibex::formatting::print("error: :peek expects a single expression\n");
                continue;
            }
            auto& expr_stmt = std::get<parser::ExprStmt>(parsed->statements.front());
            if (auto resolved = resolve_repl_expression(*expr_stmt.expr, usings, functions,
                                                        extern_decls, registry);
                !resolved) {
                ibex::formatting::print("error: {}\n", resolved.error());
                continue;
            }
            auto value =
                eval_expr_value(*expr_stmt.expr, tables, lazy_tables, scalars, columns, models,
                                functions, compile_time_lists, extern_decls, registry);
            if (!value) {
                ibex::formatting::print("error: {}\n", value.error());
                continue;
            }
            if (const auto* scalar = std::get_if<runtime::ScalarValue>(&value.value())) {
                ibex::formatting::print("{}\n", format_scalar(*scalar));
            } else if (const auto* col = std::get_if<runtime::ColumnValue>(&value.value())) {
                runtime::Table temp;
                temp.add_column("column", *col);
                peek_table(temp);
            } else {
                peek_table(std::get<runtime::Table>(std::move(value.value())));
            }
            continue;
        }
        if (line_view.starts_with(":describe")) {
            const auto rest = trim(line_view.substr(std::string_view(":describe").size()));
            const auto space = rest.find(' ');
            std::string_view name = rest;
            std::string_view count_text;
            if (space != std::string_view::npos) {
                name = trim(rest.substr(0, space));
                count_text = trim(rest.substr(space + 1));
            }
            if (name.empty()) {
                ibex::formatting::print("usage: :describe <table> [n]\n");
                continue;
            }
            auto table = resolve_table(std::string(name), tables, lazy_tables);
            if (!table) {
                ibex::formatting::print("error: {}\n", table.error());
                continue;
            }
            const std::size_t count = parse_optional_size(count_text, 10);
            describe_table(table.value(), count);
            continue;
        }
        if (starts_with_command(line_view, ":run")) {
            // Executes the file the way `ibex file.ibex` would: through the
            // whole-script batch planner when the script is eligible, in a
            // scope of its own (no bindings leak into or out of the session).
            // With :timing on this prints ONE time line for the whole script,
            // which is what the benchmark harness's whole-script mode reads.
            const auto arg_view = trim(line_view.substr(std::string_view(":run").size()));
            const std::string path = parse_load_path(arg_view);
            if (path.empty()) {
                ibex::formatting::print("usage: :run <file>\n");
                report_timing();
                continue;
            }
            // Failures already print their own error line.
            static_cast<void>(run_file(path, config, registry));
            report_timing();
            continue;
        }
        if (line_view.starts_with(":load")) {
            const auto arg_view = trim(line_view.substr(std::string_view(":load").size()));
            if (arg_view.empty()) {
                ibex::formatting::print("usage: :load <file>\n");
                report_timing();
                continue;
            }
            std::string path = parse_load_path(arg_view);
            if (path.empty()) {
                ibex::formatting::print("usage: :load <file>\n");
                report_timing();
                continue;
            }
            std::ifstream input{path};
            if (!input) {
                ibex::formatting::print("error: failed to open '{}'\n", path);
                report_timing();
                continue;
            }
            const std::string source((std::istreambuf_iterator<char>(input)),
                                     std::istreambuf_iterator<char>());
            auto parsed = parser::parse(source);
            if (!parsed) {
                ibex::formatting::print("error: {}\n", parsed.error().format());
                report_timing();
                continue;
            }
            const auto comments = collect_script_comment_lines(source);
            const auto doc_comment_groups =
                build_statement_comment_groups(parsed->statements, comments);
            std::vector<std::vector<std::string>> print_comment_groups;
            const std::vector<std::vector<std::string>>* print_comment_groups_ptr = nullptr;
            if (load_comments_enabled) {
                print_comment_groups = doc_comment_groups;
                print_comment_groups_ptr = &print_comment_groups;
            }
            if (!execute_statements(parsed->statements, tables, lazy_tables, scalars, columns,
                                    models, functions, compile_time_lists, extern_decls, registry,
                                    resources, config.plugin_search_paths, loaded_plugins,
                                    config.import_search_paths, print_comment_groups_ptr,
                                    &doc_comment_groups, &function_sources, &declaration_docs,
                                    &imports, source)) {
                report_timing();
                continue;
            }
            report_timing();
            continue;
        }

        // Catch typo'd colon commands so the user gets a clear error instead
        // of falling through to the parser — `:peak trades` would otherwise
        // surface as `error: 1:1: expected expression`.
        if (line_view.starts_with(':')) {
            const auto cmd_end = line_view.find_first_of(" \t");
            auto cmd = cmd_end == std::string_view::npos ? line_view : line_view.substr(0, cmd_end);
            ibex::formatting::print("error: unknown REPL command '{}'\n", cmd);
            ibex::formatting::print(
                "known: :help, :tables, :scalars, :functions, :imports, :schema, :head, "
                ":peek, :explain, :describe, :doc, :source, :load, :timing, :time, :comments, "
                ":quit\n");
            continue;
        }

        // Start of a statement. If its delimiters don't balance on this line,
        // hold it and read continuation lines before parsing.
        pending = line;
        if (delimiter_depth(pending) > 0) {
            continue;
        }
        pending.clear();
        submit_buffer(line);
        report_timing();
    }

    save_history_file(history_path, config.history_limit);

    if (config.verbose) {
        std::clog << "Ibex REPL exiting\n";
    }
}

namespace {

// The mature statement evaluator reports diagnostics to stdout because it was
// written for the terminal REPL. Keep that behavior intact, but capture it at
// the programmatic boundary until diagnostics have a native structured sink.
// This process-wide capture is serialized and is only used by embedders (the UI
// server, the Python module); ordinary REPL and batch execution never take it.
auto execution_capture_mutex() -> std::mutex& {
    static std::mutex mutex;
    return mutex;
}

// Feeds `std::cout` writes into the same sink as `ibex::formatting::print`,
// so captured output keeps the order the evaluator wrote it in.
class SinkStreambuf final : public std::streambuf {
   public:
    explicit SinkStreambuf(ibex::formatting::StdoutSink& sink) : sink_(&sink) {}

   protected:
    auto overflow(int_type ch) -> int_type override {
        if (!traits_type::eq_int_type(ch, traits_type::eof())) {
            const char c = traits_type::to_char_type(ch);
            sink_->append(std::string_view(&c, 1));
        }
        return traits_type::not_eof(ch);
    }
    auto xsputn(const char* data, std::streamsize count) -> std::streamsize override {
        sink_->append(std::string_view(data, static_cast<std::size_t>(count)));
        return count;
    }

   private:
    ibex::formatting::StdoutSink* sink_;
};

// Captures the evaluator's stdout at the stream level (see StdoutSink for why
// file descriptor 1 is never redirected).
class StdoutCapture {
   public:
    StdoutCapture()
        : buffer_(sink_),
          previous_buffer_(redirect_cout(&buffer_)),
          previous_sink_(ibex::formatting::install_stdout_sink(&sink_)) {}

    ~StdoutCapture() { restore(); }

    StdoutCapture(const StdoutCapture&) = delete;
    auto operator=(const StdoutCapture&) -> StdoutCapture& = delete;
    StdoutCapture(StdoutCapture&&) = delete;
    auto operator=(StdoutCapture&&) -> StdoutCapture& = delete;

    [[nodiscard]] auto take() -> std::string {
        restore();
        return sink_.take();
    }

   private:
    // Flushes what was written before the capture so it reaches the terminal,
    // then points std::cout at `buffer`.
    static auto redirect_cout(std::streambuf* buffer) -> std::streambuf* {
        static_cast<void>(std::fflush(stdout));
        std::cout.flush();
        return std::cout.rdbuf(buffer);
    }

    void restore() {
        if (!active_) {
            return;
        }
        std::cout.flush();
        static_cast<void>(ibex::formatting::install_stdout_sink(previous_sink_));
        std::cout.rdbuf(previous_buffer_);
        active_ = false;
    }

    ibex::formatting::StdoutSink sink_;
    SinkStreambuf buffer_;
    std::streambuf* previous_buffer_ = nullptr;
    ibex::formatting::StdoutSink* previous_sink_ = nullptr;
    bool active_ = true;
};

auto error_from_output(std::string output) -> std::string {
    const auto start = output.rfind("error: ");
    if (start == std::string::npos) {
        return output;
    }
    output.erase(0, start + std::string_view("error: ").size());
    if (const auto end = output.find('\n'); end != std::string::npos) {
        output.erase(end);
    }
    return output;
}

}  // namespace

class ReplSession::Impl {
   public:
    Impl(ReplConfig session_config, runtime::ExternRegistry& extern_registry)
        : config(std::move(session_config)),
          registry(&extern_registry),
          tables(build_builtin_tables()) {}

    ReplConfig config;
    runtime::ExternRegistry* registry;
    runtime::TableRegistry tables;
    LazyTableRegistry lazy_tables;
    runtime::ScalarRegistry scalars;
    ColumnRegistry columns;
    ModelRegistry models;
    FunctionRegistry functions;
    CompileTimeListRegistry compile_time_lists;
    ExternDeclRegistry extern_decls;
    FunctionSourceRegistry function_sources;
    DeclarationDocRegistry declaration_docs;
    ImportRegistry imports;
    parser::UsingScope usings;
    robin_hood::unordered_set<std::string> loaded_plugins;
    // Declared last so resources close first when the session ends.
    ResourceRegistry resources;
};

ReplSession::ReplSession(const ReplConfig& config, runtime::ExternRegistry& registry)
    : impl_(std::make_unique<Impl>(config, registry)) {}

ReplSession::~ReplSession() = default;
ReplSession::ReplSession(ReplSession&&) noexcept = default;
auto ReplSession::operator=(ReplSession&&) noexcept -> ReplSession& = default;

auto ReplSession::execute(std::string_view source) -> ExecutionResult {
    return execute(source, ExecuteOptions{});
}

namespace {

/// Binds a ReplSession call's own tables and scalars for its duration (see
/// ReplSession::ExecuteOptions) and puts the session back afterwards. A name
/// lives in one registry, so a call binding shadows whatever the session holds
/// under that name, in any registry, and the session's binding returns after.
class CallBindings {
   public:
    CallBindings(runtime::TableRegistry& tables, LazyTableRegistry& lazy_tables,
                 runtime::ScalarRegistry& scalars, ColumnRegistry& columns,
                 runtime::TableRegistry call_tables, runtime::ScalarRegistry call_scalars,
                 ColumnRegistry call_series, const DeclaredSchemas& call_declared)
        : tables_(&tables), lazy_tables_(&lazy_tables), scalars_(&scalars), columns_(&columns) {
        for (auto& [name, table] : call_tables) {
            shadow(name);
            bound_tables_.emplace_back(name, identity(table));
            if (const auto it = call_declared.find(name);
                it != call_declared.end() && it->second != nullptr) {
                lazy_tables_->declared.insert_or_assign(name, it->second);
            }
            tables_->insert_or_assign(name, std::move(table));
        }
        for (auto& [name, value] : call_scalars) {
            shadow(name);
            bound_scalars_.emplace_back(name, value);
            scalars_->insert_or_assign(name, std::move(value));
        }
        for (auto& [name, values] : call_series) {
            shadow(name);
            bound_series_.emplace_back(name, identity(values));
            columns_->insert_or_assign(name, std::move(values));
        }
    }
    CallBindings(const CallBindings&) = delete;
    auto operator=(const CallBindings&) -> CallBindings& = delete;
    CallBindings(CallBindings&&) = delete;
    auto operator=(CallBindings&&) -> CallBindings& = delete;

    ~CallBindings() {
        try {
            put_back();
        } catch (...) {
            // Only an allocation can fail here; the call's bindings then stay.
            static_cast<void>(std::fputs(
                "ibex: could not restore the session's bindings after a call\n", stderr));
        }
    }

   private:
    /// A binding the call left alone is removed; one it replaced stays.
    void put_back() {
        for (const auto& [name, column] : bound_tables_) {
            if (const auto it = tables_->find(name);
                it != tables_->end() && identity(it->second) == column) {
                tables_->erase(it);
                lazy_tables_->declared.erase(name);
                restore(name);
            }
        }
        for (const auto& [name, value] : bound_scalars_) {
            if (const auto it = scalars_->find(name);
                it != scalars_->end() && it->second == value) {
                scalars_->erase(it);
                restore(name);
            }
        }
        for (const auto& [name, values] : bound_series_) {
            if (const auto it = columns_->find(name);
                it != columns_->end() && identity(it->second) == values) {
                columns_->erase(it);
                restore(name);
            }
        }
    }

    struct Shadowed {
        std::optional<runtime::Table> table;
        std::optional<runtime::LazyTablePtr> lazy;
        std::shared_ptr<const ir::SchemaInfo> declared;
        std::optional<runtime::ScalarValue> scalar;
        std::optional<runtime::ColumnValue> column;
    };

    /// The storage of a table's first column: shared, so a binding the call
    /// did not touch still holds it, and a rebinding almost never does.
    static auto identity(const runtime::Table& table) -> const void* {
        return table.columns.empty() ? static_cast<const void*>(&table)
                                     : static_cast<const void*>(table.columns.front().column.get());
    }

    /// The storage of a Series, which moving it leaves in place.
    static auto identity(const runtime::ColumnValue& values) -> const void* {
        return std::visit(
            []<typename Col>(const Col& column) -> const void* {
                if constexpr (std::is_same_v<Col, Column<std::string>>) {
                    return column.offsets_buffer_data();
                } else if constexpr (std::is_same_v<Col, Column<Categorical>>) {
                    return column.codes_buffer_data();
                } else {
                    return column.buffer_data();
                }
            },
            values);
    }

    void shadow(const std::string& name) {
        Shadowed saved;
        if (const auto it = tables_->find(name); it != tables_->end()) {
            saved.table = std::move(it->second);
            tables_->erase(it);
        }
        if (const auto it = lazy_tables_->find(name); it != lazy_tables_->end()) {
            saved.lazy = std::move(it->second);
            lazy_tables_->erase(it);
        }
        if (const auto it = lazy_tables_->declared.find(name); it != lazy_tables_->declared.end()) {
            saved.declared = std::move(it->second);
            lazy_tables_->declared.erase(it);
        }
        if (const auto it = scalars_->find(name); it != scalars_->end()) {
            saved.scalar = std::move(it->second);
            scalars_->erase(it);
        }
        if (const auto it = columns_->find(name); it != columns_->end()) {
            saved.column = std::move(it->second);
            columns_->erase(it);
        }
        shadowed_.insert_or_assign(name, std::move(saved));
    }

    void restore(const std::string& name) {
        const auto it = shadowed_.find(name);
        if (it == shadowed_.end()) {
            return;
        }
        auto& saved = it->second;
        if (saved.table.has_value()) {
            tables_->insert_or_assign(name, std::move(*saved.table));
        }
        if (saved.lazy.has_value()) {
            lazy_tables_->insert_or_assign(name, std::move(*saved.lazy));
        }
        if (saved.declared != nullptr) {
            lazy_tables_->declared.insert_or_assign(name, std::move(saved.declared));
        }
        if (saved.scalar.has_value()) {
            scalars_->insert_or_assign(name, std::move(*saved.scalar));
        }
        if (saved.column.has_value()) {
            columns_->insert_or_assign(name, std::move(*saved.column));
        }
    }

    runtime::TableRegistry* tables_;
    LazyTableRegistry* lazy_tables_;
    runtime::ScalarRegistry* scalars_;
    ColumnRegistry* columns_;
    std::vector<std::pair<std::string, const void*>> bound_tables_;
    std::vector<std::pair<std::string, runtime::ScalarValue>> bound_scalars_;
    std::vector<std::pair<std::string, const void*>> bound_series_;
    robin_hood::unordered_map<std::string, Shadowed> shadowed_;
};

/// Sets the thread's render flag for one execution.
class RenderScope {
   public:
    explicit RenderScope(bool render, bool plan_tables)
        : previous_(render_results()), previous_plan_(plan_table_expressions()) {
        render_results() = render;
        plan_table_expressions() = plan_tables;
    }
    RenderScope(const RenderScope&) = delete;
    auto operator=(const RenderScope&) -> RenderScope& = delete;
    RenderScope(RenderScope&&) = delete;
    auto operator=(RenderScope&&) -> RenderScope& = delete;
    ~RenderScope() {
        render_results() = previous_;
        plan_table_expressions() = previous_plan_;
    }

   private:
    bool previous_;
    bool previous_plan_;
};

}  // namespace

auto ReplSession::execute(std::string_view source, ExecuteOptions options) -> ExecutionResult {
    ExecutionResult result;
    const std::string normalized = normalize_input(source);
    auto parsed = parser::parse(normalized);
    if (!parsed) {
        result.error = parsed.error().message;
        result.error_line = parsed.error().line;
        result.error_column = parsed.error().column;
        return result;
    }

    const auto comments = collect_script_comment_lines(normalized);
    const auto doc_comment_groups = build_statement_comment_groups(parsed->statements, comments);
    const std::scoped_lock lock(execution_capture_mutex());
    const CallBindings call_bindings(impl_->tables, impl_->lazy_tables, impl_->scalars,
                                     impl_->columns, std::move(options.tables),
                                     std::move(options.scalars), std::move(options.series),
                                     options.declared);
    const RenderScope render(options.render, options.plan_table_expressions);
    StdoutCapture capture;
    active_execution_result() = &result;
    // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions)
    struct ChunkSinkScope {
        ~ChunkSinkScope() { result_chunk_sink() = {}; }
    } const chunk_sink_scope;
    if (options.chunk_sink) {
        result_chunk_sink() = {.sink = &options.chunk_sink, .batch = &parsed->statements};
    }
    bool ok = execute_statements(
        parsed->statements, impl_->tables, impl_->lazy_tables, impl_->scalars, impl_->columns,
        impl_->models, impl_->functions, impl_->compile_time_lists, impl_->extern_decls,
        *impl_->registry, impl_->resources, impl_->config.plugin_search_paths,
        impl_->loaded_plugins, impl_->config.import_search_paths, nullptr, &doc_comment_groups,
        &impl_->function_sources, &impl_->declaration_docs, &impl_->imports, normalized,
        &impl_->usings);
    active_execution_result() = nullptr;
    // A last value no planned query streamed (an eager path, a scalar-free
    // table literal) reaches the sink whole.
    if (ok && options.chunk_sink && !result_chunk_sink().used && result.table.has_value()) {
        result.tables.clear();
        if (result.table->rows() > 0) {
            if (auto sent = options.chunk_sink(std::move(*result.table)); !sent.has_value()) {
                ibex::formatting::print("error: {}\n", sent.error());
                ok = false;
            }
        }
        result.table.reset();
    } else if (options.chunk_sink) {
        result.tables.clear();
        result.table.reset();
    }
    std::string output = capture.take();
    result.ok = ok;
    if (!ok) {
        result.error = error_from_output(output);
        if (result.error.empty()) {
            result.error = "query execution failed";
        }
        // The error is reported in `error`, not again in the output.
        if (const auto start = output.rfind("error: "); start != std::string::npos) {
            const auto end = output.find('\n', start);
            output.erase(start, end == std::string::npos ? std::string::npos : end - start + 1);
        }
    }
    result.output = std::move(output);
    return result;
}

auto ReplSession::environment() const -> std::vector<EnvironmentTable> {
    std::vector<EnvironmentTable> result;
    result.reserve(impl_->tables.size() + impl_->lazy_tables.size());
    for (const auto& [name, table] : impl_->tables) {
        if (is_plan_alias(name)) {
            continue;
        }
        EnvironmentTable entry{.name = name, .columns = {}, .rows = table.rows()};
        entry.columns.reserve(table.columns.size());
        for (const auto& column : table.columns) {
            entry.columns.emplace_back(column.name, column_type_name(*column.column));
        }
        result.push_back(std::move(entry));
    }
    for (const auto& [name, table] : impl_->lazy_tables) {
        if (is_plan_alias(name)) {
            continue;
        }
        EnvironmentTable entry{.name = name, .columns = {}, .rows = table->rows(), .lazy = true};
        entry.columns.reserve(table->schema().columns.size());
        for (const auto& column : table->schema().columns) {
            entry.columns.emplace_back(column.name, column_type_name(*column.column));
        }
        result.push_back(std::move(entry));
    }
    // A plan binding has run nothing, so it reports no row count at all.
    for (const auto& [name, binding] : impl_->lazy_tables.plans) {
        EnvironmentTable entry{
            .name = name, .columns = {}, .rows = std::nullopt, .lazy = true, .plan = true};
        entry.columns.reserve(binding.schema.fields().size());
        for (const auto& field : binding.schema.fields()) {
            entry.columns.emplace_back(field.name, schema_field_type_name(field));
        }
        result.push_back(std::move(entry));
    }
    std::ranges::sort(result, {}, &EnvironmentTable::name);
    return result;
}

auto ReplSession::erase(std::string_view name) -> bool {
    const std::string key(name);
    // What the program stated about a table goes with it, whichever registry
    // holds the table.
    impl_->lazy_tables.declared.erase(key);
    return impl_->tables.erase(key) != 0 || impl_->lazy_tables.erase(key) != 0 ||
           impl_->scalars.erase(key) != 0 || impl_->columns.erase(key) != 0 ||
           impl_->models.erase(key) != 0 || impl_->functions.erase(key) != 0 ||
           impl_->compile_time_lists.erase(key) != 0 || impl_->extern_decls.erase(key) != 0 ||
           impl_->resources.erase(key) != 0;
}

auto ReplSession::has_table(std::string_view name) const -> bool {
    const std::string key(name);
    return impl_->tables.contains(key) || impl_->lazy_tables.contains(key) ||
           impl_->lazy_tables.plans.contains(key);
}

auto ReplSession::lazy_source(std::string_view name) const -> const runtime::LazyTable* {
    const auto it = impl_->lazy_tables.find(std::string(name));
    return it != impl_->lazy_tables.end() ? it->second.get() : nullptr;
}

auto ReplSession::table_binding(std::string_view name)
    -> std::expected<runtime::Table, std::string> {
    const std::string key(name);
    if (const auto it = impl_->tables.find(key); it != impl_->tables.end()) {
        return it->second;
    }
    if (const auto it = impl_->lazy_tables.find(key); it != impl_->lazy_tables.end()) {
        return it->second->materialize(command_exec());
    }
    if (impl_->lazy_tables.plans.contains(key)) {
        // Run it the way a statement reading the name would.
        ExecuteOptions options;
        options.render = false;
        auto result = execute(key + ";", std::move(options));
        if (!result.ok || !result.table.has_value()) {
            return std::unexpected(result.ok ? "plan '" + key + "' produced no table"
                                             : result.error);
        }
        return std::move(*result.table);
    }
    return std::unexpected("session has no table binding named '" + key + "'");
}

auto ReplSession::infer_schema(std::string_view expression, const runtime::ScalarRegistry& scalars,
                               const SeriesRegistry& series) const
    -> std::optional<ir::SchemaInfo> {
    auto parsed = parser::parse(normalize_input(expression));
    if (!parsed.has_value() || parsed->statements.size() != 1) {
        return std::nullopt;
    }
    const auto* statement = std::get_if<parser::ExprStmt>(&parsed->statements.front());
    if (statement == nullptr || statement->expr == nullptr) {
        return std::nullopt;
    }
    const auto reach =
        bindings_in_reach(*statement->expr, impl_->tables, impl_->lazy_tables, impl_->functions);
    parser::LowerContext context = build_lower_context(
        reach.tables, reach.lazy_tables, impl_->scalars, impl_->columns, impl_->models,
        impl_->functions, impl_->compile_time_lists, impl_->extern_decls);
    for (const auto& [name, value] : scalars) {
        context.lexical_names.insert(name);
    }
    for (const auto& [name, values] : series) {
        context.lexical_names.insert(name);
    }
    context.series_values = [&series, session = std::move(context.series_values)](
                                const std::string& name) -> ir::ValueListPtr {
        const auto it = series.find(name);
        return it != series.end() ? value_list_of(it->second) : session(name);
    };
    auto lowered = parser::lower_expr(*statement->expr, context);
    if (!lowered.has_value() || lowered.value() == nullptr) {
        return std::nullopt;
    }
    lowered.value() = runtime::bind_plan_constants(std::move(lowered.value()), scalars);
    auto schema = ir::infer_schema(*lowered.value(), context.source_schemas);
    if (!schema.is_known()) {
        return std::nullopt;
    }
    return schema;
}

auto line_editing::verbose() -> bool {
    return verbose_logging.load(std::memory_order_relaxed);
}

}  // namespace ibex::repl
