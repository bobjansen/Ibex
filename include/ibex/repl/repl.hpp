// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/schema.hpp>
#include <ibex/parser/ast.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <cstddef>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <robin_hood.h>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace ibex::repl {

/// What a host declares about the tables it binds by name -- an Arrow
/// schema's `nullable=False` fields, the schema of the plan that made a
/// table -- as opposed to what their data happens to hold. The no-answer
/// check proves a column never null only where the declaration and the data
/// agree (`ir::SchemaInfo::declared`); a table with no entry proves nothing.
using DeclaredSchemas = std::map<std::string, std::shared_ptr<const ir::SchemaInfo>, std::less<>>;

/// Series bindings by name: whole columns without nulls.
using SeriesRegistry = robin_hood::unordered_map<std::string, runtime::ColumnValue>;

/// Configuration for the REPL session.
struct ReplConfig {
    bool verbose = false;
    /// Print `planner: whole-script` / `planner: statements (<reason>)` to
    /// stderr per script. Deliberately NOT folded into `verbose`, which also
    /// enables REPL diagnostic logging: the benchmark harness reads this line
    /// to record which engine path it measured, and must not pay for logging
    /// someone later adds to a hot path.
    bool report_planner = false;
    std::string prompt = "ibex> ";
    bool persistent_history = true;
    /// History file used when readline is available. Empty means
    /// `$IBEX_HISTORY_FILE`, then `$HOME/.ibex_history` where possible.
    std::string history_path;
    /// Maximum number of entries kept in the persistent history file.
    std::size_t history_limit = 10000;
    /// Directories searched (in order) for plugin shared libraries (*.so).
    /// When a script declares `extern fn foo(...) from "bar.hpp"`, the REPL
    /// looks for `bar.so` in each of these directories and loads it via dlopen.
    std::vector<std::string> plugin_search_paths;
    /// Directories searched (in order) for library stub files (<name>.ibex).
    /// Used by `import "name";` declarations.  When empty, the plugin_search_paths
    /// are used as a fallback so that plugins and their accompanying .ibex stubs
    /// can live in the same directory.
    std::vector<std::string> import_search_paths;
};

/// A structured value produced by evaluating an expression in a REPL session.
/// Terminal callers continue to use the existing formatter; programmatic
/// callers (such as the local UI server) can render tables themselves.
struct ExecutionResult {
    bool ok = false;
    /// The last value the execution produced is in exactly one of `table` and
    /// `scalar` (neither when it produced none): a later scalar clears an
    /// earlier table, and vice versa.
    std::optional<runtime::Table> table;
    /// Every table rendered by this execution, in statement order.
    std::vector<runtime::Table> tables;
    std::optional<runtime::ScalarValue> scalar;
    /// The last value came from a standalone call to a streaming table consumer.
    bool table_sink_result = false;
    /// Everything the execution wrote to stdout: `print(...)` output, warnings,
    /// and (when rendering) the formatted results -- but not the error, which
    /// is in `error`.
    std::string output;
    std::string error;
    std::optional<std::size_t> error_line;
    std::optional<std::size_t> error_column;
};

struct EnvironmentTable {
    std::string name;
    std::vector<std::pair<std::string, std::string>> columns;
    /// Absent for a plan binding: it has run nothing, so it has no row count
    /// to report. A lazy source knows its rows from the source's metadata.
    std::optional<std::size_t> rows;
    bool lazy = false;
    /// A `let` of a table expression held as its plan (lazy as well).
    bool plan = false;
};

/// Stateful programmatic facade over the same evaluator used by an interactive
/// REPL. Each instance owns its bindings, while the supplied extern registry
/// and configuration retain the normal plugin/import behavior.
class ReplSession {
   public:
    ReplSession(const ReplConfig& config, runtime::ExternRegistry& registry);
    ~ReplSession();
    ReplSession(ReplSession&&) noexcept;
    auto operator=(ReplSession&&) noexcept -> ReplSession&;
    ReplSession(const ReplSession&) = delete;
    auto operator=(const ReplSession&) -> ReplSession& = delete;

    /// How one `execute` call runs.
    struct ExecuteOptions {
        /// Tables, scalars and Series visible to this call only: bound under their
        /// names for its duration, shadowing any session binding of the same
        /// name, and removed again afterwards -- unless the call itself rebinds
        /// the name, in which case its binding stays.
        runtime::TableRegistry tables;
        runtime::ScalarRegistry scalars;
        SeriesRegistry series;
        /// What the caller declares about `tables`, by name (see
        /// `DeclaredSchemas`): bound and removed with them.
        DeclaredSchemas declared;
        /// Format each value to text as the terminal REPL does. A caller that
        /// reads `ExecutionResult::table` / `scalar` itself can skip it.
        bool render = true;
        /// Execute table expressions with the script planner's deferred and
        /// streaming scans, as a script does. Statements still run in order and
        /// retain bindings. False decodes each lazy source a statement reads
        /// whole, into one chunk.
        bool plan_table_expressions = true;
        /// When set, the result of the source's last statement goes here, as
        /// it is produced, instead of into `ExecutionResult::table`: chunk by
        /// chunk when the statement is a table expression the planner runs,
        /// otherwise whole in one call. The sink runs on the calling thread.
        runtime::TableChunkSink chunk_sink;
    };

    [[nodiscard]] auto execute(std::string_view source) -> ExecutionResult;
    [[nodiscard]] auto execute(std::string_view source, ExecuteOptions options) -> ExecutionResult;
    [[nodiscard]] auto environment() const -> std::vector<EnvironmentTable>;
    [[nodiscard]] auto erase(std::string_view name) -> bool;

    /// Whether `name` is bound to a table. Neither decodes a lazy binding nor
    /// runs a plan binding, unlike `table_binding`.
    [[nodiscard]] auto has_table(std::string_view name) const -> bool;

    /// The source `name` is bound to lazily, such as a Parquet file, or null. Its
    /// schema, row count and column statistics are known without decoding it.
    /// Valid until the session next executes something or erases the name.
    [[nodiscard]] auto lazy_source(std::string_view name) const -> const runtime::LazyTable*;

    /// The table bound to `name`, decoding a lazy binding in full.
    [[nodiscard]] auto table_binding(std::string_view name)
        -> std::expected<runtime::Table, std::string>;

    /// The schema of one expression, inferred by lowering it against the
    /// session's bindings without running it. Nullopt when it does not lower
    /// or the schema is not fully known. `scalars` are bindings the caller
    /// will pass to the call that runs it (they are not columns); their types,
    /// and which of them are null, count towards the result. So is `series`.
    [[nodiscard]] auto infer_schema(std::string_view expression,
                                    const runtime::ScalarRegistry& scalars = {},
                                    const SeriesRegistry& series = {}) const
        -> std::optional<ir::SchemaInfo>;

   private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

/// Run the interactive REPL loop.
///
/// Reads lines from stdin, parses and evaluates them.
void run(const ReplConfig& config, runtime::ExternRegistry& registry);

/// Execute a script in a fresh REPL context (useful for tests).
[[nodiscard]] auto execute_script(std::string_view source, runtime::ExternRegistry& registry)
    -> bool;

/// Execute a script with the same plugin / import search paths the
/// interactive REPL would use. Lets non-interactive callers (`ibex_eval`)
/// run scripts that declare `extern fn ... from "csv.hpp"` etc., and use
/// the REPL's full vocabulary including model accessors.
[[nodiscard]] auto execute_script(std::string_view source, runtime::ExternRegistry& registry,
                                  const ReplConfig& config) -> bool;

/// Execute an Ibex script file by path. The whole file is parsed at once, so
/// statements may span multiple physical lines (e.g. a multi-line `model { ... }`
/// clause). Honors the config's plugin / import search paths. Returns false if
/// the file cannot be read or a statement fails.
[[nodiscard]] auto run_file(const std::string& path, const ReplConfig& config,
                            runtime::ExternRegistry& registry) -> bool;

/// The calls in `plan` that have no answer and state no fallback (SPEC.md 7.1),
/// one per line; empty when there are none. `tables` gives the sources'
/// schemas, with the nullability a materialized table proves. For callers that
/// lower and interpret a plan themselves rather than through a session.
/// `declared` says what the caller states about those tables: their data
/// alone proves nothing.
[[nodiscard]] auto no_answer_error(const ir::Node& plan, const runtime::TableRegistry& tables,
                                   const DeclaredSchemas& declared = {}) -> std::string;

/// As `no_answer_error`, for a whole program rather than one lowered plan: the
/// program is lowered as a script, so the check sees each statement's plan
/// before the optimizer fuses a filter into the operator above it. For callers
/// that evaluate a program through `parser::lower` (it has no such check).
[[nodiscard]] auto script_no_answer_error(const parser::Program& program,
                                          const runtime::TableRegistry& tables,
                                          const DeclaredSchemas& declared = {}) -> std::string;

/// What `plan` states about its result, from what `declared` states about
/// the `tables` it reads and never from their data: the declaration for a
/// caller that binds the result by name and checks later plans against it.
/// nullptr when the plan's schema is not known.
[[nodiscard]] auto stated_table_schema(const ir::Node& plan, const runtime::TableRegistry& tables,
                                       const DeclaredSchemas& declared = {})
    -> std::shared_ptr<const ir::SchemaInfo>;

/// Normalize a single REPL input line (e.g., inject implicit semicolon).
[[nodiscard]] auto normalize_input(std::string_view input) -> std::string;

}  // namespace ibex::repl
