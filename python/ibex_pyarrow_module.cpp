// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/interop/arrow_c_data.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>

#include <charconv>
#include <chrono>
#include <stdexcept>

#include "ibex/core/time.hpp"
#include "polars_regex.hpp"
#ifdef IBEX_HAS_PARQUET_BACKEND
#include <ibex/parquet/backend.hpp>
#endif
#include <ibex/parser/ast.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/repl/plugin_loader.hpp>
#include <ibex/repl/repl.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/like.hpp>
#include <ibex/runtime/regex.hpp>
#include <ibex/runtime/safe_arith.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <Python.h>

#include <datetime.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <exception>
#include <expected>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <robin_hood.h>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace {

template <typename Temporal, typename Rep>
void register_temporal_ticks(ibex::runtime::ExternRegistry& externs, const char* name,
                             Rep Temporal::* member) {
    externs.register_column(
        name, ibex::ScalarKind::Int,
        [member](const ibex::runtime::ExternArgs& args,
                 std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
            auto values = args.column_as<Temporal>(0);
            if (!values)
                return std::unexpected(values.error());
            if ((*values)->size() != rows)
                return std::unexpected("temporal column length mismatch");
            ibex::Column<std::int64_t> ticks;
            ticks.reserve(rows);
            for (const auto& value : (*values)->span())
                ticks.push_back(value.*member);
            const auto* validity = args.column_validity(0);
            return ibex::runtime::ExternColumn{
                .column = std::move(ticks),
                .validity = validity ? std::optional{*validity} : std::nullopt};
        },
        true);
}

void register_first_party_backends(ibex::runtime::ExternRegistry& externs) {
#ifdef IBEX_HAS_PARQUET_BACKEND
    ibex::parquet::register_backend(externs);
    register_temporal_ticks(externs, "__ibex_timestamp_ticks", &ibex::Timestamp::nanos);
#endif
    register_temporal_ticks(externs, "__ibex_date_days", &ibex::Date::days);
}

enum class ImportedColumnKind : std::uint8_t {
    Bool,
    Int64,
    Float64,
    String,
};

class OwnedPyObject {
   public:
    OwnedPyObject() = default;
    explicit OwnedPyObject(PyObject* value) : value_(value) {}
    OwnedPyObject(const OwnedPyObject&) = delete;
    auto operator=(const OwnedPyObject&) -> OwnedPyObject& = delete;
    OwnedPyObject(OwnedPyObject&& other) noexcept : value_(std::exchange(other.value_, nullptr)) {}
    auto operator=(OwnedPyObject&& other) noexcept -> OwnedPyObject& {
        if (this == &other) {
            return *this;
        }
        Py_XDECREF(value_);
        value_ = std::exchange(other.value_, nullptr);
        return *this;
    }
    ~OwnedPyObject() { Py_XDECREF(value_); }

    [[nodiscard]] auto get() const noexcept -> PyObject* { return value_; }
    [[nodiscard]] explicit operator bool() const noexcept { return value_ != nullptr; }

   private:
    PyObject* value_ = nullptr;
};

struct ExportedArrowCapsules {
    PyObject* schema_capsule = nullptr;
    PyObject* array_capsule = nullptr;

    ExportedArrowCapsules() = default;
    ExportedArrowCapsules(const ExportedArrowCapsules&) = delete;
    auto operator=(const ExportedArrowCapsules&) -> ExportedArrowCapsules& = delete;
    ExportedArrowCapsules(ExportedArrowCapsules&& other) noexcept
        : schema_capsule(std::exchange(other.schema_capsule, nullptr)),
          array_capsule(std::exchange(other.array_capsule, nullptr)) {}
    auto operator=(ExportedArrowCapsules&& other) noexcept -> ExportedArrowCapsules& {
        if (this == &other) {
            return *this;
        }
        Py_XDECREF(array_capsule);
        Py_XDECREF(schema_capsule);
        schema_capsule = std::exchange(other.schema_capsule, nullptr);
        array_capsule = std::exchange(other.array_capsule, nullptr);
        return *this;
    }

    ~ExportedArrowCapsules() {
        Py_XDECREF(array_capsule);
        Py_XDECREF(schema_capsule);
    }
};

// ── Python UDFs: column functions backed by a Python callable ────────────────
//
// A UDF is registered as a column function (SPEC.md Section 11.3) under a name
// the caller chose, `__ibex_udf_<id>`. Its column arguments cross as
// pyarrow.Arrays and its result comes back through Arrow. The query runs with
// the GIL released (`run_without_gil`); each call takes it.

/// A strong reference to a Python object that can be dropped on any thread:
/// the registry that holds it may be destroyed without the GIL.
class SharedPyRef {
   public:
    explicit SharedPyRef(PyObject* object) : object_(object) { Py_XINCREF(object_); }
    SharedPyRef(const SharedPyRef&) = delete;
    auto operator=(const SharedPyRef&) -> SharedPyRef& = delete;
    SharedPyRef(SharedPyRef&&) = delete;
    auto operator=(SharedPyRef&&) -> SharedPyRef& = delete;
    ~SharedPyRef() {
        if (object_ == nullptr || Py_IsInitialized() == 0) {
            return;
        }
        const PyGILState_STATE gil = PyGILState_Ensure();
        Py_DECREF(object_);
        PyGILState_Release(gil);
    }
    [[nodiscard]] auto get() const noexcept -> PyObject* { return object_; }

   private:
    PyObject* object_ = nullptr;
};

/// The first Python exception a UDF raised during a query, kept to re-raise
/// once the query stops. Touched only with the GIL held.
/// Set on a thread while it runs Python on behalf of a native query: a UDF
/// call or a streamed batch callback. Such Python must not start another
/// query: it would wait for the turn its own query holds.
thread_local bool in_query_callback = false;

/// Marks the current thread as running Python inside a native query.
class QueryCallbackScope {
   public:
    QueryCallbackScope() : outer_(std::exchange(in_query_callback, true)) {}
    QueryCallbackScope(const QueryCallbackScope&) = delete;
    auto operator=(const QueryCallbackScope&) -> QueryCallbackScope& = delete;
    QueryCallbackScope(QueryCallbackScope&&) = delete;
    auto operator=(QueryCallbackScope&&) -> QueryCallbackScope& = delete;
    ~QueryCallbackScope() { in_query_callback = outer_; }

   private:
    bool outer_;
};

/// One native query at a time in this process. The runtime keeps a single
/// live query (query_lease.hpp), but the planned script path does not pass
/// through that lease, and the GIL is released while a query runs, so this
/// turn is what makes a second thread's query wait for the first, as it did
/// while the GIL was held. Take it only with the GIL released. From inside a
/// query's own callback it is refused (`nested()`) rather than waited for.
class QueryTurn {
   public:
    QueryTurn() : nested_(in_query_callback) {
        if (!nested_) {
            lock_ = std::unique_lock<std::mutex>(mutex());
        }
    }
    [[nodiscard]] auto nested() const -> bool { return nested_; }
    static constexpr const char* kNestedMessage =
        "an Ibex query cannot start inside a Python function that a running query called "
        "(a UDF or a batch callback)";

   private:
    static auto mutex() -> std::mutex& {
        static std::mutex query_mutex;
        return query_mutex;
    }
    bool nested_;
    std::unique_lock<std::mutex> lock_;
};

class UdfErrors {
   public:
    UdfErrors() = default;
    UdfErrors(const UdfErrors&) = delete;
    auto operator=(const UdfErrors&) -> UdfErrors& = delete;
    UdfErrors(UdfErrors&&) = delete;
    auto operator=(UdfErrors&&) -> UdfErrors& = delete;
    ~UdfErrors() { clear(); }

    /// Take the pending Python error; a later one is dropped.
    void record() {
        if (type_ == nullptr) {
            // PyErr_Fetch, not PyErr_GetRaisedException: the wheel supports 3.11.
            PyErr_Fetch(&type_, &value_, &traceback_);
        } else {
            PyErr_Clear();
        }
    }
    /// Set the recorded error as the current Python error; true when there was one.
    auto restore() -> bool {
        if (type_ == nullptr) {
            return false;
        }
        PyErr_Restore(std::exchange(type_, nullptr), std::exchange(value_, nullptr),
                      std::exchange(traceback_, nullptr));
        return true;
    }
    void clear() {
        if (type_ == nullptr && value_ == nullptr && traceback_ == nullptr) {
            return;
        }
        if (Py_IsInitialized() == 0) {
            return;
        }
        const PyGILState_STATE gil = PyGILState_Ensure();
        Py_XDECREF(std::exchange(type_, nullptr));
        Py_XDECREF(std::exchange(value_, nullptr));
        Py_XDECREF(std::exchange(traceback_, nullptr));
        PyGILState_Release(gil);
    }

   private:
    PyObject* type_ = nullptr;
    PyObject* value_ = nullptr;
    PyObject* traceback_ = nullptr;
};

/// One registered UDF: its callable, result kind, whether it is elementwise
/// (it may be called per range, concurrently), and its error holder.
struct UdfSlot {
    std::shared_ptr<SharedPyRef> callable;
    ibex::ScalarKind kind = ibex::ScalarKind::Double;
    bool elementwise = false;
    std::shared_ptr<UdfErrors> errors;
};

/// A UDF as a call passes it: its name and slot.
struct PythonUdf {
    std::string name;
    UdfSlot slot;
    ibex::runtime::ExternColumnFn native_function;
};

/// Defined with the rest of the UDF bridge, below the Arrow helpers it uses.
auto register_udfs(std::vector<PythonUdf>& udfs, ibex::runtime::ExternRegistry& externs,
                   std::map<std::string, UdfSlot>* bound = nullptr)
    -> std::expected<void, std::string>;

struct SessionState {
    SessionState() { register_first_party_backends(externs); }

    ibex::runtime::TableRegistry tables;
    /// What the session's tables declare: each `let` the schema its plan
    /// states (`ibex::repl::stated_table_schema`).
    ibex::repl::DeclaredSchemas declared;
    robin_hood::unordered_set<std::string> table_externs;
    robin_hood::unordered_set<std::string> sink_externs;
    ibex::runtime::ExternRegistry externs;
    robin_hood::unordered_set<std::string> loaded_plugins;
    std::vector<std::string> plugin_paths;
    /// The extern declarations seen so far, kept alive for the lowerer: a
    /// column function's call is lowered by its declaration.
    std::map<std::string, std::unique_ptr<ibex::parser::ExternDecl>> extern_decls;
    /// UDFs registered in `externs`, by name: a name keeps its function.
    std::map<std::string, UdfSlot> udfs;
};

auto expand_first_party_imports(ibex::parser::Program program)
    -> std::expected<ibex::parser::Program, std::string> {
    ibex::parser::Program expanded;
    expanded.statements.reserve(program.statements.size() + 2);
    for (auto& statement : program.statements) {
        const auto* import = std::get_if<ibex::parser::ImportDecl>(&statement);
        if (import == nullptr) {
            expanded.statements.push_back(std::move(statement));
            continue;
        }
#ifdef IBEX_HAS_PARQUET_BACKEND
        if (import->name == "parquet") {
            auto declarations = ibex::parser::parse(
                "extern fn parquet::read(path: String) -> DataFrame from \"parquet.hpp\";"
                "extern fn parquet::write(df: DataFrame, path: String, compression: String = "
                "\"zstd\", "
                "compression_level: Int = 3, row_group_size: Int = 122880, "
                "statistics: Bool = true) -> Int from \"parquet.hpp\";");
            if (!declarations.has_value()) {
                return std::unexpected(declarations.error().format());
            }
            for (auto& declaration : declarations->statements) {
                expanded.statements.push_back(std::move(declaration));
            }
            continue;
        }
#endif
        return std::unexpected("import declarations are not supported by ibex_pyarrow: " +
                               import->name);
    }
    return expanded;
}

auto set_python_error_from_message(PyObject* exc_type, const std::string& message) -> PyObject* {
    PyErr_SetString(exc_type, message.c_str());
    return nullptr;
}

auto format_ibex_pyarrow_error(std::string_view stage, const std::string& message) -> std::string {
    return "ibex_pyarrow " + std::string(stage) + ": " + message;
}

auto current_python_error_message() -> std::string {
    PyObject* type_raw = nullptr;
    PyObject* value_raw = nullptr;
    PyObject* traceback_raw = nullptr;
    PyErr_Fetch(&type_raw, &value_raw, &traceback_raw);
    PyErr_NormalizeException(&type_raw, &value_raw, &traceback_raw);
    OwnedPyObject const type(type_raw);
    OwnedPyObject const value(value_raw);
    OwnedPyObject const traceback(traceback_raw);
    if (!value) {
        return "unknown Python error";
    }
    OwnedPyObject const text(PyObject_Str(value.get()));
    if (!text.get()) {
        PyErr_Clear();
        return "unknown Python error";
    }
    const char* utf8 = PyUnicode_AsUTF8(text.get());
    if (utf8 == nullptr) {
        PyErr_Clear();
        return "unknown Python error";
    }
    return utf8;
}

auto capsule_destructor_name(const char* expected_name) -> const char* {
    return expected_name;
}

void schema_capsule_destructor(PyObject* capsule) {
    auto* schema = static_cast<ArrowSchema*>(
        PyCapsule_GetPointer(capsule, capsule_destructor_name("arrow_schema")));
    if (schema == nullptr) {
        PyErr_Clear();
        return;
    }
    ibex::interop::release_arrow_schema(schema);
    delete schema;
}

void array_capsule_destructor(PyObject* capsule) {
    auto* array = static_cast<ArrowArray*>(
        PyCapsule_GetPointer(capsule, capsule_destructor_name("arrow_array")));
    if (array == nullptr) {
        PyErr_Clear();
        return;
    }
    ibex::interop::release_arrow_array(array);
    delete array;
}

// Borrowed, not owned -- see the note on ribex.cpp's export_table_payload: the
// Arrow structures take their own shared owners, so the capsules outlive this
// call without the wrapper holding a reference of its own.
auto wrap_arrow_export(const std::shared_ptr<const ibex::runtime::Table>& table)
    -> std::expected<ExportedArrowCapsules, std::string> {
    auto schema = std::make_unique<ArrowSchema>();
    auto array = std::make_unique<ArrowArray>();
    auto exported = ibex::interop::export_table_to_arrow(table, array.get(), schema.get());
    if (!exported.has_value()) {
        return std::unexpected(exported.error());
    }

    ExportedArrowCapsules capsules;
    capsules.schema_capsule =
        PyCapsule_New(schema.release(), "arrow_schema", schema_capsule_destructor);
    if (capsules.schema_capsule == nullptr) {
        return std::unexpected("failed to create Arrow schema capsule");
    }

    capsules.array_capsule =
        PyCapsule_New(array.release(), "arrow_array", array_capsule_destructor);
    if (capsules.array_capsule == nullptr) {
        return std::unexpected("failed to create Arrow array capsule");
    }

    return capsules;
}

auto import_pyarrow_table(PyObject const* schema_capsule, PyObject const* array_capsule)
    -> PyObject* {
    PyObject* pyarrow = PyImport_ImportModule("pyarrow");
    if (pyarrow == nullptr) {
        return nullptr;
    }

    PyObject* record_batch_type = PyObject_GetAttrString(pyarrow, "RecordBatch");
    PyObject* table_type = PyObject_GetAttrString(pyarrow, "Table");
    Py_DECREF(pyarrow);
    if (record_batch_type == nullptr || table_type == nullptr) {
        Py_XDECREF(record_batch_type);
        Py_XDECREF(table_type);
        return nullptr;
    }

    PyObject* import_capsules = PyObject_GetAttrString(record_batch_type, "_import_from_c_capsule");
    if (import_capsules == nullptr) {
        Py_DECREF(record_batch_type);
        Py_DECREF(table_type);
        return nullptr;
    }

    PyObject* batch =
        PyObject_CallFunctionObjArgs(import_capsules, schema_capsule, array_capsule, nullptr);
    Py_DECREF(import_capsules);
    Py_DECREF(record_batch_type);
    if (batch == nullptr) {
        Py_DECREF(table_type);
        return nullptr;
    }

    PyObject* batches = PyList_New(1);
    if (batches == nullptr) {
        Py_DECREF(batch);
        Py_DECREF(table_type);
        return nullptr;
    }
    PyList_SET_ITEM(batches, 0, batch);

    PyObject* table = PyObject_CallMethod(table_type, "from_batches", "O", batches);
    Py_DECREF(table_type);
    if (table == nullptr) {
        Py_DECREF(batches);
        return nullptr;
    }
    Py_DECREF(batches);
    return table;
}

auto plugin_stem(const std::string& source_path) -> std::string {
    std::filesystem::path const p(source_path);
    return p.stem().string();
}

void session_capsule_destructor(PyObject* capsule) {
    auto const* session =
        static_cast<SessionState*>(PyCapsule_GetPointer(capsule, "ibex_pyarrow.session"));
    if (session == nullptr) {
        PyErr_Clear();
        return;
    }
    delete session;
}

// One loader for the REPL and the bridge: it knows each platform's plugin
// suffix and loader (dlopen, LoadLibrary).
using ibex::repl::PluginLoadStatus;
using ibex::repl::try_load_plugin;

auto load_source_plugins(const ibex::parser::Program& program,
                         const std::vector<std::string>& plugin_search_paths,
                         ibex::runtime::ExternRegistry& externs)
    -> std::expected<void, std::string> {
    robin_hood::unordered_set<std::string> loaded_plugins;
    for (const auto& stmt : program.statements) {
        if (const auto* decl = std::get_if<ibex::parser::ExternDecl>(&stmt)) {
            if (decl->source_path.empty()) {
                continue;
            }
            auto const stem = plugin_stem(decl->source_path);
            auto const result = try_load_plugin(stem, plugin_search_paths, loaded_plugins, externs);
            if (result.status == PluginLoadStatus::NotFound) {
                return std::unexpected("could not find plugin '" + stem + ".so' in search path");
            }
            if (result.status == PluginLoadStatus::LoadError) {
                return std::unexpected(result.message);
            }
            continue;
        }

        if (std::holds_alternative<ibex::parser::ImportDecl>(stmt)) {
            return std::unexpected(
                "ibex_pyarrow does not yet support import declarations; use explicit extern fn "
                "declarations with plugin_paths");
        }
    }
    return {};
}

auto register_extern_decl(const ibex::parser::ExternDecl& decl, SessionState& session)
    -> std::expected<void, std::string> {
    if (decl.return_type.kind == ibex::parser::Type::Kind::DataFrame ||
        decl.return_type.kind == ibex::parser::Type::Kind::TimeFrame) {
        session.table_externs.insert(decl.name);
    }
    if (!decl.params.empty() && decl.params[0].type.kind == ibex::parser::Type::Kind::DataFrame) {
        session.sink_externs.insert(decl.name);
    }
    if (decl.source_path.empty()) {
        return {};
    }
    auto const stem = plugin_stem(decl.source_path);
    auto const result =
        try_load_plugin(stem, session.plugin_paths, session.loaded_plugins, session.externs);
    if (result.status == PluginLoadStatus::NotFound) {
        return std::unexpected("could not find plugin '" + stem + ".so' in search path");
    }
    if (result.status == PluginLoadStatus::LoadError) {
        return std::unexpected(result.message);
    }
    return {};
}

auto session_from_capsule(PyObject* capsule) -> std::expected<SessionState*, std::string> {
    if (capsule == nullptr || capsule == Py_None) {
        return std::unexpected("'session' is required");
    }
    if (!PyCapsule_CheckExact(capsule)) {
        return std::unexpected("'session' must be an ibex_pyarrow session");
    }
    auto* session =
        static_cast<SessionState*>(PyCapsule_GetPointer(capsule, "ibex_pyarrow.session"));
    if (session == nullptr) {
        auto const message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message.empty() ? "invalid ibex_pyarrow session" : message);
    }
    return session;
}

auto eval_table_impl(const std::string& source, const ibex::runtime::TableRegistry& registry,
                     const ibex::repl::DeclaredSchemas& declared,
                     const ibex::runtime::ScalarRegistry& scalars,
                     const std::vector<std::string>& plugin_search_paths,
                     std::vector<PythonUdf>& udfs)
    -> std::expected<std::shared_ptr<const ibex::runtime::Table>, std::string> {
    auto parsed = ibex::parser::parse(source);
    if (!parsed.has_value()) {
        return std::unexpected(format_ibex_pyarrow_error("parse error", parsed.error().format()));
    }
    auto expanded = expand_first_party_imports(std::move(*parsed));
    if (!expanded.has_value()) {
        return std::unexpected(format_ibex_pyarrow_error("import error", expanded.error()));
    }

    ibex::runtime::ExternRegistry externs;
    register_first_party_backends(externs);
    if (auto registered = register_udfs(udfs, externs); !registered.has_value()) {
        return std::unexpected(format_ibex_pyarrow_error("udf error", registered.error()));
    }
    if (!plugin_search_paths.empty()) {
        auto loaded = load_source_plugins(*expanded, plugin_search_paths, externs);
        if (!loaded.has_value()) {
            return std::unexpected(format_ibex_pyarrow_error("plugin load error", loaded.error()));
        }
    }

    auto lowered = ibex::parser::lower(*expanded);
    if (!lowered.has_value()) {
        return std::unexpected(
            format_ibex_pyarrow_error("lowering error", lowered.error().message));
    }

    // `lower()` does not look for calls with no answer (`lower_script` does),
    // and its plan is already optimized: a bare `lag(y, 1)` must not reach the
    // interpreter through here, even where a fused operator has hidden it.
    if (const auto message = ibex::repl::script_no_answer_error(*expanded, registry, declared);
        !message.empty()) {
        return std::unexpected(format_ibex_pyarrow_error("lowering error", message));
    }

    auto evaluated = ibex::runtime::interpret(*lowered.value(), registry, &scalars, &externs);
    if (!evaluated.has_value()) {
        return std::unexpected(format_ibex_pyarrow_error("runtime error", evaluated.error()));
    }

    return std::make_shared<ibex::runtime::Table>(std::move(*evaluated));
}

auto merge_registries(const ibex::runtime::TableRegistry& base,
                      const ibex::runtime::TableRegistry& extra) -> ibex::runtime::TableRegistry {
    ibex::runtime::TableRegistry merged = base;
    for (const auto& [name, table] : extra) {
        merged.insert_or_assign(name, table);
    }
    return merged;
}

auto merge_scalars(const ibex::runtime::ScalarRegistry& base,
                   const ibex::runtime::ScalarRegistry& extra) -> ibex::runtime::ScalarRegistry {
    ibex::runtime::ScalarRegistry merged = base;
    for (const auto& [name, value] : extra) {
        merged.insert_or_assign(name, value);
    }
    return merged;
}

auto eval_table_in_session(SessionState& session, const std::string& source,
                           const ibex::runtime::TableRegistry& extra_tables,
                           const ibex::repl::DeclaredSchemas& extra_declared,
                           const ibex::runtime::ScalarRegistry& extra_scalars,
                           std::vector<PythonUdf>& udfs)
    -> std::expected<std::shared_ptr<const ibex::runtime::Table>, std::string> {
    if (auto registered = register_udfs(udfs, session.externs, &session.udfs);
        !registered.has_value()) {
        return std::unexpected(format_ibex_pyarrow_error("udf error", registered.error()));
    }
    auto parsed = ibex::parser::parse(source);
    if (!parsed.has_value()) {
        return std::unexpected(format_ibex_pyarrow_error("parse error", parsed.error().format()));
    }
    auto expanded = expand_first_party_imports(std::move(*parsed));
    if (!expanded.has_value()) {
        return std::unexpected(format_ibex_pyarrow_error("import error", expanded.error()));
    }

    std::shared_ptr<const ibex::runtime::Table> last_table;
    for (auto& stmt : expanded->statements) {
        if (auto* decl = std::get_if<ibex::parser::ExternDecl>(&stmt)) {
            auto registered = register_extern_decl(*decl, session);
            if (!registered.has_value()) {
                return std::unexpected(
                    format_ibex_pyarrow_error("plugin load error", registered.error()));
            }
            // Kept for the lowerer of later statements: a column function's
            // call is lowered by its declaration.
            std::string name = decl->name;
            session.extern_decls.insert_or_assign(
                std::move(name), std::make_unique<ibex::parser::ExternDecl>(std::move(*decl)));
            continue;
        }
        if (std::holds_alternative<ibex::parser::FunctionDecl>(stmt)) {
            return std::unexpected(format_ibex_pyarrow_error(
                "session error",
                "function declarations are not supported in ibex_pyarrow sessions"));
        }
        if (std::holds_alternative<ibex::parser::TupleLetStmt>(stmt)) {
            return std::unexpected(format_ibex_pyarrow_error(
                "session error", "tuple let bindings are not supported in ibex_pyarrow sessions"));
        }

        ibex::parser::LowerContext context;
        context.table_externs = session.table_externs;
        context.sink_externs = session.sink_externs;
        for (const auto& [name, decl] : session.extern_decls) {
            if (decl->return_type.kind == ibex::parser::Type::Kind::Series ||
                std::ranges::any_of(decl->params, [](const ibex::parser::Param& param) {
                    return param.type.kind == ibex::parser::Type::Kind::Series;
                })) {
                context.series_extern_decls.insert_or_assign(name, decl.get());
            }
        }

        auto const runtime_registry = merge_registries(session.tables, extra_tables);
        // A call's table shadows the session's of the same name, declaration
        // and all.
        auto runtime_declared = session.declared;
        for (const auto& [name, table] : extra_tables) {
            runtime_declared.erase(name);
        }
        for (const auto& [name, stated] : extra_declared) {
            runtime_declared.insert_or_assign(name, stated);
        }
        auto const runtime_scalars = merge_scalars({}, extra_scalars);

        // Surface every in-scope binding to the lowerer so static checks on
        // filter/computed expressions don't misread a bound scalar (e.g. a
        // pandas-supplied date) as a missing column. A superset is safe.
        for (const auto& entry : runtime_registry) {
            context.lexical_names.insert(entry.first);
        }
        for (const auto& entry : runtime_scalars) {
            context.lexical_names.insert(entry.first);
        }
        for (const auto& name : session.table_externs) {
            context.lexical_names.insert(name);
        }
        for (const auto& name : session.sink_externs) {
            context.lexical_names.insert(name);
        }

        if (const auto* let_stmt = std::get_if<ibex::parser::LetStmt>(&stmt)) {
            auto lowered = ibex::parser::lower_expr(*let_stmt->value, context);
            if (!lowered.has_value()) {
                return std::unexpected(format_ibex_pyarrow_error(
                    "lowering error",
                    "ibex_pyarrow sessions currently support only table-valued let bindings: " +
                        lowered.error().message));
            }
            if (const auto message = ibex::repl::no_answer_error(*lowered.value(), runtime_registry,
                                                                 runtime_declared);
                !message.empty()) {
                return std::unexpected(format_ibex_pyarrow_error("lowering error", message));
            }
            auto stated = ibex::repl::stated_table_schema(*lowered.value(), runtime_registry,
                                                          runtime_declared);
            auto evaluated = ibex::runtime::interpret(*lowered.value(), runtime_registry,
                                                      &runtime_scalars, &session.externs);
            if (!evaluated.has_value()) {
                return std::unexpected(
                    format_ibex_pyarrow_error("runtime error", evaluated.error()));
            }
            session.tables.insert_or_assign(let_stmt->name, std::move(*evaluated));
            if (stated != nullptr) {
                session.declared.insert_or_assign(let_stmt->name, std::move(stated));
            } else {
                session.declared.erase(let_stmt->name);
            }
            continue;
        }

        const auto& expr_stmt = std::get<ibex::parser::ExprStmt>(stmt);
        auto lowered = ibex::parser::lower_expr(*expr_stmt.expr, context);
        if (!lowered.has_value()) {
            return std::unexpected(format_ibex_pyarrow_error(
                "lowering error",
                "ibex_pyarrow sessions currently support only table-valued expressions: " +
                    lowered.error().message));
        }
        if (const auto message =
                ibex::repl::no_answer_error(*lowered.value(), runtime_registry, runtime_declared);
            !message.empty()) {
            return std::unexpected(format_ibex_pyarrow_error("lowering error", message));
        }
        auto evaluated = ibex::runtime::interpret(*lowered.value(), runtime_registry,
                                                  &runtime_scalars, &session.externs);
        if (!evaluated.has_value()) {
            return std::unexpected(format_ibex_pyarrow_error("runtime error", evaluated.error()));
        }
        last_table = std::make_shared<ibex::runtime::Table>(std::move(*evaluated));
    }

    return last_table;
}

auto read_text_file(const std::string& path) -> std::expected<std::string, std::string> {
    std::ifstream in(path);
    if (!in.is_open()) {
        return std::unexpected(
            format_ibex_pyarrow_error("file error", "failed to open Ibex file '" + path + "'"));
    }

    std::ostringstream buffer;
    buffer << in.rdbuf();
    if (!in.good() && !in.eof()) {
        return std::unexpected(
            format_ibex_pyarrow_error("file error", "failed to read Ibex file '" + path + "'"));
    }
    return buffer.str();
}

auto to_utf8_string(PyObject* obj, const char* context) -> std::expected<std::string, std::string> {
    if (!PyUnicode_Check(obj)) {
        return std::unexpected(std::string(context) + " must be a Python string");
    }
    Py_ssize_t length = 0;
    const char* utf8 = PyUnicode_AsUTF8AndSize(obj, &length);
    if (utf8 == nullptr) {
        auto const message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message);
    }
    return std::string(utf8, static_cast<std::size_t>(length));
}

auto parse_plugin_paths(PyObject* plugin_paths_obj)
    -> std::expected<std::vector<std::string>, std::string> {
    std::vector<std::string> paths;
    if (plugin_paths_obj == nullptr || plugin_paths_obj == Py_None) {
        return paths;
    }

    OwnedPyObject const fast(
        PySequence_Fast(plugin_paths_obj, "'plugin_paths' must be a sequence of strings"));
    if (!fast) {
        auto const message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message);
    }

    const auto size = PySequence_Fast_GET_SIZE(fast.get());
    PyObject* const* items = PySequence_Fast_ITEMS(fast.get());
    paths.reserve(static_cast<std::size_t>(size));
    for (Py_ssize_t i = 0; i < size; ++i) {
        auto path = to_utf8_string(items[i], "plugin path");
        if (!path.has_value()) {
            return std::unexpected(path.error());
        }
        paths.push_back(*path);
    }
    return paths;
}

auto date_from_ymd(int year, int month, int day) -> ibex::Date {
    using namespace std::chrono;
    const auto ymd =
        year_month_day{std::chrono::year{year}, std::chrono::month{static_cast<unsigned>(month)},
                       std::chrono::day{static_cast<unsigned>(day)}};
    const auto sys = sys_days{ymd};
    return ibex::Date{static_cast<std::int32_t>(sys.time_since_epoch().count())};
}

auto timestamp_from_python_datetime(PyObject* value)
    -> std::expected<ibex::Timestamp, std::string> {
    using namespace std::chrono;
    const auto y = PyDateTime_GET_YEAR(value);
    const auto m = PyDateTime_GET_MONTH(value);
    const auto d = PyDateTime_GET_DAY(value);
    const auto hh = PyDateTime_DATE_GET_HOUR(value);
    const auto mm = PyDateTime_DATE_GET_MINUTE(value);
    const auto ss = PyDateTime_DATE_GET_SECOND(value);
    const auto us = PyDateTime_DATE_GET_MICROSECOND(value);

    const auto day_point =
        sys_days{year{y} / month{static_cast<unsigned>(m)} / day{static_cast<unsigned>(d)}};
    auto total = duration_cast<nanoseconds>(day_point.time_since_epoch()) + hours{hh} +
                 minutes{mm} + seconds{ss} + microseconds{us};

    OwnedPyObject const offset(PyObject_CallMethod(value, "utcoffset", nullptr));
    if (!offset.get()) {
        auto const message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message);
    }
    if (offset.get() != Py_None) {
        const auto delta_days = PyDateTime_DELTA_GET_DAYS(offset.get());
        const auto delta_seconds = PyDateTime_DELTA_GET_SECONDS(offset.get());
        const auto delta_micros = PyDateTime_DELTA_GET_MICROSECONDS(offset.get());
        total -= days{delta_days} + seconds{delta_seconds} + microseconds{delta_micros};
    }

    return ibex::Timestamp{total.count()};
}

auto build_scalar_registry_from_python(PyObject* scalars_obj)
    -> std::expected<ibex::runtime::ScalarRegistry, std::string> {
    ibex::runtime::ScalarRegistry registry;
    if (scalars_obj == nullptr || scalars_obj == Py_None) {
        return registry;
    }
    if (!PyDict_Check(scalars_obj)) {
        return std::unexpected("'scalars' must be a dict from name to Python scalar");
    }

    Py_ssize_t pos = 0;
    PyObject* key = nullptr;
    PyObject* value = nullptr;
    while (PyDict_Next(scalars_obj, &pos, &key, &value) != 0) {
        auto name = to_utf8_string(key, "scalar binding name");
        if (!name.has_value()) {
            return std::unexpected(name.error());
        }
        if (PyBool_Check(value)) {
            registry.emplace(*name, value == Py_True);
            continue;
        }
        if (PyLong_Check(value)) {
            long long as_i64 = PyLong_AsLongLong(value);
            if (PyErr_Occurred()) {
                auto const message = current_python_error_message();
                PyErr_Clear();
                return std::unexpected("scalar '" + *name + "': " + message);
            }
            registry.emplace(*name, static_cast<std::int64_t>(as_i64));
            continue;
        }
        if (PyFloat_Check(value)) {
            double as_f64 = PyFloat_AsDouble(value);
            if (PyErr_Occurred()) {
                auto const message = current_python_error_message();
                PyErr_Clear();
                return std::unexpected("scalar '" + *name + "': " + message);
            }
            registry.emplace(*name, as_f64);
            continue;
        }
        if (PyDateTime_Check(value)) {
            auto ts = timestamp_from_python_datetime(value);
            if (!ts.has_value()) {
                return std::unexpected("scalar '" + *name + "': " + ts.error());
            }
            registry.emplace(*name, *ts);
            continue;
        }
        if (PyDate_Check(value)) {
            registry.emplace(*name,
                             date_from_ymd(PyDateTime_GET_YEAR(value), PyDateTime_GET_MONTH(value),
                                           PyDateTime_GET_DAY(value)));
            continue;
        }
        if (PyUnicode_Check(value)) {
            auto text = to_utf8_string(value, "scalar binding value");
            if (!text.has_value()) {
                return std::unexpected("scalar '" + *name + "': " + text.error());
            }
            registry.emplace(*name, *text);
            continue;
        }
        OwnedPyObject const repr(PyObject_Repr(value));
        const char* utf8 = repr ? PyUnicode_AsUTF8(repr.get()) : nullptr;
        return std::unexpected("scalar '" + *name + "': unsupported Python scalar type " +
                               std::string(utf8 != nullptr ? utf8 : "<unprintable>"));
    }
    return registry;
}

auto classify_scalar(PyObject* value) -> std::expected<ImportedColumnKind, std::string> {
    if (PyBool_Check(value)) {
        return ImportedColumnKind::Bool;
    }
    if (PyLong_Check(value)) {
        return ImportedColumnKind::Int64;
    }
    if (PyFloat_Check(value)) {
        return ImportedColumnKind::Float64;
    }
    if (PyUnicode_Check(value)) {
        return ImportedColumnKind::String;
    }
    OwnedPyObject const repr(PyObject_Repr(value));
    const char* utf8 = repr ? PyUnicode_AsUTF8(repr.get()) : nullptr;
    return std::unexpected(std::string("unsupported Python scalar type in input table: ") +
                           (utf8 != nullptr ? utf8 : "<unprintable>"));
}

auto infer_column_kind(PyObject* sequence, const std::string& column_name)
    -> std::expected<ImportedColumnKind, std::string> {
    OwnedPyObject const fast(PySequence_Fast(sequence, "column values must be a sequence"));
    if (!fast) {
        auto const message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message);
    }

    const auto size = PySequence_Fast_GET_SIZE(fast.get());
    PyObject* const* items = PySequence_Fast_ITEMS(fast.get());
    std::optional<ImportedColumnKind> kind;
    for (Py_ssize_t i = 0; i < size; ++i) {
        PyObject* item = items[i];
        if (item == Py_None) {
            continue;
        }
        auto classified = classify_scalar(item);
        if (!classified.has_value()) {
            return std::unexpected("column '" + column_name + "': " + classified.error());
        }
        if (!kind.has_value()) {
            kind = *classified;
            continue;
        }
        if (*kind == ImportedColumnKind::Int64 && *classified == ImportedColumnKind::Float64) {
            kind = ImportedColumnKind::Float64;
            continue;
        }
        if (*kind == ImportedColumnKind::Float64 && *classified == ImportedColumnKind::Int64) {
            continue;
        }
        if (*kind != *classified) {
            return std::unexpected("column '" + column_name +
                                   "' has mixed incompatible Python types");
        }
    }
    if (!kind.has_value()) {
        return std::unexpected("column '" + column_name +
                               "' contains only nulls; type inference failed");
    }
    return *kind;
}

auto build_column_from_sequence(const std::string& column_name, PyObject* sequence)
    -> std::expected<
        std::pair<ibex::runtime::ColumnValue, std::optional<ibex::runtime::ValidityBitmap>>,
        std::string> {
    OwnedPyObject const fast(PySequence_Fast(sequence, "column values must be a sequence"));
    if (!fast) {
        auto const message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message);
    }

    auto inferred_kind = infer_column_kind(sequence, column_name);
    if (!inferred_kind.has_value()) {
        return std::unexpected(inferred_kind.error());
    }

    const auto size = PySequence_Fast_GET_SIZE(fast.get());
    PyObject* const* items = PySequence_Fast_ITEMS(fast.get());
    bool has_nulls = false;

    auto const build_validity = [&](ibex::runtime::ValidityBitmap& validity, Py_ssize_t i,
                                    bool valid) {
        if (!has_nulls && !valid) {
            has_nulls = true;
            validity.assign(static_cast<std::size_t>(size), true);
        }
        if (has_nulls) {
            validity.set(static_cast<std::size_t>(i), valid);
        }
    };

    switch (*inferred_kind) {
        case ImportedColumnKind::Bool: {
            ibex::Column<bool> column;
            column.reserve(static_cast<std::size_t>(size));
            ibex::runtime::ValidityBitmap validity;
            for (Py_ssize_t i = 0; i < size; ++i) {
                PyObject* item = items[i];
                if (item == Py_None) {
                    column.push_back(false);
                    build_validity(validity, i, false);
                    continue;
                }
                if (!PyBool_Check(item)) {
                    return std::unexpected("column '" + column_name +
                                           "' expected bool values after type inference");
                }
                column.push_back(item == Py_True);
                build_validity(validity, i, true);
            }
            return std::pair{ibex::runtime::ColumnValue{std::move(column)},
                             has_nulls
                                 ? std::optional<ibex::runtime::ValidityBitmap>(std::move(validity))
                                 : std::nullopt};
        }
        case ImportedColumnKind::Int64: {
            ibex::Column<std::int64_t> column;
            column.reserve(static_cast<std::size_t>(size));
            ibex::runtime::ValidityBitmap validity;
            for (Py_ssize_t i = 0; i < size; ++i) {
                PyObject* item = items[i];
                if (item == Py_None) {
                    column.push_back(0);
                    build_validity(validity, i, false);
                    continue;
                }
                long long value = PyLong_AsLongLong(item);
                if (PyErr_Occurred()) {
                    auto const message = current_python_error_message();
                    PyErr_Clear();
                    return std::unexpected("column '" + column_name + "': " + message);
                }
                column.push_back(static_cast<std::int64_t>(value));
                build_validity(validity, i, true);
            }
            return std::pair{ibex::runtime::ColumnValue{std::move(column)},
                             has_nulls
                                 ? std::optional<ibex::runtime::ValidityBitmap>(std::move(validity))
                                 : std::nullopt};
        }
        case ImportedColumnKind::Float64: {
            ibex::Column<double> column;
            column.reserve(static_cast<std::size_t>(size));
            ibex::runtime::ValidityBitmap validity;
            for (Py_ssize_t i = 0; i < size; ++i) {
                PyObject* item = items[i];
                if (item == Py_None) {
                    column.push_back(0.0);
                    build_validity(validity, i, false);
                    continue;
                }
                double const value = PyFloat_Check(item)
                                         ? PyFloat_AsDouble(item)
                                         : static_cast<double>(PyLong_AsLongLong(item));
                if (PyErr_Occurred()) {
                    auto const message = current_python_error_message();
                    PyErr_Clear();
                    return std::unexpected("column '" + column_name + "': " + message);
                }
                column.push_back(value);
                build_validity(validity, i, true);
            }
            return std::pair{ibex::runtime::ColumnValue{std::move(column)},
                             has_nulls
                                 ? std::optional<ibex::runtime::ValidityBitmap>(std::move(validity))
                                 : std::nullopt};
        }
        case ImportedColumnKind::String: {
            ibex::Column<std::string> column;
            column.reserve(static_cast<std::size_t>(size));
            ibex::runtime::ValidityBitmap validity;
            for (Py_ssize_t i = 0; i < size; ++i) {
                PyObject* item = items[i];
                if (item == Py_None) {
                    column.push_back("");
                    build_validity(validity, i, false);
                    continue;
                }
                auto value = to_utf8_string(item, "string column value");
                if (!value.has_value()) {
                    return std::unexpected("column '" + column_name + "': " + value.error());
                }
                column.push_back(*value);
                build_validity(validity, i, true);
            }
            return std::pair{ibex::runtime::ColumnValue{std::move(column)},
                             has_nulls
                                 ? std::optional<ibex::runtime::ValidityBitmap>(std::move(validity))
                                 : std::nullopt};
        }
    }

    return std::unexpected("unreachable imported column kind");
}

auto normalize_table_like_to_column_dict(PyObject* table_like)
    -> std::expected<OwnedPyObject, std::string> {
    if (PyDict_Check(table_like)) {
        Py_INCREF(table_like);
        return OwnedPyObject(table_like);
    }

    if (PyObject_HasAttrString(table_like, "to_pydict")) {
        OwnedPyObject dict(PyObject_CallMethod(table_like, "to_pydict", nullptr));
        if (!dict) {
            auto const message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected(message);
        }
        if (!PyDict_Check(dict.get())) {
            return std::unexpected("table-like object's to_pydict() did not return a dict");
        }
        return dict;
    }

    if (PyObject_HasAttrString(table_like, "to_dict") &&
        PyObject_HasAttrString(table_like, "columns")) {
        OwnedPyObject dict(PyObject_CallMethod(table_like, "to_dict", "s", "list"));
        if (!dict) {
            auto const message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected(message);
        }
        if (!PyDict_Check(dict.get())) {
            return std::unexpected("table-like object's to_dict('list') did not return a dict");
        }
        return dict;
    }

    return std::unexpected(
        "unsupported table binding object; expected dict, pyarrow table-like, or pandas DataFrame");
}

/// What an Arrow schema declares about its columns: a field without the
/// nullable flag (`nullable=False`) holds no null. That is the producer's
/// statement, not an observation, so it may prove a call has an answer
/// (SPEC.md 7.1); `checked_arrow_declaration` holds the data to it, as `as`
/// does. nullptr when no field is declared non-null.
auto arrow_declaration(const ArrowSchema& schema) -> std::shared_ptr<const ibex::ir::SchemaInfo> {
    // ARROW_FLAG_NULLABLE; Ibex's Arrow header defines the structs only.
    constexpr std::int64_t kArrowFlagNullable = 2;
    std::vector<ibex::ir::SchemaField> fields;
    bool any_non_null = false;
    for (std::int64_t i = 0; i < schema.n_children; ++i) {
        const ArrowSchema* field = schema.children[i];
        if (field == nullptr || field->name == nullptr) {
            return nullptr;
        }
        const bool nullable = (field->flags & kArrowFlagNullable) != 0;
        any_non_null = any_non_null || !nullable;
        fields.push_back(ibex::ir::SchemaField{
            .name = field->name,
            .type = std::nullopt,
            .nulls = nullable ? ibex::ir::Nullability::Maybe : ibex::ir::Nullability::Never});
    }
    if (!any_non_null) {
        return nullptr;
    }
    return std::make_shared<const ibex::ir::SchemaInfo>(
        ibex::ir::SchemaInfo::known(std::move(fields)));
}

/// An error naming the first null in a column `declared` says holds none:
/// Arrow does not enforce `nullable=False`, so the import does.
auto checked_arrow_declaration(const ibex::runtime::Table& table,
                               const ibex::ir::SchemaInfo& declared)
    -> std::expected<void, std::string> {
    for (const auto& entry : table.columns) {
        const auto* field = declared.find(entry.name);
        if (field == nullptr || !field->non_null() || !entry.validity.has_value()) {
            continue;
        }
        const auto rows = ibex::runtime::column_size(*entry.column);
        for (std::size_t row = 0; row < rows; ++row) {
            if (ibex::runtime::is_null(entry, row)) {
                return std::unexpected("column '" + entry.name +
                                       "' is declared non-null by its Arrow schema "
                                       "(nullable=False) but row " +
                                       std::to_string(row) + " is null");
            }
        }
    }
    return {};
}

/// `declared`, when given, receives what the Arrow schema declares
/// (`arrow_declaration`), and the data is checked against it.
auto try_build_runtime_table_from_arrow(
    PyObject* table_like, std::shared_ptr<const ibex::ir::SchemaInfo>* declared = nullptr)
    -> std::expected<std::optional<ibex::runtime::Table>, std::string> {
    OwnedPyObject arrow_source;
    Py_INCREF(table_like);
    arrow_source = OwnedPyObject(table_like);

    int has_array_protocol = PyObject_HasAttrString(arrow_source.get(), "__arrow_c_array__");
    if (has_array_protocol < 0) {
        auto const message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message);
    }

    if (has_array_protocol == 0) {
        const int has_batches = PyObject_HasAttrString(table_like, "to_batches");
        if (has_batches < 0) {
            auto const message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected(message);
        }
        if (has_batches == 0) {
            return std::optional<ibex::runtime::Table>{};
        }

        OwnedPyObject combined;
        const int has_combine = PyObject_HasAttrString(table_like, "combine_chunks");
        if (has_combine < 0) {
            auto const message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected(message);
        }
        if (has_combine != 0) {
            combined = OwnedPyObject(PyObject_CallMethod(table_like, "combine_chunks", nullptr));
            if (!combined) {
                auto const message = current_python_error_message();
                PyErr_Clear();
                return std::unexpected(message);
            }
        } else {
            Py_INCREF(table_like);
            combined = OwnedPyObject(table_like);
        }

        OwnedPyObject const batches(PyObject_CallMethod(combined.get(), "to_batches", nullptr));
        if (!batches) {
            auto const message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected(message);
        }
        OwnedPyObject const fast_batches(
            PySequence_Fast(batches.get(), "Arrow table to_batches() must return a sequence"));
        if (!fast_batches) {
            auto const message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected(message);
        }
        if (PySequence_Fast_GET_SIZE(fast_batches.get()) != 1) {
            // Preserve the existing conversion path for empty or unusual
            // multi-batch providers until chunked Arrow adoption lands.
            return std::optional<ibex::runtime::Table>{};
        }

        PyObject* batch = PySequence_Fast_GET_ITEM(fast_batches.get(), 0);
        Py_INCREF(batch);
        arrow_source = OwnedPyObject(batch);
        has_array_protocol = PyObject_HasAttrString(arrow_source.get(), "__arrow_c_array__");
        if (has_array_protocol < 0) {
            auto const message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected(message);
        }
        if (has_array_protocol == 0) {
            return std::optional<ibex::runtime::Table>{};
        }
    }

    OwnedPyObject const capsules(
        PyObject_CallMethod(arrow_source.get(), "__arrow_c_array__", nullptr));
    if (!capsules) {
        auto const message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message);
    }
    OwnedPyObject const fast_capsules(
        PySequence_Fast(capsules.get(), "Arrow C array protocol must return two capsules"));
    if (!fast_capsules || PySequence_Fast_GET_SIZE(fast_capsules.get()) != 2) {
        if (PyErr_Occurred()) {
            auto const message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected(message);
        }
        return std::unexpected("Arrow C array protocol must return schema and array capsules");
    }

    PyObject* schema_capsule = PySequence_Fast_GET_ITEM(fast_capsules.get(), 0);
    PyObject* array_capsule = PySequence_Fast_GET_ITEM(fast_capsules.get(), 1);
    auto const* schema =
        static_cast<ArrowSchema*>(PyCapsule_GetPointer(schema_capsule, "arrow_schema"));
    auto* array = static_cast<ArrowArray*>(PyCapsule_GetPointer(array_capsule, "arrow_array"));
    if (schema == nullptr || array == nullptr) {
        auto const message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message);
    }

    // Read before the import, which releases the schema.
    auto stated = declared != nullptr ? arrow_declaration(*schema) : nullptr;
    auto imported = ibex::interop::adopt_table_from_arrow(array, *schema);
    if (!imported) {
        return std::unexpected(imported.error());
    }
    if (stated != nullptr) {
        if (auto checked = checked_arrow_declaration(*imported, *stated); !checked) {
            return std::unexpected(checked.error());
        }
        *declared = std::move(stated);
    }
    return std::optional<ibex::runtime::Table>{std::move(*imported)};
}

/// A table `bind_table` imported, held by its capsule: the table, and what
/// its Arrow schema declared.
struct BoundTable {
    ibex::runtime::Table table;
    std::shared_ptr<const ibex::ir::SchemaInfo> declared;
};

/// `declared`, when given, receives what the table's Arrow schema declares
/// (nullptr for a dict, a pandas frame, or a schema that declares nothing).
auto build_runtime_table_from_python(
    PyObject* table_like, std::shared_ptr<const ibex::ir::SchemaInfo>* declared = nullptr)
    -> std::expected<ibex::runtime::Table, std::string> {
    if (PyCapsule_IsValid(table_like, "ibex_pyarrow.bound_table")) {
        const auto* bound = static_cast<const BoundTable*>(
            PyCapsule_GetPointer(table_like, "ibex_pyarrow.bound_table"));
        if (declared != nullptr) {
            *declared = bound->declared;
        }
        return bound->table;  // Shared column handles; no payload import/copy.
    }
    auto arrow_table = try_build_runtime_table_from_arrow(table_like, declared);
    if (!arrow_table) {
        return std::unexpected(arrow_table.error());
    }
    if (arrow_table->has_value()) {
        return std::move(**arrow_table);
    }

    auto maybe_dict = normalize_table_like_to_column_dict(table_like);
    if (!maybe_dict.has_value()) {
        return std::unexpected(maybe_dict.error());
    }
    OwnedPyObject const dict = std::move(*maybe_dict);

    ibex::runtime::Table table;
    Py_ssize_t pos = 0;
    PyObject* key = nullptr;
    PyObject* value = nullptr;
    std::optional<std::size_t> row_count;
    while (PyDict_Next(dict.get(), &pos, &key, &value) != 0) {
        auto name = to_utf8_string(key, "table binding column name");
        if (!name.has_value()) {
            return std::unexpected(name.error());
        }

        OwnedPyObject const fast(PySequence_Fast(value, "table binding column must be a sequence"));
        if (!fast) {
            auto const message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected("column '" + *name + "': " + message);
        }

        const auto size = static_cast<std::size_t>(PySequence_Fast_GET_SIZE(fast.get()));
        if (!row_count.has_value()) {
            row_count = size;
        } else if (*row_count != size) {
            return std::unexpected("table binding columns must all have the same length");
        }

        auto built = build_column_from_sequence(*name, value);
        if (!built.has_value()) {
            return std::unexpected(built.error());
        }
        auto& [column, validity] = *built;
        if (validity.has_value()) {
            table.add_column(*name, std::move(column), std::move(*validity));
        } else {
            table.add_column(*name, std::move(column));
        }
    }
    return table;
}

/// `declared`, when given, receives what each table's Arrow schema declares,
/// by name.
auto build_table_registry_from_python(PyObject* tables_obj,
                                      ibex::repl::DeclaredSchemas* declared = nullptr)
    -> std::expected<ibex::runtime::TableRegistry, std::string> {
    ibex::runtime::TableRegistry registry;
    if (tables_obj == nullptr || tables_obj == Py_None) {
        return registry;
    }
    if (!PyDict_Check(tables_obj)) {
        return std::unexpected("'tables' must be a dict from name to table-like object");
    }

    Py_ssize_t pos = 0;
    PyObject* key = nullptr;
    PyObject* value = nullptr;
    while (PyDict_Next(tables_obj, &pos, &key, &value) != 0) {
        auto name = to_utf8_string(key, "table binding name");
        if (!name.has_value()) {
            return std::unexpected(name.error());
        }
        std::shared_ptr<const ibex::ir::SchemaInfo> stated;
        auto table = build_runtime_table_from_python(value, &stated);
        if (!table.has_value()) {
            return std::unexpected("while importing table '" + *name + "': " + table.error());
        }
        if (declared != nullptr && stated != nullptr) {
            declared->insert_or_assign(*name, std::move(stated));
        }
        registry.emplace(*name, std::move(*table));
    }
    return registry;
}

PyObject* export_result_table_or_none(const std::shared_ptr<const ibex::runtime::Table>& table) {
    if (!table) {
        Py_RETURN_NONE;
    }

    auto capsules = wrap_arrow_export(table);
    if (!capsules.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, capsules.error());
    }

    PyObject* py_table = import_pyarrow_table(capsules->schema_capsule, capsules->array_capsule);
    if (py_table == nullptr) {
        return nullptr;
    }
    return py_table;
}

constexpr auto kNativePredicateCapsule = "ibex_pyarrow.native_predicate";
constexpr auto kNativeIntCapsule = "ibex_pyarrow.native_int";
constexpr auto kNativeFloatCapsule = "ibex_pyarrow.native_float";
constexpr auto kNativeStringCapsule = "ibex_pyarrow.native_string";

PyObject* native_column_capsule(ibex::runtime::ExternColumnFn fn, const char* name) {
    auto owned = std::make_unique<ibex::runtime::ExternColumnFn>(std::move(fn));
    auto* capsule = PyCapsule_New(owned.get(), name, [](PyObject* cap) {
        delete static_cast<ibex::runtime::ExternColumnFn*>(
            PyCapsule_GetPointer(cap, PyCapsule_GetName(cap)));
    });
    if (capsule) {
        (void)owned.release();
    }
    return capsule;
}

// A literal is captured once. Dynamic arguments point into the worker's input range.
struct StringOperand {
    std::optional<std::string> literal;
    std::optional<std::size_t> argument;
};

struct StringRange {
    const ibex::Column<std::string>* column = nullptr;
    const ibex::runtime::ValidityBitmap* validity = nullptr;
    std::optional<std::string_view> literal;

    [[nodiscard]] auto at(std::size_t row) const -> std::optional<std::string_view> {
        if (!column) {
            return literal;
        }
        if (validity && !(*validity)[row]) {
            return std::nullopt;
        }
        return (*column)[row];
    }
};

auto replace_literal(std::string_view text, std::string_view pattern, std::string_view replacement,
                     std::int64_t limit, std::string& buffer) -> std::string_view {
    auto match = text.find(pattern);
    if (limit == 0 || match == std::string_view::npos) {
        return text;
    }
    buffer.clear();
    std::size_t copied = 0;
    for (;;) {
        buffer.append(text.substr(copied, match - copied));
        buffer.append(replacement);
        copied = match + pattern.size();
        if (limit > 0) {
            --limit;
        }
        if (limit == 0 || (pattern.empty() && match == text.size())) {
            break;
        }
        match = pattern.empty() ? ibex::runtime::like_next_code_point(text, match)
                                : text.find(pattern, copied);
        if (match == std::string_view::npos) {
            break;
        }
    }
    buffer.append(text.substr(copied));
    return buffer;
}

// A broadcast Float64 divisor can use multiplication by its reciprocal. Polars
// also uses direct division for equal-length batches, including singleton
// batches within a parallel query. The visitor does not expose that batching.
constexpr auto kAmbiguousDivision = "temporal division depends on Polars batch rounding";

auto duration_ticks(double value) -> std::optional<std::int64_t> {
    if (value >= -0x1p63 && value < 0x1p63)
        return static_cast<std::int64_t>(value);
    return std::nullopt;
}

// Inputs are in the Polars result unit. Integer operations wrap in that unit;
// conversion of a valid result to the adapter's nanosecond storage is checked.
template <typename Factor, bool Ratio = false>
auto temporal_arithmetic(char op, std::int64_t unit) -> ibex::runtime::ExternColumnFn {
    return [=](const ibex::runtime::ExternArgs& args,
               std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
        auto left = args.column_as<std::int64_t>(0);
        auto right = args.column_as<Factor>(1);
        if (!left || !right || (*left)->size() != rows || (*right)->size() != rows)
            return std::unexpected("temporal arithmetic requires aligned operand columns");
        const auto* lv = args.column_validity(0);
        const auto* rv = args.column_validity(1);
        using Output = std::conditional_t<Ratio, double, std::int64_t>;
        ibex::Column<Output> output;
        output.reserve(rows);
        std::optional<ibex::runtime::ValidityBitmap> validity;
        for (std::size_t row = 0; row < rows; ++row) {
            bool valid = (!lv || (*lv)[row]) && (!rv || (*rv)[row]);
            Output ticks = 0;
            if (valid) {
                const auto x = (**left)[row];
                const auto y = (**right)[row];
                if constexpr (Ratio) {
                    const auto divisor = static_cast<double>(y);
                    ticks = static_cast<double>(x) / divisor;
                    if (!std::isnan(ticks) && ticks != static_cast<double>(x) * (1.0 / divisor))
                        return std::unexpected(kAmbiguousDivision);
                } else if constexpr (std::is_same_v<Factor, double>) {
                    const auto value = static_cast<double>(x);
                    const auto result = duration_ticks(op == '*' ? value * y : value / y);
                    if (op == 's' && result != duration_ticks(value * (1.0 / y)))
                        return std::unexpected(kAmbiguousDivision);
                    valid = result.has_value();
                    ticks = result.value_or(0);
                } else {
                    switch (op) {
                        case '+':
                            ticks = ibex::runtime::wrapping_iadd(x, y);
                            break;
                        case '-':
                            ticks = ibex::runtime::wrapping_isub(x, y);
                            break;
                        case '*':
                            ticks = ibex::runtime::wrapping_imul(x, y);
                            break;
                        default:
                            valid = y != 0;
                            ticks = ibex::runtime::safe_ifloordiv(x, y);
                    }
                }
            }
            if (!valid) {
                if (!validity)
                    validity.emplace(rows, true);
                validity->set(row, false);
            }
            if constexpr (!Ratio) {
                const auto scaled = ibex::runtime::checked_scale(ticks, unit);
                if (!scaled)
                    return std::unexpected("temporal result outside the Int64 nanosecond range");
                ticks = *scaled;
            }
            output.push_back(ticks);
        }
        return ibex::runtime::ExternColumn{.column = std::move(output),
                                           .validity = std::move(validity)};
    };
}

// A partition is contiguous after the stable key sort. Its first instant
// fixes the phase of a zoned elapsed-time grid for the whole partition.
PyObject* py_bind_time_bucket(PyObject*, PyObject* params) {
    long long width, offset;
    int right_closed, grouped;
    const char* zone_name;
    if (!PyArg_ParseTuple(params, "LLpps", &width, &offset, &right_closed, &grouped, &zone_name))
        return nullptr;
    if (width <= 0) {
        PyErr_SetString(PyExc_ValueError, "time bucket width must be positive");
        return nullptr;
    }
#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
    const std::chrono::time_zone* zone = nullptr;
    try {
        if (*zone_name)
            zone = std::chrono::locate_zone(zone_name);
    } catch (const std::exception& e) {
        return set_python_error_from_message(PyExc_NotImplementedError, e.what());
    }
#else
    if (*zone_name) {
        PyErr_SetString(PyExc_NotImplementedError,
                        "zoned time buckets require time zone database support");
        return nullptr;
    }
#endif
    return native_column_capsule(
        [=](const ibex::runtime::ExternArgs& args,
            std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
            auto times = args.column_as<std::int64_t>(0);
            auto positions = args.column_as<std::int64_t>(1);
            if (!times || !positions || (*times)->size() != rows || (*positions)->size() != rows)
                return std::unexpected("time bucket requires aligned integer columns");
            constexpr auto unsorted =
                "argument in operation 'group_by_dynamic' is not sorted, "
                "please sort the 'expr/series/column' first";
            const auto* valid = args.column_validity(0);
            if (valid) {
                bool has_null = false;
                bool seen_value = false;
                std::int64_t last = 0;
                for (std::size_t row = 0; row < rows; ++row) {
                    if (!(*valid)[row]) {
                        if (!grouped && seen_value)
                            return std::unexpected(unsorted);
                        has_null = true;
                    } else {
                        const auto t = (**times)[row];
                        if (!grouped && seen_value && t < last)
                            return std::unexpected(unsorted);
                        last = t;
                        seen_value = true;
                    }
                }
                if (has_null)
                    return std::unexpected(
                        "null values in dynamic group_by not supported, fill nulls.");
            }
            ibex::Column<std::int64_t> output;
            output.reserve(rows);
            std::int64_t previous = 0;
            ibex::Int128 phase = offset;
            for (std::size_t row = 0; row < rows; ++row) {
                const auto t = (**times)[row];
                if (row == 0 || (grouped && (**positions)[row] == 0)) {
#ifdef IBEX_HAS_STD_CHRONO_TIME_ZONES
                    if (zone) {
                        using namespace std::chrono;
                        const sys_time<nanoseconds> instant{nanoseconds{t}};
                        const auto info = zone->get_info(floor<seconds>(instant));
                        const auto shift = duration_cast<nanoseconds>(info.offset).count();
                        const ibex::Int128 local = static_cast<ibex::Int128>(t) + shift;
                        const auto remainder = (local % width + width) % width;
                        // The offset at the input instant identifies the correct
                        // occurrence of an ambiguous local boundary during a fold.
                        const auto truncated = static_cast<ibex::Int128>(t) - remainder;
                        if (truncated < INT64_MIN ||
                            floor<seconds>(sys_time<nanoseconds>{
                                nanoseconds{static_cast<std::int64_t>(truncated)}}) < info.begin)
                            return std::unexpected(
                                "time bucket anchor crosses a timezone transition");
                        phase = static_cast<ibex::Int128>(offset) - shift;
                    }
#endif
                } else if (t < previous) {
                    return std::unexpected(grouped ? "input data is not sorted" : unsorted);
                }
                previous = t;
                const auto delta = static_cast<ibex::Int128>(t) - phase;
                auto remainder = (delta % width + width) % width;
                if (right_closed && remainder == 0)
                    remainder = width;
                const auto lower = static_cast<ibex::Int128>(t) - remainder;
                if (lower < INT64_MIN || lower + width > INT64_MAX)
                    return std::unexpected(
                        "time bucket boundary outside the Int64 nanosecond range");
                output.push_back(static_cast<std::int64_t>(lower));
            }
            return ibex::runtime::ExternColumn{.column = std::move(output), .validity = {}};
        },
        kNativeIntCapsule);
}

PyObject* py_bind_temporal_arithmetic(PyObject*, PyObject* params) {
    const char* op;
    long long unit;
    int floating;
    if (!PyArg_ParseTuple(params, "sLp", &op, &unit, &floating))
        return nullptr;
    if (!floating && std::string_view(op) == "ratio")
        return native_column_capsule(temporal_arithmetic<std::int64_t, true>('/', 1),
                                     kNativeFloatCapsule);
    if (floating && std::string_view(op) == "scalar_div")
        op = "s";
    if (std::string_view(op).size() != 1 ||
        std::string_view(floating ? "*/s" : "+-*/").find(*op) == std::string_view::npos ||
        (unit != 1 && unit != 1000 && unit != 1000000)) {
        PyErr_SetString(PyExc_ValueError, "invalid temporal operation or unit");
        return nullptr;
    }
    return native_column_capsule(floating ? temporal_arithmetic<double>(*op, unit)
                                          : temporal_arithmetic<std::int64_t>(*op, unit),
                                 kNativeIntCapsule);
}

PyObject* py_bind_string_to_integer(PyObject* /*self*/, PyObject* params) {
    long long minimum, maximum;
    int strict;
    if (!PyArg_ParseTuple(params, "LLp", &minimum, &maximum, &strict))
        return nullptr;
    return native_column_capsule(
        [=](const ibex::runtime::ExternArgs& args,
            std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
            auto texts = args.column_as<std::string>(0);
            auto bases = args.column_as<std::int64_t>(1);
            if (!texts || !bases || (*texts)->size() != rows || (*bases)->size() != rows)
                return std::unexpected("integer parsing requires matching string and base columns");
            StringRange text{*texts, args.column_validity(0), {}};
            const auto* base_validity = args.column_validity(1);
            ibex::Column<std::int64_t> output;
            output.reserve(rows);
            std::optional<ibex::runtime::ValidityBitmap> validity;
            for (std::size_t row = 0; row < rows; ++row) {
                const auto source = text.at(row);
                bool valid = source && (!base_validity || (*base_validity)[row]);
                std::int64_t value = 0;
                if (valid) {
                    auto base = (**bases)[row];
                    if (base < 2 || base > 36)
                        return std::unexpected("`to_integer` called with invalid base '" +
                                               std::to_string(base) + "'");
                    auto digits = *source;
                    const bool positive = digits.starts_with('+');
                    if (positive)
                        digits.remove_prefix(1);
                    if (digits.empty() || (digits.starts_with('-') && (minimum == 0 || positive))) {
                        valid = false;
                    } else {
                        auto [end, error] =
                            std::from_chars(digits.data(), digits.data() + digits.size(), value,
                                            static_cast<int>(base));
                        valid = error == std::errc{} && end == digits.data() + digits.size() &&
                                value >= minimum && value <= maximum;
                    }
                    if (!valid && strict)
                        return std::unexpected("strict integer parsing failed for '" +
                                               std::string(*source) + "' in base " +
                                               std::to_string(base));
                }
                if (!valid) {
                    if (!validity)
                        validity.emplace(rows, true);
                    validity->set(row, false);
                }
                output.push_back(value);
            }
            return ibex::runtime::ExternColumn{.column = std::move(output),
                                               .validity = std::move(validity)};
        },
        kNativeIntCapsule);
}

// A dynamic regex is compiled only after the row's operands are known to be
// valid. A zero-based capture selects extraction; a negative one selects search.
PyObject* py_bind_regex_search(PyObject* /*self*/, PyObject* params) {
    long long group;
    int literal, strict, allow_casefold;
    if (!PyArg_ParseTuple(params, "Lppp", &group, &literal, &strict, &allow_casefold))
        return nullptr;
    return native_column_capsule(
        [=](const ibex::runtime::ExternArgs& args,
            std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
            auto texts = args.column_as<std::string>(0);
            auto patterns = args.column_as<std::string>(1);
            if (!texts || !patterns || (*texts)->size() != rows || (*patterns)->size() != rows)
                return std::unexpected("regex search requires two matching string columns");
            StringRange text{*texts, args.column_validity(0), {}};
            StringRange pattern{*patterns, args.column_validity(1), {}};
            ibex::Column<bool> found;
            ibex::Column<std::string> captures;
            if (group < 0)
                found.resize(rows);
            else
                captures.reserve(rows);
            ibex::runtime::CompiledRegex compiled;
            std::optional<std::string_view> previous;
            std::optional<ibex::runtime::ValidityBitmap> validity;
            for (std::size_t row = 0; row < rows; ++row) {
                const auto value = text.at(row);
                const auto pat = pattern.at(row);
                bool valid = value && pat;
                std::optional<std::string> capture;
                if (valid && literal) {
                    found.set(row, value->contains(*pat));
                } else if (valid) {
                    if (previous != pat) {
                        auto portable = ibex::python::polars_regex(*pat, allow_casefold != 0);
                        if (!portable)
                            return std::unexpected(portable.error());
                        auto regex = ibex::runtime::compile_regex(*portable);
                        if (!regex && strict)
                            return std::unexpected(regex.error());
                        compiled = regex ? std::move(*regex) : nullptr;
                        previous = pat;
                    }
                    valid = compiled != nullptr;
                    if (valid && group < 0)
                        found.set(row, ibex::runtime::regex_matches(compiled, *value));
                    else if (valid) {
                        capture = ibex::runtime::extract_regex(compiled, *value, group);
                        valid = capture.has_value();
                    }
                }
                if (!valid) {
                    if (!validity)
                        validity.emplace(rows, true);
                    validity->set(row, false);
                }
                if (group >= 0)
                    captures.push_back(capture.value_or(""));
            }
            ibex::runtime::ColumnValue result =
                group < 0 ? ibex::runtime::ColumnValue{std::move(found)}
                          : ibex::runtime::ColumnValue{std::move(captures)};
            return ibex::runtime::ExternColumn{.column = std::move(result),
                                               .validity = std::move(validity)};
        },
        group < 0 ? kNativePredicateCapsule : kNativeStringCapsule);
}

PyObject* py_bind_string_replace(PyObject* /*self*/, PyObject* params) {
    long long limit = 0;
    PyObject* specs = nullptr;
    int regex_mode = 0;
    int allow_casefold = 0;
    if (!PyArg_ParseTuple(params, "LO!|pp:bind_string_replace", &limit, &PyTuple_Type, &specs,
                          &regex_mode, &allow_casefold)) {
        return nullptr;
    }
    try {
        std::array<StringOperand, 3> operands;
        if (PyTuple_Size(specs) != 3) {
            return set_python_error_from_message(PyExc_ValueError,
                                                 "replace requires three string operands");
        }
        std::size_t dynamic = 0;
        for (std::size_t i = 0; i < operands.size(); ++i) {
            auto* spec = PyTuple_GET_ITEM(specs, static_cast<Py_ssize_t>(i));
            if (spec == Py_Ellipsis) {
                operands[i].argument = dynamic++;
            } else if (spec != Py_None) {
                Py_ssize_t length = 0;
                const char* data = PyUnicode_AsUTF8AndSize(spec, &length);
                if (!data) {
                    return nullptr;
                }
                operands[i].literal.emplace(data, static_cast<std::size_t>(length));
            }
        }
        return native_column_capsule(
            [operands = std::move(operands), limit, regex_mode, allow_casefold](
                const ibex::runtime::ExternArgs& args,
                std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
                std::array<StringRange, 3> ranges;
                for (std::size_t i = 0; i < operands.size(); ++i) {
                    const auto& operand = operands[i];
                    if (operand.argument) {
                        const auto column = args.column_as<std::string>(*operand.argument);
                        if (!column || (*column)->size() != rows) {
                            return std::unexpected("replace requires matching string columns");
                        }
                        ranges[i].column = *column;
                        ranges[i].validity = args.column_validity(*operand.argument);
                    } else {
                        ranges[i].literal = operand.literal;
                    }
                }
                const bool many_values = !operands[1].argument && operands[2].argument && rows != 1;
                const bool needs_pattern = !many_values || limit != 0;
                if (many_values && limit > 1) {
                    return std::unexpected("multivalue replacement with 'n > 1' not yet supported");
                }
                if (!operands[1].argument && !operands[1].literal && needs_pattern) {
                    return std::unexpected("pattern cannot be 'null' in 'replace' expression");
                }
                if (!operands[1].argument && !operands[2].argument && !operands[2].literal &&
                    limit < 0) {
                    return std::unexpected("value cannot be 'null' in 'replace' expression");
                }
                ibex::Column<std::string> result;
                std::optional<ibex::runtime::ValidityBitmap> validity;
                result.reserve(rows);
                std::string buffer;
                std::string_view previous;
                ibex::runtime::CompiledRegex compiled;
                for (std::size_t row = 0; row < rows; ++row) {
                    const auto src = ranges[0].at(row);
                    const auto pattern = ranges[1].at(row);
                    const auto replacement = ranges[2].at(row);
                    if (!pattern && needs_pattern) {
                        return std::unexpected("pattern cannot be 'null' in 'replace' expression");
                    }
                    if (!replacement && limit < 0 && !many_values) {
                        return std::unexpected("value cannot be 'null' in 'replace' expression");
                    }
                    if (!src) {
                        if (!validity) {
                            validity.emplace(rows, true);
                        }
                        validity->set(row, false);
                    }
                    if (regex_mode && pattern && limit != 0 && (replacement || many_values)) {
                        if (limit > 1 && std::ranges::any_of(*pattern, [](unsigned char c) {
                                return (c >= 33 && c <= 47) || (c >= 58 && c <= 64) ||
                                       (c >= 91 && c <= 96) || (c >= 123 && c <= 126);
                            })) {
                            return std::unexpected(
                                "regex replacement with 'n > 1' not yet supported");
                        }
                        if (!compiled || previous != *pattern) {
                            auto portable =
                                ibex::python::polars_regex(*pattern, allow_casefold != 0);
                            if (!portable)
                                return std::unexpected(portable.error());
                            auto regex = ibex::runtime::compile_regex(*portable);
                            if (!regex)
                                return std::unexpected(regex.error());
                            compiled = std::move(*regex);
                            previous = *pattern;
                        }
                        result.push_back(
                            src && replacement
                                ? ibex::runtime::replace_regex(compiled, *src, *replacement, limit)
                                : std::string(src.value_or("")));
                        continue;
                    }
                    result.push_back(
                        src && pattern && replacement
                            ? replace_literal(*src, *pattern, *replacement, limit, buffer)
                            : src.value_or(""));
                }
                return ibex::runtime::ExternColumn{.column = std::move(result),
                                                   .validity = std::move(validity)};
            },
            kNativeStringCapsule);
    } catch (const std::exception& error) {
        return set_python_error_from_message(PyExc_RuntimeError, error.what());
    }
}

/// Bind an immutable set once. Each worker probes its own range without the GIL.
template <class T>
auto membership_function(const ibex::Column<T>& haystack) -> ibex::runtime::ExternColumnFn {
    constexpr bool text = std::is_same_v<T, ibex::Categorical> || std::is_same_v<T, std::string>;
    auto const key = [](auto value) {
        if constexpr (std::is_same_v<T, double>) {
            // Polars treats all NaNs as equal and both signed zeros as equal.
            return std::bit_cast<std::uint64_t>(std::isnan(value)
                                                    ? std::numeric_limits<double>::quiet_NaN()
                                                : value == 0 ? 0.0
                                                             : value);
        } else {
            return value;
        }
    };
    using Keys = std::conditional_t<
        text, robin_hood::unordered_set<std::string, ibex::detail::StringHash, std::equal_to<>>,
        robin_hood::unordered_set<decltype(key(haystack[0]))>>;
    auto const keys = std::make_shared<Keys>();
    keys->reserve(haystack.size());
    for (std::size_t row = 0; row < haystack.size(); ++row) {
        keys->emplace(key(haystack[row]));
    }
    return
        [keys, key](const ibex::runtime::ExternArgs& args,
                    std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
            // A Series<String> extern argument arrives as ordinary strings even
            // when the input table stores dictionary codes.
            using Needle = std::conditional_t<text, std::string, T>;
            const auto column = args.column_as<Needle>(0);
            if (args.size() != 1 || !column || (*column)->size() != rows) {
                return std::unexpected(
                    "membership operand has a different type or length from its declaration");
            }
            ibex::Column<bool> result;
            result.reserve(rows);
            for (std::size_t row = 0; row < rows; ++row) {
                result.push_back(keys->contains(key((**column)[row])));
            }
            const auto* validity = args.column_validity(0);
            return ibex::runtime::ExternColumn{
                .column = std::move(result),
                .validity = validity ? std::optional(*validity) : std::nullopt};
        };
}

PyObject* py_bind_membership(PyObject* /*self*/, PyObject* object) {
    try {
        auto table = build_runtime_table_from_python(object);
        if (!table || table->columns.size() != 1) {
            return set_python_error_from_message(
                PyExc_ValueError, table ? "membership requires a single column" : table.error());
        }
        const auto& entry = table->columns.front();
        if (entry.validity) {
            for (std::size_t row = 0; row < table->rows(); ++row) {
                if (ibex::runtime::is_null(entry, row)) {
                    return set_python_error_from_message(PyExc_ValueError,
                                                         "membership keys must be non-null");
                }
            }
        }
        auto fn = std::visit(
            [](const auto& col) -> ibex::runtime::ExternColumnFn {
                using Col = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<Col, ibex::Column<ibex::Decimal>> ||
                              std::is_same_v<Col, ibex::Column<bool>>) {
                    return {};
                } else {
                    return membership_function(col);
                }
            },
            *entry.column);
        if (!fn) {
            return set_python_error_from_message(PyExc_ValueError,
                                                 "unsupported membership key type");
        }
        return native_column_capsule(std::move(fn), kNativePredicateCapsule);
    } catch (const std::exception& error) {
        return set_python_error_from_message(PyExc_RuntimeError, error.what());
    }
}

constexpr std::string_view kUdfPrefix = "__ibex_udf_";

/// The element kind of a UDF's result, from its Ibex type name.
auto udf_result_kind(std::string_view name) -> std::optional<ibex::ScalarKind> {
    if (name == "Int64") {
        return ibex::ScalarKind::Int;
    }
    if (name == "Float64") {
        return ibex::ScalarKind::Double;
    }
    if (name == "Bool") {
        return ibex::ScalarKind::Bool;
    }
    if (name == "String") {
        return ibex::ScalarKind::String;
    }
    if (name == "Date") {
        return ibex::ScalarKind::Date;
    }
    if (name == "Timestamp") {
        return ibex::ScalarKind::Timestamp;
    }
    return std::nullopt;
}

/// The `udfs=` argument of an execute entry point, `{name: (callable, type)}` or
/// `{name: (callable, type, elementwise)}`,
/// with each name checked: it must start with `__ibex_udf_` and must not name a
/// built-in function (the evaluator resolves those first, so the UDF would
/// never run). Parsed with the GIL held.
auto parse_udfs(PyObject* udfs_obj) -> std::expected<std::vector<PythonUdf>, std::string> {
    std::vector<PythonUdf> out;
    if (udfs_obj == nullptr || udfs_obj == Py_None) {
        return out;
    }
    if (PyDict_Check(udfs_obj) == 0) {
        return std::unexpected("udfs must be a dict of name -> (callable, result type)");
    }
    PyObject* key = nullptr;
    PyObject* value = nullptr;
    Py_ssize_t position = 0;
    while (PyDict_Next(udfs_obj, &position, &key, &value) != 0) {
        auto name = to_utf8_string(key, "udf name");
        if (!name.has_value()) {
            return std::unexpected(name.error());
        }
        if (!name->starts_with(kUdfPrefix) || name->size() == kUdfPrefix.size()) {
            return std::unexpected("udf name '" + *name + "' must start with '" +
                                   std::string(kUdfPrefix) + "'");
        }
        if (ibex::ir::fn_kind(*name).has_value() || ibex::ir::is_aggregate_func(*name) ||
            ibex::runtime::is_scalar_builtin(*name)) {
            return std::unexpected("udf name '" + *name + "' names a built-in function");
        }
        if (PyTuple_Check(value) == 0 ||
            (PyTuple_GET_SIZE(value) != 2 && PyTuple_GET_SIZE(value) != 3)) {
            return std::unexpected("udf '" + *name +
                                   "' must be a (callable, result type[, elementwise]) tuple");
        }
        bool elementwise = false;
        if (PyTuple_GET_SIZE(value) == 3) {
            const int flag = PyObject_IsTrue(PyTuple_GET_ITEM(value, 2));
            if (flag < 0) {
                const auto message = current_python_error_message();
                PyErr_Clear();
                return std::unexpected("udf '" + *name + "': " + message);
            }
            elementwise = flag == 1;
        }
        PyObject* callable = PyTuple_GET_ITEM(value, 0);
        const bool predicate = PyCapsule_IsValid(callable, kNativePredicateCapsule) != 0;
        const bool string_result = PyCapsule_IsValid(callable, kNativeStringCapsule) != 0;
        const bool int_result = PyCapsule_IsValid(callable, kNativeIntCapsule) != 0;
        const bool float_result = PyCapsule_IsValid(callable, kNativeFloatCapsule) != 0;
        const bool native = predicate || string_result || int_result || float_result;
        if (!native && PyCallable_Check(callable) == 0) {
            return std::unexpected("udf '" + *name + "' is not callable");
        }
        auto type_name = to_utf8_string(PyTuple_GET_ITEM(value, 1), "udf result type");
        if (!type_name.has_value()) {
            return std::unexpected(type_name.error());
        }
        const auto kind = udf_result_kind(*type_name);
        if (!kind.has_value()) {
            return std::unexpected("udf '" + *name + "': unsupported result type '" + *type_name +
                                   "' (Int64, Float64, Bool, String, Date or Timestamp)");
        }
        if (native &&
            ((predicate && !elementwise) || *kind != (predicate      ? ibex::ScalarKind::Bool
                                                      : float_result ? ibex::ScalarKind::Double
                                                      : int_result   ? ibex::ScalarKind::Int
                                                                     : ibex::ScalarKind::String))) {
            return std::unexpected("invalid native column function result declaration");
        }
        out.push_back(
            PythonUdf{.name = std::move(*name),
                      .slot = UdfSlot{.callable = std::make_shared<SharedPyRef>(callable),
                                      .kind = *kind,
                                      .elementwise = elementwise,
                                      .errors = std::make_shared<UdfErrors>()},
                      .native_function =
                          native ? *static_cast<ibex::runtime::ExternColumnFn*>(
                                       PyCapsule_GetPointer(callable, PyCapsule_GetName(callable)))
                                 : ibex::runtime::ExternColumnFn{}});
    }
    return out;
}

/// Argument `index` of a UDF call as a Python object: a column as a
/// pyarrow.Array of exactly the rows passed (nulls included), a scalar as a
/// Python int, float, bool or str. A new reference, or null with an error set.
auto udf_argument(const ibex::runtime::ExternArgs& args, std::size_t index) -> PyObject* {
    if (const auto column = args.column(index); column != nullptr) {
        // Shared, not copied: the export only reads it, and Arrow arrays are
        // immutable on the Python side (Table::add_column_shared's
        // copy-on-write invariant holds).
        const auto table = std::make_shared<ibex::runtime::Table>();
        const auto* validity = args.column_validity(index);
        table->add_column_shared("x", std::const_pointer_cast<ibex::runtime::ColumnValue>(column),
                                 validity != nullptr
                                     ? std::optional<ibex::runtime::ValidityBitmap>(*validity)
                                     : std::nullopt);
        const OwnedPyObject py_table(export_result_table_or_none(table));
        if (!py_table) {
            return nullptr;
        }
        const OwnedPyObject chunked(PyObject_CallMethod(py_table.get(), "column", "i", 0));
        if (!chunked) {
            return nullptr;
        }
        // One chunk is handed over as is; combine_chunks would copy it.
        const OwnedPyObject chunks(PyObject_GetAttrString(chunked.get(), "num_chunks"));
        if (!chunks) {
            return nullptr;
        }
        if (PyLong_AsLong(chunks.get()) == 1) {
            return PyObject_CallMethod(chunked.get(), "chunk", "i", 0);
        }
        return PyObject_CallMethod(chunked.get(), "combine_chunks", nullptr);
    }
    return std::visit(
        [](const auto& value) -> PyObject* {
            using V = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<V, std::int64_t>) {
                return PyLong_FromLongLong(value);
            } else if constexpr (std::is_same_v<V, double>) {
                return PyFloat_FromDouble(value);
            } else if constexpr (std::is_same_v<V, bool>) {
                return PyBool_FromLong(value ? 1 : 0);
            } else if constexpr (std::is_same_v<V, std::string>) {
                return PyUnicode_FromStringAndSize(value.data(),
                                                   static_cast<Py_ssize_t>(value.size()));
            } else {
                PyErr_SetString(PyExc_TypeError, "unsupported scalar argument for a Python udf");
                return nullptr;
            }
        },
        args.at(index));
}

/// A UDF's result as an Ibex column: anything `pyarrow.table({"v": result})`
/// accepts (an Array, a ChunkedArray, a list, a NumPy array), or else
/// `pyarrow.array(result)`. Null with an error set on failure.
auto udf_result_column(PyObject* result)
    -> std::expected<ibex::runtime::ExternColumn, std::string> {
    OwnedPyObject pyarrow(PyImport_ImportModule("pyarrow"));
    if (!pyarrow) {
        return std::unexpected(current_python_error_message());
    }
    const auto as_table = [&](PyObject* column) -> PyObject* {
        const OwnedPyObject columns(Py_BuildValue("{s:O}", "v", column));
        if (!columns) {
            return nullptr;
        }
        return PyObject_CallMethod(pyarrow.get(), "table", "O", columns.get());
    };
    OwnedPyObject table(as_table(result));
    if (!table) {
        PyErr_Clear();
        const OwnedPyObject array(PyObject_CallMethod(pyarrow.get(), "array", "O", result));
        if (!array) {
            const auto message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected("the result is not an Arrow-compatible column: " + message);
        }
        table = OwnedPyObject(as_table(array.get()));
        if (!table) {
            const auto message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected(message);
        }
    }
    // Polars and pyarrow often produce large_string or string_view (a Polars
    // String Series' to_arrow() is large_string); the importer reads string.
    const OwnedPyObject schema(PyObject_GetAttrString(table.get(), "schema"));
    const OwnedPyObject type(schema ? PyObject_CallMethod(schema.get(), "field", "i", 0) : nullptr);
    const OwnedPyObject type_name(type ? PyObject_GetAttrString(type.get(), "type") : nullptr);
    const OwnedPyObject type_text(type_name ? PyObject_Str(type_name.get()) : nullptr);
    if (!type_text) {
        const auto message = current_python_error_message();
        PyErr_Clear();
        return std::unexpected(message);
    }
    if (const char* text = PyUnicode_AsUTF8(type_text.get());
        text != nullptr &&
        (std::string_view(text) == "large_string" || std::string_view(text) == "string_view")) {
        const OwnedPyObject string_type(PyObject_CallMethod(pyarrow.get(), "string", nullptr));
        const OwnedPyObject fields(string_type ? Py_BuildValue("[(sO)]", "v", string_type.get())
                                               : nullptr);
        const OwnedPyObject target(
            fields ? PyObject_CallMethod(pyarrow.get(), "schema", "O", fields.get()) : nullptr);
        OwnedPyObject cast(target ? PyObject_CallMethod(table.get(), "cast", "O", target.get())
                                  : nullptr);
        if (!cast) {
            const auto message = current_python_error_message();
            PyErr_Clear();
            return std::unexpected("the String result could not be read: " + message);
        }
        table = std::move(cast);
    }
    auto imported = try_build_runtime_table_from_arrow(table.get());
    if (!imported.has_value()) {
        return std::unexpected(imported.error());
    }
    if (!imported->has_value() || (*imported)->columns.size() != 1) {
        return std::unexpected("the result is not one Arrow column");
    }
    auto& entry = (*imported)->columns.front();
    return ibex::runtime::ExternColumn{.column = std::move(*entry.column),
                                       .validity = std::move(entry.validity)};
}

/// Register `udfs` as column functions in `externs`. In a session, `bound`
/// remembers each name's function: the same name with the same function is
/// already registered and is kept, while the same name with another function,
/// or a name an extern already has, is refused.
auto register_udfs(std::vector<PythonUdf>& udfs, ibex::runtime::ExternRegistry& externs,
                   std::map<std::string, UdfSlot>* bound) -> std::expected<void, std::string> {
    for (auto& udf : udfs) {
        if (bound != nullptr) {
            if (const auto it = bound->find(udf.name); it != bound->end()) {
                if (it->second.callable->get() != udf.slot.callable->get() ||
                    it->second.kind != udf.slot.kind ||
                    it->second.elementwise != udf.slot.elementwise) {
                    return std::unexpected("udf name '" + udf.name +
                                           "' is already bound to another function");
                }
                udf.slot = it->second;  // the registered slot, and its error holder
                continue;
            }
        }
        if (externs.find(udf.name) != nullptr) {
            return std::unexpected("udf name '" + udf.name + "' names an existing extern");
        }
        if (udf.native_function) {
            externs.register_column(udf.name, udf.slot.kind, udf.native_function,
                                    udf.slot.elementwise);
            if (bound != nullptr) {
                bound->emplace(udf.name, udf.slot);
            }
            continue;
        }
        const UdfSlot slot = udf.slot;
        const std::string name = udf.name;
        externs.register_column(
            udf.name, udf.slot.kind,
            [slot, name](const ibex::runtime::ExternArgs& args, std::size_t rows)
                -> std::expected<ibex::runtime::ExternColumn, std::string> {
                const PyGILState_STATE gil = PyGILState_Ensure();
                // Every Python object lives inside this call, so its last
                // reference drops before the GIL is released.
                auto out = [&] -> std::expected<ibex::runtime::ExternColumn, std::string> {
                    const OwnedPyObject call_args(
                        PyTuple_New(static_cast<Py_ssize_t>(args.size())));
                    if (!call_args) {
                        slot.errors->record();
                        return std::unexpected(name + ": the Python function raised");
                    }
                    for (std::size_t i = 0; i < args.size(); ++i) {
                        PyObject* argument = udf_argument(args, i);
                        if (argument == nullptr) {
                            slot.errors->record();
                            return std::unexpected(name + ": the Python function raised");
                        }
                        PyTuple_SET_ITEM(call_args.get(), static_cast<Py_ssize_t>(i), argument);
                    }
                    const QueryCallbackScope callback;
                    const OwnedPyObject result(
                        PyObject_CallObject(slot.callable->get(), call_args.get()));
                    if (!result) {
                        slot.errors->record();
                        return std::unexpected(name + ": the Python function raised");
                    }
                    auto column = udf_result_column(result.get());
                    if (!column.has_value()) {
                        return std::unexpected(name + ": " + column.error());
                    }
                    return column;
                }();
                PyGILState_Release(gil);
                (void)rows;
                return out;
            },
            udf.slot.elementwise);
        if (bound != nullptr) {
            bound->emplace(udf.name, udf.slot);
        }
    }
    return {};
}

/// After a query: re-raise the first exception one of `udfs` raised, clearing
/// the others. True when one was set as the current Python error.
auto reraise_udf_error(const std::vector<PythonUdf>& udfs) -> bool {
    bool raised = false;
    for (const auto& udf : udfs) {
        if (!raised) {
            raised = udf.slot.errors->restore();
        } else {
            udf.slot.errors->clear();
        }
    }
    return raised;
}

/// Run `work` (returning std::expected<T, std::string>) with the GIL released:
/// a Python UDF may run on an engine worker thread and take the GIL there,
/// which would deadlock against a caller that kept it. Nothing may throw past
/// Py_END_ALLOW_THREADS, so an exception becomes the error.
template <class F>
auto run_without_gil(F&& work) -> std::invoke_result_t<F> {
    using Result = std::invoke_result_t<F>;
    std::optional<Result> result;
    Py_BEGIN_ALLOW_THREADS;
    try {
        const QueryTurn turn;
        if (turn.nested()) {
            result.emplace(std::unexpected(std::string(QueryTurn::kNestedMessage)));
        } else {
            result.emplace(std::forward<F>(work)());
        }
    } catch (const std::exception& error) {
        result.emplace(std::unexpected(std::string(error.what())));
    }
    Py_END_ALLOW_THREADS;
    return std::move(*result);
}

PyObject* py_create_session(PyObject* /*self*/, PyObject* args, PyObject* kwargs) {
    static const char* kwlist[] = {"plugin_paths", nullptr};
    PyObject* plugin_paths_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "|O", const_cast<char**>(kwlist),
                                     &plugin_paths_obj)) {
        return nullptr;
    }

    auto plugin_paths = parse_plugin_paths(plugin_paths_obj);
    if (!plugin_paths.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, plugin_paths.error());
    }

    auto* session = new SessionState();
    session->plugin_paths = std::move(*plugin_paths);
    return PyCapsule_New(session, "ibex_pyarrow.session", session_capsule_destructor);
}

PyObject* py_reset_session(PyObject* /*self*/, PyObject* args, PyObject* kwargs) {
    static const char* kwlist[] = {"session", nullptr};
    PyObject* session_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "O", const_cast<char**>(kwlist), &session_obj)) {
        return nullptr;
    }

    auto session = session_from_capsule(session_obj);
    if (!session.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, session.error());
    }

    (*session)->tables.clear();
    (*session)->table_externs.clear();
    (*session)->sink_externs.clear();
    (*session)->externs = ibex::runtime::ExternRegistry{};
    register_first_party_backends((*session)->externs);
    (*session)->loaded_plugins.clear();
    (*session)->extern_decls.clear();
    (*session)->udfs.clear();
    Py_RETURN_NONE;
}

PyObject* py_eval_table(PyObject* /*self*/, PyObject* args, PyObject* kwargs) {
    static const char* kwlist[] = {"source", "tables", "scalars", "plugin_paths", "udfs", nullptr};
    const char* source = nullptr;
    PyObject* tables_obj = Py_None;
    PyObject* scalars_obj = Py_None;
    PyObject* plugin_paths_obj = Py_None;
    PyObject* udfs_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "s|OOOO", const_cast<char**>(kwlist), &source,
                                     &tables_obj, &scalars_obj, &plugin_paths_obj, &udfs_obj)) {
        return nullptr;
    }
    auto udfs = parse_udfs(udfs_obj);
    if (!udfs.has_value()) {
        return set_python_error_from_message(PyExc_ValueError, udfs.error());
    }

    ibex::repl::DeclaredSchemas declared;
    auto registry = build_table_registry_from_python(tables_obj, &declared);
    if (!registry.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError, format_ibex_pyarrow_error("table import error", registry.error()));
    }

    auto scalars = build_scalar_registry_from_python(scalars_obj);
    if (!scalars.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError, format_ibex_pyarrow_error("scalar import error", scalars.error()));
    }

    auto plugin_paths = parse_plugin_paths(plugin_paths_obj);
    if (!plugin_paths.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError,
            format_ibex_pyarrow_error("plugin path error", plugin_paths.error()));
    }

    auto evaluated = run_without_gil([&] {
        return eval_table_impl(source, *registry, declared, *scalars, *plugin_paths, *udfs);
    });
    if (reraise_udf_error(*udfs)) {
        return nullptr;
    }
    if (!evaluated.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, evaluated.error());
    }

    return export_result_table_or_none(*evaluated);
}

PyObject* py_eval_file(PyObject* /*self*/, PyObject* args, PyObject* kwargs) {
    static const char* kwlist[] = {"path", "tables", "scalars", "plugin_paths", "udfs", nullptr};
    const char* path = nullptr;
    PyObject* tables_obj = Py_None;
    PyObject* scalars_obj = Py_None;
    PyObject* plugin_paths_obj = Py_None;
    PyObject* udfs_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "s|OOOO", const_cast<char**>(kwlist), &path,
                                     &tables_obj, &scalars_obj, &plugin_paths_obj, &udfs_obj)) {
        return nullptr;
    }
    auto udfs = parse_udfs(udfs_obj);
    if (!udfs.has_value()) {
        return set_python_error_from_message(PyExc_ValueError, udfs.error());
    }

    auto source = read_text_file(path);
    if (!source.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, source.error());
    }

    ibex::repl::DeclaredSchemas declared;
    auto registry = build_table_registry_from_python(tables_obj, &declared);
    if (!registry.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError, format_ibex_pyarrow_error("table import error", registry.error()));
    }

    auto scalars = build_scalar_registry_from_python(scalars_obj);
    if (!scalars.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError, format_ibex_pyarrow_error("scalar import error", scalars.error()));
    }

    auto plugin_paths = parse_plugin_paths(plugin_paths_obj);
    if (!plugin_paths.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError,
            format_ibex_pyarrow_error("plugin path error", plugin_paths.error()));
    }

    auto evaluated = run_without_gil([&] {
        return eval_table_impl(*source, *registry, declared, *scalars, *plugin_paths, *udfs);
    });
    if (reraise_udf_error(*udfs)) {
        return nullptr;
    }
    if (!evaluated.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, evaluated.error());
    }

    return export_result_table_or_none(*evaluated);
}

PyObject* py_session_eval_table(PyObject* /*self*/, PyObject* args, PyObject* kwargs) {
    static const char* kwlist[] = {"session", "source", "tables", "scalars", "udfs", nullptr};
    PyObject* session_obj = Py_None;
    const char* source = nullptr;
    PyObject* tables_obj = Py_None;
    PyObject* scalars_obj = Py_None;
    PyObject* udfs_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "Os|OOO", const_cast<char**>(kwlist),
                                     &session_obj, &source, &tables_obj, &scalars_obj, &udfs_obj)) {
        return nullptr;
    }
    auto udfs = parse_udfs(udfs_obj);
    if (!udfs.has_value()) {
        return set_python_error_from_message(PyExc_ValueError, udfs.error());
    }

    auto session = session_from_capsule(session_obj);
    if (!session.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, session.error());
    }

    ibex::repl::DeclaredSchemas extra_declared;
    auto extra_tables = build_table_registry_from_python(tables_obj, &extra_declared);
    if (!extra_tables.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError,
            format_ibex_pyarrow_error("table import error", extra_tables.error()));
    }

    auto extra_scalars = build_scalar_registry_from_python(scalars_obj);
    if (!extra_scalars.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError,
            format_ibex_pyarrow_error("scalar import error", extra_scalars.error()));
    }

    auto evaluated = run_without_gil([&] {
        return eval_table_in_session(**session, source, *extra_tables, extra_declared,
                                     *extra_scalars, *udfs);
    });
    if (reraise_udf_error(*udfs)) {
        return nullptr;
    }
    if (!evaluated.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, evaluated.error());
    }

    return export_result_table_or_none(*evaluated);
}

PyObject* py_session_eval_file(PyObject* /*self*/, PyObject* args, PyObject* kwargs) {
    static const char* kwlist[] = {"session", "path", "tables", "scalars", "udfs", nullptr};
    PyObject* session_obj = Py_None;
    const char* path = nullptr;
    PyObject* tables_obj = Py_None;
    PyObject* scalars_obj = Py_None;
    PyObject* udfs_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "Os|OOO", const_cast<char**>(kwlist),
                                     &session_obj, &path, &tables_obj, &scalars_obj, &udfs_obj)) {
        return nullptr;
    }
    auto udfs = parse_udfs(udfs_obj);
    if (!udfs.has_value()) {
        return set_python_error_from_message(PyExc_ValueError, udfs.error());
    }

    auto session = session_from_capsule(session_obj);
    if (!session.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, session.error());
    }

    auto source = read_text_file(path);
    if (!source.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, source.error());
    }

    ibex::repl::DeclaredSchemas extra_declared;
    auto extra_tables = build_table_registry_from_python(tables_obj, &extra_declared);
    if (!extra_tables.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError,
            format_ibex_pyarrow_error("table import error", extra_tables.error()));
    }

    auto extra_scalars = build_scalar_registry_from_python(scalars_obj);
    if (!extra_scalars.has_value()) {
        return set_python_error_from_message(
            PyExc_RuntimeError,
            format_ibex_pyarrow_error("scalar import error", extra_scalars.error()));
    }

    auto evaluated = run_without_gil([&] {
        return eval_table_in_session(**session, *source, *extra_tables, extra_declared,
                                     *extra_scalars, *udfs);
    });
    if (reraise_udf_error(*udfs)) {
        return nullptr;
    }
    if (!evaluated.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, evaluated.error());
    }

    return export_result_table_or_none(*evaluated);
}

// Complete pipelines use the same planning and lazy-reader path as the CLI
// and R host. The older eval_table/session APIs retain their current behavior.
void bound_table_destructor(PyObject* capsule) {
    auto const* table =
        static_cast<BoundTable*>(PyCapsule_GetPointer(capsule, "ibex_pyarrow.bound_table"));
    if (table != nullptr) {
        delete table;
    } else {
        PyErr_Clear();
    }
}

PyObject* py_bind_table(PyObject* /*self*/, PyObject* object) {
    try {
        std::shared_ptr<const ibex::ir::SchemaInfo> declared;
        auto imported = build_runtime_table_from_python(object, &declared);
        if (!imported.has_value()) {
            return set_python_error_from_message(PyExc_RuntimeError, imported.error());
        }
        auto bound = std::make_unique<BoundTable>(
            BoundTable{.table = std::move(*imported), .declared = std::move(declared)});
        auto* table = &bound->table;
        // Apply Ibex's existing low-cardinality heuristic once at the input
        // boundary. Repeated queries reuse dictionary codes instead of copying
        // Arrow strings and hashing/gathering them again for every collection.
        const auto limit = ibex::categorical_promotion_limit(table->rows());
        for (std::size_t pos = 0; pos < table->columns.size(); ++pos) {
            const auto& entry = table->columns[pos];
            const auto* strings = std::get_if<ibex::Column<std::string>>(entry.column.get());
            if (strings == nullptr || strings->empty()) {
                continue;
            }
            ibex::Column<ibex::Categorical> categorical;
            categorical.reserve(strings->size());
            bool fits = true;
            for (std::size_t row = 0; row < strings->size(); ++row) {
                categorical.push_back(ibex::runtime::is_null(entry, row) ? std::string_view{}
                                                                         : (*strings)[row]);
                if (categorical.dictionary().size() > limit) {
                    fits = false;
                    break;
                }
            }
            if (fits) {
                categorical.set_meta(strings->meta());
                table->replace_column(pos, std::move(categorical));
            }
        }
        PyObject* capsule =
            PyCapsule_New(bound.get(), "ibex_pyarrow.bound_table", bound_table_destructor);
        if (capsule != nullptr) {
            // The capsule owns it now; its destructor deletes it.
            static_cast<void>(bound.release());  // NOLINT(bugprone-unused-return-value)
        }
        return capsule;
    } catch (const std::exception& error) {
        return set_python_error_from_message(PyExc_RuntimeError, error.what());
    }
}

PyObject* py_execute_pipeline(PyObject* /*self*/, PyObject* args, PyObject* kwargs) {
    static const char* kwlist[] = {"source", "tables", "scalars", "udfs", nullptr};
    const char* source = nullptr;
    PyObject* tables_obj = Py_None;
    PyObject* scalars_obj = Py_None;
    PyObject* udfs_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "s|OOO", const_cast<char**>(kwlist), &source,
                                     &tables_obj, &scalars_obj, &udfs_obj)) {
        return nullptr;
    }
    auto udfs = parse_udfs(udfs_obj);
    if (!udfs.has_value()) {
        return set_python_error_from_message(PyExc_ValueError, udfs.error());
    }
    ibex::repl::DeclaredSchemas declared;
    auto tables = build_table_registry_from_python(tables_obj, &declared);
    if (!tables.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, tables.error());
    }
    auto scalars = build_scalar_registry_from_python(scalars_obj);
    if (!scalars.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, scalars.error());
    }
    try {
        ibex::runtime::ExternRegistry externs;
        register_first_party_backends(externs);
        if (auto registered = register_udfs(*udfs, externs); !registered.has_value()) {
            return set_python_error_from_message(PyExc_ValueError, registered.error());
        }
        ibex::repl::ReplConfig config;
        config.persistent_history = false;
        ibex::repl::ReplSession session(config, externs);
        ibex::repl::ReplSession::ExecuteOptions options;
        options.tables = std::move(*tables);
        options.declared = std::move(declared);
        options.scalars = std::move(*scalars);
        options.render = false;
        options.plan_table_expressions = true;
        auto executed =
            run_without_gil([&] -> std::expected<ibex::repl::ExecutionResult, std::string> {
                return session.execute(source, std::move(options));
            });
        if (reraise_udf_error(*udfs)) {
            return nullptr;
        }
        if (!executed.has_value()) {
            return set_python_error_from_message(PyExc_RuntimeError, executed.error());
        }
        auto& result = *executed;
        if (!result.ok) {
            return set_python_error_from_message(PyExc_RuntimeError, result.error);
        }
        if (result.table_sink_result && result.scalar) {
            if (const auto* rows = std::get_if<std::int64_t>(&*result.scalar)) {
                return PyLong_FromLongLong(*rows);
            }
        }
        if (!result.table.has_value()) {
            return set_python_error_from_message(PyExc_RuntimeError,
                                                 "pipeline did not produce a table");
        }
        return export_result_table_or_none(
            std::make_shared<const ibex::runtime::Table>(std::move(*result.table)));
    } catch (const std::exception& error) {
        return set_python_error_from_message(PyExc_RuntimeError, error.what());
    }
}

/// `execute_pipeline` that hands its result to `on_batch` as it is produced,
/// one pyarrow.Table per chunk, instead of returning it: a consumer such as a
/// Parquet writer then works while the query still runs. The query runs with
/// the GIL released; `on_batch` is called with it held, on the calling thread.
/// An exception `on_batch` raises stops the query and propagates.
PyObject* py_execute_pipeline_stream(PyObject* /*self*/, PyObject* args, PyObject* kwargs) {
    static const char* kwlist[] = {"source", "on_batch", "tables", "scalars", "udfs", nullptr};
    const char* source = nullptr;
    PyObject* on_batch = nullptr;
    PyObject* tables_obj = Py_None;
    PyObject* scalars_obj = Py_None;
    PyObject* udfs_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "sO|OOO", const_cast<char**>(kwlist), &source,
                                     &on_batch, &tables_obj, &scalars_obj, &udfs_obj)) {
        return nullptr;
    }
    auto udfs = parse_udfs(udfs_obj);
    if (!udfs.has_value()) {
        return set_python_error_from_message(PyExc_ValueError, udfs.error());
    }
    if (PyCallable_Check(on_batch) == 0) {
        return set_python_error_from_message(PyExc_TypeError, "on_batch must be callable");
    }
    ibex::repl::DeclaredSchemas declared;
    auto tables = build_table_registry_from_python(tables_obj, &declared);
    if (!tables.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, tables.error());
    }
    auto scalars = build_scalar_registry_from_python(scalars_obj);
    if (!scalars.has_value()) {
        return set_python_error_from_message(PyExc_RuntimeError, scalars.error());
    }
    // The exception `on_batch` raised, kept to re-raise once the query stops.
    // PyErr_Fetch, not PyErr_GetRaisedException: the wheel supports 3.11.
    struct Raised {
        PyObject* type = nullptr;
        PyObject* value = nullptr;
        PyObject* traceback = nullptr;
    } raised;
    const auto drop_raised = [&raised] {
        Py_XDECREF(raised.type);
        Py_XDECREF(raised.value);
        Py_XDECREF(raised.traceback);
    };
    ibex::repl::ExecutionResult result;
    try {
        ibex::runtime::ExternRegistry externs;
        register_first_party_backends(externs);
        if (auto registered = register_udfs(*udfs, externs); !registered.has_value()) {
            return set_python_error_from_message(PyExc_ValueError, registered.error());
        }
        ibex::repl::ReplConfig config;
        config.persistent_history = false;
        ibex::repl::ReplSession session(config, externs);
        ibex::repl::ReplSession::ExecuteOptions options;
        options.tables = std::move(*tables);
        options.declared = std::move(declared);
        options.scalars = std::move(*scalars);
        options.render = false;
        options.plan_table_expressions = true;
        options.chunk_sink =
            [on_batch, &raised](ibex::runtime::Table chunk) -> std::expected<void, std::string> {
            const PyGILState_STATE gil = PyGILState_Ensure();
            const QueryCallbackScope callback;
            PyObject* batch = export_result_table_or_none(
                std::make_shared<const ibex::runtime::Table>(std::move(chunk)));
            PyObject* returned = batch == nullptr ? nullptr : PyObject_CallOneArg(on_batch, batch);
            Py_XDECREF(batch);
            const bool ok = returned != nullptr;
            Py_XDECREF(returned);
            if (!ok && raised.type == nullptr) {
                PyErr_Fetch(&raised.type, &raised.value, &raised.traceback);
            }
            PyErr_Clear();
            PyGILState_Release(gil);
            if (!ok) {
                return std::unexpected("on_batch raised");
            }
            return {};
        };
        // The query must not throw past Py_END_ALLOW_THREADS: the handler
        // below would then run without the GIL.
        std::optional<std::string> thrown;
        Py_BEGIN_ALLOW_THREADS;
        try {
            const QueryTurn turn;
            if (turn.nested()) {
                thrown = QueryTurn::kNestedMessage;
            } else {
                result = session.execute(source, std::move(options));
            }
        } catch (const std::exception& error) {
            thrown = error.what();
        }
        Py_END_ALLOW_THREADS;
        // A UDF's exception is what stopped the query: raise it first.
        if (reraise_udf_error(*udfs)) {
            drop_raised();
            return nullptr;
        }
        if (thrown.has_value()) {
            drop_raised();
            return set_python_error_from_message(PyExc_RuntimeError, *thrown);
        }
    } catch (const std::exception& error) {
        drop_raised();
        return set_python_error_from_message(PyExc_RuntimeError, error.what());
    }
    if (raised.type != nullptr) {
        PyErr_Restore(raised.type, raised.value, raised.traceback);
        return nullptr;
    }
    if (!result.ok) {
        return set_python_error_from_message(PyExc_RuntimeError, result.error);
    }
    Py_RETURN_NONE;
}

#ifdef IBEX_HAS_PARQUET_BACKEND
PyObject* py_execute_pipeline_parquet(PyObject* /*self*/, PyObject* args, PyObject* kwargs) {
    static const char* kwlist[] = {"source",
                                   "path",
                                   "schema",
                                   "tables",
                                   "scalars",
                                   "compression",
                                   "compression_level",
                                   "row_group_size",
                                   "statistics",
                                   "data_page_size",
                                   "mkdir",
                                   "udfs",
                                   nullptr};
    const char* source = nullptr;
    const char* path = nullptr;
    PyObject* schema_capsule = nullptr;
    PyObject* tables_obj = Py_None;
    PyObject* scalars_obj = Py_None;
    const char* compression = "zstd";
    long long level = 3;
    long long row_group_size = 122880;
    int statistics = 1;
    long long page_size = 1024 * 1024;
    int mkdir = 0;
    PyObject* udfs_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "ssO|OOsLLpLpO", const_cast<char**>(kwlist),
                                     &source, &path, &schema_capsule, &tables_obj, &scalars_obj,
                                     &compression, &level, &row_group_size, &statistics, &page_size,
                                     &mkdir, &udfs_obj)) {
        return nullptr;
    }
    auto udfs = parse_udfs(udfs_obj);
    if (!udfs.has_value()) {
        return set_python_error_from_message(PyExc_ValueError, udfs.error());
    }
    auto* schema = static_cast<ArrowSchema*>(PyCapsule_GetPointer(schema_capsule, "arrow_schema"));
    if (schema == nullptr) {
        return nullptr;
    }
    ibex::repl::DeclaredSchemas declared;
    auto tables = build_table_registry_from_python(tables_obj, &declared);
    if (!tables) {
        return set_python_error_from_message(PyExc_RuntimeError, tables.error());
    }
    auto scalars = build_scalar_registry_from_python(scalars_obj);
    if (!scalars) {
        return set_python_error_from_message(PyExc_RuntimeError, scalars.error());
    }
    try {
        auto writer = ibex::parquet::open_writer(path, compression, level, row_group_size,
                                                 statistics != 0, page_size, mkdir != 0, schema);
        ibex::runtime::ExternRegistry externs;
        register_first_party_backends(externs);
        if (auto registered = register_udfs(*udfs, externs); !registered.has_value()) {
            return set_python_error_from_message(PyExc_ValueError, registered.error());
        }
        ibex::repl::ReplConfig config;
        config.persistent_history = false;
        ibex::repl::ReplSession session(config, externs);
        ibex::repl::ReplSession::ExecuteOptions options;
        options.tables = std::move(*tables);
        options.declared = std::move(declared);
        options.scalars = std::move(*scalars);
        options.render = false;
        options.plan_table_expressions = true;
        options.chunk_sink = [&](ibex::runtime::Table chunk) -> std::expected<void, std::string> {
            writer->push(std::move(chunk));
            return {};
        };
        std::exception_ptr error;
        ibex::repl::ExecutionResult result;
        Py_BEGIN_ALLOW_THREADS;
        try {
            const QueryTurn turn;
            if (turn.nested()) {
                throw std::runtime_error(QueryTurn::kNestedMessage);
            }
            result = session.execute(source, std::move(options));
            if (result.ok) {
                if (result.scalar) {
                    throw std::invalid_argument("parquet sink expects a table result");
                }
                writer->finish();
            }
        } catch (...) {
            error = std::current_exception();
        }
        Py_END_ALLOW_THREADS;
        if (reraise_udf_error(*udfs)) {
            return nullptr;
        }
        if (error) {
            std::rethrow_exception(error);
        }
        if (!result.ok) {
            return set_python_error_from_message(PyExc_RuntimeError, result.error);
        }
    } catch (const std::exception& error) {
        return set_python_error_from_message(PyExc_RuntimeError, error.what());
    }
    Py_RETURN_NONE;
}
#endif

/// Sets one bit per row number in a zeroed bitmap of `height` rows. Returns
/// false when the numbers are not strictly increasing within [0, height).
/// Workers own disjoint index ranges; the numbers they name may share a
/// boundary word with a neighbour, so every word is published with an atomic
/// OR. On invalid input the bitmap is discarded, but there is still no race.
auto fill_left_row_mask(std::span<const std::int64_t> numbers, std::int64_t height,
                        std::span<std::uint64_t> words) -> bool {
    constexpr std::size_t kMinRowsPerWorker = 1U << 16U;
    auto& pool = ibex::runtime::process_worker_pool();
    const std::size_t workers =
        std::clamp<std::size_t>(numbers.size() / kMinRowsPerWorker, 1, pool.size());
    std::atomic<bool> valid{true};
    auto const body = [&](std::size_t worker) {
        const std::size_t begin = numbers.size() * worker / workers;
        const std::size_t end = numbers.size() * (worker + 1) / workers;
        std::int64_t previous = begin == 0 ? -1 : numbers[begin - 1];
        std::size_t word = 0;
        std::uint64_t bits = 0;
        for (std::size_t i = begin; i < end; ++i) {
            const std::int64_t value = numbers[i];
            if (value <= previous || value >= height) {
                valid.store(false, std::memory_order_relaxed);
                return;
            }
            previous = value;
            const auto index = static_cast<std::size_t>(value) / 64U;
            if (index != word) {
                if (bits != 0U) {
                    std::atomic_ref(words[word]).fetch_or(bits, std::memory_order_relaxed);
                }
                word = index;
                bits = 0;
            }
            bits |= std::uint64_t{1} << (static_cast<std::size_t>(value) % 64U);
        }
        if (bits != 0U) {
            std::atomic_ref(words[word]).fetch_or(bits, std::memory_order_relaxed);
        }
    };
    if (workers == 1) {
        body(0);
    } else {
        pool.submit(workers, body).wait();
    }
    return valid.load(std::memory_order_relaxed);
}

PyObject* py_left_row_mask(PyObject* /*self*/, PyObject* args) {
    static_assert(std::endian::native == std::endian::little,
                  "Arrow bitmaps are LSB-first bytes; words are stored little-endian");
    PyObject* numbers_obj = nullptr;
    long long height = 0;
    if (!PyArg_ParseTuple(args, "OL", &numbers_obj, &height)) {
        return nullptr;
    }
    if (height < 0) {
        return set_python_error_from_message(PyExc_ValueError, "height must be non-negative");
    }
    Py_buffer view;
    if (PyObject_GetBuffer(numbers_obj, &view, PyBUF_C_CONTIGUOUS | PyBUF_FORMAT) != 0) {
        return nullptr;
    }
    const std::string_view format = view.format != nullptr ? view.format : "B";
    const bool int64 = view.itemsize == 8 && !format.empty() &&
                       (format.back() == 'q' || format.back() == 'l') &&
                       (format.size() == 1 || format.front() == '<' || format.front() == '=' ||
                        format.front() == '@');
    if (!int64) {
        PyBuffer_Release(&view);
        return set_python_error_from_message(PyExc_TypeError,
                                             "row numbers must be a contiguous int64 buffer");
    }
    const std::span numbers(static_cast<const std::int64_t*>(view.buf),
                            static_cast<std::size_t>(view.len) / sizeof(std::int64_t));
    const auto word_count = (static_cast<std::size_t>(height) + 63U) / 64U;
    std::vector<std::uint64_t> words;
    bool valid = false;
    try {
        words.assign(word_count, 0);
        Py_BEGIN_ALLOW_THREADS;
        valid = fill_left_row_mask(numbers, height, words);
        Py_END_ALLOW_THREADS;
    } catch (const std::exception& error) {
        PyBuffer_Release(&view);
        return set_python_error_from_message(PyExc_RuntimeError, error.what());
    }
    PyBuffer_Release(&view);
    if (!valid) {
        Py_RETURN_NONE;
    }
    const auto byte_count = (static_cast<std::size_t>(height) + 7U) / 8U;
    PyObject* bytes = PyBytes_FromStringAndSize(nullptr, static_cast<Py_ssize_t>(byte_count));
    if (bytes != nullptr && byte_count != 0) {
        std::memcpy(PyBytes_AS_STRING(bytes), words.data(), byte_count);
    }
    return bytes;
}

PyObject* py_accepts_regex(PyObject* /*self*/, PyObject* object) {
    try {
        auto pattern = to_utf8_string(object, "regex pattern");
        if (!pattern)
            return set_python_error_from_message(PyExc_TypeError, pattern.error());
        return PyBool_FromLong(ibex::runtime::compile_regex(*pattern).has_value());
    } catch (const std::exception& error) {
        return set_python_error_from_message(PyExc_RuntimeError, error.what());
    }
}

PyObject* py_polars_regex(PyObject* /*self*/, PyObject* params) {
    const char* data = nullptr;
    Py_ssize_t size = 0;
    int allow_casefold = 0;
    if (!PyArg_ParseTuple(params, "s#p", &data, &size, &allow_casefold))
        return nullptr;
    try {
        auto pattern = ibex::python::polars_regex({data, static_cast<std::size_t>(size)}, allow_casefold != 0);
        if (!pattern)
            return set_python_error_from_message(PyExc_NotImplementedError, pattern.error());
        if (!ibex::runtime::compile_regex(*pattern))
            return set_python_error_from_message(PyExc_NotImplementedError, "regular-expression pattern rejected by RE2");
        return PyUnicode_FromStringAndSize(pattern->data(), static_cast<Py_ssize_t>(pattern->size()));
    } catch (const std::exception& error) {
        return set_python_error_from_message(PyExc_RuntimeError, error.what());
    }
}

PyMethodDef kModuleMethods[] = {
    {"accepts_regex", py_accepts_regex, METH_O, "Check whether the native RE2 runtime accepts a pattern."},
    {"bind_time_bucket", py_bind_time_bucket, METH_VARARGS, "Bind fixed timestamp buckets."},
    {"bind_temporal_arithmetic", py_bind_temporal_arithmetic, METH_VARARGS,
     "Bind temporal arithmetic in the given unit."},
    {"bind_string_to_integer", py_bind_string_to_integer, METH_VARARGS, "Bind integer parsing for a string column."},
    {"bind_regex_search", py_bind_regex_search, METH_VARARGS, "Bind a per-row string search or extract."},
    {"polars_regex", py_polars_regex, METH_VARARGS, "Translate a portable Polars regex to RE2."},
    {.ml_name = "left_row_mask",
     .ml_meth = py_left_row_mask,
     .ml_flags = METH_VARARGS,
     .ml_doc =
         PyDoc_STR("left_row_mask(numbers, height): Arrow bitmap of the rows a strictly increasing "
                   "int64 buffer names, or None.")},
    {.ml_name = "bind_string_replace",
     .ml_meth = py_bind_string_replace,
     .ml_flags = METH_VARARGS,
     .ml_doc = "Prepare a literal string replacement."},
    {.ml_name = "bind_membership",
     .ml_meth = py_bind_membership,
     .ml_flags = METH_O,
     .ml_doc = "Prepare a native literal membership predicate."},
    {.ml_name = "bind_table",
     .ml_meth = py_bind_table,
     .ml_flags = METH_O,
     .ml_doc =
         PyDoc_STR("Prepare and retain an immutable native input once for repeated pipelines.")},
    {.ml_name = "execute_pipeline",
     .ml_meth = _PyCFunction_CAST(py_execute_pipeline),
     .ml_flags = METH_VARARGS | METH_KEYWORDS,
     .ml_doc =
         PyDoc_STR("Execute a pipeline, returning an Arrow table or a standalone sink row count.")},
#ifdef IBEX_HAS_PARQUET_BACKEND
    {.ml_name = "execute_pipeline_parquet",
     .ml_meth = _PyCFunction_CAST(py_execute_pipeline_parquet),
     .ml_flags = METH_VARARGS | METH_KEYWORDS,
     .ml_doc = "Execute a pipeline and stream its result to Parquet."},
#endif
    {.ml_name = "execute_pipeline_stream",
     .ml_meth = _PyCFunction_CAST(py_execute_pipeline_stream),
     .ml_flags = METH_VARARGS | METH_KEYWORDS,
     .ml_doc = PyDoc_STR("Execute a complete pipeline, passing each result chunk to on_batch as a "
                         "pyarrow.Table while it runs.")},
    {.ml_name = "create_session",
     .ml_meth = _PyCFunction_CAST(py_create_session),
     .ml_flags = METH_VARARGS | METH_KEYWORDS,
     .ml_doc = PyDoc_STR("Create a persistent Ibex session for repeated evaluation.")},
    {.ml_name = "reset_session",
     .ml_meth = _PyCFunction_CAST(py_reset_session),
     .ml_flags = METH_VARARGS | METH_KEYWORDS,
     .ml_doc = PyDoc_STR("Reset a persistent Ibex session.")},
    {.ml_name = "eval_table",
     .ml_meth = _PyCFunction_CAST(py_eval_table),
     .ml_flags = METH_VARARGS | METH_KEYWORDS,
     .ml_doc = PyDoc_STR("Evaluate an Ibex source string and return a pyarrow.Table.")},
    {.ml_name = "eval_file",
     .ml_meth = _PyCFunction_CAST(py_eval_file),
     .ml_flags = METH_VARARGS | METH_KEYWORDS,
     .ml_doc = PyDoc_STR("Evaluate an Ibex file and return a pyarrow.Table.")},
    {.ml_name = "session_eval_table",
     .ml_meth = _PyCFunction_CAST(py_session_eval_table),
     .ml_flags = METH_VARARGS | METH_KEYWORDS,
     .ml_doc = PyDoc_STR("Evaluate an Ibex source string within a persistent session and return a "
                         "pyarrow.Table or None.")},
    {.ml_name = "session_eval_file",
     .ml_meth = _PyCFunction_CAST(py_session_eval_file),
     .ml_flags = METH_VARARGS | METH_KEYWORDS,
     .ml_doc = PyDoc_STR(
         "Evaluate an Ibex file within a persistent session and return a pyarrow.Table or None.")},
    {.ml_name = nullptr, .ml_meth = nullptr, .ml_flags = 0, .ml_doc = nullptr},
};

PyModuleDef kModuleDef = {
    .m_base = PyModuleDef_HEAD_INIT,
    .m_name = "ibex_pyarrow",
    .m_doc = "PyArrow bridge for evaluating Ibex tables.",
    .m_size = -1,
    .m_methods = kModuleMethods,
    .m_slots = nullptr,
    .m_traverse = nullptr,
    .m_clear = nullptr,
    .m_free = nullptr,
};

}  // namespace

// ── Polars plugin symbols for ibex_polars.udf ──────────────────────────────
//
// `ibex_polars.udf` builds a Polars plugin-function expression naming this
// module, so Polars' plan visitor shows it to IbexEngine's adapter, which runs
// the UDF natively (plans/extern-series-arguments-plan.md, Slice 3.2). Polars
// loads the library at plan time and needs three things, pinned to Polars
// 2.2.0: plugin version 0.1; an empty last-error message after a
// success; and, per function, a field function whose returned ArrowSchema has
// a non-null `private_data` (Polars reads a null one as failure). The result
// type is in the function's name, so nothing here parses the kwargs.
// Executing the expression on a Polars engine is refused with a message.

#ifdef _WIN32
#define IBEX_POLARS_PLUGIN_EXPORT __declspec(dllexport)
#else
#define IBEX_POLARS_PLUGIN_EXPORT __attribute__((visibility("default")))
#endif

namespace {

thread_local std::string polars_plugin_error;

/// The output name a field function returns, owned by the schema it fills.
struct PolarsFieldName {
    std::string name;
};

void release_polars_field(ArrowSchema* schema) {
    delete static_cast<PolarsFieldName*>(schema->private_data);
    schema->private_data = nullptr;
    schema->release = nullptr;
}

/// Fill `out` with a nullable field of Arrow `format`, named after the first
/// input, as Polars names an elementwise function's output.
void polars_udf_field(const ArrowSchema* fields, std::size_t n_fields, ArrowSchema* out,
                      const char* format) {
    polars_plugin_error.clear();
    auto* name = new PolarsFieldName{
        .name = (n_fields > 0 && fields != nullptr && fields[0].name != nullptr) ? fields[0].name
                                                                                 : "literal"};
    *out = ArrowSchema{};
    out->format = format;
    out->name = name->name.c_str();
    out->flags = 2;  // ARROW_FLAG_NULLABLE
    out->release = release_polars_field;
    out->private_data = name;
}

void polars_udf_refuse() {
    polars_plugin_error =
        "ibex_polars.udf expressions run only on IbexEngine: collect with "
        "engine=ibex_polars.IbexEngine()";
}

}  // namespace

extern "C" {

// Major 0, minor 1. Polars 2.2.0 refuses major 1, and with minor 0 it refuses
// any String argument ("a different 'binary/string' layout").
IBEX_POLARS_PLUGIN_EXPORT auto _polars_plugin_get_version() -> std::uint32_t {
    return 1;
}

IBEX_POLARS_PLUGIN_EXPORT auto _polars_plugin_get_last_error_message() -> const char* {
    return polars_plugin_error.c_str();
}

#define IBEX_POLARS_UDF(tag, format)                                                      \
    IBEX_POLARS_PLUGIN_EXPORT void _polars_plugin_field_ibex_udf_##tag(                   \
        const ArrowSchema* fields, std::size_t n_fields, ArrowSchema* out,                \
        const std::uint8_t* /*kwargs*/, std::size_t /*kwargs_len*/) {                     \
        polars_udf_field(fields, n_fields, out, format);                                  \
    }                                                                                     \
    IBEX_POLARS_PLUGIN_EXPORT void _polars_plugin_ibex_udf_##tag(                         \
        const void* /*inputs*/, std::size_t /*n_inputs*/, const std::uint8_t* /*kwargs*/, \
        std::size_t /*kwargs_len*/, void* /*return_value*/, void* /*context*/) {          \
        polars_udf_refuse();                                                              \
    }

IBEX_POLARS_UDF(int64, "l")
IBEX_POLARS_UDF(float64, "g")
IBEX_POLARS_UDF(bool, "b")
IBEX_POLARS_UDF(string, "U")
IBEX_POLARS_UDF(date, "tdD")
IBEX_POLARS_UDF(datetime, "tsn:")

#undef IBEX_POLARS_UDF

}  // extern "C"

PyMODINIT_FUNC PyInit_ibex_pyarrow() {
    PyDateTime_IMPORT;
    return PyModule_Create(&kModuleDef);
}
