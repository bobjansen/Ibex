// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

// Every plugin's `ibex_register` entry point must be visible in the shared
// library's export table so the REPL's GetProcAddress/dlsym lookup can find
// it. `extern "C"` alone only fixes name mangling — on MSVC a symbol isn't
// exported at all unless explicitly marked dllexport (unlike GCC/Clang, which
// export by default), so without this a plugin DLL builds fine but the
// loader reports "has no ibex_register symbol".
#include <cstddef>
#include <variant>
#ifdef _WIN32
#define IBEX_PLUGIN_EXPORT __declspec(dllexport)
#else
#define IBEX_PLUGIN_EXPORT
#endif

// For an inline function that has to run in the module that calls it. macOS keeps
// one copy of an inline function for the whole process, also with RTLD_LOCAL, so
// a plugin that calls one may end up in the host's. A hidden one is not shared.
#ifdef _WIN32
#define IBEX_MODULE_LOCAL
#else
#define IBEX_MODULE_LOCAL [[gnu::visibility("hidden")]]
#endif

#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/interrupt.hpp>
#include <ibex/runtime/lazy_table.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/rng.hpp>
#include <ibex/runtime/warnings.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <atomic>
#include <cstdint>
#include <expected>
#include <functional>
#include <initializer_list>
#include <memory>
#include <optional>
#include <ranges>
#include <robin_hood.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace ibex::runtime {

/// Function-pointer bridge to the host process's RNG singletons.
///
/// A plugin `.so` statically links its own copy of librng.a (the same way it
/// links the rest of libibex_runtime.a), so calling `ibex::runtime::fill_normal`
/// directly from plugin code would touch a *different* thread_local engine
/// than the one the REPL's `seed_rng` reseeds — same algorithm, disjoint state,
/// silently unreproducible. `ExternRegistry` is constructed once in the host
/// process, so its default member initializers below capture the addresses of
/// the host's own instantiations; a plugin that calls through this struct's
/// pointers therefore reaches the exact engine `seed_rng` controls, no matter
/// which shared object's code happens to invoke them.
struct RngBridge {
    void (*fill_uniform)(double*, std::size_t, double, double) noexcept = &runtime::fill_uniform;
    void (*fill_normal)(double*, std::size_t, double, double) noexcept = &runtime::fill_normal;
    void (*fill_exponential)(double*, std::size_t, double) noexcept = &runtime::fill_exponential;
    void (*fill_bernoulli)(std::int64_t*, std::size_t, double) noexcept = &runtime::fill_bernoulli;
    void (*fill_int)(std::int64_t*, std::size_t, std::int64_t,
                     std::uint64_t) noexcept = &runtime::fill_int;
};

/// Sentinel returned by a stream source to signal "receive timeout — no data
/// arrived but I am not done; keep listening."
///
/// Returning StreamTimeout instead of an empty Table lets the stream event
/// loop fire the wall-clock bucket flush and then call the source again.
///
/// ## Buffering responsibility
///
/// Ibex does NOT buffer data on behalf of the source.  The source plugin is
/// solely responsible for ensuring that messages arriving while StreamTimeout
/// is being processed are not lost.  Whether that guarantee holds depends
/// entirely on the underlying transport:
///
///   UDP sockets (SO_RCVTIMEO): the OS kernel buffers incoming datagrams in
///   the socket receive buffer (SO_RCVBUF) regardless of whether recvfrom()
///   is being called.  A packet that arrives while the event loop is handling
///   StreamTimeout will wait in the kernel buffer and be returned on the next
///   recvfrom() call.  No application-level buffering is needed.  Packets are
///   dropped only if SO_RCVBUF overflows — a property of UDP in general, not
///   specific to StreamTimeout.
///
///   In-process queues / custom transports: if the source reads from a
///   user-space queue without an independent producer thread, messages may
///   be lost while StreamTimeout is being processed.  The plugin author must
///   ensure the producer continues to run (e.g. via a separate thread or an
///   OS-level buffer) during the StreamTimeout window.
///
/// An empty Table (rows == 0) still signals end-of-stream (EOF).
struct StreamTimeout {};

/// An opaque, plugin-owned resource such as a database connection, declared in
/// Ibex with `extern type Name from "plugin.hpp";`. Ibex code can bind a
/// resource, pass it to extern functions and return it from them, but never
/// looks inside. The plugin that creates a resource is the only code that
/// casts it back to its concrete type (`ExternArgs::resource_as`), so the
/// dynamic_cast never crosses a shared-library boundary. Cleanup runs in the
/// destructor when the last reference drops; it must not throw.
class Resource {
   public:
    Resource() = default;
    Resource(const Resource&) = delete;
    Resource(Resource&&) = delete;
    auto operator=(const Resource&) -> Resource& = delete;
    auto operator=(Resource&&) -> Resource& = delete;
    virtual ~Resource() = default;

    /// The name the resource's `extern type` declaration gives it. The REPL
    /// checks it against the extern signature before every call.
    [[nodiscard]] virtual auto type_name() const noexcept -> std::string_view = 0;
};

using ResourcePtr = std::shared_ptr<Resource>;

/// Type-erased external function wrapper.
///
/// Stores C++ callables for interop with Ibex queries.
/// Functions are registered by name and can be looked up at runtime.
using ExternValue = std::variant<Table, ScalarValue, StreamTimeout, ResourcePtr>;

/// Arguments to an extern function, by position. A scalar argument is read with
/// `args[i]` / `args.at(i)`; a resource argument with `resource(i)` /
/// `resource_as<T>(i)`; a table argument of a resource function (one that also
/// takes a resource) with `table(i)`; a `Series<T>` argument with `column(i)` /
/// `column_as<T>(i)`. A resource, table or column occupies its position but
/// holds no scalar: reading it as one throws, rather than handing the plugin a
/// placeholder value.
class ExternArgs {
   public:
    ExternArgs() = default;
    ExternArgs(std::initializer_list<ScalarValue> values) {
        slots_.reserve(values.size());
        for (const auto& value : values) {
            slots_.emplace_back(value);
        }
    }

    [[nodiscard]] auto size() const noexcept -> std::size_t { return slots_.size(); }
    [[nodiscard]] auto empty() const noexcept -> bool { return slots_.empty(); }
    void reserve(std::size_t n) { slots_.reserve(n); }

    void push_back(ScalarValue value) { slots_.emplace_back(std::move(value)); }

    /// The scalar at position `index`. A resource or table position throws.
    [[nodiscard]] auto operator[](std::size_t index) const -> const ScalarValue& {
        return scalar_at(*this, index);
    }
    [[nodiscard]] auto operator[](std::size_t index) -> ScalarValue& {
        return scalar_at(*this, index);
    }
    /// As `operator[]`, and an out-of-range `index` throws too.
    [[nodiscard]] auto at(std::size_t index) const -> const ScalarValue& {
        if (index >= slots_.size()) {
            throw std::out_of_range("extern argument " + std::to_string(index) + " out of range");
        }
        return scalar_at(*this, index);
    }
    [[nodiscard]] auto front() const -> const ScalarValue& { return at(0); }
    [[nodiscard]] auto back() const -> const ScalarValue& { return at(slots_.size() - 1); }

    void push_resource(ResourcePtr value) {
        resources_.emplace_back(size(), std::move(value));
        slots_.emplace_back(std::nullopt);
    }

    /// The resource at position `index`, or null when that argument is a scalar.
    [[nodiscard]] auto resource(std::size_t index) const -> const ResourcePtr& {
        static const ResourcePtr kNone;
        for (const auto& [position, value] : resources_) {
            if (position == index) {
                return value;
            }
        }
        return kNone;
    }

    /// The resource at position `index` as the plugin's concrete type, or null
    /// when the argument is not a resource of that type.
    template <typename T>
    [[nodiscard]] auto resource_as(std::size_t index) const -> std::shared_ptr<T> {
        return std::dynamic_pointer_cast<T>(resource(index));
    }

    void push_table(std::shared_ptr<const Table> value) {
        tables_.emplace_back(size(), std::move(value));
        slots_.emplace_back(std::nullopt);
    }

    /// The table at position `index`, or null when that argument is not a table.
    [[nodiscard]] auto table(std::size_t index) const -> std::shared_ptr<const Table> {
        for (const auto& [position, value] : tables_) {
            if (position == index) {
                return value;
            }
        }
        return nullptr;
    }

    /// A `Series<T>` argument: one column. A whole-value argument is null-free
    /// (an extern never receives a null, Section 11.2); a column function's
    /// argument carries the rows' validity, absent when none is null.
    void push_column(std::shared_ptr<const ColumnValue> value,
                     std::optional<ValidityBitmap> validity = std::nullopt) {
        columns_.push_back(ColumnSlot{
            .position = size(), .column = std::move(value), .validity = std::move(validity)});
        slots_.emplace_back(std::nullopt);
    }

    /// The column at position `index`, or null when that argument is not a column.
    [[nodiscard]] auto column(std::size_t index) const -> std::shared_ptr<const ColumnValue> {
        for (const auto& slot : columns_) {
            if (slot.position == index) {
                return slot.column;
            }
        }
        return nullptr;
    }

    /// The validity of the column at position `index`: null when the argument
    /// is not a column or no row of it is null.
    [[nodiscard]] auto column_validity(std::size_t index) const -> const ValidityBitmap* {
        for (const auto& slot : columns_) {
            if (slot.position == index) {
                return slot.validity.has_value() ? &*slot.validity : nullptr;
            }
        }
        return nullptr;
    }

    /// The rows where every column argument is valid -- what a column function
    /// that maps nulls to nulls returns as its validity -- or nullopt when no
    /// argument holds a null.
    [[nodiscard]] auto columns_validity(std::size_t rows) const -> std::optional<ValidityBitmap> {
        ValidityBitmap merged;
        bool any = false;
        for (const auto& slot : columns_) {
            const auto& validity = slot.validity;
            if (!validity.has_value()) {
                continue;
            }
            if (!any) {
                merged = ValidityBitmap(rows, true);
                any = true;
            }
            const ValidityBitmap& bits = *validity;
            for (std::size_t row = 0; row < rows && row < bits.size(); ++row) {
                if (!bits[row]) {
                    merged.set(row, false);
                }
            }
        }
        if (!any) {
            return std::nullopt;
        }
        return merged;
    }

    /// The column at position `index` as `Column<T>`, or a message saying why it
    /// is not one: the argument is not a column, or holds another element type.
    template <typename T>
    [[nodiscard]] auto column_as(std::size_t index) const
        -> std::expected<const Column<T>*, std::string> {
        const auto value = column(index);
        if (value == nullptr) {
            return std::unexpected("extern argument " + std::to_string(index) +
                                   " is not a Series argument");
        }
        const auto* typed = std::get_if<Column<T>>(value.get());
        if (typed == nullptr) {
            return std::unexpected("extern argument " + std::to_string(index) +
                                   " is a Series of another element type");
        }
        return typed;
    }

   private:
    /// The scalar at `index`, const exactly when `self` is.
    template <typename Self>
    [[nodiscard]] static auto scalar_at(Self& self, std::size_t index)
        -> std::conditional_t<std::is_const_v<Self>, const ScalarValue&, ScalarValue&> {
        auto& slot = self.slots_[index];
        if (!slot.has_value()) {
            throw std::logic_error("extern argument " + std::to_string(index) +
                                   " is a resource, table or column, not a scalar");
        }
        return *slot;
    }

    /// One per position; empty where a resource, table or column sits.
    std::vector<std::optional<ScalarValue>> slots_;
    std::vector<std::pair<std::size_t, ResourcePtr>> resources_;
    std::vector<std::pair<std::size_t, std::shared_ptr<const Table>>> tables_;
    struct ColumnSlot {
        std::size_t position = 0;
        std::shared_ptr<const ColumnValue> column;
        std::optional<ValidityBitmap> validity;
    };
    std::vector<ColumnSlot> columns_;
};
using ExternFn = std::function<std::expected<ExternValue, std::string>(const ExternArgs&)>;

/// Function signature for extern functions whose first argument is a DataFrame.
/// Used by write operations (e.g. csv::write, parquet::write).
using ExternTableConsumerFn =
    std::function<std::expected<ExternValue, std::string>(const Table&, const ExternArgs&)>;
using ExternTableProducer = std::function<std::expected<void, std::string>(const TableChunkSink&)>;
using ExternChunkConsumerFn = std::function<std::expected<ExternValue, std::string>(
    const ExternTableProducer&, const ExternArgs&)>;

/// Function signature for extern functions that produce a chunked table
/// source. Used by streaming readers (e.g. csv::read on the chunked path)
/// to return an operator that the interpreter can drain chunk by chunk.
using ExternChunkedTableFn =
    std::function<std::expected<OperatorPtr, std::string>(const ExternArgs&)>;

/// Function signature for extern functions that produce a lazily-decoded table
/// source (e.g. parquet::read). Returns a handle carrying the schema, from which
/// the interpreter materializes only the columns a query references.
///
/// A source that is lazy only for SOME arguments declines the rest by returning
/// a null handle (success, not an error): the interpreter then evaluates the
/// call through the function's eager `register_table` entry, exactly as if no
/// lazy entry existed. `csv::read` is lazy only with a fully declared schema.
/// An error, by contrast, is the call's error.
using ExternLazyTableFn =
    std::function<std::expected<LazyTablePtr, std::string>(const ExternArgs&)>;

enum class ExternReturnKind : std::uint8_t {
    Scalar,
    Table,
    Resource,  ///< returns a ResourcePtr; callable only on the statement path
    Column,    ///< a column function: one column out per call (`register_column`)
};

/// What a column function returns: one column of exactly the rows it was given,
/// and its validity (nullopt: no row is null).
struct ExternColumn {
    ColumnValue column;
    std::optional<ValidityBitmap> validity;
};

/// A column function (SPEC.md Section 11.3): called once over a range of rows,
/// with its `Series<T>` arguments as column slots of that many rows (and their
/// validity) and its scalar arguments as scalars. `rows` is the range's length,
/// so a function without column arguments still knows it.
using ExternColumnFn =
    std::function<std::expected<ExternColumn, std::string>(const ExternArgs&, std::size_t rows)>;

/// A fitted model produced by a model plugin. `native` is an opaque,
/// plugin-owned object (e.g. a LightGBM booster) wrapped in a shared_ptr whose
/// deleter lives in the plugin, so it frees itself when the last reference
/// drops. The runtime never links or dereferences the underlying type — it only
/// stores the handle and hands it back to the plugin's `predict`.
struct FittedModel {
    std::shared_ptr<void> native;
    Table fitted;      ///< single column "fitted": in-sample predictions, input order
    Table importance;  ///< term | gain (may be empty)
    Table summary;     ///< free-form model summary, any schema/row count (e.g. cluster
                       ///< centroids, PCA loadings); surfaced via model_summary. May be empty.
};

/// Parsed model parameters handed to a model plugin's `fit`
/// (e.g. {"iterations", 300}, {"learning_rate", 0.03}).
using ModelParams = std::vector<std::pair<std::string, ScalarValue>>;

/// A model method implemented by a plugin: train, then predict on new data.
/// Registered by method name (the `method =` value), e.g. "lightgbm".
struct ModelOps {
    /// `design` holds the feature columns plus the response column named
    /// `response_col` (all Float64). Returns the fitted model.
    std::function<std::expected<FittedModel, std::string>(
        const Table& design, const std::string& response_col, const ModelParams& params)>
        fit;
    /// `native` is the FittedModel::native handle; `design` holds the feature
    /// columns in the same layout/order as training (no response column).
    /// Returns a single-column "prediction" table.
    std::function<std::expected<Table, std::string>(const void* native, const Table& design)>
        predict;
};

struct ExternFunction {
    ExternFn func;
    /// Set when the function's first argument is a DataFrame (e.g. write functions).
    ExternTableConsumerFn table_consumer_func;
    ExternChunkConsumerFn chunk_consumer_func;
    /// Set when the function produces a chunked table source that the
    /// interpreter can drain chunk by chunk. When both `func` and
    /// `chunked_table_func` are set, the interpreter prefers the chunked
    /// path.
    ExternChunkedTableFn chunked_table_func;
    /// Set when the source can decode its columns selectively. A `let` binding
    /// of such a function defers the read: it takes the schema now and lets each
    /// query pull only the columns it needs (projection pushdown).
    ExternLazyTableFn lazy_table_func;
    /// Set for a column function (`register_column`); `scalar_kind` is then
    /// its result's element kind.
    ExternColumnFn column_func;
    /// A column function whose result for a row depends on that row alone and
    /// that is safe to call concurrently: the runtime may call it once per
    /// range of rows, on several threads, instead of once over all of them.
    bool elementwise = false;
    ExternReturnKind kind = ExternReturnKind::Scalar;
    std::optional<ScalarKind> scalar_kind;
    /// True when the first argument is a DataFrame rather than a scalar.
    bool first_arg_is_table = false;
};

class ExternRegistry {
   public:
    ExternRegistry() = default;
    ExternRegistry(ExternRegistry&&) = default;
    auto operator=(ExternRegistry&&) -> ExternRegistry& = default;
    // Not copyable: a copy would run every shutdown hook a second time.
    ExternRegistry(const ExternRegistry&) = delete;
    auto operator=(const ExternRegistry&) -> ExternRegistry& = delete;

    /// Runs the shutdown hooks, most recently registered first.
    ~ExternRegistry() {
        for (const auto& hook : std::ranges::reverse_view(shutdown_hooks_)) {
            try {
                hook();
            } catch (...) {  // NOLINT(bugprone-empty-catch): teardown must not abort the host
            }
        }
    }

    /// Run `hook` when this registry is destroyed: for a plugin, the end of
    /// the host's session -- before `main` returns, so before static
    /// destruction. For teardown a library wants done while the process is
    /// still whole: Arrow's S3 shutdown is unsafe once static destructors have
    /// started (arrow::fs::FinalizeS3, GH-44071). Plugins stay loaded for the
    /// life of the process, so a hook may live in plugin code.
    void register_shutdown_hook(std::function<void()> hook) {
        shutdown_hooks_.push_back(std::move(hook));
    }

    /// Function pointers into the host process's own RNG engine (see
    /// RngBridge). Plugins that want reproducible-under-`seed_rng` random data
    /// should generate through `registry->rng()` rather than calling
    /// `ibex::runtime::fill_*` directly.
    [[nodiscard]] auto rng() const noexcept -> const RngBridge& { return rng_; }

    /// Register a scalar-returning extern function.
    IBEX_MODULE_LOCAL void register_scalar(std::string name, ScalarKind kind, ExternFn func) {
        use_host_runtime_state();
        registry_.insert_or_assign(std::move(name), ExternFunction{
                                                        .func = std::move(func),
                                                        .table_consumer_func = {},
                                                        .chunk_consumer_func = {},
                                                        .chunked_table_func = {},
                                                        .lazy_table_func = {},
                                                        .column_func = {},
                                                        .kind = ExternReturnKind::Scalar,
                                                        .scalar_kind = kind,
                                                    });
    }

    /// Register a column function (SPEC.md Section 11.3): an extern declared
    /// `-> Series<T>`, called inside a clause once per range of rows. `element`
    /// is T's kind; the runtime checks every result against it and against the
    /// number of rows it passed. By default it is called once over all the rows
    /// a clause evaluates; `elementwise` lets the runtime split them into
    /// ranges and call it concurrently (see `ExternFunction::elementwise`).
    IBEX_MODULE_LOCAL void register_column(std::string name, ScalarKind element,
                                           ExternColumnFn func, bool elementwise = false) {
        use_host_runtime_state();
        ExternFunction ef;
        ef.column_func = std::move(func);
        ef.elementwise = elementwise;
        ef.kind = ExternReturnKind::Column;
        ef.scalar_kind = element;
        registry_.insert_or_assign(std::move(name), std::move(ef));
    }

    /// Register a table-returning extern function.
    IBEX_MODULE_LOCAL void register_table(std::string name, ExternFn func) {
        use_host_runtime_state();
        registry_.insert_or_assign(std::move(name), ExternFunction{.func = std::move(func),
                                                                   .table_consumer_func = {},
                                                                   .chunk_consumer_func = {},
                                                                   .chunked_table_func = {},
                                                                   .lazy_table_func = {},
                                                                   .column_func = {},
                                                                   .kind = ExternReturnKind::Table,
                                                                   .scalar_kind = std::nullopt});
    }

    /// Register an extern function that returns a resource (e.g. opens a
    /// connection). Functions that only take a resource register as usual
    /// with `register_scalar` or `register_table`.
    IBEX_MODULE_LOCAL void register_resource(std::string name, ExternFn func) {
        use_host_runtime_state();
        registry_.insert_or_assign(std::move(name),
                                   ExternFunction{.func = std::move(func),
                                                  .table_consumer_func = {},
                                                  .chunk_consumer_func = {},
                                                  .chunked_table_func = {},
                                                  .lazy_table_func = {},
                                                  .column_func = {},
                                                  .kind = ExternReturnKind::Resource,
                                                  .scalar_kind = std::nullopt});
    }

    /// Register a chunked table source. The callback produces an operator
    /// that emits chunks on demand; the interpreter drains it into a
    /// materialized table at bind time today (steps 4+ will stream chunks
    /// further into downstream operators without materializing first).
    ///
    /// If a regular `register_table` entry already exists for this name,
    /// both are stored; the interpreter prefers the chunked path.
    IBEX_MODULE_LOCAL void register_chunked_table(std::string name, ExternChunkedTableFn func) {
        use_host_runtime_state();
        const auto it = registry_.find(name);
        if (it != registry_.end()) {
            it->second.chunked_table_func = std::move(func);
            it->second.kind = ExternReturnKind::Table;
            return;
        }
        ExternFunction ef;
        ef.chunked_table_func = std::move(func);
        ef.kind = ExternReturnKind::Table;
        registry_.insert_or_assign(std::move(name), std::move(ef));
    }

    /// Register a lazily-decoded table source. Binding one of these reads only
    /// the source's schema; each query then materializes just the columns it
    /// references. Stored alongside any existing `register_table` entry for the
    /// same name, which remains the fallback for callers that want the whole
    /// table at once.
    IBEX_MODULE_LOCAL void register_lazy_table(std::string name, ExternLazyTableFn func) {
        use_host_runtime_state();
        const auto it = registry_.find(name);
        if (it != registry_.end()) {
            it->second.lazy_table_func = std::move(func);
            it->second.kind = ExternReturnKind::Table;
            return;
        }
        ExternFunction ef;
        ef.lazy_table_func = std::move(func);
        ef.kind = ExternReturnKind::Table;
        registry_.insert_or_assign(std::move(name), std::move(ef));
    }

    /// Register a scalar-returning extern function whose first argument is a DataFrame.
    /// The registered function receives the DataFrame as a first argument, followed by the
    /// remaining scalar arguments.  Used for write operations such as csv::write and
    /// parquet::write.
    IBEX_MODULE_LOCAL void register_scalar_table_consumer(std::string name, ScalarKind kind,
                                                          ExternTableConsumerFn func,
                                                          ExternChunkConsumerFn chunk_func = {}) {
        use_host_runtime_state();
        ExternFunction ef;
        ef.table_consumer_func = std::move(func);
        ef.chunk_consumer_func = std::move(chunk_func);
        ef.kind = ExternReturnKind::Scalar;
        ef.scalar_kind = kind;
        ef.first_arg_is_table = true;
        registry_.insert_or_assign(std::move(name), std::move(ef));
    }

    /// Look up a registered function by name.
    [[nodiscard]] auto find(const std::string& name) const -> const ExternFunction* {
        if (const auto it = registry_.find(name); it != registry_.end()) {
            return &it->second;
        }
        return nullptr;
    }

    /// Check whether a function is registered.
    [[nodiscard]] auto contains(const std::string& name) const -> bool {
        return registry_.contains(name);
    }

    /// Number of registered functions.
    [[nodiscard]] auto size() const noexcept -> std::size_t { return registry_.size(); }

    /// Mark a first-party or dynamically loaded library as registered.
    ///
    /// Import loaders use this to avoid loading a compatibility DSO when the
    /// embedding host already linked the same backend directly.
    void register_library(std::string name) { libraries_.insert(std::move(name)); }

    [[nodiscard]] auto contains_library(const std::string& name) const -> bool {
        return libraries_.contains(name);
    }

    /// Register a model method (the `method =` value, e.g. "lightgbm").
    IBEX_MODULE_LOCAL void register_model(std::string name, ModelOps ops) {
        use_host_runtime_state();
        models_.insert_or_assign(std::move(name), std::move(ops));
    }

    /// Look up a registered model method by name.
    [[nodiscard]] auto find_model(const std::string& name) const -> const ModelOps* {
        if (const auto it = models_.find(name); it != models_.end()) {
            return &it->second;
        }
        return nullptr;
    }

   private:
    /// Every `register_*` runs in the module that registers, which is what
    /// IBEX_MODULE_LOCAL is for on each of them: in a plugin, it
    /// points the plugin's interrupt checks at the host's Ctrl+C flag, its
    /// warnings at the host's sink, its worker pool at the host's pool, and its
    /// time zone names at the host's table, which the plugin's own copies never
    /// see (see interrupt.hpp, warnings.hpp, worker_pool.hpp and time_zone.hpp).
    IBEX_MODULE_LOCAL void use_host_runtime_state() const noexcept {
        bind_interrupt_flag(host_interrupt_flag_);
        bind_warning_sink(host_warning_sink_);
        bind_worker_pool(host_worker_pool_);
        bind_zone_table(host_zone_table_);
    }

    robin_hood::unordered_map<std::string, ExternFunction> registry_;
    robin_hood::unordered_map<std::string, ModelOps> models_;
    robin_hood::unordered_set<std::string> libraries_;
    RngBridge rng_;
    /// Captured where the registry is constructed, which is the host.
    std::atomic<bool>* host_interrupt_flag_ = interrupt_flag_address();
    std::atomic<WarningSink>* host_warning_sink_ = warning_sink_address();
    const WorkerPoolHost* host_worker_pool_ = worker_pool_host();
    ZoneTable* host_zone_table_ = zone_table();
    std::vector<std::function<void()>> shutdown_hooks_;
};

}  // namespace ibex::runtime
